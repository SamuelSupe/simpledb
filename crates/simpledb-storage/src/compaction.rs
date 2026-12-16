use crate::cache::TieredCache as Tc;
use crate::manifest::{ColumnFamily, Manifest as Mf, ManifestCoordinator as Mc, RetiredObject, SstMeta as Sm, classify_cf, parse_epoch_manifest_path};
use crate::memtable::{EntryValue as Ev, MemTable};
use crate::mvcc_lock::{MvccWrite as Mw, MvccWriteKind as Wk};
use crate::prelude::*;
use crate::sstable::{BuiltSst, ClippedSource, HeapMerger, SstBuilder, SstReader, is_level_disjoint, mvcc_bound, push_clipped_sst_sources};
use crate::store::ObjectStoreClient as Osc;
use crate::wal::{parse_any_wal_path, parse_epoch_wal_path};
use crate::wal_archive::{PENDING_SUFFIX, pack_bounds, pack_end};
use crate::{lock_table_id, same_logical_mvcc};
use simpledb_common::codec::{
    DATA_TAG_MVCC_DATA, decode_mvcc_key, encode_mvcc_lock_table_prefix, extract_tenant_id, is_idem_key, is_idem_value_expired, is_mvcc_data_prefix,
    mvcc_write_key_prefix_and_ts as wk_parts, prefix_end, tenant_key_bounds_stack,
};
use simpledb_common::{TableId as Tbl, TenantId as Tid, config::StorageConfig as Sc, now_unix_ms, now_unix_secs};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use ulid::Ulid;
pub(crate) type OptM = R<Option<Mf>>;
type SstGroups<'a> = &'a [(&'a [Sm], bool)];
const LEVEL_BUDGET_BYTES: [u64; 3] = [256 << 20, 2_560 << 20, 25_600 << 20];

pub struct CompactionIoLimiter(u64, Duration, parking_lot::Mutex<Instant>);
impl CompactionIoLimiter {
    def_fns! {
        pub fn new(rate: u64) -> Self {
            let b = pick!(rate == 0 => Duration::ZERO ; Duration::from_secs_f64((rate as f64 / 4.0).min(2.0 * 1024.0 * 1024.0) / rate as f64));
            Self(rate, b, parking_lot::Mutex::new(Instant::now()))
        }
        pub async fn throttle(&self, bytes: u64, cancel: &(dyn Fn() -> bool + Send + Sync)) {
            ret_if!(self.0 == 0 || bytes == 0 || cancel(), ()); let target = {
                let (mut next, now) = (self.2.lock(), Instant::now());
                *next = (*next).max(now.checked_sub(self.1).unwrap_or(now)) + Duration::from_secs_f64(bytes as f64 / self.0 as f64); *next
            }; while !cancel() { let now = Instant::now(); brk_if!(now >= target); tokio::time::sleep((target - now).min(ms(100))).await; }
        }
    }
}
pub const ORPHAN_SST_GRACE_SECS: u64 = 24 * 3600;
type SstRefHandle = (String, Arc<dyn crate::split::SstRefTracker>);
def_struct! {
    pub(crate) struct CompactionCtx<'a> {
        pub store: &'a Osc, pub cache: &'a Tc, pub coord: &'a Mc, pub cfg: &'a Sc,
        pub limiter: &'a CompactionIoLimiter, pub cancel: &'a (dyn Fn() -> bool + Send + Sync),
        pub on_manifest: &'a (dyn Fn(Mf) + Send + Sync), pub global_gc_safepoint: u64, pub active_watermark: &'a (dyn Fn() -> Lsn + Send + Sync),
        pub sst_refs: Option<SstRefHandle>,
    }
    pub(crate) struct SstRoller<'a>(&'a Osc, Option<&'a Tc>, u8, &'a str, &'a str, (usize, usize), SstBuilder, usize, Option<B>, Vec<Sm>);
}
impl<'a> SstRoller<'a> {
    def_fns! {
        pub(crate) fn new(st: &'a Osc, ca: Option<&'a Tc>, lvl: u8, dir: &'a str, sz: (usize, usize)) -> Self {
            Self::new_prefixed(st, ca, lvl, dir, "", sz)
        }
        pub(crate) fn new_prefixed(st: &'a Osc, ca: Option<&'a Tc>, lvl: u8, dir: &'a str, name_pfx: &'a str, sz: (usize, usize)) -> Self {
            Self(st, ca, lvl, dir, name_pfx, sz, SstBuilder::new(sz.0, sz.1), 0, None, vec![])
        }
        pub(crate) async fn cleanup_uploaded(&mut self) { for m in self.9.drain(..) { let _ = self.0.delete(&m.path).await; } }
        pub(crate) async fn add(&mut self, uk: B, ik: B, val: Ev) -> R<Option<u64>> {
            let mut flushed = None; if self.7 >= 32 << 20 && !same_logical_mvcc(self.8.as_deref(), &uk) && !self.6.is_empty() {
                let old = std::mem::replace(&mut self.6, SstBuilder::new(self.5.0, self.5.1));
                let m = match write_sst_prefixed(self.0, self.2, self.3, self.4, old, self.1).await {
                    Ok(m) => m, Err(e) => { self.cleanup_uploaded().await; return Err(e); }
                }; (flushed, self.7) = (Some(m.file_size), 0); self.9.push(m);
            }
            (self.8, self.7) = (Some(uk), self.7 + ik.len() + val.approx_len() + 16);
            if let Err(e) = self.6.add(ik, val) { self.cleanup_uploaded().await; return Err(e); }
            Ok(flushed)
        }
        pub(crate) async fn finish(mut self) -> R<(Vec<Sm>, Option<u64>)> {
            let tail = if !self.6.is_empty() {
                let m = match write_sst_prefixed(self.0, self.2, self.3, self.4, self.6, self.1).await {
                    Ok(m) => m, Err(e) => { for u in self.9.drain(..) { let _ = self.0.delete(&u.path).await; } return Err(e); }
                }; let sz = m.file_size; self.9.push(m); Some(sz)
            } else { None }; Ok((self.9, tail))
        }
    }
}
type BuiltL0Cfs = (Vec<(&'static str, BuiltSst)>, Vec<(Tid, Tbl)>);
def_fns! {
    pub(crate) async fn write_built_sst(st: &Osc, level: u8, dir: &str, built: BuiltSst, ca: Option<&Tc>) -> R<Sm> {
        write_built_sst_prefixed(st, level, dir, "", built, ca).await
    }
    async fn write_built_sst_prefixed(st: &Osc, level: u8, dir: &str, name_pfx: &str, built: BuiltSst, ca: Option<&Tc>) -> R<Sm> {
        let (id, b) = (Ulid::new().to_string(), built.bounds); let meta = Sm {
            path: format!("sst/{dir}/{name_pfx}{id}.sst"), id, level, file_size: built.bytes.len() as u64,
            meta_tail_offset: built.meta_tail_offset, min_user_key: b.min_user_key, max_user_key: b.max_user_key, min_ts: b.min_ts, max_ts: b.max_ts,
            entry_count: b.entry_count, tenant_bytes: built.tenant_bytes,
        }; let warm = ca.map(|c| (c, built.bytes.clone()));
        st.put(&meta.path, built.bytes).await?; when!(let Some((c, bytes)) = warm => SstReader::cache_uploaded(c, &meta, &bytes).await?); Ok(meta)
    }
    async fn write_sst_prefixed(st: &Osc, lvl: u8, dir: &str, name_pfx: &str, b: SstBuilder, ca: Option<&Tc>) -> R<Sm> {
        let built = pick!(b.approx_bytes() >= 256 << 10 => blocking("SST", move || b.finish()).await?? ; b.finish()?);
        write_built_sst_prefixed(st, lvl, dir, name_pfx, built, ca).await
    }
    fn build_l0_cfs(mem: &MemTable, blk_sz: usize, bloom_bpk: usize) -> R<BuiltL0Cfs> {
        let mut lt = BTreeSet::new(); let (mut lock_b, mut write_b, mut data_b) = (
            SstBuilder::new(blk_sz, bloom_bpk), SstBuilder::new(blk_sz, bloom_bpk), SstBuilder::new(blk_sz, bloom_bpk),
        ); for (ik, val) in mem.internal_entries() {
            let cf = match decode_mvcc_key(&ik) {
                Ok((uk, _)) => { let c = classify_cf(uk); when!(c == ColumnFamily::Lock => lt.insert(lock_table_id(uk))); c }
                Err(_) => ColumnFamily::Write,
            }; match cf {
                ColumnFamily::Lock => lock_b.add(ik, val)?, ColumnFamily::Write => write_b.add(ik, val)?,
                ColumnFamily::Default => data_b.add(ik, val)?,
            }
        }
        let mut built = Vec::with_capacity(3); if !lock_b.is_empty() { built.push(("lock_", lock_b.finish()?)); }
        if !write_b.is_empty() { built.push(("write_", write_b.finish()?)); }
        if !data_b.is_empty() { built.push(("data_", data_b.finish()?)); }
        Ok((built, lt.into_iter().collect()))
    }
    async fn install_l0(st: &Osc, co: &Mc, mem: &MemTable, (builts, lt): BuiltL0Cfs, ca: Option<&Tc>) -> OptM {
        ret_if!(builts.is_empty(), Ok(None));
        let (seq, ts, ms, ep) = (mem.max_wal_seq(), mem.max_ts(), mem.max_commit_ms(), co.backend().uses_epoch_paths());
        let mut ssts = Vec::with_capacity(builts.len()); let mut paths = Vec::with_capacity(builts.len()); for (pfx, built) in builts {
            match write_built_sst_prefixed(st, 0, "l0", pfx, built, ca).await {
                Ok(sst) => { paths.push(sst.path.clone()); ssts.push(sst); }
                Err(e) => { for p in paths { let _ = st.delete(&p).await; } return Err(e); }
            }
        }
        match co.update_checked(|m| { m.l0_ssts.extend(ssts); m.mvcc_lock_tables.extend(lt); m.record_flushed_wal(seq, ts, ms, ep); }).await {
            Ok(u) => Ok(Some(u)), Err((e, not_committed)) => { if not_committed { for p in paths { let _ = st.delete(&p).await; } } Err(e) }
        }
    }
    pub async fn flush_memtable_to_l0(st: &Osc, co: &Mc, mem: &MemTable, cfg: &Sc) -> OptM {
        ret_if!(mem.is_empty(), Ok(None)); install_l0(st, co, mem, build_l0_cfs(mem, cfg.sst_block_size_bytes, cfg.bloom_bits_per_key)?, None).await
    }
    pub(crate) async fn flush_memtable_cached(st: &Osc, co: &Mc, mem: &Arc<MemTable>, cfg: &Sc, ca: Option<&Tc>) -> OptM {
        ret_if!(mem.is_empty(), Ok(None)); let (bs, bp) = (cfg.sst_block_size_bytes, cfg.bloom_bits_per_key);
        let res = if mem.approx_size() >= 256 << 10 { let f = mem.clone(); blocking("L0", move || build_l0_cfs(&f, bs, bp)).await?? } else { build_l0_cfs(mem, bs, bp)? };
        install_l0(st, co, mem, res, ca).await
    }
    pub(crate) fn sst_may_contain_tenant(s: &Sm, t: Tid) -> bool {
        s.tenant_bytes.contains_key(&t) || (s.tenant_bytes.is_empty() && {
                let (tp, te, tl) = tenant_key_bounds_stack(t); s.max_user_key.as_ref() >= tp.as_slice() && s.min_user_key.as_ref() < &te[..tl]
            })
    }
    pub(crate) fn can_prune_dropped_tenant(m: &Mf, t: Tid, d: Lsn) -> bool {
        d <= m.min_retained_gc_ts && d <= m.last_flushed_ts
            && m.min_pinned_lsn().is_none_or(|p| d <= p) && !m.l0_ssts.iter().chain(m.levels.iter().flatten()).any(|s| sst_may_contain_tenant(s, t))
    }
    fn sst_overlaps_prefix(s: &Sm, pfx: &[u8]) -> bool {
        let Some(end) = prefix_end(pfx) else { return true; }; s.max_user_key.as_ref() >= pfx && s.min_user_key.as_ref() < end.as_ref()
    }
    // BUG-67: legacy SSTs with empty `tenant_bytes` fall back to key-range check.
    pub fn sst_max_drop_ts(s: &Sm, dropped: &BTreeMap<Tid, Lsn>, d_gc: Lsn, r_fb: bool) -> Option<Lsn> {
        let use_r = r_fb || s.tenant_bytes.is_empty(); dropped.iter().filter(|&(&t, &d)| d <= d_gc && (s.tenant_bytes.contains_key(&t) || (use_r && {
            let (tp, te, tl) = tenant_key_bounds_stack(t); s.max_user_key.as_ref() >= tp.as_slice() && s.min_user_key.as_ref() < &te[..tl]
        }))).map(|(_, &d)| d).max()
    }
    fn gc_wms(m: &Mf, safe_gc_ts: Lsn) -> (Lsn, Lsn, bool) {
        let d_gc = safe_gc_ts.min(m.min_pinned_lsn().unwrap_or(u64::MAX));
        let any = m.l0_ssts.iter().chain(m.levels.iter().flatten()).any(|s| sst_max_drop_ts(s, &m.dropped_tenants, d_gc, false).is_some());
        (d_gc, d_gc.min(m.last_flushed_ts), any)
    }
    fn same_ids(cur: &[Sm], orig: &[String]) -> bool { cur.len() == orig.len() && cur.iter().zip(orig).all(|(s, id)| s.id == *id) }
    fn sst_ids(ssts: &[Sm]) -> Vec<String> { ssts.iter().map(|s| s.id.clone()).collect() }
    fn splice(mut a: Vec<Sm>, b: Vec<Sm>, c: Vec<Sm>) -> Vec<Sm> { a.extend(b); a.extend(c); a }
    fn partition_disjoint(lvl: &[Sm], mn: &B, mx: &B) -> (Vec<Sm>, Vec<Sm>, Vec<Sm>) {
        ret_if!(lvl.is_empty() || !is_level_disjoint(lvl), (vec![], lvl.to_vec(), vec![]));
        let (nmin, nmax) = (mvcc_bound(mn, 0), mvcc_bound(mx, 0xFF));
        let lo = lvl.partition_point(|s| mvcc_bound(&s.max_user_key, 0xFF).as_ref() < nmin.as_ref());
        let hi = lvl.partition_point(|s| mvcc_bound(&s.min_user_key, 0).as_ref() <= nmax.as_ref());
        (lvl[..lo].to_vec(), lvl[lo..hi].to_vec(), lvl[hi..].to_vec())
    }
    fn is_bot_for<'a>(m: &Mf, from: usize, ssts: impl Iterator<Item = &'a Sm> + Clone) -> bool {
        let (mn, mx) = (ssts.clone().map(|s| &s.min_user_key).min(), ssts.map(|s| &s.max_user_key).max()); mn.zip(mx).is_none_or(|(a, b)| {
            let (nmin, nmax) = (mvcc_bound(a, 0), mvcc_bound(b, 0xFF)); !m.levels.get(from..).unwrap_or(&[]).iter().flatten().any(|s| {
                mvcc_bound(&s.max_user_key, 0xFF).as_ref() >= nmin.as_ref() && mvcc_bound(&s.min_user_key, 0).as_ref() <= nmax.as_ref()
            })
        })
    }
}
impl CompactionCtx<'_> {
    def_fns! {
        #[allow(clippy::too_many_arguments)] async fn stream_merge_prefixed(&self, lvl: u8, dir: &str, name_pfx: &str, srcs: Vec<ClippedSource>, dropped: &BTreeMap<Tid, Lsn>, (d_gc, gc_wm): (Lsn, Lsn), is_bot: bool, max_in_key: Option<&[u8]>, unselected: &[(&[u8], &[u8])]) -> R<Vec<Sm>> {
            bail_if!((self.cancel)(), E::WriterFenced);
            let (now_ms, sp, sz) = (now_unix_ms(), self.global_gc_safepoint, (self.cfg.sst_block_size_bytes, self.cfg.bloom_bits_per_key));
            let warm = self.cfg.compaction_warm_l1_cache.then_some(self.cache);
            let (mut mg, mut roller) = (HeapMerger::new(srcs).await?, SstRoller::new_prefixed(self.store, warm, lvl, dir, name_pfx, sz));
            let (mut lik, mut luk, mut seen_b, mut lpfx, mut seen_m, mut obs, mut kept_sts, mut pdel, mut steps) = (None::<B>, None::<B>, false, Vec::new(), false, HashSet::<B>::new(), HashSet::<u64>::new(), None::<(B, Ev)>, 0usize);
            while let Some((ik, val, idx)) = mg.pop() {
                if let Err(e) = mg.advance(idx, None).await { roller.cleanup_uploaded().await; return Err(e); }
                steps = steps.wrapping_add(1); if mg.3 >= 65_536 || (steps & 0xfff) == 0 {
                    if (self.cancel)() { roller.cleanup_uploaded().await; return Err(E::WriterFenced); }
                    when!(mg.3 >= 65_536 => self.limiter.throttle(mg.3, self.cancel).await; mg.3 = 0; tokio::task::yield_now().await);
                }
                let (uk, ts) = match decode_mvcc_key(&ik) { Ok(v) => v, Err(e) => { roller.cleanup_uploaded().await; return Err(e); } };
                let ulen = uk.len();
                cont_if!(!mg.clip_allows(idx, uk) || lik.as_ref() == Some(&ik) || extract_tenant_id(uk).is_some_and(|t| dropped.get(&t).is_some_and(|&d| d <= d_gc)));
                when!(luk.as_deref() != Some(uk) => (luk, seen_b) = (Some(ik.slice(..ulen)), false)); if ts <= gc_wm {
                    cont_if!(seen_b); seen_b = true;
                    cont_if!(is_bot && (matches!(val, Ev::Delete) || (is_idem_key(uk) && matches!(&val, Ev::Put(p) if is_idem_value_expired(p, now_ms)))));
                }
                // STOR-P1-6: Drop orphaned MVCC_DATA (0x07) keys whose PutDataRef write was pruned.
                cont_if!(is_bot && sp > 0 && ts <= gc_wm && !obs.is_empty() && is_mvcc_data_prefix(uk) && obs.remove(uk));
                if sp > 0 && let Some((pfx, cts)) = wk_parts(uk) {
                    when!(lpfx.as_slice() != pfx => lpfx.clear(); lpfx.extend_from_slice(pfx); seen_m = false; pdel = None; kept_sts.clear());
                    if ts <= gc_wm && cts <= sp {
                        let mw = match &val { Ev::Put(raw) => Mw::decode(raw).ok(), _ => None }; if seen_m {
                            if let Some(mw) = mw && mw.kind == Wk::PutDataRef && pfx.len() > 15 {
                                if is_bot && obs.len() < 100_000 && !kept_sts.contains(&mw.start_ts) {
                                    let mut dk = Vec::with_capacity(pfx.len() + 8); dk.extend_from_slice(pfx); dk[14] = DATA_TAG_MVCC_DATA;
                                    dk.extend_from_slice(&(!mw.start_ts).to_be_bytes()); let pfx_end = prefix_end(pfx);
                                    let covered = max_in_key.is_some_and(|mk| dk.as_slice() <= mk) && !unselected.iter().any(|&(mn, mx)| {
                                            (dk.as_slice() >= mn && dk.as_slice() <= mx) || (pfx <= mx && pfx_end.as_deref().is_none_or(|pe| pe > mn))
                                        });
                                    cont_if!(covered && { obs.insert(B::from(dk)); true });
                                }
                            } else { continue; }
                        } else if let Some(mw) = mw {
                            match mw.kind {
                                Wk::Rollback | Wk::Lock => cont_if!(is_bot),
                                Wk::Delete => { seen_m = true; when!(is_bot => pdel = Some((ik, val)); continue); }
                                _ => seen_m = true,
                            }
                        }
                    }
                    if is_bot && pfx.len() > 15 && let Ev::Put(raw) = &val && let Ok(mw) = Mw::decode(raw) && mw.kind == Wk::PutDataRef
                    {
                        kept_sts.insert(mw.start_ts); if !obs.is_empty() {
                            let mut dk = Vec::with_capacity(pfx.len() + 8); dk.extend_from_slice(pfx); dk[14] = DATA_TAG_MVCC_DATA;
                            dk.extend_from_slice(&(!mw.start_ts).to_be_bytes()); obs.remove(dk.as_slice());
                        }
                    }
                }
                if let Some((dik, dv)) = pdel.take() && ulen == lpfx.len() + 8 && ik.starts_with(&lpfx) {
                    if (self.cancel)() { roller.cleanup_uploaded().await; return Err(E::WriterFenced); }
                    when!(let Some(n) = roller.add(dik.slice(..dik.len() - 8), dik, dv).await? => self.limiter.throttle(n, self.cancel).await);
                }
                lik = Some(ik.clone()); if (self.cancel)() { roller.cleanup_uploaded().await; return Err(E::WriterFenced); }
                when!(let Some(n) = roller.add(ik.slice(..ulen), ik, val).await? => self.limiter.throttle(n, self.cancel).await);
            }
            if (self.cancel)() { roller.cleanup_uploaded().await; return Err(E::WriterFenced); }
            when!(mg.3 > 0 => self.limiter.throttle(mg.3, self.cancel).await);
            if (self.cancel)() { roller.cleanup_uploaded().await; return Err(E::WriterFenced); }
            let (out, tail) = roller.finish().await?; when!(let Some(n) = tail => self.limiter.throttle(n, self.cancel).await); Ok(out)
        }
        async fn merge_groups(&self, m: &Mf, li: usize, gs: SstGroups<'_>, wms: (Lsn, Lsn), bot: bool) -> R<(Vec<Sm>, Vec<String>)> {
            let (mut srcs, sm) = (Vec::new(), self.cfg.sst_small_whole_read_bytes);
            let max_in_key = gs.iter().flat_map(|&(s, _)| s).map(|s| &s.max_user_key[..]).max();
            let selected_ids: HashSet<&str> = gs.iter().flat_map(|&(s, _)| s).map(|s| s.id.as_str()).collect();
            let unselected: Vec<(&[u8], &[u8])> = m.l0_ssts.iter().chain(m.levels.iter().flatten())
                .filter(|s| !selected_ids.contains(s.id.as_str())).map(|s| (s.min_user_key.as_ref(), s.max_user_key.as_ref())).collect();
            for &(ssts, cat) in gs { push_clipped_sst_sources(&mut srcs, self.store, self.cache, sm, ssts, &m.sst_clips, cat).await?; }
            let dir = pick!(li == 0 => "compacted".into() ; format!("l{}", li + 1)); let all_non_lock = gs.iter().flat_map(|&(s, _)| s)
                .all(|s| !s.matches_cf(ColumnFamily::Lock));
            let pfx = if all_non_lock { "nl_" } else { "" };
            let c = self.stream_merge_prefixed((li + 1) as u8, &dir, pfx, srcs, &m.dropped_tenants, wms, bot, max_in_key, &unselected).await?;
            let ps = c.iter().map(|s| s.path.clone()).collect(); Ok((c, ps))
        }
    }
    // BUG-V20-4b + Phase 2.5: retire non-shared SSTs immediately, and retire shared Zero-Copy Split
    // SSTs ONLY once their S3 reference count drops to 0 across all shards.
    async fn commit<F: FnOnce(&mut Mf, &BTreeSet<String>) -> bool>(&self, new_ps: Vec<String>, ins: Vec<&Sm>, er: Lsn, apply: F) -> OptM {
        let (now, rids) = (now_unix_secs(), ins.iter().map(|s| s.id.clone()).collect::<BTreeSet<_>>());
        let mut shared_retired: Vec<String> = Vec::new(); let upd = match self.coord.try_update_checked(|cm| {
                shared_retired.clear();
                ret_if!(cm.min_pinned_lsn().is_some_and(|p| p < er) || (self.active_watermark)() < er || !apply(cm, &rids), false); for s in &ins {
                    // Never retire or release a shared SST pin if another live clipped entry in `cm`
                    // still references the same physical S3 SST path on this LogStream.
                    let still_live = cm.l0_ssts.iter().chain(cm.levels.iter().flatten()).any(|live| live.path == s.path);
                    if still_live { continue; }
                    let is_shared = cm.sst_clips.get(&s.id).is_some_and(|c| c.shared_ref_id.is_some());
                    if is_shared { shared_retired.push(s.path.clone()); } else {
                        cm.retired_objects.push(RetiredObject { path: s.path.clone(), retired_at_unix_secs: now });
                    }
                }
                when!(!rids.is_empty() => cm.sst_clips.retain(|id, _| !rids.contains(id))); cm.min_retained_gc_ts = cm.min_retained_gc_ts.max(er);
                true
            }).await
        { Ok(u) => u, Err((e, not_committed)) => { if not_committed { for p in new_ps { let _ = self.store.delete(&p).await; } } return Err(e); } };
        let mut u = some_or!(upd => { for p in new_ps { let _ = self.store.delete(&p).await; } return Ok(None); });
        if let Some((ref holder, ref tracker)) = self.sst_refs && !shared_retired.is_empty()
        {
            shared_retired.sort();
            shared_retired.dedup();
            let mut zero_refs = Vec::new();
            for path in shared_retired { if let Ok(0) = tracker.remove_ref(&path, holder).await { zero_refs.push(path); } }
            if !zero_refs.is_empty() && let Ok(Some(u2)) = self.coord.try_update(|cm| {
                        for path in &zero_refs { cm.retired_objects.push(RetiredObject { path: path.clone(), retired_at_unix_secs: now }); }
                        true
                    }).await
            { u = u2; }
        }
        (self.on_manifest)(u.clone()); for sst in ins { let _ = self.cache.retire_sst(&sst.id).await; }
        Ok(Some(u))
    }
    async fn merge_commit<F: FnOnce(&mut Mf, Vec<Sm>, &BTreeSet<String>) -> bool>(
        &self, m: &Mf, (li, wms, bot): (usize, (Lsn, Lsn), bool), gs: SstGroups<'_>, ins: Vec<&Sm>, apply: F,
    ) -> OptM {
        let er = ins.iter().filter_map(|s| sst_max_drop_ts(s, &m.dropped_tenants, wms.0, false)).max().unwrap_or(0).max(wms.1);
        let (comp, np) = self.merge_groups(m, li, gs, wms, bot).await?; self.commit(np, ins, er, |cm, rids| apply(cm, comp, rids)).await
    }
    def_fns! {
        /// Independent fast `CF_LOCK` compaction: purges 2PC lock Delete tombstones inside
        /// `sst/l0_lock/` without ever touching or rewriting `CF_WRITE` / `CF_DEFAULT` data SSTs.
        async fn compact_lock_cf(&self, safe_gc_ts: Lsn, force: bool) -> OptM {
            let m = self.coord.current().await;
            let lock_l0: Vec<Sm> = m.l0_ssts.iter().filter(|s| s.cf_filter() == Some(ColumnFamily::Lock)).cloned().collect();
            let (d_gc, gc_wm, has_drop) = gc_wms(&m, safe_gc_ts); ret_if!(lock_l0.is_empty() || (!force && !has_drop && lock_l0.len() < 2), Ok(None));
            let newest_sel_pos = m.l0_ssts.iter().rposition(|s| s.cf_filter() == Some(ColumnFamily::Lock)).unwrap_or(0);
            let has_older_mixed_l0 = m.l0_ssts[..newest_sel_pos].iter().any(|s| s.cf_filter().is_none() && s.matches_cf(ColumnFamily::Lock));
            let has_deeper_locks = has_older_mixed_l0 || m.levels.iter().flatten().any(|s| s.matches_cf(ColumnFamily::Lock));
            let is_bot = !has_deeper_locks; let l0r: Vec<Sm> = lock_l0.iter().rev().cloned().collect(); let mut srcs = Vec::new();
            push_clipped_sst_sources(&mut srcs, self.store, self.cache, self.cfg.sst_small_whole_read_bytes, &l0r, &m.sst_clips, false).await?;
            let max_in_key = l0r.iter().map(|s| s.max_user_key.as_ref()).max();
            let comp = self.stream_merge_prefixed(0, "l0", "lock_", srcs, &m.dropped_tenants, (d_gc, gc_wm), is_bot, max_in_key, &[]).await?;
            let np: Vec<String> = comp.iter().map(|s| s.path.clone()).collect();
            let er = lock_l0.iter().filter_map(|s| sst_max_drop_ts(s, &m.dropped_tenants, d_gc, false)).max().unwrap_or(0).max(gc_wm);
            let ins: Vec<&Sm> = lock_l0.iter().collect(); self.commit(np, ins, er, |cm, rids| {
                // Only commit if all selected lock SSTs are still present.
                let present = rids.iter().all(|id| cm.l0_ssts.iter().any(|s| s.id == *id)); ret_if!(!present, false);
                // Insert cleaned CF_LOCK SST(s) at the position of the newest selected lock SST
                // so tombstones still shadow any older unselected mixed L0 SSTs while staying
                // older than freshly flushed L0 SSTs.
                let mut insert_pos = 0usize; let mut kept = Vec::with_capacity(cm.l0_ssts.len() + comp.len());
                for s in cm.l0_ssts.drain(..) { if rids.contains(&s.id) { insert_pos = kept.len(); } else { kept.push(s); } }
                kept.splice(insert_pos..insert_pos, comp); cm.l0_ssts = kept; true
            }).await
        }
        pub(crate) async fn compact_l0_to_l1(&self, safe_gc_ts: Lsn, force: bool) -> OptM {
            let mut latest = self.compact_lock_cf(safe_gc_ts, force).await?; let m = self.coord.current().await;
            // Keep CF_LOCK isolated in `sst/l0_lock/` unless force-compacting legacy/deep state.
            let l0: Vec<Sm> = m.l0_ssts.iter().filter(|s| force || s.cf_filter() != Some(ColumnFamily::Lock)).cloned().collect();
            let (l1, deeper) = (m.levels.first().cloned().unwrap_or_default(), m.levels.iter().skip(1).any(|lv| !lv.is_empty()));
            let (d_gc, gc_wm, has_drop) = gc_wms(&m, safe_gc_ts); ret_if!(l0.is_empty() && l1.is_empty() && !deeper, Ok(latest)); if force && deeper {
                let (bot, l0r): (_, Vec<_>) = (m.levels.len().saturating_sub(1), l0.iter().rev().cloned().collect());
                let mut gs: Vec<(&[Sm], bool)> = vec![(&l0r, false)]; gs.extend(m.levels.iter().map(|lv| (lv.as_slice(), is_level_disjoint(lv))));
                let (all, orig): (Vec<_>, Vec<_>) = (l0.iter().chain(m.levels.iter().flatten()).collect(), m.levels.iter().map(|lv| sst_ids(lv)).collect());
                return self.merge_commit(&m, (bot, (d_gc, gc_wm), true), &gs, all, |cm, comp, rids| {
                    ret_if!(cm.levels.len() != orig.len() || !cm.levels.iter().zip(&orig).all(|(c, o)| same_ids(c, o)), false);
                    cm.l0_ssts.retain(|s| !rids.contains(&s.id)); cm.levels.iter_mut().for_each(Vec::clear); cm.levels[bot] = comp; true
                }).await;
            }
            if !l0.is_empty() || (!l1.is_empty() && (has_drop || force)) {
                let (left, mid, right) = if !force && !has_drop && !l0.is_empty() {
                    partition_disjoint(&l1, l0.iter().map(|s| &s.min_user_key).min().unwrap(), l0.iter().map(|s| &s.max_user_key).max().unwrap())
                } else { (vec![], l1.clone(), vec![]) };
                let (l0r, orig, ins): (Vec<_>, _, Vec<_>) = (l0.iter().rev().cloned().collect(), sst_ids(&l1), l0.iter().chain(&mid).collect());
                let (bot, gs) = (is_bot_for(&m, 1, l0.iter().chain(&mid)), [(&l0r[..], false), (&mid[..], is_level_disjoint(&l1))]);
                let u = self.merge_commit(&m, (0, (d_gc, gc_wm), bot), &gs, ins, |cm, comp, rids| {
                    ret_if!(!same_ids(cm.levels.first().map(Vec::as_slice).unwrap_or(&[]), &orig), false);
                    cm.l0_ssts.retain(|s| !rids.contains(&s.id)); when!(cm.levels.is_empty() => cm.levels.push(Vec::new()));
                    cm.levels[0] = splice(left, comp, right); true
                }).await?; latest = Some(some_or!(u => return Ok(latest)));
            }
            for (src, &bud) in LEVEL_BUDGET_BYTES.iter().enumerate() { while let Some(u) = self.compact_level(safe_gc_ts, src, bud).await? { latest = Some(u); } }
            if !force && has_drop {
                let cm = self.coord.current().await; let (d_gc, g_wm, _) = gc_wms(&cm, safe_gc_ts); for li in 0..cm.levels.len() {
                    let lvl = cm.levels[li].clone();
                    let dirty: BTreeSet<usize> = lvl.iter().enumerate().filter(|(_, s)| sst_max_drop_ts(s, &cm.dropped_tenants, d_gc, false).is_some()).map(|(i, _)| i).collect();
                    cont_if!(dirty.is_empty());
                    let (ds, orig, mut nl, mut np): (Vec<_>, _, _, Vec<String>) = (dirty.iter().map(|&i| &lvl[i]).collect(), sst_ids(&lvl), Vec::with_capacity(lvl.len()), vec![]);
                    for (idx, sst) in lvl.iter().enumerate() {
                        when!(!dirty.contains(&idx) => nl.push(sst.clone()); continue);
                        let (rw, p) = match self.merge_groups(&cm, li, &[(std::slice::from_ref(sst), false)], (d_gc, g_wm), is_bot_for(&cm, li + 1, std::iter::once(sst))).await {
                            Ok(v) => v, Err(e) => { for path in np { let _ = self.store.delete(&path).await; } return Err(e); }
                        }; np.extend(p); nl.extend(rw);
                    }
                    let er = ds.iter().filter_map(|s| sst_max_drop_ts(s, &cm.dropped_tenants, d_gc, false)).max().unwrap_or(0).max(g_wm);
                    let res = self.commit(np, ds, er, |m, _| { ret_if!(li >= m.levels.len() || !same_ids(&m.levels[li], &orig), false); m.levels[li] = nl; true }).await?;
                    when!(let Some(u) = res => latest = Some(u));
                }
            }
            Ok(latest)
        }
        pub(crate) async fn compact_level(&self, safe_gc_ts: Lsn, src: usize, budget: u64) -> OptM {
            let (m, dst) = (self.coord.current().await, src + 1);
            ret_if!(dst >= m.levels.len() || m.levels[src].is_empty() || m.levels[src].iter().map(|s| s.file_size).sum::<u64>() <= budget, Ok(None));
            let ((d_gc, gc_wm, _), (pi, pk)) = (gc_wms(&m, safe_gc_ts), m.levels[src].iter().enumerate().max_by_key(|(_, s)| s.file_size).unwrap());
            let (pk, dst_s, osrc) = (pk.clone(), m.levels[dst].clone(), sst_ids(&m.levels[src]));
            let (dst_dis, odst, (ld, md, rd)) = (is_level_disjoint(&dst_s), sst_ids(&dst_s), partition_disjoint(&dst_s, &pk.min_user_key, &pk.max_user_key));
            let bot = is_bot_for(&m, dst + 1, std::iter::once(&pk).chain(&md));
            let triv = md.is_empty() && dst_dis && !bot && !m.sst_clips.contains_key(&pk.id) && sst_max_drop_ts(&pk, &m.dropped_tenants, d_gc, false).is_none();
            let apply = move |cm: &mut Mf, nmid: Vec<Sm>| {
                ret_if!(dst >= cm.levels.len() || !same_ids(&cm.levels[src], &osrc) || !same_ids(&cm.levels[dst], &odst), false);
                cm.levels[src].remove(pi); cm.levels[dst] = splice(ld, nmid, rd); true
            }; if triv { let mut mv = pk; mv.level = (dst + 1) as u8; self.commit(vec![], vec![], 0, |cm, _| apply(cm, vec![mv])).await }
            else { self.merge_commit(&m, (dst, (d_gc, gc_wm), bot), &[(std::slice::from_ref(&pk), false), (&md[..], dst_dis)], std::iter::once(&pk).chain(&md).collect(), |cm, c, _| apply(cm, c)).await }
        }
    }
}
def_enum! { #[derive(Clone, Copy, PartialEq, Eq)] pub(crate) enum WalGc { Skip, Paced, Full } }
def_fns! {
    pub async fn compact_l0_to_l1_opts(st: &Osc, ca: &Tc, co: &Mc, gc_ts: Lsn, cfg: &Sc, force: bool) -> OptM {
        let (lim, cancel) = (CompactionIoLimiter::new(cfg.compaction_io_limit_bytes_per_sec), || co.is_fenced());
        CompactionCtx { store: st, cache: ca, coord: co, cfg, limiter: &lim, cancel: &cancel, on_manifest: &|_| {}, global_gc_safepoint: 0, active_watermark: &|| u64::MAX, sst_refs: None }
            .compact_l0_to_l1(gc_ts, force).await
    }
    pub async fn compact_level_if_over_budget(st: &Osc, ca: &Tc, co: &Mc, gc_ts: Lsn, cfg: &Sc, src: usize, bud: u64) -> OptM {
        let (lim, cancel) = (CompactionIoLimiter::new(cfg.compaction_io_limit_bytes_per_sec), || co.is_fenced());
        CompactionCtx { store: st, cache: ca, coord: co, cfg, limiter: &lim, cancel: &cancel, on_manifest: &|_| {}, global_gc_safepoint: 0, active_watermark: &|| u64::MAX, sst_refs: None }
            .compact_level(gc_ts, src, bud).await
    }
    pub async fn run_gc(st: &Osc, co: &Mc, grace: u64) -> R<usize> { run_gc_cycle(st, co, grace, &|_| {}, WalGc::Full).await }
    pub(crate) async fn run_gc_cycle(store: &Osc, coord: &Mc, grace: u64, on_manifest: &(dyn Fn(Mf) + Send + Sync), wal_gc: WalGc) -> R<usize> { run_gc_cycle_with_refs(store, coord, grace, ORPHAN_SST_GRACE_SECS, None, on_manifest, wal_gc).await }
    pub(crate) async fn run_gc_cycle_with_refs(
        store: &Osc, coord: &Mc, grace: u64, orphan_sst_grace_secs: u64,
        sst_refs: Option<&Arc<dyn crate::split::SstRefTracker>>, on_manifest: &(dyn Fn(Mf) + Send + Sync), wal_gc: WalGc,
    ) -> R<usize> {
    bail_if!(coord.is_fenced(), E::WriterFenced); let (mut m, bk, now) = (coord.current().await, coord.backend(), now_unix_secs());
    when!(has_newer_ep(coord, &m).await? => coord.mark_fenced(); return Err(E::WriterFenced));
    let is_old = |mt: Option<u64>| mt.map_or(grace == 0, |t| now.saturating_sub(t) >= grace); let (mut del, mut exp) = (0usize, BTreeSet::new());
    for obj in &m.retired_objects {
        bail_if!(coord.is_fenced(), E::WriterFenced); let old = now.saturating_sub(obj.retired_at_unix_secs) >= grace;
        if !old { continue; }
        // Phase F2: Fail closed against deleting any retired SST that still has an active cross-LS pin.
        if let Some(tracker) = sst_refs && !matches!(tracker.has_active_ref(&obj.path).await, Ok(false)) {
            continue;
        }
        when!(store.delete(&obj.path).await.is_ok() => exp.insert(obj.path.clone()); del += 1);
    }
    if !exp.is_empty() {
        match coord.update(|cm| cm.retired_objects.retain(|o| !exp.contains(&o.path))).await {
            Ok(u) => { on_manifest(u.clone()); m = u; }
            Err(E::WriterFenced) => return Err(E::WriterFenced), Err(_) => {}
        }
    }
    bail_if!(coord.is_fenced(), E::WriterFenced); let need_w = wal_gc != WalGc::Skip && (m.last_flushed_wal_seq > 16 || bk.uses_epoch_paths());
    let wal_objs = pick!(need_w => store.list_prefix_with_meta("wal/").await.ok() ; None); let mut pruned = 0u64;
    if m.last_flushed_wal_seq > 16 && let Some(es) = &wal_objs {
        let cut = m.last_flushed_wal_seq - 16; let (mut by_s, mut contig) = (BTreeMap::<u64, Vec<(&str, Option<u64>)>>::new(), cut);
        for (p, mt) in es {
            if let Some((_, f, end)) = pack_bounds(p) {
                when!(!is_old(*mt) && f <= cut => contig = contig.min(f.saturating_sub(1)));
                when!(end <= cut => by_s.entry(end).or_default().push((p, *mt)));
            } else if let Some((_, s)) = parse_any_wal_path(p) && s <= cut { by_s.entry(s).or_default().push((p, *mt)); }
        }
        for (&s, objs) in &by_s { when!(!objs.iter().all(|(_, mt)| is_old(*mt)) => contig = contig.min(s.saturating_sub(1)); break); }
        if contig > 0 {
            bail_if!(coord.is_fenced(), E::WriterFenced); match bk.prune_wal_index_le(contig, m.writer_epoch).await {
                Ok(()) => {
                    pruned = contig; bail_if!(coord.is_fenced(), E::WriterFenced);
                    let ps: Vec<_> = by_s.range(..=contig).flat_map(|(_, o)| o.iter().map(|(p, _)| *p)).collect();
                    del += store.delete_pruned_wals(&ps, wal_gc == WalGc::Paced, || coord.is_fenced()).await?;
                }
                Err(E::WriterFenced) => { coord.mark_fenced(); return Err(E::WriterFenced); }
                Err(_) => {}
            }
        }
    }
    // BUG-68: never prune etcd manifest log entries while historical snapshots are pinned.
    let min_mid = pick!(m.pinned_snapshots.is_empty() => m.manifest_id.saturating_sub(1000) ; 0);
    if min_mid > 0 && let Err(E::WriterFenced) = bk.prune_manifest_index_le(min_mid, m.writer_epoch).await {
        coord.mark_fenced(); return Err(E::WriterFenced);
    }
    // R6-S5: Prune stale manifest metadata (`dropped_tenants`, `mvcc_lock_tables`, `epoch_wal_history`)
    // once all SSTs/WALs referencing them have been fully compacted/pruned.
    let has_prunable_meta = m.dropped_tenants.iter().any(|(&t, &d)| can_prune_dropped_tenant(&m, t, d))
        || m.mvcc_lock_tables.iter().any(|&(tid, tbl)| {
            let pfx = encode_mvcc_lock_table_prefix(tid, tbl);
            !m.l0_ssts.iter().chain(m.levels.iter().flatten()).any(|s| sst_overlaps_prefix(s, &pfx))
        }) || (pruned > 0 && m.pinned_snapshots.is_empty() && m.epoch_wal_history.iter().any(|r| r.last_wal_seq <= pruned));
    if has_prunable_meta && !coord.is_fenced() {
        match coord.try_update(|cm| {
            let mut changed = false; let prune_t: Vec<Tid> = cm.dropped_tenants.iter()
                .filter_map(|(&t, &d)| can_prune_dropped_tenant(cm, t, d).then_some(t)).collect();
            if !prune_t.is_empty() { for t in prune_t { cm.dropped_tenants.remove(&t); } changed = true; }
            let prune_lt: Vec<(Tid, Tbl)> = cm.mvcc_lock_tables.iter().copied().filter(|&(tid, tbl)| {
                    let pfx = encode_mvcc_lock_table_prefix(tid, tbl);
                    !cm.l0_ssts.iter().chain(cm.levels.iter().flatten()).any(|s| sst_overlaps_prefix(s, &pfx))
                }).collect();
            if !prune_lt.is_empty() { for k in prune_lt { cm.mvcc_lock_tables.remove(&k); } changed = true; }
            if pruned > 0 && cm.pinned_snapshots.is_empty() {
                let before = cm.epoch_wal_history.len(); cm.epoch_wal_history.retain(|r| r.last_wal_seq > pruned);
                if cm.epoch_wal_history.len() < before { changed = true; }
            }
            changed
        }).await {
            Ok(Some(u)) => { on_manifest(u.clone()); m = u; }
            Ok(None) => {}
            Err(E::WriterFenced) => return Err(E::WriterFenced), Err(_) => {}
        }
    }
    // Phase 2.5: Sweep orphan `sst/` files older than `orphan_sst_grace_secs` (default 24h)
    // that are unreferenced by the live manifest, pinned snapshots, or active shared-SST refcounts.
    // Fail closed on transient coordinator errors, and list `sst/` BEFORE reading a fresh manifest
    // (BUG-24 invariant) so concurrently installed split/flush SSTs are guaranteed to be in `m_fresh`.
    let newer_ep = has_newer_ep(coord, &m).await.unwrap_or(true); if !coord.is_fenced()
        && !newer_ep && let Ok(sst_objs) = store.list_prefix_with_meta("sst/").await
    {
        let m_fresh = coord.current().await; let has_untracked_shared = sst_refs.is_none()
            && m_fresh.sst_clips.values().any(|c| c.shared_ref_id.is_some());
        if m_fresh.pinned_snapshots.is_empty() && !coord.is_fenced() && !has_untracked_shared && !has_newer_ep(coord, &m_fresh).await.unwrap_or(true)
        {
            let mut live_ssts: HashSet<String> = m_fresh.l0_ssts.iter().chain(m_fresh.levels.iter().flatten()).map(|s| s.path.clone()).collect();
            live_ssts.extend(m_fresh.retired_objects.iter().map(|o| o.path.clone())); for (path, mtime) in sst_objs {
                bail_if!(coord.is_fenced(), E::WriterFenced); if !path.ends_with(".sst") || live_ssts.contains(&path) { continue; }
                let old_enough = mtime.map_or(orphan_sst_grace_secs == 0, |t| { now.saturating_sub(t) >= orphan_sst_grace_secs });
                if !old_enough { continue; }
                if let Some(tr) = sst_refs && tr.has_active_ref(&path).await.unwrap_or(true)
                { continue; }
                if store.delete(&path).await.is_ok() { del += 1; }
            }
        }
    }
    let stop = !bk.uses_epoch_paths() || coord.is_fenced() || newer_ep; ret_if!(stop, Ok(del));
    let ep = m.writer_epoch; let is_orph = |e: u64, id: u64, lo: u64, hi: u64| id > lo && (e < ep || (e == ep && id <= hi));
    let parse_w = |p: &str| parse_epoch_wal_path(p).or_else(|| pack_end(p)); if let Some(es) = wal_objs
        && es.iter().any(|(p, mt)| is_old(*mt) && parse_w(p).is_some_and(|(e, s)| e <= ep && s > pruned))
        && let Ok(cw) = bk.list_wal_refs_after(0).await
    {
        let min_w = cw.first().map_or(pruned, |r| r.wal_seq.saturating_sub(1)).max(pruned);
        let max_w = cw.last().map_or(m.last_flushed_wal_seq, |r| r.wal_seq).max(m.last_flushed_wal_seq);
        let (mut canon, mut np) = (HashSet::with_capacity(cw.len()), HashMap::with_capacity(cw.len())); for r in cw {
            let base = r.object_path.split('#').next().unwrap_or(&r.object_path).to_string();
            when!(!base.ends_with(PENDING_SUFFIX) => np.insert(r.wal_seq, base.clone())); canon.insert(base);
        }
        del += sweep_orphans(store, coord, es, &canon, is_old, |p| {
            if let Some((e, f, end)) = pack_bounds(p) {
                // BUG-71 & BUG-107: preserve in-flight `.wpack` while any covered seq is pending.
                let lo = f.max(min_w.saturating_add(1)); end > min_w && e <= ep && (lo..=end).all(|s| np.get(&s).is_some_and(|c| c != p))
            } else { parse_epoch_wal_path(p).is_some_and(|(e, s)| is_orph(e, s, min_w, max_w)) }
        }).await?;
    }
    // BUG-24: list S3 BEFORE etcd manifest refs.
    if let Ok(es) = store.list_prefix_with_meta("manifest/").await && let Ok(cm) = bk.list_manifest_refs().await && !cm.is_empty()
    {
        let lo = cm.first().map_or(u64::MAX, |r| r.manifest_id.saturating_sub(1)).max(min_mid);
        let hi = m.manifest_id.min(cm.last().map_or(0, |r| r.manifest_id));
        let canon: HashSet<String> = cm.into_iter().map(|r| r.object_path).collect(); del += sweep_orphans(store, coord, es, &canon, is_old, |p| {
            parse_epoch_manifest_path(p).is_some_and(|(e, id)| is_orph(e, id, lo, hi))
        }).await?;
    }
    Ok(del)
    }
    async fn has_newer_ep(co: &Mc, m: &Mf) -> R<bool> {
        Ok(co.backend().load_latest_manifest_after(m.manifest_id).await?.is_some_and(|x| x.writer_epoch > m.writer_epoch))
    }
    async fn sweep_orphans(st: &Osc, co: &Mc, es: Vec<(String, Option<u64>)>, canon: &HashSet<String>, is_old: impl Fn(Option<u64>) -> bool, pred: impl Fn(&str) -> bool) -> R<usize> {
        let mut del = 0;
        for (p, mt) in es { bail_if!(co.is_fenced(), E::WriterFenced); when!(pred(&p) && !canon.contains(&p) && is_old(mt) && st.delete(&p).await.is_ok() => del += 1); }
        Ok(del)
    }
}
#[cfg(test)]
use { B as Bytes, Ev as EntryValue, Mc as ManifestCoordinator, Mf as Manifest, Osc as ObjectStoreClient, R as DbResult, Tc as TieredCache };
#[tokio::test]
async fn uploaded_blocks_serve_the_same_mvcc_versions_as_cold_storage_without_readback() {
    use simpledb_common::{codec::encode_mvcc_key, config::ObjectStoreConfig};
    let (store, cache, mut b) = (
        ObjectStoreClient::new(&ObjectStoreConfig::Memory).unwrap(), TieredCache::new(1024 * 1024, None), SstBuilder::new(4096, 10),
    ); for id in 0..200 {
        let key = format!("data/{id:04}"); b.add(encode_mvcc_key(key.as_bytes(), 9), EntryValue::Delete).unwrap();
        b.add(encode_mvcc_key(key.as_bytes(), 3), EntryValue::Put(Bytes::from(key))).unwrap();
    }
    let sst = write_sst_prefixed(&store, 0, "l0", "", b, Some(&cache)).await.unwrap(); for (i, c) in [cache, TieredCache::new(1024 * 1024, None)]
        .into_iter().enumerate()
    {
        let r = SstReader::open(store.clone(), c.clone(), &sst, 0).await.unwrap(); for key in ["data/0000", "data/0100", "data/0199"] {
            assert_eq!(r.get_latest_visible(key.as_bytes(), 10).await.unwrap(), Some((9, EntryValue::Delete)));
            assert_eq!(r.get_latest_visible(key.as_bytes(), 6).await.unwrap(), Some((3, EntryValue::Put(Bytes::from_static(key.as_bytes())))));
            assert!(r.get_latest_visible(key.as_bytes(), 2).await.unwrap().is_none());
        }
        let m = store.metrics(); assert_eq!(m.gets + m.range_gets == 0, i == 0); if i == 0 {
            assert!(c.retire_sst(&sst.id).await > 1);
            assert_eq!(r.get_latest_visible(b"data/0100", 6).await.unwrap(), Some((3, EntryValue::Put(Bytes::from_static(b"data/0100")))));
            assert!(store.metrics().range_gets > m.range_gets);
        }
    }
}
#[tokio::test]
async fn test_bug107_wpack_gc_preserves_inflight_archive_while_pending_exists() {
    use crate::coord::{ManifestEntryRef, MetadataCommitBackend, WalEntryRef};
    use crate::store::ConditionalPutError;
    use simpledb_common::config::ObjectStoreConfig;
    use std::sync::Arc;
    struct MockEpochBackend { manifest: parking_lot::Mutex<Manifest>, wal_refs: parking_lot::Mutex<Vec<WalEntryRef>> }
    #[async_trait::async_trait]
    impl MetadataCommitBackend for MockEpochBackend {
        fn uses_epoch_paths(&self) -> bool { true }
        async fn load_latest_manifest(&self) -> DbResult<Option<Manifest>> { Ok(Some(self.manifest.lock().clone())) }
        async fn open_and_fence_manifest(&self, _lease_term: u64, _ha_lease_id: Option<i64>) -> DbResult<(Manifest, u64)> { Ok((self.manifest.lock().clone(), 1)) }
        async fn commit_manifest(&self, next: &Manifest, _expected_epoch: u64, expected_rev: u64) -> Result<u64, ConditionalPutError> { *self.manifest.lock() = next.clone(); Ok(expected_rev + 1) }
        async fn load_latest_manifest_after(&self, _after_id: u64) -> DbResult<Option<Manifest>> { Ok(None) }
        async fn list_manifest_refs(&self) -> DbResult<Vec<ManifestEntryRef>> { Ok(Vec::new()) }
        async fn commit_wal_segment(&self, _seg_meta: &WalEntryRef, _encoded_bytes: Bytes, _expected_epoch: u64) -> Result<(), ConditionalPutError> { Ok(()) }
        async fn list_wal_refs_after(&self, after_seq: u64) -> DbResult<Vec<WalEntryRef>> {
            Ok(self.wal_refs.lock().iter().filter(|r| r.wal_seq > after_seq).cloned().collect())
        }
        async fn get_wal_ref(&self, seq: u64) -> DbResult<Option<WalEntryRef>> { Ok(self.wal_refs.lock().iter().find(|r| r.wal_seq == seq).cloned()) }
        async fn prune_wal_index_le(&self, _max_wal_seq: u64, _expected_epoch: u64) -> DbResult<()> { Ok(()) }
    }
    let store = ObjectStoreClient::new(&ObjectStoreConfig::Memory).unwrap();
    let inflight_pack = format!("wal/e{:010}_s{:020}_f{:020}_{}.wpack", 1, 5, 1, Ulid::new());
    let winning_pack = format!("wal/e{:010}_s{:020}_f{:020}_{}.wpack", 1, 6, 1, Ulid::new());
    assert_eq!(crate::wal_archive::pack_bounds(&inflight_pack), Some((1, 1, 5)));
    assert_eq!(crate::wal_archive::pack_bounds(&winning_pack), Some((1, 1, 6))); store
        .put(&inflight_pack, Bytes::from_static(b"inflight-wpack")).await.unwrap();
    store.put(&winning_pack, Bytes::from_static(b"winning-wpack")).await.unwrap();
    let mut manifest = Manifest::initial(); manifest.manifest_id = 1; manifest.writer_epoch = 1; manifest.last_flushed_wal_seq = 0;
    // Case 1: All seqs 1..=5 are still `*_pending.wal` (in-flight archive uploaded pack before etcd txn).
    let pending_refs: Vec<WalEntryRef> = (1..=5).map(|seq| WalEntryRef {
            wal_seq: seq, writer_epoch: 1, max_ts: seq, commit_unix_ms: 1,
            object_path: format!("wal/e0000000001_s{seq:020}_pending.wal"), is_fence_marker: false, content_digest: None,
        }).collect();
    let backend = Arc::new(MockEpochBackend { manifest: parking_lot::Mutex::new(manifest), wal_refs: parking_lot::Mutex::new(pending_refs) });
    let coord = ManifestCoordinator::open_with_backend(backend.clone(), Arc::new(std::sync::atomic::AtomicBool::new(false)), 1, None).await
    .unwrap(); let _ = run_gc(&store, &coord, 0).await.unwrap();
    assert!(store.get(&inflight_pack).await.unwrap().is_some(), "BUG-107: in-flight .wpack MUST NOT be deleted while seqs 1..=5 are *_pending.wal");
    // Case 2: Partial publish (1..=3 published to winning_pack, 4..=5 still *_pending.wal) -> MUST preserve.
    { let mut refs = backend.wal_refs.lock(); for r in refs.iter_mut() { if r.wal_seq <= 3 { r.object_path = format!("{winning_pack}#0:10"); } } }
    let _ = run_gc(&store, &coord, 0).await.unwrap();
    assert!(store.get(&inflight_pack).await.unwrap().is_some(), "BUG-107: .wpack MUST NOT be deleted while any covered seq is still *_pending.wal");
    // Case 3: All seqs 1..=5 published to a distinct non-pending canonical archive -> orphan deleted cleanly.
    { let mut refs = backend.wal_refs.lock(); for r in refs.iter_mut() { r.object_path = format!("{winning_pack}#0:10"); } }
    let _ = run_gc(&store, &coord, 0).await.unwrap(); assert!(
        store.get(&inflight_pack).await.unwrap().is_none(), "superseded orphan .wpack must be garbage-collected once all seqs are published elsewhere"
    ); assert!(store.get(&winning_pack).await.unwrap().is_some(), "canonical winning .wpack must remain intact");
}
