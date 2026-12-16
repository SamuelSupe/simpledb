use crate::cache::TieredCache;
use crate::compaction::SstRoller;
use crate::coord::{MetadataCommitBackend as Mcb, build_metadata_backend, read_wal};
use crate::manifest::{
    Manifest as Mf, manifest_path, parse_any_manifest_path, parse_epoch_manifest_path,
    parse_manifest_id,
};
use crate::memtable::{EntryValue as Ev, MemTable};
use crate::prelude::*;
use crate::sstable::{HeapMerger, MergeSource, is_level_disjoint, push_clipped_sst_sources};
use crate::store::ObjectStoreClient as Osc;
use crate::wal::{WalSegment, WriteOp, parse_any_wal_path, parse_wal_seq};
use crate::{load_parallel, lock_table_id};
use serde::Serialize;
use simpledb_common::codec::{decode_mvcc_key, extract_tenant_id, is_mvcc_lock_key};
use simpledb_common::config::{
    CoordinatorConfig as Ccfg, EtcdCoordMode, ObjectStoreConfig as Ocfg,
};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

def_enum! { #[derive(Debug, Clone, Copy)] pub enum PitrTarget { Lsn(Lsn), TimestampMs(u64) } }
def_struct! {
    #[derive(Debug, Clone, Serialize)]
    pub struct PitrReport {
        pub resolved_target_lsn: Lsn, pub keys_restored: u64, pub sst_bytes: u64, pub manifest_id: u64,
    }
    struct Loader<'a>(&'a Osc, Option<&'a dyn Mcb>, &'a [(u64, String)], &'a [(u64, String)], HashMap<usize, Mf>, HashMap<usize, WalSegment>);
}
impl<'a> Loader<'a> {
    def_fns! {
        async fn wal(&mut self, i: usize) -> R<&WalSegment> {
            if !self.5.contains_key(&i) {
                let (seq, path) = &self.3[i];
                let raw = read_wal(self.0, self.1, *seq, path).await?.ok_or_else(|| sto(format!("PITR missing WAL: {path}")))?;
                let seg = WalSegment::decode(&raw)?;
                bail_if!(seg.wal_seq != *seq, cor("PITR WAL sequence mismatch"));
                self.5.insert(i, seg);
            }
            Ok(&self.5[&i])
        }
        async fn mf(&mut self, i: usize) -> R<&Mf> {
            if !self.4.contains_key(&i) {
                let raw = self.0.get(&self.2[i].1).await?.ok_or_else(|| sto("missing manifest"))?;
                self.4.insert(i, Mf::decode(&raw)?);
            }
            Ok(&self.4[&i])
        }
    }
}
macro_rules! bsearch_async {
    ($len:expr, |$mid:ident| $cond:expr) => {{
        let (mut lo, mut hi) = (0usize, $len);
        while lo < hi {
            let $mid = lo + (hi - lo) / 2;
            if $cond {
                lo = $mid + 1;
            } else {
                hi = $mid;
            }
        }
        lo
    }};
}
def_fns! {
    pub async fn restore_pitr(src: &Ocfg, dst: &Ocfg, target: PitrTarget) -> R<PitrReport> {
        restore_pitr_with_coord(src, &Ccfg::ObjectStore, dst, target).await
    }
    pub async fn restore_pitr_with_coord(src_cfg: &Ocfg, coord: &Ccfg, dst_cfg: &Ocfg, target: PitrTarget) -> R<PitrReport> {
        let (src, dst) = (Osc::offline_source(src_cfg)?, Osc::new(dst_cfg)?);
        let meta = match coord { Ccfg::Etcd(ec) if ec.mode == EtcdCoordMode::Full => Some(build_metadata_backend(coord, src.clone()).await?), _ => None };
        restore_pitr_with_backends(src, meta, dst, target).await
    }
    pub(crate) async fn discover_offline_history(src: &Osc) -> R<(Vec<(u64, String)>, Vec<(u64, String)>)> {
        let raw_ms = src.list_prefix("manifest/").await?;
        when!(raw_ms.iter().any(|p| parse_epoch_manifest_path(p).is_some()) => return discover_offline_epoch_history(src, &raw_ms).await);
        let mut ms: Vec<_> = raw_ms.into_iter().filter_map(|p| parse_manifest_id(&p).map(|i| (i, p))).collect();
        let mut ws: Vec<_> = src.list_prefix("wal/").await?.into_iter().filter_map(|p| parse_wal_seq(&p).map(|s| (s, p))).collect();
        ms.sort_by_key(|x| x.0); ws.sort_by_key(|x| x.0);
        Ok((ms, ws))
    }
    pub(crate) async fn discover_offline_epoch_history(src: &Osc, all_ms: &[String]) -> R<(Vec<(u64, String)>, Vec<(u64, String)>)> {
    let (mut wals, mut weps) = (BTreeMap::<u64, Vec<(Option<Epoch>, String)>>::new(), HashSet::new());
    for p in src.list_prefix("wal/").await? {
        if let Some((ep, _)) = crate::wal_archive::pack_end(&p) {
            if let Some(raw) = src.get(&p).await? {
                match crate::wal_archive::pack_entries(&p, &raw) {
                    Ok(es) => {
                        weps.insert(ep);
                        for (s, q) in es { wals.entry(s).or_default().push((Some(ep), q)); }
                    }
                    Err(e) => tracing::warn!(path = %p, error = %e, "skipping corrupt WAL archive"),
                }
            }
        } else if let Some((ep, seq)) = parse_any_wal_path(&p) {
            when!(let Some(e) = ep => weps.insert(e));
            wals.entry(seq).or_default().push((ep, p));
        }
    }
    let mut by_ep = BTreeMap::<Epoch, (HashSet<u64>, u64, Vec<(u64, String)>)>::new();
    for p in all_ms {
        if let Some((ep, id)) = parse_any_manifest_path(p) {
            let e = by_ep.entry(ep.unwrap_or(0)).or_default();
            e.0.insert(id); e.2.push((id, p.clone()));
            e.1 = e.1.max(id);
        }
    }
    bail_if!(by_ep.is_empty(), sto("source storage has no manifest to restore"));
    let (mut chosen, mut fb) = (None, None);
    for (&ep, (mids, max_id, items)) in by_ep.iter().rev() {
        let cands: Vec<_> = items.iter().filter(|(i, _)| *i == *max_id).map(|(_, p)| p.clone()).collect();
        let dec = load_parallel(cands, 16, |p| {
            let s = src.clone();
            async move { s.get(&p).await?.map(|r| Mf::decode(&r).map(|m| (p, m))).transpose() }
        }).await?;
        let best = dec.into_iter().max_by(|(pa, ma), (pb, mb)| {
            // For the same `(writer_epoch, manifest_id)`, prefer the earliest ULID
            // (the first uploader is the CAS winner; later ULIDs are failed retries).
            (ma.writer_epoch, ma.manifest_id, std::cmp::Reverse(pa.as_str()))
                .cmp(&(mb.writer_epoch, mb.manifest_id, std::cmp::Reverse(pb.as_str())))
        });
        if let Some((p, m)) = best {
            let ok = weps.contains(&m.writer_epoch)
                || (ep > 0 && mids.len() >= 2)
                || m.epoch_wal_history.iter().any(|r| r.writer_epoch == m.writer_epoch);
            when!(ok => chosen = Some((p, m)); break);
            fb.get_or_insert((p, m));
        }
    }
    let (tp, tm) = chosen.or(fb).ok_or_else(|| sto("source storage has no manifest to restore"))?;
    let (mut chain, mut vis) = (vec![(tm.manifest_id, tp.clone())], HashSet::from([tp]));
    let (tip_ep, hist, mut cur) = (tm.writer_epoch, tm.epoch_wal_history, tm.prev_manifest_path);
    while let Some(p) = cur {
        brk_if!(!vis.insert(p.clone()));
        let raw = some_or!(src.get(&p).await? => break);
        let m = Mf::decode(&raw)?;
        chain.push((m.manifest_id, p));
        cur = m.prev_manifest_path;
    }
    chain.sort_by_key(|x| x.0);
    let max_r = hist.iter().map(|r| r.last_wal_seq).max().unwrap_or(0);
    let mut canon = Vec::with_capacity(wals.len());
    for (seq, opts) in wals {
        let exp = hist.iter().filter(|r| seq >= r.first_wal_seq && seq <= r.last_wal_seq)
            .map(|r| r.writer_epoch).max().or_else(|| (seq > max_r).then_some(tip_ep));
        let sel = if let Some(e) = exp {
            opts.iter().rev().find(|(x, _)| *x == Some(e)).or_else(|| opts.iter().find(|(x, _)| x.is_none()))
        } else {
            opts.iter().find(|(x, _)| x.is_none()).or_else(|| (opts.len() == 1).then(|| &opts[0]))
        };
        when!(let Some((_, p)) = sel => canon.push((seq, p.clone())));
    }
    Ok((chain, canon))
    }
    pub async fn restore_pitr_with_backends(src: Osc, meta: Option<Arc<dyn Mcb>>, dst: Osc, target: PitrTarget) -> R<PitrReport> {
    let dirty = !dst.list_prefix("manifest/").await?.is_empty() || !dst.list_prefix("wal/").await?.is_empty();
    bail_if!(dirty, sto("PITR target storage must be empty"));
    let cache = TieredCache::new(16 << 20, None);
    let (ms, ws) = if let Some(ref mb) = meta && mb.uses_epoch_paths() {
        mb.pitr_barrier().await?;
        let mut ms: Vec<_> = mb.list_manifest_refs().await?.into_iter().map(|r| (r.manifest_id, r.object_path)).collect();
        let mut ws: Vec<_> = mb.list_wal_refs_after(0).await?.into_iter().map(|r| (r.wal_seq, r.object_path)).collect();
        ms.sort_by_key(|x| x.0); ws.sort_by_key(|x| x.0);
        (ms, ws)
    } else {
        discover_offline_history(&src).await?
    };
    bail_if!(ms.is_empty(), sto("source storage has no manifest to restore"));
    let mut ld = Loader(&src, meta.as_deref(), &ms, &ws, HashMap::new(), HashMap::new());
    let latest = ld.mf(ms.len() - 1).await?.clone();
    let t_lsn = match target {
        PitrTarget::Lsn(l) => l,
        PitrTarget::TimestampMs(tms) => {
            let lo = bsearch_async!(ws.len(), |i| ld.wal(i).await?.commit_unix_ms <= tms);
            let mut best = None::<Lsn>;
            if lo > 0 {
                let le = ws[lo - 1].0;
                if lo < ws.len() {
                    let next_le = le.checked_add(1).ok_or_else(|| cor("u64 sequence overflow"))?;
                    bail_if!(ws[lo].0 > next_le, sto(format!("PITR WAL discontinuity at {tms}")));
                }
                let gap = lo == ws.len() && latest.last_flushed_wal_seq > le
                    && (latest.last_flushed_unix_ms == 0 || latest.last_flushed_unix_ms > tms);
                bail_if!(gap, sto(format!("PITR WAL discontinuity at {tms} before flush")));
            }
            for i in (0..lo).rev() {
                let s = ld.wal(i).await?;
                when!(!s.is_fence_marker && s.commit_unix_ms > 0 && s.commit_unix_ms <= tms =>
                    best = Some(s.max_ts); break);
            }
            if latest.last_flushed_unix_ms > 0 {
                if latest.last_flushed_unix_ms <= tms {
                    let post = ws.partition_point(|(s, _)| *s <= latest.last_flushed_wal_seq);
                    bail_if!(post < ws.len() && ws[post].0 > latest.last_flushed_wal_seq.saturating_add(1), sto(format!("PITR WAL discontinuity at {tms}")));
                    let ft = latest.last_flushed_ts;
                    best = Some(best.map_or(ft, |b| b.max(ft)));
                } else {
                    let mlo = bsearch_async!(ms.len(), |i| ld.mf(i).await?.last_flushed_unix_ms <= tms);
                    for i in (0..mlo).rev() {
                        let m = ld.mf(i).await?;
                        if m.last_flushed_unix_ms > 0 && m.last_flushed_unix_ms <= tms {
                            let ok = m.last_flushed_wal_seq.checked_add(1).is_some_and(|n| ws.binary_search_by_key(&n, |x| x.0).is_ok());
                            when!(ok => best = Some(best.map_or(m.last_flushed_ts, |b| b.max(m.last_flushed_ts))));
                            break;
                        }
                    }
                }
            }
            best.ok_or_else(|| sto(format!("PITR timestamp {tms} precedes retained history")))?
        }
    };
    let mut chosen = if latest.min_retained_gc_ts <= t_lsn {
        latest
    } else {
        let lo = bsearch_async!(ms.len(), |i| ld.mf(i).await?.min_retained_gc_ts <= t_lsn);
        bail_if!(lo == 0, sto(format!("PITR target {t_lsn} < GC watermark {}", latest.min_retained_gc_ts)));
        ld.mf(lo - 1).await?.clone()
    };
    let (mut replay_wals, start_seq) = (Vec::new(), chosen.last_flushed_wal_seq.checked_add(1).ok_or_else(|| cor("u64 sequence overflow"))?);
    if t_lsn > chosen.last_flushed_ts {
        let (mut exp, mut cov) = (start_seq, chosen.last_flushed_ts);
        for i in ws.partition_point(|(s, _)| *s < start_seq)..ws.len() {
            let s = ld.wal(i).await?.clone();
            bail_if!(s.wal_seq > exp && cov < t_lsn, sto(format!("PITR missing wal_seq {exp}")));
            let need_m = s.required_manifest_id > chosen.manifest_id && s.min_ts <= t_lsn;
            bail_if!(need_m, sto(format!("PITR WAL {} needs newer manifest", s.wal_seq)));
            (exp, cov) = (s.wal_seq.checked_add(1).ok_or_else(|| cor("u64 sequence overflow"))?, cov.max(s.max_ts));
            let past = s.min_ts > t_lsn && !s.is_fence_marker;
            when!(!past => replay_wals.push(s));
            brk_if!(cov >= t_lsn && past);
        }
        bail_if!(cov < t_lsn, sto(format!("PITR target {t_lsn} exceeds WAL coverage {cov}")));
    }
    let rmem = Arc::new(MemTable::new());
    for seg in &replay_wals {
        chosen.merge_drops(seg.dropped_tenants.iter().copied().filter(|&(_, d)| d <= t_lsn));
        for rec in seg.records.iter().filter(|r| r.commit_ts <= t_lsn) {
            for op in &rec.ops {
                let (uk, v) = pick!(let WriteOp::Put { key, value } = op =>
                    (key.as_ref(), Ev::Put(value.clone())) ; (op.key().as_ref(), Ev::Delete));
                rmem.insert(uk, rec.commit_ts, v, seg.wal_seq);
            }
        }
    }
    let mut srcs = Vec::new();
    when!(!rmem.is_empty() => srcs.push((MergeSource::Mem(rmem.cursor_all()), None)));
    let l0: Vec<_> = chosen.l0_ssts.iter().rev().filter(|s| s.min_ts <= t_lsn).cloned().collect();
    push_clipped_sst_sources(&mut srcs, &src, &cache, 256 << 10, &l0, &chosen.sst_clips, false).await?;
    for lvl in &chosen.levels {
        let el: Vec<_> = lvl.iter().filter(|s| s.min_ts <= t_lsn).cloned().collect();
        push_clipped_sst_sources(&mut srcs, &src, &cache, 256 << 10, &el, &chosen.sst_clips, is_level_disjoint(&el)).await?;
    }
    let (mut mg, mut roller) = (HeapMerger::new(srcs).await?, SstRoller::new(&dst, None, 1, "compacted", (64 << 10, 10)));
    let (mut emit, mut restored, mut lts) = (None::<B>, 0u64, BTreeSet::new());
    while let Some((ik, val, idx)) = mg.pop() {
        let (uk, ts) = decode_mvcc_key(&ik)?;
        // STOR-P0-6: Enforce `sst_clips` during PITR!
        when!(!mg.clip_allows(idx, uk) => mg.advance(idx, None).await?; continue);
        let dup = emit.as_deref() == Some(uk);
        when!(dup || ts > t_lsn => mg.advance(idx, dup.then_some(uk)).await?; continue);
        let ukb = ik.slice(..uk.len());
        mg.advance(idx, Some(&ukb)).await?;
        emit = Some(ukb.clone());
        let drop = extract_tenant_id(&ukb).is_some_and(|t| chosen.dropped_tenants.get(&t).is_some_and(|&d| d <= t_lsn));
        cont_if!(drop || !matches!(val, Ev::Put(_)));
        when!(is_mvcc_lock_key(&ukb) && ukb.len() >= 14 => lts.insert(lock_table_id(&ukb)));
        roller.add(ukb, ik, val).await?;
        restored += 1;
    }
    let (ssts, _) = roller.finish().await?;
    let sst_bytes = ssts.iter().map(|s| s.file_size).sum();
    let mut dm = Mf::initial();
    (dm.last_flushed_ts, dm.min_retained_gc_ts, dm.levels[0], dm.mvcc_lock_tables) = (t_lsn, t_lsn, ssts, lts);
    dst.put(&manifest_path(dm.manifest_id), dm.encode()?).await?;
    Ok(PitrReport { resolved_target_lsn: t_lsn, keys_restored: restored, sst_bytes, manifest_id: dm.manifest_id })
    }
}
