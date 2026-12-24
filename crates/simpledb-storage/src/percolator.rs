use crate::engine::{StorageEngine, TenantScopedStorage as Tss};
use crate::mvcc_lock::{CellLockTable, LockInsertGuard, LockKind as Lk, MvccLock as Ml, MvccWrite as Mw, MvccWriteKind as Wk};
use crate::{prefix_end_ok, prelude::*, wal::WriteOp as Wo};
use serde::{Deserialize, Serialize};
use simpledb_common::codec::{
    MVCC_SUBTAG_ROW, decode_mvcc_write_logical_into as dec_log, encode_mvcc_data_key as dk_key,
    encode_mvcc_lock_key as lk_key, encode_mvcc_write_key as wk_key,
    encode_mvcc_write_key_prefix as wk_pfx, encode_mvcc_write_subtag_prefix as sub_pfx, mvcc_write_key_prefix_and_ts as wk_parts, prefix_end,
};
use simpledb_common::error::InputError;
use simpledb_common::{Durability as Dur, TableId as Tbl, TenantId as Tid, now_unix_ms};
use std::collections::{BTreeMap, HashMap};
use tokio::sync::OwnedMutexGuard as Omg;

pub const MVCC_INLINE_VALUE_THRESHOLD: usize = 4_096;
const INLINE_MAX: usize = MVCC_INLINE_VALUE_THRESHOLD;
def_enum! {
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub enum MutationKind { Put(B), Delete, LockOnly }
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub enum TxnStatusResult {
        Committed { commit_ts: u64 }, RolledBack,
        Locked { ttl_remaining_ms: u64, min_commit_ts: u64, use_async_commit: bool, secondaries: Vec<(u32, B)> }, LockNotFound,
    }
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub enum SecondaryLockCheck { AllLocked { max_min_commit_ts: u64 }, AlreadyCommitted { commit_ts: u64 }, Aborted }
}
def_struct! {
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct PercolatorMutation { pub logical_key: B, pub kind: MutationKind }
    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct PrewriteRequest {
        pub tenant_id: Tid, pub table_id: Tbl, pub start_ts: u64, pub primary_key: B,
        pub primary_partition: u32, pub ttl_ms: u32, pub use_async_commit: bool,
        pub secondaries: Vec<(u32, B)>, pub min_commit_ts: u64, pub mutations: Vec<PercolatorMutation>,
    }
    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct PrewriteResponse { pub min_commit_ts: u64, pub written_keys: Vec<B> }
    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct RowVersion { pub key: B, pub commit_ts: u64, pub value: Option<B> }
}
use {
    MutationKind as Mk, PercolatorMutation as Pm, PrewriteRequest as Preq,
    PrewriteResponse as Presp, RowVersion as Rv, SecondaryLockCheck as Slc, TxnStatusResult as Tsr,
};
def_fns! {
    fn collapse(mut muts: Vec<Pm>) -> Vec<Pm> {
        ret_if!(muts.len() <= 1, muts); let mut m = BTreeMap::new(); for x in muts.drain(..) { m.insert(x.logical_key, x.kind); }
        m.into_iter().map(|(logical_key, kind)| Pm { logical_key, kind }).collect()
    }
    fn wr_op(key: B, start_ts: u64, kind: Wk, rb: bool) -> R<Wo> { Ok(Wo::put(key, Mw { start_ts, kind, has_overlapped_rollback: rb }.encode()?)) }
    fn chk_sts(s: u64) -> R<()> { bail_if!(s >= u64::MAX - 1, E::SemanticError("start_ts overflow".into())); Ok(()) }
    fn locked_err(l: &Ml) -> E {
        let ttl_ms = l.ttl_remaining_ms(now_unix_ms()).min(u32::MAX as u64) as u32;
        E::KeyLocked { primary_key_hex: hex::encode(&l.primary_key), primary_partition: l.primary_partition, start_ts: l.start_ts, ttl_ms }
    }
}
#[derive(Clone)]
pub struct PercolatorStorage(Arc<dyn StorageEngine>, Arc<CellLockTable>);
// Native SQL uses the LSM timestamp directly. Convert only logical ROW
// boundaries, never treat an index or a physical !commit_ts as a row key.
fn native_row_bound(t: Tid, b: Tbl, key: &[u8]) -> R<B> {
    use simpledb_common::codec as cd;
    let p = sub_pfx(t, b, MVCC_SUBTAG_ROW);
    let rows = cd::encode_table_row_prefix(t,b);
    if key == p { return Ok(rows); }
    if key == prefix_end_ok(&p)? { return prefix_end_ok(&rows); }
    if key.len() <= 15 || key[..15] != p[..15] { return Err(E::WriterFenced); }
    let (logical, rest) = cd::decode_bytes_ascending(&key[15..])?;
    if !rest.is_empty() { return Err(E::WriterFenced); }
    if logical.as_slice() == [MVCC_SUBTAG_ROW + 1] { return prefix_end_ok(&rows); }
    let pk = logical.strip_prefix(&[MVCC_SUBTAG_ROW]).ok_or(E::WriterFenced)?;
    Ok(cd::encode_row_key_from_pk_bytes(t,b,pk))
}
impl PercolatorStorage {
    def_fns! {
        pub fn new(engine: Arc<dyn StorageEngine>) -> Self {
            let lt = engine.lock_table().cloned().unwrap_or_else(|| Arc::new(CellLockTable::new())); Self(engine, lt)
        }
        pub fn lock_table(&self) -> &Arc<CellLockTable> { &self.1 }
        fn sc(&self, tid: Tid) -> Tss { Tss::new(self.0.clone(), tid) }
        fn rw(&self) -> R<()> { bail_if!(self.0.is_read_only(), E::ReadOnly); Ok(()) }
        fn chk_gc(&self, ts: u64) -> R<()> { let sp = self.0.global_gc_safepoint(); bail_if!(sp > 0 && ts <= sp, E::TransactionAborted(format!("ts {ts} <= global_gc_safepoint {sp}"))); Ok(()) }
        async fn lock_lks(&self, t: Tid, b: Tbl, lks: &[B]) -> (Vec<B>, Vec<Omg<()>>) {
            let ks: Vec<_> = lks.iter().map(|k| lk_key(t, b, k)).collect(); let gs = self.1.lock_keys(&ks).await; (ks, gs)
        }
        async fn probe_conflict_and_rb(&self, sc: &Tss, tb: (Tid, Tbl), k: &[u8], s: u64, chk: u64) -> R<(Option<(u64, Mw)>, bool, u64)> {
            let p = wk_pfx(tb.0, tb.1, k); let e = prefix_end_ok(&p)?;
            let (mut conf, mut has_rb_s, mut latest_cts) = (None, false, 0u64); sc.visit_puts(&p, &e, self.0.visible_lsn(), &mut |raw_k, v| {
                let (_, c) = some_or!(wk_parts(raw_k) => return Ok(true)); if latest_cts == 0 { latest_cts = c; }
                if c < s && c < chk { return Ok(false); }
                let w = Mw::decode_bytes(v)?;
                if c >= chk && conf.is_none() && !(w.kind == Wk::Rollback && w.start_ts != s) { conf = Some((c, w.clone())); }
                if c == s && (w.kind == Wk::Rollback || w.has_overlapped_rollback) { has_rb_s = true; }
                Ok(conf.is_none() || c > s)
            }).await?; Ok((conf, has_rb_s, latest_cts))
        }
        async fn conflict(&self, sc: &Tss, tb: (Tid, Tbl), k: &[u8], s: u64, chk: u64) -> R<Option<(u64, Mw)>> {
            let p = wk_pfx(tb.0, tb.1, k);
            self.first_write(sc, &p, &prefix_end_ok(&p)?, |c, w| pick!(c < chk => Some(false) ; pick!(w.kind == Wk::Rollback && w.start_ts != s => None ; Some(true)))).await
        }
        async fn ws(&self, sc: &Tss, tb: (Tid, Tbl), k: &[u8], s: u64) -> R<Option<Option<u64>>> {
            let (lo, hi) = (wk_pfx(tb.0, tb.1, k), prefix_end_ok(&wk_key(tb.0, tb.1, k, s))?);
            Ok(self.first_write(sc, &lo, &hi, |_, w| (w.start_ts == s).then_some(true)).await?.map(|(c, w)| (w.kind != Wk::Rollback).then_some(c)))
        }
        async fn has_rb(&self, sc: &Tss, wk: &B) -> R<bool> {
            Ok(sc.get(wk, self.0.visible_lsn()).await?.and_then(|b| Mw::decode(&b).ok()).is_some_and(|w| w.kind == Wk::Rollback || w.has_overlapped_rollback))
        }
        async fn commit_unlock(&self, sc: &Tss, ops: Vec<Wo>, unl: Vec<B>, s: u64, d: Dur, latches: Vec<Omg<()>>) -> R<()> {
            if ops.is_empty() {
                // An idempotent retry can observe a previous decision without
                // submitting a new WAL batch. It still owes the same durability.
                if matches!(d, Dur::Sync) { self.0.ensure_external_read_durable(self.0.visible_lsn()).await?; }
                unl.iter().for_each(|lk| _ = self.1.remove_if_owned(lk, s)); drop(latches); return Ok(());
            }
            sc.commit_ops_elr(ops, d, Some(Box::new(move || drop(latches)))).await?; unl.iter().for_each(|lk| _ = self.1.remove_if_owned(lk, s));
            Ok(())
        }
        fn required_data(&self, value: Option<B>, read_ts: u64, start_ts: u64) -> R<B> {
            if let Some(v) = value { return Ok(v); }
            // GC can overtake the snapshot between reading the write and its
            // data. A retained base version can be older than the safepoint.
            self.chk_gc(read_ts)?; Err(cor(format!("missing MVCC data for start_ts {start_ts}")))
        }
        pub async fn commit_1pc(&self, t: Tid, b: Tbl, s: u64, muts: Vec<Pm>) -> R<u64> { self.commit_1pc_for_partition(t, b, s, 0, muts).await }
        pub async fn commit_1pc_for_partition(&self, t: Tid, b: Tbl, s: u64, pp: u32, muts: Vec<Pm>) -> R<u64> { self.commit_local(t, s, vec![(b, pp, muts)]).await }
        pub async fn rollback_2pc(&self, t: Tid, b: Tbl, s: u64, ks: &[B]) -> R<()> {
            self.rw()?; let (_, latches) = self.lock_lks(t, b, ks).await; self.rollback_locked(t, b, s, ks, latches).await
        }
        pub async fn resolve_lock(&self, t: Tid, b: Tbl, s: u64, c: u64, ks: &[B]) -> R<usize> {
            let owned; let tg = pick!(ks.is_empty() => { owned = self.1.list_keys_by_start_ts(t, b, s); &owned } ; ks);
            ret_if!(tg.is_empty(), Ok(0)); pick!(c > 0 => self.commit_2pc(t, b, s, c, tg, Dur::Sync).await? ; self.rollback_2pc(t, b, s, tg).await?);
            Ok(tg.len())
        }
        pub async fn mvcc_get(&self, t: Tid, b: Tbl, lk: &[u8], ts: u64) -> R<Option<B>> { Ok(self.mvcc_get_versioned(t, b, lk, ts).await?.map(|(_, v)| v)) }
        pub async fn mvcc_get_dep(&self, t: Tid, b: Tbl, lk: &[u8], ts: u64) -> R<(Option<B>, Lsn)> {
            let (opt, dep) = self.mvcc_get_versioned_dep(t, b, lk, ts).await?;
            Ok((opt.map(|(_, v)| v), dep))
        }
        pub async fn mvcc_get_versioned(&self, t: Tid, b: Tbl, k: &[u8], ts: u64) -> R<Option<(u64, B)>> {
            Ok(self.mvcc_get_versioned_dep(t, b, k, ts).await?.0)
        }
        /// Single-key MVCC read returning `(value, exact_dep_lsn)` where `exact_dep_lsn` is the
        /// highest physical LSN among every storage record that influenced this lookup (CF_WRITE
        /// entries visited including tombstones/rollbacks, CF_DEFAULT data ref, 2PC lock releases,
        /// and catalog/cluster metadata), allowing Primary reads to avoid waiting on unrelated
        /// concurrent 1PC sync writes to other keys on the same Cell.
        pub async fn mvcc_get_versioned_dep(&self, t: Tid, b: Tbl, k: &[u8], ts: u64) -> R<(Option<(u64, B)>, Lsn)> {
            let mut dep = self.1.last_lock_release_lsn()
                .max(self.0.catalog_meta_lsn())
                .max(self.0.cluster_meta_lsn());
            when!(let Some(l) = self.1.record_read_and_check_lock_parts(t, b, k, ts) => return Err(locked_err(&l)));
            let pfx = wk_pfx(t, b, k);
            let mut sk = bytes::BytesMut::with_capacity(pfx.len() + 8); sk.extend_from_slice(&pfx);
            sk.extend_from_slice(&(!ts).to_be_bytes()); let (sc, sk, ek) = (self.sc(t), sk.freeze(), prefix_end_ok(&pfx)?);
            let (hit, w_lsn) = self.first_write_with_lsn(&sc, &sk, &ek, |c, w| (c <= ts && !matches!(w.kind, Wk::Rollback | Wk::Lock)).then_some(true)).await?;
            dep = dep.max(w_lsn);
            let (cts, w) = some_or!(hit => return Ok((None, dep)));
            match w.kind {
                Wk::PutInline(v) => Ok((Some((cts, v)), dep)),
                Wk::PutDataRef => {
                    let value = sc.get_with_ts(&dk_key(t, b, k, w.start_ts), self.0.visible_lsn()).await?;
                    if let Some((d_lsn, _)) = &value { dep = dep.max(*d_lsn); }
                    Ok((Some((cts, self.required_data(value.map(|(_, v)| v), ts, w.start_ts)?)), dep))
                }
                Wk::Delete | Wk::Rollback | Wk::Lock => Ok((None, dep)),
            }
        }
        async fn batch_write_at(&self, sc: &Tss, t: Tid, b: Tbl, lk: &[u8], ts: u64, snap: Lsn) -> R<Option<Mw>> {
            let pfx = wk_pfx(t, b, lk);
            let ek = prefix_end_ok(&pfx)?;
            let mut hit: Option<Mw> = None;
            sc.visit_puts_seek(&pfx, &ek, snap, &mut |raw_k, raw_v, seek_buf| {
                let (_, c) = some_or!(wk_parts(raw_k) => return Ok(crate::VisitAction::Continue));
                if c > ts {
                    self.0.record_table_write_ts(t, b, c);
                    seek_buf.clear();
                    seek_buf.extend_from_slice(&pfx);
                    seek_buf.extend_from_slice(&(!ts).to_be_bytes());
                    return Ok(crate::VisitAction::SeekTo);
                }
                let w = Mw::decode_bytes(raw_v)?;
                if matches!(w.kind, Wk::Rollback | Wk::Lock) {
                    return Ok(crate::VisitAction::Continue);
                }
                hit = Some(w);
                Ok(crate::VisitAction::Stop)
            }).await?;
            Ok(hit)
        }
        /// Batched MVCC point lookup for ordered secondary index lookups: checks locks across all
        /// keys up front in one read barrier + one shard guard, resolves write records, and batches `CF_DEFAULT` fetches.
        pub async fn mvcc_multi_get(&self, t: Tid, b: Tbl, lks: &[B], ts: u64) -> R<Vec<Option<B>>> {
            ret_if!(lks.is_empty(), Ok(Vec::new()));
            if self.0.direct_cell_rows() {
                let keys = lks.iter().map(|k| k.strip_prefix(&[MVCC_SUBTAG_ROW])
                    .map(|pk| simpledb_common::codec::encode_row_key_from_pk_bytes(t,b,pk))
                    .ok_or(E::WriterFenced)).collect::<R<Vec<_>>>()?;
                return self.0.multi_get_raw(&keys, ts.min(self.0.visible_lsn())).await;
            }
            when!(let Some(l) = self.1.record_read_and_check_locks_batch(t, b, lks, ts) => return Err(locked_err(&l)));
            let sc = self.sc(t);
            let mut slots: Vec<Option<Result<B, u64>>> = Vec::with_capacity(lks.len());
            let mut data_keys: Vec<(usize, B, u64)> = Vec::new();
            let snap = self.0.visible_lsn();
            // Keep the original lock barrier and snapshot. Overlap a bounded
            // number of SST misses without reordering results or errors.
            use futures::stream::{self, StreamExt};
            let lookup = |i: usize| self.batch_write_at(&sc, t, b, &lks[i], ts, snap);
            let mut pending = stream::iter(0..lks.len()).map(lookup).buffered(8);
            for (idx, lk) in lks.iter().enumerate() {
                let hit = if lks.len() < 32 {
                    lookup(idx).await?
                } else {
                    pending.next().await.expect("one write lookup per key")?
                };
                match hit {
                    Some(Mw { kind: Wk::PutInline(v), .. }) => slots.push(Some(Ok(v))),
                    Some(Mw { kind: Wk::PutDataRef, start_ts, .. }) => {
                        data_keys.push((idx, dk_key(t, b, lk, start_ts), start_ts));
                        slots.push(Some(Err(start_ts)));
                    }
                    _ => slots.push(None),
                }
            }
            if !data_keys.is_empty() {
                let rks: Vec<B> = data_keys.iter().map(|(_, dk, _)| dk.clone()).collect();
                let fetched = sc.multi_get(&rks, snap).await?;
                if fetched.len() != data_keys.len() { return Err(cor("MVCC multi_get data batch length mismatch")); }
                for ((slot_idx, _, start_ts), val) in data_keys.into_iter().zip(fetched) {
                    slots[slot_idx] = Some(Ok(self.required_data(val, ts, start_ts)?));
                }
            }
            Ok(slots.into_iter().map(|s| s.and_then(|r| r.ok())).collect())
        }
        fn stage_locks(&self, (t, b): (Tid, Tbl), s: u64, ms: &[Pm], mut mk: impl FnMut(&Pm) -> Ml) -> R<(LockInsertGuard, Vec<(B, u8)>)> {
            let (mut g, mut out) = (LockInsertGuard::new(self.1.clone(), s), Vec::with_capacity(ms.len())); for m in ms {
                let lk = lk_key(t, b, &m.logical_key); let st = match self.1.try_insert_tentative(lk.clone(), mk(m)).map_err(|e| locked_err(&e))? {
                    Some(prev) => { let st = pick!(prev.is_some() => 0 ; 1); g.push(lk.clone(), prev); st }
                    None => 2,
                }; out.push((lk, st));
            }
            std::sync::atomic::fence(SC); Ok((g, out))
        }
        pub async fn check_secondary_locks(&self, t: Tid, b: Tbl, s: u64, ks: &[B]) -> R<Slc> {
            self.rw()?; // STOR-P0-3: Fail closed on read-only engines.
            chk_sts(s)?; let ((lks, latches), sc, mut max_min) = (self.lock_lks(t, b, ks).await, self.sc(t), s.saturating_add(1));
            for (k, lk) in ks.iter().zip(&lks) {
                when!(let Some(l) = self.1.get_lock(lk).filter(|l| l.start_ts == s && l.use_async_commit) => max_min = max_min.max(l.min_commit_ts); continue);
                when!(let Some(st) = self.ws(&sc, (t, b), k, s).await? => return Ok(st.map_or(Slc::Aborted, |commit_ts| Slc::AlreadyCommitted { commit_ts })));
                match self.rollback_locked(t, b, s, std::slice::from_ref(k), latches).await {
                    Ok(()) => return Ok(Slc::Aborted), Err(E::WriteConflict(_)) => {
                        when!(let Some(Some(commit_ts)) = self.ws(&sc, (t, b), k, s).await? => return Ok(Slc::AlreadyCommitted { commit_ts }));
                        return Err(E::WriteConflict(format!("secondary conflict {s}")));
                    }
                    Err(e) => return Err(e),
                }
            }
            Ok(Slc::AllLocked { max_min_commit_ts: max_min })
        }
    }
    async fn first_write<P: Fn(u64, &Mw) -> Option<bool> + Send + Sync>(&self, sc: &Tss, s: &[u8], e: &[u8], pred: P) -> R<Option<(u64, Mw)>> {
        Ok(self.first_write_with_lsn(sc, s, e, pred).await?.0)
    }
    async fn first_write_with_lsn<P: Fn(u64, &Mw) -> Option<bool> + Send + Sync>(&self, sc: &Tss, s: &[u8], e: &[u8], pred: P) -> R<(Option<(u64, Mw)>, Lsn)> {
        let (mut found, mut max_lsn) = (None, 0u64);
        sc.visit_puts_with_lsn(s, e, self.0.visible_lsn(), &mut |k, v, kts| {
            max_lsn = max_lsn.max(kts);
            let (_, cts) = some_or!(wk_parts(k) => return Ok(true)); let w = Mw::decode_bytes(v)?;
            Ok(match pred(cts, &w) { Some(true) => { found = Some((cts, w)); false } Some(false) => false, None => true })
        }).await?;
        Ok((found, max_lsn))
    }
    async fn visit_writes_opts<F: FnMut(&[u8], u64, &B, &mut bool) -> R<bool> + Send>(
        &self, sc: &Tss, s: &[u8], e: &[u8], (snap, hi): (u64, u64), opts: &crate::ScanOpts, mut on: F,
    ) -> R<()> {
        const SEEK_SKIP_THRESHOLD: u32 = 4;
        let (mut last, mut done, mut skipped_on_row, mut future_on_row) = (Vec::with_capacity(64), false, 0u32, 0u32);
        let (mut total_skipped, mut total_visible) = (0u64, 0u64);
        let res = sc.visit_puts_seek_opts(s, e, snap, opts, &mut |k, v, seek_buf| {
            let (pfx, ts) = wk_parts(k).ok_or_else(|| cor("invalid write key"))?;
            if last.as_slice() != pfx {
                last.clear();
                last.extend_from_slice(pfx);
                (done, skipped_on_row, future_on_row) = (false, 0, 0);
            }
            if done {
                total_skipped += 1;
                skipped_on_row += 1;
                if skipped_on_row >= SEEK_SKIP_THRESHOLD && simpledb_common::codec::prefix_end_into(&last, seek_buf) {
                    return Ok(crate::VisitAction::SeekTo);
                }
                return Ok(crate::VisitAction::Continue);
            }
            if ts > hi {
                if future_on_row == 0 && let Some((tid, tbl, _)) = simpledb_common::codec::extract_data_table_and_write_ts(k) {
                    self.0.record_table_write_ts(tid, tbl, ts);
                }
                total_skipped += 1;
                future_on_row += 1;
                if future_on_row >= SEEK_SKIP_THRESHOLD {
                    seek_buf.clear();
                    seek_buf.extend_from_slice(&last);
                    seek_buf.extend_from_slice(&(!hi).to_be_bytes());
                    return Ok(crate::VisitAction::SeekTo);
                }
                return Ok(crate::VisitAction::Continue);
            }
            let was_done = done;
            let keep = on(k, ts, v, &mut done)?;
            if done && !was_done { total_visible += 1; } else if !done { total_skipped += 1; }
            Ok(if keep { crate::VisitAction::Continue } else { crate::VisitAction::Stop })
        }).await;
        if total_skipped > 0 || total_visible > 0 { self.0.record_mvcc_scan_amp(total_skipped, total_visible); }
        res
    }
    async fn visit_writes<F: FnMut(&[u8], u64, Mw, &mut bool) -> R<bool> + Send>(
        &self, sc: &Tss, s: &[u8], e: &[u8], bounds: (u64, u64), mut on: F,
    ) -> R<()> {
        self.visit_writes_opts(sc, s, e, bounds, &crate::ScanOpts::default(), |k, ts, v, done| {
            let w = Mw::decode_bytes(v)?;
            if matches!(w.kind, Wk::Rollback | Wk::Lock) { return Ok(true); }
            on(k, ts, w, done)
        }).await
    }
    #[allow(clippy::too_many_arguments)]
    async fn flush_put_buf<F: FnMut(&[u8], &B) -> R<bool>>(
        &self, sc: &Tss, t: Tid, b: Tbl, snap: u64, ts: u64,
        buf: &mut Vec<(Vec<u8>, Result<B, u64>)>, mut on: F,
    ) -> R<bool> {
        if buf.is_empty() { return Ok(true); }
        let rks: Vec<_> = buf.iter().filter_map(|(lk, it)| it.as_ref().err().map(|&s| dk_key(t, b, lk, s))).collect();
        let values = sc.multi_get(&rks, snap.max(self.0.visible_lsn())).await?;
        bail_if!(values.len() != rks.len(), cor("MVCC data batch length mismatch"));
        let mut vals = values.into_iter();
        for (lk, it) in buf.drain(..) {
            let v = match it { Ok(v) => v, Err(start_ts) => self.required_data(vals.next().flatten(), ts, start_ts)? };
            if !on(&lk, &v)? { return Ok(false); }
        }
        Ok(true)
    }
    /// Estimates and split points must use the same physical keyspace as the scanner.
    pub fn approx_row_entries(&self, t: Tid, b: Tbl, swk: &[u8], ewk: &[u8]) -> R<u64> {
        if self.0.direct_cell_rows() {
            let (s, e) = (native_row_bound(t, b, swk)?, native_row_bound(t, b, ewk)?);
            Ok(self.0.approx_range_entries(&s, &e))
        } else {
            Ok(self.0.approx_range_entries(swk, ewk))
        }
    }

    pub async fn split_row_ranges(&self, t: Tid, b: Tbl, swk: &[u8], ewk: &[u8], parts: usize) -> R<Vec<(B, B)>> {
        if !self.0.direct_cell_rows() || parts <= 1 || swk >= ewk {
            return Ok(self.split_mvcc_write_ranges(swk, ewk, parts).await);
        }
        let (s, e) = (native_row_bound(t, b, swk)?, native_row_bound(t, b, ewk)?);
        let prefix = simpledb_common::codec::encode_table_row_prefix(t, b);
        let keys = self.0.sample_range_boundaries(&s, &e, parts.saturating_mul(4)).await;
        let mut splits = Vec::with_capacity(keys.len());
        for key in keys {
            let Some(pk) = key.strip_prefix(prefix.as_ref()) else { continue };
            let mut logical = Vec::with_capacity(pk.len() + 1);
            logical.push(MVCC_SUBTAG_ROW);
            logical.extend_from_slice(pk);
            let split = wk_pfx(t, b, &logical);
            if swk < split.as_ref() && split.as_ref() < ewk {
                splits.push(split);
            }
        }
        Ok(Self::disjoint_ranges(swk, ewk, parts, splits))
    }

    /// Stage 1: Partition an MVCC write-key range `[swk, ewk)` into up to `parts` strictly disjoint
    /// sub-ranges aligned to **logical-key prefixes** (stripping the trailing 8-byte `!commit_ts`)
    /// so all MVCC versions of any row always land in the exact same worker with zero duplicates.
    pub async fn split_mvcc_write_ranges(&self, swk: &[u8], ewk: &[u8], parts: usize) -> Vec<(B, B)> {
        if parts <= 1 || swk >= ewk || self.0.direct_cell_rows() {
            return vec![(B::copy_from_slice(swk), B::copy_from_slice(ewk))];
        }
        let samples = self.0.sample_range_boundaries(swk, ewk, parts.saturating_mul(4)).await;
        let mut splits: Vec<B> = Vec::with_capacity(samples.len());
        for k in samples {
            // Align strictly to logical-key prefix boundary so MVCC versions of one key never straddle.
            let pfx = wk_parts(&k).map_or(k.as_ref(), |(p, _)| p);
            if pfx > swk && pfx < ewk {
                splits.push(B::copy_from_slice(pfx));
            }
        }
        Self::disjoint_ranges(swk, ewk, parts, splits)
    }
    fn disjoint_ranges(swk: &[u8], ewk: &[u8], parts: usize, mut splits: Vec<B>) -> Vec<(B, B)> {
        splits.sort();
        splits.dedup();
        if splits.is_empty() {
            return vec![(B::copy_from_slice(swk), B::copy_from_slice(ewk))];
        }
        let desired = (parts - 1).min(splits.len());
        let mut chosen = Vec::with_capacity(desired);
        for i in 1..=desired {
            let idx = (i * splits.len()) / (desired + 1);
            let k = &splits[idx.min(splits.len() - 1)];
            if chosen.last().is_none_or(|prev: &B| k > prev) {
                chosen.push(k.clone());
            }
        }
        let mut ranges = Vec::with_capacity(chosen.len() + 1);
        let mut cur = B::copy_from_slice(swk);
        for sp in chosen {
            if sp > cur && sp.as_ref() < ewk {
                ranges.push((cur, sp.clone()));
                cur = sp;
            }
        }
        ranges.push((cur, B::copy_from_slice(ewk)));
        ranges
    }

    /// Stage 1: Zero-copy MVCC value scanner skipping logical-key decode & `Bytes::slice` Arc churn
    /// on inline values. Caller may set `check_locks = false` ONLY after checking locks once across
    /// the parent range `[swk, ewk)` before fanning out parallel workers.
    #[allow(clippy::too_many_arguments)]
    pub async fn mvcc_visit_raw_values<F: FnMut(&[u8]) -> R<bool> + Send>(
        &self, t: Tid, b: Tbl, swk: &[u8], ewk: &[u8], ts: u64, check_locks: bool, f: F,
    ) -> R<()> {
        self.mvcc_visit_raw_values_opts(t, b, swk, ewk, ts, check_locks, &crate::ScanOpts::default(), f).await
    }

    /// Stage 1 + Stage 4: Zero-copy MVCC value scanner with SST v3 ZoneMap block skipping and
    /// OLTP/OLAP block-cache pollution guard (`ScanOpts`).
    #[allow(clippy::too_many_arguments)]
    pub async fn mvcc_visit_raw_values_opts<F: FnMut(&[u8]) -> R<bool> + Send>(
        &self, t: Tid, b: Tbl, swk: &[u8], ewk: &[u8], ts: u64, check_locks: bool, opts: &crate::ScanOpts, mut f: F,
    ) -> R<()> {
        if self.0.direct_cell_rows() {
            let (s,e) = (native_row_bound(t,b,swk)?,native_row_bound(t,b,ewk)?);
            return self.0.visit_raw_puts_seek_opts(&s,&e,ts.min(self.0.visible_lsn()),opts,&mut |_,v,_| {
                Ok(if f(v)? { crate::VisitAction::Continue } else { crate::VisitAction::Stop })
            }).await;
        }
        if check_locks {
            when!(let Some(l) = self.1.record_range_read_and_check_overlap(t, b, swk, ewk, ts) => return Err(locked_err(&l)));
        }
        const MAX_BUF_ROWS: usize = 64;
        const MAX_BUF_BYTES: usize = 4 << 20;
        let (sc, mut scr) = (self.sc(t), Vec::with_capacity(64));
        type RawPutBuf = Vec<(Vec<u8>, Result<B, u64>)>;
        let (mut next_swk, mut buf): (Option<B>, RawPutBuf) = (None, Vec::new());
        loop {
            let snap = self.0.visible_lsn();
            let (mut buf_bytes, mut resume) = (0usize, None::<B>);
            let cur = next_swk.as_deref().unwrap_or(swk);
            self.visit_writes_opts(&sc, cur, ewk, (snap, ts), opts, |k, _, v, done| {
                match Mw::decode_ref(v.as_ref())? {
                    crate::mvcc_lock::MvccWriteRef::Rollback | crate::mvcc_lock::MvccWriteRef::Lock => return Ok(true),
                    crate::mvcc_lock::MvccWriteRef::Delete => { *done = true; return Ok(true); }
                    crate::mvcc_lock::MvccWriteRef::PutInline(raw_val) if buf.is_empty() => { *done = true; return f(raw_val); }
                    crate::mvcc_lock::MvccWriteRef::PutInline(raw_val) => {
                        *done = true; dec_log(k, &mut scr)?; buf_bytes += scr.len() + raw_val.len();
                        buf.push((scr.clone(), Ok(B::copy_from_slice(raw_val))));
                    }
                    crate::mvcc_lock::MvccWriteRef::PutDataRef(start_ts) => {
                        *done = true; dec_log(k, &mut scr)?; buf_bytes += scr.len();
                        buf.push((scr.clone(), Err(start_ts)));
                    }
                }
                if buf.len() >= MAX_BUF_ROWS || buf_bytes >= MAX_BUF_BYTES {
                    resume = prefix_end(&k[..k.len() - 8]);
                    return Ok(false);
                }
                Ok(true)
            }).await?;
            if !self.flush_put_buf(&sc, t, b, snap, ts, &mut buf, |_, v| f(v.as_ref())).await? { return Ok(()); }
            match resume { Some(n) if n.as_ref() < ewk => next_swk = Some(n), _ => break }
        }
        Ok(())
    }

    /// SST v4 PAX direct columnar scan for unordered analytical queries (e.g. `VecAggWorker`).
    /// Streams `BLOCK_KIND_PAX` blocks via `PaxOrRaw::Pax(pax, visible_row_indices)` without row
    /// reconstruction, yields `PaxOrRaw::Raw(row)` for `BLOCK_KIND_KV` blocks, and falls back
    /// automatically to `mvcc_visit_raw_values_opts` whenever memtables or overlapping SSTs exist.
    #[allow(clippy::too_many_arguments)]
    pub async fn mvcc_visit_pax_or_raw_opts<F>(
        &self,
        t: Tid,
        b: Tbl,
        swk: &[u8],
        ewk: &[u8],
        ts: u64,
        check_locks: bool,
        opts: &crate::ScanOpts,
        mut on_item: F,
    ) -> R<()>
    where
        F: FnMut(crate::PaxOrRaw<'_>) -> R<bool> + Send,
    {
        if self.0.direct_cell_rows() {
            let (s, e) = (native_row_bound(t, b, swk)?, native_row_bound(t, b, ewk)?);
            let snap = ts.min(self.0.visible_lsn());
            let used_pax = self
                .0
                .try_visit_pax_or_kv_opts(&s, &e, snap, opts, None, &mut |item| match item {
                    crate::PaxOrKv::Pax(pax, rows) => on_item(crate::PaxOrRaw::Pax(pax, rows)),
                    crate::PaxOrKv::Kv(_, v, _) => on_item(crate::PaxOrRaw::Raw(v)),
                })
                .await?;
            if used_pax {
                return Ok(());
            }
            return self
                .0
                .visit_raw_puts_seek_opts(&s, &e, snap, opts, &mut |_, v, _| {
                    Ok(if on_item(crate::PaxOrRaw::Raw(v))? {
                        crate::VisitAction::Continue
                    } else {
                        crate::VisitAction::Stop
                    })
                })
                .await;
        }
        if check_locks {
            when!(let Some(l) = self.1.record_range_read_and_check_overlap(t, b, swk, ewk, ts) => return Err(locked_err(&l)));
        }
        const MAX_BUF_ROWS: usize = 64;
        const MAX_BUF_BYTES: usize = 4 << 20;
        let snap = self.0.visible_lsn();
        let sc = self.sc(t);
        let mut mvcc_st = crate::MvccPaxState::default();
        let mut total_visible = 0u64;
        let mut scr = Vec::with_capacity(64);
        type RawPutBuf = Vec<(Vec<u8>, Result<B, u64>)>;
        let (mut next_swk, mut buf): (Option<B>, RawPutBuf) = (None, Vec::new());
        let mut user_stopped = false;
        loop {
            let cur = next_swk.as_deref().unwrap_or(swk);
            let mut buf_bytes = 0usize;
            let mut last_key_next: Option<B> = None;
            let mut resume: Option<B> = None;
            let used_pax = sc
                .try_visit_pax_or_kv_opts(cur, ewk, snap, opts, Some((ts, &mut mvcc_st)), &mut |item| {
                    match item {
                        crate::PaxOrKv::Pax(pax, rows) => {
                            if !opts.unordered && !buf.is_empty() {
                                // Flush pending out-of-line DataRefs before emitting subsequent PAX
                                // blocks so ordered scans stay strictly in key order.
                                resume = last_key_next.take();
                                return Ok(false);
                            }
                            total_visible += rows.len() as u64;
                            let cont = on_item(crate::PaxOrRaw::Pax(pax, rows))?;
                            if !cont {
                                user_stopped = true;
                            }
                            Ok(cont)
                        }
                        crate::PaxOrKv::Kv(k, v, st_opt) => {
                            let st = st_opt.expect("mvcc state present");
                            let (pfx, kts) = wk_parts(k).ok_or_else(|| cor("invalid write key"))?;
                            if st.last_lk.as_slice() != pfx {
                                st.last_lk.clear();
                                st.last_lk.extend_from_slice(pfx);
                                st.lk_done = false;
                            }
                            if st.lk_done {
                                st.skipped += 1;
                                return Ok(true);
                            }
                            if kts > ts {
                                st.max_future_cts =
                                    Some(st.max_future_cts.map_or(kts, |p| p.max(kts)));
                                st.skipped += 1;
                                return Ok(true);
                            }
                            match Mw::decode_ref(v)? {
                                crate::mvcc_lock::MvccWriteRef::Rollback
                                | crate::mvcc_lock::MvccWriteRef::Lock => {
                                    st.skipped += 1;
                                    Ok(true)
                                }
                                crate::mvcc_lock::MvccWriteRef::Delete => {
                                    st.lk_done = true;
                                    total_visible += 1;
                                    Ok(true)
                                }
                                crate::mvcc_lock::MvccWriteRef::PutInline(raw_val)
                                    if buf.is_empty() || opts.unordered =>
                                {
                                    st.lk_done = true;
                                    total_visible += 1;
                                    let cont = on_item(crate::PaxOrRaw::Raw(raw_val))?;
                                    if !cont {
                                        user_stopped = true;
                                    }
                                    Ok(cont)
                                }
                                crate::mvcc_lock::MvccWriteRef::PutInline(raw_val) => {
                                    st.lk_done = true;
                                    total_visible += 1;
                                    dec_log(k, &mut scr)?;
                                    buf_bytes += scr.len() + raw_val.len();
                                    buf.push((scr.clone(), Ok(B::copy_from_slice(raw_val))));
                                    last_key_next = prefix_end(&k[..k.len() - 8]);
                                    if buf.len() >= MAX_BUF_ROWS || buf_bytes >= MAX_BUF_BYTES {
                                        resume = last_key_next.take();
                                        return Ok(false);
                                    }
                                    Ok(true)
                                }
                                crate::mvcc_lock::MvccWriteRef::PutDataRef(start_ts) => {
                                    st.lk_done = true;
                                    total_visible += 1;
                                    dec_log(k, &mut scr)?;
                                    buf_bytes += scr.len();
                                    buf.push((scr.clone(), Err(start_ts)));
                                    last_key_next = prefix_end(&k[..k.len() - 8]);
                                    if buf.len() >= MAX_BUF_ROWS || buf_bytes >= MAX_BUF_BYTES {
                                        resume = last_key_next.take();
                                        return Ok(false);
                                    }
                                    Ok(true)
                                }
                            }
                        }
                    }
                })
                .await?;
            if !used_pax {
                if !buf.is_empty()
                    && !self
                        .flush_put_buf(&sc, t, b, snap, ts, &mut buf, |_, v| {
                            on_item(crate::PaxOrRaw::Raw(v.as_ref()))
                        })
                        .await?
                {
                    user_stopped = true;
                }
                // If an earlier pass already emitted bottom_run for `[swk, cur)`, flush any
                // winning upper-delta overlay entries strictly before `cur` before handing
                // `[cur, ewk)` off to the ordered merge fallback.
                if !user_stopped && mvcc_st.htap_ready && !mvcc_st.htap_overlay.is_empty() && cur > swk {
                    let sh_ref = mvcc_st.htap_shadow.as_ref();
                    let overlay = std::mem::take(&mut mvcc_st.htap_overlay);
                    let mut obuf_bytes = 0usize;
                    for (sh_key, uk, vb) in overlay {
                        if uk.as_ref() >= cur {
                            break;
                        }
                        if sh_ref.is_some_and(|sh| sh.get(&sh_key).is_some_and(|&(_, bw)| bw)) {
                            continue;
                        }
                        match Mw::decode_ref(vb.as_ref())? {
                            crate::mvcc_lock::MvccWriteRef::PutInline(raw_val) => {
                                total_visible += 1;
                                if !on_item(crate::PaxOrRaw::Raw(raw_val))? {
                                    user_stopped = true;
                                    break;
                                }
                            }
                            crate::mvcc_lock::MvccWriteRef::PutDataRef(start_ts) => {
                                total_visible += 1;
                                dec_log(uk.as_ref(), &mut scr)?;
                                obuf_bytes += scr.len();
                                buf.push((scr.clone(), Err(start_ts)));
                                if buf.len() >= MAX_BUF_ROWS || obuf_bytes >= MAX_BUF_BYTES {
                                    obuf_bytes = 0;
                                    if !self
                                        .flush_put_buf(&sc, t, b, snap, ts, &mut buf, |_, v| {
                                            on_item(crate::PaxOrRaw::Raw(v.as_ref()))
                                        })
                                        .await?
                                    {
                                        user_stopped = true;
                                        break;
                                    }
                                }
                            }
                            _ => {}
                        }
                    }
                    if !user_stopped
                        && !buf.is_empty()
                        && !self
                            .flush_put_buf(&sc, t, b, snap, ts, &mut buf, |_, v| {
                                on_item(crate::PaxOrRaw::Raw(v.as_ref()))
                            })
                            .await?
                    {
                        user_stopped = true;
                    }
                }
                if let Some(cts) = mvcc_st.max_future_cts {
                    self.0.record_table_write_ts(t, b, cts);
                }
                if mvcc_st.skipped > 0 || total_visible > 0 {
                    self.0.record_mvcc_scan_amp(mvcc_st.skipped, total_visible);
                }
                if user_stopped {
                    return Ok(());
                }
                return self
                    .mvcc_visit_raw_values_opts(t, b, cur, ewk, ts, false, opts, |raw| {
                        on_item(crate::PaxOrRaw::Raw(raw))
                    })
                    .await;
            }
            if !buf.is_empty()
                && !self
                    .flush_put_buf(&sc, t, b, snap, ts, &mut buf, |_, v| {
                        on_item(crate::PaxOrRaw::Raw(v.as_ref()))
                    })
                    .await?
            {
                user_stopped = true;
            }
            if user_stopped {
                break;
            }
            match resume {
                Some(n) if n.as_ref() < ewk => next_swk = Some(n),
                _ => break,
            }
        }
        // Phase 2 (INV-PAX-1): After bottom_run has completely scanned `[swk, ewk)` (finalizing
        // `htap_shadow[k].bottom_won` for every key), emit winning upper MemTable/L0 overlay puts
        // with bounded async `PutDataRef` resolution, never re-scanning `bottom_run`.
        if !user_stopped && mvcc_st.htap_ready && !mvcc_st.htap_overlay.is_empty() {
            let sh_ref = mvcc_st.htap_shadow.as_ref();
            let overlay = std::mem::take(&mut mvcc_st.htap_overlay);
            let mut obuf_bytes = 0usize;
            for (sh_key, uk, vb) in overlay {
                if sh_ref.is_some_and(|sh| sh.get(&sh_key).is_some_and(|&(_, bw)| bw)) {
                    continue;
                }
                match Mw::decode_ref(vb.as_ref())? {
                    crate::mvcc_lock::MvccWriteRef::PutInline(raw_val) => {
                        total_visible += 1;
                        if !on_item(crate::PaxOrRaw::Raw(raw_val))? {
                            user_stopped = true;
                            break;
                        }
                    }
                    crate::mvcc_lock::MvccWriteRef::PutDataRef(start_ts) => {
                        total_visible += 1;
                        dec_log(uk.as_ref(), &mut scr)?;
                        obuf_bytes += scr.len();
                        buf.push((scr.clone(), Err(start_ts)));
                        if buf.len() >= MAX_BUF_ROWS || obuf_bytes >= MAX_BUF_BYTES {
                            obuf_bytes = 0;
                            if !self
                                .flush_put_buf(&sc, t, b, snap, ts, &mut buf, |_, v| {
                                    on_item(crate::PaxOrRaw::Raw(v.as_ref()))
                                })
                                .await?
                            {
                                user_stopped = true;
                                break;
                            }
                        }
                    }
                    _ => {}
                }
            }
            if !user_stopped && !buf.is_empty() {
                let _ = self
                    .flush_put_buf(&sc, t, b, snap, ts, &mut buf, |_, v| {
                        on_item(crate::PaxOrRaw::Raw(v.as_ref()))
                    })
                    .await?;
            }
        }
        if let Some(cts) = mvcc_st.max_future_cts {
            self.0.record_table_write_ts(t, b, cts);
        }
        if mvcc_st.skipped > 0 || total_visible > 0 {
            self.0.record_mvcc_scan_amp(mvcc_st.skipped, total_visible);
        }
        Ok(())
    }

    /// Check range read locks once before spawning parallel sub-range workers.
    pub fn check_range_read_locks(&self, t: Tid, b: Tbl, swk: &[u8], ewk: &[u8], ts: u64) -> R<()> {
        when!(let Some(l) = self.1.record_range_read_and_check_overlap(t, b, swk, ewk, ts) => return Err(locked_err(&l)));
        Ok(())
    }

    pub async fn mvcc_visit_puts<F: FnMut(&[u8], &B) -> R<bool> + Send>(&self, t: Tid, b: Tbl, swk: &[u8], ewk: &[u8], ts: u64, mut f: F) -> R<()> {
        when!(let Some(l) = self.1.record_range_read_and_check_overlap(t, b, swk, ewk, ts) => return Err(locked_err(&l)));
        const MAX_BUF_ROWS: usize = 64;
        const MAX_BUF_BYTES: usize = 4 << 20;
        let (sc, mut scr) = (self.sc(t), Vec::with_capacity(64)); let (mut next_swk, mut buf) = (None::<B>, Vec::new()); loop {
            let snap = self.0.visible_lsn(); let (mut buf_bytes, mut resume) = (0usize, None::<B>);
            let cur = next_swk.as_deref().unwrap_or(swk); self.visit_writes(&sc, cur, ewk, (snap, ts), |k, _, w, done| {
                *done = true; let item = match w.kind {
                    Wk::Delete | Wk::Rollback | Wk::Lock => return Ok(true),
                    Wk::PutInline(val) if buf.is_empty() => { dec_log(k, &mut scr)?; return f(&scr, &val); }
                    Wk::PutInline(val) => { dec_log(k, &mut scr)?; buf_bytes += scr.len() + val.len(); Ok(val) }
                    Wk::PutDataRef => { dec_log(k, &mut scr)?; buf_bytes += scr.len(); Err(w.start_ts) }
                }; buf.push((scr.clone(), item));
                if buf.len() >= MAX_BUF_ROWS || buf_bytes >= MAX_BUF_BYTES { resume = prefix_end(&k[..k.len() - 8]); return Ok(false); }
                Ok(true)
            }).await?;
            if !self.flush_put_buf(&sc, t, b, snap, ts, &mut buf, |lk, v| f(lk, v)).await? { return Ok(()); }
            match resume { Some(n) if n.as_ref() < ewk => next_swk = Some(n), _ => break }
        }
        Ok(())
    }
    def_fns! {
        async fn rollback_locked(&self, t: Tid, b: Tbl, s: u64, lks: &[B], latches: Vec<Omg<()>>) -> R<()> {
            self.rw()?; let (sc, sp, mut ops, mut unl) = (self.sc(t), self.0.global_gc_safepoint(), Vec::with_capacity(lks.len() * 3), vec![]);
            for lk in lks {
                let lock_k = lk_key(t, b, lk); let owned = self.1.get_lock(&lock_k).filter(|l| l.start_ts == s);
                if let Some(st) = self.ws(&sc, (t, b), lk, s).await? {
                    when!(let Some(c) = st => return Err(E::WriteConflict(format!("committed {c}"))));
                    when!(owned.is_some() => ops.push(Wo::del(lock_k.clone())); unl.push(lock_k)); continue;
                }
                if let Some(l) = owned {
                    let persisted = self.1.is_lock_persisted(&lock_k, s); if persisted { ops.push(Wo::del(lock_k.clone())); }
                    unl.push(lock_k); when!(l.lock_type == Lk::Put && l.short_value.is_none() => ops.push(Wo::del(dk_key(t, b, lk, s))));
                } else if sp > 0 && s <= sp { continue; }
                let rbk = wk_key(t, b, lk, s);
                if let Some(raw) = sc.get(&rbk, self.0.visible_lsn()).await? && let Ok(mut ex) = Mw::decode(&raw) && ex.start_ts != s && ex.kind != Wk::Rollback {
                    if !ex.has_overlapped_rollback {
                        ex.has_overlapped_rollback = true; ops.push(Wo::put(rbk.clone(), ex.encode()?));
                        // Co-write every intermediate Wk::Delete (`c > s`) in the same WAL batch so
                        // lower-level bottommost GC compaction cannot drop a Delete shadowing `rbk@L_new`.
                        let pfx = wk_pfx(t, b, lk); let mut dels = Vec::new(); sc.visit_puts(&pfx, &rbk, self.0.visible_lsn(), &mut |k, v| {
                            if let Some((_, c)) = wk_parts(k) && c > s && Mw::decode(v).is_ok_and(|w| w.kind == Wk::Delete)
                            { dels.push((B::copy_from_slice(k), v.clone())); }
                            Ok(true)
                        }).await?; for (dk, dv) in dels { ops.push(Wo::put(dk, dv)); }
                    }
                } else { ops.push(wr_op(rbk, s, Wk::Rollback, false)?); }
            }
            self.commit_unlock(&sc, ops, unl, s, Dur::Sync, latches).await
        }
        /// Phase 2.4: Acquire in-memory distributed pessimistic locks (`LockKind::Pessimistic`)
        /// with 0 WAL/Quorum RTT, FIFO async wait queue, lightweight deadlock cycle detection,
        /// and `for_update_ts` write-conflict verification.
        #[allow(clippy::too_many_arguments)]
        pub async fn acquire_pessimistic_locks(
            &self, t: Tid, b: Tbl, start_ts: u64, for_update_ts: u64, primary_key: B, primary_partition: u32, ttl_ms: u32,
            keys: &[B], wait_timeout: Duration,
        ) -> R<Vec<B>> {
            self.rw()?; chk_sts(start_ts)?; self.chk_gc(start_ts)?; ret_if!(keys.is_empty(), Ok(vec![]));
            let mut sorted: Vec<B> = keys.to_vec(); sorted.sort();
            sorted.dedup(); let (sc, now, dl) = (self.sc(t), now_unix_ms(), Instant::now() + wait_timeout);
            // RAII guard releases all newly acquired in-memory pessimistic locks on error OR future cancellation.
            struct AcqGuard<'a> { lt: &'a CellLockTable, sts: u64, lks: Vec<B> }
            impl Drop for AcqGuard<'_> {
                fn drop(&mut self) { if !self.lks.is_empty() { self.lt.release_in_memory_pessimistic_locks(self.sts, &self.lks); } }
            }
            let mut guard = AcqGuard { lt: &self.1, sts: start_ts, lks: Vec::with_capacity(sorted.len()) }; for k in &sorted {
                let lk = lk_key(t, b, k); let already_owned = self.1.get_lock(&lk).is_some_and(|l| l.start_ts == start_ts); let lock = Ml::new(
                    Lk::Pessimistic, start_ts, primary_key.clone(), primary_partition, ttl_ms.max(100), now, for_update_ts.saturating_add(1),
                ); let rem = dl.saturating_duration_since(Instant::now());
                let _latch = self.1.acquire_in_memory_pessimistic_lock(lk.clone(), lock, rem).await?;
                if !already_owned { guard.lks.push(lk.clone()); }
                // Check latest write conflict against `for_update_ts` under the key latch (catching
                // failover lock loss or concurrent commits with commit_ts > for_update_ts).
                let chk = for_update_ts.max(start_ts).saturating_add(1); if let Some((cts, w)) = self.conflict(&sc, (t, b), k, start_ts, chk).await? {
                    if w.start_ts != start_ts { return Err(E::WriteConflict(format!("pessimistic conflict {cts} >= {chk}"))); }
                    if w.kind == Wk::Rollback { return Err(E::TransactionAborted(format!("rb {start_ts}"))); }
                }
            }
            guard.lks.clear(); Ok(sorted)
        }
        /// Release pure in-memory pessimistic locks owned by `start_ts` (0 WAL RTT).
        pub fn release_pessimistic_locks(&self, t: Tid, b: Tbl, start_ts: u64, keys: &[B]) -> usize {
            let lks: Vec<B> = keys.iter().map(|k| lk_key(t, b, k)).collect(); self.1.release_in_memory_pessimistic_locks(start_ts, &lks)
        }
        pub async fn prewrite(&self, req: Preq) -> R<Presp> { self.prewrite_at(req, &HashMap::new()).await }
        pub async fn prewrite_at(&self, mut req: Preq, c_ts: &HashMap<B, u64>) -> R<Presp> {
            self.rw()?; chk_sts(req.start_ts)?; self.chk_gc(req.start_ts)?;
            let max_chk = req.mutations.iter().filter_map(|m| c_ts.get(&m.logical_key).copied()).fold(req.start_ts, u64::max);
            let base = req.min_commit_ts.max(max_chk.saturating_add(1)); bail_if!(base == u64::MAX, E::SemanticError("start_ts overflow".into()));
            ret_if!(req.mutations.is_empty(), Ok(Presp { min_commit_ts: base, written_keys: vec![] })); req.mutations = collapse(req.mutations);
            let (t, b, s, now) = (req.tenant_id, req.table_id, req.start_ts, now_unix_ms());
            let (sc, lks): (_, Vec<_>) = (self.sc(t), req.mutations.iter().map(|m| lk_key(t, b, &m.logical_key)).collect());
            // Phase 2.3 + PERF-8 two-phase latch protocol: prefetch cold LSM/S3 conflict & rollback
            // state BEFORE acquiring key latches, using per-stripe write generations so concurrent
            // writes to unrelated keys never invalidate the prefetch.
            let use_stripes = self.0.lock_table().is_some();
            let pre_vis = self.0.visible_lsn();
            type PrefetchedKey = (Option<(u64, Mw)>, bool, (u64, u64));
            let mut prefetched: Vec<PrefetchedKey> = Vec::with_capacity(req.mutations.len());
            for (m, lk) in req.mutations.iter().zip(&lks) {
                let pre_gen = self.1.stripe_gen_for_lock_key(lk);
                let chk = if c_ts.is_empty() { s } else { c_ts.get(&m.logical_key).copied().unwrap_or(s).max(s) };
                let (conf, rb, _) = self.probe_conflict_and_rb(&sc, (t, b), &m.logical_key, s, chk).await?;
                prefetched.push((conf, rb, pre_gen));
            }
            let latches = self.1.lock_keys(&lks).await; let lsm_unchanged = self.0.visible_lsn() == pre_vis;
            let (guard, staged) = self.stage_locks((t, b), s, &req.mutations, |m| {
                let (kind, sv) = match &m.kind {
                    Mk::Put(v) if v.len() <= INLINE_MAX => (Lk::Put, Some(v.clone())),
                    Mk::Put(_) => (Lk::Put, None), Mk::Delete => (Lk::Delete, None), Mk::LockOnly => (Lk::Pessimistic, None),
                }; let mut l = Ml::new(kind, s, req.primary_key.clone(), req.primary_partition, req.ttl_ms.max(10), now, base);
                (l.use_async_commit, l.short_value) = (req.use_async_commit, sv);
                when!(m.logical_key == req.primary_key && req.use_async_commit => l.secondaries = req.secondaries.clone()); l
            })?; let (mut fmin, mut rmin) = (base.max(self.1.max_read_ts().saturating_add(1)) | 1, 0u64);
            bail_if!(fmin == u64::MAX, E::SemanticError("start_ts overflow".into()));
            let (mut ops, mut written_keys) = (Vec::with_capacity(staged.len() * 2), vec![]);
            for ((m, (lk, st)), (pre_conf, pre_rb, pre_gen)) in req.mutations.into_iter().zip(staged).zip(prefetched) {
                let chk = if c_ts.is_empty() { s } else { c_ts.get(&m.logical_key).copied().unwrap_or(s).max(s) };
                let key_unchanged = lsm_unchanged || (use_stripes && self.1.stripe_gen_for_lock_key(&lk) == pre_gen);
                let conf = if key_unchanged { pre_conf } else { self.conflict(&sc, (t, b), &m.logical_key, s, chk).await? };
                if let Some((cts, w)) = conf {
                    bail_if!(w.start_ts != s, E::WriteConflict(format!("conflict {cts} >= {chk}")));
                    bail_if!(w.kind == Wk::Rollback, E::TransactionAborted(format!("rb {s}"))); when!(st == 1 => _ = self.1.remove_if_owned(&lk, s));
                    rmin = rmin.max(cts); written_keys.push(m.logical_key); continue;
                }
                let is_rb = if key_unchanged { pre_rb } else { self.has_rb(&sc, &wk_key(t, b, &m.logical_key, s)).await? };
                bail_if!(is_rb, E::TransactionAborted(format!("rb {s}")));
                let l = self.1.get_lock(&lk).filter(|l| l.start_ts == s).ok_or_else(|| E::TransactionAborted(format!("lock {s} evicted")))?;
                if st == 2 {
                    let lm = l.min_commit_ts | 1; bail_if!(lm == u64::MAX, E::SemanticError("start_ts overflow".into()));
                    fmin = fmin.max(lm); rmin = rmin.max(lm); written_keys.push(m.logical_key); continue;
                }
                // Only WAL application may expose a higher bound to readers.
                // A rejected retry must leave the original lock blocking.
                let mut eff = (*l).clone(); eff.min_commit_ts = eff.min_commit_ts.max(fmin) | 1;
                fmin = fmin.max(eff.min_commit_ts); bail_if!(fmin == u64::MAX, E::SemanticError("start_ts overflow".into()));
                rmin = rmin.max(fmin); ops.push(Wo::put(lk, eff.encode()?));
                when!(let Mk::Put(big) = m.kind, big.len() > INLINE_MAX => ops.push(Wo::put(dk_key(t, b, &m.logical_key, s), big)));
                written_keys.push(m.logical_key);
            }
            if ops.is_empty() {
                self.0.ensure_external_read_durable(self.0.visible_lsn()).await?; guard.disarm(); drop(latches);
            } else if self.0.lock_table().is_some() {
                // R6-S1: Transfer guard and latches into ELR so future cancellation cannot
                // revert tentative locks or drop latches before apply_memtable completes.
                let _ = sc.commit_ops_elr(ops, Dur::Sync, Some(Box::new(move || { drop(guard); drop(latches); }))).await?;
            } else { let _ = sc.commit_ops_elr(ops, Dur::Sync, Some(Box::new(move || drop(latches)))).await?; guard.disarm(); }
            Ok(Presp { min_commit_ts: pick!(rmin > 0 => rmin ; fmin), written_keys })
        }
        pub async fn commit_local(&self, t: Tid, s: u64, gs: Vec<(Tbl, u32, Vec<Pm>)>) -> R<u64> { self.commit_local_at(t, s, gs, &HashMap::new()).await }
        pub async fn commit_local_at(&self, t: Tid, s: u64, gs: Vec<(Tbl, u32, Vec<Pm>)>, c_ts: &HashMap<(Tbl, B), u64>) -> R<u64> {
            self.commit_local_inputs(t, s, gs, c_ts).await.map_err(|e| e.error)
        }
        /// Like commit_local_at, preserving the index of a blocked input group.
        pub async fn commit_local_inputs(&self, t: Tid, s: u64, gs: Vec<(Tbl, u32, Vec<Pm>)>, c_ts: &HashMap<(Tbl, B), u64>) -> Result<u64, InputError> {
            self.rw()?; chk_sts(s)?; self.chk_gc(s)?; let (mut col, mut lks, mut max_chk) = (Vec::with_capacity(gs.len()), Vec::new(), s);
            let has_cts = !c_ts.is_empty();
            for (b, pp, muts) in gs {
                let muts = collapse(muts);
                for m in &muts {
                    if has_cts && let Some(&c) = c_ts.get(&(b, m.logical_key.clone())) { max_chk = max_chk.max(c); }
                    lks.push(lk_key(t, b, &m.logical_key));
                }
                col.push((b, pp, muts));
            }
            let sc = self.sc(t);
            // Phase 2.3 + PERF-8 two-phase latch protocol with per-stripe write-gen invalidation.
            type PrefetchedKey = (Option<(u64, Mw)>, bool, u64, (u64, u64), u64);
            let use_stripes = self.0.lock_table().is_some();
            let pre_vis = self.0.visible_lsn(); let mut prefetched: Vec<Vec<PrefetchedKey>> = Vec::with_capacity(col.len());
            let mut lk_i = 0usize;
            for (b, _, muts) in &col {
                let mut gpre = Vec::with_capacity(muts.len()); for m in muts {
                    let pre_gen = self.1.stripe_gen_for_lock_key(&lks[lk_i]); lk_i += 1;
                    let chk = if has_cts { c_ts.get(&(*b, m.logical_key.clone())).copied().unwrap_or(s).max(s) } else { s };
                    let (conf, rb, latest) = self.probe_conflict_and_rb(&sc, (t, *b), &m.logical_key, s, chk).await?;
                    gpre.push((conf, rb, latest, pre_gen, chk));
                }
                prefetched.push(gpre);
            }
            // STOR-P0-2: Hold per-tablet key latches across tentative 1PC staging, conflict validation, WAL commit.
            let latches = self.1.lock_keys(&lks).await; let lsm_unchanged = self.0.visible_lsn() == pre_vis;
            let mut existing_locks = Vec::new(); let mut max_min = 0u64; let mut lk_j = 0usize;
            for (b, _, muts) in &col {
                for m in muts {
                    let lk = &lks[lk_j]; lk_j += 1;
                    if let Some(l) = self.1.get_lock(lk).filter(|l| l.start_ts == s) {
                        // Snapshot persisted BEFORE stage_locks overwrites the lock entry with persisted=false.
                        let persisted = self.1.is_lock_persisted(lk, s); max_min = max_min.max(l.min_commit_ts);
                        existing_locks.push((*b, m.logical_key.clone(), lk.clone(), l, persisted, matches!(&m.kind, Mk::Put(v) if v.len() > INLINE_MAX)));
                    }
                }
            }
            let (mut gs, mut batches, now) = (Vec::with_capacity(col.len()), vec![], now_unix_ms());
            for (input, (b, pp, muts)) in col.into_iter().enumerate() {
                let (g, _) = self.stage_locks((t, b), s, &muts, |m| Ml::new(Lk::Put, s, m.logical_key.clone(), pp, 1_000, now, max_chk.saturating_add(1).max(max_min))).map_err(InputError::at(input))?;
                gs.push(g); batches.push((b, muts));
            }
            std::sync::atomic::fence(SC); let cts = max_chk.saturating_add(1).max(max_min).max(self.1.max_read_ts().saturating_add(1)) | 1;
            bail_if!(cts == u64::MAX, E::SemanticError("start_ts overflow".into()).into()); let mut ops = vec![];
            for (b, k, lk, old_l, persisted, new_big_put) in &existing_locks {
                if *persisted { ops.push(Wo::del(lk.clone())); }
                if old_l.lock_type == Lk::Put && old_l.short_value.is_none() && !*new_big_put { ops.push(Wo::del(dk_key(t, *b, k, s))); }
            }
            let mut lk_k = 0usize;
            for ((b, muts), gpre) in batches.into_iter().zip(prefetched) {
                for (m, (pre_conf, pre_rb, pre_latest, pre_gen, chk)) in muts.into_iter().zip(gpre) {
                    let lk = &lks[lk_k]; lk_k += 1;
                    let key_unchanged = lsm_unchanged || (use_stripes && self.1.stripe_gen_for_lock_key(lk) == pre_gen);
                    let (conf, is_rb, latest_cts) = if key_unchanged { (pre_conf, pre_rb, pre_latest) } else {
                        self.probe_conflict_and_rb(&sc, (t, b), &m.logical_key, s, chk).await?
                    }; if let Some((c, _)) = conf {
                        return Err(E::WriteConflict(format!("1PC conflict {c} >= {chk}")).into());
                    }
                    bail_if!(is_rb, E::TransactionAborted(format!("1PC rb {s}")).into()); let wk = wk_key(t, b, &m.logical_key, cts);
                    let kind = match &m.kind {
                        Mk::Put(v) if v.len() <= INLINE_MAX => Wk::PutInline(v.clone()),
                        Mk::Put(v) => { ops.push(Wo::put(dk_key(t, b, &m.logical_key, s), v.clone())); Wk::PutDataRef }
                        Mk::Delete => Wk::Delete, Mk::LockOnly => Wk::Lock,
                    }; let rb_at_cts = latest_cts >= cts && self.has_rb(&sc, &wk).await?; ops.push(wr_op(wk, s, kind, rb_at_cts)?);
                }
            }
            if ops.is_empty() {
                self.0.ensure_external_read_durable(self.0.visible_lsn()).await?; drop(gs); drop(latches);
            } else if self.0.lock_table().is_some() {
                // R6-S1: Transfer tentative 1PC guards and latches into ELR so future cancellation
                // cannot drop tentative locks before apply_memtable advances visible_lsn.
                // `replay_wal_lock_ops` removes both persisted (`Wo::del`) and unpersisted locks
                // strictly after `A_VIS` advances and strictly before `drop(gs); drop(latches);`.
                let _ = sc.commit_ops_elr(ops, Dur::Sync, Some(Box::new(move || { drop(gs); drop(latches); }))).await?;
            } else {
                let _ = sc.commit_ops_elr(ops, Dur::Sync, Some(Box::new(move || drop(latches)))).await?; for g in gs { g.disarm(); }
                for (_, _, lk, _, _, _) in &existing_locks { let _ = self.1.remove_if_owned(lk, s); }
            }
            Ok(cts)
        }
        pub async fn commit_2pc(&self, t: Tid, b: Tbl, s: u64, c: u64, ks: &[B], d: Dur) -> R<()> {
            self.rw()?; bail_if!(c <= s, E::SemanticError(format!("invalid commit_ts {c} <= {s}")));
            let ((lock_ks, latches), sc, mut ops, mut unl) = (self.lock_lks(t, b, ks).await, self.sc(t), Vec::with_capacity(ks.len() * 2), vec![]);
            for (lk, lock_k) in ks.iter().zip(lock_ks) {
                if let Some(l) = self.1.get_lock(&lock_k).filter(|l| l.start_ts == s) {
                    bail_if!(l.min_commit_ts > 0 && c < l.min_commit_ts, E::WriteConflict(format!("cts {c} < min {}", l.min_commit_ts)));
                    ops.push(Wo::del(lock_k.clone())); unl.push(lock_k);
                    let kind = match l.lock_type { Lk::Put => l.short_value.clone().map_or(Wk::PutDataRef, Wk::PutInline), Lk::Delete => Wk::Delete, Lk::Pessimistic => Wk::Lock };
                    let wk = wk_key(t, b, lk, c); ops.push(wr_op(wk.clone(), s, kind, self.has_rb(&sc, &wk).await?)?);
                } else {
                    match self.ws(&sc, (t, b), lk, s).await? {
                        Some(Some(existing)) if existing == c => {}
                        Some(Some(existing)) => return Err(E::WriteConflict(format!("committed at {existing} != {c}"))),
                        Some(None) => return Err(E::TransactionAborted(format!("rb {s}"))),
                        None => return Err(E::TransactionAborted(format!("lock missing {s}"))),
                    }
                }
            }
            self.commit_unlock(&sc, ops, unl, s, d, latches).await
        }
        #[allow(clippy::too_many_arguments)]
        pub async fn check_txn_status(&self, t: Tid, b: Tbl, pk: &[u8], s: u64, caller: u64, now: u64, rb_miss: bool) -> R<Tsr> {
            let (sc, lk, wr) = (self.sc(t), lk_key(t, b, pk), !self.0.is_read_only()); let latch = self.1.lock_one(&lk).await;
            if let Some(l) = self.1.get_lock(&lk).filter(|l| l.start_ts == s) {
                // The status RPC is authoritative only on the actual primary.
                // A secondary with the same row key can have a different TTL.
                bail_if!(l.primary_key.as_ref() != pk, E::WriteConflict("status requested on a secondary lock".into()));
                let mut min_commit_ts = l.min_commit_ts; let secondaries = if l.use_async_commit { l.secondaries.clone() } else {
                    if l.is_expired(now) && wr {
                        return match self.rollback_locked(t, b, s, &[B::copy_from_slice(pk)], vec![latch]).await {
                            Ok(()) => Ok(Tsr::RolledBack), Err(E::WriteConflict(m)) => {
                                when!(let Some(Some(commit_ts)) = self.ws(&sc, (t, b), pk, s).await? => self.1.remove_if_owned(&lk, s); return Ok(Tsr::Committed { commit_ts }));
                                Err(E::WriteConflict(m))
                            }
                            Err(e) => Err(e),
                        };
                    }
                    if caller > 0 && min_commit_ts <= caller && wr {
                        // Keep the old bound visible until the WAL batch is applied.
                        self.1.observe_ts(caller); let mut u = (*l).clone(); u.min_commit_ts = caller.saturating_add(1) | 1;
                        bail_if!(u.min_commit_ts == u64::MAX, E::SemanticError("start_ts overflow".into()));
                        sc.commit_ops_elr(vec![Wo::put(lk, u.encode()?)], Dur::Sync, Some(Box::new(move || drop(latch)))).await?;
                        min_commit_ts = u.min_commit_ts;
                    }
                    vec![]
                };
                return Ok(Tsr::Locked { ttl_remaining_ms: l.ttl_remaining_ms(now), min_commit_ts, use_async_commit: l.use_async_commit, secondaries });
            }
            when!(let Some(st) = self.ws(&sc, (t, b), pk, s).await? => return Ok(st.map_or(Tsr::RolledBack, |commit_ts| Tsr::Committed { commit_ts })));
            ret_if!(self.has_rb(&sc, &wk_key(t, b, pk, s)).await?, Ok(Tsr::RolledBack));
            when!(rb_miss && wr => self.rollback_locked(t, b, s, &[B::copy_from_slice(pk)], vec![latch]).await?; return Ok(Tsr::RolledBack));
            Ok(Tsr::LockNotFound)
        }
    }
    /// Cursor is the first unreturned physical write key. A logical row can
    /// have more versions than fit in one RPC, including its base at `lo`.
    pub async fn row_history_page(&self, t: Tid, b: Tbl, lo: u64, hi: u64, cursor: Option<B>) -> R<(Vec<Rv>, Option<B>)> {
        const PAGE: usize = 4 << 20;
        let prefix = sub_pfx(t, b, MVCC_SUBTAG_ROW); let end = prefix_end(&prefix).ok_or_else(|| cor("row prefix"))?;
        let start = cursor.as_deref().unwrap_or(&prefix);
        if !start.starts_with(&prefix) { return Err(E::SemanticError("invalid history cursor".into())); }
        if let Some(lock) = self.1.record_range_read_and_check_overlap(t, b, start, &end, hi)
        { return Err(locked_err(&lock)); }
        let (sc, snap) = (self.sc(t), self.0.visible_lsn()); let (mut pending, mut next, mut size, mut refs) = (Vec::new(), None, 0, 0);
        self.visit_writes(&sc, start, &end, (snap, hi), |k, commit_ts, w, done| {
            if pending.len() >= 4096 || refs >= 64 || size >= PAGE { next = Some(B::copy_from_slice(k)); return Ok(false); }
            *done = commit_ts <= lo; let mut logical = Vec::new(); dec_log(k, &mut logical)?; let (value, data_ts) = match w.kind {
                Wk::Delete | Wk::Rollback | Wk::Lock => (None, None), Wk::PutInline(v) => (Some(v), None),
                Wk::PutDataRef => { refs += 1; (None, Some(w.start_ts)) }
            }; size += logical.len() + value.as_ref().map_or(0, B::len) + 32;
            pending.push((Rv { key: logical.into(), commit_ts, value }, data_ts)); Ok(true)
        }).await?;
        // References carry no length. Resolve them incrementally so a page
        // never fetches thousands of external values into a single buffer.
        let (mut rows, mut bytes) = (Vec::with_capacity(pending.len()), 0); for (mut row, data_ts) in pending {
            if bytes >= PAGE { next = Some(wk_key(t, b, &row.key, row.commit_ts)); break; }
            if let Some(ts) = data_ts {
                let value = sc.get(&dk_key(t, b, &row.key, ts), snap.max(self.0.visible_lsn())).await?; let data = self.required_data(value, lo, ts)?;
                if !rows.is_empty() && bytes + data.len() > PAGE { next = Some(wk_key(t, b, &row.key, row.commit_ts)); break; }
                row.value = Some(data);
            }
            bytes += row.key.len() + row.value.as_ref().map_or(0, B::len) + 32; rows.push(row);
        }
        Ok((rows, next))
    }
    pub async fn row_history(&self, t: Tid, b: Tbl, lo: u64, hi: u64, lim: usize) -> R<Vec<Rv>> {
        let (mut rows, mut cursor, mut size) = (Vec::new(), None, 0); loop {
            let (page, next) = self.row_history_page(t, b, lo, hi, cursor).await?; for row in page {
                size += row.key.len() + row.value.as_ref().map_or(0, B::len) + 32;
                if size > lim { return Err(E::Unsupported("distributed archive exceeds size limit".into())); }
                rows.push(row);
            }
            if next.is_none() { return Ok(rows); }
            cursor = next;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::PrimaryStorage;
    use simpledb_common::config::{ObjectStoreConfig, StorageConfig};
    #[tokio::test]
    async fn batch_snapshot_survives_duplicate_missing_deleted_and_out_of_line_rows() {
        let cfg = StorageConfig { object_store: ObjectStoreConfig::Memory, ..Default::default() };
        let eng = PrimaryStorage::open(cfg).await.unwrap();
        let p = PercolatorStorage::new(eng.clone());
        let keys: Vec<_> = (0u8..48).map(|i| B::from(vec![1, i])).collect();
        let puts = keys[..40].iter().enumerate().map(|(i,k)| Pm {
            logical_key: k.clone(),
            kind: Mk::Put(B::from(vec![i as u8; if i%3==0 { INLINE_MAX+1 } else { 10 }])),
        }).collect();
        let a = p.commit_1pc(1, 100, 10, puts).await.unwrap();
        let b = p.commit_1pc(1, 100, a+1, vec![
            Pm { logical_key: keys[0].clone(), kind: Mk::Delete },
            Pm { logical_key: keys[1].clone(), kind: Mk::Put(B::from_static(b"new")) },
        ]).await.unwrap();
        eng.flush_memtable().await.unwrap();
        let batch: Vec<_> = keys.iter().rev().chain(&keys[..4]).cloned().collect();
        for ts in [a,b] {
            let actual = p.mvcc_multi_get(1,100,&batch,ts).await.unwrap();
            assert_eq!(actual.len(), batch.len());
            for (v,k) in actual.into_iter().zip(&batch) {
                assert_eq!(v,p.mvcc_get(1,100,k,ts).await.unwrap());
            }
        }
    }

    #[tokio::test]
    async fn phase2_in_memory_pessimistic_lock_fifo_wait_deadlock_and_zero_wal() {
        let cfg = StorageConfig { object_store: ObjectStoreConfig::Memory, group_commit_interval_ms: 1,..Default::default() };
        let eng = PrimaryStorage::open(cfg).await.unwrap(); let p = PercolatorStorage::new(eng.clone());
        let (tid, tbl) = (1u64, 100u32); let ka = B::from_static(b"\x01acct_a"); let kb = B::from_static(b"\x01acct_b");
        // 1. In-memory pessimistic lock consumes 0 WAL writes (visible_lsn unchanged!).
        let lsn_before = eng.visible_lsn(); let locked = p
            .acquire_pessimistic_locks(tid, tbl, 10, 10, ka.clone(), 0, 5_000, std::slice::from_ref(&ka), ms(500)).await.unwrap();
        assert_eq!(locked, vec![ka.clone()]); assert_eq!(eng.visible_lsn(), lsn_before, "in-memory pessimistic lock must require 0 WAL writes");
        // 2. FIFO wait wakeup: txn 20 blocks on `ka`, wakes immediately when txn 10 commits via 1PC.
        let p2 = p.clone(); let ka2 = ka.clone(); let waiter = tokio::spawn(async move {
            p2.acquire_pessimistic_locks(tid, tbl, 20, 20, ka2.clone(), 0, 5_000, std::slice::from_ref(&ka2), ms(2_000)).await
        }); tokio::time::sleep(ms(20)).await;
        // Release txn 10's in-memory pessimistic lock -> txn 20 acquires immediately.
        assert_eq!(p.release_pessimistic_locks(tid, tbl, 10, std::slice::from_ref(&ka)), 1); assert!(waiter.await.unwrap().is_ok());
        // 3. Instant cycle deadlock detection (AB / BA): txn 20 holds `ka`, txn 30 holds `kb`.
        p.acquire_pessimistic_locks(tid, tbl, 30, 30, kb.clone(), 0, 5_000, std::slice::from_ref(&kb), ms(500)).await.unwrap();
        let p_ab = p.clone(); let kb_ab = kb.clone(); let t20_wait = tokio::spawn(async move {
            p_ab.acquire_pessimistic_locks(tid, tbl, 20, 20, kb_ab.clone(), 0, 5_000, std::slice::from_ref(&kb_ab), ms(2_000)).await
        }); tokio::time::sleep(ms(20)).await;
        let dl_err = p.acquire_pessimistic_locks(tid, tbl, 30, 30, ka.clone(), 0, 5_000, std::slice::from_ref(&ka), ms(2_000)).await.unwrap_err();
        assert!(matches!(dl_err, E::Deadlock), "expected Deadlock, got {dl_err:?}");
        // Clean up txn 30's lock so txn 20 unblocks cleanly.
        assert_eq!(p.release_pessimistic_locks(tid, tbl, 30, std::slice::from_ref(&kb)), 1); assert!(t20_wait.await.unwrap().is_ok());
        assert_eq!(p.release_pessimistic_locks(tid, tbl, 20, &[ka.clone(), kb.clone()]), 2);
        // 4. `for_update_ts` write-conflict check catches commits that landed after `for_update_ts` (e.g., failover).
        let cts = p.commit_1pc(tid, tbl, 40, vec![Pm { logical_key: ka.clone(), kind: Mk::Put(B::from_static(b"v40")) }]).await.unwrap();
        let stale_err = p.acquire_pessimistic_locks(tid, tbl, 35, 35, ka.clone(), 0, 5_000, std::slice::from_ref(&ka), ms(500)).await.unwrap_err();
        assert!(matches!(stale_err, E::WriteConflict(_)), "expected WriteConflict against cts {cts}, got {stale_err:?}");
    }
}
