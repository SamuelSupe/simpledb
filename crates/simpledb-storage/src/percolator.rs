use crate::engine::{StorageEngine, TenantScopedStorage as Tss};
use crate::mvcc_lock::{
    CellLockTable, LockInsertGuard, LockKind as Lk, MvccLock as Ml, MvccWrite as Mw,
    MvccWriteKind as Wk,
};
use crate::{prefix_end_ok, prelude::*, wal::WriteOp as Wo};
use serde::{Deserialize, Serialize};
use simpledb_common::codec::{
    MVCC_SUBTAG_ROW, decode_mvcc_write_logical_into as dec_log, encode_mvcc_data_key as dk_key,
    encode_mvcc_lock_key as lk_key, encode_mvcc_write_key as wk_key,
    encode_mvcc_write_key_prefix as wk_pfx, encode_mvcc_write_subtag_prefix as sub_pfx,
    mvcc_write_key_prefix_and_ts as wk_parts, prefix_end,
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
        Committed { commit_ts: u64 },
        RolledBack,
        Locked { ttl_remaining_ms: u64, min_commit_ts: u64, use_async_commit: bool, secondaries: Vec<(u32, B)> },
        LockNotFound,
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
        ret_if!(muts.len() <= 1, muts);
        let mut m = BTreeMap::new();
        for x in muts.drain(..) { m.insert(x.logical_key, x.kind); }
        m.into_iter().map(|(logical_key, kind)| Pm { logical_key, kind }).collect()
    }
    fn wr_op(key: B, start_ts: u64, kind: Wk, rb: bool) -> R<Wo> { Ok(Wo::put(key, Mw { start_ts, kind, has_overlapped_rollback: rb }.encode()?)) }
    fn chk_sts(s: u64) -> R<()> {
        bail_if!(s >= u64::MAX - 1, E::SemanticError("start_ts overflow".into()));
        Ok(())
    }
    fn locked_err(l: &Ml) -> E {
        let ttl_ms = l.ttl_remaining_ms(now_unix_ms()).min(u32::MAX as u64) as u32;
        E::KeyLocked { primary_key_hex: hex::encode(&l.primary_key), primary_partition: l.primary_partition, start_ts: l.start_ts, ttl_ms }
    }
}
#[derive(Clone)]
pub struct PercolatorStorage(Arc<dyn StorageEngine>, Arc<CellLockTable>);
impl PercolatorStorage {
    def_fns! {
        pub fn new(engine: Arc<dyn StorageEngine>) -> Self {
            let lt = engine.lock_table().cloned().unwrap_or_else(|| Arc::new(CellLockTable::new()));
            Self(engine, lt)
        }
        pub fn lock_table(&self) -> &Arc<CellLockTable> { &self.1 }
        fn sc(&self, tid: Tid) -> Tss { Tss::new(self.0.clone(), tid) }
        fn rw(&self) -> R<()> { bail_if!(self.0.is_read_only(), E::ReadOnly); Ok(()) }
        fn chk_gc(&self, ts: u64) -> R<()> { let sp = self.0.global_gc_safepoint(); bail_if!(sp > 0 && ts <= sp, E::TransactionAborted(format!("ts {ts} <= global_gc_safepoint {sp}"))); Ok(()) }
        async fn lock_lks(&self, t: Tid, b: Tbl, lks: &[B]) -> (Vec<B>, Vec<Omg<()>>) {
            let ks: Vec<_> = lks.iter().map(|k| lk_key(t, b, k)).collect();
            let gs = self.1.lock_keys(&ks).await;
            (ks, gs)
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
                drop(latches);
                return Ok(());
            }
            sc.commit_ops_elr(ops, d, Some(Box::new(move || drop(latches)))).await?;
            unl.iter().for_each(|lk| _ = self.1.remove_if_owned(lk, s));
            Ok(())
        }
        fn required_data(&self, value: Option<B>, read_ts: u64, start_ts: u64) -> R<B> {
            if let Some(v) = value { return Ok(v); }
            // GC can overtake the snapshot between reading the write and its
            // data. A retained base version can be older than the safepoint.
            self.chk_gc(read_ts)?;
            Err(cor(format!("missing MVCC data for start_ts {start_ts}")))
        }
        pub async fn commit_1pc(&self, t: Tid, b: Tbl, s: u64, muts: Vec<Pm>) -> R<u64> { self.commit_1pc_for_partition(t, b, s, 0, muts).await }
        pub async fn commit_1pc_for_partition(&self, t: Tid, b: Tbl, s: u64, pp: u32, muts: Vec<Pm>) -> R<u64> { self.commit_local(t, s, vec![(b, pp, muts)]).await }
        pub async fn commit_1pc_for_partition_at(&self, t: Tid, b: Tbl, s: u64, pp: u32, muts: Vec<Pm>, c_ts: &HashMap<B, u64>) -> R<u64> { self.commit_local_at(t, s, vec![(b, pp, muts)], &c_ts.iter().map(|(k, &v)| ((b, k.clone()), v)).collect::<HashMap<_, _>>()).await }
        pub async fn rollback_2pc(&self, t: Tid, b: Tbl, s: u64, ks: &[B]) -> R<()> {
            self.rw()?;
            let (_, latches) = self.lock_lks(t, b, ks).await;
            self.rollback_locked(t, b, s, ks, latches).await
        }
        pub async fn resolve_lock(&self, t: Tid, b: Tbl, s: u64, c: u64, ks: &[B]) -> R<usize> {
            let owned;
            let tg = pick!(ks.is_empty() => { owned = self.1.list_keys_by_start_ts(t, b, s); &owned } ; ks);
            ret_if!(tg.is_empty(), Ok(0));
            pick!(c > 0 => self.commit_2pc(t, b, s, c, tg, Dur::Sync).await? ; self.rollback_2pc(t, b, s, tg).await?);
            Ok(tg.len())
        }
        pub async fn mvcc_get(&self, t: Tid, b: Tbl, lk: &[u8], ts: u64) -> R<Option<B>> { Ok(self.mvcc_get_versioned(t, b, lk, ts).await?.map(|(_, v)| v)) }
        pub async fn mvcc_get_versioned(&self, t: Tid, b: Tbl, k: &[u8], ts: u64) -> R<Option<(u64, B)>> {
            when!(let Some(l) = self.1.record_read_and_check_lock(&lk_key(t, b, k), ts) => return Err(locked_err(&l)));
            let (sc, sk, ek) = (self.sc(t), wk_key(t, b, k, ts), prefix_end_ok(&wk_pfx(t, b, k))?);
            let (cts, w) = some_or!(self.first_write(&sc, &sk, &ek, |c, w| (c <= ts && !matches!(w.kind, Wk::Rollback | Wk::Lock)).then_some(true)).await? => return Ok(None));
            match w.kind {
                Wk::PutInline(v) => Ok(Some((cts, v))),
                Wk::PutDataRef => {
                    let value = sc.get(&dk_key(t, b, k, w.start_ts), self.0.visible_lsn()).await?;
                    Ok(Some((cts, self.required_data(value, ts, w.start_ts)?)))
                }
                Wk::Delete | Wk::Rollback | Wk::Lock => Ok(None),
            }
        }
        fn stage_locks(&self, (t, b): (Tid, Tbl), s: u64, ms: &[Pm], mut mk: impl FnMut(&Pm) -> Ml) -> R<(LockInsertGuard, Vec<(B, u8)>)> {
            let (mut g, mut out) = (LockInsertGuard::new(self.1.clone(), s), Vec::with_capacity(ms.len()));
            for m in ms {
                let lk = lk_key(t, b, &m.logical_key);
                let st = match self.1.try_insert_tentative(lk.clone(), mk(m)).map_err(|e| locked_err(&e))? {
                    Some(prev) => { let st = pick!(prev.is_some() => 0 ; 1); g.push(lk.clone(), prev); st }
                    None => 2,
                };
                out.push((lk, st));
            }
            std::sync::atomic::fence(SC);
            Ok((g, out))
        }
        pub async fn check_secondary_locks(&self, t: Tid, b: Tbl, s: u64, ks: &[B]) -> R<Slc> {
            self.rw()?; // STOR-P0-3: Fail closed on read-only engines.
            chk_sts(s)?;
            let ((lks, latches), sc, mut max_min) = (self.lock_lks(t, b, ks).await, self.sc(t), s.saturating_add(1));
            for (k, lk) in ks.iter().zip(&lks) {
                when!(let Some(l) = self.1.get_lock(lk).filter(|l| l.start_ts == s && l.use_async_commit) => max_min = max_min.max(l.min_commit_ts); continue);
                when!(let Some(st) = self.ws(&sc, (t, b), k, s).await? => return Ok(st.map_or(Slc::Aborted, |commit_ts| Slc::AlreadyCommitted { commit_ts })));
                match self.rollback_locked(t, b, s, std::slice::from_ref(k), latches).await {
                    Ok(()) => return Ok(Slc::Aborted),
                    Err(E::WriteConflict(_)) => {
                        when!(let Some(Some(commit_ts)) = self.ws(&sc, (t, b), k, s).await? => return Ok(Slc::AlreadyCommitted { commit_ts }));
                        return Err(E::WriteConflict(format!("secondary conflict {s}")));
                    }
                    Err(e) => return Err(e),
                }
            }
            Ok(Slc::AllLocked { max_min_commit_ts: max_min })
        }
    }
    async fn first_write<P: Fn(u64, &Mw) -> Option<bool> + Send + Sync>(
        &self,
        sc: &Tss,
        s: &[u8],
        e: &[u8],
        pred: P,
    ) -> R<Option<(u64, Mw)>> {
        let mut found = None;
        sc.visit_puts(s, e, self.0.visible_lsn(), &mut |k, v| {
            let (_, cts) = some_or!(wk_parts(k) => return Ok(true));
            let w = Mw::decode(v)?;
            Ok(match pred(cts, &w) {
                Some(true) => {
                    found = Some((cts, w));
                    false
                }
                Some(false) => false,
                None => true,
            })
        })
        .await?;
        Ok(found)
    }
    async fn visit_writes<F: FnMut(&[u8], u64, Mw, &mut bool) -> R<bool> + Send>(
        &self,
        sc: &Tss,
        s: &[u8],
        e: &[u8],
        (snap, hi): (u64, u64),
        mut on: F,
    ) -> R<()> {
        let (mut last, mut done) = (Vec::with_capacity(64), false);
        sc.visit_puts(s, e, snap, &mut |k, v| {
            let (pfx, ts) = wk_parts(k).ok_or_else(|| cor("invalid write key"))?;
            when!(last.as_slice() != pfx => last.clear(); last.extend_from_slice(pfx); done = false);
            ret_if!(done || ts > hi, Ok(true));
            let w = Mw::decode(v)?;
            ret_if!(matches!(w.kind, Wk::Rollback | Wk::Lock), Ok(true));
            on(k, ts, w, &mut done)
        }).await
    }
    pub async fn mvcc_visit_puts<F: FnMut(&[u8], &B) -> R<bool> + Send>(
        &self,
        t: Tid,
        b: Tbl,
        swk: &[u8],
        ewk: &[u8],
        ts: u64,
        mut f: F,
    ) -> R<()> {
        when!(let Some(l) = self.1.record_range_read_and_check_overlap(t, b, swk, ewk, ts) => return Err(locked_err(&l)));
        const MAX_BUF_ROWS: usize = 64;
        const MAX_BUF_BYTES: usize = 4 << 20;
        let (sc, mut scr) = (self.sc(t), Vec::with_capacity(64));
        let (mut next_swk, mut buf) = (None::<B>, Vec::new());
        loop {
            let snap = self.0.visible_lsn();
            let (mut buf_bytes, mut resume) = (0usize, None::<B>);
            let cur = next_swk.as_deref().unwrap_or(swk);
            self.visit_writes(&sc, cur, ewk, (snap, ts), |k, _, w, done| {
                *done = true;
                let item = match w.kind {
                    Wk::Delete | Wk::Rollback | Wk::Lock => return Ok(true),
                    Wk::PutInline(val) if buf.is_empty() => {
                        dec_log(k, &mut scr)?;
                        return f(&scr, &val);
                    }
                    Wk::PutInline(val) => {
                        dec_log(k, &mut scr)?;
                        buf_bytes += scr.len() + val.len();
                        Ok(val)
                    }
                    Wk::PutDataRef => {
                        dec_log(k, &mut scr)?;
                        buf_bytes += scr.len();
                        Err(w.start_ts)
                    }
                };
                buf.push((scr.clone(), item));
                if buf.len() >= MAX_BUF_ROWS || buf_bytes >= MAX_BUF_BYTES {
                    resume = prefix_end(&k[..k.len() - 8]);
                    return Ok(false);
                }
                Ok(true)
            })
            .await?;
            if !buf.is_empty() {
                let rks: Vec<_> = buf
                    .iter()
                    .filter_map(|(lk, it)| it.as_ref().err().map(|&s| dk_key(t, b, lk, s)))
                    .collect();
                let values = sc.multi_get(&rks, snap.max(self.0.visible_lsn())).await?;
                if values.len() != rks.len() {
                    return Err(cor("MVCC data batch length mismatch"));
                }
                let mut vals = values.into_iter();
                for (lk, it) in buf.drain(..) {
                    let v = match it {
                        Ok(v) => v,
                        Err(start_ts) => self.required_data(vals.next().flatten(), ts, start_ts)?,
                    };
                    if !f(&lk, &v)? {
                        return Ok(());
                    }
                }
            }
            match resume {
                Some(n) if n.as_ref() < ewk => next_swk = Some(n),
                _ => break,
            }
        }
        Ok(())
    }
    def_fns! {
        async fn rollback_locked(&self, t: Tid, b: Tbl, s: u64, lks: &[B], latches: Vec<Omg<()>>) -> R<()> {
            self.rw()?;
            let (sc, sp, mut ops, mut unl) = (self.sc(t), self.0.global_gc_safepoint(), Vec::with_capacity(lks.len() * 3), vec![]);
            for lk in lks {
                let lock_k = lk_key(t, b, lk);
                let owned = self.1.get_lock(&lock_k).filter(|l| l.start_ts == s);
                if let Some(st) = self.ws(&sc, (t, b), lk, s).await? {
                    when!(let Some(c) = st => return Err(E::WriteConflict(format!("committed {c}"))));
                    when!(owned.is_some() => ops.push(Wo::del(lock_k.clone())); unl.push(lock_k));
                    continue;
                }
                if let Some(l) = owned {
                    ops.push(Wo::del(lock_k.clone())); unl.push(lock_k);
                    when!(l.lock_type == Lk::Put && l.short_value.is_none() => ops.push(Wo::del(dk_key(t, b, lk, s))));
                } else if sp > 0 && s <= sp {
                    continue;
                }
                let rbk = wk_key(t, b, lk, s);
                if let Some(raw) = sc.get(&rbk, self.0.visible_lsn()).await? && let Ok(mut ex) = Mw::decode(&raw) && ex.start_ts != s && ex.kind != Wk::Rollback {
                    if !ex.has_overlapped_rollback {
                        ex.has_overlapped_rollback = true;
                        ops.push(Wo::put(rbk.clone(), ex.encode()?));
                        // Co-write every intermediate Wk::Delete (`c > s`) in the same WAL batch so
                        // lower-level bottommost GC compaction cannot drop a Delete shadowing `rbk@L_new`.
                        let pfx = wk_pfx(t, b, lk);
                        let mut dels = Vec::new();
                        sc.visit_puts(&pfx, &rbk, self.0.visible_lsn(), &mut |k, v| {
                            if let Some((_, c)) = wk_parts(k)
                                && c > s
                                && Mw::decode(v).is_ok_and(|w| w.kind == Wk::Delete)
                            {
                                dels.push((B::copy_from_slice(k), v.clone()));
                            }
                            Ok(true)
                        })
                        .await?;
                        for (dk, dv) in dels {
                            ops.push(Wo::put(dk, dv));
                        }
                    }
                } else { ops.push(wr_op(rbk, s, Wk::Rollback, false)?); }
            }
            self.commit_unlock(&sc, ops, unl, s, Dur::Sync, latches).await
        }
        pub async fn prewrite(&self, req: Preq) -> R<Presp> { self.prewrite_at(req, &HashMap::new()).await }
        pub async fn prewrite_at(&self, mut req: Preq, c_ts: &HashMap<B, u64>) -> R<Presp> {
            self.rw()?; chk_sts(req.start_ts)?; self.chk_gc(req.start_ts)?;
            let max_chk = req.mutations.iter().filter_map(|m| c_ts.get(&m.logical_key).copied()).fold(req.start_ts, u64::max);
            let base = req.min_commit_ts.max(max_chk.saturating_add(1));
            bail_if!(base == u64::MAX, E::SemanticError("start_ts overflow".into()));
            ret_if!(req.mutations.is_empty(), Ok(Presp { min_commit_ts: base, written_keys: vec![] }));
            req.mutations = collapse(req.mutations);
            let (t, b, s, now) = (req.tenant_id, req.table_id, req.start_ts, now_unix_ms());
            let (sc, lks): (_, Vec<_>) = (self.sc(t), req.mutations.iter().map(|m| lk_key(t, b, &m.logical_key)).collect());
            let latches = self.1.lock_keys(&lks).await;
            let (guard, staged) = self.stage_locks((t, b), s, &req.mutations, |m| {
                let (kind, sv) = match &m.kind {
                    Mk::Put(v) if v.len() <= INLINE_MAX => (Lk::Put, Some(v.clone())),
                    Mk::Put(_) => (Lk::Put, None), Mk::Delete => (Lk::Delete, None), Mk::LockOnly => (Lk::Pessimistic, None),
                };
                let mut l = Ml::new(kind, s, req.primary_key.clone(), req.primary_partition, req.ttl_ms.max(10), now, base);
                (l.use_async_commit, l.short_value) = (req.use_async_commit, sv);
                when!(m.logical_key == req.primary_key && req.use_async_commit => l.secondaries = req.secondaries.clone());
                l
            })?;
            let (mut fmin, mut rmin) = (base.max(self.1.max_read_ts().saturating_add(1)) | 1, 0u64);
            bail_if!(fmin == u64::MAX, E::SemanticError("start_ts overflow".into()));
            let (mut ops, mut written_keys) = (Vec::with_capacity(staged.len() * 2), vec![]);
            for (m, (lk, st)) in req.mutations.into_iter().zip(staged) {
                let chk = c_ts.get(&m.logical_key).copied().unwrap_or(s).max(s);
                if let Some((cts, w)) = self.conflict(&sc, (t, b), &m.logical_key, s, chk).await? {
                    bail_if!(w.start_ts != s, E::WriteConflict(format!("conflict {cts} >= {chk}")));
                    bail_if!(w.kind == Wk::Rollback, E::TransactionAborted(format!("rb {s}")));
                    when!(st == 1 => _ = self.1.remove_if_owned(&lk, s));
                    rmin = rmin.max(cts); written_keys.push(m.logical_key); continue;
                }
                bail_if!(self.has_rb(&sc, &wk_key(t, b, &m.logical_key, s)).await?, E::TransactionAborted(format!("rb {s}")));
                let l = self.1.get_lock(&lk).filter(|l| l.start_ts == s).ok_or_else(|| E::TransactionAborted(format!("lock {s} evicted")))?;
                if st == 2 {
                    let lm = l.min_commit_ts | 1;
                    bail_if!(lm == u64::MAX, E::SemanticError("start_ts overflow".into()));
                    fmin = fmin.max(lm); rmin = rmin.max(lm); written_keys.push(m.logical_key); continue;
                }
                // Only WAL application may expose a higher bound to readers.
                // A rejected retry must leave the original lock blocking.
                let mut eff = (*l).clone();
                eff.min_commit_ts = eff.min_commit_ts.max(fmin) | 1;
                fmin = fmin.max(eff.min_commit_ts);
                bail_if!(fmin == u64::MAX, E::SemanticError("start_ts overflow".into()));
                rmin = rmin.max(fmin); ops.push(Wo::put(lk, eff.encode()?));
                when!(let Mk::Put(big) = m.kind, big.len() > INLINE_MAX => ops.push(Wo::put(dk_key(t, b, &m.logical_key, s), big)));
                written_keys.push(m.logical_key);
            }
            if ops.is_empty() {
                self.0.ensure_external_read_durable(self.0.visible_lsn()).await?;
                guard.disarm();
                drop(latches);
            } else if self.0.lock_table().is_some() {
                // R6-S1: Transfer guard and latches into ELR so future cancellation cannot
                // revert tentative locks or drop latches before apply_memtable completes.
                let _ = sc.commit_ops_elr(ops, Dur::Sync, Some(Box::new(move || { drop(guard); drop(latches); }))).await?;
            } else {
                let _ = sc.commit_ops_elr(ops, Dur::Sync, Some(Box::new(move || drop(latches)))).await?;
                guard.disarm();
            }
            Ok(Presp { min_commit_ts: pick!(rmin > 0 => rmin ; fmin), written_keys })
        }
        pub async fn commit_local(&self, t: Tid, s: u64, gs: Vec<(Tbl, u32, Vec<Pm>)>) -> R<u64> { self.commit_local_at(t, s, gs, &HashMap::new()).await }
        pub async fn commit_local_at(&self, t: Tid, s: u64, gs: Vec<(Tbl, u32, Vec<Pm>)>, c_ts: &HashMap<(Tbl, B), u64>) -> R<u64> {
            self.commit_local_inputs(t, s, gs, c_ts).await.map_err(|e| e.error)
        }
        /// Like commit_local_at, preserving the index of a blocked input group.
        pub async fn commit_local_inputs(&self, t: Tid, s: u64, gs: Vec<(Tbl, u32, Vec<Pm>)>, c_ts: &HashMap<(Tbl, B), u64>) -> Result<u64, InputError> {
            self.rw()?; chk_sts(s)?; self.chk_gc(s)?;
            let (mut col, mut lks, mut max_chk) = (Vec::with_capacity(gs.len()), Vec::new(), s);
            for (b, pp, muts) in gs {
                let muts = collapse(muts);
                for m in &muts { when!(let Some(&c) = c_ts.get(&(b, m.logical_key.clone())) => max_chk = max_chk.max(c)); lks.push(lk_key(t, b, &m.logical_key)); }
                col.push((b, pp, muts));
            }
            // STOR-P0-2: Hold per-key latches across tentative 1PC staging, conflict check, WAL commit.
            let latches = self.1.lock_keys(&lks).await;
            let mut existing_locks = Vec::new();
            let mut max_min = 0u64;
            for (b, _, muts) in &col {
                for m in muts {
                    let lk = lk_key(t, *b, &m.logical_key);
                    if let Some(l) = self.1.get_lock(&lk).filter(|l| l.start_ts == s) {
                        max_min = max_min.max(l.min_commit_ts);
                        existing_locks.push((
                            *b,
                            m.logical_key.clone(),
                            lk,
                            l,
                            matches!(&m.kind, Mk::Put(v) if v.len() > INLINE_MAX),
                        ));
                    }
                }
            }
            let (mut gs, mut batches, sc, now) = (Vec::with_capacity(col.len()), vec![], self.sc(t), now_unix_ms());
            for (input, (b, pp, muts)) in col.into_iter().enumerate() {
                let (g, _) = self.stage_locks((t, b), s, &muts, |m| Ml::new(Lk::Put, s, m.logical_key.clone(), pp, 1_000, now, max_chk.saturating_add(1).max(max_min))).map_err(InputError::at(input))?;
                gs.push(g); batches.push((b, muts));
            }
            std::sync::atomic::fence(SC);
            let cts = max_chk.saturating_add(1).max(max_min).max(self.1.max_read_ts().saturating_add(1)) | 1;
            bail_if!(cts == u64::MAX, E::SemanticError("start_ts overflow".into()).into());
            let mut ops = vec![];
            for (b, k, lk, old_l, new_big_put) in &existing_locks {
                ops.push(Wo::del(lk.clone()));
                if old_l.lock_type == Lk::Put && old_l.short_value.is_none() && !*new_big_put {
                    ops.push(Wo::del(dk_key(t, *b, k, s)));
                }
            }
            for (b, muts) in batches {
                for m in &muts {
                    let chk = c_ts.get(&(b, m.logical_key.clone())).copied().unwrap_or(s).max(s);
                    when!(let Some((c, _)) = self.conflict(&sc, (t, b), &m.logical_key, s, chk).await? => return Err(E::WriteConflict(format!("1PC conflict {c} >= {chk}")).into()));
                    bail_if!(self.has_rb(&sc, &wk_key(t, b, &m.logical_key, s)).await?, E::TransactionAborted(format!("1PC rb {s}")).into());
                    let wk = wk_key(t, b, &m.logical_key, cts);
                    let kind = match &m.kind {
                        Mk::Put(v) if v.len() <= INLINE_MAX => Wk::PutInline(v.clone()),
                        Mk::Put(v) => { ops.push(Wo::put(dk_key(t, b, &m.logical_key, s), v.clone())); Wk::PutDataRef }
                        Mk::Delete => Wk::Delete, Mk::LockOnly => Wk::Lock,
                    };
                    ops.push(wr_op(wk.clone(), s, kind, self.has_rb(&sc, &wk).await?)?);
                }
            }
            if ops.is_empty() {
                self.0.ensure_external_read_durable(self.0.visible_lsn()).await?;
                drop(gs);
                drop(latches);
            } else {
                // R6-S1: Transfer tentative 1PC guards and latches into ELR so future cancellation
                // cannot drop tentative locks before apply_memtable advances visible_lsn.
                let _ = sc.commit_ops_elr(ops, Dur::Sync, Some(Box::new(move || { drop(gs); drop(latches); }))).await?;
                for (_, _, lk, _, _) in &existing_locks {
                    let _ = self.1.remove_if_owned(lk, s);
                }
            }
            Ok(cts)
        }
        pub async fn commit_2pc(&self, t: Tid, b: Tbl, s: u64, c: u64, ks: &[B], d: Dur) -> R<()> {
            self.rw()?;
            bail_if!(c <= s, E::SemanticError(format!("invalid commit_ts {c} <= {s}")));
            let ((lock_ks, latches), sc, mut ops, mut unl) = (self.lock_lks(t, b, ks).await, self.sc(t), Vec::with_capacity(ks.len() * 2), vec![]);
            for (lk, lock_k) in ks.iter().zip(lock_ks) {
                if let Some(l) = self.1.get_lock(&lock_k).filter(|l| l.start_ts == s) {
                    bail_if!(l.min_commit_ts > 0 && c < l.min_commit_ts, E::WriteConflict(format!("cts {c} < min {}", l.min_commit_ts)));
                    ops.push(Wo::del(lock_k.clone())); unl.push(lock_k);
                    let kind = match l.lock_type { Lk::Put => l.short_value.clone().map_or(Wk::PutDataRef, Wk::PutInline), Lk::Delete => Wk::Delete, Lk::Pessimistic => Wk::Lock };
                    let wk = wk_key(t, b, lk, c);
                    ops.push(wr_op(wk.clone(), s, kind, self.has_rb(&sc, &wk).await?)?);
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
            let (sc, lk, wr) = (self.sc(t), lk_key(t, b, pk), !self.0.is_read_only());
            let latch = self.1.lock_one(&lk).await;
            if let Some(l) = self.1.get_lock(&lk).filter(|l| l.start_ts == s) {
                // The status RPC is authoritative only on the actual primary.
                // A secondary with the same row key can have a different TTL.
                bail_if!(l.primary_key.as_ref() != pk, E::WriteConflict("status requested on a secondary lock".into()));
                let mut min_commit_ts = l.min_commit_ts;
                let secondaries = if l.use_async_commit { l.secondaries.clone() } else {
                    if l.is_expired(now) && wr {
                        return match self.rollback_locked(t, b, s, &[B::copy_from_slice(pk)], vec![latch]).await {
                            Ok(()) => Ok(Tsr::RolledBack),
                            Err(E::WriteConflict(m)) => {
                                when!(let Some(Some(commit_ts)) = self.ws(&sc, (t, b), pk, s).await? => self.1.remove_if_owned(&lk, s); return Ok(Tsr::Committed { commit_ts }));
                                Err(E::WriteConflict(m))
                            }
                            Err(e) => Err(e),
                        };
                    }
                    if caller > 0 && min_commit_ts <= caller && wr {
                        // Keep the old bound visible until the WAL batch is applied.
                        self.1.observe_ts(caller);
                        let mut u = (*l).clone();
                        u.min_commit_ts = caller.saturating_add(1) | 1;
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
    pub async fn row_history_page(
        &self,
        t: Tid,
        b: Tbl,
        lo: u64,
        hi: u64,
        cursor: Option<B>,
    ) -> R<(Vec<Rv>, Option<B>)> {
        const PAGE: usize = 4 << 20;
        let prefix = sub_pfx(t, b, MVCC_SUBTAG_ROW);
        let end = prefix_end(&prefix).ok_or_else(|| cor("row prefix"))?;
        let start = cursor.as_deref().unwrap_or(&prefix);
        if !start.starts_with(&prefix) {
            return Err(E::SemanticError("invalid history cursor".into()));
        }
        if let Some(lock) = self
            .1
            .record_range_read_and_check_overlap(t, b, start, &end, hi)
        {
            return Err(locked_err(&lock));
        }
        let (sc, snap) = (self.sc(t), self.0.visible_lsn());
        let (mut pending, mut next, mut size, mut refs) = (Vec::new(), None, 0, 0);
        self.visit_writes(&sc, start, &end, (snap, hi), |k, commit_ts, w, done| {
            if pending.len() >= 4096 || refs >= 64 || size >= PAGE {
                next = Some(B::copy_from_slice(k));
                return Ok(false);
            }
            *done = commit_ts <= lo;
            let mut logical = Vec::new();
            dec_log(k, &mut logical)?;
            let (value, data_ts) = match w.kind {
                Wk::Delete | Wk::Rollback | Wk::Lock => (None, None),
                Wk::PutInline(v) => (Some(v), None),
                Wk::PutDataRef => {
                    refs += 1;
                    (None, Some(w.start_ts))
                }
            };
            size += logical.len() + value.as_ref().map_or(0, B::len) + 32;
            pending.push((
                Rv {
                    key: logical.into(),
                    commit_ts,
                    value,
                },
                data_ts,
            ));
            Ok(true)
        })
        .await?;
        // References carry no length. Resolve them incrementally so a page
        // never fetches thousands of external values into a single buffer.
        let (mut rows, mut bytes) = (Vec::with_capacity(pending.len()), 0);
        for (mut row, data_ts) in pending {
            if bytes >= PAGE {
                next = Some(wk_key(t, b, &row.key, row.commit_ts));
                break;
            }
            if let Some(ts) = data_ts {
                let value = sc.get(&dk_key(t, b, &row.key, ts), snap.max(self.0.visible_lsn())).await?;
                let data = self.required_data(value, lo, ts)?;
                if !rows.is_empty() && bytes + data.len() > PAGE {
                    next = Some(wk_key(t, b, &row.key, row.commit_ts));
                    break;
                }
                row.value = Some(data);
            }
            bytes += row.key.len() + row.value.as_ref().map_or(0, B::len) + 32;
            rows.push(row);
        }
        Ok((rows, next))
    }

    pub async fn row_history(&self, t: Tid, b: Tbl, lo: u64, hi: u64, lim: usize) -> R<Vec<Rv>> {
        let (mut rows, mut cursor, mut size) = (Vec::new(), None, 0);
        loop {
            let (page, next) = self.row_history_page(t, b, lo, hi, cursor).await?;
            for row in page {
                size += row.key.len() + row.value.as_ref().map_or(0, B::len) + 32;
                if size > lim {
                    return Err(E::Unsupported(
                        "distributed archive exceeds size limit".into(),
                    ));
                }
                rows.push(row);
            }
            if next.is_none() {
                return Ok(rows);
            }
            cursor = next;
        }
    }
}
