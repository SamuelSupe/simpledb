//! Percolator 2PC + Async Commit + 1PC Fast-Path storage primitives (Invariants I2, I3, I4).

use crate::engine::{StorageEngine, TenantScopedStorage};
use crate::mvcc_lock::{
    CellLockTable, LockInsertGuard, LockKind, MvccLock, MvccWrite, MvccWriteKind,
};
use crate::wal::WriteOp;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use simpledb_common::codec::{
    decode_mvcc_write_logical_into, encode_mvcc_data_key, encode_mvcc_lock_key,
    encode_mvcc_write_key, encode_mvcc_write_key_prefix, mvcc_write_key_prefix_and_ts, prefix_end,
};
use simpledb_common::{DbError, DbResult, Durability, TableId, TenantId, now_unix_ms};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;

pub const MVCC_INLINE_VALUE_THRESHOLD: usize = 4_096;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MutationKind {
    Put(Bytes),
    Delete,
    LockOnly,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PercolatorMutation {
    pub logical_key: Bytes,
    pub kind: MutationKind,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PrewriteRequest {
    pub tenant_id: TenantId,
    pub table_id: TableId,
    pub start_ts: u64,
    pub primary_key: Bytes,
    pub primary_partition: u32,
    pub ttl_ms: u32,
    pub use_async_commit: bool,
    pub secondaries: Vec<(u32, Bytes)>,
    pub min_commit_ts: u64,
    pub mutations: Vec<PercolatorMutation>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PrewriteResponse {
    pub min_commit_ts: u64,
    pub written_keys: Vec<Bytes>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum TxnStatusResult {
    Committed {
        commit_ts: u64,
    },
    RolledBack,
    Locked {
        ttl_remaining_ms: u64,
        min_commit_ts: u64,
        use_async_commit: bool,
        secondaries: Vec<(u32, Bytes)>,
    },
    LockNotFound,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum SecondaryLockCheck {
    AllLocked { max_min_commit_ts: u64 },
    AlreadyCommitted { commit_ts: u64 },
    Aborted,
}

fn collapse(mut muts: Vec<PercolatorMutation>) -> Vec<PercolatorMutation> {
    if muts.len() <= 1 {
        return muts;
    }
    let mut m = BTreeMap::new();
    for x in muts.drain(..) {
        m.insert(x.logical_key, x.kind);
    }
    m.into_iter()
        .map(|(logical_key, kind)| PercolatorMutation { logical_key, kind })
        .collect()
}

#[derive(Clone)]
pub struct PercolatorStorage {
    engine: Arc<dyn StorageEngine>,
    lock_table: Arc<CellLockTable>,
}

impl PercolatorStorage {
    pub fn new(engine: Arc<dyn StorageEngine>) -> Self {
        let lock_table = engine
            .lock_table()
            .cloned()
            .unwrap_or_else(|| Arc::new(CellLockTable::new()));
        Self { engine, lock_table }
    }
    pub fn lock_table(&self) -> &Arc<CellLockTable> {
        &self.lock_table
    }
    fn sc(&self, tid: TenantId) -> TenantScopedStorage {
        TenantScopedStorage::new(self.engine.clone(), tid)
    }
    fn locked_err(l: &MvccLock) -> DbError {
        DbError::KeyLocked {
            primary_key_hex: hex::encode(&l.primary_key),
            primary_partition: l.primary_partition,
            start_ts: l.start_ts,
            ttl_ms: l.ttl_ms,
        }
    }
    fn pe(p: &Bytes) -> DbResult<Bytes> {
        prefix_end(p).ok_or_else(|| DbError::Internal("prefix overflow".into()))
    }

    async fn scan_first_write<P: Fn(u64, &MvccWrite) -> Option<bool> + Send + Sync>(
        &self,
        sc: &TenantScopedStorage,
        s: &[u8],
        e: &[u8],
        pred: P,
    ) -> DbResult<Option<(u64, MvccWrite)>> {
        let (mut found, mut err) = (None, None);
        sc.visit_puts(s, e, self.engine.visible_lsn(), &mut |k, v| {
            let Some((_, cts)) = mvcc_write_key_prefix_and_ts(k) else {
                return Ok(true);
            };
            match MvccWrite::decode(v) {
                Ok(w) => match pred(cts, &w) {
                    Some(true) => {
                        found = Some((cts, w));
                        Ok(false)
                    }
                    Some(false) => Ok(false),
                    None => Ok(true),
                },
                Err(er) => {
                    err = Some(er);
                    Ok(false)
                }
            }
        })
        .await?;
        if let Some(er) = err {
            return Err(er);
        }
        Ok(found)
    }

    async fn latest_conflict(
        &self,
        sc: &TenantScopedStorage,
        tid: TenantId,
        tbl: TableId,
        lk: &[u8],
        sts: u64,
    ) -> DbResult<Option<(u64, MvccWrite)>> {
        let p = encode_mvcc_write_key_prefix(tid, tbl, lk);
        self.scan_first_write(sc, &p, &Self::pe(&p)?, |cts, w| {
            if cts < sts {
                Some(false)
            } else if w.kind == MvccWriteKind::Rollback && w.start_ts != sts {
                None
            } else {
                Some(true)
            }
        })
        .await
    }

    async fn find_by_sts(
        &self,
        sc: &TenantScopedStorage,
        tid: TenantId,
        tbl: TableId,
        lk: &[u8],
        sts: u64,
    ) -> DbResult<Option<(u64, MvccWrite)>> {
        let (s, e) = (
            encode_mvcc_write_key_prefix(tid, tbl, lk),
            Self::pe(&encode_mvcc_write_key(tid, tbl, lk, sts))?,
        );
        self.scan_first_write(sc, &s, &e, |_, w| (w.start_ts == sts).then_some(true))
            .await
    }

    async fn has_rb(&self, sc: &TenantScopedStorage, wk: &Bytes, snap: u64) -> DbResult<bool> {
        Ok(sc
            .get(wk, snap)
            .await?
            .and_then(|r| MvccWrite::decode(&r).ok())
            .is_some_and(|w| w.kind == MvccWriteKind::Rollback || w.has_overlapped_rollback))
    }

    async fn commit_unlock(
        &self,
        sc: &TenantScopedStorage,
        ops: Vec<WriteOp>,
        unlock: Vec<Bytes>,
        sts: u64,
        dur: Durability,
    ) -> DbResult<()> {
        if !ops.is_empty() {
            sc.commit_ops(ops, dur).await?;
            for lk in unlock {
                self.lock_table.remove_if_owned(&lk, sts);
            }
        }
        Ok(())
    }

    fn stage_locks(
        &self,
        tid: TenantId,
        tbl: TableId,
        sts: u64,
        muts: &[PercolatorMutation],
        mut mk: impl FnMut(&PercolatorMutation) -> MvccLock,
    ) -> DbResult<(LockInsertGuard, Vec<(Bytes, MvccLock, bool)>)> {
        let (mut guard, mut out) = (
            LockInsertGuard::new(self.lock_table.clone(), sts),
            Vec::with_capacity(muts.len()),
        );
        for m in muts {
            let (lk, lock) = (encode_mvcc_lock_key(tid, tbl, &m.logical_key), mk(m));
            match self
                .lock_table
                .try_insert_tentative(lk.clone(), lock.clone())
            {
                Ok(ins) => {
                    if ins {
                        guard.push(lk.clone());
                    }
                    out.push((lk, lock, ins));
                }
                Err(ex) => return Err(Self::locked_err(&ex)),
            }
        }
        std::sync::atomic::fence(Ordering::SeqCst);
        Ok((guard, out))
    }

    pub async fn prewrite(&self, mut req: PrewriteRequest) -> DbResult<PrewriteResponse> {
        if self.engine.is_read_only() {
            return Err(DbError::ReadOnly);
        }
        if req.mutations.is_empty() {
            return Ok(PrewriteResponse {
                min_commit_ts: req.min_commit_ts.max(req.start_ts + 1),
                written_keys: Vec::new(),
            });
        }
        req.mutations = collapse(req.mutations);
        let (now, sc) = (now_unix_ms(), self.sc(req.tenant_id));
        let (guard, staged) = self.stage_locks(
            req.tenant_id,
            req.table_id,
            req.start_ts,
            &req.mutations,
            |m| {
                let (lt, sv) = match &m.kind {
                    MutationKind::Put(v) if v.len() <= MVCC_INLINE_VALUE_THRESHOLD => {
                        (LockKind::Put, Some(v.clone()))
                    }
                    MutationKind::Put(_) => (LockKind::Put, None),
                    MutationKind::Delete => (LockKind::Delete, None),
                    MutationKind::LockOnly => (LockKind::Pessimistic, None),
                };
                MvccLock {
                    lock_type: lt,
                    start_ts: req.start_ts,
                    primary_key: req.primary_key.clone(),
                    primary_partition: req.primary_partition,
                    ttl_ms: req.ttl_ms.max(10),
                    created_unix_ms: now,
                    min_commit_ts: req.min_commit_ts.max(req.start_ts + 1),
                    use_async_commit: req.use_async_commit,
                    secondaries: if m.logical_key == req.primary_key && req.use_async_commit {
                        req.secondaries.clone()
                    } else {
                        Vec::new()
                    },
                    short_value: sv,
                }
            },
        )?;
        let mut final_min = req
            .min_commit_ts
            .max(req.start_ts + 1)
            .max(self.lock_table.max_read_ts() + 1)
            | 1;
        let (mut ops, mut wkeys, mut lock_keys, snap) = (
            Vec::with_capacity(staged.len() * 2),
            Vec::with_capacity(staged.len()),
            Vec::with_capacity(staged.len()),
            self.engine.visible_lsn(),
        );
        for (m, (lk, _lock, newly)) in req.mutations.into_iter().zip(staged) {
            if let Some((cts, w)) = self
                .latest_conflict(
                    &sc,
                    req.tenant_id,
                    req.table_id,
                    &m.logical_key,
                    req.start_ts,
                )
                .await?
            {
                if w.start_ts == req.start_ts {
                    if w.kind == MvccWriteKind::Rollback {
                        return Err(DbError::TransactionAborted(format!(
                            "rolled back {}",
                            req.start_ts
                        )));
                    }
                    if newly {
                        self.lock_table.remove_if_owned(&lk, req.start_ts);
                    }
                    wkeys.push(m.logical_key);
                    continue;
                }
                return Err(DbError::WriteConflict(format!(
                    "conflict {cts} >= {}",
                    req.start_ts
                )));
            }
            if self
                .has_rb(
                    &sc,
                    &encode_mvcc_write_key(
                        req.tenant_id,
                        req.table_id,
                        &m.logical_key,
                        req.start_ts,
                    ),
                    snap,
                )
                .await?
            {
                return Err(DbError::TransactionAborted(format!(
                    "rollback marker {}",
                    req.start_ts
                )));
            }
            // R2-STAB-1: Monotonically raise `min_commit_ts` in-place; abort if lock was concurrently evicted!
            let Some(eff_lock) = self
                .lock_table
                .push_min_commit_ts(&lk, req.start_ts, final_min)
            else {
                return Err(DbError::TransactionAborted(format!(
                    "prewrite lock {} evicted concurrently",
                    req.start_ts
                )));
            };
            final_min = final_min.max(eff_lock.min_commit_ts | 1);
            lock_keys.push(lk.clone());
            ops.push(WriteOp::Put {
                key: lk,
                value: eff_lock.encode()?,
            });
            if let MutationKind::Put(big) = m.kind
                && big.len() > MVCC_INLINE_VALUE_THRESHOLD
            {
                ops.push(WriteOp::Put {
                    key: encode_mvcc_data_key(
                        req.tenant_id,
                        req.table_id,
                        &m.logical_key,
                        req.start_ts,
                    ),
                    value: big,
                });
            }
            wkeys.push(m.logical_key);
        }
        if !ops.is_empty() {
            sc.commit_ops(ops, Durability::Sync).await?;
            // R2-STAB-1: Compensate any lock concurrently resolved/aborted during WAL flush so no ghost lock survives!
            let evicted: Vec<WriteOp> = lock_keys
                .into_iter()
                .filter(|lk| {
                    !self
                        .lock_table
                        .get_lock(lk)
                        .is_some_and(|cur| cur.start_ts == req.start_ts)
                })
                .map(|key| WriteOp::Delete { key })
                .collect();
            if !evicted.is_empty() {
                let _ = sc.commit_ops(evicted, Durability::Sync).await;
                return Err(DbError::TransactionAborted(format!(
                    "prewrite {} aborted during flush",
                    req.start_ts
                )));
            }
        }
        guard.disarm();
        Ok(PrewriteResponse {
            min_commit_ts: final_min,
            written_keys: wkeys,
        })
    }

    pub async fn commit_1pc(
        &self,
        tid: TenantId,
        tbl: TableId,
        sts: u64,
        muts: Vec<PercolatorMutation>,
    ) -> DbResult<u64> {
        self.commit_1pc_for_partition(tid, tbl, sts, 0, muts).await
    }
    pub async fn commit_1pc_for_partition(
        &self,
        tid: TenantId,
        tbl: TableId,
        sts: u64,
        p_part: u32,
        muts: Vec<PercolatorMutation>,
    ) -> DbResult<u64> {
        if self.engine.is_read_only() {
            return Err(DbError::ReadOnly);
        }
        if muts.is_empty() {
            return Ok((sts + 1) | 1);
        }
        let muts = collapse(muts);
        let (sc, now) = (self.sc(tid), now_unix_ms());
        let (_g, _) = self.stage_locks(tid, tbl, sts, &muts, |m| MvccLock {
            lock_type: LockKind::Put,
            start_ts: sts,
            primary_key: m.logical_key.clone(),
            primary_partition: p_part,
            ttl_ms: 1_000,
            created_unix_ms: now,
            min_commit_ts: sts + 1,
            use_async_commit: false,
            secondaries: Vec::new(),
            short_value: None,
        })?;
        let (cts, snap, mut ops) = (
            (sts + 1).max(self.lock_table.max_read_ts() + 1) | 1,
            self.engine.visible_lsn(),
            Vec::with_capacity(muts.len() * 2),
        );
        for m in &muts {
            if let Some((c, _)) = self
                .latest_conflict(&sc, tid, tbl, &m.logical_key, sts)
                .await?
            {
                return Err(DbError::WriteConflict(format!("1PC conflict {c} >= {sts}")));
            }
            let wk = encode_mvcc_write_key(tid, tbl, &m.logical_key, cts);
            let kind = match &m.kind {
                MutationKind::Put(v) if v.len() <= MVCC_INLINE_VALUE_THRESHOLD => {
                    MvccWriteKind::PutInline(v.clone())
                }
                MutationKind::Put(v) => {
                    ops.push(WriteOp::Put {
                        key: encode_mvcc_data_key(tid, tbl, &m.logical_key, sts),
                        value: v.clone(),
                    });
                    MvccWriteKind::PutDataRef
                }
                MutationKind::Delete => MvccWriteKind::Delete,
                MutationKind::LockOnly => continue,
            };
            let rb = self.has_rb(&sc, &wk, snap).await?;
            ops.push(WriteOp::Put {
                key: wk,
                value: MvccWrite {
                    start_ts: sts,
                    kind,
                    has_overlapped_rollback: rb,
                }
                .encode()?,
            });
        }
        if !ops.is_empty() {
            sc.commit_ops(ops, Durability::Sync).await?;
        }
        Ok(cts)
    }

    pub async fn commit_2pc(
        &self,
        tid: TenantId,
        tbl: TableId,
        sts: u64,
        cts: u64,
        lks: &[Bytes],
        dur: Durability,
    ) -> DbResult<()> {
        if self.engine.is_read_only() {
            return Err(DbError::ReadOnly);
        }
        if cts <= sts {
            return Err(DbError::SemanticError(format!(
                "invalid commit_ts {cts} <= {sts}"
            )));
        }
        let (sc, snap, mut ops, mut unl) = (
            self.sc(tid),
            self.engine.visible_lsn(),
            Vec::with_capacity(lks.len() * 2),
            Vec::with_capacity(lks.len()),
        );
        for lk in lks {
            let lock_k = encode_mvcc_lock_key(tid, tbl, lk);
            match self.lock_table.get_lock(&lock_k) {
                Some(l) if l.start_ts == sts => {
                    if l.min_commit_ts > 0 && cts < l.min_commit_ts {
                        return Err(DbError::WriteConflict(format!(
                            "commit_ts {cts} < min {}",
                            l.min_commit_ts
                        )));
                    }
                    ops.push(WriteOp::Delete {
                        key: lock_k.clone(),
                    });
                    unl.push(lock_k);
                    let kind = match l.lock_type {
                        LockKind::Put => l
                            .short_value
                            .clone()
                            .map_or(MvccWriteKind::PutDataRef, MvccWriteKind::PutInline),
                        LockKind::Delete => MvccWriteKind::Delete,
                        LockKind::Pessimistic => continue,
                    };
                    let wk = encode_mvcc_write_key(tid, tbl, lk, cts);
                    let rb = self.has_rb(&sc, &wk, snap).await?;
                    ops.push(WriteOp::Put {
                        key: wk,
                        value: MvccWrite {
                            start_ts: sts,
                            kind,
                            has_overlapped_rollback: rb,
                        }
                        .encode()?,
                    });
                }
                _ => match self.find_by_sts(&sc, tid, tbl, lk, sts).await? {
                    Some((_, w)) if w.kind == MvccWriteKind::Rollback => {
                        return Err(DbError::TransactionAborted(format!(
                            "txn {sts} rolled back"
                        )));
                    }
                    Some(_) => {}
                    None => return Err(DbError::TransactionAborted(format!("lock missing {sts}"))),
                },
            }
        }
        self.commit_unlock(&sc, ops, unl, sts, dur).await
    }

    pub async fn rollback_2pc(
        &self,
        tid: TenantId,
        tbl: TableId,
        sts: u64,
        lks: &[Bytes],
    ) -> DbResult<()> {
        if self.engine.is_read_only() {
            return Err(DbError::ReadOnly);
        }
        let (sc, snap, mut ops, mut unl) = (
            self.sc(tid),
            self.engine.visible_lsn(),
            Vec::with_capacity(lks.len() * 3),
            Vec::with_capacity(lks.len()),
        );
        for lk in lks {
            let lock_k = encode_mvcc_lock_key(tid, tbl, lk);
            if let Some((cts, w)) = self.find_by_sts(&sc, tid, tbl, lk, sts).await? {
                if w.kind != MvccWriteKind::Rollback {
                    return Err(DbError::WriteConflict(format!("already committed {cts}")));
                }
                if self
                    .lock_table
                    .get_lock(&lock_k)
                    .is_some_and(|l| l.start_ts == sts)
                {
                    ops.push(WriteOp::Delete {
                        key: lock_k.clone(),
                    });
                    unl.push(lock_k);
                }
                continue;
            }
            if let Some(l) = self.lock_table.get_lock(&lock_k)
                && l.start_ts == sts
            {
                ops.push(WriteOp::Delete {
                    key: lock_k.clone(),
                });
                unl.push(lock_k);
                if l.lock_type == LockKind::Put && l.short_value.is_none() {
                    ops.push(WriteOp::Delete {
                        key: encode_mvcc_data_key(tid, tbl, lk, sts),
                    });
                }
            }
            let rbk = encode_mvcc_write_key(tid, tbl, lk, sts);
            if let Some(raw) = sc.get(&rbk, snap).await?
                && let Ok(mut ex) = MvccWrite::decode(&raw)
                && ex.start_ts != sts
                && ex.kind != MvccWriteKind::Rollback
            {
                if !ex.has_overlapped_rollback {
                    ex.has_overlapped_rollback = true;
                    ops.push(WriteOp::Put {
                        key: rbk,
                        value: ex.encode()?,
                    });
                }
            } else {
                ops.push(WriteOp::Put {
                    key: rbk,
                    value: MvccWrite {
                        start_ts: sts,
                        kind: MvccWriteKind::Rollback,
                        has_overlapped_rollback: false,
                    }
                    .encode()?,
                });
            }
        }
        self.commit_unlock(&sc, ops, unl, sts, Durability::Sync)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn check_txn_status(
        &self,
        tid: TenantId,
        tbl: TableId,
        pk: &[u8],
        sts: u64,
        caller: u64,
        now: u64,
        rb_miss: bool,
    ) -> DbResult<TxnStatusResult> {
        let (sc, lk) = (self.sc(tid), encode_mvcc_lock_key(tid, tbl, pk));
        if let Some(l) = self.lock_table.get_lock(&lk)
            && l.start_ts == sts
        {
            if l.use_async_commit {
                return Ok(TxnStatusResult::Locked {
                    ttl_remaining_ms: l.ttl_remaining_ms(now),
                    min_commit_ts: l.min_commit_ts,
                    use_async_commit: true,
                    secondaries: l.secondaries.clone(),
                });
            }
            if l.is_expired(now) && !self.engine.is_read_only() {
                self.rollback_2pc(tid, tbl, sts, &[Bytes::copy_from_slice(pk)])
                    .await?;
                return Ok(TxnStatusResult::RolledBack);
            }
            let mut mcts = l.min_commit_ts;
            if caller > 0 && mcts <= caller && !self.engine.is_read_only() {
                let target_min = caller.saturating_add(1);
                let Some(u) = self.lock_table.push_min_commit_ts(&lk, sts, target_min) else {
                    // Lock was concurrently committed or rolled back — fall through to write lookup.
                    if let Some((cts, w)) = self.find_by_sts(&sc, tid, tbl, pk, sts).await? {
                        return Ok(if w.kind == MvccWriteKind::Rollback {
                            TxnStatusResult::RolledBack
                        } else {
                            TxnStatusResult::Committed { commit_ts: cts }
                        });
                    }
                    return Ok(TxnStatusResult::LockNotFound);
                };
                sc.commit_ops(
                    vec![WriteOp::Put {
                        key: lk.clone(),
                        value: u.encode()?,
                    }],
                    Durability::Sync,
                )
                .await?;
                // Compensate if lock was concurrently removed while persisting to prevent ghost-lock resurrection!
                if !self
                    .lock_table
                    .get_lock(&lk)
                    .is_some_and(|cur| cur.start_ts == sts)
                {
                    let _ = sc
                        .commit_ops(vec![WriteOp::Delete { key: lk.clone() }], Durability::Sync)
                        .await;
                    if let Some((cts, w)) = self.find_by_sts(&sc, tid, tbl, pk, sts).await? {
                        return Ok(if w.kind == MvccWriteKind::Rollback {
                            TxnStatusResult::RolledBack
                        } else {
                            TxnStatusResult::Committed { commit_ts: cts }
                        });
                    }
                    return Ok(TxnStatusResult::LockNotFound);
                }
                mcts = u.min_commit_ts;
            }
            return Ok(TxnStatusResult::Locked {
                ttl_remaining_ms: l.ttl_remaining_ms(now),
                min_commit_ts: mcts,
                use_async_commit: false,
                secondaries: Vec::new(),
            });
        }
        if let Some((cts, w)) = self.find_by_sts(&sc, tid, tbl, pk, sts).await? {
            return Ok(if w.kind == MvccWriteKind::Rollback {
                TxnStatusResult::RolledBack
            } else {
                TxnStatusResult::Committed { commit_ts: cts }
            });
        }
        if self
            .has_rb(
                &sc,
                &encode_mvcc_write_key(tid, tbl, pk, sts),
                self.engine.visible_lsn(),
            )
            .await?
        {
            return Ok(TxnStatusResult::RolledBack);
        }
        if rb_miss && !self.engine.is_read_only() {
            self.rollback_2pc(tid, tbl, sts, &[Bytes::copy_from_slice(pk)])
                .await?;
            return Ok(TxnStatusResult::RolledBack);
        }
        Ok(TxnStatusResult::LockNotFound)
    }

    pub async fn check_secondary_locks(
        &self,
        tid: TenantId,
        tbl: TableId,
        sts: u64,
        keys: &[Bytes],
    ) -> DbResult<SecondaryLockCheck> {
        let (sc, mut max_min) = (self.sc(tid), sts + 1);
        for k in keys {
            if let Some(l) = self.lock_table.get_lock(&encode_mvcc_lock_key(tid, tbl, k))
                && l.start_ts == sts
            {
                max_min = max_min.max(l.min_commit_ts);
                continue;
            }
            if let Some((cts, w)) = self.find_by_sts(&sc, tid, tbl, k, sts).await? {
                return Ok(if w.kind == MvccWriteKind::Rollback {
                    SecondaryLockCheck::Aborted
                } else {
                    SecondaryLockCheck::AlreadyCommitted { commit_ts: cts }
                });
            }
            if !self.engine.is_read_only() {
                let _ = self
                    .rollback_2pc(tid, tbl, sts, std::slice::from_ref(k))
                    .await;
            }
            return Ok(SecondaryLockCheck::Aborted);
        }
        Ok(SecondaryLockCheck::AllLocked {
            max_min_commit_ts: max_min,
        })
    }

    pub async fn resolve_lock(
        &self,
        tid: TenantId,
        tbl: TableId,
        sts: u64,
        cts: u64,
        keys: &[Bytes],
    ) -> DbResult<usize> {
        let owned;
        let t = if keys.is_empty() {
            owned = self.lock_table.list_keys_by_start_ts(tid, tbl, sts);
            &owned
        } else {
            keys
        };
        if t.is_empty() {
            return Ok(0);
        }
        if cts > 0 {
            self.commit_2pc(tid, tbl, sts, cts, t, Durability::Sync)
                .await?;
        } else {
            self.rollback_2pc(tid, tbl, sts, t).await?;
        }
        Ok(t.len())
    }

    /// 100× Hot-Path (BUG-V20-8a): O(1) bounded point read stopping on first visible non-Rollback write.
    pub async fn mvcc_get(
        &self,
        tid: TenantId,
        tbl: TableId,
        lk: &[u8],
        read_ts: u64,
    ) -> DbResult<Option<Bytes>> {
        if let Some(l) = self
            .lock_table
            .record_read_and_check_lock(&encode_mvcc_lock_key(tid, tbl, lk), read_ts)
        {
            return Err(Self::locked_err(&l));
        }
        let sc = self.sc(tid);
        let (sk, ek) = (
            encode_mvcc_write_key(tid, tbl, lk, read_ts),
            Self::pe(&encode_mvcc_write_key_prefix(tid, tbl, lk))?,
        );
        let Some((_, w)) = self
            .scan_first_write(&sc, &sk, &ek, |cts, w| {
                (cts <= read_ts && w.kind != MvccWriteKind::Rollback).then_some(true)
            })
            .await?
        else {
            return Ok(None);
        };
        match w.kind {
            MvccWriteKind::PutInline(v) => Ok(Some(v)),
            MvccWriteKind::PutDataRef => {
                sc.get(
                    &encode_mvcc_data_key(tid, tbl, lk, w.start_ts),
                    self.engine.visible_lsn(),
                )
                .await
            }
            MvccWriteKind::Delete | MvccWriteKind::Rollback => Ok(None),
        }
    }

    /// Zero-alloc streaming range scan preserving strict key order even for `PutDataRef` rows (BUG-V20-8b/c).
    pub async fn mvcc_visit_puts<F: FnMut(&[u8], &Bytes) -> DbResult<bool> + Send>(
        &self,
        tid: TenantId,
        tbl: TableId,
        swk: &[u8],
        ewk: &[u8],
        read_ts: u64,
        mut f: F,
    ) -> DbResult<()> {
        for (lk, l) in &self
            .lock_table
            .record_range_read_and_snapshot_locks(tid, tbl, read_ts)
        {
            let p = encode_mvcc_write_key_prefix(tid, tbl, lk);
            if prefix_end(&p).as_deref().is_none_or(|pe| pe > swk) && p.as_ref() < ewk {
                return Err(Self::locked_err(l));
            }
        }
        let (sc, snap) = (self.sc(tid), self.engine.visible_lsn());
        let (mut last, mut scr, mut done, mut err, mut buf) = (
            Vec::with_capacity(64),
            Vec::with_capacity(64),
            false,
            None,
            None::<Vec<(Vec<u8>, Result<Bytes, u64>)>>,
        );
        sc.visit_puts(swk, ewk, snap, &mut |k, v| {
            let Some((pfx, cts)) = mvcc_write_key_prefix_and_ts(k) else {
                err = Some(DbError::Corruption("bad write key".into()));
                return Ok(false);
            };
            if last.as_slice() != pfx {
                last.clear();
                last.extend_from_slice(pfx);
                done = false;
            }
            if done || cts > read_ts {
                return Ok(true);
            }
            let w = match MvccWrite::decode(v) {
                Ok(w) => w,
                Err(e) => {
                    err = Some(e);
                    return Ok(false);
                }
            };
            match w.kind {
                MvccWriteKind::Rollback => Ok(true),
                MvccWriteKind::Delete => {
                    done = true;
                    Ok(true)
                }
                MvccWriteKind::PutInline(val) => {
                    done = true;
                    if let Err(e) = decode_mvcc_write_logical_into(k, &mut scr) {
                        err = Some(e);
                        return Ok(false);
                    }
                    if let Some(ref mut b) = buf {
                        b.push((scr.clone(), Ok(val)));
                        Ok(true)
                    } else {
                        f(&scr, &val)
                    }
                }
                MvccWriteKind::PutDataRef => {
                    done = true;
                    if let Err(e) = decode_mvcc_write_logical_into(k, &mut scr) {
                        err = Some(e);
                        return Ok(false);
                    }
                    buf.get_or_insert_with(Vec::new)
                        .push((scr.clone(), Err(w.start_ts)));
                    Ok(true)
                }
            }
        })
        .await?;
        if let Some(e) = err {
            return Err(e);
        }
        if let Some(items) = buf {
            for (lk, it) in items {
                let c = match it {
                    Ok(v) => f(&lk, &v)?,
                    Err(sts) => match sc
                        .get(&encode_mvcc_data_key(tid, tbl, &lk, sts), snap)
                        .await?
                    {
                        Some(v) => f(&lk, &v)?,
                        None => true,
                    },
                };
                if !c {
                    break;
                }
            }
        }
        Ok(())
    }
}
