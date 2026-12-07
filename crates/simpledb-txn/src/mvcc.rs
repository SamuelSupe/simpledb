use std::cmp::Ordering;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use simpledb_common::{DbError, DbResult, IsolationLevel, Lsn, TenantId, TxId};
use simpledb_storage::{StorageEngine, TenantScopedStorage, WriteOp};

use crate::lock_manager::{LockManager, LockMode};
use crate::write_buf::TxnWriteBuffer;

#[derive(Debug)]
pub struct Transaction {
    pub tx_id: TxId,
    pub tenant_id: TenantId,
    pub read_ts: Lsn,
    pub isolation: IsolationLevel,
    pub read_only: bool,
    pub write_buffer: TxnWriteBuffer,
    pub named_savepoints: Vec<(String, usize)>,
    pub held_locks: HashMap<Bytes, LockMode>,
    pub created_at: Instant,
    pub last_active: Instant,
    pub terminated: bool,
    lock_wait_timeout: Duration,
}

pub(crate) fn merge_sorted_kv(base: Vec<(Bytes, Bytes)>, delta: Vec<(Bytes, Option<Bytes>)>, limit: Option<usize>) -> Vec<(Bytes, Bytes)> {
    let cap = limit.map_or(base.len() + delta.len(), |l| l.min(base.len() + delta.len()));
    let mut out = Vec::with_capacity(cap);
    let (mut bi, mut di) = (base.into_iter().peekable(), delta.into_iter().peekable());
    while limit.is_none_or(|l| out.len() < l) {
        match (bi.peek(), di.peek()) {
            (Some((bk, _)), Some((dk, _))) => match bk.cmp(dk) {
                Ordering::Less => out.push(bi.next().unwrap()),
                Ordering::Greater => { if let (k, Some(b)) = di.next().unwrap() { out.push((k, b)); } }
                Ordering::Equal => { bi.next(); if let (k, Some(b)) = di.next().unwrap() { out.push((k, b)); } }
            },
            (Some(_), None) => { out.push(bi.next().unwrap()); }
            (None, Some(_)) => { if let (k, Some(b)) = di.next().unwrap() { out.push((k, b)); } }
            (None, None) => break,
        }
    }
    out
}

impl Transaction {
    pub fn new(tx_id: TxId, tenant_id: TenantId, read_ts: Lsn, isolation: IsolationLevel, read_only: bool, lock_wait_timeout: Duration) -> Self {
        Self::new_with_spill(tx_id, tenant_id, read_ts, isolation, read_only, lock_wait_timeout, 16 << 20, None)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new_with_spill(tx_id: TxId, tenant_id: TenantId, read_ts: Lsn, isolation: IsolationLevel, read_only: bool, lock_wait_timeout: Duration, spill_threshold_bytes: usize, spill_dir: Option<PathBuf>) -> Self {
        let now = Instant::now();
        Self {
            tx_id, tenant_id, read_ts, isolation, read_only,
            write_buffer: TxnWriteBuffer::new(tx_id, spill_threshold_bytes, spill_dir),
            named_savepoints: Vec::new(), held_locks: HashMap::new(), created_at: now, last_active: now, terminated: false, lock_wait_timeout,
        }
    }

    pub fn touch(&mut self) { self.last_active = Instant::now(); }
    pub fn savepoint(&self) -> usize { self.write_buffer.savepoint() }
    pub fn rollback_to(&mut self, sp: usize) { self.write_buffer.rollback_to(sp); }

    /// Explicit SQL `SAVEPOINT <name>`: moves duplicate name to top of stack, preserving monotonic undo positions (INV-GA-11).
    pub fn set_named_savepoint(&mut self, name: String) {
        let (pos, lower) = (self.write_buffer.savepoint(), name.to_ascii_lowercase());
        self.named_savepoints.retain(|(n, _)| *n != lower);
        self.named_savepoints.push((lower, pos));
    }

    fn find_savepoint(&self, name: &str) -> DbResult<usize> {
        let lower = name.to_ascii_lowercase();
        self.named_savepoints.iter().rposition(|(n, _)| *n == lower).ok_or_else(|| DbError::SavepointNotFound(name.into()))
    }

    pub fn rollback_to_named_savepoint(&mut self, name: &str) -> DbResult<()> {
        let idx = self.find_savepoint(name)?;
        self.write_buffer.rollback_to(self.named_savepoints[idx].1);
        self.named_savepoints.truncate(idx + 1);
        Ok(())
    }

    pub fn release_named_savepoint(&mut self, name: &str) -> DbResult<()> {
        let idx = self.find_savepoint(name)?;
        self.named_savepoints.truncate(idx);
        Ok(())
    }

    pub fn effective_read_ts(&self, engine: &Arc<dyn StorageEngine>) -> Lsn {
        match self.isolation { IsolationLevel::ReadCommitted => engine.visible_lsn(), _ => self.read_ts }
    }

    /// Candidate discovery timestamp for locking reads (`SELECT ... FOR UPDATE/SHARE`) and DML (`UPDATE`/`DELETE`).
    /// - `ReadCommitted` & `RepeatableRead`: Current Read at latest `engine.visible_lsn()` (MySQL InnoDB semantics).
    /// - `StrictSnapshot`: Transaction snapshot `self.read_ts` (First-Committer-Wins Snapshot Isolation).
    pub fn dml_scan_ts(&self, engine: &Arc<dyn StorageEngine>) -> Lsn {
        match self.isolation {
            IsolationLevel::StrictSnapshot => self.read_ts,
            IsolationLevel::RepeatableRead | IsolationLevel::ReadCommitted => engine.visible_lsn(),
        }
    }

    pub async fn get_at(&self, scoped: &TenantScopedStorage, key: &[u8], ts: Lsn) -> DbResult<Option<Bytes>> {
        if let Some(buf) = self.write_buffer.get(key)? { return Ok(buf); }
        scoped.get(key, ts).await
    }

    pub async fn get_snapshot(&self, engine: &Arc<dyn StorageEngine>, scoped: &TenantScopedStorage, key: &[u8]) -> DbResult<Option<Bytes>> {
        self.get_at(scoped, key, self.effective_read_ts(engine)).await
    }

    pub async fn scan_at(&self, scoped: &TenantScopedStorage, start: &[u8], end: &[u8], ts: Lsn) -> DbResult<Vec<(Bytes, Bytes)>> {
        if start >= end { return Ok(Vec::new()); }
        let base = scoped.scan(start, end, ts).await?;
        if self.write_buffer.is_empty() { return Ok(base); }
        let delta = self.write_buffer.range_resolved(start, end)?;
        Ok(if delta.is_empty() { base } else { merge_sorted_kv(base, delta, None) })
    }

    pub async fn scan_at_limit(&self, scoped: &TenantScopedStorage, start: &[u8], end: &[u8], ts: Lsn, limit: usize) -> DbResult<Vec<(Bytes, Bytes)>> {
        if start >= end || limit == 0 { return Ok(Vec::new()); }
        if self.write_buffer.is_empty() { return scoped.scan_limit(start, end, ts, limit).await; }
        let delta = self.write_buffer.range_resolved(start, end)?;
        if delta.is_empty() { return scoped.scan_limit(start, end, ts, limit).await; }
        let base = scoped.scan(start, end, ts).await?;
        Ok(merge_sorted_kv(base, delta, Some(limit)))
    }

    pub async fn scan_snapshot(&self, engine: &Arc<dyn StorageEngine>, scoped: &TenantScopedStorage, start: &[u8], end: &[u8]) -> DbResult<Vec<(Bytes, Bytes)>> {
        self.scan_at(scoped, start, end, self.effective_read_ts(engine)).await
    }

    pub async fn acquire_lock(&mut self, lock_mgr: &LockManager, key: Bytes, mode: LockMode) -> DbResult<()> {
        if let Some(&held) = self.held_locks.get(&key) && (held == LockMode::Exclusive || held == mode) { return Ok(()); }
        lock_mgr.lock(self.tx_id, key.clone(), mode, self.lock_wait_timeout).await?;
        self.held_locks.insert(key, mode);
        Ok(())
    }

    async fn check_strict_conflict(&self, engine: &Arc<dyn StorageEngine>, scoped: &TenantScopedStorage, key: &[u8]) -> DbResult<()> {
        if self.isolation == IsolationLevel::StrictSnapshot && !self.write_buffer.contains_key(key)
            && let Some(commit_ts) = scoped.get_latest_commit_ts(key, engine.visible_lsn()).await? && commit_ts > self.read_ts
        {
            return Err(DbError::WriteConflict(format!("concurrent write committed at lsn {commit_ts} > snapshot {}", self.read_ts)));
        }
        Ok(())
    }

    pub async fn lock_and_get_latest(&mut self, engine: &Arc<dyn StorageEngine>, scoped: &TenantScopedStorage, lock_mgr: &LockManager, key: Bytes, mode: LockMode) -> DbResult<Option<Bytes>> {
        self.acquire_lock(lock_mgr, key.clone(), mode).await?;
        if let Some(buf) = self.write_buffer.get(&key)? { return Ok(buf); }
        self.check_strict_conflict(engine, scoped, &key).await?;
        scoped.get(&key, engine.visible_lsn()).await
    }

    /// Acquires `mode` lock and reads the latest committed row, returning `(value, newly_locked)`.
    /// When `newly_locked` is `true`, callers may release the lock via `unlock_provisional` if post-lock predicate re-verification fails.
    pub async fn lock_and_get_latest_provisional(
        &mut self,
        engine: &Arc<dyn StorageEngine>,
        scoped: &TenantScopedStorage,
        lock_mgr: &LockManager,
        key: Bytes,
        mode: LockMode,
    ) -> DbResult<(Option<Bytes>, bool)> {
        let newly_locked = !self.held_locks.contains_key(&key) && !self.write_buffer.contains_key(&key);
        let val = self.lock_and_get_latest(engine, scoped, lock_mgr, key, mode).await?;
        Ok((val, newly_locked))
    }

    pub fn unlock_provisional(&mut self, lock_mgr: &LockManager, key: &Bytes) {
        if !self.write_buffer.contains_key(key) && self.held_locks.remove(key).is_some() {
            lock_mgr.release_all(self.tx_id, std::slice::from_ref(key));
        }
    }

    async fn stage_write(&mut self, engine: &Arc<dyn StorageEngine>, scoped: &TenantScopedStorage, lock_mgr: &LockManager, key: Bytes, val: Option<Bytes>) -> DbResult<()> {
        if self.read_only { return Err(DbError::ReadOnly); }
        self.acquire_lock(lock_mgr, key.clone(), LockMode::Exclusive).await?;
        self.check_strict_conflict(engine, scoped, &key).await?;
        self.write_buffer.insert(key, val)
    }

    pub async fn put(&mut self, engine: &Arc<dyn StorageEngine>, scoped: &TenantScopedStorage, lock_mgr: &LockManager, key: Bytes, value: Bytes) -> DbResult<()> {
        self.stage_write(engine, scoped, lock_mgr, key, Some(value)).await
    }
    pub async fn delete(&mut self, engine: &Arc<dyn StorageEngine>, scoped: &TenantScopedStorage, lock_mgr: &LockManager, key: Bytes) -> DbResult<()> {
        self.stage_write(engine, scoped, lock_mgr, key, None).await
    }
    pub fn into_write_ops(&self) -> DbResult<Vec<WriteOp>> { self.write_buffer.into_write_ops() }
}
