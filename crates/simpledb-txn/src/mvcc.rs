use std::cmp::Ordering; use std::collections::HashMap; use std::path::PathBuf; use std::sync::Arc; use std::time::{Duration, Instant};
use bytes::Bytes; use simpledb_common::{DbError, DbResult, IsolationLevel, Lsn, TenantId, TxId};
use simpledb_storage::{StorageEngine, TenantScopedStorage, WriteOp}; use crate::lock_manager::{LockManager, LockMode};
use crate::write_buf::TxnWriteBuffer;
#[derive(Debug)] pub struct Transaction {
    pub tx_id: TxId, pub tenant_id: TenantId, pub read_ts: Lsn, pub isolation: IsolationLevel, pub read_only: bool,
    pub write_buffer: TxnWriteBuffer, pub named_savepoints: Vec<(String, usize)>, pub held_locks: HashMap<Bytes, LockMode>,
    pub created_at: Instant, pub last_active: Instant, pub terminated: bool, lock_wait_timeout: Duration, }
pub(crate) fn merge_ordered_kv(base: Vec<(Bytes, Bytes)>, delta: Vec<(Bytes, Option<Bytes>)>, limit: Option<usize>, rev: bool) -> Vec<(Bytes, Bytes)> {
    let mut out = Vec::with_capacity(limit.map_or(base.len() + delta.len(), |l| l.min(base.len() + delta.len())));
    let (mut bi, mut di) = (base.into_iter().peekable(), delta.into_iter().peekable()); while limit.is_none_or(|l| out.len() < l) {
        match (bi.peek(), di.peek()) { (Some((bk, _)), Some((dk, _))) => match if rev { dk.cmp(bk) } else { bk.cmp(dk) } {
            Ordering::Less => out.push(bi.next().unwrap()),
            Ordering::Greater => if let (k, Some(b)) = di.next().unwrap() { out.push((k, b)); },
            Ordering::Equal => { bi.next(); if let (k, Some(b)) = di.next().unwrap() { out.push((k, b)); } } },
            (Some(_), None) => out.push(bi.next().unwrap()),
            (None, Some(_)) => if let (k, Some(b)) = di.next().unwrap() { out.push((k, b)); }, (None, None) => break, } } out }
impl Transaction {
    pub fn new(tx_id: TxId, tenant_id: TenantId, read_ts: Lsn, isolation: IsolationLevel, read_only: bool, lock_wait_timeout: Duration) -> Self {
        Self::new_with_spill(tx_id, tenant_id, read_ts, isolation, read_only, lock_wait_timeout, 16 << 20, None) }
    #[allow(clippy::too_many_arguments)]
    pub fn new_with_spill(tx_id: TxId, tenant_id: TenantId, read_ts: Lsn, isolation: IsolationLevel, read_only: bool, lock_wait_timeout: Duration, spill_bytes: usize, spill_dir: Option<PathBuf>) -> Self {
        let now = Instant::now();
        Self { tx_id, tenant_id, read_ts, isolation, read_only, write_buffer: TxnWriteBuffer::new(tx_id, spill_bytes, spill_dir), named_savepoints: Vec::new(), held_locks: HashMap::new(), created_at: now, last_active: now, terminated: false, lock_wait_timeout }
        } pub fn touch(&mut self) { self.last_active = Instant::now(); } pub fn savepoint(&self) -> usize { self.write_buffer.savepoint() }
    pub fn rollback_to(&mut self, sp: usize) { self.write_buffer.rollback_to(sp); } pub fn set_named_savepoint(&mut self, name: String) {
        let (pos, l) = (self.write_buffer.savepoint(), name.to_ascii_lowercase());
        self.named_savepoints.retain(|(n, _)| *n != l); self.named_savepoints.push((l, pos)); }
    fn find_sp(&self, name: &str) -> DbResult<usize> { let l = name.to_ascii_lowercase(); self.named_savepoints.iter().rposition(|(n, _)| *n == l).ok_or_else(|| DbError::SavepointNotFound(name.into())) }
    pub fn rollback_to_named_savepoint(&mut self, name: &str) -> DbResult<()> { let i = self.find_sp(name)?; self.write_buffer.rollback_to(self.named_savepoints[i].1); self.named_savepoints.truncate(i + 1); Ok(()) }
    pub fn release_named_savepoint(&mut self, name: &str) -> DbResult<()> { let i = self.find_sp(name)?; self.named_savepoints.truncate(i); Ok(()) }
    pub fn effective_read_ts(&self, eng: &Arc<dyn StorageEngine>) -> Lsn { if self.isolation == IsolationLevel::ReadCommitted { eng.visible_lsn() } else { self.read_ts } }
    pub fn dml_scan_ts(&self, eng: &Arc<dyn StorageEngine>) -> Lsn { if self.isolation == IsolationLevel::StrictSnapshot { self.read_ts } else { eng.visible_lsn() } }
    pub async fn get_at(&self, sc: &TenantScopedStorage, k: &[u8], ts: Lsn) -> DbResult<Option<Bytes>> {
        if let Some(b) = self.write_buffer.get(k)? { return Ok(b); } sc.get(k, ts).await }
    pub async fn get_snapshot(&self, eng: &Arc<dyn StorageEngine>, sc: &TenantScopedStorage, k: &[u8]) -> DbResult<Option<Bytes>> { self.get_at(sc, k, self.effective_read_ts(eng)).await }
    pub async fn scan_at(&self, sc: &TenantScopedStorage, s: &[u8], e: &[u8], ts: Lsn) -> DbResult<Vec<(Bytes, Bytes)>> { self.scan_at_ordered(sc, s, e, ts, None, false).await }
    pub async fn scan_at_limit(&self, sc: &TenantScopedStorage, s: &[u8], e: &[u8], ts: Lsn, lim: usize) -> DbResult<Vec<(Bytes, Bytes)>> { self.scan_at_ordered(sc, s, e, ts, Some(lim), false).await }
    pub async fn scan_at_ordered(&self, sc: &TenantScopedStorage, s: &[u8], e: &[u8], ts: Lsn, lim: Option<usize>, rev: bool) -> DbResult<Vec<(Bytes, Bytes)>> {
        if s >= e || lim == Some(0) { return Ok(Vec::new()); }
        if self.write_buffer.is_empty() { return sc.scan_ordered(s, e, ts, lim, rev).await; }
        let delta = if rev { self.write_buffer.range_resolved_rev(s, e)? } else { self.write_buffer.range_resolved(s, e)? };
        if delta.is_empty() { return sc.scan_ordered(s, e, ts, lim, rev).await; }
        let dels = delta.iter().filter(|(_, v)| v.is_none()).count();
        let base = sc.scan_ordered(s, e, ts, lim.map(|l| l.saturating_add(dels)), rev).await?; Ok(merge_ordered_kv(base, delta, lim, rev)) }
    pub async fn scan_snapshot(&self, eng: &Arc<dyn StorageEngine>, sc: &TenantScopedStorage, s: &[u8], e: &[u8]) -> DbResult<Vec<(Bytes, Bytes)>> { self.scan_at(sc, s, e, self.effective_read_ts(eng)).await }
    pub async fn acquire_lock(&mut self, lm: &LockManager, k: Bytes, mode: LockMode) -> DbResult<()> {
        if let Some(&h) = self.held_locks.get(&k) && (h == LockMode::Exclusive || h == mode) { return Ok(()); }
        lm.lock(self.tx_id, k.clone(), mode, self.lock_wait_timeout).await?; self.held_locks.insert(k, mode); Ok(()) }
    async fn check_conflict(&self, eng: &Arc<dyn StorageEngine>, sc: &TenantScopedStorage, k: &[u8]) -> DbResult<()> {
        if self.isolation == IsolationLevel::StrictSnapshot && !self.write_buffer.contains_key(k)
        && let Some(cts) = sc.get_latest_commit_ts(k, eng.visible_lsn()).await? && cts > self.read_ts {
            return Err(DbError::WriteConflict(format!("concurrent write committed at lsn {cts} > snapshot {}", self.read_ts))); } Ok(()) }
    pub async fn lock_and_get_latest(&mut self, eng: &Arc<dyn StorageEngine>, sc: &TenantScopedStorage, lm: &LockManager, k: Bytes, mode: LockMode) -> DbResult<Option<Bytes>> {
        self.acquire_lock(lm, k.clone(), mode).await?; if let Some(b) = self.write_buffer.get(&k)? { return Ok(b); }
        self.check_conflict(eng, sc, &k).await?; sc.get(&k, eng.visible_lsn()).await }
    pub async fn lock_and_get_latest_provisional(&mut self, eng: &Arc<dyn StorageEngine>, sc: &TenantScopedStorage, lm: &LockManager, k: Bytes, mode: LockMode) -> DbResult<(Option<Bytes>, bool)> {
        let newly = !self.held_locks.contains_key(&k) && !self.write_buffer.contains_key(&k);
        Ok((self.lock_and_get_latest(eng, sc, lm, k, mode).await?, newly)) }
    pub fn unlock_provisional(&mut self, lm: &LockManager, k: &Bytes) {
        if !self.write_buffer.contains_key(k) && self.held_locks.remove(k).is_some() { lm.release_all(self.tx_id, std::slice::from_ref(k)); }
        }
    async fn stage(&mut self, eng: &Arc<dyn StorageEngine>, sc: &TenantScopedStorage, lm: &LockManager, k: Bytes, v: Option<Bytes>) -> DbResult<()> {
        if self.read_only { return Err(DbError::ReadOnly); }
        self.acquire_lock(lm, k.clone(), LockMode::Exclusive).await?; self.check_conflict(eng, sc, &k).await?; self.write_buffer.insert(k, v)
        }
    pub async fn put(&mut self, eng: &Arc<dyn StorageEngine>, sc: &TenantScopedStorage, lm: &LockManager, k: Bytes, v: Bytes) -> DbResult<()> { self.stage(eng, sc, lm, k, Some(v)).await }
    pub async fn delete(&mut self, eng: &Arc<dyn StorageEngine>, sc: &TenantScopedStorage, lm: &LockManager, k: Bytes) -> DbResult<()> { self.stage(eng, sc, lm, k, None).await }
    pub fn into_write_ops(&self) -> DbResult<Vec<WriteOp>> { self.write_buffer.into_write_ops() } }
