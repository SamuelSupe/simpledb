use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use dashmap::DashMap;
use parking_lot::Mutex as SyncMutex;
use serde::Serialize;
use simpledb_common::codec::encode_idem_key;
use simpledb_common::config::TxnConfig;
use simpledb_common::{DbError, DbResult, Durability, IsolationLevel, Lsn, TenantContext, TenantId, TxId, TxToken};
use simpledb_storage::{StorageEngine, TenantScopedStorage, WriteOp};
use tokio::sync::{Mutex, OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock};
use uuid::Uuid;

use crate::lock_manager::LockManager;
use crate::mvcc::Transaction;

const SNAP_SHARDS: usize = 16;

#[derive(Debug, Clone, Serialize)]
pub struct ActiveTxnInfo {
    pub tx_id: TxId, pub tenant_id: TenantId, pub read_ts: Lsn, pub isolation: IsolationLevel,
    pub read_only: bool, pub held_locks: usize, pub staged_writes: usize, pub age_ms: u64, pub idle_ms: u64,
}

pub struct TxnManager {
    cell_id: String,
    cfg: TxnConfig,
    engine: Arc<dyn StorageEngine>,
    lock_mgr: Arc<LockManager>,
    active_txns: DashMap<TxId, Arc<Mutex<Transaction>>>,
    tenant_tx_counts: DashMap<TenantId, AtomicU32>,
    tenant_write_gates: DashMap<TenantId, Arc<RwLock<()>>>,
    active_snapshots: [SyncMutex<BTreeMap<Lsn, usize>>; SNAP_SHARDS],
    ephemeral_prefix: u64,
    ephemeral_seq: AtomicU64,
}

impl TxnManager {
    pub fn new(cell_id: impl Into<String>, cfg: TxnConfig, engine: Arc<dyn StorageEngine>) -> Arc<Self> {
        let mgr = Arc::new(Self {
            cell_id: cell_id.into(), cfg: cfg.clone(), engine: engine.clone(), lock_mgr: Arc::new(LockManager::new()),
            active_txns: DashMap::new(), tenant_tx_counts: DashMap::new(), tenant_write_gates: DashMap::new(),
            active_snapshots: std::array::from_fn(|_| SyncMutex::new(BTreeMap::new())),
            ephemeral_prefix: Uuid::new_v4().as_u64_pair().0, ephemeral_seq: AtomicU64::new(1),
        });
        let weak = Arc::downgrade(&mgr);
        engine.set_snapshot_watermark(Arc::new(move || weak.upgrade().map_or(u64::MAX, |m| m.min_active_snapshot_lsn())));
        let (bg, ttl) = (Arc::downgrade(&mgr), Duration::from_secs(cfg.interactive_tx_idle_ttl_secs.max(5)));
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(5));
            loop { ticker.tick().await; let Some(m) = bg.upgrade() else { break; }; m.reap_expired(ttl).await; }
        });
        mgr
    }

    pub fn engine(&self) -> &Arc<dyn StorageEngine> { &self.engine }
    pub fn lock_manager(&self) -> &Arc<LockManager> { &self.lock_mgr }
    pub fn scoped_storage(&self, tid: TenantId) -> TenantScopedStorage { TenantScopedStorage::new(self.engine.clone(), tid) }
    pub fn active_txn_count(&self) -> usize { self.active_txns.len() }
    pub fn active_tenant_txn_count(&self, tid: TenantId) -> u32 { self.tenant_tx_counts.get(&tid).map_or(0, |c| c.load(Ordering::Acquire)) }

    fn write_gate(&self, tid: TenantId) -> Arc<RwLock<()>> { self.tenant_write_gates.entry(tid).or_insert_with(|| Arc::new(RwLock::new(()))).clone() }
    pub async fn acquire_tenant_write_gate(&self, tid: TenantId) -> OwnedRwLockReadGuard<()> { self.write_gate(tid).read_owned().await }
    pub async fn freeze_tenant_writes(&self, tid: TenantId) -> OwnedRwLockWriteGuard<()> { self.write_gate(tid).write_owned().await }

    pub async fn list_active_txns(&self) -> Vec<ActiveTxnInfo> {
        let (now, entries) = (Instant::now(), self.active_txns.iter().map(|e| e.value().clone()).collect::<Vec<_>>());
        let mut out = Vec::with_capacity(entries.len());
        for arc in entries {
            let tx = arc.lock().await;
            out.push(ActiveTxnInfo {
                tx_id: tx.tx_id, tenant_id: tx.tenant_id, read_ts: tx.read_ts, isolation: tx.isolation, read_only: tx.read_only,
                held_locks: tx.held_locks.len(), staged_writes: tx.write_buffer.len(),
                age_ms: now.duration_since(tx.created_at).as_millis() as u64, idle_ms: now.duration_since(tx.last_active).as_millis() as u64,
            });
        }
        out.sort_by_key(|t| std::cmp::Reverse(t.age_ms));
        out
    }

    pub fn min_active_snapshot_lsn(&self) -> Lsn {
        self.active_snapshots.iter().filter_map(|s| s.lock().keys().next().copied()).min().unwrap_or_else(|| self.engine.visible_lsn())
    }
    fn reg_snap(&self, read_ts: Lsn) { *self.active_snapshots[(read_ts as usize) & (SNAP_SHARDS - 1)].lock().entry(read_ts).or_insert(0) += 1; }
    fn unreg_snap(&self, read_ts: Lsn) {
        let mut g = self.active_snapshots[(read_ts as usize) & (SNAP_SHARDS - 1)].lock();
        if let Some(cnt) = g.get_mut(&read_ts) { if *cnt <= 1 { g.remove(&read_ts); } else { *cnt -= 1; } }
    }

    fn init_tx(&self, tenant: &TenantContext, tx_id: TxId, isolation: IsolationLevel, read_only: bool) -> DbResult<Transaction> {
        if !read_only && (self.engine.is_read_only() || tenant.is_read_only()) { return Err(DbError::ReadOnly); }
        let prev = if let Some(c) = self.tenant_tx_counts.get(&tenant.tenant_id) { c.fetch_add(1, Ordering::AcqRel) }
            else { self.tenant_tx_counts.entry(tenant.tenant_id).or_insert_with(|| AtomicU32::new(0)).fetch_add(1, Ordering::AcqRel) };
        if prev >= tenant.quota.max_active_txns {
            if let Some(c) = self.tenant_tx_counts.get(&tenant.tenant_id) { c.fetch_sub(1, Ordering::AcqRel); }
            return Err(DbError::RateLimited(format!("tenant '{}' active transaction limit ({}) exceeded", tenant.tenant_slug, tenant.quota.max_active_txns)));
        }
        let read_ts = self.engine.visible_lsn();
        self.reg_snap(read_ts);
        Ok(Transaction::new_with_spill(
            tx_id, tenant.tenant_id, read_ts, isolation, read_only, Duration::from_millis(self.cfg.lock_wait_timeout_ms),
            self.cfg.write_buffer_spill_threshold_bytes, self.cfg.spill_dir.as_ref().map(std::path::PathBuf::from),
        ))
    }

    pub fn begin_ephemeral(&self, tenant: &TenantContext, isolation: IsolationLevel, read_only: bool) -> DbResult<Transaction> {
        self.init_tx(tenant, Uuid::from_u64_pair(self.ephemeral_prefix, self.ephemeral_seq.fetch_add(1, Ordering::Relaxed)), isolation, read_only)
    }

    pub fn begin(&self, tenant: &TenantContext, isolation: IsolationLevel, read_only: bool) -> DbResult<(TxToken, Lsn)> {
        let tx = self.init_tx(tenant, Uuid::new_v4(), isolation, read_only)?;
        let (tx_id, read_ts) = (tx.tx_id, tx.read_ts);
        self.active_txns.insert(tx_id, Arc::new(Mutex::new(tx)));
        Ok((TxToken::new(self.cell_id.clone(), self.engine.writer_epoch(), tx_id), read_ts))
    }

    pub async fn get_tx(&self, tenant_id: TenantId, tx_id: TxId) -> DbResult<Arc<Mutex<Transaction>>> {
        let arc = self.active_txns.get(&tx_id).ok_or_else(|| DbError::TransactionNotFound(tx_id.to_string()))?.value().clone();
        let mut tx = arc.lock().await;
        if tx.terminated { return Err(DbError::TransactionNotFound(tx_id.to_string())); }
        if tx.tenant_id != tenant_id { return Err(DbError::Forbidden("cannot access transaction belonging to another tenant".into())); }
        tx.touch();
        drop(tx);
        Ok(arc)
    }

    pub async fn lookup_idempotency(&self, tid: TenantId, key: &str) -> DbResult<Option<Bytes>> {
        self.scoped_storage(tid).get(&encode_idem_key(tid, key), self.engine.visible_lsn()).await
    }
    pub async fn lookup_idempotency_with_lsn(&self, tid: TenantId, key: &str) -> DbResult<Option<(Bytes, Lsn)>> {
        let (k, lsn, sc) = (encode_idem_key(tid, key), self.engine.visible_lsn(), self.scoped_storage(tid));
        let Some(v) = sc.get(&k, lsn).await? else { return Ok(None); };
        Ok(Some((v, sc.get_latest_commit_ts(&k, lsn).await?.unwrap_or(lsn))))
    }

    async fn commit_inner(&self, tid: TenantId, read_ts: Lsn, mut ops: Vec<WriteOp>, dur: Durability, idem: Option<(String, Bytes)>) -> DbResult<Lsn> {
        if ops.is_empty() && idem.is_none() { return Ok(read_ts); }
        if let Some((ik, payload)) = idem { ops.push(WriteOp::Put { key: encode_idem_key(tid, &ik), value: payload }); }
        self.scoped_storage(tid).commit_ops(ops, dur).await
    }

    fn release_resources(&self, tid: TenantId, tx_id: TxId, read_ts: Lsn, held: &[Bytes], interactive: bool) {
        self.lock_mgr.release_all(tx_id, held);
        if !interactive || self.active_txns.remove(&tx_id).is_some() {
            self.unreg_snap(read_ts);
            if let Some(c) = self.tenant_tx_counts.get(&tid) { c.fetch_sub(1, Ordering::AcqRel); }
        }
    }

    pub async fn commit_ephemeral(&self, mut tx: Transaction, durability: Durability, idempotency: Option<(String, Bytes)>) -> DbResult<Lsn> {
        let (tid, tx_id, read_ts, held) = (tx.tenant_id, tx.tx_id, tx.read_ts, tx.held_locks.drain().map(|(k, _)| k).collect::<Vec<_>>());
        let res = match tx.into_write_ops() { Ok(ops) => self.commit_inner(tid, read_ts, ops, durability, idempotency).await, Err(e) => Err(e) };
        self.release_resources(tid, tx_id, read_ts, &held, false);
        res
    }

    pub fn rollback_ephemeral(&self, mut tx: Transaction) {
        let (tid, tx_id, read_ts, held) = (tx.tenant_id, tx.tx_id, tx.read_ts, tx.held_locks.drain().map(|(k, _)| k).collect::<Vec<_>>());
        self.release_resources(tid, tx_id, read_ts, &held, false);
    }

    async fn terminate_tx(&self, arc: Arc<Mutex<Transaction>>, expected_tid: Option<TenantId>, do_commit: Option<(Durability, Option<(String, Bytes)>)>) -> DbResult<Option<Lsn>> {
        let mut tx = arc.lock().await;
        if tx.terminated { return Ok(None); }
        if let Some(etid) = expected_tid && tx.tenant_id != etid { return Err(DbError::Forbidden("tenant mismatch".into())); }
        tx.terminated = true;
        let (tid, tx_id, read_ts, held) = (tx.tenant_id, tx.tx_id, tx.read_ts, tx.held_locks.drain().map(|(k, _)| k).collect::<Vec<_>>());
        let ops_res = do_commit.is_some().then(|| tx.into_write_ops());
        tx.write_buffer.clear();
        let res = match (do_commit, ops_res) {
            (Some((dur, idem)), Some(Ok(ops))) => self.commit_inner(tid, read_ts, ops, dur, idem).await.map(Some),
            (Some(_), Some(Err(e))) => Err(e),
            _ => Ok(Some(read_ts)),
        };
        drop(tx);
        self.release_resources(tid, tx_id, read_ts, &held, true);
        res
    }

    pub async fn commit(&self, tenant_id: TenantId, tx_id: TxId, durability: Durability, idempotency: Option<(String, Bytes)>) -> DbResult<Lsn> {
        let arc = self.get_tx(tenant_id, tx_id).await?;
        self.terminate_tx(arc, Some(tenant_id), Some((durability, idempotency))).await?.ok_or_else(|| DbError::TransactionNotFound(tx_id.to_string()))
    }
    pub async fn rollback(&self, tenant_id: TenantId, tx_id: TxId) -> DbResult<()> {
        let arc = self.get_tx(tenant_id, tx_id).await?;
        let _ = self.terminate_tx(arc, Some(tenant_id), None).await?;
        Ok(())
    }
    pub async fn kill_tx(&self, tx_id: TxId) -> DbResult<bool> {
        let Some(arc) = self.active_txns.get(&tx_id).map(|e| e.value().clone()) else { return Ok(false); };
        self.lock_mgr.abort_waiters(tx_id);
        Ok(self.terminate_tx(arc, None, None).await?.is_some())
    }
    /// Abort all active interactive transactions belonging to `tid` (used under write-gate before `drop_tenant`).
    pub async fn abort_tenant_txns(&self, tid: TenantId) {
        let entries: Vec<(TxId, Arc<Mutex<Transaction>>)> = self.active_txns.iter().map(|e| (*e.key(), e.value().clone())).collect();
        for (tx_id, arc) in entries {
            if arc.lock().await.tenant_id == tid { let _ = self.kill_tx(tx_id).await; }
        }
    }

    async fn reap_expired(&self, ttl: Duration) {
        let (now, cands) = (Instant::now(), self.active_txns.iter().map(|e| (*e.key(), e.value().clone())).collect::<Vec<_>>());
        for (tx_id, arc) in cands {
            let expired = arc.try_lock().ok().and_then(|mut tx| (!tx.terminated && now.duration_since(tx.last_active) >= ttl).then(|| {
                tx.terminated = true; tx.write_buffer.clear();
                (tx.tenant_id, tx.read_ts, tx.held_locks.drain().map(|(k, _)| k).collect::<Vec<_>>())
            }));
            if let Some((tid, read_ts, held)) = expired {
                tracing::warn!("reaping expired interactive transaction {tx_id} (tenant {tid})");
                self.release_resources(tid, tx_id, read_ts, &held, true);
            }
        }
    }
}

pub struct EphemeralTxGuard<'a> { mgr: &'a TxnManager, tx: Option<Transaction> }
impl<'a> EphemeralTxGuard<'a> {
    pub fn new(mgr: &'a TxnManager, tx: Transaction) -> Self { Self { mgr, tx: Some(tx) } }
    pub async fn commit(mut self, durability: Durability, idempotency: Option<(String, Bytes)>) -> DbResult<Lsn> {
        self.mgr.commit_ephemeral(self.tx.take().expect("ephemeral tx consumed"), durability, idempotency).await
    }
    pub fn rollback(mut self) { if let Some(tx) = self.tx.take() { self.mgr.rollback_ephemeral(tx); } }
}
impl std::ops::Deref for EphemeralTxGuard<'_> { type Target = Transaction; fn deref(&self) -> &Self::Target { self.tx.as_ref().unwrap() } }
impl std::ops::DerefMut for EphemeralTxGuard<'_> { fn deref_mut(&mut self) -> &mut Self::Target { self.tx.as_mut().unwrap() } }
impl Drop for EphemeralTxGuard<'_> { fn drop(&mut self) { if let Some(tx) = self.tx.take() { self.mgr.rollback_ephemeral(tx); } } }
