use std::collections::BTreeMap; use std::sync::Arc; use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::{Duration, Instant}; use bytes::Bytes; use dashmap::DashMap; use parking_lot::{Mutex as SyncMutex, RwLock as SyncRwLock};
use serde::Serialize; use simpledb_common::codec::{decode_idem_value, encode_idem_key, encode_idem_value, is_idem_value_expired};
use simpledb_common::config::TxnConfig;
use simpledb_common::{DbError, DbResult, Durability, IsolationLevel, Lsn, TenantContext, TenantId, TxId, TxToken, now_unix_ms};
use simpledb_storage::{ElrReleaseFn, StorageEngine, TenantScopedStorage, WriteOp, WriteOpStream};
use tokio::sync::{Mutex, OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock}; use uuid::Uuid; use crate::lock_manager::LockManager;
use crate::mvcc::Transaction; const SNAP_SHARDS: usize = 16; type SnapMap = [SyncMutex<BTreeMap<Lsn, usize>>; SNAP_SHARDS];
#[derive(Debug, Clone, Serialize)] pub struct ActiveTxnInfo {
    pub tx_id: TxId, pub tenant_id: TenantId, pub read_ts: Lsn, pub isolation: IsolationLevel,
    pub read_only: bool, pub held_locks: usize, pub staged_writes: usize, pub age_ms: u64, pub idle_ms: u64, }
pub struct TxnManager { cell_id: String, cfg: TxnConfig, engine: Arc<dyn StorageEngine>, lock_mgr: Arc<LockManager>,
    active_txns: DashMap<TxId, (TenantId, Arc<Mutex<Transaction>>)>,
    tenant_tx_counts: DashMap<TenantId, AtomicU32>, tenant_rw_tx_counts: DashMap<TenantId, AtomicU32>,
    tenant_write_gates: DashMap<TenantId, Arc<RwLock<()>>>, snap_gate: SyncRwLock<()>,
    active_snapshots: SnapMap, active_rw_snapshots: SnapMap,
    tenant_rw_snapshots: DashMap<TenantId, SyncMutex<BTreeMap<Lsn, usize>>>,
    ephemeral_prefix: u64, ephemeral_seq: AtomicU64, }
impl TxnManager { pub fn new(cell_id: impl Into<String>, cfg: TxnConfig, engine: Arc<dyn StorageEngine>) -> Arc<Self> {
        let cleaned = crate::write_buf::cleanup_orphan_spill_files(cfg.spill_dir.as_deref().map(std::path::Path::new));
        if cleaned > 0 { tracing::info!(cleaned, "removed orphaned transaction spill files on startup"); }
        let mgr = Arc::new(Self { cell_id: cell_id.into(), cfg: cfg.clone(), engine: engine.clone(), lock_mgr: Arc::new(LockManager::new()),
            active_txns: DashMap::new(), tenant_tx_counts: DashMap::new(), tenant_rw_tx_counts: DashMap::new(), tenant_write_gates: DashMap::new(),
            snap_gate: SyncRwLock::new(()), active_snapshots: std::array::from_fn(|_| SyncMutex::new(BTreeMap::new())),
            active_rw_snapshots: std::array::from_fn(|_| SyncMutex::new(BTreeMap::new())),
            tenant_rw_snapshots: DashMap::new(),
            ephemeral_prefix: Uuid::new_v4().as_u64_pair().0, ephemeral_seq: AtomicU64::new(1), }); let weak = Arc::downgrade(&mgr);
        engine.set_snapshot_watermark(Arc::new(move || weak.upgrade().map_or(u64::MAX, |m| m.min_active_snapshot_lsn())));
        let (bg, ttl) = (Arc::downgrade(&mgr), Duration::from_secs(cfg.interactive_tx_idle_ttl_secs.max(5))); tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(5));
            loop { ticker.tick().await; let Some(m) = bg.upgrade() else { break; }; m.reap_expired(ttl).await; } }); mgr }
    pub fn engine(&self) -> &Arc<dyn StorageEngine> { &self.engine } pub fn lock_manager(&self) -> &Arc<LockManager> { &self.lock_mgr }
    pub fn scoped_storage(&self, tid: TenantId) -> TenantScopedStorage { TenantScopedStorage::new(self.engine.clone(), tid) }
    pub fn active_txn_count(&self) -> usize { self.active_txns.len() }
    pub fn active_tenant_txn_count(&self, tid: TenantId) -> u32 { self.tenant_tx_counts.get(&tid).map_or(0, |c| c.load(Ordering::Acquire)) }
    pub fn active_tenant_rw_txn_count(&self, tid: TenantId) -> u32 { self.tenant_rw_tx_counts.get(&tid).map_or(0, |c| c.load(Ordering::Acquire)) }
    fn wgate(&self, tid: TenantId) -> Arc<RwLock<()>> { self.tenant_write_gates.entry(tid).or_insert_with(|| Arc::new(RwLock::new(()))).clone() }
    pub async fn acquire_tenant_write_gate(&self, tid: TenantId) -> OwnedRwLockReadGuard<()> { self.wgate(tid).read_owned().await }
    pub async fn freeze_tenant_writes(&self, tid: TenantId) -> OwnedRwLockWriteGuard<()> { self.wgate(tid).write_owned().await }
    pub async fn list_active_txns(&self) -> Vec<ActiveTxnInfo> {
        let (now, entries) = (Instant::now(), self.active_txns.iter().map(|e| e.value().1.clone()).collect::<Vec<_>>());
        let mut out = Vec::with_capacity(entries.len()); for arc in entries { let t = arc.lock().await;
            out.push(ActiveTxnInfo { tx_id: t.tx_id, tenant_id: t.tenant_id, read_ts: t.read_ts, isolation: t.isolation, read_only: t.read_only, held_locks: t.held_locks.len(), staged_writes: t.write_buffer.len(), age_ms: now.duration_since(t.created_at).as_millis() as u64, idle_ms: now.duration_since(t.last_active).as_millis() as u64 });
            } out.sort_by_key(|t| std::cmp::Reverse(t.age_ms)); out } fn min_snap(&self, map: &SnapMap) -> Lsn {
        let _sg = self.snap_gate.write(); let fb = self.engine.visible_lsn();
        map.iter().filter_map(|s| s.lock().keys().next().copied()).min().unwrap_or(fb).min(fb) }
    pub fn min_active_snapshot_lsn(&self) -> Lsn { self.min_snap(&self.active_snapshots) }
    pub fn min_active_rw_snapshot_lsn(&self) -> Lsn { self.min_snap(&self.active_rw_snapshots) }
    pub fn min_active_rw_snapshot_lsn_for_tenant(&self, tid: TenantId) -> Lsn {
        let _sg = self.snap_gate.write(); let fb = self.engine.visible_lsn();
        self.tenant_rw_snapshots.get(&tid).and_then(|m| m.lock().keys().next().copied()).unwrap_or(fb).min(fb) }
    pub fn pin_read_snapshot(&self) -> ReadSnapshotGuard<'_> {
        let ts = { let _sg = self.snap_gate.read(); let ts = self.engine.visible_lsn(); self.mod_snap(0, ts, false, true); ts };
        ReadSnapshotGuard { mgr: self, read_ts: ts } }
    pub fn remove_tenant(&self, tid: TenantId) {
        self.tenant_tx_counts.remove(&tid); self.tenant_rw_tx_counts.remove(&tid);
        self.tenant_write_gates.remove(&tid); self.tenant_rw_snapshots.remove(&tid); }
    fn mod_snap(&self, tid: TenantId, ts: Lsn, is_rw: bool, add: bool) { let i = (ts as usize) & (SNAP_SHARDS - 1);
        let upd = |m: &SyncMutex<BTreeMap<Lsn, usize>>| { let mut g = m.lock();
            if add { *g.entry(ts).or_insert(0) += 1; } else if let Some(c) = g.get_mut(&ts) { if *c <= 1 { g.remove(&ts); } else { *c -= 1; } }
            }; upd(&self.active_snapshots[i]);
        if is_rw {
            upd(&self.active_rw_snapshots[i]);
            if add { upd(&self.tenant_rw_snapshots.entry(tid).or_insert_with(|| SyncMutex::new(BTreeMap::new()))); }
            else if let Some(entry) = self.tenant_rw_snapshots.get(&tid) { upd(entry.value()); }
        } }
    fn init_tx(&self, tenant: &TenantContext, tx_id: TxId, iso: IsolationLevel, ro: bool) -> DbResult<Transaction> {
        if !ro && (self.engine.is_read_only() || tenant.is_read_only()) { return Err(DbError::ReadOnly); }
        let counter = self.tenant_tx_counts.entry(tenant.tenant_id).or_insert_with(|| AtomicU32::new(0));
        if counter.fetch_update(Ordering::AcqRel, Ordering::Acquire, |c| (c < tenant.quota.max_active_txns).then_some(c + 1)).is_err() {
            return Err(DbError::RateLimited(format!("tenant '{}' active transaction limit ({}) exceeded", tenant.tenant_slug, tenant.quota.max_active_txns)));
        }
        drop(counter);
        if !ro { self.tenant_rw_tx_counts.entry(tenant.tenant_id).or_insert_with(|| AtomicU32::new(0)).fetch_add(1, Ordering::AcqRel); }
        let read_ts = { let _sg = self.snap_gate.read(); let ts = self.engine.visible_lsn(); self.mod_snap(tenant.tenant_id, ts, !ro, true); ts };
        Ok(Transaction::new_with_spill(tx_id, tenant.tenant_id, read_ts, iso, ro, Duration::from_millis(self.cfg.lock_wait_timeout_ms), self.cfg.write_buffer_spill_threshold_bytes, self.cfg.spill_dir.as_ref().map(std::path::PathBuf::from)))
        } pub fn begin_ephemeral(&self, t: &TenantContext, iso: IsolationLevel, ro: bool) -> DbResult<Transaction> {
        self.init_tx(t, Uuid::from_u64_pair(self.ephemeral_prefix, self.ephemeral_seq.fetch_add(1, Ordering::Relaxed)), iso, ro) }
    pub fn begin(&self, t: &TenantContext, iso: IsolationLevel, ro: bool) -> DbResult<(TxToken, Lsn)> {
        if !ro && self.engine.is_read_only() { return Err(DbError::ReadOnly); }
        let tx = self.init_tx(t, Uuid::new_v4(), iso, ro)?; let (id, tid, rts) = (tx.tx_id, tx.tenant_id, tx.read_ts);
        self.active_txns.insert(id, (tid, Arc::new(Mutex::new(tx))));
        Ok((TxToken::new(self.cell_id.clone(), self.engine.writer_epoch(), id), rts)) }
    pub async fn get_tx(&self, tid: TenantId, tx_id: TxId) -> DbResult<Arc<Mutex<Transaction>>> {
        let (etid, arc) = self.active_txns.get(&tx_id).ok_or_else(|| DbError::TransactionNotFound(tx_id.to_string()))?.value().clone();
        if etid != tid { return Err(DbError::Forbidden("cannot access transaction belonging to another tenant".into())); }
        let mut tx = arc.lock().await; if tx.terminated { return Err(DbError::TransactionNotFound(tx_id.to_string())); }
        tx.touch(); drop(tx); Ok(arc) }
    pub async fn is_tx_read_only(&self, tid: TenantId, tx_id: TxId) -> DbResult<bool> { Ok(self.get_tx(tid, tx_id).await?.lock().await.read_only) }
    pub async fn lookup_idempotency(&self, tid: TenantId, key: &str) -> DbResult<Option<Bytes>> { Ok(self.lookup_idempotency_with_lsn(tid, key).await?.map(|(b, _)| b)) }
    pub async fn lookup_idempotency_with_lsn(&self, tid: TenantId, key: &str) -> DbResult<Option<(Bytes, Lsn)>> {
        let Some((cts, raw)) = self.scoped_storage(tid).get_with_ts(&encode_idem_key(tid, key), self.engine.visible_lsn()).await? else { return Ok(None); };
        if is_idem_value_expired(&raw, now_unix_ms()) { return Ok(None); }
        self.engine.ensure_external_read_durable(cts).await?;
        Ok(Some((decode_idem_value(&raw).1, cts))) }
    fn encode_idem_op(&self, tid: TenantId, ik: &str, payload: &Bytes) -> (Bytes, Bytes) {
        let exp_ms = if self.cfg.idempotency_ttl_secs > 0 { now_unix_ms().saturating_add(self.cfg.idempotency_ttl_secs.saturating_mul(1_000)) } else { 0 };
        (encode_idem_key(tid, ik), encode_idem_value(exp_ms, payload)) }
    async fn commit_inner(&self, tid: TenantId, max_read_ts: Lsn, mut ops: Vec<WriteOp>, dur: Durability, idem: Option<(String, Bytes)>, on_ord: Option<ElrReleaseFn>) -> DbResult<Lsn> {
        if ops.is_empty() && idem.is_none() { if let Some(cb) = on_ord { cb(); } self.engine.ensure_external_read_durable(max_read_ts).await?; return Ok(max_read_ts); }
        if let Some((ik, payload)) = idem {
            let (key, value) = self.encode_idem_op(tid, &ik, &payload);
            ops.push(WriteOp::Put { key, value }); }
        self.scoped_storage(tid).commit_ops_elr(ops, dur, on_ord).await }
    async fn commit_stream_inner(&self, tid: TenantId, stream: WriteOpStream, dur: Durability, on_ord: Option<ElrReleaseFn>) -> DbResult<Lsn> {
        self.scoped_storage(tid).commit_stream_elr(stream, dur, on_ord).await }
    fn prepare_tx_commit_payload(&self, tx: &mut Transaction, tid: TenantId, ro: bool, idem: Option<(String, Bytes)>) -> DbResult<TxCommitPayload> {
        let has_writes = !tx.write_buffer.is_empty();
        let eff_idem = if ro || (!has_writes && self.engine.is_read_only()) { None } else { idem };
        if has_writes && tx.write_buffer.is_spilled() {
            if let Some((ik, payload)) = eff_idem {
                let (key, value) = self.encode_idem_op(tid, &ik, &payload);
                tx.write_buffer.insert(key, Some(value))?;
            }
            return Ok(TxCommitPayload::Stream(tx.take_write_op_stream()));
        }
        Ok(TxCommitPayload::Batch(tx.into_write_ops()?, eff_idem)) }
    fn release_res(&self, tid: TenantId, tx_id: TxId, read_ts: Lsn, held: &[Bytes], interactive: bool, ro: bool) {
        if !held.is_empty() { self.lock_mgr.release_all(tx_id, held); }
        if !interactive || self.active_txns.remove(&tx_id).is_some() { self.mod_snap(tid, read_ts, !ro, false);
            if let Some(c) = self.tenant_tx_counts.get(&tid) { c.fetch_sub(1, Ordering::AcqRel); }
            if !ro && let Some(c) = self.tenant_rw_tx_counts.get(&tid) { c.fetch_sub(1, Ordering::AcqRel); } } }
    fn elr_cb(&self, tx_id: TxId, held: Vec<Bytes>) -> (Arc<SyncMutex<Vec<Bytes>>>, Option<ElrReleaseFn>) {
        let sh = Arc::new(SyncMutex::new(held)); if sh.lock().is_empty() { return (sh, None); }
        let (sc, lm) = (sh.clone(), self.lock_mgr.clone());
        (sh, Some(Box::new(move || { let r = std::mem::take(&mut *sc.lock()); if !r.is_empty() { lm.release_all(tx_id, &r); } }))) }
    pub async fn commit_ephemeral(&self, mut tx: Transaction, dur: Durability, idem: Option<(String, Bytes)>) -> DbResult<Lsn> {
        let (tid, id, rts, max_rts, ro, held) = (tx.tenant_id, tx.tx_id, tx.read_ts, tx.max_observed_read_ts().max(tx.read_ts), tx.read_only, tx.held_locks.drain().map(|(k, _)| k).collect::<Vec<_>>());
        tx.lock_log.clear();
        let (locks, on_ord) = self.elr_cb(id, held);
        let _g = ReleaseGuard { mgr: self, tid, tx_id: id, read_ts: rts, locks, interactive: false, ro };
        let payload = self.prepare_tx_commit_payload(&mut tx, tid, ro, idem)?;
        drop(tx);
        match payload {
            TxCommitPayload::Stream(stream) => self.commit_stream_inner(tid, stream, dur, on_ord).await,
            TxCommitPayload::Batch(ops, eff) => self.commit_inner(tid, max_rts, ops, dur, eff, on_ord).await,
        } } pub fn rollback_ephemeral(&self, mut tx: Transaction) {
        let held: Vec<_> = tx.held_locks.drain().map(|(k, _)| k).collect(); tx.lock_log.clear();
        self.release_res(tx.tenant_id, tx.tx_id, tx.read_ts, &held, false, tx.read_only); }
    async fn terminate_tx(&self, arc: Arc<Mutex<Transaction>>, exp_tid: Option<TenantId>, commit: Option<(Durability, Option<(String, Bytes)>)>) -> DbResult<Option<Lsn>> {
        let mut tx = arc.lock().await; if tx.terminated { return Ok(None); }
        if let Some(et) = exp_tid && tx.tenant_id != et { return Err(DbError::Forbidden("tenant mismatch".into())); } tx.terminated = true;
        let (tid, id, rts, max_rts, ro, held) = (tx.tenant_id, tx.tx_id, tx.read_ts, tx.max_observed_read_ts().max(tx.read_ts), tx.read_only, tx.held_locks.drain().map(|(k, _)| k).collect::<Vec<_>>());
        tx.lock_log.clear();
        let payload_res = commit.map(|(dur, idem)| (dur, self.prepare_tx_commit_payload(&mut tx, tid, ro, idem)));
        tx.write_buffer.clear(); drop(tx);
        let (locks, on_ord) = if payload_res.is_some() { self.elr_cb(id, held) } else { (Arc::new(SyncMutex::new(held)), None) };
        let _g = ReleaseGuard { mgr: self, tid, tx_id: id, read_ts: rts, locks, interactive: true, ro }; match payload_res {
            Some((dur, Ok(TxCommitPayload::Stream(stream)))) => self.commit_stream_inner(tid, stream, dur, on_ord).await.map(Some),
            Some((dur, Ok(TxCommitPayload::Batch(ops, eff_idem)))) => self.commit_inner(tid, max_rts, ops, dur, eff_idem, on_ord).await.map(Some),
            Some((_, Err(e))) => Err(e),
            None => Ok(Some(rts)),
            } } pub async fn commit(&self, tid: TenantId, tx_id: TxId, dur: Durability, idem: Option<(String, Bytes)>) -> DbResult<Lsn> {
        let arc = self.get_tx(tid, tx_id).await?;
        self.terminate_tx(arc, Some(tid), Some((dur, idem))).await?.ok_or_else(|| DbError::TransactionNotFound(tx_id.to_string())) }
    pub async fn rollback(&self, tid: TenantId, tx_id: TxId) -> DbResult<()> { let arc = self.get_tx(tid, tx_id).await?; let _ = self.terminate_tx(arc, Some(tid), None).await?; Ok(()) }
    pub async fn kill_tx(&self, tx_id: TxId) -> DbResult<bool> {
        let Some((_, arc)) = self.active_txns.get(&tx_id).map(|e| e.value().clone()) else { return Ok(false); };
        self.lock_mgr.abort_waiters(tx_id); Ok(self.terminate_tx(arc, None, None).await?.is_some()) }
    pub async fn abort_tenant_txns(&self, tid: TenantId) {
        let ids: Vec<TxId> = self.active_txns.iter().filter(|e| e.value().0 == tid).map(|e| *e.key()).collect();
        for &id in &ids { self.lock_mgr.abort_waiters(id); } for id in ids { let _ = self.kill_tx(id).await; } }
    async fn reap_expired(&self, ttl: Duration) {
        let (now, cands) = (Instant::now(), self.active_txns.iter().map(|e| (*e.key(), e.value().1.clone())).collect::<Vec<_>>());
        for (id, arc) in cands {
            let exp = arc.try_lock().ok().and_then(|mut tx| (!tx.terminated && now.duration_since(tx.last_active) >= ttl).then(|| {
            tx.terminated = true; tx.write_buffer.clear(); tx.lock_log.clear();
            (tx.tenant_id, tx.read_ts, tx.read_only, tx.held_locks.drain().map(|(k, _)| k).collect::<Vec<_>>()) }));
            if let Some((tid, rts, ro, held)) = exp { self.release_res(tid, id, rts, &held, true, ro); } } } }
pub struct ReadSnapshotGuard<'a> { mgr: &'a TxnManager, read_ts: Lsn }
impl ReadSnapshotGuard<'_> { #[inline] pub fn read_ts(&self) -> Lsn { self.read_ts } }
impl Drop for ReadSnapshotGuard<'_> { fn drop(&mut self) { self.mgr.mod_snap(0, self.read_ts, false, false); } }
enum TxCommitPayload { Stream(WriteOpStream), Batch(Vec<WriteOp>, Option<(String, Bytes)>) }
struct ReleaseGuard<'a> { mgr: &'a TxnManager, tid: TenantId, tx_id: TxId, read_ts: Lsn, locks: Arc<SyncMutex<Vec<Bytes>>>, interactive: bool, ro: bool }
impl Drop for ReleaseGuard<'_> { fn drop(&mut self) { let r = std::mem::take(&mut *self.locks.lock()); self.mgr.release_res(self.tid, self.tx_id, self.read_ts, &r, self.interactive, self.ro); } }
pub struct EphemeralTxGuard<'a> { mgr: &'a TxnManager, tx: Option<Transaction> }
impl<'a> EphemeralTxGuard<'a> { pub fn new(mgr: &'a TxnManager, tx: Transaction) -> Self { Self { mgr, tx: Some(tx) } }
    pub async fn commit(mut self, dur: Durability, idem: Option<(String, Bytes)>) -> DbResult<Lsn> { self.mgr.commit_ephemeral(self.tx.take().unwrap(), dur, idem).await }
    pub fn rollback(mut self) { if let Some(tx) = self.tx.take() { self.mgr.rollback_ephemeral(tx); } } }
impl std::ops::Deref for EphemeralTxGuard<'_> { type Target = Transaction; fn deref(&self) -> &Self::Target { self.tx.as_ref().unwrap() } }
impl std::ops::DerefMut for EphemeralTxGuard<'_> { fn deref_mut(&mut self) -> &mut Self::Target { self.tx.as_mut().unwrap() } }
impl Drop for EphemeralTxGuard<'_> { fn drop(&mut self) { if let Some(tx) = self.tx.take() { self.mgr.rollback_ephemeral(tx); } } }
