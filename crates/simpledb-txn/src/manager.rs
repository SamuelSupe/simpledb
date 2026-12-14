use crate::lock_manager::LockManager;
use crate::mvcc::{ActiveTxnMeta, EphemeralCleanup, Transaction};
use bytes::Bytes;
use dashmap::DashMap;
use parking_lot::{Mutex as SyncMutex, RwLock as SyncRwLock};
use serde::Serialize;
use simpledb_common::codec::{
    decode_idem_value, encode_idem_key, encode_idem_value, is_idem_value_expired,
};
use simpledb_common::config::TxnConfig;
use simpledb_common::{
    DbError, DbResult, Durability, IsolationLevel, Lsn, TenantContext, TenantId, TxId, TxToken,
    now_unix_ms,
};
use simpledb_storage::{ElrReleaseFn, StorageEngine, TenantScopedStorage, WriteOp, WriteOpStream};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, OwnedMutexGuard, OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock};
use uuid::Uuid;

const SNAP_SHARDS: usize = 16;
const RO_SNAP_SHARDS: usize = 64;
type SnapMap = [SyncMutex<BTreeMap<Lsn, usize>>; SNAP_SHARDS];
type ActiveTxEntry = (TenantId, Arc<ActiveTxnMeta>, Arc<Mutex<Transaction>>);

static NEXT_RO_SNAP_SHARD: AtomicUsize = AtomicUsize::new(0);
thread_local! {
    static TLS_RO_SNAP_SHARD: usize =
        NEXT_RO_SNAP_SHARD.fetch_add(1, Ordering::Relaxed) & (RO_SNAP_SHARDS - 1);
}
#[inline]
fn tls_ro_snap_shard() -> usize {
    TLS_RO_SNAP_SHARD.with(|&s| s)
}

#[derive(Default)]
struct SnapBucket {
    fast_ts: Lsn,
    fast_cnt: usize,
    overflow: BTreeMap<Lsn, usize>,
}
impl SnapBucket {
    #[inline]
    fn add(&mut self, ts: Lsn) {
        if self.fast_cnt == 0 {
            self.fast_ts = ts;
            self.fast_cnt = 1;
        } else if self.fast_ts == ts {
            self.fast_cnt += 1;
        } else {
            *self.overflow.entry(ts).or_insert(0) += 1;
        }
    }
    #[inline]
    fn remove(&mut self, ts: Lsn) {
        if self.fast_cnt > 0 && self.fast_ts == ts {
            self.fast_cnt -= 1;
        } else if let Some(c) = self.overflow.get_mut(&ts) {
            if *c <= 1 {
                self.overflow.remove(&ts);
            } else {
                *c -= 1;
            }
        }
    }
    #[inline]
    fn min_ts(&self) -> Option<Lsn> {
        let fast = (self.fast_cnt > 0).then_some(self.fast_ts);
        let over = self.overflow.keys().next().copied();
        match (fast, over) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    }
}

#[repr(align(64))]
struct RoSnapShard {
    gate: SyncRwLock<()>,
    bucket: SyncMutex<SnapBucket>,
}
impl Default for RoSnapShard {
    fn default() -> Self {
        Self {
            gate: SyncRwLock::new(()),
            bucket: SyncMutex::new(SnapBucket::default()),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct ActiveTxnInfo {
    pub tx_id: TxId,
    pub tenant_id: TenantId,
    pub read_ts: Lsn,
    pub isolation: IsolationLevel,
    pub read_only: bool,
    pub held_locks: usize,
    pub staged_writes: usize,
    pub age_ms: u64,
    pub idle_ms: u64,
}

struct TxnManagerInner {
    cell_id: String,
    cfg: TxnConfig,
    engine: Arc<dyn StorageEngine>,
    lock_mgr: Arc<LockManager>,
    active_txns: DashMap<TxId, ActiveTxEntry>,
    tenant_tx_counts: DashMap<TenantId, AtomicU32>,
    tenant_rw_tx_counts: DashMap<TenantId, AtomicU32>,
    tenant_write_gates: DashMap<TenantId, Arc<RwLock<()>>>,
    snap_gate: SyncRwLock<()>,
    active_snapshots: SnapMap,
    ro_snapshots: [RoSnapShard; RO_SNAP_SHARDS],
    active_rw_snapshots: SnapMap,
    tenant_rw_snapshots: DashMap<TenantId, SyncMutex<BTreeMap<Lsn, usize>>>,
    ephemeral_prefix: u64,
    ephemeral_seq: AtomicU64,
}

impl TxnManagerInner {
    fn mod_snap(&self, tid: TenantId, ts: Lsn, is_rw: bool, add: bool) {
        let i = (ts as usize) & (SNAP_SHARDS - 1);
        let upd = |m: &SyncMutex<BTreeMap<Lsn, usize>>| {
            let mut g = m.lock();
            if add {
                *g.entry(ts).or_insert(0) += 1;
            } else if let Some(c) = g.get_mut(&ts) {
                if *c <= 1 {
                    g.remove(&ts);
                } else {
                    *c -= 1;
                }
            }
        };
        upd(&self.active_snapshots[i]);
        if is_rw {
            upd(&self.active_rw_snapshots[i]);
            if add {
                upd(&self
                    .tenant_rw_snapshots
                    .entry(tid)
                    .or_insert_with(|| SyncMutex::new(BTreeMap::new())));
            } else if let Some(e) = self.tenant_rw_snapshots.get(&tid) {
                upd(e.value());
            }
        }
    }

    fn release_tracking(
        &self,
        tid: TenantId,
        tx_id: TxId,
        read_ts: Lsn,
        interactive: bool,
        ro: bool,
    ) {
        if !interactive || self.active_txns.remove(&tx_id).is_some() {
            self.mod_snap(tid, read_ts, !ro, false);
            let dec = |m: &DashMap<TenantId, AtomicU32>| {
                if let Some(c) = m.get(&tid) {
                    let _ = c.try_update(Ordering::AcqRel, Ordering::Acquire, |v| v.checked_sub(1));
                }
            };
            dec(&self.tenant_tx_counts);
            if !ro {
                dec(&self.tenant_rw_tx_counts);
            }
        }
    }

    fn release_res(
        &self,
        tid: TenantId,
        tx_id: TxId,
        read_ts: Lsn,
        held: &[Bytes],
        interactive: bool,
        ro: bool,
    ) {
        if !held.is_empty() {
            self.lock_mgr.release_all(tx_id, held);
        }
        self.release_tracking(tid, tx_id, read_ts, interactive, ro);
    }

    fn scoped_storage(&self, tid: TenantId) -> TenantScopedStorage {
        TenantScopedStorage::new(self.engine.clone(), tid)
    }

    fn encode_idem_op(&self, tid: TenantId, ik: &str, payload: &Bytes) -> (Bytes, Bytes) {
        let exp = if self.cfg.idempotency_ttl_secs > 0 {
            now_unix_ms().saturating_add(self.cfg.idempotency_ttl_secs.saturating_mul(1_000))
        } else {
            0
        };
        (encode_idem_key(tid, ik), encode_idem_value(exp, payload))
    }

    fn prepare_payload(
        &self,
        tx: &mut Transaction,
        tid: TenantId,
        ro: bool,
        idem: Option<(String, Bytes)>,
    ) -> DbResult<TxCommitPayload> {
        let has_writes = !tx.write_buffer.is_empty();
        let eff = if ro || (!has_writes && self.engine.is_read_only()) {
            None
        } else {
            idem
        };
        if has_writes && tx.write_buffer.is_spilled() {
            if let Some((ik, payload)) = eff {
                let (k, v) = self.encode_idem_op(tid, &ik, &payload);
                tx.write_buffer.insert(k, Some(v))?;
            }
            return Ok(TxCommitPayload::Stream(tx.take_write_op_stream()));
        }
        Ok(TxCommitPayload::Batch(tx.into_write_ops()?, eff))
    }

    // BUG-59c: ELR callback releases row locks immediately on ordering, while tenant_rw_tx_counts &
    // tenant_rw_snapshots stay pinned in `_track_guard` until WAL durability finishes (or commit fails).
    async fn execute_payload(
        &self,
        tid: TenantId,
        max_rts: Lsn,
        dur: Durability,
        payload: TxCommitPayload,
        mut lock_guard: LockReleaseGuard,
        _track_guard: TrackingReleaseGuard,
    ) -> DbResult<Lsn> {
        let on_ord: ElrReleaseFn = Box::new(move || lock_guard.release_now());
        match payload {
            TxCommitPayload::Stream(stream) => {
                self.scoped_storage(tid)
                    .commit_stream_elr(stream, dur, Some(on_ord))
                    .await
            }
            TxCommitPayload::Batch(mut ops, idem) => {
                if ops.is_empty() && idem.is_none() {
                    on_ord();
                    self.engine.ensure_external_read_durable(max_rts).await?;
                    return Ok(max_rts);
                }
                if let Some((ik, payload)) = idem {
                    let (key, value) = self.encode_idem_op(tid, &ik, &payload);
                    ops.push(WriteOp::Put { key, value });
                }
                self.scoped_storage(tid)
                    .commit_ops_elr(ops, dur, Some(on_ord))
                    .await
            }
        }
    }
}

pub struct TxnManager {
    inner: Arc<TxnManagerInner>,
}

impl TxnManager {
    pub fn new(
        cell_id: impl Into<String>,
        cfg: TxnConfig,
        engine: Arc<dyn StorageEngine>,
    ) -> Arc<Self> {
        let cleaned = crate::write_buf::cleanup_orphan_spill_files(
            cfg.spill_dir.as_deref().map(std::path::Path::new),
        );
        if cleaned > 0 {
            tracing::info!(
                cleaned,
                "removed orphaned transaction spill files on startup"
            );
        }
        let inner = Arc::new(TxnManagerInner {
            cell_id: cell_id.into(),
            cfg: cfg.clone(),
            engine: engine.clone(),
            lock_mgr: Arc::new(LockManager::new()),
            active_txns: DashMap::new(),
            tenant_tx_counts: DashMap::new(),
            tenant_rw_tx_counts: DashMap::new(),
            tenant_write_gates: DashMap::new(),
            snap_gate: SyncRwLock::new(()),
            active_snapshots: std::array::from_fn(|_| SyncMutex::new(BTreeMap::new())),
            ro_snapshots: std::array::from_fn(|_| RoSnapShard::default()),
            active_rw_snapshots: std::array::from_fn(|_| SyncMutex::new(BTreeMap::new())),
            tenant_rw_snapshots: DashMap::new(),
            ephemeral_prefix: Uuid::new_v4().as_u64_pair().0,
            ephemeral_seq: AtomicU64::new(1),
        });
        let mgr = Arc::new(Self { inner });
        let weak = Arc::downgrade(&mgr);
        engine.set_snapshot_watermark(Arc::new(move || {
            weak.upgrade()
                .map_or(u64::MAX, |m| m.min_active_snapshot_lsn())
        }));
        let (bg, ttl) = (
            Arc::downgrade(&mgr),
            Duration::from_secs(cfg.interactive_tx_idle_ttl_secs.max(5)),
        );
        tokio::spawn(async move {
            let mut tk = tokio::time::interval(Duration::from_secs(5));
            loop {
                tk.tick().await;
                let Some(m) = bg.upgrade() else {
                    break;
                };
                m.reap_expired(ttl).await;
            }
        });
        mgr
    }

    pub fn engine(&self) -> &Arc<dyn StorageEngine> {
        &self.inner.engine
    }
    pub fn lock_manager(&self) -> &Arc<LockManager> {
        &self.inner.lock_mgr
    }
    pub fn scoped_storage(&self, tid: TenantId) -> TenantScopedStorage {
        self.inner.scoped_storage(tid)
    }
    pub fn active_txn_count(&self) -> usize {
        self.inner.active_txns.len()
    }
    pub fn active_tenant_txn_count(&self, tid: TenantId) -> u32 {
        self.inner
            .tenant_tx_counts
            .get(&tid)
            .map_or(0, |c| c.load(Ordering::Acquire))
    }
    pub fn active_tenant_rw_txn_count(&self, tid: TenantId) -> u32 {
        self.inner
            .tenant_rw_tx_counts
            .get(&tid)
            .map_or(0, |c| c.load(Ordering::Acquire))
    }
    fn wgate(&self, tid: TenantId) -> Arc<RwLock<()>> {
        self.inner
            .tenant_write_gates
            .entry(tid)
            .or_insert_with(|| Arc::new(RwLock::new(())))
            .clone()
    }
    pub async fn acquire_tenant_write_gate(&self, tid: TenantId) -> OwnedRwLockReadGuard<()> {
        self.wgate(tid).read_owned().await
    }
    pub async fn freeze_tenant_writes(&self, tid: TenantId) -> OwnedRwLockWriteGuard<()> {
        self.wgate(tid).write_owned().await
    }

    pub async fn list_active_txns(&self) -> Vec<ActiveTxnInfo> {
        let (now, now_ms) = (Instant::now(), now_unix_ms());
        let entries: Vec<_> = self
            .inner
            .active_txns
            .iter()
            .map(|e| (e.value().1.clone(), e.value().2.clone()))
            .collect();
        let mut out = Vec::with_capacity(entries.len());
        for (meta, arc) in entries {
            if meta.terminated.load(Ordering::Acquire) {
                continue;
            }
            if let Ok(t) = arc.try_lock() {
                if !t.terminated {
                    out.push(ActiveTxnInfo {
                        tx_id: t.tx_id,
                        tenant_id: t.tenant_id,
                        read_ts: t.read_ts,
                        isolation: t.isolation,
                        read_only: t.read_only,
                        held_locks: t.held_locks.len(),
                        staged_writes: t.write_buffer.len(),
                        age_ms: now.duration_since(t.created_at).as_millis() as u64,
                        idle_ms: now.duration_since(t.last_active).as_millis() as u64,
                    });
                }
            } else {
                out.push(ActiveTxnInfo {
                    tx_id: meta.tx_id,
                    tenant_id: meta.tenant_id,
                    read_ts: meta.read_ts,
                    isolation: meta.isolation,
                    read_only: meta.read_only,
                    held_locks: meta.held_locks_hint.load(Ordering::Relaxed),
                    staged_writes: meta.staged_writes_hint.load(Ordering::Relaxed),
                    age_ms: now.duration_since(meta.created_at).as_millis() as u64,
                    idle_ms: now_ms.saturating_sub(meta.last_active_ms.load(Ordering::Acquire)),
                });
            }
        }
        out.sort_by_key(|t| std::cmp::Reverse(t.age_ms));
        out
    }

    fn min_snap(&self, map: &SnapMap) -> Lsn {
        let _sg = self.inner.snap_gate.write();
        let fb = self.inner.engine.visible_lsn();
        map.iter()
            .filter_map(|s| s.lock().keys().next().copied())
            .min()
            .unwrap_or(fb)
            .min(fb)
    }
    pub fn min_active_snapshot_lsn(&self) -> Lsn {
        let _sg = self.inner.snap_gate.write();
        let _ro_gates: Vec<_> = self
            .inner
            .ro_snapshots
            .iter()
            .map(|s| s.gate.write())
            .collect();
        let fb = self.inner.engine.visible_lsn();
        let tx_min = self
            .inner
            .active_snapshots
            .iter()
            .filter_map(|s| s.lock().keys().next().copied())
            .min();
        let ro_min = self
            .inner
            .ro_snapshots
            .iter()
            .filter_map(|s| s.bucket.lock().min_ts())
            .min();
        match (tx_min, ro_min) {
            (Some(a), Some(b)) => a.min(b).min(fb),
            (Some(a), None) | (None, Some(a)) => a.min(fb),
            (None, None) => fb,
        }
    }
    pub fn min_active_rw_snapshot_lsn(&self) -> Lsn {
        self.min_snap(&self.inner.active_rw_snapshots)
    }
    pub fn min_active_rw_snapshot_lsn_for_tenant(&self, tid: TenantId) -> Lsn {
        let _sg = self.inner.snap_gate.write();
        let fb = self.inner.engine.visible_lsn();
        self.inner
            .tenant_rw_snapshots
            .get(&tid)
            .and_then(|m| m.lock().keys().next().copied())
            .unwrap_or(fb)
            .min(fb)
    }
    pub fn pin_read_snapshot(&self) -> ReadSnapshotGuard<'_> {
        let shard = tls_ro_snap_shard();
        let s = &self.inner.ro_snapshots[shard];
        let _sg = s.gate.read();
        let ts = self.inner.engine.visible_lsn();
        s.bucket.lock().add(ts);
        ReadSnapshotGuard {
            mgr: self,
            read_ts: ts,
            shard,
        }
    }
    pub fn pin_readable_snapshot(&self, min_lsn: Option<Lsn>) -> Option<ReadSnapshotGuard<'_>> {
        let shard = tls_ro_snap_shard();
        let s = &self.inner.ro_snapshots[shard];
        let _sg = s.gate.read();
        let ts = self.inner.engine.readable_lsn()?;
        if min_lsn.is_some_and(|m| ts < m) {
            return None;
        }
        s.bucket.lock().add(ts);
        Some(ReadSnapshotGuard {
            mgr: self,
            read_ts: ts,
            shard,
        })
    }

    // BUG-59b: only evict tenant entries when idle/unpinned so active freeze_tenant_writes & RW snapshots are never bypassed.
    pub fn remove_tenant(&self, tid: TenantId) {
        self.inner
            .tenant_tx_counts
            .remove_if(&tid, |_, c| c.load(Ordering::Acquire) == 0);
        self.inner
            .tenant_rw_tx_counts
            .remove_if(&tid, |_, c| c.load(Ordering::Acquire) == 0);
        self.inner
            .tenant_rw_snapshots
            .remove_if(&tid, |_, m| m.lock().is_empty());
        self.inner.tenant_write_gates.remove_if(&tid, |_, g| {
            Arc::strong_count(g) == 1 && g.try_write().is_ok()
        });
    }

    fn init_tx(
        &self,
        tenant: &TenantContext,
        tx_id: TxId,
        iso: IsolationLevel,
        ro: bool,
        bypass_quota: bool,
        ephemeral: bool,
    ) -> DbResult<Transaction> {
        if !ro && (self.inner.engine.is_read_only() || tenant.is_read_only()) {
            return Err(DbError::ReadOnly);
        }
        {
            let c = self
                .inner
                .tenant_tx_counts
                .entry(tenant.tenant_id)
                .or_insert_with(|| AtomicU32::new(0));
            if bypass_quota {
                c.fetch_add(1, Ordering::AcqRel);
            } else if c
                .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                    (cur < tenant.quota.max_active_txns).then_some(cur + 1)
                })
                .is_err()
            {
                return Err(DbError::RateLimited(format!(
                    "tenant '{}' active transaction limit ({}) exceeded",
                    tenant.tenant_slug, tenant.quota.max_active_txns
                )));
            }
        }
        if !ro {
            self.inner
                .tenant_rw_tx_counts
                .entry(tenant.tenant_id)
                .or_insert_with(|| AtomicU32::new(0))
                .fetch_add(1, Ordering::AcqRel);
        }
        let read_ts = if ephemeral {
            let _sg = self.inner.snap_gate.read();
            let ts = self.inner.engine.visible_lsn();
            self.inner.mod_snap(tenant.tenant_id, ts, !ro, true);
            ts
        } else {
            // Caller (`begin`) already holds `snap_gate.read()` across `active_txns.insert`.
            let ts = self.inner.engine.visible_lsn();
            self.inner.mod_snap(tenant.tenant_id, ts, !ro, true);
            ts
        };
        let mut tx = Transaction::new_with_spill(
            tx_id,
            tenant.tenant_id,
            read_ts,
            iso,
            ro,
            Duration::from_millis(self.inner.cfg.lock_wait_timeout_ms),
            self.inner.cfg.write_buffer_spill_threshold_bytes,
            self.inner
                .cfg
                .spill_dir
                .as_ref()
                .map(std::path::PathBuf::from),
        );
        if ephemeral {
            let (inn, tid) = (self.inner.clone(), tenant.tenant_id);
            tx.auto_cleanup = Some(EphemeralCleanup {
                on_drop: Some(Box::new(move |held| {
                    inn.release_res(tid, tx_id, read_ts, &held, false, ro)
                })),
            });
        }
        Ok(tx)
    }

    fn next_eph_id(&self) -> TxId {
        Uuid::from_u64_pair(
            self.inner.ephemeral_prefix,
            self.inner.ephemeral_seq.fetch_add(1, Ordering::Relaxed),
        )
    }
    pub fn begin_ephemeral(
        &self,
        t: &TenantContext,
        iso: IsolationLevel,
        ro: bool,
    ) -> DbResult<Transaction> {
        self.init_tx(t, self.next_eph_id(), iso, ro, false, true)
    }
    pub fn begin_ephemeral_internal(
        &self,
        t: &TenantContext,
        iso: IsolationLevel,
        ro: bool,
    ) -> DbResult<Transaction> {
        self.init_tx(t, self.next_eph_id(), iso, ro, true, true)
    }
    pub fn begin(
        &self,
        t: &TenantContext,
        iso: IsolationLevel,
        ro: bool,
    ) -> DbResult<(TxToken, Lsn)> {
        if !ro && self.inner.engine.is_read_only() {
            return Err(DbError::ReadOnly);
        }
        // BUG-59a: serialize interactive tx registration against abort_tenant_txns snapshot under snap_gate.
        let _sg = self.inner.snap_gate.read();
        let tx = self.init_tx(t, Uuid::new_v4(), iso, ro, false, false)?;
        let (id, tid, rts, meta) = (tx.tx_id, tx.tenant_id, tx.read_ts, tx.meta.clone());
        self.inner
            .active_txns
            .insert(id, (tid, meta, Arc::new(Mutex::new(tx))));
        Ok((
            TxToken::new(
                self.inner.cell_id.clone(),
                self.inner.engine.writer_epoch(),
                id,
            ),
            rts,
        ))
    }

    fn lookup_active_tx(
        &self,
        tid: TenantId,
        tx_id: TxId,
        check_kill: bool,
    ) -> DbResult<Arc<Mutex<Transaction>>> {
        let (etid, meta, arc) = self
            .inner
            .active_txns
            .get(&tx_id)
            .ok_or_else(|| DbError::TransactionNotFound(tx_id.to_string()))?
            .value()
            .clone();
        if etid != tid {
            return Err(DbError::Forbidden(
                "cannot access transaction belonging to another tenant".into(),
            ));
        }
        if check_kill && meta.kill_requested.load(Ordering::Acquire) {
            return Err(DbError::TransactionNotFound(tx_id.to_string()));
        }
        Ok(arc)
    }

    pub async fn lock_tx(
        &self,
        tid: TenantId,
        tx_id: TxId,
    ) -> DbResult<OwnedMutexGuard<Transaction>> {
        let mut tx = self.lookup_active_tx(tid, tx_id, true)?.lock_owned().await;
        if tx.terminated || tx.meta.kill_requested.load(Ordering::Acquire) {
            return Err(DbError::TransactionNotFound(tx_id.to_string()));
        }
        tx.touch();
        Ok(tx)
    }
    pub async fn get_tx(&self, tid: TenantId, tx_id: TxId) -> DbResult<Arc<Mutex<Transaction>>> {
        let arc = self.lookup_active_tx(tid, tx_id, true)?;
        let mut tx = arc.lock().await;
        if tx.terminated || tx.meta.kill_requested.load(Ordering::Acquire) {
            return Err(DbError::TransactionNotFound(tx_id.to_string()));
        }
        tx.touch();
        drop(tx);
        Ok(arc)
    }
    pub async fn is_tx_read_only(&self, tid: TenantId, tx_id: TxId) -> DbResult<bool> {
        Ok(self.lock_tx(tid, tx_id).await?.read_only)
    }
    pub async fn lookup_idempotency(&self, tid: TenantId, key: &str) -> DbResult<Option<Bytes>> {
        Ok(self
            .lookup_idempotency_with_lsn(tid, key)
            .await?
            .map(|(b, _)| b))
    }
    pub async fn lookup_idempotency_with_lsn(
        &self,
        tid: TenantId,
        key: &str,
    ) -> DbResult<Option<(Bytes, Lsn)>> {
        // BUG-110: pin a read snapshot across the storage read so concurrent compaction cannot
        // advance `min_retained_gc_ts` past our read_ts mid-lookup.
        let snap = self.pin_read_snapshot();
        let Some((cts, raw)) = self
            .scoped_storage(tid)
            .get_with_ts(&encode_idem_key(tid, key), snap.read_ts())
            .await?
        else {
            return Ok(None);
        };
        drop(snap);
        if is_idem_value_expired(&raw, now_unix_ms()) {
            return Ok(None);
        }
        self.inner.engine.ensure_external_read_durable(cts).await?;
        Ok(Some((decode_idem_value(&raw).1, cts)))
    }

    pub async fn commit_ephemeral(
        &self,
        mut tx: Transaction,
        dur: Durability,
        idem: Option<(String, Bytes)>,
    ) -> DbResult<Lsn> {
        tx.auto_cleanup = None;
        let (tid, id, rts, max_rts, ro, held) = (
            tx.tenant_id,
            tx.tx_id,
            tx.read_ts,
            tx.max_observed_read_ts().max(tx.read_ts),
            tx.read_only,
            tx.drain_held_locks(),
        );
        let lg = LockReleaseGuard::new(&self.inner, id, held);
        let tg = TrackingReleaseGuard::new(&self.inner, tid, id, rts, false, ro);
        let payload = self.inner.prepare_payload(&mut tx, tid, ro, idem)?;
        drop(tx);
        self.inner
            .execute_payload(tid, max_rts, dur, payload, lg, tg)
            .await
    }

    pub fn rollback_ephemeral(&self, mut tx: Transaction) {
        tx.auto_cleanup = None;
        let held = tx.drain_held_locks();
        self.inner.release_res(
            tx.tenant_id,
            tx.tx_id,
            tx.read_ts,
            &held,
            false,
            tx.read_only,
        );
    }

    async fn terminate_tx_inner(
        inner: &Arc<TxnManagerInner>,
        arc: Arc<Mutex<Transaction>>,
        exp_tid: Option<TenantId>,
        commit: Option<(Durability, Option<(String, Bytes)>)>,
    ) -> DbResult<Option<Lsn>> {
        let mut tx = arc.lock().await;
        if tx.terminated {
            return Ok(None);
        }
        if let Some(et) = exp_tid
            && tx.tenant_id != et
        {
            return Err(DbError::Forbidden("tenant mismatch".into()));
        }
        if commit.is_some() && tx.meta.kill_requested.load(Ordering::Acquire) {
            return Ok(None);
        }
        tx.terminated = true;
        tx.meta.terminated.store(true, Ordering::Release);
        let (tid, id, rts, max_rts, ro, held) = (
            tx.tenant_id,
            tx.tx_id,
            tx.read_ts,
            tx.max_observed_read_ts().max(tx.read_ts),
            tx.read_only,
            tx.drain_held_locks(),
        );
        let lg = LockReleaseGuard::new(inner, id, held);
        let tg = TrackingReleaseGuard::new(inner, tid, id, rts, true, ro);
        let payload_res =
            commit.map(|(dur, idem)| (dur, inner.prepare_payload(&mut tx, tid, ro, idem)));
        tx.write_buffer.clear();
        drop(tx);
        match payload_res {
            Some((dur, Ok(p))) => inner
                .execute_payload(tid, max_rts, dur, p, lg, tg)
                .await
                .map(Some),
            Some((_, Err(e))) => Err(e),
            None => Ok(Some(rts)),
        }
    }

    pub async fn commit(
        &self,
        tid: TenantId,
        tx_id: TxId,
        dur: Durability,
        idem: Option<(String, Bytes)>,
    ) -> DbResult<Lsn> {
        let arc = self.lookup_active_tx(tid, tx_id, false)?;
        Self::terminate_tx_inner(&self.inner, arc, Some(tid), Some((dur, idem)))
            .await?
            .ok_or_else(|| DbError::TransactionNotFound(tx_id.to_string()))
    }
    pub async fn rollback(&self, tid: TenantId, tx_id: TxId) -> DbResult<()> {
        let arc = self.lookup_active_tx(tid, tx_id, false)?;
        Self::terminate_tx_inner(&self.inner, arc, Some(tid), None)
            .await?
            .ok_or_else(|| DbError::TransactionNotFound(tx_id.to_string()))?;
        Ok(())
    }
    pub async fn kill_tx(&self, tx_id: TxId) -> DbResult<bool> {
        let Some((_, meta, arc)) = self
            .inner
            .active_txns
            .get(&tx_id)
            .map(|e| e.value().clone())
        else {
            return Ok(false);
        };
        // BUG-57: SeqCst matches fence in lock_cancellable to eliminate lost wakeups.
        meta.kill_requested.store(true, Ordering::SeqCst);
        self.inner.lock_mgr.abort_waiters(tx_id);
        Ok(Self::terminate_tx_inner(&self.inner, arc, None, None)
            .await?
            .is_some())
    }
    pub async fn abort_tenant_txns(&self, tid: TenantId) {
        let targets: Vec<_> = {
            // BUG-59a: acquire snap_gate write lock so no concurrent begin() is mid-registration.
            let _sg = self.inner.snap_gate.write();
            self.inner
                .active_txns
                .iter()
                .filter(|e| e.value().0 == tid)
                .map(|e| (*e.key(), e.value().1.clone(), e.value().2.clone()))
                .collect()
        };
        for (id, meta, _) in &targets {
            meta.kill_requested.store(true, Ordering::SeqCst);
            self.inner.lock_mgr.abort_waiters(*id);
        }
        let mut js = tokio::task::JoinSet::new();
        for (_, _, arc) in targets {
            let inner = self.inner.clone();
            js.spawn(async move {
                let _ = Self::terminate_tx_inner(&inner, arc, None, None).await;
            });
        }
        while js.join_next().await.is_some() {}
    }

    async fn reap_expired(&self, ttl: Duration) {
        let (now, cands) = (
            Instant::now(),
            self.inner
                .active_txns
                .iter()
                .map(|e| (*e.key(), e.value().2.clone()))
                .collect::<Vec<_>>(),
        );
        for (id, arc) in cands {
            let exp = arc.try_lock().ok().and_then(|mut tx| {
                // BUG-57: also reap transactions whose kill_tx future was cancelled after setting kill_requested.
                let due = now.duration_since(tx.last_active) >= ttl
                    || tx.meta.kill_requested.load(Ordering::Acquire);
                (!tx.terminated && due).then(|| {
                    tx.terminated = true;
                    tx.meta.terminated.store(true, Ordering::Release);
                    tx.write_buffer.clear();
                    (
                        tx.tenant_id,
                        tx.read_ts,
                        tx.read_only,
                        tx.drain_held_locks(),
                    )
                })
            });
            if let Some((tid, rts, ro, held)) = exp {
                self.inner.release_res(tid, id, rts, &held, true, ro);
            }
        }
    }
}

pub struct ReadSnapshotGuard<'a> {
    mgr: &'a TxnManager,
    read_ts: Lsn,
    shard: usize,
}
impl ReadSnapshotGuard<'_> {
    #[inline]
    pub fn read_ts(&self) -> Lsn {
        self.read_ts
    }
}
impl Drop for ReadSnapshotGuard<'_> {
    fn drop(&mut self) {
        self.mgr.inner.ro_snapshots[self.shard]
            .bucket
            .lock()
            .remove(self.read_ts);
    }
}

enum TxCommitPayload {
    Stream(WriteOpStream),
    Batch(Vec<WriteOp>, Option<(String, Bytes)>),
}

struct LockReleaseGuard {
    lock_mgr: Arc<LockManager>,
    tx_id: TxId,
    held: Vec<Bytes>,
}
impl LockReleaseGuard {
    fn new(inner: &Arc<TxnManagerInner>, tx_id: TxId, held: Vec<Bytes>) -> Self {
        Self {
            lock_mgr: inner.lock_mgr.clone(),
            tx_id,
            held,
        }
    }
    fn release_now(&mut self) {
        if !self.held.is_empty() {
            let held = std::mem::take(&mut self.held);
            self.lock_mgr.release_all(self.tx_id, &held);
        }
    }
}
impl Drop for LockReleaseGuard {
    fn drop(&mut self) {
        self.release_now();
    }
}

struct TrackingReleaseGuard {
    inner: Arc<TxnManagerInner>,
    tid: TenantId,
    tx_id: TxId,
    read_ts: Lsn,
    interactive: bool,
    ro: bool,
}
impl TrackingReleaseGuard {
    fn new(
        inner: &Arc<TxnManagerInner>,
        tid: TenantId,
        tx_id: TxId,
        read_ts: Lsn,
        interactive: bool,
        ro: bool,
    ) -> Self {
        Self {
            inner: inner.clone(),
            tid,
            tx_id,
            read_ts,
            interactive,
            ro,
        }
    }
}
impl Drop for TrackingReleaseGuard {
    fn drop(&mut self) {
        self.inner.release_tracking(
            self.tid,
            self.tx_id,
            self.read_ts,
            self.interactive,
            self.ro,
        );
    }
}

pub struct EphemeralTxGuard<'a> {
    mgr: &'a TxnManager,
    tx: Option<Transaction>,
}
impl<'a> EphemeralTxGuard<'a> {
    pub fn new(mgr: &'a TxnManager, tx: Transaction) -> Self {
        Self { mgr, tx: Some(tx) }
    }
    pub async fn commit(mut self, dur: Durability, idem: Option<(String, Bytes)>) -> DbResult<Lsn> {
        self.mgr
            .commit_ephemeral(self.tx.take().unwrap(), dur, idem)
            .await
    }
    pub fn rollback(mut self) {
        if let Some(tx) = self.tx.take() {
            self.mgr.rollback_ephemeral(tx);
        }
    }
}
impl std::ops::Deref for EphemeralTxGuard<'_> {
    type Target = Transaction;
    fn deref(&self) -> &Transaction {
        self.tx.as_ref().unwrap()
    }
}
impl std::ops::DerefMut for EphemeralTxGuard<'_> {
    fn deref_mut(&mut self) -> &mut Transaction {
        self.tx.as_mut().unwrap()
    }
}
impl Drop for EphemeralTxGuard<'_> {
    fn drop(&mut self) {
        if let Some(tx) = self.tx.take() {
            self.mgr.rollback_ephemeral(tx);
        }
    }
}
