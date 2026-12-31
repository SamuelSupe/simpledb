use crate::lock_manager::LockManager;
use crate::mvcc::{ActiveTxnMeta, EphemeralCleanup, Transaction};
use bytes::Bytes;
use dashmap::DashMap;
use parking_lot::{Mutex as SyncMutex, RwLock as SyncRwLock};
use serde::Serialize;
use simpledb_common::codec::{TX_RECEIPT_TTL_MS, decode_idem_value, encode_idem_key, encode_idem_value, is_idem_value_expired, tx_receipt_idem_key};
use simpledb_common::config::TxnConfig;
use simpledb_common::{DEFAULT_TENANT_ID, DbError, DbResult, Durability, IsolationLevel, Lsn, TenantContext, TenantId, TxId, TxToken, now_unix_ms};
use simpledb_storage::{ElrReleaseFn, StorageEngine, TenantScopedStorage, WriteOp, WriteOpStream};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, OwnedMutexGuard, OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock};
use uuid::Uuid;
const SNAP_SHARDS: usize = 64;
const QUOTA_SHARDS: usize = SNAP_SHARDS;
const BYPASS_QUOTA_BIT: usize = SNAP_SHARDS;
const QUOTA_LEASE_CHUNK: u32 = 16;
const MAX_CACHED_IDLE_TENANT_SLOTS: usize = 64;
const MAX_FENCED_TXS: usize = 16_384;
const FENCED_TX_TTL: Duration = Duration::from_secs(3600);
type ActiveTxEntry = (TenantId, Arc<ActiveTxnMeta>, Arc<Mutex<Transaction>>);
static NEXT_SNAP_SHARD: AtomicUsize = AtomicUsize::new(0);
thread_local! { static TLS_SNAP_SHARD: usize = NEXT_SNAP_SHARD.fetch_add(1, Ordering::Relaxed) & (SNAP_SHARDS - 1); }
#[inline]
fn tls_snap_shard() -> usize { TLS_SNAP_SHARD.with(|&s| s) }
#[inline]
fn dec_atomic(c: &AtomicU32) { let _ = c.try_update(Ordering::AcqRel, Ordering::Acquire, |v| v.checked_sub(1)); }
#[inline]
fn min_opt(a: Option<Lsn>, b: Option<Lsn>) -> Option<Lsn> { match (a, b) { (Some(x), Some(y)) => Some(x.min(y)), (x, y) => x.or(y) } }
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxReceiptStatus { Committed(Lsn), Expired, NotFound }
#[derive(Default)]
struct SnapBucket { fast_ts: Lsn, fast_cnt: usize, overflow: BTreeMap<Lsn, usize> }
impl SnapBucket {
    #[inline]
    fn upd(&mut self, ts: Lsn, add: bool) {
        if add {
            if self.fast_cnt == 0 { (self.fast_ts, self.fast_cnt) = (ts, 1); } else if self.fast_ts == ts { self.fast_cnt += 1; } else { *self.overflow.entry(ts).or_insert(0) += 1; }
        } else if self.fast_cnt > 0 && self.fast_ts == ts { self.fast_cnt -= 1; } else if let Some(c) = self.overflow.get_mut(&ts) {
            if *c <= 1 { self.overflow.remove(&ts); } else { *c -= 1; }
        }
    }
    #[inline]
    fn min_ts(&self) -> Option<Lsn> { let fast = (self.fast_cnt > 0).then_some(self.fast_ts); min_opt(fast, self.overflow.keys().next().copied()) }
}
#[derive(Default)]
struct ShardSnaps { ro: SnapBucket, rw: SnapBucket }
#[repr(align(64))]
#[derive(Default)]
struct SnapShard {
    gate: SyncRwLock<()>,
    snaps: SyncMutex<ShardSnaps>,
}
#[repr(align(64))]
#[derive(Default)]
struct QuotaShard {
    tx_cnt: AtomicU32,
    tx_reserve: AtomicU32,
    rw_tx_cnt: AtomicU32,
    rw_snap: SyncMutex<SnapBucket>,
}
#[repr(align(64))]
struct TenantQuotaSlot {
    /// Total quota units currently leased across active non-bypass txns and parked shard reserves.
    leased: AtomicU32,
    /// Last observed `max_active_txns` for detecting dynamic quota shrinks and gating reserve parking.
    quota_seen: AtomicU32,
    /// Threads currently between borrowing a multi-unit chunk (`> 1`) from `leased` and depositing
    /// the excess `taken - 1` into their shard's `tx_reserve`. Zero on fast path and `chunk == 1`.
    borrowing: AtomicU32,
    /// Second-chance clock bit for periodic idle-slot eviction.
    recently_used: AtomicBool,
    /// Set by `remove_tenant` when active txns prevent immediate eviction, triggering eviction on drain.
    evict_on_drain: AtomicBool,
    shards: [QuotaShard; QUOTA_SHARDS],
}
impl TenantQuotaSlot {
    fn new() -> Self {
        Self {
            leased: AtomicU32::new(0),
            quota_seen: AtomicU32::new(0),
            borrowing: AtomicU32::new(0),
            recently_used: AtomicBool::new(true),
            evict_on_drain: AtomicBool::new(false),
            shards: std::array::from_fn(|_| QuotaShard::default()),
        }
    }
    #[inline]
    fn active_count(&self, rw: bool) -> u32 {
        self.shards
            .iter()
            .map(|s| (if rw { &s.rw_tx_cnt } else { &s.tx_cnt }).load(Ordering::Acquire))
            .sum()
    }
    #[inline]
    fn total_tx_count(&self) -> u32 {
        self.active_count(false)
    }
    #[inline]
    fn shard_is_empty(&self, shard: usize) -> bool {
        self.shards[shard].tx_cnt.load(Ordering::Acquire) == 0
    }
    #[inline]
    fn mod_rw_snap(&self, ts: Lsn, add: bool, shard: usize) {
        self.shards[shard].rw_snap.lock().upd(ts, add);
    }
    fn reclaim_reserves(&self) -> u32 {
        let mut reclaimed = 0u32;
        for s in &self.shards {
            let r = s.tx_reserve.swap(0, Ordering::AcqRel);
            reclaimed = reclaimed.saturating_add(r);
        }
        if reclaimed > 0 {
            let _ = self.leased.try_update(Ordering::AcqRel, Ordering::Acquire, |v| {
                Some(v.saturating_sub(reclaimed))
            });
        }
        reclaimed
    }
    fn acquire(&self, quota: u32, ro: bool, bypass: bool, shard: usize) -> bool {
        let sh = &self.shards[shard];
        if bypass {
            sh.tx_cnt.fetch_add(1, Ordering::AcqRel);
            if !ro {
                sh.rw_tx_cnt.fetch_add(1, Ordering::AcqRel);
            }
            return true;
        }
        let seen = self.quota_seen.load(Ordering::Acquire);
        let shrunk = quota < seen;
        if shrunk {
            self.quota_seen.fetch_min(quota, Ordering::AcqRel);
            self.reclaim_reserves();
        } else if quota > seen {
            self.quota_seen.fetch_max(quota, Ordering::AcqRel);
        }
        if quota == 0 {
            if self.leased.load(Ordering::Acquire) > 0 {
                self.reclaim_reserves();
            }
            return false;
        }
        let local_ok = !shrunk
            && self.leased.load(Ordering::Acquire) <= quota
            && sh
                .tx_reserve
                .try_update(Ordering::AcqRel, Ordering::Acquire, |r| r.checked_sub(1))
                .is_ok();
        if !local_ok {
            let chunk = (quota / (QUOTA_SHARDS as u32)).clamp(1, QUOTA_LEASE_CHUNK);
            let borrow = |take_chunk: u32| {
                self.leased.try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                    let avail = quota.saturating_sub(cur);
                    (avail > 0).then(|| cur + avail.min(take_chunk))
                })
            };
            let acquired = if chunk > 1 {
                self.borrowing.fetch_add(1, Ordering::AcqRel);
                let res = borrow(chunk);
                if let Ok(prev) = res {
                    let taken = quota.saturating_sub(prev).min(chunk);
                    if taken > 1 {
                        sh.tx_reserve.fetch_add(taken - 1, Ordering::AcqRel);
                    }
                    self.borrowing.fetch_sub(1, Ordering::Release);
                    true
                } else {
                    self.borrowing.fetch_sub(1, Ordering::Release);
                    false
                }
            } else {
                borrow(1).is_ok()
            };
            if !acquired {
                let mut got = false;
                for attempt in 0..64u32 {
                    self.reclaim_reserves();
                    if borrow(1).is_ok() {
                        got = true;
                        break;
                    }
                    if self.borrowing.load(Ordering::Acquire) == 0 {
                        if self.reclaim_reserves() > 0 && borrow(1).is_ok() {
                            got = true;
                        }
                        break;
                    }
                    if attempt < 8 {
                        std::hint::spin_loop();
                    } else {
                        std::thread::yield_now();
                    }
                }
                if !got {
                    return false;
                }
            }
        }
        sh.tx_cnt.fetch_add(1, Ordering::AcqRel);
        if !ro {
            sh.rw_tx_cnt.fetch_add(1, Ordering::AcqRel);
        }
        true
    }
    fn release(&self, shard: usize, ro: bool, bypass: bool) {
        let sh = &self.shards[shard];
        if !ro {
            dec_atomic(&sh.rw_tx_cnt);
        }
        dec_atomic(&sh.tx_cnt);
        if !bypass {
            let can_park = !self.evict_on_drain.load(Ordering::Acquire)
                && self.leased.load(Ordering::Acquire) <= self.quota_seen.load(Ordering::Acquire);
            if !can_park
                || sh
                    .tx_reserve
                    .try_update(Ordering::AcqRel, Ordering::Acquire, |r| {
                        (r < QUOTA_LEASE_CHUNK).then_some(r + 1)
                    })
                    .is_err()
            {
                dec_atomic(&self.leased);
            }
        }
    }
    fn is_idle_for_eviction(&self, require_cold: bool) -> bool {
        if require_cold && self.recently_used.load(Ordering::Acquire) {
            return false;
        }
        self.total_tx_count() == 0
    }
}
enum QuotaSlotHandle<'a> {
    Borrowed(&'a TenantQuotaSlot),
    Owned(Arc<TenantQuotaSlot>),
}
impl std::ops::Deref for QuotaSlotHandle<'_> {
    type Target = TenantQuotaSlot;
    #[inline]
    fn deref(&self) -> &TenantQuotaSlot {
        match self {
            Self::Borrowed(s) => s,
            Self::Owned(s) => s,
        }
    }
}
#[derive(Clone, Copy)]
pub(crate) struct TxTrack(pub TenantId, pub TxId, pub Lsn, pub bool, pub bool, pub usize);
#[derive(Debug, Clone, Serialize)]
pub struct ActiveTxnInfo {
    pub tx_id: TxId, pub tenant_id: TenantId, pub read_ts: Lsn, pub isolation: IsolationLevel,
    pub read_only: bool, pub held_locks: usize, pub staged_writes: usize, pub age_ms: u64, pub idle_ms: u64,
}
pub(crate) struct TxnManagerInner {
    cell_id: String, cfg: TxnConfig, engine: Arc<dyn StorageEngine>, lock_mgr: Arc<LockManager>,
    active_txns: DashMap<TxId, ActiveTxEntry>,
    default_quota: TenantQuotaSlot,
    tenant_quotas: DashMap<TenantId, Arc<TenantQuotaSlot>>,
    tenant_slot_count: AtomicUsize,
    tenant_write_gates: DashMap<TenantId, Arc<RwLock<()>>>,
    snap_gate: SyncRwLock<()>, snap_shards: [SnapShard; SNAP_SHARDS],
    ephemeral_prefix: u64, ephemeral_seq: AtomicU64, fenced_txs: DashMap<TxId, Instant>,
}
macro_rules! mgr_fns {
    ($s:ident;) => {}; ($s:ident; $v:vis fn $n:ident($($a:ident: $t:ty),*) $(-> $r:ty)? => $b:expr; $($rest:tt)*) => {
        #[allow(clippy::possible_missing_else)] $v fn $n(&$s $(, $a: $t)*) $(-> $r)? { $b }
        mgr_fns!($s; $($rest)*);
    }; ($s:ident; $v:vis async fn $n:ident($($a:ident: $t:ty),*) -> $r:ty => $b:expr; $($rest:tt)*) => {
        $v async fn $n(&$s $(, $a: $t)*) -> $r { $b }
        mgr_fns!($s; $($rest)*);
    };
}
type CommitOpt = Option<(Durability, DbResult<TxCommitPayload>)>;

impl TxnManagerInner {
    mgr_fns! { self;
        fn scoped_storage(tid: TenantId) -> TenantScopedStorage => TenantScopedStorage::new(self.engine.clone(), tid);
        fn encode_idem_op(tid: TenantId, ik: &str, body: &Bytes) -> (Bytes, Bytes) => { let exp = if self.cfg.idempotency_ttl_secs > 0 { now_unix_ms().saturating_add(self.cfg.idempotency_ttl_secs.saturating_mul(1_000)) } else { 0 }; (encode_idem_key(tid, ik), encode_idem_value(exp, body)) };
        fn tx_receipt_ttl_ms() -> u64 => if self.cfg.idempotency_ttl_secs > 0 { self.cfg.idempotency_ttl_secs.saturating_mul(1_000) } else { TX_RECEIPT_TTL_MS };
        fn encode_tx_receipt_op(tid: TenantId, tx_id: &str) -> (Bytes, Bytes) => { let exp = now_unix_ms().saturating_add(self.tx_receipt_ttl_ms()); (encode_idem_key(tid, &tx_receipt_idem_key(tx_id)), encode_idem_value(exp, b"OK")) };
        pub(crate) fn is_tx_fenced(tx_id: TxId) -> bool => (!self.fenced_txs.is_empty() && self.fenced_txs.contains_key(&tx_id)) || self.lock_mgr.is_tx_fenced(tx_id);
        pub(crate) fn release_res(t: TxTrack, held: &[Bytes]) => { if !held.is_empty() || self.lock_mgr.has_distributed() { self.lock_mgr.release_tx_all(t.1, held); } self.release_tracking(t); };
        pub(crate) async fn release_res_async(t: TxTrack, held: &[Bytes]) -> () => { if !held.is_empty() || self.lock_mgr.has_distributed() { self.lock_mgr.release_tx_all_async(t.1, held).await; } self.release_tracking(t); };
        fn tenant_count(tid: TenantId, rw: bool) -> u32 => if tid == DEFAULT_TENANT_ID { self.default_quota.active_count(rw) } else { self.tenant_quotas.get(&tid).map_or(0, |s| s.active_count(rw)) };
        fn mod_global_snap(ts: Lsn, is_rw: bool, add: bool, shard: usize) => { let mut g = self.snap_shards[shard].snaps.lock(); if is_rw { g.rw.upd(ts, add); } else { g.ro.upd(ts, add); } };
    }
    #[inline]
    fn get_tenant_slot(&self, tid: TenantId) -> Option<QuotaSlotHandle<'_>> {
        if tid == DEFAULT_TENANT_ID {
            Some(QuotaSlotHandle::Borrowed(&self.default_quota))
        } else {
            self.tenant_quotas
                .get(&tid)
                .map(|s| QuotaSlotHandle::Owned(Arc::clone(s.value())))
        }
    }
    fn get_or_create_non_default_slot(&self, tid: TenantId) -> Arc<TenantQuotaSlot> {
        let slot = if let Some(s) = self.tenant_quotas.get(&tid) {
            Arc::clone(s.value())
        } else {
            self.tenant_quotas
                .entry(tid)
                .or_insert_with(|| {
                    self.tenant_slot_count.fetch_add(1, Ordering::AcqRel);
                    Arc::new(TenantQuotaSlot::new())
                })
                .clone()
        };
        if slot.evict_on_drain.load(Ordering::Relaxed) {
            slot.evict_on_drain.store(false, Ordering::Release);
        }
        if !slot.recently_used.load(Ordering::Relaxed) {
            slot.recently_used.store(true, Ordering::Release);
        }
        slot
    }
    #[inline]
    fn get_or_create_tenant_slot(&self, tid: TenantId) -> QuotaSlotHandle<'_> {
        if tid == DEFAULT_TENANT_ID {
            QuotaSlotHandle::Borrowed(&self.default_quota)
        } else {
            QuotaSlotHandle::Owned(self.get_or_create_non_default_slot(tid))
        }
    }
    fn try_evict_tenant_slot(&self, tid: TenantId, require_cold: bool) -> bool {
        if tid == DEFAULT_TENANT_ID {
            return false;
        }
        let removed = self.tenant_quotas.remove_if(&tid, |_, slot| {
            if Arc::strong_count(slot) != 1 {
                return false;
            }
            // Synchronize with `Arc::drop` (Release) from the last concurrent accessor so all
            // prior shard counter decrements are visible before checking `is_idle_for_eviction`.
            std::sync::atomic::fence(Ordering::Acquire);
            slot.is_idle_for_eviction(require_cold)
        });
        if removed.is_some() {
            self.tenant_slot_count.fetch_sub(1, Ordering::AcqRel);
            true
        } else {
            false
        }
    }
    fn reap_idle_tenant_slots(&self) {
        let mut evict_candidates = Vec::new();
        for entry in self.tenant_quotas.iter() {
            let slot = entry.value();
            if Arc::strong_count(slot) == 1 {
                std::sync::atomic::fence(Ordering::Acquire);
                if slot.total_tx_count() == 0 {
                    let marked_evict = slot.evict_on_drain.load(Ordering::Acquire);
                    if marked_evict || !slot.recently_used.swap(false, Ordering::AcqRel) {
                        evict_candidates.push((*entry.key(), !marked_evict));
                    } else {
                        // First idle tick: reclaim parked reserves while giving one grace tick.
                        slot.reclaim_reserves();
                    }
                }
            }
        }
        for (tid, require_cold) in evict_candidates {
            self.try_evict_tenant_slot(tid, require_cold);
        }
    }
    pub(crate) fn release_tracking(&self, t: TxTrack) {
        let TxTrack(tid, tx_id, rts, inter, ro, raw_sh) = t;
        let (sh, bypass) = (raw_sh & (SNAP_SHARDS - 1), raw_sh & BYPASS_QUOTA_BIT != 0);
        if !inter || self.active_txns.remove(&tx_id).is_some() {
            self.mod_global_snap(rts, !ro, false, sh);
            let should_evict = if let Some(slot) = self.get_tenant_slot(tid) {
                if !ro {
                    slot.mod_rw_snap(rts, false, sh);
                }
                slot.release(sh, ro, bypass);
                tid != DEFAULT_TENANT_ID
                    && (slot.evict_on_drain.load(Ordering::Acquire)
                        || self.tenant_slot_count.load(Ordering::Relaxed)
                            > MAX_CACHED_IDLE_TENANT_SLOTS)
                    && slot.shard_is_empty(sh)
            } else {
                false
            };
            if should_evict {
                self.try_evict_tenant_slot(tid, false);
            }
        }
    }
    fn acquire_quota(
        &self,
        t: &TenantContext,
        ro: bool,
        bypass: bool,
        shard: usize,
    ) -> DbResult<QuotaSlotHandle<'_>> {
        let (tid, quota) = (t.tenant_id, t.quota.max_active_txns);
        let over = || {
            DbError::RateLimited(format!(
                "tenant '{}' active transaction limit ({quota}) exceeded",
                t.tenant_slug
            ))
        };
        if !bypass && quota == 0 {
            let existed = if let Some(slot) = self.get_tenant_slot(tid) {
                let _ = slot.acquire(0, ro, false, shard);
                true
            } else {
                false
            };
            if existed && tid != DEFAULT_TENANT_ID {
                self.try_evict_tenant_slot(tid, false);
            }
            return Err(over());
        }
        let slot = self.get_or_create_tenant_slot(tid);
        if !slot.acquire(quota, ro, bypass, shard) {
            let should_evict = tid != DEFAULT_TENANT_ID
                && (slot.evict_on_drain.load(Ordering::Acquire)
                    || self.tenant_slot_count.load(Ordering::Relaxed)
                        > MAX_CACHED_IDLE_TENANT_SLOTS);
            drop(slot);
            if should_evict {
                self.try_evict_tenant_slot(tid, false);
            }
            return Err(over());
        }
        Ok(slot)
    }
    async fn prepare_commit(
        self: &Arc<Self>, tx: &mut Transaction, interactive: bool, commit: Option<(Durability, Option<(String, Bytes)>)>,
    ) -> (TxTrack, Lsn, HashMap<Bytes, Lsn>, LockGuard, TrackGuard, CommitOpt) {
        let (t, max_rts) = (tx.track(interactive), tx.max_observed_read_ts().max(tx.read_ts));
        let baselines = tx.take_write_baselines();
        let lg = LockGuard::new(self.lock_mgr.clone(), t.1, tx.drain_held_locks());
        let tg = TrackGuard(self.clone(), t);
        let receipt = tx.commit_receipt_id.take();
        let absent = tx.insert_absent.take();
        let absent_batch = std::mem::take(&mut tx.insert_absent_batch);
        let pres = match commit {
            None => None,
            Some((dur, idem)) => {
                let has_w = !tx.write_buffer.is_empty();
                // A write can match zero rows. Its advertised status must still be
                // committed atomically with the result, even without any row ops.
                let writable = !t.4 && (has_w || !self.engine.is_read_only());
                let eff = writable.then_some(idem).flatten();
                let eff_receipt = writable.then_some(receipt).flatten();
                if (absent.is_some() || absent_batch) && (interactive || eff.is_some() || eff_receipt.is_none()) {
                    Some((dur, Err(DbError::WriterFenced)))
                } else {
                    let p = if has_w && tx.write_buffer.is_spilled() && absent.is_none() && !absent_batch {
                        let mut stg = match eff {
                            Some((ik, body)) => {
                                let (k, v) = self.encode_idem_op(t.0, &ik, &body);
                                Some(tx.write_buffer.insert_async(k, Some(v)).await)
                            }
                            None => None,
                        };
                        if stg.as_ref().is_none_or(Result::is_ok) && let Some(rid) = eff_receipt {
                            let (k, v) = self.encode_tx_receipt_op(t.0, &rid);
                            stg = Some(tx.write_buffer.insert_async(k, Some(v)).await);
                        }
                        stg.transpose().map(|_| TxCommitPayload::Stream(tx.take_write_op_stream()))
                    } else {
                        tx.write_buffer.into_write_ops_async().await.map(|mut ops| {
                            if let Some(rid) = eff_receipt {
                                let (key, value) = self.encode_tx_receipt_op(t.0, &rid); ops.push(WriteOp::Put { key, value });
                            }
                            match absent {
                                Some(key) => TxCommitPayload::InsertIfAbsent(ops, key),
                                None if absent_batch => TxCommitPayload::BatchInsertIfAbsent(ops),
                                None => TxCommitPayload::Batch(ops, eff),
                            }
                        })
                    };
                    Some((dur, p))
                }
            }
        };
        (t, max_rts, baselines, lg, tg, pres)
    }
    // BUG-59c: ELR releases local locks on ordering; `_tg` keeps RW counts & snapshots pinned to WAL.
    // CD-05: `RemoteReleaseGuard` guarantees remote distributed row locks are STILL released on
    // `Drop` if this commit future is cancelled after `on_ord()` empties `lg.keys`.
    async fn execute_payload(
        &self, tid: TenantId, max_rts: Lsn, dur: Durability, payload: TxCommitPayload, baselines: HashMap<Bytes, Lsn>, guards: (LockGuard, TrackGuard),
    ) -> DbResult<Lsn> {
        let (mut lg, _tg) = guards;
        let tx_id = lg.tx_id;
        let mut remote_guard = self.lock_mgr.has_distributed().then(|| {
            lg.defer_remote = true;
            RemoteReleaseGuard {
                mgr: self.lock_mgr.clone(),
                tx_id,
                keys: lg.keys.clone(),
                armed: true,
            }
        });
        if self.is_tx_fenced(tx_id) {
            lg.release_now();
            if let Some(mut rg) = remote_guard.take() {
                let ks = rg.keys.clone();
                self.lock_mgr.release_remote_tx_async(tx_id, &ks).await;
                rg.armed = false;
            }
            return Err(DbError::WriterFenced);
        }
        let on_ord: ElrReleaseFn = Box::new(move || lg.release_now());
        let run = async {
            match payload {
                TxCommitPayload::Stream(s) => { self.scoped_storage(tid).commit_stream_elr(s, dur, Some(on_ord)).await }
                TxCommitPayload::InsertIfAbsent(ops, key) => {
                    let result = self.scoped_storage(tid).commit_insert_if_absent(ops, dur, key).await;
                    on_ord();
                    result
                }
                TxCommitPayload::BatchInsertIfAbsent(ops) => {
                    let result = self.scoped_storage(tid).commit_batch_insert_if_absent(ops, dur).await;
                    on_ord();
                    result
                }
                TxCommitPayload::Batch(mut ops, idem) => {
                    if ops.is_empty() && idem.is_none() { on_ord(); self.engine.ensure_external_read_durable(max_rts).await?; return Ok(max_rts); }
                    if let Some((ik, payload)) = idem {
                        let (key, value) = self.encode_idem_op(tid, &ik, &payload); ops.push(WriteOp::Put { key, value });
                    }
                    self.scoped_storage(tid).commit_ops_elr(ops, dur, Some(on_ord)).await
                }
            }
        };
        let res = if baselines.is_empty() {
            run.await
        } else {
            simpledb_storage::engine::COMMIT_KEY_BASELINES
                .scope(Arc::new(baselines), run)
                .await
        };
        if let Some(mut rg) = remote_guard.take() {
            let ks = rg.keys.clone();
            self.lock_mgr.release_remote_tx_async(tx_id, &ks).await;
            rg.armed = false;
        }
        res
    }
}

pub struct TxnManager { inner: Arc<TxnManagerInner> }
impl TxnManager {
    pub fn new(cell_id: impl Into<String>, cfg: TxnConfig, engine: Arc<dyn StorageEngine>) -> Arc<Self> {
        let dir = cfg.spill_dir.as_deref().map(std::path::Path::new); let cleaned = crate::write_buf::cleanup_orphan_spill_files(dir);
        if cleaned > 0 { tracing::info!(cleaned, "removed orphaned transaction spill files on startup"); }
        let lock_mgr = if engine.has_distributed_row_locks() {
            Arc::new(LockManager::with_distributed(Arc::new(
                crate::lock_manager::StorageEngineLockClient::new(engine.clone()),
            )))
        } else {
            Arc::new(LockManager::new())
        };
        let inner = Arc::new(TxnManagerInner {
            cell_id: cell_id.into(), cfg: cfg.clone(), engine: engine.clone(), lock_mgr,
            active_txns: DashMap::new(),
            default_quota: TenantQuotaSlot::new(),
            tenant_quotas: DashMap::new(),
            tenant_slot_count: AtomicUsize::new(0),
            tenant_write_gates: DashMap::new(),
            snap_gate: SyncRwLock::new(()), snap_shards: std::array::from_fn(|_| SnapShard::default()),
            ephemeral_prefix: Uuid::new_v4().as_u64_pair().0, ephemeral_seq: AtomicU64::new(1),
            fenced_txs: DashMap::new(),
        }); let mgr = Arc::new(Self { inner });
        let (weak, bg, ttl) = (
            Arc::downgrade(&mgr),
            Arc::downgrade(&mgr),
            Duration::from_secs(cfg.interactive_tx_idle_ttl_secs.max(1)),
        );
        let tick = (ttl / 2).clamp(Duration::from_millis(200), Duration::from_secs(5));
        engine.set_snapshot_watermark(Arc::new(move || { weak.upgrade().map_or(u64::MAX, |m| m.min_active_snapshot_lsn()) }));
        tokio::spawn(async move {
            let mut tk = tokio::time::interval_at(tokio::time::Instant::now() + tick, tick);
            tk.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop { tk.tick().await; let Some(m) = bg.upgrade() else { break; }; m.reap_expired(ttl).await; }
        }); mgr
    }
    fn check_live(tx: &mut Transaction, tx_id: TxId) -> DbResult<()> {
        if tx.is_lease_lost() { return Err(DbError::WriterFenced); }
        if tx.terminated || tx.is_killed() { return Err(DbError::TransactionNotFound(tx_id.to_string())); }
        tx.touch(); Ok(())
    }
    /// CD-04: Fence and abort a transaction whose distributed row lock lease was lost or evicted
    /// on a Data-group leader, rejecting all subsequent operations and commits with `WriterFenced`.
    pub fn abort_lost_lease(&self, tx_id: TxId) {
        let now = Instant::now();
        if self.inner.fenced_txs.len() >= MAX_FENCED_TXS {
            self.inner
                .fenced_txs
                .retain(|_, ts| now.saturating_duration_since(*ts) < FENCED_TX_TTL);
            if self.inner.fenced_txs.len() >= MAX_FENCED_TXS {
                let victims: Vec<TxId> = self
                    .inner
                    .fenced_txs
                    .iter()
                    .take(MAX_FENCED_TXS / 4)
                    .map(|e| *e.key())
                    .collect();
                for v in victims {
                    self.inner.fenced_txs.remove(&v);
                }
            }
        }
        self.inner.fenced_txs.insert(tx_id, now);
        self.inner.lock_mgr.mark_tx_fenced(tx_id);
        if let Some((_, meta, arc)) = self.inner.active_txns.get(&tx_id).map(|e| e.value().clone()) {
            meta.lease_lost.store(true, Ordering::SeqCst);
            self.signal_kill(tx_id, &meta);
            let inner = self.inner.clone();
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    let _ = Self::terminate_tx_inner(&inner, arc, None, None).await;
                });
            }
        }
    }
    pub fn is_tx_fenced(&self, tx_id: TxId) -> bool {
        self.inner.is_tx_fenced(tx_id)
    }
    mgr_fns! { self;
        fn wgate(tid: TenantId) -> Arc<RwLock<()>> => self.inner.tenant_write_gates.entry(tid).or_insert_with(|| Arc::new(RwLock::new(()))).clone();
        fn next_eph_id() -> TxId => Uuid::from_u64_pair(self.inner.ephemeral_prefix, self.inner.ephemeral_seq.fetch_add(1, Ordering::Relaxed));
        fn signal_kill(tx_id: TxId, meta: &ActiveTxnMeta) => { meta.kill_requested.store(true, Ordering::SeqCst); self.inner.lock_mgr.abort_waiters(tx_id); };
        fn min_over_shards(include_ro: bool, f: impl Fn(&ShardSnaps) -> Option<Lsn>) -> Lsn => {
            let vis = self.inner.engine.visible_lsn();
            let fb = if include_ro {
                let dur = self.inner.engine.durable_lsn();
                self.inner.engine.readable_lsn().map_or(vis.min(dur), |rd| vis.min(rd).min(dur))
            } else {
                vis
            };
            let mut min_ts = fb;
            for s in &self.inner.snap_shards {
                let _g = s.gate.write();
                if let Some(ts) = f(&s.snaps.lock()) {
                    min_ts = min_ts.min(ts);
                }
            }
            min_ts
        };
        fn pin_ro_with(f: impl FnOnce(&dyn StorageEngine) -> Option<Lsn>) -> Option<ReadSnapshotGuard<'_>> => { let shard = tls_snap_shard(); let s = &self.inner.snap_shards[shard]; let _sg = s.gate.read(); let read_ts = f(&*self.inner.engine)?; s.snaps.lock().ro.upd(read_ts, true); Some(ReadSnapshotGuard { mgr: self, read_ts, shard }) };
        fn lookup_active_tx(tid: TenantId, tx_id: TxId, chk_kill: bool) -> DbResult<Arc<Mutex<Transaction>>> => { let (etid, meta, arc) = self.inner.active_txns.get(&tx_id).ok_or_else(|| if self.inner.is_tx_fenced(tx_id) { DbError::WriterFenced } else { DbError::TransactionNotFound(tx_id.to_string()) })?.value().clone(); if etid != tid { return Err(DbError::Forbidden("cannot access transaction belonging to another tenant".into())); } if chk_kill && (meta.lease_lost.load(Ordering::Acquire) || self.inner.is_tx_fenced(tx_id)) { return Err(DbError::WriterFenced); } if chk_kill && meta.kill_requested.load(Ordering::Acquire) { return Err(DbError::TransactionNotFound(tx_id.to_string())); } Ok(arc) };
        async fn finish_tx(tid: TenantId, tx_id: TxId, commit: Option<(Durability, Option<(String, Bytes)>)>) -> DbResult<Lsn> => { let arc = self.lookup_active_tx(tid, tx_id, false)?; Self::terminate_tx_inner(&self.inner, arc, Some(tid), commit).await?.ok_or_else(|| DbError::TransactionNotFound(tx_id.to_string())) };
        fn init_tx(t: &TenantContext, id: TxId, iso: IsolationLevel, flags: (bool, bool, bool), lock_wait_timeout_ms: Option<u64>) -> DbResult<Transaction> => {
            let (ro, bypass, eph) = flags;
            if !ro && (self.inner.engine.is_read_only() || t.is_read_only()) { return Err(DbError::ReadOnly); }
            let (sh, tid) = (tls_snap_shard(), t.tenant_id);
            let slot = self.inner.acquire_quota(t, ro, bypass, sh)?;
            let rts = {
                let _sg = self.inner.snap_shards[sh].gate.read();
                let ts = self.inner.engine.visible_lsn();
                self.inner.mod_global_snap(ts, !ro, true, sh);
                if !ro {
                    slot.mod_rw_snap(ts, true, sh);
                }
                ts
            };
            drop(slot);
            let mut tx = Transaction::new_internal(
                id, tid, t.principal.clone(), rts, iso, ro,
                Duration::from_millis(self.inner.cfg.lock_wait_timeout_ms),
                self.inner.cfg.write_buffer_spill_threshold_bytes,
                self.inner.cfg.spill_dir.as_ref().map(std::path::PathBuf::from),
                !eph, sh | if bypass { BYPASS_QUOTA_BIT } else { 0 },
            );
            if lock_wait_timeout_ms.is_some() {
                tx.set_lock_wait_timeout_ms(lock_wait_timeout_ms);
            }
            if eph { tx.auto_cleanup = Some(EphemeralCleanup { inner: self.inner.clone() }); } else { tx.start_pin = self.inner.engine.transaction_pin(); }
            Ok(tx)
        };
        pub fn default_lock_wait_timeout_ms() -> u64 => self.inner.cfg.lock_wait_timeout_ms;
        pub fn effective_tx_receipt_ttl_ms() -> u64 => self.inner.tx_receipt_ttl_ms();
        pub fn engine() -> &Arc<dyn StorageEngine> => &self.inner.engine;
        pub fn lock_manager() -> &Arc<LockManager> => &self.inner.lock_mgr;
        pub fn scoped_storage(tid: TenantId) -> TenantScopedStorage => self.inner.scoped_storage(tid);
        pub fn active_txn_count() -> usize => self.inner.active_txns.len();
        pub fn active_tenant_txn_count(tid: TenantId) -> u32 => self.inner.tenant_count(tid, false);
        pub fn active_tenant_rw_txn_count(tid: TenantId) -> u32 => self.inner.tenant_count(tid, true);
        pub async fn acquire_tenant_write_gate(tid: TenantId) -> OwnedRwLockReadGuard<()> => self.wgate(tid).read_owned().await;
        pub async fn freeze_tenant_writes(tid: TenantId) -> OwnedRwLockWriteGuard<()> => self.wgate(tid).write_owned().await;
        pub fn min_active_snapshot_lsn() -> Lsn => self.min_over_shards(true, |s| min_opt(s.ro.min_ts(), s.rw.min_ts()));
        pub fn min_active_rw_snapshot_lsn() -> Lsn => self.min_over_shards(false, |s| s.rw.min_ts());
        pub fn min_active_rw_snapshot_lsn_for_tenant(tid: TenantId) -> Lsn => {
            let vis = self.inner.engine.visible_lsn();
            let Some(slot) = self.inner.get_tenant_slot(tid) else {
                return vis;
            };
            let mut min_ts = vis;
            for (snap_sh, quota_sh) in self.inner.snap_shards.iter().zip(slot.shards.iter()) {
                let _g = snap_sh.gate.write();
                if let Some(ts) = quota_sh.rw_snap.lock().min_ts() {
                    min_ts = min_ts.min(ts);
                }
            }
            min_ts
        };
        pub fn pin_read_snapshot() -> ReadSnapshotGuard<'_> => self.pin_ro_with(|e| Some(e.visible_lsn())).unwrap();
        pub fn pin_read_snapshot_owned() -> OwnedReadSnapshotGuard => { let shard = tls_snap_shard(); let s = &self.inner.snap_shards[shard]; let _sg = s.gate.read(); let read_ts = self.inner.engine.visible_lsn(); s.snaps.lock().ro.upd(read_ts, true); OwnedReadSnapshotGuard { inner: self.inner.clone(), read_ts, shard } };
        pub fn pin_readable_snapshot(min_lsn: Option<Lsn>) -> Option<ReadSnapshotGuard<'_>> => self.pin_ro_with(|e| e.readable_lsn().filter(|&ts| min_lsn.is_none_or(|m| ts >= m)));
        // BUG-59b: only evict idle/unpinned tenant entries so freeze_tenant_writes & RW snapshots stay intact.
        pub fn remove_tenant(tid: TenantId) => {
            if tid == DEFAULT_TENANT_ID {
                self.inner.default_quota.reclaim_reserves();
            } else {
                if let Some(slot) = self.inner.tenant_quotas.get(&tid) {
                    slot.evict_on_drain.store(true, Ordering::Release);
                    slot.reclaim_reserves();
                }
                self.inner.try_evict_tenant_slot(tid, false);
            }
            self.inner.tenant_write_gates.remove_if(&tid, |_, g| Arc::strong_count(g) == 1 && g.try_write().is_ok());
        };
        pub fn begin_ephemeral(t: &TenantContext, iso: IsolationLevel, ro: bool) -> DbResult<Transaction> => self.begin_ephemeral_with_lock_timeout(t, iso, ro, None);
        pub fn begin_ephemeral_with_lock_timeout(t: &TenantContext, iso: IsolationLevel, ro: bool, lock_wait_timeout_ms: Option<u64>) -> DbResult<Transaction> => self.init_tx(t, self.next_eph_id(), iso, (ro, false, true), lock_wait_timeout_ms);
        pub fn begin_ephemeral_internal(t: &TenantContext, iso: IsolationLevel, ro: bool) -> DbResult<Transaction> => self.begin_ephemeral_internal_with_lock_timeout(t, iso, ro, None);
        pub fn begin_ephemeral_internal_with_lock_timeout(t: &TenantContext, iso: IsolationLevel, ro: bool, lock_wait_timeout_ms: Option<u64>) -> DbResult<Transaction> => self.init_tx(t, self.next_eph_id(), iso, (ro, true, true), lock_wait_timeout_ms);
        // BUG-59a: serialize interactive tx registration against abort_tenant_txns under snap_gate.
        pub fn begin(t: &TenantContext, iso: IsolationLevel, ro: bool) -> DbResult<(TxToken, Lsn)> => self.begin_with_lock_timeout(t, iso, ro, None);
        pub fn begin_with_lock_timeout(t: &TenantContext, iso: IsolationLevel, ro: bool, lock_wait_timeout_ms: Option<u64>) -> DbResult<(TxToken, Lsn)> => { if !ro && self.inner.engine.is_read_only() { return Err(DbError::ReadOnly); } let _sg = self.inner.snap_gate.read(); let tx = self.init_tx(t, Uuid::new_v4(), iso, (ro, false, false), lock_wait_timeout_ms)?; let (id, tid, rts, meta) = (tx.tx_id, tx.tenant_id, tx.read_ts, tx.meta.clone().unwrap()); self.inner.active_txns.insert(id, (tid, meta, Arc::new(Mutex::new(tx)))); Ok((TxToken::new(self.inner.cell_id.clone(), self.inner.engine.writer_epoch(), id), rts)) };
        pub async fn set_tx_lock_wait_timeout_ms(tid: TenantId, tx_id: TxId, lock_wait_timeout_ms: Option<u64>) -> DbResult<()> => { let mut tx = self.lock_tx(tid, tx_id).await?; tx.set_lock_wait_timeout_ms(lock_wait_timeout_ms); Ok(()) };
        pub fn verify_tx_owner(tenant_id: TenantId, tx_id: TxId, principal: &str) -> DbResult<()> => { let Some(e) = self.inner.active_txns.get(&tx_id) else { return Ok(()); }; let (etid, meta, _) = e.value(); if *etid != tenant_id || meta.owner_principal != principal { return Err(DbError::Forbidden("cannot access transaction owned by another principal".into())); } Ok(()) };
        pub async fn lock_tx(tid: TenantId, tx_id: TxId) -> DbResult<OwnedMutexGuard<Transaction>> => { let mut tx = self.lookup_active_tx(tid, tx_id, true)?.lock_owned().await; Self::check_live(&mut tx, tx_id)?; Ok(tx) };
        pub async fn get_tx(tid: TenantId, tx_id: TxId) -> DbResult<Arc<Mutex<Transaction>>> => { let arc = self.lookup_active_tx(tid, tx_id, true)?; Self::check_live(&mut *arc.lock().await, tx_id)?; Ok(arc) };
        pub async fn is_tx_read_only(tid: TenantId, tx_id: TxId) -> DbResult<bool> => Ok(self.lock_tx(tid, tx_id).await?.read_only);
        pub async fn lookup_idempotency(tid: TenantId, key: &str) -> DbResult<Option<Bytes>> => Ok(self.lookup_idempotency_with_lsn(tid, key).await?.map(|(b, _)| b));
        // BUG-110: pin read snapshot across storage read so compaction cannot advance GC past read_ts.
        pub async fn lookup_idempotency_with_lsn(tid: TenantId, key: &str) -> DbResult<Option<(Bytes, Lsn)>> => { self.inner.engine.ensure_snapshot().await?; let snap = self.pin_read_snapshot(); let Some((cts, raw)) = self.scoped_storage(tid).get_with_ts(&encode_idem_key(tid, key), snap.read_ts()).await? else { return Ok(None); }; drop(snap); if is_idem_value_expired(&raw, now_unix_ms()) { return Ok(None); } self.inner.engine.ensure_external_read_durable(cts).await?; Ok(Some((decode_idem_value(&raw).1, cts))) };
        pub async fn lookup_tx_receipt(tid: TenantId, tx_id: &str) -> DbResult<TxReceiptStatus> => {
            self.inner.engine.ensure_snapshot().await?;
            let snap = self.pin_read_snapshot();
            let Some((cts, raw)) = self.scoped_storage(tid).get_with_ts(&encode_idem_key(tid, &tx_receipt_idem_key(tx_id)), snap.read_ts()).await? else {
                return Ok(TxReceiptStatus::NotFound);
            };
            drop(snap);
            self.inner.engine.ensure_external_read_durable(cts).await?;
            if is_idem_value_expired(&raw, now_unix_ms()) {
                return Ok(TxReceiptStatus::Expired);
            }
            Ok(TxReceiptStatus::Committed(cts))
        };
        pub async fn set_tx_receipt(tid: TenantId, tx_id: TxId, receipt_id: String) -> DbResult<()> => { let mut tx = self.lock_tx(tid, tx_id).await?; tx.set_commit_receipt(receipt_id); Ok(()) };
        pub async fn store_idempotency_receipt(tid: TenantId, key: &str, body: Bytes) -> DbResult<Lsn> => { let (key, value) = self.inner.encode_idem_op(tid, key, &body); self.scoped_storage(tid).commit_ops(vec![WriteOp::Put { key, value }], Durability::Sync).await };
        pub async fn commit_ephemeral(tx: Transaction, dur: Durability, idem: Option<(String, Bytes)>) -> DbResult<Lsn> => {
            let mut tx = tx;
            tx.auto_cleanup = None;
            if self.inner.is_tx_fenced(tx.tx_id) {
                let held = tx.drain_held_locks();
                self.inner.release_res_async(tx.track(false), &held).await;
                return Err(DbError::WriterFenced);
            }
            let changes = std::mem::take(&mut tx.session_changes);
            let (t, mr, baselines, lg, tg, pr) = self.inner.prepare_commit(&mut tx, false, Some((dur, idem))).await;
            drop(tx);
            let lsn = self.inner.execute_payload(t.0, mr, dur, pr.unwrap().1?, baselines, (lg, tg)).await?;
            changes.commit();
            Ok(lsn)
        };
        pub fn rollback_ephemeral(tx: Transaction) => { let mut tx = tx; tx.auto_cleanup = None; let held = tx.drain_held_locks(); self.inner.release_res(tx.track(false), &held); };
        pub async fn commit(tid: TenantId, tx_id: TxId, dur: Durability, idem: Option<(String, Bytes)>) -> DbResult<Lsn> => self.finish_tx(tid, tx_id, Some((dur, idem))).await;
        pub async fn rollback(tid: TenantId, tx_id: TxId) -> DbResult<()> => self.finish_tx(tid, tx_id, None).await.map(|_| ());
        pub async fn kill_tx(tx_id: TxId) -> DbResult<bool> => { let Some((_, meta, arc)) = self.inner.active_txns.get(&tx_id).map(|e| e.value().clone()) else { return Ok(false); }; self.signal_kill(tx_id, &meta); Ok(Self::terminate_tx_inner(&self.inner, arc, None, None).await?.is_some()) };
    }
    pub async fn list_active_txns(&self) -> Vec<ActiveTxnInfo> {
        let (now, now_ms) = (Instant::now(), now_unix_ms()); let entries: Vec<_> = self.inner.active_txns
            .iter().map(|e| (e.value().1.clone(), e.value().2.clone())).collect();
        let mut out = Vec::with_capacity(entries.len()); for (m, arc) in entries {
            if m.terminated.load(Ordering::Acquire) { continue; }
            let (held_locks, staged_writes, idle_ms) = match arc.try_lock() {
                Ok(t) if t.terminated => continue,
                Ok(t) => (t.held_locks.len(), t.write_buffer.len(), now.duration_since(t.last_active).as_millis() as u64), Err(_) => (
                    m.held_locks_hint.load(Ordering::Relaxed), m.staged_writes_hint.load(Ordering::Relaxed),
                    now_ms.saturating_sub(m.last_active_ms.load(Ordering::Acquire)),
                ),
            }; out.push(ActiveTxnInfo {
                tx_id: m.tx_id, tenant_id: m.tenant_id, read_ts: m.read_ts, isolation: m.isolation,
                read_only: m.read_only, held_locks, staged_writes, age_ms: now.duration_since(m.created_at).as_millis() as u64, idle_ms,
            });
        }
        out.sort_by_key(|t| std::cmp::Reverse(t.age_ms)); out
    }
    async fn terminate_tx_inner(
        inner: &Arc<TxnManagerInner>, arc: Arc<Mutex<Transaction>>, exp_tid: Option<TenantId>, commit: Option<(Durability, Option<(String, Bytes)>)>,
    ) -> DbResult<Option<Lsn>> {
        let mut tx = arc.lock().await;
        if commit.is_some() && (tx.is_lease_lost() || inner.is_tx_fenced(tx.tx_id)) {
            if !tx.terminated {
                tx.mark_terminated();
                let (t, _, _, mut lg, _tg, _) = inner.prepare_commit(&mut tx, true, None).await;
                tx.write_buffer.clear_async().await;
                drop(tx);
                let _ = t;
                lg.release_now_async().await;
            }
            return Err(DbError::WriterFenced);
        }
        if tx.terminated || (commit.is_some() && tx.is_killed()) { return Ok(None); }
        if exp_tid.is_some_and(|et| tx.tenant_id != et) { return Err(DbError::Forbidden("tenant mismatch".into())); }
        let pin = tx.start_pin.take();
        let changes = std::mem::take(&mut tx.session_changes);
        tx.mark_terminated(); let (t, max_rts, baselines, mut lg, tg, pres) = inner.prepare_commit(&mut tx, true, commit).await; tx.write_buffer.clear_async().await; drop(tx);
        match pres {
            Some((dur, Ok(p))) => {
                let f = inner.execute_payload(t.0, max_rts, dur, p, baselines, (lg, tg));
                let lsn = match pin {
                    Some(pin) => simpledb_storage::engine::COMMIT_PIN.scope(pin, f).await,
                    None => f.await,
                }?;
                changes.commit();
                Ok(Some(lsn))
            }
            Some((_, Err(e))) => {
                lg.release_now_async().await;
                Err(e)
            }
            None => {
                lg.release_now_async().await;
                Ok(Some(t.2))
            }
        }
    }
    pub async fn abort_tenant_txns(&self, tid: TenantId) {
        let targets: Vec<_> = {
            // BUG-59a: acquire snap_gate write lock so no concurrent begin() is mid-registration.
            let _sg = self.inner.snap_gate.write(); self.inner.active_txns.iter()
                .filter(|e| e.value().0 == tid).map(|e| (*e.key(), e.value().1.clone(), e.value().2.clone())).collect()
        }; targets.iter().for_each(|(id, meta, _)| self.signal_kill(*id, meta));
        let mut js = tokio::task::JoinSet::new(); for (_, _, arc) in targets {
            let inner = self.inner.clone(); js.spawn(async move { let _ = Self::terminate_tx_inner(&inner, arc, None, None).await; });
        }
        while js.join_next().await.is_some() {}
    }
    async fn reap_expired(&self, ttl: Duration) {
        let now = Instant::now(); let cands: Vec<_> = self.inner.active_txns.iter().map(|e| e.value().2.clone()).collect(); for arc in cands {
            let exp = arc.try_lock().ok().and_then(|mut tx| {
                // BUG-57: also reap killed txns whose kill_tx future was cancelled.
                let due = now.duration_since(tx.last_active) >= ttl || tx.is_killed();
                (!tx.terminated && due).then(|| { tx.mark_terminated(); tx.write_buffer.clear(); tx.session_changes = Default::default(); (tx.track(true), tx.drain_held_locks()) })
            }); if let Some((t, held)) = exp { self.inner.release_res_async(t, &held).await; }
        }
        self.inner.reap_idle_tenant_slots();
    }
}

pub struct ReadSnapshotGuard<'a> { mgr: &'a TxnManager, read_ts: Lsn, shard: usize }
impl ReadSnapshotGuard<'_> {
    #[inline]
    pub fn read_ts(&self) -> Lsn { self.read_ts }
}
impl Drop for ReadSnapshotGuard<'_> { fn drop(&mut self) { self.mgr.inner.snap_shards[self.shard].snaps.lock().ro.upd(self.read_ts, false); } }

pub struct OwnedReadSnapshotGuard { inner: Arc<TxnManagerInner>, read_ts: Lsn, shard: usize }
impl OwnedReadSnapshotGuard {
    #[inline]
    pub fn read_ts(&self) -> Lsn { self.read_ts }
}
impl Drop for OwnedReadSnapshotGuard { fn drop(&mut self) { self.inner.snap_shards[self.shard].snaps.lock().ro.upd(self.read_ts, false); } }

enum TxCommitPayload { Stream(WriteOpStream), Batch(Vec<WriteOp>, Option<(String, Bytes)>), InsertIfAbsent(Vec<WriteOp>, Bytes), BatchInsertIfAbsent(Vec<WriteOp>) }
struct LockGuard {
    mgr: Arc<LockManager>,
    tx_id: TxId,
    keys: Vec<Bytes>,
    defer_remote: bool,
    released: bool,
}
impl LockGuard {
    fn new(mgr: Arc<LockManager>, tx_id: TxId, keys: Vec<Bytes>) -> Self {
        Self { mgr, tx_id, keys, defer_remote: false, released: false }
    }
    fn release_now(&mut self) {
        if self.released {
            return;
        }
        self.released = true;
        let ks = std::mem::take(&mut self.keys);
        if self.defer_remote {
            if !ks.is_empty() {
                self.mgr.release_local_only(self.tx_id, &ks);
            }
        } else if !ks.is_empty() || self.mgr.has_distributed() {
            self.mgr.release_tx_all(self.tx_id, &ks);
        }
    }
    async fn release_now_async(&mut self) {
        if self.released {
            return;
        }
        self.released = true;
        let ks = std::mem::take(&mut self.keys);
        if !ks.is_empty() || self.mgr.has_distributed() {
            self.mgr.release_tx_all_async(self.tx_id, &ks).await;
        }
    }
}
impl Drop for LockGuard {
    fn drop(&mut self) {
        self.release_now();
    }
}
struct RemoteReleaseGuard {
    mgr: Arc<LockManager>,
    tx_id: TxId,
    keys: Vec<Bytes>,
    armed: bool,
}
impl Drop for RemoteReleaseGuard {
    fn drop(&mut self) {
        if self.armed {
            let ks = std::mem::take(&mut self.keys);
            self.mgr.dispatch_remote_release_tx(self.tx_id, ks);
        }
    }
}
struct TrackGuard(Arc<TxnManagerInner>, TxTrack);
impl Drop for TrackGuard { fn drop(&mut self) { self.0.release_tracking(self.1); } }

pub struct EphemeralTxGuard<'a> { mgr: &'a TxnManager, tx: Option<Transaction> }
impl<'a> EphemeralTxGuard<'a> {
    pub fn new(mgr: &'a TxnManager, tx: Transaction) -> Self { Self { mgr, tx: Some(tx) } }
    pub async fn commit(mut self, dur: Durability, idem: Option<(String, Bytes)>) -> DbResult<Lsn> {
        self.mgr.commit_ephemeral(self.tx.take().unwrap(), dur, idem).await
    }
    pub fn rollback(self) {}
}
impl std::ops::Deref for EphemeralTxGuard<'_> { type Target = Transaction; fn deref(&self) -> &Transaction { self.tx.as_ref().unwrap() } }
impl std::ops::DerefMut for EphemeralTxGuard<'_> { fn deref_mut(&mut self) -> &mut Transaction { self.tx.as_mut().unwrap() } }
impl Drop for EphemeralTxGuard<'_> { fn drop(&mut self) { if let Some(tx) = self.tx.take() { self.mgr.rollback_ephemeral(tx); } } }

#[cfg(test)]
mod tests {
    use super::*;
    use simpledb_common::config::{ObjectStoreConfig, StorageConfig};
    use simpledb_storage::PrimaryStorage;

    async fn make_mem_mgr() -> Arc<TxnManager> {
        let scfg = StorageConfig {
            object_store: ObjectStoreConfig::Memory,
            group_commit_interval_ms: 1,
            ..Default::default()
        };
        let storage = PrimaryStorage::open(scfg).await.unwrap();
        TxnManager::new("test-cell", TxnConfig::default(), storage)
    }

    fn tenant_with_quota(tid: TenantId, max_active_txns: u32) -> TenantContext {
        let mut t = TenantContext::default_tenant();
        t.tenant_id = tid;
        t.tenant_slug = format!("tenant-{tid}");
        t.quota.max_active_txns = max_active_txns;
        t
    }

    #[test]
    fn quota_shard_and_slot_cache_line_alignment() {
        assert_eq!(std::mem::align_of::<QuotaShard>(), 64);
        assert_eq!(std::mem::size_of::<QuotaShard>(), 64);
        assert_eq!(std::mem::align_of::<TenantQuotaSlot>(), 64);
        assert_eq!(std::mem::align_of::<SnapShard>(), 64);
    }

    #[tokio::test]
    async fn non_default_tenant_uses_sharded_reserves_and_reclaims_without_leak() {
        let mgr = make_mem_mgr().await;
        let tid: TenantId = 42;
        let mut tc = tenant_with_quota(tid, 256);

        // Spawn 8 OS threads so distinct TLS shards lease chunks and park reserves on multiple shards.
        let mut handles = Vec::new();
        for _ in 0..8 {
            let m = mgr.clone();
            let t = tc.clone();
            handles.push(std::thread::spawn(move || {
                let mut toks = Vec::new();
                for _ in 0..8 {
                    let (tok, _) = m.begin(&t, IsolationLevel::RepeatableRead, false).unwrap();
                    toks.push(tok.tx_id);
                }
                toks
            }));
        }
        let mut all = Vec::new();
        for h in handles {
            all.extend(h.join().unwrap());
        }
        assert_eq!(all.len(), 64);
        assert_eq!(mgr.active_tenant_txn_count(tid), 64);
        assert_eq!(mgr.active_tenant_rw_txn_count(tid), 64);

        {
            let slot = mgr.inner.tenant_quotas.get(&tid).expect("slot must exist");
            let non_empty_shards = slot
                .shards
                .iter()
                .filter(|s| s.tx_cnt.load(Ordering::Acquire) > 0)
                .count();
            assert!(
                non_empty_shards >= 2,
                "expected active txns distributed across multiple shards, got {non_empty_shards}"
            );
            let total_reserves: u32 = slot
                .shards
                .iter()
                .map(|s| s.tx_reserve.load(Ordering::Acquire))
                .sum();
            let leased = slot.leased.load(Ordering::Acquire);
            assert_eq!(
                leased,
                64 + total_reserves,
                "leased ({leased}) must equal active (64) + parked reserves ({total_reserves})"
            );
            assert!(leased <= 256);
        }

        // Roll back half so shards park reserves, then shrink quota to 8 and verify reserves reclaim.
        for id in all.drain(..32) {
            mgr.rollback(tid, id).await.unwrap();
        }
        tc.quota.max_active_txns = 8;
        assert!(matches!(
            mgr.begin(&tc, IsolationLevel::RepeatableRead, false),
            Err(DbError::RateLimited(_))
        ));
        {
            let slot = mgr.inner.tenant_quotas.get(&tid).unwrap();
            let total_reserves: u32 = slot
                .shards
                .iter()
                .map(|s| s.tx_reserve.load(Ordering::Acquire))
                .sum();
            assert_eq!(total_reserves, 0, "dynamic shrink must reclaim all parked reserves");
            assert_eq!(slot.leased.load(Ordering::Acquire), 32);
            assert_eq!(slot.quota_seen.load(Ordering::Acquire), 8);
        }

        // Roll back remaining 32 -> 25..32 decrement leased without parking; below 8 may park.
        for id in all.drain(..) {
            mgr.rollback(tid, id).await.unwrap();
        }
        assert_eq!(mgr.active_tenant_txn_count(tid), 0);
        assert_eq!(mgr.active_tenant_rw_txn_count(tid), 0);

        // Shrink to 0 -> must reject, reclaim all reserves, and leave leased == 0 (or evict slot).
        tc.quota.max_active_txns = 0;
        assert!(matches!(
            mgr.begin(&tc, IsolationLevel::RepeatableRead, false),
            Err(DbError::RateLimited(_))
        ));
        assert!(
            !mgr.inner.tenant_quotas.contains_key(&tid),
            "idle non-default slot shrunk to quota=0 should be evicted cleanly"
        );
        assert_eq!(mgr.inner.tenant_slot_count.load(Ordering::Acquire), 0);

        // Grow back to 32 -> full 32 admitted cleanly without any reserve leak.
        tc.quota.max_active_txns = 32;
        for _ in 0..32 {
            let (tok, _) = mgr.begin(&tc, IsolationLevel::RepeatableRead, true).unwrap();
            all.push(tok.tx_id);
        }
        assert!(matches!(
            mgr.begin(&tc, IsolationLevel::RepeatableRead, true),
            Err(DbError::RateLimited(_))
        ));
        assert_eq!(mgr.active_tenant_txn_count(tid), 32);
        assert_eq!(mgr.active_tenant_rw_txn_count(tid), 0);
        for id in all {
            mgr.rollback(tid, id).await.unwrap();
        }
        {
            let slot = mgr.inner.tenant_quotas.get(&tid).unwrap();
            slot.reclaim_reserves();
            assert_eq!(slot.leased.load(Ordering::Acquire), 0);
            assert_eq!(slot.borrowing.load(Ordering::Acquire), 0);
        }
    }

    #[tokio::test]
    async fn idle_and_deleted_non_default_tenant_slots_reclaim_without_unbounded_leak() {
        let mgr = make_mem_mgr().await;

        // 1. quota == 0 flood across 500 nonexistent non-default tenants allocates 0 slots.
        for tid in 10_000..10_500u64 {
            let tc = tenant_with_quota(tid, 0);
            assert!(matches!(
                mgr.begin(&tc, IsolationLevel::RepeatableRead, true),
                Err(DbError::RateLimited(_))
            ));
        }
        assert_eq!(mgr.inner.tenant_quotas.len(), 0);
        assert_eq!(mgr.inner.tenant_slot_count.load(Ordering::Acquire), 0);

        // 2. Running 300 distinct non-default tenants sequentially stays bounded by cache cap.
        for tid in 2_000..2_300u64 {
            let tc = tenant_with_quota(tid, 16);
            let tx = mgr
                .begin_ephemeral(&tc, IsolationLevel::RepeatableRead, true)
                .unwrap();
            mgr.rollback_ephemeral(tx);
        }
        assert!(
            mgr.inner.tenant_quotas.len() <= MAX_CACHED_IDLE_TENANT_SLOTS,
            "idle tenant slots leaked: {} > {}",
            mgr.inner.tenant_quotas.len(),
            MAX_CACHED_IDLE_TENANT_SLOTS
        );
        assert_eq!(
            mgr.inner.tenant_slot_count.load(Ordering::Acquire),
            mgr.inner.tenant_quotas.len()
        );

        // 3. Two-tick periodic GC reclaims parked reserves on tick 1 and evicts all idle slots on tick 2.
        mgr.inner.reap_idle_tenant_slots();
        for entry in mgr.inner.tenant_quotas.iter() {
            assert_eq!(
                entry.value().leased.load(Ordering::Acquire),
                0,
                "tick 1 must reclaim parked reserves of idle slot"
            );
        }
        mgr.inner.reap_idle_tenant_slots();
        assert_eq!(mgr.inner.tenant_quotas.len(), 0);
        assert_eq!(mgr.inner.tenant_slot_count.load(Ordering::Acquire), 0);

        // 4. remove_tenant while idle evicts immediately; remove_tenant while active preserves
        //    active tx + RW snapshot watermark and evicts immediately upon drain!
        let tid_idle: TenantId = 501;
        let tc_idle = tenant_with_quota(tid_idle, 16);
        let tx_idle = mgr
            .begin_ephemeral(&tc_idle, IsolationLevel::RepeatableRead, false)
            .unwrap();
        mgr.rollback_ephemeral(tx_idle);
        assert!(mgr.inner.tenant_quotas.contains_key(&tid_idle));
        mgr.remove_tenant(tid_idle);
        assert!(!mgr.inner.tenant_quotas.contains_key(&tid_idle));

        let tid_live: TenantId = 502;
        let tc_live = tenant_with_quota(tid_live, 16);
        let (tok, rts) = mgr.begin(&tc_live, IsolationLevel::RepeatableRead, false).unwrap();
        mgr.remove_tenant(tid_live);
        assert!(mgr.inner.tenant_quotas.contains_key(&tid_live));
        assert_eq!(mgr.active_tenant_txn_count(tid_live), 1);
        assert_eq!(mgr.active_tenant_rw_txn_count(tid_live), 1);
        assert_eq!(mgr.min_active_rw_snapshot_lsn_for_tenant(tid_live), rts);
        mgr.rollback(tid_live, tok.tx_id).await.unwrap();
        assert!(
            !mgr.inner.tenant_quotas.contains_key(&tid_live),
            "evict_on_drain must evict deleted tenant slot as soon as last active tx finishes"
        );
        assert_eq!(mgr.inner.tenant_slot_count.load(Ordering::Acquire), 0);
    }

    #[tokio::test]
    async fn bypass_and_quota_zero_and_exact_accounting_for_default_and_non_default() {
        let mgr = make_mem_mgr().await;
        for tid in [DEFAULT_TENANT_ID, 77] {
            let mut tc = tenant_with_quota(tid, 2);
            let (t1, _) = mgr.begin(&tc, IsolationLevel::RepeatableRead, false).unwrap();
            let (t2, _) = mgr.begin(&tc, IsolationLevel::RepeatableRead, true).unwrap();
            assert!(matches!(
                mgr.begin(&tc, IsolationLevel::RepeatableRead, true),
                Err(DbError::RateLimited(_))
            ));
            assert_eq!(mgr.active_tenant_txn_count(tid), 2);
            assert_eq!(mgr.active_tenant_rw_txn_count(tid), 1);

            // Internal bypass tx succeeds even at cap and tracks both active & rw counts accurately.
            let bypass_rw = mgr
                .begin_ephemeral_internal(&tc, IsolationLevel::RepeatableRead, false)
                .unwrap();
            assert_eq!(mgr.active_tenant_txn_count(tid), 3);
            assert_eq!(mgr.active_tenant_rw_txn_count(tid), 2);
            mgr.rollback_ephemeral(bypass_rw);
            assert_eq!(mgr.active_tenant_txn_count(tid), 2);
            assert_eq!(mgr.active_tenant_rw_txn_count(tid), 1);

            mgr.rollback(tid, t1.tx_id).await.unwrap();
            mgr.rollback(tid, t2.tx_id).await.unwrap();
            assert_eq!(mgr.active_tenant_txn_count(tid), 0);
            assert_eq!(mgr.active_tenant_rw_txn_count(tid), 0);

            // Bypass also works when quota == 0 while normal tx is rejected.
            tc.quota.max_active_txns = 0;
            assert!(matches!(
                mgr.begin(&tc, IsolationLevel::RepeatableRead, false),
                Err(DbError::RateLimited(_))
            ));
            let bypass_ro = mgr
                .begin_ephemeral_internal(&tc, IsolationLevel::RepeatableRead, true)
                .unwrap();
            assert_eq!(mgr.active_tenant_txn_count(tid), 1);
            assert_eq!(mgr.active_tenant_rw_txn_count(tid), 0);
            mgr.rollback_ephemeral(bypass_ro);
            assert_eq!(mgr.active_tenant_txn_count(tid), 0);
            assert_eq!(mgr.active_tenant_rw_txn_count(tid), 0);
        }
    }
}
