//! Leader-coordinated distributed pessimistic row locking for Native Multi-Raft.
//!
//! Each Data-group Raft leader maintains an authoritative `LeaderLockService` backed by
//! `simpledb_txn::LockManager` with per-transaction leases and Raft term fencing. SQL nodes
//! route `FOR UPDATE` / `FOR SHARE` / `SKIP LOCKED` / `NOWAIT` row lock acquisitions and
//! releases to the owning Data-group leader (0-hop when local, authenticated internal HTTP RPC
//! when remote), ensuring cluster-wide mutual exclusion and cross-node deadlock detection.
use super::Cluster;
use axum::{extract::State, http::StatusCode};
use bytes::Bytes;
use dashmap::DashMap;
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use simpledb_catalog::txn::{LockDiagnosticsSnapshot, LockManager, LockMode};
use simpledb_common::{DbError, DbResult};
use simpledb_consensus::transport::TransportLane;
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use uuid::Uuid;

pub const INTERNAL_LOCKS_PATH: &str = "/internal/v1/locks";
pub const DEFAULT_LOCK_LEASE_TTL: Duration = Duration::from_secs(60);
pub const MAX_LOCK_LEASE_TTL_MS: u64 = 300_000;
pub const MIN_LOCK_LEASE_TTL_MS: u64 = 10;
pub const DEFAULT_LOCK_RPC_TIMEOUT: Duration = Duration::from_secs(5);
pub const DEFAULT_LOCK_ACQUIRE_HTTP_OVERHEAD: Duration = Duration::from_secs(5);
pub const DEFAULT_RELEASE_RETRY_ATTEMPTS: u32 = 4;
pub const DEFAULT_RELEASE_RETRY_QUEUE_CAP: usize = 4096;
const MAX_EVICTED_TX_HISTORY: usize = 65_536;
const EVICTED_TX_RETENTION: Duration = Duration::from_secs(600);
const MAX_FENCED_TXS: usize = 16_384;
const FENCED_TX_TTL: Duration = Duration::from_secs(3600);
const PER_GROUP_RETRY_QUEUE_CAP: usize = 256;
const RETRY_WORKER_IDLE_TIMEOUT: Duration = Duration::from_secs(10);

#[inline]
fn clamp_lease_ttl_ms(ms: u64) -> Duration {
    Duration::from_millis(ms.clamp(MIN_LOCK_LEASE_TTL_MS, MAX_LOCK_LEASE_TTL_MS))
}

#[inline]
fn clamp_lease_ttl(dur: Duration) -> Duration {
    dur.clamp(
        Duration::from_millis(MIN_LOCK_LEASE_TTL_MS),
        Duration::from_millis(MAX_LOCK_LEASE_TTL_MS),
    )
}

#[inline]
fn clamp_wait_timeout_ms(ms: u64) -> Duration {
    Duration::from_millis(ms.min(MAX_LOCK_LEASE_TTL_MS))
}

#[inline]
fn safe_deadline(now: Instant, dur: Duration) -> Instant {
    now.checked_add(dur).unwrap_or_else(|| {
        now.checked_add(Duration::from_millis(MAX_LOCK_LEASE_TTL_MS))
            .unwrap_or(now)
    })
}

/// Runtime configuration for leader-coordinated distributed row locks.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DistributedLockConfig {
    /// Per-transaction row lock lease TTL on the Data-group leader (default: 60s).
    pub lease_ttl: Duration,
    /// Deadline for non-blocking lock RPCs (`TryAcquire`, `Release`, `ReleaseTx`, `Renew`, `Downgrade`).
    pub rpc_timeout: Duration,
    /// Extra HTTP timeout headroom added above `Acquire { timeout_ms }` (default: 5s).
    pub acquire_http_overhead: Duration,
    /// Maximum bounded background retries when a `Release`/`ReleaseTx` RPC fails transiently.
    pub release_retry_attempts: u32,
    /// Bounded capacity of the async release retry queue.
    pub release_retry_queue_cap: usize,
}

impl Default for DistributedLockConfig {
    fn default() -> Self {
        Self {
            lease_ttl: DEFAULT_LOCK_LEASE_TTL,
            rpc_timeout: DEFAULT_LOCK_RPC_TIMEOUT,
            acquire_http_overhead: DEFAULT_LOCK_ACQUIRE_HTTP_OVERHEAD,
            release_retry_attempts: DEFAULT_RELEASE_RETRY_ATTEMPTS,
            release_retry_queue_cap: DEFAULT_RELEASE_RETRY_QUEUE_CAP,
        }
    }
}

impl DistributedLockConfig {
    /// Reaper tick interval derived from `lease_ttl`: `(ttl / 12).clamp(1s, 5s)`.
    pub fn reaper_interval(&self) -> Duration {
        (self.lease_ttl / 12).clamp(Duration::from_secs(1), Duration::from_secs(5))
    }

    /// Background lease-renewal interval derived from `lease_ttl`: `(ttl / 3).max(10ms)`.
    pub fn renew_interval(&self) -> Duration {
        (self.lease_ttl / 3).max(Duration::from_millis(10))
    }

    /// Build from optional environment overrides (`SIMPLEDB_LOCK_LEASE_TTL_MS`,
    /// `SIMPLEDB_LOCK_RPC_TIMEOUT_MS`, `SIMPLEDB_LOCK_ACQUIRE_HTTP_OVERHEAD_MS`).
    pub fn from_env() -> Self {
        let mut cfg = Self::default();
        if let Ok(raw) = std::env::var("SIMPLEDB_LOCK_LEASE_TTL_MS")
            && let Ok(ms) = raw.trim().parse::<u64>()
            && ms >= 30
        {
            cfg.lease_ttl = clamp_lease_ttl_ms(ms);
        }
        if let Ok(raw) = std::env::var("SIMPLEDB_LOCK_RPC_TIMEOUT_MS")
            && let Ok(ms) = raw.trim().parse::<u64>()
            && ms >= 50
        {
            cfg.rpc_timeout = clamp_wait_timeout_ms(ms);
        }
        if let Ok(raw) = std::env::var("SIMPLEDB_LOCK_ACQUIRE_HTTP_OVERHEAD_MS")
            && let Ok(ms) = raw.trim().parse::<u64>()
        {
            cfg.acquire_http_overhead = clamp_wait_timeout_ms(ms);
        }
        cfg
    }

    /// Construct from a `DistributedConfig` combined with environment overrides.
    pub fn from_distributed_config(_cfg: &simpledb_common::config::DistributedConfig) -> Self {
        Self::from_env()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum WireLockMode {
    Shared,
    Exclusive,
}
impl From<LockMode> for WireLockMode {
    fn from(m: LockMode) -> Self {
        match m {
            LockMode::Shared => Self::Shared,
            LockMode::Exclusive => Self::Exclusive,
        }
    }
}
impl From<WireLockMode> for LockMode {
    fn from(m: WireLockMode) -> Self {
        match m {
            WireLockMode::Shared => Self::Shared,
            WireLockMode::Exclusive => Self::Exclusive,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum LockRpcOp {
    Acquire {
        tx_id: Uuid,
        key: Bytes,
        mode: WireLockMode,
        timeout_ms: u64,
        lease_ttl_ms: u64,
        #[serde(default)]
        lock_seq: u64,
    },
    TryAcquire {
        tx_id: Uuid,
        key: Bytes,
        mode: WireLockMode,
        lease_ttl_ms: u64,
        #[serde(default)]
        lock_seq: u64,
    },
    Release {
        tx_id: Uuid,
        keys: Vec<Bytes>,
        #[serde(default)]
        key_seqs: Vec<u64>,
    },
    ReleaseTx {
        tx_id: Uuid,
    },
    Renew {
        tx_id: Uuid,
        group_id: u64,
        ttl_ms: u64,
    },
    Downgrade {
        tx_id: Uuid,
        key: Bytes,
        mode: WireLockMode,
        #[serde(default)]
        lock_seq: u64,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LockRpcRequest {
    pub group: u64,
    pub op: LockRpcOp,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum LockRpcErrorKind {
    Deadlock,
    LockWaitTimeout,
    NotLeader { leader_node_id: u64 },
    Fenced(String),
    Internal(String),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum LockRpcResponse {
    Ok,
    Acquired(bool),
    Error(LockRpcErrorKind),
}

struct TxLease {
    term: u64,
    lease_epoch: u64,
    key_seqs: HashMap<Bytes, u64>,
    expires_at: Instant,
}

#[derive(Default)]
struct LeaseTable {
    leases: HashMap<Uuid, TxLease>,
    /// CD-04: Transactions whose lease was abnormally evicted/reaped on this group.
    /// Prevents `record_lease` from silently recreating a partial lease after reap/failover.
    evicted_txs: HashMap<Uuid, Instant>,
    next_epoch: u64,
}

impl LeaseTable {
    fn mark_evicted(&mut self, tx_id: Uuid, now: Instant) {
        if self.evicted_txs.len() >= MAX_EVICTED_TX_HISTORY {
            self.evicted_txs
                .retain(|_, at| now.saturating_duration_since(*at) < EVICTED_TX_RETENTION);
            if self.evicted_txs.len() >= MAX_EVICTED_TX_HISTORY {
                let mut oldest: Vec<(Instant, Uuid)> =
                    self.evicted_txs.iter().map(|(&id, &at)| (at, id)).collect();
                oldest.sort_unstable_by_key(|&(at, _)| at);
                for (_, id) in oldest.into_iter().take(MAX_EVICTED_TX_HISTORY / 4) {
                    self.evicted_txs.remove(&id);
                }
            }
        }
        self.evicted_txs.insert(tx_id, now);
    }

    fn alloc_epoch(&mut self) -> u64 {
        self.next_epoch = self.next_epoch.wrapping_add(1).max(1);
        self.next_epoch
    }
}

struct GroupLocks {
    lock_mgr: Arc<LockManager>,
    term: AtomicU64,
    table: Mutex<LeaseTable>,
}

impl GroupLocks {
    fn new(term: u64) -> Self {
        Self {
            lock_mgr: Arc::new(LockManager::new()),
            term: AtomicU64::new(term),
            table: Mutex::new(LeaseTable::default()),
        }
    }

    fn ensure_term(&self, term: u64) -> DbResult<()> {
        let mut cur = self.term.load(Ordering::Acquire);
        loop {
            if term < cur {
                return Err(DbError::WriterFenced);
            }
            if term == cur {
                return Ok(());
            }
            match self
                .term
                .compare_exchange_weak(cur, term, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => {
                    // Leadership term advanced: evict all leases held under earlier terms.
                    let now = Instant::now();
                    let stale: Vec<(Uuid, Vec<Bytes>)> = {
                        let mut tbl = self.table.lock();
                        let mut out = Vec::new();
                        tbl.leases.retain(|&tx_id, l| {
                            if l.term < term {
                                out.push((tx_id, l.key_seqs.keys().cloned().collect()));
                                false
                            } else {
                                true
                            }
                        });
                        for (tx_id, _) in &out {
                            tbl.mark_evicted(*tx_id, now);
                        }
                        out
                    };
                    for (tx_id, keys) in stale {
                        self.lock_mgr.abort_waiters(tx_id);
                        if !keys.is_empty() {
                            self.lock_mgr.release_all(tx_id, &keys);
                        }
                    }
                    return Ok(());
                }
                Err(actual) => cur = actual,
            }
        }
    }

    /// Evict all leases granted at or below `term` (used on post-grant leadership loss).
    fn evict_term(&self, term: u64) {
        let now = Instant::now();
        let stale: Vec<(Uuid, Vec<Bytes>)> = {
            let mut tbl = self.table.lock();
            let mut out = Vec::new();
            tbl.leases.retain(|&tx_id, l| {
                if l.term <= term {
                    out.push((tx_id, l.key_seqs.keys().cloned().collect()));
                    false
                } else {
                    true
                }
            });
            for (tx_id, _) in &out {
                tbl.mark_evicted(*tx_id, now);
            }
            out
        };
        for (tx_id, keys) in stale {
            self.lock_mgr.abort_waiters(tx_id);
            if !keys.is_empty() {
                self.lock_mgr.release_all(tx_id, &keys);
            }
        }
    }

    fn reap_expired(&self) -> usize {
        let now = Instant::now();
        let expired: Vec<(Uuid, Vec<Bytes>)> = {
            let mut tbl = self.table.lock();
            let mut out = Vec::new();
            tbl.leases.retain(|&tx_id, l| {
                if l.expires_at <= now {
                    out.push((tx_id, l.key_seqs.keys().cloned().collect()));
                    false
                } else {
                    true
                }
            });
            for (tx_id, _) in &out {
                tbl.mark_evicted(*tx_id, now);
            }
            out
        };
        let count = expired.len();
        for (tx_id, keys) in expired {
            self.lock_mgr.abort_waiters(tx_id);
            if !keys.is_empty() {
                self.lock_mgr.release_all(tx_id, &keys);
            }
        }
        count
    }

    /// Snapshot `(expected_lease_epoch, existing_key_seq)` prior to acquiring `key`, rejecting
    /// transactions that have already been evicted/reaped on this group.
    fn pre_acquire_check(&self, term: u64, tx_id: Uuid, key: &Bytes) -> DbResult<(Option<u64>, Option<u64>)> {
        let tbl = self.table.lock();
        if self.term.load(Ordering::Acquire) != term || tbl.evicted_txs.contains_key(&tx_id) {
            return Err(DbError::WriterFenced);
        }
        if let Some(l) = tbl.leases.get(&tx_id) {
            if l.term != term {
                return Err(DbError::WriterFenced);
            }
            Ok((Some(l.lease_epoch), l.key_seqs.get(key).copied()))
        } else {
            Ok((None, None))
        }
    }

    fn record_lease(
        &self,
        term: u64,
        tx_id: Uuid,
        expected_epoch: Option<u64>,
        key: Bytes,
        lock_seq: u64,
        lease_ttl: Duration,
    ) -> DbResult<()> {
        let mut tbl = self.table.lock();
        let epoch_mismatch = match expected_epoch {
            Some(ep) => tbl.leases.get(&tx_id).is_none_or(|l| l.lease_epoch != ep),
            None => false,
        };
        if self.term.load(Ordering::Acquire) != term
            || tbl.evicted_txs.contains_key(&tx_id)
            || epoch_mismatch
        {
            drop(tbl);
            self.lock_mgr.release_all(tx_id, std::slice::from_ref(&key));
            return Err(DbError::WriterFenced);
        }
        let now = Instant::now();
        let ttl = clamp_lease_ttl(lease_ttl);
        let exp = safe_deadline(now, ttl);
        if let Some(entry) = tbl.leases.get_mut(&tx_id) {
            if entry.term != term {
                drop(tbl);
                self.lock_mgr.release_all(tx_id, std::slice::from_ref(&key));
                return Err(DbError::WriterFenced);
            }
            entry.expires_at = entry.expires_at.max(exp);
            let slot = entry.key_seqs.entry(key).or_insert(0);
            *slot = (*slot).max(lock_seq);
        } else {
            let epoch = tbl.alloc_epoch();
            let mut key_seqs = HashMap::with_capacity(1);
            key_seqs.insert(key, lock_seq);
            tbl.leases.insert(
                tx_id,
                TxLease {
                    term,
                    lease_epoch: epoch,
                    key_seqs,
                    expires_at: exp,
                },
            );
        }
        Ok(())
    }

    fn rollback_key_grant(&self, tx_id: Uuid, key: &Bytes, prev_seq: Option<u64>) {
        let should_release_local = {
            let mut tbl = self.table.lock();
            if let Some(entry) = tbl.leases.get_mut(&tx_id) {
                match prev_seq {
                    Some(seq) => {
                        entry.key_seqs.insert(key.clone(), seq);
                        false
                    }
                    None => {
                        entry.key_seqs.remove(key);
                        if entry.key_seqs.is_empty() {
                            tbl.leases.remove(&tx_id);
                        }
                        true
                    }
                }
            } else {
                prev_seq.is_none()
            }
        };
        if should_release_local {
            self.lock_mgr.release_all(tx_id, std::slice::from_ref(key));
        }
    }

    fn release_keys_fenced(&self, tx_id: Uuid, keys: &[Bytes], key_seqs: &[u64]) {
        if keys.is_empty() {
            return;
        }
        let to_release: Vec<Bytes> = {
            let mut tbl = self.table.lock();
            if let Some(entry) = tbl.leases.get_mut(&tx_id) {
                let mut accepted = Vec::with_capacity(keys.len());
                for (idx, k) in keys.iter().enumerate() {
                    let req_seq = key_seqs.get(idx).copied().unwrap_or(0);
                    let cur_seq = entry.key_seqs.get(k).copied().unwrap_or(0);
                    // CD-06: Ignore stale/reordered/retried Release whose lock_seq is older
                    // than the key's currently granted lock_seq.
                    if cur_seq > 0 && req_seq < cur_seq {
                        continue;
                    }
                    entry.key_seqs.remove(k);
                    accepted.push(k.clone());
                }
                if entry.key_seqs.is_empty() {
                    tbl.leases.remove(&tx_id);
                }
                accepted
            } else {
                keys.to_vec()
            }
        };
        if !to_release.is_empty() {
            self.lock_mgr.release_all(tx_id, &to_release);
        }
    }

    fn release_tx(&self, tx_id: Uuid) {
        let keys: Vec<Bytes> = {
            let mut tbl = self.table.lock();
            tbl.leases
                .remove(&tx_id)
                .map(|l| l.key_seqs.into_keys().collect())
                .unwrap_or_default()
        };
        self.lock_mgr.abort_waiters(tx_id);
        if !keys.is_empty() {
            self.lock_mgr.release_all(tx_id, &keys);
        }
    }

    fn evict_tenant(&self, tenant: simpledb_common::TenantId) -> usize {
        let now = Instant::now();
        let evicted: Vec<(Uuid, Vec<Bytes>, bool)> = {
            let mut tbl = self.table.lock();
            let mut out = Vec::new();
            let mut emptied = Vec::new();
            for (&tx_id, lease) in tbl.leases.iter_mut() {
                let mut removed = Vec::new();
                lease.key_seqs.retain(|k, _| {
                    if simpledb_common::codec::extract_tenant_id(k) == Some(tenant) {
                        removed.push(k.clone());
                        false
                    } else {
                        true
                    }
                });
                if !removed.is_empty() {
                    let is_empty = lease.key_seqs.is_empty();
                    if is_empty {
                        emptied.push(tx_id);
                    }
                    out.push((tx_id, removed, is_empty));
                }
            }
            for tx_id in emptied {
                tbl.leases.remove(&tx_id);
                tbl.mark_evicted(tx_id, now);
            }
            out
        };
        let count = evicted.len();
        for (tx_id, keys, was_emptied) in evicted {
            if was_emptied {
                self.lock_mgr.abort_waiters(tx_id);
            }
            if !keys.is_empty() {
                self.lock_mgr.release_all(tx_id, &keys);
            }
        }
        count
    }

    fn renew_lease(&self, term: u64, tx_id: Uuid, lease_ttl: Duration) -> DbResult<bool> {
        let mut tbl = self.table.lock();
        if self.term.load(Ordering::Acquire) != term || tbl.evicted_txs.contains_key(&tx_id) {
            return Err(DbError::WriterFenced);
        }
        let Some(entry) = tbl.leases.get_mut(&tx_id) else {
            return Ok(false);
        };
        if entry.term != term {
            return Err(DbError::WriterFenced);
        }
        let now = Instant::now();
        if entry.expires_at <= now {
            return Ok(false);
        }
        let ttl = clamp_lease_ttl(lease_ttl);
        let exp = safe_deadline(now, ttl);
        entry.expires_at = entry.expires_at.max(exp);
        Ok(true)
    }

    fn downgrade_key(
        &self,
        term: u64,
        tx_id: Uuid,
        key: &Bytes,
        mode: LockMode,
        lock_seq: u64,
    ) -> DbResult<()> {
        if mode != LockMode::Shared {
            return Err(DbError::SemanticError(
                "lock downgrade only permits Shared mode".into(),
            ));
        }
        {
            let tbl = self.table.lock();
            if self.term.load(Ordering::Acquire) != term || tbl.evicted_txs.contains_key(&tx_id) {
                return Err(DbError::WriterFenced);
            }
            if let Some(entry) = tbl.leases.get(&tx_id) {
                let cur_seq = entry.key_seqs.get(key).copied().unwrap_or(0);
                // CD-06: Ignore stale/retried Downgrade older than current granted lock_seq.
                if cur_seq > 0 && lock_seq < cur_seq {
                    return Ok(());
                }
            }
        }
        self.lock_mgr.downgrade(tx_id, key, LockMode::Shared);
        Ok(())
    }
}

/// Internal Raft leadership + quorum/lease authority abstraction for `LeaderLockService`.
trait LeaderAuthority: Send + Sync {
    fn verify_serving_leader<'a>(
        &'a self,
        group: u64,
        needs_quorum: bool,
    ) -> Pin<Box<dyn Future<Output = Result<u64, u64>> + Send + 'a>>;
    fn verify_post_grant<'a>(
        &'a self,
        group: u64,
        term: u64,
    ) -> Pin<Box<dyn Future<Output = Result<(), u64>> + Send + 'a>>;
}

impl LeaderAuthority for Cluster {
    fn verify_serving_leader<'a>(
        &'a self,
        group: u64,
        needs_quorum: bool,
    ) -> Pin<Box<dyn Future<Output = Result<u64, u64>> + Send + 'a>> {
        Box::pin(async move {
            let Some(peer) = self.net.peer(group) else {
                return Err(0);
            };
            if !peer.is_serving_leader() {
                if !peer.is_leader_fast() {
                    return Err(self.net.node(group, peer.leader_id()).unwrap_or(0));
                }
                let status = peer.status();
                if !status.is_leader() {
                    return Err(self.net.node(group, status.leader).unwrap_or(0));
                }
                if !status.serving {
                    return Err(status
                        .transferring_to
                        .and_then(|p| self.net.node(group, p))
                        .unwrap_or(0));
                }
            }
            if !needs_quorum {
                return Ok(peer.current_term());
            }
            // CD-03: Verify quorum leadership via valid Raft leader lease or ReadIndex before
            // granting or mutating any distributed lock.
            let pos = match peer.read_index().await {
                Ok(p) => p,
                Err(_) => return Err(self.net.node(group, peer.leader_id()).unwrap_or(0)),
            };
            if !peer.is_serving_leader() || peer.current_term() != pos.term {
                return Err(self.net.node(group, peer.leader_id()).unwrap_or(0));
            }
            Ok(pos.term)
        })
    }

    fn verify_post_grant<'a>(
        &'a self,
        group: u64,
        term: u64,
    ) -> Pin<Box<dyn Future<Output = Result<(), u64>> + Send + 'a>> {
        Box::pin(async move {
            let Some(peer) = self.net.peer(group) else {
                return Err(0);
            };
            if !peer.is_serving_leader() || peer.current_term() != term {
                return Err(self.net.node(group, peer.leader_id()).unwrap_or(0));
            }
            if peer.try_lease_read().is_some_and(|p| p.term == term) {
                return Ok(());
            }
            match peer.read_index().await {
                Ok(pos) if pos.term == term && peer.is_serving_leader() => Ok(()),
                _ => Err(self.net.node(group, peer.leader_id()).unwrap_or(0)),
            }
        })
    }
}

/// Authoritative per-node Data-group leader row lock service.
#[derive(Default)]
pub struct LeaderLockService {
    groups: DashMap<u64, Arc<GroupLocks>>,
}

impl LeaderLockService {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn group_locks(&self, group: u64, term: u64) -> DbResult<Arc<GroupLocks>> {
        let g = self
            .groups
            .entry(group)
            .or_insert_with(|| Arc::new(GroupLocks::new(term)))
            .value()
            .clone();
        g.ensure_term(term)?;
        Ok(g)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn acquire(
        &self,
        group: u64,
        term: u64,
        tx_id: Uuid,
        key: Bytes,
        mode: LockMode,
        timeout: Duration,
        lease_ttl: Duration,
    ) -> DbResult<()> {
        self.acquire_with_seq(group, term, tx_id, key, mode, timeout, lease_ttl, 0)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn acquire_with_seq(
        &self,
        group: u64,
        term: u64,
        tx_id: Uuid,
        key: Bytes,
        mode: LockMode,
        timeout: Duration,
        lease_ttl: Duration,
        lock_seq: u64,
    ) -> DbResult<()> {
        let g = self.group_locks(group, term)?;
        g.reap_expired();
        let (expected_epoch, _) = g.pre_acquire_check(term, tx_id, &key)?;
        let capped_timeout = timeout.min(Duration::from_millis(MAX_LOCK_LEASE_TTL_MS));
        g.lock_mgr
            .lock(tx_id, key.clone(), mode, capped_timeout)
            .await?;
        g.record_lease(term, tx_id, expected_epoch, key, lock_seq, lease_ttl)
    }

    pub fn try_acquire(
        &self,
        group: u64,
        term: u64,
        tx_id: Uuid,
        key: Bytes,
        mode: LockMode,
        lease_ttl: Duration,
    ) -> DbResult<bool> {
        self.try_acquire_with_seq(group, term, tx_id, key, mode, lease_ttl, 0)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn try_acquire_with_seq(
        &self,
        group: u64,
        term: u64,
        tx_id: Uuid,
        key: Bytes,
        mode: LockMode,
        lease_ttl: Duration,
        lock_seq: u64,
    ) -> DbResult<bool> {
        let g = self.group_locks(group, term)?;
        g.reap_expired();
        let (expected_epoch, _) = g.pre_acquire_check(term, tx_id, &key)?;
        if !g.lock_mgr.try_lock(tx_id, key.clone(), mode) {
            return Ok(false);
        }
        g.record_lease(term, tx_id, expected_epoch, key, lock_seq, lease_ttl)?;
        Ok(true)
    }

    pub fn release(&self, group: u64, tx_id: Uuid, keys: &[Bytes]) {
        self.release_with_seqs(group, tx_id, keys, &[]);
    }

    pub fn release_with_seqs(&self, group: u64, tx_id: Uuid, keys: &[Bytes], key_seqs: &[u64]) {
        if let Some(g) = self.groups.get(&group) {
            g.release_keys_fenced(tx_id, keys, key_seqs);
        }
    }

    pub fn release_tx(&self, group: u64, tx_id: Uuid) {
        if let Some(g) = self.groups.get(&group) {
            g.release_tx(tx_id);
        }
    }

    pub fn renew(&self, group: u64, term: u64, tx_id: Uuid, lease_ttl: Duration) -> DbResult<bool> {
        let g = self.group_locks(group, term)?;
        g.reap_expired();
        g.renew_lease(term, tx_id, lease_ttl)
    }

    pub fn downgrade(
        &self,
        group: u64,
        term: u64,
        tx_id: Uuid,
        key: &Bytes,
        mode: LockMode,
    ) -> DbResult<()> {
        self.downgrade_with_seq(group, term, tx_id, key, mode, 0)
    }

    pub fn downgrade_with_seq(
        &self,
        group: u64,
        term: u64,
        tx_id: Uuid,
        key: &Bytes,
        mode: LockMode,
        lock_seq: u64,
    ) -> DbResult<()> {
        if mode != LockMode::Shared {
            return Err(DbError::SemanticError(
                "lock downgrade only permits Shared mode".into(),
            ));
        }
        let g = self.group_locks(group, term)?;
        g.reap_expired();
        g.downgrade_key(term, tx_id, key, mode, lock_seq)
    }

    pub fn reap_all_expired(&self) -> usize {
        self.groups.iter().map(|g| g.value().reap_expired()).sum()
    }

    pub fn evict_tenant_group(&self, group: u64, tenant: simpledb_common::TenantId) -> usize {
        self.groups
            .get(&group)
            .map_or(0, |g| g.evict_tenant(tenant))
    }

    pub fn evict_tenant_all_groups(&self, tenant: simpledb_common::TenantId) -> usize {
        self.groups
            .iter()
            .map(|g| g.value().evict_tenant(tenant))
            .sum()
    }

    pub fn held_entry_count(&self, group: u64) -> usize {
        self.groups
            .get(&group)
            .map_or(0, |g| g.lock_mgr.held_entry_count())
    }

    pub fn diagnostics(&self, group: u64) -> Option<LockDiagnosticsSnapshot> {
        self.groups
            .get(&group)
            .map(|g| g.lock_mgr.snapshot_diagnostics())
    }

    /// Execute a lock RPC against a specific `(group, term)` without checking Raft peer status.
    pub async fn handle_for_term(&self, group: u64, term: u64, op: LockRpcOp) -> LockRpcResponse {
        match op {
            LockRpcOp::Acquire {
                tx_id,
                key,
                mode,
                timeout_ms,
                lease_ttl_ms,
                lock_seq,
            } => match self
                .acquire_with_seq(
                    group,
                    term,
                    tx_id,
                    key,
                    mode.into(),
                    clamp_wait_timeout_ms(timeout_ms),
                    clamp_lease_ttl_ms(lease_ttl_ms),
                    lock_seq,
                )
                .await
            {
                Ok(()) => LockRpcResponse::Ok,
                Err(e) => map_err_to_rpc(e),
            },
            LockRpcOp::TryAcquire {
                tx_id,
                key,
                mode,
                lease_ttl_ms,
                lock_seq,
            } => match self.try_acquire_with_seq(
                group,
                term,
                tx_id,
                key,
                mode.into(),
                clamp_lease_ttl_ms(lease_ttl_ms),
                lock_seq,
            ) {
                Ok(acquired) => LockRpcResponse::Acquired(acquired),
                Err(e) => map_err_to_rpc(e),
            },
            LockRpcOp::Release {
                tx_id,
                keys,
                key_seqs,
            } => {
                self.release_with_seqs(group, tx_id, &keys, &key_seqs);
                LockRpcResponse::Ok
            }
            LockRpcOp::ReleaseTx { tx_id } => {
                self.release_tx(group, tx_id);
                LockRpcResponse::Ok
            }
            LockRpcOp::Renew {
                tx_id,
                group_id,
                ttl_ms,
            } => {
                if group_id != 0 && group_id != group {
                    return LockRpcResponse::Error(LockRpcErrorKind::Fenced(format!(
                        "renew group mismatch: req={group}, op={group_id}"
                    )));
                }
                match self.renew(group, term, tx_id, clamp_lease_ttl_ms(ttl_ms)) {
                    Ok(renewed) => LockRpcResponse::Acquired(renewed),
                    Err(e) => map_err_to_rpc(e),
                }
            }
            LockRpcOp::Downgrade {
                tx_id,
                key,
                mode,
                lock_seq,
            } => match self.downgrade_with_seq(group, term, tx_id, &key, mode.into(), lock_seq) {
                Ok(()) => LockRpcResponse::Ok,
                Err(e) => map_err_to_rpc(e),
            },
        }
    }

    async fn handle_with_authority<A: LeaderAuthority>(
        &self,
        authority: &A,
        req: LockRpcRequest,
    ) -> LockRpcResponse {
        let needs_quorum = matches!(
            req.op,
            LockRpcOp::Acquire { .. }
                | LockRpcOp::TryAcquire { .. }
                | LockRpcOp::Renew { .. }
                | LockRpcOp::Downgrade { .. }
        );
        let term = match authority.verify_serving_leader(req.group, needs_quorum).await {
            Ok(t) => t,
            Err(leader_node_id) => {
                return LockRpcResponse::Error(LockRpcErrorKind::NotLeader { leader_node_id });
            }
        };
        let rollback_target = match &req.op {
            LockRpcOp::Acquire { tx_id, key, .. } | LockRpcOp::TryAcquire { tx_id, key, .. } => {
                let prev_seq = self
                    .groups
                    .get(&req.group)
                    .and_then(|g| {
                        g.table
                            .lock()
                            .leases
                            .get(tx_id)
                            .and_then(|l| l.key_seqs.get(key).copied())
                    });
                Some((*tx_id, key.clone(), prev_seq))
            }
            _ => None,
        };
        let resp = self.handle_for_term(req.group, term, req.op).await;
        if needs_quorum
            && matches!(resp, LockRpcResponse::Ok | LockRpcResponse::Acquired(true))
            && let Err(leader_node_id) = authority.verify_post_grant(req.group, term).await
        {
            // CD-03: Leadership or quorum lease was lost during/after grant — immediately
            // roll back the newly acquired lock and evict stale term leases!
            if let Some(g) = self.groups.get(&req.group) {
                if let Some((tx_id, key, prev_seq)) = rollback_target {
                    g.rollback_key_grant(tx_id, &key, prev_seq);
                }
                g.evict_term(term);
            }
            return LockRpcResponse::Error(LockRpcErrorKind::NotLeader { leader_node_id });
        }
        resp
    }

    /// Execute a lock RPC after verifying this node is the serving leader of `req.group` with
    /// valid Raft quorum/lease pre- and post-grant.
    pub async fn handle_cluster_rpc(
        &self,
        cluster: &Cluster,
        req: LockRpcRequest,
    ) -> LockRpcResponse {
        self.handle_with_authority(cluster, req).await
    }
}

fn map_err_to_rpc(e: DbError) -> LockRpcResponse {
    let kind = match e {
        DbError::Deadlock => LockRpcErrorKind::Deadlock,
        DbError::LockWaitTimeout => LockRpcErrorKind::LockWaitTimeout,
        DbError::WriterFenced => LockRpcErrorKind::Fenced("writer fenced".into()),
        other => LockRpcErrorKind::Internal(other.to_string()),
    };
    LockRpcResponse::Error(kind)
}

fn map_rpc_to_err(kind: LockRpcErrorKind) -> DbError {
    match kind {
        LockRpcErrorKind::Deadlock => DbError::Deadlock,
        LockRpcErrorKind::LockWaitTimeout => DbError::LockWaitTimeout,
        LockRpcErrorKind::NotLeader { .. } | LockRpcErrorKind::Fenced(_) => DbError::WriterFenced,
        LockRpcErrorKind::Internal(m) => DbError::Internal(m),
    }
}

/// Transport abstraction routing a lock RPC to the current leader of `group`.
pub trait LeaderLockTransport: Send + Sync {
    fn send<'a>(
        &'a self,
        group: u64,
        op: LockRpcOp,
    ) -> Pin<Box<dyn Future<Output = DbResult<LockRpcResponse>> + Send + 'a>>;
}

/// Production Multi-Raft transport: 0-hop direct call when local node leads `group`,
/// cluster-secret HMAC + replay-protected + pinned-mTLS `/internal/v1/locks` RPC via
/// `cluster.net` with live directory discovery and timeout-budgeted retries when remote.
pub struct HttpLeaderLockTransport {
    cluster: Arc<Cluster>,
    local_service: Arc<LeaderLockService>,
    leader_hints: DashMap<u64, u64>,
    config: DistributedLockConfig,
}

impl HttpLeaderLockTransport {
    pub fn new(cluster: Arc<Cluster>, local_service: Arc<LeaderLockService>) -> Arc<Self> {
        let config = cluster.lock_config().clone();
        Self::with_config(cluster, local_service, config)
    }

    pub fn with_config(
        cluster: Arc<Cluster>,
        local_service: Arc<LeaderLockService>,
        config: DistributedLockConfig,
    ) -> Arc<Self> {
        Arc::new(Self {
            cluster,
            local_service,
            leader_hints: DashMap::new(),
            config,
        })
    }

    async fn candidate_nodes(&self, group: u64) -> Vec<u64> {
        let mut out = Vec::new();
        let mut push_unique = |id: u64| {
            if id != 0 && !out.contains(&id) {
                out.push(id);
            }
        };
        if let Some(hint) = self.leader_hints.get(&group).map(|v| *v) {
            push_unique(hint);
        }
        if let Some(peer) = self.cluster.net.peer(group) {
            let pid = peer.leader_id();
            if pid != 0 {
                let lid = self.cluster.net.node(group, pid).unwrap_or(0);
                push_unique(lid);
            }
        }
        if let Ok(dir) = self.cluster.directory().await {
            if let Some(placement) = dir.placements.get(&group) {
                for &node_id in placement.peers.values() {
                    push_unique(node_id);
                }
            }
            for &node_id in dir.nodes.keys() {
                push_unique(node_id);
            }
        } else {
            for node_id in self.cluster.net.targets(group) {
                push_unique(node_id);
            }
            for node_id in self.cluster.net.nodes() {
                push_unique(node_id);
            }
            for n in &self.cluster.spec.nodes {
                push_unique(n.id);
            }
        }
        out
    }

    async fn rpc_to_node(
        &self,
        node_id: u64,
        req: &LockRpcRequest,
        http_timeout: Duration,
    ) -> DbResult<LockRpcResponse> {
        if !self.cluster.net.nodes().contains(&node_id)
            && let Ok(dir) = self.cluster.directory().await
        {
            let _ = super::membership::install(&self.cluster.net, &dir);
        }
        let body = serde_json::to_vec(req)
            .map_err(|e| DbError::Internal(format!("serialize lock RPC request: {e}")))?;
        let reply = self
            .cluster
            .net
            .call_lane(
                TransportLane::Oltp,
                node_id,
                INTERNAL_LOCKS_PATH,
                &body,
                http_timeout,
            )
            .await?;
        serde_json::from_slice::<LockRpcResponse>(&reply)
            .map_err(|e| DbError::Corruption(format!("bad lock RPC response: {e}")))
    }
}

trait LockRetryBackend: Send + Sync {
    fn set_leader_hint(&self, group: u64, node_id: u64);
    fn clear_leader_hint(&self, group: u64);
    fn candidate_nodes<'a>(
        &'a self,
        group: u64,
    ) -> Pin<Box<dyn Future<Output = Vec<u64>> + Send + 'a>>;
    fn call_node<'a>(
        &'a self,
        node_id: u64,
        req: &'a LockRpcRequest,
        http_timeout: Duration,
    ) -> Pin<Box<dyn Future<Output = DbResult<LockRpcResponse>> + Send + 'a>>;
}

impl LockRetryBackend for HttpLeaderLockTransport {
    fn set_leader_hint(&self, group: u64, node_id: u64) {
        self.leader_hints.insert(group, node_id);
    }
    fn clear_leader_hint(&self, group: u64) {
        self.leader_hints.remove(&group);
    }
    fn candidate_nodes<'a>(
        &'a self,
        group: u64,
    ) -> Pin<Box<dyn Future<Output = Vec<u64>> + Send + 'a>> {
        Box::pin(self.candidate_nodes(group))
    }
    fn call_node<'a>(
        &'a self,
        node_id: u64,
        req: &'a LockRpcRequest,
        http_timeout: Duration,
    ) -> Pin<Box<dyn Future<Output = DbResult<LockRpcResponse>> + Send + 'a>> {
        Box::pin(async move {
            if node_id == self.cluster.net.local() {
                Ok(self
                    .local_service
                    .handle_cluster_rpc(&self.cluster, req.clone())
                    .await)
            } else {
                self.rpc_to_node(node_id, req, http_timeout).await
            }
        })
    }
}

async fn send_with_retry<B: LockRetryBackend>(
    backend: &B,
    config: &DistributedLockConfig,
    group: u64,
    op: LockRpcOp,
) -> DbResult<LockRpcResponse> {
    let total_budget = match &op {
        LockRpcOp::Acquire { timeout_ms, .. } => {
            clamp_wait_timeout_ms(*timeout_ms).max(Duration::from_millis(50))
        }
        _ => config.rpc_timeout.max(Duration::from_millis(50)),
    };
    let deadline = safe_deadline(Instant::now(), total_budget);
    let mut backoff_ms: u64 = 10;
    let mut jitter_state: u64 =
        group.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0x517C_C1B7_2722_0A95;
    loop {
        let mut candidates = backend.candidate_nodes(group).await;
        let mut tried_in_round: HashSet<u64> = HashSet::with_capacity(candidates.len());
        let mut idx = 0usize;
        while idx < candidates.len() {
            let target = candidates[idx];
            idx += 1;
            if target == 0 || !tried_in_round.insert(target) {
                continue;
            }
            let rem_now = deadline.saturating_duration_since(Instant::now());
            let mut req_op = op.clone();
            let http_timeout = match &mut req_op {
                LockRpcOp::Acquire { timeout_ms, .. } => {
                    let rem_ms = (rem_now.as_millis().min(u64::MAX as u128) as u64).max(1);
                    *timeout_ms = (*timeout_ms).min(rem_ms);
                    Duration::from_millis(*timeout_ms)
                        .saturating_add(config.acquire_http_overhead)
                }
                _ => rem_now
                    .max(Duration::from_millis(50))
                    .min(config.rpc_timeout.max(Duration::from_millis(50))),
            };
            let req = LockRpcRequest { group, op: req_op };
            match backend.call_node(target, &req, http_timeout).await {
                Ok(LockRpcResponse::Error(LockRpcErrorKind::NotLeader { leader_node_id })) => {
                    if leader_node_id != 0 && leader_node_id != target {
                        backend.set_leader_hint(group, leader_node_id);
                        if !tried_in_round.contains(&leader_node_id) {
                            candidates.insert(idx, leader_node_id);
                        }
                    } else {
                        backend.clear_leader_hint(group);
                    }
                }
                Ok(resp) => {
                    backend.set_leader_hint(group, target);
                    return Ok(resp);
                }
                Err(_) => {
                    backend.clear_leader_hint(group);
                }
            }
            if Instant::now() >= deadline {
                break;
            }
        }
        let rem_after = deadline.saturating_duration_since(Instant::now());
        if rem_after.is_zero() {
            break;
        }
        // Exponential backoff 10ms -> 200ms with ±25% jitter.
        jitter_state = jitter_state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let quarter = (backoff_ms / 4).max(1);
        let jitter_offset = (jitter_state >> 33) % (quarter * 2 + 1);
        let sleep_ms = backoff_ms
            .saturating_sub(quarter)
            .saturating_add(jitter_offset)
            .max(1);
        tokio::time::sleep(Duration::from_millis(sleep_ms).min(rem_after)).await;
        backoff_ms = (backoff_ms * 2).min(200);
    }
    Err(DbError::ServerBusy(format!(
        "unable to reach Data-group {group} leader for distributed row lock"
    )))
}

impl LeaderLockTransport for HttpLeaderLockTransport {
    fn send<'a>(
        &'a self,
        group: u64,
        op: LockRpcOp,
    ) -> Pin<Box<dyn Future<Output = DbResult<LockRpcResponse>> + Send + 'a>> {
        Box::pin(async move {
            let local_id = self.cluster.net.local();
            // 0-hop fast path when local node is the serving Data-group leader.
            if let Some(peer) = self.cluster.net.peer(group)
                && peer.is_serving_leader()
            {
                let req = LockRpcRequest {
                    group,
                    op: op.clone(),
                };
                let resp = self
                    .local_service
                    .handle_cluster_rpc(&self.cluster, req)
                    .await;
                if !matches!(
                    resp,
                    LockRpcResponse::Error(LockRpcErrorKind::NotLeader { .. })
                ) {
                    self.leader_hints.insert(group, local_id);
                    return Ok(resp);
                }
            }
            send_with_retry(self, &self.config, group, op).await
        })
    }
}

/// Axum handler mounted on every native node's internal RPC server (`node.internal`).
/// CD-07: Authenticated with `cluster.net.verify(...)` (cluster-secret HMAC, timestamp/nonce
/// replay cache, and pinned peer mTLS leaf certificate SHA-256 verification).
pub(super) async fn handle_internal_locks(
    State(cluster): State<Arc<Cluster>>,
    leaf: Option<axum::Extension<[u8; 32]>>,
    frame: Bytes,
) -> Result<Vec<u8>, StatusCode> {
    let req = cluster
        .net
        .verify(INTERNAL_LOCKS_PATH, frame, leaf)
        .map_err(|_| StatusCode::FORBIDDEN)?;
    let lock_req: LockRpcRequest =
        serde_json::from_slice(&req.body).map_err(|_| StatusCode::BAD_REQUEST)?;
    let resp = cluster
        .lock_service()
        .handle_cluster_rpc(&cluster, lock_req)
        .await;
    let resp_bytes =
        serde_json::to_vec(&resp).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(cluster.net.reply(INTERNAL_LOCKS_PATH, &req, &resp_bytes))
}

struct RetryReleaseJob {
    group: u64,
    op: LockRpcOp,
    lease_expires_at: Instant,
}

type TxFencedHook = Arc<dyn Fn(Uuid) + Send + Sync>;
type GroupKeySeqMap = HashMap<u64, HashMap<Bytes, u64>>;
type ReleaseBatchMap = HashMap<u64, (Vec<Bytes>, Vec<u64>)>;

struct AcquireCancelGuard<'a> {
    coord: &'a NativeLockCoordinator,
    group: u64,
    tx_id: Uuid,
    key: Bytes,
    lock_seq: u64,
    was_held: bool,
    armed: bool,
}
impl Drop for AcquireCancelGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            let op = if self.was_held {
                LockRpcOp::Downgrade {
                    tx_id: self.tx_id,
                    key: self.key.clone(),
                    mode: WireLockMode::Shared,
                    lock_seq: self.lock_seq,
                }
            } else {
                LockRpcOp::Release {
                    tx_id: self.tx_id,
                    keys: vec![self.key.clone()],
                    key_seqs: vec![self.lock_seq],
                }
            };
            self.coord.enqueue_release_retry(self.group, op);
        }
    }
}

/// Per-SQL-node distributed row lock coordinator tracking per-transaction group locks with
/// monotonic `lock_seq` fencing, active lease renewal + lease-loss fencing, and per-group
/// partitioned async release retries.
pub struct NativeLockCoordinator {
    transport: Arc<dyn LeaderLockTransport>,
    tx_groups: DashMap<Uuid, GroupKeySeqMap>,
    next_lock_seq: AtomicU64,
    fenced_txs: DashMap<Uuid, Instant>,
    on_tx_fenced: RwLock<Option<TxFencedHook>>,
    config: DistributedLockConfig,
    retry_tx: tokio::sync::mpsc::Sender<RetryReleaseJob>,
    stop_tx: tokio::sync::watch::Sender<bool>,
}

impl Drop for NativeLockCoordinator {
    fn drop(&mut self) {
        let _ = self.stop_tx.send(true);
    }
}

impl NativeLockCoordinator {
    pub fn new(transport: Arc<dyn LeaderLockTransport>, lease_ttl: Duration) -> Arc<Self> {
        let config = DistributedLockConfig {
            lease_ttl,
            ..DistributedLockConfig::default()
        };
        Self::with_config(transport, config)
    }

    pub fn with_config(
        transport: Arc<dyn LeaderLockTransport>,
        config: DistributedLockConfig,
    ) -> Arc<Self> {
        let (retry_tx, mut retry_rx) =
            tokio::sync::mpsc::channel::<RetryReleaseJob>(config.release_retry_queue_cap.max(16));
        let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
        let coord = Arc::new(Self {
            transport: transport.clone(),
            tx_groups: DashMap::new(),
            next_lock_seq: AtomicU64::new(0),
            fenced_txs: DashMap::new(),
            on_tx_fenced: RwLock::new(None),
            config: config.clone(),
            retry_tx,
            stop_tx,
        });
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            // 1. Background lease-renewal worker: renews all active `(tx_id, groups)` every `ttl / 3`,
            //    fences/aborts transactions on lease loss or eviction, runs `join_all` inside
            //    `tokio::select!` with shutdown, and bounds per-RPC timeout strictly `< renew_interval()`.
            let weak = Arc::downgrade(&coord);
            let mut renew_stop = stop_rx.clone();
            let renew_every = config.renew_interval();
            let lease_ttl = clamp_lease_ttl(config.lease_ttl);
            let lease_ttl_ms = lease_ttl.as_millis().min(MAX_LOCK_LEASE_TTL_MS as u128) as u64;
            let renew_rpc_timeout = {
                let strict_lt = renew_every
                    .saturating_sub(Duration::from_millis(1))
                    .max(Duration::from_millis(1));
                (renew_every * 4 / 5)
                    .max(Duration::from_millis(1))
                    .min(strict_lt)
                    .min(config.rpc_timeout.max(Duration::from_millis(1)))
            };
            handle.spawn(async move {
                let mut ticker = tokio::time::interval_at(
                    tokio::time::Instant::now() + renew_every,
                    renew_every,
                );
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                let mut first_failure_at: HashMap<(Uuid, u64), Instant> = HashMap::new();
                loop {
                    tokio::select! {
                        biased;
                        _ = crate::tls::wait_shutdown(&mut renew_stop) => break,
                        _ = ticker.tick() => {
                            let Some(c) = weak.upgrade() else { break; };
                            let active: Vec<(Uuid, Vec<u64>)> = c
                                .tx_groups
                                .iter()
                                .map(|e| (*e.key(), e.value().keys().copied().collect()))
                                .filter(|(_, gs): &(Uuid, Vec<u64>)| !gs.is_empty())
                                .collect();
                            if active.is_empty() {
                                first_failure_at.clear();
                                continue;
                            }
                            let active_pairs: HashSet<(Uuid, u64)> = active
                                .iter()
                                .flat_map(|(tx_id, gs)| gs.iter().map(move |&g| (*tx_id, g)))
                                .collect();
                            first_failure_at.retain(|k, _| active_pairs.contains(k));

                            let futs = active.into_iter().flat_map(|(tx_id, groups)| {
                                let transport = c.transport.clone();
                                groups.into_iter().map(move |group| {
                                    let transport = transport.clone();
                                    async move {
                                        let outcome = tokio::time::timeout(
                                            renew_rpc_timeout,
                                            transport.send(
                                                group,
                                                LockRpcOp::Renew {
                                                    tx_id,
                                                    group_id: group,
                                                    ttl_ms: lease_ttl_ms,
                                                },
                                            ),
                                        )
                                        .await;
                                        (tx_id, group, outcome)
                                    }
                                })
                            });
                            let results = tokio::select! {
                                biased;
                                _ = crate::tls::wait_shutdown(&mut renew_stop) => break,
                                res = futures::future::join_all(futs) => res,
                            };
                            for (tx_id, group, outcome) in results {
                                match outcome {
                                    Ok(Ok(LockRpcResponse::Acquired(true) | LockRpcResponse::Ok)) => {
                                        first_failure_at.remove(&(tx_id, group));
                                    }
                                    Ok(Ok(LockRpcResponse::Acquired(false))) => {
                                        tracing::warn!(
                                            %tx_id,
                                            group,
                                            "CD-04: distributed lock lease expired/evicted on leader; fencing transaction"
                                        );
                                        first_failure_at.retain(|&(id, _), _| id != tx_id);
                                        c.mark_tx_fenced(tx_id, Some(group));
                                    }
                                    Ok(Ok(LockRpcResponse::Error(LockRpcErrorKind::Fenced(reason)))) => {
                                        tracing::warn!(
                                            %tx_id,
                                            group,
                                            %reason,
                                            "CD-04: distributed lock lease fenced by leader; fencing transaction"
                                        );
                                        first_failure_at.retain(|&(id, _), _| id != tx_id);
                                        c.mark_tx_fenced(tx_id, Some(group));
                                    }
                                    other => {
                                        let first = *first_failure_at
                                            .entry((tx_id, group))
                                            .or_insert_with(Instant::now);
                                        if first.elapsed() >= lease_ttl {
                                            tracing::warn!(
                                                %tx_id,
                                                group,
                                                ?other,
                                                "CD-04: consecutive lock lease renewal failures exceeded lease_ttl; fencing transaction"
                                            );
                                            first_failure_at.retain(|&(id, _), _| id != tx_id);
                                            c.mark_tx_fenced(tx_id, Some(group));
                                        } else {
                                            tracing::debug!(
                                                %tx_id,
                                                group,
                                                ?other,
                                                "distributed lock lease renewal failed transiently"
                                            );
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            });
            // 2. CD-06: Per-group partitioned async release-retry dispatcher so one unreachable
            //    group can never head-of-line block releases for healthy groups.
            let mut retry_stop = stop_rx;
            let retry_attempts = config.release_retry_attempts;
            let retry_handle = handle.clone();
            handle.spawn(async move {
                let mut group_workers: HashMap<u64, tokio::sync::mpsc::Sender<RetryReleaseJob>> =
                    HashMap::new();
                loop {
                    let job = tokio::select! {
                        biased;
                        _ = crate::tls::wait_shutdown(&mut retry_stop) => break,
                        item = retry_rx.recv() => match item {
                            Some(j) => j,
                            None => break,
                        }
                    };
                    if group_workers.len() > 256 {
                        group_workers.retain(|_, tx| !tx.is_closed());
                    }
                    let group = job.group;
                    let worker_tx = match group_workers.get(&group) {
                        Some(tx) if !tx.is_closed() => tx.clone(),
                        _ => {
                            let (gtx, mut grx) =
                                tokio::sync::mpsc::channel::<RetryReleaseJob>(PER_GROUP_RETRY_QUEUE_CAP);
                            let t = transport.clone();
                            let mut gstop = retry_stop.clone();
                            retry_handle.spawn(async move {
                                loop {
                                    let gjob = tokio::select! {
                                        biased;
                                        _ = crate::tls::wait_shutdown(&mut gstop) => break,
                                        res = tokio::time::timeout(RETRY_WORKER_IDLE_TIMEOUT, grx.recv()) => match res {
                                            Ok(Some(j)) => j,
                                            _ => break,
                                        }
                                    };
                                    let mut delay_ms = 25u64;
                                    let mut succeeded = false;
                                    for attempt in 1..=retry_attempts {
                                        if Instant::now() >= gjob.lease_expires_at {
                                            break;
                                        }
                                        tokio::select! {
                                            biased;
                                            _ = crate::tls::wait_shutdown(&mut gstop) => return,
                                            _ = tokio::time::sleep(Duration::from_millis(delay_ms)) => {}
                                        }
                                        if Instant::now() >= gjob.lease_expires_at {
                                            break;
                                        }
                                        match t.send(gjob.group, gjob.op.clone()).await {
                                            Ok(LockRpcResponse::Ok | LockRpcResponse::Acquired(_)) => {
                                                succeeded = true;
                                                break;
                                            }
                                            Ok(LockRpcResponse::Error(kind)) => {
                                                tracing::warn!(
                                                    group = gjob.group,
                                                    attempt,
                                                    ?kind,
                                                    "distributed lock async release retry returned error"
                                                );
                                            }
                                            Err(e) => {
                                                tracing::warn!(
                                                    group = gjob.group,
                                                    attempt,
                                                    %e,
                                                    "distributed lock async release retry failed"
                                                );
                                            }
                                        }
                                        delay_ms = (delay_ms * 2).min(500);
                                    }
                                    if !succeeded {
                                        tracing::warn!(
                                            group = gjob.group,
                                            "distributed lock release retries exhausted; leader lease expiry will reclaim"
                                        );
                                    }
                                }
                            });
                            group_workers.insert(group, gtx.clone());
                            gtx
                        }
                    };
                    if let Err(e) = worker_tx.try_send(job) {
                        tracing::warn!(
                            group,
                            %e,
                            "per-group distributed lock release retry queue full; relying on lease TTL"
                        );
                    }
                }
            });
        }
        coord
    }

    /// Register a callback invoked immediately whenever a transaction loses its distributed lock lease.
    pub fn set_on_tx_fenced(&self, cb: TxFencedHook) {
        *self.on_tx_fenced.write() = Some(cb);
    }

    /// True if `tx_id` was fenced due to lease expiry, leader failover eviction, or renewal failure.
    pub fn is_tx_fenced(&self, tx_id: Uuid) -> bool {
        !self.fenced_txs.is_empty() && self.fenced_txs.contains_key(&tx_id)
    }

    fn mark_tx_fenced(&self, tx_id: Uuid, lost_group: Option<u64>) {
        let now = Instant::now();
        if self.fenced_txs.len() >= MAX_FENCED_TXS {
            self.fenced_txs
                .retain(|_, ts| now.saturating_duration_since(*ts) < FENCED_TX_TTL);
            if self.fenced_txs.len() >= MAX_FENCED_TXS {
                let victims: Vec<Uuid> = self
                    .fenced_txs
                    .iter()
                    .take(MAX_FENCED_TXS / 4)
                    .map(|e| *e.key())
                    .collect();
                for v in victims {
                    self.fenced_txs.remove(&v);
                }
            }
        }
        self.fenced_txs.insert(tx_id, now);
        // Prune `tx_id` from `tx_groups` and asynchronously release any other groups still held.
        if let Some((_, groups)) = self.tx_groups.remove(&tx_id) {
            for g in groups.into_keys() {
                if Some(g) != lost_group {
                    self.enqueue_release_retry(g, LockRpcOp::ReleaseTx { tx_id });
                }
            }
        }
        if let Some(cb) = self.on_tx_fenced.read().clone() {
            cb(tx_id);
        }
    }

    /// Stop background lease-renewal and release-retry workers (also invoked automatically on `Drop`).
    pub fn shutdown(&self) {
        let _ = self.stop_tx.send(true);
    }

    /// Number of transactions currently tracked in `tx_groups` (must return 0 once all txns finish).
    pub fn tracked_tx_count(&self) -> usize {
        self.tx_groups.len()
    }

    fn alloc_lock_seq(&self) -> u64 {
        self.next_lock_seq.fetch_add(1, Ordering::AcqRel) + 1
    }

    fn enqueue_release_retry(&self, group: u64, op: LockRpcOp) {
        let job = RetryReleaseJob {
            group,
            op,
            lease_expires_at: safe_deadline(Instant::now(), clamp_lease_ttl(self.config.lease_ttl)),
        };
        if let Err(e) = self.retry_tx.try_send(job) {
            tracing::warn!(
                group,
                %e,
                "distributed lock release retry queue full or closed; relying on lease TTL"
            );
        }
    }

    pub async fn acquire(
        &self,
        group: u64,
        tx_id: Uuid,
        key: Bytes,
        exclusive: bool,
        timeout: Duration,
    ) -> DbResult<()> {
        if self.is_tx_fenced(tx_id) {
            return Err(DbError::WriterFenced);
        }
        let lock_seq = self.alloc_lock_seq();
        let was_held = self
            .tx_groups
            .get(&tx_id)
            .is_some_and(|m| m.get(&group).is_some_and(|ks| ks.contains_key(&key)));
        let mut cancel_guard = AcquireCancelGuard {
            coord: self,
            group,
            tx_id,
            key: key.clone(),
            lock_seq,
            was_held,
            armed: true,
        };
        let op = LockRpcOp::Acquire {
            tx_id,
            key: key.clone(),
            mode: if exclusive {
                WireLockMode::Exclusive
            } else {
                WireLockMode::Shared
            },
            timeout_ms: timeout
                .as_millis()
                .min(MAX_LOCK_LEASE_TTL_MS as u128) as u64,
            lease_ttl_ms: clamp_lease_ttl(self.config.lease_ttl)
                .as_millis()
                .min(MAX_LOCK_LEASE_TTL_MS as u128) as u64,
            lock_seq,
        };
        match self.transport.send(group, op).await {
            Ok(LockRpcResponse::Ok | LockRpcResponse::Acquired(true)) => {
                if self.is_tx_fenced(tx_id) {
                    // Lease was fenced concurrently; leave cancel_guard armed to release this key.
                    return Err(DbError::WriterFenced);
                }
                cancel_guard.armed = false;
                self.tx_groups
                    .entry(tx_id)
                    .or_default()
                    .entry(group)
                    .or_default()
                    .insert(key, lock_seq);
                Ok(())
            }
            Ok(LockRpcResponse::Acquired(false)) => {
                cancel_guard.armed = false;
                Err(DbError::LockWaitTimeout)
            }
            Ok(LockRpcResponse::Error(kind)) => {
                cancel_guard.armed = false;
                if matches!(kind, LockRpcErrorKind::Fenced(_)) {
                    self.mark_tx_fenced(tx_id, Some(group));
                }
                Err(map_rpc_to_err(kind))
            }
            Err(e) => {
                // Keep `cancel_guard` armed on transport/timeout errors in case the leader
                // granted the lock right before the HTTP call failed/timed out!
                Err(e)
            }
        }
    }

    pub async fn try_acquire(
        &self,
        group: u64,
        tx_id: Uuid,
        key: Bytes,
        exclusive: bool,
    ) -> DbResult<bool> {
        if self.is_tx_fenced(tx_id) {
            return Err(DbError::WriterFenced);
        }
        let lock_seq = self.alloc_lock_seq();
        let was_held = self
            .tx_groups
            .get(&tx_id)
            .is_some_and(|m| m.get(&group).is_some_and(|ks| ks.contains_key(&key)));
        let mut cancel_guard = AcquireCancelGuard {
            coord: self,
            group,
            tx_id,
            key: key.clone(),
            lock_seq,
            was_held,
            armed: true,
        };
        let op = LockRpcOp::TryAcquire {
            tx_id,
            key: key.clone(),
            mode: if exclusive {
                WireLockMode::Exclusive
            } else {
                WireLockMode::Shared
            },
            lease_ttl_ms: clamp_lease_ttl(self.config.lease_ttl)
                .as_millis()
                .min(MAX_LOCK_LEASE_TTL_MS as u128) as u64,
            lock_seq,
        };
        match self.transport.send(group, op).await {
            Ok(LockRpcResponse::Acquired(true) | LockRpcResponse::Ok) => {
                if self.is_tx_fenced(tx_id) {
                    return Err(DbError::WriterFenced);
                }
                cancel_guard.armed = false;
                self.tx_groups
                    .entry(tx_id)
                    .or_default()
                    .entry(group)
                    .or_default()
                    .insert(key, lock_seq);
                Ok(true)
            }
            Ok(LockRpcResponse::Acquired(false)) => {
                cancel_guard.armed = false;
                Ok(false)
            }
            Ok(LockRpcResponse::Error(kind)) => {
                cancel_guard.armed = false;
                if matches!(kind, LockRpcErrorKind::Fenced(_)) {
                    self.mark_tx_fenced(tx_id, Some(group));
                }
                Err(map_rpc_to_err(kind))
            }
            Err(e) => Err(e),
        }
    }

    pub async fn downgrade(
        &self,
        group: u64,
        tx_id: Uuid,
        key: Bytes,
        exclusive: bool,
    ) -> DbResult<()> {
        if exclusive {
            return Err(DbError::SemanticError(
                "lock downgrade only permits Shared mode".into(),
            ));
        }
        // Resolve authoritative owning group & granted lock_seq from `tx_groups` first
        // so partition splits/drops never misroute a downgrade.
        let (target_group, lock_seq) = self
            .tx_groups
            .get(&tx_id)
            .and_then(|groups| {
                groups
                    .iter()
                    .find_map(|(&g, ks)| ks.get(&key).map(|&seq| (g, seq)))
            })
            .unwrap_or((group, 0));
        let op = LockRpcOp::Downgrade {
            tx_id,
            key,
            mode: WireLockMode::Shared,
            lock_seq,
        };
        match self.transport.send(target_group, op.clone()).await {
            Ok(LockRpcResponse::Ok | LockRpcResponse::Acquired(_)) => Ok(()),
            Ok(LockRpcResponse::Error(kind)) => {
                tracing::warn!(%tx_id, group = target_group, ?kind, "distributed lock downgrade RPC failed; enqueuing retry");
                self.enqueue_release_retry(target_group, op);
                Ok(())
            }
            Err(e) => {
                tracing::warn!(%tx_id, group = target_group, %e, "distributed lock downgrade RPC failed; enqueuing retry");
                self.enqueue_release_retry(target_group, op);
                Ok(())
            }
        }
    }

    /// Release specific keys for `tx_id`, resolving owning groups and `lock_seq` counters from
    /// `self.tx_groups` rather than trusting caller-recomputed post-split/post-drop group IDs.
    pub async fn release_keys(
        &self,
        tx_id: Uuid,
        keys: Vec<Bytes>,
        fallback_route: impl Fn(&[u8]) -> Option<u64>,
    ) -> DbResult<()> {
        if keys.is_empty() {
            return self.release_tx_all_groups(tx_id).await;
        }
        let mut actual_grouped: ReleaseBatchMap = HashMap::new();
        let mut unrecorded: Vec<Bytes> = Vec::new();
        {
            let mut empty_tx = false;
            if let Some(mut entry) = self.tx_groups.get_mut(&tx_id) {
                for k in keys {
                    let mut found = false;
                    let mut emptied_groups = Vec::new();
                    for (&rec_group, kmap) in entry.iter_mut() {
                        if let Some(seq) = kmap.remove(&k) {
                            found = true;
                            let slot = actual_grouped.entry(rec_group).or_default();
                            slot.0.push(k.clone());
                            slot.1.push(seq);
                            if kmap.is_empty() {
                                emptied_groups.push(rec_group);
                            }
                        }
                    }
                    for eg in emptied_groups {
                        entry.remove(&eg);
                    }
                    if !found {
                        unrecorded.push(k);
                    }
                }
                empty_tx = entry.is_empty();
            } else {
                unrecorded = keys;
            }
            if empty_tx {
                self.tx_groups.remove_if(&tx_id, |_, m| m.is_empty());
            }
        }
        for k in unrecorded {
            if let Some(gid) = fallback_route(&k) {
                let slot = actual_grouped.entry(gid).or_default();
                slot.0.push(k);
                slot.1.push(0);
            }
        }
        if actual_grouped.is_empty() {
            return Ok(());
        }
        self.dispatch_release_batches(tx_id, actual_grouped).await
    }

    pub async fn release_grouped(
        &self,
        tx_id: Uuid,
        grouped: HashMap<u64, Vec<Bytes>>,
    ) -> DbResult<()> {
        if grouped.is_empty() {
            return self.release_tx_all_groups(tx_id).await;
        }
        // CD-05: Look up target groups & granted `lock_seq` from `self.tx_groups` first so
        // partition splits, placement moves, or DROP TABLE rerouting can never leave a lock
        // stranded in `tx_groups` renewing forever!
        let mut actual_grouped: ReleaseBatchMap = HashMap::new();
        let mut unrecorded: Vec<(u64, Bytes)> = Vec::new();
        {
            let mut empty_tx = false;
            if let Some(mut entry) = self.tx_groups.get_mut(&tx_id) {
                for (caller_group, keys) in grouped {
                    for k in keys {
                        let mut found = false;
                        let mut emptied_groups = Vec::new();
                        for (&rec_group, kmap) in entry.iter_mut() {
                            if let Some(seq) = kmap.remove(&k) {
                                found = true;
                                let slot = actual_grouped.entry(rec_group).or_default();
                                slot.0.push(k.clone());
                                slot.1.push(seq);
                                if kmap.is_empty() {
                                    emptied_groups.push(rec_group);
                                }
                            }
                        }
                        for eg in emptied_groups {
                            entry.remove(&eg);
                        }
                        if !found {
                            unrecorded.push((caller_group, k));
                        }
                    }
                }
                empty_tx = entry.is_empty();
            } else {
                for (caller_group, keys) in grouped {
                    for k in keys {
                        unrecorded.push((caller_group, k));
                    }
                }
            }
            if empty_tx {
                self.tx_groups.remove_if(&tx_id, |_, m| m.is_empty());
            }
        }
        for (caller_group, k) in unrecorded {
            let slot = actual_grouped.entry(caller_group).or_default();
            slot.0.push(k);
            slot.1.push(0);
        }
        self.dispatch_release_batches(tx_id, actual_grouped).await
    }

    async fn dispatch_release_batches(
        &self,
        tx_id: Uuid,
        batches: ReleaseBatchMap,
    ) -> DbResult<()> {
        let futs = batches.into_iter().map(|(group, (keys, key_seqs))| async move {
            let op = LockRpcOp::Release {
                tx_id,
                keys,
                key_seqs,
            };
            match self.transport.send(group, op.clone()).await {
                Ok(LockRpcResponse::Ok | LockRpcResponse::Acquired(_)) => {}
                Ok(LockRpcResponse::Error(kind)) => {
                    tracing::warn!(
                        %tx_id,
                        group,
                        ?kind,
                        "distributed lock Release RPC returned error; enqueuing retry"
                    );
                    self.enqueue_release_retry(group, op);
                }
                Err(e) => {
                    tracing::warn!(
                        %tx_id,
                        group,
                        %e,
                        "distributed lock Release RPC failed transiently; enqueuing retry"
                    );
                    self.enqueue_release_retry(group, op);
                }
            }
        });
        futures::future::join_all(futs).await;
        Ok(())
    }

    pub async fn release_tx_all_groups(&self, tx_id: Uuid) -> DbResult<()> {
        let Some((_, groups)) = self.tx_groups.remove(&tx_id) else {
            return Ok(());
        };
        let futs = groups.into_keys().map(|group| async move {
            let op = LockRpcOp::ReleaseTx { tx_id };
            match self.transport.send(group, op.clone()).await {
                Ok(LockRpcResponse::Ok | LockRpcResponse::Acquired(_)) => {}
                Ok(LockRpcResponse::Error(kind)) => {
                    tracing::warn!(
                        %tx_id,
                        group,
                        ?kind,
                        "distributed lock ReleaseTx RPC returned error; enqueuing retry"
                    );
                    self.enqueue_release_retry(group, op);
                }
                Err(e) => {
                    tracing::warn!(
                        %tx_id,
                        group,
                        %e,
                        "distributed lock ReleaseTx RPC failed transiently; enqueuing retry"
                    );
                    self.enqueue_release_retry(group, op);
                }
            }
        });
        futures::future::join_all(futs).await;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use simpledb_catalog::txn::DistributedLockClient;
    use simpledb_common::codec::encode_row_key;
    use simpledb_common::Datum;

    /// In-memory transport simulating multiple SQL nodes targeting a single Data-group leader.
    struct SimulatedLeaderTransport {
        leader: Arc<LeaderLockService>,
        term: Arc<AtomicU64>,
    }

    impl LeaderLockTransport for SimulatedLeaderTransport {
        fn send<'a>(
            &'a self,
            group: u64,
            op: LockRpcOp,
        ) -> Pin<Box<dyn Future<Output = DbResult<LockRpcResponse>> + Send + 'a>> {
            let term = self.term.load(Ordering::Acquire);
            Box::pin(async move { Ok(self.leader.handle_for_term(group, term, op).await) })
        }
    }

    /// Adapter exposing a simulated SQL node's `NativeLockCoordinator` to `LockManager`.
    struct NodeLockClient {
        coord: Arc<NativeLockCoordinator>,
        group_id: u64,
    }
    impl DistributedLockClient for NodeLockClient {
        fn acquire<'a>(
            &'a self,
            tx_id: Uuid,
            key: Bytes,
            mode: LockMode,
            timeout: Duration,
        ) -> Pin<Box<dyn Future<Output = DbResult<()>> + Send + 'a>> {
            Box::pin(async move {
                self.coord
                    .acquire(self.group_id, tx_id, key, mode == LockMode::Exclusive, timeout)
                    .await
            })
        }
        fn try_acquire<'a>(
            &'a self,
            tx_id: Uuid,
            key: Bytes,
            mode: LockMode,
        ) -> Pin<Box<dyn Future<Output = DbResult<bool>> + Send + 'a>> {
            Box::pin(async move {
                self.coord
                    .try_acquire(self.group_id, tx_id, key, mode == LockMode::Exclusive)
                    .await
            })
        }
        fn release<'a>(
            &'a self,
            tx_id: Uuid,
            keys: Vec<Bytes>,
        ) -> Pin<Box<dyn Future<Output = DbResult<()>> + Send + 'a>> {
            Box::pin(async move {
                self.coord
                    .release_grouped(tx_id, HashMap::from([(self.group_id, keys)]))
                    .await
            })
        }
        fn release_tx<'a>(
            &'a self,
            tx_id: Uuid,
            _keys: Vec<Bytes>,
        ) -> Pin<Box<dyn Future<Output = DbResult<()>> + Send + 'a>> {
            Box::pin(async move { self.coord.release_tx_all_groups(tx_id).await })
        }
        fn downgrade<'a>(
            &'a self,
            tx_id: Uuid,
            key: Bytes,
            to_mode: LockMode,
        ) -> Pin<Box<dyn Future<Output = DbResult<()>> + Send + 'a>> {
            Box::pin(async move {
                self.coord
                    .downgrade(self.group_id, tx_id, key, to_mode == LockMode::Exclusive)
                    .await
            })
        }
        fn is_tx_fenced(&self, tx_id: Uuid) -> bool {
            self.coord.is_tx_fenced(tx_id)
        }
        fn handles_cancel_release(&self) -> bool {
            true
        }
    }

    type TwoSqlNodesFixture = (
        Arc<LeaderLockService>,
        Arc<AtomicU64>,
        Arc<NativeLockCoordinator>,
        Arc<NativeLockCoordinator>,
        Arc<LockManager>,
        Arc<LockManager>,
    );

    fn make_two_sql_nodes(lease_ttl: Duration) -> TwoSqlNodesFixture {
        let leader = LeaderLockService::new();
        let term = Arc::new(AtomicU64::new(1));
        let make_node = || {
            let transport = Arc::new(SimulatedLeaderTransport {
                leader: leader.clone(),
                term: term.clone(),
            });
            let coord = NativeLockCoordinator::new(transport, lease_ttl);
            let lm = Arc::new(LockManager::with_distributed(Arc::new(NodeLockClient {
                coord: coord.clone(),
                group_id: 2,
            })));
            (coord, lm)
        };
        let (coord_a, node_a) = make_node();
        let (coord_b, node_b) = make_node();
        (leader, term, coord_a, coord_b, node_a, node_b)
    }

    #[tokio::test]
    async fn two_sql_nodes_for_update_blocks_and_skip_locked_skips_locked_rows() {
        let (leader, _term, coord_a, coord_b, node_a, node_b) =
            make_two_sql_nodes(Duration::from_secs(30));
        let tx_a = Uuid::new_v4();
        let tx_b = Uuid::new_v4();
        let k1 = encode_row_key(1, 10, &[Datum::Int64(1)]);
        let k2 = encode_row_key(1, 10, &[Datum::Int64(2)]);

        // SQL Node A acquires FOR UPDATE on row k1.
        node_a
            .lock(tx_a, k1.clone(), LockMode::Exclusive, Duration::from_secs(2))
            .await
            .unwrap();

        // SQL Node B executes SKIP LOCKED / NOWAIT across [k1, k2]: skips k1, claims k2!
        assert!(
            !node_b
                .try_lock_async(tx_b, k1.clone(), LockMode::Exclusive)
                .await
                .unwrap(),
            "Node B SKIP LOCKED must skip k1 locked by Node A"
        );
        assert!(
            node_b
                .try_lock_async(tx_b, k2.clone(), LockMode::Exclusive)
                .await
                .unwrap(),
            "Node B SKIP LOCKED must claim unlocked k2"
        );

        // SQL Node B blocking FOR UPDATE on k1 MUST wait until Node A commits/releases k1.
        let nb = node_b.clone();
        let k1_w = k1.clone();
        let waiter = tokio::spawn(async move {
            nb.lock(tx_b, k1_w, LockMode::Exclusive, Duration::from_secs(2))
                .await
        });
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert!(
            !waiter.is_finished(),
            "Node B FOR UPDATE must block while Node A holds leader lock"
        );

        // Node A commits -> releases k1 -> Node B unblocks immediately.
        node_a.release_all_async(tx_a, std::slice::from_ref(&k1)).await;
        waiter.await.unwrap().unwrap();

        // Cleanup Node B -> leader has zero held entries and coordinators leak zero tx_groups entries!
        node_b.release_all_async(tx_b, &[k1, k2]).await;
        assert_eq!(leader.held_entry_count(2), 0);
        assert_eq!(node_a.held_entry_count(), 0);
        assert_eq!(node_b.held_entry_count(), 0);
        assert_eq!(coord_a.tracked_tx_count(), 0, "LOCK-3: coord_a must not leak tx_groups");
        assert_eq!(coord_b.tracked_tx_count(), 0, "LOCK-3: coord_b must not leak tx_groups");
    }

    #[tokio::test]
    async fn two_sql_nodes_for_share_concurrent_deadlock_timeout_and_lease_expiry() {
        let (leader, term, _coord_a, _coord_b, node_a, node_b) =
            make_two_sql_nodes(Duration::from_millis(80));
        let k1 = encode_row_key(1, 10, &[Datum::Int64(101)]);
        let k2 = encode_row_key(1, 10, &[Datum::Int64(102)]);

        // 1. Two SQL nodes acquiring FOR SHARE on k1 both succeed concurrently.
        let s_a = Uuid::new_v4();
        let s_b = Uuid::new_v4();
        let x_c = Uuid::new_v4();
        node_a
            .lock(s_a, k1.clone(), LockMode::Shared, Duration::from_secs(2))
            .await
            .unwrap();
        node_b
            .lock(s_b, k1.clone(), LockMode::Shared, Duration::from_secs(2))
            .await
            .unwrap();
        // Exclusive NOWAIT fails while shared locks are held, and short timeout times out.
        assert!(!node_b.try_lock_async(x_c, k1.clone(), LockMode::Exclusive).await.unwrap());
        let to_err = node_b
            .lock(x_c, k1.clone(), LockMode::Exclusive, Duration::from_millis(30))
            .await
            .unwrap_err();
        assert!(matches!(to_err, DbError::LockWaitTimeout));
        node_a.release_all_async(s_a, std::slice::from_ref(&k1)).await;
        node_b.release_all_async(s_b, std::slice::from_ref(&k1)).await;

        // 2. Cross-node deadlock on the same Data-group leader is detected immediately!
        let d_a = Uuid::new_v4();
        let d_b = Uuid::new_v4();
        node_a
            .lock(d_a, k1.clone(), LockMode::Exclusive, Duration::from_secs(2))
            .await
            .unwrap();
        node_b
            .lock(d_b, k2.clone(), LockMode::Exclusive, Duration::from_secs(2))
            .await
            .unwrap();
        let na = node_a.clone();
        let k2_w = k2.clone();
        let h_a = tokio::spawn(async move {
            na.lock(d_a, k2_w, LockMode::Exclusive, Duration::from_secs(2))
                .await
        });
        tokio::time::sleep(Duration::from_millis(25)).await;
        let dl_err = node_b
            .lock(d_b, k1.clone(), LockMode::Exclusive, Duration::from_secs(2))
            .await
            .unwrap_err();
        assert!(matches!(dl_err, DbError::Deadlock), "expected cross-node Deadlock, got {dl_err:?}");
        node_b.release_all_async(d_b, std::slice::from_ref(&k2)).await;
        h_a.await.unwrap().unwrap();
        node_a.release_all_async(d_a, &[k1.clone(), k2.clone()]).await;

        // 3. Crashed SQL node stops renewing leases -> lease TTL expiry frees leader lock for Node B.
        let crashed_transport = Arc::new(SimulatedLeaderTransport {
            leader: leader.clone(),
            term: term.clone(),
        });
        let crashed_coord = NativeLockCoordinator::new(crashed_transport, Duration::from_millis(80));
        let crashed_node = Arc::new(LockManager::with_distributed(Arc::new(NodeLockClient {
            coord: crashed_coord.clone(),
            group_id: 2,
        })));
        let crashed = Uuid::new_v4();
        let survivor = Uuid::new_v4();
        crashed_node
            .lock(crashed, k1.clone(), LockMode::Exclusive, Duration::from_secs(2))
            .await
            .unwrap();
        // Simulate process crash by stopping the crashed node's lease renewal worker without releasing.
        crashed_coord.shutdown();
        assert!(!node_b.try_lock_async(survivor, k1.clone(), LockMode::Exclusive).await.unwrap());
        tokio::time::sleep(Duration::from_millis(120)).await;
        assert!(
            node_b
                .try_lock_async(survivor, k1.clone(), LockMode::Exclusive)
                .await
                .unwrap(),
            "expired lease from crashed node must be reaped automatically"
        );
        node_b.release_all_async(survivor, std::slice::from_ref(&k1)).await;

        // 4. Raft leadership term bump clears stale leases from prior term.
        let old_tx = Uuid::new_v4();
        let new_tx = Uuid::new_v4();
        node_a
            .lock(old_tx, k2.clone(), LockMode::Exclusive, Duration::from_secs(2))
            .await
            .unwrap();
        term.store(2, Ordering::Release);
        assert!(
            node_b
                .try_lock_async(new_tx, k2.clone(), LockMode::Exclusive)
                .await
                .unwrap(),
            "term change must clear stale leases from prior term"
        );
        node_b.release_all_async(new_tx, &[k2]).await;
        assert_eq!(leader.held_entry_count(2), 0);
    }

    #[tokio::test]
    async fn internal_lock_http_endpoint_enforces_cluster_hmac_replay_and_remote_mutex() {
        use axum::{Router, extract::State, http::StatusCode, routing::post};
        use simpledb_common::native::ClusterSpec;
        use simpledb_consensus::transport::Network;

        let service = LeaderLockService::new();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut spec = ClusterSpec::parse(include_bytes!(
            "../../../../deploy/native/cluster.example.json"
        ))
        .unwrap();
        let bound_internal = format!("http://{addr}");
        for n in &mut spec.nodes {
            n.peer_cert_sha256 = None;
            if n.id == 2 {
                n.internal = bound_internal.clone();
            } else if n.internal == bound_internal {
                n.internal = format!("http://127.0.0.1:{}", 19_200 + n.id);
            }
        }
        let cluster_secret = [42u8; 32];
        let server_net = Network::new(&spec, 2, &cluster_secret).unwrap();
        let client_net = Network::new(&spec, 1, &cluster_secret).unwrap();
        let rogue_net = Network::new(&spec, 1, &[99u8; 32]).unwrap();
        let captured_frame = Arc::new(Mutex::new(None::<Bytes>));

        type LockTestState = (Arc<LeaderLockService>, Network, Arc<Mutex<Option<Bytes>>>);
        async fn handler(
            State((svc, net, cap)): State<LockTestState>,
            leaf: Option<axum::Extension<[u8; 32]>>,
            frame: Bytes,
        ) -> Result<Vec<u8>, StatusCode> {
            {
                let mut g = cap.lock();
                if g.is_none() {
                    *g = Some(frame.clone());
                }
            }
            let req = net
                .verify(INTERNAL_LOCKS_PATH, frame, leaf)
                .map_err(|_| StatusCode::FORBIDDEN)?;
            let lock_req: LockRpcRequest =
                serde_json::from_slice(&req.body).map_err(|_| StatusCode::BAD_REQUEST)?;
            let resp = svc.handle_for_term(lock_req.group, 1, lock_req.op).await;
            let body = serde_json::to_vec(&resp).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
            Ok(net.reply(INTERNAL_LOCKS_PATH, &req, &body))
        }

        let app = Router::new()
            .route(INTERNAL_LOCKS_PATH, post(handler))
            .with_state((service.clone(), server_net.clone(), captured_frame.clone()));
        let srv = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let url = format!("http://{addr}{INTERNAL_LOCKS_PATH}");
        let raw_client = reqwest::Client::new();
        let tx1 = Uuid::new_v4();
        let tx2 = Uuid::new_v4();
        let key = Bytes::from_static(b"row_http_1");

        // 1. Unauthenticated raw JSON request MUST be rejected (403 Forbidden).
        let unauth = raw_client
            .post(&url)
            .json(&LockRpcRequest {
                group: 2,
                op: LockRpcOp::TryAcquire {
                    tx_id: tx1,
                    key: key.clone(),
                    mode: WireLockMode::Exclusive,
                    lease_ttl_ms: 5_000,
                    lock_seq: 1,
                },
            })
            .send()
            .await
            .unwrap();
        assert_eq!(unauth.status(), StatusCode::FORBIDDEN);
        *captured_frame.lock() = None;

        // 2. Rogue peer holding ClusterSpec (including bootstrap_id) but WRONG cluster secret MUST fail!
        let rogue_body = serde_json::to_vec(&LockRpcRequest {
            group: 2,
            op: LockRpcOp::TryAcquire {
                tx_id: tx1,
                key: key.clone(),
                mode: WireLockMode::Exclusive,
                lease_ttl_ms: 5_000,
                lock_seq: 1,
            },
        })
        .unwrap();
        assert!(
            rogue_net
                .call_lane(
                    TransportLane::Oltp,
                    2,
                    INTERNAL_LOCKS_PATH,
                    &rogue_body,
                    Duration::from_secs(2),
                )
                .await
                .is_err(),
            "CD-07: peer without cluster secret must be rejected"
        );
        *captured_frame.lock() = None;

        // 3. Authenticated cluster-secret HMAC RPC succeeds for tx1, blocks tx2, and rejects replay!
        let call_rpc = |op: LockRpcOp| {
            let net = client_net.clone();
            async move {
                let body = serde_json::to_vec(&LockRpcRequest { group: 2, op }).unwrap();
                let reply = net
                    .call_lane(
                        TransportLane::Oltp,
                        2,
                        INTERNAL_LOCKS_PATH,
                        &body,
                        Duration::from_secs(2),
                    )
                    .await
                    .unwrap();
                serde_json::from_slice::<LockRpcResponse>(&reply).unwrap()
            }
        };
        assert!(matches!(
            call_rpc(LockRpcOp::TryAcquire {
                tx_id: tx1,
                key: key.clone(),
                mode: WireLockMode::Exclusive,
                lease_ttl_ms: 5_000,
                lock_seq: 1,
            })
            .await,
            LockRpcResponse::Acquired(true)
        ));
        // Replaying the exact captured valid HMAC frame MUST be rejected with 403 Forbidden!
        let replayed_frame = captured_frame.lock().clone().expect("frame captured");
        let replay_resp = raw_client
            .post(&url)
            .body(replayed_frame)
            .send()
            .await
            .unwrap();
        assert_eq!(
            replay_resp.status(),
            StatusCode::FORBIDDEN,
            "CD-07: replayed internal lock RPC frame must be rejected"
        );
        assert!(matches!(
            call_rpc(LockRpcOp::TryAcquire {
                tx_id: tx2,
                key: key.clone(),
                mode: WireLockMode::Exclusive,
                lease_ttl_ms: 5_000,
                lock_seq: 1,
            })
            .await,
            LockRpcResponse::Acquired(false)
        ));
        assert!(matches!(
            call_rpc(LockRpcOp::Release {
                tx_id: tx1,
                keys: vec![key.clone()],
                key_seqs: vec![1],
            })
            .await,
            LockRpcResponse::Ok
        ));
        assert!(matches!(
            call_rpc(LockRpcOp::TryAcquire {
                tx_id: tx2,
                key: key.clone(),
                mode: WireLockMode::Exclusive,
                lease_ttl_ms: 5_000,
                lock_seq: 2,
            })
            .await,
            LockRpcResponse::Acquired(true)
        ));
        srv.abort();
    }

    #[tokio::test]
    async fn lock1_live_tx_lease_auto_renews_past_ttl_and_blocks_contenders() {
        let lease_ttl = Duration::from_millis(90);
        let (leader, _term, coord_a, _coord_b, node_a, node_b) = make_two_sql_nodes(lease_ttl);
        let cfg = DistributedLockConfig {
            lease_ttl: Duration::from_secs(60),
            ..Default::default()
        };
        assert_eq!(cfg.reaper_interval(), Duration::from_secs(5));
        let short_cfg = DistributedLockConfig {
            lease_ttl: Duration::from_secs(6),
            ..Default::default()
        };
        assert_eq!(short_cfg.reaper_interval(), Duration::from_secs(1));

        let tx_live = Uuid::new_v4();
        let tx_other = Uuid::new_v4();
        let key = encode_row_key(1, 10, &[Datum::Int64(777)]);

        node_a
            .lock(tx_live, key.clone(), LockMode::Exclusive, Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(coord_a.tracked_tx_count(), 1);

        // Sleep ~2.6x lease_ttl while tx_live remains active: background renewal every ttl/3 MUST
        // keep the leader lease alive so node_b CANNOT steal the lock!
        tokio::time::sleep(Duration::from_millis(240)).await;
        assert_eq!(leader.reap_all_expired(), 0, "live renewed lease must not expire");
        assert!(
            !node_b
                .try_lock_async(tx_other, key.clone(), LockMode::Exclusive)
                .await
                .unwrap(),
            "LOCK-1: live transaction lock must remain exclusive past 2.5x lease TTL"
        );

        // Once tx_live finishes, release clears both leader lock and coord_a.tx_groups!
        node_a.release_all_async(tx_live, std::slice::from_ref(&key)).await;
        assert_eq!(coord_a.tracked_tx_count(), 0);
        assert!(
            node_b
                .try_lock_async(tx_other, key.clone(), LockMode::Exclusive)
                .await
                .unwrap()
        );
        node_b.release_all_async(tx_other, &[key]).await;
    }

    #[tokio::test]
    async fn lock2_dynamic_six_node_directory_and_timeout_budgeted_election_retry() {
        use std::sync::atomic::AtomicUsize;

        struct DynamicSixNodeBackend {
            leader_node: AtomicU64,
            hints: DashMap<u64, u64>,
            calls: AtomicUsize,
            election_polls_before_ready: usize,
            leader_svc: Arc<LeaderLockService>,
            dynamic_nodes: Mutex<Vec<u64>>,
        }

        impl LockRetryBackend for DynamicSixNodeBackend {
            fn set_leader_hint(&self, group: u64, node_id: u64) {
                self.hints.insert(group, node_id);
            }
            fn clear_leader_hint(&self, group: u64) {
                self.hints.remove(&group);
            }
            fn candidate_nodes<'a>(
                &'a self,
                group: u64,
            ) -> Pin<Box<dyn Future<Output = Vec<u64>> + Send + 'a>> {
                Box::pin(async move {
                    let mut out = Vec::new();
                    if let Some(h) = self.hints.get(&group).map(|v| *v)
                        && h != 0
                    {
                        out.push(h);
                    }
                    for &id in self.dynamic_nodes.lock().iter() {
                        if !out.contains(&id) {
                            out.push(id);
                        }
                    }
                    out
                })
            }
            fn call_node<'a>(
                &'a self,
                node_id: u64,
                req: &'a LockRpcRequest,
                _http_timeout: Duration,
            ) -> Pin<Box<dyn Future<Output = DbResult<LockRpcResponse>> + Send + 'a>> {
                Box::pin(async move {
                    let n = self.calls.fetch_add(1, Ordering::AcqRel);
                    let cur_leader = if n < self.election_polls_before_ready {
                        0
                    } else {
                        self.leader_node.load(Ordering::Acquire)
                    };
                    if node_id == cur_leader {
                        Ok(self.leader_svc.handle_for_term(req.group, 1, req.op.clone()).await)
                    } else {
                        Ok(LockRpcResponse::Error(LockRpcErrorKind::NotLeader {
                            leader_node_id: cur_leader,
                        }))
                    }
                })
            }
        }

        let leader_svc = LeaderLockService::new();
        // 6-node cluster where leader is node 6 (beyond old 0..4u8 cap!) and election takes >1 round.
        let backend = DynamicSixNodeBackend {
            leader_node: AtomicU64::new(6),
            hints: DashMap::new(),
            calls: AtomicUsize::new(0),
            election_polls_before_ready: 8,
            leader_svc: leader_svc.clone(),
            dynamic_nodes: Mutex::new(vec![1, 2, 3, 4, 5, 6]),
        };
        let cfg = DistributedLockConfig {
            rpc_timeout: Duration::from_secs(2),
            ..Default::default()
        };
        let tx = Uuid::new_v4();
        let key = Bytes::from_static(b"row_6node");
        let resp = send_with_retry(
            &backend,
            &cfg,
            2,
            LockRpcOp::Acquire {
                tx_id: tx,
                key: key.clone(),
                mode: WireLockMode::Exclusive,
                timeout_ms: 2_000,
                lease_ttl_ms: 5_000,
                lock_seq: 1,
            },
        )
        .await
        .expect("LOCK-2: must reach 6th dynamic node after election settles");
        assert!(matches!(resp, LockRpcResponse::Ok));
        assert_eq!(backend.hints.get(&2).map(|v| *v), Some(6));
        assert_eq!(leader_svc.held_entry_count(2), 1);

        // Dynamically add node 7 and move leadership to node 7 without restarting transport!
        backend.dynamic_nodes.lock().push(7);
        backend.leader_node.store(7, Ordering::Release);
        let rel = send_with_retry(&backend, &cfg, 2, LockRpcOp::ReleaseTx { tx_id: tx })
            .await
            .expect("LOCK-2: must discover newly added node 7 dynamically");
        assert!(matches!(rel, LockRpcResponse::Ok));
        assert_eq!(backend.hints.get(&2).map(|v| *v), Some(7));
        assert_eq!(leader_svc.held_entry_count(2), 0);
    }

    #[tokio::test]
    async fn lock3_tx_groups_zero_leak_and_transient_release_retry_queue_plus_downgrade() {
        use std::sync::atomic::AtomicUsize;

        struct FlakyReleaseTransport {
            leader: Arc<LeaderLockService>,
            fail_releases_remaining: AtomicUsize,
        }
        impl LeaderLockTransport for FlakyReleaseTransport {
            fn send<'a>(
                &'a self,
                group: u64,
                op: LockRpcOp,
            ) -> Pin<Box<dyn Future<Output = DbResult<LockRpcResponse>> + Send + 'a>> {
                Box::pin(async move {
                    if matches!(op, LockRpcOp::Release { .. } | LockRpcOp::ReleaseTx { .. })
                        && self
                            .fail_releases_remaining
                            .try_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1))
                            .is_ok()
                    {
                        return Err(DbError::ServerBusy("transient release network blip".into()));
                    }
                    Ok(self.leader.handle_for_term(group, 1, op).await)
                })
            }
        }

        let leader = LeaderLockService::new();
        let transport = Arc::new(FlakyReleaseTransport {
            leader: leader.clone(),
            fail_releases_remaining: AtomicUsize::new(2),
        });
        let coord = NativeLockCoordinator::with_config(
            transport,
            DistributedLockConfig {
                lease_ttl: Duration::from_secs(30),
                release_retry_attempts: 4,
                ..Default::default()
            },
        );

        // 1. Acquire and downgrade Exclusive -> Shared on leader so another tx can take Shared!
        let tx1 = Uuid::new_v4();
        let tx2 = Uuid::new_v4();
        let k1 = Bytes::from_static(b"row_downgrade");
        coord
            .acquire(2, tx1, k1.clone(), true, Duration::from_secs(1))
            .await
            .unwrap();
        assert!(!coord.try_acquire(2, tx2, k1.clone(), false).await.unwrap());
        coord.downgrade(2, tx1, k1.clone(), false).await.unwrap();
        assert!(
            coord.try_acquire(2, tx2, k1.clone(), false).await.unwrap(),
            "remote downgrade Exclusive -> Shared must allow concurrent Shared holder"
        );
        coord
            .release_grouped(tx2, HashMap::from([(2, vec![k1.clone()])]))
            .await
            .unwrap();
        // Even though the first Release RPC fails transiently, `tx_groups` MUST remove tx2 immediately
        // AND the background retry queue must deliver the Release so leader frees the lock!
        assert_eq!(coord.tracked_tx_count(), 1, "only tx1 should remain tracked");

        coord
            .release_grouped(tx1, HashMap::from([(2, vec![k1.clone()])]))
            .await
            .unwrap();
        assert_eq!(coord.tracked_tx_count(), 0, "LOCK-3: zero tx_groups entries after release");

        // Wait briefly for bounded async retry queue to replay the 2 transiently failed releases.
        let mut released = false;
        for _ in 0..40 {
            if leader.held_entry_count(2) == 0 {
                released = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(released, "LOCK-3: async release retry queue must clear transiently failed releases");

        // 2. Bulk acquire/release loop proves zero memory growth in tx_groups.
        for i in 0..200u64 {
            let tx = Uuid::new_v4();
            let k = Bytes::from(format!("bulk_{i}"));
            coord
                .acquire(2, tx, k.clone(), true, Duration::from_secs(1))
                .await
                .unwrap();
            coord
                .release_grouped(tx, HashMap::from([(2, vec![k])]))
                .await
                .unwrap();
        }
        assert_eq!(coord.tracked_tx_count(), 0);
        assert_eq!(leader.held_entry_count(2), 0);
    }

    #[tokio::test]
    async fn cd03_serving_leader_quorum_post_grant_rollback_and_node_id_redirect() {
        use std::sync::atomic::AtomicBool;

        struct MockAuthority {
            serving: AtomicBool,
            post_ok: AtomicBool,
            term: AtomicU64,
            redirect_node_id: AtomicU64,
        }
        impl LeaderAuthority for MockAuthority {
            fn verify_serving_leader<'a>(
                &'a self,
                _group: u64,
                _needs_quorum: bool,
            ) -> Pin<Box<dyn Future<Output = Result<u64, u64>> + Send + 'a>> {
                Box::pin(async move {
                    if self.serving.load(Ordering::Acquire) {
                        Ok(self.term.load(Ordering::Acquire))
                    } else {
                        Err(self.redirect_node_id.load(Ordering::Acquire))
                    }
                })
            }
            fn verify_post_grant<'a>(
                &'a self,
                _group: u64,
                _term: u64,
            ) -> Pin<Box<dyn Future<Output = Result<(), u64>> + Send + 'a>> {
                Box::pin(async move {
                    if self.post_ok.load(Ordering::Acquire) {
                        Ok(())
                    } else {
                        Err(self.redirect_node_id.load(Ordering::Acquire))
                    }
                })
            }
        }

        let svc = LeaderLockService::new();
        let auth = MockAuthority {
            serving: AtomicBool::new(false),
            post_ok: AtomicBool::new(true),
            term: AtomicU64::new(3),
            // Mapped node_id (e.g. 9) distinct from raw Raft peer_id (e.g. 42).
            redirect_node_id: AtomicU64::new(9),
        };
        let tx = Uuid::new_v4();
        let key = Bytes::from_static(b"cd03_row");

        // 1. Non-serving / unfenced leader rejects with mapped leader_node_id.
        let r1 = svc
            .handle_with_authority(
                &auth,
                LockRpcRequest {
                    group: 2,
                    op: LockRpcOp::Acquire {
                        tx_id: tx,
                        key: key.clone(),
                        mode: WireLockMode::Exclusive,
                        timeout_ms: 500,
                        lease_ttl_ms: 5_000,
                        lock_seq: 1,
                    },
                },
            )
            .await;
        assert!(matches!(
            r1,
            LockRpcResponse::Error(LockRpcErrorKind::NotLeader { leader_node_id: 9 })
        ));
        assert_eq!(svc.held_entry_count(2), 0);

        // 2. Post-grant fencing rolls back the newly granted lock and evicts stale term!
        auth.serving.store(true, Ordering::Release);
        auth.post_ok.store(false, Ordering::Release);
        let r2 = svc
            .handle_with_authority(
                &auth,
                LockRpcRequest {
                    group: 2,
                    op: LockRpcOp::Acquire {
                        tx_id: tx,
                        key: key.clone(),
                        mode: WireLockMode::Exclusive,
                        timeout_ms: 500,
                        lease_ttl_ms: 5_000,
                        lock_seq: 2,
                    },
                },
            )
            .await;
        assert!(matches!(
            r2,
            LockRpcResponse::Error(LockRpcErrorKind::NotLeader { leader_node_id: 9 })
        ));
        assert_eq!(
            svc.held_entry_count(2),
            0,
            "CD-03: post-grant fencing must immediately roll back newly acquired lock"
        );
    }

    #[tokio::test]
    async fn cd04_renewal_fences_tx_on_failover_or_expiry_and_rejects_reaped_record_lease() {
        let leader = LeaderLockService::new();
        let term = Arc::new(AtomicU64::new(1));
        let transport = Arc::new(SimulatedLeaderTransport {
            leader: leader.clone(),
            term: term.clone(),
        });
        let coord = NativeLockCoordinator::with_config(
            transport,
            DistributedLockConfig {
                lease_ttl: Duration::from_millis(90),
                rpc_timeout: Duration::from_secs(2),
                ..Default::default()
            },
        );
        let fenced_seen = Arc::new(Mutex::new(Vec::<Uuid>::new()));
        let fs = fenced_seen.clone();
        coord.set_on_tx_fenced(Arc::new(move |id| fs.lock().push(id)));

        let tx_a = Uuid::new_v4();
        let k1 = Bytes::from_static(b"cd04_k1");
        let k2 = Bytes::from_static(b"cd04_k2");
        coord
            .acquire(2, tx_a, k1.clone(), true, Duration::from_secs(1))
            .await
            .unwrap();
        assert_eq!(coord.tracked_tx_count(), 1);

        // Simulate leader failover (term 1 -> term 2): leader evicts term-1 lease, renewal sees
        // Fenced/Acquired(false) -> MUST immediately mark tx_a fenced, invoke callback, and prune tx_groups!
        term.store(2, Ordering::Release);
        let mut got_fenced = false;
        for _ in 0..40 {
            if coord.is_tx_fenced(tx_a) && coord.tracked_tx_count() == 0 {
                got_fenced = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        assert!(got_fenced, "CD-04: renewal loop must fence tx_a and prune tx_groups on failover");
        assert!(fenced_seen.lock().contains(&tx_a));
        assert!(matches!(
            coord.acquire(2, tx_a, k2.clone(), true, Duration::from_secs(1)).await,
            Err(DbError::WriterFenced)
        ));

        // Direct GroupLocks check: once a tx's lease is reaped, acquiring a second key MUST fail
        // with WriterFenced rather than silently recreating a partial lease!
        let tx_reaped = Uuid::new_v4();
        leader
            .acquire_with_seq(
                3,
                1,
                tx_reaped,
                k1.clone(),
                LockMode::Exclusive,
                Duration::from_secs(1),
                Duration::from_millis(20),
                1,
            )
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(35)).await;
        assert_eq!(leader.reap_all_expired(), 1);
        let recreate_err = leader
            .acquire_with_seq(
                3,
                1,
                tx_reaped,
                k2,
                LockMode::Exclusive,
                Duration::from_secs(1),
                Duration::from_secs(5),
                2,
            )
            .await
            .unwrap_err();
        assert!(
            matches!(recreate_err, DbError::WriterFenced),
            "CD-04: reaped tx must not silently recreate a partial lease, got {recreate_err:?}"
        );
        assert_eq!(leader.held_entry_count(3), 0);
    }

    #[tokio::test]
    async fn cd05_release_grouped_resolves_recorded_group_after_split_or_drop() {
        let leader = LeaderLockService::new();
        let term = Arc::new(AtomicU64::new(1));
        let transport = Arc::new(SimulatedLeaderTransport {
            leader: leader.clone(),
            term,
        });
        let coord = NativeLockCoordinator::new(transport, Duration::from_secs(30));
        let tx = Uuid::new_v4();
        let k = Bytes::from_static(b"cd05_split_row");

        // Acquired on Group 2.
        coord
            .acquire(2, tx, k.clone(), true, Duration::from_secs(1))
            .await
            .unwrap();
        assert_eq!(leader.held_entry_count(2), 1);
        assert_eq!(coord.tracked_tx_count(), 1);

        // Caller re-routes key after SPLIT PARTITION / DROP TABLE to Group 3!
        coord
            .release_grouped(tx, HashMap::from([(3, vec![k])]))
            .await
            .unwrap();
        assert_eq!(
            leader.held_entry_count(2),
            0,
            "CD-05: release_grouped must release key on recorded Group 2 despite caller passing Group 3"
        );
        assert_eq!(
            coord.tracked_tx_count(),
            0,
            "CD-05: tx_groups must be pruned so background worker stops renewing"
        );
    }

    #[tokio::test]
    async fn cd06_stale_release_and_downgrade_ignored_by_lock_seq_and_retry_partitioned_per_group() {
        use std::sync::atomic::AtomicUsize;

        let leader = LeaderLockService::new();
        let tx1 = Uuid::new_v4();
        let tx2 = Uuid::new_v4();
        let k = Bytes::from_static(b"cd06_key");

        // 1. Acquire at seq=1, re-acquire at seq=2; stale Release(seq=1) and Downgrade(seq=1) MUST be ignored!
        assert!(matches!(
            leader
                .handle_for_term(
                    2,
                    1,
                    LockRpcOp::Acquire {
                        tx_id: tx1,
                        key: k.clone(),
                        mode: WireLockMode::Exclusive,
                        timeout_ms: 500,
                        lease_ttl_ms: 5_000,
                        lock_seq: 1,
                    },
                )
                .await,
            LockRpcResponse::Ok
        ));
        assert!(matches!(
            leader
                .handle_for_term(
                    2,
                    1,
                    LockRpcOp::Acquire {
                        tx_id: tx1,
                        key: k.clone(),
                        mode: WireLockMode::Exclusive,
                        timeout_ms: 500,
                        lease_ttl_ms: 5_000,
                        lock_seq: 2,
                    },
                )
                .await,
            LockRpcResponse::Ok
        ));
        // Stale Release(seq=1) ignored!
        let _ = leader
            .handle_for_term(
                2,
                1,
                LockRpcOp::Release {
                    tx_id: tx1,
                    keys: vec![k.clone()],
                    key_seqs: vec![1],
                },
            )
            .await;
        assert!(matches!(
            leader
                .handle_for_term(
                    2,
                    1,
                    LockRpcOp::TryAcquire {
                        tx_id: tx2,
                        key: k.clone(),
                        mode: WireLockMode::Shared,
                        lease_ttl_ms: 5_000,
                        lock_seq: 1,
                    },
                )
                .await,
            LockRpcResponse::Acquired(false)
        ));
        // Stale Downgrade(seq=1) ignored!
        let _ = leader
            .handle_for_term(
                2,
                1,
                LockRpcOp::Downgrade {
                    tx_id: tx1,
                    key: k.clone(),
                    mode: WireLockMode::Shared,
                    lock_seq: 1,
                },
            )
            .await;
        assert!(matches!(
            leader
                .handle_for_term(
                    2,
                    1,
                    LockRpcOp::TryAcquire {
                        tx_id: tx2,
                        key: k.clone(),
                        mode: WireLockMode::Shared,
                        lease_ttl_ms: 5_000,
                        lock_seq: 2,
                    },
                )
                .await,
            LockRpcResponse::Acquired(false)
        ));
        // Matching Release(seq=2) frees the lock!
        let _ = leader
            .handle_for_term(
                2,
                1,
                LockRpcOp::Release {
                    tx_id: tx1,
                    keys: vec![k.clone()],
                    key_seqs: vec![2],
                },
            )
            .await;
        assert_eq!(leader.held_entry_count(2), 0);

        // 2. Per-group retry partitioning: dead Group 99 sleeping 2s must NOT block healthy Group 3!
        struct PartitionedRetryTransport {
            leader: Arc<LeaderLockService>,
            g3_fail_once: AtomicUsize,
        }
        impl LeaderLockTransport for PartitionedRetryTransport {
            fn send<'a>(
                &'a self,
                group: u64,
                op: LockRpcOp,
            ) -> Pin<Box<dyn Future<Output = DbResult<LockRpcResponse>> + Send + 'a>> {
                Box::pin(async move {
                    if group == 99 && matches!(op, LockRpcOp::Release { .. } | LockRpcOp::ReleaseTx { .. }) {
                        tokio::time::sleep(Duration::from_secs(2)).await;
                        return Err(DbError::ServerBusy("dead group 99".into()));
                    }
                    if group == 3
                        && matches!(op, LockRpcOp::Release { .. })
                        && self
                            .g3_fail_once
                            .try_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1))
                            .is_ok()
                    {
                        return Err(DbError::ServerBusy("g3 transient blip".into()));
                    }
                    Ok(self.leader.handle_for_term(group, 1, op).await)
                })
            }
        }

        let t = Arc::new(PartitionedRetryTransport {
            leader: leader.clone(),
            g3_fail_once: AtomicUsize::new(1),
        });
        let coord = NativeLockCoordinator::with_config(
            t,
            DistributedLockConfig {
                lease_ttl: Duration::from_secs(30),
                release_retry_attempts: 4,
                ..Default::default()
            },
        );
        // Enqueue stuck job on dead Group 99 first.
        coord.enqueue_release_retry(99, LockRpcOp::ReleaseTx { tx_id: Uuid::new_v4() });
        // Acquire and transiently-failed release on healthy Group 3.
        let tx_g3 = Uuid::new_v4();
        let k3 = Bytes::from_static(b"cd06_g3");
        coord.acquire(3, tx_g3, k3.clone(), true, Duration::from_secs(1)).await.unwrap();
        let t0 = Instant::now();
        coord.release_grouped(tx_g3, HashMap::from([(3, vec![k3])])).await.unwrap();
        let mut g3_released = false;
        for _ in 0..40 {
            if leader.held_entry_count(3) == 0 {
                g3_released = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        assert!(g3_released, "CD-06: healthy Group 3 retry must complete promptly despite dead Group 99");
        assert!(
            t0.elapsed() < Duration::from_secs(1),
            "CD-06: dead Group 99 must not head-of-line block Group 3 (took {:?})",
            t0.elapsed()
        );
    }

    #[tokio::test]
    async fn cd07_rejects_illegal_exclusive_downgrade_and_caps_ttl_and_timeout() {
        let leader = LeaderLockService::new();
        let tx1 = Uuid::new_v4();
        let tx2 = Uuid::new_v4();
        let k = Bytes::from_static(b"cd07_key");

        // 1. Both tx1 and tx2 hold Shared; tx1 attempting Downgrade(Exclusive) MUST be rejected!
        leader
            .try_acquire_with_seq(2, 1, tx1, k.clone(), LockMode::Shared, Duration::from_secs(5), 1)
            .unwrap();
        leader
            .try_acquire_with_seq(2, 1, tx2, k.clone(), LockMode::Shared, Duration::from_secs(5), 1)
            .unwrap();
        let resp = leader
            .handle_for_term(
                2,
                1,
                LockRpcOp::Downgrade {
                    tx_id: tx1,
                    key: k.clone(),
                    mode: WireLockMode::Exclusive,
                    lock_seq: 1,
                },
            )
            .await;
        assert!(
            matches!(resp, LockRpcResponse::Error(LockRpcErrorKind::Internal(_))),
            "CD-07: Downgrade(Exclusive) must be rejected, got {resp:?}"
        );
        // tx3 can still take Shared (proving tx1 did not illegally upgrade to Exclusive!).
        assert!(
            leader
                .try_acquire_with_seq(2, 1, Uuid::new_v4(), k.clone(), LockMode::Shared, Duration::from_secs(5), 1)
                .unwrap()
        );

        // 2. Unbounded u64::MAX lease_ttl_ms / ttl_ms / timeout_ms are clamped without Instant overflow!
        let tx_huge = Uuid::new_v4();
        let k_huge = Bytes::from_static(b"cd07_huge_ttl");
        assert!(matches!(
            leader
                .handle_for_term(
                    2,
                    1,
                    LockRpcOp::Acquire {
                        tx_id: tx_huge,
                        key: k_huge,
                        mode: WireLockMode::Exclusive,
                        timeout_ms: u64::MAX,
                        lease_ttl_ms: u64::MAX,
                        lock_seq: 1,
                    },
                )
                .await,
            LockRpcResponse::Ok
        ));
        assert!(matches!(
            leader
                .handle_for_term(
                    2,
                    1,
                    LockRpcOp::Renew {
                        tx_id: tx_huge,
                        group_id: 2,
                        ttl_ms: u64::MAX,
                    },
                )
                .await,
            LockRpcResponse::Acquired(true)
        ));
        // Verify lease expiry was capped to <= MAX_LOCK_LEASE_TTL_MS.
        let max_exp = Instant::now() + Duration::from_millis(MAX_LOCK_LEASE_TTL_MS + 1000);
        let actual_exp = leader.groups.get(&2).unwrap().table.lock().leases[&tx_huge].expires_at;
        assert!(actual_exp <= max_exp, "CD-07: lease TTL must be capped to MAX_LOCK_LEASE_TTL_MS");
    }

    #[tokio::test]
    async fn evict_tenant_releases_only_target_tenant_locks_across_groups() {
        let leader = LeaderLockService::new();
        let tx_a1 = Uuid::new_v4();
        let tx_a2 = Uuid::new_v4();
        let tx_b = Uuid::new_v4();
        let ka_g2 = simpledb_common::codec::encode_row_key(2, 10, &[simpledb_common::Datum::Int64(1)]);
        let ka_g3 = simpledb_common::codec::encode_row_key(2, 10, &[simpledb_common::Datum::Int64(2)]);
        let kb_g2 = simpledb_common::codec::encode_row_key(3, 10, &[simpledb_common::Datum::Int64(1)]);

        assert!(
            leader
                .try_acquire_with_seq(2, 1, tx_a1, ka_g2.clone(), LockMode::Exclusive, Duration::from_secs(30), 1)
                .unwrap()
        );
        assert!(
            leader
                .try_acquire_with_seq(3, 1, tx_a2, ka_g3.clone(), LockMode::Exclusive, Duration::from_secs(30), 1)
                .unwrap()
        );
        assert!(
            leader
                .try_acquire_with_seq(2, 1, tx_b, kb_g2.clone(), LockMode::Exclusive, Duration::from_secs(30), 1)
                .unwrap()
        );
        assert_eq!(leader.held_entry_count(2), 2);
        assert_eq!(leader.held_entry_count(3), 1);

        let evicted = leader.evict_tenant_all_groups(2);
        assert_eq!(evicted, 2);
        assert_eq!(leader.held_entry_count(2), 1);
        assert_eq!(leader.held_entry_count(3), 0);

        // Evicted tx_a1 is fenced against re-acquiring, while Tenant B's lock remains held!
        assert!(matches!(
            leader.try_acquire_with_seq(2, 1, tx_a1, ka_g2.clone(), LockMode::Exclusive, Duration::from_secs(30), 2),
            Err(DbError::WriterFenced)
        ));
        assert!(
            !leader
                .try_acquire_with_seq(2, 1, Uuid::new_v4(), kb_g2.clone(), LockMode::Exclusive, Duration::from_secs(30), 1)
                .unwrap(),
            "Tenant B's exclusive lock must remain intact"
        );
        assert!(
            leader
                .try_acquire_with_seq(2, 1, Uuid::new_v4(), ka_g2, LockMode::Exclusive, Duration::from_secs(30), 1)
                .unwrap(),
            "Tenant A's released key must no longer be locked"
        );
    }
}
