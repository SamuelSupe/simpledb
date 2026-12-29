//! Leader-coordinated distributed pessimistic row locking for Native Multi-Raft.
//!
//! Each Data-group Raft leader maintains an authoritative `LeaderLockService` backed by
//! `simpledb_txn::LockManager` with per-transaction leases and Raft term fencing. SQL nodes
//! route `FOR UPDATE` / `FOR SHARE` / `SKIP LOCKED` / `NOWAIT` row lock acquisitions and
//! releases to the owning Data-group leader (0-hop when local, authenticated internal HTTP RPC
//! when remote), ensuring cluster-wide mutual exclusion and cross-node deadlock detection.
use bytes::Bytes;
use dashmap::DashMap;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use simpledb_catalog::txn::{LockDiagnosticsSnapshot, LockManager, LockMode};
use simpledb_common::{
    DbError, DbResult,
    native::{ClusterSpec, HEADER_CLUSTER, HEADER_GENERATION, Identity},
};
use super::Cluster;
use axum::{Json, extract::State, http::{HeaderMap, StatusCode}};
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use uuid::Uuid;

pub const INTERNAL_LOCKS_PATH: &str = "/internal/v1/locks";
pub const HEADER_LOCK_TOKEN: &str = "x-smdb-lock-token";
pub const DEFAULT_LOCK_LEASE_TTL: Duration = Duration::from_secs(60);
pub const DEFAULT_LOCK_RPC_TIMEOUT: Duration = Duration::from_secs(5);
pub const DEFAULT_LOCK_ACQUIRE_HTTP_OVERHEAD: Duration = Duration::from_secs(5);
pub const DEFAULT_RELEASE_RETRY_ATTEMPTS: u32 = 4;
pub const DEFAULT_RELEASE_RETRY_QUEUE_CAP: usize = 4096;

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
            cfg.lease_ttl = Duration::from_millis(ms);
        }
        if let Ok(raw) = std::env::var("SIMPLEDB_LOCK_RPC_TIMEOUT_MS")
            && let Ok(ms) = raw.trim().parse::<u64>()
            && ms >= 50
        {
            cfg.rpc_timeout = Duration::from_millis(ms);
        }
        if let Ok(raw) = std::env::var("SIMPLEDB_LOCK_ACQUIRE_HTTP_OVERHEAD_MS")
            && let Ok(ms) = raw.trim().parse::<u64>()
        {
            cfg.acquire_http_overhead = Duration::from_millis(ms);
        }
        cfg
    }

    /// Construct from a `DistributedConfig` combined with environment overrides.
    pub fn from_distributed_config(_cfg: &simpledb_common::config::DistributedConfig) -> Self {
        Self::from_env()
    }
}

/// Derive a deterministic cluster-internal bearer token from private `ClusterSpec.bootstrap_id`
/// + `Identity`, preventing external SQL clients from invoking internal lock RPCs.
pub fn internal_lock_token(spec: &ClusterSpec) -> String {
    let mut h = Sha256::new();
    h.update(b"smdb-lock-v1:");
    h.update(spec.bootstrap_id.as_bytes());
    h.update(spec.identity.cluster_uuid.as_bytes());
    h.update(spec.identity.generation.to_be_bytes());
    hex::encode(h.finalize())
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
    },
    TryAcquire {
        tx_id: Uuid,
        key: Bytes,
        mode: WireLockMode,
        lease_ttl_ms: u64,
    },
    Release {
        tx_id: Uuid,
        keys: Vec<Bytes>,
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
    keys: HashSet<Bytes>,
    expires_at: Instant,
}

struct GroupLocks {
    lock_mgr: Arc<LockManager>,
    term: AtomicU64,
    leases: Mutex<HashMap<Uuid, TxLease>>,
}

impl GroupLocks {
    fn new(term: u64) -> Self {
        Self {
            lock_mgr: Arc::new(LockManager::new()),
            term: AtomicU64::new(term),
            leases: Mutex::new(HashMap::new()),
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
                    let stale: Vec<(Uuid, Vec<Bytes>)> = {
                        let mut leases = self.leases.lock();
                        let mut out = Vec::new();
                        leases.retain(|&tx_id, l| {
                            if l.term < term {
                                out.push((tx_id, l.keys.iter().cloned().collect()));
                                false
                            } else {
                                true
                            }
                        });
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

    fn reap_expired(&self) -> usize {
        let now = Instant::now();
        let expired: Vec<(Uuid, Vec<Bytes>)> = {
            let mut leases = self.leases.lock();
            let mut out = Vec::new();
            leases.retain(|&tx_id, l| {
                if l.expires_at <= now {
                    out.push((tx_id, l.keys.iter().cloned().collect()));
                    false
                } else {
                    true
                }
            });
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

    fn record_lease(&self, term: u64, tx_id: Uuid, key: Bytes, lease_ttl: Duration) -> DbResult<()> {
        let mut leases = self.leases.lock();
        if self.term.load(Ordering::Acquire) != term {
            drop(leases);
            self.lock_mgr.release_all(tx_id, std::slice::from_ref(&key));
            return Err(DbError::WriterFenced);
        }
        let exp = Instant::now() + lease_ttl.max(Duration::from_millis(10));
        let entry = leases.entry(tx_id).or_insert_with(|| TxLease {
            term,
            keys: HashSet::new(),
            expires_at: exp,
        });
        entry.term = term;
        entry.expires_at = entry.expires_at.max(exp);
        entry.keys.insert(key);
        Ok(())
    }

    fn release_keys(&self, tx_id: Uuid, keys: &[Bytes]) {
        {
            let mut leases = self.leases.lock();
            if let Some(entry) = leases.get_mut(&tx_id) {
                for k in keys {
                    entry.keys.remove(k);
                }
                if entry.keys.is_empty() {
                    leases.remove(&tx_id);
                }
            }
        }
        if !keys.is_empty() {
            self.lock_mgr.release_all(tx_id, keys);
        }
    }

    fn release_tx(&self, tx_id: Uuid) {
        let keys: Vec<Bytes> = {
            let mut leases = self.leases.lock();
            leases
                .remove(&tx_id)
                .map(|l| l.keys.into_iter().collect())
                .unwrap_or_default()
        };
        self.lock_mgr.abort_waiters(tx_id);
        if !keys.is_empty() {
            self.lock_mgr.release_all(tx_id, &keys);
        }
    }

    fn renew_lease(&self, term: u64, tx_id: Uuid, lease_ttl: Duration) -> DbResult<bool> {
        let mut leases = self.leases.lock();
        if self.term.load(Ordering::Acquire) != term {
            return Err(DbError::WriterFenced);
        }
        let Some(entry) = leases.get_mut(&tx_id) else {
            return Ok(false);
        };
        if entry.term != term {
            return Err(DbError::WriterFenced);
        }
        let now = Instant::now();
        if entry.expires_at <= now {
            return Ok(false);
        }
        let exp = now + lease_ttl.max(Duration::from_millis(10));
        entry.expires_at = entry.expires_at.max(exp);
        Ok(true)
    }

    fn downgrade_key(&self, term: u64, tx_id: Uuid, key: &Bytes, mode: LockMode) -> DbResult<()> {
        if self.term.load(Ordering::Acquire) != term {
            return Err(DbError::WriterFenced);
        }
        self.lock_mgr.downgrade(tx_id, key, mode);
        Ok(())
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
        let g = self.group_locks(group, term)?;
        g.reap_expired();
        g.lock_mgr.lock(tx_id, key.clone(), mode, timeout).await?;
        g.record_lease(term, tx_id, key, lease_ttl)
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
        let g = self.group_locks(group, term)?;
        g.reap_expired();
        if !g.lock_mgr.try_lock(tx_id, key.clone(), mode) {
            return Ok(false);
        }
        g.record_lease(term, tx_id, key, lease_ttl)?;
        Ok(true)
    }

    pub fn release(&self, group: u64, tx_id: Uuid, keys: &[Bytes]) {
        if let Some(g) = self.groups.get(&group) {
            g.release_keys(tx_id, keys);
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
        let g = self.group_locks(group, term)?;
        g.reap_expired();
        g.downgrade_key(term, tx_id, key, mode)
    }

    pub fn reap_all_expired(&self) -> usize {
        self.groups.iter().map(|g| g.value().reap_expired()).sum()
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
            } => match self
                .acquire(
                    group,
                    term,
                    tx_id,
                    key,
                    mode.into(),
                    Duration::from_millis(timeout_ms),
                    Duration::from_millis(lease_ttl_ms),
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
            } => match self.try_acquire(
                group,
                term,
                tx_id,
                key,
                mode.into(),
                Duration::from_millis(lease_ttl_ms),
            ) {
                Ok(acquired) => LockRpcResponse::Acquired(acquired),
                Err(e) => map_err_to_rpc(e),
            },
            LockRpcOp::Release { tx_id, keys } => {
                self.release(group, tx_id, &keys);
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
                match self.renew(group, term, tx_id, Duration::from_millis(ttl_ms)) {
                    Ok(renewed) => LockRpcResponse::Acquired(renewed),
                    Err(e) => map_err_to_rpc(e),
                }
            }
            LockRpcOp::Downgrade { tx_id, key, mode } => {
                match self.downgrade(group, term, tx_id, &key, mode.into()) {
                    Ok(()) => LockRpcResponse::Ok,
                    Err(e) => map_err_to_rpc(e),
                }
            }
        }
    }

    /// Execute a lock RPC after verifying this node is the serving leader of `req.group`.
    pub async fn handle_cluster_rpc(
        &self,
        cluster: &Cluster,
        req: LockRpcRequest,
    ) -> LockRpcResponse {
        let Some(peer) = cluster.net.peer(req.group) else {
            return LockRpcResponse::Error(LockRpcErrorKind::NotLeader { leader_node_id: 0 });
        };
        if !peer.is_leader_fast() {
            return LockRpcResponse::Error(LockRpcErrorKind::NotLeader {
                leader_node_id: peer.leader_id(),
            });
        }
        let term = peer.current_term();
        let resp = self.handle_for_term(req.group, term, req.op).await;
        if matches!(resp, LockRpcResponse::Ok | LockRpcResponse::Acquired(true))
            && (!peer.is_leader_fast() || peer.current_term() != term)
        {
            return LockRpcResponse::Error(LockRpcErrorKind::NotLeader {
                leader_node_id: peer.leader_id(),
            });
        }
        resp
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
/// authenticated `/internal/v1/locks` HTTP RPC with live directory discovery and
/// timeout-budgeted exponential backoff + jitter leader redirect retries when remote.
pub struct HttpLeaderLockTransport {
    cluster: Arc<Cluster>,
    local_service: Arc<LeaderLockService>,
    client: reqwest::Client,
    token: String,
    identity: Identity,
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
        let token = internal_lock_token(&cluster.spec);
        let identity = cluster.spec.identity;
        let client = cluster.peer_http();
        Arc::new(Self {
            cluster,
            local_service,
            client,
            token,
            identity,
            leader_hints: DashMap::new(),
            config,
        })
    }

    async fn resolve_node_url(&self, node_id: u64) -> Option<String> {
        if let Ok(dir) = self.cluster.directory().await
            && let Some(n) = dir.nodes.get(&node_id)
        {
            return Some(n.internal.clone());
        }
        self.cluster
            .spec
            .nodes
            .iter()
            .find(|n| n.id == node_id)
            .map(|n| n.internal.clone())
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
                let lid = self.cluster.net.node(group, pid).unwrap_or(pid);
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
        let Some(base_url) = self.resolve_node_url(node_id).await else {
            return Err(DbError::ServerBusy(format!("unknown node {node_id}")));
        };
        let url = format!("{}{}", base_url.trim_end_matches('/'), INTERNAL_LOCKS_PATH);
        let resp = self
            .client
            .post(&url)
            .header(HEADER_CLUSTER, self.identity.cluster_uuid.to_string())
            .header(HEADER_GENERATION, self.identity.generation.to_string())
            .header(HEADER_LOCK_TOKEN, &self.token)
            .timeout(http_timeout)
            .json(req)
            .send()
            .await
            .map_err(|e| DbError::ServerBusy(format!("lock RPC to node {node_id}: {e}")))?;
        if !resp.status().is_success() {
            return Err(DbError::ServerBusy(format!(
                "lock RPC to node {node_id} returned HTTP {}",
                resp.status()
            )));
        }
        resp.json::<LockRpcResponse>()
            .await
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
            Duration::from_millis(*timeout_ms).max(Duration::from_millis(50))
        }
        _ => config.rpc_timeout.max(Duration::from_millis(50)),
    };
    let deadline = Instant::now() + total_budget;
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
                && peer.is_leader_fast()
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
/// Serves cluster-internal distributed row lock RPCs even on storage-only nodes that do not
/// run a SQL HTTP listener.
pub(super) async fn handle_internal_locks(
    State(cluster): State<Arc<Cluster>>,
    headers: HeaderMap,
    Json(req): Json<LockRpcRequest>,
) -> Result<Json<LockRpcResponse>, StatusCode> {
    let id = cluster.spec.identity;
    let got_cid = headers.get(HEADER_CLUSTER).and_then(|v| v.to_str().ok());
    let got_gen = headers.get(HEADER_GENERATION).and_then(|v| v.to_str().ok());
    if !id.matches(got_cid, got_gen) {
        return Err(StatusCode::CONFLICT);
    }
    let expected = internal_lock_token(&cluster.spec);
    let got_tok = headers.get(HEADER_LOCK_TOKEN).and_then(|v| v.to_str().ok());
    if !got_tok
        .is_some_and(|tok| simpledb_common::const_time_eq(tok.as_bytes(), expected.as_bytes()))
    {
        return Err(StatusCode::UNAUTHORIZED);
    }
    Ok(Json(cluster.lock_service().handle_cluster_rpc(&cluster, req).await))
}

struct RetryReleaseJob {
    group: u64,
    op: LockRpcOp,
    lease_expires_at: Instant,
}

/// Per-SQL-node distributed row lock coordinator tracking per-transaction group locks,
/// automatically renewing active leases every `ttl / 3`, cleaning up `tx_groups` on every
/// release, and retrying transient release RPC failures via a bounded async queue.
pub struct NativeLockCoordinator {
    transport: Arc<dyn LeaderLockTransport>,
    tx_groups: DashMap<Uuid, HashMap<u64, HashSet<Bytes>>>,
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
            config: config.clone(),
            retry_tx,
            stop_tx,
        });
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            // 1. Background lease-renewal worker: renews all active `(tx_id, groups)` every `ttl / 3`.
            let weak = Arc::downgrade(&coord);
            let mut renew_stop = stop_rx.clone();
            let renew_every = config.renew_interval();
            let lease_ttl_ms = config.lease_ttl.as_millis().min(u64::MAX as u128) as u64;
            handle.spawn(async move {
                let mut ticker = tokio::time::interval_at(
                    tokio::time::Instant::now() + renew_every,
                    renew_every,
                );
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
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
                                continue;
                            }
                            let futs = active.into_iter().flat_map(|(tx_id, groups)| {
                                let transport = c.transport.clone();
                                groups.into_iter().map(move |group| {
                                    let transport = transport.clone();
                                    async move {
                                        let res = transport
                                            .send(
                                                group,
                                                LockRpcOp::Renew {
                                                    tx_id,
                                                    group_id: group,
                                                    ttl_ms: lease_ttl_ms,
                                                },
                                            )
                                            .await;
                                        if let Err(e) = res {
                                            tracing::debug!(
                                                %tx_id,
                                                group,
                                                %e,
                                                "distributed lock lease renewal failed transiently"
                                            );
                                        }
                                    }
                                })
                            });
                            futures::future::join_all(futs).await;
                        }
                    }
                }
            });
            // 2. Bounded async release-retry worker: retries transiently failed Release/ReleaseTx/Downgrade RPCs.
            let mut retry_stop = stop_rx;
            let retry_attempts = config.release_retry_attempts;
            handle.spawn(async move {
                loop {
                    let job = tokio::select! {
                        biased;
                        _ = crate::tls::wait_shutdown(&mut retry_stop) => break,
                        item = retry_rx.recv() => match item {
                            Some(j) => j,
                            None => break,
                        }
                    };
                    let mut delay_ms = 25u64;
                    let mut succeeded = false;
                    for attempt in 1..=retry_attempts {
                        if Instant::now() >= job.lease_expires_at {
                            break;
                        }
                        tokio::select! {
                            biased;
                            _ = crate::tls::wait_shutdown(&mut retry_stop) => return,
                            _ = tokio::time::sleep(Duration::from_millis(delay_ms)) => {}
                        }
                        if Instant::now() >= job.lease_expires_at {
                            break;
                        }
                        match transport.send(job.group, job.op.clone()).await {
                            Ok(LockRpcResponse::Ok | LockRpcResponse::Acquired(_)) => {
                                succeeded = true;
                                break;
                            }
                            Ok(LockRpcResponse::Error(kind)) => {
                                tracing::warn!(
                                    group = job.group,
                                    attempt,
                                    ?kind,
                                    "distributed lock async release retry returned error"
                                );
                            }
                            Err(e) => {
                                tracing::warn!(
                                    group = job.group,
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
                            group = job.group,
                            "distributed lock release retries exhausted; leader lease expiry will reclaim"
                        );
                    }
                }
            });
        }
        coord
    }

    /// Stop background lease-renewal and release-retry workers (also invoked automatically on `Drop`).
    pub fn shutdown(&self) {
        let _ = self.stop_tx.send(true);
    }

    /// Number of transactions currently tracked in `tx_groups` (must return 0 once all txns finish).
    pub fn tracked_tx_count(&self) -> usize {
        self.tx_groups.len()
    }

    fn enqueue_release_retry(&self, group: u64, op: LockRpcOp) {
        let job = RetryReleaseJob {
            group,
            op,
            lease_expires_at: Instant::now() + self.config.lease_ttl,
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
        let op = LockRpcOp::Acquire {
            tx_id,
            key: key.clone(),
            mode: if exclusive {
                WireLockMode::Exclusive
            } else {
                WireLockMode::Shared
            },
            timeout_ms: timeout.as_millis().min(u64::MAX as u128) as u64,
            lease_ttl_ms: self.config.lease_ttl.as_millis().min(u64::MAX as u128) as u64,
        };
        match self.transport.send(group, op).await? {
            LockRpcResponse::Ok | LockRpcResponse::Acquired(true) => {
                self.tx_groups
                    .entry(tx_id)
                    .or_default()
                    .entry(group)
                    .or_default()
                    .insert(key);
                Ok(())
            }
            LockRpcResponse::Acquired(false) => Err(DbError::LockWaitTimeout),
            LockRpcResponse::Error(kind) => Err(map_rpc_to_err(kind)),
        }
    }

    pub async fn try_acquire(
        &self,
        group: u64,
        tx_id: Uuid,
        key: Bytes,
        exclusive: bool,
    ) -> DbResult<bool> {
        let op = LockRpcOp::TryAcquire {
            tx_id,
            key: key.clone(),
            mode: if exclusive {
                WireLockMode::Exclusive
            } else {
                WireLockMode::Shared
            },
            lease_ttl_ms: self.config.lease_ttl.as_millis().min(u64::MAX as u128) as u64,
        };
        match self.transport.send(group, op).await? {
            LockRpcResponse::Acquired(true) | LockRpcResponse::Ok => {
                self.tx_groups
                    .entry(tx_id)
                    .or_default()
                    .entry(group)
                    .or_default()
                    .insert(key);
                Ok(true)
            }
            LockRpcResponse::Acquired(false) => Ok(false),
            LockRpcResponse::Error(kind) => Err(map_rpc_to_err(kind)),
        }
    }

    pub async fn downgrade(
        &self,
        group: u64,
        tx_id: Uuid,
        key: Bytes,
        exclusive: bool,
    ) -> DbResult<()> {
        let op = LockRpcOp::Downgrade {
            tx_id,
            key,
            mode: if exclusive {
                WireLockMode::Exclusive
            } else {
                WireLockMode::Shared
            },
        };
        match self.transport.send(group, op.clone()).await {
            Ok(LockRpcResponse::Ok | LockRpcResponse::Acquired(_)) => Ok(()),
            Ok(LockRpcResponse::Error(kind)) => {
                tracing::warn!(%tx_id, group, ?kind, "distributed lock downgrade RPC failed; enqueuing retry");
                self.enqueue_release_retry(group, op);
                Ok(())
            }
            Err(e) => {
                tracing::warn!(%tx_id, group, %e, "distributed lock downgrade RPC failed; enqueuing retry");
                self.enqueue_release_retry(group, op);
                Ok(())
            }
        }
    }

    pub async fn release_grouped(
        &self,
        tx_id: Uuid,
        grouped: HashMap<u64, Vec<Bytes>>,
    ) -> DbResult<()> {
        if grouped.is_empty() {
            return self.release_tx_all_groups(tx_id).await;
        }
        // Always prune released keys and remove `tx_id` from `tx_groups` once no keys remain.
        {
            let mut empty_tx = false;
            if let Some(mut entry) = self.tx_groups.get_mut(&tx_id) {
                for (group, keys) in &grouped {
                    if let Some(kset) = entry.get_mut(group) {
                        for k in keys {
                            kset.remove(k);
                        }
                        if kset.is_empty() {
                            entry.remove(group);
                        }
                    }
                }
                empty_tx = entry.is_empty();
            }
            if empty_tx {
                self.tx_groups.remove_if(&tx_id, |_, m| m.is_empty());
            }
        }
        let futs = grouped.into_iter().map(|(group, keys)| async move {
            let op = LockRpcOp::Release { tx_id, keys };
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
    async fn internal_lock_http_endpoint_enforces_token_and_remote_mutex() {
        use axum::{Json, Router, extract::State, http::{HeaderMap, StatusCode}, routing::post};
        let service = LeaderLockService::new();
        let expected_token = "secret-cluster-lock-token".to_owned();
        let expected_cluster = Uuid::new_v4();
        let expected_gen = 7u64;

        async fn handler(
            State((svc, tok, cid, gen_n)): State<(Arc<LeaderLockService>, String, Uuid, u64)>,
            headers: HeaderMap,
            Json(req): Json<LockRpcRequest>,
        ) -> Result<Json<LockRpcResponse>, StatusCode> {
            let got_tok = headers.get(HEADER_LOCK_TOKEN).and_then(|v| v.to_str().ok());
            let got_cid = headers.get(HEADER_CLUSTER).and_then(|v| v.to_str().ok());
            let got_gen = headers.get(HEADER_GENERATION).and_then(|v| v.to_str().ok());
            if got_tok != Some(tok.as_str())
                || got_cid != Some(cid.to_string().as_str())
                || got_gen != Some(gen_n.to_string().as_str())
            {
                return Err(StatusCode::UNAUTHORIZED);
            }
            Ok(Json(svc.handle_for_term(req.group, 1, req.op).await))
        }

        let app = Router::new()
            .route(INTERNAL_LOCKS_PATH, post(handler))
            .with_state((service.clone(), expected_token.clone(), expected_cluster, expected_gen));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let url = format!("http://{addr}{INTERNAL_LOCKS_PATH}");
        let client = reqwest::Client::new();
        let tx1 = Uuid::new_v4();
        let tx2 = Uuid::new_v4();
        let key = Bytes::from_static(b"row_http_1");

        // Unauthorized request without lock token MUST be rejected (401).
        let unauth = client
            .post(&url)
            .json(&LockRpcRequest {
                group: 2,
                op: LockRpcOp::TryAcquire {
                    tx_id: tx1,
                    key: key.clone(),
                    mode: WireLockMode::Exclusive,
                    lease_ttl_ms: 5_000,
                },
            })
            .send()
            .await
            .unwrap();
        assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

        // Authorized remote acquire succeeds for tx1, fails TryAcquire for tx2, then succeeds after release.
        let post_rpc = |op: LockRpcOp| {
            let client = client.clone();
            let url = url.clone();
            let tok = expected_token.clone();
            async move {
                client
                    .post(&url)
                    .header(HEADER_CLUSTER, expected_cluster.to_string())
                    .header(HEADER_GENERATION, expected_gen.to_string())
                    .header(HEADER_LOCK_TOKEN, tok)
                    .json(&LockRpcRequest { group: 2, op })
                    .send()
                    .await
                    .unwrap()
                    .json::<LockRpcResponse>()
                    .await
                    .unwrap()
            }
        };
        assert!(matches!(
            post_rpc(LockRpcOp::TryAcquire {
                tx_id: tx1,
                key: key.clone(),
                mode: WireLockMode::Exclusive,
                lease_ttl_ms: 5_000,
            })
            .await,
            LockRpcResponse::Acquired(true)
        ));
        assert!(matches!(
            post_rpc(LockRpcOp::TryAcquire {
                tx_id: tx2,
                key: key.clone(),
                mode: WireLockMode::Exclusive,
                lease_ttl_ms: 5_000,
            })
            .await,
            LockRpcResponse::Acquired(false)
        ));
        assert!(matches!(
            post_rpc(LockRpcOp::Release {
                tx_id: tx1,
                keys: vec![key.clone()],
            })
            .await,
            LockRpcResponse::Ok
        ));
        assert!(matches!(
            post_rpc(LockRpcOp::TryAcquire {
                tx_id: tx2,
                key: key.clone(),
                mode: WireLockMode::Exclusive,
                lease_ttl_ms: 5_000,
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
}
