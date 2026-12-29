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
/// authenticated `/internal/v1/locks` HTTP RPC with leader redirect retry when remote.
pub struct HttpLeaderLockTransport {
    cluster: Arc<Cluster>,
    local_service: Arc<LeaderLockService>,
    client: reqwest::Client,
    token: String,
    identity: Identity,
    leader_hints: DashMap<u64, u64>,
}

impl HttpLeaderLockTransport {
    pub fn new(cluster: Arc<Cluster>, local_service: Arc<LeaderLockService>) -> Arc<Self> {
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

    fn candidate_nodes(&self, group: u64) -> Vec<u64> {
        let mut out = Vec::new();
        if let Some(hint) = self.leader_hints.get(&group).map(|v| *v)
            && hint != 0
        {
            out.push(hint);
        }
        if let Some(peer) = self.cluster.net.peer(group) {
            let lid = peer.leader_id();
            if lid != 0 && !out.contains(&lid) {
                out.push(lid);
            }
        }
        for n in &self.cluster.spec.nodes {
            if !out.contains(&n.id) {
                out.push(n.id);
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

impl LeaderLockTransport for HttpLeaderLockTransport {
    fn send<'a>(
        &'a self,
        group: u64,
        op: LockRpcOp,
    ) -> Pin<Box<dyn Future<Output = DbResult<LockRpcResponse>> + Send + 'a>> {
        Box::pin(async move {
            let local_id = self.cluster.net.local();
            let http_timeout = match &op {
                LockRpcOp::Acquire { timeout_ms, .. } => {
                    Duration::from_millis(timeout_ms.saturating_add(5_000))
                }
                _ => Duration::from_secs(5),
            };
            let req = LockRpcRequest { group, op };
            // 0-hop fast path when local node is the serving Data-group leader.
            if let Some(peer) = self.cluster.net.peer(group)
                && peer.is_leader_fast()
            {
                let resp = self
                    .local_service
                    .handle_cluster_rpc(&self.cluster, req.clone())
                    .await;
                if !matches!(
                    resp,
                    LockRpcResponse::Error(LockRpcErrorKind::NotLeader { .. })
                ) {
                    self.leader_hints.insert(group, local_id);
                    return Ok(resp);
                }
            }
            let mut candidates = self.candidate_nodes(group);
            let mut next_idx = 0usize;
            for _attempt in 0..4u8 {
                let target = match candidates.get(next_idx).copied() {
                    Some(id) => id,
                    None => break,
                };
                if target == local_id {
                    let resp = self
                        .local_service
                        .handle_cluster_rpc(&self.cluster, req.clone())
                        .await;
                    match resp {
                        LockRpcResponse::Error(LockRpcErrorKind::NotLeader { leader_node_id }) => {
                            if leader_node_id != 0 && leader_node_id != local_id {
                                self.leader_hints.insert(group, leader_node_id);
                                candidates.insert(next_idx + 1, leader_node_id);
                            }
                            next_idx += 1;
                            continue;
                        }
                        other => return Ok(other),
                    }
                }
                match self.rpc_to_node(target, &req, http_timeout).await {
                    Ok(LockRpcResponse::Error(LockRpcErrorKind::NotLeader { leader_node_id })) => {
                        if leader_node_id != 0 && leader_node_id != target {
                            self.leader_hints.insert(group, leader_node_id);
                            candidates.insert(next_idx + 1, leader_node_id);
                        } else {
                            self.leader_hints.remove(&group);
                            tokio::time::sleep(Duration::from_millis(20)).await;
                        }
                        next_idx += 1;
                    }
                    Ok(resp) => {
                        self.leader_hints.insert(group, target);
                        return Ok(resp);
                    }
                    Err(_) => {
                        self.leader_hints.remove(&group);
                        next_idx += 1;
                    }
                }
            }
            Err(DbError::ServerBusy(format!(
                "unable to reach Data-group {group} leader for distributed row lock"
            )))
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
    if got_cid != Some(id.cluster_uuid.to_string().as_str())
        || got_gen != Some(id.generation.to_string().as_str())
    {
        return Err(StatusCode::CONFLICT);
    }
    let expected = internal_lock_token(&cluster.spec);
    let got_tok = headers.get(HEADER_LOCK_TOKEN).and_then(|v| v.to_str().ok());
    if got_tok != Some(expected.as_str()) {
        return Err(StatusCode::UNAUTHORIZED);
    }
    Ok(Json(cluster.lock_service().handle_cluster_rpc(&cluster, req).await))
}

/// Per-SQL-node distributed row lock coordinator tracking group leases per transaction so
/// lock release works cleanly even after request `CURRENT` frames are dropped.
pub struct NativeLockCoordinator {
    transport: Arc<dyn LeaderLockTransport>,
    tx_groups: DashMap<Uuid, HashSet<u64>>,
    lease_ttl: Duration,
}

impl NativeLockCoordinator {
    pub fn new(transport: Arc<dyn LeaderLockTransport>, lease_ttl: Duration) -> Arc<Self> {
        Arc::new(Self {
            transport,
            tx_groups: DashMap::new(),
            lease_ttl,
        })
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
            key,
            mode: if exclusive {
                WireLockMode::Exclusive
            } else {
                WireLockMode::Shared
            },
            timeout_ms: timeout.as_millis().min(u64::MAX as u128) as u64,
            lease_ttl_ms: self.lease_ttl.as_millis().min(u64::MAX as u128) as u64,
        };
        match self.transport.send(group, op).await? {
            LockRpcResponse::Ok | LockRpcResponse::Acquired(true) => {
                self.tx_groups.entry(tx_id).or_default().insert(group);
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
            key,
            mode: if exclusive {
                WireLockMode::Exclusive
            } else {
                WireLockMode::Shared
            },
            lease_ttl_ms: self.lease_ttl.as_millis().min(u64::MAX as u128) as u64,
        };
        match self.transport.send(group, op).await? {
            LockRpcResponse::Acquired(true) | LockRpcResponse::Ok => {
                self.tx_groups.entry(tx_id).or_default().insert(group);
                Ok(true)
            }
            LockRpcResponse::Acquired(false) => Ok(false),
            LockRpcResponse::Error(kind) => Err(map_rpc_to_err(kind)),
        }
    }

    pub async fn release_grouped(&self, tx_id: Uuid, grouped: HashMap<u64, Vec<Bytes>>) -> DbResult<()> {
        if grouped.is_empty() {
            return self.release_tx_all_groups(tx_id).await;
        }
        let futs = grouped.into_iter().map(|(group, keys)| async move {
            let _ = self
                .transport
                .send(group, LockRpcOp::Release { tx_id, keys })
                .await;
        });
        futures::future::join_all(futs).await;
        Ok(())
    }

    pub async fn release_tx_all_groups(&self, tx_id: Uuid) -> DbResult<()> {
        let Some((_, groups)) = self.tx_groups.remove(&tx_id) else {
            return Ok(());
        };
        let futs = groups.into_iter().map(|group| async move {
            let _ = self
                .transport
                .send(group, LockRpcOp::ReleaseTx { tx_id })
                .await;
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
    }

    fn make_two_sql_nodes(
        lease_ttl: Duration,
    ) -> (Arc<LeaderLockService>, Arc<AtomicU64>, Arc<LockManager>, Arc<LockManager>) {
        let leader = LeaderLockService::new();
        let term = Arc::new(AtomicU64::new(1));
        let make_node = || {
            let transport = Arc::new(SimulatedLeaderTransport {
                leader: leader.clone(),
                term: term.clone(),
            });
            let coord = NativeLockCoordinator::new(transport, lease_ttl);
            Arc::new(LockManager::with_distributed(Arc::new(NodeLockClient {
                coord,
                group_id: 2,
            })))
        };
        let node_a = make_node();
        let node_b = make_node();
        (leader, term, node_a, node_b)
    }

    #[tokio::test]
    async fn two_sql_nodes_for_update_blocks_and_skip_locked_skips_locked_rows() {
        let (leader, _term, node_a, node_b) = make_two_sql_nodes(Duration::from_secs(30));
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

        // Cleanup Node B -> leader has zero held entries.
        node_b.release_all_async(tx_b, &[k1, k2]).await;
        assert_eq!(leader.held_entry_count(2), 0);
        assert_eq!(node_a.held_entry_count(), 0);
        assert_eq!(node_b.held_entry_count(), 0);
    }

    #[tokio::test]
    async fn two_sql_nodes_for_share_concurrent_deadlock_timeout_and_lease_expiry() {
        let (leader, term, node_a, node_b) = make_two_sql_nodes(Duration::from_millis(80));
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

        // 3. Crashed SQL node lease TTL expiry automatically frees leader lock for Node B.
        let crashed = Uuid::new_v4();
        let survivor = Uuid::new_v4();
        node_a
            .lock(crashed, k1.clone(), LockMode::Exclusive, Duration::from_secs(2))
            .await
            .unwrap();
        assert!(!node_b.try_lock_async(survivor, k1.clone(), LockMode::Exclusive).await.unwrap());
        tokio::time::sleep(Duration::from_millis(110)).await;
        assert!(
            node_b
                .try_lock_async(survivor, k1.clone(), LockMode::Exclusive)
                .await
                .unwrap(),
            "expired lease must be reaped automatically"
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
}
