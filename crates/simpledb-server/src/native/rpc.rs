//! A single implementation of local and authenticated remote group requests.
use super::*;
use axum::{
    Router,
    extract::{DefaultBodyLimit, State},
    http::StatusCode,
    routing::{get, post},
};
use bytes::Bytes;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use simpledb_catalog::native::{Directory, MetaCommand, MetaQuery, MetaReply};
use simpledb_consensus::Status;
use simpledb_storage::engine::native::{
    ResultData,
    transaction::{Status as TransactionStatus, Step},
};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};
use simpledb_common::observability::{HistogramSnapshot, LatencyHistogram};
use tokio::sync::Semaphore;

mod diagnostics;

const RPC: &str = "/internal/v1/cluster";
pub const INTERNAL_SECURITY_PATH: &str = "/internal/v1/security";
const MAX: usize = (36 << 20) + simpledb_consensus::transport::FRAME_HEADER_LEN;

/// Versioned authenticated internal RPC for bounded Meta lease renewal and
/// 2-phase push invalidation of `security_epoch` across all cluster nodes.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum SecurityRpcRequest {
    InvalidateSecurityEpoch {
        identity: simpledb_common::native::Identity,
        security_epoch: u64,
        catalog_version: u64,
    },
    RenewMetaLease {
        identity: simpledb_common::native::Identity,
    },
    EnsureSecurityBroadcast {
        identity: simpledb_common::native::Identity,
        #[serde(default)]
        min_security_epoch: u64,
        #[serde(default)]
        min_catalog_version: u64,
    },
    FenceTenant {
        identity: simpledb_common::native::Identity,
        tenant_id: simpledb_common::TenantId,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum SecurityRpcResponse {
    Ack {
        #[serde(default)]
        local_security_epoch: u64,
        #[serde(default)]
        local_catalog_version: u64,
    },
    Lease {
        identity: simpledb_common::native::Identity,
        security_epoch: u64,
        catalog_version: u64,
        round: u64,
        sealing: bool,
        ttl_ms: u64,
        #[serde(default)]
        meta_ts: u64,
    },
    Redirect {
        leader_node_id: u64,
    },
    Error(String),
}

pub(super) enum SecurityRpcErr {
    NotFound404,
    BadRequest400(DbError),
    Other(DbError),
}

#[derive(Serialize, Deserialize)]
pub(super) enum Call {
    Info,
    Barrier(u64),
    Retire(uuid::Uuid),
    Admin(membership::Administration),
    Handoff {
        group: u64,
        job: uuid::Uuid,
        revision: u64,
    },
    Quiesce {
        job: uuid::Uuid,
        resume: bool,
    },
    Configuration(u64, simpledb_common::native::Position),
    Confirm {
        failure: simpledb_catalog::native::membership::Repair,
        revision: u64,
    },
    Query(MetaQuery),
    Time(Demand),
    Change(MetaCommand),
    DataRead(u64, DataRead),
    DataWrite(u64, simpledb_storage::engine::native::Action),
    Collect(Collect),
    Conditional(u64, Box<Step>, Bytes),
    CertifiedCompute {
        group: u64,
        at_index: u64,
        progress: Box<simpledb_storage::engine::native::Frontier>,
        access: simpledb_storage::engine::native::gate::Access,
        context: Bytes,
        request: Bytes,
        deadline_ms: u64,
        #[serde(default)]
        lightweight: bool,
    },
    BatchConditional(u64, Box<Step>, Vec<Bytes>),
    FastWrite(u64, Box<data::FastWriteOp>),
}
impl Call {
    fn method_name(&self) -> &'static str {
        match self {
            Self::Info => "Info",
            Self::Barrier(_) => "Barrier",
            Self::Retire(_) => "Retire",
            Self::Admin(_) => "Admin",
            Self::Handoff { .. } => "Handoff",
            Self::Quiesce { .. } => "Quiesce",
            Self::Configuration(..) => "Configuration",
            Self::Confirm { .. } => "Confirm",
            Self::Query(_) => "MetaQuery",
            Self::Time(_) => "Time",
            Self::Change(_) => "MetaChange",
            Self::DataRead(..) => "DataRead",
            Self::DataWrite(..) => "DataWrite",
            Self::Collect(_) => "Collect",
            Self::Conditional(..) => "Conditional",
            Self::CertifiedCompute { .. } => "CertifiedCompute",
            Self::BatchConditional(..) => "BatchConditional",
            Self::FastWrite(..) => "FastWrite",
        }
    }
    fn target_group(&self) -> u64 {
        match self {
            Self::Barrier(g)
            | Self::Handoff { group: g, .. }
            | Self::Configuration(g, _)
            | Self::DataRead(g, _)
            | Self::DataWrite(g, _)
            | Self::Conditional(g, ..)
            | Self::CertifiedCompute { group: g, .. }
            | Self::BatchConditional(g, ..)
            | Self::FastWrite(g, _) => *g,
            _ => META,
        }
    }
    fn is_heavy_olap(&self) -> bool {
        matches!(
            self,
            Self::DataRead(
                _,
                DataRead::Compute { lightweight: false, .. }
                    | DataRead::Page { .. }
                    | DataRead::Capture
                    | DataRead::Archive { .. }
                    | DataRead::StrictArchive { .. }
                    | DataRead::ArchiveWitness { .. }
                    | DataRead::StrictWindow { .. }
            ) | Self::CertifiedCompute { lightweight: false, .. }
                | Self::Admin(_)
                | Self::Collect(_)
                | Self::Handoff { .. }
                | Self::Retire(_)
        )
    }
    fn mutates(&self) -> bool {
        matches!(
            self,
            Self::Change(_)
                | Self::DataWrite(..)
                | Self::Conditional(..)
                | Self::BatchConditional(..)
                | Self::FastWrite(..)
                | Self::Retire(_)
                | Self::Collect(Collect { apply: true, .. })
                | Self::Admin(
                    membership::Administration::Submit { preview: false, .. }
                        | membership::Administration::Cancel { .. }
                        | membership::Administration::SetAutomation(_)
                )
                | Self::Handoff { .. }
                | Self::Quiesce { .. }
        )
    }
}
#[derive(Serialize, Deserialize)]
pub(super) enum Reply {
    Info(Box<Info>),
    Barrier(simpledb_common::native::Position),
    Admin(Box<membership::Report>),
    Handoff(simpledb_catalog::native::membership::Evidence),
    Quiesced(uuid::Uuid),
    Configuration(Vec<u8>),
    Confirmed,
    Meta(MetaReply),
    Redirect(u64),
    Time(simpledb_tso::native::Ticket),
    Data(DataReply),
    Collected(CollectionReport),
}
#[derive(Serialize, Deserialize, Debug)]
pub struct Info {
    pub pod: Option<simpledb_catalog::native::membership::Pod>,
    pub native_format: u32,
    pub node: u64,
    pub store_id: uuid::Uuid,
    pub instance: uuid::Uuid,
    pub revision: u64,
    pub available: u64,
    pub disk: u64,
    /// Cumulative CPU microseconds and the effective quota in millicores.
    pub cpu: Option<(u64, u64)>,
    pub copy: simpledb_consensus::CopyStats,
    pub bytes: BTreeMap<u64, u64>,
    pub scheduler_blocked: Option<String>,
    pub restoring: std::collections::BTreeSet<u64>,
    pub mount_errors: BTreeMap<u64, String>,
    pub identity: simpledb_common::native::Identity,
    pub groups: Vec<Status>,
    pub baseline: Baseline,
    #[serde(default)]
    pub optimizations: super::Optimizations,
    #[serde(default)]
    pub read_replies: u64,
    #[serde(default)]
    pub archive: simpledb_storage::backup::archive::ArchiveMetrics,
    pub meta_sync: Option<simpledb_consensus::SyncStats>,
    pub data_sync: Option<simpledb_consensus::SyncStats>,
    pub clock: ClockStats,
    pub objects: simpledb_storage::store::ObjectStoreMetricsSnapshot,
    pub pipelines: BTreeMap<u64, data::Measurements>,
    pub lsm: BTreeMap<u64, data::LsmStatus>,
    pub memory: Option<simpledb_common::MemoryArbiterSnapshot>,
    pub streams: BTreeMap<u64, simpledb_storage::engine::native::Frontier>,
    pub meta_initialized: bool,
    pub sql_ready: bool,
    pub recovery: Option<simpledb_catalog::native::recovery::Recovery>,
}

#[derive(Debug, Clone)]
pub struct RpcMetricsSnapshot {
    pub oltp_permits_available: usize,
    pub olap_permits_available: usize,
    pub calls_total: u64,
    pub errors_total: u64,
    pub redirects_total: u64,
    pub busy_rejects_total: u64,
    pub duration: HistogramSnapshot,
}

pub(super) struct Dispatch {
    hints: RwLock<BTreeMap<u64, u64>>,
    oltp_permits: Arc<Semaphore>,
    olap_permits: Arc<Semaphore>,
    calls_total: AtomicU64,
    errors_total: AtomicU64,
    redirects_total: AtomicU64,
    busy_rejects_total: AtomicU64,
    duration: LatencyHistogram,
}
impl Dispatch {
    pub(super) fn snapshot(&self) -> RpcMetricsSnapshot {
        RpcMetricsSnapshot {
            oltp_permits_available: self.oltp_permits.available_permits(),
            olap_permits_available: self.olap_permits.available_permits(),
            calls_total: self.calls_total.load(Relaxed),
            errors_total: self.errors_total.load(Relaxed),
            redirects_total: self.redirects_total.load(Relaxed),
            busy_rejects_total: self.busy_rejects_total.load(Relaxed),
            duration: self.duration.snapshot(),
        }
    }
    pub(super) fn invalidate(&self, group: u64) {
        self.hints.write().remove(&group);
    }
    pub(super) fn refresh(&self, prior: Option<&Directory>, d: &Directory) {
        let mut h = self.hints.write();
        h.retain(|g, n| {
            d.placements
                .get(g)
                .is_some_and(|p| p.peers.values().any(|host| host == n))
        });
        for (&g, &(peer, term)) in &d.fleet.control.verified_leaders {
            if prior.and_then(|old| old.fleet.control.verified_leaders.get(&g))
                != Some(&(peer, term))
                && let Some(&n) = d.placements.get(&g).and_then(|p| p.peers.get(&peer))
            {
                h.insert(g, n);
            }
        }
    }
    pub fn new() -> Self {
        Self {
            hints: Default::default(),
            oltp_permits: Arc::new(Semaphore::new(1024)),
            olap_permits: Arc::new(Semaphore::new(64)),
            calls_total: AtomicU64::new(0),
            errors_total: AtomicU64::new(0),
            redirects_total: AtomicU64::new(0),
            busy_rejects_total: AtomicU64::new(0),
            duration: LatencyHistogram::new_storage(),
        }
    }
}
pub(super) fn encode<T: Serialize>(t: &T) -> DbResult<Vec<u8>> {
    bincode::serialize(t).map_err(crate::int_err)
}
pub(super) fn encode_framed<T: Serialize>(t: &T) -> DbResult<Vec<u8>> {
    let hdr = simpledb_consensus::transport::FRAME_HEADER_LEN;
    let sz = bincode::serialized_size(t).map_err(crate::int_err)? as usize;
    let mut out = Vec::with_capacity(hdr + sz);
    out.resize(hdr, 0);
    bincode::serialize_into(&mut out, t).map_err(crate::int_err)?;
    Ok(out)
}
pub(super) fn decode<T: serde::de::DeserializeOwned>(b: &[u8]) -> DbResult<T> {
    use bincode::Options as _;
    bincode::options()
        .with_fixint_encoding()
        .reject_trailing_bytes()
        .with_limit(crate::internal_dist::MAX_DIST_RPC_BYTES)
        .deserialize(b)
        .map_err(crate::cor_err)
}
fn wrong() -> DbError {
    crate::cor_err("unexpected group reply")
}

#[allow(clippy::too_many_arguments)]
fn record_rpc_span(
    tr: &crate::otel::OtelTracer,
    tc: &crate::otel::TraceContext,
    span_name: &'static str,
    kind: u8,
    node_attr: &'static str,
    node_id: u64,
    cmd: &Call,
    ok: bool,
    err_msg: Option<String>,
) {
    let (method, group) = (cmd.method_name(), cmd.target_group());
    tr.record_span_with(tc, span_name, kind, ok, || {
        let mut attrs = vec![
            ("rpc.system".into(), "simpledb.native".into()),
            ("rpc.method".into(), method.into()),
            (node_attr.into(), node_id.to_string()),
            ("raft.group_id".into(), group.to_string()),
        ];
        if let Some(m) = err_msg {
            attrs.push(("error.message".into(), m));
        }
        attrs
    });
}

// The outer error describes delivery. Once a peer returned a signed
// application result, never replace its backpressure or retry guidance
// with a later transport failure against a different voter.
pub(super) async fn remote(net: &Network, node: u64, cmd: &Call) -> DbResult<DbResult<Reply>> {
    remote_traced(net, node, cmd, None).await
}

pub(super) async fn remote_traced(
    net: &Network,
    node: u64,
    cmd: &Call,
    tracer: Option<&crate::otel::OtelTracer>,
) -> DbResult<DbResult<Reply>> {
    let buf = encode_framed(cmd)?;
    let ttl = match cmd {
        Call::DataRead(_, DataRead::Compute { deadline_ms, .. })
        | Call::CertifiedCompute { deadline_ms, .. } => {
            if *deadline_ms > 0 {
                (*deadline_ms).div_ceil(1000).saturating_add(2).clamp(2, 32)
            } else {
                32
            }
        }
        Call::Change(MetaCommand::Admission(
            simpledb_catalog::native::admission::Command::Expose(_),
        )) => 15,
        _ => 6,
    };
    let lane = if cmd.is_heavy_olap() {
        simpledb_consensus::transport::TransportLane::Bulk
    } else {
        simpledb_consensus::transport::TransportLane::Oltp
    };
    let otel_on = tracer.is_some_and(crate::otel::OtelTracer::is_enabled);
    let child_tc = otel_on
        .then(crate::otel::current_trace)
        .flatten()
        .map(|p| p.child_span());
    let tp_hdr = child_tc.as_ref().map(|c| c.child_traceparent());
    let raw_reply = net
        .call_framed_lane_traced(
            lane,
            node,
            RPC,
            buf,
            Duration::from_secs(ttl),
            tp_hdr.as_deref(),
        )
        .await
        .map_err(|e| {
            if cmd.mutates() {
                DbError::CommitOutcomeUnknown(format!("internal RPC to {node}: {e}"))
            } else {
                crate::busy_err(e)
            }
        });
    let decoded: DbResult<DbResult<Reply>> = match raw_reply {
        Ok(bytes) => {
            if matches!(cmd, Call::Info) {
                diagnostics::decode_info(&bytes)
            } else {
                decode::<DbResult<Reply>>(&bytes)
            }
        }
        Err(e) => Err(e),
    };
    if let (Some(tr), Some(tc)) = (tracer, child_tc.as_ref())
        && otel_on
    {
        let (ok, err_msg) = match &decoded {
            Ok(Ok(_)) => (true, None),
            Ok(Err(e)) => (false, Some(e.to_string())),
            Err(e) => (false, Some(e.to_string())),
        };
        record_rpc_span(tr, tc, "simpledb.native.rpc.client", 3, "peer.node_id", node, cmd, ok, err_msg);
    }
    decoded
}
/// Administrative commands address M using a member list that may include
/// retired seeds. Retry delivery only for calls with durable job identities.
pub(super) async fn meta_admin(net: &Network, cmd: Call) -> DbResult<Reply> {
    let mut last = crate::busy_err("no responding M leader");
    let mut candidates = net.nodes();
    candidates.reverse();
    let mut visited = std::collections::BTreeSet::new();
    while let Some(id) = candidates.pop() {
        if id == 0 || !visited.insert(id) {
            continue;
        }
        match remote(net, id, &cmd).await {
            Ok(Ok(Reply::Redirect(next))) => candidates.push(next),
            Ok(result) => return result,
            Err(e) => last = e,
        }
    }
    Err(last)
}
pub async fn inspect(net: &Network, id: u64) -> DbResult<Info> {
    match remote(net, id, &Call::Info).await?? {
        Reply::Info(info) => Ok(*info),
        _ => Err(wrong()),
    }
}
async fn accept(
    State(cluster): State<Arc<Cluster>>,
    headers: axum::http::HeaderMap,
    leaf: Option<axum::Extension<[u8; 32]>>,
    frame: Bytes,
) -> Result<Vec<u8>, StatusCode> {
    let req = cluster
        .net
        .verify(RPC, frame, leaf)
        .map_err(|_| StatusCode::FORBIDDEN)?;
    let call: Call = decode(&req.body).map_err(|_| StatusCode::BAD_REQUEST)?;
    let incoming_tc = headers
        .get(crate::otel::HDR_TRACEPARENT)
        .and_then(|v| v.to_str().ok())
        .and_then(|raw| crate::otel::TraceContext::from_traceparent_str(raw, Instant::now(), cluster.otel_enabled()));
    let result = if let Some(ref tc) = incoming_tc {
        let tid = tc.trace_id_str().to_owned();
        simpledb_sql::qos::CURRENT_TRACE_ID
            .scope(
                tid,
                crate::otel::CURRENT_TRACE.scope(tc.clone(), cluster.execute(&call)),
            )
            .await
    } else {
        cluster.execute(&call).await
    };
    if let Some(ref tc) = incoming_tc
        && cluster.otel_enabled()
    {
        record_rpc_span(
            &cluster.otel_tracer(), tc, "simpledb.native.rpc.server", 2, "simpledb.node_id",
            cluster.net.local(), &call, result.is_ok(), result.as_ref().err().map(ToString::to_string),
        );
    }
    match &result {
        Ok(Reply::Info(_)) => {
            let body = diagnostics::encode_info(&result)
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
            Ok(cluster.net.reply(RPC, &req, &body))
        }
        _ => {
            let framed = encode_framed(&result)
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
            Ok(cluster.net.reply_framed(RPC, &req, framed))
        }
    }
}

async fn handle_internal_security(
    State(cluster): State<Arc<Cluster>>,
    leaf: Option<axum::Extension<[u8; 32]>>,
    frame: Bytes,
) -> Result<Vec<u8>, StatusCode> {
    let req = cluster
        .net
        .verify(INTERNAL_SECURITY_PATH, frame, leaf)
        .map_err(|_| StatusCode::FORBIDDEN)?;
    let rpc_req: SecurityRpcRequest =
        serde_json::from_slice(&req.body).map_err(|_| StatusCode::BAD_REQUEST)?;
    let resp = cluster.execute_security_rpc(req.from, &rpc_req).await;
    let body = serde_json::to_vec(&resp).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(cluster.net.reply(INTERNAL_SECURITY_PATH, &req, &body))
}

impl Cluster {
    pub(super) fn router(self: &Arc<Self>) -> Router {
        self.net.router().merge(
            Router::new()
                .route(RPC, post(accept))
                .route(INTERNAL_SECURITY_PATH, post(handle_internal_security))
                .route(locks::INTERNAL_LOCKS_PATH, post(locks::handle_internal_locks))
                .route("/live", get(|| async { "ok" }))
                .layer(DefaultBodyLimit::max(MAX))
                .with_state(self.clone()),
        )
    }

    pub(super) async fn execute_security_rpc(
        &self,
        from_node: u64,
        req: &SecurityRpcRequest,
    ) -> SecurityRpcResponse {
        match req {
            SecurityRpcRequest::InvalidateSecurityEpoch {
                identity,
                security_epoch,
                catalog_version,
            } => {
                if *identity != self.spec.identity {
                    return SecurityRpcResponse::Error("cluster identity mismatch".into());
                }
                let (local_security_epoch, local_catalog_version) =
                    self.apply_security_invalidation(*security_epoch, *catalog_version);
                SecurityRpcResponse::Ack {
                    local_security_epoch,
                    local_catalog_version,
                }
            }
            SecurityRpcRequest::RenewMetaLease { identity } => {
                if *identity != self.spec.identity {
                    return SecurityRpcResponse::Error("cluster identity mismatch".into());
                }
                let Some(peer) = self.net.peer(META) else {
                    let hint = self.dispatch.hints.read().get(&META).copied().unwrap_or(0);
                    return SecurityRpcResponse::Redirect {
                        leader_node_id: hint,
                    };
                };
                if !peer.is_serving_leader() {
                    let leader_node_id = self
                        .net
                        .node(META, peer.leader_id())
                        .unwrap_or(0);
                    return SecurityRpcResponse::Redirect { leader_node_id };
                }
                let _ = self.meta_leader_serving_since();
                let verified_term = if let Some(at) = peer.wait_lease_read().await {
                    at.term
                } else {
                    match peer.read_index().await {
                        Ok(at) => at.term,
                        Err(e) => return SecurityRpcResponse::Error(e.to_string()),
                    }
                };
                if !peer.is_leader_fast() || peer.current_term() != verified_term {
                    let leader_node_id = self.net.node(META, peer.leader_id()).unwrap_or(0);
                    return SecurityRpcResponse::Redirect { leader_node_id };
                }
                // SEC-2 linearization (Dekker ordering): record the peer's lease BEFORE reading
                // `self.meta.lease_snapshot()` so any concurrent `Expose` + `broadcast_invalidate`
                // either observes this new lease grant (and waits for ACK/expiry) OR commits its
                // newer `security_epoch` before our `lease_snapshot()` read observes it.
                let ttl = self.meta_lease_ttl();
                if from_node != self.net.local() && from_node != 0 {
                    self.record_peer_meta_lease(from_node, Instant::now() + ttl);
                }
                let snap = match self.meta.lease_snapshot() {
                    Ok(s) => s,
                    Err(e) => return SecurityRpcResponse::Error(e.to_string()),
                };
                if snap.retiring {
                    return SecurityRpcResponse::Error("cluster retiring".into());
                }
                SecurityRpcResponse::Lease {
                    identity: self.spec.identity,
                    security_epoch: snap.security_epoch,
                    catalog_version: snap.catalog_version,
                    round: snap.round,
                    sealing: snap.sealing,
                    ttl_ms: ttl.as_millis() as u64,
                    meta_ts: self.max_known_m_ts(),
                }
            }
            SecurityRpcRequest::EnsureSecurityBroadcast {
                identity,
                min_security_epoch,
                min_catalog_version,
            } => {
                if *identity != self.spec.identity {
                    return SecurityRpcResponse::Error("cluster identity mismatch".into());
                }
                let Some(peer) = self.net.peer(META) else {
                    let hint = self.dispatch.hints.read().get(&META).copied().unwrap_or(0);
                    return SecurityRpcResponse::Redirect {
                        leader_node_id: hint,
                    };
                };
                if !peer.is_serving_leader() {
                    let leader_node_id = self.net.node(META, peer.leader_id()).unwrap_or(0);
                    return SecurityRpcResponse::Redirect { leader_node_id };
                }
                if peer.wait_lease_read().await.is_none()
                    && let Err(e) = peer.read_index().await
                {
                    return SecurityRpcResponse::Error(e.to_string());
                }
                let snap = match self.meta.lease_snapshot() {
                    Ok(s) => s,
                    Err(e) => return SecurityRpcResponse::Error(e.to_string()),
                };
                let target_sec = snap.security_epoch.max(*min_security_epoch);
                let target_cat = snap.catalog_version.max(*min_catalog_version);
                if target_sec > self.last_broadcast_security_epoch() {
                    self.broadcast_invalidate_security_epoch(target_sec, target_cat)
                        .await;
                }
                SecurityRpcResponse::Ack {
                    local_security_epoch: target_sec,
                    local_catalog_version: target_cat,
                }
            }
            SecurityRpcRequest::FenceTenant {
                identity,
                tenant_id,
            } => {
                if *identity != self.spec.identity {
                    return SecurityRpcResponse::Error("cluster identity mismatch".into());
                }
                if *tenant_id == 0 || *tenant_id == simpledb_common::DEFAULT_TENANT_ID {
                    return SecurityRpcResponse::Error("cannot fence default tenant".into());
                }
                self.apply_tenant_fence(*tenant_id).await;
                let st = self.meta_lease_state();
                SecurityRpcResponse::Ack {
                    local_security_epoch: st.security_epoch,
                    local_catalog_version: st.catalog_version,
                }
            }
        }
    }

    pub(super) async fn send_security_rpc(
        &self,
        node: u64,
        req: &SecurityRpcRequest,
        timeout: Duration,
    ) -> Result<SecurityRpcResponse, SecurityRpcErr> {
        let body = serde_json::to_vec(req).map_err(|e| SecurityRpcErr::Other(crate::int_err(e)))?;
        let hdr = simpledb_consensus::transport::FRAME_HEADER_LEN;
        let mut framed = Vec::with_capacity(hdr + body.len());
        framed.resize(hdr, 0);
        framed.extend_from_slice(&body);
        let raw = self
            .net
            .call_framed_lane(
                simpledb_consensus::transport::TransportLane::Control,
                node,
                INTERNAL_SECURITY_PATH,
                framed,
                timeout,
            )
            .await
            .map_err(|e| {
                if matches!(&e, DbError::Storage(m) if m.contains("HTTP 404 Not Found")) {
                    SecurityRpcErr::NotFound404
                } else if matches!(&e, DbError::Storage(m) if m.contains("HTTP 400 Bad Request")) {
                    SecurityRpcErr::BadRequest400(e)
                } else {
                    SecurityRpcErr::Other(e)
                }
            })?;
        serde_json::from_slice(&raw).map_err(|e| SecurityRpcErr::Other(crate::cor_err(e)))
    }

    pub(super) async fn route_security_to_meta(
        &self,
        req: &SecurityRpcRequest,
        timeout: Duration,
    ) -> DbResult<SecurityRpcResponse> {
        let leader = self
            .net
            .peer(META)
            .and_then(|p| self.net.node(META, p.leader_id()))
            .or_else(|| self.dispatch.hints.read().get(&META).copied());
        let mut targets = self.net.targets(META);
        let mut others = self.net.nodes();
        others.retain(|n| !targets.contains(n));
        targets.extend(others);
        targets.reverse();
        if let Some(n) = leader {
            targets.push(n);
        }
        let mut attempted = std::collections::BTreeSet::new();
        let mut last_err = crate::busy_err("no responding Meta leader for security lease");
        while let Some(node) = targets.pop() {
            if node == 0 || !attempted.insert(node) {
                continue;
            }
            let reply = if node == self.net.local() {
                Ok(self.execute_security_rpc(self.net.local(), req).await)
            } else {
                self.send_security_rpc(node, req, timeout).await
            };
            match reply {
                Ok(SecurityRpcResponse::Redirect { leader_node_id }) => {
                    if leader_node_id != 0 {
                        targets.push(leader_node_id);
                    }
                }
                Ok(SecurityRpcResponse::Error(msg)) => {
                    last_err = crate::busy_err(msg);
                }
                Ok(resp) => {
                    if self.dispatch.hints.read().get(&META).copied() != Some(node) {
                        self.dispatch.hints.write().insert(META, node);
                    }
                    return Ok(resp);
                }
                Err(SecurityRpcErr::NotFound404) => {
                    return Err(crate::busy_err(
                        "Meta leader does not support /internal/v1/security (legacy peer)",
                    ));
                }
                Err(SecurityRpcErr::BadRequest400(e) | SecurityRpcErr::Other(e)) => {
                    last_err = e;
                }
            }
        }
        Err(last_err)
    }
    pub fn info(&self) -> Info {
        let groups = self.net.peers().iter().map(|p| p.status()).collect();
        let mut bytes = self.data.sizes();
        if let Some(p) = &self._meta_pool {
            bytes.insert(META, p.journal().bytes());
        }
        type DiskStats = (std::path::PathBuf, std::time::Instant, u64, u64);
        static DISK_STATS_CACHE: std::sync::OnceLock<parking_lot::Mutex<Option<DiskStats>>> =
            std::sync::OnceLock::new();
        let (available, disk) = {
            let mut g = DISK_STATS_CACHE.get_or_init(|| parking_lot::Mutex::new(None)).lock();
            if let Some((ref p, at, avail, total)) = *g
                && *p == self.volume.path
                && at.elapsed() < Duration::from_secs(2)
            {
                (avail, total)
            } else {
                let avail = fs2::available_space(&self.volume.path).unwrap_or_default();
                let total = fs2::total_space(&self.volume.path).unwrap_or_default();
                *g = Some((self.volume.path.clone(), std::time::Instant::now(), avail, total));
                (avail, total)
            }
        };
        // Balance computes a rate from consecutive samples. Reusing a cumulative
        // counter across reporting intervals creates false idle and overload spikes.
        let cpu = simpledb_common::cgroup::cpu_usage()
            .map(|(us, cores)| (us, (cores * 1000.0).round() as u64));
        Info {
            pod: self.pod,
            native_format: simpledb_catalog::native::membership::NATIVE_FORMAT,
            store_id: self.member.store_id,
            instance: self.clock.instance(),
            available,
            disk,
            cpu,
            bytes,
            copy: self.net.copy_budget().stats(),
            revision: self.topology.revision(),
            scheduler_blocked: self.topology.blocked.read().clone(),
            restoring: self.topology.restoring.read().clone(),
            mount_errors: self.topology.mount_errors.read().clone(),
            streams: self.data.cursors(),
            node: self.net.local(),
            identity: self.spec.identity,
            groups,
            baseline: self.baseline,
            optimizations: self.optimizations,
            read_replies: self.net.read_reply_count(),
            archive: self.archive_metrics(),
            meta_sync: self._meta_pool.as_ref().map(|p| p.journal().sync_stats()),
            data_sync: self.data.sync_stats(),
            pipelines: self.data.pipelines(),
            lsm: self.data.lsm(),
            memory: self.data.queries.global_budget().map(|b| b.snapshot()),
            clock: self.clock_stats(),
            objects: self.data.objects(),
            sql_ready: self.accepts_sql()
                && self.sql_ready.load(std::sync::atomic::Ordering::Acquire)
                && !matches!(self.meta.query(&MetaQuery::Recovery),Ok(MetaReply::Recovery(r)) if r.retirement.is_some()),
            recovery: if let Ok(MetaReply::Recovery(r)) = self.meta.query(&MetaQuery::Recovery) {
                Some(*r)
            } else {
                None
            },
            meta_initialized: matches!(
                self.meta.query(&MetaQuery::Directory),
                Ok(MetaReply::Directory(_))
            ),
        }
    }
    pub fn rpc_metrics(&self) -> RpcMetricsSnapshot {
        self.dispatch.snapshot()
    }
    pub fn mark_sql_ready(&self, ready: bool) {
        self.sql_ready
            .store(ready, std::sync::atomic::Ordering::Release);
    }
    fn note_step_start(&self, step: &Step) {
        if let Step::Start { plan, .. } = step
            && plan.guard.identity == self.spec.identity
        {
            self.note_m_ts(plan.start);
        }
    }
    async fn execute(&self, cmd: &Call) -> DbResult<Reply> {
        let t0 = Instant::now();
        self.dispatch.calls_total.fetch_add(1, Relaxed);
        let res = self.execute_inner(cmd).await;
        self.dispatch.duration.observe_us(t0.elapsed().as_micros() as u64);
        match &res {
            Ok(Reply::Redirect(_)) => {
                self.dispatch.redirects_total.fetch_add(1, Relaxed);
            }
            Err(_) => {
                self.dispatch.errors_total.fetch_add(1, Relaxed);
            }
            Ok(_) => {}
        }
        res
    }
    async fn execute_inner(&self, cmd: &Call) -> DbResult<Reply> {
        let heavy = cmd.is_heavy_olap();
        let permits = if heavy {
            &self.dispatch.olap_permits
        } else {
            &self.dispatch.oltp_permits
        };
        let (_fast_slot, _slow_slot) = if let Ok(slot) = permits.try_acquire() {
            (Some(slot), None)
        } else if heavy {
            match tokio::time::timeout(
                Duration::from_millis(50),
                permits.clone().acquire_owned(),
            )
            .await
            {
                Ok(Ok(slot)) => (None, Some(slot)),
                _ => {
                    self.dispatch.busy_rejects_total.fetch_add(1, Relaxed);
                    return Err(crate::busy_err("busy group endpoint"));
                }
            }
        } else {
            self.dispatch.busy_rejects_total.fetch_add(1, Relaxed);
            return Err(crate::busy_err("busy group endpoint"));
        };
        if matches!(cmd, Call::Info) {
            return Ok(Reply::Info(Box::new(self.info())));
        }
        if let Call::Confirm { failure, revision } = cmd {
            self.confirm(failure, *revision).await?;
            return Ok(Reply::Confirmed);
        }
        if let Call::Quiesce { job, resume } = cmd {
            return Ok(Reply::Quiesced(
                Box::pin(self.quiesce(*job, *resume)).await?,
            ));
        }
        if let Call::CertifiedCompute {
            group,
            at_index,
            progress,
            access,
            context,
            request,
            deadline_ms,
            ..
        } = cmd
        {
            let (Ok(machine), Some(peer)) = (self.local_machine(*group), self.net.peer(*group))
            else {
                return Err(crate::busy_err("replica not mounted for certified compute"));
            };
            if peer.applied_index() < *at_index {
                let mut changed = machine.subscribe();
                let _ = tokio::time::timeout(Duration::from_millis(5), async {
                    while peer.applied_index() < *at_index && changed.changed().await.is_ok() {}
                })
                .await;
            }
            if peer.applied_index() < *at_index {
                return Err(crate::busy_err("replica behind certified barrier"));
            }
            let view = machine.certified_view(access, progress)?;
            let out = self
                .compute(view, access, context, request, *deadline_ms)
                .await?;
            return Ok(Reply::Data(DataReply::Computed(out)));
        }
        let id = cmd.target_group();
        let Some(peer) = self.net.peer(id) else {
            return Ok(Reply::Redirect(0));
        };
        if !peer.is_serving_leader() {
            if !peer.is_leader_fast() {
                return Ok(Reply::Redirect(
                    self.net.node(id, peer.leader_id()).unwrap_or(0),
                ));
            }
            let status = peer.status();
            if !status.is_leader() {
                return Ok(Reply::Redirect(
                    self.net.node(id, status.leader).unwrap_or(0),
                ));
            }
            if !status.serving {
                // Neither the outgoing leader nor a freshly elected leader that
                // has yet to apply its term can safely accept this new request.
                return Ok(Reply::Redirect(
                    status
                        .transferring_to
                        .and_then(|p| self.net.node(id, p))
                        .unwrap_or(0),
                ));
            }
        }
        match cmd {
            Call::Info | Call::Confirm { .. } | Call::Quiesce { .. } | Call::CertifiedCompute { .. } => unreachable!(),
            Call::Barrier(_) => Ok(Reply::Barrier(peer.read_index().await?)),
            Call::Admin(req) => Ok(Reply::Admin(Box::new(Box::pin(self.admin(req)).await?))),
            Call::Handoff { job, revision, .. } => Ok(Reply::Handoff(
                Box::pin(self.handoff(&peer, *job, *revision)).await?,
            )),
            Call::Retire(job) => Ok(Reply::Meta(Box::pin(self.begin_retirement(*job)).await?)),
            Call::Collect(request) => Ok(Reply::Collected(Box::pin(self.collect(*request)).await?)),
            Call::Time(d) => Ok(Reply::Time(self.clock.request(*d).await?)),
            Call::DataRead(_, q) => {
                if let Some(a) = q.access()
                    && a.proof.identity == self.spec.identity
                {
                    self.note_m_ts(a.ts);
                }
                Ok(Reply::Data(self.local_read(id, &peer, q).await?))
            }
            Call::DataWrite(_, action) => {
                if let simpledb_storage::engine::native::Action::Transaction(step) = action {
                    self.note_step_start(step);
                }
                Ok(Reply::Data(self.local_write(id, &peer, action.clone()).await?))
            }
            Call::Conditional(_, step, key) => {
                self.note_step_start(step);
                Ok(Reply::Data(self.local_conditional(id, &peer, *step.clone(), key.clone()).await?))
            }
            Call::BatchConditional(_, step, keys) => {
                self.note_step_start(step);
                Ok(Reply::Data(self.local_batch_conditional(id, &peer, *step.clone(), keys.clone()).await?))
            }
            Call::FastWrite(_, op) => Ok(Reply::Data(
                self.local_fast_write(id, &peer, op.as_ref().clone()).await?,
            )),
            Call::Configuration(_, at) => {
                Ok(Reply::Configuration(peer.configuration_at(*at).await?))
            }
            Call::Query(q) => {
                let at = peer.read_index().await?;
                let result = self.meta.query(q)?;
                if !peer.is_leader_fast() || peer.current_term() != at.term {
                    return Err(crate::busy_err("metadata leadership changed"));
                }
                Ok(Reply::Meta(result))
            }
            Call::Change(c) => {
                let is_expose = matches!(
                    c,
                    MetaCommand::Admission(
                        simpledb_catalog::native::admission::Command::Expose(_)
                    )
                );
                let sec_before = if is_expose {
                    self.meta.security_epoch().unwrap_or(0)
                } else {
                    0
                };
                let ack = peer.propose(encode(c)?).await?;
                let meta_reply = decode::<DbResult<MetaReply>>(&ack.result)??;
                if is_expose
                    && let Ok(snap) = self.meta.lease_snapshot()
                    && (snap.security_epoch > sec_before
                        || (snap.security_epoch
                            > simpledb_catalog::native::admission::INITIAL_SECURITY_EPOCH
                            && snap.security_epoch > self.last_broadcast_security_epoch()))
                {
                    self.broadcast_invalidate_security_epoch(
                        snap.security_epoch,
                        snap.catalog_version,
                    )
                    .await;
                }
                Ok(Reply::Meta(meta_reply))
            }
        }
    }
    pub(super) async fn route(&self, group: u64, cmd: &Call) -> DbResult<Reply> {
        // Retry only redirects before dispatch. In particular, a transport
        // error after a write and a signed application result return unchanged.
        let mut retry = [5, 15, 40].into_iter();
        loop {
            let leader = self
                .net
                .peer(group)
                .and_then(|p| self.net.node(group, p.leader_id()))
                .or_else(|| self.dispatch.hints.read().get(&group).copied());
            let mut targets = self.net.targets(group);
            if group == META {
                // A non-voter may only have an old seed list. Any still known
                // server can redirect it to the latest leader.
                let mut others = self.net.nodes();
                others.retain(|n| !targets.contains(n));
                targets.extend(others);
            }
            targets.reverse();
            if let Some(n) = leader {
                targets.push(n);
            }
            let mut attempted = std::collections::BTreeSet::new();
            let mut unreachable = None;
            let mut saw_redirect = false;
            while let Some(node) = targets.pop() {
                if node == 0 || !attempted.insert(node) {
                    continue;
                }
                let reply = if node == self.net.local() {
                    self.execute(cmd).await
                } else {
                    let tr = self.otel_tracer();
                    match remote_traced(&self.net, node, cmd, tr.is_enabled().then_some(&tr)).await {
                        Ok(r) => r,
                        Err(e @ DbError::ServerBusy(_)) => {
                            unreachable = Some(e);
                            continue;
                        }
                        Err(e) => {
                            // Clear stale leader hint if this node failed during transport so
                            // subsequent mutating RPCs do not stay pinned to a dead leader.
                            if self.dispatch.hints.read().get(&group).copied() == Some(node) {
                                self.dispatch.invalidate(group);
                            }
                            return Err(e);
                        }
                    }
                };
                match reply {
                    Ok(Reply::Redirect(n)) => {
                        saw_redirect = true;
                        targets.push(n);
                    }
                    Ok(reply) => {
                        if self.dispatch.hints.read().get(&group).copied() != Some(node) {
                            self.dispatch.hints.write().insert(group, node);
                        }
                        return Ok(reply);
                    }
                    Err(e) => return Err(e),
                }
            }
            self.dispatch.invalidate(group);
            if !saw_redirect
                && let Some(e) = unreachable
            {
                return Err(e);
            }
            let Some(delay) = retry.next() else {
                if let Some(e) = unreachable {
                    return Err(e);
                }
                return Err(crate::busy_err(format!(
                    "group {group} has no available leader"
                )));
            };
            tokio::time::sleep(Duration::from_millis(delay)).await;
        }
    }
    pub(crate) async fn conditional_start(
        &self,
        group: u64,
        step: Step,
        key: Bytes,
    ) -> DbResult<TransactionStatus> {
        match self
            .route(group, &Call::Conditional(group, Box::new(step), key))
            .await?
        {
            Reply::Data(DataReply::Applied(ResultData::Transaction(status))) => Ok(*status),
            _ => Err(wrong()),
        }
    }
    pub(crate) async fn batch_conditional_start(
        &self,
        group: u64,
        step: Step,
        keys: Vec<Bytes>,
    ) -> DbResult<TransactionStatus> {
        match self
            .route(group, &Call::BatchConditional(group, Box::new(step), keys))
            .await?
        {
            Reply::Data(DataReply::Applied(ResultData::Transaction(status))) => Ok(*status),
            _ => Err(wrong()),
        }
    }
    /// Deterministic home replica node for OLAP compute fanout so every data shard
    /// stays pinned to one dedicated node's L1 cache and CPU cores even when Raft
    /// leaders cluster unevenly on a subset of nodes.
    pub fn compute_home(&self, group: u64) -> Option<u64> {
        let mut voters = self.net.targets(group);
        if voters.is_empty() {
            return None;
        }
        voters.sort_unstable();
        voters.dedup();
        let idx = (group.saturating_sub(2) as usize) % voters.len();
        Some(voters[idx])
    }
    /// Execute a certified OLAP compute task directly on a specific replica `node`
    /// using the leader-certified `(at_index, progress, access)` snapshot barrier.
    #[allow(clippy::too_many_arguments)]
    pub async fn certified_compute_on(
        &self,
        node: u64,
        group: u64,
        at_index: u64,
        progress: &simpledb_storage::engine::native::Frontier,
        access: &simpledb_storage::engine::native::gate::Access,
        context: Bytes,
        request: Bytes,
        deadline_ms: u64,
        lightweight: bool,
    ) -> DbResult<Bytes> {
        let cmd = Call::CertifiedCompute {
            group,
            at_index,
            progress: Box::new(progress.clone()),
            access: access.clone(),
            context,
            request,
            deadline_ms,
            lightweight,
        };
        let reply = if node == self.net.local() {
            self.execute(&cmd).await?
        } else {
            let tr = self.otel_tracer();
            remote_traced(&self.net, node, &cmd, tr.is_enabled().then_some(&tr)).await??
        };
        match reply {
            Reply::Data(DataReply::Computed(raw)) => Ok(raw),
            _ => Err(wrong()),
        }
    }
    pub async fn read_meta(&self, q: MetaQuery) -> DbResult<MetaReply> {
        match self.route(META, &Call::Query(q)).await? {
            Reply::Meta(r) => Ok(r),
            _ => Err(wrong()),
        }
    }
    pub async fn write_meta(&self, c: MetaCommand) -> DbResult<MetaReply> {
        match self.route(META, &Call::Change(c)).await? {
            Reply::Meta(r) => Ok(r),
            _ => Err(wrong()),
        }
    }
    pub async fn directory(&self) -> DbResult<simpledb_catalog::native::Directory> {
        match self.read_meta(MetaQuery::Directory).await? {
            MetaReply::Directory(layout) => {
                layout.validate(&self.spec)?;
                Ok(*layout)
            }
            MetaReply::Pending => Err(crate::busy_err("cluster is initializing")),
            _ => Err(wrong()),
        }
    }
}
