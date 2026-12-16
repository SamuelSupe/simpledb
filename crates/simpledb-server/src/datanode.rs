//! Phase 2.1: Single-process Multi-LS `DataNode` with cgroup-aware `GlobalMemoryArbiter`,
//! shared `TieredCache` (L1 + NVMe Segmented Slab L2), and multi-LS HTTP/gRPC port multiplexing.
use crate::grpc::build_cell_grpc_router;
use crate::ha::{ORPHAN_PINS, spawn_standby_failover_loop};
use crate::oidc::OidcVerifier;
use crate::otel::OtelTracer;
use crate::server::{AppState, ServerOptions, build_node_runtime, build_router, make_app_state};
use crate::sse::{spawn_ha_hybrid_follower_with_tls, spawn_hybrid_follower_with_tls};
use crate::tls::{build_http_client, build_tls_acceptor, serve_axum_and_grpc_with_optional_tls, wait_shutdown};
use crate::{int_err, match_secret, sem_err};
use axum::Router;
use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, Request, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use dashmap::DashMap;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use serde_json::json;
use simpledb_common::config::{AuthConfig, ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_common::{DbResult, NodeRole};
use simpledb_storage::cache::{CacheMetricsSnapshot, TieredCache};
use simpledb_storage::{InMemorySstRefTracker, PrimaryStorage, ReplicaStorage, StorageEngine};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::sync::{Mutex as AsyncMutex, watch};
use tokio::task::JoinHandle;
use tower::ServiceExt;

pub const HDR_LS_ID: &str = "x-db-ls-id";
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemoryArbiterSnapshot {
    pub total_budget_bytes: u64, pub cgroup_detected: bool,
    pub block_cache_budget_bytes: u64, pub memtable_budget_bytes: u64, pub sql_qos_budget_bytes: u64,
    pub memtable_in_use_bytes: u64, pub sql_qos_in_use_bytes: u64,
}

pub struct GlobalMemoryArbiter {
    total_budget_bytes: u64, cgroup_detected: bool, block_cache_budget_bytes: u64, memtable_budget_bytes: u64, sql_qos_budget_bytes: u64,
    memtable_in_use: AtomicU64, sql_qos_in_use: AtomicU64,
}

fn try_reserve_atomic(counter: &AtomicU64, limit: u64, bytes: u64) -> bool {
    counter.try_update(Ordering::AcqRel, Ordering::Relaxed, |cur| { let next = cur.saturating_add(bytes); (next <= limit).then_some(next) }).is_ok()
}
fn release_atomic(counter: &AtomicU64, bytes: u64) {
    let _ = counter.try_update(Ordering::AcqRel, Ordering::Relaxed, |cur| Some(cur.saturating_sub(bytes)));
}

impl GlobalMemoryArbiter {
    pub fn detect_cgroup_memory_limit() -> Option<u64> {
        for path in ["/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/memory/memory.limit_in_bytes"] {
            if let Ok(raw) = std::fs::read_to_string(path) && let Ok(v) = raw.trim().parse::<u64>() && ((64 << 20)..(1u64 << 50)).contains(&v)
            { return Some(v); }
        }
        None
    }
    pub fn new(explicit_limit_bytes: Option<u64>) -> Arc<Self> {
        let (total_budget_bytes, cgroup_detected) = match explicit_limit_bytes.filter(|&v| v > 0) {
            Some(v) => (v.max(64 << 20), false),
            None => match Self::detect_cgroup_memory_limit() { Some(v) => (v, true), None => (4u64 << 30, false) },
        }; let usable = (total_budget_bytes / 5) * 4;
        let block_cache_budget_bytes = ((usable as u128 * 45) / 100) as u64; let memtable_budget_bytes = ((usable as u128 * 30) / 100) as u64;
        let sql_qos_budget_bytes = usable.saturating_sub(block_cache_budget_bytes).saturating_sub(memtable_budget_bytes); Arc::new(Self {
            total_budget_bytes, cgroup_detected, block_cache_budget_bytes: block_cache_budget_bytes.max(16 << 20),
            memtable_budget_bytes: memtable_budget_bytes.max(16 << 20), sql_qos_budget_bytes: sql_qos_budget_bytes.max(16 << 20),
            memtable_in_use: AtomicU64::new(0), sql_qos_in_use: AtomicU64::new(0),
        })
    }
    pub fn block_cache_budget_bytes(&self) -> u64 { self.block_cache_budget_bytes }
    pub fn memtable_budget_bytes(&self) -> u64 { self.memtable_budget_bytes }
    pub fn sql_qos_budget_bytes(&self) -> u64 { self.sql_qos_budget_bytes }
    pub fn try_reserve_memtable(&self, bytes: u64) -> bool { try_reserve_atomic(&self.memtable_in_use, self.memtable_budget_bytes, bytes) }
    pub fn release_memtable(&self, bytes: u64) { release_atomic(&self.memtable_in_use, bytes) }
    pub fn try_reserve_sql(&self, bytes: u64) -> bool { try_reserve_atomic(&self.sql_qos_in_use, self.sql_qos_budget_bytes, bytes) }
    pub fn release_sql(&self, bytes: u64) { release_atomic(&self.sql_qos_in_use, bytes) }
    pub fn snapshot(&self) -> MemoryArbiterSnapshot {
        MemoryArbiterSnapshot {
            total_budget_bytes: self.total_budget_bytes, cgroup_detected: self.cgroup_detected,
            block_cache_budget_bytes: self.block_cache_budget_bytes, memtable_budget_bytes: self.memtable_budget_bytes, sql_qos_budget_bytes: self.sql_qos_budget_bytes,
            memtable_in_use_bytes: self.memtable_in_use.load(Ordering::Relaxed), sql_qos_in_use_bytes: self.sql_qos_in_use.load(Ordering::Relaxed),
        }
    }
}
#[derive(Debug, Clone)]
pub struct LsMountConfig {
    pub ls_id: String, pub role: NodeRole, pub storage: StorageConfig, pub primary_url: Option<String>, pub txn: TxnConfig, pub opts: ServerOptions,
}

pub struct LogStreamHost {
    pub ls_id: String, pub state: AppState, pub http_router: Router, pub grpc_router: Router, sst_refs: Arc<InMemorySstRefTracker>,
    shutdown_tx: watch::Sender<bool>, lease_shutdown_tx: watch::Sender<bool>, bg_handles: AsyncMutex<Vec<JoinHandle<()>>>,
}

impl LogStreamHost {
    pub fn role(&self) -> NodeRole { self.state.role() }
    pub fn visible_lsn(&self) -> u64 { self.state.sql().storage().visible_lsn() }
    pub fn writer_epoch(&self) -> u64 { self.state.sql().storage().writer_epoch() }
    pub async fn promote_in_place(&self, term: u64, lease_id: Option<i64>) -> DbResult<Duration> {
        let t0 = Instant::now(); let _hg = self.state.ha_lifecycle_lock.lock().await;
        let cur = self.state.current_runtime(); if cur.role == NodeRole::Primary && !self.state.is_primary_fenced(&cur) { return Ok(t0.elapsed()); }
        let Some(rep) = cur.replica_storage.clone() else { return Err(sem_err(format!("LS '{}' has no warm replica runtime", self.ls_id))); };
        let primary = rep.promote_in_place(self.state.storage_cfg.clone(), term, lease_id).await?;
        primary.set_sst_ref_tracker(self.ls_id.clone(), self.sst_refs.clone()); let _ = primary.clear_orphan_pins(ORPHAN_PINS).await;
        let new_rt = build_node_runtime(self.ls_id.clone(), NodeRole::Primary, primary.clone(), Some(primary), None, &self.state.storage_cfg, self.state.txn_cfg.clone()).await?;
        self.state.swap_runtime(new_rt); rep.stop_background_sync(); for h in self.bg_handles.lock().await.drain(..) { h.abort(); }
        self.state.ha_term.store(term, Ordering::Release); self.state.ha_demoted.store(false, Ordering::Release); Ok(t0.elapsed())
    }
    pub async fn demote_to_replica(&self, follow_primary_url: Option<String>) -> DbResult<()> {
        let _hg = self.state.ha_lifecycle_lock.lock().await; let cur = self.state.current_runtime();
        let Some(primary) = cur.primary_storage.clone() else { return Ok(()); }; cur.control.shutdown();
        let replica = primary.demote_to_replica().await?;
        let new_rt = build_node_runtime(self.ls_id.clone(), NodeRole::Replica, replica.clone(), None, Some(replica.clone()), &self.state.storage_cfg, self.state.txn_cfg.clone()).await?;
        self.state.swap_runtime(new_rt); self.state.ha_demoted.store(false, Ordering::Release);
        if let Some(purl) = follow_primary_url && let Ok(cli) = build_http_client(self.state.client_tls.as_ref(), 4, 3) {
            self.bg_handles.lock().await.push(spawn_hybrid_follower_with_tls(purl, replica, cli, self.state.client_tls.clone(), self.state.auth_cfg.admin_token.clone(), self.state.shutdown_rx.clone()));
        }
        Ok(())
    }
    pub async fn shutdown(&self) {
        let _ = self.lease_shutdown_tx.send(true); let _ = self.shutdown_tx.send(true);
        self.state.ha_demoted.store(true, Ordering::Release); let rt = self.state.current_runtime(); rt.control.shutdown();
        if let Some(p) = &rt.primary_storage { p.mark_fenced(); let _ = tokio::time::timeout(Duration::from_secs(2), p.graceful_shutdown()).await; }
        for h in self.bg_handles.lock().await.drain(..) { h.abort(); }
    }
}

pub struct DataNodeState {
    pub node_id: String, pub shards: DashMap<String, Arc<LogStreamHost>>, pub default_ls: RwLock<Option<String>>,
    pub shared_cache: TieredCache, pub sst_refs: Arc<InMemorySstRefTracker>, pub mem_arbiter: Arc<GlobalMemoryArbiter>,
    pub fg_runtime: tokio::runtime::Handle, pub bg_runtime: tokio::runtime::Handle,
    pub auth_cfg: AuthConfig, pub base_txn_cfg: TxnConfig, mount_lock: AsyncMutex<()>,
}
#[derive(Debug, Clone, Serialize)]
pub struct LsStatusInfo { pub ls_id: String, pub role: String, pub visible_lsn: u64, pub writer_epoch: u64, pub ha_term: u64 }
#[derive(Debug, Clone, Serialize)]
pub struct DataNodeStatus {
    pub node_id: String, pub shard_count: usize, pub default_ls: Option<String>,
    pub memory: MemoryArbiterSnapshot, pub shared_cache: CacheMetricsSnapshot, pub shared_cache_l2_resident_bytes: u64, pub shards: Vec<LsStatusInfo>,
}

impl DataNodeState {
    pub async fn mount_ls(self: &Arc<Self>, cfg: LsMountConfig, advertise_url: &str) -> DbResult<Arc<LogStreamHost>> {
        let _mg = self.mount_lock.lock().await;
        if self.shards.contains_key(&cfg.ls_id) { return Err(sem_err(format!("LS '{}' is already mounted on DataNode '{}'", cfg.ls_id, self.node_id))); }
        let ((shutdown_tx, shutdown_rx), (lease_shutdown_tx, lease_shutdown_rx)) = (watch::channel(false), watch::channel(false));
        let (mut bg, mut follower_stop_tx) = (Vec::new(), None);
        type OpenedLs = (Arc<dyn StorageEngine>, Option<Arc<PrimaryStorage>>, Option<Arc<ReplicaStorage>>);
        let (engine, primary, replica): OpenedLs = match cfg.role {
            NodeRole::Primary => {
                let p = PrimaryStorage::open_with_shared_cache(cfg.storage.clone(), 0, None, Some(self.shared_cache.clone())).await?;
                p.set_sst_ref_tracker(cfg.ls_id.clone(), self.sst_refs.clone()); let _ = p.clear_orphan_pins(ORPHAN_PINS).await;
                (p.clone(), Some(p), None)
            }
            NodeRole::Replica | NodeRole::Router => {
                let rep = ReplicaStorage::open_with_shared_cache(cfg.storage.clone(), Some(self.shared_cache.clone())).await?;
                let (f_tx, f_rx) = watch::channel(false); follower_stop_tx = Some(f_tx.clone()); let mut s_rx = shutdown_rx.clone();
                bg.push(self.bg_runtime.spawn(async move { wait_shutdown(&mut s_rx).await; let _ = f_tx.send(true); }));
                if let Some(ref ha) = cfg.opts.ha && ha.enabled {
                    let cli = build_http_client(cfg.opts.client_tls.as_ref(), 4, 3)?;
                    let adv = ha.advertise_url.clone().unwrap_or_else(|| format!("{advertise_url}/ls/{}", cfg.ls_id));
                    bg.push(spawn_ha_hybrid_follower_with_tls(cfg.primary_url.clone(), adv, cfg.storage.clone(), rep.clone(), cli, cfg.opts.client_tls.clone(), self.auth_cfg.admin_token.clone(), f_rx));
                } else if let Some(purl) = cfg.primary_url.clone() {
                    let cli = build_http_client(cfg.opts.client_tls.as_ref(), 4, 3)?;
                    bg.push(spawn_hybrid_follower_with_tls(purl, rep.clone(), cli, cfg.opts.client_tls.clone(), self.auth_cfg.admin_token.clone(), f_rx));
                }
                (rep.clone(), None, Some(rep))
            }
        }; let rt = build_node_runtime(cfg.ls_id.clone(), cfg.role, engine, primary, replica, &cfg.storage, cfg.txn.clone()).await?;
        let obs = build_http_client(cfg.opts.client_tls.as_ref(), 4, 5)?;
        let oidc = cfg.opts.oidc.filter(|c| c.enabled).map(|c| OidcVerifier::new(c, obs.clone())); let state = make_app_state(
            cfg.ls_id.clone(), rt, cfg.storage.clone(), cfg.opts.client_tls.clone(), self.auth_cfg.clone(), oidc, cfg.txn.clone(), cfg.role,
            cfg.opts.diagnostics.clone(), None, OtelTracer::disabled(format!("simpledb-datanode-{}", cfg.ls_id)), 0, shutdown_rx.clone(), lease_shutdown_rx,
        ); if let Some(ha) = cfg.opts.ha && ha.enabled && cfg.role != NodeRole::Primary && ha.auto_promote {
            let adv = ha.advertise_url.clone().unwrap_or_else(|| format!("{advertise_url}/ls/{}", cfg.ls_id));
            let ftx = follower_stop_tx.unwrap_or_else(|| watch::channel(false).0);
            bg.push(spawn_standby_failover_loop(state.clone(), ha, adv, ftx, shutdown_rx));
        }
        let host = Arc::new(LogStreamHost {
            ls_id: cfg.ls_id.clone(), http_router: build_router(state.clone()), grpc_router: build_cell_grpc_router(Arc::new(state.clone())),
            state, sst_refs: self.sst_refs.clone(), shutdown_tx, lease_shutdown_tx, bg_handles: AsyncMutex::new(bg),
        }); self.shards.insert(cfg.ls_id.clone(), host.clone()); let mut def = self.default_ls.write(); if def.is_none() { *def = Some(cfg.ls_id); }
        Ok(host)
    }
    pub async fn unmount_ls(&self, ls_id: &str) -> bool {
        let Some((_, host)) = self.shards.remove(ls_id) else { return false; }; host.shutdown().await;
        let mut def = self.default_ls.write(); if def.as_deref() == Some(ls_id) { *def = self.shards.iter().next().map(|e| e.key().clone()); }
        true
    }
    pub fn resolve_ls(&self, explicit: Option<&str>) -> Option<Arc<LogStreamHost>> {
        if let Some(id) = explicit { return self.shards.get(id).map(|e| e.value().clone()); }
        let def = self.default_ls.read().clone()?; self.shards.get(&def).map(|e| e.value().clone())
    }
    pub fn status(&self) -> DataNodeStatus {
        let mut shards: Vec<LsStatusInfo> = self.shards.iter().map(|e| {
            let h = e.value();
            LsStatusInfo { ls_id: h.ls_id.clone(), role: h.role().to_string(), visible_lsn: h.visible_lsn(), writer_epoch: h.writer_epoch(), ha_term: h.state.ha_term.load(Ordering::Acquire) }
        }).collect(); shards.sort_by(|a, b| a.ls_id.cmp(&b.ls_id)); DataNodeStatus {
            node_id: self.node_id.clone(), shard_count: shards.len(), default_ls: self.default_ls.read().clone(),
            memory: self.mem_arbiter.snapshot(), shared_cache: self.shared_cache.metrics(),
            shared_cache_l2_resident_bytes: self.shared_cache.l2_resident_bytes(), shards,
        }
    }
}
#[derive(Debug, Clone)]
pub struct DataNodeOptions {
    pub node_id: String, pub memory_limit_bytes: Option<u64>, pub cache_dir: Option<String>, pub l2_cache_bytes: u64,
    pub auth_cfg: AuthConfig, pub base_txn_cfg: TxnConfig,
    pub tls: Option<simpledb_common::config::TlsConfig>, pub bg_runtime: Option<tokio::runtime::Handle>,
}
impl Default for DataNodeOptions {
    fn default() -> Self {
        Self { node_id: simpledb_common::short_id("dn-", 8), memory_limit_bytes: None, cache_dir: None, l2_cache_bytes: 0, auth_cfg: AuthConfig::default(), base_txn_cfg: TxnConfig::default(), tls: None, bg_runtime: None }
    }
}

pub struct RunningDataNode { pub addr: SocketAddr, pub tls_enabled: bool, pub state: Arc<DataNodeState>, shutdown_tx: watch::Sender<bool>, join_handle: JoinHandle<()> }
impl RunningDataNode {
    pub fn url(&self) -> String { format!("{}://{}", if self.tls_enabled { "https" } else { "http" }, self.addr) }
    pub fn ls_url(&self, ls_id: &str) -> String { format!("{}/ls/{ls_id}", self.url()) }
    pub async fn mount_ls(&self, cfg: LsMountConfig) -> DbResult<Arc<LogStreamHost>> { self.state.mount_ls(cfg, &self.url()).await }
    pub async fn unmount_ls(&self, ls_id: &str) -> bool { self.state.unmount_ls(ls_id).await }
    pub async fn shutdown(self) {
        let _ = self.shutdown_tx.send(true); let ids: Vec<String> = self.state.shards.iter().map(|e| e.key().clone()).collect();
        for id in ids { let _ = self.state.unmount_ls(&id).await; }
        let _ = tokio::time::timeout(Duration::from_secs(3), self.join_handle).await;
    }
}
#[derive(Debug, Deserialize)]
struct MountLsBody { ls_id: String, #[serde(default = "default_primary_str")] role: String, storage_uri: String, #[serde(default)] primary_url: Option<String> }
fn default_primary_str() -> String { "primary".into() }
fn json_err(code: StatusCode, msg: impl Into<String>) -> Response { (code, axum::Json(json!({ "error": msg.into() }))).into_response() }

fn check_datanode_admin(state: &DataNodeState, headers: &HeaderMap) -> Result<(), Response> {
    if state.auth_cfg.admin_token.is_none() && !state.auth_cfg.auth_enabled { return Ok(()); }
    if match_secret(state.auth_cfg.admin_token.as_deref(), crate::protocol::extract_bearer_token(headers)) { return Ok(()); }
    Err((StatusCode::UNAUTHORIZED, axum::Json(json!({ "error": "UNAUTHORIZED", "message": "invalid datanode admin token" }))).into_response())
}

async fn handle_dn_status(State(dn): State<Arc<DataNodeState>>) -> impl IntoResponse { axum::Json(dn.status()) }

async fn handle_dn_mount(State(dn): State<Arc<DataNodeState>>, headers: HeaderMap, axum::Json(body): axum::Json<MountLsBody>) -> Response {
    if let Err(r) = check_datanode_admin(&dn, &headers) { return r; }
    let obj = match ObjectStoreConfig::from_uri(&body.storage_uri) { Ok(o) => o, Err(e) => return json_err(StatusCode::BAD_REQUEST, e) };
    let role = if body.role.eq_ignore_ascii_case("replica") { NodeRole::Replica } else { NodeRole::Primary };
    let cfg = LsMountConfig { ls_id: body.ls_id, role, storage: StorageConfig { object_store: obj, ..StorageConfig::default() }, primary_url: body.primary_url, txn: dn.base_txn_cfg.clone(), opts: ServerOptions::default() };
    match dn.mount_ls(cfg, "").await {
        Ok(h) => (StatusCode::CREATED, axum::Json(json!({ "ls_id": h.ls_id, "role": h.role().to_string(), "visible_lsn": h.visible_lsn() }))).into_response(),
        Err(e) => json_err(StatusCode::BAD_REQUEST, e.to_string()),
    }
}

async fn handle_dn_unmount(State(dn): State<Arc<DataNodeState>>, headers: HeaderMap, Path(ls_id): Path<String>) -> Response {
    if let Err(r) = check_datanode_admin(&dn, &headers) { return r; }
    axum::Json(json!({ "ls_id": ls_id, "unmounted": dn.unmount_ls(&ls_id).await })).into_response()
}

async fn handle_dn_promote(State(dn): State<Arc<DataNodeState>>, headers: HeaderMap, Path(ls_id): Path<String>) -> Response {
    if let Err(r) = check_datanode_admin(&dn, &headers) { return r; }
    let Some(host) = dn.resolve_ls(Some(&ls_id)) else { return json_err(StatusCode::NOT_FOUND, "LS not found"); };
    let next_term = host.state.ha_term.load(Ordering::Acquire).saturating_add(1); match host.promote_in_place(next_term, None).await {
        Ok(elapsed) => axum::Json(json!({ "ls_id": ls_id, "role": host.role().to_string(), "term": next_term, "rto_ms": elapsed.as_millis() as u64, "visible_lsn": host.visible_lsn() })).into_response(),
        Err(e) => json_err(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

async fn handle_dn_demote(State(dn): State<Arc<DataNodeState>>, headers: HeaderMap, Path(ls_id): Path<String>) -> Response {
    if let Err(r) = check_datanode_admin(&dn, &headers) { return r; }
    let Some(host) = dn.resolve_ls(Some(&ls_id)) else { return json_err(StatusCode::NOT_FOUND, "LS not found"); };
    match host.demote_to_replica(None).await {
        Ok(()) => axum::Json(json!({ "ls_id": ls_id, "role": host.role().to_string(), "visible_lsn": host.visible_lsn() })).into_response(),
        Err(e) => json_err(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

fn strip_ls_prefix(uri: &Uri) -> Option<(String, Uri)> {
    let rest = uri.path_and_query()?.as_str().strip_prefix("/ls/")?;
    let (ls_id, tail) = rest.find('/').map_or((rest, "/"), |i| (&rest[..i], &rest[i..]));
    (!ls_id.is_empty()).then(|| tail.parse().ok().map(|u| (ls_id.to_owned(), u)))?
}

async fn dispatch_ls_http(State(dn): State<Arc<DataNodeState>>, mut req: Request<Body>) -> Response {
    let explicit = if let Some((ls_id, stripped)) = strip_ls_prefix(req.uri()) { *req.uri_mut() = stripped; Some(ls_id) }
        else { req.headers().get(HDR_LS_ID).and_then(|v| v.to_str().ok()).map(ToOwned::to_owned) };
    let Some(host) = dn.resolve_ls(explicit.as_deref()) else {
        return (StatusCode::NOT_FOUND, axum::Json(json!({ "error": "LS_NOT_FOUND", "ls_id": explicit }))).into_response();
    }; match host.http_router.clone().oneshot(req).await { Ok(resp) => resp, Err(never) => match never {} }
}

async fn dispatch_ls_grpc(State(dn): State<Arc<DataNodeState>>, req: Request<Body>) -> Response {
    let explicit = req.headers().get(HDR_LS_ID).and_then(|v| v.to_str().ok()).map(ToOwned::to_owned);
    let Some(host) = dn.resolve_ls(explicit.as_deref()) else {
        return Response::builder().status(StatusCode::OK).header("content-type", "application/grpc").header("grpc-status", "5").header("grpc-message", "LS not mounted on DataNode").body(Body::empty()).unwrap();
    }; match host.grpc_router.clone().oneshot(req).await { Ok(resp) => resp, Err(never) => match never {} }
}

pub async fn start_datanode(listen: SocketAddr, initial_shards: Vec<LsMountConfig>, opts: DataNodeOptions) -> DbResult<RunningDataNode> {
    let listener = TcpListener::bind(listen).await.map_err(|e| int_err(format!("datanode bind {listen}: {e}")))?;
    let addr = listener.local_addr().map_err(|e| int_err(format!("datanode local_addr: {e}")))?;
    let tls_acc = opts.tls.as_ref().map(build_tls_acceptor).transpose()?; let tls_enabled = tls_acc.is_some();
    let base_url = format!("{}://{addr}", if tls_enabled { "https" } else { "http" });
    let mem_arbiter = GlobalMemoryArbiter::new(opts.memory_limit_bytes);
    let shared_cache = TieredCache::open_async_with_l2_cap(mem_arbiter.block_cache_budget_bytes(), opts.cache_dir, opts.l2_cache_bytes).await;
    let fg_runtime = tokio::runtime::Handle::current(); let bg_runtime = opts.bg_runtime.unwrap_or_else(|| fg_runtime.clone());
    let state = Arc::new(DataNodeState {
        node_id: opts.node_id, shards: DashMap::new(), default_ls: RwLock::new(None), shared_cache, sst_refs: InMemorySstRefTracker::new(),
        mem_arbiter, fg_runtime, bg_runtime, auth_cfg: opts.auth_cfg, base_txn_cfg: opts.base_txn_cfg, mount_lock: AsyncMutex::new(()),
    }); for shard in initial_shards { state.mount_ls(shard, &base_url).await?; }
    let http_router = Router::new().route("/v1/datanode/status", get(handle_dn_status))
        .route("/v1/datanode/shards", post(handle_dn_mount)).route("/v1/datanode/shards/{ls_id}", delete(handle_dn_unmount))
        .route("/v1/datanode/shards/{ls_id}/promote", post(handle_dn_promote)).route("/v1/datanode/shards/{ls_id}/demote", post(handle_dn_demote))
        .fallback(dispatch_ls_http).with_state(state.clone());
    let grpc_router = Router::new().fallback(dispatch_ls_grpc).with_state(state.clone()); let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let join_handle = tokio::spawn(serve_axum_and_grpc_with_optional_tls(listener, http_router, Some(grpc_router), tls_acc, shutdown_rx));
    Ok(RunningDataNode { addr, tls_enabled, state, shutdown_tx, join_handle })
}

#[cfg(test)]
mod tests {
    use super::*;
    struct TempDirGuard(std::path::PathBuf);
    impl Drop for TempDirGuard { fn drop(&mut self) { let _ = std::fs::remove_dir_all(&self.0); } }
    #[tokio::test]
    async fn phase2_datanode_hosts_8_multi_ls_shards_shared_cache_and_sub_500ms_warm_failover() {
        let base_path = std::env::temp_dir().join(format!("simpledb-dn-test-{}", ulid::Ulid::new())); std::fs::create_dir_all(&base_path).unwrap();
        let _guard = TempDirGuard(base_path.clone()); let dn = start_datanode("127.0.0.1:0".parse().unwrap(), vec![], DataNodeOptions {
            node_id: "dn-test-1".into(), memory_limit_bytes: Some(512 << 20),
            cache_dir: Some(base_path.join("nvme_slab_l2").to_string_lossy().into()), l2_cache_bytes: 8 << 20, ..Default::default()
        }).await.unwrap(); for idx in 0..4usize {
            let d = base_path.join(format!("ls_{idx}")); std::fs::create_dir_all(&d).unwrap();
            let scfg = StorageConfig { object_store: ObjectStoreConfig::LocalFs { root: d.to_string_lossy().into() }, group_commit_interval_ms: 2, replica_poll_interval_ms: 25, ..Default::default() };
            dn.mount_ls(LsMountConfig { ls_id: format!("ls-{idx}-pri"), role: NodeRole::Primary, storage: scfg.clone(), primary_url: None, txn: TxnConfig::default(), opts: ServerOptions::default() }).await.unwrap();
            dn.mount_ls(LsMountConfig { ls_id: format!("ls-{idx}-rep"), role: NodeRole::Replica, storage: scfg, primary_url: Some(dn.ls_url(&format!("ls-{idx}-pri"))), txn: TxnConfig::default(), opts: ServerOptions::default() }).await.unwrap();
        }
        let http = reqwest::Client::new();
        let status: serde_json::Value = http.get(format!("{}/v1/datanode/status", dn.url())).send().await.unwrap().json().await.unwrap();
        assert_eq!(status["shard_count"], 8);
        let q = |ls: &str, sql: &str| { let (h, u, s) = (http.clone(), format!("{}/v1/query", dn.ls_url(ls)), sql.to_owned()); async move { h.post(u).json(&json!({ "sql": s })).send().await.unwrap() } };
        assert_eq!(q("ls-0-pri", "CREATE TABLE dn_t (id BIGINT PRIMARY KEY, v VARCHAR(32))").await.status(), 200);
        assert_eq!(q("ls-0-pri", "INSERT INTO dn_t VALUES (1,'one'),(2,'two'),(3,'three')").await.status(), 200); let mut synced = false;
        for _ in 0..40 {
            let rr = q("ls-0-rep", "SELECT COUNT(*) FROM dn_t").await;
            if rr.status() == 200 && rr.json::<serde_json::Value>().await.unwrap()["rows"] == json!([[3]]) { synced = true; break; }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(synced, "ls-0-rep must warm-sync from ls-0-pri");
        assert_eq!(http.post(format!("{}/v1/datanode/shards/ls-0-pri/demote", dn.url())).send().await.unwrap().status(), 200);
        let pm = http.post(format!("{}/v1/datanode/shards/ls-0-rep/promote", dn.url())).send().await.unwrap(); assert_eq!(pm.status(), 200);
        let pv: serde_json::Value = pm.json().await.unwrap(); assert_eq!(pv["role"], "primary");
        assert!(pv["rto_ms"].as_u64().unwrap() < 500, "warm RTO must be < 500ms, got {}ms", pv["rto_ms"]);
        assert_eq!(q("ls-0-rep", "INSERT INTO dn_t VALUES (4,'four')").await.status(), 200);
        assert_eq!(q("ls-0-rep", "SELECT COUNT(*) FROM dn_t").await.json::<serde_json::Value>().await.unwrap()["rows"], json!([[4]]));
        assert_eq!(q("ls-1-pri", "SELECT 42").await.status(), 200); dn.shutdown().await;
    }
}
