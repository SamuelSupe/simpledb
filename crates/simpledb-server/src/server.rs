use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::extract::{FromRequestParts, Path, Query, State};
use axum::http::request::Parts;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, patch, post};
use axum::{Json, Router};
use bytes::Bytes;
use dashmap::DashMap;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use simpledb_catalog::{CatalogManager, TenantRegistry};
use simpledb_common::config::{
    AuditSinkConfig, AuthConfig, ClientTlsConfig, CoordinatorConfig, DiagnosticsConfig, HaConfig,
    OtelConfig, StorageConfig, TlsConfig, TxnConfig,
};
pub use simpledb_common::const_time_eq;
use simpledb_common::{
    DEFAULT_TENANT_SLUG, DbError, DbResult, IsolationLevel, Lsn, NodeRole, TenantContext, TenantId,
    TenantStatus, TxId, TxToken,
};
use simpledb_sql::{QueryRequestOpts, SqlEngine, StatementKind, classify_sql};
use simpledb_storage::{
    ClaimedLease, LeaseBackend, PrimaryStorage, ReplicaStorage, StorageEngine, build_lease_backend,
};
use simpledb_txn::TxnManager;
use tokio::net::TcpListener;
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard, OwnedRwLockReadGuard, watch};
use tokio::task::JoinHandle;
use tower_http::compression::CompressionLayer;
use tower_http::compression::predicate::SizeAbove;
use tower_http::cors::CorsLayer;
use tower_http::decompression::RequestDecompressionLayer;
use uuid::Uuid;

use crate::audit_sink::spawn_audit_sink;
use crate::auth_quota::{ConcurrencyGuard, QuotaEnforcer};
use crate::diagnostics::DiagnosticsStore;
use crate::ha::{spawn_primary_lease_loop_with_backend, spawn_standby_failover_loop};
use crate::metrics::ServerMetrics;
use crate::migration::{
    ImportTenantBatchReq, MigrationRegistry, PitrCloneRequest, StartMigrationRequest,
    apply_imported_batch, clone_tenant_at_lsn, execute_live_migration,
};
use crate::openapi::{handle_docs_html, handle_openapi_json};
use crate::otel::{OtelTracer, TraceContext};
use crate::protocol::{
    ApiError, BatchTxRequest, BatchTxResponse, BeginTxRequest, BeginTxResponse, CommitTxRequest,
    CommitTxResponse, CreateTenantRequest, CreateTenantResponse, HDR_AS_OF_LSN,
    HDR_IDEMPOTENCY_KEY, HDR_MIN_LSN, HDR_TX_ID, HealthResponse, IssueKeyRequest, IssueKeyResponse,
    QueryBatchRequest, QueryBatchResponse, QueryRequest, QueryResponse, RollbackTxRequest,
    RollbackTxResponse, SchemaResponse, TableSchemaSummary, TenantSummary, TriggerSchemaSummary,
    UpdateTenantRequest, ViewSchemaSummary, attach_db_headers, attach_durable_lsn_header,
    extract_bearer_token, extract_database, extract_durability, extract_tenant_slug,
    extract_u64_header, header_str,
};
use crate::sse::{replication_sse_stream, spawn_hybrid_follower};
use crate::tls::{build_http_client, build_tls_acceptor, serve_axum_with_optional_tls};
use crate::ui::{handle_ui_index, handle_ui_wildcard};

type IdemLockMap = DashMap<(TenantId, String), Arc<AsyncMutex<()>>>;

#[derive(Debug, Clone, Default)]
pub struct ServerOptions {
    pub tls: Option<TlsConfig>, pub client_tls: Option<ClientTlsConfig>, pub diagnostics: DiagnosticsConfig,
    pub ha: Option<HaConfig>, pub audit_sink: Option<AuditSinkConfig>, pub otel: Option<OtelConfig>,
}

pub struct NodeRuntime { pub role: NodeRole, pub sql: Arc<SqlEngine>, pub primary_storage: Option<Arc<PrimaryStorage>> }

#[derive(Clone)]
pub struct AppState {
    pub cell_id: String, pub runtime: Arc<RwLock<Arc<NodeRuntime>>>, pub storage_cfg: StorageConfig,
    pub client_tls: Option<ClientTlsConfig>, pub auth_cfg: AuthConfig, pub txn_cfg: TxnConfig,
    pub quotas: Arc<QuotaEnforcer>, pub metrics: Arc<ServerMetrics>, pub diagnostics: Arc<DiagnosticsStore>,
    pub otel: OtelTracer, pub ha_term: Arc<AtomicU64>, pub ha_demoted: Arc<AtomicBool>,
    pub migrations: Arc<MigrationRegistry>, pub active_migrations: Arc<dashmap::DashSet<String>>,
    pub idem_locks: Arc<IdemLockMap>, pub shutdown_rx: watch::Receiver<bool>,
    pub lease_shutdown_rx: watch::Receiver<bool>, pub ha_lease_handle: Arc<AsyncMutex<Option<JoinHandle<()>>>>,
}
impl AppState {
    pub fn current_runtime(&self) -> Arc<NodeRuntime> { self.runtime.read().clone() }
    pub fn role(&self) -> NodeRole { self.runtime.read().role }
    pub fn sql(&self) -> Arc<SqlEngine> { self.runtime.read().sql.clone() }
    pub fn primary_storage(&self) -> Option<Arc<PrimaryStorage>> { self.runtime.read().primary_storage.clone() }
    pub fn swap_runtime(&self, next: Arc<NodeRuntime>) { *self.runtime.write() = next; }
    fn is_primary_fenced(&self, rt: &NodeRuntime) -> bool { self.ha_demoted.load(Ordering::Acquire) || rt.primary_storage.as_ref().is_some_and(|p| p.is_fenced()) }
}

pub struct RunningNode {
    pub addr: SocketAddr, pub tls_enabled: bool, pub state: AppState,
    shutdown_tx: watch::Sender<bool>, lease_shutdown_tx: watch::Sender<bool>,
    join_handle: JoinHandle<()>, bg_handles: Vec<JoinHandle<()>>,
}
impl RunningNode {
    pub fn url(&self) -> String { format!("{}://{}", if self.tls_enabled { "https" } else { "http" }, self.addr) }
    pub async fn shutdown(self) {
        // Phase 1: Stop accepting HTTP traffic first while still holding the HA lease.
        self.state.ha_demoted.store(true, Ordering::Release);
        let _ = self.shutdown_tx.send(true);
        let mut h = self.join_handle;
        if tokio::time::timeout(Duration::from_millis(300), &mut h).await.is_err() { h.abort(); }
        // Phase 2: Drain pending Async WAL commits and flush MemTable under the active epoch BEFORE revoking HA lease!
        if let Some(p) = self.state.primary_storage() { let _ = p.graceful_shutdown().await; }
        // Phase 3: Now revoke HA lease cleanly and await lease + audit/OTel drain tasks.
        let _ = self.lease_shutdown_tx.send(true);
        if let Some(mut lh) = self.state.ha_lease_handle.lock().await.take()
            && tokio::time::timeout(Duration::from_secs(2), &mut lh).await.is_err() { lh.abort(); }
        for mut bg in self.bg_handles { if tokio::time::timeout(Duration::from_secs(2), &mut bg).await.is_err() { bg.abort(); } }
    }
}

pub(crate) async fn build_node_runtime(cell_id: String, role: NodeRole, engine: Arc<dyn StorageEngine>, primary_storage: Option<Arc<PrimaryStorage>>, storage_cfg: &StorageConfig, txn_cfg: TxnConfig) -> DbResult<Arc<NodeRuntime>> {
    let tenants = TenantRegistry::new(engine.clone());
    if role == NodeRole::Primary { tenants.bootstrap().await?; }
    let sql = SqlEngine::new(engine.clone(), TxnManager::new(cell_id, txn_cfg, engine.clone()), CatalogManager::new(engine), tenants, storage_cfg.blob_inline_threshold_bytes, storage_cfg.replica_lsn_wait_timeout_ms);
    if role == NodeRole::Primary {
        let _ = sql.recover_orphan_write_only_indexes().await;
    }
    Ok(Arc::new(NodeRuntime { role, sql, primary_storage }))
}

struct AdminRt(Arc<NodeRuntime>);
impl FromRequestParts<AppState> for AdminRt {
    type Rejection = ApiError;
    async fn from_request_parts(parts: &mut Parts, state: &AppState) -> Result<Self, Self::Rejection> {
        let rt = state.current_runtime();
        if rt.role != NodeRole::Primary { return Err(ApiError(DbError::ReadOnly)); }
        if state.is_primary_fenced(&rt) { return Err(ApiError(DbError::ServerBusy("primary node fenced/demoted — retry against new leader".into()))); }
        match &state.auth_cfg.admin_token {
            Some(exp) if !extract_bearer_token(&parts.headers).is_some_and(|g| const_time_eq(g.as_bytes(), exp.as_bytes())) => {
                state.diagnostics.record_audit("auth.admin", "unknown", None, "admin", "denied", "invalid or missing admin token");
                return Err(ApiError(DbError::Unauthorized("invalid or missing admin token".into())));
            }
            None if state.auth_cfg.auth_enabled => {
                state.diagnostics.record_audit("auth.admin", "unknown", None, "admin", "denied", "admin_token not configured while auth_enabled=true");
                return Err(ApiError(DbError::Unauthorized("admin endpoints disabled: admin_token not configured".into())));
            }
            _ => {}
        }
        Ok(Self(rt))
    }
}

struct IdemLockGuard { map: Arc<IdemLockMap>, key: (TenantId, String), _guard: OwnedMutexGuard<()> }
impl Drop for IdemLockGuard { fn drop(&mut self) { self.map.remove_if(&self.key, |_, a| Arc::strong_count(a) <= 2); } }

#[derive(Serialize, Deserialize)] struct IdemEnvelope { h: String, b: serde_json::Value }
fn hash_req<T: Serialize>(v: &T) -> String { hex::encode(Sha256::digest(serde_json::to_vec(v).unwrap_or_default())) }
fn wrap_idem(h: &str, b: &serde_json::Value) -> Bytes { Bytes::from(serde_json::to_vec(&IdemEnvelope { h: h.into(), b: b.clone() }).unwrap_or_default()) }

/// Unified tenant request lifecycle: auth -> write-gate -> status refresh -> write check -> quota -> trace/metrics.
struct TenantReq {
    start: Instant, tc: TraceContext, rt: Arc<NodeRuntime>, tenant: TenantContext, is_write: bool,
    _wgate: Option<OwnedRwLockReadGuard<()>>, _quota: Option<ConcurrencyGuard>,
}
impl TenantReq {
    async fn begin(state: &AppState, headers: &HeaderMap, is_write: bool, quota_cost: Option<u32>) -> Result<Self, ApiError> {
        Self::begin_ex(state, headers, is_write, quota_cost, false, None).await
    }
    async fn begin_with_lsn(state: &AppState, headers: &HeaderMap, is_write: bool, quota_cost: Option<u32>, min_wait_lsn: Option<Lsn>) -> Result<Self, ApiError> {
        Self::begin_ex(state, headers, is_write, quota_cost, false, min_wait_lsn).await
    }
    async fn begin_ex(state: &AppState, headers: &HeaderMap, is_write: bool, quota_cost: Option<u32>, allow_migrating_commit: bool, min_wait_lsn: Option<Lsn>) -> Result<Self, ApiError> {
        let (start, tc, rt) = (Instant::now(), TraceContext::from_headers_or_new(headers), state.current_runtime());
        if rt.role == NodeRole::Primary && state.is_primary_fenced(&rt) {
            return Err(ApiError(DbError::ServerBusy("primary node demoted/fenced — retry against new leader".into())));
        }
        // Wait for causal/snapshot LSN on replicas BEFORE authenticating so revoked keys cannot read
        // post-revocation data and newly created tenants/keys don't spuriously fail with 401/404.
        if rt.role == NodeRole::Replica
            && let Some(req_lsn) = min_wait_lsn
        {
            rt.sql.storage().wait_for_lsn(req_lsn, Duration::from_millis(500)).await?;
        }
        let mut tenant = authenticate_tenant(state, &rt, headers).await?;
        let _wgate = if is_write {
            let g = rt.sql.txn_manager().acquire_tenant_write_gate(tenant.tenant_id).await;
            match rt.sql.tenants().get_tenant_arc(&tenant.tenant_slug).await? {
                Some(m) => {
                    if !matches!(m.status, TenantStatus::Active | TenantStatus::MigratingReadOnly) { return Err(ApiError(DbError::TenantSuspended(tenant.tenant_slug))); }
                    tenant.migrating_read_only = m.status == TenantStatus::MigratingReadOnly; tenant.quota = m.quota.clone();
                }
                None if !state.auth_cfg.auth_enabled && tenant.tenant_slug == DEFAULT_TENANT_SLUG => {}
                None => return Err(ApiError(DbError::TenantNotFound(tenant.tenant_slug))),
            }
            if rt.role == NodeRole::Primary && state.is_primary_fenced(&rt) {
                return Err(ApiError(DbError::ServerBusy("primary node demoted/fenced — retry against new leader".into())));
            }
            if tenant.migrating_read_only && !allow_migrating_commit {
                return Err(ApiError(DbError::ServerBusy(format!("tenant '{}' is migrating — retry shortly", tenant.tenant_slug))));
            }
            Some(g)
        } else { None };
        let _quota = match quota_cost {
            Some(n) => Some(state.quotas.acquire_n(&tenant, is_write, n).inspect_err(|_| state.metrics.record_rate_limited(&tenant.tenant_slug))?),
            None => None,
        };
        Ok(Self { start, tc, rt, tenant, is_write, _wgate, _quota })
    }

    async fn check_idem(&self, state: &AppState, headers: &HeaderMap, scope: &str, req_hash: &str) -> Result<Result<Option<(String, IdemLockGuard)>, Response>, ApiError> {
        let Some(raw) = header_str(headers, HDR_IDEMPOTENCY_KEY) else { return Ok(Ok(None)); };
        let ik = format!("{scope}:{raw}");
        let key = (self.tenant.tenant_id, ik.clone());
        let mu = state.idem_locks.entry(key.clone()).or_insert_with(|| Arc::new(AsyncMutex::new(()))).value().clone();
        let guard = IdemLockGuard { map: state.idem_locks.clone(), key, _guard: mu.lock_owned().await };
        if let Some((cached, lsn)) = self.rt.sql.txn_manager().lookup_idempotency_with_lsn(self.tenant.tenant_id, &ik).await? {
            let body = if let Ok(mut env) = serde_json::from_slice::<IdemEnvelope>(&cached) {
                if env.h != req_hash { return Err(ApiError(DbError::SemanticError("Idempotency-Key reused with different request payload".into()))); }
                if let Some(o) = env.b.as_object_mut() {
                    if o.contains_key("lsn") { o.insert("lsn".into(), serde_json::json!(lsn)); }
                    if o.contains_key("commit_lsn") { o.insert("commit_lsn".into(), serde_json::json!(lsn)); }
                    if let Some(a) = o.get_mut("results").and_then(|v| v.as_array_mut()) { for r in a { if let Some(ro) = r.as_object_mut() { ro.insert("lsn".into(), serde_json::json!(lsn)); } } }
                }
                Bytes::from(serde_json::to_vec(&env.b).unwrap_or_default())
            } else { cached };
            let mut resp = Response::builder().status(StatusCode::OK).header("content-type", "application/json").header("x-idempotency-replayed", "true").body(Body::from(body)).unwrap();
            self.attach(&mut resp, lsn);
            return Ok(Err(resp));
        }
        Ok(Ok(Some((ik, guard))))
    }

    fn exec_ms(&self) -> f64 { self.start.elapsed().as_secs_f64() * 1000.0 }
    fn attach(&self, resp: &mut Response, lsn: Lsn) {
        attach_db_headers(resp, lsn, self.rt.role, self.exec_ms());
        attach_durable_lsn_header(resp, self.rt.sql.storage().durable_lsn());
        self.tc.attach_response_headers(resp);
    }
    fn err_resp(&self, state: &AppState, span: &str, e: DbError) -> Response {
        state.otel.record_span_with(&self.tc, span, 2, false, || vec![("db.system".into(), "simpledb".into()), ("db.tenant".into(), self.tenant.tenant_slug.clone()), ("simpledb.node_role".into(), self.rt.role.to_string()), ("error.message".into(), e.to_string())]);
        let mut resp = ApiError(e).into_response();
        self.tc.attach_response_headers(&mut resp);
        resp
    }
    fn finish_ok(&self, state: &AppState, (span, ep): (&str, &str), (db, sql_label): (&str, &str), (rows, lsn): (u64, Lsn), mut resp: Response) -> Response {
        let elapsed = self.start.elapsed();
        let ms = elapsed.as_secs_f64() * 1000.0;
        state.metrics.record_query(&self.tenant.tenant_slug, self.is_write, rows, elapsed.as_micros() as u64);
        state.diagnostics.maybe_record_slow_query(&self.tenant.tenant_slug, db, ep, sql_label, ms, rows, self.is_write, lsn, self.rt.role);
        state.otel.record_span_with(&self.tc, span, 2, true, || vec![
            ("db.system".into(), "simpledb".into()), ("db.tenant".into(), self.tenant.tenant_slug.clone()),
            ("db.name".into(), db.into()), ("db.lsn".into(), lsn.to_string()), ("simpledb.node_role".into(), self.rt.role.to_string()),
        ]);
        attach_db_headers(&mut resp, lsn, self.rt.role, ms);
        attach_durable_lsn_header(&mut resp, self.rt.sql.storage().durable_lsn());
        self.tc.attach_response_headers(&mut resp);
        resp
    }
}

async fn authenticate_tenant(state: &AppState, rt: &NodeRuntime, headers: &HeaderMap) -> Result<TenantContext, ApiError> {
    let slug = extract_tenant_slug(headers);
    rt.sql.tenants().authenticate(slug, extract_bearer_token(headers), state.auth_cfg.auth_enabled).await.map_err(|e| {
        if matches!(e, DbError::Unauthorized(_) | DbError::Forbidden(_) | DbError::TenantSuspended(_)) {
            state.diagnostics.record_audit("auth.tenant", "client", Some(slug.into()), slug, "denied", e.to_string());
        }
        ApiError(e)
    })
}

#[allow(clippy::too_many_arguments)]
async fn start_node(
    listener: TcpListener, cell_id: String, role: NodeRole, engine: Arc<dyn StorageEngine>, primary_storage: Option<Arc<PrimaryStorage>>,
    storage_cfg: &StorageConfig, txn_cfg: TxnConfig, auth_cfg: AuthConfig, opts: ServerOptions,
    follower_stop_tx: Option<watch::Sender<bool>>, preclaimed_ha: Option<(ClaimedLease, Arc<dyn LeaseBackend>)>,
    shutdown_tx: watch::Sender<bool>, shutdown_rx: watch::Receiver<bool>,
) -> DbResult<RunningNode> {
    let tls_acceptor = opts.tls.as_ref().map(build_tls_acceptor).transpose()?;
    let tls_enabled = tls_acceptor.is_some();
    let rt = build_node_runtime(cell_id.clone(), role, engine, primary_storage, storage_cfg, txn_cfg.clone()).await?;
    let obs_cli = build_http_client(None, 4, 5)?;
    let mut bg_handles = Vec::new();
    let audit = opts.audit_sink.and_then(|c| spawn_audit_sink(cell_id.clone(), c, obs_cli.clone(), shutdown_rx.clone())).map(|(h, j)| { bg_handles.push(j); h });
    let otel = match opts.otel {
        Some(c) => { let (t, j) = OtelTracer::spawn_with_handle(c, obs_cli, shutdown_rx.clone()); if let Some(jh) = j { bg_handles.push(jh); } t }
        None => OtelTracer::disabled(format!("simpledb-{role}")),
    };
    let (lease_shutdown_tx, lease_shutdown_rx) = watch::channel(false);
    let state = AppState {
        cell_id, runtime: Arc::new(RwLock::new(rt)), storage_cfg: storage_cfg.clone(), client_tls: opts.client_tls,
        auth_cfg, txn_cfg, quotas: QuotaEnforcer::new(), metrics: ServerMetrics::new(role),
        diagnostics: DiagnosticsStore::new_with_sink(opts.diagnostics, audit), otel,
        ha_term: Arc::new(AtomicU64::new(preclaimed_ha.as_ref().map_or(0, |(l, _)| l.record.term))),
        ha_demoted: Arc::new(AtomicBool::new(false)), migrations: Arc::new(DashMap::new()),
        active_migrations: Arc::new(dashmap::DashSet::new()), idem_locks: Arc::new(DashMap::new()),
        shutdown_rx: shutdown_rx.clone(), lease_shutdown_rx: lease_shutdown_rx.clone(),
        ha_lease_handle: Arc::new(AsyncMutex::new(None)),
    };
    let addr = listener.local_addr().map_err(|e| DbError::Internal(format!("local_addr: {e}")))?;
    let bound_url = format!("{}://{addr}", if tls_enabled { "https" } else { "http" });
    if let Some(ha) = opts.ha && ha.enabled {
        let adv = ha.advertise_url.clone().unwrap_or(bound_url);
        if role == NodeRole::Primary {
            let (claimed, coord) = preclaimed_ha.map_or((None, None), |(l, c)| (Some(l), Some(c)));
            let jh = spawn_primary_lease_loop_with_backend(state.clone(), ha, adv, claimed, coord, lease_shutdown_rx);
            *state.ha_lease_handle.lock().await = Some(jh);
        } else if ha.auto_promote {
            spawn_standby_failover_loop(state.clone(), ha, adv, follower_stop_tx.unwrap_or_else(|| watch::channel(false).0), shutdown_rx.clone());
        }
    }
    let join_handle = tokio::spawn(serve_axum_with_optional_tls(listener, build_router(state.clone()), tls_acceptor, shutdown_rx));
    Ok(RunningNode { addr, tls_enabled, state, shutdown_tx, lease_shutdown_tx, join_handle, bg_handles })
}

pub async fn start_primary_node(listen: SocketAddr, cell_id: impl Into<String>, storage_cfg: StorageConfig, txn_cfg: TxnConfig, auth_cfg: AuthConfig) -> DbResult<RunningNode> {
    start_primary_node_with_options(listen, cell_id, storage_cfg, txn_cfg, auth_cfg, ServerOptions::default()).await
}
pub async fn start_primary_node_with_options(listen: SocketAddr, cell_id: impl Into<String>, storage_cfg: StorageConfig, txn_cfg: TxnConfig, auth_cfg: AuthConfig, opts: ServerOptions) -> DbResult<RunningNode> {
    let listener = TcpListener::bind(listen).await.map_err(|e| DbError::Internal(format!("bind {listen}: {e}")))?;
    let addr = listener.local_addr().map_err(|e| DbError::Internal(format!("local_addr: {e}")))?;
    let bound_url = format!("{}://{addr}", if opts.tls.is_some() { "https" } else { "http" });
    // P0-1 / INV-COORD-01: Acquire HA lease term BEFORE opening PrimaryStorage so restarts never fence an active leader.
    let (primary, preclaimed_ha) = if let Some(ref ha) = opts.ha && ha.enabled {
        let adv = ha.advertise_url.clone().unwrap_or(bound_url);
        let coord = build_lease_backend(&storage_cfg.coordinator, Some(&storage_cfg.object_store)).await?;
        if matches!(storage_cfg.coordinator, CoordinatorConfig::ObjectStore)
            && let Some(cur) = coord.read_lease().await?
            && cur.advertise_url.trim_end_matches('/') != adv.trim_end_matches('/')
            && let Ok(cli) = build_http_client(opts.client_tls.as_ref(), 2, 1)
            && tokio::time::timeout(Duration::from_millis(400), async {
                let r = cli.get(format!("{}/v1/health", cur.advertise_url.trim_end_matches('/'))).timeout(Duration::from_millis(400)).send().await.ok()?;
                if !r.status().is_success() { return None; }
                let b: serde_json::Value = r.json().await.ok()?;
                (b["role"].as_str() == Some("primary")).then_some(())
            }).await.ok().flatten().is_some()
        {
            return Err(DbError::ServerBusy(format!("HA primary term {} is already active at {}", cur.term, cur.advertise_url)));
        }
        let mut claimed = None;
        for _ in 0..8 {
            if let Some(l) = coord.try_claim_term_only(ha.node_id.clone(), adv.clone(), 0, ha.lease_ttl_ms).await? { claimed = Some(l); break; }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let mut lease = claimed.ok_or_else(|| DbError::ServerBusy("HA primary failed to acquire initial lease term — another leader is active".into()))?;
        let primary = match PrimaryStorage::open_with_lease_context(storage_cfg.clone(), lease.record.term, lease.backend_lease_id).await {
            Ok(p) => p, Err(e) => { let _ = coord.revoke_lease(&lease).await; return Err(e); }
        };
        lease.record.writer_epoch = primary.writer_epoch();
        if !matches!(coord.publish_lease(&lease).await, Ok(true)) {
            let _ = coord.revoke_lease(&lease).await; primary.mark_fenced(); let _ = primary.graceful_shutdown().await;
            return Err(DbError::ServerBusy(format!("HA primary term {} preempted before publish", lease.record.term)));
        }
        (primary, Some((lease, coord)))
    } else { (PrimaryStorage::open(storage_cfg.clone()).await?, None) };
    let (tx, rx) = watch::channel(false);
    start_node(listener, cell_id.into(), NodeRole::Primary, primary.clone(), Some(primary), &storage_cfg, txn_cfg, auth_cfg, opts, None, preclaimed_ha, tx, rx).await
}
pub async fn start_replica_node(listen: SocketAddr, cell_id: impl Into<String>, storage_cfg: StorageConfig, txn_cfg: TxnConfig, auth_cfg: AuthConfig, primary_url: Option<String>) -> DbResult<RunningNode> {
    start_replica_node_with_options(listen, cell_id, storage_cfg, txn_cfg, auth_cfg, primary_url, ServerOptions::default()).await
}
pub async fn start_replica_node_with_options(listen: SocketAddr, cell_id: impl Into<String>, storage_cfg: StorageConfig, txn_cfg: TxnConfig, auth_cfg: AuthConfig, primary_url: Option<String>, opts: ServerOptions) -> DbResult<RunningNode> {
    let listener = TcpListener::bind(listen).await.map_err(|e| DbError::Internal(format!("bind {listen}: {e}")))?;
    let ((tx, rx), (f_tx, f_rx)) = (watch::channel(false), watch::channel(false));
    { let (mut s_rx, stop_c) = (rx.clone(), f_tx.clone()); tokio::spawn(async move { while !*s_rx.borrow() { if s_rx.changed().await.is_err() { break; } } let _ = stop_c.send(true); }); }
    let replica = ReplicaStorage::open(storage_cfg.clone()).await?;
    if let Some(purl) = primary_url { spawn_hybrid_follower(purl, replica.clone(), build_http_client(opts.client_tls.as_ref(), 4, 3)?, auth_cfg.admin_token.clone(), f_rx); }
    start_node(listener, cell_id.into(), NodeRole::Replica, replica, None, &storage_cfg, txn_cfg, auth_cfg, opts, Some(f_tx), None, tx, rx).await
}

pub fn build_router(state: AppState) -> Router {
    Router::new()
        .route("/v1/query", post(handle_query)).route("/v1/query/batch", post(handle_query_batch)).route("/v1/query/stream", post(handle_query_stream))
        .route("/v1/schema", get(handle_schema))
        .route("/v1/tx/begin", post(handle_tx_begin)).route("/v1/tx/commit", post(handle_tx_commit)).route("/v1/tx/rollback", post(handle_tx_rollback)).route("/v1/tx/batch", post(handle_tx_batch))
        .route("/v1/health", get(handle_health)).route("/v1/ready", get(handle_health)).route("/v1/metrics", get(handle_metrics))
        .route("/v1/openapi.json", get(handle_openapi_json)).route("/v1/docs", get(handle_docs_html))
        .route("/ui", get(handle_ui_index)).route("/ui/", get(handle_ui_index)).route("/ui/{*path}", get(handle_ui_wildcard))
        .route("/v1/admin/tenants", get(handle_list_tenants).post(handle_create_tenant))
        .route("/v1/admin/tenants/{slug}", get(handle_get_tenant).patch(handle_update_tenant).delete(handle_delete_tenant))
        .route("/v1/admin/tenants/{slug}/keys", post(handle_issue_key)).route("/v1/admin/tenants/{slug}/keys/{key_id}", delete(handle_revoke_key))
        .route("/v1/admin/compact", post(handle_admin_compact))
        .route("/v1/admin/diagnostics/slow-queries", get(handle_diag_slow_queries)).route("/v1/admin/diagnostics/config", patch(handle_diag_update_config))
        .route("/v1/admin/diagnostics/locks", get(handle_diag_locks)).route("/v1/admin/diagnostics/deadlocks", get(handle_diag_deadlocks))
        .route("/v1/admin/diagnostics/txns", get(handle_diag_txns)).route("/v1/admin/diagnostics/txns/{tx_id}/kill", post(handle_diag_kill_txn))
        .route("/v1/admin/diagnostics/audit", get(handle_diag_audit)).route("/v1/admin/jobs/indexes", get(handle_admin_index_jobs))
        .route("/v1/admin/pitr/clone", post(handle_admin_pitr_clone))
        .route("/v1/admin/migrations", post(handle_admin_start_migration)).route("/v1/admin/migrations/{job_id}", get(handle_admin_get_migration))
        .route("/internal/tenant/import", post(handle_internal_tenant_import)).route("/internal/events", get(handle_internal_events)).route("/internal/wal/{seq}", get(handle_internal_wal))
        .layer(CompressionLayer::new().compress_when(SizeAbove::new(4096))).layer(RequestDecompressionLayer::new()).layer(CorsLayer::permissive()).with_state(state)
}

fn validate_tx_token(state: &AppState, rt: &NodeRuntime, raw: &str) -> Result<TxId, ApiError> {
    let tok = TxToken::decode(raw)?;
    if tok.cell_id != state.cell_id {
        return Err(ApiError(DbError::TransactionNotFound(format!(
            "transaction token belongs to cell '{}', not '{}'",
            tok.cell_id, state.cell_id
        ))));
    }
    let cur_epoch = rt.sql.storage().writer_epoch();
    if rt.role == NodeRole::Primary && tok.writer_epoch != cur_epoch {
        return Err(ApiError(DbError::TransactionNotFound(format!(
            "transaction token from stale writer_epoch {} (current {}); primary failover occurred — retry transaction",
            tok.writer_epoch, cur_epoch
        ))));
    }
    Ok(tok.tx_id)
}

fn parse_query_opts(state: &AppState, rt: &NodeRuntime, headers: &HeaderMap, req: &QueryRequest, idempotency_key: Option<String>) -> Result<QueryRequestOpts, ApiError> {
    let tx_id = match req.tx_id.as_deref().or_else(|| header_str(headers, HDR_TX_ID)) {
        Some(r) if !r.is_empty() => Some(validate_tx_token(state, rt, r)?),
        _ => None,
    };
    Ok(QueryRequestOpts {
        database: extract_database(headers, req.database.as_deref()), tx_id, durability: extract_durability(headers, req.durability),
        min_lsn: req.min_lsn.or_else(|| extract_u64_header(headers, HDR_MIN_LSN)),
        as_of_lsn: req.as_of_lsn.or_else(|| extract_u64_header(headers, HDR_AS_OF_LSN)), idempotency_key,
    })
}

async fn handle_query(State(state): State<AppState>, headers: HeaderMap, Json(req): Json<QueryRequest>) -> Result<Response, ApiError> {
    let stmt_kind = classify_sql(&req.sql);
    let is_write = matches!(stmt_kind, StatementKind::Write | StatementKind::Ddl);
    let wait_lsn = req.min_lsn.or_else(|| extract_u64_header(&headers, HDR_MIN_LSN))
        .into_iter().chain(req.as_of_lsn.or_else(|| extract_u64_header(&headers, HDR_AS_OF_LSN))).max();
    let mut tr = TenantReq::begin_with_lsn(&state, &headers, is_write, Some(1), wait_lsn).await?;
    let resolved_db = extract_database(&headers, req.database.as_deref());
    let req_hash = (is_write && header_str(&headers, HDR_IDEMPOTENCY_KEY).is_some()).then(|| hash_req(&(&req.sql, &req.params, &resolved_db)));
    let (scoped_ik, _ig) = if is_write {
        match tr.check_idem(&state, &headers, "query", req_hash.as_deref().unwrap_or("")).await? {
            Ok(Some((ik, g))) => (Some(ik), Some(g)), Ok(None) => (None, None), Err(replay) => return Ok(replay),
        }
    } else { (None, None) };
    let opts = parse_query_opts(&state, &tr.rt, &headers, &req, scoped_ik.clone())?;
    let db = opts.database.clone();
    let async_ddl = header_str(&headers, "x-db-async-ddl").is_some_and(|v| v.eq_ignore_ascii_case("true") || v == "1");
    let exec_res = if stmt_kind == StatementKind::Ddl && opts.tx_id.is_none() && tr.rt.sql.is_create_index_sql(&req.sql) {
        // Release request-level write gate BEFORE online CREATE INDEX (which acquires per-phase/chunk write gates),
        // preventing reentrant RwLock self-deadlock with concurrent tenant migration/deletion.
        drop(tr._wgate.take());
        let preview = serde_json::to_value(QueryResponse::from_output(simpledb_sql::ExecutionOutput::empty_ok(0), tr.rt.role, 0.0)).unwrap_or_default();
        let idem_pair = scoped_ik.map(|k| (k, wrap_idem(req_hash.as_deref().unwrap_or(""), &preview)));
        tr.rt.sql.execute_create_index_online_with_idem(&tr.tenant, &db, &req.sql, async_ddl, idem_pair).await
    } else if is_write && opts.tx_id.is_none() && scoped_ik.is_some() {
        let (role, hc) = (tr.rt.role, req_hash.unwrap_or_default());
        let idem_fmt = scoped_ik.map(|k| (k, Box::new(move |out: &simpledb_sql::ExecutionOutput| {
            let preview = serde_json::to_value(QueryResponse::from_output(out.clone(), role, 0.0)).unwrap_or_default();
            wrap_idem(&hc, &preview)
        }) as Box<dyn FnOnce(&simpledb_sql::ExecutionOutput) -> Bytes + Send>));
        tr.rt.sql.execute_with_idem(&tr.tenant, opts, &req.sql, &req.params, idem_fmt).await
    } else { tr.rt.sql.execute(&tr.tenant, opts, &req.sql, &req.params).await };
    let out = match exec_res { Ok(o) => o, Err(e) => return Ok(tr.err_resp(&state, "simpledb.query", e)) };
    if stmt_kind == StatementKind::Ddl { state.diagnostics.record_audit("ddl.execute", &tr.tenant.tenant_slug, Some(tr.tenant.tenant_slug.clone()), &db, "ok", &req.sql); }
    let (rows, lsn, ms) = (out.rows.len() as u64, out.lsn, tr.exec_ms());
    Ok(tr.finish_ok(&state, ("simpledb.query", "/v1/query"), (&db, &req.sql), (rows, lsn), Json(QueryResponse::from_output(out, tr.rt.role, ms)).into_response()))
}

async fn handle_query_batch(State(state): State<AppState>, headers: HeaderMap, Json(req): Json<QueryBatchRequest>) -> Result<Response, ApiError> {
    let has_write = req.queries.iter().any(|q| matches!(classify_sql(&q.sql), StatementKind::Write | StatementKind::Ddl));
    let as_of = req.as_of_lsn.or_else(|| extract_u64_header(&headers, HDR_AS_OF_LSN));
    let min_req = req.min_lsn.or_else(|| extract_u64_header(&headers, HDR_MIN_LSN)).into_iter().chain(as_of).max();
    let tr = TenantReq::begin_with_lsn(&state, &headers, has_write, Some(req.queries.len().max(1) as u32), min_req).await?;
    let (mut db, dur) = (extract_database(&headers, req.database.as_deref()), extract_durability(&headers, req.durability));
    if let Some(m) = min_req { tr.rt.sql.storage().wait_for_lsn(m, Duration::from_millis(500)).await?; }
    let (mut results, mut lsn, mut rows) = (Vec::with_capacity(req.queries.len()), as_of.unwrap_or_else(|| tr.rt.sql.storage().visible_lsn()), 0u64);
    for q in req.queries {
        let out = match tr.rt.sql.execute(&tr.tenant, QueryRequestOpts { database: db.clone(), tx_id: None, durability: dur, min_lsn: None, as_of_lsn: as_of, idempotency_key: None }, &q.sql, &q.params).await {
            Ok(o) => o, Err(e) => return Ok(tr.err_resp(&state, "simpledb.query_batch", e)),
        };
        if let Some(ref ndb) = out.new_database { db = ndb.clone(); }
        lsn = lsn.max(out.lsn); rows += out.rows.len() as u64; results.push(QueryResponse::from_output(out, tr.rt.role, 0.0));
    }
    let (lbl, ms) = (format!("<batch {} queries>", results.len()), tr.exec_ms());
    Ok(tr.finish_ok(&state, ("simpledb.query_batch", "/v1/query/batch"), (&db, &lbl), (rows, lsn), Json(QueryBatchResponse { results, lsn, node_role: tr.rt.role, duration_ms: ms }).into_response()))
}

async fn handle_query_stream(State(state): State<AppState>, headers: HeaderMap, Json(req): Json<QueryRequest>) -> Result<Response, ApiError> {
    let is_write = matches!(classify_sql(&req.sql), StatementKind::Write | StatementKind::Ddl);
    let wait_lsn = req.min_lsn.or_else(|| extract_u64_header(&headers, HDR_MIN_LSN))
        .into_iter().chain(req.as_of_lsn.or_else(|| extract_u64_header(&headers, HDR_AS_OF_LSN))).max();
    let tr = TenantReq::begin_with_lsn(&state, &headers, is_write, Some(1), wait_lsn).await?;
    let opts = parse_query_opts(&state, &tr.rt, &headers, &req, None)?;
    let db = opts.database.clone();
    let out = match tr.rt.sql.execute(&tr.tenant, opts, &req.sql, &req.params).await { Ok(o) => o, Err(e) => return Ok(tr.err_resp(&state, "simpledb.query_stream", e)) };
    let (rc, lsn) = (out.rows.len() as u64, out.lsn);
    let mut hdr = serde_json::to_vec(&serde_json::json!({ "columns": out.columns, "lsn": lsn, "node_role": tr.rt.role, "rows_affected": out.rows_affected })).unwrap_or_default();
    hdr.push(b'\n');
    let rows = out.rows;
    let stream = futures::stream::iter(std::iter::once(Ok::<Bytes, std::io::Error>(Bytes::from(hdr))).chain((0..rows.len()).step_by(64).map(move |off| {
        let mut chunk = Vec::with_capacity(((off + 64).min(rows.len()) - off) * 64);
        for r in &rows[off..(off + 64).min(rows.len())] { let _ = serde_json::to_writer(&mut chunk, r); chunk.push(b'\n'); }
        Ok(Bytes::from(chunk))
    })));
    let resp = Response::builder().status(StatusCode::OK).header("content-type", "application/x-ndjson").body(Body::from_stream(stream)).unwrap();
    Ok(tr.finish_ok(&state, ("simpledb.query_stream", "/v1/query/stream"), (&db, &req.sql), (rc, lsn), resp))
}

async fn handle_tx_begin(State(state): State<AppState>, headers: HeaderMap, body: Option<Json<BeginTxRequest>>) -> Result<Response, ApiError> {
    let req = body.map(|b| b.0).unwrap_or_default();
    let req_ro = req.read_only.unwrap_or(false);
    let wait_lsn = extract_u64_header(&headers, HDR_MIN_LSN);
    let tr = TenantReq::begin_with_lsn(&state, &headers, !req_ro, Some(1), wait_lsn).await?;
    let (tok, read_lsn) = tr.rt.sql.txn_manager().begin(&tr.tenant, req.isolation.unwrap_or(IsolationLevel::RepeatableRead), req_ro || tr.tenant.is_read_only())?;
    let mut resp = Json(BeginTxResponse { tx_id: tok.encode(), read_lsn, expires_in_secs: state.txn_cfg.interactive_tx_idle_ttl_secs, node_role: tr.rt.role }).into_response();
    tr.attach(&mut resp, read_lsn);
    Ok(resp)
}

async fn handle_tx_commit(State(state): State<AppState>, headers: HeaderMap, body: Option<Json<CommitTxRequest>>) -> Result<Response, ApiError> {
    let req = body.map(|b| b.0).unwrap_or_default();
    let raw_tx = req.tx_id.as_deref().or_else(|| header_str(&headers, HDR_TX_ID)).ok_or_else(|| ApiError(DbError::TransactionNotFound("missing tx_id".into())))?;
    let rt_pre = state.current_runtime();
    let tenant_pre = authenticate_tenant(&state, &rt_pre, &headers).await?;
    let tx_id = validate_tx_token(&state, &rt_pre, raw_tx)?;
    let tx_ro = rt_pre.sql.txn_manager().is_tx_read_only(tenant_pre.tenant_id, tx_id).await.unwrap_or(false);
    let tr = TenantReq::begin_ex(&state, &headers, !tx_ro, Some(1), true, None).await?;
    let req_hash = hash_req(&raw_tx);
    // Keep idempotency replay & persistence enabled during MigratingReadOnly (only skip for ReadOnly API keys / read_only txns).
    let (scoped_ik, _ig) = if !tx_ro && tr.tenant.role != simpledb_common::ApiKeyRole::ReadOnly {
        match tr.check_idem(&state, &headers, "tx_commit", &req_hash).await? {
            Ok(Some((ik, g))) => (Some(ik), Some(g)), Ok(None) => (None, None), Err(replay) => return Ok(replay),
        }
    } else { (None, None) };
    let preview = serde_json::to_value(CommitTxResponse { commit_lsn: 0, duration_ms: 0.0 }).unwrap_or_default();
    let lsn = tr.rt.sql.txn_manager().commit(tr.tenant.tenant_id, tx_id, extract_durability(&headers, req.durability), scoped_ik.map(|k| (k, wrap_idem(&req_hash, &preview)))).await?;
    let mut resp = Json(CommitTxResponse { commit_lsn: lsn, duration_ms: tr.exec_ms() }).into_response();
    tr.attach(&mut resp, lsn);
    Ok(resp)
}

async fn handle_tx_rollback(State(state): State<AppState>, headers: HeaderMap, body: Option<Json<RollbackTxRequest>>) -> Result<Json<RollbackTxResponse>, ApiError> {
    let rt = state.current_runtime();
    let tenant = authenticate_tenant(&state, &rt, &headers).await?;
    let req = body.map(|b| b.0).unwrap_or_default();
    let raw_tx = req.tx_id.as_deref().or_else(|| header_str(&headers, HDR_TX_ID)).ok_or_else(|| ApiError(DbError::TransactionNotFound("missing tx_id".into())))?;
    let tx_id = validate_tx_token(&state, &rt, raw_tx)?;
    rt.sql.txn_manager().rollback(tenant.tenant_id, tx_id).await?;
    Ok(Json(RollbackTxResponse { rolled_back: true }))
}

async fn handle_tx_batch(State(state): State<AppState>, headers: HeaderMap, Json(req): Json<BatchTxRequest>) -> Result<Response, ApiError> {
    let tr = TenantReq::begin(&state, &headers, true, Some(req.statements.len().max(1) as u32)).await?;
    let db = extract_database(&headers, req.database.as_deref());
    let req_hash = header_str(&headers, HDR_IDEMPOTENCY_KEY).map(|_| hash_req(&(&req, &db)));
    let (scoped_ik, _ig) = match tr.check_idem(&state, &headers, "tx_batch", req_hash.as_deref().unwrap_or("")).await? {
        Ok(Some((ik, g))) => (Some(ik), Some(g)), Ok(None) => (None, None), Err(replay) => return Ok(replay),
    };
    let (n_stmts, role, hc) = (req.statements.len(), tr.rt.role, req_hash.unwrap_or_default());
    let stmts: Vec<_> = req.statements.into_iter().map(|s| (s.sql, s.params)).collect();
    let idem_fmt = scoped_ik.map(|k| (k, Box::new(move |outs: &[simpledb_sql::ExecutionOutput], lsn: Lsn| {
        let results = outs.iter().cloned().map(|mut o| { o.lsn = lsn; QueryResponse::from_output(o, role, 0.0) }).collect();
        wrap_idem(&hc, &serde_json::to_value(BatchTxResponse { results, commit_lsn: lsn, duration_ms: 0.0 }).unwrap_or_default())
    }) as Box<dyn FnOnce(&[simpledb_sql::ExecutionOutput], Lsn) -> Bytes + Send>));
    let (outs, lsn) = match tr.rt.sql.execute_batch_tx_with_idem(&tr.tenant, &db, req.isolation.unwrap_or(IsolationLevel::RepeatableRead), extract_durability(&headers, req.durability), stmts, idem_fmt).await {
        Ok(r) => r, Err(e) => return Ok(tr.err_resp(&state, "simpledb.tx_batch", e)),
    };
    let (rows, ms) = (outs.iter().map(|o| o.rows.len() as u64).sum(), tr.exec_ms());
    let results = outs.into_iter().map(|mut o| { o.lsn = lsn; QueryResponse::from_output(o, role, ms) }).collect();
    Ok(tr.finish_ok(&state, ("simpledb.tx_batch", "/v1/tx/batch"), (&db, &format!("<tx_batch {n_stmts} stmts>")), (rows, lsn), Json(BatchTxResponse { results, commit_lsn: lsn, duration_ms: ms }).into_response()))
}

#[derive(Deserialize, Default)]
struct SchemaQuery {
    #[serde(default)] database: Option<String>,
    #[serde(default)] as_of_lsn: Option<Lsn>,
    #[serde(default)] min_lsn: Option<Lsn>,
    #[serde(default)] tx_id: Option<String>,
}

async fn handle_schema(State(state): State<AppState>, headers: HeaderMap, Query(q): Query<SchemaQuery>) -> Result<Response, ApiError> {
    let tr = TenantReq::begin(&state, &headers, false, Some(1)).await?;
    let db = extract_database(&headers, q.database.as_deref());
    let as_of = q.as_of_lsn.or_else(|| extract_u64_header(&headers, HDR_AS_OF_LSN));
    let min_lsn = q.min_lsn.or_else(|| extract_u64_header(&headers, HDR_MIN_LSN));
    let wait_lsn = [min_lsn, as_of].into_iter().flatten().max();
    if let Some(m) = wait_lsn
        && m > tr.rt.sql.storage().visible_lsn()
        && let Err(e) = tr.rt.sql.storage().wait_for_lsn(m, Duration::from_millis(state.storage_cfg.replica_lsn_wait_timeout_ms)).await
    {
        return Ok(tr.err_resp(&state, "simpledb.schema", e));
    }
    let tx_id = if as_of.is_some() {
        None
    } else {
        match q.tx_id.as_deref().or_else(|| header_str(&headers, HDR_TX_ID)) {
            Some(r) if !r.is_empty() => Some(validate_tx_token(&state, &tr.rt, r)?),
            _ => None,
        }
    };
    let catalog = tr.rt.sql.catalog();
    let tid = tr.tenant.tenant_id;
    let load_res: DbResult<SchemaResponse> = async {
        let tx_arc = match tx_id {
            Some(id) => Some(tr.rt.sql.txn_manager().get_tx(tid, id).await?),
            None => None,
        };
        let tx_guard = match &tx_arc {
            Some(arc) => Some(arc.lock().await),
            None => None,
        };
        let tx_ref = tx_guard.as_deref();
        let lsn = match (as_of, tx_ref) {
            (Some(a), _) => a,
            (None, Some(t)) => t.effective_read_ts(tr.rt.sql.storage()),
            (None, None) => tr.rt.sql.storage().visible_lsn(),
        };
        let (raw_dbs, raw_tables, raw_views, raw_triggers) = tokio::try_join!(
            catalog.list_databases_at(tid, tx_ref, as_of),
            catalog.list_tables_at(tid, &db, tx_ref, as_of),
            catalog.list_views_at(tid, &db, tx_ref, as_of),
            catalog.list_triggers_at(tid, &db, tx_ref, as_of),
        )?;
        let databases: Vec<String> = raw_dbs.into_iter().map(|d| d.name).collect();
        let tables: Vec<TableSchemaSummary> = raw_tables.iter().map(TableSchemaSummary::from_schema).collect();
        let views: Vec<ViewSchemaSummary> = raw_views.iter().map(ViewSchemaSummary::from_schema).collect();
        let triggers: Vec<TriggerSchemaSummary> = raw_triggers.iter().map(TriggerSchemaSummary::from_schema).collect();
        Ok(SchemaResponse {
            tenant: tr.tenant.tenant_slug.clone(),
            current_database: db.clone(),
            databases,
            tables,
            views,
            triggers,
            lsn,
            as_of_lsn: as_of,
            node_role: tr.rt.role,
        })
    }.await;
    let payload = match load_res {
        Ok(v) => v,
        Err(e) => return Ok(tr.err_resp(&state, "simpledb.schema", e)),
    };
    let count = (payload.tables.len() + payload.views.len()) as u64;
    let lsn = payload.lsn;
    Ok(tr.finish_ok(&state, ("simpledb.schema", "/v1/schema"), (&db, "GET /v1/schema"), (count, lsn), Json(payload).into_response()))
}

async fn handle_health(State(s): State<AppState>) -> (StatusCode, Json<HealthResponse>) {
    let rt = s.current_runtime();
    let fenced = rt.role == NodeRole::Primary && s.is_primary_fenced(&rt);
    (if fenced { StatusCode::SERVICE_UNAVAILABLE } else { StatusCode::OK }, Json(HealthResponse {
        status: if fenced { "fenced" } else { "ok" }.into(), role: rt.role, cell_id: s.cell_id.clone(),
        visible_lsn: rt.sql.storage().visible_lsn(), writer_epoch: rt.sql.storage().writer_epoch(), active_txns: rt.sql.txn_manager().active_txn_count(),
    }))
}
async fn handle_metrics(State(s): State<AppState>) -> Response {
    let rt = s.current_runtime();
    let body = s.metrics.render_prometheus(&rt.sql.storage().metrics_snapshot(), rt.sql.txn_manager().active_txn_count(), rt.sql.tenants(), rt.sql.txn_manager().lock_manager(), &s.diagnostics).await;
    Response::builder().status(StatusCode::OK).header("content-type", "text/plain; version=0.0.4; charset=utf-8").body(Body::from(body)).unwrap()
}

#[derive(Deserialize, Default)] struct LimitQuery { #[serde(default)] limit: Option<usize> }
#[derive(Deserialize)] struct UpdateDiagConfigRequest { slow_query_threshold_ms: u64 }

async fn handle_internal_events(State(s): State<AppState>, AdminRt(rt): AdminRt) -> Result<Response, ApiError> {
    Ok(replication_sse_stream(rt.primary_storage.clone().ok_or(ApiError(DbError::ReadOnly))?, s.shutdown_rx.clone()).into_response())
}
async fn handle_internal_wal(AdminRt(rt): AdminRt, Path(seq): Path<u64>) -> Result<Response, ApiError> {
    Ok(match rt.primary_storage.as_ref().ok_or(ApiError(DbError::ReadOnly))?.get_wal_from_ring(seq) {
        Some(b) => Response::builder().status(StatusCode::OK).header("content-type", "application/octet-stream").body(Body::from(b)).unwrap(),
        None => StatusCode::NOT_FOUND.into_response(),
    })
}
async fn handle_list_tenants(AdminRt(rt): AdminRt) -> Result<Json<Vec<TenantSummary>>, ApiError> {
    Ok(Json(rt.sql.tenants().list_tenants().await?.iter().map(|m| TenantSummary::from_meta(m, rt.sql.tenants().approx_storage_bytes(m.tenant_id))).collect()))
}
async fn handle_create_tenant(State(s): State<AppState>, AdminRt(rt): AdminRt, Json(r): Json<CreateTenantRequest>) -> Result<Response, ApiError> {
    let slug = r.slug.clone();
    let (meta, raw_key) = rt.sql.tenants().create_tenant(r.slug, r.quota).await?;
    s.diagnostics.record_audit("tenant.create", "admin", Some(slug.clone()), &slug, "ok", format!("tenant_id={}", meta.tenant_id));
    let mut resp = (StatusCode::CREATED, Json(CreateTenantResponse { tenant: TenantSummary::from_meta(&meta, 0), initial_api_key: raw_key })).into_response();
    attach_db_headers(&mut resp, rt.sql.storage().visible_lsn(), rt.role, 0.0);
    attach_durable_lsn_header(&mut resp, rt.sql.storage().durable_lsn());
    Ok(resp)
}
async fn handle_get_tenant(AdminRt(rt): AdminRt, Path(slug): Path<String>) -> Result<Json<TenantSummary>, ApiError> {
    let m = rt.sql.tenants().get_tenant(&slug).await?.ok_or(ApiError(DbError::TenantNotFound(slug)))?;
    Ok(Json(TenantSummary::from_meta(&m, rt.sql.tenants().approx_storage_bytes(m.tenant_id))))
}
async fn handle_update_tenant(State(s): State<AppState>, AdminRt(rt): AdminRt, Path(slug): Path<String>, Json(r): Json<UpdateTenantRequest>) -> Result<Json<TenantSummary>, ApiError> {
    let detail = format!("status={:?} quota_updated={}", r.status, r.quota.is_some());
    let m = rt.sql.tenants().update_tenant(&slug, r.status, r.quota).await?;
    s.diagnostics.record_audit("tenant.update", "admin", Some(slug.clone()), &slug, "ok", detail);
    Ok(Json(TenantSummary::from_meta(&m, rt.sql.tenants().approx_storage_bytes(m.tenant_id))))
}
async fn handle_delete_tenant(State(s): State<AppState>, AdminRt(rt): AdminRt, Path(slug): Path<String>) -> Result<Json<serde_json::Value>, ApiError> {
    let meta = rt.sql.tenants().get_tenant(&slug).await?.ok_or_else(|| ApiError(DbError::TenantNotFound(slug.clone())))?;
    let _freeze = rt.sql.txn_manager().freeze_tenant_writes(meta.tenant_id).await;
    rt.sql.txn_manager().abort_tenant_txns(meta.tenant_id).await;
    let tid = rt.sql.tenants().delete_tenant(&slug).await?;
    s.quotas.remove_tenant(tid);
    s.metrics.remove_tenant(&slug);
    s.diagnostics.record_audit("tenant.delete", "admin", Some(slug.clone()), &slug, "ok", format!("tenant_id={tid}"));
    Ok(Json(serde_json::json!({ "deleted": true, "tenant_id": tid, "slug": slug })))
}
async fn handle_issue_key(State(s): State<AppState>, AdminRt(rt): AdminRt, Path(slug): Path<String>, Json(r): Json<IssueKeyRequest>) -> Result<Response, ApiError> {
    let (rec, api_key) = rt.sql.tenants().issue_api_key(&slug, r.role).await?;
    s.diagnostics.record_audit("apikey.issue", "admin", Some(slug), &rec.key_id, "ok", format!("role={:?}", rec.role));
    let mut resp = (StatusCode::CREATED, Json(IssueKeyResponse { key_id: rec.key_id, role: rec.role, api_key })).into_response();
    attach_db_headers(&mut resp, rt.sql.storage().visible_lsn(), rt.role, 0.0);
    attach_durable_lsn_header(&mut resp, rt.sql.storage().durable_lsn());
    Ok(resp)
}
async fn handle_revoke_key(State(s): State<AppState>, AdminRt(rt): AdminRt, Path((slug, key_id)): Path<(String, String)>) -> Result<Json<serde_json::Value>, ApiError> {
    rt.sql.tenants().revoke_api_key(&slug, &key_id).await?;
    s.diagnostics.record_audit("apikey.revoke", "admin", Some(slug), &key_id, "ok", "revoked");
    Ok(Json(serde_json::json!({ "revoked": true, "key_id": key_id })))
}
async fn handle_admin_compact(State(s): State<AppState>, AdminRt(rt): AdminRt) -> Result<Json<serde_json::Value>, ApiError> {
    let safe_ts = rt.sql.txn_manager().min_active_snapshot_lsn();
    rt.sql.storage().compact_now(safe_ts).await?;
    let visible_lsn = rt.sql.storage().visible_lsn();
    s.diagnostics.record_audit("admin.compact", "admin", None, "storage", "ok", format!("safe_gc_ts={safe_ts} visible_lsn={visible_lsn}"));
    Ok(Json(serde_json::json!({ "compacted": true, "safe_gc_ts": safe_ts, "visible_lsn": visible_lsn })))
}
async fn handle_diag_slow_queries(State(s): State<AppState>, _rt: AdminRt, Query(q): Query<LimitQuery>) -> Result<Json<serde_json::Value>, ApiError> {
    Ok(Json(serde_json::json!({ "threshold_ms": s.diagnostics.slow_query_threshold_ms(), "slow_queries_total": s.diagnostics.slow_queries_total(), "queries": s.diagnostics.recent_slow_queries(q.limit.unwrap_or(100).min(512)) })))
}
async fn handle_diag_update_config(State(s): State<AppState>, _rt: AdminRt, Json(r): Json<UpdateDiagConfigRequest>) -> Result<Json<serde_json::Value>, ApiError> {
    s.diagnostics.set_slow_query_threshold_ms(r.slow_query_threshold_ms);
    s.diagnostics.record_audit("diagnostics.config", "admin", None, "slow_query_threshold_ms", "ok", r.slow_query_threshold_ms.to_string());
    Ok(Json(serde_json::json!({ "slow_query_threshold_ms": r.slow_query_threshold_ms })))
}
async fn handle_diag_locks(AdminRt(rt): AdminRt) -> Result<Json<serde_json::Value>, ApiError> {
    Ok(Json(serde_json::to_value(rt.sql.txn_manager().lock_manager().snapshot_diagnostics()).unwrap_or_default()))
}
async fn handle_diag_deadlocks(AdminRt(rt): AdminRt) -> Result<Json<serde_json::Value>, ApiError> {
    let lm = rt.sql.txn_manager().lock_manager();
    Ok(Json(serde_json::json!({ "deadlocks_total": lm.deadlocks_total(), "deadlocks": lm.recent_deadlocks() })))
}
async fn handle_diag_txns(AdminRt(rt): AdminRt) -> Result<Json<serde_json::Value>, ApiError> {
    let txns = rt.sql.txn_manager().list_active_txns().await;
    Ok(Json(serde_json::json!({ "active_count": txns.len(), "txns": txns })))
}
async fn handle_diag_kill_txn(State(s): State<AppState>, AdminRt(rt): AdminRt, Path(raw): Path<String>) -> Result<Json<serde_json::Value>, ApiError> {
    let tx_id = Uuid::parse_str(&raw).or_else(|_| TxToken::decode(&raw).map(|t| t.tx_id)).map_err(|_| ApiError(DbError::TransactionNotFound(format!("invalid tx_id '{raw}'"))))?;
    let killed = rt.sql.txn_manager().kill_tx(tx_id).await?;
    s.diagnostics.record_audit("txn.kill", "admin", None, tx_id.to_string(), if killed { "ok" } else { "not_found" }, format!("killed={killed}"));
    Ok(Json(serde_json::json!({ "killed": killed, "tx_id": tx_id })))
}
async fn handle_diag_audit(State(s): State<AppState>, _rt: AdminRt, Query(q): Query<LimitQuery>) -> Result<Json<serde_json::Value>, ApiError> {
    Ok(Json(serde_json::json!({ "auth_failures_total": s.diagnostics.auth_failures_total(), "events": s.diagnostics.recent_audit_events(q.limit.unwrap_or(100).min(512)) })))
}
async fn handle_admin_index_jobs(AdminRt(rt): AdminRt) -> Result<Json<serde_json::Value>, ApiError> { Ok(Json(serde_json::json!({ "jobs": rt.sql.list_index_jobs() }))) }
async fn handle_internal_tenant_import(AdminRt(rt): AdminRt, Json(r): Json<ImportTenantBatchReq>) -> Result<Json<serde_json::Value>, ApiError> {
    let (dst_tid, applied) = apply_imported_batch(&rt, r).await?;
    Ok(Json(serde_json::json!({ "ok": true, "tenant_id": dst_tid, "applied": applied })))
}
async fn handle_admin_pitr_clone(State(s): State<AppState>, AdminRt(rt): AdminRt, Json(r): Json<PitrCloneRequest>) -> Result<(StatusCode, Json<serde_json::Value>), ApiError> {
    let (src, dst, lsn) = (r.source_tenant.clone(), r.target_tenant.clone(), r.as_of_lsn);
    let (meta, raw_key, copied) = clone_tenant_at_lsn(&rt, r).await?;
    s.diagnostics.record_audit("pitr.clone", "admin", Some(dst), &src, "ok", format!("as_of_lsn={lsn} keys={copied}"));
    Ok((StatusCode::CREATED, Json(serde_json::json!({ "tenant": TenantSummary::from_meta(&meta, rt.sql.tenants().approx_storage_bytes(meta.tenant_id)), "initial_api_key": raw_key, "keys_cloned": copied, "as_of_lsn": lsn }))))
}
async fn handle_admin_start_migration(State(s): State<AppState>, _rt: AdminRt, Json(r): Json<StartMigrationRequest>) -> Result<Json<serde_json::Value>, ApiError> {
    Ok(Json(serde_json::to_value(execute_live_migration(s.clone(), s.migrations.clone(), r).await?).unwrap_or_default()))
}
async fn handle_admin_get_migration(State(s): State<AppState>, _rt: AdminRt, Path(job_id): Path<String>) -> Result<Json<serde_json::Value>, ApiError> {
    let job = s.migrations.get(&job_id).map(|e| e.value().clone()).ok_or_else(|| ApiError(DbError::SemanticError(format!("migration job '{job_id}' not found"))))?;
    Ok(Json(serde_json::to_value(job).unwrap_or_default()))
}
