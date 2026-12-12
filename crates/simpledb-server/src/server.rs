use std::net::SocketAddr; use std::sync::Arc; use std::sync::atomic::{AtomicBool, AtomicU64, Ordering}; use std::time::{Duration, Instant};
use axum::body::Body; use axum::extract::{FromRequestParts, Path, Query, State}; use axum::http::request::Parts;
use axum::http::{HeaderMap, StatusCode}; use axum::response::{IntoResponse, Response}; use axum::routing::{delete, get, patch, post};
use axum::{Json, Router}; use bytes::Bytes; use dashmap::DashMap; use parking_lot::RwLock; use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256}; use simpledb_catalog::{CatalogManager, TenantRegistry};
use simpledb_common::config::{AuditSinkConfig, AuthConfig, ClientTlsConfig, CoordinatorConfig, DiagnosticsConfig, HaConfig, OidcConfig, OtelConfig, StorageConfig, TlsConfig, TxnConfig};
pub use simpledb_common::const_time_eq;
use simpledb_common::{ApiKeyRole, DEFAULT_TENANT_SLUG, DbError, DbResult, IsolationLevel, Lsn, NodeRole, RbacRole, TenantContext, TenantId, TenantStatus, TxId, TxToken};
use simpledb_sql::{QueryRequestOpts, SqlEngine, StatementKind, classify_sql};
use simpledb_storage::{ClaimedLease, LeaseBackend, PrimaryStorage, ReplicaStorage, StorageEngine, build_lease_backend};
use simpledb_txn::TxnManager; use tokio::net::TcpListener;
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard, OwnedRwLockReadGuard, watch}; use tokio::task::JoinHandle;
use tower_http::compression::CompressionLayer; use tower_http::compression::predicate::SizeAbove; use tower_http::cors::CorsLayer;
use tower_http::decompression::RequestDecompressionLayer; use uuid::Uuid; use crate::audit_sink::spawn_audit_sink;
use crate::auth_quota::{ConcurrencyGuard, QuotaEnforcer}; use crate::diagnostics::DiagnosticsStore;
use crate::dump::{CreateDumpSessionRequest, DUMP_PIN_PREFIX, DumpScanRequest, DumpSessionManager, spawn_dump_session_reaper};
use crate::ha::{probe_primary_alive, spawn_primary_lease_loop_with_backend, spawn_standby_failover_loop}; use crate::metrics::ServerMetrics;
use crate::migration::{ImportTenantBatchReq, MigrationRegistry, PitrCloneRequest, StartMigrationRequest, apply_imported_batch, clone_tenant_at_lsn, execute_live_migration};
use crate::oidc::{OidcPublicConfig, OidcVerifier};
use crate::openapi::{handle_docs_html, handle_openapi_json}; use crate::otel::{OtelTracer, TraceContext}; use crate::protocol::{
    ApiError, AuthMeResponse, BatchTxRequest, BatchTxResponse, BeginTxRequest, BeginTxResponse, CommitTxRequest, CommitTxResponse, CreateTenantRequest, CreateTenantResponse,
    ExecutePreparedRequest, HDR_AS_OF_LSN, HDR_IDEMPOTENCY_KEY, HDR_MIN_LSN, HDR_TIMEOUT_MS, HDR_TX_ID, HealthResponse, IssueKeyRequest, IssueKeyResponse, PrepareRequest, QueryBatchRequest, QueryBatchResponse,
    QueryRequest, QueryResponse, RollbackTxRequest, RollbackTxResponse, SchemaResponse, TableSchemaSummary, TenantSummary, TriggerSchemaSummary,
    UpdateTenantRequest, UpsertRoleRequest, ViewSchemaSummary, attach_db_headers, attach_durable_lsn_header, extract_bearer_token, extract_database, extract_durability,
    extract_tenant_slug, extract_u64_header, header_str, }; use crate::sse::{replication_sse_stream, spawn_ha_hybrid_follower, spawn_hybrid_follower};
use crate::tls::{build_http_client, build_tls_acceptor, serve_axum_with_optional_tls}; use crate::ui::{handle_ui_index, handle_ui_wildcard};
type IdemLockMap = DashMap<(TenantId, String), Arc<AsyncMutex<()>>>;
#[derive(Debug, Clone, Default)] pub struct ServerOptions {
    pub tls: Option<TlsConfig>, pub client_tls: Option<ClientTlsConfig>, pub diagnostics: DiagnosticsConfig,
    pub ha: Option<HaConfig>, pub audit_sink: Option<AuditSinkConfig>, pub otel: Option<OtelConfig>,
    pub oidc: Option<OidcConfig>, }
pub struct NodeRuntime { pub role: NodeRole, pub sql: Arc<SqlEngine>, pub primary_storage: Option<Arc<PrimaryStorage>> }
#[derive(Clone)] pub struct AppState {
    pub cell_id: String, pub runtime: Arc<RwLock<Arc<NodeRuntime>>>, pub storage_cfg: StorageConfig, pub client_tls: Option<ClientTlsConfig>,
    pub auth_cfg: AuthConfig, pub oidc: Option<Arc<OidcVerifier>>, pub txn_cfg: TxnConfig, pub quotas: Arc<QuotaEnforcer>, pub metrics: Arc<ServerMetrics>, pub diagnostics: Arc<DiagnosticsStore>,
    pub otel: OtelTracer, pub ha_term: Arc<AtomicU64>, pub ha_demoted: Arc<AtomicBool>, pub migrations: Arc<MigrationRegistry>,
    pub active_migrations: Arc<dashmap::DashSet<String>>, pub idem_locks: Arc<IdemLockMap>,
    pub import_locks: Arc<DashMap<String, Arc<AsyncMutex<()>>>>, pub import_jobs: Arc<DashMap<String, String>>,
    pub dump_sessions: Arc<DumpSessionManager>,
    pub shutdown_rx: watch::Receiver<bool>,
    pub lease_shutdown_rx: watch::Receiver<bool>, pub ha_lease_handle: Arc<AsyncMutex<Option<JoinHandle<()>>>>,
    pub ha_lifecycle_lock: Arc<AsyncMutex<()>>, pub last_replica_auth_sync_ms: Arc<AtomicU64>, }
impl AppState { pub fn current_runtime(&self) -> Arc<NodeRuntime> { self.runtime.read().clone() }
    pub fn role(&self) -> NodeRole { self.runtime.read().role } pub fn sql(&self) -> Arc<SqlEngine> { self.runtime.read().sql.clone() }
    pub fn primary_storage(&self) -> Option<Arc<PrimaryStorage>> { self.runtime.read().primary_storage.clone() }
    pub fn swap_runtime(&self, next: Arc<NodeRuntime>) { *self.runtime.write() = next; }
    fn is_primary_fenced(&self, rt: &NodeRuntime) -> bool { self.ha_demoted.load(Ordering::Acquire) || rt.primary_storage.as_ref().is_some_and(|p| p.is_fenced()) }
    }
pub struct RunningNode { pub addr: SocketAddr, pub tls_enabled: bool, pub state: AppState,
    shutdown_tx: watch::Sender<bool>, lease_shutdown_tx: watch::Sender<bool>, join_handle: JoinHandle<()>, bg_handles: Vec<JoinHandle<()>>,
    }
impl RunningNode { pub fn url(&self) -> String { format!("{}://{}", if self.tls_enabled { "https" } else { "http" }, self.addr) }
    pub async fn shutdown(self) { self.state.ha_demoted.store(true, Ordering::Release); let _ = self.shutdown_tx.send(true);
        let drain_ms = std::env::var("SIMPLEDB_SHUTDOWN_DRAIN_MS").ok().and_then(|v| v.parse::<u64>().ok()).unwrap_or(300);
        let mut h = self.join_handle; if tokio::time::timeout(Duration::from_millis(drain_ms), &mut h).await.is_err() { h.abort(); }
        for mut bg in self.bg_handles { if tokio::time::timeout(Duration::from_secs(2), &mut bg).await.is_err() { bg.abort(); } }
        let _ha_guard = self.state.ha_lifecycle_lock.lock().await;
        let cur_rt = self.state.current_runtime();
        self.state.dump_sessions.close_all_sessions(&cur_rt).await;
        if let Some(p) = self.state.primary_storage() { let _ = p.graceful_shutdown().await; } let _ = self.lease_shutdown_tx.send(true);
        if let Some(mut lh) = self.state.ha_lease_handle.lock().await.take() && tokio::time::timeout(Duration::from_secs(2), &mut lh).await.is_err() { lh.abort(); } } }
pub(crate) async fn build_node_runtime(cell_id: String, role: NodeRole, engine: Arc<dyn StorageEngine>, primary_storage: Option<Arc<PrimaryStorage>>, storage_cfg: &StorageConfig, txn_cfg: TxnConfig) -> DbResult<Arc<NodeRuntime>> {
    let tenants = TenantRegistry::new(engine.clone()); if role == NodeRole::Primary { tenants.bootstrap().await?; }
    let sql = SqlEngine::new(engine.clone(), TxnManager::new(cell_id, txn_cfg, engine.clone()), CatalogManager::new(engine), tenants, storage_cfg.blob_inline_threshold_bytes, storage_cfg.replica_lsn_wait_timeout_ms);
    if role == NodeRole::Primary { let _ = sql.recover_orphan_write_only_indexes().await; }
    Ok(Arc::new(NodeRuntime { role, sql, primary_storage })) }
struct AdminRt(Arc<NodeRuntime>);
impl FromRequestParts<AppState> for AdminRt { type Rejection = ApiError;
    async fn from_request_parts(parts: &mut Parts, state: &AppState) -> Result<Self, Self::Rejection> { let rt = state.current_runtime();
        if rt.role != NodeRole::Primary { return Err(ApiError(DbError::ReadOnly)); }
        if state.is_primary_fenced(&rt) { return Err(ApiError(DbError::ServerBusy("primary node fenced/demoted — retry against new leader".into()))); }
        let tok = extract_bearer_token(&parts.headers);
        if let Some(exp) = &state.auth_cfg.admin_token && !exp.is_empty() && tok.is_some_and(|g| const_time_eq(g.as_bytes(), exp.as_bytes())) {
            return Ok(Self(rt));
        }
        if let Some(t) = tok && let Some(verifier) = &state.oidc && OidcVerifier::looks_like_jwt(t) {
            match verifier.verify_jwt(t).await {
                Ok(claims) if claims.is_admin => return Ok(Self(rt)),
                Ok(claims) => {
                    state.diagnostics.record_audit("auth.admin", &claims.subject, claims.tenant, "admin", "denied", "OIDC principal lacks admin role");
                    return Err(ApiError(DbError::Forbidden("OIDC principal lacks admin role".into())));
                }
                Err(e) => {
                    state.diagnostics.record_audit("auth.admin", "jwt", None, "admin", "denied", e.to_string());
                    return Err(ApiError(e));
                }
            }
        }
        if state.auth_cfg.admin_token.is_some() {
            state.diagnostics.record_audit("auth.admin", "unknown", None, "admin", "denied", "invalid or missing admin token");
            return Err(ApiError(DbError::Unauthorized("invalid or missing admin token".into())));
        }
        if state.auth_cfg.auth_enabled || state.oidc.is_some() {
            state.diagnostics.record_audit("auth.admin", "unknown", None, "admin", "denied", "admin_token not configured while auth/OIDC is enabled");
            return Err(ApiError(DbError::Unauthorized("admin endpoints disabled: admin_token or OIDC admin JWT required".into())));
        }
        Ok(Self(rt)) } }
struct IdemLockGuard { map: Arc<IdemLockMap>, key: (TenantId, String), guard: Option<OwnedMutexGuard<()>> }
impl Drop for IdemLockGuard {
    fn drop(&mut self) {
        self.guard.take();
        self.map.remove_if(&self.key, |_, a| Arc::strong_count(a) <= 1);
    }
}
#[derive(Serialize, Deserialize)] struct IdemEnvelope { h: String, b: serde_json::Value }
fn hash_req<T: Serialize>(v: &T) -> String { hex::encode(Sha256::digest(serde_json::to_vec(v).unwrap_or_default())) }
fn wrap_idem(h: &str, b: &serde_json::Value) -> Bytes { Bytes::from(serde_json::to_vec(&IdemEnvelope { h: h.into(), b: b.clone() }).unwrap_or_default()) }
static UNAUTH_LSN_WAIT_SEM: std::sync::LazyLock<Arc<tokio::sync::Semaphore>> = std::sync::LazyLock::new(|| Arc::new(tokio::sync::Semaphore::new(32)));
struct TenantReq { start: Instant, tc: TraceContext, rt: Arc<NodeRuntime>, tenant: TenantContext, is_write: bool,
    _wgate: Option<OwnedRwLockReadGuard<()>>, _quota: Option<ConcurrencyGuard>, }
impl TenantReq {
    async fn begin(state: &AppState, headers: &HeaderMap, is_write: bool, quota_cost: Option<u32>) -> Result<Self, ApiError> { Self::begin_ex(state, headers, is_write, quota_cost, false, None).await }
    async fn begin_with_lsn(state: &AppState, headers: &HeaderMap, is_write: bool, quota_cost: Option<u32>, min_wait_lsn: Option<Lsn>) -> Result<Self, ApiError> { Self::begin_ex(state, headers, is_write, quota_cost, false, min_wait_lsn).await }
    async fn prepare(state: &AppState, headers: &HeaderMap, known_write: Option<bool>, min_wait_lsn: Option<Lsn>) -> Result<(Instant, TraceContext, Arc<NodeRuntime>, TenantContext), ApiError> {
        let (start, tc, rt) = (Instant::now(), TraceContext::from_headers_or_new(headers), state.current_runtime());
        if rt.role == NodeRole::Primary && state.is_primary_fenced(&rt) { return Err(ApiError(DbError::ServerBusy("primary node demoted/fenced — retry against new leader".into()))); }
        if known_write == Some(true) && rt.role != NodeRole::Primary { return Err(ApiError(DbError::ReadOnly)); }
        // Authenticate BEFORE unbounded wait_for_lsn to prevent unauthenticated replica LSN-wait DoS.
        let vis_before = rt.sql.storage().visible_lsn();
        let mut tenant = match authenticate_tenant(state, &rt, headers).await {
            Ok(t) => t,
            Err(e) if rt.role == NodeRole::Replica && matches!(e.0, DbError::TenantNotFound(_) | DbError::Unauthorized(_) | DbError::TenantSuspended(_)) => {
                if let Some(req_lsn) = min_wait_lsn {
                    if !matches!(e.0, DbError::TenantSuspended(_)) && req_lsn > vis_before && req_lsn.saturating_sub(vis_before) <= 100_000 && let Ok(_p) = UNAUTH_LSN_WAIT_SEM.try_acquire() {
                        let cap_ms = state.storage_cfg.replica_lsn_wait_timeout_ms.min(1_000);
                        let _ = rt.sql.storage().wait_for_lsn(req_lsn, Duration::from_millis(cap_ms)).await;
                        authenticate_tenant(state, &rt, headers).await?
                    } else {
                        return Err(e);
                    }
                } else {
                    let now_ms = simpledb_common::now_unix_ms();
                    let prev_ms = state.last_replica_auth_sync_ms.load(Ordering::Relaxed);
                    if now_ms.saturating_sub(prev_ms) >= 100
                        && state.last_replica_auth_sync_ms.compare_exchange(prev_ms, now_ms, Ordering::AcqRel, Ordering::Relaxed).is_ok()
                        && let Ok(_p) = UNAUTH_LSN_WAIT_SEM.try_acquire()
                    {
                        let _ = rt.sql.storage().wait_for_lsn(vis_before.saturating_add(1), Duration::ZERO).await;
                        authenticate_tenant(state, &rt, headers).await?
                    } else {
                        return Err(e);
                    }
                }
            }
            Err(e) => return Err(e),
        };
        if let Some(req_lsn) = min_wait_lsn && req_lsn > rt.sql.storage().visible_lsn() {
            rt.sql.storage().wait_for_lsn(req_lsn, Duration::from_millis(state.storage_cfg.replica_lsn_wait_timeout_ms)).await?;
            // Re-authenticate at the newer LSN so a key revoked before `req_lsn` cannot read post-revocation data.
            tenant = authenticate_tenant(state, &rt, headers).await?;
        }
        Ok((start, tc, rt, tenant))
    }
    #[allow(clippy::too_many_arguments)]
    async fn finalize(state: &AppState, start: Instant, tc: TraceContext, rt: Arc<NodeRuntime>, mut tenant: TenantContext, is_write: bool, quota_cost: Option<u32>, allow_migrating_commit: bool) -> Result<Self, ApiError> {
        if is_write && rt.role != NodeRole::Primary { return Err(ApiError(DbError::ReadOnly)); }
        if is_write && tenant.role == ApiKeyRole::ReadOnly { return Err(ApiError(DbError::Forbidden(format!("principal '{}' is read-only", tenant.principal)))); }
        let _wgate = if is_write {
            let g = rt.sql.txn_manager().acquire_tenant_write_gate(tenant.tenant_id).await;
            match rt.sql.tenants().get_tenant_arc(&tenant.tenant_slug).await? { Some(m) => {
            if !matches!(m.status, TenantStatus::Active | TenantStatus::MigratingReadOnly) { return Err(ApiError(DbError::TenantSuspended(tenant.tenant_slug))); }
            tenant.migrating_read_only = m.status == TenantStatus::MigratingReadOnly; tenant.quota = m.quota.clone(); }
            None if !state.auth_cfg.auth_enabled && state.oidc.is_none() && tenant.tenant_slug == DEFAULT_TENANT_SLUG => {}
            None => return Err(ApiError(DbError::TenantNotFound(tenant.tenant_slug))), }
            if rt.role == NodeRole::Primary && state.is_primary_fenced(&rt) { return Err(ApiError(DbError::ServerBusy("primary node demoted/fenced — retry against new leader".into()))); }
            if tenant.migrating_read_only && !allow_migrating_commit { return Err(ApiError(DbError::ServerBusy(format!("tenant '{}' is migrating — retry shortly", tenant.tenant_slug)))); }
            Some(g) } else { None };
        let _quota = match quota_cost { Some(n) => Some(state.quotas.acquire_n(&tenant, is_write, n).inspect_err(|_| state.metrics.record_rate_limited(&tenant.tenant_slug))?), None => None };
        Ok(Self { start, tc, rt, tenant, is_write, _wgate, _quota })
    }
    async fn begin_ex(state: &AppState, headers: &HeaderMap, is_write: bool, quota_cost: Option<u32>, allow_migrating_commit: bool, min_wait_lsn: Option<Lsn>) -> Result<Self, ApiError> {
        let (start, tc, rt, tenant) = Self::prepare(state, headers, Some(is_write), min_wait_lsn).await?;
        Self::finalize(state, start, tc, rt, tenant, is_write, quota_cost, allow_migrating_commit).await
    }
    fn authz_fingerprint(&self) -> String {
        hash_req(&(&self.tenant.role, &self.tenant.rbac_roles, &self.tenant.grants))
    }
    async fn check_idem(&self, state: &AppState, headers: &HeaderMap, scope: &str, req_hash: &str) -> Result<Result<Option<(String, IdemLockGuard)>, Response>, ApiError> {
        let Some(raw) = header_str(headers, HDR_IDEMPOTENCY_KEY).filter(|s| !s.is_empty()) else { return Ok(Ok(None)); };
        let ik = format!("{scope}:{}:{raw}", hash_req(&self.tenant.principal));
        let eff_hash = format!("{req_hash}:{}", self.authz_fingerprint());
        let key = (self.tenant.tenant_id, ik.clone());
        let mut guard = IdemLockGuard { map: state.idem_locks.clone(), key: key.clone(), guard: None };
        let mu = state.idem_locks.entry(key).or_insert_with(|| Arc::new(AsyncMutex::new(()))).value().clone();
        guard.guard = Some(mu.lock_owned().await);
        if let Some((cached, lsn)) = self.rt.sql.txn_manager().lookup_idempotency_with_lsn(self.tenant.tenant_id, &ik).await? {
            let body = if let Ok(mut env) = serde_json::from_slice::<IdemEnvelope>(&cached) {
            if env.h != eff_hash { return Err(ApiError(DbError::SemanticError("Idempotency-Key reused with different request payload or privileges".into()))); }
            if let Some(o) = env.b.as_object_mut() { if o.contains_key("lsn") { o.insert("lsn".into(), serde_json::json!(lsn)); }
            if o.contains_key("commit_lsn") { o.insert("commit_lsn".into(), serde_json::json!(lsn)); }
            if let Some(a) = o.get_mut("results").and_then(|v| v.as_array_mut()) { for r in a { if let Some(ro) = r.as_object_mut() { ro.insert("lsn".into(), serde_json::json!(lsn)); } } }
            } Bytes::from(serde_json::to_vec(&env.b).unwrap_or_default()) } else { cached };
            let mut resp = Response::builder().status(StatusCode::OK).header("content-type", "application/json").header("x-idempotency-replayed", "true").body(Body::from(body)).unwrap();
            self.attach(&mut resp, lsn); return Ok(Err(resp)); } Ok(Ok(Some((ik, guard)))) }
    fn exec_ms(&self) -> f64 { self.start.elapsed().as_secs_f64() * 1000.0 } fn attach(&self, resp: &mut Response, lsn: Lsn) {
        attach_db_headers(resp, lsn, self.rt.role, self.exec_ms()); attach_durable_lsn_header(resp, self.rt.sql.storage().durable_lsn());
        self.tc.attach_response_headers(resp); } fn err_resp(&self, state: &AppState, span: &str, e: DbError) -> Response {
        state.otel.record_span_with(&self.tc, span, 2, false, || vec![("db.system".into(), "simpledb".into()), ("db.tenant".into(), self.tenant.tenant_slug.clone()), ("simpledb.node_role".into(), self.rt.role.to_string()), ("error.message".into(), e.to_string())]);
        let mut resp = ApiError(e).into_response(); self.tc.attach_response_headers(&mut resp); resp }
    fn finish_ok(&self, state: &AppState, (span, ep): (&str, &str), (db, sql_label): (&str, &str), (rows, lsn): (u64, Lsn), mut resp: Response) -> Response {
        let elapsed = self.start.elapsed(); let ms = elapsed.as_secs_f64() * 1000.0;
        state.metrics.record_query(&self.tenant.tenant_slug, self.is_write, rows, elapsed.as_micros() as u64);
        state.diagnostics.maybe_record_slow_query(&self.tenant.tenant_slug, db, ep, sql_label, ms, rows, self.is_write, lsn, self.rt.role);
        state.otel.record_span_with(&self.tc, span, 2, true, || vec![("db.system".into(), "simpledb".into()), ("db.tenant".into(), self.tenant.tenant_slug.clone()), ("db.name".into(), db.into()), ("db.lsn".into(), lsn.to_string()), ("simpledb.node_role".into(), self.rt.role.to_string())]);
        attach_db_headers(&mut resp, lsn, self.rt.role, ms); attach_durable_lsn_header(&mut resp, self.rt.sql.storage().durable_lsn());
        self.tc.attach_response_headers(&mut resp); resp } }
async fn authenticate_tenant(state: &AppState, rt: &NodeRuntime, headers: &HeaderMap) -> Result<TenantContext, ApiError> {
    authenticate_tenant_inner(state, rt, headers).await.map(|(ctx, _)| ctx)
}
async fn authenticate_tenant_inner(state: &AppState, rt: &NodeRuntime, headers: &HeaderMap) -> Result<(TenantContext, bool), ApiError> {
    let slug = extract_tenant_slug(headers);
    let tok = extract_bearer_token(headers);
    if let Some(verifier) = &state.oidc && let Some(raw) = tok && OidcVerifier::looks_like_jwt(raw) {
        let claims = verifier.verify_jwt(raw).await.map_err(|e| {
            state.diagnostics.record_audit("auth.oidc", "jwt", Some(slug.into()), slug, "denied", e.to_string());
            ApiError(e)
        })?;
        if !claims.is_admin {
            match claims.tenant.as_deref() {
                Some(claim_tenant) if claim_tenant != slug => {
                    let msg = format!("JWT tenant '{claim_tenant}' is not allowed to access tenant '{slug}'");
                    state.diagnostics.record_audit("auth.oidc", &claims.subject, Some(slug.into()), slug, "denied", &msg);
                    return Err(ApiError(DbError::Forbidden(msg)));
                }
                None if slug != DEFAULT_TENANT_SLUG => {
                    let msg = format!("JWT missing tenant claim cannot access non-default tenant '{slug}'");
                    state.diagnostics.record_audit("auth.oidc", &claims.subject, Some(slug.into()), slug, "denied", &msg);
                    return Err(ApiError(DbError::Forbidden(msg)));
                }
                _ => {}
            }
        }
        let mut roles = claims.roles;
        if claims.is_admin && !roles.iter().any(|r| r.eq_ignore_ascii_case("admin")) {
            roles.push("admin".into());
        }
        let ctx = rt.sql.tenants()
            .authenticate_jwt_principal(slug, claims.subject, roles, claims.grants, &verifier.config().default_role, !claims.has_explicit_authz_claims)
            .await
            .map_err(|e| {
                if matches!(e, DbError::Unauthorized(_) | DbError::Forbidden(_) | DbError::TenantSuspended(_)) {
                    state.diagnostics.record_audit("auth.oidc", "jwt", Some(slug.into()), slug, "denied", e.to_string());
                }
                ApiError(e)
            })?;
        return Ok((ctx, claims.is_admin));
    }
    let require_auth = state.auth_cfg.auth_enabled || state.oidc.is_some();
    let ctx = rt.sql.tenants().authenticate(slug, tok, require_auth).await.map_err(|e| {
        if matches!(e, DbError::Unauthorized(_) | DbError::Forbidden(_) | DbError::TenantSuspended(_)) {
            state.diagnostics.record_audit("auth.tenant", "client", Some(slug.into()), slug, "denied", e.to_string()); } ApiError(e) })?;
    Ok((ctx, false)) }
#[allow(clippy::too_many_arguments)] async fn start_node(
listener: TcpListener, cell_id: String, role: NodeRole, engine: Arc<dyn StorageEngine>, primary_storage: Option<Arc<PrimaryStorage>>,
storage_cfg: &StorageConfig, txn_cfg: TxnConfig, auth_cfg: AuthConfig, opts: ServerOptions,
follower_stop_tx: Option<watch::Sender<bool>>, preclaimed_ha: Option<(ClaimedLease, Arc<dyn LeaseBackend>)>,
shutdown_tx: watch::Sender<bool>, shutdown_rx: watch::Receiver<bool>, ) -> DbResult<RunningNode> {
    let tls_acceptor = opts.tls.as_ref().map(build_tls_acceptor).transpose()?;
    let (tls_enabled, rt, obs_cli, mut bg_handles) = (tls_acceptor.is_some(), build_node_runtime(cell_id.clone(), role, engine, primary_storage, storage_cfg, txn_cfg.clone()).await?, build_http_client(opts.client_tls.as_ref(), 4, 5)?, Vec::new());
    let audit = opts.audit_sink.and_then(|c| spawn_audit_sink(cell_id.clone(), c, obs_cli.clone(), shutdown_rx.clone())).map(|(h, j)| { bg_handles.push(j); h });
    let oidc = opts.oidc.filter(|c| c.enabled).map(|c| OidcVerifier::new(c, obs_cli.clone()));
    let otel = match opts.otel {
        Some(c) => { let (t, j) = OtelTracer::spawn_with_handle(c, obs_cli, shutdown_rx.clone()); if let Some(jh) = j { bg_handles.push(jh); } t }
        None => OtelTracer::disabled(format!("simpledb-{role}")), }; let (lease_shutdown_tx, lease_shutdown_rx) = watch::channel(false);
    let state = AppState {
        cell_id, runtime: Arc::new(RwLock::new(rt)), storage_cfg: storage_cfg.clone(), client_tls: opts.client_tls, auth_cfg, oidc, txn_cfg,
        quotas: QuotaEnforcer::new(), metrics: ServerMetrics::new(role), diagnostics: DiagnosticsStore::new_with_sink(opts.diagnostics, audit), otel,
        ha_term: Arc::new(AtomicU64::new(preclaimed_ha.as_ref().map_or(0, |(l, _)| l.record.term))), ha_demoted: Arc::new(AtomicBool::new(false)),
        migrations: Arc::new(DashMap::new()), active_migrations: Arc::new(dashmap::DashSet::new()), idem_locks: Arc::new(DashMap::new()),
        import_locks: Arc::new(DashMap::new()), import_jobs: Arc::new(DashMap::new()), dump_sessions: DumpSessionManager::new(),
        shutdown_rx: shutdown_rx.clone(), lease_shutdown_rx: lease_shutdown_rx.clone(), ha_lease_handle: Arc::new(AsyncMutex::new(None)), ha_lifecycle_lock: Arc::new(AsyncMutex::new(())), last_replica_auth_sync_ms: Arc::new(AtomicU64::new(0)), };
    bg_handles.push(spawn_dump_session_reaper(state.clone(), shutdown_rx.clone()));
    let addr = listener.local_addr().map_err(|e| DbError::Internal(format!("local_addr: {e}")))?;
    let bound_url = format!("{}://{addr}", if tls_enabled { "https" } else { "http" }); if let Some(ha) = opts.ha && ha.enabled {
        let adv = ha.advertise_url.clone().unwrap_or(bound_url); if role == NodeRole::Primary {
            let (claimed, coord) = preclaimed_ha.map_or((None, None), |(l, c)| (Some(l), Some(c)));
            *state.ha_lease_handle.lock().await = Some(spawn_primary_lease_loop_with_backend(state.clone(), ha, adv, claimed, coord, lease_shutdown_rx));
            } else if ha.auto_promote {
            bg_handles.push(spawn_standby_failover_loop(state.clone(), ha, adv, follower_stop_tx.unwrap_or_else(|| watch::channel(false).0), shutdown_rx.clone()));
            } }
    let join_handle = tokio::spawn(serve_axum_with_optional_tls(listener, build_router(state.clone()), tls_acceptor, shutdown_rx));
    Ok(RunningNode { addr, tls_enabled, state, shutdown_tx, lease_shutdown_tx, join_handle, bg_handles }) }
pub async fn start_primary_node(listen: SocketAddr, cell_id: impl Into<String>, storage_cfg: StorageConfig, txn_cfg: TxnConfig, auth_cfg: AuthConfig) -> DbResult<RunningNode> {
    start_primary_node_with_options(listen, cell_id, storage_cfg, txn_cfg, auth_cfg, ServerOptions::default()).await }
pub async fn start_primary_node_with_options(listen: SocketAddr, cell_id: impl Into<String>, storage_cfg: StorageConfig, txn_cfg: TxnConfig, auth_cfg: AuthConfig, opts: ServerOptions) -> DbResult<RunningNode> {
    let listener = TcpListener::bind(listen).await.map_err(|e| DbError::Internal(format!("bind {listen}: {e}")))?;
    let addr = listener.local_addr().map_err(|e| DbError::Internal(format!("local_addr: {e}")))?;
    let bound_url = format!("{}://{addr}", if opts.tls.is_some() { "https" } else { "http" });
    let (primary, preclaimed_ha) = if let Some(ref ha) = opts.ha && ha.enabled { let adv = ha.advertise_url.clone().unwrap_or(bound_url);
        let coord = build_lease_backend(&storage_cfg.coordinator, Some(&storage_cfg.object_store)).await?;
        if matches!(storage_cfg.coordinator, CoordinatorConfig::ObjectStore) && let Some(cur) = coord.read_lease().await?
        && cur.advertise_url.trim_end_matches('/') != adv.trim_end_matches('/')
        && let Ok(cli) = build_http_client(opts.client_tls.as_ref(), 2, 1) && probe_primary_alive(&cli, &cur.advertise_url).await {
            return Err(DbError::ServerBusy(format!("HA primary term {} is already active at {}", cur.term, cur.advertise_url))); }
        let ttl_ms = ha.lease_ttl_ms.max(600);
        let mut claimed = None; for _ in 0..8 {
            if let Some(l) = coord.try_claim_term_only(ha.node_id.clone(), adv.clone(), 0, ttl_ms).await? { claimed = Some(l); break; }
            tokio::time::sleep(Duration::from_millis(50)).await; }
        let mut lease = claimed.ok_or_else(|| DbError::ServerBusy("HA primary failed to acquire initial lease term — another leader is active".into()))?;
        let primary = match PrimaryStorage::open_with_lease_context(storage_cfg.clone(), lease.record.term, lease.backend_lease_id).await {
            Ok(p) => p, Err(e) => { let _ = coord.revoke_lease(&lease).await; return Err(e); } };
        lease.record.writer_epoch = primary.writer_epoch(); if !matches!(coord.publish_lease(&mut lease).await, Ok(true)) {
            let _ = coord.revoke_lease(&lease).await; primary.mark_fenced(); let _ = primary.graceful_shutdown().await;
            return Err(DbError::ServerBusy(format!("HA primary term {} preempted before publish", lease.record.term))); }
        if lease.backend_lease_id.is_some()
            && let Err(e) = primary.bind_lease_fence(coord.clone(), &lease, Duration::from_millis(ttl_ms).mul_f64(0.8)) {
            let _ = coord.revoke_lease(&lease).await;
            return Err(e);
        }
        (primary, Some((lease, coord))) } else { (PrimaryStorage::open(storage_cfg.clone()).await?, None) };
    let _ = primary.clear_orphan_pins(&["migration_", "pitr_clone_", DUMP_PIN_PREFIX]).await;
    let (tx, rx) = watch::channel(false);
    start_node(listener, cell_id.into(), NodeRole::Primary, primary.clone(), Some(primary), &storage_cfg, txn_cfg, auth_cfg, opts, None, preclaimed_ha, tx, rx).await
    }
pub async fn start_replica_node(listen: SocketAddr, cell_id: impl Into<String>, storage_cfg: StorageConfig, txn_cfg: TxnConfig, auth_cfg: AuthConfig, primary_url: Option<String>) -> DbResult<RunningNode> {
    start_replica_node_with_options(listen, cell_id, storage_cfg, txn_cfg, auth_cfg, primary_url, ServerOptions::default()).await }
pub async fn start_replica_node_with_options(listen: SocketAddr, cell_id: impl Into<String>, storage_cfg: StorageConfig, txn_cfg: TxnConfig, auth_cfg: AuthConfig, primary_url: Option<String>, opts: ServerOptions) -> DbResult<RunningNode> {
    let listener = TcpListener::bind(listen).await.map_err(|e| DbError::Internal(format!("bind {listen}: {e}")))?;
    let addr = listener.local_addr().map_err(|e| DbError::Internal(format!("local_addr: {e}")))?;
    let bound_url = format!("{}://{addr}", if opts.tls.is_some() { "https" } else { "http" });
    let ((tx, rx), (f_tx, f_rx)) = (watch::channel(false), watch::channel(false));
    { let (mut s_rx, stop_c) = (rx.clone(), f_tx.clone()); tokio::spawn(async move { while !*s_rx.borrow() { if s_rx.changed().await.is_err() { break; } } let _ = stop_c.send(true); }); }
    let replica = ReplicaStorage::open(storage_cfg.clone()).await?;
    if let Some(ref ha) = opts.ha && ha.enabled {
        let self_adv = ha.advertise_url.clone().unwrap_or(bound_url);
        spawn_ha_hybrid_follower(primary_url, self_adv, storage_cfg.clone(), replica.clone(), build_http_client(opts.client_tls.as_ref(), 4, 3)?, auth_cfg.admin_token.clone(), f_rx);
    } else if let Some(purl) = primary_url {
        spawn_hybrid_follower(purl, replica.clone(), build_http_client(opts.client_tls.as_ref(), 4, 3)?, auth_cfg.admin_token.clone(), f_rx);
    }
    start_node(listener, cell_id.into(), NodeRole::Replica, replica, None, &storage_cfg, txn_cfg, auth_cfg, opts, Some(f_tx), None, tx, rx).await
    }
pub fn build_router(state: AppState) -> Router { Router::new()
    .route("/v1/prepare", get(handle_list_prepared).post(handle_prepare)).route("/v1/prepare/{stmt_id}", delete(handle_deallocate_prepared))
    .route("/v1/execute", post(handle_execute_prepared))
    .route("/v1/auth/oidc/config", get(handle_auth_oidc_config)).route("/v1/auth/me", get(handle_auth_me))
    .route("/v1/sessions", post(open_sql_session)).route("/v1/sessions/{id}", delete(close_sql_session))
    .route("/v1/schema", get(handle_schema))
    .route("/v1/dump/sessions", post(handle_dump_session_create))
    .route("/v1/dump/sessions/{session_id}/scan", post(handle_dump_session_scan))
    .route("/v1/dump/sessions/{session_id}", delete(handle_dump_session_close))
    .route("/v1/tx/begin", post(handle_tx_begin)).route("/v1/tx/commit", post(handle_tx_commit)).route("/v1/tx/rollback", post(handle_tx_rollback))
    .route("/v1/health", get(handle_health)).route("/v1/ready", get(handle_health)).route("/v1/metrics", get(handle_metrics))
    .route("/v1/openapi.json", get(handle_openapi_json)).route("/v1/docs", get(handle_docs_html))
    .route("/ui", get(handle_ui_index)).route("/ui/", get(handle_ui_index)).route("/ui/{*path}", get(handle_ui_wildcard))
    .route("/v1/admin/tenants", get(handle_list_tenants).post(handle_create_tenant))
    .route("/v1/admin/tenants/{slug}", get(handle_get_tenant).patch(handle_update_tenant).delete(handle_delete_tenant))
    .route("/v1/admin/tenants/{slug}/keys", post(handle_issue_key)).route("/v1/admin/tenants/{slug}/keys/{key_id}", delete(handle_revoke_key))
    .route("/v1/admin/tenants/{slug}/roles", get(handle_list_roles).post(handle_upsert_role)).route("/v1/admin/tenants/{slug}/roles/{role_name}", delete(handle_delete_role))
    .route("/v1/admin/compact", post(handle_admin_compact))
    .route("/v1/admin/diagnostics/slow-queries", get(handle_diag_slow_queries)).route("/v1/admin/diagnostics/config", patch(handle_diag_update_config))
    .route("/v1/admin/diagnostics/locks", get(handle_diag_locks)).route("/v1/admin/diagnostics/deadlocks", get(handle_diag_deadlocks))
    .route("/v1/admin/diagnostics/txns", get(handle_diag_txns)).route("/v1/admin/diagnostics/txns/{tx_id}/kill", post(handle_diag_kill_txn))
    .route("/v1/admin/diagnostics/audit", get(handle_diag_audit)).route("/v1/admin/jobs/indexes", get(handle_admin_index_jobs))
    .route("/v1/admin/pitr/clone", post(handle_admin_pitr_clone))
    .route("/v1/admin/migrations", post(handle_admin_start_migration)).route("/v1/admin/migrations/{job_id}", get(handle_admin_get_migration))
    .route("/internal/events", get(handle_internal_events)).route("/internal/wal/{seq}", get(handle_internal_wal))
    .merge(Router::new()
        .route("/v1/query", post(handle_query))
        .route("/v1/query/batch", post(handle_query_batch))
        .route("/v1/query/stream", post(handle_query_stream))
        .route("/v1/tx/batch", post(handle_tx_batch))
        .layer(axum::extract::DefaultBodyLimit::max(16 * 1024 * 1024))
        // Axum clones route state on each call. Keep one copy of storage,
        // TLS and auth configuration for the SQL request paths.
        .with_state(Arc::new(state.clone())))
    .merge(Router::new().route("/internal/tenant/import", post(handle_internal_tenant_import)).layer(axum::extract::DefaultBodyLimit::max(32 * 1024 * 1024)))
    .layer(CompressionLayer::new().compress_when(SizeAbove::new(4096))).layer(RequestDecompressionLayer::new()).layer(CorsLayer::permissive()).with_state(state)
    }
fn validate_tx_token(state: &AppState, rt: &NodeRuntime, raw: &str) -> Result<TxId, ApiError> { let tok = TxToken::decode(raw)?;
    if tok.cell_id != state.cell_id { return Err(ApiError(DbError::TransactionNotFound(format!("transaction token belongs to cell '{}', not '{}'", tok.cell_id, state.cell_id)))); }
    let cur_epoch = rt.sql.storage().writer_epoch(); if rt.role == NodeRole::Primary && tok.writer_epoch != cur_epoch {
        return Err(ApiError(DbError::TransactionNotFound(format!("transaction token from stale writer_epoch {} (current {}); primary failover occurred — retry transaction", tok.writer_epoch, cur_epoch))));
        } Ok(tok.tx_id) }
async fn open_sql_session(State(state): State<AppState>, headers: HeaderMap) -> Result<Response,ApiError> {
    let tr = TenantReq::begin(&state, &headers, true, Some(1)).await?;
    let id = tr.rt.sql.sessions.open(&tr.tenant)?;
    Ok(Json(serde_json::json!({ "session_id": id })).into_response())
}
async fn close_sql_session(State(state): State<AppState>, headers: HeaderMap, Path(id): Path<Uuid>) -> Result<Response,ApiError> {
    let tr = TenantReq::begin(&state, &headers, true, Some(1)).await?;
    tr.rt.sql.sessions.close(&tr.tenant,id)?;
    Ok(StatusCode::NO_CONTENT.into_response())
}
fn sql_session_header(headers: &HeaderMap) -> Result<Option<Uuid>,ApiError> {
    header_str(headers,"x-db-session-id").map(|s| Uuid::parse_str(s).map_err(|_| ApiError(DbError::SemanticError("invalid SQL session ID".into())))).transpose()
}
fn parse_query_opts(state: &AppState, rt: &NodeRuntime, headers: &HeaderMap, req: &QueryRequest, idempotency_key: Option<String>, require_read_only: bool) -> Result<QueryRequestOpts, ApiError> {
    let tx_id = match req.tx_id.as_deref().or_else(|| header_str(headers, HDR_TX_ID)) { Some(r) if !r.is_empty() => Some(validate_tx_token(state, rt, r)?), _ => None };
    Ok(QueryRequestOpts {
        session_id: sql_session_header(headers)?,
        database: extract_database(headers, req.database.as_deref()), tx_id, durability: extract_durability(headers, req.durability),
        min_lsn: req.min_lsn.or_else(|| extract_u64_header(headers, HDR_MIN_LSN)), as_of_lsn: req.as_of_lsn.or_else(|| extract_u64_header(headers, HDR_AS_OF_LSN)), idempotency_key,
        timeout_ms: req.timeout_ms.or_else(|| extract_u64_header(headers, HDR_TIMEOUT_MS)),
        require_read_only,
        }) }
fn resolve_wait_lsn(headers: &HeaderMap, req_min: Option<Lsn>, req_as_of: Option<Lsn>) -> Option<Lsn> {
    req_min.or_else(|| extract_u64_header(headers, HDR_MIN_LSN))
        .into_iter()
        .chain(req_as_of.or_else(|| extract_u64_header(headers, HDR_AS_OF_LSN)))
        .max()
}
async fn begin_sql_req(state: &AppState, headers: &HeaderMap, sql: &str, wait_lsn: Option<Lsn>) -> Result<(TenantReq, StatementKind), ApiError> {
    let base_kind = classify_sql(sql);
    if base_kind == StatementKind::Prepared {
        let (start, tc, rt, tenant) = TenantReq::prepare(state, headers, None, wait_lsn).await?;
        let resolved_kind = rt.sql.resolve_sql_exec_kind(&tenant, sql);
        let is_write = matches!(resolved_kind, StatementKind::Write | StatementKind::Ddl);
        Ok((TenantReq::finalize(state, start, tc, rt, tenant, is_write, Some(1), false).await?, resolved_kind))
    } else {
        let is_write = matches!(base_kind, StatementKind::Write | StatementKind::Ddl);
        Ok((TenantReq::begin_with_lsn(state, headers, is_write, Some(1), wait_lsn).await?, base_kind))
    }
}
type QueryIdemFmt = (String, Box<dyn FnOnce(&simpledb_sql::ExecutionOutput) -> Bytes + Send>);
fn make_query_idem_fmt(scoped_ik: Option<String>, role: NodeRole, req_hash: Option<String>) -> Option<QueryIdemFmt> {
    let hc = req_hash.unwrap_or_default();
    scoped_ik.map(|k| (k, Box::new(move |out: &simpledb_sql::ExecutionOutput| {
        wrap_idem(&hc, &serde_json::to_value(QueryResponse::from_output(out.clone(), role, 0.0)).unwrap_or_default())
    }) as Box<dyn FnOnce(&simpledb_sql::ExecutionOutput) -> Bytes + Send>))
}
fn tenant_summary(rt: &NodeRuntime, m: &simpledb_catalog::TenantMeta) -> TenantSummary {
    TenantSummary::from_meta(m, rt.sql.tenants().approx_storage_bytes(m.tenant_id))
}
const MAX_BATCH_STATEMENTS: usize = 4096;
async fn handle_query(State(state): State<Arc<AppState>>, headers: HeaderMap, Json(req): Json<QueryRequest>) -> Result<Response, ApiError> {
    let wait_lsn = resolve_wait_lsn(&headers, req.min_lsn, req.as_of_lsn);
    let (mut tr, stmt_kind) = begin_sql_req(&state, &headers, &req.sql, wait_lsn).await?;
    let is_write = matches!(stmt_kind, StatementKind::Write | StatementKind::Ddl);
    let mut opts = parse_query_opts(&state, &tr.rt, &headers, &req, None, !tr.is_write)?;
    let (db, async_ddl) = (opts.database.clone(), header_str(&headers, "x-db-async-ddl").is_some_and(|v| v.eq_ignore_ascii_case("true") || v == "1"));
    let has_idem = header_str(&headers, HDR_IDEMPOTENCY_KEY).is_some_and(|s| !s.is_empty());
    let req_hash = (is_write && opts.tx_id.is_none() && has_idem).then(|| hash_req(&(&req.sql, &req.params, &db, async_ddl)));
    let idem_eff_hash = req_hash.as_deref().map(|h| format!("{h}:{}", tr.authz_fingerprint()));
    let (scoped_ik, _ig) = if is_write && opts.tx_id.is_none() {
        match tr.check_idem(&state, &headers, "query", req_hash.as_deref().unwrap_or("")).await? {
            Ok(Some((ik, g))) => (Some(ik), Some(g)), Ok(None) => (None, None), Err(replay) => return Ok(replay),
        }
    } else { (None, None) };
    opts.idempotency_key = scoped_ik.clone();
    let exec_res = if stmt_kind == StatementKind::Ddl && opts.tx_id.is_none() && opts.as_of_lsn.is_none() && tr.rt.sql.is_create_index_sql(&req.sql) {
        drop(tr._wgate.take());
        let idem_fmt = make_query_idem_fmt(scoped_ik, tr.rt.role, idem_eff_hash);
        tr.rt.sql.execute_create_index_online_with_idem(&tr.tenant, &db, &req.sql, async_ddl, idem_fmt).await
        } else if is_write && opts.tx_id.is_none() && scoped_ik.is_some() {
        let idem_fmt = make_query_idem_fmt(scoped_ik, tr.rt.role, idem_eff_hash);
        tr.rt.sql.execute_with_idem(&tr.tenant, opts, &req.sql, &req.params, idem_fmt).await
        } else { tr.rt.sql.execute(&tr.tenant, opts, &req.sql, &req.params).await };
    let out = match exec_res { Ok(o) => o, Err(e) => return Ok(tr.err_resp(&state, "simpledb.query", e)) };
    if out.executed_ddl || stmt_kind == StatementKind::Ddl { state.diagnostics.record_audit("ddl.execute", &tr.tenant.principal, Some(tr.tenant.tenant_slug.clone()), &db, "ok", &req.sql); }
    let (rows, lsn, ms) = (out.rows.len() as u64, out.lsn, tr.exec_ms());
    Ok(tr.finish_ok(&state, ("simpledb.query", "/v1/query"), (&db, &req.sql), (rows, lsn), Json(QueryResponse::from_output(out, tr.rt.role, ms)).into_response()))
    }
async fn handle_query_batch(State(state): State<Arc<AppState>>, headers: HeaderMap, Json(req): Json<QueryBatchRequest>) -> Result<Response, ApiError> {
    if req.queries.len() > MAX_BATCH_STATEMENTS {
        return Err(ApiError(DbError::QueryLimitExceeded(format!("query batch exceeds maximum statement limit ({MAX_BATCH_STATEMENTS})"))));
    }
    let has_prepared = req.queries.iter().any(|q| classify_sql(&q.sql) == StatementKind::Prepared);
    let static_write = req.queries.iter().any(|q| matches!(classify_sql(&q.sql), StatementKind::Write | StatementKind::Ddl));
    let as_of = req.as_of_lsn.or_else(|| extract_u64_header(&headers, HDR_AS_OF_LSN));
    let min_req = req.min_lsn.or_else(|| extract_u64_header(&headers, HDR_MIN_LSN)).into_iter().chain(as_of).max();
    let quota_cost = Some(req.queries.len().max(1) as u32);
    let tr = if has_prepared && !static_write {
        let (start, tc, rt, tenant) = TenantReq::prepare(&state, &headers, None, min_req).await?;
        let sqls: Vec<&str> = req.queries.iter().map(|q| q.sql.as_str()).collect();
        let has_write = rt.sql.resolve_batch_has_write(&tenant, &sqls);
        TenantReq::finalize(&state, start, tc, rt, tenant, has_write, quota_cost, false).await?
    } else {
        TenantReq::begin_with_lsn(&state, &headers, static_write, quota_cost, min_req).await?
    };
    let (mut db, dur) = (extract_database(&headers, req.database.as_deref()), extract_durability(&headers, req.durability));
    if let Some(m) = min_req { tr.rt.sql.storage().wait_for_lsn(m, Duration::from_millis(state.storage_cfg.replica_lsn_wait_timeout_ms)).await?; }
    let (mut results, mut lsn, mut rows) = (Vec::with_capacity(req.queries.len()), as_of.unwrap_or(0), 0u64);
    let timeout_ms = extract_u64_header(&headers, HDR_TIMEOUT_MS);
    let max_ms = tr.tenant.quota.max_query_timeout_ms.max(1);
    let batch_timeout = Duration::from_millis(timeout_ms.filter(|&m| m > 0).map_or(max_ms, |m| m.min(max_ms)));
    let batch_deadline = Instant::now() + batch_timeout;
    let batch_qos = simpledb_sql::QueryQos::new(&tr.tenant, batch_timeout, tr.rt.sql.tenant_mem_counter(tr.tenant.tenant_id));
    for q in req.queries {
        let rem_ms = batch_deadline.saturating_duration_since(Instant::now()).as_millis() as u64;
        if rem_ms == 0 {
            return Ok(tr.err_resp(&state, "simpledb.query_batch", DbError::QueryLimitExceeded("query execution timeout exceeded".into())));
        }
        let out = match tr.rt.sql.execute(&tr.tenant, QueryRequestOpts { session_id: sql_session_header(&headers)?, database: db.clone(), tx_id: None, durability: dur, min_lsn: min_req, as_of_lsn: as_of, idempotency_key: None, timeout_ms: Some(rem_ms), require_read_only: !tr.is_write }, &q.sql, &q.params).await {
            Ok(o) => o, Err(e) => return Ok(tr.err_resp(&state, "simpledb.query_batch", e)), };
        let out_bytes: u64 = out.rows.iter().map(|r| simpledb_sql::qos::approx_row_bytes(r)).sum::<u64>().saturating_add(64);
        if let Err(e) = batch_qos.try_alloc(out_bytes) { return Ok(tr.err_resp(&state, "simpledb.query_batch", e)); }
        if out.executed_ddl { state.diagnostics.record_audit("ddl.execute", &tr.tenant.principal, Some(tr.tenant.tenant_slug.clone()), &db, "ok", &q.sql); }
        if let Some(ref ndb) = out.new_database { db = ndb.clone(); }
        lsn = lsn.max(out.lsn); rows += out.rows.len() as u64; results.push(QueryResponse::from_output(out, tr.rt.role, 0.0)); }
    if results.is_empty() {
        lsn = as_of.unwrap_or_else(|| tr.rt.sql.storage().visible_lsn());
        if let Err(e) = tr.rt.sql.storage().ensure_external_read_durable(lsn).await { return Ok(tr.err_resp(&state, "simpledb.query_batch", e)); }
    }
    let (lbl, ms) = (format!("<batch {} queries>", results.len()), tr.exec_ms());
    Ok(tr.finish_ok(&state, ("simpledb.query_batch", "/v1/query/batch"), (&db, &lbl), (rows, lsn), Json(QueryBatchResponse { results, lsn, node_role: tr.rt.role, duration_ms: ms }).into_response()))
    }
async fn handle_query_stream(State(state): State<Arc<AppState>>, headers: HeaderMap, Json(req): Json<QueryRequest>) -> Result<Response, ApiError> {
    let wait_lsn = resolve_wait_lsn(&headers, req.min_lsn, req.as_of_lsn);
    let (mut tr, stmt_kind) = begin_sql_req(&state, &headers, &req.sql, wait_lsn).await?;
    let opts = parse_query_opts(&state, &tr.rt, &headers, &req, None, !tr.is_write)?; let db = opts.database.clone();
    let out = match tr.rt.sql.execute(&tr.tenant, opts, &req.sql, &req.params).await { Ok(o) => o, Err(e) => return Ok(tr.err_resp(&state, "simpledb.query_stream", e)) };
    if out.executed_ddl || stmt_kind == StatementKind::Ddl { state.diagnostics.record_audit("ddl.execute", &tr.tenant.principal, Some(tr.tenant.tenant_slug.clone()), &db, "ok", &req.sql); }
    let (rc, lsn, rows) = (out.rows.len() as u64, out.lsn, out.rows);
    let mut hdr = serde_json::to_vec(&serde_json::json!({ "columns": out.columns, "lsn": lsn, "node_role": tr.rt.role, "rows_affected": out.rows_affected })).unwrap_or_default();
    hdr.push(b'\n');
    // Charge working-memory QoS for the materialized stream buffer and hold it until the stream drains or disconnects.
    let rows_bytes = rows.iter().map(|r| simpledb_sql::qos::approx_row_bytes(r)).sum::<u64>().saturating_add(hdr.len() as u64);
    let stream_qos = simpledb_sql::QueryQos::new(&tr.tenant, Duration::from_secs(0), tr.rt.sql.tenant_mem_counter(tr.tenant.tenant_id));
    if let Err(e) = stream_qos.try_alloc(rows_bytes) {
        return Ok(tr.err_resp(&state, "simpledb.query_stream", e));
    }
    // Move the concurrency guard and working-memory QoS guard into the response stream until the client drains or disconnects.
    let hold_quota = tr._quota.take();
    let stream = futures::StreamExt::fuse(futures::stream::unfold(
        (Some(Bytes::from(hdr)), rows, 0usize, hold_quota, stream_qos),
        |(mut first_hdr, rows, off, hold, sqos)| async move {
            if let Some(h) = first_hdr.take() {
                return Some((Ok::<Bytes, std::io::Error>(h), (None, rows, off, hold, sqos)));
            }
            if off >= rows.len() {
                drop((hold, sqos));
                return None;
            }
            let end = (off + 64).min(rows.len());
            let mut chunk = Vec::with_capacity((end - off) * 64);
            for r in &rows[off..end] { let _ = serde_json::to_writer(&mut chunk, r); chunk.push(b'\n'); }
            Some((Ok(Bytes::from(chunk)), (None, rows, end, hold, sqos)))
        },
    ));
    Ok(tr.finish_ok(&state, ("simpledb.query_stream", "/v1/query/stream"), (&db, &req.sql), (rc, lsn), Response::builder().status(StatusCode::OK).header("content-type", "application/x-ndjson").body(Body::from_stream(stream)).unwrap()))
    }
async fn handle_tx_begin(State(state): State<AppState>, headers: HeaderMap, body: Option<Json<BeginTxRequest>>) -> Result<Response, ApiError> {
    let req = body.map(|b| b.0).unwrap_or_default(); let req_ro = req.read_only.unwrap_or(false);
    let tr = TenantReq::begin_with_lsn(&state, &headers, !req_ro, Some(1), extract_u64_header(&headers, HDR_MIN_LSN)).await?;
    let (tok, read_lsn) = tr.rt.sql.txn_manager().begin(&tr.tenant, req.isolation.unwrap_or(IsolationLevel::RepeatableRead), req_ro || tr.tenant.is_read_only())?;
    let mut resp = Json(BeginTxResponse { tx_id: tok.encode(), read_lsn, expires_in_secs: state.txn_cfg.interactive_tx_idle_ttl_secs, node_role: tr.rt.role }).into_response();
    tr.attach(&mut resp, read_lsn); Ok(resp) }
async fn handle_tx_commit(State(state): State<AppState>, headers: HeaderMap, body: Option<Json<CommitTxRequest>>) -> Result<Response, ApiError> {
    let req = body.map(|b| b.0).unwrap_or_default();
    let raw_tx = req.tx_id.as_deref().or_else(|| header_str(&headers, HDR_TX_ID)).ok_or_else(|| ApiError(DbError::TransactionNotFound("missing tx_id".into())))?;
    let tok = TxToken::decode(raw_tx)?;
    let (start, tc, rt, tenant) = TenantReq::prepare(&state, &headers, None, None).await?;
    let cur_epoch = rt.sql.storage().writer_epoch();
    let tx_ro = if tok.cell_id != state.cell_id || (rt.role == NodeRole::Primary && tok.writer_epoch != cur_epoch) { false } else {
        rt.sql.txn_manager().is_tx_read_only(tenant.tenant_id, tok.tx_id).await.unwrap_or(false)
    };
    let tr = TenantReq::finalize(&state, start, tc, rt, tenant, !tx_ro, Some(1), true).await?; let req_hash = hash_req(&raw_tx);
    let idem_eff_hash = format!("{req_hash}:{}", tr.authz_fingerprint());
    let (scoped_ik, _ig) = if !tx_ro && tr.tenant.role != simpledb_common::ApiKeyRole::ReadOnly {
        match tr.check_idem(&state, &headers, "tx_commit", &req_hash).await? {
            Ok(Some((ik, g))) => (Some(ik), Some(g)), Ok(None) => (None, None), Err(replay) => return Ok(replay), } } else { (None, None) };
    let tx_id = validate_tx_token(&state, &tr.rt, raw_tx)?;
    let preview = serde_json::to_value(CommitTxResponse { commit_lsn: 0, duration_ms: 0.0 }).unwrap_or_default();
    let lsn = tr.rt.sql.txn_manager().commit(tr.tenant.tenant_id, tx_id, extract_durability(&headers, req.durability), scoped_ik.map(|k| (k, wrap_idem(&idem_eff_hash, &preview)))).await?;
    let mut resp = Json(CommitTxResponse { commit_lsn: lsn, duration_ms: tr.exec_ms() }).into_response();
    tr.attach(&mut resp, lsn); Ok(resp) }
async fn handle_tx_rollback(State(state): State<AppState>, headers: HeaderMap, body: Option<Json<RollbackTxRequest>>) -> Result<Json<RollbackTxResponse>, ApiError> {
    let rt = state.current_runtime();
    let (tenant, req) = (authenticate_tenant(&state, &rt, &headers).await?, body.map(|b| b.0).unwrap_or_default());
    let raw_tx = req.tx_id.as_deref().or_else(|| header_str(&headers, HDR_TX_ID)).ok_or_else(|| ApiError(DbError::TransactionNotFound("missing tx_id".into())))?;
    rt.sql.txn_manager().rollback(tenant.tenant_id, validate_tx_token(&state, &rt, raw_tx)?).await?;
    Ok(Json(RollbackTxResponse { rolled_back: true })) }
async fn handle_tx_batch(State(state): State<Arc<AppState>>, headers: HeaderMap, Json(req): Json<BatchTxRequest>) -> Result<Response, ApiError> {
    if req.statements.len() > MAX_BATCH_STATEMENTS {
        return Err(ApiError(DbError::QueryLimitExceeded(format!("transaction batch exceeds maximum statement limit ({MAX_BATCH_STATEMENTS})"))));
    }
    let tr = TenantReq::begin_with_lsn(&state, &headers, true, Some(req.statements.len().max(1) as u32), extract_u64_header(&headers, HDR_MIN_LSN)).await?;
    let db = extract_database(&headers, req.database.as_deref());
    let req_hash = header_str(&headers, HDR_IDEMPOTENCY_KEY).filter(|s| !s.is_empty()).map(|_| hash_req(&(&req, &db)));
    let idem_eff_hash = req_hash.as_deref().map(|h| format!("{h}:{}", tr.authz_fingerprint()));
    let (scoped_ik, _ig) = match tr.check_idem(&state, &headers, "tx_batch", req_hash.as_deref().unwrap_or("")).await? {
        Ok(Some((ik, g))) => (Some(ik), Some(g)), Ok(None) => (None, None), Err(replay) => return Ok(replay), };
    let stmt_sqls: Vec<String> = req.statements.iter().map(|s| s.sql.clone()).collect();
    let (n_stmts, role, hc) = (req.statements.len(), tr.rt.role, idem_eff_hash.unwrap_or_default());
    let stmts: Vec<_> = req.statements.into_iter().map(|s| (s.sql, s.params)).collect();
    let idem_fmt = scoped_ik.map(|k| (k, Box::new(move |outs: &[simpledb_sql::ExecutionOutput], lsn: Lsn| {
        let results = outs.iter().cloned().map(|mut o| { o.lsn = lsn; QueryResponse::from_output(o, role, 0.0) }).collect();
        wrap_idem(&hc, &serde_json::to_value(BatchTxResponse { results, commit_lsn: lsn, duration_ms: 0.0 }).unwrap_or_default())
        }) as Box<dyn FnOnce(&[simpledb_sql::ExecutionOutput], Lsn) -> Bytes + Send>));
    let timeout_ms = extract_u64_header(&headers, HDR_TIMEOUT_MS);
    let (outs, lsn) = match tr.rt.sql.execute_batch_tx_with_idem_timeout(&tr.tenant, &db, req.isolation.unwrap_or(IsolationLevel::RepeatableRead), extract_durability(&headers, req.durability), stmts, timeout_ms, idem_fmt).await {
        Ok(r) => r, Err(e) => return Ok(tr.err_resp(&state, "simpledb.tx_batch", e)), };
    for (o, ssql) in outs.iter().zip(stmt_sqls.iter()) {
        if o.executed_ddl { state.diagnostics.record_audit("ddl.execute", &tr.tenant.principal, Some(tr.tenant.tenant_slug.clone()), &db, "ok", ssql); }
    }
    let (rows, ms) = (outs.iter().map(|o| o.rows.len() as u64).sum(), tr.exec_ms());
    let results = outs.into_iter().map(|mut o| { o.lsn = lsn; QueryResponse::from_output(o, role, ms) }).collect();
    Ok(tr.finish_ok(&state, ("simpledb.tx_batch", "/v1/tx/batch"), (&db, &format!("<tx_batch {n_stmts} stmts>")), (rows, lsn), Json(BatchTxResponse { results, commit_lsn: lsn, duration_ms: ms }).into_response()))
    }
#[derive(Deserialize, Default)]
struct SchemaQuery { #[serde(default)] database: Option<String>, #[serde(default)] as_of_lsn: Option<Lsn>, #[serde(default)] min_lsn: Option<Lsn>, #[serde(default)] tx_id: Option<String> }
async fn handle_schema(State(state): State<AppState>, headers: HeaderMap, Query(q): Query<SchemaQuery>) -> Result<Response, ApiError> {
    let (db, as_of, min_lsn) = (extract_database(&headers, q.database.as_deref()), q.as_of_lsn.or_else(|| extract_u64_header(&headers, HDR_AS_OF_LSN)), q.min_lsn.or_else(|| extract_u64_header(&headers, HDR_MIN_LSN)));
    let wait_lsn = [min_lsn, as_of].into_iter().flatten().max();
    let tr = TenantReq::begin_with_lsn(&state, &headers, false, Some(1), wait_lsn).await?;
    if let Some(m) = wait_lsn && m > tr.rt.sql.storage().visible_lsn()
    && let Err(e) = tr.rt.sql.storage().wait_for_lsn(m, Duration::from_millis(state.storage_cfg.replica_lsn_wait_timeout_ms)).await {
        return Ok(tr.err_resp(&state, "simpledb.schema", e)); }
    let tx_id = if as_of.is_some() { None } else { match q.tx_id.as_deref().or_else(|| header_str(&headers, HDR_TX_ID)) { Some(r) if !r.is_empty() => Some(validate_tx_token(&state, &tr.rt, r)?), _ => None } };
    let (catalog, tid) = (tr.rt.sql.catalog(), tr.tenant.tenant_id); let load_res: DbResult<SchemaResponse> = async {
        if let Some(a) = as_of {
            let min_gc = tr.rt.sql.storage().min_retained_gc_ts();
            if a < min_gc { return Err(DbError::Storage(format!("as_of_lsn {a} precedes compacted GC watermark {min_gc} (historical MVCC versions were pruned)"))); }
        }
        struct SchemaTxGuard(OwnedMutexGuard<simpledb_txn::Transaction>);
        impl Drop for SchemaTxGuard {
            fn drop(&mut self) { self.0.clear_statement_snapshot(); self.0.touch(); }
        }
        let tx_guard = match tx_id {
            Some(id) => {
                let mut g = tr.rt.sql.txn_manager().lock_tx(tid, id).await?;
                g.begin_statement_snapshot(tr.rt.sql.storage());
                Some(SchemaTxGuard(g))
            }
            None => None,
        };
        let read_snap = (as_of.is_none() && tx_guard.is_none()).then(|| tr.rt.sql.txn_manager().pin_read_snapshot());
        let (lsn, read_at) = match (as_of, &tx_guard, &read_snap) {
            (Some(a), _, _) => (a, Some(a)),
            (None, Some(tg), _) => (tg.0.effective_read_ts(tr.rt.sql.storage()), None),
            (None, None, Some(rs)) => (rs.read_ts(), Some(rs.read_ts())),
            (None, None, None) => { let v = tr.rt.sql.storage().visible_lsn(); (v, Some(v)) }
        };
        let tx_ref = tx_guard.as_ref().map(|g| &*g.0);
        let cat_res = tokio::try_join!(catalog.list_databases_at(tid, tx_ref, read_at), catalog.list_tables_at(tid, &db, tx_ref, read_at), catalog.list_views_at(tid, &db, tx_ref, read_at), catalog.list_triggers_at(tid, &db, tx_ref, read_at));
        drop(tx_guard);
        drop(read_snap);
        let (raw_dbs, raw_tables, raw_views, raw_triggers) = cat_res?;
        if let Some(a) = as_of {
            let post_gc = tr.rt.sql.storage().min_retained_gc_ts();
            if a < post_gc { return Err(DbError::Storage(format!("as_of_lsn {a} precedes compacted GC watermark {post_gc} (historical MVCC versions were pruned)"))); }
        }
        Ok(SchemaResponse {
            tenant: tr.tenant.tenant_slug.clone(), current_database: db.clone(),
            databases: raw_dbs.into_iter().filter(|d| tr.tenant.can_see_database(&d.name)).map(|d| d.name).collect(),
            tables: raw_tables.iter().filter(|t| tr.tenant.can_see_table(&db, &t.name)).map(TableSchemaSummary::from_schema).collect(),
            views: raw_views.iter().filter(|v| tr.tenant.can_see_table(&db, &v.name)).map(ViewSchemaSummary::from_schema).collect(),
            triggers: raw_triggers.iter().filter(|t| tr.tenant.can_see_table(&db, &t.table_name)).map(TriggerSchemaSummary::from_schema).collect(),
            lsn, as_of_lsn: as_of, node_role: tr.rt.role, })
        }.await; let payload = match load_res { Ok(v) => v, Err(e) => return Ok(tr.err_resp(&state, "simpledb.schema", e)) };
    if let Err(e) = tr.rt.sql.storage().ensure_external_read_durable(payload.lsn).await { return Ok(tr.err_resp(&state, "simpledb.schema", e)); }
    let (count, lsn) = ((payload.tables.len() + payload.views.len()) as u64, payload.lsn);
    Ok(tr.finish_ok(&state, ("simpledb.schema", "/v1/schema"), (&db, "GET /v1/schema"), (count, lsn), Json(payload).into_response())) }
async fn handle_dump_session_create(State(state): State<AppState>, headers: HeaderMap, body: Option<Json<CreateDumpSessionRequest>>) -> Result<Response, ApiError> {
    let req = body.map(|b| b.0).unwrap_or_default();
    let tr = TenantReq::begin(&state, &headers, false, Some(1)).await?;
    let db = extract_database(&headers, req.database.as_deref());
    let as_of = req.as_of_lsn.or_else(|| extract_u64_header(&headers, HDR_AS_OF_LSN));
    let created = match state.dump_sessions.create_session(&tr.rt, &tr.tenant, db.clone(), as_of, req.ttl_secs).await {
        Ok(c) => c,
        Err(e) => return Ok(tr.err_resp(&state, "simpledb.dump_create", e)),
    };
    let (objs, lsn) = ((created.tables.len() + created.views.len()) as u64, created.as_of_lsn);
    Ok(tr.finish_ok(&state, ("simpledb.dump_create", "/v1/dump/sessions"), (&db, "POST /v1/dump/sessions"), (objs, lsn), (StatusCode::CREATED, Json(created)).into_response()))
}
async fn handle_dump_session_scan(State(state): State<AppState>, headers: HeaderMap, Path(session_id): Path<String>, Json(req): Json<DumpScanRequest>) -> Result<Response, ApiError> {
    let tr = TenantReq::begin(&state, &headers, false, Some(1)).await?;
    let tbl_lbl = format!("DUMP SCAN {}", req.table);
    let out = match state.dump_sessions.scan_batch(&tr.rt, &tr.tenant, &session_id, &req).await {
        Ok(o) => o,
        Err(e) => return Ok(tr.err_resp(&state, "simpledb.dump_scan", e)),
    };
    let resp = Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "application/json")
        .body(Body::from(out.body))
        .unwrap();
    Ok(tr.finish_ok(&state, ("simpledb.dump_scan", "/v1/dump/sessions/:id/scan"), (&out.database, &tbl_lbl), (out.row_count, out.as_of_lsn), resp))
}
async fn handle_dump_session_close(State(state): State<AppState>, headers: HeaderMap, Path(session_id): Path<String>) -> Result<Response, ApiError> {
    let tr = TenantReq::begin(&state, &headers, false, None).await?;
    let closed = match state.dump_sessions.close_session(&tr.rt, &tr.tenant, &session_id).await {
        Ok(c) => c,
        Err(e) => return Ok(tr.err_resp(&state, "simpledb.dump_close", e)),
    };
    let mut resp = Json(serde_json::json!({ "closed": true, "was_active": closed, "session_id": session_id })).into_response();
    tr.attach(&mut resp, tr.rt.sql.storage().visible_lsn());
    Ok(resp)
}
async fn handle_health(State(s): State<AppState>) -> (StatusCode, Json<HealthResponse>) { let rt = s.current_runtime();
    let fenced = rt.role == NodeRole::Primary && s.is_primary_fenced(&rt);
    (if fenced { StatusCode::SERVICE_UNAVAILABLE } else { StatusCode::OK }, Json(HealthResponse {
        status: if fenced { "fenced" } else { "ok" }.into(), role: rt.role, cell_id: s.cell_id.clone(),
        visible_lsn: rt.sql.storage().visible_lsn(), writer_epoch: rt.sql.storage().writer_epoch(), active_txns: rt.sql.txn_manager().active_txn_count(),
        })) }
async fn handle_metrics(State(s): State<AppState>) -> Response { let rt = s.current_runtime();
    let body = s.metrics.render_prometheus(rt.role, &rt.sql.storage().metrics_snapshot(), rt.sql.txn_manager().active_txn_count(), rt.sql.tenants(), rt.sql.txn_manager().lock_manager(), &s.diagnostics, &rt.sql).await;
    Response::builder().status(StatusCode::OK).header("content-type", "text/plain; version=0.0.4; charset=utf-8").body(Body::from(body)).unwrap()
    }
#[derive(Deserialize, Default)] struct LimitQuery { #[serde(default)] limit: Option<usize> }
#[derive(Deserialize)] struct UpdateDiagConfigRequest { slow_query_threshold_ms: u64 }
async fn handle_internal_events(State(s): State<AppState>, AdminRt(rt): AdminRt) -> Result<Response, ApiError> {
    Ok(replication_sse_stream(rt.primary_storage.clone().ok_or(ApiError(DbError::ReadOnly))?, s.shutdown_rx.clone()).into_response()) }
async fn handle_internal_wal(AdminRt(rt): AdminRt, Path(seq): Path<u64>) -> Result<Response, ApiError> {
    Ok(match rt.primary_storage.as_ref().ok_or(ApiError(DbError::ReadOnly))?.get_wal_from_ring(seq) {
        Some(b) => Response::builder().status(StatusCode::OK).header("content-type", "application/octet-stream").body(Body::from(b)).unwrap(),
        None => StatusCode::NOT_FOUND.into_response(), }) }
async fn handle_list_tenants(AdminRt(rt): AdminRt) -> Result<Json<Vec<TenantSummary>>, ApiError> {
    Ok(Json(rt.sql.tenants().list_tenants().await?.iter().map(|m| tenant_summary(&rt, m)).collect()))
    }
async fn handle_create_tenant(State(s): State<AppState>, AdminRt(rt): AdminRt, Json(r): Json<CreateTenantRequest>) -> Result<Response, ApiError> {
    let slug = r.slug.clone(); let (meta, raw_key) = rt.sql.tenants().create_tenant(r.slug, r.quota).await?;
    s.diagnostics.record_audit("tenant.create", "admin", Some(slug.clone()), &slug, "ok", format!("tenant_id={}", meta.tenant_id));
    let mut resp = (StatusCode::CREATED, Json(CreateTenantResponse { tenant: TenantSummary::from_meta(&meta, 0), initial_api_key: raw_key })).into_response();
    attach_db_headers(&mut resp, rt.sql.storage().visible_lsn(), rt.role, 0.0);
    attach_durable_lsn_header(&mut resp, rt.sql.storage().durable_lsn()); Ok(resp) }
async fn handle_get_tenant(AdminRt(rt): AdminRt, Path(slug): Path<String>) -> Result<Json<TenantSummary>, ApiError> {
    let m = rt.sql.tenants().get_tenant(&slug).await?.ok_or(ApiError(DbError::TenantNotFound(slug)))?;
    Ok(Json(tenant_summary(&rt, &m))) }
async fn handle_update_tenant(State(s): State<AppState>, AdminRt(rt): AdminRt, Path(slug): Path<String>, Json(r): Json<UpdateTenantRequest>) -> Result<Json<TenantSummary>, ApiError> {
    let slug_key = slug.to_ascii_lowercase();
    if r.status.is_some() && s.active_migrations.contains(&slug_key) {
        return Err(ApiError(DbError::ServerBusy(format!("tenant '{slug}' is currently migrating — cannot modify status"))));
    }
    let _imp_lock = crate::migration::lock_tenant_import(&s, &slug_key).await;
    let detail = format!("status={:?} quota_updated={}", r.status, r.quota.is_some());
    let m = rt.sql.tenants().update_tenant(&slug, r.status, r.quota).await?;
    if r.status == Some(TenantStatus::Suspended) {
        // Fence any in-flight or delayed migration activation for this slug so it cannot re-activate after suspension.
        s.import_jobs.insert(slug_key, format!("__fenced_suspended_{}", uuid::Uuid::new_v4()));
    }
    s.diagnostics.record_audit("tenant.update", "admin", Some(slug.clone()), &slug, "ok", detail);
    Ok(Json(tenant_summary(&rt, &m))) }
async fn handle_delete_tenant(State(s): State<AppState>, AdminRt(rt): AdminRt, Path(slug): Path<String>) -> Result<Json<serde_json::Value>, ApiError> {
    let slug_key = slug.to_ascii_lowercase();
    if s.active_migrations.contains(&slug_key) {
        return Err(ApiError(DbError::ServerBusy(format!("tenant '{slug}' is currently migrating — retry after migration completes"))));
    }
    let _imp_lock = crate::migration::lock_tenant_import(&s, &slug_key).await;
    if s.active_migrations.contains(&slug_key) {
        return Err(ApiError(DbError::ServerBusy(format!("tenant '{slug}' is currently migrating — retry after migration completes"))));
    }
    let meta = rt.sql.tenants().get_tenant(&slug).await?.ok_or_else(|| ApiError(DbError::TenantNotFound(slug.clone())))?;
    let _freeze = rt.sql.txn_manager().freeze_tenant_writes(meta.tenant_id).await;
    s.dump_sessions.close_tenant_sessions(&rt, meta.tenant_id).await;
    rt.sql.txn_manager().abort_tenant_txns(meta.tenant_id).await; let tid = rt.sql.tenants().delete_tenant(&slug).await?;
    s.quotas.remove_tenant(tid); s.metrics.remove_tenant(&slug); rt.sql.remove_tenant_state(tid);
    s.idem_locks.retain(|(t, _), _| *t != tid);
    s.import_jobs.insert(slug_key, format!("__fenced_deleted_{}", uuid::Uuid::new_v4()));
    s.diagnostics.record_audit("tenant.delete", "admin", Some(slug.clone()), &slug, "ok", format!("tenant_id={tid}"));
    Ok(Json(serde_json::json!({ "deleted": true, "tenant_id": tid, "slug": slug }))) }
async fn handle_issue_key(State(s): State<AppState>, AdminRt(rt): AdminRt, Path(slug): Path<String>, Json(r): Json<IssueKeyRequest>) -> Result<Response, ApiError> {
    let (rec, api_key) = rt.sql.tenants().issue_api_key_scoped(&slug, r.role, r.rbac_roles, r.grants).await?;
    s.diagnostics.record_audit("apikey.issue", "admin", Some(slug), &rec.key_id, "ok", format!("role={:?} rbac_roles={:?}", rec.role, rec.rbac_roles));
    let mut resp = (StatusCode::CREATED, Json(IssueKeyResponse { key_id: rec.key_id, role: rec.role, api_key, rbac_roles: rec.rbac_roles, grants: rec.grants })).into_response();
    attach_db_headers(&mut resp, rt.sql.storage().visible_lsn(), rt.role, 0.0);
    attach_durable_lsn_header(&mut resp, rt.sql.storage().durable_lsn()); Ok(resp) }
async fn handle_list_roles(AdminRt(rt): AdminRt, Path(slug): Path<String>) -> Result<Json<serde_json::Value>, ApiError> {
    let m = rt.sql.tenants().get_tenant(&slug).await?.ok_or(ApiError(DbError::TenantNotFound(slug)))?;
    Ok(Json(serde_json::json!({ "tenant": m.slug, "roles": m.rbac_roles, "builtin_roles": ["readonly", "read_write", "dml", "ddl", "admin"] })))
}
async fn handle_upsert_role(State(s): State<AppState>, AdminRt(rt): AdminRt, Path(slug): Path<String>, Json(r): Json<UpsertRoleRequest>) -> Result<Json<TenantSummary>, ApiError> {
    let role_name = r.name.clone();
    let m = rt.sql.tenants().upsert_rbac_role(&slug, RbacRole { name: r.name, grants: r.grants }).await?;
    s.diagnostics.record_audit("rbac.role_upsert", "admin", Some(slug), &role_name, "ok", "upserted");
    Ok(Json(tenant_summary(&rt, &m)))
}
async fn handle_delete_role(State(s): State<AppState>, AdminRt(rt): AdminRt, Path((slug, role_name)): Path<(String, String)>) -> Result<Json<serde_json::Value>, ApiError> {
    let _ = rt.sql.tenants().delete_rbac_role(&slug, &role_name).await?;
    s.diagnostics.record_audit("rbac.role_delete", "admin", Some(slug), &role_name, "ok", "deleted");
    Ok(Json(serde_json::json!({ "deleted": true, "role": role_name })))
}
async fn handle_auth_oidc_config(State(s): State<AppState>) -> Json<OidcPublicConfig> {
    if let Some(ref v) = s.oidc {
        Json(v.public_config().await)
    } else {
        Json(OidcPublicConfig { enabled: false, issuer: String::new(), client_id: None, authorization_endpoint: None, token_endpoint: None, scopes: "openid profile email".into() })
    }
}
async fn handle_auth_me(State(s): State<AppState>, headers: HeaderMap) -> Result<Json<AuthMeResponse>, ApiError> {
    let rt = s.current_runtime();
    let tok = extract_bearer_token(&headers);
    if let Some(raw) = tok && let Some(ref exp) = s.auth_cfg.admin_token && !exp.is_empty() && const_time_eq(raw.as_bytes(), exp.as_bytes()) {
        return Ok(Json(AuthMeResponse {
            authenticated: true,
            principal: "admin".into(),
            tenant: extract_tenant_slug(&headers).into(),
            role: ApiKeyRole::ReadWrite,
            rbac_roles: vec!["admin".into()],
            grants: simpledb_common::expand_builtin_rbac_role("admin").unwrap_or_default(),
            is_admin: true,
        }));
    }
    let (tenant, jwt_is_admin) = authenticate_tenant_inner(&s, &rt, &headers).await?;
    let authenticated = tok.is_some() || s.auth_cfg.auth_enabled || s.oidc.is_some();
    let is_admin = jwt_is_admin || tenant.grants.iter().any(|g| simpledb_common::is_rbac_wildcard(&g.database) && simpledb_common::is_rbac_wildcard(&g.table) && g.privileges.contains(&simpledb_common::Privilege::Admin));
    Ok(Json(AuthMeResponse {
        authenticated,
        principal: tenant.principal,
        tenant: tenant.tenant_slug,
        role: tenant.role,
        rbac_roles: tenant.rbac_roles,
        grants: tenant.grants,
        is_admin,
    }))
}
async fn handle_prepare(State(state): State<AppState>, headers: HeaderMap, Json(req): Json<PrepareRequest>) -> Result<Response, ApiError> {
    let tr = TenantReq::begin(&state, &headers, false, Some(1)).await?;
    let db = extract_database(&headers, req.database.as_deref());
    let info = match tr.rt.sql.prepare_statement(&tr.tenant, &db, req.name, &req.sql) {
        Ok(i) => i,
        Err(e) => return Ok(tr.err_resp(&state, "simpledb.prepare", e)),
    };
    let lsn = tr.rt.sql.storage().visible_lsn();
    Ok(tr.finish_ok(&state, ("simpledb.prepare", "/v1/prepare"), (&db, &req.sql), (0, lsn), (StatusCode::CREATED, Json(info)).into_response()))
}
async fn handle_list_prepared(State(state): State<AppState>, headers: HeaderMap) -> Result<Json<serde_json::Value>, ApiError> {
    let tr = TenantReq::begin(&state, &headers, false, Some(1)).await?;
    let stmts = tr.rt.sql.list_prepared_statements(&tr.tenant);
    Ok(Json(serde_json::json!({ "statements": stmts })))
}
async fn handle_deallocate_prepared(State(state): State<AppState>, headers: HeaderMap, Path(stmt_id): Path<String>) -> Result<Json<serde_json::Value>, ApiError> {
    let tr = TenantReq::begin(&state, &headers, false, Some(1)).await?;
    let removed = tr.rt.sql.deallocate_prepared(&tr.tenant, &stmt_id)?;
    Ok(Json(serde_json::json!({ "deallocated": removed, "stmt_id": stmt_id })))
}
async fn handle_execute_prepared(State(state): State<AppState>, headers: HeaderMap, Json(req): Json<ExecutePreparedRequest>) -> Result<Response, ApiError> {
    let wait_lsn = resolve_wait_lsn(&headers, req.min_lsn, req.as_of_lsn);
    let (start, tc, rt, tenant) = TenantReq::prepare(&state, &headers, None, wait_lsn).await?;
    let entry = rt.sql.get_prepared_entry(&tenant, &req.stmt_id)?;
    let kind = entry.kind();
    let is_write = matches!(kind, StatementKind::Write | StatementKind::Ddl);
    let tr = TenantReq::finalize(&state, start, tc, rt, tenant, is_write, Some(1), false).await?;
    let entry_db = entry.database().to_string();
    let tx_id = match req.tx_id.as_deref().or_else(|| header_str(&headers, HDR_TX_ID)) { Some(r) if !r.is_empty() => Some(validate_tx_token(&state, &tr.rt, r)?), _ => None };
    let has_idem = header_str(&headers, HDR_IDEMPOTENCY_KEY).is_some_and(|s| !s.is_empty());
    let req_hash = (is_write && tx_id.is_none() && has_idem).then(|| hash_req(&(&req.stmt_id, entry.sql(), &req.params, &entry_db)));
    let idem_eff_hash = req_hash.as_deref().map(|h| format!("{h}:{}", tr.authz_fingerprint()));
    let (scoped_ik, _ig) = if is_write && tx_id.is_none() {
        match tr.check_idem(&state, &headers, "execute_prepared", req_hash.as_deref().unwrap_or("")).await? {
            Ok(Some((ik, g))) => (Some(ik), Some(g)), Ok(None) => (None, None), Err(replay) => return Ok(replay),
        }
    } else { (None, None) };
    let opts = QueryRequestOpts {
        session_id: sql_session_header(&headers)?,
        database: entry_db.clone(),
        tx_id,
        durability: extract_durability(&headers, req.durability),
        min_lsn: req.min_lsn.or_else(|| extract_u64_header(&headers, HDR_MIN_LSN)),
        as_of_lsn: req.as_of_lsn.or_else(|| extract_u64_header(&headers, HDR_AS_OF_LSN)),
        idempotency_key: scoped_ik.clone(),
        timeout_ms: req.timeout_ms.or_else(|| extract_u64_header(&headers, HDR_TIMEOUT_MS)),
        require_read_only: !is_write,
    };
    let idem_fmt = if is_write && opts.tx_id.is_none() { make_query_idem_fmt(scoped_ik, tr.rt.role, idem_eff_hash) } else { None };
    let out = match tr.rt.sql.execute_prepared_entry_with_idem(&tr.tenant, opts, entry, &req.params, idem_fmt).await {
        Ok(o) => o,
        Err(e) => return Ok(tr.err_resp(&state, "simpledb.execute_prepared", e)),
    };
    if out.executed_ddl || kind == StatementKind::Ddl {
        state.diagnostics.record_audit("ddl.execute", &tr.tenant.principal, Some(tr.tenant.tenant_slug.clone()), &entry_db, "ok", &req.stmt_id);
    }
    let (rows, lsn, ms) = (out.rows.len() as u64, out.lsn, tr.exec_ms());
    Ok(tr.finish_ok(&state, ("simpledb.execute_prepared", "/v1/execute"), (&entry_db, &req.stmt_id), (rows, lsn), Json(QueryResponse::from_output(out, tr.rt.role, ms)).into_response()))
}
async fn handle_revoke_key(State(s): State<AppState>, AdminRt(rt): AdminRt, Path((slug, key_id)): Path<(String, String)>) -> Result<Json<serde_json::Value>, ApiError> {
    rt.sql.tenants().revoke_api_key(&slug, &key_id).await?;
    s.diagnostics.record_audit("apikey.revoke", "admin", Some(slug), &key_id, "ok", "revoked");
    Ok(Json(serde_json::json!({ "revoked": true, "key_id": key_id }))) }
async fn handle_admin_compact(State(s): State<AppState>, AdminRt(rt): AdminRt) -> Result<Json<serde_json::Value>, ApiError> {
    let safe_ts = rt.sql.txn_manager().min_active_snapshot_lsn(); rt.sql.storage().compact_now(safe_ts).await?;
    let visible_lsn = rt.sql.storage().visible_lsn();
    s.diagnostics.record_audit("admin.compact", "admin", None, "storage", "ok", format!("safe_gc_ts={safe_ts} visible_lsn={visible_lsn}"));
    Ok(Json(serde_json::json!({ "compacted": true, "safe_gc_ts": safe_ts, "visible_lsn": visible_lsn }))) }
async fn handle_diag_slow_queries(State(s): State<AppState>, _rt: AdminRt, Query(q): Query<LimitQuery>) -> Result<Json<serde_json::Value>, ApiError> {
    Ok(Json(serde_json::json!({ "threshold_ms": s.diagnostics.slow_query_threshold_ms(), "slow_queries_total": s.diagnostics.slow_queries_total(), "queries": s.diagnostics.recent_slow_queries(q.limit.unwrap_or(100).min(512)) })))
    }
async fn handle_diag_update_config(State(s): State<AppState>, _rt: AdminRt, Json(r): Json<UpdateDiagConfigRequest>) -> Result<Json<serde_json::Value>, ApiError> {
    s.diagnostics.set_slow_query_threshold_ms(r.slow_query_threshold_ms);
    s.diagnostics.record_audit("diagnostics.config", "admin", None, "slow_query_threshold_ms", "ok", r.slow_query_threshold_ms.to_string());
    Ok(Json(serde_json::json!({ "slow_query_threshold_ms": r.slow_query_threshold_ms }))) }
async fn handle_diag_locks(AdminRt(rt): AdminRt) -> Result<Json<serde_json::Value>, ApiError> { Ok(Json(serde_json::to_value(rt.sql.txn_manager().lock_manager().snapshot_diagnostics()).unwrap_or_default())) }
async fn handle_diag_deadlocks(AdminRt(rt): AdminRt) -> Result<Json<serde_json::Value>, ApiError> {
    let lm = rt.sql.txn_manager().lock_manager();
    Ok(Json(serde_json::json!({ "deadlocks_total": lm.deadlocks_total(), "deadlocks": lm.recent_deadlocks() }))) }
async fn handle_diag_txns(AdminRt(rt): AdminRt) -> Result<Json<serde_json::Value>, ApiError> {
    let txns = rt.sql.txn_manager().list_active_txns().await; Ok(Json(serde_json::json!({ "active_count": txns.len(), "txns": txns }))) }
async fn handle_diag_kill_txn(State(s): State<AppState>, AdminRt(rt): AdminRt, Path(raw): Path<String>) -> Result<Json<serde_json::Value>, ApiError> {
    let tx_id = Uuid::parse_str(&raw).or_else(|_| TxToken::decode(&raw).map(|t| t.tx_id)).map_err(|_| ApiError(DbError::TransactionNotFound(format!("invalid tx_id '{raw}'"))))?;
    let killed = rt.sql.txn_manager().kill_tx(tx_id).await?;
    s.diagnostics.record_audit("txn.kill", "admin", None, tx_id.to_string(), if killed { "ok" } else { "not_found" }, format!("killed={killed}"));
    Ok(Json(serde_json::json!({ "killed": killed, "tx_id": tx_id }))) }
async fn handle_diag_audit(State(s): State<AppState>, _rt: AdminRt, Query(q): Query<LimitQuery>) -> Result<Json<serde_json::Value>, ApiError> {
    Ok(Json(serde_json::json!({ "auth_failures_total": s.diagnostics.auth_failures_total(), "events": s.diagnostics.recent_audit_events(q.limit.unwrap_or(100).min(512)) })))
    }
async fn handle_admin_index_jobs(AdminRt(rt): AdminRt) -> Result<Json<serde_json::Value>, ApiError> { Ok(Json(serde_json::json!({ "jobs": rt.sql.list_index_jobs() }))) }
async fn handle_internal_tenant_import(State(s): State<AppState>, AdminRt(rt): AdminRt, Json(r): Json<ImportTenantBatchReq>) -> Result<Json<serde_json::Value>, ApiError> {
    let (dst_tid, applied) = apply_imported_batch(&s, &rt, r).await?;
    Ok(Json(serde_json::json!({ "ok": true, "tenant_id": dst_tid, "applied": applied }))) }
async fn handle_admin_pitr_clone(State(s): State<AppState>, AdminRt(rt): AdminRt, Json(r): Json<PitrCloneRequest>) -> Result<(StatusCode, Json<serde_json::Value>), ApiError> {
    let (src, dst, lsn) = (r.source_tenant.clone(), r.target_tenant.clone(), r.as_of_lsn);
    let (meta, raw_key, copied) = clone_tenant_at_lsn(rt.clone(), r).await?;
    s.diagnostics.record_audit("pitr.clone", "admin", Some(dst), &src, "ok", format!("as_of_lsn={lsn} keys={copied}"));
    Ok((StatusCode::CREATED, Json(serde_json::json!({ "tenant": TenantSummary::from_meta(&meta, rt.sql.tenants().approx_storage_bytes(meta.tenant_id)), "initial_api_key": raw_key, "keys_cloned": copied, "as_of_lsn": lsn }))))
    }
async fn handle_admin_start_migration(State(s): State<AppState>, _rt: AdminRt, Json(r): Json<StartMigrationRequest>) -> Result<Json<serde_json::Value>, ApiError> {
    Ok(Json(serde_json::to_value(execute_live_migration(s.clone(), s.migrations.clone(), r).await?).unwrap_or_default())) }
async fn handle_admin_get_migration(State(s): State<AppState>, _rt: AdminRt, Path(job_id): Path<String>) -> Result<Json<serde_json::Value>, ApiError> {
    let job = s.migrations.get(&job_id).map(|e| e.value().clone()).ok_or_else(|| ApiError(DbError::SemanticError(format!("migration job '{job_id}' not found"))))?;
    Ok(Json(serde_json::to_value(job).unwrap_or_default())) }
