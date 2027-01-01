use crate::auth_quota::{ConcurrencyGuard, QuotaEnforcer};
use crate::dump::{
    CreateDumpSessionRequest, DEFAULT_MAX_DUMP_SESSIONS_GLOBAL, DEFAULT_MAX_DUMP_SESSIONS_TENANT,
    DumpScanRequest, DumpSessionManager, is_internal_shadow_table, spawn_dump_session_reaper,
};
use crate::metrics::ServerMetrics;
use crate::migration::*;
use crate::oidc::{OidcPublicConfig, OidcVerifier};
use crate::openapi::{handle_docs_html, handle_openapi_json};
use crate::otel::{OtelTracer, TraceContext};
use crate::protocol::*;
use crate::tls::{build_external_http_client, build_tls_acceptor, serve_axum_with_optional_tls};
use crate::ui::{handle_ui_index, handle_ui_wildcard};
use crate::{
    MapLockGuard, audit_sink::spawn_audit_sink, busy_err, diagnostics::DiagnosticsStore, int_err, lock_map_key, match_secret, sem_err, unauth_err,
};
use axum::extract::{FromRequestParts, Path, Query, State};
use axum::http::{HeaderMap, StatusCode, request::Parts};
use axum::routing::{delete, get, patch, post};
use axum::{Json, Router, body::Body, response::{IntoResponse, Response}};
use bytes::Bytes;
use dashmap::DashMap;
use parking_lot::RwLock;
use serde::Serialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use simpledb_catalog::{CatalogManager, PrecheckKeyResult, TenantRegistry};
pub use simpledb_common::const_time_eq;
use simpledb_common::{
    ApiKeyRole, DEFAULT_TENANT_SLUG, DbError, DbResult, Durability, IsolationLevel, Lsn, NodeRole,
    RbacRole, TenantContext, TenantId, TenantStatus, TxId, TxToken, config::*,
};
use simpledb_sql::engine::IdemEnvelope;
use simpledb_sql::parser::{MAX_BATCH_STATEMENTS, split_sql_statements_ext};
use simpledb_sql::{ExecutionOutput, QueryQos, QueryRequestOpts, SqlEngine, StatementKind, classify_sql_ext};
use simpledb_storage::{PrimaryStorage, StorageEngine};
use simpledb_txn::TxnManager;
use std::net::SocketAddr;
use std::sync::{Arc, atomic::{AtomicBool, AtomicUsize, Ordering}};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex as AsyncMutex, Notify, OwnedMutexGuard, OwnedRwLockReadGuard, watch};
use tokio::{net::TcpListener, task::JoinHandle};
use tower_http::compression::{CompressionLayer, predicate::SizeAbove};
use tower_http::{cors::CorsLayer, decompression::RequestDecompressionLayer};
use uuid::Uuid;
const ORPHAN_PINS: &[&str] = &["dump_", "pitr_clone_"];
type IdemLockMap = DashMap<(TenantId, String), Arc<AsyncMutex<()>>>;
type IdemLockGuard = MapLockGuard<(TenantId, String)>;
type SState = State<Arc<AppState>>;
type ApiRes = Result<Response, ApiError>;
type QueryIdemFmt = (String, Box<dyn FnOnce(&ExecutionOutput) -> Bytes + Send>);
type IdemOut = (Option<(String, String)>, Option<IdemLockGuard>);
type OptsIdemOut = (QueryRequestOpts, Option<(String, String)>, Option<IdemLockGuard>);
#[derive(Serialize, serde::Deserialize)]
struct HttpReceipt {
    #[serde(flatten)]
    envelope: IdemEnvelope,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tx_receipt_id: Option<String>,
}
struct IdemReplay {
    body: Bytes,
    content_type: &'static str,
    lsn: Lsn,
    tx_receipt_id: Option<String>,
}
type RawOpts<'a> = (Option<&'a str>, Option<Durability>, Option<Lsn>, Option<Lsn>, Option<u64>);
macro_rules! api_bail_if { ($c:expr, $e:expr) => { if $c { return Err(ApiError($e)); } }; }
macro_rules! or_replay { ($e:expr) => { match $e { Ok(v) => v, Err(r) => return Ok(r) } }; }
structs! {
    #[derive(Debug, Clone)] pub struct ServerOptions { pub tls: Option<TlsConfig>, pub client_tls: Option<ClientTlsConfig>, pub diagnostics: DiagnosticsConfig, pub audit_sink: Option<AuditSinkConfig>, pub otel: Option<OtelConfig>, pub oidc: Option<OidcConfig>, pub metrics_bind: Option<SocketAddr>, pub metrics_auth_token: Option<String>, pub max_prometheus_groups: usize, pub max_query_body_bytes: usize, pub max_compressed_body_bytes: usize, pub max_dump_sessions_global: usize, pub max_dump_sessions_per_tenant: usize }
    pub struct NodeRuntime { pub(crate) copr_cache: Arc<crate::internal_dist::CellCoprCache>, pub role: NodeRole, pub sql: Arc<SqlEngine>, pub primary_storage: Option<Arc<PrimaryStorage>> }
    #[derive(Clone)] pub struct AppState {
        native_identity: Option<simpledb_common::native::Identity>,
        pub native_cluster: Option<Arc<crate::native::Cluster>>,
        pub cell_id: String, pub runtime: Arc<RwLock<Arc<NodeRuntime>>>, pub storage_cfg: StorageConfig,
        pub client_tls: Option<ClientTlsConfig>, pub auth_cfg: AuthConfig, pub oidc: Option<Arc<OidcVerifier>>,
        pub txn_cfg: TxnConfig, pub quotas: Arc<QuotaEnforcer>, pub metrics: Arc<ServerMetrics>,
        pub metrics_auth_token: Option<String>, pub max_prometheus_groups: usize,
        pub max_query_body_bytes: usize, pub max_compressed_body_bytes: usize,
        pub max_ingress_body_bytes: usize, pub ingress_body_bytes: Arc<AtomicUsize>,
        pub diagnostics: Arc<DiagnosticsStore>, pub otel: OtelTracer,
        pub shutting_down: Arc<AtomicBool>, pub idem_locks: Arc<IdemLockMap>,
        pub dump_sessions: Arc<DumpSessionManager>, pub shutdown_rx: watch::Receiver<bool>,
        pub detached_ops: Arc<(AtomicUsize, Notify)>,
    }
    pub struct RunningNode { pub addr: SocketAddr, pub tls_enabled: bool, pub state: AppState, shutdown_tx: watch::Sender<bool>, join_handle: JoinHandle<()>, bg_handles: Vec<JoinHandle<()>> }
    struct PreparedTenantReq { start: Instant, tc: TraceContext, rt: Arc<NodeRuntime>, tenant: TenantContext, conc: Option<ConcurrencyGuard>, used_signed: bool }
    struct TenantReq { start: Instant, tc: TraceContext, rt: Arc<NodeRuntime>, tenant: TenantContext, is_write: bool, used_signed: bool, _wgate: Option<OwnedRwLockReadGuard<()>>, _quota: Option<ConcurrencyGuard> }
}

/// F-04: Optional peer address + mTLS client-certificate trust extractor for gating
/// `x-db-client-host` / `x-db-conn-id` overrides.
#[derive(Clone, Copy, Debug, Default)]
struct CallerTrust {
    peer: Option<SocketAddr>,
    has_mtls_cert: bool,
}
impl<S: Send + Sync> FromRequestParts<S> for CallerTrust {
    type Rejection = std::convert::Infallible;
    async fn from_request_parts(parts: &mut Parts, _s: &S) -> Result<Self, Self::Rejection> {
        let peer = parts
            .extensions
            .get::<axum::extract::ConnectInfo<SocketAddr>>()
            .map(|c| c.0);
        let has_mtls_cert = parts.extensions.get::<[u8; 32]>().is_some();
        Ok(Self { peer, has_mtls_cert })
    }
}
fn is_configured_trusted_proxy_ip(ip: std::net::IpAddr) -> bool {
    std::env::var("SIMPLEDB_TRUSTED_PROXY_IPS")
        .ok()
        .is_some_and(|raw| {
            raw.split(',')
                .map(str::trim)
                .filter_map(|s| s.parse::<std::net::IpAddr>().ok())
                .any(|allowed| allowed == ip)
        })
}
fn is_trusted_session_header_caller(
    caller: CallerTrust,
    tenant: &TenantContext,
    used_signed: bool,
) -> bool {
    if caller.has_mtls_cert || used_signed || tenant.is_tenant_admin() {
        return true;
    }
    caller
        .peer
        .is_some_and(|p| p.ip().is_loopback() || is_configured_trusted_proxy_ip(p.ip()))
}
impl Default for ServerOptions {
    fn default() -> Self {
        Self {
            tls: None,
            client_tls: None,
            diagnostics: DiagnosticsConfig::default(),
            audit_sink: None,
            otel: None,
            oidc: None,
            metrics_bind: None,
            metrics_auth_token: None,
            max_prometheus_groups: 0,
            max_query_body_bytes: QUERY_BODY_LIMIT,
            max_compressed_body_bytes: COMPRESSED_WIRE_LIMIT,
            max_dump_sessions_global: DEFAULT_MAX_DUMP_SESSIONS_GLOBAL,
            max_dump_sessions_per_tenant: DEFAULT_MAX_DUMP_SESSIONS_TENANT,
        }
    }
}

impl AppState {
    fns! {
        pub fn current_runtime(&self) -> Arc<NodeRuntime> { self.runtime.read().clone() }
        pub fn role(&self) -> NodeRole { self.runtime.read().role }
        pub fn sql(&self) -> Arc<SqlEngine> { self.runtime.read().sql.clone() }
        pub fn primary_storage(&self) -> Option<Arc<PrimaryStorage>> { self.runtime.read().primary_storage.clone() }
        pub(crate) fn is_primary_fenced(&self, rt: &NodeRuntime) -> bool { self.shutting_down.load(Ordering::Acquire) || rt.primary_storage.as_ref().is_some_and(|p| p.is_fenced()) }
        fn check_not_fenced(&self, rt: &NodeRuntime) -> Result<(), ApiError> { api_bail_if!(rt.role == NodeRole::Primary && self.is_primary_fenced(rt), DbError::WriterFenced); Ok(()) }
        fn audit_admin(&self, act: &str, ten: Option<String>, tgt: &str, d: impl Into<String>) { self.diagnostics.record_audit(act, "admin", ten, tgt, "ok", d); }
        fn audit_denied(&self, act: &str, actor: &str, ten: Option<String>, tgt: &str, d: impl Into<String>) { self.diagnostics.record_audit(act, actor, ten, tgt, "denied", d); }
    }
    afns! {
        pub(crate) async fn drain_detached_ops(&self, timeout: Duration) {
            let (cnt, ntf) = &*self.detached_ops;
            let _ = tokio::time::timeout(timeout, async { loop { let fut = ntf.notified(); tokio::pin!(fut); fut.as_mut().enable(); if cnt.load(Ordering::SeqCst) == 0 { break; } fut.await; } }).await;
        }
    }
}
afns! {
    async fn join_or_abort(mut h: JoinHandle<()>, timeout: Duration) { when!(tokio::time::timeout(timeout, &mut h).await.is_err() => h.abort()); }
    async fn authenticate_tenant_fresh(s: &AppState, rt: &NodeRuntime, h: &HeaderMap) -> Result<TenantContext, ApiError> {
        authenticate_tenant_inner(s, rt, h, false).await.map(|(c, _, _)| c)
    }
    async fn bind_with_url(listen: SocketAddr, tls: bool) -> DbResult<(TcpListener, SocketAddr, String)> {
        let l = TcpListener::bind(listen).await.map_err(|e| int_err(format!("bind {listen}: {e}")))?;
        let a = l.local_addr().map_err(|e| int_err(format!("local_addr: {e}")))?; Ok((l, a, format!("{}://{a}", if tls { "https" } else { "http" })))
    }
    pub async fn start_primary_node(listen: SocketAddr, cell_id: impl Into<String>, s: StorageConfig, t: TxnConfig, a: AuthConfig) -> DbResult<RunningNode> {
        start_primary_node_with_options(listen, cell_id, s, t, a, ServerOptions::default()).await
    }
}
impl RunningNode {
    fns! { pub fn url(&self) -> String { format!("{}://{}", if self.tls_enabled { "https" } else { "http" }, self.addr) } }
    afns! {
        pub async fn shutdown(self) {
            self.state.shutting_down.store(true, Ordering::Release); let _ = self.shutdown_tx.send(true);
            let ms = std::env::var("SIMPLEDB_SHUTDOWN_DRAIN_MS").ok().and_then(|v| v.parse().ok()).unwrap_or(300);
            join_or_abort(self.join_handle, Duration::from_millis(ms)).await;
            for bg in self.bg_handles { join_or_abort(bg, Duration::from_secs(5)).await; }
            self.state.drain_detached_ops(Duration::from_secs(10)).await;
            let rt = self.state.current_runtime();
            self.state.dump_sessions.close_all_sessions(&rt).await;
            if let Some(p) = &rt.primary_storage { let _ = p.graceful_shutdown().await; }
        }
    }
}
afns! {
    pub(crate) async fn build_node_runtime(cell_id: String, role: NodeRole, eng: Arc<dyn StorageEngine>, primary_storage: Option<Arc<PrimaryStorage>>, cfg: &StorageConfig, txn_cfg: TxnConfig) -> DbResult<Arc<NodeRuntime>> {
        let mem = simpledb_sql::TenantMemRegistry::new_with_global_budget(None);
        build_node_runtime_with_memory(cell_id, role, eng, primary_storage, cfg, txn_cfg, mem, None, None).await
    }
    #[allow(clippy::too_many_arguments)]
    async fn build_node_runtime_with_memory(cell_id: String, role: NodeRole, eng: Arc<dyn StorageEngine>, primary_storage: Option<Arc<PrimaryStorage>>, cfg: &StorageConfig, txn_cfg: TxnConfig, mem: Arc<simpledb_sql::TenantMemRegistry>, shared_plans: Option<simpledb_sql::engine::SharedPlanCache>, copr_cache: Option<Arc<crate::internal_dist::CellCoprCache>>) -> DbResult<Arc<NodeRuntime>> {
        let tenants = TenantRegistry::new(eng.clone()); if role == NodeRole::Primary { tenants.bootstrap().await?; }
        let copr_cache = copr_cache.unwrap_or_else(|| Arc::new(crate::internal_dist::CellCoprCache::new(mem.global_budget().as_deref())));
        let sql = SqlEngine::new_with_tenant_memory(eng.clone(), TxnManager::new(cell_id, txn_cfg, eng.clone()), CatalogManager::new(eng), tenants, cfg.blob_inline_threshold_bytes, 5_000, mem, shared_plans);
        if role == NodeRole::Primary { let _ = sql.recover_orphan_write_only_indexes().await; }
        Ok(Arc::new(NodeRuntime { copr_cache, role, sql, primary_storage }))
    }
}

struct AdminRt(Arc<NodeRuntime>);
impl FromRequestParts<Arc<AppState>> for AdminRt {
    type Rejection = ApiError;
    afns! {
        async fn from_request_parts(p: &mut Parts, s: &Arc<AppState>) -> Result<Self, ApiError> {
            let rt = s.current_runtime(); api_bail_if!(rt.role != NodeRole::Primary, DbError::ReadOnly);
            s.check_not_fenced(&rt)?; let tok = extract_bearer_token(&p.headers);
            ret_if!(match_secret(s.auth_cfg.admin_token.as_deref(), tok), Ok(Self(rt)));
            if let Some(t) = tok && let Some(v) = &s.oidc && OidcVerifier::looks_like_jwt(t) {
                return match v.verify_jwt(t).await {
                    Ok(c) if c.is_admin => Ok(Self(rt)),
                    Ok(c) => { let msg = "OIDC principal lacks admin role"; s.audit_denied("auth.admin", &c.subject, c.tenant, "admin", msg); Err(ApiError(DbError::Forbidden(msg.into()))) }
                    Err(e) => { s.audit_denied("auth.admin", "jwt", None, "admin", e.to_string()); Err(ApiError(e)) }
                };
            }
            let deny = if s.auth_cfg.admin_token.is_some() { Some(("invalid or missing admin token", "invalid or missing admin token")) }
                else if s.auth_cfg.auth_enabled || s.oidc.is_some() { Some(("admin_token not configured", "admin endpoints disabled: admin_token required")) }
                else { None };
            if let Some((a, m)) = deny { s.audit_denied("auth.admin", "unknown", None, "admin", a); return Err(ApiError(unauth_err(m))); }
            Ok(Self(rt))
        }
    }
}

struct Sha256Writer(Sha256);
impl std::io::Write for Sha256Writer {
    fns! {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> { self.0.update(buf); Ok(buf.len()) }
        fn flush(&mut self) -> std::io::Result<()> { Ok(()) }
    }
}
fn hash_req<T: Serialize>(v: &T) -> String {
    let mut w = Sha256Writer(Sha256::new()); let _ = serde_json::to_writer(&mut w, v); hex::encode(w.0.finalize())
}
impl TenantReq {
    afns! {
        async fn begin_ex(s: &AppState, h: &HeaderMap, w: bool, q: Option<u32>, wait: Option<Lsn>) -> Result<Self, ApiError> {
            let base = Self::prepare_ex(s, h, Some(w), q.is_some(), wait).await?;
            Self::finalize(s, base, (w, q, false)).await
        }
        async fn prepare(s: &AppState, h: &HeaderMap, known_w: Option<bool>, wait: Option<Lsn>) -> Result<PreparedTenantReq, ApiError> {
            Self::prepare_ex(s, h, known_w, true, wait).await
        }
        async fn prepare_ex(s: &AppState, h: &HeaderMap, known_w: Option<bool>, acquire_conc: bool, wait: Option<Lsn>) -> Result<PreparedTenantReq, ApiError> {
            let start = Instant::now();
            let tc = crate::otel::current_trace()
                .unwrap_or_else(|| TraceContext::from_headers_sampled(h, start, s.otel.is_enabled(), s.otel.sample_ratio()));
            let rt = s.current_runtime();
            s.check_not_fenced(&rt)?;
            api_bail_if!(known_w == Some(true) && rt.role != NodeRole::Primary, DbError::ReadOnly);
            let st = rt.sql.storage();
            let (mut ten, _, used_signed) = authenticate_tenant_inner(s, &rt, h, true).await?;
            // F-02: Reject known-write requests from ReadOnly principals BEFORE reading/decompressing bodies.
            api_bail_if!(
                known_w == Some(true) && ten.role == ApiKeyRole::ReadOnly,
                DbError::Forbidden(format!("principal '{}' is read-only", ten.principal))
            );
            // F-01 & F-02: Acquire baseline concurrency permit BEFORE reading/decompressing request bodies.
            let conc = if acquire_conc {
                Some(
                    s.quotas
                        .acquire_concurrency(&ten)
                        .inspect_err(|_| s.metrics.record_rate_limited(&ten.tenant_slug))?,
                )
            } else {
                None
            };
            if let Some(req) = wait && req > st.visible_lsn() {
                st.wait_for_lsn(req, Duration::from_secs(5)).await?;
                ten = authenticate_tenant_fresh(s, &rt, h).await?;
                api_bail_if!(
                    known_w == Some(true) && ten.role == ApiKeyRole::ReadOnly,
                    DbError::Forbidden(format!("principal '{}' is read-only", ten.principal))
                );
            }
            Ok(PreparedTenantReq { start, tc, rt, tenant: ten, conc, used_signed })
        }
        async fn wait_lsn(s: &AppState, pre: &mut PreparedTenantReq, wait: Option<Lsn>, h: &HeaderMap) -> Result<(), ApiError> {
            let st = pre.rt.sql.storage();
            if let Some(req) = wait && req > st.visible_lsn() {
                st.wait_for_lsn(req, Duration::from_secs(5)).await?;
                pre.tenant = authenticate_tenant_fresh(s, &pre.rt, h).await?;
            }
            Ok(())
        }
        async fn finalize(s: &AppState, pre: PreparedTenantReq, (is_write, qcost, allow_mig): (bool, Option<u32>, bool)) -> Result<Self, ApiError> {
            let PreparedTenantReq { start, tc, rt, mut tenant, conc, used_signed } = pre;
            api_bail_if!(is_write && rt.role != NodeRole::Primary, DbError::ReadOnly);
            api_bail_if!(is_write && tenant.role == ApiKeyRole::ReadOnly, DbError::Forbidden(format!("principal '{}' is read-only", tenant.principal)));
            let _wgate = if is_write {
                let g = rt.sql.txn_manager().acquire_tenant_write_gate(tenant.tenant_id).await;
                match rt.sql.tenants().get_tenant_arc(&tenant.tenant_slug).await? {
                    Some(m) => {
                        tenant = rt.sql.tenants().revalidate_live_context(&m, &tenant)?;
                        api_bail_if!(tenant.role == ApiKeyRole::ReadOnly, DbError::Forbidden(format!("principal '{}' is read-only", tenant.principal)));
                    }
                    None if !s.auth_cfg.auth_enabled && s.oidc.is_none() && tenant.tenant_slug == DEFAULT_TENANT_SLUG => {}
                    None => return Err(ApiError(DbError::TenantNotFound(tenant.tenant_slug))),
                }
                s.check_not_fenced(&rt)?;
                api_bail_if!(tenant.migrating_read_only && !allow_mig, busy_err(format!("tenant '{}' is migrating — retry", tenant.tenant_slug)));
                Some(g)
            } else { None };
            // Transfer baseline concurrency guard from `prepare` -> `finalize` and charge QPS/write-QPS without double-holding slots.
            let _quota = match (qcost, conc) {
                (Some(n), Some(guard)) => {
                    s.quotas
                        .charge_qps_with_guard(&guard, &tenant, is_write, n)
                        .inspect_err(|_| s.metrics.record_rate_limited(&tenant.tenant_slug))?;
                    Some(guard)
                }
                (Some(n), None) => Some(
                    s.quotas
                        .acquire_n(&tenant, is_write, n)
                        .inspect_err(|_| s.metrics.record_rate_limited(&tenant.tenant_slug))?,
                ),
                (None, guard) => guard,
            };
            Ok(Self { start, tc, rt, tenant, is_write, used_signed, _wgate, _quota })
        }
    }
    async fn resolve_idem<T: Serialize>(
        &self, s: &AppState, h: &HeaderMap, scope: &str, enabled: bool, payload: &T,
    ) -> Result<Result<IdemOut, Response>, ApiError> {
        ret_if!(!enabled, Ok(Ok((None, None))));
        let Some(raw) = header_str(h, HDR_IDEMPOTENCY_KEY).filter(|v| !v.is_empty()) else { return Ok(Ok((None, None))); };
        let ik = scoped_idempotency(s.native_identity, scope, &hash_req(&self.tenant.principal), raw);
        let afp = hash_req(&(&self.tenant.role, &self.tenant.rbac_roles, &self.tenant.grants)); let eh = format!("{}:{afp}", hash_req(payload));
        let guard = lock_map_key(&s.idem_locks, (self.tenant.tenant_id, ik.clone())).await; let tm = self.rt.sql.txn_manager();
        if let Some((cached, lsn)) = tm.lookup_idempotency_with_lsn(self.tenant.tenant_id, &ik).await?
            && let Some(replay) = decode_idem_replay(cached, scope, &eh, lsn)? {
            let mut resp = Response::builder().status(StatusCode::OK)
                .header("content-type", replay.content_type).header("x-idempotency-replayed", "true")
                .body(Body::from(replay.body)).unwrap();
            attach_tx_id_hdr(&mut resp, replay.tx_receipt_id.as_deref());
            return Ok(Err(self.ok_resp(resp, replay.lsn)));
        }
        Ok(Ok((Some((ik, eh)), Some(guard))))
    }
    fns! {
        /// Returns `(public_tx_id, storage_tx_receipt_id)`. Caller-supplied `X-SimpleDB-Tx-Id`
        /// values are principal-scoped in storage so another principal within the same tenant
        /// cannot probe or collide with them via `/v1/tx/status/{tx_id}`.
        fn client_tx_id(&self, h: &HeaderMap, is_write: bool, script: bool, idem: &Option<(String, String)>) -> Option<(String, String)> {
            if !is_write { return None; }
            if let Some(id) = header_str(h, HDR_CLIENT_TX_ID).filter(|s| !s.is_empty() && s.len() <= 128) {
                return Some((id.to_owned(), scope_client_tx_id(&self.tenant.principal, id)));
            }
            if let Some((key, _)) = idem && !script {
                let id = crate::native::receipt::generate_bound(self.tenant.tenant_id, key);
                return Some((id.clone(), id));
            }
            if header_str(h, HDR_NO_RECEIPT) == Some("1") {
                return None;
            }
            let id = crate::native::receipt::generate(!script);
            Some((id.clone(), id))
        }
        fn exec_ms(&self) -> f64 { self.start.elapsed().as_secs_f64() * 1000.0 }
        fn span_attrs(&self) -> Vec<(String, String)> { vec![("db.system".into(), "simpledb".into()), ("db.tenant".into(), self.tenant.tenant_slug.clone()), ("simpledb.node_role".into(), self.rt.role.to_string())] }
        fn ok_resp(&self, mut resp: Response, lsn: Lsn) -> Response { attach_db_headers(&mut resp, lsn, self.rt.role, self.exec_ms()); attach_durable_lsn_header(&mut resp, self.rt.sql.storage().durable_lsn()); self.tc.attach_response_headers(&mut resp); resp }
        fn err_resp(&self, s: &AppState, span: &str, e: DbError) -> Response { self.stmt_err(s, span, e, 0, None) }
        fn err_resp_sql(&self, s: &AppState, (span, ep): (&str, &str), (db, sql): (&str, &str), e: DbError, lsn: Lsn, idx: Option<usize>) -> Response {
            let (us, ms, slug, tid) = (self.start.elapsed().as_micros() as u64, self.exec_ms(), &self.tenant.tenant_slug, self.tc.trace_id_str());
            let err_msg = e.to_string();
            let is_slow = ms >= s.diagnostics.slow_query_threshold_ms() as f64;
            let digest = s.diagnostics.record_statement(slug, db, sql, us, 0, false, is_slow, Some(tid));
            let _ = s.diagnostics.maybe_record_slow_query_ex(slug, db, ep, sql, ms, 0, self.is_write, lsn, self.rt.role, Some(tid), Some(&digest), Some(&err_msg), None);
            self.stmt_err(s, span, e, lsn, idx)
        }
        fn stmt_err(&self, s: &AppState, span: &str, e: DbError, lsn: Lsn, idx: Option<usize>) -> Response {
            s.otel.record_span_with(&self.tc, span, 2, false, || { let mut a = self.span_attrs(); a.push(("error.message".into(), e.to_string())); a });
            let mut resp = ApiError(e).at_statement(idx);
            if lsn > 0 { self.ok_resp(resp, lsn) } else { self.tc.attach_response_headers(&mut resp); resp }
        }
        fn audit_ddl(&self, s: &AppState, db: &str, sql: &str) { s.diagnostics.record_audit("ddl.execute", &self.tenant.principal, Some(self.tenant.tenant_slug.clone()), db, "ok", sql); }
        fn finish_ok(&self, s: &AppState, (span, ep): (&str, &str), (db, lbl): (&str, &str), (rows, lsn): (u64, Lsn), resp: Response) -> Response {
            self.finish_ok_kind_profile(s, (span, ep), (db, lbl), (rows, lsn), usize::from(self.is_write), None, resp)
        }
        #[allow(clippy::too_many_arguments)]
        fn finish_ok_kind_profile(&self, s: &AppState, (span, ep): (&str, &str), (db, lbl): (&str, &str), (rows, lsn): (u64, Lsn), kind_idx: usize, profile: Option<&simpledb_sql::ExecProfileSummary>, resp: Response) -> Response {
            let (us, ms, slug, tid) = (self.start.elapsed().as_micros() as u64, self.exec_ms(), &self.tenant.tenant_slug, self.tc.trace_id_str());
            s.metrics.record_query(slug, self.is_write, rows, us);
            s.metrics.record_sql_duration(kind_idx, us);
            let will_be_slow = ms >= s.diagnostics.slow_query_threshold_ms() as f64;
            let digest = s.diagnostics.record_statement(slug, db, lbl, us, rows, true, will_be_slow, Some(tid));
            let is_slow = s.diagnostics.maybe_record_slow_query_ex(slug, db, ep, lbl, ms, rows, self.is_write, lsn, self.rt.role, Some(tid), Some(&digest), None, profile);
            s.otel.record_span_ex(&self.tc, span, 2, true, is_slow, || { let mut a = self.span_attrs(); a.push(("db.name".into(), db.into())); a.push(("db.lsn".into(), lsn.to_string())); a });
            self.ok_resp(resp, lsn)
        }
    }
}
afns! {
    async fn authenticate_tenant_inner(s: &AppState, rt: &NodeRuntime, h: &HeaderMap, allow_signed: bool) -> Result<(TenantContext, bool, bool), ApiError> {
        let (slug, tok) = (extract_tenant_slug(h), extract_bearer_token(h)); if allow_signed
            && let Some(secret) = s.auth_cfg.admin_token.as_deref() && !secret.is_empty()
            && let Some(signed_hdr) = header_str(h, crate::signed_auth::HDR_SIGNED_TENANT)
            && extract_u64_header(h, HDR_MIN_LSN).is_none_or(|m| m == 0)
            && let Some(ctx) = crate::signed_auth::verify_signed_tenant_context(secret, signed_hdr, slug)
            && let Ok(Some(meta)) = rt.sql.tenants().get_tenant_arc(slug).await
            && let Some(fresh_ctx) = rt.sql.tenants().revalidate_signed_context(&meta, &ctx)
        { return Ok((fresh_ctx, false, true)); }
        let log_d = |act: &str, actor: &str, e: &DbError| {
            when!(matches!(e, DbError::Unauthorized(_) | DbError::Forbidden(_) | DbError::TenantSuspended(_)) => s.audit_denied(act, actor, Some(slug.into()), slug, e.to_string()));
        }; if let Some(v) = &s.oidc && let Some(raw) = tok && OidcVerifier::looks_like_jwt(raw) {
            let c = v.verify_jwt(raw).await.map_err(|e| { s.audit_denied("auth.oidc", "jwt", Some(slug.into()), slug, e.to_string()); ApiError(e) })?;
            if !c.is_admin {
                let deny = match c.tenant.as_deref() {
                    Some(ct) if ct != slug => Some(format!("JWT tenant '{ct}' cannot access '{slug}'")),
                    None if slug != DEFAULT_TENANT_SLUG => Some(format!("JWT missing tenant for '{slug}'")), _ => None,
                };
                if let Some(m) = deny { s.audit_denied("auth.oidc", &c.subject, Some(slug.into()), slug, &m); return Err(ApiError(DbError::Forbidden(m))); }
            }
            let mut roles = c.roles; when!(c.is_admin && !roles.iter().any(|r| r.eq_ignore_ascii_case("admin")) => roles.push("admin".into()));
            let ctx = rt.sql.tenants().authenticate_jwt_principal(slug, c.subject, roles, c.grants, &v.config().default_role, !c.has_explicit_authz_claims).await.map_err(|e| { log_d("auth.oidc", "jwt", &e); ApiError(e) })?;
            return Ok((ctx, c.is_admin, false));
        }
        let ctx = rt.sql.tenants().authenticate(slug, tok, s.auth_cfg.auth_enabled || s.oidc.is_some()).await.map_err(|e| { log_d("auth.tenant", "client", &e); ApiError(e) })?;
        Ok((ctx, false, false))
    }
    #[allow(clippy::too_many_arguments)]
    async fn start_node(
        (listener, addr, _bound): (TcpListener, SocketAddr, String), cell_id: String, role: NodeRole, engine: Arc<dyn StorageEngine>,
        primary_storage: Option<Arc<PrimaryStorage>>, (storage_cfg, txn_cfg, auth_cfg, opts): (&StorageConfig, TxnConfig, AuthConfig, ServerOptions),
        (shutdown_tx, shutdown_rx): (watch::Sender<bool>, watch::Receiver<bool>),
    ) -> DbResult<RunningNode> {
        let tls_acc = opts.tls.as_ref().map(build_tls_acceptor).transpose()?; let (tls_enabled, mut bg) = (tls_acc.is_some(), Vec::new());
        let rt = build_node_runtime(cell_id.clone(), role, engine, primary_storage, storage_cfg, txn_cfg.clone()).await?;
        let obs = build_external_http_client(4, 5)?;
        let audit = opts.audit_sink.and_then(|c| spawn_audit_sink(cell_id.clone(), c, obs.clone(), shutdown_rx.clone())).map(|(h, j)| { bg.push(j); h });
        let oidc = opts.oidc.filter(|c| c.enabled).map(|c| OidcVerifier::new(c, obs.clone())); let otel = match opts.otel {
            Some(c) => {
                let mut res_attrs = std::collections::HashMap::new();
                res_attrs.insert("simpledb.cell_id".into(), cell_id.clone());
                res_attrs.insert("simpledb.node_role".into(), role.to_string());
                let (t, j) = OtelTracer::spawn_with_resource(c, obs, shutdown_rx.clone(), res_attrs); bg.extend(j); t
            }
            None => OtelTracer::disabled(format!("simpledb-{role}")),
        };
        let mut state = make_app_state(cell_id, rt, storage_cfg.clone(), opts.client_tls, auth_cfg, oidc, txn_cfg, role, opts.diagnostics, audit, otel, shutdown_rx.clone());
        state.metrics_auth_token = opts.metrics_auth_token.filter(|s| !s.trim().is_empty());
        if opts.max_prometheus_groups > 0 { state.max_prometheus_groups = opts.max_prometheus_groups; }
        if opts.max_query_body_bytes > 0 { state.max_query_body_bytes = opts.max_query_body_bytes; }
        state.max_ingress_body_bytes = DEFAULT_MAX_INGRESS_BODY_BYTES.max(state.max_query_body_bytes.saturating_mul(2));
        if opts.max_compressed_body_bytes > 0 { state.max_compressed_body_bytes = opts.max_compressed_body_bytes; }
        if opts.max_dump_sessions_global > 0 || opts.max_dump_sessions_per_tenant > 0 {
            state.dump_sessions = DumpSessionManager::with_limits(opts.max_dump_sessions_global, opts.max_dump_sessions_per_tenant);
        }
        if let Some(mbind) = opts.metrics_bind {
            let (_, mh) = start_metrics_server(mbind, state.clone(), shutdown_rx.clone()).await?;
            bg.push(mh);
        }
        bg.push(spawn_dump_session_reaper(state.clone(), shutdown_rx.clone()));
        let router = build_router(state.clone());
        let join_handle = tokio::spawn(serve_axum_with_optional_tls(listener, router, tls_acc, shutdown_rx));
        Ok(mk_running_node(addr, tls_enabled, state, shutdown_tx, join_handle, bg))
    }
}
afns! {
    pub async fn start_primary_node_with_options(listen: SocketAddr, cell_id: impl Into<String>, storage_cfg: StorageConfig, txn_cfg: TxnConfig, auth_cfg: AuthConfig, opts: ServerOptions) -> DbResult<RunningNode> {
        let cell_id = cell_id.into();
        let bind = bind_with_url(listen, opts.tls.is_some()).await?;
        let primary = PrimaryStorage::open(storage_cfg.clone()).await?;
        let _ = primary.clear_orphan_pins(ORPHAN_PINS).await;
        let (ch, c_p) = (watch::channel(false), primary.clone());
        match start_node(bind, cell_id, NodeRole::Primary, primary.clone(), Some(primary), (&storage_cfg, txn_cfg, auth_cfg, opts), ch).await {
            Ok(node) => Ok(node), Err(e) => {
                c_p.mark_fenced(); let _ = c_p.graceful_shutdown().await;
                Err(e)
            }
        }
    }
}
const QUERY_BODY_LIMIT: usize = 72 << 20;
const COMPRESSED_WIRE_LIMIT: usize = 16 << 20;
const RAW_WIRE_LIMIT_LARGE: usize = 128 << 20;
const DEFAULT_MAX_INGRESS_BODY_BYTES: usize = 256 << 20;
const SESSION_OPEN_BODY_LIMIT: usize = 4 << 10;

/// F-02: RAII ingress body byte guard accounting buffered HTTP request bodies against
/// the server-wide ingress byte cap, per-tenant working memory counter, and global SQL budget.
struct IngressMemGuard {
    global_used: Arc<AtomicUsize>,
    global_cap: usize,
    tenant_ctr: Option<(Arc<std::sync::atomic::AtomicU64>, u64, String)>,
    sql_global: Option<Arc<simpledb_common::GlobalMemoryBudget>>,
    reserved: usize,
}
impl IngressMemGuard {
    fn for_tenant(s: &AppState, rt: &NodeRuntime, ten: &TenantContext) -> Self {
        Self {
            global_used: s.ingress_body_bytes.clone(),
            global_cap: s.max_ingress_body_bytes,
            tenant_ctr: Some((
                rt.sql.tenant_mem_counter(ten.tenant_id),
                ten.quota.max_tenant_memory_bytes.max(64u64 << 10),
                ten.tenant_slug.clone(),
            )),
            sql_global: rt.sql.global_mem_budget(),
            reserved: 0,
        }
    }
    fn try_reserve(&mut self, bytes: usize) -> DbResult<()> {
        if bytes == 0 {
            return Ok(());
        }
        let cap = self.global_cap;
        self.global_used
            .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                cur.checked_add(bytes).filter(|&n| n <= cap)
            })
            .map_err(|cur| {
                busy_err(format!(
                    "global ingress request body memory limit exceeded ({} + {bytes} > {cap} bytes)",
                    cur
                ))
            })?;
        let b64 = bytes as u64;
        if let Some((ref ctr, tcap, ref slug)) = self.tenant_ctr {
            let res = ctr.try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                cur.checked_add(b64).filter(|&n| n <= tcap)
            });
            if let Err(cur) = res {
                let _ = self
                    .global_used
                    .try_update(Ordering::AcqRel, Ordering::Relaxed, |c| {
                        Some(c.saturating_sub(bytes))
                    });
                return Err(DbError::QueryLimitExceeded(format!(
                    "tenant '{slug}' ingress request body memory quota exceeded ({} + {b64} > {tcap} bytes)",
                    cur
                )));
            }
        }
        if let Some(ref gb) = self.sql_global
            && !gb.try_reserve_sql(b64)
        {
            if let Some((ref ctr, _, _)) = self.tenant_ctr {
                let _ = ctr.try_update(Ordering::AcqRel, Ordering::Relaxed, |c| {
                    Some(c.saturating_sub(b64))
                });
            }
            let _ = self
                .global_used
                .try_update(Ordering::AcqRel, Ordering::Relaxed, |c| {
                    Some(c.saturating_sub(bytes))
                });
            return Err(DbError::QueryLimitExceeded(format!(
                "node global SQL memory budget exceeded ({} + {b64} > {} bytes)",
                gb.sql_qos_in_use_bytes(),
                gb.sql_qos_budget_bytes()
            )));
        }
        self.reserved = self.reserved.saturating_add(bytes);
        Ok(())
    }
}
impl Drop for IngressMemGuard {
    fn drop(&mut self) {
        let r = self.reserved;
        if r == 0 {
            return;
        }
        self.reserved = 0;
        let _ = self
            .global_used
            .try_update(Ordering::AcqRel, Ordering::Relaxed, |c| {
                Some(c.saturating_sub(r))
            });
        let r64 = r as u64;
        if let Some((ref ctr, _, _)) = self.tenant_ctr {
            let _ = ctr.try_update(Ordering::AcqRel, Ordering::Relaxed, |c| {
                Some(c.saturating_sub(r64))
            });
        }
        if let Some(ref gb) = self.sql_global {
            gb.release_sql(r64);
        }
    }
}

fn payload_too_large_resp(limit: usize) -> Response {
    ApiError(DbError::PayloadTooLarge(format!(
        "request body exceeds limit ({limit} bytes)"
    )))
    .into_response()
}
fn raw_wire_limit_for(s: &AppState, path: &str, compressed: bool) -> usize {
    if path.starts_with("/internal/") || path.starts_with("/v1/admin/import") || path.starts_with("/v1/dump") {
        RAW_WIRE_LIMIT_LARGE.max(s.max_query_body_bytes)
    } else if compressed {
        s.max_compressed_body_bytes
    } else {
        s.max_query_body_bytes
    }
}
async fn enforce_raw_wire_limit(State(s): SState, req: axum::extract::Request, next: axum::middleware::Next) -> Response {
    use axum::body::HttpBody;
    let compressed = req.headers().contains_key(axum::http::header::CONTENT_ENCODING);
    let cap = raw_wire_limit_for(&s, req.uri().path(), compressed);
    if req.headers().get(axum::http::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok()?.parse::<usize>().ok()).is_some_and(|n| n > cap)
    { return payload_too_large_resp(cap); }
    // Fast path: when hyper already knows the exact body length and it fits within `cap`,
    // avoid allocating `Arc<AtomicBool>` and re-boxing the body into a stream wrapper.
    if req.body().size_hint().exact().is_some_and(|n| n <= cap as u64) {
        return next.run(req).await;
    }
    let exceeded = Arc::new(AtomicBool::new(false)); let flag = exceeded.clone(); let req = req.map(move |body| {
        let (mut stream, mut seen) = (body.into_data_stream(), 0usize); Body::from_stream(futures::stream::poll_fn(move |cx| {
            use futures::Stream;
            match std::pin::Pin::new(&mut stream).poll_next(cx) {
                std::task::Poll::Ready(Some(Ok(chunk))) => {
                    seen = seen.saturating_add(chunk.len()); if seen > cap {
                        flag.store(true, Ordering::Release); return std::task::Poll::Ready(Some(Err(std::io::Error::other("payload too large"))));
                    }
                    std::task::Poll::Ready(Some(Ok(chunk)))
                }
                std::task::Poll::Ready(Some(Err(e))) => { std::task::Poll::Ready(Some(Err(std::io::Error::other(e.to_string())))) }
                std::task::Poll::Ready(None) => std::task::Poll::Ready(None), std::task::Poll::Pending => std::task::Poll::Pending,
            }
        }))
    }); let resp = next.run(req).await; if exceeded.load(Ordering::Acquire) { payload_too_large_resp(cap) } else { resp }
}
pub async fn read_body_limited(body: Body, limit: usize) -> Result<Bytes, StatusCode> {
    use axum::body::HttpBody;
    use futures::StreamExt;
    const BODY_TOTAL_TIMEOUT: Duration = Duration::from_secs(60);
    if body.size_hint().exact().is_some_and(|n| n > limit as u64) {
        return Err(StatusCode::PAYLOAD_TOO_LARGE);
    }
    tokio::time::timeout(BODY_TOTAL_TIMEOUT, async move {
        let mut stream = body.into_data_stream();
        let Some(first) = stream.next().await else { return Ok(Bytes::new()); };
        let first = first.map_err(|_| StatusCode::BAD_REQUEST)?;
        if first.len() > limit { return Err(StatusCode::PAYLOAD_TOO_LARGE); }
        let Some(second) = stream.next().await else { return Ok(first); };
        let second = second.map_err(|_| StatusCode::BAD_REQUEST)?;
        if first.len().saturating_add(second.len()) > limit { return Err(StatusCode::PAYLOAD_TOO_LARGE); }
        let mut buf = bytes::BytesMut::with_capacity(first.len() + second.len());
        buf.extend_from_slice(&first);
        buf.extend_from_slice(&second);
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|_| StatusCode::BAD_REQUEST)?;
            if buf.len().saturating_add(chunk.len()) > limit { return Err(StatusCode::PAYLOAD_TOO_LARGE); }
            buf.extend_from_slice(&chunk);
        }
        Ok(buf.freeze())
    })
    .await
    .map_err(|_| StatusCode::REQUEST_TIMEOUT)?
}
fn map_body_read_err(status: StatusCode, limit: usize) -> Response {
    if status == StatusCode::PAYLOAD_TOO_LARGE {
        payload_too_large_resp(limit)
    } else {
        status.into_response()
    }
}
async fn read_body_limited_guarded(
    body: Body,
    limit: usize,
    mut guard: IngressMemGuard,
) -> Result<(Bytes, IngressMemGuard), Response> {
    use axum::body::HttpBody;
    use futures::StreamExt;
    const BODY_TOTAL_TIMEOUT: Duration = Duration::from_secs(60);
    if body.size_hint().exact().is_some_and(|n| n > limit as u64) {
        return Err(payload_too_large_resp(limit));
    }
    let res = tokio::time::timeout(BODY_TOTAL_TIMEOUT, async move {
        let mut stream = body.into_data_stream();
        let Some(first) = stream.next().await else {
            return Ok((Bytes::new(), guard));
        };
        let first = first.map_err(|_| StatusCode::BAD_REQUEST.into_response())?;
        if first.len() > limit {
            return Err(payload_too_large_resp(limit));
        }
        if let Err(e) = guard.try_reserve(first.len()) {
            return Err(ApiError(e).into_response());
        }
        let Some(second) = stream.next().await else {
            return Ok((first, guard));
        };
        let second = second.map_err(|_| StatusCode::BAD_REQUEST.into_response())?;
        if first.len().saturating_add(second.len()) > limit {
            return Err(payload_too_large_resp(limit));
        }
        if let Err(e) = guard.try_reserve(second.len()) {
            return Err(ApiError(e).into_response());
        }
        let mut buf = bytes::BytesMut::with_capacity(first.len() + second.len());
        buf.extend_from_slice(&first);
        buf.extend_from_slice(&second);
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|_| StatusCode::BAD_REQUEST.into_response())?;
            if buf.len().saturating_add(chunk.len()) > limit {
                return Err(payload_too_large_resp(limit));
            }
            if let Err(e) = guard.try_reserve(chunk.len()) {
                return Err(ApiError(e).into_response());
            }
            buf.extend_from_slice(&chunk);
        }
        Ok((buf.freeze(), guard))
    })
    .await;
    match res {
        Ok(inner) => inner,
        Err(_) => Err(StatusCode::REQUEST_TIMEOUT.into_response()),
    }
}
async fn read_json_body<T: serde::de::DeserializeOwned>(body: Body, limit: usize) -> Result<T, Response> {
    let bytes = read_body_limited(body, limit).await.map_err(|st| map_body_read_err(st, limit))?;
    Json::<T>::from_bytes(&bytes).map(|j| j.0).map_err(IntoResponse::into_response)
}
async fn read_json_body_guarded<T: serde::de::DeserializeOwned>(
    body: Body,
    limit: usize,
    guard: IngressMemGuard,
) -> Result<(T, IngressMemGuard), Response> {
    let (bytes, guard) = read_body_limited_guarded(body, limit, guard).await?;
    let val = Json::<T>::from_bytes(&bytes).map(|j| j.0).map_err(IntoResponse::into_response)?;
    Ok((val, guard))
}
async fn read_query_request_body_guarded(
    h: &HeaderMap,
    body: Body,
    limit: usize,
    guard: IngressMemGuard,
) -> Result<(QueryRequest, IngressMemGuard), Response> {
    let is_bin = header_str(h, "content-type")
        .is_some_and(|ct| ct.split(';').next().is_some_and(|m| m.trim().eq_ignore_ascii_case(WIRE_QUERY_REQ_BIN_CONTENT_TYPE)));
    if is_bin {
        let (bytes, guard) = read_body_limited_guarded(body, limit, guard).await?;
        let req = decode_binary_query_req(&bytes).map_err(|e| ApiError(e).into_response())?;
        Ok((req, guard))
    } else {
        read_json_body_guarded(body, limit, guard).await
    }
}
async fn read_opt_json_body_guarded<T: serde::de::DeserializeOwned + Default>(
    body: Body,
    limit: usize,
    guard: IngressMemGuard,
) -> Result<(T, IngressMemGuard), Response> {
    let (bytes, guard) = read_body_limited_guarded(body, limit, guard).await?;
    if bytes.iter().all(u8::is_ascii_whitespace) {
        return Ok((T::default(), guard));
    }
    let val = Json::<T>::from_bytes(&bytes).map(|j| j.0).map_err(IntoResponse::into_response)?;
    Ok((val, guard))
}
pub async fn catch_panic_with(label: &str, req: axum::http::Request<Body>, next: axum::middleware::Next, on_panic: impl FnOnce() -> Response) -> Response {
    use futures::FutureExt;
    match std::panic::AssertUnwindSafe(next.run(req)).catch_unwind().await {
        Ok(resp) => resp, Err(p) => {
            let msg = p.downcast_ref::<&str>().copied().or_else(|| p.downcast_ref::<String>().map(String::as_str)).unwrap_or("unknown panic");
            tracing::error!("{label} panicked: {msg}"); on_panic()
        }
    }
}
async fn http_observability_mw(State(s): SState, req: axum::http::Request<Body>, next: axum::middleware::Next) -> Response {
    use tracing::Instrument;
    let route = crate::metrics::normalize_http_route(req.uri().path());
    let method = req.method().as_str().to_owned();
    let _in_flight = s.metrics.inc_http_in_flight();
    let t0 = Instant::now();
    let incoming_tc = TraceContext::from_headers_sampled(req.headers(), t0, s.otel.is_enabled(), s.otel.sample_ratio());
    let span = tracing::info_span!(
        "http_request",
        route = route,
        method = %method,
        trace_id = incoming_tc.trace_id_str()
    );
    let trace_id_str = incoming_tc.trace_id_str().to_owned();
    let resp = simpledb_sql::qos::CURRENT_TRACE_ID
        .scope(
            trace_id_str,
            crate::otel::CURRENT_TRACE.scope(incoming_tc, next.run(req).instrument(span)),
        )
        .await;
    let dur_us = t0.elapsed().as_micros() as u64;
    s.metrics.record_http_request(route, &method, resp.status().as_u16(), dur_us);
    if let Some(ErrorMetricCategory(cat)) = resp.extensions().get::<ErrorMetricCategory>() {
        s.metrics.record_error(cat);
    }
    resp
}

async fn catch_panic_mw(req: axum::http::Request<Body>, next: axum::middleware::Next) -> Response {
    let caller_tx = header_str(req.headers(), HDR_CLIENT_TX_ID).filter(|s| !s.is_empty() && s.len() <= 128).map(str::to_owned);
    let mut resp = catch_panic_with("HTTP handler", req, next, || (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": "INTERNAL_ERROR", "message": "internal server error" }))).into_response()).await;
    if !resp.headers().contains_key(HDR_CLIENT_TX_ID) && !resp.headers().contains_key("x-idempotency-replayed") {
        attach_tx_id_hdr(&mut resp, caller_tx.as_deref());
    }
    resp
}
macro_rules! add_routes { ($r:expr, $($p:literal => $h:expr),* $(,)?) => { $r $(.route($p, $h))* }; }
fns! {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn make_app_state(cell_id: String, rt: Arc<NodeRuntime>, storage_cfg: StorageConfig, client_tls: Option<ClientTlsConfig>, auth_cfg: AuthConfig, oidc: Option<Arc<OidcVerifier>>, txn_cfg: TxnConfig, role: NodeRole, diag: DiagnosticsConfig, audit: Option<crate::AuditSinkHandle>, otel: OtelTracer, shutdown_rx: watch::Receiver<bool>) -> AppState {
        let max_groups = std::env::var("SIMPLEDB_MAX_PROMETHEUS_GROUPS").ok().and_then(|v| v.parse().ok()).unwrap_or(128);
        let diagnostics = DiagnosticsStore::new_with_sink(diag, audit);
        let _ = rt.sql.statement_stats.set(diagnostics.clone());
        AppState { native_identity: None, native_cluster: None, cell_id, runtime: Arc::new(RwLock::new(rt)), storage_cfg, client_tls, auth_cfg, oidc, txn_cfg, quotas: QuotaEnforcer::new(), metrics: ServerMetrics::new(role), metrics_auth_token: None, max_prometheus_groups: max_groups, max_query_body_bytes: QUERY_BODY_LIMIT, max_compressed_body_bytes: COMPRESSED_WIRE_LIMIT, max_ingress_body_bytes: DEFAULT_MAX_INGRESS_BODY_BYTES, ingress_body_bytes: Default::default(), diagnostics, otel, shutting_down: Default::default(), idem_locks: Default::default(), dump_sessions: DumpSessionManager::new(), shutdown_rx, detached_ops: Default::default() }
    }
    fn wrap_idem(h: &str, b: Value, tx_receipt_id: Option<String>) -> Bytes {
        let envelope = IdemEnvelope { h: h.into(), b, script_step: false };
        Bytes::from(serde_json::to_vec(&HttpReceipt { envelope, tx_receipt_id }).unwrap_or_default())
    }
    fn decode_idem_replay(cached: Bytes, scope: &str, eh: &str, lsn: Lsn) -> Result<Option<IdemReplay>, ApiError> {
        let mut replay = IdemReplay { body: cached, content_type: "application/json", lsn, tx_receipt_id: None };
        let Ok(HttpReceipt { envelope: mut env, tx_receipt_id }) = serde_json::from_slice(&replay.body) else { return Ok(Some(replay)); };
        api_bail_if!(env.h != eh, sem_err("Idempotency-Key reused with different request payload or privileges"));
        ret_if!(env.script_step, Ok(None));
        replay.tx_receipt_id = tx_receipt_id;
        if scope == "query_stream" && let Value::String(ndjson) = env.b {
            // BUG-136: Patch line-1 NDJSON `StreamHeader.lsn` with committed `lsn`.
            let patched = if let Some((first, rest)) = ndjson.split_once('\n') && let Ok(mut hdr) = serde_json::from_str::<Value>(first) && let Some(o) = hdr.as_object_mut() && o.contains_key("lsn") {
                o.insert("lsn".into(), json!(lsn)); format!("{}\n{rest}", serde_json::to_string(&hdr).unwrap_or_else(|_| first.into()))
            } else { ndjson };
            replay.body = Bytes::from(patched);
            replay.content_type = "application/x-ndjson";
            return Ok(Some(replay));
        }
        // Whole scripts are recorded in a later transaction, after each statement
        // already has its own LSN. Atomic requests instead store placeholders.
        if scope == "query" && env.b.get("results").and_then(Value::as_array).is_some_and(|a| !a.is_empty()) {
            replay.lsn = env.b["lsn"].as_u64().ok_or_else(|| ApiError(sem_err("invalid script receipt LSN")))?;
        } else if let Some(o) = env.b.as_object_mut() {
            for k in ["lsn", "commit_lsn"] { if o.contains_key(k) { o.insert(k.into(), json!(lsn)); } }
            if let Some(a) = o.get_mut("results").and_then(Value::as_array_mut) { for r in a { if let Some(ro) = r.as_object_mut() { ro.insert("lsn".into(), json!(lsn)); } } }
        }
        replay.body = Bytes::from(serde_json::to_vec(&env.b).unwrap_or_default());
        Ok(Some(replay))
    }
    pub fn build_router_no_cors(state: AppState) -> Router {
        build_router_no_cors_with_extra(state, Router::new())
    }
    pub fn build_router_no_cors_with_extra(state: AppState, extra: Router) -> Router {
        let state = Arc::new(state);
        let q_routes = add_routes! { Router::new(), "/v1/query" => post(handle_query), "/v1/query/batch" => post(handle_query_batch), "/v1/tx/batch" => post(handle_tx_batch) };
        let stream = Router::new().route("/v1/query/stream", post(handle_query_stream));
        add_routes! { Router::new(),
            "/v1/prepare" => get(handle_list_prepared).post(handle_prepare), "/v1/prepare/{stmt_id}" => delete(handle_deallocate_prepared),
            "/v1/execute" => post(handle_execute_prepared), "/v1/auth/oidc/config" => get(handle_auth_oidc_config),
            "/v1/auth/me" => get(handle_auth_me), "/v1/sessions" => post(open_sql_session), "/v1/sessions/{id}" => delete(close_sql_session),
            "/v1/sessions/{id}/config" => post(handle_session_config),
            "/v1/schema" => get(handle_schema), "/v1/dump/sessions" => post(handle_dump_session_create),
            "/v1/dump/sessions/{session_id}/scan" => post(handle_dump_session_scan), "/v1/dump/sessions/{session_id}" => delete(handle_dump_session_close),
            "/v1/tx/begin" => post(handle_tx_begin), "/v1/tx/commit" => post(handle_tx_commit), "/v1/tx/rollback" => post(handle_tx_rollback),
            "/v1/tx/status/{tx_id}" => get(handle_tx_status),
            "/v1/health" => get(handle_health), "/v1/ready" => get(handle_health), "/v1/metrics" => get(handle_metrics),
            "/v1/openapi.json" => get(handle_openapi_json), "/v1/docs" => get(handle_docs_html),
            "/ui" => get(handle_ui_index), "/ui/" => get(handle_ui_index), "/ui/{*path}" => get(handle_ui_wildcard),
            "/v1/admin/tenants" => get(handle_list_tenants).post(handle_create_tenant),
            "/v1/admin/tenants/{slug}" => get(handle_get_tenant).patch(handle_update_tenant).delete(handle_delete_tenant),
            "/v1/admin/tenants/{slug}/keys" => post(handle_issue_key), "/v1/admin/tenants/{slug}/keys/{key_id}" => delete(handle_revoke_key),
            "/v1/admin/tenants/{slug}/roles" => get(handle_list_roles).post(handle_upsert_role), "/v1/admin/tenants/{slug}/roles/{role_name}" => delete(handle_delete_role),
            "/v1/admin/compact" => post(handle_admin_compact), "/v1/admin/diagnostics/slow-queries" => get(handle_diag_slow_queries),
            "/v1/admin/diagnostics/config" => patch(handle_diag_update_config), "/v1/admin/diagnostics/locks" => get(handle_diag_locks),
            "/v1/admin/diagnostics/deadlocks" => get(handle_diag_deadlocks), "/v1/admin/diagnostics/txns" => get(handle_diag_txns),
            "/v1/admin/diagnostics/txns/{tx_id}/kill" => post(handle_diag_kill_txn), "/v1/admin/diagnostics/audit" => get(handle_diag_audit),
            "/v1/admin/diagnostics/log-level" => get(handle_diag_get_log_level).patch(handle_diag_set_log_level),
            "/v1/admin/diagnostics/statements" => get(handle_diag_statements),
            "/v1/admin/diagnostics/statements/reset" => post(handle_diag_statements_reset),
            "/v1/admin/diagnostics/queries" => get(handle_diag_queries),
            "/v1/admin/diagnostics/queries/{query_id}/kill" => post(handle_diag_kill_query),
            "/v1/admin/cluster/status" => get(handle_admin_cluster_status),
            "/v1/admin/cluster/overview" => get(handle_admin_cluster_overview),
            "/v1/admin/jobs/indexes" => get(handle_admin_index_jobs), "/v1/admin/pitr/clone" => post(handle_admin_pitr_clone),
        }.merge(q_routes).layer(CompressionLayer::new().compress_when(SizeAbove::new(4096)))
        .merge(stream).layer(RequestDecompressionLayer::new())
        .with_state(state.clone())
        .merge(extra)
        .layer(axum::middleware::from_fn_with_state(state.clone(), http_observability_mw))
        .layer(axum::middleware::from_fn_with_state(state, enforce_raw_wire_limit)).layer(axum::middleware::from_fn(catch_panic_mw))
    }
    /// SEC-13: Build a CORS layer that defaults to same-origin (no wildcard `Access-Control-Allow-Origin: *`)
    /// unless `SIMPLEDB_CORS_ALLOWED_ORIGINS` is explicitly configured (`"*"` or comma-separated origins).
    pub fn build_cors_layer(expose: &[axum::http::HeaderName]) -> CorsLayer {
        let mut layer = match std::env::var("SIMPLEDB_CORS_ALLOWED_ORIGINS")
            .ok()
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
        {
            Some(v) if v == "*" => CorsLayer::permissive(),
            Some(v) => {
                let origins: Vec<axum::http::HeaderValue> = v
                    .split(',')
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .filter_map(|s| axum::http::HeaderValue::from_str(s).ok())
                    .collect();
                if origins.is_empty() {
                    CorsLayer::new()
                } else {
                    CorsLayer::new()
                        .allow_origin(origins)
                        .allow_methods(tower_http::cors::Any)
                        .allow_headers(tower_http::cors::Any)
                }
            }
            None => CorsLayer::new(),
        };
        if !expose.is_empty() {
            layer = layer.expose_headers(expose.to_vec());
        }
        layer
    }
    pub fn build_router(state: AppState) -> Router {
        build_router_no_cors(state).layer(build_cors_layer(&[]))
    }
    fn validate_tx_token(s: &AppState, rt: &NodeRuntime, ten: &TenantContext, raw: &str) -> Result<TxId, ApiError> {
        let tok = TxToken::decode(raw)?;
        api_bail_if!(tok.cell_id != s.cell_id, DbError::TransactionNotFound(format!("transaction token belongs to cell '{}', not '{}'", tok.cell_id, s.cell_id)));
        let cur = rt.sql.storage().writer_epoch();
        api_bail_if!(rt.role == NodeRole::Primary && tok.writer_epoch != cur, DbError::TransactionNotFound(format!("transaction token from stale writer_epoch {} (current {cur}); retry transaction", tok.writer_epoch)));
        rt.sql.txn_manager().verify_tx_owner(ten.tenant_id, tok.tx_id, &ten.principal)?; Ok(tok.tx_id)
    }
    fn opt_tx_id(s: &AppState, rt: &NodeRuntime, ten: &TenantContext, h: &HeaderMap, body_tx: Option<&str>) -> Result<Option<TxId>, ApiError> {
        body_tx.or_else(|| header_str(h, HDR_TX_ID)).filter(|r| !r.is_empty()).map(|r| validate_tx_token(s, rt, ten, r)).transpose()
    }
    fn sql_session_hdr(h: &HeaderMap) -> Result<Option<Uuid>, ApiError> { header_str(h, "x-db-session-id").map(|s| Uuid::parse_str(s).map_err(|_| ApiError(sem_err("invalid SQL session ID")))).transpose() }
    fn check_batch_len(n: usize, kind: &str) -> Result<(), ApiError> { api_bail_if!(n > MAX_BATCH_STATEMENTS, DbError::QueryLimitExceeded(format!("{kind} exceeds maximum statement limit ({MAX_BATCH_STATEMENTS})"))); Ok(()) }
    fn resolve_wait_lsn(h: &HeaderMap, min: Option<Lsn>, as_of: Option<Lsn>) -> Option<Lsn> { [min.or_else(|| extract_u64_header(h, HDR_MIN_LSN)), as_of.or_else(|| extract_u64_header(h, HDR_AS_OF_LSN))].into_iter().flatten().max() }
    fn make_query_idem_fmt(ik: Option<(String, String)>, role: NodeRole, receipt: &Option<String>) -> Option<QueryIdemFmt> {
        ik.map(|(k, h)| {
            let id = receipt.clone();
            let fmt = move |out: &ExecutionOutput| {
                let body = serde_json::to_value(QueryResponse::from_output(out.clone(), role, 0.0)).unwrap_or_default();
                wrap_idem(&h, body, id)
            };
            (k, Box::new(fmt) as _)
        })
    }
    fn tenant_summary(rt: &NodeRuntime, m: &simpledb_catalog::TenantMeta) -> TenantSummary { TenantSummary::from_meta(m, rt.sql.tenants().approx_storage_bytes(m.tenant_id)) }
    fn attach_lsn_pair(resp: &mut Response, rt: &NodeRuntime) { attach_db_headers(resp, rt.sql.storage().visible_lsn(), rt.role, 0.0); attach_durable_lsn_header(resp, rt.sql.storage().durable_lsn()); }
    fn query_bin_mode(h: &HeaderMap) -> BinRespMode {
        match header_str(h, "accept") {
            Some(v) if v == WIRE_QUERY_BIN_CONTENT_TYPE_V3 || v == WIRE_MULTI_BIN_CONTENT_TYPE_V2 => BinRespMode::V3,
            Some(v) if v == simpledb_common::codec::WIRE_QUERY_BIN_CONTENT_TYPE || v == WIRE_MULTI_BIN_CONTENT_TYPE => BinRespMode::V1,
            _ => BinRespMode::None,
        }
    }
    #[allow(clippy::too_many_arguments)]
    fn finish_single_sql(s: &AppState, tr: TenantReq, route: (&'static str, &'static str), db: &str, lbl: &str, is_ddl: bool, bin_mode: BinRespMode, res: DbResult<ExecutionOutput>) -> Response {
        let out = match res { Ok(o) => o, Err(e) => return tr.err_resp_sql(s, route, (db, lbl), e, 0, None) }; if out.executed_ddl || is_ddl { tr.audit_ddl(s, db, lbl); }
        let (rows, lsn, ms) = (out.rows.len() as u64, out.lsn, tr.exec_ms());
        let kind_idx = if out.executed_ddl || is_ddl { 2 } else { usize::from(tr.is_write) };
        let (mut resp, attach_legacy_meta) = if bin_mode == BinRespMode::V3
            && out.results.is_empty()
            && let Ok(bin) = simpledb_common::codec::encode_binary_query_resp_v3(
                &out.columns,
                &out.rows,
                out.rows_affected,
                out.last_insert_id,
                out.lsn,
                0,
                out.new_database.as_deref(),
                out.rows_changed,
                &out.warnings,
                out.tx_committed_implicitly,
            )
        {
            (
                Response::builder()
                    .status(StatusCode::OK)
                    .header(
                        axum::http::header::CONTENT_TYPE,
                        axum::http::HeaderValue::from_static(WIRE_QUERY_BIN_CONTENT_TYPE_V3),
                    )
                    .body(Body::from(bin))
                    .unwrap(),
                false,
            )
        } else if bin_mode == BinRespMode::V1
            && out.results.is_empty()
            && let Ok(bin) = simpledb_common::codec::encode_binary_query_resp(
                &out.columns,
                &out.rows,
                out.rows_affected,
                out.last_insert_id,
                out.lsn,
                0,
                out.new_database.as_deref(),
            )
        {
            (
                Response::builder()
                    .status(StatusCode::OK)
                    .header(
                        axum::http::header::CONTENT_TYPE,
                        axum::http::HeaderValue::from_static(
                            simpledb_common::codec::WIRE_QUERY_BIN_CONTENT_TYPE,
                        ),
                    )
                    .body(Body::from(bin))
                    .unwrap(),
                true,
            )
        } else {
            (encode_query_response_json(&out, tr.rt.role, ms), true)
        };
        if attach_legacy_meta {
            attach_query_meta_headers(&mut resp, out.rows_changed, &out.warnings, out.tx_committed_implicitly);
        }
        tr.finish_ok_kind_profile(s, route, (db, lbl), (rows, lsn), kind_idx, out.exec_profile.as_ref(), resp)
    }
    fn encode_stream_hdr_parts(columns: &[simpledb_common::ColumnMeta], lsn: Lsn, role: NodeRole, rows_affected: u64) -> Bytes {
        use bytes::{BufMut, BytesMut};
        let mut buf = BytesMut::with_capacity(256);
        let _ = serde_json::to_writer((&mut buf).writer(), &json!({"columns": columns, "lsn": lsn, "node_role": role, "rows_affected": rows_affected}));
        buf.put_u8(b'\n'); buf.freeze()
    }
    fn encode_stream_hdr(o: &ExecutionOutput, role: NodeRole) -> Vec<u8> {
        encode_stream_hdr_parts(&o.columns, o.lsn, role, o.rows_affected).to_vec()
    }
    fn push_ndjson_rows(dst: &mut Vec<u8>, rows: &[Vec<simpledb_common::Datum>]) -> Result<(), serde_json::Error> {
        for r in rows { serde_json::to_writer(&mut *dst, r)?; dst.push(b'\n'); }
        Ok(())
    }
    fn encode_ndjson_batch(buf: &mut bytes::BytesMut, rows: &[Vec<simpledb_common::Datum>]) -> Result<Bytes, serde_json::Error> {
        use bytes::BufMut;
        buf.clear(); for r in rows { serde_json::to_writer((&mut *buf).writer(), r)?; buf.put_u8(b'\n'); }
        Ok(buf.split().freeze())
    }
    fn mk_running_node(addr: SocketAddr, tls_enabled: bool, state: AppState, shutdown_tx: watch::Sender<bool>, join_handle: JoinHandle<()>, bg_handles: Vec<JoinHandle<()>>) -> RunningNode {
        RunningNode { addr, tls_enabled, state, shutdown_tx, join_handle, bg_handles }
    }
    fn rows_mem_bytes(rows: &[Vec<simpledb_common::Datum>], extra: u64) -> u64 {
        rows.iter().map(|r| simpledb_sql::qos::approx_row_bytes(r)).sum::<u64>().saturating_add(extra)
    }
    fn raw_qopts(r: &QueryRequest) -> RawOpts<'_> { (r.tx_id.as_deref(), r.durability, r.min_lsn, r.as_of_lsn, r.timeout_ms) }
    fn attach_tx_id_hdr(resp: &mut Response, tx_id: Option<&str>) {
        let assigned = tx_id.and_then(crate::native::receipt::response_id);
        if let Some(id) = assigned.as_deref().or(tx_id) && let Ok(v) = axum::http::HeaderValue::from_str(id) {
            resp.headers_mut().insert(HDR_CLIENT_TX_ID, v);
        }
    }
    fn mk_qopts(s: &AppState, tr: &TenantReq, h: &HeaderMap, db: String, (tx, dur, min, as_of, tmo): RawOpts<'_>) -> Result<QueryRequestOpts, ApiError> {
        Ok(QueryRequestOpts {
            session_id: sql_session_hdr(h)?, database: db, tx_id: opt_tx_id(s, &tr.rt, &tr.tenant, h, tx)?, durability: extract_durability(h, dur),
            min_lsn: min.or_else(|| extract_u64_header(h, HDR_MIN_LSN)), as_of_lsn: as_of.or_else(|| extract_u64_header(h, HDR_AS_OF_LSN)),
            idempotency_key: None, timeout_ms: tmo.or_else(|| extract_u64_header(h, HDR_TIMEOUT_MS)), require_read_only: !tr.is_write, tx_receipt_id: None,
        })
    }
    fn mk_batch_qopts(session_id: Option<Uuid>, database: String, durability: Durability, min_lsn: Option<Lsn>, as_of_lsn: Option<Lsn>, timeout_ms: Option<u64>, require_read_only: bool) -> QueryRequestOpts {
        QueryRequestOpts { session_id, database, tx_id: None, durability, min_lsn, as_of_lsn, idempotency_key: None, timeout_ms, require_read_only, tx_receipt_id: None }
    }
    fn mk_qbatch_resp(results: Vec<QueryResponse>, lsn: Lsn, node_role: NodeRole, duration_ms: f64) -> Response { Json(QueryBatchResponse { results, lsn, node_role, duration_ms }).into_response() }
    fn mk_begin_tx_resp(tx_id: String, read_lsn: Lsn, expires_in_secs: u64, node_role: NodeRole) -> Response { Json(BeginTxResponse { tx_id, read_lsn, expires_in_secs, node_role }).into_response() }
    fn mk_commit_tx_resp(commit_lsn: Lsn, duration_ms: f64) -> CommitTxResponse { CommitTxResponse { commit_lsn, duration_ms } }
    fn mk_batch_tx_resp(results: Vec<QueryResponse>, commit_lsn: Lsn, duration_ms: f64) -> BatchTxResponse { BatchTxResponse { results, commit_lsn, duration_ms } }
    #[allow(clippy::too_many_arguments)] fn mk_schema_resp(ten: &TenantContext, db: String, dbs: Vec<simpledb_catalog::DatabaseSchema>, tbls: Vec<simpledb_catalog::TableSchema>, views: Vec<simpledb_catalog::ViewSchema>, trigs: Vec<simpledb_catalog::TriggerSchema>, lsn: Lsn, as_of_lsn: Option<Lsn>, node_role: NodeRole) -> SchemaResponse {
        SchemaResponse {
            tenant: ten.tenant_slug.clone(), databases: dbs.into_iter().filter(|d| ten.can_see_database(&d.name)).map(|d| d.name).collect(),
            tables: tbls.iter()
                .filter(|t| !is_internal_shadow_table(t) && ten.can_see_table(&db, &t.name)).map(TableSchemaSummary::from_schema)
                .collect(),
            views: views.iter().filter(|v| ten.can_see_table(&db, &v.name)).map(ViewSchemaSummary::from_schema).collect(),
            triggers: trigs.iter().filter(|t| ten.can_see_table(&db, &t.table_name)).map(TriggerSchemaSummary::from_schema).collect(),
            current_database: db, lsn, as_of_lsn, node_role,
        }
    }
}
fn require_tx_raw<'a>(h: &'a HeaderMap, body_tx: Option<&'a str>) -> Result<&'a str, ApiError> {
    body_tx.or_else(|| header_str(h, HDR_TX_ID)).ok_or_else(|| ApiError(DbError::TransactionNotFound("missing tx_id".into())))
}
async fn prep_opts_idem<T: Serialize>(
    s: &AppState, tr: &TenantReq, h: &HeaderMap, (db, scope, is_w): (String, &str, bool), raw_o: RawOpts<'_>, payload: &T,
) -> Result<Result<OptsIdemOut, Response>, ApiError> {
    let mut opts = mk_qopts(s, tr, h, db, raw_o)?; let use_ik = is_w && opts.tx_id.is_none();
    match tr.resolve_idem(s, h, scope, use_ik, payload).await? {
        Ok((pair, g)) => { opts.idempotency_key = pair.as_ref().map(|(ik, _)| ik.clone()); Ok(Ok((opts, pair, g))) }
        Err(replay) => Ok(Err(replay)),
    }
}
/// F-07: RAII guard ensuring piggybacked `begin_tx` transactions are rolled back cleanly
/// if the HTTP handler future is dropped/cancelled (e.g. client disconnect / HTTP/2 RST_STREAM).
struct PiggybackTxGuard {
    tm: Arc<TxnManager>,
    tid: TenantId,
    detached: Arc<(AtomicUsize, Notify)>,
    tx: Option<(TxId, String)>,
}
impl PiggybackTxGuard {
    fn arm(tm: Arc<TxnManager>, tid: TenantId, detached: Arc<(AtomicUsize, Notify)>, tx_id: TxId, encoded: String) -> Self {
        Self { tm, tid, detached, tx: Some((tx_id, encoded)) }
    }
    fn disarm(mut self) -> Option<String> {
        self.tx.take().map(|(_, enc)| enc)
    }
    async fn rollback_now(mut self) {
        if let Some((tx_id, _)) = self.tx.take() {
            let _ = self.tm.rollback(self.tid, tx_id).await;
        }
    }
}
impl Drop for PiggybackTxGuard {
    fn drop(&mut self) {
        if let Some((tx_id, _)) = self.tx.take()
            && let Ok(h) = tokio::runtime::Handle::try_current()
        {
            let tm = self.tm.clone();
            let tid = self.tid;
            let detached = self.detached.clone();
            detached.0.fetch_add(1, Ordering::SeqCst);
            h.spawn(async move {
                let _ = tm.rollback(tid, tx_id).await;
                if detached.0.fetch_sub(1, Ordering::SeqCst) == 1 {
                    detached.1.notify_waiters();
                }
            });
        }
    }
}

/// F-05: Bit mask for `NO_BACKSLASH_ESCAPES` matching `simpledb_sql::session::MODE_NO_BACKSLASH_ESCAPES`.
const MODE_NO_BACKSLASH_ESCAPES: u32 = 1 << 17;

fn session_has_no_bs(rt: &NodeRuntime, tid: TenantId, h: &HeaderMap) -> Result<bool, ApiError> {
    Ok(rt.sql.session_no_backslash_escapes(tid, sql_session_hdr(h)?))
}

#[inline(never)]
fn exec_sql_with_idem_boxed<'a>(
    sql_eng: &'a SqlEngine,
    tenant: &'a TenantContext,
    opts: QueryRequestOpts,
    sql: &'a str,
    params: &'a [simpledb_common::Datum],
    fmt: Option<QueryIdemFmt>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = DbResult<ExecutionOutput>> + Send + 'a>> {
    Box::pin(sql_eng.execute_with_idem(tenant, opts, sql, params, fmt))
}

#[inline(never)]
#[allow(clippy::too_many_arguments)]
fn exec_create_index_online_boxed<'a>(
    sql_eng: &'a SqlEngine,
    tenant: &'a TenantContext,
    db: &'a str,
    sql: &'a str,
    async_ddl: bool,
    timeout_ms: Option<u64>,
    fmt: Option<QueryIdemFmt>,
    tx_receipt_id: Option<String>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = DbResult<ExecutionOutput>> + Send + 'a>> {
    Box::pin(sql_eng.execute_create_index_online_with_receipt(
        tenant,
        db,
        sql,
        async_ddl,
        timeout_ms,
        fmt,
        tx_receipt_id,
    ))
}

#[inline(never)]
fn exec_sql_script_boxed<'a>(
    sql_eng: &'a SqlEngine,
    tenant: &'a TenantContext,
    opts: QueryRequestOpts,
    parts: &'a [&'a str],
    params: &'a [simpledb_common::Datum],
    idem_hash: Option<&'a str>,
    out: &'a mut ExecutionOutput,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = DbResult<()>> + Send + 'a>> {
    Box::pin(simpledb_storage::engine::MULTI_STMT.scope(
        (),
        sql_eng.execute_script(tenant, opts, parts, params, idem_hash, out),
    ))
}

afns! {
    async fn handle_query(State(s): SState, caller: CallerTrust, h: HeaderMap, body: Body) -> ApiRes {
        let mut pre = TenantReq::prepare(&s, &h, None, resolve_wait_lsn(&h, None, None)).await?;
        let mut sess_hdrs = parse_session_headers(&h)?;
        let (req, _ingress_guard): (QueryRequest, _) = match read_query_request_body_guarded(
            &h,
            body,
            s.max_query_body_bytes,
            IngressMemGuard::for_tenant(&s, &pre.rt, &pre.tenant),
        ).await { Ok(r) => r, Err(r) => return Ok(r) };
        let no_bs = session_has_no_bs(&pre.rt, pre.tenant.tenant_id, &h)?;
        let (parts, base_kind) = (
            split_sql_statements_ext(&req.sql, no_bs)?,
            classify_sql_ext(&req.sql, no_bs),
        );
        let wait = resolve_wait_lsn(&h, req.min_lsn, req.as_of_lsn);
        TenantReq::wait_lsn(&s, &mut pre, wait, &h).await?;
        let (kind, qcost) = if let Some(p) = &parts { (base_kind, Some(p.len() as u32)) } else {
            (if base_kind == StatementKind::Prepared { pre.rt.sql.resolve_sql_exec_kind(&pre.tenant, &req.sql) } else { base_kind }, Some(1))
        }; let fin_w = if parts.is_some() { kind != StatementKind::ReadOnly } else { matches!(kind, StatementKind::Write | StatementKind::Ddl) }
            || req.begin_tx.as_ref().is_some_and(|b| !b.read_only.unwrap_or_else(|| pre.tenant.is_read_only()));
        let mut tr = TenantReq::finalize(&s, pre, (fin_w, qcost, false)).await?;
        let (is_w, db) = (matches!(kind, StatementKind::Write | StatementKind::Ddl), extract_database(&h, req.database.as_deref()));
        let async_ddl = header_str(&h, "x-db-async-ddl").is_some_and(|v| v.eq_ignore_ascii_case("true") || v == "1");
        let (mut opts, ik_pair, _ig) = or_replay!(prep_opts_idem(&s, &tr, &h, (db.clone(), "query", is_w && req.begin_tx.is_none()), raw_qopts(&req), &(&req.sql, &req.params, &db, async_ddl)).await?);
        let had_explicit_session = opts.session_id.is_some();
        enforce_session_header_trust(&mut sess_hdrs, caller, &tr.tenant, tr.used_signed, had_explicit_session);
        let _ephem_sess = apply_or_open_session_headers(&tr.rt, &tr.tenant, &mut opts.session_id, &sess_hdrs)?;
        let mut piggyback_tx: Option<PiggybackTxGuard> = None;
        if let Some(ref btx) = req.begin_tx
            && opts.tx_id.is_none()
            && parts.is_none()
            && kind != StatementKind::Ddl
        {
            tr.rt.sql.storage().ensure_snapshot().await?;
            let eff_ro = btx.read_only.unwrap_or_else(|| tr.tenant.is_read_only()) || tr.tenant.is_read_only();
            let tm = tr.rt.sql.txn_manager().clone();
            let (tok, _) = tm.begin(
                &tr.tenant,
                btx.isolation.unwrap_or(IsolationLevel::RepeatableRead),
                eff_ro,
            )?;
            opts.tx_id = Some(tok.tx_id);
            piggyback_tx = Some(PiggybackTxGuard::arm(tm, tr.tenant.tenant_id, s.detached_ops.clone(), tok.tx_id, tok.encode()));
        }
        let client_tx_pair = tr.client_tx_id(&h, is_w && opts.tx_id.is_none(), parts.is_some(), &ik_pair);
        let client_tx_pub = client_tx_pair.as_ref().map(|(p, _)| p.clone());
        let client_tx_store = client_tx_pair.map(|(_, st)| st);
        opts.tx_receipt_id = client_tx_store;
        if let Some(parts) = parts {
            let tm = tr.rt.sql.txn_manager();
            // SRV-P0-1: Pre-check `script:0:{ik}` hash before running any prefix statement.
            if let Some((ik, hash)) = &ik_pair && let Some((raw, _)) = tm.lookup_idempotency_with_lsn(tr.tenant.tenant_id, &format!("script:0:{ik}")).await? && let Ok(env) = serde_json::from_slice::<IdemEnvelope>(&raw) && env.h != *hash {
                return Err(ApiError(sem_err("Idempotency-Key reused with different request payload or privileges")));
            }
            let mut out = ExecutionOutput::empty_ok(0);
            let res = exec_sql_script_boxed(
                &tr.rt.sql,
                &tr.tenant,
                opts,
                &parts,
                &req.params,
                ik_pair.as_ref().map(|(_, h)| h.as_str()),
                &mut out,
            )
            .await;
            let (mut cur_db, mut rows) = (db.as_str(), 0u64); for (&stmt, r) in parts.iter().zip(&out.results) {
                when!(r.executed_ddl => tr.audit_ddl(&s, cur_db, stmt)); if let Some(ndb) = &r.new_database { cur_db = ndb; }
                rows += r.rows.len() as u64;
            }
            if let Err(err) = res { return Ok(tr.err_resp_sql(&s, ("simpledb.query", "/v1/query"), (&db, &req.sql), err, out.lsn, Some(out.results.len() + 1))); }
            let lsn = out.lsn;
            let bin_mode = query_bin_mode(&h);
            // SRV-P0-1: Persist whole-script `IdemEnvelope { script_step: false }` under root `ik`.
            if let Some((ik, hash)) = ik_pair {
                let resp_json = QueryResponse::from_output(out.clone(), tr.rt.role, tr.exec_ms());
                if let Ok(val) = serde_json::to_value(&resp_json) {
                    let id = client_tx_pub.filter(|id| header_str(&h, HDR_CLIENT_TX_ID) == Some(id.as_str()));
                    let _ = tm.store_idempotency_receipt(tr.tenant.tenant_id, &ik, wrap_idem(&hash, val, id)).await;
                }
            }
            let http_resp = if bin_mode == BinRespMode::V3
                && let Ok(bin) = encode_binary_multi_resp_v2(&out.results, lsn, 0)
            {
                Response::builder()
                    .status(StatusCode::OK)
                    .header(
                        axum::http::header::CONTENT_TYPE,
                        axum::http::HeaderValue::from_static(WIRE_MULTI_BIN_CONTENT_TYPE_V2),
                    )
                    .body(Body::from(bin))
                    .unwrap()
            } else if bin_mode == BinRespMode::V1
                && let Ok(bin) = encode_binary_multi_resp(&out.results, lsn, 0)
            {
                Response::builder()
                    .status(StatusCode::OK)
                    .header(
                        axum::http::header::CONTENT_TYPE,
                        axum::http::HeaderValue::from_static(WIRE_MULTI_BIN_CONTENT_TYPE),
                    )
                    .body(Body::from(bin))
                    .unwrap()
            } else {
                Json(QueryResponse::from_output(out, tr.rt.role, tr.exec_ms())).into_response()
            };
            return Ok(tr.finish_ok(&s, ("simpledb.query", "/v1/query"), (&db, &req.sql), (rows, lsn), http_resp));
        }
        let fmt = make_query_idem_fmt(ik_pair, tr.rt.role, &client_tx_pub);
        let res = if kind == StatementKind::Ddl && opts.tx_id.is_none() && opts.as_of_lsn.is_none() && !had_explicit_session && tr.rt.sql.is_create_index_sql(&req.sql) {
            drop(tr._wgate.take());
            exec_create_index_online_boxed(&tr.rt.sql, &tr.tenant, &db, &req.sql, async_ddl, opts.timeout_ms, fmt, opts.tx_receipt_id).await
        } else {
            exec_sql_with_idem_boxed(&tr.rt.sql, &tr.tenant, opts, &req.sql, &req.params, fmt).await
        };
        let bin_mode = query_bin_mode(&h);
        let pb_tok = match (&res, piggyback_tx) {
            (Ok(_), Some(guard)) => guard.disarm(),
            (Err(_), Some(guard)) => {
                guard.rollback_now().await;
                None
            }
            _ => None,
        };
        let mut resp = finish_single_sql(&s, tr, ("simpledb.query", "/v1/query"), &db, &req.sql, kind == StatementKind::Ddl, bin_mode, res);
        attach_tx_id_hdr(&mut resp, client_tx_pub.as_deref());
        if let Some(tok) = pb_tok
            && let Ok(hv) = axum::http::HeaderValue::from_str(&tok)
        {
            resp.headers_mut().insert(HDR_TX_ID, hv);
        }
        Ok(resp)
    }
    async fn handle_query_batch(State(s): SState, caller: CallerTrust, h: HeaderMap, body: Body) -> ApiRes {
        let mut pre = TenantReq::prepare(&s, &h, None, resolve_wait_lsn(&h, None, None)).await?;
        let mut sess_hdrs = parse_session_headers(&h)?;
        let (req, _ingress_guard): (QueryBatchRequest, _) = match read_json_body_guarded(
            body,
            s.max_query_body_bytes,
            IngressMemGuard::for_tenant(&s, &pre.rt, &pre.tenant),
        ).await { Ok(r) => r, Err(r) => return Ok(r) };
        check_batch_len(req.queries.len(), "query batch")?;
        let no_bs = session_has_no_bs(&pre.rt, pre.tenant.tenant_id, &h)?;
        let has_w = req.queries.iter().any(|q| matches!(classify_sql_ext(&q.sql, no_bs), StatementKind::Write | StatementKind::Ddl));
        let has_p = !has_w && req.queries.iter().any(|q| classify_sql_ext(&q.sql, no_bs) == StatementKind::Prepared);
        let as_of = req.as_of_lsn.or_else(|| extract_u64_header(&h, HDR_AS_OF_LSN));
        let (min_req, qcost) = (resolve_wait_lsn(&h, req.min_lsn, req.as_of_lsn), Some(req.queries.len().max(1) as u32));
        TenantReq::wait_lsn(&s, &mut pre, min_req, &h).await?; let is_w = if has_p {
            let sqls: Vec<_> = req.queries.iter().map(|q| q.sql.as_str()).collect(); pre.rt.sql.resolve_batch_has_write(&pre.tenant, &sqls)
        } else { has_w }; let tr = TenantReq::finalize(&s, pre, (is_w, qcost, false)).await?;
        let (mut db, dur, mut sess_id) = (extract_database(&h, req.database.as_deref()), extract_durability(&h, req.durability), sql_session_hdr(&h)?);
        let had_explicit_session = sess_id.is_some();
        enforce_session_header_trust(&mut sess_hdrs, caller, &tr.tenant, tr.used_signed, had_explicit_session);
        let _ephem_sess = apply_or_open_session_headers(&tr.rt, &tr.tenant, &mut sess_id, &sess_hdrs)?;
        let (mut results, mut lsn, mut rows) = (Vec::with_capacity(req.queries.len()), as_of.unwrap_or(0), 0u64);
        let max_ms = tr.tenant.quota.max_query_timeout_ms.clamp(1, 86_400_000);
        let tmo = extract_u64_header(&h, HDR_TIMEOUT_MS).filter(|&m| m > 0).map_or(max_ms, |m| m.min(max_ms)); let now = Instant::now();
        let timeout = Duration::from_millis(tmo); let dl = now.checked_add(timeout).unwrap_or(now);
        let qos = QueryQos::new_with_global(&tr.tenant, timeout, tr.rt.sql.tenant_mem_counter(tr.tenant.tenant_id), tr.rt.sql.global_mem_budget());
        let run: DbResult<()> = simpledb_storage::engine::MULTI_STMT.scope((), async {
            for q in req.queries {
                let rem = dl.saturating_duration_since(Instant::now()).as_millis() as u64;
                bail_if!(rem == 0, DbError::QueryLimitExceeded("query execution timeout exceeded".into()));
                let opts = mk_batch_qopts(sess_id, db.clone(), dur, min_req, as_of, Some(rem), !tr.is_write);
                let out = tr.rt.sql.execute_with_idem(&tr.tenant, opts, &q.sql, &q.params, None).await?;
                qos.try_alloc(rows_mem_bytes(&out.rows, 64))?; when!(out.executed_ddl => tr.audit_ddl(&s, &db, &q.sql));
                if let Some(ref ndb) = out.new_database { db = ndb.clone(); }
                (lsn, rows) = (lsn.max(out.lsn), rows + out.rows.len() as u64); results.push(QueryResponse::from_output(out, tr.rt.role, 0.0));
            }
            if results.is_empty() {
                lsn = as_of.unwrap_or_else(|| tr.rt.sql.storage().visible_lsn()); tr.rt.sql.storage().ensure_external_read_durable(lsn).await?;
            }
            Ok(())
        }).await; if let Err(e) = run { return Ok(tr.stmt_err(&s, "simpledb.query_batch", e, lsn, None)); }
        let (lbl, ms) = (format!("<batch {} queries>", results.len()), tr.exec_ms()); let body = mk_qbatch_resp(results, lsn, tr.rt.role, ms);
        Ok(tr.finish_ok(&s, ("simpledb.query_batch", "/v1/query/batch"), (&db, &lbl), (rows, lsn), body))
    }
    async fn handle_query_stream(State(s): SState, caller: CallerTrust, h: HeaderMap, body: Body) -> ApiRes {
        let mut pre = TenantReq::prepare(&s, &h, None, resolve_wait_lsn(&h, None, None)).await?;
        let mut sess_hdrs = parse_session_headers(&h)?;
        let (req, _ingress_guard): (QueryRequest, _) = match read_query_request_body_guarded(
            &h,
            body,
            s.max_query_body_bytes,
            IngressMemGuard::for_tenant(&s, &pre.rt, &pre.tenant),
        ).await { Ok(r) => r, Err(r) => return Ok(r) };
        let no_bs = session_has_no_bs(&pre.rt, pre.tenant.tenant_id, &h)?;
        let base = classify_sql_ext(&req.sql, no_bs);
        TenantReq::wait_lsn(&s, &mut pre, resolve_wait_lsn(&h, req.min_lsn, req.as_of_lsn), &h).await?;
        let kind = if base == StatementKind::Prepared { pre.rt.sql.resolve_sql_exec_kind(&pre.tenant, &req.sql) } else { base };
        let mut tr = TenantReq::finalize(&s, pre, (matches!(kind, StatementKind::Write | StatementKind::Ddl), Some(1), false)).await?;
        let (is_w, db) = (matches!(kind, StatementKind::Write | StatementKind::Ddl), extract_database(&h, req.database.as_deref()));
        let (mut opts, ik_pair, _ig) = or_replay!(prep_opts_idem(&s, &tr, &h, (db.clone(), "query_stream", is_w), raw_qopts(&req), &(&req.sql, &req.params, &db, "stream")).await?);
        let had_explicit_session = opts.session_id.is_some();
        enforce_session_header_trust(&mut sess_hdrs, caller, &tr.tenant, tr.used_signed, had_explicit_session);
        let ephem_sess = apply_or_open_session_headers(&tr.rt, &tr.tenant, &mut opts.session_id, &sess_hdrs)?;
        let role = tr.rt.role;
        // Phase 1.4: True backpressured streaming scan (O(1) peak memory, low TTFB) + BytesMut zero-copy NDJSON.
        if !is_w && ik_pair.is_none() {
            match tr.rt.sql.try_execute_stream(&tr.tenant, &opts, &req.sql, &req.params).await {
                Ok(Some(handle)) => {
                    let lsn = handle.lsn; let hdr = encode_stream_hdr_parts(&handle.columns, lsn, role, 0);
                    let stream = futures::StreamExt::fuse(futures::stream::unfold(
                        (Some(hdr), handle, bytes::BytesMut::with_capacity(8192), tr._quota.take(), ephem_sess),
                        |(mut first, mut handle, mut buf, hold, ephem)| async move {
                            if let Some(h) = first.take() { return Some((Ok::<Bytes, std::io::Error>(h), (None, handle, buf, hold, ephem))); }
                            match handle.next_batch().await {
                                Some(Ok(batch)) => match encode_ndjson_batch(&mut buf, &batch.rows) {
                                    Ok(chunk) => Some((Ok(chunk), (None, handle, buf, hold, ephem))),
                                    Err(e) => Some((Err(std::io::Error::other(format!("NDJSON row serialize: {e}"))), (None, handle, buf, hold, ephem))),
                                },
                                Some(Err(e)) => Some((Err(std::io::Error::other(e.to_string())), (None, handle, buf, hold, ephem))),
                                None => { drop((hold, ephem)); None }
                            }
                        },
                    ));
                    let resp = Response::builder().status(StatusCode::OK).header("content-type", "application/x-ndjson").body(Body::from_stream(stream)).unwrap();
                    return Ok(tr.finish_ok(&s, ("simpledb.query_stream", "/v1/query/stream"), (&db, &req.sql), (0, lsn), resp));
                }
                Ok(None) => {}
                Err(e) => return Ok(tr.err_resp_sql(&s, ("simpledb.query_stream", "/v1/query/stream"), (&db, &req.sql), e, 0, None)),
            }
        }
        let fmt = ik_pair.map(|(ik, eh)| (ik, Box::new(move |o: &ExecutionOutput| {
            let mut buf = encode_stream_hdr(o, role); let _ = push_ndjson_rows(&mut buf, &o.rows);
            wrap_idem(&eh, Value::String(String::from_utf8(buf).unwrap_or_default()), None)
        }) as Box<dyn FnOnce(&ExecutionOutput) -> Bytes + Send>));
        let out = match tr.rt.sql.execute_with_idem(&tr.tenant, opts, &req.sql, &req.params, fmt).await {
            Ok(o) => o, Err(e) => return Ok(tr.err_resp_sql(&s, ("simpledb.query_stream", "/v1/query/stream"), (&db, &req.sql), e, 0, None)),
        }; drop(ephem_sess);
        when!(out.executed_ddl || kind == StatementKind::Ddl => tr.audit_ddl(&s, &db, &req.sql));
        let (hdr, rc, lsn, rows) = (encode_stream_hdr_parts(&out.columns, out.lsn, role, out.rows_affected), out.rows.len() as u64, out.lsn, out.rows);
        let sqos = QueryQos::new_with_global(&tr.tenant, Duration::ZERO, tr.rt.sql.tenant_mem_counter(tr.tenant.tenant_id), tr.rt.sql.global_mem_budget());
        if let Err(e) = sqos.try_alloc(rows_mem_bytes(&rows, hdr.len() as u64)) { return Ok(tr.err_resp_sql(&s, ("simpledb.query_stream", "/v1/query/stream"), (&db, &req.sql), e, 0, None)); }
        let stream = futures::StreamExt::fuse(futures::stream::unfold(
            (Some(hdr), rows, 0usize, bytes::BytesMut::with_capacity(8192), tr._quota.take(), sqos),
            |(mut first, rows, off, mut buf, hold, qos)| async move {
                if let Some(h) = first.take() { return Some((Ok::<Bytes, std::io::Error>(h), (None, rows, off, buf, hold, qos))); }
                if off >= rows.len() { drop((hold, qos)); return None; }
                let end = (off + 64).min(rows.len()); match encode_ndjson_batch(&mut buf, &rows[off..end]) {
                    Ok(chunk) => Some((Ok(chunk), (None, rows, end, buf, hold, qos))),
                    Err(e) => Some((Err(std::io::Error::other(format!("NDJSON row serialize: {e}"))), (None, vec![], 0, buf, hold, qos))),
                }
            },
        ));
        let resp = Response::builder().status(StatusCode::OK).header("content-type", "application/x-ndjson").body(Body::from_stream(stream)).unwrap();
        Ok(tr.finish_ok(&s, ("simpledb.query_stream", "/v1/query/stream"), (&db, &req.sql), (rc, lsn), resp))
    }
    async fn handle_tx_begin(State(s): SState, h: HeaderMap, body: Body) -> ApiRes {
        let p = TenantReq::prepare(&s, &h, None, extract_u64_header(&h, HDR_MIN_LSN)).await?;
        let (req, _ingress_guard): (BeginTxRequest, _) = match read_opt_json_body_guarded(
            body,
            64 << 10,
            IngressMemGuard::for_tenant(&s, &p.rt, &p.tenant),
        ).await { Ok(r) => r, Err(r) => return Ok(r) };
        let eff_ro = req.read_only.unwrap_or_else(|| p.tenant.is_read_only()); let tr = TenantReq::finalize(&s, p, (!eff_ro, Some(1), false)).await?;
        let (tok, read_lsn) = tr.rt.sql.txn_manager().begin(&tr.tenant, req.isolation.unwrap_or(IsolationLevel::RepeatableRead), eff_ro || tr.tenant.is_read_only())?;
        Ok(tr.ok_resp(mk_begin_tx_resp(tok.encode(), read_lsn, s.txn_cfg.interactive_tx_idle_ttl_secs, tr.rt.role), read_lsn))
    }
    async fn handle_tx_commit(State(s): SState, h: HeaderMap, body: Body) -> ApiRes {
        let p = TenantReq::prepare(&s, &h, None, None).await?;
        let (req, _ingress_guard): (CommitTxRequest, _) = match read_opt_json_body_guarded(
            body,
            64 << 10,
            IngressMemGuard::for_tenant(&s, &p.rt, &p.tenant),
        ).await { Ok(r) => r, Err(r) => return Ok(r) };
        let raw = require_tx_raw(&h, req.tx_id.as_deref())?; let tok = TxToken::decode(raw)?;
        let stale_ep = tok.cell_id != s.cell_id || (p.rt.role == NodeRole::Primary && tok.writer_epoch != p.rt.sql.storage().writer_epoch());
        let (tx_ro, missing) = if stale_ep { (false, true) } else {
            p.rt.sql.txn_manager().verify_tx_owner(p.tenant.tenant_id, tok.tx_id, &p.tenant.principal)?;
            match p.rt.sql.txn_manager().is_tx_read_only(p.tenant.tenant_id, tok.tx_id).await {
                Ok(ro) => (ro, false), Err(DbError::TransactionNotFound(_)) => (false, true), Err(e) => return Err(ApiError(e)),
            }
        }; let tr = TenantReq::finalize(&s, p, (!tx_ro && !missing, Some(1), true)).await?;
        let (ik_pair, _ig) = or_replay!(tr.resolve_idem(&s, &h, "tx_commit", !tx_ro && tr.tenant.role != ApiKeyRole::ReadOnly, &raw).await?);
        let client_tx_pair = tr.client_tx_id(&h, !tx_ro, false, &ik_pair);
        let client_tx_pub = client_tx_pair.as_ref().map(|(p, _)| p.clone());
        let client_tx_store = client_tx_pair.map(|(_, st)| st);
        let (tx_id, prev) = (validate_tx_token(&s, &tr.rt, &tr.tenant, raw)?, serde_json::to_value(mk_commit_tx_resp(0, 0.0)).unwrap_or_default());
        if let Some(ref rid) = client_tx_store { tr.rt.sql.txn_manager().set_tx_receipt(tr.tenant.tenant_id, tx_id, rid.clone()).await?; }
        let res = simpledb_storage::engine::FINAL_TX
            .scope(
                (),
                tr.rt.sql.txn_manager().commit(
                    tr.tenant.tenant_id,
                    tx_id,
                    extract_durability(&h, req.durability),
                    ik_pair.map(|(k, eh)| (k, wrap_idem(&eh, prev, client_tx_pub.clone()))),
                ),
            )
            .await;
        let mut resp = match res {
            Ok(lsn) => tr.ok_resp(Json(mk_commit_tx_resp(lsn, tr.exec_ms())).into_response(), lsn),
            Err(e) => tr.err_resp(&s, "simpledb.tx_commit", e),
        };
        attach_tx_id_hdr(&mut resp, client_tx_pub.as_deref());
        Ok(resp)
    }
    async fn handle_execute_prepared(State(s): SState, caller: CallerTrust, h: HeaderMap, body: Body) -> ApiRes {
        let mut p = TenantReq::prepare(&s, &h, None, resolve_wait_lsn(&h, None, None)).await?;
        let mut sess_hdrs = parse_session_headers(&h)?;
        let (req, _ingress_guard): (ExecutePreparedRequest, _) = match read_json_body_guarded(
            body,
            s.max_query_body_bytes,
            IngressMemGuard::for_tenant(&s, &p.rt, &p.tenant),
        ).await { Ok(r) => r, Err(r) => return Ok(r) };
        TenantReq::wait_lsn(&s, &mut p, resolve_wait_lsn(&h, req.min_lsn, req.as_of_lsn), &h).await?;
        let sess_id = sql_session_hdr(&h)?;
        let entry = p.rt.sql.get_prepared_entry_for_session(&p.tenant, sess_id, &req.stmt_id)
            .or_else(|e| if sess_id.is_some() { p.rt.sql.get_prepared_entry_for_session(&p.tenant, None, &req.stmt_id) } else { Err(e) })?;
        let (kind, db, sql_text) = (entry.kind(), entry.database().to_string(), entry.sql().to_owned());
        let is_w = matches!(kind, StatementKind::Write | StatementKind::Ddl); let tr = TenantReq::finalize(&s, p, (is_w, Some(1), false)).await?;
        let raw_o = (req.tx_id.as_deref(), req.durability, req.min_lsn, req.as_of_lsn, req.timeout_ms);
        let payload = (&req.stmt_id, sql_text.as_str(), &req.params, &db);
        let (mut opts, ik_pair, _ig) = or_replay!(prep_opts_idem(&s, &tr, &h, (db.clone(), "execute_prepared", is_w), raw_o, &payload).await?);
        let had_explicit_session = opts.session_id.is_some();
        enforce_session_header_trust(&mut sess_hdrs, caller, &tr.tenant, tr.used_signed, had_explicit_session);
        let _ephem_sess = apply_or_open_session_headers(&tr.rt, &tr.tenant, &mut opts.session_id, &sess_hdrs)?;
        let client_tx_pair = tr.client_tx_id(&h, is_w && opts.tx_id.is_none(), false, &ik_pair);
        let client_tx_pub = client_tx_pair.as_ref().map(|(p, _)| p.clone());
        opts.tx_receipt_id = client_tx_pair.map(|(_, st)| st);
        let res = tr.rt.sql.execute_prepared_entry_with_idem(&tr.tenant, opts, entry, &req.params, make_query_idem_fmt(ik_pair, tr.rt.role, &client_tx_pub)).await;
        let bin_mode = query_bin_mode(&h);
        let mut resp = finish_single_sql(&s, tr, ("simpledb.execute_prepared", "/v1/execute"), &db, &sql_text, kind == StatementKind::Ddl, bin_mode, res);
        attach_tx_id_hdr(&mut resp, client_tx_pub.as_deref());
        Ok(resp)
    }
    async fn handle_tx_batch(State(s): SState, caller: CallerTrust, h: HeaderMap, body: Body) -> ApiRes {
        let pre = TenantReq::prepare(&s, &h, Some(true), extract_u64_header(&h, HDR_MIN_LSN)).await?;
        let mut sess_hdrs = parse_session_headers(&h)?;
        let (req, _ingress_guard): (BatchTxRequest, _) = match read_json_body_guarded(
            body,
            s.max_query_body_bytes,
            IngressMemGuard::for_tenant(&s, &pre.rt, &pre.tenant),
        ).await { Ok(r) => r, Err(r) => return Ok(r) };
        check_batch_len(req.statements.len(), "transaction batch")?;
        let tr = TenantReq::finalize(&s, pre, (true, Some(req.statements.len().max(1) as u32), false)).await?;
        let db = extract_database(&h, req.database.as_deref());
        let (ik_pair, _ig) = or_replay!(tr.resolve_idem(&s, &h, "tx_batch", true, &(&req, &db)).await?);
        let mut sess_id = sql_session_hdr(&h)?;
        let had_explicit_session = sess_id.is_some();
        enforce_session_header_trust(&mut sess_hdrs, caller, &tr.tenant, tr.used_signed, had_explicit_session);
        let _ephem_sess = apply_or_open_session_headers(&tr.rt, &tr.tenant, &mut sess_id, &sess_hdrs)?;
        let client_tx_pair = tr.client_tx_id(&h, true, false, &ik_pair);
        let client_tx_pub = client_tx_pair.as_ref().map(|(p, _)| p.clone());
        let client_tx_store = client_tx_pair.map(|(_, st)| st);
        let (n, role) = (req.statements.len(), tr.rt.role); let stmt_sqls: Vec<_> = req.statements.iter().map(|x| x.sql.clone()).collect();
        let stmts: Vec<_> = req.statements.into_iter().map(|x| (x.sql, x.params)).collect();
        let idem_fmt = ik_pair.map(|(k, eh)| {
            let id = client_tx_pub.clone();
            let fmt = move |outs: &[ExecutionOutput], lsn: Lsn| {
                let results = outs.iter().cloned().map(|mut o| { o.lsn = lsn; QueryResponse::from_output(o, role, 0.0) }).collect();
                wrap_idem(&eh, serde_json::to_value(mk_batch_tx_resp(results, lsn, 0.0)).unwrap_or_default(), id)
            };
            (k, Box::new(fmt) as Box<dyn FnOnce(&[ExecutionOutput], Lsn) -> Bytes + Send>)
        });
        let (outs, lsn) = match tr.rt.sql.execute_batch_tx_with_session_and_receipt(&tr.tenant, &db, req.isolation.unwrap_or(IsolationLevel::RepeatableRead), extract_durability(&h, req.durability), stmts, extract_u64_header(&h, HDR_TIMEOUT_MS), sess_id, idem_fmt, client_tx_store).await {
            Ok(r) => r,
            Err(e) => {
                let mut resp = tr.err_resp(&s, "simpledb.tx_batch", e);
                attach_tx_id_hdr(&mut resp, client_tx_pub.as_deref());
                return Ok(resp);
            }
        }; for (o, ssql) in outs.iter().zip(stmt_sqls.iter()) { when!(o.executed_ddl => tr.audit_ddl(&s, &db, ssql)); }
        let (rows, ms) = (outs.iter().map(|o| o.rows.len() as u64).sum(), tr.exec_ms());
        let bin_mode = query_bin_mode(&h);
        let http_resp = if bin_mode == BinRespMode::V3
            && let Ok(bin) = encode_binary_multi_resp_v2(&outs, lsn, lsn)
        {
            Response::builder()
                .status(StatusCode::OK)
                .header(
                    axum::http::header::CONTENT_TYPE,
                    axum::http::HeaderValue::from_static(WIRE_MULTI_BIN_CONTENT_TYPE_V2),
                )
                .body(Body::from(bin))
                .unwrap()
        } else if bin_mode == BinRespMode::V1
            && let Ok(bin) = encode_binary_multi_resp(&outs, lsn, lsn)
        {
            Response::builder()
                .status(StatusCode::OK)
                .header(
                    axum::http::header::CONTENT_TYPE,
                    axum::http::HeaderValue::from_static(WIRE_MULTI_BIN_CONTENT_TYPE),
                )
                .body(Body::from(bin))
                .unwrap()
        } else {
            let results = outs.into_iter().map(|mut o| { o.lsn = lsn; QueryResponse::from_output(o, role, ms) }).collect();
            Json(mk_batch_tx_resp(results, lsn, ms)).into_response()
        };
        let mut resp = tr.finish_ok(&s, ("simpledb.tx_batch", "/v1/tx/batch"), (&db, &format!("<tx_batch {n} stmts>")), (rows, lsn), http_resp);
        attach_tx_id_hdr(&mut resp, client_tx_pub.as_deref());
        Ok(resp)
    }
}
dto! {
    #[derive(Default)] #[serde(default)] struct SchemaQuery { database: Option<String>, as_of_lsn: Option<Lsn>, min_lsn: Option<Lsn>, tx_id: Option<String> }
    #[derive(Default)] #[serde(default)] struct LimitQuery { limit: Option<usize> }
    #[derive(Default)] #[serde(default)] struct StatementsQuery { sort: Option<String>, limit: Option<usize>, tenant: Option<String> }
    #[derive(Default)] #[serde(default)] struct ActiveQueriesQuery { tenant: Option<String> }
    struct UpdateDiagConfigRequest { slow_query_threshold_ms: u64 }
    struct UpdateLogLevelRequest { filter: String }
}
struct SchemaTxGuard(OwnedMutexGuard<simpledb_txn::Transaction>);
impl Drop for SchemaTxGuard { fns! { fn drop(&mut self) { self.0.clear_statement_snapshot(); self.0.touch(); } } }
afns! {
    async fn handle_schema(State(s): SState, h: HeaderMap, Query(q): Query<SchemaQuery>) -> ApiRes {
        let (db, as_of) = (extract_database(&h, q.database.as_deref()), q.as_of_lsn.or_else(|| extract_u64_header(&h, HDR_AS_OF_LSN)));
        let tr = TenantReq::begin_ex(&s, &h, false, Some(1), resolve_wait_lsn(&h, q.min_lsn, q.as_of_lsn)).await?;
        let tx_id = as_of.is_none().then(|| opt_tx_id(&s, &tr.rt, &tr.tenant, &h, q.tx_id.as_deref())).transpose()?.flatten();
        let res: DbResult<SchemaResponse> = async {
            let (cat, tid, st) = (tr.rt.sql.catalog(), tr.tenant.tenant_id, tr.rt.sql.storage());
            as_of.map_or(Ok(()), |a| check_gc_watermark(a, st.min_retained_gc_ts()))?; let tx_g = match tx_id {
                Some(id) => { let mut g = tr.rt.sql.txn_manager().lock_tx(tid, id).await?; g.begin_statement_snapshot(st); Some(SchemaTxGuard(g)) }
                None => None,
            }; let rsnap = (as_of.is_none() && tx_g.is_none()).then(|| tr.rt.sql.txn_manager().pin_read_snapshot());
            let (lsn, read_at) = match (as_of, &tx_g, &rsnap) {
                (Some(a), _, _) => (a, Some(a)), (None, Some(tg), _) => (tg.0.effective_read_ts(st), None),
                (None, None, Some(rs)) => (rs.read_ts(), Some(rs.read_ts())), (None, None, None) => unreachable!(),
            }; let tx_ref = tx_g.as_ref().map(|g| &*g.0);
            let loaded = tokio::try_join!(cat.list_databases_at(tid, tx_ref, read_at), cat.list_tables_at(tid, &db, tx_ref, read_at), cat.list_views_at(tid, &db, tx_ref, read_at), cat.list_triggers_at(tid, &db, tx_ref, read_at));
            drop((tx_g, rsnap)); let (dbs, tbls, views, trigs) = loaded?;
            as_of.map_or(Ok(()), |a| check_gc_watermark(a, st.min_retained_gc_ts()))?; st.ensure_external_read_durable(lsn).await?;
            Ok(mk_schema_resp(&tr.tenant, db.clone(), dbs, tbls, views, trigs, lsn, as_of, tr.rt.role))
        }.await; let payload = match res { Ok(v) => v, Err(e) => return Ok(tr.err_resp(&s, "simpledb.schema", e)) };
        let (cnt, lsn) = ((payload.tables.len() + payload.views.len()) as u64, payload.lsn);
        Ok(tr.finish_ok(&s, ("simpledb.schema", "/v1/schema"), (&db, "GET /v1/schema"), (cnt, lsn), Json(payload).into_response()))
    }
}
macro_rules! tenant_ep {
    ($($fn:ident ($q:expr $(, $($args:tt)+)?) -> |$s:ident, $h:ident, $tr:ident| $body:block)*) => {$(
        async fn $fn(State($s): SState, $h: HeaderMap $(, $($args)+)?) -> Result<Response, ApiError> {
            let $tr = TenantReq::begin_ex(&$s, &$h, false, $q, None).await?; let _ = (&$s, &$h); Ok($body)
        }
    )*};
}
async fn open_sql_session(State(s): SState, caller: CallerTrust, h: HeaderMap, body: Body) -> Result<Response, ApiError> {
    let tr = TenantReq::begin_ex(&s, &h, false, Some(1), None).await?;
    // F-02: Cap POST /v1/sessions body to 4 KiB (not 72 MiB!) and account against ingress guard.
    if let Err(resp) = read_body_limited_guarded(
        body,
        SESSION_OPEN_BODY_LIMIT,
        IngressMemGuard::for_tenant(&s, &tr.rt, &tr.tenant),
    ).await {
        return Ok(resp);
    }
    let client_host = parse_client_host_hdr(&h)?;
    let conn_id = match header_str(&h, HDR_CONN_ID).filter(|s| !s.is_empty()) {
        Some(raw) => Some(
            raw.parse::<u32>()
                .map_err(|_| ApiError(sem_err(format!("invalid {HDR_CONN_ID}: '{raw}'"))))?,
        ),
        None => None,
    };
    let trusted = is_trusted_session_header_caller(caller, &tr.tenant, tr.used_signed);
    let eff_host = if trusted {
        client_host.or_else(|| caller.peer.map(|p| p.ip().to_string()))
    } else {
        caller.peer.map(|p| p.ip().to_string())
    };
    let eff_cid = trusted.then_some(conn_id).flatten();
    let sid = tr.rt.sql.sessions.open(&tr.tenant)?;
    if let Some(host) = eff_host {
        tr.rt.sql.sessions.set_client_host(&tr.tenant, sid, Some(host))?;
    }
    if let Some(cid) = eff_cid {
        tr.rt.sql.sessions.set_conn_id(&tr.tenant, sid, u64::from(cid))?;
    }
    Ok(Json(json!({"session_id": sid})).into_response())
}
async fn handle_session_config(State(s): SState, caller: CallerTrust, h: HeaderMap, Path(id): Path<Uuid>, body: Body) -> Result<Response, ApiError> {
    let tr = TenantReq::begin_ex(&s, &h, false, Some(1), None).await?;
    let (req, _ingress_guard): (SessionConfigRequest, _) = match read_json_body_guarded(
        body,
        64 << 10,
        IngressMemGuard::for_tenant(&s, &tr.rt, &tr.tenant),
    ).await { Ok(r) => r, Err(r) => return Ok(r) };
    // M2: Validate ALL requested fields BEFORE mutating any session state so partial updates never happen.
    let validated = match validate_session_config_req(&req) {
        Ok(v) => v,
        Err(e) => return Ok(tr.err_resp(&s, "simpledb.session_config", e)),
    };
    // Verify session exists and belongs to caller before applying anything.
    let _ = tr.rt.sql.sessions.conn_id(&tr.tenant, id)?;
    let trusted = is_trusted_session_header_caller(caller, &tr.tenant, tr.used_signed);
    if let Some(ref mode) = req.sql_mode {
        tr.rt.sql.sessions.set_mode(&tr.tenant, id, mode)?;
    }
    if let Some(ref tz) = req.time_zone {
        tr.rt.sql.sessions.set_time_zone(&tr.tenant, id, tz)?;
    }
    if let Some(fk) = req.foreign_key_checks {
        tr.rt.sql.sessions.set_foreign_key_checks(&tr.tenant, id, fk)?;
    }
    if let Some(secs) = req.innodb_lock_wait_timeout {
        tr.rt.sql.sessions.set_innodb_lock_wait_timeout(&tr.tenant, id, secs)?;
    }
    if let Some(len) = req.group_concat_max_len {
        tr.rt.sql.sessions.set_group_concat_max_len(&tr.tenant, id, len as usize)?;
    }
    if trusted {
        if let Some(cid) = req.conn_id {
            tr.rt.sql.sessions.set_conn_id(&tr.tenant, id, u64::from(cid))?;
        }
        if let Some(host_opt) = validated.client_host {
            tr.rt.sql.sessions.set_client_host(&tr.tenant, id, host_opt)?;
        }
    } else if validated.client_host.is_some()
        && let Some(peer) = caller.peer
    {
        tr.rt.sql.sessions.set_client_host(&tr.tenant, id, Some(peer.ip().to_string()))?;
    }
    if validated.cs_client.is_some()
        || validated.cs_conn.is_some()
        || validated.cs_results.is_some()
        || validated.coll_conn.is_some()
    {
        tr.rt.sql.sessions.set_charset_vars(
            &tr.tenant,
            id,
            validated.cs_client.as_deref(),
            validated.cs_conn.as_deref(),
            validated.cs_results.as_deref(),
            validated.coll_conn,
        )?;
    }
    Ok(tr.ok_resp(Json(json!({"ok": true, "session_id": id})).into_response(), tr.rt.sql.storage().visible_lsn()))
}
tenant_ep! {
    close_sql_session(None, Path(id): Path<Uuid>) -> |_s, _h, tr| {
        tr.rt.sql.close_session(&tr.tenant, id)?;
        StatusCode::NO_CONTENT.into_response()
    }
    handle_list_prepared(Some(1)) -> |_s, h, tr| {
        let sid = sql_session_hdr(&h)?;
        Json(json!({"statements": tr.rt.sql.list_prepared_statements_for_session(&tr.tenant, sid)})).into_response()
    }
    handle_deallocate_prepared(Some(1), Path(id): Path<String>) -> |_s, h, tr| {
        let sid = sql_session_hdr(&h)?;
        let deallocated = tr.rt.sql.deallocate_prepared_for_session(&tr.tenant, sid, &id)?
            || (sid.is_some() && tr.rt.sql.deallocate_prepared_for_session(&tr.tenant, None, &id)?);
        Json(json!({"deallocated": deallocated, "stmt_id": id})).into_response()
    }
    handle_prepare(Some(1), body: Body) -> |s, h, tr| {
        let (req, _ingress_guard): (PrepareRequest, _) = match read_json_body_guarded(
            body,
            s.max_query_body_bytes,
            IngressMemGuard::for_tenant(&s, &tr.rt, &tr.tenant),
        ).await { Ok(r) => r, Err(r) => return Ok(r) };
        let db = extract_database(&h, req.database.as_deref());
        let sess_id = sql_session_hdr(&h)?;
        let no_bs = tr.rt.sql.session_no_backslash_escapes(tr.tenant.tenant_id, sess_id);
        let tx_id = opt_tx_id(&s, &tr.rt, &tr.tenant, &h, None)?;
        let desc = match describe_prepared_sql(&tr.rt, &tr.tenant, &db, sess_id, tx_id, &req.sql, no_bs).await {
            Ok(d) => d,
            Err(e) => return Ok(tr.err_resp(&s, "simpledb.prepare", e)),
        };
        let resp_body = if req.describe_only {
            PrepareResponse {
                stmt_id: String::new(),
                database: db.clone(),
                param_count: desc.param_count,
                statement_kind: desc.statement_kind.into(),
                created_at_unix: 0,
                exec_count: 0,
                columns: desc.columns,
                route_template: desc.route_template,
            }
        } else {
            let prep_res = if no_bs {
                simpledb_sql::session::scope_sql_mode_flags(MODE_NO_BACKSLASH_ESCAPES, async {
                    tr.rt.sql.prepare_statement_for_session(&tr.tenant, sess_id, &db, req.name, &req.sql)
                })
                .await
            } else {
                tr.rt.sql.prepare_statement_for_session(&tr.tenant, sess_id, &db, req.name, &req.sql)
            };
            let info = match prep_res {
                Ok(i) => i,
                Err(e) => return Ok(tr.err_resp(&s, "simpledb.prepare", e)),
            };
            PrepareResponse {
                stmt_id: info.stmt_id,
                database: info.database,
                param_count: info.param_count,
                statement_kind: info.statement_kind,
                created_at_unix: info.created_at_unix,
                exec_count: info.exec_count,
                columns: desc.columns,
                route_template: desc.route_template,
            }
        };
        let prep_lbl = format!("PREPARE {}", req.sql);
        tr.finish_ok(&s, ("simpledb.prepare", "/v1/prepare"), (&db, &prep_lbl), (0, tr.rt.sql.storage().visible_lsn()), (StatusCode::CREATED, Json(resp_body)).into_response())
    }
    handle_tx_rollback(None, body: Body) -> |s, h, tr| {
        let (req, _ingress_guard): (RollbackTxRequest, _) = match read_opt_json_body_guarded(
            body,
            64 << 10,
            IngressMemGuard::for_tenant(&s, &tr.rt, &tr.tenant),
        ).await { Ok(r) => r, Err(r) => return Ok(r) };
        let raw = require_tx_raw(&h, req.tx_id.as_deref())?;
        tr.rt.sql.txn_manager().rollback(tr.tenant.tenant_id, validate_tx_token(&s, &tr.rt, &tr.tenant, raw)?).await?;
        tr.ok_resp(Json(RollbackTxResponse { rolled_back: true }).into_response(), tr.rt.sql.storage().visible_lsn())
    }
    handle_tx_status(Some(1), Path(tx_id): Path<String>) -> |_s, _h, tr| {
        let scoped = scope_client_tx_id(&tr.tenant.principal, &tx_id);
        let mut receipt = tr.rt.sql.txn_manager().lookup_tx_receipt(tr.tenant.tenant_id, &scoped).await?;
        // Fallback to raw 32-hex server-generated 128-bit UUID receipts when not found under scoped key.
        if matches!(receipt, simpledb_txn::TxReceiptStatus::NotFound)
            && tx_id.len() == 32
            && tx_id.bytes().all(|b| b.is_ascii_hexdigit())
        {
            receipt = tr.rt.sql.txn_manager().lookup_tx_receipt(tr.tenant.tenant_id, &tx_id).await?;
        }
        let st = tr.rt.sql.storage();
        let (status, commit_lsn) = match receipt {
            simpledb_txn::TxReceiptStatus::Committed(lsn) => ("committed", Some(lsn)),
            simpledb_txn::TxReceiptStatus::Expired => ("expired", None),
            simpledb_txn::TxReceiptStatus::NotFound => ("not_found", None),
        };
        let body = TxStatusResponse { tx_id, status: status.into(), commit_lsn, writer_epoch: st.writer_epoch(), node_role: tr.rt.role };
        tr.ok_resp(Json(body).into_response(), commit_lsn.unwrap_or_else(|| st.visible_lsn()))
    }
    handle_dump_session_create(Some(1), body: Body) -> |s, h, tr| {
        let (req, _ingress_guard): (CreateDumpSessionRequest, _) = match read_opt_json_body_guarded(
            body,
            64 << 10,
            IngressMemGuard::for_tenant(&s, &tr.rt, &tr.tenant),
        ).await { Ok(r) => r, Err(r) => return Ok(r) };
        let (db, as_of) = (extract_database(&h, req.database.as_deref()), req.as_of_lsn.or_else(|| extract_u64_header(&h, HDR_AS_OF_LSN)));
        let c = match s.dump_sessions.create_session(&tr.rt, &tr.tenant, db.clone(), as_of, req.ttl_secs).await { Ok(c) => c, Err(e) => return Ok(tr.err_resp(&s, "simpledb.dump_create", e)) };
        let (objs, lsn) = ((c.tables.len() + c.views.len()) as u64, c.as_of_lsn);
        tr.finish_ok(&s, ("simpledb.dump_create", "/v1/dump/sessions"), (&db, "POST /v1/dump/sessions"), (objs, lsn), (StatusCode::CREATED, Json(c)).into_response())
    }
    handle_dump_session_scan(Some(1), Path(sid): Path<String>, body: Body) -> |s, _h, tr| {
        let (req, _ingress_guard): (DumpScanRequest, _) = match read_json_body_guarded(
            body,
            64 << 10,
            IngressMemGuard::for_tenant(&s, &tr.rt, &tr.tenant),
        ).await { Ok(r) => r, Err(r) => return Ok(r) };
        let out = match s.dump_sessions.scan_batch(&tr.rt, &tr.tenant, &sid, &req).await { Ok(o) => o, Err(e) => return Ok(tr.err_resp(&s, "simpledb.dump_scan", e)) };
        let resp = Response::builder().status(StatusCode::OK).header("content-type", "application/json").body(Body::from(out.body)).unwrap();
        tr.finish_ok(&s, ("simpledb.dump_scan", "/v1/dump/sessions/:id/scan"), (&out.database, &format!("DUMP SCAN {}", req.table)), (out.row_count, out.as_of_lsn), resp)
    }
    handle_dump_session_close(None, Path(sid): Path<String>) -> |s, _h, tr| {
        let closed = match s.dump_sessions.close_session(&tr.rt, &tr.tenant, &sid).await { Ok(c) => c, Err(e) => return Ok(tr.err_resp(&s, "simpledb.dump_close", e)) };
        tr.ok_resp(Json(json!({"closed": true, "was_active": closed, "session_id": sid})).into_response(), tr.rt.sql.storage().visible_lsn())
    }
}
macro_rules! admin_ep {
    ($($fn:ident ($($args:tt)*) -> |$s:ident, $rt:ident| $body:block)*) => {$(
        async fn $fn(State($s): SState, AdminRt($rt): AdminRt, $($args)*) -> Result<Response, ApiError> { let _ = (&$s, &$rt); Ok($body) }
    )*};
}
admin_ep! {
    handle_list_tenants() -> |_s, rt| {
        let sb = rt.sql.storage().all_tenant_storage_bytes();
        let list: Vec<_> = rt.sql.tenants().list_tenants().await?.iter().map(|m| TenantSummary::from_meta(m, sb.get(&m.tenant_id).copied().unwrap_or(0))).collect();
        Json(list).into_response()
    }
    handle_create_tenant(body: Body) -> |s, rt| {
        let r: CreateTenantRequest = match read_json_body(body, 1 << 20).await { Ok(v) => v, Err(resp) => return Ok(resp) };
        let slug = r.slug.clone(); let (meta, initial_api_key) = rt.sql.tenants().create_tenant(r.slug, r.quota).await?;
        s.audit_admin("tenant.create", Some(slug.clone()), &slug, format!("tenant_id={}", meta.tenant_id));
        let mut resp = (StatusCode::CREATED, Json(CreateTenantResponse { tenant: TenantSummary::from_meta(&meta, 0), initial_api_key })).into_response();
        attach_lsn_pair(&mut resp, &rt); resp
    }
    handle_get_tenant(Path(slug): Path<String>) -> |_s, rt| {
        let m = rt.sql.tenants().get_tenant(&slug).await?.ok_or(ApiError(DbError::TenantNotFound(slug)))?;
        Json(tenant_summary(&rt, &m)).into_response()
    }
    handle_update_tenant(Path(slug): Path<String>, body: Body) -> |s, rt| {
        let r: UpdateTenantRequest = match read_json_body(body, 1 << 20).await { Ok(v) => v, Err(resp) => return Ok(resp) };
        let detail = format!("status={:?} quota_updated={}", r.status, r.quota.is_some());
        let m = rt.sql.tenants().update_tenant(&slug, r.status, r.quota).await?; if r.status == Some(TenantStatus::Suspended) {
            rt.sql.cancel_tenant_queries(m.tenant_id);
            rt.sql.cancel_tenant_index_jobs(m.tenant_id); rt.sql.txn_manager().abort_tenant_txns(m.tenant_id).await;
            let _freeze = rt.sql.txn_manager().freeze_tenant_writes(m.tenant_id).await; rt.sql.txn_manager().abort_tenant_txns(m.tenant_id).await;
            s.dump_sessions.close_tenant_sessions(&rt, m.tenant_id).await; rt.sql.remove_tenant_sessions(m.tenant_id);
        }
        s.audit_admin("tenant.update", Some(slug.clone()), &slug, detail); Json(tenant_summary(&rt, &m)).into_response()
    }
    handle_delete_tenant(Path(slug): Path<String>) -> |s, rt| {
        if slug.eq_ignore_ascii_case(DEFAULT_TENANT_SLUG) {
            return Err(ApiError(DbError::Forbidden("cannot delete built-in default tenant".into())));
        }
        let meta = rt.sql.tenants().get_tenant(&slug).await?.ok_or_else(|| ApiError(DbError::TenantNotFound(slug.clone())))?;
        if meta.tenant_id == simpledb_common::DEFAULT_TENANT_ID || meta.tenant_id == 0 {
            return Err(ApiError(DbError::Forbidden("cannot delete built-in default tenant".into())));
        }
        let _freeze = rt.sql.txn_manager().freeze_tenant_writes(meta.tenant_id).await; rt.sql.cancel_tenant_queries(meta.tenant_id); rt.sql.cancel_tenant_index_jobs(meta.tenant_id);
        s.dump_sessions.close_tenant_sessions(&rt, meta.tenant_id).await; rt.sql.txn_manager().abort_tenant_txns(meta.tenant_id).await;
        let tid = rt.sql.tenants().delete_tenant(&slug).await?;
        drop(_freeze); // SRV-P1-4: Release `_freeze` before `remove_tenant_state`.
        rt.copr_cache.invalidate_tenant(tid);
        s.quotas.remove_tenant(tid); s.metrics.remove_tenant(&slug); s.diagnostics.remove_tenant(&slug); rt.sql.remove_tenant_state(tid); s.idem_locks.retain(|(t, _), _| *t != tid);
        s.audit_admin("tenant.delete", Some(slug.clone()), &slug, format!("tenant_id={tid}"));
        Json(json!({"deleted": true, "tenant_id": tid, "slug": slug})).into_response()
    }
    handle_issue_key(Path(slug): Path<String>, body: Body) -> |s, rt| {
        let r: IssueKeyRequest = match read_json_body(body, 1 << 20).await { Ok(v) => v, Err(resp) => return Ok(resp) };
        let (rec, api_key) = rt.sql.tenants().issue_api_key_scoped(&slug, r.role, r.rbac_roles, r.grants).await?;
        s.audit_admin("apikey.issue", Some(slug), &rec.key_id, format!("role={:?} rbac_roles={:?}", rec.role, rec.rbac_roles));
        let mut resp = (StatusCode::CREATED, Json(IssueKeyResponse { key_id: rec.key_id, role: rec.role, api_key, rbac_roles: rec.rbac_roles, grants: rec.grants })).into_response();
        attach_lsn_pair(&mut resp, &rt); resp
    }
    handle_revoke_key(Path((slug, kid)): Path<(String, String)>) -> |s, rt| {
        rt.sql.tenants().revoke_api_key(&slug, &kid).await?; s.audit_admin("apikey.revoke", Some(slug), &kid, "revoked");
        Json(json!({"revoked": true, "key_id": kid})).into_response()
    }
    handle_list_roles(Path(slug): Path<String>) -> |_s, rt| {
        let m = rt.sql.tenants().get_tenant(&slug).await?.ok_or(ApiError(DbError::TenantNotFound(slug)))?;
        Json(json!({"tenant": m.slug, "roles": m.rbac_roles, "builtin_roles": ["readonly", "read_write", "dml", "ddl", "admin"]})).into_response()
    }
    handle_upsert_role(Path(slug): Path<String>, body: Body) -> |s, rt| {
        let r: UpsertRoleRequest = match read_json_body(body, 1 << 20).await { Ok(v) => v, Err(resp) => return Ok(resp) };
        let rn = r.name.clone(); let m = rt.sql.tenants().upsert_rbac_role(&slug, RbacRole { name: r.name, grants: r.grants }).await?;
        s.audit_admin("rbac.role_upsert", Some(slug), &rn, "upserted"); Json(tenant_summary(&rt, &m)).into_response()
    }
    handle_delete_role(Path((slug, rn)): Path<(String, String)>) -> |s, rt| {
        let _ = rt.sql.tenants().delete_rbac_role(&slug, &rn).await?; s.audit_admin("rbac.role_delete", Some(slug), &rn, "deleted");
        Json(json!({"deleted": true, "role": rn})).into_response()
    }
    handle_admin_compact() -> |s, rt| {
        let safe_ts = rt.sql.txn_manager().min_active_snapshot_lsn(); rt.sql.storage().compact_now(safe_ts).await?;
        let vlsn = rt.sql.storage().visible_lsn();
        s.audit_admin("admin.compact", None, "storage", format!("safe_gc_ts={safe_ts} visible_lsn={vlsn}"));
        Json(json!({"compacted": true, "safe_gc_ts": safe_ts, "visible_lsn": vlsn})).into_response()
    }
    handle_diag_slow_queries(Query(q): Query<LimitQuery>) -> |s, _rt| { Json(json!({"threshold_ms": s.diagnostics.slow_query_threshold_ms(), "slow_queries_total": s.diagnostics.slow_queries_total(), "queries": s.diagnostics.recent_slow_queries(q.limit.unwrap_or(100).min(512))})).into_response() }
    handle_diag_update_config(body: Body) -> |s, _rt| { let r: UpdateDiagConfigRequest = match read_json_body(body, 64 << 10).await { Ok(v) => v, Err(resp) => return Ok(resp) }; s.diagnostics.set_slow_query_threshold_ms(r.slow_query_threshold_ms); s.audit_admin("diagnostics.config", None, "slow_query_threshold_ms", r.slow_query_threshold_ms.to_string()); Json(json!({"slow_query_threshold_ms": r.slow_query_threshold_ms})).into_response() }
    handle_diag_locks() -> |_s, rt| { Json(rt.sql.txn_manager().lock_manager().snapshot_diagnostics()).into_response() }
    handle_diag_deadlocks() -> |_s, rt| { let lm = rt.sql.txn_manager().lock_manager(); Json(json!({"deadlocks_total": lm.deadlocks_total(), "deadlocks": lm.recent_deadlocks()})).into_response() }
    handle_diag_txns() -> |_s, rt| { let txns = rt.sql.txn_manager().list_active_txns().await; Json(json!({"active_count": txns.len(), "txns": txns})).into_response() }
    handle_diag_kill_txn(Path(raw): Path<String>) -> |s, rt| {
        let tx_id = Uuid::parse_str(&raw).or_else(|_| TxToken::decode(&raw).map(|t| t.tx_id)).map_err(|_| ApiError(DbError::TransactionNotFound(format!("invalid tx_id '{raw}'"))))?;
        let killed = rt.sql.txn_manager().kill_tx(tx_id).await?;
        s.diagnostics.record_audit("txn.kill", "admin", None, tx_id.to_string(), if killed { "ok" } else { "not_found" }, format!("killed={killed}"));
        Json(json!({"killed": killed, "tx_id": tx_id})).into_response()
    }
    handle_diag_audit(Query(q): Query<LimitQuery>) -> |s, _rt| { Json(json!({"auth_failures_total": s.diagnostics.auth_failures_total(), "events": s.diagnostics.recent_audit_events(q.limit.unwrap_or(100).min(512))})).into_response() }
    handle_diag_get_log_level() -> |_s, _rt| { Json(json!({"filter": crate::logging::current_log_filter()})).into_response() }
    handle_diag_set_log_level(body: Body) -> |s, _rt| {
        let r: UpdateLogLevelRequest = match read_json_body(body, 16 << 10).await { Ok(v) => v, Err(resp) => return Ok(resp) };
        crate::logging::reload_log_filter(&r.filter).map_err(|e| ApiError(sem_err(e)))?;
        s.audit_admin("diagnostics.log_level", None, "log_filter", &r.filter);
        Json(json!({"filter": crate::logging::current_log_filter()})).into_response()
    }
    handle_diag_statements(Query(q): Query<StatementsQuery>) -> |s, _rt| {
        let sort = q.sort.as_deref().unwrap_or("total_ms");
        let limit = q.limit.unwrap_or(50).clamp(1, 500);
        let rows = s.diagnostics.top_statements(sort, limit, q.tenant.as_deref());
        Json(json!({"sort": sort, "count": rows.len(), "statements": rows})).into_response()
    }
    handle_diag_statements_reset() -> |s, _rt| {
        let cleared = s.diagnostics.reset_statements();
        s.audit_admin("diagnostics.statements_reset", None, "statements", format!("cleared={cleared}"));
        Json(json!({"reset": true, "cleared": cleared})).into_response()
    }
    handle_diag_queries(Query(q): Query<ActiveQueriesQuery>) -> |_s, rt| {
        let tid = match q.tenant.as_deref() {
            Some(slug) => match rt.sql.tenants().get_tenant(slug).await? {
                Some(m) => Some(m.tenant_id),
                None => return Ok(Json(json!({"active_count": 0, "queries": []})).into_response()),
            },
            None => None,
        };
        let queries = rt.sql.list_active_queries(tid);
        Json(json!({"active_count": queries.len(), "queries": queries})).into_response()
    }
    handle_diag_kill_query(Path(query_id): Path<u64>) -> |s, rt| {
        let killed = rt.sql.kill_query(query_id, None)?;
        s.diagnostics.record_audit("query.kill", "admin", None, query_id.to_string(), if killed { "ok" } else { "not_found" }, format!("killed={killed}"));
        Json(json!({"killed": killed, "query_id": query_id})).into_response()
    }
    handle_admin_cluster_status() -> |s, rt| {
        if let Some(ref c) = s.native_cluster {
            let info = c.info();
            let (cache, l2_bytes) = c.cache_metrics();
            let rpc = c.rpc_metrics();
            return Ok(Json(json!({
                "mode": "native",
                "info": info,
                "cache": cache,
                "cache_l2_resident_bytes": l2_bytes,
                "rpc": {
                    "oltp_permits_available": rpc.oltp_permits_available,
                    "olap_permits_available": rpc.olap_permits_available,
                    "calls_total": rpc.calls_total,
                    "errors_total": rpc.errors_total,
                    "redirects_total": rpc.redirects_total,
                    "busy_rejects_total": rpc.busy_rejects_total,
                }
            })).into_response());
        }
        let st = rt.sql.storage();
        Json(json!({
            "mode": "single_node",
            "role": rt.role,
            "cell_id": s.cell_id,
            "visible_lsn": st.visible_lsn(),
            "durable_lsn": st.durable_lsn(),
            "writer_epoch": st.writer_epoch(),
            "active_txns": rt.sql.txn_manager().active_txn_count(),
        })).into_response()
    }
    handle_admin_cluster_overview() -> |s, rt| {
        let Some(ref c) = s.native_cluster else {
            let st = rt.sql.storage();
            return Ok(Json(json!({
                "mode": "single_node",
                "role": rt.role,
                "cell_id": s.cell_id,
                "visible_lsn": st.visible_lsn(),
                "durable_lsn": st.durable_lsn(),
                "active_txns": rt.sql.txn_manager().active_txn_count(),
            })).into_response());
        };
        let local_id = c.net.local();
        let node_ids: Vec<u64> = c.net.nodes();
        let futs = node_ids.into_iter().map(|nid| {
            let cluster = c.clone();
            async move {
                if nid == local_id {
                    let info = cluster.info();
                    json!({"node_id": nid, "reachable": true, "info": info})
                } else {
                    match tokio::time::timeout(Duration::from_secs(3), crate::native::inspect(&cluster.net, nid)).await {
                        Ok(Ok(info)) => json!({"node_id": nid, "reachable": true, "info": info}),
                        Ok(Err(e)) => json!({"node_id": nid, "reachable": false, "error": e.to_string()}),
                        Err(_) => json!({"node_id": nid, "reachable": false, "error": "timeout"}),
                    }
                }
            }
        });
        let nodes = futures::future::join_all(futs).await;
        let reachable_count = nodes.iter().filter(|n| n["reachable"] == true).count();
        let dir_summary = match tokio::time::timeout(Duration::from_secs(2), c.directory()).await {
            Ok(Ok(d)) => Some(json!({
                "revision": d.fleet.revision,
                "node_count": d.nodes.len(),
                "group_count": d.placements.len(),
                "active_job": d.fleet.current.as_ref().map(|j| json!({"id": j.request.job, "phase": format!("{:?}", j.phase)})),
            })),
            _ => None,
        };
        Json(json!({
            "mode": "native",
            "identity": c.spec.identity,
            "dr_mode": format!("{:?}", c.spec.dr.mode),
            "local_node": local_id,
            "reachable_nodes": reachable_count,
            "total_nodes": nodes.len(),
            "directory": dir_summary,
            "nodes": nodes,
        })).into_response()
    }
    handle_admin_index_jobs() -> |_s, rt| { Json(json!({"jobs": rt.sql.list_index_jobs()})).into_response() }
    handle_admin_pitr_clone(body: Body) -> |s, rt| {
        let r: PitrCloneRequest = match read_json_body(body, 1 << 20).await { Ok(v) => v, Err(resp) => return Ok(resp) };
        let (src, dst, lsn) = (r.source_tenant.clone(), r.target_tenant.clone(), r.as_of_lsn);
        let (meta, raw_key, copied) = clone_tenant_at_lsn(&s, rt.clone(), r).await?;
        s.audit_admin("pitr.clone", Some(dst), &src, format!("as_of_lsn={lsn} keys={copied}"));
        (StatusCode::CREATED, Json(json!({"tenant": tenant_summary(&rt, &meta), "initial_api_key": raw_key, "keys_cloned": copied, "as_of_lsn": lsn}))).into_response()
    }
}
macro_rules! pub_ep {
    ($($fn:ident ($($args:tt)*) -> $ret:ty { |$s:ident| $body:block })*) => {$(async fn $fn(State($s): SState, $($args)*) -> $ret { $body })*};
}
pub_ep! {
    handle_auth_me(h: HeaderMap) -> Result<Json<AuthMeResponse>, ApiError> { |s| {
        let (rt, tok) = (s.current_runtime(), extract_bearer_token(&h)); s.check_not_fenced(&rt)?;
        if match_secret(s.auth_cfg.admin_token.as_deref(), tok) {
            return Ok(Json(AuthMeResponse { authenticated: true, principal: "admin".into(), tenant: extract_tenant_slug(&h).into(), role: ApiKeyRole::ReadWrite, rbac_roles: vec!["admin".into()], grants: simpledb_common::expand_builtin_rbac_role("admin").unwrap_or_default(), is_admin: true }));
        }
        let (t, jwt_admin, _) = authenticate_tenant_inner(&s, &rt, &h, false).await?;
        let is_admin = jwt_admin || t.grants.iter().any(|g| simpledb_common::is_rbac_wildcard(&g.database) && simpledb_common::is_rbac_wildcard(&g.table) && g.privileges.contains(&simpledb_common::Privilege::Admin));
        Ok(Json(AuthMeResponse { authenticated: tok.is_some() || s.auth_cfg.auth_enabled || s.oidc.is_some(), principal: t.principal, tenant: t.tenant_slug, role: t.role, rbac_roles: t.rbac_roles, grants: t.grants, is_admin }))
    }}
    handle_health() -> (StatusCode, Json<HealthResponse>) { |s| {
        let rt = s.current_runtime(); let (fenced, st) = (rt.role == NodeRole::Primary && s.is_primary_fenced(&rt), rt.sql.storage());
        (if fenced { StatusCode::SERVICE_UNAVAILABLE } else { StatusCode::OK }, Json(HealthResponse { status: if fenced { "fenced" } else { "ok" }.into(), role: rt.role, cell_id: s.cell_id.clone(), visible_lsn: st.visible_lsn(), writer_epoch: st.writer_epoch(), active_txns: rt.sql.txn_manager().active_txn_count(), safe_ts: st.safe_ts() }))
    }}
    handle_metrics(h: HeaderMap) -> Response { |s| {
        let tok = extract_bearer_token(&h);
        if let Some(ref expected) = s.metrics_auth_token {
            if !match_secret(Some(expected.as_str()), tok) {
                s.audit_denied("auth.metrics", "scraper", None, "metrics", "invalid or missing metrics auth token");
                return ApiError(unauth_err("invalid or missing metrics auth token")).into_response();
            }
        } else if s.auth_cfg.auth_enabled || s.oidc.is_some() {
            // F-10: Fail closed when auth/OIDC is enabled and `metrics_auth_token` is unset:
            // require `admin_token` or an OIDC admin JWT instead of serving metrics unauthenticated.
            let admin_ok = match_secret(s.auth_cfg.admin_token.as_deref(), tok);
            if !admin_ok {
                let mut oidc_err: Option<ApiError> = None;
                let mut oidc_ok = false;
                if let Some(t) = tok && let Some(v) = &s.oidc && OidcVerifier::looks_like_jwt(t) {
                    match v.verify_jwt(t).await {
                        Ok(c) if c.is_admin => { oidc_ok = true; }
                        Ok(c) => {
                            let msg = "OIDC principal lacks admin role for metrics";
                            s.audit_denied("auth.metrics", &c.subject, c.tenant, "metrics", msg);
                            oidc_err = Some(ApiError(DbError::Forbidden(msg.into())));
                        }
                        Err(e) => {
                            s.audit_denied("auth.metrics", "jwt", None, "metrics", e.to_string());
                            oidc_err = Some(ApiError(e));
                        }
                    }
                }
                if !oidc_ok {
                    if let Some(err) = oidc_err {
                        return err.into_response();
                    }
                    let msg = if s.auth_cfg.admin_token.is_some() {
                        "invalid or missing metrics/admin auth token"
                    } else {
                        "metrics requires metrics_auth_token or admin_token when auth is enabled"
                    };
                    s.audit_denied("auth.metrics", "scraper", None, "metrics", msg);
                    return ApiError(unauth_err(msg)).into_response();
                }
            }
        }
        let body = render_state_prometheus(&s).await;
        Response::builder().status(StatusCode::OK).header("content-type", "text/plain; version=0.0.4; charset=utf-8").body(Body::from(body)).unwrap()
    }}
    handle_auth_oidc_config() -> Json<OidcPublicConfig> { |s| {
        match s.oidc { Some(ref v) => Json(v.public_config().await), None => Json(OidcPublicConfig { enabled: false, issuer: String::new(), client_id: None, authorization_endpoint: None, token_endpoint: None, scopes: "openid profile email".into() }) }
    }}
}

fn scope_client_tx_id(principal: &str, raw: &str) -> String {
    let ph = hash_req(&principal);
    format!("p:{}:{raw}", &ph[..16])
}

fn scoped_idempotency(id: Option<simpledb_common::native::Identity>, scope: &str, principal: &str, key: &str) -> String {
    match id {
        Some(i) => format!("{scope}:{principal}:{}:{}:{key}", i.cluster_uuid, i.generation),
        None => format!("{scope}:{principal}:{key}"),
    }
}

pub async fn render_state_prometheus(s: &AppState) -> String {
    let rt = s.current_runtime();
    let mut pw = simpledb_common::observability::PromWriter::with_capacity(8192);
    s.metrics
        .write_prometheus(
            &mut pw,
            rt.role,
            &rt.sql.storage().metrics_snapshot(),
            rt.sql.txn_manager().active_txn_count(),
            rt.sql.tenants(),
            rt.sql.txn_manager().lock_manager(),
            &s.diagnostics,
            &rt.sql,
        )
        .await;
    crate::metrics::append_otel_and_runtime_metrics(
        &mut pw,
        rt.role,
        s.otel.exported_total(),
        s.otel.dropped_total(),
        rt.sql.active_query_count(),
    );
    if let Some(ref c) = s.native_cluster {
        crate::metrics::append_native_cluster_metrics(&mut pw, c, s.max_prometheus_groups);
    }
    crate::metrics::append_copr_cache_metrics_pw(&mut pw, rt.role, rt.copr_cache.snapshot());
    pw.finish()
}

async fn handle_metrics_ready(State(s): SState) -> (StatusCode, Json<HealthResponse>) {
    let rt = s.current_runtime();
    let st = rt.sql.storage();
    let ready = if let Some(ref c) = s.native_cluster {
        c.info().sql_ready
    } else {
        !(rt.role == NodeRole::Primary && s.is_primary_fenced(&rt))
    };
    (
        if ready { StatusCode::OK } else { StatusCode::SERVICE_UNAVAILABLE },
        Json(HealthResponse {
            status: if ready { "ok" } else { "not_ready" }.into(),
            role: rt.role,
            cell_id: s.cell_id.clone(),
            visible_lsn: st.visible_lsn(),
            writer_epoch: st.writer_epoch(),
            active_txns: rt.sql.txn_manager().active_txn_count(),
            safe_ts: st.safe_ts(),
        }),
    )
}

/// Start an independent lightweight observability HTTP listener (`/metrics`, `/health`, `/ready`)
/// decoupled from the public SQL port's TLS/admission/drain lifecycle.
pub async fn start_metrics_server(
    bind: SocketAddr,
    state: AppState,
    sd: watch::Receiver<bool>,
) -> DbResult<(SocketAddr, JoinHandle<()>)> {
    let listener = TcpListener::bind(bind)
        .await
        .map_err(|e| int_err(format!("bind metrics listener {bind}: {e}")))?;
    serve_metrics_listener(listener, state, sd)
}

/// Serve the observability HTTP listener on a pre-bound `TcpListener` (enables fail-fast binding).
pub fn serve_metrics_listener(
    listener: TcpListener,
    state: AppState,
    sd: watch::Receiver<bool>,
) -> DbResult<(SocketAddr, JoinHandle<()>)> {
    let addr = listener
        .local_addr()
        .map_err(|e| int_err(format!("metrics local_addr: {e}")))?;
    let app = Router::new()
        .route("/metrics", get(handle_metrics))
        .route("/v1/metrics", get(handle_metrics))
        .route("/health", get(handle_health))
        .route("/v1/health", get(handle_health))
        .route("/ready", get(handle_metrics_ready))
        .route("/v1/ready", get(handle_metrics_ready))
        .with_state(Arc::new(state));
    let handle = tokio::spawn(crate::tls::serve_axum_with_optional_tls(
        listener, app, None, sd,
    ));
    tracing::info!(addr = %addr, "metrics HTTP listener started");
    Ok((addr, handle))
}

/// Shared handle populated once a Native Multi-Raft node finishes SQL bootstrap/restore,
/// seamlessly upgrading the early `/metrics`, `/health`, and `/ready` listener to full telemetry.
#[derive(Clone, Default)]
pub struct NativeMetricsSlot(Arc<RwLock<Option<Arc<AppState>>>>);

impl NativeMetricsSlot {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn set(&self, app: AppState) {
        *self.0.write() = Some(Arc::new(app));
    }
    fn get(&self) -> Option<Arc<AppState>> {
        self.0.read().clone()
    }
}

#[derive(Clone)]
struct NativeMetricsState {
    cluster: Arc<crate::native::Cluster>,
    app: NativeMetricsSlot,
    metrics_auth_token: Option<String>,
    max_groups: usize,
}

async fn handle_native_metrics_scrape(State(ns): State<NativeMetricsState>, h: HeaderMap) -> Response {
    if let Some(app) = ns.app.get() {
        return handle_metrics(State(app), h).await;
    }
    if let Some(ref expected) = ns.metrics_auth_token
        && !match_secret(Some(expected.as_str()), extract_bearer_token(&h))
    {
        return ApiError(unauth_err("invalid or missing metrics auth token")).into_response();
    }
    let mut pw = simpledb_common::observability::PromWriter::with_capacity(4096);
    pw.write_u64(
        "simpledb_build_info",
        simpledb_common::observability::MetricType::Gauge,
        "SimpleDB build version and node role metadata.",
        &[("version", env!("CARGO_PKG_VERSION")), ("role", "primary")],
        1,
    );
    crate::metrics::append_native_cluster_metrics(&mut pw, &ns.cluster, ns.max_groups);
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "text/plain; version=0.0.4; charset=utf-8")
        .body(Body::from(pw.finish()))
        .unwrap()
}

async fn handle_native_metrics_health(State(ns): State<NativeMetricsState>) -> Response {
    if let Some(app) = ns.app.get() {
        return handle_health(State(app)).await.into_response();
    }
    (
        StatusCode::OK,
        Json(json!({
            "status": "starting",
            "role": NodeRole::Primary,
            "node_id": ns.cluster.net.local(),
            "sql_ready": false,
        })),
    )
        .into_response()
}

async fn handle_native_metrics_ready(State(ns): State<NativeMetricsState>) -> Response {
    if let Some(app) = ns.app.get() {
        return handle_metrics_ready(State(app)).await.into_response();
    }
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(json!({
            "status": "not_ready",
            "role": NodeRole::Primary,
            "node_id": ns.cluster.net.local(),
            "sql_ready": false,
        })),
    )
        .into_response()
}

/// Serve a Native Multi-Raft observability HTTP listener immediately on startup (before SQL
/// bootstrap/restore completes) so `/health` stays live (200), `/ready` reports 503 until SQL
/// admission opens, and `/metrics` immediately exports Raft/restore/DR telemetry. Once the SQL
/// `AppState` is populated into `app_slot`, all endpoints seamlessly upgrade to full metrics.
pub fn serve_native_metrics_listener(
    listener: TcpListener,
    cluster: Arc<crate::native::Cluster>,
    app_slot: NativeMetricsSlot,
    metrics_auth_token: Option<String>,
    max_groups: usize,
    sd: watch::Receiver<bool>,
) -> DbResult<(SocketAddr, JoinHandle<()>)> {
    let addr = listener
        .local_addr()
        .map_err(|e| int_err(format!("metrics local_addr: {e}")))?;
    let state = NativeMetricsState {
        cluster,
        app: app_slot,
        metrics_auth_token: metrics_auth_token.filter(|s| !s.trim().is_empty()),
        max_groups: max_groups.max(1),
    };
    let app = Router::new()
        .route("/metrics", get(handle_native_metrics_scrape))
        .route("/v1/metrics", get(handle_native_metrics_scrape))
        .route("/health", get(handle_native_metrics_health))
        .route("/v1/health", get(handle_native_metrics_health))
        .route("/ready", get(handle_native_metrics_ready))
        .route("/v1/ready", get(handle_native_metrics_ready))
        .with_state(state);
    let handle = tokio::spawn(crate::tls::serve_axum_with_optional_tls(
        listener, app, None, sd,
    ));
    tracing::info!(addr = %addr, "native metrics HTTP listener started");
    Ok((addr, handle))
}

/// Build only the authenticated SQL runtime. The fused owner controls
/// admission, routing, TLS, replication and shutdown.
#[allow(clippy::too_many_arguments)]
pub async fn native_sql_state(
    identity: simpledb_common::native::Identity,
    engine: Arc<dyn StorageEngine>, cell: String, auth: AuthConfig,
    queries: Arc<dyn simpledb_sql::engine::DistributedQuery>, memory: Arc<simpledb_sql::TenantMemRegistry>,
    copr_cache: Arc<crate::internal_dist::CellCoprCache>, stop: watch::Receiver<bool>,
) -> DbResult<AppState> {
    native_sql_state_with_options(
        identity, None, engine, cell, auth, queries, memory, copr_cache, ServerOptions::default(), stop,
    ).await.map(|(app, _)| app)
}

/// Build the Native Multi-Raft SQL runtime with full observability options (diagnostics, audit sinks,
/// OpenTelemetry tracing, OIDC, metrics auth, and direct `Cluster` telemetry hook).
#[allow(clippy::too_many_arguments)]
pub async fn native_sql_state_with_options(
    identity: simpledb_common::native::Identity,
    cluster: Option<Arc<crate::native::Cluster>>,
    engine: Arc<dyn StorageEngine>, cell: String, auth: AuthConfig,
    queries: Arc<dyn simpledb_sql::engine::DistributedQuery>, memory: Arc<simpledb_sql::TenantMemRegistry>,
    copr_cache: Arc<crate::internal_dist::CellCoprCache>, opts: ServerOptions, stop: watch::Receiver<bool>,
) -> DbResult<(AppState, Vec<JoinHandle<()>>)> {
    let cfg = StorageConfig::default();
    let txn = TxnConfig::default();
    let rt = build_node_runtime_with_memory(cell.clone(), NodeRole::Primary, engine, None, &cfg, txn.clone(), memory, None, Some(copr_cache)).await?;
    rt.sql.distributed.set(queries).map_err(|_| int_err("duplicate SQL adapter"))?;
    let mut bg = Vec::new();
    let obs = build_external_http_client(4, 5)?;
    let audit = opts.audit_sink.and_then(|c| spawn_audit_sink(cell.clone(), c, obs.clone(), stop.clone())).map(|(h, j)| { bg.push(j); h });
    let oidc = opts.oidc.filter(|c| c.enabled).map(|c| OidcVerifier::new(c, obs.clone()));
    let otel = match opts.otel {
        Some(c) => {
            let mut res_attrs = std::collections::HashMap::new();
            res_attrs.insert("simpledb.cell_id".into(), cell.clone());
            res_attrs.insert("simpledb.cluster_uuid".into(), identity.cluster_uuid.to_string());
            res_attrs.insert("simpledb.generation".into(), identity.generation.to_string());
            if let Some(ref cl) = cluster {
                res_attrs.insert("simpledb.node_id".into(), cl.net.local().to_string());
            }
            let (t, j) = OtelTracer::spawn_with_resource(c, obs, stop.clone(), res_attrs);
            bg.extend(j);
            if let Some(ref cl) = cluster {
                cl.set_otel_tracer(t.clone());
            }
            t
        }
        None => OtelTracer::disabled("simpledb-native"),
    };
    let mut app = make_app_state(cell, rt, cfg, opts.client_tls, auth, oidc, txn, NodeRole::Primary,
        opts.diagnostics, audit, otel, stop.clone());
    app.native_identity = Some(identity);
    app.native_cluster = cluster;
    app.metrics_auth_token = opts.metrics_auth_token.filter(|s| !s.trim().is_empty());
    if opts.max_prometheus_groups > 0 { app.max_prometheus_groups = opts.max_prometheus_groups; }
    if opts.max_query_body_bytes > 0 { app.max_query_body_bytes = opts.max_query_body_bytes; }
    app.max_ingress_body_bytes = DEFAULT_MAX_INGRESS_BODY_BYTES.max(app.max_query_body_bytes.saturating_mul(2));
    if opts.max_compressed_body_bytes > 0 { app.max_compressed_body_bytes = opts.max_compressed_body_bytes; }
    if opts.max_dump_sessions_global > 0 || opts.max_dump_sessions_per_tenant > 0 {
        app.dump_sessions = DumpSessionManager::with_limits(opts.max_dump_sessions_global, opts.max_dump_sessions_per_tenant);
    }
    // SEC-13: Spawn session/dump/tenant-state reaper in Native Multi-Raft mode too so idle
    // SQL sessions, temp tables, table locks, and dump pins are reclaimed automatically.
    bg.push(spawn_dump_session_reaper(app.clone(), stop));
    Ok((app, bg))
}

/// Returns true when the request targets the default tenant (no custom `x-db-tenant` header).
pub fn native_request_is_default_tenant(headers: &HeaderMap) -> bool {
    extract_tenant_slug(headers) == DEFAULT_TENANT_SLUG
}

/// SEC-8: Zero-TSO async pre-authentication check run BEFORE allocating a Meta snapshot.
/// Verifies admin tokens, OIDC JWT signatures/claims in memory, and API key format / cached
/// membership / miss-refresh budget so unauthenticated floods never hit Meta Raft TSO.
pub async fn native_precheck_auth_async(s: &AppState, headers: &HeaderMap, path: &str) -> Result<(), ApiError> {
    let tok = extract_bearer_token(headers);
    let admin = path.starts_with("/v1/admin/");
    if admin {
        if match_secret(s.auth_cfg.admin_token.as_deref(), tok) {
            return Ok(());
        }
        if let Some(t) = tok && let Some(v) = &s.oidc && OidcVerifier::looks_like_jwt(t) {
            return match v.verify_jwt(t).await {
                Ok(c) if c.is_admin => Ok(()),
                Ok(c) => {
                    let msg = "OIDC principal lacks admin role";
                    s.audit_denied("auth.admin", &c.subject, c.tenant, "admin", msg);
                    Err(ApiError(DbError::Forbidden(msg.into())))
                }
                Err(e) => {
                    s.audit_denied("auth.admin", "jwt", None, "admin", e.to_string());
                    Err(ApiError(e))
                }
            };
        }
        if s.auth_cfg.admin_token.is_some() {
            s.audit_denied("auth.admin", "unknown", None, "admin", "invalid or missing admin token");
            return Err(ApiError(unauth_err("invalid or missing admin token")));
        }
        if s.auth_cfg.auth_enabled || s.oidc.is_some() {
            s.audit_denied("auth.admin", "unknown", None, "admin", "admin_token not configured");
            return Err(ApiError(unauth_err("admin endpoints disabled: admin_token required")));
        }
        return Ok(());
    }
    if path == "/v1/auth/me" && match_secret(s.auth_cfg.admin_token.as_deref(), tok) {
        return Ok(());
    }
    if s.auth_cfg.auth_enabled || s.oidc.is_some() {
        let slug = extract_tenant_slug(headers);
        let Some(raw) = tok else {
            s.audit_denied("auth.tenant", "client", Some(slug.into()), slug, "missing Authorization Bearer API key");
            return Err(ApiError(unauth_err("missing Authorization Bearer API key")));
        };
        if let Some(v) = &s.oidc && OidcVerifier::looks_like_jwt(raw) {
            let c = v.verify_jwt(raw).await.map_err(|e| {
                s.audit_denied("auth.oidc", "jwt", Some(slug.into()), slug, e.to_string());
                ApiError(e)
            })?;
            if !c.is_admin {
                let deny = match c.tenant.as_deref() {
                    Some(ct) if ct != slug => Some(format!("JWT tenant '{ct}' cannot access '{slug}'")),
                    None if slug != DEFAULT_TENANT_SLUG => Some(format!("JWT missing tenant for '{slug}'")),
                    _ => None,
                };
                if let Some(m) = deny {
                    s.audit_denied("auth.oidc", &c.subject, Some(slug.into()), slug, &m);
                    return Err(ApiError(DbError::Forbidden(m)));
                }
            }
            return Ok(());
        }
        let rt = s.current_runtime();
        match rt.sql.tenants().precheck_cached_api_key(slug, raw) {
            PrecheckKeyResult::CachedHit | PrecheckKeyResult::AllowRefresh => return Ok(()),
            PrecheckKeyResult::Invalid | PrecheckKeyResult::RateLimited => {
                s.audit_denied("auth.tenant", "client", Some(slug.into()), slug, "invalid tenant API key");
                return Err(ApiError(unauth_err("invalid tenant API key")));
            }
        }
    }
    Ok(())
}

/// Fast pre-snapshot auth rejection to avoid allocating a TSO or pinning a live
/// snapshot for obviously unauthenticated requests (e.g., missing Bearer token or invalid admin token).
pub fn native_precheck_auth(s: &AppState, headers: &HeaderMap, admin: bool) -> Result<(), ApiError> {
    let tok = extract_bearer_token(headers);
    if admin {
        if match_secret(s.auth_cfg.admin_token.as_deref(), tok) {
            return Ok(());
        }
        if let Some(t) = tok && s.oidc.is_some() && OidcVerifier::looks_like_jwt(t) {
            return Ok(());
        }
        if s.auth_cfg.admin_token.is_some() {
            s.audit_denied("auth.admin", "unknown", None, "admin", "invalid or missing admin token");
            return Err(ApiError(unauth_err("invalid or missing admin token")));
        }
        if s.auth_cfg.auth_enabled || s.oidc.is_some() {
            s.audit_denied("auth.admin", "unknown", None, "admin", "admin_token not configured");
            return Err(ApiError(unauth_err("admin endpoints disabled: admin_token required")));
        }
        return Ok(());
    }
    if (s.auth_cfg.auth_enabled || s.oidc.is_some()) && tok.is_none() {
        let slug = extract_tenant_slug(headers);
        s.audit_denied("auth.tenant", "client", Some(slug.into()), slug, "missing Authorization Bearer API key");
        return Err(ApiError(unauth_err("missing Authorization Bearer API key")));
    }
    Ok(())
}

/// Authenticate even a stale native request without decoding its business payload.
/// The normal handler authenticates requests whose binding is current.
pub async fn native_authenticate(s: &AppState, headers: &HeaderMap, admin: bool) -> Result<(), ApiError> {
    if admin {
        let mut parts = axum::http::Request::new(()).into_parts().0;
        parts.headers = headers.clone();
        AdminRt::from_request_parts(&mut parts, &Arc::new(s.clone())).await?;
    } else {
        authenticate_tenant_fresh(s, &s.current_runtime(), headers).await?;
    }
    Ok(())
}

pub async fn native_authenticate_tenant(
    s: &AppState,
    headers: &HeaderMap,
) -> Result<TenantContext, ApiError> {
    authenticate_tenant_fresh(s, &s.current_runtime(), headers).await
}

/// Read an existing receipt without a write admission, lock acquisition, allocation
/// or transaction resolver. Restrict it to the authenticated principal and grants.
pub async fn native_receipt(
    source: simpledb_common::native::Identity,
    s: &AppState, h: &HeaderMap, scope: &str, key: &str, digest: &str,
) -> Result<Option<(u64, Value)>, ApiError> {
    let pre = TenantReq::prepare(s, h, Some(false), None).await?;
    let tr = TenantReq::finalize(s, pre, (false, Some(1), false)).await?;
    if !matches!(scope, "query" | "query_stream" | "tx_commit" | "tx_batch" | "execute_prepared")
        || key.is_empty() || key.len() > 1024 || digest.is_empty() { return Err(ApiError(sem_err("invalid receipt query"))); }
    let ik = scoped_idempotency(Some(source), scope, &hash_req(&tr.tenant.principal), key);
    let fingerprint = hash_req(&(&tr.tenant.role, &tr.tenant.rbac_roles, &tr.tenant.grants));
    let Some((raw, lsn)) = tr.rt.sql.txn_manager().lookup_idempotency_with_lsn(tr.tenant.tenant_id, &ik).await? else { return Ok(None); };
    // Old unwrapped values are never evidence for a digest-bound lookup.
    let _: IdemEnvelope = serde_json::from_slice(&raw).map_err(|_| ApiError(sem_err("invalid receipt format")))?;
    let Some(IdemReplay { body: result, content_type: ct, lsn, .. }) =
        decode_idem_replay(raw, scope, &format!("{digest}:{fingerprint}"), lsn)?
    else { return Ok(None); }; // Partial script, no final response yet.
    let body = if ct == "application/x-ndjson" {
        Value::String(std::str::from_utf8(&result).map_err(|_| ApiError(sem_err("invalid stream receipt")))?.to_owned())
    } else {
        serde_json::from_slice(&result).map_err(|_| ApiError(sem_err("invalid receipt result")))?
    };
    Ok(Some((lsn, body)))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum BinRespMode {
    None,
    V1,
    V3,
}

#[derive(Default)]
struct ParsedSessionHeaders {
    fk_checks: Option<bool>,
    time_zone: Option<simpledb_common::TimeZoneSpec>,
    lock_wait_timeout_ms: Option<u64>,
    group_concat_max_len: Option<u64>,
    conn_id: Option<u32>,
    client_host: Option<String>,
}

impl ParsedSessionHeaders {
    fn has_semantic_overrides(&self) -> bool {
        self.fk_checks.is_some()
            || self.time_zone.is_some()
            || self.lock_wait_timeout_ms.is_some()
            || self.group_concat_max_len.is_some()
            || self.conn_id.is_some()
            || self.client_host.is_some()
    }
}

struct EphemeralSessionGuard {
    rt: Arc<NodeRuntime>,
    tenant: TenantContext,
    sid: Option<Uuid>,
}
impl Drop for EphemeralSessionGuard {
    fn drop(&mut self) {
        if let Some(sid) = self.sid.take() {
            let _ = self.rt.sql.close_session(&self.tenant, sid);
        }
    }
}

fn apply_or_open_session_headers(
    rt: &Arc<NodeRuntime>,
    tenant: &TenantContext,
    session_id: &mut Option<Uuid>,
    hdrs: &ParsedSessionHeaders,
) -> Result<Option<EphemeralSessionGuard>, ApiError> {
    if let Some(sid) = *session_id {
        apply_session_headers_hook(rt, tenant, sid, hdrs)?;
        return Ok(None);
    }
    if !hdrs.has_semantic_overrides() {
        return Ok(None);
    }
    let sid = rt.sql.sessions.open(tenant)?;
    let guard = EphemeralSessionGuard {
        rt: rt.clone(),
        tenant: tenant.clone(),
        sid: Some(sid),
    };
    apply_session_headers_hook(rt, tenant, sid, hdrs)?;
    *session_id = Some(sid);
    Ok(Some(guard))
}

#[derive(Default)]
struct ValidatedSessionConfig {
    cs_client: Option<String>,
    cs_conn: Option<String>,
    cs_results: Option<String>,
    coll_conn: Option<simpledb_common::Collation>,
    client_host: Option<Option<String>>,
}

fn validate_client_host(raw: &str) -> DbResult<Option<String>> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    // F-04: Strict host allowlist (<= 255 bytes; no `@`, spaces, control/newline, quotes, or delimiters).
    if trimmed.len() > 255
        || !trimmed.bytes().all(|b| {
            b.is_ascii_alphanumeric()
                || matches!(b, b'.' | b'-' | b'_' | b':' | b'[' | b']' | b'%')
        })
    {
        return Err(sem_err("invalid client_host"));
    }
    Ok(Some(trimmed.to_owned()))
}

fn enforce_session_header_trust(
    hdrs: &mut ParsedSessionHeaders,
    caller: CallerTrust,
    tenant: &TenantContext,
    used_signed: bool,
    has_explicit_session: bool,
) {
    if is_trusted_session_header_caller(caller, tenant, used_signed) {
        return;
    }
    // F-04: Direct untrusted non-admin HTTP callers cannot spoof `x-db-conn-id` or arbitrary `x-db-client-host`.
    hdrs.conn_id = None;
    if hdrs.client_host.is_some() || has_explicit_session {
        hdrs.client_host = caller.peer.map(|p| p.ip().to_string());
    }
}

fn parse_client_host_hdr(h: &HeaderMap) -> Result<Option<String>, ApiError> {
    match header_str(h, HDR_CLIENT_HOST).filter(|s| !s.is_empty()) {
        Some(raw) => Ok(validate_client_host(raw)?),
        None => Ok(None),
    }
}

fn default_collation_for_charset(cs: &str) -> DbResult<(String, simpledb_common::Collation)> {
    let coll = simpledb_sql::session::default_collation_for_charset(cs)?;
    Ok((coll.charset().to_owned(), coll))
}

fn validate_session_config_req(req: &SessionConfigRequest) -> DbResult<ValidatedSessionConfig> {
    if let Some(ref tz) = req.time_zone {
        let _ = simpledb_common::parse_time_zone(tz)?;
    }
    if let Some(secs) = req.innodb_lock_wait_timeout
        && !(1..=107_374_182).contains(&secs)
    {
        return Err(DbError::DataOutOfRange(format!(
            "innodb_lock_wait_timeout {secs} out of valid range (1..=107374182)"
        )));
    }
    if let Some(len) = req.group_concat_max_len
        && !(4..=(16u64 << 20)).contains(&len)
    {
        return Err(DbError::DataOutOfRange(format!(
            "group_concat_max_len {len} out of valid range (4..={})",
            16u64 << 20
        )));
    }
    if let Some(ref mode) = req.sql_mode {
        simpledb_sql::session::validate_sql_mode(mode)?;
    }
    let mut out = ValidatedSessionConfig::default();
    if let Some(ref host) = req.client_host {
        out.client_host = Some(validate_client_host(host)?);
    }
    if let Some(ref cs) = req.character_set_client {
        let (canon, _) = default_collation_for_charset(cs)?;
        out.cs_client = Some(canon);
    }
    if let Some(ref cs) = req.character_set_results {
        if cs.is_empty() {
            out.cs_results = Some(String::new());
        } else {
            let (canon, _) = default_collation_for_charset(cs)?;
            out.cs_results = Some(canon);
        }
    }
    let conn_cs_parsed = match req.character_set_connection.as_deref() {
        Some(cs) => Some(default_collation_for_charset(cs)?),
        None => None,
    };
    let conn_coll_parsed = match req.collation_connection.as_deref() {
        Some(c) => Some(simpledb_common::Collation::try_from_name(c)?),
        None => None,
    };
    match (conn_cs_parsed, conn_coll_parsed) {
        (Some((cs, _)), Some(coll)) => {
            if coll.charset() != cs {
                return Err(DbError::IllegalMixOfCollations(format!(
                    "collation '{}' is not valid for character set '{cs}'",
                    coll.sql_name()
                )));
            }
            out.cs_conn = Some(cs);
            out.coll_conn = Some(coll);
        }
        (Some((cs, def_coll)), None) => {
            out.cs_conn = Some(cs);
            out.coll_conn = Some(def_coll);
        }
        (None, Some(coll)) => {
            out.cs_conn = Some(coll.charset().to_owned());
            out.coll_conn = Some(coll);
        }
        (None, None) => {}
    }
    Ok(out)
}

fn parse_session_headers(h: &HeaderMap) -> Result<ParsedSessionHeaders, ApiError> {
    let mut out = ParsedSessionHeaders::default();
    if let Some(raw) = header_str(h, HDR_FK_CHECKS).filter(|s| !s.is_empty()) {
        out.fk_checks = Some(match raw.to_ascii_lowercase().as_str() {
            "1" | "true" | "on" => true,
            "0" | "false" | "off" => false,
            _ => return Err(ApiError(sem_err(format!("invalid {HDR_FK_CHECKS}: '{raw}'")))),
        });
    }
    if let Some(raw) = header_str(h, HDR_TIME_ZONE).filter(|s| !s.is_empty()) {
        out.time_zone = Some(simpledb_common::parse_time_zone(raw)?);
    }
    if let Some(raw) = header_str(h, HDR_LOCK_WAIT_TIMEOUT_MS).filter(|s| !s.is_empty()) {
        out.lock_wait_timeout_ms = Some(
            raw.parse::<u64>()
                .map_err(|_| ApiError(sem_err(format!("invalid {HDR_LOCK_WAIT_TIMEOUT_MS}: '{raw}'"))))?,
        );
    }
    if let Some(raw) = header_str(h, HDR_GROUP_CONCAT_MAX_LEN).filter(|s| !s.is_empty()) {
        out.group_concat_max_len = Some(
            raw.parse::<u64>()
                .map_err(|_| ApiError(sem_err(format!("invalid {HDR_GROUP_CONCAT_MAX_LEN}: '{raw}'"))))?,
        );
    }
    if let Some(raw) = header_str(h, HDR_CONN_ID).filter(|s| !s.is_empty()) {
        out.conn_id = Some(
            raw.parse::<u32>()
                .map_err(|_| ApiError(sem_err(format!("invalid {HDR_CONN_ID}: '{raw}'"))))?,
        );
    }
    out.client_host = parse_client_host_hdr(h)?;
    Ok(out)
}

fn apply_session_headers_hook(
    rt: &NodeRuntime,
    tenant: &TenantContext,
    sid: Uuid,
    hdrs: &ParsedSessionHeaders,
) -> Result<(), ApiError> {
    if let Some(fk) = hdrs.fk_checks {
        rt.sql.sessions.set_foreign_key_checks(tenant, sid, fk)?;
    }
    if let Some(ref tz) = hdrs.time_zone {
        rt.sql.sessions.set_time_zone(tenant, sid, &tz.canonical_name())?;
    }
    if let Some(ms) = hdrs.lock_wait_timeout_ms {
        let secs = ms.div_ceil(1000).max(1);
        rt.sql.sessions.set_innodb_lock_wait_timeout(tenant, sid, secs)?;
    }
    if let Some(len) = hdrs.group_concat_max_len {
        rt.sql.sessions.set_group_concat_max_len(tenant, sid, len as usize)?;
    }
    if let Some(cid) = hdrs.conn_id {
        rt.sql.sessions.set_conn_id(tenant, sid, u64::from(cid))?;
    }
    if let Some(ref host) = hdrs.client_host {
        rt.sql.sessions.set_client_host(tenant, sid, Some(host.clone()))?;
    }
    Ok(())
}

struct PreparedDesc {
    param_count: usize,
    statement_kind: &'static str,
    columns: Vec<simpledb_common::ColumnMeta>,
    route_template: Option<simpledb_common::native::RouteTemplate>,
}

fn stmt_kind_str(k: StatementKind) -> &'static str {
    match k {
        StatementKind::ReadOnly => "read_only",
        StatementKind::Write => "write",
        StatementKind::Ddl => "ddl",
        StatementKind::Prepared => "prepared",
        StatementKind::TxBegin { .. } => "tx_begin",
        StatementKind::TxCommit => "tx_commit",
        StatementKind::TxRollback => "tx_rollback",
        StatementKind::UseDatabase => "use_database",
    }
}

async fn describe_prepared_sql(
    rt: &NodeRuntime,
    tenant: &TenantContext,
    db: &str,
    session_id: Option<Uuid>,
    tx_id: Option<TxId>,
    sql: &str,
    no_bs: bool,
) -> DbResult<PreparedDesc> {
    let fut = rt
        .sql
        .describe_prepared_sql_full(tenant, db, sql, session_id, tx_id);
    // F-05: Scope NO_BACKSLASH_ESCAPES around prepare description so `SimpleDbDialect`
    // honors the session sql_mode while tokenizing and binding the statement.
    let desc = if no_bs {
        simpledb_sql::session::scope_sql_mode_flags(MODE_NO_BACKSLASH_ESCAPES, fut).await?
    } else {
        fut.await?
    };
    let kind = classify_sql_ext(sql, no_bs);
    Ok(PreparedDesc {
        param_count: desc.param_count,
        statement_kind: stmt_kind_str(kind),
        columns: desc.columns,
        route_template: desc.route_template,
    })
}

#[cfg(test)]
mod secfix_server_tests {
    use super::*;
    use axum::extract::ConnectInfo;
    use tower::ServiceExt;

    #[test]
    fn f04_validate_client_host_rejects_injection_and_oversize() {
        for bad in [
            "user@127.0.0.1",
            "host\nnewline",
            "host\r\nheader",
            "host with spaces",
            "host;drop",
            "host'quote",
            &"a".repeat(256),
        ] {
            assert!(
                validate_client_host(bad).is_err(),
                "F-04: invalid client_host '{bad}' must be rejected"
            );
        }
        for good in ["127.0.0.1", "::1", "[::1]", "10.20.30.40", "proxy-01.internal", "%"] {
            assert_eq!(validate_client_host(good).unwrap().as_deref(), Some(good));
        }
        assert_eq!(validate_client_host("   ").unwrap(), None);
    }

    #[tokio::test]
    async fn f05_mode_no_backslash_escapes_bit_matches_sql_engine() {
        let on = simpledb_sql::session::scope_sql_mode_flags(MODE_NO_BACKSLASH_ESCAPES, async {
            simpledb_sql::session::has_sql_mode("NO_BACKSLASH_ESCAPES")
        })
        .await;
        assert!(on, "MODE_NO_BACKSLASH_ESCAPES bit must enable NO_BACKSLASH_ESCAPES in simpledb-sql");
        let off = simpledb_sql::session::scope_sql_mode_flags(0, async {
            simpledb_sql::session::has_sql_mode("NO_BACKSLASH_ESCAPES")
        })
        .await;
        assert!(!off);
    }

    #[tokio::test]
    async fn f02_f04_f05_f10_server_security_hardening() {
        let auth = AuthConfig {
            auth_enabled: true,
            admin_token: Some("secfix-adm-tok".into()),
        };
        let node = start_primary_node_with_options(
            "127.0.0.1:0".parse().unwrap(),
            "secfix-cell",
            StorageConfig::default(),
            TxnConfig::default(),
            auth,
            ServerOptions::default(),
        )
        .await
        .unwrap();
        let base = node.url();
        let http = reqwest::Client::new();

        // F-10: `/v1/metrics` must require admin_token when auth_enabled=true & metrics_auth_token=None.
        assert_eq!(
            http.get(format!("{base}/v1/metrics")).send().await.unwrap().status(),
            401,
            "F-10: unauthenticated /v1/metrics must fail closed when auth_enabled=true"
        );
        assert_eq!(
            http.get(format!("{base}/v1/metrics"))
                .header("authorization", "Bearer wrong")
                .send()
                .await
                .unwrap()
                .status(),
            401
        );
        let m_ok = http
            .get(format!("{base}/v1/metrics"))
            .header("authorization", "Bearer secfix-adm-tok")
            .send()
            .await
            .unwrap();
        assert_eq!(m_ok.status(), 200);
        assert!(m_ok.text().await.unwrap().contains("simpledb_"));

        // Create tenant with tight concurrency=1 and tenant_memory=128 KiB, plus ReadOnly & ReadWrite keys.
        let ct: Value = http
            .post(format!("{base}/v1/admin/tenants"))
            .header("authorization", "Bearer secfix-adm-tok")
            .json(&json!({
                "slug": "sec_t",
                "quota": {
                    "max_qps": 1000,
                    "max_write_qps": 1000,
                    "max_concurrent_queries": 1,
                    "max_active_txns": 32,
                    "max_query_timeout_ms": 5000,
                    "max_scan_rows": 10000,
                    "max_storage_bytes": 10485760,
                    "max_query_memory_bytes": 131072,
                    "max_tenant_memory_bytes": 131072
                }
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let rw_key = ct["initial_api_key"].as_str().unwrap().to_string();
        let ro_resp: Value = http
            .post(format!("{base}/v1/admin/tenants/sec_t/keys"))
            .header("authorization", "Bearer secfix-adm-tok")
            .json(&json!({"role": "read_only"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let ro_key = ro_resp["api_key"].as_str().unwrap().to_string();

        // F-10: Tenant API key cannot scrape /v1/metrics.
        assert_eq!(
            http.get(format!("{base}/v1/metrics"))
                .header("authorization", format!("Bearer {rw_key}"))
                .send()
                .await
                .unwrap()
                .status(),
            401
        );

        // F-02a: ReadOnly on `/v1/tx/batch` rejected BEFORE reading/deserializing body (even invalid JSON!).
        let ro_txb = http
            .post(format!("{base}/v1/tx/batch"))
            .header("x-db-tenant", "sec_t")
            .header("authorization", format!("Bearer {ro_key}"))
            .header("content-type", "application/json")
            .body("not-even-valid-json{{{")
            .send()
            .await
            .unwrap();
        assert_eq!(
            ro_txb.status(),
            403,
            "F-02: ReadOnly /v1/tx/batch must be rejected in prepare BEFORE reading/parsing body"
        );

        // F-02b: `POST /v1/sessions` caps body to 4 KiB (not 72 MiB!).
        let big_sess = http
            .post(format!("{base}/v1/sessions"))
            .header("x-db-tenant", "sec_t")
            .header("authorization", format!("Bearer {rw_key}"))
            .body(vec![b' '; 8192])
            .send()
            .await
            .unwrap();
        assert_eq!(big_sess.status(), 413, "F-02: /v1/sessions must reject >4 KiB body with 413");

        // F-02c: `IngressMemGuard` rejects body exceeding tenant memory budget (128 KiB) before deserialization.
        let oversized_for_tenant = format!(
            "{{\"sql\":\"SELECT '{}'\"}}",
            "x".repeat(200 * 1024)
        );
        let mem_rej = http
            .post(format!("{base}/v1/query"))
            .header("x-db-tenant", "sec_t")
            .header("authorization", format!("Bearer {rw_key}"))
            .header("content-type", "application/json")
            .body(oversized_for_tenant)
            .send()
            .await
            .unwrap();
        assert_ne!(mem_rej.status(), 200, "F-02: body exceeding tenant memory quota must be rejected");
        assert_eq!(
            node.state.ingress_body_bytes.load(Ordering::Acquire),
            0,
            "F-02: IngressMemGuard must release reserved bytes on error"
        );

        // F-02d: Pre-body concurrency limit rejects before reading/parsing body when slot is occupied.
        let rt = node.state.current_runtime();
        let tctx = rt
            .sql
            .tenants()
            .authenticate("sec_t", Some(&rw_key), true)
            .await
            .unwrap();
        let held = node.state.quotas.acquire_concurrency(&tctx).unwrap();
        let conc_rej = http
            .post(format!("{base}/v1/query"))
            .header("x-db-tenant", "sec_t")
            .header("authorization", format!("Bearer {rw_key}"))
            .header("content-type", "application/json")
            .body("invalid-json{{{")
            .send()
            .await
            .unwrap();
        assert_eq!(
            conc_rej.status(),
            429,
            "F-02: max_concurrent_queries must reject BEFORE body read/parse"
        );
        drop(held);

        // Seed table for F-05 test.
        assert_eq!(
            http.post(format!("{base}/v1/query"))
                .header("x-db-tenant", "sec_t")
                .header("authorization", format!("Bearer {rw_key}"))
                .json(&json!({"sql": "CREATE TABLE t_nobs (id INT PRIMARY KEY)"}))
                .send()
                .await
                .unwrap()
                .status(),
            200
        );

        // F-05: NO_BACKSLASH_ESCAPES classification & splitting via session config AND SQL SET.
        let sess_ro: Value = http
            .post(format!("{base}/v1/sessions"))
            .header("x-db-tenant", "sec_t")
            .header("authorization", format!("Bearer {ro_key}"))
            .json(&json!({}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let sid_ro = sess_ro["session_id"].as_str().unwrap();
        assert_eq!(
            http.post(format!("{base}/v1/sessions/{sid_ro}/config"))
                .header("x-db-tenant", "sec_t")
                .header("authorization", format!("Bearer {ro_key}"))
                .json(&json!({"sql_mode": "NO_BACKSLASH_ESCAPES"}))
                .send()
                .await
                .unwrap()
                .status(),
            200
        );
        // Under NO_BACKSLASH_ESCAPES, `SELECT '\' FROM t_nobs FOR UPDATE -- '` ends the string
        // after `\` so `FOR UPDATE` is live SQL -> MUST classify as Write and reject ReadOnly (403)!
        let nobs_for_upd = http
            .post(format!("{base}/v1/query"))
            .header("x-db-tenant", "sec_t")
            .header("authorization", format!("Bearer {ro_key}"))
            .header("x-db-session-id", sid_ro)
            .json(&json!({"sql": "SELECT '\\' FROM t_nobs FOR UPDATE -- '"}))
            .send()
            .await
            .unwrap();
        assert_eq!(
            nobs_for_upd.status(),
            403,
            "F-05: server must classify FOR UPDATE after '\\' as Write under NO_BACKSLASH_ESCAPES"
        );

        // Also verify SQL `SET sql_mode = 'NO_BACKSLASH_ESCAPES'` updates server-side splitting & classification!
        let sess_ro2: Value = http
            .post(format!("{base}/v1/sessions"))
            .header("x-db-tenant", "sec_t")
            .header("authorization", format!("Bearer {ro_key}"))
            .json(&json!({}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let sid_ro2 = sess_ro2["session_id"].as_str().unwrap();
        assert_eq!(
            http.post(format!("{base}/v1/query"))
                .header("x-db-tenant", "sec_t")
                .header("authorization", format!("Bearer {ro_key}"))
                .header("x-db-session-id", sid_ro2)
                .json(&json!({"sql": "SET sql_mode = 'NO_BACKSLASH_ESCAPES'"}))
                .send()
                .await
                .unwrap()
                .status(),
            200
        );
        // Under NO_BACKSLASH_ESCAPES set via SQL, multi-statement `SELECT '\'; INSERT INTO t_nobs VALUES (1) -- '`
        // MUST split into 2 statements, classify as Write, and reject ReadOnly (403)!
        let sql_set_split = http
            .post(format!("{base}/v1/query"))
            .header("x-db-tenant", "sec_t")
            .header("authorization", format!("Bearer {ro_key}"))
            .header("x-db-session-id", sid_ro2)
            .json(&json!({"sql": "SELECT '\\'; INSERT INTO t_nobs VALUES (1) -- '"}))
            .send()
            .await
            .unwrap();
        assert_eq!(
            sql_set_split.status(),
            403,
            "F-05: SQL SET NO_BACKSLASH_ESCAPES must split & classify hidden INSERT as Write (403)"
        );
        // Clearing sql_mode via SQL `SET sql_mode = ''` restores default backslash escaping.
        assert_eq!(
            http.post(format!("{base}/v1/query"))
                .header("x-db-tenant", "sec_t")
                .header("authorization", format!("Bearer {ro_key}"))
                .header("x-db-session-id", sid_ro2)
                .json(&json!({"sql": "SET sql_mode = ''"}))
                .send()
                .await
                .unwrap()
                .status(),
            200
        );
        let default_esc_res: Value = http
            .post(format!("{base}/v1/query"))
                .header("x-db-tenant", "sec_t")
                .header("authorization", format!("Bearer {ro_key}"))
                .header("x-db-session-id", sid_ro2)
                .json(&json!({"sql": "SELECT '\\'; INSERT INTO t_nobs VALUES (1) -- '"}))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
        assert_eq!(
            default_esc_res["rows"][0][0].as_str(),
            Some("'; INSERT INTO t_nobs VALUES (1) -- "),
            "clearing sql_mode must restore default backslash escaping: {default_esc_res}"
        );

        // F-04: Untrusted non-loopback non-admin HTTP caller cannot spoof `x-db-client-host` or `x-db-conn-id`,
        // while loopback proxy (`127.0.0.1`) CAN set them even for ReadOnly principals.
        let router = build_router_no_cors(node.state.clone());
        let remote_peer: SocketAddr = "203.0.113.99:5555".parse().unwrap();
        let mut req_open = axum::http::Request::builder()
            .method("POST")
            .uri("/v1/sessions")
            .header("x-db-tenant", "sec_t")
            .header("authorization", format!("Bearer {ro_key}"))
            .header("x-db-client-host", "127.0.0.1")
            .header("x-db-conn-id", "9999")
            .body(Body::from("{}"))
            .unwrap();
        req_open.extensions_mut().insert(ConnectInfo(remote_peer));
        let resp_open = router.clone().oneshot(req_open).await.unwrap();
        assert_eq!(resp_open.status(), 200);
        let open_bytes = axum::body::to_bytes(resp_open.into_body(), 64 * 1024).await.unwrap();
        let open_v: Value = serde_json::from_slice(&open_bytes).unwrap();
        let untrusted_sid = open_v["session_id"].as_str().unwrap();

        // Untrusted config update attempt must ALSO ignore spoofed client_host/conn_id.
        let mut req_cfg = axum::http::Request::builder()
            .method("POST")
            .uri(format!("/v1/sessions/{untrusted_sid}/config"))
            .header("x-db-tenant", "sec_t")
            .header("authorization", format!("Bearer {ro_key}"))
            .header("content-type", "application/json")
            .body(Body::from(r#"{"client_host":"127.0.0.1","conn_id":8888}"#))
            .unwrap();
        req_cfg.extensions_mut().insert(ConnectInfo(remote_peer));
        assert_eq!(router.clone().oneshot(req_cfg).await.unwrap().status(), 200);

        let mut req_q = axum::http::Request::builder()
            .method("POST")
            .uri("/v1/query")
            .header("x-db-tenant", "sec_t")
            .header("authorization", format!("Bearer {ro_key}"))
            .header("x-db-session-id", untrusted_sid)
            .header("content-type", "application/json")
            .body(Body::from(r#"{"sql":"SELECT USER(), CONNECTION_ID()"}"#))
            .unwrap();
        req_q.extensions_mut().insert(ConnectInfo(remote_peer));
        let resp_q = router.clone().oneshot(req_q).await.unwrap();
        let q_bytes = axum::body::to_bytes(resp_q.into_body(), 64 * 1024).await.unwrap();
        let q_v: Value = serde_json::from_slice(&q_bytes).unwrap();
        let user_str = q_v["rows"][0][0].as_str().unwrap();
        let cid_val = q_v["rows"][0][1].as_u64().unwrap();
        assert!(
            user_str.ends_with("@203.0.113.99"),
            "F-04: untrusted peer must see real peer IP in USER(), got {user_str}"
        );
        assert_ne!(cid_val, 9999);
        assert_ne!(cid_val, 8888);

        // Trusted loopback proxy (`127.0.0.1`) with the same ReadOnly key honors headers cleanly.
        let local_peer: SocketAddr = "127.0.0.1:4444".parse().unwrap();
        let mut req_proxy = axum::http::Request::builder()
            .method("POST")
            .uri("/v1/query")
            .header("x-db-tenant", "sec_t")
            .header("authorization", format!("Bearer {ro_key}"))
            .header("x-db-client-host", "198.51.100.7")
            .header("x-db-conn-id", "7777")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"sql":"SELECT USER(), CONNECTION_ID()"}"#))
            .unwrap();
        req_proxy.extensions_mut().insert(ConnectInfo(local_peer));
        let resp_proxy = router.oneshot(req_proxy).await.unwrap();
        let p_bytes = axum::body::to_bytes(resp_proxy.into_body(), 64 * 1024).await.unwrap();
        let p_v: Value = serde_json::from_slice(&p_bytes).unwrap();
        assert!(p_v["rows"][0][0].as_str().unwrap().ends_with("@198.51.100.7"));
        assert_eq!(p_v["rows"][0][1].as_u64(), Some(7777));

        node.shutdown().await;
    }

    #[tokio::test]
    async fn f07_piggyback_tx_rolls_back_on_client_disconnect() {
        let node = start_primary_node_with_options(
            "127.0.0.1:0".parse().unwrap(),
            "pb-cell",
            StorageConfig::default(),
            TxnConfig {
                lock_wait_timeout_ms: 10_000,
                ..TxnConfig::default()
            },
            AuthConfig::default(),
            ServerOptions::default(),
        )
        .await
        .unwrap();
        let base = node.url();
        let http = reqwest::Client::new();

        assert_eq!(
            http.post(format!("{base}/v1/query"))
                .json(&json!({"sql": "CREATE TABLE pb_t (id INT PRIMARY KEY, v INT)"}))
                .send()
                .await
                .unwrap()
                .status(),
            200
        );
        assert_eq!(
            http.post(format!("{base}/v1/query"))
                .json(&json!({"sql": "INSERT INTO pb_t VALUES (1, 10)"}))
                .send()
                .await
                .unwrap()
                .status(),
            200
        );

        // Hold exclusive row lock on id=1 in tx1.
        let tx1: Value = http
            .post(format!("{base}/v1/tx/begin"))
            .json(&json!({}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let tx1_id = tx1["tx_id"].as_str().unwrap().to_string();
        assert_eq!(
            http.post(format!("{base}/v1/query"))
                .header("x-tx-id", &tx1_id)
                .json(&json!({"sql": "UPDATE pb_t SET v = 11 WHERE id = 1"}))
                .send()
                .await
                .unwrap()
                .status(),
            200
        );

        // Start a piggybacked `begin_tx` query directly against the router and drop its future
        // mid-flight while it is blocked waiting on tx1's lock (simulating client disconnect).
        let router = build_router_no_cors(node.state.clone());
        let req = axum::http::Request::builder()
            .method("POST")
            .uri("/v1/query")
            .header("content-type", "application/json")
            .body(Body::from(
                r#"{"sql":"UPDATE pb_t SET v = 22 WHERE id = 1","begin_tx":{"read_only":false}}"#,
            ))
            .unwrap();
        let mut handle = tokio::spawn(async move { router.oneshot(req).await });

        let rt = node.state.current_runtime();
        tokio::time::timeout(Duration::from_secs(3), async {
            while rt.sql.txn_manager().active_txn_count() < 2 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("piggyback_tx should start and block on lock");

        // Abort/drop the in-flight handler future -> PiggybackTxGuard::drop must spawn rollback!
        handle.abort();
        let _ = (&mut handle).await;

        // Roll back tx1 and verify active_txn_count drains cleanly to 0 (no orphaned piggyback_tx!).
        assert_eq!(
            http.post(format!("{base}/v1/tx/rollback"))
                .json(&json!({"tx_id": tx1_id}))
                .send()
                .await
                .unwrap()
                .status(),
            200
        );
        tokio::time::timeout(Duration::from_secs(3), async {
            while rt.sql.txn_manager().active_txn_count() != 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("F-07: PiggybackTxGuard::drop must roll back orphaned piggybacked transaction");

        assert_eq!(
            http.post(format!("{base}/v1/query"))
                .json(&json!({"sql": "UPDATE pb_t SET v = 33 WHERE id = 1"}))
                .send()
                .await
                .unwrap()
                .status(),
            200
        );
        node.shutdown().await;
    }

    #[tokio::test]
    async fn prepare_endpoint_returns_route_template_for_partitioned_tables() {
        use simpledb_catalog::{HashAlgo, PartitionSpec};
        use simpledb_common::{
            Datum, IsolationLevel,
            native::{RouteKeySlot, RouteTemplate, RouteTemplateKind},
        };

        let node = start_primary_node_with_options(
            "127.0.0.1:0".parse().unwrap(),
            "rt-cell",
            StorageConfig::default(),
            TxnConfig::default(),
            AuthConfig::default(),
            ServerOptions::default(),
        )
        .await
        .unwrap();
        let base = node.url();
        let http = reqwest::Client::new();
        assert_eq!(
            http.post(format!("{base}/v1/query"))
                .json(&json!({"sql": "CREATE TABLE pt_items (tenant VARCHAR(32) NOT NULL, id BIGINT NOT NULL, val VARCHAR(64), PRIMARY KEY (tenant, id))"}))
                .send()
                .await
                .unwrap()
                .status(),
            200
        );
        assert_eq!(
            http.post(format!("{base}/v1/query"))
                .json(&json!({"sql": "CREATE TABLE plain_items (id BIGINT PRIMARY KEY)"}))
                .send()
                .await
                .unwrap()
                .status(),
            200
        );

        let rt = node.state.current_runtime();
        let tenant = TenantContext::default_tenant();
        let mut part_tbl = rt
            .sql
            .catalog()
            .get_table(tenant.tenant_id, "default", "pt_items", None)
            .await
            .unwrap()
            .unwrap();
        part_tbl.partition = Some(
            PartitionSpec::new_hash(
                vec!["tenant".into(), "id".into()],
                HashAlgo::ConsistentFmix,
                4,
                &["c0".into(), "c1".into()],
            )
            .unwrap(),
        );
        let mut tx = rt
            .sql
            .txn_manager()
            .begin_ephemeral(&tenant, IsolationLevel::RepeatableRead, false)
            .unwrap();
        rt.sql
            .catalog()
            .save_table_schema(
                tenant.tenant_id,
                &part_tbl,
                &mut tx,
                rt.sql.txn_manager().lock_manager(),
            )
            .await
            .unwrap();
        rt.sql
            .txn_manager()
            .commit_ephemeral(tx, Durability::Sync, None)
            .await
            .unwrap();

        // Partitioned table: /v1/prepare returns AST-bound RouteTemplate.
        let resp: PrepareResponse = http
            .post(format!("{base}/v1/prepare"))
            .json(&json!({
                "sql": "/*traceparent='00-abc'*/ SELECT val FROM pt_items WHERE id = ? AND tenant = 'acme'",
                "database": "default",
                "describe_only": true
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(resp.param_count, 1);
        assert_eq!(
            resp.route_template,
            Some(RouteTemplate {
                db: "default".into(),
                table: "pt_items".into(),
                columns: vec!["tenant".into(), "id".into()],
                kind: RouteTemplateKind::Point,
                key_slots: vec![
                    RouteKeySlot::Literal(Datum::String("acme".into())),
                    RouteKeySlot::Param(0),
                ],
            })
        );

        // Non-partitioned table: `route_template` is omitted cleanly for backward compatibility.
        let raw_plain: Value = http
            .post(format!("{base}/v1/prepare"))
            .json(&json!({
                "sql": "SELECT id FROM plain_items WHERE id = ?",
                "database": "default",
                "describe_only": true
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(raw_plain.get("route_template").is_none());

        node.shutdown().await;
    }
}
