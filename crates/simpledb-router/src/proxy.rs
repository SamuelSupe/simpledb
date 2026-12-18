use crate::dist_txn::{DistributedRuntime, GLOBAL_TX_PREFIX};
use crate::pool::{CellPool, NodeTarget, PersistedCellSpec, RouterDirectory, norm_url};
use crate::{busy_err, elapsed_ms, int_err, sem_err, spawn_poller, unsup_err};
use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::header::{CONTENT_LENGTH, HeaderName};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get};
use axum::{Json, Router};
use bytes::Bytes;
use futures::StreamExt;
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
use simpledb_catalog::{EtcdGlobalCatalog, GlobalCatalogCache, GlobalCatalogStore};
use simpledb_common::config::*;
use simpledb_common::{DbError, DbResult, IsolationLevel, Lsn, NodeRole};
use simpledb_common::{ReadPreference, TenantContext};
use simpledb_server::dist_control::{ACCESS_TTL_SECS, Control};
use simpledb_server::openapi::{handle_docs_html, handle_openapi_json};
use simpledb_server::otel::{HDR_TRACE_ID, HDR_TRACEPARENT, OtelTracer, TraceContext};
use simpledb_server::protocol::*;
use simpledb_server::server::const_time_eq;
use simpledb_server::tls::{build_http_client, build_internal_h2_client, build_tls_acceptor, serve_axum_and_grpc_with_optional_tls};
use simpledb_server::ui::{handle_ui_index, handle_ui_wildcard};
use simpledb_sql::{StatementKind, classify_sql, dist_plan::references_partitioned};
use simpledb_tso::{TsoAdvanceRequest, TsoAllocRequest, TsoAllocResponse};
use sqlparser::ast::{Statement, Use};
use std::borrow::Cow;
use std::collections::HashSet;
use std::fmt::Write as _;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tower_http::compression::{CompressionLayer, predicate::SizeAbove};
use tower_http::cors::CorsLayer;
use tower_http::decompression::RequestDecompressionLayer;
structs! {
    #[derive(Deserialize)] struct BatchItemPeek<'a> { #[serde(default, borrow)] sql: Option<Cow<'a, str>> }
    #[derive(Deserialize)] struct RoutingPeek<'a> { #[serde(default, borrow)] sql: Option<Cow<'a, str>>, #[serde(default, borrow)] tx_id: Option<Cow<'a, str>>, #[serde(default)] min_lsn: Option<u64>, #[serde(default)] as_of_lsn: Option<u64>, #[serde(default, borrow)] queries: Option<Vec<BatchItemPeek<'a>>> }
    #[derive(Deserialize)] struct UpsertCellReq { cell_id: String, primary_url: String, #[serde(default)] replica_urls: Vec<String>, #[serde(default)] ha_storage: Option<ObjectStoreConfig>, #[serde(default)] ha_coordinator: Option<CoordinatorConfig> }
    #[derive(Deserialize)] struct SetPrimaryReq { primary_url: String, #[serde(default)] term: Option<u64> }
    #[derive(Deserialize)] struct ReplicaUrlReq { url: String }
    #[derive(Deserialize)] struct BindTenantCellReq { cell_id: String }
    #[derive(Deserialize)] struct BackupReq { tenant: String }
    #[derive(Deserialize)] struct RebalanceReq { tenant: String, dry_run: bool }
    #[derive(Debug, Clone, Default)] pub struct RouterOptions { pub tls: Option<TlsConfig>, pub upstream_tls: Option<ClientTlsConfig>, pub admin_token: Option<String>, pub auth_enabled: bool, pub ha_storage: Option<ObjectStoreConfig>, pub ha_coordinator: Option<CoordinatorConfig>, pub topology_storage: Option<ObjectStoreConfig>, pub default_cell_id: Option<String>, pub otel: Option<OtelConfig>, pub distributed: Option<DistributedConfig>, pub advertise_url: Option<String>, pub managed_cluster: Option<simpledb_common::cluster::ManagedClusterSpec> }
    #[derive(Clone)] pub struct RouterState { pub directory: Arc<RouterDirectory>, pub admin_token: Option<String>, pub auth_enabled: bool, pub otel: OtelTracer, pub primary_routed: Arc<AtomicU64>, pub replica_routed: Arc<AtomicU64>, pub replica_fallbacks: Arc<AtomicU64>, pub dist: Option<Arc<DistributedRuntime>> }
    pub struct RunningRouter { pub addr: SocketAddr, pub tls_enabled: bool, pub state: RouterState, shutdown_tx: watch::Sender<bool>, join_handle: JoinHandle<()>, bg_handles: Vec<JoinHandle<()>> }
    struct ForwardCtx<'a> { method: &'a Method, pq: &'a str, path: &'a str, headers: &'a HeaderMap, body: &'a Bytes, tenant: &'a str, tc: &'a TraceContext, child_tp: &'a str, is_stream: bool, route_to_replica: bool, read_pref: ReadPreference, min_lsn: Option<Lsn>, signed_tenant: Option<&'a str>, client_tx_id: Option<&'a str> }
    struct AccessHold { access: Option<Arc<crate::control::Access>>, dist: Arc<DistributedRuntime>, defer: bool }
}
enum DistHandle { Responded(Response), Forward(Option<Arc<crate::control::Access>>, Option<String>) }
impl Drop for AccessHold {
    fn drop(&mut self) {
        if self.defer && self.dist.has_detached_2pc() && let Some(a) = self.access.take() && let Ok(h) = tokio::runtime::Handle::try_current()
        { let d = self.dist.clone(); h.spawn(async move { d.wait_detached_2pc().await; release_shared(a).await; }); }
    }
}
async fn release_shared(a: Arc<crate::control::Access>) { if let Some(last) = Arc::into_inner(a) { last.release().await; } }
const MAX_RAW_BODY_BYTES: usize = 16 << 20;
const STD_HOP_BY_HOP: [&str; 9] = [
    "connection", "keep-alive", "proxy-authenticate", "proxy-authorization", "te", "trailer", "trailers", "transfer-encoding", "upgrade",
];
afns! {
    async fn join_or_abort(mut h: JoinHandle<()>, timeout: Duration) { when!(tokio::time::timeout(timeout, &mut h).await.is_err() => h.abort()); }
    pub async fn start_router_node(listen: SocketAddr, primary_url: String, replica_urls: Vec<String>) -> DbResult<RunningRouter> {
        start_router_node_with_options(listen, primary_url, replica_urls, Default::default()).await
    }
    pub async fn start_router_node_with_tls(listen: SocketAddr, primary_url: String, replica_urls: Vec<String>, tls: Option<TlsConfig>, upstream_tls: Option<ClientTlsConfig>) -> DbResult<RunningRouter> {
        start_router_node_with_options(listen, primary_url, replica_urls, RouterOptions { tls, upstream_tls, ..Default::default() }).await
    }
    async fn handle_tso_rpc(state: &RouterState, path: &str, hdrs: &HeaderMap, body: Body) -> Response {
        let res: Result<Response, Response> = async {
            let d = state.dist.as_ref().ok_or_else(|| StatusCode::NOT_FOUND.into_response())?;
            let given = header_str(hdrs, simpledb_server::internal_dist::INTERNAL_HDR_TOKEN).or_else(|| extract_bearer_token(hdrs));
            verify_token(d.internal_token.as_deref(), state.auth_enabled, given, "internal TSO disabled: admin_token required when auth is enabled", "invalid internal TSO auth token").map_err(|m| ApiError(DbError::Unauthorized(m.into())).into_response())?;
            let bytes = axum::body::to_bytes(body, 64 * 1024).await.map_err(|_| StatusCode::BAD_REQUEST.into_response())?;
            if path == "/internal/tso/advance" {
                d.tso.try_advance_local(parse_body::<TsoAdvanceRequest>(&bytes)?.min_ts).await.map_err(|e| ApiError(e).into_response())?;
                return Ok(StatusCode::OK.into_response());
            }
            let (ts, count) = d.tso.allocate_batch_local(parse_body::<TsoAllocRequest>(&bytes)?.count).await.map_err(|e| ApiError(e).into_response())?;
            Ok(mk_tso_resp(ts.as_u64(), count))
        }.await; res.unwrap_or_else(|r| r)
    }
}
impl RunningRouter {
    fns! { pub fn url(&self) -> String { format!("{}://{}", if self.tls_enabled { "https" } else { "http" }, self.addr) } }
    afns! {
        pub async fn shutdown(self) {
            let _ = self.shutdown_tx.send(true);
            let ms = std::env::var("SIMPLEDB_SHUTDOWN_DRAIN_MS").ok().and_then(|v| v.parse().ok()).unwrap_or(300);
            join_or_abort(self.join_handle, Duration::from_millis(ms)).await;
            if let Some(ref d) = self.state.dist { let _ = tokio::time::timeout(Duration::from_secs(5), d.wait_detached_2pc()).await; d.shutdown(); }
            for bh in self.bg_handles { join_or_abort(bh, Duration::from_secs(2)).await; }
        }
    }
}
afns! {
    pub async fn start_router_node_with_options(listen: SocketAddr, primary_url: String, replica_urls: Vec<String>, opts: RouterOptions) -> DbResult<RunningRouter> {
        let listener = TcpListener::bind(listen).await.map_err(|e| int_err(format!("bind {listen}: {e}")))?;
        start_router_on(listener, primary_url, replica_urls, opts, None).await
    }
    pub async fn start_router_on(listener: TcpListener, primary_url: String, replica_urls: Vec<String>, opts: RouterOptions, local: Option<Arc<crate::fused::LocalAccess>>) -> DbResult<RunningRouter> {
        let tls_acc = opts.tls.as_ref().map(build_tls_acceptor).transpose()?;
        let (tls_enabled, (tx, rx), mut bg) = (tls_acc.is_some(), watch::channel(false), Vec::new());
        let default_cid = opts.managed_cluster.as_ref().map(|s| s.default_cell.clone()).or(opts.default_cell_id).unwrap_or_else(|| "default".into());
        let (init_primary, init_replicas) = if opts.managed_cluster.is_some() { (String::new(), Vec::new()) } else { (primary_url, replica_urls) };
        let cell = CellPool::new(default_cid, init_primary, init_replicas);
        let dir = RouterDirectory::new_with_tls_and_shutdown(cell, opts.upstream_tls.as_ref(), rx.clone())?; let otel = match opts.otel {
            Some(c) => { let (t, h) = OtelTracer::spawn_with_handle(c, build_http_client(None, 4, 5)?, rx.clone()); bg.extend(h); t }
            None => OtelTracer::disabled("simpledb-router"),
        };
        if let Some(local) = local { let _ = dir.fused.set(local); }
        let addr = listener.local_addr().map_err(|e| int_err(format!("local_addr: {e}")))?;
        let bound_url = resolve_bound_url(opts.advertise_url.as_deref(), &opts.ha_coordinator, opts.distributed.as_ref(), addr, tls_enabled)?;
        let reporting_ready = Arc::new(std::sync::atomic::AtomicBool::new(false));
        if let Some(ref spec) = opts.managed_cluster {
            let Some(CoordinatorConfig::Etcd(ref base_ec)) = opts.ha_coordinator else {
                return Err(sem_err("managed_cluster router requires an etcd ha_coordinator"));
            };
            dir.dispatch.configure(spec);
            bg.extend(dir.attach_managed_cluster(spec, base_ec).await);
            bg.push(crate::ha_controller::spawn_managed_ha_controller(
                spec.clone(), base_ec.clone(), dir.clone(), opts.admin_token.clone(), reporting_ready.clone(), rx.clone(),
            ));
        } else {
            if let Some(ref cfg) = opts.topology_storage {
                // R6-D6: Fail fast if explicitly configured topology_storage cannot initialize
                // instead of silently degrading into volatile single-node split-brain routing.
                let store = simpledb_storage::ObjectStoreClient::new(cfg)?; dir.set_topology_store(store);
                let _ = dir.sync_topology_from_store().await; let d = dir.clone();
                bg.push(spawn_poller(rx.clone(), Duration::from_secs(2), true, move || {
                    let d = d.clone(); async move { let _ = d.sync_topology_from_store().await; }
                }));
            }
            if opts.ha_coordinator.is_some() || opts.ha_storage.is_some() {
                let cid = dir.default_cell.cell_id.clone();
                dir.sync_cell_ha_primary_once(&cid, opts.ha_storage.as_ref(), opts.ha_coordinator.as_ref()).await;
                bg.extend(dir.ensure_cell_ha_watcher(cid, opts.ha_storage.clone(), opts.ha_coordinator.clone()).await);
            }
        }
        let dist = if let Some(dcfg) = opts.distributed.clone().filter(|d| d.enabled) {
            if opts.managed_cluster.is_some() && !dir.default_cell.has_leader() {
                let wait_until = Instant::now() + Duration::from_secs(5);
                while !dir.default_cell.has_leader() && Instant::now() < wait_until {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
            // Internal Router<->Cell RPCs multiplex over HTTP/2 (h2c / TLS ALPN h2),
            // avoiding HTTP/1.1 connection churn during group-commit bursts.
            let rpc = build_internal_h2_client(opts.upstream_tls.as_ref(), 16, 3, None)?;
            let tok = dcfg.internal_auth_token.clone().or_else(|| opts.admin_token.clone()); let (ec, etcd) = match &opts.ha_coordinator {
                Some(CoordinatorConfig::Etcd(e)) => (Some(e.clone()), Some(EtcdGlobalCatalog::connect(e).await?)), _ => (None, None),
            };
            if let (Some(st), Some(spec)) = (etcd.as_ref(), opts.managed_cluster.as_ref())
                && spec.dr.mode != simpledb_common::dr::DrMode::Off
                && let Some(id) = st.read_managed_binding_identity().await?
            {
                let dr_cfg = simpledb_common::dr::resolve_dr_root(spec)?;
                let dr_store = simpledb_storage::ObjectStoreClient::new(&dr_cfg)?;
                st.configure_dr(simpledb_catalog::dr_meta::DrMetaStore::new(dr_store, spec.dr.mode), id.generation);
            }
            let tso_cli = crate::control::build_tso_client(opts.upstream_tls.as_ref())?;
            let boot = mk_bootstrap(etcd.clone(), dir.clone(), rpc.clone(), tso_cli, tok.clone());
            let on = (!opts.auth_enabled || tok.is_some()) && tok.as_deref() != Some("");
            let cat_store: Arc<dyn GlobalCatalogStore> = match etcd.clone() {
                Some(st) => {
                    if on {
                        if dir.fused.get().is_some() && !dir.default_cell.has_leader()
                            && !st.has_managed_replay_binding().await? {
                            return Err(DbError::WriterFenced);
                        }
                        let dom = st.bootstrap_identity(&uuid::Uuid::new_v4().to_string()).await?;
                        boot.bind(&dom, &dcfg.tso_mode).await?;
                    }
                    st
                }
                None => { if on { boot.bind("cell", &dcfg.tso_mode).await?; } boot.clone() }
            }; let cat = GlobalCatalogCache::new(cat_store); if on { cat.refresh().await?; }
            // An idle follower otherwise never allocates a timestamp after the
            // TSO leader exits. GC and SafeTs broadcasts wait for local election.
            let elects_tso = ec.is_some() && matches!(dcfg.tso_mode, TsoMode::Embedded);
            let tso = crate::control::RouterClock::start_with_tls(boot, dcfg.clone(), ec, bound_url, opts.upstream_tls.clone()).await?;
            let dist = DistributedRuntime::new_with_tls(dcfg, dir.clone(), cat.clone(), tso, rpc, opts.upstream_tls.clone(), tok);
            if on && let Some(st) = etcd {
                // Phase F2: Do not call `record_sync` before node lease registration & Watch catch-up.
                bg.push(st.subscribe_with_tracker(&cat, dist.schema_lease.clone(), rx.clone()));
                bg.push(st.spawn_node_lease_heartbeat(&cat, dist.schema_lease.clone(), rx.clone()));
                bg.push(dir.attach_etcd_topology(st, rx.clone()));
            }
            if opts.managed_cluster.is_some() || (on && elects_tso) {
                *dir.tso_valid_until.write() = Some(Instant::now());
                let weak = Arc::downgrade(&dist);
                bg.push(spawn_poller(rx.clone(), Duration::from_millis(300), false, move || {
                    let weak = weak.clone();
                    async move {
                        let Some(rt) = weak.upgrade() else { return; };
                        let started = Instant::now();
                        let ready = rt.tso.probe().await;
                        *rt.directory.tso_valid_until.write() = Some(if ready { started + Duration::from_secs(1) } else { started });
                    }
                }));
            }
            Some(dist)
        } else { None }; let state = mk_router_state(dir, opts.admin_token, opts.auth_enabled, otel, dist);
        let app = build_router_app(Arc::new(state.clone())); let grpc_app = crate::grpc_client::build_router_grpc_router(Arc::new(state.clone()));
        let join_handle = tokio::spawn(serve_axum_and_grpc_with_optional_tls(listener, app, Some(grpc_app), tls_acc, rx));
        reporting_ready.store(true, Ordering::Release);
        Ok(mk_running_router(addr, tls_enabled, state, tx, join_handle, bg))
    }
}
fns! {
    fn resolve_bound_url(adv: Option<&str>, ha: &Option<CoordinatorConfig>, dist: Option<&DistributedConfig>, addr: SocketAddr, tls: bool) -> DbResult<String> {
        if let Some(u) = adv.map(str::trim).filter(|u| !u.is_empty()) { return Ok(norm_url(u)); }
        let etcd_dist = matches!(ha, Some(CoordinatorConfig::Etcd(_))) && dist.is_some_and(|d| d.enabled);
        let msg = format!("router on unspecified address '{addr}' with etcd distributed mode requires --advertise-url");
        bail_if!(etcd_dist && addr.ip().is_unspecified(), sem_err(msg)); Ok(format!("{}://{addr}", if tls { "https" } else { "http" }))
    }
    fn mk_bootstrap(etcd: Option<Arc<EtcdGlobalCatalog>>, directory: Arc<RouterDirectory>, client: reqwest::Client, tso_client: reqwest::Client, token: Option<String>) -> Arc<crate::control::Bootstrap> {
        Arc::new(crate::control::Bootstrap { sharded_replay: Default::default(), observed_ts: Default::default(), etcd, directory, client, tso_client, token })
    }
    fn mk_router_state(directory: Arc<RouterDirectory>, admin_token: Option<String>, auth_enabled: bool, otel: OtelTracer, dist: Option<Arc<DistributedRuntime>>) -> RouterState {
        RouterState { directory, admin_token, auth_enabled, otel, primary_routed: Default::default(), replica_routed: Default::default(), replica_fallbacks: Default::default(), dist }
    }
    fn mk_running_router(addr: SocketAddr, tls_enabled: bool, state: RouterState, shutdown_tx: watch::Sender<bool>, join_handle: JoinHandle<()>, bg_handles: Vec<JoinHandle<()>>) -> RunningRouter {
        RunningRouter { addr, tls_enabled, state, shutdown_tx, join_handle, bg_handles }
    }
    fn raw_body_limit(path: &str) -> usize {
        if path == "/v1/router/distributed/restore" {
            // Authenticated restores spool the request to disk before validation.
            usize::MAX
        } else if path.starts_with("/v1/admin/import") || path.starts_with("/v1/dump") || path.starts_with("/internal/tenant/import") {
            64 << 20
        } else { MAX_RAW_BODY_BYTES }
    }
    fn stream_upstream_body(up: reqwest::Response, evict: Option<Arc<NodeTarget>>) -> Body {
        let st = Box::pin(up.bytes_stream()); Body::from_stream(futures::stream::try_unfold((st, evict), |(mut st, evict)| async move {
            match tokio::time::timeout(Duration::from_secs(60), st.next()).await {
                Ok(Some(Ok(chunk))) => Ok(Some((chunk, (st, evict)))),
                Ok(Some(Err(e))) => { if let Some(ref t) = evict { t.healthy.store(false, Ordering::Release); } Err(std::io::Error::other(e)) }
                Ok(None) => Ok(None), Err(_) => {
                    if let Some(ref t) = evict { t.healthy.store(false, Ordering::Release); }
                    Err(std::io::Error::new(std::io::ErrorKind::TimedOut, "upstream response body chunk timed out"))
                }
            }
        }))
    }
    fn build_router_app(state: Arc<RouterState>) -> Router {
        let ui = Router::new().route("/ui", get(handle_ui_index)).route("/ui/", get(handle_ui_index)).route("/ui/{*path}", get(handle_ui_wildcard))
            .layer(CompressionLayer::new().compress_when(SizeAbove::new(1024)));
        Router::new().merge(ui).fallback(any(handle_proxy)).layer(RequestDecompressionLayer::new()).layer(middleware::from_fn(limit_raw_body)).layer(middleware::from_fn(catch_panic_router_mw)).layer(CorsLayer::permissive()).with_state(state)
    }
    fn json_err(sc: StatusCode, code: u16, sql_state: &str, msg: &str, retryable: bool) -> Response {
        (sc, Json(json!({ "error": { "code": code, "sql_state": sql_state, "message": msg, "retryable": retryable } }))).into_response()
    }
    fn busy_json(msg: &str) -> Response { json_err(StatusCode::SERVICE_UNAVAILABLE, 1205, "HY000", msg, true) }
    /// BUG-45a: reject relative/protocol-relative/dot-segment/encoded-slash/control-char URIs
    /// so reqwest WHATWG URL normalization cannot bypass Router firewall or distributed routing.
    pub fn is_safe_proxy_path(pq: &str) -> bool {
        if !pq.starts_with('/') || pq.starts_with("//") || pq.bytes().any(|b| b < 0x20 || b == 0x7f) { return false; }
        // D5: Zero-alloc fast path for plain clean API routes (e.g. `/v1/query`, `/v1/tx/batch`).
        if !pq.contains("//") && pq.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'/' | b'-' | b'_'))
        { return true; }
        let raw_path = pq.split_once('?').map_or(pq, |(p, _)| p);
        if raw_path.contains('\\') || raw_path.contains('#') || raw_path.contains("//") { return false; }
        let bytes = raw_path.as_bytes(); let mut decoded = String::with_capacity(raw_path.len()); let mut i = 0; while i < bytes.len() {
            if bytes[i] == b'%' {
                let Some(hex) = raw_path.get(i + 1..i + 3) else { return false }; let Ok(val) = u8::from_str_radix(hex, 16) else { return false };
                if matches!(val, b'/' | b'\\' | b'#' | b'?' | 0x00..=0x1f | 0x7f) { return false; }
                decoded.push(val as char); i += 3;
            } else { decoded.push(bytes[i] as char); i += 1; }
        }
        if decoded.split('/').any(|seg| seg == "." || seg == "..") { return false; }
        reqwest::Url::parse(&format!("http://simpledb.invalid{pq}")).is_ok_and(|u| u.host_str() == Some("simpledb.invalid") && u.path() == raw_path)
    }
    fn verify_token(expected: Option<&str>, auth_enabled: bool, given: Option<&str>, missing: &'static str, bad: &'static str) -> Result<(), &'static str> {
        match expected { Some("") => Err(bad), Some(exp) if !given.is_some_and(|g| const_time_eq(g.as_bytes(), exp.as_bytes())) => Err(bad), None if auth_enabled => Err(missing), _ => Ok(()) }
    }
    fn api_json(res: DbResult<Value>) -> Response { match res { Ok(v) => Json(v).into_response(), Err(e) => ApiError(e).into_response() } }
    fn parse_read_pref(headers: &HeaderMap, default: ReadPreference) -> ReadPreference {
        match header_str(headers, HDR_READ_PREFERENCE) {
            Some(s) if s.eq_ignore_ascii_case("primary") => ReadPreference::Primary,
            Some(s) if s.eq_ignore_ascii_case("replica") => ReadPreference::Replica,
            Some(s) if s.eq_ignore_ascii_case("replica_prefer") => ReadPreference::ReplicaPrefer, _ => default,
        }
    }
    pub fn is_hop_by_hop_header(name: &str, nominated: &HashSet<String>) -> bool { STD_HOP_BY_HOP.contains(&name) || nominated.contains(name) }
    fn strip_hop_by_hop_headers(headers: &mut HeaderMap) {
        for name in connection_nominated_headers(headers.iter().map(|(k, v)| (k.as_str(), v.as_bytes()))) {
            if let Ok(hn) = HeaderName::from_bytes(name.as_bytes()) { headers.remove(hn); }
        }
        for name in STD_HOP_BY_HOP { headers.remove(name); }
    }
    fn extract_global_tx_id(headers: &HeaderMap, body: &Bytes) -> Option<String> {
        let val = serde_json::from_slice::<Value>(body).ok();
        req_tx_id(headers, val.as_ref()).filter(|id| id.starts_with(GLOBAL_TX_PREFIX)).map(str::to_owned)
    }
    fn finish_dist_resp(mut resp: Response, lsn: Lsn, ms: f64, key: Option<&crate::replay::ReplayKey>, routed_via: bool) -> DbResult<Option<Response>> {
        attach_db_headers(&mut resp, lsn, NodeRole::Router, ms);
        if key.is_some_and(|k| k.replayed()) { resp.headers_mut().insert("x-idempotency-replayed", HeaderValue::from_static("true")); }
        if routed_via { resp.headers_mut().insert("x-db-routed-via", HeaderValue::from_static("simpledb-router-dist")); }
        Ok(Some(resp))
    }
    fn build_health_resp(state: &RouterState, path: &str) -> Response {
        let topo = state.directory.default_cell.snapshot(); let ph = state.directory.default_cell.has_leader() && topo.primary.healthy.load(Ordering::Acquire);
        let hr = topo.replicas.iter().filter(|r| r.healthy.load(Ordering::Acquire) && !r.draining.load(Ordering::Acquire)).count();
        let ready = if state.directory.managed_cluster().is_some() {
            ph && state.directory.tso_ready() && state.directory.cells.iter().all(|cell| cell.has_leader())
        } else { ph || hr > 0 };
        let ready = ready && state.directory.fused.get().is_none_or(|f| !f.draining() && (path != "/v1/server/ready" || f.node_ready()));
        let sc = if path != "/v1/health" && !ready { StatusCode::SERVICE_UNAVAILABLE } else { StatusCode::OK };
        let mut body = json!({
            "status": if ready { "ok" } else { "degraded" }, "role": NodeRole::Router, "primary_url": topo.primary.url,
            "tso_ready": state.directory.tso_ready(), "primary_healthy": ph, "primary_lsn": topo.primary.visible_lsn.load(Ordering::Acquire),
            "healthy_replicas": hr, "total_replicas": topo.replicas.len(), "primary_routed": state.primary_routed.load(Ordering::Relaxed),
            "replica_routed": state.replica_routed.load(Ordering::Relaxed), "replica_fallbacks": state.replica_fallbacks.load(Ordering::Relaxed),
        });
        if state.directory.fused.get().is_some() { body["router_id"] = json!(&state.directory.router_id); }
        (sc, Json(body)).into_response()
    }
    fn build_metrics_resp(state: &RouterState) -> Response {
        let mut text = String::new();
        state.directory.dispatch.render(&mut text);
        let (waited, recovered) = state.directory.cells.iter().map(|c| c.refresh_counts())
            .fold((0, 0), |(w, r), (dw, dr)| (w + dw, r + dr));
        let _ = writeln!(text, "simpledb_route_expired_waits_total {waited}");
        let _ = writeln!(text, "simpledb_route_expired_recovered_total {recovered}");
        if let Some(local) = state.directory.fused.get() { local.render(&mut text); }
        for (n, c) in [("router_primary_requests_total", &state.primary_routed), ("router_replica_requests_total", &state.replica_routed), ("router_replica_fallbacks_total", &state.replica_fallbacks)] {
            let _ = writeln!(text, "simpledb_{n} {}", c.load(Ordering::Relaxed));
        }
        if let Some(ref d) = state.dist {
            let (local, remote) = d.tso.client_metrics();
            let _ = writeln!(text, "simpledb_dist_tso_local {}", u8::from(local));
            if let Some(m) = remote {
                for (name, value) in [
                    ("alloc_calls", &m.alloc_calls), ("alloc_requests", &m.alloc_requests),
                    ("alloc_collect_us", &m.alloc_collect_us), ("alloc_rpc_us", &m.alloc_rpc_us),
                    ("advance_calls", &m.advance_calls), ("advance_requests", &m.advance_requests),
                    ("advance_collect_us", &m.advance_collect_us), ("advance_rpc_us", &m.advance_rpc_us),
                ] {
                    let _ = writeln!(text, "simpledb_dist_tso_{name}_total {}", value.load(Ordering::Relaxed));
                }
            }
            let _ = writeln!(text, "simpledb_dist_schema_lease_valid {}", u8::from(d.schema_lease.is_lease_valid()));
            let _ = writeln!(text, "simpledb_dist_schema_lease_version {}", d.schema_lease.loaded_version());
            let _ = writeln!(text, "simpledb_dist_schema_lease_fast_path_total {}", d.schema_lease.fast_path_hits());
            let _ = writeln!(text, "simpledb_dist_schema_watch_events_total {}", d.schema_lease.watch_events_applied());
            let _ = writeln!(text, "simpledb_dist_schema_watch_lag {}", d.schema_lease.watch_lag());
            let lease = &d.schema_lease.metrics;
            for (phase, reason, value) in lease.misses() {
                let _ = writeln!(text, "simpledb_dist_schema_lease_misses_total{{phase=\"{phase}\",reason=\"{reason}\"}} {value}");
            }
            for (name, count) in [("heartbeat_ticks", &lease.heartbeat_ticks), ("heartbeat_notifications", &lease.heartbeat_notifications),
                ("heartbeat_errors", &lease.heartbeat_errors), ("node_puts", &lease.node_puts), ("drain_wakes", &lease.drain_wakes)] {
                let _ = writeln!(text, "simpledb_dist_schema_{name}_total {}", count.load(Ordering::Relaxed));
            }
            d.request_profiles.render(&mut text);
            for (n, c) in [("one_pc_rpc_us_total", &d.one_pc_rpc_us), ("one_pc_advance_us_total", &d.one_pc_advance_us), ("direct_inserts_total", &d.direct_inserts), ("tx_1pc_total", &d.tx_1pc_total), ("tx_2pc_async_total", &d.tx_2pc_async_total), ("tx_2pc_classic_total", &d.tx_2pc_classic_total), ("tx_retries_total", &d.tx_retries_total), ("locks_resolved_total", &d.locks_resolved_total), ("partial_agg_total", &d.partial_agg_total), ("splits_total", &d.splits_total),
                ("auth_cache_hits_total", &d.auth_cache.hits), ("auth_cache_misses_total", &d.auth_cache.misses),
                ("auth_cache_invalidations_total", &d.auth_cache.invalidations), ("grpc_unary_total", &d.grpc.unary_total),
                ("grpc_scan_stream_total", &d.grpc.scan_stream_total), ("grpc_load_stream_total", &d.grpc.load_stream_total),
                ("grpc_http_fallback_total", &d.grpc.http_fallback_total),
            ] { let _ = writeln!(text, "simpledb_dist_{n} {}", c.load(Ordering::Relaxed)); }
        }
        Response::builder().status(StatusCode::OK).header("content-type", "text/plain; version=0.0.4; charset=utf-8").body(Body::from(text)).unwrap()
    }
    fn apply_upsert_cell(draft: &mut crate::pool::PersistedRouterTopology, cid: &str, purl: &str, rurls: &[String], ha_s: &Option<ObjectStoreConfig>, ha_c: &Option<CoordinatorConfig>) {
        let reps: Vec<_> = rurls.iter().filter(|u| u.as_str() != purl).cloned().collect();
        if let Some(ex) = draft.cells.iter_mut().find(|c| c.cell_id == cid) {
            (ex.primary_url, ex.replica_urls) = (purl.into(), reps);
            if ha_s.is_some() || ha_c.is_some() { (ex.ha_storage, ex.ha_coordinator) = (ha_s.clone(), ha_c.clone()); }
        } else {
            draft.cells.push(PersistedCellSpec { cell_id: cid.into(), primary_url: purl.into(), primary_term: 0, replica_urls: reps, ha_storage: ha_s.clone(), ha_coordinator: ha_c.clone() });
            draft.cells.sort_by(|a, b| a.cell_id.cmp(&b.cell_id));
        }
    }
    fn apply_set_primary(sp: &mut PersistedCellSpec, purl: &str, term: Option<u64>) -> (bool, bool) {
        if let Some(t) = term {
            ret_if!(t < sp.primary_term || (t == sp.primary_term && sp.primary_term > 0 && sp.primary_url != purl), (false, false));
            ret_if!(sp.primary_url == purl && sp.primary_term == t, (false, true)); sp.primary_term = t;
        } else if sp.primary_url == purl { return (false, true); }
        let was_rep = sp.replica_urls.iter().any(|u| u == purl); let old_p = std::mem::replace(&mut sp.primary_url, purl.into());
        sp.replica_urls.retain(|u| u != purl);
        when!(was_rep && !old_p.is_empty() && !sp.replica_urls.iter().any(|u| u == &old_p) => sp.replica_urls.push(old_p)); (true, true)
    }
    fn apply_replica_mut(sp: &mut PersistedCellSpec, rurl: &str, is_add: bool) -> (bool, bool) {
        let ex = sp.replica_urls.iter().any(|u| u == rurl);
        let ch = if is_add && sp.primary_url != rurl && !ex { sp.replica_urls.push(rurl.into()); true }
        else if !is_add && ex { sp.replica_urls.retain(|u| u != rurl); true } else { false }; (ch, ex)
    }
    pub fn decide_routing(path: &str, query: Option<&str>, headers: &HeaderMap, body: &Bytes) -> (bool, ReadPreference, Option<Lsn>) {
        let ineligible = !matches!(path, "/v1/query" | "/v1/query/stream" | "/v1/query/batch" | "/v1/schema")
            || headers.contains_key("x-db-session-id") || header_str(headers, HDR_TX_ID).is_some_and(|s| !s.is_empty());
        ret_if!(ineligible, (false, ReadPreference::Primary, None));
        let (read_pref, min_hdr, as_of_hdr) = (parse_read_pref(headers, ReadPreference::Auto), extract_u64_header(headers, HDR_MIN_LSN), extract_u64_header(headers, HDR_AS_OF_LSN));
        ret_if!(read_pref == ReadPreference::Primary, (false, read_pref, min_hdr)); if path == "/v1/schema" {
            let qp = |k| query?.split('&').find_map(|p| p.split_once('=').filter(|&(a, b)| a == k && !b.is_empty()).map(|(_, b)| b));
            ret_if!(qp("tx_id").is_some(), (false, ReadPreference::Primary, None));
            let lsn = [min_hdr, qp("min_lsn").and_then(|v| v.parse().ok()), as_of_hdr, qp("as_of_lsn").and_then(|v| v.parse().ok())].into_iter().flatten().max();
            return (true, read_pref, lsn);
        }
        let ro_hdr = matches!(path, "/v1/query" | "/v1/query/stream") && header_str(headers, HDR_READONLY).is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
        if let Ok(peek) = serde_json::from_slice::<RoutingPeek<'_>>(body) {
            ret_if!(peek.tx_id.as_deref().is_some_and(|s| !s.is_empty()), (false, ReadPreference::Primary, None));
            let min_lsn = [min_hdr, peek.min_lsn, as_of_hdr, peek.as_of_lsn].into_iter().flatten().max(); if path == "/v1/query/batch" {
                let ro = peek.queries.as_ref().is_some_and(|qs| !qs.is_empty() && qs.iter().all(|q| q.sql.as_deref().is_some_and(|s| classify_sql(s) == StatementKind::ReadOnly)));
                return (ro, read_pref, min_lsn);
            }
            if let Some(sql) = peek.sql.as_deref() { return (classify_sql(sql) == StatementKind::ReadOnly, read_pref, min_lsn); }
            ret_if!(ro_hdr, (true, read_pref, min_lsn));
        }
        (false, ReadPreference::Primary, min_hdr)
    }
    fn mk_begin_req(isolation: IsolationLevel, read_only: bool) -> BeginTxRequest {
        BeginTxRequest { isolation: Some(isolation), read_only: Some(read_only) }
    }
    fn mk_tso_resp(first_ts: u64, count: u32) -> Response { Json(TsoAllocResponse { first_ts, count }).into_response() }
    fn mk_rb_resp() -> Response { Json(RollbackTxResponse { rolled_back: true }).into_response() }
}
async fn limit_raw_body(req: Request, next: Next) -> Response {
    let limit = raw_body_limit(req.uri().path()); if let Some(cl) = req.headers().get(CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok()).and_then(|s| s.trim().parse::<usize>().ok()) && cl > limit
    { return (StatusCode::PAYLOAD_TOO_LARGE, format!("request body exceeds {limit} bytes")).into_response(); }
    let req = req.map(|b| {
        Body::from_stream(futures::stream::try_unfold(
            (b.into_data_stream(), 0usize), move |(mut st, mut seen)| async move {
                match st.next().await {
                    Some(Ok(chunk)) => {
                        seen = seen.saturating_add(chunk.len()); if seen > limit {
                            return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, format!("raw request body exceeds {limit} bytes")));
                        }
                        Ok(Some((chunk, (st, seen))))
                    }
                    Some(Err(e)) => Err(std::io::Error::other(e)), None => Ok(None),
                }
            },
        ))
    }); next.run(req).await
}
async fn drain_body(resp: Response) {
    let mut st = resp.into_body().into_data_stream(); let mut n = 0usize; let _ = tokio::time::timeout(Duration::from_millis(50), async {
        while n <= 4096 { match st.next().await { Some(Ok(c)) => n = n.saturating_add(c.len()), _ => break } }
    }).await;
}
fn parse_body<T: DeserializeOwned>(body: &Bytes) -> Result<T, Response> {
    serde_json::from_slice(body).map_err(|e| (StatusCode::BAD_REQUEST, format!("invalid body: {e}")).into_response())
}
fn req_tx_id<'a>(headers: &'a HeaderMap, body: Option<&'a Value>) -> Option<&'a str> {
    body.and_then(|v| v.get("tx_id")?.as_str()).or_else(|| header_str(headers, HDR_TX_ID))
}
pub fn connection_nominated_headers<'a>(headers: impl Iterator<Item = (&'a str, &'a [u8])>) -> HashSet<String> {
    let mut set = HashSet::new(); for (k, v) in headers {
        if k.eq_ignore_ascii_case("connection") && let Ok(s) = std::str::from_utf8(v)
        { set.extend(s.split(',').map(str::trim).filter(|t| !t.is_empty()).map(str::to_ascii_lowercase)); }
    }
    set
}
async fn mutate_cell_draft<R>(
    dir: &Arc<RouterDirectory>, cid: &str, mut f: impl FnMut(&mut PersistedCellSpec) -> (bool, R),
) -> Result<(R, Arc<CellPool>), Response> {
    let out = dir.cas_mutate_draft_if_changed(|draft| {
            let Some(sp) = draft.cells.iter_mut().find(|c| c.cell_id == cid) else { return (false, None); }; let (ch, r) = f(sp); (ch, Some(r))
        }).await.map_err(|e| busy_json(&e.to_string()))?;
    match (out, dir.get_cell(cid)) {
        (Some(r), Some(p)) => Ok((r, p)), _ => Err((StatusCode::NOT_FOUND, format!("cell '{cid}' not found")).into_response()),
    }
}
async fn catch_panic_router_mw(req: Request, next: middleware::Next) -> Response {
    simpledb_server::server::catch_panic_with("Router HTTP handler", req, next, || json_err(StatusCode::INTERNAL_SERVER_ERROR, 1105, "HY000", "internal router error", false)).await
}
afns! {
    async fn handle_router_control(state: &RouterState, method: &Method, path: &str, body: &Bytes) -> Result<Response, Response> {
        let (dir, cas_err) = (&state.directory, |e: DbError| busy_json(&e.to_string()));
        if *method == Method::POST && let Some(sub) = path.strip_prefix("/v1/router/distributed/") {
            let dist = state.dist.as_ref().ok_or_else(|| StatusCode::NOT_FOUND.into_response())?; return Ok(match sub {
                "backup" => match dist.backup(&parse_body::<BackupReq>(body)?.tenant).await {
                    Ok((b, f, l)) => Response::builder().header("content-type", "application/octet-stream").header("x-db-pitr-from", f).header("x-db-pitr-through", l).body(b).unwrap(),
                    Err(e) => ApiError(e).into_response(),
                }, "rebalance" => { let r: RebalanceReq = parse_body(body)?; api_json(dist.rebalance(Some(&r.tenant), r.dry_run).await) }
                _ => (StatusCode::NOT_FOUND, "unknown router control route").into_response(),
            });
        }
        if path == "/v1/router/topology" && *method == Method::GET {
            if dir.has_topology_store() { dir.sync_topology_from_store().await.map_err(|e| busy_json(&format!("failed to sync topology from store: {e}")))?; }
            return Ok(Json(dir.topology_view()).into_response());
        }
        if path == "/v1/router/cells" && *method == Method::POST {
            if let Some(cl) = dir.managed_cluster() {
                return Ok(json_err(StatusCode::CONFLICT, 1205, "HY000", &format!("managed cluster '{cl}' router forbids direct cell mutations"), false));
            }
            let req: UpsertCellReq = parse_body(body)?;
            let (cid, purl, ha_s, ha_c) = (req.cell_id, norm_url(&req.primary_url), req.ha_storage, req.ha_coordinator);
            let rurls: Vec<String> = req.replica_urls.into_iter().map(|u| norm_url(&u)).collect();
            dir.cas_mutate_draft(|d| apply_upsert_cell(d, &cid, &purl, &rurls, &ha_s, &ha_c)).await.map_err(cas_err)?;
            let pool = dir.get_cell(&cid).ok_or_else(|| json_err(StatusCode::INTERNAL_SERVER_ERROR, 1105, "HY000", "cell missing after commit", true))?;
            if ha_s.is_some() || ha_c.is_some() { let _ = dir.ensure_cell_ha_watcher(cid, ha_s, ha_c).await; }
            dir.probe_cell(&pool).await; return Ok((StatusCode::CREATED, Json(pool.view())).into_response());
        }
        if let Some(rest) = path.strip_prefix("/v1/router/cells/") {
            if let Some(cl) = dir.managed_cluster() {
                return Ok(json_err(StatusCode::CONFLICT, 1205, "HY000", &format!("managed cluster '{cl}' router forbids direct primary/replica mutations"), false));
            }
            if let Some(cid) = rest.strip_suffix("/primary") && *method == Method::PUT {
                let req: SetPrimaryReq = parse_body(body)?; let purl = norm_url(&req.primary_url);
                let (upd, pool) = mutate_cell_draft(dir, cid, |sp| apply_set_primary(sp, &purl, req.term)).await?;
                if upd { dir.probe_cell(&pool).await; }
                return Ok(Json(pool.view()).into_response());
            }
            if let Some(cid) = rest.strip_suffix("/replicas") && matches!(*method, Method::POST | Method::DELETE) {
                let (rurl, is_add) = (norm_url(&parse_body::<ReplicaUrlReq>(body)?.url), *method == Method::POST);
                let (ex, pool) = mutate_cell_draft(dir, cid, |sp| apply_replica_mut(sp, &rurl, is_add)).await?;
                if is_add { dir.probe_cell(&pool).await; }
                let (k, v) = if is_add { ("added", !ex) } else { ("removed", ex) };
                return Ok(Json(json!({ k: v, "cell": pool.view() })).into_response());
            }
        }
        if let Some(slug) = path.strip_prefix("/v1/router/tenants/").and_then(|r| r.strip_suffix("/cell")) && *method == Method::PUT {
            let cid = parse_body::<BindTenantCellReq>(body)?.cell_id; let ok = dir.cas_mutate_draft_if_changed(|draft| {
                ret_if!(!draft.cells.iter().any(|c| c.cell_id == cid), (false, false));
                let ch = draft.tenant_bindings.get(slug).map(String::as_str) != Some(cid.as_str());
                when!(ch => { draft.tenant_bindings.insert(slug.into(), cid.clone()); }); (ch, true)
            }).await.map_err(cas_err)?; ret_if!(!ok, Err((StatusCode::NOT_FOUND, format!("cell '{cid}' not found")).into_response()));
            return Ok(Json(json!({ "tenant": slug, "cell_id": cid })).into_response());
        }
        Ok((StatusCode::NOT_FOUND, "unknown router control route").into_response())
    }
    async fn handle_proxy(State(state): State<Arc<RouterState>>, req: Request) -> Response {
        let (mut parts, body) = req.into_parts(); let (pq, path) = (parts.uri.path_and_query().map_or("/", |pq| pq.as_str()), parts.uri.path());
        ret_if!(!is_safe_proxy_path(pq), (StatusCode::BAD_REQUEST, "invalid proxy request path").into_response()); match path {
            "/v1/server/ready" if state.directory.fused.get().is_some() => return build_health_resp(&state, path),
            "/v1/health" | "/v1/ready" => return build_health_resp(&state, path), "/v1/metrics" => return build_metrics_resp(&state),
            "/v1/openapi.json" => return handle_openapi_json().await, "/v1/docs" => return handle_docs_html().await,
            "/internal/tso/alloc" | "/internal/tso/advance" if parts.method == Method::POST => return handle_tso_rpc(&state, path, &parts.headers, body).await,
            p if p.starts_with("/internal/dist") => return ApiError(DbError::Forbidden("internal distributed RPC endpoint is not exposed via router proxy".into())).into_response(),
            // BUG-83: authenticate router control endpoints and enforce cap BEFORE buffering.
            p if p.starts_with("/v1/router/") => {
                if let Err(msg) = verify_token(state.admin_token.as_deref(), state.auth_enabled, extract_bearer_token(&parts.headers), "router control endpoints disabled: admin_token required when auth is enabled", "invalid or missing router admin token") {
                    return json_err(StatusCode::UNAUTHORIZED, 1045, "28000", msg, false);
                }
                if p == "/v1/router/distributed/restore" && parts.method == Method::POST {
                    let Some(dist) = &state.dist else { return StatusCode::NOT_FOUND.into_response() };
                    let at = extract_u64_header(&parts.headers, HDR_AS_OF_LSN);
                    ret_if!(parts.headers.contains_key(HDR_AS_OF_LSN) && at.is_none(), ApiError(sem_err("invalid restore timestamp")).into_response());
                    return api_json(dist.restore(body, at).await);
                }
                let bytes = match axum::body::to_bytes(body, 1024 * 1024).await {
                    Ok(b) => b, Err(e) => return (StatusCode::PAYLOAD_TOO_LARGE, format!("router control body too large: {e}")).into_response(),
                }; return handle_router_control(&state, &parts.method, p, &bytes).await.unwrap_or_else(|r| r);
            }
            _ => {}
        }
        let _admission = if let Some(f) = state.directory.fused.get() {
            match f.admit() {
                Some(permit) => Some(permit),
                None => return ApiError(busy_err("server request capacity reached")).into_response(),
            }
        } else { None };
        // BUG-135: Strip hop-by-hop + Connection-nominated + internal signed-auth headers ONCE at ingress.
        strip_hop_by_hop_headers(&mut parts.headers); parts.headers.remove(simpledb_server::signed_auth::HDR_SIGNED_TENANT);
        let tc = TraceContext::from_headers_with_start(&parts.headers, Instant::now(), state.otel.is_enabled());
        let child_tp_buf = tc.child_traceparent_bytes(); let child_tp = std::str::from_utf8(&child_tp_buf).unwrap();
        let body_bytes = match axum::body::to_bytes(body, raw_body_limit(path)).await {
            Ok(b) => b, Err(e) => {
                let msg = e.to_string();
                let sc = if msg.contains("exceeds") || msg.contains("length limit") { StatusCode::PAYLOAD_TOO_LARGE } else { StatusCode::BAD_REQUEST };
                return (sc, format!("invalid request body: {msg}")).into_response();
            }
        }; let (tenant, is_stream) = (extract_tenant_slug(&parts.headers), matches!(path, "/v1/query/stream" | "/internal/events"));
        if state.directory.fused.get().is_some_and(|f| f.draining())
            && !extract_global_tx_id(&parts.headers, &body_bytes)
                .is_some_and(|id| state.dist.as_ref().is_some_and(|d| d.sessions.contains_key(&id))) {
            return ApiError(busy_err("server draining")).into_response();
        }
        // R5-D4: Resolve `/v1/admin/tenants/{slug}...` (and `POST /v1/admin/tenants` with body slug)
        // using the target tenant slug instead of `X-Db-Tenant` (which defaults to `"default"`).
        let admin_path_slug: Option<(String, bool)> = path.strip_prefix("/v1/admin/tenants/").and_then(|rest| {
                let mut segs = rest.splitn(2, '/'); let raw = segs.next().filter(|s| !s.is_empty())?;
                let exact_tenant_path = segs.next().is_none(); let mut out = Vec::with_capacity(raw.len()); let b = raw.as_bytes(); let mut i = 0;
                while i < b.len() {
                    if b[i] == b'%' && i + 2 < b.len() {
                        let hi = (b[i + 1] as char).to_digit(16)?; let lo = (b[i + 2] as char).to_digit(16)?;
                        out.push(((hi << 4) | lo) as u8); i += 3;
                    } else { out.push(b[i]); i += 1; }
                }
                String::from_utf8(out).ok().map(|s| (s, exact_tenant_path))
            });
        let admin_create_slug: Option<String> = (parts.method == Method::POST && path == "/v1/admin/tenants")
            .then(|| serde_json::from_slice::<Value>(&body_bytes).ok()).flatten()
            .and_then(|v| v.get("slug").and_then(Value::as_str).filter(|s| !s.is_empty()).map(str::to_owned));
        let route_tenant: &str = admin_path_slug.as_ref().map(|(s, _)| s.as_str()).or(admin_create_slug.as_deref()).unwrap_or(tenant);
        let mut local_ddl_guard = None; let mut signed_tenant: Option<String> = None;
        if let Some(ref dist) = state.dist && parts.method != Method::GET && path.starts_with("/v1/admin/")
            && verify_token(
                state.admin_token.as_deref(), state.auth_enabled, extract_bearer_token(&parts.headers),
                "admin_token required when auth is enabled", "invalid or missing admin token",
            ).is_ok()
        { if let Some((ref slug, _)) = admin_path_slug { dist.auth_cache.invalidate_tenant(slug); } else { dist.auth_cache.clear(); } }
        // R5-D3: Block `DELETE /v1/admin/tenants/{slug}` while the tenant still owns distributed
        // partitioned tables, holding a shared Access guard across the delete forward so no
        // concurrent distributed DDL can race with tenant deletion.
        if let Some(ref dist) = state.dist && parts.method == Method::DELETE && let Some((ref del_slug, true)) = admin_path_slug
        {
            if let Err(msg) = verify_token(
                state.admin_token.as_deref(), state.auth_enabled, extract_bearer_token(&parts.headers),
                "admin_token required when auth is enabled", "invalid or missing admin token",
            )
            { return json_err(StatusCode::UNAUTHORIZED, 1045, "28000", msg, false); }
            let g = match dist.acquire(None, false).await { Ok(g) => g, Err(e) => return ApiError(e).into_response() };
            if g.version != dist.catalog.cached_version() && let Err(e) = dist.catalog.refresh().await
            { g.release().await; return ApiError(e).into_response(); }
            if dist.catalog.has_tables_for_tenant(del_slug) || dist.schema_lease.active_job_count() > 0 {
                g.release().await; return ApiError(crate::conflict_err(format!(
                    "cannot delete tenant '{del_slug}' while it still owns distributed partitioned tables or F1 DDL is active; retry after DDL completes"
                ))).into_response();
            }
            if let Some(ref etcd) = dist.tso.bootstrap.etcd
                && let Ok(jobs) = etcd.list_table_ddl_jobs().await
                && jobs.iter().any(|j| j.tenant_slug.eq_ignore_ascii_case(del_slug))
            {
                g.release().await; return ApiError(crate::conflict_err(format!(
                    "cannot delete tenant '{del_slug}' while F1 distributed DDL is in progress"
                ))).into_response();
            }
            local_ddl_guard = Some(Arc::new(g));
        } else if let Some(ref dist) = state.dist && parts.method == Method::POST
            && matches!(path, "/v1/query" | "/v1/query/batch" | "/v1/query/stream" | "/v1/prepare" | "/v1/execute" | "/v1/tx/batch" | "/v1/tx/begin" | "/v1/tx/commit" | "/v1/tx/rollback")
        {
            let span = tracing::debug_span!("distributed_request", trace_id = tc.trace_id_str(), span_id = tc.span_id_str(),
                path, operation = tracing::field::Empty, access = tracing::field::Empty, fallback = tracing::field::Empty);
            let handle = try_handle_distributed(dist, state.auth_enabled, &span, (path, &parts.headers, &body_bytes, tenant));
            match tracing::Instrument::instrument(Box::pin(handle), span.clone()).await {
                DistHandle::Responded(r) => return r, DistHandle::Forward(g, signed) => { local_ddl_guard = g; signed_tenant = signed; }
            }
        }
        let dir = &state.directory; let cell = dir.resolve_cell(route_tenant); let prev_url = cell.primary().url.clone();
        let (route_to_replica, read_pref, min_lsn) = decide_routing(path, parts.uri.query(), &parts.headers, &body_bytes);
        let client_tx_id: Option<String> = (!route_to_replica && parts.method != Method::GET && matches!(path, "/v1/query" | "/v1/execute" | "/v1/tx/batch" | "/v1/tx/commit")).then(|| {
            header_str(&parts.headers, HDR_CLIENT_TX_ID).filter(|s| !s.is_empty() && s.len() <= 128).map(str::to_owned)
                .unwrap_or_else(|| uuid::Uuid::new_v4().simple().to_string())
        });
        let ctx = ForwardCtx { method: &parts.method, pq, path, headers: &parts.headers, body: &body_bytes, tenant: route_tenant, tc: &tc, child_tp, is_stream, route_to_replica, read_pref, min_lsn, signed_tenant: signed_tenant.as_deref(), client_tx_id: client_tx_id.as_deref() };
        let (resp, ambiguous) = Box::pin(forward_to_cell(&state, &cell, &ctx)).await; if let Some(ref dist) = state.dist {
            if parts.method != Method::GET && path.starts_with("/v1/admin/") {
                if let Some((ref slug, _)) = admin_path_slug { dist.auth_cache.invalidate_tenant(slug); } else { dist.auth_cache.clear(); }
            } else if matches!(resp.status(), StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) { dist.auth_cache.invalidate_tenant(route_tenant); }
        }
        // M0.1: Distinguish definitely-rejected (outcome=rejected) vs indeterminate (outcome=unknown or
        // transport ambiguity). Never blindly retry non-idempotent writes on unknown outcome; only
        // replay with identical Idempotency-Key (atomic receipt) or return SQLSTATE 08007 + tx_id.
        let outcome_hdr = resp.headers().get(HDR_OUTCOME).and_then(|v| v.to_str().ok());
        let outcome_rejected = outcome_hdr == Some("rejected");
        let outcome_unknown = ambiguous || outcome_hdr == Some("unknown");
        let has_idem = matches!(path, "/v1/query" | "/v1/execute" | "/v1/tx/batch" | "/v1/tx/commit") && header_str(&parts.headers, "idempotency-key").is_some_and(|s| !s.is_empty());
        let safe_503 = route_to_replica || parts.method == Method::GET || outcome_rejected || has_idem;
        let suspended = resp.status() == StatusCode::FORBIDDEN && resp.headers().get("x-db-tenant-suspended").is_some();
        let mut resp = if (suspended && !ambiguous) || (resp.status() == StatusCode::SERVICE_UNAVAILABLE && safe_503) {
            if dir.has_topology_store() { let _ = dir.sync_topology_if_stale(Instant::now()).await; }
            let new_cell = dir.resolve_cell(route_tenant);
            if new_cell.cell_id != cell.cell_id || new_cell.primary().url != prev_url { drain_body(resp).await; Box::pin(forward_to_cell(&state, &new_cell, &ctx)).await.0 } else { resp }
        } else { resp };
        if outcome_unknown && client_tx_id.is_some() && !resp.status().is_success()
            && !resp.headers().get(HDR_OUTCOME).is_some_and(|v| v == "unknown") {
            drain_body(resp).await;
            resp = ApiError(DbError::CommitOutcomeUnknown(format!("upstream write to cell '{}' ended with indeterminate transport state", cell.cell_id))).into_response();
        }
        if let Some(ref tid) = client_tx_id && !resp.headers().contains_key(HDR_CLIENT_TX_ID) && let Ok(v) = HeaderValue::from_str(tid) {
            resp.headers_mut().insert(HDR_CLIENT_TX_ID, v);
        }
        if let Some(g) = local_ddl_guard { release_shared(g).await; }
        resp
    }
}
afns! {
    async fn forward_to_cell(state: &RouterState, cell: &CellPool, c: &ForwardCtx<'_>) -> (Response, bool) {
        let record = |role: &str, url: String, ok: bool| {
            state.otel.record_span_with(c.tc, "router.forward", 3, ok, || vec![
                ("db.tenant".into(), c.tenant.into()), ("http.route".into(), c.path.into()),
                ("simpledb.target_role".into(), role.into()), ("simpledb.target_url".into(), url),
            ]);
        }; if c.route_to_replica {
            if let Some(rep) = cell.pick_replica(c.min_lsn) {
                match forward_request(&state.directory, &rep, true, c).await {
                    Ok(r) if c.read_pref == ReadPreference::Replica || (r.status() != StatusCode::SERVICE_UNAVAILABLE
                            && !(r.status() == StatusCode::FORBIDDEN && r.headers().get("x-db-tenant-suspended").is_some())) => {
                        state.replica_routed.fetch_add(1, Ordering::Relaxed); record("replica", rep.url.clone(), r.status().is_success()); return (r, false);
                    }
                    Ok(r) => { drain_body(r).await; state.replica_fallbacks.fetch_add(1, Ordering::Relaxed); }
                    Err(_) if c.read_pref != ReadPreference::Replica => { rep.healthy.store(false, Ordering::Release); state.replica_fallbacks.fetch_add(1, Ordering::Relaxed); }
                    Err((msg, amb)) => { rep.healthy.store(false, Ordering::Release); return (busy_json(&format!("replica error: {msg}")), amb); }
                }
            } else if c.read_pref == ReadPreference::Replica { return (busy_json("no healthy replica available for read_preference=replica"), false); }
        }
        let Ok(primary) = cell.require_primary() else {
            return (ApiError(DbError::WriterFenced).into_response(), false);
        };
        state.primary_routed.fetch_add(1, Ordering::Relaxed);
        match forward_request(&state.directory, &primary, false, c).await {
            Ok(r) => {
                let amb = r.headers().get(HDR_OUTCOME).and_then(|v| v.to_str().ok()) == Some("unknown");
                record("primary", primary.url.clone(), r.status().is_success());
                (r, amb)
            }
            Err((msg, amb)) => {
                primary.healthy.store(false, Ordering::Release);
                state.otel.record_span_with(c.tc, "router.forward", 3, false, || vec![("db.tenant".into(), c.tenant.into()), ("simpledb.target_role".into(), "primary".into()), ("error".into(), msg.clone())]);
                let err = if amb && c.client_tx_id.is_some() { DbError::CommitOutcomeUnknown(msg) } else { busy_err(format!("primary error: {msg}")) };
                (ApiError(err).into_response(), amb)
            }
        }
    }
    async fn forward_request(dir: &RouterDirectory, target: &Arc<NodeTarget>, is_replica: bool, c: &ForwardCtx<'_>) -> Result<Response, (String, bool)> {
        let start = Instant::now(); let method = reqwest::Method::from_bytes(c.method.as_str().as_bytes()).unwrap_or(reqwest::Method::POST);
        let _timer = dir.dispatch.start("proxy", "http", &target.url);
        let mut rb = dir.client.request(method, format!("{}{}", target.url, c.pq)).body(c.body.clone());
        when!(!c.is_stream => rb = rb.timeout(Duration::from_secs(60))); for (k, v) in c.headers {
            let n = k.as_str();
            let skip = STD_HOP_BY_HOP.contains(&n) || matches!(n, "host" | "content-length" | "content-encoding" | "accept-encoding" | "traceparent" | "x-db-signed-tenant");
            if !skip && let Ok(val) = v.to_str() { rb = rb.header(n, val); }
        }
        if let Some(sig) = c.signed_tenant { rb = rb.header(simpledb_server::signed_auth::HDR_SIGNED_TENANT, sig); }
        if let Some(tid) = c.client_tx_id && !c.headers.contains_key(HDR_CLIENT_TX_ID) { rb = rb.header(HDR_CLIENT_TX_ID, tid); }
        let (map_req, fut) = (|e: reqwest::Error| (e.to_string(), !e.is_connect()), rb.header(HDR_TRACEPARENT, c.child_tp).send());
        let up = if c.is_stream {
            tokio::time::timeout(Duration::from_secs(60), fut).await.map_err(|_| ("upstream streaming response header timed out".into(), true))?.map_err(map_req)?
        } else { fut.await.map_err(map_req)? }; target.observe_latency_us(start.elapsed().as_micros() as u64);
        let status = StatusCode::from_u16(up.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
        let (mut b, mut has_trace) = (Response::builder().status(status), false);
        let r_hop = connection_nominated_headers(up.headers().iter().map(|(k, v)| (k.as_str(), v.as_bytes()))); for (k, v) in up.headers() {
            let n = k.as_str(); when!(is_hop_by_hop_header(n, &r_hop) || matches!(n, "content-length" | "content-encoding") => continue);
            if n == "x-db-lsn" && let Ok(s) = v.to_str() && let Ok(lsn) = s.parse() { target.observe_lsn(lsn); }
            has_trace |= n == HDR_TRACE_ID; if let Ok(hv) = HeaderValue::from_bytes(v.as_bytes()) { b = b.header(n, hv); }
        }
        if !has_trace && let Ok(hv) = HeaderValue::from_str(c.tc.trace_id_str()) { b = b.header(HDR_TRACE_ID, hv); }
        // BUG-126: stream SSE, NDJSON, unknown-length, and > 512 KiB responses without buffering.
        let resp_stream = up.headers().get("content-type").and_then(|v| v.to_str().ok()).is_some_and(|ct| { let lo = ct.to_ascii_lowercase(); lo.starts_with("text/event-stream") || lo.starts_with("application/x-ndjson") });
        let b = b.header("x-db-routed-via", "simpledb-router");
        if c.is_stream || resp_stream || !up.content_length().is_some_and(|n| n <= 512 * 1024) {
            Ok(b.body(stream_upstream_body(up, is_replica.then(|| target.clone()))).unwrap())
        } else { let bytes = up.bytes().await.map_err(map_req)?; Ok(b.header("content-length", bytes.len()).body(Body::from(bytes)).unwrap()) }
    }
    async fn resp_from_upstream(r: reqwest::Response) -> DbResult<Response> {
        let mut out = Response::new(Body::empty()); (*out.status_mut(), *out.headers_mut()) = (r.status(), r.headers().clone());
        strip_hop_by_hop_headers(out.headers_mut()); out.headers_mut().remove("content-length");
        if !r.content_length().is_some_and(|n| n <= 512 * 1024) { *out.body_mut() = stream_upstream_body(r, None); } else {
            let bs = r.bytes().await.map_err(busy_err)?; out.headers_mut().insert("content-length", HeaderValue::from(bs.len()));
            *out.body_mut() = Body::from(bs);
        }
        Ok(out)
    }
    async fn route_session(dist: &DistributedRuntime, (path, headers, body, tenant): (&str, &HeaderMap, &Bytes, &str), query: Option<&QueryRequest>, principal: Option<&str>) -> DbResult<Option<Response>> {
        ret_if!(!matches!(path, "/v1/query" | "/v1/tx/commit" | "/v1/tx/rollback"), Ok(None));
        let mut payload = (path != "/v1/query").then(|| serde_json::from_slice::<Value>(body).ok()).flatten();
        let body_tx = query.and_then(|q| q.tx_id.as_deref()).or_else(|| payload.as_ref().and_then(|v| v.get("tx_id")?.as_str()));
        let hdr_tx = header_str(headers, HDR_TX_ID);
        bail_if!(matches!((body_tx, hdr_tx), (Some(b), Some(h)) if !b.is_empty() && !h.is_empty() && b != h), unsup_err("conflicting transaction IDs"));
        let Some(id) = body_tx.or(hdr_tx).filter(|id| id.starts_with(GLOBAL_TX_PREFIX)).map(str::to_owned) else { return Ok(None) };
        let idem_key = (path == "/v1/tx/commit").then(|| header_str(headers, "idempotency-key").filter(|k| !k.is_empty())).flatten();
        let clean_hdrs = || { let mut h = headers.clone(); for n in [HDR_TX_ID, "x-db-min-global-ts", "x-db-distributed-tx", "host", "content-length", "content-encoding", "accept-encoding"] { h.remove(n); } strip_hop_by_hop_headers(&mut h); h };
        let mut s_opt = match dist.sessions.get(&id).map(|e| e.value().clone()) { Some(a) => Some(a.lock_owned().await), None => None };
        if let Some(ref s) = s_opt {
            bail_if!(!tenant.eq_ignore_ascii_case(&s.tenant_slug), DbError::Forbidden("transaction belongs to another tenant".into()));
            bail_if!(!s.owner_principal.is_empty() && principal.is_some_and(|p| !p.is_empty() && p != s.owner_principal), DbError::Forbidden("transaction belongs to another principal".into()));
            if !dist.sessions.contains_key(&id) { bail_if!(idem_key.is_none(), DbError::TransactionNotFound(id)); s_opt = None; }
        }
        let (cid, local, live) = if let Some(mut s) = s_opt {
            ret_if!(!s.auto_scope && s.local.is_none(), Ok(None)); if path == "/v1/query" {
                let q = query.ok_or_else(|| sem_err("malformed transaction query"))?;
                if references_partitioned(tenant, &extract_database(headers, q.database.as_deref()), &q.sql, &dist.catalog)? {
                    bail_if!(s.local.is_some(), unsup_err("distributed statement in local transaction")); s.auto_scope = false; return Ok(None);
                }
                if s.local.is_none() {
                    let cell = dist.directory.resolve_cell(tenant);
                    let (cid, url) = (cell.cell_id.clone(), cell.require_primary()?.url.clone());
                    let mut begin = clean_hdrs(); begin.remove("idempotency-key");
                    if let Some(m) = [s.min_lsn, extract_u64_header(headers, HDR_MIN_LSN)].into_iter().flatten().max()
                        && let Ok(hv) = HeaderValue::from_str(&m.to_string())
                    { begin.insert(HDR_MIN_LSN, hv); }
                    let r = dist.directory.client.post(format!("{url}/v1/tx/begin")).timeout(Duration::from_secs(60)).headers(begin).json(&mk_begin_req(s.isolation, s.read_only)).send().await.map_err(busy_err)?;
                    if !r.status().is_success() { drop(s); return Ok(Some(resp_from_upstream(r).await?)); }
                    let b: BeginTxResponse = r.json().await.map_err(busy_err)?; (s.local, s.auto_scope) = (Some((cid, b.tx_id)), false);
                    dist.unregister_active_ts(s.start_ts); let _ = dist.tso.bootstrap.number(Control::Leave(id.clone())).await;
                }
            }
            let Some((cid, local)) = s.local.clone() else { return Ok(None) };
            if let Some(ik) = idem_key { let _ = dist.lookup_local_replay(tenant, principal.unwrap_or(""), ik, &id)?; }
            s.last_active_ms = simpledb_common::now_unix_ms(); (cid, local, Some(s))
        } else if let Some(ik) = idem_key && let Some((cid, local)) = dist.lookup_local_replay(tenant, principal.unwrap_or(""), ik, &id)? { (cid, local, None) } else { return Ok(None) };
        let mut data = payload.take().or_else(|| serde_json::from_slice(body).ok()).unwrap_or_else(|| json!({}));
        bail_if!(!data.is_object(), sem_err("invalid transaction request")); data["tx_id"] = json!(local);
        let pool = dist.cell_pool(&cid)?;
        let url = pool.require_primary()?.url.clone();
        let can_failover_retry = (path == "/v1/tx/commit" && idem_key.is_some()) || path == "/v1/tx/rollback";
        let first = dist.directory.client.post(format!("{url}{path}")).timeout(Duration::from_secs(60)).headers(clean_hdrs()).json(&data).send().await;
        let commit = path == "/v1/tx/commit";
        let ambiguous = commit && match &first {
            Err(e) => !e.is_connect(),
            Ok(r) => r.status().is_server_error() && !r.headers().get(HDR_OUTCOME).is_some_and(|h| h == "rejected"),
        };
        let map_transport = |e: reqwest::Error| if ambiguous || (commit && !e.is_connect()) {
            DbError::CommitOutcomeUnknown(format!("transaction {id}: {e}"))
        } else { busy_err(e) };
        let r = match first {
            Ok(resp) if !(can_failover_retry && resp.status() == StatusCode::SERVICE_UNAVAILABLE) => resp, other => {
                if can_failover_retry && dist.directory.has_topology_store() { let _ = dist.directory.sync_topology_if_stale(Instant::now()).await; }
                if can_failover_retry && let Ok(target) = dist.cell_pool(&cid)?.require_primary() && target.url != url {
                    let next_url = target.url.clone();
                    dist.directory.client.post(format!("{next_url}{path}")).timeout(Duration::from_secs(60)).headers(clean_hdrs()).json(&data).send().await.map_err(map_transport)?
                } else { other.map_err(map_transport)? }
            }
        };
        if ambiguous && !r.status().is_success() && !r.headers().get(HDR_OUTCOME).is_some_and(|h| h == "unknown") {
            return Err(DbError::CommitOutcomeUnknown(format!("transaction {id}: cannot verify first commit attempt")));
        }
        if live.is_some() && path != "/v1/query" && r.status().is_success() {
            if r.status() == StatusCode::OK && let Some(ik) = idem_key { dist.record_local_replay(tenant, principal.unwrap_or(""), ik, id.clone(), cid, local); }
            dist.sessions.remove(&id);
        }
        drop(live);
        let resp = resp_from_upstream(r).await.map_err(|e| if commit {
            DbError::CommitOutcomeUnknown(format!("transaction {id}: {e}"))
        } else { e })?;
        Ok(Some(resp))
    }
    async fn try_handle_distributed(dist: &Arc<DistributedRuntime>, auth_enabled: bool, span: &tracing::Span, req: (&str, &HeaderMap, &Bytes, &str)) -> DistHandle {
        let started = Instant::now();
        let (path, headers, body_bytes, tenant) = req; let res: DbResult<DistHandle> = async {
            // Phase E3: Parse QueryRequest once for query endpoints instead of double-parsing
            // JSON into `serde_json::Value` + `QueryRequest`.
            let query = matches!(path, "/v1/query" | "/v1/prepare" | "/v1/query/stream")
                .then(|| serde_json::from_slice::<QueryRequest>(body_bytes).ok())
                .flatten();
            // SEC-V20-1 + RTR-P1-4 + Phase 1.2b: Authenticate client (with TTL-bounded AuthDecisionCache,
            // bypassed on causal X-DB-Min-LSN > 0); on TenantSuspended sync topology once & retry.
            let body_min_lsn = if let Some(q) = query.as_ref() {
                q.min_lsn.unwrap_or(0)
            } else if body_bytes.windows(7).any(|w| w == b"min_lsn") {
                serde_json::from_slice::<Value>(body_bytes).ok().and_then(|v| v.get("min_lsn").and_then(Value::as_u64)).unwrap_or(0)
            } else {
                0
            };
            let bypass_auth_cache = extract_u64_header(headers, HDR_MIN_LSN).is_some_and(|m| m > 0) || body_min_lsn > 0;
            let auth_ctx = if auth_enabled {
                let (bearer, prev) = (extract_bearer_token(headers), dist.directory.resolve_cell(tenant).cell_id.clone());
                Some(match dist.authenticate_client_cached(tenant, bearer, bypass_auth_cache).await {
                    Ok(c) => c, Err(DbError::TenantSuspended(_)) if dist.directory.has_topology_store() => {
                        let _ = dist.directory.sync_topology_if_stale(Instant::now()).await;
                        bail_if!(dist.directory.resolve_cell(tenant).cell_id == prev, DbError::TenantSuspended(tenant.into()));
                        dist.authenticate_client_cached(tenant, bearer, true).await?
                    }
                    Err(e) => return Err(e),
                })
            } else { None }; let signed_tenant = auth_ctx.as_ref().and_then(|ctx| {
                dist.internal_token.as_deref().and_then(|sec| simpledb_server::signed_auth::sign_tenant_context(sec, ctx))
            }); if matches!(path, "/v1/execute" | "/v1/tx/batch" | "/v1/query/batch") {
                let Ok(body) = serde_json::from_slice::<Value>(body_bytes) else { return Ok(DistHandle::Forward(None, signed_tenant)) };
                let bad = req_tx_id(headers, Some(&body)).is_some_and(|id| path != "/v1/execute" || id.starts_with(GLOBAL_TX_PREFIX));
                bail_if!(bad, unsup_err("this endpoint cannot participate in the supplied transaction")); if path == "/v1/execute" {
                    // INV-DDL-3: Hold shared Access lease across /v1/execute forwarding because a
                    // prepared statement may execute local DDL concurrently with distributed DDL.
                    let g = dist.acquire(None, false).await?; return Ok(DistHandle::Forward(Some(Arc::new(g)), signed_tenant));
                }
            }
            let has_gtx = [header_str(headers, HDR_TX_ID), query.as_ref().and_then(|q| q.tx_id.as_deref())].into_iter().flatten().any(|s| s.starts_with(GLOBAL_TX_PREFIX));
            let kind = query.as_ref().filter(|_| path != "/v1/prepare").map(|q| classify_sql(&q.sql));
            if !span.is_disabled() {
                span.record("operation", match kind {
                    Some(StatementKind::ReadOnly) => "read",
                    Some(StatementKind::Write) => "write",
                    Some(StatementKind::Ddl) => "ddl",
                    _ => "session",
                });
            }
            let exclusive = path == "/v1/query" && !has_gtx && kind == Some(StatementKind::Ddl);
            let snap = (path == "/v1/query" && !exclusive && !has_gtx).then(|| query.as_ref().and_then(|r| r.as_of_lsn).or_else(|| extract_u64_header(headers, HDR_AS_OF_LSN))).flatten();
            // Reserve >= 40s headroom below ACCESS_TTL_SECS (120s) on shared requests so a
            // detached 2PC/1PC drain (35s max) finishes before coordinator lease expiry.
            let ttl = Duration::from_secs(if exclusive { ACCESS_TTL_SECS - 5 } else { ACCESS_TTL_SECS - 40 });
            // Phase 1.1 + E3: Standalone local statement fast path — when F1 Schema Lease is valid,
            // verify catalog currency in O(1) memory with 0 etcd RTTs before forwarding. If the
            // statement turns out to be distributed, preserve the planned `DistributedPlan` tagged
            // by `catalog.snapshot_gen()` so downstream execution avoids re-parsing & re-planning.
            let mut preplanned: Option<(u64, simpledb_sql::DistributedPlan)> = None;
            let standalone = path == "/v1/query" && !has_gtx && !exclusive && snap.is_none()
                && header_str(headers, HDR_TX_ID).is_none() && query.as_ref().is_some_and(|q| q.tx_id.is_none());
            if standalone && let Some(q) = query.as_ref() {
                let db = extract_database(headers, q.database.as_deref()); let v = dist.catalog.cached_version();
                let is_local_candidate = matches!(kind, Some(StatementKind::ReadOnly | StatementKind::Write))
                    && !q.sql.as_bytes().windows(7).any(|w| w.eq_ignore_ascii_case(b"__gidx_"))
                    && if dist.catalog.is_empty_fast() || !dist.catalog.has_tables_for_tenant(tenant) {
                        true
                    } else {
                        let snap_gen = dist.catalog.snapshot_gen();
                        match simpledb_sql::plan_distributed_sql(tenant, &db, &q.sql, &q.params, &dist.catalog) {
                            Ok(Some(plan)) => { preplanned = Some((snap_gen, plan)); false }
                            Ok(None) => matches!(references_partitioned(tenant, &db, &q.sql, &dist.catalog), Ok(false)),
                            Err(_) => false,
                        }
                    };
                // Phase F2: When etcd is enabled, standalone local forwarding MUST enter a real
                // Dekker-fenced `try_enter_lease_fast()` guard instead of bypassing exclusive/F1
                // barriers via `v == schema_version()`.
                if is_local_candidate {
                    if dist.tso.bootstrap.etcd.is_some() {
                        if let Some(_lg) = dist.schema_lease.try_enter_lease_fast() {
                            return Ok(DistHandle::Forward(None, signed_tenant));
                        }
                    } else if v == dist.catalog.store().schema_version().await? {
                        return Ok(DistHandle::Forward(None, signed_tenant));
                    }
                }
            }
            let hold_on_forward = match path {
                "/v1/query/batch" => serde_json::from_slice::<QueryBatchRequest>(body_bytes).ok()
                    .is_some_and(|b| b.queries.iter().any(|q| matches!(classify_sql(&q.sql), StatementKind::Ddl | StatementKind::Prepared))),
                "/v1/tx/batch" => serde_json::from_slice::<BatchTxRequest>(body_bytes).ok()
                    .is_some_and(|b| b.statements.iter().any(|s| matches!(classify_sql(&s.sql), StatementKind::Ddl | StatementKind::Prepared))),
                "/v1/query" | "/v1/query/stream" => matches!(kind, Some(StatementKind::Ddl | StatementKind::Prepared)),
                _ => false,
            }; if exclusive || snap.is_some() {
                let Some(q) = query.as_ref() else { return Ok(DistHandle::Forward(None, signed_tenant)) }; let g = dist.acquire(None, false).await?;
                let check = tokio::time::timeout(ttl, async {
                    if g.version != dist.catalog.cached_version() { dist.catalog.refresh().await?; }
                    let gidx = q.sql.as_bytes().windows(7).any(|w| w.eq_ignore_ascii_case(b"__gidx_"));
                    Ok::<_, DbError>(gidx || references_partitioned(tenant, &extract_database(headers, q.database.as_deref()), &q.sql, &dist.catalog)?)
                }).await; let is_dist = match check {
                    Ok(Ok(v)) => v, Ok(Err(e)) => { g.release().await; return Err(e); }
                    Err(_) => { g.release().await; return Err(DbError::ServerBusy("distributed request lease expired".into())); }
                }; if !is_dist {
                    let may_be_dropped_dist = exclusive && dist.catalog.cached_version() > 0
                        && q.tx_id.is_none() && header_str(headers, HDR_TX_ID).is_none()
                        && simpledb_sql::parser::parse_mysql_sql(&q.sql).ok().is_some_and(|p| {
                            matches!(p.statements.as_slice(), [Statement::Drop { object_type: sqlparser::ast::ObjectType::Table,.. }])
                        });
                    if may_be_dropped_dist && let Some(ik) = header_str(headers, "idempotency-key").filter(|k| !k.is_empty())
                    {
                        let db = extract_database(headers, q.database.as_deref());
                        let k = crate::replay::ReplayKey::new(auth_ctx.as_ref().map_or("", |c| &c.principal), ik, path, &db, "", body_bytes);
                        let rep = async { let ts = dist.alloc_u64().await?; k.lookup(dist, tenant, ts, None).await }.await; match rep {
                            Ok(Some((_, aff))) => {
                                g.release().await; let ver = aff.first().copied().unwrap_or(0);
                                let out = simpledb_sql::ExecutionOutput { executed_ddl: true, ..simpledb_sql::ExecutionOutput::empty_ok(ver) };
                                let mut r = finish_dist_resp(encode_query_response_json(&out, NodeRole::Router, 0.0), ver, 0.0, Some(&k), true)?.unwrap();
                                if let Some(lsn) = r.headers().get("x-db-lsn").cloned() { r.headers_mut().insert("x-db-catalog-version", lsn); }
                                return Ok(DistHandle::Responded(r));
                            }
                            Ok(None) | Err(DbError::TenantNotFound(_) | DbError::TenantSuspended(_)) => {}
                            Err(e) => { g.release().await; return Err(e); }
                        }
                    }
                    // INV-DDL-3 + Phase F2: Keep shared Access lease across local DDL forwarding
                    // and reject local DDL while an F1 table DDL job is active in etcd so local
                    // CREATE TABLE cannot race with an in-flight F1 CREATE before `Public`.
                    if exclusive {
                        if dist.schema_lease.active_job_count() > 0 {
                            g.release().await;
                            return Err(crate::conflict_err("distributed F1 DDL in progress; retry local DDL"));
                        }
                        if let Some(ref etcd) = dist.tso.bootstrap.etcd
                            && let Ok(jobs) = etcd.list_table_ddl_jobs().await
                            && !jobs.is_empty()
                        {
                            g.release().await;
                            return Err(crate::conflict_err("distributed F1 DDL in progress; retry local DDL"));
                        }
                        return Ok(DistHandle::Forward(Some(Arc::new(g)), signed_tenant));
                    }
                    g.release().await; return Ok(DistHandle::Forward(None, signed_tenant));
                }
                g.release().await;
                // Phase C2: Try Google F1 table-level online DDL (no cluster-wide exclusive lock)
                // when etcd is enabled and the statement is a single-table CREATE/DROP.
                if exclusive && dist.tso.bootstrap.etcd.is_some() && let Some(q) = query.as_ref() {
                    let db = extract_database(headers, q.database.as_deref());
                    let ik = header_str(headers, "idempotency-key")
                        .filter(|k| !k.is_empty())
                        .map(|k| crate::replay::ReplayKey::new(auth_ctx.as_ref().map_or("", |c| &c.principal), k, path, &db, "", body_bytes));
                    let started = Instant::now();
                    let fut = Box::pin(dist.try_execute_f1_table_ddl(tenant, &db, &q.sql, &q.params, auth_ctx.as_ref(), ik.as_ref()));
                    if let Some(out) = run_with_timeout(q.timeout_ms, headers, auth_ctx.as_ref(), "ddl", fut).await? {
                        let (ms, ver) = (elapsed_ms(started), out.lsn);
                        let mut r = finish_dist_resp(encode_query_response_json(&out, NodeRole::Router, ms), ver, ms, ik.as_ref(), true)?.unwrap();
                        if let Some(lsn) = r.headers().get("x-db-lsn").cloned() {
                            r.headers_mut().insert("x-db-catalog-version", lsn);
                        }
                        return Ok(DistHandle::Responded(r));
                    }
                }
            }
            // Phase 1.1 + A3 + C2: De-etcd hot path guarded by Dekker-ordered `LeaseFastGuard`.
            // Any exclusive Access sets `access/request/w/` and waits until all live Routers drain
            // `inflight_lease_fast` to 0 and acknowledge the barrier revision in etcd. When only
            // table-level F1 DDL jobs are active, unrelated tables stay on `lease_fast`.
            // An analytical scan may outlive the short node lease. Acquire the ordinary
            // shared Access key up front, never extend a lease_fast guard past its fence.
            let long_read = matches!(&preplanned, Some((_, simpledb_sql::DistributedPlan::Relational { .. }
                | simpledb_sql::DistributedPlan::TwoStageAgg { .. })));
            let entering = Instant::now();
            let eligible = !long_read && !hold_on_forward && !exclusive && snap.is_none() && dist.tso.bootstrap.etcd.is_some();
            let lease_guard = if eligible {
                let admission = if dist.schema_lease.active_job_count() > 0 && path == "/v1/query" && let Some(q) = query.as_ref() {
                    let cur_gen = dist.catalog.snapshot_gen();
                    if !preplanned.as_ref().is_some_and(|(g, _)| *g == cur_gen) {
                        let db = extract_database(headers, q.database.as_deref());
                        preplanned = simpledb_sql::plan_distributed_sql(tenant, &db, &q.sql, &q.params, &dist.catalog)
                            .ok()
                            .flatten()
                            .map(|p| (cur_gen, p));
                    }
                    let refs: Vec<(String, String, String)> = preplanned
                        .as_ref()
                        .map(|(_, p)| p.referenced_tables().into_iter().map(|(d, t)| (tenant.to_owned(), d, t)).collect())
                        .unwrap_or_default();
                    dist.schema_lease.enter_lease_fast_for_tables(&refs)
                } else {
                    dist.schema_lease.enter_lease_fast_for_tables(&[])
                };
                admission.inspect_err(|reason| { span.record("fallback", *reason); }).ok()
            } else { None };
            let lease_fast = lease_guard.is_some();
            let (access_kind, profile) = dist.request_profiles.select(eligible, lease_fast);
            if !span.is_disabled() { span.record("access", access_kind); }
            let req_ttl = if lease_fast {
                ttl.min(dist.schema_lease.lease_ttl().saturating_sub(Duration::from_secs(5)).max(Duration::from_secs(5)))
            } else {
                ttl
            };
            let access = if let Some(lg) = lease_guard {
                Arc::new(crate::control::Access::lease_backed(dist.catalog.cached_version(), dist.tso.bootstrap.clone(), lg))
            } else { Arc::new(dist.acquire(snap, exclusive).await.inspect_err(|_| profile.rejected(started, entering))?) };
            let running = Instant::now();
            let mut hold = AccessHold { access: Some(access), dist: dist.clone(), defer: !exclusive };
            let out = tokio::time::timeout(req_ttl, async {
                let guard = hold.access.as_deref().unwrap(); if guard.version != dist.catalog.cached_version() { dist.catalog.refresh().await?; }
                if matches!(path, "/v1/query/batch" | "/v1/prepare" | "/v1/query/stream") {
                    let uses = if path == "/v1/query/batch" {
                        let Ok(b) = serde_json::from_slice::<QueryBatchRequest>(body_bytes) else { return Ok(None) };
                        let (mut cur_db, mut found) = (extract_database(headers, b.database.as_deref()), false); for q in &b.queries {
                            if references_partitioned(tenant, &cur_db, &q.sql, &dist.catalog)? { found = true; break; }
                            // RTR-P0-1: Track `USE db` switches across `/v1/query/batch` queries.
                            if let Ok(p) = simpledb_sql::parser::parse_mysql_sql(&q.sql) && let [Statement::Use(Use::Object(n) | Use::Database(n) | Use::Schema(n))] = p.statements.as_slice() {
                                cur_db = simpledb_sql::expr::object_name_last(n);
                            }
                        }
                        found
                    } else {
                        let Some(q) = query.as_ref() else { return Ok(None) };
                        references_partitioned(tenant, &extract_database(headers, q.database.as_deref()), &q.sql, &dist.catalog)?
                    }; ret_if!(!uses && !has_gtx, Ok(None));
                    return Err(unsup_err(format!("{path} does not support distributed tables or transactions")));
                }
                if let Some(r) = Box::pin(route_session(dist, req, query.as_ref(), auth_ctx.as_ref().map(|c| c.principal.as_str()))).await? { return Ok(Some(r)); }
                let is_show_p = query.as_ref().is_some_and(|q| q.sql.trim_start().to_ascii_uppercase().starts_with("SHOW PARTITIONS"));
                let reuse_plan = preplanned
                    .filter(|(g, _)| *g == dist.catalog.snapshot_gen())
                    .map(|(_, p)| p);
                let Some(mut r) = Box::pin(dispatch_distributed((dist, guard, auth_ctx), req, query, reuse_plan)).await? else { return Ok(None) };
                if r.status().is_success() && let Some(lsn) = r.headers().get("x-db-lsn").cloned() {
                    let hdr = if exclusive || is_show_p { "x-db-catalog-version" } else { "x-db-global-ts" }; r.headers_mut().insert(hdr, lsn);
                }
                Ok(Some(r))
            }).await;
            let leaving = Instant::now();
            let err_out = !matches!(&out, Ok(Ok(None))) && !matches!(&out, Ok(Ok(Some(r))) if !r.status().is_server_error() && !matches!(r.status(), StatusCode::REQUEST_TIMEOUT | StatusCode::GATEWAY_TIMEOUT));
            let has_detached = dist.has_detached_2pc();
            let fwd_guard = if matches!(&out, Ok(Ok(None))) && hold_on_forward { hold.access.take() } else {
                if !(hold.defer && has_detached && err_out) && let Some(a) = hold.access.take() { release_shared(a).await; }
                None
            };
            profile.finish(access_kind, started, entering, running, leaving);
            out.unwrap_or_else(|_| {
                let mutating = matches!(path, "/v1/tx/commit" | "/v1/tx/batch" | "/v1/query");
                if has_detached || mutating { Err(DbError::CommitOutcomeUnknown("distributed request lease expired".into())) } else { Err(DbError::TransactionAborted("distributed request lease expired".into())) }
            }).map(|opt| match opt { Some(r) => DistHandle::Responded(r), None => DistHandle::Forward(fwd_guard, signed_tenant) })
        }.await; match res { Ok(h) => h, Err(e) => DistHandle::Responded(ApiError(e).into_response()) }
    }
}
fn query_timeout(req_ms: Option<u64>, hdrs: &HeaderMap, auth: Option<&TenantContext>) -> Option<u64> {
    let r = req_ms.or_else(|| extract_u64_header(hdrs, HDR_TIMEOUT_MS)).filter(|&ms| ms > 0);
    let q = auth.map(|c| c.quota.max_query_timeout_ms).filter(|&ms| ms > 0); match (r, q) { (Some(a), Some(b)) => Some(a.min(b)), (a, b) => a.or(b) }
}
async fn run_with_timeout<T>(
    req_ms: Option<u64>, hdrs: &HeaderMap, auth: Option<&TenantContext>, kind: &str, fut: impl Future<Output = DbResult<T>>,
) -> DbResult<T> {
    match query_timeout(req_ms, hdrs, auth) {
        Some(m) => tokio::time::timeout(Duration::from_millis(m), fut).await
            .map_err(|_| { DbError::QueryLimitExceeded(format!("distributed {kind} timeout ({m} ms)")) })?,
        None => fut.await,
    }
}
afns! {
    async fn dispatch_distributed(
        rt: (&Arc<DistributedRuntime>, &crate::control::Access, Option<TenantContext>),
        req: (&str, &HeaderMap, &Bytes, &str),
        query: Option<QueryRequest>,
        preplanned: Option<simpledb_sql::DistributedPlan>,
    ) -> DbResult<Option<Response>> {
        let ((dist, guard, auth_ctx), (path, headers, body_bytes, tenant)) = (rt, req);
        let (started, principal_ro) = (Instant::now(), auth_ctx.as_ref().is_some_and(|c| c.is_read_only())); let replay = |db: &str, tx_id: &str| {
            header_str(headers, "idempotency-key").filter(|k| !k.is_empty()).map(|k| crate::replay::ReplayKey::new(auth_ctx.as_ref().map_or("", |c| &c.principal), k, path, db, tx_id, body_bytes))
        }; match path {
            "/v1/query" => {
                let Some(req) = query else { return Ok(None) }; let db = extract_database(headers, req.database.as_deref());
                let clash = matches!((req.tx_id.as_deref(), header_str(headers, HDR_TX_ID)), (Some(b), Some(h)) if b != h);
                bail_if!(clash, unsup_err("conflicting transaction IDs"));
                let tx_id = req.tx_id.as_deref().or_else(|| header_str(headers, HDR_TX_ID));
                let as_of = req.as_of_lsn.or_else(|| extract_u64_header(headers, HDR_AS_OF_LSN));
                let min_ts = req.min_lsn.or_else(|| extract_u64_header(headers, HDR_MIN_LSN)).unwrap_or(0).max(extract_u64_header(headers, "x-db-min-global-ts").unwrap_or(0));
                let (key, pref) = (replay(&db, tx_id.unwrap_or_default()), parse_read_pref(headers, ReadPreference::ReplicaPrefer));
                let fut = Box::pin(dist.try_execute_query_with_plan(guard, tenant, &db, &req.sql, &req.params, tx_id, as_of, min_ts, pref, auth_ctx.as_ref(), key.as_ref(), preplanned));
                let Some(out) = run_with_timeout(req.timeout_ms, headers, auth_ctx.as_ref(), "query", fut).await? else { return Ok(None) };
                let (ms, lsn) = (elapsed_ms(started), out.lsn);
                finish_dist_resp(encode_query_response_json(&out, NodeRole::Router, ms), lsn, ms, key.as_ref(), true)
            }
            "/v1/tx/batch" => {
                bail_if!(principal_ro, DbError::Forbidden("read-only principal cannot execute write batch".into()));
                let Ok(req) = serde_json::from_slice::<BatchTxRequest>(body_bytes) else { return Ok(None) };
                let db = extract_database(headers, req.database.as_deref()); let key = replay(&db, "");
                let iso = req.isolation.unwrap_or_default();
                let fut = Box::pin(dist.try_execute_tx_batch(guard, tenant, &db, &req.statements, iso, auth_ctx.as_ref(), key.as_ref()));
                let Some(b) = run_with_timeout(None, headers, auth_ctx.as_ref(), "batch", fut).await? else { return Ok(None) };
                let (lsn, ms) = (b.commit_lsn, b.duration_ms); finish_dist_resp(Json(b).into_response(), lsn, ms, key.as_ref(), true)
            }
            "/v1/tx/begin" => {
                let hdr = header_str(headers, "x-db-distributed-tx"); let explicit = hdr.is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
                ret_if!(!explicit && (matches!(hdr, Some("0" | "false" | "local")) || !dist.catalog.has_tables_for_tenant(tenant)), Ok(None));
                let req: BeginTxRequest = if body_bytes.is_empty() { Default::default() } else { serde_json::from_slice(body_bytes).map_err(sem_err)? };
                bail_if!(principal_ro && req.read_only == Some(false), DbError::Forbidden("read-only principal cannot start rw transaction".into()));
                let db = extract_database(headers, None);
                let r = dist.begin_interactive_tx(tenant, &db, req.isolation.unwrap_or(IsolationLevel::RepeatableRead), req.read_only.unwrap_or(principal_ro) || principal_ro, auth_ctx.as_ref().map_or("", |c| c.principal.as_str())).await?;
                if !explicit && let Some(s) = dist.sessions.get(&r.tx_id).map(|v| v.clone()) {
                    let mut sg = s.lock().await; sg.auto_scope = true; sg.min_lsn = extract_u64_header(headers, HDR_MIN_LSN);
                }
                let lsn = r.read_lsn; finish_dist_resp(Json(r).into_response(), lsn, elapsed_ms(started), None, false)
            }
            "/v1/tx/commit" => {
                let Some(tx) = extract_global_tx_id(headers, body_bytes) else { return Ok(None) }; let key = replay("", &tx);
                let r = Box::pin(dist.commit_interactive_tx(guard, tenant, auth_ctx.as_ref().map(|c| c.principal.as_str()), principal_ro, &tx, key.as_ref())).await?;
                let (lsn, ms) = (r.commit_lsn, r.duration_ms); finish_dist_resp(Json(r).into_response(), lsn, ms, key.as_ref(), false)
            }
            "/v1/tx/rollback" => {
                let Some(tx) = extract_global_tx_id(headers, body_bytes) else { return Ok(None) };
                dist.rollback_interactive_tx(tenant, auth_ctx.as_ref().map(|c| c.principal.as_str()), &tx).await?; Ok(Some(mk_rb_resp()))
            }
            _ => Ok(None),
        }
    }
}
