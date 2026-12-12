use std::borrow::Cow; use std::net::SocketAddr; use std::sync::Arc; use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant}; use axum::Router; use axum::body::Body; use axum::extract::{Request, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode}; use axum::response::{IntoResponse, Response}; use axum::routing::{any, get};
use bytes::Bytes; use serde::Deserialize; use serde::de::DeserializeOwned;
use simpledb_common::config::{ClientTlsConfig, CoordinatorConfig, ObjectStoreConfig, OtelConfig, TlsConfig};
use simpledb_common::{DbError, DbResult, Lsn, NodeRole, ReadPreference};
use simpledb_server::openapi::{handle_docs_html, handle_openapi_json};
use simpledb_server::otel::{HDR_TRACE_ID, HDR_TRACEPARENT, OtelTracer, TraceContext};
use simpledb_server::protocol::{HDR_AS_OF_LSN, HDR_MIN_LSN, HDR_READ_PREFERENCE, HDR_READONLY, HDR_TX_ID, extract_bearer_token, extract_tenant_slug, extract_u64_header, header_str};
use simpledb_server::server::const_time_eq; use simpledb_server::tls::{build_http_client, build_tls_acceptor, serve_axum_with_optional_tls};
use simpledb_server::ui::{handle_ui_index, handle_ui_wildcard}; use simpledb_sql::{StatementKind, classify_sql};
use tokio::net::TcpListener; use tokio::sync::watch; use tower_http::compression::CompressionLayer;
use tower_http::compression::predicate::SizeAbove; use tower_http::cors::CorsLayer;
use crate::pool::{CellPool, NodeTarget, PersistedCellSpec, RouterDirectory};
#[derive(Deserialize)] struct BatchItemPeek<'a> { #[serde(default, borrow)] sql: Option<Cow<'a, str>> }
#[derive(Deserialize)] struct RoutingPeek<'a> {
    #[serde(default, borrow)] sql: Option<Cow<'a, str>>, #[serde(default, borrow)] tx_id: Option<Cow<'a, str>>,
    #[serde(default)] min_lsn: Option<u64>, #[serde(default)] as_of_lsn: Option<u64>,
    #[serde(default, borrow)] queries: Option<Vec<BatchItemPeek<'a>>>, }
#[derive(Debug, Clone, Default)] pub struct RouterOptions {
    pub tls: Option<TlsConfig>, pub upstream_tls: Option<ClientTlsConfig>, pub admin_token: Option<String>,
    pub auth_enabled: bool, pub ha_storage: Option<ObjectStoreConfig>, pub ha_coordinator: Option<CoordinatorConfig>,
    pub topology_storage: Option<ObjectStoreConfig>, pub default_cell_id: Option<String>, pub otel: Option<OtelConfig>, }
#[derive(Clone)] pub struct RouterState { pub directory: Arc<RouterDirectory>, pub admin_token: Option<String>, pub auth_enabled: bool, pub otel: OtelTracer,
    pub primary_routed: Arc<AtomicU64>, pub replica_routed: Arc<AtomicU64>, pub replica_fallbacks: Arc<AtomicU64>, }
pub struct RunningRouter { pub addr: SocketAddr, pub tls_enabled: bool, pub state: RouterState,
    shutdown_tx: watch::Sender<bool>, join_handle: tokio::task::JoinHandle<()>, bg_handles: Vec<tokio::task::JoinHandle<()>>, }
impl RunningRouter { pub fn url(&self) -> String { format!("{}://{}", if self.tls_enabled { "https" } else { "http" }, self.addr) }
    pub async fn shutdown(self) { let _ = self.shutdown_tx.send(true); let mut h = self.join_handle;
        let drain_ms = std::env::var("SIMPLEDB_SHUTDOWN_DRAIN_MS").ok().and_then(|v| v.parse::<u64>().ok()).unwrap_or(300);
        if tokio::time::timeout(Duration::from_millis(drain_ms), &mut h).await.is_err() { h.abort(); }
        for mut bh in self.bg_handles { if tokio::time::timeout(Duration::from_secs(2), &mut bh).await.is_err() { bh.abort(); } } } }
pub async fn start_router_node(listen: SocketAddr, primary_url: String, replica_urls: Vec<String>) -> DbResult<RunningRouter> {
    start_router_node_with_options(listen, primary_url, replica_urls, RouterOptions::default()).await }
pub async fn start_router_node_with_tls(listen: SocketAddr, primary_url: String, replica_urls: Vec<String>, tls: Option<TlsConfig>, upstream_tls: Option<ClientTlsConfig>) -> DbResult<RunningRouter> {
    start_router_node_with_options(listen, primary_url, replica_urls, RouterOptions { tls, upstream_tls, ..RouterOptions::default() }).await
    }
pub async fn start_router_node_with_options(listen: SocketAddr, primary_url: String, replica_urls: Vec<String>, opts: RouterOptions) -> DbResult<RunningRouter> {
    let tls_acceptor = opts.tls.as_ref().map(build_tls_acceptor).transpose()?;
    let (tls_enabled, (tx, rx), mut bg_handles) = (tls_acceptor.is_some(), watch::channel(false), Vec::new());
    let directory = RouterDirectory::new_with_tls_and_shutdown(CellPool::new(opts.default_cell_id.unwrap_or_else(|| "default".into()), primary_url, replica_urls), opts.upstream_tls.as_ref(), rx.clone())?;
    let otel = match opts.otel {
        Some(cfg) => { let (t, h) = OtelTracer::spawn_with_handle(cfg, build_http_client(None, 4, 5)?, rx.clone()); if let Some(h) = h { bg_handles.push(h); } t }
        None => OtelTracer::disabled("simpledb-router"), };
    let state = RouterState { directory, admin_token: opts.admin_token, auth_enabled: opts.auth_enabled, otel, primary_routed: Arc::new(AtomicU64::new(0)), replica_routed: Arc::new(AtomicU64::new(0)), replica_fallbacks: Arc::new(AtomicU64::new(0)) };
    let ui_routes = Router::new().route("/ui", get(handle_ui_index)).route("/ui/", get(handle_ui_index)).route("/ui/{*path}", get(handle_ui_wildcard)).layer(CompressionLayer::new().compress_when(SizeAbove::new(1024)));
    let app = Router::new().merge(ui_routes).fallback(any(handle_proxy)).layer(tower_http::decompression::RequestDecompressionLayer::new()).layer(CorsLayer::permissive()).with_state(state.clone());
    let listener = TcpListener::bind(listen).await.map_err(|e| DbError::Internal(format!("router bind {listen}: {e}")))?;
    let addr = listener.local_addr().map_err(|e| DbError::Internal(format!("router local_addr: {e}")))?;
    if let Some(ref topo_cfg) = opts.topology_storage { match simpledb_storage::ObjectStoreClient::new(topo_cfg) { Ok(store) => {
            state.directory.set_topology_store(store); let _ = state.directory.sync_topology_from_store().await;
            let (sync_dir, mut sync_rx) = (state.directory.clone(), rx.clone()); bg_handles.push(tokio::spawn(async move {
            let mut ticker = tokio::time::interval_at(tokio::time::Instant::now() + Duration::from_secs(2), Duration::from_secs(2));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip); loop { tokio::select! {
            res = sync_rx.changed() => { if res.is_err() || *sync_rx.borrow() { break; } }
            _ = ticker.tick() => { let _ = sync_dir.sync_topology_from_store().await; } } } })); }
            Err(e) => tracing::warn!("Router topology_storage init failed: {e}"), } }
    if opts.ha_coordinator.is_some() || opts.ha_storage.is_some() { let def_cid = state.directory.default_cell.cell_id.clone();
        if let Some(jh) = state.directory.ensure_cell_ha_watcher(def_cid, opts.ha_storage, opts.ha_coordinator).await { bg_handles.push(jh); }
        } let join_handle = tokio::spawn(serve_axum_with_optional_tls(listener, app, tls_acceptor, rx));
    Ok(RunningRouter { addr, tls_enabled, state, shutdown_tx: tx, join_handle, bg_handles }) }
fn json_err(status: StatusCode, code: u16, sql_state: &str, msg: &str, retryable: bool) -> Response {
    (status, axum::Json(serde_json::json!({ "error": { "code": code, "sql_state": sql_state, "message": msg, "retryable": retryable } }))).into_response()
    }
fn parse_body<T: DeserializeOwned>(body: &Bytes) -> Result<T, Response> {
    serde_json::from_slice(body).map_err(|e| (StatusCode::BAD_REQUEST, format!("invalid body: {e}")).into_response()) }
#[derive(Deserialize)] struct UpsertCellReq { cell_id: String, primary_url: String, #[serde(default)] replica_urls: Vec<String>,
    #[serde(default)] ha_storage: Option<ObjectStoreConfig>, #[serde(default)] ha_coordinator: Option<CoordinatorConfig>, }
#[derive(Deserialize)] struct SetPrimaryReq { primary_url: String, #[serde(default)] term: Option<u64> }
#[derive(Deserialize)] struct ReplicaUrlReq { url: String }
#[derive(Deserialize)] struct BindTenantCellReq { cell_id: String }
async fn handle_router_control(state: &RouterState, method: &Method, path: &str, headers: &HeaderMap, body: &Bytes) -> Option<Response> {
    if !path.starts_with("/v1/router/") { return None; }
    if state.admin_token.is_none() && state.auth_enabled {
        return Some(json_err(StatusCode::UNAUTHORIZED, 1045, "28000", "router control endpoints disabled: admin_token required when auth is enabled", false));
    }
    if let Some(expected) = &state.admin_token && (expected.is_empty() || !extract_bearer_token(headers).is_some_and(|g| const_time_eq(g.as_bytes(), expected.as_bytes()))) {
        return Some(json_err(StatusCode::UNAUTHORIZED, 1045, "28000", "invalid or missing router admin token", false)); }
    if path == "/v1/router/topology" && *method == Method::GET {
        if state.directory.has_topology_store()
            && let Err(e) = state.directory.sync_topology_from_store().await
        {
            return Some(json_err(StatusCode::SERVICE_UNAVAILABLE, 1205, "HY000", &format!("failed to sync topology from store: {e}"), true));
        }
        return Some(axum::Json(state.directory.topology_view()).into_response());
    }
    if path == "/v1/router/cells" && *method == Method::POST {
        let req: UpsertCellReq = match parse_body(body) { Ok(r) => r, Err(r) => return Some(r) };
        let (cid, purl, rurls, ha_s, ha_c) = (req.cell_id, req.primary_url.trim_end_matches('/').to_string(), req.replica_urls.into_iter().map(|u| u.trim_end_matches('/').to_string()).collect::<Vec<_>>(), req.ha_storage, req.ha_coordinator);
        if let Err(e) = state.directory.cas_mutate_draft(|draft| {
            if let Some(ex) = draft.cells.iter_mut().find(|c| c.cell_id == cid) {
                ex.primary_url = purl.clone();
                ex.replica_urls = rurls.iter().filter(|u| *u != &purl).cloned().collect();
                if ha_s.is_some() || ha_c.is_some() { ex.ha_storage = ha_s.clone(); ex.ha_coordinator = ha_c.clone(); }
            } else {
                draft.cells.push(PersistedCellSpec { cell_id: cid.clone(), primary_url: purl.clone(), primary_term: 0, replica_urls: rurls.iter().filter(|u| *u != &purl).cloned().collect(), ha_storage: ha_s.clone(), ha_coordinator: ha_c.clone() });
                draft.cells.sort_by(|a, b| a.cell_id.cmp(&b.cell_id));
            }
        }).await {
            return Some(json_err(StatusCode::SERVICE_UNAVAILABLE, 1205, "HY000", &e.to_string(), true));
        }
        let Some(pool) = state.directory.get_cell(&cid) else { return Some(json_err(StatusCode::INTERNAL_SERVER_ERROR, 1105, "HY000", "upserted cell missing after commit", true)); };
        if ha_s.is_some() || ha_c.is_some() { let _ = state.directory.ensure_cell_ha_watcher(cid, ha_s, ha_c).await; }
        state.directory.probe_cell(&pool).await; return Some((StatusCode::CREATED, axum::Json(pool.view())).into_response()); }
    if let Some(rest) = path.strip_prefix("/v1/router/cells/") {
        if let Some(cid) = rest.strip_suffix("/primary") && *method == Method::PUT {
            let req: SetPrimaryReq = match parse_body(body) { Ok(r) => r, Err(r) => return Some(r) };
            let (purl, term) = (req.primary_url.trim_end_matches('/').to_string(), req.term);
            let updated_opt = match state.directory.cas_mutate_draft(|draft| {
                let spec = draft.cells.iter_mut().find(|c| c.cell_id == cid)?;
                if let Some(t) = term {
                    if t < spec.primary_term || (t == spec.primary_term && spec.primary_term > 0 && spec.primary_url != purl) {
                        return Some(false);
                    }
                    spec.primary_term = t;
                }
                if spec.primary_url == purl { return Some(true); }
                let was_replica = spec.replica_urls.iter().any(|u| u == &purl);
                let old_primary = std::mem::replace(&mut spec.primary_url, purl.clone());
                spec.replica_urls.retain(|u| u != &purl);
                if was_replica && !old_primary.is_empty() && !spec.replica_urls.iter().any(|u| u == &old_primary) {
                    spec.replica_urls.push(old_primary);
                }
                Some(true)
            }).await {
                Ok(v) => v, Err(e) => return Some(json_err(StatusCode::SERVICE_UNAVAILABLE, 1205, "HY000", &e.to_string(), true)),
            };
            let Some(updated) = updated_opt else { return Some((StatusCode::NOT_FOUND, format!("cell '{cid}' not found")).into_response()); };
            let Some(pool) = state.directory.get_cell(cid) else { return Some((StatusCode::NOT_FOUND, format!("cell '{cid}' not found")).into_response()); };
            if updated { state.directory.probe_cell(&pool).await; } return Some(axum::Json(pool.view()).into_response()); }
        if let Some(cid) = rest.strip_suffix("/replicas") && matches!(*method, Method::POST | Method::DELETE) {
            let req: ReplicaUrlReq = match parse_body(body) { Ok(r) => r, Err(r) => return Some(r) };
            let (rurl, is_add) = (req.url.trim_end_matches('/').to_string(), *method == Method::POST);
            let existed_opt = match state.directory.cas_mutate_draft(|draft| {
                let spec = draft.cells.iter_mut().find(|c| c.cell_id == cid)?;
                let existed = spec.replica_urls.iter().any(|u| u == &rurl);
                if is_add {
                    if spec.primary_url != rurl && !existed { spec.replica_urls.push(rurl.clone()); }
                } else {
                    spec.replica_urls.retain(|u| u != &rurl);
                }
                Some(existed)
            }).await {
                Ok(v) => v, Err(e) => return Some(json_err(StatusCode::SERVICE_UNAVAILABLE, 1205, "HY000", &e.to_string(), true)),
            };
            let Some(existed) = existed_opt else { return Some((StatusCode::NOT_FOUND, format!("cell '{cid}' not found")).into_response()); };
            let Some(pool) = state.directory.get_cell(cid) else { return Some((StatusCode::NOT_FOUND, format!("cell '{cid}' not found")).into_response()); };
            if is_add { state.directory.probe_cell(&pool).await; }
            let resp = if is_add { serde_json::json!({ "added": !existed, "cell": pool.view() }) } else { serde_json::json!({ "removed": existed, "cell": pool.view() }) };
            return Some(axum::Json(resp).into_response()); } }
    if let Some(slug) = path.strip_prefix("/v1/router/tenants/").and_then(|r| r.strip_suffix("/cell")) && *method == Method::PUT {
        let req: BindTenantCellReq = match parse_body(body) { Ok(r) => r, Err(r) => return Some(r) }; let target_cid = req.cell_id;
        let ok = match state.directory.cas_mutate_draft(|draft| {
            if !draft.cells.iter().any(|c| c.cell_id == target_cid) { return false; }
            draft.tenant_bindings.insert(slug.to_string(), target_cid.clone());
            true
        }).await {
            Ok(b) => b, Err(e) => return Some(json_err(StatusCode::SERVICE_UNAVAILABLE, 1205, "HY000", &e.to_string(), true)), };
        if !ok { return Some((StatusCode::NOT_FOUND, format!("cell '{target_cid}' not found")).into_response()); }
        return Some(axum::Json(serde_json::json!({ "tenant": slug, "cell_id": target_cid })).into_response()); }
    Some((StatusCode::NOT_FOUND, "unknown router control route").into_response()) }
async fn handle_proxy(State(state): State<RouterState>, req: Request) -> Response { let (parts, body) = req.into_parts();
    let (path_and_query, path) = (parts.uri.path_and_query().map(|pq| pq.as_str()).unwrap_or("/"), parts.uri.path());
    if path == "/v1/health" || path == "/v1/ready" { let topo = state.directory.default_cell.snapshot();
        let primary_healthy = topo.primary.healthy.load(Ordering::Acquire);
        let healthy_replicas = topo.replicas.iter().filter(|r| r.healthy.load(Ordering::Acquire) && !r.draining.load(Ordering::Acquire)).count();
        let ready = primary_healthy || healthy_replicas > 0;
        let status_code = if path == "/v1/ready" && !ready { StatusCode::SERVICE_UNAVAILABLE } else { StatusCode::OK };
        return (status_code, axum::Json(serde_json::json!({
            "status": if ready { "ok" } else { "degraded" }, "role": NodeRole::Router, "primary_url": topo.primary.url, "primary_healthy": primary_healthy,
            "primary_lsn": topo.primary.visible_lsn.load(Ordering::Acquire),
            "healthy_replicas": healthy_replicas,
            "total_replicas": topo.replicas.len(), "primary_routed": state.primary_routed.load(Ordering::Relaxed),
            "replica_routed": state.replica_routed.load(Ordering::Relaxed), "replica_fallbacks": state.replica_fallbacks.load(Ordering::Relaxed),
            }))).into_response(); }
    if path == "/v1/metrics" {
        let text = format!("simpledb_router_primary_requests_total {}\nsimpledb_router_replica_requests_total {}\nsimpledb_router_replica_fallbacks_total {}\n",
        state.primary_routed.load(Ordering::Relaxed), state.replica_routed.load(Ordering::Relaxed), state.replica_fallbacks.load(Ordering::Relaxed));
        return Response::builder().status(StatusCode::OK).header("content-type", "text/plain; version=0.0.4; charset=utf-8").body(Body::from(text)).unwrap();
        }
    if path == "/v1/openapi.json" { return handle_openapi_json().await; }
    if path == "/v1/docs" { return handle_docs_html().await; } let tc = TraceContext::from_headers_or_new(&parts.headers);
    let child_tp = tc.child_traceparent(); let body_bytes = match axum::body::to_bytes(body, 32 * 1024 * 1024).await {
        Ok(b) => b, Err(e) => return (StatusCode::BAD_REQUEST, format!("invalid request body: {e}")).into_response(), };
    if let Some(ctrl_resp) = handle_router_control(&state, &parts.method, path, &parts.headers, &body_bytes).await { return ctrl_resp; }
    let (tenant, is_stream) = (extract_tenant_slug(&parts.headers), path == "/v1/query/stream");
    let cell = state.directory.resolve_cell(tenant);
    let (route_to_replica, read_pref, min_lsn) = decide_routing(path, parts.uri.query(), &parts.headers, &body_bytes);
    let (resp, ambiguous_transport) = forward_to_cell(&state, &cell, &parts.method, path_and_query, path, &parts.headers, &body_bytes, tenant, &tc, &child_tp, is_stream, route_to_replica, read_pref, min_lsn).await;
    let has_idem_key = header_str(&parts.headers, "idempotency-key").is_some_and(|s| !s.is_empty());
    let idem_enforced_route = matches!(path, "/v1/query" | "/v1/execute" | "/v1/tx/batch" | "/v1/tx/commit");
    let safe_retry_on_503 = route_to_replica
        || parts.method == Method::GET
        || (!ambiguous_transport && idem_enforced_route && has_idem_key);
    let tenant_suspended = resp.status() == StatusCode::FORBIDDEN && resp.headers().get("x-db-tenant-suspended").is_some();
    let should_retry_cross_cell = (tenant_suspended && !ambiguous_transport)
        || (resp.status() == StatusCode::SERVICE_UNAVAILABLE && safe_retry_on_503);
    if should_retry_cross_cell && state.directory.has_topology_store() {
        let miss_ts = Instant::now();
        let _ = state.directory.sync_topology_if_stale(miss_ts).await;
        let new_cell = state.directory.resolve_cell(tenant);
        if new_cell.cell_id != cell.cell_id {
            return forward_to_cell(&state, &new_cell, &parts.method, path_and_query, path, &parts.headers, &body_bytes, tenant, &tc, &child_tp, is_stream, route_to_replica, read_pref, min_lsn).await.0;
        }
    }
    resp }
#[allow(clippy::too_many_arguments)]
async fn forward_to_cell(
    state: &RouterState, cell: &CellPool, method: &Method, path_and_query: &str, path: &str,
    headers: &HeaderMap, body_bytes: &Bytes, tenant: &str, tc: &TraceContext, child_tp: &str,
    is_stream: bool, route_to_replica: bool, read_pref: ReadPreference, min_lsn: Option<Lsn>,
) -> (Response, bool) {
    if route_to_replica {
        if let Some(replica) = cell.pick_replica(min_lsn) {
            match forward_request(&state.directory.client, &replica, method, path_and_query, headers, body_bytes, child_tp, &tc.trace_id, is_stream).await {
            Ok(resp) if resp.status() != StatusCode::SERVICE_UNAVAILABLE || read_pref == ReadPreference::Replica => {
            state.replica_routed.fetch_add(1, Ordering::Relaxed);
            state.otel.record_span_with(tc, "router.forward", 3, resp.status().is_success(), || vec![("db.tenant".into(), tenant.into()), ("http.route".into(), path.into()), ("simpledb.target_role".into(), "replica".into()), ("simpledb.target_url".into(), replica.url.clone())]);
            return (resp, false); }
            Err(_) if read_pref != ReadPreference::Replica => { replica.healthy.store(false, Ordering::Release); state.replica_fallbacks.fetch_add(1, Ordering::Relaxed); }
            Ok(_) if read_pref != ReadPreference::Replica => { state.replica_fallbacks.fetch_add(1, Ordering::Relaxed); }
            Ok(resp) => return (resp, false),
            Err(e) => { replica.healthy.store(false, Ordering::Release); return (json_err(StatusCode::SERVICE_UNAVAILABLE, 1205, "HY000", &format!("replica error: {e}"), true), !e.is_connect()); }
            } } else if read_pref == ReadPreference::Replica {
            return (json_err(StatusCode::SERVICE_UNAVAILABLE, 1205, "HY000", "no healthy replica available for read_preference=replica", true), false);
            } } let primary = cell.primary(); state.primary_routed.fetch_add(1, Ordering::Relaxed);
    match forward_request(&state.directory.client, &primary, method, path_and_query, headers, body_bytes, child_tp, &tc.trace_id, is_stream).await {
        Ok(resp) => {
            state.otel.record_span_with(tc, "router.forward", 3, resp.status().is_success(), || vec![("db.tenant".into(), tenant.into()), ("http.route".into(), path.into()), ("simpledb.target_role".into(), "primary".into()), ("simpledb.target_url".into(), primary.url.clone())]);
            (resp, false) } Err(e) => {
            state.otel.record_span_with(tc, "router.forward", 3, false, || vec![("db.tenant".into(), tenant.into()), ("simpledb.target_role".into(), "primary".into()), ("error".into(), e.to_string())]);
            (json_err(StatusCode::SERVICE_UNAVAILABLE, 1205, "HY000", &format!("primary error: {e}"), true), !e.is_connect()) } } }
fn extract_query_param<'a>(query: Option<&'a str>, key: &str) -> Option<&'a str> {
    query?.split('&').find_map(|pair| { let (k, v) = pair.split_once('=')?; (k == key && !v.is_empty()).then_some(v) }) }
pub fn decide_routing(path: &str, query: Option<&str>, headers: &HeaderMap, body: &Bytes) -> (bool, ReadPreference, Option<Lsn>) {
    if !matches!(path, "/v1/query" | "/v1/query/stream" | "/v1/query/batch" | "/v1/schema") || headers.contains_key("x-db-session-id") || header_str(headers, HDR_TX_ID).is_some_and(|s| !s.is_empty()) {
        return (false, ReadPreference::Primary, None); }
    let read_pref = header_str(headers, HDR_READ_PREFERENCE).map(|s| match s.to_ascii_lowercase().as_str() {
        "primary" => ReadPreference::Primary, "replica" => ReadPreference::Replica, "replica_prefer" => ReadPreference::ReplicaPrefer, _ => ReadPreference::Auto,
        }).unwrap_or(ReadPreference::Auto);
    let (min_lsn_hdr, as_of_hdr) = (extract_u64_header(headers, HDR_MIN_LSN), extract_u64_header(headers, HDR_AS_OF_LSN));
    if read_pref == ReadPreference::Primary { return (false, read_pref, min_lsn_hdr); }
    if path == "/v1/schema" { if extract_query_param(query, "tx_id").is_some() { return (false, ReadPreference::Primary, None); }
        return (true, read_pref, [min_lsn_hdr, extract_query_param(query, "min_lsn").and_then(|v| v.parse().ok()), as_of_hdr, extract_query_param(query, "as_of_lsn").and_then(|v| v.parse().ok())].into_iter().flatten().max());
        }
    let ro_hdr = matches!(path, "/v1/query" | "/v1/query/stream") && header_str(headers, HDR_READONLY).is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
    if let Ok(peek) = serde_json::from_slice::<RoutingPeek<'_>>(body) {
        if peek.tx_id.as_deref().is_some_and(|s| !s.is_empty()) { return (false, ReadPreference::Primary, None); }
        let min_lsn = [min_lsn_hdr, peek.min_lsn, as_of_hdr, peek.as_of_lsn].into_iter().flatten().max();
        if path == "/v1/query/batch" {
            return (peek.queries.as_ref().is_some_and(|qs| !qs.is_empty() && qs.iter().all(|q| q.sql.as_deref().is_some_and(|s| classify_sql(s) == StatementKind::ReadOnly))), read_pref, min_lsn);
        }
        if let Some(sql) = peek.sql.as_deref() {
            return (classify_sql(sql) == StatementKind::ReadOnly, read_pref, min_lsn);
        }
        if ro_hdr { return (true, read_pref, min_lsn); }
    }
    (false, ReadPreference::Primary, min_lsn_hdr) }
enum ForwardError { Reqwest(reqwest::Error), HeaderTimeout }
impl ForwardError {
    fn is_connect(&self) -> bool { matches!(self, Self::Reqwest(e) if e.is_connect()) }
}
impl std::fmt::Display for ForwardError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Reqwest(e) => write!(f, "{e}"),
            Self::HeaderTimeout => write!(f, "upstream streaming response header timed out"),
        }
    }
}
#[allow(clippy::too_many_arguments)] async fn forward_request(
client: &reqwest::Client, target: &NodeTarget, method: &Method, path_and_query: &str,
headers: &HeaderMap, body: &Bytes, child_traceparent: &str, trace_id: &str, stream_body: bool, ) -> Result<Response, ForwardError> {
    let start = Instant::now();
    let mut rb = client.request(reqwest::Method::from_bytes(method.as_str().as_bytes()).unwrap_or(reqwest::Method::POST), format!("{}{}", target.url, path_and_query)).body(body.clone());
    if !stream_body { rb = rb.timeout(Duration::from_secs(60)); } for (k, v) in headers {
        if !matches!(k.as_str(), "host" | "content-length" | "content-encoding" | "connection" | "transfer-encoding" | "accept-encoding" | "traceparent") && let Ok(val) = v.to_str() {
            rb = rb.header(k.as_str(), val); } }
    let send_fut = rb.header(HDR_TRACEPARENT, child_traceparent).send();
    let upstream = if stream_body {
        tokio::time::timeout(Duration::from_secs(60), send_fut).await.map_err(|_| ForwardError::HeaderTimeout)?.map_err(ForwardError::Reqwest)?
    } else {
        send_fut.await.map_err(ForwardError::Reqwest)?
    };
    target.observe_latency_us(start.elapsed().as_micros() as u64);
    let (mut builder, mut has_trace_hdr) = (Response::builder().status(StatusCode::from_u16(upstream.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY)), false);
    for (k, v) in upstream.headers() { let name = k.as_str();
        if matches!(name, "transfer-encoding" | "connection" | "content-length" | "content-encoding") { continue; }
        if name == "x-db-lsn" && let Ok(s) = v.to_str() && let Ok(lsn) = s.parse() { target.observe_lsn(lsn); }
        if name == HDR_TRACE_ID { has_trace_hdr = true; }
        if let Ok(hv) = HeaderValue::from_bytes(v.as_bytes()) { builder = builder.header(name, hv); } }
    if !has_trace_hdr && let Ok(hv) = HeaderValue::from_str(trace_id) { builder = builder.header(HDR_TRACE_ID, hv); }
    Ok(builder.header("x-db-routed-via", "simpledb-router").body(Body::from_stream(upstream.bytes_stream())).unwrap()) }
