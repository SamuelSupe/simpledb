use std::borrow::Cow;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::any;
use bytes::Bytes;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use simpledb_common::config::{ClientTlsConfig, CoordinatorConfig, ObjectStoreConfig, OtelConfig, TlsConfig};
use simpledb_common::{DbError, DbResult, Lsn, NodeRole, ReadPreference};
use simpledb_server::openapi::{handle_docs_html, handle_openapi_json};
use simpledb_server::otel::{HDR_TRACE_ID, HDR_TRACEPARENT, OtelTracer, TraceContext};
use simpledb_server::protocol::{
    HDR_AS_OF_LSN, HDR_MIN_LSN, HDR_READ_PREFERENCE, HDR_TX_ID, extract_bearer_token,
    extract_tenant_slug, extract_u64_header, header_str,
};
use simpledb_server::server::const_time_eq;
use simpledb_server::tls::{build_http_client, build_tls_acceptor, serve_axum_with_optional_tls};
use simpledb_sql::{StatementKind, classify_sql};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tower_http::cors::CorsLayer;

use crate::pool::{CellPool, NodeTarget, RouterDirectory};

#[derive(Deserialize)]
struct BatchItemPeek<'a> { #[serde(default, borrow)] sql: Option<Cow<'a, str>> }

#[derive(Deserialize)]
struct RoutingPeek<'a> {
    #[serde(default, borrow)] sql: Option<Cow<'a, str>>,
    #[serde(default)] tx_id: Option<&'a str>,
    #[serde(default)] min_lsn: Option<u64>,
    #[serde(default)] as_of_lsn: Option<u64>,
    #[serde(default, borrow)] queries: Option<Vec<BatchItemPeek<'a>>>,
}

#[derive(Debug, Clone, Default)]
pub struct RouterOptions {
    pub tls: Option<TlsConfig>,
    pub upstream_tls: Option<ClientTlsConfig>,
    pub admin_token: Option<String>,
    /// Optional shared object store for automatic leader discovery from `leader/lease.json` (backward-compatible default).
    pub ha_storage: Option<ObjectStoreConfig>,
    /// Optional pluggable HA coordinator (ObjectStore or Etcd Watch). Takes precedence over `ha_storage` when set.
    pub ha_coordinator: Option<CoordinatorConfig>,
    pub default_cell_id: Option<String>,
    pub otel: Option<OtelConfig>,
}

#[derive(Clone)]
pub struct RouterState {
    pub directory: Arc<RouterDirectory>,
    pub admin_token: Option<String>,
    pub otel: OtelTracer,
    pub primary_routed: Arc<AtomicU64>,
    pub replica_routed: Arc<AtomicU64>,
    pub replica_fallbacks: Arc<AtomicU64>,
}

pub struct RunningRouter {
    pub addr: SocketAddr,
    pub tls_enabled: bool,
    pub state: RouterState,
    shutdown_tx: watch::Sender<bool>,
    join_handle: tokio::task::JoinHandle<()>,
    bg_handles: Vec<tokio::task::JoinHandle<()>>,
}

impl RunningRouter {
    pub fn url(&self) -> String { format!("{}://{}", if self.tls_enabled { "https" } else { "http" }, self.addr) }
    pub async fn shutdown(self) {
        let _ = self.shutdown_tx.send(true);
        let mut h = self.join_handle;
        if tokio::time::timeout(Duration::from_millis(300), &mut h).await.is_err() { h.abort(); }
        // INV-GA-24: Flush & drain OTel/background workers cleanly on router shutdown.
        for mut bh in self.bg_handles {
            if tokio::time::timeout(Duration::from_secs(2), &mut bh).await.is_err() { bh.abort(); }
        }
    }
}

pub async fn start_router_node(listen: SocketAddr, primary_url: String, replica_urls: Vec<String>) -> DbResult<RunningRouter> {
    start_router_node_with_options(listen, primary_url, replica_urls, RouterOptions::default()).await
}

pub async fn start_router_node_with_tls(listen: SocketAddr, primary_url: String, replica_urls: Vec<String>, tls: Option<TlsConfig>, upstream_tls: Option<ClientTlsConfig>) -> DbResult<RunningRouter> {
    start_router_node_with_options(listen, primary_url, replica_urls, RouterOptions { tls, upstream_tls, ..RouterOptions::default() }).await
}

pub async fn start_router_node_with_options(listen: SocketAddr, primary_url: String, replica_urls: Vec<String>, opts: RouterOptions) -> DbResult<RunningRouter> {
    let tls_acceptor = opts.tls.as_ref().map(build_tls_acceptor).transpose()?;
    let tls_enabled = tls_acceptor.is_some();
    let (tx, rx) = watch::channel(false);
    let directory = RouterDirectory::new_with_tls_and_shutdown(
        CellPool::new(opts.default_cell_id.unwrap_or_else(|| "default".into()), primary_url, replica_urls),
        opts.upstream_tls.as_ref(), rx.clone(),
    )?;
    let mut bg_handles = Vec::new();
    let otel = match opts.otel {
        Some(cfg) => {
            let (t, h) = OtelTracer::spawn_with_handle(cfg, build_http_client(None, 4, 5)?, rx.clone());
            if let Some(h) = h { bg_handles.push(h); }
            t
        }
        None => OtelTracer::disabled("simpledb-router"),
    };
    let state = RouterState {
        directory, admin_token: opts.admin_token, otel,
        primary_routed: Arc::new(AtomicU64::new(0)), replica_routed: Arc::new(AtomicU64::new(0)), replica_fallbacks: Arc::new(AtomicU64::new(0)),
    };
    let app = Router::new().fallback(any(handle_proxy)).layer(CorsLayer::permissive()).with_state(state.clone());
    let listener = TcpListener::bind(listen).await.map_err(|e| DbError::Internal(format!("router bind {listen}: {e}")))?;
    let addr = listener.local_addr().map_err(|e| DbError::Internal(format!("router local_addr: {e}")))?;
    if opts.ha_coordinator.is_some() || opts.ha_storage.is_some() {
        let coord_cfg = opts.ha_coordinator.unwrap_or(CoordinatorConfig::ObjectStore);
        match simpledb_storage::build_lease_backend(&coord_cfg, opts.ha_storage.as_ref()).await {
            Ok(backend) => {
                if let Ok(mut lease_rx) = backend.watch_published_lease(rx.clone()).await {
                    let (dir, mut s_rx) = (state.directory.clone(), rx.clone());
                    bg_handles.push(tokio::spawn(async move {
                        let mut last_term = 0u64;
                        let mut apply_if_newer = |lease: Option<simpledb_storage::LeaseRecord>| -> Option<String> {
                            let l = lease?;
                            if l.term > last_term {
                                last_term = l.term;
                                if dir.default_cell.primary().url != l.advertise_url.trim_end_matches('/') {
                                    tracing::info!("Router HA watcher detected new leader (term={}): {}", l.term, l.advertise_url);
                                    return Some(l.advertise_url);
                                }
                            }
                            None
                        };
                        let init = lease_rx.borrow().clone();
                        if let Some(l) = init && dir.default_cell.set_primary_with_term(l.advertise_url.clone(), Some(l.term)) {
                            let _ = apply_if_newer(Some(l));
                            dir.probe_cell(&dir.default_cell).await;
                        }
                        loop {
                            tokio::select! {
                                res = s_rx.changed() => { if res.is_err() || *s_rx.borrow() { break; } }
                                res = lease_rx.changed() => {
                                    if res.is_err() { break; }
                                    let cur = lease_rx.borrow().clone();
                                    if let Some(ref l) = cur && let Some(url) = apply_if_newer(cur.clone())
                                        && dir.default_cell.set_primary_with_term(url, Some(l.term))
                                    {
                                        dir.probe_cell(&dir.default_cell).await;
                                    }
                                }
                            }
                        }
                    }));
                }
            }
            Err(e) => tracing::warn!("Router HA coordinator init failed: {e}"),
        }
    }
    let join_handle = tokio::spawn(serve_axum_with_optional_tls(listener, app, tls_acceptor, rx));
    Ok(RunningRouter { addr, tls_enabled, state, shutdown_tx: tx, join_handle, bg_handles })
}

fn json_err(status: StatusCode, code: u16, sql_state: &str, msg: &str, retryable: bool) -> Response {
    (status, axum::Json(serde_json::json!({ "error": { "code": code, "sql_state": sql_state, "message": msg, "retryable": retryable } }))).into_response()
}
fn parse_body<T: DeserializeOwned>(body: &Bytes) -> Result<T, Response> {
    serde_json::from_slice(body).map_err(|e| (StatusCode::BAD_REQUEST, format!("invalid body: {e}")).into_response())
}

#[derive(Deserialize)] struct UpsertCellReq { cell_id: String, primary_url: String, #[serde(default)] replica_urls: Vec<String> }
#[derive(Deserialize)] struct SetPrimaryReq { primary_url: String, #[serde(default)] term: Option<u64> }
#[derive(Deserialize)] struct ReplicaUrlReq { url: String }
#[derive(Deserialize)] struct BindTenantCellReq { cell_id: String }

async fn handle_router_control(state: &RouterState, method: &Method, path: &str, headers: &HeaderMap, body: &Bytes) -> Option<Response> {
    if !path.starts_with("/v1/router/") { return None; }
    if let Some(expected) = &state.admin_token && !extract_bearer_token(headers).is_some_and(|g| const_time_eq(g.as_bytes(), expected.as_bytes())) {
        return Some(json_err(StatusCode::UNAUTHORIZED, 1045, "28000", "invalid or missing router admin token", false));
    }
    if path == "/v1/router/topology" && *method == Method::GET { return Some(axum::Json(state.directory.topology_view()).into_response()); }
    if path == "/v1/router/cells" && *method == Method::POST {
        let req: UpsertCellReq = match parse_body(body) { Ok(r) => r, Err(r) => return Some(r) };
        let pool = state.directory.upsert_cell(req.cell_id, req.primary_url, req.replica_urls);
        state.directory.probe_cell(&pool).await;
        return Some((StatusCode::CREATED, axum::Json(pool.view())).into_response());
    }
    if let Some(rest) = path.strip_prefix("/v1/router/cells/") {
        if let Some(cid) = rest.strip_suffix("/primary") && *method == Method::PUT {
            let req: SetPrimaryReq = match parse_body(body) { Ok(r) => r, Err(r) => return Some(r) };
            let Some(pool) = state.directory.get_cell(cid) else { return Some((StatusCode::NOT_FOUND, format!("cell '{cid}' not found")).into_response()); };
            if pool.set_primary_with_term(req.primary_url, req.term) {
                state.directory.probe_cell(&pool).await;
            }
            return Some(axum::Json(pool.view()).into_response());
        }
        if let Some(cid) = rest.strip_suffix("/replicas") {
            let Some(pool) = state.directory.get_cell(cid) else { return Some((StatusCode::NOT_FOUND, format!("cell '{cid}' not found")).into_response()); };
            let req: ReplicaUrlReq = match parse_body(body) { Ok(r) => r, Err(r) => return Some(r) };
            if *method == Method::POST {
                let added = pool.add_replica(req.url);
                state.directory.probe_cell(&pool).await;
                return Some(axum::Json(serde_json::json!({ "added": added, "cell": pool.view() })).into_response());
            }
            if *method == Method::DELETE {
                return Some(axum::Json(serde_json::json!({ "removed": pool.remove_replica(&req.url), "cell": pool.view() })).into_response());
            }
        }
    }
    if let Some(slug) = path.strip_prefix("/v1/router/tenants/").and_then(|r| r.strip_suffix("/cell")) && *method == Method::PUT {
        let req: BindTenantCellReq = match parse_body(body) { Ok(r) => r, Err(r) => return Some(r) };
        if !state.directory.bind_tenant_to_cell(slug.into(), req.cell_id.clone()) {
            return Some((StatusCode::NOT_FOUND, format!("cell '{}' not found", req.cell_id)).into_response());
        }
        return Some(axum::Json(serde_json::json!({ "tenant": slug, "cell_id": req.cell_id })).into_response());
    }
    Some((StatusCode::NOT_FOUND, "unknown router control route").into_response())
}

async fn handle_proxy(State(state): State<RouterState>, req: Request) -> Response {
    let (parts, body) = req.into_parts();
    let path_and_query = parts.uri.path_and_query().map(|pq| pq.as_str()).unwrap_or("/");
    let path = parts.uri.path();
    if path == "/v1/health" || path == "/v1/ready" {
        let topo = state.directory.default_cell.snapshot();
        return axum::Json(serde_json::json!({
            "status": "ok", "role": NodeRole::Router,
            "primary_url": topo.primary.url, "primary_healthy": topo.primary.healthy.load(Ordering::Acquire),
            "primary_lsn": topo.primary.visible_lsn.load(Ordering::Acquire),
            "healthy_replicas": topo.replicas.iter().filter(|r| r.healthy.load(Ordering::Acquire) && !r.draining.load(Ordering::Acquire)).count(),
            "total_replicas": topo.replicas.len(),
            "primary_routed": state.primary_routed.load(Ordering::Relaxed),
            "replica_routed": state.replica_routed.load(Ordering::Relaxed),
            "replica_fallbacks": state.replica_fallbacks.load(Ordering::Relaxed),
        })).into_response();
    }
    if path == "/v1/metrics" {
        let text = format!(
            "simpledb_router_primary_requests_total {}\nsimpledb_router_replica_requests_total {}\nsimpledb_router_replica_fallbacks_total {}\n",
            state.primary_routed.load(Ordering::Relaxed), state.replica_routed.load(Ordering::Relaxed), state.replica_fallbacks.load(Ordering::Relaxed),
        );
        return Response::builder().status(StatusCode::OK).header("content-type", "text/plain; version=0.0.4; charset=utf-8").body(Body::from(text)).unwrap();
    }
    if path == "/v1/openapi.json" { return handle_openapi_json().await; }
    if path == "/v1/docs" { return handle_docs_html().await; }

    let tc = TraceContext::from_headers_or_new(&parts.headers);
    let child_tp = tc.child_traceparent();
    let body_bytes = match axum::body::to_bytes(body, 32 * 1024 * 1024).await {
        Ok(b) => b, Err(e) => return (StatusCode::BAD_REQUEST, format!("invalid request body: {e}")).into_response(),
    };
    if let Some(ctrl_resp) = handle_router_control(&state, &parts.method, path, &parts.headers, &body_bytes).await { return ctrl_resp; }

    let tenant = extract_tenant_slug(&parts.headers);
    let cell = state.directory.resolve_cell(tenant);
    let (route_to_replica, read_pref, min_lsn) = decide_routing(path, &parts.headers, &body_bytes);
    let is_stream = path == "/v1/query/stream";

    if route_to_replica {
        if let Some(replica) = cell.pick_replica(min_lsn) {
            match forward_request(&state.directory.client, &replica, &parts.method, path_and_query, &parts.headers, &body_bytes, &child_tp, &tc.trace_id, is_stream).await {
                Ok(resp) if resp.status() != StatusCode::SERVICE_UNAVAILABLE || read_pref == ReadPreference::Replica => {
                    state.replica_routed.fetch_add(1, Ordering::Relaxed);
                    state.otel.record_span_with(&tc, "router.forward", 3, resp.status().is_success(), || vec![
                        ("db.tenant".into(), tenant.into()), ("http.route".into(), path.into()),
                        ("simpledb.target_role".into(), "replica".into()), ("simpledb.target_url".into(), replica.url.clone()),
                    ]);
                    return resp;
                }
                _ if read_pref != ReadPreference::Replica => { state.replica_fallbacks.fetch_add(1, Ordering::Relaxed); }
                Ok(resp) => return resp,
                Err(e) => return (StatusCode::BAD_GATEWAY, format!("replica error: {e}")).into_response(),
            }
        } else if read_pref == ReadPreference::Replica {
            return json_err(StatusCode::SERVICE_UNAVAILABLE, 1205, "HY000", "no healthy replica available for read_preference=replica", true);
        }
    }

    let primary = cell.primary();
    state.primary_routed.fetch_add(1, Ordering::Relaxed);
    match forward_request(&state.directory.client, &primary, &parts.method, path_and_query, &parts.headers, &body_bytes, &child_tp, &tc.trace_id, is_stream).await {
        Ok(resp) => {
            state.otel.record_span_with(&tc, "router.forward", 3, resp.status().is_success(), || vec![
                ("db.tenant".into(), tenant.into()), ("http.route".into(), path.into()),
                ("simpledb.target_role".into(), "primary".into()), ("simpledb.target_url".into(), primary.url.clone()),
            ]);
            resp
        }
        Err(e) => {
            state.otel.record_span_with(&tc, "router.forward", 3, false, || vec![
                ("db.tenant".into(), tenant.into()), ("simpledb.target_role".into(), "primary".into()), ("error".into(), e.to_string()),
            ]);
            (StatusCode::BAD_GATEWAY, format!("primary error: {e}")).into_response()
        }
    }
}

fn decide_routing(path: &str, headers: &HeaderMap, body: &Bytes) -> (bool, ReadPreference, Option<Lsn>) {
    if !matches!(path, "/v1/query" | "/v1/query/stream" | "/v1/query/batch") || header_str(headers, HDR_TX_ID).is_some_and(|s| !s.is_empty()) {
        return (false, ReadPreference::Primary, None);
    }
    let read_pref = header_str(headers, HDR_READ_PREFERENCE).map(|s| match s.to_ascii_lowercase().as_str() {
        "primary" => ReadPreference::Primary, "replica" => ReadPreference::Replica,
        "replica_prefer" => ReadPreference::ReplicaPrefer, _ => ReadPreference::Auto,
    }).unwrap_or(ReadPreference::Auto);
    let min_lsn_hdr = extract_u64_header(headers, HDR_MIN_LSN);
    let as_of_hdr = extract_u64_header(headers, HDR_AS_OF_LSN);
    if read_pref == ReadPreference::Primary { return (false, read_pref, min_lsn_hdr); }

    if let Ok(peek) = serde_json::from_slice::<RoutingPeek<'_>>(body) {
        if peek.tx_id.is_some_and(|s| !s.is_empty()) { return (false, ReadPreference::Primary, None); }
        // INV-GA-23: Replica must also be caught up to at least `as_of_lsn` for time-travel reads!
        let min_lsn = [min_lsn_hdr, peek.min_lsn, as_of_hdr, peek.as_of_lsn].into_iter().flatten().max();
        if path == "/v1/query/batch" {
            let all_ro = peek.queries.as_ref().is_some_and(|qs| !qs.is_empty() && qs.iter().all(|q| q.sql.as_deref().is_some_and(|s| classify_sql(s) == StatementKind::ReadOnly)));
            return (all_ro, read_pref, min_lsn);
        }
        if let Some(sql) = peek.sql.as_deref() { return (classify_sql(sql) == StatementKind::ReadOnly, read_pref, min_lsn); }
    }
    (false, ReadPreference::Primary, min_lsn_hdr)
}

#[allow(clippy::too_many_arguments)]
async fn forward_request(
    client: &reqwest::Client, target: &NodeTarget, method: &Method, path_and_query: &str,
    headers: &HeaderMap, body: &Bytes, child_traceparent: &str, trace_id: &str, stream_body: bool,
) -> Result<Response, reqwest::Error> {
    let start = Instant::now();
    let req_method = reqwest::Method::from_bytes(method.as_str().as_bytes()).unwrap_or(reqwest::Method::POST);
    let mut rb = client.request(req_method, format!("{}{}", target.url, path_and_query)).body(body.clone());
    if !stream_body { rb = rb.timeout(Duration::from_secs(60)); }
    for (k, v) in headers {
        if !matches!(k.as_str(), "host" | "content-length" | "connection" | "transfer-encoding" | "accept-encoding" | "traceparent")
            && let Ok(val) = v.to_str()
        {
            rb = rb.header(k.as_str(), val);
        }
    }
    let upstream = rb.header(HDR_TRACEPARENT, child_traceparent).send().await?;
    target.observe_latency_us(start.elapsed().as_micros() as u64);

    let mut builder = Response::builder().status(StatusCode::from_u16(upstream.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY));
    let mut has_trace_hdr = false;
    for (k, v) in upstream.headers() {
        let name = k.as_str();
        if matches!(name, "transfer-encoding" | "connection" | "content-length" | "content-encoding") { continue; }
        if name == "x-db-lsn" && let Ok(s) = v.to_str() && let Ok(lsn) = s.parse() { target.observe_lsn(lsn); }
        if name == HDR_TRACE_ID { has_trace_hdr = true; }
        if let Ok(hv) = HeaderValue::from_bytes(v.as_bytes()) { builder = builder.header(name, hv); }
    }
    if !has_trace_hdr && let Ok(hv) = HeaderValue::from_str(trace_id) { builder = builder.header(HDR_TRACE_ID, hv); }
    builder = builder.header("x-db-routed-via", "simpledb-router");
    if stream_body { Ok(builder.body(Body::from_stream(upstream.bytes_stream())).unwrap()) }
    else { Ok(builder.body(Body::from(upstream.bytes().await?)).unwrap()) }
}
