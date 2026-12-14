use crate::dist_txn::{DistributedRuntime, GLOBAL_TX_PREFIX};
use crate::pool::{CellPool, NodeTarget, PersistedCellSpec, RouterDirectory};
use axum::Router;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get};
use bytes::Bytes;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use simpledb_catalog::{
    EtcdGlobalCatalog, GlobalCatalogCache, GlobalCatalogStore, MemoryGlobalCatalog,
};
use simpledb_common::config::{
    ClientTlsConfig, CoordinatorConfig, DistributedConfig, ObjectStoreConfig, OtelConfig,
    TlsConfig, TsoMode,
};
use simpledb_common::{DbError, DbResult, IsolationLevel, Lsn, NodeRole, ReadPreference};
use simpledb_server::openapi::{handle_docs_html, handle_openapi_json};
use simpledb_server::otel::{HDR_TRACE_ID, HDR_TRACEPARENT, OtelTracer, TraceContext};
use simpledb_server::protocol::{
    ApiError, BatchTxRequest, BeginTxRequest, CommitTxRequest, HDR_AS_OF_LSN, HDR_MIN_LSN,
    HDR_READ_PREFERENCE, HDR_READONLY, HDR_TIMEOUT_MS, HDR_TX_ID, QueryRequest, RollbackTxRequest,
    RollbackTxResponse, attach_db_headers, encode_query_response_json, extract_bearer_token,
    extract_database, extract_tenant_slug, extract_u64_header, header_str,
};
use simpledb_server::server::const_time_eq;
use simpledb_server::tls::{build_http_client, build_tls_acceptor, serve_axum_with_optional_tls};
use simpledb_server::ui::{handle_ui_index, handle_ui_wildcard};
use simpledb_sql::{StatementKind, classify_sql};
use simpledb_tso::{
    EtcdTsoBackend, MemoryTsoBackend, TsoAdvanceRequest, TsoAllocRequest, TsoAllocResponse,
    TsoBatchClient, TsoServer,
};
use std::borrow::Cow;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tower_http::compression::CompressionLayer;
use tower_http::compression::predicate::SizeAbove;
use tower_http::cors::CorsLayer;
#[derive(Deserialize)]
struct BatchItemPeek<'a> {
    #[serde(default, borrow)]
    sql: Option<Cow<'a, str>>,
}
#[derive(Deserialize)]
struct RoutingPeek<'a> {
    #[serde(default, borrow)]
    sql: Option<Cow<'a, str>>,
    #[serde(default, borrow)]
    tx_id: Option<Cow<'a, str>>,
    #[serde(default)]
    min_lsn: Option<u64>,
    #[serde(default)]
    as_of_lsn: Option<u64>,
    #[serde(default, borrow)]
    queries: Option<Vec<BatchItemPeek<'a>>>,
}
#[derive(Debug, Clone, Default)]
pub struct RouterOptions {
    pub tls: Option<TlsConfig>,
    pub upstream_tls: Option<ClientTlsConfig>,
    pub admin_token: Option<String>,
    pub auth_enabled: bool,
    pub ha_storage: Option<ObjectStoreConfig>,
    pub ha_coordinator: Option<CoordinatorConfig>,
    pub topology_storage: Option<ObjectStoreConfig>,
    pub default_cell_id: Option<String>,
    pub otel: Option<OtelConfig>,
    pub distributed: Option<DistributedConfig>,
}
#[derive(Clone)]
pub struct RouterState {
    pub directory: Arc<RouterDirectory>,
    pub admin_token: Option<String>,
    pub auth_enabled: bool,
    pub otel: OtelTracer,
    pub primary_routed: Arc<AtomicU64>,
    pub replica_routed: Arc<AtomicU64>,
    pub replica_fallbacks: Arc<AtomicU64>,
    pub dist: Option<Arc<DistributedRuntime>>,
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
    pub fn url(&self) -> String {
        format!(
            "{}://{}",
            if self.tls_enabled { "https" } else { "http" },
            self.addr
        )
    }
    pub async fn shutdown(self) {
        if let Some(ref d) = self.state.dist {
            d.shutdown();
        }
        let _ = self.shutdown_tx.send(true);
        let drain_ms = std::env::var("SIMPLEDB_SHUTDOWN_DRAIN_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(300);
        let mut h = self.join_handle;
        if tokio::time::timeout(Duration::from_millis(drain_ms), &mut h)
            .await
            .is_err()
        {
            h.abort();
        }
        for mut bh in self.bg_handles {
            if tokio::time::timeout(Duration::from_secs(2), &mut bh)
                .await
                .is_err()
            {
                bh.abort();
            }
        }
    }
}
pub async fn start_router_node(
    listen: SocketAddr,
    primary_url: String,
    replica_urls: Vec<String>,
) -> DbResult<RunningRouter> {
    start_router_node_with_options(listen, primary_url, replica_urls, RouterOptions::default())
        .await
}
pub async fn start_router_node_with_tls(
    listen: SocketAddr,
    primary_url: String,
    replica_urls: Vec<String>,
    tls: Option<TlsConfig>,
    upstream_tls: Option<ClientTlsConfig>,
) -> DbResult<RunningRouter> {
    start_router_node_with_options(
        listen,
        primary_url,
        replica_urls,
        RouterOptions {
            tls,
            upstream_tls,
            ..RouterOptions::default()
        },
    )
    .await
}
pub async fn start_router_node_with_options(
    listen: SocketAddr,
    primary_url: String,
    replica_urls: Vec<String>,
    opts: RouterOptions,
) -> DbResult<RunningRouter> {
    let tls_acceptor = opts.tls.as_ref().map(build_tls_acceptor).transpose()?;
    let (tls_enabled, (tx, rx), mut bg_handles) =
        (tls_acceptor.is_some(), watch::channel(false), Vec::new());
    let directory = RouterDirectory::new_with_tls_and_shutdown(
        CellPool::new(
            opts.default_cell_id.unwrap_or_else(|| "default".into()),
            primary_url,
            replica_urls,
        ),
        opts.upstream_tls.as_ref(),
        rx.clone(),
    )?;
    let otel = match opts.otel {
        Some(cfg) => {
            let (t, h) =
                OtelTracer::spawn_with_handle(cfg, build_http_client(None, 4, 5)?, rx.clone());
            if let Some(h) = h {
                bg_handles.push(h);
            }
            t
        }
        None => OtelTracer::disabled("simpledb-router"),
    };
    let listener = TcpListener::bind(listen)
        .await
        .map_err(|e| DbError::Internal(format!("router bind {listen}: {e}")))?;
    let addr = listener
        .local_addr()
        .map_err(|e| DbError::Internal(format!("router local_addr: {e}")))?;
    let bound_url = format!("{}://{addr}", if tls_enabled { "https" } else { "http" });

    let dist = if let Some(dcfg) = opts.distributed.clone().filter(|d| d.enabled) {
        let rpc_client = build_http_client(opts.upstream_tls.as_ref(), 30, 3)?;
        let cat_store: Arc<dyn GlobalCatalogStore> = match &opts.ha_coordinator {
            // R2-SEC-5: Fail closed when etcd is explicitly configured (prevent silent split-brain!).
            Some(CoordinatorConfig::Etcd(ecfg)) => EtcdGlobalCatalog::connect(ecfg).await?,
            _ => MemoryGlobalCatalog::new(),
        };
        let cat_cache = GlobalCatalogCache::new(cat_store);
        let _ = cat_cache.refresh().await;

        let tso_client = match &dcfg.tso_mode {
            TsoMode::Remote { endpoints } if !endpoints.is_empty() => TsoBatchClient::from_remote(
                rpc_client.clone(),
                endpoints[0].clone(),
                dcfg.internal_auth_token
                    .clone()
                    .or_else(|| opts.admin_token.clone()),
                dcfg.tso_batch_wait_us,
            ),
            _ => {
                // Embedded TSO Leader: fail closed if etcd is explicitly configured and unavailable.
                match &opts.ha_coordinator {
                    Some(CoordinatorConfig::Etcd(ecfg)) => {
                        match EtcdTsoBackend::connect(ecfg, &bound_url, 6).await {
                            Ok(backend) => {
                                let srv = TsoServer::start(backend, dcfg.tso_window_ms).await?;
                                TsoBatchClient::from_local(srv, dcfg.tso_batch_wait_us)
                            }
                            Err(claim_err) => {
                                if let Some(leader_url) =
                                    EtcdTsoBackend::read_leader_url(ecfg).await?
                                {
                                    TsoBatchClient::from_remote(
                                        rpc_client.clone(),
                                        leader_url,
                                        dcfg.internal_auth_token
                                            .clone()
                                            .or_else(|| opts.admin_token.clone()),
                                        dcfg.tso_batch_wait_us,
                                    )
                                } else {
                                    return Err(claim_err);
                                }
                            }
                        }
                    }
                    _ => {
                        let srv =
                            TsoServer::start(MemoryTsoBackend::new(0), dcfg.tso_window_ms).await?;
                        TsoBatchClient::from_local(srv, dcfg.tso_batch_wait_us)
                    }
                }
            }
        };

        let tok = dcfg
            .internal_auth_token
            .clone()
            .or_else(|| opts.admin_token.clone());
        Some(DistributedRuntime::new(
            dcfg,
            directory.clone(),
            cat_cache,
            tso_client,
            rpc_client,
            tok,
        ))
    } else {
        None
    };

    let state = RouterState {
        directory,
        admin_token: opts.admin_token,
        auth_enabled: opts.auth_enabled,
        otel,
        primary_routed: Arc::new(AtomicU64::new(0)),
        replica_routed: Arc::new(AtomicU64::new(0)),
        replica_fallbacks: Arc::new(AtomicU64::new(0)),
        dist,
    };
    let ui_routes = Router::new()
        .route("/ui", get(handle_ui_index))
        .route("/ui/", get(handle_ui_index))
        .route("/ui/{*path}", get(handle_ui_wildcard))
        .layer(CompressionLayer::new().compress_when(SizeAbove::new(1024)));
    let app = Router::new()
        .merge(ui_routes)
        .fallback(any(handle_proxy))
        .layer(tower_http::decompression::RequestDecompressionLayer::new())
        .layer(CorsLayer::permissive())
        .with_state(state.clone());
    if let Some(ref topo_cfg) = opts.topology_storage {
        match simpledb_storage::ObjectStoreClient::new(topo_cfg) {
            Ok(store) => {
                state.directory.set_topology_store(store);
                let _ = state.directory.sync_topology_from_store().await;
                let (sync_dir, mut sync_rx) = (state.directory.clone(), rx.clone());
                bg_handles.push(tokio::spawn(async move {
                    let mut ticker = tokio::time::interval_at(tokio::time::Instant::now() + Duration::from_secs(2), Duration::from_secs(2));
                    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                    loop { tokio::select! { r = sync_rx.changed() => if r.is_err() || *sync_rx.borrow() { break; }, _ = ticker.tick() => { let _ = sync_dir.sync_topology_from_store().await; } } } }));
            }
            Err(e) => tracing::warn!("Router topology_storage init failed: {e}"),
        }
    }
    if opts.ha_coordinator.is_some() || opts.ha_storage.is_some() {
        let def_cid = state.directory.default_cell.cell_id.clone();
        if let Some(jh) = state
            .directory
            .ensure_cell_ha_watcher(def_cid, opts.ha_storage, opts.ha_coordinator)
            .await
        {
            bg_handles.push(jh);
        }
    }
    let join_handle = tokio::spawn(serve_axum_with_optional_tls(
        listener,
        app,
        tls_acceptor,
        rx,
    ));
    Ok(RunningRouter {
        addr,
        tls_enabled,
        state,
        shutdown_tx: tx,
        join_handle,
        bg_handles,
    })
}
fn json_err(
    status: StatusCode,
    code: u16,
    sql_state: &str,
    msg: &str,
    retryable: bool,
) -> Response {
    (status, axum::Json(serde_json::json!({ "error": { "code": code, "sql_state": sql_state, "message": msg, "retryable": retryable } }))).into_response()
}
/// BUG-45a: reject relative/protocol-relative/control-char URIs so `format!("{}{}", target.url, pq)` can never SSRF or leak Bearer tokens.
pub fn is_safe_proxy_path(pq: &str) -> bool {
    pq.starts_with('/') && !pq.starts_with("//") && !pq.bytes().any(|b| b < 0x20 || b == 0x7f)
}
fn parse_body<T: DeserializeOwned>(body: &Bytes) -> Result<T, Response> {
    serde_json::from_slice(body)
        .map_err(|e| (StatusCode::BAD_REQUEST, format!("invalid body: {e}")).into_response())
}
#[derive(Deserialize)]
struct UpsertCellReq {
    cell_id: String,
    primary_url: String,
    #[serde(default)]
    replica_urls: Vec<String>,
    #[serde(default)]
    ha_storage: Option<ObjectStoreConfig>,
    #[serde(default)]
    ha_coordinator: Option<CoordinatorConfig>,
}
#[derive(Deserialize)]
struct SetPrimaryReq {
    primary_url: String,
    #[serde(default)]
    term: Option<u64>,
}
#[derive(Deserialize)]
struct ReplicaUrlReq {
    url: String,
}
#[derive(Deserialize)]
struct BindTenantCellReq {
    cell_id: String,
}
fn check_router_control_auth(state: &RouterState, headers: &HeaderMap) -> Option<Response> {
    if state.admin_token.is_none() && state.auth_enabled {
        return Some(json_err(
            StatusCode::UNAUTHORIZED,
            1045,
            "28000",
            "router control endpoints disabled: admin_token required when auth is enabled",
            false,
        ));
    }
    if let Some(exp) = &state.admin_token
        && (exp.is_empty()
            || !extract_bearer_token(headers)
                .is_some_and(|g| const_time_eq(g.as_bytes(), exp.as_bytes())))
    {
        return Some(json_err(
            StatusCode::UNAUTHORIZED,
            1045,
            "28000",
            "invalid or missing router admin token",
            false,
        ));
    }
    None
}
async fn handle_router_control(
    state: &RouterState,
    method: &Method,
    path: &str,
    headers: &HeaderMap,
    body: &Bytes,
) -> Option<Response> {
    if !path.starts_with("/v1/router/") {
        return None;
    }
    if let Some(unauth) = check_router_control_auth(state, headers) {
        return Some(unauth);
    }
    let cas_err = |e: DbError| {
        json_err(
            StatusCode::SERVICE_UNAVAILABLE,
            1205,
            "HY000",
            &e.to_string(),
            true,
        )
    };
    if path == "/v1/router/topology" && *method == Method::GET {
        if state.directory.has_topology_store()
            && let Err(e) = state.directory.sync_topology_from_store().await
        {
            return Some(json_err(
                StatusCode::SERVICE_UNAVAILABLE,
                1205,
                "HY000",
                &format!("failed to sync topology from store: {e}"),
                true,
            ));
        }
        return Some(axum::Json(state.directory.topology_view()).into_response());
    }
    if path == "/v1/router/cells" && *method == Method::POST {
        let req: UpsertCellReq = match parse_body(body) {
            Ok(r) => r,
            Err(r) => return Some(r),
        };
        let (cid, purl, rurls, ha_s, ha_c) = (
            req.cell_id,
            req.primary_url.trim_end_matches('/').to_string(),
            req.replica_urls
                .into_iter()
                .map(|u| u.trim_end_matches('/').to_string())
                .collect::<Vec<_>>(),
            req.ha_storage,
            req.ha_coordinator,
        );
        if let Err(e) = state
            .directory
            .cas_mutate_draft(|draft| {
                let reps: Vec<String> = rurls.iter().filter(|u| *u != &purl).cloned().collect();
                if let Some(ex) = draft.cells.iter_mut().find(|c| c.cell_id == cid) {
                    ex.primary_url = purl.clone();
                    ex.replica_urls = reps;
                    if ha_s.is_some() || ha_c.is_some() {
                        ex.ha_storage = ha_s.clone();
                        ex.ha_coordinator = ha_c.clone();
                    }
                } else {
                    draft.cells.push(PersistedCellSpec {
                        cell_id: cid.clone(),
                        primary_url: purl.clone(),
                        primary_term: 0,
                        replica_urls: reps,
                        ha_storage: ha_s.clone(),
                        ha_coordinator: ha_c.clone(),
                    });
                    draft.cells.sort_by(|a, b| a.cell_id.cmp(&b.cell_id));
                }
            })
            .await
        {
            return Some(cas_err(e));
        }
        let Some(pool) = state.directory.get_cell(&cid) else {
            return Some(json_err(
                StatusCode::INTERNAL_SERVER_ERROR,
                1105,
                "HY000",
                "upserted cell missing after commit",
                true,
            ));
        };
        if ha_s.is_some() || ha_c.is_some() {
            let _ = state
                .directory
                .ensure_cell_ha_watcher(cid, ha_s, ha_c)
                .await;
        }
        state.directory.probe_cell(&pool).await;
        return Some((StatusCode::CREATED, axum::Json(pool.view())).into_response());
    }
    if let Some(rest) = path.strip_prefix("/v1/router/cells/") {
        if let Some(cid) = rest.strip_suffix("/primary")
            && *method == Method::PUT
        {
            let req: SetPrimaryReq = match parse_body(body) {
                Ok(r) => r,
                Err(r) => return Some(r),
            };
            let (purl, term) = (req.primary_url.trim_end_matches('/').to_string(), req.term);
            let updated_opt = match state
                .directory
                .cas_mutate_draft_if_changed(|draft| {
                    let Some(spec) = draft.cells.iter_mut().find(|c| c.cell_id == cid) else {
                        return (false, None);
                    };
                    if let Some(t) = term {
                        if t < spec.primary_term
                            || (t == spec.primary_term
                                && spec.primary_term > 0
                                && spec.primary_url != purl)
                        {
                            return (false, Some(false));
                        }
                        if spec.primary_url == purl && spec.primary_term == t {
                            return (false, Some(true));
                        }
                        spec.primary_term = t;
                    } else if spec.primary_url == purl {
                        return (false, Some(true));
                    }
                    let was_rep = spec.replica_urls.iter().any(|u| u == &purl);
                    let old_p = std::mem::replace(&mut spec.primary_url, purl.clone());
                    spec.replica_urls.retain(|u| u != &purl);
                    if was_rep
                        && !old_p.is_empty()
                        && !spec.replica_urls.iter().any(|u| u == &old_p)
                    {
                        spec.replica_urls.push(old_p);
                    }
                    (true, Some(true))
                })
                .await
            {
                Ok(v) => v,
                Err(e) => return Some(cas_err(e)),
            };
            let (Some(updated), Some(pool)) = (updated_opt, state.directory.get_cell(cid)) else {
                return Some(
                    (StatusCode::NOT_FOUND, format!("cell '{cid}' not found")).into_response(),
                );
            };
            if updated {
                state.directory.probe_cell(&pool).await;
            }
            return Some(axum::Json(pool.view()).into_response());
        }
        if let Some(cid) = rest.strip_suffix("/replicas")
            && matches!(*method, Method::POST | Method::DELETE)
        {
            let req: ReplicaUrlReq = match parse_body(body) {
                Ok(r) => r,
                Err(r) => return Some(r),
            };
            let (rurl, is_add) = (
                req.url.trim_end_matches('/').to_string(),
                *method == Method::POST,
            );
            let existed_opt = match state
                .directory
                .cas_mutate_draft_if_changed(|draft| {
                    let Some(spec) = draft.cells.iter_mut().find(|c| c.cell_id == cid) else {
                        return (false, None);
                    };
                    let existed = spec.replica_urls.iter().any(|u| u == &rurl);
                    let changed = if is_add {
                        if spec.primary_url != rurl && !existed {
                            spec.replica_urls.push(rurl.clone());
                            true
                        } else {
                            false
                        }
                    } else if existed {
                        spec.replica_urls.retain(|u| u != &rurl);
                        true
                    } else {
                        false
                    };
                    (changed, Some(existed))
                })
                .await
            {
                Ok(v) => v,
                Err(e) => return Some(cas_err(e)),
            };
            let (Some(existed), Some(pool)) = (existed_opt, state.directory.get_cell(cid)) else {
                return Some(
                    (StatusCode::NOT_FOUND, format!("cell '{cid}' not found")).into_response(),
                );
            };
            if is_add {
                state.directory.probe_cell(&pool).await;
            }
            let resp = if is_add {
                serde_json::json!({ "added": !existed, "cell": pool.view() })
            } else {
                serde_json::json!({ "removed": existed, "cell": pool.view() })
            };
            return Some(axum::Json(resp).into_response());
        }
    }
    if let Some(slug) = path
        .strip_prefix("/v1/router/tenants/")
        .and_then(|r| r.strip_suffix("/cell"))
        && *method == Method::PUT
    {
        let req: BindTenantCellReq = match parse_body(body) {
            Ok(r) => r,
            Err(r) => return Some(r),
        };
        let target_cid = req.cell_id;
        let ok = match state
            .directory
            .cas_mutate_draft_if_changed(|draft| {
                if !draft.cells.iter().any(|c| c.cell_id == target_cid) {
                    return (false, false);
                }
                let ch = draft.tenant_bindings.get(slug).map(String::as_str)
                    != Some(target_cid.as_str());
                if ch {
                    draft
                        .tenant_bindings
                        .insert(slug.to_string(), target_cid.clone());
                }
                (ch, true)
            })
            .await
        {
            Ok(b) => b,
            Err(e) => return Some(cas_err(e)),
        };
        if !ok {
            return Some(
                (
                    StatusCode::NOT_FOUND,
                    format!("cell '{target_cid}' not found"),
                )
                    .into_response(),
            );
        }
        return Some(
            axum::Json(serde_json::json!({ "tenant": slug, "cell_id": target_cid }))
                .into_response(),
        );
    }
    Some((StatusCode::NOT_FOUND, "unknown router control route").into_response())
}
async fn handle_proxy(State(state): State<RouterState>, req: Request) -> Response {
    let (mut parts, body) = req.into_parts();
    let (pq, path) = (
        parts
            .uri
            .path_and_query()
            .map(|pq| pq.as_str())
            .unwrap_or("/"),
        parts.uri.path(),
    );
    if !is_safe_proxy_path(pq) {
        return (StatusCode::BAD_REQUEST, "invalid proxy request path").into_response();
    }
    if path == "/v1/health" || path == "/v1/ready" {
        let topo = state.directory.default_cell.snapshot();
        let (ph, hr) = (
            topo.primary.healthy.load(Ordering::Acquire),
            topo.replicas
                .iter()
                .filter(|r| {
                    r.healthy.load(Ordering::Acquire) && !r.draining.load(Ordering::Acquire)
                })
                .count(),
        );
        let ready = ph || hr > 0;
        let sc = if path == "/v1/ready" && !ready {
            StatusCode::SERVICE_UNAVAILABLE
        } else {
            StatusCode::OK
        };
        return (sc, axum::Json(serde_json::json!({ "status": if ready { "ok" } else { "degraded" }, "role": NodeRole::Router, "primary_url": topo.primary.url, "primary_healthy": ph, "primary_lsn": topo.primary.visible_lsn.load(Ordering::Acquire), "healthy_replicas": hr, "total_replicas": topo.replicas.len(), "primary_routed": state.primary_routed.load(Ordering::Relaxed), "replica_routed": state.replica_routed.load(Ordering::Relaxed), "replica_fallbacks": state.replica_fallbacks.load(Ordering::Relaxed) }))).into_response();
    }
    if path == "/v1/metrics" {
        let mut text = format!(
            "simpledb_router_primary_requests_total {}\nsimpledb_router_replica_requests_total {}\nsimpledb_router_replica_fallbacks_total {}\n",
            state.primary_routed.load(Ordering::Relaxed),
            state.replica_routed.load(Ordering::Relaxed),
            state.replica_fallbacks.load(Ordering::Relaxed)
        );
        if let Some(ref d) = state.dist {
            text.push_str(&format!(
                "simpledb_dist_tx_1pc_total {}\nsimpledb_dist_tx_2pc_async_total {}\nsimpledb_dist_tx_2pc_classic_total {}\nsimpledb_dist_tx_retries_total {}\nsimpledb_dist_locks_resolved_total {}\nsimpledb_dist_partial_agg_total {}\nsimpledb_dist_splits_total {}\n",
                d.tx_1pc_total.load(Ordering::Relaxed),
                d.tx_2pc_async_total.load(Ordering::Relaxed),
                d.tx_2pc_classic_total.load(Ordering::Relaxed),
                d.tx_retries_total.load(Ordering::Relaxed),
                d.locks_resolved_total.load(Ordering::Relaxed),
                d.partial_agg_total.load(Ordering::Relaxed),
                d.splits_total.load(Ordering::Relaxed),
            ));
        }
        return Response::builder()
            .status(StatusCode::OK)
            .header("content-type", "text/plain; version=0.0.4; charset=utf-8")
            .body(Body::from(text))
            .unwrap();
    }
    // SEC-V20-3: Never proxy internal distributed Cell RPCs through the public Router port.
    if path.starts_with("/internal/dist") {
        return ApiError(DbError::Forbidden(
            "internal distributed RPC endpoint is not exposed via router proxy".into(),
        ))
        .into_response();
    }
    // Embedded TSO Leader allocation & watermark-advance endpoints (BUG-V20-14 + SEC-V20-3/5).
    if matches!(path, "/internal/tso/alloc" | "/internal/tso/advance")
        && parts.method == Method::POST
    {
        let Some(ref d) = state.dist else {
            return StatusCode::NOT_FOUND.into_response();
        };
        match d.internal_token.as_deref() {
            Some("") => {
                return ApiError(DbError::Unauthorized(
                    "internal TSO disabled: empty internal token".into(),
                ))
                .into_response();
            }
            Some(exp) => {
                let given = header_str(
                    &parts.headers,
                    simpledb_server::internal_dist::INTERNAL_HDR_TOKEN,
                )
                .or_else(|| extract_bearer_token(&parts.headers));
                if !given.is_some_and(|g| const_time_eq(g.as_bytes(), exp.as_bytes())) {
                    return ApiError(DbError::Unauthorized(
                        "invalid internal TSO auth token".into(),
                    ))
                    .into_response();
                }
            }
            None if state.auth_enabled => {
                return ApiError(DbError::Unauthorized(
                    "internal TSO disabled: admin_token required when auth is enabled".into(),
                ))
                .into_response();
            }
            None => {}
        }
        let Ok(body_bytes) = axum::body::to_bytes(body, 64 * 1024).await else {
            return StatusCode::BAD_REQUEST.into_response();
        };
        if path == "/internal/tso/advance" {
            let Ok(req) = serde_json::from_slice::<TsoAdvanceRequest>(&body_bytes) else {
                return StatusCode::BAD_REQUEST.into_response();
            };
            return match d.tso.try_advance_at_least(req.min_ts).await {
                Ok(()) => StatusCode::OK.into_response(),
                Err(e) => ApiError(e).into_response(),
            };
        }
        let Ok(req) = serde_json::from_slice::<TsoAllocRequest>(&body_bytes) else {
            return StatusCode::BAD_REQUEST.into_response();
        };
        return match d.tso.allocate_batch(req.count).await {
            Ok((first_ts, count)) => axum::Json(TsoAllocResponse {
                first_ts: first_ts.as_u64(),
                count,
            })
            .into_response(),
            Err(e) => ApiError(e).into_response(),
        };
    }
    if path == "/v1/openapi.json" {
        return handle_openapi_json().await;
    }
    if path == "/v1/docs" {
        return handle_docs_html().await;
    }
    // BUG-83: authenticate router control endpoints and enforce a small 1 MiB cap BEFORE decompressing/buffering.
    if path.starts_with("/v1/router/") {
        if let Some(unauth) = check_router_control_auth(&state, &parts.headers) {
            return unauth;
        }
        let body_bytes = match axum::body::to_bytes(body, 1024 * 1024).await {
            Ok(b) => b,
            Err(e) => {
                return (
                    StatusCode::PAYLOAD_TOO_LARGE,
                    format!("router control request body too large or invalid: {e}"),
                )
                    .into_response();
            }
        };
        if let Some(ctrl_resp) =
            handle_router_control(&state, &parts.method, path, &parts.headers, &body_bytes).await
        {
            return ctrl_resp;
        }
        return StatusCode::NOT_FOUND.into_response();
    }
    // BUG-135: Strip RFC 9110 §7.6.1 hop-by-hop and client `Connection:`-nominated headers ONCE
    // before reading tenant, routing, LSN, tx, or idempotency headers so Router and upstream
    // always act on the exact same effective headers.
    strip_hop_by_hop_headers(&mut parts.headers);
    let tc = TraceContext::from_headers_with_start(
        &parts.headers,
        Instant::now(),
        state.otel.is_enabled(),
    );
    let child_tp_buf = tc.child_traceparent_bytes();
    let child_tp = std::str::from_utf8(&child_tp_buf).unwrap();
    let body_bytes = match axum::body::to_bytes(body, 16 * 1024 * 1024).await {
        Ok(b) => b,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                format!("invalid request body: {e}"),
            )
                .into_response();
        }
    };
    let (tenant, is_stream) = (
        extract_tenant_slug(&parts.headers),
        matches!(path, "/v1/query/stream" | "/internal/events"),
    );
    // Distributed v2.0 SQL & 2PC interception (zero-overhead pass-through for non-partitioned tables!).
    if let Some(ref dist) = state.dist
        && parts.method == Method::POST
        && matches!(
            path,
            "/v1/query" | "/v1/tx/batch" | "/v1/tx/begin" | "/v1/tx/commit" | "/v1/tx/rollback"
        )
        && let Some(dist_resp) = try_handle_distributed(
            dist,
            state.auth_enabled,
            path,
            &parts.headers,
            &body_bytes,
            tenant,
        )
        .await
    {
        return dist_resp;
    }
    let cell = state.directory.resolve_cell(tenant);
    let prev_primary_url = cell.primary().url.clone();
    let (route_to_replica, read_pref, min_lsn) =
        decide_routing(path, parts.uri.query(), &parts.headers, &body_bytes);
    let (resp, ambiguous) = forward_to_cell(
        &state,
        &cell,
        &parts.method,
        pq,
        path,
        &parts.headers,
        &body_bytes,
        tenant,
        &tc,
        child_tp,
        is_stream,
        route_to_replica,
        read_pref,
        min_lsn,
    )
    .await;
    let safe_503 = route_to_replica
        || parts.method == Method::GET
        || (!ambiguous
            && matches!(
                path,
                "/v1/query" | "/v1/execute" | "/v1/tx/batch" | "/v1/tx/commit"
            )
            && header_str(&parts.headers, "idempotency-key").is_some_and(|s| !s.is_empty()));
    let suspended = resp.status() == StatusCode::FORBIDDEN
        && resp.headers().get("x-db-tenant-suspended").is_some();
    if (suspended && !ambiguous) || (resp.status() == StatusCode::SERVICE_UNAVAILABLE && safe_503) {
        if state.directory.has_topology_store() {
            let _ = state.directory.sync_topology_if_stale(Instant::now()).await;
        }
        let new_cell = state.directory.resolve_cell(tenant);
        if new_cell.cell_id != cell.cell_id || new_cell.primary().url != prev_primary_url {
            return forward_to_cell(
                &state,
                &new_cell,
                &parts.method,
                pq,
                path,
                &parts.headers,
                &body_bytes,
                tenant,
                &tc,
                child_tp,
                is_stream,
                route_to_replica,
                read_pref,
                min_lsn,
            )
            .await
            .0;
        }
    }
    resp
}
#[allow(clippy::too_many_arguments)]
async fn forward_to_cell(
    state: &RouterState,
    cell: &CellPool,
    method: &Method,
    pq: &str,
    path: &str,
    headers: &HeaderMap,
    body_bytes: &Bytes,
    tenant: &str,
    tc: &TraceContext,
    child_tp: &str,
    is_stream: bool,
    route_to_replica: bool,
    read_pref: ReadPreference,
    min_lsn: Option<Lsn>,
) -> (Response, bool) {
    if route_to_replica {
        if let Some(replica) = cell.pick_replica(min_lsn) {
            match forward_request(
                &state.directory.client,
                &replica,
                method,
                pq,
                headers,
                body_bytes,
                child_tp,
                tc.trace_id_str(),
                is_stream,
            )
            .await
            {
                Ok(resp)
                    if resp.status() != StatusCode::SERVICE_UNAVAILABLE
                        || read_pref == ReadPreference::Replica =>
                {
                    state.replica_routed.fetch_add(1, Ordering::Relaxed);
                    state.otel.record_span_with(
                        tc,
                        "router.forward",
                        3,
                        resp.status().is_success(),
                        || {
                            vec![
                                ("db.tenant".into(), tenant.into()),
                                ("http.route".into(), path.into()),
                                ("simpledb.target_role".into(), "replica".into()),
                                ("simpledb.target_url".into(), replica.url.clone()),
                            ]
                        },
                    );
                    return (resp, false);
                }
                Err(_) if read_pref != ReadPreference::Replica => {
                    replica.healthy.store(false, Ordering::Release);
                    state.replica_fallbacks.fetch_add(1, Ordering::Relaxed);
                }
                Ok(_) if read_pref != ReadPreference::Replica => {
                    state.replica_fallbacks.fetch_add(1, Ordering::Relaxed);
                }
                Ok(resp) => return (resp, false),
                Err(e) => {
                    replica.healthy.store(false, Ordering::Release);
                    return (
                        json_err(
                            StatusCode::SERVICE_UNAVAILABLE,
                            1205,
                            "HY000",
                            &format!("replica error: {e}"),
                            true,
                        ),
                        !e.is_connect(),
                    );
                }
            }
        } else if read_pref == ReadPreference::Replica {
            return (
                json_err(
                    StatusCode::SERVICE_UNAVAILABLE,
                    1205,
                    "HY000",
                    "no healthy replica available for read_preference=replica",
                    true,
                ),
                false,
            );
        }
    }
    let primary = cell.primary();
    state.primary_routed.fetch_add(1, Ordering::Relaxed);
    match forward_request(
        &state.directory.client,
        &primary,
        method,
        pq,
        headers,
        body_bytes,
        child_tp,
        tc.trace_id_str(),
        is_stream,
    )
    .await
    {
        Ok(resp) => {
            state.otel.record_span_with(
                tc,
                "router.forward",
                3,
                resp.status().is_success(),
                || {
                    vec![
                        ("db.tenant".into(), tenant.into()),
                        ("http.route".into(), path.into()),
                        ("simpledb.target_role".into(), "primary".into()),
                        ("simpledb.target_url".into(), primary.url.clone()),
                    ]
                },
            );
            (resp, false)
        }
        Err(e) => {
            primary.healthy.store(false, Ordering::Release);
            state
                .otel
                .record_span_with(tc, "router.forward", 3, false, || {
                    vec![
                        ("db.tenant".into(), tenant.into()),
                        ("simpledb.target_role".into(), "primary".into()),
                        ("error".into(), e.to_string()),
                    ]
                });
            (
                json_err(
                    StatusCode::SERVICE_UNAVAILABLE,
                    1205,
                    "HY000",
                    &format!("primary error: {e}"),
                    true,
                ),
                !e.is_connect(),
            )
        }
    }
}
fn extract_query_param<'a>(query: Option<&'a str>, key: &str) -> Option<&'a str> {
    query?.split('&').find_map(|p| {
        let (k, v) = p.split_once('=')?;
        (k == key && !v.is_empty()).then_some(v)
    })
}
#[inline]
fn skip_json_ws(b: &[u8], i: &mut usize) {
    while *i < b.len() && matches!(b[*i], b' ' | b'\t' | b'\r' | b'\n') {
        *i += 1;
    }
}
/// Reads an unescaped JSON string token (`"..."`) assuming `b` contains no backslashes (`\`).
#[inline]
fn read_unescaped_json_str<'a>(s: &'a str, b: &[u8], i: &mut usize) -> Option<&'a str> {
    if b.get(*i) != Some(&b'"') {
        return None;
    }
    *i += 1;
    let start = *i;
    while *i < b.len() {
        let c = b[*i];
        if c == b'"' {
            let out = &s[start..*i];
            *i += 1;
            return Some(out);
        }
        if c < 0x20 {
            return None;
        }
        *i += 1;
    }
    None
}
/// Skips any valid JSON value at `b[*i..]` assuming `b` contains no backslashes (`\`).
fn skip_unescaped_json_value(b: &[u8], i: &mut usize) -> Option<()> {
    skip_json_ws(b, i);
    let first = *b.get(*i)?;
    match first {
        b'"' => {
            *i += 1;
            while *i < b.len() {
                let c = b[*i];
                if c == b'"' {
                    *i += 1;
                    return Some(());
                }
                if c < 0x20 {
                    return None;
                }
                *i += 1;
            }
            None
        }
        b'{' | b'[' => {
            let mut depth = 0usize;
            let mut in_str = false;
            while *i < b.len() {
                let c = b[*i];
                *i += 1;
                if in_str {
                    if c == b'"' {
                        in_str = false;
                    } else if c < 0x20 {
                        return None;
                    }
                } else {
                    match c {
                        b'"' => in_str = true,
                        b'{' | b'[' => depth += 1,
                        b'}' | b']' => {
                            depth = depth.checked_sub(1)?;
                            if depth == 0 {
                                return Some(());
                            }
                        }
                        _ => {}
                    }
                }
            }
            None
        }
        b't' => {
            if b.get(*i..*i + 4) == Some(b"true") {
                *i += 4;
                Some(())
            } else {
                None
            }
        }
        b'f' => {
            if b.get(*i..*i + 5) == Some(b"false") {
                *i += 5;
                Some(())
            } else {
                None
            }
        }
        b'n' => {
            if b.get(*i..*i + 4) == Some(b"null") {
                *i += 4;
                Some(())
            } else {
                None
            }
        }
        b'-' | b'0'..=b'9' => {
            *i += 1;
            while *i < b.len() && matches!(b[*i], b'0'..=b'9' | b'.' | b'e' | b'E' | b'+' | b'-') {
                *i += 1;
            }
            Some(())
        }
        _ => None,
    }
}
/// Item 3 + BUG-121: zero-allocation, strictly depth-1 JSON SQL peek for `/v1/query` &
/// `/v1/query/stream` bodies without escapes (`\`), duplicate `"sql"`, or top-level
/// `tx_id`/`min_lsn`/`as_of_lsn` fields. Falls back cleanly to `serde_json` on any complex input.
fn fast_peek_query_sql(body: &[u8]) -> Option<&str> {
    if body.len() > 4096 || body.contains(&b'\\') {
        return None;
    }
    let s = std::str::from_utf8(body).ok()?;
    let b = s.as_bytes();
    let mut i = 0usize;
    skip_json_ws(b, &mut i);
    if b.get(i) != Some(&b'{') {
        return None;
    }
    i += 1;
    let mut sql: Option<&str> = None;
    let mut first = true;
    loop {
        skip_json_ws(b, &mut i);
        if b.get(i) == Some(&b'}') {
            i += 1;
            break;
        }
        if !first {
            if b.get(i) != Some(&b',') {
                return None;
            }
            i += 1;
            skip_json_ws(b, &mut i);
        }
        first = false;
        let key = read_unescaped_json_str(s, b, &mut i)?;
        if matches!(key, "tx_id" | "min_lsn" | "as_of_lsn") {
            return None;
        }
        skip_json_ws(b, &mut i);
        if b.get(i) != Some(&b':') {
            return None;
        }
        i += 1;
        skip_json_ws(b, &mut i);
        if key == "sql" {
            if sql.is_some() {
                return None;
            }
            sql = Some(read_unescaped_json_str(s, b, &mut i)?);
        } else {
            skip_unescaped_json_value(b, &mut i)?;
        }
    }
    skip_json_ws(b, &mut i);
    if i != b.len() {
        return None;
    }
    sql
}
pub fn decide_routing(
    path: &str,
    query: Option<&str>,
    headers: &HeaderMap,
    body: &Bytes,
) -> (bool, ReadPreference, Option<Lsn>) {
    if !matches!(
        path,
        "/v1/query" | "/v1/query/stream" | "/v1/query/batch" | "/v1/schema"
    ) || headers.contains_key("x-db-session-id")
        || header_str(headers, HDR_TX_ID).is_some_and(|s| !s.is_empty())
    {
        return (false, ReadPreference::Primary, None);
    }
    let read_pref = header_str(headers, HDR_READ_PREFERENCE)
        .map(|s| {
            if s.eq_ignore_ascii_case("primary") {
                ReadPreference::Primary
            } else if s.eq_ignore_ascii_case("replica") {
                ReadPreference::Replica
            } else if s.eq_ignore_ascii_case("replica_prefer") {
                ReadPreference::ReplicaPrefer
            } else {
                ReadPreference::Auto
            }
        })
        .unwrap_or(ReadPreference::Auto);
    let (min_lsn_hdr, as_of_hdr) = (
        extract_u64_header(headers, HDR_MIN_LSN),
        extract_u64_header(headers, HDR_AS_OF_LSN),
    );
    if read_pref == ReadPreference::Primary {
        return (false, read_pref, min_lsn_hdr);
    }
    if path == "/v1/schema" {
        if extract_query_param(query, "tx_id").is_some() {
            return (false, ReadPreference::Primary, None);
        }
        return (
            true,
            read_pref,
            [
                min_lsn_hdr,
                extract_query_param(query, "min_lsn").and_then(|v| v.parse().ok()),
                as_of_hdr,
                extract_query_param(query, "as_of_lsn").and_then(|v| v.parse().ok()),
            ]
            .into_iter()
            .flatten()
            .max(),
        );
    }
    if matches!(path, "/v1/query" | "/v1/query/stream")
        && let Some(sql) = fast_peek_query_sql(body)
    {
        let min_lsn = [min_lsn_hdr, as_of_hdr].into_iter().flatten().max();
        return (
            classify_sql(sql) == StatementKind::ReadOnly,
            read_pref,
            min_lsn,
        );
    }
    let ro_hdr = matches!(path, "/v1/query" | "/v1/query/stream")
        && header_str(headers, HDR_READONLY)
            .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
    if let Ok(peek) = serde_json::from_slice::<RoutingPeek<'_>>(body) {
        if peek.tx_id.as_deref().is_some_and(|s| !s.is_empty()) {
            return (false, ReadPreference::Primary, None);
        }
        let min_lsn = [min_lsn_hdr, peek.min_lsn, as_of_hdr, peek.as_of_lsn]
            .into_iter()
            .flatten()
            .max();
        if path == "/v1/query/batch" {
            return (
                peek.queries.as_ref().is_some_and(|qs| {
                    !qs.is_empty()
                        && qs.iter().all(|q| {
                            q.sql
                                .as_deref()
                                .is_some_and(|s| classify_sql(s) == StatementKind::ReadOnly)
                        })
                }),
                read_pref,
                min_lsn,
            );
        }
        if let Some(sql) = peek.sql.as_deref() {
            return (
                classify_sql(sql) == StatementKind::ReadOnly,
                read_pref,
                min_lsn,
            );
        }
        if ro_hdr {
            return (true, read_pref, min_lsn);
        }
    }
    (false, ReadPreference::Primary, min_lsn_hdr)
}
enum ForwardError {
    Reqwest(reqwest::Error),
    HeaderTimeout,
}
impl ForwardError {
    fn is_connect(&self) -> bool {
        matches!(self, Self::Reqwest(e) if e.is_connect())
    }
}
impl std::fmt::Display for ForwardError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Reqwest(e) => write!(f, "{e}"),
            Self::HeaderTimeout => write!(f, "upstream streaming response header timed out"),
        }
    }
}
#[allow(clippy::too_many_arguments)]
/// BUG-83: RFC 9110 §7.6.1 hop-by-hop header filter (standard hop-by-hop + all headers listed in `Connection:`).
pub fn connection_nominated_headers<'a>(
    headers: impl Iterator<Item = (&'a str, &'a [u8])>,
) -> std::collections::HashSet<String> {
    let mut set = std::collections::HashSet::new();
    for (k, v) in headers {
        if k.eq_ignore_ascii_case("connection")
            && let Ok(s) = std::str::from_utf8(v)
        {
            for tok in s.split(',') {
                let t = tok.trim();
                if !t.is_empty() {
                    set.insert(t.to_ascii_lowercase());
                }
            }
        }
    }
    set
}
#[inline]
fn is_std_hop_by_hop(name: &str) -> bool {
    matches!(
        name,
        "connection"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "te"
            | "trailer"
            | "trailers"
            | "transfer-encoding"
            | "upgrade"
    )
}
pub fn is_hop_by_hop_header(name: &str, nominated: &std::collections::HashSet<String>) -> bool {
    is_std_hop_by_hop(name) || nominated.contains(name)
}
/// BUG-135: Strip RFC 9110 §7.6.1 hop-by-hop headers + any header nominated in `Connection:`
/// in-place on incoming proxied request headers (zero allocations on the common hot path).
fn strip_hop_by_hop_headers(headers: &mut HeaderMap) {
    if let Some(nominated) =
        maybe_nominated_headers(headers.iter().map(|(k, v)| (k.as_str(), v.as_bytes())))
    {
        for name in nominated {
            if let Ok(hn) = axum::http::header::HeaderName::from_bytes(name.as_bytes()) {
                headers.remove(hn);
            }
        }
    }
    for name in [
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "te",
        "trailer",
        "trailers",
        "transfer-encoding",
        "upgrade",
    ] {
        headers.remove(name);
    }
}
fn maybe_nominated_headers<'a>(
    headers: impl Iterator<Item = (&'a str, &'a [u8])>,
) -> Option<std::collections::HashSet<String>> {
    // Item 3: single-pass zero-allocation check on the 99.9% hot path where no custom Connection header exists.
    let mut set: Option<std::collections::HashSet<String>> = None;
    for (k, v) in headers {
        if k.eq_ignore_ascii_case("connection")
            && let Ok(s) = std::str::from_utf8(v)
        {
            for tok in s.split(',') {
                let t = tok.trim();
                if !t.is_empty()
                    && !t.eq_ignore_ascii_case("keep-alive")
                    && !t.eq_ignore_ascii_case("close")
                {
                    set.get_or_insert_with(std::collections::HashSet::new)
                        .insert(t.to_ascii_lowercase());
                }
            }
        }
    }
    set
}
#[allow(clippy::too_many_arguments)]
async fn forward_request(
    client: &reqwest::Client,
    target: &NodeTarget,
    method: &Method,
    pq: &str,
    headers: &HeaderMap,
    body: &Bytes,
    child_tp: &str,
    trace_id: &str,
    stream_body: bool,
) -> Result<Response, ForwardError> {
    let start = Instant::now();
    let req_method = match *method {
        Method::POST => reqwest::Method::POST,
        Method::GET => reqwest::Method::GET,
        Method::PUT => reqwest::Method::PUT,
        Method::DELETE => reqwest::Method::DELETE,
        _ => {
            reqwest::Method::from_bytes(method.as_str().as_bytes()).unwrap_or(reqwest::Method::POST)
        }
    };
    let mut url = String::with_capacity(target.url.len() + pq.len());
    url.push_str(&target.url);
    url.push_str(pq);
    let mut rb = client.request(req_method, url).body(body.clone());
    if !stream_body {
        rb = rb.timeout(Duration::from_secs(60));
    }
    let req_hop = maybe_nominated_headers(headers.iter().map(|(k, v)| (k.as_str(), v.as_bytes())));
    for (k, v) in headers {
        let name = k.as_str();
        let is_hop = is_std_hop_by_hop(name) || req_hop.as_ref().is_some_and(|s| s.contains(name));
        if !is_hop
            && !matches!(
                name,
                "host" | "content-length" | "content-encoding" | "accept-encoding" | "traceparent"
            )
            && let Ok(val) = v.to_str()
        {
            rb = rb.header(name, val);
        }
    }
    let send_fut = rb.header(HDR_TRACEPARENT, child_tp).send();
    let upstream = if stream_body {
        tokio::time::timeout(Duration::from_secs(60), send_fut)
            .await
            .map_err(|_| ForwardError::HeaderTimeout)?
            .map_err(ForwardError::Reqwest)?
    } else {
        send_fut.await.map_err(ForwardError::Reqwest)?
    };
    target.observe_latency_us(start.elapsed().as_micros() as u64);
    let (mut builder, mut has_trace) = (
        Response::builder().status(
            StatusCode::from_u16(upstream.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY),
        ),
        false,
    );
    let resp_hop = maybe_nominated_headers(
        upstream
            .headers()
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_bytes())),
    );
    for (k, v) in upstream.headers() {
        let name = k.as_str();
        let is_hop = is_std_hop_by_hop(name) || resp_hop.as_ref().is_some_and(|s| s.contains(name));
        if is_hop || matches!(name, "content-length" | "content-encoding") {
            continue;
        }
        if name == "x-db-lsn"
            && let Ok(s) = v.to_str()
            && let Ok(lsn) = s.parse()
        {
            target.observe_lsn(lsn);
        }
        if name == HDR_TRACE_ID {
            has_trace = true;
        }
        if let Ok(hv) = HeaderValue::from_bytes(v.as_bytes()) {
            builder = builder.header(name, hv);
        }
    }
    if !has_trace && let Ok(hv) = HeaderValue::from_str(trace_id) {
        builder = builder.header(HDR_TRACE_ID, hv);
    }
    // Item 3 + BUG-126: stream SSE, NDJSON, unknown-length, and large (> 512 KiB) responses without
    // buffering in Router RAM; keep exact Content-Length fast path for small non-streaming payloads.
    let resp_is_stream = upstream
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|ct| {
            let lower = ct.to_ascii_lowercase();
            lower.starts_with("text/event-stream") || lower.starts_with("application/x-ndjson")
        });
    let small_buffered = !stream_body
        && !resp_is_stream
        && upstream.content_length().is_some_and(|n| n <= 512 * 1024);
    if !small_buffered {
        Ok(builder
            .header("x-db-routed-via", "simpledb-router")
            .body(Body::from_stream(upstream.bytes_stream()))
            .unwrap())
    } else {
        let resp_bytes = upstream.bytes().await.map_err(ForwardError::Reqwest)?;
        Ok(builder
            .header("x-db-routed-via", "simpledb-router")
            .header("content-length", resp_bytes.len())
            .body(Body::from(resp_bytes))
            .unwrap())
    }
}

async fn try_handle_distributed(
    dist: &Arc<DistributedRuntime>,
    auth_enabled: bool,
    path: &str,
    headers: &HeaderMap,
    body_bytes: &Bytes,
    tenant: &str,
) -> Option<Response> {
    let started = Instant::now();
    // SEC-V20-1 + R2-SEC-1: Authenticate client tenant + full RBAC TenantContext before ANY distributed execution.
    let auth_ctx = if auth_enabled {
        match dist
            .authenticate_client(tenant, extract_bearer_token(headers))
            .await
        {
            Ok(ctx) => Some(ctx),
            Err(e) => return Some(ApiError(e).into_response()),
        }
    } else {
        None
    };
    let principal_ro = auth_ctx.as_ref().is_some_and(|c| c.is_read_only());
    match path {
        "/v1/query" => {
            let req: QueryRequest = serde_json::from_slice(body_bytes).ok()?;
            let db = extract_database(headers, req.database.as_deref());
            let tx_id = req
                .tx_id
                .as_deref()
                .or_else(|| header_str(headers, HDR_TX_ID));
            let as_of = req
                .as_of_lsn
                .or_else(|| extract_u64_header(headers, HDR_AS_OF_LSN));
            let req_timeout = req
                .timeout_ms
                .or_else(|| extract_u64_header(headers, HDR_TIMEOUT_MS))
                .filter(|&ms| ms > 0);
            let quota_timeout = auth_ctx
                .as_ref()
                .map(|c| c.quota.max_query_timeout_ms)
                .filter(|&ms| ms > 0);
            let timeout_ms = match (req_timeout, quota_timeout) {
                (Some(r), Some(q)) => Some(r.min(q)),
                (Some(r), None) => Some(r),
                (None, Some(q)) => Some(q),
                (None, None) => None,
            };
            let read_pref = header_str(headers, HDR_READ_PREFERENCE)
                .map(|s| match s.to_ascii_lowercase().as_str() {
                    "primary" => ReadPreference::Primary,
                    "replica" => ReadPreference::Replica,
                    _ => ReadPreference::ReplicaPrefer,
                })
                .unwrap_or(ReadPreference::ReplicaPrefer);
            let exec_fut = dist.try_execute_query(
                tenant,
                &db,
                &req.sql,
                &req.params,
                tx_id,
                as_of,
                read_pref,
                auth_ctx.as_ref(),
            );
            let res = if let Some(ms) = timeout_ms {
                match tokio::time::timeout(Duration::from_millis(ms), exec_fut).await {
                    Ok(r) => r,
                    Err(_) => Err(DbError::QueryLimitExceeded(format!(
                        "distributed query timeout exceeded ({ms} ms)"
                    ))),
                }
            } else {
                exec_fut.await
            };
            match res {
                Ok(Some(out)) => {
                    let ms = started.elapsed().as_secs_f64() * 1000.0;
                    let lsn = out.lsn;
                    let mut resp = encode_query_response_json(&out, NodeRole::Router, ms);
                    attach_db_headers(&mut resp, lsn, NodeRole::Router, ms);
                    resp.headers_mut().insert(
                        "x-db-routed-via",
                        HeaderValue::from_static("simpledb-router-dist"),
                    );
                    Some(resp)
                }
                Ok(None) => None,
                Err(e) => Some(ApiError(e).into_response()),
            }
        }
        "/v1/tx/batch" => {
            if principal_ro {
                return Some(
                    ApiError(DbError::Forbidden(
                        "read-only principal cannot execute write batch".into(),
                    ))
                    .into_response(),
                );
            }
            let req: BatchTxRequest = serde_json::from_slice(body_bytes).ok()?;
            let db = extract_database(headers, req.database.as_deref());
            let req_timeout = extract_u64_header(headers, HDR_TIMEOUT_MS).filter(|&ms| ms > 0);
            let quota_timeout = auth_ctx
                .as_ref()
                .map(|c| c.quota.max_query_timeout_ms)
                .filter(|&ms| ms > 0);
            let timeout_ms = match (req_timeout, quota_timeout) {
                (Some(r), Some(q)) => Some(r.min(q)),
                (Some(r), None) => Some(r),
                (None, Some(q)) => Some(q),
                (None, None) => None,
            };
            let batch_fut =
                dist.try_execute_tx_batch(tenant, &db, &req.statements, auth_ctx.as_ref());
            let res = if let Some(ms) = timeout_ms {
                match tokio::time::timeout(Duration::from_millis(ms), batch_fut).await {
                    Ok(r) => r,
                    Err(_) => Err(DbError::QueryLimitExceeded(format!(
                        "distributed batch timeout exceeded ({ms} ms)"
                    ))),
                }
            } else {
                batch_fut.await
            };
            match res {
                Ok(Some(batch_resp)) => {
                    let lsn = batch_resp.commit_lsn;
                    let ms = batch_resp.duration_ms;
                    let mut resp = axum::Json(batch_resp).into_response();
                    attach_db_headers(&mut resp, lsn, NodeRole::Router, ms);
                    resp.headers_mut().insert(
                        "x-db-routed-via",
                        HeaderValue::from_static("simpledb-router-dist"),
                    );
                    Some(resp)
                }
                Ok(None) => None,
                Err(e) => Some(ApiError(e).into_response()),
            }
        }
        "/v1/tx/begin" => {
            // Only allocate a global transaction when distributed tables exist OR caller explicitly
            // sets header `x-db-distributed-tx: true`; otherwise keep single-Cell interactive tx fast-path!
            let explicit = header_str(headers, "x-db-distributed-tx")
                .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
            if !explicit && dist.catalog.cached_version() == 0 {
                return None;
            }
            let req: BeginTxRequest = if body_bytes.is_empty() {
                BeginTxRequest::default()
            } else {
                serde_json::from_slice(body_bytes).unwrap_or_default()
            };
            let db = extract_database(headers, None);
            let iso = req.isolation.unwrap_or(IsolationLevel::RepeatableRead);
            if principal_ro && req.read_only == Some(false) {
                return Some(
                    ApiError(DbError::Forbidden(
                        "read-only principal cannot start read-write transaction".into(),
                    ))
                    .into_response(),
                );
            }
            let ro = req.read_only.unwrap_or(principal_ro) || principal_ro;
            match dist.begin_interactive_tx(tenant, &db, iso, ro).await {
                Ok(r) => {
                    let lsn = r.read_lsn;
                    let mut resp = axum::Json(r).into_response();
                    attach_db_headers(
                        &mut resp,
                        lsn,
                        NodeRole::Router,
                        started.elapsed().as_secs_f64() * 1000.0,
                    );
                    Some(resp)
                }
                Err(e) => Some(ApiError(e).into_response()),
            }
        }
        "/v1/tx/commit" => {
            let req: CommitTxRequest = if body_bytes.is_empty() {
                CommitTxRequest::default()
            } else {
                serde_json::from_slice(body_bytes).unwrap_or_default()
            };
            let raw_tx = req
                .tx_id
                .as_deref()
                .or_else(|| header_str(headers, HDR_TX_ID))?;
            if !raw_tx.starts_with(GLOBAL_TX_PREFIX) {
                return None;
            }
            match dist.commit_interactive_tx(tenant, raw_tx).await {
                Ok(r) => {
                    let lsn = r.commit_lsn;
                    let ms = r.duration_ms;
                    let mut resp = axum::Json(r).into_response();
                    attach_db_headers(&mut resp, lsn, NodeRole::Router, ms);
                    Some(resp)
                }
                Err(e) => Some(ApiError(e).into_response()),
            }
        }
        "/v1/tx/rollback" => {
            let req: RollbackTxRequest = if body_bytes.is_empty() {
                RollbackTxRequest::default()
            } else {
                serde_json::from_slice(body_bytes).unwrap_or_default()
            };
            let raw_tx = req
                .tx_id
                .as_deref()
                .or_else(|| header_str(headers, HDR_TX_ID))?;
            if !raw_tx.starts_with(GLOBAL_TX_PREFIX) {
                return None;
            }
            match dist.rollback_interactive_tx(tenant, raw_tx).await {
                Ok(()) => {
                    Some(axum::Json(RollbackTxResponse { rolled_back: true }).into_response())
                }
                Err(e) => Some(ApiError(e).into_response()),
            }
        }
        _ => None,
    }
}
