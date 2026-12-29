//! Public HTTP entrance. The Raft transport has a separate listener and credentials.
use super::{
    executor::NativeQueries,
    store::{CURRENT, Store},
    *,
};
use axum::{
    Json, Router,
    body::{Body, HttpBody},
    extract::{Request, State},
    http::{HeaderMap, HeaderValue, Method, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use futures::StreamExt;
use serde::Deserialize;
use serde_json::json;
use simpledb_common::{
    config::{AuthConfig, TlsConfig},
    native::{
        GENERATION_MISMATCH, HEADER_CLUSTER, HEADER_GENERATION, Identity, RouteHints,
        RouteStrategyHint, TableRouteHint,
    },
};
use simpledb_server::{AppState, ServerOptions, native::Running, protocol::ApiError, server, tls};
use std::net::SocketAddr;
use tokio::{net::TcpListener, sync::watch, task::JoinHandle};

fn allowed(path: &str) -> bool {
    matches!(
        path,
        "/v1/query"
            | "/v1/query/batch"
            | "/v1/query/stream"
            | "/v1/execute"
            | "/v1/schema"
            | "/v1/prepare"
            | "/v1/sessions"
            | "/v1/dump/sessions"
            | "/v1/metrics"
            | "/v1/auth/me"
            | "/v1/auth/oidc/config"
            | "/v1/recovery/lookup"
            | "/v1/topology/routes"
            | "/v1/admin/tenants"
    ) || [
        "/v1/prepare/",
        "/v1/tx/",
        "/v1/sessions/",
        "/v1/dump/sessions/",
        "/v1/admin/tenants/",
        "/v1/admin/diagnostics/",
        "/v1/admin/cluster/",
    ]
    .iter()
    .any(|p| path.starts_with(p))
}
fn bound(h: &HeaderMap, i: Identity) -> bool {
    let unique = |name: &'static str| {
        let mut values = h.get_all(name).iter();
        let first = values.next()?.to_str().ok()?;
        values.next().is_none().then_some(first)
    };
    i.matches(unique(HEADER_CLUSTER), unique(HEADER_GENERATION))
}
#[derive(Clone)]
struct IdentityHeaders {
    id: Identity,
    cluster: HeaderValue,
    generation: HeaderValue,
}
impl IdentityHeaders {
    fn new(id: Identity) -> Self {
        Self {
            id,
            cluster: id.cluster_uuid.to_string().parse().unwrap(),
            generation: id.generation.into(),
        }
    }
}
fn identify(mut res: Response, hdrs: &IdentityHeaders) -> Response {
    let h = res.headers_mut();
    h.insert(HEADER_CLUSTER, hdrs.cluster.clone());
    h.insert(HEADER_GENERATION, hdrs.generation.clone());
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    res
}
async fn route_hints(
    State((app, store)): State<(AppState, Arc<Store>)>,
    h: HeaderMap,
) -> Result<Response, Response> {
    let tenant = server::native_authenticate_tenant(&app, &h)
        .await
        .map_err(IntoResponse::into_response)?;
    let c = &store.tx.cluster;
    // I-4 + HIGH-3: Use live cluster directory (falling back to bootstrap spec) so node URLs
    // stay fresh after membership replacements.
    let mut meta_reachable = true;
    let nodes = match c.directory().await {
        Ok(dir) => dir
            .nodes
            .into_iter()
            .map(|(id, n)| (id, n.sql))
            .collect(),
        Err(_) => {
            meta_reachable = false;
            c.spec
                .nodes
                .iter()
                .map(|n| (n.id, n.sql.clone()))
                .collect()
        }
    };
    let mut cell_leaders = std::collections::BTreeMap::new();
    for g in c.spec.groups().skip(1) {
        if let Some(peer) = c.net.peer(g.id) {
            let lid = peer.leader_id();
            if lid != 0 {
                cell_leaders.insert(g.name.clone(), lid);
            }
        }
    }
    let mut catalog_version = 0u64;
    let mut tables = Vec::new();
    // Refresh the catalog snapshot via the active frame when Meta is reachable so
    // `/v1/topology/routes` never serves an indefinitely stale catalog after DDL or
    // partition splits executed on another node (even under `allow_lazy`).
    let cat = if let Ok(f) = store::frame() {
        if let Ok(r) = f.read() {
            Some(r.cat.clone())
        } else if meta_reachable {
            match f.ensure_read().await {
                Ok(r) => Some(r.cat.clone()),
                Err(_) => store.cached_catalog(),
            }
        } else {
            store.cached_catalog()
        }
    } else {
        store.cached_catalog()
    };
    if let Some(cat) = cat {
        catalog_version = cat.version;
        for ((tid, _), meta) in &cat.by_id {
            if *tid != tenant.tenant_id {
                continue;
            }
            // I-4: Enforce RBAC database/table visibility so restricted principals cannot
            // enumerate unrelated schemas, RANGE boundaries, or partition placements.
            if !tenant.can_see_database(&meta.db_name)
                || !tenant.can_see_table(&meta.db_name, &meta.schema.name)
            {
                continue;
            }
            let Some(ref part) = meta.schema.partition else {
                continue;
            };
            let (col, strategy) = match &part.strategy {
                simpledb_catalog::PartitionStrategy::Hash {
                    columns,
                    algo,
                    num_partitions,
                } if columns.len() == 1 => (
                    columns[0].clone(),
                    RouteStrategyHint::Hash {
                        algo_mod_int: *algo == simpledb_catalog::HashAlgo::ModInt,
                        num_partitions: *num_partitions,
                    },
                ),
                simpledb_catalog::PartitionStrategy::Key {
                    columns,
                    num_partitions,
                } if columns.len() == 1 => (
                    columns[0].clone(),
                    RouteStrategyHint::Hash {
                        algo_mod_int: false,
                        num_partitions: *num_partitions,
                    },
                ),
                simpledb_catalog::PartitionStrategy::Range { column, ranges } => {
                    let mut bounds = Vec::with_capacity(ranges.len());
                    let mut max_partition = None;
                    let mut all_i64 = true;
                    for r in ranges {
                        match &r.upper_bound {
                            Some(d) => match d.as_i64() {
                                Some(v) => bounds.push((v, r.partition_id)),
                                None => {
                                    all_i64 = false;
                                    break;
                                }
                            },
                            None => max_partition = Some(r.partition_id),
                        }
                    }
                    if !all_i64 {
                        continue;
                    }
                    bounds.sort_by_key(|&(ub, _)| ub);
                    (
                        column.clone(),
                        RouteStrategyHint::Range {
                            bounds,
                            max_partition,
                        },
                    )
                }
                _ => continue,
            };
            let Some(ci) = meta.schema.column_index(&col) else {
                continue;
            };
            if !matches!(
                meta.schema.columns[ci].data_type,
                simpledb_common::DataType::TinyInt
                    | simpledb_common::DataType::SmallInt
                    | simpledb_common::DataType::Int
                    | simpledb_common::DataType::BigInt
                    | simpledb_common::DataType::UnsignedTinyInt
                    | simpledb_common::DataType::UnsignedSmallInt
                    | simpledb_common::DataType::UnsignedInt
                    | simpledb_common::DataType::UnsignedBigInt
            ) {
                continue;
            }
            let unsigned_bigint = matches!(
                meta.schema.columns[ci].data_type,
                simpledb_common::DataType::UnsignedBigInt
            );
            let placements = part
                .all_active_placements()
                .into_iter()
                .map(|p| (p.partition_id, p.cell_id.clone()))
                .collect();
            tables.push(TableRouteHint {
                db: meta.db_name.clone(),
                table: meta.schema.name.clone(),
                col,
                unsigned_bigint,
                strategy,
                placements,
            });
        }
    }
    Ok(Json(RouteHints {
        catalog_version,
        nodes,
        cell_leaders,
        tables,
    })
    .into_response())
}
async fn internal_locks(
    State((cluster, lock_svc, expected_token, id)): State<(
        Arc<Cluster>,
        Arc<locks::LeaderLockService>,
        String,
        Identity,
    )>,
    headers: HeaderMap,
    Json(req): Json<locks::LockRpcRequest>,
) -> Result<Json<locks::LockRpcResponse>, StatusCode> {
    if !bound(&headers, id) {
        return Err(StatusCode::CONFLICT);
    }
    let got_tok = headers
        .get(locks::HEADER_LOCK_TOKEN)
        .and_then(|v| v.to_str().ok());
    if got_tok != Some(expected_token.as_str()) {
        return Err(StatusCode::UNAUTHORIZED);
    }
    Ok(Json(lock_svc.handle_cluster_rpc(&cluster, req).await))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Lookup {
    source: Identity,
    scope: String,
    key: String,
    digest: String,
}
async fn lookup(
    State((app, id)): State<(AppState, Identity)>,
    h: HeaderMap,
    body: Body,
) -> Result<Response, Response> {
    server::native_authenticate(&app, &h, false)
        .await
        .map_err(IntoResponse::into_response)?;
    let raw = server::read_body_limited(body, 64 << 10)
        .await
        .map_err(IntoResponse::into_response)?;
    let q: Lookup = Json::<Lookup>::from_bytes(&raw)
        .map(|j| j.0)
        .map_err(IntoResponse::into_response)?;
    if q.source.cluster_uuid != id.cluster_uuid
        || q.source.generation == 0
        || q.source.generation > id.generation
    {
        return Err(ApiError(DbError::SemanticError(
            "unrecognized receipt source".into(),
        ))
        .into_response());
    }
    let found = server::native_receipt(q.source, &app, &h, &q.scope, &q.key, &q.digest)
        .await
        .map_err(IntoResponse::into_response)?;
    Ok(Json(match found {
        Some((lsn, body)) => {
            json!({"source":q.source,"state":"found","source_lsn":lsn,"result":body})
        }
        None => json!({"source":q.source,"state":"unknown"}),
    })
    .into_response())
}
fn record_gate_reject(
    app: &AppState,
    path: &str,
    method: &str,
    t0: std::time::Instant,
    resp: Response,
    err_cat: Option<&'static str>,
) -> Response {
    let route = simpledb_server::metrics::normalize_http_route(path);
    let dur_us = t0.elapsed().as_micros() as u64;
    app.metrics
        .record_http_request(route, method, resp.status().as_u16(), dur_us);
    if let Some(cat) = err_cat.or_else(|| {
        resp.extensions()
            .get::<simpledb_server::protocol::ErrorMetricCategory>()
            .map(|c| c.0)
    }) {
        app.metrics.record_error(cat);
    }
    resp
}
async fn gate(
    State((store, app, hdrs)): State<(Arc<Store>, AppState, IdentityHeaders)>,
    mut req: Request,
    next: Next,
) -> Response {
    let gate_t0 = std::time::Instant::now();
    let id = hdrs.id;
    req.headers_mut()
        .remove(simpledb_server::signed_auth::HDR_SIGNED_TENANT);
    let path = req.uri().path().to_owned();
    let method_str = req.method().as_str().to_owned();
    if req.method() == Method::GET && path == "/v1/ready" {
        let check = tokio::time::timeout(Duration::from_secs(2), store.tx.cluster.recovery()).await;
        if !matches!(check, Ok(Ok(ref r)) if r.retirement.is_none() && store.tx.cluster.accepts_sql() && r.active.is_some() && r.ready.is_some())
        {
            let resp = record_gate_reject(
                &app,
                &path,
                &method_str,
                gate_t0,
                StatusCode::SERVICE_UNAVAILABLE.into_response(),
                Some("busy"),
            );
            return identify(resp, &hdrs);
        }
    }
    if req.method() == Method::OPTIONS
        || (req.method() == Method::GET
            && (matches!(
                path.as_str(),
                "/v1/identity"
                    | "/v1/health"
                    | "/v1/ready"
                    | "/v1/metrics"
                    | "/v1/openapi.json"
                    | "/v1/docs"
                    | "/ui"
            ) || path.starts_with("/ui/")))
    {
        return identify(next.run(req).await, &hdrs);
    }
    if req.method() == Method::POST && path == locks::INTERNAL_LOCKS_PATH {
        return identify(next.run(req).await, &hdrs);
    }
    if !allowed(&path) {
        let resp = record_gate_reject(
            &app,
            &path,
            &method_str,
            gate_t0,
            StatusCode::NOT_FOUND.into_response(),
            None,
        );
        return identify(resp, &hdrs);
    }
    if !bound(req.headers(), id) {
        if app.auth_cfg.auth_enabled || app.auth_cfg.admin_token.is_some() || app.oidc.is_some() {
            let is_admin = path.starts_with("/v1/admin/");
            if let Err(e) = server::native_precheck_auth_async(&app, req.headers(), &path).await {
                let resp = record_gate_reject(&app, &path, &method_str, gate_t0, e.into_response(), None);
                return identify(resp, &hdrs);
            }
            let f = match store.begin().await {
                Ok(v) => v,
                Err(e) => {
                    let resp = record_gate_reject(&app, &path, &method_str, gate_t0, ApiError(e).into_response(), None);
                    return identify(resp, &hdrs);
                }
            };
            if let Err(e) = CURRENT
                .scope(
                    f,
                    server::native_authenticate(&app, req.headers(), is_admin),
                )
                .await
            {
                let resp = record_gate_reject(&app, &path, &method_str, gate_t0, e.into_response(), None);
                return identify(resp, &hdrs);
            }
        }
        let resp = record_gate_reject(
            &app,
            &path,
            &method_str,
            gate_t0,
            (
                StatusCode::CONFLICT,
                Json(json!({"error":{"code":GENERATION_MISMATCH,
            "message":"Reconnect and bind the current cluster identity","retryable":false}})),
            )
                .into_response(),
            Some("conflict"),
        );
        return identify(resp, &hdrs);
    }
    if !store.tx.cluster.accepts_sql()
        && !matches!(
            path.as_str(),
            "/v1/tx/commit" | "/v1/tx/rollback" | "/v1/recovery/lookup"
        )
    {
        let resp = record_gate_reject(
            &app,
            &path,
            &method_str,
            gate_t0,
            ApiError(DbError::ServerBusy("node draining".into())).into_response(),
            None,
        );
        return identify(resp, &hdrs);
    }
    if path == "/v1/auth/oidc/config" {
        return identify(next.run(req).await, &hdrs);
    }
    if let Err(e) = server::native_precheck_auth_async(&app, req.headers(), &path).await {
        let resp = record_gate_reject(&app, &path, &method_str, gate_t0, e.into_response(), None);
        return identify(resp, &hdrs);
    }
    // SEC-2: Require a linearizable Meta snapshot when auth/OIDC is active or targeting a
    // non-default tenant so API key revocations, tenant suspensions, and RBAC downgrades
    // take effect immediately across all nodes (Meta leader, followers, and non-Meta nodes).
    let allow_lazy = matches!(
        path.as_str(),
        "/v1/query" | "/v1/topology/routes" | "/v1/tx/commit" | "/v1/tx/rollback"
    ) && store.can_lazy_begin()
        && !app.auth_cfg.auth_enabled
        && app.oidc.is_none()
        && server::native_request_is_default_tenant(req.headers());
    let f = if allow_lazy {
        store.begin_lazy()
    } else {
        match store.begin().await {
            Ok(v) => v,
            Err(e) => {
                let resp = record_gate_reject(&app, &path, &method_str, gate_t0, ApiError(e).into_response(), None);
                return identify(resp, &hdrs);
            }
        }
    };
    let dispatch = |req| {
        CURRENT.scope(
            f.clone(),
            simpledb_server::native::receipt::scope_with_placement(store::receipt_group, next.run(req)),
        )
    };
    let r = if (store.tx.cluster.optimizations.trace
        || tracing::enabled!(target: "simpledb::protection", tracing::Level::DEBUG))
        && let Some((trace, _, _)) = req
            .headers()
            .get("traceparent")
            .and_then(|h| h.to_str().ok())
            .and_then(simpledb_server::otel::parse_traceparent)
    {
        TRACE_ID.scope(trace, dispatch(req)).await
    } else {
        dispatch(req).await
    };
    let (head, body) = r.into_parts();
    if body.size_hint().exact().is_some() {
        return identify(Response::from_parts(head, body), &hdrs);
    }
    // Streaming work can be polled after the handler has returned and on a
    // different executor thread. Keep the same snapshot pinned until EOF/drop.
    let b = futures::stream::unfold((f, body.into_data_stream()), |(f, mut stream)| async move {
        let v = CURRENT.scope(f.clone(), stream.next()).await?;
        Some((v, (f, stream)))
    });
    identify(Response::from_parts(head, Body::from_stream(b)), &hdrs)
}
async fn build(
    c: Arc<Cluster>,
    auth: AuthConfig,
    opts: ServerOptions,
    stop: watch::Receiver<bool>,
) -> DbResult<(Router, AppState, Vec<JoinHandle<()>>)> {
    c.check_sql_bootstrap().await?;
    let store = Store::new(c.clone()).await?;
    let f = store.begin().await?;
    f.read()?.all().await?;
    let cell = format!("native-{}", c.net.local());
    let dispatcher = Arc::new(NativeQueries::default());
    let (app, mut bg) = CURRENT
        .scope(
            f,
            server::native_sql_state_with_options(
                c.spec.identity,
                Some(c.clone()),
                store.clone(),
                cell,
                auth,
                dispatcher.clone(),
                c.query_memory(),
                c.copr_cache(),
                opts,
                stop.clone(),
            ),
        )
        .await?;
    dispatcher.bind(&app.sql())?;
    let lock_svc = store.lock_service();
    let lock_token = locks::internal_lock_token(&c.spec);
    {
        let reaper_svc = lock_svc.clone();
        let mut reaper_stop = stop;
        bg.push(tokio::spawn(async move {
            let mut tk = tokio::time::interval(Duration::from_secs(5));
            tk.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = reaper_stop.changed() => break,
                    _ = tk.tick() => { let _ = reaper_svc.reap_all_expired(); }
                }
            }
        }));
    }
    let id = c.spec.identity;
    let hdrs = IdentityHeaders::new(id);
    let extra = Router::new()
        .route("/v1/recovery/lookup", post(lookup))
        .with_state((app.clone(), id))
        .merge(
            Router::new()
                .route(locks::INTERNAL_LOCKS_PATH, post(internal_locks))
                .with_state((c.clone(), lock_svc, lock_token, id)),
        )
        .merge(
            Router::new()
                .route("/v1/topology/routes", get(route_hints))
                .with_state((app.clone(), store.clone())),
        )
        .route("/v1/identity", get(move || async move { Json(id) }));
    let router = server::build_router_no_cors_with_extra(app.clone(), extra)
        .layer(middleware::from_fn_with_state((store, app.clone(), hdrs), gate))
        .layer(server::build_cors_layer(
            &[
                HEADER_CLUSTER,
                HEADER_GENERATION,
                "x-db-lsn",
                "x-db-durable-lsn",
                "x-db-trace-id",
                "traceparent",
                "x-tx-id",
                "x-simpledb-tx-id",
                "x-simpledb-outcome",
                "x-db-node-role",
                "x-idempotency-replayed",
            ]
            .map(axum::http::HeaderName::from_static),
        ));
    Ok((router, app, bg))
}
pub async fn start(
    service: &Running,
    bind: Option<SocketAddr>,
    tls_cfg: Option<TlsConfig>,
    auth: AuthConfig,
) -> DbResult<JoinHandle<DbResult<()>>> {
    start_with_options(service, bind, tls_cfg, auth, ServerOptions::default()).await
}
pub async fn start_with_options(
    service: &Running,
    bind: Option<SocketAddr>,
    tls_cfg: Option<TlsConfig>,
    auth: AuthConfig,
    opts: ServerOptions,
) -> DbResult<JoinHandle<DbResult<()>>> {
    let c = service.cluster.clone();
    let n = &c.member;
    let url = reqwest::Url::parse(&n.sql).map_err(|e| DbError::SemanticError(e.to_string()))?;
    let accept = tls_cfg.as_ref().map(tls::build_tls_acceptor).transpose()?;
    if (url.scheme() == "https") != accept.is_some() {
        return Err(DbError::SemanticError("SQL TLS mismatch".into()));
    }
    let addr = bind
        .map(|a| a.to_string())
        .unwrap_or_else(|| n.sql.split_once("://").unwrap().1.into());
    let listener = TcpListener::bind(addr)
        .await
        .map_err(|e| DbError::Storage(e.to_string()))?;
    if !listener.local_addr().is_ok_and(|a| a.ip().is_loopback())
        && (accept.is_none()
            || !auth.auth_enabled
            || auth.admin_token.as_ref().is_none_or(|k| k.is_empty()))
    {
        return Err(DbError::SemanticError(
            "non-loopback SQL requires TLS and authentication".into(),
        ));
    }
    let mut stop = service.subscribe_shutdown();
    let metrics_slot = server::NativeMetricsSlot::new();
    let metrics_handle = match opts.metrics_bind {
        Some(mbind) => {
            let mln = TcpListener::bind(mbind)
                .await
                .map_err(|e| DbError::Storage(format!("bind metrics listener {mbind}: {e}")))?;
            let max_groups = if opts.max_prometheus_groups > 0 {
                opts.max_prometheus_groups
            } else {
                std::env::var("SIMPLEDB_MAX_PROMETHEUS_GROUPS")
                    .ok()
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(128)
            };
            let (_, mh) = server::serve_native_metrics_listener(
                mln,
                c.clone(),
                metrics_slot.clone(),
                opts.metrics_auth_token.clone(),
                max_groups,
                stop.clone(),
            )?;
            Some(mh)
        }
        None => None,
    };
    Ok(tokio::spawn(async move {
        let mut delay = tokio::time::interval(Duration::from_millis(250));
        delay.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut tries = 0;
        let (router, app, mut bg) = loop {
            tokio::select! {
                _ = stop.changed() => {
                    if let Some(mut mh) = metrics_handle
                        && tokio::time::timeout(Duration::from_secs(3), &mut mh).await.is_err()
                    {
                        mh.abort();
                    }
                    return Ok(());
                }
                _ = delay.tick() => {}
            }
            match build(c.clone(), auth.clone(), opts.clone(), stop.clone()).await {
                Ok(built) => break built,
                Err(e) => {
                    tries += 1;
                    if tries % 20 == 0 {
                        tracing::warn!(%e,"SQL admission pending")
                    }
                }
            }
        };
        if let Some(mh) = metrics_handle {
            metrics_slot.set(app);
            bg.push(mh);
        }
        c.mark_sql_ready(true);
        tracing::info!(node = c.net.local(), "native SQL ready");
        tls::serve_axum_with_optional_tls(listener, router, accept, stop).await;
        c.mark_sql_ready(false);
        for mut h in bg {
            if tokio::time::timeout(Duration::from_secs(3), &mut h).await.is_err() {
                h.abort();
            }
        }
        Ok(())
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allowed_paths_include_dump_sessions_and_exclude_unknown() {
        assert!(allowed("/v1/dump/sessions"));
        assert!(allowed("/v1/dump/sessions/abc-123"));
        assert!(allowed("/v1/dump/sessions/abc-123/scan"));
        assert!(allowed("/v1/query"));
        assert!(!allowed("/v1/dump"));
        assert!(!allowed("/v1/nonexistent"));
    }
}
