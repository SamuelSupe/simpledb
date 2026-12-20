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
    native::{GENERATION_MISMATCH, HEADER_CLUSTER, HEADER_GENERATION, Identity},
};
use simpledb_server::{AppState, native::Running, protocol::ApiError, server, tls};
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
            | "/v1/metrics"
            | "/v1/auth/me"
            | "/v1/auth/oidc/config"
            | "/v1/recovery/lookup"
            | "/v1/admin/tenants"
    ) || [
        "/v1/prepare/",
        "/v1/tx/",
        "/v1/sessions/",
        "/v1/admin/tenants/",
        "/v1/admin/diagnostics/",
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
async fn gate(
    State((store, app, hdrs)): State<(Arc<Store>, AppState, IdentityHeaders)>,
    mut req: Request,
    next: Next,
) -> Response {
    let id = hdrs.id;
    req.headers_mut()
        .remove(simpledb_server::signed_auth::HDR_SIGNED_TENANT);
    let path = req.uri().path();
    if req.method() == Method::GET && path == "/v1/ready" {
        let check = tokio::time::timeout(Duration::from_secs(2), store.tx.cluster.recovery()).await;
        if !matches!(check, Ok(Ok(ref r)) if r.retirement.is_none() && store.tx.cluster.accepts_sql() && r.active.is_some() && r.ready.is_some())
        {
            return identify(StatusCode::SERVICE_UNAVAILABLE.into_response(), &hdrs);
        }
    }
    if req.method() == Method::OPTIONS
        || (req.method() == Method::GET
            && (matches!(
                path,
                "/v1/identity"
                    | "/v1/health"
                    | "/v1/ready"
                    | "/v1/openapi.json"
                    | "/v1/docs"
                    | "/ui"
            ) || path.starts_with("/ui/")))
    {
        return identify(next.run(req).await, &hdrs);
    }
    if !allowed(path) {
        return identify(StatusCode::NOT_FOUND.into_response(), &hdrs);
    }
    if !bound(req.headers(), id) {
        if app.auth_cfg.auth_enabled || app.auth_cfg.admin_token.is_some() {
            let is_admin = path.starts_with("/v1/admin/");
            if let Err(e) = server::native_precheck_auth(&app, req.headers(), is_admin) {
                return identify(e.into_response(), &hdrs);
            }
            let f = match store.begin().await {
                Ok(v) => v,
                Err(e) => return identify(ApiError(e).into_response(), &hdrs),
            };
            if let Err(e) = CURRENT
                .scope(
                    f,
                    server::native_authenticate(&app, req.headers(), is_admin),
                )
                .await
            {
                return identify(e.into_response(), &hdrs);
            }
        }
        return identify(
            (
                StatusCode::CONFLICT,
                Json(json!({"error":{"code":GENERATION_MISMATCH,
            "message":"Reconnect and bind the current cluster identity","retryable":false}})),
            )
                .into_response(),
            &hdrs,
        );
    }
    if !store.tx.cluster.accepts_sql()
        && !matches!(
            path,
            "/v1/tx/commit" | "/v1/tx/rollback" | "/v1/recovery/lookup"
        )
    {
        return identify(
            ApiError(DbError::ServerBusy("node draining".into())).into_response(),
            &hdrs,
        );
    }
    if matches!(path, "/v1/metrics" | "/v1/auth/oidc/config") {
        return identify(next.run(req).await, &hdrs);
    }
    if let Err(e) = server::native_precheck_auth(&app, req.headers(), path.starts_with("/v1/admin/"))
    {
        return identify(e.into_response(), &hdrs);
    }
    let f = match store.begin().await {
        Ok(v) => v,
        Err(e) => return identify(ApiError(e).into_response(), &hdrs),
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
async fn build(c: Arc<Cluster>, auth: AuthConfig, stop: watch::Receiver<bool>) -> DbResult<Router> {
    c.check_sql_bootstrap().await?;
    let store = Store::new(c.clone()).await?;
    let f = store.begin().await?;
    f.read()?.all().await?;
    let cell = format!("native-{}", c.net.local());
    let dispatcher = Arc::new(NativeQueries::default());
    let app = CURRENT
        .scope(
            f,
            server::native_sql_state(
                c.spec.identity,
                store.clone(),
                cell,
                auth,
                dispatcher.clone(),
                c.query_memory(),
                c.copr_cache(),
                stop,
            ),
        )
        .await?;
    dispatcher.bind(&app.sql())?;
    let id = c.spec.identity;
    let hdrs = IdentityHeaders::new(id);
    let extra = Router::new()
        .route("/v1/recovery/lookup", post(lookup))
        .with_state((app.clone(), id))
        .route("/v1/identity", get(move || async move { Json(id) }));
    Ok(server::build_router_no_cors_with_extra(app.clone(), extra)
        .layer(middleware::from_fn_with_state((store, app, hdrs), gate))
        .layer(
            tower_http::cors::CorsLayer::permissive().expose_headers(
                [
                    HEADER_CLUSTER,
                    HEADER_GENERATION,
                    "x-db-lsn",
                    "x-db-durable-lsn",
                    "x-tx-id",
                    "x-simpledb-tx-id",
                    "x-simpledb-outcome",
                    "x-db-node-role",
                    "x-idempotency-replayed",
                ]
                .map(axum::http::HeaderName::from_static),
            ),
        ))
}
pub async fn start(
    service: &Running,
    bind: Option<SocketAddr>,
    tls_cfg: Option<TlsConfig>,
    auth: AuthConfig,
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
    Ok(tokio::spawn(async move {
        let mut delay = tokio::time::interval(Duration::from_millis(250));
        delay.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut tries = 0;
        let router = loop {
            tokio::select! {_=stop.changed()=>return Ok(()),_=delay.tick()=>{}}
            match build(c.clone(), auth.clone(), stop.clone()).await {
                Ok(app) => break app,
                Err(e) => {
                    tries += 1;
                    if tries % 20 == 0 {
                        tracing::warn!(%e,"SQL admission pending")
                    }
                }
            }
        };
        c.mark_sql_ready(true);
        tracing::info!(node = c.net.local(), "native SQL ready");
        tls::serve_axum_with_optional_tls(listener, router, accept, stop).await;
        c.mark_sql_ready(false);
        Ok(())
    }))
}
