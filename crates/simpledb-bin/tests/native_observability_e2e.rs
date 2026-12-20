use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Router;
use std::sync::RwLock;
use serde_json::Value;
use simpledb_common::config::{AuthConfig, DiagnosticsConfig, ObjectStoreConfig, S3Config};
use simpledb_common::native::{ClusterSpec, HEADER_CLUSTER, HEADER_GENERATION};
use simpledb_server::native::{self, Options};
use simpledb_server::ServerOptions;
use simpledb_storage::ObjectStoreClient;
use std::collections::{BTreeMap, HashMap};
use std::net::{SocketAddr, TcpListener};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::{sleep, timeout};

fn reserve_port() -> SocketAddr {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap()
}

fn assert_valid_prometheus_exposition(text: &str) {
    let mut seen_type = std::collections::HashSet::<String>::new();
    let mut closed = std::collections::HashSet::<String>::new();
    let mut cur: Option<String> = None;
    for (i, raw) in text.lines().enumerate() {
        let line = raw.trim();
        if line.is_empty() {
            continue;
        }
        if let Some(rest) = line.strip_prefix("# HELP ").or_else(|| line.strip_prefix("# TYPE ")) {
            let fam = rest.split_whitespace().next().unwrap().to_owned();
            if line.starts_with("# TYPE ") {
                assert!(seen_type.insert(fam.clone()), "line {}: dup # TYPE '{fam}'", i + 1);
            }
            if cur.as_deref() != Some(fam.as_str()) {
                if let Some(prev) = cur.take() {
                    closed.insert(prev);
                }
                assert!(!closed.contains(&fam), "line {}: interleaved family '{fam}'", i + 1);
                cur = Some(fam);
            }
            continue;
        }
        if line.starts_with('#') {
            continue;
        }
        let m = line.split(|c: char| c == '{' || c.is_ascii_whitespace()).next().unwrap();
        let c = cur.as_deref().unwrap_or_else(|| panic!("line {}: sample '{m}' without # TYPE", i + 1));
        assert!(
            m == c || m.strip_prefix(c).is_some_and(|s| matches!(s, "_bucket" | "_sum" | "_count")),
            "line {}: interleaved sample '{m}' inside family '{c}'",
            i + 1
        );
    }
}

/// Minimal in-process S3-compatible mock server supporting conditional PUT (`If-None-Match`/`If-Match`),
/// `ETag`, `GET` (full + byte range), `HEAD`, `DELETE`, and `ListObjectsV2` so Native Multi-Raft
/// E2E tests exercise real DR archival & S3 metrics without external MinIO.
#[derive(Default)]
struct MockS3 {
    objects: RwLock<BTreeMap<String, (Bytes, String)>>,
    seq: std::sync::atomic::AtomicU64,
}

impl MockS3 {
    fn next_etag(&self) -> String {
        let n = self.seq.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
        format!("\"etag-{n:016x}\"")
    }
}

async fn s3_list(
    State(s3): State<Arc<MockS3>>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let prefix = q.get("prefix").map(String::as_str).unwrap_or("");
    let guard = s3.objects.read().unwrap();
    let mut xml = String::from(
        r#"<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>test</Name><IsTruncated>false</IsTruncated>"#,
    );
    for (k, (data, etag)) in guard.iter() {
        if k.starts_with(prefix) {
            xml.push_str(&format!(
                "<Contents><Key>{k}</Key><ETag>{etag}</ETag><Size>{}</Size><LastModified>2026-01-01T00:00:00.000Z</LastModified></Contents>",
                data.len()
            ));
        }
    }
    xml.push_str("</ListBucketResult>");
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/xml")],
        xml,
    )
        .into_response()
}

async fn s3_get(
    State(s3): State<Arc<MockS3>>,
    Path((_bucket, key)): Path<(String, String)>,
    headers: HeaderMap,
) -> Response {
    let entry = s3.objects.read().unwrap().get(&key).cloned();
    let Some((data, etag)) = entry else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if let Some(im) = headers.get(header::IF_MATCH).and_then(|v| v.to_str().ok())
        && im.trim() != etag.as_str()
        && format!("\"{}\"", im.trim().trim_matches('"')) != etag
    {
        return StatusCode::PRECONDITION_FAILED.into_response();
    }
    let (status, body) = if let Some(rng) = headers.get(header::RANGE).and_then(|v| v.to_str().ok())
        && let Some(spec) = rng.strip_prefix("bytes=")
        && let Some((a, b)) = spec.split_once('-')
    {
        let start: usize = a.parse().unwrap_or(0);
        let end_incl: usize = b.parse().unwrap_or(data.len().saturating_sub(1));
        let end = (end_incl + 1).min(data.len());
        (StatusCode::PARTIAL_CONTENT, data.slice(start.min(end)..end))
    } else {
        (StatusCode::OK, data)
    };
    let mut resp = (status, body.clone()).into_response();
    resp.headers_mut()
        .insert(header::ETAG, HeaderValue::from_str(&etag).unwrap());
    resp.headers_mut().insert(
        header::CONTENT_LENGTH,
        HeaderValue::from_str(&body.len().to_string()).unwrap(),
    );
    resp
}

async fn s3_head(
    State(s3): State<Arc<MockS3>>,
    Path((_bucket, key)): Path<(String, String)>,
) -> Response {
    let entry = s3.objects.read().unwrap().get(&key).cloned();
    let Some((data, etag)) = entry else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let mut resp = StatusCode::OK.into_response();
    resp.headers_mut()
        .insert(header::ETAG, HeaderValue::from_str(&etag).unwrap());
    resp.headers_mut().insert(
        header::CONTENT_LENGTH,
        HeaderValue::from_str(&data.len().to_string()).unwrap(),
    );
    resp
}

async fn s3_put(
    State(s3): State<Arc<MockS3>>,
    Path((_bucket, key)): Path<(String, String)>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let mut guard = s3.objects.write().unwrap();
    if let Some(inm) = headers
        .get(header::IF_NONE_MATCH)
        .and_then(|v| v.to_str().ok())
        && inm.trim() == "*"
        && guard.contains_key(&key)
    {
        return StatusCode::PRECONDITION_FAILED.into_response();
    }
    if let Some(im) = headers.get(header::IF_MATCH).and_then(|v| v.to_str().ok()) {
        let cur = guard.get(&key).map(|(_, e)| e.as_str());
        let expected = format!("\"{}\"", im.trim().trim_matches('"'));
        if cur != Some(expected.as_str()) {
            return StatusCode::PRECONDITION_FAILED.into_response();
        }
    }
    let etag = s3.next_etag();
    guard.insert(key, (body, etag.clone()));
    let mut resp = StatusCode::OK.into_response();
    resp.headers_mut()
        .insert(header::ETAG, HeaderValue::from_str(&etag).unwrap());
    resp
}

async fn s3_delete(
    State(s3): State<Arc<MockS3>>,
    Path((_bucket, key)): Path<(String, String)>,
) -> Response {
    s3.objects.write().unwrap().remove(&key);
    StatusCode::NO_CONTENT.into_response()
}

async fn start_mock_s3() -> (String, tokio::task::JoinHandle<()>) {
    let s3 = Arc::new(MockS3::default());
    let app = Router::new()
        .route("/{bucket}", get(s3_list))
        .route("/{bucket}/", get(s3_list))
        .route(
            "/{bucket}/{*key}",
            get(s3_get).head(s3_head).put(s3_put).delete(s3_delete),
        )
        .with_state(s3);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let h = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}"), h)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn test_native_multiraft_metrics_dedicated_port_auth_and_cluster_admin_e2e() {
    let (s3_endpoint, s3_task) = start_mock_s3().await;

    let mut spec =
        ClusterSpec::parse(include_bytes!("../../../deploy/native/cluster.example.json")).unwrap();
    spec.nodes.truncate(3);
    let mut sql_addrs = BTreeMap::new();
    for node in &mut spec.nodes {
        let internal_addr = reserve_port();
        let sql_addr = reserve_port();
        node.internal = format!("http://{internal_addr}");
        node.sql = format!("http://{sql_addr}");
        sql_addrs.insert(node.id, sql_addr);
    }
    let spec = Arc::new(spec);
    let data_root = tempfile::tempdir().unwrap();

    let obj_store = ObjectStoreClient::new(&ObjectStoreConfig::S3(S3Config {
        bucket: "simpledb-obs-test".into(),
        prefix: "cluster-1".into(),
        region: "us-east-1".into(),
        endpoint: Some(s3_endpoint),
        access_key_id: Some("test-ak".into()),
        secret_access_key: Some("test-sk".into()),
        enable_virtual_host_style: false,
    }))
    .unwrap();

    let mut running = BTreeMap::new();
    for id in 1..=3u64 {
        let opts = Options {
            spec: spec.clone(),
            dir: data_root.path().join(format!("node-{id}")),
            node: id,
            bootstrap: true,
            internal_bind: None,
            key: vec![42; 32],
            tls: None,
        };
        running.insert(
            id,
            native::start_with_store(opts, obj_store.clone())
                .await
                .unwrap(),
        );
    }

    // Wait for initial DR baseline publication so SQL admission becomes ready
    timeout(Duration::from_secs(25), async {
        loop {
            if let Ok(r) = running[&1].cluster.recovery().await
                && r.active.is_some()
                && r.ready.is_some()
            {
                break;
            }
            sleep(Duration::from_millis(80)).await;
        }
    })
    .await
    .expect("native cluster DR baseline should publish");

    // Start SQL listener + dedicated metrics listener on node 1 (with metrics_auth_token)
    // and open SQL listener without metrics token on node 2.
    let metrics_addr_1 = reserve_port();
    let auth = AuthConfig {
        auth_enabled: false,
        admin_token: Some("native-adm-tok".into()),
    };
    let opts_1 = ServerOptions {
        diagnostics: DiagnosticsConfig {
            slow_query_threshold_ms: 0,
            ..DiagnosticsConfig::default()
        },
        metrics_bind: Some(metrics_addr_1),
        metrics_auth_token: Some("scrape-secret".into()),
        max_prometheus_groups: 64,
        ..ServerOptions::default()
    };
    let sql_1 = simpledb_router::native::http::start_with_options(
        &running[&1],
        Some(sql_addrs[&1]),
        None,
        auth.clone(),
        opts_1,
    )
    .await
    .unwrap();

    let sql_2 = simpledb_router::native::http::start_with_options(
        &running[&2],
        Some(sql_addrs[&2]),
        None,
        auth.clone(),
        ServerOptions::default(),
    )
    .await
    .unwrap();

    let client = reqwest::Client::new();
    let url_1 = format!("http://{}", sql_addrs[&1]);
    let url_2 = format!("http://{}", sql_addrs[&2]);
    let metrics_url_1 = format!("http://{metrics_addr_1}");

    // Wait for node 1 and node 2 SQL readiness
    timeout(Duration::from_secs(20), async {
        loop {
            let r1 = client.get(format!("{url_1}/v1/ready")).send().await;
            let r2 = client.get(format!("{url_2}/v1/ready")).send().await;
            if r1.as_ref().is_ok_and(|r| r.status() == 200)
                && r2.as_ref().is_ok_and(|r| r.status() == 200)
            {
                break;
            }
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("native SQL endpoints should come up");

    // 1. Standard Prometheus scrape on node 2 /v1/metrics WITHOUT cluster/generation headers must return 200!
    let prom2 = client
        .get(format!("{url_2}/v1/metrics"))
        .send()
        .await
        .unwrap();
    assert_eq!(
        prom2.status(),
        200,
        "Native /v1/metrics must allow un-bound Prometheus scrapes without 409 GENERATION_MISMATCH"
    );
    let prom2_text = prom2.text().await.unwrap();
    assert_valid_prometheus_exposition(&prom2_text);
    assert!(prom2_text.contains("# HELP simpledb_raft_groups_total "));
    assert!(prom2_text.contains("# TYPE simpledb_raft_groups_total gauge"));
    assert!(prom2_text.contains("simpledb_native_node_info{"));
    assert!(prom2_text.contains("simpledb_raft_committed_index{"));
    assert!(prom2_text.contains("simpledb_journal_sync_flushes_total{"));
    assert!(prom2_text.contains("simpledb_tso_requests_total{"));
    assert!(prom2_text.contains("simpledb_native_rpc_calls_total{"));
    assert!(prom2_text.contains("simpledb_memory_budget_bytes{"));
    assert!(prom2_text.contains("simpledb_object_store_puts_total{"));
    assert!(prom2_text.contains("simpledb_object_store_op_duration_seconds_bucket{"));

    // 2. Dedicated --metrics-bind port enforces --metrics-auth-token (401 without, 200 with Bearer token)
    let unauth_m = client
        .get(format!("{metrics_url_1}/metrics"))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth_m.status(), 401);
    let auth_m = client
        .get(format!("{metrics_url_1}/metrics"))
        .header("authorization", "Bearer scrape-secret")
        .send()
        .await
        .unwrap();
    assert_eq!(auth_m.status(), 200);
    let auth_m_text = auth_m.text().await.unwrap();
    assert!(auth_m_text.contains("simpledb_native_sql_ready{node_id=\"1\"} 1"));

    // /health and /ready on dedicated metrics port work without auth
    let mh = client
        .get(format!("{metrics_url_1}/health"))
        .send()
        .await
        .unwrap();
    assert_eq!(mh.status(), 200);
    let mr = client
        .get(format!("{metrics_url_1}/ready"))
        .send()
        .await
        .unwrap();
    assert_eq!(mr.status(), 200);

    // 3. Execute a DDL + INSERT + expected error through node 1 bound to cluster identity
    let cid = spec.identity.cluster_uuid.to_string();
    let generation = spec.identity.generation.to_string();
    let q_ddl = client
        .post(format!("{url_1}/v1/query"))
        .header(HEADER_CLUSTER, &cid)
        .header(HEADER_GENERATION, &generation)
        .json(&serde_json::json!({"sql": "CREATE TABLE obs_native (id INT PRIMARY KEY, v VARCHAR(32))"}))
        .send()
        .await
        .unwrap();
    assert_eq!(q_ddl.status(), 200);

    let q_ins = client
        .post(format!("{url_1}/v1/query"))
        .header(HEADER_CLUSTER, &cid)
        .header(HEADER_GENERATION, &generation)
        .json(&serde_json::json!({"sql": "INSERT INTO obs_native VALUES (1, 'hello')"}))
        .send()
        .await
        .unwrap();
    assert_eq!(q_ins.status(), 200);

    let q_err = client
        .post(format!("{url_1}/v1/query"))
        .header(HEADER_CLUSTER, &cid)
        .header(HEADER_GENERATION, &generation)
        .json(&serde_json::json!({"sql": "SELECT * FROM nonexistent_table_xyz"}))
        .send()
        .await
        .unwrap();
    assert_eq!(q_err.status(), 404);

    // Trigger an early gate() rejection (409 GENERATION_MISMATCH without cluster headers)
    // and verify gate() rejections are counted in HTTP RED + error Prometheus metrics!
    let q_mismatch = client
        .post(format!("{url_1}/v1/query"))
        .json(&serde_json::json!({"sql": "SELECT 1"}))
        .send()
        .await
        .unwrap();
    assert_eq!(q_mismatch.status(), 409);

    let after_m = client
        .get(format!("{metrics_url_1}/metrics"))
        .header("authorization", "Bearer scrape-secret")
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert_valid_prometheus_exposition(&after_m);
    assert!(after_m.contains("simpledb_http_requests_total{"));
    assert!(
        after_m.contains("simpledb_http_requests_total{role=\"primary\",route=\"/v1/query\",method=\"POST\",status_class=\"4xx\"}"),
        "missing 4xx /v1/query HTTP request metric:\n{after_m}"
    );
    assert!(after_m.contains("simpledb_http_request_duration_seconds_bucket{"));
    assert!(after_m.contains("simpledb_sql_query_duration_seconds_bucket{role=\"primary\",kind=\"ddl\""));
    assert!(after_m.contains("simpledb_sql_query_duration_seconds_bucket{role=\"primary\",kind=\"write\""));
    assert!(after_m.contains("simpledb_errors_total{role=\"primary\",category=\"not_found\"} 1"));
    assert!(
        after_m.contains("simpledb_errors_total{role=\"primary\",category=\"conflict\"} 1"),
        "missing conflict error metric for Native gate() 409 GENERATION_MISMATCH:\n{after_m}"
    );
    assert!(after_m.contains("simpledb_native_rpc_duration_seconds_bucket{"));
    assert!(after_m.contains("simpledb_plan_cache_misses_total{"));

    // 4. Admin cluster status, cluster overview, and runtime log-level reload
    let st_resp: Value = client
        .get(format!("{url_1}/v1/admin/cluster/status"))
        .header(HEADER_CLUSTER, &cid)
        .header(HEADER_GENERATION, &generation)
        .header("authorization", "Bearer native-adm-tok")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(st_resp["mode"], "native");
    assert_eq!(st_resp["info"]["node"], 1);
    assert!(st_resp["cache"].is_object());

    let ov_resp: Value = client
        .get(format!("{url_1}/v1/admin/cluster/overview"))
        .header(HEADER_CLUSTER, &cid)
        .header(HEADER_GENERATION, &generation)
        .header("authorization", "Bearer native-adm-tok")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ov_resp["mode"], "native");
    assert_eq!(ov_resp["reachable_nodes"], 3);
    assert_eq!(ov_resp["total_nodes"], 3);

    let ll_patch = client
        .patch(format!("{url_1}/v1/admin/diagnostics/log-level"))
        .header(HEADER_CLUSTER, &cid)
        .header(HEADER_GENERATION, &generation)
        .header("authorization", "Bearer native-adm-tok")
        .json(&serde_json::json!({"filter": "info,simpledb_consensus=warn"}))
        .send()
        .await
        .unwrap();
    assert_eq!(ll_patch.status(), 200);
    let ll_body: Value = ll_patch.json().await.unwrap();
    assert_eq!(ll_body["filter"], "info,simpledb_consensus=warn");

    // 5. Even when node 2 stops accepting SQL (draining), /v1/metrics must STILL return 200!
    running[&2].cluster.mark_sql_ready(false);
    let drain_m = client
        .get(format!("{url_2}/v1/metrics"))
        .send()
        .await
        .unwrap();
    assert_eq!(drain_m.status(), 200);

    // 6. Verify pre-bootstrap Native metrics listener serves /health (200), /ready (503),
    //    and auth-protected Raft /metrics (200) immediately BEFORE AppState is ready (no probe hang!).
    let (boot_tx, boot_rx) = tokio::sync::watch::channel(false);
    let boot_ln = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let boot_slot = simpledb_server::server::NativeMetricsSlot::new();
    let (boot_addr, boot_h) = simpledb_server::server::serve_native_metrics_listener(
        boot_ln,
        running[&2].cluster.clone(),
        boot_slot,
        Some("boot-secret".into()),
        64,
        boot_rx,
    )
    .unwrap();
    let boot_url = format!("http://{boot_addr}");
    let bh = client.get(format!("{boot_url}/health")).send().await.unwrap();
    assert_eq!(bh.status(), 200);
    let bh_j: Value = bh.json().await.unwrap();
    assert_eq!(bh_j["status"], "starting");
    let br = client.get(format!("{boot_url}/ready")).send().await.unwrap();
    assert_eq!(br.status(), 503);
    let bm_unauth = client.get(format!("{boot_url}/metrics")).send().await.unwrap();
    assert_eq!(bm_unauth.status(), 401);
    let bm_ok = client
        .get(format!("{boot_url}/metrics"))
        .header("authorization", "Bearer boot-secret")
        .send()
        .await
        .unwrap();
    assert_eq!(bm_ok.status(), 200);
    let bm_txt = bm_ok.text().await.unwrap();
    assert_valid_prometheus_exposition(&bm_txt);
    assert!(bm_txt.contains("simpledb_raft_groups_total{"));
    assert!(bm_txt.contains("simpledb_native_sql_ready{node_id=\"2\"} 0"));
    let _ = boot_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), boot_h).await;

    // Clean shutdown
    for node in running.into_values() {
        node.shutdown().await;
    }
    let _ = tokio::time::timeout(Duration::from_secs(5), sql_1).await;
    let _ = tokio::time::timeout(Duration::from_secs(5), sql_2).await;
    s3_task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn test_native_distributed_tracing_and_tail_sampling_e2e() {
    use axum::routing::post;
    use axum::Json;
    use simpledb_common::config::OtelConfig;
    use tokio::sync::Mutex;

    let (s3_endpoint, s3_task) = start_mock_s3().await;

    // Mock OTLP /v1/traces collector collecting spans across all 3 Native Raft nodes
    let collected: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let otlp_app = Router::new()
        .route(
            "/v1/traces",
            post(
                |State(st): State<Arc<Mutex<Vec<Value>>>>, Json(v): Json<Value>| async move {
                    if let Some(rs) = v["resourceSpans"].as_array() {
                        let mut g = st.lock().await;
                        for r in rs {
                            if let Some(ss) = r["scopeSpans"].as_array() {
                                for s in ss {
                                    if let Some(arr) = s["spans"].as_array() {
                                        for sp in arr {
                                            g.push(sp.clone());
                                        }
                                    }
                                }
                            }
                        }
                    }
                    StatusCode::OK
                },
            ),
        )
        .with_state(collected.clone());
    let otlp_ln = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let otlp_url = format!("http://{}", otlp_ln.local_addr().unwrap());
    let otlp_task = tokio::spawn(async move {
        let _ = axum::serve(otlp_ln, otlp_app).await;
    });

    let mut spec =
        ClusterSpec::parse(include_bytes!("../../../deploy/native/cluster.example.json")).unwrap();
    spec.nodes.truncate(3);
    let mut sql_addrs = BTreeMap::new();
    for node in &mut spec.nodes {
        let internal_addr = reserve_port();
        let sql_addr = reserve_port();
        node.internal = format!("http://{internal_addr}");
        node.sql = format!("http://{sql_addr}");
        sql_addrs.insert(node.id, sql_addr);
    }
    let spec = Arc::new(spec);
    let data_root = tempfile::tempdir().unwrap();

    let obj_store = ObjectStoreClient::new(&ObjectStoreConfig::S3(S3Config {
        bucket: "simpledb-trace-test".into(),
        prefix: "cluster-trace".into(),
        region: "us-east-1".into(),
        endpoint: Some(s3_endpoint),
        access_key_id: Some("test-ak".into()),
        secret_access_key: Some("test-sk".into()),
        enable_virtual_host_style: false,
    }))
    .unwrap();

    let mut running = BTreeMap::new();
    for id in 1..=3u64 {
        let opts = Options {
            spec: spec.clone(),
            dir: data_root.path().join(format!("node-{id}")),
            node: id,
            bootstrap: true,
            internal_bind: None,
            key: vec![77; 32],
            tls: None,
        };
        running.insert(
            id,
            native::start_with_store(opts, obj_store.clone())
                .await
                .unwrap(),
        );
    }

    timeout(Duration::from_secs(25), async {
        loop {
            if let Ok(r) = running[&1].cluster.recovery().await
                && r.active.is_some()
                && r.ready.is_some()
            {
                break;
            }
            sleep(Duration::from_millis(80)).await;
        }
    })
    .await
    .expect("native DR baseline should publish");

    let auth = AuthConfig {
        auth_enabled: false,
        admin_token: Some("adm".into()),
    };
    let mut sql_tasks = Vec::new();
    for id in 1..=3u64 {
        // Hybrid sampling: sample_ratio = 0.0, always_sample_errors = true, always_sample_slow_queries = true.
        // Incoming traceparent flag `01` is honored; unsampled `00` fast OK queries are dropped;
        // unsampled `00` errors are tail-sampled!
        let opts = ServerOptions {
            diagnostics: DiagnosticsConfig {
                slow_query_threshold_ms: 60_000,
                ..DiagnosticsConfig::default()
            },
            otel: Some(OtelConfig {
                otlp_traces_endpoint: Some(otlp_url.clone()),
                service_name: format!("simpledb-native-node-{id}"),
                flush_interval_ms: 80,
                sample_ratio: 0.0,
                always_sample_errors: true,
                always_sample_slow_queries: true,
                ..OtelConfig::default()
            }),
            ..ServerOptions::default()
        };
        sql_tasks.push(
            simpledb_router::native::http::start_with_options(
                &running[&id],
                Some(sql_addrs[&id]),
                None,
                auth.clone(),
                opts,
            )
            .await
            .unwrap(),
        );
    }

    let client = reqwest::Client::new();
    let url_1 = format!("http://{}", sql_addrs[&1]);
    let url_2 = format!("http://{}", sql_addrs[&2]);
    let url_3 = format!("http://{}", sql_addrs[&3]);

    timeout(Duration::from_secs(20), async {
        loop {
            let ok1 = client.get(format!("{url_1}/v1/ready")).send().await.is_ok_and(|r| r.status() == 200);
            let ok2 = client.get(format!("{url_2}/v1/ready")).send().await.is_ok_and(|r| r.status() == 200);
            let ok3 = client.get(format!("{url_3}/v1/ready")).send().await.is_ok_and(|r| r.status() == 200);
            if ok1 && ok2 && ok3 {
                break;
            }
            sleep(Duration::from_millis(80)).await;
        }
    })
    .await
    .expect("all 3 native SQL nodes ready");

    let cid = spec.identity.cluster_uuid.to_string();
    let generation = spec.identity.generation.to_string();

    // 1. Sampled request (`-01`) sent across all 3 nodes so at least one node forwards via inter-node RPC to a remote Raft leader!
    let sampled_tid = "aa11223344556677889900aabbccddee";
    let sampled_parent = "1122334455667788";
    let sampled_tp = format!("00-{sampled_tid}-{sampled_parent}-01");

    let ddl = client
        .post(format!("{url_1}/v1/query"))
        .header(HEADER_CLUSTER, &cid)
        .header(HEADER_GENERATION, &generation)
        .header("traceparent", &sampled_tp)
        .json(&serde_json::json!({"sql": "CREATE TABLE dist_trace_t (id INT PRIMARY KEY, v VARCHAR(32))"}))
        .send()
        .await
        .unwrap();
    assert_eq!(ddl.status(), 200);

    // Send writes through node 1, node 2, and node 3 with the same sampled trace_id so non-leader nodes
    // must invoke remote RPCs (`simpledb.native.rpc.client` -> `simpledb.native.rpc.server`)!
    for (idx, u) in [(1, &url_1), (2, &url_2), (3, &url_3)] {
        let r = client
            .post(format!("{u}/v1/query"))
            .header(HEADER_CLUSTER, &cid)
            .header(HEADER_GENERATION, &generation)
            .header("traceparent", &sampled_tp)
            .json(&serde_json::json!({"sql": format!("INSERT INTO dist_trace_t VALUES ({idx}, 'n{idx}')")}))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 200);
    }

    // 2. Unsampled fast OK request (`-00`) with sample_ratio = 0.0 -> must NOT be exported!
    let dropped_tid = "bb11223344556677889900aabbccddee";
    let dropped_tp = format!("00-{dropped_tid}-2233445566778899-00");
    let fast_ok = client
        .post(format!("{url_1}/v1/query"))
        .header(HEADER_CLUSTER, &cid)
        .header(HEADER_GENERATION, &generation)
        .header("traceparent", &dropped_tp)
        .json(&serde_json::json!({"sql": "SELECT 1"}))
        .send()
        .await
        .unwrap();
    assert_eq!(fast_ok.status(), 200);

    // 3. Unsampled ERROR request (`-00`) with always_sample_errors = true -> MUST be tail-sampled & exported!
    let err_tid = "cc11223344556677889900aabbccddee";
    let err_parent = "3344556677889900";
    let err_tp = format!("00-{err_tid}-{err_parent}-00");
    let err_resp = client
        .post(format!("{url_1}/v1/query"))
        .header(HEADER_CLUSTER, &cid)
        .header(HEADER_GENERATION, &generation)
        .header("traceparent", &err_tp)
        .json(&serde_json::json!({"sql": "SELECT * FROM no_such_tail_sample_tbl"}))
        .send()
        .await
        .unwrap();
    assert_eq!(err_resp.status(), 404);

    // Wait for 80ms OTLP flush interval across all 3 nodes
    sleep(Duration::from_millis(450)).await;

    let spans = collected.lock().await;
    let sampled_names: Vec<&str> = spans
        .iter()
        .filter(|s| s["traceId"] == sampled_tid)
        .filter_map(|s| s["name"].as_str())
        .collect();
    assert!(
        sampled_names.contains(&"simpledb.query"),
        "expected simpledb.query span; got {sampled_names:?}"
    );
    assert!(
        sampled_names.contains(&"simpledb.native.commit"),
        "expected simpledb.native.commit span; got {sampled_names:?}"
    );
    assert!(
        sampled_names.contains(&"simpledb.native.rpc.client"),
        "expected cross-node simpledb.native.rpc.client span; got {sampled_names:?}"
    );
    assert!(
        sampled_names.contains(&"simpledb.native.rpc.server"),
        "expected remote-node simpledb.native.rpc.server span; got {sampled_names:?}"
    );

    // Verify client->server RPC span linkage: at least one rpc.server span's parentSpanId equals an rpc.client span's spanId!
    let client_span_ids: std::collections::HashSet<&str> = spans
        .iter()
        .filter(|s| s["traceId"] == sampled_tid && s["name"] == "simpledb.native.rpc.client")
        .filter_map(|s| s["spanId"].as_str())
        .collect();
    let linked_server = spans.iter().any(|s| {
        s["traceId"] == sampled_tid
            && s["name"] == "simpledb.native.rpc.server"
            && s["parentSpanId"]
                .as_str()
                .is_some_and(|pid| client_span_ids.contains(pid))
    });
    assert!(
        linked_server,
        "expected remote simpledb.native.rpc.server span linked to simpledb.native.rpc.client span"
    );

    // Verify unsampled fast OK query was dropped
    assert!(
        !spans.iter().any(|s| s["traceId"] == dropped_tid),
        "unsampled fast OK trace {dropped_tid} should have been dropped when sample_ratio=0.0"
    );

    // Verify unsampled error query was tail-sampled!
    let err_span = spans
        .iter()
        .find(|s| s["traceId"] == err_tid && s["name"] == "simpledb.query")
        .expect("unsampled error trace must be tail-sampled when always_sample_errors=true");
    assert_eq!(err_span["parentSpanId"], err_parent);
    drop(spans);

    // Verify Prometheus reports exported OTel spans
    let m1 = client
        .get(format!("{url_1}/v1/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(m1.contains("simpledb_otel_spans_exported_total{"));

    for node in running.into_values() {
        node.shutdown().await;
    }
    for h in sql_tasks {
        let _ = tokio::time::timeout(Duration::from_secs(5), h).await;
    }
    otlp_task.abort();
    s3_task.abort();
}
