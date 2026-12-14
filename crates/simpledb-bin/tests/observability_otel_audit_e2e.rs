use std::sync::Arc;
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::post;
use axum::{Json, Router};
use simpledb_common::config::{
    AuditSinkConfig, AuthConfig, ObjectStoreConfig, OtelConfig, StorageConfig, TxnConfig,
};
use simpledb_router::{RouterOptions, start_router_node_with_options};
use simpledb_server::{ServerOptions, compute_hmac_sha256_hex, start_primary_node_with_options};
use tokio::net::TcpListener;
use tokio::sync::Mutex;

#[derive(Default)]
struct CollectorState {
    webhooks: Mutex<Vec<(Option<String>, Vec<u8>)>>,
    otlp_logs: Mutex<Vec<serde_json::Value>>,
    otlp_traces: Mutex<Vec<serde_json::Value>>,
}

async fn rx_webhook(
    State(st): State<Arc<CollectorState>>,
    h: HeaderMap,
    body: Bytes,
) -> StatusCode {
    let sig = h
        .get("x-simpledb-signature")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    st.webhooks.lock().await.push((sig, body.to_vec()));
    StatusCode::OK
}

async fn rx_otlp_logs(
    State(st): State<Arc<CollectorState>>,
    Json(v): Json<serde_json::Value>,
) -> StatusCode {
    st.otlp_logs.lock().await.push(v);
    StatusCode::OK
}

async fn rx_otlp_traces(
    State(st): State<Arc<CollectorState>>,
    Json(v): Json<serde_json::Value>,
) -> StatusCode {
    st.otlp_traces.lock().await.push(v);
    StatusCode::OK
}

fn find_jsonl_files(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
    if let Ok(rd) = std::fs::read_dir(dir) {
        for e in rd.flatten() {
            let p = e.path();
            if p.is_dir() {
                find_jsonl_files(&p, out);
            } else if p.extension().is_some_and(|ext| ext == "jsonl") {
                out.push(p);
            }
        }
    }
}

#[tokio::test]
async fn test_audit_sinks_otel_tracing_and_openapi_e2e() {
    // 1. Start local mock Webhook + OTLP Collector
    let collector = Arc::new(CollectorState::default());
    let app = Router::new()
        .route("/webhook", post(rx_webhook))
        .route("/v1/logs", post(rx_otlp_logs))
        .route("/v1/traces", post(rx_otlp_traces))
        .with_state(collector.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let collector_addr = listener.local_addr().unwrap();
    let collector_url = format!("http://{collector_addr}");
    let collector_task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    // 2. Start Primary + Router with Audit Sinks (LocalFS JSONL + Webhook HMAC + OTLP Logs) + OTLP Traces
    let data_tmp = tempfile::tempdir().unwrap();
    let audit_tmp = tempfile::tempdir().unwrap();
    let webhook_secret = "simpledb-audit-hmac-secret";

    let scfg = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs {
            root: data_tmp.path().to_string_lossy().into(),
        },
        group_commit_interval_ms: 2,
        ..StorageConfig::default()
    };
    let primary = start_primary_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "cell-obs",
        scfg,
        TxnConfig::default(),
        AuthConfig {
            auth_enabled: false,
            admin_token: Some("adm-tok".into()),
        },
        ServerOptions {
            audit_sink: Some(AuditSinkConfig {
                object_store: Some(ObjectStoreConfig::LocalFs {
                    root: audit_tmp.path().to_string_lossy().into(),
                }),
                object_store_prefix: "audit".into(),
                webhook_url: Some(format!("{collector_url}/webhook")),
                webhook_secret: Some(webhook_secret.into()),
                otlp_logs_endpoint: Some(collector_url.clone()),
                flush_interval_ms: 100,
                batch_size: 16,
            }),
            otel: Some(OtelConfig {
                otlp_traces_endpoint: Some(collector_url.clone()),
                service_name: "simpledb-primary".into(),
                flush_interval_ms: 100,
            }),
            ..ServerOptions::default()
        },
    )
    .await
    .unwrap();

    let router = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        primary.url(),
        vec![],
        RouterOptions {
            admin_token: Some("adm-tok".into()),
            otel: Some(OtelConfig {
                otlp_traces_endpoint: Some(collector_url.clone()),
                service_name: "simpledb-router".into(),
                flush_interval_ms: 100,
            }),
            ..RouterOptions::default()
        },
    )
    .await
    .unwrap();

    let http = reqwest::Client::new();

    // 3. Verify OpenAPI 3.1.0 & Interactive Docs on BOTH Router and Primary
    for base in [router.url(), primary.url()] {
        let spec_resp = http
            .get(format!("{base}/v1/openapi.json"))
            .send()
            .await
            .unwrap();
        assert_eq!(spec_resp.status(), 200);
        let spec: serde_json::Value = spec_resp.json().await.unwrap();
        assert_eq!(spec["openapi"], "3.1.0");
        assert!(spec["paths"]["/v1/query"].is_object());
        assert!(spec["paths"]["/v1/router/topology"].is_object());

        let docs_resp = http.get(format!("{base}/v1/docs")).send().await.unwrap();
        assert_eq!(docs_resp.status(), 200);
        let html = docs_resp.text().await.unwrap();
        assert!(html.contains("/v1/openapi.json"));
    }

    // 4. Execute DDL + SELECT via Router with explicit W3C traceparent
    let incoming_trace_id = "4bf92f3577b34da6a3ce929d0e0e4736";
    let incoming_parent_span = "00f067aa0ba902b7";
    let tp = format!("00-{incoming_trace_id}-{incoming_parent_span}-01");

    let ddl_resp = http
        .post(format!("{}/v1/query", router.url()))
        .header("traceparent", &tp)
        .json(
            &serde_json::json!({ "sql": "CREATE TABLE obs_t (id INT PRIMARY KEY, v VARCHAR(32))" }),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(ddl_resp.status(), 200);
    assert_eq!(
        ddl_resp
            .headers()
            .get("x-db-trace-id")
            .and_then(|v| v.to_str().ok()),
        Some(incoming_trace_id),
        "response must echo W3C trace id"
    );

    // Also trigger an admin audit event (denied + allowed)
    let denied = http
        .get(format!("{}/v1/admin/tenants", primary.url()))
        .header("authorization", "Bearer wrong-token")
        .send()
        .await
        .unwrap();
    assert_eq!(denied.status(), 401);

    let created = http
        .post(format!("{}/v1/admin/tenants", primary.url()))
        .header("authorization", "Bearer adm-tok")
        .json(&serde_json::json!({ "slug": "obs_tenant" }))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), 201);

    // Wait for background flush intervals (100ms)
    tokio::time::sleep(Duration::from_millis(450)).await;

    // 5. Verify ObjectStore S3/LocalFS JSONL Audit Export
    let mut jsonl_files = Vec::new();
    find_jsonl_files(audit_tmp.path(), &mut jsonl_files);
    assert!(
        !jsonl_files.is_empty(),
        "expected audit JSONL file in object store"
    );
    jsonl_files.sort();
    let mut lines: Vec<serde_json::Value> = Vec::new();
    for path in &jsonl_files {
        let content = std::fs::read_to_string(path).unwrap();
        for l in content.lines().filter(|l| !l.trim().is_empty()) {
            lines.push(serde_json::from_str(l).unwrap());
        }
    }
    assert!(
        lines.iter().any(|e| e["action"] == "ddl.execute"),
        "DDL audit missing in JSONL: {lines:?}"
    );

    // 6. Verify Webhook HMAC-SHA256 Signed Delivery
    let webhooks = collector.webhooks.lock().await;
    assert!(!webhooks.is_empty(), "expected audit webhook delivery");
    for (sig, body) in webhooks.iter() {
        let expected = format!(
            "sha256={}",
            compute_hmac_sha256_hex(webhook_secret.as_bytes(), body)
        );
        assert_eq!(
            sig.as_deref(),
            Some(expected.as_str()),
            "HMAC-SHA256 signature mismatch"
        );
    }

    // 7. Verify OTLP/HTTP Logs Delivery
    let otlp_logs = collector.otlp_logs.lock().await;
    assert!(
        !otlp_logs.is_empty(),
        "expected OTLP /v1/logs audit payload"
    );
    let all_log_records: usize = otlp_logs
        .iter()
        .filter_map(|p| {
            p["resourceLogs"][0]["scopeLogs"][0]["logRecords"]
                .as_array()
                .map(Vec::len)
        })
        .sum();
    assert!(
        all_log_records >= 2,
        "expected >=2 OTLP log records, got {all_log_records}"
    );

    // 8. Verify Cross-Node OTLP Distributed Trace Linkage (Router -> Primary)
    let otlp_traces = collector.otlp_traces.lock().await;
    let mut router_span: Option<serde_json::Value> = None;
    let mut primary_span: Option<serde_json::Value> = None;
    for batch in otlp_traces.iter() {
        if let Some(spans) = batch["resourceSpans"][0]["scopeSpans"][0]["spans"].as_array() {
            for sp in spans {
                if sp["traceId"] == incoming_trace_id {
                    if sp["name"] == "router.forward" {
                        router_span = Some(sp.clone());
                    }
                    if sp["name"] == "simpledb.query" {
                        primary_span = Some(sp.clone());
                    }
                }
            }
        }
    }
    let r_sp = router_span.expect("expected router.forward OTLP span");
    let p_sp = primary_span.expect("expected simpledb.query OTLP span");
    assert_eq!(
        r_sp["parentSpanId"], incoming_parent_span,
        "router span must link to client traceparent"
    );
    assert_eq!(
        p_sp["parentSpanId"], r_sp["spanId"],
        "primary span must be direct child of router span"
    );

    // 9. Verify Prometheus audit export metrics
    let metrics_text = http
        .get(format!("{}/v1/metrics", primary.url()))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(metrics_text.contains("simpledb_audit_exported_total"));
    assert!(metrics_text.contains("simpledb_audit_dropped_total{role=\"primary\"} 0"));

    router.shutdown().await;
    primary.shutdown().await;
    collector_task.abort();
}
