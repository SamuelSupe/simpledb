use serde_json::{Value, json};
use simpledb_common::config::{
    AuthConfig, DiagnosticsConfig, ObjectStoreConfig, StorageConfig, TxnConfig,
};
use simpledb_server::{ServerOptions, start_primary_node_with_options};
use std::collections::HashSet;
use std::time::Duration;
use tokio::time::{sleep, timeout};

/// Strict Prometheus Text Exposition v0.0.4 validator:
/// verifies every sample is preceded by `# TYPE`, headers are never duplicated,
/// and metric families are strictly contiguous (never interleaved).
fn assert_valid_prometheus_exposition(text: &str) {
    let mut seen_help: HashSet<String> = HashSet::new();
    let mut seen_type: HashSet<String> = HashSet::new();
    let mut closed_families: HashSet<String> = HashSet::new();
    let mut current_family: Option<String> = None;

    for (lineno, raw) in text.lines().enumerate() {
        let line = raw.trim();
        if line.is_empty() {
            continue;
        }
        if let Some(rest) = line.strip_prefix("# HELP ") {
            let fam = rest.split_whitespace().next().unwrap().to_owned();
            assert!(
                seen_help.insert(fam.clone()),
                "line {}: duplicate # HELP for family '{fam}'",
                lineno + 1
            );
            if current_family.as_deref() != Some(fam.as_str()) {
                if let Some(prev) = current_family.take() {
                    closed_families.insert(prev);
                }
                assert!(
                    !closed_families.contains(&fam),
                    "line {}: interleaved metric family '{fam}'",
                    lineno + 1
                );
                current_family = Some(fam);
            }
            continue;
        }
        if let Some(rest) = line.strip_prefix("# TYPE ") {
            let fam = rest.split_whitespace().next().unwrap().to_owned();
            assert!(
                seen_type.insert(fam.clone()),
                "line {}: duplicate # TYPE for family '{fam}'",
                lineno + 1
            );
            if current_family.as_deref() != Some(fam.as_str()) {
                if let Some(prev) = current_family.take() {
                    closed_families.insert(prev);
                }
                assert!(
                    !closed_families.contains(&fam),
                    "line {}: interleaved metric family '{fam}'",
                    lineno + 1
                );
                current_family = Some(fam);
            }
            continue;
        }
        if line.starts_with('#') {
            continue;
        }
        let metric_name = line
            .split(|c: char| c == '{' || c.is_ascii_whitespace())
            .next()
            .unwrap();
        let cur = current_family
            .as_deref()
            .unwrap_or_else(|| panic!("line {}: sample '{metric_name}' before any # TYPE", lineno + 1));
        let matches_cur = metric_name == cur
            || metric_name
                .strip_prefix(cur)
                .is_some_and(|suf| matches!(suf, "_bucket" | "_sum" | "_count"));
        assert!(
            matches_cur,
            "line {}: interleaved sample '{metric_name}' inside family '{cur}'",
            lineno + 1
        );
    }
}

#[tokio::test]
async fn test_dba_diagnostics_statements_processlist_kill_explain_and_status_e2e() {
    let dir = tempfile::tempdir().unwrap();
    let scfg = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs {
            root: dir.path().to_string_lossy().into_owned(),
        },
        group_commit_interval_ms: 2,
        ..StorageConfig::default()
    };
    let node = start_primary_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "cell-diag",
        scfg,
        TxnConfig::default(),
        AuthConfig {
            auth_enabled: false,
            admin_token: Some("diag-adm".into()),
        },
        ServerOptions {
            diagnostics: DiagnosticsConfig {
                slow_query_threshold_ms: 0,
                max_statement_digests: 128,
                ..DiagnosticsConfig::default()
            },
            ..ServerOptions::default()
        },
    )
    .await
    .unwrap();

    let http = reqwest::Client::new();
    let base = node.url();

    // 1. Setup table & seed rows
    let r = http
        .post(format!("{base}/v1/query"))
        .json(&json!({"sql": "CREATE TABLE diag_t (id INT PRIMARY KEY, v VARCHAR(64))"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);

    for i in 1..=5 {
        let r = http
            .post(format!("{base}/v1/query"))
            .json(&json!({"sql": format!("INSERT INTO diag_t VALUES ({i}, 'secret_pii_{i}')")}))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 200);
    }

    // Run 3 literal-varying SELECTs + 1 explicit traceparent + 1 error
    let slow_tid = "7711223344556677889900aabbccddee";
    let slow_tp = format!("00-{slow_tid}-0011223344556677-01");
    for i in 1..=3 {
        let r = http
            .post(format!("{base}/v1/query"))
            .header("traceparent", &slow_tp)
            .json(&json!({"sql": format!("SELECT v FROM diag_t WHERE id = {i}")}))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 200);
    }

    let err_r = http
        .post(format!("{base}/v1/query"))
        .header("traceparent", &slow_tp)
        .json(&json!({"sql": "SELECT * FROM no_such_diag_tbl_xyz"}))
        .send()
        .await
        .unwrap();
    assert_eq!(err_r.status(), 404);

    // Verify auto-generated trace_id consistency when OTel is DISABLED (no incoming traceparent)
    let auto_r = http
        .post(format!("{base}/v1/query"))
        .json(&json!({"sql": "SELECT COUNT(*) FROM diag_t"}))
        .send()
        .await
        .unwrap();
    assert_eq!(auto_r.status(), 200);
    let auto_tid = auto_r
        .headers()
        .get("x-db-trace-id")
        .and_then(|v| v.to_str().ok())
        .expect("response must include x-db-trace-id even with OTel disabled")
        .to_owned();

    // Verify prepared statement execution via /v1/execute records normalized SQL template (NOT stmt_id!)
    let prep_r: Value = http
        .post(format!("{base}/v1/prepare"))
        .json(&json!({"sql": "SELECT v FROM diag_t WHERE id = ?"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let stmt_id = prep_r["stmt_id"].as_str().unwrap().to_owned();
    let exec_r = http
        .post(format!("{base}/v1/execute"))
        .json(&json!({"stmt_id": stmt_id, "params": [1]}))
        .send()
        .await
        .unwrap();
    assert_eq!(exec_r.status(), 200);

    // 2. Verify Top-SQL statement digests & PII redaction via Admin API
    let stmts: Value = http
        .get(format!("{base}/v1/admin/diagnostics/statements?sort=calls&limit=20"))
        .header("authorization", "Bearer diag-adm")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let arr = stmts["statements"].as_array().unwrap();
    assert!(!arr.is_empty());

    // Prepared statement /v1/execute must NOT appear as random stmt_id in Top-SQL
    assert!(
        !arr.iter().any(|r| r["template_sql"].as_str() == Some(stmt_id.as_str())),
        "prepared statement stmt_id '{stmt_id}' leaked as template_sql into Top-SQL: {arr:?}"
    );
    // Auto-generated trace_id must match StatementDigestRow.last_trace_id (no split-brain when OTel off)
    let cnt_row = arr
        .iter()
        .find(|r| r["template_sql"].as_str().is_some_and(|t| t.contains("COUNT")))
        .expect("expected COUNT digest row");
    assert_eq!(cnt_row["last_trace_id"], auto_tid);

    // PII literals must be redacted into '?'
    for row in arr {
        let tmpl = row["template_sql"].as_str().unwrap();
        assert!(
            !tmpl.contains("secret_pii_"),
            "PII leaked into statement digest template: {tmpl}"
        );
    }

    // The 3 direct SELECTs + 1 prepared /v1/execute collapsed into ONE digest with calls == 4!
    let sel_row = arr
        .iter()
        .find(|r| {
            let t = r["template_sql"].as_str().unwrap().to_ascii_lowercase();
            t.contains("select") && t.contains("diag_t") && t.contains("where")
        })
        .unwrap_or_else(|| panic!("expected normalized SELECT digest in {arr:?}"));
    assert_eq!(sel_row["calls"], 4);
    assert!(sel_row["p95_ms"].as_f64().unwrap() >= 0.0);
    assert!(sel_row["p99_ms"].as_f64().unwrap() >= 0.0);

    // Errored query tracked with errors == 1
    let err_row = arr
        .iter()
        .find(|r| {
            r["template_sql"]
                .as_str()
                .unwrap()
                .to_ascii_lowercase()
                .contains("no_such_diag_tbl_xyz")
        })
        .unwrap_or_else(|| panic!("expected errored statement digest in {arr:?}"));
    assert_eq!(err_row["errors"], 1);

    // 3. Verify `information_schema.statement_stats` SQL view + multi-tenant isolation
    let is_stats: Value = http
        .post(format!("{base}/v1/query"))
        .json(&json!({"sql": "SELECT digest, template_sql, calls, errors, last_trace_id FROM information_schema.statement_stats"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        !is_stats["rows"].as_array().unwrap().is_empty(),
        "expected non-empty information_schema.statement_stats for default tenant"
    );

    // Create an isolated tenant and verify it cannot see default tenant's statement digests
    let created = http
        .post(format!("{base}/v1/admin/tenants"))
        .header("authorization", "Bearer diag-adm")
        .json(&json!({"slug": "iso_tenant"}))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), 201);
    let iso_stats: Value = http
        .post(format!("{base}/v1/query"))
        .header("x-db-tenant", "iso_tenant")
        .json(&json!({"sql": "SELECT template_sql FROM information_schema.statement_stats"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let iso_rows = iso_stats["rows"].as_array().unwrap();
    assert!(
        !iso_rows
            .iter()
            .any(|r| r[0].as_str().is_some_and(|s| s.contains("diag_t"))),
        "tenant iso_tenant must NOT see default tenant's statement_stats: {iso_rows:?}"
    );

    // 4. Verify enriched SlowQueryRecord (trace_id, digest, error, profile fields)
    let slow: Value = http
        .get(format!("{base}/v1/admin/diagnostics/slow-queries?limit=50"))
        .header("authorization", "Bearer diag-adm")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let slow_arr = slow["queries"].as_array().unwrap();
    let slow_sel = slow_arr
        .iter()
        .find(|q| q["trace_id"] == slow_tid && q["error"].is_null())
        .unwrap_or_else(|| panic!("expected enriched slow query with trace_id={slow_tid}: {slow_arr:?}"));
    assert!(slow_sel["digest"].as_str().is_some_and(|d| d.len() == 16));
    assert!(slow_sel["peak_mem_bytes"].is_u64());
    assert!(slow_sel["scan_rows"].is_u64());
    assert!(slow_arr.iter().any(|q| q["error"].as_str().is_some_and(|e| e.contains("no_such_diag_tbl_xyz"))));

    // 5. Verify statement stats reset
    let reset_resp: Value = http
        .post(format!("{base}/v1/admin/diagnostics/statements/reset"))
        .header("authorization", "Bearer diag-adm")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(reset_resp["reset"], true);
    assert!(reset_resp["cleared"].as_u64().unwrap() >= 1);
    let after_reset: Value = http
        .get(format!("{base}/v1/admin/diagnostics/statements"))
        .header("authorization", "Bearer diag-adm")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(after_reset["count"], 0);

    // 6. Verify Active Queries, SHOW [FULL] PROCESSLIST, information_schema.processlist,
    //    Prometheus `simpledb_active_queries`, and cooperative KILL QUERY (SQL + Admin HTTP)
    // Hold exclusive row lock on id = 1 in tx1
    let tx1: Value = http
        .post(format!("{base}/v1/tx/begin"))
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let tx1_id = tx1["tx_id"].as_str().unwrap().to_owned();
    let lock_r = http
        .post(format!("{base}/v1/query"))
        .json(&json!({"tx_id": tx1_id, "sql": "SELECT id FROM diag_t WHERE id = 1 FOR UPDATE"}))
        .send()
        .await
        .unwrap();
    assert_eq!(lock_r.status(), 200);

    // 6a. Spawn a blocked UPDATE, observe it via SHOW FULL PROCESSLIST & /v1/admin/diagnostics/queries,
    //     then kill it using SQL `KILL QUERY <id>`!
    let blocked_tid_1 = "8811223344556677889900aabbccddee";
    let blocked_tp_1 = format!("00-{blocked_tid_1}-1122334455667788-01");
    let http_c = http.clone();
    let base_c = base.clone();
    let blocked_task_1 = tokio::spawn(async move {
        http_c
            .post(format!("{base_c}/v1/query"))
            .header("traceparent", blocked_tp_1)
            .json(&json!({"sql": "UPDATE diag_t SET v = 'killed_by_sql' WHERE id = 1", "timeout_ms": 15000}))
            .send()
            .await
            .unwrap()
    });

    // Wait until blocked UPDATE shows up in active queries
    let qid_1 = timeout(Duration::from_secs(5), async {
        loop {
            let qs: Value = http
                .get(format!("{base}/v1/admin/diagnostics/queries"))
                .header("authorization", "Bearer diag-adm")
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if let Some(hit) = qs["queries"]
                .as_array()
                .and_then(|a| a.iter().find(|q| q["trace_id"] == blocked_tid_1))
            {
                break hit["query_id"].as_u64().unwrap();
            }
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("blocked UPDATE should appear in /v1/admin/diagnostics/queries");

    // Verify SHOW FULL PROCESSLIST and information_schema.processlist see it
    let pl: Value = http
        .post(format!("{base}/v1/query"))
        .json(&json!({"sql": "SHOW FULL PROCESSLIST"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(pl["columns"].as_array().unwrap().len(), 8);
    assert!(
        pl["rows"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r[0].as_i64() == Some(qid_1 as i64)
                && r[7].as_str().is_some_and(|s| s.contains("UPDATE diag_t"))),
        "SHOW FULL PROCESSLIST missing blocked query {qid_1}: {pl:?}"
    );

    let is_pl: Value = http
        .post(format!("{base}/v1/query"))
        .json(&json!({"sql": "SELECT id, state, info FROM information_schema.processlist"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        is_pl["rows"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r[0].as_i64() == Some(qid_1 as i64)
                && r[2].as_str().is_some_and(|s| s.contains("UPDATE diag_t"))),
        "information_schema.processlist missing blocked query {qid_1}: {is_pl:?}"
    );

    // Check Prometheus simpledb_active_queries >= 1 while blocked query is running
    let prom = http
        .get(format!("{base}/v1/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(
        prom.lines().any(|l| {
            l.starts_with("simpledb_active_queries{role=\"primary\"} ")
                && !l.ends_with(" 0")
        }),
        "expected non-zero simpledb_active_queries gauge during active blocked query"
    );

    // Issue SQL `KILL QUERY <qid_1>`
    let kill_sql_r = http
        .post(format!("{base}/v1/query"))
        .json(&json!({"sql": format!("KILL QUERY {qid_1}")}))
        .send()
        .await
        .unwrap();
    assert_eq!(kill_sql_r.status(), 200);

    // Blocked UPDATE must fail promptly with HTTP 408 / MySQL errno 1317 (QueryCancelled)
    let killed_resp_1 = timeout(Duration::from_secs(3), blocked_task_1)
        .await
        .expect("killed query should abort immediately")
        .unwrap();
    assert_eq!(killed_resp_1.status(), 408);
    let killed_body_1: Value = killed_resp_1.json().await.unwrap();
    assert_eq!(killed_body_1["error"]["code"], 1317);
    assert_eq!(killed_body_1["error"]["sql_state"], "70100");

    // 6b. Repeat with a second blocked UPDATE killed via Admin HTTP POST /v1/admin/diagnostics/queries/{id}/kill
    let blocked_tid_2 = "9911223344556677889900aabbccddee";
    let blocked_tp_2 = format!("00-{blocked_tid_2}-2233445566778899-01");
    let http_c2 = http.clone();
    let base_c2 = base.clone();
    let blocked_task_2 = tokio::spawn(async move {
        http_c2
            .post(format!("{base_c2}/v1/query"))
            .header("traceparent", blocked_tp_2)
            .json(&json!({"sql": "UPDATE diag_t SET v = 'killed_by_admin' WHERE id = 1", "timeout_ms": 15000}))
            .send()
            .await
            .unwrap()
    });

    let qid_2 = timeout(Duration::from_secs(5), async {
        loop {
            let qs: Value = http
                .get(format!("{base}/v1/admin/diagnostics/queries"))
                .header("authorization", "Bearer diag-adm")
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if let Some(hit) = qs["queries"]
                .as_array()
                .and_then(|a| a.iter().find(|q| q["trace_id"] == blocked_tid_2))
            {
                break hit["query_id"].as_u64().unwrap();
            }
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("second blocked UPDATE should appear");

    let kill_http: Value = http
        .post(format!("{base}/v1/admin/diagnostics/queries/{qid_2}/kill"))
        .header("authorization", "Bearer diag-adm")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(kill_http["killed"], true);
    assert_eq!(kill_http["query_id"], qid_2);

    let killed_resp_2 = timeout(Duration::from_secs(3), blocked_task_2)
        .await
        .expect("admin-killed query should abort immediately")
        .unwrap();
    assert_eq!(killed_resp_2.status(), 408);
    let killed_body_2: Value = killed_resp_2.json().await.unwrap();
    assert_eq!(killed_body_2["error"]["code"], 1317);
    assert_eq!(killed_body_2["error"]["sql_state"], "70100");

    // Verify Prometheus recorded the 2 cancelled queries under category="cancelled"
    let prom_after_kill = http
        .get(format!("{base}/v1/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(
        prom_after_kill.contains("simpledb_errors_total{role=\"primary\",category=\"cancelled\"} 2"),
        "expected cancelled error category counter = 2 in Prometheus"
    );

    // Audit log must record `query.kill`
    let audit: Value = http
        .get(format!("{base}/v1/admin/diagnostics/audit?limit=50"))
        .header("authorization", "Bearer diag-adm")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        audit["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["action"] == "query.kill" && e["outcome"] == "ok"),
        "expected query.kill audit event"
    );

    // Verify Prometheus output strictly conforms to v0.0.4 (contiguous metric families, no interleaving)
    assert_valid_prometheus_exposition(&prom_after_kill);

    // Release tx1
    let _ = http
        .post(format!("{base}/v1/tx/rollback"))
        .json(&json!({"tx_id": tx1_id}))
        .send()
        .await
        .unwrap();

    // 7. Verify enriched EXPLAIN ANALYZE output includes execution profile line
    let exp: Value = http
        .post(format!("{base}/v1/query"))
        .json(&json!({"sql": "EXPLAIN ANALYZE SELECT * FROM diag_t WHERE id >= 1"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let exp_txt = exp["rows"][0][0].as_str().unwrap();
    assert!(
        exp_txt.contains("actual time=") && exp_txt.contains("Execution Profile:")
            && exp_txt.contains("scan_visible_rows=")
            && exp_txt.contains("zonemap_blocks_skipped=")
            && exp_txt.contains("peak_mem_bytes="),
        "enriched EXPLAIN ANALYZE missing execution profile fields:\n{exp_txt}"
    );

    // 8. Verify enriched SHOW STATUS includes legacy + new Phase 4 counters
    let st: Value = http
        .post(format!("{base}/v1/query"))
        .json(&json!({"sql": "SHOW STATUS"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let names: std::collections::HashSet<&str> = st["rows"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|r| r[0].as_str())
        .collect();
    for expected in [
        "Visible_lsn",
        "Object_store_gets",
        "Block_cache_hits_l1",
        "Block_cache_hits_l2",
        "Block_cache_misses",
        "Scan_range_total",
        "Scan_mvcc_versions_skipped",
        "Active_txns",
        "Active_queries",
        "Held_locks",
        "Deadlocks_total",
        "Plan_cache_hits",
        "Plan_cache_misses",
    ] {
        assert!(
            names.contains(expected),
            "SHOW STATUS missing expected variable '{expected}'; got: {names:?}"
        );
    }

    // 9. Regression test: killing a backpressured streaming scan wakes producer promptly,
    //    clears active query registry, and surfaces QueryCancelled instead of silent truncation!
    let r = http
        .post(format!("{base}/v1/query"))
        .json(&json!({"sql": "CREATE TABLE stream_kill_t (id INT PRIMARY KEY, pad VARCHAR(128))"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let mut vals = Vec::with_capacity(600);
    for i in 1..=600 {
        vals.push(format!("({i}, 'payload_{i:04}_aaaaaaaaaaaaaaaaaaaaaaaaaaaa')"));
    }
    let bulk_ins = format!("INSERT INTO stream_kill_t VALUES {}", vals.join(","));
    let r = http
        .post(format!("{base}/v1/query"))
        .json(&json!({"sql": bulk_ins}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);

    let tenant = simpledb_common::TenantContext::default_tenant();
    let opts = simpledb_sql::QueryRequestOpts {
        database: "default".into(),
        timeout_ms: Some(30_000),
        ..Default::default()
    };
    let mut handle = node
        .state
        .sql()
        .try_execute_stream(&tenant, &opts, "SELECT id, pad FROM stream_kill_t", &[])
        .await
        .unwrap()
        .expect("expected streaming scan handle for single-table SELECT");

    // Wait until streaming producer is registered and blocked on full channel backpressure
    let stream_qid = timeout(Duration::from_secs(3), async {
        loop {
            let qs: Value = http
                .get(format!("{base}/v1/admin/diagnostics/queries"))
                .header("authorization", "Bearer diag-adm")
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if let Some(hit) = qs["queries"]
                .as_array()
                .and_then(|a| a.iter().find(|q| q["sql"].as_str().is_some_and(|s| s.contains("stream_kill_t"))))
            {
                break hit["query_id"].as_u64().unwrap();
            }
            sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .expect("backpressured streaming query must be visible in /v1/admin/diagnostics/queries");

    // Kill the backpressured streaming scan via admin HTTP endpoint
    let kill_s = http
        .post(format!("{base}/v1/admin/diagnostics/queries/{stream_qid}/kill"))
        .header("authorization", "Bearer diag-adm")
        .send()
        .await
        .unwrap();
    assert_eq!(kill_s.status(), 200);
    let kill_s_body: Value = kill_s.json().await.unwrap();
    assert_eq!(kill_s_body["killed"], true);

    // Producer task must wake immediately from tx.send().await and drop out of active queries
    timeout(Duration::from_secs(3), async {
        loop {
            let qs: Value = http
                .get(format!("{base}/v1/admin/diagnostics/queries"))
                .header("authorization", "Bearer diag-adm")
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            let still_there = qs["queries"]
                .as_array()
                .is_some_and(|a| a.iter().any(|q| q["query_id"] == stream_qid));
            if !still_there {
                break;
            }
            sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .expect("killed backpressured streaming producer must exit promptly and release active query slot");

    // Consumer polling next_batch() must receive QueryCancelled (never silently truncate at buffered EOF!)
    let next = handle.next_batch().await;
    assert!(
        matches!(next, Some(Err(simpledb_common::DbError::QueryCancelled(_)))),
        "expected Some(Err(QueryCancelled)) from killed stream handle, got: {:?}",
        next.map(|r| r.map(|b| b.rows.len()))
    );

    node.shutdown().await;
}
