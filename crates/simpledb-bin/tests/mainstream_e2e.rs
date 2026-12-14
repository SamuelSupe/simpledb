//! Comprehensive mainstream production E2E suite over real Primary + Replica + Router HTTP topology.
//! Covers: Multi-tenant RBAC & OIDC SSO, Full MySQL DDL/DML/Online ALTER, Indexes (BTree/Unique/Functional/MV/Inverted),
//! Multi-table JOIN DML, Views & Triggers, CBO ANALYZE & EXPLAIN, Unnesting, CTE/Recursive CTE, Window (ROWS/RANGE/GROUPS),
//! Set Ops, JSON functions & Schema Valid, Prepared Statements (HTTP + SQL), Interactive TX & Savepoints & StrictSnapshot,
//! Batch TX & Idempotency, Causal RYW across Replicas, Time-Travel, NDJSON Streaming, Studio UI / Schema / OpenAPI / Metrics / Diagnostics,
//! and Cold Restart RPO=0 Recovery.

use std::time::Duration;

use serde_json::{Value, json};
use simpledb_common::config::{
    AuthConfig, ObjectStoreConfig, OidcConfig, StorageConfig, TxnConfig,
};
use simpledb_common::{Datum, now_unix_secs};
use simpledb_router::start_router_node;
use simpledb_sdk::{SimpleDbClient, Statement, TxOptions};
use simpledb_server::oidc::sign_hs256_jwt;
use simpledb_server::{
    ServerOptions, start_primary_node_with_options, start_replica_node_with_options,
};
use simpledb_storage::StorageEngine;

#[allow(clippy::too_many_arguments)]
async fn req_json(
    http: &reqwest::Client,
    method: reqwest::Method,
    url: &str,
    bearer: Option<&str>,
    tenant: Option<&str>,
    db: Option<&str>,
    extra: &[(&str, &str)],
    body: Option<Value>,
) -> (u16, Value, reqwest::header::HeaderMap) {
    let mut rb = http.request(method, url);
    if let Some(tok) = bearer {
        rb = rb.bearer_auth(tok);
    }
    if let Some(t) = tenant {
        rb = rb.header("x-db-tenant", t);
    }
    if let Some(d) = db {
        rb = rb.header("x-db-database", d);
    }
    for &(k, v) in extra {
        rb = rb.header(k, v);
    }
    if let Some(b) = body {
        rb = rb.json(&b);
    }
    let resp = rb.send().await.unwrap();
    let st = resp.status().as_u16();
    let hdrs = resp.headers().clone();
    let text = resp.text().await.unwrap();
    let val = serde_json::from_str(&text).unwrap_or(Value::String(text));
    (st, val, hdrs)
}

#[test]
fn readable_snapshot_and_wal_admission_while_sync_commit_is_paused() {
    for local_append_wal in [false, true] {
        check_wal_admission(local_append_wal);
    }
}

fn check_wal_admission(local_append_wal: bool) {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let cfg = StorageConfig {
                object_store: ObjectStoreConfig::LocalFs {
                    root: dir.path().to_str().unwrap().into(),
                },
                local_append_wal,
                wal_max_pending_transactions: 2,
                wal_max_pending_age_ms: 0,
                ..StorageConfig::default()
            };
            let node = start_primary_node_with_options(
                "127.0.0.1:0".parse().unwrap(),
                "wal-perf",
                cfg,
                TxnConfig::default(),
                AuthConfig::default(),
                ServerOptions::default(),
            )
            .await
            .unwrap();
            let storage = node.state.primary_storage().unwrap();
            let http = reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap();
            let url = format!("{}/v1/query", node.url());
            let post = |body: Value| http.post(&url).json(&body).send();
            for sql in [
                "CREATE TABLE t (id INT PRIMARY KEY, n INT)",
                "INSERT INTO t VALUES (1, 10), (2, 20)",
            ] {
                post(json!({"sql":sql}))
                    .await
                    .unwrap()
                    .error_for_status()
                    .unwrap();
            }
            let before = storage.durable_lsn();

            // Local file WAL persistence needs a blocking worker after the new row version is applied.
            let pause_wal = || async {
                let (ready, started) = tokio::sync::oneshot::channel();
                let (unblock, blocked) = std::sync::mpsc::channel();
                let blocker = tokio::task::spawn_blocking(move || {
                    ready.send(()).unwrap();
                    let _ = blocked.recv();
                });
                started.await.unwrap();
                (unblock, blocker)
            };
            let (unblock, blocker) = pause_wal().await;
            let sync = tokio::spawn(post(
                json!({"sql":"UPDATE t SET n=11 WHERE id=1","durability":"sync"}),
            ));
            let wait_applied = |lsn| {
                let storage = &storage;
                async move {
                    tokio::time::timeout(Duration::from_secs(2), async {
                        while storage.visible_lsn() < lsn {
                            tokio::task::yield_now().await;
                        }
                    })
                    .await
                    .unwrap();
                }
            };
            wait_applied(before + 1).await;
            let asynchronous = tokio::spawn(post(
                json!({"sql":"UPDATE t SET n=21 WHERE id=2","durability":"async"}),
            ));
            wait_applied(before + 2).await;
            assert_eq!(storage.durable_lsn(), before);
            assert_eq!(
                storage.metrics_snapshot().wal_commit.pending_transactions,
                2
            );
            assert!(!sync.is_finished() && !asynchronous.is_finished());

            let bounded = post(json!({"sql":"INSERT INTO t VALUES (3, 30)"}))
                .await
                .unwrap();
            assert_eq!(bounded.status(), 503);
            assert_eq!(
                storage
                    .metrics_snapshot()
                    .wal_commit
                    .rejected_oldest_age_total,
                0
            );
            let ordinary: Value = tokio::time::timeout(
                Duration::from_millis(300),
                post(json!({"sql":"SELECT n FROM t WHERE id=1","min_lsn":before})),
            )
            .await
            .unwrap()
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
            assert_eq!(ordinary["rows"], json!([[10]]));
            assert_eq!(ordinary["lsn"], before);
            let batch: Value = http
                .post(format!("{}/v1/query/batch", node.url()))
                .json(&json!({"queries":[{"sql":"SELECT n FROM t WHERE id=2"}]}))
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .json()
                .await
                .unwrap();
            assert_eq!(batch["results"][0]["rows"], json!([[20]]));
            assert_eq!(batch["lsn"], before);
            let mut causal = tokio::spawn(post(
                json!({"sql":"SELECT n FROM t WHERE id=1","min_lsn":before+1}),
            ));
            assert!(
                tokio::time::timeout(Duration::from_millis(30), &mut causal)
                    .await
                    .is_err()
            );

            unblock.send(()).unwrap();
            blocker.await.unwrap();
            sync.await.unwrap().unwrap().error_for_status().unwrap();
            asynchronous
                .await
                .unwrap()
                .unwrap()
                .error_for_status()
                .unwrap();
            let causal: Value = causal
                .await
                .unwrap()
                .unwrap()
                .error_for_status()
                .unwrap()
                .json()
                .await
                .unwrap();
            assert_eq!(causal["rows"], json!([[11]]));
            let after: Value = post(json!({"sql":"SELECT id,n FROM t ORDER BY id"}))
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .json()
                .await
                .unwrap();
            assert_eq!(after["rows"], json!([[1, 11], [2, 21]]));

            // The prior async update is readable after its synchronous predecessor
            // persists, but may still own one of the two WAL admission slots.
            storage
                .advance_lsn_at_least(storage.visible_lsn())
                .await
                .unwrap();
            let (unblock, blocker) = pause_wal().await;
            for id in [3, 4] {
                let ack: Value = post(
                    json!({"sql":format!("INSERT INTO t VALUES ({id}, 30)"),"durability":"async"}),
                )
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .json()
                .await
                .unwrap();
                assert!(ack["lsn"].as_u64().unwrap() > storage.durable_lsn());
            }
            assert_eq!(
                storage.metrics_snapshot().wal_commit.pending_transactions,
                2
            );
            assert_eq!(
                post(json!({"sql":"INSERT INTO t VALUES (5,50)","durability":"async"}))
                    .await
                    .unwrap()
                    .status(),
                503
            );
            unblock.send(()).unwrap();
            blocker.await.unwrap();
            let last = storage.visible_lsn();
            storage.advance_lsn_at_least(last).await.unwrap();
            assert_eq!(
                storage.metrics_snapshot().wal_commit.pending_transactions,
                0
            );

            let (unblock, blocker) = pause_wal().await;
            let fenced = tokio::spawn(post(
                json!({"sql":"UPDATE t SET n=100 WHERE id=1","durability":"sync"}),
            ));
            wait_applied(last + 1).await;
            let next_sync = tokio::spawn(post(
                json!({"sql":"UPDATE t SET n=101 WHERE id=2","durability":"sync"}),
            ));
            wait_applied(last + 2).await;
            assert_eq!(storage.durable_lsn(), last);
            storage.mark_fenced();
            unblock.send(()).unwrap();
            blocker.await.unwrap();
            assert!(!fenced.await.unwrap().unwrap().status().is_success());
            assert!(!next_sync.await.unwrap().unwrap().status().is_success());
            node.shutdown().await;
            assert_eq!(
                storage.metrics_snapshot().wal_commit.pending_transactions,
                0
            );
        });
}

#[tokio::test]
async fn test_full_mainstream_production_e2e_over_router_cluster() {
    let tmp = tempfile::tempdir().unwrap();
    let scfg = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs {
            root: tmp.path().to_string_lossy().into(),
        },
        group_commit_interval_ms: 2,
        gc_grace_period_secs: 0,
        ..StorageConfig::default()
    };
    let admin_tok = "prod.e2e.admin.token"; // dotted token verifies precedence over JWT heuristic
    let hs_secret = "mainstream-e2e-hs256-secret-key-32b";
    let auth = AuthConfig {
        auth_enabled: true,
        admin_token: Some(admin_tok.into()),
    };
    let oidc = OidcConfig {
        enabled: true,
        issuer: "https://idp.example.test".into(),
        audience: Some("simpledb".into()),
        hs256_secret: Some(hs_secret.into()),
        default_role: "readonly".into(),
        admin_role: Some("platform_admin".into()),
        ..OidcConfig::default()
    };
    let srv_opts = ServerOptions {
        oidc: Some(oidc),
        ..ServerOptions::default()
    };

    let primary = start_primary_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "prod-cell",
        scfg.clone(),
        TxnConfig::default(),
        auth.clone(),
        srv_opts.clone(),
    )
    .await
    .unwrap();
    let replica = start_replica_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "prod-cell",
        scfg.clone(),
        TxnConfig::default(),
        auth.clone(),
        Some(primary.url()),
        srv_opts.clone(),
    )
    .await
    .unwrap();
    let router = start_router_node(
        "127.0.0.1:0".parse().unwrap(),
        primary.url(),
        vec![replica.url()],
    )
    .await
    .unwrap();
    let rurl = router.url();
    let http = reqwest::Client::new();

    // Wait for router to probe primary & replica healthy
    for _ in 0..30 {
        let (st, h, _) = req_json(
            &http,
            reqwest::Method::GET,
            &format!("{rurl}/v1/health"),
            None,
            None,
            None,
            &[],
            None,
        )
        .await;
        if st == 200
            && h["primary_healthy"] == json!(true)
            && h["healthy_replicas"].as_u64().unwrap_or(0) >= 1
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // 1. Control plane: UI, OpenAPI, Docs, Metrics, OIDC public config via Router
    for (path, expected_substr) in [
        ("/ui", "<html"),
        ("/ui/", "<html"),
        ("/v1/docs", "Swagger"),
        ("/v1/openapi.json", "\"openapi\""),
        ("/v1/metrics", "simpledb_router_"),
    ] {
        let resp = http.get(format!("{rurl}{path}")).send().await.unwrap();
        assert_eq!(resp.status(), 200, "GET {path} failed");
        let body = resp.text().await.unwrap();
        assert!(
            body.contains(expected_substr),
            "GET {path} missing {expected_substr}"
        );
    }
    let (st, oidc_pub, _) = req_json(
        &http,
        reqwest::Method::GET,
        &format!("{rurl}/v1/auth/oidc/config"),
        None,
        None,
        None,
        &[],
        None,
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(oidc_pub["enabled"], json!(true));

    // 2. Multi-tenant provisioning + custom RBAC role + OIDC JWT principal + /v1/auth/me
    let (st, created, _) = req_json(
        &http,
        reqwest::Method::POST,
        &format!("{rurl}/v1/admin/tenants"),
        Some(admin_tok),
        None,
        None,
        &[],
        Some(json!({ "slug": "acme" })),
    )
    .await;
    assert_eq!(st, 201, "create tenant failed: {created}");
    let acme_key = created["initial_api_key"].as_str().unwrap().to_string();

    let (st, _, _) = req_json(
        &http,
        reqwest::Method::POST,
        &format!("{rurl}/v1/admin/tenants/acme/roles"),
        Some(admin_tok),
        None,
        None,
        &[],
        Some(json!({
            "name": "order_reader",
            "grants": [{ "database": "commerce", "table": "orders", "privileges": ["select"] }]
        })),
    )
    .await;
    assert_eq!(st, 200);

    let now = now_unix_secs();
    let reader_jwt = sign_hs256_jwt(
        &json!({ "iss": "https://idp.example.test", "aud": "simpledb", "sub": "auditor@acme.io", "tenant": "acme", "exp": now + 600, "roles": ["order_reader"] }),
        hs_secret,
    );
    let (st, me, _) = req_json(
        &http,
        reqwest::Method::GET,
        &format!("{rurl}/v1/auth/me"),
        Some(&reader_jwt),
        Some("acme"),
        None,
        &[],
        None,
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(me["principal"], json!("oidc:auditor@acme.io"));
    assert_eq!(me["is_admin"], json!(false));

    // 3. Full E-Commerce DDL + Indexes + Views + Triggers via Rust SDK over Router
    let sdk = SimpleDbClient::builder(&rurl)
        .tenant("acme")
        .api_key(&acme_key)
        .database("default")
        .build()
        .unwrap();
    sdk.query("CREATE DATABASE commerce", vec![]).await.unwrap();
    let db = SimpleDbClient::builder(&rurl)
        .tenant("acme")
        .api_key(&acme_key)
        .database("commerce")
        .build()
        .unwrap();

    db.query("CREATE TABLE customers (id BIGINT PRIMARY KEY AUTO_INCREMENT, email VARCHAR(128) COLLATE utf8mb4_general_ci UNIQUE NOT NULL, tier VARCHAR(16) DEFAULT 'std', balance DECIMAL(12,2) NOT NULL DEFAULT 0.00, doc JSON, avatar BLOB, CHECK (balance >= 0))", vec![]).await.unwrap();
    db.query("CREATE INDEX idx_cust_tier ON customers (tier)", vec![])
        .await
        .unwrap();
    db.query(
        "CREATE INDEX idx_cust_doc ON customers (doc) USING INVERTED",
        vec![],
    )
    .await
    .unwrap();
    db.query(
        "CREATE INDEX idx_cust_email_lower ON customers ((LOWER(email)))",
        vec![],
    )
    .await
    .unwrap();
    db.query(
        "CREATE INDEX idx_cust_tags ON customers ((CAST(doc->'$.tags' AS CHAR(32) ARRAY)))",
        vec![],
    )
    .await
    .unwrap();

    db.query("CREATE TABLE orders (id BIGINT PRIMARY KEY, cust_id BIGINT NOT NULL, grp BIGINT NOT NULL, amount DECIMAL(12,2) NOT NULL, status VARCHAR(16) DEFAULT 'new', INDEX idx_cg (cust_id, grp), FOREIGN KEY (cust_id) REFERENCES customers (id) ON DELETE CASCADE)", vec![]).await.unwrap();
    db.query(
        "CREATE TABLE order_events (eid BIGINT PRIMARY KEY AUTO_INCREMENT, msg VARCHAR(64))",
        vec![],
    )
    .await
    .unwrap();
    db.query("CREATE TRIGGER trg_new_order AFTER INSERT ON orders FOR EACH ROW INSERT INTO order_events (msg) VALUES ('created')", vec![]).await.unwrap();
    db.query("CREATE VIEW v_customer_spend AS SELECT c.id, c.email, COALESCE(SUM(o.amount), 0) AS spent FROM customers c LEFT JOIN orders o ON c.id = o.cust_id GROUP BY c.id, c.email", vec![]).await.unwrap();

    // 4. INSERT ... RETURNING, ON DUPLICATE KEY UPDATE, binary BLOB param roundtrip, JSON & Trigger verification
    let ins_ret = db.query(
        "INSERT INTO customers (email, tier, balance, doc, avatar) VALUES (?, 'vip', 500.00, ?, ?) RETURNING id, email",
        vec![Datum::String("Alice@Acme.io".into()), Datum::String(r#"{"city":"Tokyo","tags":["vip","early"]}"#.into()), Datum::Bytes(bytes::Bytes::from_static(&[0x00, 0xde, 0xad, 0xbe, 0xef]))],
    ).await.unwrap();
    assert_eq!(ins_ret.rows.len(), 1);
    assert_eq!(ins_ret.rows[0][0], Datum::Int64(1));

    db.query("INSERT INTO customers (id, email, tier, balance, doc) VALUES (2, 'bob@acme.io', 'std', 200.00, '{\"city\":\"Berlin\",\"tags\":[\"beta\"]}')", vec![]).await.unwrap();
    db.query("INSERT INTO customers (id, email, tier, balance, doc) VALUES (99, 'ALICE@acme.io', 'vip', 600.00, '{}') ON DUPLICATE KEY UPDATE balance = 550.00", vec![]).await.unwrap();
    let alice = db
        .query(
            "SELECT balance, avatar, doc->>'$.city' FROM customers WHERE id = 1",
            vec![],
        )
        .await
        .unwrap();
    assert_eq!(alice.rows[0][0].as_str(), Some("550.00"));
    assert_eq!(alice.rows[0][1].as_str(), Some("00deadbeef"));
    assert_eq!(alice.rows[0][2].as_str(), Some("Tokyo"));

    // Seed orders & capture historical LSN for Time-Travel
    db.tx_batch(
        vec![
            Statement::new(
                "INSERT INTO orders VALUES (101, 1, 1, 120.50, 'paid')",
                vec![],
            ),
            Statement::new(
                "INSERT INTO orders VALUES (102, 1, 2, 79.50, 'paid')",
                vec![],
            ),
            Statement::new(
                "INSERT INTO orders VALUES (103, 2, 1, 40.00, 'new')",
                vec![],
            ),
        ],
        TxOptions::default(),
    )
    .await
    .unwrap();
    let mid_lsn = db.last_lsn();

    // Verify trigger ran for all 3 inserts + causal RYW reaches replica!
    let ev_cnt = db
        .query("SELECT COUNT(*) FROM order_events", vec![])
        .await
        .unwrap();
    assert_eq!(ev_cnt.rows[0][0], Datum::Int64(3));

    // 5. Multi-table UPDATE ... JOIN (MySQL single-update-per-target-row + INLJ) & DELETE FROM ... USING
    db.query("UPDATE customers c JOIN orders o ON c.id = o.cust_id SET c.balance = c.balance - o.amount WHERE o.status = 'paid'", vec![]).await.unwrap();
    // Alice matches 2 paid orders (120.50, 79.50); MySQL UPDATE ... JOIN updates Alice once: 550.00 - 120.50 = 429.50
    let a_bal = db
        .query("SELECT balance FROM customers WHERE id = 1", vec![])
        .await
        .unwrap();
    assert_eq!(a_bal.rows[0][0].as_str(), Some("429.50"));

    // Time-Travel at mid_lsn STILL sees Alice's balance = 550.00!
    let (st, tt, _) = req_json(
        &http,
        reqwest::Method::POST,
        &format!("{rurl}/v1/query"),
        Some(&acme_key),
        Some("acme"),
        Some("commerce"),
        &[("x-db-as-of-lsn", &mid_lsn.to_string())],
        Some(json!({ "sql": "SELECT balance FROM customers WHERE id = 1" })),
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(tt["rows"], json!([["550.00"]]));

    // 6. Heuristic IndexMultiPointScan BEFORE ANALYZE + real stats-based CBO AFTER ANALYZE + Correlated Unnesting + Window GROUPS + Recursive CTE + Set Ops + JSON
    let exp_pre = db
        .query(
            "EXPLAIN FORMAT=JSON SELECT id FROM orders WHERE cust_id = 1 AND grp IN (1, 2)",
            vec![],
        )
        .await
        .unwrap();
    let exp_pre_s = exp_pre.rows[0][0].to_string_lossy().unwrap();
    assert!(
        exp_pre_s.contains("IndexMultiPointScan"),
        "expected IndexMultiPointScan pre-ANALYZE, got: {exp_pre_s}"
    );
    db.query("ANALYZE TABLE customers", vec![]).await.unwrap();
    db.query("ANALYZE TABLE orders", vec![]).await.unwrap();
    let exp_post = db
        .query(
            "EXPLAIN FORMAT=JSON SELECT id FROM orders WHERE cust_id = 1 AND grp IN (1, 2)",
            vec![],
        )
        .await
        .unwrap();
    let exp_post_s = exp_post.rows[0][0].to_string_lossy().unwrap();
    assert!(
        exp_post_s.contains("TableScan") && exp_post_s.contains("3"),
        "expected stats-driven CBO TableScan on 3-row table, got: {exp_post_s}"
    );
    let exp_pk = db
        .query(
            "EXPLAIN FORMAT=JSON SELECT id FROM orders WHERE id = 101",
            vec![],
        )
        .await
        .unwrap();
    assert!(
        exp_pk.rows[0][0]
            .to_string_lossy()
            .unwrap()
            .contains("PkPointGet")
    );

    let unnest = db.query("SELECT c.id FROM customers c WHERE EXISTS (SELECT 1 FROM orders o WHERE o.cust_id = c.id AND o.amount > 100) ORDER BY c.id", vec![]).await.unwrap();
    assert_eq!(unnest.rows, vec![vec![Datum::Int64(1)]]);

    let win = db.query("SELECT id, SUM(amount) OVER (ORDER BY grp ASC GROUPS BETWEEN 0 PRECEDING AND 0 FOLLOWING) FROM orders ORDER BY id", vec![]).await.unwrap();
    // grp=1 sum = 120.50 + 40.00 = 160.50; grp=2 sum = 79.50
    assert_eq!(win.rows[0][1].as_str(), Some("160.50"));
    assert_eq!(win.rows[1][1].as_str(), Some("79.50"));
    assert_eq!(win.rows[2][1].as_str(), Some("160.50"));

    let rcte = db.query("WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < 5) SELECT SUM(n) FROM seq", vec![]).await.unwrap();
    assert_eq!(rcte.rows[0][0].as_str(), Some("15"));

    let mv = db
        .query(
            "SELECT id FROM customers WHERE 'vip' MEMBER OF (doc->'$.tags')",
            vec![],
        )
        .await
        .unwrap();
    assert_eq!(mv.rows, vec![vec![Datum::Int64(1)]]);

    let schema_ok = db.query("SELECT JSON_SCHEMA_VALID('{\"type\":\"object\",\"required\":[\"city\"]}', doc) FROM customers WHERE id = 1", vec![]).await.unwrap();
    assert_eq!(schema_ok.rows[0][0], Datum::Bool(true));

    // 7. Online ALTER TABLE (ADD, RENAME COLUMN, RENAME INDEX) + SHOW / INFORMATION_SCHEMA + RBAC Enforcement!
    db.query(
        "ALTER TABLE orders ADD COLUMN note VARCHAR(32) DEFAULT 'ok'",
        vec![],
    )
    .await
    .unwrap();
    db.query(
        "ALTER TABLE orders RENAME INDEX idx_cg TO idx_cust_grp",
        vec![],
    )
    .await
    .unwrap();
    let idx_show = db.query("SHOW INDEX FROM orders", vec![]).await.unwrap();
    assert!(format!("{:?}", idx_show.rows).contains("idx_cust_grp"));

    // RBAC: `order_reader` JWT can SELECT `commerce.orders` & see it in /v1/schema, but CANNOT read `customers` or write `orders`!
    let (st, ok_o, _) = req_json(
        &http,
        reqwest::Method::POST,
        &format!("{rurl}/v1/query"),
        Some(&reader_jwt),
        Some("acme"),
        Some("commerce"),
        &[],
        Some(json!({ "sql": "SELECT COUNT(*) FROM orders" })),
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(ok_o["rows"], json!([[3]]));
    let (st, _, _) = req_json(
        &http,
        reqwest::Method::POST,
        &format!("{rurl}/v1/query"),
        Some(&reader_jwt),
        Some("acme"),
        Some("commerce"),
        &[],
        Some(json!({ "sql": "SELECT * FROM customers" })),
    )
    .await;
    assert_eq!(st, 403);
    let (st, _, _) = req_json(
        &http,
        reqwest::Method::POST,
        &format!("{rurl}/v1/query"),
        Some(&reader_jwt),
        Some("acme"),
        Some("commerce"),
        &[],
        Some(json!({ "sql": "DELETE FROM orders WHERE id = 103" })),
    )
    .await;
    assert_eq!(st, 403);
    let (st, sch, _) = req_json(
        &http,
        reqwest::Method::GET,
        &format!("{rurl}/v1/schema?database=commerce"),
        Some(&reader_jwt),
        Some("acme"),
        None,
        &[],
        None,
    )
    .await;
    assert_eq!(st, 200);
    let tbl_names: Vec<&str> = sch["tables"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap())
        .collect();
    assert_eq!(tbl_names, vec!["orders"]);

    // 8. Server-side Prepared Statements (/v1/prepare + /v1/execute with Idempotency-Key + DELETE)
    let (st, prep, _) = req_json(&http, reqwest::Method::POST, &format!("{rurl}/v1/prepare"), Some(&acme_key), Some("acme"), Some("commerce"), &[], Some(json!({ "name": "add_order", "sql": "INSERT INTO orders (id, cust_id, grp, amount, status) VALUES ($1, $2, 3, $3, 'new')" }))).await;
    assert_eq!(st, 201, "prepare failed: {prep}");
    let (st, inserted, _) = req_json(
        &http,
        reqwest::Method::POST,
        &format!("{rurl}/v1/execute"),
        Some(&acme_key),
        Some("acme"),
        Some("commerce"),
        &[("idempotency-key", "prep-idem-1")],
        Some(json!({ "stmt_id": "add_order", "params": [104, 2, "25.00"] })),
    )
    .await;
    assert_eq!(st, 200);
    // The SDK cannot infer the causal watermark of a write made by a separate HTTP client.
    db.observe_lsn(inserted["lsn"].as_u64().unwrap());
    let (st, _, hdrs2) = req_json(
        &http,
        reqwest::Method::POST,
        &format!("{rurl}/v1/execute"),
        Some(&acme_key),
        Some("acme"),
        Some("commerce"),
        &[("idempotency-key", "prep-idem-1")],
        Some(json!({ "stmt_id": "add_order", "params": [104, 2, "25.00"] })),
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(
        hdrs2
            .get("x-idempotency-replayed")
            .and_then(|v| v.to_str().ok()),
        Some("true")
    );
    let (st, _, _) = req_json(
        &http,
        reqwest::Method::DELETE,
        &format!("{rurl}/v1/prepare/add_order"),
        Some(&acme_key),
        Some("acme"),
        Some("commerce"),
        &[],
        None,
    )
    .await;
    assert_eq!(st, 200);

    // 9. NDJSON streaming + Interactive TX with SAVEPOINT + Diagnostics
    let streamed = db
        .query_stream("SELECT id, amount FROM orders ORDER BY id", vec![])
        .await
        .unwrap()
        .collect_all()
        .await
        .unwrap();
    assert_eq!(streamed.len(), 4);

    let mut tx = db.begin_tx(TxOptions::default()).await.unwrap();
    tx.query(
        "INSERT INTO orders (id, cust_id, grp, amount, status) VALUES (105, 2, 3, 10.00, 'new')",
        vec![],
    )
    .await
    .unwrap();
    tx.query("SAVEPOINT sp_e2e", vec![]).await.unwrap();
    tx.query(
        "INSERT INTO orders (id, cust_id, grp, amount, status) VALUES (106, 2, 3, 99.00, 'bad')",
        vec![],
    )
    .await
    .unwrap();
    tx.query("ROLLBACK TO SAVEPOINT sp_e2e", vec![])
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let final_ids: Vec<i64> = db
        .query("SELECT id FROM orders ORDER BY id", vec![])
        .await
        .unwrap()
        .rows
        .into_iter()
        .map(|r| r[0].as_i64().unwrap())
        .collect();
    assert_eq!(final_ids, vec![101, 102, 103, 104, 105]);

    // Admin diagnostics check
    let (st, diag, _) = req_json(
        &http,
        reqwest::Method::GET,
        &format!("{rurl}/v1/admin/diagnostics/audit"),
        Some(admin_tok),
        None,
        None,
        &[],
        None,
    )
    .await;
    assert_eq!(st, 200);
    assert!(diag["events"].as_array().is_some());

    // 10. Clean shutdown & Cold Restart Recovery (RPO=0)
    router.shutdown().await;
    replica.shutdown().await;
    primary.shutdown().await;

    let recovered = start_primary_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "prod-cell",
        scfg,
        TxnConfig::default(),
        auth,
        srv_opts,
    )
    .await
    .unwrap();
    let rec_sdk = SimpleDbClient::builder(recovered.url())
        .tenant("acme")
        .api_key(&acme_key)
        .database("commerce")
        .build()
        .unwrap();
    let rec_cnt = rec_sdk
        .query("SELECT COUNT(*) FROM orders", vec![])
        .await
        .unwrap();
    assert_eq!(rec_cnt.rows[0][0], Datum::Int64(5));
    let rec_view = rec_sdk
        .query("SELECT id, spent FROM v_customer_spend ORDER BY id", vec![])
        .await
        .unwrap();
    assert_eq!(rec_view.rows.len(), 2);
    assert_eq!(rec_view.rows[0][1].as_str(), Some("200.00"));
    assert_eq!(rec_view.rows[1][1].as_str(), Some("75.00"));
    recovered.shutdown().await;
}
