use std::time::Duration;

use reqwest::{Client, Response};
use serde_json::{Value, json};
use simpledb_common::config::{AuthConfig, ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_router::{RunningRouter, start_router_node};
use simpledb_server::{RunningNode, start_primary_node, start_replica_node};
use tempfile::TempDir;

struct TestCluster {
    _dir: TempDir,
    storage_cfg: StorageConfig,
    primary: Option<RunningNode>,
    replicas: Vec<RunningNode>,
    router: RunningRouter,
    client: Client,
}

impl TestCluster {
    async fn start(auth_cfg: AuthConfig, num_replicas: usize) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let storage_cfg = StorageConfig {
            object_store: ObjectStoreConfig::LocalFs {
                root: dir.path().to_string_lossy().to_string(),
            },
            group_commit_interval_ms: 2,
            gc_grace_period_secs: 0,
            replica_poll_interval_ms: 25,
            replica_lsn_wait_timeout_ms: 500,
            blob_inline_threshold_bytes: 256,
            ..StorageConfig::default()
        };
        let primary = start_primary_node(
            "127.0.0.1:0".parse().unwrap(),
            "cell-test",
            storage_cfg.clone(),
            TxnConfig::default(),
            auth_cfg.clone(),
        )
        .await
        .unwrap();
        let mut replicas = Vec::with_capacity(num_replicas);
        let mut replica_urls = Vec::with_capacity(num_replicas);
        for _ in 0..num_replicas {
            let r = start_replica_node(
                "127.0.0.1:0".parse().unwrap(),
                "cell-test",
                storage_cfg.clone(),
                TxnConfig::default(),
                AuthConfig {
                    auth_enabled: auth_cfg.auth_enabled,
                    admin_token: auth_cfg.admin_token.clone(),
                },
                Some(primary.url()),
            )
            .await
            .unwrap();
            replica_urls.push(r.url());
            replicas.push(r);
        }
        let router = start_router_node("127.0.0.1:0".parse().unwrap(), primary.url(), replica_urls)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(80)).await;
        Self {
            _dir: dir,
            storage_cfg,
            primary: Some(primary),
            replicas,
            router,
            client: Client::builder().no_gzip().no_zstd().build().unwrap(),
        }
    }

    fn url(&self) -> String {
        self.router.url()
    }

    async fn post(&self, path: &str, hdrs: &[(&str, &str)], body: &Value) -> Response {
        let mut r = self.client.post(format!("{}{path}", self.url())).json(body);
        for &(k, v) in hdrs {
            r = r.header(k, v);
        }
        r.send().await.unwrap()
    }

    async fn query_json(&self, hdrs: &[(&str, &str)], body: &Value) -> Value {
        let r = self.post("/v1/query", hdrs, body).await;
        assert_eq!(r.status(), 200);
        r.json().await.unwrap()
    }

    async fn shutdown(mut self) {
        self.router.shutdown().await;
        for r in self.replicas {
            r.shutdown().await;
        }
        if let Some(p) = self.primary.take() {
            p.shutdown().await;
        }
    }
}

fn hdr_str(r: &Response, name: &str) -> String {
    r.headers().get(name).unwrap().to_str().unwrap().to_string()
}

#[tokio::test]
async fn mysql_script_install_upgrade_page_and_stop_on_error() {
    let c = TestCluster::start(AuthConfig::default(), 1).await;
    let primary = &[("x-db-read-preference", "primary")];
    let setup = json!({"sql": "CREATE TABLE test_multi_sql (
        seq INT PRIMARY KEY, scriptSetId VARCHAR(64), KEY SCRIPT_TASK_ID (scriptSetId)
    ); INSERT INTO test_multi_sql VALUES (1, 'a;b'), (2, 'b'), (3, 'c');"});
    let key = &[("idempotency-key", "install-multi")];
    for _ in 0..2 {
        let created = c.query_json(key, &setup).await;
        assert_eq!(created["results"][1]["rows_affected"], 3);
        assert_eq!(created["rows_affected"], 3);
    }
    for other_sql in [
        "DELETE FROM test_multi_sql",
        "DELETE FROM test_multi_sql; SELECT 1",
    ] {
        let reused = c.post("/v1/query", key, &json!({"sql":other_sql})).await;
        assert!(!reused.status().is_success());
        let err = reused.json::<Value>().await.unwrap();
        assert!(
            err["error"]["message"]
                .as_str()
                .unwrap()
                .contains("Idempotency-Key")
        );
    }
    let upgrade = json!({"sql": "ALTER TABLE test_multi_sql DROP INDEX SCRIPT_TASK_ID;
        ALTER TABLE test_multi_sql ADD INDEX SCRIPT_SET_ID (scriptSetId);"});
    let upgraded = c.query_json(&[], &upgrade).await;
    assert_eq!(upgraded["results"].as_array().unwrap().len(), 2);
    let indexes = c
        .query_json(primary, &json!({"sql":"SHOW INDEX FROM test_multi_sql"}))
        .await;
    assert!(indexes.get("results").is_none());
    let names: Vec<_> = indexes["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r[2].as_str().unwrap())
        .collect();
    assert_eq!(names, ["PRIMARY", "SCRIPT_SET_ID"]);
    let page = c
        .query_json(
            &[],
            &json!({
                "sql": "SELECT seq, scriptSetId FROM test_multi_sql ORDER BY seq LIMIT 2 OFFSET 0;
                    SELECT COUNT('*') AS `totalCount` FROM test_multi_sql;",
                "min_lsn": upgraded["lsn"],
            }),
        )
        .await;
    let sets = page["results"].as_array().unwrap();
    assert_eq!(sets.len(), 2);
    assert_eq!(sets[0]["rows"], json!([[1, "a;b"], [2, "b"]]));
    assert_eq!(sets[1]["columns"][0]["name"], "totalCount");
    assert_eq!(sets[1]["rows"], json!([[3]]));
    let check = c
        .query_json(
            primary,
            &json!({"sql": "EXPLAIN SELECT seq FROM test_multi_sql WHERE scriptSetId = 'c';
        SELECT seq FROM test_multi_sql WHERE scriptSetId = 'c'"}),
        )
        .await;
    assert!(
        check["results"][0]["rows"][0][0]
            .as_str()
            .unwrap()
            .contains("SCRIPT_SET_ID")
    );
    assert_eq!(check["results"][1]["rows"], json!([[3]]));

    let fail = json!({"sql":"INSERT INTO test_multi_sql VALUES (4, 'ok');
        INSERT INTO test_multi_sql VALUES (1, 'duplicate');
        DELETE FROM test_multi_sql;"});
    for _ in 0..2 {
        let r = c
            .post("/v1/query", &[("idempotency-key", "fail-multi")], &fail)
            .await;
        assert_eq!(r.status(), 409);
        assert!(r.headers().contains_key("x-db-lsn"));
        let err = r.json::<Value>().await.unwrap();
        assert_eq!(err["error"]["code"], 1062);
        assert_eq!(err["error"]["statement_index"], 2);
    }
    let intact = c
        .query_json(
            primary,
            &json!({"sql":"SELECT * FROM test_multi_sql ORDER BY seq; -- ;"}),
        )
        .await;
    assert_eq!(
        intact["rows"],
        json!([[1, "a;b"], [2, "b"], [3, "c"], [4, "ok"]])
    );
    assert!(intact.get("results").is_none());
    let tables = (1..=26)
        .map(|i| format!("CREATE TABLE install_{i} (id INT PRIMARY KEY);"))
        .collect::<String>();
    let install = c.query_json(&[], &json!({"sql":tables})).await;
    assert_eq!(install["results"].as_array().unwrap().len(), 26);
    let list = c
        .query_json(primary, &json!({"sql":"SHOW TABLES LIKE 'install_%'"}))
        .await;
    assert_eq!(list["rows"].as_array().unwrap().len(), 26);
    c.shutdown().await;
}

#[tokio::test]
async fn mysql_script_routing_bindings_and_request_boundaries() {
    let c = TestCluster::start(AuthConfig::default(), 1).await;
    let db = simpledb_sdk::SimpleDbClient::builder(c.url())
        .build()
        .unwrap();
    let script = db
        .query(
            ";; SELECT 'a;b' AS `a;b`, ? /* ; ? */ ; -- ; ?
        SELECT 'x'';y', ?, $1; # trailing ;\n ;",
            vec![
                simpledb_common::Datum::Int64(1),
                simpledb_common::Datum::Int64(2),
            ],
        )
        .await
        .unwrap();
    assert_eq!(script.results.len(), 2);
    assert_eq!(script.results[0].columns[0].name, "a;b");
    assert_eq!(script.results[0].rows[0][1].as_i64(), Some(1));
    assert_eq!(script.results[1].rows[0][0].as_str(), Some("x';y"));
    assert_eq!(script.results[1].rows[0][1].as_i64(), Some(2));
    assert_eq!(script.results[1].rows[0][2].as_i64(), Some(1));
    let mixed = c
        .query_json(
            &[],
            &json!({"sql":"SELECT 1; CREATE TABLE mixed(id INT PRIMARY KEY);
        INSERT INTO mixed VALUES (7); SELECT id FROM mixed;"}),
        )
        .await;
    assert_eq!(mixed["node_role"], "primary");
    assert_eq!(mixed["results"][3]["rows"], json!([[7]]));
    assert!(matches!(
        db.query(
            "SELECT 1; INSERT INTO mixed VALUES (7); DELETE FROM mixed",
            vec![]
        )
        .await,
        Err(simpledb_sdk::SdkError::Server {
            code: 1062,
            statement_index: Some(2),
            ..
        })
    ));
    let begin = c
        .post("/v1/tx/begin", &[], &json!({}))
        .await
        .json::<Value>()
        .await
        .unwrap();
    let tx = begin["tx_id"].as_str().unwrap();
    let within = c
        .query_json(
            &[("x-tx-id", tx)],
            &json!({"sql":"INSERT INTO mixed VALUES (8); SELECT COUNT(*) FROM mixed"}),
        )
        .await;
    assert_eq!(within["results"][1]["rows"], json!([[2]]));
    assert!(
        c.post("/v1/tx/rollback", &[("x-tx-id", tx)], &json!({}))
            .await
            .status()
            .is_success()
    );
    let bad = c
        .post(
            "/v1/query",
            &[],
            &json!({"sql":"INSERT INTO mixed VALUES (9); SELECT * FROM ; DELETE FROM mixed;"}),
        )
        .await;
    let err = bad.json::<Value>().await.unwrap();
    assert_eq!(err["error"]["statement_index"], 2);
    assert_eq!(err["error"]["code"], 1064);
    let rows = c
        .query_json(
            &[("x-db-read-preference", "primary")],
            &json!({"sql":"SELECT id FROM mixed ORDER BY id"}),
        )
        .await;
    assert_eq!(rows["rows"], json!([[7], [9]]));
    let trigger = c
        .query_json(
            &[],
            &json!({"sql":"
        CREATE DATABASE script_db; USE script_db;
        CREATE TABLE script_log (id INT PRIMARY KEY);
        CREATE TABLE src (id INT PRIMARY KEY);
        CREATE TRIGGER log_ids AFTER INSERT ON src FOR EACH ROW BEGIN
          INSERT INTO script_log VALUES (NEW.id);
          INSERT INTO script_log VALUES (NEW.id + 1);
        END;
        INSERT INTO src VALUES (1); SELECT * FROM script_log ORDER BY id;
    "}),
        )
        .await;
    assert_eq!(trigger["new_database"], "script_db");
    assert_eq!(trigger["results"][6]["rows"], json!([[1], [2]]));

    let oversized = format!("DELETE FROM mixed;{}", "SELECT 1;".repeat(4096));
    let rejected = c.post("/v1/query", &[], &json!({"sql":oversized})).await;
    assert!(!rejected.status().is_success());
    let count = c
        .query_json(
            &[("x-db-read-preference", "primary")],
            &json!({"sql":"SELECT COUNT(*) FROM mixed"}),
        )
        .await;
    assert_eq!(count["rows"], json!([[2]]));
    c.shutdown().await;
}

#[tokio::test]
async fn test_cluster_read_write_splitting_and_causal_ryw() {
    let c = TestCluster::start(AuthConfig::default(), 2).await;
    let r_ddl = c.post("/v1/query", &[], &json!({"sql": "CREATE TABLE items (id BIGINT PRIMARY KEY, val VARCHAR(64), ver BIGINT)"})).await;
    assert_eq!(
        (r_ddl.status().as_u16(), hdr_str(&r_ddl, "x-db-node-role")),
        (200, "primary".into())
    );
    let r_ins = c
        .post(
            "/v1/query",
            &[],
            &json!({"sql": "INSERT INTO items (id, val, ver) VALUES (1, 'v0', 0)"}),
        )
        .await;
    assert_eq!(r_ins.status(), 200);

    let mut replica_served = 0usize;
    for ver in 1..=15i64 {
        let w = c.post("/v1/query", &[], &json!({"sql": "UPDATE items SET val = ?, ver = ? WHERE id = 1", "params": [format!("v{ver}"), ver]})).await;
        assert_eq!(
            (w.status().as_u16(), hdr_str(&w, "x-db-node-role")),
            (200, "primary".into())
        );
        let lsn = hdr_str(&w, "x-db-lsn");
        let r = c
            .post(
                "/v1/query",
                &[("x-db-min-lsn", &lsn)],
                &json!({"sql": "SELECT val, ver FROM items WHERE id = 1"}),
            )
            .await;
        assert_eq!(r.status(), 200);
        if hdr_str(&r, "x-db-node-role") == "replica" {
            replica_served += 1;
        }
        let body: Value = r.json().await.unwrap();
        assert_eq!(body["rows"][0], json!([format!("v{ver}"), ver]));
    }
    assert!(
        replica_served >= 10,
        "expected majority RYW reads on replicas, got {replica_served}/15"
    );

    // Verify pipelined read-only `/v1/query/batch` routes to Replicas!
    let br = c
        .post(
            "/v1/query/batch",
            &[],
            &json!({"queries": [
                {"sql": "SELECT val FROM items WHERE id = 1"},
                {"sql": "SELECT ver FROM items WHERE id = 1"}
            ]}),
        )
        .await;
    assert_eq!(
        (br.status().as_u16(), hdr_str(&br, "x-db-node-role")),
        (200, "replica".into())
    );
    let bb: Value = br.json().await.unwrap();
    assert_eq!(bb["results"][0]["rows"], json!([["v15"]]));
    assert_eq!(bb["results"][1]["rows"], json!([[15]]));
    c.shutdown().await;
}

#[tokio::test]
async fn test_cluster_interactive_tx_batch_tx_idempotency_and_time_travel() {
    let c = TestCluster::start(AuthConfig::default(), 1).await;
    c.query_json(
        &[],
        &json!({"sql": "CREATE TABLE accounts (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL)"}),
    )
    .await;
    let seed = c
        .post(
            "/v1/query",
            &[],
            &json!({"sql": "INSERT INTO accounts (id, balance) VALUES (1, 1000), (2, 1000)"}),
        )
        .await;
    let lsn_initial = hdr_str(&seed, "x-db-lsn");

    // 1. Interactive Transaction + Rollback + read-only interactive tx routing (C-6.7!)
    let begin_r: Value = c
        .post("/v1/tx/begin", &[], &json!({}))
        .await
        .json()
        .await
        .unwrap();
    let tx_id = begin_r["tx_id"].as_str().unwrap().to_string();
    c.query_json(
        &[("x-tx-id", &tx_id)],
        &json!({"sql": "UPDATE accounts SET balance = 0 WHERE id = 1"}),
    )
    .await;
    assert_eq!(
        c.query_json(
            &[("x-tx-id", &tx_id)],
            &json!({"sql": "SELECT balance FROM accounts WHERE id = 1"})
        )
        .await["rows"][0][0],
        json!(0)
    );
    c.post(
        "/v1/tx/rollback",
        &[("x-tx-id", &tx_id)],
        &json!({"tx_id": tx_id}),
    )
    .await;
    assert_eq!(
        c.query_json(
            &[("x-db-read-preference", "primary")],
            &json!({"sql": "SELECT balance FROM accounts WHERE id = 1"})
        )
        .await["rows"][0][0],
        json!(1000)
    );

    let ro_begin: Value = c
        .post("/v1/tx/begin", &[], &json!({"read_only": true}))
        .await
        .json()
        .await
        .unwrap();
    let ro_tx = ro_begin["tx_id"].as_str().unwrap().to_string();
    assert_eq!(
        c.query_json(
            &[("x-tx-id", &ro_tx)],
            &json!({"sql": "SELECT balance FROM accounts WHERE id = 1"})
        )
        .await["rows"][0][0],
        json!(1000)
    );
    c.post(
        "/v1/tx/rollback",
        &[("x-tx-id", &ro_tx)],
        &json!({"tx_id": ro_tx}),
    )
    .await;

    // 2. Single-RTT Batch Transaction
    let batch_body: Value = c
        .post(
            "/v1/tx/batch",
            &[],
            &json!({"statements": [
                {"sql": "UPDATE accounts SET balance = balance - ? WHERE id = 1", "params": [250]},
                {"sql": "UPDATE accounts SET balance = balance + ? WHERE id = 2", "params": [250]}
            ]}),
        )
        .await
        .json()
        .await
        .unwrap();
    let lsn_after = batch_body["commit_lsn"].as_u64().unwrap();

    // 3. Idempotency-Key retry protection (C-4.5!)
    let idem_key = uuid::Uuid::new_v4().to_string();
    assert_eq!(
        c.post(
            "/v1/query",
            &[("idempotency-key", &idem_key)],
            &json!({"sql": "UPDATE accounts SET balance = balance - 100 WHERE id = 1"})
        )
        .await
        .status(),
        200
    );
    let retry = c
        .post(
            "/v1/query",
            &[("idempotency-key", &idem_key)],
            &json!({"sql": "UPDATE accounts SET balance = balance - 100 WHERE id = 1"}),
        )
        .await;
    assert_eq!(
        (
            retry.status().as_u16(),
            hdr_str(&retry, "x-idempotency-replayed")
        ),
        (200, "true".into())
    );
    let bal_now = c
        .query_json(
            &[("x-db-min-lsn", &(lsn_after + 1).to_string())],
            &json!({"sql": "SELECT balance FROM accounts WHERE id = 1"}),
        )
        .await;
    assert_eq!(bal_now["rows"][0][0], json!(650));

    // 4. Time-Travel Historical Read & NDJSON Streaming
    let past = c
        .query_json(
            &[("x-db-as-of-lsn", &lsn_initial)],
            &json!({"sql": "SELECT balance FROM accounts WHERE id = 1"}),
        )
        .await;
    assert_eq!(past["rows"][0][0], json!(1000));
    let stream_text = c
        .post(
            "/v1/query/stream",
            &[],
            &json!({"sql": "SELECT id, balance FROM accounts ORDER BY id"}),
        )
        .await
        .text()
        .await
        .unwrap();
    assert_eq!(stream_text.lines().count(), 3);
    c.shutdown().await;
}

#[tokio::test]
async fn test_cluster_native_multitenancy_isolation_auth_quota_and_o1_drop() {
    let c = TestCluster::start(
        AuthConfig {
            auth_enabled: true,
            admin_token: Some("super-secret-admin".into()),
        },
        1,
    )
    .await;
    let admin = ("authorization", "Bearer super-secret-admin");
    assert_eq!(
        c.client
            .get(format!("{}/v1/admin/tenants", c.url()))
            .send()
            .await
            .unwrap()
            .status(),
        401
    );

    let alpha_key = c
        .post(
            "/v1/admin/tenants",
            &[admin],
            &json!({"slug": "tenant_alpha"}),
        )
        .await
        .json::<Value>()
        .await
        .unwrap()["initial_api_key"]
        .as_str()
        .unwrap()
        .to_string();
    let beta_key = c.post("/v1/admin/tenants", &[admin], &json!({
        "slug": "tenant_beta",
        "quota": {"max_qps": 3, "max_write_qps": 3, "max_concurrent_queries": 10, "max_active_txns": 10, "max_query_timeout_ms": 5000, "max_scan_rows": 10000, "max_storage_bytes": 104857600}
    })).await.json::<Value>().await.unwrap()["initial_api_key"].as_str().unwrap().to_string();
    let alpha_ro_key = c
        .post(
            "/v1/admin/tenants/tenant_alpha/keys",
            &[admin],
            &json!({"role": "read_only"}),
        )
        .await
        .json::<Value>()
        .await
        .unwrap()["api_key"]
        .as_str()
        .unwrap()
        .to_string();

    for (slug, key, secret) in [
        ("tenant_alpha", &alpha_key, "alpha_secret"),
        ("tenant_beta", &beta_key, "beta_secret"),
    ] {
        let auth = format!("Bearer {key}");
        let h = [("x-db-tenant", slug), ("authorization", auth.as_str())];
        c.query_json(
            &h,
            &json!({"sql": "CREATE TABLE users (id BIGINT PRIMARY KEY, secret VARCHAR(64))"}),
        )
        .await;
        c.query_json(
            &h,
            &json!({"sql": "INSERT INTO users (id, secret) VALUES (1, ?)", "params": [secret]}),
        )
        .await;
    }

    let ro_auth = format!("Bearer {alpha_ro_key}");
    assert_eq!(
        c.post(
            "/v1/query",
            &[("x-db-tenant", "tenant_alpha"), ("authorization", &ro_auth)],
            &json!({"sql": "INSERT INTO users (id, secret) VALUES (2, 'bad')"})
        )
        .await
        .status(),
        403
    );
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert_eq!(
        c.query_json(
            &[("x-db-tenant", "tenant_alpha"), ("authorization", &ro_auth)],
            &json!({"sql": "SELECT secret FROM users WHERE id = 1"})
        )
        .await["rows"],
        json!([["alpha_secret"]])
    );

    // Cross-tenant X-Tx-Id hijacking blocked with 403!
    let a_auth = format!("Bearer {alpha_key}");
    let b_auth = format!("Bearer {beta_key}");
    let tx_a: Value = c
        .post(
            "/v1/tx/begin",
            &[("x-db-tenant", "tenant_alpha"), ("authorization", &a_auth)],
            &json!({}),
        )
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(
        c.post(
            "/v1/query",
            &[
                ("x-db-tenant", "tenant_beta"),
                ("authorization", &b_auth),
                ("x-tx-id", tx_a["tx_id"].as_str().unwrap())
            ],
            &json!({"sql": "SELECT * FROM users"})
        )
        .await
        .status(),
        403
    );

    // Noisy-neighbor rate limiting on tenant_beta returns 429 without affecting tenant_alpha
    let mut hit_429 = false;
    for _ in 0..10 {
        if c.post(
            "/v1/query",
            &[
                ("x-db-tenant", "tenant_beta"),
                ("authorization", &b_auth),
                ("x-db-read-preference", "primary"),
            ],
            &json!({"sql": "SELECT secret FROM users WHERE id = 1"}),
        )
        .await
        .status()
            == 429
        {
            hit_429 = true;
            break;
        }
    }
    assert!(hit_429, "expected tenant_beta to hit 429");
    assert_eq!(
        c.post(
            "/v1/query",
            &[
                ("x-db-tenant", "tenant_alpha"),
                ("authorization", &a_auth),
                ("x-db-read-preference", "primary")
            ],
            &json!({"sql": "SELECT secret FROM users WHERE id = 1"})
        )
        .await
        .status(),
        200
    );

    // O(1) delete tenant_beta + physical compaction reclamation (deleted slug is removed -> 404)
    assert_eq!(
        c.client
            .delete(format!("{}/v1/admin/tenants/tenant_beta", c.url()))
            .header(admin.0, admin.1)
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    assert_eq!(
        c.post(
            "/v1/query",
            &[("x-db-tenant", "tenant_beta"), ("authorization", &b_auth)],
            &json!({"sql": "SELECT * FROM users"})
        )
        .await
        .status(),
        404
    );
    assert_eq!(
        c.post("/v1/admin/compact", &[admin], &json!({}))
            .await
            .status(),
        200
    );
    assert_eq!(
        c.query_json(
            &[("x-db-tenant", "tenant_alpha"), ("authorization", &a_auth)],
            &json!({"sql": "SELECT secret FROM users WHERE id = 1"})
        )
        .await["rows"],
        json!([["alpha_secret"]])
    );
    c.shutdown().await;
}

#[tokio::test]
async fn test_cluster_semistructured_json_http_native_and_primary_crash_recovery() {
    let mut c = TestCluster::start(AuthConfig::default(), 1).await;
    c.query_json(
        &[],
        &json!({"sql": "CREATE TABLE docs (id BIGINT PRIMARY KEY, meta JSON NOT NULL)"}),
    )
    .await;
    c.query_json(
        &[],
        &json!({"sql": "CREATE INDEX idx_meta_inv ON docs (meta) USING INVERTED"}),
    )
    .await;

    let long_bio = "cloud-native-rust-oltp-".repeat(20);
    let ins = c.post("/v1/query", &[], &json!({
        "sql": "INSERT INTO docs (id, meta) VALUES (1, ?)",
        "params": [{"author": {"name": "Alice", "country": "CN"}, "rating": 99.5, "tags": ["rust", "opendal", "jsonb"], "bio": long_bio}]
    })).await;
    assert_eq!(ins.status(), 200);
    let lsn = hdr_str(&ins, "x-db-lsn");

    let got = c.query_json(&[("x-db-min-lsn", &lsn)], &json!({
        "sql": "SELECT id, meta FROM docs WHERE meta->>'$.author.country' = 'CN' AND CAST(meta->'$.rating' AS DOUBLE) > 99"
    })).await;
    assert_eq!(got["rows"].as_array().unwrap().len(), 1);
    assert!(got["rows"][0][1].is_object());
    assert_eq!(got["rows"][0][1]["author"]["name"], json!("Alice"));

    // Simulate Primary crash & full cold recovery strictly from OpenDAL Object Storage
    let old_primary = c.primary.take().unwrap();
    let old_epoch = old_primary.state.sql().storage().writer_epoch();
    old_primary.shutdown().await;

    let recovered = start_primary_node(
        "127.0.0.1:0".parse().unwrap(),
        "cell-test",
        c.storage_cfg.clone(),
        TxnConfig::default(),
        AuthConfig::default(),
    )
    .await
    .unwrap();
    assert!(recovered.state.sql().storage().writer_epoch() > old_epoch);
    let after: Value = c.client.post(format!("{}/v1/query", recovered.url())).json(&json!({"sql": "SELECT meta->>'$.author.name' FROM docs WHERE meta->>'$.author.country' = 'CN'"})).send().await.unwrap().json().await.unwrap();
    assert_eq!(after["rows"], json!([["Alice"]]));
    recovered.shutdown().await;
    c.shutdown().await;
}

// Bug #7 & C-4.5: Concurrent duplicate Idempotency-Key executes strictly ONCE + bounded graceful cluster shutdown!
#[tokio::test]
async fn test_concurrent_idempotency_race_and_bounded_shutdown() {
    let c = TestCluster::start(AuthConfig::default(), 2).await;
    c.query_json(
        &[],
        &json!({"sql": "CREATE TABLE w (id BIGINT PRIMARY KEY, bal BIGINT)"}),
    )
    .await;
    c.query_json(&[], &json!({"sql": "INSERT INTO w VALUES (1, 100)"}))
        .await;
    let ik = uuid::Uuid::new_v4().to_string();
    let mut set = tokio::task::JoinSet::new();
    for _ in 0..6 {
        let (cl, url, ik) = (
            c.client.clone(),
            format!("{}/v1/query", c.url()),
            ik.clone(),
        );
        set.spawn(async move {
            cl.post(url)
                .header("idempotency-key", ik)
                .json(&json!({"sql": "UPDATE w SET bal = bal - 10 WHERE id = 1"}))
                .send()
                .await
                .unwrap()
                .status()
        });
    }
    while let Some(res) = set.join_next().await {
        assert_eq!(res.unwrap(), 200);
    }
    let bal = c
        .query_json(
            &[("x-db-read-preference", "primary")],
            &json!({"sql": "SELECT bal FROM w WHERE id = 1"}),
        )
        .await;
    assert_eq!(bal["rows"][0][0], json!(90));
    let t0 = std::time::Instant::now();
    c.shutdown().await;
    assert!(
        t0.elapsed() < Duration::from_secs(2),
        "cluster shutdown exceeded 2s"
    );
}
