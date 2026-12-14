use std::time::Duration;

use reqwest::Client;
use serde_json::{Value, json};
use simpledb_common::config::{AuthConfig, ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_router::start_router_node;
use simpledb_server::{start_primary_node, start_replica_node};

#[tokio::test]
async fn test_embedded_ui_and_structured_schema_e2e() {
    let dir = tempfile::tempdir().unwrap();
    let scfg = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs {
            root: dir.path().to_string_lossy().to_string(),
        },
        group_commit_interval_ms: 2,
        gc_grace_period_secs: 60,
        replica_poll_interval_ms: 25,
        replica_lsn_wait_timeout_ms: 1000,
        ..StorageConfig::default()
    };
    let primary = start_primary_node(
        "127.0.0.1:0".parse().unwrap(),
        "ui-cell",
        scfg.clone(),
        TxnConfig::default(),
        AuthConfig::default(),
    )
    .await
    .unwrap();
    let replica = start_replica_node(
        "127.0.0.1:0".parse().unwrap(),
        "ui-cell",
        scfg.clone(),
        TxnConfig::default(),
        AuthConfig::default(),
        Some(primary.url()),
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
    tokio::time::sleep(Duration::from_millis(80)).await;

    let http = Client::builder().no_gzip().no_zstd().build().unwrap();

    // 1. Embedded UI static hosting on Primary, Replica, and Router
    for base in [primary.url(), replica.url(), router.url()] {
        for path in ["/ui", "/ui/", "/ui/workbench"] {
            let resp = http.get(format!("{base}{path}")).send().await.unwrap();
            assert_eq!(resp.status(), 200, "expected 200 for {base}{path}");
            assert!(
                resp.headers()
                    .get("content-type")
                    .unwrap()
                    .to_str()
                    .unwrap()
                    .contains("text/html")
            );
            assert_eq!(
                resp.headers()
                    .get("cache-control")
                    .unwrap()
                    .to_str()
                    .unwrap(),
                "no-cache"
            );
            assert_eq!(
                resp.headers()
                    .get("x-content-type-options")
                    .unwrap()
                    .to_str()
                    .unwrap(),
                "nosniff"
            );
            let html = resp.text().await.unwrap();
            assert!(html.contains("SimpleDB Studio"));
            assert!(html.contains("/ui/assets/"));
        }

        // Extract first /ui/assets/*.js reference from HTML and verify immutable caching, ETag 304, and gzip compression
        let idx_resp = http.get(format!("{base}/ui/")).send().await.unwrap();
        let idx_etag = idx_resp
            .headers()
            .get("etag")
            .expect("ETag on /ui/")
            .to_str()
            .unwrap()
            .to_string();
        let html = idx_resp.text().await.unwrap();
        let not_mod = http
            .get(format!("{base}/ui/"))
            .header("if-none-match", &idx_etag)
            .send()
            .await
            .unwrap();
        assert_eq!(
            not_mod.status(),
            304,
            "expected 304 Not Modified for matching ETag on {base}/ui/"
        );

        let asset_start = html
            .find("/ui/assets/")
            .expect("embedded asset link in index.html");
        let asset_end = html[asset_start..].find('"').unwrap() + asset_start;
        let asset_path = &html[asset_start..asset_end];
        let asset_resp = http
            .get(format!("{base}{asset_path}"))
            .header("accept-encoding", "gzip")
            .send()
            .await
            .unwrap();
        assert_eq!(asset_resp.status(), 200, "asset {asset_path} must load");
        assert!(
            asset_resp
                .headers()
                .get("cache-control")
                .unwrap()
                .to_str()
                .unwrap()
                .contains("immutable")
        );
        assert!(asset_resp.headers().get("etag").is_some());
        assert_eq!(
            asset_resp
                .headers()
                .get("content-encoding")
                .and_then(|v| v.to_str().ok()),
            Some("gzip")
        );

        // Missing asset must return 404 (not SPA HTML fallback)
        let missing = http
            .get(format!("{base}/ui/assets/nonexistent-1234.js"))
            .send()
            .await
            .unwrap();
        assert_eq!(missing.status(), 404);

        // OpenAPI & Docs links
        let spec: Value = http
            .get(format!("{base}/v1/openapi.json"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(spec["paths"]["/v1/schema"].is_object());
        assert!(spec["paths"]["/ui"].is_object());
        let docs = http
            .get(format!("{base}/v1/docs"))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(docs.contains("/ui"));
    }

    // 2. Build rich schema objects and inspect via GET /v1/schema
    let exec = |sql: &str, db: Option<&str>| {
        let http = http.clone();
        let url = format!("{}/v1/query", router.url());
        let sql_owned = sql.to_string();
        let body = json!({ "sql": sql, "database": db });
        async move {
            let r = http.post(url).json(&body).send().await.unwrap();
            assert_eq!(r.status(), 200, "SQL failed: {sql_owned}");
            r.json::<Value>().await.unwrap()
        }
    };

    exec("CREATE DATABASE app_db", None).await;
    exec("CREATE TABLE parents (id BIGINT PRIMARY KEY AUTO_INCREMENT, code VARCHAR(32) NOT NULL, UNIQUE KEY uk_code (code))", Some("app_db")).await;
    exec(
        "CREATE TABLE items (\
            id BIGINT PRIMARY KEY, \
            parent_id BIGINT NOT NULL, \
            qty INT NOT NULL, \
            price DECIMAL(10, 2) NOT NULL, \
            total DECIMAL(12, 2) GENERATED ALWAYS AS (qty * price) STORED, \
            payload JSON NOT NULL, \
            CONSTRAINT chk_qty CHECK (qty > 0), \
            CONSTRAINT fk_parent FOREIGN KEY (parent_id) REFERENCES parents(id) ON DELETE CASCADE\
        )",
        Some("app_db"),
    )
    .await;
    exec(
        "CREATE INDEX idx_items_payload ON items (payload) USING INVERTED",
        Some("app_db"),
    )
    .await;
    exec(
        "CREATE VIEW v_items AS SELECT id, parent_id, total FROM items",
        Some("app_db"),
    )
    .await;
    exec(
        "CREATE TABLE trig_log (id BIGINT PRIMARY KEY AUTO_INCREMENT, msg VARCHAR(64))",
        Some("app_db"),
    )
    .await;
    let last = exec(
        "CREATE TRIGGER trg_items_ins AFTER INSERT ON items FOR EACH ROW INSERT INTO trig_log (msg) VALUES ('ins')",
        Some("app_db"),
    ).await;
    let lsn_v1 = last["lsn"].as_u64().unwrap();

    let schema_resp = http
        .get(format!(
            "{}/v1/schema?database=app_db&min_lsn={lsn_v1}",
            router.url()
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(schema_resp.status(), 200);
    let schema_v1: Value = schema_resp.json().await.unwrap();
    assert_eq!(schema_v1["current_database"], "app_db");
    let dbs: Vec<&str> = schema_v1["databases"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert!(dbs.contains(&"default") && dbs.contains(&"app_db"));

    let items_tbl = schema_v1["tables"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["name"] == "items")
        .unwrap();
    assert!(
        items_tbl["ddl"]
            .as_str()
            .unwrap()
            .contains("CREATE TABLE `items`")
    );
    assert!(
        items_tbl["indexes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|i| i["name"] == "idx_items_payload" && i["kind"] == "inverted")
    );
    assert!(
        items_tbl["foreign_keys"]
            .as_array()
            .unwrap()
            .iter()
            .any(|f| f["ref_table"] == "parents" && f["on_delete"] == "CASCADE")
    );
    assert!(
        items_tbl["check_constraints"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["name"] == "chk_qty")
    );
    assert!(
        items_tbl["columns"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["name"] == "total" && c["generated_stored"] == true)
    );
    assert!(
        schema_v1["views"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v["name"] == "v_items" && v["ddl"].as_str().unwrap().contains("CREATE VIEW"))
    );
    assert!(
        schema_v1["triggers"]
            .as_array()
            .unwrap()
            .iter()
            .any(|tr| tr["name"] == "trg_items_ins" && tr["table_name"] == "items")
    );

    // 3. Time travel schema introspection (as_of_lsn)
    let after_new = exec(
        "CREATE TABLE future_tbl (id INT PRIMARY KEY)",
        Some("app_db"),
    )
    .await;
    let lsn_v2 = after_new["lsn"].as_u64().unwrap();
    assert!(lsn_v2 > lsn_v1);

    let past_schema: Value = http
        .get(format!(
            "{}/v1/schema?database=app_db&as_of_lsn={lsn_v1}",
            router.url()
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        !past_schema["tables"]
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t["name"] == "future_tbl")
    );

    let cur_schema: Value = http
        .get(format!(
            "{}/v1/schema?database=app_db&min_lsn={lsn_v2}",
            router.url()
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        cur_schema["tables"]
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t["name"] == "future_tbl")
    );

    // 4. Implicit DDL commit visibility on GET /v1/schema
    let begin: Value = http
        .post(format!("{}/v1/tx/begin", router.url()))
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let tx_id = begin["tx_id"].as_str().unwrap();
    let tx_ddl = http
        .post(format!("{}/v1/query", router.url()))
        .header("x-tx-id", tx_id)
        .json(&json!({ "sql": "CREATE TABLE tx_temp_tbl (id INT PRIMARY KEY)", "database": "app_db" }))
        .send()
        .await
        .unwrap();
    assert_eq!(tx_ddl.status(), 200);

    let outside_tx_schema: Value = http
        .get(format!("{}/v1/schema?database=app_db", router.url()))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        outside_tx_schema["tables"]
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t["name"] == "tx_temp_tbl")
    );

    let rb = http
        .post(format!("{}/v1/tx/rollback", router.url()))
        .json(&json!({ "tx_id": tx_id }))
        .send()
        .await
        .unwrap();
    assert!(!rb.status().is_success());

    router.shutdown().await;
    replica.shutdown().await;
    primary.shutdown().await;
}

#[tokio::test]
async fn test_schema_endpoint_enforces_tenant_auth() {
    let dir = tempfile::tempdir().unwrap();
    let scfg = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs {
            root: dir.path().to_string_lossy().to_string(),
        },
        group_commit_interval_ms: 2,
        ..StorageConfig::default()
    };
    let auth = AuthConfig {
        auth_enabled: true,
        admin_token: Some("adm-secret".into()),
    };
    let primary = start_primary_node(
        "127.0.0.1:0".parse().unwrap(),
        "auth-cell",
        scfg,
        TxnConfig::default(),
        auth,
    )
    .await
    .unwrap();
    let http = Client::new();

    // Missing token -> 401
    let unauth = http
        .get(format!("{}/v1/schema", primary.url()))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth.status(), 401);

    // Create tenant acme
    let created: Value = http
        .post(format!("{}/v1/admin/tenants", primary.url()))
        .header("authorization", "Bearer adm-secret")
        .json(&json!({ "slug": "acme" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let api_key = created["initial_api_key"].as_str().unwrap();

    let ddl = http
        .post(format!("{}/v1/query", primary.url()))
        .header("x-db-tenant", "acme")
        .header("authorization", format!("Bearer {api_key}"))
        .json(&json!({ "sql": "CREATE TABLE acme_orders (id BIGINT PRIMARY KEY)" }))
        .send()
        .await
        .unwrap();
    assert_eq!(ddl.status(), 200);

    let ok_schema: Value = http
        .get(format!("{}/v1/schema", primary.url()))
        .header("x-db-tenant", "acme")
        .header("authorization", format!("Bearer {api_key}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ok_schema["tenant"], "acme");
    assert!(
        ok_schema["tables"]
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t["name"] == "acme_orders")
    );

    // Wrong tenant header with acme key -> 401/403
    let cross = http
        .get(format!("{}/v1/schema", primary.url()))
        .header("x-db-tenant", "default")
        .header("authorization", format!("Bearer {api_key}"))
        .send()
        .await
        .unwrap();
    assert!(matches!(cross.status().as_u16(), 401 | 403));

    primary.shutdown().await;
}
