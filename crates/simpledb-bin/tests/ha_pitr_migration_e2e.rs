use std::time::{Duration, SystemTime, UNIX_EPOCH};

use reqwest::Client;
use serde_json::{Value, json};
use simpledb_common::config::{
    AuthConfig, DiagnosticsConfig, HaConfig, ObjectStoreConfig, StorageConfig, TxnConfig,
};
use simpledb_router::{RouterOptions, start_router_node_with_options};
use simpledb_server::{
    ServerOptions, start_primary_node, start_primary_node_with_options, start_replica_node,
    start_replica_node_with_options,
};
use simpledb_storage::{PitrTarget, restore_pitr};

fn http() -> Client {
    Client::builder()
        .no_gzip()
        .no_zstd()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap()
}

#[tokio::test]
async fn test_hot_router_topology_and_clock_skew_free_ha_auto_failover() {
    let dir = tempfile::tempdir().unwrap();
    let store_cfg = ObjectStoreConfig::LocalFs {
        root: dir.path().to_string_lossy().into(),
    };
    let scfg = StorageConfig {
        object_store: store_cfg.clone(),
        group_commit_interval_ms: 2,
        replica_poll_interval_ms: 25,
        ..StorageConfig::default()
    };

    // Start Primary with HA Lease enabled (fast 700ms TTL for test)
    let primary_ha = HaConfig {
        enabled: true,
        node_id: "primary-a".into(),
        advertise_url: None,
        lease_ttl_ms: 700,
        auto_promote: false,
        router_url: None,
        router_admin_token: None,
    };
    let primary = start_primary_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "default",
        scfg.clone(),
        TxnConfig::default(),
        AuthConfig::default(),
        ServerOptions {
            ha: Some(primary_ha),
            ..ServerOptions::default()
        },
    )
    .await
    .unwrap();
    let primary_url = primary.url();

    // Start Router with hot topology control + HA lease auto-discovery!
    let router = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        primary_url.clone(),
        vec![],
        RouterOptions {
            admin_token: Some("r-adm".into()),
            ha_storage: Some(store_cfg.clone()),
            ..RouterOptions::default()
        },
    )
    .await
    .unwrap();
    let rurl = router.url();

    // Start Standby Replica with --auto-promote and router notification
    let standby_ha = HaConfig {
        enabled: true,
        node_id: "standby-b".into(),
        advertise_url: None,
        lease_ttl_ms: 700,
        auto_promote: true,
        router_url: Some(rurl.clone()),
        router_admin_token: Some("r-adm".into()),
    };
    let standby = start_replica_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "default",
        scfg.clone(),
        TxnConfig::default(),
        AuthConfig::default(),
        Some(primary_url.clone()),
        ServerOptions {
            ha: Some(standby_ha),
            ..ServerOptions::default()
        },
    )
    .await
    .unwrap();
    let standby_url = standby.url();

    // Also start an extra read-only Replica to test hot add/remove via Router Control Plane!
    let read_rep = start_replica_node(
        "127.0.0.1:0".parse().unwrap(),
        "default",
        scfg,
        TxnConfig::default(),
        AuthConfig::default(),
        Some(primary_url.clone()),
    )
    .await
    .unwrap();

    let c = http();
    tokio::time::sleep(Duration::from_millis(120)).await;

    // 1. Hot-add & hot-remove replica via Router topology API (no restart!)
    assert_eq!(
        c.get(format!("{rurl}/v1/router/topology"))
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    let add_r: Value = c
        .post(format!("{rurl}/v1/router/cells/default/replicas"))
        .header("authorization", "Bearer r-adm")
        .json(&json!({"url": read_rep.url()}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(add_r["added"], true);
    let topo: Value = c
        .get(format!("{rurl}/v1/router/topology"))
        .header("authorization", "Bearer r-adm")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(topo["cells"][0]["replicas"].as_array().unwrap().len(), 1);

    // 2. Write 10 rows through Router to Primary A
    assert_eq!(
        c.post(format!("{rurl}/v1/query"))
            .json(&json!({"sql": "CREATE TABLE ha_kv (id BIGINT PRIMARY KEY, v VARCHAR(32))"}))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    for i in 1..=10i64 {
        assert_eq!(c.post(format!("{rurl}/v1/query")).json(&json!({"sql": "INSERT INTO ha_kv (id, v) VALUES (?, ?)", "params": [i, format!("pre_{i}")]})).send().await.unwrap().status(), 200);
    }

    // Remove read_rep so post-failover reads/writes cleanly test promoted standby
    let del_r: Value = c
        .delete(format!("{rurl}/v1/router/cells/default/replicas"))
        .header("authorization", "Bearer r-adm")
        .json(&json!({"url": read_rep.url()}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(del_r["removed"], true);
    read_rep.shutdown().await;

    // 3. Kill Primary A! Standby B must auto-promote within <4s and Router must auto-switch!
    primary.shutdown().await;

    let mut promoted = false;
    for _ in 0..40 {
        tokio::time::sleep(Duration::from_millis(120)).await;
        let sh: Value = c
            .get(format!("{standby_url}/v1/health"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let rh: Value = c
            .get(format!("{rurl}/v1/health"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if sh["role"] == "primary" && rh["primary_url"] == standby_url {
            promoted = true;
            break;
        }
    }
    assert!(
        promoted,
        "standby failed to auto-promote and update router within timeout"
    );

    // 4. Verify RPO = 0 (all 10 pre-failover rows intact) AND new writes succeed through Router!
    let pre: Value = c
        .post(format!("{rurl}/v1/query"))
        .json(&json!({"sql": "SELECT COUNT(*) FROM ha_kv"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(pre["rows"][0][0], 10);

    let post_w = c
        .post(format!("{rurl}/v1/query"))
        .json(&json!({"sql": "INSERT INTO ha_kv (id, v) VALUES (11, 'post_failover')"}))
        .send()
        .await
        .unwrap();
    assert_eq!(post_w.status(), 200);
    let chk: Value = c
        .post(format!("{rurl}/v1/query"))
        .json(&json!({"sql": "SELECT v FROM ha_kv WHERE id = 11"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(chk["rows"][0][0], "post_failover");

    router.shutdown().await;
    standby.shutdown().await;
}

#[tokio::test]
async fn test_pitr_lsn_timestamp_restore_and_online_tenant_clone() {
    let src_dir = tempfile::tempdir().unwrap();
    let dst_lsn_dir = tempfile::tempdir().unwrap();
    let dst_time_dir = tempfile::tempdir().unwrap();
    let src_store = ObjectStoreConfig::LocalFs {
        root: src_dir.path().to_string_lossy().into(),
    };
    let scfg = StorageConfig {
        object_store: src_store.clone(),
        group_commit_interval_ms: 2,
        gc_grace_period_secs: 0,
        ..StorageConfig::default()
    };
    let primary = start_primary_node(
        "127.0.0.1:0".parse().unwrap(),
        "pitr-cell",
        scfg,
        TxnConfig::default(),
        AuthConfig {
            auth_enabled: false,
            admin_token: Some("adm".into()),
        },
    )
    .await
    .unwrap();
    let url = primary.url();
    let c = http();

    c.post(format!("{url}/v1/query"))
        .json(&json!({"sql": "CREATE TABLE docs (id BIGINT PRIMARY KEY, body VARCHAR(64))"}))
        .send()
        .await
        .unwrap();
    let w1: Value = c
        .post(format!("{url}/v1/query"))
        .json(&json!({"sql": "INSERT INTO docs (id, body) VALUES (1, 'v1'), (2, 'keep_me')"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let safe_lsn = w1["lsn"].as_u64().unwrap();
    let safe_time_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    tokio::time::sleep(Duration::from_millis(40)).await;

    // Accidental destructive update + delete AFTER safe point!
    c.post(format!("{url}/v1/query"))
        .json(&json!({"sql": "UPDATE docs SET body = 'corrupted' WHERE id = 1"}))
        .send()
        .await
        .unwrap();
    c.post(format!("{url}/v1/query"))
        .json(&json!({"sql": "DELETE FROM docs WHERE id = 2"}))
        .send()
        .await
        .unwrap();

    // 1. Online PITR Clone API -> clones 'default' at safe_lsn into brand-new tenant 'restored_online'
    let cloned: Value = c.post(format!("{url}/v1/admin/pitr/clone"))
        .header("authorization", "Bearer adm")
        .json(&json!({"source_tenant": "default", "target_tenant": "restored_online", "as_of_lsn": safe_lsn}))
        .send().await.unwrap().json().await.unwrap();
    assert!(cloned["keys_cloned"].as_u64().unwrap() > 0);
    let online_rows: Value = c
        .post(format!("{url}/v1/query"))
        .header("x-db-tenant", "restored_online")
        .json(&json!({"sql": "SELECT id, body FROM docs ORDER BY id ASC"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(online_rows["rows"], json!([[1, "v1"], [2, "keep_me"]]));
    primary.shutdown().await;

    // 2. Offline non-destructive PITR by exact LSN & by TimestampMs!
    let dst_lsn_store = ObjectStoreConfig::LocalFs {
        root: dst_lsn_dir.path().to_string_lossy().into(),
    };
    let dst_time_store = ObjectStoreConfig::LocalFs {
        root: dst_time_dir.path().to_string_lossy().into(),
    };
    let rep1 = restore_pitr(&src_store, &dst_lsn_store, PitrTarget::Lsn(safe_lsn))
        .await
        .unwrap();
    let rep2 = restore_pitr(
        &src_store,
        &dst_time_store,
        PitrTarget::TimestampMs(safe_time_ms),
    )
    .await
    .unwrap();
    assert_eq!(rep1.resolved_target_lsn, safe_lsn);
    assert_eq!(rep2.resolved_target_lsn, safe_lsn);

    for store in [dst_lsn_store, dst_time_store] {
        let p = start_primary_node(
            "127.0.0.1:0".parse().unwrap(),
            "restored",
            StorageConfig {
                object_store: store,
                group_commit_interval_ms: 2,
                ..StorageConfig::default()
            },
            TxnConfig::default(),
            AuthConfig::default(),
        )
        .await
        .unwrap();
        let rows: Value = c
            .post(format!("{}/v1/query", p.url()))
            .json(&json!({"sql": "SELECT id, body FROM docs ORDER BY id ASC"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(rows["rows"], json!([[1, "v1"], [2, "keep_me"]]));
        p.shutdown().await;
    }
}

#[tokio::test]
async fn test_live_multi_cell_tenant_migration_with_id_remapping_and_deletes() {
    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();
    let cfg_a = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs {
            root: dir_a.path().to_string_lossy().into(),
        },
        group_commit_interval_ms: 2,
        ..StorageConfig::default()
    };
    let cfg_b = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs {
            root: dir_b.path().to_string_lossy().into(),
        },
        group_commit_interval_ms: 2,
        ..StorageConfig::default()
    };
    let auth = AuthConfig {
        auth_enabled: true,
        admin_token: Some("adm".into()),
    };

    let cell_a = start_primary_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "cell-a",
        cfg_a,
        TxnConfig::default(),
        auth.clone(),
        ServerOptions {
            diagnostics: DiagnosticsConfig::default(),
            ..ServerOptions::default()
        },
    )
    .await
    .unwrap();
    let cell_b = start_primary_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "cell-b",
        cfg_b,
        TxnConfig::default(),
        auth,
        ServerOptions::default(),
    )
    .await
    .unwrap();
    let router = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        cell_a.url(),
        vec![],
        RouterOptions {
            admin_token: Some("adm".into()),
            default_cell_id: Some("cell-a".into()),
            ..RouterOptions::default()
        },
    )
    .await
    .unwrap();
    let c = http();

    // Register cell-b on Router!
    assert_eq!(
        c.post(format!("{}/v1/router/cells", router.url()))
            .header("authorization", "Bearer adm")
            .json(&json!({"cell_id": "cell-b", "primary_url": cell_b.url(), "replica_urls": []}))
            .send()
            .await
            .unwrap()
            .status(),
        201
    );

    // Pre-populate cell-b with another tenant ("occupant") so numeric tenant_id collides with "acme" (proving [1..9] remapping!)
    let occ: Value = c
        .post(format!("{}/v1/admin/tenants", cell_b.url()))
        .header("authorization", "Bearer adm")
        .json(&json!({"slug": "occupant"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let occ_key = occ["initial_api_key"].as_str().unwrap().to_string();
    c.post(format!("{}/v1/query", cell_b.url()))
        .header("x-db-tenant", "occupant")
        .header("authorization", format!("Bearer {occ_key}"))
        .json(&json!({"sql": "CREATE TABLE items (id BIGINT PRIMARY KEY, tag VARCHAR(32))"}))
        .send()
        .await
        .unwrap();
    c.post(format!("{}/v1/query", cell_b.url()))
        .header("x-db-tenant", "occupant")
        .header("authorization", format!("Bearer {occ_key}"))
        .json(&json!({"sql": "INSERT INTO items (id, tag) VALUES (1, 'occupant_only')"}))
        .send()
        .await
        .unwrap();

    // Create "acme" in cell-a (via Router), populate + update + delete
    let acme: Value = c
        .post(format!("{}/v1/admin/tenants", router.url()))
        .header("authorization", "Bearer adm")
        .json(&json!({"slug": "acme"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let acme_key = acme["initial_api_key"].as_str().unwrap().to_string();
    let acme_q = |sql: &str| {
        c.post(format!("{}/v1/query", router.url()))
            .header("x-db-tenant", "acme")
            .header("authorization", format!("Bearer {acme_key}"))
            .json(&json!({"sql": sql}))
            .send()
    };
    assert_eq!(
        acme_q("CREATE TABLE items (id BIGINT PRIMARY KEY, tag VARCHAR(32))")
            .await
            .unwrap()
            .status(),
        200
    );
    assert_eq!(
        acme_q("INSERT INTO items (id, tag) VALUES (1, 'a'), (2, 'b'), (3, 'del_me')")
            .await
            .unwrap()
            .status(),
        200
    );
    assert_eq!(
        acme_q("UPDATE items SET tag = 'b_updated' WHERE id = 2")
            .await
            .unwrap()
            .status(),
        200
    );
    assert_eq!(
        acme_q("DELETE FROM items WHERE id = 3")
            .await
            .unwrap()
            .status(),
        200
    );

    // Trigger live migration cell-a -> cell-b!
    let mig: Value = c
        .post(format!("{}/v1/admin/migrations", cell_a.url()))
        .header("authorization", "Bearer adm")
        .json(&json!({
            "tenant_slug": "acme",
            "target_cell_id": "cell-b",
            "target_primary_url": cell_b.url(),
            "router_url": router.url(),
            "target_admin_token": "adm",
            "router_admin_token": "adm"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(mig["phase"], "completed");

    // Verify Router now routes "acme" -> cell-b AND all data (incl. deleted row 3!) + existing API key work seamlessly!
    let topo: Value = c
        .get(format!("{}/v1/router/topology", router.url()))
        .header("authorization", "Bearer adm")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(topo["tenant_bindings"]["acme"], "cell-b");

    let rows: Value = acme_q("SELECT id, tag FROM items ORDER BY id ASC")
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(rows["rows"], json!([[1, "a"], [2, "b_updated"]]));
    // New write through Router goes directly to cell-b!
    assert_eq!(
        acme_q("INSERT INTO items (id, tag) VALUES (4, 'post_migration')")
            .await
            .unwrap()
            .status(),
        200
    );
    let direct_b: Value = c
        .post(format!("{}/v1/query", cell_b.url()))
        .header("x-db-tenant", "acme")
        .header("authorization", format!("Bearer {acme_key}"))
        .json(&json!({"sql": "SELECT COUNT(*) FROM items"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(direct_b["rows"][0][0], 3);

    // Occupant tenant on cell-b is 100% isolated & untouched!
    let occ_chk: Value = c
        .post(format!("{}/v1/query", cell_b.url()))
        .header("x-db-tenant", "occupant")
        .header("authorization", format!("Bearer {occ_key}"))
        .json(&json!({"sql": "SELECT tag FROM items WHERE id = 1"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(occ_chk["rows"], json!([["occupant_only"]]));

    router.shutdown().await;
    cell_b.shutdown().await;
    cell_a.shutdown().await;
}

#[tokio::test]
async fn test_optimization_round_cluster_and_pitr_regressions() {
    let dir = tempfile::tempdir().unwrap();
    let dst = tempfile::tempdir().unwrap();
    let store = ObjectStoreConfig::LocalFs {
        root: dir.path().to_string_lossy().into(),
    };
    let auth = AuthConfig {
        auth_enabled: true,
        admin_token: Some("adm-secret".into()),
    };

    let primary = start_primary_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "cell-reg",
        StorageConfig {
            object_store: store.clone(),
            group_commit_interval_ms: 2,
            ..StorageConfig::default()
        },
        TxnConfig::default(),
        auth,
        ServerOptions::default(),
    )
    .await
    .unwrap();
    let router = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        primary.url(),
        vec![],
        RouterOptions {
            admin_token: Some("adm-secret".into()),
            default_cell_id: Some("cell-reg".into()),
            ..RouterOptions::default()
        },
    )
    .await
    .unwrap();
    let c = http();

    // 1. Unauthenticated /internal/events MUST return 401 when admin_token is set
    let unauth_sse = c
        .get(format!("{}/internal/events", primary.url()))
        .send()
        .await
        .unwrap();
    assert_eq!(
        unauth_sse.status(),
        401,
        "/internal/events must require admin token"
    );

    // Create a tenant with API key for data-plane calls
    let t_resp: Value = c
        .post(format!("{}/v1/admin/tenants", primary.url()))
        .header("authorization", "Bearer adm-secret")
        .json(&json!({"slug": "reg_tenant"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let api_key = t_resp["initial_api_key"].as_str().unwrap().to_string();

    c.post(format!("{}/v1/query", router.url()))
        .header("x-db-tenant", "reg_tenant")
        .header("authorization", format!("Bearer {api_key}"))
        .json(&json!({"sql": "CREATE TABLE kv (id INT PRIMARY KEY, v VARCHAR(32))"}))
        .send()
        .await
        .unwrap();

    // 2. Strict ReadPreference::Replica returns 503 when 0 healthy replicas exist
    let strict_rep = c
        .post(format!("{}/v1/query", router.url()))
        .header("x-db-tenant", "reg_tenant")
        .header("authorization", format!("Bearer {api_key}"))
        .header("x-db-read-preference", "replica")
        .json(&json!({"sql": "SELECT COUNT(*) FROM kv"}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        strict_rep.status(),
        503,
        "ReadPreference::Replica must return 503 when 0 replicas are healthy"
    );

    // 3. POST /v1/tx/batch idempotent retry returns real BatchTxResponse (commit_lsn > 0 + results!)
    let batch_body = json!({
        "statements": [
            {"sql": "INSERT INTO kv VALUES (1, 'one')", "params": []},
            {"sql": "INSERT INTO kv VALUES (2, 'two')", "params": []}
        ]
    });
    let b1: Value = c
        .post(format!("{}/v1/tx/batch", primary.url()))
        .header("x-db-tenant", "reg_tenant")
        .header("authorization", format!("Bearer {api_key}"))
        .header("idempotency-key", "idem-batch-reg-1")
        .json(&batch_body)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let b2: Value = c
        .post(format!("{}/v1/tx/batch", primary.url()))
        .header("x-db-tenant", "reg_tenant")
        .header("authorization", format!("Bearer {api_key}"))
        .header("idempotency-key", "idem-batch-reg-1")
        .json(&batch_body)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(b1["commit_lsn"].as_u64().unwrap_or(0) > 0);
    assert!(
        b2["commit_lsn"].as_u64().unwrap_or(0) > 0,
        "idempotent retry of /v1/tx/batch must replay real commit_lsn"
    );
    assert_eq!(
        b2["results"].as_array().map(Vec::len),
        Some(2),
        "idempotent retry of /v1/tx/batch must replay results"
    );

    // 4. Deterministic DuplicateKey error returns HTTP 409 with retryable=false AND x-db-trace-id header!
    let dup_resp = c
        .post(format!("{}/v1/query", primary.url()))
        .header("x-db-tenant", "reg_tenant")
        .header("authorization", format!("Bearer {api_key}"))
        .json(&json!({"sql": "INSERT INTO kv VALUES (1, 'dup')"}))
        .send()
        .await
        .unwrap();
    assert_eq!(dup_resp.status(), 409);
    assert!(
        dup_resp.headers().get("x-db-trace-id").is_some(),
        "error responses must include x-db-trace-id"
    );
    let dup_json: Value = dup_resp.json().await.unwrap();
    assert_eq!(dup_json["error"]["retryable"], json!(false));

    router.shutdown().await;
    primary.shutdown().await;

    // 5. PITR timestamp preceding earliest retained WAL MUST return Err (never silently restore future state!)
    let dst_store = ObjectStoreConfig::LocalFs {
        root: dst.path().to_string_lossy().into(),
    };
    let err = restore_pitr(&store, &dst_store, PitrTarget::TimestampMs(1)).await;
    assert!(
        err.is_err(),
        "PitrTarget::TimestampMs before retained WAL history must error"
    );
}

#[tokio::test]
async fn test_gauntlet_p0_1_p0_2b_p1_16_p2_18_p2_19_p2_23_regressions() {
    let dir = tempfile::tempdir().unwrap();
    let store = ObjectStoreConfig::LocalFs {
        root: dir.path().to_string_lossy().into(),
    };
    let scfg = StorageConfig {
        object_store: store.clone(),
        group_commit_interval_ms: 2,
        ..StorageConfig::default()
    };
    let auth = AuthConfig {
        auth_enabled: false,
        admin_token: Some("adm".into()),
    };

    // P0-1: Start HA Primary 1 (term 1); a second HA Primary starting against the SAME live cell MUST fail cleanly without fencing Primary 1!
    let p1 = start_primary_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "c-ha",
        scfg.clone(),
        TxnConfig::default(),
        auth.clone(),
        ServerOptions {
            ha: Some(HaConfig {
                enabled: true,
                node_id: "p1".into(),
                lease_ttl_ms: 1500,
                ..HaConfig::default()
            }),
            ..ServerOptions::default()
        },
    )
    .await
    .unwrap();
    let second_res = start_primary_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "c-ha",
        scfg.clone(),
        TxnConfig::default(),
        auth.clone(),
        ServerOptions {
            ha: Some(HaConfig {
                enabled: true,
                node_id: "p2-rogue".into(),
                lease_ttl_ms: 1500,
                ..HaConfig::default()
            }),
            ..ServerOptions::default()
        },
    )
    .await;
    assert!(
        second_res.is_err(),
        "P0-1: rogue HA primary must NOT fence active HA leader!"
    );

    let router = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        p1.url(),
        vec![],
        RouterOptions {
            admin_token: Some("adm".into()),
            default_cell_id: Some("c-ha".into()),
            ..RouterOptions::default()
        },
    )
    .await
    .unwrap();
    let c = http();

    // Verify P1 is STILL healthy and writable after rogue start attempt!
    assert_eq!(
        c.post(format!("{}/v1/query", p1.url()))
            .json(&json!({"sql": "CREATE TABLE t (id BIGINT PRIMARY KEY, v VARCHAR(32))"}))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    // P2-23: Idempotent DDL retry with same Idempotency-Key succeeds on replay!
    let d1 = c
        .post(format!("{}/v1/query", p1.url()))
        .header("idempotency-key", "load-ddl-1")
        .json(&json!({"sql": "CREATE TABLE t_idem (id BIGINT PRIMARY KEY)"}))
        .send()
        .await
        .unwrap();
    assert_eq!(d1.status(), 200);
    let d2 = c
        .post(format!("{}/v1/query", p1.url()))
        .header("idempotency-key", "load-ddl-1")
        .json(&json!({"sql": "CREATE TABLE t_idem (id BIGINT PRIMARY KEY)"}))
        .send()
        .await
        .unwrap();
    assert_eq!(d2.status(), 200);
    assert_eq!(
        d2.headers()
            .get("x-idempotency-replayed")
            .and_then(|v| v.to_str().ok()),
        Some("true")
    );

    // P1-16B / INV-COORD-05: Router `PUT /v1/router/cells/{cid}/primary` monotonic `term` guard rejects stale term!
    let set5: Value = c
        .put(format!("{}/v1/router/cells/c-ha/primary", router.url()))
        .header("authorization", "Bearer adm")
        .json(&json!({"primary_url": "http://127.0.0.1:19995", "term": 5}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(set5["primary"]["url"], "http://127.0.0.1:19995");
    let set3: Value = c
        .put(format!("{}/v1/router/cells/c-ha/primary", router.url()))
        .header("authorization", "Bearer adm")
        .json(&json!({"primary_url": "http://127.0.0.1:19993", "term": 3}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        set3["primary"]["url"], "http://127.0.0.1:19995",
        "P1-16B: stale term 3 MUST NOT overwrite term 5 primary!"
    );

    // P0-2B / INV-NEW-08: RouterDirectory::new keeps its internal watch sender alive (no 100% CPU spin on dropped sender!).
    {
        let dir_only = simpledb_router::RouterDirectory::new(simpledb_router::CellPool::new(
            "d",
            p1.url(),
            vec![],
        ));
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(dir_only.default_cell.primary().url, p1.url());
    }

    // P2-19 / INV-NEW-03: DELETE /v1/admin/tenants/{slug} freezes writes and aborts active interactive txns!
    let t_new: Value = c
        .post(format!("{}/v1/admin/tenants", p1.url()))
        .header("authorization", "Bearer adm")
        .json(&json!({"slug": "ephem_t"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let tkey = t_new["initial_api_key"].as_str().unwrap().to_string();
    let tx_b: Value = c
        .post(format!("{}/v1/tx/begin", p1.url()))
        .header("x-db-tenant", "ephem_t")
        .header("authorization", format!("Bearer {tkey}"))
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let tx_id = tx_b["tx_id"].as_str().unwrap().to_string();
    assert_eq!(
        c.delete(format!("{}/v1/admin/tenants/ephem_t", p1.url()))
            .header("authorization", "Bearer adm")
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    // The previously opened interactive tx MUST be aborted and fail to commit!
    let commit_after_del = c
        .post(format!("{}/v1/tx/commit", p1.url()))
        .header("x-db-tenant", "ephem_t")
        .header("authorization", format!("Bearer {tkey}"))
        .header("x-tx-id", &tx_id)
        .json(&json!({"tx_id": tx_id}))
        .send()
        .await
        .unwrap();
    assert!(
        !commit_after_del.status().is_success(),
        "P2-19: active tx must be aborted when tenant is deleted!"
    );

    router.shutdown().await;
    p1.shutdown().await;
}

#[tokio::test]
async fn test_audit_round3_fenced_reads_rbac_quota_batch_asof_and_create_index_idem() {
    let dir = tempfile::tempdir().unwrap();
    let store = ObjectStoreConfig::LocalFs {
        root: dir.path().to_string_lossy().into(),
    };
    let scfg = StorageConfig {
        object_store: store.clone(),
        group_commit_interval_ms: 2,
        ..StorageConfig::default()
    };
    let auth = AuthConfig {
        auth_enabled: true,
        admin_token: Some("adm".into()),
    };

    let p = start_primary_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "c1",
        scfg.clone(),
        TxnConfig::default(),
        auth.clone(),
        ServerOptions::default(),
    )
    .await
    .unwrap();
    let r = start_replica_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "c1",
        scfg,
        TxnConfig::default(),
        auth,
        Some(p.url()),
        ServerOptions::default(),
    )
    .await
    .unwrap();
    let router = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        p.url(),
        vec![r.url()],
        RouterOptions {
            admin_token: Some("adm".into()),
            ..RouterOptions::default()
        },
    )
    .await
    .unwrap();
    let c = http();

    // Provision tenant with low QPS quota (max_qps = 4, max_write_qps = 4) and issue ReadOnly key
    let created: Value = c.post(format!("{}/v1/admin/tenants", p.url())).header("authorization", "Bearer adm")
        .json(&json!({"slug": "aud3", "quota": {"max_qps": 4, "max_write_qps": 4, "max_concurrent_queries": 16, "max_active_txns": 16, "max_storage_bytes": 10485760, "max_scan_rows": 1000000, "max_query_timeout_ms": 5000}}))
        .send().await.unwrap().json().await.unwrap();
    let rw_key = created["initial_api_key"].as_str().unwrap().to_string();
    let ro_resp: Value = c
        .post(format!("{}/v1/admin/tenants/aud3/keys", p.url()))
        .header("authorization", "Bearer adm")
        .json(&json!({"role": "read_only"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let ro_key = ro_resp["api_key"].as_str().unwrap().to_string();

    // BUG-N7: GCRA burst limit rejects batch cost > max_qps AND /v1/tx/batch charges statements.len()
    let big_batch = c.post(format!("{}/v1/query/batch", p.url())).header("x-db-tenant", "aud3").header("authorization", format!("Bearer {rw_key}"))
        .json(&json!({"queries": [{"sql":"SELECT 1"},{"sql":"SELECT 2"},{"sql":"SELECT 3"},{"sql":"SELECT 4"},{"sql":"SELECT 5"}]})).send().await.unwrap();
    assert_eq!(
        big_batch.status(),
        429,
        "BUG-N7: GCRA must reject batch cost > max_qps"
    );
    let big_txb = c.post(format!("{}/v1/tx/batch", p.url())).header("x-db-tenant", "aud3").header("authorization", format!("Bearer {rw_key}"))
        .json(&json!({"statements": [{"sql":"SELECT 1"},{"sql":"SELECT 2"},{"sql":"SELECT 3"},{"sql":"SELECT 4"},{"sql":"SELECT 5"}]})).send().await.unwrap();
    assert_eq!(
        big_txb.status(),
        429,
        "BUG-N7: /v1/tx/batch must charge statements.len() against write quota"
    );

    // Raise quota for functional tests
    assert_eq!(c.patch(format!("{}/v1/admin/tenants/aud3", p.url())).header("authorization", "Bearer adm")
        .json(&json!({"quota": {"max_qps": 500, "max_write_qps": 500, "max_concurrent_queries": 32, "max_active_txns": 32, "max_storage_bytes": 10485760, "max_scan_rows": 1000000, "max_query_timeout_ms": 5000}}))
        .send().await.unwrap().status(), 200);

    // Setup table + two databases
    for sql in [
        "CREATE TABLE kv (id INT PRIMARY KEY, v INT)",
        "CREATE DATABASE db2",
        "INSERT INTO kv VALUES (1, 10)",
    ] {
        assert_eq!(
            c.post(format!("{}/v1/query", p.url()))
                .header("x-db-tenant", "aud3")
                .header("authorization", format!("Bearer {rw_key}"))
                .json(&json!({"sql": sql}))
                .send()
                .await
                .unwrap()
                .status(),
            200
        );
    }
    assert_eq!(
        c.post(format!("{}/v1/query", p.url()))
            .header("x-db-tenant", "aud3")
            .header("x-db-database", "db2")
            .header("authorization", format!("Bearer {rw_key}"))
            .json(&json!({"sql": "CREATE TABLE kv (id INT PRIMARY KEY, v INT)"}))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );

    // BUG-N6: CREATE INDEX honors Idempotency-Key on retry AND req_hash includes X-DB-Database header!
    let idx1 = c
        .post(format!("{}/v1/query", p.url()))
        .header("x-db-tenant", "aud3")
        .header("authorization", format!("Bearer {rw_key}"))
        .header("idempotency-key", "ik-idx-1")
        .json(&json!({"sql": "CREATE INDEX idx_v ON kv (v)"}))
        .send()
        .await
        .unwrap();
    assert_eq!(idx1.status(), 200);
    let idx2 = c
        .post(format!("{}/v1/query", p.url()))
        .header("x-db-tenant", "aud3")
        .header("authorization", format!("Bearer {rw_key}"))
        .header("idempotency-key", "ik-idx-1")
        .json(&json!({"sql": "CREATE INDEX idx_v ON kv (v)"}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        idx2.status(),
        200,
        "BUG-N6: CREATE INDEX idempotent retry must replay 200 OK"
    );
    assert_eq!(
        idx2.headers()
            .get("x-idempotency-replayed")
            .and_then(|v| v.to_str().ok()),
        Some("true")
    );

    let ins_d1 = c
        .post(format!("{}/v1/query", p.url()))
        .header("x-db-tenant", "aud3")
        .header("x-db-database", "default")
        .header("authorization", format!("Bearer {rw_key}"))
        .header("idempotency-key", "ik-db-scope")
        .json(&json!({"sql": "INSERT INTO kv VALUES (2, 20)"}))
        .send()
        .await
        .unwrap();
    assert_eq!(ins_d1.status(), 200);
    let ins_d2 = c
        .post(format!("{}/v1/query", p.url()))
        .header("x-db-tenant", "aud3")
        .header("x-db-database", "db2")
        .header("authorization", format!("Bearer {rw_key}"))
        .header("idempotency-key", "ik-db-scope")
        .json(&json!({"sql": "INSERT INTO kv VALUES (2, 20)"}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        ins_d2.status(),
        400,
        "BUG-N6: reusing Idempotency-Key across different X-DB-Database headers must be rejected"
    );

    // BUG-N8: /v1/query/batch honors X-DB-As-Of-LSN
    let lsn_before_upd = p.state.sql().storage().visible_lsn();
    assert_eq!(
        c.post(format!("{}/v1/query", p.url()))
            .header("x-db-tenant", "aud3")
            .header("authorization", format!("Bearer {rw_key}"))
            .json(&json!({"sql": "UPDATE kv SET v = 999 WHERE id = 1"}))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    let batch_asof: Value = c
        .post(format!("{}/v1/query/batch", p.url()))
        .header("x-db-tenant", "aud3")
        .header("authorization", format!("Bearer {rw_key}"))
        .header("x-db-as-of-lsn", lsn_before_upd.to_string())
        .json(&json!({"queries": [{"sql": "SELECT v FROM kv WHERE id = 1"}]}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        batch_asof["results"][0]["rows"],
        json!([[10]]),
        "BUG-N8: /v1/query/batch must honor X-DB-As-Of-LSN"
    );

    // BUG-N4: ReadOnly key committing read_only tx on Primary does NOT advance visible_lsn, AND read_only tx commit on Replica succeeds!
    let lsn_pre_ro = p.state.sql().storage().visible_lsn();
    let ro_beg: Value = c
        .post(format!("{}/v1/tx/begin", p.url()))
        .header("x-db-tenant", "aud3")
        .header("authorization", format!("Bearer {ro_key}"))
        .json(&json!({"read_only": true}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let ro_tx = ro_beg["tx_id"].as_str().unwrap();
    let ro_com = c
        .post(format!("{}/v1/tx/commit", p.url()))
        .header("x-db-tenant", "aud3")
        .header("authorization", format!("Bearer {ro_key}"))
        .header("idempotency-key", "ro-bypass-try")
        .json(&json!({"tx_id": ro_tx}))
        .send()
        .await
        .unwrap();
    assert_eq!(ro_com.status(), 200);
    assert_eq!(
        p.state.sql().storage().visible_lsn(),
        lsn_pre_ro,
        "BUG-N4: ReadOnly key /v1/tx/commit must NOT write WAL"
    );
    // Replica read_only tx begin + commit with Idempotency-Key succeeds (no 403 ReadOnly!)
    tokio::time::sleep(Duration::from_millis(80)).await;
    let rep_beg: Value = c
        .post(format!("{}/v1/tx/begin", r.url()))
        .header("x-db-tenant", "aud3")
        .header("authorization", format!("Bearer {ro_key}"))
        .json(&json!({"read_only": true}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let rep_tx = rep_beg["tx_id"].as_str().unwrap();
    let rep_com = c
        .post(format!("{}/v1/tx/commit", r.url()))
        .header("x-db-tenant", "aud3")
        .header("authorization", format!("Bearer {ro_key}"))
        .header("idempotency-key", "rep-ro-ik")
        .json(&json!({"tx_id": rep_tx}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        rep_com.status(),
        200,
        "BUG-N4: read_only tx commit on Replica must succeed even with Idempotency-Key"
    );

    // BUG-N1: Fenced Primary MUST reject BOTH reads and writes (no stale reads!)
    p.state.primary_storage().unwrap().mark_fenced();
    let fenced_read = c
        .post(format!("{}/v1/query", p.url()))
        .header("x-db-tenant", "aud3")
        .header("authorization", format!("Bearer {rw_key}"))
        .json(&json!({"sql": "SELECT v FROM kv WHERE id = 1"}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        fenced_read.status(),
        503,
        "BUG-N1: fenced Primary MUST reject reads with 503!"
    );

    router.shutdown().await;
    r.shutdown().await;
    p.shutdown().await;
}

#[tokio::test]
async fn test_audit_round4_online_idx_no_deadlock_replica_auth_lsn_router_503_and_ro_tx_migration()
{
    let dir = tempfile::tempdir().unwrap();
    let store = ObjectStoreConfig::LocalFs {
        root: dir.path().to_string_lossy().into(),
    };
    let scfg = StorageConfig {
        object_store: store.clone(),
        group_commit_interval_ms: 2,
        replica_poll_interval_ms: 25,
        ..StorageConfig::default()
    };
    let auth = AuthConfig {
        auth_enabled: true,
        admin_token: Some("adm".into()),
    };

    let p = start_primary_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "c1",
        scfg.clone(),
        TxnConfig::default(),
        auth.clone(),
        ServerOptions::default(),
    )
    .await
    .unwrap();
    let r = start_replica_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "c1",
        scfg,
        TxnConfig::default(),
        auth,
        Some(p.url()),
        ServerOptions::default(),
    )
    .await
    .unwrap();
    let router = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        p.url(),
        vec![r.url()],
        RouterOptions {
            admin_token: Some("adm".into()),
            ..RouterOptions::default()
        },
    )
    .await
    .unwrap();
    let c = http();

    // R4-N3: Create tenant -> capture X-DB-LSN header -> immediately read on Replica with X-DB-Min-LSN -> must wait_for_lsn BEFORE auth and return 200 (not 404/401)!
    let cr_resp = c
        .post(format!("{}/v1/admin/tenants", p.url()))
        .header("authorization", "Bearer adm")
        .json(&json!({"slug": "r4t"}))
        .send()
        .await
        .unwrap();
    assert_eq!(cr_resp.status(), 201);
    let create_lsn = cr_resp
        .headers()
        .get("x-db-lsn")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<u64>().ok())
        .expect("X-DB-LSN must be attached on tenant create");
    let created: Value = cr_resp.json().await.unwrap();
    let rw_key = created["initial_api_key"].as_str().unwrap().to_string();
    let key_id = created["tenant"]["api_keys"][0]["key_id"]
        .as_str()
        .unwrap()
        .to_string();

    let rep_q = c
        .post(format!("{}/v1/query", r.url()))
        .header("x-db-tenant", "r4t")
        .header("authorization", format!("Bearer {rw_key}"))
        .header("x-db-min-lsn", create_lsn.to_string())
        .json(&json!({"sql": "SELECT 1"}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        rep_q.status(),
        200,
        "R4-N3: Replica must wait_for_lsn BEFORE authenticate_tenant!"
    );

    // R4-N3 security: Revoke key at lsn_rev, write secret at lsn_sec > lsn_rev; Replica query with revoked key + X-DB-Min-LSN=lsn_sec MUST fail 401!
    let (_, extra_rw) = {
        let ir: Value = c
            .post(format!("{}/v1/admin/tenants/r4t/keys", p.url()))
            .header("authorization", "Bearer adm")
            .json(&json!({"role": "read_write"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        (
            ir["key_id"].as_str().unwrap().to_string(),
            ir["api_key"].as_str().unwrap().to_string(),
        )
    };
    assert_eq!(
        c.post(format!("{}/v1/query", p.url()))
            .header("x-db-tenant", "r4t")
            .header("authorization", format!("Bearer {extra_rw}"))
            .json(&json!({"sql": "CREATE TABLE sec (id INT PRIMARY KEY, v INT)"}))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    assert_eq!(
        c.delete(format!("{}/v1/admin/tenants/r4t/keys/{key_id}", p.url()))
            .header("authorization", "Bearer adm")
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    let sec_ins = c
        .post(format!("{}/v1/query", p.url()))
        .header("x-db-tenant", "r4t")
        .header("authorization", format!("Bearer {extra_rw}"))
        .json(&json!({"sql": "INSERT INTO sec VALUES (1, 42)"}))
        .send()
        .await
        .unwrap();
    assert_eq!(sec_ins.status(), 200);
    let sec_lsn = sec_ins
        .headers()
        .get("x-db-lsn")
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    let revoked_read = c
        .post(format!("{}/v1/query", r.url()))
        .header("x-db-tenant", "r4t")
        .header("authorization", format!("Bearer {rw_key}"))
        .header("x-db-min-lsn", &sec_lsn)
        .json(&json!({"sql": "SELECT v FROM sec WHERE id = 1"}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        revoked_read.status(),
        401,
        "R4-N3: revoked key must NEVER read post-revocation data via Replica wait_for_lsn!"
    );

    // R4-N6: In-flight RW tx committing with Idempotency-Key during MigratingReadOnly MUST persist & replay idempotency!
    let beg: Value = c
        .post(format!("{}/v1/tx/begin", p.url()))
        .header("x-db-tenant", "r4t")
        .header("authorization", format!("Bearer {extra_rw}"))
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let tx_id = beg["tx_id"].as_str().unwrap().to_string();
    assert_eq!(
        c.post(format!("{}/v1/query", p.url()))
            .header("x-db-tenant", "r4t")
            .header("authorization", format!("Bearer {extra_rw}"))
            .header("x-tx-id", &tx_id)
            .json(&json!({"sql": "INSERT INTO sec VALUES (2, 99)"}))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    assert_eq!(
        c.patch(format!("{}/v1/admin/tenants/r4t", p.url()))
            .header("authorization", "Bearer adm")
            .json(&json!({"status": "migrating_read_only"}))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    let com1 = c
        .post(format!("{}/v1/tx/commit", p.url()))
        .header("x-db-tenant", "r4t")
        .header("authorization", format!("Bearer {extra_rw}"))
        .header("idempotency-key", "ik-mig-1")
        .json(&json!({"tx_id": &tx_id}))
        .send()
        .await
        .unwrap();
    assert_eq!(com1.status(), 200);
    let com2 = c
        .post(format!("{}/v1/tx/commit", p.url()))
        .header("x-db-tenant", "r4t")
        .header("authorization", format!("Bearer {extra_rw}"))
        .header("idempotency-key", "ik-mig-1")
        .json(&json!({"tx_id": &tx_id}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        com2.status(),
        200,
        "R4-N6: commit idempotency replay during MigratingReadOnly must return 200 OK"
    );
    assert_eq!(
        com2.headers()
            .get("x-idempotency-replayed")
            .and_then(|v| v.to_str().ok()),
        Some("true")
    );

    // Restore Active & test R4-N1: synchronous CREATE INDEX + concurrent freeze_tenant_writes MUST NOT deadlock!
    assert_eq!(
        c.patch(format!("{}/v1/admin/tenants/r4t", p.url()))
            .header("authorization", "Bearer adm")
            .json(&json!({"status": "active"}))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    let p_url = p.url();
    let k_clone = extra_rw.clone();
    let c_idx = http();
    let idx_task = tokio::spawn(async move {
        c_idx
            .post(format!("{p_url}/v1/query"))
            .header("x-db-tenant", "r4t")
            .header("authorization", format!("Bearer {k_clone}"))
            .json(&json!({"sql": "CREATE INDEX idx_sec_v ON sec (v)"}))
            .send()
            .await
            .unwrap()
            .status()
    });
    let tid_r4 = p
        .state
        .sql()
        .tenants()
        .get_tenant("r4t")
        .await
        .unwrap()
        .unwrap()
        .tenant_id;
    let freeze_res = tokio::time::timeout(Duration::from_secs(2), async {
        let _fg = p
            .state
            .sql()
            .txn_manager()
            .freeze_tenant_writes(tid_r4)
            .await;
    })
    .await;
    assert!(
        freeze_res.is_ok(),
        "R4-N1: freeze_tenant_writes must NOT self-deadlock against synchronous CREATE INDEX!"
    );
    let idx_status = tokio::time::timeout(Duration::from_secs(3), idx_task)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(idx_status, 200);

    // R4-N4: Router returns structured retryable 503 JSON when Primary is unreachable (not plain-text non-retryable 502!)
    r.shutdown().await;
    p.shutdown().await;
    let down_resp = c
        .post(format!("{}/v1/query", router.url()))
        .header("x-db-tenant", "r4t")
        .header("authorization", format!("Bearer {extra_rw}"))
        .json(&json!({"sql": "SELECT 1"}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        down_resp.status(),
        503,
        "R4-N4: Router upstream transport error must return retryable 503 JSON!"
    );
    let down_body: Value = down_resp.json().await.unwrap();
    assert_eq!(down_body["error"]["retryable"], json!(true));
    router.shutdown().await;
}

#[tokio::test]
async fn test_round3_persistent_router_topology_per_cell_ha_readonly_header_and_paginated_migration()
 {
    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();
    let dir_topo = tempfile::tempdir().unwrap();

    let store_a = ObjectStoreConfig::LocalFs {
        root: dir_a.path().to_string_lossy().into(),
    };
    let store_b = ObjectStoreConfig::LocalFs {
        root: dir_b.path().to_string_lossy().into(),
    };
    let store_topo = ObjectStoreConfig::LocalFs {
        root: dir_topo.path().to_string_lossy().into(),
    };

    let scfg_a = StorageConfig {
        object_store: store_a.clone(),
        group_commit_interval_ms: 2,
        replica_poll_interval_ms: 25,
        ..StorageConfig::default()
    };
    let scfg_b = StorageConfig {
        object_store: store_b.clone(),
        group_commit_interval_ms: 2,
        replica_poll_interval_ms: 25,
        ..StorageConfig::default()
    };
    let auth = AuthConfig {
        auth_enabled: true,
        admin_token: Some("adm".into()),
    };

    // Cell A: Primary A + Replica A
    let primary_a = start_primary_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "cell-a",
        scfg_a.clone(),
        TxnConfig::default(),
        auth.clone(),
        ServerOptions::default(),
    )
    .await
    .unwrap();
    let replica_a = start_replica_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "cell-a",
        scfg_a,
        TxnConfig::default(),
        auth.clone(),
        Some(primary_a.url()),
        ServerOptions::default(),
    )
    .await
    .unwrap();

    // Cell B: HA Primary B1 + HA Auto-Promote Standby B2 (non-default cell!)
    let ha_b1 = HaConfig {
        enabled: true,
        node_id: "cell-b-p1".into(),
        advertise_url: None,
        lease_ttl_ms: 700,
        auto_promote: false,
        router_url: None,
        router_admin_token: None,
    };
    let primary_b1 = start_primary_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "cell-b",
        scfg_b.clone(),
        TxnConfig::default(),
        auth.clone(),
        ServerOptions {
            ha: Some(ha_b1),
            ..ServerOptions::default()
        },
    )
    .await
    .unwrap();
    let ha_b2 = HaConfig {
        enabled: true,
        node_id: "cell-b-p2".into(),
        advertise_url: None,
        lease_ttl_ms: 700,
        auto_promote: true,
        router_url: None,
        router_admin_token: None,
    };
    let standby_b2 = start_replica_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "cell-b",
        scfg_b,
        TxnConfig::default(),
        auth,
        Some(primary_b1.url()),
        ServerOptions {
            ha: Some(ha_b2),
            ..ServerOptions::default()
        },
    )
    .await
    .unwrap();

    // Start Router 1 with default cell-a and persistent topology_storage
    let router1 = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        primary_a.url(),
        vec![replica_a.url()],
        RouterOptions {
            admin_token: Some("adm".into()),
            default_cell_id: Some("cell-a".into()),
            topology_storage: Some(store_topo.clone()),
            ..RouterOptions::default()
        },
    )
    .await
    .unwrap();

    let c = http();

    // 1. Register non-default cell-b dynamically WITH ha_storage so Router spawns a dedicated HA lease watcher for cell-b!
    let reg_b = c
        .post(format!("{}/v1/router/cells", router1.url()))
        .header("authorization", "Bearer adm")
        .json(&json!({
            "cell_id": "cell-b",
            "primary_url": primary_b1.url(),
            "replica_urls": [standby_b2.url()],
            "ha_storage": store_b
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(reg_b.status(), 201);

    // 2. Test X-DB-Readonly: 1 fast-path routing header on cell-a -> must route directly to Replica A!
    let t_resp: Value = c
        .post(format!("{}/v1/admin/tenants", primary_a.url()))
        .header("authorization", "Bearer adm")
        .json(&json!({"slug": "mig_big"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let api_key = t_resp["initial_api_key"].as_str().unwrap().to_string();

    let mk = c
        .post(format!("{}/v1/query", router1.url()))
        .header("x-db-tenant", "mig_big")
        .header("authorization", format!("Bearer {api_key}"))
        .json(&json!({"sql": "CREATE TABLE rows_t (id BIGINT PRIMARY KEY, v VARCHAR(32))"}))
        .send()
        .await
        .unwrap();
    assert_eq!(mk.status(), 200);
    let mk_lsn = mk
        .headers()
        .get("x-db-lsn")
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();

    // Insert 550 rows in 5 batches of 110 (exceeds 500-key cursor page size in Stage 1 migration!)
    for batch in 0..5i64 {
        let vals: Vec<String> = (1..=110i64)
            .map(|k| {
                let id = batch * 110 + k;
                format!("({id}, 'v{id}')")
            })
            .collect();
        let sql = format!("INSERT INTO rows_t (id, v) VALUES {}", vals.join(","));
        let r = c
            .post(format!("{}/v1/query", router1.url()))
            .header("x-db-tenant", "mig_big")
            .header("authorization", format!("Bearer {api_key}"))
            .json(&json!({"sql": sql}))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 200);
    }

    // Read with X-DB-Readonly: 1 header -> Router bypasses body SQL parsing and routes to Replica A!
    let ro_resp = c
        .post(format!("{}/v1/query", router1.url()))
        .header("x-db-tenant", "mig_big")
        .header("authorization", format!("Bearer {api_key}"))
        .header("x-db-readonly", "1")
        .header("x-db-min-lsn", &mk_lsn)
        .json(&json!({"sql": "SELECT 1"}))
        .send()
        .await
        .unwrap();
    assert_eq!(ro_resp.status(), 200);
    assert_eq!(
        ro_resp
            .headers()
            .get("x-db-node-role")
            .and_then(|v| v.to_str().ok()),
        Some("replica")
    );

    // 3. Cursor-paginated Live Tenant Migration (> 500 keys!) from cell-a -> cell-b
    let mig: Value = c
        .post(format!("{}/v1/admin/migrations", primary_a.url()))
        .header("authorization", "Bearer adm")
        .json(&json!({
            "tenant_slug": "mig_big",
            "target_cell_id": "cell-b",
            "target_primary_url": primary_b1.url(),
            "router_url": router1.url(),
            "target_admin_token": "adm",
            "router_admin_token": "adm"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        mig["phase"], "completed",
        "paginated live migration failed: {mig}"
    );
    assert!(
        mig["keys_copied"].as_u64().unwrap() >= 550,
        "expected >= 550 keys copied across cursor pages, got: {mig}"
    );

    // 4. Cold-restart Router (router1 -> router2) initialized ONLY with cell-a + topology_storage!
    // router2 MUST hydrate cell-b, its HA watcher, and the mig_big -> cell-b tenant binding from Object Storage!
    router1.shutdown().await;
    let router2 = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        primary_a.url(),
        vec![replica_a.url()],
        RouterOptions {
            admin_token: Some("adm".into()),
            default_cell_id: Some("cell-a".into()),
            topology_storage: Some(store_topo),
            ..RouterOptions::default()
        },
    )
    .await
    .unwrap();

    let cnt: Value = c
        .post(format!("{}/v1/query", router2.url()))
        .header("x-db-tenant", "mig_big")
        .header("authorization", format!("Bearer {api_key}"))
        .json(&json!({"sql": "SELECT COUNT(*) FROM rows_t"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        cnt["rows"][0][0],
        json!(550),
        "restarted Router must route mig_big to persisted cell-b with all 550 rows"
    );

    // 5. Per-cell HA Failover on non-default cell-b: kill primary_b1 -> standby_b2 promotes -> router2's cell-b HA watcher switches primary!
    primary_b1.shutdown().await;
    let mut failover_ok = false;
    for _ in 0..45 {
        let wr = c
            .post(format!("{}/v1/query", router2.url()))
            .header("x-db-tenant", "mig_big")
            .header("authorization", format!("Bearer {api_key}"))
            .json(
                &json!({"sql": "INSERT INTO rows_t (id, v) VALUES (551, 'after-cell-b-failover')"}),
            )
            .send()
            .await;
        if let Ok(resp) = wr
            && resp.status().is_success()
        {
            failover_ok = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(120)).await;
    }
    assert!(
        failover_ok,
        "Router per-cell HA watcher for non-default cell-b must automatically discover promoted standby_b2!"
    );

    let cnt2: Value = c
        .post(format!("{}/v1/query", router2.url()))
        .header("x-db-tenant", "mig_big")
        .header("authorization", format!("Bearer {api_key}"))
        .json(&json!({"sql": "SELECT COUNT(*) FROM rows_t"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(cnt2["rows"][0][0], json!(551));

    router2.shutdown().await;
    standby_b2.shutdown().await;
    replica_a.shutdown().await;
    primary_a.shutdown().await;
}

#[tokio::test]
async fn test_round4_multi_router_concurrent_cas_topology_and_elr_hot_row_throughput() {
    let dir_p = tempfile::tempdir().unwrap();
    let dir_x = tempfile::tempdir().unwrap();
    let dir_y = tempfile::tempdir().unwrap();
    let dir_topo = tempfile::tempdir().unwrap();

    let store_p = ObjectStoreConfig::LocalFs {
        root: dir_p.path().to_string_lossy().into(),
    };
    let store_x = ObjectStoreConfig::LocalFs {
        root: dir_x.path().to_string_lossy().into(),
    };
    let store_y = ObjectStoreConfig::LocalFs {
        root: dir_y.path().to_string_lossy().into(),
    };
    let store_topo = ObjectStoreConfig::LocalFs {
        root: dir_topo.path().to_string_lossy().into(),
    };

    let mk_scfg = |s: ObjectStoreConfig| StorageConfig {
        object_store: s,
        group_commit_interval_ms: 3,
        ..StorageConfig::default()
    };
    let auth = AuthConfig {
        auth_enabled: false,
        admin_token: Some("adm".into()),
    };

    let p_main = start_primary_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "cell-main",
        mk_scfg(store_p),
        TxnConfig::default(),
        auth.clone(),
        ServerOptions::default(),
    )
    .await
    .unwrap();
    let p_x = start_primary_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "cell-x",
        mk_scfg(store_x),
        TxnConfig::default(),
        auth.clone(),
        ServerOptions::default(),
    )
    .await
    .unwrap();
    let p_y = start_primary_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "cell-y",
        mk_scfg(store_y),
        TxnConfig::default(),
        auth.clone(),
        ServerOptions::default(),
    )
    .await
    .unwrap();

    // 1. Start TWO active-active Router instances sharing the exact same `topology_storage`!
    let ropts = || RouterOptions {
        admin_token: Some("adm".into()),
        default_cell_id: Some("cell-main".into()),
        topology_storage: Some(store_topo.clone()),
        ..RouterOptions::default()
    };
    let router_a = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        p_main.url(),
        vec![],
        ropts(),
    )
    .await
    .unwrap();
    let router_b = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        p_main.url(),
        vec![],
        ropts(),
    )
    .await
    .unwrap();

    // Concurrently register different cells & tenant bindings on router_a and router_b -> CAS loop must merge with ZERO lost updates!
    let (ca, cb) = (http(), http());
    let (ra_url, rb_url, px_url, py_url) = (router_a.url(), router_b.url(), p_x.url(), p_y.url());
    let task_a = tokio::spawn(async move {
        assert_eq!(
            ca.post(format!("{ra_url}/v1/router/cells"))
                .header("authorization", "Bearer adm")
                .json(&json!({"cell_id": "cell-x", "primary_url": px_url, "replica_urls": []}))
                .send()
                .await
                .unwrap()
                .status(),
            201
        );
        assert_eq!(
            ca.put(format!("{ra_url}/v1/router/tenants/tenant_x/cell"))
                .header("authorization", "Bearer adm")
                .json(&json!({"cell_id": "cell-x"}))
                .send()
                .await
                .unwrap()
                .status(),
            200
        );
    });
    let task_b = tokio::spawn(async move {
        assert_eq!(
            cb.post(format!("{rb_url}/v1/router/cells"))
                .header("authorization", "Bearer adm")
                .json(&json!({"cell_id": "cell-y", "primary_url": py_url, "replica_urls": []}))
                .send()
                .await
                .unwrap()
                .status(),
            201
        );
        assert_eq!(
            cb.put(format!("{rb_url}/v1/router/tenants/tenant_y/cell"))
                .header("authorization", "Bearer adm")
                .json(&json!({"cell_id": "cell-y"}))
                .send()
                .await
                .unwrap()
                .status(),
            200
        );
    });
    task_a.await.unwrap();
    task_b.await.unwrap();

    // Boot a third Router on the shared `topology_storage` and verify BOTH cell-x/tenant_x AND cell-y/tenant_y survived!
    let router_c = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        p_main.url(),
        vec![],
        ropts(),
    )
    .await
    .unwrap();
    let c = http();
    let topo: Value = c
        .get(format!("{}/v1/router/topology", router_c.url()))
        .header("authorization", "Bearer adm")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let cell_ids: Vec<&str> = topo["cells"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v["cell_id"].as_str())
        .collect();
    assert!(
        cell_ids.contains(&"cell-x") && cell_ids.contains(&"cell-y"),
        "CAS topology merge lost a cell: {topo}"
    );
    assert_eq!(topo["tenant_bindings"]["tenant_x"], json!("cell-x"));
    assert_eq!(topo["tenant_bindings"]["tenant_y"], json!("cell-y"));
    assert!(router_c.state.directory.topology_revision() >= 4);

    // 2. End-to-End Hot-Row Concurrent Sync Updates under Early Lock Release (16 concurrent writers on `id = 1`)!
    assert_eq!(
        c.post(format!("{}/v1/query", router_c.url()))
            .json(&json!({"sql": "CREATE TABLE hot_cnt (id INT PRIMARY KEY, v INT NOT NULL)"}))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    assert_eq!(
        c.post(format!("{}/v1/query", router_c.url()))
            .json(&json!({"sql": "INSERT INTO hot_cnt VALUES (1, 0)"}))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );

    let mut writers = Vec::new();
    for _ in 0..16 {
        let cli = http();
        let url = format!("{}/v1/query", router_c.url());
        writers.push(tokio::spawn(async move {
            let resp = cli.post(url)
                .json(&json!({"sql": "UPDATE hot_cnt SET v = v + 1 WHERE id = 1", "durability": "sync"}))
                .send().await.unwrap();
            assert_eq!(resp.status(), 200);
            let vis: u64 = resp.headers().get("x-db-lsn").unwrap().to_str().unwrap().parse().unwrap();
            let dur: u64 = resp.headers().get("x-db-durable-lsn").unwrap().to_str().unwrap().parse().unwrap();
            assert!(dur >= vis, "Sync ELR HTTP response must only return once durable_lsn ({dur}) >= commit_lsn ({vis})");
        }));
    }
    for w in writers {
        w.await.unwrap();
    }

    let final_cnt: Value = c
        .post(format!("{}/v1/query", router_c.url()))
        .json(&json!({"sql": "SELECT v FROM hot_cnt WHERE id = 1"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        final_cnt["rows"][0][0],
        json!(16),
        "16 concurrent hot-row Sync ELR increments must produce exact count 16"
    );

    router_a.shutdown().await;
    router_b.shutdown().await;
    router_c.shutdown().await;
    p_x.shutdown().await;
    p_y.shutdown().await;
    p_main.shutdown().await;
}

#[tokio::test]
async fn test_k8s_statefulset_symmetric_auto_promote_and_rolling_restart() {
    let dir = tempfile::tempdir().unwrap();
    let store = ObjectStoreConfig::LocalFs {
        root: dir.path().to_string_lossy().into(),
    };
    let scfg = StorageConfig {
        object_store: store.clone(),
        group_commit_interval_ms: 2,
        replica_poll_interval_ms: 25,
        ..StorageConfig::default()
    };
    let auth = AuthConfig {
        auth_enabled: false,
        admin_token: Some("k8s-adm".into()),
    };
    let mk_ha = |id: &str| HaConfig {
        enabled: true,
        node_id: id.into(),
        advertise_url: None,
        lease_ttl_ms: 600,
        auto_promote: true,
        router_url: None,
        router_admin_token: None,
    };

    // Start 3 symmetric StatefulSet-style nodes — all launched as auto-promoting replicas with no static primary_url.
    let n0 = start_replica_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "k8s-cell",
        scfg.clone(),
        TxnConfig::default(),
        auth.clone(),
        None,
        ServerOptions {
            ha: Some(mk_ha("simpledb-node-0")),
            ..ServerOptions::default()
        },
    )
    .await
    .unwrap();
    let n1 = start_replica_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "k8s-cell",
        scfg.clone(),
        TxnConfig::default(),
        auth.clone(),
        None,
        ServerOptions {
            ha: Some(mk_ha("simpledb-node-1")),
            ..ServerOptions::default()
        },
    )
    .await
    .unwrap();
    let n2 = start_replica_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "k8s-cell",
        scfg.clone(),
        TxnConfig::default(),
        auth.clone(),
        None,
        ServerOptions {
            ha: Some(mk_ha("simpledb-node-2")),
            ..ServerOptions::default()
        },
    )
    .await
    .unwrap();

    let (u0, u1, u2) = (n0.url(), n1.url(), n2.url());
    let router = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        u0.clone(),
        vec![u1.clone(), u2.clone()],
        RouterOptions {
            admin_token: Some("k8s-adm".into()),
            default_cell_id: Some("k8s-cell".into()),
            ha_storage: Some(store.clone()),
            ..RouterOptions::default()
        },
    )
    .await
    .unwrap();
    let rurl = router.url();
    let c = http();

    // 1. Wait for initial symmetric election + Router HA watcher convergence (1 Primary + 2 healthy Replicas).
    let mut initial_leader = String::new();
    for _ in 0..50 {
        tokio::time::sleep(Duration::from_millis(120)).await;
        let rh = c.get(format!("{rurl}/v1/ready")).send().await.unwrap();
        if rh.status() == 200 {
            let body: Value = rh.json().await.unwrap();
            let purl = body["primary_url"].as_str().unwrap_or("").to_string();
            let ph: Value = c
                .get(format!("{purl}/v1/health"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if ph["role"] == "primary"
                && body["primary_healthy"] == true
                && body["healthy_replicas"] == 2
            {
                initial_leader = purl;
                break;
            }
        }
    }
    assert!(
        !initial_leader.is_empty(),
        "symmetric StatefulSet nodes must elect 1 primary + 2 healthy replicas"
    );

    // 2. Write data through Router and verify RYW read hits a replica.
    assert_eq!(
        c.post(format!("{rurl}/v1/query"))
            .json(&json!({"sql": "CREATE TABLE k8s_t (id BIGINT PRIMARY KEY, v VARCHAR(32))"}))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    let w1 = c
        .post(format!("{rurl}/v1/query"))
        .json(&json!({"sql": "INSERT INTO k8s_t VALUES (1, 'before_rollout')"}))
        .send()
        .await
        .unwrap();
    assert_eq!(w1.status(), 200);
    let lsn1 = w1
        .headers()
        .get("x-db-lsn")
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    let r1 = c
        .post(format!("{rurl}/v1/query"))
        .header("x-db-readonly", "1")
        .header("x-db-min-lsn", &lsn1)
        .json(&json!({"sql": "SELECT v FROM k8s_t WHERE id = 1"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), 200);
    assert_eq!(
        r1.headers()
            .get("x-db-node-role")
            .and_then(|v| v.to_str().ok()),
        Some("replica")
    );

    // 3. Simulate rolling restart of whichever Pod is currently Primary.
    let mut nodes = vec![n0, n1, n2];
    let leader_idx = nodes
        .iter()
        .position(|n| n.url() == initial_leader)
        .unwrap();
    let old_leader = nodes.remove(leader_idx);
    let old_addr = old_leader.addr;
    let old_id = format!("simpledb-node-{leader_idx}");
    old_leader.shutdown().await;

    // Wait for one of the remaining 2 replicas to auto-promote and Router to switch primary_url.
    let mut new_leader = String::new();
    for _ in 0..50 {
        tokio::time::sleep(Duration::from_millis(120)).await;
        let body: Value = c
            .get(format!("{rurl}/v1/health"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let purl = body["primary_url"].as_str().unwrap_or("").to_string();
        if purl != initial_leader && body["primary_healthy"] == true {
            let ph: Value = c
                .get(format!("{purl}/v1/health"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if ph["role"] == "primary" {
                new_leader = purl;
                break;
            }
        }
    }
    assert!(
        !new_leader.is_empty(),
        "failover to a surviving StatefulSet pod must succeed"
    );

    // 4. Write new row after failover (RPO=0 check), then recreate old Pod at the exact same address!
    assert_eq!(
        c.post(format!("{rurl}/v1/query"))
            .json(&json!({"sql": "INSERT INTO k8s_t VALUES (2, 'after_failover')"}))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    let rejoined = start_replica_node_with_options(
        old_addr,
        "k8s-cell",
        scfg,
        TxnConfig::default(),
        auth,
        None,
        ServerOptions {
            ha: Some(mk_ha(&old_id)),
            ..ServerOptions::default()
        },
    )
    .await
    .unwrap();
    nodes.push(rejoined);

    // Router must automatically restore old Primary into the healthy replica pool (back to 2 healthy replicas!).
    let mut restored_two_replicas = false;
    for _ in 0..30 {
        tokio::time::sleep(Duration::from_millis(120)).await;
        let body: Value = c
            .get(format!("{rurl}/v1/ready"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if body["primary_healthy"] == true
            && body["healthy_replicas"] == 2
            && body["total_replicas"] == 2
        {
            restored_two_replicas = true;
            break;
        }
    }
    assert!(
        restored_two_replicas,
        "restarted former primary pod must automatically rejoin Router replica pool"
    );

    let cnt: Value = c
        .post(format!("{rurl}/v1/query"))
        .json(&json!({"sql": "SELECT COUNT(*) FROM k8s_t"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(cnt["rows"][0][0], json!(2));

    router.shutdown().await;
    for n in nodes {
        n.shutdown().await;
    }
}

#[tokio::test]
async fn deep_audit_router_role_health_tx_readonly_routing_and_replica_begin_rejection() {
    let dir = tempfile::tempdir().unwrap();
    let scfg = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs {
            root: dir.path().to_string_lossy().into(),
        },
        group_commit_interval_ms: 2,
        replica_poll_interval_ms: 20,
        ..StorageConfig::default()
    };
    let primary = start_primary_node(
        "127.0.0.1:0".parse().unwrap(),
        "c1",
        scfg.clone(),
        TxnConfig::default(),
        AuthConfig::default(),
    )
    .await
    .unwrap();
    let replica = start_replica_node(
        "127.0.0.1:0".parse().unwrap(),
        "c1",
        scfg,
        TxnConfig::default(),
        AuthConfig::default(),
        Some(primary.url()),
    )
    .await
    .unwrap();
    let c = http();

    // 1. Replica MUST reject read-write /v1/tx/begin immediately (403 ReadOnly)
    let rw_beg = c
        .post(format!("{}/v1/tx/begin", replica.url()))
        .json(&json!({"read_only": false}))
        .send()
        .await
        .unwrap();
    assert_eq!(rw_beg.status(), 403, "replica must reject RW /v1/tx/begin");

    // 2. Router pointing its primary_url at a Replica MUST NOT mark primary_healthy = true!
    let bad_router = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        replica.url(),
        vec![],
        RouterOptions::default(),
    )
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let bh: Value = c
        .get(format!("{}/v1/health", bad_router.url()))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        bh["primary_healthy"],
        json!(false),
        "router must not mark a replica node as a healthy primary"
    );
    bad_router.shutdown().await;

    // 3. Router with x-db-readonly: 1 header AND tx_id in JSON body MUST still route to Primary (not Replica)!
    let router = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        primary.url(),
        vec![replica.url()],
        RouterOptions::default(),
    )
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(
        c.post(format!("{}/v1/query", router.url()))
            .json(&json!({"sql": "CREATE TABLE r_tx (id INT PRIMARY KEY, v INT)"}))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    let tx_resp: Value = c
        .post(format!("{}/v1/tx/begin", router.url()))
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let tx_id = tx_resp["tx_id"].as_str().unwrap().to_string();
    assert_eq!(
        c.post(format!("{}/v1/query", router.url()))
            .json(&json!({"sql": "INSERT INTO r_tx VALUES (1, 99)", "tx_id": tx_id}))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    let q_ro_tx = c
        .post(format!("{}/v1/query", router.url()))
        .header("x-db-readonly", "1")
        .json(&json!({"sql": "SELECT v FROM r_tx WHERE id = 1", "tx_id": tx_id}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        q_ro_tx.status(),
        200,
        "body tx_id with x-db-readonly header must route to primary and see uncommitted write"
    );
    assert_eq!(
        q_ro_tx
            .headers()
            .get("x-db-node-role")
            .and_then(|v| v.to_str().ok()),
        Some("primary")
    );
    let q_body: Value = q_ro_tx.json().await.unwrap();
    assert_eq!(q_body["rows"][0][0], json!(99));
    let _ = c
        .post(format!("{}/v1/tx/rollback", router.url()))
        .json(&json!({"tx_id": tx_id}))
        .send()
        .await
        .unwrap();

    router.shutdown().await;
    replica.shutdown().await;
    primary.shutdown().await;
}

#[tokio::test]
async fn test_pitr_min_retained_gc_ts_as_of_lsn_guard_and_router_cas_aba_guard() {
    use simpledb_router::{
        CellPool, PersistedCellSpec, PersistedRouterTopology, RouterDirectory,
        router_topology_version_path,
    };
    use simpledb_storage::ObjectStoreClient;

    // 1. PITR restore MUST set min_retained_gc_ts = target_lsn, and queries/schema at as_of_lsn < target_lsn MUST fail (not return corrupt/empty rows)!
    let src_dir = tempfile::tempdir().unwrap();
    let dst_dir = tempfile::tempdir().unwrap();
    let src_store = ObjectStoreConfig::LocalFs {
        root: src_dir.path().to_string_lossy().into(),
    };
    let dst_store = ObjectStoreConfig::LocalFs {
        root: dst_dir.path().to_string_lossy().into(),
    };
    let mk_scfg = |s: ObjectStoreConfig| StorageConfig {
        object_store: s,
        group_commit_interval_ms: 2,
        ..StorageConfig::default()
    };

    let primary = start_primary_node(
        "127.0.0.1:0".parse().unwrap(),
        "pitr-c1",
        mk_scfg(src_store.clone()),
        TxnConfig::default(),
        AuthConfig::default(),
    )
    .await
    .unwrap();
    let c = http();
    assert_eq!(
        c.post(format!("{}/v1/query", primary.url()))
            .json(&json!({"sql": "CREATE TABLE hist_t (id BIGINT PRIMARY KEY, val VARCHAR(32))"}))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    let r1: Value = c
        .post(format!("{}/v1/query", primary.url()))
        .json(&json!({"sql": "INSERT INTO hist_t VALUES (1, 'v1')"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let lsn_v1 = r1["lsn"].as_u64().unwrap();
    let r2: Value = c
        .post(format!("{}/v1/query", primary.url()))
        .json(&json!({"sql": "UPDATE hist_t SET val = 'v2' WHERE id = 1"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let lsn_v2 = r2["lsn"].as_u64().unwrap();
    assert!(lsn_v2 > lsn_v1);
    assert_eq!(
        c.post(format!("{}/v1/query", primary.url()))
            .json(&json!({"sql": "UPDATE hist_t SET val = 'v3_bad' WHERE id = 1"}))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    primary.shutdown().await;

    let rep = restore_pitr(&src_store, &dst_store, PitrTarget::Lsn(lsn_v2))
        .await
        .unwrap();
    assert_eq!(rep.resolved_target_lsn, lsn_v2);

    let restored = start_primary_node(
        "127.0.0.1:0".parse().unwrap(),
        "pitr-c1",
        mk_scfg(dst_store),
        TxnConfig::default(),
        AuthConfig::default(),
    )
    .await
    .unwrap();
    assert_eq!(
        restored
            .state
            .current_runtime()
            .sql
            .storage()
            .min_retained_gc_ts(),
        lsn_v2,
        "PITR manifest must set min_retained_gc_ts = target_lsn"
    );

    // Exact target_lsn query MUST succeed and return 'v2'
    let ok_resp = c
        .post(format!("{}/v1/query", restored.url()))
        .header("x-db-as-of-lsn", lsn_v2.to_string())
        .json(&json!({"sql": "SELECT val FROM hist_t WHERE id = 1"}))
        .send()
        .await
        .unwrap();
    assert_eq!(ok_resp.status(), 200);
    let ok_json: Value = ok_resp.json().await.unwrap();
    assert_eq!(ok_json["rows"], json!([["v2"]]));

    // Historical query BEFORE target_lsn (lsn_v1 < target_lsn) MUST return error (never silently corrupt/empty)!
    let stale_q = c
        .post(format!("{}/v1/query", restored.url()))
        .header("x-db-as-of-lsn", lsn_v1.to_string())
        .json(&json!({"sql": "SELECT val FROM hist_t WHERE id = 1"}))
        .send()
        .await
        .unwrap();
    assert!(
        !stale_q.status().is_success(),
        "as_of_lsn < PITR target_lsn must fail"
    );
    let stale_q_txt = stale_q.text().await.unwrap();
    assert!(
        stale_q_txt.contains("precedes compacted GC watermark"),
        "expected GC watermark error, got: {stale_q_txt}"
    );

    // /v1/schema?as_of_lsn=<lsn_v1> MUST also fail!
    let stale_sch = c
        .get(format!(
            "{}/v1/schema?database=default&as_of_lsn={lsn_v1}",
            restored.url()
        ))
        .send()
        .await
        .unwrap();
    assert!(
        !stale_sch.status().is_success(),
        "/v1/schema at as_of_lsn < min_retained_gc_ts must fail"
    );
    restored.shutdown().await;

    // 2. Active-Active Router CAS topology: lagging router past >64 GC'd revisions syncs cleanly AND never orphans updates via ABA resurrection
    let topo_store = ObjectStoreClient::new(&ObjectStoreConfig::Memory).unwrap();
    let dir_a = RouterDirectory::new(CellPool::new(
        "default",
        "http://127.0.0.1:4000".into(),
        vec![],
    ));
    let dir_b = RouterDirectory::new(CellPool::new(
        "default",
        "http://127.0.0.1:4000".into(),
        vec![],
    ));
    dir_a.set_topology_store(topo_store.clone());
    dir_b.set_topology_store(topo_store.clone());

    // Both routers sync to rev 1
    dir_a
        .cas_mutate_topology(|d| {
            d.upsert_cell("cell-init".into(), "http://127.0.0.1:4001".into(), vec![]);
        })
        .await
        .unwrap();
    assert!(dir_b.sync_topology_from_store().await.unwrap());
    assert_eq!(dir_a.topology_revision(), 1);
    assert_eq!(dir_b.topology_revision(), 1);

    // Router B advances 72 revisions (exceeding KEEP=64 -> GC deletes rev 1..=9!)
    for i in 0..72u64 {
        let cid = format!("cell-b-{i}");
        let url = format!("http://127.0.0.1:{}", 5000 + i);
        dir_b
            .cas_mutate_topology(|d| {
                d.upsert_cell(cid.clone(), url.clone(), vec![]);
            })
            .await
            .unwrap();
    }
    assert_eq!(dir_b.topology_revision(), 73);
    assert!(
        topo_store
            .get(&router_topology_version_path(2))
            .await
            .unwrap()
            .is_none(),
        "old rev 2 must have been GC'd"
    );

    // Router A wakes up still at rev 1 and mutates topology -> must catch up past >64 GC'd revisions to 73 and commit at 74!
    dir_a
        .cas_mutate_topology(|d| {
            d.upsert_cell("cell-a-late".into(), "http://127.0.0.1:6001".into(), vec![]);
        })
        .await
        .unwrap();
    assert_eq!(dir_a.topology_revision(), 74);
    assert!(
        topo_store
            .get(&router_topology_version_path(2))
            .await
            .unwrap()
            .is_none(),
        "must NOT resurrect GC'd rev 2"
    );
    assert!(dir_b.sync_topology_from_store().await.unwrap());
    assert_eq!(dir_b.topology_revision(), 74);
    assert!(
        dir_b.cells.contains_key("cell-a-late"),
        "Router A's update must be visible to Router B"
    );
    assert!(
        dir_a.cells.contains_key("cell-b-71"),
        "Router B's updates must be visible to Router A"
    );

    // Also verify post-write ABA detection explicitly when rev `next_rev` sits below an existing gap `> next_rev + 1`
    let gap_store = ObjectStoreClient::new(&ObjectStoreConfig::Memory).unwrap();
    let high_topo = PersistedRouterTopology {
        revision: 80,
        cells: vec![PersistedCellSpec {
            cell_id: "default".into(),
            primary_url: "http://127.0.0.1:4000".into(),
            primary_term: 1,
            replica_urls: vec![],
            ha_storage: None,
            ha_coordinator: None,
        }],
        tenant_bindings: [("t_high".into(), "default".into())].into_iter().collect(),
        write_nonce: None,
        prev_nonce: None,
        recent_nonces: Vec::new(),
    };
    gap_store
        .put(
            &router_topology_version_path(80),
            bytes::Bytes::from(serde_json::to_vec(&high_topo).unwrap()),
        )
        .await
        .unwrap();
    let dir_c = RouterDirectory::new(CellPool::new(
        "default",
        "http://127.0.0.1:4000".into(),
        vec![],
    ));
    dir_c.set_topology_store(gap_store.clone());
    dir_c
        .cas_mutate_topology(|d| {
            d.bind_tenant_to_cell("t_c".into(), "default".into());
        })
        .await
        .unwrap();
    assert_eq!(dir_c.topology_revision(), 81);
    assert!(
        gap_store
            .get(&router_topology_version_path(1))
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        dir_c
            .tenant_cell_ids
            .get("t_high")
            .map(|v| v.value().clone()),
        Some("default".into())
    );
    assert_eq!(
        dir_c.tenant_cell_ids.get("t_c").map(|v| v.value().clone()),
        Some("default".into())
    );
}
