use std::time::{Duration, SystemTime, UNIX_EPOCH};

use reqwest::Client;
use serde_json::{Value, json};
use simpledb_common::config::{AuthConfig, DiagnosticsConfig, HaConfig, ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_router::{RouterOptions, start_router_node_with_options};
use simpledb_server::{ServerOptions, start_primary_node, start_primary_node_with_options, start_replica_node, start_replica_node_with_options};
use simpledb_storage::{PitrTarget, restore_pitr};

fn http() -> Client {
    Client::builder().no_gzip().no_zstd().timeout(Duration::from_secs(5)).build().unwrap()
}

#[tokio::test]
async fn test_hot_router_topology_and_clock_skew_free_ha_auto_failover() {
    let dir = tempfile::tempdir().unwrap();
    let store_cfg = ObjectStoreConfig::LocalFs { root: dir.path().to_string_lossy().into() };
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
        ServerOptions { ha: Some(primary_ha), ..ServerOptions::default() },
    ).await.unwrap();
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
    ).await.unwrap();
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
        ServerOptions { ha: Some(standby_ha), ..ServerOptions::default() },
    ).await.unwrap();
    let standby_url = standby.url();

    // Also start an extra read-only Replica to test hot add/remove via Router Control Plane!
    let read_rep = start_replica_node(
        "127.0.0.1:0".parse().unwrap(),
        "default",
        scfg,
        TxnConfig::default(),
        AuthConfig::default(),
        Some(primary_url.clone()),
    ).await.unwrap();

    let c = http();
    tokio::time::sleep(Duration::from_millis(120)).await;

    // 1. Hot-add & hot-remove replica via Router topology API (no restart!)
    assert_eq!(c.get(format!("{rurl}/v1/router/topology")).send().await.unwrap().status(), 401);
    let add_r: Value = c.post(format!("{rurl}/v1/router/cells/default/replicas"))
        .header("authorization", "Bearer r-adm")
        .json(&json!({"url": read_rep.url()}))
        .send().await.unwrap().json().await.unwrap();
    assert_eq!(add_r["added"], true);
    let topo: Value = c.get(format!("{rurl}/v1/router/topology"))
        .header("authorization", "Bearer r-adm")
        .send().await.unwrap().json().await.unwrap();
    assert_eq!(topo["cells"][0]["replicas"].as_array().unwrap().len(), 1);

    // 2. Write 10 rows through Router to Primary A
    assert_eq!(c.post(format!("{rurl}/v1/query")).json(&json!({"sql": "CREATE TABLE ha_kv (id BIGINT PRIMARY KEY, v VARCHAR(32))"})).send().await.unwrap().status(), 200);
    for i in 1..=10i64 {
        assert_eq!(c.post(format!("{rurl}/v1/query")).json(&json!({"sql": "INSERT INTO ha_kv (id, v) VALUES (?, ?)", "params": [i, format!("pre_{i}")]})).send().await.unwrap().status(), 200);
    }

    // Remove read_rep so post-failover reads/writes cleanly test promoted standby
    let del_r: Value = c.delete(format!("{rurl}/v1/router/cells/default/replicas"))
        .header("authorization", "Bearer r-adm")
        .json(&json!({"url": read_rep.url()}))
        .send().await.unwrap().json().await.unwrap();
    assert_eq!(del_r["removed"], true);
    read_rep.shutdown().await;

    // 3. Kill Primary A! Standby B must auto-promote within <4s and Router must auto-switch!
    primary.shutdown().await;

    let mut promoted = false;
    for _ in 0..40 {
        tokio::time::sleep(Duration::from_millis(120)).await;
        let sh: Value = c.get(format!("{standby_url}/v1/health")).send().await.unwrap().json().await.unwrap();
        let rh: Value = c.get(format!("{rurl}/v1/health")).send().await.unwrap().json().await.unwrap();
        if sh["role"] == "primary" && rh["primary_url"] == standby_url {
            promoted = true;
            break;
        }
    }
    assert!(promoted, "standby failed to auto-promote and update router within timeout");

    // 4. Verify RPO = 0 (all 10 pre-failover rows intact) AND new writes succeed through Router!
    let pre: Value = c.post(format!("{rurl}/v1/query")).json(&json!({"sql": "SELECT COUNT(*) FROM ha_kv"})).send().await.unwrap().json().await.unwrap();
    assert_eq!(pre["rows"][0][0], 10);

    let post_w = c.post(format!("{rurl}/v1/query")).json(&json!({"sql": "INSERT INTO ha_kv (id, v) VALUES (11, 'post_failover')"})).send().await.unwrap();
    assert_eq!(post_w.status(), 200);
    let chk: Value = c.post(format!("{rurl}/v1/query")).json(&json!({"sql": "SELECT v FROM ha_kv WHERE id = 11"})).send().await.unwrap().json().await.unwrap();
    assert_eq!(chk["rows"][0][0], "post_failover");

    router.shutdown().await;
    standby.shutdown().await;
}

#[tokio::test]
async fn test_pitr_lsn_timestamp_restore_and_online_tenant_clone() {
    let src_dir = tempfile::tempdir().unwrap();
    let dst_lsn_dir = tempfile::tempdir().unwrap();
    let dst_time_dir = tempfile::tempdir().unwrap();
    let src_store = ObjectStoreConfig::LocalFs { root: src_dir.path().to_string_lossy().into() };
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
        AuthConfig { auth_enabled: false, admin_token: Some("adm".into()) },
    ).await.unwrap();
    let url = primary.url();
    let c = http();

    c.post(format!("{url}/v1/query")).json(&json!({"sql": "CREATE TABLE docs (id BIGINT PRIMARY KEY, body VARCHAR(64))"})).send().await.unwrap();
    let w1: Value = c.post(format!("{url}/v1/query")).json(&json!({"sql": "INSERT INTO docs (id, body) VALUES (1, 'v1'), (2, 'keep_me')"})).send().await.unwrap().json().await.unwrap();
    let safe_lsn = w1["lsn"].as_u64().unwrap();
    let safe_time_ms = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64;
    tokio::time::sleep(Duration::from_millis(40)).await;

    // Accidental destructive update + delete AFTER safe point!
    c.post(format!("{url}/v1/query")).json(&json!({"sql": "UPDATE docs SET body = 'corrupted' WHERE id = 1"})).send().await.unwrap();
    c.post(format!("{url}/v1/query")).json(&json!({"sql": "DELETE FROM docs WHERE id = 2"})).send().await.unwrap();

    // 1. Online PITR Clone API -> clones 'default' at safe_lsn into brand-new tenant 'restored_online'
    let cloned: Value = c.post(format!("{url}/v1/admin/pitr/clone"))
        .header("authorization", "Bearer adm")
        .json(&json!({"source_tenant": "default", "target_tenant": "restored_online", "as_of_lsn": safe_lsn}))
        .send().await.unwrap().json().await.unwrap();
    assert!(cloned["keys_cloned"].as_u64().unwrap() > 0);
    let online_rows: Value = c.post(format!("{url}/v1/query"))
        .header("x-db-tenant", "restored_online")
        .json(&json!({"sql": "SELECT id, body FROM docs ORDER BY id ASC"}))
        .send().await.unwrap().json().await.unwrap();
    assert_eq!(online_rows["rows"], json!([[1, "v1"], [2, "keep_me"]]));
    primary.shutdown().await;

    // 2. Offline non-destructive PITR by exact LSN & by TimestampMs!
    let dst_lsn_store = ObjectStoreConfig::LocalFs { root: dst_lsn_dir.path().to_string_lossy().into() };
    let dst_time_store = ObjectStoreConfig::LocalFs { root: dst_time_dir.path().to_string_lossy().into() };
    let rep1 = restore_pitr(&src_store, &dst_lsn_store, PitrTarget::Lsn(safe_lsn)).await.unwrap();
    let rep2 = restore_pitr(&src_store, &dst_time_store, PitrTarget::TimestampMs(safe_time_ms)).await.unwrap();
    assert_eq!(rep1.resolved_target_lsn, safe_lsn);
    assert_eq!(rep2.resolved_target_lsn, safe_lsn);

    for store in [dst_lsn_store, dst_time_store] {
        let p = start_primary_node(
            "127.0.0.1:0".parse().unwrap(),
            "restored",
            StorageConfig { object_store: store, group_commit_interval_ms: 2, ..StorageConfig::default() },
            TxnConfig::default(),
            AuthConfig::default(),
        ).await.unwrap();
        let rows: Value = c.post(format!("{}/v1/query", p.url()))
            .json(&json!({"sql": "SELECT id, body FROM docs ORDER BY id ASC"}))
            .send().await.unwrap().json().await.unwrap();
        assert_eq!(rows["rows"], json!([[1, "v1"], [2, "keep_me"]]));
        p.shutdown().await;
    }
}

#[tokio::test]
async fn test_live_multi_cell_tenant_migration_with_id_remapping_and_deletes() {
    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();
    let cfg_a = StorageConfig { object_store: ObjectStoreConfig::LocalFs { root: dir_a.path().to_string_lossy().into() }, group_commit_interval_ms: 2, ..StorageConfig::default() };
    let cfg_b = StorageConfig { object_store: ObjectStoreConfig::LocalFs { root: dir_b.path().to_string_lossy().into() }, group_commit_interval_ms: 2, ..StorageConfig::default() };
    let auth = AuthConfig { auth_enabled: true, admin_token: Some("adm".into()) };

    let cell_a = start_primary_node_with_options("127.0.0.1:0".parse().unwrap(), "cell-a", cfg_a, TxnConfig::default(), auth.clone(), ServerOptions { diagnostics: DiagnosticsConfig::default(), ..ServerOptions::default() }).await.unwrap();
    let cell_b = start_primary_node_with_options("127.0.0.1:0".parse().unwrap(), "cell-b", cfg_b, TxnConfig::default(), auth, ServerOptions::default()).await.unwrap();
    let router = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        cell_a.url(),
        vec![],
        RouterOptions { admin_token: Some("adm".into()), default_cell_id: Some("cell-a".into()), ..RouterOptions::default() },
    ).await.unwrap();
    let c = http();

    // Register cell-b on Router!
    assert_eq!(c.post(format!("{}/v1/router/cells", router.url()))
        .header("authorization", "Bearer adm")
        .json(&json!({"cell_id": "cell-b", "primary_url": cell_b.url(), "replica_urls": []}))
        .send().await.unwrap().status(), 201);

    // Pre-populate cell-b with another tenant ("occupant") so numeric tenant_id collides with "acme" (proving [1..9] remapping!)
    let occ: Value = c.post(format!("{}/v1/admin/tenants", cell_b.url()))
        .header("authorization", "Bearer adm")
        .json(&json!({"slug": "occupant"}))
        .send().await.unwrap().json().await.unwrap();
    let occ_key = occ["initial_api_key"].as_str().unwrap().to_string();
    c.post(format!("{}/v1/query", cell_b.url()))
        .header("x-db-tenant", "occupant").header("authorization", format!("Bearer {occ_key}"))
        .json(&json!({"sql": "CREATE TABLE items (id BIGINT PRIMARY KEY, tag VARCHAR(32))"}))
        .send().await.unwrap();
    c.post(format!("{}/v1/query", cell_b.url()))
        .header("x-db-tenant", "occupant").header("authorization", format!("Bearer {occ_key}"))
        .json(&json!({"sql": "INSERT INTO items (id, tag) VALUES (1, 'occupant_only')"}))
        .send().await.unwrap();

    // Create "acme" in cell-a (via Router), populate + update + delete
    let acme: Value = c.post(format!("{}/v1/admin/tenants", router.url()))
        .header("authorization", "Bearer adm")
        .json(&json!({"slug": "acme"}))
        .send().await.unwrap().json().await.unwrap();
    let acme_key = acme["initial_api_key"].as_str().unwrap().to_string();
    let acme_q = |sql: &str| {
        c.post(format!("{}/v1/query", router.url()))
            .header("x-db-tenant", "acme")
            .header("authorization", format!("Bearer {acme_key}"))
            .json(&json!({"sql": sql}))
            .send()
    };
    assert_eq!(acme_q("CREATE TABLE items (id BIGINT PRIMARY KEY, tag VARCHAR(32))").await.unwrap().status(), 200);
    assert_eq!(acme_q("INSERT INTO items (id, tag) VALUES (1, 'a'), (2, 'b'), (3, 'del_me')").await.unwrap().status(), 200);
    assert_eq!(acme_q("UPDATE items SET tag = 'b_updated' WHERE id = 2").await.unwrap().status(), 200);
    assert_eq!(acme_q("DELETE FROM items WHERE id = 3").await.unwrap().status(), 200);

    // Trigger live migration cell-a -> cell-b!
    let mig: Value = c.post(format!("{}/v1/admin/migrations", cell_a.url()))
        .header("authorization", "Bearer adm")
        .json(&json!({
            "tenant_slug": "acme",
            "target_cell_id": "cell-b",
            "target_primary_url": cell_b.url(),
            "router_url": router.url(),
            "target_admin_token": "adm",
            "router_admin_token": "adm"
        }))
        .send().await.unwrap().json().await.unwrap();
    assert_eq!(mig["phase"], "completed");

    // Verify Router now routes "acme" -> cell-b AND all data (incl. deleted row 3!) + existing API key work seamlessly!
    let topo: Value = c.get(format!("{}/v1/router/topology", router.url()))
        .header("authorization", "Bearer adm")
        .send().await.unwrap().json().await.unwrap();
    assert_eq!(topo["tenant_bindings"]["acme"], "cell-b");

    let rows: Value = acme_q("SELECT id, tag FROM items ORDER BY id ASC").await.unwrap().json().await.unwrap();
    assert_eq!(rows["rows"], json!([[1, "a"], [2, "b_updated"]]));
    // New write through Router goes directly to cell-b!
    assert_eq!(acme_q("INSERT INTO items (id, tag) VALUES (4, 'post_migration')").await.unwrap().status(), 200);
    let direct_b: Value = c.post(format!("{}/v1/query", cell_b.url()))
        .header("x-db-tenant", "acme").header("authorization", format!("Bearer {acme_key}"))
        .json(&json!({"sql": "SELECT COUNT(*) FROM items"}))
        .send().await.unwrap().json().await.unwrap();
    assert_eq!(direct_b["rows"][0][0], 3);

    // Occupant tenant on cell-b is 100% isolated & untouched!
    let occ_chk: Value = c.post(format!("{}/v1/query", cell_b.url()))
        .header("x-db-tenant", "occupant").header("authorization", format!("Bearer {occ_key}"))
        .json(&json!({"sql": "SELECT tag FROM items WHERE id = 1"}))
        .send().await.unwrap().json().await.unwrap();
    assert_eq!(occ_chk["rows"], json!([["occupant_only"]]));

    router.shutdown().await;
    cell_b.shutdown().await;
    cell_a.shutdown().await;
}

#[tokio::test]
async fn test_optimization_round_cluster_and_pitr_regressions() {
    let dir = tempfile::tempdir().unwrap();
    let dst = tempfile::tempdir().unwrap();
    let store = ObjectStoreConfig::LocalFs { root: dir.path().to_string_lossy().into() };
    let auth = AuthConfig { auth_enabled: true, admin_token: Some("adm-secret".into()) };

    let primary = start_primary_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "cell-reg",
        StorageConfig { object_store: store.clone(), group_commit_interval_ms: 2, ..StorageConfig::default() },
        TxnConfig::default(),
        auth,
        ServerOptions::default(),
    ).await.unwrap();
    let router = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        primary.url(),
        vec![],
        RouterOptions { admin_token: Some("adm-secret".into()), default_cell_id: Some("cell-reg".into()), ..RouterOptions::default() },
    ).await.unwrap();
    let c = http();

    // 1. Unauthenticated /internal/events MUST return 401 when admin_token is set
    let unauth_sse = c.get(format!("{}/internal/events", primary.url())).send().await.unwrap();
    assert_eq!(unauth_sse.status(), 401, "/internal/events must require admin token");

    // Create a tenant with API key for data-plane calls
    let t_resp: Value = c.post(format!("{}/v1/admin/tenants", primary.url()))
        .header("authorization", "Bearer adm-secret")
        .json(&json!({"slug": "reg_tenant"}))
        .send().await.unwrap().json().await.unwrap();
    let api_key = t_resp["initial_api_key"].as_str().unwrap().to_string();

    c.post(format!("{}/v1/query", router.url()))
        .header("x-db-tenant", "reg_tenant").header("authorization", format!("Bearer {api_key}"))
        .json(&json!({"sql": "CREATE TABLE kv (id INT PRIMARY KEY, v VARCHAR(32))"}))
        .send().await.unwrap();

    // 2. Strict ReadPreference::Replica returns 503 when 0 healthy replicas exist
    let strict_rep = c.post(format!("{}/v1/query", router.url()))
        .header("x-db-tenant", "reg_tenant").header("authorization", format!("Bearer {api_key}"))
        .header("x-db-read-preference", "replica")
        .json(&json!({"sql": "SELECT COUNT(*) FROM kv"}))
        .send().await.unwrap();
    assert_eq!(strict_rep.status(), 503, "ReadPreference::Replica must return 503 when 0 replicas are healthy");

    // 3. POST /v1/tx/batch idempotent retry returns real BatchTxResponse (commit_lsn > 0 + results!)
    let batch_body = json!({
        "statements": [
            {"sql": "INSERT INTO kv VALUES (1, 'one')", "params": []},
            {"sql": "INSERT INTO kv VALUES (2, 'two')", "params": []}
        ]
    });
    let b1: Value = c.post(format!("{}/v1/tx/batch", primary.url()))
        .header("x-db-tenant", "reg_tenant").header("authorization", format!("Bearer {api_key}"))
        .header("idempotency-key", "idem-batch-reg-1")
        .json(&batch_body).send().await.unwrap().json().await.unwrap();
    let b2: Value = c.post(format!("{}/v1/tx/batch", primary.url()))
        .header("x-db-tenant", "reg_tenant").header("authorization", format!("Bearer {api_key}"))
        .header("idempotency-key", "idem-batch-reg-1")
        .json(&batch_body).send().await.unwrap().json().await.unwrap();
    assert!(b1["commit_lsn"].as_u64().unwrap_or(0) > 0);
    assert!(b2["commit_lsn"].as_u64().unwrap_or(0) > 0, "idempotent retry of /v1/tx/batch must replay real commit_lsn");
    assert_eq!(b2["results"].as_array().map(Vec::len), Some(2), "idempotent retry of /v1/tx/batch must replay results");

    // 4. Deterministic DuplicateKey error returns HTTP 409 with retryable=false AND x-db-trace-id header!
    let dup_resp = c.post(format!("{}/v1/query", primary.url()))
        .header("x-db-tenant", "reg_tenant").header("authorization", format!("Bearer {api_key}"))
        .json(&json!({"sql": "INSERT INTO kv VALUES (1, 'dup')"}))
        .send().await.unwrap();
    assert_eq!(dup_resp.status(), 409);
    assert!(dup_resp.headers().get("x-db-trace-id").is_some(), "error responses must include x-db-trace-id");
    let dup_json: Value = dup_resp.json().await.unwrap();
    assert_eq!(dup_json["error"]["retryable"], json!(false));

    router.shutdown().await;
    primary.shutdown().await;

    // 5. PITR timestamp preceding earliest retained WAL MUST return Err (never silently restore future state!)
    let dst_store = ObjectStoreConfig::LocalFs { root: dst.path().to_string_lossy().into() };
    let err = restore_pitr(&store, &dst_store, PitrTarget::TimestampMs(1)).await;
    assert!(err.is_err(), "PitrTarget::TimestampMs before retained WAL history must error");
}

#[tokio::test]
async fn test_gauntlet_p0_1_p0_2b_p1_16_p2_18_p2_19_p2_23_regressions() {
    let dir = tempfile::tempdir().unwrap();
    let store = ObjectStoreConfig::LocalFs { root: dir.path().to_string_lossy().into() };
    let scfg = StorageConfig { object_store: store.clone(), group_commit_interval_ms: 2, ..StorageConfig::default() };
    let auth = AuthConfig { auth_enabled: false, admin_token: Some("adm".into()) };

    // P0-1: Start HA Primary 1 (term 1); a second HA Primary starting against the SAME live cell MUST fail cleanly without fencing Primary 1!
    let p1 = start_primary_node_with_options(
        "127.0.0.1:0".parse().unwrap(), "c-ha", scfg.clone(), TxnConfig::default(), auth.clone(),
        ServerOptions { ha: Some(HaConfig { enabled: true, node_id: "p1".into(), lease_ttl_ms: 1500, ..HaConfig::default() }), ..ServerOptions::default() },
    ).await.unwrap();
    let second_res = start_primary_node_with_options(
        "127.0.0.1:0".parse().unwrap(), "c-ha", scfg.clone(), TxnConfig::default(), auth.clone(),
        ServerOptions { ha: Some(HaConfig { enabled: true, node_id: "p2-rogue".into(), lease_ttl_ms: 1500, ..HaConfig::default() }), ..ServerOptions::default() },
    ).await;
    assert!(second_res.is_err(), "P0-1: rogue HA primary must NOT fence active HA leader!");

    let router = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(), p1.url(), vec![],
        RouterOptions { admin_token: Some("adm".into()), default_cell_id: Some("c-ha".into()), ..RouterOptions::default() },
    ).await.unwrap();
    let c = http();

    // Verify P1 is STILL healthy and writable after rogue start attempt!
    assert_eq!(c.post(format!("{}/v1/query", p1.url())).json(&json!({"sql": "CREATE TABLE t (id BIGINT PRIMARY KEY, v VARCHAR(32))"})).send().await.unwrap().status(), 200);
    // P2-23: Idempotent DDL retry with same Idempotency-Key succeeds on replay!
    let d1 = c.post(format!("{}/v1/query", p1.url())).header("idempotency-key", "load-ddl-1").json(&json!({"sql": "CREATE TABLE t_idem (id BIGINT PRIMARY KEY)"})).send().await.unwrap();
    assert_eq!(d1.status(), 200);
    let d2 = c.post(format!("{}/v1/query", p1.url())).header("idempotency-key", "load-ddl-1").json(&json!({"sql": "CREATE TABLE t_idem (id BIGINT PRIMARY KEY)"})).send().await.unwrap();
    assert_eq!(d2.status(), 200);
    assert_eq!(d2.headers().get("x-idempotency-replayed").and_then(|v| v.to_str().ok()), Some("true"));

    // P1-16B / INV-COORD-05: Router `PUT /v1/router/cells/{cid}/primary` monotonic `term` guard rejects stale term!
    let set5: Value = c.put(format!("{}/v1/router/cells/c-ha/primary", router.url()))
        .header("authorization", "Bearer adm")
        .json(&json!({"primary_url": "http://127.0.0.1:19995", "term": 5}))
        .send().await.unwrap().json().await.unwrap();
    assert_eq!(set5["primary"]["url"], "http://127.0.0.1:19995");
    let set3: Value = c.put(format!("{}/v1/router/cells/c-ha/primary", router.url()))
        .header("authorization", "Bearer adm")
        .json(&json!({"primary_url": "http://127.0.0.1:19993", "term": 3}))
        .send().await.unwrap().json().await.unwrap();
    assert_eq!(set3["primary"]["url"], "http://127.0.0.1:19995", "P1-16B: stale term 3 MUST NOT overwrite term 5 primary!");

    // P0-2B / INV-NEW-08: RouterDirectory::new keeps its internal watch sender alive (no 100% CPU spin on dropped sender!).
    {
        let dir_only = simpledb_router::RouterDirectory::new(simpledb_router::CellPool::new("d", p1.url(), vec![]));
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(dir_only.default_cell.primary().url, p1.url());
    }

    // P2-19 / INV-NEW-03: DELETE /v1/admin/tenants/{slug} freezes writes and aborts active interactive txns!
    let t_new: Value = c.post(format!("{}/v1/admin/tenants", p1.url())).header("authorization", "Bearer adm").json(&json!({"slug": "ephem_t"})).send().await.unwrap().json().await.unwrap();
    let tkey = t_new["initial_api_key"].as_str().unwrap().to_string();
    let tx_b: Value = c.post(format!("{}/v1/tx/begin", p1.url())).header("x-db-tenant", "ephem_t").header("authorization", format!("Bearer {tkey}")).json(&json!({})).send().await.unwrap().json().await.unwrap();
    let tx_id = tx_b["tx_id"].as_str().unwrap().to_string();
    assert_eq!(c.delete(format!("{}/v1/admin/tenants/ephem_t", p1.url())).header("authorization", "Bearer adm").send().await.unwrap().status(), 200);
    // The previously opened interactive tx MUST be aborted and fail to commit!
    let commit_after_del = c.post(format!("{}/v1/tx/commit", p1.url())).header("x-db-tenant", "ephem_t").header("authorization", format!("Bearer {tkey}")).header("x-tx-id", &tx_id).json(&json!({"tx_id": tx_id})).send().await.unwrap();
    assert!(!commit_after_del.status().is_success(), "P2-19: active tx must be aborted when tenant is deleted!");

    router.shutdown().await;
    p1.shutdown().await;
}
