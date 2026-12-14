use std::path::Path;
use std::process::Command;
use std::time::Duration;

use serde_json::{Value, json};
use simpledb_common::config::{
    AuthConfig, ClientTlsConfig, DiagnosticsConfig, ObjectStoreConfig, StorageConfig, TlsConfig,
    TxnConfig,
};
use simpledb_router::start_router_node_with_tls;
use simpledb_server::tls::build_http_client;
use simpledb_server::{
    ServerOptions, start_primary_node, start_primary_node_with_options,
    start_replica_node_with_options,
};

fn run_openssl(args: &[&str]) {
    let out = Command::new("openssl")
        .args(args)
        .output()
        .expect("openssl binary must be available for TLS tests");
    assert!(
        out.status.success(),
        "openssl {:?} failed: {}",
        args,
        String::from_utf8_lossy(&out.stderr)
    );
}

struct GeneratedCerts {
    ca_cert: String,
    server_cert: String,
    server_key: String,
    client_cert: String,
    client_key: String,
    rogue_cert: String,
    rogue_key: String,
}

fn generate_mtls_certs(dir: &Path) -> GeneratedCerts {
    let p = |name: &str| dir.join(name).to_string_lossy().to_string();
    let (ca_key, ca_cert) = (p("ca.key"), p("ca.crt"));
    let (srv_key, srv_csr, srv_cert, srv_ext) =
        (p("srv.key"), p("srv.csr"), p("srv.crt"), p("srv.ext"));
    let (cli_key, cli_csr, cli_cert) = (p("cli.key"), p("cli.csr"), p("cli.crt"));
    let (rogue_key, rogue_cert) = (p("rogue.key"), p("rogue.crt"));

    // 1. Trusted CA
    run_openssl(&[
        "req",
        "-x509",
        "-newkey",
        "ec",
        "-pkeyopt",
        "ec_paramgen_curve:prime256v1",
        "-nodes",
        "-keyout",
        &ca_key,
        "-out",
        &ca_cert,
        "-days",
        "1",
        "-subj",
        "/CN=SimpleDB Test CA",
    ]);

    // 2. Server cert with SAN IP:127.0.0.1, DNS:localhost
    std::fs::write(
        &srv_ext,
        "subjectAltName=IP:127.0.0.1,DNS:localhost\nextendedKeyUsage=serverAuth\n",
    )
    .unwrap();
    run_openssl(&[
        "req",
        "-newkey",
        "ec",
        "-pkeyopt",
        "ec_paramgen_curve:prime256v1",
        "-nodes",
        "-keyout",
        &srv_key,
        "-out",
        &srv_csr,
        "-subj",
        "/CN=127.0.0.1",
    ]);
    run_openssl(&[
        "x509",
        "-req",
        "-in",
        &srv_csr,
        "-CA",
        &ca_cert,
        "-CAkey",
        &ca_key,
        "-CAcreateserial",
        "-out",
        &srv_cert,
        "-days",
        "1",
        "-extfile",
        &srv_ext,
    ]);

    // 3. Trusted Client cert
    let cli_ext = p("cli.ext");
    std::fs::write(&cli_ext, "extendedKeyUsage=clientAuth\n").unwrap();
    run_openssl(&[
        "req",
        "-newkey",
        "ec",
        "-pkeyopt",
        "ec_paramgen_curve:prime256v1",
        "-nodes",
        "-keyout",
        &cli_key,
        "-out",
        &cli_csr,
        "-subj",
        "/CN=simpledb-client",
    ]);
    run_openssl(&[
        "x509",
        "-req",
        "-in",
        &cli_csr,
        "-CA",
        &ca_cert,
        "-CAkey",
        &ca_key,
        "-CAcreateserial",
        "-out",
        &cli_cert,
        "-days",
        "1",
        "-extfile",
        &cli_ext,
    ]);

    // 4. Rogue self-signed client cert (not signed by Trusted CA)
    run_openssl(&[
        "req",
        "-x509",
        "-newkey",
        "ec",
        "-pkeyopt",
        "ec_paramgen_curve:prime256v1",
        "-nodes",
        "-keyout",
        &rogue_key,
        "-out",
        &rogue_cert,
        "-days",
        "1",
        "-subj",
        "/CN=rogue-client",
    ]);

    GeneratedCerts {
        ca_cert,
        server_cert: srv_cert,
        server_key: srv_key,
        client_cert: cli_cert,
        client_key: cli_key,
        rogue_cert,
        rogue_key,
    }
}

#[tokio::test]
async fn test_full_cluster_tls_and_mtls_enforcement() {
    let cert_dir = tempfile::tempdir().unwrap();
    let data_dir = tempfile::tempdir().unwrap();
    let certs = generate_mtls_certs(cert_dir.path());

    let scfg = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs {
            root: data_dir.path().to_string_lossy().into(),
        },
        group_commit_interval_ms: 2,
        replica_poll_interval_ms: 25,
        ..StorageConfig::default()
    };
    let srv_tls = TlsConfig {
        cert_path: certs.server_cert.clone(),
        key_path: certs.server_key.clone(),
        client_ca_path: Some(certs.ca_cert.clone()),
    };
    let cli_tls = ClientTlsConfig {
        ca_cert_path: Some(certs.ca_cert.clone()),
        client_cert_path: Some(certs.client_cert.clone()),
        client_key_path: Some(certs.client_key.clone()),
    };

    let primary = start_primary_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "tls-cell",
        scfg.clone(),
        TxnConfig::default(),
        AuthConfig::default(),
        ServerOptions {
            tls: Some(srv_tls.clone()),
            ..ServerOptions::default()
        },
    )
    .await
    .unwrap();
    assert!(primary.url().starts_with("https://"));

    let replica = start_replica_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "tls-cell",
        scfg.clone(),
        TxnConfig::default(),
        AuthConfig::default(),
        Some(primary.url()),
        ServerOptions {
            tls: Some(srv_tls.clone()),
            client_tls: Some(cli_tls.clone()),
            ..ServerOptions::default()
        },
    )
    .await
    .unwrap();
    assert!(replica.url().starts_with("https://"));

    let router = start_router_node_with_tls(
        "127.0.0.1:0".parse().unwrap(),
        primary.url(),
        vec![replica.url()],
        Some(srv_tls),
        Some(cli_tls.clone()),
    )
    .await
    .unwrap();
    assert!(router.url().starts_with("https://"));
    tokio::time::sleep(Duration::from_millis(120)).await;

    // 1. Authorized mTLS client succeeds end-to-end (DDL -> INSERT -> Replica SELECT over HTTPS/mTLS!)
    let good_client = build_http_client(Some(&cli_tls), 8, 3).unwrap();
    let health: Value = good_client
        .get(format!("{}/v1/health", router.url()))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(health["status"], "ok");
    assert_eq!(health["primary_healthy"], true);
    assert_eq!(health["healthy_replicas"], 1);

    let r1 = good_client
        .post(format!("{}/v1/query", router.url()))
        .json(&json!({"sql": "CREATE TABLE secrets (id BIGINT PRIMARY KEY, val VARCHAR(64))"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), 200);
    let r2 = good_client
        .post(format!("{}/v1/query", router.url()))
        .json(&json!({"sql": "INSERT INTO secrets (id, val) VALUES (1, 'top-secret')"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), 200);
    let lsn = r2
        .headers()
        .get("x-db-lsn")
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();

    let r3 = good_client
        .post(format!("{}/v1/query", router.url()))
        .header("x-db-min-lsn", &lsn)
        .json(&json!({"sql": "SELECT val FROM secrets WHERE id = 1"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r3.status(), 200);
    assert_eq!(
        r3.headers()
            .get("x-db-node-role")
            .unwrap()
            .to_str()
            .unwrap(),
        "replica"
    );
    let body: Value = r3.json().await.unwrap();
    assert_eq!(body["rows"], json!([["top-secret"]]));

    // 2. HTTPS client WITHOUT client cert is rejected at TLS handshake!
    let no_cert_client = build_http_client(
        Some(&ClientTlsConfig {
            ca_cert_path: Some(certs.ca_cert.clone()),
            client_cert_path: None,
            client_key_path: None,
        }),
        4,
        2,
    )
    .unwrap();
    assert!(
        no_cert_client
            .get(format!("{}/v1/health", router.url()))
            .send()
            .await
            .is_err()
    );

    // 3. HTTPS client with ROGUE untrusted client cert is rejected at TLS handshake!
    let rogue_client = build_http_client(
        Some(&ClientTlsConfig {
            ca_cert_path: Some(certs.ca_cert.clone()),
            client_cert_path: Some(certs.rogue_cert),
            client_key_path: Some(certs.rogue_key),
        }),
        4,
        2,
    )
    .unwrap();
    assert!(
        rogue_client
            .get(format!("{}/v1/health", router.url()))
            .send()
            .await
            .is_err()
    );

    // 4. Plain HTTP client against HTTPS port is rejected!
    let plain_url = router.url().replacen("https://", "http://", 1);
    let plain_client = build_http_client(None, 4, 2).unwrap();
    assert!(
        plain_client
            .get(format!("{plain_url}/v1/health"))
            .send()
            .await
            .is_err()
    );

    router.shutdown().await;
    replica.shutdown().await;
    primary.shutdown().await;
}

#[tokio::test]
async fn test_diagnostics_slow_queries_locks_deadlocks_txn_kill_audit_and_restart_quota() {
    let dir = tempfile::tempdir().unwrap();
    let scfg = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs {
            root: dir.path().to_string_lossy().into(),
        },
        group_commit_interval_ms: 2,
        gc_grace_period_secs: 0,
        ..StorageConfig::default()
    };
    let auth = AuthConfig {
        auth_enabled: true,
        admin_token: Some("adm-secret".into()),
    };
    let primary = start_primary_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "diag-cell",
        scfg.clone(),
        TxnConfig {
            lock_wait_timeout_ms: 3_000,
            ..TxnConfig::default()
        },
        auth.clone(),
        ServerOptions {
            diagnostics: DiagnosticsConfig {
                slow_query_threshold_ms: 0,
                max_slow_queries: 64,
                max_audit_events: 128,
            },
            ..ServerOptions::default()
        },
    )
    .await
    .unwrap();
    let url = primary.url();
    let client = build_http_client(None, 16, 3).unwrap();

    // 1. Trigger auth failures (admin + tenant) -> verify recorded in audit log!
    assert_eq!(
        client
            .get(format!("{url}/v1/admin/tenants"))
            .header("authorization", "Bearer wrong")
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    assert_eq!(
        client
            .post(format!("{url}/v1/query"))
            .header("x-db-tenant", "default")
            .json(&json!({"sql": "SELECT 1"}))
            .send()
            .await
            .unwrap()
            .status(),
        401
    );

    // 2. Create tenant with tight storage quota (512 bytes)
    let ct: Value = client
        .post(format!("{url}/v1/admin/tenants"))
        .header("authorization", "Bearer adm-secret")
        .json(&json!({
            "slug": "quota_t",
            "quota": {
                "max_qps": 1000, "max_write_qps": 1000, "max_concurrent_queries": 32,
                "max_active_txns": 32, "max_query_timeout_ms": 5000, "max_scan_rows": 10000,
                "max_storage_bytes": 512
            }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let t_key = ct["initial_api_key"].as_str().unwrap().to_string();

    let post_t = |path: &str, tx: Option<&str>, body: Value| {
        let mut r = client
            .post(format!("{url}{path}"))
            .header("x-db-tenant", "quota_t")
            .header("authorization", format!("Bearer {t_key}"))
            .json(&body);
        if let Some(tid) = tx {
            r = r.header("x-tx-id", tid);
        }
        r.send()
    };

    // DDL + seed rows (within quota first, then exceed)
    assert_eq!(post_t("/v1/query", None, json!({"sql": "CREATE TABLE acc (id BIGINT PRIMARY KEY, bal BIGINT, note VARCHAR(256))"})).await.unwrap().status(), 200);
    assert_eq!(
        post_t(
            "/v1/query",
            None,
            json!({"sql": "INSERT INTO acc (id, bal, note) VALUES (1, 100, 'a'), (2, 200, 'b')"})
        )
        .await
        .unwrap()
        .status(),
        200
    );

    // 3. Verify slow query log captured our queries (threshold=0ms) & dynamic PATCH works!
    let sq: Value = client
        .get(format!("{url}/v1/admin/diagnostics/slow-queries"))
        .header("authorization", "Bearer adm-secret")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(sq["slow_queries_total"].as_u64().unwrap() >= 2);
    assert!(!sq["queries"].as_array().unwrap().is_empty());
    assert_eq!(
        client
            .patch(format!("{url}/v1/admin/diagnostics/config"))
            .header("authorization", "Bearer adm-secret")
            .json(&json!({"slow_query_threshold_ms": 50}))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );

    // 4. Active Txns + Lock Snapshot + Real SQL Deadlock + Deadlock History!
    let tx_a: Value = post_t("/v1/tx/begin", None, json!({}))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let tx_b: Value = post_t("/v1/tx/begin", None, json!({}))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let (id_a, id_b) = (
        tx_a["tx_id"].as_str().unwrap().to_string(),
        tx_b["tx_id"].as_str().unwrap().to_string(),
    );
    assert_eq!(
        post_t(
            "/v1/query",
            Some(&id_a),
            json!({"sql": "UPDATE acc SET bal = 101 WHERE id = 1"})
        )
        .await
        .unwrap()
        .status(),
        200
    );
    assert_eq!(
        post_t(
            "/v1/query",
            Some(&id_b),
            json!({"sql": "UPDATE acc SET bal = 201 WHERE id = 2"})
        )
        .await
        .unwrap()
        .status(),
        200
    );

    let txns_resp: Value = client
        .get(format!("{url}/v1/admin/diagnostics/txns"))
        .header("authorization", "Bearer adm-secret")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(txns_resp["active_count"], 2);
    let locks_resp: Value = client
        .get(format!("{url}/v1/admin/diagnostics/locks"))
        .header("authorization", "Bearer adm-secret")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    // 2 row X-locks (id=1, id=2) + 1 shared table catalog MDL lock (BUG-Q1 DDL/DML concurrency guard)
    assert_eq!(locks_resp["held_keys"], 3);

    // Spawn Tx A waiting on row 2, then Tx B requests row 1 -> immediate Deadlock!
    let (c_bg, u_bg, k_bg, id_a_bg) = (client.clone(), url.clone(), t_key.clone(), id_a.clone());
    let wait_a = tokio::spawn(async move {
        c_bg.post(format!("{u_bg}/v1/query"))
            .header("x-db-tenant", "quota_t")
            .header("authorization", format!("Bearer {k_bg}"))
            .header("x-tx-id", &id_a_bg)
            .json(&json!({"sql": "UPDATE acc SET bal = 999 WHERE id = 2"}))
            .send()
            .await
            .unwrap()
            .status()
    });
    tokio::time::sleep(Duration::from_millis(40)).await;
    let dl_resp = post_t(
        "/v1/query",
        Some(&id_b),
        json!({"sql": "UPDATE acc SET bal = 888 WHERE id = 1"}),
    )
    .await
    .unwrap();
    assert_eq!(dl_resp.status(), 409);

    let dl_hist: Value = client
        .get(format!("{url}/v1/admin/diagnostics/deadlocks"))
        .header("authorization", "Bearer adm-secret")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(dl_hist["deadlocks_total"].as_u64().unwrap() >= 1);
    assert!(
        !dl_hist["deadlocks"][0]["cycle"]
            .as_array()
            .unwrap()
            .is_empty()
    );

    // 5. Admin kill Tx A while it is STILL blocked waiting on Tx B's lock!
    let kill_a: Value = client
        .post(format!("{url}/v1/admin/diagnostics/txns/{id_a}/kill"))
        .header("authorization", "Bearer adm-secret")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(kill_a["killed"], true);
    let status_a = tokio::time::timeout(Duration::from_millis(500), wait_a)
        .await
        .unwrap()
        .unwrap();
    assert_ne!(status_a, 200); // Tx A woke up immediately with error!

    let kill_b: Value = client
        .post(format!("{url}/v1/admin/diagnostics/txns/{id_b}/kill"))
        .header("authorization", "Bearer adm-secret")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(kill_b["killed"], true);

    let txns_after: Value = client
        .get(format!("{url}/v1/admin/diagnostics/txns"))
        .header("authorization", "Bearer adm-secret")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(txns_after["active_count"], 0);
    let locks_after: Value = client
        .get(format!("{url}/v1/admin/diagnostics/locks"))
        .header("authorization", "Bearer adm-secret")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(locks_after["held_keys"], 0);

    // 6. Audit log & Prometheus metrics verification
    let audit: Value = client
        .get(format!("{url}/v1/admin/diagnostics/audit"))
        .header("authorization", "Bearer adm-secret")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(audit["auth_failures_total"].as_u64().unwrap() >= 2);
    let actions: Vec<&str> = audit["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|e| e["action"].as_str())
        .collect();
    assert!(actions.contains(&"auth.admin"));
    assert!(actions.contains(&"auth.tenant"));
    assert!(actions.contains(&"tenant.create"));
    assert!(actions.contains(&"ddl.execute"));
    assert!(actions.contains(&"txn.kill"));

    let prom = client
        .get(format!("{url}/v1/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(prom.contains("simpledb_slow_queries_total{"));
    assert!(prom.contains("simpledb_deadlocks_total{"));
    assert!(prom.contains("simpledb_auth_failures_total{"));
    assert!(prom.contains("simpledb_held_locks{"));

    // 7. Exceed storage quota (512B), compact, COLD RESTART Primary, verify quota STILL enforced!
    let big_note = "x".repeat(220);
    assert_eq!(post_t("/v1/query", None, json!({"sql": "INSERT INTO acc (id, bal, note) VALUES (3, 300, ?), (4, 400, ?)", "params": [big_note, big_note]})).await.unwrap().status(), 200);
    let summary_before: Value = client
        .get(format!("{url}/v1/admin/tenants/quota_t"))
        .header("authorization", "Bearer adm-secret")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let bytes_before = summary_before["approx_storage_bytes"].as_u64().unwrap();
    assert!(
        bytes_before >= 512,
        "expected >= 512 bytes stored, got {bytes_before}"
    );
    assert_eq!(
        client
            .post(format!("{url}/v1/admin/compact"))
            .header("authorization", "Bearer adm-secret")
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    primary.shutdown().await;

    // Cold restart Primary on the exact same storage directory!
    let primary2 = start_primary_node(
        "127.0.0.1:0".parse().unwrap(),
        "diag-cell",
        scfg,
        TxnConfig::default(),
        auth,
    )
    .await
    .unwrap();
    let url2 = primary2.url();
    let summary_after: Value = client
        .get(format!("{url2}/v1/admin/tenants/quota_t"))
        .header("authorization", "Bearer adm-secret")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        summary_after["approx_storage_bytes"].as_u64().unwrap(),
        bytes_before
    );

    // Further INSERT MUST be rejected immediately with 507 StorageQuotaExceeded even right after cold restart!
    let over = client
        .post(format!("{url2}/v1/query"))
        .header("x-db-tenant", "quota_t")
        .header("authorization", format!("Bearer {t_key}"))
        .json(&json!({"sql": "INSERT INTO acc (id, bal, note) VALUES (5, 500, 'blocked')"}))
        .send()
        .await
        .unwrap();
    assert_eq!(over.status().as_u16(), 507);

    // Deleting tenant must purge its in-memory Prometheus metric series & quota state!
    let prom_before_del = client
        .get(format!("{url2}/v1/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(prom_before_del.contains(r#"tenant="quota_t""#));
    assert_eq!(
        client
            .delete(format!("{url2}/v1/admin/tenants/quota_t"))
            .header("authorization", "Bearer adm-secret")
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    let prom_after_del = client
        .get(format!("{url2}/v1/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(
        !prom_after_del.contains(r#"tenant="quota_t""#),
        "deleted tenant metrics must be cleaned up"
    );
    primary2.shutdown().await;
}

#[tokio::test]
async fn test_round3_durable_lsn_header_tx_token_validation_and_node_config_file() {
    // 1. NodeFileConfig unified JSON config file loading & round-trip
    let cfg_dir = tempfile::tempdir().unwrap();
    let cfg_path = cfg_dir.path().join("simpledb.json");
    let data_dir_a = tempfile::tempdir().unwrap();
    let data_dir_b = tempfile::tempdir().unwrap();
    std::fs::write(
        &cfg_path,
        serde_json::to_string_pretty(&json!({
            "cell_id": "cell-alpha",
            "storage": {
                "object_store": { "LocalFs": { "root": data_dir_a.path().to_string_lossy() } },
                "memtable_size_bytes": 4194304,
                "block_cache_bytes": 16777216,
                "group_commit_interval_ms": 2
            },
            "txn": {
                "lock_wait_timeout_ms": 2500,
                "interactive_tx_idle_ttl_secs": 45
            },
            "auth": {
                "auth_enabled": false,
                "admin_token": "cfg-adm"
            },
            "diagnostics": {
                "slow_query_threshold_ms": 15
            }
        }))
        .unwrap(),
    )
    .unwrap();

    let loaded =
        simpledb_common::config::NodeFileConfig::load_from_json_file(cfg_path.to_str().unwrap())
            .unwrap();
    assert_eq!(loaded.cell_id.as_deref(), Some("cell-alpha"));
    assert_eq!(
        loaded.storage.as_ref().unwrap().memtable_size_bytes,
        4_194_304
    );
    assert_eq!(
        loaded.storage.as_ref().unwrap().block_cache_bytes,
        16_777_216
    );
    assert_eq!(loaded.txn.as_ref().unwrap().lock_wait_timeout_ms, 2_500);
    assert_eq!(
        loaded.diagnostics.as_ref().unwrap().slow_query_threshold_ms,
        15
    );

    let scfg_a = loaded.storage.unwrap();
    let txn_cfg = loaded.txn.unwrap();
    let auth_cfg = loaded.auth.unwrap();
    let opts = ServerOptions {
        diagnostics: loaded.diagnostics.unwrap(),
        ..ServerOptions::default()
    };

    let primary_a = start_primary_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "cell-alpha",
        scfg_a.clone(),
        txn_cfg.clone(),
        auth_cfg.clone(),
        opts.clone(),
    )
    .await
    .unwrap();
    let scfg_b = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs {
            root: data_dir_b.path().to_string_lossy().into(),
        },
        group_commit_interval_ms: 2,
        ..StorageConfig::default()
    };
    let primary_b = start_primary_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "cell-beta",
        scfg_b,
        txn_cfg.clone(),
        auth_cfg.clone(),
        opts.clone(),
    )
    .await
    .unwrap();

    let client = build_http_client(None, 4, 5).unwrap();

    // 2. X-DB-Durable-LSN header attached on queries, tx/begin, tx/commit + Prometheus durable_lsn & zero-IO tenant cache
    let q_resp = client
        .post(format!("{}/v1/query", primary_a.url()))
        .json(&json!({"sql": "CREATE TABLE d_t (id INT PRIMARY KEY)"}))
        .send()
        .await
        .unwrap();
    assert_eq!(q_resp.status(), 200);
    let vis_lsn: u64 = q_resp
        .headers()
        .get("x-db-lsn")
        .unwrap()
        .to_str()
        .unwrap()
        .parse()
        .unwrap();
    let dur_lsn: u64 = q_resp
        .headers()
        .get("x-db-durable-lsn")
        .expect("X-DB-Durable-LSN header must be attached")
        .to_str()
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!(
        dur_lsn, vis_lsn,
        "Sync commit must advance X-DB-Durable-LSN == X-DB-LSN"
    );

    let prom = client
        .get(format!("{}/v1/metrics", primary_a.url()))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(prom.contains("simpledb_durable_lsn{"));
    assert!(prom.contains("simpledb_l2_plus_sst_count{"));

    // Verify zero-I/O TenantRegistry::list_tenants_arc() returns identical cached Arc pointer across repeated scrapes
    let t_list1 = primary_a
        .state
        .sql()
        .tenants()
        .list_tenants_arc()
        .await
        .unwrap();
    let t_list2 = primary_a
        .state
        .sql()
        .tenants()
        .list_tenants_arc()
        .await
        .unwrap();
    assert!(
        std::sync::Arc::ptr_eq(&t_list1, &t_list2),
        "list_tenants_arc must hit epoch cache with zero storage I/O"
    );

    // 3. Begin interactive tx on cell-alpha (epoch 1)
    let beg_resp = client
        .post(format!("{}/v1/tx/begin", primary_a.url()))
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(beg_resp.status(), 200);
    assert!(beg_resp.headers().contains_key("x-db-durable-lsn"));
    let beg_body: Value = beg_resp.json().await.unwrap();
    let tx_tok = beg_body["tx_id"].as_str().unwrap().to_string();

    // 4. Cross-cell TxToken rejection: sending cell-alpha's token to cell-beta MUST fail with clear cell mismatch error!
    let wrong_cell = client
        .post(format!("{}/v1/query", primary_b.url()))
        .header("x-tx-id", &tx_tok)
        .json(&json!({"sql": "SELECT 1"}))
        .send()
        .await
        .unwrap();
    assert_eq!(wrong_cell.status(), 404);
    let wrong_cell_body: Value = wrong_cell.json().await.unwrap();
    let wc_msg = wrong_cell_body["error"]["message"].as_str().unwrap_or("");
    assert!(
        wc_msg.contains("belongs to cell 'cell-alpha', not 'cell-beta'"),
        "expected cell mismatch diagnostic, got: {wc_msg}"
    );

    // 5. Stale writer_epoch TxToken rejection after Primary failover/restart (epoch 1 -> epoch 2)!
    //    Also verify an ALREADY-COMMITTED tx with Idempotency-Key replays 200 OK across restart/epoch bump!
    assert_eq!(
        client
            .post(format!("{}/v1/query", primary_a.url()))
            .json(&json!({"sql": "CREATE TABLE idem_restart_t (id INT PRIMARY KEY)"}))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    let beg_idem: Value = client
        .post(format!("{}/v1/tx/begin", primary_a.url()))
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let tx_idem = beg_idem["tx_id"].as_str().unwrap().to_string();
    assert_eq!(
        client
            .post(format!("{}/v1/query", primary_a.url()))
            .header("x-tx-id", &tx_idem)
            .json(&json!({"sql": "INSERT INTO idem_restart_t VALUES (7)"}))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    let c1 = client
        .post(format!("{}/v1/tx/commit", primary_a.url()))
        .header("idempotency-key", "commit-across-restart-key-1")
        .json(&json!({"tx_id": tx_idem}))
        .send()
        .await
        .unwrap();
    assert_eq!(c1.status(), 200);
    let c1_body: Value = c1.json().await.unwrap();
    let orig_commit_lsn = c1_body["commit_lsn"].as_u64().unwrap();

    primary_a.shutdown().await;
    let primary_a_restarted = start_primary_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "cell-alpha",
        scfg_a,
        txn_cfg,
        auth_cfg,
        opts,
    )
    .await
    .unwrap();
    // Retrying the committed tx with the same Idempotency-Key MUST replay 200 OK even though writer_epoch bumped!
    let c2 = client
        .post(format!("{}/v1/tx/commit", primary_a_restarted.url()))
        .header("idempotency-key", "commit-across-restart-key-1")
        .json(&json!({"tx_id": tx_idem}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        c2.status(),
        200,
        "idempotent commit retry across primary restart must replay 200 OK"
    );
    assert_eq!(
        c2.headers()
            .get("x-idempotency-replayed")
            .and_then(|v| v.to_str().ok()),
        Some("true")
    );
    let c2_body: Value = c2.json().await.unwrap();
    assert_eq!(c2_body["commit_lsn"].as_u64(), Some(orig_commit_lsn));

    let stale_ep = client
        .post(format!("{}/v1/tx/commit", primary_a_restarted.url()))
        .json(&json!({"tx_id": tx_tok}))
        .send()
        .await
        .unwrap();
    assert_eq!(stale_ep.status(), 404);
    let stale_body: Value = stale_ep.json().await.unwrap();
    let se_msg = stale_body["error"]["message"].as_str().unwrap_or("");
    assert!(
        se_msg.contains("stale writer_epoch"),
        "expected stale writer_epoch diagnostic, got: {se_msg}"
    );

    // 6. Verify W3C traceparent rejects invalid non-hex flags like "+1"
    assert!(
        simpledb_server::otel::parse_traceparent(
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-+1"
        )
        .is_none()
    );

    primary_a_restarted.shutdown().await;
    primary_b.shutdown().await;
}
