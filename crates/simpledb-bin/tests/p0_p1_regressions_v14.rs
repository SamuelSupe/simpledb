use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use axum::http::StatusCode;
use axum::routing::post;
use axum::{Json, Router};
use serde_json::{Value, json};
use simpledb_common::config::{
    AuthConfig, AzblobConfig, GcsConfig, ObjectStoreConfig, OidcConfig, OssConfig, R2Config,
    S3Config, StorageConfig, TxnConfig, redact_storage_uri,
};
use simpledb_common::{
    Datum, Durability, IsolationLevel, TenantContext, TenantQuota, now_unix_secs,
};
use simpledb_router::{CellPool, RouterOptions, start_router_node_with_options};
use simpledb_sdk::{RetryPolicy, SimpleDbClient, TxOptions};
use simpledb_server::auth_quota::QuotaEnforcer;
use simpledb_server::oidc::{OidcVerifier, sign_hs256_jwt};
use simpledb_server::{
    ServerOptions, start_primary_node, start_primary_node_with_options, start_replica_node,
};
use simpledb_storage::wal::WalSegment;
use simpledb_storage::{PrimaryStorage, StorageEngine};

fn mem_cfg() -> StorageConfig {
    StorageConfig {
        object_store: ObjectStoreConfig::Memory,
        group_commit_interval_ms: 1,
        ..StorageConfig::default()
    }
}

#[test]
fn test_secret_redaction_in_debug_and_uri() {
    let s3 = ObjectStoreConfig::S3(S3Config {
        bucket: "b".into(),
        region: "us-east-1".into(),
        endpoint: Some("http://minio:9000".into()),
        access_key_id: Some("AKIA_SECRET_KEY".into()),
        secret_access_key: Some("SUPER_SECRET_VALUE".into()),
        prefix: "".into(),
        enable_virtual_host_style: false,
    });
    let dbg_s3 = format!("{s3:?}");
    assert!(!dbg_s3.contains("SUPER_SECRET_VALUE"));
    assert!(!dbg_s3.contains("AKIA_SECRET_KEY"));
    assert!(dbg_s3.contains("[REDACTED]"));

    let gcs = ObjectStoreConfig::Gcs(GcsConfig {
        bucket: "gb".into(),
        endpoint: None,
        credential: Some("PRIVATE_KEY_JSON".into()),
        credential_path: None,
        service_account: None,
        scope: None,
        prefix: "".into(),
    });
    assert!(!format!("{gcs:?}").contains("PRIVATE_KEY_JSON"));

    let az = ObjectStoreConfig::Azblob(AzblobConfig {
        container: "c".into(),
        endpoint: Some("https://a.blob.core.windows.net".into()),
        account_name: Some("acct".into()),
        account_key: Some("AZ_ACCOUNT_KEY".into()),
        sas_token: Some("AZ_SAS_TOKEN".into()),
        prefix: "".into(),
    });
    let dbg_az = format!("{az:?}");
    assert!(!dbg_az.contains("AZ_ACCOUNT_KEY"));
    assert!(!dbg_az.contains("AZ_SAS_TOKEN"));

    let oss = ObjectStoreConfig::Oss(OssConfig {
        bucket: "ob".into(),
        endpoint: Some("https://oss-cn-hangzhou.aliyuncs.com".into()),
        access_key_id: Some("OSS_ID".into()),
        access_key_secret: Some("OSS_SECRET".into()),
        security_token: Some("OSS_STS".into()),
        prefix: "".into(),
    });
    let dbg_oss = format!("{oss:?}");
    assert!(!dbg_oss.contains("OSS_SECRET"));
    assert!(!dbg_oss.contains("OSS_STS"));

    let r2 = ObjectStoreConfig::R2(R2Config {
        account_id: Some("acct".into()),
        bucket: "rb".into(),
        endpoint: None,
        access_key_id: Some("R2_ID".into()),
        secret_access_key: Some("R2_SECRET".into()),
        prefix: "".into(),
    });
    assert!(!format!("{r2:?}").contains("R2_SECRET"));

    let uri = "s3://bucket/pfx?endpoint=http://127.0.0.1:9000&secret_access_key=TOPSECRET&sas_token=SAS123&region=us-east-1";
    let safe = redact_storage_uri(uri);
    assert!(!safe.contains("TOPSECRET"));
    assert!(!safe.contains("SAS123"));
    assert_eq!(safe, "s3://bucket/pfx?[REDACTED]");
}

#[tokio::test]
async fn test_wal_v4_required_manifest_id_and_primary_helpers() {
    let seg = WalSegment {
        writer_epoch: 2,
        wal_seq: 5,
        min_ts: 42,
        max_ts: 42,
        commit_unix_ms: 1234,
        is_fence_marker: false,
        records: vec![],
        dropped_tenants: vec![],
        required_manifest_id: 7,
    };
    let encoded = seg.encode().unwrap();
    assert_eq!(&encoded[..8], b"SMDBWAL4");
    let decoded = WalSegment::decode(&encoded).unwrap();
    assert_eq!(decoded.required_manifest_id, 7);
    assert_eq!(decoded.max_ts, 42);

    let primary = PrimaryStorage::open(mem_cfg()).await.unwrap();
    let cur = primary.visible_lsn();
    let advanced = primary.advance_lsn_at_least(cur + 100).await.unwrap();
    assert!(advanced >= cur + 100);
    assert!(primary.visible_lsn() >= cur + 100);

    primary
        .pin_snapshot("migration_stale_1".into(), 1)
        .await
        .unwrap();
    primary
        .pin_snapshot("pitr_clone_stale_2".into(), 1)
        .await
        .unwrap();
    primary
        .pin_snapshot("user_keep_pin".into(), 1)
        .await
        .unwrap();
    let cleared = primary
        .clear_orphan_pins(&["migration_", "pitr_clone_"])
        .await
        .unwrap();
    assert_eq!(cleared, 2);
    let _ = primary.unpin_snapshot("user_keep_pin").await;
    primary.graceful_shutdown().await.unwrap();
}

#[tokio::test]
async fn test_quota_enforcer_zero_rate_oversized_batch_and_concurrency_order() {
    let enforcer = QuotaEnforcer::new();
    let mut t = TenantContext::default_tenant();
    t.tenant_id = 101;
    t.quota = TenantQuota {
        max_qps: 0,
        max_write_qps: 100,
        max_concurrent_queries: 10,
        ..TenantQuota::default()
    };
    assert!(
        enforcer.acquire(&t, false).is_err(),
        "max_qps=0 must reject immediately"
    );

    t.tenant_id = 102;
    t.quota = TenantQuota {
        max_qps: 100,
        max_write_qps: 0,
        max_concurrent_queries: 10,
        ..TenantQuota::default()
    };
    assert!(enforcer.acquire(&t, false).is_ok());
    assert!(
        enforcer.acquire(&t, true).is_err(),
        "max_write_qps=0 must reject writes immediately"
    );

    // Batch exceeding burst window (cost > max_qps) must be rejected per BUG-N7 burst limit
    t.tenant_id = 103;
    t.quota = TenantQuota {
        max_qps: 10,
        max_write_qps: 10,
        max_concurrent_queries: 10,
        ..TenantQuota::default()
    };
    assert!(
        enforcer.acquire_n(&t, false, 25).is_err(),
        "batch cost > max_qps must be rejected"
    );
    assert!(
        enforcer.acquire_n(&t, false, 5).is_ok(),
        "batch within max_qps must succeed"
    );

    // Concurrency rejection must NOT burn QPS tokens
    t.tenant_id = 104;
    t.quota = TenantQuota {
        max_qps: 2,
        max_write_qps: 2,
        max_concurrent_queries: 1,
        ..TenantQuota::default()
    };
    let g1 = enforcer.acquire(&t, false).unwrap();
    for _ in 0..5 {
        assert!(
            enforcer.acquire(&t, false).is_err(),
            "2nd concurrent request must be rejected"
        );
    }
    drop(g1);
    assert!(
        enforcer.acquire(&t, false).is_ok(),
        "QPS token must remain available after concurrency rejections"
    );
}

#[tokio::test]
async fn test_oidc_malformed_tenant_and_client_id_audience_fallback() {
    let secret = "test-hs256-secret-v14";
    let cfg = OidcConfig {
        enabled: true,
        issuer: "https://idp.example.com".into(),
        client_id: Some("simpledb-studio".into()),
        audience: None, // must fall back to client_id!
        hs256_secret: Some(secret.into()),
        ..OidcConfig::default()
    };
    let verifier = OidcVerifier::new(cfg, reqwest::Client::new());
    let exp = now_unix_secs() + 600;

    // 1. Wrong audience rejected via client_id fallback
    let wrong_aud = sign_hs256_jwt(
        &json!({"iss": "https://idp.example.com", "sub": "alice", "aud": "other-app", "exp": exp}),
        secret,
    );
    assert!(verifier.verify_jwt(&wrong_aud).await.is_err());

    // 2. Non-string tenant claim rejected instead of silently falling back to None
    let bad_tenant = sign_hs256_jwt(
        &json!({"iss": "https://idp.example.com", "sub": "alice", "aud": "simpledb-studio", "tenant": 12345, "exp": exp}),
        secret,
    );
    assert!(verifier.verify_jwt(&bad_tenant).await.is_err());

    let empty_tenant = sign_hs256_jwt(
        &json!({"iss": "https://idp.example.com", "sub": "alice", "aud": "simpledb-studio", "tenant": "   ", "exp": exp}),
        secret,
    );
    assert!(verifier.verify_jwt(&empty_tenant).await.is_err());

    // 3. Valid aud matching client_id + valid tenant passes
    let good = sign_hs256_jwt(
        &json!({"iss": "https://idp.example.com", "sub": "alice", "aud": "simpledb-studio", "tenant": "acme", "exp": exp}),
        secret,
    );
    let claims = verifier.verify_jwt(&good).await.unwrap();
    assert_eq!(claims.tenant.as_deref(), Some("acme"));
}

#[tokio::test]
async fn test_server_security_idempotency_batch_prepare_and_replica_dos_guard() {
    let admin_tok = "adm_secret_v14".to_string();
    let primary = start_primary_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "c1",
        mem_cfg(),
        TxnConfig::default(),
        AuthConfig {
            auth_enabled: true,
            admin_token: Some(admin_tok.clone()),
        },
        ServerOptions::default(),
    )
    .await
    .unwrap();
    let http = reqwest::Client::new();

    // Create tenant & two keys: rw_key1 (ReadWrite), rw_key2 (ReadWrite), ro_key (ReadOnly)
    let cr: Value = http
        .post(format!("{}/v1/admin/tenants", primary.url()))
        .bearer_auth(&admin_tok)
        .json(&json!({"slug": "sec_t"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let rw_key1 = cr["initial_api_key"].as_str().unwrap().to_string();

    let k2: Value = http
        .post(format!("{}/v1/admin/tenants/sec_t/keys", primary.url()))
        .bearer_auth(&admin_tok)
        .json(&json!({"role": "read_write"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let rw_key2 = k2["api_key"].as_str().unwrap().to_string();

    let kro: Value = http
        .post(format!("{}/v1/admin/tenants/sec_t/keys", primary.url()))
        .bearer_auth(&admin_tok)
        .json(&json!({"role": "read_only"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let ro_key = kro["api_key"].as_str().unwrap().to_string();

    // Create table with rw_key1
    let r = http
        .post(format!("{}/v1/query", primary.url()))
        .bearer_auth(&rw_key1)
        .header("x-db-tenant", "sec_t")
        .json(&json!({"sql": "CREATE TABLE items (id INT PRIMARY KEY, v INT)", "params": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);

    // SRV-P0-1a: Insert with Idempotency-Key using rw_key1
    let r1 = http
        .post(format!("{}/v1/query", primary.url()))
        .bearer_auth(&rw_key1)
        .header("x-db-tenant", "sec_t")
        .header("idempotency-key", "shared-ik-1")
        .json(&json!({"sql": "INSERT INTO items VALUES (1, 100)", "params": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), StatusCode::OK);

    // ReadOnly key MUST be rejected with 403 even if it presents the exact same Idempotency-Key + SQL!
    let r_ro = http
        .post(format!("{}/v1/query", primary.url()))
        .bearer_auth(&ro_key)
        .header("x-db-tenant", "sec_t")
        .header("idempotency-key", "shared-ik-1")
        .json(&json!({"sql": "INSERT INTO items VALUES (1, 100)", "params": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(r_ro.status(), StatusCode::FORBIDDEN);

    // Different principal (rw_key2) with same Idempotency-Key does NOT replay rw_key1's cached response (runs fresh -> duplicate key 409/400)
    let r2 = http
        .post(format!("{}/v1/query", primary.url()))
        .bearer_auth(&rw_key2)
        .header("x-db-tenant", "sec_t")
        .header("idempotency-key", "shared-ik-1")
        .json(&json!({"sql": "INSERT INTO items VALUES (1, 100)", "params": []}))
        .send()
        .await
        .unwrap();
    assert!(r2.headers().get("x-idempotency-replayed").is_none());
    assert!(!r2.status().is_success());

    // SRV-P0-1b: Prepared statement re-prepare with same stmt_id + different SQL must NOT collide on Idempotency-Key
    let _ = http
        .post(format!("{}/v1/prepare", primary.url()))
        .bearer_auth(&rw_key1)
        .header("x-db-tenant", "sec_t")
        .json(&json!({"name": "p1", "sql": "INSERT INTO items VALUES (2, 200)"}))
        .send()
        .await
        .unwrap();
    let pe1 = http
        .post(format!("{}/v1/execute", primary.url()))
        .bearer_auth(&rw_key1)
        .header("x-db-tenant", "sec_t")
        .header("idempotency-key", "prep-ik-1")
        .json(&json!({"stmt_id": "p1", "params": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(pe1.status(), StatusCode::OK);
    let _ = http
        .post(format!("{}/v1/prepare", primary.url()))
        .bearer_auth(&rw_key1)
        .header("x-db-tenant", "sec_t")
        .json(&json!({"name": "p1", "sql": "INSERT INTO items VALUES (3, 300)"}))
        .send()
        .await
        .unwrap();
    let pe2 = http
        .post(format!("{}/v1/execute", primary.url()))
        .bearer_auth(&rw_key1)
        .header("x-db-tenant", "sec_t")
        .header("idempotency-key", "prep-ik-1")
        .json(&json!({"stmt_id": "p1", "params": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        pe2.status(),
        StatusCode::BAD_REQUEST,
        "re-prepared stmt with different SQL must fail idempotency hash check"
    );

    // SRV-P0-3: /v1/query/batch PREPARE + EXECUTE write must be blocked for ReadOnly key, while PREPARE + EXECUTE SELECT succeeds!
    let batch_write_ro = http
        .post(format!("{}/v1/query/batch", primary.url()))
        .bearer_auth(&ro_key)
        .header("x-db-tenant", "sec_t")
        .json(&json!({
            "queries": [
                {"sql": "PREPARE bw FROM 'INSERT INTO items VALUES (99, 999)'", "params": []},
                {"sql": "EXECUTE bw", "params": []}
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(batch_write_ro.status(), StatusCode::FORBIDDEN);

    let batch_read_ro = http
        .post(format!("{}/v1/query/batch", primary.url()))
        .bearer_auth(&ro_key)
        .header("x-db-tenant", "sec_t")
        .json(&json!({
            "queries": [
                {"sql": "PREPARE br FROM 'SELECT COUNT(*) FROM items'", "params": []},
                {"sql": "EXECUTE br", "params": []}
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(batch_read_ro.status(), StatusCode::OK);

    // SRV-P1-1: Unauthenticated Replica request with huge X-DB-Min-LSN rejects fast (<500ms) instead of stalling!
    let mut rep_cfg = mem_cfg();
    rep_cfg.replica_lsn_wait_timeout_ms = 5_000;
    let replica = start_replica_node(
        "127.0.0.1:0".parse().unwrap(),
        "c1",
        rep_cfg,
        TxnConfig::default(),
        AuthConfig {
            auth_enabled: true,
            admin_token: Some(admin_tok),
        },
        None,
    )
    .await
    .unwrap();
    let t0 = Instant::now();
    let dos_resp = http
        .post(format!("{}/v1/query", replica.url()))
        .bearer_auth("smdb_invalid_key")
        .header("x-db-tenant", "sec_t")
        .header("x-db-min-lsn", "999999999999")
        .json(&json!({"sql": "SELECT 1", "params": []}))
        .send()
        .await
        .unwrap();
    assert!(
        dos_resp.status() == StatusCode::UNAUTHORIZED || dos_resp.status() == StatusCode::NOT_FOUND
    );
    assert!(
        t0.elapsed() < Duration::from_secs(1),
        "unauthenticated huge min_lsn must fail fast, took {:?}",
        t0.elapsed()
    );

    replica.shutdown().await;
    primary.shutdown().await;
}

#[tokio::test]
async fn test_sql_p0_p1_regressions() {
    let node = start_primary_node(
        "127.0.0.1:0".parse().unwrap(),
        "c1",
        mem_cfg(),
        TxnConfig::default(),
        AuthConfig::default(),
    )
    .await
    .unwrap();
    let sql = node.state.sql();
    let t = TenantContext::default_tenant();
    let opts = || simpledb_sql::QueryRequestOpts {
        durability: Durability::Sync,
        ..Default::default()
    };

    // 1. FastPlan must NOT bypass DELETE ... USING!
    sql.execute(
        &t,
        opts(),
        "CREATE TABLE du_a (id INT PRIMARY KEY, v INT)",
        &[],
    )
    .await
    .unwrap();
    sql.execute(&t, opts(), "CREATE TABLE du_b (id INT PRIMARY KEY)", &[])
        .await
        .unwrap();
    sql.execute(
        &t,
        opts(),
        "INSERT INTO du_a VALUES (1, 10), (2, 20), (3, 30)",
        &[],
    )
    .await
    .unwrap();
    sql.execute(&t, opts(), "INSERT INTO du_b VALUES (2)", &[])
        .await
        .unwrap();
    sql.execute(
        &t,
        opts(),
        "DELETE FROM du_a USING du_a JOIN du_b ON du_a.id = du_b.id WHERE du_a.id = 2",
        &[],
    )
    .await
    .unwrap();
    let r = sql
        .execute(&t, opts(), "SELECT id FROM du_a ORDER BY id", &[])
        .await
        .unwrap();
    assert_eq!(r.rows, vec![vec![Datum::Int64(1)], vec![Datum::Int64(3)]]);

    // 2. Correlated IN subquery with Window function must NOT be mis-unnested
    sql.execute(
        &t,
        opts(),
        "CREATE TABLE scores (id INT PRIMARY KEY, grp INT, val INT)",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &t,
        opts(),
        "INSERT INTO scores VALUES (1, 1, 10), (2, 1, 30), (3, 2, 50), (4, 2, 20)",
        &[],
    )
    .await
    .unwrap();
    let w = sql.execute(
        &t,
        opts(),
        "SELECT id FROM scores s WHERE s.id IN (SELECT id FROM (SELECT id, ROW_NUMBER() OVER (ORDER BY val DESC) AS rn FROM scores WHERE grp = s.grp) sub WHERE rn = 1) ORDER BY id",
        &[],
    ).await.unwrap();
    assert_eq!(w.rows, vec![vec![Datum::Int64(2)], vec![Datum::Int64(3)]]);

    // 3. GROUP BY + Window with qualified & duplicate columns + subquery in SELECT/ORDER BY
    let gb = sql.execute(
        &t,
        opts(),
        "SELECT s.grp, COUNT(*) AS cnt, (SELECT MAX(val) FROM scores) AS global_max, RANK() OVER (ORDER BY COUNT(*) DESC, s.grp ASC) AS rk FROM scores s GROUP BY s.grp ORDER BY s.grp",
        &[],
    ).await.unwrap();
    assert_eq!(gb.rows.len(), 2);
    assert_eq!(gb.rows[0][2], Datum::Int64(50));

    // 4. MultiValued index pushdown: scalar JSON & fractional numeric range must NOT silently drop rows
    sql.execute(
        &t,
        opts(),
        "CREATE TABLE mv_t (id INT PRIMARY KEY, doc JSON NOT NULL)",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &t,
        opts(),
        "CREATE INDEX idx_mv ON mv_t ((CAST(doc->'$.nums' AS SIGNED ARRAY)))",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &t,
        opts(),
        r#"INSERT INTO mv_t VALUES (1, '{"nums": 5}'), (2, '{"nums": [1, 2, 5]}')"#,
        &[],
    )
    .await
    .unwrap();
    let mv_scalar = sql
        .execute(
            &t,
            opts(),
            "SELECT id FROM mv_t WHERE JSON_CONTAINS(doc->'$.nums', '5') ORDER BY id",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(
        mv_scalar.rows,
        vec![vec![Datum::Int64(1)], vec![Datum::Int64(2)]],
        "JSON_CONTAINS on JSON scalar must not be dropped by MV index"
    );
    let mv_frac = sql
        .execute(
            &t,
            opts(),
            "SELECT id FROM mv_t WHERE 1.5 MEMBER OF(doc->'$.nums')",
            &[],
        )
        .await
        .unwrap();
    assert!(mv_frac.rows.is_empty());

    // 5. StrictSnapshot InvertedIndexScan sees newly inserted JSON path allocated in same transaction
    sql.execute(
        &t,
        opts(),
        "CREATE TABLE inv_tx (id INT PRIMARY KEY, payload JSON NOT NULL)",
        &[],
    )
    .await
    .unwrap();
    sql.execute(
        &t,
        opts(),
        "CREATE INDEX idx_inv_tx ON inv_tx (payload) USING INVERTED",
        &[],
    )
    .await
    .unwrap();
    let (tok, _) = sql
        .txn_manager()
        .begin(&t, IsolationLevel::StrictSnapshot, false)
        .unwrap();
    let tx_opts = || simpledb_sql::QueryRequestOpts {
        tx_id: Some(tok.tx_id),
        durability: Durability::Sync,
        ..Default::default()
    };
    sql.execute(
        &t,
        tx_opts(),
        r#"INSERT INTO inv_tx VALUES (1, '{"brand_new_key_v14": "eureka"}')"#,
        &[],
    )
    .await
    .unwrap();
    let inv_res = sql
        .execute(
            &t,
            tx_opts(),
            "SELECT id FROM inv_tx WHERE payload->>'$.brand_new_key_v14' = 'eureka'",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(inv_res.rows, vec![vec![Datum::Int64(1)]]);
    sql.txn_manager()
        .commit(t.tenant_id, tok.tx_id, Durability::Sync, None)
        .await
        .unwrap();

    // 6. ALTER TABLE ADD/MODIFY COLUMN rejects unsupported constraints instead of silently dropping them
    assert!(
        sql.execute(&t, opts(), "ALTER TABLE du_a ADD COLUMN u INT UNIQUE", &[])
            .await
            .is_err()
    );
    assert!(
        sql.execute(
            &t,
            opts(),
            "ALTER TABLE du_a MODIFY COLUMN v INT UNIQUE",
            &[]
        )
        .await
        .is_err()
    );

    // 7. Interactive tx statement rollback on error releases newly acquired row locks
    let (tok1, _) = sql
        .txn_manager()
        .begin(&t, IsolationLevel::RepeatableRead, false)
        .unwrap();
    let (tok2, _) = sql
        .txn_manager()
        .begin(&t, IsolationLevel::RepeatableRead, false)
        .unwrap();
    let t1_opts = simpledb_sql::QueryRequestOpts {
        tx_id: Some(tok1.tx_id),
        ..opts()
    };
    let t2_opts = simpledb_sql::QueryRequestOpts {
        tx_id: Some(tok2.tx_id),
        ..opts()
    };
    // Cause a mid-statement error (duplicate PK on row 2 after locking/mutating row 1)
    let err = sql
        .execute(
            &t,
            t1_opts.clone(),
            "UPDATE du_a SET id = 3 WHERE id = 1",
            &[],
        )
        .await;
    assert!(err.is_err());
    // Tx2 must be able to immediately update id=1 without being blocked by a leaked lock from Tx1's failed statement!
    sql.execute(&t, t2_opts, "UPDATE du_a SET v = 999 WHERE id = 1", &[])
        .await
        .unwrap();
    sql.txn_manager()
        .commit(t.tenant_id, tok2.tx_id, Durability::Sync, None)
        .await
        .unwrap();
    sql.txn_manager()
        .rollback(t.tenant_id, tok1.tx_id)
        .await
        .unwrap();

    node.shutdown().await;
}

#[tokio::test]
async fn test_router_authoritative_primary_and_empty_admin_token_fail_closed() {
    let pool = CellPool::new("c1", "http://127.0.0.1:4001".into(), vec![]);
    assert!(pool.set_primary_with_term("http://127.0.0.1:4002".into(), Some(5)));
    assert_eq!(pool.primary_term(), 5);
    // Authoritative restore/sync updates primary even at same or lower term
    pool.set_primary_authoritative("http://127.0.0.1:4003".into(), 5);
    assert_eq!(pool.primary().url, "http://127.0.0.1:4003");
    assert_eq!(pool.primary_term(), 5);

    // Empty admin_token must fail closed (401), never accept empty bearer!
    let router = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "http://127.0.0.1:4001".into(),
        vec![],
        RouterOptions {
            admin_token: Some(String::new()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let http = reqwest::Client::new();
    let r1 = http
        .get(format!("{}/v1/router/topology", router.url()))
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), StatusCode::UNAUTHORIZED);
    let r2 = http
        .get(format!("{}/v1/router/topology", router.url()))
        .header("authorization", "Bearer ")
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), StatusCode::UNAUTHORIZED);
    router.shutdown().await;
}

#[tokio::test]
async fn test_sdk_trailing_429_after_503_commit_never_double_commits() {
    // Mock server: /v1/tx/begin always succeeds; /v1/tx/commit returns 503 on call 1, 429 on call 2.
    // With max_retries=1 (2 attempts total), commit MUST return the prior ambiguous 503 (NOT retryable 429)
    // so client.transaction() does NOT re-invoke the closure and double-commit!
    let commit_calls = Arc::new(AtomicUsize::new(0));
    let begin_calls = Arc::new(AtomicUsize::new(0));
    let (cc, bc) = (commit_calls.clone(), begin_calls.clone());

    let app = Router::new()
        .route(
            "/v1/tx/begin",
            post(move || {
                let bc = bc.clone();
                async move {
                    let n = bc.fetch_add(1, Ordering::SeqCst) + 1;
                    Json(json!({ "tx_id": format!("tx-{n}"), "read_lsn": 1, "expires_in_secs": 30 }))
                }
            }),
        )
        .route(
            "/v1/tx/commit",
            post(move || {
                let cc = cc.clone();
                async move {
                    let n = cc.fetch_add(1, Ordering::SeqCst);
                    if n == 0 {
                        (StatusCode::SERVICE_UNAVAILABLE, Json(json!({"error": {"code": 1205, "sql_state": "HY000", "message": "ambiguous 503", "retryable": true}})))
                    } else {
                        (StatusCode::TOO_MANY_REQUESTS, Json(json!({"error": {"code": 1205, "sql_state": "HY000", "message": "rate limited 429", "retryable": true}})))
                    }
                }
            }),
        )
        .route("/v1/tx/rollback", post(|| async { Json(json!({"rolled_back": true})) }));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let cli = SimpleDbClient::builder(format!("http://{addr}"))
        .retry_policy(RetryPolicy {
            max_retries: 1,
            base_backoff: Duration::from_millis(5),
            max_backoff: Duration::from_millis(10),
        })
        .build()
        .unwrap();

    let closure_runs = Arc::new(AtomicUsize::new(0));
    let cr = closure_runs.clone();
    let res: Result<(), _> = cli
        .transaction(TxOptions::default(), move |tx| {
            let cr = cr.clone();
            async move {
                cr.fetch_add(1, Ordering::SeqCst);
                Ok((tx, ()))
            }
        })
        .await;
    assert!(res.is_err());
    assert_eq!(
        closure_runs.load(Ordering::SeqCst),
        1,
        "client.transaction() MUST NOT re-run closure after ambiguous 503 + trailing 429!"
    );
    assert_eq!(begin_calls.load(Ordering::SeqCst), 1);
    assert_eq!(commit_calls.load(Ordering::SeqCst), 2);
    srv.abort();
}
