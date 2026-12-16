//! Live MinIO / S3-compatible object storage integration test.
//! Marked `#[ignore]` by default; run against a live MinIO/S3 endpoint via:
//! `SIMPLEDB_TEST_S3_ENDPOINT=http://127.0.0.1:9000 SIMPLEDB_TEST_S3_BUCKET=simpledb-test \
//!  SIMPLEDB_TEST_S3_ACCESS_KEY=minioadmin SIMPLEDB_TEST_S3_SECRET_KEY=minioadmin \
//!  cargo test -p simpledb-bin --test s3_minio_live_e2e -- --ignored --nocapture`
use std::time::Duration;
use serde_json::{Value, json};
use simpledb_common::config::{AuthConfig, ObjectStoreConfig, S3Config, StorageConfig, TxnConfig};
use simpledb_router::start_router_node;
use simpledb_server::{start_primary_node, start_replica_node};
use uuid::Uuid;
fn build_minio_s3_config(prefix: &str) -> ObjectStoreConfig {
    let endpoint = std::env::var("SIMPLEDB_TEST_S3_ENDPOINT").unwrap_or_else(|_| "http://127.0.0.1:9000".into());
    let bucket = std::env::var("SIMPLEDB_TEST_S3_BUCKET").unwrap_or_else(|_| "simpledb-ci-test".into());
    let access_key_id = std::env::var("SIMPLEDB_TEST_S3_ACCESS_KEY").unwrap_or_else(|_| "minioadmin".into());
    let secret_access_key = std::env::var("SIMPLEDB_TEST_S3_SECRET_KEY").unwrap_or_else(|_| "minioadmin".into());
    let region = std::env::var("SIMPLEDB_TEST_S3_REGION").unwrap_or_else(|_| "us-east-1".into()); ObjectStoreConfig::S3(S3Config {
        bucket, prefix: prefix.to_string(), region, endpoint: Some(endpoint),
        access_key_id: Some(access_key_id), secret_access_key: Some(secret_access_key), enable_virtual_host_style: false,
    })
}
async fn sql_exec(cli: &reqwest::Client, url: &str, sql: &str) -> (u16, Value) {
    let r = cli.post(format!("{url}/v1/query")).json(&json!({ "sql": sql, "params": [] })).send().await.unwrap();
    let st = r.status().as_u16(); (st, r.json().await.unwrap_or_default())
}

#[tokio::test]
#[ignore = "requires live MinIO / S3 server (set SIMPLEDB_TEST_S3_ENDPOINT & SIMPLEDB_TEST_S3_BUCKET)"]
async fn test_live_minio_s3_primary_replica_compaction_and_recovery() {
    let cli = reqwest::Client::new(); let prefix = format!("ci-s3-{}", Uuid::new_v4().simple()); let scfg = StorageConfig {
        object_store: build_minio_s3_config(&prefix), group_commit_interval_ms: 5, gc_grace_period_secs: 0, compaction_io_limit_bytes_per_sec: 16 * 1024 * 1024,
        ..StorageConfig::default()
    }; let primary = start_primary_node("127.0.0.1:0".parse().unwrap(), "s3-cell", scfg.clone(), TxnConfig::default(), AuthConfig::default()).await.unwrap();
    let replica = start_replica_node("127.0.0.1:0".parse().unwrap(), "s3-cell", scfg.clone(), TxnConfig::default(), AuthConfig::default(), Some(primary.url())).await
    .unwrap(); let router = start_router_node("127.0.0.1:0".parse().unwrap(), primary.url(), vec![replica.url()]).await.unwrap();
    // 1. Create table, insert rows, run ANALYZE TABLE, and compact SSTs to MinIO S3
    assert_eq!(sql_exec(&cli, &router.url(), "CREATE TABLE s3_items (id BIGINT PRIMARY KEY, tag VARCHAR(32), qty BIGINT, INDEX idx_tag (tag))").await.0, 200);
    for i in 1..=40i64 {
        let (st, _) = sql_exec(&cli, &router.url(), &format!("INSERT INTO s3_items VALUES ({i}, 'g{}', {})", i % 4, i * 10)).await; assert_eq!(st, 200);
    }
    assert_eq!(sql_exec(&cli, &router.url(), "ANALYZE TABLE s3_items").await.0, 200);
    // Trigger compaction to flush SST + Manifest to MinIO S3
    let cmp = cli.post(format!("{}/v1/admin/compact", primary.url())).send().await.unwrap(); assert_eq!(cmp.status(), 200);
    // Read directly from Replica backed by MinIO S3
    tokio::time::sleep(Duration::from_millis(200)).await;
    let (st, rep_res) = sql_exec(&cli, &replica.url(), "SELECT COUNT(*), SUM(qty) FROM s3_items WHERE tag = 'g0'").await;
    assert_eq!(st, 200, "replica query failed: {rep_res}"); assert_eq!(rep_res["rows"], json!([[10, "2200"]]));
    // 2. Shut down Primary + Replica + Router and recover fresh Primary directly from MinIO S3!
    router.shutdown().await; replica.shutdown().await; primary.shutdown().await;
    let recovered = start_primary_node("127.0.0.1:0".parse().unwrap(), "s3-cell", scfg, TxnConfig::default(), AuthConfig::default()).await
    .unwrap(); let (st, rec_res) = sql_exec(&cli, &recovered.url(), "SELECT COUNT(*), SUM(qty) FROM s3_items")
    .await; assert_eq!(st, 200, "recovered query failed: {rec_res}"); assert_eq!(rec_res["rows"], json!([[40, "8200"]])); recovered.shutdown().await;
}

#[tokio::test]
#[ignore = "requires live MinIO / S3 server (set SIMPLEDB_TEST_S3_ENDPOINT & SIMPLEDB_TEST_S3_BUCKET)"]
async fn test_live_minio_multi_ls_prefix_isolation_and_durable_sst_pins() {
    use simpledb_common::NodeRole;
    use simpledb_server::{DataNodeOptions, LsMountConfig, ServerOptions, start_datanode};
    use simpledb_storage::{ObjectStoreClient, ObjectStoreSstRefTracker, SstRefTracker};
    let cli = reqwest::Client::new();
    let base_prefix = format!("ci-s3-mls-{}", Uuid::new_v4().simple());
    let base_obj = build_minio_s3_config(&base_prefix);
    let mk_ls = |ls_id: &str| LsMountConfig {
        ls_id: ls_id.into(),
        role: NodeRole::Primary,
        storage: StorageConfig {
            object_store: base_obj.with_sub_prefix(ls_id),
            group_commit_interval_ms: 5,
            gc_grace_period_secs: 0,
            ..StorageConfig::default()
        },
        txn: TxnConfig::default(),
        primary_url: None,
        opts: ServerOptions::default(),
    };
    let dn = start_datanode(
        "127.0.0.1:0".parse().unwrap(),
        vec![mk_ls("ls-0"), mk_ls("ls-1")],
        DataNodeOptions { node_id: "dn-s3-ci".into(), ..DataNodeOptions::default() },
    )
    .await
    .unwrap();
    // Both LSs write independently to their isolated S3 prefixes without fencing each other.
    assert_eq!(sql_exec(&cli, &dn.ls_url("ls-0"), "CREATE TABLE t0 (id BIGINT PRIMARY KEY, v VARCHAR(32))").await.0, 200);
    assert_eq!(sql_exec(&cli, &dn.ls_url("ls-0"), "INSERT INTO t0 VALUES (1, 's3-ls-0')").await.0, 200);
    assert_eq!(sql_exec(&cli, &dn.ls_url("ls-1"), "CREATE TABLE t1 (id BIGINT PRIMARY KEY, v VARCHAR(32))").await.0, 200);
    assert_eq!(sql_exec(&cli, &dn.ls_url("ls-1"), "INSERT INTO t1 VALUES (9, 's3-ls-1')").await.0, 200);
    assert_eq!(sql_exec(&cli, &dn.ls_url("ls-0"), "SELECT v FROM t0 WHERE id = 1").await.1["rows"], json!([["s3-ls-0"]]));
    assert_eq!(sql_exec(&cli, &dn.ls_url("ls-1"), "SELECT v FROM t1 WHERE id = 9").await.1["rows"], json!([["s3-ls-1"]]));
    // Verify durable ObjectStoreSstRefTracker .pin lifecycle directly on live MinIO S3.
    let osc = ObjectStoreClient::new(&base_obj.with_sub_prefix("refs-test")).unwrap();
    let tracker_a = ObjectStoreSstRefTracker::new(osc.clone());
    let tracker_b = ObjectStoreSstRefTracker::new(osc);
    tracker_a.add_ref("sst/shared_001.sst", "ls-0").await.unwrap();
    assert!(tracker_b.has_active_ref("sst/shared_001.sst").await.unwrap());
    tracker_b.remove_ref("sst/shared_001.sst", "ls-0").await.unwrap();
    assert!(!tracker_a.has_active_ref("sst/shared_001.sst").await.unwrap());
    dn.shutdown().await;
}
