//! Live MinIO / S3-compatible object storage integration test.
//! Marked `#[ignore]` by default; run against a live MinIO/S3 endpoint via:
//! `SIMPLEDB_TEST_S3_ENDPOINT=http://127.0.0.1:9000 SIMPLEDB_TEST_S3_BUCKET=simpledb-test \
//!  SIMPLEDB_TEST_S3_ACCESS_KEY=minioadmin SIMPLEDB_TEST_S3_SECRET_KEY=minioadmin \
//!  cargo test -p simpledb-bin --test s3_minio_live_e2e -- --ignored --nocapture`
use serde_json::{Value, json};
use simpledb_common::config::{AuthConfig, ObjectStoreConfig, S3Config, StorageConfig, TxnConfig};
use simpledb_server::start_primary_node;
use simpledb_storage::{ObjectStoreClient, ObjectStoreSstRefTracker, SstRefTracker};
use uuid::Uuid;

fn build_minio_s3_config(prefix: &str) -> ObjectStoreConfig {
    let endpoint = std::env::var("SIMPLEDB_TEST_S3_ENDPOINT").unwrap_or_else(|_| "http://127.0.0.1:9000".into());
    let bucket = std::env::var("SIMPLEDB_TEST_S3_BUCKET").unwrap_or_else(|_| "simpledb-ci-test".into());
    let access_key_id = std::env::var("SIMPLEDB_TEST_S3_ACCESS_KEY").unwrap_or_else(|_| "minioadmin".into());
    let secret_access_key = std::env::var("SIMPLEDB_TEST_S3_SECRET_KEY").unwrap_or_else(|_| "minioadmin".into());
    let region = std::env::var("SIMPLEDB_TEST_S3_REGION").unwrap_or_else(|_| "us-east-1".into());
    ObjectStoreConfig::S3(S3Config {
        bucket,
        prefix: prefix.to_string(),
        region,
        endpoint: Some(endpoint),
        access_key_id: Some(access_key_id),
        secret_access_key: Some(secret_access_key),
        enable_virtual_host_style: false,
    })
}

async fn sql_exec(cli: &reqwest::Client, url: &str, sql: &str) -> (u16, Value) {
    let r = cli.post(format!("{url}/v1/query")).json(&json!({ "sql": sql, "params": [] })).send().await.unwrap();
    let st = r.status().as_u16();
    (st, r.json().await.unwrap_or_default())
}

#[tokio::test]
#[ignore = "requires live MinIO / S3 server (set SIMPLEDB_TEST_S3_ENDPOINT & SIMPLEDB_TEST_S3_BUCKET)"]
async fn test_live_minio_s3_single_node_compaction_and_recovery() {
    let cli = reqwest::Client::new();
    let prefix = format!("ci-s3-{}", Uuid::new_v4().simple());
    let scfg = StorageConfig {
        object_store: build_minio_s3_config(&prefix),
        group_commit_interval_ms: 5,
        gc_grace_period_secs: 0,
        compaction_io_limit_bytes_per_sec: 16 * 1024 * 1024,
        ..StorageConfig::default()
    };
    let primary = start_primary_node("127.0.0.1:0".parse().unwrap(), "s3-node", scfg.clone(), TxnConfig::default(), AuthConfig::default()).await.unwrap();
    assert_eq!(sql_exec(&cli, &primary.url(), "CREATE TABLE s3_items (id BIGINT PRIMARY KEY, tag VARCHAR(32), qty BIGINT, INDEX idx_tag (tag))").await.0, 200);
    for i in 1..=40i64 {
        let (st, _) = sql_exec(&cli, &primary.url(), &format!("INSERT INTO s3_items VALUES ({i}, 'g{}', {})", i % 4, i * 10)).await;
        assert_eq!(st, 200);
    }
    assert_eq!(sql_exec(&cli, &primary.url(), "ANALYZE TABLE s3_items").await.0, 200);
    let cmp = cli.post(format!("{}/v1/admin/compact", primary.url())).send().await.unwrap();
    assert_eq!(cmp.status(), 200);
    let (st, res) = sql_exec(&cli, &primary.url(), "SELECT COUNT(*), SUM(qty) FROM s3_items WHERE tag = 'g0'").await;
    assert_eq!(st, 200, "query failed: {res}");
    assert_eq!(res["rows"], json!([[10, "2200"]]));
    primary.shutdown().await;

    let recovered = start_primary_node("127.0.0.1:0".parse().unwrap(), "s3-node", scfg, TxnConfig::default(), AuthConfig::default()).await.unwrap();
    let (st, rec_res) = sql_exec(&cli, &recovered.url(), "SELECT COUNT(*), SUM(qty) FROM s3_items").await;
    assert_eq!(st, 200, "recovered query failed: {rec_res}");
    assert_eq!(rec_res["rows"], json!([[40, "8200"]]));
    recovered.shutdown().await;

    let osc = ObjectStoreClient::new(&build_minio_s3_config(&format!("{prefix}-refs"))).unwrap();
    let tracker_a = ObjectStoreSstRefTracker::new(osc.clone());
    let tracker_b = ObjectStoreSstRefTracker::new(osc);
    tracker_a.add_ref("sst/shared_001.sst", "node-0").await.unwrap();
    assert!(tracker_b.has_active_ref("sst/shared_001.sst").await.unwrap());
    tracker_b.remove_ref("sst/shared_001.sst", "node-0").await.unwrap();
    assert!(!tracker_a.has_active_ref("sst/shared_001.sst").await.unwrap());
}
