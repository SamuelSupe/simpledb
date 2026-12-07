use std::sync::Arc;

use simpledb_catalog::{CatalogManager, TenantRegistry};
use simpledb_common::config::{ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_common::{Datum, Durability, TenantContext};
use simpledb_sql::{QueryRequestOpts, SqlEngine};
use simpledb_storage::PrimaryStorage;
use simpledb_txn::TxnManager;

async fn setup_sql() -> (tempfile::TempDir, Arc<SqlEngine>, TenantContext) {
    let tmp = tempfile::tempdir().unwrap();
    let scfg = StorageConfig { object_store: ObjectStoreConfig::LocalFs { root: tmp.path().to_string_lossy().into() }, group_commit_interval_ms: 2, blob_inline_threshold_bytes: 128, ..Default::default() };
    let storage = PrimaryStorage::open(scfg.clone()).await.unwrap();
    let tenants = TenantRegistry::new(storage.clone());
    tenants.bootstrap().await.unwrap();
    let sql = SqlEngine::new(storage.clone(), TxnManager::new("c1", TxnConfig::default(), storage.clone()), CatalogManager::new(storage), tenants, scfg.blob_inline_threshold_bytes, 500);
    (tmp, sql, TenantContext::default_tenant())
}
fn default_opts() -> QueryRequestOpts {
    QueryRequestOpts { database: "default".into(), tx_id: None, durability: Durability::Sync, min_lsn: None, as_of_lsn: None, idempotency_key: None }
}

#[tokio::test]
async fn mysql_core_ddl_dml_join_agg_and_on_duplicate() {
    let (_tmp, sql, tenant) = setup_sql().await;
    sql.execute(&tenant, default_opts(), "CREATE TABLE users (id BIGINT PRIMARY KEY AUTO_INCREMENT, name VARCHAR(64) NOT NULL, dept VARCHAR(32), salary DECIMAL(10,2))", &[]).await.unwrap();
    sql.execute(&tenant, default_opts(), "CREATE TABLE orders (id BIGINT PRIMARY KEY, user_id BIGINT NOT NULL, amount DECIMAL(10,2), INDEX idx_uid (user_id))", &[]).await.unwrap();
    let r = sql.execute(&tenant, default_opts(), "INSERT INTO users (name, dept, salary) VALUES ('Alice', 'eng', 120.50), ('Bob', 'eng', 100.00), ('Carol', 'sales', 90.00)", &[]).await.unwrap();
    assert_eq!((r.rows_affected, r.last_insert_id), (3, Some(3)));
    sql.execute(&tenant, default_opts(), "INSERT INTO users (id, name, dept, salary) VALUES (1, 'Alice', 'eng', 150.00) ON DUPLICATE KEY UPDATE salary = 150.00", &[]).await.unwrap();
    sql.execute(&tenant, default_opts(), "INSERT INTO orders (id, user_id, amount) VALUES (10, 1, 50.00), (11, 1, 75.00), (12, 2, 30.00)", &[]).await.unwrap();
    let res = sql.execute(&tenant, default_opts(), "SELECT u.name, COUNT(o.id) AS cnt, SUM(o.amount) AS total FROM users u LEFT JOIN orders o ON u.id = o.user_id GROUP BY u.name ORDER BY u.name ASC", &[]).await.unwrap();
    assert_eq!((res.rows.len(), res.rows[0].clone(), res.rows[2][0].clone(), res.rows[2][1].clone()), (3, vec![Datum::String("Alice".into()), Datum::Int64(2), Datum::Decimal("125".parse().unwrap())], Datum::String("Carol".into()), Datum::Int64(0)));
    assert!(sql.execute(&tenant, default_opts(), "EXPLAIN SELECT * FROM orders WHERE user_id = 1", &[]).await.unwrap().rows[0][0].to_string_lossy().unwrap().contains("IndexScan(orders USING idx_uid)"));
}

#[tokio::test]
async fn high_perf_semistructured_json_indexes_and_blob_pruning() {
    let (_tmp, sql, tenant) = setup_sql().await;
    sql.execute(&tenant, default_opts(), "CREATE TABLE events (id BIGINT PRIMARY KEY, status VARCHAR(16), payload JSON NOT NULL, tier VARCHAR(32) GENERATED ALWAYS AS (payload->>'$.user.tier') STORED, INDEX idx_tier (tier))", &[]).await.unwrap();
    sql.execute(&tenant, default_opts(), "CREATE INDEX idx_payload_inv ON events (payload) USING INVERTED", &[]).await.unwrap();
    let big_pad = "x".repeat(200);
    sql.execute(&tenant, default_opts(), "INSERT INTO events (id, status, payload) VALUES (?, 'ok', ?), (?, 'ok', ?), (?, 'ok', ?)", &[
        Datum::Int64(1), Datum::String(format!(r#"{{"user":{{"tier":"vip","city":"Shanghai"}},"metrics":{{"score":100}},"tags":["rust","oltp"],"blob":"{big_pad}"}}"#)),
        Datum::Int64(2), Datum::String(r#"{"user":{"tier":"vip","city":"Shanghai"},"metrics":{"score":100.5},"tags":["rust","s3"]}"#.into()),
        Datum::Int64(3), Datum::String(r#"{"user":{"tier":"free","city":"Beijing"},"metrics":{"score":45},"tags":["go"]}"#.into()),
    ]).await.unwrap();
    assert!(sql.execute(&tenant, default_opts(), "EXPLAIN SELECT id FROM events WHERE payload->>'$.user.tier' = 'vip'", &[]).await.unwrap().rows[0][0].to_string_lossy().unwrap().contains("IndexScan(events USING idx_tier)"));
    assert!(sql.execute(&tenant, default_opts(), "EXPLAIN SELECT id, payload->>'$.user.city' FROM events WHERE payload->>'$.user.city' = 'Shanghai' AND CAST(payload->'$.metrics.score' AS DOUBLE) >= 100", &[]).await.unwrap().rows[0][0].to_string_lossy().unwrap().contains("InvertedIndexIntersect"));
    assert_eq!(sql.execute(&tenant, default_opts(), "SELECT id FROM events WHERE payload->>'$.user.city' = 'Shanghai' AND CAST(payload->'$.metrics.score' AS DOUBLE) >= 100 ORDER BY id", &[]).await.unwrap().rows, vec![vec![Datum::Int64(1)], vec![Datum::Int64(2)]]);
    sql.execute(&tenant, default_opts(), "UPDATE events SET payload = JSON_SET(payload, '$.user.city', 'Tokyo') WHERE id = 1", &[]).await.unwrap();
    assert_eq!(sql.execute(&tenant, default_opts(), "SELECT id FROM events WHERE payload->>'$.user.city' = 'Shanghai'", &[]).await.unwrap().rows, vec![vec![Datum::Int64(2)]]);
    assert_eq!(sql.execute(&tenant, default_opts(), "SELECT id FROM events WHERE payload->>'$.user.city' = 'Tokyo'", &[]).await.unwrap().rows, vec![vec![Datum::Int64(1)]]);
    assert_eq!(sql.execute(&tenant, default_opts(), "SELECT id FROM events WHERE 'rust' MEMBER OF (payload->'$.tags') ORDER BY id", &[]).await.unwrap().rows, vec![vec![Datum::Int64(1)], vec![Datum::Int64(2)]]);
    assert!(sql.execute(&tenant, default_opts(), "EXPLAIN SELECT id, status FROM events", &[]).await.unwrap().rows[0][0].to_string_lossy().unwrap().contains("pruned_blobs=1"));
}
