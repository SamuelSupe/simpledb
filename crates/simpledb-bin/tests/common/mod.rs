#![allow(dead_code, unused_imports)]
use bytes::Bytes;
use reqwest::Client;
use serde_json::{Value, json};
use simpledb_catalog::{CatalogManager, ColumnDef, PartitionSpec, TableSchema, TenantRegistry};
use simpledb_common::config::{ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_common::{Collation, DataType, Datum, Durability, TenantContext};
use simpledb_sql::{QueryRequestOpts, SqlEngine};
use simpledb_storage::{PercolatorMutation, PrewriteRequest, PrimaryStorage, StorageEngine};
use simpledb_txn::TxnManager;
use std::path::Path;
use std::sync::{Arc, OnceLock};

pub fn mem_cfg() -> StorageConfig {
    StorageConfig { object_store: ObjectStoreConfig::Memory, group_commit_interval_ms: 1, ..StorageConfig::default() }
}
pub fn mem_cfg_gc0() -> StorageConfig { StorageConfig { gc_grace_period_secs: 0, ..mem_cfg() } }
pub fn local_cfg(root: &Path) -> StorageConfig {
    StorageConfig {
        object_store: ObjectStoreConfig::LocalFs { root: root.to_string_lossy().into() },
        group_commit_interval_ms: 1, gc_grace_period_secs: 0, replica_poll_interval_ms: 20,
        blob_inline_threshold_bytes: 256, ..StorageConfig::default()
    }
}
pub fn rows_to_json(rows: &[Vec<Datum>]) -> Vec<Vec<Value>> {
    rows.iter().map(|r| r.iter().map(|d| serde_json::to_value(d).unwrap()).collect()).collect()
}
pub fn default_opts() -> QueryRequestOpts { QueryRequestOpts::default() }
pub fn qopts() -> QueryRequestOpts { QueryRequestOpts::default() }
pub fn qopts_async() -> QueryRequestOpts { QueryRequestOpts { durability: Durability::Async, ..QueryRequestOpts::default() } }
pub fn rt() -> &'static tokio::runtime::Runtime {
    static RT: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RT.get_or_init(|| tokio::runtime::Builder::new_multi_thread().worker_threads(4).enable_all().build().unwrap())
}
pub async fn setup_sql_with(cfg: StorageConfig, blob_threshold: usize) -> (Arc<PrimaryStorage>, Arc<TxnManager>, Arc<CatalogManager>, Arc<TenantRegistry>, Arc<SqlEngine>, TenantContext) {
    let eng = PrimaryStorage::open(cfg).await.unwrap(); let se: Arc<dyn StorageEngine> = eng.clone();
    let txn_mgr = TxnManager::new("c1", TxnConfig::default(), se.clone()); let catalog = CatalogManager::new(se.clone());
    let tenants = TenantRegistry::new(se.clone()); let sql = SqlEngine::new(se, txn_mgr.clone(), catalog.clone(), tenants.clone(), blob_threshold, 5_000);
    (eng, txn_mgr, catalog, tenants, sql, TenantContext::default_tenant())
}
pub async fn setup_sql_env(blob_threshold: usize) -> (Arc<PrimaryStorage>, Arc<TxnManager>, Arc<CatalogManager>, Arc<TenantRegistry>, Arc<SqlEngine>, TenantContext) {
    setup_sql_with(mem_cfg(), blob_threshold).await
}
pub async fn setup_sql() -> (Arc<PrimaryStorage>, Arc<TxnManager>, Arc<CatalogManager>, Arc<TenantRegistry>, Arc<SqlEngine>, TenantContext) {
    setup_sql_env(4096).await
}
pub async fn make_sql_env() -> (Arc<PrimaryStorage>, Arc<TxnManager>, Arc<CatalogManager>, Arc<TenantRegistry>, Arc<SqlEngine>, TenantContext) {
    let env = setup_sql().await; env.3.bootstrap().await.unwrap(); env
}
pub fn mk_col(col_id: u16, name: &str, data_type: DataType, collation: Collation) -> ColumnDef {
    ColumnDef {
        col_id, name: name.into(), data_type, declared_type: None, nullable: false, default_expr_sql: None,
        on_update_precision: None, auto_increment: false, generated: None, collation, comment: None,
    }
}
pub fn mk_schema(table_id: u32, name: &str, columns: Vec<ColumnDef>, pk: Vec<String>, partition: Option<PartitionSpec>) -> TableSchema {
    TableSchema {
        default_collation: Collation::Utf8mb4Bin, table_id, db_id: 1, name: name.into(),
        next_col_id: (columns.len() as u16) + 1, columns, primary_key: pk, has_implicit_rowid: false,
        indexes: vec![], foreign_keys: vec![], check_constraints: vec![], has_inbound_fks: false,
        has_triggers: false, next_index_id: 1, blob_inline_threshold_bytes: 4096, partition, schema_version: 1, partition_group: None, comment: None, created_at_unix: 0,
    }
}
pub fn prewrite_req(tid: u64, tbl: u32, sts: u64, pk: Bytes, ttl_ms: u32, muts: Vec<PercolatorMutation>) -> PrewriteRequest {
    PrewriteRequest {
        tenant_id: tid, table_id: tbl, start_ts: sts, primary_key: pk, primary_partition: 0,
        ttl_ms, min_commit_ts: sts + 1, use_async_commit: false, secondaries: vec![], mutations: muts,
    }
}
pub fn datum_i64(v: &Value) -> i64 {
    if let Some(i) = v.as_i64() { return i; }
    if let Some(f) = v.as_f64() { return f.round() as i64; }
    if let Some(s) = v.as_str() {
        if let Ok(i) = s.parse::<i64>() { return i; }
        if let Ok(f) = s.parse::<f64>() { return f.round() as i64; }
    }
    panic!("expected numeric value, got {v:?}");
}
pub fn datum_f64(v: &Value) -> f64 {
    if let Some(f) = v.as_f64() { return f; }
    if let Some(i) = v.as_i64() { return i as f64; }
    if let Some(s) = v.as_str() && let Ok(f) = s.parse::<f64>() { return f; }
    panic!("expected float/decimal value, got {v:?}");
}
pub async fn post_sql(client: &Client, base: &str, sql: &str) -> (u16, Value) {
    let resp = client.post(format!("{base}/v1/query")).json(&json!({ "sql": sql, "params": [] })).send().await.expect("http send");
    let status = resp.status().as_u16(); let txt = resp.text().await.unwrap_or_default();
    (status, serde_json::from_str(&txt).unwrap_or_else(|_| json!({ "raw": txt })))
}
pub async fn post_sql_ok(client: &Client, base: &str, sql: &str) -> Value {
    let (st, v) = post_sql(client, base, sql).await;
    assert_eq!(st, 200, "SQL `{sql}` failed ({st}): {v}");
    v
}
