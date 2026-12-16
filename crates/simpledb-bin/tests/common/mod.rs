#![allow(dead_code)]
use serde_json::Value;
use simpledb_catalog::{CatalogManager, TenantRegistry};
use simpledb_common::config::{ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_common::{Datum, Durability, TenantContext};
use simpledb_sql::{QueryRequestOpts, SqlEngine};
use simpledb_storage::{PrimaryStorage, StorageEngine};
use simpledb_txn::TxnManager;
use std::sync::{Arc, OnceLock};
pub fn mem_cfg() -> StorageConfig { StorageConfig { object_store: ObjectStoreConfig::Memory, group_commit_interval_ms: 1,..StorageConfig::default() } }
pub fn mem_cfg_gc0() -> StorageConfig { StorageConfig { gc_grace_period_secs: 0, ..mem_cfg() } }
pub fn rows_to_json(rows: &[Vec<Datum>]) -> Vec<Vec<Value>> { rows.iter().map(|r| r.iter().map(|d| serde_json::to_value(d).unwrap()).collect()).collect() }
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
