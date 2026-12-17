#![allow(dead_code, unused_imports)]
use bytes::Bytes;
use reqwest::{Client, Response};
use serde_json::{Value, json};
use simpledb_catalog::{CatalogManager, ColumnDef, PartitionSpec, TableSchema, TenantRegistry};
use simpledb_common::config::{AuthConfig, DistributedConfig, ObjectStoreConfig, StorageConfig, TsoMode, TxnConfig};
use simpledb_common::{Collation, DataType, Datum, Durability, TenantContext};
use simpledb_router::{RouterOptions, RunningRouter, start_router_node_with_options};
use simpledb_server::{RunningNode, start_primary_node, start_replica_node};
use simpledb_sql::{QueryRequestOpts, SqlEngine};
use simpledb_storage::{PercolatorMutation, PrewriteRequest, PrimaryStorage, StorageEngine};
use simpledb_txn::TxnManager;
use std::path::Path;
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tempfile::TempDir;

pub fn mem_cfg() -> StorageConfig {
    StorageConfig { object_store: ObjectStoreConfig::Memory, group_commit_interval_ms: 1, ..StorageConfig::default() }
}
pub fn mem_cfg_gc0() -> StorageConfig { StorageConfig { gc_grace_period_secs: 0, ..mem_cfg() } }
pub fn local_cfg(root: &Path) -> StorageConfig {
    StorageConfig {
        object_store: ObjectStoreConfig::LocalFs { root: root.to_string_lossy().into() },
        group_commit_interval_ms: 1, gc_grace_period_secs: 0, replica_poll_interval_ms: 20,
        replica_lsn_wait_timeout_ms: 1_000, blob_inline_threshold_bytes: 256, ..StorageConfig::default()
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

#[derive(Clone)]
pub struct DistClusterOpts {
    pub cells: usize,
    pub cell_prefix: &'static str,
    pub with_replicas: bool,
    pub async_commit: bool,
    pub lock_ttl_ms: u32,
    pub auth_enabled: bool,
    pub admin_token: Option<String>,
    pub settle_ms: u64,
}
impl Default for DistClusterOpts {
    fn default() -> Self {
        Self {
            cells: 3, cell_prefix: "cell-", with_replicas: false, async_commit: true,
            lock_ttl_ms: 3_000, auth_enabled: false, admin_token: None, settle_ms: 50,
        }
    }
}

/// Unified multi-cell distributed cluster harness shared across E2E, chaos, security & regression tests.
pub struct DistCluster {
    pub _dirs: Vec<TempDir>,
    pub primaries: Vec<RunningNode>,
    pub replicas: Vec<RunningNode>,
    pub router: RunningRouter,
    pub client: Client,
}
impl DistCluster {
    pub async fn start_with(opts: DistClusterOpts) -> Self {
        let auth = AuthConfig { auth_enabled: opts.auth_enabled, admin_token: opts.admin_token.clone() };
        let (mut dirs, mut primaries, mut replicas, mut specs) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        for i in 1..=opts.cells {
            let cid = format!("{}{i}", opts.cell_prefix);
            let dir = tempfile::tempdir().unwrap();
            let cfg = local_cfg(dir.path());
            let p = start_primary_node("127.0.0.1:0".parse().unwrap(), &cid, cfg.clone(), TxnConfig::default(), auth.clone()).await.unwrap();
            let mut rurls = Vec::new();
            if opts.with_replicas {
                let r = start_replica_node("127.0.0.1:0".parse().unwrap(), &cid, cfg, TxnConfig::default(), auth.clone(), Some(p.url())).await.unwrap();
                rurls.push(r.url());
                replicas.push(r);
            }
            specs.push((cid, p.url(), rurls));
            primaries.push(p);
            dirs.push(dir);
        }
        let dcfg = DistributedConfig {
            enabled: true, tso_mode: TsoMode::Embedded, async_commit: opts.async_commit,
            async_commit_max_keys: 256, async_commit_max_secondary_bytes: 4096,
            lock_ttl_ms: opts.lock_ttl_ms, internal_auth_token: opts.admin_token.clone(),
            ..DistributedConfig::default()
        };
        let router = start_router_node_with_options(
            "127.0.0.1:0".parse().unwrap(), specs[0].1.clone(), specs[0].2.clone(),
            RouterOptions {
                default_cell_id: Some(specs[0].0.clone()), distributed: Some(dcfg),
                admin_token: opts.admin_token, auth_enabled: opts.auth_enabled, ..RouterOptions::default()
            },
        ).await.unwrap();
        for (cid, pu, ru) in specs.into_iter().skip(1) { router.state.directory.upsert_cell(cid, pu, ru); }
        if opts.settle_ms > 0 { tokio::time::sleep(Duration::from_millis(opts.settle_ms)).await; }
        Self { _dirs: dirs, primaries, replicas, router, client: Client::builder().no_gzip().no_zstd().timeout(Duration::from_secs(15)).build().unwrap() }
    }
    pub async fn start(async_commit: bool, with_replicas: bool) -> Self {
        Self::start_with(DistClusterOpts { async_commit, with_replicas, settle_ms: 60, ..Default::default() }).await
    }
    pub async fn start_3cell() -> Self { Self::start_with(DistClusterOpts::default()).await }
    pub fn url(&self) -> String { self.router.url() }
    pub async fn post(&self, path: &str, body: &Value) -> Response { self.client.post(format!("{}{path}", self.url())).json(body).send().await.unwrap() }
    pub async fn query(&self, sql: &str) -> Value { self.query_params(sql, json!([])).await }
    pub async fn query_params(&self, sql: &str, params: Value) -> Value {
        let resp = self.post("/v1/query", &json!({ "sql": sql, "params": params })).await;
        let st = resp.status().as_u16(); let text = resp.text().await.unwrap();
        assert_eq!(st, 200, "SQL `{sql}` failed ({st}): {text}");
        serde_json::from_str(&text).unwrap()
    }
    pub async fn query_raw(&self, sql: &str) -> (u16, Value) {
        let resp = self.post("/v1/query", &json!({ "sql": sql })).await;
        (resp.status().as_u16(), resp.json().await.unwrap())
    }
    pub async fn tx_batch(&self, statements: Value) -> (u16, Value) {
        let resp = self.post("/v1/tx/batch", &json!({ "statements": statements })).await;
        (resp.status().as_u16(), resp.json().await.unwrap())
    }
    pub async fn create_tenant_on_all(&self, slug: &str, admin_tok: &str) -> String {
        let mut key = String::new();
        for (i, p) in self.primaries.iter().enumerate() {
            let r = self.client.post(format!("{}/v1/admin/tenants", p.url())).bearer_auth(admin_tok)
                .json(&json!({ "slug": slug, "name": slug })).send().await.unwrap();
            assert!(r.status().is_success(), "create tenant on cell {} failed: {}", i + 1, r.status());
            let body: Value = r.json().await.unwrap();
            if i == 0 { key = body["initial_api_key"].as_str().unwrap().to_string(); }
        }
        key
    }
    pub async fn create_ro_key(&self, slug: &str, admin_tok: &str) -> String {
        let r = self.client.post(format!("{}/v1/admin/tenants/{slug}/keys", self.primaries[0].url())).bearer_auth(admin_tok)
            .json(&json!({ "role": "read_only" })).send().await.unwrap();
        assert!(r.status().is_success());
        r.json::<Value>().await.unwrap()["api_key"].as_str().unwrap().to_string()
    }
    pub async fn shutdown(self) {
        self.router.shutdown().await;
        for r in self.replicas { r.shutdown().await; }
        for p in self.primaries { p.shutdown().await; }
    }
}
