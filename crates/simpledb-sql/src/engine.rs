use std::sync::Arc;
use std::time::Duration;

use dashmap::DashMap;
use moka::sync::Cache;
use simpledb_catalog::{CatalogManager, TenantRegistry};
use simpledb_common::{ColumnMeta, Datum, DbError, DbResult, Durability, IsolationLevel, Lsn, TenantContext, TxId};
use simpledb_storage::StorageEngine;
use simpledb_txn::{EphemeralTxGuard, TxnManager};

use crate::executor::{ExecCtx, ExecutionOutput, FastPlan, execute_statement, try_execute_fast_plan};
use crate::online_index::{IndexBuildJob, IndexJobRegistry, recover_orphan_write_only_indexes, start_online_create_index};
use crate::parser::{ParsedSql, StatementKind, classify_statement, parse_mysql_sql};

#[derive(Debug, Clone)]
pub struct QueryRequestOpts {
    pub database: String, pub tx_id: Option<TxId>, pub durability: Durability,
    pub min_lsn: Option<Lsn>, pub as_of_lsn: Option<Lsn>, pub idempotency_key: Option<String>,
}

struct CachedPlan { parsed: ParsedSql, kind: StatementKind, fast: Option<FastPlan> }

pub struct SqlEngine {
    engine: Arc<dyn StorageEngine>, txn_mgr: Arc<TxnManager>, catalog: Arc<CatalogManager>,
    tenants: Arc<TenantRegistry>, plan_cache: Cache<String, Arc<CachedPlan>>,
    index_jobs: Arc<IndexJobRegistry>, blob_inline_threshold: usize, replica_lsn_wait_timeout: Duration,
}

impl SqlEngine {
    pub fn new(engine: Arc<dyn StorageEngine>, txn_mgr: Arc<TxnManager>, catalog: Arc<CatalogManager>, tenants: Arc<TenantRegistry>, blob_inline_threshold: usize, replica_lsn_wait_timeout_ms: u64) -> Arc<Self> {
        Arc::new(Self {
            engine, txn_mgr, catalog, tenants, plan_cache: Cache::builder().max_capacity(8_192).build(),
            index_jobs: Arc::new(DashMap::new()), blob_inline_threshold,
            replica_lsn_wait_timeout: Duration::from_millis(replica_lsn_wait_timeout_ms),
        })
    }

    pub fn storage(&self) -> &Arc<dyn StorageEngine> { &self.engine }
    pub fn txn_manager(&self) -> &Arc<TxnManager> { &self.txn_mgr }
    pub fn catalog(&self) -> &Arc<CatalogManager> { &self.catalog }
    pub fn tenants(&self) -> &Arc<TenantRegistry> { &self.tenants }
    pub fn list_index_jobs(&self) -> Vec<IndexBuildJob> { self.index_jobs.iter().map(|e| e.value().clone()).collect() }

    /// Resumes (or rolls back on constraint failure) any unfinished `IndexState::WriteOnly` online index builds after Primary restart/failover.
    pub async fn recover_orphan_write_only_indexes(&self) -> DbResult<usize> {
        recover_orphan_write_only_indexes(
            self.engine.clone(),
            self.txn_mgr.clone(),
            self.catalog.clone(),
            self.tenants.clone(),
            self.index_jobs.clone(),
            self.blob_inline_threshold,
        )
        .await
    }

    pub async fn execute_create_index_online(&self, tenant: &TenantContext, database: &str, sql: &str, async_mode: bool) -> DbResult<ExecutionOutput> {
        self.execute_create_index_online_with_idem(tenant, database, sql, async_mode, None).await
    }

    pub async fn execute_create_index_online_with_idem(
        &self, tenant: &TenantContext, database: &str, sql: &str, async_mode: bool,
        idempotency: Option<(String, bytes::Bytes)>,
    ) -> DbResult<ExecutionOutput> {
        if self.engine.is_read_only() || tenant.is_read_only() { return Err(DbError::ReadOnly); }
        let plan = self.parse_cached(sql)?;
        let Some(sqlparser::ast::Statement::CreateIndex(ci)) = plan.parsed.statements.first().cloned() else {
            return Err(DbError::SyntaxError("expected CREATE INDEX statement".into()));
        };
        let job = start_online_create_index(
            self.engine.clone(), self.txn_mgr.clone(), self.catalog.clone(), self.tenants.clone(),
            self.index_jobs.clone(), tenant.clone(), database.to_string(), ci,
            plan.parsed.inverted_index_hint, self.blob_inline_threshold, async_mode, idempotency,
        ).await?;
        let lsn = self.engine.visible_lsn();
        if async_mode {
            Ok(ExecutionOutput {
                columns: vec![ColumnMeta { name: "job_id".into(), data_type: "VARCHAR".into() }, ColumnMeta { name: "state".into(), data_type: "VARCHAR".into() }],
                rows: vec![vec![Datum::String(job.job_id), Datum::String(job.state)]],
                rows_affected: 0, last_insert_id: None, lsn, new_database: None,
            })
        } else { Ok(ExecutionOutput::empty_ok(lsn)) }
    }

    pub fn is_create_index_sql(&self, sql: &str) -> bool {
        self.parse_cached(sql).ok().is_some_and(|p| matches!(p.parsed.statements.first(), Some(sqlparser::ast::Statement::CreateIndex(_))))
    }

    fn parse_cached(&self, sql: &str) -> DbResult<Arc<CachedPlan>> {
        if let Some(hit) = self.plan_cache.get(sql) { return Ok(hit); }
        let parsed = parse_mysql_sql(sql)?;
        let (kind, fast) = match parsed.statements.first() {
            Some(s) => (classify_statement(s), (parsed.statements.len() == 1).then(|| FastPlan::try_compile(s)).flatten()),
            None => (StatementKind::ReadOnly, None),
        };
        let plan = Arc::new(CachedPlan { parsed, kind, fast });
        self.plan_cache.insert(sql.to_string(), plan.clone());
        Ok(plan)
    }

    async fn run_plan(&self, ctx: &ExecCtx<'_>, mut tx: Option<&mut simpledb_txn::Transaction>, plan: &CachedPlan, params: &[Datum]) -> DbResult<ExecutionOutput> {
        if let Some(fp) = &plan.fast && let Some(out) = try_execute_fast_plan(ctx, tx.as_deref_mut(), fp, params).await? {
            return Ok(out);
        }
        execute_statement(ctx, tx, plan.parsed.statements[0].clone(), params).await
    }

    pub async fn execute(&self, tenant: &TenantContext, opts: QueryRequestOpts, sql: &str, params: &[Datum]) -> DbResult<ExecutionOutput> {
        self.execute_with_idem(tenant, opts, sql, params, None).await
    }

    #[allow(clippy::type_complexity)]
    pub async fn execute_with_idem(
        &self, tenant: &TenantContext, opts: QueryRequestOpts, sql: &str, params: &[Datum],
        idempotency: Option<(String, Box<dyn FnOnce(&ExecutionOutput) -> bytes::Bytes + Send>)>,
    ) -> DbResult<ExecutionOutput> {
        if let Some(min_lsn) = opts.min_lsn { self.engine.wait_for_lsn(min_lsn, self.replica_lsn_wait_timeout).await?; }
        let plan = self.parse_cached(sql)?;
        if plan.parsed.statements.is_empty() { return Ok(ExecutionOutput::empty_ok(self.engine.visible_lsn())); }
        if plan.parsed.statements.len() > 1 { return Err(DbError::SemanticError("use /v1/tx/batch to execute multiple statements in one request".into())); }
        if matches!(plan.kind, StatementKind::Write | StatementKind::Ddl) && (self.engine.is_read_only() || tenant.is_read_only()) { return Err(DbError::ReadOnly); }

        let scoped = self.txn_mgr.scoped_storage(tenant.tenant_id);
        let timeout = Duration::from_millis(tenant.quota.max_query_timeout_ms.max(100));
        let make_ctx = |snapshot_lsn, is_as_of| ExecCtx {
            engine: &self.engine, scoped: &scoped, lock_mgr: self.txn_mgr.lock_manager(), catalog: &self.catalog,
            tenants: &self.tenants, tenant, database: &opts.database, snapshot_lsn, is_as_of,
            blob_inline_threshold: self.blob_inline_threshold, inverted_index_hint: plan.parsed.inverted_index_hint,
            view_depth: 0, trigger_depth: 0,
        };

        if let Some(as_of) = opts.as_of_lsn {
            if plan.kind != StatementKind::ReadOnly { return Err(DbError::ReadOnly); }
            if as_of > self.engine.visible_lsn() { self.engine.wait_for_lsn(as_of, self.replica_lsn_wait_timeout).await?; }
            // P1-15 / INV-NEW-04: `is_as_of = true` forces historical catalog reads at `as_of`!
            let mut out = tokio::time::timeout(timeout, self.run_plan(&make_ctx(as_of, true), None, &plan, params)).await
                .map_err(|_| DbError::QueryLimitExceeded("query execution timeout exceeded".into()))??;
            out.lsn = as_of;
            return Ok(out);
        }
        if let Some(tx_id) = opts.tx_id {
            let tx_arc = self.txn_mgr.get_tx(tenant.tenant_id, tx_id).await?;
            let mut tx = tx_arc.lock().await;
            let sp = tx.savepoint();
            let ctx = make_ctx(tx.effective_read_ts(&self.engine), false);
            return match tokio::time::timeout(timeout, self.run_plan(&ctx, Some(&mut tx), &plan, params)).await {
                Ok(Ok(out)) => Ok(out),
                Ok(Err(e)) => { tx.rollback_to(sp); Err(e) }
                Err(_) => { tx.rollback_to(sp); Err(DbError::QueryLimitExceeded("query execution timeout exceeded".into())) }
            };
        }
        if matches!(plan.kind, StatementKind::ReadOnly | StatementKind::UseDatabase) {
            let snap_lsn = self.engine.visible_lsn();
            let ctx = make_ctx(snap_lsn, false);
            // Hot-path: skip Tokio timer-wheel registration for lock-free instant FastPlans (PkPointSelect, JsonSchemaValid, InvertedIndexEqLimit).
            if let Some(fp) = &plan.fast && fp.is_instant_readonly() && let Some(mut out) = try_execute_fast_plan(&ctx, None, fp, params).await? {
                out.lsn = snap_lsn;
                return Ok(out);
            }
            let mut out = tokio::time::timeout(timeout, self.run_plan(&ctx, None, &plan, params)).await
                .map_err(|_| DbError::QueryLimitExceeded("query execution timeout exceeded".into()))??;
            out.lsn = snap_lsn;
            return Ok(out);
        }

        let mut tx = EphemeralTxGuard::new(&self.txn_mgr, self.txn_mgr.begin_ephemeral(tenant, IsolationLevel::RepeatableRead, false)?);
        let exec_res = match tokio::time::timeout(timeout, self.run_plan(&make_ctx(tx.read_ts, false), Some(&mut tx), &plan, params)).await {
            Ok(r) => r,
            Err(_) => Err(DbError::QueryLimitExceeded("query execution timeout exceeded".into())),
        };
        match exec_res {
            Ok(mut out) => {
                let idem_pair = idempotency.map(|(k, f)| (k, f(&out)));
                out.lsn = tx.commit(opts.durability, idem_pair).await?;
                Ok(out)
            }
            Err(e) => { tx.rollback(); Err(e) }
        }
    }

    pub async fn execute_batch_tx(&self, tenant: &TenantContext, database: &str, isolation: IsolationLevel, durability: Durability, statements: Vec<(String, Vec<Datum>)>, idempotency_key: Option<String>) -> DbResult<(Vec<ExecutionOutput>, Lsn)> {
        self.execute_batch_tx_with_idem(
            tenant, database, isolation, durability, statements,
            idempotency_key.map(|k| (k, Box::new(|_: &[ExecutionOutput], _: Lsn| bytes::Bytes::from_static(b"{\"committed\":true}")) as Box<dyn FnOnce(&[ExecutionOutput], Lsn) -> bytes::Bytes + Send>)),
        ).await
    }

    #[allow(clippy::type_complexity)]
    pub async fn execute_batch_tx_with_idem(
        &self, tenant: &TenantContext, database: &str, isolation: IsolationLevel, durability: Durability,
        statements: Vec<(String, Vec<Datum>)>,
        idempotency: Option<(String, Box<dyn FnOnce(&[ExecutionOutput], Lsn) -> bytes::Bytes + Send>)>,
    ) -> DbResult<(Vec<ExecutionOutput>, Lsn)> {
        if self.engine.is_read_only() || tenant.is_read_only() { return Err(DbError::ReadOnly); }
        let mut tx = EphemeralTxGuard::new(&self.txn_mgr, self.txn_mgr.begin_ephemeral(tenant, isolation, false)?);
        let (snap_lsn, scoped) = (tx.read_ts, self.txn_mgr.scoped_storage(tenant.tenant_id));
        let timeout = Duration::from_millis(tenant.quota.max_query_timeout_ms.max(100));
        let (mut results, mut cur_db) = (Vec::with_capacity(statements.len()), database.to_string());

        for (sql, params) in statements {
            let plan = self.parse_cached(&sql)?;
            if plan.parsed.statements.is_empty() { results.push(ExecutionOutput::empty_ok(snap_lsn)); continue; }
            if plan.parsed.statements.len() > 1 {
                return Err(DbError::SemanticError("each statement entry in /v1/tx/batch must contain a single SQL statement".into()));
            }
            let ctx = ExecCtx {
                engine: &self.engine, scoped: &scoped, lock_mgr: self.txn_mgr.lock_manager(), catalog: &self.catalog,
                tenants: &self.tenants, tenant, database: &cur_db, snapshot_lsn: tx.effective_read_ts(&self.engine), is_as_of: false,
                blob_inline_threshold: self.blob_inline_threshold, inverted_index_hint: plan.parsed.inverted_index_hint,
                view_depth: 0, trigger_depth: 0,
            };
            let out = tokio::time::timeout(timeout, self.run_plan(&ctx, Some(&mut tx), &plan, &params)).await
                .map_err(|_| DbError::QueryLimitExceeded("query execution timeout exceeded".into()))??;
            if let Some(ndb) = &out.new_database { cur_db = ndb.clone(); }
            results.push(out);
        }
        let est_lsn = self.engine.visible_lsn().saturating_add(1);
        let idem = idempotency.map(|(k, fmt)| (k, fmt(&results, est_lsn)));
        let commit_lsn = tx.commit(durability, idem).await?;
        for r in &mut results { r.lsn = commit_lsn; }
        Ok((results, commit_lsn))
    }
}
