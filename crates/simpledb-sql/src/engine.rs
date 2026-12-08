use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use dashmap::DashMap;
use moka::sync::Cache;
use serde::{Deserialize, Serialize};
use simpledb_catalog::{CatalogManager, TenantRegistry};
use simpledb_common::{
    ColumnMeta, DEFAULT_DATABASE, Datum, DbError, DbResult, Durability, IsolationLevel, Lsn,
    Privilege, TenantContext, TenantId, TxId, now_unix_secs, short_id,
};
use simpledb_storage::StorageEngine;
use simpledb_txn::{EphemeralTxGuard, TxnManager};
use sqlparser::ast::{Expr, Statement, visit_expressions};
use crate::cbo::AutoAnalyzeTracker;
use crate::executor::{ExecCtx, ExecutionOutput, FastPlan, execute_extended_command, execute_statement, try_execute_fast_plan};
use crate::expr::{RowScope, eval_expr, ident_name, object_name_last};
use crate::online_index::{IndexBuildJob, IndexJobRegistry, recover_orphan_write_only_indexes, start_online_create_index};
use crate::parser::{ExtendedCommand, ParsedSql, StatementKind, classify_statement, parse_mysql_sql};
use crate::qos::{QueryQos, TenantMemRegistry};

const MAX_PREPARED_PER_TENANT: usize = 256;

#[derive(Debug, Clone)]
pub struct QueryRequestOpts {
    pub database: String,
    pub tx_id: Option<TxId>,
    pub durability: Durability,
    pub min_lsn: Option<Lsn>,
    pub as_of_lsn: Option<Lsn>,
    pub idempotency_key: Option<String>,
    pub timeout_ms: Option<u64>,
}

impl Default for QueryRequestOpts {
    fn default() -> Self {
        Self {
            database: DEFAULT_DATABASE.into(),
            tx_id: None,
            durability: Durability::Sync,
            min_lsn: None,
            as_of_lsn: None,
            idempotency_key: None,
            timeout_ms: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PreparedStmtInfo {
    pub stmt_id: String,
    pub database: String,
    pub param_count: usize,
    pub statement_kind: String,
    pub created_at_unix: u64,
    pub exec_count: u64,
}

struct CachedPlan {
    parsed: ParsedSql,
    kind: StatementKind,
    fast: Option<FastPlan>,
}

struct PreparedStmtEntry {
    stmt_id: String,
    database: String,
    plan: Arc<CachedPlan>,
    param_count: usize,
    created_at_unix: u64,
    exec_count: AtomicU64,
}

fn count_placeholders_in_stmt(stmt: &Statement) -> usize {
    let mut max_n = 0usize;
    let mut qmarks = 0usize;
    let _ = visit_expressions(stmt, |e| {
        if let Expr::Value(vw) = e
            && let sqlparser::ast::Value::Placeholder(p) = &vw.value
        {
            if p == "?" {
                qmarks += 1;
            } else if let Some(num) = p.strip_prefix('$').and_then(|s| s.parse::<usize>().ok()) {
                max_n = max_n.max(num);
            }
        }
        std::ops::ControlFlow::<()>::Continue(())
    });
    qmarks.max(max_n)
}

fn kind_name(k: StatementKind) -> &'static str {
    match k {
        StatementKind::ReadOnly => "read_only",
        StatementKind::Write => "write",
        StatementKind::Ddl => "ddl",
        StatementKind::TxBegin { .. } => "tx_begin",
        StatementKind::TxCommit => "tx_commit",
        StatementKind::TxRollback => "tx_rollback",
        StatementKind::UseDatabase => "use_database",
        StatementKind::Prepared => "prepared",
    }
}

pub struct SqlEngine {
    engine: Arc<dyn StorageEngine>,
    txn_mgr: Arc<TxnManager>,
    catalog: Arc<CatalogManager>,
    tenants: Arc<TenantRegistry>,
    plan_cache: Cache<String, Arc<CachedPlan>>,
    prepared: DashMap<(TenantId, String), Arc<PreparedStmtEntry>>,
    tenant_mem: Arc<TenantMemRegistry>,
    auto_analyze: Arc<AutoAnalyzeTracker>,
    index_jobs: Arc<IndexJobRegistry>,
    blob_inline_threshold: usize,
    replica_lsn_wait_timeout: Duration,
}

impl SqlEngine {
    pub fn new(
        engine: Arc<dyn StorageEngine>,
        txn_mgr: Arc<TxnManager>,
        catalog: Arc<CatalogManager>,
        tenants: Arc<TenantRegistry>,
        blob_inline_threshold: usize,
        replica_lsn_wait_timeout_ms: u64,
    ) -> Arc<Self> {
        Arc::new(Self {
            engine,
            txn_mgr,
            catalog,
            tenants,
            plan_cache: Cache::builder().max_capacity(8_192).build(),
            prepared: DashMap::new(),
            tenant_mem: TenantMemRegistry::new(),
            auto_analyze: AutoAnalyzeTracker::new(),
            index_jobs: Arc::new(DashMap::new()),
            blob_inline_threshold,
            replica_lsn_wait_timeout: Duration::from_millis(replica_lsn_wait_timeout_ms),
        })
    }

    pub fn storage(&self) -> &Arc<dyn StorageEngine> { &self.engine }
    pub fn txn_manager(&self) -> &Arc<TxnManager> { &self.txn_mgr }
    pub fn catalog(&self) -> &Arc<CatalogManager> { &self.catalog }
    pub fn tenants(&self) -> &Arc<TenantRegistry> { &self.tenants }
    pub fn auto_analyze(&self) -> &Arc<AutoAnalyzeTracker> { &self.auto_analyze }
    pub fn tenant_memory_in_use(&self, tid: TenantId) -> u64 { self.tenant_mem.in_use_bytes(tid) }
    pub fn remove_tenant_state(&self, tid: TenantId) {
        self.tenant_mem.remove_tenant(tid);
        self.prepared.retain(|(t, _), _| *t != tid);
    }
    pub fn list_index_jobs(&self) -> Vec<IndexBuildJob> { self.index_jobs.iter().map(|e| e.value().clone()).collect() }

    pub async fn recover_orphan_write_only_indexes(&self) -> DbResult<usize> {
        recover_orphan_write_only_indexes(self.engine.clone(), self.txn_mgr.clone(), self.catalog.clone(), self.tenants.clone(), self.index_jobs.clone(), self.blob_inline_threshold).await
    }

    pub fn prepare_statement(&self, tenant: &TenantContext, database: &str, name: Option<String>, sql: &str) -> DbResult<PreparedStmtInfo> {
        let plan = self.parse_cached(sql)?;
        if plan.parsed.extended.is_none() && plan.parsed.statements.len() != 1 {
            return Err(DbError::SemanticError("PREPARE expects a single SQL statement".into()));
        }
        let stmt_id = name.filter(|s| !s.trim().is_empty()).unwrap_or_else(|| short_id("ps_", 12));
        let key_name = stmt_id.to_ascii_lowercase();
        let tenant_count = self.prepared.iter().filter(|e| e.key().0 == tenant.tenant_id).count();
        if tenant_count >= MAX_PREPARED_PER_TENANT && !self.prepared.contains_key(&(tenant.tenant_id, key_name.clone())) {
            return Err(DbError::QueryLimitExceeded(format!("tenant '{}' exceeded max prepared statements ({MAX_PREPARED_PER_TENANT})", tenant.tenant_slug)));
        }
        let param_count = plan.parsed.statements.first().map_or(0, count_placeholders_in_stmt);
        let now = now_unix_secs();
        let entry = Arc::new(PreparedStmtEntry {
            stmt_id: stmt_id.clone(),
            database: database.to_string(),
            plan: plan.clone(),
            param_count,
            created_at_unix: now,
            exec_count: AtomicU64::new(0),
        });
        self.prepared.insert((tenant.tenant_id, key_name), entry);
        Ok(PreparedStmtInfo {
            stmt_id,
            database: database.to_string(),
            param_count,
            statement_kind: kind_name(plan.kind).into(),
            created_at_unix: now,
            exec_count: 0,
        })
    }

    pub fn deallocate_prepared(&self, tenant: &TenantContext, stmt_id: &str) -> DbResult<bool> {
        Ok(self.prepared.remove(&(tenant.tenant_id, stmt_id.to_ascii_lowercase())).is_some())
    }

    pub fn get_prepared_kind(&self, tenant_id: TenantId, stmt_id: &str) -> Option<StatementKind> {
        self.prepared.get(&(tenant_id, stmt_id.to_ascii_lowercase())).map(|e| e.value().plan.kind)
    }

    pub fn list_prepared_statements(&self, tenant_id: TenantId) -> Vec<PreparedStmtInfo> {
        self.prepared
            .iter()
            .filter(|e| e.key().0 == tenant_id)
            .map(|e| {
                let v = e.value();
                PreparedStmtInfo {
                    stmt_id: v.stmt_id.clone(),
                    database: v.database.clone(),
                    param_count: v.param_count,
                    statement_kind: kind_name(v.plan.kind).into(),
                    created_at_unix: v.created_at_unix,
                    exec_count: v.exec_count.load(Ordering::Relaxed),
                }
            })
            .collect()
    }

    pub async fn execute_prepared(&self, tenant: &TenantContext, mut opts: QueryRequestOpts, stmt_id: &str, params: &[Datum]) -> DbResult<ExecutionOutput> {
        let entry = self.prepared.get(&(tenant.tenant_id, stmt_id.to_ascii_lowercase()))
            .map(|e| e.value().clone())
            .ok_or_else(|| DbError::SemanticError(format!("prepared statement '{stmt_id}' does not exist")))?;
        entry.exec_count.fetch_add(1, Ordering::Relaxed);
        if opts.database.is_empty() { opts.database = entry.database.clone(); }
        self.execute_plan_with_idem(tenant, opts, entry.plan.clone(), params, None).await
    }

    pub async fn execute_create_index_online(&self, tenant: &TenantContext, database: &str, sql: &str, async_mode: bool) -> DbResult<ExecutionOutput> {
        self.execute_create_index_online_with_idem(tenant, database, sql, async_mode, None).await
    }

    pub async fn execute_create_index_online_with_idem(&self, tenant: &TenantContext, database: &str, sql: &str, async_mode: bool, idempotency: Option<(String, bytes::Bytes)>) -> DbResult<ExecutionOutput> {
        if self.engine.is_read_only() || tenant.is_read_only() { return Err(DbError::ReadOnly); }
        let plan = self.parse_cached(sql)?;
        let Some(Statement::CreateIndex(ci)) = plan.parsed.statements.first().cloned() else { return Err(DbError::SyntaxError("expected CREATE INDEX statement".into())); };
        let tname = object_name_last(&ci.table_name);
        tenant.check_privilege(database, Some(&tname), Privilege::Ddl)?;
        let job = start_online_create_index(self.engine.clone(), self.txn_mgr.clone(), self.catalog.clone(), self.tenants.clone(), self.index_jobs.clone(), tenant.clone(), database.to_string(), ci, plan.parsed.inverted_index_hint, self.blob_inline_threshold, async_mode, idempotency).await?;
        let lsn = self.engine.visible_lsn();
        if async_mode {
            Ok(ExecutionOutput { columns: vec![ColumnMeta { name: "job_id".into(), data_type: "VARCHAR".into() }, ColumnMeta { name: "state".into(), data_type: "VARCHAR".into() }], rows: vec![vec![Datum::String(job.job_id), Datum::String(job.state)]], rows_affected: 0, last_insert_id: None, lsn, new_database: None })
        } else { Ok(ExecutionOutput::empty_ok(lsn)) }
    }

    pub fn is_create_index_sql(&self, sql: &str) -> bool {
        self.parse_cached(sql).ok().is_some_and(|p| matches!(p.parsed.statements.first(), Some(Statement::CreateIndex(_))))
    }

    fn parse_cached(&self, sql: &str) -> DbResult<Arc<CachedPlan>> {
        if let Some(hit) = self.plan_cache.get(sql) { return Ok(hit); }
        let parsed = parse_mysql_sql(sql)?;
        let (kind, fast) = if let Some(ext) = &parsed.extended {
            let k = match ext {
                ExtendedCommand::RenameIndex { .. } => StatementKind::Ddl,
                _ => StatementKind::ReadOnly,
            };
            (k, None)
        } else {
            match parsed.statements.first() {
                Some(s) => (classify_statement(s), (parsed.statements.len() == 1).then(|| FastPlan::try_compile(s)).flatten()),
                None => (StatementKind::ReadOnly, None),
            }
        };
        let plan = Arc::new(CachedPlan { parsed, kind, fast });
        self.plan_cache.insert(sql.to_string(), plan.clone());
        Ok(plan)
    }

    fn effective_timeout(&self, tenant: &TenantContext, opts: &QueryRequestOpts, plan: &CachedPlan) -> Duration {
        let mut ms = tenant.quota.max_query_timeout_ms.max(1);
        if let Some(req_ms) = opts.timeout_ms && req_ms > 0 { ms = ms.min(req_ms); }
        if let Some(hint_ms) = plan.parsed.max_execution_time_ms && hint_ms > 0 { ms = ms.min(hint_ms); }
        Duration::from_millis(ms.max(1))
    }

    async fn run_plan(&self, ctx: &ExecCtx<'_>, mut tx: Option<&mut simpledb_txn::Transaction>, plan: &CachedPlan, params: &[Datum]) -> DbResult<ExecutionOutput> {
        if let Some(ext) = &plan.parsed.extended {
            return execute_extended_command(ctx, tx, ext.clone()).await;
        }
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
        &self,
        tenant: &TenantContext,
        opts: QueryRequestOpts,
        sql: &str,
        params: &[Datum],
        idempotency: Option<(String, Box<dyn FnOnce(&ExecutionOutput) -> bytes::Bytes + Send>)>,
    ) -> DbResult<ExecutionOutput> {
        let plan = self.parse_cached(sql)?;
        // Handle SQL-level PREPARE / EXECUTE / DEALLOCATE at engine level
        if let Some(stmt) = plan.parsed.statements.first() {
            match stmt {
                Statement::Prepare { name, statement, .. } => {
                    let pname = ident_name(name);
                    let inner_sql = statement.to_string();
                    let _ = self.prepare_statement(tenant, &opts.database, Some(pname), &inner_sql)?;
                    return Ok(ExecutionOutput::empty_ok(self.engine.visible_lsn()));
                }
                Statement::Deallocate { name, .. } => {
                    let pname = ident_name(name);
                    if !self.deallocate_prepared(tenant, &pname)? {
                        return Err(DbError::SemanticError(format!("prepared statement '{pname}' does not exist")));
                    }
                    return Ok(ExecutionOutput::empty_ok(self.engine.visible_lsn()));
                }
                Statement::Execute { name, parameters, using, .. } => {
                    let pname = name.as_ref().map(object_name_last).ok_or_else(|| DbError::SyntaxError("EXECUTE missing statement name".into()))?;
                    let mut bound = Vec::new();
                    let empty = RowScope::default();
                    for p in parameters { bound.push(eval_expr(p, &[], &empty)?); }
                    for u in using { bound.push(eval_expr(&u.expr, &[], &empty)?); }
                    if bound.is_empty() && !params.is_empty() { bound.extend_from_slice(params); }
                    let entry = self.prepared.get(&(tenant.tenant_id, pname.to_ascii_lowercase()))
                        .map(|e| e.value().clone())
                        .ok_or_else(|| DbError::SemanticError(format!("prepared statement '{pname}' does not exist")))?;
                    entry.exec_count.fetch_add(1, Ordering::Relaxed);
                    return Box::pin(self.execute_plan_with_idem(tenant, opts, entry.plan.clone(), &bound, idempotency)).await;
                }
                _ => {}
            }
        }
        self.execute_plan_with_idem(tenant, opts, plan, params, idempotency).await
    }

    #[allow(clippy::type_complexity)]
    async fn execute_plan_with_idem(
        &self,
        tenant: &TenantContext,
        opts: QueryRequestOpts,
        plan: Arc<CachedPlan>,
        params: &[Datum],
        idempotency: Option<(String, Box<dyn FnOnce(&ExecutionOutput) -> bytes::Bytes + Send>)>,
    ) -> DbResult<ExecutionOutput> {
        if let Some(min_lsn) = opts.min_lsn { self.engine.wait_for_lsn(min_lsn, self.replica_lsn_wait_timeout).await?; }
        if plan.parsed.extended.is_none() && plan.parsed.statements.is_empty() {
            return Ok(ExecutionOutput::empty_ok(self.engine.visible_lsn()));
        }
        if plan.parsed.statements.len() > 1 {
            return Err(DbError::SemanticError("use /v1/tx/batch to execute multiple statements in one request".into()));
        }
        if matches!(plan.kind, StatementKind::Write | StatementKind::Ddl) && (self.engine.is_read_only() || tenant.is_read_only()) {
            return Err(DbError::ReadOnly);
        }
        let scoped = self.txn_mgr.scoped_storage(tenant.tenant_id);
        let timeout = self.effective_timeout(tenant, &opts, &plan);
        let qos = QueryQos::new(tenant, timeout, self.tenant_mem.counter_for(tenant.tenant_id));
        let make_ctx = |snapshot_lsn, is_as_of| ExecCtx {
            engine: &self.engine, scoped: &scoped, lock_mgr: self.txn_mgr.lock_manager(), catalog: &self.catalog,
            tenants: &self.tenants, tenant, database: &opts.database, snapshot_lsn, is_as_of,
            blob_inline_threshold: self.blob_inline_threshold, inverted_index_hint: plan.parsed.inverted_index_hint,
            view_depth: 0, trigger_depth: 0, qos: &qos, auto_analyze: Some(&self.auto_analyze),
        };
        let to_err = || DbError::QueryLimitExceeded("query execution timeout exceeded".into());
        if let Some(as_of) = opts.as_of_lsn {
            if plan.kind != StatementKind::ReadOnly { return Err(DbError::ReadOnly); }
            if as_of > self.engine.visible_lsn() { self.engine.wait_for_lsn(as_of, self.replica_lsn_wait_timeout).await?; }
            let mut out = tokio::time::timeout(timeout, self.run_plan(&make_ctx(as_of, true), None, &plan, params)).await.map_err(|_| to_err())??;
            self.engine.ensure_external_read_durable(as_of).await?; out.lsn = as_of; return Ok(out);
        }
        if let Some(tx_id) = opts.tx_id {
            let tx_arc = self.txn_mgr.get_tx(tenant.tenant_id, tx_id).await?;
            let mut tx = tx_arc.lock().await;
            let (tx_ro, sp, eff_ts) = (tx.read_only, tx.savepoint(), tx.effective_read_ts(&self.engine));
            let res = match tokio::time::timeout(timeout, self.run_plan(&make_ctx(eff_ts, false), Some(&mut tx), &plan, params)).await {
                Ok(Ok(out)) => Ok(out),
                Ok(Err(e)) => { tx.rollback_to(sp); Err(e) }
                Err(_) => { tx.rollback_to(sp); Err(to_err()) }
            };
            let durable_target = if tx_ro { eff_ts } else { eff_ts.max(self.engine.visible_lsn()) };
            drop(tx);
            if res.is_ok() { self.engine.ensure_external_read_durable(durable_target).await?; }
            return res;
        }
        if matches!(plan.kind, StatementKind::ReadOnly | StatementKind::UseDatabase) {
            let snap_lsn = self.engine.visible_lsn();
            let ctx = make_ctx(snap_lsn, false);
            if let Some(fp) = &plan.fast && fp.is_instant_readonly() && let Some(mut out) = try_execute_fast_plan(&ctx, None, fp, params).await? {
                self.engine.ensure_external_read_durable(snap_lsn).await?; out.lsn = snap_lsn; return Ok(out);
            }
            let mut out = tokio::time::timeout(timeout, self.run_plan(&ctx, None, &plan, params)).await.map_err(|_| to_err())??;
            self.engine.ensure_external_read_durable(snap_lsn).await?; out.lsn = snap_lsn; return Ok(out);
        }
        let mut tx = EphemeralTxGuard::new(&self.txn_mgr, self.txn_mgr.begin_ephemeral(tenant, IsolationLevel::RepeatableRead, false)?);
        match tokio::time::timeout(timeout, self.run_plan(&make_ctx(tx.read_ts, false), Some(&mut tx), &plan, params)).await.unwrap_or_else(|_| Err(to_err())) {
            Ok(mut out) => { let idem = idempotency.map(|(k, f)| (k, f(&out))); out.lsn = tx.commit(opts.durability, idem).await?; Ok(out) }
            Err(e) => { tx.rollback(); Err(e) }
        }
    }

    pub async fn execute_batch_tx(&self, tenant: &TenantContext, database: &str, isolation: IsolationLevel, durability: Durability, statements: Vec<(String, Vec<Datum>)>, idempotency_key: Option<String>) -> DbResult<(Vec<ExecutionOutput>, Lsn)> {
        self.execute_batch_tx_with_idem(tenant, database, isolation, durability, statements, idempotency_key.map(|k| (k, Box::new(|_: &[ExecutionOutput], _: Lsn| bytes::Bytes::from_static(b"{\"committed\":true}")) as _))).await
    }

    #[allow(clippy::type_complexity)]
    pub async fn execute_batch_tx_with_idem(
        &self,
        tenant: &TenantContext,
        database: &str,
        isolation: IsolationLevel,
        durability: Durability,
        statements: Vec<(String, Vec<Datum>)>,
        idempotency: Option<(String, Box<dyn FnOnce(&[ExecutionOutput], Lsn) -> bytes::Bytes + Send>)>,
    ) -> DbResult<(Vec<ExecutionOutput>, Lsn)> {
        if self.engine.is_read_only() || tenant.is_read_only() { return Err(DbError::ReadOnly); }
        let mut tx = EphemeralTxGuard::new(&self.txn_mgr, self.txn_mgr.begin_ephemeral(tenant, isolation, false)?);
        let (snap_lsn, scoped) = (tx.read_ts, self.txn_mgr.scoped_storage(tenant.tenant_id));
        let (mut results, mut cur_db) = (Vec::with_capacity(statements.len()), database.to_string());
        for (sql, params) in statements {
            let plan = self.parse_cached(&sql)?;
            if plan.parsed.extended.is_none() && plan.parsed.statements.is_empty() { results.push(ExecutionOutput::empty_ok(snap_lsn)); continue; }
            if plan.parsed.statements.len() > 1 { return Err(DbError::SemanticError("each statement entry in /v1/tx/batch must contain a single SQL statement".into())); }
            let timeout = Duration::from_millis(plan.parsed.max_execution_time_ms.filter(|&m| m > 0).map_or(tenant.quota.max_query_timeout_ms.max(1), |m| m.min(tenant.quota.max_query_timeout_ms.max(1))));
            let qos = QueryQos::new(tenant, timeout, self.tenant_mem.counter_for(tenant.tenant_id));
            let ctx = ExecCtx {
                engine: &self.engine, scoped: &scoped, lock_mgr: self.txn_mgr.lock_manager(), catalog: &self.catalog,
                tenants: &self.tenants, tenant, database: &cur_db, snapshot_lsn: tx.effective_read_ts(&self.engine), is_as_of: false,
                blob_inline_threshold: self.blob_inline_threshold, inverted_index_hint: plan.parsed.inverted_index_hint,
                view_depth: 0, trigger_depth: 0, qos: &qos, auto_analyze: Some(&self.auto_analyze),
            };
            let out = tokio::time::timeout(timeout, self.run_plan(&ctx, Some(&mut tx), &plan, &params)).await.map_err(|_| DbError::QueryLimitExceeded("query execution timeout exceeded".into()))??;
            if let Some(ndb) = &out.new_database { cur_db = ndb.clone(); }
            results.push(out);
        }
        let idem = idempotency.map(|(k, fmt)| (k, fmt(&results, self.engine.visible_lsn().saturating_add(1))));
        let commit_lsn = tx.commit(durability, idem).await?;
        for r in &mut results { r.lsn = commit_lsn; }
        Ok((results, commit_lsn))
    }
}
