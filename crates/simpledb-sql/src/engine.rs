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
use crate::executor::{ExecCtx, ExecutionOutput, FastPlan, FastVal, execute_extended_command, execute_statement, resolve_db_and_table, try_execute_fast_plan};
use crate::expr::{RowScope, bind_params_in_expr, eval_expr, ident_name, object_name_last};
use crate::online_index::{IndexBuildJob, IndexJobRegistry, recover_orphan_write_only_indexes, start_online_create_index};
use crate::parser::{ExtendedCommand, ParsedSql, StatementKind, classify_statement, parse_mysql_sql};
use crate::qos::{QueryQos, TenantMemRegistry};

const MAX_PREPARED_PER_TENANT: usize = 256;

#[derive(Debug, Clone)]
pub struct QueryRequestOpts {
    pub database: String,
    pub tx_id: Option<TxId>,
    pub session_id: Option<uuid::Uuid>,
    pub durability: Durability,
    pub min_lsn: Option<Lsn>,
    pub as_of_lsn: Option<Lsn>,
    pub idempotency_key: Option<String>,
    pub timeout_ms: Option<u64>,
    pub require_read_only: bool,
}

impl Default for QueryRequestOpts {
    fn default() -> Self {
        Self {
            database: DEFAULT_DATABASE.into(),
            session_id: None,
            tx_id: None,
            durability: Durability::Sync,
            min_lsn: None,
            as_of_lsn: None,
            idempotency_key: None,
            timeout_ms: None,
            require_read_only: false,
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

pub struct PreparedStmtEntry {
    stmt_id: String,
    database: String,
    sql: String,
    plan: Arc<CachedPlan>,
    param_count: usize,
    created_at_unix: u64,
    exec_count: AtomicU64,
}
impl PreparedStmtEntry {
    pub fn kind(&self) -> StatementKind { self.plan.kind }
    pub fn database(&self) -> &str { &self.database }
    pub fn stmt_id(&self) -> &str { &self.stmt_id }
    pub fn sql(&self) -> &str { &self.sql }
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
    pub sessions: Arc<crate::session::Sessions>,
    engine: Arc<dyn StorageEngine>,
    txn_mgr: Arc<TxnManager>,
    catalog: Arc<CatalogManager>,
    tenants: Arc<TenantRegistry>,
    plan_cache: Cache<String, Arc<CachedPlan>>,
    prepared: DashMap<(TenantId, String, String), Arc<PreparedStmtEntry>>,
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
        let auto_analyze = AutoAnalyzeTracker::new_with_gates(&txn_mgr, &tenants);
        Arc::new(Self {
            sessions: Default::default(),
            engine,
            txn_mgr,
            catalog,
            tenants,
            plan_cache: Cache::builder().max_capacity(8_192).build(),
            prepared: DashMap::new(),
            tenant_mem: TenantMemRegistry::new(),
            auto_analyze,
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
    pub fn tenant_mem_counter(&self, tid: TenantId) -> Arc<AtomicU64> { self.tenant_mem.counter_for(tid) }
    pub fn remove_tenant_state(&self, tid: TenantId) {
        self.tenant_mem.remove_tenant(tid);
        self.prepared.retain(|(t, _, _), _| *t != tid);
        self.catalog.invalidate_tenant_caches(tid);
        self.auto_analyze.remove_tenant(tid);
        self.txn_mgr.remove_tenant(tid);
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
        let pkey = (tenant.tenant_id, tenant.principal.clone(), stmt_id.to_ascii_lowercase());
        let tenant_count = self.prepared.iter().filter(|e| e.key().0 == tenant.tenant_id).count();
        if tenant_count >= MAX_PREPARED_PER_TENANT && !self.prepared.contains_key(&pkey) {
            return Err(DbError::QueryLimitExceeded(format!("tenant '{}' exceeded max prepared statements ({MAX_PREPARED_PER_TENANT})", tenant.tenant_slug)));
        }
        let param_count = plan.parsed.statements.first().map_or(0, count_placeholders_in_stmt);
        let now = now_unix_secs();
        let entry = Arc::new(PreparedStmtEntry {
            stmt_id: stmt_id.clone(),
            database: database.to_string(),
            sql: sql.to_string(),
            plan: plan.clone(),
            param_count,
            created_at_unix: now,
            exec_count: AtomicU64::new(0),
        });
        self.prepared.insert(pkey, entry);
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
        Ok(self.prepared.remove(&(tenant.tenant_id, tenant.principal.clone(), stmt_id.to_ascii_lowercase())).is_some())
    }

    pub fn get_prepared_entry(&self, tenant: &TenantContext, stmt_id: &str) -> DbResult<Arc<PreparedStmtEntry>> {
        self.prepared
            .get(&(tenant.tenant_id, tenant.principal.clone(), stmt_id.to_ascii_lowercase()))
            .map(|e| e.value().clone())
            .ok_or_else(|| DbError::SemanticError(format!("prepared statement '{stmt_id}' does not exist")))
    }

    pub fn get_prepared_kind(&self, tenant: &TenantContext, stmt_id: &str) -> Option<StatementKind> {
        self.prepared.get(&(tenant.tenant_id, tenant.principal.clone(), stmt_id.to_ascii_lowercase())).map(|e| e.value().plan.kind)
    }

    /// Resolve effective `StatementKind` for SQL text, looking through `EXECUTE <name>` to the inner prepared statement's kind.
    pub fn resolve_sql_exec_kind(&self, tenant: &TenantContext, sql: &str) -> StatementKind {
        let base = crate::parser::classify_sql(sql);
        if base != StatementKind::Prepared { return base; }
        let Ok(plan) = self.parse_cached(sql) else { return StatementKind::Write; };
        let mut local_prep: std::collections::HashMap<String, StatementKind> = std::collections::HashMap::new();
        let mut worst = StatementKind::ReadOnly;
        for stmt in &plan.parsed.statements {
            match stmt {
                Statement::Prepare { name, statement, .. } => {
                    local_prep.insert(name.value.to_ascii_lowercase(), crate::parser::classify_statement(statement));
                }
                Statement::Deallocate { name, .. } => {
                    local_prep.remove(&name.value.to_ascii_lowercase());
                }
                Statement::Execute { name: Some(n), .. } => {
                    let key = object_name_last(n).to_ascii_lowercase();
                    let eff = local_prep.get(&key).copied().or_else(|| self.get_prepared_kind(tenant, &key)).unwrap_or(StatementKind::Write);
                    if eff == StatementKind::Ddl { return StatementKind::Ddl; }
                    if eff == StatementKind::Write { worst = StatementKind::Write; }
                }
                other => {
                    let k = crate::parser::classify_statement(other);
                    if k == StatementKind::Ddl { return StatementKind::Ddl; }
                    if k == StatementKind::Write { worst = StatementKind::Write; }
                }
            }
        }
        if worst == StatementKind::ReadOnly { base } else { worst }
    }

    /// Resolve whether a batch of SQL queries executes any Write or DDL statement, tracking
    /// `PREPARE` / `DEALLOCATE` statements declared earlier in the same batch.
    pub fn resolve_batch_has_write(&self, tenant: &TenantContext, sqls: &[&str]) -> bool {
        let mut local_prep: std::collections::HashMap<String, StatementKind> = std::collections::HashMap::new();
        for &sql in sqls {
            let base = crate::parser::classify_sql(sql);
            match base {
                StatementKind::Write | StatementKind::Ddl => return true,
                StatementKind::Prepared => {
                    let Ok(plan) = self.parse_cached(sql) else { return true; };
                    for stmt in &plan.parsed.statements {
                        match stmt {
                            Statement::Prepare { name, statement, .. } => {
                                local_prep.insert(name.value.to_ascii_lowercase(), crate::parser::classify_statement(statement));
                            }
                            Statement::Deallocate { name, .. } => {
                                local_prep.remove(&name.value.to_ascii_lowercase());
                            }
                            Statement::Execute { name: Some(n), .. } => {
                                let key = object_name_last(n).to_ascii_lowercase();
                                let eff = local_prep.get(&key).copied().or_else(|| self.get_prepared_kind(tenant, &key));
                                if !matches!(eff, Some(StatementKind::ReadOnly)) {
                                    return true;
                                }
                            }
                            other => {
                                if matches!(crate::parser::classify_statement(other), StatementKind::Write | StatementKind::Ddl) {
                                    return true;
                                }
                            }
                        }
                    }
                }
                _ => {}
            }
        }
        false
    }

    pub fn list_prepared_statements(&self, tenant: &TenantContext) -> Vec<PreparedStmtInfo> {
        self.prepared
            .iter()
            .filter(|e| e.key().0 == tenant.tenant_id && e.key().1 == tenant.principal)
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

    pub async fn execute_prepared(&self, tenant: &TenantContext, opts: QueryRequestOpts, stmt_id: &str, params: &[Datum]) -> DbResult<ExecutionOutput> {
        let entry = self.get_prepared_entry(tenant, stmt_id)?;
        self.execute_prepared_entry_with_idem(tenant, opts, entry, params, None).await
    }

    #[allow(clippy::type_complexity)]
    pub async fn execute_prepared_entry_with_idem(
        &self,
        tenant: &TenantContext,
        mut opts: QueryRequestOpts,
        entry: Arc<PreparedStmtEntry>,
        params: &[Datum],
        idempotency: Option<(String, Box<dyn FnOnce(&ExecutionOutput) -> bytes::Bytes + Send>)>,
    ) -> DbResult<ExecutionOutput> {
        entry.exec_count.fetch_add(1, Ordering::Relaxed);
        opts.database = entry.database.clone();
        self.execute_plan_with_idem(tenant, opts, entry.plan.clone(), params, idempotency).await
    }

    pub async fn execute_create_index_online(&self, tenant: &TenantContext, database: &str, sql: &str, async_mode: bool) -> DbResult<ExecutionOutput> {
        self.execute_create_index_online_with_idem(tenant, database, sql, async_mode, None).await
    }

    #[allow(clippy::type_complexity)]
    pub async fn execute_create_index_online_with_idem(
        &self,
        tenant: &TenantContext,
        database: &str,
        sql: &str,
        async_mode: bool,
        idempotency: Option<(String, Box<dyn FnOnce(&ExecutionOutput) -> bytes::Bytes + Send>)>,
    ) -> DbResult<ExecutionOutput> {
        if self.engine.is_read_only() || tenant.is_read_only() { return Err(DbError::ReadOnly); }
        let plan = self.parse_cached(sql)?;
        if plan.parsed.statements.len() != 1 {
            return Err(DbError::SemanticError("use /v1/tx/batch to execute multiple statements in one request".into()));
        }
        let Some(Statement::CreateIndex(ci)) = plan.parsed.statements.first().cloned() else { return Err(DbError::SyntaxError("expected CREATE INDEX statement".into())); };
        let (eff_db, tname) = resolve_db_and_table(database, &ci.table_name)?;
        tenant.check_privilege(&eff_db, Some(&tname), Privilege::Ddl)?;
        let mk_out = |job: &IndexBuildJob, lsn: Lsn| -> ExecutionOutput {
            let mut out = if async_mode {
                ExecutionOutput { columns: vec![ColumnMeta { name: "job_id".into(), data_type: "VARCHAR".into() }, ColumnMeta { name: "state".into(), data_type: "VARCHAR".into() }], rows: vec![vec![Datum::String(job.job_id.clone()), Datum::String(job.state.clone())]], rows_affected: 0, last_insert_id: None, lsn, new_database: None, executed_ddl: true }
            } else { ExecutionOutput::empty_ok(lsn) };
            out.executed_ddl = true;
            out
        };
        let mapped_idem: Option<(String, Box<dyn FnOnce(&IndexBuildJob, Lsn) -> bytes::Bytes + Send>)> = idempotency.map(|(k, fmt)| {
            let f: Box<dyn FnOnce(&IndexBuildJob, Lsn) -> bytes::Bytes + Send> = Box::new(move |job, lsn| {
                let mut out = if async_mode {
                    ExecutionOutput { columns: vec![ColumnMeta { name: "job_id".into(), data_type: "VARCHAR".into() }, ColumnMeta { name: "state".into(), data_type: "VARCHAR".into() }], rows: vec![vec![Datum::String(job.job_id.clone()), Datum::String(job.state.clone())]], rows_affected: 0, last_insert_id: None, lsn, new_database: None, executed_ddl: true }
                } else { ExecutionOutput::empty_ok(lsn) };
                out.executed_ddl = true;
                fmt(&out)
            });
            (k, f)
        });
        let job = start_online_create_index(self.engine.clone(), self.txn_mgr.clone(), self.catalog.clone(), self.tenants.clone(), self.index_jobs.clone(), tenant.clone(), eff_db.into_owned(), ci, plan.parsed.inverted_index_hint, self.blob_inline_threshold, async_mode, mapped_idem).await?;
        Ok(mk_out(&job, self.engine.visible_lsn()))
    }

    pub fn is_create_index_sql(&self, sql: &str) -> bool {
        self.parse_cached(sql).ok().is_some_and(|p| p.parsed.statements.len() == 1 && matches!(p.parsed.statements.first(), Some(Statement::CreateIndex(_))))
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

    // Ad-hoc point queries otherwise construct a plan (including its schema
    // cache) for every distinct key. Only reuse a plan if the parser confirms
    // the new placeholder is the lookup value, and there are no other binds.
    fn integer_point_plan(&self, sql: &str) -> Option<(Arc<CachedPlan>, Datum)> {
        let sql = sql.trim_ascii_end();
        let prefix = sql.trim_end_matches(|c: char| c.is_ascii_digit());
        if prefix.len() == sql.len() || !prefix.trim_ascii_end().ends_with('=')
            || prefix.contains(['?', '$', ':', '@', ';', '#', '/']) || prefix.contains("--")
        {
            return None;
        }
        let value = sql[prefix.len()..].parse::<i64>().ok()?;
        let plan = self.parse_cached(&format!("{prefix}?")).ok()?;
        match plan.fast.as_ref()? {
            FastPlan::PkPointSelect { pk_val: FastVal::Param(0), .. }
            | FastPlan::PkPointUpdate { pk_val: FastVal::Param(0), .. }
            | FastPlan::PkPointDelete { pk_val: FastVal::Param(0), .. } => Some((plan, Datum::Int64(value))),
            _ => None,
        }
    }

    // Only unquoted, nonnegative integer comparison operands can be replaced
    // without changing the type or the projected expression's column name.
    // Use the parsed WHERE tree as the authority for every placeholder.
    fn integer_filter_plan(&self, sql: &str) -> Option<(Arc<CachedPlan>, Vec<Datum>)> {
        use sqlparser::ast::{BinaryOperator, SetExpr, Value};

        fn comparisons(expr: &Expr) -> Option<usize> {
            let Expr::BinaryOp { left, op, right } = expr else { return None; };
            match op {
                BinaryOperator::And => Some(comparisons(left)? + comparisons(right)?),
                BinaryOperator::Eq | BinaryOperator::Gt | BinaryOperator::GtEq
                | BinaryOperator::Lt | BinaryOperator::LtEq
                    if matches!(&**left, Expr::Identifier(_))
                    && matches!(&**right, Expr::Value(v) if matches!(&v.value, Value::Placeholder(s) if s == "?")) => Some(1),
                _ => None,
            }
        }

        let sql = sql.trim_ascii();
        if sql.len() > 4096 || !sql.get(..7)?.eq_ignore_ascii_case("SELECT ")
            || !sql.bytes().all(|b| b.is_ascii_alphanumeric() || b.is_ascii_whitespace()
                || matches!(b, b'_' | b'.' | b',' | b'*' | b'=' | b'<' | b'>'))
        {
            return None;
        }
        let mut rest = sql;
        let mut template = String::new();
        let mut values = Vec::new();
        while let Some(i) = rest.find(['=', '<', '>']) {
            let mut operand = &rest[i+1..];
            if rest.as_bytes()[i] != b'=' {
                operand = operand.strip_prefix('=').unwrap_or(operand);
            }
            operand = operand.trim_ascii_start();
            let tail = operand.trim_start_matches(|c: char| c.is_ascii_digit());
            let num = &operand[..operand.len() - tail.len()];
            if values.len() == 8 || num.is_empty() || (num.len() > 1 && num.starts_with('0'))
                || tail.as_bytes().first().is_some_and(|c| !c.is_ascii_whitespace())
            {
                return None;
            }
            values.push(Datum::Int64(num.parse().ok()?));
            template.push_str(&rest[..rest.len() - operand.len()]);
            template.push('?');
            rest = tail;
        }
        if values.is_empty() { return None; }
        template.push_str(rest);
        let plan = self.parse_cached(&template).ok()?;
        let [Statement::Query(query)] = plan.parsed.statements.as_slice() else { return None; };
        let SetExpr::Select(select) = &*query.body else { return None; };
        if plan.fast.is_some() || comparisons(select.selection.as_ref()?)? != values.len() {
            return None;
        }
        Some((plan, values))
    }

    fn effective_timeout(&self, tenant: &TenantContext, opts: &QueryRequestOpts, plan: &CachedPlan) -> Duration {
        let mut ms = tenant.quota.max_query_timeout_ms.max(1);
        if let Some(req_ms) = opts.timeout_ms && req_ms > 0 { ms = ms.min(req_ms); }
        if let Some(hint_ms) = plan.parsed.max_execution_time_ms && hint_ms > 0 { ms = ms.min(hint_ms); }
        Duration::from_millis(ms.max(1))
    }

    async fn run_plan(&self, ctx: &ExecCtx<'_>, mut tx: Option<&mut simpledb_txn::Transaction>, plan: &CachedPlan, params: &[Datum]) -> DbResult<ExecutionOutput> {
        crate::qos::STATEMENT_MICROS.scope(ctx.qos.statement_micros, Box::pin(async {
            if let Some(ext) = &plan.parsed.extended {
                return Box::pin(execute_extended_command(ctx, tx, ext.clone())).await;
            }
            if let Some(fp) = &plan.fast && let Some(out) = Box::pin(try_execute_fast_plan(ctx, tx.as_deref_mut(), fp, params)).await? {
                return Ok(out);
            }
            Box::pin(execute_statement(ctx, tx, plan.parsed.statements[0].clone(), params)).await
        })).await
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
        if params.is_empty() {
            if let Some((plan, value)) = self.integer_point_plan(sql) {
                return self.execute_plan_with_idem(tenant, opts, plan, &[value], idempotency).await;
            }
            if let Some((plan, values)) = self.integer_filter_plan(sql) {
                return self.execute_plan_with_idem(tenant, opts, plan, &values, idempotency).await;
            }
        }
        let plan = self.parse_cached(sql)?;
        // Handle SQL-level PREPARE / EXECUTE / DEALLOCATE at engine level
        if plan.parsed.statements.len() == 1 && let Some(stmt) = plan.parsed.statements.first() {
            match stmt {
                Statement::Prepare { name, statement, .. } => {
                    if opts.as_of_lsn.is_some() { return Err(DbError::ReadOnly); }
                    let pname = ident_name(name);
                    let inner_sql = statement.to_string();
                    let _ = self.prepare_statement(tenant, &opts.database, Some(pname), &inner_sql)?;
                    return Ok(ExecutionOutput::empty_ok(self.engine.visible_lsn()));
                }
                Statement::Deallocate { name, .. } => {
                    if opts.as_of_lsn.is_some() { return Err(DbError::ReadOnly); }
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
                    let mut cur = 0usize;
                    for p in parameters {
                        let mut pe = p.clone();
                        bind_params_in_expr(&mut pe, params, &mut cur)?;
                        bound.push(eval_expr(&pe, &[], &empty)?);
                    }
                    for u in using {
                        let mut ue = u.expr.clone();
                        bind_params_in_expr(&mut ue, params, &mut cur)?;
                        bound.push(eval_expr(&ue, &[], &empty)?);
                    }
                    if parameters.is_empty() && using.is_empty() && !params.is_empty() { bound.extend_from_slice(params); }
                    let entry = self.get_prepared_entry(tenant, &pname)?;
                    return Box::pin(self.execute_prepared_entry_with_idem(tenant, opts, entry, &bound, idempotency)).await;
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
        if let Some(id) = opts.session_id {
            if self.engine.is_read_only() { return Err(DbError::ReadOnly); }
            self.sessions.touch(tenant,id)?;
            let next = QueryRequestOpts { session_id: None, ..opts };
            return crate::session::ACTIVE.scope((self.sessions.clone(), id), Box::pin(self.execute_plan_with_idem(tenant,next,plan,params,idempotency))).await;
        }
        if let Some(min_lsn) = opts.min_lsn { self.engine.wait_for_lsn(min_lsn, self.replica_lsn_wait_timeout).await?; }
        if plan.parsed.extended.is_none() && plan.parsed.statements.is_empty() {
            return Ok(ExecutionOutput::empty_ok(self.engine.visible_lsn()));
        }
        if plan.parsed.statements.len() > 1 {
            return Err(DbError::SemanticError("use /v1/tx/batch to execute multiple statements in one request".into()));
        }
        if opts.require_read_only && matches!(plan.kind, StatementKind::Write | StatementKind::Ddl) {
            return Err(DbError::ServerBusy("statement requires write admission (prepared statement changed concurrently) — retry request".into()));
        }
        if matches!(plan.kind, StatementKind::Write | StatementKind::Ddl) && (self.engine.is_read_only() || tenant.is_read_only()) {
            return Err(DbError::ReadOnly);
        }
        if let Some(as_of) = opts.as_of_lsn {
            return Box::pin(self.execute_as_of_plan(tenant, opts, plan, params, as_of)).await;
        }
        if let Some(tx_id) = opts.tx_id {
            if plan.kind == StatementKind::Ddl || matches!(plan.parsed.statements.first(), Some(Statement::Truncate { .. })) {
                if self.txn_mgr.is_tx_read_only(tenant.tenant_id, tx_id).await? { return Err(DbError::ReadOnly); }
                self.txn_mgr.commit(tenant.tenant_id, tx_id, opts.durability, None).await?;
                return Box::pin(self.execute_ephemeral_tx_plan(tenant, QueryRequestOpts { tx_id: None, ..opts }, plan, params, idempotency)).await;
            }
            return Box::pin(self.execute_interactive_tx_plan(tenant, opts, plan, params, tx_id)).await;
        }
        if matches!(plan.kind, StatementKind::ReadOnly | StatementKind::UseDatabase) {
            let scoped = self.txn_mgr.scoped_storage(tenant.tenant_id);
            let timeout = self.effective_timeout(tenant, &opts, &plan);
            let qos = QueryQos::new(tenant, timeout, self.tenant_mem.counter_for(tenant.tenant_id));
            let readable = matches!(plan.parsed.statements.first(), Some(Statement::Query(_)))
                .then(|| self.txn_mgr.pin_readable_snapshot(opts.min_lsn)).flatten();
            let already_readable = readable.is_some();
            let _snap_guard = readable.unwrap_or_else(|| self.txn_mgr.pin_read_snapshot());
            let snap_lsn = _snap_guard.read_ts();
            let ctx = ExecCtx {
                engine: &self.engine, scoped: &scoped, lock_mgr: self.txn_mgr.lock_manager(), catalog: &self.catalog,
                tenants: &self.tenants, tenant, database: &opts.database, snapshot_lsn: snap_lsn, is_as_of: false,
                blob_inline_threshold: self.blob_inline_threshold, inverted_index_hint: plan.parsed.inverted_index_hint,
                view_depth: 0, trigger_depth: 0, qos: &qos, auto_analyze: Some(&self.auto_analyze),
            };
            let mut out = if let Some(fp) = &plan.fast && fp.is_instant_readonly() && let Some(out) = try_execute_fast_plan(&ctx, None, fp, params).await? {
                out
            } else {
                tokio::time::timeout(timeout, Box::pin(self.run_plan(&ctx, None, &plan, params))).await.map_err(|_| DbError::QueryLimitExceeded("query execution timeout exceeded".into()))??
            };
            if already_readable { self.engine.check_readable_snapshot()?; }
            else { self.engine.ensure_external_read_durable(snap_lsn).await?; }
            out.lsn = snap_lsn;
            return Ok(out);
        }
        Box::pin(self.execute_ephemeral_tx_plan(tenant, opts, plan, params, idempotency)).await
    }

    async fn execute_as_of_plan(&self, tenant: &TenantContext, opts: QueryRequestOpts, plan: Arc<CachedPlan>, params: &[Datum], as_of: Lsn) -> DbResult<ExecutionOutput> {
        if plan.kind != StatementKind::ReadOnly { return Err(DbError::ReadOnly); }
        let min_gc = self.engine.min_retained_gc_ts();
        if as_of < min_gc {
            return Err(DbError::Storage(format!("as_of_lsn {as_of} precedes compacted GC watermark {min_gc} (historical MVCC versions were pruned)")));
        }
        if as_of > self.engine.visible_lsn() { self.engine.wait_for_lsn(as_of, self.replica_lsn_wait_timeout).await?; }
        let scoped = self.txn_mgr.scoped_storage(tenant.tenant_id);
        let timeout = self.effective_timeout(tenant, &opts, &plan);
        let qos = QueryQos::new(tenant, timeout, self.tenant_mem.counter_for(tenant.tenant_id));
        let ctx = ExecCtx {
            engine: &self.engine, scoped: &scoped, lock_mgr: self.txn_mgr.lock_manager(), catalog: &self.catalog,
            tenants: &self.tenants, tenant, database: &opts.database, snapshot_lsn: as_of, is_as_of: true,
            blob_inline_threshold: self.blob_inline_threshold, inverted_index_hint: plan.parsed.inverted_index_hint,
            view_depth: 0, trigger_depth: 0, qos: &qos, auto_analyze: Some(&self.auto_analyze),
        };
        let mut out = tokio::time::timeout(timeout, self.run_plan(&ctx, None, &plan, params)).await.map_err(|_| DbError::QueryLimitExceeded("query execution timeout exceeded".into()))??;
        let post_gc = self.engine.min_retained_gc_ts();
        if as_of < post_gc {
            return Err(DbError::Storage(format!("as_of_lsn {as_of} precedes compacted GC watermark {post_gc} (historical MVCC versions were pruned)")));
        }
        self.engine.ensure_external_read_durable(as_of).await?; out.lsn = as_of; Ok(out)
    }

    async fn execute_interactive_tx_plan(&self, tenant: &TenantContext, opts: QueryRequestOpts, plan: Arc<CachedPlan>, params: &[Datum], tx_id: TxId) -> DbResult<ExecutionOutput> {
        // RAII guard ensures statement writes, newly acquired locks, and `stmt_read_ts` are ALWAYS rolled back even if the request future is cancelled/dropped mid-await.
        struct StmtRollbackGuard<'a> {
            tx: tokio::sync::OwnedMutexGuard<simpledb_txn::Transaction>,
            sp: usize,
            lock_sp: usize,
            named_sp_len: usize,
            lm: &'a simpledb_txn::LockManager,
            committed: bool,
        }
        impl Drop for StmtRollbackGuard<'_> {
            fn drop(&mut self) {
                self.tx.clear_statement_snapshot();
                if self.committed {
                    self.tx.lock_log.clear();
                } else {
                    self.tx.rollback_statement_with_savepoints(self.sp, self.lock_sp, self.named_sp_len, self.lm);
                }
                self.tx.touch();
            }
        }
        let mut tx_guard = self.txn_mgr.lock_tx(tenant.tenant_id, tx_id).await?;
        if tx_guard.read_only && matches!(plan.kind, StatementKind::Write | StatementKind::Ddl) {
            return Err(DbError::ReadOnly);
        }
        let (sp, lock_sp, named_sp_len, eff_ts) = (tx_guard.savepoint(), tx_guard.lock_savepoint(), tx_guard.named_savepoint_len(), tx_guard.begin_statement_snapshot(&self.engine));
        let mut guard = StmtRollbackGuard { tx: tx_guard, sp, lock_sp, named_sp_len, lm: self.txn_mgr.lock_manager(), committed: false };
        let scoped = self.txn_mgr.scoped_storage(tenant.tenant_id);
        let timeout = self.effective_timeout(tenant, &opts, &plan);
        let qos = QueryQos::new(tenant, timeout, self.tenant_mem.counter_for(tenant.tenant_id));
        let ctx = ExecCtx {
            engine: &self.engine, scoped: &scoped, lock_mgr: self.txn_mgr.lock_manager(), catalog: &self.catalog,
            tenants: &self.tenants, tenant, database: &opts.database, snapshot_lsn: eff_ts, is_as_of: false,
            blob_inline_threshold: self.blob_inline_threshold, inverted_index_hint: plan.parsed.inverted_index_hint,
            view_depth: 0, trigger_depth: 0, qos: &qos, auto_analyze: Some(&self.auto_analyze),
        };
        let res = match tokio::time::timeout(timeout, self.run_plan(&ctx, Some(&mut guard.tx), &plan, params)).await {
            Ok(Ok(mut out)) => { guard.committed = true; out.executed_ddl = plan.kind == StatementKind::Ddl; Ok(out) }
            Ok(Err(e)) => Err(e),
            Err(_) => Err(DbError::QueryLimitExceeded("query execution timeout exceeded".into())),
        };
        let durable_target = guard.tx.max_observed_read_ts().max(eff_ts);
        drop(guard);
        if res.is_ok() { self.engine.ensure_external_read_durable(durable_target).await?; }
        res
    }

    #[allow(clippy::type_complexity)]
    async fn execute_ephemeral_tx_plan(
        &self,
        tenant: &TenantContext,
        opts: QueryRequestOpts,
        plan: Arc<CachedPlan>,
        params: &[Datum],
        idempotency: Option<(String, Box<dyn FnOnce(&ExecutionOutput) -> bytes::Bytes + Send>)>,
    ) -> DbResult<ExecutionOutput> {
        let mut idem_opt = idempotency;
        for attempt in 0..4u32 {
            let mut tx = EphemeralTxGuard::new(&self.txn_mgr, self.txn_mgr.begin_ephemeral(tenant, IsolationLevel::RepeatableRead, false)?);
            let stmt_ts = tx.begin_statement_snapshot(&self.engine);
            let scoped = self.txn_mgr.scoped_storage(tenant.tenant_id);
            let timeout = self.effective_timeout(tenant, &opts, &plan);
            let qos = QueryQos::new(tenant, timeout, self.tenant_mem.counter_for(tenant.tenant_id));
            let ctx = ExecCtx {
                engine: &self.engine, scoped: &scoped, lock_mgr: self.txn_mgr.lock_manager(), catalog: &self.catalog,
                tenants: &self.tenants, tenant, database: &opts.database, snapshot_lsn: stmt_ts, is_as_of: false,
                blob_inline_threshold: self.blob_inline_threshold, inverted_index_hint: plan.parsed.inverted_index_hint,
                view_depth: 0, trigger_depth: 0, qos: &qos, auto_analyze: Some(&self.auto_analyze),
            };
            let run_res = tokio::time::timeout(timeout, self.run_plan(&ctx, Some(&mut tx), &plan, params)).await.unwrap_or_else(|_| Err(DbError::QueryLimitExceeded("query execution timeout exceeded".into())));
            tx.clear_statement_snapshot();
            match run_res {
                Ok(mut out) => {
                    out.executed_ddl = plan.kind == StatementKind::Ddl;
                    let idem = idem_opt.take().map(|(k, f)| (k, f(&out)));
                    out.lsn = tx.commit(opts.durability, idem).await?;
                    return Ok(out);
                }
                Err(DbError::WriteConflict(_)) if attempt < 3 => {
                    tx.rollback();
                    tokio::time::sleep(Duration::from_millis(5u64 << attempt)).await;
                }
                Err(e) => { tx.rollback(); return Err(e); }
            }
        }
        unreachable!()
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
        self.execute_batch_tx_with_idem_timeout(tenant, database, isolation, durability, statements, None, idempotency).await
    }

    #[allow(clippy::type_complexity, clippy::too_many_arguments)]
    pub async fn execute_batch_tx_with_idem_timeout(
        &self,
        tenant: &TenantContext,
        database: &str,
        isolation: IsolationLevel,
        durability: Durability,
        statements: Vec<(String, Vec<Datum>)>,
        timeout_ms: Option<u64>,
        idempotency: Option<(String, Box<dyn FnOnce(&[ExecutionOutput], Lsn) -> bytes::Bytes + Send>)>,
    ) -> DbResult<(Vec<ExecutionOutput>, Lsn)> {
        if self.engine.is_read_only() || tenant.is_read_only() { return Err(DbError::ReadOnly); }
        let max_ms = tenant.quota.max_query_timeout_ms.max(1);
        let batch_timeout = Duration::from_millis(timeout_ms.filter(|&m| m > 0).map_or(max_ms, |m| m.min(max_ms)));
        let batch_deadline = std::time::Instant::now() + batch_timeout;
        let batch_qos = QueryQos::new(tenant, batch_timeout, self.tenant_mem.counter_for(tenant.tenant_id));
        let mut tx = EphemeralTxGuard::new(&self.txn_mgr, self.txn_mgr.begin_ephemeral(tenant, isolation, false)?);
        let (snap_lsn, scoped) = (tx.read_ts, self.txn_mgr.scoped_storage(tenant.tenant_id));
        let (mut results, mut cur_db) = (Vec::with_capacity(statements.len()), database.to_string());
        for (sql, mut eff_params) in statements {
            batch_qos.check_deadline()?;
            let mut plan = if eff_params.is_empty() && let Some((plan, value)) = self.integer_point_plan(&sql) {
                eff_params.push(value);
                plan
            } else if eff_params.is_empty() && let Some((plan, values)) = self.integer_filter_plan(&sql) {
                eff_params = values;
                plan
            } else {
                self.parse_cached(&sql)?
            };
            if plan.parsed.extended.is_none() && plan.parsed.statements.is_empty() { results.push(ExecutionOutput::empty_ok(snap_lsn)); continue; }
            if plan.parsed.statements.len() > 1 { return Err(DbError::SemanticError("each statement entry in /v1/tx/batch must contain a single SQL statement".into())); }
            let mut eff_db = cur_db.clone();
            if let Some(stmt) = plan.parsed.statements.first() {
                match stmt {
                    Statement::Prepare { name, statement, .. } => {
                        let pname = ident_name(name);
                        let _ = self.prepare_statement(tenant, &cur_db, Some(pname), &statement.to_string())?;
                        results.push(ExecutionOutput::empty_ok(snap_lsn));
                        continue;
                    }
                    Statement::Deallocate { name, .. } => {
                        let pname = ident_name(name);
                        if !self.deallocate_prepared(tenant, &pname)? {
                            return Err(DbError::SemanticError(format!("prepared statement '{pname}' does not exist")));
                        }
                        results.push(ExecutionOutput::empty_ok(snap_lsn));
                        continue;
                    }
                    Statement::Execute { name, parameters, using, .. } => {
                        let pname = name.as_ref().map(object_name_last).ok_or_else(|| DbError::SyntaxError("EXECUTE missing statement name".into()))?;
                        let mut bound = Vec::new();
                        let empty = RowScope::default();
                        let mut cur = 0usize;
                        for p in parameters {
                            let mut pe = p.clone();
                            bind_params_in_expr(&mut pe, &eff_params, &mut cur)?;
                            bound.push(eval_expr(&pe, &[], &empty)?);
                        }
                        for u in using {
                            let mut ue = u.expr.clone();
                            bind_params_in_expr(&mut ue, &eff_params, &mut cur)?;
                            bound.push(eval_expr(&ue, &[], &empty)?);
                        }
                        if !parameters.is_empty() || !using.is_empty() { eff_params = bound; }
                        let entry = self.get_prepared_entry(tenant, &pname)?;
                        entry.exec_count.fetch_add(1, Ordering::Relaxed);
                        eff_db = entry.database.clone();
                        plan = entry.plan.clone();
                    }
                    _ => {}
                }
            }
            let rem = batch_deadline.saturating_duration_since(std::time::Instant::now());
            if rem.is_zero() { return Err(DbError::QueryLimitExceeded("query execution timeout exceeded".into())); }
            let stmt_cap = Duration::from_millis(plan.parsed.max_execution_time_ms.filter(|&m| m > 0).map_or(max_ms, |m| m.min(max_ms)));
            let timeout = rem.min(stmt_cap);
            let qos = QueryQos::new(tenant, timeout, self.tenant_mem.counter_for(tenant.tenant_id));
            let stmt_ts = tx.begin_statement_snapshot(&self.engine);
            let ctx = ExecCtx {
                engine: &self.engine, scoped: &scoped, lock_mgr: self.txn_mgr.lock_manager(), catalog: &self.catalog,
                tenants: &self.tenants, tenant, database: &eff_db, snapshot_lsn: stmt_ts, is_as_of: false,
                blob_inline_threshold: self.blob_inline_threshold, inverted_index_hint: plan.parsed.inverted_index_hint,
                view_depth: 0, trigger_depth: 0, qos: &qos, auto_analyze: Some(&self.auto_analyze),
            };
            let run_res = tokio::time::timeout(timeout, self.run_plan(&ctx, Some(&mut tx), &plan, &eff_params)).await.map_err(|_| DbError::QueryLimitExceeded("query execution timeout exceeded".into()));
            tx.clear_statement_snapshot();
            let mut out = run_res??;
            drop(qos);
            let out_bytes: u64 = out.rows.iter().map(|r| crate::qos::approx_row_bytes(r)).sum::<u64>().saturating_add(64);
            batch_qos.try_alloc(out_bytes)?;
            out.executed_ddl = plan.kind == StatementKind::Ddl;
            if let Some(ndb) = &out.new_database { cur_db = ndb.clone(); }
            results.push(out);
        }
        let idem = idempotency.map(|(k, fmt)| (k, fmt(&results, self.engine.visible_lsn().saturating_add(1))));
        let commit_lsn = tx.commit(durability, idem).await?;
        for r in &mut results { r.lsn = commit_lsn; }
        Ok((results, commit_lsn))
    }
}
