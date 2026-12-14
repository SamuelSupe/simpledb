use crate::cbo::AutoAnalyzeTracker;
use crate::executor::{
    ExecCtx, ExecutionOutput, execute_extended_command, execute_statement, resolve_db_and_table,
};
use crate::expr::{RowScope, bind_params_in_expr, eval_expr, ident_name, object_name_last};
use crate::fast_read::{FastReadTemplate, compile_fast_read, execute_fast_read};
use crate::online_index::{
    IndexBuildJob, IndexJobRegistry, recover_orphan_write_only_indexes, start_online_create_index,
};
use crate::parser::{
    ExtendedCommand, ParsedSql, StatementKind, classify_sql, classify_statement, parse_mysql_sql,
};
use crate::qos::{QueryQos, STATEMENT_MICROS, TenantMemRegistry};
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
use sqlparser::ast::{Expr, Statement, Value, visit_expressions};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

mod script;

/// Durable idempotency payload shared by whole-request and script-step replies.
/// Older, whole-request entries do not have a script marker.
#[derive(Serialize, Deserialize)]
pub struct IdemEnvelope<T = serde_json::Value> {
    pub h: String,
    pub b: T,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub script_step: bool,
}

const MAX_PREPARED_PER_TENANT: usize = 256;
type OutIdem = Option<(
    String,
    Box<dyn FnOnce(&ExecutionOutput) -> bytes::Bytes + Send>,
)>;
type BatchIdem = Option<(
    String,
    Box<dyn FnOnce(&[ExecutionOutput], Lsn) -> bytes::Bytes + Send>,
)>;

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
static NEXT_ENGINE_ID: AtomicU64 = AtomicU64::new(1);

struct CachedPlan {
    parsed: ParsedSql,
    kind: StatementKind,
    fast_read: Option<FastReadTemplate>,
}

type PlanCacheEntry = (u64, Arc<str>, Arc<CachedPlan>);
thread_local! {
    static TLS_PLAN_CACHE: std::cell::RefCell<Vec<PlanCacheEntry>> =
        std::cell::RefCell::new(Vec::with_capacity(8));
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
    pub fn kind(&self) -> StatementKind {
        self.plan.kind
    }
    pub fn database(&self) -> &str {
        &self.database
    }
    pub fn stmt_id(&self) -> &str {
        &self.stmt_id
    }
    pub fn sql(&self) -> &str {
        &self.sql
    }
    fn info(&self) -> PreparedStmtInfo {
        PreparedStmtInfo {
            stmt_id: self.stmt_id.clone(),
            database: self.database.clone(),
            param_count: self.param_count,
            statement_kind: kind_name(self.plan.kind).into(),
            created_at_unix: self.created_at_unix,
            exec_count: self.exec_count.load(Ordering::Relaxed),
        }
    }
}

enum PrepDispatch {
    Done,
    Exec(Arc<PreparedStmtEntry>, Vec<Datum>),
    Normal,
}

fn count_placeholders(stmt: &Statement) -> usize {
    let (mut max_n, mut qm) = (0usize, 0usize);
    let _ = visit_expressions(stmt, |e| {
        if let Expr::Value(vw) = e
            && let Value::Placeholder(p) = &vw.value
        {
            if p == "?" {
                qm += 1;
            } else if let Some(n) = p.strip_prefix('$').and_then(|s| s.parse().ok()) {
                max_n = max_n.max(n);
            }
        }
        std::ops::ControlFlow::<()>::Continue(())
    });
    qm.max(max_n)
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

fn eval_execute_params<'a>(
    exprs: impl Iterator<Item = &'a Expr>,
    params: &[Datum],
    micros: i64,
) -> DbResult<Vec<Datum>> {
    STATEMENT_MICROS.sync_scope(micros, || {
        let (mut out, empty, mut cur) = (Vec::new(), RowScope::default(), 0);
        for e in exprs {
            let mut pe = e.clone();
            bind_params_in_expr(&mut pe, params, &mut cur)?;
            out.push(eval_expr(&pe, &[], &empty)?);
        }
        Ok(out)
    })
}

fn pkey(tenant: &TenantContext, id: &str) -> (TenantId, String, String) {
    (
        tenant.tenant_id,
        tenant.principal.clone(),
        id.to_ascii_lowercase(),
    )
}

pub struct SqlEngine {
    engine_id: u64,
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
            engine_id: NEXT_ENGINE_ID.fetch_add(1, Ordering::Relaxed),
            sessions: Arc::new(crate::session::Sessions::new(catalog.table_locks.clone())),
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
    pub fn storage(&self) -> &Arc<dyn StorageEngine> {
        &self.engine
    }
    pub fn txn_manager(&self) -> &Arc<TxnManager> {
        &self.txn_mgr
    }
    pub fn catalog(&self) -> &Arc<CatalogManager> {
        &self.catalog
    }
    pub fn tenants(&self) -> &Arc<TenantRegistry> {
        &self.tenants
    }
    pub fn auto_analyze(&self) -> &Arc<AutoAnalyzeTracker> {
        &self.auto_analyze
    }
    pub fn tenant_memory_in_use(&self, tid: TenantId) -> u64 {
        self.tenant_mem.in_use_bytes(tid)
    }
    pub fn tenant_mem_counter(&self, tid: TenantId) -> Arc<AtomicU64> {
        self.tenant_mem.counter_for(tid)
    }
    pub fn remove_tenant_state(&self, tid: TenantId) {
        self.tenant_mem.remove_tenant(tid);
        self.prepared.retain(|(t, _, _), _| *t != tid);
        self.sessions.remove_tenant(tid);
        self.catalog.invalidate_tenant_caches(tid);
        self.auto_analyze.remove_tenant(tid);
        self.txn_mgr.remove_tenant(tid);
    }
    pub fn list_index_jobs(&self) -> Vec<IndexBuildJob> {
        self.index_jobs.iter().map(|e| e.value().clone()).collect()
    }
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

    fn store_prepared(
        &self,
        tenant: &TenantContext,
        database: &str,
        name: Option<String>,
        sql: String,
        plan: Arc<CachedPlan>,
    ) -> DbResult<PreparedStmtInfo> {
        let stmt_id = name
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| short_id("ps_", 12));
        let key = pkey(tenant, &stmt_id);
        let cnt = self
            .prepared
            .iter()
            .filter(|e| e.key().0 == tenant.tenant_id)
            .count();
        if cnt >= MAX_PREPARED_PER_TENANT && !self.prepared.contains_key(&key) {
            return Err(DbError::QueryLimitExceeded(format!(
                "tenant '{}' exceeded max prepared statements ({MAX_PREPARED_PER_TENANT})",
                tenant.tenant_slug
            )));
        }
        let entry = Arc::new(PreparedStmtEntry {
            stmt_id,
            database: database.into(),
            sql,
            param_count: plan.parsed.statements.first().map_or(0, count_placeholders),
            plan,
            created_at_unix: now_unix_secs(),
            exec_count: AtomicU64::new(0),
        });
        let info = entry.info();
        self.prepared.insert(key, entry);
        Ok(info)
    }

    pub fn prepare_statement(
        &self,
        tenant: &TenantContext,
        database: &str,
        name: Option<String>,
        sql: &str,
    ) -> DbResult<PreparedStmtInfo> {
        let plan = self.parse_cached(sql)?;
        if plan.parsed.extended.is_none() && plan.parsed.statements.len() != 1 {
            return Err(DbError::SemanticError(
                "PREPARE expects a single SQL statement".into(),
            ));
        }
        self.store_prepared(tenant, database, name, sql.into(), plan)
    }

    fn dispatch_prepared(
        &self,
        tenant: &TenantContext,
        database: &str,
        plan: &CachedPlan,
        params: &[Datum],
        forbid_as_of: bool,
    ) -> DbResult<PrepDispatch> {
        let [stmt] = plan.parsed.statements.as_slice() else {
            return Ok(PrepDispatch::Normal);
        };
        match stmt {
            Statement::Prepare {
                name, statement, ..
            } => {
                if forbid_as_of {
                    return Err(DbError::ReadOnly);
                }
                let inner_parsed = ParsedSql {
                    statements: vec![(**statement).clone()],
                    inverted_index_hint: plan.parsed.inverted_index_hint,
                    max_execution_time_ms: plan.parsed.max_execution_time_ms,
                    extended: None,
                    partition_clause: None,
                };
                let fast_read = compile_fast_read(&inner_parsed);
                let inner = Arc::new(CachedPlan {
                    parsed: inner_parsed,
                    kind: classify_statement(statement),
                    fast_read,
                });
                self.store_prepared(
                    tenant,
                    database,
                    Some(ident_name(name)),
                    statement.to_string(),
                    inner,
                )?;
                Ok(PrepDispatch::Done)
            }
            Statement::Deallocate { name, .. } => {
                if forbid_as_of {
                    return Err(DbError::ReadOnly);
                }
                let pname = ident_name(name);
                if !self.deallocate_prepared(tenant, &pname)? {
                    return Err(DbError::SemanticError(format!(
                        "prepared statement '{pname}' does not exist"
                    )));
                }
                Ok(PrepDispatch::Done)
            }
            Statement::Execute {
                name,
                parameters,
                using,
                ..
            } => {
                let pname = name
                    .as_ref()
                    .map(object_name_last)
                    .ok_or_else(|| DbError::SyntaxError("EXECUTE missing statement name".into()))?;
                let mut bound = eval_execute_params(
                    parameters.iter().chain(using.iter().map(|u| &u.expr)),
                    params,
                    chrono::Utc::now().timestamp_micros(),
                )?;
                if parameters.is_empty() && using.is_empty() && !params.is_empty() {
                    bound.extend_from_slice(params);
                }
                Ok(PrepDispatch::Exec(
                    self.get_prepared_entry(tenant, &pname)?,
                    bound,
                ))
            }
            _ => Ok(PrepDispatch::Normal),
        }
    }

    pub fn deallocate_prepared(&self, tenant: &TenantContext, stmt_id: &str) -> DbResult<bool> {
        Ok(self.prepared.remove(&pkey(tenant, stmt_id)).is_some())
    }
    pub fn get_prepared_entry(
        &self,
        tenant: &TenantContext,
        stmt_id: &str,
    ) -> DbResult<Arc<PreparedStmtEntry>> {
        self.prepared
            .get(&pkey(tenant, stmt_id))
            .map(|e| e.value().clone())
            .ok_or_else(|| {
                DbError::SemanticError(format!("prepared statement '{stmt_id}' does not exist"))
            })
    }
    pub fn get_prepared_kind(
        &self,
        tenant: &TenantContext,
        stmt_id: &str,
    ) -> Option<StatementKind> {
        self.prepared
            .get(&pkey(tenant, stmt_id))
            .map(|e| e.value().plan.kind)
    }

    fn scan_prepared_stmts(
        &self,
        tenant: &TenantContext,
        sql: &str,
        local: &mut HashMap<String, StatementKind>,
    ) -> Option<StatementKind> {
        let Ok(plan) = self.parse_cached(sql) else {
            return Some(StatementKind::Write);
        };
        let mut worst = StatementKind::ReadOnly;
        for stmt in &plan.parsed.statements {
            let eff = match stmt {
                Statement::Prepare {
                    name, statement, ..
                } => {
                    local.insert(
                        name.value.to_ascii_lowercase(),
                        classify_statement(statement),
                    );
                    continue;
                }
                Statement::Deallocate { name, .. } => {
                    local.remove(&name.value.to_ascii_lowercase());
                    continue;
                }
                Statement::Execute { name: Some(n), .. } => {
                    let k = object_name_last(n).to_ascii_lowercase();
                    local
                        .get(&k)
                        .copied()
                        .or_else(|| self.get_prepared_kind(tenant, &k))
                        .unwrap_or(StatementKind::Write)
                }
                o => classify_statement(o),
            };
            if eff == StatementKind::Ddl {
                return Some(StatementKind::Ddl);
            }
            if eff == StatementKind::Write {
                worst = StatementKind::Write;
            }
        }
        Some(worst)
    }

    pub fn resolve_sql_exec_kind(&self, tenant: &TenantContext, sql: &str) -> StatementKind {
        let base = classify_sql(sql);
        if base != StatementKind::Prepared {
            return base;
        }
        match self
            .scan_prepared_stmts(tenant, sql, &mut HashMap::new())
            .unwrap_or(StatementKind::Write)
        {
            StatementKind::ReadOnly => base,
            o => o,
        }
    }

    pub fn resolve_batch_has_write(&self, tenant: &TenantContext, sqls: &[&str]) -> bool {
        let mut local = HashMap::new();
        sqls.iter().any(|&sql| match classify_sql(sql) {
            StatementKind::Write | StatementKind::Ddl => true,
            StatementKind::Prepared => matches!(
                self.scan_prepared_stmts(tenant, sql, &mut local),
                Some(StatementKind::Write | StatementKind::Ddl)
            ),
            _ => false,
        })
    }

    pub fn list_prepared_statements(&self, tenant: &TenantContext) -> Vec<PreparedStmtInfo> {
        self.prepared
            .iter()
            .filter(|e| e.key().0 == tenant.tenant_id && e.key().1 == tenant.principal)
            .map(|e| e.value().info())
            .collect()
    }

    pub async fn execute_prepared(
        &self,
        tenant: &TenantContext,
        opts: QueryRequestOpts,
        stmt_id: &str,
        params: &[Datum],
    ) -> DbResult<ExecutionOutput> {
        let entry = self.get_prepared_entry(tenant, stmt_id)?;
        self.execute_prepared_entry_with_idem(tenant, opts, entry, params, None)
            .await
    }

    pub async fn execute_prepared_entry_with_idem(
        &self,
        tenant: &TenantContext,
        mut opts: QueryRequestOpts,
        entry: Arc<PreparedStmtEntry>,
        params: &[Datum],
        idempotency: OutIdem,
    ) -> DbResult<ExecutionOutput> {
        entry.exec_count.fetch_add(1, Ordering::Relaxed);
        opts.database = entry.database.clone();
        self.execute_plan_with_idem(tenant, opts, entry.plan.clone(), params, idempotency)
            .await
    }

    pub async fn execute_create_index_online(
        &self,
        tenant: &TenantContext,
        database: &str,
        sql: &str,
        async_mode: bool,
    ) -> DbResult<ExecutionOutput> {
        self.execute_create_index_online_with_idem(tenant, database, sql, async_mode, None)
            .await
    }

    pub async fn execute_create_index_online_with_idem(
        &self,
        tenant: &TenantContext,
        database: &str,
        sql: &str,
        async_mode: bool,
        idempotency: OutIdem,
    ) -> DbResult<ExecutionOutput> {
        if self.engine.is_read_only() || tenant.is_read_only() {
            return Err(DbError::ReadOnly);
        }
        let plan = self.parse_cached(sql)?;
        if plan.parsed.statements.len() != 1 {
            return Err(DbError::SemanticError(
                "this operation requires a single SQL statement".into(),
            ));
        }
        let Some(Statement::CreateIndex(ci)) = plan.parsed.statements.first().cloned() else {
            return Err(DbError::SyntaxError(
                "expected CREATE INDEX statement".into(),
            ));
        };
        let (eff_db, tname) = resolve_db_and_table(database, &ci.table_name)?;
        tenant.check_privilege(&eff_db, Some(&tname), Privilege::Ddl)?;
        let mk_out = move |job: &IndexBuildJob, lsn: Lsn| {
            let mut out = ExecutionOutput::empty_ok(lsn);
            out.executed_ddl = true;
            if async_mode {
                out.columns = vec![
                    ColumnMeta {
                        name: "job_id".into(),
                        data_type: "VARCHAR".into(),
                    },
                    ColumnMeta {
                        name: "state".into(),
                        data_type: "VARCHAR".into(),
                    },
                ];
                out.rows = vec![vec![
                    Datum::String(job.job_id.clone()),
                    Datum::String(job.state.clone()),
                ]];
            }
            out
        };
        let mapped = idempotency.map(|(k, fmt)| {
            (
                k,
                Box::new(move |j: &IndexBuildJob, l: Lsn| fmt(&mk_out(j, l)))
                    as Box<dyn FnOnce(&IndexBuildJob, Lsn) -> bytes::Bytes + Send>,
            )
        });
        let job = start_online_create_index(
            self.engine.clone(),
            self.txn_mgr.clone(),
            self.catalog.clone(),
            self.tenants.clone(),
            self.index_jobs.clone(),
            tenant.clone(),
            eff_db.into_owned(),
            ci,
            plan.parsed.inverted_index_hint,
            self.blob_inline_threshold,
            async_mode,
            mapped,
        )
        .await?;
        Ok(mk_out(&job, self.engine.visible_lsn()))
    }

    pub fn is_create_index_sql(&self, sql: &str) -> bool {
        self.parse_cached(sql)
            .ok()
            .is_some_and(|p| matches!(p.parsed.statements.as_slice(), [Statement::CreateIndex(_)]))
    }

    fn parse_cached(&self, sql: &str) -> DbResult<Arc<CachedPlan>> {
        let eid = self.engine_id;
        if let Some(hit) = TLS_PLAN_CACHE.with(|c| {
            let b = c.borrow();
            b.iter()
                .find(|(id, k, _)| *id == eid && k.as_ref() == sql)
                .map(|(_, _, p)| p.clone())
        }) {
            return Ok(hit);
        }
        if let Some(hit) = self.plan_cache.get(sql) {
            TLS_PLAN_CACHE.with(|c| {
                let mut b = c.borrow_mut();
                if b.len() >= 8 {
                    b.remove(0);
                }
                b.push((eid, Arc::from(sql), hit.clone()));
            });
            return Ok(hit);
        }
        let parsed = parse_mysql_sql(sql)?;
        let kind = if let Some(ext) = &parsed.extended {
            if matches!(
                ext,
                ExtendedCommand::RenameIndex { .. }
                    | ExtendedCommand::SplitPartition { .. }
                    | ExtendedCommand::CreateGlobalIndex { .. }
            ) {
                StatementKind::Ddl
            } else {
                StatementKind::ReadOnly
            }
        } else {
            parsed
                .statements
                .first()
                .map_or(StatementKind::ReadOnly, classify_statement)
        };
        let fast_read = (kind == StatementKind::ReadOnly)
            .then(|| compile_fast_read(&parsed))
            .flatten();
        let plan = Arc::new(CachedPlan {
            parsed,
            kind,
            fast_read,
        });
        self.plan_cache.insert(sql.into(), plan.clone());
        TLS_PLAN_CACHE.with(|c| {
            let mut b = c.borrow_mut();
            if b.len() >= 8 {
                b.remove(0);
            }
            b.push((eid, Arc::from(sql), plan.clone()));
        });
        Ok(plan)
    }

    fn effective_timeout(
        &self,
        tenant: &TenantContext,
        opts: &QueryRequestOpts,
        plan: &CachedPlan,
    ) -> Duration {
        let mut ms = tenant.quota.max_query_timeout_ms.max(1);
        for m in [opts.timeout_ms, plan.parsed.max_execution_time_ms]
            .into_iter()
            .flatten()
            .filter(|&m| m > 0)
        {
            ms = ms.min(m);
        }
        Duration::from_millis(ms.max(1))
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_in_ctx(
        &self,
        tenant: &TenantContext,
        database: &str,
        snapshot_lsn: Lsn,
        is_as_of: bool,
        tx: Option<&mut simpledb_txn::Transaction>,
        plan: &CachedPlan,
        params: &[Datum],
        timeout: Duration,
    ) -> DbResult<ExecutionOutput> {
        let scoped = self.txn_mgr.scoped_storage(tenant.tenant_id);
        let qos = QueryQos::new(
            tenant,
            timeout,
            self.tenant_mem.counter_for(tenant.tenant_id),
        );
        let ctx = ExecCtx {
            engine: &self.engine,
            scoped: &scoped,
            lock_mgr: self.txn_mgr.lock_manager(),
            catalog: &self.catalog,
            tenants: &self.tenants,
            tenant,
            database,
            snapshot_lsn,
            is_as_of,
            blob_inline_threshold: self.blob_inline_threshold,
            inverted_index_hint: plan.parsed.inverted_index_hint,
            view_depth: 0,
            trigger_depth: 0,
            qos: &qos,
            auto_analyze: Some(&self.auto_analyze),
        };
        let fut = STATEMENT_MICROS.scope(
            qos.statement_micros,
            Box::pin(async {
                if let Some(ext) = &plan.parsed.extended {
                    Box::pin(execute_extended_command(&ctx, tx, ext.clone())).await
                } else {
                    execute_statement(&ctx, tx, plan.parsed.statements[0].clone(), params).await
                }
            }),
        );
        tokio::time::timeout(timeout, Box::pin(fut))
            .await
            .map_err(|_| DbError::QueryLimitExceeded("query execution timeout exceeded".into()))?
    }

    async fn with_session<T>(
        &self,
        tenant: &TenantContext,
        sid: Option<uuid::Uuid>,
        f: impl std::future::Future<Output = DbResult<T>>,
    ) -> DbResult<T> {
        let Some(id) = sid else {
            return f.await;
        };
        if self.engine.is_read_only() {
            return Err(DbError::ReadOnly);
        }
        self.sessions.run(tenant, id, f).await
    }

    pub async fn execute(
        &self,
        tenant: &TenantContext,
        opts: QueryRequestOpts,
        sql: &str,
        params: &[Datum],
    ) -> DbResult<ExecutionOutput> {
        if let Some(parts) = crate::parser::split_sql_statements(sql)? {
            let mut out = ExecutionOutput::empty_ok(0);
            // Keep the script's state machine off the single-statement future.
            Box::pin(self.execute_script(tenant, opts, &parts, params, None, &mut out)).await?;
            return Ok(out);
        }
        self.execute_with_idem(tenant, opts, sql, params, None)
            .await
    }

    pub async fn execute_with_idem(
        &self,
        tenant: &TenantContext,
        mut opts: QueryRequestOpts,
        sql: &str,
        params: &[Datum],
        idempotency: OutIdem,
    ) -> DbResult<ExecutionOutput> {
        let sid = opts.session_id.take();
        self.with_session(tenant, sid, async move {
            let plan = self.parse_cached(sql)?;
            match self.dispatch_prepared(
                tenant,
                &opts.database,
                &plan,
                params,
                opts.as_of_lsn.is_some(),
            )? {
                PrepDispatch::Done => Ok(ExecutionOutput::empty_ok(self.engine.visible_lsn())),
                PrepDispatch::Exec(entry, bound) => {
                    Box::pin(self.execute_prepared_entry_with_idem(
                        tenant,
                        opts,
                        entry,
                        &bound,
                        idempotency,
                    ))
                    .await
                }
                PrepDispatch::Normal => {
                    Box::pin(self.execute_plan_with_idem(tenant, opts, plan, params, idempotency))
                        .await
                }
            }
        })
        .await
    }

    async fn execute_plan_with_idem(
        &self,
        tenant: &TenantContext,
        mut opts: QueryRequestOpts,
        plan: Arc<CachedPlan>,
        params: &[Datum],
        idempotency: OutIdem,
    ) -> DbResult<ExecutionOutput> {
        let sid = opts.session_id.take();
        self.with_session(tenant, sid, async move {
            if let Some(min_lsn) = opts.min_lsn {
                self.engine.wait_for_lsn(min_lsn, self.replica_lsn_wait_timeout).await?;
            }
            if plan.parsed.extended.is_none() && plan.parsed.statements.is_empty() {
                return Ok(ExecutionOutput::empty_ok(self.engine.visible_lsn()));
            }
            if plan.parsed.statements.len() > 1 {
                return Err(DbError::SemanticError(
                    "this operation requires a single SQL statement".into(),
                ));
            }
            let is_mut = matches!(plan.kind, StatementKind::Write | StatementKind::Ddl);
            if opts.require_read_only && is_mut {
                return Err(DbError::ServerBusy(
                    "statement requires write admission (prepared statement changed concurrently) — retry request".into(),
                ));
            }
            if is_mut && (self.engine.is_read_only() || tenant.is_read_only()) {
                return Err(DbError::ReadOnly);
            }
            if let Some(as_of) = opts.as_of_lsn {
                return Box::pin(self.execute_as_of_plan(tenant, opts, plan, params, as_of)).await;
            }
            if let Some(stmt @ (Statement::LockTables { .. } | Statement::UnlockTables)) = plan.parsed.statements.first() {
                if opts.tx_id.is_some() {
                    return Err(DbError::Unsupported("issue LOCK/UNLOCK TABLES outside an interactive transaction".into()));
                }
                return tokio::time::timeout(
                    self.effective_timeout(tenant, &opts, &plan),
                    self.change_table_locks(tenant, &opts.database, stmt),
                ).await.map_err(|_| DbError::LockWaitTimeout)?;
            }
            if let Some(tx_id) = opts.tx_id {
                if let Some(Statement::Truncate(tr)) = plan.parsed.statements.first() {
                    crate::executor::truncate_target(tr)?;
                }
                if plan.kind == StatementKind::Ddl {
                    if self.txn_mgr.is_tx_read_only(tenant.tenant_id, tx_id).await? {
                        return Err(DbError::ReadOnly);
                    }
                    self.txn_mgr.commit(tenant.tenant_id, tx_id, opts.durability, None).await?;
                    let opts = QueryRequestOpts { tx_id: None, ..opts };
                    return Box::pin(self.execute_ephemeral_tx_plan(tenant, opts, plan, params, idempotency)).await;
                }
                return Box::pin(self.execute_interactive_tx_plan(tenant, opts, plan, params, tx_id)).await;
            }
            if matches!(plan.kind, StatementKind::ReadOnly | StatementKind::UseDatabase) {
                let timeout = self.effective_timeout(tenant, &opts, &plan);
                let readable = matches!(plan.parsed.statements.first(), Some(Statement::Query(_)))
                    .then(|| self.txn_mgr.pin_readable_snapshot(opts.min_lsn))
                    .flatten();
                let (already_readable, snap) = (
                    readable.is_some(),
                    readable.unwrap_or_else(|| self.txn_mgr.pin_read_snapshot()),
                );
                let snap_lsn = snap.read_ts();
                if let Some(ref tpl) = plan.fast_read {
                    let deadline = Instant::now() + timeout;
                    let fast_fut = execute_fast_read(
                        tpl,
                        &self.engine,
                        &self.catalog,
                        &self.tenant_mem,
                        tenant,
                        &opts.database,
                        snap_lsn,
                        params,
                        deadline,
                    );
                    let (cat_ep, _) = self.engine.tenant_catalog_meta(tenant.tenant_id);
                    let fast_res = if tpl.needs_async_timeout(
                        timeout,
                        tenant.tenant_id,
                        &opts.database,
                        cat_ep,
                    ) {
                        tokio::time::timeout(timeout, fast_fut)
                            .await
                            .map_err(|_| {
                                DbError::QueryLimitExceeded(
                                    "query execution timeout exceeded".into(),
                                )
                            })??
                    } else {
                        fast_fut.await?
                    };
                    if let Some(mut out) = fast_res {
                        if already_readable {
                            self.engine.check_readable_snapshot()?;
                        } else {
                            self.engine.ensure_external_read_durable(snap_lsn).await?;
                        }
                        out.lsn = snap_lsn;
                        return Ok(out);
                    }
                }
                let mut out = self
                    .run_in_ctx(tenant, &opts.database, snap_lsn, false, None, &plan, params, timeout)
                    .await?;
                if already_readable {
                    self.engine.check_readable_snapshot()?;
                } else {
                    self.engine.ensure_external_read_durable(snap_lsn).await?;
                }
                out.lsn = snap_lsn;
                return Ok(out);
            }
            Box::pin(self.execute_ephemeral_tx_plan(tenant, opts, plan, params, idempotency)).await
        })
        .await
    }

    async fn change_table_locks(
        &self,
        tenant: &TenantContext,
        db: &str,
        stmt: &Statement,
    ) -> DbResult<ExecutionOutput> {
        use simpledb_txn::LockMode;
        use sqlparser::ast::LockTableType;
        if crate::session::ACTIVE.try_with(|_| ()).is_err() {
            return Err(DbError::SemanticError(
                "LOCK/UNLOCK TABLES requires X-DB-Session-ID".into(),
            ));
        }
        if matches!(stmt, Statement::UnlockTables) {
            crate::session::set_table_locks(db, Default::default())?;
            return Ok(ExecutionOutput::empty_ok(self.engine.visible_lsn()));
        }
        let mut requested = std::collections::BTreeMap::new();
        if let Statement::LockTables { tables } = stmt {
            for table in tables {
                let name = table.table.value.to_ascii_lowercase();
                let mode = match table.lock_type {
                    LockTableType::Read { local: false } => LockMode::Shared,
                    LockTableType::Write {
                        low_priority: false,
                    } => LockMode::Exclusive,
                    _ => return Err(DbError::Unsupported(format!("LOCK TABLES {table}"))),
                };
                if table.alias.is_some() || requested.insert(name.clone(), mode).is_some() {
                    return Err(DbError::Unsupported(
                        "LOCK TABLES aliases or repeated tables".into(),
                    ));
                }
                tenant.check_privilege(db, Some(&name), Privilege::Select)?;
                if mode == LockMode::Exclusive {
                    tenant.check_privilege(db, Some(&name), Privilege::Insert)?;
                }
            }
        }
        // Drain earlier writers in a fixed order. Keep all schema locks until the
        // complete set is visible, without retaining a snapshot between requests.
        let mut fence = EphemeralTxGuard::new(
            &self.txn_mgr,
            self.txn_mgr
                .begin_ephemeral(tenant, IsolationLevel::RepeatableRead, false)?,
        );
        for (name, &mode) in &requested {
            let schema = self
                .catalog
                .lock_table_schema(
                    tenant.tenant_id,
                    db,
                    name,
                    &mut fence,
                    self.txn_mgr.lock_manager(),
                    mode == LockMode::Exclusive,
                )
                .await?
                .ok_or_else(|| DbError::TableNotFound(name.clone()))?;
            if schema
                .indexes
                .iter()
                .any(|i| i.state == simpledb_catalog::IndexState::WriteOnly)
            {
                return Err(DbError::ServerBusy(format!(
                    "index build on '{name}' in progress"
                )));
            }
        }
        crate::session::set_table_locks(db, requested)?;
        Ok(ExecutionOutput::empty_ok(self.engine.visible_lsn()))
    }

    async fn execute_as_of_plan(
        &self,
        tenant: &TenantContext,
        opts: QueryRequestOpts,
        plan: Arc<CachedPlan>,
        params: &[Datum],
        as_of: Lsn,
    ) -> DbResult<ExecutionOutput> {
        if plan.kind != StatementKind::ReadOnly {
            return Err(DbError::ReadOnly);
        }
        let check_gc = || {
            let g = self.engine.min_retained_gc_ts();
            (as_of >= g).then_some(()).ok_or_else(|| {
                DbError::Storage(format!(
                    "as_of_lsn {as_of} precedes compacted GC watermark {g} (historical MVCC versions were pruned)"
                ))
            })
        };
        check_gc()?;
        if as_of > self.engine.visible_lsn() {
            self.engine
                .wait_for_lsn(as_of, self.replica_lsn_wait_timeout)
                .await?;
        }
        let timeout = self.effective_timeout(tenant, &opts, &plan);
        let mut out = self
            .run_in_ctx(
                tenant,
                &opts.database,
                as_of,
                true,
                None,
                &plan,
                params,
                timeout,
            )
            .await?;
        check_gc()?;
        self.engine.ensure_external_read_durable(as_of).await?;
        out.lsn = as_of;
        Ok(out)
    }

    async fn execute_interactive_tx_plan(
        &self,
        tenant: &TenantContext,
        opts: QueryRequestOpts,
        plan: Arc<CachedPlan>,
        params: &[Datum],
        tx_id: TxId,
    ) -> DbResult<ExecutionOutput> {
        struct Guard<'a> {
            tx: tokio::sync::OwnedMutexGuard<simpledb_txn::Transaction>,
            sp: usize,
            lock_sp: usize,
            nsp: usize,
            lm: &'a simpledb_txn::LockManager,
            ok: bool,
        }
        impl Drop for Guard<'_> {
            fn drop(&mut self) {
                self.tx.clear_statement_snapshot();
                if self.ok {
                    self.tx.lock_log.clear();
                } else {
                    self.tx.rollback_statement_with_savepoints(
                        self.sp,
                        self.lock_sp,
                        self.nsp,
                        self.lm,
                    );
                }
                self.tx.touch();
            }
        }
        let mut tx = self.txn_mgr.lock_tx(tenant.tenant_id, tx_id).await?;
        if tx.read_only && matches!(plan.kind, StatementKind::Write | StatementKind::Ddl) {
            return Err(DbError::ReadOnly);
        }
        let (sp, lock_sp, nsp, eff_ts) = (
            tx.savepoint(),
            tx.lock_savepoint(),
            tx.named_savepoint_len(),
            tx.begin_statement_snapshot(&self.engine),
        );
        let mut guard = Guard {
            tx,
            sp,
            lock_sp,
            nsp,
            lm: self.txn_mgr.lock_manager(),
            ok: false,
        };
        let timeout = self.effective_timeout(tenant, &opts, &plan);
        let res = self
            .run_in_ctx(
                tenant,
                &opts.database,
                eff_ts,
                false,
                Some(&mut guard.tx),
                &plan,
                params,
                timeout,
            )
            .await
            .map(|mut o| {
                guard.ok = true;
                o.executed_ddl = plan.kind == StatementKind::Ddl;
                o
            });
        let durable = guard.tx.max_observed_read_ts().max(eff_ts);
        drop(guard);
        if res.is_ok() {
            self.engine.ensure_external_read_durable(durable).await?;
        }
        res
    }

    async fn execute_ephemeral_tx_plan(
        &self,
        tenant: &TenantContext,
        opts: QueryRequestOpts,
        plan: Arc<CachedPlan>,
        params: &[Datum],
        mut idem_opt: OutIdem,
    ) -> DbResult<ExecutionOutput> {
        for attempt in 0..4u32 {
            let raw =
                self.txn_mgr
                    .begin_ephemeral(tenant, IsolationLevel::RepeatableRead, false)?;
            let mut tx = EphemeralTxGuard::new(&self.txn_mgr, raw);
            let stmt_ts = tx.begin_statement_snapshot(&self.engine);
            let timeout = self.effective_timeout(tenant, &opts, &plan);
            let run_res = self
                .run_in_ctx(
                    tenant,
                    &opts.database,
                    stmt_ts,
                    false,
                    Some(&mut tx),
                    &plan,
                    params,
                    timeout,
                )
                .await;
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
                Err(e) => {
                    tx.rollback();
                    return Err(e);
                }
            }
        }
        unreachable!()
    }

    pub async fn execute_batch_tx(
        &self,
        tenant: &TenantContext,
        database: &str,
        isolation: IsolationLevel,
        durability: Durability,
        statements: Vec<(String, Vec<Datum>)>,
        idempotency_key: Option<String>,
    ) -> DbResult<(Vec<ExecutionOutput>, Lsn)> {
        let idem = idempotency_key.map(|k| {
            (
                k,
                Box::new(|_: &[ExecutionOutput], _: Lsn| {
                    bytes::Bytes::from_static(b"{\"committed\":true}")
                }) as _,
            )
        });
        self.execute_batch_tx_with_idem_timeout(
            tenant, database, isolation, durability, statements, None, idem,
        )
        .await
    }

    pub async fn execute_batch_tx_with_idem(
        &self,
        tenant: &TenantContext,
        database: &str,
        isolation: IsolationLevel,
        durability: Durability,
        statements: Vec<(String, Vec<Datum>)>,
        idempotency: BatchIdem,
    ) -> DbResult<(Vec<ExecutionOutput>, Lsn)> {
        self.execute_batch_tx_with_idem_timeout(
            tenant,
            database,
            isolation,
            durability,
            statements,
            None,
            idempotency,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn execute_batch_tx_with_session(
        &self,
        tenant: &TenantContext,
        database: &str,
        isolation: IsolationLevel,
        durability: Durability,
        statements: Vec<(String, Vec<Datum>)>,
        timeout_ms: Option<u64>,
        session_id: Option<uuid::Uuid>,
        idempotency: BatchIdem,
    ) -> DbResult<(Vec<ExecutionOutput>, Lsn)> {
        self.with_session(
            tenant,
            session_id,
            self.execute_batch_tx_with_idem_timeout(
                tenant,
                database,
                isolation,
                durability,
                statements,
                timeout_ms,
                idempotency,
            ),
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn execute_batch_tx_with_idem_timeout(
        &self,
        tenant: &TenantContext,
        database: &str,
        isolation: IsolationLevel,
        durability: Durability,
        statements: Vec<(String, Vec<Datum>)>,
        timeout_ms: Option<u64>,
        idempotency: BatchIdem,
    ) -> DbResult<(Vec<ExecutionOutput>, Lsn)> {
        if self.engine.is_read_only() || tenant.is_read_only() {
            return Err(DbError::ReadOnly);
        }
        let max_ms = tenant.quota.max_query_timeout_ms.max(1);
        let batch_timeout = Duration::from_millis(
            timeout_ms
                .filter(|&m| m > 0)
                .map_or(max_ms, |m| m.min(max_ms)),
        );
        let batch_deadline = Instant::now() + batch_timeout;
        let batch_qos = QueryQos::new(
            tenant,
            batch_timeout,
            self.tenant_mem.counter_for(tenant.tenant_id),
        );
        let mut tx = EphemeralTxGuard::new(
            &self.txn_mgr,
            self.txn_mgr.begin_ephemeral(tenant, isolation, false)?,
        );
        let (snap_lsn, mut results, mut cur_db) = (
            tx.read_ts,
            Vec::with_capacity(statements.len()),
            database.to_string(),
        );
        for (sql, mut eff_params) in statements {
            batch_qos.check_deadline()?;
            let mut plan = self.parse_cached(&sql)?;
            if plan.parsed.extended.is_none() && plan.parsed.statements.is_empty() {
                results.push(ExecutionOutput::empty_ok(snap_lsn));
                continue;
            }
            if plan.parsed.statements.len() > 1 {
                return Err(DbError::SemanticError(
                    "each statement entry in /v1/tx/batch must contain a single SQL statement"
                        .into(),
                ));
            }
            let mut eff_db = cur_db.clone();
            match self.dispatch_prepared(tenant, &cur_db, &plan, &eff_params, false)? {
                PrepDispatch::Done => {
                    results.push(ExecutionOutput::empty_ok(snap_lsn));
                    continue;
                }
                PrepDispatch::Exec(entry, bound) => {
                    entry.exec_count.fetch_add(1, Ordering::Relaxed);
                    eff_params = bound;
                    eff_db = entry.database.clone();
                    plan = entry.plan.clone();
                }
                PrepDispatch::Normal => {}
            }
            let rem = batch_deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                return Err(DbError::QueryLimitExceeded(
                    "query execution timeout exceeded".into(),
                ));
            }
            let stmt_ms = plan
                .parsed
                .max_execution_time_ms
                .filter(|&m| m > 0)
                .map_or(max_ms, |m| m.min(max_ms));
            let stmt_ts = tx.begin_statement_snapshot(&self.engine);
            let run_res = self
                .run_in_ctx(
                    tenant,
                    &eff_db,
                    stmt_ts,
                    false,
                    Some(&mut tx),
                    &plan,
                    &eff_params,
                    rem.min(Duration::from_millis(stmt_ms)),
                )
                .await;
            tx.clear_statement_snapshot();
            let mut out = run_res?;
            let bytes: u64 = out
                .rows
                .iter()
                .map(|r| crate::qos::approx_row_bytes(r))
                .sum();
            batch_qos.try_alloc(bytes.saturating_add(64))?;
            out.executed_ddl = plan.kind == StatementKind::Ddl;
            if let Some(ndb) = &out.new_database {
                cur_db = ndb.clone();
            }
            results.push(out);
        }
        let idem = idempotency.map(|(k, fmt)| {
            (
                k,
                fmt(&results, self.engine.visible_lsn().saturating_add(1)),
            )
        });
        let commit_lsn = tx.commit(durability, idem).await?;
        for r in &mut results {
            r.lsn = commit_lsn;
        }
        Ok((results, commit_lsn))
    }
}
