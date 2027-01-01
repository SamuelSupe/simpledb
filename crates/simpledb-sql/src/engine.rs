use crate::cbo::AutoAnalyzeTracker;
use crate::executor::{self as ex, ExecCtx, ExecutionOutput};
use crate::expr::{EXPR_SESSION_CTX, ExprSessionCtx, RowScope, bind_params_in_expr, eval_expr, ident_name, object_name_last};
use crate::fast_read::{
    FastReadTemplate, compile_fast_read, execute_fast_lease_point_read,
    execute_fast_lease_range_read, execute_fast_read,
};
use crate::online_index::{IndexBuildJob, IndexJobRegistry, start_online_create_index_with_receipt};
use crate::parser::classify_statement;
use crate::parser::{ExtendedCommand as EC, ExtraCommand as XC, ParsedPartitionAdd, ParsedSql, StatementKind, classify_sql};
use crate::qos::{QueryQos, STATEMENT_MICROS, TenantMemRegistry};
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use simpledb_catalog::{CatalogManager, IndexState, TableSchema, TenantRegistry, TriggerEvent, TriggerTiming};
use simpledb_common::{
    ColumnMeta, DEFAULT_DATABASE, Datum, DbError as E, DbResult, Durability, IsolationLevel, Lsn,
    Privilege, TenantContext, TenantId, TxId, now_unix_secs, short_id,
};
use simpledb_storage::StorageEngine;
use simpledb_txn::{EphemeralTxGuard, LockManager, LockMode, Transaction, TxnManager};
use sqlparser::ast::{Expr, LockTableType as LT, ShowStatementFilter, Statement as St, Value, visit_expressions};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};
use tokio::sync::OwnedMutexGuard;
macro_rules! ret { (err $c:expr => $e:expr) => { if $c { return Err($e); } }; ($c:expr => $v:expr) => { if $c { return $v; } }; }
macro_rules! m_fns {
    ($s:ident;
     $(@a $av:vis fn $an:ident($($aa:ident:$at:ty),*) -> $ar:ty => $ab:expr;)*
     $(@s $(#[$sm:meta])* $sv:vis fn $sn:ident($($sa:ident:$st:ty),*) $(->$sr:ty)? => $sb:expr;)*
     $(@f $(#[$fm:meta])* $fv:vis async fn $fn:ident $(<$($fg:ident),*>)? ($($fa:ident:$ft:ty),*)
       $(->$fr:ty)? => $fb:expr;)*
     $(@b $t:ident, $db:ident, $iso:ident, $dur:ident, $bs:ident;
       $($(#[$bm:meta])* $bn:ident($($ba:ident:$bt:ty),*) => $bb:expr;)*)?) => {
        $($av fn $an($($aa: $at),*) -> $ar { $ab })*
        $($(#[$sm])* $sv fn $sn(&$s, $($sa: $st),*) $(-> $sr)? { $sb })*
        $($(#[$fm])* $fv async fn $fn $(<$($fg),*>)? (&$s, $($fa: $ft),*) $(-> $fr)? { $fb })*
        $($($(#[$bm])* pub async fn $bn(
            &$s, $t: &TenantContext, $db: &str, $iso: IsolationLevel, $dur: Durability, $bs: Vec<(String, Vec<Datum>)>, $($ba: $bt),*
        ) -> DbResult<(Vec<ExecutionOutput>, Lsn)> { $bb })*)?
    };
}
macro_rules! helpers {
    ($($v:vis fn $n:ident $(<$($g:ident),*>)? ($($a:ident:$t:ty),*) -> $r:ty => $b:expr;)*) => {
        $($v fn $n $(<$($g),*>)? ($($a: $t),*) -> $r { $b })*
    };
}
mod script;
#[derive(Serialize, Deserialize)]
pub struct IdemEnvelope<T = serde_json::Value> {
    pub h: String, pub b: T,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub script_step: bool,
}
const MAX_PREP: usize = 256;
const BATCH_TX_PK_PREFETCH_MAX: usize = 64;
const SINGLE_ERR: &str = "this operation requires a single SQL statement";
type Sk = StatementKind;
type OutIdem = Option<(String, Box<dyn FnOnce(&ExecutionOutput) -> bytes::Bytes + Send>)>;
type BatchFmt = Box<dyn FnOnce(&[ExecutionOutput], Lsn) -> bytes::Bytes + Send>;
type BatchIdem = Option<(String, BatchFmt)>;
type PrepDisp = Option<Option<(Arc<PreparedStmtEntry>, Vec<Datum>)>>;
#[derive(Debug, Clone)]
pub struct QueryRequestOpts {
    pub database: String, pub tx_id: Option<TxId>, pub session_id: Option<uuid::Uuid>, pub durability: Durability,
    pub min_lsn: Option<Lsn>, pub as_of_lsn: Option<Lsn>, pub idempotency_key: Option<String>, pub timeout_ms: Option<u64>,
    pub require_read_only: bool, pub tx_receipt_id: Option<String>,
}
impl Default for QueryRequestOpts {
    fn default() -> Self {
        Self {
            database: DEFAULT_DATABASE.into(), session_id: None, tx_id: None, durability: Durability::Sync,
            min_lsn: None, as_of_lsn: None, idempotency_key: None, timeout_ms: None, require_read_only: false, tx_receipt_id: None,
        }
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PreparedStmtInfo {
    pub stmt_id: String, pub database: String, pub param_count: usize, pub statement_kind: String, pub created_at_unix: u64, pub exec_count: u64,
}
static NEXT_ENGINE_ID: AtomicU64 = AtomicU64::new(1);
tokio::task_local! {
    pub(crate) static SCRIPT_ROW_COUNT: Arc<AtomicI64>;
}
pub(crate) struct CachedPlan(
    pub(crate) ParsedSql,
    pub(crate) StatementKind,
    Option<FastReadTemplate>,
    Option<crate::executor::fast_write::FastWriteTemplate>,
);
type TlsCache = std::cell::RefCell<Vec<(u64, Arc<str>, Arc<CachedPlan>)>>;
thread_local! { static TLS_PLAN_CACHE: TlsCache = Default::default(); }
// (stmt_id, database, sql, plan, param_count, created_at_unix, exec_count)
pub struct PreparedStmtEntry(String, String, String, Arc<CachedPlan>, usize, u64, AtomicU64);
impl PreparedStmtEntry {
    m_fns! { self; @s pub fn kind() -> StatementKind => self.3.1; @s pub fn database() -> &str => &self.1; @s pub fn stmt_id() -> &str => &self.0;
    @s pub fn sql() -> &str => &self.2; @s fn info() -> PreparedStmtInfo => PreparedStmtInfo {
        stmt_id: self.0.clone(), database: self.1.clone(), param_count: self.4, statement_kind: match self.3.1 {
        Sk::ReadOnly => "read_only", Sk::Write => "write", Sk::Ddl => "ddl",
        Sk::Prepared => "prepared", Sk::TxBegin { .. } => "tx_begin", Sk::TxCommit => "tx_commit",
        Sk::TxRollback => "tx_rollback", Sk::UseDatabase => "use_database", }.into(), created_at_unix: self.5, exec_count: self.6.load(Relaxed),
    }; }
}
struct StmtGuard<'a>(OwnedMutexGuard<Transaction>, (usize, usize, usize, usize), &'a LockManager, bool);
impl Drop for StmtGuard<'_> {
    fn drop(&mut self) {
        self.0.clear_statement_snapshot();
        if self.3 { self.0.clear_statement_lock_logs(); } else { let (a, b, c, d) = self.1; self.0.rollback_statement_explicit(a, b, c, d, self.2); }
        self.0.touch();
    }
}
helpers! {
    fn cached_plan(p: ParsedSql) -> Arc<CachedPlan> => {
        let k = match (&p.extended, &p.extra_command) {
            (Some(EC::RenameIndex { .. } | EC::SplitPartition { .. } | EC::CreateGlobalIndex { .. }), _)
            | (_, Some(
                XC::AlterTableKeys { .. }
                | XC::AlterTableConvertCharset { .. }
                | XC::AlterTableIndexVisibility { .. }
                | XC::AlterTableTruncatePartition { .. }
                | XC::AlterTableDropPartition { .. }
                | XC::AlterTableAddPartition { .. }
                | XC::AnalyzeTables { .. }
            )) => Sk::Ddl,
            (Some(_), _) | (_, Some(_)) => Sk::ReadOnly,
            (None, None) => p.statements.first().map_or(Sk::ReadOnly, classify_statement),
        };
        let fast = (k == Sk::ReadOnly && p.extended.is_none() && p.extra_command.is_none() && p.show_where.is_none())
            .then(|| compile_fast_read(&p)).flatten();
        let fast_w = (k == Sk::Write && p.extended.is_none() && p.extra_command.is_none())
            .then(|| crate::executor::fast_write::compile_fast_write(&p)).flatten();
        Arc::new(CachedPlan(p, k, fast, fast_w))
    };
    fn active_session_id(opts_sid: Option<uuid::Uuid>) -> Option<uuid::Uuid> =>
        opts_sid.or_else(|| crate::session::ACTIVE.try_with(|(_, id, _)| *id).ok());
    fn conn_id_for_session(sid: Option<uuid::Uuid>) -> u64 =>
        sid.map(|id| { let (hi, lo) = id.as_u64_pair(); (hi ^ lo).max(1) }).unwrap_or(1);
    fn pkey(t: &TenantContext, sid: Option<uuid::Uuid>, id: &str) -> (TenantId, String, Option<uuid::Uuid>, String) =>
        (t.tenant_id, t.principal.clone(), sid, id.to_ascii_lowercase());
    fn no_prep(id: &str) -> E => E::SemanticError(format!("prepared statement '{id}' does not exist"));
    fn to_err() -> E => E::QueryLimitExceeded("query execution timeout exceeded".into());
    fn step_env<T>(h: String, b: T) -> IdemEnvelope<T> => IdemEnvelope { h, b, script_step: true };
    fn check_single(p: &CachedPlan, msg: &str) -> DbResult<bool> => (p.0.statements.len() <= 1)
            .then_some(p.0.extended.is_some() || p.0.extra_command.is_some() || !p.0.statements.is_empty())
            .ok_or_else(|| E::SemanticError(msg.into()));
    fn count_placeholders(stmt: &St) -> usize => {
        let (mut mx, mut qm) = (0usize, 0usize); let _ = visit_expressions(stmt, |e| {
            if let Expr::Value(v) = e && let Value::Placeholder(p) = &v.value {
                qm += usize::from(p == "?"); mx = mx.max(p.strip_prefix('$').and_then(|s| s.parse().ok()).unwrap_or(0));
            }
            std::ops::ControlFlow::<()>::Continue(())
        }); qm.max(mx)
    };
    fn clamp_to(t: &TenantContext, a: Option<u64>, b: Option<u64>) -> Duration =>
        Duration::from_millis([a, b].into_iter().flatten().filter(|&m| m > 0).fold(t.quota.max_query_timeout_ms.clamp(1, 86_400_000), u64::min));
    fn remaining_time(dl: Instant) -> DbResult<Duration> => Some(dl.saturating_duration_since(Instant::now()))
            .filter(|r| !r.is_zero()).ok_or_else(to_err);
    fn is_table_lock(p: &CachedPlan) -> bool => matches!(p.0.statements.as_slice(), [St::LockTables { .. } | St::UnlockTables]);
    fn is_strict_dml_write_stmt(stmt: Option<&St>, dml_ignore: bool) -> bool => {
        if dml_ignore {
            return false;
        }
        match stmt {
            Some(St::Insert(ins)) => !ins.ignore,
            Some(St::Update(_)) => true,
            Some(St::Query(q)) => match q.body.as_ref() {
                sqlparser::ast::SetExpr::Insert(St::Insert(ins)) => !ins.ignore,
                sqlparser::ast::SetExpr::Update(_) => true,
                _ => false,
            },
            _ => false,
        }
    };
    fn out_mem_bytes(o: &ExecutionOutput, meta: bool) -> u64 => {
        let rb: u64 = o.rows.iter().map(|r| crate::qos::approx_row_bytes(r)).sum(); ret!(!meta => rb.saturating_add(64));
        let cs = std::mem::size_of::<ColumnMeta>(); let m: usize = o.columns.iter().map(|c| c.name.len() + c.data_type.len() + cs).sum();
        rb.saturating_add((m + std::mem::size_of::<ExecutionOutput>()) as u64)
    };
}
async fn with_timeout<T>(d: Duration, f: impl Future<Output = DbResult<T>>) -> DbResult<T> { tokio::time::timeout(d, f).await.map_err(|_| to_err())? }
async fn with_timeout_or_cancel<T>(
    d: Duration,
    aq: Option<&crate::qos::ActiveQueryHandle>,
    f: impl Future<Output = DbResult<T>>,
) -> DbResult<T> {
    let Some(h) = aq else {
        return with_timeout(d, f).await;
    };
    let notified = h.notify.notified();
    tokio::pin!(notified);
    notified.as_mut().enable();
    if h.cancel.load(std::sync::atomic::Ordering::Acquire) {
        return Err(E::QueryCancelled("query execution was interrupted".into()));
    }
    tokio::select! {
        biased;
        _ = &mut notified => Err(E::QueryCancelled("query execution was interrupted".into())),
        res = tokio::time::timeout(d, f) => res.map_err(|_| to_err())?,
    }
}
/// Process-level shared SQL parse/plan cache (e.g. shared across all mounted LogStreams on a
/// Multi-LS DataNode to avoid N_LS x 64 MiB off-budget plan caches).
#[derive(Clone)]
pub struct SharedPlanCache {
    cache: Arc<moka::sync::Cache<String, Arc<CachedPlan>>>,
    hits: Arc<AtomicU64>,
    misses: Arc<AtomicU64>,
}
impl SharedPlanCache {
    pub fn new(max_bytes: u64) -> Self {
        let cap = max_bytes.max(1 << 20);
        Self {
            cache: Arc::new(
                moka::sync::Cache::builder()
                    .weigher(|k: &String, _| k.len().saturating_mul(4).clamp(256, u32::MAX as usize) as u32)
                    .max_capacity(cap)
                    .build(),
            ),
            hits: Arc::new(AtomicU64::new(0)),
            misses: Arc::new(AtomicU64::new(0)),
        }
    }
    pub fn stats(&self) -> (u64, u64, u64) {
        (
            self.cache.entry_count(),
            self.hits.load(Relaxed),
            self.misses.load(Relaxed),
        )
    }
}

/// Optional distributed execution at the authenticated statement boundary.
/// Returning None delegates to the physical SQL executor on the same storage snapshot.
#[async_trait::async_trait]
pub trait DistributedQuery: Send + Sync {
    async fn dispatch(&self, tenant: &TenantContext, opts: &QueryRequestOpts,
        raw: &str, parsed: &ParsedSql, params: &[Datum], qos: QueryQos)
        -> DbResult<Option<ExecutionOutput>>;
}
pub struct SqlEngine {
    pub distributed: std::sync::OnceLock<Arc<dyn DistributedQuery>>,
    pub statement_stats: std::sync::OnceLock<Arc<dyn crate::qos::StatementStatsProvider>>,
    pub sessions: Arc<crate::session::Sessions>, cfg: (u64, usize, Duration), eng: Arc<dyn StorageEngine>, txn: Arc<TxnManager>,
    cat: Arc<CatalogManager>, ten: Arc<TenantRegistry>,
    plans: SharedPlanCache, prep: DashMap<(TenantId, String, Option<uuid::Uuid>, String), Arc<PreparedStmtEntry>>,
    last_row_counts: DashMap<(TenantId, uuid::Uuid), i64>,
    tmem: Arc<TenantMemRegistry>, auto: Arc<AutoAnalyzeTracker>, jobs: Arc<IndexJobRegistry>,
    active_queries: Arc<crate::qos::ActiveQueryRegistry>,
}
impl SqlEngine {
    #[allow(clippy::too_many_arguments)]
    pub fn new_with_shared_resources(
        eng: Arc<dyn StorageEngine>, txn: Arc<TxnManager>, cat: Arc<CatalogManager>, ten: Arc<TenantRegistry>, blob_inline: usize, lsn_wait_ms: u64,
        global_budget: Option<Arc<simpledb_common::GlobalMemoryBudget>>, shared_plans: Option<SharedPlanCache>,
    ) -> Arc<Self> {
        Self::new_with_tenant_memory(eng, txn, cat, ten, blob_inline, lsn_wait_ms, TenantMemRegistry::new_with_global_budget(global_budget), shared_plans)
    }
    /// Share tenant accounting between the SQL coordinator and its local cells.
    #[allow(clippy::too_many_arguments)]
    pub fn new_with_tenant_memory(
        eng: Arc<dyn StorageEngine>, txn: Arc<TxnManager>, cat: Arc<CatalogManager>, ten: Arc<TenantRegistry>, blob_inline: usize, lsn_wait_ms: u64,
        tmem: Arc<TenantMemRegistry>, shared_plans: Option<SharedPlanCache>,
    ) -> Arc<Self> {
        let sessions = Arc::new(crate::session::Sessions::new(cat.table_locks.clone(), tmem.clone())); let auto = AutoAnalyzeTracker::new_with_gates(&txn, &ten);
        let (id, wt) = (NEXT_ENGINE_ID.fetch_add(1, Relaxed), Duration::from_millis(lsn_wait_ms)); let cfg = (id, blob_inline, wt);
        let plans = shared_plans.unwrap_or_else(|| SharedPlanCache::new(64 << 20));
        let (prep, last_row_counts, jobs, active_queries) = (DashMap::new(), DashMap::new(), Arc::default(), crate::qos::ActiveQueryRegistry::new());
        Arc::new(Self {
            sessions, cfg, eng, txn, cat, ten, plans, prep, last_row_counts, tmem, auto, jobs, active_queries,
            distributed: Default::default(), statement_stats: Default::default(),
        })
    }
    m_fns! { self; @a pub fn new(
        eng: Arc<dyn StorageEngine>, txn: Arc<TxnManager>, cat: Arc<CatalogManager>, ten: Arc<TenantRegistry>, blob_inline: usize, lsn_wait_ms: u64
    ) -> Arc<Self> => Self::new_with_shared_resources(eng, txn, cat, ten, blob_inline, lsn_wait_ms, None, None);
    @a pub fn new_with_global_budget(
        eng: Arc<dyn StorageEngine>, txn: Arc<TxnManager>, cat: Arc<CatalogManager>, ten: Arc<TenantRegistry>, blob_inline: usize, lsn_wait_ms: u64,
        global_budget: Option<Arc<simpledb_common::GlobalMemoryBudget>>
    ) -> Arc<Self> => Self::new_with_shared_resources(eng, txn, cat, ten, blob_inline, lsn_wait_ms, global_budget, None);
    @s pub fn shares_plan_cache_with(other: &Self) -> bool => Arc::ptr_eq(&self.plans.cache, &other.plans.cache);
    @s pub fn plan_cache_stats() -> (u64, u64, u64) => self.plans.stats();
    @s pub fn active_session_count() -> usize => self.sessions.active_count();
    @s pub fn active_queries() -> &Arc<crate::qos::ActiveQueryRegistry> => &self.active_queries;
    @s pub fn active_query_count() -> usize => self.active_queries.active_count();
    @s pub fn list_active_queries(tenant_filter: Option<TenantId>) -> Vec<crate::qos::ActiveQueryInfo> => self.active_queries.list(tenant_filter);
    @s pub fn kill_query(query_id: u64, caller_tenant: Option<TenantId>) -> DbResult<bool> => self.active_queries.kill(query_id, caller_tenant, None);
    @s pub fn cancel_tenant_queries(tid: TenantId) => self.active_queries.cancel_tenant(tid);
    @s pub fn storage() -> &Arc<dyn StorageEngine> => &self.eng;
    @s pub fn txn_manager() -> &Arc<TxnManager> => &self.txn; @s pub fn catalog() -> &Arc<CatalogManager> => &self.cat;
    @s pub fn tenants() -> &Arc<TenantRegistry> => &self.ten; @s pub fn auto_analyze() -> &Arc<AutoAnalyzeTracker> => &self.auto;
    @s pub fn tenant_memory_in_use(tid: TenantId) -> u64 => self.tmem.in_use_bytes(tid);
    @s pub fn tenant_mem_counter(tid: TenantId) -> Arc<AtomicU64> => self.tmem.counter_for(tid);
    @s pub fn global_mem_budget() -> Option<Arc<simpledb_common::GlobalMemoryBudget>> => self.tmem.global_budget();
    @s pub fn cancel_tenant_index_jobs(tid: TenantId) => for e in self.jobs.iter() {
        if e.tenant_id == tid { e.cancel.store(true, std::sync::atomic::Ordering::Release); }
    }; @s pub fn clear_session_prepared(tid: TenantId, session_id: uuid::Uuid) => {
        self.prep.retain(|(t, _, sid, _), _| !(*t == tid && *sid == Some(session_id)));
        self.last_row_counts.remove(&(tid, session_id));
    }; @s pub fn close_session(t: &TenantContext, session_id: uuid::Uuid) -> DbResult<()> => {
        self.sessions.close(t, session_id)?;
        self.clear_session_prepared(t.tenant_id, session_id);
        Ok(())
    }; @s pub fn remove_tenant_sessions(tid: TenantId) => {
        self.prep.retain(|(t, _, _, _), _| *t != tid);
        self.last_row_counts.retain(|(t, _), _| *t != tid);
        self.sessions.remove_tenant(tid);
    };
    @s pub fn remove_tenant_state(tid: TenantId) => {
        self.cancel_tenant_queries(tid);
        self.cancel_tenant_index_jobs(tid); self.jobs.retain(|_, j| j.tenant_id != tid);
        self.sessions.remove_tenant(tid); self.tmem.remove_tenant(tid);
        self.prep.retain(|(t, _, _, _), _| *t != tid);
        self.last_row_counts.retain(|(t, _), _| *t != tid);
        self.cat.invalidate_tenant_caches(tid); self.auto.remove_tenant(tid); self.txn.remove_tenant(tid);
    }; @s pub fn list_index_jobs() -> Vec<IndexBuildJob> => self.jobs.iter().map(|e| e.value().clone()).collect();
    @s pub fn deallocate_prepared(t: &TenantContext, id: &str) -> DbResult<bool> =>
        self.deallocate_prepared_for_session(t, active_session_id(None), id);
    @s pub fn deallocate_prepared_for_session(t: &TenantContext, sid: Option<uuid::Uuid>, id: &str) -> DbResult<bool> =>
        Ok(self.prep.remove(&pkey(t, sid, id)).is_some());
    @s pub fn get_prepared_entry(t: &TenantContext, id: &str) -> DbResult<Arc<PreparedStmtEntry>> =>
        self.get_prepared_entry_for_session(t, active_session_id(None), id);
    @s pub fn get_prepared_entry_for_session(t: &TenantContext, sid: Option<uuid::Uuid>, id: &str) -> DbResult<Arc<PreparedStmtEntry>> =>
        self.prep.get(&pkey(t, sid, id)).map(|e| e.value().clone()).ok_or_else(|| no_prep(id));
    @s pub fn get_prepared_kind(t: &TenantContext, id: &str) -> Option<StatementKind> =>
        self.get_prepared_kind_for_session(t, active_session_id(None), id);
    @s pub fn get_prepared_kind_for_session(t: &TenantContext, sid: Option<uuid::Uuid>, id: &str) -> Option<StatementKind> =>
        self.prep.get(&pkey(t, sid, id)).map(|e| e.value().3.1);
    @s pub fn list_prepared_statements(t: &TenantContext) -> Vec<PreparedStmtInfo> =>
        self.list_prepared_statements_for_session(t, active_session_id(None));
    @s pub fn list_prepared_statements_for_session(t: &TenantContext, sid: Option<uuid::Uuid>) -> Vec<PreparedStmtInfo> =>
        self.prep.iter().filter(|e| e.key().0 == t.tenant_id && e.key().1 == t.principal && e.key().2 == sid).map(|e| e.value().info()).collect();
    @s pub fn is_create_index_sql(sql: &str) -> bool => self.parse_cached(sql).ok()
        .is_some_and(|p| matches!(p.0.statements.as_slice(), [St::CreateIndex(_)]));
    @s pub fn prepare_statement(t: &TenantContext, db: &str, name: Option<String>, sql: &str) -> DbResult<PreparedStmtInfo> =>
        self.prepare_statement_for_session(t, active_session_id(None), db, name, sql);
    @s pub fn prepare_statement_for_session(t: &TenantContext, sid: Option<uuid::Uuid>, db: &str, name: Option<String>, sql: &str) -> DbResult<PreparedStmtInfo> => {
        let plan = self.parse_cached(sql)?; let bad = plan.0.extended.is_none() && plan.0.extra_command.is_none() && plan.0.statements.len() != 1;
        ret!(err bad => E::SemanticError("PREPARE expects a single SQL statement".into())); self.store_prep(t, sid, db, name, sql.into(), plan)
    }; @s fn store_prep(t: &TenantContext, sid: Option<uuid::Uuid>, db: &str, name: Option<String>, sql: String, plan: Arc<CachedPlan>) -> DbResult<PreparedStmtInfo> => {
        const MAX_PREP_BYTES_PER_TENANT: usize = 16 << 20;
        // Prune prepared statements belonging to expired/reaped sessions for this tenant.
        self.prep.retain(|(tid_k, _, sopt, _), _| {
            *tid_k != t.tenant_id || sopt.is_none_or(|id| self.sessions.has_session(id))
        });
        let id = name.filter(|s| !s.trim().is_empty()).unwrap_or_else(|| short_id("ps_", 12)); let (key, tid) = (pkey(t, sid, &id), t.tenant_id);
        let (mut cnt, mut bytes) = (0usize, 0usize); let replacing = self.prep.contains_key(&key); for e in self.prep.iter() {
            if e.key().0 == tid { cnt += 1; if e.key() != &key { bytes = bytes.saturating_add(e.value().2.len().saturating_add(256)); } }
        }
        let over = !replacing && cnt >= MAX_PREP; let (s, pc) = (&t.tenant_slug, plan.0.statements.first().map_or(0, count_placeholders));
        let m = format!("tenant '{s}' exceeded max prepared statements ({MAX_PREP})"); ret!(err over => E::QueryLimitExceeded(m));
        let new_bytes = bytes.saturating_add(sql.len().saturating_add(256));
        let bm = format!("tenant '{s}' exceeded max prepared statement memory ({MAX_PREP_BYTES_PER_TENANT} bytes)");
        ret!(err new_bytes > MAX_PREP_BYTES_PER_TENANT => E::QueryLimitExceeded(bm));
        let e = PreparedStmtEntry(id, db.into(), sql, plan, pc, now_unix_secs(), 0u64.into()); let info = e.info();
        self.prep.insert(key, Arc::new(e)); Ok(info)
    }; @s fn expr_ctx(t: &TenantContext, sid: Option<uuid::Uuid>) -> ExprSessionCtx => {
        let sess_cid = crate::session::conn_id();
        let conn_id = if sess_cid > 0 {
            sess_cid
        } else if let Some(id) = sid && let Ok(c) = self.sessions.conn_id(t, id) && c > 0 {
            c
        } else {
            conn_id_for_session(sid)
        };
        let client_host = crate::session::client_host().or_else(|| {
            sid.and_then(|id| self.sessions.client_host(t, id).ok().flatten())
        });
        let last_row_count = sid
            .and_then(|id| self.last_row_counts.get(&(t.tenant_id, id)).map(|v| *v))
            .or_else(|| SCRIPT_ROW_COUNT.try_with(|a| a.load(Relaxed)).ok())
            .unwrap_or_else(crate::session::last_affected_rows);
        ExprSessionCtx {
            principal: t.principal.clone(),
            client_host,
            conn_id,
            last_row_count,
        }
    }; @s fn record_row_count(t: &TenantContext, sid: Option<uuid::Uuid>, plan: &CachedPlan, out: &ExecutionOutput) => {
        let rc = match plan.1 {
            Sk::Write => Some(out.rows_affected as i64),
            Sk::Ddl => Some(0),
            Sk::ReadOnly if matches!(plan.0.statements.first(), Some(St::Query(_))) => Some(-1),
            _ => None,
        };
        if let Some(rc) = rc {
            if let Some(id) = sid {
                self.last_row_counts.insert((t.tenant_id, id), rc);
            }
            crate::session::record_affected_rows(rc);
            let _ = SCRIPT_ROW_COUNT.try_with(|a| a.store(rc, Relaxed));
        }
    }; @s fn record_raw_row_count(t: &TenantContext, sid: Option<uuid::Uuid>, rc: i64) => {
        if let Some(id) = sid {
            self.last_row_counts.insert((t.tenant_id, id), rc);
        }
        crate::session::record_affected_rows(rc);
        let _ = SCRIPT_ROW_COUNT.try_with(|a| a.store(rc, Relaxed));
    }; @s pub fn session_no_backslash_escapes(tid: TenantId, sid: Option<uuid::Uuid>) -> bool =>
        sid.is_some_and(|id| self.sessions.has_no_backslash_escapes(tid, id));
    @s pub fn resolve_sql_exec_kind(t: &TenantContext, sql: &str) -> StatementKind => self.eff_kind(t, sql, &mut HashMap::new());
    @s pub fn resolve_batch_has_write(t: &TenantContext, sqls: &[&str]) -> bool => {
        let mut loc = HashMap::new(); sqls.iter().any(|&s| matches!(self.eff_kind(t, s, &mut loc), Sk::Write | Sk::Ddl))
    }; @s fn eff_kind(t: &TenantContext, sql: &str, loc: &mut HashMap<String, Sk>) -> Sk => {
        let k = classify_sql(sql); ret!(k != Sk::Prepared => k);
        let Ok(plan) = self.parse_cached(sql) else { return Sk::Write; }; let (mut worst, lc) = (Sk::Prepared, |s: &str| s.to_ascii_lowercase());
        for stmt in &plan.0.statements {
            match stmt {
                St::Prepare { name, statement, .. } => { loc.insert(lc(&name.value), classify_statement(statement)); }
                St::Deallocate { name, .. } => { loc.remove(&lc(&name.value)); }
                o => {
                    let eff = match o {
                        St::Execute { name: Some(n), .. } => {
                            let k = lc(&object_name_last(n)); loc.get(&k).copied().or_else(|| self.get_prepared_kind(t, &k)).unwrap_or(Sk::Write)
                        }
                        _ => classify_statement(o),
                    }; ret!(eff == Sk::Ddl => Sk::Ddl); if eff == Sk::Write { worst = Sk::Write; }
                }
            }
        }
        worst
    }; @s fn dispatch_prep(t: &TenantContext, db: &str, as_of: bool, plan: &CachedPlan, p: &[Datum]) -> DbResult<PrepDisp> => {
        let [stmt] = plan.0.statements.as_slice() else { return Ok(None); };
        let sid = active_session_id(None);
        match stmt {
            St::Prepare { .. } | St::Deallocate { .. } if as_of => Err(E::ReadOnly), St::Prepare { name, statement, .. } => {
                let mut ps = plan.0.clone();
                (ps.statements, ps.extended, ps.partition_clause, ps.show_where, ps.extra_command, ps.extended_partition) =
                    (vec![(**statement).clone()], None, None, None, None, None);
                self.store_prep(t, sid, db, Some(ident_name(name)), statement.to_string(), cached_plan(ps))?; Ok(Some(None))
            }
            St::Deallocate { name, .. } => {
                let pn = ident_name(name); self.prep.remove(&pkey(t, sid, &pn)).map(|_| Some(None)).ok_or_else(|| no_prep(&pn))
            }
            St::Execute { name, parameters, using, .. } => {
                let pn = name.as_ref().map(object_name_last).ok_or_else(|| E::SyntaxError("EXECUTE missing statement name".into()))?;
                let ex = parameters.iter().chain(using.iter().map(|u| &u.expr)); let (empty, mut cur) = (RowScope::default(), 0);
                let now = chrono::Utc::now().timestamp_micros();
                let ectx = self.expr_ctx(t, sid);
                let mut b = crate::mysql_funcs::STMT_RAND_STATE.sync_scope(
                    std::cell::RefCell::new(HashMap::new()),
                    || {
                        EXPR_SESSION_CTX.sync_scope(ectx, || {
                            STATEMENT_MICROS.sync_scope(now, || {
                                ex.map(|e| {
                                    let mut pe = e.clone();
                                    bind_params_in_expr(&mut pe, p, &mut cur)?;
                                    eval_expr(&pe, &[], &empty)
                                })
                                .collect::<DbResult<Vec<_>>>()
                            })
                        })
                    },
                )?; if b.is_empty() { b.extend_from_slice(p); }
                Ok(Some(Some((self.get_prepared_entry_for_session(t, sid, &pn)?, b))))
            }
            _ => Ok(None),
        }
    }; @s fn parse_cached(sql: &str) -> DbResult<Arc<CachedPlan>> => {
        const MAX_CACHED_PLAN_SQL_BYTES: usize = 16_384;
        if sql.len() > MAX_CACHED_PLAN_SQL_BYTES || crate::expr::no_backslash_escapes() {
            return Ok(cached_plan(crate::parser::parse_mysql_sql(sql)?));
        }
        let id = self.cfg.0; let hit = TLS_PLAN_CACHE.with(|c| { c.borrow().iter().find(|x| x.0 == id && x.1.as_ref() == sql).map(|x| x.2.clone()) });
        if let Some(p) = hit { self.plans.hits.fetch_add(1, Relaxed); return Ok(p); }
        let plan = if let Some(p) = self.plans.cache.get(sql) { self.plans.hits.fetch_add(1, Relaxed); p } else {
            self.plans.misses.fetch_add(1, Relaxed);
            let p = cached_plan(crate::parser::parse_mysql_sql(sql)?); self.plans.cache.insert(sql.into(), p.clone()); p
        }; TLS_PLAN_CACHE.with(|c| { let mut b = c.borrow_mut(); if b.len() >= 8 { b.remove(0); } b.push((id, Arc::from(sql), plan.clone())); });
        Ok(plan)
    }; @s pub(crate) fn parse_cached_for_stream(sql: &str) -> DbResult<Arc<CachedPlan>> => self.parse_cached(sql);
    @s fn check_writable(t: &TenantContext) -> DbResult<()> => (!(self.eng.is_read_only() || t.is_read_only())).then_some(()).ok_or(E::ReadOnly);
    @s fn empty_ok() -> ExecutionOutput => ExecutionOutput::empty_ok(self.eng.visible_lsn());
    @s fn begin_eph(t: &TenantContext, iso: IsolationLevel) -> DbResult<EphemeralTxGuard<'_>> =>
        Ok(EphemeralTxGuard::new(&self.txn, self.txn.begin_ephemeral(t, iso, false)?));
    @s fn collect_batch_tx_prefetch_keys(
        t: &TenantContext, cur_db: &str, stmts: &[(String, Vec<Datum>)]
    ) -> Vec<bytes::Bytes> => {
        if !(2..=BATCH_TX_PK_PREFETCH_MAX).contains(&stmts.len()) {
            return Vec::new();
        }
        let ep = self.eng.tenant_catalog_meta(t.tenant_id).0;
        let mut pkeys = Vec::with_capacity(stmts.len().min(BATCH_TX_PK_PREFETCH_MAX));
        for (sql, p_orig) in stmts {
            if pkeys.len() >= BATCH_TX_PK_PREFETCH_MAX {
                break;
            }
            let normalized = p_orig.is_empty().then(|| normalize_oltp_literals(sql)).flatten();
            let (eff_sql, eff_p): (&str, &[Datum]) = match &normalized {
                Some((s, ps)) => (s.as_str(), ps.as_slice()),
                None => (sql.as_str(), p_orig.as_slice()),
            };
            if let Ok(pl) = self.parse_cached(eff_sql)
                && let Some(tpl) = pl.3.as_ref()
                && let Some(rk) = ex::fast_write::extract_fast_pk_row_key(
                    tpl,
                    t.tenant_id,
                    ep,
                    cur_db,
                    eff_p,
                )
            {
                pkeys.push(rk);
            }
        }
        if pkeys.len() >= 2 && pkeys.len() <= BATCH_TX_PK_PREFETCH_MAX {
            pkeys
        } else {
            Vec::new()
        }
    };
    @f async fn with_session_to<T>(
        t: &TenantContext, sid: Option<uuid::Uuid>, to: Duration, f: impl Future<Output = DbResult<T>>
    ) -> DbResult<T> => match sid {
        None => f.await, Some(_) if self.eng.is_read_only() => Err(E::ReadOnly), Some(id) => self.sessions.run(t, id, to, f).await,
    }; @f pub async fn recover_orphan_write_only_indexes() -> DbResult<usize> =>
        crate::online_index::recover_orphan_write_only_indexes(self.eng.clone(), self.txn.clone(),
            self.cat.clone(), self.ten.clone(), self.jobs.clone(), self.tmem.clone(), self.cfg.1).await;
    @f pub async fn execute_prepared(t: &TenantContext, o: QueryRequestOpts, id: &str, p: &[Datum]) -> DbResult<ExecutionOutput> => {
        let sid = active_session_id(o.session_id);
        let entry = self.get_prepared_entry_for_session(t, sid, id)
            .or_else(|e| if sid.is_some() { self.get_prepared_entry_for_session(t, None, id) } else { Err(e) })?;
        self.execute_prepared_entry_with_idem(t, o, entry, p, None).await
    };
    @f pub async fn execute_prepared_entry_with_idem(
        t: &TenantContext, opts: QueryRequestOpts, e: Arc<PreparedStmtEntry>, p: &[Datum], idem: OutIdem
    ) -> DbResult<ExecutionOutput> => {
        e.6.fetch_add(1, Relaxed); let o = QueryRequestOpts { database: e.1.clone(), ..opts };
        self.execute_plan_with_idem(t, o, e.3.clone(), p, idem, &e.2).await
    }; @f pub async fn execute_create_index_online(t: &TenantContext, db: &str, sql: &str, a: bool)
        -> DbResult<ExecutionOutput> => self.execute_create_index_online_with_idem(t, db, sql, a, None, None).await;
    @f pub async fn execute_create_index_online_with_idem(
        t: &TenantContext, db: &str, sql: &str, async_mode: bool, timeout_ms: Option<u64>, idem: OutIdem
    ) -> DbResult<ExecutionOutput> => self.execute_create_index_online_with_receipt(t, db, sql, async_mode, timeout_ms, idem, None).await;
    @f #[allow(clippy::too_many_arguments)] pub async fn execute_create_index_online_with_receipt(
        t: &TenantContext, db: &str, sql: &str, async_mode: bool, timeout_ms: Option<u64>, idem: OutIdem, receipt: Option<String>
    ) -> DbResult<ExecutionOutput> => {
        self.eng.ensure_snapshot().await?;
        self.check_writable(t)?; let plan = self.parse_cached(sql)?;
        crate::dist_plan::check_parsed_not_internal_gidx(&plan.0)?; let ci = match plan.0.statements.as_slice() {
            [St::CreateIndex(ci)] => ci.clone(), [_] => return Err(E::SyntaxError("expected CREATE INDEX statement".into())),
            _ => return Err(E::SemanticError(SINGLE_ERR.into())),
        }; let (eff_db, tname) = ex::resolve_db_and_table(db, &ci.table_name)?;
        t.check_privilege(&eff_db, Some(&tname), Privilege::Ddl)?; let mk = move |j: &IndexBuildJob, lsn: Lsn| {
            let mut o = ExecutionOutput::empty_ok(lsn); o.executed_ddl = true; if async_mode {
                let cm = |n: &str| ColumnMeta::simple(n, "VARCHAR"); o.columns = [cm("job_id"), cm("state")].into();
                o.rows = vec![[&j.job_id, &j.state].map(|s| Datum::String(s.clone())).into()];
            }
            o
        }; let mp = idem.map(|(k, f)| (k, Box::new(move |j: &IndexBuildJob, l: Lsn| f(&mk(j, l))) as _)); let fut = start_online_create_index_with_receipt(
            self.eng.clone(), self.txn.clone(), self.cat.clone(), self.ten.clone(), self.jobs.clone(), self.tmem.counter_for(t.tenant_id), t.clone(),
            eff_db.into_owned(), ci, plan.0.inverted_index_hint, self.cfg.1, async_mode, mp, receipt,
        );
        let fut = async {
            if let Some(secs) = crate::session::lock_wait_timeout_override_secs() {
                simpledb_txn::SESSION_LOCK_WAIT_TIMEOUT_MS
                    .scope(secs.saturating_mul(1000), fut)
                    .await
            } else {
                fut.await
            }
        };
        let (job, lsn) = with_timeout(clamp_to(t, timeout_ms, plan.0.max_execution_time_ms), fut).await?; Ok(mk(&job, lsn))
    }; @f pub async fn describe_prepared_sql(
        tenant: &TenantContext, db: &str, sql: &str, session_id: Option<uuid::Uuid>
    ) -> DbResult<(usize, Vec<ColumnMeta>)> => {
        self.describe_prepared_sql_with_tx(tenant, db, sql, session_id, None).await
    }; @f pub async fn describe_prepared_sql_with_tx(
        tenant: &TenantContext, db: &str, sql: &str, session_id: Option<uuid::Uuid>, tx_id: Option<TxId>
    ) -> DbResult<(usize, Vec<ColumnMeta>)> => {
        let d = self.describe_prepared_sql_full(tenant, db, sql, session_id, tx_id).await?;
        Ok((d.param_count, d.columns))
    }; @f pub async fn describe_prepared_sql_full(
        tenant: &TenantContext, db: &str, sql: &str, session_id: Option<uuid::Uuid>, tx_id: Option<TxId>
    ) -> DbResult<crate::describe::PreparedSqlDescription> => {
        let fut = crate::describe::describe_prepared_sql_inner(self, tenant, db, sql, session_id, tx_id);
        match session_id {
            Some(sid) => self.sessions.scope_readonly(tenant, sid, fut).await,
            None => fut.await,
        }
    }; @f pub async fn try_execute_stream(
        t: &TenantContext, opts: &QueryRequestOpts, sql: &str, p: &[Datum]
    ) -> DbResult<Option<crate::stream_scan::StreamSelectHandle>> => {
        crate::mysql_funcs::scope_stmt_rand(crate::stream_scan::try_start_stream_select(
            &self.eng, &self.txn, &self.cat, &self.ten, &self.tmem, self.cfg.1, self.cfg.2, self, t, opts, sql, p,
        )).await
    }; @f pub async fn execute(t: &TenantContext, opts: QueryRequestOpts, sql: &str, p: &[Datum]) -> DbResult<ExecutionOutput> => {
        let no_bs = self.session_no_backslash_escapes(t.tenant_id, opts.session_id)
            || crate::expr::no_backslash_escapes();
        if let Some(parts) = crate::parser::split_sql_statements_ext(sql, no_bs)? {
            let mut out = ExecutionOutput::empty_ok(0); Box::pin(self.execute_script(t, opts, &parts, p, None, &mut out)).await?; return Ok(out);
        }
        self.execute_with_idem(t, opts, sql, p, None).await
    }; @f pub async fn execute_with_idem(
        t: &TenantContext, opts: QueryRequestOpts, sql: &str, p: &[Datum], idem: OutIdem
    ) -> DbResult<ExecutionOutput> => {
        let (mut opts, mut idem) = (opts, idem); let (sid, sto) = (opts.session_id.take(), clamp_to(t, opts.timeout_ms, None));
        self.with_session_to(t, sid, sto, async move {
            if p.is_empty()
                && opts.tx_id.is_none()
                && opts.as_of_lsn.is_none()
                && !opts.require_read_only
                && let Some(batch) = ex::fast_write::try_parse_fast_batch_insert(sql)
            {
                crate::dist_plan::check_not_internal_gidx(&batch.table)?;
                let fast_out: DbResult<Option<ExecutionOutput>> = Box::pin(async {
                    let (e, tid, db) = (&self.eng, t.tenant_id, opts.database.as_str());
                    if self.distributed.get().is_some()
                        && idem.is_none()
                        && opts.idempotency_key.is_none()
                    {
                        self.check_writable(t)?;
                        let rid = opts.tx_receipt_id.as_deref().unwrap_or("");
                        let stmt_micros = chrono::Utc::now().timestamp_micros();
                        let ectx = self.expr_ctx(t, active_session_id(None));
                        if let Some(out) = crate::mysql_funcs::scope_stmt_rand(
                            EXPR_SESSION_CTX.scope(
                                ectx,
                                crate::qos::CURRENT_DATABASE.scope(
                                    db.to_owned(),
                                    crate::qos::STATEMENT_MICROS.scope(
                                        stmt_micros,
                                        crate::session::scope_dml_write(
                                            true,
                                            Box::pin(ex::fast_write::try_execute_fast_batch_insert_direct(
                                                &batch,
                                                e,
                                                &self.cat,
                                                t,
                                                db,
                                                rid,
                                                opts.min_lsn.unwrap_or(0),
                                            )),
                                        ),
                                    ),
                                ),
                            ),
                        )
                        .await?
                        {
                            return Ok(Some(out));
                        }
                    }
                    e.ensure_snapshot().await?;
                    if let Some(m) = opts.min_lsn { e.wait_for_lsn(m, self.cfg.2).await?; }
                    self.check_writable(t)?;
                    let aq = self.active_queries.register(crate::qos::ActiveQueryMeta {
                        tenant_id: tid,
                        tenant_slug: t.tenant_slug.clone(),
                        database: opts.database.clone(),
                        principal: t.principal.clone(),
                        session_id: sid.map(|id| id.to_string()),
                        tx_id: None,
                        trace_id: crate::qos::current_trace_id(),
                        sql: sql.to_owned(),
                    });
                    let to = clamp_to(t, opts.timeout_ms, None);
                    let terminal = idem.is_none() && opts.idempotency_key.is_none();
                    let deadline = Instant::now() + to;
                    for att in 1..=16u64 {
                        if aq.cancel.load(std::sync::atomic::Ordering::Acquire) {
                            return Err(E::QueryCancelled("query execution was interrupted".into()));
                        }
                        let remaining = remaining_time(deadline)?;
                        let mut tx = self.begin_eph(t, IsolationLevel::RepeatableRead)?;
                        if let Some(ref rid) = opts.tx_receipt_id {
                            tx.set_commit_receipt(rid.clone());
                            if terminal { tx.allow_conditional_insert(); }
                        }
                        let ts = tx.begin_statement_snapshot(e);
                        let scoped = self.txn.scoped_storage(tid);
                        let qos = QueryQos::new_with_global(t, remaining, self.tmem.counter_for(tid), self.tmem.global_budget());
                        let (_, pc_hits, pc_misses) = self.plans.stats();
                        let ctx = ExecCtx {
                            engine: e, scoped: &scoped, lock_mgr: self.txn.lock_manager(),
                            catalog: &self.cat, tenants: &self.ten, tenant: t, database: db, snapshot_lsn: ts, is_as_of: false,
                            blob_inline_threshold: self.cfg.1, inverted_index_hint: false, dml_ignore: false, view_depth: 0,
                            trigger_depth: 0, query_depth: 0, qos: &qos, auto_analyze: Some(&self.auto),
                            active_queries: Some(&self.active_queries), statement_stats: self.statement_stats.get(),
                            active_txns: self.txn.active_txn_count(), plan_cache_stats: (pc_hits, pc_misses),
                        };
                        let ectx = self.expr_ctx(t, active_session_id(None));
                        let res = crate::mysql_funcs::scope_stmt_rand(
                            EXPR_SESSION_CTX.scope(
                                ectx,
                                crate::qos::CURRENT_DATABASE.scope(
                                    db.to_owned(),
                                    crate::qos::STATEMENT_MICROS.scope(
                                        qos.statement_micros,
                                        crate::session::scope_dml_write(
                                            true,
                                            Box::pin(ex::fast_write::execute_fast_batch_insert(&ctx, &mut tx, &batch)),
                                        ),
                                    ),
                                ),
                            ),
                        )
                        .await;
                        tx.clear_statement_snapshot();
                        match res {
                            Ok(Some(mut out)) => {
                                let idm = idem.take().map(|(k, f)| (k, f(&out)));
                                let commit = tx.commit(opts.durability, idm);
                                out.lsn = if terminal {
                                    simpledb_storage::engine::FINAL_DML.scope((), commit).await?
                                } else { commit.await? };
                                return Ok(Some(out));
                            }
                            Ok(None) => {
                                tx.rollback();
                                return Ok(None);
                            }
                            Err(E::WriteConflict(_)) if att < 16 => {
                                tx.rollback();
                                let delay = Duration::from_millis((att * 2).min(16));
                                tokio::time::sleep(delay.min(remaining_time(deadline)?)).await;
                            }
                            Err(err) => return Err(err),
                        }
                    }
                    unreachable!()
                })
                .await;
                if let Some(out) = fast_out? {
                    self.record_raw_row_count(t, active_session_id(None), out.rows_affected as i64);
                    return Ok(out);
                }
            }
            let normalized = p.is_empty().then(|| normalize_oltp_literals(sql)).flatten();
            let (eff_sql, eff_params): (&str, &[Datum]) = match &normalized {
                Some((s, ps)) => (s.as_str(), ps.as_slice()),
                None => (sql, p),
            };
            let plan = self.parse_cached(eff_sql)?; match self.dispatch_prep(t, &opts.database, opts.as_of_lsn.is_some(), &plan, eff_params)? {
                Some(None) => Ok(self.empty_ok()), Some(Some((e, b))) => Box::pin(self.execute_prepared_entry_with_idem(t, opts, e, &b, idem)).await,
                None => Box::pin(self.execute_plan_with_idem(t, opts, plan, eff_params, idem, eff_sql)).await,
            }
        }).await
    }; @f pub async fn draft_partitioned_table(t: &TenantContext, db: &str, name: &str, sql: &str) -> DbResult<TableSchema> => {
        let p = self.parse_cached(sql)?; let ok = p.0.extended.is_none() && matches!(&p.0.statements[..], [St::CreateTable(_)]);
        ret!(err !ok => E::Unsupported("expected a single CREATE TABLE".into()));
        let raw = self.txn.begin_ephemeral_internal(t, IsolationLevel::RepeatableRead, false)?; let mut tx = EphemeralTxGuard::new(&self.txn, raw);
        self.run_tx(t, db, &mut tx, &p, &[], clamp_to(t, None, p.0.max_execution_time_ms), None).await?;
        self.cat.get_table(t.tenant_id, db, name, Some(&*tx)).await?.ok_or_else(|| E::Internal("missing table draft".into()))
    };
    @f #[allow(clippy::too_many_arguments)] async fn run_tx(t: &TenantContext, db: &str, tx: &mut Transaction, p: &CachedPlan, ps: &[Datum], d: Duration, aq: Option<&crate::qos::ActiveQueryHandle>) -> DbResult<ExecutionOutput> => {
        let ts = tx.begin_statement_snapshot(&self.eng); let res = self.exec(t, db, (ts, false, d), Some(tx), p, ps, aq).await;
        tx.clear_statement_snapshot(); res
    }; @f async fn exec_extra(
        ctx: &ExecCtx<'_>, tx: Option<&mut Transaction>, cmd: XC
    ) -> DbResult<ExecutionOutput> => {
        let lsn = tx.as_deref().map_or(ctx.snapshot_lsn, |t| t.read_ts);
        let cat_lsn = ctx.catalog_lsn(tx.as_deref());
        match cmd {
            XC::AlterTableKeys { database, table, enable: _ } => {
                crate::dist_plan::check_not_internal_gidx(&table)?;
                let eff_db = database.as_deref().unwrap_or(ctx.database);
                ctx.tenant.check_privilege(eff_db, Some(&table), Privilege::Ddl)?;
                let exists = crate::session::has_temp_table(eff_db, &table)
                    || self.cat.get_table_at(ctx.tenant.tenant_id, eff_db, &table, tx.as_deref(), cat_lsn).await?.is_some();
                if !exists {
                    return Err(E::TableNotFound(table));
                }
                Ok(ExecutionOutput::empty_ok(lsn))
            }
            XC::AlterTableConvertCharset { database, table, charset, collation } => {
                let tx = tx.ok_or(E::ReadOnly)?;
                let eff_db = database.as_deref().unwrap_or(ctx.database);
                let lctx = ExecCtx { database: eff_db, ..*ctx };
                ex::execute_alter_table_convert_charset(&lctx, tx, &table, &charset, collation.as_deref()).await
            }
            XC::AlterTableIndexVisibility { database, table, index_name, visible } => {
                let tx = tx.ok_or(E::ReadOnly)?;
                let eff_db = database.as_deref().unwrap_or(ctx.database);
                let lctx = ExecCtx { database: eff_db, ..*ctx };
                ex::execute_alter_table_index_visibility(&lctx, tx, &table, &index_name, visible).await
            }
            XC::AlterTableTruncatePartition { database, table, partitions } => {
                let tx = tx.ok_or(E::ReadOnly)?;
                let eff_db = database.as_deref().unwrap_or(ctx.database);
                let lctx = ExecCtx { database: eff_db, ..*ctx };
                ex::execute_alter_table_truncate_partition(&lctx, tx, &table, &partitions).await
            }
            XC::AlterTableDropPartition { database, table, partitions, if_exists } => {
                let tx = tx.ok_or(E::ReadOnly)?;
                let eff_db = database.as_deref().unwrap_or(ctx.database);
                let lctx = ExecCtx { database: eff_db, ..*ctx };
                ex::execute_alter_table_drop_partition(&lctx, tx, &table, &partitions, if_exists).await
            }
            XC::AlterTableAddPartition { database, table, if_not_exists, partitions } => {
                crate::dist_plan::check_not_internal_gidx(&table)?;
                let eff_db = database.as_deref().unwrap_or(ctx.database);
                ctx.tenant.check_privilege(eff_db, Some(&table), Privilege::Ddl)?;
                let tx = tx.ok_or(E::ReadOnly)?;
                let lctx = ExecCtx { database: eff_db, ..*ctx };
                let Some(schema) = self.cat.get_table_with_partition_at(ctx.tenant.tenant_id, eff_db, &table, Some(tx), None).await? else {
                    return Err(E::TableNotFound(table));
                };
                let Some(ref pspec) = schema.partition else {
                    return Err(E::SemanticError("partition management on a not partitioned table is not possible".into()));
                };
                let int_col = simpledb_catalog::ColumnDef {
                    col_id: 0,
                    name: String::new(),
                    data_type: simpledb_common::DataType::BigInt,
                    declared_type: None,
                    nullable: false,
                    default_expr_sql: None,
                    on_update_precision: None,
                    auto_increment: false,
                    generated: None,
                    collation: simpledb_common::Collation::Utf8mb4Bin,
                    comment: None,
                };
                let mut additions = Vec::with_capacity(partitions.len());
                for item in partitions {
                    match (item, &pspec.strategy) {
                        (ParsedPartitionAdd::Range { name, bounds }, simpledb_catalog::PartitionStrategy::Range { column, .. }) => {
                            if bounds.len() != 1 {
                                return Err(E::SyntaxError(format!("ADD PARTITION '{name}' expected 1 bound, got {}", bounds.len())));
                            }
                            let ci = schema.column_index(column).ok_or_else(|| E::ColumnNotFound(column.clone()))?;
                            let ub = bounds[0].as_deref().map(|s| crate::dist_plan::eval_range_bound_sql(s, &schema.columns[ci])).transpose()?;
                            additions.push((name, ex::PartitionAddSpec::Range(ub)));
                        }
                        (ParsedPartitionAdd::Range { name, bounds }, simpledb_catalog::PartitionStrategy::RangeExpr { .. }) => {
                            if bounds.len() != 1 {
                                return Err(E::SyntaxError(format!("ADD PARTITION '{name}' expected 1 bound, got {}", bounds.len())));
                            }
                            let ub = bounds[0].as_deref().map(|s| crate::dist_plan::eval_range_bound_sql(s, &int_col)).transpose()?;
                            additions.push((name, ex::PartitionAddSpec::Range(ub)));
                        }
                        (ParsedPartitionAdd::Range { name, bounds }, simpledb_catalog::PartitionStrategy::RangeColumns { columns, .. }) => {
                            if bounds.len() != columns.len() {
                                return Err(E::SyntaxError(format!("ADD PARTITION '{name}' bound count ({}) != column count ({})", bounds.len(), columns.len())));
                            }
                            let mut ubs = Vec::with_capacity(bounds.len());
                            for (b, cname) in bounds.iter().zip(columns.iter()) {
                                let ci = schema.column_index(cname).ok_or_else(|| E::ColumnNotFound(cname.clone()))?;
                                ubs.push(b.as_deref().map(|s| crate::dist_plan::eval_range_bound_sql(s, &schema.columns[ci])).transpose()?);
                            }
                            additions.push((name, ex::PartitionAddSpec::RangeColumns(ubs)));
                        }
                        (ParsedPartitionAdd::List { name, tuples, is_default }, simpledb_catalog::PartitionStrategy::List { columns, .. }) => {
                            let mut vals = Vec::with_capacity(tuples.len());
                            for tup in tuples {
                                if tup.len() != columns.len() {
                                    return Err(E::SyntaxError(format!("ADD PARTITION '{name}' tuple width ({}) != column count ({})", tup.len(), columns.len())));
                                }
                                let mut row_v = Vec::with_capacity(tup.len());
                                for (s, cname) in tup.iter().zip(columns.iter()) {
                                    let ci = schema.column_index(cname).ok_or_else(|| E::ColumnNotFound(cname.clone()))?;
                                    row_v.push(crate::dist_plan::eval_range_bound_sql(s, &schema.columns[ci])?);
                                }
                                vals.push(row_v);
                            }
                            additions.push((name, ex::PartitionAddSpec::List { values: vals, is_default }));
                        }
                        (add, _) => {
                            let n = match add {
                                ParsedPartitionAdd::Range { name, .. } | ParsedPartitionAdd::List { name, .. } => name,
                            };
                            return Err(E::SemanticError(format!("ADD PARTITION '{n}' syntax does not match table partition strategy")));
                        }
                    }
                }
                ex::execute_alter_table_add_partition(&lctx, tx, &table, additions, if_not_exists).await
            }
            XC::AnalyzeTables { tables } => {
                use sqlparser::ast::{Ident, ObjectName, ObjectNamePart};
                let objs: Vec<ObjectName> = tables.into_iter().map(|(db_opt, tbl)| {
                    let mut parts = Vec::new();
                    if let Some(d) = db_opt {
                        parts.push(ObjectNamePart::Identifier(Ident::new(d)));
                    }
                    parts.push(ObjectNamePart::Identifier(Ident::new(tbl)));
                    ObjectName(parts)
                }).collect();
                ex::execute_analyze_tables(ctx, tx, objs).await
            }
            XC::ShowGrants { for_user } => {
                crate::info_schema::execute_show_grants(ctx, for_user.as_deref(), lsn).await
            }
            XC::ShowProcedureStatus { like: _, where_expr } | XC::ShowFunctionStatus { like: _, where_expr } => {
                let filt = where_expr.map(ShowStatementFilter::Where);
                crate::info_schema::execute_show_routine_status(filt.as_ref(), lsn)
            }
            XC::ShowEvents { database, like: _, where_expr } => {
                if let Some(ref d) = database && !ctx.tenant.can_see_database(d) {
                    return Err(E::Forbidden(format!("access denied to database '{d}'")));
                }
                let filt = where_expr.map(ShowStatementFilter::Where);
                crate::info_schema::execute_show_events(filt.as_ref(), lsn)
            }
            XC::ShowWarnings { errors_only, count_only, limit, offset } => {
                let filtered: Vec<_> = crate::session::get_warnings()
                    .into_iter()
                    .filter(|w| !errors_only || w.level.eq_ignore_ascii_case("Error"))
                    .collect();
                if count_only {
                    let col = if errors_only { "@@session.error_count" } else { "@@session.warning_count" };
                    Ok(crate::info_schema::simple_out(
                        vec![(col, "BIGINT")],
                        vec![vec![Datum::Int64(filtered.len() as i64)]],
                        lsn,
                    ))
                } else {
                    let iter = filtered.into_iter().skip(offset);
                    let rows: Vec<Vec<Datum>> = match limit {
                        Some(n) => iter.take(n).map(|w| vec![Datum::String(w.level), Datum::Int64(i64::from(w.code)), Datum::String(w.message)]).collect(),
                        None => iter.map(|w| vec![Datum::String(w.level), Datum::Int64(i64::from(w.code)), Datum::String(w.message)]).collect(),
                    };
                    Ok(crate::info_schema::simple_out(
                        vec![("Level", "VARCHAR"), ("Code", "INT"), ("Message", "TEXT")],
                        rows,
                        lsn,
                    ))
                }
            }
            XC::ShowCreateTrigger { database, name } => {
                let eff_db = database.as_deref().unwrap_or(ctx.database);
                if !ctx.tenant.can_see_database(eff_db) {
                    return Err(E::Forbidden(format!("access denied to database '{eff_db}'")));
                }
                fn has_db_wide_select(t: &TenantContext, db: &str) -> bool {
                    let own_custom = t.enforce_rbac || !t.grants.is_empty() || !t.rbac_roles.is_empty();
                    let own_ok = !own_custom
                        || t.grants.iter().any(|g| {
                            g.allows(Privilege::Select)
                                && g.matches_db(db)
                                && simpledb_common::is_rbac_wildcard(&g.table)
                        });
                    own_ok && t.privilege_ceiling.as_ref().is_none_or(|c| has_db_wide_select(c, db))
                }
                let has_db_select = has_db_wide_select(ctx.tenant, eff_db);
                let trs = self.cat.list_triggers_at(ctx.tenant.tenant_id, eff_db, tx.as_deref(), cat_lsn).await?;
                let tr = match trs
                    .into_iter()
                    .filter(|x| ctx.tenant.check_privilege(eff_db, Some(&x.table_name), Privilege::Select).is_ok())
                    .find(|x| x.name.eq_ignore_ascii_case(&name))
                {
                    Some(t) => t,
                    None if has_db_select => {
                        return Err(E::SemanticError(format!("Trigger '{name}' does not exist")));
                    }
                    None => {
                        return Err(E::Forbidden(format!(
                            "principal '{}' lacks Select privilege on trigger '{eff_db}.{name}'",
                            ctx.tenant.principal
                        )));
                    }
                };
                let timing = match tr.timing { TriggerTiming::Before => "BEFORE", TriggerTiming::After => "AFTER" };
                let event = match tr.event { TriggerEvent::Insert => "INSERT", TriggerEvent::Update => "UPDATE", TriggerEvent::Delete => "DELETE" };
                let esc = |s: &str| s.replace('`', "``");
                let body_clause = crate::triggers::format_trigger_body_compound(&tr.body_sql);
                let ddl = format!(
                    "CREATE DEFINER=`{}`@`%` TRIGGER `{}` {timing} {event} ON `{}` FOR EACH ROW {body_clause}",
                    esc(&ctx.tenant.principal),
                    esc(&tr.name),
                    esc(&tr.table_name)
                );
                let sql_mode = crate::session::sql_mode();
                let cs_client = crate::session::character_set_client();
                let coll_conn = crate::session::collation_connection().sql_name();
                let db_coll = crate::session::DEFAULT_UTF8MB4_COLLATION.sql_name();
                let row = vec![
                    Datum::String(tr.name),
                    Datum::String(sql_mode),
                    Datum::String(ddl),
                    Datum::String(cs_client),
                    Datum::String(coll_conn.into()),
                    Datum::String(db_coll.into()),
                    Datum::Null,
                ];
                Ok(crate::info_schema::simple_out(
                    vec![
                        ("Trigger", "VARCHAR"), ("sql_mode", "VARCHAR"), ("SQL Original Statement", "TEXT"),
                        ("character_set_client", "VARCHAR"), ("collation_connection", "VARCHAR"),
                        ("Database Collation", "VARCHAR"), ("Created", "TIMESTAMP"),
                    ],
                    vec![row],
                    lsn,
                ))
            }
        }
    }; @f #[allow(clippy::too_many_arguments)] async fn exec(
        t: &TenantContext, db: &str, mode: (Lsn, bool, Duration), tx: Option<&mut Transaction>, plan: &CachedPlan, p: &[Datum], aq: Option<&crate::qos::ActiveQueryHandle>
    ) -> DbResult<ExecutionOutput> => {
        let (lsn, as_of, to) = mode; let scoped = self.txn.scoped_storage(t.tenant_id);
        let mut qos = QueryQos::new_with_global(t, to, self.tmem.counter_for(t.tenant_id), self.tmem.global_budget());
        if let Some(h) = aq {
            qos = qos.with_cancel(h.cancel.clone());
            h.attach_mem(qos.mem_tracker());
        }
        let (_, pc_hits, pc_misses) = self.plans.stats();
        let ctx = ExecCtx {
            engine: &self.eng, scoped: &scoped, lock_mgr: self.txn.lock_manager(),
            catalog: &self.cat, tenants: &self.ten, tenant: t, database: db, snapshot_lsn: lsn, is_as_of: as_of, blob_inline_threshold: self.cfg.1,
            inverted_index_hint: plan.0.inverted_index_hint, dml_ignore: plan.0.dml_ignore, view_depth: 0, trigger_depth: 0,
            query_depth: 0, qos: &qos, auto_analyze: Some(&self.auto),
            active_queries: Some(&self.active_queries),
            statement_stats: self.statement_stats.get(),
            active_txns: self.txn.active_tenant_txn_count(t.tenant_id) as usize,
            plan_cache_stats: (pc_hits, pc_misses),
        };
        let sid = active_session_id(None);
        let ectx = self.expr_ctx(t, sid);
        let mut tx = tx;
        let fut = crate::mysql_funcs::scope_stmt_rand(EXPR_SESSION_CTX.scope(ectx, crate::qos::CURRENT_DATABASE.scope(db.to_owned(), STATEMENT_MICROS.scope(qos.statement_micros, Box::pin(async {
            if let Some(xc) = &plan.0.extra_command {
                return Box::pin(self.exec_extra(&ctx, tx, xc.clone())).await;
            }
            match &plan.0.extended {
                Some(EC::KillQuery { query_id }) if plan.0.kill_connection => {
                    let can_kill_others = ctx.tenant.is_tenant_admin();
                    let restrict = (!can_kill_others).then_some(ctx.tenant.principal.as_str());
                    let res_q = self.active_queries.kill(*query_id, Some(ctx.tenant.tenant_id), restrict);
                    let res_s = self.sessions.kill_by_conn_id(ctx.tenant.tenant_id, &ctx.tenant.principal, can_kill_others, *query_id);
                    let killed_q = matches!(res_q, Ok(true));
                    let killed_s = match res_s {
                        Ok(s) => s,
                        Err(e) => {
                            if !killed_q {
                                return Err(e);
                            }
                            None
                        }
                    };
                    if let Some(ksid) = killed_s {
                        self.active_queries.cancel_session(ctx.tenant.tenant_id, &ksid.to_string());
                        self.clear_session_prepared(ctx.tenant.tenant_id, ksid);
                    }
                    if !killed_q && killed_s.is_none() {
                        res_q?;
                        return Err(E::UnknownThreadId(*query_id));
                    }
                    Ok(ExecutionOutput::empty_ok(tx.as_deref().map_or(ctx.snapshot_lsn, |t| t.read_ts)))
                }
                Some(x) => {
                    Box::pin(ex::execute_extended_command_with_filter(&ctx, tx, x.clone(), plan.0.show_where.as_ref())).await
                }
                None => {
                    if let Some(tpl) = plan.3.as_ref()
                        && let Some(tx_mut) = tx.as_deref_mut()
                    {
                        let dml_write = is_strict_dml_write_stmt(plan.0.statements.first(), ctx.dml_ignore);
                        if let Some(out) = crate::session::scope_dml_write(
                            dml_write,
                            ex::fast_write::execute_fast_write(&ctx, tx_mut, tpl, p),
                        )
                        .await?
                        {
                            return Ok(out);
                        }
                    }
                    ex::execute_statement(&ctx, tx, plan.0.statements[0].clone(), p).await
                }
            }
        }))))); let mut out = with_timeout_or_cancel(to, aq, Box::pin(fut)).await?; out.executed_ddl = plan.1 == Sk::Ddl; out.exec_profile = Some(qos.summary());
        self.record_row_count(t, sid, plan, &out);
        Ok(out)
    }; @f async fn change_table_locks(t: &TenantContext, db: &str, stmt: &St) -> DbResult<ExecutionOutput> => {
        let ns = crate::session::ACTIVE.try_with(|_| ()).is_err();
        ret!(err ns => E::SemanticError("LOCK/UNLOCK TABLES requires X-DB-Session-ID".into())); let mut req = std::collections::BTreeMap::new();
        let _fence = if let St::LockTables { tables } = stmt {
            for tb in tables {
                let name = tb.table.value.to_ascii_lowercase();
                crate::dist_plan::check_not_internal_gidx(&name)?;
                let mode = match tb.lock_type {
                    LT::Read { .. } => LockMode::Shared, LT::Write { low_priority: false } => LockMode::Exclusive,
                    _ => return Err(E::Unsupported(format!("LOCK TABLES {tb}"))),
                }; let d = tb.alias.is_some() || req.insert(name.clone(), mode).is_some();
                ret!(err d => E::Unsupported("LOCK TABLES aliases or repeated tables".into()));
                t.check_privilege(db, Some(&name), Privilege::Select)?; let ex = mode == LockMode::Exclusive;
                if ex { t.check_privilege(db, Some(&name), Privilege::Insert)?; }
            }
            let mut fence = self.begin_eph(t, IsolationLevel::RepeatableRead)?; let lm = self.txn.lock_manager();
            if let Some(secs) = crate::session::lock_wait_timeout_override_secs() {
                fence.set_lock_wait_timeout_ms(Some(secs.saturating_mul(1000)));
            }
            simpledb_catalog::table_locks::REPLACING.scope(true, async {
                for (name, &mode) in &req {
                    if let Some(s) = self.cat.lock_table_schema(t.tenant_id, db, name, &mut fence, lm, mode == LockMode::Exclusive).await? {
                        ret!(err s.indexes.iter().any(|i| i.state == IndexState::WriteOnly) => E::ServerBusy(format!("index build on '{name}' in progress")));
                    } else if self.cat.get_view_at(t.tenant_id, db, name, Some(&fence), None).await?.is_some() {
                        ret!(err mode == LockMode::Exclusive => E::Unsupported(format!("LOCK TABLES {name} WRITE on a view is not supported")));
                    } else {
                        return Err(E::TableNotFound(name.clone()));
                    }
                } Ok::<_, E>(())
            }).await?; Some(fence)
        } else { None }; crate::session::set_table_locks(db, req)?; Ok(self.empty_ok())
    }; @f async fn check_ddl_privs(t: &TenantContext, db: &str, p: &ParsedSql) -> DbResult<()> => {
        use sqlparser::ast::{AlterTableOperation as Ao, ColumnOption as Co, CreateTableLikeKind as Lk, ObjectName as On, ObjectType as Ot, RenameTableNameKind as Rk, TableConstraint as Tc, visit_relations};
        use std::ops::ControlFlow::{Break, Continue};
        let (chk, obj) = (|d: &str, tb: Option<&str>| t.check_privilege(d, tb, Privilege::Ddl), |o: &On| { let (d, n) = ex::resolve_db_and_table(db, o)?; t.check_privilege(&d, Some(&n), Privilege::Ddl) });
        let sel_obj = |base_db: &str, o: &On| -> DbResult<()> {
            let (d, n) = ex::resolve_db_and_table(base_db, o)?;
            t.check_privilege(&d, Some(&n), Privilege::Select)
        };
        if let Some(EC::RenameIndex { database, table, .. } | EC::SplitPartition { database, table, .. } | EC::CreateGlobalIndex { database, table, .. }) = &p.extended { return chk(database.as_deref().unwrap_or(db), Some(table.as_str())); }
        match &p.extra_command {
            Some(
                XC::AlterTableKeys { database, table, .. }
                | XC::AlterTableConvertCharset { database, table, .. }
                | XC::AlterTableIndexVisibility { database, table, .. }
                | XC::AlterTableTruncatePartition { database, table, .. }
                | XC::AlterTableDropPartition { database, table, .. }
                | XC::AlterTableAddPartition { database, table, .. }
            ) => return chk(database.as_deref().unwrap_or(db), Some(table.as_str())),
            Some(XC::AnalyzeTables { tables }) => {
                for (d, tb) in tables {
                    chk(d.as_deref().unwrap_or(db), Some(tb.as_str()))?;
                }
                return Ok(());
            }
            _ => {}
        }
        match p.statements.first() {
            Some(St::CreateTable(x)) => {
                let (eff_db, tn) = ex::resolve_db_and_table(db, &x.name)?;
                chk(&eff_db, Some(&tn))?;
                if let Some(lk) = &x.like {
                    let src = match lk { Lk::Plain(l) | Lk::Parenthesized(l) => &l.name };
                    sel_obj(db, src)?;
                }
                if let Some(q) = &x.query
                    && let Break(err) = visit_relations(q.as_ref(), |n| match sel_obj(db, n) { Err(e) => Break(e), Ok(()) => Continue(()) })
                {
                    return Err(err);
                }
                for col in &x.columns {
                    for opt in &col.options {
                        if let Co::ForeignKey(fk) = &opt.option { sel_obj(&eff_db, &fk.foreign_table)?; }
                    }
                }
                for con in &x.constraints {
                    if let Tc::ForeignKey(fk) = con { sel_obj(&eff_db, &fk.foreign_table)?; }
                }
                Ok(())
            }
            Some(St::CreateIndex(x)) => obj(&x.table_name), Some(St::CreateView(x)) => obj(&x.name), Some(St::CreateTrigger(x)) => obj(&x.table_name), Some(St::Truncate(x)) => obj(ex::truncate_target(x)?),
            Some(St::CreateDatabase { db_name, .. }) => chk(&object_name_last(db_name), None), Some(St::DropTrigger(x)) => chk(&ex::resolve_db_and_table(db, &x.trigger_name)?.0, None), Some(St::Analyze(x)) => x.table_name.as_ref().map_or_else(|| chk(db, None), obj),
            Some(St::RenameTable(rs)) => rs.iter().try_for_each(|r| {
                let ((d, o), (nd, n)) = (ex::resolve_db_and_table(db, &r.old_name)?, ex::resolve_db_and_table(db, &r.new_name)?);
                if !d.eq_ignore_ascii_case(&nd) { return Err(E::Unsupported("cross-database RENAME TABLE is not supported".into())); }
                chk(&d, Some(&o))?; chk(&nd, Some(&n))
            }),
            Some(St::AlterTable(at)) => {
                let (d, tn) = ex::resolve_db_and_table(db, &at.name)?;
                chk(&d, Some(&tn))?;
                at.operations.iter().try_for_each(|op| match op {
                    Ao::RenameTable { table_name: Rk::As(n) | Rk::To(n) } => {
                        let (nd, nt) = ex::resolve_db_and_table(&d, n)?;
                        if !d.eq_ignore_ascii_case(&nd) { return Err(E::Unsupported("cross-database ALTER TABLE RENAME is not supported".into())); }
                        chk(&nd, Some(&nt))
                    }
                    Ao::AddColumn { column_def, .. } => column_def.options.iter().try_for_each(|opt| {
                        if let Co::ForeignKey(fk) = &opt.option { sel_obj(&d, &fk.foreign_table) } else { Ok(()) }
                    }),
                    Ao::AddConstraint { constraint: Tc::ForeignKey(fk), .. } => sel_obj(&d, &fk.foreign_table),
                    _ => Ok(()),
                })
            }
            Some(St::Drop { object_type: Ot::Database | Ot::Schema, names, .. }) => names.iter().try_for_each(|n| chk(&object_name_last(n), None)),
            Some(St::Drop { object_type: Ot::Table | Ot::View, names, .. }) => names.iter().try_for_each(obj), Some(St::Drop { object_type: Ot::Index, table: Some(tb), .. }) => obj(tb),
            Some(s @ (St::Drop { object_type: Ot::Index, table: None, .. } | St::AlterIndex { .. })) if t.has_custom_grants() => {
                for n in match s { St::Drop { names, .. } => names.as_slice(), St::AlterIndex { name, .. } => std::slice::from_ref(name), _ => &[] } {
                    let (d, i) = ex::resolve_db_and_table(db, n)?;
                    if matches!(s, St::Drop { .. }) && crate::session::find_temp_index_table(&d, &i).is_some() {
                        continue;
                    }
                    if chk(&d, None).is_ok() {
                        continue;
                    }
                    let visible_hit = self.cat.list_tables(t.tenant_id, &d, None).await.ok().is_some_and(|ts| {
                        ts.into_iter().any(|tb| {
                            chk(&d, Some(&tb.name)).is_ok()
                                && tb.indexes.iter().any(|x| x.name.eq_ignore_ascii_case(&i))
                        })
                    });
                    if !visible_hit {
                        return Err(E::Forbidden(format!(
                            "principal '{}' lacks Ddl privilege on '{d}.{i}'",
                            t.principal
                        )));
                    }
                } Ok(())
            }
            _ => Ok(()),
        }
    }; @f async fn execute_plan_with_idem(
        t: &TenantContext, opts: QueryRequestOpts, plan: Arc<CachedPlan>, p: &[Datum], idem: OutIdem, raw: &str
    ) -> DbResult<ExecutionOutput> => {
        let (mut opts, mut idem) = (opts, idem);
        let (sid, sto) = (opts.session_id.take(), clamp_to(t, opts.timeout_ms, plan.0.max_execution_time_ms));
        self.with_session_to(t, sid, sto, crate::session::scope_stateless_meta(Arc::default(), crate::mysql_funcs::scope_stmt_rand(async move {
            let is_show_warnings = matches!(plan.0.extra_command, Some(XC::ShowWarnings { .. }))
                || matches!(plan.0.statements.first(), Some(St::ShowVariable { variable })
                    if variable.iter().any(|i| i.value.eq_ignore_ascii_case("WARNINGS") || i.value.eq_ignore_ascii_case("ERRORS")));
            if !is_show_warnings {
                crate::session::clear_warnings();
            }
            let _ = crate::session::take_rows_changed();
            let _ = crate::session::take_tx_committed_implicitly();
            let res: DbResult<ExecutionOutput> = (Box::pin(async {
            let (e, txm, tid, db) = (&self.eng, &self.txn, t.tenant_id, opts.database.as_str());
            ret!(!check_single(&plan, SINGLE_ERR)? => Ok(self.empty_ok())); crate::dist_plan::check_parsed_not_internal_gidx(&plan.0)?;
            ret!(err (plan.0.partition_clause.is_some() || plan.0.extended_partition.is_some()) && self.distributed.get().is_none() => E::Unsupported("PARTITION BY requires a distributed Router".into()));
            let is_mut = matches!(plan.1, Sk::Write | Sk::Ddl);
            let busy = "statement requires write admission \
                (prepared statement changed concurrently) — retry request";
            ret!(err opts.require_read_only && is_mut => E::ServerBusy(busy.into()));
            let sess_max_exec = crate::session::max_execution_time_ms().filter(|&m| m > 0);
            let eff_hint_to = match (plan.0.max_execution_time_ms, sess_max_exec) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            };
            let to = clamp_to(t, opts.timeout_ms, eff_hint_to);
            // Zero-alloc standalone fast paths (skip ActiveQueryRegistry 5-String/2-Arc/DashMap overhead
            // when a sub-millisecond cached point SELECT or in-place PK UPDATE completes synchronously).
            if self.distributed.get().is_none()
                && opts.tx_id.is_none()
                && opts.as_of_lsn.is_none()
                && opts.min_lsn.is_none()
            {
                if plan.1 == Sk::ReadOnly
                    && let Some(tpl) = plan.2.as_ref()
                {
                    let ep = e.tenant_catalog_meta(tid).0;
                    if !tpl.needs_async_timeout(to, tid, db, ep) {
                        let first = plan.0.statements.first();
                        let rd = matches!(first, Some(St::Query(_)))
                            .then(|| txm.pin_readable_snapshot(None))
                            .flatten();
                        let (is_rd, snap) = (rd.is_some(), rd.unwrap_or_else(|| txm.pin_read_snapshot()));
                        let lsn = snap.read_ts();
                        let now = Instant::now();
                        let dl = now.checked_add(to).unwrap_or(now);
                        if let Some(mut out) = execute_fast_read(tpl, e, &self.cat, &self.tmem, t, db, lsn, p, dl).await? {
                            if is_rd { e.check_readable_snapshot()?; } else { e.ensure_external_read_durable(lsn).await?; }
                            out.lsn = lsn;
                            let n = out.rows.len() as u64;
                            out.exec_profile = Some(crate::qos::ExecProfileSummary {
                                scan_visible_rows: n,
                                scan_decoded_rows: n,
                                ..Default::default()
                            });
                            self.record_raw_row_count(t, active_session_id(None), -1);
                            return Ok(out);
                        }
                    }
                } else if plan.1 == Sk::Write
                    && idem.is_none()
                    && opts.idempotency_key.is_none()
                    && opts.tx_receipt_id.is_none()
                    && !plan.0.dml_ignore
                    && plan.0.extended.is_none()
                    && plan.0.extra_command.is_none()
                    && let Some(tpl) = plan.3.as_ref()
                {
                    self.check_writable(t)?;
                    let dml_write = is_strict_dml_write_stmt(plan.0.statements.first(), plan.0.dml_ignore);
                    if let Some(out) = crate::session::scope_dml_write(
                        dml_write,
                        ex::fast_write::try_execute_fast_single_write_standalone(
                            tpl, e, &self.cat, txm, self.auto_analyze(), t, db, p, opts.durability,
                        ),
                    )
                    .await?
                    {
                        self.record_raw_row_count(t, active_session_id(None), out.rows_affected as i64);
                        return Ok(out);
                    }
                }
            }
            let aq = self.active_queries.register(crate::qos::ActiveQueryMeta {
                tenant_id: tid,
                tenant_slug: t.tenant_slug.clone(),
                database: opts.database.clone(),
                principal: t.principal.clone(),
                session_id: sid.map(|id| id.to_string()),
                tx_id: opts.tx_id.map(|id| id.to_string()),
                trace_id: crate::qos::current_trace_id(),
                sql: raw.to_owned(),
            });
            if self.distributed.get().is_some()
                && plan.1 == Sk::ReadOnly
                && opts.tx_id.is_none()
                && opts.as_of_lsn.is_none()
                && let Some(tpl) = plan
                    .2
                    .as_ref()
                    .filter(|tpl| tpl.is_single_col_eq() || tpl.is_pk_range_limit())
            {
                let now = Instant::now();
                let dl = now.checked_add(to).unwrap_or(now);
                let ep = e.tenant_catalog_meta(tid).0;
                let need_to = tpl.needs_async_timeout(to, tid, db, ep);
                let fast = if tpl.is_single_col_eq() {
                    let f = Box::pin(execute_fast_lease_point_read(
                        tpl, e, &self.cat, &self.tmem, t, db, opts.min_lsn, p, dl,
                    ));
                    if need_to { with_timeout_or_cancel(to, Some(&aq), f).await? } else { f.await? }
                } else {
                    let f = Box::pin(execute_fast_lease_range_read(
                        tpl, e, &self.cat, &self.tmem, t, db, opts.min_lsn, p, dl,
                    ));
                    if need_to { with_timeout_or_cancel(to, Some(&aq), f).await? } else { f.await? }
                };
                if let Some(mut out) = fast {
                    let n = out.rows.len() as u64;
                    out.exec_profile = Some(crate::qos::ExecProfileSummary {
                        scan_visible_rows: n,
                        scan_decoded_rows: n,
                        ..Default::default()
                    });
                    return Ok(out);
                }
            }
            if self.distributed.get().is_some()
                && plan.1 == Sk::Write
                && opts.tx_id.is_none()
                && opts.as_of_lsn.is_none()
                && idem.is_none()
                && opts.idempotency_key.is_none()
                && !plan.0.dml_ignore
                && plan.0.extended.is_none()
                && let Some(tpl) = plan.3.as_ref()
            {
                self.check_writable(t)?;
                let rid = opts.tx_receipt_id.as_deref().unwrap_or("");
                let dml_write = is_strict_dml_write_stmt(plan.0.statements.first(), plan.0.dml_ignore);
                if let Some(out) = crate::session::scope_dml_write(
                    dml_write,
                    Box::pin(ex::fast_write::try_execute_fast_single_write_direct(
                        tpl,
                        e,
                        &self.cat,
                        t,
                        db,
                        p,
                        rid,
                        opts.min_lsn.unwrap_or(0),
                    )),
                )
                .await?
                {
                    return Ok(out);
                }
            }
            e.ensure_snapshot().await?;
            if let Some(m) = opts.min_lsn { e.wait_for_lsn(m, self.cfg.2).await?; }
            if is_mut { self.check_writable(t)?; }
            let mut tried_fast_read = false;
            if let Some(dispatch) = self.distributed.get() {
                if plan.1 == Sk::ReadOnly
                    && opts.tx_id.is_none()
                    && opts.as_of_lsn.is_none()
                    && let Some(tpl) = plan.2.as_ref().filter(|tpl| {
                        tpl.is_single_col_eq()
                            || (e.supports_partitioned_fast_read() && tpl.is_native_fast_read())
                    })
                {
                    tried_fast_read = true;
                    let rd = matches!(plan.0.statements.first(), Some(St::Query(_)))
                        .then(|| txm.pin_readable_snapshot(opts.min_lsn))
                        .flatten();
                    let (is_rd, snap) = (rd.is_some(), rd.unwrap_or_else(|| txm.pin_read_snapshot()));
                    let lsn = snap.read_ts();
                    let now = Instant::now();
                    let (c, m, dl) = (&self.cat, &self.tmem, now.checked_add(to).unwrap_or(now));
                    let f = Box::pin(execute_fast_read(tpl, e, c, m, t, db, lsn, p, dl));
                    let ep = e.tenant_catalog_meta(tid).0;
                    let fast = if tpl.needs_async_timeout(to, tid, db, ep) {
                        with_timeout_or_cancel(to, Some(&aq), f).await?
                    } else {
                        f.await?
                    };
                    if let Some(mut out) = fast {
                        if is_rd { e.check_readable_snapshot()?; } else { e.ensure_external_read_durable(lsn).await?; }
                        out.lsn = lsn;
                        let n = out.rows.len() as u64;
                        out.exec_profile = Some(crate::qos::ExecProfileSummary {
                            scan_visible_rows: n,
                            scan_decoded_rows: n,
                            ..Default::default()
                        });
                        return Ok(out);
                    }
                }
                // execute_with_idem may already have entered the session and
                // consumed opts.session_id before invoking this cached plan.
                let session_read = match (&plan.0.extended, plan.0.statements.first()) {
                    (Some(EC::ShowPartitions { database, table }), _) =>
                        crate::session::has_temp_table(database.as_deref().unwrap_or(db), table),
                    (_, Some(St::Query(query))) => crate::session::query_uses_temp(db, query),
                    _ => false,
                };
                if plan.0.partition_clause.is_some() || plan.0.extended_partition.is_some() || (plan.1 == Sk::ReadOnly && opts.tx_id.is_none() && !session_read && plan.0.extra_command.is_none() && !matches!(plan.0.statements.first(), Some(St::ShowCharset(_)))) {
                    let qos = QueryQos::new_with_global(t, to, self.tmem.counter_for(tid), self.tmem.global_budget())
                        .with_cancel(aq.cancel.clone());
                    aq.attach_mem(qos.mem_tracker());
                    let result = dispatch.dispatch(t, &opts, raw, &plan.0, p, qos.clone());
                    if let Some(mut output) = with_timeout_or_cancel(to, Some(&aq), result).await? {
                        if output.exec_profile.is_none() {
                            output.exec_profile = Some(qos.summary());
                        }
                        return Ok(output);
                    }
                }
            }
            if let Some(as_of) = opts.as_of_lsn {
                return Box::pin(async {
                    ret!(err plan.1 != Sk::ReadOnly => E::ReadOnly); let gc = || match e.min_retained_gc_ts() {
                        g if as_of < g => Err(E::Storage(format!(
                            "as_of_lsn {as_of} precedes compacted GC watermark {g} \
                             (historical MVCC versions were pruned)"
                        ))), _ => Ok(()),
                    }; gc()?; if as_of > e.visible_lsn() { e.wait_for_lsn(as_of, self.cfg.2).await?; }
                    let mut o = self.exec(t, db, (as_of, true, to), None, &plan, p, Some(&aq)).await?; gc()?;
                    e.ensure_external_read_durable(as_of).await?; o.lsn = as_of; Ok(o)
                }).await;
            }
            if is_table_lock(&plan) {
                let m = "issue LOCK/UNLOCK TABLES outside an interactive transaction"; ret!(err opts.tx_id.is_some() => E::Unsupported(m.into()));
                let lock_to = crate::session::lock_wait_timeout_override_secs()
                    .map_or(to, |secs| to.min(Duration::from_secs(secs)));
                let f = self.change_table_locks(t, db, &plan.0.statements[0]);
                return with_timeout_or_cancel(lock_to, Some(&aq), f).await.map_err(|e| match e {
                    E::QueryLimitExceeded(_) => E::LockWaitTimeout,
                    other => other,
                });
            }
            let first = plan.0.statements.first(); if let Some(tx_id) = opts.tx_id {
                if let Some(St::Truncate(tr)) = first { ex::truncate_target(tr)?; }
                let is_temp_ddl = matches!(first, Some(St::CreateTable(ct)) if ct.temporary)
                    || matches!(first, Some(St::Drop { object_type: sqlparser::ast::ObjectType::Table, temporary: true, .. }));
                if plan.1 == Sk::Ddl && !is_temp_ddl {
                    ret!(err txm.is_tx_read_only(tid, tx_id).await? => E::ReadOnlyTx); self.check_ddl_privs(t, db, &plan.0).await?;
                    txm.commit(tid, tx_id, opts.durability, None).await?;
                    crate::session::set_tx_committed_implicitly(true);
                } else {
                    return Box::pin(async {
                        let mut tx = with_timeout_or_cancel(to, Some(&aq), txm.lock_tx(tid, tx_id)).await?;
                        ret!(err tx.read_only && is_mut && !is_temp_ddl => E::ReadOnlyTx); let sp = (tx.savepoint(), tx.lock_savepoint(), tx.explicit_lock_savepoint(), tx.named_savepoint_len());
                        let ts = tx.begin_statement_snapshot(e); let mut g = StmtGuard(tx, sp, txm.lock_manager(), false);
                        let r = self.exec(t, db, (ts, false, to), Some(&mut *g.0), &plan, p, Some(&aq)).await; let dur = g.0.max_observed_read_ts().max(ts);
                        if r.is_ok() {
                            g.3 = true;
                        } else {
                            // CD-06: await remote lock release/downgrade BEFORE returning to caller
                            // so subsequent statements in the same tx cannot race with stale releases.
                            g.0.rollback_statement_async(sp.0, sp.1, txm.lock_manager()).await;
                        }
                        drop(g);
                        if matches!(r, Err(E::Deadlock)) {
                            let _ = txm.rollback(tid, tx_id).await;
                        }
                        if r.is_ok() { e.ensure_external_read_durable(dur).await?; }
                        r
                    }).await;
                }
            } else if matches!(plan.1, Sk::ReadOnly | Sk::UseDatabase) {
                let rd = matches!(first, Some(St::Query(_))).then(|| txm.pin_readable_snapshot(opts.min_lsn)).flatten();
                let (is_rd, snap) = (rd.is_some(), rd.unwrap_or_else(|| txm.pin_read_snapshot())); let lsn = snap.read_ts();
                let fast = if !tried_fast_read && let Some(tpl) = &plan.2 {
                    let now = Instant::now(); let (c, m, dl) = (&self.cat, &self.tmem, now.checked_add(to).unwrap_or(now));
                    let f = Box::pin(execute_fast_read(tpl, e, c, m, t, db, lsn, p, dl)); let ep = e.tenant_catalog_meta(tid).0;
                    if tpl.needs_async_timeout(to, tid, db, ep) { with_timeout_or_cancel(to, Some(&aq), f).await? } else { f.await? }
                } else { None }; let mut out = match fast {
                    Some(mut o) => {
                        let n = o.rows.len() as u64;
                        o.exec_profile = Some(crate::qos::ExecProfileSummary {
                            scan_visible_rows: n,
                            scan_decoded_rows: n,
                            ..Default::default()
                        });
                        o
                    }
                    None => self.exec(t, db, (lsn, false, to), None, &plan, p, Some(&aq)).await?,
                };
                if is_rd { e.check_readable_snapshot()?; } else { e.ensure_external_read_durable(lsn).await?; }
                out.lsn = lsn; return Ok(out);
            }
            Box::pin(async {
                // RR may invalidate a waiting writer's snapshot even after it
                // acquires the row lock. Restart only before commit dispatch.
                let terminal = idem.is_none() && opts.idempotency_key.is_none()
                    && plan.0.extended.is_none() && matches!(&plan.0.statements[..], [St::Insert(_) | St::Update(_) | St::Delete(_)]);
                let attempts = if matches!(plan.1, Sk::Write) { 16 } else { 4 };
                let deadline = Instant::now() + to;
                for att in 1..=attempts {
                    if aq.cancel.load(std::sync::atomic::Ordering::Acquire) {
                        return Err(E::QueryCancelled("query execution was interrupted".into()));
                    }
                    let remaining = remaining_time(deadline)?;
                    let mut tx = self.begin_eph(t, IsolationLevel::RepeatableRead)?;
                    if plan.1 == Sk::Ddl
                        && let Some(secs) = crate::session::lock_wait_timeout_override_secs()
                    {
                        tx.set_lock_wait_timeout_ms(Some(secs.saturating_mul(1000)));
                    }
                    if let Some(ref rid) = opts.tx_receipt_id {
                        tx.set_commit_receipt(rid.clone());
                        if terminal && !plan.0.dml_ignore && matches!(first, Some(St::Insert(_)))
                        { tx.allow_conditional_insert(); }
                    }
                    match self.run_tx(t, db, &mut tx, &plan, p, remaining, Some(&aq)).await {
                        Ok(mut out) => {
                            let idm = idem.take().map(|(k, f)| (k, f(&out)));
                            let commit = tx.commit(opts.durability, idm);
                            // All triggers have finished. Ordinary affected-row responses
                            // carry their own commit LSN and need no further SQL reads.
                            out.lsn = if terminal && out.columns.is_empty() && out.rows.is_empty() {
                                simpledb_storage::engine::FINAL_DML.scope((), commit).await?
                            } else { commit.await? };
                            return Ok(out);
                        }
                        Err(E::WriteConflict(_)) if att < attempts => {
                            tx.rollback();
                            if !is_show_warnings { crate::session::clear_warnings(); }
                            let _ = crate::session::take_rows_changed();
                            let delay = Duration::from_millis((att * 2).min(16));
                            tokio::time::sleep(delay.min(remaining_time(deadline)?)).await;
                        }
                        Err(e) => return Err(e),
                    }
                }
                unreachable!()
            }).await
            }) as std::pin::Pin<Box<dyn std::future::Future<Output = DbResult<ExecutionOutput>> + Send + '_>>).await;
            res.map(|mut out| {
                if out.rows_changed.is_none() {
                    out.rows_changed = crate::session::take_rows_changed();
                }
                if !is_show_warnings && out.warnings.is_empty() {
                    out.warnings = crate::session::get_warnings();
                }
                out.tx_committed_implicitly |= crate::session::take_tx_committed_implicitly();
                out
            })
        }))).await
    }; @b t, db, iso, dur, stmts; execute_batch_tx(key: Option<String>) => {
        let id = key.map(|k| {
            let b: BatchFmt = Box::new(|_: &[ExecutionOutput], _: Lsn| { bytes::Bytes::from_static(b"{\"committed\":true}") }); (k, b)
        }); self.execute_batch_tx_with_idem_timeout(t, db, iso, dur, stmts, None, id).await
    }; execute_batch_tx_with_idem(idem: BatchIdem) => self.execute_batch_tx_with_idem_timeout(t, db, iso, dur, stmts, None, idem).await;
    #[allow(clippy::too_many_arguments)]
    execute_batch_tx_with_session(to: Option<u64>, sid: Option<uuid::Uuid>, idem: BatchIdem) =>
        self.with_session_to(t, sid, clamp_to(t, to, None), self.execute_batch_tx_with_idem_timeout_receipt(t, db, iso, dur, stmts, to, idem, None)).await;
    #[allow(clippy::too_many_arguments)]
    execute_batch_tx_with_session_and_receipt(to: Option<u64>, sid: Option<uuid::Uuid>, idem: BatchIdem, receipt_id: Option<String>) =>
        self.with_session_to(t, sid, clamp_to(t, to, None), self.execute_batch_tx_with_idem_timeout_receipt(t, db, iso, dur, stmts, to, idem, receipt_id)).await;
    #[allow(clippy::too_many_arguments)]
    execute_batch_tx_with_idem_timeout(to_ms: Option<u64>, idem: BatchIdem) =>
        self.execute_batch_tx_with_idem_timeout_receipt(t, db, iso, dur, stmts, to_ms, idem, None).await;
    #[allow(clippy::too_many_arguments)]
    execute_batch_tx_with_idem_timeout_receipt(to_ms: Option<u64>, idem: BatchIdem, receipt_id: Option<String>) => {
        crate::session::scope_stateless_meta(Arc::default(), async move {
            self.check_writable(t)?;
            let mut idem = idem;
            let bm = "each statement entry in /v1/tx/batch must contain a single SQL statement";
            let max_to = clamp_to(t, to_ms, None);
            let aq = self.active_queries.register(crate::qos::ActiveQueryMeta {
                tenant_id: t.tenant_id,
                tenant_slug: t.tenant_slug.clone(),
                database: db.to_owned(),
                principal: t.principal.clone(),
                session_id: active_session_id(None).map(|id| id.to_string()),
                tx_id: None,
                trace_id: crate::qos::current_trace_id(),
                sql: format!("<tx batch {} statements>", stmts.len()),
            });
            let batch_deadline = Instant::now().checked_add(max_to).unwrap_or_else(Instant::now);
            for att in 0..16u32 {
                if aq.cancel.load(std::sync::atomic::Ordering::Acquire) {
                    return Err(E::QueryCancelled("query execution was interrupted".into()));
                }
                let rem = remaining_time(batch_deadline)?;
                let qos = QueryQos::new_with_global(t, rem, self.tmem.counter_for(t.tenant_id), self.tmem.global_budget())
                    .with_cancel(aq.cancel.clone());
                aq.attach_mem(qos.mem_tracker());
                let mut tx = self.begin_eph(t, iso)?;
                if let Some(ref rid) = receipt_id { tx.set_commit_receipt(rid.clone()); }
                let (snap, mut cur_db) = (tx.read_ts, db.to_owned());
                let pkeys = self.collect_batch_tx_prefetch_keys(t, &cur_db, &stmts);
                if !pkeys.is_empty() {
                    let _ = self.eng.prefetch_points(&pkeys, snap).await;
                }
                let mut res = Vec::with_capacity(stmts.len());
                let mut attempt_err = None;
                for (sql, p_orig) in &stmts {
                    if let Err(e) = qos.check_deadline() { attempt_err = Some(e); break; }
                    let normalized = p_orig.is_empty().then(|| normalize_oltp_literals(sql)).flatten();
                    let (eff_sql, mut p) = match normalized {
                        Some((s, ps)) => (std::borrow::Cow::Owned(s), ps),
                        None => (std::borrow::Cow::Borrowed(sql.as_str()), p_orig.clone()),
                    };
                    let mut plan = match self.parse_cached(&eff_sql) { Ok(pl) => pl, Err(e) => { attempt_err = Some(e); break; } };
                    let disp = match check_single(&plan, bm) {
                        Ok(true) => match crate::dist_plan::check_parsed_not_internal_gidx(&plan.0).and_then(|_| self.dispatch_prep(t, &cur_db, false, &plan, &p)) {
                            Ok(d) => d, Err(e) => { attempt_err = Some(e); break; }
                        },
                        Ok(false) => Some(None),
                        Err(e) => { attempt_err = Some(e); break; }
                    };
                    let out = match disp {
                        Some(None) => ExecutionOutput::empty_ok(snap),
                        other => {
                            let mut eff_db = cur_db.clone();
                            if let Some(Some((e, b))) = other { e.6.fetch_add(1, Relaxed); (p, eff_db, plan) = (b, e.1.clone(), e.3.clone()); }
                            if let Err(e) = crate::dist_plan::check_parsed_not_internal_gidx(&plan.0) { attempt_err = Some(e); break; }
                            if plan.0.partition_clause.is_some() || plan.0.extended_partition.is_some() { attempt_err = Some(E::Unsupported("PARTITION BY requires a distributed Router".into())); break; }
                            let sm = clamp_to(t, plan.0.max_execution_time_ms, None);
                            let to = match remaining_time(qos.deadline) { Ok(r) => r.min(sm), Err(e) => { attempt_err = Some(e); break; } };
                            let is_show_warnings = matches!(plan.0.extra_command, Some(XC::ShowWarnings { .. }))
                                || matches!(plan.0.statements.first(), Some(St::ShowVariable { variable })
                                    if variable.iter().any(|i| i.value.eq_ignore_ascii_case("WARNINGS") || i.value.eq_ignore_ascii_case("ERRORS")));
                            if !is_show_warnings {
                                crate::session::clear_warnings();
                            }
                            let _ = crate::session::take_rows_changed();
                            let _ = crate::session::take_tx_committed_implicitly();
                            let mut out = match self.run_tx(t, &eff_db, &mut tx, &plan, &p, to, Some(&aq)).await { Ok(o) => o, Err(e) => { attempt_err = Some(e); break; } };
                            if out.rows_changed.is_none() {
                                out.rows_changed = crate::session::take_rows_changed();
                            }
                            if !is_show_warnings && out.warnings.is_empty() {
                                out.warnings = crate::session::get_warnings();
                            }
                            out.tx_committed_implicitly |= crate::session::take_tx_committed_implicitly();
                            if let Err(e) = qos.try_alloc(out_mem_bytes(&out, false)) { attempt_err = Some(e); break; }
                            if let Some(ndb) = &out.new_database { cur_db.clone_from(ndb); }
                            out
                        }
                    };
                    res.push(out);
                }
                if let Some(e) = attempt_err {
                    tx.rollback();
                    crate::session::clear_warnings();
                    let _ = crate::session::take_rows_changed();
                    let _ = crate::session::take_tx_committed_implicitly();
                    if matches!(e, E::WriteConflict(_) | E::Deadlock) && att < 15 && Instant::now() < batch_deadline {
                        tokio::time::sleep(Duration::from_millis(((att as u64 + 1) * 2).min(16))).await;
                        continue;
                    }
                    return Err(e);
                }
                let idm = idem.take().map(|(k, f)| (k, f(&res, self.eng.visible_lsn().saturating_add(1))));
                let lsn = simpledb_storage::engine::FINAL_TX.scope((), tx.commit(dur, idm)).await?;
                res.iter_mut().for_each(|r| r.lsn = lsn);
                return Ok((res, lsn));
            }
            unreachable!()
        }).await
    }; }
}

/// Conservatively parameterize plain integer and single-quoted string literals in
/// simple single-statement OLTP queries (`SELECT ... WHERE ...`, `INSERT ... VALUES (...)`,
/// `UPDATE ... SET/WHERE ...`, `DELETE ... WHERE ...`) so literal OLTP workloads hit
/// `TLS_PLAN_CACHE`, Moka plan cache, and `FastReadTemplate`'s resolved schema cache.
fn normalize_oltp_literals(sql: &str) -> Option<(String, Vec<Datum>)> {
    use simpledb_common::sql_lex::{LexConfig, Op, Punct, SqlLexer, TokenKind};

    if sql.is_empty() || sql.len() > 2048 {
        return None;
    }
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Mode {
        Select,
        Insert,
        Update,
        Delete,
    }
    const BAIL_KW: &[&str] = &[
        "CAST", "CONVERT", "INTERVAL", "COLLATE", "BINARY", "JSON", "DATE", "TIME",
        "TIMESTAMP", "GROUP", "ORDER", "HAVING", "UNION", "INTERSECT", "EXCEPT",
        "JOIN", "STRAIGHT_JOIN", "LATERAL", "MATCH", "AGAINST", "MEMBER",
        "RETURNING", "DUPLICATE", "WINDOW", "OVER", "FETCH",
    ];

    let bytes = sql.as_bytes();
    let mut lexer = SqlLexer::with_config(sql, LexConfig::new().with_emit_comments(true));
    let first = lexer.next_token()?;
    if first.kind != TokenKind::Word {
        return None;
    }
    let head = first.slice(sql);
    let mode = if head.eq_ignore_ascii_case("SELECT") {
        Mode::Select
    } else if head.eq_ignore_ascii_case("INSERT") {
        Mode::Insert
    } else if head.eq_ignore_ascii_case("UPDATE") {
        Mode::Update
    } else if head.eq_ignore_ascii_case("DELETE") {
        Mode::Delete
    } else {
        return None;
    };

    let mut out = String::with_capacity(sql.len());
    out.push_str(&sql[..first.end]);
    let mut last_end = first.end;
    let mut params = Vec::new();
    let mut active = false;
    let mut stopped = false;
    let mut can_param = false;
    let mut prev_word_end: Option<usize> = Some(first.end);

    while let Some(tok) = lexer.next_token() {
        out.push_str(&sql[last_end..tok.start]);
        match tok.kind {
            // Conservatively bail on comments, placeholders, semicolons, double quotes, `$`, `\`, or unterminated tokens.
            TokenKind::LineComment
            | TokenKind::BlockComment { .. }
            | TokenKind::Placeholder
            | TokenKind::DoubleQuoted { .. }
            | TokenKind::SingleQuoted { terminated: false }
            | TokenKind::BacktickIdent { terminated: false }
            | TokenKind::Punct(Punct::Semi | Punct::Dollar)
            | TokenKind::Other => return None,

            TokenKind::SingleQuoted { terminated: true } => {
                // Reject typed/prefixed literal like X'...', b'...', N'...', _utf8mb4'...'
                if prev_word_end == Some(tok.start) {
                    return None;
                }
                let inner = &sql[tok.start + 1..tok.end - 1];
                // Conservatively bail on backslash escapes or doubled '' quotes.
                if inner.bytes().any(|c| c == b'\\' || c == b'\'') {
                    return None;
                }
                // MySQL adjacent string literal concatenation (`'foo' 'bar'`): bail out.
                if matches!(
                    lexer.peek().map(|t| t.kind),
                    Some(TokenKind::SingleQuoted { .. })
                ) {
                    return None;
                }
                if active && !stopped && can_param {
                    out.push('?');
                    params.push(Datum::String(inner.to_owned()));
                } else {
                    out.push_str(tok.slice(sql));
                }
                can_param = false;
                prev_word_end = None;
                last_end = tok.end;
            }

            TokenKind::BacktickIdent { terminated: true } => {
                out.push_str(tok.slice(sql));
                can_param = false;
                prev_word_end = None;
                last_end = tok.end;
            }

            TokenKind::Op(Op::Minus)
                if active
                    && !stopped
                    && can_param
                    && lexer
                        .peek()
                        .is_some_and(|n| n.kind == TokenKind::Number && n.start == tok.end) =>
            {
                let num = lexer.next_token().unwrap();
                let digits = num.slice(sql);
                if !digits.bytes().all(|c| c.is_ascii_digit())
                    || bytes.get(num.end).is_some_and(|&c| {
                        c == b'.' || c.is_ascii_alphanumeric() || c == b'_'
                    })
                {
                    return None;
                }
                let full = &sql[tok.start..num.end];
                if full.len() > 19 {
                    return None;
                }
                let val = full.parse::<i64>().ok()?;
                out.push('?');
                params.push(Datum::Int64(val));
                can_param = false;
                prev_word_end = None;
                last_end = num.end;
            }

            TokenKind::Number if active && !stopped && can_param => {
                let num_str = tok.slice(sql);
                if !num_str.bytes().all(|c| c.is_ascii_digit())
                    || bytes.get(tok.end).is_some_and(|&c| {
                        c == b'.' || c.is_ascii_alphanumeric() || c == b'_'
                    })
                {
                    return None;
                }
                if num_str.len() > 19 {
                    return None;
                }
                let val = num_str.parse::<i64>().ok()?;
                out.push('?');
                params.push(Datum::Int64(val));
                can_param = false;
                prev_word_end = None;
                last_end = tok.end;
            }

            TokenKind::Number => {
                out.push_str(tok.slice(sql));
                can_param = false;
                prev_word_end = None;
                last_end = tok.end;
            }

            TokenKind::Word => {
                let word = tok.slice(sql);
                let is_json_fn = word.len() > 5 && word[..5].eq_ignore_ascii_case("JSON_");
                if is_json_fn
                    || BAIL_KW.iter().any(|k| word.eq_ignore_ascii_case(k))
                    || word.eq_ignore_ascii_case("SELECT")
                    || (word.eq_ignore_ascii_case("INTO") && mode != Mode::Insert)
                {
                    return None;
                }
                match mode {
                    Mode::Select | Mode::Delete
                        if !active && word.eq_ignore_ascii_case("WHERE") =>
                    {
                        active = true;
                        can_param = false;
                    }
                    Mode::Insert if !active && word.eq_ignore_ascii_case("VALUES") => {
                        active = true;
                        can_param = false;
                    }
                    Mode::Update if !active && word.eq_ignore_ascii_case("SET") => {
                        active = true;
                        can_param = false;
                    }
                    _ if active
                        && ["LIMIT", "OFFSET", "FOR", "LOCK"]
                            .iter()
                            .any(|k| word.eq_ignore_ascii_case(k)) =>
                    {
                        stopped = true;
                        can_param = false;
                    }
                    _ if active
                        && !stopped
                        && (word.eq_ignore_ascii_case("BETWEEN")
                            || word.eq_ignore_ascii_case("AND")) =>
                    {
                        can_param = true;
                    }
                    _ => {
                        can_param = false;
                    }
                }
                out.push_str(word);
                prev_word_end = Some(tok.end);
                last_end = tok.end;
            }

            TokenKind::Op(op) => {
                out.push_str(tok.slice(sql));
                can_param = active
                    && !stopped
                    && matches!(
                        op,
                        Op::Eq | Op::Neq | Op::Lt | Op::Le | Op::Gt | Op::Ge | Op::NullSafeEq
                    );
                prev_word_end = None;
                last_end = tok.end;
            }

            TokenKind::Punct(p) => {
                out.push_str(tok.slice(sql));
                can_param = active && !stopped && matches!(p, Punct::LParen | Punct::Comma);
                prev_word_end = None;
                last_end = tok.end;
            }
        }
    }
    out.push_str(&sql[last_end..]);
    if params.is_empty() {
        return None;
    }
    Some((out, params))
}

#[cfg(test)]
mod literal_norm_tests {
    use super::*;

    #[test]
    fn normalizes_oltp_point_select_insert_update_delete() {
        let (s, p) = normalize_oltp_literals("SELECT v FROM bench_read WHERE k = 12345").unwrap();
        assert_eq!(s, "SELECT v FROM bench_read WHERE k = ?");
        assert_eq!(p, vec![Datum::Int64(12345)]);

        let (s, p) = normalize_oltp_literals("SELECT 1, v FROM t WHERE k = -7 LIMIT 10").unwrap();
        assert_eq!(s, "SELECT 1, v FROM t WHERE k = ? LIMIT 10");
        assert_eq!(p, vec![Datum::Int64(-7)]);

        let (s, p) =
            normalize_oltp_literals("INSERT INTO bench_log VALUES (42, 'payload', -1)").unwrap();
        assert_eq!(s, "INSERT INTO bench_log VALUES (?, ?, ?)");
        assert_eq!(
            p,
            vec![
                Datum::Int64(42),
                Datum::String("payload".into()),
                Datum::Int64(-1),
            ]
        );

        let (s, p) =
            normalize_oltp_literals("UPDATE t SET v = v + 1, s = 'ok' WHERE k = 99").unwrap();
        assert_eq!(s, "UPDATE t SET v = v + 1, s = ? WHERE k = ?");
        assert_eq!(p, vec![Datum::String("ok".into()), Datum::Int64(99)]);

        // Unsafe or non-OLTP shapes must return None cleanly.
        assert!(normalize_oltp_literals("SELECT 1 + 1").is_none());
        assert!(normalize_oltp_literals("SELECT v FROM t WHERE k = 1 ORDER BY 1").is_none());
        assert!(normalize_oltp_literals("SELECT v FROM t WHERE k = 1.25").is_none());
        assert!(normalize_oltp_literals("SELECT v FROM t WHERE k = ?").is_none());
        assert!(normalize_oltp_literals("CREATE TABLE t (id INT PRIMARY KEY)").is_none());
        assert!(
            normalize_oltp_literals(
                "SELECT id, SUM(v) OVER w FROM t WHERE k = 1 WINDOW w AS (PARTITION BY g ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)"
            )
            .is_none()
        );
        assert!(normalize_oltp_literals("SELECT id, ROW_NUMBER() OVER () FROM t WHERE k = 1").is_none());
        assert!(normalize_oltp_literals("SELECT id FROM t WHERE k = 1 FETCH FIRST 1 ROWS ONLY").is_none());
        assert!(normalize_oltp_literals("SELECT id INTO @x FROM t WHERE k = 1").is_none());
    }

    #[tokio::test]
    async fn batch_tx_pk_prefetch_gate_scales_to_64_and_caps_above_64() {
        use simpledb_common::config::{ObjectStoreConfig, StorageConfig, TxnConfig};
        use simpledb_storage::PrimaryStorage;

        let dir = tempfile::tempdir().unwrap();
        let scfg = StorageConfig {
            object_store: ObjectStoreConfig::LocalFs {
                root: dir.path().to_string_lossy().into(),
            },
            group_commit_interval_ms: 2,
            blob_inline_threshold_bytes: 128,
            ..Default::default()
        };
        let storage = PrimaryStorage::open(scfg.clone()).await.unwrap();
        let tenants = TenantRegistry::new(storage.clone());
        tenants.bootstrap().await.unwrap();
        let sql = SqlEngine::new(
            storage.clone(),
            TxnManager::new("cell-prefetch", TxnConfig::default(), storage.clone()),
            CatalogManager::new(storage.clone()),
            tenants,
            scfg.blob_inline_threshold_bytes,
            500,
        );
        let t = TenantContext::default_tenant();
        sql.execute(
            &t,
            QueryRequestOpts::default(),
            "CREATE TABLE kv_pf (id INT PRIMARY KEY, v INT)",
            &[],
        )
        .await
        .unwrap();
        // Warm FastWriteTemplate resolved schema cache via one write.
        sql.execute(
            &t,
            QueryRequestOpts::default(),
            "INSERT INTO kv_pf VALUES (1, 10)",
            &[],
        )
        .await
        .unwrap();
        sql.execute(
            &t,
            QueryRequestOpts::default(),
            "UPDATE kv_pf SET v = 11 WHERE id = 1",
            &[],
        )
        .await
        .unwrap();

        let mk_updates = |n: usize| -> Vec<(String, Vec<Datum>)> {
            (1..=n)
                .map(|i| (format!("UPDATE kv_pf SET v = {i} WHERE id = {i}"), Vec::new()))
                .collect()
        };
        assert_eq!(sql.collect_batch_tx_prefetch_keys(&t, "default", &mk_updates(1)).len(), 0);
        assert_eq!(sql.collect_batch_tx_prefetch_keys(&t, "default", &mk_updates(2)).len(), 2);
        assert_eq!(sql.collect_batch_tx_prefetch_keys(&t, "default", &mk_updates(5)).len(), 5);
        assert_eq!(sql.collect_batch_tx_prefetch_keys(&t, "default", &mk_updates(32)).len(), 32);
        assert_eq!(sql.collect_batch_tx_prefetch_keys(&t, "default", &mk_updates(64)).len(), 64);
        assert_eq!(sql.collect_batch_tx_prefetch_keys(&t, "default", &mk_updates(65)).len(), 0);

        // Execute real 10-stmt, 64-stmt, and 65-stmt batch transactions end-to-end.
        let mk_inserts = |start: usize, count: usize| -> Vec<(String, Vec<Datum>)> {
            (start..start + count)
                .map(|i| (format!("INSERT INTO kv_pf VALUES ({i}, {})", i * 10), Vec::new()))
                .collect()
        };
        let (r10, _) = sql
            .execute_batch_tx(
                &t,
                "default",
                IsolationLevel::RepeatableRead,
                Durability::Sync,
                mk_inserts(100, 10),
                None,
            )
            .await
            .unwrap();
        assert_eq!(r10.len(), 10);
        let (r64, _) = sql
            .execute_batch_tx(
                &t,
                "default",
                IsolationLevel::RepeatableRead,
                Durability::Sync,
                mk_inserts(200, 64),
                None,
            )
            .await
            .unwrap();
        assert_eq!(r64.len(), 64);
        let (r65, _) = sql
            .execute_batch_tx(
                &t,
                "default",
                IsolationLevel::RepeatableRead,
                Durability::Sync,
                mk_inserts(400, 65),
                None,
            )
            .await
            .unwrap();
        assert_eq!(r65.len(), 65);
        let cnt = sql
            .execute(&t, QueryRequestOpts::default(), "SELECT COUNT(*) FROM kv_pf", &[])
            .await
            .unwrap();
        assert_eq!(cnt.rows, vec![vec![Datum::Int64(1 + 10 + 64 + 65)]]);
    }
}
