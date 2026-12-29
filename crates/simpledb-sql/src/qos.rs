use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use simpledb_common::{Datum, DbError, DbResult, GlobalMemoryBudget, TenantContext, TenantId, now_unix_ms};
use std::sync::atomic::Ordering::{AcqRel, Acquire, Relaxed, Release};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64},
};
use std::time::{Duration, Instant};
use tokio::sync::Notify;

/// Process-level rollback for the incremental exchange and vector scan kernels.
pub fn batch_pipeline_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| !matches!(std::env::var("SIMPLEDB_BATCH_PIPELINE").as_deref(), Ok("off" | "0" | "legacy")))
}

macro_rules! define_profile_counters {
    ($($f:ident),* $(,)?) => {
        /// Stage 0: Lightweight per-query execution profile counters (zero overhead when unread).
        #[derive(Debug, Default)]
        pub struct QueryProfileCounters {
            // Local execution/transport observations. Keep these out of the CellTask wire snapshot.
            pub exchange: ExchangeProfile,
            $(pub $f: AtomicU64,)*
        }
        #[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
        pub struct QueryProfileSnapshot { $(pub $f: u64,)* }
        impl QueryProfileCounters {
            pub fn snapshot(&self) -> QueryProfileSnapshot {
                QueryProfileSnapshot { $($f: self.$f.load(Relaxed),)* }
            }
            pub fn merge_snapshot(&self, s: &QueryProfileSnapshot) {
                $(self.$f.fetch_add(s.$f, Relaxed);)*
            }
        }
    };
}
define_profile_counters!(
    scan_visible_rows, scan_prefilter_rejected, scan_decoded_rows, scan_blocks_skipped_zonemap,
    scan_parallel_workers, router_run_mem_rows, router_run_spill_bytes, router_run_spill_files,
    cell_tasks_executed, broadcast_joins, colocated_joins, streaming_aggs,
    runtime_filter_rejected, batch_key_lookups,
);

#[derive(Debug, Default)]
pub struct ExchangeProfile {
    pub pages: AtomicU64, pub rows: AtomicU64, pub groups: AtomicU64,
    pub scan_payload_bytes: AtomicU64, pub largest_cell_us: AtomicU64,
    pub attempted_stages: AtomicU64, pub discarded_stages: AtomicU64,
    pub peak_queue_bytes: AtomicU64, pub spill_read_bytes: AtomicU64,
}
macro_rules! qos_fns {
    ($s:ident;
     $(@a $av:vis fn $an:ident($($aa:ident:$at:ty),*) -> $ar:ty => $ab:expr;)*
     $($(#[$m:meta])* $v:vis fn $n:ident($($a:ident:$t:ty),*) $(->$r:ty)? => $b:expr;)*) => {
        $($av fn $an($($aa: $at),*) -> $ar { $ab })*
        $($(#[$m])* $v fn $n(&$s, $($a: $t),*) $(-> $r)? { $b })*
    };
}
#[derive(Default)]
pub struct TenantMemRegistry(DashMap<TenantId, Arc<AtomicU64>>, Option<Arc<GlobalMemoryBudget>>);
impl TenantMemRegistry {
    qos_fns! { self;
        @a pub fn new() -> Arc<Self> => Arc::new(Self::default());
        @a pub fn new_with_global_budget(global: Option<Arc<GlobalMemoryBudget>>) -> Arc<Self> => Arc::new(Self(DashMap::new(), global));
        pub fn global_budget() -> Option<Arc<GlobalMemoryBudget>> => self.1.clone();
        pub fn counter_for(tid: TenantId) -> Arc<AtomicU64> => self.0.get(&tid).map_or_else( || self.0.entry(tid).or_default().value().clone(),
            |e| e.value().clone(),
        );
        pub fn in_use_bytes(t: TenantId) -> u64 => self.0.get(&t).map_or(0, |e| e.value().load(Relaxed));
        pub fn try_reserve_tenant(tid: TenantId, tenant_limit: u64, bytes: u64) -> DbResult<()> => {
            if bytes == 0 { return Ok(()); }
            let cap = tenant_limit.max(64u64 << 10);
            let ctr = self.counter_for(tid);
            ctr.try_update(AcqRel, Relaxed, |c| (c.saturating_add(bytes) <= cap).then(|| c + bytes))
                .map_err(|c| DbError::QueryLimitExceeded(format!(
                    "tenant working memory quota exceeded ({} > {cap} bytes)",
                    c.saturating_add(bytes)
                )))?;
            if let Some(ref gb) = self.1 && !gb.try_reserve_sql(bytes) {
                ctr.fetch_sub(bytes, AcqRel);
                return Err(DbError::QueryLimitExceeded(format!(
                    "node global SQL memory budget exceeded ({} + {bytes} > {} bytes)",
                    gb.sql_qos_in_use_bytes(), gb.sql_qos_budget_bytes()
                )));
            }
            Ok(())
        };
        pub fn release_tenant(tid: TenantId, bytes: u64) => {
            if bytes == 0 { return; }
            if let Some(e) = self.0.get(&tid) {
                let _ = e.value().try_update(AcqRel, Relaxed, |c| Some(c.saturating_sub(bytes)));
            }
            if let Some(ref gb) = self.1 { gb.release_sql(bytes); }
        };
        pub fn remove_tenant(tid: TenantId) => drop(self.0.remove(&tid));
    }
}
pub struct QosMemTracker(
    u64,
    u64,
    AtomicU64,
    AtomicU64,
    Arc<AtomicU64>,
    String,
    Option<Arc<GlobalMemoryBudget>>,
    AtomicU64,
    parking_lot::Mutex<()>,
);
impl QosMemTracker {
    qos_fns! { self;
        #[inline] pub fn try_alloc(bytes: u64) -> DbResult<()> => self.alloc_with_limit_reason(bytes, None);
        // Test the shared query limit with the reservation itself. Parallel scan
        // workers must not make admission decisions from a stale used_bytes().
        #[inline] fn alloc_with_limit_reason(bytes: u64, reason: Option<&'static str>) -> DbResult<()> => {
            let next = (bytes > 0).then(|| self.2.fetch_add(bytes, AcqRel).saturating_add(bytes));
            next.filter(|&n| n > self.0 || n > self.3.load(Acquire)).map_or(Ok(()), |n| self.slow_alloc(bytes, n, reason))
        };
        pub fn used_bytes() -> u64 => self.2.load(Acquire);
        pub fn release(bytes: u64) => {
            if bytes > 0 {
                let _ = self.2.try_update(AcqRel, Relaxed, |c| Some(c.saturating_sub(bytes)));
                const CHUNK: u64 = 64 << 10;
                if self.3.load(Acquire).saturating_sub(self.2.load(Acquire).saturating_add(CHUNK)) < CHUNK {
                    return;
                }
                let _g = self.8.lock();
                let cur_res = self.3.load(Acquire);
                let keep = self.2.load(Acquire).saturating_add(CHUNK);
                let excess = cur_res.saturating_sub(keep);
                if excess >= CHUNK {
                    let drop_bytes = excess - (excess % CHUNK);
                    self.3.store(cur_res - drop_bytes, Release);
                    let _ = self.4.try_update(AcqRel, Relaxed, |c| Some(c.saturating_sub(drop_bytes)));
                    if let Some(ref gb) = self.6 { gb.release_sql(drop_bytes); }
                }
            }
        };
        #[cold] fn slow_alloc(bytes: u64, next: u64, reason: Option<&'static str>) -> DbResult<()> => {
            let (q, t, s) = (self.0, self.1, &self.5);
            let fail = |msg: String| {
                let _ = self.2.try_update(AcqRel, Relaxed, |c| Some(c.saturating_sub(bytes)));
                Err(DbError::QueryLimitExceeded(msg))
            };
            if next > q {
                return fail(reason.map_or_else(|| format!("query memory quota exceeded ({next} > {q} bytes)"), str::to_owned));
            }
            let _g = self.8.lock();
            let mut res = self.3.load(Acquire);
            let target = self.2.load(Acquire).min(q);
            while target > res {
                let (nd, cap) = (target - res, (64u64 << 10).min(q.saturating_sub(res)));
                let want = nd.max(if t <= 4u64 << 20 { 0 } else { cap });
                let add = |c: u64| [nd, want][usize::from(c.saturating_add(want) <= t)];
                let upd = |c: u64| (c.saturating_add(add(c)) <= t).then(|| c + add(c));
                match self.4.try_update(AcqRel, Relaxed, upd) {
                    Ok(c) => {
                        let chunk = add(c);
                        if let Some(ref gb) = self.6 && !gb.try_reserve_sql(chunk) {
                            let _ = self.4.try_update(AcqRel, Relaxed, |v| Some(v.saturating_sub(chunk)));
                            return fail(format!(
                                "node global SQL memory budget exceeded ({} + {chunk} > {} bytes)",
                                gb.sql_qos_in_use_bytes(), gb.sql_qos_budget_bytes()
                            ));
                        }
                        res = res.saturating_add(chunk);
                        self.3.store(res, Release);
                        self.7.fetch_max(res, Relaxed);
                    }
                    Err(c) => return fail(format!("tenant '{s}' working memory quota exceeded ({} > {t} bytes)", c.saturating_add(nd))),
                }
            }
            Ok(())
        };
    }
}
impl Drop for QosMemTracker {
    fn drop(&mut self) {
        let r = *self.3.get_mut();
        if r > 0 {
            let _ = self.4.try_update(AcqRel, Relaxed, |c| Some(c.saturating_sub(r)));
            if let Some(ref gb) = self.6 { gb.release_sql(r); }
        }
    }
}
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ExecProfileSummary {
    pub peak_mem_bytes: u64,
    pub scan_visible_rows: u64,
    pub scan_decoded_rows: u64,
    pub scan_prefilter_rejected: u64,
    pub scan_blocks_skipped_zonemap: u64,
    pub spill_bytes: u64,
    pub exchange_pages: u64,
    pub exchange_bytes: u64,
}

#[derive(Clone)]
pub struct QueryQos {
    pub deadline: Instant,
    pub statement_micros: i64,
    mem: Arc<QosMemTracker>,
    profile: Arc<QueryProfileCounters>,
    cancel: Option<Arc<AtomicBool>>,
}
impl QueryQos {
    qos_fns! { self;
        @a pub fn new(tenant: &TenantContext, timeout: Duration, tmem: Arc<AtomicU64>) -> Self => {
            Self::new_with_global(tenant, timeout, tmem, None)
        };
        @a pub fn new_with_global(tenant: &TenantContext, timeout: Duration, tmem: Arc<AtomicU64>, global: Option<Arc<GlobalMemoryBudget>>) -> Self => {
            let (q, f, s) = (&tenant.quota, 64u64 << 10, tenant.tenant_slug.clone());
            let (mq, mt) = (q.max_query_memory_bytes.max(f), q.max_tenant_memory_bytes.max(f));
            let mem = Arc::new(QosMemTracker(mq, mt, 0u64.into(), 0u64.into(), tmem, s, global, 0u64.into(), parking_lot::Mutex::new(()))); let now = Instant::now();
            let capped = timeout.min(Duration::from_secs(86_400)); let deadline = now.checked_add(capped).unwrap_or(now);
            let statement_micros = chrono::Utc::now().timestamp_micros(); Self { deadline, statement_micros, mem, profile: Arc::new(QueryProfileCounters::default()), cancel: None }
        };
        pub fn mem_tracker() -> Arc<QosMemTracker> => self.mem.clone();
        pub fn profile() -> &Arc<QueryProfileCounters> => &self.profile;
        pub fn max_query_memory_bytes() -> u64 => self.mem.0;
        pub fn remaining_budget_bytes() -> u64 => self.mem.0.saturating_sub(self.mem.used_bytes());
        #[inline] pub fn is_cancelled() -> bool => self.cancel.as_ref().is_some_and(|c| c.load(Relaxed));
        #[inline] pub fn check_deadline() -> DbResult<()> => {
            if self.is_cancelled() {
                return Err(DbError::QueryCancelled("query execution was interrupted".into()));
            }
            (Instant::now() < self.deadline).then_some(())
                .ok_or_else(|| DbError::QueryLimitExceeded("query execution timeout exceeded".into()))
        };
        #[inline] pub fn try_alloc(bytes: u64) -> DbResult<()> => self.mem.try_alloc(bytes);
        #[inline] pub(crate) fn alloc_with_limit_reason(bytes: u64, reason: Option<&'static str>) -> DbResult<()> => self.mem.alloc_with_limit_reason(bytes, reason);
        #[inline] pub fn release_mem(bytes: u64) => self.mem.release(bytes);
        pub fn used_bytes() -> u64 => self.mem.used_bytes();
        pub fn peak_reserved_bytes() -> u64 => self.mem.7.load(Relaxed);
        pub fn summary() -> ExecProfileSummary => {
            let p = self.profile.snapshot();
            let ex = &self.profile.exchange;
            ExecProfileSummary {
                peak_mem_bytes: self.peak_reserved_bytes(),
                scan_visible_rows: p.scan_visible_rows,
                scan_decoded_rows: p.scan_decoded_rows,
                scan_prefilter_rejected: p.scan_prefilter_rejected,
                scan_blocks_skipped_zonemap: p.scan_blocks_skipped_zonemap,
                spill_bytes: p.router_run_spill_bytes,
                exchange_pages: ex.pages.load(Relaxed),
                exchange_bytes: ex.scan_payload_bytes.load(Relaxed),
            }
        };
    }
    pub fn with_cancel(mut self, cancel: Arc<AtomicBool>) -> Self {
        self.cancel = Some(cancel);
        self
    }
}

/// Snapshot of a currently executing SQL query for `SHOW PROCESSLIST` and `/v1/admin/diagnostics/queries`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ActiveQueryInfo {
    pub query_id: u64,
    pub tenant_id: TenantId,
    pub tenant: String,
    pub database: String,
    pub principal: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tx_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_id: Option<String>,
    pub state: String,
    pub elapsed_ms: u64,
    pub started_unix_ms: u64,
    pub sql: String,
    pub peak_mem_bytes: u64,
}

pub struct ActiveQueryMeta {
    pub tenant_id: TenantId,
    pub tenant_slug: String,
    pub database: String,
    pub principal: String,
    pub session_id: Option<String>,
    pub tx_id: Option<String>,
    pub trace_id: Option<String>,
    pub sql: String,
}

struct ActiveQuerySlot {
    query_id: u64,
    tenant_id: TenantId,
    tenant_slug: String,
    database: String,
    principal: String,
    session_id: Option<String>,
    tx_id: Option<String>,
    trace_id: Option<String>,
    sql: String,
    started_unix_ms: u64,
    started_at: Instant,
    cancel: Arc<AtomicBool>,
    notify: Arc<Notify>,
    mem: parking_lot::Mutex<Option<Arc<QosMemTracker>>>,
}

pub struct ActiveQueryHandle {
    registry: Arc<ActiveQueryRegistry>,
    pub query_id: u64,
    pub cancel: Arc<AtomicBool>,
    pub notify: Arc<Notify>,
}

impl ActiveQueryHandle {
    pub fn attach_mem(&self, mem: Arc<QosMemTracker>) {
        self.registry.attach_mem(self.query_id, mem);
    }
}

impl Drop for ActiveQueryHandle {
    fn drop(&mut self) {
        self.registry.entries.remove(&self.query_id);
    }
}

pub struct ActiveQueryRegistry {
    next_id: AtomicU64,
    entries: DashMap<u64, ActiveQuerySlot>,
}

impl Default for ActiveQueryRegistry {
    fn default() -> Self {
        Self {
            next_id: AtomicU64::new(1),
            entries: DashMap::new(),
        }
    }
}

impl ActiveQueryRegistry {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn register(self: &Arc<Self>, meta: ActiveQueryMeta) -> ActiveQueryHandle {
        let query_id = self.next_id.fetch_add(1, Relaxed);
        let cancel = Arc::new(AtomicBool::new(false));
        let notify = Arc::new(Notify::new());
        let sql: String = meta.sql.chars().take(1024).collect();
        self.entries.insert(
            query_id,
            ActiveQuerySlot {
                query_id,
                tenant_id: meta.tenant_id,
                tenant_slug: meta.tenant_slug,
                database: meta.database,
                principal: meta.principal,
                session_id: meta.session_id,
                tx_id: meta.tx_id,
                trace_id: meta.trace_id,
                sql,
                started_unix_ms: now_unix_ms(),
                started_at: Instant::now(),
                cancel: cancel.clone(),
                notify: notify.clone(),
                mem: parking_lot::Mutex::new(None),
            },
        );
        ActiveQueryHandle {
            registry: Arc::clone(self),
            query_id,
            cancel,
            notify,
        }
    }

    pub fn attach_mem(&self, query_id: u64, mem: Arc<QosMemTracker>) {
        if let Some(entry) = self.entries.get(&query_id) {
            *entry.mem.lock() = Some(mem);
        }
    }

    pub fn active_count(&self) -> usize {
        self.entries.len()
    }

    pub fn list(&self, tenant_filter: Option<TenantId>) -> Vec<ActiveQueryInfo> {
        let mut out: Vec<ActiveQueryInfo> = self
            .entries
            .iter()
            .filter(|e| tenant_filter.is_none_or(|tid| e.tenant_id == tid))
            .map(|e| {
                let s = e.value();
                let state = if s.cancel.load(Relaxed) {
                    "Killed"
                } else {
                    "Executing"
                };
                let peak_mem_bytes = s
                    .mem
                    .lock()
                    .as_ref()
                    .map_or(0, |m| m.7.load(Relaxed));
                ActiveQueryInfo {
                    query_id: s.query_id,
                    tenant_id: s.tenant_id,
                    tenant: s.tenant_slug.clone(),
                    database: s.database.clone(),
                    principal: s.principal.clone(),
                    session_id: s.session_id.clone(),
                    tx_id: s.tx_id.clone(),
                    trace_id: s.trace_id.clone(),
                    state: state.into(),
                    elapsed_ms: s.started_at.elapsed().as_millis() as u64,
                    started_unix_ms: s.started_unix_ms,
                    sql: s.sql.clone(),
                    peak_mem_bytes,
                }
            })
            .collect();
        out.sort_by_key(|q| (q.started_unix_ms, q.query_id));
        out
    }

    pub fn kill(
        &self,
        query_id: u64,
        caller_tenant: Option<TenantId>,
        restrict_principal: Option<&str>,
    ) -> DbResult<bool> {
        let Some(entry) = self.entries.get(&query_id) else {
            return Ok(false);
        };
        if caller_tenant.is_some_and(|tid| entry.tenant_id != tid) {
            return Err(DbError::Forbidden(format!(
                "cannot kill query {query_id} owned by another tenant"
            )));
        }
        if let Some(p) = restrict_principal
            && entry.principal != p
        {
            return Err(DbError::Forbidden(format!(
                "read-only principal '{p}' cannot kill query {query_id} owned by '{}'",
                entry.principal
            )));
        }
        entry.cancel.store(true, Release);
        entry.notify.notify_waiters();
        Ok(true)
    }

    pub fn cancel_tenant(&self, tid: TenantId) {
        for entry in self.entries.iter() {
            if entry.tenant_id == tid {
                entry.cancel.store(true, Release);
                entry.notify.notify_waiters();
            }
        }
    }

    pub fn cancel_session(&self, tid: TenantId, session_id: &str) {
        for entry in self.entries.iter() {
            if entry.tenant_id == tid && entry.session_id.as_deref() == Some(session_id) {
                entry.cancel.store(true, Release);
                entry.notify.notify_waiters();
            }
        }
    }
}

/// Aggregated Top-SQL digest row surfaced to `information_schema.statement_stats` and admin APIs.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StatementDigestRow {
    pub digest: String,
    pub template_sql: String,
    pub tenant: String,
    pub database: String,
    pub calls: u64,
    pub errors: u64,
    pub slow_count: u64,
    pub total_ms: f64,
    pub avg_ms: f64,
    pub min_ms: f64,
    pub max_ms: f64,
    pub p95_ms: f64,
    pub p99_ms: f64,
    pub rows_total: u64,
    pub last_seen_unix_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_trace_id: Option<String>,
}

/// Pluggable provider registered by `simpledb-server` on `SqlEngine` so SQL views can query
/// server-side statement digest statistics without inverting crate dependencies.
pub trait StatementStatsProvider: Send + Sync {
    fn snapshot(&self, tenant_filter: Option<&str>, limit: usize) -> Vec<StatementDigestRow>;
}
#[inline]
pub fn approx_row_bytes(row: &[Datum]) -> u64 {
    let slot = std::mem::size_of::<Datum>() as u64;
    row.iter().fold(32 + row.len() as u64 * slot, |n, d| match d {
        Datum::String(s) | Datum::Enum(_, s) => n.saturating_add(s.len() as u64),
        Datum::Bytes(b) => n.saturating_add(b.len() as u64),
        Datum::Jsonb(j) => n.saturating_add(j.as_bytes().len() as u64),
        Datum::WideDecimal(w) => n.saturating_add((w.digits() / 2).saturating_add(16)),
        _ => n,
    })
}
tokio::task_local! {
    pub(crate) static STATEMENT_MICROS: i64;
    pub(crate) static CURRENT_DATABASE: String;
    pub(crate) static SCRIPT_LAST_INSERT_ID: Arc<AtomicU64>;
    pub static CURRENT_TRACE_ID: String;
}

#[inline]
pub fn current_trace_id() -> Option<String> {
    CURRENT_TRACE_ID.try_with(Clone::clone).ok()
}
