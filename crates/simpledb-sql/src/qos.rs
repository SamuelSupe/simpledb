use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use simpledb_common::{Datum, DbError, DbResult, GlobalMemoryBudget, TenantContext, TenantId};
use std::sync::atomic::Ordering::{AcqRel, Acquire, Relaxed};
use std::sync::{Arc, atomic::AtomicU64};
use std::time::{Duration, Instant};

/// Process-level rollback for the incremental exchange and vector scan kernels.
pub fn batch_pipeline_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| !matches!(std::env::var("SIMPLEDB_BATCH_PIPELINE").as_deref(), Ok("off" | "0" | "legacy")))
}

/// Stage 0: Lightweight per-query execution profile counters (zero overhead when unread).
#[derive(Debug, Default)]
pub struct QueryProfileCounters {
    // Local execution/transport observations. Keep these out of the CellTask wire snapshot.
    pub exchange: ExchangeProfile,
    pub scan_visible_rows: AtomicU64,
    pub scan_prefilter_rejected: AtomicU64,
    pub scan_decoded_rows: AtomicU64,
    pub scan_blocks_skipped_zonemap: AtomicU64,
    pub scan_parallel_workers: AtomicU64,
    pub router_run_mem_rows: AtomicU64,
    pub router_run_spill_bytes: AtomicU64,
    pub router_run_spill_files: AtomicU64,
    pub cell_tasks_executed: AtomicU64,
    pub broadcast_joins: AtomicU64,
    pub colocated_joins: AtomicU64,
    pub streaming_aggs: AtomicU64,
    pub runtime_filter_rejected: AtomicU64,
    pub batch_key_lookups: AtomicU64,
}

#[derive(Debug, Default)]
pub struct ExchangeProfile {
    pub pages: AtomicU64,
    pub rows: AtomicU64,
    pub groups: AtomicU64,
    pub scan_payload_bytes: AtomicU64,
    pub largest_cell_us: AtomicU64,
    pub attempted_stages: AtomicU64,
    pub discarded_stages: AtomicU64,
    pub peak_queue_bytes: AtomicU64,
    pub spill_read_bytes: AtomicU64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueryProfileSnapshot {
    pub scan_visible_rows: u64,
    pub scan_prefilter_rejected: u64,
    pub scan_decoded_rows: u64,
    pub scan_blocks_skipped_zonemap: u64,
    pub scan_parallel_workers: u64,
    pub router_run_mem_rows: u64,
    pub router_run_spill_bytes: u64,
    pub router_run_spill_files: u64,
    pub cell_tasks_executed: u64,
    pub broadcast_joins: u64,
    pub colocated_joins: u64,
    pub streaming_aggs: u64,
    pub runtime_filter_rejected: u64,
    pub batch_key_lookups: u64,
}

impl QueryProfileCounters {
    pub fn snapshot(&self) -> QueryProfileSnapshot {
        QueryProfileSnapshot {
            scan_visible_rows: self.scan_visible_rows.load(Relaxed),
            scan_prefilter_rejected: self.scan_prefilter_rejected.load(Relaxed),
            scan_decoded_rows: self.scan_decoded_rows.load(Relaxed),
            scan_blocks_skipped_zonemap: self.scan_blocks_skipped_zonemap.load(Relaxed),
            scan_parallel_workers: self.scan_parallel_workers.load(Relaxed),
            router_run_mem_rows: self.router_run_mem_rows.load(Relaxed),
            router_run_spill_bytes: self.router_run_spill_bytes.load(Relaxed),
            router_run_spill_files: self.router_run_spill_files.load(Relaxed),
            cell_tasks_executed: self.cell_tasks_executed.load(Relaxed),
            broadcast_joins: self.broadcast_joins.load(Relaxed),
            colocated_joins: self.colocated_joins.load(Relaxed),
            streaming_aggs: self.streaming_aggs.load(Relaxed),
            runtime_filter_rejected: self.runtime_filter_rejected.load(Relaxed),
            batch_key_lookups: self.batch_key_lookups.load(Relaxed),
        }
    }

    pub fn merge_snapshot(&self, s: &QueryProfileSnapshot) {
        self.scan_visible_rows.fetch_add(s.scan_visible_rows, Relaxed);
        self.scan_prefilter_rejected.fetch_add(s.scan_prefilter_rejected, Relaxed);
        self.scan_decoded_rows.fetch_add(s.scan_decoded_rows, Relaxed);
        self.scan_blocks_skipped_zonemap.fetch_add(s.scan_blocks_skipped_zonemap, Relaxed);
        self.scan_parallel_workers.fetch_add(s.scan_parallel_workers, Relaxed);
        self.router_run_mem_rows.fetch_add(s.router_run_mem_rows, Relaxed);
        self.router_run_spill_bytes.fetch_add(s.router_run_spill_bytes, Relaxed);
        self.router_run_spill_files.fetch_add(s.router_run_spill_files, Relaxed);
        self.cell_tasks_executed.fetch_add(s.cell_tasks_executed, Relaxed);
        self.broadcast_joins.fetch_add(s.broadcast_joins, Relaxed);
        self.colocated_joins.fetch_add(s.colocated_joins, Relaxed);
        self.streaming_aggs.fetch_add(s.streaming_aggs, Relaxed);
        self.runtime_filter_rejected.fetch_add(s.runtime_filter_rejected, Relaxed);
        self.batch_key_lookups.fetch_add(s.batch_key_lookups, Relaxed);
    }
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
        pub fn remove_tenant(tid: TenantId) => drop(self.0.remove(&tid));
    }
}
pub struct QosMemTracker(u64, u64, AtomicU64, AtomicU64, Arc<AtomicU64>, String, Option<Arc<GlobalMemoryBudget>>, AtomicU64);
impl QosMemTracker {
    qos_fns! { self;
        #[inline] pub fn try_alloc(bytes: u64) -> DbResult<()> => self.alloc_with_limit_reason(bytes, None);
        // Test the shared query limit with the reservation itself. Parallel scan
        // workers must not make admission decisions from a stale used_bytes().
        #[inline] fn alloc_with_limit_reason(bytes: u64, reason: Option<&'static str>) -> DbResult<()> => {
            let next = (bytes > 0).then(|| self.2.fetch_add(bytes, Relaxed).saturating_add(bytes));
            next.filter(|&n| n > self.0 || n > self.3.load(Acquire)).map_or(Ok(()), |n| self.slow_alloc(bytes, n, reason))
        };
        pub fn used_bytes() -> u64 => self.2.load(Relaxed);
        pub fn release(bytes: u64) => {
            if bytes > 0 {
                let _ = self.2.try_update(AcqRel, Relaxed, |c| Some(c.saturating_sub(bytes)));
                const CHUNK: u64 = 64 << 10;
                let mut cur_res = self.3.load(Acquire);
                loop {
                    let keep = self.2.load(Acquire).saturating_add(CHUNK);
                    let excess = cur_res.saturating_sub(keep);
                    if excess < CHUNK { break; }
                    let drop_bytes = excess - (excess % CHUNK);
                    match self.3.compare_exchange_weak(cur_res, cur_res - drop_bytes, AcqRel, Acquire) {
                        Ok(_) => {
                            let _ = self.4.try_update(AcqRel, Relaxed, |c| Some(c.saturating_sub(drop_bytes)));
                            if let Some(ref gb) = self.6 { gb.release_sql(drop_bytes); }
                            break;
                        }
                        Err(next) => cur_res = next,
                    }
                }
            }
        };
        #[cold] fn slow_alloc(bytes: u64, next: u64, reason: Option<&'static str>) -> DbResult<()> => {
            let (q, t, s, mut res) = (self.0, self.1, &self.5, self.3.load(Acquire)); let fail = |msg: String| {
                let _ = self.2.try_update(Relaxed, Relaxed, |c| Some(c.saturating_sub(bytes)));
                Err(DbError::QueryLimitExceeded(msg))
            }; if next > q { return fail(reason.map_or_else(|| format!("query memory quota exceeded ({next} > {q} bytes)"), str::to_owned)); }
            while next > res {
                let (nd, cap) = (next - res, (64u64 << 10).min(q.saturating_sub(res))); let want = nd.max(if t <= 4u64 << 20 { 0 } else { cap });
                let add = |c: u64| [nd, want][usize::from(c.saturating_add(want) <= t)];
                let upd = |c: u64| (c.saturating_add(add(c)) <= t).then(|| c + add(c)); match self.4.try_update(AcqRel, Relaxed, upd) {
                    Ok(c) => {
                        let chunk = add(c);
                        if let Some(ref gb) = self.6 && !gb.try_reserve_sql(chunk) {
                            self.4.fetch_sub(chunk, AcqRel);
                            return fail(format!(
                                "node global SQL memory budget exceeded ({} + {chunk} > {} bytes)",
                                gb.sql_qos_in_use_bytes(), gb.sql_qos_budget_bytes()
                            ));
                        }
                        res = self.3.fetch_add(chunk, AcqRel).saturating_add(chunk);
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
            self.4.fetch_sub(r, AcqRel);
            if let Some(ref gb) = self.6 { gb.release_sql(r); }
        }
    }
}
#[derive(Clone)]
pub struct QueryQos { pub deadline: Instant, pub statement_micros: i64, mem: Arc<QosMemTracker>, profile: Arc<QueryProfileCounters> }
impl QueryQos {
    qos_fns! { self;
        @a pub fn new(tenant: &TenantContext, timeout: Duration, tmem: Arc<AtomicU64>) -> Self => {
            Self::new_with_global(tenant, timeout, tmem, None)
        };
        @a pub fn new_with_global(tenant: &TenantContext, timeout: Duration, tmem: Arc<AtomicU64>, global: Option<Arc<GlobalMemoryBudget>>) -> Self => {
            let (q, f, s) = (&tenant.quota, 64u64 << 10, tenant.tenant_slug.clone());
            let (mq, mt) = (q.max_query_memory_bytes.max(f), q.max_tenant_memory_bytes.max(f));
            let mem = Arc::new(QosMemTracker(mq, mt, 0u64.into(), 0u64.into(), tmem, s, global, 0u64.into())); let now = Instant::now();
            let capped = timeout.min(Duration::from_secs(86_400)); let deadline = now.checked_add(capped).unwrap_or(now);
            let statement_micros = chrono::Utc::now().timestamp_micros(); Self { deadline, statement_micros, mem, profile: Arc::new(QueryProfileCounters::default()) }
        };
        pub fn mem_tracker() -> Arc<QosMemTracker> => self.mem.clone();
        pub fn profile() -> &Arc<QueryProfileCounters> => &self.profile;
        pub fn max_query_memory_bytes() -> u64 => self.mem.0;
        pub fn remaining_budget_bytes() -> u64 => self.mem.0.saturating_sub(self.mem.used_bytes());
        #[inline] pub fn check_deadline() -> DbResult<()> => (Instant::now() < self.deadline).then_some(())
            .ok_or_else(|| DbError::QueryLimitExceeded("query execution timeout exceeded".into()));
        #[inline] pub fn try_alloc(bytes: u64) -> DbResult<()> => self.mem.try_alloc(bytes);
        #[inline] pub(crate) fn alloc_with_limit_reason(bytes: u64, reason: Option<&'static str>) -> DbResult<()> => self.mem.alloc_with_limit_reason(bytes, reason);
        #[inline] pub fn release_mem(bytes: u64) => self.mem.release(bytes);
        pub fn used_bytes() -> u64 => self.mem.used_bytes();
        pub fn peak_reserved_bytes() -> u64 => self.mem.7.load(Relaxed);
    }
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
}
