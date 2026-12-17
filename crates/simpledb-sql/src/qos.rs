use dashmap::DashMap;
use simpledb_common::{Datum, DbError, DbResult, GlobalMemoryBudget, TenantContext, TenantId};
use std::sync::atomic::Ordering::{AcqRel, Acquire, Relaxed};
use std::sync::{Arc, atomic::AtomicU64};
use std::time::{Duration, Instant};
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
pub struct QosMemTracker(u64, u64, AtomicU64, AtomicU64, Arc<AtomicU64>, String, Option<Arc<GlobalMemoryBudget>>);
impl QosMemTracker {
    qos_fns! { self;
        #[inline] pub fn try_alloc(bytes: u64) -> DbResult<()> => {
            let next = (bytes > 0).then(|| self.2.fetch_add(bytes, Relaxed).saturating_add(bytes));
            next.filter(|&n| n > self.0 || n > self.3.load(Acquire)).map_or(Ok(()), |n| self.slow_alloc(bytes, n))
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
        #[cold] fn slow_alloc(bytes: u64, next: u64) -> DbResult<()> => {
            let (q, t, s, mut res) = (self.0, self.1, &self.5, self.3.load(Acquire)); let fail = |msg: String| {
                let _ = self.2.try_update(Relaxed, Relaxed, |c| Some(c.saturating_sub(bytes)));
                Err(DbError::QueryLimitExceeded(msg))
            }; if next > q { return fail(format!("query memory quota exceeded ({next} > {q} bytes)")); }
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
pub struct QueryQos { pub deadline: Instant, pub statement_micros: i64, mem: Arc<QosMemTracker> }
impl QueryQos {
    qos_fns! { self;
        @a pub fn new(tenant: &TenantContext, timeout: Duration, tmem: Arc<AtomicU64>) -> Self => {
            Self::new_with_global(tenant, timeout, tmem, None)
        };
        @a pub fn new_with_global(tenant: &TenantContext, timeout: Duration, tmem: Arc<AtomicU64>, global: Option<Arc<GlobalMemoryBudget>>) -> Self => {
            let (q, f, s) = (&tenant.quota, 64u64 << 10, tenant.tenant_slug.clone());
            let (mq, mt) = (q.max_query_memory_bytes.max(f), q.max_tenant_memory_bytes.max(f));
            let mem = Arc::new(QosMemTracker(mq, mt, 0u64.into(), 0u64.into(), tmem, s, global)); let now = Instant::now();
            let capped = timeout.min(Duration::from_secs(86_400)); let deadline = now.checked_add(capped).unwrap_or(now);
            let statement_micros = chrono::Utc::now().timestamp_micros(); Self { deadline, statement_micros, mem }
        };
        pub fn mem_tracker() -> Arc<QosMemTracker> => self.mem.clone();
        #[inline] pub fn check_deadline() -> DbResult<()> => (Instant::now() < self.deadline).then_some(())
            .ok_or_else(|| DbError::QueryLimitExceeded("query execution timeout exceeded".into()));
        #[inline] pub fn try_alloc(bytes: u64) -> DbResult<()> => self.mem.try_alloc(bytes);
        #[inline] pub fn release_mem(bytes: u64) => self.mem.release(bytes);
        pub fn used_bytes() -> u64 => self.mem.used_bytes();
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
