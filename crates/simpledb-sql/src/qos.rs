use dashmap::DashMap;
use simpledb_common::{Datum, DbError, DbResult, TenantContext, TenantId};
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
pub struct TenantMemRegistry(DashMap<TenantId, Arc<AtomicU64>>);
impl TenantMemRegistry {
    qos_fns! { self;
        @a pub fn new() -> Arc<Self> => Arc::new(Self::default());
        pub fn counter_for(tid: TenantId) -> Arc<AtomicU64> => self.0.get(&tid).map_or_else(
            || self.0.entry(tid).or_default().value().clone(),
            |e| e.value().clone(),
        );
        pub fn in_use_bytes(t: TenantId) -> u64 =>
            self.0.get(&t).map_or(0, |e| e.value().load(Relaxed));
        pub fn remove_tenant(tid: TenantId) => drop(self.0.remove(&tid));
    }
}
pub struct QosMemTracker(u64, u64, AtomicU64, AtomicU64, Arc<AtomicU64>, String);
impl QosMemTracker {
    qos_fns! { self;
        #[inline] pub fn try_alloc(bytes: u64) -> DbResult<()> => {
            let next = (bytes > 0).then(|| self.2.fetch_add(bytes, Relaxed).saturating_add(bytes));
            next.filter(|&n| n > self.0 || n > self.3.load(Acquire))
                .map_or(Ok(()), |n| self.slow_alloc(bytes, n))
        };
        pub fn used_bytes() -> u64 => self.2.load(Relaxed);
        #[cold] fn slow_alloc(bytes: u64, next: u64) -> DbResult<()> => {
            let (q, t, s, mut res) = (self.0, self.1, &self.5, self.3.load(Acquire));
            let fail = |is_t: bool, g, l| {
                self.2.fetch_sub(bytes, Relaxed);
                let p = if is_t { format!("tenant '{s}' working") } else { "query".into() };
                let msg = format!("{p} memory quota exceeded ({g} > {l} bytes)");
                Err(DbError::QueryLimitExceeded(msg))
            };
            if next > q { return fail(false, next, q); }
            while next > res {
                let (nd, cap) = (next - res, (64u64 << 10).min(q.saturating_sub(res)));
                let want = nd.max(if t <= 4u64 << 20 { 0 } else { cap });
                let add = |c: u64| [nd, want][usize::from(c.saturating_add(want) <= t)];
                let upd = |c: u64| (c.saturating_add(add(c)) <= t).then(|| c + add(c));
                match self.4.try_update(AcqRel, Relaxed, upd) {
                    Ok(c) => res = self.3.fetch_add(add(c), AcqRel).saturating_add(add(c)),
                    Err(c) => return fail(true, c.saturating_add(nd), t),
                }
            }
            Ok(())
        };
    }
}
impl Drop for QosMemTracker {
    fn drop(&mut self) {
        let r = *self.3.get_mut();
        let _ = (r > 0).then(|| self.4.fetch_sub(r, AcqRel));
    }
}
pub struct QueryQos {
    pub deadline: Instant,
    pub statement_micros: i64,
    mem: Arc<QosMemTracker>,
}
impl QueryQos {
    qos_fns! { self;
        @a pub fn new(tenant: &TenantContext, timeout: Duration, tmem: Arc<AtomicU64>) -> Self => {
            let (q, f, s) = (&tenant.quota, 64u64 << 10, tenant.tenant_slug.clone());
            let (mq, mt) = (q.max_query_memory_bytes.max(f), q.max_tenant_memory_bytes.max(f));
            let mem = Arc::new(QosMemTracker(mq, mt, 0u64.into(), 0u64.into(), tmem, s));
            let now = Instant::now();
            let capped = timeout.min(Duration::from_secs(86_400));
            let deadline = now.checked_add(capped).unwrap_or(now);
            let statement_micros = chrono::Utc::now().timestamp_micros();
            Self { deadline, statement_micros, mem }
        };
        pub fn mem_tracker() -> Arc<QosMemTracker> => self.mem.clone();
        #[inline] pub fn check_deadline() -> DbResult<()> => (Instant::now() < self.deadline)
            .then_some(())
            .ok_or_else(|| DbError::QueryLimitExceeded("query execution timeout exceeded".into()));
        #[inline] pub fn try_alloc(bytes: u64) -> DbResult<()> => self.mem.try_alloc(bytes);
        pub fn used_bytes() -> u64 => self.mem.used_bytes();
    }
}
#[inline]
pub fn approx_row_bytes(row: &[Datum]) -> u64 {
    row.iter().fold(32 + row.len() as u64 * 24, |n, d| match d {
        Datum::String(s) => n.saturating_add(s.len() as u64),
        Datum::Bytes(b) => n.saturating_add(b.len() as u64),
        Datum::Jsonb(j) => n.saturating_add(j.as_bytes().len() as u64),
        _ => n,
    })
}
tokio::task_local! { pub(crate) static STATEMENT_MICROS: i64; }
