use dashmap::DashMap;
use simpledb_common::{Datum, DbError, DbResult, TenantContext, TenantId};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
#[derive(Default)]
pub struct TenantMemRegistry {
    by_tenant: DashMap<TenantId, Arc<AtomicU64>>,
}
impl TenantMemRegistry {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }
    pub fn counter_for(&self, tid: TenantId) -> Arc<AtomicU64> {
        self.by_tenant
            .get(&tid)
            .map(|e| e.value().clone())
            .unwrap_or_else(|| {
                self.by_tenant
                    .entry(tid)
                    .or_insert_with(|| Arc::new(AtomicU64::new(0)))
                    .value()
                    .clone()
            })
    }
    pub fn in_use_bytes(&self, tid: TenantId) -> u64 {
        self.by_tenant
            .get(&tid)
            .map_or(0, |e| e.value().load(Ordering::Relaxed))
    }
    pub fn remove_tenant(&self, tid: TenantId) {
        self.by_tenant.remove(&tid);
    }
}
pub struct QosMemTracker {
    max_query_mem: u64,
    max_tenant_mem: u64,
    query_mem: AtomicU64,
    tenant_mem: Arc<AtomicU64>,
    tenant_slug: String,
}
impl QosMemTracker {
    #[inline]
    pub fn try_alloc(&self, bytes: u64) -> DbResult<()> {
        if bytes == 0 {
            return Ok(());
        }
        let new_q = self
            .query_mem
            .fetch_add(bytes, Ordering::Relaxed)
            .saturating_add(bytes);
        if new_q > self.max_query_mem {
            self.query_mem.fetch_sub(bytes, Ordering::Relaxed);
            return Err(DbError::QueryLimitExceeded(format!(
                "query memory quota exceeded ({new_q} > {} bytes)",
                self.max_query_mem
            )));
        }
        let mut cur = self.tenant_mem.load(Ordering::Relaxed);
        loop {
            let next = cur.saturating_add(bytes);
            if next > self.max_tenant_mem {
                self.query_mem.fetch_sub(bytes, Ordering::Relaxed);
                return Err(DbError::QueryLimitExceeded(format!(
                    "tenant '{}' working memory quota exceeded ({next} > {} bytes)",
                    self.tenant_slug, self.max_tenant_mem
                )));
            }
            match self.tenant_mem.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => return Ok(()),
                Err(a) => cur = a,
            }
        }
    }
    pub fn used_bytes(&self) -> u64 {
        self.query_mem.load(Ordering::Relaxed)
    }
}
impl Drop for QosMemTracker {
    fn drop(&mut self) {
        let used = self.query_mem.load(Ordering::Relaxed);
        if used > 0 {
            self.tenant_mem.fetch_sub(used, Ordering::AcqRel);
        }
    }
}
pub struct QueryQos {
    pub deadline: Instant,
    pub statement_micros: i64,
    mem: Arc<QosMemTracker>,
}
impl QueryQos {
    pub fn new(tenant: &TenantContext, timeout: Duration, tenant_mem: Arc<AtomicU64>) -> Self {
        Self {
            statement_micros: chrono::Utc::now().timestamp_micros(),
            deadline: Instant::now() + timeout,
            mem: Arc::new(QosMemTracker {
                max_query_mem: tenant.quota.max_query_memory_bytes.max(64 * 1024),
                max_tenant_mem: tenant.quota.max_tenant_memory_bytes.max(64 * 1024),
                query_mem: AtomicU64::new(0),
                tenant_mem,
                tenant_slug: tenant.tenant_slug.clone(),
            }),
        }
    }
    pub fn mem_tracker(&self) -> Arc<QosMemTracker> {
        self.mem.clone()
    }
    #[inline]
    pub fn check_deadline(&self) -> DbResult<()> {
        if Instant::now() >= self.deadline {
            Err(DbError::QueryLimitExceeded(
                "query execution timeout exceeded".into(),
            ))
        } else {
            Ok(())
        }
    }
    #[inline]
    pub fn try_alloc(&self, bytes: u64) -> DbResult<()> {
        self.mem.try_alloc(bytes)
    }
    pub fn used_bytes(&self) -> u64 {
        self.mem.used_bytes()
    }
}
#[inline]
pub fn approx_row_bytes(row: &[Datum]) -> u64 {
    row.iter()
        .fold(32u64 + (row.len() as u64) * 24, |n, d| match d {
            Datum::String(s) => n.saturating_add(s.len() as u64),
            Datum::Bytes(b) => n.saturating_add(b.len() as u64),
            Datum::Jsonb(j) => n.saturating_add(j.as_bytes().len() as u64),
            _ => n,
        })
}
tokio::task_local! { pub(crate) static STATEMENT_MICROS: i64; }
