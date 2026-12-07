use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::Instant;

use dashmap::DashMap;
use simpledb_common::{DbError, DbResult, TenantContext, TenantId};

/// Lock-free atomic token bucket using GCRA (virtual next-allowed timestamp in nanoseconds).
struct AtomicBucket {
    epoch: Instant,
    next_allowed_ns: AtomicU64,
}

impl AtomicBucket {
    fn new() -> Self { Self { epoch: Instant::now(), next_allowed_ns: AtomicU64::new(0) } }

    fn try_consume(&self, rate_per_sec: u32, cost: u32) -> bool {
        let rate = rate_per_sec.max(1) as u64;
        let step_ns = (1_000_000_000u64 / rate).max(1).saturating_mul(cost.max(1) as u64);
        let burst_ns = 1_000_000_000u64; // 1 second burst capacity (= rate_per_sec tokens)
        let now = burst_ns.saturating_add(self.epoch.elapsed().as_nanos() as u64);
        let min_allowed = now.saturating_sub(burst_ns);
        loop {
            let cur = self.next_allowed_ns.load(Ordering::Relaxed);
            let effective = cur.max(min_allowed);
            let next = effective.saturating_add(step_ns);
            if next > now { return false; }
            if self.next_allowed_ns.compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Relaxed).is_ok() {
                return true;
            }
        }
    }
}

struct TenantGuardState {
    qps_bucket: AtomicBucket,
    write_bucket: AtomicBucket,
    in_flight: Arc<AtomicU32>,
}

pub struct ConcurrencyGuard { in_flight: Arc<AtomicU32> }
impl Drop for ConcurrencyGuard {
    fn drop(&mut self) { self.in_flight.fetch_sub(1, Ordering::AcqRel); }
}

/// Lock-free per-tenant noisy-neighbor quota enforcer (GCRA QPS/write-QPS + concurrency cap).
#[derive(Default)]
pub struct QuotaEnforcer {
    tenants: DashMap<TenantId, Arc<TenantGuardState>>,
}

impl QuotaEnforcer {
    pub fn new() -> Arc<Self> { Arc::new(Self::default()) }

    pub fn acquire(&self, tenant: &TenantContext, is_write: bool) -> DbResult<ConcurrencyGuard> {
        self.acquire_n(tenant, is_write, 1)
    }

    pub fn remove_tenant(&self, tid: TenantId) {
        self.tenants.remove(&tid);
    }

    pub fn acquire_n(&self, tenant: &TenantContext, is_write: bool, cost: u32) -> DbResult<ConcurrencyGuard> {
        let st = if let Some(hit) = self.tenants.get(&tenant.tenant_id) {
            hit.value().clone()
        } else {
            self.tenants.entry(tenant.tenant_id).or_insert_with(|| Arc::new(TenantGuardState {
                qps_bucket: AtomicBucket::new(),
                write_bucket: AtomicBucket::new(),
                in_flight: Arc::new(AtomicU32::new(0)),
            })).value().clone()
        };
        if !st.qps_bucket.try_consume(tenant.quota.max_qps, cost) {
            return Err(DbError::RateLimited(format!("tenant '{}' exceeded max_qps ({})", tenant.tenant_slug, tenant.quota.max_qps)));
        }
        if is_write && !st.write_bucket.try_consume(tenant.quota.max_write_qps, cost) {
            return Err(DbError::RateLimited(format!("tenant '{}' exceeded max_write_qps ({})", tenant.tenant_slug, tenant.quota.max_write_qps)));
        }
        if st.in_flight.fetch_add(1, Ordering::AcqRel) >= tenant.quota.max_concurrent_queries {
            st.in_flight.fetch_sub(1, Ordering::AcqRel);
            return Err(DbError::RateLimited(format!("tenant '{}' exceeded max_concurrent_queries ({})", tenant.tenant_slug, tenant.quota.max_concurrent_queries)));
        }
        Ok(ConcurrencyGuard { in_flight: st.in_flight.clone() })
    }
}
