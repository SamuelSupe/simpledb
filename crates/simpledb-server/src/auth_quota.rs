use dashmap::DashMap;
use parking_lot::Mutex;
use simpledb_common::{DEFAULT_TENANT_ID, DbError, DbResult, TenantContext, TenantId};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::Instant;
const ONE_SEC_NS: u64 = 1_000_000_000;
const ONE_SEC_FP: u128 = (ONE_SEC_NS as u128) << 36;
/// BUG-125: Single-word atomic sentinel sealing `qps_ns` when a tenant transitions from
/// exact-nanosecond lock-free GCRA to Q92.36 fixed-point GCRA (`buckets` mutex).
const QPS_FP_SENTINEL: u64 = u64::MAX;
/// Exact Q92.36 fixed-point GCRA step: for every `1 <= rate <= u32::MAX` and positive costs `c_i`,
/// `sum(gcra_step(c_i, rate)) <= ONE_SEC_FP  <==>  sum(c_i) <= rate` (zero rate inflation & exact burst).
#[inline]
pub fn gcra_step_fp(rate_per_sec: u32, cost: u32) -> Option<u128> {
    if rate_per_sec == 0 {
        return None;
    }
    let c = cost.max(1);
    if c > rate_per_sec {
        return None;
    }
    Some((u128::from(c) * ONE_SEC_FP) / u128::from(rate_per_sec))
}
#[inline]
fn gcra_exact_ns_step(rate_per_sec: u32, cost: u32) -> Option<u64> {
    if rate_per_sec == 0 || !ONE_SEC_NS.is_multiple_of(u64::from(rate_per_sec)) {
        return None;
    }
    let c = cost.max(1);
    if c > rate_per_sec {
        return None;
    }
    Some((ONE_SEC_NS / u64::from(rate_per_sec)) * u64::from(c))
}
struct TenantGuardState {
    epoch: Instant,
    /// Lock-free exact nanosecond QPS bucket used whenever `1_000_000_000 % rate == 0`
    /// and no non-divisor rate has transitioned this tenant to Q92.36 fractional mode.
    /// Sealed to `QPS_FP_SENTINEL` (`u64::MAX`) atomically upon migrating into `buckets`.
    qps_ns: AtomicU64,
    write_ns: Mutex<u64>,
    buckets: Mutex<(u128, u128)>, // (qps_next_fp, write_next_fp) updated atomically together
    in_flight: AtomicU32,
}
impl TenantGuardState {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            epoch: Instant::now(),
            qps_ns: AtomicU64::new(0),
            write_ns: Mutex::new(0),
            buckets: Mutex::new((0, 0)),
            in_flight: AtomicU32::new(0),
        })
    }
    #[inline]
    fn now_ns(&self) -> u64 {
        ONE_SEC_NS
            .saturating_add(
                self.epoch
                    .elapsed()
                    .as_nanos()
                    .min((QPS_FP_SENTINEL - 1) as u128) as u64,
            )
            .min(QPS_FP_SENTINEL - 1)
    }
    /// Returns `Some(true)` if admitted, `Some(false)` if rate-limited in ns mode, or
    /// `None` if `qps_ns` was sealed to `QPS_FP_SENTINEL` (caller must use `buckets`).
    #[inline]
    fn try_consume_qps_ns(&self, step_ns: u64) -> Option<bool> {
        let mut cur = self.qps_ns.load(Ordering::Acquire);
        loop {
            if cur == QPS_FP_SENTINEL {
                return None;
            }
            let now_ns = self.now_ns();
            let min_ns = now_ns - ONE_SEC_NS;
            let Some(next) = cur.max(min_ns).checked_add(step_ns) else {
                return Some(false);
            };
            if next >= QPS_FP_SENTINEL || next > now_ns {
                return Some(false);
            }
            match self
                .qps_ns
                .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => return Some(true),
                Err(v) => cur = v,
            }
        }
    }
}
pub struct ConcurrencyGuard {
    state: Arc<TenantGuardState>,
}
impl Drop for ConcurrencyGuard {
    fn drop(&mut self) {
        self.state.in_flight.fetch_sub(1, Ordering::AcqRel);
    }
}
pub struct QuotaEnforcer {
    default_tenant: Arc<TenantGuardState>,
    tenants: DashMap<TenantId, Arc<TenantGuardState>>,
}
impl Default for QuotaEnforcer {
    fn default() -> Self {
        let default_tenant = TenantGuardState::new();
        let tenants = DashMap::new();
        tenants.insert(DEFAULT_TENANT_ID, default_tenant.clone());
        Self {
            default_tenant,
            tenants,
        }
    }
}
impl QuotaEnforcer {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }
    pub fn acquire(&self, tenant: &TenantContext, is_write: bool) -> DbResult<ConcurrencyGuard> {
        self.acquire_n(tenant, is_write, 1)
    }
    pub fn remove_tenant(&self, tid: TenantId) {
        if tid != DEFAULT_TENANT_ID {
            self.tenants.remove(&tid);
        }
    }
    #[inline]
    fn state_for(&self, tid: TenantId) -> Arc<TenantGuardState> {
        if tid == DEFAULT_TENANT_ID {
            return self.default_tenant.clone();
        }
        self.tenants
            .get(&tid)
            .map(|h| h.value().clone())
            .unwrap_or_else(|| {
                self.tenants
                    .entry(tid)
                    .or_insert_with(TenantGuardState::new)
                    .value()
                    .clone()
            })
    }
    pub fn acquire_n(
        &self,
        tenant: &TenantContext,
        is_write: bool,
        cost: u32,
    ) -> DbResult<ConcurrencyGuard> {
        let st = self.state_for(tenant.tenant_id);
        // Check concurrency BEFORE deducting QPS/write tokens so rejected requests never burn rate tokens.
        let max_conc = tenant.quota.max_concurrent_queries;
        let mut cur = st.in_flight.load(Ordering::Acquire);
        loop {
            if cur >= max_conc {
                return Err(DbError::RateLimited(format!(
                    "tenant '{}' exceeded max_concurrent_queries ({max_conc})",
                    tenant.tenant_slug
                )));
            }
            match st.in_flight.compare_exchange_weak(
                cur,
                cur + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(v) => cur = v,
            }
        }
        let guard = ConcurrencyGuard { state: st };
        let st = &guard.state;
        // Lock-free exact-nanosecond GCRA fast path when rate divides 1_000_000_000 cleanly
        // (including defaults max_qps=10_000_000 / max_write_qps=5_000_000): reads take ZERO locks.
        // BUG-125: Single-word `QPS_FP_SENTINEL` guarantees linearizable handoff to FP mode.
        if let Some(qps_step_ns) = gcra_exact_ns_step(tenant.quota.max_qps, cost) {
            if !is_write {
                match st.try_consume_qps_ns(qps_step_ns) {
                    Some(true) => return Ok(guard),
                    Some(false) => {
                        return Err(DbError::RateLimited(format!(
                            "tenant '{}' exceeded max_qps ({})",
                            tenant.tenant_slug, tenant.quota.max_qps
                        )));
                    }
                    None => {}
                }
            } else if let Some(w_step_ns) = gcra_exact_ns_step(tenant.quota.max_write_qps, cost) {
                let mut w_next = st.write_ns.lock();
                if st.qps_ns.load(Ordering::Acquire) != QPS_FP_SENTINEL {
                    let now_ns = st.now_ns();
                    let min_ns = now_ns - ONE_SEC_NS;
                    let cand_w = (*w_next).max(min_ns).checked_add(w_step_ns);
                    if cand_w.is_none_or(|cw| cw >= QPS_FP_SENTINEL || cw > now_ns) {
                        return Err(DbError::RateLimited(format!(
                            "tenant '{}' exceeded max_write_qps ({})",
                            tenant.tenant_slug, tenant.quota.max_write_qps
                        )));
                    }
                    match st.try_consume_qps_ns(qps_step_ns) {
                        Some(true) => {
                            *w_next = cand_w.unwrap();
                            drop(w_next);
                            return Ok(guard);
                        }
                        Some(false) => {
                            return Err(DbError::RateLimited(format!(
                                "tenant '{}' exceeded max_qps ({})",
                                tenant.tenant_slug, tenant.quota.max_qps
                            )));
                        }
                        None => {}
                    }
                }
                // Release `write_ns` before acquiring `buckets` to preserve strict lock order (`buckets -> write_ns`).
                drop(w_next);
            }
        }
        // BUG-42: validate & commit write_bucket + qps_bucket atomically with exact Q92.36 fixed-point GCRA.
        let write_step = if is_write {
            Some(
                gcra_step_fp(tenant.quota.max_write_qps, cost).ok_or_else(|| {
                    DbError::RateLimited(format!(
                        "tenant '{}' exceeded max_write_qps ({})",
                        tenant.tenant_slug, tenant.quota.max_write_qps
                    ))
                })?,
            )
        } else {
            None
        };
        let qps_step = gcra_step_fp(tenant.quota.max_qps, cost).ok_or_else(|| {
            DbError::RateLimited(format!(
                "tenant '{}' exceeded max_qps ({})",
                tenant.tenant_slug, tenant.quota.max_qps
            ))
        })?;
        // BUG-85 + BUG-125: sample elapsed time INSIDE the bucket mutex; atomically seal `qps_ns`
        // under `buckets -> write_ns` lock order so no concurrent read or write can slip past.
        let mut b = st.buckets.lock();
        if st.qps_ns.load(Ordering::Acquire) != QPS_FP_SENTINEL {
            let w_guard = st.write_ns.lock();
            let prev_qps = st.qps_ns.swap(QPS_FP_SENTINEL, Ordering::AcqRel);
            if prev_qps != QPS_FP_SENTINEL {
                b.0 = b.0.max((prev_qps as u128) << 36);
                b.1 = b.1.max((*w_guard as u128) << 36);
            }
        }
        let now_fp = ONE_SEC_FP.saturating_add(st.epoch.elapsed().as_nanos() << 36);
        let min_fp = now_fp - ONE_SEC_FP;
        let next_w = if let Some(ws) = write_step {
            let nw = b.1.max(min_fp).saturating_add(ws);
            if nw > now_fp {
                return Err(DbError::RateLimited(format!(
                    "tenant '{}' exceeded max_write_qps ({})",
                    tenant.tenant_slug, tenant.quota.max_write_qps
                )));
            }
            Some(nw)
        } else {
            None
        };
        let next_q = b.0.max(min_fp).saturating_add(qps_step);
        if next_q > now_fp {
            return Err(DbError::RateLimited(format!(
                "tenant '{}' exceeded max_qps ({})",
                tenant.tenant_slug, tenant.quota.max_qps
            )));
        }
        b.0 = next_q;
        if let Some(nw) = next_w {
            b.1 = nw;
        }
        drop(b);
        Ok(guard)
    }
}
