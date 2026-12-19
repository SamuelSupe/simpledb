use dashmap::DashMap;
use parking_lot::Mutex;
use simpledb_common::{DEFAULT_TENANT_ID, DbError, DbResult, TenantContext, TenantId};
use std::sync::{Arc, atomic::{AtomicU32, AtomicU64, Ordering}};
use std::time::Instant;
const ONE_SEC_NS: u64 = 1_000_000_000;
const ONE_SEC_FP: u128 = (ONE_SEC_NS as u128) << 36;
const QPS_FP_SENTINEL: u64 = u64::MAX;
fns! {
    #[inline] pub fn gcra_step_fp(rate: u32, cost: u32) -> Option<u128> { let c = cost.max(1); (rate > 0 && c <= rate).then(|| (u128::from(c) * ONE_SEC_FP) / u128::from(rate)) }
    #[inline] fn gcra_exact_ns_step(rate: u32, cost: u32) -> Option<u64> { let c = cost.max(1); (rate > 0 && c <= rate && ONE_SEC_NS.is_multiple_of(u64::from(rate))).then(|| (ONE_SEC_NS / u64::from(rate)) * u64::from(c)) }
    fn rate_err(t: &TenantContext, k: &str, max: u32) -> DbError { DbError::RateLimited(format!("tenant '{}' exceeded {k} ({max})", t.tenant_slug)) }
}
structs! {
    struct TenantGuardState { epoch: Instant, qps_ns: AtomicU64, write_ns: AtomicU64, buckets: Mutex<(u128, u128)>, in_flight: AtomicU32 }
    pub struct ConcurrencyGuard { state: Arc<TenantGuardState> }
    pub struct QuotaEnforcer { default_tenant: Arc<TenantGuardState>, tenants: DashMap<TenantId, Arc<TenantGuardState>> }
}
impl TenantGuardState {
    fns! {
        fn new() -> Arc<Self> { Arc::new(Self { epoch: Instant::now(), qps_ns: AtomicU64::new(0), write_ns: AtomicU64::new(0), buckets: Mutex::new((0, 0)), in_flight: AtomicU32::new(0) }) }
        #[inline] fn now_ns(&self) -> u64 { let el = self.epoch.elapsed().as_nanos().min((QPS_FP_SENTINEL - 1) as u128) as u64; ONE_SEC_NS.saturating_add(el).min(QPS_FP_SENTINEL - 1) }
        #[inline] fn try_consume_qps_ns(&self, step_ns: u64) -> Option<bool> {
            let mut cur = self.qps_ns.load(Ordering::Acquire); loop {
                ret_if!(cur == QPS_FP_SENTINEL, None); let now = self.now_ns();
                let Some(next) = cur.max(now - ONE_SEC_NS).checked_add(step_ns) else { return Some(false); };
                ret_if!(next == QPS_FP_SENTINEL || next > now, Some(false));
                match self.qps_ns.compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire) { Ok(_) => return Some(true), Err(v) => cur = v }
            }
        }
        #[inline] fn try_consume_write_ns(&self, step_ns: u64) -> Option<bool> {
            let mut cur = self.write_ns.load(Ordering::Acquire); loop {
                ret_if!(cur == QPS_FP_SENTINEL, None); let now = self.now_ns();
                let Some(next) = cur.max(now - ONE_SEC_NS).checked_add(step_ns) else { return Some(false); };
                ret_if!(next == QPS_FP_SENTINEL || next > now, Some(false));
                match self.write_ns.compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire) { Ok(_) => return Some(true), Err(v) => cur = v }
            }
        }
    }
}
impl Drop for ConcurrencyGuard { fns! { fn drop(&mut self) { self.state.in_flight.fetch_sub(1, Ordering::AcqRel); } } }
impl Default for QuotaEnforcer {
    fns! {
        fn default() -> Self {
            let (default_tenant, tenants) = (TenantGuardState::new(), DashMap::new()); tenants.insert(DEFAULT_TENANT_ID, default_tenant.clone());
            Self { default_tenant, tenants }
        }
    }
}
impl QuotaEnforcer {
    fns! {
        pub fn new() -> Arc<Self> { Arc::new(Self::default()) }
        pub fn acquire(&self, t: &TenantContext, w: bool) -> DbResult<ConcurrencyGuard> { self.acquire_n(t, w, 1) }
        pub fn remove_tenant(&self, tid: TenantId) { when!(tid != DEFAULT_TENANT_ID => { self.tenants.remove(&tid); }); }
        pub fn prune_tenants(&self, live: &std::collections::HashSet<TenantId>) { self.tenants.retain(|tid, st| *tid == DEFAULT_TENANT_ID || live.contains(tid) || st.in_flight.load(Ordering::Acquire) > 0); }
        #[inline] fn state_for(&self, tid: TenantId) -> Arc<TenantGuardState> {
            ret_if!(tid == DEFAULT_TENANT_ID, self.default_tenant.clone());
            self.tenants.get(&tid).map(|h| h.value().clone()).unwrap_or_else(|| self.tenants.entry(tid).or_insert_with(TenantGuardState::new).value().clone())
        }
        pub fn acquire_n(&self, t: &TenantContext, is_write: bool, cost: u32) -> DbResult<ConcurrencyGuard> {
            let (st, q) = (self.state_for(t.tenant_id), &t.quota); let mut cur = st.in_flight.load(Ordering::Acquire); loop {
                bail_if!(cur >= q.max_concurrent_queries, rate_err(t, "max_concurrent_queries", q.max_concurrent_queries));
                match st.in_flight.compare_exchange_weak(cur, cur + 1, Ordering::AcqRel, Ordering::Acquire) { Ok(_) => break, Err(v) => cur = v }
            }
            let guard = ConcurrencyGuard { state: st }; let st = &guard.state; if let Some(q_ns) = gcra_exact_ns_step(q.max_qps, cost) {
                if !is_write {
                    match st.try_consume_qps_ns(q_ns) {
                        Some(true) => return Ok(guard), Some(false) => return Err(rate_err(t, "max_qps", q.max_qps)), None => {}
                    }
                } else if let Some(w_ns) = gcra_exact_ns_step(q.max_write_qps, cost) {
                    if st.qps_ns.load(Ordering::Acquire) != QPS_FP_SENTINEL {
                        match st.try_consume_write_ns(w_ns) {
                            Some(true) => match st.try_consume_qps_ns(q_ns) {
                                Some(true) => return Ok(guard),
                                Some(false) => return Err(rate_err(t, "max_qps", q.max_qps)),
                                None => {}
                            },
                            Some(false) => return Err(rate_err(t, "max_write_qps", q.max_write_qps)),
                            None => {}
                        }
                    }
                }
            }
            let w_step = is_write.then(|| gcra_step_fp(q.max_write_qps, cost).ok_or_else(|| rate_err(t, "max_write_qps", q.max_write_qps))).transpose()?;
            let q_step = gcra_step_fp(q.max_qps, cost).ok_or_else(|| rate_err(t, "max_qps", q.max_qps))?; let mut b = st.buckets.lock();
            if st.qps_ns.load(Ordering::Acquire) != QPS_FP_SENTINEL {
                let prev_w = st.write_ns.swap(QPS_FP_SENTINEL, Ordering::AcqRel);
                let prev = st.qps_ns.swap(QPS_FP_SENTINEL, Ordering::AcqRel);
                when!(prev != QPS_FP_SENTINEL => (b.0, b.1) = (b.0.max((prev as u128) << 36), b.1.max(((if prev_w == QPS_FP_SENTINEL { 0 } else { prev_w }) as u128) << 36)));
            }
            let now_fp = ONE_SEC_FP.saturating_add(st.epoch.elapsed().as_nanos() << 36); let min_fp = now_fp - ONE_SEC_FP;
            let next_w = w_step.map(|ws| { let nw = b.1.max(min_fp).saturating_add(ws); (nw <= now_fp).then_some(nw).ok_or_else(|| rate_err(t, "max_write_qps", q.max_write_qps)) }).transpose()?;
            let next_q = b.0.max(min_fp).saturating_add(q_step); bail_if!(next_q > now_fp, rate_err(t, "max_qps", q.max_qps));
            b.0 = next_q; if let Some(nw) = next_w { b.1 = nw; }
            drop(b); Ok(guard)
        }
    }
}
