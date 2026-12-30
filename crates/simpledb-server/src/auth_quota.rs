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
        #[inline] fn peek_qps_ns_ok(&self, step_ns: u64) -> Option<bool> {
            let cur = self.qps_ns.load(Ordering::Acquire);
            ret_if!(cur == QPS_FP_SENTINEL, None);
            let now = self.now_ns();
            let Some(next) = cur.max(now - ONE_SEC_NS).checked_add(step_ns) else { return Some(false); };
            Some(next != QPS_FP_SENTINEL && next <= now)
        }
        #[inline] fn try_consume_qps_ns(&self, step_ns: u64) -> Option<bool> {
            let mut cur = self.qps_ns.load(Ordering::Acquire); loop {
                ret_if!(cur == QPS_FP_SENTINEL, None); let now = self.now_ns();
                let Some(next) = cur.max(now - ONE_SEC_NS).checked_add(step_ns) else { return Some(false); };
                ret_if!(next == QPS_FP_SENTINEL || next > now, Some(false));
                match self.qps_ns.compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire) { Ok(_) => return Some(true), Err(v) => cur = v }
            }
        }
        #[inline] fn try_consume_write_ns(&self, step_ns: u64) -> Option<Result<(u64, u64), ()>> {
            let mut cur = self.write_ns.load(Ordering::Acquire); loop {
                ret_if!(cur == QPS_FP_SENTINEL, None); let now = self.now_ns();
                let Some(next) = cur.max(now - ONE_SEC_NS).checked_add(step_ns) else { return Some(Err(())); };
                ret_if!(next == QPS_FP_SENTINEL || next > now, Some(Err(())));
                match self.write_ns.compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire) { Ok(_) => return Some(Ok((cur, next))), Err(v) => cur = v }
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
        pub fn acquire_concurrency(&self, t: &TenantContext) -> DbResult<ConcurrencyGuard> {
            let (st, q) = (self.state_for(t.tenant_id), &t.quota);
            let mut cur = st.in_flight.load(Ordering::Acquire);
            loop {
                bail_if!(cur >= q.max_concurrent_queries, rate_err(t, "max_concurrent_queries", q.max_concurrent_queries));
                match st.in_flight.compare_exchange_weak(cur, cur + 1, Ordering::AcqRel, Ordering::Acquire) {
                    Ok(_) => return Ok(ConcurrencyGuard { state: st }),
                    Err(v) => cur = v,
                }
            }
        }
        pub fn charge_qps_with_guard(&self, guard: &ConcurrencyGuard, t: &TenantContext, is_write: bool, cost: u32) -> DbResult<()> {
            self.charge_qps_state(&guard.state, t, is_write, cost)
        }
        pub fn charge_qps_n(&self, t: &TenantContext, is_write: bool, cost: u32) -> DbResult<()> {
            let st = self.state_for(t.tenant_id);
            self.charge_qps_state(&st, t, is_write, cost)
        }
        pub fn acquire_n(&self, t: &TenantContext, is_write: bool, cost: u32) -> DbResult<ConcurrencyGuard> {
            let guard = self.acquire_concurrency(t)?;
            self.charge_qps_state(&guard.state, t, is_write, cost)?;
            Ok(guard)
        }
        fn charge_qps_state(&self, st: &TenantGuardState, t: &TenantContext, is_write: bool, cost: u32) -> DbResult<()> {
            let q = &t.quota;
            let q_ns_opt = gcra_exact_ns_step(q.max_qps, cost);
            if !is_write {
                if let Some(q_ns) = q_ns_opt {
                    match st.try_consume_qps_ns(q_ns) {
                        Some(true) => return Ok(()),
                        Some(false) => return Err(rate_err(t, "max_qps", q.max_qps)),
                        None => {}
                    }
                }
                let q_step = gcra_step_fp(q.max_qps, cost).ok_or_else(|| rate_err(t, "max_qps", q.max_qps))?;
                let mut b = st.buckets.lock();
                if st.qps_ns.load(Ordering::Acquire) != QPS_FP_SENTINEL {
                    let prev = st.qps_ns.swap(QPS_FP_SENTINEL, Ordering::AcqRel);
                    when!(prev != QPS_FP_SENTINEL => b.0 = b.0.max((prev as u128) << 36));
                }
                let now_fp = ONE_SEC_FP.saturating_add(st.epoch.elapsed().as_nanos() << 36);
                let min_fp = now_fp - ONE_SEC_FP;
                let next_q = b.0.max(min_fp).saturating_add(q_step);
                bail_if!(next_q > now_fp, rate_err(t, "max_qps", q.max_qps));
                b.0 = next_q;
                drop(b);
                return Ok(());
            }
            if let (Some(q_ns), Some(w_ns)) = (q_ns_opt, gcra_exact_ns_step(q.max_write_qps, cost))
                && st.qps_ns.load(Ordering::Acquire) != QPS_FP_SENTINEL
                && st.write_ns.load(Ordering::Acquire) != QPS_FP_SENTINEL
            {
                if st.peek_qps_ns_ok(q_ns) == Some(false) {
                    return Err(rate_err(t, "max_qps", q.max_qps));
                }
                match st.try_consume_write_ns(w_ns) {
                    Some(Ok((old_w, new_w))) => match st.try_consume_qps_ns(q_ns) {
                        Some(true) => return Ok(()),
                        Some(false) => {
                            let _ = st.write_ns.compare_exchange(new_w, old_w, Ordering::AcqRel, Ordering::Acquire);
                            return Err(rate_err(t, "max_qps", q.max_qps));
                        }
                        None => {
                            let _ = st.write_ns.compare_exchange(new_w, old_w, Ordering::AcqRel, Ordering::Acquire);
                        }
                    },
                    Some(Err(())) => return Err(rate_err(t, "max_write_qps", q.max_write_qps)),
                    None => {}
                }
            }
            // Write slow path: keep `qps_ns` lock-free for readers whenever `max_qps` is exact!
            let w_step = gcra_step_fp(q.max_write_qps, cost).ok_or_else(|| rate_err(t, "max_write_qps", q.max_write_qps))?;
            let q_step = gcra_step_fp(q.max_qps, cost).ok_or_else(|| rate_err(t, "max_qps", q.max_qps))?;
            let mut b = st.buckets.lock();
            if st.write_ns.load(Ordering::Acquire) != QPS_FP_SENTINEL {
                let prev_w = st.write_ns.swap(QPS_FP_SENTINEL, Ordering::AcqRel);
                when!(prev_w != QPS_FP_SENTINEL => b.1 = b.1.max((prev_w as u128) << 36));
            }
            let now_fp = ONE_SEC_FP.saturating_add(st.epoch.elapsed().as_nanos() << 36);
            let min_fp = now_fp - ONE_SEC_FP;
            let next_w = b.1.max(min_fp).saturating_add(w_step);
            bail_if!(next_w > now_fp, rate_err(t, "max_write_qps", q.max_write_qps));
            if let Some(q_ns) = q_ns_opt {
                match st.try_consume_qps_ns(q_ns) {
                    Some(true) => {
                        b.1 = next_w;
                        drop(b);
                        return Ok(());
                    }
                    Some(false) => return Err(rate_err(t, "max_qps", q.max_qps)),
                    None => {}
                }
            }
            if st.qps_ns.load(Ordering::Acquire) != QPS_FP_SENTINEL {
                let prev = st.qps_ns.swap(QPS_FP_SENTINEL, Ordering::AcqRel);
                when!(prev != QPS_FP_SENTINEL => b.0 = b.0.max((prev as u128) << 36));
            }
            let next_q = b.0.max(min_fp).saturating_add(q_step);
            bail_if!(next_q > now_fp, rate_err(t, "max_qps", q.max_qps));
            b.0 = next_q;
            b.1 = next_w;
            drop(b); Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use simpledb_common::TenantQuota;

    #[test]
    fn b12_non_divisor_write_qps_keeps_read_fast_path_and_no_write_token_leak() {
        let qe = QuotaEnforcer::new();
        let mut t = TenantContext::default_tenant();
        t.tenant_id = 777;
        t.quota = TenantQuota {
            max_qps: 10,       // divides 10^9 -> lock-free read fast path!
            max_write_qps: 3,  // does NOT divide 10^9 -> uses write fixed-point fallback only
            max_concurrent_queries: 64,
            ..TenantQuota::default()
        };
        // 1. Perform a write (non-divisor max_write_qps) then verify read fast-path sentinel was NOT poisoned!
        { let _w = qe.acquire(&t, true).unwrap(); }
        {
            let st = qe.tenants.get(&t.tenant_id).unwrap();
            assert_ne!(
                st.qps_ns.load(Ordering::Acquire),
                QPS_FP_SENTINEL,
                "B12: non-divisor max_write_qps must NOT poison qps_ns read fast path"
            );
        }
        // 2. Drain remaining max_qps with reads (9 more to hit 10 total).
        for _ in 0..9 {
            let _r = qe.acquire(&t, false).unwrap();
        }
        // 3. Now both max_qps is exhausted while max_write_qps still has tokens; write must reject with max_qps
        //    and MUST NOT leak a write token from write_ns/fp_bucket!
        let w_before = {
            let st = qe.tenants.get(&t.tenant_id).unwrap();
            st.buckets.lock().1
        };
        assert!(qe.acquire(&t, true).is_err());
        let w_after = {
            let st = qe.tenants.get(&t.tenant_id).unwrap();
            st.buckets.lock().1
        };
        assert_eq!(w_before, w_after, "B12: rejected write must NOT consume write QPS token");
    }

    #[test]
    fn f02_acquire_concurrency_and_charge_qps_without_double_slot() {
        let qe = QuotaEnforcer::new();
        let mut t = TenantContext::default_tenant();
        t.tenant_id = 778;
        t.quota = TenantQuota {
            max_qps: 10,
            max_write_qps: 2,
            max_concurrent_queries: 1,
            ..TenantQuota::default()
        };
        let g = qe.acquire_concurrency(&t).unwrap();
        assert!(
            qe.acquire_concurrency(&t).is_err(),
            "F-02: second concurrent request must be rejected before body read"
        );
        // Charging QPS against the already-held concurrency guard must NOT require a second slot.
        qe.charge_qps_with_guard(&g, &t, true, 1).unwrap();
        drop(g);
        let g2 = qe.acquire_concurrency(&t).unwrap();
        qe.charge_qps_with_guard(&g2, &t, true, 1).unwrap();
        drop(g2);
        // Third write exceeds max_write_qps=2 even though concurrency slot is available.
        let g3 = qe.acquire_concurrency(&t).unwrap();
        assert!(qe.charge_qps_with_guard(&g3, &t, true, 1).is_err());
    }
}
