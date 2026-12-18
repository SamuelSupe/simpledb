use crate::prelude::*;
use parking_lot::Mutex;
use simpledb_common::config::StorageConfig;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::AtomicU64;
def_struct! {
    #[derive(Debug, Clone, Default)]
    pub struct WalCommitMetrics {
        pub pending_transactions: u64, pub pending_bytes: u64, pub oldest_pending_us: u64,
        pub rejected_total: u64, pub rejected_oldest_age_total: u64, pub queue_us_total: u64,
        pub encode_us_total: u64, pub persist_us_total: u64, pub persisted_batches_total: u64,
        pub voter_collect_total: u64, pub voter_collect_us_total: u64,
        pub sync_confirmed_total: u64, pub durability_waits_total: u64, pub durability_wait_us_total: u64,
        /// W0 confirm-latency breakdown & W1/W3 pipelining/throttling telemetry.
        pub prestage_hits_total: u64, pub prestage_fallbacks_total: u64,
        pub quorum_confirm_us_total: u64, pub quorum_confirm_count: u64, pub quorum_confirm_ewma_us: u64,
        pub post_quorum_publish_us_total: u64, pub pipelined_batches_total: u64, pub io_throttle_active_total: u64,
        pub proposal_attempts_total: u64,
        pub proposal_retries_total: u64,
        pub confirmation_probes_total: u64,
        pub confirmation_resolved_total: u64,
        pub proposal_unknown_total: u64,
        pub pending_fallback_total: u64,
        pub pending_snapshot_batches: u64,
        pub pending_snapshot_oldest_ms: u64,
        pub archive_batches_total: u64,
        pub archive_publish_us_total: u64,
        pub archive_remaining: u64,
        pub archive_slot_wait_us_total: u64,
        pub archive_inflight_bytes: u64,
        pub archive_uploaded_bytes_total: u64,
        pub recovery_bytes_total: u64,
        pub recovery_slot_wait_us_total: u64,
        pub proposal_inflight_bytes: u64,
        pub background_io_isolated: u64,
        pub compaction_io_pct: u64,
        pub archive_admission_waits_total: u64,
        pub lease_admission_waits_total: u64,
        pub previous_batch_wait_us_total: u64,
        pub overlap_batches_total: u64,
        pub overlap_extra_txns_total: u64,
        pub collect_budget_us_total: u64,
        pub collect_elapsed_us_total: u64,
        pub collect_windows_total: u64,
        pub collect_extra_txns_total: u64,
        pub collect_empty_total: u64,
        pub collect_overshoot_us_total: u64,
        pub confirm_over_100ms_total: u64,
        pub proposal_elapsed_us_total: u64,
        pub confirmation_elapsed_us_total: u64,
        pub proposal_slow_total: u64,
    }
    #[derive(Default)]
    struct Pending(usize, u64, usize, HashMap<TenantId, usize>, BTreeMap<Instant, usize>);
    pub(crate) struct CommitQueue(usize, usize, usize, Option<Duration>, Mutex<Pending>, tokio::sync::Notify, [AtomicU64; 30]);
}
impl CommitQueue {
    def_fns! {
        pub(crate) fn new(c: &StorageConfig) -> Arc<Self> {
            Arc::new(Self(
                c.wal_max_pending_transactions.max(1), c.wal_max_pending_bytes.max(1),
                c.wal_max_pending_tenant_bytes.max(1), (c.wal_max_pending_age_ms > 0).then(|| ms(c.wal_max_pending_age_ms)),
                Mutex::default(), tokio::sync::Notify::new(), [0; 30].map(AtomicU64::new),
            ))
        }
        fn inc(&self, i: usize, v: u64) { self.6[i].fetch_add(v, RLX); }
        pub(crate) fn record_encode(&self, s: Instant) { self.inc(2, s.elapsed().as_micros() as u64); }
        pub(crate) fn record_persist(&self, s: Instant, ok: bool) {
            let us = s.elapsed().as_micros() as u64;
            self.inc(3, us);
            if us >= 100_000 { self.inc(25, 1); }
            // Only the pre-order admission guard uses this decaying peak.
            // A long commit must not permanently throttle the next epoch.
            let _ = self.6[28].try_update(RLX, RLX, |old| Some((old * 15 / 16).max(us.min(150_000))));
            self.inc(4, u64::from(ok));
            if ok {
                self.inc(12, us);
                self.inc(13, 1);
                let _ = self.6[14].try_update(RLX, RLX, |cur| {
                    let next = if cur == 0 { us } else { (cur.saturating_mul(7).saturating_add(us)) / 8 };
                    Some(next)
                });
            }
        }
        pub(crate) fn record_overlap(&self, elapsed: Duration, extra: usize) {
            self.inc(18, elapsed.as_micros() as u64);
            self.inc(26, 1);
            self.inc(27, extra as u64);
        }
        pub(crate) fn record_collect(&self, prior_us: u64, budget: Duration, spent: Duration, extra: usize) {
            self.inc(18, prior_us);
            if budget.is_zero() { return; }
            self.inc(19, budget.as_micros() as u64);
            self.inc(20, spent.as_micros() as u64);
            self.inc(21, 1);
            self.inc(22, extra as u64);
            self.inc(23, u64::from(extra == 0));
            self.inc(24, spent.saturating_sub(budget).as_micros() as u64);
        }
        pub(crate) fn record_prestage(&self, hit: bool) { self.inc(if hit { 10 } else { 11 }, 1); }
        pub(crate) fn record_post_quorum_publish(&self, s: Instant) { self.inc(15, s.elapsed().as_micros() as u64); }
        pub(crate) fn record_pipelined_batch(&self) { self.inc(16, 1); }
        pub(crate) fn record_lease_wait(&self) { self.inc(17, 1); }
        pub(crate) fn record_archive_wait(&self) { self.inc(29, 1); }
        pub(crate) fn lease_budget(&self) -> Duration {
            let avg = self.quorum_confirm_ewma_us().saturating_mul(2);
            let tail = self.6[28].load(RLX).saturating_add(self.oldest_pending_us());
            Duration::from_micros(avg.max(tail).clamp(20_000, 150_000))
        }
        pub(crate) fn quorum_confirm_ewma_us(&self) -> u64 { self.6[14].load(RLX) }
        pub(crate) fn oldest_pending_us(&self) -> u64 {
            self.4.lock().4.first_key_value().map_or(0, |(t, _)| t.elapsed().as_micros() as u64)
        }
        pub(crate) fn record_sync_confirmed(&self, n: usize) { self.inc(5, n as u64); }
        pub(crate) fn record_voter_collect(&self, elapsed: Duration) { self.inc(8, 1); self.inc(9, elapsed.as_micros() as u64); }
        pub(crate) fn record_durability_wait(&self, s: Instant) { self.inc(6, 1); self.inc(7, s.elapsed().as_micros() as u64); }
        pub(crate) fn snapshot(&self) -> WalCommitMetrics {
            let (p, g) = (self.4.lock(), |i: usize| self.6[i].load(RLX)); WalCommitMetrics {
                pending_transactions: p.0 as u64, pending_bytes: p.2 as u64,
                oldest_pending_us: p.4.first_key_value().map_or(0, |(t, _)| t.elapsed().as_micros() as u64),
                rejected_total: g(0), rejected_oldest_age_total: p.1, queue_us_total: g(1),
                encode_us_total: g(2), persist_us_total: g(3), persisted_batches_total: g(4), voter_collect_total: g(8), voter_collect_us_total: g(9),
                sync_confirmed_total: g(5), durability_waits_total: g(6), durability_wait_us_total: g(7),
                prestage_hits_total: g(10), prestage_fallbacks_total: g(11),
                quorum_confirm_us_total: g(12), quorum_confirm_count: g(13), quorum_confirm_ewma_us: g(14),
                post_quorum_publish_us_total: g(15), pipelined_batches_total: g(16), lease_admission_waits_total: g(17),
                previous_batch_wait_us_total: g(18),
                overlap_batches_total: g(26), overlap_extra_txns_total: g(27),
                collect_budget_us_total: g(19),
                collect_elapsed_us_total: g(20),
                collect_windows_total: g(21),
                collect_extra_txns_total: g(22),
                collect_empty_total: g(23),
                collect_overshoot_us_total: g(24),
                confirm_over_100ms_total: g(25),
                archive_admission_waits_total: g(29),
                ..Default::default()
            }
        }
        pub(crate) async fn wait_for_progress(&self) {
            let lim = some_or!(self.3 => return); let dl = tokio::time::Instant::now() + lim.min(Duration::from_secs(1)); loop {
                let notified = self.5.notified(); tokio::pin!(notified);
                notified.as_mut().enable(); let old = self.4.lock().4.first_key_value().map(|(s, _)| s.elapsed());
                brk_if!(old.is_none_or(|e| e < lim / 2) || tokio::time::timeout_at(dl, notified).await.is_err());
            }
        }
        pub(crate) fn admit(self: &Arc<Self>, tenant: TenantId, bytes: usize) -> R<CommitPermit> {
            let (bytes, tc, mut p) = (bytes.min(self.1), bytes.min(self.1).min(self.2), self.4.lock());
            let tb = p.3.get(&tenant).copied().unwrap_or(0); let full = p.0 >= self.0 || bytes > self.1 - p.2 || tc > self.2 - tb;
            let exp = !full && self.3.zip(p.4.first_key_value()).is_some_and(|(l, (s, _))| s.elapsed() >= l);
            when!(full || exp => p.1 += u64::from(exp); self.inc(0, 1); return Err(E::ServerBusy("WAL commit queue at capacity".into())));
            let since = Instant::now(); (p.0, p.2) = (p.0 + 1, p.2 + bytes); p.3.insert(tenant, tb + tc); *p.4.entry(since).or_default() += 1;
            Ok(CommitPermit(self.clone(), tenant, bytes, tc, since))
        }
    }
}
pub(crate) struct CommitPermit(Arc<CommitQueue>, TenantId, usize, usize, Instant);
impl CommitPermit { def_fns! { pub(crate) fn record_dequeued(&self) -> u64 { let e = self.4.elapsed().as_micros() as u64; self.0.inc(1, e); e } } }
impl Drop for CommitPermit {
    def_fns! {
        fn drop(&mut self) {
            let mut p = self.0.4.lock(); (p.0, p.2) = (p.0 - 1, p.2 - self.2);
            let b = p.3.get_mut(&self.1).expect("admitted tenant charge"); *b -= self.3;
            when!(*b == 0 => _ = p.3.remove(&self.1)); let c = p.4.get_mut(&self.4).expect("admitted commit timestamp"); *c -= 1;
            if *c == 0 { p.4.remove(&self.4); drop(p); when!(self.0.3.is_some_and(|l| self.4.elapsed() >= l / 2) => self.0.5.notify_waiters()); }
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn participant_waits_before_admission_but_cannot_extend_a_stall() {
        let q = CommitQueue::new(&StorageConfig { wal_max_pending_age_ms: 40,..StorageConfig::default() }); let held = q.admit(1, 64).unwrap();
        tokio::time::sleep(Duration::from_millis(45)).await; let wait = q.wait_for_progress();
        tokio::pin!(wait); assert!(futures::poll!(wait.as_mut()).is_pending()); assert_eq!(q.snapshot().pending_transactions, 1); drop(held);
        assert!(futures::poll!(wait.as_mut()).is_ready()); let next = q.admit(2, 64).unwrap();
        tokio::time::sleep(Duration::from_millis(45)).await; tokio::time::timeout(Duration::from_secs(1), q.wait_for_progress()).await.unwrap();
        assert!(matches!(q.admit(3, 64), Err(DbError::ServerBusy(_)))); drop(next); assert_eq!(q.snapshot().pending_transactions, 0);
    }
    #[test]
    fn stalled_commit_rejects_by_age_until_its_permit_is_released() {
        let q = CommitQueue::new(&StorageConfig { wal_max_pending_age_ms: 2,..StorageConfig::default() }); let held = q.admit(1, 64).unwrap();
        std::thread::sleep(Duration::from_millis(5)); assert!(matches!(q.admit(2, 64), Err(DbError::ServerBusy(_))));
        let m = q.snapshot(); assert_eq!((m.pending_transactions, m.rejected_oldest_age_total, m.rejected_total), (1, 1, 1));
        drop(held); assert!(q.admit(2, 64).is_ok());
    }
}
