use super::*;
use crate::coord::{ClaimedLease, LeaseBackend, LeaseDeadline};
pub(super) struct LeaseFence {
    backend: Arc<dyn LeaseBackend>,
    claim: ClaimedLease,
    interval: Duration,
    leader_until: LeaseDeadline,
    keeper: Option<Arc<LeaseDeadline>>,
}
impl LeaseFence {
    fn valid(&self, leader_until: Instant) -> bool {
        let keeper = self
            .keeper
            .as_ref()
            .map(|c| c.get())
            .or_else(|| self.backend.fence_deadline(&self.claim));
        Instant::now() < keeper.map_or(leader_until, |k| k.min(leader_until))
    }
}
impl PrimaryInner {
    pub(super) fn lease_expired(&self) -> bool {
        let Some(fence) = self.lease_fence.get() else {
            return false;
        };
        if fence.valid(fence.leader_until.get()) {
            return false;
        }
        if !self.fenced.swap(true, Ordering::AcqRel) {
            self.durable_notify.notify_waiters();
            self.flush_notify.notify_one();
            tracing::error!(
                writer_epoch = self.writer_epoch,
                "HA lease deadline reached at storage — self-fencing primary"
            );
        }
        true
    }
}
impl PrimaryStorage {
    pub fn bind_lease_fence(
        &self,
        backend: Arc<dyn LeaseBackend>,
        claim: &ClaimedLease,
        interval: Duration,
    ) -> DbResult<()> {
        let state = LeaseFence {
            keeper: backend.shared_fence_deadline(claim),
            backend,
            claim: claim.clone(),
            interval,
            leader_until: LeaseDeadline::new(claim.claimed_at + interval),
        };
        if claim.record.writer_epoch != self.inner.writer_epoch
            || self.inner.lease_fence.set(state).is_err()
        {
            self.mark_fenced();
            return Err(DbError::WriterFenced);
        }
        // BUG-21: also attach lease expiry check to ManifestCoordinator so compaction, GC, and snapshot pins respect lease fence.
        let weak = Arc::downgrade(&self.inner);
        self.inner
            .manifest_coord
            .bind_lease_check(Arc::new(move || {
                weak.upgrade().is_none_or(|i| i.lease_expired())
            }));
        self.inner.check_unfenced()
    }
    pub fn confirm_lease_renewal(&self, sent: Instant) -> DbResult<()> {
        let Some(fence) = self.inner.lease_fence.get() else {
            return Ok(());
        };
        let next = sent + fence.interval;
        if self.inner.fenced.load(Ordering::Acquire)
            || !fence.valid(next)
            || !fence.leader_until.refresh(next, true)
        {
            self.mark_fenced();
            return Err(DbError::WriterFenced);
        }
        Ok(())
    }
}
