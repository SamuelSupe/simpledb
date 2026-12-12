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
        let keeper = match &self.keeper {
            Some(clock) => Some(clock.get()),
            None => self.backend.fence_deadline(&self.claim),
        };
        let until = keeper.map_or(leader_until, |k| k.min(leader_until));
        Instant::now() < until
    }
}

impl PrimaryInner {
    // Timer delivery can lag behind a ready WAL response. The persister must
    // check both clocks itself, including after a retry or a stalled fsync.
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
    /// Bind the published HA claim before exposing the primary to requests.
    /// Rebinding a running writer or starting with an expired lease fails closed.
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
        self.inner.check_unfenced()
    }

    /// Apply a successful leader transaction using its send time. A late
    /// response cannot revive the claim, even if the keepalive is healthy.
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
