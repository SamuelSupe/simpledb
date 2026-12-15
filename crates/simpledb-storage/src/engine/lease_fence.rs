use super::*;
use crate::coord::{ClaimedLease, LeaseBackend, LeaseDeadline};

def_struct! { pub(super) struct LeaseFence(Arc<dyn LeaseBackend>, ClaimedLease, Duration, LeaseDeadline, Option<Arc<LeaseDeadline>>); }
impl LeaseFence {
    def_fns! {
        fn valid(&self, until: Instant) -> bool {
            let k = self.4.as_ref().map(|c| c.get()).or_else(|| self.0.fence_deadline(&self.1));
            Instant::now() < k.map_or(until, |x| x.min(until))
        }
    }
}
impl PrimaryInner {
    def_fns! {
    pub(super) fn lease_expired(&self) -> bool {
        let f = some_or!(self.lease_fence.get() => return false);
        ret_if!(f.valid(f.3.get()), false);
        when!(!self.fenced.swap(true, AR) =>
            self.durable_notify.notify_waiters();
            self.flush_notify.notify_one();
            tracing::error!(writer_epoch = self.writer_epoch, "HA lease expired — self-fencing"));
        true
    }
    }
}
impl PrimaryStorage {
    def_fns! {
    pub fn bind_lease_fence(
        &self, bk: Arc<dyn LeaseBackend>, c: &ClaimedLease, iv: Duration,
    ) -> R<()> {
        let st = LeaseFence(bk.clone(), c.clone(), iv, LeaseDeadline::new(c.claimed_at + iv), bk.shared_fence_deadline(c));
        let bad = c.record.writer_epoch != self.inner.writer_epoch || self.inner.lease_fence.set(st).is_err();
        when!(bad => self.mark_fenced(); return Err(E::WriterFenced));
        // BUG-21: attach lease expiry check to ManifestCoordinator.
        let wk = Arc::downgrade(&self.inner);
        self.inner.manifest_coord.bind_lease_check(Arc::new(move || wk.upgrade().is_none_or(|i| i.lease_expired())));
        self.inner.check_unfenced()
    }
    pub fn confirm_lease_renewal(&self, sent: Instant) -> R<()> {
        let f = some_or!(self.inner.lease_fence.get() => return Ok(()));
        let ok = !self.inner.fenced.load(ACQ) && f.valid(sent + f.2) && f.3.refresh(sent + f.2, true);
        ret_if!(ok, Ok(()));
        self.mark_fenced();
        Err(E::WriterFenced)
    }
    }
}
