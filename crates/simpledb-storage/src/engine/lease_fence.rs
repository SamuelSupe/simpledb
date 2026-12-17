use super::*;
use crate::coord::{ClaimedLease, LeaseBackend, LeaseDeadline};
def_struct! {
    pub(super) struct LeaseFence(Arc<dyn LeaseBackend>, ClaimedLease, Duration, LeaseDeadline, Option<Arc<LeaseDeadline>>, Option<i64>);
}
impl LeaseFence {
    def_fns! {
        fn effective_deadline(&self, until: Instant) -> Instant {
            let k = self.4.as_ref().map(|c| c.get()).or_else(|| self.0.fence_deadline(&self.1)); k.map_or(until, |x| x.min(until))
        }
        fn valid(&self, until: Instant) -> bool { let dl = self.effective_deadline(until); Instant::now() < dl }
        /// Returns `true` when we are safely outside the final 20% lease safety boundary
        /// (safe for 0-RTT local LeaseRead without triggering Quorum ReadIndex fallback).
        fn safe_for_local_lease_read(&self) -> bool {
            let dl = self.effective_deadline(self.3.get()); let now = Instant::now();
            let safety_margin = (self.2 / 5).max(Duration::from_millis(50));
            now + safety_margin < dl
        }
    }
}
impl PrimaryInner {
    def_fns! {
    pub(super) fn lease_expired(&self) -> bool {
        let f = some_or!(self.lease_fence.get() => return false);
        let session_ok = match &self.core.cfg.coordinator {
            simpledb_common::config::CoordinatorConfig::Etcd(ec) if ec.managed.is_some() =>
                f.5.is_some() && ec.managed.as_ref().and_then(|s| s.lease_id()) == f.5,
            _ => true,
        };
        ret_if!(session_ok && f.valid(f.3.get()), false);
        when!(!self.fenced.swap(true, AR) => self.durable_notify.notify_waiters();
            self.flush_notify.notify_one(); self.compact_notify.notify_one();
            tracing::error!(writer_epoch = self.writer_epoch, "HA lease expired — self-fencing"));
        true
    }
    }
}
impl PrimaryStorage {
    def_fns! {
    pub fn bind_lease_fence(&self, bk: Arc<dyn LeaseBackend>, c: &ClaimedLease, iv: Duration) -> R<()> {
        let st = LeaseFence(
            bk.clone(), c.clone(), iv, LeaseDeadline::new(c.claimed_at + iv), bk.shared_fence_deadline(c),
            match &self.inner.core.cfg.coordinator {
                simpledb_common::config::CoordinatorConfig::Etcd(ec) => ec.managed.as_ref().and_then(|s| s.lease_id()),
                _ => None,
            },
        ); let bad = c.record.writer_epoch != self.inner.writer_epoch || self.inner.lease_fence.set(st).is_err();
        when!(bad => self.mark_fenced(); return Err(E::WriterFenced));
        // BUG-21: attach lease expiry check to ManifestCoordinator.
        let wk = Arc::downgrade(&self.inner);
        self.inner.manifest_coord.bind_lease_check(Arc::new(move || wk.upgrade().is_none_or(|i| i.lease_expired()))); self.inner.check_unfenced()
    }
    pub fn confirm_lease_renewal(&self, sent: Instant) -> R<()> {
        let f = some_or!(self.inner.lease_fence.get() => return Ok(()));
        let ok = !self.inner.fenced.load(ACQ) && f.valid(sent + f.2) && f.3.refresh(sent + f.2, true); ret_if!(ok, Ok(()));
        self.mark_fenced(); Err(E::WriterFenced)
    }
    /// Phase F3b: Leader LeaseRead with automatic Quorum ReadIndex fallback inside the final 20%
    /// safety margin. Only self-fences when leadership is definitively lost (`Ok(None)` or another
    /// leader/term/epoch); transient backend errors propagate without suiciding a healthy Primary.
    pub async fn verify_lease_read(&self) -> R<()> {
        self.inner.check_unfenced()?; let f = some_or!(self.inner.lease_fence.get() => return Ok(()));
        if f.safe_for_local_lease_read() { return Ok(()); }
        match f.0.read_lease().await {
            Ok(Some(cur))
                if cur.term == f.1.record.term && cur.leader_id == f.1.record.leader_id
                    && (cur.writer_epoch == 0 || cur.writer_epoch == self.inner.writer_epoch) => { self.inner.check_unfenced() }
            Ok(_) => { self.mark_fenced(); Err(E::WriterFenced) }
            Err(e) => Err(e),
        }
    }
    }
}
