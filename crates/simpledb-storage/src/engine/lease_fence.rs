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
    /// The flag is shared with the manifest coordinator. The first transition
    /// owns the diagnostic, even if a second queued batch fails concurrently.
    pub(super) fn fence_once(&self, reason: &'static str, seq: Option<u64>) -> bool {
        let first = !self.fenced.swap(true, AR);
        self.durable_notify.notify_waiters();
        if first {
            self.flush_notify.notify_one();
            self.compact_notify.notify_one();
            let now = Instant::now();
            let f = self.lease_fence.get();
            let (ls, session) = match &self.core.cfg.coordinator {
                simpledb_common::config::CoordinatorConfig::Etcd(ec) => (ec.cell_id.as_str(), ec.managed.as_ref()),
                _ => ("", None),
            };
            tracing::info!(
                ls, reason, wal_seq = ?seq, writer_epoch = self.writer_epoch,
                node = ?session.map(|s| s.node_id.as_str()), boot = ?session.map(|s| s.boot_id.as_str()),
                term = ?f.map(|l| l.1.record.term), claim = ?f.and_then(|l| l.1.backend_lease_id),
                registration = ?f.and_then(|l| l.5), current_registration = ?session.and_then(|s| s.lease_id()),
                local_left_ms = ?f.map(|l| l.3.get().saturating_duration_since(now).as_millis() as u64),
                keeper_left_ms = ?f.and_then(|l| l.4.as_ref()).map(|k| k.get().saturating_duration_since(now).as_millis() as u64),
                "primary fenced first cause"
            );
        }
        first
    }
    /// Delay only before admitting a new commit, never after assigning its
    /// sequence. The wait ends at the original deadline, even during a stall.
    pub(super) async fn wait_for_lease_margin(&self) -> R<()> {
        let Some(f) = self.lease_fence.get().filter(|f| f.5.is_some()) else { return Ok(()) };
        let until = f.effective_deadline(f.3.get());
        let left = until.saturating_duration_since(Instant::now());
        if left > ms(150) { return Ok(()); }
        let adaptive = matches!(&self.core.cfg.coordinator,
            simpledb_common::config::CoordinatorConfig::Etcd(ec) if ec.managed.as_ref().is_some_and(|s| s.adaptive_admission));
        let budget = if adaptive { self.commit_queue.lease_budget() } else {
            Duration::from_micros(self.commit_queue.quorum_confirm_ewma_us().saturating_mul(2).clamp(20_000, 150_000))
        };
        if left > budget { return Ok(()); }
        self.commit_queue.record_lease_wait();
        loop {
            // Register *before* reading either deadline. A refresh between the
            // check and first poll must not be lost. Never move the wait bound.
            let local = f.3.changed();
            let keeper = f.4.as_deref().unwrap_or(&f.3).changed();
            let fenced = self.durable_notify.notified();
            self.check_writable()?;
            let now = Instant::now();
            if now >= until { return Err(E::ServerBusy("waiting for primary lease renewal".into())); }
            let effective = f.effective_deadline(f.3.get());
            if effective.saturating_duration_since(now) > budget { return Ok(()); }
            if !adaptive {
                tokio::time::sleep(ms(5).min(until - now)).await;
                continue;
            }
            tokio::select! {
                _ = local => {}
                _ = keeper => {}
                _ = fenced => {}
                _ = tokio::time::sleep_until(until.min(effective).into()) => {}
            }
        }
    }
    pub(super) fn lease_expired(&self) -> bool {
        let f = some_or!(self.lease_fence.get() => return false);
        let session_ok = match &self.core.cfg.coordinator {
            simpledb_common::config::CoordinatorConfig::Etcd(ec) if ec.managed.is_some() =>
                f.5.is_some() && ec.managed.as_ref().and_then(|s| s.lease_id()) == f.5,
            _ => true,
        };
        ret_if!(session_ok && f.valid(f.3.get()), false);
        let reason = if !session_ok { "registration_lost" }
            else if f.4.as_ref().is_some_and(|k| k.get() <= f.3.get()) { "keeper_deadline" }
            else { "renew_deadline" };
        self.fence_once(reason, None);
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
        when!(bad => self.mark_fenced_for("lease_binding"); return Err(E::WriterFenced));
        // BUG-21: attach lease expiry check to ManifestCoordinator.
        let wk = Arc::downgrade(&self.inner);
        self.inner.manifest_coord.bind_lease_check(Arc::new(move |action| wk.upgrade().is_none_or(|i| match action {
            crate::manifest::ManifestLeaseAction::Check => i.lease_expired(),
            crate::manifest::ManifestLeaseAction::Fence => { i.fence_once("manifest_conflict", None); true }
        }))); self.inner.check_unfenced()
    }
    pub fn confirm_lease_renewal(&self, sent: Instant) -> R<()> {
        let f = some_or!(self.inner.lease_fence.get() => return Ok(()));
        let ok = !self.inner.fenced.load(ACQ) && f.valid(sent + f.2) && f.3.refresh(sent + f.2, true); ret_if!(ok, Ok(()));
        self.mark_fenced_for("late_renewal"); Err(E::WriterFenced)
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
            Ok(_) => { self.mark_fenced_for("read_lease_mismatch"); Err(E::WriterFenced) }
            Err(e) => Err(e),
        }
    }
    }
}
