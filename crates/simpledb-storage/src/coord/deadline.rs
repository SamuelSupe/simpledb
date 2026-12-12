use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// A monotonic, process-local lease deadline. A stopped keeper invalidates
/// every outstanding reader, including readers that predate a reconnect.
pub struct LeaseDeadline {
    origin: Instant,
    nanos: AtomicU64,
}

impl LeaseDeadline {
    pub(crate) fn new(until: Instant) -> Self {
        let origin = Instant::now();
        Self {
            origin,
            nanos: AtomicU64::new(Self::offset(origin, until)),
        }
    }

    fn offset(origin: Instant, until: Instant) -> u64 {
        until
            .saturating_duration_since(origin)
            .as_nanos()
            .min(u64::MAX as u128) as u64
    }

    /// A revoked or expired deadline is always at or before the current time.
    pub fn get(&self) -> Instant {
        self.origin + Duration::from_nanos(self.nanos.load(Ordering::Acquire))
    }

    // Only the owner renews. Zero is terminal, so a response racing with
    // revoke or removal from the keeper map can never resurrect the lease.
    pub(crate) fn refresh(&self, next: Instant, extend_only: bool) -> bool {
        let next = Self::offset(self.origin, next);
        let mut old = self.nanos.load(Ordering::Acquire);
        loop {
            let value = if extend_only { old.max(next) } else { next };
            let now = Self::offset(self.origin, Instant::now());
            if now >= old || now >= value {
                return false;
            }
            match self
                .nanos
                .compare_exchange_weak(old, value, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => return true,
                Err(current) => old = current,
            }
        }
    }

    #[cfg(feature = "etcd")]
    pub(crate) fn expire(&self) {
        self.nanos.store(0, Ordering::Release);
    }
}

#[cfg(all(test, feature = "etcd"))]
mod tests {
    use super::*;

    #[test]
    fn late_reply_cannot_restore_a_closed_or_expired_keeper() {
        let later = Instant::now() + Duration::from_secs(60);
        let expired = LeaseDeadline::new(Instant::now());
        assert!(!expired.refresh(later, false));
        let keeper = LeaseDeadline::new(later);
        let short = Instant::now() + Duration::from_secs(5);
        assert!(keeper.refresh(short, true));
        assert_eq!(keeper.get(), later);
        assert!(keeper.refresh(short, false));
        assert_eq!(keeper.get(), short);
        keeper.expire();
        assert!(!keeper.refresh(later, false));
        assert!(!keeper.refresh(later, true));
        assert!(keeper.get() <= Instant::now());
    }
}
