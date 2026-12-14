use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
pub struct LeaseDeadline {
    origin: Instant,
    nanos: AtomicU64,
}
impl LeaseDeadline {
    pub(crate) fn new(until: Instant) -> Self {
        let o = Instant::now();
        Self {
            origin: o,
            nanos: AtomicU64::new(Self::offset(o, until)),
        }
    }
    fn offset(o: Instant, u: Instant) -> u64 {
        u.saturating_duration_since(o)
            .as_nanos()
            .min(u64::MAX as u128) as u64
    }
    pub fn get(&self) -> Instant {
        self.origin + Duration::from_nanos(self.nanos.load(Ordering::Acquire))
    }
    pub(crate) fn refresh(&self, next: Instant, extend_only: bool) -> bool {
        let next = Self::offset(self.origin, next);
        let mut old = self.nanos.load(Ordering::Acquire);
        loop {
            let val = if extend_only { old.max(next) } else { next };
            let now = Self::offset(self.origin, Instant::now());
            if now >= old || now >= val {
                return false;
            }
            match self
                .nanos
                .compare_exchange_weak(old, val, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => return true,
                Err(c) => old = c,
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
        let k = LeaseDeadline::new(later);
        let short = Instant::now() + Duration::from_secs(5);
        assert!(k.refresh(short, true));
        assert_eq!(k.get(), later);
        assert!(k.refresh(short, false));
        assert_eq!(k.get(), short);
        k.expire();
        assert!(!k.refresh(later, false));
        assert!(!k.refresh(later, true));
        assert!(k.get() <= Instant::now());
    }
}
