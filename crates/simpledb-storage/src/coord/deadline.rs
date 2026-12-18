use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
pub struct LeaseDeadline(Instant, AtomicU64, tokio::sync::Notify);
impl LeaseDeadline {
    pub(crate) fn new(until: Instant) -> Self { let origin = Instant::now(); Self(origin, AtomicU64::new(Self::offset(origin, until)), tokio::sync::Notify::new()) }
    fn offset(o: Instant, u: Instant) -> u64 { u.saturating_duration_since(o).as_nanos().min(u64::MAX as u128) as u64 }
    pub(crate) fn changed(&self) -> tokio::sync::futures::Notified<'_> { self.2.notified() }
    pub fn get(&self) -> Instant { self.0 + Duration::from_nanos(self.1.load(Ordering::Acquire)) }
    pub(crate) fn refresh(&self, next: Instant, extend_only: bool) -> bool {
        let next = Self::offset(self.0, next); let mut old = self.1.load(Ordering::Acquire); loop {
            let val = if extend_only { old.max(next) } else { next }; let now = Self::offset(self.0, Instant::now());
            crate::ret_if!(now >= old || now >= val, false); match self.1.compare_exchange_weak(old, val, Ordering::AcqRel, Ordering::Acquire)
            { Ok(_) => { self.2.notify_waiters(); return true; }, Err(c) => old = c }
        }
    }
    #[cfg(feature = "etcd")]
    pub(crate) fn expire(&self) { self.1.store(0, Ordering::Release); self.2.notify_waiters(); }
}
#[cfg(all(test, feature = "etcd"))]
mod tests {
    use super::*;
    #[tokio::test]
    async fn a_refresh_between_registration_and_poll_wakes_all_admissions() {
        let until = Instant::now() + Duration::from_secs(2);
        let dl = LeaseDeadline::new(until);
        let (a, b) = (dl.changed(), dl.changed());
        assert!(dl.refresh(until + Duration::from_secs(1), false));
        tokio::time::timeout(Duration::from_secs(1), async { tokio::join!(a, b); }).await.unwrap();
        let expired = dl.changed();
        dl.expire();
        tokio::time::timeout(Duration::from_secs(1), expired).await.unwrap();
        assert!(dl.get() <= Instant::now());
    }
    #[test]
    fn late_reply_cannot_restore_a_closed_or_expired_keeper() {
        let later = Instant::now() + Duration::from_secs(60); let expired = LeaseDeadline::new(Instant::now());
        assert!(!expired.refresh(later, false)); let k = LeaseDeadline::new(later);
        let short = Instant::now() + Duration::from_secs(5); assert!(k.refresh(short, true));
        assert_eq!(k.get(), later); assert!(k.refresh(short, false)); assert_eq!(k.get(), short); k.expire();
        assert!(!k.refresh(later, false)); assert!(!k.refresh(later, true)); assert!(k.get() <= Instant::now());
    }
}
