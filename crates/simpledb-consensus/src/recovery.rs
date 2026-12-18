//! Per-process byte pacing shared by replica provisioning and catch-up.
//! No voter heartbeat, election or synchronous majority write waits here.
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use tokio::time::{Duration, Instant};

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub struct CopyStats {
    pub bytes: u64,
    pub queued_us: u64,
}
pub struct CopyBudget {
    rate: u64,
    next: Mutex<Instant>,
    bytes: AtomicU64,
    queued: AtomicU64,
}
impl CopyBudget {
    pub(crate) fn new(rate: u64) -> Self {
        Self {
            rate,
            next: Mutex::new(Instant::now()),
            bytes: 0.into(),
            queued: 0.into(),
        }
    }
    pub fn stats(&self) -> CopyStats {
        CopyStats {
            bytes: self.bytes.load(Relaxed),
            queued_us: self.queued.load(Relaxed),
        }
    }
    pub async fn charge(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let now = Instant::now();
        let end = {
            let mut next = self.next.lock();
            let cost = Duration::from_secs_f64(bytes as f64 / self.rate as f64);
            *next = (*next).max(now) + cost;
            *next
        };
        self.bytes.fetch_add(bytes, Relaxed);
        self.queued.fetch_add(
            end.saturating_duration_since(now).as_micros() as u64,
            Relaxed,
        );
        if end.saturating_duration_since(now) >= Duration::from_millis(1) {
            tokio::time::sleep_until(end).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn simultaneous_recoveries_share_a_single_byte_budget() {
        let b = CopyBudget::new(1_000_000);
        let start = Instant::now();
        tokio::join!(b.charge(5_000), b.charge(5_000), b.charge(0));
        assert!(start.elapsed() >= Duration::from_millis(10));
        let stats = b.stats();
        assert_eq!(stats.bytes, 10_000);
        assert!(stats.queued_us >= 10_000);
    }
}
