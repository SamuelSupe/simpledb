use parking_lot::Mutex;
use simpledb_common::{DbError, DbResult, TenantId, config::StorageConfig};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
#[derive(Debug, Clone, Default)]
pub struct WalCommitMetrics {
    pub pending_transactions: u64,
    pub pending_bytes: u64,
    pub oldest_pending_us: u64,
    pub rejected_total: u64,
    pub rejected_oldest_age_total: u64,
    pub queue_us_total: u64,
    pub encode_us_total: u64,
    pub persist_us_total: u64,
    pub persisted_batches_total: u64,
    pub sync_confirmed_total: u64,
    pub durability_waits_total: u64,
    pub durability_wait_us_total: u64,
}
#[derive(Default)]
struct Pending {
    count: usize,
    rejected_oldest_age: u64,
    bytes: usize,
    tenant_bytes: HashMap<TenantId, usize>,
    starts: BTreeMap<Instant, usize>,
}
pub(crate) struct CommitQueue {
    max_transactions: usize,
    max_bytes: usize,
    max_tenant_bytes: usize,
    max_age: Option<Duration>,
    pending: Mutex<Pending>,
    counters: [AtomicU64; 8],
} // 0:rejected 1:queue_us 2:encode_us 3:persist_us 4:persisted_batches 5:sync_confirmed 6:dur_waits 7:dur_wait_us
impl CommitQueue {
    pub(crate) fn new(cfg: &StorageConfig) -> Arc<Self> {
        Arc::new(Self {
            max_transactions: cfg.wal_max_pending_transactions.max(1),
            max_bytes: cfg.wal_max_pending_bytes.max(1),
            max_tenant_bytes: cfg.wal_max_pending_tenant_bytes.max(1),
            max_age: (cfg.wal_max_pending_age_ms > 0)
                .then(|| Duration::from_millis(cfg.wal_max_pending_age_ms)),
            pending: Mutex::default(),
            counters: std::array::from_fn(|_| AtomicU64::new(0)),
        })
    }
    pub(crate) fn admit(
        self: &Arc<Self>,
        tenant: TenantId,
        bytes: usize,
    ) -> DbResult<CommitPermit> {
        let (bytes, tenant_charge) = (
            bytes.min(self.max_bytes),
            bytes.min(self.max_bytes).min(self.max_tenant_bytes),
        );
        let mut p = self.pending.lock();
        let tb = p.tenant_bytes.get(&tenant).copied().unwrap_or(0);
        let full = p.count >= self.max_transactions
            || bytes > self.max_bytes - p.bytes
            || tenant_charge > self.max_tenant_bytes - tb;
        let expired = !full
            && self
                .max_age
                .zip(p.starts.first_key_value())
                .is_some_and(|(lim, (s, _))| s.elapsed() >= lim);
        if full || expired {
            p.rejected_oldest_age += u64::from(expired);
            self.counters[0].fetch_add(1, Ordering::Relaxed);
            return Err(DbError::ServerBusy("WAL commit queue at capacity".into()));
        }
        let since = Instant::now();
        p.count += 1;
        p.bytes += bytes;
        p.tenant_bytes.insert(tenant, tb + tenant_charge);
        *p.starts.entry(since).or_default() += 1;
        Ok(CommitPermit {
            queue: self.clone(),
            tenant,
            bytes,
            tenant_charge,
            since,
        })
    }
    pub(crate) fn record_encode(&self, s: Instant) {
        self.counters[2].fetch_add(elapsed_us(s), Ordering::Relaxed);
    }
    pub(crate) fn record_persist(&self, s: Instant, ok: bool) {
        self.counters[3].fetch_add(elapsed_us(s), Ordering::Relaxed);
        self.counters[4].fetch_add(u64::from(ok), Ordering::Relaxed);
    }
    pub(crate) fn record_sync_confirmed(&self, n: usize) {
        self.counters[5].fetch_add(n as u64, Ordering::Relaxed);
    }
    pub(crate) fn record_durability_wait(&self, s: Instant) {
        self.counters[6].fetch_add(1, Ordering::Relaxed);
        self.counters[7].fetch_add(elapsed_us(s), Ordering::Relaxed);
    }
    pub(crate) fn snapshot(&self) -> WalCommitMetrics {
        let (p, c) = (self.pending.lock(), &self.counters);
        WalCommitMetrics {
            pending_transactions: p.count as u64,
            pending_bytes: p.bytes as u64,
            oldest_pending_us: p
                .starts
                .first_key_value()
                .map_or(0, |(t, _)| elapsed_us(*t)),
            rejected_total: c[0].load(Ordering::Relaxed),
            rejected_oldest_age_total: p.rejected_oldest_age,
            queue_us_total: c[1].load(Ordering::Relaxed),
            encode_us_total: c[2].load(Ordering::Relaxed),
            persist_us_total: c[3].load(Ordering::Relaxed),
            persisted_batches_total: c[4].load(Ordering::Relaxed),
            sync_confirmed_total: c[5].load(Ordering::Relaxed),
            durability_waits_total: c[6].load(Ordering::Relaxed),
            durability_wait_us_total: c[7].load(Ordering::Relaxed),
        }
    }
}
pub(crate) struct CommitPermit {
    queue: Arc<CommitQueue>,
    tenant: TenantId,
    bytes: usize,
    tenant_charge: usize,
    since: Instant,
}
impl CommitPermit {
    pub(crate) fn record_dequeued(&self) -> u64 {
        let e = elapsed_us(self.since);
        self.queue.counters[1].fetch_add(e, Ordering::Relaxed);
        e
    }
}
impl Drop for CommitPermit {
    fn drop(&mut self) {
        let mut p = self.queue.pending.lock();
        p.count -= 1;
        p.bytes -= self.bytes;
        let b = p
            .tenant_bytes
            .get_mut(&self.tenant)
            .expect("admitted tenant charge");
        *b -= self.tenant_charge;
        if *b == 0 {
            p.tenant_bytes.remove(&self.tenant);
        }
        let c = p
            .starts
            .get_mut(&self.since)
            .expect("admitted commit timestamp");
        *c -= 1;
        if *c == 0 {
            p.starts.remove(&self.since);
        }
    }
}
fn elapsed_us(s: Instant) -> u64 {
    s.elapsed().as_micros() as u64
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn stalled_commit_rejects_by_age_until_its_permit_is_released() {
        let q = CommitQueue::new(&StorageConfig {
            wal_max_pending_age_ms: 2,
            ..StorageConfig::default()
        });
        let held = q.admit(1, 64).unwrap();
        std::thread::sleep(Duration::from_millis(5));
        assert!(matches!(q.admit(2, 64), Err(DbError::ServerBusy(_))));
        let m = q.snapshot();
        assert_eq!(
            (
                m.pending_transactions,
                m.rejected_oldest_age_total,
                m.rejected_total
            ),
            (1, 1, 1)
        );
        drop(held);
        assert!(q.admit(2, 64).is_ok());
    }
}
