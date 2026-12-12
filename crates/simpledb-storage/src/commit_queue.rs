use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use simpledb_common::{DbError, DbResult, TenantId, config::StorageConfig};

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
    rejected: AtomicU64,
    queue_us: AtomicU64,
    encode_us: AtomicU64,
    persist_us: AtomicU64,
    persisted_batches: AtomicU64,
    sync_confirmed: AtomicU64,
    durability_waits: AtomicU64,
    durability_wait_us: AtomicU64,
}

impl CommitQueue {
    pub(crate) fn new(cfg: &StorageConfig) -> Arc<Self> {
        Arc::new(Self {
            max_transactions: cfg.wal_max_pending_transactions.max(1),
            max_bytes: cfg.wal_max_pending_bytes.max(1),
            max_tenant_bytes: cfg.wal_max_pending_tenant_bytes.max(1),
            max_age: (cfg.wal_max_pending_age_ms > 0)
                .then(|| Duration::from_millis(cfg.wal_max_pending_age_ms)),
            pending: Mutex::default(),
            rejected: AtomicU64::default(),
            queue_us: AtomicU64::default(),
            encode_us: AtomicU64::default(),
            persist_us: AtomicU64::default(),
            persisted_batches: AtomicU64::default(),
            sync_confirmed: AtomicU64::default(),
            durability_waits: AtomicU64::default(),
            durability_wait_us: AtomicU64::default(),
        })
    }

    pub(crate) fn admit(
        self: &Arc<Self>,
        tenant: TenantId,
        bytes: usize,
    ) -> DbResult<CommitPermit> {
        // A single large transaction can consume the whole budget. Splitting it would change atomicity.
        let bytes = bytes.min(self.max_bytes);
        let tenant_charge = bytes.min(self.max_tenant_bytes);
        let mut pending = self.pending.lock();
        let tenant_bytes = pending.tenant_bytes.get(&tenant).copied().unwrap_or(0);
        let at_capacity = pending.count >= self.max_transactions
            || bytes > self.max_bytes - pending.bytes
            || tenant_charge > self.max_tenant_bytes - tenant_bytes;
        let expired = !at_capacity
            && self
                .max_age
                .zip(pending.starts.first_key_value())
                .is_some_and(|(limit, (start, _))| start.elapsed() >= limit);
        if at_capacity || expired {
            pending.rejected_oldest_age += u64::from(expired);
            self.rejected.fetch_add(1, Ordering::Relaxed);
            return Err(DbError::ServerBusy("WAL commit queue at capacity".into()));
        }
        let since = Instant::now();
        pending.count += 1;
        pending.bytes += bytes;
        pending
            .tenant_bytes
            .insert(tenant, tenant_bytes + tenant_charge);
        *pending.starts.entry(since).or_default() += 1;
        Ok(CommitPermit {
            queue: self.clone(),
            tenant,
            bytes,
            tenant_charge,
            since,
        })
    }

    pub(crate) fn record_encode(&self, start: Instant) {
        self.encode_us
            .fetch_add(elapsed_us(start), Ordering::Relaxed);
    }

    pub(crate) fn record_persist(&self, start: Instant, succeeded: bool) {
        self.persist_us
            .fetch_add(elapsed_us(start), Ordering::Relaxed);
        self.persisted_batches
            .fetch_add(u64::from(succeeded), Ordering::Relaxed);
    }

    pub(crate) fn record_sync_confirmed(&self, count: usize) {
        self.sync_confirmed
            .fetch_add(count as u64, Ordering::Relaxed);
    }

    pub(crate) fn record_durability_wait(&self, start: Instant) {
        self.durability_waits.fetch_add(1, Ordering::Relaxed);
        self.durability_wait_us
            .fetch_add(elapsed_us(start), Ordering::Relaxed);
    }

    pub(crate) fn snapshot(&self) -> WalCommitMetrics {
        let pending = self.pending.lock();
        WalCommitMetrics {
            pending_transactions: pending.count as u64,
            pending_bytes: pending.bytes as u64,
            oldest_pending_us: pending
                .starts
                .first_key_value()
                .map_or(0, |(ts, _)| elapsed_us(*ts)),
            rejected_total: self.rejected.load(Ordering::Relaxed),
            rejected_oldest_age_total: pending.rejected_oldest_age,
            queue_us_total: self.queue_us.load(Ordering::Relaxed),
            encode_us_total: self.encode_us.load(Ordering::Relaxed),
            persist_us_total: self.persist_us.load(Ordering::Relaxed),
            persisted_batches_total: self.persisted_batches.load(Ordering::Relaxed),
            sync_confirmed_total: self.sync_confirmed.load(Ordering::Relaxed),
            durability_waits_total: self.durability_waits.load(Ordering::Relaxed),
            durability_wait_us_total: self.durability_wait_us.load(Ordering::Relaxed),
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
        let elapsed = elapsed_us(self.since);
        self.queue.queue_us.fetch_add(elapsed, Ordering::Relaxed);
        elapsed
    }
}

impl Drop for CommitPermit {
    fn drop(&mut self) {
        let mut pending = self.queue.pending.lock();
        pending.count -= 1;
        pending.bytes -= self.bytes;
        let bytes = pending
            .tenant_bytes
            .get_mut(&self.tenant)
            .expect("admitted tenant charge");
        *bytes -= self.tenant_charge;
        if *bytes == 0 {
            pending.tenant_bytes.remove(&self.tenant);
        }
        let count = pending
            .starts
            .get_mut(&self.since)
            .expect("admitted commit timestamp");
        *count -= 1;
        if *count == 0 {
            pending.starts.remove(&self.since);
        }
    }
}

fn elapsed_us(start: Instant) -> u64 {
    start.elapsed().as_micros() as u64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stalled_commit_rejects_by_age_until_its_permit_is_released() {
        let queue = CommitQueue::new(&StorageConfig {
            wal_max_pending_age_ms: 2,
            ..StorageConfig::default()
        });
        let held = queue.admit(1, 64).unwrap();
        std::thread::sleep(Duration::from_millis(5));
        assert!(matches!(queue.admit(2, 64), Err(DbError::ServerBusy(_))));
        let metrics = queue.snapshot();
        assert_eq!(metrics.pending_transactions, 1);
        assert_eq!(metrics.rejected_oldest_age_total, 1);
        assert_eq!(metrics.rejected_total, 1);
        drop(held);
        assert!(queue.admit(2, 64).is_ok());
    }
}
