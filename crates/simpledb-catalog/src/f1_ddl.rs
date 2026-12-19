//! Google F1 lease-based table-level online DDL state machine & Schema Lease tracker.
use crate::PartitionSpec;
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use simpledb_common::{DbError, DbResult, TableId, now_unix_ms};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::Notify;

pub const DEFAULT_SCHEMA_LEASE_TTL: Duration = Duration::from_secs(15);
pub const DEFAULT_NODE_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(3);
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, Default)]
pub enum SchemaState { Absent, DeleteOnly, WriteOnly, WriteReorganization, #[default] Public }

impl SchemaState {
    pub const fn next_add_step(self) -> Option<Self> {
        match self { Self::Absent => Some(Self::DeleteOnly), Self::DeleteOnly => Some(Self::WriteOnly), Self::WriteOnly => Some(Self::WriteReorganization), Self::WriteReorganization => Some(Self::Public), Self::Public => None }
    }
    pub const fn next_drop_step(self) -> Option<Self> {
        match self { Self::Public | Self::WriteReorganization => Some(Self::WriteOnly), Self::WriteOnly => Some(Self::DeleteOnly), Self::DeleteOnly => Some(Self::Absent), Self::Absent => None }
    }
    pub const fn is_readable(self) -> bool { matches!(self, Self::Public) }
    pub const fn accepts_writes(self) -> bool { matches!(self, Self::WriteOnly | Self::WriteReorganization | Self::Public) }
    pub const fn accepts_deletes(self) -> bool { !matches!(self, Self::Absent) }
    pub const fn can_transition_to(self, target: Self, is_drop: bool) -> bool {
        let next = if is_drop { self.next_drop_step() } else { self.next_add_step() }; matches!(next, Some(n) if n as u8 == target as u8)
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum TableDdlKind { CreateTable, DropTable, AddGlobalIndex { index_name: String }, SplitPartition { partition_name: String }, AlterTable }
impl TableDdlKind { pub const fn is_drop(&self) -> bool { matches!(self, Self::DropTable) } }
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableDdlJob {
    pub job_id: u64, pub tenant_slug: String, pub db_name: String, pub table_name: String, pub table_id: TableId,
    #[serde(default)]
    pub physical_id: TableId,
    pub action: TableDdlKind, pub state: SchemaState, pub schema_version: u64,
    pub target_cells: Vec<String>, pub owner_node: String, pub updated_at_ms: u64,
}

impl TableDdlJob {
    #[inline]
    pub fn eff_physical_id(&self) -> TableId {
        if self.physical_id != 0 { self.physical_id } else { self.table_id | (1u32 << 31) }
    }
    pub fn advance_state(&mut self, next_state: SchemaState, next_version: u64) -> DbResult<()> {
        if !self.state.can_transition_to(next_state, self.action.is_drop()) {
            return Err(DbError::WriteConflict(format!("invalid F1 DDL transition {:?} -> {:?} for {:?}", self.state, next_state, self.action)));
        }
        if next_version <= self.schema_version {
            return Err(DbError::WriteConflict(format!("non-monotonic DDL schema_version {} -> {}", self.schema_version, next_version)));
        }
        (self.state, self.schema_version, self.updated_at_ms) = (next_state, next_version, now_unix_ms()); Ok(())
    }
    pub fn is_terminal(&self) -> bool { self.state == if self.action.is_drop() { SchemaState::Absent } else { SchemaState::Public } }
    pub fn next_state(&self) -> Option<SchemaState> { if self.action.is_drop() { self.state.next_drop_step() } else { self.state.next_add_step() } }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TableRouteMeta {
    pub table_id: TableId, pub tenant_slug: String, pub db_name: String, pub table_name: String,
    pub partition_epoch: u64, pub schema_version: u64, pub partition: Option<PartitionSpec>, pub updated_at_ms: u64,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeLeaseState {
    pub node_id: String,
    pub loaded_schema_version: u64,
    pub min_active_tx_ts: u64,
    pub updated_at_ms: u64,
    /// Highest etcd revision for which this node has fenced `lease_fast` and drained all in-flight
    /// `lease_fast` requests to zero. Checked by exclusive `Access` requesters before proceeding.
    #[serde(default)]
    pub acked_barrier_rev: i64,
}

pub fn compute_nodes_gc_bound(candidate: u64, nodes: &[NodeLeaseState]) -> u64 {
    nodes.iter().filter(|n| n.min_active_tx_ts > 0).fold(candidate, |acc, n| acc.min(n.min_active_tx_ts.saturating_sub(1)))
}

pub fn all_nodes_synced(nodes: &[NodeLeaseState], target_version: u64) -> bool { nodes.iter().all(|n| n.loaded_schema_version >= target_version) }

/// RAII guard tracking an in-flight `lease_fast` request on a Router.
/// Dropping the guard decrements `inflight_lease_fast` and wakes any waiting barrier ack task.
pub struct LeaseFastGuard {
    tracker: Arc<SchemaLeaseTracker>,
}
impl Drop for LeaseFastGuard {
    fn drop(&mut self) {
        self.tracker.leave_fast();
    }
}

const MISS_REASONS: [&str; 6] = ["unregistered", "watch", "lease", "ddl", "exclusive", "table"];

#[derive(Default)]
pub struct SchemaLeaseMetrics {
    misses: [[AtomicU64; MISS_REASONS.len()]; 2],
    pub heartbeat_ticks: AtomicU64,
    pub heartbeat_notifications: AtomicU64,
    pub heartbeat_errors: AtomicU64,
    pub node_puts: AtomicU64,
    pub drain_wakes: AtomicU64,
}

impl SchemaLeaseMetrics {
    pub fn misses(&self) -> impl Iterator<Item = (&'static str, &'static str, u64)> + '_ {
        self.misses.iter().zip(["entry", "recheck"]).flat_map(|(counters, phase)| {
            counters.iter().zip(MISS_REASONS).map(move |(v, reason)| (phase, reason, v.load(Ordering::Relaxed)))
        })
    }
}

pub struct SchemaLeaseTracker {
    node_id: String, lease_ttl_ms: u64, origin: Instant, last_sync_ms: AtomicU64, loaded_version: AtomicU64, min_active_tx_ts: AtomicU64,
    fenced: AtomicBool, legacy_ddl_active: AtomicBool, node_lease_registered: AtomicBool, exclusive_active: AtomicBool,
    node_lease_reg_rev: AtomicI64, watch_observed_rev: AtomicI64,
    exclusive_barrier_rev: AtomicI64, inflight_lease_fast: AtomicU64, barrier_notify: Notify,
    published_ack: AtomicI64, watch_suspended: AtomicBool, wake_every_drain: bool,
    pub metrics: SchemaLeaseMetrics,
    fast_path_hits: AtomicU64, watch_events_applied: AtomicU64,
    table_jobs: DashMap<String, TableDdlJob>,
}

impl SchemaLeaseTracker {
    pub fn new(node_id: impl Into<String>, lease_ttl: Duration) -> Arc<Self> {
        Arc::new(Self {
            node_id: node_id.into(), lease_ttl_ms: (lease_ttl.as_millis() as u64).max(1), origin: Instant::now(),
            last_sync_ms: AtomicU64::new(0), loaded_version: AtomicU64::new(0), min_active_tx_ts: AtomicU64::new(0),
            fenced: AtomicBool::new(false), legacy_ddl_active: AtomicBool::new(false),
            node_lease_registered: AtomicBool::new(false), exclusive_active: AtomicBool::new(false),
            node_lease_reg_rev: AtomicI64::new(0), watch_observed_rev: AtomicI64::new(0),
            exclusive_barrier_rev: AtomicI64::new(0), inflight_lease_fast: AtomicU64::new(0), barrier_notify: Notify::new(),
            published_ack: AtomicI64::new(0), watch_suspended: AtomicBool::new(false),
            wake_every_drain: std::env::var("SIMPLEDB_SCHEMA_HEARTBEAT").as_deref() == Ok("legacy"),
            metrics: SchemaLeaseMetrics::default(),
            fast_path_hits: AtomicU64::new(0), watch_events_applied: AtomicU64::new(0), table_jobs: DashMap::new(),
        })
    }
    pub fn node_id(&self) -> &str { &self.node_id }
    pub fn lease_ttl(&self) -> Duration { Duration::from_millis(self.lease_ttl_ms) }
    #[inline] fn now_rel_ms(&self) -> u64 { (self.origin.elapsed().as_millis() as u64).saturating_add(1) }
    #[inline] pub fn is_lease_valid(&self) -> bool {
        if self.fenced.load(Ordering::Acquire) || self.watch_suspended.load(Ordering::SeqCst) { return false; }
        let last = self.last_sync_ms.load(Ordering::Acquire); last != 0 && self.now_rel_ms().saturating_sub(last) < self.lease_ttl_ms
    }
    #[inline] pub fn record_sync(&self, schema_version: u64) {
        let prev = self.loaded_version.fetch_max(schema_version, Ordering::AcqRel);
        self.fenced.store(false, Ordering::Release);
        self.last_sync_ms.store(self.now_rel_ms(), Ordering::Release);
        if schema_version > prev {
            self.barrier_notify.notify_waiters();
        }
    }
    #[inline] pub fn mark_fenced(&self) { self.fenced.store(true, Ordering::SeqCst); self.barrier_notify.notify_waiters(); }
    #[inline] pub fn set_node_lease_registered(&self, reg: bool) { self.set_node_lease_registered_at(reg, 0); }
    #[inline] pub fn set_node_lease_registered_at(&self, reg: bool, reg_rev: i64) {
        if reg && reg_rev > 0 { self.node_lease_reg_rev.fetch_max(reg_rev, Ordering::SeqCst); }
        self.node_lease_registered.store(reg, Ordering::SeqCst);
    }
    #[inline] pub fn record_watch_rev(&self, rev: i64) {
        if rev > 0 { self.watch_observed_rev.fetch_max(rev, Ordering::SeqCst); }
    }
    #[cfg(any(feature = "etcd", test))]
    pub(crate) fn suspend_watch(&self) { self.watch_suspended.store(true, Ordering::SeqCst); }
    #[cfg(any(feature = "etcd", test))]
    pub(crate) fn resume_watch(&self, rev: i64) {
        self.record_watch_rev(rev);
        self.watch_suspended.store(false, Ordering::SeqCst);
    }
    pub fn watch_lag(&self) -> i64 {
        self.node_lease_reg_rev.load(Ordering::SeqCst).saturating_sub(self.watch_observed_rev.load(Ordering::SeqCst)).max(0)
    }
    #[cfg(feature = "etcd")]
    pub(crate) fn record_published_ack(&self, rev: i64) {
        self.published_ack.fetch_max(rev, Ordering::SeqCst);
    }
    fn leave_fast(&self) {
        // An exclusive arrival also notifies, covering a race with the last reader's exit.
        if self.inflight_lease_fast.fetch_sub(1, Ordering::SeqCst) == 1
            && (self.wake_every_drain || (self.is_exclusive_active()
                && self.exclusive_barrier_rev() > self.published_ack.load(Ordering::SeqCst)))
        {
            self.metrics.drain_wakes.fetch_add(1, Ordering::Relaxed);
            self.barrier_notify.notify_waiters();
        }
    }
    #[inline] pub fn is_node_lease_registered(&self) -> bool { self.node_lease_registered.load(Ordering::SeqCst) }
    #[inline] pub fn set_legacy_ddl_active(&self, active: bool) {
        self.legacy_ddl_active.store(active, Ordering::SeqCst);
        if active { self.barrier_notify.notify_waiters(); }
    }
    #[inline] pub fn is_legacy_ddl_active(&self) -> bool { self.legacy_ddl_active.load(Ordering::SeqCst) }
    #[inline] pub fn set_exclusive_state(&self, active: bool, barrier_rev: i64) {
        self.exclusive_active.store(active, Ordering::SeqCst);
        if barrier_rev > 0 {
            let prev = self.exclusive_barrier_rev.fetch_max(barrier_rev, Ordering::SeqCst);
            if barrier_rev > prev { self.barrier_notify.notify_waiters(); }
        }
    }
    #[inline] pub fn is_exclusive_active(&self) -> bool { self.exclusive_active.load(Ordering::SeqCst) }
    #[inline] pub fn exclusive_barrier_rev(&self) -> i64 { self.exclusive_barrier_rev.load(Ordering::SeqCst) }
    #[inline] pub fn inflight_lease_fast(&self) -> u64 { self.inflight_lease_fast.load(Ordering::SeqCst) }
    /// Returns `Some(rev)` once all in-flight `lease_fast` requests have drained to 0,
    /// allowing the heartbeat task to acknowledge `acked_barrier_rev = rev` in etcd.
    #[inline] pub fn ackable_barrier_rev(&self) -> Option<i64> {
        let rev = self.exclusive_barrier_rev.load(Ordering::SeqCst);
        if self.inflight_lease_fast.load(Ordering::SeqCst) == 0 { Some(rev) } else { None }
    }
    pub fn notified_barrier(&self) -> tokio::sync::futures::Notified<'_> { self.barrier_notify.notified() }
    /// Dekker-ordered entry into the zero-etcd `lease_fast` path. Guarantees that if an exclusive
    /// barrier sets `exclusive_active = true` before observing `inflight_lease_fast == 0`, no
    /// concurrent caller can slip through.
    pub fn try_enter_lease_fast(self: &Arc<Self>) -> Option<LeaseFastGuard> {
        self.try_enter_lease_fast_for_tables(&[])
    }
    /// Table-scoped Dekker-ordered entry into `lease_fast`: when `tables` is non-empty, only
    /// tables with an active F1 `TableDdlJob` fall back to etcd while unrelated tables stay on
    /// the zero-etcd fast path. When `tables` is empty, fails closed if any `TableDdlJob` is active.
    pub fn try_enter_lease_fast_for_tables(self: &Arc<Self>, tables: &[(String, String, String)]) -> Option<LeaseFastGuard> {
        self.enter_lease_fast_for_tables(tables).ok()
    }
    /// Same admission proof as `try_enter_lease_fast_for_tables`, with the precise
    /// fallback reason captured at the failing check for the request's trace.
    pub fn enter_lease_fast_for_tables(self: &Arc<Self>, tables: &[(String, String, String)]) -> Result<LeaseFastGuard, &'static str> {
        let check = |phase: usize| {
            let reason = if !self.is_node_lease_registered() { 0 }
            else if self.watch_suspended.load(Ordering::SeqCst) || self.watch_lag() > 0 { 1 }
            else if !self.is_lease_valid() { 2 }
            else if self.is_legacy_ddl_active() { 3 }
            else if self.is_exclusive_active() { 4 }
            else if (tables.is_empty() && !self.table_jobs.is_empty())
                || tables.iter().any(|(t, d, n)| self.table_jobs.contains_key(&Self::job_key(t, d, n))) { 5 }
            else { return Ok(()); };
            self.metrics.misses[phase][reason].fetch_add(1, Ordering::Relaxed);
            Err(MISS_REASONS[reason])
        };
        check(0)?;
        self.inflight_lease_fast.fetch_add(1, Ordering::SeqCst);
        if let Err(reason) = check(1) {
            self.leave_fast();
            return Err(reason);
        }
        self.fast_path_hits.fetch_add(1, Ordering::Relaxed);
        Ok(LeaseFastGuard { tracker: self.clone() })
    }
    pub fn replace_table_jobs(&self, jobs: Vec<TableDdlJob>) { self.table_jobs.clear(); for j in jobs { self.set_table_job(j); } }
    #[inline] pub fn loaded_version(&self) -> u64 { self.loaded_version.load(Ordering::Acquire) }
    #[inline] pub fn set_min_active_tx_ts(&self, ts: u64) { self.min_active_tx_ts.store(ts, Ordering::Release); }
    #[inline] pub fn min_active_tx_ts(&self) -> u64 { self.min_active_tx_ts.load(Ordering::Acquire) }
    #[inline] pub fn record_fast_path_hit(&self) { self.fast_path_hits.fetch_add(1, Ordering::Relaxed); }
    #[inline] pub fn fast_path_hits(&self) -> u64 { self.fast_path_hits.load(Ordering::Relaxed) }
    #[inline] pub fn record_watch_event(&self) { self.watch_events_applied.fetch_add(1, Ordering::Relaxed); }
    #[inline] pub fn watch_events_applied(&self) -> u64 { self.watch_events_applied.load(Ordering::Relaxed) }
    pub fn snapshot_node_state(&self) -> NodeLeaseState {
        NodeLeaseState {
            node_id: self.node_id.clone(), loaded_schema_version: self.loaded_version(),
            min_active_tx_ts: self.min_active_tx_ts(), updated_at_ms: now_unix_ms(),
            acked_barrier_rev: self.ackable_barrier_rev().unwrap_or(0),
        }
    }
    pub fn job_key(tenant: &str, db: &str, table: &str) -> String {
        format!("{}\x1f{}\x1f{}", tenant.to_ascii_lowercase(), db.to_ascii_lowercase(), table.to_ascii_lowercase())
    }
    pub fn set_table_job(&self, job: TableDdlJob) { self.table_jobs.insert(Self::job_key(&job.tenant_slug, &job.db_name, &job.table_name), job); }
    pub fn remove_table_job_key(&self, key: &str) { self.table_jobs.remove(key); }
    pub fn remove_table_job(&self, tenant: &str, db: &str, table: &str) { self.table_jobs.remove(&Self::job_key(tenant, db, table)); }
    pub fn active_table_job(&self, tenant: &str, db: &str, table: &str) -> Option<TableDdlJob> { self.table_jobs.get(&Self::job_key(tenant, db, table)).map(|e| e.value().clone()) }
    pub fn active_job_count(&self) -> usize { self.table_jobs.len() }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn ordinary_drain_is_quiet_but_last_barrier_reader_wakes_ack() {
        let mut t = SchemaLeaseTracker::new("node", DEFAULT_SCHEMA_LEASE_TTL);
        Arc::get_mut(&mut t).unwrap().wake_every_drain = false;
        t.set_node_lease_registered_at(true, 7);
        t.record_sync(1);
        t.record_watch_rev(7);
        let quiet = t.notified_barrier();
        tokio::pin!(quiet);
        quiet.as_mut().enable();
        for _ in 0..32 { drop(t.try_enter_lease_fast().unwrap()); }
        assert!(tokio::time::timeout(Duration::ZERO, &mut quiet).await.is_err());
        let first = t.try_enter_lease_fast().unwrap();
        let last = t.try_enter_lease_fast().unwrap();
        t.set_exclusive_state(true, 8);
        quiet.await;
        assert!(t.try_enter_lease_fast().is_none());
        let drain = t.notified_barrier();
        tokio::pin!(drain);
        drain.as_mut().enable();
        drop(first);
        assert!(t.ackable_barrier_rev().is_none());
        assert!(tokio::time::timeout(Duration::ZERO, &mut drain).await.is_err());
        drop(last);
        tokio::time::timeout(Duration::from_millis(100), drain).await.unwrap();
        assert_eq!(t.ackable_barrier_rev(), Some(8));
        assert_eq!(t.metrics.drain_wakes.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn renewal_cannot_open_fast_path_during_watch_rebuild() {
        let t = SchemaLeaseTracker::new("node", DEFAULT_SCHEMA_LEASE_TTL);
        t.set_node_lease_registered_at(true, 100);
        t.record_sync(1);
        t.record_watch_rev(100);
        assert!(t.try_enter_lease_fast().is_some());
        t.suspend_watch();
        t.record_sync(2);
        assert_eq!(t.enter_lease_fast_for_tables(&[]).err(), Some("watch"));
        t.set_node_lease_registered_at(true, 110);
        t.resume_watch(109);
        assert!(t.try_enter_lease_fast().is_none());
        assert_eq!(t.watch_lag(), 1);
        t.set_exclusive_state(true, 110);
        t.record_watch_rev(110);
        assert!(t.try_enter_lease_fast().is_none());
        t.set_exclusive_state(false, 111);
        assert!(t.try_enter_lease_fast().is_some());
        let misses = t.metrics.misses().filter(|(_, _, n)| *n > 0).collect::<Vec<_>>();
        assert_eq!(misses, [("entry", "watch", 2), ("entry", "exclusive", 1)]);
    }
    #[test]
    fn f1_schema_state_machine_enforces_adjacent_transitions() {
        let mut job = TableDdlJob { job_id: 1, tenant_slug: "t1".into(), db_name: "db1".into(), table_name: "orders".into(), table_id: 100, physical_id: 0, action: TableDdlKind::AddGlobalIndex { index_name: "idx_uid".into() }, state: SchemaState::Absent, schema_version: 1, target_cells: vec!["cell-1".into()], owner_node: "router-1".into(), updated_at_ms: 0 };
        assert!(job.advance_state(SchemaState::WriteOnly, 2).is_err()); assert!(!job.state.is_readable() && !job.state.accepts_writes());
        job.advance_state(SchemaState::DeleteOnly, 2).unwrap(); assert!(job.state.accepts_deletes() && !job.state.accepts_writes());
        job.advance_state(SchemaState::WriteOnly, 3).unwrap(); assert!(job.state.accepts_writes() && !job.state.is_readable());
        job.advance_state(SchemaState::WriteReorganization, 4).unwrap(); assert!(job.state.accepts_writes() && !job.state.is_readable());
        job.advance_state(SchemaState::Public, 5).unwrap(); assert!(job.state.is_readable() && job.is_terminal());
        let mut drop_job = TableDdlJob { action: TableDdlKind::DropTable, state: SchemaState::Public, schema_version: 5, ..job };
        assert!(drop_job.advance_state(SchemaState::Absent, 6).is_err()); drop_job.advance_state(SchemaState::WriteOnly, 6).unwrap();
        drop_job.advance_state(SchemaState::DeleteOnly, 7).unwrap(); drop_job.advance_state(SchemaState::Absent, 8).unwrap();
        assert!(drop_job.is_terminal());
    }
    #[test]
    fn schema_lease_tracker_validity_fencing_and_node_gc_bound() {
        let tracker = SchemaLeaseTracker::new("router-a", Duration::from_millis(80));
        assert!(!tracker.is_lease_valid(), "unsynced lease must fail closed"); tracker.record_sync(42);
        assert!(tracker.is_lease_valid()); assert_eq!(tracker.loaded_version(), 42);
        tracker.set_min_active_tx_ts(500); let snap = tracker.snapshot_node_state();
        assert_eq!((snap.loaded_schema_version, snap.min_active_tx_ts), (42, 500)); let nodes = vec![
            snap, NodeLeaseState { node_id: "router-b".into(), loaded_schema_version: 42, min_active_tx_ts: 0, updated_at_ms: 0, acked_barrier_rev: 0 },
            NodeLeaseState { node_id: "router-c".into(), loaded_schema_version: 41, min_active_tx_ts: 320, updated_at_ms: 0, acked_barrier_rev: 0 },
        ]; assert!(!all_nodes_synced(&nodes, 42) && all_nodes_synced(&nodes, 41));
        assert_eq!(compute_nodes_gc_bound(1000, &nodes), 319); tracker.mark_fenced(); assert!(!tracker.is_lease_valid()); tracker.record_sync(43);
        assert!(tracker.is_lease_valid()); std::thread::sleep(Duration::from_millis(95));
        assert!(!tracker.is_lease_valid(), "expired lease must fail closed");
    }
}
