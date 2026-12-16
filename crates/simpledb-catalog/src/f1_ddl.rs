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
        if self.tracker.inflight_lease_fast.fetch_sub(1, Ordering::SeqCst) == 1 {
            self.tracker.barrier_notify.notify_waiters();
        }
    }
}

pub struct SchemaLeaseTracker {
    node_id: String, lease_ttl_ms: u64, origin: Instant, last_sync_ms: AtomicU64, loaded_version: AtomicU64, min_active_tx_ts: AtomicU64,
    fenced: AtomicBool, legacy_ddl_active: AtomicBool, node_lease_registered: AtomicBool, exclusive_active: AtomicBool,
    node_lease_reg_rev: AtomicI64, watch_observed_rev: AtomicI64,
    exclusive_barrier_rev: AtomicI64, inflight_lease_fast: AtomicU64, barrier_notify: Notify,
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
            fast_path_hits: AtomicU64::new(0), watch_events_applied: AtomicU64::new(0), table_jobs: DashMap::new(),
        })
    }
    pub fn node_id(&self) -> &str { &self.node_id }
    pub fn lease_ttl(&self) -> Duration { Duration::from_millis(self.lease_ttl_ms) }
    #[inline] fn now_rel_ms(&self) -> u64 { (self.origin.elapsed().as_millis() as u64).saturating_add(1) }
    #[inline] pub fn is_lease_valid(&self) -> bool {
        if self.fenced.load(Ordering::Acquire) { return false; }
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
        let ok = || {
            let table_clear = if tables.is_empty() {
                self.table_jobs.is_empty()
            } else {
                !tables.iter().any(|(t, d, n)| self.table_jobs.contains_key(&Self::job_key(t, d, n)))
            };
            let reg_rev = self.node_lease_reg_rev.load(Ordering::SeqCst);
            let watch_ok = reg_rev == 0 || self.watch_observed_rev.load(Ordering::SeqCst) >= reg_rev;
            self.node_lease_registered.load(Ordering::SeqCst)
                && watch_ok
                && self.is_lease_valid()
                && !self.legacy_ddl_active.load(Ordering::SeqCst)
                && !self.exclusive_active.load(Ordering::SeqCst)
                && table_clear
        };
        if !ok() { return None; }
        self.inflight_lease_fast.fetch_add(1, Ordering::SeqCst);
        if !ok() {
            if self.inflight_lease_fast.fetch_sub(1, Ordering::SeqCst) == 1 {
                self.barrier_notify.notify_waiters();
            }
            return None;
        }
        self.fast_path_hits.fetch_add(1, Ordering::Relaxed);
        Some(LeaseFastGuard { tracker: self.clone() })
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
