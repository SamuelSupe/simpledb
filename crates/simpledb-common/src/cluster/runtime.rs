//! Runtime-only proof of membership. Never deserialize a live session from cluster config.
#[cfg(feature = "etcd")]
use super::{ManagedNodeRegistration, ManagedWalDurabilitySpec};

pub const STORAGE_MARKER: &str = ".simpledb-owner-v1";
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::RwLock;
use std::time::Instant;

#[derive(Debug)]
pub struct ManagedSession {
    #[cfg(feature = "etcd")]
    pub members: crate::etcd::Members,
    pub node_id: String,
    pub boot_id: String,
    pub binding_revision: i64,
    pub markers: BTreeMap<String, Vec<u8>>,
    pub max_pending_batches: u64,
    pub archive_pack_interval_ms: u64,
    lease: RwLock<Option<(i64, Instant)>>,
}

impl ManagedSession {
    #[cfg(feature = "etcd")]
    pub fn new(
        node: &ManagedNodeRegistration,
        members: crate::etcd::Members,
        binding_revision: i64,
        markers: BTreeMap<String, Vec<u8>>,
        wal: &ManagedWalDurabilitySpec,
    ) -> Self {
        Self {
            members,
            node_id: node.node_id.clone(),
            boot_id: node.boot_id.clone(),
            binding_revision,
            markers,
            max_pending_batches: wal.max_pending_batches,
            archive_pack_interval_ms: wal.archive_pack_interval_ms,
            lease: RwLock::new(None),
        }
    }

    pub fn confirm(&self, id: i64, until: Instant) {
        *self.lease.write().unwrap() = Some((id, until));
    }

    pub fn invalidate(&self) {
        *self.lease.write().unwrap() = None;
    }

    pub fn lease_id(&self) -> Option<i64> {
        let (id, deadline) = (*self.lease.read().unwrap())?;
        (Instant::now() < deadline).then_some(id)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct ShardHealth {
    pub role: String,
    pub visible_lsn: u64,
    pub durable_lsn: u64,
    pub wal_seq: u64,
    pub safe_ts: u64,
    pub ha_term: u64,
    pub writer_epoch: u64,
    pub write_ready: bool,
    pub election_running: bool,
}

impl ShardHealth {
    pub fn writable(&self, term: u64, epoch: u64) -> bool {
        self.write_ready
            && self.role == "primary"
            && self.ha_term == term
            && self.writer_epoch == epoch
    }

    pub fn covers(&self, primary: &Self) -> bool {
        self.role == "replica"
            && self.writer_epoch == primary.writer_epoch
            && self.wal_seq >= primary.wal_seq
            && self.visible_lsn >= primary.durable_lsn
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct NodeHealth {
    pub ok: bool,
    pub node_id: String,
    pub boot_id: String,
    pub registered: bool,
    pub capacity_available: bool,
    pub admission_blockers: Vec<String>,
    pub cpu_percent: Option<u64>,
    pub shards: BTreeMap<String, ShardHealth>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ManagedRoute {
    pub url: String,
    pub term: u64,
    pub writer_epoch: u64,
}

/// A leased report from a Router. No address is reported for an unverified primary.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RouterReport {
    pub router_id: String,
    #[serde(default)]
    pub observed_at_ms: u64,
    #[serde(default)]
    pub tso_ready: bool,
    pub generation: u64,
    pub routes: BTreeMap<String, ManagedRoute>,
}
