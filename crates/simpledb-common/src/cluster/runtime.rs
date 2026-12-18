//! Runtime-only proof of membership. Never deserialize a live session from cluster config.
#[cfg(feature = "etcd")]
use super::{ManagedNodeRegistration, ManagedWalDurabilitySpec};

pub const STORAGE_MARKER: &str = ".simpledb-owner-v1";
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::RwLock;
use std::time::Instant;

#[derive(Debug)]
struct ActiveLease {
    id: i64,
    generation: u64,
    since: Instant,
    until: Instant,
    verifying: bool,
}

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
    #[cfg(feature = "etcd")]
    pub archive_slots: tokio::sync::Semaphore,
    /// One set of background connections shared by every mounted LS in this session.
    #[cfg(feature = "etcd")]
    pub background_members: tokio::sync::OnceCell<crate::etcd::Members>,
    pub isolate_wal_io: bool,
    pub pending_ranges: bool,
    pub pace_archive: bool,
    pub adaptive_admission: bool,
    pub bounded_probes: bool,
    #[cfg(feature = "etcd")]
    pub recovery_slots: tokio::sync::Semaphore,
    lease: RwLock<Option<ActiveLease>>,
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
            archive_slots: tokio::sync::Semaphore::new(2),
            background_members: tokio::sync::OnceCell::new(),
            isolate_wal_io: wal.mode == super::ManagedWalMode::EtcdPending
                && std::env::var("SIMPLEDB_BACKGROUND_IO").as_deref() != Ok("legacy"),
            recovery_slots: tokio::sync::Semaphore::new(16),
            adaptive_admission: std::env::var("SIMPLEDB_WAL_ADMISSION").as_deref() != Ok("legacy"),
            bounded_probes: std::env::var("SIMPLEDB_WAL_CONFIRMATION").as_deref() != Ok("legacy"),
            pending_ranges: wal.mode == super::ManagedWalMode::EtcdPending
                && std::env::var("SIMPLEDB_WAL_RECOVERY_BATCH").as_deref() != Ok("off"),
            pace_archive: wal.mode == super::ManagedWalMode::EtcdPending
                && std::env::var("SIMPLEDB_WAL_ARCHIVE_PACING").as_deref() != Ok("off"),
            lease: RwLock::new(None),
        }
    }

    pub fn confirm(&self, id: i64, until: Instant) {
        self.confirm_generation(id, until, 0);
    }

    pub fn confirm_generation(&self, id: i64, until: Instant, generation: u64) {
        let mut current = self.lease.write().unwrap();
        let now = Instant::now();
        let since = current
            .as_ref()
            .filter(|l| l.id == id && l.generation == generation && now < l.until)
            .map_or(now, |l| l.since);
        *current = Some(ActiveLease {
            id,
            generation,
            since,
            until,
            verifying: false,
        });
    }

    /// A network error cannot extend or revoke an existing proof. Suspend new
    /// claims and local observations until this registration has been verified.
    pub fn require_verification(&self, id: i64) {
        if let Some(l) = self.lease.write().unwrap().as_mut().filter(|l| l.id == id) {
            l.verifying = true;
        }
    }

    pub fn claim_lease_id(&self) -> Option<i64> {
        self.lease
            .read()
            .unwrap()
            .as_ref()
            .filter(|l| !l.verifying && Instant::now() < l.until)
            .map(|l| l.id)
    }

    /// Check the previous deadline under the write lock. A late keepalive
    /// must never revive an expired boot, even with an unchanged etcd ID.
    pub fn renew_registration(
        &self,
        id: i64,
        expected: u64,
        generation: u64,
        until: Instant,
    ) -> bool {
        let mut current = self.lease.write().unwrap();
        let now = Instant::now();
        let Some(l) = current.as_mut() else {
            return false;
        };
        if l.id != id || l.generation != expected || now >= l.until || now >= until {
            return false;
        }
        if l.verifying || l.generation != generation {
            l.since = now;
        }
        l.until = until;
        l.generation = generation;
        l.verifying = false;
        true
    }

    /// A refreshed registration cannot extend the lifetime of an earlier routing proof.
    pub fn observed_lease(&self, started: Instant, generation: u64) -> Option<i64> {
        self.lease
            .read()
            .unwrap()
            .as_ref()
            .filter(|l| {
                !l.verifying
                    && l.generation == generation
                    && l.since <= started
                    && Instant::now() < l.until
            })
            .map(|l| l.id)
    }

    pub fn invalidate(&self) {
        *self.lease.write().unwrap() = None;
    }

    pub fn lease_id(&self) -> Option<i64> {
        self.lease
            .read()
            .unwrap()
            .as_ref()
            .filter(|l| Instant::now() < l.until)
            .map(|l| l.id)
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

#[cfg(all(test, feature = "etcd"))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn old_observations_cannot_follow_a_new_lease_or_generation() {
        let reg = ManagedNodeRegistration {
            node_id: "dn".into(),
            boot_id: "boot".into(),
            origin: "http://dn".into(),
            spec_generation: 1,
            maintenance: false,
            updated_at_unix_ms: 0,
        };
        let client = etcd_client::Client::connect(["http://127.0.0.1:1"], None)
            .await
            .unwrap();
        let session = ManagedSession::new(
            &reg,
            crate::etcd::Members::fixed(client),
            1,
            BTreeMap::new(),
            &Default::default(),
        );
        let until = Instant::now() + std::time::Duration::from_secs(60);
        session.confirm_generation(11, until, 1);
        let observed = Instant::now();
        session.confirm_generation(11, until, 1);
        assert_eq!(session.observed_lease(observed, 1), Some(11));
        session.require_verification(11);
        assert_eq!(session.lease_id(), Some(11));
        assert_eq!(session.claim_lease_id(), None);
        assert_eq!(session.observed_lease(observed, 1), None);
        assert!(session.renew_registration(11, 1, 1, until));
        assert_eq!(session.claim_lease_id(), Some(11));
        assert_eq!(session.observed_lease(observed, 1), None);
        session.invalidate();
        assert!(!session.renew_registration(11, 1, 1, until));
        assert_eq!(session.observed_lease(observed, 1), None);
        session.confirm_generation(12, until, 1);
        assert_eq!(session.observed_lease(observed, 1), None);
        let fresh = Instant::now();
        assert_eq!(session.observed_lease(fresh, 1), Some(12));
        assert!(!session.renew_registration(11, 1, 1, until));
        assert!(session.renew_registration(12, 1, 2, until));
        assert!(!session.renew_registration(12, 1, 1, until));
        assert_eq!(session.observed_lease(fresh, 1), None);
        session.confirm_generation(12, Instant::now(), 2);
        assert!(!session.renew_registration(12, 2, 2, until));
        assert_eq!(session.observed_lease(Instant::now(), 2), None);
    }
}
