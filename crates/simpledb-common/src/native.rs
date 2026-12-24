//! Wire and bootstrap contracts for new fused clusters. Live membership is stored in Raft.
use crate::{DbError, DbResult};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Component, Path},
};
use uuid::Uuid;

pub const META: u64 = 1;
pub const HEADER_CLUSTER: &str = "x-db-cluster-uuid";
pub const HEADER_GENERATION: &str = "x-db-generation";
pub const GENERATION_MISMATCH: &str = "GENERATION_MISMATCH";

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Identity {
    pub cluster_uuid: Uuid,
    pub generation: u64,
}

impl Identity {
    pub fn successor(self) -> DbResult<Self> {
        let generation = self
            .generation
            .checked_add(1)
            .ok_or_else(|| invalid("generation exhausted"))?;
        Ok(Self { generation, ..self })
    }

    pub fn matches(self, cluster: Option<&str>, generation: Option<&str>) -> bool {
        cluster.and_then(|c| c.parse().ok()) == Some(self.cluster_uuid)
            && generation.and_then(|g| g.parse().ok()) == Some(self.generation)
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Mode {
    #[default]
    Balanced,
    Strict,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Placement {
    #[default]
    PreferZone,
    RequireThreeZones,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Backup {
    pub root: String,
    #[serde(default)]
    pub mode: Mode,
    #[serde(default = "default_interval")]
    pub interval_ms: u64,
    #[serde(default = "default_debt")]
    pub max_unprotected_bytes: u64,
    #[serde(default = "default_reserve")]
    pub reserve_disk_bytes: u64,
}
fn default_interval() -> u64 {
    200
}
fn default_debt() -> u64 {
    8 << 30
}
fn default_reserve() -> u64 {
    1 << 30
}
fn yes() -> bool {
    true
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Node {
    pub id: u64,
    pub store_id: Uuid,
    /// Stable physical host identity, independent of container or listener address.
    pub host: String,
    #[serde(default)]
    pub zone: Option<String>,
    pub sql: String,
    pub internal: String,
    /// SHA-256 of this member's leaf DER, bound to both directions of peer mTLS.
    #[serde(default)]
    pub peer_cert_sha256: Option<[u8; 32]>,
    #[serde(default = "yes")]
    pub meta: bool,
    #[serde(default = "yes")]
    pub data: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Scheduling {
    pub offline_grace_ms: u64,
    pub recovery_bytes_per_sec: u64,
    pub stable_ms: u64,
    pub cooldown_ms: u64,
    pub min_improvement_percent: u64,
    pub transfer_timeout_ms: u64,
}
impl Default for Scheduling {
    fn default() -> Self {
        Self {
            offline_grace_ms: 60_000,
            recovery_bytes_per_sec: 64 << 20,
            stable_ms: 120_000,
            cooldown_ms: 600_000,
            min_improvement_percent: 15,
            transfer_timeout_ms: 10_000,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClusterSpec {
    pub identity: Identity,
    pub bootstrap_id: Uuid,
    #[serde(default)]
    pub placement: Placement,
    #[serde(default)]
    pub scheduling: Scheduling,
    pub dr: Backup,
    pub nodes: Vec<Node>,
    /// Only bootstrap voters use their node ID as their peer ID.
    pub meta: [u64; 3],
    pub streams: BTreeMap<String, [u64; 3]>,
    pub default_cell: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Group {
    pub id: u64,
    pub uuid: Uuid,
    pub name: String,
    pub voters: [u64; 3],
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
pub struct Position {
    pub group: Uuid,
    pub index: u64,
    pub term: u64,
}

/// A durable state-machine response can drive the next 2PC step, never a Strict client ACK.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Applied {
    pub identity: Identity,
    pub position: Position,
    pub digest: [u8; 32],
    pub round: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Published {
    pub identity: Identity,
    pub sequence: u64,
    pub manifest: [u8; 32],
    pub round: u64,
    /// A Strict delta covers business positions in the open round, without advancing safe time.
    pub strict_delta: bool,
    pub through: BTreeMap<Uuid, u64>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ClockGuard {
    pub identity: Identity,
    pub revision: u64,
    pub exclusive: u64,
}
impl ClockGuard {
    /// Even timestamps are allocated by M. Leave room for an odd commit and the
    /// next even timestamp. Never clamp a client-supplied timestamp.
    pub fn next_commit(self, observed: u64) -> DbResult<u64> {
        let commit = observed
            .checked_add(1)
            .ok_or_else(|| invalid("TSO overflow"))?
            | 1;
        if self.revision == 0
            || commit
                .checked_add(1)
                .is_none_or(|next| next >= self.exclusive)
        {
            return Err(DbError::ServerBusy(
                "protected timestamp window exhausted".into(),
            ));
        }
        Ok(commit)
    }
    pub fn read_reserve(self, observed: u64) -> DbResult<u64> {
        self.next_commit(observed)?;
        let wanted = observed.saturating_add(60_000u64 << crate::timestamp::TSO_LOGICAL_BITS);
        let max = (self.exclusive.saturating_sub(3)) & !1;
        let floor = wanted.min(max).max(observed);
        self.next_commit(floor)?;
        Ok(floor)
    }
}

/// Immutable version of an object. Names are never recycled after a deletion grant.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
pub struct ObjectVersion {
    pub owner: Uuid,
    pub path: String,
    pub digest: [u8; 32],
    pub bytes: u64,
}
impl ObjectVersion {
    pub fn check(&self, data: &[u8]) -> DbResult<()> {
        if data.len() as u64 != self.bytes || <[u8; 32]>::from(Sha256::digest(data)) != self.digest
        {
            return Err(DbError::Corruption(format!(
                "object verification failed for {}",
                self.path
            )));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RouteStrategyHint {
    Hash {
        algo_mod_int: bool,
        num_partitions: u32,
    },
    Range {
        /// Ascending `(upper_bound_exclusive, partition_id)` for integer RANGE bounds.
        bounds: Vec<(i64, u32)>,
        max_partition: Option<u32>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableRouteHint {
    pub db: String,
    pub table: String,
    pub col: String,
    #[serde(default)]
    pub unsigned_bigint: bool,
    pub strategy: RouteStrategyHint,
    pub placements: Vec<(u32, String)>,
}

/// Lightweight per-tenant partition & Raft-leader routing hints for client proxies.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RouteHints {
    pub catalog_version: u64,
    pub nodes: BTreeMap<u64, String>,
    pub cell_leaders: BTreeMap<String, u64>,
    pub tables: Vec<TableRouteHint>,
}

fn invalid(reason: impl Into<String>) -> DbError {
    DbError::SemanticError(reason.into())
}
fn valid_label(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 128
        && !matches!(s, "." | "..")
        && s.bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b'.'))
}

fn endpoint(s: &str) -> DbResult<String> {
    let url = url::Url::parse(s).map_err(|_| invalid("invalid advertised URL"))?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host().is_none()
        || url.port_or_known_default().is_none_or(|p| p == 0)
        || !url.username().is_empty()
        || url.password().is_some()
        || url.path() != "/"
        || url.query().is_some()
        || url.fragment().is_some()
        || url
            .host_str()
            .is_some_and(|host| matches!(host, "0.0.0.0" | "[::]"))
    {
        return Err(invalid(
            "expected an HTTP(S) origin with a routable host, no credentials or path",
        ));
    }
    Ok(url.origin().ascii_serialization())
}

impl Node {
    pub fn validate(&self) -> DbResult<()> {
        if self.id == 0
            || self.store_id.is_nil()
            || !valid_label(&self.host)
            || self.zone.as_ref().is_some_and(|z| !valid_label(z))
        {
            return Err(invalid("invalid node, store, host or zone identity"));
        }
        if self
            .internal
            .split_once("://")
            .is_some_and(|(s, _)| s.eq_ignore_ascii_case("https"))
            != self.peer_cert_sha256.is_some()
            || self.peer_cert_sha256 == Some([0; 32])
        {
            return Err(invalid(
                "HTTPS peers require a pinned client/server leaf certificate",
            ));
        }
        if endpoint(&self.sql)? == endpoint(&self.internal)? {
            return Err(invalid("SQL and internal endpoints must differ"));
        }
        Ok(())
    }
}

impl Placement {
    /// Returns the number of distinct known zones, used to rank otherwise legal placements.
    pub fn check(self, nodes: [&Node; 3], meta: bool) -> DbResult<usize> {
        let mut hosts = BTreeSet::new();
        let mut zones = BTreeSet::new();
        for n in nodes {
            if !(if meta { n.meta } else { n.data }) {
                return Err(invalid(format!("node {} lacks required role", n.id)));
            }
            if !hosts.insert(n.host.to_ascii_lowercase()) {
                return Err(invalid("group voters must occupy independent hosts"));
            }
            if let Some(z) = &n.zone {
                zones.insert(z.to_ascii_lowercase());
            }
        }
        if self == Self::RequireThreeZones && zones.len() != 3 {
            return Err(invalid("placement requires three known, distinct zones"));
        }
        Ok(zones.len())
    }
}

impl ClusterSpec {
    pub fn parse(bytes: &[u8]) -> DbResult<Self> {
        let mut spec: Self = serde_json::from_slice(bytes)
            .map_err(|e| invalid(format!("invalid native cluster manifest: {e}")))?;
        spec.nodes.sort_by_key(|n| n.id);
        for node in &mut spec.nodes {
            node.sql = endpoint(&node.sql)?;
            node.internal = endpoint(&node.internal)?;
        }
        spec.validate()?;
        Ok(spec)
    }

    pub fn validate(&self) -> DbResult<()> {
        if self.identity.cluster_uuid.is_nil()
            || self.identity.generation == 0
            || self.bootstrap_id.is_nil()
        {
            return Err(invalid(
                "non-zero cluster, generation and bootstrap identifiers required",
            ));
        }
        if self.nodes.len() < 3
            || self.streams.is_empty()
            || !self.streams.contains_key(&self.default_cell)
        {
            return Err(invalid(
                "need at least three nodes and a valid default stream",
            ));
        }
        let root = self
            .dr
            .root
            .strip_prefix("s3://")
            .and_then(|s| s.split_once('/'));
        if !root.is_some_and(|(bucket, prefix)| {
            valid_label(bucket) && !prefix.is_empty() && prefix.split('/').all(valid_label)
        }) {
            return Err(invalid(
                "recovery root must be s3://bucket/nonempty-prefix without credentials",
            ));
        }
        if self.scheduling.offline_grace_ms == 0 || self.scheduling.recovery_bytes_per_sec < 1 << 20
        {
            return Err(invalid(
                "repair grace must be positive and recovery budget at least 1 MiB/s",
            ));
        }
        if self.scheduling.stable_ms == 0
            || self.scheduling.cooldown_ms == 0
            || !(1..=100).contains(&self.scheduling.min_improvement_percent)
            || !(1_000..=300_000).contains(&self.scheduling.transfer_timeout_ms)
        {
            return Err(invalid(
                "balance stability and cooldown must be positive, improvement 1..100%, transfer timeout 1..300 s",
            ));
        }
        if self.dr.max_unprotected_bytes == 0
            || self.dr.reserve_disk_bytes == 0
            || self.dr.interval_ms == 0
            || self.dr.interval_ms > 60_000
        {
            return Err(invalid(
                "invalid backup budget or interval (expected 1..60000 ms)",
            ));
        }
        let (mut ids, mut volumes, mut hosts, mut endpoints) = (
            BTreeMap::new(),
            BTreeSet::new(),
            BTreeSet::new(),
            BTreeSet::new(),
        );
        let mut pins = BTreeSet::new();
        for n in &self.nodes {
            n.validate()?;
            if ids.insert(n.id, n).is_some()
                || n.peer_cert_sha256.is_some_and(|pin| !pins.insert(pin))
                || !volumes.insert(n.store_id)
                || !hosts.insert(n.host.to_ascii_lowercase())
                || !endpoints.insert(endpoint(&n.sql)?)
                || !endpoints.insert(endpoint(&n.internal)?)
            {
                return Err(invalid(
                    "duplicate node, certificate, store, host or advertised endpoint",
                ));
            }
        }
        for g in self.groups() {
            if !valid_label(&g.name) || (g.id != META && g.name == "meta") {
                return Err(invalid("invalid or reserved stream name"));
            }
            let [a, b, c] = g.voters.map(|id| {
                ids.get(&id)
                    .copied()
                    .ok_or_else(|| invalid(format!("unknown voter {id} in {}", g.name)))
            });
            self.placement.check([a?, b?, c?], g.id == META)?;
        }
        Ok(())
    }

    pub fn node(&self, id: u64) -> DbResult<&Node> {
        self.nodes
            .iter()
            .find(|n| n.id == id)
            .ok_or_else(|| invalid(format!("unknown node {id}")))
    }

    /// The bootstrap layout is immutable. Never derive group IDs again from live membership.
    pub fn groups(&self) -> impl Iterator<Item = Group> + '_ {
        std::iter::once(("meta", self.meta))
            .chain(self.streams.iter().map(|(name, v)| (name.as_str(), *v)))
            .enumerate()
            .map(|(i, (name, voters))| {
                let mut hash = Sha256::new();
                hash.update(self.identity.cluster_uuid.as_bytes());
                hash.update(self.identity.generation.to_be_bytes());
                hash.update(name.as_bytes());
                let digest: [u8; 32] = hash.finalize().into();
                Group {
                    id: i as u64 + META,
                    uuid: Uuid::from_bytes(digest[..16].try_into().unwrap()),
                    name: name.into(),
                    voters,
                }
            })
    }

    pub fn digest(&self) -> [u8; 32] {
        Sha256::digest(serde_json::to_vec(self).expect("plain bootstrap fields")).into()
    }
    pub fn summary(&self) -> serde_json::Value {
        serde_json::json!({"identity":self.identity,"manifest_digest":hex::encode(self.digest()),
            "mode":self.dr.mode,"placement":self.placement,"scheduling":self.scheduling,"nodes":self.nodes.len(),
            "groups":self.groups().collect::<Vec<_>>()})
    }
}

/// Require private, absolute storage paths. Volume identity and exclusive locks are checked on open.
pub fn validate_store_path(dir: &Path) -> DbResult<()> {
    if !dir.is_absolute()
        || dir.parent().is_none()
        || dir.components().any(|p| matches!(p, Component::ParentDir))
    {
        return Err(invalid("expected an absolute private store directory"));
    }
    Ok(())
}
