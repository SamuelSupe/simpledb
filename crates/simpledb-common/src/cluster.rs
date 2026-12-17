//! Declarative Managed Multi-LS HA cluster specification, strict validation, and status types.
mod balance;
mod runtime;
pub use runtime::*;
use crate::config::{ObjectStoreConfig, redact_storage_uri};
use crate::dr::{DrMode, ManagedDrPolicy};
use crate::{DbError, DbResult};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};

fn default_max_pending() -> u64 { 2048 }
fn default_archive_ms() -> u64 { 150 }
fn default_true() -> bool { true }
fn default_offline_grace_ms() -> u64 { 60_000 }
fn default_stable_ms() -> u64 { 120_000 }
fn default_cooldown_ms() -> u64 { 600_000 }

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ManagedWalMode {
    /// Default Tier S-2: <=64 KiB batches commit atomically in 3-member etcd Raft + async S3 .wpack archive.
    #[default]
    EtcdPending,
    /// Tier S-1: Every sync batch uploads to S3 + publishes index in etcd Full.
    S3Sync,
    /// Tier P: Optional dedicated external 3-node Multi-LS WAL Voter pool with disk binding & boot fence.
    VoterPool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManagedVoterPoolSpec {
    pub endpoints: [String; 3],
    #[serde(default = "default_true")]
    pub require_disk_binding: bool,
    #[serde(default = "default_true")]
    pub boot_fence: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManagedWalDurabilitySpec {
    #[serde(default)]
    pub mode: ManagedWalMode,
    #[serde(default = "default_max_pending")]
    pub max_pending_batches: u64,
    #[serde(default = "default_archive_ms")]
    pub archive_pack_interval_ms: u64,
    #[serde(default)]
    pub voter_pool: Option<ManagedVoterPoolSpec>,
}
impl Default for ManagedWalDurabilitySpec {
    fn default() -> Self {
        Self { mode: ManagedWalMode::EtcdPending, max_pending_batches: default_max_pending(), archive_pack_interval_ms: default_archive_ms(), voter_pool: None }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManagedNodeSpec {
    pub id: String,
    pub origin: String,
    pub failure_domain: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManagedStreamSpec {
    pub id: String,
    pub members: Vec<String>,
    pub preferred_primary: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManagedHaPolicy {
    pub lease_ttl_ms: u64,
    pub preferred_wait_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManagedRepairPolicy {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_offline_grace_ms")]
    pub offline_grace_ms: u64,
}
impl Default for ManagedRepairPolicy {
    fn default() -> Self { Self { enabled: false, offline_grace_ms: default_offline_grace_ms() } }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManagedBalancePolicy {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_stable_ms")]
    pub stable_ms: u64,
    #[serde(default = "default_cooldown_ms")]
    pub cooldown_ms: u64,
}
impl Default for ManagedBalancePolicy {
    fn default() -> Self { Self { enabled: false, stable_ms: default_stable_ms(), cooldown_ms: default_cooldown_ms() } }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManagedClusterSpec {
    pub schema_version: u32,
    pub cluster_id: String,
    pub default_cell: String,
    pub storage_root: String,
    #[serde(default)]
    pub wal_durability: ManagedWalDurabilitySpec,
    pub nodes: Vec<ManagedNodeSpec>,
    pub streams: Vec<ManagedStreamSpec>,
    pub ha: ManagedHaPolicy,
    #[serde(default)]
    pub repair: ManagedRepairPolicy,
    #[serde(default)]
    pub balance: ManagedBalancePolicy,
    #[serde(default)]
    pub dr: ManagedDrPolicy,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ManagedInitState {
    #[default]
    New,
    Initializing,
    Ready,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersistedClusterSpec {
    pub spec: ManagedClusterSpec,
    pub generation: u64,
    pub digest: String,
    pub updated_at_unix_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManagedPlacementRecord {
    pub ls_id: String,
    pub permanent_members: Vec<String>,
    #[serde(default)]
    pub temp_members: Vec<String>,
    #[serde(default)]
    pub eligible_temp_members: Vec<String>,
    pub preferred_primary: String,
    #[serde(default)]
    pub init_state: ManagedInitState,
    pub placement_version: u64,
    #[serde(default)]
    pub last_migration_unix_ms: u64,
}
impl ManagedPlacementRecord {
    pub fn from_stream(s: &ManagedStreamSpec, init_state: ManagedInitState) -> Self {
        Self {
            ls_id: s.id.clone(),
            permanent_members: s.members.clone(),
            temp_members: Vec::new(),
            eligible_temp_members: Vec::new(),
            preferred_primary: s.preferred_primary.clone(),
            init_state,
            placement_version: 1,
            last_migration_unix_ms: 0,
        }
    }
    pub fn is_eligible_member(&self, node_id: &str) -> bool {
        self.permanent_members.iter().any(|m| m == node_id) || self.eligible_temp_members.iter().any(|m| m == node_id)
    }
    pub fn is_assigned_member(&self, node_id: &str) -> bool {
        self.is_eligible_member(node_id) || self.temp_members.iter().any(|m| m == node_id)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManagedNodeRegistration {
    pub node_id: String,
    pub boot_id: String,
    pub origin: String,
    pub spec_generation: u64,
    #[serde(default)]
    pub maintenance: bool,
    pub updated_at_unix_ms: u64,
}

fn sem(msg: impl Into<String>) -> DbError { DbError::SemanticError(msg.into()) }

pub fn is_valid_managed_id(id: &str, max_len: usize) -> bool {
    !id.is_empty()
        && id.len() <= max_len
        && id.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        && id != "."
        && id != ".."
        && !id.contains("..")
}

pub fn is_reserved_ls_id(id: &str) -> bool {
    let lo = id.to_ascii_lowercase();
    lo == "_global" || lo.starts_with("_global") || lo == "default" || lo == "system" || lo == "admin"
}

/// Normalize and strictly validate a routable HTTP(S) origin (no userinfo, query, fragment, wildcard bind, or path).
pub fn normalize_node_origin(raw: &str) -> DbResult<String> {
    let s = raw.trim().trim_end_matches('/');
    let (scheme, rest) = s.split_once("://").ok_or_else(|| sem(format!("node origin '{raw}' must start with http:// or https://")))?;
    let scheme_lc = scheme.to_ascii_lowercase();
    if scheme_lc != "http" && scheme_lc != "https" {
        return Err(sem(format!("node origin '{raw}' must use http or https scheme")));
    }
    if rest.is_empty() || rest.contains(['@', '?', '#', '/', '\\']) || rest.bytes().any(|b| b.is_ascii_whitespace()) {
        return Err(sem(format!("node origin '{raw}' must be a pure scheme://host[:port] without userinfo, path, query, or fragment")));
    }
    let host = if rest.starts_with('[') {
        let end = rest.find(']').ok_or_else(|| sem(format!("invalid IPv6 host in origin '{raw}'")))?;
        &rest[..=end]
    } else {
        rest.rsplit_once(':').map_or(rest, |(h, _)| h)
    };
    if host.is_empty() || host == "0.0.0.0" || host == "[::]" || host == "::" {
        return Err(sem(format!("node origin '{raw}' cannot use wildcard or empty host")));
    }
    Ok(format!("{scheme_lc}://{rest}"))
}

pub fn derive_ls_url(node_origin: &str, ls_id: &str) -> String {
    format!("{}/ls/{ls_id}", node_origin.trim_end_matches('/'))
}

impl ManagedClusterSpec {
    pub fn from_json_file(path: &str) -> DbResult<Self> {
        let raw = std::fs::read_to_string(path).map_err(|e| DbError::Internal(format!("read cluster file '{path}': {e}")))?;
        Self::from_json_str(&raw)
    }
    pub fn from_json_str(raw: &str) -> DbResult<Self> {
        let parsed: Self = serde_json::from_str(raw).map_err(|e| sem(format!("invalid managed cluster JSON: {e}")))?;
        parsed.validate_and_normalize()
    }
    pub fn canonical_digest(&self) -> String {
        let bytes = serde_json::to_vec(self).unwrap_or_default();
        hex::encode(Sha256::digest(&bytes))
    }
    pub fn node(&self, node_id: &str) -> Option<&ManagedNodeSpec> {
        self.nodes.iter().find(|n| n.id == node_id)
    }
    pub fn streams_for_node(&self, node_id: &str) -> Vec<&ManagedStreamSpec> {
        self.streams.iter().filter(|s| s.members.iter().any(|m| m == node_id)).collect()
    }
    pub fn validate_and_normalize(&self) -> DbResult<Self> {
        if self.schema_version != 1 {
            return Err(sem(format!("unsupported cluster schema_version {} (expected 1)", self.schema_version)));
        }
        if !is_valid_managed_id(&self.cluster_id, 64) {
            return Err(sem(format!("invalid cluster_id '{}'", self.cluster_id)));
        }
        let sroot = self.storage_root.trim();
        if sroot.is_empty() || redact_storage_uri(sroot) != sroot || sroot.contains(['?', '#', '@']) {
            return Err(sem("storage_root must not embed credentials, query parameters, or fragments"));
        }
        let base_obj = ObjectStoreConfig::from_uri(sroot).map_err(sem)?;
        if matches!(base_obj, ObjectStoreConfig::Memory) {
            return Err(sem("managed cluster storage_root cannot use memory://"));
        }
        if self.nodes.len() < 2 {
            return Err(sem("managed cluster requires at least 2 nodes"));
        }
        let mut norm = self.clone();
        norm.storage_root = sroot.trim_end_matches('/').to_owned();
        let mut node_map: HashMap<String, (String, String)> = HashMap::new();
        let mut seen_origins: HashSet<String> = HashSet::new();
        for n in &mut norm.nodes {
            if !is_valid_managed_id(&n.id, 64) {
                return Err(sem(format!("invalid node id '{}'", n.id)));
            }
            n.failure_domain = n.failure_domain.trim().to_owned();
            if n.failure_domain.is_empty() {
                return Err(sem(format!("node '{}' must specify a non-empty failure_domain", n.id)));
            }
            n.origin = normalize_node_origin(&n.origin)?;
            if !seen_origins.insert(n.origin.to_ascii_lowercase()) {
                return Err(sem(format!("duplicate node origin '{}'", n.origin)));
            }
            if node_map.insert(n.id.clone(), (n.origin.clone(), n.failure_domain.clone())).is_some() {
                return Err(sem(format!("duplicate node id '{}'", n.id)));
            }
        }
        if norm.streams.is_empty() {
            return Err(sem("managed cluster requires at least 1 stream"));
        }
        let mut seen_streams: HashSet<String> = HashSet::new();
        let mut seen_roots: HashSet<String> = HashSet::new();
        for s in &norm.streams {
            if !is_valid_managed_id(&s.id, 64) || s.id.contains('.') || is_reserved_ls_id(&s.id) {
                return Err(sem(format!("invalid or reserved stream id '{}'", s.id)));
            }
            if !seen_streams.insert(s.id.clone()) {
                return Err(sem(format!("duplicate stream id '{}'", s.id)));
            }
            if s.members.len() != 2 {
                return Err(sem(format!("stream '{}' must have exactly 2 permanent members (got {})", s.id, s.members.len())));
            }
            if s.members[0] == s.members[1] {
                return Err(sem(format!("stream '{}' cannot repeat member '{}'", s.id, s.members[0])));
            }
            let (_, fd0) = node_map.get(&s.members[0]).ok_or_else(|| sem(format!("stream '{}' references unknown node '{}'", s.id, s.members[0])))?;
            let (_, fd1) = node_map.get(&s.members[1]).ok_or_else(|| sem(format!("stream '{}' references unknown node '{}'", s.id, s.members[1])))?;
            if fd0 == fd1 {
                return Err(sem(format!("stream '{}' members '{}' and '{}' share failure_domain '{fd0}'", s.id, s.members[0], s.members[1])));
            }
            if !s.members.iter().any(|m| m == &s.preferred_primary) {
                return Err(sem(format!("stream '{}' preferred_primary '{}' is not in members", s.id, s.preferred_primary)));
            }
            let sub = base_obj.with_sub_prefix(&s.id);
            let root_key = sub.canonical_root_key().ok_or_else(|| sem(format!("stream '{}' resolved to non-canonical storage root", s.id)))?;
            if !seen_roots.insert(root_key.clone()) {
                return Err(sem(format!("stream '{}' collides on canonical storage root '{root_key}'", s.id)));
            }
        }
        if let Some(n) = norm.nodes.iter().find(|n| norm.streams_for_node(&n.id).is_empty()) {
            return Err(sem(format!("node '{}' has no assigned streams", n.id)));
        }
        if !seen_streams.contains(&norm.default_cell) {
            return Err(sem(format!("default_cell '{}' not found in streams", norm.default_cell)));
        }
        if norm.ha.lease_ttl_ms < 2_000 || !norm.ha.lease_ttl_ms.is_multiple_of(1_000) {
            return Err(sem(format!("ha.lease_ttl_ms ({}) must be >= 2000 and a whole multiple of 1000", norm.ha.lease_ttl_ms)));
        }
        if norm.ha.preferred_wait_ms >= norm.ha.lease_ttl_ms {
            return Err(sem("ha.preferred_wait_ms must be strictly less than ha.lease_ttl_ms"));
        }
        if norm.repair.offline_grace_ms == 0 || norm.balance.stable_ms == 0 || norm.balance.cooldown_ms < norm.balance.stable_ms {
            return Err(sem("repair/balance timers must be positive and balance.cooldown_ms >= balance.stable_ms"));
        }
        if norm.wal_durability.max_pending_batches == 0 || norm.wal_durability.archive_pack_interval_ms == 0 {
            return Err(sem("pending WAL bound and archive interval must be positive"));
        }
        match norm.wal_durability.mode {
            ManagedWalMode::EtcdPending | ManagedWalMode::S3Sync => {
                if norm.wal_durability.voter_pool.is_some() {
                    return Err(sem("wal_durability.voter_pool is only allowed when mode is 'voter_pool'"));
                }
            }
            ManagedWalMode::VoterPool => {
                let vp = norm.wal_durability.voter_pool.as_ref().ok_or_else(|| sem("wal_durability.mode='voter_pool' requires voter_pool.endpoints"))?;
                let mut eps = HashSet::new();
                for ep in &vp.endpoints {
                    let t = ep.trim();
                    let Some((h, p)) = t.rsplit_once(':') else { return Err(sem(format!("invalid voter endpoint '{ep}' (expected host:port)"))); };
                    if h.is_empty() || p.parse::<u16>().ok().is_none_or(|port| port == 0) {
                        return Err(sem(format!("invalid voter endpoint '{ep}'")));
                    }
                    if !eps.insert(t.to_ascii_lowercase()) {
                        return Err(sem(format!("duplicate voter endpoint '{ep}'")));
                    }
                }
                if !vp.require_disk_binding || !vp.boot_fence {
                    return Err(sem("managed voter_pool requires both require_disk_binding=true and boot_fence=true to prevent snapshot rollback data loss"));
                }
            }
        }
        if let Some(ref dr_root) = norm.dr.recovery_root {
            if dr_root.trim().is_empty() {
                return Err(sem("dr.recovery_root cannot be empty when specified"));
            }
            ObjectStoreConfig::from_uri(dr_root).map_err(|e| sem(format!("invalid dr.recovery_root: {e}")))?;
        }
        if norm.dr.mode == DrMode::Strict && norm.wal_durability.mode != ManagedWalMode::S3Sync {
            return Err(sem("dr.mode='strict' requires wal_durability.mode='s3_sync' (etcd_pending and voter_pool are incompatible with RPO=0 S3 DR)"));
        }
        Ok(norm)
    }
    /// v1 online update policy (§4.3): allows changing preferred_primary and tuning policies only.
    pub fn validate_online_update(old: &Self, next: &Self) -> DbResult<()> {
        if old.cluster_id != next.cluster_id { return Err(sem("cannot change cluster_id online")); }
        if old.storage_root != next.storage_root { return Err(sem("cannot change storage_root online")); }
        if old.default_cell != next.default_cell { return Err(sem("cannot change default_cell online")); }
        if old.wal_durability != next.wal_durability || old.ha != next.ha {
            return Err(sem("WAL durability and HA lease parameters cannot be changed online"));
        }
        if old.dr.mode != next.dr.mode || old.dr.recovery_root != next.dr.recovery_root {
            return Err(sem("DR mode and recovery_root cannot be changed online; use a maintenance window"));
        }
        if old.nodes.len() != next.nodes.len() || old.nodes.iter().any(|n| next.node(&n.id) != Some(n)) {
            return Err(sem("node IDs, addresses and failure domains cannot be changed online"));
        }
        if old.streams.len() != next.streams.len() { return Err(sem("cannot add or remove streams online in v1")); }
        for os in &old.streams {
            let Some(ns) = next.streams.iter().find(|s| s.id == os.id) else {
                return Err(sem(format!("cannot remove stream '{}' online in v1", os.id)));
            };
            if os.members != ns.members {
                return Err(sem(format!("cannot change permanent members of stream '{}' online in v1", os.id)));
            }
        }
        Ok(())
    }
}

/// M2: Elected controller leader record persisted under `_global/ha/controller` with an etcd lease.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManagedControllerLeader {
    pub controller_id: String,
    pub cluster_id: String,
    pub elected_at_unix_ms: u64,
}

/// M2.2: Short-lived controlled handoff record persisted under `_global/ha/handoff/{ls_id}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManagedHandoffLease {
    pub operation_id: String,
    pub source_term: u64,
    pub target_boot_id: String,
    pub ls_id: String,
    pub from_node_id: String,
    pub to_node_id: String,
    pub min_lsn: u64,
    pub min_wal_seq: u64,
    pub placement_version: u64,
    pub created_at_unix_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ManagedOpKind {
    RepairAddLearner,
    RepairPromoteEligible,
    RepairRemoveTemp,
    BalanceHandoff,
    ManualHandoff,
}

/// M2: Active/recent managed control-plane operation stored at `_global/ha/ops/{ls_id}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManagedOpsState {
    pub ls_id: String,
    pub kind: ManagedOpKind,
    pub target_node_id: String,
    #[serde(default)]
    pub source_node_id: Option<String>,
    pub started_at_unix_ms: u64,
    pub note: String,
}

/// M2: Observed live cluster inputs fed into the deterministic `plan_cluster_reconcile` planner.
#[derive(Debug, Clone, Default)]
pub struct ReconcileInput {
    pub placements: HashMap<String, ManagedPlacementRecord>,
    pub live_nodes: HashMap<String, ManagedNodeRegistration>,
    /// Earliest timestamp (ms) a permanent node has been continuously observed offline.
    pub node_offline_since_ms: HashMap<String, u64>,
    /// Earliest timestamp (ms) a node has been continuously observed online & healthy.
    pub node_online_since_ms: HashMap<String, u64>,
    /// Nodes with fresh load telemetry and headroom for another shard.
    pub available_capacity: HashSet<String>,
    /// An individual mount can fail while its sibling LS remains healthy.
    pub member_offline_since_ms: HashMap<(String, String), u64>,
    /// Verified writable leader and durable LSN for each stream.
    pub leaders: HashMap<String, (String, u64)>,
    /// Per `(ls_id, node_id)` observed `(healthy_mounted, visible_lsn)`.
    pub member_health: HashMap<(String, String), (bool, u64)>,
    /// Streams that currently have an in-flight `_global/ha/handoff/{ls_id}`.
    pub active_handoffs: HashSet<String>,
    pub now_ms: u64,
}

/// M2: Deterministic control-plane reconciliation action emitted by `plan_cluster_reconcile`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ManagedReconcileAction {
    AddTempLearner { ls_id: String, node_id: String },
    PromoteTempEligible { ls_id: String, node_id: String },
    RemoveTempMember { ls_id: String, node_id: String },
    StartHandoff { ls_id: String, from_node_id: String, to_node_id: String, reason: ManagedOpKind },
}

/// M2.1 + M2.2: Pure deterministic reconciler that plans auto-repair (Learner -> Eligible ->
/// Temp retirement) and controlled 1/1/1 leader balancing with `offline_grace_ms`, `stable_ms`,
/// and `cooldown_ms` anti-flapping guards. At most 1 handoff is emitted per tick cluster-wide.
pub fn plan_cluster_reconcile(spec: &ManagedClusterSpec, input: &ReconcileInput) -> Vec<ManagedReconcileAction> {
    if !input.active_handoffs.is_empty() { return Vec::new(); }
    let mut actions = Vec::new();
    let mut planned_handoff = false;

    // Count how many streams each node currently hosts (permanent + temp + eligible_temp) for load tie-breaking.
    let mut node_load: HashMap<&str, usize> = spec.nodes.iter().map(|n| (n.id.as_str(), 0usize)).collect();
    for pl in input.placements.values() {
        for m in pl.permanent_members.iter().chain(&pl.temp_members).chain(&pl.eligible_temp_members) {
            if let Some(c) = node_load.get_mut(m.as_str()) { *c += 1; }
        }
    }

    let is_caught_up = |ls_id: &str, node_id: &str, leader_lsn: u64| -> bool {
        input.member_health.get(&(ls_id.to_owned(), node_id.to_owned()))
            .is_some_and(|&(healthy, lsn)| healthy && lsn >= leader_lsn)
    };

    for s in &spec.streams {
        let Some(pl) = input.placements.get(&s.id) else { continue };
        if pl.init_state != ManagedInitState::Ready || pl.permanent_members != s.members { continue; }
        let Some((cur_leader, leader_lsn)) = input.leaders.get(&s.id) else { continue; };
        let leader_lsn = *leader_lsn;
        if !pl.is_eligible_member(cur_leader) || !input.live_nodes.contains_key(cur_leader) { continue; }
        let member_online = |m: &String| input.live_nodes.contains_key(m)
            && !input.member_offline_since_ms.contains_key(&(s.id.clone(),m.clone()));

        // M2.1: Auto-Repair state machine.
        if spec.repair.enabled || !pl.temp_members.is_empty() || !pl.eligible_temp_members.is_empty() {
            let live_perms: Vec<&String> = pl.permanent_members.iter()
                .filter(|m| member_online(m))
                .collect();
            let offline_perms: Vec<&String> = pl.permanent_members.iter()
                .filter(|m| !member_online(m))
                .collect();

            // 1. Promote caught-up Learner (`temp_members`) -> Eligible Hot Standby (`eligible_temp_members`).
            if let Some(learner) = pl.temp_members.first()
                && input.live_nodes.contains_key(learner.as_str())
                && !offline_perms.is_empty() && spec.repair.enabled
                && input.available_capacity.contains(learner)
                && is_caught_up(&s.id, learner, leader_lsn)
            {
                actions.push(ManagedReconcileAction::PromoteTempEligible { ls_id: s.id.clone(), node_id: learner.clone() });
                continue;
            }

            // 2. If a permanent member is continuously offline past `offline_grace_ms` and no temp exists,
            //    pick the best healthy non-member node (distinct failure domain required, lowest load).
            if !offline_perms.is_empty() && pl.temp_members.is_empty() && pl.eligible_temp_members.is_empty() {
                let past_grace = offline_perms.iter().any(|m| {
                    input.member_offline_since_ms.get(&(s.id.clone(),(*m).clone()))
                        .or_else(|| input.node_offline_since_ms.get(m.as_str()))
                        .is_some_and(|&since| input.now_ms.saturating_sub(since) >= spec.repair.offline_grace_ms)
                });
                if past_grace {
                    let live_fds: HashSet<&str> = live_perms.iter()
                        .filter_map(|m| spec.node(m).map(|n| n.failure_domain.as_str()))
                        .collect();
                    let best = spec.nodes.iter()
                        .filter(|n| !pl.permanent_members.iter().any(|m| m == &n.id))
                        .filter(|n| input.live_nodes.get(&n.id).is_some_and(|r| !r.maintenance))
                        .filter(|n| input.available_capacity.contains(&n.id) && !live_fds.contains(n.failure_domain.as_str()))
                        .min_by_key(|n| (node_load[&n.id.as_str()], n.id.as_str()));
                    if let Some(cand) = best {
                        if let Some(c) = node_load.get_mut(cand.id.as_str()) { *c += 1; }
                        actions.push(ManagedReconcileAction::AddTempLearner { ls_id: s.id.clone(), node_id: cand.id.clone() });
                        continue;
                    }
                }
            }

            // 3. When all permanent members are back online, healthy & caught up, retire any temp member.
            let all_temps: Vec<&String> = pl.eligible_temp_members.iter().chain(&pl.temp_members).collect();
            if offline_perms.is_empty() && !all_temps.is_empty() {
                let all_perms_caught_up = pl.permanent_members.iter().all(|m| is_caught_up(&s.id, m, leader_lsn));
                if all_perms_caught_up {
                    let temp_id = all_temps[0];
                    if cur_leader == temp_id {
                        if !planned_handoff && input.available_capacity.contains(&pl.preferred_primary) {
                            planned_handoff = true;
                            let target = pl.preferred_primary.clone();
                            actions.push(ManagedReconcileAction::StartHandoff {
                                ls_id: s.id.clone(),
                                from_node_id: cur_leader.clone(),
                                to_node_id: target,
                                reason: ManagedOpKind::RepairRemoveTemp,
                            });
                        }
                    } else {
                        actions.push(ManagedReconcileAction::RemoveTempMember { ls_id: s.id.clone(), node_id: temp_id.clone() });
                    }
                    continue;
                }
            }
        }

    }
    // A healthy stream must never crowd out a repair elsewhere in the cluster.
    if actions.is_empty() && spec.balance.enabled
        && let Some(migration) = balance::next_handoff(spec, input)
    {
        actions.push(migration);
    }
    actions
}

#[cfg(test)]
mod tests {
    use super::*;
    fn sample_json() -> &'static str {
        r#"{
          "schema_version": 1,
          "cluster_id": "prod",
          "default_cell": "ls-01",
          "storage_root": "file:///tmp/simpledb-prod",
          "nodes": [
            {"id": "dn-a", "origin": "http://dn-a:8080/", "failure_domain": "host-a"},
            {"id": "dn-b", "origin": "http://dn-b:8080", "failure_domain": "host-b"},
            {"id": "dn-c", "origin": "http://dn-c:8080", "failure_domain": "host-c"}
          ],
          "streams": [
            {"id": "ls-01", "members": ["dn-a", "dn-b"], "preferred_primary": "dn-a"},
            {"id": "ls-02", "members": ["dn-b", "dn-c"], "preferred_primary": "dn-b"},
            {"id": "ls-03", "members": ["dn-c", "dn-a"], "preferred_primary": "dn-c"}
          ],
          "ha": {"lease_ttl_ms": 3000, "preferred_wait_ms": 500},
          "repair": {"enabled": false, "offline_grace_ms": 60000},
          "balance": {"enabled": false, "stable_ms": 120000, "cooldown_ms": 600000}
        }"#
    }
    #[test]
    fn validates_and_normalizes_managed_cluster_spec_strictly() {
        let spec = ManagedClusterSpec::from_json_str(sample_json()).unwrap();
        assert_eq!(spec.wal_durability.mode, ManagedWalMode::EtcdPending);
        assert_eq!(spec.node("dn-a").unwrap().origin, "http://dn-a:8080");
        assert_eq!(derive_ls_url(&spec.node("dn-a").unwrap().origin, "ls-01"), "http://dn-a:8080/ls/ls-01");
        assert_eq!(spec.streams_for_node("dn-a").len(), 2);

        // Reject unknown field.
        assert!(ManagedClusterSpec::from_json_str(&sample_json().replace("\"prod\"", "\"prod\", \"extra\": 1")).is_err());
        // Reject same failure domain.
        assert!(ManagedClusterSpec::from_json_str(&sample_json().replace("\"host-b\"", "\"host-a\"")).is_err());
        assert!(ManagedClusterSpec::from_json_str(&sample_json().replace("host-b", " host-a ")).is_err());
        let mut incomplete = spec.clone();
        incomplete.streams.truncate(1);
        assert!(incomplete.validate_and_normalize().is_err());
        // Reject wildcard bind origin.
        assert!(ManagedClusterSpec::from_json_str(&sample_json().replace("http://dn-a:8080/", "http://0.0.0.0:8080")).is_err());
        // Reject embedded credentials in storage_root.
        assert!(ManagedClusterSpec::from_json_str(&sample_json().replace("file:///tmp/simpledb-prod", "s3://bucket/p?access_key_id=secret")).is_err());
        // Reject non-1000ms lease_ttl_ms.
        assert!(ManagedClusterSpec::from_json_str(&sample_json().replace("3000", "2500")).is_err());
        // Reject voter_pool with boot_fence=false.
        let mut vp = spec.clone();
        vp.wal_durability.mode = ManagedWalMode::VoterPool;
        vp.wal_durability.voter_pool = Some(ManagedVoterPoolSpec {
            endpoints: ["v1:7001".into(), "v2:7001".into(), "v3:7001".into()],
            require_disk_binding: true,
            boot_fence: false,
        });
        assert!(vp.validate_and_normalize().is_err());
        let mut changed = spec.clone();
        changed.nodes[0].origin = "http://replaced:8080".into();
        assert!(ManagedClusterSpec::validate_online_update(&spec, &changed).is_err());
        changed = spec.clone();
        changed.wal_durability.mode = ManagedWalMode::S3Sync;
        assert!(ManagedClusterSpec::validate_online_update(&spec, &changed).is_err());
        // Online update allows preferred_primary swap, rejects permanent member change.
        let mut upd = spec.clone();
        upd.streams[0].preferred_primary = "dn-b".into();
        ManagedClusterSpec::validate_online_update(&spec, &upd).unwrap();
        upd.streams[0].members.reverse();
        assert!(ManagedClusterSpec::validate_online_update(&spec, &upd).is_err());
        upd.streams[0].members = vec!["dn-a".into(), "dn-c".into()];
        assert!(ManagedClusterSpec::validate_online_update(&spec, &upd).is_err());
    }
    #[test]
    fn m2_plan_cluster_reconcile_auto_repair_and_balance_state_machine() {
        let mut spec = ManagedClusterSpec::from_json_str(sample_json()).unwrap();
        spec.repair.enabled = true;
        spec.balance.enabled = true;

        let mk_reg = |id: &str| ManagedNodeRegistration {
            node_id: id.into(), boot_id: format!("b-{id}"), origin: format!("http://{id}:8080"),
            spec_generation: 1, maintenance: false, updated_at_unix_ms: 1_000,
        };
        let mut input = ReconcileInput { now_ms: 100_000, ..Default::default() };
        for s in &spec.streams {
            input.placements.insert(s.id.clone(), ManagedPlacementRecord::from_stream(s, ManagedInitState::Ready));
        }
        // dn-a is offline since t=10_000 (> 60_000ms offline_grace_ms); dn-b & dn-c are live.
        input.live_nodes.insert("dn-b".into(), mk_reg("dn-b"));
        input.live_nodes.insert("dn-c".into(), mk_reg("dn-c"));
        input.available_capacity.extend(["dn-a".to_owned(),"dn-b".to_owned(),"dn-c".to_owned()]);
        input.node_offline_since_ms.insert("dn-a".into(), 10_000);
        input.leaders.insert("ls-01".into(), ("dn-b".into(), 50));
        input.leaders.insert("ls-02".into(), ("dn-b".into(), 50));
        input.leaders.insert("ls-03".into(), ("dn-c".into(), 50));

        // 1. Auto-repair adds temporary Learner for ls-01 on dn-c and ls-03 on dn-b.
        let mut unsafe_input = input.clone();
        unsafe_input.leaders.clear();
        assert!(plan_cluster_reconcile(&spec, &unsafe_input).is_empty());
        unsafe_input = input.clone();
        unsafe_input.available_capacity.clear();
        assert!(plan_cluster_reconcile(&spec,&unsafe_input).is_empty());
        let acts1 = plan_cluster_reconcile(&spec, &input);
        assert!(acts1.contains(&ManagedReconcileAction::AddTempLearner { ls_id: "ls-01".into(), node_id: "dn-c".into() }));
        assert!(acts1.contains(&ManagedReconcileAction::AddTempLearner { ls_id: "ls-03".into(), node_id: "dn-b".into() }));

        // 2. Once dn-c catches up on ls-01, promote Learner -> Eligible Standby.
        input.placements.get_mut("ls-01").unwrap().temp_members.push("dn-c".into());
        input.member_health.insert(("ls-01".into(), "dn-c".into()), (true, 48));
        assert!(!plan_cluster_reconcile(&spec,&input).iter().any(|a| matches!(a,ManagedReconcileAction::PromoteTempEligible {..})));
        input.member_health.insert(("ls-01".into(), "dn-c".into()), (true, 50));
        let acts2 = plan_cluster_reconcile(&spec, &input);
        assert!(acts2.contains(&ManagedReconcileAction::PromoteTempEligible { ls_id: "ls-01".into(), node_id: "dn-c".into() }));

        // 3. dn-a returns and catches up on ls-01; temp dn-c is currently leader -> handoff first!
        let pl1 = input.placements.get_mut("ls-01").unwrap();
        pl1.temp_members.clear();
        pl1.eligible_temp_members.push("dn-c".into());
        input.live_nodes.insert("dn-a".into(), mk_reg("dn-a"));
        input.node_offline_since_ms.remove("dn-a");
        input.node_online_since_ms.insert("dn-a".into(), 100_000);
        input.leaders.insert("ls-01".into(), ("dn-c".into(), 80));
        input.member_health.insert(("ls-01".into(), "dn-a".into()), (true, 80));
        input.member_health.insert(("ls-01".into(), "dn-b".into()), (true, 80));
        let acts3 = plan_cluster_reconcile(&spec, &input);
        assert!(acts3.contains(&ManagedReconcileAction::StartHandoff {
            ls_id: "ls-01".into(), from_node_id: "dn-c".into(), to_node_id: "dn-a".into(), reason: ManagedOpKind::RepairRemoveTemp
        }));

        // 4. After handoff back to dn-b, temp dn-c is removed; once dn-a is stable >= 120s, balance moves leader dn-b -> dn-a.
        input.leaders.insert("ls-01".into(), ("dn-b".into(), 90));
        input.member_health.insert(("ls-01".into(), "dn-a".into()), (true, 90));
        input.member_health.insert(("ls-01".into(), "dn-b".into()), (true, 90));
        let acts4 = plan_cluster_reconcile(&spec, &input);
        assert!(acts4.contains(&ManagedReconcileAction::RemoveTempMember { ls_id: "ls-01".into(), node_id: "dn-c".into() }));

        input.placements.get_mut("ls-01").unwrap().eligible_temp_members.clear();
        for id in ["dn-b", "dn-c"] {
            input.node_online_since_ms.insert(id.into(), 1_000);
        }
        input.member_health.insert(("ls-02".into(), "dn-c".into()), (true, 50));
        input.member_health.insert(("ls-03".into(), "dn-a".into()), (true, 50));
        // Not yet stable (< 120s) -> no balance handoff yet.
        input.now_ms = 150_000;
        assert!(plan_cluster_reconcile(&spec, &input).is_empty());
        // Stable >= 120s -> emit BalanceHandoff dn-b -> dn-a!
        input.now_ms = 230_000;
        let acts5 = plan_cluster_reconcile(&spec, &input);
        assert_eq!(acts5, vec![ManagedReconcileAction::StartHandoff {
            ls_id: "ls-01".into(), from_node_id: "dn-b".into(), to_node_id: "dn-a".into(), reason: ManagedOpKind::BalanceHandoff
        }]);
        // A missing sibling, a recent migration or insufficient target headroom prevents a move.
        let mut blocked = input.clone();
        blocked.member_health.remove(&("ls-03".into(), "dn-a".into()));
        assert!(plan_cluster_reconcile(&spec, &blocked).is_empty());
        blocked = input.clone();
        blocked.available_capacity.remove("dn-a");
        assert!(plan_cluster_reconcile(&spec, &blocked).is_empty());
        blocked = input.clone();
        blocked.placements.get_mut("ls-01").unwrap().last_migration_unix_ms = input.now_ms - 1;
        assert!(plan_cluster_reconcile(&spec, &blocked).is_empty());
        // All preferred roles are reversed but the current distribution is 1/1/1.
        // A move solely to satisfy preference would make the cluster less balanced.
        input.leaders.insert("ls-02".into(), ("dn-c".into(), 50));
        input.leaders.insert("ls-03".into(), ("dn-a".into(), 50));
        input.member_health.insert(("ls-02".into(), "dn-b".into()), (true, 50));
        input.member_health.insert(("ls-03".into(), "dn-c".into()), (true, 50));
        assert!(plan_cluster_reconcile(&spec, &input).is_empty());
    }
}
