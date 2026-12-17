//! Decoupled Dual-Plane S3 Disaster Recovery (DR) formats, state machine, and path conventions.
//!
//! All S3 objects in this layout are **immutable** and written exclusively with `If-None-Match: *`
//! (`put_if_not_exists`), avoiding single-key `If-Match` hotspots and maximizing compatibility
//! across S3, MinIO, GCS, OSS, Azure Blob, and LocalFs.
//!
//! Layout under the DR recovery root (`s3://bucket/prod-dr/`):
//! ```text
//! generations/<gen_20d>_restoring.json    Cluster generation claim (atomic via If-None-Match: *)
//! generations/<gen_20d>_ready.json        Verified restore baseline ready for cutover
//! generations/<gen_20d>_active.json       Active generation serving traffic
//! meta/log/<seq_20d>.json                 Chained control-plane metadata log (SHA-256 linked)
//! meta/snapshots/<seq_20d>.json           Self-contained control-plane snapshot + safe checkpoints
//! streams/<ls_id>/manifests/<id_20d>.json Per-LS authoritative manifest commit slot
//! streams/<ls_id>/commits/<seq_20d>.json  Per-LS authoritative WAL commit slot (1:1 or .wpack)
//! pins/<pin_id>.json                      Lightweight GC protection watermarks (zero-STW)
//! restores/<job_id>/<step>.json           Resumable restore audit records
//! ```
use crate::cluster::{ManagedClusterSpec, ManagedPlacementRecord};
use crate::config::ObjectStoreConfig;
use crate::{DbError, DbResult};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use uuid::Uuid;

pub const DR_FORMAT_VERSION: u32 = 1;

fn default_dr_checkpoint_secs() -> u64 { 60 }

/// Cluster-wide S3 Disaster Recovery operating mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DrMode {
    /// DR disabled (default for existing deployments).
    #[default]
    Off,
    /// Stage 1: Zero-STW asynchronous DR (per-LS archived commits + chained control-plane meta-log).
    Async,
    /// Stage 2: RPO=0 strict DR (per-LS synchronous S3 commit slots + sync meta-log + sync 2PC).
    Strict,
}

/// Declarative DR policy embedded in [`crate::cluster::ManagedClusterSpec`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManagedDrPolicy {
    #[serde(default)]
    pub mode: DrMode,
    /// Optional dedicated S3 recovery root URI (isolated IAM permissions / lifecycle policies).
    #[serde(default)]
    pub recovery_root: Option<String>,
    /// Background control-plane snapshot / safe-checkpoint interval in seconds.
    #[serde(default = "default_dr_checkpoint_secs")]
    pub checkpoint_interval_secs: u64,
}

impl Default for ManagedDrPolicy {
    fn default() -> Self {
        Self { mode: DrMode::Off, recovery_root: None, checkpoint_interval_secs: default_dr_checkpoint_secs() }
    }
}

/// Resolved per-LogStream DR runtime configuration attached to `StorageConfig` on Managed DataNodes.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DrRuntimeConfig {
    pub mode: DrMode,
    pub recovery_root: ObjectStoreConfig,
    pub ls_id: String,
    pub ls_uuid: Uuid,
    pub generation: u64,
}

/// Resolve the effective S3 DR recovery root URI/config for a managed cluster spec.
pub fn resolve_dr_root(spec: &ManagedClusterSpec) -> DbResult<ObjectStoreConfig> {
    let uri = match spec.dr.recovery_root.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        Some(u) => u.to_owned(),
        None => format!("{}/_smdb_dr", spec.storage_root.trim_end_matches('/')),
    };
    ObjectStoreConfig::from_uri(&uri).map_err(DbError::SemanticError)
}

/// Lifecycle state of a DR cluster generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DrGenerationState {
    Restoring,
    Ready,
    Active,
}

impl DrGenerationState {
    pub const fn file_suffix(self) -> &'static str {
        match self {
            Self::Restoring => "restoring",
            Self::Ready => "ready",
            Self::Active => "active",
        }
    }
}

/// Immutable generation transition record persisted under `generations/<gen_20d>_<state>.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DrGenerationRecord {
    pub format_version: u32,
    pub generation: u64,
    pub state: DrGenerationState,
    pub cluster_id: String,
    pub cluster_uuid: Uuid,
    pub data_root_digest: String,
    pub mode: DrMode,
    pub etcd_cluster_id: Option<u64>,
    pub namespace: String,
    pub streams: BTreeMap<String, Uuid>,
    pub job_id: Option<String>,
    pub source_generation: Option<u64>,
    pub source_meta_seq: u64,
    pub plan_digest: Option<String>,
    pub created_at_unix_ms: u64,
}

/// Control-plane metadata operations appended to `meta/log/<seq_20d>.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum DrMetaOp {
    ClusterInit {
        spec_json: Vec<u8>,
        cluster_uuid: Uuid,
        streams: BTreeMap<String, Uuid>,
    },
    SpecUpdated {
        persisted_spec_json: Vec<u8>,
    },
    PlacementUpdated {
        record: ManagedPlacementRecord,
    },
    TableUpserted {
        tenant: String,
        db: String,
        table: String,
        schema_version: u64,
        meta_json: Vec<u8>,
    },
    TableDeleted {
        tenant: String,
        db: String,
        table: String,
        schema_version: u64,
    },
    TableIdFloor {
        next_table_id: u32,
    },
    TsoWindowReserved {
        window_ms: u64,
    },
    GcSafePoint {
        safe_ts: u64,
    },
    ReplayBinding {
        domain: String,
        default_cell: String,
        sharded: bool,
    },
    SstRefDelta {
        ref_id: String,
        cell_id: String,
        added: bool,
    },
    StreamCheckpoint {
        ls_id: String,
        boundary: DrStreamBoundary,
    },
}

/// Immutable, SHA-256 hash-chained control-plane metadata log entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DrMetaLogEntry {
    pub format_version: u32,
    pub seq: u64,
    pub generation: u64,
    pub prev_digest: String,
    pub entry_digest: String,
    pub created_at_unix_ms: u64,
    pub op: DrMetaOp,
}

impl DrMetaLogEntry {
    /// Compute the deterministic SHA-256 digest over `(format_version, seq, generation, prev_digest, op)`.
    pub fn compute_digest(seq: u64, generation: u64, prev_digest: &str, op: &DrMetaOp) -> DbResult<String> {
        let payload = serde_json::to_vec(&(DR_FORMAT_VERSION, seq, generation, prev_digest, op))
            .map_err(|e| DbError::Internal(format!("dr meta digest encode: {e}")))?;
        Ok(hex::encode(Sha256::digest(&payload)))
    }

    /// Build a signed/chained entry linked to `prev_digest`.
    pub fn new(seq: u64, generation: u64, prev_digest: String, created_at_unix_ms: u64, op: DrMetaOp) -> DbResult<Self> {
        let entry_digest = Self::compute_digest(seq, generation, &prev_digest, &op)?;
        Ok(Self { format_version: DR_FORMAT_VERSION, seq, generation, prev_digest, entry_digest, created_at_unix_ms, op })
    }

    /// Verify internal digest integrity and predecessor hash link.
    pub fn verify(&self, expected_seq: u64, expected_prev_digest: &str) -> DbResult<()> {
        if self.format_version != DR_FORMAT_VERSION {
            return Err(DbError::Corruption(format!(
                "unsupported DR meta log format version {} at seq {}", self.format_version, self.seq
            )));
        }
        if self.seq != expected_seq {
            return Err(DbError::Corruption(format!(
                "DR meta log sequence gap: expected {expected_seq}, found {}", self.seq
            )));
        }
        if self.prev_digest != expected_prev_digest {
            return Err(DbError::Corruption(format!(
                "DR meta log hash chain broken at seq {}: expected prev {}, found {}",
                self.seq, expected_prev_digest, self.prev_digest
            )));
        }
        let actual = Self::compute_digest(self.seq, self.generation, &self.prev_digest, &self.op)?;
        if actual != self.entry_digest {
            return Err(DbError::Corruption(format!(
                "DR meta log digest mismatch at seq {}: expected {}, computed {actual}",
                self.seq, self.entry_digest
            )));
        }
        Ok(())
    }
}

/// Consistent replay boundary for a single LogStream recorded in snapshots/checkpoints.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct DrStreamBoundary {
    pub manifest_id: u64,
    pub wal_seq: u64,
    pub writer_epoch: u64,
    pub lease_term: u64,
    pub max_ts: u64,
}

/// Self-contained control-plane snapshot at `meta_seq` persisted under `meta/snapshots/<seq_20d>.json`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct DrMetaSnapshot {
    pub format_version: u32,
    pub generation: u64,
    pub meta_seq: u64,
    pub last_entry_digest: String,
    pub cluster_id: String,
    pub cluster_uuid: Uuid,
    pub streams: BTreeMap<String, Uuid>,
    pub persisted_spec_json: Option<Vec<u8>>,
    pub placements: BTreeMap<String, ManagedPlacementRecord>,
    /// Keyed by canonical `(tenant, db, table)` string -> serialized `GlobalTableMeta` JSON bytes.
    pub tables: BTreeMap<String, Vec<u8>>,
    pub schema_version: u64,
    pub next_table_id: u32,
    pub tso_window_ms: u64,
    pub gc_safe_ts: u64,
    pub replay_binding: Option<(String, String, bool)>,
    pub sst_refs: BTreeMap<String, BTreeSet<String>>,
    pub stream_checkpoints: BTreeMap<String, DrStreamBoundary>,
    pub safe_checkpoint_ts: u64,
    pub created_at_unix_ms: u64,
}

/// Per-LS authoritative manifest commit slot persisted under `streams/<ls_id>/manifests/<id_20d>.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DrStreamManifestRecord {
    pub format_version: u32,
    pub generation: u64,
    pub ls_id: String,
    pub ls_uuid: Uuid,
    pub manifest_id: u64,
    pub writer_epoch: u64,
    pub lease_term: u64,
    pub last_flushed_wal_seq: u64,
    pub last_flushed_ts: u64,
    pub object_path: String,
    pub content_digest: u64,
    pub prev_manifest_path: Option<String>,
    pub committed_at_unix_ms: u64,
}

/// Individual WAL entry inside a single-segment or packed `.wpack` commit slot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DrWalEntryRef {
    pub wal_seq: u64,
    pub writer_epoch: u64,
    pub max_ts: u64,
    pub commit_unix_ms: u64,
    pub object_path: String,
    pub content_digest: u64,
    pub is_fence_marker: bool,
}

/// Per-LS authoritative WAL commit slot persisted under `streams/<ls_id>/commits/<seq_end_20d>.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DrStreamCommitRecord {
    pub format_version: u32,
    pub generation: u64,
    pub ls_id: String,
    pub ls_uuid: Uuid,
    /// Inclusive contiguous WAL sequence range covered by this commit slot.
    pub wal_seq_start: u64,
    pub wal_seq_end: u64,
    pub writer_epoch: u64,
    pub lease_term: u64,
    pub max_ts: u64,
    pub entries: Vec<DrWalEntryRef>,
    pub committed_at_unix_ms: u64,
}

/// Per-LS GC protection watermark stored inside a [`DrPinRecord`].
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct DrStreamPin {
    pub min_manifest_id: u64,
    pub min_wal_seq: u64,
    #[serde(default)]
    pub protected_paths: Vec<String>,
}

/// Lightweight GC protection pin persisted under `pins/<pin_id>.json` (eliminates STW GC pause).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DrPinRecord {
    pub format_version: u32,
    pub pin_id: String,
    pub generation: u64,
    pub min_meta_seq: u64,
    pub created_at_unix_ms: u64,
    pub expires_at_unix_ms: Option<u64>,
    pub streams: BTreeMap<String, DrStreamPin>,
}

/// Resumable restore audit record persisted under `restores/<job_id>/<step>.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DrRestoreAuditRecord {
    pub format_version: u32,
    pub job_id: String,
    pub step: String,
    pub generation: u64,
    pub plan_digest: String,
    pub detail: String,
    pub created_at_unix_ms: u64,
}

/// Deterministic DR S3 path builders & parsers.
pub mod paths {
    use super::DrGenerationState;
    use crate::{DbError, DbResult};

    /// Validate a single path segment identifier (`job_id`, `step`, `pin_id`) against path traversal.
    pub fn validate_dr_id(kind: &str, val: &str) -> DbResult<()> {
        if val.is_empty()
            || val.len() > 128
            || val == "."
            || val == ".."
            || val.contains("..")
            || !val.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
        {
            return Err(DbError::SemanticError(format!(
                "invalid DR {kind} '{val}': must be 1..=128 ASCII [A-Za-z0-9._-] without '..'"
            )));
        }
        Ok(())
    }

    /// Validate a relative object path referenced inside a DR record stays strictly within `required_prefix`.
    pub fn validate_dr_object_path(required_prefix: &str, path: &str) -> DbResult<()> {
        if !path.starts_with(required_prefix)
            || path.len() <= required_prefix.len()
            || path.starts_with('/')
            || path.contains('\\')
            || path.contains('\0')
            || path.split('/').any(|seg| seg.is_empty() || seg == "." || seg == "..")
        {
            return Err(DbError::Corruption(format!(
                "unsafe DR object path '{path}' (must stay strictly under '{required_prefix}')"
            )));
        }
        Ok(())
    }

    pub fn generation_path(generation: u64, state: DrGenerationState) -> String {
        format!("generations/{generation:020}_{}.json", state.file_suffix())
    }

    pub fn parse_generation_path(path: &str) -> Option<(u64, DrGenerationState)> {
        let rest = path.strip_prefix("generations/")?.strip_suffix(".json")?;
        let (num, st) = rest.split_once('_')?;
        let g = num.parse::<u64>().ok()?;
        let state = match st {
            "restoring" => DrGenerationState::Restoring,
            "ready" => DrGenerationState::Ready,
            "active" => DrGenerationState::Active,
            _ => return None,
        };
        Some((g, state))
    }

    pub fn meta_log_path(seq: u64) -> String { format!("meta/log/{seq:020}.json") }

    pub fn parse_meta_log_seq(path: &str) -> Option<u64> {
        path.strip_prefix("meta/log/")?.strip_suffix(".json")?.parse::<u64>().ok()
    }

    pub fn meta_snapshot_path(seq: u64) -> String { format!("meta/snapshots/{seq:020}.json") }

    pub fn parse_meta_snapshot_seq(path: &str) -> Option<u64> {
        path.strip_prefix("meta/snapshots/")?.strip_suffix(".json")?.parse::<u64>().ok()
    }

    pub fn stream_manifest_prefix(ls_id: &str) -> String { format!("streams/{ls_id}/manifests/") }

    pub fn stream_manifest_path(ls_id: &str, manifest_id: u64) -> String {
        format!("streams/{ls_id}/manifests/{manifest_id:020}.json")
    }

    pub fn parse_stream_manifest_id(ls_id: &str, path: &str) -> Option<u64> {
        path.strip_prefix(&stream_manifest_prefix(ls_id))?.strip_suffix(".json")?.parse::<u64>().ok()
    }

    pub fn stream_commit_prefix(ls_id: &str) -> String { format!("streams/{ls_id}/commits/") }

    pub fn stream_commit_path(ls_id: &str, wal_seq_end: u64) -> String {
        format!("streams/{ls_id}/commits/{wal_seq_end:020}.json")
    }

    pub fn parse_stream_commit_seq(ls_id: &str, path: &str) -> Option<u64> {
        path.strip_prefix(&stream_commit_prefix(ls_id))?.strip_suffix(".json")?.parse::<u64>().ok()
    }

    pub fn pin_path(pin_id: &str) -> String { format!("pins/{pin_id}.json") }

    pub fn restore_step_path(job_id: &str, step: &str) -> String { format!("restores/{job_id}/{step}.json") }

    pub fn generation_binding_marker(generation: u64) -> String {
        format!("_smdb_binding_gen_{generation:020}.json")
    }
}

/// Apply a single [`DrMetaOp`] deterministically onto a [`DrMetaSnapshot`] state.
pub fn apply_meta_op(state: &mut DrMetaSnapshot, entry: &DrMetaLogEntry) -> DbResult<()> {
    if state.generation > 0 && entry.generation < state.generation {
        return Err(DbError::Corruption(format!(
            "DR meta log generation regression at seq {}: entry gen {} < state gen {}",
            entry.seq, entry.generation, state.generation
        )));
    }
    state.format_version = DR_FORMAT_VERSION;
    state.generation = entry.generation;
    state.meta_seq = entry.seq;
    state.last_entry_digest = entry.entry_digest.clone();
    match &entry.op {
        DrMetaOp::ClusterInit { spec_json, cluster_uuid, streams } => {
            state.persisted_spec_json = Some(spec_json.clone());
            state.cluster_uuid = *cluster_uuid;
            state.streams = streams.clone();
        }
        DrMetaOp::SpecUpdated { persisted_spec_json } => {
            state.persisted_spec_json = Some(persisted_spec_json.clone());
        }
        DrMetaOp::PlacementUpdated { record } => {
            state.placements.insert(record.ls_id.clone(), record.clone());
        }
        DrMetaOp::TableUpserted { tenant, db, table, schema_version, meta_json } => {
            let k = format!("{}\x1f{}\x1f{}", tenant.to_ascii_lowercase(), db.to_ascii_lowercase(), table.to_ascii_lowercase());
            state.tables.insert(k, meta_json.clone());
            state.schema_version = state.schema_version.max(*schema_version);
        }
        DrMetaOp::TableDeleted { tenant, db, table, schema_version } => {
            let k = format!("{}\x1f{}\x1f{}", tenant.to_ascii_lowercase(), db.to_ascii_lowercase(), table.to_ascii_lowercase());
            state.tables.remove(&k);
            state.schema_version = state.schema_version.max(*schema_version);
        }
        DrMetaOp::TableIdFloor { next_table_id } => {
            state.next_table_id = state.next_table_id.max(*next_table_id);
        }
        DrMetaOp::TsoWindowReserved { window_ms } => {
            state.tso_window_ms = state.tso_window_ms.max(*window_ms);
        }
        DrMetaOp::GcSafePoint { safe_ts } => {
            state.gc_safe_ts = state.gc_safe_ts.max(*safe_ts);
        }
        DrMetaOp::ReplayBinding { domain, default_cell, sharded } => {
            state.replay_binding = Some((domain.clone(), default_cell.clone(), *sharded));
        }
        DrMetaOp::SstRefDelta { ref_id, cell_id, added } => {
            if *added {
                state.sst_refs.entry(ref_id.clone()).or_default().insert(cell_id.clone());
            } else if let Some(set) = state.sst_refs.get_mut(ref_id) {
                set.remove(cell_id);
                if set.is_empty() { state.sst_refs.remove(ref_id); }
            }
        }
        DrMetaOp::StreamCheckpoint { ls_id, boundary } => {
            state.stream_checkpoints.insert(ls_id.clone(), boundary.clone());
            if !state.streams.is_empty() && state.streams.keys().all(|k| state.stream_checkpoints.contains_key(k)) {
                state.safe_checkpoint_ts = state.stream_checkpoints.values().map(|b| b.max_ts).min().unwrap_or(0);
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dr_meta_log_hash_chain_detects_tampering_and_gaps() {
        let e1 = DrMetaLogEntry::new(1, 1, String::new(), 1000, DrMetaOp::TsoWindowReserved { window_ms: 5000 }).unwrap();
        let e2 = DrMetaLogEntry::new(2, 1, e1.entry_digest.clone(), 1001, DrMetaOp::TableIdFloor { next_table_id: 42 }).unwrap();
        e1.verify(1, "").unwrap();
        e2.verify(2, &e1.entry_digest).unwrap();

        // Sequence gap must fail
        assert!(e2.verify(3, &e1.entry_digest).is_err());
        // Broken hash link must fail
        assert!(e2.verify(2, "deadbeef").is_err());
        // Tampered payload must fail
        let mut bad = e2.clone();
        bad.op = DrMetaOp::TableIdFloor { next_table_id: 99 };
        assert!(bad.verify(2, &e1.entry_digest).is_err());

        // Path roundtrip checks
        assert_eq!(paths::parse_generation_path(&paths::generation_path(7, DrGenerationState::Restoring)), Some((7, DrGenerationState::Restoring)));
        assert_eq!(paths::parse_meta_log_seq(&paths::meta_log_path(42)), Some(42));
        assert_eq!(paths::parse_stream_commit_seq("ls-0", &paths::stream_commit_path("ls-0", 123)), Some(123));
    }
}
