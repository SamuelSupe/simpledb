//! Control-plane S3 DR Meta-Log, Generation State Machine, and Full-Cluster Recovery Engine.
use crate::global_catalog::{
    EtcdGlobalCatalog, GlobalGcSafePoint, GlobalTableMeta, S3SstRefEntry, build_restored_binding_json,
    build_stream_marker_json, enc_seg, route_from_meta,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use simpledb_common::cluster::{ManagedClusterSpec, ManagedInitState, ManagedPlacementRecord, PersistedClusterSpec, STORAGE_MARKER};
use simpledb_common::config::{EtcdConfig, ObjectStoreConfig};
use simpledb_common::dr::{
    DR_FORMAT_VERSION, DrGenerationRecord, DrGenerationState, DrMetaLogEntry, DrMetaOp,
    DrMetaSnapshot, DrMode, DrPinRecord, DrRestoreAuditRecord, DrStreamBoundary, apply_meta_op,
    paths,
};
use simpledb_common::{DbError, DbResult, dec_json, enc_json, now_unix_ms};
use simpledb_storage::dr::{DrPinGuard, DrStreamRestoreReport, VerifiedDrStream, verify_dr_stream};
use simpledb_storage::store::ConditionalPutError;
use simpledb_storage::ObjectStoreClient;
use std::collections::BTreeMap;
use std::sync::Arc;
use tokio::sync::Mutex;
use uuid::Uuid;

fn sto(m: impl std::fmt::Display) -> DbError { DbError::Storage(m.to_string()) }
fn cor(m: impl std::fmt::Display) -> DbError { DbError::Corruption(m.to_string()) }

fn derive_stream_data_cfg(data_root: &str, ls_id: &str) -> DbResult<ObjectStoreConfig> {
    let joined = format!("{}/{}", data_root.trim_end_matches('/'), ls_id.trim_matches('/'));
    ObjectStoreConfig::from_uri(&joined).map_err(DbError::SemanticError)
}

/// Append-only S3 control-plane metadata store using exclusively `If-None-Match: *`.
pub struct DrMetaStore {
    pub dr_store: ObjectStoreClient,
    pub mode: DrMode,
    /// Cached `(last_seq, last_entry_digest, max_seen_generation)`.
    tail: Mutex<(u64, String, u64)>,
}

impl DrMetaStore {
    pub fn new(dr_store: ObjectStoreClient, mode: DrMode) -> Arc<Self> {
        Arc::new(Self { dr_store, mode, tail: Mutex::new((0, String::new(), 0)) })
    }

    pub fn is_strict(&self) -> bool { self.mode == DrMode::Strict }

    /// Atomically initialize generation 1 (`ACTIVE`) and append the genesis `ClusterInit` entry.
    pub async fn init_generation_1(
        &self,
        spec: &ManagedClusterSpec,
        cluster_uuid: Uuid,
        etcd_cluster_id: Option<u64>,
        namespace: &str,
        streams: BTreeMap<String, Uuid>,
    ) -> DbResult<DrGenerationRecord> {
        let cfg = ObjectStoreConfig::from_uri(&spec.storage_root).map_err(DbError::SemanticError)?;
        let key = cfg.canonical_root_key().ok_or_else(|| sto("no canonical root key"))?;
        let data_root_digest = hex::encode(Sha256::digest(key));
        let rec = DrGenerationRecord {
            format_version: DR_FORMAT_VERSION,
            generation: 1,
            state: DrGenerationState::Active,
            cluster_id: spec.cluster_id.clone(),
            cluster_uuid,
            data_root_digest,
            mode: self.mode,
            etcd_cluster_id,
            namespace: namespace.to_owned(),
            streams: streams.clone(),
            job_id: None,
            source_generation: None,
            source_meta_seq: 0,
            plan_digest: None,
            created_at_unix_ms: now_unix_ms(),
        };
        let path = paths::generation_path(1, DrGenerationState::Active);
        match self.dr_store.put_if_not_exists(&path, enc_json(&rec)?).await {
            Ok(()) => {}
            Err(ConditionalPutError::AlreadyExists) => {
                let raw = self.dr_store.get(&path).await?.ok_or_else(|| cor("missing existing generation 1"))?;
                let ex: DrGenerationRecord = dec_json(&raw)?;
                if ex.cluster_uuid != cluster_uuid || ex.cluster_id != spec.cluster_id {
                    return Err(sto("DR recovery root already belongs to a different cluster"));
                }
                return Ok(ex);
            }
            Err(ConditionalPutError::Other(e)) => return Err(e),
        }
        let persisted = PersistedClusterSpec {
            spec: spec.clone(),
            generation: 1,
            digest: spec.canonical_digest(),
            updated_at_unix_ms: now_unix_ms(),
        };
        let spec_json = serde_json::to_vec(&persisted).map_err(|e| DbError::Internal(e.to_string()))?;
        let _ = self.append_meta_op(1, DrMetaOp::ClusterInit { spec_json, cluster_uuid, streams }).await?;
        Ok(rec)
    }

    /// Return the highest generation and its highest lifecycle state (`Restoring < Ready < Active`).
    pub async fn latest_generation(&self) -> DbResult<Option<DrGenerationRecord>> {
        let keys = self.dr_store.list_prefix("generations/").await?;
        let mut best: Option<(u64, DrGenerationState, String)> = None;
        for k in keys {
            if let Some((g, st)) = paths::parse_generation_path(&k)
                && best.as_ref().is_none_or(|(bg, bst, _)| (g, st) > (*bg, *bst))
            {
                best = Some((g, st, k));
            }
        }
        let Some((_, _, path)) = best else { return Ok(None); };
        let raw = self.dr_store.get(&path).await?.ok_or_else(|| cor(format!("missing generation file {path}")))?;
        Ok(Some(dec_json(&raw)?))
    }

    /// Atomically claim `generation + 1` in `RESTORING` state via `If-None-Match: *`.
    /// A competing restore job with a different `job_id` is deterministically rejected.
    #[allow(clippy::too_many_arguments)]
    pub async fn freeze_for_restore(
        &self,
        source: &DrGenerationRecord,
        job_id: &str,
        target_etcd_id: u64,
        target_namespace: &str,
        source_meta_seq: u64,
        plan_digest: &str,
    ) -> DbResult<DrGenerationRecord> {
        paths::validate_dr_id("job_id", job_id)?;
        let next_gen = source.generation.checked_add(1).ok_or_else(|| cor("DR generation overflow"))?;
        let rec = DrGenerationRecord {
            format_version: DR_FORMAT_VERSION,
            generation: next_gen,
            state: DrGenerationState::Restoring,
            cluster_id: source.cluster_id.clone(),
            cluster_uuid: source.cluster_uuid,
            data_root_digest: source.data_root_digest.clone(),
            mode: source.mode,
            etcd_cluster_id: Some(target_etcd_id),
            namespace: target_namespace.to_owned(),
            streams: source.streams.clone(),
            job_id: Some(job_id.to_owned()),
            source_generation: Some(source.generation),
            source_meta_seq,
            plan_digest: Some(plan_digest.to_owned()),
            created_at_unix_ms: now_unix_ms(),
        };
        let path = paths::generation_path(next_gen, DrGenerationState::Restoring);
        match self.dr_store.put_if_not_exists(&path, enc_json(&rec)?).await {
            Ok(()) => Ok(rec),
            Err(ConditionalPutError::AlreadyExists) => {
                let raw = self.dr_store.get(&path).await?.ok_or_else(|| cor("missing conflicting restore record"))?;
                let ex: DrGenerationRecord = dec_json(&raw)?;
                if ex.job_id.as_deref() == Some(job_id) && ex.etcd_cluster_id == Some(target_etcd_id) {
                    return Ok(ex);
                }
                Err(DbError::WriteConflict(format!(
                    "generation {next_gen} restore already claimed by job {:?}", ex.job_id
                )))
            }
            Err(ConditionalPutError::Other(e)) => Err(e),
        }
    }

    pub async fn transition_generation(
        &self,
        base: &DrGenerationRecord,
        next_state: DrGenerationState,
    ) -> DbResult<DrGenerationRecord> {
        let mut next = base.clone();
        next.state = next_state;
        next.created_at_unix_ms = now_unix_ms();
        let path = paths::generation_path(next.generation, next_state);
        match self.dr_store.put_if_not_exists(&path, enc_json(&next)?).await {
            Ok(()) => Ok(next),
            Err(ConditionalPutError::AlreadyExists) => {
                let raw = self.dr_store.get(&path).await?.ok_or_else(|| cor(format!("missing {path}")))?;
                let ex: DrGenerationRecord = dec_json(&raw)?;
                if ex.job_id == next.job_id && ex.etcd_cluster_id == next.etcd_cluster_id {
                    return Ok(ex);
                }
                Err(DbError::WriteConflict(format!("generation {} {:?} already claimed by {:?}", next.generation, next_state, ex.job_id)))
            }
            Err(ConditionalPutError::Other(e)) => Err(e),
        }
    }

    /// Synchronize cached meta-log tail from S3 `meta/log/` in O(N) without sorting.
    async fn refresh_tail(&self) -> DbResult<(u64, String, u64)> {
        let max_gen = self.latest_generation().await?.map_or(0, |g| g.generation);
        let last_seq = self
            .dr_store
            .list_prefix("meta/log/")
            .await?
            .into_iter()
            .filter_map(|p| paths::parse_meta_log_seq(&p))
            .max();
        let Some(last_seq) = last_seq else {
            return Ok((0, String::new(), max_gen));
        };
        let raw = self.dr_store.get(&paths::meta_log_path(last_seq)).await?
            .ok_or_else(|| cor(format!("missing meta/log tail at seq {last_seq}")))?;
        let entry: DrMetaLogEntry = dec_json(&raw)?;
        Ok((entry.seq, entry.entry_digest, max_gen.max(entry.generation)))
    }

    /// Append one hash-chained control-plane metadata operation using `If-None-Match: *`.
    /// Rejects zombie writes whose `generation` is behind the latest claimed generation.
    pub async fn append_meta_op(&self, generation: u64, op: DrMetaOp) -> DbResult<DrMetaLogEntry> {
        let mut guard = self.tail.lock().await;
        if guard.0 == 0 || generation < guard.2 {
            *guard = self.refresh_tail().await?;
        }
        for _ in 0..16 {
            if guard.2 > generation {
                return Err(DbError::WriterFenced);
            }
            // O(1) HEAD check fences warm-cached zombie writers immediately once `generation + 1` is frozen!
            if let Some(next_g) = generation.checked_add(1)
                && self.dr_store.exists(&paths::generation_path(next_g, DrGenerationState::Restoring)).await?
            {
                guard.2 = guard.2.max(next_g);
                return Err(DbError::WriterFenced);
            }
            let next_seq = guard.0.checked_add(1).ok_or_else(|| cor("meta log seq overflow"))?;
            let entry = DrMetaLogEntry::new(next_seq, generation, guard.1.clone(), now_unix_ms(), op.clone())?;
            let path = paths::meta_log_path(next_seq);
            match self.dr_store.put_if_not_exists(&path, enc_json(&entry)?).await {
                Ok(()) => {
                    *guard = (entry.seq, entry.entry_digest.clone(), guard.2.max(generation));
                    return Ok(entry);
                }
                Err(ConditionalPutError::AlreadyExists) => {
                    *guard = self.refresh_tail().await?;
                    continue;
                }
                Err(ConditionalPutError::Other(e)) => return Err(e),
            }
        }
        Err(DbError::ServerBusy("DR meta/log CAS contention exceeded retries".into()))
    }

    pub async fn publish_meta_snapshot(&self, snap: &DrMetaSnapshot) -> DbResult<()> {
        let path = paths::meta_snapshot_path(snap.meta_seq);
        match self.dr_store.put_if_not_exists(&path, enc_json(snap)?).await {
            Ok(()) | Err(ConditionalPutError::AlreadyExists) => Ok(()),
            Err(ConditionalPutError::Other(e)) => Err(e),
        }
    }

    pub async fn publish_pin(&self, pin: &DrPinRecord) -> DbResult<()> {
        DrPinGuard::publish_pin(&self.dr_store, pin).await
    }

    /// Load the latest control-plane snapshot (`<= up_to_seq`) and replay every subsequent
    /// `meta/log/<seq>` with concurrent prefetch + strict sequential SHA-256 hash-chain verification!
    pub async fn load_and_verify_meta_state(&self, up_to_seq: Option<u64>) -> DbResult<DrMetaSnapshot> {
        let best_snap = self
            .dr_store
            .list_prefix("meta/snapshots/")
            .await?
            .into_iter()
            .filter_map(|p| paths::parse_meta_snapshot_seq(&p))
            .filter(|&s| up_to_seq.is_none_or(|cap| s <= cap))
            .max();

        let (mut state, mut expected_seq, mut prev_digest) = if let Some(sseq) = best_snap {
            let raw = self.dr_store.get(&paths::meta_snapshot_path(sseq)).await?
                .ok_or_else(|| cor(format!("missing meta snapshot at seq {sseq}")))?;
            let snap: DrMetaSnapshot = dec_json(&raw)?;
            if snap.format_version != DR_FORMAT_VERSION || snap.meta_seq != sseq {
                return Err(cor(format!("invalid DR meta snapshot header at seq {sseq}")));
            }
            let d = snap.last_entry_digest.clone();
            (snap, sseq + 1, d)
        } else {
            (DrMetaSnapshot { format_version: DR_FORMAT_VERSION, ..Default::default() }, 1, String::new())
        };

        let mut log_seqs: Vec<u64> = self
            .dr_store
            .list_prefix("meta/log/")
            .await?
            .into_iter()
            .filter_map(|p| paths::parse_meta_log_seq(&p))
            .filter(|&s| s >= expected_seq && up_to_seq.is_none_or(|cap| s <= cap))
            .collect();
        log_seqs.sort_unstable();

        // Prefetch up to 32 entries concurrently per batch, then verify SHA-256 chain in strict order.
        for chunk in log_seqs.chunks(32) {
            let mut js = tokio::task::JoinSet::new();
            for &seq in chunk {
                let st = self.dr_store.clone();
                js.spawn(async move {
                    let raw = st.get(&paths::meta_log_path(seq)).await?
                        .ok_or_else(|| cor(format!("missing DR meta log entry at seq {seq}")))?;
                    let entry: DrMetaLogEntry = dec_json(&raw)?;
                    Ok::<_, DbError>((seq, entry))
                });
            }
            let mut batch: Vec<(u64, DrMetaLogEntry)> = Vec::with_capacity(chunk.len());
            while let Some(res) = js.join_next().await {
                batch.push(res.map_err(|e| DbError::Internal(format!("dr meta prefetch join: {e}")))??);
            }
            batch.sort_unstable_by_key(|(seq, _)| *seq);
            for (seq, entry) in batch {
                entry.verify(expected_seq, &prev_digest)?;
                prev_digest = entry.entry_digest.clone();
                apply_meta_op(&mut state, &entry)?;
                expected_seq = seq.saturating_add(1);
            }
        }
        if let Some(cap) = up_to_seq && state.meta_seq < cap {
            return Err(cor(format!("DR meta log truncated: expected seq {cap}, reached {}", state.meta_seq)));
        }
        Ok(state)
    }

    pub async fn record_restore_step(
        &self,
        job_id: &str,
        step: &str,
        generation: u64,
        plan_digest: &str,
        detail: impl Into<String>,
    ) -> DbResult<()> {
        paths::validate_dr_id("job_id", job_id)?;
        paths::validate_dr_id("step", step)?;
        let rec = DrRestoreAuditRecord {
            format_version: DR_FORMAT_VERSION,
            job_id: job_id.to_owned(),
            step: step.to_owned(),
            generation,
            plan_digest: plan_digest.to_owned(),
            detail: detail.into(),
            created_at_unix_ms: now_unix_ms(),
        };
        let path = paths::restore_step_path(job_id, step);
        match self.dr_store.put_if_not_exists(&path, enc_json(&rec)?).await {
            Ok(()) | Err(ConditionalPutError::AlreadyExists) => Ok(()),
            Err(ConditionalPutError::Other(e)) => Err(e),
        }
    }

    pub async fn load_restore_steps(&self, job_id: &str) -> DbResult<BTreeMap<String, DrRestoreAuditRecord>> {
        paths::validate_dr_id("job_id", job_id)?;
        let pfx = format!("restores/{job_id}/");
        let mut out = BTreeMap::new();
        for key in self.dr_store.list_prefix(&pfx).await? {
            if let Some(raw) = self.dr_store.get(&key).await?
                && let Ok(rec) = dec_json::<DrRestoreAuditRecord>(&raw)
            {
                out.insert(rec.step.clone(), rec);
            }
        }
        Ok(out)
    }
}

/// Summary returned by `simpledb cluster recovery status`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DrStatusReport {
    pub cluster_id: String,
    pub cluster_uuid: Uuid,
    pub generation: u64,
    pub state: DrGenerationState,
    pub mode: DrMode,
    pub meta_seq: u64,
    pub table_count: usize,
    pub schema_version: u64,
    pub next_table_id: u32,
    pub tso_window_ms: u64,
    pub safe_checkpoint_ts: u64,
    pub streams: BTreeMap<String, DrStreamBoundary>,
}

/// Summary returned by `simpledb cluster recovery verify`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DrVerifyStreamSummary {
    pub ls_id: String,
    pub manifest_id: u64,
    pub latest_wal_seq: u64,
    pub writer_epoch: u64,
    pub lease_term: u64,
    pub max_ts: u64,
    pub verified_sst_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DrVerifyReport {
    pub cluster_id: String,
    pub cluster_uuid: Uuid,
    pub generation: u64,
    pub mode: DrMode,
    pub meta_seq: u64,
    pub table_count: usize,
    pub tso_window_ms: u64,
    pub safe_checkpoint_ts: u64,
    pub streams: BTreeMap<String, DrVerifyStreamSummary>,
    pub ok: bool,
}

/// Deterministic recovery plan produced by `simpledb cluster recovery plan`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DrRecoveryPlan {
    pub plan_digest: String,
    pub cluster_id: String,
    pub cluster_uuid: Uuid,
    pub source_generation: u64,
    pub target_generation: u64,
    pub mode: DrMode,
    pub meta_seq: u64,
    pub target_etcd_cluster_id: u64,
    pub target_namespace: String,
    pub target_etcd_empty: bool,
    pub next_tso_window_ms: u64,
    pub streams: BTreeMap<String, DrVerifyStreamSummary>,
}

/// Summary returned by `simpledb cluster recovery restore` / `resume`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DrRestoreReport {
    pub job_id: String,
    pub plan_digest: String,
    pub cluster_id: String,
    pub cluster_uuid: Uuid,
    pub source_generation: u64,
    pub restored_generation: u64,
    pub state: DrGenerationState,
    pub target_etcd_cluster_id: u64,
    pub target_namespace: String,
    pub tables_restored: usize,
    pub next_tso_window_ms: u64,
    pub streams: BTreeMap<String, DrStreamRestoreReport>,
}

/// High-level cluster DR verification, planning, and etcd reconstruction engine.
pub struct DrRecoveryEngine;

fn summarize_streams(verified: &BTreeMap<String, VerifiedDrStream>) -> BTreeMap<String, DrVerifyStreamSummary> {
    verified.iter().map(|(id, v)| (id.clone(), DrVerifyStreamSummary {
        ls_id: id.clone(),
        manifest_id: v.head_manifest_record.manifest_id,
        latest_wal_seq: v.latest_wal_seq,
        writer_epoch: v.max_writer_epoch,
        lease_term: v.max_lease_term,
        max_ts: v.max_ts,
        verified_sst_count: v.verified_sst_count,
    })).collect()
}

fn compute_plan_digest(
    cur: &DrGenerationRecord,
    source_gen: u64,
    meta_seq: u64,
    target_etcd_id: u64,
    target_prefix: &str,
    streams: &BTreeMap<String, DrVerifyStreamSummary>,
) -> DbResult<String> {
    let raw = serde_json::to_vec(&(
        &cur.cluster_id, cur.cluster_uuid, source_gen, meta_seq, target_etcd_id, target_prefix, streams,
    )).map_err(|e| DbError::Internal(e.to_string()))?;
    Ok(hex::encode(Sha256::digest(&raw)))
}

fn compute_next_tso_window_ms(state: &DrMetaSnapshot, verified: &BTreeMap<String, VerifiedDrStream>) -> u64 {
    let max_stream_ts_ms = verified.values().map(|v| v.max_ts >> 18).max().unwrap_or(0);
    state.tso_window_ms.max(max_stream_ts_ms).max(now_unix_ms()).saturating_add(3_000)
}

impl DrRecoveryEngine {
    pub async fn status(dr_store: ObjectStoreClient) -> DbResult<DrStatusReport> {
        let meta = DrMetaStore::new(dr_store, DrMode::Async);
        let cur = meta.latest_generation().await?.ok_or_else(|| sto("no DR generation found at recovery root"))?;
        let state = meta.load_and_verify_meta_state(None).await?;
        Ok(DrStatusReport {
            cluster_id: cur.cluster_id, cluster_uuid: cur.cluster_uuid, generation: cur.generation,
            state: cur.state, mode: cur.mode, meta_seq: state.meta_seq, table_count: state.tables.len(),
            schema_version: state.schema_version, next_table_id: state.next_table_id,
            tso_window_ms: state.tso_window_ms, safe_checkpoint_ts: state.safe_checkpoint_ts,
            streams: state.stream_checkpoints,
        })
    }

    pub async fn verify_all(
        dr_store: ObjectStoreClient,
        data_root_uri: &str,
        full_verify: bool,
    ) -> DbResult<(DrGenerationRecord, DrMetaSnapshot, BTreeMap<String, VerifiedDrStream>)> {
        let meta = DrMetaStore::new(dr_store.clone(), DrMode::Async);
        let cur = meta.latest_generation().await?.ok_or_else(|| sto("no DR generation found at recovery root"))?;
        let state = meta.load_and_verify_meta_state(None).await?;
        let stream_map = &state.streams;
        if state.persisted_spec_json.is_none() || state.cluster_uuid != cur.cluster_uuid
            || stream_map.is_empty() || *stream_map != cur.streams
        {
            return Err(cor("missing or inconsistent DR cluster metadata"));
        }
        // Earlier archives could contain allocated table IDs but neither the
        // distributed catalog nor its binding. Do not report an empty restore.
        if state.replay_binding.is_none() && (state.next_table_id > 0 || !state.tables.is_empty()) {
            return Err(cor("distributed DR catalog is missing its replay binding"));
        }
        // Verify ALL LogStreams concurrently across worker threads!
        let mut js = tokio::task::JoinSet::new();
        for (ls_id, &ls_uuid) in stream_map {
            let ls_cfg = derive_stream_data_cfg(data_root_uri, ls_id)?;
            let ls_store = ObjectStoreClient::new(&ls_cfg)?;
            let bound = (cur.mode == DrMode::Async)
                .then(|| state.stream_checkpoints.get(ls_id).cloned())
                .flatten()
                .filter(|b| b.wal_seq > 0 || b.manifest_id > 0);
            let dr = dr_store.clone();
            let id = ls_id.clone();
            js.spawn(async move {
                let vs = verify_dr_stream(&dr, &ls_store, &id, ls_uuid, bound.as_ref(), full_verify).await?;
                Ok::<_, DbError>((id, vs))
            });
        }
        let mut verified = BTreeMap::new();
        while let Some(res) = js.join_next().await {
            let (id, vs) = res.map_err(|e| DbError::Internal(format!("dr verify join: {e}")))??;
            verified.insert(id, vs);
        }
        Ok((cur, state, verified))
    }

    pub async fn verify(
        dr_store: ObjectStoreClient,
        data_root_uri: &str,
        full_verify: bool,
    ) -> DbResult<DrVerifyReport> {
        let (cur, state, verified) = Self::verify_all(dr_store, data_root_uri, full_verify).await?;
        Ok(DrVerifyReport {
            cluster_id: cur.cluster_id, cluster_uuid: cur.cluster_uuid, generation: cur.generation,
            mode: cur.mode, meta_seq: state.meta_seq, table_count: state.tables.len(),
            tso_window_ms: state.tso_window_ms, safe_checkpoint_ts: state.safe_checkpoint_ts,
            streams: summarize_streams(&verified), ok: true,
        })
    }

    pub async fn plan(
        dr_store: ObjectStoreClient,
        data_root_uri: &str,
        target_etcd: &EtcdConfig,
    ) -> DbResult<DrRecoveryPlan> {
        let (cur, state, verified) = Self::verify_all(dr_store, data_root_uri, true).await?;
        let mut cli = simpledb_storage::coord::etcd::connect_etcd(target_etcd).await?;
        let ns = format!("{}/", target_etcd.prefix.trim_end_matches('/'));
        let resp = cli.get(ns.as_str(), Some(etcd_client::GetOptions::new().with_prefix().with_keys_only().with_limit(1)))
            .await
            .map_err(|e| sto(format!("target etcd check: {e}")))?;
        let target_etcd_id = resp.header().ok_or_else(|| sto("missing etcd header"))?.cluster_id();
        let streams = summarize_streams(&verified);
        let plan_digest = compute_plan_digest(&cur, cur.generation, state.meta_seq, target_etcd_id, &target_etcd.prefix, &streams)?;
        Ok(DrRecoveryPlan {
            plan_digest, cluster_id: cur.cluster_id, cluster_uuid: cur.cluster_uuid,
            source_generation: cur.generation, target_generation: cur.generation.saturating_add(1),
            mode: cur.mode, meta_seq: state.meta_seq, target_etcd_cluster_id: target_etcd_id,
            target_namespace: target_etcd.prefix.trim_end_matches('/').to_owned(),
            target_etcd_empty: resp.kvs().is_empty(),
            next_tso_window_ms: compute_next_tso_window_ms(&state, &verified),
            streams,
        })
    }

    /// Execute (or resume) a full-cluster restore from S3 into a fresh etcd cluster.
    #[allow(clippy::too_many_arguments)]
    pub async fn restore(
        dr_store: ObjectStoreClient,
        data_root_uri: &str,
        target_etcd: &EtcdConfig,
        job_id: &str,
        expected_plan_digest: Option<&str>,
        force: bool,
        activate: bool,
    ) -> DbResult<DrRestoreReport> {
        paths::validate_dr_id("job_id", job_id)?;
        let meta_store = DrMetaStore::new(dr_store.clone(), DrMode::Async);
        let (cur, state, mut verified) = Self::verify_all(dr_store.clone(), data_root_uri, true).await?;
        for stream in verified.values_mut() {
            stream.prepare_restore(&dr_store, cur.mode).await?;
        }
        let mut ps: PersistedClusterSpec = dec_json(state.persisted_spec_json.as_deref()
            .ok_or_else(|| cor("DR metadata missing managed cluster spec"))?)?;
        if ps.spec.streams.len() != verified.len() || ps.spec.streams.iter().any(|s| !verified.contains_key(&s.id)) {
            return Err(cor("DR specification does not match verified streams"));
        }
        let replay = state.replay_binding.as_ref().map(|(domain, bootstrap, sharded)| {
            // Bootstrap::bind persists the same domain in the default stream's WAL.
            let (identity, cell, _): (String, String, String) = dec_json(domain.as_bytes())?;
            if cell != ps.spec.default_cell || identity.is_empty() || bootstrap.is_empty() {
                return Err(cor("invalid DR replay binding"));
            }
            Ok((identity, domain, bootstrap, sharded))
        }).transpose()?;

        let mut cli = simpledb_storage::coord::etcd::connect_etcd(target_etcd).await?;
        let ns_prefix = target_etcd.prefix.trim_end_matches('/').to_owned();
        let probe = cli.get(format!("{ns_prefix}/"), Some(etcd_client::GetOptions::new().with_prefix().with_keys_only().with_limit(1)))
            .await
            .map_err(|e| sto(format!("target etcd probe: {e}")))?;
        let target_etcd_id = probe.header().ok_or_else(|| sto("missing target etcd header"))?.cluster_id();
        let same_job = cur.state == DrGenerationState::Restoring
            && cur.job_id.as_deref() == Some(job_id)
            && cur.etcd_cluster_id == Some(target_etcd_id);
        if !force && !probe.kvs().is_empty() && !same_job {
            return Err(sto(format!("target etcd namespace '{ns_prefix}' is not empty (pass --force or resume matching job)")));
        }

        let streams_summary = summarize_streams(&verified);
        let source_gen_for_digest = if same_job {
            cur.source_generation.unwrap_or(cur.generation.saturating_sub(1))
        } else {
            cur.generation
        };
        let plan_digest = compute_plan_digest(&cur, source_gen_for_digest, state.meta_seq, target_etcd_id, &target_etcd.prefix, &streams_summary)?;
        if let Some(exp) = expected_plan_digest && exp != plan_digest {
            return Err(DbError::WriteConflict(format!(
                "DR plan digest mismatch (source changed since plan): expected {exp}, actual {plan_digest}"
            )));
        }

        // Step 1: Atomically freeze source & claim next generation via If-None-Match: *
        let restoring_gen = if same_job {
            cur.clone()
        } else if cur.state == DrGenerationState::Restoring {
            return Err(DbError::WriteConflict(format!(
                "cluster is already being restored by another job {:?}", cur.job_id
            )));
        } else {
            meta_store.freeze_for_restore(&cur, job_id, target_etcd_id, &ns_prefix, state.meta_seq, &plan_digest).await?
        };
        let new_gen = restoring_gen.generation;
        meta_store.record_restore_step(job_id, "01_frozen", new_gen, &plan_digest, "generation claimed").await?;

        // Step 2: Rebind storage markers for the new generation (never mutates legacy root marker!)
        let data_cfg = ObjectStoreConfig::from_uri(data_root_uri).map_err(DbError::SemanticError)?;
        let data_root_store = ObjectStoreClient::new(&data_cfg)?;
        let root_key = data_cfg.canonical_root_key().ok_or_else(|| sto("no canonical root key"))?;
        let root_digest = hex::encode(Sha256::digest(root_key));
        let global_base = format!("{ns_prefix}/_global");
        let stream_uuids = if !state.streams.is_empty() { state.streams.clone() } else { cur.streams.clone() };
        let binding_json = build_restored_binding_json(
            &cur.cluster_id, cur.cluster_uuid, target_etcd_id, &global_base, &root_digest, &stream_uuids, new_gen,
        )?;
        let gen_marker = paths::generation_binding_marker(new_gen);
        match data_root_store.put_if_not_exists(&gen_marker, binding_json.clone().into()).await {
            Ok(()) | Err(ConditionalPutError::AlreadyExists) => {}
            Err(ConditionalPutError::Other(e)) => return Err(e),
        }
        // Ensure per-stream `{ls}/_smdb_binding.json` markers exist for `Binding::check_objects` (safe on copied roots)
        for (ls_id, &ls_uuid) in &stream_uuids {
            let sm = build_stream_marker_json(cur.cluster_uuid, ls_id, ls_uuid)?;
            let sp = format!("{ls_id}/{STORAGE_MARKER}");
            match data_root_store.put_if_not_exists(&sp, sm.into()).await {
                Ok(()) | Err(ConditionalPutError::AlreadyExists) => {}
                Err(ConditionalPutError::Other(e)) => return Err(e),
            }
        }

        // Step 3: Rebuild control-plane keys in target etcd
        if force {
            cli.delete(format!("{global_base}/"), Some(etcd_client::DeleteOptions::new().with_prefix()))
                .await
                .map_err(|e| sto(format!("etcd wipe global control plane: {e}")))?;
        }
        let mut ops: Vec<(String, Vec<u8>)> = Vec::new();
        ops.push((format!("{global_base}/ha/storage"), binding_json));
        ps.generation = new_gen;
        ps.spec.storage_root = data_root_uri.to_owned();
        ps.digest = ps.spec.canonical_digest();
        ps.updated_at_unix_ms = now_unix_ms();
        ops.push((format!("{global_base}/ha/spec"), enc_json(&ps)?.to_vec()));
        // Each verified stream already has a Manifest. Temporary members and
        // in-flight handoffs belonged to the lost etcd cluster.
        for stream in &ps.spec.streams {
            let placement = ManagedPlacementRecord::from_stream(stream, ManagedInitState::Ready);
            ops.push((format!("{global_base}/ha/placement/{}", stream.id), enc_json(&placement)?.to_vec()));
        }
        if let Some((identity, _, bootstrap, _)) = &replay {
            ops.push((format!("{global_base}/identity"), identity.as_bytes().to_vec()));
            ops.push((format!("{global_base}/bootstrap"), bootstrap.as_bytes().to_vec()));
        }
        for raw_meta in state.tables.values() {
            let tm: GlobalTableMeta = dec_json(raw_meta)?;
            let tk = format!(
                "{global_base}/tables/{}/{}/{}",
                enc_seg(&tm.tenant_slug), enc_seg(&tm.db_name), enc_seg(&tm.schema.name)
            );
            ops.push((tk, raw_meta.clone()));
            let route = route_from_meta(&tm, tm.schema_version);
            ops.push((format!("{global_base}/routes/{}", tm.schema.table_id), enc_json(&route)?.to_vec()));
        }
        ops.push((format!("{global_base}/schema_version"), state.schema_version.to_string().into_bytes()));
        if state.next_table_id > 0 {
            ops.push((format!("{global_base}/next_table_id"), state.next_table_id.to_string().into_bytes()));
        }
        if state.gc_safe_ts > 0 {
            let sp = GlobalGcSafePoint { safe_ts: state.gc_safe_ts, updated_at_ms: now_unix_ms() };
            ops.push((format!("{global_base}/gc/safepoint"), enc_json(&sp)?.to_vec()));
        }
        for (ref_id, holders) in &state.sst_refs {
            let entry = S3SstRefEntry { sst_path: ref_id.clone(), holders: holders.clone() };
            ops.push((format!("{global_base}/s3_refs/{ref_id}"), enc_json(&entry)?.to_vec()));
        }
        let next_tso_window_ms = compute_next_tso_window_ms(&state, &verified);
        // MUST match `EtcdTsoBackend::key(cfg, "window")` -> `{prefix}/_global/tso/window`!
        ops.push((format!("{global_base}/tso/window"), next_tso_window_ms.to_string().into_bytes()));

        let mut storage_rev: i64 = 0;
        for chunk in ops.chunks(64) {
            let puts: Vec<etcd_client::TxnOp> = chunk.iter().map(|(k, v)| etcd_client::TxnOp::put(k.as_str(), v.clone(), None)).collect();
            let resp = cli.txn(etcd_client::Txn::new().and_then(puts)).await.map_err(|e| sto(format!("etcd restore meta: {e}")))?;
            if storage_rev == 0 && chunk.iter().any(|(k, _)| k.ends_with("/ha/storage")) {
                storage_rev = resp.header().map_or(0, |h| h.revision());
            }
        }
        if let Some((_, domain, bootstrap, sharded)) = replay {
            let raw = enc_json(&(domain, storage_rev, bootstrap, sharded))?.to_vec();
            cli.put(format!("{global_base}/ha/replay_binding"), raw, None).await.map_err(|e| sto(format!("etcd restore replay_binding: {e}")))?;
        }
        meta_store.record_restore_step(job_id, "02_meta_restored", new_gen, &plan_digest, format!("tables={} tso_window={next_tso_window_ms}", state.tables.len())).await?;

        // Step 4: Restore EVERY LogStream into target etcd concurrently with raised writer_epoch & lease_term!
        let mut js = tokio::task::JoinSet::new();
        for (ls_id, vs) in verified {
            let mut ls_etcd = target_etcd.clone();
            ls_etcd.cell_id = ls_id.clone();
            js.spawn(async move {
                let rep = simpledb_storage::dr::restore_dr_stream_to_etcd(&vs, &ls_etcd, true).await?;
                Ok::<_, DbError>((ls_id, rep))
            });
        }
        let mut stream_reports = BTreeMap::new();
        while let Some(res) = js.join_next().await {
            let (ls_id, rep) = res.map_err(|e| DbError::Internal(format!("dr stream restore join: {e}")))??;
            stream_reports.insert(ls_id, rep);
        }
        meta_store.record_restore_step(job_id, "03_streams_restored", new_gen, &plan_digest, format!("streams={}", stream_reports.len())).await?;

        let _ = meta_store.append_meta_op(new_gen, DrMetaOp::TsoWindowReserved { window_ms: next_tso_window_ms }).await?;

        // Step 5: Transition generation -> READY (and optionally ACTIVE)
        let ready_gen = meta_store.transition_generation(&restoring_gen, DrGenerationState::Ready).await?;
        meta_store.record_restore_step(job_id, "04_ready", new_gen, &plan_digest, "ready for quarantined startup & sweep").await?;
        let final_gen = if activate {
            let act = meta_store.transition_generation(&ready_gen, DrGenerationState::Active).await?;
            meta_store.record_restore_step(job_id, "05_active", new_gen, &plan_digest, "cluster activated").await?;
            act
        } else {
            ready_gen
        };

        Ok(DrRestoreReport {
            job_id: job_id.to_owned(), plan_digest, cluster_id: final_gen.cluster_id,
            cluster_uuid: final_gen.cluster_uuid, source_generation: source_gen_for_digest,
            restored_generation: new_gen, state: final_gen.state,
            target_etcd_cluster_id: target_etcd_id, target_namespace: ns_prefix,
            tables_restored: state.tables.len(), next_tso_window_ms, streams: stream_reports,
        })
    }

    /// Promote a `READY` restored generation to `ACTIVE` after quarantined startup & Percolator sweep succeed.
    pub async fn activate_ready_generation(dr_store: ObjectStoreClient, job_id: &str) -> DbResult<DrGenerationRecord> {
        paths::validate_dr_id("job_id", job_id)?;
        let meta = DrMetaStore::new(dr_store, DrMode::Async);
        let cur = meta.latest_generation().await?.ok_or_else(|| sto("no DR generation found"))?;
        if cur.state == DrGenerationState::Active && cur.job_id.as_deref() == Some(job_id) {
            return Ok(cur);
        }
        if cur.state != DrGenerationState::Ready || cur.job_id.as_deref() != Some(job_id) {
            return Err(DbError::WriteConflict(format!(
                "cannot activate generation {} in state {:?} for job '{job_id}'", cur.generation, cur.state
            )));
        }
        let act = meta.transition_generation(&cur, DrGenerationState::Active).await?;
        meta.record_restore_step(job_id, "05_active", act.generation, act.plan_digest.as_deref().unwrap_or(""), "activated after sweep").await?;
        Ok(act)
    }

    /// Helper: attach a `DrMetaStore` to an `EtcdGlobalCatalog` for live control-plane persistence.
    pub fn attach_to_catalog(cat: &EtcdGlobalCatalog, store: Arc<DrMetaStore>, generation: u64) {
        cat.configure_dr(store, generation);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn dr_meta_store_generation_fencing_and_chain_verification() {
        let dir = tempfile::tempdir().unwrap();
        let dr_store = ObjectStoreClient::new(&ObjectStoreConfig::LocalFs {
            root: dir.path().to_string_lossy().into(),
        }).unwrap();
        let meta = DrMetaStore::new(dr_store.clone(), DrMode::Strict);
        let spec_json = serde_json::json!({
            "schema_version": 1,
            "cluster_id": "prod-dr-test",
            "default_cell": "ls-0",
            "storage_root": format!("file://{}", dir.path().join("data").display()),
            "wal_durability": { "mode": "s3_sync" },
            "dr": { "mode": "strict" },
            "nodes": [
                { "id": "dn-0", "origin": "http://127.0.0.1:8080", "failure_domain": "az-a" },
                { "id": "dn-1", "origin": "http://127.0.0.1:8081", "failure_domain": "az-b" },
                { "id": "dn-2", "origin": "http://127.0.0.1:8082", "failure_domain": "az-c" }
            ],
            "streams": [
                { "id": "ls-0", "members": ["dn-0", "dn-1"], "preferred_primary": "dn-0" },
                { "id": "ls-1", "members": ["dn-1", "dn-2"], "preferred_primary": "dn-1" },
                { "id": "ls-2", "members": ["dn-2", "dn-0"], "preferred_primary": "dn-2" }
            ],
            "ha": { "lease_ttl_ms": 5000, "preferred_wait_ms": 1000 }
        });
        let spec = ManagedClusterSpec::from_json_str(&spec_json.to_string()).unwrap();
        let cid = Uuid::new_v4();
        let streams = BTreeMap::from([
            ("ls-0".into(), Uuid::new_v4()),
            ("ls-1".into(), Uuid::new_v4()),
            ("ls-2".into(), Uuid::new_v4()),
        ]);
        let g1 = meta.init_generation_1(&spec, cid, Some(1001), "/simpledb/_global", streams).await.unwrap();
        assert_eq!(g1.generation, 1);
        assert_eq!(g1.state, DrGenerationState::Active);

        // Append TSO window + table ID floor + replay binding + snapshot
        meta.append_meta_op(1, DrMetaOp::TsoWindowReserved { window_ms: 99_000 }).await.unwrap();
        meta.append_meta_op(1, DrMetaOp::TableIdFloor { next_table_id: (1 << 31) + 7 }).await.unwrap();
        meta.append_meta_op(1, DrMetaOp::ReplayBinding { domain: "dom".into(), default_cell: "ls-0".into(), sharded: true }).await.unwrap();
        let s = meta.load_and_verify_meta_state(None).await.unwrap();
        assert_eq!(s.meta_seq, 4);
        assert_eq!(s.tso_window_ms, 99_000);
        assert_eq!(s.next_table_id, (1 << 31) + 7);
        assert_eq!(s.replay_binding, Some(("dom".into(), "ls-0".into(), true)));

        // Snapshot at seq 4 + append seq 5 -> replay from snapshot + delta succeeds!
        meta.publish_meta_snapshot(&s).await.unwrap();
        meta.append_meta_op(1, DrMetaOp::TsoWindowReserved { window_ms: 105_000 }).await.unwrap();
        let s2 = meta.load_and_verify_meta_state(None).await.unwrap();
        assert_eq!(s2.meta_seq, 5);
        assert_eq!(s2.tso_window_ms, 105_000);

        // Competing restore jobs: job-A wins generation 2, job-B is rejected!
        let g2a = meta.freeze_for_restore(&g1, "job-A", 2002, "/simpledb-new", 5, "plan-1").await.unwrap();
        assert_eq!(g2a.generation, 2);
        assert_eq!(g2a.state, DrGenerationState::Restoring);
        assert!(meta.freeze_for_restore(&g1, "job-B", 3003, "/simpledb-other", 5, "plan-2").await.is_err());
        // Idempotent resume by same job-A succeeds!
        let g2a_retry = meta.freeze_for_restore(&g1, "job-A", 2002, "/simpledb-new", 5, "plan-1").await.unwrap();
        assert_eq!(g2a_retry.generation, 2);

        // Ready -> Active
        let g2r = meta.transition_generation(&g2a, DrGenerationState::Ready).await.unwrap();
        let g2act = meta.transition_generation(&g2r, DrGenerationState::Active).await.unwrap();
        assert_eq!(meta.latest_generation().await.unwrap().unwrap(), g2act);
    }
}
