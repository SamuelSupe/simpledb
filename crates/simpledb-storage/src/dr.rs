//! Per-LS S3 Disaster Recovery: authoritative immutable commit slots (`If-None-Match: *`),
//! zero-STW GC protection pins, and deterministic stream verification & restore.
#[cfg(feature = "etcd")]
use crate::coord::ManifestEntryRef;
use crate::coord::{WalEntryRef, blob_digest};
use crate::manifest::{Manifest, decode_manifest_with_store};
use crate::prelude::*;
use crate::store::{ConditionalPutError, ObjectStoreClient};
use crate::wal::WalSegment;
use futures::stream::{self, StreamExt, TryStreamExt};
use simpledb_common::dr::{
    DR_FORMAT_VERSION, DrMode, DrPinRecord, DrStreamBoundary, DrStreamCommitRecord,
    DrStreamManifestRecord, DrWalEntryRef, paths,
};
use simpledb_common::{dec_json, enc_json, now_unix_ms};
use std::collections::{BTreeMap, HashSet};
use uuid::Uuid;

const DR_IO_CONCURRENCY: usize = 32;
const DR_MANIFEST_RETAIN_WINDOW: usize = 64;

/// Per-LogStream S3 DR committer attached to a DataNode / metadata backend when `dr.mode != Off`.
#[derive(Clone)]
pub struct DrStreamCommitter {
    pub dr_store: ObjectStoreClient,
    pub ls_id: String,
    pub ls_uuid: Uuid,
    pub generation: u64,
    pub mode: DrMode,
}

impl DrStreamCommitter {
    pub fn new(
        dr_store: ObjectStoreClient,
        ls_id: impl Into<String>,
        ls_uuid: Uuid,
        generation: u64,
        mode: DrMode,
    ) -> Self {
        Self { dr_store, ls_id: ls_id.into(), ls_uuid, generation, mode }
    }

    pub fn is_strict(&self) -> bool { self.mode == DrMode::Strict }

    /// Atomically commit an authoritative manifest slot under `streams/<ls_id>/manifests/<id>.json`
    /// using `If-None-Match: *`. Idempotent if the exact same `(writer_epoch, content_digest)` is
    /// already present; returns `ConditionalPutError::AlreadyExists` if fenced by another writer.
    pub async fn commit_manifest_slot(
        &self,
        manifest: &Manifest,
        object_path: &str,
        content_digest: u64,
    ) -> Result<(), ConditionalPutError> {
        let rec = DrStreamManifestRecord {
            format_version: DR_FORMAT_VERSION,
            generation: self.generation,
            ls_id: self.ls_id.clone(),
            ls_uuid: self.ls_uuid,
            manifest_id: manifest.manifest_id,
            writer_epoch: manifest.writer_epoch,
            lease_term: manifest.lease_term,
            last_flushed_wal_seq: manifest.last_flushed_wal_seq,
            last_flushed_ts: manifest.last_flushed_ts,
            object_path: object_path.to_owned(),
            content_digest,
            prev_manifest_path: manifest.prev_manifest_path.clone(),
            committed_at_unix_ms: now_unix_ms(),
        };
        let path = paths::stream_manifest_path(&self.ls_id, manifest.manifest_id);
        let raw = enc_json(&rec).map_err(ConditionalPutError::Other)?;
        match self.dr_store.put_if_not_exists(&path, raw).await {
            Ok(()) => Ok(()),
            Err(ConditionalPutError::AlreadyExists) => {
                if let Ok(Some(ex)) = self.dr_store.get(&path).await
                    && let Ok(prev) = dec_json::<DrStreamManifestRecord>(&ex)
                    && prev.writer_epoch == rec.writer_epoch
                    && prev.content_digest == rec.content_digest
                    && prev.ls_uuid == rec.ls_uuid
                {
                    return Ok(());
                }
                Err(ConditionalPutError::AlreadyExists)
            }
            Err(e) => Err(e),
        }
    }

    /// Atomically commit an authoritative WAL slot (single segment or `.wpack` range) under
    /// `streams/<ls_id>/commits/<wal_seq_end>.json` using `If-None-Match: *`.
    pub async fn commit_wal_slot(
        &self,
        entries: &[WalEntryRef],
        writer_epoch: u64,
        lease_term: u64,
    ) -> Result<(), ConditionalPutError> {
        if entries.is_empty() {
            return Ok(());
        }
        let mut dr_entries = Vec::with_capacity(entries.len());
        let mut expected_seq = entries[0].wal_seq;
        let mut max_ts = 0u64;
        for e in entries {
            if e.wal_seq != expected_seq {
                return Err(ConditionalPutError::Other(cor(format!(
                    "non-contiguous WAL entries in DR commit slot: expected {expected_seq}, got {}",
                    e.wal_seq
                ))));
            }
            let digest = e.content_digest.ok_or_else(|| {
                ConditionalPutError::Other(cor(format!(
                    "missing content digest for WAL seq {} in DR commit",
                    e.wal_seq
                )))
            })?;
            max_ts = max_ts.max(e.max_ts);
            dr_entries.push(DrWalEntryRef {
                wal_seq: e.wal_seq,
                writer_epoch: e.writer_epoch,
                max_ts: e.max_ts,
                commit_unix_ms: e.commit_unix_ms,
                object_path: e.object_path.clone(),
                content_digest: digest,
                is_fence_marker: e.is_fence_marker,
            });
            expected_seq = expected_seq.saturating_add(1);
        }
        let rec = DrStreamCommitRecord {
            format_version: DR_FORMAT_VERSION,
            generation: self.generation,
            ls_id: self.ls_id.clone(),
            ls_uuid: self.ls_uuid,
            wal_seq_start: entries.first().unwrap().wal_seq,
            wal_seq_end: entries.last().unwrap().wal_seq,
            writer_epoch,
            lease_term,
            max_ts,
            entries: dr_entries,
            committed_at_unix_ms: now_unix_ms(),
        };
        let path = paths::stream_commit_path(&self.ls_id, rec.wal_seq_end);
        let raw = enc_json(&rec).map_err(ConditionalPutError::Other)?;
        match self.dr_store.put_if_not_exists(&path, raw).await {
            Ok(()) => Ok(()),
            Err(ConditionalPutError::AlreadyExists) => {
                if let Ok(Some(ex)) = self.dr_store.get(&path).await
                    && let Ok(prev) = dec_json::<DrStreamCommitRecord>(&ex)
                    && prev.writer_epoch == rec.writer_epoch
                    && prev.wal_seq_start == rec.wal_seq_start
                    && prev.wal_seq_end == rec.wal_seq_end
                    && prev.entries == rec.entries
                {
                    return Ok(());
                }
                Err(ConditionalPutError::AlreadyExists)
            }
            Err(e) => Err(e),
        }
    }
}

/// Zero-STW GC protection watermark derived from `pins/*.json` in the DR recovery root.
#[derive(Debug, Clone, Default)]
pub struct DrPinGuard {
    /// Fail closed (block all deletions) if pin loading failed while DR is active.
    pub fail_closed: bool,
    pub min_manifest_id: Option<u64>,
    pub min_wal_seq: Option<u64>,
    pub protected_paths: HashSet<String>,
}

impl DrPinGuard {
    /// Load all non-expired DR pins for `ls_id` concurrently. Fails closed on any I/O or decode error.
    pub async fn load_for_stream(dr_store: &ObjectStoreClient, ls_id: &str) -> Self {
        let now = now_unix_ms();
        let Ok(keys) = dr_store.list_prefix("pins/").await else {
            return Self { fail_closed: true, ..Default::default() };
        };
        let pin_keys: Vec<String> = keys.into_iter().filter(|k| k.ends_with(".json")).collect();
        let results: Vec<Option<DrPinRecord>> = stream::iter(pin_keys)
            .map(|key| async move {
                let raw = dr_store.get(&key).await.ok()??;
                dec_json::<DrPinRecord>(&raw).ok()
            })
            .buffer_unordered(DR_IO_CONCURRENCY)
            .collect()
            .await;
        let mut guard = Self::default();
        for res in results {
            let Some(pin) = res else {
                guard.fail_closed = true;
                return guard;
            };
            if pin.expires_at_unix_ms.is_some_and(|exp| exp <= now) {
                continue;
            }
            if let Some(sp) = pin.streams.get(ls_id) {
                if sp.min_manifest_id > 0 {
                    guard.min_manifest_id = Some(guard.min_manifest_id.map_or(sp.min_manifest_id, |m| m.min(sp.min_manifest_id)));
                }
                if sp.min_wal_seq > 0 {
                    guard.min_wal_seq = Some(guard.min_wal_seq.map_or(sp.min_wal_seq, |w| w.min(sp.min_wal_seq)));
                }
                guard.protected_paths.extend(sp.protected_paths.iter().cloned());
            }
        }
        guard
    }

    pub fn is_manifest_protected(&self, manifest_id: u64) -> bool {
        self.fail_closed || self.min_manifest_id.is_some_and(|min_id| manifest_id >= min_id)
    }

    pub fn is_wal_protected(&self, wal_seq: u64) -> bool {
        self.fail_closed || self.min_wal_seq.is_some_and(|min_seq| wal_seq >= min_seq)
    }

    pub fn is_path_protected(&self, path: &str) -> bool {
        self.fail_closed || self.protected_paths.contains(path)
    }

    pub async fn publish_pin(dr_store: &ObjectStoreClient, pin: &DrPinRecord) -> R<()> {
        paths::validate_dr_id("pin_id", &pin.pin_id)?;
        let path = paths::pin_path(&pin.pin_id);
        let raw = enc_json(pin)?;
        match dr_store.put_if_not_exists(&path, raw).await {
            Ok(()) | Err(ConditionalPutError::AlreadyExists) => Ok(()),
            Err(ConditionalPutError::Other(e)) => Err(e),
        }
    }

    pub async fn remove_pin(dr_store: &ObjectStoreClient, pin_id: &str) -> R<()> {
        paths::validate_dr_id("pin_id", pin_id)?;
        dr_store.delete(&paths::pin_path(pin_id)).await
    }
}

/// Verified, orphan-free recovery state for a single LogStream loaded strictly from S3 DR records.
#[derive(Debug, Clone)]
pub struct VerifiedDrStream {
    pub ls_id: String,
    pub ls_uuid: Uuid,
    pub manifest_records: Vec<DrStreamManifestRecord>,
    pub head_manifest_record: DrStreamManifestRecord,
    pub head_manifest: Manifest,
    /// Original checkpoint entry, kept out of replay because its payload may have been collected.
    pub flushed_wal: Option<WalEntryRef>,
    /// Only the unflushed suffix is replayed.
    pub wal_refs: Vec<WalEntryRef>,
    pub max_writer_epoch: u64,
    pub max_lease_term: u64,
    pub max_ts: u64,
    pub latest_wal_seq: u64,
    pub verified_sst_count: usize,
}

fn decode_commit_slot(
    raw: &[u8], ls_id: &str, uuid: Uuid, seq: u64, path: &str,
) -> R<DrStreamCommitRecord> {
    let slot: DrStreamCommitRecord = dec_json(raw)?;
    bail_if!(slot.format_version != DR_FORMAT_VERSION, cor(format!("unsupported DR commit format {}", slot.format_version)));
    bail_if!(slot.ls_id != ls_id || slot.ls_uuid != uuid || slot.wal_seq_end != seq
        || slot.entries.last().map(|e| e.wal_seq) != Some(seq), cor(format!("DR commit identity mismatch at '{path}'")));
    Ok(slot)
}

impl From<DrWalEntryRef> for WalEntryRef {
    fn from(e: DrWalEntryRef) -> Self {
        Self {
            wal_seq: e.wal_seq, writer_epoch: e.writer_epoch, max_ts: e.max_ts,
            commit_unix_ms: e.commit_unix_ms, object_path: e.object_path,
            is_fence_marker: e.is_fence_marker, content_digest: Some(e.content_digest),
        }
    }
}

impl VerifiedDrStream {
    /// Retain the original boundary entry when it was archived. Otherwise
    /// startup would try to publish a replacement marker in an immutable slot.
    pub async fn prepare_restore(&mut self, store: &ObjectStoreClient, mode: DrMode) -> R<()> {
        let seq = self.head_manifest.last_flushed_wal_seq;
        if seq > 0 && self.flushed_wal.is_none() {
            let path = paths::stream_commit_path(&self.ls_id, seq);
            if let Some(raw) = store.get(&path).await? {
                let mut slot = decode_commit_slot(&raw, &self.ls_id, self.ls_uuid, seq, &path)?;
                self.flushed_wal = slot.entries.pop().map(Into::into);
            } else if mode == DrMode::Strict {
                return Err(cor(format!("missing DR commit slot '{path}'")));
            }
        }
        Ok(())
    }
}

/// Deterministically verify a LogStream's history strictly from its authoritative DR commit records.
///
/// Never uses `LIST` on raw `wal/` or `manifest/` data prefixes to guess committed files:
/// any uncommitted orphan uploaded by a fenced/crashed writer is strictly ignored.
pub async fn verify_dr_stream(
    dr_store: &ObjectStoreClient,
    data_store: &ObjectStoreClient,
    ls_id: &str,
    expected_ls_uuid: Uuid,
    up_to: Option<&DrStreamBoundary>,
    full_verify: bool,
) -> R<VerifiedDrStream> {
    // 1. Load authoritative manifest records (only the retained tail window ending at head) concurrently.
    let m_pfx = paths::stream_manifest_prefix(ls_id);
    let mut m_keys: Vec<(u64, String)> = dr_store
        .list_prefix(&m_pfx)
        .await?
        .into_iter()
        .filter_map(|p| paths::parse_stream_manifest_id(ls_id, &p).map(|id| (id, p)))
        .collect();
    m_keys.sort_unstable_by_key(|(id, _)| *id);
    if let Some(b) = up_to && b.manifest_id > 0 {
        m_keys.retain(|(id, _)| *id <= b.manifest_id);
    }
    bail_if!(m_keys.is_empty(), cor(format!("DR stream '{ls_id}' has no authoritative manifest records")));
    if m_keys.len() > DR_MANIFEST_RETAIN_WINDOW {
        m_keys.drain(..m_keys.len() - DR_MANIFEST_RETAIN_WINDOW);
    }

    let mut manifest_records: Vec<DrStreamManifestRecord> = stream::iter(m_keys)
        .map(|(id, path)| async move {
            let raw = dr_store.get(&path).await?.ok_or_else(|| cor(format!("missing DR manifest record '{path}'")))?;
            let rec: DrStreamManifestRecord = dec_json(&raw)?;
            bail_if!(rec.format_version != DR_FORMAT_VERSION, cor(format!("unsupported DR manifest format {}", rec.format_version)));
            bail_if!(rec.ls_id != ls_id || rec.ls_uuid != expected_ls_uuid || rec.manifest_id != id,
                cor(format!("DR manifest identity mismatch at {path}")));
            Ok::<_, E>(rec)
        })
        .buffer_unordered(DR_IO_CONCURRENCY)
        .try_collect()
        .await?;
    manifest_records.sort_unstable_by_key(|r| r.manifest_id);
    let head_rec = manifest_records.last().unwrap().clone();

    // Verify head manifest object path safety, digest, & decode full/delta chain in data_store.
    paths::validate_dr_object_path("manifest/", &head_rec.object_path)?;
    let head_bytes = data_store
        .get(&head_rec.object_path)
        .await?
        .ok_or_else(|| cor(format!("missing manifest object '{}' for stream '{ls_id}'", head_rec.object_path)))?;
    let actual_digest = blob_digest(&head_bytes);
    bail_if!(actual_digest != head_rec.content_digest,
        cor(format!("manifest digest mismatch on '{ls_id}' id {}: expected {}, got {actual_digest}", head_rec.manifest_id, head_rec.content_digest)));
    let head_manifest = decode_manifest_with_store(data_store, &head_bytes).await?;
    bail_if!(
        head_manifest.manifest_id != head_rec.manifest_id
            || head_manifest.writer_epoch != head_rec.writer_epoch
            || head_manifest.last_flushed_wal_seq != head_rec.last_flushed_wal_seq,
        cor(format!("decoded manifest header disagrees with DR manifest record on '{ls_id}'"))
    );

    // Verify all live SSTs exist concurrently.
    let live_ssts: HashSet<String> = head_manifest
        .l0_ssts
        .iter()
        .chain(head_manifest.levels.iter().flatten())
        .map(|s| s.path.clone())
        .collect();
    if full_verify && !live_ssts.is_empty() {
        stream::iter(live_ssts.iter().cloned())
            .map(|sst_path| async move {
                bail_if!(!crate::split::is_valid_sst_path(&sst_path), cor(format!("unsafe live SST path '{sst_path}' on stream '{ls_id}'")));
                let exists = data_store.exists(&sst_path).await?;
                bail_if!(!exists, cor(format!("missing referenced live SST '{sst_path}' on stream '{ls_id}'")));
                Ok::<_, E>(())
            })
            .buffer_unordered(DR_IO_CONCURRENCY)
            .try_collect::<Vec<()>>()
            .await?;
    }

    // 2. Load the unflushed suffix. After a full flush, managed election
    // still needs the final commit record, but never its old WAL payload.
    let c_pfx = paths::stream_commit_prefix(ls_id);
    let flushed_seq = head_manifest.last_flushed_wal_seq;
    let mut c_keys: Vec<(u64, String)> = dr_store
        .list_prefix(&c_pfx)
        .await?
        .into_iter()
        .filter_map(|p| paths::parse_stream_commit_seq(ls_id, &p).filter(|&seq| seq > flushed_seq).map(|seq| (seq, p)))
        .collect();
    c_keys.sort_unstable_by_key(|(seq, _)| *seq);

    let max_wal_cap = up_to.and_then(|b| (b.wal_seq > 0).then_some(b.wal_seq));
    if let Some(cap) = max_wal_cap {
        // Keep everything up to and including the first slot whose `wal_seq_end >= cap` (preserves packed `.wpack` overlap).
        if let Some(idx) = c_keys.iter().position(|(seq, _)| *seq >= cap) {
            c_keys.truncate(idx + 1);
        }
    }

    if flushed_seq > 0 && (c_keys.is_empty() || max_wal_cap.is_some_and(|cap| cap <= flushed_seq)) {
        c_keys = vec![(flushed_seq, paths::stream_commit_path(ls_id, flushed_seq))];
    }
    let mut slots: Vec<DrStreamCommitRecord> = stream::iter(c_keys)
        .map(|(seq, path)| async move {
            let raw = dr_store.get(&path).await?.ok_or_else(|| cor(format!("missing DR commit slot '{path}'")))?;
            decode_commit_slot(&raw, ls_id, expected_ls_uuid, seq, &path)
        })
        .buffer_unordered(DR_IO_CONCURRENCY)
        .try_collect()
        .await?;
    slots.sort_unstable_by_key(|s| s.wal_seq_end);

    let mut wal_by_seq: BTreeMap<u64, WalEntryRef> = BTreeMap::new();
    let mut max_writer_epoch = head_rec.writer_epoch;
    let mut max_lease_term = head_rec.lease_term;
    let mut max_ts = head_rec.last_flushed_ts;
    let mut flushed_wal = None;
    for slot in slots {
        if let Some(cap) = max_wal_cap && slot.wal_seq_start > cap { break; }
        max_writer_epoch = max_writer_epoch.max(slot.writer_epoch);
        max_lease_term = max_lease_term.max(slot.lease_term);
        max_ts = max_ts.max(slot.max_ts);
        for e in slot.entries {
            if e.wal_seq < flushed_seq || max_wal_cap.is_some_and(|cap| e.wal_seq > cap) { continue; }
            let wref = WalEntryRef::from(e);
            if wref.wal_seq == flushed_seq {
                flushed_wal = Some(wref);
                continue;
            }
            if let Some(prev) = wal_by_seq.insert(wref.wal_seq, wref.clone()) {
                bail_if!(prev.content_digest != wref.content_digest || prev.writer_epoch != wref.writer_epoch,
                    cor(format!("conflicting DR WAL commit slots for '{ls_id}' seq {}", wref.wal_seq)));
            }
        }
    }

    // 3. Enforce strict contiguity from `last_flushed_wal_seq + 1` and verify all WAL blobs concurrently!
    let mut expected_seq = flushed_seq;
    let mut wal_refs = Vec::with_capacity(wal_by_seq.len());
    for (seq, wref) in wal_by_seq {
        bail_if!(
            expected_seq.checked_add(1) != Some(seq),
            cor(format!("DR WAL sequence gap on '{ls_id}': expected {}, found {seq}", expected_seq.saturating_add(1)))
        );
        expected_seq = seq;
        wal_refs.push(wref);
    }
    if let Some(cap) = max_wal_cap && cap > flushed_seq {
        bail_if!(expected_seq < cap, cor(format!("DR stream '{ls_id}' incomplete: expected WAL tail {cap}, reached {expected_seq}")));
    }

    let wal_stats: Vec<(u64, u64)> = stream::iter(wal_refs.iter().cloned())
        .map(|wref| async move {
            paths::validate_dr_object_path("wal/", &wref.object_path)?;
            let blob = data_store
                .get_wal(&wref.object_path)
                .await?
                .ok_or_else(|| cor(format!("missing WAL object '{}' on stream '{ls_id}' seq {}", wref.object_path, wref.wal_seq)))?;
            let dig = blob_digest(&blob);
            bail_if!(
                wref.content_digest != Some(dig),
                cor(format!("WAL digest mismatch on '{ls_id}' seq {}: expected {:?}, got {dig}", wref.wal_seq, wref.content_digest))
            );
            let seg = WalSegment::decode(&blob)?;
            bail_if!(seg.wal_seq != wref.wal_seq, cor(format!("WAL payload seq {} != slot seq {} on '{ls_id}'", seg.wal_seq, wref.wal_seq)));
            Ok::<_, E>((seg.writer_epoch, seg.max_ts))
        })
        .buffer_unordered(DR_IO_CONCURRENCY)
        .try_collect()
        .await?;
    for (ep, ts) in wal_stats {
        max_writer_epoch = max_writer_epoch.max(ep);
        max_ts = max_ts.max(ts);
    }

    bail_if!(expected_seq > 0 && wal_refs.is_empty() && flushed_wal.is_none(), cor(format!("missing DR WAL head for '{ls_id}' seq {expected_seq}")));
    Ok(VerifiedDrStream {
        ls_id: ls_id.to_owned(),
        ls_uuid: expected_ls_uuid,
        manifest_records,
        head_manifest_record: head_rec,
        head_manifest,
        flushed_wal,
        wal_refs,
        max_writer_epoch,
        max_lease_term,
        max_ts,
        latest_wal_seq: expected_seq,
        verified_sst_count: live_ssts.len(),
    })
}

/// Result of restoring a single verified LogStream into a fresh etcd cluster namespace.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct DrStreamRestoreReport {
    pub ls_id: String,
    pub manifest_id: u64,
    pub latest_wal_seq: u64,
    pub restored_writer_epoch: u64,
    pub restored_lease_term: u64,
    pub manifests_registered: usize,
    pub wals_registered: usize,
}

/// Populate a fresh target etcd namespace for one LogStream strictly from a [`VerifiedDrStream`].
/// Raises `writer_epoch` and `lease_term` above the recovered high-water marks so any stale
/// writer from the old cluster is fenced immediately.
#[cfg(feature = "etcd")]
pub async fn restore_dr_stream_to_etcd(
    verified: &VerifiedDrStream,
    ecfg: &simpledb_common::config::EtcdConfig,
    force: bool,
) -> R<DrStreamRestoreReport> {
    use etcd_client::{Compare, CompareOp, DeleteOptions, Txn, TxnOp};
    let mut cli = crate::coord::etcd::connect_etcd(ecfg).await?;
    let base = format!("{}/{}", ecfg.prefix.trim_end_matches('/'), ecfg.cell_id.trim_matches('/'));
    let ep_key = format!("{base}/meta/epoch");
    let existing = cli.get(ep_key.as_str(), None).await.map_err(|e| sto(format!("etcd check epoch: {e}")))?;
    bail_if!(!force && !existing.kvs().is_empty(), sto(format!("target etcd stream '{base}' already initialized (use --force to wipe)")));
    if force {
        cli.delete(format!("{base}/"), Some(DeleteOptions::new().with_prefix()))
            .await
            .map_err(|e| sto(format!("etcd wipe stream '{base}': {e}")))?;
    }

    let mut ops: Vec<(String, Vec<u8>)> = Vec::with_capacity(verified.manifest_records.len() + verified.wal_refs.len());
    for mr in &verified.manifest_records {
        let mref = ManifestEntryRef {
            manifest_id: mr.manifest_id,
            writer_epoch: mr.writer_epoch,
            lease_term: mr.lease_term,
            last_flushed_wal_seq: mr.last_flushed_wal_seq,
            last_flushed_ts: mr.last_flushed_ts,
            object_path: mr.object_path.clone(),
            content_digest: Some(mr.content_digest),
        };
        ops.push((format!("{base}/meta/manifest/log/{:020}", mr.manifest_id), enc_json(&mref)?.to_vec()));
    }
    for w in verified.flushed_wal.iter().chain(&verified.wal_refs) {
        ops.push((format!("{base}/meta/wal/log/{:020}", w.wal_seq), enc_json(w)?.to_vec()));
    }
    for chunk in ops.chunks(128) {
        let puts: Vec<TxnOp> = chunk.iter().map(|(k, v)| TxnOp::put(k.as_str(), v.clone(), None)).collect();
        let txn = if force {
            Txn::new().and_then(puts)
        } else {
            Txn::new().when([Compare::create_revision(ep_key.as_str(), CompareOp::Equal, 0)]).and_then(puts)
        };
        let resp = cli.txn(txn).await.map_err(|e| sto(format!("etcd restore stream log: {e}")))?;
        bail_if!(!force && !resp.succeeded(), sto(format!("target etcd stream '{base}' concurrently initialized")));
    }

    let head_mref = ManifestEntryRef {
        manifest_id: verified.head_manifest_record.manifest_id,
        writer_epoch: verified.head_manifest_record.writer_epoch,
        lease_term: verified.head_manifest_record.lease_term,
        last_flushed_wal_seq: verified.head_manifest_record.last_flushed_wal_seq,
        last_flushed_ts: verified.head_manifest_record.last_flushed_ts,
        object_path: verified.head_manifest_record.object_path.clone(),
        content_digest: Some(verified.head_manifest_record.content_digest),
    };
    let next_epoch = verified.max_writer_epoch.saturating_add(1);
    let next_term = verified.max_lease_term.saturating_add(1);
    let mut head_ops = vec![
        TxnOp::put(format!("{base}/meta/manifest/head"), enc_json(&head_mref)?.to_vec(), None),
        TxnOp::put(format!("{base}/ha/term"), next_term.to_string().into_bytes(), None),
        TxnOp::put(ep_key.as_str(), next_epoch.to_string().into_bytes(), None),
    ];
    if let Some(lw) = verified.wal_refs.last().or(verified.flushed_wal.as_ref()) {
        head_ops.push(TxnOp::put(format!("{base}/meta/wal/head"), enc_json(lw)?.to_vec(), None));
    }
    let txn = if force {
        Txn::new().and_then(head_ops)
    } else {
        Txn::new().when([Compare::create_revision(ep_key.as_str(), CompareOp::Equal, 0)]).and_then(head_ops)
    };
    let resp = cli.txn(txn).await.map_err(|e| sto(format!("etcd restore stream head: {e}")))?;
    bail_if!(!force && !resp.succeeded(), sto(format!("target etcd stream '{base}' concurrently initialized")));

    Ok(DrStreamRestoreReport {
        ls_id: verified.ls_id.clone(),
        manifest_id: verified.head_manifest_record.manifest_id,
        latest_wal_seq: verified.latest_wal_seq,
        restored_writer_epoch: next_epoch,
        restored_lease_term: next_term,
        manifests_registered: verified.manifest_records.len(),
        wals_registered: verified.wal_refs.len(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wal::{TxnWalRecord, WriteOp};
    use simpledb_common::config::ObjectStoreConfig;

    #[tokio::test]
    async fn dr_stream_commit_slots_ignore_orphans_and_detect_gaps_and_tampering() {
        let dir = tempfile::tempdir().unwrap();
        let data_store = ObjectStoreClient::new(&ObjectStoreConfig::LocalFs { root: dir.path().join("data").to_string_lossy().into() }).unwrap();
        let dr_store = ObjectStoreClient::new(&ObjectStoreConfig::LocalFs { root: dir.path().join("dr").to_string_lossy().into() }).unwrap();
        let ls_uuid = Uuid::new_v4();
        let committer = DrStreamCommitter::new(dr_store.clone(), "ls-0", ls_uuid, 1, DrMode::Strict);

        // 1. Upload manifest 1 and commit its DR slot
        let mut m = Manifest::initial();
        m.manifest_id = 1;
        m.writer_epoch = 2;
        m.lease_term = 3;
        let m_bytes = m.encode_for_store().unwrap();
        let m_path = "manifest/e0000000002_00000000000000000001.bin";
        let m_dig = blob_digest(&m_bytes);
        data_store.put(m_path, m_bytes).await.unwrap();
        committer.commit_manifest_slot(&m, m_path, m_dig).await.unwrap();

        // 2. Upload WAL 1 and WAL 2 and commit their DR slots; ALSO upload an uncommitted orphan WAL 3!
        for seq in 1..=3u64 {
            let seg = WalSegment {
                wal_seq: seq,
                writer_epoch: 2,
                min_ts: seq * 10,
                max_ts: seq * 10,
                commit_unix_ms: 1000 + seq,
                records: vec![TxnWalRecord {
                    commit_ts: seq * 10,
                    tenant_id: 1,
                    ops: vec![WriteOp::Put {
                        key: B::from(format!("k{seq}")),
                        value: B::from(format!("v{seq}")),
                    }],
                }],
                ..Default::default()
            };
            let enc = seg.encode().unwrap();
            let dig = blob_digest(&enc);
            let wpath = format!("wal/e0000000002_{seq:020}.wal");
            data_store.put(&wpath, enc).await.unwrap();
            if seq <= 2 {
                let wref = WalEntryRef::new(seq, 2, seq * 10, 1000 + seq, wpath, false, Some(dig));
                committer.commit_wal_slot(&[wref], 2, 3).await.unwrap();
            }
        }

        // Verify strictly selects WAL 1..=2 and IGNORES uncommitted orphan WAL 3!
        let v = verify_dr_stream(&dr_store, &data_store, "ls-0", ls_uuid, None, true).await.unwrap();
        assert_eq!(v.latest_wal_seq, 2);
        assert_eq!(v.wal_refs.len(), 2);
        assert_eq!(v.max_ts, 20);

        // Tampering with WAL 2 bytes in data_store MUST fail digest check!
        data_store.put("wal/e0000000002_00000000000000000002.wal", B::from_static(b"corrupted")).await.unwrap();
        assert!(verify_dr_stream(&dr_store, &data_store, "ls-0", ls_uuid, None, true).await.is_err());

        // Pin guard protects pinned manifests and WALs
        let mut streams = BTreeMap::new();
        streams.insert("ls-0".into(), simpledb_common::dr::DrStreamPin {
            min_manifest_id: 1,
            min_wal_seq: 2,
            protected_paths: vec!["sst/0001.sst".into()],
        });
        DrPinGuard::publish_pin(&dr_store, &DrPinRecord {
            format_version: DR_FORMAT_VERSION,
            pin_id: "cp-1".into(),
            generation: 1,
            min_meta_seq: 1,
            created_at_unix_ms: now_unix_ms(),
            expires_at_unix_ms: None,
            streams,
        }).await.unwrap();
        let pg = DrPinGuard::load_for_stream(&dr_store, "ls-0").await;
        assert!(!pg.fail_closed);
        assert!(pg.is_manifest_protected(1));
        assert!(pg.is_wal_protected(2));
        assert!(!pg.is_wal_protected(1));
        assert!(pg.is_path_protected("sst/0001.sst"));
    }
}
