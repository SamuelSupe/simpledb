use std::time::{Duration, Instant}; use async_trait::async_trait; use bytes::Bytes; use simpledb_common::{DbError, DbResult, Epoch};
use tokio::sync::{mpsc, watch};
use crate::coord::{ClaimedLease, LeaseBackend, LeaseWatchEvent, ManifestEntryRef, MetadataCommitBackend, WalEntryRef};
use crate::lease::{LeaseCoordinator, LeaseRecord}; use crate::manifest::{Manifest, load_latest_manifest, manifest_path, parse_manifest_id};
use crate::store::{ConditionalPutError, ObjectStoreClient}; use crate::wal::{parse_wal_seq, wal_path};
pub type ObjectStoreLeaseBackend = LeaseCoordinator;
#[async_trait] impl LeaseBackend for LeaseCoordinator {
    async fn try_claim_term_only(&self, leader_id: String, advertise_url: String, writer_epoch: Epoch, ttl_ms: u64) -> DbResult<Option<ClaimedLease>> {
        let claimed_at = Instant::now();
        Ok(LeaseCoordinator::try_claim_term_only(self, leader_id, advertise_url, writer_epoch, ttl_ms).await?.map(|record| ClaimedLease { record, backend_lease_id: None, claimed_at }))
        }
    async fn try_claim_term_after(&self, expected_term: u64, leader_id: String, advertise_url: String, writer_epoch: Epoch, ttl_ms: u64) -> DbResult<Option<ClaimedLease>> {
        if self.latest_claimed_term().await? != expected_term { return Ok(None); }
        let claimed_at = Instant::now();
        Ok(LeaseCoordinator::try_claim_specific_term(self, expected_term + 1, leader_id, advertise_url, writer_epoch, ttl_ms).await?.map(|record| ClaimedLease { record, backend_lease_id: None, claimed_at }))
        }
    async fn publish_lease(&self, claimed: &mut ClaimedLease) -> DbResult<bool> {
        let pub_started = Instant::now();
        claimed.record.lease_seq = claimed.record.lease_seq.max(2);
        let ok = LeaseCoordinator::publish_lease(self, &claimed.record).await?;
        if ok { claimed.claimed_at = pub_started; }
        Ok(ok) }
    async fn renew_lease(&self, claimed: &mut ClaimedLease, writer_epoch: Epoch) -> DbResult<bool> { LeaseCoordinator::renew_lease(self, &mut claimed.record, writer_epoch).await }
    async fn revoke_lease(&self, _claimed: &ClaimedLease) -> DbResult<()> { Ok(()) }
    async fn read_published_lease(&self) -> DbResult<Option<LeaseRecord>> { LeaseCoordinator::read_published_lease(self).await }
    async fn read_lease(&self) -> DbResult<Option<LeaseRecord>> { LeaseCoordinator::read_lease(self).await }
    async fn watch_published_lease(&self, mut shutdown_rx: watch::Receiver<bool>) -> DbResult<watch::Receiver<Option<LeaseRecord>>> {
        let (tx, rx) = watch::channel(LeaseCoordinator::read_published_lease(self).await.ok().flatten()); let coord = self.clone();
        tokio::spawn(async move { let mut ticker = tokio::time::interval(Duration::from_millis(250));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip); loop { tokio::select! {
            res = shutdown_rx.changed() => if res.is_err() || *shutdown_rx.borrow() { break; },
            _ = ticker.tick() => if let Ok(next) = LeaseCoordinator::read_published_lease(&coord).await && *tx.borrow() != next { let _ = tx.send(next); },
            } } }); Ok(rx) }
    async fn subscribe_failover_trigger(&self, _shutdown_rx: watch::Receiver<bool>) -> DbResult<Option<mpsc::Receiver<LeaseWatchEvent>>> { Ok(None) }
    }
#[derive(Clone)] pub struct ObjectStoreMetadataBackend { store: ObjectStoreClient }
impl ObjectStoreMetadataBackend { pub fn new(store: ObjectStoreClient) -> Self { Self { store } } }
#[async_trait] impl MetadataCommitBackend for ObjectStoreMetadataBackend {
    async fn load_latest_manifest(&self) -> DbResult<Option<Manifest>> { load_latest_manifest(&self.store).await }
    async fn open_and_fence_manifest(&self, lease_term: u64, _ha_lease_id: Option<i64>) -> DbResult<(Manifest, u64)> { for _ in 0..8 {
            let m = match load_latest_manifest(&self.store).await? { None => Manifest { lease_term, ..Manifest::initial() },
            Some(mut prev) => { if prev.lease_term > 0 && lease_term < prev.lease_term { return Err(DbError::WriterFenced); }
            prev.prev_manifest_path = Some(manifest_path(prev.manifest_id));
            prev.manifest_id += 1; prev.writer_epoch += 1; prev.lease_term = prev.lease_term.max(lease_term); prev } };
            match self.store.put_if_not_exists(&manifest_path(m.manifest_id), m.encode()?).await { Ok(()) => return Ok((m, 0)),
            Err(ConditionalPutError::AlreadyExists) => continue, Err(ConditionalPutError::Other(e)) => return Err(e), } }
        Err(DbError::WriterFenced) }
    async fn commit_manifest(&self, next: &Manifest, _expected_epoch: Epoch, _expected_rev: u64) -> Result<u64, ConditionalPutError> {
        let path = manifest_path(next.manifest_id);
        let encoded = next.encode().map_err(ConditionalPutError::Other)?;
        match self.store.put_if_not_exists(&path, encoded.clone()).await {
            Ok(()) => Ok(0),
            Err(ConditionalPutError::AlreadyExists) => {
                if matches!(self.store.get(&path).await, Ok(Some(existing)) if existing == encoded) {
                    Ok(0)
                } else {
                    Err(ConditionalPutError::AlreadyExists)
                }
            }
            Err(e) => Err(e),
        }
    }
    async fn load_latest_manifest_after(&self, after_id: u64) -> DbResult<Option<Manifest>> {
        let Some(raw1) = self.store.get(&manifest_path(after_id + 1)).await? else { return Ok(None); };
        let m1 = Manifest::decode(&raw1)?;
        let Some(raw2) = self.store.get(&manifest_path(m1.manifest_id + 1)).await? else { return Ok(Some(m1)); };
        let m2 = Manifest::decode(&raw2)?;
        if self.store.get(&manifest_path(m2.manifest_id + 1)).await?.is_none() { return Ok(Some(m2)); }
        // Lagging >= 3 manifests: jump straight to the latest manifest in O(1) round trips instead of O(K) serial GETs.
        Ok(load_latest_manifest(&self.store).await?.filter(|m| m.manifest_id > after_id).or(Some(m2)))
    } async fn list_manifest_refs(&self) -> DbResult<Vec<ManifestEntryRef>> {
        let mut items: Vec<(u64, String)> = self.store.list_prefix("manifest/").await?.into_iter().filter_map(|p| parse_manifest_id(&p).map(|id| (id, p))).collect();
        items.sort_by_key(|(id, _)| *id); let mut out = Vec::with_capacity(items.len()); for (id, path) in items {
            if let Some(raw) = self.store.get(&path).await? { let m = Manifest::decode(&raw)?;
            out.push(ManifestEntryRef { manifest_id: id, writer_epoch: m.writer_epoch, lease_term: m.lease_term, object_path: path, last_flushed_wal_seq: m.last_flushed_wal_seq, last_flushed_ts: m.last_flushed_ts, content_digest: None });
            } } Ok(out) }
    async fn commit_wal_segment(&self, seg_meta: &WalEntryRef, encoded_bytes: Bytes, _expected_epoch: Epoch) -> Result<(), ConditionalPutError> {
        match self.store.put_wal(seg_meta, encoded_bytes.clone()).await {
            Ok(()) => Ok(()),
            Err(ConditionalPutError::AlreadyExists) => {
                if matches!(self.store.get(&seg_meta.object_path).await, Ok(Some(existing)) if existing == encoded_bytes) {
                    Ok(())
                } else {
                    Err(ConditionalPutError::AlreadyExists)
                }
            }
            Err(e) => Err(e),
        }
    }
    async fn list_wal_refs_after(&self, after_seq: u64) -> DbResult<Vec<WalEntryRef>> {
        let mut seqs: Vec<(u64, String)> = self.store.list_prefix("wal/").await?.into_iter().filter_map(|p| parse_wal_seq(&p).map(|s| (s, p))).filter(|(s, _)| *s > after_seq).collect();
        seqs.sort_by_key(|(s, _)| *s);
        Ok(seqs.into_iter().map(|(wal_seq, object_path)| WalEntryRef { wal_seq, writer_epoch: 0, max_ts: 0, commit_unix_ms: 0, object_path, is_fence_marker: false, content_digest: None }).collect())
        } async fn get_wal_ref(&self, seq: u64) -> DbResult<Option<WalEntryRef>> { let path = wal_path(seq);
        Ok(self.store.get(&path).await?.map(|_| WalEntryRef { wal_seq: seq, writer_epoch: 0, max_ts: 0, commit_unix_ms: 0, object_path: path, is_fence_marker: false, content_digest: None }))
        } async fn prune_wal_index_le(&self, max_wal_seq: u64, _expected_epoch: Epoch) -> DbResult<()> { self.store.prune_local_wal(max_wal_seq).await } }
