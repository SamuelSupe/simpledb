use crate::coord::{
    ClaimedLease, LeaseBackend, LeaseWatchEvent, ManifestEntryRef, MetadataCommitBackend,
    WalEntryRef,
};
use crate::lease::{LeaseCoordinator, LeaseRecord};
use crate::manifest::{Manifest, load_latest_manifest, manifest_path, parse_manifest_id};
use crate::store::{ConditionalPutError, ObjectStoreClient};
use crate::wal::{parse_wal_seq, wal_path};
use async_trait::async_trait;
use bytes::Bytes;
use simpledb_common::{DbError, DbResult, Epoch};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch};
pub type ObjectStoreLeaseBackend = LeaseCoordinator;
#[async_trait]
impl LeaseBackend for LeaseCoordinator {
    async fn try_claim_term_only(
        &self,
        lid: String,
        url: String,
        ep: Epoch,
        ttl: u64,
    ) -> DbResult<Option<ClaimedLease>> {
        let t = Instant::now();
        Ok(
            LeaseCoordinator::try_claim_term_only(self, lid, url, ep, ttl)
                .await?
                .map(|record| ClaimedLease {
                    record,
                    backend_lease_id: None,
                    claimed_at: t,
                }),
        )
    }
    async fn try_claim_term_after(
        &self,
        exp: u64,
        lid: String,
        url: String,
        ep: Epoch,
        ttl: u64,
    ) -> DbResult<Option<ClaimedLease>> {
        if self.latest_claimed_term().await? != exp {
            return Ok(None);
        }
        let t = Instant::now();
        Ok(
            LeaseCoordinator::try_claim_specific_term(self, exp + 1, lid, url, ep, ttl)
                .await?
                .map(|record| ClaimedLease {
                    record,
                    backend_lease_id: None,
                    claimed_at: t,
                }),
        )
    }
    async fn publish_lease(&self, c: &mut ClaimedLease) -> DbResult<bool> {
        let t = Instant::now();
        c.record.lease_seq = c.record.lease_seq.max(2);
        let ok = LeaseCoordinator::publish_lease(self, &c.record).await?;
        if ok {
            c.claimed_at = t;
        }
        Ok(ok)
    }
    async fn renew_lease(&self, c: &mut ClaimedLease, ep: Epoch) -> DbResult<bool> {
        LeaseCoordinator::renew_lease(self, &mut c.record, ep).await
    }
    async fn revoke_lease(&self, _: &ClaimedLease) -> DbResult<()> {
        Ok(())
    }
    async fn read_published_lease(&self) -> DbResult<Option<LeaseRecord>> {
        LeaseCoordinator::read_published_lease(self).await
    }
    async fn read_lease(&self) -> DbResult<Option<LeaseRecord>> {
        LeaseCoordinator::read_lease(self).await
    }
    async fn watch_published_lease(
        &self,
        mut shutdown_rx: watch::Receiver<bool>,
    ) -> DbResult<watch::Receiver<Option<LeaseRecord>>> {
        let (tx, rx) = watch::channel(
            LeaseCoordinator::read_published_lease(self)
                .await
                .ok()
                .flatten(),
        );
        let coord = self.clone();
        tokio::spawn(async move {
            let mut tk = tokio::time::interval(Duration::from_millis(250));
            tk.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! { r = shutdown_rx.changed() => if r.is_err() || *shutdown_rx.borrow() { break; },
                _ = tk.tick() => if let Ok(next) = LeaseCoordinator::read_published_lease(&coord).await && *tx.borrow() != next { let _ = tx.send(next); } }
            }
        });
        Ok(rx)
    }
    async fn subscribe_failover_trigger(
        &self,
        _: watch::Receiver<bool>,
    ) -> DbResult<Option<mpsc::Receiver<LeaseWatchEvent>>> {
        Ok(None)
    }
}
#[derive(Clone)]
pub struct ObjectStoreMetadataBackend {
    store: ObjectStoreClient,
}
impl ObjectStoreMetadataBackend {
    pub fn new(store: ObjectStoreClient) -> Self {
        Self { store }
    }
}
#[async_trait]
impl MetadataCommitBackend for ObjectStoreMetadataBackend {
    async fn load_latest_manifest(&self) -> DbResult<Option<Manifest>> {
        load_latest_manifest(&self.store).await
    }
    async fn open_and_fence_manifest(
        &self,
        lease_term: u64,
        _: Option<i64>,
    ) -> DbResult<(Manifest, u64)> {
        for _ in 0..8 {
            let m = match load_latest_manifest(&self.store).await? {
                None => Manifest {
                    lease_term,
                    ..Manifest::initial()
                },
                Some(mut prev) => {
                    if prev.lease_term > 0 && lease_term < prev.lease_term {
                        return Err(DbError::WriterFenced);
                    }
                    prev.prev_manifest_path = Some(manifest_path(prev.manifest_id));
                    prev.manifest_id += 1;
                    prev.writer_epoch += 1;
                    prev.lease_term = prev.lease_term.max(lease_term);
                    prev
                }
            };
            match self
                .store
                .put_if_not_exists(&manifest_path(m.manifest_id), m.encode()?)
                .await
            {
                Ok(()) => return Ok((m, 0)),
                Err(ConditionalPutError::AlreadyExists) => continue,
                Err(ConditionalPutError::Other(e)) => return Err(e),
            }
        }
        Err(DbError::WriterFenced)
    }
    async fn commit_manifest(
        &self,
        next: &Manifest,
        _: Epoch,
        _: u64,
    ) -> Result<u64, ConditionalPutError> {
        let (path, enc) = (
            manifest_path(next.manifest_id),
            next.encode().map_err(ConditionalPutError::Other)?,
        );
        match self.store.put_if_not_exists(&path, enc.clone()).await {
            Ok(()) => Ok(0),
            Err(ConditionalPutError::AlreadyExists) if matches!(self.store.get(&path).await, Ok(Some(ex)) if ex == enc) => {
                Ok(0)
            }
            Err(e) => Err(e),
        }
    }
    async fn load_latest_manifest_after(&self, after_id: u64) -> DbResult<Option<Manifest>> {
        let Some(r1) = self.store.get(&manifest_path(after_id + 1)).await? else {
            return Ok(None);
        };
        let m1 = Manifest::decode(&r1)?;
        let Some(r2) = self.store.get(&manifest_path(m1.manifest_id + 1)).await? else {
            return Ok(Some(m1));
        };
        let m2 = Manifest::decode(&r2)?;
        if self
            .store
            .get(&manifest_path(m2.manifest_id + 1))
            .await?
            .is_none()
        {
            return Ok(Some(m2));
        }
        Ok(load_latest_manifest(&self.store)
            .await?
            .filter(|m| m.manifest_id > after_id)
            .or(Some(m2)))
    }
    async fn list_manifest_refs(&self) -> DbResult<Vec<ManifestEntryRef>> {
        use futures::stream::{self, StreamExt};
        let mut items: Vec<_> = self
            .store
            .list_prefix("manifest/")
            .await?
            .into_iter()
            .filter_map(|p| parse_manifest_id(&p).map(|id| (id, p)))
            .collect();
        items.sort_by_key(|(id, _)| *id);
        stream::iter(items)
            .map(|(id, path)| {
                let s = self.store.clone();
                async move {
                    let Some(raw) = s.get(&path).await? else {
                        return Ok(None);
                    };
                    let m = Manifest::decode(&raw)?;
                    Ok(Some(ManifestEntryRef {
                        manifest_id: id,
                        writer_epoch: m.writer_epoch,
                        lease_term: m.lease_term,
                        object_path: path,
                        last_flushed_wal_seq: m.last_flushed_wal_seq,
                        last_flushed_ts: m.last_flushed_ts,
                        content_digest: None,
                    }))
                }
            })
            .buffered(16)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<DbResult<Vec<_>>>()
            .map(|v| v.into_iter().flatten().collect())
    }
    async fn commit_wal_segment(
        &self,
        seg: &WalEntryRef,
        enc: Bytes,
        _: Epoch,
    ) -> Result<(), ConditionalPutError> {
        match self.store.put_wal(seg, enc.clone()).await {
            Ok(()) => Ok(()),
            Err(ConditionalPutError::AlreadyExists) if matches!(self.store.get(&seg.object_path).await, Ok(Some(ex)) if ex == enc) => {
                Ok(())
            }
            Err(e) => Err(e),
        }
    }
    async fn list_wal_refs_after(&self, after_seq: u64) -> DbResult<Vec<WalEntryRef>> {
        let mut seqs: Vec<_> = self
            .store
            .list_prefix("wal/")
            .await?
            .into_iter()
            .filter_map(|p| parse_wal_seq(&p).map(|s| (s, p)))
            .filter(|(s, _)| *s > after_seq)
            .collect();
        seqs.sort_by_key(|(s, _)| *s);
        Ok(seqs
            .into_iter()
            .map(|(wal_seq, object_path)| WalEntryRef {
                wal_seq,
                writer_epoch: 0,
                max_ts: 0,
                commit_unix_ms: 0,
                object_path,
                is_fence_marker: false,
                content_digest: None,
            })
            .collect())
    }
    async fn get_wal_ref(&self, seq: u64) -> DbResult<Option<WalEntryRef>> {
        let p = wal_path(seq);
        Ok(self.store.get(&p).await?.map(|_| WalEntryRef {
            wal_seq: seq,
            writer_epoch: 0,
            max_ts: 0,
            commit_unix_ms: 0,
            object_path: p,
            is_fence_marker: false,
            content_digest: None,
        }))
    }
    async fn prune_wal_index_le(&self, max_wal_seq: u64, _: Epoch) -> DbResult<()> {
        self.store.prune_local_wal(max_wal_seq).await
    }
}
