mod deadline;
pub use deadline::LeaseDeadline;
#[cfg(feature = "etcd")]
pub mod etcd;
pub mod object_store;
use crate::lease::LeaseRecord;
use crate::manifest::Manifest;
use crate::store::{ConditionalPutError, ObjectStoreClient};
use async_trait::async_trait;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use simpledb_common::config::{CoordinatorConfig, EtcdConfig, EtcdCoordMode, ObjectStoreConfig};
use simpledb_common::{DbError, DbResult, Epoch, Lsn};
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::{mpsc, watch};
#[derive(Debug, Clone)]
pub struct ClaimedLease {
    pub record: LeaseRecord,
    pub backend_lease_id: Option<i64>,
    pub claimed_at: Instant,
}
#[derive(Debug, Clone)]
pub enum LeaseWatchEvent {
    Updated(LeaseRecord),
    ExpiredOrDeleted,
}
#[async_trait]
pub trait LeaseBackend: Send + Sync {
    async fn try_claim_term_only(
        &self,
        leader_id: String,
        advertise_url: String,
        writer_epoch: Epoch,
        ttl_ms: u64,
    ) -> DbResult<Option<ClaimedLease>>;
    async fn try_claim_term_after(
        &self,
        _expected_term: u64,
        leader_id: String,
        advertise_url: String,
        writer_epoch: Epoch,
        ttl_ms: u64,
    ) -> DbResult<Option<ClaimedLease>> {
        self.try_claim_term_only(leader_id, advertise_url, writer_epoch, ttl_ms)
            .await
    }
    async fn publish_lease(&self, claimed: &mut ClaimedLease) -> DbResult<bool>;
    async fn try_claim_next_term(
        &self,
        leader_id: String,
        advertise_url: String,
        writer_epoch: Epoch,
        ttl_ms: u64,
    ) -> DbResult<Option<ClaimedLease>> {
        let Some(mut claimed) = self
            .try_claim_term_only(leader_id, advertise_url, writer_epoch, ttl_ms)
            .await?
        else {
            return Ok(None);
        };
        if !self.publish_lease(&mut claimed).await? {
            let _ = self.revoke_lease(&claimed).await;
            return Ok(None);
        }
        Ok(Some(claimed))
    }
    async fn renew_lease(&self, claimed: &mut ClaimedLease, writer_epoch: Epoch) -> DbResult<bool>;
    fn fence_deadline(&self, _claimed: &ClaimedLease) -> Option<Instant> {
        None
    }
    fn shared_fence_deadline(&self, _claimed: &ClaimedLease) -> Option<Arc<LeaseDeadline>> {
        None
    }
    async fn revoke_lease(&self, claimed: &ClaimedLease) -> DbResult<()>;
    async fn read_published_lease(&self) -> DbResult<Option<LeaseRecord>>;
    async fn read_lease(&self) -> DbResult<Option<LeaseRecord>>;
    async fn watch_published_lease(
        &self,
        shutdown_rx: watch::Receiver<bool>,
    ) -> DbResult<watch::Receiver<Option<LeaseRecord>>>;
    async fn subscribe_failover_trigger(
        &self,
        shutdown_rx: watch::Receiver<bool>,
    ) -> DbResult<Option<mpsc::Receiver<LeaseWatchEvent>>>;
}
#[inline]
pub fn blob_digest(data: &[u8]) -> u64 {
    ((crc32fast::hash(data) as u64) << 32) ^ simpledb_common::fnv1a_64(data)
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WalEntryRef {
    pub wal_seq: u64,
    pub writer_epoch: Epoch,
    pub max_ts: Lsn,
    pub commit_unix_ms: u64,
    pub object_path: String,
    #[serde(default)]
    pub is_fence_marker: bool,
    #[serde(default)]
    pub content_digest: Option<u64>,
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ManifestEntryRef {
    pub manifest_id: u64,
    pub writer_epoch: Epoch,
    pub lease_term: u64,
    pub object_path: String,
    pub last_flushed_wal_seq: u64,
    pub last_flushed_ts: Lsn,
    #[serde(default)]
    pub content_digest: Option<u64>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CoordBootstrapReport {
    pub writer_epoch: Epoch,
    pub manifest_id: u64,
    pub manifests_registered: usize,
    pub wals_registered: usize,
    pub latest_wal_seq: u64,
}
#[async_trait]
pub trait WalUploadBackend: Send + Sync {
    async fn upload(
        &self,
        entry: &WalEntryRef,
        bytes: Bytes,
        epoch: Epoch,
    ) -> Result<WalEntryRef, ConditionalPutError>;
    async fn publish(
        &self,
        uploaded: &WalEntryRef,
        epoch: Epoch,
    ) -> Result<(), ConditionalPutError>;
}
#[derive(Default)]
pub struct ArchiveProgress {
    pub archived: usize,
    pub remaining: usize,
}
#[async_trait]
pub trait ReplicatedWal: Send + Sync {
    async fn check_members(&self) -> DbResult<()>;
    fn configure_voters(
        &self,
        _cfg: &simpledb_common::config::WalVoters,
        _enable: bool,
    ) -> DbResult<()> {
        Err(DbError::Storage(
            "dedicated WAL voters require etcd full".into(),
        ))
    }
    fn stage(&self, _entry: &WalEntryRef, _bytes: Bytes, _epoch: Epoch) {}
    async fn publish_prefix(&self, _epoch: Epoch, _barrier: bool) -> DbResult<()> {
        Ok(())
    }
    async fn replicate(
        &self,
        entry: &WalEntryRef,
        bytes: Bytes,
        epoch: Epoch,
    ) -> Result<(), ConditionalPutError>;
    async fn read_pending(&self, seq: u64, path: &str) -> DbResult<Option<Bytes>>;
    async fn archive(&self, epoch: Epoch) -> DbResult<ArchiveProgress>;
}
pub(crate) async fn read_wal(
    store: &ObjectStoreClient,
    meta: Option<&dyn MetadataCommitBackend>,
    seq: u64,
    path: &str,
) -> DbResult<Option<Bytes>> {
    if path.ends_with(crate::wal_archive::PENDING_SUFFIX) {
        meta.and_then(|m| m.replicated_backend())
            .ok_or_else(|| {
                DbError::Storage("pending WAL requires the full etcd coordinator".into())
            })?
            .read_pending(seq, path)
            .await
    } else {
        store.get_wal(path).await
    }
}
#[async_trait]
pub trait MetadataCommitBackend: Send + Sync {
    fn uses_epoch_paths(&self) -> bool {
        false
    }
    fn replicated_backend(&self) -> Option<&dyn ReplicatedWal> {
        None
    }
    async fn pitr_barrier(&self) -> DbResult<()> {
        Ok(())
    }
    fn wal_upload_backend(&self) -> Option<&dyn WalUploadBackend> {
        None
    }
    async fn load_latest_manifest(&self) -> DbResult<Option<Manifest>>;
    async fn open_and_fence_manifest(
        &self,
        lease_term: u64,
        ha_lease_id: Option<i64>,
    ) -> DbResult<(Manifest, u64)>;
    async fn commit_manifest(
        &self,
        next: &Manifest,
        expected_epoch: Epoch,
        expected_rev: u64,
    ) -> Result<u64, ConditionalPutError>;
    async fn load_latest_manifest_after(&self, after_id: u64) -> DbResult<Option<Manifest>>;
    async fn list_manifest_refs(&self) -> DbResult<Vec<ManifestEntryRef>>;
    async fn commit_wal_segment(
        &self,
        seg_meta: &WalEntryRef,
        encoded_bytes: Bytes,
        expected_epoch: Epoch,
    ) -> Result<(), ConditionalPutError>;
    async fn list_wal_refs_after(&self, after_seq: u64) -> DbResult<Vec<WalEntryRef>>;
    async fn get_wal_ref(&self, seq: u64) -> DbResult<Option<WalEntryRef>>;
    async fn prune_wal_index_le(&self, max_wal_seq: u64, expected_epoch: Epoch) -> DbResult<()>;
    async fn prune_manifest_index_le(
        &self,
        _max_manifest_id: u64,
        _expected_epoch: Epoch,
    ) -> DbResult<()> {
        Ok(())
    }
    async fn metadata_heads(&self) -> DbResult<Option<(u64, u64)>> {
        Ok(None)
    }
    async fn watch_metadata_notify(
        &self,
        _shutdown_rx: watch::Receiver<bool>,
    ) -> DbResult<Option<mpsc::Receiver<()>>> {
        Ok(None)
    }
}
pub async fn build_lease_backend(
    coord_cfg: &CoordinatorConfig,
    store_cfg: Option<&ObjectStoreConfig>,
) -> DbResult<Arc<dyn LeaseBackend>> {
    match coord_cfg {
        CoordinatorConfig::ObjectStore => Ok(Arc::new(object_store::ObjectStoreLeaseBackend::new(
            ObjectStoreClient::new(store_cfg.ok_or_else(|| {
                DbError::Storage("object_store config required for ObjectStore coordinator".into())
            })?)?,
        ))),
        CoordinatorConfig::Etcd(ec) => {
            #[cfg(feature = "etcd")]
            {
                Ok(Arc::new(etcd::EtcdLeaseBackend::connect(ec.clone()).await?))
            }
            #[cfg(not(feature = "etcd"))]
            {
                let _ = ec;
                Err(DbError::Storage("etcd coordinator requested, but simpledb-storage was compiled without the `etcd` feature".into()))
            }
        }
    }
}
pub async fn build_metadata_backend(
    coord_cfg: &CoordinatorConfig,
    store: ObjectStoreClient,
) -> DbResult<Arc<dyn MetadataCommitBackend>> {
    match coord_cfg {
        CoordinatorConfig::ObjectStore => Ok(Arc::new(
            object_store::ObjectStoreMetadataBackend::new(store),
        )),
        CoordinatorConfig::Etcd(ec) => match ec.mode {
            EtcdCoordMode::LeaseOnly => Ok(Arc::new(
                object_store::ObjectStoreMetadataBackend::new(store),
            )),
            EtcdCoordMode::Full => {
                #[cfg(feature = "etcd")]
                {
                    Ok(Arc::new(
                        etcd::EtcdMetadataBackend::connect(ec.clone(), store).await?,
                    ))
                }
                #[cfg(not(feature = "etcd"))]
                {
                    let _ = ec;
                    Err(DbError::Storage("etcd full coordinator requested, but simpledb-storage was compiled without the `etcd` feature".into()))
                }
            }
        },
    }
}
pub async fn bootstrap_etcd_from_object_store(
    store_cfg: &ObjectStoreConfig,
    etcd_cfg: &EtcdConfig,
    force: bool,
) -> DbResult<CoordBootstrapReport> {
    #[cfg(feature = "etcd")]
    {
        etcd::bootstrap_etcd_from_object_store_impl(store_cfg, etcd_cfg, force).await
    }
    #[cfg(not(feature = "etcd"))]
    {
        let _ = (store_cfg, etcd_cfg, force);
        Err(DbError::Storage(
            "coord-bootstrap requires simpledb-storage compiled with the `etcd` feature".into(),
        ))
    }
}
