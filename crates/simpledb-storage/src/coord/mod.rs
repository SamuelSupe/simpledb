mod deadline;
pub use deadline::LeaseDeadline;
#[cfg(feature = "etcd")]
pub mod etcd;
pub mod object_store;
use crate::lease::LeaseRecord as Lr;
use crate::manifest::Manifest as Mf;
use crate::prelude::*;
use crate::store::{ConditionalPutError as Cpe, ObjectStoreClient as Osc};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use simpledb_common::config::{CoordinatorConfig as Ccfg, EtcdConfig as Ec, EtcdCoordMode, ObjectStoreConfig as Ocfg};
use tokio::sync::{mpsc, watch};
def_struct! {
    #[derive(Debug, Clone)]
    pub struct ClaimedLease { pub record: Lr, pub backend_lease_id: Option<i64>, pub claimed_at: Instant }
    #[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
    pub struct WalEntryRef {
        pub wal_seq: u64, pub writer_epoch: Epoch, pub max_ts: Lsn, pub commit_unix_ms: u64,
        pub object_path: String, #[serde(default)] pub is_fence_marker: bool,
        #[serde(default)] pub content_digest: Option<u64>,
    }
    #[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
    pub struct ManifestEntryRef {
        pub manifest_id: u64, pub writer_epoch: Epoch, pub lease_term: u64, pub object_path: String,
        pub last_flushed_wal_seq: u64, pub last_flushed_ts: Lsn,
        #[serde(default)] pub content_digest: Option<u64>,
    }
    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct CoordBootstrapReport {
        pub writer_epoch: Epoch, pub manifest_id: u64, pub manifests_registered: usize, pub wals_registered: usize, pub latest_wal_seq: u64,
    }
    #[derive(Default)]
    pub struct ArchiveProgress { pub archived: usize, pub remaining: usize }
}
def_enum! {
    #[derive(Debug, Clone)]
    pub enum LeaseWatchEvent { Updated(Lr), ExpiredOrDeleted }
}
def_fns! {
    pub fn blob_digest(data: &[u8]) -> u64 { ((crc32fast::hash(data) as u64) << 32) ^ simpledb_common::fnv1a_64(data) }
    pub(crate) async fn read_wal(store: &Osc, meta: Option<&dyn MetadataCommitBackend>, seq: u64, path: &str) -> R<Option<B>> {
        if path.ends_with(crate::wal_archive::PENDING_SUFFIX) {
            meta.and_then(|m| m.replicated_backend()).ok_or_else(|| sto("pending WAL requires full etcd coordinator"))?.read_pending(seq, path).await
        } else { store.get_wal(path).await }
    }
}
impl WalEntryRef {
    def_fns! {
        pub(crate) fn new(wal_seq: u64, writer_epoch: Epoch, max_ts: Lsn, commit_unix_ms: u64, object_path: String, is_fence_marker: bool, content_digest: Option<u64>) -> Self {
            Self { wal_seq, writer_epoch, max_ts, commit_unix_ms, object_path, is_fence_marker, content_digest }
        }
        pub(crate) fn bare(seq: u64, path: String) -> Self { Self::new(seq, 0, 0, 0, path, false, None) }
    }
}
impl ManifestEntryRef {
    def_fns! {
        pub(crate) fn from_manifest(manifest_id: u64, m: &Mf, object_path: String, content_digest: Option<u64>) -> Self {
            Self { manifest_id, writer_epoch: m.writer_epoch, lease_term: m.lease_term, object_path, last_flushed_wal_seq: m.last_flushed_wal_seq, last_flushed_ts: m.last_flushed_ts, content_digest }
        }
    }
}
#[async_trait]
pub trait LeaseBackend: Send + Sync {
    async fn try_claim_term_only(&self, lid: String, url: String, ep: Epoch, ttl: u64) -> R<Option<ClaimedLease>>;
    async fn try_claim_term_after(&self, _exp: u64, lid: String, url: String, ep: Epoch, ttl: u64) -> R<Option<ClaimedLease>> { self.try_claim_term_only(lid, url, ep, ttl).await }
    fn stop_keeper_sync(&self, _c: &ClaimedLease) {}
    async fn publish_lease(&self, c: &mut ClaimedLease) -> R<bool>;
    async fn try_claim_next_term(&self, lid: String, url: String, ep: Epoch, ttl: u64) -> R<Option<ClaimedLease>> {
        struct ClaimCancelGuard<'a, T: LeaseBackend + ?Sized>(&'a T, Option<ClaimedLease>);
        impl<T: LeaseBackend + ?Sized> Drop for ClaimCancelGuard<'_, T> {
            fn drop(&mut self) { if let Some(c) = self.1.take() { self.0.stop_keeper_sync(&c); } }
        }
        let c = some_or!(self.try_claim_term_only(lid, url, ep, ttl).await? => return Ok(None)); let mut guard = ClaimCancelGuard(self, Some(c));
        match self.publish_lease(guard.1.as_mut().unwrap()).await {
            Ok(true) => Ok(guard.1.take()),
            Ok(false) => { let c = guard.1.take().unwrap(); self.stop_keeper_sync(&c); let _ = self.revoke_lease(&c).await; Ok(None) }
            Err(e) => { let c = guard.1.take().unwrap(); self.stop_keeper_sync(&c); let _ = self.revoke_lease(&c).await; Err(e) }
        }
    }
    async fn renew_lease(&self, c: &mut ClaimedLease, ep: Epoch) -> R<bool>;
    fn fence_deadline(&self, _c: &ClaimedLease) -> Option<Instant> { None }
    fn shared_fence_deadline(&self, _c: &ClaimedLease) -> Option<Arc<LeaseDeadline>> { None }
    async fn revoke_lease(&self, c: &ClaimedLease) -> R<()>;
    async fn read_published_lease(&self) -> R<Option<Lr>>;
    async fn read_lease(&self) -> R<Option<Lr>>;
    async fn watch_published_lease(&self, srx: watch::Receiver<bool>) -> R<watch::Receiver<Option<Lr>>>;
    async fn subscribe_failover_trigger(&self, srx: watch::Receiver<bool>) -> R<Option<mpsc::Receiver<LeaseWatchEvent>>>;
}
#[async_trait]
pub trait WalUploadBackend: Send + Sync {
    async fn upload(&self, entry: &WalEntryRef, bytes: B, ep: Epoch) -> Result<WalEntryRef, Cpe>;
    async fn publish(&self, uploaded: &WalEntryRef, ep: Epoch) -> Result<(), Cpe>;
}
#[async_trait]
pub trait ReplicatedWal: Send + Sync {
    async fn check_members(&self) -> R<()>;
    fn configure_voters(&self, _cfg: &simpledb_common::config::WalVoters, _en: bool) -> R<()> { Err(sto("dedicated WAL voters require etcd full")) }
    fn stage(&self, _e: &WalEntryRef, _b: B, _ep: Epoch) -> bool { false }
    async fn publish_prefix(&self, _ep: Epoch, _bar: bool) -> R<()> { Ok(()) }
    async fn replicate(&self, e: &WalEntryRef, b: B, ep: Epoch) -> Result<(), Cpe>;
    /// Revalidate the local writer before a pending-WAL proposal is resent.
    /// A lost reply still requires read-only outcome resolution.
    async fn replicate_guarded(&self, e: &WalEntryRef, b: B, ep: Epoch, _can_send: &(dyn Fn() -> bool + Sync)) -> Result<(), Cpe> {
        self.replicate(e, b, ep).await
    }
    fn record_metrics(&self, _out: &mut crate::WalCommitMetrics) {}
    /// Last observed unarchived batches after successful page publications, and the oldest
    /// age at scan time. Only a pacing hint. Publication is always guarded by the WAL CAS.
    fn archive_backlog(&self) -> (u64, u64) { (0, 0) }
    async fn read_pending(&self, seq: u64, path: &str) -> R<Option<B>>;
    fn supports_pending_runs(&self) -> bool { false }
    /// Read a bounded contiguous pending prefix at one revision. None asks
    /// the caller to resolve each slot again (e.g. archive publication raced).
    async fn read_pending_run(&self, _refs: &[WalEntryRef]) -> R<Option<Vec<B>>> { Ok(None) }
    async fn archive(&self, ep: Epoch) -> R<ArchiveProgress>;
}
#[async_trait]
pub trait MetadataCommitBackend: Send + Sync {
    fn uses_epoch_paths(&self) -> bool { false }
    fn replicated_backend(&self) -> Option<&dyn ReplicatedWal> { None }
    fn dr_committer(&self) -> Option<&crate::dr::DrStreamCommitter> { None }
    fn configure_dr(&self, _committer: crate::dr::DrStreamCommitter) -> R<()> { Ok(()) }
    async fn pitr_barrier(&self) -> R<()> { Ok(()) }
    fn wal_upload_backend(&self) -> Option<&dyn WalUploadBackend> { None }
    async fn load_latest_manifest(&self) -> R<Option<Mf>>;
    async fn open_and_fence_manifest(&self, term: u64, lid: Option<i64>) -> R<(Mf, u64)>;
    async fn commit_manifest(&self, next: &Mf, ep: Epoch, rev: u64) -> Result<u64, Cpe>;
    async fn load_latest_manifest_after(&self, after: u64) -> R<Option<Mf>>;
    async fn list_manifest_refs(&self) -> R<Vec<ManifestEntryRef>>;
    async fn commit_wal_segment(&self, seg: &WalEntryRef, enc: B, ep: Epoch) -> Result<(), Cpe>;
    async fn list_wal_refs_after(&self, after: u64) -> R<Vec<WalEntryRef>>;
    async fn get_wal_ref(&self, seq: u64) -> R<Option<WalEntryRef>>;
    async fn prune_wal_index_le(&self, max_seq: u64, ep: Epoch) -> R<()>;
    async fn prune_manifest_index_le(&self, _max_id: u64, _ep: Epoch) -> R<()> { Ok(()) }
    async fn metadata_heads(&self) -> R<Option<(u64, u64)>> { Ok(None) }
    async fn watch_metadata_notify(&self, _srx: watch::Receiver<bool>) -> R<Option<mpsc::Receiver<()>>> { Ok(None) }
}
def_fns! {
    pub async fn build_lease_backend(coord: &Ccfg, cfg: Option<&Ocfg>) -> R<Arc<dyn LeaseBackend>> {
        match coord {
            Ccfg::ObjectStore => {
                let c = cfg.ok_or_else(|| sto("object_store config required"))?;
                Ok(Arc::new(object_store::ObjectStoreLeaseBackend::new(Osc::new(c)?)))
            }
            Ccfg::Etcd(ec) => {
                #[cfg(feature = "etcd")]
                { Ok(Arc::new(etcd::EtcdLeaseBackend::connect(ec.clone()).await?)) }
                #[cfg(not(feature = "etcd"))]
                { let _ = ec; Err(sto("etcd coordinator requires the `etcd` feature")) }
            }
        }
    }
    pub async fn build_metadata_backend(coord: &Ccfg, store: Osc) -> R<Arc<dyn MetadataCommitBackend>> {
        match coord {
            Ccfg::ObjectStore | Ccfg::Etcd(Ec { mode: EtcdCoordMode::LeaseOnly, .. }) => {
                Ok(Arc::new(object_store::ObjectStoreMetadataBackend::new(store)))
            }
            Ccfg::Etcd(ec) => {
                #[cfg(feature = "etcd")]
                { Ok(Arc::new(etcd::EtcdMetadataBackend::connect(ec.clone(), store).await?)) }
                #[cfg(not(feature = "etcd"))]
                { let _ = ec; Err(sto("etcd full coordinator requires the `etcd` feature")) }
            }
        }
    }
    pub async fn bootstrap_etcd_from_object_store(src: &Ocfg, etcd: &Ec, force: bool) -> R<CoordBootstrapReport> {
        #[cfg(feature = "etcd")]
        { etcd::bootstrap_etcd_from_object_store_impl(src, etcd, force).await }
        #[cfg(not(feature = "etcd"))]
        { let _ = (src, etcd, force); Err(sto("coord-bootstrap requires `etcd` feature")) }
    }
}
