use std::collections::BTreeMap; use std::sync::Arc; use std::sync::atomic::{AtomicBool, Ordering}; use bytes::Bytes;
use serde::{Deserialize, Serialize}; use simpledb_common::{DbError, DbResult, Epoch, Lsn, TenantId}; use tokio::sync::Mutex;
use crate::coord::MetadataCommitBackend; use crate::coord::object_store::ObjectStoreMetadataBackend;
use crate::store::{ConditionalPutError, ObjectStoreClient};
pub fn manifest_path(id: u64) -> String { format!("manifest/{id:020}.manifest") }
pub fn epoch_manifest_path(epoch: Epoch, id: u64) -> String { format!("manifest/e{epoch:010}_m{id:020}.manifest") }
pub fn epoch_manifest_path_unique(epoch: Epoch, id: u64) -> String { format!("manifest/e{epoch:010}_m{id:020}_{}.manifest", ulid::Ulid::new()) }
pub fn parse_manifest_id(path: &str) -> Option<u64> { path.rsplit('/').next()?.strip_suffix(".manifest")?.parse().ok() }
pub fn parse_epoch_manifest_path(path: &str) -> Option<(Epoch, u64)> {
    let (e, id) = path.rsplit('/').next()?.strip_prefix('e')?.strip_suffix(".manifest")?.split_once("_m")?;
    Some((e.parse().ok()?, id.split('_').next()?.parse().ok()?)) }
pub fn parse_any_manifest_path(path: &str) -> Option<(Option<Epoch>, u64)> {
    parse_epoch_manifest_path(path).map(|(e, id)| (Some(e), id)).or_else(|| parse_manifest_id(path).map(|id| (None, id))) }
#[derive(Debug, Clone, Serialize, Deserialize)] pub struct SstMeta {
    pub id: String, pub path: String, pub level: u8, pub file_size: u64, pub meta_tail_offset: u64,
    pub min_user_key: Bytes, pub max_user_key: Bytes, pub min_ts: Lsn, pub max_ts: Lsn, pub entry_count: u64,
    #[serde(default)] pub tenant_bytes: BTreeMap<TenantId, u64>, }
#[derive(Debug, Clone, Serialize, Deserialize)] pub struct RetiredObject { pub path: String, pub retired_at_unix_secs: u64 }
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)] pub struct EpochWalRange { pub writer_epoch: Epoch, pub first_wal_seq: u64, pub last_wal_seq: u64 }
#[derive(Deserialize)] struct ManifestLegacy {
    manifest_id: u64, writer_epoch: Epoch, compactor_epoch: Epoch, last_flushed_wal_seq: u64, last_flushed_ts: Lsn,
    l0_ssts: Vec<SstMeta>, levels: Vec<Vec<SstMeta>>, dropped_tenants: BTreeMap<TenantId, Lsn>,
    pinned_snapshots: BTreeMap<String, Lsn>, retired_objects: Vec<RetiredObject>, lease_term: u64, min_retained_gc_ts: Lsn, }
#[derive(Deserialize)] struct ManifestV2 {
    manifest_id: u64, writer_epoch: Epoch, compactor_epoch: Epoch, last_flushed_wal_seq: u64, last_flushed_ts: Lsn,
    l0_ssts: Vec<SstMeta>, levels: Vec<Vec<SstMeta>>, dropped_tenants: BTreeMap<TenantId, Lsn>,
    pinned_snapshots: BTreeMap<String, Lsn>, retired_objects: Vec<RetiredObject>, lease_term: u64, min_retained_gc_ts: Lsn,
    prev_manifest_path: Option<String>, epoch_wal_history: Vec<EpochWalRange>, }
#[derive(Debug, Clone, Serialize, Deserialize)] pub struct Manifest {
    pub manifest_id: u64, pub writer_epoch: Epoch, pub compactor_epoch: Epoch, pub last_flushed_wal_seq: u64, pub last_flushed_ts: Lsn,
    pub l0_ssts: Vec<SstMeta>, pub levels: Vec<Vec<SstMeta>>, pub dropped_tenants: BTreeMap<TenantId, Lsn>, pub pinned_snapshots: BTreeMap<String, Lsn>,
    pub retired_objects: Vec<RetiredObject>, pub lease_term: u64, pub min_retained_gc_ts: Lsn,
    #[serde(default)] pub prev_manifest_path: Option<String>, #[serde(default)] pub epoch_wal_history: Vec<EpochWalRange>,
    #[serde(default)] pub last_flushed_unix_ms: u64, } impl Manifest {
    pub fn initial() -> Self {
        Self { manifest_id: 1, writer_epoch: 1, compactor_epoch: 1, last_flushed_wal_seq: 0, last_flushed_ts: 0, l0_ssts: Vec::new(), levels: vec![Vec::new(); 4], dropped_tenants: BTreeMap::new(), pinned_snapshots: BTreeMap::new(), retired_objects: Vec::new(), lease_term: 0, min_retained_gc_ts: 0, prev_manifest_path: None, epoch_wal_history: Vec::new(), last_flushed_unix_ms: 0 }
        } pub fn empty_replica() -> Self { Self { manifest_id: 0, writer_epoch: 0, ..Self::initial() } }
    pub fn min_pinned_lsn(&self) -> Option<Lsn> { self.pinned_snapshots.values().copied().min() }
    pub fn encode(&self) -> DbResult<Bytes> { bincode::serialize(self).map(Bytes::from).map_err(|e| DbError::Internal(format!("encode manifest: {e}"))) }
    pub fn decode(raw: &[u8]) -> DbResult<Self> { if let Ok(m) = bincode::deserialize::<Self>(raw) { return Ok(m); }
        if let Ok(v2) = bincode::deserialize::<ManifestV2>(raw) {
            return Ok(Self { manifest_id: v2.manifest_id, writer_epoch: v2.writer_epoch, compactor_epoch: v2.compactor_epoch, last_flushed_wal_seq: v2.last_flushed_wal_seq, last_flushed_ts: v2.last_flushed_ts, l0_ssts: v2.l0_ssts, levels: v2.levels, dropped_tenants: v2.dropped_tenants, pinned_snapshots: v2.pinned_snapshots, retired_objects: v2.retired_objects, lease_term: v2.lease_term, min_retained_gc_ts: v2.min_retained_gc_ts, prev_manifest_path: v2.prev_manifest_path, epoch_wal_history: v2.epoch_wal_history, last_flushed_unix_ms: 0 });
        }
        let o: ManifestLegacy = bincode::deserialize(raw).map_err(|e| DbError::Corruption(format!("decode manifest: {e}")))?;
        Ok(Self { manifest_id: o.manifest_id, writer_epoch: o.writer_epoch, compactor_epoch: o.compactor_epoch, last_flushed_wal_seq: o.last_flushed_wal_seq, last_flushed_ts: o.last_flushed_ts, l0_ssts: o.l0_ssts, levels: o.levels, dropped_tenants: o.dropped_tenants, pinned_snapshots: o.pinned_snapshots, retired_objects: o.retired_objects, lease_term: o.lease_term, min_retained_gc_ts: o.min_retained_gc_ts, prev_manifest_path: None, epoch_wal_history: Vec::new(), last_flushed_unix_ms: 0 })
        } }
pub async fn load_latest_manifest(store: &ObjectStoreClient) -> DbResult<Option<Manifest>> {
    let paths = store.list_prefix("manifest/").await?;
    let Some((_, path)) = paths.iter().filter_map(|p| parse_manifest_id(p).map(|id| (id, p))).max_by_key(|(id, _)| *id) else { return Ok(None); };
    Ok(Some(Manifest::decode(&store.get(path).await?.ok_or_else(|| DbError::Storage(format!("manifest disappeared: {path}")))?)?)) }
struct ManifestCoordState { manifest: Manifest, revision_token: u64, current_path: String }
pub struct ManifestCoordinator { backend: Arc<dyn MetadataCommitBackend>, state: Mutex<ManifestCoordState>, fenced: Arc<AtomicBool> }
impl ManifestCoordinator {
    pub async fn open_and_fence(store: ObjectStoreClient, fenced: Arc<AtomicBool>) -> DbResult<Self> { Self::open_and_fence_for_term(store, fenced, 0).await }
    pub async fn open_and_fence_for_term(store: ObjectStoreClient, fenced: Arc<AtomicBool>, lease_term: u64) -> DbResult<Self> {
        Self::open_with_backend(Arc::new(ObjectStoreMetadataBackend::new(store)), fenced, lease_term, None).await }
    pub async fn open_with_backend(backend: Arc<dyn MetadataCommitBackend>, fenced: Arc<AtomicBool>, lease_term: u64, ha_lease_id: Option<i64>) -> DbResult<Self> {
        let (m, rev) = backend.open_and_fence_manifest(lease_term, ha_lease_id).await.inspect_err(|e| { if matches!(e, DbError::WriterFenced) { fenced.store(true, Ordering::Release); } })?;
        let current_path = if backend.uses_epoch_paths() { epoch_manifest_path(m.writer_epoch, m.manifest_id) } else { manifest_path(m.manifest_id) };
        Ok(Self { backend, state: Mutex::new(ManifestCoordState { manifest: m, revision_token: rev, current_path }), fenced }) }
    pub fn backend(&self) -> &Arc<dyn MetadataCommitBackend> { &self.backend }
    pub fn is_fenced(&self) -> bool { self.fenced.load(Ordering::Acquire) }
    pub fn mark_fenced(&self) { self.fenced.store(true, Ordering::Release); }
    pub async fn current(&self) -> Manifest { self.state.lock().await.manifest.clone() }
    pub async fn update<F: FnOnce(&mut Manifest)>(&self, mutate: F) -> DbResult<Manifest> {
        self.try_update(|m| { mutate(m); true }).await?.ok_or_else(|| DbError::Internal("unconditional manifest update aborted".into())) }
    pub async fn try_update<F: FnOnce(&mut Manifest) -> bool>(&self, mutate: F) -> DbResult<Option<Manifest>> {
        if self.fenced.load(Ordering::Acquire) { return Err(DbError::WriterFenced); } let mut guard = self.state.lock().await;
        if self.fenced.load(Ordering::Acquire) { return Err(DbError::WriterFenced); }
        let (expected_epoch, expected_rev) = (guard.manifest.writer_epoch, guard.revision_token); let mut next = guard.manifest.clone();
        next.manifest_id += 1; next.prev_manifest_path = Some(guard.current_path.clone()); if !mutate(&mut next) { return Ok(None); }
        match self.backend.commit_manifest(&next, expected_epoch, expected_rev).await { Ok(new_rev) => {
            guard.current_path = if self.backend.uses_epoch_paths() { epoch_manifest_path(next.writer_epoch, next.manifest_id) } else { manifest_path(next.manifest_id) };
            guard.manifest = next.clone(); guard.revision_token = new_rev; Ok(Some(next)) }
            Err(ConditionalPutError::AlreadyExists) => { self.fenced.store(true, Ordering::Release); Err(DbError::WriterFenced) }
            Err(ConditionalPutError::Other(e)) => {
            if !matches!(self.backend.load_latest_manifest_after(guard.manifest.manifest_id).await, Ok(None)) { self.fenced.store(true, Ordering::Release); return Err(DbError::WriterFenced); }
            Err(e) } } } }
