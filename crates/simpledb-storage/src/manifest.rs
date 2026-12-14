use crate::coord::MetadataCommitBackend;
use crate::coord::object_store::ObjectStoreMetadataBackend;
use crate::store::{ConditionalPutError, ObjectStoreClient};
use bytes::{BufMut, Bytes, BytesMut};
use serde::{Deserialize, Serialize};
use simpledb_common::{DbError, DbResult, Epoch, Lsn, TenantId};
use std::collections::BTreeMap;
use std::io::Cursor;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use tokio::sync::Mutex;
const MANIFEST_MAGIC: &[u8; 8] = b"SMDBMNF2";
pub fn manifest_path(id: u64) -> String {
    format!("manifest/{id:020}.manifest")
}
pub fn epoch_manifest_path(epoch: Epoch, id: u64) -> String {
    format!("manifest/e{epoch:010}_m{id:020}.manifest")
}
pub fn epoch_manifest_path_unique(epoch: Epoch, id: u64) -> String {
    format!(
        "manifest/e{epoch:010}_m{id:020}_{}.manifest",
        ulid::Ulid::new()
    )
}
pub fn parse_manifest_id(path: &str) -> Option<u64> {
    path.rsplit('/')
        .next()?
        .strip_suffix(".manifest")?
        .parse()
        .ok()
}
pub fn parse_epoch_manifest_path(path: &str) -> Option<(Epoch, u64)> {
    let (e, id) = path
        .rsplit('/')
        .next()?
        .strip_prefix('e')?
        .strip_suffix(".manifest")?
        .split_once("_m")?;
    Some((e.parse().ok()?, id.split('_').next()?.parse().ok()?))
}
pub fn parse_any_manifest_path(path: &str) -> Option<(Option<Epoch>, u64)> {
    parse_epoch_manifest_path(path)
        .map(|(e, id)| (Some(e), id))
        .or_else(|| parse_manifest_id(path).map(|id| (None, id)))
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SstMeta {
    pub id: String,
    pub path: String,
    pub level: u8,
    pub file_size: u64,
    pub meta_tail_offset: u64,
    pub min_user_key: Bytes,
    pub max_user_key: Bytes,
    pub min_ts: Lsn,
    pub max_ts: Lsn,
    pub entry_count: u64,
    #[serde(default)]
    pub tenant_bytes: BTreeMap<TenantId, u64>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RetiredObject {
    pub path: String,
    pub retired_at_unix_secs: u64,
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct EpochWalRange {
    pub writer_epoch: Epoch,
    pub first_wal_seq: u64,
    pub last_wal_seq: u64,
}
#[derive(Deserialize)]
struct ManifestBase {
    manifest_id: u64,
    writer_epoch: Epoch,
    compactor_epoch: Epoch,
    last_flushed_wal_seq: u64,
    last_flushed_ts: Lsn,
    l0_ssts: Vec<SstMeta>,
    levels: Vec<Vec<SstMeta>>,
    dropped_tenants: BTreeMap<TenantId, Lsn>,
    pinned_snapshots: BTreeMap<String, Lsn>,
    retired_objects: Vec<RetiredObject>,
    lease_term: u64,
    min_retained_gc_ts: Lsn,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Manifest {
    pub manifest_id: u64,
    pub writer_epoch: Epoch,
    pub compactor_epoch: Epoch,
    pub last_flushed_wal_seq: u64,
    pub last_flushed_ts: Lsn,
    pub l0_ssts: Vec<SstMeta>,
    pub levels: Vec<Vec<SstMeta>>,
    pub dropped_tenants: BTreeMap<TenantId, Lsn>,
    pub pinned_snapshots: BTreeMap<String, Lsn>,
    pub retired_objects: Vec<RetiredObject>,
    pub lease_term: u64,
    pub min_retained_gc_ts: Lsn,
    #[serde(default)]
    pub prev_manifest_path: Option<String>,
    #[serde(default)]
    pub epoch_wal_history: Vec<EpochWalRange>,
    #[serde(default)]
    pub last_flushed_unix_ms: u64,
}
fn de_exact<T: serde::de::DeserializeOwned>(raw: &[u8]) -> Option<T> {
    let mut cur = Cursor::new(raw);
    let val = bincode::deserialize_from(&mut cur).ok()?;
    (cur.position() == raw.len() as u64).then_some(val)
}
impl Manifest {
    fn from_base(
        b: ManifestBase,
        prev_manifest_path: Option<String>,
        epoch_wal_history: Vec<EpochWalRange>,
    ) -> Self {
        Self {
            manifest_id: b.manifest_id,
            writer_epoch: b.writer_epoch,
            compactor_epoch: b.compactor_epoch,
            last_flushed_wal_seq: b.last_flushed_wal_seq,
            last_flushed_ts: b.last_flushed_ts,
            l0_ssts: b.l0_ssts,
            levels: b.levels,
            dropped_tenants: b.dropped_tenants,
            pinned_snapshots: b.pinned_snapshots,
            retired_objects: b.retired_objects,
            lease_term: b.lease_term,
            min_retained_gc_ts: b.min_retained_gc_ts,
            prev_manifest_path,
            epoch_wal_history,
            last_flushed_unix_ms: 0,
        }
    }
    pub fn initial() -> Self {
        Self {
            manifest_id: 1,
            writer_epoch: 1,
            compactor_epoch: 1,
            last_flushed_wal_seq: 0,
            last_flushed_ts: 0,
            l0_ssts: Vec::new(),
            levels: vec![Vec::new(); 4],
            dropped_tenants: BTreeMap::new(),
            pinned_snapshots: BTreeMap::new(),
            retired_objects: Vec::new(),
            lease_term: 0,
            min_retained_gc_ts: 0,
            prev_manifest_path: None,
            epoch_wal_history: Vec::new(),
            last_flushed_unix_ms: 0,
        }
    }
    pub fn empty_replica() -> Self {
        Self {
            manifest_id: 0,
            writer_epoch: 0,
            ..Self::initial()
        }
    }
    pub fn min_pinned_lsn(&self) -> Option<Lsn> {
        self.pinned_snapshots.values().copied().min()
    }
    pub(crate) fn merge_drops(&mut self, drops: impl IntoIterator<Item = (TenantId, Lsn)>) {
        for (tid, dlsn) in drops {
            self.dropped_tenants
                .entry(tid)
                .and_modify(|c| *c = (*c).min(dlsn))
                .or_insert(dlsn);
        }
    }
    // BUG-66: frame new manifests with magic + CRC32, and enforce exact byte consumption on all legacy tiers.
    pub fn encode(&self) -> DbResult<Bytes> {
        let body = bincode::serialize(self)
            .map_err(|e| DbError::Internal(format!("encode manifest: {e}")))?;
        let mut out = BytesMut::with_capacity(12 + body.len());
        out.put_slice(MANIFEST_MAGIC);
        out.put_u32_le(crc32fast::hash(&body));
        out.put_slice(&body);
        Ok(out.freeze())
    }
    pub fn decode(raw: &[u8]) -> DbResult<Self> {
        if let Some(rest) = raw.strip_prefix(MANIFEST_MAGIC) {
            if rest.len() < 4 {
                return Err(DbError::Corruption("truncated manifest header".into()));
            }
            let crc = u32::from_le_bytes(rest[..4].try_into().unwrap());
            let body = &rest[4..];
            if crc32fast::hash(body) != crc {
                return Err(DbError::Corruption("manifest crc32 mismatch".into()));
            }
            return de_exact::<Self>(body)
                .ok_or_else(|| DbError::Corruption("invalid framed manifest body".into()));
        }
        if let Some(m) = de_exact::<Self>(raw) {
            return Ok(m);
        }
        if let Some((b, prev, hist)) =
            de_exact::<(ManifestBase, Option<String>, Vec<EpochWalRange>)>(raw)
        {
            return Ok(Self::from_base(b, prev, hist));
        }
        de_exact::<ManifestBase>(raw)
            .map(|b| Self::from_base(b, None, Vec::new()))
            .ok_or_else(|| DbError::Corruption("decode manifest: corrupt or trailing bytes".into()))
    }
    // BUG-71: keep epoch_wal_history ranges strictly disjoint across distinct epochs.
    pub fn record_epoch_wal_range(&mut self, ep: Epoch, first: u64, last: u64) {
        if first == 0 || last < first {
            return;
        }
        if let Some(idx) = self
            .epoch_wal_history
            .iter()
            .rposition(|r| r.writer_epoch == ep && r.last_wal_seq.saturating_add(1) >= first)
        {
            let (nf, nl) = (
                self.epoch_wal_history[idx].first_wal_seq.min(first),
                self.epoch_wal_history[idx].last_wal_seq.max(last),
            );
            let overlaps_other = self
                .epoch_wal_history
                .iter()
                .any(|r| r.writer_epoch != ep && r.first_wal_seq <= nl && r.last_wal_seq >= nf);
            if !overlaps_other {
                self.epoch_wal_history[idx].first_wal_seq = nf;
                self.epoch_wal_history[idx].last_wal_seq = nl;
                return;
            }
        }
        self.epoch_wal_history.push(EpochWalRange {
            writer_epoch: ep,
            first_wal_seq: first,
            last_wal_seq: last,
        });
    }
    pub(crate) fn record_flushed_wal(&mut self, seq: u64, ts: Lsn, ms: u64, uses_epoch: bool) {
        let prev = self.last_flushed_wal_seq;
        self.last_flushed_wal_seq = prev.max(seq);
        self.last_flushed_ts = self.last_flushed_ts.max(ts);
        self.last_flushed_unix_ms = self.last_flushed_unix_ms.max(ms);
        if uses_epoch && seq > 0 {
            let ep = self.writer_epoch;
            let max_other = self
                .epoch_wal_history
                .iter()
                .filter(|r| r.writer_epoch != ep)
                .map(|r| r.last_wal_seq)
                .max()
                .unwrap_or(0);
            let first = prev.max(max_other).saturating_add(1);
            if seq >= first {
                self.record_epoch_wal_range(ep, first, seq);
            }
        }
    }
}
pub async fn load_latest_manifest(store: &ObjectStoreClient) -> DbResult<Option<Manifest>> {
    let paths = store.list_prefix("manifest/").await?;
    let Some((_, path)) = paths
        .iter()
        .filter_map(|p| parse_manifest_id(p).map(|id| (id, p)))
        .max_by_key(|(id, _)| *id)
    else {
        return Ok(None);
    };
    Ok(Some(Manifest::decode(
        &store
            .get(path)
            .await?
            .ok_or_else(|| DbError::Storage(format!("manifest disappeared: {path}")))?,
    )?))
}
struct ManifestCoordState {
    manifest: Manifest,
    revision_token: u64,
    current_path: String,
}
type LeaseExpiredFn = Arc<dyn Fn() -> bool + Send + Sync>;
pub struct ManifestCoordinator {
    backend: Arc<dyn MetadataCommitBackend>,
    state: Mutex<ManifestCoordState>,
    fenced: Arc<AtomicBool>,
    lease_expired: OnceLock<LeaseExpiredFn>,
}
impl ManifestCoordinator {
    pub async fn open_and_fence(
        store: ObjectStoreClient,
        fenced: Arc<AtomicBool>,
    ) -> DbResult<Self> {
        Self::open_with_backend(
            Arc::new(ObjectStoreMetadataBackend::new(store)),
            fenced,
            0,
            None,
        )
        .await
    }
    pub async fn open_with_backend(
        backend: Arc<dyn MetadataCommitBackend>,
        fenced: Arc<AtomicBool>,
        lease_term: u64,
        ha_lease_id: Option<i64>,
    ) -> DbResult<Self> {
        let (m, rev) = backend
            .open_and_fence_manifest(lease_term, ha_lease_id)
            .await
            .inspect_err(|e| {
                if matches!(e, DbError::WriterFenced) {
                    fenced.store(true, Ordering::Release);
                }
            })?;
        let current_path = Self::path_for(&*backend, &m);
        Ok(Self {
            backend,
            state: Mutex::new(ManifestCoordState {
                manifest: m,
                revision_token: rev,
                current_path,
            }),
            fenced,
            lease_expired: OnceLock::new(),
        })
    }
    fn path_for(b: &dyn MetadataCommitBackend, m: &Manifest) -> String {
        if b.uses_epoch_paths() {
            epoch_manifest_path(m.writer_epoch, m.manifest_id)
        } else {
            manifest_path(m.manifest_id)
        }
    }
    pub(crate) fn bind_lease_check(&self, f: LeaseExpiredFn) {
        let _ = self.lease_expired.set(f);
    }
    pub fn backend(&self) -> &Arc<dyn MetadataCommitBackend> {
        &self.backend
    }
    pub fn is_fenced(&self) -> bool {
        self.fenced.load(Ordering::Acquire) || self.lease_expired.get().is_some_and(|f| f())
    }
    pub fn mark_fenced(&self) {
        self.fenced.store(true, Ordering::Release);
    }
    pub async fn current(&self) -> Manifest {
        self.state.lock().await.manifest.clone()
    }
    pub async fn update<F: FnOnce(&mut Manifest)>(&self, mutate: F) -> DbResult<Manifest> {
        self.try_update(|m| {
            mutate(m);
            true
        })
        .await?
        .ok_or_else(|| DbError::Internal("unconditional manifest update aborted".into()))
    }
    async fn commit_next(
        &self,
        guard: &mut ManifestCoordState,
        next: Manifest,
    ) -> DbResult<Manifest> {
        let (expected_epoch, expected_rev) = (guard.manifest.writer_epoch, guard.revision_token);
        match self
            .backend
            .commit_manifest(&next, expected_epoch, expected_rev)
            .await
        {
            Ok(new_rev) => {
                guard.current_path = Self::path_for(&*self.backend, &next);
                guard.manifest = next.clone();
                guard.revision_token = new_rev;
                Ok(next)
            }
            Err(ConditionalPutError::AlreadyExists) => {
                self.mark_fenced();
                Err(DbError::WriterFenced)
            }
            Err(ConditionalPutError::Other(e)) => {
                // BUG-128: Defense in depth — any `WriterFenced` error immediately fences this coordinator.
                if matches!(e, DbError::WriterFenced)
                    || !matches!(
                        self.backend
                            .load_latest_manifest_after(guard.manifest.manifest_id)
                            .await,
                        Ok(None)
                    )
                {
                    self.mark_fenced();
                    return Err(DbError::WriterFenced);
                }
                Err(e)
            }
        }
    }
    // BUG-65: serialize precommit WAL marker with manifest_id assignment so failed commits never leak SSTs.
    pub(crate) async fn update_after<P, Fut, F>(
        &self,
        precommit: P,
        mutate: F,
    ) -> DbResult<Manifest>
    where
        P: FnOnce(u64) -> Fut,
        Fut: std::future::Future<Output = DbResult<()>>,
        F: FnOnce(&mut Manifest),
    {
        if self.is_fenced() {
            return Err(DbError::WriterFenced);
        }
        let mut guard = self.state.lock().await;
        if self.is_fenced() {
            return Err(DbError::WriterFenced);
        }
        let next_mid = guard.manifest.manifest_id + 1;
        precommit(next_mid).await?;
        if self.is_fenced() {
            return Err(DbError::WriterFenced);
        }
        let mut next = guard.manifest.clone();
        next.manifest_id = next_mid;
        next.prev_manifest_path = Some(guard.current_path.clone());
        mutate(&mut next);
        self.commit_next(&mut guard, next).await
    }
    pub async fn try_update<F: FnOnce(&mut Manifest) -> bool>(
        &self,
        mutate: F,
    ) -> DbResult<Option<Manifest>> {
        if self.is_fenced() {
            return Err(DbError::WriterFenced);
        }
        let mut guard = self.state.lock().await;
        if self.is_fenced() {
            return Err(DbError::WriterFenced);
        }
        let mut next = guard.manifest.clone();
        next.manifest_id += 1;
        next.prev_manifest_path = Some(guard.current_path.clone());
        if !mutate(&mut next) {
            return Ok(None);
        }
        Ok(Some(self.commit_next(&mut guard, next).await?))
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::coord::{ManifestEntryRef, WalEntryRef};
    use bytes::Bytes;

    struct FencingMockBackend {
        manifest: Manifest,
    }
    #[async_trait::async_trait]
    impl MetadataCommitBackend for FencingMockBackend {
        async fn load_latest_manifest(&self) -> DbResult<Option<Manifest>> {
            Ok(Some(self.manifest.clone()))
        }
        async fn open_and_fence_manifest(
            &self,
            _lease_term: u64,
            _ha_lease_id: Option<i64>,
        ) -> DbResult<(Manifest, u64)> {
            Ok((self.manifest.clone(), 1))
        }
        async fn commit_manifest(
            &self,
            _next: &Manifest,
            _expected_epoch: u64,
            _expected_rev: u64,
        ) -> Result<u64, ConditionalPutError> {
            // Simulate BUG-128: voter flush detected epoch takeover (`WriterFenced`) BEFORE the new
            // leader published manifest `m+1` (so `load_latest_manifest_after` still returns `None`).
            Err(ConditionalPutError::Other(DbError::WriterFenced))
        }
        async fn load_latest_manifest_after(&self, _after_id: u64) -> DbResult<Option<Manifest>> {
            Ok(None)
        }
        async fn list_manifest_refs(&self) -> DbResult<Vec<ManifestEntryRef>> {
            Ok(Vec::new())
        }
        async fn commit_wal_segment(
            &self,
            _seg_meta: &WalEntryRef,
            _encoded_bytes: Bytes,
            _expected_epoch: u64,
        ) -> Result<(), ConditionalPutError> {
            Ok(())
        }
        async fn list_wal_refs_after(&self, _after_seq: u64) -> DbResult<Vec<WalEntryRef>> {
            Ok(Vec::new())
        }
        async fn get_wal_ref(&self, _seq: u64) -> DbResult<Option<WalEntryRef>> {
            Ok(None)
        }
        async fn prune_wal_index_le(
            &self,
            _max_wal_seq: u64,
            _expected_epoch: u64,
        ) -> DbResult<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn test_bug128_manifest_coordinator_fences_immediately_on_writer_fenced() {
        let mut m = Manifest::initial();
        m.manifest_id = 1;
        m.writer_epoch = 1;
        let backend = Arc::new(FencingMockBackend { manifest: m });
        let fenced = Arc::new(AtomicBool::new(false));
        let coord = ManifestCoordinator::open_with_backend(backend, fenced.clone(), 1, None)
            .await
            .unwrap();
        assert!(!coord.is_fenced());
        let res = coord.update(|m| m.last_flushed_wal_seq += 1).await;
        assert!(matches!(res, Err(DbError::WriterFenced)));
        assert!(
            coord.is_fenced() && fenced.load(Ordering::Acquire),
            "BUG-128: coordinator MUST mark itself fenced immediately on WriterFenced even when manifest m+1 is not yet published"
        );
    }
}
