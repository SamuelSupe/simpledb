use crate::coord::{MetadataCommitBackend as Mcb, object_store::ObjectStoreMetadataBackend as Osm};
use crate::prelude::*;
use crate::store::{ConditionalPutError as Cpe, ObjectStoreClient as Osc};
use crate::{de_exact, frame_crc, parse_epoch_seq, u32_le};
use serde::{Deserialize, Serialize};
use simpledb_common::codec::{DATA_TAG_MVCC_DATA, DATA_TAG_MVCC_WRITE};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{OnceLock, atomic::AtomicBool};
use tokio::sync::Mutex;

const MNF2: &[u8; 8] = b"SMDBMNF2";
const MNF3: &[u8; 8] = b"SMDBMNF3";
def_struct! {
    #[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
    pub struct SstClipMeta { pub clip_start: Option<B>, pub clip_end: Option<B>, pub shared_ref_id: Option<String> }
    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct SstMeta {
        pub id: String, pub path: String, pub level: u8, pub file_size: u64, pub meta_tail_offset: u64,
        pub min_user_key: B, pub max_user_key: B, pub min_ts: Lsn, pub max_ts: Lsn, pub entry_count: u64,
        #[serde(default)] pub tenant_bytes: BTreeMap<TenantId, u64>,
    }
    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct RetiredObject { pub path: String, pub retired_at_unix_secs: u64 }
    #[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
    pub struct EpochWalRange { pub writer_epoch: Epoch, pub first_wal_seq: u64, pub last_wal_seq: u64 }
    #[derive(Debug, Clone, Default, Serialize, Deserialize)]
    pub struct Manifest {
        pub manifest_id: u64, pub writer_epoch: Epoch, pub compactor_epoch: Epoch,
        pub last_flushed_wal_seq: u64, pub last_flushed_ts: Lsn, pub l0_ssts: Vec<SstMeta>,
        pub levels: Vec<Vec<SstMeta>>, pub dropped_tenants: BTreeMap<TenantId, Lsn>,
        pub pinned_snapshots: BTreeMap<String, Lsn>, pub retired_objects: Vec<RetiredObject>,
        pub lease_term: u64, pub min_retained_gc_ts: Lsn,
        #[serde(default)] pub prev_manifest_path: Option<String>,
        #[serde(default)] pub epoch_wal_history: Vec<EpochWalRange>,
        #[serde(default)] pub last_flushed_unix_ms: u64,
        #[serde(skip)] pub sst_clips: BTreeMap<String, SstClipMeta>,
        #[serde(skip)] pub mvcc_lock_tables: BTreeSet<(TenantId, TableId)>,
        #[serde(skip)] pub applied_split_refs: BTreeSet<String>,
        #[serde(skip)] pub level_disjoint: Vec<bool>,
    }
}
impl SstClipMeta {
    def_fns! {
        pub fn data_bounds(&self) -> Option<(B, B)> {
            let cs = self.clip_start.as_deref().filter(|c| c.len() >= 14)?;
            let mut pfx = [0u8; 15];
            pfx[..14].copy_from_slice(&cs[..14]);
            pfx[14] = DATA_TAG_MVCC_DATA;
            let ds = if cs.len() >= 15 {
                if cs[14] > DATA_TAG_MVCC_WRITE {
                    return None;
                }
                if cs[14] == DATA_TAG_MVCC_WRITE {
                    let mut v = Vec::with_capacity(cs.len());
                    v.extend_from_slice(&pfx);
                    v.extend_from_slice(&cs[15..]);
                    B::from(v)
                } else {
                    B::copy_from_slice(&pfx)
                }
            } else {
                B::copy_from_slice(&pfx)
            };
            let mut de_full = pfx;
            de_full[14] = DATA_TAG_MVCC_DATA + 1;
            let de = match self.clip_end.as_deref() {
                Some(ce) if ce.len() >= 15 && ce[..14] == cs[..14] && ce[14] == DATA_TAG_MVCC_WRITE => {
                    let mut v = Vec::with_capacity(ce.len());
                    v.extend_from_slice(&pfx);
                    v.extend_from_slice(&ce[15..]);
                    B::from(v)
                }
                Some(ce) if ce.len() >= 15 && ce[..14] == cs[..14] && ce[14] < DATA_TAG_MVCC_WRITE => {
                    return None;
                }
                Some(ce) if ce < &cs[..14] => return None,
                _ => B::copy_from_slice(&de_full),
            };
            (ds < de).then_some((ds, de))
        }
        pub fn allows_key(&self, uk: &[u8]) -> bool {
            let cs = self.clip_start.as_deref();
            let data = self.data_bounds().is_some_and(|(ds, de)| uk >= ds.as_ref() && uk < de.as_ref());
            data || (cs.is_none_or(|s| uk >= s) && self.clip_end.as_deref().is_none_or(|e| uk < e))
        }
        pub fn overlaps_range(&self, s: &[u8], e: &[u8]) -> bool {
            self.data_bounds().is_some_and(|(ds, de)| s < de.as_ref() && e > ds.as_ref())
                || (self.clip_end.as_deref().is_none_or(|ce| s < ce) && self.clip_start.as_deref().is_none_or(|cs| e > cs))
        }
        // STOR-P1-1: Clipped MVCC_WRITE (0x06) + identically clipped MVCC_DATA (0x07) subranges.
        pub fn clip_subranges(&self, s: &[u8], e: &[u8]) -> [Option<(B, B)>; 2] {
            let (mut out, mut n) = ([None, None], 0);
            let mk = |a: &[u8], b: &[u8]| (a < b).then(|| (B::copy_from_slice(a), B::copy_from_slice(b)));
            let (es, ee) = (self.clip_start.as_deref().map_or(s, |c| s.max(c)), self.clip_end.as_deref().map_or(e, |c| e.min(c)));
            when!(let Some(r) = mk(es, ee) => (out[n], n) = (Some(r), n + 1));
            when!(let Some((ds, de)) = self.data_bounds() => out[n] = mk(s.max(&ds), e.min(&de)));
            out
        }
    }
}
def_fns! {
    pub fn manifest_path(id: u64) -> String { format!("manifest/{id:020}.manifest") }
    pub fn epoch_manifest_path(ep: Epoch, id: u64) -> String { format!("manifest/e{ep:010}_m{id:020}.manifest") }
    pub fn epoch_manifest_path_unique(ep: Epoch, id: u64) -> String { format!("manifest/e{ep:010}_m{id:020}_{}.manifest", ulid::Ulid::new()) }
    pub fn parse_manifest_id(p: &str) -> Option<u64> { p.rsplit('/').next()?.strip_suffix(".manifest")?.parse().ok() }
    pub fn parse_epoch_manifest_path(p: &str) -> Option<(Epoch, u64)> { parse_epoch_seq(p, "_m", ".manifest") }
    pub fn parse_any_manifest_path(p: &str) -> Option<(Option<Epoch>, u64)> { parse_epoch_manifest_path(p).map(|(e, i)| (Some(e), i)).or_else(|| parse_manifest_id(p).map(|i| (None, i))) }
    fn verify_framed<'a>(rest: &'a [u8], tag: &str) -> R<&'a [u8]> {
        bail_if!(rest.len() < 4, cor(format!("truncated {tag} header")));
        bail_if!(crc32fast::hash(&rest[4..]) != u32_le(rest, 0), cor(format!("{tag} crc32 mismatch")));
        Ok(&rest[4..])
    }
    pub async fn load_latest_manifest(store: &Osc) -> R<Option<Manifest>> {
        let paths = store.list_prefix("manifest/").await?;
        let (_, p) = some_or!(paths.iter().filter_map(|p| parse_manifest_id(p).map(|id| (id, p))).max_by_key(|x| x.0) => return Ok(None));
        Ok(Some(Manifest::decode(&store.get(p).await?.ok_or_else(|| sto(format!("manifest disappeared: {p}")))?)?))
    }
}
def_struct! {
    #[derive(Deserialize)]
    struct ManifestBase(u64, Epoch, Epoch, u64, Lsn, Vec<SstMeta>, Vec<Vec<SstMeta>>, BTreeMap<TenantId, Lsn>, BTreeMap<String, Lsn>, Vec<RetiredObject>, u64, Lsn);
}
impl Manifest {
    def_fns! {
        fn from_base(b: ManifestBase, prev: Option<String>, hist: Vec<EpochWalRange>) -> Self {
            let mut m = Self::default();
            (m.manifest_id, m.writer_epoch, m.compactor_epoch, m.last_flushed_wal_seq, m.last_flushed_ts) = (b.0, b.1, b.2, b.3, b.4);
            (m.l0_ssts, m.levels, m.dropped_tenants, m.pinned_snapshots, m.retired_objects) = (b.5, b.6, b.7, b.8, b.9);
            (m.lease_term, m.min_retained_gc_ts, m.prev_manifest_path, m.epoch_wal_history) = (b.10, b.11, prev, hist);
            m
        }
        pub fn initial() -> Self {
            let mut m = Self::default();
            (m.manifest_id, m.writer_epoch, m.compactor_epoch, m.levels, m.level_disjoint) = (1, 1, 1, vec![vec![]; 4], vec![true; 4]);
            m
        }
        pub fn empty_replica() -> Self { let mut m = Self::initial(); (m.manifest_id, m.writer_epoch) = (0, 0); m }
        pub fn min_pinned_lsn(&self) -> Option<Lsn> { self.pinned_snapshots.values().copied().min() }
        pub(crate) fn refresh_level_disjoint(&mut self) { self.level_disjoint = self.levels.iter().map(|l| crate::sstable::is_level_disjoint(l)).collect(); }
        pub(crate) fn level_is_disjoint(&self, i: usize) -> bool { self.level_disjoint.get(i).copied().unwrap_or_else(|| self.levels.get(i).is_none_or(|l| crate::sstable::is_level_disjoint(l))) }
        pub(crate) fn merge_drops(&mut self, drops: impl IntoIterator<Item = (TenantId, Lsn)>) {
            for (tid, d) in drops {
                self.dropped_tenants.entry(tid).and_modify(|c| *c = (*c).min(d)).or_insert(d);
                self.mvcc_lock_tables.retain(|&(t, _)| t != tid);
            }
        }
        // BUG-66: frame manifests with magic + CRC32, enforce exact consumption.
        pub fn encode(&self) -> R<B> {
            let (magic, body) = if self.sst_clips.is_empty() && self.mvcc_lock_tables.is_empty() && self.applied_split_refs.is_empty() {
                (MNF2, bincode::serialize(self).map_err(|e| int_err(format!("manifest: {e}")))?)
            } else if self.applied_split_refs.is_empty() {
                (MNF3, bincode::serialize(&(self, &self.sst_clips, &self.mvcc_lock_tables)).map_err(|e| int_err(format!("manifest v3: {e}")))?)
            } else {
                (MNF3, bincode::serialize(&(self, &self.sst_clips, &self.mvcc_lock_tables, &self.applied_split_refs)).map_err(|e| int_err(format!("manifest v3: {e}")))?)
            };
            Ok(frame_crc(magic, &body))
        }
    }
    pub fn decode(raw: &[u8]) -> R<Self> {
        if let Some(rest) = raw.strip_prefix(MNF3) {
            let body = verify_framed(rest, "manifest v3")?;
            when!(let Some((mut m, c, lt, sr)) = de_exact::<(Self, BTreeMap<String, SstClipMeta>, BTreeSet<(TenantId, TableId)>, BTreeSet<String>)>(body) => (m.sst_clips, m.mvcc_lock_tables, m.applied_split_refs) = (c, lt, sr); return Ok(m));
            when!(let Some((mut m, c, lt)) = de_exact::<(Self, BTreeMap<String, SstClipMeta>, BTreeSet<(TenantId, TableId)>)>(body) => (m.sst_clips, m.mvcc_lock_tables) = (c, lt); return Ok(m));
            let (mut m, clips): (Self, BTreeMap<String, SstClipMeta>) =
                de_exact(body).ok_or_else(|| cor("invalid framed manifest v3"))?;
            m.sst_clips = clips;
            return Ok(m);
        }
        if let Some(rest) = raw.strip_prefix(MNF2) {
            let b = verify_framed(rest, "manifest")?;
            return de_exact(b).ok_or_else(|| cor("invalid framed manifest"));
        }
        de_exact(raw)
            .or_else(|| de_exact(raw).map(|(b, p, h)| Self::from_base(b, p, h)))
            .or_else(|| de_exact(raw).map(|b| Self::from_base(b, None, vec![])))
            .ok_or_else(|| cor("decode manifest: corrupt or trailing bytes"))
    }
    // BUG-71: keep epoch_wal_history ranges strictly disjoint across distinct epochs.
    pub fn record_epoch_wal_range(&mut self, ep: Epoch, first: u64, last: u64) {
        ret_if!(first == 0 || last < first, ());
        let h = &mut self.epoch_wal_history;
        if let Some(i) = h
            .iter()
            .rposition(|r| r.writer_epoch == ep && r.last_wal_seq.saturating_add(1) >= first)
        {
            let (nf, nl) = (h[i].first_wal_seq.min(first), h[i].last_wal_seq.max(last));
            let ov = h
                .iter()
                .any(|r| r.writer_epoch != ep && r.first_wal_seq <= nl && r.last_wal_seq >= nf);
            when!(!ov => (h[i].first_wal_seq, h[i].last_wal_seq) = (nf, nl); return);
        }
        h.push(EpochWalRange {
            writer_epoch: ep,
            first_wal_seq: first,
            last_wal_seq: last,
        });
    }
    pub(crate) fn record_flushed_wal(&mut self, seq: u64, ts: Lsn, ms: u64, uses_ep: bool) {
        let prev = self.last_flushed_wal_seq;
        (
            self.last_flushed_wal_seq,
            self.last_flushed_ts,
            self.last_flushed_unix_ms,
        ) = (
            prev.max(seq),
            self.last_flushed_ts.max(ts),
            self.last_flushed_unix_ms.max(ms),
        );
        if uses_ep && seq > 0 {
            let ep = self.writer_epoch;
            let other = self
                .epoch_wal_history
                .iter()
                .filter(|r| r.writer_epoch != ep)
                .map(|r| r.last_wal_seq)
                .max()
                .unwrap_or(0);
            let first = prev.max(other).saturating_add(1);
            when!(seq >= first => self.record_epoch_wal_range(ep, first, seq));
        }
    }
}
type LeaseExpiredFn = Arc<dyn Fn() -> bool + Send + Sync>;
def_struct! { pub struct ManifestCoordinator(Arc<dyn Mcb>, Mutex<(Manifest, u64, String)>, Arc<AtomicBool>, OnceLock<LeaseExpiredFn>); }
impl ManifestCoordinator {
    def_fns! {
        pub(crate) fn bind_lease_check(&self, f: LeaseExpiredFn) { let _ = self.3.set(f); }
        pub fn backend(&self) -> &Arc<dyn Mcb> { &self.0 }
        pub fn is_fenced(&self) -> bool { self.2.load(ACQ) || self.3.get().is_some_and(|f| f()) }
        pub fn mark_fenced(&self) { self.2.store(true, REL); }
        pub async fn open_and_fence(store: Osc, fenced: Arc<AtomicBool>) -> R<Self> { Self::open_with_backend(Arc::new(Osm::new(store)), fenced, 0, None).await }
        pub async fn open_with_backend(b: Arc<dyn Mcb>, fenced: Arc<AtomicBool>, term: u64, lid: Option<i64>) -> R<Self> {
            let (m, rev) = b.open_and_fence_manifest(term, lid).await.inspect_err(|e| when!(matches!(e, E::WriterFenced) => fenced.store(true, REL)))?;
            let path = Self::path_for(&*b, &m);
            Ok(Self(b, Mutex::new((m, rev, path)), fenced, OnceLock::new()))
        }
        fn path_for(b: &dyn Mcb, m: &Manifest) -> String { pick!(b.uses_epoch_paths() => epoch_manifest_path(m.writer_epoch, m.manifest_id) ; manifest_path(m.manifest_id)) }
        pub async fn current(&self) -> Manifest { self.1.lock().await.0.clone() }
    }
    pub async fn update<F: FnOnce(&mut Manifest)>(&self, mutate: F) -> R<Manifest> {
        self.update_checked(mutate).await.map_err(|(e, _)| e)
    }
    pub(crate) async fn update_checked<F: FnOnce(&mut Manifest)>(
        &self,
        mutate: F,
    ) -> Result<Manifest, (E, bool)> {
        self.try_update_checked(|m| {
            mutate(m);
            true
        })
        .await?
        .ok_or_else(|| (int_err("update aborted"), true))
    }
    /// Returns `Err((err, definitely_not_committed))`.
    /// When `definitely_not_committed` is `true`, callers may safely delete newly
    /// uploaded SST objects that were only referenced by the rejected manifest.
    /// When `false` (ambiguous transport error during `commit_manifest`), callers
    /// must preserve the SSTs (BUG-92).
    async fn run_update_checked<P, Fut, F>(
        &self,
        pre: P,
        mutate: F,
    ) -> Result<Option<Manifest>, (E, bool)>
    where
        P: FnOnce(u64) -> Fut,
        Fut: std::future::Future<Output = R<()>>,
        F: FnOnce(&mut Manifest) -> bool,
    {
        if self.is_fenced() {
            return Err((E::WriterFenced, true));
        }
        let mut g = self.1.lock().await;
        if self.is_fenced() {
            return Err((E::WriterFenced, true));
        }
        let next_mid = g
            .0
            .manifest_id
            .checked_add(1)
            .ok_or_else(|| (cor("u64 sequence overflow"), true))?;
        pre(next_mid).await.map_err(|e| (e, true))?;
        if self.is_fenced() {
            return Err((E::WriterFenced, true));
        }
        let mut next = g.0.clone();
        (next.manifest_id, next.prev_manifest_path) = (next_mid, Some(g.2.clone()));
        if !mutate(&mut next) {
            return Ok(None);
        }
        match self.0.commit_manifest(&next, g.0.writer_epoch, g.1).await {
            Ok(nr) => {
                (g.0, g.1, g.2) = (next.clone(), nr, Self::path_for(&*self.0, &next));
                Ok(Some(next))
            }
            Err(Cpe::AlreadyExists) => {
                self.mark_fenced();
                Err((E::WriterFenced, true))
            }
            Err(Cpe::Other(e)) => {
                // BUG-128: fence immediately on WriterFenced or newer manifest.
                let latest = self.0.load_latest_manifest_after(g.0.manifest_id).await;
                let newer = !matches!(latest, Ok(None));
                if matches!(e, E::WriterFenced) || newer {
                    self.mark_fenced();
                    return Err((E::WriterFenced, false));
                }
                Err((e, false))
            }
        }
    }
    // BUG-65: serialize precommit WAL marker with manifest_id assignment.
    pub(crate) async fn update_after_checked<P, Fut, F>(
        &self,
        pre: P,
        mutate: F,
    ) -> Result<Manifest, (E, bool)>
    where
        P: FnOnce(u64) -> Fut,
        Fut: std::future::Future<Output = R<()>>,
        F: FnOnce(&mut Manifest),
    {
        self.run_update_checked(pre, |m| {
            mutate(m);
            true
        })
        .await?
        .ok_or_else(|| (int_err("aborted"), true))
    }
    pub(crate) async fn try_update_checked<F: FnOnce(&mut Manifest) -> bool>(
        &self,
        f: F,
    ) -> Result<Option<Manifest>, (E, bool)> {
        self.run_update_checked(|_| async { Ok(()) }, f).await
    }
    pub async fn try_update<F: FnOnce(&mut Manifest) -> bool>(&self, f: F) -> R<Option<Manifest>> {
        self.try_update_checked(f).await.map_err(|(e, _)| e)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::coord::{ManifestEntryRef, MetadataCommitBackend, WalEntryRef};
    use crate::store::ConditionalPutError;
    use bytes::Bytes;
    use std::sync::atomic::Ordering;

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
