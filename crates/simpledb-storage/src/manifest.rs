use crate::coord::{MetadataCommitBackend as Mcb, object_store::ObjectStoreMetadataBackend as Osm};
use crate::prelude::*;
use crate::store::{ConditionalPutError as Cpe, ObjectStoreClient as Osc};
use crate::{de_exact, frame_crc, parse_epoch_seq, u32_le};
use serde::{Deserialize, Serialize};
use simpledb_common::codec::{DATA_TAG_MVCC_DATA, DATA_TAG_MVCC_WRITE, NS_TENANT, TENANT_NS_DATA, is_mvcc_lock_key};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::{OnceLock, atomic::AtomicBool};
use tokio::sync::Mutex;
const MNF2: &[u8; 8] = b"SMDBMNF2";
const MNF3: &[u8; 8] = b"SMDBMNF3";
const MNF4: &[u8; 8] = b"SMDBMNF4";
pub const MANIFEST_DELTA_CHECKPOINT_INTERVAL: u32 = 64;
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Default, Serialize, Deserialize)]
#[repr(u8)]
pub enum ColumnFamily { #[default] Write = 0, Lock = 1, Default = 2 }
#[inline]
pub fn classify_cf(user_key: &[u8]) -> ColumnFamily {
    if is_mvcc_lock_key(user_key) { ColumnFamily::Lock }
    else if user_key.len() >= 15 && user_key[0] == NS_TENANT && user_key[9] == TENANT_NS_DATA && user_key[14] == DATA_TAG_MVCC_DATA { ColumnFamily::Default }
    else { ColumnFamily::Write }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ManifestDelta {
    FlushL0 { added: Vec<SstMeta>, added_lock_tables: Vec<(TenantId, TableId)>, flushed_wal_seq: u64, flushed_ts: Lsn, flushed_unix_ms: u64, epoch_wal_history: Vec<EpochWalRange> },
    Compact { removed_l0_ids: Vec<String>, removed_level_ids: Vec<(u8, String)>, added_levels: Vec<(u8, usize, SstMeta)>, new_level_count: usize, added_retired: Vec<RetiredObject>, min_retained_gc_ts: Lsn, removed_clips: Vec<String>, removed_split_refs: Vec<String> },
    PinSnapshot { name: String, lsn: Lsn }, UnpinSnapshot { name: String },
    ClipInstall { added_l0: Vec<SstMeta>, added_clips: BTreeMap<String, SstClipMeta>, added_split_refs: Vec<String> },
    ClipClear { removed_clips: Vec<String>, removed_split_refs: Vec<String> }, DropTenant { tid: TenantId, lsn: Lsn },
    GcSweep { removed_retired_paths: Vec<String>, min_retained_gc_ts: Lsn },
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManifestDeltaFrame {
    pub manifest_id: u64, pub prev_manifest_path: String, pub writer_epoch: Epoch,
    pub compactor_epoch: Epoch, pub lease_term: u64, pub chain_depth: u32, pub delta: ManifestDelta,
}
impl ManifestDeltaFrame {
    pub fn encode(&self) -> R<B> { Ok(frame_crc(MNF4, &bincode::serialize(self).map_err(|e| int_err(format!("manifest delta v4: {e}")))?)) }
    pub fn decode(raw: &[u8]) -> R<Self> {
        let body = verify_framed(raw.strip_prefix(MNF4).ok_or_else(|| cor("expected SMDBMNF4 header"))?, "manifest delta v4")?;
        de_exact(body).ok_or_else(|| cor("invalid framed manifest delta v4"))
    }
}
def_struct! {
    #[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
    pub struct SstClipMeta { pub clip_start: Option<B>, pub clip_end: Option<B>, pub shared_ref_id: Option<String> }
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct SstMeta {
        pub id: String, pub path: String, pub level: u8, pub file_size: u64, pub meta_tail_offset: u64,
        pub min_user_key: B, pub max_user_key: B, pub min_ts: Lsn, pub max_ts: Lsn, pub entry_count: u64,
        #[serde(default)] pub tenant_bytes: BTreeMap<TenantId, u64>,
    }
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct RetiredObject { pub path: String, pub retired_at_unix_secs: u64 }
    #[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
    pub struct EpochWalRange { pub writer_epoch: Epoch, pub first_wal_seq: u64, pub last_wal_seq: u64 }
    #[derive(Debug, Clone, Default, Serialize, Deserialize)]
    pub struct Manifest {
        pub manifest_id: u64, pub writer_epoch: Epoch, pub compactor_epoch: Epoch,
        pub last_flushed_wal_seq: u64, pub last_flushed_ts: Lsn, pub l0_ssts: Vec<SstMeta>,
        pub levels: Vec<Vec<SstMeta>>, pub dropped_tenants: BTreeMap<TenantId, Lsn>,
        pub pinned_snapshots: BTreeMap<String, Lsn>, pub retired_objects: Vec<RetiredObject>, pub lease_term: u64, pub min_retained_gc_ts: Lsn,
        #[serde(default)] pub prev_manifest_path: Option<String>,
        #[serde(default)] pub epoch_wal_history: Vec<EpochWalRange>,
        #[serde(default)] pub last_flushed_unix_ms: u64,
        #[serde(skip)] pub sst_clips: BTreeMap<String, SstClipMeta>,
        #[serde(skip)] pub mvcc_lock_tables: BTreeSet<(TenantId, TableId)>,
        #[serde(skip)] pub applied_split_refs: BTreeSet<String>,
        #[serde(skip)] pub level_disjoint: Vec<bool>,
        #[serde(skip)] pub level_max_ts: Vec<Lsn>,
        #[serde(skip)] pub max_sst_ts: Lsn,
        #[serde(skip)] pub delta_chain_depth: u32,
        #[serde(skip)] pub pending_delta: Option<Arc<ManifestDeltaFrame>>,
    }
}
impl SstMeta {
    #[inline] pub fn cf_filter(&self) -> Option<ColumnFamily> {
        let name = if let Some(name) = self.path.strip_prefix("sst/l0/") { name }
        else if self.level == 0 {
            // Native immutable L0 objects use sst/<cluster>/<generation>/<group>/<cf>_<id>.sst.
            let mut parts = self.path.strip_prefix("sst/")?.split('/');
            if parts.next()?.len() != 36 || parts.next()?.parse::<u64>().is_err() || parts.next()?.len() != 36 { return None; }
            let name = parts.next()?;
            if parts.next().is_some() || !name.strip_suffix(".sst")?.ends_with(&self.id) { return None; }
            name
        } else { return None };
        if name.starts_with("lock_") { Some(ColumnFamily::Lock) }
        else if name.starts_with("write_") { Some(ColumnFamily::Write) }
        else if name.starts_with("data_") { Some(ColumnFamily::Default) } else { None }
    }
    #[inline] pub fn is_non_lock_sst(&self) -> bool { self.path.contains("/nl_") }
    #[inline] pub fn matches_cf(&self, cf: ColumnFamily) -> bool {
        !(cf == ColumnFamily::Lock && self.is_non_lock_sst()) && self.cf_filter().is_none_or(|c| c == cf)
    }
    #[inline] pub fn matches_range_cf(&self, s: &[u8], e: &[u8]) -> bool {
        let (cf_filter, non_lock) = (self.cf_filter(), self.is_non_lock_sst()); if cf_filter.is_none() && !non_lock { return true; }
        if s.len() >= 15 && e.len() >= 15 && s[..14] == e[..14] && s[0] == NS_TENANT && s[9] == TENANT_NS_DATA
            && (s[14] == e[14] || (e[14] == s[14].saturating_add(1) && e[15..].iter().all(|&b| b == 0)))
        { let rcf = classify_cf(s); return !(non_lock && rcf == ColumnFamily::Lock) && cf_filter.is_none_or(|c| c == rcf); }
        true
    }
}

impl SstClipMeta {
    def_fns! {
        pub fn data_bounds(&self) -> Option<(B, B)> {
            let cs = self.clip_start.as_deref().filter(|c| c.len() >= 14)?; let mut pfx = [0u8; 15];
            pfx[..14].copy_from_slice(&cs[..14]); pfx[14] = DATA_TAG_MVCC_DATA;
            let with_tail = |src: &[u8]| { let mut v = Vec::with_capacity(src.len()); v.extend_from_slice(&pfx); v.extend_from_slice(&src[15..]); B::from(v) };
            let ds = if cs.len() >= 15 {
                if cs[14] > DATA_TAG_MVCC_WRITE { return None; }
                if cs[14] == DATA_TAG_MVCC_WRITE { with_tail(cs) } else { B::copy_from_slice(&pfx) }
            } else { B::copy_from_slice(&pfx) }; let mut de_full = pfx;
            de_full[14] = DATA_TAG_MVCC_DATA + 1; let de = match self.clip_end.as_deref() {
                Some(ce) if ce.len() >= 15 && ce[..14] == cs[..14] && ce[14] == DATA_TAG_MVCC_WRITE => with_tail(ce),
                Some(ce) if (ce.len() >= 15 && ce[..14] == cs[..14] && ce[14] < DATA_TAG_MVCC_WRITE) || ce < &cs[..14] => return None,
                _ => B::copy_from_slice(&de_full),
            }; (ds < de).then_some((ds, de))
        }
        pub fn allows_key(&self, uk: &[u8]) -> bool {
            self.data_bounds().is_some_and(|(ds, de)| uk >= ds.as_ref() && uk < de.as_ref())
                || (self.clip_start.as_deref().is_none_or(|s| uk >= s) && self.clip_end.as_deref().is_none_or(|e| uk < e))
        }
        pub fn overlaps_range(&self, s: &[u8], e: &[u8]) -> bool {
            self.data_bounds().is_some_and(|(ds, de)| s < de.as_ref() && e > ds.as_ref())
                || (self.clip_end.as_deref().is_none_or(|ce| s < ce) && self.clip_start.as_deref().is_none_or(|cs| e > cs))
        }
        pub fn clip_subranges(&self, s: &[u8], e: &[u8]) -> [Option<(B, B)>; 2] {
            let (mut out, mut n) = ([None, None], 0); let mk = |a: &[u8], b: &[u8]| (a < b).then(|| (B::copy_from_slice(a), B::copy_from_slice(b)));
            let (es, ee) = (self.clip_start.as_deref().map_or(s, |c| s.max(c)), self.clip_end.as_deref().map_or(e, |c| e.min(c)));
            when!(let Some(r) = mk(es, ee) => (out[n], n) = (Some(r), n + 1));
            when!(let Some((ds, de)) = self.data_bounds() => out[n] = mk(s.max(&ds), e.min(&de))); out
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
    pub fn is_valid_manifest_path(p: &str) -> bool {
        let Some(file) = p.strip_prefix("manifest/") else { return false; };
        !file.is_empty()
            && file.ends_with(".manifest")
            && !file.contains('/')
            && !p.contains("..")
            && !p.contains("//")
            && !p.contains('\\')
            && !p.contains('\0')
            && file.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
            && parse_any_manifest_path(p).is_some()
    }
    fn verify_framed<'a>(rest: &'a [u8], tag: &str) -> R<&'a [u8]> {
        bail_if!(rest.len() < 4, cor(format!("truncated {tag} header")));
        bail_if!(crc32fast::hash(&rest[4..]) != u32_le(rest, 0), cor(format!("{tag} crc32 mismatch"))); Ok(&rest[4..])
    }
    pub async fn load_latest_manifest(store: &Osc) -> R<Option<Manifest>> {
        let paths = store.list_prefix("manifest/").await?;
        let (_, p) = some_or!(paths.iter().filter_map(|p| parse_manifest_id(p).map(|id| (id, p))).max_by_key(|x| x.0) => return Ok(None));
        if let Some(cached) = store.get_cached_manifest(p) { return Ok(Some((*cached).clone())); }
        let raw = store.get(p).await?.ok_or_else(|| sto(format!("manifest disappeared: {p}")))?;
        let decoded = decode_manifest_with_store(store, &raw).await?;
        store.put_cached_manifest(p.clone(), Arc::new(decoded.clone()));
        Ok(Some(decoded))
    }
    pub fn is_delta_manifest_bytes(raw: &[u8]) -> bool { raw.starts_with(MNF4) }
    pub async fn decode_manifest_with_store(store: &Osc, raw: &[u8]) -> R<Manifest> {
        if !raw.starts_with(MNF4) { return Manifest::decode(raw); }
        let first = ManifestDeltaFrame::decode(raw)?;
        bail_if!(
            !is_valid_manifest_path(&first.prev_manifest_path),
            cor(format!("invalid manifest delta prev path: {}", first.prev_manifest_path))
        );
        let (mut prev_path, mut frames, mut hops) = (first.prev_manifest_path.clone(), vec![(None::<String>, first)], 0usize);
        let max_hops = (MANIFEST_DELTA_CHECKPOINT_INTERVAL as usize) + 8;
        let mut base = loop {
            bail_if!(
                !is_valid_manifest_path(&prev_path),
                cor(format!("invalid manifest delta prev path: {prev_path}"))
            );
            if let Some(cached) = store.get_cached_manifest(&prev_path) {
                break (*cached).clone();
            }
            hops += 1; bail_if!(hops > max_hops, cor("manifest delta chain exceeded checkpoint bound"));
            let prev_raw = store.get(&prev_path).await?.ok_or_else(|| sto(format!("manifest delta ancestor missing: {prev_path}")))?;
            if prev_raw.starts_with(MNF4) {
                let df = ManifestDeltaFrame::decode(&prev_raw)?;
                bail_if!(
                    !is_valid_manifest_path(&df.prev_manifest_path),
                    cor(format!("invalid manifest delta prev path: {}", df.prev_manifest_path))
                );
                let cur_path = prev_path;
                prev_path = df.prev_manifest_path.clone();
                frames.push((Some(cur_path), df));
            } else {
                let decoded = Manifest::decode(&prev_raw)?;
                store.put_cached_manifest(prev_path, Arc::new(decoded.clone()));
                break decoded;
            }
        };
        for (path_opt, frame) in frames.iter().rev() {
            base.apply_delta(frame)?;
            if let Some(p) = path_opt {
                store.put_cached_manifest(p.clone(), Arc::new(base.clone()));
            }
        }
        Ok(base)
    }
    /// Decode an ordered sequence of manifest `(id, path)` entries supporting both full frames
    /// (`SMDBMNF1/2/3`) and incremental delta frames (`SMDBMNF4`), reusing already-decoded parents
    /// in memory before falling back to `decode_manifest_with_store` for cross-window ancestors.
    pub async fn load_manifest_history_from_store(store: &Osc, entries: &[(u64, String)]) -> R<Vec<(u64, String, Manifest)>> {
        for (_, p) in entries {
            bail_if!(!is_valid_manifest_path(p), cor(format!("invalid manifest history path: {p}")));
        }
        let mut sorted: Vec<(u64, String)> = entries.to_vec();
        sorted.sort_by_key(|(id, _)| *id);
        let raw_list = crate::load_parallel(sorted, 32, |(id, p)| {
            let s = store.clone();
            async move { Ok::<_, E>(s.get(&p).await?.map(|r| (id, p, r))) }
        }).await?;
        let mut out: Vec<(u64, String, Manifest)> = Vec::with_capacity(raw_list.len());
        let mut by_path: std::collections::HashMap<String, usize> = std::collections::HashMap::with_capacity(raw_list.len());
        for (id, path, raw) in raw_list {
            let m = if raw.starts_with(MNF4) {
                let frame = ManifestDeltaFrame::decode(&raw)?;
                bail_if!(
                    !is_valid_manifest_path(&frame.prev_manifest_path),
                    cor(format!("invalid manifest delta prev path: {}", frame.prev_manifest_path))
                );
                if let Some(&prev_idx) = by_path.get(&frame.prev_manifest_path) {
                    let mut next = out[prev_idx].2.clone();
                    next.apply_delta(&frame)?;
                    next
                } else {
                    decode_manifest_with_store(store, &raw).await?
                }
            } else {
                Manifest::decode(&raw)?
            };
            store.put_cached_manifest(path.clone(), Arc::new(m.clone()));
            by_path.insert(path.clone(), out.len());
            out.push((id, path, m));
        }
        Ok(out)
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
            (m.lease_term, m.min_retained_gc_ts, m.prev_manifest_path, m.epoch_wal_history) = (b.10, b.11, prev, hist); m
        }
        pub fn initial() -> Self {
            let mut m = Self::default();
            (m.manifest_id, m.writer_epoch, m.compactor_epoch, m.levels, m.level_disjoint) = (1, 1, 1, vec![vec![]; 4], vec![true; 4]); m
        }
        pub fn empty_replica() -> Self { let mut m = Self::initial(); (m.manifest_id, m.writer_epoch) = (0, 0); m }
        pub fn min_pinned_lsn(&self) -> Option<Lsn> { self.pinned_snapshots.values().copied().min() }
        pub(crate) fn refresh_level_disjoint(&mut self) {
            self.level_disjoint = self.levels.iter().map(|l| crate::sstable::is_level_disjoint(l)).collect();
            self.level_max_ts = self.levels.iter().map(|l| l.iter().map(|s| s.max_ts).max().unwrap_or(0)).collect();
            self.max_sst_ts = self.l0_ssts.iter().map(|s| s.max_ts).max().unwrap_or(0).max(self.level_max_ts.iter().copied().max().unwrap_or(0));
        }
        pub(crate) fn level_max_ts(&self, i: usize) -> Lsn {
            self.level_max_ts.get(i).copied().unwrap_or_else(|| self.levels.get(i).map_or(0, |l| l.iter().map(|s| s.max_ts).max().unwrap_or(0)))
        }
        pub(crate) fn levels_max_ts_from(&self, start: usize) -> Lsn {
            if !self.level_max_ts.is_empty() { self.level_max_ts.get(start..).map_or(0, |s| s.iter().copied().max().unwrap_or(0)) }
            else { self.levels.get(start..).map_or(0, |lvls| lvls.iter().flatten().map(|s| s.max_ts).max().unwrap_or(0)) }
        }
        pub(crate) fn level_is_disjoint(&self, i: usize) -> bool { self.level_disjoint.get(i).copied().unwrap_or_else(|| self.levels.get(i).is_none_or(|l| crate::sstable::is_level_disjoint(l))) }
        pub(crate) fn merge_drops(&mut self, drops: impl IntoIterator<Item = (TenantId, Lsn)>) {
            for (tid, d) in drops {
                self.dropped_tenants.entry(tid).and_modify(|c| *c = (*c).min(d)).or_insert(d); self.mvcc_lock_tables.retain(|&(t, _)| t != tid);
            }
        }
        pub fn encode(&self) -> R<B> {
            let (magic, body) = if self.sst_clips.is_empty() && self.mvcc_lock_tables.is_empty() && self.applied_split_refs.is_empty() {
                (MNF2, bincode::serialize(self).map_err(|e| int_err(format!("manifest: {e}")))?)
            } else if self.applied_split_refs.is_empty() {
                (MNF3, bincode::serialize(&(self, &self.sst_clips, &self.mvcc_lock_tables)).map_err(|e| int_err(format!("manifest v3: {e}")))?)
            } else {
                (MNF3, bincode::serialize(&(self, &self.sst_clips, &self.mvcc_lock_tables, &self.applied_split_refs)).map_err(|e| int_err(format!("manifest v3: {e}")))?)
            }; Ok(frame_crc(magic, &body))
        }
        pub fn encode_for_store(&self) -> R<B> { if let Some(ref df) = self.pending_delta { df.encode() } else { self.encode() } }
    }
    pub fn diff_to_delta(prev: &Self, next: &Self) -> Option<ManifestDelta> {
        let same_flush = prev.last_flushed_wal_seq == next.last_flushed_wal_seq && prev.last_flushed_ts == next.last_flushed_ts
            && prev.last_flushed_unix_ms == next.last_flushed_unix_ms && prev.epoch_wal_history == next.epoch_wal_history;
        let same_data = prev.l0_ssts == next.l0_ssts && prev.levels == next.levels;
        let same_clips = prev.sst_clips == next.sst_clips && prev.applied_split_refs == next.applied_split_refs;
        let same_gc = prev.retired_objects == next.retired_objects && prev.min_retained_gc_ts == next.min_retained_gc_ts;
        let (same_drops, same_pins, same_locks) = (prev.dropped_tenants == next.dropped_tenants, prev.pinned_snapshots == next.pinned_snapshots, prev.mvcc_lock_tables == next.mvcc_lock_tables);
        let removed_clip_pair = || (
            prev.sst_clips.keys().filter(|k| !next.sst_clips.contains_key(*k)).cloned().collect::<Vec<_>>(),
            prev.applied_split_refs.difference(&next.applied_split_refs).cloned().collect::<Vec<_>>(),
        ); if same_flush && same_data && same_clips && same_gc && same_drops && same_locks {
            if next.pinned_snapshots.len() == prev.pinned_snapshots.len() + 1 {
                let mut added: Vec<_> = next.pinned_snapshots.iter().filter(|(k, v)| prev.pinned_snapshots.get(*k) != Some(*v)).collect();
                if added.len() == 1 { let (name, &lsn) = added.pop().unwrap(); return Some(ManifestDelta::PinSnapshot { name: name.clone(), lsn }); }
            }
            if next.pinned_snapshots.len() + 1 == prev.pinned_snapshots.len() {
                let mut rm: Vec<_> = prev.pinned_snapshots.keys().filter(|k| !next.pinned_snapshots.contains_key(*k)).collect();
                if rm.len() == 1 { return Some(ManifestDelta::UnpinSnapshot { name: rm.pop().unwrap().clone() }); }
            }
        }
        if same_flush && same_data && same_clips && same_gc && same_pins {
            let changed: Vec<_> = next.dropped_tenants.iter().filter(|(k, v)| prev.dropped_tenants.get(*k) != Some(*v)).collect();
            if changed.len() == 1 && next.dropped_tenants.len() >= prev.dropped_tenants.len() {
                let (&tid, &lsn) = changed[0];
                if next.mvcc_lock_tables == prev.mvcc_lock_tables.iter().copied().filter(|&(t, _)| t != tid).collect() {
                    return Some(ManifestDelta::DropTenant { tid, lsn });
                }
            }
        }
        if prev.levels == next.levels && same_clips && same_gc && same_drops && same_pins
            && next.l0_ssts.len() >= prev.l0_ssts.len() && next.l0_ssts.len() <= prev.l0_ssts.len() + 3
            && next.l0_ssts[..prev.l0_ssts.len()] == prev.l0_ssts[..] && prev.mvcc_lock_tables.is_subset(&next.mvcc_lock_tables)
        {
            return Some(ManifestDelta::FlushL0 {
                added: next.l0_ssts[prev.l0_ssts.len()..].to_vec(),
                added_lock_tables: next.mvcc_lock_tables.difference(&prev.mvcc_lock_tables).copied().collect(),
                flushed_wal_seq: next.last_flushed_wal_seq, flushed_ts: next.last_flushed_ts,
                flushed_unix_ms: next.last_flushed_unix_ms, epoch_wal_history: next.epoch_wal_history.clone(),
            });
        }
        if same_flush && prev.levels == next.levels && same_gc && same_drops && same_pins && same_locks
            && next.l0_ssts.len() >= prev.l0_ssts.len() && next.l0_ssts[..prev.l0_ssts.len()] == prev.l0_ssts[..]
            && prev.sst_clips.iter().all(|(k, v)| next.sst_clips.get(k) == Some(v)) && prev.applied_split_refs.is_subset(&next.applied_split_refs)
        {
            return Some(ManifestDelta::ClipInstall {
                added_l0: next.l0_ssts[prev.l0_ssts.len()..].to_vec(),
                added_clips: next.sst_clips.iter().filter(|(k, _)| !prev.sst_clips.contains_key(*k)).map(|(k, v)| (k.clone(), v.clone())).collect(),
                added_split_refs: next.applied_split_refs.difference(&prev.applied_split_refs).cloned().collect(),
            });
        }
        if same_flush && same_data && same_gc && same_drops && same_pins && same_locks
            && next.sst_clips.iter().all(|(k, v)| prev.sst_clips.get(k) == Some(v)) && next.applied_split_refs.is_subset(&prev.applied_split_refs)
        {
            let (removed_clips, removed_split_refs) = removed_clip_pair();
            return Some(ManifestDelta::ClipClear { removed_clips, removed_split_refs });
        }
        if same_flush && same_data && same_clips && same_drops && same_pins && same_locks && next.retired_objects.len() <= prev.retired_objects.len() {
            let np: HashSet<&str> = next.retired_objects.iter().map(|r| r.path.as_str()).collect();
            if prev.retired_objects.iter().filter(|r| np.contains(r.path.as_str())).cloned().collect::<Vec<_>>() == next.retired_objects {
                return Some(ManifestDelta::GcSweep {
                    removed_retired_paths: prev.retired_objects.iter().filter(|r| !np.contains(r.path.as_str())).map(|r| r.path.clone()).collect(),
                    min_retained_gc_ts: next.min_retained_gc_ts,
                });
            }
        }
        if same_flush && same_drops && same_pins && same_locks && next.retired_objects.len() >= prev.retired_objects.len()
            && next.retired_objects[..prev.retired_objects.len()] == prev.retired_objects[..]
            && next.sst_clips.iter().all(|(k, v)| prev.sst_clips.get(k) == Some(v))
            && next.applied_split_refs.is_subset(&prev.applied_split_refs) && next.levels.len() >= prev.levels.len()
        {
            let nl0: HashSet<&str> = next.l0_ssts.iter().map(|s| s.id.as_str()).collect();
            if prev.l0_ssts.iter().filter(|s| nl0.contains(s.id.as_str())).cloned().collect::<Vec<_>>() == next.l0_ssts {
                let (mut removed_level_ids, mut added_levels, mut ok) = (Vec::new(), Vec::new(), true);
                for (lvl, next_l) in next.levels.iter().enumerate() {
                    let prev_l = prev.levels.get(lvl).map(Vec::as_slice).unwrap_or(&[]);
                    let (pids, nids): (HashSet<&str>, HashSet<&str>) = (prev_l.iter().map(|s| s.id.as_str()).collect(), next_l.iter().map(|s| s.id.as_str()).collect());
                    removed_level_ids.extend(prev_l.iter().filter(|s| !nids.contains(s.id.as_str())).map(|s| (lvl as u8, s.id.clone())));
                    let mut sim: Vec<SstMeta> = prev_l.iter().filter(|s| nids.contains(s.id.as_str())).cloned().collect();
                    for (idx, s) in next_l.iter().enumerate() {
                        if !pids.contains(s.id.as_str()) { added_levels.push((lvl as u8, idx, s.clone())); sim.insert(idx.min(sim.len()), s.clone()); }
                    }
                    if sim != *next_l { ok = false; break; }
                }
                if ok {
                    let (removed_clips, removed_split_refs) = removed_clip_pair(); return Some(ManifestDelta::Compact {
                        removed_l0_ids: prev.l0_ssts.iter().filter(|s| !nl0.contains(s.id.as_str())).map(|s| s.id.clone()).collect(),
                        removed_level_ids, added_levels, new_level_count: next.levels.len(),
                        added_retired: next.retired_objects[prev.retired_objects.len()..].to_vec(),
                        min_retained_gc_ts: next.min_retained_gc_ts, removed_clips, removed_split_refs,
                    });
                }
            }
        }
        None
    }
    pub fn apply_delta(&mut self, frame: &ManifestDeltaFrame) -> R<()> {
        bail_if!(
            !is_valid_manifest_path(&frame.prev_manifest_path),
            cor(format!("invalid manifest delta prev path: {}", frame.prev_manifest_path))
        );
        bail_if!(
            self.manifest_id.checked_add(1) != Some(frame.manifest_id),
            cor(format!("non-monotonic manifest delta id {} after {}", frame.manifest_id, self.manifest_id))
        );
        bail_if!(
            frame.writer_epoch < self.writer_epoch,
            cor(format!("regressed manifest delta writer_epoch {} < {}", frame.writer_epoch, self.writer_epoch))
        );
        // Validate Compact structural bounds before mutating `self` so failures leave `self` intact.
        if let ManifestDelta::Compact { added_levels, new_level_count, .. } = &frame.delta {
            const MAX_LSM_LEVELS: usize = 64;
            bail_if!(*new_level_count > MAX_LSM_LEVELS, cor(format!("manifest delta new_level_count {} exceeds max {MAX_LSM_LEVELS}", *new_level_count)));
            let eff_levels = self.levels.len().max(*new_level_count);
            for (lvl, _, _) in added_levels {
                bail_if!((*lvl as usize) >= eff_levels, cor(format!("manifest delta level {} out of bounds", *lvl)));
            }
        }
        (self.manifest_id, self.prev_manifest_path, self.writer_epoch, self.compactor_epoch, self.lease_term, self.delta_chain_depth, self.pending_delta) =
            (frame.manifest_id, Some(frame.prev_manifest_path.clone()), frame.writer_epoch, frame.compactor_epoch, frame.lease_term, frame.chain_depth, None);
        match &frame.delta {
            ManifestDelta::FlushL0 { added, added_lock_tables, flushed_wal_seq, flushed_ts, flushed_unix_ms, epoch_wal_history } => {
                self.l0_ssts.extend(added.iter().cloned()); self.mvcc_lock_tables.extend(added_lock_tables.iter().copied());
                (self.last_flushed_wal_seq, self.last_flushed_ts, self.last_flushed_unix_ms, self.epoch_wal_history) = (*flushed_wal_seq, *flushed_ts, *flushed_unix_ms, epoch_wal_history.clone());
            }
            ManifestDelta::Compact { removed_l0_ids, removed_level_ids, added_levels, new_level_count, added_retired, min_retained_gc_ts, removed_clips, removed_split_refs } => {
                const MAX_LSM_LEVELS: usize = 64;
                bail_if!(*new_level_count > MAX_LSM_LEVELS, cor(format!("manifest delta new_level_count {} exceeds max {MAX_LSM_LEVELS}", *new_level_count)));
                let rm_l0: HashSet<&str> = removed_l0_ids.iter().map(String::as_str).collect();
                self.l0_ssts.retain(|s| !rm_l0.contains(s.id.as_str()));
                if self.levels.len() < *new_level_count { self.levels.resize_with(*new_level_count, Vec::new); }
                for (lvl, id) in removed_level_ids { if let Some(l) = self.levels.get_mut(*lvl as usize) { l.retain(|s| s.id != *id); } }
                for (lvl, idx, sst) in added_levels {
                    let l = self.levels.get_mut(*lvl as usize).ok_or_else(|| cor(format!("manifest delta level {} out of bounds", *lvl)))?;
                    let pos = (*idx).min(l.len());
                    l.insert(pos, sst.clone());
                }
                self.retired_objects.extend(added_retired.iter().cloned()); self.min_retained_gc_ts = *min_retained_gc_ts;
                for k in removed_clips { self.sst_clips.remove(k); }
                for sr in removed_split_refs { self.applied_split_refs.remove(sr); }
                self.refresh_level_disjoint();
            }
            ManifestDelta::PinSnapshot { name, lsn } => { self.pinned_snapshots.insert(name.clone(), *lsn); }
            ManifestDelta::UnpinSnapshot { name } => { self.pinned_snapshots.remove(name); }
            ManifestDelta::ClipInstall { added_l0, added_clips, added_split_refs } => {
                self.l0_ssts.extend(added_l0.iter().cloned()); self.sst_clips.extend(added_clips.iter().map(|(k, v)| (k.clone(), v.clone())));
                self.applied_split_refs.extend(added_split_refs.iter().cloned());
            }
            ManifestDelta::ClipClear { removed_clips, removed_split_refs } => {
                for k in removed_clips { self.sst_clips.remove(k); }
                for sr in removed_split_refs { self.applied_split_refs.remove(sr); }
            }
            ManifestDelta::DropTenant { tid, lsn } => self.merge_drops([(*tid, *lsn)]),
            ManifestDelta::GcSweep { removed_retired_paths, min_retained_gc_ts } => {
                let rm: HashSet<&str> = removed_retired_paths.iter().map(String::as_str).collect();
                self.retired_objects.retain(|r| !rm.contains(r.path.as_str())); self.min_retained_gc_ts = *min_retained_gc_ts;
            }
        }
        Ok(())
    }
    pub fn decode(raw: &[u8]) -> R<Self> {
        if let Some(rest) = raw.strip_prefix(MNF3) {
            let body = verify_framed(rest, "manifest v3")?;
            when!(let Some((mut m, c, lt, sr)) = de_exact::<(Self, BTreeMap<String, SstClipMeta>, BTreeSet<(TenantId, TableId)>, BTreeSet<String>)>(body) => (m.sst_clips, m.mvcc_lock_tables, m.applied_split_refs) = (c, lt, sr); return Ok(m));
            when!(let Some((mut m, c, lt)) = de_exact::<(Self, BTreeMap<String, SstClipMeta>, BTreeSet<(TenantId, TableId)>)>(body) => (m.sst_clips, m.mvcc_lock_tables) = (c, lt); return Ok(m));
            let (mut m, clips): (Self, BTreeMap<String, SstClipMeta>) = de_exact(body).ok_or_else(|| cor("invalid framed manifest v3"))?;
            m.sst_clips = clips; return Ok(m);
        }
        if let Some(rest) = raw.strip_prefix(MNF2) { return de_exact(verify_framed(rest, "manifest")?).ok_or_else(|| cor("invalid framed manifest")); }
        de_exact(raw).or_else(|| de_exact(raw).map(|(b, p, h)| Self::from_base(b, p, h))).or_else(|| de_exact(raw).map(|b| Self::from_base(b, None, vec![])))
            .ok_or_else(|| cor("decode manifest: corrupt or trailing bytes"))
    }
    pub fn record_epoch_wal_range(&mut self, ep: Epoch, first: u64, last: u64) {
        ret_if!(first == 0 || last < first, ()); let h = &mut self.epoch_wal_history;
        if let Some(i) = h.iter().rposition(|r| r.writer_epoch == ep && r.last_wal_seq.saturating_add(1) >= first) {
            let (nf, nl) = (h[i].first_wal_seq.min(first), h[i].last_wal_seq.max(last));
            let ov = h.iter().any(|r| r.writer_epoch != ep && r.first_wal_seq <= nl && r.last_wal_seq >= nf);
            when!(!ov => (h[i].first_wal_seq, h[i].last_wal_seq) = (nf, nl); return);
        }
        h.push(EpochWalRange { writer_epoch: ep, first_wal_seq: first, last_wal_seq: last });
    }
    pub(crate) fn record_flushed_wal(&mut self, seq: u64, ts: Lsn, ms: u64, uses_ep: bool) {
        let prev = self.last_flushed_wal_seq;
        (self.last_flushed_wal_seq, self.last_flushed_ts, self.last_flushed_unix_ms) = (prev.max(seq), self.last_flushed_ts.max(ts), self.last_flushed_unix_ms.max(ms));
        if uses_ep && seq > 0 {
            let ep = self.writer_epoch;
            let other = self.epoch_wal_history.iter().filter(|r| r.writer_epoch != ep).map(|r| r.last_wal_seq).max().unwrap_or(0);
            let first = prev.max(other).saturating_add(1); when!(seq >= first => self.record_epoch_wal_range(ep, first, seq));
        }
    }
}
pub(crate) enum ManifestLeaseAction { Check, Fence }
type LeaseExpiredFn = Arc<dyn Fn(ManifestLeaseAction) -> bool + Send + Sync>;
def_struct! { pub struct ManifestCoordinator(Arc<dyn Mcb>, Mutex<(Manifest, u64, String)>, Arc<AtomicBool>, OnceLock<LeaseExpiredFn>); }
impl ManifestCoordinator {
    def_fns! {
        pub(crate) fn bind_lease_check(&self, f: LeaseExpiredFn) { let _ = self.3.set(f); }
        pub fn backend(&self) -> &Arc<dyn Mcb> { &self.0 }
        pub fn is_fenced(&self) -> bool { self.2.load(ACQ) || self.3.get().is_some_and(|f| f(ManifestLeaseAction::Check)) }
        pub fn mark_fenced(&self) {
            if let Some(check) = self.3.get() { check(ManifestLeaseAction::Fence); }
            self.2.store(true, REL);
        }
        pub async fn open_and_fence(store: Osc, fenced: Arc<AtomicBool>) -> R<Self> { Self::open_with_backend(Arc::new(Osm::new(store)), fenced, 0, None).await }
        pub async fn open_with_backend(b: Arc<dyn Mcb>, fenced: Arc<AtomicBool>, term: u64, lid: Option<i64>) -> R<Self> {
            let (m, rev) = b.open_and_fence_manifest(term, lid).await.inspect_err(|e| when!(matches!(e, E::WriterFenced) => fenced.store(true, REL)))?;
            let path = Self::path_for(&*b, &m); Ok(Self(b, Mutex::new((m, rev, path)), fenced, OnceLock::new()))
        }
        fn path_for(b: &dyn Mcb, m: &Manifest) -> String { pick!(b.uses_epoch_paths() => epoch_manifest_path(m.writer_epoch, m.manifest_id) ; manifest_path(m.manifest_id)) }
        pub async fn current(&self) -> Manifest { self.1.lock().await.0.clone() }
    }
    pub async fn update<F: FnOnce(&mut Manifest)>(&self, mutate: F) -> R<Manifest> { self.update_checked(mutate).await.map_err(|(e, _)| e) }
    pub(crate) async fn update_checked<F: FnOnce(&mut Manifest)>(&self, mutate: F) -> Result<Manifest, (E, bool)> {
        self.try_update_checked(|m| { mutate(m); true }).await?.ok_or_else(|| (int_err("update aborted"), true))
    }
    async fn run_update_checked<P, Fut, F>(&self, pre: P, mutate: F) -> Result<Option<Manifest>, (E, bool)>
    where P: FnOnce(u64) -> Fut, Fut: std::future::Future<Output = R<()>>, F: FnOnce(&mut Manifest) -> bool {
        if self.is_fenced() { return Err((E::WriterFenced, true)); }
        let mut g = self.1.lock().await; if self.is_fenced() { return Err((E::WriterFenced, true)); }
        let next_mid = g.0.manifest_id.checked_add(1).ok_or_else(|| (cor("u64 sequence overflow"), true))?;
        pre(next_mid).await.map_err(|e| (e, true))?; if self.is_fenced() { return Err((E::WriterFenced, true)); }
        let mut next = g.0.clone(); (next.manifest_id, next.prev_manifest_path, next.pending_delta) = (next_mid, Some(g.2.clone()), None);
        if !mutate(&mut next) { return Ok(None); }
        if g.0.delta_chain_depth < MANIFEST_DELTA_CHECKPOINT_INTERVAL && let Some(delta) = Manifest::diff_to_delta(&g.0, &next) {
            let depth = g.0.delta_chain_depth + 1; next.delta_chain_depth = depth;
            next.pending_delta = Some(Arc::new(ManifestDeltaFrame { manifest_id: next.manifest_id, prev_manifest_path: g.2.clone(), writer_epoch: next.writer_epoch, compactor_epoch: next.compactor_epoch, lease_term: next.lease_term, chain_depth: depth, delta }));
        } else { (next.delta_chain_depth, next.pending_delta) = (0, None); }
        match self.0.commit_manifest(&next, g.0.writer_epoch, g.1).await {
            Ok(nr) => { next.pending_delta = None; (g.0, g.1, g.2) = (next.clone(), nr, Self::path_for(&*self.0, &next)); Ok(Some(next)) }
            Err(Cpe::AlreadyExists) => { self.mark_fenced(); Err((E::WriterFenced, true)) }
            Err(Cpe::Other(e)) => {
                let newer = !matches!(self.0.load_latest_manifest_after(g.0.manifest_id).await, Ok(None));
                if matches!(e, E::WriterFenced) || newer { self.mark_fenced(); return Err((E::WriterFenced, false)); }
                Err((e, false))
            }
        }
    }
    pub(crate) async fn update_after_checked<P, Fut, F>(&self, pre: P, mutate: F) -> Result<Manifest, (E, bool)>
    where P: FnOnce(u64) -> Fut, Fut: std::future::Future<Output = R<()>>, F: FnOnce(&mut Manifest) {
        self.run_update_checked(pre, |m| { mutate(m); true }).await?.ok_or_else(|| (int_err("aborted"), true))
    }
    pub(crate) async fn try_update_checked<F: FnOnce(&mut Manifest) -> bool>(&self, f: F) -> Result<Option<Manifest>, (E, bool)> { self.run_update_checked(|_| async { Ok(()) }, f).await }
    pub async fn try_update<F: FnOnce(&mut Manifest) -> bool>(&self, f: F) -> R<Option<Manifest>> { self.try_update_checked(f).await.map_err(|(e, _)| e) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coord::{ManifestEntryRef, MetadataCommitBackend, WalEntryRef};
    use crate::store::ConditionalPutError;
    use bytes::Bytes;
    use std::sync::atomic::Ordering;
    struct FencingMockBackend { manifest: Manifest }
    #[async_trait::async_trait]
    impl MetadataCommitBackend for FencingMockBackend {
        async fn load_latest_manifest(&self) -> DbResult<Option<Manifest>> { Ok(Some(self.manifest.clone())) }
        async fn open_and_fence_manifest(&self, _: u64, _: Option<i64>) -> DbResult<(Manifest, u64)> { Ok((self.manifest.clone(), 1)) }
        async fn commit_manifest(&self, _: &Manifest, _: u64, _: u64) -> Result<u64, ConditionalPutError> { Err(ConditionalPutError::Other(DbError::WriterFenced)) }
        async fn load_latest_manifest_after(&self, _: u64) -> DbResult<Option<Manifest>> { Ok(None) }
        async fn list_manifest_refs(&self) -> DbResult<Vec<ManifestEntryRef>> { Ok(Vec::new()) }
        async fn commit_wal_segment(&self, _: &WalEntryRef, _: Bytes, _: u64) -> Result<(), ConditionalPutError> { Ok(()) }
        async fn list_wal_refs_after(&self, _: u64) -> DbResult<Vec<WalEntryRef>> { Ok(Vec::new()) }
        async fn get_wal_ref(&self, _: u64) -> DbResult<Option<WalEntryRef>> { Ok(None) }
        async fn prune_wal_index_le(&self, _: u64, _: u64) -> DbResult<()> { Ok(()) }
    }
    #[tokio::test]
    async fn test_bug128_manifest_coordinator_fences_immediately_on_writer_fenced() {
        let mut m = Manifest::initial(); (m.manifest_id, m.writer_epoch) = (1, 1); let fenced = Arc::new(AtomicBool::new(false));
        let coord = ManifestCoordinator::open_with_backend(Arc::new(FencingMockBackend { manifest: m }), fenced.clone(), 1, None).await.unwrap();
        assert!(!coord.is_fenced()); assert!(matches!(coord.update(|m| m.last_flushed_wal_seq += 1).await, Err(DbError::WriterFenced)));
        assert!(coord.is_fenced() && fenced.load(Ordering::Acquire));
    }
    #[tokio::test]
    async fn phase2_delta_manifest_smddmnf4_auto_checkpoints_every_64_changes() {
        let store = Osc::new(&simpledb_common::config::ObjectStoreConfig::Memory).unwrap();
        let coord = ManifestCoordinator::open_and_fence(store.clone(), Arc::new(AtomicBool::new(false))).await.unwrap();
        let mk_sst = |i: u64| SstMeta {
            id: format!("sst-{i:04}"), path: format!("sst/sst-{i:04}.sst"), level: 0, file_size: 4096, meta_tail_offset: 3900,
            min_user_key: Bytes::from(format!("k-{i:04}-a")), max_user_key: Bytes::from(format!("k-{i:04}-z")),
            min_ts: i + 1, max_ts: i + 10, entry_count: 100, tenant_bytes: BTreeMap::from([(1, 4096)]),
        }; let mut last = coord.current().await; for i in 1..=70u64 {
            last = coord.update(|m| {
                if i <= 20 { m.l0_ssts.push(mk_sst(i)); (m.last_flushed_wal_seq, m.last_flushed_ts) = (i, i * 10); }
                else if i % 2 == 1 { m.pinned_snapshots.insert(format!("snap-{i}"), i * 10); }
                else { m.pinned_snapshots.remove(&format!("snap-{}", i - 1)); }
            }).await.unwrap();
        }
        let raw_22 = store.get(&manifest_path(22)).await.unwrap().unwrap(); assert!(raw_22.starts_with(MNF4));
        let full_22 = decode_manifest_with_store(&store, &raw_22).await.unwrap(); assert!(raw_22.len() < full_22.encode().unwrap().len());
        let raw_ckpt = store.get(&manifest_path(66)).await.unwrap().unwrap(); assert!(raw_ckpt.starts_with(MNF2) || raw_ckpt.starts_with(MNF3));
        let loaded = load_latest_manifest(&store).await.unwrap().unwrap();
        assert_eq!((loaded.manifest_id, loaded.l0_ssts, loaded.pinned_snapshots, loaded.last_flushed_wal_seq), (last.manifest_id, last.l0_ssts, last.pinned_snapshots, last.last_flushed_wal_seq));
    }
    #[test]
    fn sec_manifest_apply_delta_rejects_oom_level_count_and_oob_level() {
        let mut m = Manifest::initial();
        let oom_frame = ManifestDeltaFrame {
            manifest_id: 2,
            prev_manifest_path: manifest_path(1),
            writer_epoch: 1,
            compactor_epoch: 0,
            lease_term: 0,
            chain_depth: 1,
            delta: ManifestDelta::Compact {
                removed_l0_ids: vec![],
                removed_level_ids: vec![],
                added_levels: vec![],
                new_level_count: 100_000,
                added_retired: vec![],
                min_retained_gc_ts: 0,
                removed_clips: vec![],
                removed_split_refs: vec![],
            },
        };
        assert!(matches!(m.apply_delta(&oom_frame), Err(DbError::Corruption(_))));
        let oob_frame = ManifestDeltaFrame {
            delta: ManifestDelta::Compact {
                removed_l0_ids: vec![],
                removed_level_ids: vec![],
                added_levels: vec![(
                    12,
                    0,
                    SstMeta {
                        id: "x".into(), path: "sst/x.sst".into(), level: 12, file_size: 1, meta_tail_offset: 0,
                        min_user_key: Bytes::new(), max_user_key: Bytes::new(), min_ts: 1, max_ts: 1, entry_count: 1,
                        tenant_bytes: BTreeMap::new(),
                    },
                )],
                new_level_count: 2,
                added_retired: vec![],
                min_retained_gc_ts: 0,
                removed_clips: vec![],
                removed_split_refs: vec![],
            },
            ..oom_frame
        };
        assert!(matches!(m.apply_delta(&oob_frame), Err(DbError::Corruption(_))));
    }

    #[tokio::test]
    async fn sec_cd20_manifest_path_validation_and_delta_monotonicity() {
        assert!(is_valid_manifest_path(&manifest_path(1)));
        assert!(is_valid_manifest_path(&epoch_manifest_path(2, 5)));
        assert!(is_valid_manifest_path(&epoch_manifest_path_unique(2, 5)));
        for bad in [
            "",
            "../manifest/00000000000000000001.manifest",
            "manifest/../00000000000000000001.manifest",
            "manifest//00000000000000000001.manifest",
            "manifest\\00000000000000000001.manifest",
            "manifest/sub/00000000000000000001.manifest",
            "wal/00000000000000000001.wal",
            "sst/00000000000000000001.sst",
            "manifest/not_a_manifest.txt",
            "manifest/arbitrary.manifest",
            "/manifest/00000000000000000001.manifest",
        ] {
            assert!(!is_valid_manifest_path(bad), "expected invalid manifest path: {bad:?}");
        }

        // 1. `decode_manifest_with_store` rejects delta frame with invalid `prev_manifest_path`
        //    BEFORE issuing any `store.get` or polluting cache.
        let store = Osc::new(&simpledb_common::config::ObjectStoreConfig::Memory).unwrap();
        let base = Manifest::initial();
        store.put("secret/outside.txt", base.encode().unwrap()).await.unwrap();
        let evil_frame = ManifestDeltaFrame {
            manifest_id: 2,
            prev_manifest_path: "secret/outside.txt".into(),
            writer_epoch: 1,
            compactor_epoch: 1,
            lease_term: 0,
            chain_depth: 1,
            delta: ManifestDelta::PinSnapshot { name: "s".into(), lsn: 1 },
        };
        let encoded_evil = evil_frame.encode().unwrap();
        let gets_before = store.metrics().gets;
        assert!(matches!(
            decode_manifest_with_store(&store, &encoded_evil).await,
            Err(DbError::Corruption(_))
        ));
        assert_eq!(store.metrics().gets, gets_before, "invalid prev_manifest_path must fail before store.get");

        // 2. `apply_delta` enforces `manifest_id == self.manifest_id + 1` and `writer_epoch >= self.writer_epoch`.
        let mut m = Manifest::initial();
        m.manifest_id = 5;
        m.writer_epoch = 3;
        for bad_id in [4u64, 5, 7] {
            let f = ManifestDeltaFrame {
                manifest_id: bad_id,
                prev_manifest_path: manifest_path(5),
                writer_epoch: 3,
                compactor_epoch: 1,
                lease_term: 0,
                chain_depth: 1,
                delta: ManifestDelta::PinSnapshot { name: "s".into(), lsn: 1 },
            };
            assert!(
                matches!(m.apply_delta(&f), Err(DbError::Corruption(_))),
                "expected non-monotonic manifest_id={bad_id} after 5 to be rejected"
            );
            assert_eq!(m.manifest_id, 5);
        }
        let regressed_ep = ManifestDeltaFrame {
            manifest_id: 6,
            prev_manifest_path: manifest_path(5),
            writer_epoch: 2,
            compactor_epoch: 1,
            lease_term: 0,
            chain_depth: 1,
            delta: ManifestDelta::PinSnapshot { name: "s".into(), lsn: 1 },
        };
        assert!(matches!(m.apply_delta(&regressed_ep), Err(DbError::Corruption(_))));
        assert_eq!((m.manifest_id, m.writer_epoch), (5, 3));

        // Valid monotonic delta applies cleanly.
        let ok_frame = ManifestDeltaFrame { writer_epoch: 3, ..regressed_ep };
        m.apply_delta(&ok_frame).unwrap();
        assert_eq!((m.manifest_id, m.writer_epoch), (6, 3));
    }
}
