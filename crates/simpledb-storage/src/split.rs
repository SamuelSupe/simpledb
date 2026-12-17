use crate::engine::{PrimaryStorage, StorageEngine};
use crate::manifest::{SstClipMeta, SstMeta};
use crate::prelude::*;
use crate::{prefix_end_ok, wal::WriteOp};
use async_trait::async_trait;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use simpledb_common::codec::{DATA_TAG_MVCC_WRITE, TENANT_NS_DATA, encode_mvcc_data_table_prefix as data_pfx, encode_mvcc_lock_table_prefix as lock_pfx, encode_mvcc_write_key_prefix as write_key_pfx, encode_mvcc_write_table_prefix as write_pfx, encode_table_all_data_prefix as all_pfx, parse_mvcc_lock_key, prefix_end, tenant_key_bounds_stack};
use simpledb_common::{Durability, config::ObjectStoreConfig as Ocfg};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
#[async_trait]
pub trait SstRefTracker: Send + Sync {
    async fn add_ref(&self, sst_path: &str, holder_id: &str) -> R<usize>;
    async fn remove_ref(&self, sst_path: &str, holder_id: &str) -> R<usize>;
    async fn has_active_ref(&self, sst_path: &str) -> R<bool>;
}
#[derive(Default)]
pub struct InMemorySstRefTracker { refs: Mutex<HashMap<String, BTreeSet<String>>> }
impl InMemorySstRefTracker {
    pub fn new() -> Arc<Self> { Arc::new(Self::default()) }
    pub fn ref_count(&self, sst_path: &str) -> usize { self.refs.lock().get(sst_path).map_or(0, BTreeSet::len) }
    pub fn holders(&self, sst_path: &str) -> Vec<String> { self.refs.lock().get(sst_path).map(|s| s.iter().cloned().collect()).unwrap_or_default() }
}
#[async_trait]
impl SstRefTracker for InMemorySstRefTracker {
    async fn add_ref(&self, sst_path: &str, holder_id: &str) -> R<usize> {
        let mut g = self.refs.lock(); let entry = g.entry(sst_path.to_owned()).or_default(); entry.insert(holder_id.to_owned()); Ok(entry.len())
    }
    async fn remove_ref(&self, sst_path: &str, holder_id: &str) -> R<usize> {
        let mut g = self.refs.lock(); let rem = g.get_mut(sst_path).map_or(0, |s| { s.remove(holder_id); s.len() });
        if rem == 0 { g.remove(sst_path); }
        Ok(rem)
    }
    async fn has_active_ref(&self, sst_path: &str) -> R<bool> { Ok(self.refs.lock().get(sst_path).is_some_and(|s| !s.is_empty())) }
}

/// Phase B3: Cross-process, restart-safe shared-SST reference tracker backed by durable `.pin`
/// marker objects in the underlying object store (`sst_refs/{sst_key}/{holder_key}.pin`).
pub struct ObjectStoreSstRefTracker {
    store: crate::store::ObjectStoreClient,
}
impl ObjectStoreSstRefTracker {
    pub fn new(store: crate::store::ObjectStoreClient) -> Arc<Self> { Arc::new(Self { store }) }
    fn sst_prefix(sst_path: &str) -> String {
        let norm = sst_path.trim_start_matches("sst/").replace('/', "__");
        format!("sst_refs/{norm}/")
    }
    fn pin_key(sst_path: &str, holder_id: &str) -> String {
        let h: String = holder_id.chars().map(|c| if c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.') { c } else { '_' }).collect();
        format!("{}{h}.pin", Self::sst_prefix(sst_path))
    }
}
#[async_trait]
impl SstRefTracker for ObjectStoreSstRefTracker {
    async fn add_ref(&self, sst_path: &str, holder_id: &str) -> R<usize> {
        self.store.put(&Self::pin_key(sst_path, holder_id), B::from_static(b"1")).await?;
        let n = self.store.list_prefix(&Self::sst_prefix(sst_path)).await?.len();
        Ok(n.max(1))
    }
    async fn remove_ref(&self, sst_path: &str, holder_id: &str) -> R<usize> {
        let _ = self.store.delete(&Self::pin_key(sst_path, holder_id)).await;
        Ok(self.store.list_prefix(&Self::sst_prefix(sst_path)).await?.len())
    }
    async fn has_active_ref(&self, sst_path: &str) -> R<bool> {
        Ok(!self.store.list_prefix(&Self::sst_prefix(sst_path)).await?.is_empty())
    }
}
def_struct! {
    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct SplitSnapshotDescriptor {
        pub split_id: String, pub source_cell_id: String, pub tenant_id: TenantId,
        pub table_id: TableId, pub cutover_lsn: Lsn, pub clip_start: Option<B>, pub clip_end: Option<B>, pub shared_ssts: Vec<SstMeta>,
        #[serde(default)] pub source_object_store_json: Option<String>,
        #[serde(default)] pub per_sst_clips: BTreeMap<String, (Option<B>, Option<B>)>,
    }
    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct SplitDeltaBatch { pub split_id: String, pub tenant_id: TenantId, pub from_lsn: Lsn, pub up_to_lsn: Lsn, pub ops: Vec<WriteOp> }
}
fn bound_opt<T: Ord>(a: Option<T>, b: Option<T>, max: bool) -> Option<T> {
    match (a, b) { (Some(x), Some(y)) => Some(pick!(max => x.max(y) ; x.min(y))), (x, y) => x.or(y) }
}
fn write_to_data_bounds(ds: &[u8], de: &[u8], es: &[u8], ee: &[u8]) -> (Vec<u8>, Vec<u8>) {
    let mut d_lo = ds.to_vec(); if es.len() > 15 && es[14] == DATA_TAG_MVCC_WRITE { d_lo.extend_from_slice(&es[15..]); }
    let d_hi = if ee.len() >= 15 && ee[14] == DATA_TAG_MVCC_WRITE { let mut v = ds.to_vec(); v.extend_from_slice(&ee[15..]); v } else { de.to_vec() };
    (d_lo, d_hi)
}
type ClipMap = BTreeMap<String, (Option<B>, Option<B>)>;
fn matching_split_ssts(m: &crate::manifest::Manifest, tid: TenantId, tbl: TableId, cs: &Option<B>, ce: &Option<B>) -> (Vec<SstMeta>, ClipMap) {
    let (mut ssts, mut clips) = (Vec::new(), BTreeMap::new()); for s in m.l0_ssts.iter().chain(m.levels.iter().flatten()) {
        let ex = m.sst_clips.get(&s.id); let s0 = bound_opt(cs.clone(), ex.and_then(|c| c.clip_start.clone()), true);
        let e0 = bound_opt(ce.clone(), ex.and_then(|c| c.clip_end.clone()), false);
        cont_if!(s0.as_ref().zip(e0.as_ref()).is_some_and(|(a, b)| a >= b) || !sst_overlaps_split_clip(s, tid, tbl, s0.as_deref(), e0.as_deref()));
        when!(ex.is_some() => _ = clips.insert(s.id.clone(), (s0, e0))); ssts.push(s.clone());
    }
    (ssts, clips)
}
def_fns! {
    pub fn is_valid_sst_path(p: &str) -> bool {
        p.starts_with("sst/") && p.ends_with(".sst") && !p.contains("..") && !p.contains('\\') && !p.contains('\0')
            && p.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'/' | b'_' | b'-' | b'.'))
    }
    pub fn sst_overlaps_split_clip(s: &SstMeta, tid: TenantId, tbl: TableId, cs: Option<&[u8]>, ce: Option<&[u8]>) -> bool {
        let hit = |a: &[u8], b: &[u8]| a < b && s.max_user_key.as_ref() >= a && s.min_user_key.as_ref() < b;
        let (ts, ds) = (all_pfx(tid, tbl), data_pfx(tid, tbl)); let cs = cs.map_or(ts.as_ref(), |c| ts.as_ref().max(c));
        ret_if!(prefix_end(&ts).is_some_and(|te| hit(cs, ce.map_or(&te, |c| te.as_ref().min(c)))), true);
        prefix_end(&ds).is_some_and(|de| hit(&ds, &de))
    }
    fn to_op(k: B, v: Option<B>) -> WriteOp { pick!(let Some(val) = v => WriteOp::put(k, val) ; WriteOp::del(k)) }
    pub fn build_clip_meta(desc: &SplitSnapshotDescriptor, sst_id: &str) -> SstClipMeta {
        let ws = write_pfx(desc.tenant_id, desc.table_id);
        let (ps, pe) = desc.per_sst_clips.get(sst_id).map_or((None, None), |(s, e)| (s.clone(), e.clone())); SstClipMeta {
            clip_start: bound_opt(Some(ws.clone()), bound_opt(desc.clip_start.clone(), ps, true), true),
            clip_end: bound_opt(prefix_end(&ws), bound_opt(desc.clip_end.clone(), pe, false), false),
            shared_ref_id: Some(format!("{}:{}", desc.split_id, sst_id)),
        }
    }
}
impl PrimaryStorage {
    def_fns! {
    pub async fn export_zero_copy_split_snapshot(&self, sid: String, src_cell: String, tid: TenantId, tbl: TableId, cs: Option<B>, ce: Option<B>) -> R<SplitSnapshotDescriptor> {
        self.flush_memtable().await?;
        let (tracker_opt, pending_holder) = (self.sst_ref_tracker(), format!("split-pending:{sid}"));
        // Phase F2: Hold `L_COMPACT` across selecting split SSTs, adding `holder` + `pending_holder`
        // pins, and committing the manifest update so compaction can never retire a selected SST
        // before its pins exist; on error only remove `pending_holder` (never wipe a live `holder` pin).
        let (cutover_lsn, shared_ssts, per_sst_clips) = self.export_split_under_compact_lock(|cur_m, mc| {
            let (sid_c, pending_c, tracker_c, cs_c, ce_c) = (sid.clone(), pending_holder.clone(), tracker_opt.clone(), cs.clone(), ce.clone());
            async move {
                let (mut shared_ssts, mut per_sst_clips) = matching_split_ssts(&cur_m, tid, tbl, &cs_c, &ce_c);
                // R1.1: Capture cutover_lsn from `cur_m` (matching the exact SST set selected under
                // L_COMPACT). Never overwrite it with a later `m.last_flushed_ts` from concurrent
                // L_FLUSH, or writes flushed during async ref-pinning would be skipped by delta sync!
                let cutover_lsn = cur_m.last_flushed_ts;
                if shared_ssts.is_empty() {
                    return Ok((None, (cutover_lsn, shared_ssts, per_sst_clips)));
                }
                let initial_paths: HashSet<String> = shared_ssts.iter().map(|s| s.path.clone()).collect();
                let mut pinned: Vec<String> = Vec::with_capacity(shared_ssts.len());
                if let Some((ref holder, ref tracker)) = tracker_c {
                    for s in &shared_ssts {
                        if let Err(e) = tracker.add_ref(&s.path, holder).await {
                            for p in &pinned { let _ = tracker.remove_ref(p, &pending_c).await; }
                            return Err(e);
                        }
                        if let Err(e) = tracker.add_ref(&s.path, &pending_c).await {
                            for p in &pinned { let _ = tracker.remove_ref(p, &pending_c).await; }
                            return Err(e);
                        }
                        pinned.push(s.path.clone());
                    }
                }
                let upd_res = mc.try_update(|m| {
                    let (mut cur_shared, cur_clips) = matching_split_ssts(m, tid, tbl, &cs_c, &ce_c);
                    // Only include SSTs from the captured `cur_m` snapshot (which are pinned when
                    // tracker is configured); any SST flushed concurrently after `cutover_lsn`
                    // will be faithfully transferred by `ExportSplitDelta(after_lsn = cutover_lsn)`.
                    cur_shared.retain(|s| initial_paths.contains(s.path.as_str()));
                    shared_ssts = cur_shared;
                    per_sst_clips = cur_clips;
                    ret_if!(shared_ssts.is_empty(), false);
                    m.retired_objects.retain(|o| !shared_ssts.iter().any(|s| s.path == o.path));
                    for s in &shared_ssts {
                        let e = m.sst_clips.entry(s.id.clone()).or_default();
                        if e.shared_ref_id.is_none() {
                            let rid = format!("{sid_c}:src:{}", s.id);
                            if tracker_c.is_none() { m.applied_split_refs.insert(rid.clone()); }
                            e.shared_ref_id = Some(rid);
                        }
                    }
                    true
                }).await;
                match upd_res {
                    Ok(updated) => {
                        if let Some((_, ref tracker)) = tracker_c {
                            let final_paths: HashSet<&str> = shared_ssts.iter().map(|s| s.path.as_str()).collect();
                            for p in &pinned {
                                if !final_paths.contains(p.as_str()) {
                                    let _ = tracker.remove_ref(p, &pending_c).await;
                                }
                            }
                        }
                        Ok((updated, (cutover_lsn, shared_ssts, per_sst_clips)))
                    }
                    Err(e) => {
                        if let Some((_, ref tracker)) = tracker_c {
                            for p in &pinned { let _ = tracker.remove_ref(p, &pending_c).await; }
                        }
                        Err(e)
                    }
                }
            }
        }).await?;
        let cfg = self.object_store_config(); let src_json = matches!(cfg, Ocfg::LocalFs { .. }).then(|| serde_json::to_string(cfg).ok()).flatten();
        Ok(SplitSnapshotDescriptor { split_id: sid, source_cell_id: src_cell, tenant_id: tid, table_id: tbl, cutover_lsn, clip_start: cs, clip_end: ce, shared_ssts, source_object_store_json: src_json, per_sst_clips })
    }
    pub async fn install_zero_copy_split_ssts(&self, desc: &SplitSnapshotDescriptor) -> R<usize> {
        ret_if!(desc.shared_ssts.is_empty(), Ok(0));
        for s in &desc.shared_ssts { bail_if!(!is_valid_sst_path(&s.path), E::Forbidden(format!("invalid SST '{}'", s.path))); }
        let src = desc.source_object_store_json.as_deref().and_then(|s| serde_json::from_str::<Ocfg>(s).ok()).filter(|c| matches!(c, Ocfg::LocalFs { .. }));
        let mut max_ts = desc.cutover_lsn;
        for s in &desc.shared_ssts { self.object_store().ensure_sst_from_source(&s.path, src.as_ref()).await?; max_ts = max_ts.max(s.max_ts); }
        let (tracker_opt, mut added) = (self.sst_ref_tracker(), Vec::new()); if let Some((ref holder, ref tracker)) = tracker_opt {
            let cur_m = self.current_manifest_snapshot();
            for s in &desc.shared_ssts {
                let already_live = cur_m.l0_ssts.iter().chain(cur_m.levels.iter().flatten()).any(|live| live.path == s.path);
                tracker.add_ref(&s.path, holder).await?;
                if !already_live { added.push(s.path.clone()); }
            }
        }
        let res: R<()> = async { when!(max_ts > 0 => _ = self.advance_lsn_at_least(max_ts).await?); self.flush_memtable().await?; self.install_shared_split_ssts(desc).await }.await;
        if let Err(e) = res {
            if let Some((ref holder, ref tracker)) = tracker_opt { for p in &added { let _ = tracker.remove_ref(p, holder).await; } }
            return Err(e);
        }
        if let Some((_, ref tracker)) = tracker_opt {
            let ph = format!("split-pending:{}", desc.split_id); for s in &desc.shared_ssts { let _ = tracker.remove_ref(&s.path, &ph).await; }
        }
        Ok(desc.shared_ssts.len())
    }
    pub async fn export_split_delta(&self, split_id: String, tid: TenantId, tbl: TableId, after_lsn: Lsn, cs: Option<&[u8]>, ce: Option<&[u8]>) -> R<SplitDeltaBatch> {
        let up_to_lsn = self.visible_lsn(); self.ensure_external_read_durable(up_to_lsn).await?;
        let (ws, ds, ls) = (write_pfx(tid, tbl), data_pfx(tid, tbl), lock_pfx(tid, tbl));
        let (we, de, le) = (prefix_end_ok(&ws)?, prefix_end_ok(&ds)?, prefix_end_ok(&ls)?);
        let (es, ee) = (cs.map_or(ws.as_ref(), |c| ws.as_ref().max(c)), ce.map_or(we.as_ref(), |c| we.as_ref().min(c)));
        let (ds_c, de_c) = write_to_data_bounds(&ds, &de, es, ee); let mut ops = Vec::new(); if es < ee {
            if up_to_lsn > after_lsn {
                for (s, e) in [(es, ee), (ds_c.as_slice(), de_c.as_slice())] {
                    if s < e { ops.extend(self.scan_changes_since(s, e, after_lsn, up_to_lsn).await?.into_iter().map(|(k, v)| to_op(k, v))); }
                }
            }
            let in_clip = |k: &[u8]| parse_mvcc_lock_key(k).is_none_or(|(_, _, lk)| { let wp = write_key_pfx(tid, tbl, lk); prefix_end(&wp).as_deref().is_none_or(|p| p > es) && wp.as_ref() < ee });
            let mut live = HashSet::new();
            for (k, v) in self.scan_raw(&ls, &le, up_to_lsn).await? { cont_if!(!in_clip(&k)); live.insert(k.clone()); ops.push(WriteOp::put(k, v)); }
            if up_to_lsn > after_lsn {
                for (k, v) in self.scan_changes_since(&ls, &le, after_lsn, up_to_lsn).await? { cont_if!(v.is_some() || !in_clip(&k) || !live.insert(k.clone())); ops.push(WriteOp::del(k)); }
            }
        }
        Ok(SplitDeltaBatch { split_id, tenant_id: tid, from_lsn: after_lsn, up_to_lsn, ops })
    }
    pub async fn apply_split_delta(&self, batch: SplitDeltaBatch) -> R<Lsn> {
        ret_if!(batch.ops.is_empty(), Ok(self.visible_lsn())); let (pfx, end, elen) = tenant_key_bounds_stack(batch.tenant_id); for op in &batch.ops {
            let k = op.key().as_ref();
            bail_if!(k < pfx.as_slice() || k >= &end[..elen] || k.len() <= 9 || k[9] != TENANT_NS_DATA, E::Forbidden(format!("cross-tenant or non-data split delta for {}", batch.tenant_id)));
        }
        self.commit_batch(batch.tenant_id, batch.ops, Durability::Sync).await
    }
    pub async fn trim_split_source_range(&self, tid: TenantId, tbl: TableId, cs: Option<&[u8]>, ce: Option<&[u8]>) -> R<usize> {
        let (ws, ds) = (write_pfx(tid, tbl), data_pfx(tid, tbl)); let (we, de) = (prefix_end_ok(&ws)?, prefix_end_ok(&ds)?);
        let (es, ee) = (cs.map_or(ws.as_ref(), |c| ws.as_ref().max(c)), ce.map_or(we.as_ref(), |c| we.as_ref().min(c))); ret_if!(es >= ee, Ok(0));
        let (ds_c, de_c) = write_to_data_bounds(&ds, &de, es, ee);
        // Phase F2: Paginate deletion in 1,024-key batches instead of materializing all partition
        // keys into one unbounded Vec<WriteOp>.
        let (vis, mut total) = (self.visible_lsn(), 0usize);
        for (s, e) in [(es, ee), (ds_c.as_slice(), de_c.as_slice())] {
            if s >= e { continue; }
            let mut cur = s.to_vec();
            while cur.as_slice() < e {
                let page = self.scan_raw_limit(&cur, e, vis, 1024).await?;
                if page.is_empty() { break; }
                let mut next_cur = page.last().unwrap().0.to_vec();
                next_cur.push(0);
                let ops: Vec<WriteOp> = page.into_iter().map(|(k, _)| WriteOp::del(k)).collect();
                total += ops.len();
                self.commit_batch(tid, ops, Durability::Sync).await?;
                cur = next_cur;
            }
        }
        Ok(total)
    }
    }
}
