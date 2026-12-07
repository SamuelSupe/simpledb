use std::cmp::Reverse;
use std::collections::{BTreeSet, BinaryHeap, HashSet, VecDeque};

use bytes::Bytes;
use simpledb_common::codec::{InternalKey, decode_mvcc_key, extract_tenant_id, is_idem_key, is_idem_value_expired};
use simpledb_common::config::StorageConfig;
use simpledb_common::{DbResult, Lsn, now_unix_ms, now_unix_secs};
use ulid::Ulid;

use crate::cache::TieredCache;
use crate::manifest::{EpochWalRange, Manifest, ManifestCoordinator, RetiredObject, SstMeta, parse_epoch_manifest_path};
use crate::memtable::{EntryValue, MemTable};
use crate::sstable::{SstBuilder, SstCursor, SstReader};
use crate::store::ObjectStoreClient;
use crate::wal::{parse_any_wal_path, parse_epoch_wal_path};

pub(crate) async fn write_sst(store: &ObjectStoreClient, level: u8, dir: &str, builder: SstBuilder) -> DbResult<SstMeta> {
    let built = builder.finish()?;
    let (id, file_size) = (Ulid::new().to_string(), built.bytes.len() as u64);
    let path = format!("sst/{dir}/{id}.sst");
    store.put(&path, built.bytes).await?;
    Ok(SstMeta {
        id, path, level, file_size, meta_tail_offset: built.meta_tail_offset,
        min_user_key: built.bounds.min_user_key, max_user_key: built.bounds.max_user_key,
        min_ts: built.bounds.min_ts, max_ts: built.bounds.max_ts, entry_count: built.bounds.entry_count, tenant_bytes: built.tenant_bytes,
    })
}

pub async fn flush_memtable_to_l0(store: &ObjectStoreClient, manifest_coord: &ManifestCoordinator, mem: &MemTable, cfg: &StorageConfig) -> DbResult<Option<Manifest>> {
    if mem.is_empty() { return Ok(None); }
    let mut builder = SstBuilder::new(cfg.sst_block_size_bytes, cfg.bloom_bits_per_key);
    // P1-14 / INV-NEW-03: Preserve all MVCC entries on flush so historical snapshots / PITR < drop_lsn stay intact until compaction GC.
    for (ikey, val) in mem.iter_all_internal() { builder.add(ikey, val)?; }
    let (flush_wal_seq, flush_ts) = (mem.max_wal_seq(), mem.max_ts());
    let sst = (!builder.is_empty()).then_some(builder);
    let sst = match sst { Some(b) => Some(write_sst(store, 0, "l0", b).await?), None => None };
    let uses_epoch = manifest_coord.backend().uses_epoch_paths();
    let updated = manifest_coord.update(|m| {
        if let Some(s) = sst { m.l0_ssts.push(s); }
        let prev_seq = m.last_flushed_wal_seq;
        m.last_flushed_wal_seq = m.last_flushed_wal_seq.max(flush_wal_seq);
        m.last_flushed_ts = m.last_flushed_ts.max(flush_ts);
        if uses_epoch && flush_wal_seq > 0 {
            let cur_ep = m.writer_epoch;
            if let Some(last) = m.epoch_wal_history.iter_mut().find(|r| r.writer_epoch == cur_ep) {
                last.last_wal_seq = last.last_wal_seq.max(flush_wal_seq);
            } else {
                // P0-3B / INV-COORD-04: Never overlap prior epochs' recorded WAL ranges!
                let prior_max = m.epoch_wal_history.iter().filter(|r| r.writer_epoch != cur_ep).map(|r| r.last_wal_seq).max().unwrap_or(0);
                let first = prev_seq.max(prior_max).saturating_add(1);
                if flush_wal_seq >= first {
                    m.epoch_wal_history.push(EpochWalRange { writer_epoch: cur_ep, first_wal_seq: first, last_wal_seq: flush_wal_seq });
                }
            }
        }
    }).await?;
    Ok(Some(updated))
}

pub async fn compact_l0_to_l1(store: &ObjectStoreClient, cache: &TieredCache, manifest_coord: &ManifestCoordinator, safe_gc_ts: Lsn, cfg: &StorageConfig) -> DbResult<Option<Manifest>> {
    compact_l0_to_l1_opts(store, cache, manifest_coord, safe_gc_ts, cfg, false).await
}

pub(crate) struct ConcatSstCursor {
    store: ObjectStoreClient,
    cache: TieredCache,
    small_bytes: usize,
    metas: VecDeque<SstMeta>,
    cur: Option<Box<SstCursor>>,
}

impl ConcatSstCursor {
    pub(crate) fn new(store: ObjectStoreClient, cache: TieredCache, small_bytes: usize, metas: Vec<SstMeta>) -> Self {
        Self { store, cache, small_bytes, metas: VecDeque::from(metas), cur: None }
    }
    pub(crate) async fn next_internal(&mut self) -> DbResult<Option<(Bytes, EntryValue)>> {
        loop {
            if let Some(c) = &mut self.cur {
                if let Some(item) = c.next_internal(None).await? { return Ok(Some(item)); }
                self.cur = None;
            }
            let Some(next_meta) = self.metas.pop_front() else { return Ok(None); };
            self.cur = Some(Box::new(SstReader::open(self.store.clone(), self.cache.clone(), &next_meta, self.small_bytes).await?.into_cursor_all()));
        }
    }
}

enum CompSource {
    Single(Box<SstCursor>),
    Concat(Box<ConcatSstCursor>),
}

impl CompSource {
    async fn next_internal(&mut self) -> DbResult<Option<(Bytes, EntryValue)>> {
        match self {
            Self::Single(c) => c.next_internal(None).await,
            Self::Concat(st) => st.next_internal().await,
        }
    }
}

const LEVEL_BUDGET_BYTES: [u64; 3] = [
    256 * 1024 * 1024,       // L1 (levels[0]): 256 MiB
    2_560 * 1024 * 1024,     // L2 (levels[1]): 2.5 GiB
    25_600 * 1024 * 1024,    // L3 (levels[2]): 25 GiB
];

fn level_has_overlap(levels: &[Vec<SstMeta>], min_uk: &Bytes, max_uk: &Bytes) -> bool {
    levels.iter().any(|lvl| {
        lvl.iter().any(|s| s.max_user_key >= *min_uk && s.min_user_key <= *max_uk)
    })
}

#[allow(clippy::too_many_arguments)]
async fn stream_merge_into_ssts(
    store: &ObjectStoreClient,
    target_level_num: u8,
    dir: &str,
    mut sources: Vec<CompSource>,
    dropped_tenants: &std::collections::BTreeMap<simpledb_common::TenantId, Lsn>,
    gc_watermark: Lsn,
    is_bottommost: bool,
    cfg: &StorageConfig,
) -> DbResult<Vec<SstMeta>> {
    const TARGET_SST_BYTES: usize = 32 * 1024 * 1024;
    let now_ms = now_unix_ms();
    let mut heap: BinaryHeap<Reverse<(InternalKey, usize)>> = BinaryHeap::with_capacity(sources.len());
    let mut pending_vals: Vec<Option<EntryValue>> = vec![None; sources.len()];
    for (idx, src) in sources.iter_mut().enumerate() {
        if let Some((ikey, val)) = src.next_internal().await? {
            pending_vals[idx] = Some(val);
            heap.push(Reverse((InternalKey::from_raw(ikey), idx)));
        }
    }

    let (mut out_ssts, mut builder, mut approx_sst_bytes, mut cur_sst_uk) = (
        Vec::new(),
        SstBuilder::new(cfg.sst_block_size_bytes, cfg.bloom_bits_per_key),
        0usize,
        None::<Bytes>,
    );
    let (mut last_ikey, mut last_ukey, mut seen_base) = (None::<Bytes>, None::<Bytes>, false);

    while let Some(Reverse((InternalKey(ikey), src_idx))) = heap.pop() {
        let val = pending_vals[src_idx].take().expect("pending merge value");
        if let Some((nk, nv)) = sources[src_idx].next_internal().await? {
            pending_vals[src_idx] = Some(nv);
            heap.push(Reverse((InternalKey::from_raw(nk), src_idx)));
        }

        if last_ikey.as_ref() == Some(&ikey) { continue; }
        let (uk, ts) = decode_mvcc_key(&ikey)?;
        // P1-14 / INV-NEW-03: Only physically purge a dropped tenant once `drop_lsn <= gc_watermark`!
        if extract_tenant_id(uk).is_some_and(|t| dropped_tenants.get(&t).is_some_and(|&d| d <= gc_watermark)) { continue; }
        if last_ukey.as_deref() != Some(uk) { last_ukey = Some(Bytes::copy_from_slice(uk)); seen_base = false; }
        if ts <= gc_watermark {
            if seen_base { continue; }
            seen_base = true;
            if is_bottommost && matches!(val, EntryValue::Delete) { continue; }
            // P0-1: Physically reclaim expired `idem/` envelopes at bottommost level without writing tombstones!
            if is_bottommost && is_idem_key(uk) && matches!(&val, EntryValue::Put(b) if is_idem_value_expired(b, now_ms)) {
                continue;
            }
        }
        last_ikey = Some(ikey.clone());

        if approx_sst_bytes >= TARGET_SST_BYTES && cur_sst_uk.as_deref() != Some(uk) && !builder.is_empty() {
            let flushed = std::mem::replace(&mut builder, SstBuilder::new(cfg.sst_block_size_bytes, cfg.bloom_bits_per_key));
            out_ssts.push(write_sst(store, target_level_num, dir, flushed).await?);
            approx_sst_bytes = 0;
        }
        cur_sst_uk = Some(ikey.slice(..uk.len()));
        approx_sst_bytes += ikey.len() + val.approx_len() + 16;
        builder.add(ikey, val)?;
    }
    if !builder.is_empty() {
        out_ssts.push(write_sst(store, target_level_num, dir, builder).await?);
    }
    Ok(out_ssts)
}

pub async fn compact_l0_to_l1_opts(store: &ObjectStoreClient, cache: &TieredCache, manifest_coord: &ManifestCoordinator, safe_gc_ts: Lsn, cfg: &StorageConfig, force_l1_gc: bool) -> DbResult<Option<Manifest>> {
    let manifest = manifest_coord.current().await;
    let (l0, l1) = (manifest.l0_ssts.clone(), manifest.levels.first().cloned().unwrap_or_default());
    let gc_watermark = safe_gc_ts
        .min(manifest.last_flushed_ts)
        .min(manifest.min_pinned_lsn().unwrap_or(u64::MAX));
    let has_gcable_drop = manifest.dropped_tenants.values().any(|&d| d <= gc_watermark);
    let deeper_nonempty = manifest.levels.iter().skip(1).any(|lv| !lv.is_empty());

    if l0.is_empty() && l1.is_empty() && !deeper_nonempty { return Ok(None); }

    let mut latest_manifest: Option<Manifest> = None;

    // 1. Compact L0 (+ overlapping L1, or full L1 on force_l1_gc/drop) into L1 (levels[0])
    if !l0.is_empty() || (!l1.is_empty() && (has_gcable_drop || force_l1_gc)) {
        let l1_disjoint = l1.windows(2).all(|w| w[0].max_user_key < w[1].min_user_key);
        let (left_l1, mid_l1, right_l1): (Vec<SstMeta>, Vec<SstMeta>, Vec<SstMeta>) =
            if !force_l1_gc && !has_gcable_drop && !l0.is_empty() && !l1.is_empty() && l1_disjoint {
                let l0_min = l0.iter().map(|s| &s.min_user_key).min().unwrap();
                let l0_max = l0.iter().map(|s| &s.max_user_key).max().unwrap();
                let lo_idx = l1.partition_point(|s| s.max_user_key < *l0_min);
                let hi_idx = l1.partition_point(|s| s.min_user_key <= *l0_max);
                (l1[..lo_idx].to_vec(), l1[lo_idx..hi_idx].to_vec(), l1[hi_idx..].to_vec())
            } else {
                (Vec::new(), l1.clone(), Vec::new())
            };

        let is_bottommost = if let (Some(min_uk), Some(max_uk)) = (
            l0.iter().chain(mid_l1.iter()).map(|s| &s.min_user_key).min(),
            l0.iter().chain(mid_l1.iter()).map(|s| &s.max_user_key).max(),
        ) {
            !level_has_overlap(&manifest.levels[1..], min_uk, max_uk)
        } else {
            true
        };

        let mut sources: Vec<CompSource> = Vec::with_capacity(l0.len() + if l1_disjoint { 1 } else { mid_l1.len() });
        for sst in l0.iter().rev() {
            let reader = SstReader::open(store.clone(), cache.clone(), sst, cfg.sst_small_whole_read_bytes).await?;
            sources.push(CompSource::Single(Box::new(reader.into_cursor_all())));
        }
        if !mid_l1.is_empty() {
            if l1_disjoint && mid_l1.len() > 1 {
                sources.push(CompSource::Concat(Box::new(ConcatSstCursor::new(
                    store.clone(), cache.clone(), cfg.sst_small_whole_read_bytes, mid_l1.clone(),
                ))));
            } else {
                for sst in &mid_l1 {
                    let reader = SstReader::open(store.clone(), cache.clone(), sst, cfg.sst_small_whole_read_bytes).await?;
                    sources.push(CompSource::Single(Box::new(reader.into_cursor_all())));
                }
            }
        }

        let compacted_l1 = stream_merge_into_ssts(
            store, 1, "compacted", sources, &manifest.dropped_tenants, gc_watermark, is_bottommost, cfg,
        ).await?;
        let new_l1_paths: Vec<String> = compacted_l1.iter().map(|s| s.path.clone()).collect();
        let mut final_l1 = Vec::with_capacity(left_l1.len() + compacted_l1.len() + right_l1.len());
        final_l1.extend(left_l1);
        final_l1.extend(compacted_l1);
        final_l1.extend(right_l1);

        let retired_ids: BTreeSet<String> = l0.iter().chain(mid_l1.iter()).map(|s| s.id.clone()).collect();
        let orig_l1_ids: Vec<String> = l1.iter().map(|s| s.id.clone()).collect();
        let now = now_unix_secs();
        let newly_retired: Vec<RetiredObject> = l0.iter().chain(mid_l1.iter()).map(|s| RetiredObject { path: s.path.clone(), retired_at_unix_secs: now }).collect();
        let updated = manifest_coord.try_update(|m| {
            let cur_l1 = m.levels.first().map(Vec::as_slice).unwrap_or(&[]);
            if cur_l1.len() != orig_l1_ids.len() || cur_l1.iter().zip(&orig_l1_ids).any(|(s, id)| s.id != *id) { return false; }
            if m.min_pinned_lsn().is_some_and(|p| p < gc_watermark) { return false; }
            m.l0_ssts.retain(|s| !retired_ids.contains(&s.id));
            if m.levels.is_empty() { m.levels.push(Vec::new()); }
            m.levels[0] = final_l1;
            m.min_retained_gc_ts = m.min_retained_gc_ts.max(gc_watermark);
            m.retired_objects.extend(newly_retired);
            true
        }).await?;
        if updated.is_none() {
            for p in new_l1_paths { let _ = store.delete(&p).await; }
            return Ok(None);
        }
        latest_manifest = updated;
    }

    // 2. Cascade multi-level Leveled Compaction (L1 -> L2 -> L3 -> L4) whenever a level exceeds its byte budget,
    //    or sweep deeper levels on explicit `force_l1_gc` / dropped tenant GC.
    for (src_idx, &budget) in LEVEL_BUDGET_BYTES.iter().enumerate() {
        let eff_budget = if force_l1_gc && deeper_nonempty { 0 } else { budget };
        while let Some(u) = compact_level_if_over_budget(store, cache, manifest_coord, safe_gc_ts, cfg, src_idx, eff_budget).await? {
            latest_manifest = Some(u);
            if force_l1_gc { break; }
        }
    }
    Ok(latest_manifest)
}

/// P0-2: Multi-level Leveled Compaction (`levels[src_level]` -> `levels[src_level + 1]`).
/// Picks the largest SSTable in `levels[src_level]` when total bytes exceed `budget_bytes`, merges ONLY overlapping
/// SSTables in `levels[src_level + 1]` via block-streaming K-Way Merge, and splices results atomically into the Manifest.
pub async fn compact_level_if_over_budget(
    store: &ObjectStoreClient,
    cache: &TieredCache,
    manifest_coord: &ManifestCoordinator,
    safe_gc_ts: Lsn,
    cfg: &StorageConfig,
    src_level: usize,
    budget_bytes: u64,
) -> DbResult<Option<Manifest>> {
    let manifest = manifest_coord.current().await;
    let dst_level = src_level + 1;
    if dst_level >= manifest.levels.len() { return Ok(None); }
    let src_ssts = &manifest.levels[src_level];
    if src_ssts.is_empty() { return Ok(None); }
    let src_total_bytes: u64 = src_ssts.iter().map(|s| s.file_size).sum();
    if src_total_bytes <= budget_bytes { return Ok(None); }

    let gc_watermark = safe_gc_ts
        .min(manifest.last_flushed_ts)
        .min(manifest.min_pinned_lsn().unwrap_or(u64::MAX));

    // Pick the largest SSTable from `src_level` to push down into `dst_level`.
    let (pick_idx, picked) = src_ssts
        .iter()
        .enumerate()
        .max_by_key(|(_, s)| s.file_size)
        .map(|(i, s)| (i, s.clone()))
        .unwrap();

    let dst_ssts = manifest.levels[dst_level].clone();
    let dst_disjoint = dst_ssts.windows(2).all(|w| w[0].max_user_key < w[1].min_user_key);
    let (left_dst, mid_dst, right_dst): (Vec<SstMeta>, Vec<SstMeta>, Vec<SstMeta>) = if !dst_ssts.is_empty() && dst_disjoint {
        let lo_idx = dst_ssts.partition_point(|s| s.max_user_key < picked.min_user_key);
        let hi_idx = dst_ssts.partition_point(|s| s.min_user_key <= picked.max_user_key);
        (dst_ssts[..lo_idx].to_vec(), dst_ssts[lo_idx..hi_idx].to_vec(), dst_ssts[hi_idx..].to_vec())
    } else {
        (Vec::new(), dst_ssts.clone(), Vec::new())
    };

    let range_min = std::iter::once(&picked.min_user_key).chain(mid_dst.iter().map(|s| &s.min_user_key)).min().unwrap();
    let range_max = std::iter::once(&picked.max_user_key).chain(mid_dst.iter().map(|s| &s.max_user_key)).max().unwrap();
    let is_bottommost = !level_has_overlap(&manifest.levels[dst_level + 1..], range_min, range_max);

    let mut sources: Vec<CompSource> = Vec::with_capacity(1 + if dst_disjoint { 1 } else { mid_dst.len() });
    let picked_reader = SstReader::open(store.clone(), cache.clone(), &picked, cfg.sst_small_whole_read_bytes).await?;
    sources.push(CompSource::Single(Box::new(picked_reader.into_cursor_all())));
    if !mid_dst.is_empty() {
        if dst_disjoint && mid_dst.len() > 1 {
            sources.push(CompSource::Concat(Box::new(ConcatSstCursor::new(
                store.clone(), cache.clone(), cfg.sst_small_whole_read_bytes, mid_dst.clone(),
            ))));
        } else {
            for sst in &mid_dst {
                let reader = SstReader::open(store.clone(), cache.clone(), sst, cfg.sst_small_whole_read_bytes).await?;
                sources.push(CompSource::Single(Box::new(reader.into_cursor_all())));
            }
        }
    }

    let level_num = (dst_level + 1) as u8;
    let dir = format!("l{level_num}");
    let compacted_dst = stream_merge_into_ssts(
        store, level_num, &dir, sources, &manifest.dropped_tenants, gc_watermark, is_bottommost, cfg,
    ).await?;
    let new_paths: Vec<String> = compacted_dst.iter().map(|s| s.path.clone()).collect();
    let mut final_dst = Vec::with_capacity(left_dst.len() + compacted_dst.len() + right_dst.len());
    final_dst.extend(left_dst);
    final_dst.extend(compacted_dst);
    final_dst.extend(right_dst);

    let orig_src_ids: Vec<String> = src_ssts.iter().map(|s| s.id.clone()).collect();
    let orig_dst_ids: Vec<String> = dst_ssts.iter().map(|s| s.id.clone()).collect();
    let now = now_unix_secs();
    let newly_retired: Vec<RetiredObject> = std::iter::once(&picked)
        .chain(mid_dst.iter())
        .map(|s| RetiredObject { path: s.path.clone(), retired_at_unix_secs: now })
        .collect();

    let updated = manifest_coord.try_update(|m| {
        if dst_level >= m.levels.len() { return false; }
        let cur_src = &m.levels[src_level];
        let cur_dst = &m.levels[dst_level];
        if cur_src.len() != orig_src_ids.len() || cur_src.iter().zip(&orig_src_ids).any(|(s, id)| s.id != *id) { return false; }
        if cur_dst.len() != orig_dst_ids.len() || cur_dst.iter().zip(&orig_dst_ids).any(|(s, id)| s.id != *id) { return false; }
        if m.min_pinned_lsn().is_some_and(|p| p < gc_watermark) { return false; }
        m.levels[src_level].remove(pick_idx);
        m.levels[dst_level] = final_dst;
        m.min_retained_gc_ts = m.min_retained_gc_ts.max(gc_watermark);
        m.retired_objects.extend(newly_retired);
        true
    }).await?;
    if updated.is_none() {
        for p in new_paths { let _ = store.delete(&p).await; }
        return Ok(None);
    }
    Ok(updated)
}

pub async fn run_gc(store: &ObjectStoreClient, manifest_coord: &ManifestCoordinator, grace_secs: u64) -> DbResult<usize> {
    let (mut manifest, backend, now) = (manifest_coord.current().await, manifest_coord.backend(), now_unix_secs());
    let is_old = |mtime: Option<u64>| mtime.map_or(grace_secs == 0, |t| now.saturating_sub(t) >= grace_secs);
    let (mut deleted, mut expired) = (0usize, BTreeSet::new());
    for obj in &manifest.retired_objects {
        if now.saturating_sub(obj.retired_at_unix_secs) >= grace_secs {
            let _ = store.delete(&obj.path).await;
            expired.insert(obj.path.clone());
            deleted += 1;
        }
    }
    if !expired.is_empty() && let Ok(u) = manifest_coord.update(|m| m.retired_objects.retain(|o| !expired.contains(&o.path))).await {
        manifest = u;
    }

    // P0-4 / INV-COORD-04: Respect `grace_secs` when deleting flushed WALs & prune etcd index up to oldest kept WAL.
    if manifest.last_flushed_wal_seq > 16 {
        let cutoff = manifest.last_flushed_wal_seq - 16;
        let mut min_kept_seq: Option<u64> = None;
        if let Ok(entries) = store.list_prefix_with_meta("wal/").await {
            for (p, mtime) in entries {
                if let Some((_, s)) = parse_any_wal_path(&p)
                    && s <= cutoff
                {
                    if is_old(mtime) && store.delete(&p).await.is_ok() {
                        deleted += 1;
                    } else {
                        min_kept_seq = Some(min_kept_seq.map_or(s, |cur| cur.min(s)));
                    }
                }
            }
        }
        let prune_cutoff = min_kept_seq.map(|m| m.saturating_sub(1)).unwrap_or(cutoff);
        if prune_cutoff > 0 { let _ = backend.prune_wal_index_le(prune_cutoff).await; }
    }

    let min_indexed_mid = manifest.manifest_id.saturating_sub(1000);
    if min_indexed_mid > 0 { let _ = backend.prune_manifest_index_le(min_indexed_mid).await; }

    // P0-4 & INV-COORD-07: Only clean uncommitted orphans from strictly older epochs (`ep < cur_epoch`)
    // AND abort if etcd has already advanced to a newer writer_epoch (zombie Primary must never GC newer Primary!).
    if backend.uses_epoch_paths() {
        if backend.load_latest_manifest_after(manifest.manifest_id).await.ok().flatten().is_some_and(|m| m.writer_epoch > manifest.writer_epoch) {
            return Ok(deleted);
        }
        let cur_epoch = manifest.writer_epoch;
        if let Ok(canonical_wals) = backend.list_wal_refs_after(0).await {
            let canon: HashSet<String> = canonical_wals.into_iter().map(|r| r.object_path).collect();
            if let Ok(entries) = store.list_prefix_with_meta("wal/").await {
                for (p, mtime) in entries {
                    if is_old(mtime) && parse_epoch_wal_path(&p).is_some_and(|(ep, _)| ep < cur_epoch) && !canon.contains(&p) {
                        let _ = store.delete(&p).await; deleted += 1;
                    }
                }
            }
        }
        if let Ok(canonical_manifests) = backend.list_manifest_refs().await {
            let canon: HashSet<String> = canonical_manifests.into_iter().map(|r| r.object_path).collect();
            if let Ok(entries) = store.list_prefix_with_meta("manifest/").await {
                for (p, mtime) in entries {
                    if is_old(mtime) && parse_epoch_manifest_path(&p).is_some_and(|(ep, id)| ep < cur_epoch && id > min_indexed_mid) && !canon.contains(&p) {
                        let _ = store.delete(&p).await; deleted += 1;
                    }
                }
            }
        }
    }
    Ok(deleted)
}
