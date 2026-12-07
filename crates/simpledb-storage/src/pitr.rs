use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, HashMap, HashSet};
use std::sync::Arc;

use bytes::Bytes;
use futures::stream::{self, StreamExt};
use serde::Serialize;
use simpledb_common::codec::{InternalKey, decode_mvcc_key, extract_tenant_id};
use simpledb_common::config::{CoordinatorConfig, EtcdCoordMode, ObjectStoreConfig};
use simpledb_common::{DbError, DbResult, Epoch, Lsn};

use crate::cache::TieredCache;
use crate::compaction::{ConcatSstCursor, write_sst};
use crate::coord::{MetadataCommitBackend, build_metadata_backend};
use crate::manifest::{
    EpochWalRange, Manifest, manifest_path, parse_any_manifest_path, parse_epoch_manifest_path, parse_manifest_id,
};
use crate::memtable::{EntryValue, MemCursor, MemTable};
use crate::sstable::{SstBuilder, SstCursor, SstReader};
use crate::store::ObjectStoreClient;
use crate::wal::{WalSegment, WriteOp, parse_any_wal_path, parse_wal_seq};

#[derive(Debug, Clone, Copy)]
pub enum PitrTarget { Lsn(Lsn), TimestampMs(u64) }

#[derive(Debug, Clone, Serialize)]
pub struct PitrReport { pub resolved_target_lsn: Lsn, pub keys_restored: u64, pub sst_bytes: u64, pub manifest_id: u64 }

async fn load_wal_cached<'a>(src: &ObjectStoreClient, paths: &[(u64, String)], cache: &'a mut HashMap<usize, WalSegment>, idx: usize) -> DbResult<Option<&'a WalSegment>> {
    if !cache.contains_key(&idx) && let Some(raw) = src.get(&paths[idx].1).await? { cache.insert(idx, WalSegment::decode(&raw)?); }
    Ok(cache.get(&idx))
}

/// Offline S3-only reconstruction for epoch-isolated objects (survives total etcd loss; immune to uncommitted higher-epoch zombie manifests — P0-3A!).
pub(crate) async fn discover_offline_epoch_history(src: &ObjectStoreClient, all_manifests: &[String]) -> DbResult<(Vec<(u64, String)>, Vec<(u64, String)>)> {
    let mut wal_candidates: BTreeMap<u64, Vec<(Option<Epoch>, String)>> = BTreeMap::new();
    let mut wal_max_by_epoch: HashMap<Epoch, u64> = HashMap::new();
    for p in src.list_prefix("wal/").await? {
        if let Some((ep, seq)) = parse_any_wal_path(&p) {
            if let Some(e) = ep { wal_max_by_epoch.entry(e).and_modify(|s| *s = (*s).max(seq)).or_insert(seq); }
            wal_candidates.entry(seq).or_default().push((ep, p));
        }
    }

    let valid_mpaths: Vec<String> = all_manifests.iter().filter(|p| parse_any_manifest_path(p).is_some()).cloned().collect();
    let decoded: HashMap<String, Manifest> = stream::iter(valid_mpaths)
        .map(|p| { let s = src.clone(); async move { s.get(&p).await?.map(|r| Manifest::decode(&r).map(|m| (p, m))).transpose() } })
        .buffered(32).collect::<Vec<_>>().await.into_iter().collect::<DbResult<Vec<_>>>()?.into_iter().flatten().collect();

    // P0-3A / INV-COORD-04: Rank tip by (has_wal_proof, effective_wal_seq, manifest_id, last_flushed_ts, writer_epoch)
    // so an uncommitted higher-epoch zombie manifest with zero WAL proof NEVER hijacks committed history!
    let tip_path = decoded.iter()
        .max_by_key(|(_, m)| {
            let ep_wal = wal_max_by_epoch.get(&m.writer_epoch).copied().unwrap_or(0);
            let has_wal_proof = ep_wal > 0;
            let eff_wal = m.last_flushed_wal_seq.max(ep_wal);
            (has_wal_proof, eff_wal, m.manifest_id, m.last_flushed_ts, m.writer_epoch)
        })
        .map(|(p, _)| p.clone())
        .ok_or_else(|| DbError::Storage("source storage has no manifest to restore".into()))?;

    let (mut chain, mut visited, mut tip_epoch, mut wal_history) = (Vec::new(), HashSet::new(), 0 as Epoch, Vec::<EpochWalRange>::new());
    let mut cur = Some(tip_path);
    while let Some(path) = cur {
        if !visited.insert(path.clone()) { break; }
        let m = match decoded.get(&path) { Some(m) => m.clone(), None => match src.get(&path).await? { Some(r) => Manifest::decode(&r)?, None => break } };
        if chain.is_empty() { tip_epoch = m.writer_epoch; wal_history = m.epoch_wal_history.clone(); }
        chain.push((m.manifest_id, path));
        cur = m.prev_manifest_path;
    }
    chain.sort_by_key(|(id, _)| *id);

    let max_recorded_seq = wal_history.iter().map(|r| r.last_wal_seq).max().unwrap_or(0);
    let mut canonical_wals = Vec::with_capacity(wal_candidates.len());
    for (seq, opts) in wal_candidates {
        let expected_ep = wal_history.iter().filter(|r| seq >= r.first_wal_seq && seq <= r.last_wal_seq).map(|r| r.writer_epoch).max()
            .or_else(|| (seq > max_recorded_seq).then_some(tip_epoch));
        let chosen = if let Some(ep) = expected_ep {
            opts.iter().rev().find(|(e, _)| *e == Some(ep)).or_else(|| opts.iter().find(|(e, _)| e.is_none())).map(|(_, p)| p.clone())
        } else {
            opts.iter().find(|(e, _)| e.is_none()).or_else(|| (opts.len() == 1).then(|| &opts[0])).map(|(_, p)| p.clone())
        };
        if let Some(p) = chosen { canonical_wals.push((seq, p)); }
    }
    Ok((chain, canonical_wals))
}

pub async fn restore_pitr(source_cfg: &ObjectStoreConfig, target_cfg: &ObjectStoreConfig, target: PitrTarget) -> DbResult<PitrReport> {
    restore_pitr_with_coord(source_cfg, &CoordinatorConfig::ObjectStore, target_cfg, target).await
}

pub async fn restore_pitr_with_coord(source_cfg: &ObjectStoreConfig, source_coord: &CoordinatorConfig, target_cfg: &ObjectStoreConfig, target: PitrTarget) -> DbResult<PitrReport> {
    let (src, dst) = (ObjectStoreClient::new(source_cfg)?, ObjectStoreClient::new(target_cfg)?);
    let meta = match source_coord {
        CoordinatorConfig::Etcd(ec) if ec.mode == EtcdCoordMode::Full => Some(build_metadata_backend(source_coord, src.clone()).await?),
        _ => None,
    };
    restore_pitr_with_backends(src, meta, dst, target).await
}

pub async fn restore_pitr_with_backends(src: ObjectStoreClient, meta: Option<Arc<dyn MetadataCommitBackend>>, dst: ObjectStoreClient, target: PitrTarget) -> DbResult<PitrReport> {
    if !dst.list_prefix("manifest/").await?.is_empty() || !dst.list_prefix("wal/").await?.is_empty() {
        return Err(DbError::Storage("PITR target storage must be empty".into()));
    }
    let cache = TieredCache::new(16 * 1024 * 1024, None);
    let (manifest_paths, wal_paths) = if let Some(ref mb) = meta && mb.uses_epoch_paths() {
        let mut ms: Vec<(u64, String)> = mb.list_manifest_refs().await?.into_iter().map(|r| (r.manifest_id, r.object_path)).collect();
        ms.sort_by_key(|(id, _)| *id);
        let mut ws: Vec<(u64, String)> = mb.list_wal_refs_after(0).await?.into_iter().map(|r| (r.wal_seq, r.object_path)).collect();
        ws.sort_by_key(|(s, _)| *s);
        (ms, ws)
    } else {
        let raw_manifests = src.list_prefix("manifest/").await?;
        if raw_manifests.iter().any(|p| parse_epoch_manifest_path(p).is_some()) {
            discover_offline_epoch_history(&src, &raw_manifests).await?
        } else {
            let mut ms: Vec<(u64, String)> = raw_manifests.into_iter().filter_map(|p| parse_manifest_id(&p).map(|id| (id, p))).collect();
            ms.sort_by_key(|(id, _)| *id);
            let mut ws: Vec<(u64, String)> = src.list_prefix("wal/").await?.into_iter().filter_map(|p| parse_wal_seq(&p).map(|s| (s, p))).collect();
            ws.sort_by_key(|(s, _)| *s);
            (ms, ws)
        }
    };
    if manifest_paths.is_empty() { return Err(DbError::Storage("source storage has no manifest to restore".into())); }
    let mut wal_cache: HashMap<usize, WalSegment> = HashMap::new();

    // 1. Resolve target_lsn via O(log W) binary search.
    let target_lsn = match target {
        PitrTarget::Lsn(l) => l,
        PitrTarget::TimestampMs(ts_ms) => {
            let (mut lo, mut hi) = (0usize, wal_paths.len());
            while lo < hi {
                let mid = lo + (hi - lo) / 2;
                let ms = load_wal_cached(&src, &wal_paths, &mut wal_cache, mid).await?.map_or(0, |s| s.commit_unix_ms);
                if ms <= ts_ms { lo = mid + 1; } else { hi = mid; }
            }
            let mut best = None;
            for i in (0..lo).rev() {
                if let Some(seg) = load_wal_cached(&src, &wal_paths, &mut wal_cache, i).await?
                    && !seg.is_fence_marker && seg.commit_unix_ms > 0 && seg.commit_unix_ms <= ts_ms
                { best = Some(seg.max_ts); break; }
            }
            best.ok_or_else(|| DbError::Storage(format!("PITR timestamp {ts_ms} precedes all retained WAL history (cannot safely resolve exact point-in-time LSN)")))?
        }
    };

    // 2. Select newest manifest whose `min_retained_gc_ts <= target_lsn` (P1-14 / INV-GA-05B / INV-NEW-03: monotonic in manifest_id!).
    let latest_raw = src.get(&manifest_paths.last().unwrap().1).await?.ok_or_else(|| DbError::Storage("missing latest manifest".into()))?;
    let latest_manifest = Manifest::decode(&latest_raw)?;
    let chosen_manifest = if latest_manifest.min_retained_gc_ts <= target_lsn {
        latest_manifest
    } else {
        let (mut lo, mut hi, mut m_cache) = (0usize, manifest_paths.len(), HashMap::<usize, Manifest>::new());
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let raw = src.get(&manifest_paths[mid].1).await?.ok_or_else(|| DbError::Storage("missing manifest".into()))?;
            let m = Manifest::decode(&raw)?;
            let ok = m.min_retained_gc_ts <= target_lsn;
            m_cache.insert(mid, m);
            if ok { lo = mid + 1; } else { hi = mid; }
        }
        if lo == 0 {
            return Err(DbError::Storage(format!(
                "PITR target_lsn {target_lsn} precedes compacted manifest GC watermark {} (historical MVCC versions were pruned)",
                latest_manifest.min_retained_gc_ts
            )));
        }
        let idx = lo - 1;
        match m_cache.remove(&idx) {
            Some(m) => m,
            None => Manifest::decode(&src.get(&manifest_paths[idx].1).await?.ok_or_else(|| DbError::Storage("missing manifest".into()))?)?,
        }
    };

    // 3. Validate WAL continuity & exact coverage [last_flushed_ts .. target_lsn] (INV-GA-05A).
    let mut replay_wals = Vec::new();
    let start_seq = chosen_manifest.last_flushed_wal_seq + 1;
    let start_idx = wal_paths.partition_point(|(s, _)| *s < start_seq);
    if target_lsn > chosen_manifest.last_flushed_ts {
        let (mut expected_seq, mut covered_max_ts) = (start_seq, chosen_manifest.last_flushed_ts);
        for i in start_idx..wal_paths.len() {
            let Some(seg) = load_wal_cached(&src, &wal_paths, &mut wal_cache, i).await?.cloned() else { continue; };
            if seg.wal_seq > expected_seq && covered_max_ts < target_lsn {
                return Err(DbError::Storage(format!("PITR WAL discontinuity: missing wal_seq {expected_seq} (found {}) before target_lsn {target_lsn}", seg.wal_seq)));
            }
            expected_seq = seg.wal_seq + 1;
            covered_max_ts = covered_max_ts.max(seg.max_ts);
            let past = seg.min_ts > target_lsn && !seg.is_fence_marker;
            if !past { replay_wals.push(seg); }
            if covered_max_ts >= target_lsn && past { break; }
        }
        if covered_max_ts < target_lsn {
            return Err(DbError::Storage(format!("PITR target_lsn {target_lsn} exceeds available WAL coverage {covered_max_ts}")));
        }
    }

    // 4. Stream-merge exact visible KV state at `target_lsn` across chosen manifest SSTs + replay WALs
    //    directly into <=32 MiB split L1 SSTs (O(replay_wals + 32 MiB) RAM instead of whole-DB BTreeMap!).
    let mut dropped = chosen_manifest.dropped_tenants.clone();
    let replay_mem = Arc::new(MemTable::new());
    for seg in &replay_wals {
        for &(tid, dlsn) in &seg.dropped_tenants {
            if dlsn <= target_lsn { dropped.entry(tid).and_modify(|cur| *cur = (*cur).min(dlsn)).or_insert(dlsn); }
        }
        for rec in &seg.records {
            if rec.commit_ts > target_lsn { continue; }
            for op in &rec.ops {
                let (uk, val) = match op {
                    WriteOp::Put { key, value } => (key.as_ref(), EntryValue::Put(value.clone())),
                    WriteOp::Delete { key } => (key.as_ref(), EntryValue::Delete),
                };
                replay_mem.insert(uk, rec.commit_ts, val, seg.wal_seq);
            }
        }
    }

    enum PitrSource {
        Mem(MemCursor),
        Single(Box<SstCursor>),
        Concat(Box<ConcatSstCursor>),
    }
    impl PitrSource {
        async fn next_internal(&mut self, skip_uk: Option<&[u8]>) -> DbResult<Option<(Bytes, EntryValue)>> {
            match self {
                Self::Mem(m) => Ok(m.next_internal(skip_uk)),
                Self::Single(s) => s.next_internal(skip_uk).await,
                Self::Concat(c) => c.next_internal().await,
            }
        }
    }

    let mut sources: Vec<PitrSource> = Vec::new();
    if !replay_mem.is_empty() {
        sources.push(PitrSource::Mem(replay_mem.cursor_all()));
    }
    for sst in chosen_manifest.l0_ssts.iter().rev() {
        if sst.min_ts > target_lsn { continue; }
        let r = SstReader::open(src.clone(), cache.clone(), sst, 256 * 1024).await?;
        sources.push(PitrSource::Single(Box::new(r.into_cursor_all())));
    }
    for lvl in &chosen_manifest.levels {
        let eligible: Vec<_> = lvl.iter().filter(|s| s.min_ts <= target_lsn).cloned().collect();
        if eligible.is_empty() { continue; }
        let disjoint = eligible.windows(2).all(|w| w[0].max_user_key < w[1].min_user_key);
        if disjoint && eligible.len() > 1 {
            sources.push(PitrSource::Concat(Box::new(ConcatSstCursor::new(src.clone(), cache.clone(), 256 * 1024, eligible))));
        } else {
            for sst in &eligible {
                let r = SstReader::open(src.clone(), cache.clone(), sst, 256 * 1024).await?;
                sources.push(PitrSource::Single(Box::new(r.into_cursor_all())));
            }
        }
    }

    let mut heap: BinaryHeap<Reverse<(InternalKey, usize)>> = BinaryHeap::with_capacity(sources.len());
    let mut pending_vals: Vec<Option<EntryValue>> = vec![None; sources.len()];
    for (idx, s) in sources.iter_mut().enumerate() {
        if let Some((ikey, val)) = s.next_internal(None).await? {
            pending_vals[idx] = Some(val);
            heap.push(Reverse((InternalKey::from_raw(ikey), idx)));
        }
    }

    const TARGET_SST_BYTES: usize = 32 * 1024 * 1024;
    let (mut ssts, mut builder, mut approx_bytes, mut cur_sst_uk) = (Vec::new(), SstBuilder::new(64 * 1024, 10), 0usize, None::<Bytes>);
    let (mut emitted_uk, mut keys_restored) = (None::<Bytes>, 0u64);

    while let Some(Reverse((InternalKey(ikey), src_idx))) = heap.pop() {
        let val = pending_vals[src_idx].take().expect("pending pitr merge val");
        let (uk, ts) = decode_mvcc_key(&ikey)?;
        if emitted_uk.as_deref() == Some(uk) {
            if let Some((nk, nv)) = sources[src_idx].next_internal(Some(uk)).await? {
                pending_vals[src_idx] = Some(nv);
                heap.push(Reverse((InternalKey::from_raw(nk), src_idx)));
            }
            continue;
        }
        if ts > target_lsn {
            if let Some((nk, nv)) = sources[src_idx].next_internal(None).await? {
                pending_vals[src_idx] = Some(nv);
                heap.push(Reverse((InternalKey::from_raw(nk), src_idx)));
            }
            continue;
        }
        let resolved_uk = ikey.slice(..uk.len());
        if let Some((nk, nv)) = sources[src_idx].next_internal(Some(&resolved_uk)).await? {
            pending_vals[src_idx] = Some(nv);
            heap.push(Reverse((InternalKey::from_raw(nk), src_idx)));
        }
        emitted_uk = Some(resolved_uk.clone());
        if extract_tenant_id(&resolved_uk).is_some_and(|t| dropped.get(&t).is_some_and(|&d| d <= target_lsn)) { continue; }
        if !matches!(val, EntryValue::Put(_)) { continue; }

        if approx_bytes >= TARGET_SST_BYTES && cur_sst_uk.as_deref() != Some(resolved_uk.as_ref()) && !builder.is_empty() {
            let flushed = std::mem::replace(&mut builder, SstBuilder::new(64 * 1024, 10));
            ssts.push(write_sst(&dst, 1, "compacted", flushed).await?);
            approx_bytes = 0;
        }
        cur_sst_uk = Some(resolved_uk);
        approx_bytes += ikey.len() + val.approx_len() + 16;
        builder.add(ikey, val)?;
        keys_restored += 1;
    }
    if !builder.is_empty() {
        ssts.push(write_sst(&dst, 1, "compacted", builder).await?);
    }

    let sst_bytes = ssts.iter().map(|s| s.file_size).sum();
    let mut dst_manifest = Manifest::initial();
    dst_manifest.last_flushed_ts = target_lsn;
    dst_manifest.levels[0] = ssts;
    dst.put(&manifest_path(dst_manifest.manifest_id), dst_manifest.encode()?).await?;
    Ok(PitrReport { resolved_target_lsn: target_lsn, keys_restored, sst_bytes, manifest_id: dst_manifest.manifest_id })
}
