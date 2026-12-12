use std::cmp::Reverse; use std::collections::{BTreeMap, BinaryHeap, HashMap, HashSet}; use std::sync::Arc; use bytes::Bytes;
use futures::stream::{self, StreamExt}; use serde::Serialize; use simpledb_common::codec::{InternalKey, decode_mvcc_key, extract_tenant_id};
use simpledb_common::config::{CoordinatorConfig, EtcdCoordMode, ObjectStoreConfig}; use simpledb_common::{DbError, DbResult, Epoch, Lsn};
use crate::cache::TieredCache; use crate::compaction::{ConcatSstCursor, write_sst};
use crate::coord::{MetadataCommitBackend, build_metadata_backend};
use crate::manifest::{Manifest, manifest_path, parse_any_manifest_path, parse_epoch_manifest_path, parse_manifest_id};
use crate::memtable::{EntryValue, MemCursor, MemTable}; use crate::sstable::{SstBuilder, SstCursor, SstReader};
use crate::store::ObjectStoreClient; use crate::wal::{WalSegment, WriteOp, parse_any_wal_path, parse_wal_seq};
#[derive(Debug, Clone, Copy)] pub enum PitrTarget { Lsn(Lsn), TimestampMs(u64) }
#[derive(Debug, Clone, Serialize)] pub struct PitrReport { pub resolved_target_lsn: Lsn, pub keys_restored: u64, pub sst_bytes: u64, pub manifest_id: u64 }
async fn load_wal_cached<'a>(src: &ObjectStoreClient, meta: Option<&dyn MetadataCommitBackend>, paths: &[(u64, String)], cache: &'a mut HashMap<usize, WalSegment>, idx: usize) -> DbResult<Option<&'a WalSegment>> {
    if !cache.contains_key(&idx) && let Some(raw) = crate::coord::read_wal(src, meta, paths[idx].0, &paths[idx].1).await? {
        let seg = WalSegment::decode(&raw)?;
        if seg.wal_seq != paths[idx].0 { return Err(DbError::Corruption("PITR WAL sequence mismatch".into())); }
        cache.insert(idx, seg);
    }
    Ok(cache.get(&idx)) }
pub(crate) async fn discover_offline_epoch_history(src: &ObjectStoreClient, all_manifests: &[String]) -> DbResult<(Vec<(u64, String)>, Vec<(u64, String)>)> {
    let mut wal_candidates: BTreeMap<u64, Vec<(Option<Epoch>, String)>> = BTreeMap::new();
    let mut wal_max_by_epoch: HashMap<Epoch, u64> = HashMap::new(); for p in src.list_prefix("wal/").await? {
        if let Some((epoch, end)) = crate::wal_archive::pack_end(&p) {
            let raw = src.get(&p).await?.ok_or_else(|| DbError::Corruption(format!("missing WAL archive {p}")))?;
            for (seq, path) in crate::wal_archive::pack_entries(&p, &raw)? {
                wal_candidates.entry(seq).or_default().push((Some(epoch), path));
            }
            wal_max_by_epoch.entry(epoch).and_modify(|s| *s = (*s).max(end)).or_insert(end);
        } else if let Some((ep, seq)) = parse_any_wal_path(&p) {
            if let Some(e) = ep { wal_max_by_epoch.entry(e).and_modify(|s| *s = (*s).max(seq)).or_insert(seq); }
            wal_candidates.entry(seq).or_default().push((ep, p)); } }
    let mut parsed_manifests: Vec<(Option<Epoch>, u64, String)> = all_manifests.iter().filter_map(|p| parse_any_manifest_path(p).map(|(ep, id)| (ep, id, p.clone()))).collect();
    if parsed_manifests.is_empty() { return Err(DbError::Storage("source storage has no manifest to restore".into())); }
    // Sort candidates so the highest active epoch (with committed WALs) and highest manifest_id are probed first without downloading all historical manifests into RAM.
    parsed_manifests.sort_by_key(|(ep, id, _)| {
        let ep_num = ep.unwrap_or(0);
        let has_wal = ep.is_some_and(|e| wal_max_by_epoch.contains_key(&e));
        std::cmp::Reverse((has_wal, ep_num, *id))
    });
    let best_key = parsed_manifests.first().map(|(ep, id, _)| (ep.is_some_and(|e| wal_max_by_epoch.contains_key(&e)), ep.unwrap_or(0), *id)).unwrap();
    let tip_candidates: Vec<String> = parsed_manifests.iter()
        .filter(|(ep, id, _)| (ep.is_some_and(|e| wal_max_by_epoch.contains_key(&e)), ep.unwrap_or(0), *id) == best_key)
        .map(|(_, _, p)| p.clone())
        .collect();
    let tip_decoded: Vec<(String, Manifest)> = stream::iter(tip_candidates).map(|p| { let s = src.clone(); async move { s.get(&p).await?.map(|r| Manifest::decode(&r).map(|m| (p, m))).transpose() } }).buffered(16).collect::<Vec<_>>().await.into_iter().collect::<DbResult<Vec<_>>>()?.into_iter().flatten().collect();
    let (tip_path, tip_manifest) = tip_decoded.into_iter().max_by(|(pa, ma), (pb, mb)| {
        let ep_wal_a = wal_max_by_epoch.get(&ma.writer_epoch).copied().unwrap_or(0);
        let ep_wal_b = wal_max_by_epoch.get(&mb.writer_epoch).copied().unwrap_or(0);
        (ep_wal_a > 0, ma.writer_epoch, ma.manifest_id, pa.as_str())
            .cmp(&(ep_wal_b > 0, mb.writer_epoch, mb.manifest_id, pb.as_str()))
    }).ok_or_else(|| DbError::Storage("source storage has no manifest to restore".into()))?;
    let (mut chain, mut visited, tip_epoch, wal_history, mut cur_opt) = (vec![(tip_manifest.manifest_id, tip_path.clone())], HashSet::from([tip_path]), tip_manifest.writer_epoch, tip_manifest.epoch_wal_history.clone(), tip_manifest.prev_manifest_path);
    while let Some(path) = cur_opt { if !visited.insert(path.clone()) { break; }
        let Some(raw) = src.get(&path).await? else { break; };
        let m = Manifest::decode(&raw)?;
        chain.push((m.manifest_id, path)); cur_opt = m.prev_manifest_path; } chain.sort_by_key(|(id, _)| *id);
    let (max_recorded_seq, mut canonical_wals) = (wal_history.iter().map(|r| r.last_wal_seq).max().unwrap_or(0), Vec::with_capacity(wal_candidates.len()));
    for (seq, opts) in wal_candidates {
        let expected_ep = wal_history.iter().filter(|r| seq >= r.first_wal_seq && seq <= r.last_wal_seq).map(|r| r.writer_epoch).max().or_else(|| (seq > max_recorded_seq).then_some(tip_epoch));
        let chosen = match expected_ep {
            Some(ep) => opts.iter().rev().find(|(e, _)| *e == Some(ep)).or_else(|| opts.iter().find(|(e, _)| e.is_none())).map(|(_, p)| p.clone()),
            None => opts.iter().find(|(e, _)| e.is_none()).or_else(|| (opts.len() == 1).then(|| &opts[0])).map(|(_, p)| p.clone()), };
        if let Some(p) = chosen { canonical_wals.push((seq, p)); } } Ok((chain, canonical_wals)) }
pub async fn restore_pitr(source_cfg: &ObjectStoreConfig, target_cfg: &ObjectStoreConfig, target: PitrTarget) -> DbResult<PitrReport> {
    restore_pitr_with_coord(source_cfg, &CoordinatorConfig::ObjectStore, target_cfg, target).await }
pub async fn restore_pitr_with_coord(source_cfg: &ObjectStoreConfig, source_coord: &CoordinatorConfig, target_cfg: &ObjectStoreConfig, target: PitrTarget) -> DbResult<PitrReport> {
    let (src, dst) = (ObjectStoreClient::offline_source(source_cfg)?, ObjectStoreClient::new(target_cfg)?);
    let meta = match source_coord { CoordinatorConfig::Etcd(ec) if ec.mode == EtcdCoordMode::Full => Some(build_metadata_backend(source_coord, src.clone()).await?), _ => None };
    restore_pitr_with_backends(src, meta, dst, target).await }
pub async fn restore_pitr_with_backends(src: ObjectStoreClient, meta: Option<Arc<dyn MetadataCommitBackend>>, dst: ObjectStoreClient, target: PitrTarget) -> DbResult<PitrReport> {
    if !dst.list_prefix("manifest/").await?.is_empty() || !dst.list_prefix("wal/").await?.is_empty() { return Err(DbError::Storage("PITR target storage must be empty".into())); }
    let cache = TieredCache::new(16 * 1024 * 1024, None);
    let (manifest_paths, wal_paths) = if let Some(ref mb) = meta && mb.uses_epoch_paths() {
        mb.pitr_barrier().await?;
        let mut ms: Vec<(u64, String)> = mb.list_manifest_refs().await?.into_iter().map(|r| (r.manifest_id, r.object_path)).collect();
        let mut ws: Vec<(u64, String)> = mb.list_wal_refs_after(0).await?.into_iter().map(|r| (r.wal_seq, r.object_path)).collect();
        ms.sort_by_key(|(id, _)| *id); ws.sort_by_key(|(s, _)| *s); (ms, ws) } else {
        let raw_manifests = src.list_prefix("manifest/").await?;
        if raw_manifests.iter().any(|p| parse_epoch_manifest_path(p).is_some()) { discover_offline_epoch_history(&src, &raw_manifests).await? }
        else { let mut ms: Vec<(u64, String)> = raw_manifests.into_iter().filter_map(|p| parse_manifest_id(&p).map(|id| (id, p))).collect();
            let mut ws: Vec<(u64, String)> = src.list_prefix("wal/").await?.into_iter().filter_map(|p| parse_wal_seq(&p).map(|s| (s, p))).collect();
            ms.sort_by_key(|(id, _)| *id); ws.sort_by_key(|(s, _)| *s); (ms, ws) } };
    if manifest_paths.is_empty() { return Err(DbError::Storage("source storage has no manifest to restore".into())); }
    let latest_manifest = Manifest::decode(&src.get(&manifest_paths.last().unwrap().1).await?.ok_or_else(|| DbError::Storage("missing latest manifest".into()))?)?;
    let mut wal_cache: HashMap<usize, WalSegment> = HashMap::new();
    let target_lsn = match target {
        PitrTarget::Lsn(l) => l,
        PitrTarget::TimestampMs(ts_ms) => {
            let (mut lo, mut hi) = (0usize, wal_paths.len());
            while lo < hi {
                let mid = lo + (hi - lo) / 2;
                let seg = load_wal_cached(&src, meta.as_deref(), &wal_paths, &mut wal_cache, mid).await?
                    .ok_or_else(|| DbError::Storage(format!("PITR missing WAL object: {}", wal_paths[mid].1)))?;
                if seg.commit_unix_ms <= ts_ms { lo = mid + 1; } else { hi = mid; }
            }
            let mut best: Option<Lsn> = None;
            if lo > 0 {
                let last_le_seq = wal_paths[lo - 1].0;
                if lo < wal_paths.len() && wal_paths[lo].0 > last_le_seq + 1 {
                    return Err(DbError::Storage(format!(
                        "PITR WAL discontinuity at timestamp {ts_ms}: missing wal_seq {} (next retained is {})",
                        last_le_seq + 1,
                        wal_paths[lo].0
                    )));
                }
                if lo == wal_paths.len()
                    && latest_manifest.last_flushed_wal_seq > last_le_seq
                    && (latest_manifest.last_flushed_unix_ms == 0 || latest_manifest.last_flushed_unix_ms > ts_ms)
                {
                    return Err(DbError::Storage(format!(
                        "PITR WAL discontinuity at timestamp {ts_ms}: missing wal_seq {} before latest manifest flush {}",
                        last_le_seq + 1,
                        latest_manifest.last_flushed_wal_seq
                    )));
                }
            }
            for i in (0..lo).rev() {
                let seg = load_wal_cached(&src, meta.as_deref(), &wal_paths, &mut wal_cache, i).await?
                    .ok_or_else(|| DbError::Storage(format!("PITR missing WAL object: {}", wal_paths[i].1)))?;
                if !seg.is_fence_marker && seg.commit_unix_ms > 0 && seg.commit_unix_ms <= ts_ms {
                    best = Some(seg.max_ts);
                    break;
                }
            }
            if latest_manifest.last_flushed_unix_ms > 0 {
                if latest_manifest.last_flushed_unix_ms <= ts_ms {
                    let post_idx = wal_paths.partition_point(|(s, _)| *s <= latest_manifest.last_flushed_wal_seq);
                    if post_idx < wal_paths.len() && wal_paths[post_idx].0 > latest_manifest.last_flushed_wal_seq + 1 {
                        return Err(DbError::Storage(format!(
                            "PITR WAL discontinuity at timestamp {ts_ms}: missing wal_seq {} after latest manifest flush {}",
                            latest_manifest.last_flushed_wal_seq + 1,
                            latest_manifest.last_flushed_wal_seq
                        )));
                    }
                    best = Some(best.map_or(latest_manifest.last_flushed_ts, |b| b.max(latest_manifest.last_flushed_ts)));
                } else {
                    let (mut mlo, mut mhi) = (0usize, manifest_paths.len());
                    while mlo < mhi {
                        let mid = mlo + (mhi - mlo) / 2;
                        let m = Manifest::decode(&src.get(&manifest_paths[mid].1).await?.ok_or_else(|| DbError::Storage("missing manifest".into()))?)?;
                        if m.last_flushed_unix_ms <= ts_ms { mlo = mid + 1; } else { mhi = mid; }
                    }
                    for i in (0..mlo).rev() {
                        let m = Manifest::decode(&src.get(&manifest_paths[i].1).await?.ok_or_else(|| DbError::Storage("missing manifest".into()))?)?;
                        if m.last_flushed_unix_ms > 0 && m.last_flushed_unix_ms <= ts_ms {
                            // Only accept an older manifest's flush watermark if the very next WAL is still retained
                            // (proving no committed transactions between `m` and `ts_ms` were GC'd).
                            let next_seq = m.last_flushed_wal_seq + 1;
                            if wal_paths.binary_search_by_key(&next_seq, |(s, _)| *s).is_ok() {
                                best = Some(best.map_or(m.last_flushed_ts, |b| b.max(m.last_flushed_ts)));
                            }
                            break;
                        }
                    }
                }
            }
            best.ok_or_else(|| DbError::Storage(format!("PITR timestamp {ts_ms} precedes all retained WAL history (cannot safely resolve exact point-in-time LSN)")))?
        }
    };
    let chosen_manifest = if latest_manifest.min_retained_gc_ts <= target_lsn { latest_manifest } else {
        let (mut lo, mut hi, mut m_cache) = (0usize, manifest_paths.len(), HashMap::<usize, Manifest>::new()); while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let m = Manifest::decode(&src.get(&manifest_paths[mid].1).await?.ok_or_else(|| DbError::Storage("missing manifest".into()))?)?;
            let ok = m.min_retained_gc_ts <= target_lsn; m_cache.insert(mid, m); if ok { lo = mid + 1; } else { hi = mid; } }
        if lo == 0 { return Err(DbError::Storage(format!("PITR target_lsn {target_lsn} precedes compacted manifest GC watermark {} (historical MVCC versions were pruned)", latest_manifest.min_retained_gc_ts))); }
        match m_cache.remove(&(lo - 1)) { Some(m) => m, None => Manifest::decode(&src.get(&manifest_paths[lo - 1].1).await?.ok_or_else(|| DbError::Storage("missing manifest".into()))?)? }
        }; let (mut replay_wals, start_seq) = (Vec::new(), chosen_manifest.last_flushed_wal_seq + 1);
    if target_lsn > chosen_manifest.last_flushed_ts {
        let (mut expected_seq, mut covered_max_ts) = (start_seq, chosen_manifest.last_flushed_ts);
        for i in wal_paths.partition_point(|(s, _)| *s < start_seq)..wal_paths.len() {
            let seg = load_wal_cached(&src, meta.as_deref(), &wal_paths, &mut wal_cache, i).await?.cloned()
                .ok_or_else(|| DbError::Storage(format!("PITR missing WAL object: {}", wal_paths[i].1)))?;
            if seg.wal_seq > expected_seq && covered_max_ts < target_lsn { return Err(DbError::Storage(format!("PITR WAL discontinuity: missing wal_seq {expected_seq} (found {}) before target_lsn {target_lsn}", seg.wal_seq))); }
            if seg.required_manifest_id > chosen_manifest.manifest_id && seg.min_ts <= target_lsn {
                return Err(DbError::Storage(format!("PITR WAL seq {} requires manifest_id {} > chosen manifest_id {} (streaming commit SSTs unavailable at chosen manifest)", seg.wal_seq, seg.required_manifest_id, chosen_manifest.manifest_id)));
            }
            expected_seq = seg.wal_seq + 1; covered_max_ts = covered_max_ts.max(seg.max_ts);
            let past = seg.min_ts > target_lsn && !seg.is_fence_marker; if !past { replay_wals.push(seg); }
            if covered_max_ts >= target_lsn && past { break; } }
        if covered_max_ts < target_lsn { return Err(DbError::Storage(format!("PITR target_lsn {target_lsn} exceeds available WAL coverage {covered_max_ts}"))); }
        } let (mut dropped, replay_mem) = (chosen_manifest.dropped_tenants.clone(), Arc::new(MemTable::new())); for seg in &replay_wals {
        for &(tid, dlsn) in &seg.dropped_tenants { if dlsn <= target_lsn { dropped.entry(tid).and_modify(|cur| *cur = (*cur).min(dlsn)).or_insert(dlsn); } }
        for rec in &seg.records { if rec.commit_ts <= target_lsn { for op in &rec.ops {
            let (uk, val) = match op { WriteOp::Put { key, value } => (key.as_ref(), EntryValue::Put(value.clone())), WriteOp::Delete { key } => (key.as_ref(), EntryValue::Delete) };
            replay_mem.insert(uk, rec.commit_ts, val, seg.wal_seq); } } } }
    enum PitrSource { Mem(MemCursor), Single(Box<SstCursor>), Concat(Box<ConcatSstCursor>) } impl PitrSource {
        async fn next_internal(&mut self, skip_uk: Option<&[u8]>) -> DbResult<Option<(Bytes, EntryValue)>> {
            match self { Self::Mem(m) => Ok(m.next_internal(skip_uk)), Self::Single(s) => s.next_internal(skip_uk).await, Self::Concat(c) => c.next_internal().await }
            } } let mut sources: Vec<PitrSource> = Vec::new();
    if !replay_mem.is_empty() { sources.push(PitrSource::Mem(replay_mem.cursor_all())); }
    for sst in chosen_manifest.l0_ssts.iter().rev().filter(|s| s.min_ts <= target_lsn) {
        sources.push(PitrSource::Single(Box::new(SstReader::open(src.clone(), cache.clone(), sst, 256 * 1024).await?.into_cursor_all()))); }
    for lvl in &chosen_manifest.levels { let eligible: Vec<_> = lvl.iter().filter(|s| s.min_ts <= target_lsn).cloned().collect();
        if eligible.len() > 1 && eligible.windows(2).all(|w| w[0].max_user_key < w[1].min_user_key) {
            sources.push(PitrSource::Concat(Box::new(ConcatSstCursor::new(src.clone(), cache.clone(), 256 * 1024, eligible)))); } else {
            for sst in &eligible { sources.push(PitrSource::Single(Box::new(SstReader::open(src.clone(), cache.clone(), sst, 256 * 1024).await?.into_cursor_all()))); }
            } } let (mut heap, mut pending_vals) = (BinaryHeap::with_capacity(sources.len()), vec![None; sources.len()]);
    for (idx, s) in sources.iter_mut().enumerate() {
        if let Some((ikey, val)) = s.next_internal(None).await? { pending_vals[idx] = Some(val); heap.push(Reverse((InternalKey::from_raw(ikey), idx))); }
        }
    let (mut ssts, mut builder, mut approx_bytes, mut cur_sst_uk, mut emitted_uk, mut keys_restored) = (Vec::new(), SstBuilder::new(64 * 1024, 10), 0usize, None::<Bytes>, None::<Bytes>, 0u64);
    while let Some(Reverse((InternalKey(ikey), src_idx))) = heap.pop() {
        let val = pending_vals[src_idx].take().expect("pending pitr merge val"); let (uk, ts) = decode_mvcc_key(&ikey)?;
        if emitted_uk.as_deref() == Some(uk) || ts > target_lsn { let skip = (emitted_uk.as_deref() == Some(uk)).then_some(uk);
            if let Some((nk, nv)) = sources[src_idx].next_internal(skip).await? { pending_vals[src_idx] = Some(nv); heap.push(Reverse((InternalKey::from_raw(nk), src_idx))); }
            continue; } let resolved_uk = ikey.slice(..uk.len());
        if let Some((nk, nv)) = sources[src_idx].next_internal(Some(&resolved_uk)).await? { pending_vals[src_idx] = Some(nv); heap.push(Reverse((InternalKey::from_raw(nk), src_idx))); }
        emitted_uk = Some(resolved_uk.clone());
        if extract_tenant_id(&resolved_uk).is_some_and(|t| dropped.get(&t).is_some_and(|&d| d <= target_lsn)) || !matches!(val, EntryValue::Put(_)) { continue; }
        if approx_bytes >= 32 * 1024 * 1024 && cur_sst_uk.as_deref() != Some(resolved_uk.as_ref()) && !builder.is_empty() {
            let flushed = std::mem::replace(&mut builder, SstBuilder::new(64 * 1024, 10));
            ssts.push(write_sst(&dst, 1, "compacted", flushed, None).await?); approx_bytes = 0; }
        cur_sst_uk = Some(resolved_uk); approx_bytes += ikey.len() + val.approx_len() + 16; builder.add(ikey, val)?; keys_restored += 1; }
    if !builder.is_empty() { ssts.push(write_sst(&dst, 1, "compacted", builder, None).await?); }
    let sst_bytes = ssts.iter().map(|s| s.file_size).sum(); let mut dst_manifest = Manifest::initial();
    dst_manifest.last_flushed_ts = target_lsn; dst_manifest.min_retained_gc_ts = target_lsn; dst_manifest.levels[0] = ssts;
    dst.put(&manifest_path(dst_manifest.manifest_id), dst_manifest.encode()?).await?;
    Ok(PitrReport { resolved_target_lsn: target_lsn, keys_restored, sst_bytes, manifest_id: dst_manifest.manifest_id }) }
