use crate::cache::TieredCache;
use crate::compaction::write_sst;
use crate::coord::{MetadataCommitBackend, build_metadata_backend};
use crate::manifest::{
    Manifest, manifest_path, parse_any_manifest_path, parse_epoch_manifest_path, parse_manifest_id,
};
use crate::memtable::{EntryValue, MemTable};
use crate::sstable::{
    ConcatSstCursor, MergeSource, SstBuilder, is_level_disjoint, open_sst_readers,
};
use crate::store::ObjectStoreClient;
use crate::wal::{WalSegment, WriteOp, parse_any_wal_path, parse_wal_seq};
use bytes::Bytes;
use futures::stream::{self, StreamExt};
use serde::Serialize;
use simpledb_common::codec::{InternalKey, decode_mvcc_key, extract_tenant_id};
use simpledb_common::config::{CoordinatorConfig, EtcdCoordMode, ObjectStoreConfig};
use simpledb_common::{DbError, DbResult, Epoch, Lsn};
use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, HashMap, HashSet};
use std::sync::Arc;
#[derive(Debug, Clone, Copy)]
pub enum PitrTarget {
    Lsn(Lsn),
    TimestampMs(u64),
}
#[derive(Debug, Clone, Serialize)]
pub struct PitrReport {
    pub resolved_target_lsn: Lsn,
    pub keys_restored: u64,
    pub sst_bytes: u64,
    pub manifest_id: u64,
}
async fn load_wal_cached<'a>(
    src: &ObjectStoreClient,
    meta: Option<&dyn MetadataCommitBackend>,
    paths: &[(u64, String)],
    cache: &'a mut HashMap<usize, WalSegment>,
    idx: usize,
) -> DbResult<Option<&'a WalSegment>> {
    if !cache.contains_key(&idx)
        && let Some(raw) = crate::coord::read_wal(src, meta, paths[idx].0, &paths[idx].1).await?
    {
        let seg = WalSegment::decode(&raw)?;
        if seg.wal_seq != paths[idx].0 {
            return Err(DbError::Corruption("PITR WAL sequence mismatch".into()));
        }
        cache.insert(idx, seg);
    }
    Ok(cache.get(&idx))
}
async fn load_manifest_cached<'a>(
    src: &ObjectStoreClient,
    paths: &[(u64, String)],
    cache: &'a mut HashMap<usize, Manifest>,
    idx: usize,
) -> DbResult<&'a Manifest> {
    if let std::collections::hash_map::Entry::Vacant(e) = cache.entry(idx) {
        let raw = src
            .get(&paths[idx].1)
            .await?
            .ok_or_else(|| DbError::Storage("missing manifest".into()))?;
        e.insert(Manifest::decode(&raw)?);
    }
    Ok(cache.get(&idx).unwrap())
}
pub(crate) async fn discover_offline_history(
    src: &ObjectStoreClient,
) -> DbResult<(Vec<(u64, String)>, Vec<(u64, String)>)> {
    let raw_ms = src.list_prefix("manifest/").await?;
    if raw_ms
        .iter()
        .any(|p| parse_epoch_manifest_path(p).is_some())
    {
        return discover_offline_epoch_history(src, &raw_ms).await;
    }
    let mut ms: Vec<_> = raw_ms
        .into_iter()
        .filter_map(|p| parse_manifest_id(&p).map(|id| (id, p)))
        .collect();
    let mut ws: Vec<_> = src
        .list_prefix("wal/")
        .await?
        .into_iter()
        .filter_map(|p| parse_wal_seq(&p).map(|s| (s, p)))
        .collect();
    ms.sort_by_key(|(id, _)| *id);
    ws.sort_by_key(|(s, _)| *s);
    Ok((ms, ws))
}
pub(crate) async fn discover_offline_epoch_history(
    src: &ObjectStoreClient,
    all_manifests: &[String],
) -> DbResult<(Vec<(u64, String)>, Vec<(u64, String)>)> {
    let mut wal_candidates = BTreeMap::<u64, Vec<(Option<Epoch>, String)>>::new();
    let mut wal_epochs = HashSet::new();
    for p in src.list_prefix("wal/").await? {
        if let Some((epoch, _)) = crate::wal_archive::pack_end(&p) {
            // BUG-22: warn and skip corrupt/unreadable orphan `.wpack` files rather than bricking offline discovery.
            match src.get(&p).await? {
                Some(raw) => match crate::wal_archive::pack_entries(&p, &raw) {
                    Ok(entries) => {
                        wal_epochs.insert(epoch);
                        for (seq, path) in entries {
                            wal_candidates
                                .entry(seq)
                                .or_default()
                                .push((Some(epoch), path));
                        }
                    }
                    Err(e) => {
                        tracing::warn!(path = %p, error = %e, "skipping corrupt WAL archive during offline discovery")
                    }
                },
                None => {
                    tracing::warn!(path = %p, "skipping vanished WAL archive during offline discovery")
                }
            }
        } else if let Some((ep, seq)) = parse_any_wal_path(&p) {
            if let Some(e) = ep {
                wal_epochs.insert(e);
            }
            wal_candidates.entry(seq).or_default().push((ep, p));
        }
    }
    type EpochManifests = (HashSet<u64>, u64, Vec<(u64, String)>);
    let mut by_epoch = BTreeMap::<Epoch, EpochManifests>::new();
    for p in all_manifests {
        if let Some((ep, id)) = parse_any_manifest_path(p) {
            let entry = by_epoch
                .entry(ep.unwrap_or(0))
                .or_insert_with(|| (HashSet::new(), 0, Vec::new()));
            entry.0.insert(id);
            entry.1 = entry.1.max(id);
            entry.2.push((id, p.clone()));
        }
    }
    if by_epoch.is_empty() {
        return Err(DbError::Storage(
            "source storage has no manifest to restore".into(),
        ));
    }
    // BUG-22: pick highest proven-active epoch (evidence: WAL file OR epoch_wal_history entry OR >=2 manifest IDs in epoch),
    // ignoring uncommitted single-manifest zombie uploads without reverting when a live epoch's WALs were GC'd.
    let (mut chosen, mut fallback) = (None::<(String, Manifest)>, None::<(String, Manifest)>);
    for (&ep, (mids, max_id, items)) in by_epoch.iter().rev() {
        let cands: Vec<String> = items
            .iter()
            .filter(|(id, _)| *id == *max_id)
            .map(|(_, p)| p.clone())
            .collect();
        let decoded: Vec<(String, Manifest)> = stream::iter(cands)
            .map(|p| {
                let s = src.clone();
                async move {
                    s.get(&p)
                        .await?
                        .map(|r| Manifest::decode(&r).map(|m| (p, m)))
                        .transpose()
                }
            })
            .buffered(16)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<DbResult<Vec<_>>>()?
            .into_iter()
            .flatten()
            .collect();
        let best_ep = decoded.into_iter().max_by(|(pa, ma), (pb, mb)| {
            (ma.writer_epoch, ma.manifest_id, pa.as_str()).cmp(&(
                mb.writer_epoch,
                mb.manifest_id,
                pb.as_str(),
            ))
        });
        if let Some((path, m)) = best_ep {
            let proven = wal_epochs.contains(&m.writer_epoch)
                || (ep > 0 && mids.len() >= 2)
                || m.epoch_wal_history
                    .iter()
                    .any(|r| r.writer_epoch == m.writer_epoch);
            if proven {
                chosen = Some((path, m));
                break;
            }
            if fallback.is_none() {
                fallback = Some((path, m));
            }
        }
    }
    let (tip_path, tip_m) = chosen
        .or(fallback)
        .ok_or_else(|| DbError::Storage("source storage has no manifest to restore".into()))?;
    let (mut chain, mut visited, tip_epoch, wal_history, mut cur_opt) = (
        vec![(tip_m.manifest_id, tip_path.clone())],
        HashSet::from([tip_path]),
        tip_m.writer_epoch,
        tip_m.epoch_wal_history.clone(),
        tip_m.prev_manifest_path,
    );
    while let Some(path) = cur_opt {
        if !visited.insert(path.clone()) {
            break;
        }
        let Some(raw) = src.get(&path).await? else {
            break;
        };
        let m = Manifest::decode(&raw)?;
        chain.push((m.manifest_id, path));
        cur_opt = m.prev_manifest_path;
    }
    chain.sort_by_key(|(id, _)| *id);
    let (max_rec, mut canonical_wals) = (
        wal_history
            .iter()
            .map(|r| r.last_wal_seq)
            .max()
            .unwrap_or(0),
        Vec::with_capacity(wal_candidates.len()),
    );
    for (seq, opts) in wal_candidates {
        let exp_ep = wal_history
            .iter()
            .filter(|r| seq >= r.first_wal_seq && seq <= r.last_wal_seq)
            .map(|r| r.writer_epoch)
            .max()
            .or_else(|| (seq > max_rec).then_some(tip_epoch));
        let chosen = match exp_ep {
            Some(ep) => opts
                .iter()
                .rev()
                .find(|(e, _)| *e == Some(ep))
                .or_else(|| opts.iter().find(|(e, _)| e.is_none()))
                .map(|(_, p)| p.clone()),
            None => opts
                .iter()
                .find(|(e, _)| e.is_none())
                .or_else(|| (opts.len() == 1).then(|| &opts[0]))
                .map(|(_, p)| p.clone()),
        };
        if let Some(p) = chosen {
            canonical_wals.push((seq, p));
        }
    }
    Ok((chain, canonical_wals))
}
pub async fn restore_pitr(
    source_cfg: &ObjectStoreConfig,
    target_cfg: &ObjectStoreConfig,
    target: PitrTarget,
) -> DbResult<PitrReport> {
    restore_pitr_with_coord(
        source_cfg,
        &CoordinatorConfig::ObjectStore,
        target_cfg,
        target,
    )
    .await
}
pub async fn restore_pitr_with_coord(
    source_cfg: &ObjectStoreConfig,
    source_coord: &CoordinatorConfig,
    target_cfg: &ObjectStoreConfig,
    target: PitrTarget,
) -> DbResult<PitrReport> {
    let (src, dst) = (
        ObjectStoreClient::offline_source(source_cfg)?,
        ObjectStoreClient::new(target_cfg)?,
    );
    let meta = match source_coord {
        CoordinatorConfig::Etcd(ec) if ec.mode == EtcdCoordMode::Full => {
            Some(build_metadata_backend(source_coord, src.clone()).await?)
        }
        _ => None,
    };
    restore_pitr_with_backends(src, meta, dst, target).await
}
pub async fn restore_pitr_with_backends(
    src: ObjectStoreClient,
    meta: Option<Arc<dyn MetadataCommitBackend>>,
    dst: ObjectStoreClient,
    target: PitrTarget,
) -> DbResult<PitrReport> {
    if !dst.list_prefix("manifest/").await?.is_empty() || !dst.list_prefix("wal/").await?.is_empty()
    {
        return Err(DbError::Storage("PITR target storage must be empty".into()));
    }
    let cache = TieredCache::new(16 * 1024 * 1024, None);
    let (manifest_paths, wal_paths) = if let Some(ref mb) = meta
        && mb.uses_epoch_paths()
    {
        mb.pitr_barrier().await?;
        let mut ms: Vec<_> = mb
            .list_manifest_refs()
            .await?
            .into_iter()
            .map(|r| (r.manifest_id, r.object_path))
            .collect();
        let mut ws: Vec<_> = mb
            .list_wal_refs_after(0)
            .await?
            .into_iter()
            .map(|r| (r.wal_seq, r.object_path))
            .collect();
        ms.sort_by_key(|(id, _)| *id);
        ws.sort_by_key(|(s, _)| *s);
        (ms, ws)
    } else {
        discover_offline_history(&src).await?
    };
    if manifest_paths.is_empty() {
        return Err(DbError::Storage(
            "source storage has no manifest to restore".into(),
        ));
    }
    let mut m_cache: HashMap<usize, Manifest> = HashMap::new();
    let latest_m = load_manifest_cached(
        &src,
        &manifest_paths,
        &mut m_cache,
        manifest_paths.len() - 1,
    )
    .await?
    .clone();
    let mut wal_cache: HashMap<usize, WalSegment> = HashMap::new();
    let target_lsn = match target {
        PitrTarget::Lsn(l) => l,
        PitrTarget::TimestampMs(ts_ms) => {
            let (mut lo, mut hi) = (0usize, wal_paths.len());
            while lo < hi {
                let mid = lo + (hi - lo) / 2;
                let seg = load_wal_cached(&src, meta.as_deref(), &wal_paths, &mut wal_cache, mid)
                    .await?
                    .ok_or_else(|| {
                        DbError::Storage(format!("PITR missing WAL object: {}", wal_paths[mid].1))
                    })?;
                if seg.commit_unix_ms <= ts_ms {
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            let mut best: Option<Lsn> = None;
            if lo > 0 {
                let last_le = wal_paths[lo - 1].0;
                if lo < wal_paths.len() && wal_paths[lo].0 > last_le + 1 {
                    return Err(DbError::Storage(format!(
                        "PITR WAL discontinuity at timestamp {ts_ms}: missing wal_seq {} (next retained is {})",
                        last_le + 1,
                        wal_paths[lo].0
                    )));
                }
                if lo == wal_paths.len()
                    && latest_m.last_flushed_wal_seq > last_le
                    && (latest_m.last_flushed_unix_ms == 0 || latest_m.last_flushed_unix_ms > ts_ms)
                {
                    return Err(DbError::Storage(format!(
                        "PITR WAL discontinuity at timestamp {ts_ms}: missing wal_seq {} before latest manifest flush {}",
                        last_le + 1,
                        latest_m.last_flushed_wal_seq
                    )));
                }
            }
            for i in (0..lo).rev() {
                let seg = load_wal_cached(&src, meta.as_deref(), &wal_paths, &mut wal_cache, i)
                    .await?
                    .ok_or_else(|| {
                        DbError::Storage(format!("PITR missing WAL object: {}", wal_paths[i].1))
                    })?;
                if !seg.is_fence_marker && seg.commit_unix_ms > 0 && seg.commit_unix_ms <= ts_ms {
                    best = Some(seg.max_ts);
                    break;
                }
            }
            if latest_m.last_flushed_unix_ms > 0 {
                if latest_m.last_flushed_unix_ms <= ts_ms {
                    let post =
                        wal_paths.partition_point(|(s, _)| *s <= latest_m.last_flushed_wal_seq);
                    if post < wal_paths.len()
                        && wal_paths[post].0 > latest_m.last_flushed_wal_seq + 1
                    {
                        return Err(DbError::Storage(format!(
                            "PITR WAL discontinuity at timestamp {ts_ms}: missing wal_seq {} after latest manifest flush {}",
                            latest_m.last_flushed_wal_seq + 1,
                            latest_m.last_flushed_wal_seq
                        )));
                    }
                    best = Some(best.map_or(latest_m.last_flushed_ts, |b| {
                        b.max(latest_m.last_flushed_ts)
                    }));
                } else {
                    let (mut mlo, mut mhi) = (0usize, manifest_paths.len());
                    while mlo < mhi {
                        let mid = mlo + (mhi - mlo) / 2;
                        let m =
                            load_manifest_cached(&src, &manifest_paths, &mut m_cache, mid).await?;
                        if m.last_flushed_unix_ms <= ts_ms {
                            mlo = mid + 1;
                        } else {
                            mhi = mid;
                        }
                    }
                    for i in (0..mlo).rev() {
                        let m =
                            load_manifest_cached(&src, &manifest_paths, &mut m_cache, i).await?;
                        if m.last_flushed_unix_ms > 0 && m.last_flushed_unix_ms <= ts_ms {
                            if wal_paths
                                .binary_search_by_key(&(m.last_flushed_wal_seq + 1), |(s, _)| *s)
                                .is_ok()
                            {
                                best = Some(
                                    best.map_or(m.last_flushed_ts, |b| b.max(m.last_flushed_ts)),
                                );
                            }
                            break;
                        }
                    }
                }
            }
            best.ok_or_else(|| DbError::Storage(format!("PITR timestamp {ts_ms} precedes all retained WAL history (cannot safely resolve exact point-in-time LSN)")))?
        }
    };
    let chosen_m = if latest_m.min_retained_gc_ts <= target_lsn {
        latest_m
    } else {
        let (mut lo, mut hi) = (0usize, manifest_paths.len());
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let ok = load_manifest_cached(&src, &manifest_paths, &mut m_cache, mid)
                .await?
                .min_retained_gc_ts
                <= target_lsn;
            if ok {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        if lo == 0 {
            return Err(DbError::Storage(format!(
                "PITR target_lsn {target_lsn} precedes compacted manifest GC watermark {} (historical MVCC versions were pruned)",
                latest_m.min_retained_gc_ts
            )));
        }
        load_manifest_cached(&src, &manifest_paths, &mut m_cache, lo - 1)
            .await?
            .clone()
    };
    let (mut replay_wals, start_seq) = (Vec::new(), chosen_m.last_flushed_wal_seq + 1);
    if target_lsn > chosen_m.last_flushed_ts {
        let (mut exp_seq, mut cov_ts) = (start_seq, chosen_m.last_flushed_ts);
        for i in wal_paths.partition_point(|(s, _)| *s < start_seq)..wal_paths.len() {
            let seg = load_wal_cached(&src, meta.as_deref(), &wal_paths, &mut wal_cache, i)
                .await?
                .cloned()
                .ok_or_else(|| {
                    DbError::Storage(format!("PITR missing WAL object: {}", wal_paths[i].1))
                })?;
            if seg.wal_seq > exp_seq && cov_ts < target_lsn {
                return Err(DbError::Storage(format!(
                    "PITR WAL discontinuity: missing wal_seq {exp_seq} (found {}) before target_lsn {target_lsn}",
                    seg.wal_seq
                )));
            }
            if seg.required_manifest_id > chosen_m.manifest_id && seg.min_ts <= target_lsn {
                return Err(DbError::Storage(format!(
                    "PITR WAL seq {} requires manifest_id {} > chosen manifest_id {} (streaming commit SSTs unavailable at chosen manifest)",
                    seg.wal_seq, seg.required_manifest_id, chosen_m.manifest_id
                )));
            }
            exp_seq = seg.wal_seq + 1;
            cov_ts = cov_ts.max(seg.max_ts);
            let past = seg.min_ts > target_lsn && !seg.is_fence_marker;
            if !past {
                replay_wals.push(seg);
            }
            if cov_ts >= target_lsn && past {
                break;
            }
        }
        if cov_ts < target_lsn {
            return Err(DbError::Storage(format!(
                "PITR target_lsn {target_lsn} exceeds available WAL coverage {cov_ts}"
            )));
        }
    }
    let mut chosen_m = chosen_m;
    let replay_mem = Arc::new(MemTable::new());
    for seg in &replay_wals {
        chosen_m.merge_drops(
            seg.dropped_tenants
                .iter()
                .copied()
                .filter(|&(_, dlsn)| dlsn <= target_lsn),
        );
        for rec in &seg.records {
            if rec.commit_ts <= target_lsn {
                for op in &rec.ops {
                    let (uk, val) = match op {
                        WriteOp::Put { key, value } => {
                            (key.as_ref(), EntryValue::Put(value.clone()))
                        }
                        WriteOp::Delete { key } => (key.as_ref(), EntryValue::Delete),
                    };
                    replay_mem.insert(uk, rec.commit_ts, val, seg.wal_seq);
                }
            }
        }
    }
    let dropped = &chosen_m.dropped_tenants;
    let mut sources: Vec<MergeSource> = Vec::new();
    if !replay_mem.is_empty() {
        sources.push(MergeSource::Mem(replay_mem.cursor_all()));
    }
    let mut eager: Vec<_> = chosen_m
        .l0_ssts
        .iter()
        .rev()
        .filter(|s| s.min_ts <= target_lsn)
        .cloned()
        .collect();
    for lvl in &chosen_m.levels {
        let elig: Vec<_> = lvl
            .iter()
            .filter(|s| s.min_ts <= target_lsn)
            .cloned()
            .collect();
        if elig.len() > 1 && is_level_disjoint(&elig) {
            sources.push(MergeSource::Concat(Box::new(ConcatSstCursor::new_all(
                src.clone(),
                cache.clone(),
                256 * 1024,
                elig,
            ))));
        } else {
            eager.extend(elig);
        }
    }
    for r in open_sst_readers(&src, &cache, 256 * 1024, eager).await? {
        sources.push(MergeSource::Sst(Box::new(r.into_cursor_all())));
    }
    let (mut heap, mut pvals) = (
        BinaryHeap::with_capacity(sources.len()),
        vec![None; sources.len()],
    );
    for (idx, s) in sources.iter_mut().enumerate() {
        if let Some((ik, v)) = s.next_internal(None).await? {
            pvals[idx] = Some(v);
            heap.push(Reverse((InternalKey::from_raw(ik), idx)));
        }
    }
    let (mut ssts, mut builder, mut approx, mut cur_uk, mut emitted, mut restored) = (
        Vec::new(),
        SstBuilder::new(64 * 1024, 10),
        0usize,
        None::<Bytes>,
        None::<Bytes>,
        0u64,
    );
    while let Some(Reverse((InternalKey(ikey), idx))) = heap.pop() {
        let val = pvals[idx].take().expect("pending pitr val");
        let (uk, ts) = decode_mvcc_key(&ikey)?;
        if emitted.as_deref() == Some(uk) || ts > target_lsn {
            if let Some((nk, nv)) = sources[idx]
                .next_internal((emitted.as_deref() == Some(uk)).then_some(uk))
                .await?
            {
                pvals[idx] = Some(nv);
                heap.push(Reverse((InternalKey::from_raw(nk), idx)));
            }
            continue;
        }
        let res_uk = ikey.slice(..uk.len());
        if let Some((nk, nv)) = sources[idx].next_internal(Some(&res_uk)).await? {
            pvals[idx] = Some(nv);
            heap.push(Reverse((InternalKey::from_raw(nk), idx)));
        }
        emitted = Some(res_uk.clone());
        if extract_tenant_id(&res_uk)
            .is_some_and(|t| dropped.get(&t).is_some_and(|&d| d <= target_lsn))
            || !matches!(val, EntryValue::Put(_))
        {
            continue;
        }
        if approx >= 32 * 1024 * 1024
            && cur_uk.as_deref() != Some(res_uk.as_ref())
            && !builder.is_empty()
        {
            ssts.push(
                write_sst(
                    &dst,
                    1,
                    "compacted",
                    std::mem::replace(&mut builder, SstBuilder::new(64 * 1024, 10)),
                    None,
                )
                .await?,
            );
            approx = 0;
        }
        cur_uk = Some(res_uk);
        approx += ikey.len() + val.approx_len() + 16;
        builder.add(ikey, val)?;
        restored += 1;
    }
    if !builder.is_empty() {
        ssts.push(write_sst(&dst, 1, "compacted", builder, None).await?);
    }
    let sst_bytes = ssts.iter().map(|s| s.file_size).sum();
    let mut dm = Manifest::initial();
    dm.last_flushed_ts = target_lsn;
    dm.min_retained_gc_ts = target_lsn;
    dm.levels[0] = ssts;
    dst.put(&manifest_path(dm.manifest_id), dm.encode()?)
        .await?;
    Ok(PitrReport {
        resolved_target_lsn: target_lsn,
        keys_restored: restored,
        sst_bytes,
        manifest_id: dm.manifest_id,
    })
}
