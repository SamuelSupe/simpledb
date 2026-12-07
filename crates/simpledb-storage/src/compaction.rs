use std::collections::{BTreeSet, HashSet};

use bytes::Bytes;
use simpledb_common::codec::{cmp_internal_key, decode_mvcc_key, extract_tenant_id};
use simpledb_common::config::StorageConfig;
use simpledb_common::{DbResult, Lsn, now_unix_secs};
use ulid::Ulid;

use crate::cache::TieredCache;
use crate::manifest::{EpochWalRange, Manifest, ManifestCoordinator, RetiredObject, SstMeta, parse_epoch_manifest_path};
use crate::memtable::{EntryValue, MemTable};
use crate::sstable::{SstBuilder, SstReader};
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

/// Writes sorted MVCC internal entries into <=32 MiB split SSTs without splitting versions of the same user key.
pub(crate) async fn write_split_ssts(
    store: &ObjectStoreClient,
    level: u8,
    dir: &str,
    block_size: usize,
    bloom_bpk: usize,
    entries: impl IntoIterator<Item = (Bytes, EntryValue)>,
) -> DbResult<Vec<SstMeta>> {
    const TARGET_SST_BYTES: usize = 32 * 1024 * 1024;
    let (mut out, mut builder, mut approx, mut cur_uk) = (Vec::new(), SstBuilder::new(block_size, bloom_bpk), 0usize, None::<Bytes>);
    for (ikey, val) in entries {
        let uk = decode_mvcc_key(&ikey)?.0;
        if approx >= TARGET_SST_BYTES && cur_uk.as_deref() != Some(uk) && !builder.is_empty() {
            out.push(write_sst(store, level, dir, std::mem::replace(&mut builder, SstBuilder::new(block_size, bloom_bpk))).await?);
            approx = 0;
        }
        cur_uk = Some(Bytes::copy_from_slice(uk));
        approx += ikey.len() + val.approx_len() + 16;
        builder.add(ikey, val)?;
    }
    if !builder.is_empty() { out.push(write_sst(store, level, dir, builder).await?); }
    Ok(out)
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
    let manifest = manifest_coord.current().await;
    let (l0, l1) = (manifest.l0_ssts.clone(), manifest.levels.first().cloned().unwrap_or_default());
    let gc_watermark = safe_gc_ts.min(manifest.min_pinned_lsn().unwrap_or(u64::MAX));
    let has_gcable_drop = manifest.dropped_tenants.values().any(|&d| d <= gc_watermark);
    if l0.is_empty() && (l1.is_empty() || !has_gcable_drop) { return Ok(None); }

    let is_bottommost = manifest.levels.iter().skip(1).all(Vec::is_empty);
    let mut all_entries = Vec::new();
    for sst in l0.iter().chain(l1.iter()) {
        all_entries.extend(SstReader::open(store.clone(), cache.clone(), sst, cfg.sst_small_whole_read_bytes).await?.read_all_internal().await?);
    }
    all_entries.sort_by(|a, b| cmp_internal_key(&a.0, &b.0));

    let (mut kept, mut last_ikey, mut last_ukey, mut seen_base) = (Vec::with_capacity(all_entries.len()), None::<Bytes>, None::<Bytes>, false);
    for (ikey, val) in all_entries {
        if last_ikey.as_ref() == Some(&ikey) { continue; }
        let (uk, ts) = decode_mvcc_key(&ikey)?;
        // P1-14 / INV-NEW-03: Only physically purge a dropped tenant once `drop_lsn <= gc_watermark`!
        if extract_tenant_id(uk).is_some_and(|t| manifest.dropped_tenants.get(&t).is_some_and(|&d| d <= gc_watermark)) { continue; }
        if last_ukey.as_deref() != Some(uk) { last_ukey = Some(Bytes::copy_from_slice(uk)); seen_base = false; }
        if ts <= gc_watermark {
            if seen_base { continue; }
            seen_base = true;
            if is_bottommost && matches!(val, EntryValue::Delete) { continue; }
        }
        last_ikey = Some(ikey.clone());
        kept.push((ikey, val));
    }

    let new_l1 = write_split_ssts(store, 1, "compacted", cfg.sst_block_size_bytes, cfg.bloom_bits_per_key, kept).await?;
    let retired_ids: BTreeSet<String> = l0.iter().chain(l1.iter()).map(|s| s.id.clone()).collect();
    let now = now_unix_secs();
    let newly_retired: Vec<RetiredObject> = l0.iter().chain(l1.iter()).map(|s| RetiredObject { path: s.path.clone(), retired_at_unix_secs: now }).collect();
    let updated = manifest_coord.update(|m| {
        m.l0_ssts.retain(|s| !retired_ids.contains(&s.id));
        if m.levels.is_empty() { m.levels.push(Vec::new()); }
        m.levels[0] = new_l1;
        m.min_retained_gc_ts = m.min_retained_gc_ts.max(gc_watermark);
        m.retired_objects.extend(newly_retired);
    }).await?;
    Ok(Some(updated))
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

    // P0-4 / INV-COORD-04: Respect `grace_secs` when deleting flushed WALs & only prune etcd index for safe deleted cutoff.
    if manifest.last_flushed_wal_seq > 16 {
        let cutoff = manifest.last_flushed_wal_seq - 16;
        let mut kept_young_wal = false;
        if let Ok(entries) = store.list_prefix_with_meta("wal/").await {
            for (p, mtime) in entries {
                if parse_any_wal_path(&p).is_some_and(|(_, s)| s <= cutoff) {
                    if is_old(mtime) { let _ = store.delete(&p).await; deleted += 1; } else { kept_young_wal = true; }
                }
            }
        }
        if !kept_young_wal { let _ = backend.prune_wal_index_le(cutoff).await; }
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
