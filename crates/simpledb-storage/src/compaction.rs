use crate::cache::TieredCache;
use crate::manifest::{
    Manifest, ManifestCoordinator, RetiredObject, SstClipMeta, SstMeta, parse_epoch_manifest_path,
};
use crate::memtable::{EntryValue, MemTable};
use crate::mvcc_lock::{MvccWrite, MvccWriteKind};
use crate::sstable::{
    BuiltSst, ConcatSstCursor, MergeSource, SstBuilder, SstReader, is_level_disjoint,
    open_sst_readers,
};
use crate::store::ObjectStoreClient;
use crate::wal::{parse_any_wal_path, parse_epoch_wal_path};
use bytes::Bytes;
use simpledb_common::codec::{
    InternalKey, decode_mvcc_key, extract_tenant_id, is_idem_key, is_idem_value_expired,
    is_mvcc_lock_key, is_mvcc_write_key, mvcc_write_key_prefix_and_ts, tenant_key_bounds_stack,
};
use simpledb_common::config::StorageConfig;
use simpledb_common::{DbError, DbResult, Lsn, TableId, TenantId, now_unix_ms, now_unix_secs};
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, HashSet};
use std::time::{Duration, Instant};
use ulid::Ulid;
const LEVEL_BUDGET_BYTES: [u64; 3] = [256 * 1024 * 1024, 2_560 * 1024 * 1024, 25_600 * 1024 * 1024];
pub struct CompactionIoLimiter {
    rate_bps: u64,
    burst: Duration,
    next_ready: parking_lot::Mutex<Instant>,
}
impl CompactionIoLimiter {
    pub fn new(rate_bps: u64) -> Self {
        let burst = if rate_bps == 0 {
            Duration::ZERO
        } else {
            Duration::from_secs_f64(
                ((rate_bps as f64 / 4.0).min(2.0 * 1024.0 * 1024.0)) / rate_bps as f64,
            )
        };
        Self {
            rate_bps,
            burst,
            next_ready: parking_lot::Mutex::new(Instant::now()),
        }
    }
    pub async fn throttle(&self, bytes: u64, cancel: &(dyn Fn() -> bool + Send + Sync)) {
        if self.rate_bps == 0 || bytes == 0 || cancel() {
            return;
        }
        let target = {
            let mut next = self.next_ready.lock();
            let now = Instant::now();
            let t = (*next).max(now.checked_sub(self.burst).unwrap_or(now))
                + Duration::from_secs_f64(bytes as f64 / self.rate_bps as f64);
            *next = t;
            t
        };
        while !cancel() {
            let now = Instant::now();
            if now >= target {
                break;
            }
            tokio::time::sleep((target - now).min(Duration::from_millis(100))).await;
        }
    }
}
pub(crate) struct CompactionCtx<'a> {
    pub store: &'a ObjectStoreClient,
    pub cache: &'a TieredCache,
    pub coord: &'a ManifestCoordinator,
    pub cfg: &'a StorageConfig,
    pub limiter: &'a CompactionIoLimiter,
    pub cancel: &'a (dyn Fn() -> bool + Send + Sync),
    pub on_manifest: &'a (dyn Fn(Manifest) + Send + Sync),
    pub global_gc_safepoint: u64,
}
pub(crate) async fn write_built_sst(
    store: &ObjectStoreClient,
    level: u8,
    dir: &str,
    built: BuiltSst,
    cache: Option<&TieredCache>,
) -> DbResult<SstMeta> {
    let id = Ulid::new().to_string();
    let meta = SstMeta {
        path: format!("sst/{dir}/{id}.sst"),
        id,
        level,
        file_size: built.bytes.len() as u64,
        meta_tail_offset: built.meta_tail_offset,
        min_user_key: built.bounds.min_user_key,
        max_user_key: built.bounds.max_user_key,
        min_ts: built.bounds.min_ts,
        max_ts: built.bounds.max_ts,
        entry_count: built.bounds.entry_count,
        tenant_bytes: built.tenant_bytes,
    };
    let warm = cache.map(|c| (c, built.bytes.clone()));
    store.put(&meta.path, built.bytes).await?;
    if let Some((c, bytes)) = warm {
        SstReader::cache_uploaded(c, &meta, &bytes).await?;
    }
    Ok(meta)
}
pub(crate) async fn write_sst(
    store: &ObjectStoreClient,
    level: u8,
    dir: &str,
    builder: SstBuilder,
    cache: Option<&TieredCache>,
) -> DbResult<SstMeta> {
    let built = if builder.approx_bytes() >= 256 * 1024 {
        tokio::task::spawn_blocking(move || builder.finish())
            .await
            .map_err(|e| DbError::Internal(format!("finishing compaction SST: {e}")))??
    } else {
        builder.finish()?
    };
    write_built_sst(store, level, dir, built, cache).await
}
fn build_l0(
    mem: &MemTable,
    mut builder: SstBuilder,
) -> DbResult<(BuiltSst, Vec<(TenantId, TableId)>)> {
    let mut lock_tables = BTreeSet::new();
    for (ikey, val) in mem.internal_entries() {
        if let Ok((uk, _)) = decode_mvcc_key(&ikey)
            && is_mvcc_lock_key(uk)
        {
            let tid = u64::from_be_bytes(uk[1..9].try_into().unwrap());
            let tbl = u32::from_be_bytes(uk[10..14].try_into().unwrap());
            lock_tables.insert((tid, tbl));
        }
        builder.add(ikey, val)?;
    }
    Ok((builder.finish()?, lock_tables.into_iter().collect()))
}
pub async fn flush_memtable_to_l0(
    store: &ObjectStoreClient,
    manifest_coord: &ManifestCoordinator,
    mem: &MemTable,
    cfg: &StorageConfig,
) -> DbResult<Option<Manifest>> {
    if mem.is_empty() {
        return Ok(None);
    }
    let (built, lock_tables) = build_l0(
        mem,
        SstBuilder::new(cfg.sst_block_size_bytes, cfg.bloom_bits_per_key),
    )?;
    install_l0(store, manifest_coord, mem, built, lock_tables, None).await
}
pub(crate) async fn flush_memtable_cached(
    store: &ObjectStoreClient,
    manifest_coord: &ManifestCoordinator,
    mem: &std::sync::Arc<MemTable>,
    cfg: &StorageConfig,
    cache: Option<&TieredCache>,
) -> DbResult<Option<Manifest>> {
    if mem.is_empty() {
        return Ok(None);
    }
    let builder = SstBuilder::new(cfg.sst_block_size_bytes, cfg.bloom_bits_per_key);
    let (built, lock_tables) = if mem.approx_size() >= 256 * 1024 {
        let frozen = mem.clone();
        tokio::task::spawn_blocking(move || build_l0(&frozen, builder))
            .await
            .map_err(|e| DbError::Internal(format!("building L0 SST: {e}")))??
    } else {
        build_l0(mem, builder)?
    };
    install_l0(store, manifest_coord, mem, built, lock_tables, cache).await
}
async fn install_l0(
    store: &ObjectStoreClient,
    manifest_coord: &ManifestCoordinator,
    mem: &MemTable,
    built: BuiltSst,
    lock_tables: Vec<(TenantId, TableId)>,
    cache: Option<&TieredCache>,
) -> DbResult<Option<Manifest>> {
    let (seq, ts, ms, uses_ep) = (
        mem.max_wal_seq(),
        mem.max_ts(),
        mem.max_commit_ms(),
        manifest_coord.backend().uses_epoch_paths(),
    );
    let sst = write_built_sst(store, 0, "l0", built, cache).await?;
    Ok(Some(
        manifest_coord
            .update(|m| {
                m.l0_ssts.push(sst);
                m.mvcc_lock_tables.extend(lock_tables);
                m.record_flushed_wal(seq, ts, ms, uses_ep);
            })
            .await?,
    ))
}
type ClippedSource = (MergeSource, Option<SstClipMeta>);

async fn push_sst_sources(
    out: &mut Vec<ClippedSource>,
    ctx: &CompactionCtx<'_>,
    ssts: &[SstMeta],
    clips: &BTreeMap<String, SstClipMeta>,
    concat: bool,
) -> DbResult<()> {
    if ssts.is_empty() {
        return Ok(());
    }
    let any_clipped = !clips.is_empty() && ssts.iter().any(|s| clips.contains_key(&s.id));
    if concat && !any_clipped && ssts.len() > 1 {
        out.push((
            MergeSource::Concat(Box::new(ConcatSstCursor::new_all(
                ctx.store.clone(),
                ctx.cache.clone(),
                ctx.cfg.sst_small_whole_read_bytes,
                ssts.to_vec(),
            ))),
            None,
        ));
    } else {
        let clip_metas: Vec<Option<SstClipMeta>> =
            ssts.iter().map(|s| clips.get(&s.id).cloned()).collect();
        for (r, clip) in open_sst_readers(
            ctx.store,
            ctx.cache,
            ctx.cfg.sst_small_whole_read_bytes,
            ssts.iter().cloned(),
        )
        .await?
        .into_iter()
        .zip(clip_metas)
        {
            out.push((MergeSource::Sst(Box::new(r.into_cursor_all())), clip));
        }
    }
    Ok(())
}
fn level_has_overlap(levels: &[Vec<SstMeta>], min_uk: &Bytes, max_uk: &Bytes) -> bool {
    levels.iter().any(|lvl| {
        lvl.iter()
            .any(|s| s.max_user_key >= *min_uk && s.min_user_key <= *max_uk)
    })
}
// BUG-67: legacy SSTs with empty `tenant_bytes` must always fall back to key-range check.
pub fn sst_max_drop_ts(
    s: &SstMeta,
    dropped: &BTreeMap<TenantId, Lsn>,
    drop_gc_ts: Lsn,
    range_fb: bool,
) -> Option<Lsn> {
    let use_range = range_fb || s.tenant_bytes.is_empty();
    dropped
        .iter()
        .filter(|&(&t, &d)| {
            d <= drop_gc_ts
                && (s.tenant_bytes.contains_key(&t)
                    || (use_range && {
                        let (tp, te, tl) = tenant_key_bounds_stack(t);
                        s.max_user_key.as_ref() >= tp.as_slice()
                            && s.min_user_key.as_ref() < &te[..tl]
                    }))
        })
        .map(|(_, &d)| d)
        .max()
}
fn sst_has_dropped_tenant(
    s: &SstMeta,
    dropped: &BTreeMap<TenantId, Lsn>,
    drop_gc_ts: Lsn,
    range_fb: bool,
) -> bool {
    sst_max_drop_ts(s, dropped, drop_gc_ts, range_fb).is_some()
}
fn gc_watermarks(m: &Manifest, safe_gc_ts: Lsn) -> (Lsn, Lsn, bool) {
    let drop_gc_ts = safe_gc_ts.min(m.min_pinned_lsn().unwrap_or(u64::MAX));
    let gc_wm = drop_gc_ts.min(m.last_flushed_ts);
    let any_drop = m
        .l0_ssts
        .iter()
        .chain(m.levels.iter().flatten())
        .any(|s| sst_has_dropped_tenant(s, &m.dropped_tenants, drop_gc_ts, false));
    (drop_gc_ts, gc_wm, any_drop)
}
// BUG-67: compute retention watermark strictly from the SSTs actually being compacted.
fn eff_ret_for<'a>(
    m: &Manifest,
    ssts: impl IntoIterator<Item = &'a SstMeta>,
    drop_gc_ts: Lsn,
    gc_wm: Lsn,
) -> Lsn {
    let max_drop = ssts
        .into_iter()
        .filter_map(|s| sst_max_drop_ts(s, &m.dropped_tenants, drop_gc_ts, false))
        .max()
        .unwrap_or(0);
    gc_wm.max(max_drop)
}
fn same_ids(cur: &[SstMeta], orig: &[String]) -> bool {
    cur.len() == orig.len() && cur.iter().zip(orig).all(|(s, id)| s.id == *id)
}
/// BUG-V20-4b: Do NOT schedule shared Zero-Copy Split SSTs (`shared_ref_id.is_some()`) for
/// physical S3 object deletion when compacted locally; the sibling Cell may still reference them!
fn retire_list<'a>(
    it: impl Iterator<Item = &'a SstMeta>,
    clips: &BTreeMap<String, SstClipMeta>,
) -> Vec<RetiredObject> {
    let now = now_unix_secs();
    it.filter(|s| clips.get(&s.id).is_none_or(|c| c.shared_ref_id.is_none()))
        .map(|s| RetiredObject {
            path: s.path.clone(),
            retired_at_unix_secs: now,
        })
        .collect()
}
fn lvl_dir(lvl_idx: usize) -> String {
    if lvl_idx == 0 {
        "compacted".into()
    } else {
        format!("l{}", lvl_idx + 1)
    }
}
fn partition_disjoint(
    lvl: &[SstMeta],
    min_uk: &Bytes,
    max_uk: &Bytes,
) -> (Vec<SstMeta>, Vec<SstMeta>, Vec<SstMeta>) {
    if !lvl.is_empty() && is_level_disjoint(lvl) {
        let (lo, hi) = (
            lvl.partition_point(|s| s.max_user_key < *min_uk),
            lvl.partition_point(|s| s.min_user_key <= *max_uk),
        );
        (lvl[..lo].to_vec(), lvl[lo..hi].to_vec(), lvl[hi..].to_vec())
    } else {
        (Vec::new(), lvl.to_vec(), Vec::new())
    }
}
#[allow(clippy::too_many_arguments)]
async fn stream_merge_into_ssts(
    ctx: &CompactionCtx<'_>,
    target_lvl: u8,
    dir: &str,
    mut sources: Vec<ClippedSource>,
    dropped: &BTreeMap<TenantId, Lsn>,
    gc_wm: Lsn,
    drop_gc_ts: Lsn,
    is_bot: bool,
) -> DbResult<Vec<SstMeta>> {
    let (now_ms, mut heap, mut pending_vals, mut pending_rb) = (
        now_unix_ms(),
        BinaryHeap::with_capacity(sources.len()),
        vec![None; sources.len()],
        0u64,
    );
    for (idx, (src, _)) in sources.iter_mut().enumerate() {
        if let Some((ikey, val)) = src.next_internal(None).await? {
            pending_rb += (ikey.len() + val.approx_len()) as u64;
            pending_vals[idx] = Some(val);
            heap.push(Reverse((InternalKey::from_raw(ikey), idx)));
        }
    }
    let (mut out_ssts, mut builder, mut approx_bytes, mut cur_sst_uk) = (
        Vec::new(),
        SstBuilder::new(ctx.cfg.sst_block_size_bytes, ctx.cfg.bloom_bits_per_key),
        0usize,
        None::<Bytes>,
    );
    let (mut last_ikey, mut last_ukey, mut seen_base) = (None::<Bytes>, None::<Bytes>, false);
    let (mut last_mvcc_pfx, mut seen_mvcc_base) = (Vec::<u8>::new(), false);
    let mvcc_gc_sp = ctx.global_gc_safepoint;
    while let Some(Reverse((InternalKey(ikey), src_idx))) = heap.pop() {
        let val = pending_vals[src_idx].take().expect("pending merge value");
        if let Some((nk, nv)) = sources[src_idx].0.next_internal(None).await? {
            pending_rb += (nk.len() + nv.approx_len()) as u64;
            if pending_rb >= 65_536 {
                ctx.limiter.throttle(pending_rb, ctx.cancel).await;
                pending_rb = 0;
                tokio::task::yield_now().await;
            }
            pending_vals[src_idx] = Some(nv);
            heap.push(Reverse((InternalKey::from_raw(nk), src_idx)));
        }
        let (uk, ts) = decode_mvcc_key(&ikey)?;
        // BUG-V20-4a: strictly enforce Zero-Copy Split `SstClipMeta` bounds during compaction!
        if let Some(ref clip) = sources[src_idx].1
            && !clip.allows_key(uk)
        {
            continue;
        }
        if last_ikey.as_ref() == Some(&ikey) {
            continue;
        }
        if extract_tenant_id(uk).is_some_and(|t| dropped.get(&t).is_some_and(|&d| d <= drop_gc_ts))
        {
            continue;
        }
        if last_ukey.as_deref() != Some(uk) {
            last_ukey = Some(ikey.slice(..uk.len()));
            seen_base = false;
        }
        if ts <= gc_wm {
            if seen_base {
                continue;
            }
            seen_base = true;
            if is_bot
                && (matches!(val, EntryValue::Delete)
                    || (is_idem_key(uk)
                        && matches!(&val, EntryValue::Put(b) if is_idem_value_expired(b, now_ms))))
            {
                continue;
            }
        }
        // BUG-V20-9 (Invariant I6): only prune Percolator MVCC history when BOTH `commit_ts <= mvcc_gc_sp`
        // AND `ts <= gc_wm` (preserving active physical snapshots).
        if mvcc_gc_sp > 0
            && ts <= gc_wm
            && let Some((raw_pfx, commit_ts)) = mvcc_write_key_prefix_and_ts(uk)
        {
            if last_mvcc_pfx.as_slice() != raw_pfx {
                last_mvcc_pfx.clear();
                last_mvcc_pfx.extend_from_slice(raw_pfx);
                seen_mvcc_base = false;
            }
            if commit_ts <= mvcc_gc_sp {
                if seen_mvcc_base {
                    continue;
                }
                if let EntryValue::Put(ref raw) = val
                    && let Ok(w) = MvccWrite::decode(raw)
                {
                    match w.kind {
                        MvccWriteKind::Rollback if is_bot => continue,
                        MvccWriteKind::Delete => {
                            seen_mvcc_base = true;
                            if is_bot {
                                continue;
                            }
                        }
                        _ => {
                            seen_mvcc_base = true;
                        }
                    }
                }
            }
        }
        last_ikey = Some(ikey.clone());
        // BUG-V20-9: NEVER split an output SST between two `DATA_TAG_MVCC_WRITE` versions of the
        // same logical key (otherwise a bottom-level Delete tombstone in SST_1 could be dropped
        // while an older Put in sibling SST_2 survives -> zombie resurrection!).
        let same_logical_mvcc = cur_sst_uk.as_deref().is_some_and(|prev_uk| {
            prev_uk == uk
                || (is_mvcc_write_key(prev_uk)
                    && is_mvcc_write_key(uk)
                    && prev_uk[..prev_uk.len() - 8] == uk[..uk.len() - 8])
        });
        if approx_bytes >= 32 * 1024 * 1024 && !same_logical_mvcc && !builder.is_empty() {
            let next_b = SstBuilder::new(ctx.cfg.sst_block_size_bytes, ctx.cfg.bloom_bits_per_key);
            let meta = write_sst(
                ctx.store,
                target_lvl,
                dir,
                std::mem::replace(&mut builder, next_b),
                Some(ctx.cache),
            )
            .await?;
            ctx.limiter.throttle(meta.file_size, ctx.cancel).await;
            out_ssts.push(meta);
            approx_bytes = 0;
        }
        cur_sst_uk = Some(ikey.slice(..uk.len()));
        approx_bytes += ikey.len() + val.approx_len() + 16;
        builder.add(ikey, val)?;
    }
    if pending_rb > 0 {
        ctx.limiter.throttle(pending_rb, ctx.cancel).await;
    }
    if !builder.is_empty() {
        let meta = write_sst(ctx.store, target_lvl, dir, builder, Some(ctx.cache)).await?;
        ctx.limiter.throttle(meta.file_size, ctx.cancel).await;
        out_ssts.push(meta);
    }
    Ok(out_ssts)
}
async fn commit_compaction<F: FnOnce(&mut Manifest) -> bool>(
    ctx: &CompactionCtx<'_>,
    new_paths: Vec<String>,
    inputs: Vec<&SstMeta>,
    mutate: F,
) -> DbResult<Option<Manifest>> {
    let Some(u) = ctx.coord.try_update(mutate).await? else {
        for p in new_paths {
            let _ = ctx.store.delete(&p).await;
        }
        return Ok(None);
    };
    (ctx.on_manifest)(u.clone());
    for sst in inputs {
        let _ = ctx.cache.retire_sst(&sst.id).await;
    }
    Ok(Some(u))
}
pub async fn compact_l0_to_l1_opts(
    store: &ObjectStoreClient,
    cache: &TieredCache,
    manifest_coord: &ManifestCoordinator,
    safe_gc_ts: Lsn,
    cfg: &StorageConfig,
    force_l1_gc: bool,
) -> DbResult<Option<Manifest>> {
    let limiter = CompactionIoLimiter::new(cfg.compaction_io_limit_bytes_per_sec);
    let cancel = || manifest_coord.is_fenced();
    let ctx = CompactionCtx {
        store,
        cache,
        coord: manifest_coord,
        cfg,
        limiter: &limiter,
        cancel: &cancel,
        on_manifest: &|_| {},
        global_gc_safepoint: 0,
    };
    compact_l0_to_l1_with_ctx(&ctx, safe_gc_ts, force_l1_gc).await
}
pub(crate) async fn compact_l0_to_l1_with_ctx(
    ctx: &CompactionCtx<'_>,
    safe_gc_ts: Lsn,
    force_l1_gc: bool,
) -> DbResult<Option<Manifest>> {
    let manifest = ctx.coord.current().await;
    let (l0, l1, deeper_nonempty) = (
        manifest.l0_ssts.clone(),
        manifest.levels.first().cloned().unwrap_or_default(),
        manifest.levels.iter().skip(1).any(|lv| !lv.is_empty()),
    );
    let (drop_gc_ts, gc_wm, has_drop) = gc_watermarks(&manifest, safe_gc_ts);
    if l0.is_empty() && l1.is_empty() && !deeper_nonempty {
        return Ok(None);
    }
    // Single-pass full collapse when force_l1_gc with deeper levels: avoids O(K^2) per-SST rewrites + double L4 rewrite.
    if force_l1_gc && deeper_nonempty {
        let bot_idx = manifest.levels.len().saturating_sub(1);
        let mut sources = Vec::new();
        let l0_rev: Vec<SstMeta> = l0.iter().rev().cloned().collect();
        push_sst_sources(&mut sources, ctx, &l0_rev, &manifest.sst_clips, false).await?;
        for lvl in &manifest.levels {
            push_sst_sources(
                &mut sources,
                ctx,
                lvl,
                &manifest.sst_clips,
                is_level_disjoint(lvl),
            )
            .await?;
        }
        let all_in: Vec<&SstMeta> = l0.iter().chain(manifest.levels.iter().flatten()).collect();
        let eff_ret = eff_ret_for(&manifest, all_in.iter().copied(), drop_gc_ts, gc_wm);
        let comp = stream_merge_into_ssts(
            ctx,
            (bot_idx + 1) as u8,
            &lvl_dir(bot_idx),
            sources,
            &manifest.dropped_tenants,
            gc_wm,
            drop_gc_ts,
            true,
        )
        .await?;
        let new_paths: Vec<String> = comp.iter().map(|s| s.path.clone()).collect();
        let ret_ids: BTreeSet<String> = all_in.iter().map(|s| s.id.clone()).collect();
        let orig_lvls: Vec<Vec<String>> = manifest
            .levels
            .iter()
            .map(|lv| lv.iter().map(|s| s.id.clone()).collect())
            .collect();
        let retired = retire_list(all_in.iter().copied(), &manifest.sst_clips);
        return commit_compaction(ctx, new_paths, all_in, |m| {
            if m.levels.len() != orig_lvls.len()
                || m.levels
                    .iter()
                    .zip(&orig_lvls)
                    .any(|(c, o)| !same_ids(c, o))
                || m.min_pinned_lsn().is_some_and(|p| p < eff_ret)
            {
                return false;
            }
            m.l0_ssts.retain(|s| !ret_ids.contains(&s.id));
            m.sst_clips.retain(|id, _| !ret_ids.contains(id));
            for lv in &mut m.levels {
                lv.clear();
            }
            m.levels[bot_idx] = comp;
            m.min_retained_gc_ts = m.min_retained_gc_ts.max(eff_ret);
            m.retired_objects.extend(retired);
            true
        })
        .await;
    }
    let mut latest = None;
    if !l0.is_empty() || (!l1.is_empty() && (has_drop || force_l1_gc)) {
        let l1_disjoint = is_level_disjoint(&l1);
        let (left_l1, mid_l1, right_l1) = if !force_l1_gc && !has_drop && !l0.is_empty() {
            let (mn, mx) = (
                l0.iter().map(|s| &s.min_user_key).min().unwrap(),
                l0.iter().map(|s| &s.max_user_key).max().unwrap(),
            );
            partition_disjoint(&l1, mn, mx)
        } else {
            (Vec::new(), l1.clone(), Vec::new())
        };
        let is_bot = match (
            l0.iter().chain(&mid_l1).map(|s| &s.min_user_key).min(),
            l0.iter().chain(&mid_l1).map(|s| &s.max_user_key).max(),
        ) {
            (Some(mn), Some(mx)) => {
                !level_has_overlap(manifest.levels.get(1..).unwrap_or(&[]), mn, mx)
            }
            _ => true,
        };
        let eff_ret = eff_ret_for(&manifest, l0.iter().chain(&mid_l1), drop_gc_ts, gc_wm);
        let mut sources = Vec::with_capacity(l0.len() + 1);
        let l0_rev: Vec<SstMeta> = l0.iter().rev().cloned().collect();
        push_sst_sources(&mut sources, ctx, &l0_rev, &manifest.sst_clips, false).await?;
        push_sst_sources(&mut sources, ctx, &mid_l1, &manifest.sst_clips, l1_disjoint).await?;
        let comp = stream_merge_into_ssts(
            ctx,
            1,
            "compacted",
            sources,
            &manifest.dropped_tenants,
            gc_wm,
            drop_gc_ts,
            is_bot,
        )
        .await?;
        let (new_paths, mut final_l1) = (comp.iter().map(|s| s.path.clone()).collect(), left_l1);
        final_l1.extend(comp);
        final_l1.extend(right_l1);
        let (ret_ids, orig_l1, retired): (BTreeSet<String>, Vec<String>, _) = (
            l0.iter().chain(&mid_l1).map(|s| s.id.clone()).collect(),
            l1.iter().map(|s| s.id.clone()).collect(),
            retire_list(l0.iter().chain(&mid_l1), &manifest.sst_clips),
        );
        let Some(u) = commit_compaction(ctx, new_paths, l0.iter().chain(&mid_l1).collect(), |m| {
            if !same_ids(m.levels.first().map(Vec::as_slice).unwrap_or(&[]), &orig_l1)
                || m.min_pinned_lsn().is_some_and(|p| p < eff_ret)
            {
                return false;
            }
            m.l0_ssts.retain(|s| !ret_ids.contains(&s.id));
            m.sst_clips.retain(|id, _| !ret_ids.contains(id));
            if m.levels.is_empty() {
                m.levels.push(Vec::new());
            }
            m.levels[0] = final_l1;
            m.min_retained_gc_ts = m.min_retained_gc_ts.max(eff_ret);
            m.retired_objects.extend(retired);
            true
        })
        .await?
        else {
            return Ok(None);
        };
        latest = Some(u);
    }
    for (src_idx, &budget) in LEVEL_BUDGET_BYTES.iter().enumerate() {
        while let Some(u) =
            compact_level_if_over_budget_with_ctx(ctx, safe_gc_ts, src_idx, budget).await?
        {
            latest = Some(u);
        }
    }
    if !force_l1_gc && has_drop {
        let cur_m = ctx.coord.current().await;
        let (d_gc, g_wm, _) = gc_watermarks(&cur_m, safe_gc_ts);
        for lvl_idx in 0..cur_m.levels.len() {
            let lvl = cur_m.levels[lvl_idx].clone();
            let dirty: BTreeSet<usize> = lvl
                .iter()
                .enumerate()
                .filter(|(_, s)| sst_has_dropped_tenant(s, &cur_m.dropped_tenants, d_gc, false))
                .map(|(i, _)| i)
                .collect();
            if dirty.is_empty() {
                continue;
            }
            let dirty_ssts: Vec<&SstMeta> = dirty.iter().map(|&i| &lvl[i]).collect();
            let e_ret = eff_ret_for(&cur_m, dirty_ssts.iter().copied(), d_gc, g_wm);
            let (lvl_num, dir) = ((lvl_idx + 1) as u8, lvl_dir(lvl_idx));
            let (mut next_lvl, mut new_paths, mut retired) =
                (Vec::with_capacity(lvl.len()), Vec::new(), Vec::new());
            for (idx, sst) in lvl.iter().enumerate() {
                if !dirty.contains(&idx) {
                    next_lvl.push(sst.clone());
                    continue;
                }
                let is_bot = !level_has_overlap(
                    cur_m.levels.get(lvl_idx + 1..).unwrap_or(&[]),
                    &sst.min_user_key,
                    &sst.max_user_key,
                );
                let mut src = Vec::new();
                push_sst_sources(
                    &mut src,
                    ctx,
                    std::slice::from_ref(sst),
                    &cur_m.sst_clips,
                    false,
                )
                .await?;
                let rw = stream_merge_into_ssts(
                    ctx,
                    lvl_num,
                    &dir,
                    src,
                    &cur_m.dropped_tenants,
                    g_wm,
                    d_gc,
                    is_bot,
                )
                .await?;
                new_paths.extend(rw.iter().map(|s| s.path.clone()));
                next_lvl.extend(rw);
                retired.extend(retire_list(std::iter::once(sst), &cur_m.sst_clips));
            }
            let dirty_ids: BTreeSet<String> = dirty_ssts.iter().map(|s| s.id.clone()).collect();
            let orig: Vec<String> = lvl.iter().map(|s| s.id.clone()).collect();
            if let Some(u) = commit_compaction(ctx, new_paths, dirty_ssts, |m| {
                if lvl_idx >= m.levels.len()
                    || !same_ids(&m.levels[lvl_idx], &orig)
                    || m.min_pinned_lsn().is_some_and(|p| p < e_ret)
                {
                    return false;
                }
                m.sst_clips.retain(|id, _| !dirty_ids.contains(id));
                m.levels[lvl_idx] = next_lvl;
                m.min_retained_gc_ts = m.min_retained_gc_ts.max(e_ret);
                m.retired_objects.extend(retired);
                true
            })
            .await?
            {
                latest = Some(u);
            }
        }
    }
    Ok(latest)
}
pub async fn compact_level_if_over_budget(
    store: &ObjectStoreClient,
    cache: &TieredCache,
    manifest_coord: &ManifestCoordinator,
    safe_gc_ts: Lsn,
    cfg: &StorageConfig,
    src_level: usize,
    budget_bytes: u64,
) -> DbResult<Option<Manifest>> {
    let limiter = CompactionIoLimiter::new(cfg.compaction_io_limit_bytes_per_sec);
    let cancel = || manifest_coord.is_fenced();
    let ctx = CompactionCtx {
        store,
        cache,
        coord: manifest_coord,
        cfg,
        limiter: &limiter,
        cancel: &cancel,
        on_manifest: &|_| {},
        global_gc_safepoint: 0,
    };
    compact_level_if_over_budget_with_ctx(&ctx, safe_gc_ts, src_level, budget_bytes).await
}
pub(crate) async fn compact_level_if_over_budget_with_ctx(
    ctx: &CompactionCtx<'_>,
    safe_gc_ts: Lsn,
    src_level: usize,
    budget_bytes: u64,
) -> DbResult<Option<Manifest>> {
    let (manifest, dst_level) = (ctx.coord.current().await, src_level + 1);
    if dst_level >= manifest.levels.len()
        || manifest.levels[src_level].is_empty()
        || manifest.levels[src_level]
            .iter()
            .map(|s| s.file_size)
            .sum::<u64>()
            <= budget_bytes
    {
        return Ok(None);
    }
    let (d_gc, gc_wm, _) = gc_watermarks(&manifest, safe_gc_ts);
    let (pick_idx, picked) = manifest.levels[src_level]
        .iter()
        .enumerate()
        .max_by_key(|(_, s)| s.file_size)
        .map(|(i, s)| (i, s.clone()))
        .unwrap();
    let dst_ssts = manifest.levels[dst_level].clone();
    let dst_dis = is_level_disjoint(&dst_ssts);
    let (left_d, mid_d, right_d) =
        partition_disjoint(&dst_ssts, &picked.min_user_key, &picked.max_user_key);
    let (rmin, rmax) = (
        std::iter::once(&picked.min_user_key)
            .chain(mid_d.iter().map(|s| &s.min_user_key))
            .min()
            .unwrap(),
        std::iter::once(&picked.max_user_key)
            .chain(mid_d.iter().map(|s| &s.max_user_key))
            .max()
            .unwrap(),
    );
    let is_bot = !level_has_overlap(
        manifest.levels.get(dst_level + 1..).unwrap_or(&[]),
        rmin,
        rmax,
    );
    let eff_ret = eff_ret_for(
        &manifest,
        std::iter::once(&picked).chain(&mid_d),
        d_gc,
        gc_wm,
    );
    let lvl_num = (dst_level + 1) as u8;
    let (osrc, odst): (Vec<String>, Vec<String>) = (
        manifest.levels[src_level]
            .iter()
            .map(|s| s.id.clone())
            .collect(),
        dst_ssts.iter().map(|s| s.id.clone()).collect(),
    );
    // O(1) trivial-move when target level has zero overlapping SSTs and no dropped-tenant/bottom GC is needed.
    if mid_d.is_empty()
        && dst_dis
        && !is_bot
        && !manifest.sst_clips.contains_key(&picked.id)
        && !sst_has_dropped_tenant(&picked, &manifest.dropped_tenants, d_gc, false)
    {
        let mut moved = picked;
        moved.level = lvl_num;
        let mut final_d = left_d;
        final_d.push(moved);
        final_d.extend(right_d);
        return commit_compaction(ctx, Vec::new(), Vec::new(), |m| {
            if dst_level >= m.levels.len()
                || !same_ids(&m.levels[src_level], &osrc)
                || !same_ids(&m.levels[dst_level], &odst)
            {
                return false;
            }
            m.levels[src_level].remove(pick_idx);
            m.levels[dst_level] = final_d;
            true
        })
        .await;
    }
    let mut srcs = Vec::new();
    push_sst_sources(
        &mut srcs,
        ctx,
        std::slice::from_ref(&picked),
        &manifest.sst_clips,
        false,
    )
    .await?;
    push_sst_sources(&mut srcs, ctx, &mid_d, &manifest.sst_clips, dst_dis).await?;
    let comp = stream_merge_into_ssts(
        ctx,
        lvl_num,
        &lvl_dir(dst_level),
        srcs,
        &manifest.dropped_tenants,
        gc_wm,
        d_gc,
        is_bot,
    )
    .await?;
    let (new_paths, mut final_d) = (comp.iter().map(|s| s.path.clone()).collect(), left_d);
    final_d.extend(comp);
    final_d.extend(right_d);
    let ret = retire_list(std::iter::once(&picked).chain(&mid_d), &manifest.sst_clips);
    let ret_ids: BTreeSet<String> = std::iter::once(&picked)
        .chain(&mid_d)
        .map(|s| s.id.clone())
        .collect();
    commit_compaction(
        ctx,
        new_paths,
        std::iter::once(&picked).chain(&mid_d).collect(),
        |m| {
            if dst_level >= m.levels.len()
                || !same_ids(&m.levels[src_level], &osrc)
                || !same_ids(&m.levels[dst_level], &odst)
                || m.min_pinned_lsn().is_some_and(|p| p < eff_ret)
            {
                return false;
            }
            m.sst_clips.retain(|id, _| !ret_ids.contains(id));
            m.levels[src_level].remove(pick_idx);
            m.levels[dst_level] = final_d;
            m.min_retained_gc_ts = m.min_retained_gc_ts.max(eff_ret);
            m.retired_objects.extend(ret);
            true
        },
    )
    .await
}
pub async fn run_gc(
    store: &ObjectStoreClient,
    manifest_coord: &ManifestCoordinator,
    grace_secs: u64,
) -> DbResult<usize> {
    run_gc_cycle(store, manifest_coord, grace_secs, &|_| {}, WalGc::Full).await
}
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum WalGc {
    Skip,
    Paced,
    Full,
}
pub(crate) async fn run_gc_cycle(
    store: &ObjectStoreClient,
    manifest_coord: &ManifestCoordinator,
    grace_secs: u64,
    on_manifest: &(dyn Fn(Manifest) + Send + Sync),
    wal_gc: WalGc,
) -> DbResult<usize> {
    if manifest_coord.is_fenced() {
        return Err(DbError::WriterFenced);
    }
    let (mut manifest, backend, now) = (
        manifest_coord.current().await,
        manifest_coord.backend(),
        now_unix_secs(),
    );
    if backend
        .load_latest_manifest_after(manifest.manifest_id)
        .await?
        .is_some_and(|m| m.writer_epoch > manifest.writer_epoch)
    {
        manifest_coord.mark_fenced();
        return Err(DbError::WriterFenced);
    }
    let is_old =
        |mtime: Option<u64>| mtime.map_or(grace_secs == 0, |t| now.saturating_sub(t) >= grace_secs);
    let (mut deleted, mut expired) = (0usize, BTreeSet::new());
    for obj in &manifest.retired_objects {
        if manifest_coord.is_fenced() {
            return Err(DbError::WriterFenced);
        }
        if now.saturating_sub(obj.retired_at_unix_secs) >= grace_secs
            && store.delete(&obj.path).await.is_ok()
        {
            expired.insert(obj.path.clone());
            deleted += 1;
        }
    }
    if !expired.is_empty() {
        match manifest_coord
            .update(|m| m.retired_objects.retain(|o| !expired.contains(&o.path)))
            .await
        {
            Ok(u) => {
                on_manifest(u.clone());
                manifest = u;
            }
            Err(DbError::WriterFenced) => return Err(DbError::WriterFenced),
            Err(_) => {}
        }
    }
    if manifest_coord.is_fenced() {
        return Err(DbError::WriterFenced);
    }
    let wal_objects = if wal_gc != WalGc::Skip
        && (manifest.last_flushed_wal_seq > 16 || backend.uses_epoch_paths())
    {
        store.list_prefix_with_meta("wal/").await.ok()
    } else {
        None
    };
    let mut pruned_wal_seq = 0u64;
    if manifest.last_flushed_wal_seq > 16
        && let Some(entries) = &wal_objects
    {
        let cutoff = manifest.last_flushed_wal_seq - 16;
        let mut by_seq = BTreeMap::<u64, Vec<(&str, Option<u64>)>>::new();
        let mut contig_cutoff = cutoff;
        for (p, mtime) in entries {
            if let Some((_, first, end)) = crate::wal_archive::pack_bounds(p) {
                // BUG-20: never prune etcd WAL index entries belonging to a `.wpack` younger than `grace_secs`.
                if !is_old(*mtime) && first <= cutoff {
                    contig_cutoff = contig_cutoff.min(first.saturating_sub(1));
                }
                if end <= cutoff {
                    by_seq.entry(end).or_default().push((p, *mtime));
                }
            } else if let Some((_, s)) = parse_any_wal_path(p)
                && s <= cutoff
            {
                by_seq.entry(s).or_default().push((p, *mtime));
            }
        }
        for (&s, objs) in &by_seq {
            if !objs.iter().all(|(_, mt)| is_old(*mt)) {
                contig_cutoff = contig_cutoff.min(s.saturating_sub(1));
                break;
            }
        }
        if contig_cutoff > 0 {
            if manifest_coord.is_fenced() {
                return Err(DbError::WriterFenced);
            }
            match backend
                .prune_wal_index_le(contig_cutoff, manifest.writer_epoch)
                .await
            {
                Ok(()) => {
                    pruned_wal_seq = contig_cutoff;
                    if manifest_coord.is_fenced() {
                        return Err(DbError::WriterFenced);
                    }
                    let paths: Vec<_> = by_seq
                        .range(..=contig_cutoff)
                        .flat_map(|(_, o)| o.iter().map(|(p, _)| *p))
                        .collect();
                    deleted += store
                        .delete_pruned_wals(&paths, wal_gc == WalGc::Paced)
                        .await;
                }
                Err(DbError::WriterFenced) => {
                    manifest_coord.mark_fenced();
                    return Err(DbError::WriterFenced);
                }
                Err(_) => {}
            }
        }
    }
    // BUG-68: never prune etcd manifest log entries while historical snapshots are pinned.
    let min_indexed_mid = if manifest.pinned_snapshots.is_empty() {
        manifest.manifest_id.saturating_sub(1000)
    } else {
        0
    };
    if min_indexed_mid > 0
        && let Err(DbError::WriterFenced) = backend
            .prune_manifest_index_le(min_indexed_mid, manifest.writer_epoch)
            .await
    {
        manifest_coord.mark_fenced();
        return Err(DbError::WriterFenced);
    }
    if backend.uses_epoch_paths() {
        if manifest_coord.is_fenced()
            || backend
                .load_latest_manifest_after(manifest.manifest_id)
                .await
                .ok()
                .flatten()
                .is_some_and(|m| m.writer_epoch > manifest.writer_epoch)
        {
            return Ok(deleted);
        }
        let cur_epoch = manifest.writer_epoch;
        let parse_wal_or_pack =
            |p: &str| parse_epoch_wal_path(p).or_else(|| crate::wal_archive::pack_end(p));
        if let Some(entries) = wal_objects
            && entries.iter().any(|(p, mt)| {
                is_old(*mt)
                    && parse_wal_or_pack(p)
                        .is_some_and(|(ep, seq)| ep <= cur_epoch && seq > pruned_wal_seq)
            })
            && let Ok(cw) = backend.list_wal_refs_after(0).await
        {
            let (min_w, max_w) = (
                cw.first()
                    .map_or(pruned_wal_seq, |r| r.wal_seq.saturating_sub(1))
                    .max(pruned_wal_seq),
                cw.last()
                    .map_or(manifest.last_flushed_wal_seq, |r| r.wal_seq)
                    .max(manifest.last_flushed_wal_seq),
            );
            // BUG-71 & BUG-107: canonicalize `.wpack#start:end` paths to their base object AND
            // track per-seq canonical paths / pending status so an in-flight `.wpack` uploaded by
            // `EtcdMetadataBackend::archive()` is NEVER deleted while any seq in `first..=end` is
            // still `*_pending.wal` (or absent from canonical refs above `min_w`).
            let mut canon: HashSet<String> = HashSet::with_capacity(cw.len());
            let mut non_pending_seq_path: std::collections::HashMap<u64, String> =
                std::collections::HashMap::with_capacity(cw.len());
            for r in cw {
                let base = r
                    .object_path
                    .split('#')
                    .next()
                    .unwrap_or(&r.object_path)
                    .to_string();
                if !base.ends_with(crate::wal_archive::PENDING_SUFFIX) {
                    non_pending_seq_path.insert(r.wal_seq, base.clone());
                }
                canon.insert(base);
            }
            for (p, mt) in entries {
                if manifest_coord.is_fenced() {
                    return Err(DbError::WriterFenced);
                }
                if let Some((ep, first, end)) = crate::wal_archive::pack_bounds(&p) {
                    // For `.wpack` archives, `p` is safe to delete as an orphan ONLY if:
                    // 1. `end > min_w` and `!canon.contains(&p)` and `is_old(mt)` and `ep <= cur_epoch`, AND
                    // 2. Every sequence `s` in `first..=end` above `min_w` is ALREADY published to
                    //    a non-pending canonical object distinct from `p` (so `publish_archive_page`'s
                    //    etcd `mod_revision` check guarantees `p` can never be committed later).
                    let all_superseded = (first.max(min_w.saturating_add(1))..=end)
                        .all(|s| non_pending_seq_path.get(&s).is_some_and(|cp| cp != &p));
                    if end > min_w
                        && !canon.contains(&p)
                        && ep <= cur_epoch
                        && is_old(mt)
                        && all_superseded
                        && store.delete(&p).await.is_ok()
                    {
                        deleted += 1;
                    }
                    continue;
                }
                if let Some((ep, seq)) = parse_epoch_wal_path(&p)
                    && seq > min_w
                    && !canon.contains(&p)
                    && ((ep < cur_epoch && is_old(mt))
                        || (ep == cur_epoch && seq <= max_w && is_old(mt)))
                    && store.delete(&p).await.is_ok()
                {
                    deleted += 1;
                }
            }
        }
        // BUG-24: list S3 BEFORE etcd manifest refs, and never delete `id > max_indexed_mid` in `cur_epoch`.
        if let Ok(entries) = store.list_prefix_with_meta("manifest/").await
            && let Ok(cm) = backend.list_manifest_refs().await
            && !cm.is_empty()
        {
            let (eff_min, max_mid) = (
                cm.first()
                    .map_or(u64::MAX, |r| r.manifest_id.saturating_sub(1))
                    .max(min_indexed_mid),
                cm.last().map_or(0, |r| r.manifest_id),
            );
            let canon: HashSet<String> = cm.into_iter().map(|r| r.object_path).collect();
            for (p, mt) in entries {
                if manifest_coord.is_fenced() {
                    return Err(DbError::WriterFenced);
                }
                if let Some((ep, id)) = parse_epoch_manifest_path(&p)
                    && id > eff_min
                    && !canon.contains(&p)
                    && ((ep < cur_epoch && is_old(mt))
                        || (ep == cur_epoch
                            && id <= manifest.manifest_id.min(max_mid)
                            && is_old(mt)))
                    && store.delete(&p).await.is_ok()
                {
                    deleted += 1;
                }
            }
        }
    }
    Ok(deleted)
}
#[tokio::test]
async fn uploaded_blocks_serve_the_same_mvcc_versions_as_cold_storage_without_readback() {
    use simpledb_common::{codec::encode_mvcc_key, config::ObjectStoreConfig};
    let (store, cache, mut b) = (
        ObjectStoreClient::new(&ObjectStoreConfig::Memory).unwrap(),
        TieredCache::new(1024 * 1024, None),
        SstBuilder::new(4096, 10),
    );
    for id in 0..200 {
        let key = format!("data/{id:04}");
        b.add(encode_mvcc_key(key.as_bytes(), 9), EntryValue::Delete)
            .unwrap();
        b.add(
            encode_mvcc_key(key.as_bytes(), 3),
            EntryValue::Put(Bytes::from(key)),
        )
        .unwrap();
    }
    let sst = write_sst(&store, 0, "l0", b, Some(&cache)).await.unwrap();
    for (i, c) in [cache, TieredCache::new(1024 * 1024, None)]
        .into_iter()
        .enumerate()
    {
        let r = SstReader::open(store.clone(), c.clone(), &sst, 0)
            .await
            .unwrap();
        for key in ["data/0000", "data/0100", "data/0199"] {
            assert_eq!(
                r.get_latest_visible(key.as_bytes(), 10).await.unwrap(),
                Some((9, EntryValue::Delete))
            );
            assert_eq!(
                r.get_latest_visible(key.as_bytes(), 6).await.unwrap(),
                Some((3, EntryValue::Put(Bytes::from_static(key.as_bytes()))))
            );
            assert!(
                r.get_latest_visible(key.as_bytes(), 2)
                    .await
                    .unwrap()
                    .is_none()
            );
        }
        let m = store.metrics();
        assert_eq!(m.gets + m.range_gets == 0, i == 0);
        if i == 0 {
            assert!(c.retire_sst(&sst.id).await > 1);
            assert_eq!(
                r.get_latest_visible(b"data/0100", 6).await.unwrap(),
                Some((3, EntryValue::Put(Bytes::from_static(b"data/0100"))))
            );
            assert!(store.metrics().range_gets > m.range_gets);
        }
    }
}
#[tokio::test]
async fn test_bug107_wpack_gc_preserves_inflight_archive_while_pending_exists() {
    use crate::coord::{ManifestEntryRef, MetadataCommitBackend, WalEntryRef};
    use crate::store::ConditionalPutError;
    use simpledb_common::config::ObjectStoreConfig;
    use std::sync::Arc;

    struct MockEpochBackend {
        manifest: parking_lot::Mutex<Manifest>,
        wal_refs: parking_lot::Mutex<Vec<WalEntryRef>>,
    }
    #[async_trait::async_trait]
    impl MetadataCommitBackend for MockEpochBackend {
        fn uses_epoch_paths(&self) -> bool {
            true
        }
        async fn load_latest_manifest(&self) -> DbResult<Option<Manifest>> {
            Ok(Some(self.manifest.lock().clone()))
        }
        async fn open_and_fence_manifest(
            &self,
            _lease_term: u64,
            _ha_lease_id: Option<i64>,
        ) -> DbResult<(Manifest, u64)> {
            Ok((self.manifest.lock().clone(), 1))
        }
        async fn commit_manifest(
            &self,
            next: &Manifest,
            _expected_epoch: u64,
            expected_rev: u64,
        ) -> Result<u64, ConditionalPutError> {
            *self.manifest.lock() = next.clone();
            Ok(expected_rev + 1)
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
        async fn list_wal_refs_after(&self, after_seq: u64) -> DbResult<Vec<WalEntryRef>> {
            Ok(self
                .wal_refs
                .lock()
                .iter()
                .filter(|r| r.wal_seq > after_seq)
                .cloned()
                .collect())
        }
        async fn get_wal_ref(&self, seq: u64) -> DbResult<Option<WalEntryRef>> {
            Ok(self
                .wal_refs
                .lock()
                .iter()
                .find(|r| r.wal_seq == seq)
                .cloned())
        }
        async fn prune_wal_index_le(
            &self,
            _max_wal_seq: u64,
            _expected_epoch: u64,
        ) -> DbResult<()> {
            Ok(())
        }
    }

    let store = ObjectStoreClient::new(&ObjectStoreConfig::Memory).unwrap();
    let inflight_pack = format!("wal/e{:010}_s{:020}_f{:020}_{}.wpack", 1, 5, 1, Ulid::new());
    let winning_pack = format!("wal/e{:010}_s{:020}_f{:020}_{}.wpack", 1, 6, 1, Ulid::new());
    assert_eq!(
        crate::wal_archive::pack_bounds(&inflight_pack),
        Some((1, 1, 5))
    );
    assert_eq!(
        crate::wal_archive::pack_bounds(&winning_pack),
        Some((1, 1, 6))
    );
    store
        .put(&inflight_pack, Bytes::from_static(b"inflight-wpack"))
        .await
        .unwrap();
    store
        .put(&winning_pack, Bytes::from_static(b"winning-wpack"))
        .await
        .unwrap();

    let mut manifest = Manifest::initial();
    manifest.manifest_id = 1;
    manifest.writer_epoch = 1;
    manifest.last_flushed_wal_seq = 0;

    // Case 1: All seqs 1..=5 are still `*_pending.wal` (in-flight archive uploaded pack before etcd txn).
    let pending_refs: Vec<WalEntryRef> = (1..=5)
        .map(|seq| WalEntryRef {
            wal_seq: seq,
            writer_epoch: 1,
            max_ts: seq,
            commit_unix_ms: 1,
            object_path: format!("wal/e0000000001_s{seq:020}_pending.wal"),
            is_fence_marker: false,
            content_digest: None,
        })
        .collect();
    let backend = Arc::new(MockEpochBackend {
        manifest: parking_lot::Mutex::new(manifest),
        wal_refs: parking_lot::Mutex::new(pending_refs),
    });
    let coord = ManifestCoordinator::open_with_backend(
        backend.clone(),
        Arc::new(std::sync::atomic::AtomicBool::new(false)),
        1,
        None,
    )
    .await
    .unwrap();
    let _ = run_gc(&store, &coord, 0).await.unwrap();
    assert!(
        store.get(&inflight_pack).await.unwrap().is_some(),
        "BUG-107: in-flight .wpack MUST NOT be deleted while seqs 1..=5 are *_pending.wal"
    );

    // Case 2: Partial publish (1..=3 published to winning_pack, 4..=5 still *_pending.wal) -> MUST preserve.
    {
        let mut refs = backend.wal_refs.lock();
        for r in refs.iter_mut() {
            if r.wal_seq <= 3 {
                r.object_path = format!("{winning_pack}#0:10");
            }
        }
    }
    let _ = run_gc(&store, &coord, 0).await.unwrap();
    assert!(
        store.get(&inflight_pack).await.unwrap().is_some(),
        "BUG-107: .wpack MUST NOT be deleted while any covered seq is still *_pending.wal"
    );

    // Case 3: All seqs 1..=5 published to a distinct non-pending canonical archive -> orphan deleted cleanly.
    {
        let mut refs = backend.wal_refs.lock();
        for r in refs.iter_mut() {
            r.object_path = format!("{winning_pack}#0:10");
        }
    }
    let _ = run_gc(&store, &coord, 0).await.unwrap();
    assert!(
        store.get(&inflight_pack).await.unwrap().is_none(),
        "superseded orphan .wpack must be garbage-collected once all seqs are published elsewhere"
    );
    assert!(
        store.get(&winning_pack).await.unwrap().is_some(),
        "canonical winning .wpack must remain intact"
    );
}
