use std::cmp::Reverse; use std::collections::{BTreeMap, BTreeSet, BinaryHeap, HashSet, VecDeque}; use std::time::{Duration, Instant}; use bytes::Bytes;
use simpledb_common::codec::{InternalKey, decode_mvcc_key, extract_tenant_id, is_idem_key, is_idem_value_expired};
use simpledb_common::config::StorageConfig; use simpledb_common::{DbError, DbResult, Lsn, TenantId, now_unix_ms, now_unix_secs}; use ulid::Ulid;
use crate::cache::TieredCache;
use crate::manifest::{EpochWalRange, Manifest, ManifestCoordinator, RetiredObject, SstMeta, parse_epoch_manifest_path};
use crate::memtable::{EntryValue, MemTable}; use crate::sstable::{SstBuilder, SstCursor, SstReader}; use crate::store::ObjectStoreClient;
use crate::wal::{parse_any_wal_path, parse_epoch_wal_path};
const LEVEL_BUDGET_BYTES: [u64; 3] = [256 * 1024 * 1024, 2_560 * 1024 * 1024, 25_600 * 1024 * 1024];
pub struct CompactionIoLimiter { rate_bps: u64, burst: Duration, next_ready: parking_lot::Mutex<Instant> }
impl CompactionIoLimiter {
    pub fn new(rate_bps: u64) -> Self {
        let burst = if rate_bps == 0 { Duration::ZERO } else {
            Duration::from_secs_f64(((rate_bps as f64 / 4.0).min(2.0 * 1024.0 * 1024.0)) / rate_bps as f64)
        };
        Self { rate_bps, burst, next_ready: parking_lot::Mutex::new(Instant::now()) }
    }
    pub async fn throttle(&self, bytes: u64, cancel: &(dyn Fn() -> bool + Send + Sync)) {
        if self.rate_bps == 0 || bytes == 0 || cancel() { return; }
        let cost = Duration::from_secs_f64(bytes as f64 / self.rate_bps as f64);
        let target = {
            let mut next = self.next_ready.lock();
            let now = Instant::now();
            let earliest = now.checked_sub(self.burst).unwrap_or(now);
            let t = (*next).max(earliest) + cost;
            *next = t;
            t
        };
        loop {
            if cancel() { return; }
            let now = Instant::now();
            if now >= target { break; }
            tokio::time::sleep((target - now).min(Duration::from_millis(100))).await;
        }
    }
}
pub(crate) async fn write_built_sst(store: &ObjectStoreClient, level: u8, dir: &str, built: crate::sstable::BuiltSst) -> DbResult<SstMeta> {
    let (id, file_size) = (Ulid::new().to_string(), built.bytes.len() as u64);
    let path = format!("sst/{dir}/{id}.sst"); store.put(&path, built.bytes).await?;
    Ok(SstMeta { id, path, level, file_size, meta_tail_offset: built.meta_tail_offset, min_user_key: built.bounds.min_user_key, max_user_key: built.bounds.max_user_key, min_ts: built.bounds.min_ts, max_ts: built.bounds.max_ts, entry_count: built.bounds.entry_count, tenant_bytes: built.tenant_bytes })
    }
pub(crate) async fn write_sst(store: &ObjectStoreClient, level: u8, dir: &str, builder: SstBuilder) -> DbResult<SstMeta> {
    write_built_sst(store, level, dir, builder.finish()?).await }
pub async fn flush_memtable_to_l0(store: &ObjectStoreClient, manifest_coord: &ManifestCoordinator, mem: &MemTable, cfg: &StorageConfig) -> DbResult<Option<Manifest>> {
    if mem.is_empty() { return Ok(None); } let mut builder = SstBuilder::new(cfg.sst_block_size_bytes, cfg.bloom_bits_per_key);
    for (ikey, val) in mem.iter_all_internal() { builder.add(ikey, val)?; }
    let (flush_wal_seq, flush_ts, flush_commit_ms, uses_epoch) = (mem.max_wal_seq(), mem.max_ts(), mem.max_commit_ms(), manifest_coord.backend().uses_epoch_paths());
    let sst = if builder.is_empty() { None } else { Some(write_sst(store, 0, "l0", builder).await?) }; Ok(Some(manifest_coord.update(|m| {
        if let Some(s) = sst { m.l0_ssts.push(s); } let prev_seq = m.last_flushed_wal_seq;
        m.last_flushed_wal_seq = m.last_flushed_wal_seq.max(flush_wal_seq); m.last_flushed_ts = m.last_flushed_ts.max(flush_ts);
        m.last_flushed_unix_ms = m.last_flushed_unix_ms.max(flush_commit_ms);
        if uses_epoch && flush_wal_seq > 0 { let cur_ep = m.writer_epoch;
            if let Some(last) = m.epoch_wal_history.iter_mut().find(|r| r.writer_epoch == cur_ep) { last.last_wal_seq = last.last_wal_seq.max(flush_wal_seq); }
            else {
            let first = prev_seq.max(m.epoch_wal_history.iter().filter(|r| r.writer_epoch != cur_ep).map(|r| r.last_wal_seq).max().unwrap_or(0)).saturating_add(1);
            if flush_wal_seq >= first { m.epoch_wal_history.push(EpochWalRange { writer_epoch: cur_ep, first_wal_seq: first, last_wal_seq: flush_wal_seq }); }
            } } }).await?)) }
pub async fn compact_l0_to_l1(store: &ObjectStoreClient, cache: &TieredCache, manifest_coord: &ManifestCoordinator, safe_gc_ts: Lsn, cfg: &StorageConfig) -> DbResult<Option<Manifest>> {
    compact_l0_to_l1_opts(store, cache, manifest_coord, safe_gc_ts, cfg, false).await }
pub(crate) struct ConcatSstCursor { store: ObjectStoreClient, cache: TieredCache, small_bytes: usize, metas: VecDeque<SstMeta>, cur: Option<Box<SstCursor>> }
impl ConcatSstCursor { pub(crate) fn new(store: ObjectStoreClient, cache: TieredCache, small_bytes: usize, metas: Vec<SstMeta>) -> Self {
        Self { store, cache, small_bytes, metas: VecDeque::from(metas), cur: None } }
    pub(crate) async fn next_internal(&mut self) -> DbResult<Option<(Bytes, EntryValue)>> { loop { if let Some(c) = &mut self.cur {
            if let Some(item) = c.next_internal(None).await? { return Ok(Some(item)); } self.cur = None; }
            let Some(next_meta) = self.metas.pop_front() else { return Ok(None); };
            self.cur = Some(Box::new(SstReader::open(self.store.clone(), self.cache.clone(), &next_meta, self.small_bytes).await?.into_cursor_all()));
            } } }
enum CompSource { Single(Box<SstCursor>), Concat(Box<ConcatSstCursor>) }
impl CompSource { async fn next_internal(&mut self) -> DbResult<Option<(Bytes, EntryValue)>> {
        match self { Self::Single(c) => c.next_internal(None).await, Self::Concat(st) => st.next_internal().await } } }
async fn push_sst_sources(out: &mut Vec<CompSource>, store: &ObjectStoreClient, cache: &TieredCache, small: usize, ssts: &[SstMeta], concat: bool) -> DbResult<()> {
    if ssts.is_empty() { return Ok(()); }
    if concat && ssts.len() > 1 { out.push(CompSource::Concat(Box::new(ConcatSstCursor::new(store.clone(), cache.clone(), small, ssts.to_vec())))); }
    else { for sst in ssts { out.push(CompSource::Single(Box::new(SstReader::open(store.clone(), cache.clone(), sst, small).await?.into_cursor_all()))); } }
    Ok(()) }
fn level_has_overlap(levels: &[Vec<SstMeta>], min_uk: &Bytes, max_uk: &Bytes) -> bool {
    levels.iter().any(|lvl| lvl.iter().any(|s| s.max_user_key >= *min_uk && s.min_user_key <= *max_uk)) }
fn sst_has_dropped_tenant(s: &SstMeta, dropped: &BTreeMap<TenantId, Lsn>, drop_gc_ts: Lsn, check_range_fallback: bool) -> bool {
    dropped.iter().any(|(&t, &d)| {
        if d > drop_gc_ts { return false; }
        if s.tenant_bytes.contains_key(&t) { return true; }
        if check_range_fallback {
            let (tp, te, te_len) = simpledb_common::codec::tenant_key_bounds_stack(t);
            return s.max_user_key.as_ref() >= tp.as_slice() && s.min_user_key.as_ref() < &te[..te_len];
        }
        false
    })
}
fn gc_watermarks(m: &Manifest, safe_gc_ts: Lsn) -> (Lsn, Lsn, Lsn, bool) {
    let drop_gc_ts = safe_gc_ts.min(m.min_pinned_lsn().unwrap_or(u64::MAX)); let gc_wm = drop_gc_ts.min(m.last_flushed_ts);
    let max_drop = m.dropped_tenants.values().copied().filter(|&d| d <= drop_gc_ts).max().unwrap_or(0);
    let any_sst_has_dropped = max_drop > 0 && m.l0_ssts.iter().chain(m.levels.iter().flatten()).any(|s| sst_has_dropped_tenant(s, &m.dropped_tenants, drop_gc_ts, false));
    (drop_gc_ts, gc_wm, gc_wm.max(max_drop), any_sst_has_dropped) }
fn same_ids(cur: &[SstMeta], orig: &[String]) -> bool { cur.len() == orig.len() && cur.iter().zip(orig).all(|(s, id)| s.id == *id) }
fn retire_list<'a>(it: impl Iterator<Item = &'a SstMeta>) -> Vec<RetiredObject> { let now = now_unix_secs();
    it.map(|s| RetiredObject { path: s.path.clone(), retired_at_unix_secs: now }).collect() }
#[allow(clippy::too_many_arguments)] async fn stream_merge_into_ssts(
store: &ObjectStoreClient, target_level_num: u8, dir: &str, mut sources: Vec<CompSource>,
dropped_tenants: &BTreeMap<TenantId, Lsn>, gc_watermark: Lsn, drop_gc_ts: Lsn, is_bottommost: bool, cfg: &StorageConfig,
limiter: &CompactionIoLimiter, cancel: &(dyn Fn() -> bool + Send + Sync),
) -> DbResult<Vec<SstMeta>> {
    let (now_ms, mut heap, mut pending_vals) = (now_unix_ms(), BinaryHeap::with_capacity(sources.len()), vec![None; sources.len()]);
    let mut pending_read_bytes = 0u64;
    for (idx, src) in sources.iter_mut().enumerate() {
        if let Some((ikey, val)) = src.next_internal().await? {
            pending_read_bytes += (ikey.len() + val.approx_len()) as u64;
            pending_vals[idx] = Some(val); heap.push(Reverse((InternalKey::from_raw(ikey), idx)));
        }
    }
    let (mut out_ssts, mut builder, mut approx_bytes, mut cur_sst_uk) = (Vec::new(), SstBuilder::new(cfg.sst_block_size_bytes, cfg.bloom_bits_per_key), 0usize, None::<Bytes>);
    let (mut last_ikey, mut last_ukey, mut seen_base) = (None::<Bytes>, None::<Bytes>, false);
    while let Some(Reverse((InternalKey(ikey), src_idx))) = heap.pop() {
        let val = pending_vals[src_idx].take().expect("pending merge value");
        if let Some((nk, nv)) = sources[src_idx].next_internal().await? {
            pending_read_bytes += (nk.len() + nv.approx_len()) as u64;
            if pending_read_bytes >= 65_536 { limiter.throttle(pending_read_bytes, cancel).await; pending_read_bytes = 0; }
            pending_vals[src_idx] = Some(nv); heap.push(Reverse((InternalKey::from_raw(nk), src_idx)));
        }
        if last_ikey.as_ref() == Some(&ikey) { continue; } let (uk, ts) = decode_mvcc_key(&ikey)?;
        if extract_tenant_id(uk).is_some_and(|t| dropped_tenants.get(&t).is_some_and(|&d| d <= drop_gc_ts)) { continue; }
        if last_ukey.as_deref() != Some(uk) { last_ukey = Some(Bytes::copy_from_slice(uk)); seen_base = false; }
        if ts <= gc_watermark { if seen_base { continue; } seen_base = true;
            if is_bottommost && (matches!(val, EntryValue::Delete) || (is_idem_key(uk) && matches!(&val, EntryValue::Put(b) if is_idem_value_expired(b, now_ms)))) { continue; }
            } last_ikey = Some(ikey.clone());
        if approx_bytes >= 32 * 1024 * 1024 && cur_sst_uk.as_deref() != Some(uk) && !builder.is_empty() {
            let flushed = std::mem::replace(&mut builder, SstBuilder::new(cfg.sst_block_size_bytes, cfg.bloom_bits_per_key));
            let meta = write_sst(store, target_level_num, dir, flushed).await?;
            limiter.throttle(meta.file_size, cancel).await;
            out_ssts.push(meta); approx_bytes = 0; }
        cur_sst_uk = Some(ikey.slice(..uk.len())); approx_bytes += ikey.len() + val.approx_len() + 16; builder.add(ikey, val)?; }
    if pending_read_bytes > 0 { limiter.throttle(pending_read_bytes, cancel).await; }
    if !builder.is_empty() {
        let meta = write_sst(store, target_level_num, dir, builder).await?;
        limiter.throttle(meta.file_size, cancel).await;
        out_ssts.push(meta);
    } Ok(out_ssts) }
pub async fn compact_l0_to_l1_opts(store: &ObjectStoreClient, cache: &TieredCache, manifest_coord: &ManifestCoordinator, safe_gc_ts: Lsn, cfg: &StorageConfig, force_l1_gc: bool) -> DbResult<Option<Manifest>> {
    let limiter = CompactionIoLimiter::new(cfg.compaction_io_limit_bytes_per_sec);
    let cancel = || manifest_coord.is_fenced();
    compact_l0_to_l1_with_limiter(store, cache, manifest_coord, safe_gc_ts, cfg, force_l1_gc, &limiter, &cancel, &|_| {}).await }
#[allow(clippy::too_many_arguments)]
pub(crate) async fn compact_l0_to_l1_with_limiter(store: &ObjectStoreClient, cache: &TieredCache, manifest_coord: &ManifestCoordinator, safe_gc_ts: Lsn, cfg: &StorageConfig, force_l1_gc: bool, limiter: &CompactionIoLimiter, cancel: &(dyn Fn() -> bool + Send + Sync), on_manifest: &(dyn Fn(Manifest) + Send + Sync)) -> DbResult<Option<Manifest>> {
    let manifest = manifest_coord.current().await;
    let (l0, l1, deeper_nonempty) = (manifest.l0_ssts.clone(), manifest.levels.first().cloned().unwrap_or_default(), manifest.levels.iter().skip(1).any(|lv| !lv.is_empty()));
    let (drop_gc_ts, gc_watermark, eff_retained_ts, has_gcable_drop) = gc_watermarks(&manifest, safe_gc_ts);
    if l0.is_empty() && l1.is_empty() && !deeper_nonempty { return Ok(None); } let mut latest_manifest = None;
    if !l0.is_empty() || (!l1.is_empty() && (has_gcable_drop || force_l1_gc)) {
        let l1_disjoint = l1.windows(2).all(|w| w[0].max_user_key < w[1].min_user_key);
        let (left_l1, mid_l1, right_l1) = if !force_l1_gc && !has_gcable_drop && !l0.is_empty() && !l1.is_empty() && l1_disjoint {
            let (l0_min, l0_max) = (l0.iter().map(|s| &s.min_user_key).min().unwrap(), l0.iter().map(|s| &s.max_user_key).max().unwrap());
            let (lo, hi) = (l1.partition_point(|s| s.max_user_key < *l0_min), l1.partition_point(|s| s.min_user_key <= *l0_max));
            (l1[..lo].to_vec(), l1[lo..hi].to_vec(), l1[hi..].to_vec()) } else { (Vec::new(), l1.clone(), Vec::new()) };
        let is_bottommost = match (l0.iter().chain(&mid_l1).map(|s| &s.min_user_key).min(), l0.iter().chain(&mid_l1).map(|s| &s.max_user_key).max()) {
            (Some(min_uk), Some(max_uk)) => !level_has_overlap(manifest.levels.get(1..).unwrap_or(&[]), min_uk, max_uk), _ => true, };
        let mut sources = Vec::with_capacity(l0.len() + mid_l1.len().min(1));
        for sst in l0.iter().rev() { sources.push(CompSource::Single(Box::new(SstReader::open(store.clone(), cache.clone(), sst, cfg.sst_small_whole_read_bytes).await?.into_cursor_all()))); }
        push_sst_sources(&mut sources, store, cache, cfg.sst_small_whole_read_bytes, &mid_l1, l1_disjoint).await?;
        let compacted_l1 = stream_merge_into_ssts(store, 1, "compacted", sources, &manifest.dropped_tenants, gc_watermark, drop_gc_ts, is_bottommost, cfg, limiter, cancel).await?;
        let new_paths: Vec<String> = compacted_l1.iter().map(|s| s.path.clone()).collect();
        let mut final_l1 = left_l1; final_l1.extend(compacted_l1); final_l1.extend(right_l1);
        let (retired_ids, orig_l1_ids, newly_retired): (BTreeSet<String>, Vec<String>, _) = (l0.iter().chain(&mid_l1).map(|s| s.id.clone()).collect(), l1.iter().map(|s| s.id.clone()).collect(), retire_list(l0.iter().chain(&mid_l1)));
        let updated = manifest_coord.try_update(|m| {
            if !same_ids(m.levels.first().map(Vec::as_slice).unwrap_or(&[]), &orig_l1_ids) || m.min_pinned_lsn().is_some_and(|p| p < eff_retained_ts) { return false; }
            m.l0_ssts.retain(|s| !retired_ids.contains(&s.id)); if m.levels.is_empty() { m.levels.push(Vec::new()); }
            m.levels[0] = final_l1; m.min_retained_gc_ts = m.min_retained_gc_ts.max(eff_retained_ts); m.retired_objects.extend(newly_retired); true
            }).await?;
        let Some(u) = updated else { for p in new_paths { let _ = store.delete(&p).await; } return Ok(None); };
        on_manifest(u.clone());
        latest_manifest = Some(u); }
    let sweep_deeper = force_l1_gc && deeper_nonempty;
    for (src_idx, &budget) in LEVEL_BUDGET_BYTES.iter().enumerate() {
        while let Some(u) = compact_level_if_over_budget_with_limiter(store, cache, manifest_coord, safe_gc_ts, cfg, src_idx, if sweep_deeper { 0 } else { budget }, limiter, cancel, on_manifest).await? {
            latest_manifest = Some(u); } }
    if !force_l1_gc && has_gcable_drop {
        // Rewrite ONLY SSTs that actually contain dropped-tenant data in-place per level (avoiding whole-DB cascade across active tenants).
        let cur_m = manifest_coord.current().await;
        let (cur_drop_gc_ts, cur_gc_watermark, cur_eff_retained_ts, _) = gc_watermarks(&cur_m, safe_gc_ts);
        for lvl_idx in 0..cur_m.levels.len() {
            let lvl = cur_m.levels[lvl_idx].clone();
            let dirty_indices: Vec<usize> = lvl.iter().enumerate()
                .filter(|(_, s)| sst_has_dropped_tenant(s, &cur_m.dropped_tenants, cur_drop_gc_ts, false))
                .map(|(i, _)| i)
                .collect();
            if dirty_indices.is_empty() { continue; }
            let lvl_num = (lvl_idx + 1) as u8;
            let dir = if lvl_idx == 0 { "compacted".to_string() } else { format!("l{lvl_num}") };
            let mut next_lvl = Vec::with_capacity(lvl.len());
            let mut new_paths = Vec::new();
            let mut retired = Vec::new();
            let dirty_set: BTreeSet<usize> = dirty_indices.into_iter().collect();
            for (idx, sst) in lvl.iter().enumerate() {
                if !dirty_set.contains(&idx) { next_lvl.push(sst.clone()); continue; }
                let is_bot = !level_has_overlap(cur_m.levels.get(lvl_idx + 1..).unwrap_or(&[]), &sst.min_user_key, &sst.max_user_key);
                let src = vec![CompSource::Single(Box::new(SstReader::open(store.clone(), cache.clone(), sst, cfg.sst_small_whole_read_bytes).await?.into_cursor_all()))];
                let rewritten = stream_merge_into_ssts(store, lvl_num, &dir, src, &cur_m.dropped_tenants, cur_gc_watermark, cur_drop_gc_ts, is_bot, cfg, limiter, cancel).await?;
                new_paths.extend(rewritten.iter().map(|s| s.path.clone()));
                next_lvl.extend(rewritten);
                retired.extend(retire_list(std::iter::once(sst)));
            }
            let orig_ids: Vec<String> = lvl.iter().map(|s| s.id.clone()).collect();
            match manifest_coord.try_update(|m| {
                if lvl_idx >= m.levels.len() || !same_ids(&m.levels[lvl_idx], &orig_ids) || m.min_pinned_lsn().is_some_and(|p| p < cur_eff_retained_ts) { return false; }
                m.levels[lvl_idx] = next_lvl; m.min_retained_gc_ts = m.min_retained_gc_ts.max(cur_eff_retained_ts); m.retired_objects.extend(retired); true
            }).await? { Some(u) => { on_manifest(u.clone()); latest_manifest = Some(u); }, None => for p in new_paths { let _ = store.delete(&p).await; }, }
        }
    }
    if sweep_deeper { let cur_m = manifest_coord.current().await; if let Some(bot_idx) = cur_m.levels.len().checked_sub(1) {
            let (cur_drop_gc_ts, cur_gc_watermark, cur_eff_retained_ts, _) = gc_watermarks(&cur_m, safe_gc_ts);
            let bot = cur_m.levels[bot_idx].clone();
            let bot_has_dropped = bot.iter().any(|s| sst_has_dropped_tenant(s, &cur_m.dropped_tenants, cur_drop_gc_ts, force_l1_gc));
            if !bot.is_empty() && (force_l1_gc || bot_has_dropped) {
            let bot_disjoint = bot.windows(2).all(|w| w[0].max_user_key < w[1].min_user_key);
            let mut srcs = Vec::with_capacity(if bot_disjoint { 1 } else { bot.len() });
            push_sst_sources(&mut srcs, store, cache, cfg.sst_small_whole_read_bytes, &bot, bot_disjoint).await?;
            let lvl_num = (bot_idx + 1) as u8;
            let rewritten = stream_merge_into_ssts(store, lvl_num, &format!("l{lvl_num}"), srcs, &cur_m.dropped_tenants, cur_gc_watermark, cur_drop_gc_ts, true, cfg, limiter, cancel).await?;
            let (new_paths, orig_ids, ret): (Vec<String>, Vec<String>, _) = (rewritten.iter().map(|s| s.path.clone()).collect(), bot.iter().map(|s| s.id.clone()).collect(), retire_list(bot.iter()));
            match manifest_coord.try_update(|m| {
            if bot_idx >= m.levels.len() || !same_ids(&m.levels[bot_idx], &orig_ids) || m.min_pinned_lsn().is_some_and(|p| p < cur_eff_retained_ts) { return false; }
            m.levels[bot_idx] = rewritten; m.min_retained_gc_ts = m.min_retained_gc_ts.max(cur_eff_retained_ts); m.retired_objects.extend(ret); true
            }).await? { Some(u) => { on_manifest(u.clone()); latest_manifest = Some(u); }, None => for p in new_paths { let _ = store.delete(&p).await; }, } } } }
    Ok(latest_manifest) }
pub async fn compact_level_if_over_budget(store: &ObjectStoreClient, cache: &TieredCache, manifest_coord: &ManifestCoordinator, safe_gc_ts: Lsn, cfg: &StorageConfig, src_level: usize, budget_bytes: u64) -> DbResult<Option<Manifest>> {
    let limiter = CompactionIoLimiter::new(cfg.compaction_io_limit_bytes_per_sec);
    let cancel = || manifest_coord.is_fenced();
    compact_level_if_over_budget_with_limiter(store, cache, manifest_coord, safe_gc_ts, cfg, src_level, budget_bytes, &limiter, &cancel, &|_| {}).await }
#[allow(clippy::too_many_arguments)]
pub(crate) async fn compact_level_if_over_budget_with_limiter(store: &ObjectStoreClient, cache: &TieredCache, manifest_coord: &ManifestCoordinator, safe_gc_ts: Lsn, cfg: &StorageConfig, src_level: usize, budget_bytes: u64, limiter: &CompactionIoLimiter, cancel: &(dyn Fn() -> bool + Send + Sync), on_manifest: &(dyn Fn(Manifest) + Send + Sync)) -> DbResult<Option<Manifest>> {
    let (manifest, dst_level) = (manifest_coord.current().await, src_level + 1);
    if dst_level >= manifest.levels.len() || manifest.levels[src_level].is_empty() || manifest.levels[src_level].iter().map(|s| s.file_size).sum::<u64>() <= budget_bytes { return Ok(None); }
    let (drop_gc_ts, gc_watermark, eff_retained_ts, _) = gc_watermarks(&manifest, safe_gc_ts);
    let (pick_idx, picked) = manifest.levels[src_level].iter().enumerate().max_by_key(|(_, s)| s.file_size).map(|(i, s)| (i, s.clone())).unwrap();
    let dst_ssts = manifest.levels[dst_level].clone();
    let dst_disjoint = dst_ssts.windows(2).all(|w| w[0].max_user_key < w[1].min_user_key);
    let (left_dst, mid_dst, right_dst) = if !dst_ssts.is_empty() && dst_disjoint {
        let (lo, hi) = (dst_ssts.partition_point(|s| s.max_user_key < picked.min_user_key), dst_ssts.partition_point(|s| s.min_user_key <= picked.max_user_key));
        (dst_ssts[..lo].to_vec(), dst_ssts[lo..hi].to_vec(), dst_ssts[hi..].to_vec()) } else { (Vec::new(), dst_ssts.clone(), Vec::new()) };
    let range_min = std::iter::once(&picked.min_user_key).chain(mid_dst.iter().map(|s| &s.min_user_key)).min().unwrap();
    let range_max = std::iter::once(&picked.max_user_key).chain(mid_dst.iter().map(|s| &s.max_user_key)).max().unwrap();
    let is_bottommost = !level_has_overlap(manifest.levels.get(dst_level + 1..).unwrap_or(&[]), range_min, range_max);
    let mut sources = vec![CompSource::Single(Box::new(SstReader::open(store.clone(), cache.clone(), &picked, cfg.sst_small_whole_read_bytes).await?.into_cursor_all()))];
    push_sst_sources(&mut sources, store, cache, cfg.sst_small_whole_read_bytes, &mid_dst, dst_disjoint).await?;
    let level_num = (dst_level + 1) as u8;
    let compacted_dst = stream_merge_into_ssts(store, level_num, &format!("l{level_num}"), sources, &manifest.dropped_tenants, gc_watermark, drop_gc_ts, is_bottommost, cfg, limiter, cancel).await?;
    let new_paths: Vec<String> = compacted_dst.iter().map(|s| s.path.clone()).collect();
    let mut final_dst = left_dst; final_dst.extend(compacted_dst); final_dst.extend(right_dst);
    let (orig_src_ids, orig_dst_ids, newly_retired): (Vec<String>, Vec<String>, _) = (manifest.levels[src_level].iter().map(|s| s.id.clone()).collect(), dst_ssts.iter().map(|s| s.id.clone()).collect(), retire_list(std::iter::once(&picked).chain(&mid_dst)));
    let updated = manifest_coord.try_update(|m| {
        if dst_level >= m.levels.len() || !same_ids(&m.levels[src_level], &orig_src_ids) || !same_ids(&m.levels[dst_level], &orig_dst_ids) || m.min_pinned_lsn().is_some_and(|p| p < eff_retained_ts) { return false; }
        m.levels[src_level].remove(pick_idx); m.levels[dst_level] = final_dst; m.min_retained_gc_ts = m.min_retained_gc_ts.max(eff_retained_ts); m.retired_objects.extend(newly_retired); true
        }).await?;
    let Some(u) = updated else { for p in new_paths { let _ = store.delete(&p).await; } return Ok(None); };
    on_manifest(u.clone());
    Ok(Some(u)) }
pub async fn run_gc(store: &ObjectStoreClient, manifest_coord: &ManifestCoordinator, grace_secs: u64) -> DbResult<usize> {
    run_gc_with_cb(store, manifest_coord, grace_secs, &|_| {}).await }
pub async fn run_gc_with_cb(store: &ObjectStoreClient, manifest_coord: &ManifestCoordinator, grace_secs: u64, on_manifest: &(dyn Fn(Manifest) + Send + Sync)) -> DbResult<usize> {
    if manifest_coord.is_fenced() { return Err(DbError::WriterFenced); }
    let (mut manifest, backend, now) = (manifest_coord.current().await, manifest_coord.backend(), now_unix_secs());
    if backend.load_latest_manifest_after(manifest.manifest_id).await?.is_some_and(|m| m.writer_epoch > manifest.writer_epoch) {
        manifest_coord.mark_fenced();
        return Err(DbError::WriterFenced);
    }
    let is_old = |mtime: Option<u64>| mtime.map_or(grace_secs == 0, |t| now.saturating_sub(t) >= grace_secs);
    let (mut deleted, mut expired) = (0usize, BTreeSet::new()); for obj in &manifest.retired_objects {
        if now.saturating_sub(obj.retired_at_unix_secs) >= grace_secs && store.delete(&obj.path).await.is_ok() { expired.insert(obj.path.clone()); deleted += 1; }
        }
    if !expired.is_empty() {
        match manifest_coord.update(|m| m.retired_objects.retain(|o| !expired.contains(&o.path))).await {
            Ok(u) => { on_manifest(u.clone()); manifest = u; }
            Err(DbError::WriterFenced) => return Err(DbError::WriterFenced),
            Err(_) => {}
        }
    }
    if manifest_coord.is_fenced() { return Err(DbError::WriterFenced); }
    let mut pruned_wal_seq = 0u64;
    if manifest.last_flushed_wal_seq > 16 {
        let cutoff = manifest.last_flushed_wal_seq - 16;
        if let Ok(entries) = store.list_prefix_with_meta("wal/").await {
            let mut by_seq: BTreeMap<u64, Vec<(String, Option<u64>)>> = BTreeMap::new();
            for (p, mtime) in entries {
                if let Some((_, s)) = parse_any_wal_path(&p) && s <= cutoff {
                    by_seq.entry(s).or_default().push((p, mtime));
                }
            }
            let mut contig_cutoff = cutoff;
            for (&s, objs) in &by_seq {
                if !objs.iter().all(|(_, mtime)| is_old(*mtime)) {
                    contig_cutoff = s.saturating_sub(1);
                    break;
                }
            }
            if contig_cutoff > 0 {
                match backend.prune_wal_index_le(contig_cutoff, manifest.writer_epoch).await {
                    Ok(()) => {
                        pruned_wal_seq = contig_cutoff;
                        for (_, objs) in by_seq.range(..=contig_cutoff) {
                            for (p, _) in objs {
                                if store.delete(p).await.is_ok() { deleted += 1; }
                            }
                        }
                    }
                    Err(DbError::WriterFenced) => {
                        manifest_coord.mark_fenced();
                        return Err(DbError::WriterFenced);
                    }
                    Err(_) => {}
                }
            }
        }
    }
    let min_indexed_mid = manifest.manifest_id.saturating_sub(1000);
    if min_indexed_mid > 0
        && let Err(DbError::WriterFenced) = backend.prune_manifest_index_le(min_indexed_mid, manifest.writer_epoch).await
    {
        manifest_coord.mark_fenced();
        return Err(DbError::WriterFenced);
    }
    if backend.uses_epoch_paths() {
        if backend.load_latest_manifest_after(manifest.manifest_id).await.ok().flatten().is_some_and(|m| m.writer_epoch > manifest.writer_epoch) { return Ok(deleted); }
        let cur_epoch = manifest.writer_epoch;
        let tail_orphan_grace = grace_secs.max(60);
        let is_old_tail_orphan = |mtime: Option<u64>| mtime.is_some_and(|t| now.saturating_sub(t) >= tail_orphan_grace);
        if let (Ok(cw), Ok(entries)) = (backend.list_wal_refs_after(0).await, store.list_prefix_with_meta("wal/").await) {
            let min_indexed_wal = cw.first().map_or(pruned_wal_seq, |r| r.wal_seq.saturating_sub(1)).max(pruned_wal_seq);
            let max_indexed_wal = cw.last().map_or(manifest.last_flushed_wal_seq, |r| r.wal_seq).max(manifest.last_flushed_wal_seq);
            let canon: HashSet<String> = cw.into_iter().map(|r| r.object_path).collect();
            for (p, mtime) in entries {
                if let Some((ep, seq)) = parse_epoch_wal_path(&p)
                    && seq > min_indexed_wal
                    && !canon.contains(&p)
                    && ((ep < cur_epoch && is_old(mtime))
                        || (ep == cur_epoch && seq <= max_indexed_wal && is_old(mtime))
                        || (ep == cur_epoch && seq > max_indexed_wal && is_old_tail_orphan(mtime)))
                    && store.delete(&p).await.is_ok()
                {
                    deleted += 1;
                }
            }
        }
        if let (Ok(cm), Ok(entries)) = (backend.list_manifest_refs().await, store.list_prefix_with_meta("manifest/").await) && !cm.is_empty() {
            let eff_min_mid = cm.first().map_or(u64::MAX, |r| r.manifest_id.saturating_sub(1)).max(min_indexed_mid);
            let max_indexed_mid = cm.last().map_or(0, |r| r.manifest_id);
            let canon: HashSet<String> = cm.into_iter().map(|r| r.object_path).collect();
            for (p, mtime) in entries {
                if let Some((ep, id)) = parse_epoch_manifest_path(&p)
                    && id > eff_min_mid
                    && !canon.contains(&p)
                    && ((ep < cur_epoch && is_old(mtime))
                        || (ep == cur_epoch && id <= manifest.manifest_id.min(max_indexed_mid) && is_old(mtime))
                        || (ep == cur_epoch && id > manifest.manifest_id.min(max_indexed_mid) && is_old_tail_orphan(mtime)))
                    && store.delete(&p).await.is_ok()
                {
                    deleted += 1;
                }
            }
        }
    } Ok(deleted) }
