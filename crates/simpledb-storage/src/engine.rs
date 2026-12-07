use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::{self, StreamExt};
use parking_lot::{Mutex as SyncMutex, RwLock};
use simpledb_common::codec::{
    InternalKey, NS_CLUSTER_META, NS_TENANT, TENANT_NS_CATALOG, decode_mvcc_key, extract_tenant_id,
    tenant_key_bounds_stack,
};
use simpledb_common::config::StorageConfig;
use simpledb_common::{DbError, DbResult, Durability, Epoch, Lsn, TenantId, now_unix_ms};
use tokio::sync::{Mutex as AsyncMutex, Notify, broadcast, mpsc, oneshot, watch};

use crate::cache::{CacheMetricsSnapshot, TieredCache};
use crate::compaction::{compact_l0_to_l1, compact_l0_to_l1_opts, compact_level_if_over_budget, flush_memtable_to_l0, run_gc};
use crate::coord::{MetadataCommitBackend, WalEntryRef, build_metadata_backend};
use crate::manifest::{Manifest, ManifestCoordinator, SstMeta};
use crate::memtable::{EntryValue, MemCursor, MemTable};
use crate::sstable::{SstCursor, SstReader};
use crate::store::{ConditionalPutError, ObjectStoreClient, ObjectStoreMetricsSnapshot};
use crate::wal::{ReplicationEvent, TxnWalRecord, WalRingBuffer, WalSegment, WriteOp, epoch_wal_path, wal_path};

const INLINE_SSE_WAL_MAX_BYTES: usize = 256 * 1024;
type WatermarkFn = Arc<dyn Fn() -> Lsn + Send + Sync>;

#[derive(Debug, Clone, Default)]
pub struct StorageMetricsSnapshot {
    pub visible_lsn: Lsn, pub durable_lsn: Lsn, pub writer_epoch: Epoch, pub manifest_id: u64,
    pub active_memtable_bytes: usize, pub l0_sst_count: usize, pub l1_sst_count: usize, pub l2_plus_sst_count: usize,
    pub group_commit_batches: u64, pub group_commit_txns: u64, pub pushed_wal_applied: u64,
    pub object_store: ObjectStoreMetricsSnapshot, pub cache: CacheMetricsSnapshot,
}

#[async_trait]
pub trait StorageEngine: Send + Sync {
    fn visible_lsn(&self) -> Lsn;
    fn durable_lsn(&self) -> Lsn { self.visible_lsn() }
    fn writer_epoch(&self) -> Epoch;
    fn is_read_only(&self) -> bool;
    fn cluster_meta_epoch(&self) -> u64;
    fn cluster_meta_lsn(&self) -> Lsn { 0 }
    fn catalog_meta_epoch(&self) -> u64;
    fn catalog_meta_lsn(&self) -> Lsn;
    fn tenant_catalog_meta(&self, _tid: TenantId) -> (u64, Lsn) {
        (self.catalog_meta_epoch(), self.catalog_meta_lsn())
    }
    fn min_retained_gc_ts(&self) -> Lsn { 0 }
    fn set_snapshot_watermark(&self, _provider: WatermarkFn) {}
    async fn get_raw_with_ts(&self, user_key: &[u8], read_ts: Lsn) -> DbResult<Option<(Lsn, Bytes)>>;
    async fn get_latest_commit_ts(&self, user_key: &[u8], read_ts: Lsn) -> DbResult<Option<Lsn>>;
    async fn get_raw(&self, user_key: &[u8], read_ts: Lsn) -> DbResult<Option<Bytes>> { Ok(self.get_raw_with_ts(user_key, read_ts).await?.map(|(_, v)| v)) }
    async fn scan_raw(&self, start_key: &[u8], end_key: &[u8], read_ts: Lsn) -> DbResult<Vec<(Bytes, Bytes)>>;
    async fn scan_raw_limit(&self, start_key: &[u8], end_key: &[u8], read_ts: Lsn, limit: usize) -> DbResult<Vec<(Bytes, Bytes)>> {
        let mut out = self.scan_raw(start_key, end_key, read_ts).await?;
        out.truncate(limit);
        Ok(out)
    }
    async fn scan_changes_since(&self, start_key: &[u8], end_key: &[u8], after_lsn: Lsn, up_to_lsn: Lsn) -> DbResult<Vec<(Bytes, Option<Bytes>)>>;
    async fn wait_for_lsn(&self, min_lsn: Lsn, timeout: Duration) -> DbResult<Lsn>;
    fn metrics_snapshot(&self) -> StorageMetricsSnapshot;
    fn tenant_storage_bytes(&self, _tid: TenantId) -> u64 { 0 }
    async fn commit_batch(&self, _tid: TenantId, _ops: Vec<WriteOp>, _dur: Durability) -> DbResult<Lsn> { Err(DbError::ReadOnly) }
    async fn drop_tenant(&self, _tid: TenantId) -> DbResult<()> { Err(DbError::ReadOnly) }
    async fn pin_snapshot(&self, _name: String, _lsn: Lsn) -> DbResult<()> { Err(DbError::ReadOnly) }
    async fn unpin_snapshot(&self, _name: &str) -> DbResult<()> { Err(DbError::ReadOnly) }
    async fn flush_memtable(&self) -> DbResult<()> { Err(DbError::ReadOnly) }
    async fn compact_now(&self, _safe_gc_ts: Lsn) -> DbResult<()> { Err(DbError::ReadOnly) }
}

/// Zero-allocation stack-bounded tenant storage wrapper.
#[derive(Clone)]
pub struct TenantScopedStorage { engine: Arc<dyn StorageEngine>, tenant_id: TenantId, prefix: [u8; 9], end: [u8; 9], end_len: usize }

impl TenantScopedStorage {
    pub fn new(engine: Arc<dyn StorageEngine>, tenant_id: TenantId) -> Self {
        let (prefix, end, end_len) = tenant_key_bounds_stack(tenant_id);
        Self { engine, tenant_id, prefix, end, end_len }
    }
    pub fn tenant_id(&self) -> TenantId { self.tenant_id }
    #[inline]
    fn verify(&self, key: &[u8]) -> DbResult<()> {
        if key >= self.prefix.as_slice() && key < &self.end[..self.end_len] { Ok(()) }
        else { Err(DbError::Forbidden(format!("cross-tenant key access denied for tenant {}", self.tenant_id))) }
    }
    pub async fn get_with_ts(&self, k: &[u8], ts: Lsn) -> DbResult<Option<(Lsn, Bytes)>> { self.verify(k)?; self.engine.get_raw_with_ts(k, ts).await }
    pub async fn get_latest_commit_ts(&self, k: &[u8], ts: Lsn) -> DbResult<Option<Lsn>> { self.verify(k)?; self.engine.get_latest_commit_ts(k, ts).await }
    pub async fn get(&self, k: &[u8], ts: Lsn) -> DbResult<Option<Bytes>> { self.verify(k)?; self.engine.get_raw(k, ts).await }
    pub async fn scan(&self, s: &[u8], e: &[u8], ts: Lsn) -> DbResult<Vec<(Bytes, Bytes)>> {
        let (cs, ce) = (s.max(&self.prefix), e.min(&self.end[..self.end_len]));
        if cs >= ce { return Ok(Vec::new()); }
        self.engine.scan_raw(cs, ce, ts).await
    }
    pub async fn scan_limit(&self, s: &[u8], e: &[u8], ts: Lsn, limit: usize) -> DbResult<Vec<(Bytes, Bytes)>> {
        let (cs, ce) = (s.max(&self.prefix), e.min(&self.end[..self.end_len]));
        if cs >= ce || limit == 0 { return Ok(Vec::new()); }
        self.engine.scan_raw_limit(cs, ce, ts, limit).await
    }
    pub async fn commit_ops(&self, ops: Vec<WriteOp>, dur: Durability) -> DbResult<Lsn> {
        for op in &ops { self.verify(op.key())?; }
        self.engine.commit_batch(self.tenant_id, ops, dur).await
    }
}

struct LsmState { active: Arc<MemTable>, immutables: VecDeque<Arc<MemTable>>, manifest: Arc<Manifest> }

const TENANT_CAT_SHARDS: usize = 64;

struct LsmCore {
    cfg: StorageConfig, store: ObjectStoreClient, cache: TieredCache, state: RwLock<LsmState>,
    visible_lsn: AtomicU64, cluster_meta_epoch: AtomicU64, cluster_meta_lsn: AtomicU64,
    catalog_meta_epoch: AtomicU64, catalog_meta_lsn: AtomicU64,
    base_catalog_epoch: AtomicU64, base_catalog_lsn: AtomicU64,
    tenant_cat_shards: [RwLock<HashMap<TenantId, (u64, Lsn)>>; TENANT_CAT_SHARDS],
}

#[derive(Default)]
struct TouchedCatalogTenants {
    first: Option<TenantId>,
    extra: Vec<TenantId>,
}
impl TouchedCatalogTenants {
    #[inline]
    fn is_empty(&self) -> bool { self.first.is_none() }
    #[inline]
    fn record(&mut self, tid: TenantId) {
        match self.first {
            None => self.first = Some(tid),
            Some(f) if f == tid => {}
            Some(_) => if !self.extra.contains(&tid) { self.extra.push(tid); },
        }
    }
    #[inline]
    fn for_each(&self, mut f: impl FnMut(TenantId)) {
        if let Some(first) = self.first {
            f(first);
            for &t in &self.extra { f(t); }
        }
    }
}

enum ScanMergeSource {
    Mem(MemCursor),
    Sst(Box<SstCursor>),
}
impl ScanMergeSource {
    async fn next_internal(&mut self, skip_uk: Option<&[u8]>) -> DbResult<Option<(Bytes, EntryValue)>> {
        match self {
            Self::Mem(m) => Ok(m.next_internal(skip_uk)),
            Self::Sst(s) => s.next_internal(skip_uk).await,
        }
    }
}

#[inline]
fn is_dropped_at(dropped: &BTreeMap<TenantId, Lsn>, uk: &[u8], read_ts: Lsn) -> bool {
    !dropped.is_empty() && extract_tenant_id(uk).is_some_and(|t| dropped.get(&t).is_some_and(|&d| read_ts >= d))
}

fn apply_wal_ops(mem: &MemTable, seg: &WalSegment) -> (bool, TouchedCatalogTenants) {
    let (mut tc, mut tcat) = (false, TouchedCatalogTenants::default());
    let (mut single_tid, mut single_bytes, mut multi): (Option<TenantId>, u64, Option<HashMap<TenantId, u64>>) = (None, 0, None);
    for rec in &seg.records {
        for op in &rec.ops {
            let key = op.key();
            if key.first() == Some(&NS_CLUSTER_META) { tc = true; }
            else if key.first() == Some(&NS_TENANT) && key.len() > 10 && key[9] == TENANT_NS_CATALOG && !key[10..].starts_with(b"seq/") && !key[10..].starts_with(b"idem/")
                && let Some(ctid) = extract_tenant_id(key)
            {
                tcat.record(ctid);
            }
            let val = match op { WriteOp::Put { value, .. } => EntryValue::Put(value.clone()), WriteOp::Delete { .. } => EntryValue::Delete };
            if let Some((tid, b)) = crate::memtable::tenant_data_entry_bytes(key, &val) {
                if let Some(m) = multi.as_mut() { *m.entry(tid).or_insert(0) += b; }
                else if single_tid == Some(tid) { single_bytes += b; }
                else if let Some(prev) = single_tid { let mut m = HashMap::from([(prev, single_bytes)]); *m.entry(tid).or_insert(0) += b; multi = Some(m); }
                else { single_tid = Some(tid); single_bytes = b; }
            }
            mem.insert_raw(key, rec.commit_ts, val, seg.wal_seq);
        }
    }
    if let Some(m) = multi { mem.add_tenant_bytes_batch(m); }
    else if let Some(tid) = single_tid { mem.add_tenant_bytes_batch([(tid, single_bytes)]); }
    (tc, tcat)
}

impl LsmCore {
    fn new(cfg: StorageConfig, store: ObjectStoreClient, cache: TieredCache, active: Arc<MemTable>, manifest: Manifest, visible_lsn: Lsn) -> Self {
        Self {
            cfg, store, cache, state: RwLock::new(LsmState { active, immutables: VecDeque::new(), manifest: Arc::new(manifest) }),
            visible_lsn: AtomicU64::new(visible_lsn), cluster_meta_epoch: AtomicU64::new(1), cluster_meta_lsn: AtomicU64::new(visible_lsn),
            catalog_meta_epoch: AtomicU64::new(1), catalog_meta_lsn: AtomicU64::new(visible_lsn),
            base_catalog_epoch: AtomicU64::new(1), base_catalog_lsn: AtomicU64::new(visible_lsn),
            tenant_cat_shards: std::array::from_fn(|_| RwLock::new(HashMap::new())),
        }
    }

    #[inline]
    fn tenant_catalog_meta(&self, tid: TenantId) -> (u64, Lsn) {
        let base_ep = self.base_catalog_epoch.load(Ordering::Acquire);
        let base_lsn = self.base_catalog_lsn.load(Ordering::Acquire);
        if let Some(&(ep_delta, tlsn)) = self.tenant_cat_shards[(tid as usize) & (TENANT_CAT_SHARDS - 1)].read().get(&tid) {
            (base_ep.saturating_add(ep_delta), base_lsn.max(tlsn))
        } else {
            (base_ep, base_lsn)
        }
    }

    fn apply_wal_drops(&self, drops: &[(TenantId, Lsn)]) {
        if drops.is_empty() { return; }
        let mut g = self.state.write();
        let mut m = (*g.manifest).clone();
        for &(tid, dlsn) in drops {
            m.dropped_tenants.entry(tid).and_modify(|cur| *cur = (*cur).min(dlsn)).or_insert(dlsn);
        }
        g.manifest = Arc::new(m);
    }

    /// MUST be called ONLY AFTER `visible_lsn` has already advanced to `>= max_ts`
    /// so concurrent readers observing the bumped epoch are guaranteed to read at `>= max_ts`.
    fn bump_meta_epochs(&self, touched_cluster: bool, touched_catalog: &TouchedCatalogTenants, bump_all_catalogs: bool, max_ts: Lsn) {
        if touched_cluster {
            self.cluster_meta_lsn.fetch_max(max_ts, Ordering::AcqRel);
            self.cluster_meta_epoch.fetch_add(1, Ordering::Release);
        }
        if bump_all_catalogs {
            self.base_catalog_lsn.fetch_max(max_ts, Ordering::AcqRel);
            self.base_catalog_epoch.fetch_add(1, Ordering::Release);
        }
        if bump_all_catalogs || !touched_catalog.is_empty() {
            touched_catalog.for_each(|tid| {
                let mut sh = self.tenant_cat_shards[(tid as usize) & (TENANT_CAT_SHARDS - 1)].write();
                let entry = sh.entry(tid).or_insert((0, 0));
                entry.1 = entry.1.max(max_ts);
                entry.0 = entry.0.saturating_add(1);
            });
            self.catalog_meta_lsn.fetch_max(max_ts, Ordering::AcqRel);
            self.catalog_meta_epoch.fetch_add(1, Ordering::Release);
        }
    }

    async fn read_entry(&self, uk: &[u8], read_ts: Lsn) -> DbResult<Option<(Lsn, EntryValue)>> {
        let (active, imms, manifest) = {
            let g = self.state.read();
            // P1-14 / INV-NEW-03: Only hide dropped tenant keys at `read_ts >= drop_lsn`!
            if is_dropped_at(&g.manifest.dropped_tenants, uk, read_ts) { return Ok(None); }
            let imms = if g.immutables.is_empty() { Vec::new() } else { g.immutables.iter().cloned().collect() };
            (g.active.clone(), imms, g.manifest.clone())
        };
        if let Some(hit) = active.get_visible(uk, read_ts) { return Ok(Some(hit)); }
        for imm in imms.iter().rev() { if let Some(hit) = imm.get_visible(uk, read_ts) { return Ok(Some(hit)); } }
        let mut best: Option<(Lsn, EntryValue)> = None;
        for sst in manifest.l0_ssts.iter().rev() {
            if uk < sst.min_user_key.as_ref() || uk > sst.max_user_key.as_ref() || sst.min_ts > read_ts { continue; }
            let r = SstReader::open(self.store.clone(), self.cache.clone(), sst, self.cfg.sst_small_whole_read_bytes).await?;
            if let Some((ts, val)) = r.get_latest_visible(uk, read_ts).await? && best.as_ref().is_none_or(|(b, _)| ts > *b) { best = Some((ts, val)); }
        }
        if best.is_some() { return Ok(best); }
        for level in &manifest.levels {
            let pos = level.partition_point(|s| s.max_user_key.as_ref() < uk);
            if let Some(sst) = level.get(pos) && uk >= sst.min_user_key.as_ref() && uk <= sst.max_user_key.as_ref() && sst.min_ts <= read_ts {
                let r = SstReader::open(self.store.clone(), self.cache.clone(), sst, self.cfg.sst_small_whole_read_bytes).await?;
                if let Some(hit) = r.get_latest_visible(uk, read_ts).await? { return Ok(Some(hit)); }
            }
        }
        Ok(None)
    }

    async fn read_point(&self, uk: &[u8], read_ts: Lsn) -> DbResult<Option<(Lsn, Bytes)>> {
        Ok(match self.read_entry(uk, read_ts).await? { Some((ts, EntryValue::Put(b))) => Some((ts, b)), _ => None })
    }

    async fn scan_core(&self, start: &[u8], end: &[u8], after_lsn: Option<Lsn>, read_ts: Lsn, limit: Option<usize>, puts_only: bool) -> DbResult<Vec<(Bytes, EntryValue)>> {
        if start >= end || limit == Some(0) || after_lsn.is_some_and(|a| a >= read_ts) { return Ok(Vec::new()); }
        let (active, imms, manifest) = {
            let g = self.state.read();
            (g.active.clone(), g.immutables.iter().cloned().collect::<Vec<_>>(), g.manifest.clone())
        };
        let ssts: Vec<SstMeta> = manifest.l0_ssts.iter().chain(manifest.levels.iter().flatten())
            .filter(|s| s.min_ts <= read_ts && after_lsn.is_none_or(|a| s.max_ts > a) && s.max_user_key.as_ref() >= start && s.min_user_key.as_ref() < end)
            .cloned().collect();
        let dropped = &manifest.dropped_tenants;

        // 100x LIMIT pushdown fast paths: single MemTable or single SST with early stop!
        if imms.is_empty() && ssts.is_empty() {
            return Ok(active.scan_range_filtered(start, end, read_ts, limit, puts_only, |uk, ts| after_lsn.is_some_and(|a| ts <= a) || is_dropped_at(dropped, uk, read_ts))
                .into_iter().map(|(uk, _, val)| (uk, val)).collect());
        }
        if active.is_empty() && imms.is_empty() && ssts.len() == 1 {
            let r = SstReader::open(self.store.clone(), self.cache.clone(), &ssts[0], self.cfg.sst_small_whole_read_bytes).await?;
            return Ok(r.scan_range_limit(start, end, read_ts, limit, puts_only, |uk, ts| after_lsn.is_some_and(|a| ts <= a) || is_dropped_at(dropped, uk, read_ts)).await?
                .into_iter().map(|(uk, _, val)| (uk, val)).collect());
        }

        // P0-2: Block-streaming K-Way Merge across active/immutable MemTables + overlapping SSTables
        // with true O(LIMIT) early stop (never materializes whole SSTables into RAM!).
        let mut sources: Vec<ScanMergeSource> = Vec::with_capacity(1 + imms.len() + ssts.len());
        if !active.is_empty() {
            sources.push(ScanMergeSource::Mem(active.cursor_range(start, end)));
        }
        for imm in imms.into_iter().rev() {
            if !imm.is_empty() {
                sources.push(ScanMergeSource::Mem(imm.cursor_range(start, end)));
            }
        }
        if ssts.len() == 1 {
            let reader = SstReader::open(self.store.clone(), self.cache.clone(), &ssts[0], self.cfg.sst_small_whole_read_bytes).await?;
            sources.push(ScanMergeSource::Sst(Box::new(reader.into_cursor_range(start, end))));
        } else if !ssts.is_empty() {
            let max_w = self.cfg.sst_small_whole_read_bytes;
            let readers = futures::future::try_join_all(ssts.iter().map(|sst| {
                SstReader::open(self.store.clone(), self.cache.clone(), sst, max_w)
            })).await?;
            for reader in readers {
                sources.push(ScanMergeSource::Sst(Box::new(reader.into_cursor_range(start, end))));
            }
        }

        let mut heap: BinaryHeap<Reverse<(InternalKey, usize)>> = BinaryHeap::with_capacity(sources.len());
        let mut pending_vals: Vec<Option<EntryValue>> = vec![None; sources.len()];
        for (idx, src) in sources.iter_mut().enumerate() {
            if let Some((ikey, val)) = src.next_internal(None).await? {
                pending_vals[idx] = Some(val);
                heap.push(Reverse((InternalKey::from_raw(ikey), idx)));
            }
        }

        let mut out: Vec<(Bytes, EntryValue)> = Vec::with_capacity(limit.unwrap_or(0).min(1024));
        let mut emitted_uk: Option<Bytes> = None;
        while let Some(Reverse((InternalKey(ikey), src_idx))) = heap.pop() {
            let val = pending_vals[src_idx].take().expect("pending scan value");
            let (uk, ts) = decode_mvcc_key(&ikey)?;
            let already_resolved = emitted_uk.as_deref() == Some(uk);
            if already_resolved {
                if let Some((nk, nv)) = sources[src_idx].next_internal(Some(uk)).await? {
                    pending_vals[src_idx] = Some(nv);
                    heap.push(Reverse((InternalKey::from_raw(nk), src_idx)));
                }
                continue;
            }
            if ts > read_ts {
                if let Some((nk, nv)) = sources[src_idx].next_internal(None).await? {
                    pending_vals[src_idx] = Some(nv);
                    heap.push(Reverse((InternalKey::from_raw(nk), src_idx)));
                }
                continue;
            }
            // First version with `ts <= read_ts` is guaranteed to be the latest visible version of `uk`!
            let resolved_uk = ikey.slice(..uk.len());
            if let Some((nk, nv)) = sources[src_idx].next_internal(Some(&resolved_uk)).await? {
                pending_vals[src_idx] = Some(nv);
                heap.push(Reverse((InternalKey::from_raw(nk), src_idx)));
            }
            emitted_uk = Some(resolved_uk.clone());
            if after_lsn.is_some_and(|a| ts <= a) || is_dropped_at(dropped, &resolved_uk, read_ts) {
                continue;
            }
            if puts_only && matches!(val, EntryValue::Delete) {
                continue;
            }
            out.push((resolved_uk, val));
            if limit.is_some_and(|l| out.len() >= l) {
                break;
            }
        }
        Ok(out)
    }

    async fn scan_range_limit(&self, start: &[u8], end: &[u8], read_ts: Lsn, limit: Option<usize>) -> DbResult<Vec<(Bytes, Bytes)>> {
        Ok(self.scan_core(start, end, None, read_ts, limit, true).await?.into_iter().filter_map(|(k, v)| match v { EntryValue::Put(b) => Some((k, b)), EntryValue::Delete => None }).collect())
    }

    async fn scan_changes_since(&self, start: &[u8], end: &[u8], after_lsn: Lsn, up_to_lsn: Lsn) -> DbResult<Vec<(Bytes, Option<Bytes>)>> {
        Ok(self.scan_core(start, end, Some(after_lsn), up_to_lsn, None, false).await?.into_iter().map(|(k, v)| match v { EntryValue::Put(b) => (k, Some(b)), EntryValue::Delete => (k, None) }).collect())
    }

    fn base_metrics(&self, durable_lsn: Lsn, writer_epoch: Epoch, batches: u64, txns: u64, pushed: u64) -> StorageMetricsSnapshot {
        let g = self.state.read();
        let l2_plus_sst_count = g.manifest.levels.iter().skip(1).map(Vec::len).sum();
        StorageMetricsSnapshot {
            visible_lsn: self.visible_lsn.load(Ordering::Relaxed), durable_lsn, writer_epoch, manifest_id: g.manifest.manifest_id,
            active_memtable_bytes: g.active.approx_size(), l0_sst_count: g.manifest.l0_ssts.len(),
            l1_sst_count: g.manifest.levels.first().map_or(0, Vec::len), l2_plus_sst_count, group_commit_batches: batches,
            group_commit_txns: txns, pushed_wal_applied: pushed, object_store: self.store.metrics(), cache: self.cache.metrics(),
        }
    }

    fn tenant_storage_bytes(&self, tid: TenantId) -> u64 {
        let g = self.state.read();
        if g.manifest.dropped_tenants.contains_key(&tid) { return 0; }
        let mut total = g.active.tenant_bytes(tid);
        for imm in &g.immutables { total = total.saturating_add(imm.tenant_bytes(tid)); }
        for sst in g.manifest.l0_ssts.iter().chain(g.manifest.levels.iter().flatten()) {
            if let Some(&b) = sst.tenant_bytes.get(&tid) { total = total.saturating_add(b); }
        }
        total
    }
}

async fn replay_wals_after(store: &ObjectStoreClient, meta: &dyn MetadataCommitBackend, active: &MemTable, after_seq: u64, max_epoch: Option<Epoch>, allow_gap_retry: bool) -> DbResult<(u64, Lsn, u64, bool, Vec<(TenantId, Lsn)>)> {
    let refs = meta.list_wal_refs_after(after_seq).await?;
    let mut expected = after_seq + 1;
    let mut contig = Vec::with_capacity(refs.len());
    let mut hit_gap = false;
    for wref in refs {
        if max_epoch.is_some_and(|ep| wref.writer_epoch > ep) { return Err(DbError::WriterFenced); }
        if wref.wal_seq <= after_seq { continue; }
        if wref.wal_seq != expected {
            if allow_gap_retry { hit_gap = true; break; }
            return Err(DbError::Corruption(format!("WAL sequence gap during recovery: expected {expected}, found {}", wref.wal_seq)));
        }
        expected += 1;
        contig.push(wref);
    }
    let fetched: Vec<(WalEntryRef, Option<Bytes>)> = stream::iter(contig)
        .map(|w| { let s = store.clone(); async move { let r = s.get(&w.object_path).await?; Ok::<_, DbError>((w, r)) } })
        .buffered(16).collect::<Vec<_>>().await.into_iter().collect::<DbResult<Vec<_>>>()?;
    let (mut max_seq, mut max_ts, mut max_ms, mut drops) = (after_seq, 0, 0u64, Vec::new());
    for (wref, raw_opt) in fetched {
        let Some(raw) = raw_opt else {
            if allow_gap_retry { hit_gap = true; break; }
            return Err(DbError::Corruption(format!("missing WAL object during recovery: {}", wref.object_path)));
        };
        let seg = WalSegment::decode(&raw)?;
        if max_epoch.is_some_and(|ep| seg.writer_epoch > ep) { return Err(DbError::WriterFenced); }
        apply_wal_ops(active, &seg);
        drops.extend_from_slice(&seg.dropped_tenants);
        max_seq = max_seq.max(wref.wal_seq); max_ts = max_ts.max(seg.max_ts); max_ms = max_ms.max(seg.commit_unix_ms);
    }
    Ok((max_seq, max_ts, max_ms, hit_gap, drops))
}

fn wal_object_path_for(meta: &dyn MetadataCommitBackend, writer_epoch: Epoch, seq: u64) -> String {
    if meta.uses_epoch_paths() { epoch_wal_path(writer_epoch, seq) } else { wal_path(seq) }
}

struct CommitRequest { tenant_id: TenantId, ops: Vec<WriteOp>, approx_bytes: usize, durability: Durability, resp_tx: oneshot::Sender<DbResult<Lsn>> }
enum CommitItem { Req(CommitRequest), Drain(oneshot::Sender<()>), DropTenant { tid: TenantId, resp_tx: oneshot::Sender<DbResult<()>> } }
enum PersistJob {
    Wal { wref: WalEntryRef, seg: Option<Box<WalSegment>>, encoded: Option<Bytes>, manifest_id: u64, ack: Option<oneshot::Sender<Result<(), ConditionalPutError>>> },
    Drain(oneshot::Sender<()>),
}

struct PrimaryInner {
    core: LsmCore, manifest_coord: Arc<ManifestCoordinator>, meta_backend: Arc<dyn MetadataCommitBackend>,
    writer_epoch: Epoch, fenced: Arc<AtomicBool>, apply_lock: SyncMutex<()>, flush_lock: AsyncMutex<()>, compaction_lock: AsyncMutex<()>,
    flush_notify: Notify, durable_wal_seq: AtomicU64, durable_lsn: AtomicU64, durable_notify: Notify, wal_ring: WalRingBuffer, repl_tx: broadcast::Sender<ReplicationEvent>,
    group_commit_batches: AtomicU64, group_commit_txns: AtomicU64, shutdown: AtomicBool, watermark_fn: RwLock<Option<WatermarkFn>>,
}

impl PrimaryInner {
    fn install_manifest(&self, u: Manifest) -> u64 {
        let mut g = self.core.state.write();
        if u.manifest_id > g.manifest.manifest_id {
            let mid = u.manifest_id;
            g.manifest = Arc::new(u);
            mid
        } else { g.manifest.manifest_id }
    }
    fn emit_manifest_event(&self, manifest_id: u64) {
        if self.repl_tx.receiver_count() > 0 {
            let _ = self.repl_tx.send(ReplicationEvent { wal_seq: 0, commit_lsn: self.core.visible_lsn.load(Ordering::Acquire), manifest_id, writer_epoch: self.writer_epoch, inline_wal_bytes: None });
        }
    }
    fn publish_durable_wal(&self, wal_seq: u64, commit_lsn: Lsn, manifest_id: u64, encoded: Bytes) {
        self.durable_wal_seq.fetch_max(wal_seq, Ordering::AcqRel);
        self.durable_lsn.fetch_max(commit_lsn, Ordering::AcqRel);
        self.durable_notify.notify_waiters();
        self.wal_ring.push(wal_seq, encoded.clone());
        if self.repl_tx.receiver_count() > 0 {
            let _ = self.repl_tx.send(ReplicationEvent { wal_seq, commit_lsn, manifest_id, writer_epoch: self.writer_epoch, inline_wal_bytes: (encoded.len() <= INLINE_SSE_WAL_MAX_BYTES).then_some(encoded) });
        }
    }
    fn effective_gc_ts(&self, hint: Lsn) -> Lsn {
        let vis = self.core.visible_lsn.load(Ordering::Acquire);
        hint.min(vis).min(self.watermark_fn.read().as_ref().map_or(vis, |f| f()))
    }

    async fn wait_wal_durable(&self, req_seq: u64) -> DbResult<()> {
        while self.durable_wal_seq.load(Ordering::Acquire) < req_seq {
            if self.fenced.load(Ordering::Acquire) { return Err(DbError::WriterFenced); }
            let fut = self.durable_notify.notified();
            tokio::pin!(fut);
            fut.as_mut().enable();
            if self.durable_wal_seq.load(Ordering::Acquire) >= req_seq { break; }
            if self.fenced.load(Ordering::Acquire) { return Err(DbError::WriterFenced); }
            fut.await;
        }
        Ok(())
    }

    async fn drain_immutables_fifo(&self, trigger_compaction: bool) -> DbResult<()> {
        let _guard = self.flush_lock.lock().await;
        loop {
            let Some(imm) = self.core.state.read().immutables.front().cloned() else { break; };
            self.wait_wal_durable(imm.max_wal_seq()).await?;
            match flush_memtable_to_l0(&self.core.store, &self.manifest_coord, &imm, &self.core.cfg).await {
                Ok(opt_m) => {
                    let (mid, l0_len) = {
                        let mut g = self.core.state.write();
                        if let Some(pos) = g.immutables.iter().position(|m| Arc::ptr_eq(m, &imm)) { g.immutables.remove(pos); }
                        if let Some(nm) = opt_m {
                            let res = (Some(nm.manifest_id), nm.l0_ssts.len());
                            if nm.manifest_id > g.manifest.manifest_id { g.manifest = Arc::new(nm); }
                            res
                        } else { (None, 0) }
                    };
                    if let Some(id) = mid {
                        self.emit_manifest_event(id);
                        if trigger_compaction && l0_len >= self.core.cfg.l0_compaction_trigger {
                            let _cg = self.compaction_lock.lock().await;
                            let safe = self.effective_gc_ts(self.core.visible_lsn.load(Ordering::Acquire));
                            if let Ok(Some(cm)) = compact_l0_to_l1(&self.core.store, &self.core.cache, &self.manifest_coord, safe, &self.core.cfg).await {
                                let cid = self.install_manifest(cm); self.emit_manifest_event(cid);
                            }
                        }
                    }
                }
                Err(DbError::WriterFenced) => { self.fenced.store(true, Ordering::Release); self.durable_notify.notify_waiters(); return Err(DbError::WriterFenced); }
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }
}

pub struct PrimaryStorage { inner: Arc<PrimaryInner>, commit_tx: mpsc::UnboundedSender<CommitItem> }

impl PrimaryStorage {
    pub async fn open(cfg: StorageConfig) -> DbResult<Arc<Self>> { Self::open_with_lease_context(cfg, 0, None).await }
    pub async fn open_with_lease_term(cfg: StorageConfig, lease_term: u64) -> DbResult<Arc<Self>> { Self::open_with_lease_context(cfg, lease_term, None).await }
    pub async fn open_with_lease_context(cfg: StorageConfig, lease_term: u64, ha_lease_id: Option<i64>) -> DbResult<Arc<Self>> {
        let store = ObjectStoreClient::new(&cfg.object_store)?;
        let meta = build_metadata_backend(&cfg.coordinator, store.clone()).await?;
        Self::open_with_backends(cfg, store, meta, lease_term, ha_lease_id).await
    }

    pub async fn open_with_backends(cfg: StorageConfig, store: ObjectStoreClient, meta: Arc<dyn MetadataCommitBackend>, lease_term: u64, ha_lease_id: Option<i64>) -> DbResult<Arc<Self>> {
        let (cache, fenced) = (TieredCache::new(cfg.block_cache_bytes, cfg.local_disk_cache_dir.clone()), Arc::new(AtomicBool::new(false)));
        let manifest_coord = Arc::new(ManifestCoordinator::open_with_backend(meta.clone(), fenced.clone(), lease_term, ha_lease_id).await?);
        let mut manifest = manifest_coord.current().await;
        let (writer_epoch, active) = (manifest.writer_epoch, Arc::new(MemTable::new()));
        let (mut max_wal_seq, replay_ts, mut max_commit_ms, _, mut replayed_drops) = replay_wals_after(&store, &*meta, &active, manifest.last_flushed_wal_seq, Some(writer_epoch), false).await
            .inspect_err(|e| { if matches!(e, DbError::WriterFenced) { fenced.store(true, Ordering::Release); } })?;
        let mut max_ts = manifest.last_flushed_ts.max(replay_ts);

        loop {
            let fseq = max_wal_seq + 1;
            max_commit_ms = max_commit_ms.max(now_unix_ms());
            let fence_seg = WalSegment::fence_marker_at(writer_epoch, fseq, max_ts, max_commit_ms);
            let wref = WalEntryRef { wal_seq: fseq, writer_epoch, max_ts, commit_unix_ms: max_commit_ms, object_path: wal_object_path_for(&*meta, writer_epoch, fseq), is_fence_marker: true, content_digest: None };
            match meta.commit_wal_segment(&wref, fence_seg.encode()?, writer_epoch).await {
                Ok(()) => { max_wal_seq = fseq; break; }
                Err(ConditionalPutError::AlreadyExists) => match meta.get_wal_ref(fseq).await? {
                    Some(existing) => {
                        if existing.writer_epoch > writer_epoch { fenced.store(true, Ordering::Release); return Err(DbError::WriterFenced); }
                        if let Some(raw) = store.get(&existing.object_path).await? {
                            let seg = WalSegment::decode(&raw)?;
                            if seg.writer_epoch > writer_epoch { fenced.store(true, Ordering::Release); return Err(DbError::WriterFenced); }
                            apply_wal_ops(&active, &seg);
                            replayed_drops.extend_from_slice(&seg.dropped_tenants);
                            max_ts = max_ts.max(seg.max_ts); max_commit_ms = max_commit_ms.max(seg.commit_unix_ms);
                        }
                        max_wal_seq = fseq;
                    }
                    None => { fenced.store(true, Ordering::Release); return Err(DbError::WriterFenced); }
                },
                Err(ConditionalPutError::Other(e)) => return Err(e),
            }
        }
        if replayed_drops.iter().any(|(tid, dlsn)| manifest.dropped_tenants.get(tid).is_none_or(|cur| *cur > *dlsn)) {
            manifest = manifest_coord.update(|m| {
                for &(tid, dlsn) in &replayed_drops {
                    m.dropped_tenants.entry(tid).and_modify(|cur| *cur = (*cur).min(dlsn)).or_insert(dlsn);
                }
            }).await?;
        }

        let ((commit_tx, commit_rx), (repl_tx, _), wal_ring_bytes) = (mpsc::unbounded_channel(), broadcast::channel(1024), cfg.wal_ring_buffer_bytes);
        let inner = Arc::new(PrimaryInner {
            core: LsmCore::new(cfg, store, cache, active, manifest, max_ts), manifest_coord, meta_backend: meta, writer_epoch, fenced,
            apply_lock: SyncMutex::new(()), flush_lock: AsyncMutex::new(()), compaction_lock: AsyncMutex::new(()), flush_notify: Notify::new(),
            durable_wal_seq: AtomicU64::new(max_wal_seq), durable_lsn: AtomicU64::new(max_ts), durable_notify: Notify::new(),
            wal_ring: WalRingBuffer::new(wal_ring_bytes), repl_tx, group_commit_batches: AtomicU64::new(0),
            group_commit_txns: AtomicU64::new(0), shutdown: AtomicBool::new(false), watermark_fn: RwLock::new(None),
        });
        tokio::spawn(run_group_commit_loop(inner.clone(), max_wal_seq, max_commit_ms, commit_rx));
        tokio::spawn(run_background_flush_compaction(inner.clone()));
        Ok(Arc::new(Self { inner, commit_tx }))
    }

    pub fn subscribe_replication(&self) -> broadcast::Receiver<ReplicationEvent> { self.inner.repl_tx.subscribe() }
    pub fn get_wal_from_ring(&self, wal_seq: u64) -> Option<Bytes> { self.inner.wal_ring.get(wal_seq) }
    pub fn is_fenced(&self) -> bool { self.inner.fenced.load(Ordering::Acquire) }
    pub fn mark_fenced(&self) {
        self.inner.fenced.store(true, Ordering::Release);
        self.inner.durable_notify.notify_waiters();
    }

    /// Compact `manifest.levels[src_level_idx]` (0 = L1, 1 = L2, 2 = L3) into `levels[src_level_idx + 1]`
    /// whenever total bytes in `src_level_idx` exceed `budget_bytes`.
    pub async fn compact_level_with_budget(&self, src_level_idx: usize, budget_bytes: u64, safe_gc_ts: Lsn) -> DbResult<bool> {
        let _cg = self.inner.compaction_lock.lock().await;
        if let Some(u) = compact_level_if_over_budget(
            &self.inner.core.store,
            &self.inner.core.cache,
            &self.inner.manifest_coord,
            self.inner.effective_gc_ts(safe_gc_ts),
            &self.inner.core.cfg,
            src_level_idx,
            budget_bytes,
        ).await? {
            let mid = self.inner.install_manifest(u);
            self.inner.emit_manifest_event(mid);
            return Ok(true);
        }
        Ok(false)
    }

    /// P1-13 / INV-NEW-02: Drain all pending Async WAL commits through the persister BEFORE flushing MemTable.
    pub async fn graceful_shutdown(&self) -> DbResult<()> {
        let (done_tx, done_rx) = oneshot::channel();
        if self.commit_tx.send(CommitItem::Drain(done_tx)).is_ok() { let _ = done_rx.await; }
        self.inner.shutdown.store(true, Ordering::Release);
        self.inner.flush_notify.notify_one();
        let _ = self.flush_memtable().await;
        Ok(())
    }
}

fn try_add_to_batch(req: CommitRequest, batch: &mut Vec<CommitRequest>, batch_bytes: &mut usize, tenant_bytes: &mut HashMap<TenantId, usize>, deferred: &mut VecDeque<CommitRequest>, cap: usize) -> bool {
    let tb = tenant_bytes.get(&req.tenant_id).copied().unwrap_or(0);
    if tb > 0 && tb + req.approx_bytes > cap { deferred.push_back(req); return false; }
    *batch_bytes += req.approx_bytes;
    *tenant_bytes.entry(req.tenant_id).or_insert(0) += req.approx_bytes;
    batch.push(req);
    true
}

fn apply_memtable_only(inner: &PrimaryInner, seg: &WalSegment, cur_ts: Lsn) -> (bool, u64) {
    let (should_freeze, manifest_id, tc, tcat) = {
        let _alock = inner.apply_lock.lock();
        let (active, mid) = { let g = inner.core.state.read(); (g.active.clone(), g.manifest.manifest_id) };
        let (tc, tcat) = apply_wal_ops(&active, seg);
        let freeze = active.approx_size() >= inner.core.cfg.memtable_size_bytes && {
            let mut g = inner.core.state.write();
            if Arc::ptr_eq(&g.active, &active) && g.active.approx_size() >= inner.core.cfg.memtable_size_bytes {
                let frozen = std::mem::replace(&mut g.active, Arc::new(MemTable::new()));
                g.immutables.push_back(frozen); true
            } else { false }
        };
        (freeze, mid, tc, tcat)
    };
    inner.core.visible_lsn.store(cur_ts, Ordering::Release);
    inner.core.bump_meta_epochs(tc, &tcat, false, seg.max_ts);
    inner.group_commit_batches.fetch_add(1, Ordering::Relaxed);
    inner.group_commit_txns.fetch_add(seg.records.len() as u64, Ordering::Relaxed);
    (should_freeze, manifest_id)
}

async fn run_group_commit_loop(inner: Arc<PrimaryInner>, mut wal_seq: u64, mut last_commit_ms: u64, mut rx: mpsc::UnboundedReceiver<CommitItem>) {
    let (mut deferred, mut pending_drains, cfg) = (VecDeque::new(), Vec::new(), &inner.core.cfg);
    let flush_window = Duration::from_millis(cfg.group_commit_interval_ms.max(1));
    const TARGET_BATCH_TXNS: usize = 256;

    let (persist_tx, mut persist_rx) = mpsc::channel::<PersistJob>(4096);
    let p_inner = inner.clone();
    let persist_handle = tokio::spawn(async move {
        while let Some(job) = persist_rx.recv().await {
            match job {
                PersistJob::Drain(done) => { let _ = done.send(()); }
                PersistJob::Wal { wref, seg, encoded, manifest_id, ack } => {
                    let data = match encoded {
                        Some(b) => Ok(b),
                        None => seg.as_ref().unwrap().encode().map_err(ConditionalPutError::Other),
                    };
                    let res = match data {
                        Err(e) => Err(e),
                        Ok(bytes) => {
                            let mut r = Err(ConditionalPutError::AlreadyExists);
                            for attempt in 0..5u32 {
                                if p_inner.fenced.load(Ordering::Acquire) { r = Err(ConditionalPutError::AlreadyExists); break; }
                                match p_inner.meta_backend.commit_wal_segment(&wref, bytes.clone(), p_inner.writer_epoch).await {
                                    Ok(()) => { r = Ok(bytes); break; }
                                    Err(ConditionalPutError::AlreadyExists) => { p_inner.fenced.store(true, Ordering::Release); r = Err(ConditionalPutError::AlreadyExists); break; }
                                    Err(ConditionalPutError::Other(e)) => { r = Err(ConditionalPutError::Other(e)); if attempt < 4 { tokio::time::sleep(Duration::from_millis(10u64 << attempt)).await; } }
                                }
                            }
                            r
                        }
                    };
                    // P0-6 / INV-NEW-01: For Async WALs, push to wal_ring & SSE ONLY AFTER durable persist succeeds!
                    if ack.is_none() {
                        match res {
                            Ok(bytes) => p_inner.publish_durable_wal(wref.wal_seq, wref.max_ts, manifest_id, bytes),
                            Err(_) => {
                                tracing::error!(wal_seq = wref.wal_seq, "async WAL persist failed; fencing primary");
                                p_inner.fenced.store(true, Ordering::Release);
                                p_inner.durable_notify.notify_waiters();
                            }
                        }
                    } else if let Some(tx) = ack {
                        if res.is_err() { p_inner.durable_notify.notify_waiters(); }
                        let _ = tx.send(res.map(|_| ()));
                    }
                }
            }
        }
    });

    let mut pending_drops: Vec<(TenantId, oneshot::Sender<DbResult<()>>)> = Vec::new();
    loop {
        if deferred.is_empty() && !pending_drains.is_empty() {
            for d in pending_drains.drain(..) { let _ = persist_tx.send(PersistJob::Drain(d)).await; }
        }
        if deferred.is_empty() && !pending_drops.is_empty() {
            for (tid, resp_tx) in pending_drops.drain(..) {
                let res: DbResult<()> = async {
                    // 1. Drain all prior in-flight Async WALs before assigning drop_lsn or mutating Manifest.
                    let (dtx, drx) = oneshot::channel();
                    persist_tx.send(PersistJob::Drain(dtx)).await.map_err(|_| DbError::Internal("wal persister closed".into()))?;
                    let _ = drx.await;
                    if inner.fenced.load(Ordering::Acquire) { return Err(DbError::WriterFenced); }

                    // 2. Persist drop WAL FIRST (carrying `dropped_tenants`) so failed WAL writes never leave a phantom manifest drop.
                    let drop_lsn = inner.core.visible_lsn.load(Ordering::Acquire).saturating_add(1);
                    wal_seq += 1;
                    last_commit_ms = last_commit_ms.max(now_unix_ms());
                    let seg = WalSegment {
                        writer_epoch: inner.writer_epoch, wal_seq, min_ts: drop_lsn, max_ts: drop_lsn,
                        commit_unix_ms: last_commit_ms, is_fence_marker: false,
                        records: vec![TxnWalRecord { commit_ts: drop_lsn, tenant_id: 0, ops: Vec::new() }],
                        dropped_tenants: vec![(tid, drop_lsn)],
                    };
                    let encoded = seg.encode()?;
                    let wref = WalEntryRef { wal_seq, writer_epoch: inner.writer_epoch, max_ts: drop_lsn, commit_unix_ms: last_commit_ms, object_path: wal_object_path_for(&*inner.meta_backend, inner.writer_epoch, wal_seq), is_fence_marker: false, content_digest: None };
                    let (ack_tx, ack_rx) = oneshot::channel();
                    persist_tx.send(PersistJob::Wal { wref, seg: None, encoded: Some(encoded.clone()), manifest_id: 0, ack: Some(ack_tx) }).await.map_err(|_| DbError::Internal("wal persister closed".into()))?;
                    match ack_rx.await {
                        Ok(Ok(())) => {}
                        Ok(Err(ConditionalPutError::AlreadyExists)) => return Err(DbError::WriterFenced),
                        Ok(Err(ConditionalPutError::Other(e))) => {
                            if !matches!(inner.meta_backend.get_wal_ref(wal_seq).await, Ok(None)) {
                                inner.fenced.store(true, Ordering::Release);
                                inner.durable_notify.notify_waiters();
                            } else { wal_seq -= 1; }
                            return Err(e);
                        }
                        Err(_) => return Err(DbError::Internal("wal persister dropped".into())),
                    }

                    // 3. Commit durable Manifest update, then advance visible_lsn BEFORE bumping meta epochs.
                    let updated = inner.manifest_coord.update(|m| { m.dropped_tenants.entry(tid).or_insert(drop_lsn); }).await?;
                    let mid = inner.install_manifest(updated);
                    let mut drop_cat = TouchedCatalogTenants::default();
                    drop_cat.record(tid);
                    inner.core.visible_lsn.store(drop_lsn, Ordering::Release);
                    inner.core.bump_meta_epochs(true, &drop_cat, false, drop_lsn);
                    inner.emit_manifest_event(mid);
                    inner.publish_durable_wal(wal_seq, drop_lsn, mid, encoded);
                    Ok(())
                }.await;
                let _ = resp_tx.send(res);
            }
        }
        let first = if let Some(d) = deferred.pop_front() { d }
        else {
            match rx.try_recv() {
                Ok(CommitItem::Req(r)) => r,
                Ok(CommitItem::Drain(d)) => { pending_drains.push(d); continue; }
                Ok(CommitItem::DropTenant { tid, resp_tx }) => { pending_drops.push((tid, resp_tx)); continue; }
                Err(_) => match rx.recv().await {
                    Some(CommitItem::Req(r)) => r,
                    Some(CommitItem::Drain(d)) => { pending_drains.push(d); continue; }
                    Some(CommitItem::DropTenant { tid, resp_tx }) => { pending_drops.push((tid, resp_tx)); continue; }
                    None => break,
                },
            }
        };
        let (mut batch, mut batch_bytes, mut tenant_bytes) = (Vec::with_capacity(32), 0usize, HashMap::new());
        try_add_to_batch(first, &mut batch, &mut batch_bytes, &mut tenant_bytes, &mut deferred, cfg.group_commit_tenant_max_bytes);
        while batch.len() < TARGET_BATCH_TXNS && batch_bytes < cfg.group_commit_max_bytes {
            let req = if let Some(d) = deferred.pop_front() { d }
            else {
                match rx.try_recv() {
                    Ok(CommitItem::Req(r)) => r,
                    Ok(CommitItem::Drain(d)) => { pending_drains.push(d); break; }
                    Ok(CommitItem::DropTenant { tid, resp_tx }) => { pending_drops.push((tid, resp_tx)); break; }
                    Err(_) => break,
                }
            };
            if !try_add_to_batch(req, &mut batch, &mut batch_bytes, &mut tenant_bytes, &mut deferred, cfg.group_commit_tenant_max_bytes) { break; }
        }
        let pure_async = batch.iter().all(|r| r.durability == Durability::Async);
        if !pure_async && deferred.is_empty() && pending_drains.is_empty() && pending_drops.is_empty() && batch.len() < TARGET_BATCH_TXNS && batch_bytes < cfg.group_commit_max_bytes {
            let max_c = flush_window.min(Duration::from_micros(1200));
            let (deadline, linger) = (tokio::time::Instant::now() + max_c, Duration::from_micros(180).min(max_c));
            while batch.len() < TARGET_BATCH_TXNS && batch_bytes < cfg.group_commit_max_bytes {
                let now = tokio::time::Instant::now();
                if now >= deadline { break; }
                match tokio::time::timeout((deadline - now).min(linger), rx.recv()).await {
                    Ok(Some(CommitItem::Req(req))) => {
                        if !try_add_to_batch(req, &mut batch, &mut batch_bytes, &mut tenant_bytes, &mut deferred, cfg.group_commit_tenant_max_bytes) { break; }
                        while batch.len() < TARGET_BATCH_TXNS && batch_bytes < cfg.group_commit_max_bytes {
                            match rx.try_recv() {
                                Ok(CommitItem::Req(m)) => if !try_add_to_batch(m, &mut batch, &mut batch_bytes, &mut tenant_bytes, &mut deferred, cfg.group_commit_tenant_max_bytes) { break; },
                                Ok(CommitItem::Drain(d)) => { pending_drains.push(d); break; }
                                Ok(CommitItem::DropTenant { tid, resp_tx }) => { pending_drops.push((tid, resp_tx)); break; }
                                Err(_) => break,
                            }
                        }
                        if !deferred.is_empty() || !pending_drains.is_empty() || !pending_drops.is_empty() { break; }
                    }
                    Ok(Some(CommitItem::Drain(d))) => { pending_drains.push(d); break; }
                    Ok(Some(CommitItem::DropTenant { tid, resp_tx })) => { pending_drops.push((tid, resp_tx)); break; }
                    _ => break,
                }
            }
        }
        if inner.fenced.load(Ordering::Acquire) { for r in batch { let _ = r.resp_tx.send(Err(DbError::WriterFenced)); } continue; }

        wal_seq += 1;
        last_commit_ms = last_commit_ms.max(now_unix_ms());
        let base_ts = inner.core.visible_lsn.load(Ordering::Acquire);
        let (mut cur_ts, mut records, mut sync_w, mut async_w) = (base_ts, Vec::with_capacity(batch.len()), Vec::new(), Vec::new());
        for req in batch {
            cur_ts += 1;
            records.push(TxnWalRecord { commit_ts: cur_ts, tenant_id: req.tenant_id, ops: req.ops });
            if req.durability == Durability::Async { async_w.push((req.resp_tx, cur_ts)); } else { sync_w.push((req.resp_tx, cur_ts)); }
        }
        let seg = WalSegment { writer_epoch: inner.writer_epoch, wal_seq, min_ts: base_ts + 1, max_ts: cur_ts, commit_unix_ms: last_commit_ms, is_fence_marker: false, records, dropped_tenants: Vec::new() };
        let wref = WalEntryRef { wal_seq, writer_epoch: inner.writer_epoch, max_ts: cur_ts, commit_unix_ms: last_commit_ms, object_path: wal_object_path_for(&*inner.meta_backend, inner.writer_epoch, wal_seq), is_fence_marker: false, content_digest: None };

        if sync_w.is_empty() {
            // 100x Async fast path: apply to MemTable & reply immediately; offload bincode+LZ4+CRC32+S3+SSE to persister!
            let (freeze, mid) = apply_memtable_only(&inner, &seg, cur_ts);
            let _ = persist_tx.send(PersistJob::Wal { wref, seg: Some(Box::new(seg)), encoded: None, manifest_id: mid, ack: None }).await;
            if freeze { inner.flush_notify.notify_one(); }
            for (tx, ts) in async_w { let _ = tx.send(Ok(ts)); }
            continue;
        }
        let encoded = match seg.encode() { Ok(b) => b, Err(e) => { wal_seq -= 1; for (tx, _) in sync_w.into_iter().chain(async_w) { let _ = tx.send(Err(e.clone())); } continue; } };
        let (ack_tx, ack_rx) = oneshot::channel();
        if persist_tx.send(PersistJob::Wal { wref, seg: None, encoded: Some(encoded.clone()), manifest_id: 0, ack: Some(ack_tx) }).await.is_err() {
            for (tx, _) in sync_w.into_iter().chain(async_w) { let _ = tx.send(Err(DbError::Internal("wal persister closed".into()))); }
            continue;
        }
        match ack_rx.await {
            Ok(Ok(())) => {
                let (freeze, mid) = apply_memtable_only(&inner, &seg, cur_ts);
                inner.publish_durable_wal(wal_seq, cur_ts, mid, encoded);
                if freeze { inner.flush_notify.notify_one(); }
                for (tx, ts) in sync_w.into_iter().chain(async_w) { let _ = tx.send(Ok(ts)); }
            }
            Ok(Err(ConditionalPutError::AlreadyExists)) => for (tx, _) in sync_w.into_iter().chain(async_w) { let _ = tx.send(Err(DbError::WriterFenced)); },
            Ok(Err(ConditionalPutError::Other(e))) => {
                // Ambiguous WAL commit error: only reuse `wal_seq` if backend confirms it was NOT committed.
                if !matches!(inner.meta_backend.get_wal_ref(wal_seq).await, Ok(None)) {
                    inner.fenced.store(true, Ordering::Release);
                    inner.durable_notify.notify_waiters();
                } else { wal_seq -= 1; }
                for (tx, _) in sync_w.into_iter().chain(async_w) { let _ = tx.send(Err(e.clone())); }
            }
            Err(_) => for (tx, _) in sync_w.into_iter().chain(async_w) { let _ = tx.send(Err(DbError::Internal("wal persister dropped".into()))); },
        }
    }
    for (_, resp_tx) in pending_drops { let _ = resp_tx.send(Err(DbError::Storage("group commit sequencer closed".into()))); }
    for d in pending_drains { let _ = persist_tx.send(PersistJob::Drain(d)).await; }
    drop(persist_tx);
    let _ = persist_handle.await;
}

async fn run_background_flush_compaction(inner: Arc<PrimaryInner>) {
    let mut gc_tick = tokio::time::interval_at(tokio::time::Instant::now() + Duration::from_secs(30), Duration::from_secs(30));
    while !inner.shutdown.load(Ordering::Acquire) && !inner.fenced.load(Ordering::Acquire) {
        tokio::select! {
            _ = inner.flush_notify.notified() => {}
            _ = gc_tick.tick() => { let _ = run_gc(&inner.core.store, &inner.manifest_coord, inner.core.cfg.gc_grace_period_secs).await; }
        }
        if let Err(e) = inner.drain_immutables_fifo(true).await && !matches!(e, DbError::WriterFenced) { tracing::error!("memtable flush failed: {e}"); }
    }
}

#[async_trait]
impl StorageEngine for PrimaryStorage {
    fn visible_lsn(&self) -> Lsn { self.inner.core.visible_lsn.load(Ordering::Acquire) }
    fn durable_lsn(&self) -> Lsn { self.inner.durable_lsn.load(Ordering::Acquire) }
    fn writer_epoch(&self) -> Epoch { self.inner.writer_epoch }
    fn is_read_only(&self) -> bool { false }
    fn cluster_meta_epoch(&self) -> u64 { self.inner.core.cluster_meta_epoch.load(Ordering::Acquire) }
    fn cluster_meta_lsn(&self) -> Lsn { self.inner.core.cluster_meta_lsn.load(Ordering::Acquire) }
    fn catalog_meta_epoch(&self) -> u64 { self.inner.core.catalog_meta_epoch.load(Ordering::Acquire) }
    fn catalog_meta_lsn(&self) -> Lsn { self.inner.core.catalog_meta_lsn.load(Ordering::Acquire) }
    fn tenant_catalog_meta(&self, tid: TenantId) -> (u64, Lsn) { self.inner.core.tenant_catalog_meta(tid) }
    fn min_retained_gc_ts(&self) -> Lsn { self.inner.core.state.read().manifest.min_retained_gc_ts }
    fn set_snapshot_watermark(&self, p: WatermarkFn) { *self.inner.watermark_fn.write() = Some(p); }
    async fn get_raw_with_ts(&self, k: &[u8], ts: Lsn) -> DbResult<Option<(Lsn, Bytes)>> {
        if self.inner.fenced.load(Ordering::Acquire) { return Err(DbError::WriterFenced); }
        self.inner.core.read_point(k, ts).await
    }
    async fn get_latest_commit_ts(&self, k: &[u8], ts: Lsn) -> DbResult<Option<Lsn>> {
        if self.inner.fenced.load(Ordering::Acquire) { return Err(DbError::WriterFenced); }
        Ok(self.inner.core.read_entry(k, ts).await?.map(|(t, _)| t))
    }
    async fn scan_raw(&self, s: &[u8], e: &[u8], ts: Lsn) -> DbResult<Vec<(Bytes, Bytes)>> {
        if self.inner.fenced.load(Ordering::Acquire) { return Err(DbError::WriterFenced); }
        self.inner.core.scan_range_limit(s, e, ts, None).await
    }
    async fn scan_raw_limit(&self, s: &[u8], e: &[u8], ts: Lsn, limit: usize) -> DbResult<Vec<(Bytes, Bytes)>> {
        if self.inner.fenced.load(Ordering::Acquire) { return Err(DbError::WriterFenced); }
        self.inner.core.scan_range_limit(s, e, ts, Some(limit)).await
    }
    async fn scan_changes_since(&self, s: &[u8], e: &[u8], a: Lsn, u: Lsn) -> DbResult<Vec<(Bytes, Option<Bytes>)>> {
        if self.inner.fenced.load(Ordering::Acquire) { return Err(DbError::WriterFenced); }
        self.inner.core.scan_changes_since(s, e, a, u).await
    }
    async fn wait_for_lsn(&self, min_lsn: Lsn, _t: Duration) -> DbResult<Lsn> {
        if self.inner.fenced.load(Ordering::Acquire) { return Err(DbError::WriterFenced); }
        let cur = self.visible_lsn();
        if min_lsn > cur { return Err(DbError::ReplicaStale { local_lsn: cur, required_lsn: min_lsn }); }
        Ok(cur)
    }

    async fn commit_batch(&self, tenant_id: TenantId, ops: Vec<WriteOp>, durability: Durability) -> DbResult<Lsn> {
        if self.inner.fenced.load(Ordering::Acquire) { return Err(DbError::WriterFenced); }
        let (l0, imm) = { let g = self.inner.core.state.read(); (g.manifest.l0_ssts.len(), g.immutables.len()) };
        if l0 >= self.inner.core.cfg.l0_stop_trigger || imm >= self.inner.core.cfg.max_imm_memtables * 2 {
            return Err(DbError::ServerBusy(format!("write backpressure active (l0={l0}, imm={imm})")));
        }
        if l0 >= self.inner.core.cfg.l0_slowdown_trigger { tokio::time::sleep(Duration::from_millis(5)).await; }
        let (approx_bytes, (resp_tx, resp_rx)) = (ops.iter().map(WriteOp::approx_bytes).sum::<usize>().max(1), oneshot::channel());
        self.commit_tx.send(CommitItem::Req(CommitRequest { tenant_id, ops, approx_bytes, durability, resp_tx })).map_err(|_| DbError::Storage("group commit sequencer closed".into()))?;
        resp_rx.await.map_err(|_| DbError::Storage("group commit waiter dropped".into()))?
    }

    async fn drop_tenant(&self, tid: TenantId) -> DbResult<()> {
        if self.inner.fenced.load(Ordering::Acquire) { return Err(DbError::WriterFenced); }
        let (resp_tx, resp_rx) = oneshot::channel();
        self.commit_tx.send(CommitItem::DropTenant { tid, resp_tx }).map_err(|_| DbError::Storage("group commit sequencer closed".into()))?;
        resp_rx.await.map_err(|_| DbError::Storage("group commit waiter dropped".into()))?
    }

    async fn pin_snapshot(&self, name: String, lsn: Lsn) -> DbResult<()> {
        let u = self.inner.manifest_coord.update(|m| { m.pinned_snapshots.insert(name, lsn); }).await?;
        self.inner.install_manifest(u);
        Ok(())
    }
    async fn unpin_snapshot(&self, name: &str) -> DbResult<()> {
        let u = self.inner.manifest_coord.update(|m| { m.pinned_snapshots.remove(name); }).await?;
        self.inner.install_manifest(u);
        Ok(())
    }
    async fn flush_memtable(&self) -> DbResult<()> {
        let (done_tx, done_rx) = oneshot::channel();
        if self.commit_tx.send(CommitItem::Drain(done_tx)).is_ok() { let _ = done_rx.await; }
        {
            let _alock = self.inner.apply_lock.lock();
            let mut g = self.inner.core.state.write();
            if !g.active.is_empty() { let f = std::mem::replace(&mut g.active, Arc::new(MemTable::new())); g.immutables.push_back(f); }
        }
        self.inner.drain_immutables_fifo(false).await
    }
    async fn compact_now(&self, safe_gc_ts: Lsn) -> DbResult<()> {
        self.flush_memtable().await?;
        {
            let _cg = self.inner.compaction_lock.lock().await;
            if let Some(u) = compact_l0_to_l1_opts(&self.inner.core.store, &self.inner.core.cache, &self.inner.manifest_coord, self.inner.effective_gc_ts(safe_gc_ts), &self.inner.core.cfg, true).await? {
                let mid = self.inner.install_manifest(u); self.inner.emit_manifest_event(mid);
            }
        }
        let _ = run_gc(&self.inner.core.store, &self.inner.manifest_coord, self.inner.core.cfg.gc_grace_period_secs).await;
        Ok(())
    }
    fn metrics_snapshot(&self) -> StorageMetricsSnapshot {
        self.inner.core.base_metrics(self.durable_lsn(), self.inner.writer_epoch, self.inner.group_commit_batches.load(Ordering::Relaxed), self.inner.group_commit_txns.load(Ordering::Relaxed), 0)
    }
    fn tenant_storage_bytes(&self, tid: TenantId) -> u64 { self.inner.core.tenant_storage_bytes(tid) }
}

pub struct ReplicaStorage {
    core: LsmCore, meta_backend: Arc<dyn MetadataCommitBackend>, last_wal_seq: AtomicU64, writer_epoch: AtomicU64,
    lsn_notify: Notify, sync_lock: AsyncMutex<()>, pushed_wal_applied: AtomicU64, shutdown_tx: watch::Sender<bool>,
}
impl Drop for ReplicaStorage { fn drop(&mut self) { let _ = self.shutdown_tx.send(true); } }

impl ReplicaStorage {
    pub async fn open(cfg: StorageConfig) -> DbResult<Arc<Self>> {
        let store = ObjectStoreClient::new(&cfg.object_store)?;
        let meta = build_metadata_backend(&cfg.coordinator, store.clone()).await?;
        Self::open_with_backends(cfg, store, meta).await
    }

    pub async fn open_with_backends(cfg: StorageConfig, store: ObjectStoreClient, meta: Arc<dyn MetadataCommitBackend>) -> DbResult<Arc<Self>> {
        let cache = TieredCache::new(cfg.block_cache_bytes, cfg.local_disk_cache_dir.clone());
        let (mut manifest, mut active, mut last_wal_seq, mut replay_ts) = (Manifest::empty_replica(), Arc::new(MemTable::new()), 0u64, 0u64);
        for attempt in 0..3 {
            manifest = meta.load_latest_manifest().await?.unwrap_or_else(Manifest::empty_replica);
            active = Arc::new(MemTable::new());
            let (seq, ts, _, hit_gap, drops) = replay_wals_after(&store, &*meta, &active, manifest.last_flushed_wal_seq, None, attempt < 2).await?;
            for (tid, dlsn) in drops {
                manifest.dropped_tenants.entry(tid).and_modify(|cur| *cur = (*cur).min(dlsn)).or_insert(dlsn);
            }
            last_wal_seq = seq; replay_ts = ts;
            if !hit_gap { break; }
        }
        let (visible_lsn, writer_epoch, poll_ms) = (manifest.last_flushed_ts.max(replay_ts), manifest.writer_epoch, cfg.replica_poll_interval_ms.max(10));
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let mut watch_rx = meta.watch_metadata_notify(shutdown_rx.clone()).await.ok().flatten();
        let replica = Arc::new(Self {
            core: LsmCore::new(cfg, store, cache, active, manifest, visible_lsn), meta_backend: meta,
            last_wal_seq: AtomicU64::new(last_wal_seq), writer_epoch: AtomicU64::new(writer_epoch),
            lsn_notify: Notify::new(), sync_lock: AsyncMutex::new(()), pushed_wal_applied: AtomicU64::new(0), shutdown_tx,
        });
        let bg = Arc::downgrade(&replica);
        tokio::spawn(async move {
            let mut t = tokio::time::interval(Duration::from_millis(poll_ms));
            loop {
                tokio::select! {
                    res = shutdown_rx.changed() => { if res.is_err() || *shutdown_rx.borrow() { break; } }
                    _ = async { if let Some(rx) = watch_rx.as_mut() { rx.recv().await } else { std::future::pending::<Option<()>>().await } } => {
                        let Some(r) = bg.upgrade() else { break; }; let _ = r.sync_once().await;
                    }
                    _ = t.tick() => { let Some(r) = bg.upgrade() else { break; }; let _ = r.sync_once().await; }
                }
            }
        });
        Ok(replica)
    }

    fn apply_replica_seg(&self, seg: &WalSegment) -> Lsn {
        let active = self.core.state.read().active.clone();
        let (tc, mut tcat) = apply_wal_ops(&active, seg);
        let has_drops = !seg.dropped_tenants.is_empty();
        if has_drops {
            for &(dtid, _) in &seg.dropped_tenants { tcat.record(dtid); }
            self.core.apply_wal_drops(&seg.dropped_tenants);
        }
        self.last_wal_seq.store(seg.wal_seq, Ordering::Release);
        self.writer_epoch.fetch_max(seg.writer_epoch, Ordering::AcqRel);
        let vis = self.core.visible_lsn.fetch_max(seg.max_ts, Ordering::AcqRel).max(seg.max_ts);
        self.core.bump_meta_epochs(tc || has_drops, &tcat, false, seg.max_ts);
        vis
    }

    async fn pull_newer_manifest(&self) -> DbResult<bool> {
        let cur_mid = self.core.state.read().manifest.manifest_id;
        let Some(mut m) = self.meta_backend.load_latest_manifest_after(cur_mid).await? else { return Ok(false); };
        let (ep, fseq, fts, cur_seq) = (m.writer_epoch, m.last_flushed_wal_seq, m.last_flushed_ts, self.last_wal_seq.load(Ordering::Acquire));
        let jumped_wals = fseq > cur_seq;
        {
            let mut g = self.core.state.write();
            for (&tid, &dlsn) in &g.manifest.dropped_tenants {
                m.dropped_tenants.entry(tid).and_modify(|cur| *cur = (*cur).min(dlsn)).or_insert(dlsn);
            }
            g.manifest = Arc::new(m);
            if fseq >= cur_seq { g.active = Arc::new(MemTable::new()); self.last_wal_seq.store(fseq, Ordering::Release); }
            else if fts > 0 { g.active = Arc::new(g.active.retain_gt_copy(fts)); }
        }
        self.writer_epoch.fetch_max(ep, Ordering::AcqRel);
        let vis = self.core.visible_lsn.fetch_max(fts, Ordering::AcqRel).max(fts);
        if jumped_wals {
            self.core.bump_meta_epochs(true, &TouchedCatalogTenants::default(), true, vis);
        }
        Ok(true)
    }

    /// P0-6 / INV-NEW-01: Reject stale-epoch pushed WALs before mutating replica state!
    pub async fn apply_pushed_wal(&self, raw_wal_bytes: Bytes) -> DbResult<Lsn> {
        let seg = WalSegment::decode(&raw_wal_bytes)?;
        let _guard = self.sync_lock.lock().await;
        if seg.writer_epoch < self.writer_epoch.load(Ordering::Acquire) { return Ok(self.visible_lsn()); }
        let cur_seq = self.last_wal_seq.load(Ordering::Acquire);
        if seg.wal_seq <= cur_seq { return Ok(self.visible_lsn()); }
        if seg.wal_seq > cur_seq + 1 { drop(_guard); return self.sync_once().await; }
        let new_lsn = self.apply_replica_seg(&seg);
        self.pushed_wal_applied.fetch_add(1, Ordering::Relaxed);
        self.lsn_notify.notify_waiters();
        Ok(new_lsn)
    }

    /// P0-5 / INV-NEW-01: Enforce strict `wal_seq == cur_seq + 1` continuity; re-pull manifest on gap, never skip!
    pub async fn sync_once(&self) -> DbResult<Lsn> {
        let _guard = self.sync_lock.lock().await;
        let (mut manifest_changed, mut advanced) = (false, false);
        for attempt in 0..2 {
            manifest_changed |= self.pull_newer_manifest().await?;
            let mut cur_seq = self.last_wal_seq.load(Ordering::Acquire);
            if self.meta_backend.uses_epoch_paths() {
                let refs = self.meta_backend.list_wal_refs_after(cur_seq).await?;
                let mut contig = Vec::new();
                let mut expected = cur_seq + 1;
                let mut hit_gap = false;
                for wref in refs {
                    if wref.wal_seq <= cur_seq { continue; }
                    if wref.wal_seq != expected { hit_gap = true; break; }
                    expected += 1;
                    contig.push(wref);
                }
                if contig.is_empty() && hit_gap && attempt == 0 { continue; }
                let fetched: Vec<Option<Bytes>> = stream::iter(contig)
                    .map(|w| { let s = self.core.store.clone(); async move { s.get(&w.object_path).await } })
                    .buffered(16).collect::<Vec<_>>().await.into_iter().collect::<DbResult<Vec<_>>>()?;
                for raw_opt in fetched {
                    let Some(raw) = raw_opt else { break; };
                    let seg = WalSegment::decode(&raw)?;
                    self.apply_replica_seg(&seg);
                    advanced = true;
                }
                break;
            } else {
                while let Some(raw) = self.core.store.get(&wal_path(cur_seq + 1)).await? {
                    let seg = WalSegment::decode(&raw)?;
                    cur_seq = seg.wal_seq;
                    self.apply_replica_seg(&seg);
                    advanced = true;
                }
                break;
            }
        }
        if advanced || manifest_changed { self.lsn_notify.notify_waiters(); }
        Ok(self.visible_lsn())
    }
}

#[async_trait]
impl StorageEngine for ReplicaStorage {
    fn visible_lsn(&self) -> Lsn { self.core.visible_lsn.load(Ordering::Acquire) }
    fn writer_epoch(&self) -> Epoch { self.writer_epoch.load(Ordering::Acquire) }
    fn is_read_only(&self) -> bool { true }
    fn cluster_meta_epoch(&self) -> u64 { self.core.cluster_meta_epoch.load(Ordering::Acquire) }
    fn cluster_meta_lsn(&self) -> Lsn { self.core.cluster_meta_lsn.load(Ordering::Acquire) }
    fn catalog_meta_epoch(&self) -> u64 { self.core.catalog_meta_epoch.load(Ordering::Acquire) }
    fn catalog_meta_lsn(&self) -> Lsn { self.core.catalog_meta_lsn.load(Ordering::Acquire) }
    fn tenant_catalog_meta(&self, tid: TenantId) -> (u64, Lsn) { self.core.tenant_catalog_meta(tid) }
    fn min_retained_gc_ts(&self) -> Lsn { self.core.state.read().manifest.min_retained_gc_ts }
    async fn get_raw_with_ts(&self, k: &[u8], ts: Lsn) -> DbResult<Option<(Lsn, Bytes)>> {
        match self.core.read_point(k, ts).await { Err(DbError::Storage(_)) => { let _ = self.sync_once().await; self.core.read_point(k, ts).await } other => other }
    }
    async fn get_latest_commit_ts(&self, k: &[u8], ts: Lsn) -> DbResult<Option<Lsn>> { Ok(self.core.read_entry(k, ts).await?.map(|(t, _)| t)) }
    async fn scan_raw(&self, s: &[u8], e: &[u8], ts: Lsn) -> DbResult<Vec<(Bytes, Bytes)>> {
        match self.core.scan_range_limit(s, e, ts, None).await { Err(DbError::Storage(_)) => { let _ = self.sync_once().await; self.core.scan_range_limit(s, e, ts, None).await } other => other }
    }
    async fn scan_raw_limit(&self, s: &[u8], e: &[u8], ts: Lsn, limit: usize) -> DbResult<Vec<(Bytes, Bytes)>> {
        match self.core.scan_range_limit(s, e, ts, Some(limit)).await { Err(DbError::Storage(_)) => { let _ = self.sync_once().await; self.core.scan_range_limit(s, e, ts, Some(limit)).await } other => other }
    }
    async fn scan_changes_since(&self, s: &[u8], e: &[u8], a: Lsn, u: Lsn) -> DbResult<Vec<(Bytes, Option<Bytes>)>> { self.core.scan_changes_since(s, e, a, u).await }
    async fn wait_for_lsn(&self, min_lsn: Lsn, timeout: Duration) -> DbResult<Lsn> {
        if self.visible_lsn() >= min_lsn { return Ok(self.visible_lsn()); }
        if self.sync_once().await? >= min_lsn { return Ok(self.visible_lsn()); }
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let cur = self.visible_lsn();
            if cur >= min_lsn { return Ok(cur); }
            let now = tokio::time::Instant::now();
            if now >= deadline { return Err(DbError::ReplicaStale { local_lsn: cur, required_lsn: min_lsn }); }
            let _ = tokio::time::timeout((deadline - now).min(Duration::from_millis(15)), self.lsn_notify.notified()).await;
            if self.visible_lsn() < min_lsn { let _ = self.sync_once().await; }
        }
    }
    fn metrics_snapshot(&self) -> StorageMetricsSnapshot {
        self.core.base_metrics(self.visible_lsn(), self.writer_epoch.load(Ordering::Relaxed), 0, 0, self.pushed_wal_applied.load(Ordering::Relaxed))
    }
    fn tenant_storage_bytes(&self, tid: TenantId) -> u64 { self.core.tenant_storage_bytes(tid) }
}
