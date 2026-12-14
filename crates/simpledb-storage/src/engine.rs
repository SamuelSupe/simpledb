mod lease_fence;
mod wal_persist;
use crate::cache::{CacheMetricsSnapshot, TieredCache};
use crate::commit_queue::{CommitPermit, CommitQueue, WalCommitMetrics};
use crate::compaction::{
    CompactionCtx, CompactionIoLimiter, WalGc, compact_l0_to_l1_with_ctx,
    compact_level_if_over_budget_with_ctx, flush_memtable_cached, run_gc_cycle, write_built_sst,
};
use crate::coord::{MetadataCommitBackend, WalEntryRef, build_metadata_backend, read_wal};
use crate::manifest::{Manifest, ManifestCoordinator, SstMeta};
use crate::memtable::{EntryValue, MemRevCursor, MemTable};
use crate::mvcc_lock::CellLockTable;
use crate::split::{SplitSnapshotDescriptor, build_clip_meta};
use crate::sstable::{
    ConcatSstCursor, MergeSource, PointLookup, SstBuilder, SstReader, SstRevCursor,
    is_level_disjoint, open_sst_readers,
};
use crate::store::{ConditionalPutError, ObjectStoreClient, ObjectStoreMetricsSnapshot};
use crate::wal::{
    ReplicationEvent, TxnWalRecord, WalRingBuffer, WalSegment, WriteOp, WriteOpStream,
    epoch_wal_path, wal_path,
};
use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::{self, StreamExt};
use parking_lot::{Mutex as SyncMutex, RwLock};
use simpledb_common::codec::{
    InternalKey, NS_CLUSTER_META, NS_TENANT, TENANT_NS_CATALOG, decode_mvcc_key, encode_mvcc_key,
    encode_mvcc_lock_table_prefix, extract_tenant_id, is_mvcc_lock_key, prefix_end,
    tenant_key_bounds_stack,
};
use simpledb_common::config::StorageConfig;
use simpledb_common::{DbError, DbResult, Durability, Epoch, Lsn, TenantId, now_unix_ms};
use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex as AsyncMutex, Notify, broadcast, mpsc, oneshot, watch};
const INLINE_SSE_WAL_MAX_BYTES: usize = 256 * 1024;
const TENANT_CAT_SHARDS: usize = 64;
type ReadSnapshot = (Arc<MemTable>, Vec<Arc<MemTable>>, Arc<Manifest>);
type OverlappingSsts = (Vec<SstMeta>, Vec<(Vec<SstMeta>, bool)>, usize);
type WatermarkFn = Arc<dyn Fn() -> Lsn + Send + Sync>;
pub type ElrReleaseFn = Box<dyn FnOnce() + Send>;
#[derive(Debug, Clone, Default)]
pub struct ScanPage {
    pub entries: Vec<(Bytes, Bytes)>,
    pub has_more: bool,
}
#[derive(Debug, Clone, Default)]
pub struct StorageMetricsSnapshot {
    pub visible_lsn: Lsn,
    pub durable_lsn: Lsn,
    pub writer_epoch: Epoch,
    pub manifest_id: u64,
    pub active_memtable_bytes: usize,
    pub l0_sst_count: usize,
    pub l1_sst_count: usize,
    pub l2_plus_sst_count: usize,
    pub group_commit_batches: u64,
    pub group_commit_txns: u64,
    pub pushed_wal_applied: u64,
    pub readable_lsn: Lsn,
    pub wal_commit: WalCommitMetrics,
    pub object_store: ObjectStoreMetricsSnapshot,
    pub cache: CacheMetricsSnapshot,
}
#[async_trait]
pub trait StorageEngine: Send + Sync {
    fn visible_lsn(&self) -> Lsn;
    fn durable_lsn(&self) -> Lsn {
        self.visible_lsn()
    }
    fn readable_lsn(&self) -> Option<Lsn> {
        None
    }
    fn check_readable_snapshot(&self) -> DbResult<()> {
        Ok(())
    }
    fn writer_epoch(&self) -> Epoch;
    fn is_read_only(&self) -> bool;
    fn cluster_meta_epoch(&self) -> u64;
    fn cluster_meta_lsn(&self) -> Lsn {
        0
    }
    fn catalog_meta_epoch(&self) -> u64;
    fn catalog_meta_lsn(&self) -> Lsn;
    fn tenant_catalog_meta(&self, _tid: TenantId) -> (u64, Lsn) {
        (self.catalog_meta_epoch(), self.catalog_meta_lsn())
    }
    fn min_retained_gc_ts(&self) -> Lsn {
        0
    }
    fn set_snapshot_watermark(&self, _provider: WatermarkFn) {}
    async fn get_raw_with_ts(
        &self,
        user_key: &[u8],
        read_ts: Lsn,
    ) -> DbResult<Option<(Lsn, Bytes)>>;
    async fn get_latest_commit_ts(&self, user_key: &[u8], read_ts: Lsn) -> DbResult<Option<Lsn>>;
    async fn get_raw(&self, user_key: &[u8], read_ts: Lsn) -> DbResult<Option<Bytes>> {
        Ok(self
            .get_raw_with_ts(user_key, read_ts)
            .await?
            .map(|(_, v)| v))
    }
    /// Single-snapshot batch point lookup for `WHERE pk IN (...)` without per-key snapshot locks.
    async fn multi_get_raw(
        &self,
        user_keys: &[Bytes],
        read_ts: Lsn,
    ) -> DbResult<Vec<Option<Bytes>>> {
        let mut out = Vec::with_capacity(user_keys.len());
        for k in user_keys {
            out.push(self.get_raw(k, read_ts).await?);
        }
        Ok(out)
    }
    async fn count_existing_raw(&self, sorted_user_keys: &[Bytes], read_ts: Lsn) -> DbResult<u64> {
        let mut c = 0u64;
        for k in sorted_user_keys {
            if self.get_raw(k, read_ts).await?.is_some() {
                c += 1;
            }
        }
        Ok(c)
    }
    fn try_count_memtable_sorted(&self, _sorted_user_keys: &[&[u8]], _read_ts: Lsn) -> Option<u64> {
        None
    }
    fn try_visit_memtable_puts(
        &self,
        _start: &[u8],
        _end: &[u8],
        _read_ts: Lsn,
        _f: &mut dyn FnMut(&[u8], &Bytes) -> DbResult<bool>,
    ) -> Option<DbResult<()>> {
        None
    }
    /// Item 4/5: single-pass streaming visitor over live `Put` entries in `[start, end)` across
    /// MemTable + immutables + all SST levels without allocating intermediate `Vec<(Bytes, Bytes)>`.
    async fn visit_raw_puts(
        &self,
        start_key: &[u8],
        end_key: &[u8],
        read_ts: Lsn,
        f: &mut (dyn for<'a, 'b> FnMut(&'a [u8], &'b Bytes) -> DbResult<bool> + Send),
    ) -> DbResult<()> {
        for (k, v) in self.scan_raw(start_key, end_key, read_ts).await? {
            if !f(&k, &v)? {
                break;
            }
        }
        Ok(())
    }
    async fn scan_raw(
        &self,
        start_key: &[u8],
        end_key: &[u8],
        read_ts: Lsn,
    ) -> DbResult<Vec<(Bytes, Bytes)>>;
    async fn scan_raw_limit(
        &self,
        start_key: &[u8],
        end_key: &[u8],
        read_ts: Lsn,
        limit: usize,
    ) -> DbResult<Vec<(Bytes, Bytes)>> {
        let mut out = self.scan_raw(start_key, end_key, read_ts).await?;
        out.truncate(limit);
        Ok(out)
    }
    async fn scan_raw_budgeted(
        &self,
        start_key: &[u8],
        end_key: &[u8],
        read_ts: Lsn,
        max_rows: usize,
        max_bytes: usize,
    ) -> DbResult<ScanPage> {
        if max_rows == 0 || start_key >= end_key {
            return Ok(ScanPage::default());
        }
        let mut col = BudgetedCollector::new(max_rows, max_bytes);
        for (k, v) in self
            .scan_raw_limit(start_key, end_key, read_ts, max_rows.saturating_add(1))
            .await?
        {
            if !col.push(k, v) {
                break;
            }
        }
        Ok(col.finish())
    }
    async fn scan_raw_ordered(
        &self,
        start_key: &[u8],
        end_key: &[u8],
        read_ts: Lsn,
        limit: Option<usize>,
        reverse: bool,
    ) -> DbResult<Vec<(Bytes, Bytes)>> {
        if !reverse {
            return match limit {
                Some(l) => self.scan_raw_limit(start_key, end_key, read_ts, l).await,
                None => self.scan_raw(start_key, end_key, read_ts).await,
            };
        }
        let mut out = self.scan_raw(start_key, end_key, read_ts).await?;
        out.reverse();
        if let Some(l) = limit {
            out.truncate(l);
        }
        Ok(out)
    }
    fn approx_range_entries(&self, _start_key: &[u8], _end_key: &[u8]) -> u64 {
        0
    }
    async fn scan_changes_since(
        &self,
        start_key: &[u8],
        end_key: &[u8],
        after_lsn: Lsn,
        up_to_lsn: Lsn,
    ) -> DbResult<Vec<(Bytes, Option<Bytes>)>>;
    async fn wait_for_lsn(&self, min_lsn: Lsn, timeout: Duration) -> DbResult<Lsn>;
    fn metrics_snapshot(&self) -> StorageMetricsSnapshot;
    fn tenant_storage_bytes(&self, _tid: TenantId) -> u64 {
        0
    }
    fn all_tenant_storage_bytes(&self) -> HashMap<TenantId, u64> {
        HashMap::new()
    }
    async fn commit_batch(
        &self,
        _tid: TenantId,
        _ops: Vec<WriteOp>,
        _dur: Durability,
    ) -> DbResult<Lsn> {
        Err(DbError::ReadOnly)
    }
    async fn commit_batch_elr(
        &self,
        tid: TenantId,
        ops: Vec<WriteOp>,
        dur: Durability,
        on_ordered: Option<ElrReleaseFn>,
    ) -> DbResult<Lsn> {
        let res = self.commit_batch(tid, ops, dur).await;
        if let Some(cb) = on_ordered {
            cb();
        }
        res
    }
    async fn commit_stream_elr(
        &self,
        tid: TenantId,
        ops: WriteOpStream,
        dur: Durability,
        on_ordered: Option<ElrReleaseFn>,
    ) -> DbResult<Lsn> {
        let collected: DbResult<Vec<WriteOp>> = ops.collect();
        self.commit_batch_elr(tid, collected?, dur, on_ordered)
            .await
    }
    async fn ensure_external_read_durable(&self, _read_ts: Lsn) -> DbResult<()> {
        Ok(())
    }
    async fn advance_lsn_at_least(&self, _min_lsn: Lsn) -> DbResult<Lsn> {
        Err(DbError::ReadOnly)
    }
    async fn drop_tenant(&self, _tid: TenantId) -> DbResult<()> {
        Err(DbError::ReadOnly)
    }
    async fn pin_snapshot(&self, _name: String, _lsn: Lsn) -> DbResult<()> {
        Err(DbError::ReadOnly)
    }
    async fn unpin_snapshot(&self, _name: &str) -> DbResult<()> {
        Err(DbError::ReadOnly)
    }
    fn pinned_snapshots(&self) -> Vec<(String, Lsn)> {
        Vec::new()
    }
    async fn clear_orphan_pins(&self, _prefixes: &[&str]) -> DbResult<usize> {
        Err(DbError::ReadOnly)
    }
    async fn flush_memtable(&self) -> DbResult<()> {
        Err(DbError::ReadOnly)
    }
    async fn compact_now(&self, _safe_gc_ts: Lsn) -> DbResult<()> {
        Err(DbError::ReadOnly)
    }
    /// Per-Cell Percolator lock table (shared between Primary/Replica & `PercolatorStorage`).
    fn lock_table(&self) -> Option<&Arc<CellLockTable>> {
        None
    }
    /// Resolved distributed snapshot safe_ts (Invariant I7).
    fn safe_ts(&self) -> u64 {
        0
    }
    fn set_safe_ts(&self, _ts: u64) {}
    /// BUG-V20-20 (Invariant I7): Advance Replica `safe_ts` ONLY when local `visible_lsn >= required_primary_lsn`.
    fn advance_replica_safe_ts(&self, _ts: u64, _required_primary_lsn: Lsn) -> bool {
        false
    }
    /// Global distributed GC safepoint for pruning `DATA_TAG_MVCC_WRITE` history (Invariant I6).
    fn global_gc_safepoint(&self) -> u64 {
        0
    }
    fn set_global_gc_safepoint(&self, _ts: u64) {}
}
#[derive(Clone)]
pub struct TenantScopedStorage {
    engine: Arc<dyn StorageEngine>,
    tenant_id: TenantId,
    prefix: [u8; 9],
    end: [u8; 9],
    end_len: usize,
}
impl TenantScopedStorage {
    pub fn new(engine: Arc<dyn StorageEngine>, tenant_id: TenantId) -> Self {
        let (prefix, end, end_len) = tenant_key_bounds_stack(tenant_id);
        Self {
            engine,
            tenant_id,
            prefix,
            end,
            end_len,
        }
    }
    pub fn tenant_id(&self) -> TenantId {
        self.tenant_id
    }
    #[inline]
    fn verify(&self, key: &[u8]) -> DbResult<()> {
        if key >= self.prefix.as_slice() && key < &self.end[..self.end_len] {
            Ok(())
        } else {
            Err(DbError::Forbidden(format!(
                "cross-tenant key access denied for tenant {}",
                self.tenant_id
            )))
        }
    }
    #[inline]
    fn clamp<'a>(&'a self, s: &'a [u8], e: &'a [u8]) -> (&'a [u8], &'a [u8]) {
        (s.max(&self.prefix), e.min(&self.end[..self.end_len]))
    }
    fn verify_all<'a>(&self, keys: impl IntoIterator<Item = &'a [u8]>) -> DbResult<()> {
        for k in keys {
            self.verify(k)?;
        }
        Ok(())
    }
    pub async fn get_with_ts(&self, k: &[u8], ts: Lsn) -> DbResult<Option<(Lsn, Bytes)>> {
        self.verify(k)?;
        self.engine.get_raw_with_ts(k, ts).await
    }
    pub async fn get_latest_commit_ts(&self, k: &[u8], ts: Lsn) -> DbResult<Option<Lsn>> {
        self.verify(k)?;
        self.engine.get_latest_commit_ts(k, ts).await
    }
    pub async fn get(&self, k: &[u8], ts: Lsn) -> DbResult<Option<Bytes>> {
        self.verify(k)?;
        self.engine.get_raw(k, ts).await
    }
    pub async fn multi_get(&self, keys: &[Bytes], ts: Lsn) -> DbResult<Vec<Option<Bytes>>> {
        self.verify_all(keys.iter().map(Bytes::as_ref))?;
        self.engine.multi_get_raw(keys, ts).await
    }
    // BUG-28: verify every key in slice (not just first & last) so unsorted cross-tenant probes cannot bypass isolation.
    pub async fn count_existing(&self, sorted_keys: &[Bytes], ts: Lsn) -> DbResult<u64> {
        self.verify_all(sorted_keys.iter().map(Bytes::as_ref))?;
        self.engine.count_existing_raw(sorted_keys, ts).await
    }
    pub fn try_count_memtable_sorted(
        &self,
        sorted_keys: &[&[u8]],
        ts: Lsn,
    ) -> DbResult<Option<u64>> {
        self.verify_all(sorted_keys.iter().copied())?;
        Ok(self.engine.try_count_memtable_sorted(sorted_keys, ts))
    }
    pub fn try_visit_memtable_puts(
        &self,
        s: &[u8],
        e: &[u8],
        ts: Lsn,
        f: &mut dyn FnMut(&[u8], &Bytes) -> DbResult<bool>,
    ) -> Option<DbResult<()>> {
        let (cs, ce) = self.clamp(s, e);
        if cs >= ce {
            Some(Ok(()))
        } else {
            self.engine.try_visit_memtable_puts(cs, ce, ts, f)
        }
    }
    pub async fn visit_puts(
        &self,
        s: &[u8],
        e: &[u8],
        ts: Lsn,
        f: &mut (dyn for<'a, 'b> FnMut(&'a [u8], &'b Bytes) -> DbResult<bool> + Send),
    ) -> DbResult<()> {
        let (cs, ce) = self.clamp(s, e);
        if cs >= ce {
            Ok(())
        } else {
            self.engine.visit_raw_puts(cs, ce, ts, f).await
        }
    }
    pub async fn scan(&self, s: &[u8], e: &[u8], ts: Lsn) -> DbResult<Vec<(Bytes, Bytes)>> {
        let (cs, ce) = self.clamp(s, e);
        if cs >= ce {
            Ok(Vec::new())
        } else {
            self.engine.scan_raw(cs, ce, ts).await
        }
    }
    pub async fn scan_limit(
        &self,
        s: &[u8],
        e: &[u8],
        ts: Lsn,
        limit: usize,
    ) -> DbResult<Vec<(Bytes, Bytes)>> {
        let (cs, ce) = self.clamp(s, e);
        if cs >= ce || limit == 0 {
            Ok(Vec::new())
        } else {
            self.engine.scan_raw_limit(cs, ce, ts, limit).await
        }
    }
    pub async fn scan_budgeted(
        &self,
        s: &[u8],
        e: &[u8],
        ts: Lsn,
        max_rows: usize,
        max_bytes: usize,
    ) -> DbResult<ScanPage> {
        let (cs, ce) = self.clamp(s, e);
        if cs >= ce || max_rows == 0 {
            Ok(ScanPage::default())
        } else {
            self.engine
                .scan_raw_budgeted(cs, ce, ts, max_rows, max_bytes)
                .await
        }
    }
    pub async fn scan_ordered(
        &self,
        s: &[u8],
        e: &[u8],
        ts: Lsn,
        limit: Option<usize>,
        reverse: bool,
    ) -> DbResult<Vec<(Bytes, Bytes)>> {
        let (cs, ce) = self.clamp(s, e);
        if cs >= ce || limit == Some(0) {
            Ok(Vec::new())
        } else {
            self.engine
                .scan_raw_ordered(cs, ce, ts, limit, reverse)
                .await
        }
    }
    pub fn approx_range_entries(&self, s: &[u8], e: &[u8]) -> u64 {
        let (cs, ce) = self.clamp(s, e);
        if cs >= ce {
            0
        } else {
            self.engine.approx_range_entries(cs, ce)
        }
    }
    pub async fn commit_ops(&self, ops: Vec<WriteOp>, dur: Durability) -> DbResult<Lsn> {
        self.verify_all(ops.iter().map(|o| o.key().as_ref()))?;
        self.engine.commit_batch(self.tenant_id, ops, dur).await
    }
    pub async fn commit_ops_elr(
        &self,
        ops: Vec<WriteOp>,
        dur: Durability,
        on_ordered: Option<ElrReleaseFn>,
    ) -> DbResult<Lsn> {
        self.verify_all(ops.iter().map(|o| o.key().as_ref()))?;
        self.engine
            .commit_batch_elr(self.tenant_id, ops, dur, on_ordered)
            .await
    }
    pub async fn commit_stream_elr(
        &self,
        ops: WriteOpStream,
        dur: Durability,
        on_ordered: Option<ElrReleaseFn>,
    ) -> DbResult<Lsn> {
        let (prefix, end, end_len, tid) = (self.prefix, self.end, self.end_len, self.tenant_id);
        let checked: WriteOpStream = Box::new(ops.map(move |item| {
            let op = item?;
            let k = op.key().as_ref();
            if k >= prefix.as_slice() && k < &end[..end_len] {
                Ok(op)
            } else {
                Err(DbError::Forbidden(format!(
                    "cross-tenant key access denied for tenant {tid}"
                )))
            }
        }));
        self.engine
            .commit_stream_elr(self.tenant_id, checked, dur, on_ordered)
            .await
    }
}
struct LsmState {
    active: Arc<MemTable>,
    immutables: VecDeque<Arc<MemTable>>,
    manifest: Arc<Manifest>,
}
struct LsmCore {
    cfg: StorageConfig,
    store: ObjectStoreClient,
    cache: TieredCache,
    state: RwLock<LsmState>,
    visible_lsn: AtomicU64,
    cluster_meta_epoch: AtomicU64,
    cluster_meta_lsn: AtomicU64,
    catalog_meta_epoch: AtomicU64,
    catalog_meta_lsn: AtomicU64,
    base_catalog_epoch: AtomicU64,
    base_catalog_lsn: AtomicU64,
    tenant_cat_shards: [RwLock<HashMap<TenantId, (u64, Lsn)>>; TENANT_CAT_SHARDS],
    lock_table: Arc<CellLockTable>,
    safe_ts: AtomicU64,
    global_gc_safepoint: AtomicU64,
}
#[derive(Default)]
struct TouchedCatalogTenants {
    first: Option<TenantId>,
    extra: Vec<TenantId>,
}
impl TouchedCatalogTenants {
    #[inline]
    fn is_empty(&self) -> bool {
        self.first.is_none()
    }
    #[inline]
    fn record(&mut self, tid: TenantId) {
        match self.first {
            None => self.first = Some(tid),
            Some(f) if f == tid => {}
            Some(_) => {
                if !self.extra.contains(&tid) {
                    self.extra.push(tid);
                }
            }
        }
    }
    #[inline]
    fn for_each(&self, mut f: impl FnMut(TenantId)) {
        if let Some(first) = self.first {
            f(first);
            for &t in &self.extra {
                f(t);
            }
        }
    }
}
#[inline]
fn record_meta_touch(key: &[u8], is_put: bool, tc: &mut bool, tcat: &mut TouchedCatalogTenants) {
    if key.first() == Some(&NS_CLUSTER_META) {
        *tc = true;
    } else if key.first() == Some(&NS_TENANT)
        && key.len() > 10
        && key[9] == TENANT_NS_CATALOG
        && !key[10..].starts_with(b"seq/")
        && !key[10..].starts_with(b"idem/")
        && !(is_put && key[10..].starts_with(b"jpath/"))
        && let Some(tid) = extract_tenant_id(key)
    {
        tcat.record(tid);
    }
}
struct BudgetedCollector {
    out: Vec<(Bytes, Bytes)>,
    used: usize,
    max_rows: usize,
    max_bytes: usize,
    has_more: bool,
}
impl BudgetedCollector {
    fn new(max_rows: usize, max_bytes: usize) -> Self {
        Self {
            out: Vec::with_capacity(max_rows.min(1024)),
            used: 0,
            max_rows,
            max_bytes,
            has_more: false,
        }
    }
    fn push(&mut self, k: Bytes, v: Bytes) -> bool {
        let eb = k.len().saturating_add(v.len()).saturating_add(64);
        if !self.out.is_empty()
            && (self.out.len() >= self.max_rows || self.used.saturating_add(eb) > self.max_bytes)
        {
            self.has_more = true;
            return false;
        }
        self.used = self.used.saturating_add(eb);
        self.out.push((k, v));
        true
    }
    fn finish(self) -> ScanPage {
        ScanPage {
            entries: self.out,
            has_more: self.has_more,
        }
    }
}
fn level_overlapping_slice<'a>(
    lvl: &'a [SstMeta],
    start: &[u8],
    end: &[u8],
    inc_end: bool,
) -> &'a [SstMeta] {
    if !lvl.is_empty() && is_level_disjoint(lvl) {
        let lo = lvl.partition_point(|s| s.max_user_key.as_ref() < start);
        let hi = if inc_end {
            lvl.partition_point(|s| s.min_user_key.as_ref() <= end)
        } else {
            lvl.partition_point(|s| s.min_user_key.as_ref() < end)
        };
        &lvl[lo..hi.max(lo)]
    } else {
        lvl
    }
}
struct ConcatRevSstCursor {
    store: ObjectStoreClient,
    cache: TieredCache,
    small_bytes: usize,
    ssts_desc: Vec<SstMeta>,
    next_idx: usize,
    start_uk: Bytes,
    hi_uk: Bytes,
    read_ts: Lsn,
    cur: Option<SstRevCursor>,
}
impl ConcatRevSstCursor {
    fn new(
        store: ObjectStoreClient,
        cache: TieredCache,
        small_bytes: usize,
        ssts_desc: Vec<SstMeta>,
        start: &[u8],
        end: &[u8],
        read_ts: Lsn,
    ) -> Self {
        Self {
            store,
            cache,
            small_bytes,
            ssts_desc,
            next_idx: 0,
            start_uk: Bytes::copy_from_slice(start),
            hi_uk: Bytes::copy_from_slice(end),
            read_ts,
            cur: None,
        }
    }
    async fn prev_visible(
        &mut self,
        below: Option<&[u8]>,
    ) -> DbResult<Option<(Bytes, Lsn, EntryValue)>> {
        if let Some(b) = below
            && b < self.hi_uk.as_ref()
        {
            self.hi_uk = Bytes::copy_from_slice(b);
        }
        loop {
            if let Some(cur) = &mut self.cur {
                if let Some((uk, ts, val)) = cur.prev_visible(Some(&self.hi_uk)).await? {
                    self.hi_uk = uk.clone();
                    return Ok(Some((uk, ts, val)));
                }
                self.cur = None;
            }
            while self.next_idx < self.ssts_desc.len()
                && self.ssts_desc[self.next_idx].min_user_key.as_ref() >= self.hi_uk.as_ref()
            {
                self.next_idx += 1;
            }
            if self.next_idx >= self.ssts_desc.len() || self.hi_uk <= self.start_uk {
                return Ok(None);
            }
            let meta = &self.ssts_desc[self.next_idx];
            self.next_idx += 1;
            self.cur = Some(
                SstReader::open(
                    self.store.clone(),
                    self.cache.clone(),
                    meta,
                    self.small_bytes,
                )
                .await?
                .into_cursor_range_rev(&self.start_uk, &self.hi_uk, self.read_ts),
            );
        }
    }
}
enum RevScanMergeSource {
    Mem(MemRevCursor),
    Sst(Box<SstRevCursor>),
    Concat(Box<ConcatRevSstCursor>),
}
impl RevScanMergeSource {
    async fn prev_visible(
        &mut self,
        below: Option<&[u8]>,
    ) -> DbResult<Option<(Bytes, Lsn, EntryValue)>> {
        match self {
            Self::Mem(m) => Ok(m.prev_visible(below)),
            Self::Sst(s) => s.prev_visible(below).await,
            Self::Concat(c) => c.prev_visible(below).await,
        }
    }
}
#[inline]
fn is_dropped_at(dropped: &BTreeMap<TenantId, Lsn>, uk: &[u8], read_ts: Lsn) -> bool {
    !dropped.is_empty()
        && extract_tenant_id(uk).is_some_and(|t| dropped.get(&t).is_some_and(|&d| read_ts >= d))
}
fn apply_wal_ops(mem: &MemTable, seg: &WalSegment) -> (bool, TouchedCatalogTenants) {
    let (mut tc, mut tcat, mut single_tid, mut single_bytes, mut multi) = (
        false,
        TouchedCatalogTenants::default(),
        None::<TenantId>,
        0u64,
        None::<HashMap<TenantId, u64>>,
    );
    for rec in &seg.records {
        for op in &rec.ops {
            let key = op.key();
            record_meta_touch(key, matches!(op, WriteOp::Put { .. }), &mut tc, &mut tcat);
            let val = match op {
                WriteOp::Put { value, .. } => EntryValue::Put(value.clone()),
                WriteOp::Delete { .. } => EntryValue::Delete,
            };
            if let Some((tid, b)) = crate::memtable::tenant_data_entry_bytes(key, &val) {
                if let Some(m) = multi.as_mut() {
                    *m.entry(tid).or_insert(0) += b;
                } else if single_tid == Some(tid) {
                    single_bytes += b;
                } else if let Some(prev) = single_tid {
                    let mut m = HashMap::from([(prev, single_bytes)]);
                    *m.entry(tid).or_insert(0) += b;
                    multi = Some(m);
                } else {
                    single_tid = Some(tid);
                    single_bytes = b;
                }
            }
            mem.insert_raw(key, rec.commit_ts, val, seg.wal_seq);
        }
    }
    if let Some(m) = multi {
        mem.add_tenant_bytes_batch(m);
    } else if let Some(tid) = single_tid {
        mem.add_tenant_bytes_batch([(tid, single_bytes)]);
    }
    if seg.commit_unix_ms > 0 {
        mem.record_commit_ms(seg.commit_unix_ms);
    }
    (tc, tcat)
}
impl LsmCore {
    fn new(
        cfg: StorageConfig,
        store: ObjectStoreClient,
        cache: TieredCache,
        active: Arc<MemTable>,
        manifest: Manifest,
        visible_lsn: Lsn,
    ) -> Self {
        Self {
            cfg,
            store,
            cache,
            state: RwLock::new(LsmState {
                active,
                immutables: VecDeque::new(),
                manifest: Arc::new(manifest),
            }),
            visible_lsn: AtomicU64::new(visible_lsn),
            cluster_meta_epoch: AtomicU64::new(1),
            cluster_meta_lsn: AtomicU64::new(visible_lsn),
            catalog_meta_epoch: AtomicU64::new(1),
            catalog_meta_lsn: AtomicU64::new(visible_lsn),
            base_catalog_epoch: AtomicU64::new(1),
            base_catalog_lsn: AtomicU64::new(visible_lsn),
            tenant_cat_shards: std::array::from_fn(|_| RwLock::new(HashMap::new())),
            lock_table: Arc::new(CellLockTable::new()),
            safe_ts: AtomicU64::new(0),
            global_gc_safepoint: AtomicU64::new(0),
        }
    }
    fn effective_mvcc_gc_safepoint(&self) -> u64 {
        let sp = self.global_gc_safepoint.load(Ordering::Acquire);
        if sp == 0 {
            return 0;
        }
        match self.lock_table.min_active_lock_start_ts() {
            Some(min_lock) => sp.min(min_lock.saturating_sub(1)),
            None => sp,
        }
    }
    /// BUG-V20-5: Hydrate ALL active Percolator locks from BOTH MemTable AND flushed SSTs
    /// (O(locks) table-scoped prefix scans using `manifest.mvcc_lock_tables` — zero object-store
    /// I/O on databases with no flushed locks!).
    async fn hydrate_locks_from_lsm(&self, vis: Lsn) {
        self.lock_table.clear();
        let (mts, mut lock_tables) = {
            let st = self.state.read();
            let mut mts = Vec::with_capacity(1 + st.immutables.len());
            mts.push(st.active.clone());
            mts.extend(st.immutables.iter().cloned());
            (mts, st.manifest.mvcc_lock_tables.clone())
        };
        for mt in mts {
            let mut cur = mt.cursor_range(&[NS_TENANT], &[NS_TENANT + 1]);
            while let Some((ik, _)) = cur.next_internal(None) {
                if let Ok((uk, _)) = decode_mvcc_key(&ik)
                    && is_mvcc_lock_key(uk)
                {
                    let tid = u64::from_be_bytes(uk[1..9].try_into().unwrap());
                    let tbl = u32::from_be_bytes(uk[10..14].try_into().unwrap());
                    lock_tables.insert((tid, tbl));
                }
            }
        }
        if lock_tables.is_empty() {
            return;
        }
        let lt = self.lock_table.clone();
        for (tid, tbl) in lock_tables {
            let pfx = encode_mvcc_lock_table_prefix(tid, tbl);
            let Some(end) = prefix_end(&pfx) else {
                continue;
            };
            let _ = self
                .visit_puts(&pfx, &end, vis, &mut |uk, val| {
                    if is_mvcc_lock_key(uk) {
                        lt.apply_wal_lock_op(uk, Some(val));
                    }
                    Ok(true)
                })
                .await;
        }
    }
    #[inline]
    fn tenant_catalog_meta(&self, tid: TenantId) -> (u64, Lsn) {
        let (be, bl) = (
            self.base_catalog_epoch.load(Ordering::Acquire),
            self.base_catalog_lsn.load(Ordering::Acquire),
        );
        match self.tenant_cat_shards[(tid as usize) & (TENANT_CAT_SHARDS - 1)]
            .read()
            .get(&tid)
        {
            Some(&(ed, tl)) => (be.saturating_add(ed), bl.max(tl)),
            None => (be, bl),
        }
    }
    fn apply_wal_drops(&self, drops: &[(TenantId, Lsn)]) {
        if drops.is_empty() {
            return;
        }
        let mut g = self.state.write();
        let mut m = (*g.manifest).clone();
        m.merge_drops(drops.iter().copied());
        g.manifest = Arc::new(m);
    }
    fn bump_meta_epochs(&self, tc: bool, tcat: &TouchedCatalogTenants, all_cat: bool, max_ts: Lsn) {
        if tc {
            self.cluster_meta_lsn.fetch_max(max_ts, Ordering::AcqRel);
            self.cluster_meta_epoch.fetch_add(1, Ordering::Release);
        }
        if all_cat {
            self.base_catalog_lsn.fetch_max(max_ts, Ordering::AcqRel);
            self.base_catalog_epoch.fetch_add(1, Ordering::Release);
        }
        if all_cat || !tcat.is_empty() {
            tcat.for_each(|tid| {
                let mut sh =
                    self.tenant_cat_shards[(tid as usize) & (TENANT_CAT_SHARDS - 1)].write();
                let e = sh.entry(tid).or_insert((0, 0));
                e.1 = e.1.max(max_ts);
                e.0 = e.0.saturating_add(1);
            });
            self.catalog_meta_lsn.fetch_max(max_ts, Ordering::AcqRel);
            self.catalog_meta_epoch.fetch_add(1, Ordering::Release);
        }
    }
    fn snapshot_for_read(&self, read_ts: Lsn, after_lsn: Option<Lsn>) -> DbResult<ReadSnapshot> {
        let g = self.state.read();
        if read_ts < g.manifest.min_retained_gc_ts {
            return Err(DbError::Storage(format!(
                "snapshot read_ts {read_ts} precedes compacted GC watermark {} (historical MVCC versions were pruned)",
                g.manifest.min_retained_gc_ts
            )));
        }
        if let Some(a) = after_lsn
            && a < g.manifest.min_retained_gc_ts
        {
            return Err(DbError::Storage(format!(
                "change scan after_lsn {a} precedes compacted GC watermark {} (historical tombstones were pruned)",
                g.manifest.min_retained_gc_ts
            )));
        }
        Ok((
            g.active.clone(),
            g.immutables.iter().cloned().collect(),
            g.manifest.clone(),
        ))
    }
    async fn probe_overlapping_ssts(
        &self,
        manifest: &Manifest,
        ssts: &[SstMeta],
        uk: &[u8],
        read_ts: Lsn,
        point: &PointLookup<'_>,
    ) -> DbResult<Option<(Lsn, EntryValue)>> {
        let has_clips = !manifest.sst_clips.is_empty();
        let mut best: Option<(Lsn, EntryValue)> = None;
        for sst in ssts.iter().rev() {
            if best.as_ref().is_some_and(|(ts, _)| *ts >= sst.max_ts) {
                continue;
            }
            if has_clips
                && let Some(clip) = manifest.sst_clips.get(&sst.id)
                && !clip.allows_key(uk)
            {
                continue;
            }
            if uk >= sst.min_user_key.as_ref()
                && uk <= sst.max_user_key.as_ref()
                && sst.min_ts <= read_ts
            {
                let footer = SstReader::load_footer(
                    &self.store,
                    &self.cache,
                    sst,
                    self.cfg.sst_small_whole_read_bytes,
                )
                .await?;
                if let Some((ts, val)) = footer.lookup(&self.store, &self.cache, point).await?
                    && best.as_ref().is_none_or(|(b, _)| ts > *b)
                {
                    best = Some((ts, val));
                }
            }
        }
        Ok(best)
    }
    async fn read_entry_sst_only(
        &self,
        manifest: &Manifest,
        uk: &[u8],
        read_ts: Lsn,
    ) -> DbResult<Option<(Lsn, EntryValue)>> {
        let point = PointLookup::new(uk, read_ts);
        if let Some(hit) = self
            .probe_overlapping_ssts(manifest, &manifest.l0_ssts, uk, read_ts, &point)
            .await?
        {
            return Ok(Some(hit));
        }
        // BUG-68: verify level disjointness before single-SST binary search; fall back to full overlap probe if non-disjoint.
        let has_clips = !manifest.sst_clips.is_empty();
        for level in &manifest.levels {
            if is_level_disjoint(level) {
                let pos = level.partition_point(|s| s.max_user_key.as_ref() < uk);
                if let Some(sst) = level.get(pos)
                    && uk >= sst.min_user_key.as_ref()
                    && uk <= sst.max_user_key.as_ref()
                    && sst.min_ts <= read_ts
                    && (!has_clips
                        || manifest
                            .sst_clips
                            .get(&sst.id)
                            .is_none_or(|c| c.allows_key(uk)))
                {
                    let footer = SstReader::load_footer(
                        &self.store,
                        &self.cache,
                        sst,
                        self.cfg.sst_small_whole_read_bytes,
                    )
                    .await?;
                    if let Some(hit) = footer.lookup(&self.store, &self.cache, &point).await? {
                        return Ok(Some(hit));
                    }
                }
            } else if let Some(hit) = self
                .probe_overlapping_ssts(manifest, level, uk, read_ts, &point)
                .await?
            {
                return Ok(Some(hit));
            }
        }
        Ok(None)
    }
    async fn read_entry_snap(
        &self,
        active: &MemTable,
        imms: &[Arc<MemTable>],
        manifest: &Manifest,
        uk: &[u8],
        read_ts: Lsn,
    ) -> DbResult<Option<(Lsn, EntryValue)>> {
        if is_dropped_at(&manifest.dropped_tenants, uk, read_ts) {
            return Ok(None);
        }
        if let Some(hit) = active.get_visible(uk, read_ts) {
            return Ok(Some(hit));
        }
        for imm in imms.iter().rev() {
            if let Some(hit) = imm.get_visible(uk, read_ts) {
                return Ok(Some(hit));
            }
        }
        self.read_entry_sst_only(manifest, uk, read_ts).await
    }
    async fn read_entry(&self, uk: &[u8], read_ts: Lsn) -> DbResult<Option<(Lsn, EntryValue)>> {
        // Zero-Arc::clone fast path when key hits active MemTable / immutables or memtable-only miss.
        let manifest = {
            let g = self.state.read();
            if read_ts < g.manifest.min_retained_gc_ts {
                return Err(DbError::Storage(format!(
                    "snapshot read_ts {read_ts} precedes compacted GC watermark {} (historical MVCC versions were pruned)",
                    g.manifest.min_retained_gc_ts
                )));
            }
            if is_dropped_at(&g.manifest.dropped_tenants, uk, read_ts) {
                return Ok(None);
            }
            if let Some(hit) = g.active.get_visible(uk, read_ts) {
                return Ok(Some(hit));
            }
            for imm in g.immutables.iter().rev() {
                if let Some(hit) = imm.get_visible(uk, read_ts) {
                    return Ok(Some(hit));
                }
            }
            if g.manifest.l0_ssts.is_empty() && g.manifest.levels.iter().all(Vec::is_empty) {
                return Ok(None);
            }
            g.manifest.clone()
        };
        self.read_entry_sst_only(&manifest, uk, read_ts).await
    }
    async fn read_points_batch(
        &self,
        keys: &[Bytes],
        read_ts: Lsn,
    ) -> DbResult<Vec<Option<Bytes>>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let mut out = vec![None; keys.len()];
        let mut missed = Vec::new();
        let manifest = {
            let g = self.state.read();
            if read_ts < g.manifest.min_retained_gc_ts {
                return Err(DbError::Storage(format!(
                    "snapshot read_ts {read_ts} precedes compacted GC watermark {} (historical MVCC versions were pruned)",
                    g.manifest.min_retained_gc_ts
                )));
            }
            let has_ssts =
                !g.manifest.l0_ssts.is_empty() || g.manifest.levels.iter().any(|l| !l.is_empty());
            for (idx, uk) in keys.iter().enumerate() {
                if is_dropped_at(&g.manifest.dropped_tenants, uk, read_ts) {
                    continue;
                }
                if let Some((_, v)) = g.active.get_visible(uk, read_ts) {
                    if let EntryValue::Put(b) = v {
                        out[idx] = Some(b);
                    }
                    continue;
                }
                let mut found_imm = false;
                for imm in g.immutables.iter().rev() {
                    if let Some((_, v)) = imm.get_visible(uk, read_ts) {
                        if let EntryValue::Put(b) = v {
                            out[idx] = Some(b);
                        }
                        found_imm = true;
                        break;
                    }
                }
                if !found_imm && has_ssts {
                    missed.push(idx);
                }
            }
            if missed.is_empty() {
                return Ok(out);
            }
            g.manifest.clone()
        };
        // Pre-load overlapping L0 SST footers ONCE per batch (eliminates 20x repeated Ulid parse +
        // moka metadata cache lookups on W8a multi-key reads).
        let (min_uk, max_uk) = (
            missed.iter().map(|&i| keys[i].as_ref()).min().unwrap(),
            missed.iter().map(|&i| keys[i].as_ref()).max().unwrap(),
        );
        let has_clips = !manifest.sst_clips.is_empty();
        let mut l0_footers = Vec::with_capacity(manifest.l0_ssts.len());
        for sst in manifest.l0_ssts.iter().rev() {
            if sst.min_ts <= read_ts
                && sst.max_user_key.as_ref() >= min_uk
                && sst.min_user_key.as_ref() <= max_uk
            {
                let f = SstReader::load_footer(
                    &self.store,
                    &self.cache,
                    sst,
                    self.cfg.sst_small_whole_read_bytes,
                )
                .await?;
                let clip = has_clips.then(|| manifest.sst_clips.get(&sst.id)).flatten();
                l0_footers.push((sst.max_ts, f, clip));
            }
        }
        for idx in missed {
            let uk = &keys[idx];
            let point = PointLookup::new(uk, read_ts);
            let mut best: Option<(Lsn, EntryValue)> = None;
            for (max_ts, footer, clip) in &l0_footers {
                if best.as_ref().is_some_and(|(ts, _)| *ts >= *max_ts) {
                    continue;
                }
                if clip.is_some_and(|c| !c.allows_key(uk)) {
                    continue;
                }
                if let Some((ts, val)) = footer.lookup(&self.store, &self.cache, &point).await?
                    && best.as_ref().is_none_or(|(b, _)| ts > *b)
                {
                    best = Some((ts, val));
                }
            }
            if best.is_none() {
                for level in &manifest.levels {
                    if is_level_disjoint(level) {
                        let pos = level.partition_point(|s| s.max_user_key.as_ref() < uk.as_ref());
                        if let Some(sst) = level.get(pos)
                            && uk.as_ref() >= sst.min_user_key.as_ref()
                            && uk.as_ref() <= sst.max_user_key.as_ref()
                            && sst.min_ts <= read_ts
                            && (!has_clips
                                || manifest
                                    .sst_clips
                                    .get(&sst.id)
                                    .is_none_or(|c| c.allows_key(uk)))
                        {
                            let footer = SstReader::load_footer(
                                &self.store,
                                &self.cache,
                                sst,
                                self.cfg.sst_small_whole_read_bytes,
                            )
                            .await?;
                            if let Some(hit) =
                                footer.lookup(&self.store, &self.cache, &point).await?
                            {
                                best = Some(hit);
                                break;
                            }
                        }
                    } else if let Some(hit) = self
                        .probe_overlapping_ssts(&manifest, level, uk, read_ts, &point)
                        .await?
                    {
                        best = Some(hit);
                        break;
                    }
                }
            }
            if let Some((_, EntryValue::Put(b))) = best {
                out[idx] = Some(b);
            }
        }
        Ok(out)
    }
    async fn read_point(&self, uk: &[u8], read_ts: Lsn) -> DbResult<Option<(Lsn, Bytes)>> {
        Ok(match self.read_entry(uk, read_ts).await? {
            Some((ts, EntryValue::Put(b))) => Some((ts, b)),
            _ => None,
        })
    }
    fn mem_only_snapshot(
        &self,
        start: &[u8],
        end: &[u8],
        inc_end: bool,
        read_ts: Lsn,
    ) -> Option<(Arc<MemTable>, Arc<Manifest>)> {
        let g = self.state.read();
        if read_ts < g.manifest.min_retained_gc_ts || !g.immutables.is_empty() {
            return None;
        }
        let overlaps = |s: &SstMeta| {
            s.min_ts <= read_ts
                && s.max_user_key.as_ref() >= start
                && if inc_end {
                    s.min_user_key.as_ref() <= end
                } else {
                    s.min_user_key.as_ref() < end
                }
        };
        let has_sst = g.manifest.l0_ssts.iter().any(overlaps)
            || g.manifest.levels.iter().any(|lvl| {
                level_overlapping_slice(lvl, start, end, inc_end)
                    .iter()
                    .any(overlaps)
            });
        (!has_sst).then(|| (g.active.clone(), g.manifest.clone()))
    }
    fn try_count_memtable_sorted(&self, sorted_keys: &[&[u8]], read_ts: Lsn) -> Option<u64> {
        let Some(&first) = sorted_keys.first() else {
            return Some(0);
        };
        // BUG-108: compute exact (min, max) bounds so unsorted input slices never bypass SST overlap checks.
        let (mut min_k, mut max_k) = (first, first);
        for &k in &sorted_keys[1..] {
            if k < min_k {
                min_k = k;
            }
            if k > max_k {
                max_k = k;
            }
        }
        let (active, m) = self.mem_only_snapshot(min_k, max_k, true, read_ts)?;
        Some(
            active.count_visible_sorted_slices(sorted_keys, read_ts, |uk, _| {
                is_dropped_at(&m.dropped_tenants, uk, read_ts)
            }),
        )
    }
    fn try_visit_memtable_puts(
        &self,
        start: &[u8],
        end: &[u8],
        read_ts: Lsn,
        f: &mut dyn FnMut(&[u8], &Bytes) -> DbResult<bool>,
    ) -> Option<DbResult<()>> {
        if start >= end {
            return Some(Ok(()));
        }
        let (active, m) = self.mem_only_snapshot(start, end, false, read_ts)?;
        Some(active.visit_puts_filtered(
            start,
            end,
            read_ts,
            |uk, _| is_dropped_at(&m.dropped_tenants, uk, read_ts),
            |raw, ulen, val| f(&raw[..ulen], val),
        ))
    }
    async fn visit_puts(
        &self,
        start: &[u8],
        end: &[u8],
        read_ts: Lsn,
        f: &mut (dyn for<'a, 'b> FnMut(&'a [u8], &'b Bytes) -> DbResult<bool> + Send),
    ) -> DbResult<()> {
        if start >= end {
            return Ok(());
        }
        if let Some((active, m)) = self.mem_only_snapshot(start, end, false, read_ts) {
            return active.visit_puts_filtered(
                start,
                end,
                read_ts,
                |uk, _| is_dropped_at(&m.dropped_tenants, uk, read_ts),
                |raw, ulen, val| f(&raw[..ulen], val),
            );
        }
        let (active, imms, manifest) = self.snapshot_for_read(read_ts, None)?;
        let (l0, groups, total) =
            Self::collect_overlapping_ssts(&manifest, start, end, None, read_ts);
        let dropped = &manifest.dropped_tenants;
        if imms.is_empty() && total == 0 {
            return active.visit_puts_filtered(
                start,
                end,
                read_ts,
                |uk, _| is_dropped_at(dropped, uk, read_ts),
                |raw, ulen, val| f(&raw[..ulen], val),
            );
        }
        let mut sources = self
            .build_forward_sources(active, imms, &manifest.sst_clips, l0, groups, start, end)
            .await?;
        // Position every source on its first visible entry and drop empty sources immediately.
        let mut i = 0;
        while i < sources.len() {
            if sources[i].seek_next_visible(read_ts, None, false).await? {
                i += 1;
            } else {
                sources.swap_remove(i);
            }
        }
        // Zero-clone borrowing streaming merge across resident SST blocks & MemTables:
        // eliminates Bytes::clone() atomic refcount contention across cores on DecodedBlock.
        let mut last_uk = Vec::<u8>::with_capacity(64);
        let mut has_last = false;
        while !sources.is_empty() {
            let idx = if sources.len() == 1 {
                0
            } else {
                let mut best_i = 0usize;
                let mut best_k = sources[0].peek().unwrap().0;
                for (j, src) in sources.iter().enumerate().skip(1) {
                    let k = src.peek().unwrap().0;
                    if simpledb_common::codec::cmp_internal_key(k, best_k)
                        == std::cmp::Ordering::Less
                    {
                        best_i = j;
                        best_k = k;
                    }
                }
                best_i
            };
            let mut stop = false;
            if let Some((ik, val)) = sources[idx].peek() {
                let (uk, _) = decode_mvcc_key(ik)?;
                if !has_last || uk != last_uk.as_slice() {
                    last_uk.clear();
                    last_uk.extend_from_slice(uk);
                    has_last = true;
                    if !is_dropped_at(dropped, &last_uk, read_ts)
                        && let EntryValue::Put(b) = val
                        && !f(&last_uk, b)?
                    {
                        stop = true;
                    }
                }
            }
            if stop {
                break;
            }
            let alive = match sources[idx].try_advance_in_mem(read_ts, Some(&last_uk)) {
                Some(res) => res?,
                None => {
                    sources[idx]
                        .seek_next_visible(read_ts, Some(&last_uk), false)
                        .await?
                }
            };
            if !alive {
                sources.swap_remove(idx);
            }
        }
        Ok(())
    }
    async fn count_existing_sorted(&self, sorted_keys: &[Bytes], read_ts: Lsn) -> DbResult<u64> {
        let Some(first) = sorted_keys.first() else {
            return Ok(0);
        };
        // BUG-108: compute exact (min, max) bounds so unsorted input slices never bypass SST overlap checks.
        let (mut min_k, mut max_k) = (first.as_ref(), first.as_ref());
        for k in &sorted_keys[1..] {
            let kb = k.as_ref();
            if kb < min_k {
                min_k = kb;
            }
            if kb > max_k {
                max_k = kb;
            }
        }
        if let Some((active, m)) = self.mem_only_snapshot(min_k, max_k, true, read_ts) {
            return Ok(active.count_visible_sorted(sorted_keys, read_ts, |uk, _| {
                is_dropped_at(&m.dropped_tenants, uk, read_ts)
            }));
        }
        // Snapshot once for the entire batch rather than locking/cloning state N times.
        let (active, imms, manifest) = self.snapshot_for_read(read_ts, None)?;
        let mut c = 0u64;
        for k in sorted_keys {
            if matches!(
                self.read_entry_snap(&active, &imms, &manifest, k, read_ts)
                    .await?,
                Some((_, EntryValue::Put(_)))
            ) {
                c += 1;
            }
        }
        Ok(c)
    }
    #[allow(clippy::too_many_arguments)]
    async fn build_forward_sources(
        &self,
        active: Arc<MemTable>,
        imms: Vec<Arc<MemTable>>,
        sst_clips: &BTreeMap<String, crate::manifest::SstClipMeta>,
        l0_ssts: Vec<SstMeta>,
        lvl_groups: Vec<(Vec<SstMeta>, bool)>,
        start: &[u8],
        end: &[u8],
    ) -> DbResult<Vec<MergeSource>> {
        let mut sources = Vec::with_capacity(1 + imms.len() + l0_ssts.len() + lvl_groups.len());
        if !active.is_empty() {
            sources.push(MergeSource::Mem(active.cursor_range(start, end)));
        }
        for imm in imms.into_iter().rev() {
            if !imm.is_empty() {
                sources.push(MergeSource::Mem(imm.cursor_range(start, end)));
            }
        }
        let mut eager = l0_ssts;
        let has_clips = !sst_clips.is_empty();
        for (matching, disjoint) in lvl_groups {
            if disjoint && !has_clips {
                sources.push(MergeSource::Concat(Box::new(ConcatSstCursor::new_range(
                    self.store.clone(),
                    self.cache.clone(),
                    self.cfg.sst_small_whole_read_bytes,
                    matching,
                    start,
                    end,
                ))));
            } else {
                eager.extend(matching);
            }
        }
        let eager_ids: Vec<String> = if has_clips {
            eager.iter().map(|s| s.id.clone()).collect()
        } else {
            Vec::new()
        };
        for (idx, r) in open_sst_readers(
            &self.store,
            &self.cache,
            self.cfg.sst_small_whole_read_bytes,
            eager,
        )
        .await?
        .into_iter()
        .enumerate()
        {
            if let Some((es, ee)) = if has_clips && let Some(clip) = sst_clips.get(&eager_ids[idx])
            {
                clip.clip_range(start, end)
            } else {
                (start < end).then_some((start, end))
            } {
                sources.push(MergeSource::Sst(Box::new(r.into_cursor_range(es, ee))));
            }
        }
        Ok(sources)
    }
    fn collect_overlapping_ssts(
        manifest: &Manifest,
        start: &[u8],
        end: &[u8],
        after_lsn: Option<Lsn>,
        read_ts: Lsn,
    ) -> OverlappingSsts {
        let has_clips = !manifest.sst_clips.is_empty();
        let keep = |s: &&SstMeta| {
            s.min_ts <= read_ts
                && after_lsn.is_none_or(|a| s.max_ts > a)
                && s.max_user_key.as_ref() >= start
                && s.min_user_key.as_ref() < end
                && (!has_clips
                    || manifest
                        .sst_clips
                        .get(&s.id)
                        .is_none_or(|c| c.overlaps_range(start, end)))
        };
        let l0: Vec<SstMeta> = manifest.l0_ssts.iter().filter(keep).cloned().collect();
        let (mut groups, mut total) = (Vec::with_capacity(manifest.levels.len()), l0.len());
        for lvl in &manifest.levels {
            let m: Vec<SstMeta> = level_overlapping_slice(lvl, start, end, false)
                .iter()
                .filter(keep)
                .cloned()
                .collect();
            if !m.is_empty() {
                total += m.len();
                let dis = m.len() > 1 && is_level_disjoint(&m);
                groups.push((m, dis));
            }
        }
        (l0, groups, total)
    }
    async fn merge_forward(
        &self,
        mut sources: Vec<MergeSource>,
        dropped: &BTreeMap<TenantId, Lsn>,
        after_lsn: Option<Lsn>,
        read_ts: Lsn,
        mut on_row: impl FnMut(Bytes, EntryValue) -> bool,
    ) -> DbResult<()> {
        let (mut heap, mut pvals) = (
            BinaryHeap::with_capacity(sources.len()),
            vec![None; sources.len()],
        );
        for (i, src) in sources.iter_mut().enumerate() {
            if let Some((ik, v)) = src.next_internal(None).await? {
                pvals[i] = Some(v);
                heap.push(Reverse((InternalKey::from_raw(ik), i)));
            }
        }
        let mut emitted = None::<Bytes>;
        while let Some(Reverse((InternalKey(ikey), idx))) = heap.pop() {
            let val = pvals[idx].take().expect("pending scan value");
            let (uk, ts) = decode_mvcc_key(&ikey)?;
            if emitted.as_deref() == Some(uk) || ts > read_ts {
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
            if after_lsn.is_some_and(|a| ts <= a) || is_dropped_at(dropped, &res_uk, read_ts) {
                continue;
            }
            if !on_row(res_uk, val) {
                break;
            }
        }
        Ok(())
    }
    async fn scan_core(
        &self,
        start: &[u8],
        end: &[u8],
        after_lsn: Option<Lsn>,
        read_ts: Lsn,
        limit: Option<usize>,
        puts_only: bool,
    ) -> DbResult<Vec<(Bytes, EntryValue)>> {
        if start >= end || limit == Some(0) || after_lsn.is_some_and(|a| a >= read_ts) {
            return Ok(Vec::new());
        }
        let (active, imms, manifest) = self.snapshot_for_read(read_ts, after_lsn)?;
        let (l0, groups, total) =
            Self::collect_overlapping_ssts(&manifest, start, end, after_lsn, read_ts);
        let dropped = &manifest.dropped_tenants;
        if imms.is_empty() && total == 0 {
            return Ok(active
                .scan_range_filtered(start, end, read_ts, limit, puts_only, |uk, ts| {
                    after_lsn.is_some_and(|a| ts <= a) || is_dropped_at(dropped, uk, read_ts)
                })
                .into_iter()
                .map(|(uk, _, v)| (uk, v))
                .collect());
        }
        if active.is_empty() && imms.is_empty() && total == 1 && manifest.sst_clips.is_empty() {
            let single = l0
                .first()
                .or_else(|| groups.first().and_then(|(v, _)| v.first()))
                .unwrap();
            let r = SstReader::open(
                self.store.clone(),
                self.cache.clone(),
                single,
                self.cfg.sst_small_whole_read_bytes,
            )
            .await?;
            return Ok(r
                .scan_range_limit(start, end, read_ts, limit, puts_only, |uk, ts| {
                    after_lsn.is_some_and(|a| ts <= a) || is_dropped_at(dropped, uk, read_ts)
                })
                .await?
                .into_iter()
                .map(|(uk, _, v)| (uk, v))
                .collect());
        }
        let sources = self
            .build_forward_sources(active, imms, &manifest.sst_clips, l0, groups, start, end)
            .await?;
        let mut out = Vec::with_capacity(limit.unwrap_or(0).min(1024));
        self.merge_forward(sources, dropped, after_lsn, read_ts, |uk, val| {
            if !(puts_only && matches!(val, EntryValue::Delete)) {
                out.push((uk, val));
            }
            !limit.is_some_and(|l| out.len() >= l)
        })
        .await?;
        Ok(out)
    }
    async fn scan_range_limit(
        &self,
        start: &[u8],
        end: &[u8],
        read_ts: Lsn,
        limit: Option<usize>,
    ) -> DbResult<Vec<(Bytes, Bytes)>> {
        if start >= end || limit == Some(0) {
            return Ok(Vec::new());
        }
        if let Some((active, m)) = self.mem_only_snapshot(start, end, false, read_ts) {
            return Ok(
                active.scan_puts_filtered(start, end, read_ts, limit, |uk, _| {
                    is_dropped_at(&m.dropped_tenants, uk, read_ts)
                }),
            );
        }
        Ok(self
            .scan_core(start, end, None, read_ts, limit, true)
            .await?
            .into_iter()
            .filter_map(|(k, v)| match v {
                EntryValue::Put(b) => Some((k, b)),
                EntryValue::Delete => None,
            })
            .collect())
    }
    async fn scan_range_budgeted(
        &self,
        start: &[u8],
        end: &[u8],
        read_ts: Lsn,
        max_rows: usize,
        max_bytes: usize,
    ) -> DbResult<ScanPage> {
        if start >= end || max_rows == 0 {
            return Ok(ScanPage::default());
        }
        let mem_budgeted = |active: &MemTable, dropped: &BTreeMap<TenantId, Lsn>| -> ScanPage {
            let mut col = BudgetedCollector::new(max_rows, max_bytes);
            let _ = active.visit_puts_filtered::<()>(
                start,
                end,
                read_ts,
                |uk, _| is_dropped_at(dropped, uk, read_ts),
                |raw, ulen, val| Ok(col.push(raw.slice(..ulen), val.clone())),
            );
            col.finish()
        };
        if let Some((active, m)) = self.mem_only_snapshot(start, end, false, read_ts) {
            return Ok(mem_budgeted(&active, &m.dropped_tenants));
        }
        let (active, imms, manifest) = self.snapshot_for_read(read_ts, None)?;
        let (l0, groups, total) =
            Self::collect_overlapping_ssts(&manifest, start, end, None, read_ts);
        let dropped = &manifest.dropped_tenants;
        if imms.is_empty() && total == 0 {
            return Ok(mem_budgeted(&active, dropped));
        }
        if active.is_empty() && imms.is_empty() && total == 1 && manifest.sst_clips.is_empty() {
            let single = l0
                .first()
                .or_else(|| groups.first().and_then(|(v, _)| v.first()))
                .unwrap();
            let r = SstReader::open(
                self.store.clone(),
                self.cache.clone(),
                single,
                self.cfg.sst_small_whole_read_bytes,
            )
            .await?;
            let (entries, has_more) = r
                .scan_puts_budgeted(start, end, read_ts, max_rows, max_bytes, |uk, _| {
                    is_dropped_at(dropped, uk, read_ts)
                })
                .await?;
            return Ok(ScanPage { entries, has_more });
        }
        let sources = self
            .build_forward_sources(active, imms, &manifest.sst_clips, l0, groups, start, end)
            .await?;
        let mut col = BudgetedCollector::new(max_rows, max_bytes);
        self.merge_forward(sources, dropped, None, read_ts, |uk, val| match val {
            EntryValue::Put(b) => col.push(uk, b),
            EntryValue::Delete => true,
        })
        .await?;
        Ok(col.finish())
    }
    async fn scan_range_reverse(
        &self,
        start: &[u8],
        end: &[u8],
        read_ts: Lsn,
        limit: Option<usize>,
    ) -> DbResult<Vec<(Bytes, Bytes)>> {
        if start >= end || limit == Some(0) {
            return Ok(Vec::new());
        }
        let (active, imms, manifest) = self.snapshot_for_read(read_ts, None)?;
        let has_clips = !manifest.sst_clips.is_empty();
        let mut eager: Vec<SstMeta> = manifest
            .l0_ssts
            .iter()
            .filter(|s| {
                s.min_ts <= read_ts
                    && s.max_user_key.as_ref() >= start
                    && s.min_user_key.as_ref() < end
                    && (!has_clips
                        || manifest
                            .sst_clips
                            .get(&s.id)
                            .is_none_or(|c| c.overlaps_range(start, end)))
            })
            .cloned()
            .collect();
        let mut sources = Vec::with_capacity(1 + imms.len() + eager.len() + manifest.levels.len());
        if !active.is_empty() {
            sources.push(RevScanMergeSource::Mem(
                active.cursor_range_rev(start, end, read_ts),
            ));
        }
        for imm in imms.into_iter().rev() {
            if !imm.is_empty() {
                sources.push(RevScanMergeSource::Mem(
                    imm.cursor_range_rev(start, end, read_ts),
                ));
            }
        }
        for lvl in &manifest.levels {
            let lvl_ssts: Vec<SstMeta> = level_overlapping_slice(lvl, start, end, false)
                .iter()
                .filter(|s| {
                    s.min_ts <= read_ts
                        && s.max_user_key.as_ref() >= start
                        && s.min_user_key.as_ref() < end
                        && (!has_clips
                            || manifest
                                .sst_clips
                                .get(&s.id)
                                .is_none_or(|c| c.overlaps_range(start, end)))
                })
                .rev()
                .cloned()
                .collect();
            // BUG-29b + BUG-V20-4d: verify disjointness & no clips before using ConcatRevSstCursor.
            if !has_clips
                && lvl_ssts.len() > 1
                && lvl_ssts
                    .windows(2)
                    .all(|w| w[0].min_user_key > w[1].max_user_key)
            {
                sources.push(RevScanMergeSource::Concat(Box::new(
                    ConcatRevSstCursor::new(
                        self.store.clone(),
                        self.cache.clone(),
                        self.cfg.sst_small_whole_read_bytes,
                        lvl_ssts,
                        start,
                        end,
                        read_ts,
                    ),
                )));
            } else {
                eager.extend(lvl_ssts);
            }
        }
        let eager_ids: Vec<String> = if has_clips {
            eager.iter().map(|s| s.id.clone()).collect()
        } else {
            Vec::new()
        };
        for (idx, r) in open_sst_readers(
            &self.store,
            &self.cache,
            self.cfg.sst_small_whole_read_bytes,
            eager,
        )
        .await?
        .into_iter()
        .enumerate()
        {
            if let Some((es, ee)) =
                if has_clips && let Some(clip) = manifest.sst_clips.get(&eager_ids[idx]) {
                    clip.clip_range(start, end)
                } else {
                    (start < end).then_some((start, end))
                }
            {
                sources.push(RevScanMergeSource::Sst(Box::new(
                    r.into_cursor_range_rev(es, ee, read_ts),
                )));
            }
        }
        let (mut heap, mut pvals) = (
            BinaryHeap::with_capacity(sources.len()),
            vec![None; sources.len()],
        );
        for (i, src) in sources.iter_mut().enumerate() {
            if let Some((uk, ts, v)) = src.prev_visible(None).await? {
                pvals[i] = Some(v);
                heap.push((uk, ts, i));
            }
        }
        let (mut out, mut emitted) = (
            Vec::with_capacity(limit.unwrap_or(0).min(1024)),
            None::<Bytes>,
        );
        while let Some((uk, _, idx)) = heap.pop() {
            let (val, already) = (
                pvals[idx].take().expect("pending rev scan value"),
                emitted.as_ref() == Some(&uk),
            );
            if let Some((nk, nts, nv)) = sources[idx].prev_visible(Some(&uk)).await? {
                pvals[idx] = Some(nv);
                heap.push((nk, nts, idx));
            }
            if !already {
                emitted = Some(uk.clone());
                if !is_dropped_at(&manifest.dropped_tenants, &uk, read_ts)
                    && let EntryValue::Put(b) = val
                {
                    out.push((uk, b));
                    if limit.is_some_and(|l| out.len() >= l) {
                        break;
                    }
                }
            }
        }
        Ok(out)
    }
    async fn scan_range_ordered(
        &self,
        start: &[u8],
        end: &[u8],
        read_ts: Lsn,
        limit: Option<usize>,
        reverse: bool,
    ) -> DbResult<Vec<(Bytes, Bytes)>> {
        if reverse {
            self.scan_range_reverse(start, end, read_ts, limit).await
        } else {
            self.scan_range_limit(start, end, read_ts, limit).await
        }
    }
    fn approx_range_entries(&self, start: &[u8], end: &[u8]) -> u64 {
        if start >= end {
            return 0;
        }
        let g = self.state.read();
        let mut est = g.active.approx_range_entries(start, end);
        for imm in &g.immutables {
            est = est.saturating_add(imm.approx_range_entries(start, end));
        }
        for sst in &g.manifest.l0_ssts {
            if sst.max_user_key.as_ref() >= start && sst.min_user_key.as_ref() < end {
                est = est.saturating_add(sst.entry_count.max(1));
            }
        }
        for lvl in &g.manifest.levels {
            for sst in level_overlapping_slice(lvl, start, end, false) {
                if sst.max_user_key.as_ref() >= start && sst.min_user_key.as_ref() < end {
                    est = est.saturating_add(sst.entry_count.max(1));
                }
            }
        }
        est
    }
    async fn scan_changes_since(
        &self,
        start: &[u8],
        end: &[u8],
        after_lsn: Lsn,
        up_to_lsn: Lsn,
    ) -> DbResult<Vec<(Bytes, Option<Bytes>)>> {
        Ok(self
            .scan_core(start, end, Some(after_lsn), up_to_lsn, None, false)
            .await?
            .into_iter()
            .map(|(k, v)| match v {
                EntryValue::Put(b) => (k, Some(b)),
                EntryValue::Delete => (k, None),
            })
            .collect())
    }
    fn base_metrics(
        &self,
        durable_lsn: Lsn,
        writer_epoch: Epoch,
        batches: u64,
        txns: u64,
        pushed: u64,
    ) -> StorageMetricsSnapshot {
        let g = self.state.read();
        let vis = self.visible_lsn.load(Ordering::Relaxed);
        StorageMetricsSnapshot {
            visible_lsn: vis,
            durable_lsn,
            writer_epoch,
            manifest_id: g.manifest.manifest_id,
            active_memtable_bytes: g.active.approx_size(),
            l0_sst_count: g.manifest.l0_ssts.len(),
            l1_sst_count: g.manifest.levels.first().map_or(0, Vec::len),
            l2_plus_sst_count: g.manifest.levels.iter().skip(1).map(Vec::len).sum(),
            group_commit_batches: batches,
            group_commit_txns: txns,
            pushed_wal_applied: pushed,
            object_store: self.store.metrics(),
            cache: self.cache.metrics(),
            readable_lsn: vis,
            wal_commit: WalCommitMetrics::default(),
        }
    }
    fn tenant_storage_bytes(&self, tid: TenantId) -> u64 {
        let g = self.state.read();
        if g.manifest.dropped_tenants.contains_key(&tid) {
            return 0;
        }
        let mut total = g.active.tenant_bytes(tid);
        for imm in &g.immutables {
            total = total.saturating_add(imm.tenant_bytes(tid));
        }
        for sst in g
            .manifest
            .l0_ssts
            .iter()
            .chain(g.manifest.levels.iter().flatten())
        {
            if let Some(&b) = sst.tenant_bytes.get(&tid) {
                total = total.saturating_add(b);
            }
        }
        total
    }
    fn all_tenant_storage_bytes(&self) -> HashMap<TenantId, u64> {
        let g = self.state.read();
        let mut totals = HashMap::new();
        g.active.add_tenant_bytes_into(&mut totals);
        for imm in &g.immutables {
            imm.add_tenant_bytes_into(&mut totals);
        }
        for sst in g
            .manifest
            .l0_ssts
            .iter()
            .chain(g.manifest.levels.iter().flatten())
        {
            for (&tid, &b) in &sst.tenant_bytes {
                let e = totals.entry(tid).or_insert(0);
                *e = e.saturating_add(b);
            }
        }
        for tid in g.manifest.dropped_tenants.keys() {
            totals.remove(tid);
        }
        totals
    }
}
async fn replay_wals_after(
    store: &ObjectStoreClient,
    meta: &dyn MetadataCommitBackend,
    active: &MemTable,
    after_seq: u64,
    max_epoch: Option<Epoch>,
    max_manifest_id: Option<u64>,
    allow_gap_retry: bool,
) -> DbResult<(u64, Lsn, u64, u64, bool, Vec<(TenantId, Lsn)>)> {
    let refs = meta.list_wal_refs_after(after_seq).await?;
    let (mut expected, mut contig, mut hit_gap) =
        (after_seq + 1, Vec::with_capacity(refs.len()), false);
    for wref in refs {
        if max_epoch.is_some_and(|ep| wref.writer_epoch > ep) {
            return Err(DbError::WriterFenced);
        }
        if wref.wal_seq <= after_seq {
            continue;
        }
        if wref.wal_seq != expected {
            if allow_gap_retry {
                hit_gap = true;
                break;
            }
            return Err(DbError::Corruption(format!(
                "WAL sequence gap during recovery: expected {expected}, found {}",
                wref.wal_seq
            )));
        }
        expected += 1;
        contig.push(wref);
    }
    let mut fetched = crate::wal_archive::ordered_reads(store, meta, &contig);
    let (mut max_seq, mut max_ts, mut min_ms, mut max_ms, mut drops) =
        (after_seq, 0, u64::MAX, 0u64, Vec::new());
    while let Some(res) = fetched.next().await {
        let (wref, raw_opt) = res?;
        let Some(raw) = raw_opt else {
            if allow_gap_retry {
                hit_gap = true;
                break;
            }
            return Err(DbError::Corruption(format!(
                "missing WAL object during recovery: {}",
                wref.object_path
            )));
        };
        let seg = WalSegment::decode(&raw)?;
        if seg.wal_seq != wref.wal_seq
            || wref
                .content_digest
                .is_some_and(|d| crate::coord::blob_digest(&raw) != d)
        {
            return Err(DbError::Corruption(format!(
                "WAL reference mismatch at {}",
                wref.wal_seq
            )));
        }
        if max_epoch.is_some_and(|ep| seg.writer_epoch > ep) {
            return Err(DbError::WriterFenced);
        }
        if max_manifest_id.is_some_and(|mid| seg.required_manifest_id > mid) {
            hit_gap = true;
            break;
        }
        apply_wal_ops(active, &seg);
        drops.extend_from_slice(&seg.dropped_tenants);
        max_seq = max_seq.max(wref.wal_seq);
        max_ts = max_ts.max(seg.max_ts);
        if seg.commit_unix_ms > 0 {
            min_ms = min_ms.min(seg.commit_unix_ms);
        }
        max_ms = max_ms.max(seg.commit_unix_ms);
    }
    Ok((
        max_seq,
        max_ts,
        if min_ms == u64::MAX { 0 } else { min_ms },
        max_ms,
        hit_gap,
        drops,
    ))
}
fn wal_object_path_for(meta: &dyn MetadataCommitBackend, writer_epoch: Epoch, seq: u64) -> String {
    if meta.uses_epoch_paths() {
        epoch_wal_path(writer_epoch, seq)
    } else {
        wal_path(seq)
    }
}
struct CommitRequest {
    tenant_id: TenantId,
    ops: Vec<WriteOp>,
    approx_bytes: usize,
    durability: Durability,
    on_ordered: Option<ElrReleaseFn>,
    resp_tx: oneshot::Sender<DbResult<Lsn>>,
    permit: CommitPermit,
}
struct StreamCommitRequest {
    tenant_id: TenantId,
    ops: WriteOpStream,
    durability: Durability,
    on_ordered: Option<ElrReleaseFn>,
    resp_tx: oneshot::Sender<DbResult<Lsn>>,
    permit: CommitPermit,
}
enum CommitItem {
    Req(CommitRequest),
    StreamReq(StreamCommitRequest),
    AdvanceLsn {
        min_lsn: Lsn,
        resp_tx: oneshot::Sender<DbResult<Lsn>>,
    },
    Drain(oneshot::Sender<()>),
    DropTenant {
        tid: TenantId,
        resp_tx: oneshot::Sender<DbResult<()>>,
    },
}
struct PendingWal {
    wref: WalEntryRef,
    seg: Option<Box<WalSegment>>,
    encoded: Option<Bytes>,
    manifest_id: u64,
    sync_waiters: Vec<(oneshot::Sender<DbResult<Lsn>>, Lsn)>,
    ack: Option<oneshot::Sender<Result<(), ConditionalPutError>>>,
    permits: Vec<CommitPermit>,
}
enum PersistJob {
    Wal(PendingWal),
    Drain(oneshot::Sender<()>),
}
struct PrimaryInner {
    lease_fence: std::sync::OnceLock<lease_fence::LeaseFence>,
    core: LsmCore,
    manifest_coord: Arc<ManifestCoordinator>,
    meta_backend: Arc<dyn MetadataCommitBackend>,
    writer_epoch: Epoch,
    fenced: Arc<AtomicBool>,
    apply_lock: SyncMutex<()>,
    flush_lock: AsyncMutex<()>,
    compaction_lock: AsyncMutex<()>,
    gc_lock: AsyncMutex<()>,
    flush_notify: Arc<Notify>,
    durable_wal_seq: AtomicU64,
    durable_lsn: AtomicU64,
    durable_commit_ms: AtomicU64,
    max_sync_elr_lsn: AtomicU64,
    durable_notify: Notify,
    readable_lsn: AtomicU64,
    commit_queue: Arc<CommitQueue>,
    wal_ring: WalRingBuffer,
    repl_tx: broadcast::Sender<ReplicationEvent>,
    group_commit_batches: AtomicU64,
    group_commit_txns: AtomicU64,
    shutdown: AtomicBool,
    watermark_fn: RwLock<Option<WatermarkFn>>,
    io_limiter: CompactionIoLimiter,
}
impl PrimaryInner {
    #[inline]
    fn check_unfenced(&self) -> DbResult<()> {
        if self.fenced.load(Ordering::Acquire) || self.lease_expired() {
            Err(DbError::WriterFenced)
        } else {
            Ok(())
        }
    }
    #[inline]
    fn check_writable(&self) -> DbResult<()> {
        if self.check_unfenced().is_err() || self.shutdown.load(Ordering::Acquire) {
            Err(DbError::WriterFenced)
        } else {
            Ok(())
        }
    }
    #[inline]
    fn compaction_cancelled(&self) -> bool {
        self.shutdown.load(Ordering::Acquire) || self.check_unfenced().is_err()
    }
    fn install_manifest(&self, mut u: Manifest) -> u64 {
        let mut g = self.core.state.write();
        if u.manifest_id > g.manifest.manifest_id {
            u.merge_drops(g.manifest.dropped_tenants.iter().map(|(&t, &d)| (t, d)));
            let mid = u.manifest_id;
            g.manifest = Arc::new(u);
            mid
        } else {
            g.manifest.manifest_id
        }
    }
    // BUG-90: capture durable watermarks WHILE holding apply_lock so concurrent writes into the
    // new active MemTable can never advance manifest.last_flushed_wal_seq past unflushed data.
    fn freeze_active(&self) -> (u64, Lsn, u64) {
        let _al = self.apply_lock.lock();
        let mut g = self.core.state.write();
        if !g.active.is_empty() {
            let f = std::mem::replace(
                &mut g.active,
                Arc::new(MemTable::for_storage(&self.core.cfg)),
            );
            g.immutables.push_back(f);
        }
        (
            self.durable_wal_seq.load(Ordering::Acquire),
            self.durable_lsn.load(Ordering::Acquire),
            self.durable_commit_ms.load(Ordering::Acquire),
        )
    }
    async fn check_write_backpressure(&self) -> DbResult<()> {
        let (l0, imm) = {
            let g = self.core.state.read();
            (g.manifest.l0_ssts.len(), g.immutables.len())
        };
        if l0 >= self.core.cfg.l0_stop_trigger || imm >= self.core.cfg.max_imm_memtables * 2 {
            return Err(DbError::ServerBusy(format!(
                "write backpressure active (l0={l0}, imm={imm})"
            )));
        }
        if l0 >= self.core.cfg.l0_slowdown_trigger {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        Ok(())
    }
    fn compaction_ctx<'a>(
        &'a self,
        cancel: &'a (dyn Fn() -> bool + Send + Sync),
        on_manifest: &'a (dyn Fn(Manifest) + Send + Sync),
    ) -> CompactionCtx<'a> {
        CompactionCtx {
            store: &self.core.store,
            cache: &self.core.cache,
            coord: &self.manifest_coord,
            cfg: &self.core.cfg,
            limiter: &self.io_limiter,
            cancel,
            on_manifest,
            global_gc_safepoint: self.core.effective_mvcc_gc_safepoint(),
        }
    }
    fn emit_manifest_event(&self, manifest_id: u64) {
        if self.repl_tx.receiver_count() > 0 {
            let _ = self.repl_tx.send(ReplicationEvent {
                wal_seq: 0,
                commit_lsn: self.core.visible_lsn.load(Ordering::Acquire),
                manifest_id,
                writer_epoch: self.writer_epoch,
                inline_wal_bytes: None,
            });
        }
    }
    fn publish_durable_wal(
        &self,
        wal_seq: u64,
        commit_lsn: Lsn,
        commit_ms: u64,
        manifest_id: u64,
        encoded: Bytes,
    ) {
        self.durable_wal_seq.fetch_max(wal_seq, Ordering::AcqRel);
        self.durable_lsn.fetch_max(commit_lsn, Ordering::AcqRel);
        self.readable_lsn.fetch_max(commit_lsn, Ordering::Release);
        self.durable_commit_ms
            .fetch_max(commit_ms, Ordering::AcqRel);
        self.durable_notify.notify_waiters();
        self.wal_ring.push(wal_seq, encoded.clone());
        if self.repl_tx.receiver_count() > 0 {
            let _ = self.repl_tx.send(ReplicationEvent {
                wal_seq,
                commit_lsn,
                manifest_id,
                writer_epoch: self.writer_epoch,
                inline_wal_bytes: (encoded.len() <= INLINE_SSE_WAL_MAX_BYTES).then_some(encoded),
            });
        }
    }
    fn effective_gc_ts(&self, hint: Lsn) -> Lsn {
        let (vis, flushed) = (
            self.core.visible_lsn.load(Ordering::Acquire),
            self.core.state.read().manifest.last_flushed_ts,
        );
        let readable = if self.core.cfg.readable_snapshots {
            self.readable_lsn.load(Ordering::Acquire)
        } else {
            vis
        };
        hint.min(vis)
            .min(flushed)
            .min(readable)
            .min(self.watermark_fn.read().as_ref().map_or(vis, |f| f()))
    }
    async fn wait_atomic_ge(&self, atom: &AtomicU64, req: u64) -> DbResult<()> {
        while atom.load(Ordering::Acquire) < req {
            self.check_writable()?;
            let fut = self.durable_notify.notified();
            tokio::pin!(fut);
            fut.as_mut().enable();
            if atom.load(Ordering::Acquire) >= req {
                break;
            }
            self.check_writable()?;
            fut.await;
        }
        Ok(())
    }
    async fn drain_immutables_fifo(&self, trigger_compaction: bool) -> DbResult<()> {
        let mut need_compact = false;
        {
            let _guard = self.flush_lock.lock().await;
            loop {
                let Some(imm) = self.core.state.read().immutables.front().cloned() else {
                    break;
                };
                self.wait_atomic_ge(&self.durable_wal_seq, imm.max_wal_seq())
                    .await?;
                self.check_unfenced()?;
                // Always warm L1 SST cache on flush (100x speedup on post-flush reads across default & replicated configs).
                match flush_memtable_cached(
                    &self.core.store,
                    &self.manifest_coord,
                    &imm,
                    &self.core.cfg,
                    Some(&self.core.cache),
                )
                .await
                {
                    Ok(opt_m) => {
                        let (mid, l0_len) = {
                            let mut g = self.core.state.write();
                            if let Some(pos) =
                                g.immutables.iter().position(|m| Arc::ptr_eq(m, &imm))
                            {
                                g.immutables.remove(pos);
                            }
                            match opt_m {
                                Some(mut nm) => {
                                    let r = (Some(nm.manifest_id), nm.l0_ssts.len());
                                    if nm.manifest_id > g.manifest.manifest_id {
                                        nm.merge_drops(
                                            g.manifest
                                                .dropped_tenants
                                                .iter()
                                                .map(|(&t, &d)| (t, d)),
                                        );
                                        g.manifest = Arc::new(nm);
                                    }
                                    r
                                }
                                None => (None, 0),
                            }
                        };
                        if let Some(id) = mid {
                            self.emit_manifest_event(id);
                            if trigger_compaction && l0_len >= self.core.cfg.l0_compaction_trigger {
                                need_compact = true;
                            }
                        }
                        if imm.approx_size() >= 1024 * 1024 {
                            tokio::task::spawn_blocking(move || drop(imm))
                                .await
                                .map_err(|e| {
                                    DbError::Internal(format!("reclaiming immutable memtable: {e}"))
                                })?;
                        }
                    }
                    Err(DbError::WriterFenced) => {
                        self.fenced.store(true, Ordering::Release);
                        self.durable_notify.notify_waiters();
                        return Err(DbError::WriterFenced);
                    }
                    Err(e) => return Err(e),
                }
            }
        }
        if trigger_compaction
            && self.core.state.read().manifest.l0_ssts.len() >= self.core.cfg.l0_compaction_trigger
        {
            need_compact = true;
        }
        if need_compact && self.check_unfenced().is_ok() {
            let _cg = self.compaction_lock.lock().await;
            let (safe, cancel, on_m) = (
                self.effective_gc_ts(self.core.visible_lsn.load(Ordering::Acquire)),
                || self.compaction_cancelled(),
                |cm: Manifest| {
                    self.emit_manifest_event(self.install_manifest(cm));
                },
            );
            let ctx = self.compaction_ctx(&cancel, &on_m);
            if let Err(e) = compact_l0_to_l1_with_ctx(&ctx, safe, false).await
                && !matches!(e, DbError::WriterFenced)
            {
                tracing::error!("background compaction failed: {e}");
            }
        }
        Ok(())
    }
}
pub struct PrimaryStorage {
    inner: Arc<PrimaryInner>,
    commit_tx: mpsc::UnboundedSender<CommitItem>,
}
impl Drop for PrimaryStorage {
    fn drop(&mut self) {
        self.inner.shutdown.store(true, Ordering::Release);
        self.inner.flush_notify.notify_one();
        self.inner.durable_notify.notify_waiters();
    }
}
impl PrimaryStorage {
    pub async fn open(cfg: StorageConfig) -> DbResult<Arc<Self>> {
        Self::open_with_lease_context(cfg, 0, None).await
    }
    pub async fn open_with_lease_term(cfg: StorageConfig, lease_term: u64) -> DbResult<Arc<Self>> {
        Self::open_with_lease_context(cfg, lease_term, None).await
    }
    pub async fn open_with_lease_context(
        cfg: StorageConfig,
        lease_term: u64,
        ha_lease_id: Option<i64>,
    ) -> DbResult<Arc<Self>> {
        if cfg.local_append_wal
            && (lease_term != 0
                || ha_lease_id.is_some()
                || !matches!(
                    cfg.coordinator,
                    simpledb_common::config::CoordinatorConfig::ObjectStore
                ))
        {
            return Err(DbError::Storage(
                "local append WAL requires a private primary without HA or etcd".into(),
            ));
        }
        let store = ObjectStoreClient::open(&cfg.object_store, cfg.local_append_wal)?;
        let meta = build_metadata_backend(&cfg.coordinator, store.clone()).await?;
        Self::open_with_backends(cfg, store, meta, lease_term, ha_lease_id).await
    }
    pub async fn open_with_backends(
        cfg: StorageConfig,
        store: ObjectStoreClient,
        meta: Arc<dyn MetadataCommitBackend>,
        lease_term: u64,
        ha_lease_id: Option<i64>,
    ) -> DbResult<Arc<Self>> {
        if let Some(voters) = &cfg.wal_voters {
            if ha_lease_id.is_none() || cfg.local_append_wal || cfg.wal_upload_concurrency != 1 {
                return Err(DbError::Storage("dedicated WAL voters require the HA lease, exclusive ordered WAL and etcd full".into()));
            }
            meta.replicated_backend()
                .ok_or_else(|| DbError::Storage("WAL voters require etcd full".into()))?
                .configure_voters(voters, cfg.replicated_wal)?;
        }
        let wal_worker = if cfg.replicated_wal {
            if cfg.wal_upload_concurrency != 1 || cfg.local_append_wal {
                return Err(DbError::Storage(
                    "replicated WAL requires wal_upload_concurrency=1 and local_append_wal=false"
                        .into(),
                ));
            }
            Some(wal_persist::prepare_worker(meta.clone()).await?)
        } else {
            None
        };
        if !(1..=4).contains(&cfg.wal_upload_concurrency)
            || (cfg.wal_upload_concurrency > 1 && meta.wal_upload_backend().is_none())
        {
            return Err(DbError::Storage(
                "wal_upload_concurrency must be 1..=4; parallel PUT requires etcd full".into(),
            ));
        }
        if cfg.local_append_wal != store.uses_append_wal()
            || (cfg.local_append_wal
                && (lease_term != 0 || ha_lease_id.is_some() || meta.uses_epoch_paths()))
        {
            return Err(DbError::Storage(
                "append WAL requires matching private local storage and object coordination".into(),
            ));
        }
        let fenced = Arc::new(AtomicBool::new(false));
        let manifest_coord = Arc::new(
            ManifestCoordinator::open_with_backend(
                meta.clone(),
                fenced.clone(),
                lease_term,
                ha_lease_id,
            )
            .await?,
        );
        let cache = TieredCache::new(cfg.block_cache_bytes, cfg.local_disk_cache_dir.clone());
        let mut manifest = manifest_coord.current().await;
        let (writer_epoch, active) = (manifest.writer_epoch, Arc::new(MemTable::for_storage(&cfg)));
        if !cfg.replicated_wal
            && let Some(b) = meta.replicated_backend()
        {
            while b.archive(writer_epoch).await?.archived > 0 {}
        }
        let (mut max_wal_seq, replay_ts, min_replayed_ms, mut max_commit_ms, _, mut replayed_drops) =
            replay_wals_after(
                &store,
                &*meta,
                &active,
                manifest.last_flushed_wal_seq,
                Some(writer_epoch),
                None,
                false,
            )
            .await
            .inspect_err(|e| {
                if matches!(e, DbError::WriterFenced) {
                    fenced.store(true, Ordering::Release);
                }
            })?;
        max_commit_ms = max_commit_ms.max(manifest.last_flushed_unix_ms);
        if max_commit_ms == 0
            && manifest.last_flushed_wal_seq > 0
            && let Ok(Some(wref)) = meta.get_wal_ref(manifest.last_flushed_wal_seq).await
        {
            if wref.commit_unix_ms > 0 {
                max_commit_ms = max_commit_ms.max(wref.commit_unix_ms);
            } else if let Ok(Some(raw)) =
                read_wal(&store, Some(&*meta), wref.wal_seq, &wref.object_path).await
                && let Ok(seg) = WalSegment::decode(&raw)
            {
                max_commit_ms = max_commit_ms.max(seg.commit_unix_ms);
            }
        }
        let mut backfilled_wal_seq = None;
        if manifest.last_flushed_wal_seq > 0
            && meta
                .get_wal_ref(manifest.last_flushed_wal_seq)
                .await?
                .is_none()
        {
            // BUG-71: clamp backfilled timestamp <= min_replayed_ms so commit_unix_ms stays monotonic for TimestampMs PITR.
            let bseq = manifest.last_flushed_wal_seq;
            let bms = if manifest.last_flushed_unix_ms > 0 {
                if min_replayed_ms > 0 {
                    manifest.last_flushed_unix_ms.min(min_replayed_ms)
                } else {
                    manifest.last_flushed_unix_ms
                }
            } else if min_replayed_ms > 0 {
                min_replayed_ms
            } else {
                max_commit_ms.max(now_unix_ms())
            };
            max_commit_ms = max_commit_ms.max(bms);
            let marker = WalSegment {
                writer_epoch,
                wal_seq: bseq,
                min_ts: manifest.last_flushed_ts,
                max_ts: manifest.last_flushed_ts,
                commit_unix_ms: bms,
                is_fence_marker: false,
                records: vec![TxnWalRecord {
                    commit_ts: manifest.last_flushed_ts,
                    tenant_id: 0,
                    ops: Vec::new(),
                }],
                dropped_tenants: Vec::new(),
                required_manifest_id: manifest.manifest_id,
            };
            let wref = WalEntryRef {
                wal_seq: bseq,
                writer_epoch,
                max_ts: manifest.last_flushed_ts,
                commit_unix_ms: bms,
                object_path: wal_object_path_for(&*meta, writer_epoch, bseq),
                is_fence_marker: false,
                content_digest: None,
            };
            match meta
                .commit_wal_segment(&wref, marker.encode()?, writer_epoch)
                .await
            {
                Ok(()) => backfilled_wal_seq = Some(bseq),
                Err(ConditionalPutError::AlreadyExists) => match meta.get_wal_ref(bseq).await? {
                    Some(ex) if ex.writer_epoch <= writer_epoch => {
                        let raw = read_wal(&store, Some(&*meta), ex.wal_seq, &ex.object_path)
                            .await?
                            .ok_or_else(|| {
                                DbError::Corruption(format!(
                                    "missing WAL object during backfill recovery: {}",
                                    ex.object_path
                                ))
                            })?;
                        if WalSegment::decode(&raw)?.writer_epoch > writer_epoch {
                            fenced.store(true, Ordering::Release);
                            return Err(DbError::WriterFenced);
                        }
                    }
                    _ => {
                        fenced.store(true, Ordering::Release);
                        return Err(DbError::WriterFenced);
                    }
                },
                Err(ConditionalPutError::Other(e)) => return Err(e),
            }
        }
        let mut max_ts = manifest.last_flushed_ts.max(replay_ts);
        loop {
            let fseq = max_wal_seq + 1;
            max_commit_ms = max_commit_ms.max(now_unix_ms());
            let fence_seg = WalSegment::fence_marker_at(writer_epoch, fseq, max_ts, max_commit_ms);
            let wref = WalEntryRef {
                wal_seq: fseq,
                writer_epoch,
                max_ts,
                commit_unix_ms: max_commit_ms,
                object_path: wal_object_path_for(&*meta, writer_epoch, fseq),
                is_fence_marker: true,
                content_digest: None,
            };
            match meta
                .commit_wal_segment(&wref, fence_seg.encode()?, writer_epoch)
                .await
            {
                Ok(()) => {
                    max_wal_seq = fseq;
                    break;
                }
                Err(ConditionalPutError::AlreadyExists) => match meta.get_wal_ref(fseq).await? {
                    Some(ex) if ex.writer_epoch <= writer_epoch => {
                        let raw = read_wal(&store, Some(&*meta), ex.wal_seq, &ex.object_path)
                            .await?
                            .ok_or_else(|| {
                                DbError::Corruption(format!(
                                    "missing WAL object during recovery: {}",
                                    ex.object_path
                                ))
                            })?;
                        let seg = WalSegment::decode(&raw)?;
                        if seg.writer_epoch > writer_epoch {
                            fenced.store(true, Ordering::Release);
                            return Err(DbError::WriterFenced);
                        }
                        apply_wal_ops(&active, &seg);
                        replayed_drops.extend_from_slice(&seg.dropped_tenants);
                        max_ts = max_ts.max(seg.max_ts);
                        max_commit_ms = max_commit_ms.max(seg.commit_unix_ms);
                        max_wal_seq = fseq;
                    }
                    _ => {
                        fenced.store(true, Ordering::Release);
                        return Err(DbError::WriterFenced);
                    }
                },
                Err(ConditionalPutError::Other(e)) => return Err(e),
            }
        }
        let need_drop = replayed_drops
            .iter()
            .any(|(tid, dlsn)| manifest.dropped_tenants.get(tid).is_none_or(|c| *c > *dlsn));
        let need_bf = backfilled_wal_seq.is_some() && meta.uses_epoch_paths();
        if need_drop || need_bf {
            manifest = manifest_coord
                .update(|m| {
                    m.merge_drops(replayed_drops.iter().copied());
                    if let Some(bseq) = backfilled_wal_seq
                        && need_bf
                    {
                        m.record_epoch_wal_range(writer_epoch, bseq, bseq);
                    }
                })
                .await?;
        }
        let ((commit_tx, commit_rx), (repl_tx, _), wal_ring_bytes, io_bps) = (
            mpsc::unbounded_channel(),
            broadcast::channel(1024),
            cfg.wal_ring_buffer_bytes,
            cfg.compaction_io_limit_bytes_per_sec,
        );
        let (commit_queue, flush_notify) = (CommitQueue::new(&cfg), Arc::new(Notify::new()));
        let core = LsmCore::new(cfg, store, cache, active, manifest, max_ts);
        core.hydrate_locks_from_lsm(max_ts).await;
        let inner = Arc::new(PrimaryInner {
            lease_fence: std::sync::OnceLock::new(),
            core,
            manifest_coord,
            meta_backend: meta,
            writer_epoch,
            fenced,
            apply_lock: SyncMutex::new(()),
            flush_lock: AsyncMutex::new(()),
            compaction_lock: AsyncMutex::new(()),
            gc_lock: AsyncMutex::new(()),
            flush_notify: flush_notify.clone(),
            durable_wal_seq: AtomicU64::new(max_wal_seq),
            durable_lsn: AtomicU64::new(max_ts),
            durable_commit_ms: AtomicU64::new(max_commit_ms),
            max_sync_elr_lsn: AtomicU64::new(max_ts),
            durable_notify: Notify::new(),
            readable_lsn: AtomicU64::new(max_ts),
            commit_queue,
            wal_ring: WalRingBuffer::new(wal_ring_bytes),
            repl_tx,
            group_commit_batches: AtomicU64::new(0),
            group_commit_txns: AtomicU64::new(0),
            shutdown: AtomicBool::new(false),
            watermark_fn: RwLock::new(None),
            io_limiter: CompactionIoLimiter::new(io_bps),
        });
        let commits = run_group_commit_loop(inner.clone(), max_wal_seq, max_commit_ms, commit_rx);
        if let Some(w) = wal_worker {
            w.send(Box::pin(commits))
                .map_err(|_| DbError::Internal("WAL worker stopped during open".into()))?;
            if inner.core.cfg.wal_voters.is_some() {
                tokio::spawn(wal_persist::run_indexer(Arc::downgrade(&inner)));
            }
            tokio::spawn(wal_persist::run_archiver(Arc::downgrade(&inner)));
        } else {
            tokio::spawn(commits);
        }
        tokio::spawn(run_background_gc(Arc::downgrade(&inner)));
        // BUG-29a: use Weak<PrimaryInner> + Arc<Notify> so Drop never leaks PrimaryInner/flock or hangs 30s.
        tokio::spawn(run_background_flush_compaction(
            Arc::downgrade(&inner),
            flush_notify,
        ));
        Ok(Arc::new(Self { inner, commit_tx }))
    }
    pub fn subscribe_replication(&self) -> broadcast::Receiver<ReplicationEvent> {
        self.inner.repl_tx.subscribe()
    }
    pub fn get_wal_from_ring(&self, wal_seq: u64) -> Option<Bytes> {
        self.inner.wal_ring.get(wal_seq)
    }
    pub fn is_fenced(&self) -> bool {
        self.inner.check_unfenced().is_err()
    }
    pub fn mark_fenced(&self) {
        self.inner.fenced.store(true, Ordering::Release);
        self.inner.flush_notify.notify_one();
        self.inner.durable_notify.notify_waiters();
    }
    pub fn current_manifest_snapshot(&self) -> Arc<Manifest> {
        self.inner.core.state.read().manifest.clone()
    }
    pub(crate) fn object_store(&self) -> &ObjectStoreClient {
        &self.inner.core.store
    }
    pub(crate) fn object_store_config(&self) -> &simpledb_common::config::ObjectStoreConfig {
        &self.inner.core.cfg.object_store
    }
    pub(crate) async fn install_shared_split_ssts(
        &self,
        desc: &SplitSnapshotDescriptor,
    ) -> DbResult<()> {
        self.inner.check_unfenced()?;
        let _cg = self.inner.compaction_lock.lock().await;
        self.inner.check_unfenced()?;
        let updated = self
            .inner
            .manifest_coord
            .update(|m| {
                for sst in &desc.shared_ssts {
                    let mut cloned = sst.clone();
                    cloned.level = 0;
                    m.sst_clips
                        .insert(cloned.id.clone(), build_clip_meta(desc, &cloned.id));
                    m.l0_ssts.push(cloned);
                }
            })
            .await?;
        let mid = self.inner.install_manifest(updated);
        self.inner.emit_manifest_event(mid);
        Ok(())
    }
    pub async fn compact_level_with_budget(
        &self,
        src_level_idx: usize,
        budget_bytes: u64,
        safe_gc_ts: Lsn,
    ) -> DbResult<bool> {
        self.inner.check_unfenced()?;
        let _cg = self.inner.compaction_lock.lock().await;
        self.inner.check_unfenced()?;
        let (cancel, on_m) = (
            || self.inner.compaction_cancelled(),
            |u: Manifest| {
                self.inner
                    .emit_manifest_event(self.inner.install_manifest(u));
            },
        );
        let ctx = self.inner.compaction_ctx(&cancel, &on_m);
        Ok(compact_level_if_over_budget_with_ctx(
            &ctx,
            self.inner.effective_gc_ts(safe_gc_ts),
            src_level_idx,
            budget_bytes,
        )
        .await?
        .is_some())
    }
    pub async fn graceful_shutdown(&self) -> DbResult<()> {
        self.inner.shutdown.store(true, Ordering::Release);
        self.inner.flush_notify.notify_one();
        let (done_tx, done_rx) = oneshot::channel();
        if self.commit_tx.send(CommitItem::Drain(done_tx)).is_ok() {
            let _ = done_rx.await;
        }
        if !self.is_fenced() {
            let _ = self.flush_memtable().await;
        }
        self.mark_fenced();
        Ok(())
    }
}
fn try_add_to_batch(
    req: CommitRequest,
    batch: &mut Vec<CommitRequest>,
    batch_bytes: &mut usize,
    tenant_bytes: &mut HashMap<TenantId, usize>,
    deferred: &mut VecDeque<CommitRequest>,
    cap: usize,
) -> bool {
    let tb = tenant_bytes.get(&req.tenant_id).copied().unwrap_or(0);
    if tb > 0 && tb + req.approx_bytes > cap {
        deferred.push_back(req);
        return false;
    }
    *batch_bytes += req.approx_bytes;
    *tenant_bytes.entry(req.tenant_id).or_insert(0) += req.approx_bytes;
    batch.push(req);
    true
}
fn apply_memtable_only(
    inner: &PrimaryInner,
    seg: &WalSegment,
    cur_ts: Lsn,
    has_sync: bool,
) -> (bool, u64) {
    let (should_freeze, manifest_id, tc, tcat) = {
        let _alock = inner.apply_lock.lock();
        let (active, mid) = {
            let g = inner.core.state.read();
            (g.active.clone(), g.manifest.manifest_id)
        };
        let (tc, tcat) = apply_wal_ops(&active, seg);
        let freeze = active.approx_size() >= inner.core.cfg.memtable_size_bytes && {
            let mut g = inner.core.state.write();
            if Arc::ptr_eq(&g.active, &active)
                && g.active.approx_size() >= inner.core.cfg.memtable_size_bytes
            {
                let f = std::mem::replace(
                    &mut g.active,
                    Arc::new(MemTable::for_storage(&inner.core.cfg)),
                );
                g.immutables.push_back(f);
                true
            } else {
                false
            }
        };
        (freeze, mid, tc, tcat)
    };
    if has_sync {
        inner.max_sync_elr_lsn.fetch_max(cur_ts, Ordering::Release);
    }
    inner.core.bump_meta_epochs(tc, &tcat, false, seg.max_ts);
    inner.core.visible_lsn.store(cur_ts, Ordering::Release);
    if !has_sync
        && inner.durable_lsn.load(Ordering::Acquire)
            >= inner.max_sync_elr_lsn.load(Ordering::Acquire)
    {
        inner.readable_lsn.fetch_max(cur_ts, Ordering::Release);
    }
    inner.group_commit_batches.fetch_add(1, Ordering::Relaxed);
    inner
        .group_commit_txns
        .fetch_add(seg.records.len() as u64, Ordering::Relaxed);
    (should_freeze, manifest_id)
}
struct PendingControls {
    drains: Vec<oneshot::Sender<()>>,
    drops: Vec<(TenantId, oneshot::Sender<DbResult<()>>)>,
    streams: Vec<StreamCommitRequest>,
    advances: Vec<(Lsn, oneshot::Sender<DbResult<Lsn>>)>,
}
impl PendingControls {
    fn new() -> Self {
        Self {
            drains: Vec::new(),
            drops: Vec::new(),
            streams: Vec::new(),
            advances: Vec::new(),
        }
    }
    fn is_empty(&self) -> bool {
        self.drains.is_empty()
            && self.drops.is_empty()
            && self.streams.is_empty()
            && self.advances.is_empty()
    }
    fn route(&mut self, item: CommitItem) -> Option<CommitRequest> {
        match item {
            CommitItem::Req(r) => Some(r),
            CommitItem::StreamReq(s) => {
                self.streams.push(s);
                None
            }
            CommitItem::AdvanceLsn { min_lsn, resp_tx } => {
                self.advances.push((min_lsn, resp_tx));
                None
            }
            CommitItem::Drain(d) => {
                self.drains.push(d);
                None
            }
            CommitItem::DropTenant { tid, resp_tx } => {
                self.drops.push((tid, resp_tx));
                None
            }
        }
    }
}
async fn drain_persister(persist_tx: &mpsc::Sender<PersistJob>) -> DbResult<()> {
    let (tx, rx) = oneshot::channel();
    persist_tx
        .send(PersistJob::Drain(tx))
        .await
        .map_err(|_| DbError::Internal("wal persister closed".into()))?;
    let _ = rx.await;
    Ok(())
}
async fn persist_control_wal(
    inner: &PrimaryInner,
    persist_tx: &mpsc::Sender<PersistJob>,
    seg: &WalSegment,
) -> DbResult<Bytes> {
    let (encoded, (ack_tx, ack_rx)) = (seg.encode()?, oneshot::channel());
    let wref = WalEntryRef {
        wal_seq: seg.wal_seq,
        writer_epoch: inner.writer_epoch,
        max_ts: seg.max_ts,
        commit_unix_ms: seg.commit_unix_ms,
        object_path: wal_object_path_for(&*inner.meta_backend, inner.writer_epoch, seg.wal_seq),
        is_fence_marker: seg.is_fence_marker,
        content_digest: None,
    };
    persist_tx
        .send(PersistJob::Wal(PendingWal {
            wref,
            seg: None,
            encoded: Some(encoded.clone()),
            manifest_id: 0,
            sync_waiters: Vec::new(),
            ack: Some(ack_tx),
            permits: Vec::new(),
        }))
        .await
        .map_err(|_| DbError::Internal("wal persister closed".into()))?;
    match ack_rx.await {
        Ok(Ok(())) => {
            inner.check_unfenced()?;
            Ok(encoded)
        }
        Ok(Err(ConditionalPutError::AlreadyExists)) => Err(DbError::WriterFenced),
        // BUG-25: never decrement & reuse wal_seq after an ambiguous persist failure; fence primary instead.
        Ok(Err(ConditionalPutError::Other(e))) => {
            inner.fenced.store(true, Ordering::Release);
            inner.durable_notify.notify_waiters();
            Err(e)
        }
        Err(_) => Err(DbError::Internal("wal persister dropped".into())),
    }
}
async fn handle_stream_commit(
    inner: &PrimaryInner,
    persist_tx: &mpsc::Sender<PersistJob>,
    wal_seq: &mut u64,
    last_commit_ms: &mut u64,
    req: StreamCommitRequest,
) {
    let StreamCommitRequest {
        tenant_id,
        ops,
        durability,
        on_ordered,
        resp_tx,
        permit,
    } = req;
    if resp_tx.is_closed() {
        if let Some(cb) = on_ordered {
            cb();
        }
        return;
    }
    permit.record_dequeued();
    let cfg = &inner.core.cfg;
    let res: DbResult<Lsn> = async { drain_persister(persist_tx).await?; inner.check_unfenced()?;
        inner.freeze_active();
        inner.drain_immutables_fifo(false).await?; inner.check_unfenced()?;
        let (commit_ts, next_seq, commit_ms) = (inner.core.visible_lsn.load(Ordering::Acquire).saturating_add(1), *wal_seq + 1, (*last_commit_ms).max(now_unix_ms()));
        let (chunk_cap, blk_sz, bloom_bits) = (cfg.memtable_size_bytes.clamp(256 * 1024, 8 * 1024 * 1024), cfg.sst_block_size_bytes, cfg.bloom_bits_per_key);
        let (chunk_tx, mut chunk_rx) = mpsc::channel::<DbResult<crate::sstable::BuiltSst>>(8);
        let build_handle = tokio::task::spawn_blocking(move || -> DbResult<(bool, TouchedCatalogTenants)> {
            let (mut ops, mut builder, mut approx) = (ops, SstBuilder::new(blk_sz, bloom_bits), 0usize);
            let (mut tc, mut tcat, mut prev_key) = (false, TouchedCatalogTenants::default(), None::<Bytes>); for item in ops.by_ref() {
                let op = item?; let key = op.key().clone();
                if let Some(prev) = &prev_key && key <= *prev { return Err(DbError::Internal("streaming commit keys must be strictly ascending".into())); }
                record_meta_touch(&key, matches!(op, WriteOp::Put { .. }), &mut tc, &mut tcat);
                let val = match op { WriteOp::Put { value, .. } => EntryValue::Put(value), WriteOp::Delete { .. } => EntryValue::Delete };
                let ikey = encode_mvcc_key(&key, commit_ts); approx += ikey.len() + val.approx_len() + 16; builder.add(ikey, val)?; prev_key = Some(key);
                if approx >= chunk_cap && !builder.is_empty() {
                    let built = std::mem::replace(&mut builder, SstBuilder::new(blk_sz, bloom_bits)).finish()?; approx = 0;
                    if chunk_tx.blocking_send(Ok(built)).is_err() { return Ok((tc, tcat)); } } }
            drop(ops); if !builder.is_empty() { let _ = chunk_tx.blocking_send(Ok(builder.finish()?)); } Ok((tc, tcat)) });
        let (mut new_ssts, mut upload_err, mut in_flight, mut rx_open) = (Vec::new(), None::<DbError>, futures::stream::FuturesOrdered::new(), true);
        while rx_open || !in_flight.is_empty() { if let Err(e) = inner.check_unfenced() { upload_err = Some(e); break; }
            if in_flight.len() < 8 && rx_open { tokio::select! { biased;
                Some(done) = in_flight.next(), if !in_flight.is_empty() => match done { Ok(m) => new_ssts.push(m), Err(e) => { upload_err = Some(e); break; } },
                c = chunk_rx.recv() => match c {
                    Some(Ok(built)) => { let st = inner.core.store.clone(); in_flight.push_back(async move { write_built_sst(&st, 0, "l0", built, None).await }); }
                    Some(Err(e)) => { upload_err = Some(e); break; } None => rx_open = false }, } } else if let Some(done) = in_flight.next().await { match done { Ok(m) => new_ssts.push(m), Err(e) => { upload_err = Some(e); break; } } } }
        while let Some(done) = in_flight.next().await { if let Ok(m) = done { new_ssts.push(m); } }
        drop(chunk_rx); let build_res = build_handle.await.map_err(|e| DbError::Internal(format!("spill stream builder task failed: {e}")))?;
        let cleanup_err = |e: DbError, ssts: Vec<SstMeta>| async move { for s in &ssts { let _ = inner.core.store.delete(&s.path).await; } Err(e) };
        if let Some(e) = upload_err { return cleanup_err(e, new_ssts).await; }
        let (tc, tcat) = match build_res { Ok(f) => f, Err(e) => return cleanup_err(e, new_ssts).await };
        if let Err(e) = inner.check_unfenced() { return cleanup_err(e, new_ssts).await; }
        if new_ssts.is_empty() { return Ok(inner.core.visible_lsn.load(Ordering::Acquire)); }
        if resp_tx.is_closed() { return cleanup_err(DbError::Storage("streaming commit caller cancelled".into()), new_ssts).await; }
        // BUG-65: commit the WAL marker BEFORE publishing manifest SSTs under the manifest coordinator lock,
        // so WAL failure/fence/cancellation can NEVER leave aborted SSTs durably committed in any manifest.
        let uses_ep = inner.manifest_coord.backend().uses_epoch_paths();
        let wref = WalEntryRef { wal_seq: next_seq, writer_epoch: inner.writer_epoch, max_ts: commit_ts, commit_unix_ms: commit_ms, object_path: wal_object_path_for(&*inner.meta_backend, inner.writer_epoch, next_seq), is_fence_marker: false, content_digest: None };
        let precommit_started = Arc::new(AtomicBool::new(false));
        let precommit_flag = precommit_started.clone();
        let updated_m = match inner.manifest_coord.update_after(|next_mid| {
            let wref = wref.clone();
            let precommit_flag = precommit_flag.clone();
            async move {
                let marker = WalSegment { writer_epoch: inner.writer_epoch, wal_seq: next_seq, min_ts: commit_ts, max_ts: commit_ts, commit_unix_ms: commit_ms, is_fence_marker: false,
                    records: vec![TxnWalRecord { commit_ts, tenant_id, ops: Vec::new() }], dropped_tenants: Vec::new(), required_manifest_id: next_mid };
                let enc = marker.encode()?;
                precommit_flag.store(true, Ordering::Release);
                for attempt in 0..4u32 {
                    inner.check_unfenced()?;
                    match inner.meta_backend.commit_wal_segment(&wref, enc.clone(), inner.writer_epoch).await {
                        Ok(()) => { inner.check_unfenced()?; inner.wal_ring.push(next_seq, enc); return Ok(()); }
                        Err(ConditionalPutError::AlreadyExists) => { inner.fenced.store(true, Ordering::Release); inner.durable_notify.notify_waiters(); return Err(DbError::WriterFenced); }
                        Err(ConditionalPutError::Other(_)) if attempt < 3 => tokio::time::sleep(Duration::from_millis(10u64 << attempt)).await,
                        Err(ConditionalPutError::Other(e)) => { inner.fenced.store(true, Ordering::Release); inner.durable_notify.notify_waiters(); return Err(e); }
                    }
                }
                unreachable!()
            }
        }, |m| { m.l0_ssts.extend(new_ssts.clone()); m.record_flushed_wal(next_seq, commit_ts, commit_ms, uses_ep); }).await {
            Ok(m) => m,
            Err(e) => {
                // BUG-91: never delete uploaded SSTs after update_after (manifest may have committed on timeout);
                // fence primary if precommit started so next_seq is never reused.
                if precommit_started.load(Ordering::Acquire) {
                    inner.fenced.store(true, Ordering::Release);
                    inner.durable_notify.notify_waiters();
                }
                return Err(e);
            }
        };
        *wal_seq = next_seq; *last_commit_ms = commit_ms;
        let (l0_len, mid) = (updated_m.l0_ssts.len(), inner.install_manifest(updated_m));
        if durability == Durability::Sync { inner.max_sync_elr_lsn.fetch_max(commit_ts, Ordering::Release); }
        inner.core.bump_meta_epochs(tc, &tcat, false, commit_ts); inner.core.visible_lsn.store(commit_ts, Ordering::Release);
        inner.durable_wal_seq.fetch_max(next_seq, Ordering::AcqRel); inner.durable_lsn.fetch_max(commit_ts, Ordering::AcqRel);
        inner.readable_lsn.fetch_max(commit_ts, Ordering::Release); inner.durable_commit_ms.fetch_max(commit_ms, Ordering::AcqRel);
        inner.durable_notify.notify_waiters(); inner.emit_manifest_event(mid);
        inner.group_commit_batches.fetch_add(1, Ordering::Relaxed); inner.group_commit_txns.fetch_add(1, Ordering::Relaxed);
        if l0_len >= cfg.l0_compaction_trigger { inner.flush_notify.notify_one(); } Ok(commit_ts) }.await;
    if let Some(cb) = on_ordered {
        cb();
    }
    drop(permit);
    let ok_sync = res.is_ok() && durability == Durability::Sync;
    if resp_tx.send(res).is_ok() && ok_sync {
        inner.commit_queue.record_sync_confirmed(1);
    }
}
async fn run_group_commit_loop(
    inner: Arc<PrimaryInner>,
    mut wal_seq: u64,
    mut last_commit_ms: u64,
    mut rx: mpsc::UnboundedReceiver<CommitItem>,
) {
    let (mut deferred, mut ctrl, cfg) = (VecDeque::new(), PendingControls::new(), &inner.core.cfg);
    let (flush_window, mut last_sync_dispatch, mut last_sync_count, mut rel_rate, mut skip_linger) = (
        Duration::from_millis(cfg.group_commit_interval_ms.max(1)),
        None::<tokio::time::Instant>,
        0usize,
        2.0f64,
        0u8,
    );
    let (persist_tx, persist_rx) = mpsc::channel(4096);
    let persist_handle = tokio::spawn(wal_persist::run(inner.clone(), persist_rx));
    loop {
        if deferred.is_empty() {
            for d in ctrl.drains.drain(..) {
                let _ = persist_tx.send(PersistJob::Drain(d)).await;
            }
            for (tid, resp_tx) in ctrl.drops.drain(..) {
                let res: DbResult<()> = async {
                    drain_persister(&persist_tx).await?;
                    inner.check_unfenced()?;
                    let drop_lsn = inner
                        .core
                        .visible_lsn
                        .load(Ordering::Acquire)
                        .saturating_add(1);
                    wal_seq += 1;
                    last_commit_ms = last_commit_ms.max(now_unix_ms());
                    let seg = WalSegment {
                        writer_epoch: inner.writer_epoch,
                        wal_seq,
                        min_ts: drop_lsn,
                        max_ts: drop_lsn,
                        commit_unix_ms: last_commit_ms,
                        is_fence_marker: false,
                        records: vec![TxnWalRecord {
                            commit_ts: drop_lsn,
                            tenant_id: 0,
                            ops: Vec::new(),
                        }],
                        dropped_tenants: vec![(tid, drop_lsn)],
                        required_manifest_id: 0,
                    };
                    let encoded = persist_control_wal(&inner, &persist_tx, &seg).await?;
                    inner.core.apply_wal_drops(&[(tid, drop_lsn)]);
                    let mut dc = TouchedCatalogTenants::default();
                    dc.record(tid);
                    inner.core.bump_meta_epochs(true, &dc, false, drop_lsn);
                    inner.core.visible_lsn.store(drop_lsn, Ordering::Release);
                    match inner
                        .manifest_coord
                        .update(|m| {
                            m.dropped_tenants.entry(tid).or_insert(drop_lsn);
                        })
                        .await
                    {
                        Ok(m) => {
                            inner.check_unfenced()?;
                            let mid = inner.install_manifest(m);
                            inner.emit_manifest_event(mid);
                            inner.publish_durable_wal(
                                wal_seq,
                                drop_lsn,
                                last_commit_ms,
                                mid,
                                encoded,
                            );
                            Ok(())
                        }
                        Err(e) => {
                            let mid = inner.core.state.read().manifest.manifest_id;
                            inner.publish_durable_wal(
                                wal_seq,
                                drop_lsn,
                                last_commit_ms,
                                mid,
                                encoded,
                            );
                            inner.fenced.store(true, Ordering::Release);
                            inner.durable_notify.notify_waiters();
                            Err(e)
                        }
                    }
                }
                .await;
                let _ = resp_tx.send(res);
            }
            for (target, resp_tx) in ctrl.advances.drain(..) {
                let res: DbResult<Lsn> = async {
                    drain_persister(&persist_tx).await?;
                    inner.check_unfenced()?;
                    let cur = inner.core.visible_lsn.load(Ordering::Acquire);
                    if cur >= target {
                        return Ok(cur);
                    }
                    wal_seq += 1;
                    last_commit_ms = last_commit_ms.max(now_unix_ms());
                    let seg = WalSegment::fence_marker_at(
                        inner.writer_epoch,
                        wal_seq,
                        target,
                        last_commit_ms,
                    );
                    let encoded = persist_control_wal(&inner, &persist_tx, &seg).await?;
                    let mid = inner.core.state.read().manifest.manifest_id;
                    inner.core.visible_lsn.store(target, Ordering::Release);
                    inner.publish_durable_wal(wal_seq, target, last_commit_ms, mid, encoded);
                    Ok(target)
                }
                .await;
                let _ = resp_tx.send(res);
            }
            for req in ctrl.streams.drain(..) {
                handle_stream_commit(&inner, &persist_tx, &mut wal_seq, &mut last_commit_ms, req)
                    .await;
            }
        }
        let first = match deferred.pop_front() {
            Some(d) => d,
            None => match rx.try_recv() {
                Ok(it) => match ctrl.route(it) {
                    Some(r) => r,
                    None => continue,
                },
                Err(_) => match rx.recv().await {
                    Some(it) => match ctrl.route(it) {
                        Some(r) => r,
                        None => continue,
                    },
                    None => break,
                },
            },
        };
        let (collection_started, mut prev_wait_us, mut ready_after, mut sample_slots) =
            (Instant::now(), 0u64, 0usize, 0usize);
        let (mut batch, mut batch_bytes, mut tenant_bytes) =
            (Vec::with_capacity(32), 0usize, HashMap::new());
        let local_sync = cfg.local_append_wal && cfg.adaptive_group_commit;
        if local_sync
            && first.durability == Durability::Sync
            && deferred.is_empty()
            && ctrl.is_empty()
            && inner.durable_wal_seq.load(Ordering::Acquire) < wal_seq
        {
            let _ = tokio::time::timeout(
                flush_window.min(Duration::from_millis(5)),
                inner.wait_atomic_ge(&inner.durable_wal_seq, wal_seq),
            )
            .await;
        }
        try_add_to_batch(
            first,
            &mut batch,
            &mut batch_bytes,
            &mut tenant_bytes,
            &mut deferred,
            cfg.group_commit_tenant_max_bytes,
        );
        // BUG-65: while control ops are pending, drain already-deferred requests without refilling `deferred` from `rx`
        // so single-tenant overflow traffic can never starve flush/shutdown/drop/advance/stream ops.
        while batch.len() < 256 && batch_bytes < cfg.group_commit_max_bytes {
            let Some(req) = deferred.pop_front().or_else(|| {
                ctrl.is_empty()
                    .then(|| rx.try_recv().ok().and_then(|it| ctrl.route(it)))
                    .flatten()
            }) else {
                break;
            };
            if !try_add_to_batch(
                req,
                &mut batch,
                &mut batch_bytes,
                &mut tenant_bytes,
                &mut deferred,
                cfg.group_commit_tenant_max_bytes,
            ) {
                break;
            }
        }
        let voter_batching =
            cfg.replicated_wal && cfg.adaptive_group_commit && cfg.wal_voters.is_some();
        let target = if local_sync {
            8
        } else if cfg.replicated_wal && cfg.adaptive_group_commit && !voter_batching {
            32
        } else {
            256
        };
        if batch.len() < target
            && !batch.iter().all(|r| r.durability == Durability::Async)
            && deferred.is_empty()
            && ctrl.is_empty()
            && batch.len() < 256
            && batch_bytes < cfg.group_commit_max_bytes
        {
            let (now, mut drain_after, mut voter_wait) = (tokio::time::Instant::now(), false, None);
            let (mut deadline, linger) = if cfg.adaptive_group_commit {
                let interval = flush_window.min(Duration::from_millis(5));
                let mut dl = last_sync_dispatch.map_or(now, |l| l + interval);
                let out = wal_seq.saturating_sub(inner.durable_wal_seq.load(Ordering::Acquire));
                if voter_batching {
                    drain_after = true;
                    dl = now;
                    if out >= 2 {
                        voter_wait = Some(wal_seq - 1);
                        dl = now + (interval * 10).min(Duration::from_millis(20));
                    } else if batch.len() < 8
                        && last_sync_count < 8
                        // Item 1: dispatch serial c=1 writes immediately without artificial 2ms
                        // linger; only coalesce when concurrent demand is present.
                        && (out > 0 || batch.len() > 1 || last_sync_count > 1 || !rx.is_empty())
                        && let Some(last) = last_sync_dispatch
                    {
                        dl = last + interval.min(Duration::from_millis(2));
                    }
                    ready_after = batch.len() + rx.len();
                } else if cfg.replicated_wal {
                    drain_after = true;
                    if out > 0 {
                        let s = Instant::now();
                        let _ = tokio::time::timeout(
                            (interval * 10).min(Duration::from_millis(20)),
                            inner.wait_atomic_ge(&inner.durable_wal_seq, wal_seq),
                        )
                        .await;
                        prev_wait_us = s.elapsed().as_micros() as u64;
                    }
                    ready_after = batch.len() + rx.len();
                    let burst = last_sync_count + ready_after >= target * 3 / 4;
                    let coalesced = out > 0
                        && ready_after > 1
                        && inner.durable_wal_seq.load(Ordering::Acquire) >= wal_seq;
                    let idle = out == 0 && last_sync_count <= 1 && dl <= now;
                    let lg = if burst && coalesced && ready_after < target && skip_linger > 0 {
                        skip_linger -= 1;
                        Duration::ZERO
                    } else if burst {
                        if coalesced {
                            sample_slots = last_sync_count.min(target.saturating_sub(ready_after));
                        }
                        interval.min(Duration::from_millis(2))
                    } else if coalesced || idle {
                        Duration::ZERO
                    } else {
                        Duration::from_micros(400)
                    };
                    dl = tokio::time::Instant::now() + lg;
                } else if !local_sync && out > 0 {
                    drain_after = inner.meta_backend.uses_epoch_paths();
                    let budget = if cfg.wal_upload_concurrency > 1 && out > 1 {
                        (interval * 2).min(Duration::from_millis(5))
                    } else {
                        interval
                    };
                    if let Ok(Ok(())) = tokio::time::timeout(
                        budget,
                        inner.wait_atomic_ge(&inner.durable_wal_seq, wal_seq),
                    )
                    .await
                    {
                        dl = dl.max(tokio::time::Instant::now() + Duration::from_micros(350));
                    }
                }
                (dl, interval)
            } else {
                (
                    now + flush_window.min(Duration::from_micros(1200)),
                    Duration::from_micros(180),
                )
            };
            while batch.len() < target && batch_bytes < cfg.group_commit_max_bytes {
                let now = tokio::time::Instant::now();
                let item = if let Some(t) = voter_wait
                    && now < deadline
                {
                    tokio::select! { biased;
                    _ = inner.wait_atomic_ge(&inner.durable_wal_seq, t) => { deadline = tokio::time::Instant::now(); rx.try_recv().ok() }
                    it = rx.recv() => it, _ = tokio::time::sleep_until(deadline) => None }
                } else if now < deadline {
                    tokio::time::timeout((deadline - now).min(linger), rx.recv())
                        .await
                        .ok()
                        .flatten()
                } else if drain_after {
                    rx.try_recv().ok()
                } else {
                    None
                };
                let Some(it) = item else {
                    break;
                };
                let Some(req) = ctrl.route(it) else {
                    break;
                };
                if !try_add_to_batch(
                    req,
                    &mut batch,
                    &mut batch_bytes,
                    &mut tenant_bytes,
                    &mut deferred,
                    cfg.group_commit_tenant_max_bytes,
                ) {
                    break;
                }
                while ctrl.is_empty()
                    && batch.len() < 256
                    && batch_bytes < cfg.group_commit_max_bytes
                {
                    let Ok(it) = rx.try_recv() else {
                        break;
                    };
                    let Some(m) = ctrl.route(it) else {
                        break;
                    };
                    if !try_add_to_batch(
                        m,
                        &mut batch,
                        &mut batch_bytes,
                        &mut tenant_bytes,
                        &mut deferred,
                        cfg.group_commit_tenant_max_bytes,
                    ) {
                        break;
                    }
                }
                if !deferred.is_empty() || !ctrl.is_empty() {
                    break;
                }
            }
            if voter_wait.is_some() {
                prev_wait_us = now.elapsed().as_micros() as u64;
                ready_after = batch.len() + rx.len();
            }
        }
        if inner.check_unfenced().is_err() {
            for r in batch {
                if let Some(cb) = r.on_ordered {
                    cb();
                }
                let _ = r.resp_tx.send(Err(DbError::WriterFenced));
            }
            continue;
        }
        let coll_us = collection_started.elapsed().as_micros() as u64;
        if sample_slots > 0
            && let Some(sent) = last_sync_dispatch
        {
            let (joined, extra_us) = (
                batch.len().saturating_sub(ready_after).min(sample_slots),
                coll_us.saturating_sub(prev_wait_us).max(1),
            );
            let prior_us = sent.elapsed().as_micros().saturating_sub(extra_us as u128);
            let ratio = (joined as f64 * prior_us as f64) / (ready_after as f64 * extra_us as f64);
            rel_rate += (ratio.min(2.0) - rel_rate) * 0.25;
            if rel_rate < 0.75 {
                skip_linger = 7;
            } else if rel_rate < 1.0 {
                skip_linger = 3;
            }
        }
        let mut live = Vec::with_capacity(batch.len());
        for r in batch {
            if r.resp_tx.is_closed() {
                if let Some(cb) = r.on_ordered {
                    cb();
                }
            } else {
                live.push(r);
            }
        }
        if live.is_empty() {
            continue;
        }
        wal_seq += 1;
        last_commit_ms = last_commit_ms.max(now_unix_ms());
        let base_ts = inner.core.visible_lsn.load(Ordering::Acquire);
        let (mut cur_ts, mut records, mut sync_w, mut async_w, mut elr_cbs, mut permits) = (
            base_ts,
            Vec::with_capacity(live.len()),
            Vec::new(),
            Vec::new(),
            Vec::with_capacity(live.len()),
            Vec::with_capacity(live.len()),
        );
        for req in live {
            cur_ts += 1;
            records.push(TxnWalRecord {
                commit_ts: cur_ts,
                tenant_id: req.tenant_id,
                ops: req.ops,
            });
            req.permit.record_dequeued();
            permits.push(req.permit);
            if let Some(cb) = req.on_ordered {
                elr_cbs.push(cb);
            }
            if req.durability == Durability::Async {
                async_w.push((req.resp_tx, cur_ts));
            } else {
                sync_w.push((req.resp_tx, cur_ts));
            }
        }
        let seg = WalSegment {
            writer_epoch: inner.writer_epoch,
            wal_seq,
            min_ts: base_ts + 1,
            max_ts: cur_ts,
            commit_unix_ms: last_commit_ms,
            is_fence_marker: false,
            records,
            dropped_tenants: Vec::new(),
            required_manifest_id: 0,
        };
        let wref = WalEntryRef {
            wal_seq,
            writer_epoch: inner.writer_epoch,
            max_ts: cur_ts,
            commit_unix_ms: last_commit_ms,
            object_path: wal_object_path_for(&*inner.meta_backend, inner.writer_epoch, wal_seq),
            is_fence_marker: false,
            content_digest: None,
        };
        if sync_w.is_empty() {
            let (freeze, mid) = apply_memtable_only(&inner, &seg, cur_ts, false);
            for cb in elr_cbs {
                cb();
            }
            if persist_tx
                .send(PersistJob::Wal(PendingWal {
                    wref,
                    seg: Some(Box::new(seg)),
                    encoded: None,
                    manifest_id: mid,
                    sync_waiters: Vec::new(),
                    ack: None,
                    permits,
                }))
                .await
                .is_err()
            {
                inner.fenced.store(true, Ordering::Release);
                inner.durable_notify.notify_waiters();
                for (tx, _) in async_w {
                    let _ = tx.send(Err(DbError::Internal("wal persister closed".into())));
                }
                continue;
            }
            if freeze {
                inner.flush_notify.notify_one();
            }
            for (tx, ts) in async_w {
                let _ = tx.send(Ok(ts));
            }
            continue;
        }
        let started = Instant::now();
        let encoded = seg.encode();
        inner.commit_queue.record_encode(started);
        let encoded = match encoded {
            Ok(b) => b,
            Err(e) => {
                wal_seq -= 1;
                for cb in elr_cbs {
                    cb();
                }
                for (tx, _) in sync_w.into_iter().chain(async_w) {
                    let _ = tx.send(Err(e.clone()));
                }
                continue;
            }
        };
        let (freeze, mid) = apply_memtable_only(&inner, &seg, cur_ts, true);
        for cb in elr_cbs {
            cb();
        }
        last_sync_count = seg.records.len();
        last_sync_dispatch = Some(tokio::time::Instant::now());
        if cfg.replicated_wal
            && cfg.wal_voters.is_some()
            && inner.check_unfenced().is_ok()
            && let Some(log) = inner.meta_backend.replicated_backend()
        {
            log.stage(&wref, encoded.clone(), inner.writer_epoch);
        }
        if let Err(mpsc::error::SendError(PersistJob::Wal(PendingWal { sync_waiters, .. }))) =
            persist_tx
                .send(PersistJob::Wal(PendingWal {
                    wref,
                    seg: None,
                    encoded: Some(encoded),
                    manifest_id: mid,
                    sync_waiters: sync_w,
                    ack: None,
                    permits,
                }))
                .await
        {
            inner.fenced.store(true, Ordering::Release);
            inner.durable_notify.notify_waiters();
            for (tx, _) in sync_waiters.into_iter().chain(async_w) {
                let _ = tx.send(Err(DbError::Internal("wal persister closed".into())));
            }
            continue;
        }
        if freeze {
            inner.flush_notify.notify_one();
        }
        for (tx, ts) in async_w {
            let _ = tx.send(Ok(ts));
        }
    }
    for (_, tx) in ctrl.advances {
        let _ = tx.send(Err(DbError::Storage(
            "group commit sequencer closed".into(),
        )));
    }
    for s in ctrl.streams {
        if let Some(cb) = s.on_ordered {
            cb();
        }
        let _ = s.resp_tx.send(Err(DbError::Storage(
            "group commit sequencer closed".into(),
        )));
    }
    for (_, tx) in ctrl.drops {
        let _ = tx.send(Err(DbError::Storage(
            "group commit sequencer closed".into(),
        )));
    }
    for d in ctrl.drains {
        let _ = persist_tx.send(PersistJob::Drain(d)).await;
    }
    drop(persist_tx);
    let _ = persist_handle.await;
}
async fn run_background_gc(weak: std::sync::Weak<PrimaryInner>) {
    let mut next_wal_scan = Instant::now();
    loop {
        tokio::time::sleep(Duration::from_secs(30)).await;
        let Some(inner) = weak.upgrade() else {
            return;
        };
        if inner.shutdown.load(Ordering::Acquire) || inner.check_unfenced().is_err() {
            return;
        }
        let Ok(_g) = inner.gc_lock.try_lock() else {
            continue;
        };
        let grace = inner.core.cfg.gc_grace_period_secs;
        let scan_wal = !inner.meta_backend.uses_epoch_paths() || Instant::now() >= next_wal_scan;
        let on_m = |u: Manifest| {
            inner.emit_manifest_event(inner.install_manifest(u));
        };
        let wal_gc = if !scan_wal {
            WalGc::Skip
        } else if inner.core.cfg.replicated_wal {
            WalGc::Paced
        } else {
            WalGc::Full
        };
        if run_gc_cycle(
            &inner.core.store,
            &inner.manifest_coord,
            grace,
            &on_m,
            wal_gc,
        )
        .await
        .is_ok()
            && scan_wal
        {
            next_wal_scan = Instant::now() + Duration::from_secs(grace.clamp(30, 300));
        }
    }
}
async fn run_background_flush_compaction(weak: std::sync::Weak<PrimaryInner>, notify: Arc<Notify>) {
    loop {
        let _ = tokio::time::timeout(Duration::from_secs(30), notify.notified()).await;
        let Some(inner) = weak.upgrade() else {
            return;
        };
        if inner.shutdown.load(Ordering::Acquire) || inner.check_unfenced().is_err() {
            return;
        }
        if let Err(e) = inner.drain_immutables_fifo(true).await
            && !matches!(e, DbError::WriterFenced)
        {
            tracing::error!("memtable flush failed: {e}");
        }
    }
}
macro_rules! impl_core_meta_methods {
    ($($f:ident).+) => {
        fn visible_lsn(&self) -> Lsn {
            self.$($f).+.visible_lsn.load(Ordering::Acquire)
        }
        fn cluster_meta_epoch(&self) -> u64 {
            self.$($f).+.cluster_meta_epoch.load(Ordering::Acquire)
        }
        fn cluster_meta_lsn(&self) -> Lsn {
            self.$($f).+.cluster_meta_lsn.load(Ordering::Acquire)
        }
        fn catalog_meta_epoch(&self) -> u64 {
            self.$($f).+.catalog_meta_epoch.load(Ordering::Acquire)
        }
        fn catalog_meta_lsn(&self) -> Lsn {
            self.$($f).+.catalog_meta_lsn.load(Ordering::Acquire)
        }
        fn tenant_catalog_meta(&self, tid: TenantId) -> (u64, Lsn) {
            self.$($f).+.tenant_catalog_meta(tid)
        }
        fn min_retained_gc_ts(&self) -> Lsn {
            self.$($f).+.state.read().manifest.min_retained_gc_ts
        }
        fn approx_range_entries(&self, s: &[u8], e: &[u8]) -> u64 {
            self.$($f).+.approx_range_entries(s, e)
        }
        fn pinned_snapshots(&self) -> Vec<(String, Lsn)> {
            self.$($f)
                .+
                .state
                .read()
                .manifest
                .pinned_snapshots
                .iter()
                .map(|(k, &v)| (k.clone(), v))
                .collect()
        }
        fn tenant_storage_bytes(&self, tid: TenantId) -> u64 {
            self.$($f).+.tenant_storage_bytes(tid)
        }
        fn all_tenant_storage_bytes(&self) -> HashMap<TenantId, u64> {
            self.$($f).+.all_tenant_storage_bytes()
        }
        fn lock_table(&self) -> Option<&Arc<CellLockTable>> {
            Some(&self.$($f).+.lock_table)
        }
        fn safe_ts(&self) -> u64 {
            self.$($f).+.safe_ts.load(Ordering::Acquire)
        }
        fn set_safe_ts(&self, ts: u64) {
            self.$($f).+.safe_ts.fetch_max(ts, Ordering::AcqRel);
        }
        fn advance_replica_safe_ts(&self, ts: u64, required_primary_lsn: Lsn) -> bool {
            let vis = self.$($f).+.visible_lsn.load(Ordering::Acquire);
            if vis < required_primary_lsn {
                return false;
            }
            let eff = self.$($f).+.lock_table.compute_safe_ts(ts);
            self.$($f).+.safe_ts.fetch_max(eff, Ordering::AcqRel);
            true
        }
        fn global_gc_safepoint(&self) -> u64 {
            self.$($f).+.global_gc_safepoint.load(Ordering::Acquire)
        }
        fn set_global_gc_safepoint(&self, ts: u64) {
            self.$($f).+.global_gc_safepoint.fetch_max(ts, Ordering::AcqRel);
        }
    };
}
#[async_trait]
impl StorageEngine for PrimaryStorage {
    impl_core_meta_methods!(inner.core);
    fn durable_lsn(&self) -> Lsn {
        self.inner.durable_lsn.load(Ordering::Acquire)
    }
    fn readable_lsn(&self) -> Option<Lsn> {
        self.inner
            .core
            .cfg
            .readable_snapshots
            .then(|| self.inner.readable_lsn.load(Ordering::Acquire))
    }
    fn check_readable_snapshot(&self) -> DbResult<()> {
        self.inner.check_unfenced()
    }
    fn writer_epoch(&self) -> Epoch {
        self.inner.writer_epoch
    }
    fn is_read_only(&self) -> bool {
        false
    }
    fn set_snapshot_watermark(&self, p: WatermarkFn) {
        *self.inner.watermark_fn.write() = Some(p);
    }
    async fn get_raw_with_ts(&self, k: &[u8], ts: Lsn) -> DbResult<Option<(Lsn, Bytes)>> {
        self.inner.check_unfenced()?;
        self.inner.core.read_point(k, ts).await
    }
    async fn get_raw(&self, k: &[u8], ts: Lsn) -> DbResult<Option<Bytes>> {
        self.inner.check_unfenced()?;
        Ok(self.inner.core.read_point(k, ts).await?.map(|(_, v)| v))
    }
    async fn multi_get_raw(&self, keys: &[Bytes], ts: Lsn) -> DbResult<Vec<Option<Bytes>>> {
        self.inner.check_unfenced()?;
        self.inner.core.read_points_batch(keys, ts).await
    }
    async fn count_existing_raw(&self, sorted_keys: &[Bytes], ts: Lsn) -> DbResult<u64> {
        self.inner.check_unfenced()?;
        self.inner.core.count_existing_sorted(sorted_keys, ts).await
    }
    fn try_count_memtable_sorted(&self, sorted_keys: &[&[u8]], ts: Lsn) -> Option<u64> {
        (!self.is_fenced())
            .then(|| self.inner.core.try_count_memtable_sorted(sorted_keys, ts))
            .flatten()
    }
    fn try_visit_memtable_puts(
        &self,
        s: &[u8],
        e: &[u8],
        ts: Lsn,
        f: &mut dyn FnMut(&[u8], &Bytes) -> DbResult<bool>,
    ) -> Option<DbResult<()>> {
        (!self.is_fenced())
            .then(|| self.inner.core.try_visit_memtable_puts(s, e, ts, f))
            .flatten()
    }
    async fn visit_raw_puts(
        &self,
        s: &[u8],
        e: &[u8],
        ts: Lsn,
        f: &mut (dyn for<'a, 'b> FnMut(&'a [u8], &'b Bytes) -> DbResult<bool> + Send),
    ) -> DbResult<()> {
        self.inner.check_unfenced()?;
        self.inner.core.visit_puts(s, e, ts, f).await
    }
    async fn get_latest_commit_ts(&self, k: &[u8], ts: Lsn) -> DbResult<Option<Lsn>> {
        self.inner.check_unfenced()?;
        Ok(self.inner.core.read_entry(k, ts).await?.map(|(t, _)| t))
    }
    async fn scan_raw(&self, s: &[u8], e: &[u8], ts: Lsn) -> DbResult<Vec<(Bytes, Bytes)>> {
        self.inner.check_unfenced()?;
        self.inner.core.scan_range_limit(s, e, ts, None).await
    }
    async fn scan_raw_limit(
        &self,
        s: &[u8],
        e: &[u8],
        ts: Lsn,
        limit: usize,
    ) -> DbResult<Vec<(Bytes, Bytes)>> {
        self.inner.check_unfenced()?;
        self.inner
            .core
            .scan_range_limit(s, e, ts, Some(limit))
            .await
    }
    async fn scan_raw_budgeted(
        &self,
        s: &[u8],
        e: &[u8],
        ts: Lsn,
        max_rows: usize,
        max_bytes: usize,
    ) -> DbResult<ScanPage> {
        self.inner.check_unfenced()?;
        self.inner
            .core
            .scan_range_budgeted(s, e, ts, max_rows, max_bytes)
            .await
    }
    async fn scan_raw_ordered(
        &self,
        s: &[u8],
        e: &[u8],
        ts: Lsn,
        limit: Option<usize>,
        reverse: bool,
    ) -> DbResult<Vec<(Bytes, Bytes)>> {
        self.inner.check_unfenced()?;
        self.inner
            .core
            .scan_range_ordered(s, e, ts, limit, reverse)
            .await
    }
    async fn scan_changes_since(
        &self,
        s: &[u8],
        e: &[u8],
        a: Lsn,
        u: Lsn,
    ) -> DbResult<Vec<(Bytes, Option<Bytes>)>> {
        self.inner.check_unfenced()?;
        self.inner.core.scan_changes_since(s, e, a, u).await
    }
    async fn wait_for_lsn(&self, min_lsn: Lsn, _t: Duration) -> DbResult<Lsn> {
        self.inner.check_unfenced()?;
        let cur = self.visible_lsn();
        if min_lsn > cur {
            Err(DbError::ReplicaStale {
                local_lsn: cur,
                required_lsn: min_lsn,
            })
        } else {
            Ok(cur)
        }
    }
    async fn commit_batch(
        &self,
        tid: TenantId,
        ops: Vec<WriteOp>,
        dur: Durability,
    ) -> DbResult<Lsn> {
        self.commit_batch_elr(tid, ops, dur, None).await
    }
    async fn commit_batch_elr(
        &self,
        tid: TenantId,
        ops: Vec<WriteOp>,
        dur: Durability,
        on_ordered: Option<ElrReleaseFn>,
    ) -> DbResult<Lsn> {
        self.inner.check_writable()?;
        self.inner.check_write_backpressure().await?;
        let approx_bytes = ops.iter().map(WriteOp::approx_bytes).sum::<usize>().max(1);
        let permit = self.inner.commit_queue.admit(tid, approx_bytes)?;
        let (resp_tx, resp_rx) = oneshot::channel();
        self.commit_tx
            .send(CommitItem::Req(CommitRequest {
                tenant_id: tid,
                ops,
                approx_bytes,
                durability: dur,
                on_ordered,
                resp_tx,
                permit,
            }))
            .map_err(|_| DbError::Storage("group commit sequencer closed".into()))?;
        let ts = resp_rx
            .await
            .map_err(|_| DbError::Storage("group commit waiter dropped".into()))??;
        if dur == Durability::Async {
            self.ensure_external_read_durable(ts).await?;
            self.inner.readable_lsn.fetch_max(ts, Ordering::Release);
        }
        Ok(ts)
    }
    async fn commit_stream_elr(
        &self,
        tid: TenantId,
        ops: WriteOpStream,
        dur: Durability,
        on_ordered: Option<ElrReleaseFn>,
    ) -> DbResult<Lsn> {
        self.inner.check_writable()?;
        self.inner.check_write_backpressure().await?;
        let permit = self.inner.commit_queue.admit(
            tid,
            self.inner
                .core
                .cfg
                .memtable_size_bytes
                .clamp(256 * 1024, 8 * 1024 * 1024),
        )?;
        let (resp_tx, resp_rx) = oneshot::channel();
        self.commit_tx
            .send(CommitItem::StreamReq(StreamCommitRequest {
                tenant_id: tid,
                ops,
                durability: dur,
                on_ordered,
                resp_tx,
                permit,
            }))
            .map_err(|_| DbError::Storage("group commit sequencer closed".into()))?;
        resp_rx
            .await
            .map_err(|_| DbError::Storage("group commit waiter dropped".into()))?
    }
    async fn ensure_external_read_durable(&self, read_ts: Lsn) -> DbResult<()> {
        self.inner.check_unfenced()?;
        let target = read_ts.min(self.inner.max_sync_elr_lsn.load(Ordering::Acquire));
        if self.inner.durable_lsn.load(Ordering::Acquire) >= target {
            return Ok(());
        }
        let s = Instant::now();
        let r = self
            .inner
            .wait_atomic_ge(&self.inner.durable_lsn, target)
            .await;
        self.inner.commit_queue.record_durability_wait(s);
        r
    }
    async fn advance_lsn_at_least(&self, min_lsn: Lsn) -> DbResult<Lsn> {
        self.inner.check_writable()?;
        let cur = self.durable_lsn();
        if cur >= min_lsn {
            return Ok(cur);
        }
        let (resp_tx, resp_rx) = oneshot::channel();
        self.commit_tx
            .send(CommitItem::AdvanceLsn { min_lsn, resp_tx })
            .map_err(|_| DbError::Storage("group commit sequencer closed".into()))?;
        resp_rx
            .await
            .map_err(|_| DbError::Storage("group commit waiter dropped".into()))?
    }
    async fn drop_tenant(&self, tid: TenantId) -> DbResult<()> {
        self.inner.check_writable()?;
        let (resp_tx, resp_rx) = oneshot::channel();
        self.commit_tx
            .send(CommitItem::DropTenant { tid, resp_tx })
            .map_err(|_| DbError::Storage("group commit sequencer closed".into()))?;
        resp_rx
            .await
            .map_err(|_| DbError::Storage("group commit waiter dropped".into()))?
    }
    // BUG-21 & BUG-26: enforce lease fence & atomically reject pinning below compacted GC watermark.
    async fn pin_snapshot(&self, name: String, lsn: Lsn) -> DbResult<()> {
        self.inner.check_writable()?;
        let mut gc_wm = 0u64;
        let Some(u) = self
            .inner
            .manifest_coord
            .try_update(|m| {
                if lsn < m.min_retained_gc_ts {
                    gc_wm = m.min_retained_gc_ts;
                    return false;
                }
                m.pinned_snapshots.insert(name, lsn);
                true
            })
            .await?
        else {
            return Err(DbError::Storage(format!(
                "cannot pin snapshot at lsn {lsn} < compacted GC watermark {gc_wm}"
            )));
        };
        self.inner.install_manifest(u);
        Ok(())
    }
    async fn unpin_snapshot(&self, name: &str) -> DbResult<()> {
        self.inner.check_unfenced()?;
        self.inner.install_manifest(
            self.inner
                .manifest_coord
                .update(|m| {
                    m.pinned_snapshots.remove(name);
                })
                .await?,
        );
        Ok(())
    }
    async fn clear_orphan_pins(&self, prefixes: &[&str]) -> DbResult<usize> {
        self.inner.check_unfenced()?;
        let (mut removed, pfx): (usize, Vec<String>) =
            (0, prefixes.iter().map(|s| (*s).to_string()).collect());
        let u = self
            .inner
            .manifest_coord
            .update(|m| {
                let b = m.pinned_snapshots.len();
                m.pinned_snapshots
                    .retain(|k, _| !pfx.iter().any(|p| k.starts_with(p)));
                removed = b - m.pinned_snapshots.len();
            })
            .await?;
        self.inner.install_manifest(u);
        Ok(removed)
    }
    async fn flush_memtable(&self) -> DbResult<()> {
        self.inner.check_unfenced()?;
        let (done_tx, done_rx) = oneshot::channel();
        if self.commit_tx.send(CommitItem::Drain(done_tx)).is_ok() {
            let _ = done_rx.await;
        }
        let (snap_seq, snap_lsn, snap_ms) = self.inner.freeze_active();
        self.inner.drain_immutables_fifo(false).await?;
        let need_adv = || {
            let g = self.inner.core.state.read();
            snap_seq > g.manifest.last_flushed_wal_seq || snap_lsn > g.manifest.last_flushed_ts
        };
        if need_adv() {
            let _fg = self.inner.flush_lock.lock().await;
            self.inner.check_unfenced()?;
            if need_adv() {
                let uses_ep = self.inner.manifest_coord.backend().uses_epoch_paths();
                let u = self
                    .inner
                    .manifest_coord
                    .update(|m| m.record_flushed_wal(snap_seq, snap_lsn, snap_ms, uses_ep))
                    .await?;
                self.inner
                    .emit_manifest_event(self.inner.install_manifest(u));
            }
        }
        Ok(())
    }
    async fn compact_now(&self, safe_gc_ts: Lsn) -> DbResult<()> {
        self.inner.check_unfenced()?;
        self.flush_memtable().await?;
        {
            let _cg = self.inner.compaction_lock.lock().await;
            self.inner.check_unfenced()?;
            let (cancel, on_m) = (
                || self.inner.compaction_cancelled(),
                |u: Manifest| {
                    self.inner
                        .emit_manifest_event(self.inner.install_manifest(u));
                },
            );
            let ctx = self.inner.compaction_ctx(&cancel, &on_m);
            let _ = compact_l0_to_l1_with_ctx(&ctx, self.inner.effective_gc_ts(safe_gc_ts), true)
                .await?;
        }
        let _gcg = self.inner.gc_lock.lock().await;
        self.inner.check_unfenced()?;
        let on_m = |u: Manifest| {
            self.inner
                .emit_manifest_event(self.inner.install_manifest(u));
        };
        let _ = run_gc_cycle(
            &self.inner.core.store,
            &self.inner.manifest_coord,
            self.inner.core.cfg.gc_grace_period_secs,
            &on_m,
            WalGc::Full,
        )
        .await;
        Ok(())
    }
    fn metrics_snapshot(&self) -> StorageMetricsSnapshot {
        let mut m = self.inner.core.base_metrics(
            self.durable_lsn(),
            self.inner.writer_epoch,
            self.inner.group_commit_batches.load(Ordering::Relaxed),
            self.inner.group_commit_txns.load(Ordering::Relaxed),
            0,
        );
        m.readable_lsn = self.inner.readable_lsn.load(Ordering::Acquire);
        m.wal_commit = self.inner.commit_queue.snapshot();
        m
    }
}
pub struct ReplicaStorage {
    core: LsmCore,
    meta_backend: Arc<dyn MetadataCommitBackend>,
    last_wal_seq: AtomicU64,
    writer_epoch: AtomicU64,
    lsn_notify: Notify,
    sync_lock: AsyncMutex<()>,
    pushed_wal_applied: AtomicU64,
    shutdown_tx: watch::Sender<bool>,
}
impl Drop for ReplicaStorage {
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(true);
    }
}
impl ReplicaStorage {
    pub async fn open(cfg: StorageConfig) -> DbResult<Arc<Self>> {
        if cfg.local_append_wal {
            return Err(DbError::Storage(
                "local append WAL requires a private primary".into(),
            ));
        }
        let store = ObjectStoreClient::new(&cfg.object_store)?;
        let meta = build_metadata_backend(&cfg.coordinator, store.clone()).await?;
        Self::open_with_backends(cfg, store, meta).await
    }
    pub async fn open_with_backends(
        cfg: StorageConfig,
        store: ObjectStoreClient,
        meta: Arc<dyn MetadataCommitBackend>,
    ) -> DbResult<Arc<Self>> {
        if cfg.replicated_wal
            && (meta.replicated_backend().is_none() || cfg.wal_upload_concurrency != 1)
        {
            return Err(DbError::Storage(
                "replicated WAL requires etcd full with wal_upload_concurrency=1".into(),
            ));
        }
        let cache = TieredCache::new(cfg.block_cache_bytes, cfg.local_disk_cache_dir.clone());
        let (mut manifest, mut active, mut last_wal_seq, mut replay_ts) = (
            Manifest::empty_replica(),
            Arc::new(MemTable::for_storage(&cfg)),
            0u64,
            0u64,
        );
        for attempt in 0..3 {
            manifest = meta
                .load_latest_manifest()
                .await?
                .unwrap_or_else(Manifest::empty_replica);
            active = Arc::new(MemTable::for_storage(&cfg));
            let (seq, ts, _, _, hit_gap, drops) = replay_wals_after(
                &store,
                &*meta,
                &active,
                manifest.last_flushed_wal_seq,
                None,
                Some(manifest.manifest_id),
                attempt < 2,
            )
            .await?;
            manifest.merge_drops(drops);
            last_wal_seq = seq;
            replay_ts = ts;
            if !hit_gap {
                break;
            }
        }
        let (vis, ep, poll_ms, (shutdown_tx, mut shutdown_rx)) = (
            manifest.last_flushed_ts.max(replay_ts),
            manifest.writer_epoch,
            cfg.replica_poll_interval_ms.max(10),
            watch::channel(false),
        );
        let mut watch_rx = meta
            .watch_metadata_notify(shutdown_rx.clone())
            .await
            .ok()
            .flatten();
        let core = LsmCore::new(cfg, store, cache, active, manifest, vis);
        core.hydrate_locks_from_lsm(vis).await;
        let replica = Arc::new(Self {
            core,
            meta_backend: meta,
            last_wal_seq: AtomicU64::new(last_wal_seq),
            writer_epoch: AtomicU64::new(ep),
            lsn_notify: Notify::new(),
            sync_lock: AsyncMutex::new(()),
            pushed_wal_applied: AtomicU64::new(0),
            shutdown_tx,
        });
        let prefer_push = (replica.core.cfg.replicated_wal
            || replica.core.cfg.wal_upload_concurrency > 1)
            && replica.meta_backend.uses_epoch_paths();
        let bg = Arc::downgrade(&replica);
        tokio::spawn(async move {
            let mut t = tokio::time::interval(Duration::from_millis(poll_ms));
            t.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut obs_pushes = 0;
            loop {
                tokio::select! {
                res = shutdown_rx.changed() => if res.is_err() || *shutdown_rx.borrow() { break; },
                ev = async { if let Some(rx) = watch_rx.as_mut() { rx.recv().await } else { std::future::pending::<Option<()>>().await } } => {
                    if ev.is_none() { watch_rx = None; continue; }
                    if prefer_push { let Some(r) = bg.upgrade() else { break; }; let p = r.pushed_wal_applied.load(Ordering::Relaxed);
                        if r.core.cfg.replicated_wal && p != obs_pushes { if poll_ms > 50 { obs_pushes = p; } continue; }
                        let before = r.last_wal_seq.load(Ordering::Acquire); tokio::time::sleep(Duration::from_millis(4)).await;
                        if r.last_wal_seq.load(Ordering::Acquire) > before { if poll_ms > 50 { obs_pushes = r.pushed_wal_applied.load(Ordering::Relaxed); } continue; } } }
                _ = t.tick() => {} }
                let Some(r) = bg.upgrade() else {
                    break;
                };
                let pushed = r.pushed_wal_applied.load(Ordering::Relaxed);
                let streaming = r.core.cfg.replicated_wal && pushed != obs_pushes;
                obs_pushes = pushed;
                if prefer_push
                    && let Ok(Some((mid, seq))) = r.meta_backend.metadata_heads().await
                    && mid <= r.core.state.read().manifest.manifest_id
                {
                    if seq <= r.last_wal_seq.load(Ordering::Acquire) {
                        continue;
                    }
                    if streaming
                        && tokio::time::timeout(Duration::from_millis(4), r.pushed_through(seq))
                            .await
                            .is_ok()
                    {
                        continue;
                    }
                }
                let _ = r.sync_once().await;
            }
        });
        Ok(replica)
    }
    async fn pushed_through(&self, seq: u64) {
        // BUG-64: pin & enable Notified BEFORE checking last_wal_seq to prevent lost wakeups.
        loop {
            let c = self.lsn_notify.notified();
            tokio::pin!(c);
            c.as_mut().enable();
            if self.last_wal_seq.load(Ordering::Acquire) >= seq {
                return;
            }
            c.await;
        }
    }
    fn apply_replica_seg(&self, seg: &WalSegment) -> Lsn {
        let active = self.core.state.read().active.clone();
        let (tc, mut tcat) = apply_wal_ops(&active, seg);
        for rec in &seg.records {
            for op in &rec.ops {
                let k = op.key();
                if is_mvcc_lock_key(k) {
                    match op {
                        WriteOp::Put { value, .. } => {
                            self.core.lock_table.apply_wal_lock_op(k, Some(value))
                        }
                        WriteOp::Delete { .. } => self.core.lock_table.apply_wal_lock_op(k, None),
                    }
                }
            }
        }
        if !seg.dropped_tenants.is_empty() {
            for &(dtid, _) in &seg.dropped_tenants {
                tcat.record(dtid);
            }
            self.core.apply_wal_drops(&seg.dropped_tenants);
        }
        self.core.bump_meta_epochs(
            tc || !seg.dropped_tenants.is_empty(),
            &tcat,
            false,
            seg.max_ts,
        );
        self.last_wal_seq.store(seg.wal_seq, Ordering::Release);
        self.writer_epoch
            .fetch_max(seg.writer_epoch, Ordering::AcqRel);
        self.core
            .visible_lsn
            .fetch_max(seg.max_ts, Ordering::AcqRel)
            .max(seg.max_ts)
    }
    async fn pull_newer_manifest(&self) -> DbResult<bool> {
        let cur_mid = self.core.state.read().manifest.manifest_id;
        let Some(mut m) = self
            .meta_backend
            .load_latest_manifest_after(cur_mid)
            .await?
        else {
            return Ok(false);
        };
        let (ep, fseq, fts, cur_seq) = (
            m.writer_epoch,
            m.last_flushed_wal_seq,
            m.last_flushed_ts,
            self.last_wal_seq.load(Ordering::Acquire),
        );
        let (same_cp, old_active) = {
            let g = self.core.state.read();
            (
                g.manifest.last_flushed_wal_seq == fseq && g.manifest.last_flushed_ts == fts,
                g.active.clone(),
            )
        };
        let offload = old_active.approx_size() >= 1024 * 1024;
        let rebuilt = if same_cp {
            None
        } else if fseq >= cur_seq {
            Some(Arc::new(MemTable::for_storage(&self.core.cfg)))
        } else if fts > 0 && offload {
            let t = old_active.clone();
            Some(Arc::new(
                tokio::task::spawn_blocking(move || t.retain_gt_copy(fts))
                    .await
                    .map_err(|e| DbError::Internal(format!("pruning replica memtable: {e}")))?,
            ))
        } else if fts > 0 {
            Some(Arc::new(old_active.retain_gt_copy(fts)))
        } else {
            None
        };
        let reclaim = offload && rebuilt.is_some();
        {
            let mut g = self.core.state.write();
            let drops_added = m
                .dropped_tenants
                .iter()
                .any(|(t, d)| g.manifest.dropped_tenants.get(t).is_none_or(|old| d < old));
            m.merge_drops(g.manifest.dropped_tenants.iter().map(|(&t, &d)| (t, d)));
            g.manifest = Arc::new(m);
            if let Some(na) = rebuilt {
                g.active = na;
            }
            if fseq >= cur_seq {
                self.last_wal_seq.store(fseq, Ordering::Release);
            }
            self.writer_epoch.fetch_max(ep, Ordering::AcqRel);
            // BUG-69 + BUG-127: bump catalog/cluster epochs BEFORE publishing `visible_lsn`
            // (`Release`) so lock-free `wait_for_lsn` readers observing `fts` never see stale
            // cached schemas or pre-revocation API keys.
            let prev_vis = self.core.visible_lsn.load(Ordering::Acquire);
            if fseq > cur_seq || fts > prev_vis || drops_added {
                self.core.bump_meta_epochs(
                    true,
                    &TouchedCatalogTenants::default(),
                    true,
                    fts.max(prev_vis),
                );
            }
            self.core.visible_lsn.fetch_max(fts, Ordering::AcqRel);
        }
        let needs_lock_rehydrate = !same_cp && fseq >= cur_seq;
        if reclaim {
            tokio::task::spawn_blocking(move || drop(old_active))
                .await
                .map_err(|e| DbError::Internal(format!("reclaiming replica memtable: {e}")))?;
        }
        if needs_lock_rehydrate {
            let vis = self.core.visible_lsn.load(Ordering::Acquire);
            self.core.hydrate_locks_from_lsm(vis).await;
        }
        Ok(true)
    }
    pub async fn apply_pushed_wal(&self, raw: Bytes) -> DbResult<Lsn> {
        let seg = WalSegment::decode(&raw)?;
        let _g = self.sync_lock.lock().await;
        if seg.writer_epoch < self.writer_epoch.load(Ordering::Acquire) {
            return Ok(self.visible_lsn());
        }
        if seg.required_manifest_id > self.core.state.read().manifest.manifest_id {
            drop(_g);
            return self.sync_once().await;
        }
        let cur_seq = self.last_wal_seq.load(Ordering::Acquire);
        if seg.wal_seq <= cur_seq {
            return Ok(self.visible_lsn());
        }
        if seg.wal_seq > cur_seq + 1 {
            drop(_g);
            return self.sync_once().await;
        }
        let lsn = self.apply_replica_seg(&seg);
        self.pushed_wal_applied.fetch_add(1, Ordering::Relaxed);
        self.lsn_notify.notify_waiters();
        Ok(lsn)
    }
    pub async fn sync_once(&self) -> DbResult<Lsn> {
        let _g = self.sync_lock.lock().await;
        let (mut m_chg, mut adv) = (false, false);
        for attempt in 0..3 {
            m_chg |= self.pull_newer_manifest().await?;
            let (mut cur_seq, cur_mid) = (
                self.last_wal_seq.load(Ordering::Acquire),
                self.core.state.read().manifest.manifest_id,
            );
            if self.meta_backend.uses_epoch_paths() {
                let (mut contig, mut exp, mut gap) = (Vec::new(), cur_seq + 1, false);
                for w in self.meta_backend.list_wal_refs_after(cur_seq).await? {
                    if w.wal_seq <= cur_seq {
                        continue;
                    }
                    if w.wal_seq != exp {
                        gap = true;
                        break;
                    }
                    exp += 1;
                    contig.push(w);
                }
                if contig.is_empty() && gap && attempt < 2 {
                    continue;
                }
                let (mut fetched, mut retry_m) = (
                    crate::wal_archive::ordered_reads(
                        &self.core.store,
                        &*self.meta_backend,
                        &contig,
                    ),
                    false,
                );
                while let Some(next) = fetched.next().await {
                    let (w, Some(raw)) = next? else {
                        break;
                    };
                    let seg = WalSegment::decode(&raw)?;
                    if seg.wal_seq != w.wal_seq
                        || w.content_digest
                            .is_some_and(|d| crate::coord::blob_digest(&raw) != d)
                    {
                        return Err(DbError::Corruption(format!(
                            "WAL reference mismatch at {}",
                            w.wal_seq
                        )));
                    }
                    if seg.required_manifest_id > cur_mid {
                        retry_m = true;
                        break;
                    }
                    self.apply_replica_seg(&seg);
                    adv = true;
                }
                if retry_m && attempt < 2 {
                    continue;
                }
                break;
            } else {
                let mut retry_m = false;
                while let Some(raw) = self.core.store.get(&wal_path(cur_seq + 1)).await? {
                    let seg = WalSegment::decode(&raw)?;
                    // BUG-69: validate seg.wal_seq strictly equals cur_seq + 1 to prevent infinite rewind loops.
                    if seg.wal_seq != cur_seq + 1 {
                        return Err(DbError::Corruption(format!(
                            "WAL sequence mismatch: expected {}, found {}",
                            cur_seq + 1,
                            seg.wal_seq
                        )));
                    }
                    if seg.required_manifest_id > cur_mid {
                        retry_m = true;
                        break;
                    }
                    cur_seq = seg.wal_seq;
                    self.apply_replica_seg(&seg);
                    adv = true;
                }
                if retry_m && attempt < 2 {
                    continue;
                }
                break;
            }
        }
        if adv || m_chg {
            self.lsn_notify.notify_waiters();
        }
        Ok(self.visible_lsn())
    }
}
macro_rules! retry_replica {
    ($s:expr, $ts:expr, $op:expr) => {
        match $op.await {
            Err(DbError::Storage(_)) if $ts >= $s.min_retained_gc_ts() => {
                let _ = $s.sync_once().await;
                $op.await
            }
            other => other,
        }
    };
}
#[async_trait]
impl StorageEngine for ReplicaStorage {
    impl_core_meta_methods!(core);
    fn writer_epoch(&self) -> Epoch {
        self.writer_epoch.load(Ordering::Acquire)
    }
    fn is_read_only(&self) -> bool {
        true
    }
    async fn get_raw_with_ts(&self, k: &[u8], ts: Lsn) -> DbResult<Option<(Lsn, Bytes)>> {
        retry_replica!(self, ts, self.core.read_point(k, ts))
    }
    async fn get_raw(&self, k: &[u8], ts: Lsn) -> DbResult<Option<Bytes>> {
        Ok(self.get_raw_with_ts(k, ts).await?.map(|(_, v)| v))
    }
    async fn multi_get_raw(&self, keys: &[Bytes], ts: Lsn) -> DbResult<Vec<Option<Bytes>>> {
        retry_replica!(self, ts, self.core.read_points_batch(keys, ts))
    }
    async fn count_existing_raw(&self, sk: &[Bytes], ts: Lsn) -> DbResult<u64> {
        retry_replica!(self, ts, self.core.count_existing_sorted(sk, ts))
    }
    fn try_count_memtable_sorted(&self, sk: &[&[u8]], ts: Lsn) -> Option<u64> {
        self.core.try_count_memtable_sorted(sk, ts)
    }
    fn try_visit_memtable_puts(
        &self,
        s: &[u8],
        e: &[u8],
        ts: Lsn,
        f: &mut dyn FnMut(&[u8], &Bytes) -> DbResult<bool>,
    ) -> Option<DbResult<()>> {
        self.core.try_visit_memtable_puts(s, e, ts, f)
    }
    async fn visit_raw_puts(
        &self,
        s: &[u8],
        e: &[u8],
        ts: Lsn,
        f: &mut (dyn for<'a, 'b> FnMut(&'a [u8], &'b Bytes) -> DbResult<bool> + Send),
    ) -> DbResult<()> {
        let mut emitted = false;
        let res = self
            .core
            .visit_puts(s, e, ts, &mut |k, v| {
                emitted = true;
                f(k, v)
            })
            .await;
        match res {
            Err(DbError::Storage(_)) if !emitted && ts >= self.min_retained_gc_ts() => {
                let _ = self.sync_once().await;
                self.core.visit_puts(s, e, ts, f).await
            }
            other => other,
        }
    }
    async fn get_latest_commit_ts(&self, k: &[u8], ts: Lsn) -> DbResult<Option<Lsn>> {
        Ok(retry_replica!(self, ts, self.core.read_entry(k, ts))?.map(|(t, _)| t))
    }
    async fn scan_raw(&self, s: &[u8], e: &[u8], ts: Lsn) -> DbResult<Vec<(Bytes, Bytes)>> {
        retry_replica!(self, ts, self.core.scan_range_limit(s, e, ts, None))
    }
    async fn scan_raw_limit(
        &self,
        s: &[u8],
        e: &[u8],
        ts: Lsn,
        l: usize,
    ) -> DbResult<Vec<(Bytes, Bytes)>> {
        retry_replica!(self, ts, self.core.scan_range_limit(s, e, ts, Some(l)))
    }
    async fn scan_raw_budgeted(
        &self,
        s: &[u8],
        e: &[u8],
        ts: Lsn,
        mr: usize,
        mb: usize,
    ) -> DbResult<ScanPage> {
        retry_replica!(self, ts, self.core.scan_range_budgeted(s, e, ts, mr, mb))
    }
    async fn scan_raw_ordered(
        &self,
        s: &[u8],
        e: &[u8],
        ts: Lsn,
        l: Option<usize>,
        rev: bool,
    ) -> DbResult<Vec<(Bytes, Bytes)>> {
        retry_replica!(self, ts, self.core.scan_range_ordered(s, e, ts, l, rev))
    }
    async fn scan_changes_since(
        &self,
        s: &[u8],
        e: &[u8],
        a: Lsn,
        u: Lsn,
    ) -> DbResult<Vec<(Bytes, Option<Bytes>)>> {
        retry_replica!(self, a.min(u), self.core.scan_changes_since(s, e, a, u))
    }
    async fn wait_for_lsn(&self, min_lsn: Lsn, timeout: Duration) -> DbResult<Lsn> {
        if self.visible_lsn() >= min_lsn || self.sync_once().await? >= min_lsn {
            return Ok(self.visible_lsn());
        }
        let dl = tokio::time::Instant::now() + timeout;
        loop {
            // BUG-64: pin & enable Notified BEFORE checking visible_lsn to prevent lost wakeups.
            let notified = self.lsn_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let cur = self.visible_lsn();
            if cur >= min_lsn {
                return Ok(cur);
            }
            let now = tokio::time::Instant::now();
            if now >= dl {
                return Err(DbError::ReplicaStale {
                    local_lsn: cur,
                    required_lsn: min_lsn,
                });
            }
            let _ = tokio::time::timeout((dl - now).min(Duration::from_millis(15)), notified).await;
            if self.visible_lsn() < min_lsn {
                let _ = self.sync_once().await;
            }
        }
    }
    fn metrics_snapshot(&self) -> StorageMetricsSnapshot {
        self.core.base_metrics(
            self.visible_lsn(),
            self.writer_epoch.load(Ordering::Relaxed),
            0,
            0,
            self.pushed_wal_applied.load(Ordering::Relaxed),
        )
    }
}
