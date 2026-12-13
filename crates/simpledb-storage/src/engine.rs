mod lease_fence;
mod wal_persist;
use std::cmp::Reverse; use std::collections::{BTreeMap, BinaryHeap, HashMap, VecDeque}; use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering}; use std::time::{Duration, Instant}; use async_trait::async_trait; use bytes::Bytes;
use futures::stream::{self, StreamExt}; use parking_lot::{Mutex as SyncMutex, RwLock};
use simpledb_common::codec::{InternalKey, NS_CLUSTER_META, NS_TENANT, TENANT_NS_CATALOG, decode_mvcc_key, encode_mvcc_key, extract_tenant_id, tenant_key_bounds_stack};
use simpledb_common::config::StorageConfig; use simpledb_common::{DbError, DbResult, Durability, Epoch, Lsn, TenantId, now_unix_ms};
use tokio::sync::{Mutex as AsyncMutex, Notify, broadcast, mpsc, oneshot, watch}; use crate::cache::{CacheMetricsSnapshot, TieredCache};
use crate::compaction::{CompactionIoLimiter, compact_l0_to_l1_with_limiter, compact_level_if_over_budget_with_limiter, flush_memtable_cached, run_gc_with_cb, write_built_sst};
use crate::commit_queue::{CommitPermit, CommitQueue, WalCommitMetrics};
use crate::coord::{MetadataCommitBackend, WalEntryRef, build_metadata_backend, read_wal};
use crate::manifest::{EpochWalRange, Manifest, ManifestCoordinator, SstMeta}; use crate::memtable::{EntryValue, MemCursor, MemRevCursor, MemTable};
use crate::sstable::{PointLookup, SstBuilder, SstCursor, SstReader, SstRevCursor};
use crate::store::{ConditionalPutError, ObjectStoreClient, ObjectStoreMetricsSnapshot};
use crate::wal::{ReplicationEvent, TxnWalRecord, WalRingBuffer, WalSegment, WriteOp, WriteOpStream, epoch_wal_path, wal_path};
const INLINE_SSE_WAL_MAX_BYTES: usize = 256 * 1024; const TENANT_CAT_SHARDS: usize = 64;
type WatermarkFn = Arc<dyn Fn() -> Lsn + Send + Sync>; pub type ElrReleaseFn = Box<dyn FnOnce() + Send>;
#[derive(Debug, Clone, Default)] pub struct ScanPage { pub entries: Vec<(Bytes, Bytes)>, pub has_more: bool }
#[derive(Debug, Clone, Default)] pub struct StorageMetricsSnapshot {
    pub visible_lsn: Lsn, pub durable_lsn: Lsn, pub writer_epoch: Epoch, pub manifest_id: u64,
    pub active_memtable_bytes: usize, pub l0_sst_count: usize, pub l1_sst_count: usize, pub l2_plus_sst_count: usize,
    pub group_commit_batches: u64, pub group_commit_txns: u64, pub pushed_wal_applied: u64,
    pub readable_lsn: Lsn, pub wal_commit: WalCommitMetrics,
    pub object_store: ObjectStoreMetricsSnapshot, pub cache: CacheMetricsSnapshot, }
#[async_trait] pub trait StorageEngine: Send + Sync { fn visible_lsn(&self) -> Lsn; fn durable_lsn(&self) -> Lsn { self.visible_lsn() }
    fn readable_lsn(&self) -> Option<Lsn> { None }
    fn check_readable_snapshot(&self) -> DbResult<()> { Ok(()) }
    fn writer_epoch(&self) -> Epoch; fn is_read_only(&self) -> bool; fn cluster_meta_epoch(&self) -> u64;
    fn cluster_meta_lsn(&self) -> Lsn { 0 } fn catalog_meta_epoch(&self) -> u64; fn catalog_meta_lsn(&self) -> Lsn;
    fn tenant_catalog_meta(&self, _tid: TenantId) -> (u64, Lsn) { (self.catalog_meta_epoch(), self.catalog_meta_lsn()) }
    fn min_retained_gc_ts(&self) -> Lsn { 0 } fn set_snapshot_watermark(&self, _provider: WatermarkFn) {}
    async fn get_raw_with_ts(&self, user_key: &[u8], read_ts: Lsn) -> DbResult<Option<(Lsn, Bytes)>>;
    async fn get_latest_commit_ts(&self, user_key: &[u8], read_ts: Lsn) -> DbResult<Option<Lsn>>;
    async fn get_raw(&self, user_key: &[u8], read_ts: Lsn) -> DbResult<Option<Bytes>> { Ok(self.get_raw_with_ts(user_key, read_ts).await?.map(|(_, v)| v)) }
    async fn count_existing_raw(&self, sorted_user_keys: &[Bytes], read_ts: Lsn) -> DbResult<u64> { let mut c = 0u64;
        for k in sorted_user_keys { if self.get_raw(k, read_ts).await?.is_some() { c += 1; } } Ok(c) }
    fn try_count_memtable_sorted(&self, _sorted_user_keys: &[&[u8]], _read_ts: Lsn) -> Option<u64> { None }
    fn try_visit_memtable_puts(&self, _start: &[u8], _end: &[u8], _read_ts: Lsn, _f: &mut dyn FnMut(&[u8], &Bytes) -> DbResult<bool>) -> Option<DbResult<()>> { None }
    async fn scan_raw(&self, start_key: &[u8], end_key: &[u8], read_ts: Lsn) -> DbResult<Vec<(Bytes, Bytes)>>;
    async fn scan_raw_limit(&self, start_key: &[u8], end_key: &[u8], read_ts: Lsn, limit: usize) -> DbResult<Vec<(Bytes, Bytes)>> {
        let mut out = self.scan_raw(start_key, end_key, read_ts).await?; out.truncate(limit); Ok(out) }
    async fn scan_raw_budgeted(&self, start_key: &[u8], end_key: &[u8], read_ts: Lsn, max_rows: usize, max_bytes: usize) -> DbResult<ScanPage> {
        if max_rows == 0 || start_key >= end_key { return Ok(ScanPage::default()); }
        let raw = self.scan_raw_limit(start_key, end_key, read_ts, max_rows.saturating_add(1)).await?;
        let (mut out, mut used_bytes, mut has_more) = (Vec::with_capacity(max_rows.min(raw.len())), 0usize, false);
        for (k, v) in raw {
            let entry_bytes = k.len().saturating_add(v.len()).saturating_add(64);
            if !out.is_empty() && (out.len() >= max_rows || used_bytes.saturating_add(entry_bytes) > max_bytes) {
                has_more = true; break;
            }
            used_bytes = used_bytes.saturating_add(entry_bytes);
            out.push((k, v));
        }
        Ok(ScanPage { entries: out, has_more })
    }
    async fn scan_raw_ordered(&self, start_key: &[u8], end_key: &[u8], read_ts: Lsn, limit: Option<usize>, reverse: bool) -> DbResult<Vec<(Bytes, Bytes)>> {
        if !reverse { return match limit { Some(l) => self.scan_raw_limit(start_key, end_key, read_ts, l).await, None => self.scan_raw(start_key, end_key, read_ts).await }; }
        let mut out = self.scan_raw(start_key, end_key, read_ts).await?; out.reverse(); if let Some(l) = limit { out.truncate(l); } Ok(out)
        } fn approx_range_entries(&self, _start_key: &[u8], _end_key: &[u8]) -> u64 { 0 }
    async fn scan_changes_since(&self, start_key: &[u8], end_key: &[u8], after_lsn: Lsn, up_to_lsn: Lsn) -> DbResult<Vec<(Bytes, Option<Bytes>)>>;
    async fn wait_for_lsn(&self, min_lsn: Lsn, timeout: Duration) -> DbResult<Lsn>; fn metrics_snapshot(&self) -> StorageMetricsSnapshot;
    fn tenant_storage_bytes(&self, _tid: TenantId) -> u64 { 0 }
    async fn commit_batch(&self, _tid: TenantId, _ops: Vec<WriteOp>, _dur: Durability) -> DbResult<Lsn> { Err(DbError::ReadOnly) }
    async fn commit_batch_elr(&self, tid: TenantId, ops: Vec<WriteOp>, dur: Durability, on_ordered: Option<ElrReleaseFn>) -> DbResult<Lsn> {
        let res = self.commit_batch(tid, ops, dur).await; if let Some(cb) = on_ordered { cb(); } res }
    async fn commit_stream_elr(&self, tid: TenantId, ops: WriteOpStream, dur: Durability, on_ordered: Option<ElrReleaseFn>) -> DbResult<Lsn> {
        let collected: DbResult<Vec<WriteOp>> = ops.collect();
        self.commit_batch_elr(tid, collected?, dur, on_ordered).await }
    async fn ensure_external_read_durable(&self, _read_ts: Lsn) -> DbResult<()> { Ok(()) }
    async fn advance_lsn_at_least(&self, _min_lsn: Lsn) -> DbResult<Lsn> { Err(DbError::ReadOnly) }
    async fn drop_tenant(&self, _tid: TenantId) -> DbResult<()> { Err(DbError::ReadOnly) }
    async fn pin_snapshot(&self, _name: String, _lsn: Lsn) -> DbResult<()> { Err(DbError::ReadOnly) }
    async fn unpin_snapshot(&self, _name: &str) -> DbResult<()> { Err(DbError::ReadOnly) }
    fn pinned_snapshots(&self) -> Vec<(String, Lsn)> { Vec::new() }
    async fn clear_orphan_pins(&self, _prefixes: &[&str]) -> DbResult<usize> { Err(DbError::ReadOnly) }
    async fn flush_memtable(&self) -> DbResult<()> { Err(DbError::ReadOnly) }
    async fn compact_now(&self, _safe_gc_ts: Lsn) -> DbResult<()> { Err(DbError::ReadOnly) } }
#[derive(Clone)]
pub struct TenantScopedStorage { engine: Arc<dyn StorageEngine>, tenant_id: TenantId, prefix: [u8; 9], end: [u8; 9], end_len: usize }
impl TenantScopedStorage { pub fn new(engine: Arc<dyn StorageEngine>, tenant_id: TenantId) -> Self {
        let (prefix, end, end_len) = tenant_key_bounds_stack(tenant_id); Self { engine, tenant_id, prefix, end, end_len } }
    pub fn tenant_id(&self) -> TenantId { self.tenant_id }
    #[inline] fn verify(&self, key: &[u8]) -> DbResult<()> { if key >= self.prefix.as_slice() && key < &self.end[..self.end_len] { Ok(()) }
        else { Err(DbError::Forbidden(format!("cross-tenant key access denied for tenant {}", self.tenant_id))) } }
    #[inline] fn clamp<'a>(&'a self, s: &'a [u8], e: &'a [u8]) -> (&'a [u8], &'a [u8]) { (s.max(&self.prefix), e.min(&self.end[..self.end_len])) }
    pub async fn get_with_ts(&self, k: &[u8], ts: Lsn) -> DbResult<Option<(Lsn, Bytes)>> { self.verify(k)?; self.engine.get_raw_with_ts(k, ts).await }
    pub async fn get_latest_commit_ts(&self, k: &[u8], ts: Lsn) -> DbResult<Option<Lsn>> { self.verify(k)?; self.engine.get_latest_commit_ts(k, ts).await }
    pub async fn get(&self, k: &[u8], ts: Lsn) -> DbResult<Option<Bytes>> { self.verify(k)?; self.engine.get_raw(k, ts).await }
    pub async fn count_existing(&self, sorted_keys: &[Bytes], ts: Lsn) -> DbResult<u64> {
        if let (Some(f), Some(l)) = (sorted_keys.first(), sorted_keys.last()) { self.verify(f)?; self.verify(l)?; }
        self.engine.count_existing_raw(sorted_keys, ts).await }
    pub fn try_count_memtable_sorted(&self, sorted_keys: &[&[u8]], ts: Lsn) -> DbResult<Option<u64>> {
        if let (Some(&f), Some(&l)) = (sorted_keys.first(), sorted_keys.last()) { self.verify(f)?; self.verify(l)?; }
        Ok(self.engine.try_count_memtable_sorted(sorted_keys, ts)) }
    pub fn try_visit_memtable_puts(&self, s: &[u8], e: &[u8], ts: Lsn, f: &mut dyn FnMut(&[u8], &Bytes) -> DbResult<bool>) -> Option<DbResult<()>> {
        let (cs, ce) = self.clamp(s, e); if cs >= ce { Some(Ok(())) } else { self.engine.try_visit_memtable_puts(cs, ce, ts, f) } }
    pub async fn scan(&self, s: &[u8], e: &[u8], ts: Lsn) -> DbResult<Vec<(Bytes, Bytes)>> { let (cs, ce) = self.clamp(s, e);
        if cs >= ce { Ok(Vec::new()) } else { self.engine.scan_raw(cs, ce, ts).await } }
    pub async fn scan_limit(&self, s: &[u8], e: &[u8], ts: Lsn, limit: usize) -> DbResult<Vec<(Bytes, Bytes)>> {
        let (cs, ce) = self.clamp(s, e);
        if cs >= ce || limit == 0 { Ok(Vec::new()) } else { self.engine.scan_raw_limit(cs, ce, ts, limit).await } }
    pub async fn scan_budgeted(&self, s: &[u8], e: &[u8], ts: Lsn, max_rows: usize, max_bytes: usize) -> DbResult<ScanPage> {
        let (cs, ce) = self.clamp(s, e);
        if cs >= ce || max_rows == 0 { Ok(ScanPage::default()) } else { self.engine.scan_raw_budgeted(cs, ce, ts, max_rows, max_bytes).await } }
    pub async fn scan_ordered(&self, s: &[u8], e: &[u8], ts: Lsn, limit: Option<usize>, reverse: bool) -> DbResult<Vec<(Bytes, Bytes)>> {
        let (cs, ce) = self.clamp(s, e);
        if cs >= ce || limit == Some(0) { Ok(Vec::new()) } else { self.engine.scan_raw_ordered(cs, ce, ts, limit, reverse).await } }
    pub fn approx_range_entries(&self, s: &[u8], e: &[u8]) -> u64 { let (cs, ce) = self.clamp(s, e);
        if cs >= ce { 0 } else { self.engine.approx_range_entries(cs, ce) } }
    pub async fn commit_ops(&self, ops: Vec<WriteOp>, dur: Durability) -> DbResult<Lsn> { for op in &ops { self.verify(op.key())?; }
        self.engine.commit_batch(self.tenant_id, ops, dur).await }
    pub async fn commit_ops_elr(&self, ops: Vec<WriteOp>, dur: Durability, on_ordered: Option<ElrReleaseFn>) -> DbResult<Lsn> {
        for op in &ops { self.verify(op.key())?; } self.engine.commit_batch_elr(self.tenant_id, ops, dur, on_ordered).await }
    pub async fn commit_stream_elr(&self, ops: WriteOpStream, dur: Durability, on_ordered: Option<ElrReleaseFn>) -> DbResult<Lsn> {
        let (prefix, end, end_len, tid) = (self.prefix, self.end, self.end_len, self.tenant_id);
        let checked: WriteOpStream = Box::new(ops.map(move |item| {
            let op = item?;
            let k = op.key().as_ref();
            if k >= prefix.as_slice() && k < &end[..end_len] { Ok(op) }
            else { Err(DbError::Forbidden(format!("cross-tenant key access denied for tenant {tid}"))) }
        }));
        self.engine.commit_stream_elr(self.tenant_id, checked, dur, on_ordered).await } }
struct LsmState { active: Arc<MemTable>, immutables: VecDeque<Arc<MemTable>>, manifest: Arc<Manifest> }
struct LsmCore { cfg: StorageConfig, store: ObjectStoreClient, cache: TieredCache, state: RwLock<LsmState>,
    visible_lsn: AtomicU64, cluster_meta_epoch: AtomicU64, cluster_meta_lsn: AtomicU64,
    catalog_meta_epoch: AtomicU64, catalog_meta_lsn: AtomicU64, base_catalog_epoch: AtomicU64, base_catalog_lsn: AtomicU64,
    tenant_cat_shards: [RwLock<HashMap<TenantId, (u64, Lsn)>>; TENANT_CAT_SHARDS], }
#[derive(Default)] struct TouchedCatalogTenants { first: Option<TenantId>, extra: Vec<TenantId> } impl TouchedCatalogTenants {
    #[inline] fn is_empty(&self) -> bool { self.first.is_none() }
    #[inline] fn record(&mut self, tid: TenantId) { match self.first { None => self.first = Some(tid), Some(f) if f == tid => {}
            Some(_) => if !self.extra.contains(&tid) { self.extra.push(tid); }, } }
    #[inline] fn for_each(&self, mut f: impl FnMut(TenantId)) {
        if let Some(first) = self.first { f(first); for &t in &self.extra { f(t); } } } }
struct ConcatScanSstCursor { store: ObjectStoreClient, cache: TieredCache, small_bytes: usize, ssts_asc: Vec<SstMeta>, next_idx: usize, start_uk: Bytes, end_uk: Bytes, cur: Option<SstCursor> }
impl ConcatScanSstCursor {
    fn new(store: ObjectStoreClient, cache: TieredCache, small_bytes: usize, ssts_asc: Vec<SstMeta>, start: &[u8], end: &[u8]) -> Self {
        Self { store, cache, small_bytes, ssts_asc, next_idx: 0, start_uk: Bytes::copy_from_slice(start), end_uk: Bytes::copy_from_slice(end), cur: None }
    }
    async fn next_internal(&mut self, skip_uk: Option<&[u8]>) -> DbResult<Option<(Bytes, EntryValue)>> {
        loop {
            if let Some(cur) = &mut self.cur {
                if let Some(item) = cur.next_internal(skip_uk).await? { return Ok(Some(item)); }
                self.cur = None;
            }
            while self.next_idx < self.ssts_asc.len() && skip_uk.is_some_and(|sk| self.ssts_asc[self.next_idx].max_user_key.as_ref() <= sk) {
                self.next_idx += 1;
            }
            if self.next_idx >= self.ssts_asc.len() { return Ok(None); }
            let meta = &self.ssts_asc[self.next_idx];
            self.next_idx += 1;
            let eff_start = match skip_uk { Some(sk) if sk > self.start_uk.as_ref() => sk, _ => self.start_uk.as_ref() };
            self.cur = Some(SstReader::open(self.store.clone(), self.cache.clone(), meta, self.small_bytes).await?.into_cursor_range(eff_start, &self.end_uk));
        }
    }
}
enum ScanMergeSource { Mem(MemCursor), Sst(Box<SstCursor>), Concat(Box<ConcatScanSstCursor>) }
impl ScanMergeSource { async fn next_internal(&mut self, skip_uk: Option<&[u8]>) -> DbResult<Option<(Bytes, EntryValue)>> {
        match self { Self::Mem(m) => Ok(m.next_internal(skip_uk)), Self::Sst(s) => s.next_internal(skip_uk).await, Self::Concat(c) => c.next_internal(skip_uk).await } } }
struct ConcatRevSstCursor { store: ObjectStoreClient, cache: TieredCache, small_bytes: usize, ssts_desc: Vec<SstMeta>, next_idx: usize, start_uk: Bytes, hi_uk: Bytes, read_ts: Lsn, cur: Option<SstRevCursor> }
impl ConcatRevSstCursor {
    fn new(store: ObjectStoreClient, cache: TieredCache, small_bytes: usize, ssts_desc: Vec<SstMeta>, start: &[u8], end: &[u8], read_ts: Lsn) -> Self {
        Self { store, cache, small_bytes, ssts_desc, next_idx: 0, start_uk: Bytes::copy_from_slice(start), hi_uk: Bytes::copy_from_slice(end), read_ts, cur: None }
        } async fn prev_visible(&mut self, below_uk: Option<&[u8]>) -> DbResult<Option<(Bytes, Lsn, EntryValue)>> {
        if let Some(b) = below_uk && b < self.hi_uk.as_ref() { self.hi_uk = Bytes::copy_from_slice(b); } loop {
            if let Some(cur) = &mut self.cur {
            if let Some((uk, ts, val)) = cur.prev_visible(Some(&self.hi_uk)).await? { self.hi_uk = uk.clone(); return Ok(Some((uk, ts, val))); }
            self.cur = None; }
            while self.next_idx < self.ssts_desc.len() && self.ssts_desc[self.next_idx].min_user_key.as_ref() >= self.hi_uk.as_ref() { self.next_idx += 1; }
            if self.next_idx >= self.ssts_desc.len() || self.hi_uk <= self.start_uk { return Ok(None); }
            let meta = &self.ssts_desc[self.next_idx]; self.next_idx += 1;
            self.cur = Some(SstReader::open(self.store.clone(), self.cache.clone(), meta, self.small_bytes).await?.into_cursor_range_rev(&self.start_uk, &self.hi_uk, self.read_ts));
            } } }
enum RevScanMergeSource { Mem(MemRevCursor), Sst(Box<SstRevCursor>), Concat(Box<ConcatRevSstCursor>) }
impl RevScanMergeSource { async fn prev_visible(&mut self, below_uk: Option<&[u8]>) -> DbResult<Option<(Bytes, Lsn, EntryValue)>> {
        match self { Self::Mem(m) => Ok(m.prev_visible(below_uk)), Self::Sst(s) => s.prev_visible(below_uk).await, Self::Concat(c) => c.prev_visible(below_uk).await }
        } }
#[inline] fn is_dropped_at(dropped: &BTreeMap<TenantId, Lsn>, uk: &[u8], read_ts: Lsn) -> bool {
    !dropped.is_empty() && extract_tenant_id(uk).is_some_and(|t| dropped.get(&t).is_some_and(|&d| read_ts >= d)) }
fn apply_wal_ops(mem: &MemTable, seg: &WalSegment) -> (bool, TouchedCatalogTenants) {
    let (mut tc, mut tcat, mut single_tid, mut single_bytes, mut multi) = (false, TouchedCatalogTenants::default(), None::<TenantId>, 0u64, None::<HashMap<TenantId, u64>>);
    for rec in &seg.records { for op in &rec.ops { let key = op.key(); if key.first() == Some(&NS_CLUSTER_META) { tc = true; }
            else if key.first() == Some(&NS_TENANT) && key.len() > 10 && key[9] == TENANT_NS_CATALOG && !key[10..].starts_with(b"seq/") && !key[10..].starts_with(b"idem/") && !(matches!(op, WriteOp::Put { .. }) && key[10..].starts_with(b"jpath/")) && let Some(ctid) = extract_tenant_id(key) {
            tcat.record(ctid); }
            let val = match op { WriteOp::Put { value, .. } => EntryValue::Put(value.clone()), WriteOp::Delete { .. } => EntryValue::Delete };
            if let Some((tid, b)) = crate::memtable::tenant_data_entry_bytes(key, &val) {
            if let Some(m) = multi.as_mut() { *m.entry(tid).or_insert(0) += b; } else if single_tid == Some(tid) { single_bytes += b; }
            else if let Some(prev) = single_tid { let mut m = HashMap::from([(prev, single_bytes)]); *m.entry(tid).or_insert(0) += b; multi = Some(m); }
            else { single_tid = Some(tid); single_bytes = b; } } mem.insert_raw(key, rec.commit_ts, val, seg.wal_seq); } }
    if let Some(m) = multi { mem.add_tenant_bytes_batch(m); } else if let Some(tid) = single_tid { mem.add_tenant_bytes_batch([(tid, single_bytes)]); }
    if seg.commit_unix_ms > 0 { mem.record_commit_ms(seg.commit_unix_ms); }
    (tc, tcat) }
impl LsmCore {
    fn new(cfg: StorageConfig, store: ObjectStoreClient, cache: TieredCache, active: Arc<MemTable>, manifest: Manifest, visible_lsn: Lsn) -> Self {
        Self { cfg, store, cache, state: RwLock::new(LsmState { active, immutables: VecDeque::new(), manifest: Arc::new(manifest) }),
            visible_lsn: AtomicU64::new(visible_lsn), cluster_meta_epoch: AtomicU64::new(1), cluster_meta_lsn: AtomicU64::new(visible_lsn),
            catalog_meta_epoch: AtomicU64::new(1), catalog_meta_lsn: AtomicU64::new(visible_lsn), base_catalog_epoch: AtomicU64::new(1), base_catalog_lsn: AtomicU64::new(visible_lsn),
            tenant_cat_shards: std::array::from_fn(|_| RwLock::new(HashMap::new())), } }
    #[inline] fn tenant_catalog_meta(&self, tid: TenantId) -> (u64, Lsn) {
        let (base_ep, base_lsn) = (self.base_catalog_epoch.load(Ordering::Acquire), self.base_catalog_lsn.load(Ordering::Acquire));
        match self.tenant_cat_shards[(tid as usize) & (TENANT_CAT_SHARDS - 1)].read().get(&tid) {
            Some(&(ep_delta, tlsn)) => (base_ep.saturating_add(ep_delta), base_lsn.max(tlsn)), None => (base_ep, base_lsn), } }
    fn apply_wal_drops(&self, drops: &[(TenantId, Lsn)]) { if drops.is_empty() { return; } let mut g = self.state.write();
        let mut m = (*g.manifest).clone();
        for &(tid, dlsn) in drops { m.dropped_tenants.entry(tid).and_modify(|cur| *cur = (*cur).min(dlsn)).or_insert(dlsn); }
        g.manifest = Arc::new(m); }
    fn bump_meta_epochs(&self, touched_cluster: bool, touched_catalog: &TouchedCatalogTenants, bump_all_catalogs: bool, max_ts: Lsn) {
        if touched_cluster { self.cluster_meta_lsn.fetch_max(max_ts, Ordering::AcqRel); self.cluster_meta_epoch.fetch_add(1, Ordering::Release); }
        if bump_all_catalogs { self.base_catalog_lsn.fetch_max(max_ts, Ordering::AcqRel); self.base_catalog_epoch.fetch_add(1, Ordering::Release); }
        if bump_all_catalogs || !touched_catalog.is_empty() { touched_catalog.for_each(|tid| {
            let mut sh = self.tenant_cat_shards[(tid as usize) & (TENANT_CAT_SHARDS - 1)].write(); let e = sh.entry(tid).or_insert((0, 0));
            e.1 = e.1.max(max_ts); e.0 = e.0.saturating_add(1); });
            self.catalog_meta_lsn.fetch_max(max_ts, Ordering::AcqRel); self.catalog_meta_epoch.fetch_add(1, Ordering::Release); } }
    async fn read_entry(&self, uk: &[u8], read_ts: Lsn) -> DbResult<Option<(Lsn, EntryValue)>> { let (active, imms, manifest) = {
            let g = self.state.read();
            if read_ts < g.manifest.min_retained_gc_ts {
                return Err(DbError::Storage(format!("snapshot read_ts {read_ts} precedes compacted GC watermark {} (historical MVCC versions were pruned)", g.manifest.min_retained_gc_ts)));
            }
            if is_dropped_at(&g.manifest.dropped_tenants, uk, read_ts) { return Ok(None); }
            (g.active.clone(), g.immutables.iter().cloned().collect::<Vec<_>>(), g.manifest.clone()) };
        if let Some(hit) = active.get_visible(uk, read_ts) { return Ok(Some(hit)); }
        for imm in imms.iter().rev() { if let Some(hit) = imm.get_visible(uk, read_ts) { return Ok(Some(hit)); } }
        // A point read can visit many overlapping SSTs. Reuse the key
        // hashes and borrow the store and cache for the whole lookup.
        let point = PointLookup::new(uk, read_ts);
        let mut best: Option<(Lsn, EntryValue)> = None; for sst in manifest.l0_ssts.iter().rev() {
            // L0 ranges overlap. A visible value or tombstone wins against
            // every version in a file whose upper timestamp is no newer.
            if best.as_ref().is_some_and(|(ts, _)| *ts >= sst.max_ts) { continue; }
            if uk >= sst.min_user_key.as_ref() && uk <= sst.max_user_key.as_ref() && sst.min_ts <= read_ts {
            let footer = SstReader::load_footer(&self.store, &self.cache, sst, self.cfg.sst_small_whole_read_bytes).await?;
            if let Some((ts, val)) = footer.lookup(&self.store, &self.cache, &point).await? && best.as_ref().is_none_or(|(b, _)| ts > *b) { best = Some((ts, val)); }
            } }
        if best.is_some() { return Ok(best); } for level in &manifest.levels {
            let pos = level.partition_point(|s| s.max_user_key.as_ref() < uk);
            if let Some(sst) = level.get(pos) && uk >= sst.min_user_key.as_ref() && uk <= sst.max_user_key.as_ref() && sst.min_ts <= read_ts {
            let footer = SstReader::load_footer(&self.store, &self.cache, sst, self.cfg.sst_small_whole_read_bytes).await?;
            if let Some(hit) = footer.lookup(&self.store, &self.cache, &point).await? { return Ok(Some(hit)); } } } Ok(None) }
    async fn read_point(&self, uk: &[u8], read_ts: Lsn) -> DbResult<Option<(Lsn, Bytes)>> {
        Ok(match self.read_entry(uk, read_ts).await? { Some((ts, EntryValue::Put(b))) => Some((ts, b)), _ => None }) }
    fn mem_only_snapshot(&self, start: &[u8], end_inc_or_exc: &[u8], inc_end: bool, read_ts: Lsn) -> Option<(Arc<MemTable>, Arc<Manifest>)> {
        let g = self.state.read();
        if read_ts < g.manifest.min_retained_gc_ts { return None; }
        let has_sst = g.manifest.l0_ssts.iter().chain(g.manifest.levels.iter().flatten()).any(|s| {
            s.min_ts <= read_ts && s.max_user_key.as_ref() >= start && if inc_end { s.min_user_key.as_ref() <= end_inc_or_exc } else { s.min_user_key.as_ref() < end_inc_or_exc }
            }); (g.immutables.is_empty() && !has_sst).then(|| (g.active.clone(), g.manifest.clone())) }
    fn try_count_memtable_sorted(&self, sorted_keys: &[&[u8]], read_ts: Lsn) -> Option<u64> {
        let (Some(&first), Some(&last)) = (sorted_keys.first(), sorted_keys.last()) else { return Some(0); };
        let (active, manifest) = self.mem_only_snapshot(first, last, true, read_ts)?;
        Some(active.count_visible_sorted_slices(sorted_keys, read_ts, |uk, _| is_dropped_at(&manifest.dropped_tenants, uk, read_ts))) }
    fn try_visit_memtable_puts(&self, start: &[u8], end: &[u8], read_ts: Lsn, f: &mut dyn FnMut(&[u8], &Bytes) -> DbResult<bool>) -> Option<DbResult<()>> {
        if start >= end { return Some(Ok(())); } let (active, manifest) = self.mem_only_snapshot(start, end, false, read_ts)?;
        Some(active.visit_puts_filtered(start, end, read_ts, |uk, _| is_dropped_at(&manifest.dropped_tenants, uk, read_ts), |raw, ulen, val| f(&raw[..ulen], val)))
        } async fn count_existing_sorted(&self, sorted_keys: &[Bytes], read_ts: Lsn) -> DbResult<u64> {
        let (Some(first), Some(last)) = (sorted_keys.first(), sorted_keys.last()) else { return Ok(0); };
        if let Some((active, manifest)) = self.mem_only_snapshot(first, last, true, read_ts) {
            return Ok(active.count_visible_sorted(sorted_keys, read_ts, |uk, _| is_dropped_at(&manifest.dropped_tenants, uk, read_ts))); }
        let mut c = 0u64; for k in sorted_keys { if self.read_point(k, read_ts).await?.is_some() { c += 1; } } Ok(c) }
    async fn scan_core(&self, start: &[u8], end: &[u8], after_lsn: Option<Lsn>, read_ts: Lsn, limit: Option<usize>, puts_only: bool) -> DbResult<Vec<(Bytes, EntryValue)>> {
        if start >= end || limit == Some(0) || after_lsn.is_some_and(|a| a >= read_ts) { return Ok(Vec::new()); }
        let (active, imms, manifest) = {
            let g = self.state.read();
            if read_ts < g.manifest.min_retained_gc_ts {
                return Err(DbError::Storage(format!("snapshot read_ts {read_ts} precedes compacted GC watermark {} (historical MVCC versions were pruned)", g.manifest.min_retained_gc_ts)));
            }
            if let Some(a) = after_lsn && a < g.manifest.min_retained_gc_ts {
                return Err(DbError::Storage(format!("change scan after_lsn {a} precedes compacted GC watermark {} (historical tombstones were pruned)", g.manifest.min_retained_gc_ts)));
            }
            (g.active.clone(), g.immutables.iter().cloned().collect::<Vec<_>>(), g.manifest.clone())
        };
        let l0_ssts: Vec<SstMeta> = manifest.l0_ssts.iter()
            .filter(|s| s.min_ts <= read_ts && after_lsn.is_none_or(|a| s.max_ts > a) && s.max_user_key.as_ref() >= start && s.min_user_key.as_ref() < end).cloned().collect();
        let mut lvl_groups: Vec<(Vec<SstMeta>, bool)> = Vec::with_capacity(manifest.levels.len());
        let mut total_ssts = l0_ssts.len();
        for lvl in &manifest.levels {
            let matching: Vec<SstMeta> = lvl.iter()
                .filter(|s| s.min_ts <= read_ts && after_lsn.is_none_or(|a| s.max_ts > a) && s.max_user_key.as_ref() >= start && s.min_user_key.as_ref() < end).cloned().collect();
            if !matching.is_empty() {
                total_ssts += matching.len();
                let disjoint = matching.len() > 1 && matching.windows(2).all(|w| w[0].max_user_key < w[1].min_user_key);
                lvl_groups.push((matching, disjoint));
            }
        }
        let dropped = &manifest.dropped_tenants; if imms.is_empty() && total_ssts == 0 {
            return Ok(active.scan_range_filtered(start, end, read_ts, limit, puts_only, |uk, ts| after_lsn.is_some_and(|a| ts <= a) || is_dropped_at(dropped, uk, read_ts)).into_iter().map(|(uk, _, v)| (uk, v)).collect());
            }
        if active.is_empty() && imms.is_empty() && total_ssts == 1 {
            let single = l0_ssts.first().or_else(|| lvl_groups.first().and_then(|(v, _)| v.first())).unwrap();
            let r = SstReader::open(self.store.clone(), self.cache.clone(), single, self.cfg.sst_small_whole_read_bytes).await?;
            return Ok(r.scan_range_limit(start, end, read_ts, limit, puts_only, |uk, ts| after_lsn.is_some_and(|a| ts <= a) || is_dropped_at(dropped, uk, read_ts)).await?.into_iter().map(|(uk, _, v)| (uk, v)).collect());
            }
        let mut sources: Vec<ScanMergeSource> = Vec::with_capacity(1 + imms.len() + l0_ssts.len() + lvl_groups.len());
        if !active.is_empty() { sources.push(ScanMergeSource::Mem(active.cursor_range(start, end))); }
        for imm in imms.into_iter().rev() { if !imm.is_empty() { sources.push(ScanMergeSource::Mem(imm.cursor_range(start, end))); } }
        let mut eager_ssts = l0_ssts;
        for (matching, disjoint) in lvl_groups {
            if disjoint {
                sources.push(ScanMergeSource::Concat(Box::new(ConcatScanSstCursor::new(self.store.clone(), self.cache.clone(), self.cfg.sst_small_whole_read_bytes, matching, start, end))));
            } else {
                eager_ssts.extend(matching);
            }
        }
        let opened: Vec<SstReader> = stream::iter(eager_ssts).map(|sst| {
            let (st, ca, sm) = (self.store.clone(), self.cache.clone(), self.cfg.sst_small_whole_read_bytes);
            async move { SstReader::open(st, ca, &sst, sm).await }
        }).buffered(16).collect::<Vec<_>>().await.into_iter().collect::<DbResult<Vec<_>>>()?;
        for reader in opened { sources.push(ScanMergeSource::Sst(Box::new(reader.into_cursor_range(start, end)))); }
        let (mut heap, mut pending_vals) = (BinaryHeap::with_capacity(sources.len()), vec![None; sources.len()]);
        for (idx, src) in sources.iter_mut().enumerate() {
            if let Some((ikey, val)) = src.next_internal(None).await? { pending_vals[idx] = Some(val); heap.push(Reverse((InternalKey::from_raw(ikey), idx))); }
            } let (mut out, mut emitted_uk) = (Vec::with_capacity(limit.unwrap_or(0).min(1024)), None::<Bytes>);
        while let Some(Reverse((InternalKey(ikey), src_idx))) = heap.pop() {
            let val = pending_vals[src_idx].take().expect("pending scan value"); let (uk, ts) = decode_mvcc_key(&ikey)?;
            if emitted_uk.as_deref() == Some(uk) || ts > read_ts { let skip = (emitted_uk.as_deref() == Some(uk)).then_some(uk);
            if let Some((nk, nv)) = sources[src_idx].next_internal(skip).await? { pending_vals[src_idx] = Some(nv); heap.push(Reverse((InternalKey::from_raw(nk), src_idx))); }
            continue; } let resolved_uk = ikey.slice(..uk.len());
            if let Some((nk, nv)) = sources[src_idx].next_internal(Some(&resolved_uk)).await? { pending_vals[src_idx] = Some(nv); heap.push(Reverse((InternalKey::from_raw(nk), src_idx))); }
            emitted_uk = Some(resolved_uk.clone());
            if after_lsn.is_some_and(|a| ts <= a) || is_dropped_at(dropped, &resolved_uk, read_ts) || (puts_only && matches!(val, EntryValue::Delete)) { continue; }
            out.push((resolved_uk, val)); if limit.is_some_and(|l| out.len() >= l) { break; } } Ok(out) }
    async fn scan_range_limit(&self, start: &[u8], end: &[u8], read_ts: Lsn, limit: Option<usize>) -> DbResult<Vec<(Bytes, Bytes)>> {
        if start >= end || limit == Some(0) { return Ok(Vec::new()); }
        if let Some((active, manifest)) = self.mem_only_snapshot(start, end, false, read_ts) {
            return Ok(active.scan_puts_filtered(start, end, read_ts, limit, |uk, _| is_dropped_at(&manifest.dropped_tenants, uk, read_ts)));
            }
        Ok(self.scan_core(start, end, None, read_ts, limit, true).await?.into_iter().filter_map(|(k, v)| match v { EntryValue::Put(b) => Some((k, b)), EntryValue::Delete => None }).collect())
        }
    async fn scan_range_budgeted(&self, start: &[u8], end: &[u8], read_ts: Lsn, max_rows: usize, max_bytes: usize) -> DbResult<ScanPage> {
        if start >= end || max_rows == 0 { return Ok(ScanPage::default()); }
        let mem_budgeted = |active: &MemTable, dropped: &BTreeMap<TenantId, Lsn>| -> ScanPage {
            let (mut out, mut used_bytes, mut has_more) = (Vec::with_capacity(max_rows.min(1024)), 0usize, false);
            let _ = active.visit_puts_filtered::<()>(start, end, read_ts, |uk, _| is_dropped_at(dropped, uk, read_ts), |raw, ulen, val| {
                let entry_bytes = ulen.saturating_add(val.len()).saturating_add(64);
                if !out.is_empty() && (out.len() >= max_rows || used_bytes.saturating_add(entry_bytes) > max_bytes) {
                    has_more = true;
                    return Ok(false);
                }
                used_bytes = used_bytes.saturating_add(entry_bytes);
                out.push((raw.slice(..ulen), val.clone()));
                Ok(true)
            });
            ScanPage { entries: out, has_more }
        };
        if let Some((active, manifest)) = self.mem_only_snapshot(start, end, false, read_ts) {
            return Ok(mem_budgeted(&active, &manifest.dropped_tenants));
        }
        let (active, imms, manifest) = {
            let g = self.state.read();
            if read_ts < g.manifest.min_retained_gc_ts {
                return Err(DbError::Storage(format!("snapshot read_ts {read_ts} precedes compacted GC watermark {} (historical MVCC versions were pruned)", g.manifest.min_retained_gc_ts)));
            }
            (g.active.clone(), g.immutables.iter().cloned().collect::<Vec<_>>(), g.manifest.clone())
        };
        let l0_ssts: Vec<SstMeta> = manifest.l0_ssts.iter()
            .filter(|s| s.min_ts <= read_ts && s.max_user_key.as_ref() >= start && s.min_user_key.as_ref() < end).cloned().collect();
        let mut lvl_groups: Vec<(Vec<SstMeta>, bool)> = Vec::with_capacity(manifest.levels.len());
        let mut total_ssts = l0_ssts.len();
        for lvl in &manifest.levels {
            let matching: Vec<SstMeta> = lvl.iter()
                .filter(|s| s.min_ts <= read_ts && s.max_user_key.as_ref() >= start && s.min_user_key.as_ref() < end).cloned().collect();
            if !matching.is_empty() {
                total_ssts += matching.len();
                let disjoint = matching.len() > 1 && matching.windows(2).all(|w| w[0].max_user_key < w[1].min_user_key);
                lvl_groups.push((matching, disjoint));
            }
        }
        let dropped = &manifest.dropped_tenants;
        if imms.is_empty() && total_ssts == 0 {
            return Ok(mem_budgeted(&active, dropped));
        }
        if active.is_empty() && imms.is_empty() && total_ssts == 1 {
            let single = l0_ssts.first().or_else(|| lvl_groups.first().and_then(|(v, _)| v.first())).unwrap();
            let r = SstReader::open(self.store.clone(), self.cache.clone(), single, self.cfg.sst_small_whole_read_bytes).await?;
            let (entries, has_more) = r.scan_puts_budgeted(start, end, read_ts, max_rows, max_bytes, |uk, _| is_dropped_at(dropped, uk, read_ts)).await?;
            return Ok(ScanPage { entries, has_more });
        }
        let mut sources: Vec<ScanMergeSource> = Vec::with_capacity(1 + imms.len() + l0_ssts.len() + lvl_groups.len());
        if !active.is_empty() { sources.push(ScanMergeSource::Mem(active.cursor_range(start, end))); }
        for imm in imms.into_iter().rev() { if !imm.is_empty() { sources.push(ScanMergeSource::Mem(imm.cursor_range(start, end))); } }
        let mut eager_ssts = l0_ssts;
        for (matching, disjoint) in lvl_groups {
            if disjoint {
                sources.push(ScanMergeSource::Concat(Box::new(ConcatScanSstCursor::new(self.store.clone(), self.cache.clone(), self.cfg.sst_small_whole_read_bytes, matching, start, end))));
            } else {
                eager_ssts.extend(matching);
            }
        }
        let opened: Vec<SstReader> = stream::iter(eager_ssts).map(|sst| {
            let (st, ca, sm) = (self.store.clone(), self.cache.clone(), self.cfg.sst_small_whole_read_bytes);
            async move { SstReader::open(st, ca, &sst, sm).await }
        }).buffered(16).collect::<Vec<_>>().await.into_iter().collect::<DbResult<Vec<_>>>()?;
        for reader in opened { sources.push(ScanMergeSource::Sst(Box::new(reader.into_cursor_range(start, end)))); }
        let (mut heap, mut pending_vals) = (BinaryHeap::with_capacity(sources.len()), vec![None; sources.len()]);
        for (idx, src) in sources.iter_mut().enumerate() {
            if let Some((ikey, val)) = src.next_internal(None).await? {
                pending_vals[idx] = Some(val);
                heap.push(Reverse((InternalKey::from_raw(ikey), idx)));
            }
        }
        let (mut out, mut emitted_uk, mut used_bytes, mut has_more) = (Vec::with_capacity(max_rows.min(1024)), None::<Bytes>, 0usize, false);
        while let Some(Reverse((InternalKey(ikey), src_idx))) = heap.pop() {
            let val = pending_vals[src_idx].take().expect("pending scan value");
            let (uk, ts) = decode_mvcc_key(&ikey)?;
            if emitted_uk.as_deref() == Some(uk) || ts > read_ts {
                let skip = (emitted_uk.as_deref() == Some(uk)).then_some(uk);
                if let Some((nk, nv)) = sources[src_idx].next_internal(skip).await? {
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
            if is_dropped_at(dropped, &resolved_uk, read_ts) { continue; }
            let EntryValue::Put(b) = val else { continue; };
            let entry_bytes = resolved_uk.len().saturating_add(b.len()).saturating_add(64);
            if !out.is_empty() && (out.len() >= max_rows || used_bytes.saturating_add(entry_bytes) > max_bytes) {
                has_more = true;
                break;
            }
            used_bytes = used_bytes.saturating_add(entry_bytes);
            out.push((resolved_uk, b));
        }
        Ok(ScanPage { entries: out, has_more })
    }
    async fn scan_range_reverse(&self, start: &[u8], end: &[u8], read_ts: Lsn, limit: Option<usize>) -> DbResult<Vec<(Bytes, Bytes)>> {
        if start >= end || limit == Some(0) { return Ok(Vec::new()); }
        let (active, imms, manifest) = {
            let g = self.state.read();
            if read_ts < g.manifest.min_retained_gc_ts {
                return Err(DbError::Storage(format!("snapshot read_ts {read_ts} precedes compacted GC watermark {} (historical MVCC versions were pruned)", g.manifest.min_retained_gc_ts)));
            }
            (g.active.clone(), g.immutables.iter().cloned().collect::<Vec<_>>(), g.manifest.clone())
        };
        let l0_ssts: Vec<SstMeta> = manifest.l0_ssts.iter().filter(|s| s.min_ts <= read_ts && s.max_user_key.as_ref() >= start && s.min_user_key.as_ref() < end).cloned().collect();
        let mut sources: Vec<RevScanMergeSource> = Vec::with_capacity(1 + imms.len() + l0_ssts.len() + manifest.levels.len());
        if !active.is_empty() { sources.push(RevScanMergeSource::Mem(active.cursor_range_rev(start, end, read_ts))); }
        for imm in imms.into_iter().rev() { if !imm.is_empty() { sources.push(RevScanMergeSource::Mem(imm.cursor_range_rev(start, end, read_ts))); } }
        for reader in futures::future::try_join_all(l0_ssts.iter().map(|sst| SstReader::open(self.store.clone(), self.cache.clone(), sst, self.cfg.sst_small_whole_read_bytes))).await? {
            sources.push(RevScanMergeSource::Sst(Box::new(reader.into_cursor_range_rev(start, end, read_ts)))); }
        for lvl in &manifest.levels {
            let lvl_ssts: Vec<SstMeta> = lvl.iter().filter(|s| s.min_ts <= read_ts && s.max_user_key.as_ref() >= start && s.min_user_key.as_ref() < end).rev().cloned().collect();
            if lvl_ssts.len() == 1 {
            sources.push(RevScanMergeSource::Sst(Box::new(SstReader::open(self.store.clone(), self.cache.clone(), &lvl_ssts[0], self.cfg.sst_small_whole_read_bytes).await?.into_cursor_range_rev(start, end, read_ts))));
            } else if lvl_ssts.len() > 1 {
            sources.push(RevScanMergeSource::Concat(Box::new(ConcatRevSstCursor::new(self.store.clone(), self.cache.clone(), self.cfg.sst_small_whole_read_bytes, lvl_ssts, start, end, read_ts))));
            } } let (mut heap, mut pending_vals) = (BinaryHeap::with_capacity(sources.len()), vec![None; sources.len()]);
        for (idx, src) in sources.iter_mut().enumerate() {
            if let Some((uk, ts, val)) = src.prev_visible(None).await? { pending_vals[idx] = Some(val); heap.push((uk, ts, idx)); } }
        let (mut out, mut emitted_uk) = (Vec::with_capacity(limit.unwrap_or(0).min(1024)), None::<Bytes>);
        while let Some((uk, _ts, src_idx)) = heap.pop() {
            let (val, already) = (pending_vals[src_idx].take().expect("pending rev scan value"), emitted_uk.as_ref() == Some(&uk));
            if let Some((nk, nts, nv)) = sources[src_idx].prev_visible(Some(&uk)).await? { pending_vals[src_idx] = Some(nv); heap.push((nk, nts, src_idx)); }
            if !already { emitted_uk = Some(uk.clone());
            if !is_dropped_at(&manifest.dropped_tenants, &uk, read_ts) && let EntryValue::Put(b) = val { out.push((uk, b));
            if limit.is_some_and(|l| out.len() >= l) { break; } } } } Ok(out) }
    async fn scan_range_ordered(&self, start: &[u8], end: &[u8], read_ts: Lsn, limit: Option<usize>, reverse: bool) -> DbResult<Vec<(Bytes, Bytes)>> {
        if reverse { self.scan_range_reverse(start, end, read_ts, limit).await } else { self.scan_range_limit(start, end, read_ts, limit).await }
        } fn approx_range_entries(&self, start: &[u8], end: &[u8]) -> u64 { if start >= end { return 0; } let g = self.state.read();
        let mut est = g.active.approx_range_entries(start, end);
        for imm in &g.immutables { est = est.saturating_add(imm.approx_range_entries(start, end)); }
        for sst in g.manifest.l0_ssts.iter().chain(g.manifest.levels.iter().flatten()) {
            if sst.max_user_key.as_ref() >= start && sst.min_user_key.as_ref() < end { est = est.saturating_add(sst.entry_count.max(1)); } }
        est }
    async fn scan_changes_since(&self, start: &[u8], end: &[u8], after_lsn: Lsn, up_to_lsn: Lsn) -> DbResult<Vec<(Bytes, Option<Bytes>)>> {
        Ok(self.scan_core(start, end, Some(after_lsn), up_to_lsn, None, false).await?.into_iter().map(|(k, v)| match v { EntryValue::Put(b) => (k, Some(b)), EntryValue::Delete => (k, None) }).collect())
        } fn base_metrics(&self, durable_lsn: Lsn, writer_epoch: Epoch, batches: u64, txns: u64, pushed: u64) -> StorageMetricsSnapshot {
        let g = self.state.read(); StorageMetricsSnapshot {
            visible_lsn: self.visible_lsn.load(Ordering::Relaxed), durable_lsn, writer_epoch, manifest_id: g.manifest.manifest_id,
            active_memtable_bytes: g.active.approx_size(), l0_sst_count: g.manifest.l0_ssts.len(),
            l1_sst_count: g.manifest.levels.first().map_or(0, Vec::len), l2_plus_sst_count: g.manifest.levels.iter().skip(1).map(Vec::len).sum(),
            group_commit_batches: batches, group_commit_txns: txns, pushed_wal_applied: pushed, object_store: self.store.metrics(), cache: self.cache.metrics(),
            readable_lsn: self.visible_lsn.load(Ordering::Relaxed), wal_commit: WalCommitMetrics::default(),
            } } fn tenant_storage_bytes(&self, tid: TenantId) -> u64 { let g = self.state.read();
        if g.manifest.dropped_tenants.contains_key(&tid) { return 0; } let mut total = g.active.tenant_bytes(tid);
        for imm in &g.immutables { total = total.saturating_add(imm.tenant_bytes(tid)); }
        for sst in g.manifest.l0_ssts.iter().chain(g.manifest.levels.iter().flatten()) { if let Some(&b) = sst.tenant_bytes.get(&tid) { total = total.saturating_add(b); } }
        total } }
async fn replay_wals_after(store: &ObjectStoreClient, meta: &dyn MetadataCommitBackend, active: &MemTable, after_seq: u64, max_epoch: Option<Epoch>, max_manifest_id: Option<u64>, allow_gap_retry: bool) -> DbResult<(u64, Lsn, u64, bool, Vec<(TenantId, Lsn)>)> {
    let refs = meta.list_wal_refs_after(after_seq).await?;
    let (mut expected, mut contig, mut hit_gap) = (after_seq + 1, Vec::with_capacity(refs.len()), false); for wref in refs {
        if max_epoch.is_some_and(|ep| wref.writer_epoch > ep) { return Err(DbError::WriterFenced); }
        if wref.wal_seq <= after_seq { continue; }
        if wref.wal_seq != expected { if allow_gap_retry { hit_gap = true; break; }
            return Err(DbError::Corruption(format!("WAL sequence gap during recovery: expected {expected}, found {}", wref.wal_seq))); }
        expected += 1; contig.push(wref); }
    let mut fetched = crate::wal_archive::ordered_reads(store, meta, &contig);
    let (mut max_seq, mut max_ts, mut max_ms, mut drops) = (after_seq, 0, 0u64, Vec::new());
    while let Some(result) = fetched.next().await {
        let (wref, raw_opt) = result?;
        let Some(raw) = raw_opt else { if allow_gap_retry { hit_gap = true; break; }
            return Err(DbError::Corruption(format!("missing WAL object during recovery: {}", wref.object_path))); };
        let seg = WalSegment::decode(&raw)?;
        if seg.wal_seq != wref.wal_seq || wref.content_digest.is_some_and(|d| crate::coord::blob_digest(&raw) != d) {
            return Err(DbError::Corruption(format!("WAL reference mismatch at {}", wref.wal_seq)));
        }
        if max_epoch.is_some_and(|ep| seg.writer_epoch > ep) { return Err(DbError::WriterFenced); }
        if max_manifest_id.is_some_and(|mid| seg.required_manifest_id > mid) { hit_gap = true; break; }
        apply_wal_ops(active, &seg); drops.extend_from_slice(&seg.dropped_tenants);
        max_seq = max_seq.max(wref.wal_seq); max_ts = max_ts.max(seg.max_ts); max_ms = max_ms.max(seg.commit_unix_ms); }
    Ok((max_seq, max_ts, max_ms, hit_gap, drops)) }
fn wal_object_path_for(meta: &dyn MetadataCommitBackend, writer_epoch: Epoch, seq: u64) -> String {
    if meta.uses_epoch_paths() { epoch_wal_path(writer_epoch, seq) } else { wal_path(seq) } }
struct CommitRequest { tenant_id: TenantId, ops: Vec<WriteOp>, approx_bytes: usize, durability: Durability, on_ordered: Option<ElrReleaseFn>, resp_tx: oneshot::Sender<DbResult<Lsn>>, permit: CommitPermit }
struct StreamCommitRequest { tenant_id: TenantId, ops: WriteOpStream, durability: Durability, on_ordered: Option<ElrReleaseFn>, resp_tx: oneshot::Sender<DbResult<Lsn>>, permit: CommitPermit }
enum CommitItem { Req(CommitRequest), StreamReq(StreamCommitRequest), AdvanceLsn { min_lsn: Lsn, resp_tx: oneshot::Sender<DbResult<Lsn>> }, Drain(oneshot::Sender<()>), DropTenant { tid: TenantId, resp_tx: oneshot::Sender<DbResult<()>> } }
struct PendingWal {
    queued_at: Instant,
    wref: WalEntryRef,
    seg: Option<Box<WalSegment>>,
    encoded: Option<Bytes>,
    manifest_id: u64,
    sync_waiters: Vec<(oneshot::Sender<DbResult<Lsn>>, Lsn)>,
    ack: Option<oneshot::Sender<Result<(), ConditionalPutError>>>,
    permits: Vec<CommitPermit>,
}
enum PersistJob { Wal(PendingWal), Drain(oneshot::Sender<()>) }
struct PrimaryInner { lease_fence: std::sync::OnceLock<lease_fence::LeaseFence>, core: LsmCore, manifest_coord: Arc<ManifestCoordinator>, meta_backend: Arc<dyn MetadataCommitBackend>,
    writer_epoch: Epoch, fenced: Arc<AtomicBool>, apply_lock: SyncMutex<()>, flush_lock: AsyncMutex<()>, compaction_lock: AsyncMutex<()>, gc_lock: AsyncMutex<()>,
    flush_notify: Notify, durable_wal_seq: AtomicU64, durable_lsn: AtomicU64, durable_commit_ms: AtomicU64, max_sync_elr_lsn: AtomicU64, durable_notify: Notify,
    readable_lsn: AtomicU64, commit_queue: Arc<CommitQueue>,
    wal_ring: WalRingBuffer, repl_tx: broadcast::Sender<ReplicationEvent>, group_commit_batches: AtomicU64, group_commit_txns: AtomicU64,
    shutdown: AtomicBool, watermark_fn: RwLock<Option<WatermarkFn>>, io_limiter: CompactionIoLimiter, }
impl PrimaryInner {
    #[inline] fn check_unfenced(&self) -> DbResult<()> { if self.fenced.load(Ordering::Acquire) || self.lease_expired() { Err(DbError::WriterFenced) } else { Ok(()) } }
    #[inline] fn check_writable(&self) -> DbResult<()> { if self.check_unfenced().is_err() || self.shutdown.load(Ordering::Acquire) { Err(DbError::WriterFenced) } else { Ok(()) } }
    #[inline] fn compaction_cancelled(&self) -> bool { self.shutdown.load(Ordering::Acquire) || self.fenced.load(Ordering::Acquire) }
    fn install_manifest(&self, mut u: Manifest) -> u64 { let mut g = self.core.state.write();
        if u.manifest_id > g.manifest.manifest_id {
            for (&tid, &dlsn) in &g.manifest.dropped_tenants { u.dropped_tenants.entry(tid).and_modify(|cur| *cur = (*cur).min(dlsn)).or_insert(dlsn); }
            let mid = u.manifest_id; g.manifest = Arc::new(u); mid
        } else { g.manifest.manifest_id }
        } fn emit_manifest_event(&self, manifest_id: u64) {
        if self.repl_tx.receiver_count() > 0 { let _ = self.repl_tx.send(ReplicationEvent { wal_seq: 0, commit_lsn: self.core.visible_lsn.load(Ordering::Acquire), manifest_id, writer_epoch: self.writer_epoch, inline_wal_bytes: None }); }
        } fn publish_durable_wal(&self, wal_seq: u64, commit_lsn: Lsn, commit_ms: u64, manifest_id: u64, encoded: Bytes) {
        self.durable_wal_seq.fetch_max(wal_seq, Ordering::AcqRel); self.durable_lsn.fetch_max(commit_lsn, Ordering::AcqRel);
        self.readable_lsn.fetch_max(commit_lsn, Ordering::Release);
        self.durable_commit_ms.fetch_max(commit_ms, Ordering::AcqRel);
        self.durable_notify.notify_waiters(); self.wal_ring.push(wal_seq, encoded.clone());
        if self.repl_tx.receiver_count() > 0 { let _ = self.repl_tx.send(ReplicationEvent { wal_seq, commit_lsn, manifest_id, writer_epoch: self.writer_epoch, inline_wal_bytes: (encoded.len() <= INLINE_SSE_WAL_MAX_BYTES).then_some(encoded) }); }
        } fn effective_gc_ts(&self, hint: Lsn) -> Lsn { let vis = self.core.visible_lsn.load(Ordering::Acquire);
        let flushed = self.core.state.read().manifest.last_flushed_ts;
        let readable = if self.core.cfg.readable_snapshots { self.readable_lsn.load(Ordering::Acquire) } else { vis };
        hint.min(vis).min(flushed).min(readable).min(self.watermark_fn.read().as_ref().map_or(vis, |f| f())) }
    async fn wait_atomic_ge(&self, atom: &AtomicU64, req: u64) -> DbResult<()> { while atom.load(Ordering::Acquire) < req {
            self.check_unfenced()?; let fut = self.durable_notify.notified(); tokio::pin!(fut); fut.as_mut().enable();
            if atom.load(Ordering::Acquire) >= req { break; } self.check_unfenced()?; fut.await; } Ok(()) }
    async fn drain_immutables_fifo(&self, trigger_compaction: bool) -> DbResult<()> {
        let mut need_compact = false;
        {
            let _guard = self.flush_lock.lock().await;
            loop {
                let Some(imm) = self.core.state.read().immutables.front().cloned() else { break; };
                self.wait_atomic_ge(&self.durable_wal_seq, imm.max_wal_seq()).await?;
                self.check_unfenced()?;
                match flush_memtable_cached(&self.core.store, &self.manifest_coord, &imm, &self.core.cfg, self.core.cfg.replicated_wal.then_some(&self.core.cache)).await {
                    Ok(opt_m) => {
                        let (mid, l0_len) = {
                            let mut g = self.core.state.write();
                            if let Some(pos) = g.immutables.iter().position(|m| Arc::ptr_eq(m, &imm)) { g.immutables.remove(pos); }
                            match opt_m {
                                Some(mut nm) => {
                                    let r = (Some(nm.manifest_id), nm.l0_ssts.len());
                                    if nm.manifest_id > g.manifest.manifest_id {
                                        for (&tid, &dlsn) in &g.manifest.dropped_tenants { nm.dropped_tenants.entry(tid).and_modify(|cur| *cur = (*cur).min(dlsn)).or_insert(dlsn); }
                                        g.manifest = Arc::new(nm);
                                    }
                                    r
                                }
                                None => (None, 0),
                            }
                        };
                        if let Some(id) = mid {
                            self.emit_manifest_event(id);
                            if trigger_compaction && l0_len >= self.core.cfg.l0_compaction_trigger { need_compact = true; }
                        }
                        // Reclaiming thousands of skip-list nodes can take as
                        // long as the flush. Bound this to one table at a time.
                        if self.core.cfg.replicated_wal {
                            tokio::task::spawn_blocking(move || drop(imm)).await
                                .map_err(|e| DbError::Internal(format!("reclaiming immutable memtable: {e}")))?;
                        }
                    }
                    Err(DbError::WriterFenced) => { self.fenced.store(true, Ordering::Release); self.durable_notify.notify_waiters(); return Err(DbError::WriterFenced); }
                    Err(e) => return Err(e),
                }
            }
        }
        if trigger_compaction && self.core.state.read().manifest.l0_ssts.len() >= self.core.cfg.l0_compaction_trigger { need_compact = true; }
        if need_compact {
            let _cg = self.compaction_lock.lock().await;
            let safe = self.effective_gc_ts(self.core.visible_lsn.load(Ordering::Acquire));
            let cancel = || self.compaction_cancelled();
            let on_m = |cm: Manifest| { self.emit_manifest_event(self.install_manifest(cm)); };
            if let Err(e) = compact_l0_to_l1_with_limiter(&self.core.store, &self.core.cache, &self.manifest_coord, safe, &self.core.cfg, false, &self.io_limiter, &cancel, &on_m).await
                && !matches!(e, DbError::WriterFenced)
            {
                tracing::error!("background compaction failed: {e}");
            }
        }
        Ok(()) } }
pub struct PrimaryStorage { inner: Arc<PrimaryInner>, commit_tx: mpsc::UnboundedSender<CommitItem> }
impl Drop for PrimaryStorage {
    fn drop(&mut self) {
        self.inner.shutdown.store(true, Ordering::Release);
        self.inner.flush_notify.notify_one();
        self.inner.durable_notify.notify_waiters();
    }
}
impl PrimaryStorage { pub async fn open(cfg: StorageConfig) -> DbResult<Arc<Self>> { Self::open_with_lease_context(cfg, 0, None).await }
    pub async fn open_with_lease_term(cfg: StorageConfig, lease_term: u64) -> DbResult<Arc<Self>> { Self::open_with_lease_context(cfg, lease_term, None).await }
    pub async fn open_with_lease_context(cfg: StorageConfig, lease_term: u64, ha_lease_id: Option<i64>) -> DbResult<Arc<Self>> {
        if cfg.local_append_wal && (lease_term != 0 || ha_lease_id.is_some() || !matches!(cfg.coordinator, simpledb_common::config::CoordinatorConfig::ObjectStore)) {
            return Err(DbError::Storage("local append WAL requires a private primary without HA or etcd".into()));
        }
        let store = ObjectStoreClient::open(&cfg.object_store, cfg.local_append_wal)?; let meta = build_metadata_backend(&cfg.coordinator, store.clone()).await?;
        Self::open_with_backends(cfg, store, meta, lease_term, ha_lease_id).await }
    pub async fn open_with_backends(cfg: StorageConfig, store: ObjectStoreClient, meta: Arc<dyn MetadataCommitBackend>, lease_term: u64, ha_lease_id: Option<i64>) -> DbResult<Arc<Self>> {
        if let Some(voters) = &cfg.wal_voters {
            if ha_lease_id.is_none() || cfg.local_append_wal || cfg.wal_upload_concurrency != 1 {
                return Err(DbError::Storage("dedicated WAL voters require the HA lease, exclusive ordered WAL and etcd full".into()));
            }
            meta.replicated_backend().ok_or_else(|| DbError::Storage("WAL voters require etcd full".into()))?
                .configure_voters(voters, cfg.replicated_wal)?;
        }
        let wal_worker = if cfg.replicated_wal {
            if cfg.wal_upload_concurrency != 1 || cfg.local_append_wal {
                return Err(DbError::Storage("replicated WAL requires wal_upload_concurrency=1 and local_append_wal=false".into()));
            }
            Some(wal_persist::prepare_worker(meta.clone()).await?)
        } else { None };
        if !(1..=4).contains(&cfg.wal_upload_concurrency)
            || (cfg.wal_upload_concurrency > 1 && meta.wal_upload_backend().is_none()) {
            return Err(DbError::Storage("wal_upload_concurrency must be 1..=4; parallel PUT requires etcd full".into()));
        }
        if cfg.local_append_wal != store.uses_append_wal() || (cfg.local_append_wal && (lease_term != 0 || ha_lease_id.is_some() || meta.uses_epoch_paths())) {
            return Err(DbError::Storage("append WAL requires matching private local storage and object coordination".into()));
        }
        let fenced = Arc::new(AtomicBool::new(false));
        let manifest_coord = Arc::new(ManifestCoordinator::open_with_backend(meta.clone(), fenced.clone(), lease_term, ha_lease_id).await?);
        let cache = TieredCache::new(cfg.block_cache_bytes, cfg.local_disk_cache_dir.clone());
        let mut manifest = manifest_coord.current().await; let (writer_epoch, active) = (manifest.writer_epoch, Arc::new(MemTable::for_storage(&cfg)));
        // A switch back to synchronous objects must first archive any tail left
        // by a prior replicated writer. The epoch fence prevents new arrivals.
        if !cfg.replicated_wal && let Some(backend) = meta.replicated_backend() {
            while backend.archive(writer_epoch).await?.archived > 0 {}
        }
        let (mut max_wal_seq, replay_ts, mut max_commit_ms, _, mut replayed_drops) = replay_wals_after(&store, &*meta, &active, manifest.last_flushed_wal_seq, Some(writer_epoch), None, false).await
        .inspect_err(|e| { if matches!(e, DbError::WriterFenced) { fenced.store(true, Ordering::Release); } })?;
        max_commit_ms = max_commit_ms.max(manifest.last_flushed_unix_ms);
        if max_commit_ms == 0 && manifest.last_flushed_wal_seq > 0
            && let Ok(Some(wref)) = meta.get_wal_ref(manifest.last_flushed_wal_seq).await
        {
            if wref.commit_unix_ms > 0 {
                max_commit_ms = max_commit_ms.max(wref.commit_unix_ms);
            } else if let Ok(Some(raw)) = read_wal(&store, Some(&*meta), wref.wal_seq, &wref.object_path).await
                && let Ok(seg) = WalSegment::decode(&raw)
            {
                max_commit_ms = max_commit_ms.max(seg.commit_unix_ms);
            }
        }
        let mut backfilled_wal_seq = None;
        if manifest.last_flushed_wal_seq > 0 && meta.get_wal_ref(manifest.last_flushed_wal_seq).await?.is_none() {
            let backfill_seq = manifest.last_flushed_wal_seq;
            let backfill_ms = manifest.last_flushed_unix_ms.max(max_commit_ms).max(now_unix_ms());
            max_commit_ms = max_commit_ms.max(backfill_ms);
            let marker = WalSegment {
                writer_epoch,
                wal_seq: backfill_seq,
                min_ts: manifest.last_flushed_ts,
                max_ts: manifest.last_flushed_ts,
                commit_unix_ms: backfill_ms,
                is_fence_marker: false,
                records: vec![TxnWalRecord { commit_ts: manifest.last_flushed_ts, tenant_id: 0, ops: Vec::new() }],
                dropped_tenants: Vec::new(),
                required_manifest_id: manifest.manifest_id,
            };
            let wref = WalEntryRef {
                wal_seq: backfill_seq,
                writer_epoch,
                max_ts: manifest.last_flushed_ts,
                commit_unix_ms: backfill_ms,
                object_path: wal_object_path_for(&*meta, writer_epoch, backfill_seq),
                is_fence_marker: false,
                content_digest: None,
            };
            match meta.commit_wal_segment(&wref, marker.encode()?, writer_epoch).await {
                Ok(()) => { backfilled_wal_seq = Some(backfill_seq); }
                Err(ConditionalPutError::AlreadyExists) => match meta.get_wal_ref(backfill_seq).await? {
                    Some(ex) if ex.writer_epoch <= writer_epoch => {
                        let Some(raw) = read_wal(&store, Some(&*meta), ex.wal_seq, &ex.object_path).await? else {
                            return Err(DbError::Corruption(format!("missing WAL object during backfill recovery: {}", ex.object_path)));
                        };
                        let seg = WalSegment::decode(&raw)?;
                        if seg.writer_epoch > writer_epoch {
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
        let mut max_ts = manifest.last_flushed_ts.max(replay_ts); loop { let fseq = max_wal_seq + 1;
            max_commit_ms = max_commit_ms.max(now_unix_ms());
            let fence_seg = WalSegment::fence_marker_at(writer_epoch, fseq, max_ts, max_commit_ms);
            let wref = WalEntryRef { wal_seq: fseq, writer_epoch, max_ts, commit_unix_ms: max_commit_ms, object_path: wal_object_path_for(&*meta, writer_epoch, fseq), is_fence_marker: true, content_digest: None };
            match meta.commit_wal_segment(&wref, fence_seg.encode()?, writer_epoch).await { Ok(()) => { max_wal_seq = fseq; break; }
            Err(ConditionalPutError::AlreadyExists) => match meta.get_wal_ref(fseq).await? {
            Some(existing) if existing.writer_epoch <= writer_epoch => {
                let Some(raw) = read_wal(&store, Some(&*meta), existing.wal_seq, &existing.object_path).await? else {
                    return Err(DbError::Corruption(format!("missing WAL object during recovery: {}", existing.object_path)));
                };
                let seg = WalSegment::decode(&raw)?;
                if seg.writer_epoch > writer_epoch { fenced.store(true, Ordering::Release); return Err(DbError::WriterFenced); }
                apply_wal_ops(&active, &seg); replayed_drops.extend_from_slice(&seg.dropped_tenants);
                max_ts = max_ts.max(seg.max_ts); max_commit_ms = max_commit_ms.max(seg.commit_unix_ms); max_wal_seq = fseq;
            }
            _ => { fenced.store(true, Ordering::Release); return Err(DbError::WriterFenced); } },
            Err(ConditionalPutError::Other(e)) => return Err(e), } }
        let need_drop_update = replayed_drops.iter().any(|(tid, dlsn)| manifest.dropped_tenants.get(tid).is_none_or(|cur| *cur > *dlsn));
        let need_backfill_epoch = backfilled_wal_seq.is_some() && meta.uses_epoch_paths();
        if need_drop_update || need_backfill_epoch {
            manifest = manifest_coord.update(|m| {
                for &(tid, dlsn) in &replayed_drops { m.dropped_tenants.entry(tid).and_modify(|cur| *cur = (*cur).min(dlsn)).or_insert(dlsn); }
                if let Some(bseq) = backfilled_wal_seq && need_backfill_epoch {
                    if let Some(last) = m.epoch_wal_history.iter_mut().find(|r| r.writer_epoch == writer_epoch) {
                        last.first_wal_seq = last.first_wal_seq.min(bseq);
                        last.last_wal_seq = last.last_wal_seq.max(bseq);
                    } else {
                        m.epoch_wal_history.push(EpochWalRange { writer_epoch, first_wal_seq: bseq, last_wal_seq: bseq });
                    }
                }
            }).await?;
        }
        let ((commit_tx, commit_rx), (repl_tx, _), wal_ring_bytes, io_limit_bps) = (mpsc::unbounded_channel(), broadcast::channel(1024), cfg.wal_ring_buffer_bytes, cfg.compaction_io_limit_bytes_per_sec);
        let commit_queue = CommitQueue::new(&cfg);
        let inner = Arc::new(PrimaryInner {
            lease_fence: std::sync::OnceLock::new(),
            core: LsmCore::new(cfg, store, cache, active, manifest, max_ts), manifest_coord, meta_backend: meta, writer_epoch, fenced,
            apply_lock: SyncMutex::new(()), flush_lock: AsyncMutex::new(()), compaction_lock: AsyncMutex::new(()), gc_lock: AsyncMutex::new(()), flush_notify: Notify::new(),
            durable_wal_seq: AtomicU64::new(max_wal_seq), durable_lsn: AtomicU64::new(max_ts), durable_commit_ms: AtomicU64::new(max_commit_ms), max_sync_elr_lsn: AtomicU64::new(max_ts), durable_notify: Notify::new(),
            readable_lsn: AtomicU64::new(max_ts), commit_queue,
            wal_ring: WalRingBuffer::new(wal_ring_bytes), repl_tx, group_commit_batches: AtomicU64::new(0), group_commit_txns: AtomicU64::new(0), shutdown: AtomicBool::new(false), watermark_fn: RwLock::new(None),
            io_limiter: CompactionIoLimiter::new(io_limit_bps),
            });
        let commits = run_group_commit_loop(inner.clone(), max_wal_seq, max_commit_ms, commit_rx);
        if let Some(worker) = wal_worker {
            worker.send(Box::pin(commits)).map_err(|_| DbError::Internal("WAL worker stopped during open".into()))?;
            if inner.core.cfg.wal_voters.is_some() {
                tokio::spawn(wal_persist::run_indexer(Arc::downgrade(&inner)));
            }
            tokio::spawn(wal_persist::run_archiver(Arc::downgrade(&inner)));
        } else {
            tokio::spawn(commits);
        }
        tokio::spawn(run_background_gc(Arc::downgrade(&inner)));
        tokio::spawn(run_background_flush_compaction(inner.clone())); Ok(Arc::new(Self { inner, commit_tx })) }
    pub fn subscribe_replication(&self) -> broadcast::Receiver<ReplicationEvent> { self.inner.repl_tx.subscribe() }
    pub fn get_wal_from_ring(&self, wal_seq: u64) -> Option<Bytes> { self.inner.wal_ring.get(wal_seq) }
    pub fn is_fenced(&self) -> bool { self.inner.check_unfenced().is_err() }
    pub fn mark_fenced(&self) { self.inner.fenced.store(true, Ordering::Release); self.inner.flush_notify.notify_one(); self.inner.durable_notify.notify_waiters(); }
    pub async fn compact_level_with_budget(&self, src_level_idx: usize, budget_bytes: u64, safe_gc_ts: Lsn) -> DbResult<bool> {
        let _cg = self.inner.compaction_lock.lock().await;
        let cancel = || self.inner.compaction_cancelled();
        let on_m = |u: Manifest| { self.inner.emit_manifest_event(self.inner.install_manifest(u)); };
        Ok(compact_level_if_over_budget_with_limiter(&self.inner.core.store, &self.inner.core.cache, &self.inner.manifest_coord, self.inner.effective_gc_ts(safe_gc_ts), &self.inner.core.cfg, src_level_idx, budget_bytes, &self.inner.io_limiter, &cancel, &on_m).await?.is_some()) }
    pub async fn graceful_shutdown(&self) -> DbResult<()> {
        self.inner.shutdown.store(true, Ordering::Release);
        self.inner.flush_notify.notify_one();
        let (done_tx, done_rx) = oneshot::channel();
        if self.commit_tx.send(CommitItem::Drain(done_tx)).is_ok() { let _ = done_rx.await; }
        if !self.is_fenced() { let _ = self.flush_memtable().await; }
        self.mark_fenced();
        Ok(()) } }
fn try_add_to_batch(req: CommitRequest, batch: &mut Vec<CommitRequest>, batch_bytes: &mut usize, tenant_bytes: &mut HashMap<TenantId, usize>, deferred: &mut VecDeque<CommitRequest>, cap: usize) -> bool {
    let tb = tenant_bytes.get(&req.tenant_id).copied().unwrap_or(0);
    if tb > 0 && tb + req.approx_bytes > cap { deferred.push_back(req); return false; } *batch_bytes += req.approx_bytes;
    *tenant_bytes.entry(req.tenant_id).or_insert(0) += req.approx_bytes; batch.push(req); true }
fn apply_memtable_only(inner: &PrimaryInner, seg: &WalSegment, cur_ts: Lsn, has_sync: bool) -> (bool, u64) {
    let (should_freeze, manifest_id, tc, tcat) = { let _alock = inner.apply_lock.lock();
        let (active, mid) = { let g = inner.core.state.read(); (g.active.clone(), g.manifest.manifest_id) };
        let (tc, tcat) = apply_wal_ops(&active, seg); let freeze = active.approx_size() >= inner.core.cfg.memtable_size_bytes && {
            let mut g = inner.core.state.write();
            if Arc::ptr_eq(&g.active, &active) && g.active.approx_size() >= inner.core.cfg.memtable_size_bytes {
            let frozen = std::mem::replace(&mut g.active, Arc::new(MemTable::for_storage(&inner.core.cfg))); g.immutables.push_back(frozen); true } else { false }
            }; (freeze, mid, tc, tcat) }; if has_sync { inner.max_sync_elr_lsn.fetch_max(cur_ts, Ordering::Release); }
    inner.core.bump_meta_epochs(tc, &tcat, false, seg.max_ts); inner.core.visible_lsn.store(cur_ts, Ordering::Release);
    // An async batch may extend the readable prefix only past already durable sync batches.
    if !has_sync && inner.durable_lsn.load(Ordering::Acquire) >= inner.max_sync_elr_lsn.load(Ordering::Acquire) {
        inner.readable_lsn.fetch_max(cur_ts, Ordering::Release);
    }
    inner.group_commit_batches.fetch_add(1, Ordering::Relaxed);
    inner.group_commit_txns.fetch_add(seg.records.len() as u64, Ordering::Relaxed); (should_freeze, manifest_id) }
async fn run_group_commit_loop(inner: Arc<PrimaryInner>, mut wal_seq: u64, mut last_commit_ms: u64, mut rx: mpsc::UnboundedReceiver<CommitItem>) {
    let (mut deferred, mut pending_drains, mut pending_drops, mut pending_streams, mut pending_advances, cfg) = (VecDeque::new(), Vec::new(), Vec::<(TenantId, oneshot::Sender<DbResult<()>>)>::new(), Vec::<StreamCommitRequest>::new(), Vec::<(Lsn, oneshot::Sender<DbResult<Lsn>>)>::new(), &inner.core.cfg);
    let flush_window = Duration::from_millis(cfg.group_commit_interval_ms.max(1));
    let mut last_sync_dispatch = None::<tokio::time::Instant>;
    let mut last_sync_count = 0;
    let mut relative_arrival_rate = 2.0;
    let mut skip_linger = 0u8;
    let (persist_tx, persist_rx) = mpsc::channel(4096);
    let persist_handle = tokio::spawn(wal_persist::run(inner.clone(), persist_rx));
    loop {
        if deferred.is_empty() && !pending_drains.is_empty() { for d in pending_drains.drain(..) { let _ = persist_tx.send(PersistJob::Drain(d)).await; } }
        if deferred.is_empty() && !pending_drops.is_empty() { for (tid, resp_tx) in pending_drops.drain(..) {
            let res: DbResult<()> = async { let (dtx, drx) = oneshot::channel();
            persist_tx.send(PersistJob::Drain(dtx)).await.map_err(|_| DbError::Internal("wal persister closed".into()))?; let _ = drx.await;
            inner.check_unfenced()?; let drop_lsn = inner.core.visible_lsn.load(Ordering::Acquire).saturating_add(1);
            wal_seq += 1; last_commit_ms = last_commit_ms.max(now_unix_ms());
            let seg = WalSegment { writer_epoch: inner.writer_epoch, wal_seq, min_ts: drop_lsn, max_ts: drop_lsn, commit_unix_ms: last_commit_ms, is_fence_marker: false, records: vec![TxnWalRecord { commit_ts: drop_lsn, tenant_id: 0, ops: Vec::new() }], dropped_tenants: vec![(tid, drop_lsn)], required_manifest_id: 0 };
            let (encoded, (ack_tx, ack_rx)) = (seg.encode()?, oneshot::channel());
            let wref = WalEntryRef { wal_seq, writer_epoch: inner.writer_epoch, max_ts: drop_lsn, commit_unix_ms: last_commit_ms, object_path: wal_object_path_for(&*inner.meta_backend, inner.writer_epoch, wal_seq), is_fence_marker: false, content_digest: None };
            persist_tx.send(PersistJob::Wal(PendingWal { queued_at: Instant::now(), wref, seg: None, encoded: Some(encoded.clone()), manifest_id: 0, sync_waiters: Vec::new(), ack: Some(ack_tx), permits: Vec::new() })).await.map_err(|_| DbError::Internal("wal persister closed".into()))?;
            match ack_rx.await { Ok(Ok(())) => {} Ok(Err(ConditionalPutError::AlreadyExists)) => return Err(DbError::WriterFenced),
            Ok(Err(ConditionalPutError::Other(e))) => {
            if !matches!(inner.meta_backend.get_wal_ref(wal_seq).await, Ok(None)) { inner.fenced.store(true, Ordering::Release); inner.durable_notify.notify_waiters(); } else { wal_seq -= 1; }
            return Err(e); } Err(_) => return Err(DbError::Internal("wal persister dropped".into())), }
            inner.check_unfenced()?;
            inner.core.apply_wal_drops(&[(tid, drop_lsn)]);
            let mut drop_cat = TouchedCatalogTenants::default(); drop_cat.record(tid);
            inner.core.bump_meta_epochs(true, &drop_cat, false, drop_lsn); inner.core.visible_lsn.store(drop_lsn, Ordering::Release);
            match inner.manifest_coord.update(|m| { m.dropped_tenants.entry(tid).or_insert(drop_lsn); }).await {
                Ok(m) => {
                    inner.check_unfenced()?;
                    let mid = inner.install_manifest(m);
                    inner.emit_manifest_event(mid);
                    inner.publish_durable_wal(wal_seq, drop_lsn, last_commit_ms, mid, encoded);
                    Ok(())
                }
                Err(e) => {
                    let cur_mid = inner.core.state.read().manifest.manifest_id;
                    inner.publish_durable_wal(wal_seq, drop_lsn, last_commit_ms, cur_mid, encoded);
                    inner.fenced.store(true, Ordering::Release);
                    inner.durable_notify.notify_waiters();
                    Err(e)
                }
            } }.await;
            let _ = resp_tx.send(res); } }
        if deferred.is_empty() && !pending_advances.is_empty() { for (target_min_lsn, resp_tx) in pending_advances.drain(..) {
            let res: DbResult<Lsn> = async {
                let (dtx, drx) = oneshot::channel();
                persist_tx.send(PersistJob::Drain(dtx)).await.map_err(|_| DbError::Internal("wal persister closed".into()))?;
                let _ = drx.await;
                inner.check_unfenced()?;
                let cur = inner.core.visible_lsn.load(Ordering::Acquire);
                if cur >= target_min_lsn { return Ok(cur); }
                wal_seq += 1;
                last_commit_ms = last_commit_ms.max(now_unix_ms());
                let seg = WalSegment::fence_marker_at(inner.writer_epoch, wal_seq, target_min_lsn, last_commit_ms);
                let (encoded, (ack_tx, ack_rx)) = (seg.encode()?, oneshot::channel());
                let wref = WalEntryRef { wal_seq, writer_epoch: inner.writer_epoch, max_ts: target_min_lsn, commit_unix_ms: last_commit_ms, object_path: wal_object_path_for(&*inner.meta_backend, inner.writer_epoch, wal_seq), is_fence_marker: true, content_digest: None };
                persist_tx.send(PersistJob::Wal(PendingWal { queued_at: Instant::now(), wref, seg: None, encoded: Some(encoded.clone()), manifest_id: 0, sync_waiters: Vec::new(), ack: Some(ack_tx), permits: Vec::new() })).await.map_err(|_| DbError::Internal("wal persister closed".into()))?;
                match ack_rx.await {
                    Ok(Ok(())) => {}
                    Ok(Err(ConditionalPutError::AlreadyExists)) => return Err(DbError::WriterFenced),
                    Ok(Err(ConditionalPutError::Other(e))) => {
                        if !matches!(inner.meta_backend.get_wal_ref(wal_seq).await, Ok(None)) { inner.fenced.store(true, Ordering::Release); inner.durable_notify.notify_waiters(); } else { wal_seq -= 1; }
                        return Err(e);
                    }
                    Err(_) => return Err(DbError::Internal("wal persister dropped".into())),
                }
                inner.check_unfenced()?;
                let cur_mid = inner.core.state.read().manifest.manifest_id;
                inner.core.visible_lsn.store(target_min_lsn, Ordering::Release);
                inner.publish_durable_wal(wal_seq, target_min_lsn, last_commit_ms, cur_mid, encoded);
                Ok(target_min_lsn)
            }.await;
            let _ = resp_tx.send(res);
        } }
        if deferred.is_empty() && !pending_streams.is_empty() { for req in pending_streams.drain(..) {
            let StreamCommitRequest { tenant_id, ops, durability, on_ordered, resp_tx, permit } = req;
            if resp_tx.is_closed() {
                if let Some(cb) = on_ordered { cb(); }
                continue;
            }
            permit.record_dequeued();
            let res: DbResult<Lsn> = async {
                let (dtx, drx) = oneshot::channel();
                persist_tx.send(PersistJob::Drain(dtx)).await.map_err(|_| DbError::Internal("wal persister closed".into()))?;
                let _ = drx.await;
                inner.check_unfenced()?;
                {
                    let _alock = inner.apply_lock.lock();
                    let mut g = inner.core.state.write();
                    if !g.active.is_empty() {
                        let f = std::mem::replace(&mut g.active, Arc::new(MemTable::for_storage(cfg)));
                        g.immutables.push_back(f);
                    }
                }
                inner.drain_immutables_fifo(false).await?;
                inner.check_unfenced()?;
                let commit_ts = inner.core.visible_lsn.load(Ordering::Acquire).saturating_add(1);
                let next_wal_seq = wal_seq + 1;
                let commit_ms = last_commit_ms.max(now_unix_ms());
                let chunk_cap = cfg.memtable_size_bytes.clamp(256 * 1024, 8 * 1024 * 1024);
                let (blk_sz, bloom_bits) = (cfg.sst_block_size_bytes, cfg.bloom_bits_per_key);
                // Offload blocking spill-file reads + LZ4/Bloom SST chunk building off the Tokio sequencer worker!
                let (chunk_tx, mut chunk_rx) = mpsc::channel::<DbResult<crate::sstable::BuiltSst>>(8);
                let build_handle = tokio::task::spawn_blocking(move || -> DbResult<(bool, TouchedCatalogTenants)> {
                    let mut ops = ops;
                    let (mut builder, mut approx_bytes) = (SstBuilder::new(blk_sz, bloom_bits), 0usize);
                    let (mut tc, mut tcat, mut prev_key) = (false, TouchedCatalogTenants::default(), None::<Bytes>);
                    for item in ops.by_ref() {
                        let op = item?;
                        let key = op.key().clone();
                        if let Some(prev) = &prev_key && key <= *prev {
                            return Err(DbError::Internal("streaming commit keys must be strictly ascending".into()));
                        }
                        if key.first() == Some(&NS_CLUSTER_META) { tc = true; }
                        else if key.first() == Some(&NS_TENANT) && key.len() > 10 && key[9] == TENANT_NS_CATALOG && !key[10..].starts_with(b"seq/") && !key[10..].starts_with(b"idem/") && !(matches!(op, WriteOp::Put { .. }) && key[10..].starts_with(b"jpath/")) && let Some(ctid) = extract_tenant_id(&key) {
                            tcat.record(ctid);
                        }
                        let val = match op { WriteOp::Put { value, .. } => EntryValue::Put(value), WriteOp::Delete { .. } => EntryValue::Delete };
                        let ikey = encode_mvcc_key(&key, commit_ts);
                        approx_bytes += ikey.len() + val.approx_len() + 16;
                        builder.add(ikey, val)?;
                        prev_key = Some(key);
                        if approx_bytes >= chunk_cap && !builder.is_empty() {
                            let flushed = std::mem::replace(&mut builder, SstBuilder::new(blk_sz, bloom_bits));
                            let built = flushed.finish()?;
                            approx_bytes = 0;
                            if chunk_tx.blocking_send(Ok(built)).is_err() { return Ok((tc, tcat)); }
                        }
                    }
                    drop(ops); // Release spill handle immediately so `.spill` file is unlinked before commit completes!
                    if !builder.is_empty() {
                        let built = builder.finish()?;
                        let _ = chunk_tx.blocking_send(Ok(built));
                    }
                    Ok((tc, tcat))
                });
                // Upload SST chunks with bounded concurrency (up to 8 in-flight PUTs, preserving ascending key order).
                let mut new_ssts = Vec::new();
                let mut upload_err = None::<DbError>;
                let mut in_flight = futures::stream::FuturesOrdered::new();
                let mut rx_open = true;
                while rx_open || !in_flight.is_empty() {
                    if let Err(e) = inner.check_unfenced() { upload_err = Some(e); break; }
                    if in_flight.len() < 8 && rx_open {
                        tokio::select! {
                            biased;
                            Some(done) = in_flight.next(), if !in_flight.is_empty() => match done {
                                Ok(meta) => new_ssts.push(meta),
                                Err(e) => { upload_err = Some(e); break; }
                            },
                            chunk_opt = chunk_rx.recv() => match chunk_opt {
                                Some(Ok(built)) => {
                                    let store = inner.core.store.clone();
                                    in_flight.push_back(async move { write_built_sst(&store, 0, "l0", built, None).await });
                                }
                                Some(Err(e)) => { upload_err = Some(e); break; }
                                None => rx_open = false,
                            },
                        }
                    } else if let Some(done) = in_flight.next().await {
                        match done {
                            Ok(meta) => new_ssts.push(meta),
                            Err(e) => { upload_err = Some(e); break; }
                        }
                    }
                }
                while let Some(done) = in_flight.next().await {
                    if let Ok(meta) = done { new_ssts.push(meta); }
                }
                drop(chunk_rx);
                let build_res = build_handle.await.map_err(|e| DbError::Internal(format!("spill stream builder task failed: {e}")))?;
                if let Some(e) = upload_err {
                    for s in &new_ssts { let _ = inner.core.store.delete(&s.path).await; }
                    return Err(e);
                }
                let (tc, tcat) = match build_res {
                    Ok(meta_flags) => meta_flags,
                    Err(e) => {
                        for s in &new_ssts { let _ = inner.core.store.delete(&s.path).await; }
                        return Err(e);
                    }
                };
                if let Err(e) = inner.check_unfenced() {
                    for s in &new_ssts { let _ = inner.core.store.delete(&s.path).await; }
                    return Err(e);
                }
                if new_ssts.is_empty() { return Ok(inner.core.visible_lsn.load(Ordering::Acquire)); }
                if resp_tx.is_closed() {
                    for s in &new_ssts { let _ = inner.core.store.delete(&s.path).await; }
                    return Err(DbError::Storage("streaming commit caller cancelled".into()));
                }
                let uses_epoch = inner.manifest_coord.backend().uses_epoch_paths();
                // NEVER delete `new_ssts` on ambiguous `manifest_coord.update` error (the manifest may have committed on S3/etcd)!
                let updated_manifest = inner.manifest_coord.update(|m| {
                    m.l0_ssts.extend(new_ssts.clone());
                    let prev_seq = m.last_flushed_wal_seq;
                    m.last_flushed_wal_seq = m.last_flushed_wal_seq.max(next_wal_seq);
                    m.last_flushed_ts = m.last_flushed_ts.max(commit_ts);
                    m.last_flushed_unix_ms = m.last_flushed_unix_ms.max(commit_ms);
                    if uses_epoch && next_wal_seq > 0 {
                        let cur_ep = m.writer_epoch;
                        if let Some(last) = m.epoch_wal_history.iter_mut().find(|r| r.writer_epoch == cur_ep) { last.last_wal_seq = last.last_wal_seq.max(next_wal_seq); }
                        else {
                            let first = prev_seq.max(m.epoch_wal_history.iter().filter(|r| r.writer_epoch != cur_ep).map(|r| r.last_wal_seq).max().unwrap_or(0)).saturating_add(1);
                            if next_wal_seq >= first { m.epoch_wal_history.push(EpochWalRange { writer_epoch: cur_ep, first_wal_seq: first, last_wal_seq: next_wal_seq }); }
                        }
                    }
                }).await?;
                wal_seq = next_wal_seq;
                last_commit_ms = commit_ms;
                let req_mid = updated_manifest.manifest_id;
                let marker_seg = WalSegment {
                    writer_epoch: inner.writer_epoch, wal_seq, min_ts: commit_ts, max_ts: commit_ts,
                    commit_unix_ms: commit_ms, is_fence_marker: false,
                    records: vec![TxnWalRecord { commit_ts, tenant_id, ops: Vec::new() }],
                    dropped_tenants: Vec::new(),
                    required_manifest_id: req_mid,
                };
                let encoded_marker = match marker_seg.encode() {
                    Ok(b) => b,
                    Err(e) => {
                        inner.fenced.store(true, Ordering::Release);
                        inner.durable_notify.notify_waiters();
                        return Err(e);
                    }
                };
                let wref = WalEntryRef { wal_seq, writer_epoch: inner.writer_epoch, max_ts: commit_ts, commit_unix_ms: commit_ms, object_path: wal_object_path_for(&*inner.meta_backend, inner.writer_epoch, wal_seq), is_fence_marker: false, content_digest: None };
                let mut marker_err: Option<DbError> = None;
                // Streamed rows are already in the committed manifest. This marker
                // bypasses the WAL worker, so check its lease on both sides of the RPC.
                for attempt in 0..4u32 {
                    inner.check_unfenced()?;
                    match inner.meta_backend.commit_wal_segment(&wref, encoded_marker.clone(), inner.writer_epoch).await {
                        Ok(()) => {
                            inner.check_unfenced()?;
                            inner.wal_ring.push(wal_seq, encoded_marker.clone());
                            marker_err = None;
                            break;
                        }
                        Err(ConditionalPutError::AlreadyExists) => {
                            inner.fenced.store(true, Ordering::Release);
                            inner.durable_notify.notify_waiters();
                            marker_err = Some(DbError::WriterFenced);
                            break;
                        }
                        Err(ConditionalPutError::Other(_)) if attempt < 3 => {
                            tokio::time::sleep(Duration::from_millis(10u64 << attempt)).await;
                        }
                        Err(ConditionalPutError::Other(e)) => {
                            tracing::error!(wal_seq, "streaming commit timestamp marker WAL failed after retries; fencing primary to avoid WAL gap: {e}");
                            inner.fenced.store(true, Ordering::Release);
                            inner.durable_notify.notify_waiters();
                            marker_err = Some(e);
                            break;
                        }
                    }
                }
                if let Some(e) = marker_err { return Err(e); }
                let l0_len = updated_manifest.l0_ssts.len();
                let mid = inner.install_manifest(updated_manifest);
                if durability == Durability::Sync { inner.max_sync_elr_lsn.fetch_max(commit_ts, Ordering::Release); }
                inner.core.bump_meta_epochs(tc, &tcat, false, commit_ts);
                inner.core.visible_lsn.store(commit_ts, Ordering::Release);
                inner.durable_wal_seq.fetch_max(wal_seq, Ordering::AcqRel);
                inner.durable_lsn.fetch_max(commit_ts, Ordering::AcqRel);
                inner.readable_lsn.fetch_max(commit_ts, Ordering::Release);
                inner.durable_commit_ms.fetch_max(commit_ms, Ordering::AcqRel);
                inner.durable_notify.notify_waiters();
                inner.emit_manifest_event(mid);
                inner.group_commit_batches.fetch_add(1, Ordering::Relaxed);
                inner.group_commit_txns.fetch_add(1, Ordering::Relaxed);
                if l0_len >= cfg.l0_compaction_trigger { inner.flush_notify.notify_one(); }
                Ok(commit_ts)
            }.await;
            if let Some(cb) = on_ordered { cb(); }
            drop(permit);
            let confirmed = res.is_ok() && durability == Durability::Sync;
            if resp_tx.send(res).is_ok() && confirmed { inner.commit_queue.record_sync_confirmed(1); }
        } }
        let first = match deferred.pop_front() { Some(d) => d, None => match rx.try_recv() {
            Ok(CommitItem::Req(r)) => r, Ok(CommitItem::StreamReq(s)) => { pending_streams.push(s); continue; }
            Ok(CommitItem::AdvanceLsn { min_lsn, resp_tx }) => { pending_advances.push((min_lsn, resp_tx)); continue; }
            Ok(CommitItem::Drain(d)) => { pending_drains.push(d); continue; }
            Ok(CommitItem::DropTenant { tid, resp_tx }) => { pending_drops.push((tid, resp_tx)); continue; }
            Err(_) => match rx.recv().await { Some(CommitItem::Req(r)) => r,
            Some(CommitItem::StreamReq(s)) => { pending_streams.push(s); continue; }
            Some(CommitItem::AdvanceLsn { min_lsn, resp_tx }) => { pending_advances.push((min_lsn, resp_tx)); continue; }
            Some(CommitItem::Drain(d)) => { pending_drains.push(d); continue; }
            Some(CommitItem::DropTenant { tid, resp_tx }) => { pending_drops.push((tid, resp_tx)); continue; } None => break, }, }, };
        let collection_started = Instant::now();
        let mut previous_wait_us = 0u64;
        let mut ready_after_wait = 0usize;
        let mut sample_slots = 0usize;
        let mut skipped_linger = false;
        let (mut batch, mut batch_bytes, mut tenant_bytes) = (Vec::with_capacity(32), 0usize, HashMap::new());
        // Local append has one serial sync. Accumulate arrivals while it runs, then
        // drain the ready requests even when the device used the whole wait budget.
        let local_sync_batching = cfg.local_append_wal && cfg.adaptive_group_commit;
        if local_sync_batching && first.durability == Durability::Sync
            && deferred.is_empty() && pending_drains.is_empty() && pending_drops.is_empty()
            && pending_streams.is_empty() && pending_advances.is_empty()
            && inner.durable_wal_seq.load(Ordering::Acquire) < wal_seq {
            let _ = tokio::time::timeout(flush_window.min(Duration::from_millis(5)),
                inner.wait_atomic_ge(&inner.durable_wal_seq, wal_seq)).await;
        }
        try_add_to_batch(first, &mut batch, &mut batch_bytes, &mut tenant_bytes, &mut deferred, cfg.group_commit_tenant_max_bytes);
        while batch.len() < 256 && batch_bytes < cfg.group_commit_max_bytes { let req = match deferred.pop_front() { Some(d) => d,
            None => match rx.try_recv() { Ok(CommitItem::Req(r)) => r, Ok(CommitItem::StreamReq(s)) => { pending_streams.push(s); break; }
            Ok(CommitItem::AdvanceLsn { min_lsn, resp_tx }) => { pending_advances.push((min_lsn, resp_tx)); break; }
            Ok(CommitItem::Drain(d)) => { pending_drains.push(d); break; }
            Ok(CommitItem::DropTenant { tid, resp_tx }) => { pending_drops.push((tid, resp_tx)); break; } Err(_) => break, }, };
            if !try_add_to_batch(req, &mut batch, &mut batch_bytes, &mut tenant_bytes, &mut deferred, cfg.group_commit_tenant_max_bytes) { break; }
            }
        // A light trickle can otherwise issue a sync per arrival. On the local
        // path, stop the timed collection once several writers can share the sync.
        let voter_batching = cfg.replicated_wal && cfg.adaptive_group_commit && cfg.wal_voters.is_some();
        // With two groups in flight, the next durable advance is a better
        // boundary than the previous batch size. A small batch must not
        // force the next burst to split into equally small proposals.
        let collection_target = if local_sync_batching { 8 }
            else if cfg.replicated_wal && cfg.adaptive_group_commit && !voter_batching { 32 }
            else { 256 };
        if batch.len() < collection_target && !batch.iter().all(|r| r.durability == Durability::Async) && deferred.is_empty() && pending_drains.is_empty() && pending_drops.is_empty() && pending_streams.is_empty() && pending_advances.is_empty() && batch.len() < 256 && batch_bytes < cfg.group_commit_max_bytes {
            let now = tokio::time::Instant::now();
            // Charge the collection window against the previous dispatch. Idle writers go
            // immediately; concurrent writers can share one sync even across an arrival gap.
            let mut drain_after_wait = false;
            let mut voter_wait = None;
            let (mut deadline, linger) = if cfg.adaptive_group_commit {
                let interval = flush_window.min(Duration::from_millis(5));
                let mut deadline = last_sync_dispatch.map_or(now, |last| last + interval);
                let outstanding = wal_seq.saturating_sub(inner.durable_wal_seq.load(Ordering::Acquire));
                if voter_batching {
                    drain_after_wait = true;
                    deadline = now;
                    if outstanding >= 2 {
                        // Leave at most one earlier group outstanding on a
                        // normal dispatch. A full group or a control record
                        // can still interrupt the wait during a stalled sync.
                        voter_wait = Some(wal_seq - 1);
                        deadline = now + (interval * 10).min(Duration::from_millis(20));
                    } else if batch.len() < 8 && last_sync_count < 8 {
                        // Space out small groups in a trickle. Charge time
                        // since the last dispatch so an idle write never waits.
                        if let Some(last) = last_sync_dispatch {
                            deadline = last + interval.min(Duration::from_millis(2));
                        }
                    }
                    ready_after_wait = batch.len() + rx.len();
                } else if cfg.replicated_wal {
                    drain_after_wait = true;
                    if outstanding > 0 {
                        let started = Instant::now();
                        let wait = inner.wait_atomic_ge(&inner.durable_wal_seq, wal_seq);
                        // The publisher can only send the next proposal once
                        // this one commits. Splitting arrivals while it waits
                        // can strand two partial groups on alternating syncs.
                        // Bound the wait so drain/DDL and async work can still
                        // progress when a voter or the archive is unavailable.
                        let budget = (interval * 10).min(Duration::from_millis(20));
                        let _ = tokio::time::timeout(budget, wait).await;
                        previous_wait_us = started.elapsed().as_micros() as u64;
                    }
                    ready_after_wait = batch.len() + rx.len();
                    // A large cohort of returning writers benefits from a shared
                    // commit. For smaller groups, count time already spent behind
                    // the previous quorum instead of adding a second timer.
                    let burst = last_sync_count + ready_after_wait >= collection_target * 3 / 4;
                    let coalesced = outstanding > 0 && ready_after_wait > 1
                        && inner.durable_wal_seq.load(Ordering::Acquire) >= wal_seq;
                    let idle = outstanding == 0 && last_sync_count <= 1 && deadline <= now;
                    // Clients doing several reads between commits often miss
                    // the extra window. Only skip it for already coalesced
                    // groups, and keep probing to notice a new write burst.
                    let linger = if burst && coalesced && ready_after_wait < collection_target && skip_linger > 0 {
                        skipped_linger = true;
                        skip_linger -= 1;
                        Duration::ZERO
                    } else if burst {
                        if coalesced {
                            sample_slots = last_sync_count.min(collection_target.saturating_sub(ready_after_wait));
                        }
                        interval.min(Duration::from_millis(2))
                    } else if coalesced || idle {
                        Duration::ZERO
                    } else {
                        Duration::from_micros(400)
                    };
                    deadline = tokio::time::Instant::now() + linger;
                } else if !local_sync_batching && outstanding > 0 {
                    // Coalesce arrivals behind the current sync. With multiple outstanding
                    // PUTs, allow one more interval to break a stream of singleton batches.
                    drain_after_wait = inner.meta_backend.uses_epoch_paths();
                    let budget = if cfg.wal_upload_concurrency > 1 && outstanding > 1 {
                        (interval * 2).min(Duration::from_millis(5))
                    } else { interval };
                    let wait = inner.wait_atomic_ge(&inner.durable_wal_seq, wal_seq);
                    if let Ok(Ok(())) = tokio::time::timeout(budget, wait).await {
                        deadline = deadline.max(tokio::time::Instant::now() + Duration::from_micros(350));
                    }
                }
                (deadline, interval)
            } else {
                (now + flush_window.min(Duration::from_micros(1200)), Duration::from_micros(180))
            };
            while batch.len() < collection_target && batch_bytes < cfg.group_commit_max_bytes { let now = tokio::time::Instant::now();
            // Remote persistence can consume the entire collection budget while arrivals queue.
            let item = if let Some(target) = voter_wait && now < deadline {
                tokio::select! {
                    biased;
                    _ = inner.wait_atomic_ge(&inner.durable_wal_seq, target) => {
                        deadline = tokio::time::Instant::now();
                        rx.try_recv().ok()
                    }
                    item = rx.recv() => item,
                    _ = tokio::time::sleep_until(deadline) => None,
                }
            } else if now < deadline {
                tokio::time::timeout((deadline - now).min(linger), rx.recv()).await.ok().flatten()
            } else if drain_after_wait {
                rx.try_recv().ok()
            } else {
                None
            };
            match item {
            Some(CommitItem::Req(req)) => {
            if !try_add_to_batch(req, &mut batch, &mut batch_bytes, &mut tenant_bytes, &mut deferred, cfg.group_commit_tenant_max_bytes) { break; }
            while batch.len() < 256 && batch_bytes < cfg.group_commit_max_bytes { match rx.try_recv() {
            Ok(CommitItem::Req(m)) => if !try_add_to_batch(m, &mut batch, &mut batch_bytes, &mut tenant_bytes, &mut deferred, cfg.group_commit_tenant_max_bytes) { break; },
            Ok(CommitItem::StreamReq(s)) => { pending_streams.push(s); break; }
            Ok(CommitItem::AdvanceLsn { min_lsn, resp_tx }) => { pending_advances.push((min_lsn, resp_tx)); break; }
            Ok(CommitItem::Drain(d)) => { pending_drains.push(d); break; }
            Ok(CommitItem::DropTenant { tid, resp_tx }) => { pending_drops.push((tid, resp_tx)); break; } Err(_) => break, } }
            if !deferred.is_empty() || !pending_drains.is_empty() || !pending_drops.is_empty() || !pending_streams.is_empty() || !pending_advances.is_empty() { break; } }
            Some(CommitItem::StreamReq(s)) => { pending_streams.push(s); break; }
            Some(CommitItem::AdvanceLsn { min_lsn, resp_tx }) => { pending_advances.push((min_lsn, resp_tx)); break; }
            Some(CommitItem::Drain(d)) => { pending_drains.push(d); break; }
            Some(CommitItem::DropTenant { tid, resp_tx }) => { pending_drops.push((tid, resp_tx)); break; } _ => break, } }
            if voter_wait.is_some() {
                previous_wait_us = now.elapsed().as_micros() as u64;
                ready_after_wait = batch.len() + rx.len();
            }
        }
        if inner.check_unfenced().is_err() {
            for r in batch { if let Some(cb) = r.on_ordered { cb(); } let _ = r.resp_tx.send(Err(DbError::WriterFenced)); } continue; }
        let collection_us = collection_started.elapsed().as_micros() as u64;
        if sample_slots > 0 && let Some(sent) = last_sync_dispatch {
            // Compare arrivals during the extra wait with those collected
            // since the previous dispatch. A timer overrun costs real time
            // even if many requests eventually fill the remaining slots.
            let joined = batch.len().saturating_sub(ready_after_wait).min(sample_slots);
            let extra_us = collection_us.saturating_sub(previous_wait_us).max(1);
            let prior_us = sent.elapsed().as_micros().saturating_sub(extra_us as u128);
            let ratio = (joined as f64 * prior_us as f64) / (ready_after_wait as f64 * extra_us as f64);
            relative_arrival_rate += (ratio.min(2.0) - relative_arrival_rate) * 0.25;
            if relative_arrival_rate < 0.75 { skip_linger = 7; }
            else if relative_arrival_rate < 1.0 { skip_linger = 3; }
        }
        let mut live_batch = Vec::with_capacity(batch.len());
        for req in batch {
            if req.resp_tx.is_closed() {
                if let Some(cb) = req.on_ordered { cb(); }
            } else {
                live_batch.push(req);
            }
        }
        if live_batch.is_empty() { continue; }
        wal_seq += 1; last_commit_ms = last_commit_ms.max(now_unix_ms()); let base_ts = inner.core.visible_lsn.load(Ordering::Acquire);
        let (mut cur_ts, mut records, mut sync_w, mut async_w, mut elr_cbs) = (base_ts, Vec::with_capacity(live_batch.len()), Vec::new(), Vec::new(), Vec::with_capacity(live_batch.len()));
        let mut permits = Vec::with_capacity(live_batch.len());
        let mut oldest_order_us = 0;
        for req in live_batch { cur_ts += 1; records.push(TxnWalRecord { commit_ts: cur_ts, tenant_id: req.tenant_id, ops: req.ops });
            oldest_order_us = oldest_order_us.max(req.permit.record_dequeued()); permits.push(req.permit);
            if let Some(cb) = req.on_ordered { elr_cbs.push(cb); }
            if req.durability == Durability::Async { async_w.push((req.resp_tx, cur_ts)); } else { sync_w.push((req.resp_tx, cur_ts)); } }
        let seg = WalSegment { writer_epoch: inner.writer_epoch, wal_seq, min_ts: base_ts + 1, max_ts: cur_ts, commit_unix_ms: last_commit_ms, is_fence_marker: false, records, dropped_tenants: Vec::new(), required_manifest_id: 0 };
        let wref = WalEntryRef { wal_seq, writer_epoch: inner.writer_epoch, max_ts: cur_ts, commit_unix_ms: last_commit_ms, object_path: wal_object_path_for(&*inner.meta_backend, inner.writer_epoch, wal_seq), is_fence_marker: false, content_digest: None };
        if sync_w.is_empty() { let (freeze, mid) = apply_memtable_only(&inner, &seg, cur_ts, false); for cb in elr_cbs { cb(); }
            if persist_tx.send(PersistJob::Wal(PendingWal { queued_at: Instant::now(), wref, seg: Some(Box::new(seg)), encoded: None, manifest_id: mid, sync_waiters: Vec::new(), ack: None, permits })).await.is_err() {
                inner.fenced.store(true, Ordering::Release); inner.durable_notify.notify_waiters();
                for (tx, _) in async_w { let _ = tx.send(Err(DbError::Internal("wal persister closed".into()))); }
                continue;
            }
            if freeze { inner.flush_notify.notify_one(); } for (tx, ts) in async_w { let _ = tx.send(Ok(ts)); } continue; }
        let started = Instant::now();
        let encoded = seg.encode();
        let encode_us = started.elapsed().as_micros() as u64;
        inner.commit_queue.record_encode(started);
        let encoded = match encoded { Ok(b) => b,
            Err(e) => { wal_seq -= 1; for cb in elr_cbs { cb(); } for (tx, _) in sync_w.into_iter().chain(async_w) { let _ = tx.send(Err(e.clone())); } continue; }
            };
        let apply = Instant::now();
        let (freeze, mid) = apply_memtable_only(&inner, &seg, cur_ts, true); for cb in elr_cbs { cb(); }
        tracing::debug!(target: "simpledb_wal_timing", wal_seq, txns = seg.records.len(), oldest_order_us,
            collection_us, previous_wait_us, ready_after_wait, sample_slots, skipped_linger,
            encode_us, apply_us = apply.elapsed().as_micros() as u64, "wal_ordered");
        last_sync_count = seg.records.len();
        last_sync_dispatch = Some(tokio::time::Instant::now());
        if cfg.replicated_wal && cfg.wal_voters.is_some() && inner.check_unfenced().is_ok()
            && let Some(log) = inner.meta_backend.replicated_backend() {
            log.stage(&wref, encoded.clone(), inner.writer_epoch);
        }
        if let Err(mpsc::error::SendError(PersistJob::Wal(PendingWal { sync_waiters, .. }))) = persist_tx.send(PersistJob::Wal(PendingWal { queued_at: Instant::now(), wref, seg: None, encoded: Some(encoded), manifest_id: mid, sync_waiters: sync_w, ack: None, permits })).await {
            inner.fenced.store(true, Ordering::Release); inner.durable_notify.notify_waiters();
            for (tx, _) in sync_waiters.into_iter().chain(async_w) { let _ = tx.send(Err(DbError::Internal("wal persister closed".into()))); }
            continue;
        }
        if freeze { inner.flush_notify.notify_one(); }
        for (tx, ts) in async_w { let _ = tx.send(Ok(ts)); } }
    for (_, resp_tx) in pending_advances { let _ = resp_tx.send(Err(DbError::Storage("group commit sequencer closed".into()))); }
    for s in pending_streams { if let Some(cb) = s.on_ordered { cb(); } let _ = s.resp_tx.send(Err(DbError::Storage("group commit sequencer closed".into()))); }
    for (_, resp_tx) in pending_drops { let _ = resp_tx.send(Err(DbError::Storage("group commit sequencer closed".into()))); }
    for d in pending_drains { let _ = persist_tx.send(PersistJob::Drain(d)).await; } drop(persist_tx); let _ = persist_handle.await; }
async fn run_background_gc(weak: std::sync::Weak<PrimaryInner>) {
    let mut next_wal_scan = Instant::now();
    loop {
        tokio::time::sleep(Duration::from_secs(30)).await;
        let Some(inner) = weak.upgrade() else { return; };
        if inner.shutdown.load(Ordering::Acquire) || inner.fenced.load(Ordering::Acquire) { return; }
        let Ok(_guard) = inner.gc_lock.try_lock() else { continue; };
        let grace = inner.core.cfg.gc_grace_period_secs;
        // Repeatedly enumerating the whole remote WAL during the same grace
        // period competes with foreground PUTs. SST retirement still runs every tick.
        let scan_wal = !inner.meta_backend.uses_epoch_paths() || Instant::now() >= next_wal_scan;
        let on_m = |u: Manifest| { inner.emit_manifest_event(inner.install_manifest(u)); };
        let start = Instant::now();
        use crate::compaction::WalGc;
        let wal_gc = if !scan_wal { WalGc::Skip } else if inner.core.cfg.replicated_wal { WalGc::Paced } else { WalGc::Full };
        let result = crate::compaction::run_gc_cycle(&inner.core.store, &inner.manifest_coord, grace, &on_m, wal_gc).await;
        if scan_wal && result.is_ok() {
            next_wal_scan = Instant::now() + Duration::from_secs(grace.clamp(30, 300));
        }
        tracing::debug!(target: "simpledb_wal_timing", scan_wal, elapsed_ms = start.elapsed().as_millis() as u64,
            deleted = result.unwrap_or_default(), "gc_cycle");
    }
}

async fn run_background_flush_compaction(inner: Arc<PrimaryInner>) {
    while !inner.shutdown.load(Ordering::Acquire) && !inner.fenced.load(Ordering::Acquire) {
        let _ = tokio::time::timeout(Duration::from_secs(30), inner.flush_notify.notified()).await;
        if inner.shutdown.load(Ordering::Acquire) || inner.fenced.load(Ordering::Acquire) { break; }
        if let Err(e) = inner.drain_immutables_fifo(true).await && !matches!(e, DbError::WriterFenced) { tracing::error!("memtable flush failed: {e}"); }
        } }
#[async_trait] impl StorageEngine for PrimaryStorage { fn visible_lsn(&self) -> Lsn { self.inner.core.visible_lsn.load(Ordering::Acquire) }
    fn durable_lsn(&self) -> Lsn { self.inner.durable_lsn.load(Ordering::Acquire) }
    fn readable_lsn(&self) -> Option<Lsn> {
        self.inner.core.cfg.readable_snapshots.then(|| self.inner.readable_lsn.load(Ordering::Acquire))
    }
    fn check_readable_snapshot(&self) -> DbResult<()> { self.inner.check_unfenced() }
    fn writer_epoch(&self) -> Epoch { self.inner.writer_epoch } fn is_read_only(&self) -> bool { false }
    fn cluster_meta_epoch(&self) -> u64 { self.inner.core.cluster_meta_epoch.load(Ordering::Acquire) }
    fn cluster_meta_lsn(&self) -> Lsn { self.inner.core.cluster_meta_lsn.load(Ordering::Acquire) }
    fn catalog_meta_epoch(&self) -> u64 { self.inner.core.catalog_meta_epoch.load(Ordering::Acquire) }
    fn catalog_meta_lsn(&self) -> Lsn { self.inner.core.catalog_meta_lsn.load(Ordering::Acquire) }
    fn tenant_catalog_meta(&self, tid: TenantId) -> (u64, Lsn) { self.inner.core.tenant_catalog_meta(tid) }
    fn min_retained_gc_ts(&self) -> Lsn { self.inner.core.state.read().manifest.min_retained_gc_ts }
    fn set_snapshot_watermark(&self, p: WatermarkFn) { *self.inner.watermark_fn.write() = Some(p); }
    async fn get_raw_with_ts(&self, k: &[u8], ts: Lsn) -> DbResult<Option<(Lsn, Bytes)>> { self.inner.check_unfenced()?; self.inner.core.read_point(k, ts).await }
    async fn get_raw(&self, k: &[u8], ts: Lsn) -> DbResult<Option<Bytes>> { self.inner.check_unfenced()?; Ok(self.inner.core.read_point(k, ts).await?.map(|(_, v)| v)) }
    async fn count_existing_raw(&self, sorted_keys: &[Bytes], ts: Lsn) -> DbResult<u64> { self.inner.check_unfenced()?; self.inner.core.count_existing_sorted(sorted_keys, ts).await }
    fn try_count_memtable_sorted(&self, sorted_keys: &[&[u8]], ts: Lsn) -> Option<u64> { (!self.is_fenced()).then(|| self.inner.core.try_count_memtable_sorted(sorted_keys, ts)).flatten() }
    fn try_visit_memtable_puts(&self, s: &[u8], e: &[u8], ts: Lsn, f: &mut dyn FnMut(&[u8], &Bytes) -> DbResult<bool>) -> Option<DbResult<()>> { (!self.is_fenced()).then(|| self.inner.core.try_visit_memtable_puts(s, e, ts, f)).flatten() }
    async fn get_latest_commit_ts(&self, k: &[u8], ts: Lsn) -> DbResult<Option<Lsn>> { self.inner.check_unfenced()?; Ok(self.inner.core.read_entry(k, ts).await?.map(|(t, _)| t)) }
    async fn scan_raw(&self, s: &[u8], e: &[u8], ts: Lsn) -> DbResult<Vec<(Bytes, Bytes)>> { self.inner.check_unfenced()?; self.inner.core.scan_range_limit(s, e, ts, None).await }
    async fn scan_raw_limit(&self, s: &[u8], e: &[u8], ts: Lsn, limit: usize) -> DbResult<Vec<(Bytes, Bytes)>> { self.inner.check_unfenced()?; self.inner.core.scan_range_limit(s, e, ts, Some(limit)).await }
    async fn scan_raw_budgeted(&self, s: &[u8], e: &[u8], ts: Lsn, max_rows: usize, max_bytes: usize) -> DbResult<ScanPage> { self.inner.check_unfenced()?; self.inner.core.scan_range_budgeted(s, e, ts, max_rows, max_bytes).await }
    async fn scan_raw_ordered(&self, s: &[u8], e: &[u8], ts: Lsn, limit: Option<usize>, reverse: bool) -> DbResult<Vec<(Bytes, Bytes)>> { self.inner.check_unfenced()?; self.inner.core.scan_range_ordered(s, e, ts, limit, reverse).await }
    fn approx_range_entries(&self, s: &[u8], e: &[u8]) -> u64 { self.inner.core.approx_range_entries(s, e) }
    async fn scan_changes_since(&self, s: &[u8], e: &[u8], a: Lsn, u: Lsn) -> DbResult<Vec<(Bytes, Option<Bytes>)>> { self.inner.check_unfenced()?; self.inner.core.scan_changes_since(s, e, a, u).await }
    async fn wait_for_lsn(&self, min_lsn: Lsn, _t: Duration) -> DbResult<Lsn> { self.inner.check_unfenced()?; let cur = self.visible_lsn();
        if min_lsn > cur { Err(DbError::ReplicaStale { local_lsn: cur, required_lsn: min_lsn }) } else { Ok(cur) } }
    async fn commit_batch(&self, tenant_id: TenantId, ops: Vec<WriteOp>, durability: Durability) -> DbResult<Lsn> { self.commit_batch_elr(tenant_id, ops, durability, None).await }
    async fn commit_batch_elr(&self, tenant_id: TenantId, ops: Vec<WriteOp>, durability: Durability, on_ordered: Option<ElrReleaseFn>) -> DbResult<Lsn> {
        self.inner.check_writable()?;
        let (l0, imm) = { let g = self.inner.core.state.read(); (g.manifest.l0_ssts.len(), g.immutables.len()) };
        if l0 >= self.inner.core.cfg.l0_stop_trigger || imm >= self.inner.core.cfg.max_imm_memtables * 2 { return Err(DbError::ServerBusy(format!("write backpressure active (l0={l0}, imm={imm})"))); }
        if l0 >= self.inner.core.cfg.l0_slowdown_trigger { tokio::time::sleep(Duration::from_millis(5)).await; }
        let approx_bytes = ops.iter().map(WriteOp::approx_bytes).sum::<usize>().max(1);
        let permit = self.inner.commit_queue.admit(tenant_id, approx_bytes)?;
        let (resp_tx, resp_rx) = oneshot::channel();
        self.commit_tx.send(CommitItem::Req(CommitRequest { tenant_id, ops, approx_bytes, durability, on_ordered, resp_tx, permit })).map_err(|_| DbError::Storage("group commit sequencer closed".into()))?;
        let ts = resp_rx.await.map_err(|_| DbError::Storage("group commit waiter dropped".into()))??;
        if durability == Durability::Async {
            self.ensure_external_read_durable(ts).await?;
            self.inner.readable_lsn.fetch_max(ts, Ordering::Release);
        }
        Ok(ts) }
    async fn commit_stream_elr(&self, tenant_id: TenantId, ops: WriteOpStream, durability: Durability, on_ordered: Option<ElrReleaseFn>) -> DbResult<Lsn> {
        self.inner.check_writable()?;
        let (l0, imm) = { let g = self.inner.core.state.read(); (g.manifest.l0_ssts.len(), g.immutables.len()) };
        if l0 >= self.inner.core.cfg.l0_stop_trigger || imm >= self.inner.core.cfg.max_imm_memtables * 2 { return Err(DbError::ServerBusy(format!("write backpressure active (l0={l0}, imm={imm})"))); }
        if l0 >= self.inner.core.cfg.l0_slowdown_trigger { tokio::time::sleep(Duration::from_millis(5)).await; }
        // The spill file stays on disk. Charge one builder chunk while the stream is queued.
        let chunk_bytes = self.inner.core.cfg.memtable_size_bytes.clamp(256 * 1024, 8 * 1024 * 1024);
        let permit = self.inner.commit_queue.admit(tenant_id, chunk_bytes)?;
        let (resp_tx, resp_rx) = oneshot::channel();
        self.commit_tx.send(CommitItem::StreamReq(StreamCommitRequest { tenant_id, ops, durability, on_ordered, resp_tx, permit })).map_err(|_| DbError::Storage("group commit sequencer closed".into()))?;
        resp_rx.await.map_err(|_| DbError::Storage("group commit waiter dropped".into()))? }
    async fn ensure_external_read_durable(&self, read_ts: Lsn) -> DbResult<()> { self.inner.check_unfenced()?;
        let sync_target = read_ts.min(self.inner.max_sync_elr_lsn.load(Ordering::Acquire));
        if self.inner.durable_lsn.load(Ordering::Acquire) >= sync_target { return Ok(()); }
        let started = Instant::now();
        let result = self.inner.wait_atomic_ge(&self.inner.durable_lsn, sync_target).await;
        self.inner.commit_queue.record_durability_wait(started);
        result
    }
    async fn advance_lsn_at_least(&self, min_lsn: Lsn) -> DbResult<Lsn> {
        self.inner.check_writable()?;
        let cur = self.durable_lsn();
        if cur >= min_lsn { return Ok(cur); }
        let (resp_tx, resp_rx) = oneshot::channel();
        self.commit_tx.send(CommitItem::AdvanceLsn { min_lsn, resp_tx }).map_err(|_| DbError::Storage("group commit sequencer closed".into()))?;
        resp_rx.await.map_err(|_| DbError::Storage("group commit waiter dropped".into()))? }
    async fn drop_tenant(&self, tid: TenantId) -> DbResult<()> { self.inner.check_writable()?;
        let (resp_tx, resp_rx) = oneshot::channel();
        self.commit_tx.send(CommitItem::DropTenant { tid, resp_tx }).map_err(|_| DbError::Storage("group commit sequencer closed".into()))?;
        resp_rx.await.map_err(|_| DbError::Storage("group commit waiter dropped".into()))? }
    async fn pin_snapshot(&self, name: String, lsn: Lsn) -> DbResult<()> { self.inner.install_manifest(self.inner.manifest_coord.update(|m| { m.pinned_snapshots.insert(name, lsn); }).await?); Ok(()) }
    async fn unpin_snapshot(&self, name: &str) -> DbResult<()> { self.inner.install_manifest(self.inner.manifest_coord.update(|m| { m.pinned_snapshots.remove(name); }).await?); Ok(()) }
    fn pinned_snapshots(&self) -> Vec<(String, Lsn)> { self.inner.core.state.read().manifest.pinned_snapshots.iter().map(|(k, &v)| (k.clone(), v)).collect() }
    async fn clear_orphan_pins(&self, prefixes: &[&str]) -> DbResult<usize> {
        let mut removed = 0usize;
        let pfx_owned: Vec<String> = prefixes.iter().map(|s| (*s).to_string()).collect();
        let updated = self.inner.manifest_coord.update(|m| {
            let before = m.pinned_snapshots.len();
            m.pinned_snapshots.retain(|k, _| !pfx_owned.iter().any(|p| k.starts_with(p)));
            removed = before.saturating_sub(m.pinned_snapshots.len());
        }).await?;
        self.inner.install_manifest(updated);
        Ok(removed) }
    async fn flush_memtable(&self) -> DbResult<()> {
        let (done_tx, done_rx) = oneshot::channel();
        if self.commit_tx.send(CommitItem::Drain(done_tx)).is_ok() { let _ = done_rx.await; }
        let (snap_wal_seq, snap_lsn, snap_ms) = {
            let _alock = self.inner.apply_lock.lock();
            let mut g = self.inner.core.state.write();
            if !g.active.is_empty() {
                let f = std::mem::replace(&mut g.active, Arc::new(MemTable::for_storage(&self.inner.core.cfg)));
                g.immutables.push_back(f);
            }
            (
                self.inner.durable_wal_seq.load(Ordering::Acquire),
                self.inner.durable_lsn.load(Ordering::Acquire),
                self.inner.durable_commit_ms.load(Ordering::Acquire),
            )
        };
        self.inner.drain_immutables_fifo(false).await?;
        let need_advance = {
            let g = self.inner.core.state.read();
            snap_wal_seq > g.manifest.last_flushed_wal_seq || snap_lsn > g.manifest.last_flushed_ts
        };
        if need_advance {
            let _fg = self.inner.flush_lock.lock().await;
            self.inner.check_unfenced()?;
            let still_need = {
                let g = self.inner.core.state.read();
                snap_wal_seq > g.manifest.last_flushed_wal_seq || snap_lsn > g.manifest.last_flushed_ts
            };
            if still_need {
                let uses_epoch = self.inner.manifest_coord.backend().uses_epoch_paths();
                let updated = self.inner.manifest_coord.update(|m| {
                    let prev_seq = m.last_flushed_wal_seq;
                    m.last_flushed_wal_seq = m.last_flushed_wal_seq.max(snap_wal_seq);
                    m.last_flushed_ts = m.last_flushed_ts.max(snap_lsn);
                    m.last_flushed_unix_ms = m.last_flushed_unix_ms.max(snap_ms);
                    if uses_epoch && snap_wal_seq > prev_seq {
                        let cur_ep = m.writer_epoch;
                        if let Some(last) = m.epoch_wal_history.iter_mut().find(|r| r.writer_epoch == cur_ep) {
                            last.last_wal_seq = last.last_wal_seq.max(snap_wal_seq);
                        } else {
                            let first = prev_seq.max(m.epoch_wal_history.iter().filter(|r| r.writer_epoch != cur_ep).map(|r| r.last_wal_seq).max().unwrap_or(0)).saturating_add(1);
                            if snap_wal_seq >= first {
                                m.epoch_wal_history.push(EpochWalRange { writer_epoch: cur_ep, first_wal_seq: first, last_wal_seq: snap_wal_seq });
                            }
                        }
                    }
                }).await?;
                let mid = self.inner.install_manifest(updated);
                self.inner.emit_manifest_event(mid);
            }
        }
        Ok(())
    } async fn compact_now(&self, safe_gc_ts: Lsn) -> DbResult<()> {
        self.flush_memtable().await?; { let _cg = self.inner.compaction_lock.lock().await;
            let cancel = || self.inner.compaction_cancelled();
            let on_m = |u: Manifest| { self.inner.emit_manifest_event(self.inner.install_manifest(u)); };
            let _ = compact_l0_to_l1_with_limiter(&self.inner.core.store, &self.inner.core.cache, &self.inner.manifest_coord, self.inner.effective_gc_ts(safe_gc_ts), &self.inner.core.cfg, true, &self.inner.io_limiter, &cancel, &on_m).await?; }
        let _gcg = self.inner.gc_lock.lock().await;
        let on_m = |u: Manifest| { self.inner.emit_manifest_event(self.inner.install_manifest(u)); };
        let _ = run_gc_with_cb(&self.inner.core.store, &self.inner.manifest_coord, self.inner.core.cfg.gc_grace_period_secs, &on_m).await; Ok(()) }
    fn metrics_snapshot(&self) -> StorageMetricsSnapshot {
        let mut metrics = self.inner.core.base_metrics(self.durable_lsn(), self.inner.writer_epoch, self.inner.group_commit_batches.load(Ordering::Relaxed), self.inner.group_commit_txns.load(Ordering::Relaxed), 0);
        metrics.readable_lsn = self.inner.readable_lsn.load(Ordering::Acquire);
        metrics.wal_commit = self.inner.commit_queue.snapshot();
        metrics
    }
    fn tenant_storage_bytes(&self, tid: TenantId) -> u64 { self.inner.core.tenant_storage_bytes(tid) } }
pub struct ReplicaStorage { core: LsmCore, meta_backend: Arc<dyn MetadataCommitBackend>, last_wal_seq: AtomicU64, writer_epoch: AtomicU64,
    lsn_notify: Notify, sync_lock: AsyncMutex<()>, pushed_wal_applied: AtomicU64, shutdown_tx: watch::Sender<bool>, }
impl Drop for ReplicaStorage { fn drop(&mut self) { let _ = self.shutdown_tx.send(true); } }
impl ReplicaStorage { pub async fn open(cfg: StorageConfig) -> DbResult<Arc<Self>> {
        if cfg.local_append_wal { return Err(DbError::Storage("local append WAL requires a private primary".into())); }
        let store = ObjectStoreClient::new(&cfg.object_store)?;
        let meta = build_metadata_backend(&cfg.coordinator, store.clone()).await?; Self::open_with_backends(cfg, store, meta).await }
    pub async fn open_with_backends(cfg: StorageConfig, store: ObjectStoreClient, meta: Arc<dyn MetadataCommitBackend>) -> DbResult<Arc<Self>> {
        if cfg.replicated_wal && (meta.replicated_backend().is_none() || cfg.wal_upload_concurrency != 1) {
            return Err(DbError::Storage("replicated WAL requires etcd full with wal_upload_concurrency=1".into()));
        }
        let cache = TieredCache::new(cfg.block_cache_bytes, cfg.local_disk_cache_dir.clone());
        let (mut manifest, mut active, mut last_wal_seq, mut replay_ts) = (Manifest::empty_replica(), Arc::new(MemTable::for_storage(&cfg)), 0u64, 0u64);
        for attempt in 0..3 { manifest = meta.load_latest_manifest().await?.unwrap_or_else(Manifest::empty_replica);
            active = Arc::new(MemTable::for_storage(&cfg));
            let (seq, ts, _, hit_gap, drops) = replay_wals_after(&store, &*meta, &active, manifest.last_flushed_wal_seq, None, Some(manifest.manifest_id), attempt < 2).await?;
            for (tid, dlsn) in drops { manifest.dropped_tenants.entry(tid).and_modify(|cur| *cur = (*cur).min(dlsn)).or_insert(dlsn); }
            last_wal_seq = seq; replay_ts = ts; if !hit_gap { break; } }
        let (visible_lsn, writer_epoch, poll_ms, (shutdown_tx, mut shutdown_rx)) = (manifest.last_flushed_ts.max(replay_ts), manifest.writer_epoch, cfg.replica_poll_interval_ms.max(10), watch::channel(false));
        let mut watch_rx = meta.watch_metadata_notify(shutdown_rx.clone()).await.ok().flatten();
        let replica = Arc::new(Self { core: LsmCore::new(cfg, store, cache, active, manifest, visible_lsn), meta_backend: meta, last_wal_seq: AtomicU64::new(last_wal_seq), writer_epoch: AtomicU64::new(writer_epoch), lsn_notify: Notify::new(), sync_lock: AsyncMutex::new(()), pushed_wal_applied: AtomicU64::new(0), shutdown_tx });
        let prefer_push = (replica.core.cfg.replicated_wal || replica.core.cfg.wal_upload_concurrency > 1) && replica.meta_backend.uses_epoch_paths();
        let bg = Arc::downgrade(&replica); tokio::spawn(async move { let mut t = tokio::time::interval(Duration::from_millis(poll_ms));
            t.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut observed_pushes = 0;
            loop { tokio::select! { res = shutdown_rx.changed() => if res.is_err() || *shutdown_rx.borrow() { break; },
            ev = async { if let Some(rx) = watch_rx.as_mut() { rx.recv().await } else { std::future::pending::<Option<()>>().await } } => {
                if ev.is_none() { watch_rx = None; continue; }
                // Either the watch or the primary's SSE push can arrive first.
                // Coalesce notifications until the next short poll while the
                // stream is advancing. A long poll interval must not mask a gap.
                if prefer_push {
                    let Some(r) = bg.upgrade() else { break; };
                    let pushed = r.pushed_wal_applied.load(Ordering::Relaxed);
                    if r.core.cfg.replicated_wal && pushed != observed_pushes {
                        if poll_ms > 50 { observed_pushes = pushed; }
                        continue;
                    }
                    let before = r.last_wal_seq.load(Ordering::Acquire);
                    tokio::time::sleep(Duration::from_millis(4)).await;
                    if r.last_wal_seq.load(Ordering::Acquire) > before {
                        if poll_ms > 50 { observed_pushes = r.pushed_wal_applied.load(Ordering::Relaxed); }
                        continue;
                    }
                }
            }
            _ = t.tick() => {}
            }
            let Some(r) = bg.upgrade() else { break; };
            let pushed = r.pushed_wal_applied.load(Ordering::Relaxed);
            let streaming = r.core.cfg.replicated_wal && pushed != observed_pushes;
            observed_pushes = pushed;
            // A poll waiting for a linearizable read must not block SSE apply.
            // Compare *after* the RPC, since the stream may have caught up.
            if prefer_push && let Ok(Some((mid, seq))) = r.meta_backend.metadata_heads().await {
                if mid <= r.core.state.read().manifest.manifest_id {
                    if seq <= r.last_wal_seq.load(Ordering::Acquire) { continue; }
                    // A head read can see a commit before the primary even
                    // receives its quorum response. Let an active stream
                    // catch up before locking it out to fetch the same data.
                    if streaming && tokio::time::timeout(Duration::from_millis(4), r.pushed_through(seq)).await.is_ok() {
                        continue;
                    }
                }
            }
            let _ = r.sync_once().await;
        } });
        Ok(replica)
    }
    async fn pushed_through(&self, seq: u64) {
        loop {
            let changed = self.lsn_notify.notified();
            if self.last_wal_seq.load(Ordering::Acquire) >= seq { return; }
            changed.await;
        }
    }
    fn apply_replica_seg(&self, seg: &WalSegment) -> Lsn { let active = self.core.state.read().active.clone();
        let (tc, mut tcat) = apply_wal_ops(&active, seg); if !seg.dropped_tenants.is_empty() {
            for &(dtid, _) in &seg.dropped_tenants { tcat.record(dtid); } self.core.apply_wal_drops(&seg.dropped_tenants); }
        self.core.bump_meta_epochs(tc || !seg.dropped_tenants.is_empty(), &tcat, false, seg.max_ts);
        self.last_wal_seq.store(seg.wal_seq, Ordering::Release); self.writer_epoch.fetch_max(seg.writer_epoch, Ordering::AcqRel);
        self.core.visible_lsn.fetch_max(seg.max_ts, Ordering::AcqRel).max(seg.max_ts) }
    async fn pull_newer_manifest(&self) -> DbResult<bool> { let cur_mid = self.core.state.read().manifest.manifest_id;
        let Some(mut m) = self.meta_backend.load_latest_manifest_after(cur_mid).await? else { return Ok(false); };
        let (ep, fseq, fts, cur_seq) = (m.writer_epoch, m.last_flushed_wal_seq, m.last_flushed_ts, self.last_wal_seq.load(Ordering::Acquire));
        // The sync lock serializes pushes with installation. Compactions and
        // snapshot pins can advance the manifest without flushing another row.
        let (same_checkpoint, old_active) = {
            let g = self.core.state.read();
            (g.manifest.last_flushed_wal_seq == fseq && g.manifest.last_flushed_ts == fts,
                g.active.clone())
        };
        let offload = self.core.cfg.replicated_wal && old_active.approx_size() >= 1024 * 1024;
        let rebuilt_active = if same_checkpoint {
            None
        } else if fseq >= cur_seq {
            Some(Arc::new(MemTable::for_storage(&self.core.cfg)))
        } else if fts > 0 && offload {
            let table = old_active.clone();
            let next = tokio::task::spawn_blocking(move || table.retain_gt_copy(fts)).await
                .map_err(|e| DbError::Internal(format!("pruning replica memtable: {e}")))?;
            Some(Arc::new(next))
        } else if fts > 0 {
            Some(Arc::new(old_active.retain_gt_copy(fts)))
        } else { None };
        let reclaim = offload && rebuilt_active.is_some();
        { let mut g = self.core.state.write();
            for (&tid, &dlsn) in &g.manifest.dropped_tenants { m.dropped_tenants.entry(tid).and_modify(|cur| *cur = (*cur).min(dlsn)).or_insert(dlsn); }
            g.manifest = Arc::new(m);
            if let Some(new_active) = rebuilt_active { g.active = new_active; }
            if fseq >= cur_seq { self.last_wal_seq.store(fseq, Ordering::Release); }
            self.writer_epoch.fetch_max(ep, Ordering::AcqRel);
            if fseq > cur_seq { self.core.bump_meta_epochs(true, &TouchedCatalogTenants::default(), true, fts); }
            self.core.visible_lsn.fetch_max(fts, Ordering::AcqRel); }
        // Retain the old table through the swap. Releasing the last reference
        // can otherwise free an entire skip list under the reader lock.
        if reclaim {
            tokio::task::spawn_blocking(move || drop(old_active)).await
                .map_err(|e| DbError::Internal(format!("reclaiming replica memtable: {e}")))?;
        }
        Ok(true) }
    pub async fn apply_pushed_wal(&self, raw_wal_bytes: Bytes) -> DbResult<Lsn> { let seg = WalSegment::decode(&raw_wal_bytes)?;
        let _guard = self.sync_lock.lock().await;
        if seg.writer_epoch < self.writer_epoch.load(Ordering::Acquire) { return Ok(self.visible_lsn()); }
        let cur_mid = self.core.state.read().manifest.manifest_id;
        if seg.required_manifest_id > cur_mid { drop(_guard); return self.sync_once().await; }
        let cur_seq = self.last_wal_seq.load(Ordering::Acquire); if seg.wal_seq <= cur_seq { return Ok(self.visible_lsn()); }
        if seg.wal_seq > cur_seq + 1 { drop(_guard); return self.sync_once().await; } let new_lsn = self.apply_replica_seg(&seg);
        self.pushed_wal_applied.fetch_add(1, Ordering::Relaxed); self.lsn_notify.notify_waiters(); Ok(new_lsn) }
    pub async fn sync_once(&self) -> DbResult<Lsn> { let _guard = self.sync_lock.lock().await;
        let (mut manifest_changed, mut advanced) = (false, false); for attempt in 0..3 {
            manifest_changed |= self.pull_newer_manifest().await?;
            let (mut cur_seq, cur_mid) = (self.last_wal_seq.load(Ordering::Acquire), self.core.state.read().manifest.manifest_id);
            if self.meta_backend.uses_epoch_paths() { let (mut contig, mut expected, mut hit_gap) = (Vec::new(), cur_seq + 1, false);
            for wref in self.meta_backend.list_wal_refs_after(cur_seq).await? { if wref.wal_seq <= cur_seq { continue; }
            if wref.wal_seq != expected { hit_gap = true; break; } expected += 1; contig.push(wref); }
            if contig.is_empty() && hit_gap && attempt < 2 { continue; }
            let mut fetched = crate::wal_archive::ordered_reads(&self.core.store, &*self.meta_backend, &contig);
            let mut need_manifest_retry = false;
            while let Some(next) = fetched.next().await {
            let (w, Some(raw)) = next? else { break; };
            let seg = WalSegment::decode(&raw)?;
            if seg.wal_seq != w.wal_seq || w.content_digest.is_some_and(|d| crate::coord::blob_digest(&raw) != d) {
                return Err(DbError::Corruption(format!("WAL reference mismatch at {}", w.wal_seq)));
            }
            if seg.required_manifest_id > cur_mid { need_manifest_retry = true; break; }
            self.apply_replica_seg(&seg); advanced = true; }
            if need_manifest_retry && attempt < 2 { continue; }
            break; } else {
            let mut need_manifest_retry = false;
            while let Some(raw) = self.core.store.get(&wal_path(cur_seq + 1)).await? { let seg = WalSegment::decode(&raw)?;
            if seg.required_manifest_id > cur_mid { need_manifest_retry = true; break; }
            cur_seq = seg.wal_seq; self.apply_replica_seg(&seg); advanced = true; }
            if need_manifest_retry && attempt < 2 { continue; }
            break; } }
        if advanced || manifest_changed { self.lsn_notify.notify_waiters(); } Ok(self.visible_lsn()) } }
macro_rules! retry_replica {
    ($s:expr, $ts:expr, $op:expr) => { match $op.await { Err(DbError::Storage(_)) if $ts >= $s.min_retained_gc_ts() => { let _ = $s.sync_once().await; $op.await } other => other } };
}
#[async_trait] impl StorageEngine for ReplicaStorage { fn visible_lsn(&self) -> Lsn { self.core.visible_lsn.load(Ordering::Acquire) }
    fn writer_epoch(&self) -> Epoch { self.writer_epoch.load(Ordering::Acquire) } fn is_read_only(&self) -> bool { true }
    fn cluster_meta_epoch(&self) -> u64 { self.core.cluster_meta_epoch.load(Ordering::Acquire) }
    fn cluster_meta_lsn(&self) -> Lsn { self.core.cluster_meta_lsn.load(Ordering::Acquire) }
    fn catalog_meta_epoch(&self) -> u64 { self.core.catalog_meta_epoch.load(Ordering::Acquire) }
    fn catalog_meta_lsn(&self) -> Lsn { self.core.catalog_meta_lsn.load(Ordering::Acquire) }
    fn tenant_catalog_meta(&self, tid: TenantId) -> (u64, Lsn) { self.core.tenant_catalog_meta(tid) }
    fn min_retained_gc_ts(&self) -> Lsn { self.core.state.read().manifest.min_retained_gc_ts }
    async fn get_raw_with_ts(&self, k: &[u8], ts: Lsn) -> DbResult<Option<(Lsn, Bytes)>> { retry_replica!(self, ts, self.core.read_point(k, ts)) }
    async fn get_raw(&self, k: &[u8], ts: Lsn) -> DbResult<Option<Bytes>> { Ok(self.get_raw_with_ts(k, ts).await?.map(|(_, v)| v)) }
    async fn count_existing_raw(&self, sorted_keys: &[Bytes], ts: Lsn) -> DbResult<u64> { retry_replica!(self, ts, self.core.count_existing_sorted(sorted_keys, ts)) }
    fn try_count_memtable_sorted(&self, sorted_keys: &[&[u8]], ts: Lsn) -> Option<u64> { self.core.try_count_memtable_sorted(sorted_keys, ts) }
    fn try_visit_memtable_puts(&self, s: &[u8], e: &[u8], ts: Lsn, f: &mut dyn FnMut(&[u8], &Bytes) -> DbResult<bool>) -> Option<DbResult<()>> { self.core.try_visit_memtable_puts(s, e, ts, f) }
    async fn get_latest_commit_ts(&self, k: &[u8], ts: Lsn) -> DbResult<Option<Lsn>> { Ok(retry_replica!(self, ts, self.core.read_entry(k, ts))?.map(|(t, _)| t)) }
    async fn scan_raw(&self, s: &[u8], e: &[u8], ts: Lsn) -> DbResult<Vec<(Bytes, Bytes)>> { retry_replica!(self, ts, self.core.scan_range_limit(s, e, ts, None)) }
    async fn scan_raw_limit(&self, s: &[u8], e: &[u8], ts: Lsn, limit: usize) -> DbResult<Vec<(Bytes, Bytes)>> { retry_replica!(self, ts, self.core.scan_range_limit(s, e, ts, Some(limit))) }
    async fn scan_raw_budgeted(&self, s: &[u8], e: &[u8], ts: Lsn, max_rows: usize, max_bytes: usize) -> DbResult<ScanPage> { retry_replica!(self, ts, self.core.scan_range_budgeted(s, e, ts, max_rows, max_bytes)) }
    fn pinned_snapshots(&self) -> Vec<(String, Lsn)> { self.core.state.read().manifest.pinned_snapshots.iter().map(|(k, &v)| (k.clone(), v)).collect() }
    async fn scan_raw_ordered(&self, s: &[u8], e: &[u8], ts: Lsn, limit: Option<usize>, reverse: bool) -> DbResult<Vec<(Bytes, Bytes)>> { retry_replica!(self, ts, self.core.scan_range_ordered(s, e, ts, limit, reverse)) }
    fn approx_range_entries(&self, s: &[u8], e: &[u8]) -> u64 { self.core.approx_range_entries(s, e) }
    async fn scan_changes_since(&self, s: &[u8], e: &[u8], a: Lsn, u: Lsn) -> DbResult<Vec<(Bytes, Option<Bytes>)>> { retry_replica!(self, a.min(u), self.core.scan_changes_since(s, e, a, u)) }
    async fn wait_for_lsn(&self, min_lsn: Lsn, timeout: Duration) -> DbResult<Lsn> {
        if self.visible_lsn() >= min_lsn || self.sync_once().await? >= min_lsn { return Ok(self.visible_lsn()); }
        let deadline = tokio::time::Instant::now() + timeout; loop { let cur = self.visible_lsn(); if cur >= min_lsn { return Ok(cur); }
            let now = tokio::time::Instant::now();
            if now >= deadline { return Err(DbError::ReplicaStale { local_lsn: cur, required_lsn: min_lsn }); }
            let _ = tokio::time::timeout((deadline - now).min(Duration::from_millis(15)), self.lsn_notify.notified()).await;
            if self.visible_lsn() < min_lsn { let _ = self.sync_once().await; } } }
    fn metrics_snapshot(&self) -> StorageMetricsSnapshot { self.core.base_metrics(self.visible_lsn(), self.writer_epoch.load(Ordering::Relaxed), 0, 0, self.pushed_wal_applied.load(Ordering::Relaxed)) }
    fn tenant_storage_bytes(&self, tid: TenantId) -> u64 { self.core.tenant_storage_bytes(tid) } }
