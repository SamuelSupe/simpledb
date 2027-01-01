mod lease_fence;
mod wal_persist;
use crate::cache::{CacheMetricsSnapshot, TieredCache as Tc};
use crate::commit_queue::{CommitPermit, CommitQueue, WalCommitMetrics};
use crate::compaction::{CompactionCtx, CompactionIoLimiter, WalGc, flush_memtable_cached, write_built_sst};
use crate::coord::{MetadataCommitBackend as Mcb, WalEntryRef as Wref, build_metadata_backend, read_wal};
use crate::manifest::{Manifest as Mf, ManifestCoordinator, SstMeta as Sm};
use crate::memtable::{EntryValue as Ev, MemRevCursor, MemTable};
use crate::mvcc_lock::CellLockTable;
use crate::prelude::*;
use crate::split::{SplitSnapshotDescriptor, build_clip_meta};
use crate::sstable::{MergeSource, PointLookup, SstBuilder, SstCursor, SstFooterMeta, SstReader, SstRevCursor, is_level_disjoint, open_sst_readers};
use crate::store::{ConditionalPutError as Cpe, ObjectStoreClient as Osc, ObjectStoreMetricsSnapshot};
use crate::wal::{ReplicationEvent, TxnWalRecord, WalRingBuffer, WalSegment, WriteOp, WriteOpStream, epoch_wal_path, wal_path};
use crate::{lock_table_id, push_budget};
use async_trait::async_trait;
use futures::stream::{StreamExt, TryStreamExt};
use parking_lot::{Mutex as SyncMutex, RwLock};
use simpledb_common::codec::{
    NS_CLUSTER_META, NS_TENANT, TENANT_NS_CATALOG, decode_mvcc_key,
    encode_mvcc_key, encode_mvcc_lock_key, encode_mvcc_lock_table_prefix, extract_tenant_id, is_mvcc_lock_key, prefix_end, tenant_key_bounds_stack,
};
use simpledb_common::{Durability, TenantId as Tid, config::StorageConfig, now_unix_ms};
use std::collections::{BTreeMap, BinaryHeap, HashMap, VecDeque};
use std::sync::{Weak, atomic::{AtomicBool, AtomicU64}};
use tokio::sync::{Mutex as AsyncMutex, Notify, broadcast, mpsc, oneshot, watch};
macro_rules! const_idx { ($($n:ident = $v:expr),* $(,)?) => { $(const $n: usize = $v;)* }; }
const_idx! {
    INLINE_SSE_WAL_MAX_BYTES = 256 << 10, TENANT_CAT_SHARDS = 64, A_VIS = 0, A_CM_EP = 1, A_CM_LSN = 2, A_CAT_EP = 3, A_CAT_LSN = 4,
    A_BASE_EP = 5, A_BASE_LSN = 6, A_SAFE_TS = 7, A_GC_SP = 8, P_DUR_WAL = 0, P_DUR_LSN = 1, P_DUR_MS = 2, P_SYNC_ELR = 3, P_READ_LSN = 4,
    P_BATCHES = 5, P_TXNS = 6, P_ASYNC_ACK = 7, L_FLUSH = 0, L_COMPACT = 1, L_GC = 2
}
type ReadSnap = (Vec<Arc<MemTable>>, Arc<Mf>);
type OverlapSsts = (Vec<Sm>, Vec<(Vec<Sm>, bool)>, usize);
type Hit = (Lsn, Ev);
type OptHit = R<Option<Hit>>;
type Pt<'a> = PointLookup<'a>;
type KvVec = R<Vec<(B, B)>>;
type WatermarkFn = Arc<dyn Fn() -> Lsn + Send + Sync>;
/// R1 iterator control returned by range-scan callbacks (`visit_raw_puts_seek`).
/// Returning `SeekTo` after writing a target key into the provided scratch buffer jumps all
/// underlying LSM cursors directly to the first visible entry `>= target` (skipping long chains
/// of obsolete MVCC row versions without linear `memcmp` merging or decoding intermediate SST blocks).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VisitAction { Continue, Stop, SeekTo }
type VisFn<'a> = &'a mut (dyn for<'k, 'v> FnMut(&'k [u8], &'v B) -> R<bool> + Send);
type VisLsnFn<'a> = &'a mut (dyn for<'k, 'v> FnMut(&'k [u8], &'v B, Lsn) -> R<bool> + Send);
type VisSeekFn<'a> = &'a mut (dyn for<'k, 'v, 's> FnMut(&'k [u8], &'v B, &'s mut Vec<u8>) -> R<VisitAction> + Send);
pub type VisPaxItemFn<'a> = &'a mut (dyn for<'i> FnMut(crate::sstable::PaxOrKv<'i>) -> R<bool> + Send);
pub type ElrReleaseFn = Box<dyn FnOnce() + Send>;
struct ElrGuard(Option<ElrReleaseFn>);
impl ElrGuard { fn fire(&mut self) { when!(let Some(f) = self.0.take() => f()); } }
impl Drop for ElrGuard { fn drop(&mut self) { self.fire(); } }
struct FenceGuard(Arc<PrimaryInner>, bool);
impl FenceGuard { fn new(inner: Arc<PrimaryInner>) -> Self { Self(inner, false) } fn disarm(&mut self) { self.1 = true; } }
impl Drop for FenceGuard { fn drop(&mut self) { when!(!self.1 => self.0.fence_and_notify()); } }
type CommitHdr = (Tid, Durability, ElrGuard, oneshot::Sender<R<Lsn>>, CommitPermit);
type CommitReq = (CommitHdr, Vec<WriteOp>, usize);
type LsnWaiter = (oneshot::Sender<R<Lsn>>, Lsn);
type PendingWal = (Wref, Option<Box<WalSegment>>, Option<B>, u64, Vec<LsnWaiter>, Option<oneshot::Sender<Result<(), Cpe>>>, Vec<CommitPermit>);
type ReplayOut = (u64, Lsn, u64, u64, bool, Vec<(Tid, Lsn)>, Vec<(Tid, u32, u64)>);
#[derive(Clone, Default)]
pub struct StorageRuntimeHooks {
    pub shared_cache: Option<Tc>,
    pub mem_budget: Option<Arc<simpledb_common::GlobalMemoryBudget>>,
    pub bg_runtime: Option<tokio::runtime::Handle>,
}
def_struct! {
    #[derive(Debug, Clone, Default)]
    pub struct ScanPage { pub entries: Vec<(B, B)>, pub has_more: bool }
    /// R0 per-shard scan amplification telemetry accumulated across range scans & MVCC visibility passes.
    #[derive(Debug, Clone, Default)]
    pub struct ScanAmpMetrics {
        pub range_scans_total: u64,
        pub internal_keys_visited: u64,
        pub mvcc_versions_skipped: u64,
        pub visible_rows_emitted: u64,
        pub seek_jumps_total: u64,
        pub seek_blocks_skipped: u64,
    }
    #[derive(Default)]
    struct ScanAmpCounters {
        range_scans: AtomicU64,
        internal_keys: AtomicU64,
        mvcc_skipped: AtomicU64,
        visible_rows: AtomicU64,
        seek_jumps: AtomicU64,
        seek_blocks_skipped: AtomicU64,
    }
    #[derive(Debug, Clone, Default)]
    pub struct StorageMetricsSnapshot {
        pub visible_lsn: Lsn, pub durable_lsn: Lsn, pub writer_epoch: Epoch, pub manifest_id: u64,
        pub active_memtable_bytes: usize, pub l0_sst_count: usize, pub l1_sst_count: usize,
        pub l2_plus_sst_count: usize, pub group_commit_batches: u64, pub group_commit_txns: u64,
        pub pushed_wal_applied: u64, pub readable_lsn: Lsn, pub wal_commit: WalCommitMetrics,
        pub object_store: ObjectStoreMetricsSnapshot, pub cache: CacheMetricsSnapshot,
        pub scan_amp: ScanAmpMetrics,
    }
    struct LsmCore {
        cfg: StorageConfig, store: Osc, cache: Tc, state: RwLock<LsmState>,
        atoms: [AtomicU64; 9], cat_shards: [RwLock<HashMap<Tid, (u64, Lsn)>>; TENANT_CAT_SHARDS],
        lock_table: Arc<CellLockTable>, safe_ts_tx: watch::Sender<u64>,
        scan_amp: ScanAmpCounters,
        table_write_state: dashmap::DashMap<(Tid, u32), (u64, u64)>,
        copr_global_epoch: AtomicU64,
        instance_id: u64,
        stats_epoch: AtomicU64,
        scan_amp_waker: std::sync::OnceLock<Arc<Notify>>,
    }
    struct PrimaryInner {
        lease_fence: std::sync::OnceLock<lease_fence::LeaseFence>, core: LsmCore,
        manifest_coord: Arc<ManifestCoordinator>, meta_backend: Arc<dyn Mcb>, writer_epoch: Epoch,
        fenced: Arc<AtomicBool>, apply_lock: SyncMutex<()>, locks: [AsyncMutex<()>; 3],
        flush_notify: Arc<Notify>, compact_notify: Arc<Notify>, durable_notify: Notify, atoms: [AtomicU64; 8],
        commit_queue: Arc<CommitQueue>, wal_ring: WalRingBuffer,
        repl_tx: broadcast::Sender<ReplicationEvent>, shutdown: AtomicBool,
        watermark_fn: RwLock<Option<WatermarkFn>>, io_limiter: CompactionIoLimiter,
        sst_refs: RwLock<Option<(String, Arc<dyn crate::split::SstRefTracker>)>>,
        mem_budget: Option<Arc<simpledb_common::GlobalMemoryBudget>>,
        tracked_mem_bytes: AtomicU64,
        _mem_waker: Option<Arc<dyn Fn() + Send + Sync>>,
        split_barrier_mid: AtomicU64,
        last_compact_scan_amp: SyncMutex<(u64, u64)>,
    }
    pub struct PrimaryStorage { inner: Arc<PrimaryInner>, admission: tokio::sync::RwLock<()>, commit_tx: mpsc::UnboundedSender<CommitItem> }
    pub struct ReplicaStorage {
        core: LsmCore, meta_backend: Arc<dyn Mcb>, last_wal_seq: AtomicU64, writer_epoch: AtomicU64, lsn_notify: Notify, sync_lock: AsyncMutex<()>,
        pushed_wal_applied: AtomicU64, pending_safe_ts: SyncMutex<(u64, Lsn)>, shutdown_tx: watch::Sender<bool>,
        mem_budget: Option<Arc<simpledb_common::GlobalMemoryBudget>>, tracked_mem_bytes: AtomicU64,
    }
}
def_enum! {
    enum CommitItem {
        Req(CommitReq), StreamReq(CommitHdr, WriteOpStream), AdvanceLsn(Lsn, oneshot::Sender<R<Lsn>>), Drain(oneshot::Sender<R<()>>),
        DropTenant(Tid, oneshot::Sender<R<()>>),
    }
    enum PersistJob { Wal(PendingWal), Drain(oneshot::Sender<R<()>>) }
    enum RevSource { Mem(MemRevCursor), Sst(Box<SstRevCursor>) }
}
macro_rules! define_storage_engine {
    (ro { $($ro_m:ident($($ro_a:ident : $ro_t:ty),*) -> $ro_r:ty;)* }
     sync_def { $($sd_m:ident($($sd_a:ident : $sd_t:ty),*) -> $sd_r:ty = $sd_v:expr;)* }
     rest { $($rest:tt)* }) => {
        #[async_trait]
        pub trait StorageEngine: Send + Sync {
            $(async fn $ro_m(&self $(, $ro_a: $ro_t)*) -> R<$ro_r> { Err(E::ReadOnly) })*
            $(fn $sd_m(&self $(, $sd_a: $sd_t)*) -> $sd_r { $sd_v })*
            $($rest)*
        }
    };
}
/// The snapshot guard held by an interactive transaction can outlive several HTTP requests.
#[derive(Clone)]
pub struct TransactionPin(pub Arc<dyn std::any::Any + Send + Sync>);
impl std::fmt::Debug for TransactionPin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str("TransactionPin") }
}
tokio::task_local! { pub static COMMIT_PIN: TransactionPin; }
// Per-key conflict baselines (`key -> baseline_ts > tx.read_ts`) propagated from `TxnManager`
// to Native Multi-Raft commit validation for cross-node `READ COMMITTED` and `RR + FOR UPDATE`.
tokio::task_local! { pub static COMMIT_KEY_BASELINES: Arc<HashMap<B, Lsn>>; }
// Scoped only to a fully materialized, standalone SQL autocommit. A request
// backend must independently exclude scripts, interactive pins and metadata.
tokio::task_local! { pub static FINAL_DML: (); }
// Scoped only to the final commit of a terminal HTTP transaction endpoint
// (`/v1/tx/commit`, `/v1/tx/batch`) where the request `Frame` is immediately dropped.
tokio::task_local! { pub static FINAL_TX: (); }
// Set on multi-statement scripts (`/v1/query`) and multi-query batches (`/v1/query/batch`)
// so intermediate commits refresh the request `Frame` instead of poisoning it for later statements.
tokio::task_local! { pub static MULTI_STMT: (); }
define_storage_engine! {
    ro {
        commit_batch(_tid: Tid, _ops: Vec<WriteOp>, _dur: Durability) -> Lsn; advance_lsn_at_least(_min: Lsn) -> Lsn;
        commit_insert_if_absent(_tid: Tid, _ops: Vec<WriteOp>, _dur: Durability, _key: B) -> Lsn;
        drop_tenant(_tid: Tid) -> (); pin_snapshot(_name: String, _lsn: Lsn) -> ();
        unpin_snapshot(_name: &str) -> (); clear_orphan_pins(_prefixes: &[&str]) -> usize;
        flush_memtable() -> (); compact_now(_safe_gc_ts: Lsn) -> ();
    }
    sync_def {
        can_defer_insert(_tid: Tid, _key: &[u8], _receipt: &str) -> bool = false;
        can_defer_batch_insert(_tid: Tid, _rows: usize) -> bool = false;
        supports_partitioned_fast_read() -> bool = false;
        transaction_pin() -> Option<TransactionPin> = None;
        sequence_epoch() -> Option<u64> = None;
        direct_cell_rows() -> bool = false;
        supports_drop_tenant() -> bool = true;
        storage_instance_id() -> u64 = 0;
        is_table_partitioned(_tid: Tid, _tbl: u32) -> bool = false;
        // Optional JSON-encoded `(PartitionSpec, Option<String>)` for rehydrating partition
        // metadata (`SHOW CREATE TABLE`, `INFORMATION_SCHEMA.PARTITIONS`, logical dump).
        table_partition_meta_json(_tid: Tid, _tbl: u32) -> Option<String> = None;
        // Whether this engine coordinates explicit row locks across cluster nodes.
        has_distributed_row_locks() -> bool = false;
        readable_lsn() -> Option<Lsn> = None; check_readable_snapshot() -> R<()> = Ok(());
        cluster_meta_lsn() -> Lsn = 0; min_retained_gc_ts() -> Lsn = 0;
        set_snapshot_watermark(_provider: WatermarkFn) -> () = (); try_count_memtable_sorted(_keys: &[&[u8]], _ts: Lsn) -> Option<u64> = None;
        approx_range_entries(_s: &[u8], _e: &[u8]) -> u64 = 0; tenant_storage_bytes(_tid: Tid) -> u64 = 0;
        all_tenant_storage_bytes() -> HashMap<Tid, u64> = HashMap::new(); pinned_snapshots() -> Vec<(String, Lsn)> = Vec::new();
        lock_table() -> Option<&Arc<CellLockTable>> = None; safe_ts() -> u64 = 0;
        subscribe_safe_ts() -> Option<watch::Receiver<u64>> = None; set_safe_ts(_ts: u64) -> () = ();
        advance_replica_safe_ts(_ts: u64, _req: Lsn) -> bool = false; global_gc_safepoint() -> u64 = 0; set_global_gc_safepoint(_ts: u64) -> () = ();
        record_mvcc_scan_amp(_skipped: u64, _visible: u64) -> () = ();
        scan_amp_snapshot() -> ScanAmpMetrics = ScanAmpMetrics::default();
        table_write_state(_tid: Tid, _tbl: u32) -> (u64, u64, u64) = (0, 0, 0);
        record_table_write_ts(_tid: Tid, _tbl: u32, _cts: u64) -> () = ();
        bump_copr_epoch() -> () = ();
        stats_meta_epoch() -> u64 = 0;
        object_store_ext_metrics() -> Option<crate::store::ObjectStoreExtSnapshot> = None;
        cache_l2_resident_bytes() -> u64 = 0;
    }
    rest {
        /// A streaming producer executes on a separate Tokio task. Engines with
        /// a request-bound snapshot must propagate its lifetime to that task.
        async fn spawn_reader(&self, _ts: Lsn, reader: std::pin::Pin<Box<dyn std::future::Future<Output=()> + Send>>)
            -> R<tokio::task::JoinHandle<()>> { Ok(tokio::spawn(reader)) }
        /// Spawn a background maintenance/backfill task with its own fresh storage frame.
        fn spawn_background(&self, task: std::pin::Pin<Box<dyn std::future::Future<Output=()> + Send>>)
            -> tokio::task::JoinHandle<()> { tokio::spawn(task) }
        fn visible_lsn(&self) -> Lsn;
        fn durable_lsn(&self) -> Lsn { self.visible_lsn() }
        fn approx_table_rows(&self, tid: Tid, table_id: TableId) -> u64 {
            let pfx = simpledb_common::codec::encode_table_row_prefix(tid, table_id);
            let direct = prefix_end(&pfx).map_or(0, |end| self.approx_range_entries(&pfx, &end));
            if self.direct_cell_rows() {
                return direct;
            }
            let mvcc_pfx = simpledb_common::codec::encode_mvcc_write_subtag_prefix(
                tid,
                table_id,
                simpledb_common::codec::MVCC_SUBTAG_ROW,
            );
            let mvcc = prefix_end(&mvcc_pfx).map_or(0, |end| self.approx_range_entries(&mvcc_pfx, &end));
            direct.max(mvcc)
        }
        fn writer_epoch(&self) -> Epoch;
        fn is_read_only(&self) -> bool;
        /// True when snapshot-pinned catalog/DDL rewrites (e.g., Native Multi-Raft `Change::Rewrite`)
        /// validate `start..commit` atomically across shards at commit time, so callers such as
        /// `no_concurrent_writes` can skip `scan_changes_since`.
        fn is_snapshot_catalog_fenced(&self) -> bool { false }
        /// Acquire a leader-coordinated point-key row lock for cross-node `FOR UPDATE`/`FOR SHARE`.
        async fn acquire_distributed_row_lock(
            &self,
            _tx_id: uuid::Uuid,
            _key: B,
            _exclusive: bool,
            _timeout: Duration,
        ) -> R<()> {
            Ok(())
        }
        /// Non-blocking leader-coordinated point-key row lock probe for `NOWAIT`/`SKIP LOCKED`.
        async fn try_acquire_distributed_row_lock(
            &self,
            _tx_id: uuid::Uuid,
            _key: B,
            _exclusive: bool,
        ) -> R<bool> {
            Ok(true)
        }
        /// Release leader-coordinated point-key row locks held by `_tx_id`.
        async fn release_distributed_row_locks(
            &self,
            _tx_id: uuid::Uuid,
            _keys: Vec<B>,
        ) -> R<()> {
            Ok(())
        }
        /// Downgrade a leader-coordinated point-key row lock held by `_tx_id`
        /// (e.g., Exclusive -> Shared on statement/savepoint rollback).
        async fn downgrade_distributed_row_lock(
            &self,
            _tx_id: uuid::Uuid,
            _key: B,
            _exclusive: bool,
        ) -> R<()> {
            Ok(())
        }
        fn cluster_meta_epoch(&self) -> u64;
        fn catalog_meta_epoch(&self) -> u64;
        fn catalog_meta_lsn(&self) -> Lsn;
        fn tenant_catalog_meta(&self, _tid: Tid) -> (u64, Lsn) { (self.catalog_meta_epoch(), self.catalog_meta_lsn()) }
        async fn get_raw_with_ts(&self, uk: &[u8], ts: Lsn) -> R<Option<(Lsn, B)>>;
        async fn get_latest_commit_ts(&self, uk: &[u8], ts: Lsn) -> R<Option<Lsn>>;
        async fn get_raw(&self, uk: &[u8], ts: Lsn) -> R<Option<B>> { Ok(self.get_raw_with_ts(uk, ts).await?.map(|(_, v)| v)) }
        /// Optional 0/1-hop linearizable leader-lease PK point read bypassing Meta TSO.
        /// Returns `Ok(Some((read_ts, value_opt)))` if satisfied directly under an active leader lease,
        /// or `Ok(None)` to fall back transparently to the standard Meta TSO snapshot path.
        async fn try_fast_lease_point_get(
            &self,
            _uk: &[u8],
            _expected_schema: u64,
            _min_lsn: Option<Lsn>,
        ) -> R<Option<(Lsn, Option<B>)>> {
            Ok(None)
        }
        /// Optional 0/1-hop linearizable leader-lease single-partition PK range LIMIT scan bypassing
        /// Meta TSO when `[start, end)` prunes to a single shard in Balanced mode.
        #[allow(clippy::too_many_arguments)]
        async fn try_fast_lease_range_limit(
            &self,
            _start: &[u8],
            _end: &[u8],
            _limit: usize,
            _reverse: bool,
            _col_mask: Option<&[bool]>,
            _expected_schema: u64,
            _min_lsn: Option<Lsn>,
        ) -> R<Option<(Lsn, Vec<(B, B)>)>> {
            Ok(None)
        }
        /// Materialize a lazy request-scoped storage snapshot (if any) before general SQL execution.
        async fn ensure_snapshot(&self) -> R<()> { Ok(()) }
        /// Optional 0/1-hop single-shard fast conditional PK insert bypassing Meta TSO.
        #[allow(clippy::too_many_arguments)]
        async fn try_fast_single_insert(
            &self,
            _tid: Tid,
            _expected_schema: u64,
            _row_key: B,
            _row_val: B,
            _receipt_id: &str,
            _min_ts: Lsn,
        ) -> R<Option<Lsn>> {
            Ok(None)
        }
        /// Optional 0/1-hop single-shard leader-side atomic PK Read-Modify-Write bypassing Meta TSO
        /// and pre-read RPCs while folding concurrent hot-key updates inside a single Raft wave.
        #[allow(clippy::too_many_arguments)]
        async fn try_fast_atomic_update(
            &self,
            _tid: Tid,
            _expected_schema: u64,
            _row_key: B,
            _expected_cols: u16,
            _patches: &[simpledb_common::codec::RowColPatch],
            _receipt_id: &str,
            _min_ts: Lsn,
        ) -> R<Option<(Lsn, u64)>> {
            Ok(None)
        }
        /// Optional 0/1-hop single-shard leader-side multi-row conditional INSERT bypassing Meta
        /// TSO, local LockManager, and per-replica SHA-256 Plan digests when all rows route to
        /// one shard in Balanced mode.
        #[allow(clippy::too_many_arguments)]
        async fn try_fast_single_shard_batch_insert(
            &self,
            _tid: Tid,
            _expected_schema: u64,
            _rows: Vec<(B, B)>,
            _extra_writes: Vec<(B, B)>,
            _receipt_id: &str,
            _min_ts: Lsn,
        ) -> R<Option<Lsn>> {
            Ok(None)
        }
        /// Concurrently prefetch up to 4 point keys into the current request's small-point cache
        /// (used by `/v1/tx/batch` to collapse serial multi-shard PK reads into 1 parallel RTT).
        async fn prefetch_points(&self, _keys: &[B], _ts: Lsn) -> R<()> {
            Ok(())
        }
        /// Multi-row / multi-shard conditional insert that pushes PK absence checks to each
        /// shard leader's admission validator instead of pre-reading keys across all shards.
        async fn commit_batch_insert_if_absent(&self, tid: Tid, ops: Vec<WriteOp>, dur: Durability) -> R<Lsn> {
            self.commit_batch(tid, ops, dur).await
        }
        async fn multi_get_raw(&self, keys: &[B], ts: Lsn) -> R<Vec<Option<B>>> {
            let mut out = Vec::with_capacity(keys.len()); for k in keys { out.push(self.get_raw(k, ts).await?); }
            Ok(out)
        }
        async fn count_existing_raw(&self, keys: &[B], ts: Lsn) -> R<u64> {
            let mut c = 0u64; for k in keys { c += u64::from(self.get_raw(k, ts).await?.is_some()); }
            Ok(c)
        }
        async fn sample_range_boundaries(&self, _s: &[u8], _e: &[u8], _max_samples: usize) -> Vec<B> { Vec::new() }
        fn try_visit_memtable_puts(&self, _s: &[u8], _e: &[u8], _ts: Lsn, _f: &mut dyn FnMut(&[u8], &B) -> R<bool>) -> Option<R<()>> { None }
        async fn visit_raw_puts(&self, s: &[u8], e: &[u8], ts: Lsn, f: VisFn<'_>) -> R<()> {
            for (k, v) in self.scan_raw(s, e, ts).await? { ret_if!(!f(&k, &v)?, Ok(())); }
            Ok(())
        }
        async fn visit_raw_puts_with_lsn(&self, s: &[u8], e: &[u8], ts: Lsn, f: VisLsnFn<'_>) -> R<()> {
            self.visit_raw_puts(s, e, ts, &mut |k, v| f(k, v, ts)).await
        }
        async fn visit_raw_puts_seek(&self, s: &[u8], e: &[u8], ts: Lsn, f: VisSeekFn<'_>) -> R<()> {
            let mut seek_buf = Vec::new();
            self.visit_raw_puts(s, e, ts, &mut |k, v| Ok(!matches!(f(k, v, &mut seek_buf)?, VisitAction::Stop))).await
        }
        async fn visit_raw_puts_seek_opts(&self, s: &[u8], e: &[u8], ts: Lsn, _opts: &crate::sstable::ScanOpts, f: VisSeekFn<'_>) -> R<()> {
            self.visit_raw_puts_seek(s, e, ts, f).await
        }
        /// SST v4 PAX direct columnar scan fast path. Returns `Ok(true)` if served from a single
        /// bottom-level disjoint SST run (yielding `PaxOrKv::Pax` for `BLOCK_KIND_PAX` blocks and
        /// `PaxOrKv::Kv` for any `BLOCK_KIND_KV` blocks), or `Ok(false)` when overlapping sources exist.
        #[allow(clippy::too_many_arguments)]
        async fn try_visit_pax_or_kv_opts(
            &self,
            _s: &[u8],
            _e: &[u8],
            _ts: Lsn,
            _opts: &crate::sstable::ScanOpts,
            _mvcc_read_ts: Option<(u64, &mut crate::sstable::MvccPaxState)>,
            _on_item: VisPaxItemFn<'_>,
        ) -> R<bool> {
            Ok(false)
        }
        async fn scan_raw(&self, s: &[u8], e: &[u8], ts: Lsn) -> KvVec;
        async fn scan_raw_limit(&self, s: &[u8], e: &[u8], ts: Lsn, lim: usize) -> KvVec {
            let mut out = self.scan_raw(s, e, ts).await?; out.truncate(lim); Ok(out)
        }
        async fn scan_raw_budgeted(&self, s: &[u8], e: &[u8], ts: Lsn, mr: usize, mb: usize) -> R<ScanPage> {
            ret_if!(mr == 0 || s >= e, Ok(ScanPage::default())); let (mut out, mut used, mut more) = (Vec::with_capacity(mr.min(1024)), 0, false);
            for (k, v) in self.scan_raw_limit(s, e, ts, mr.saturating_add(1)).await? {
                when!(!push_budget(&mut out, &mut used, mr, mb, k, v) => more = true; break);
            }
            Ok(ScanPage { entries: out, has_more: more })
        }
        async fn scan_raw_ordered(&self, s: &[u8], e: &[u8], ts: Lsn, lim: Option<usize>, rev: bool) -> KvVec {
            if !rev { return match lim { Some(l) => self.scan_raw_limit(s, e, ts, l).await, None => self.scan_raw(s, e, ts).await }; }
            let mut out = self.scan_raw(s, e, ts).await?; out.reverse(); out.truncate(lim.unwrap_or(usize::MAX)); Ok(out)
        }
        async fn scan_raw_ordered_projected(
            &self,
            s: &[u8],
            e: &[u8],
            ts: Lsn,
            lim: Option<usize>,
            rev: bool,
            col_mask: Option<&[bool]>,
        ) -> KvVec {
            let _ = col_mask;
            self.scan_raw_ordered(s, e, ts, lim, rev).await
        }
        async fn scan_changes_since(&self, s: &[u8], e: &[u8], a: Lsn, u: Lsn) -> R<Vec<(B, Option<B>)>>;
        async fn scan_changes_since_page(&self, start: &[u8], end: &[u8], after: Lsn, up_to: Lsn, max_rows: usize, max_bytes: usize) -> R<(Vec<(B, Option<B>)>, bool)>;
        async fn wait_for_lsn(&self, min_lsn: Lsn, timeout: Duration) -> R<Lsn>;
        fn metrics_snapshot(&self) -> StorageMetricsSnapshot;
        async fn commit_batch_elr(&self, tid: Tid, ops: Vec<WriteOp>, dur: Durability, on_ord: Option<ElrReleaseFn>) -> R<Lsn> {
            let _g = ElrGuard(on_ord); self.commit_batch(tid, ops, dur).await
        }
        async fn commit_stream_elr(&self, tid: Tid, ops: WriteOpStream, dur: Durability, on_ord: Option<ElrReleaseFn>) -> R<Lsn> {
            let mut g = ElrGuard(on_ord); let ops = ops.collect::<R<Vec<_>>>()?; self.commit_batch_elr(tid, ops, dur, g.0.take()).await
        }
        async fn ensure_external_read_durable(&self, _ts: Lsn) -> R<()> { Ok(()) }
    }
}
#[derive(Clone)]
pub struct TenantScopedStorage(Arc<dyn StorageEngine>, Tid, [u8; 9], [u8; 9], usize);
macro_rules! tenant_fwd {
    (key $($m:ident => $r:ident : $t:ty);* $(;)?) => {
        $(pub async fn $m(&self, k: &[u8], ts: Lsn) -> R<$t> { self.verify(k)?; self.0.$r(k, ts).await })*
    }; (slice $($m:ident => $r:ident : $t:ty);* $(;)?) => {
        $(pub async fn $m(&self, ks: &[B], ts: Lsn) -> R<$t> { self.verify_all(ks.iter().map(B::as_ref))?; self.0.$r(ks, ts).await })*
    }; (range $($m:ident($($a:ident : $at:ty),*) [$c:expr => $em:expr] => $r:ident : $t:ty);* $(;)?) => {$(
        pub async fn $m(&self, s: &[u8], e: &[u8], ts: Lsn, $($a: $at),*) -> R<$t> {
            let (cs, ce) = self.clamp(s, e); ret_if!(cs >= ce || $c, Ok($em)); self.0.$r(cs, ce, ts, $($a),*).await
        }
    )*}; (commit $($m:ident($($a:ident : $at:ty),*) => $r:ident);* $(;)?) => {$(
        pub async fn $m(&self, ops: Vec<WriteOp>, dur: Durability, $($a: $at),*) -> R<Lsn> {
            self.verify_all(ops.iter().map(|o| o.key().as_ref()))?; self.0.$r(self.1, ops, dur, $($a),*).await
        }
    )*}; (sync_range $($m:ident($($a:ident : $at:ty),*) [$em:expr] => $r:ident : $t:ty);* $(;)?) => {$(
        pub fn $m(&self, s: &[u8], e: &[u8] $(, $a: $at)*) -> $t {
            let (cs, ce) = self.clamp(s, e); if cs >= ce { $em } else { self.0.$r(cs, ce $(, $a)*) }
        }
    )*};
}
impl TenantScopedStorage {
    def_fns! {
        pub fn new(engine: Arc<dyn StorageEngine>, tid: Tid) -> Self { let (p, e, l) = tenant_key_bounds_stack(tid); Self(engine, tid, p, e, l) }
        pub fn tenant_id(&self) -> Tid { self.1 }
        fn verify(&self, k: &[u8]) -> R<()> { verify_tkey(k, &self.2, &self.3[..self.4], self.1) }
        fn clamp<'a>(&'a self, s: &'a [u8], e: &'a [u8]) -> (&'a [u8], &'a [u8]) { (s.max(&self.2), e.min(&self.3[..self.4])) }
        // BUG-28: verify every key so unsorted cross-tenant probes cannot bypass isolation.
        fn verify_all<'a>(&self, ks: impl IntoIterator<Item = &'a [u8]>) -> R<()> { ks.into_iter().try_for_each(|k| self.verify(k)) }
        pub fn try_count_memtable_sorted(&self, sk: &[&[u8]], ts: Lsn) -> R<Option<u64>> { self.verify_all(sk.iter().copied())?; Ok(self.0.try_count_memtable_sorted(sk, ts)) }
        pub async fn commit_ops_elr(&self, ops: Vec<WriteOp>, dur: Durability, on_ord: Option<ElrReleaseFn>) -> R<Lsn> {
            let mut g = ElrGuard(on_ord); self.verify_all(ops.iter().map(|o| o.key().as_ref()))?;
            self.0.commit_batch_elr(self.1, ops, dur, g.0.take()).await
        }
        pub async fn commit_stream_elr(&self, ops: WriteOpStream, dur: Durability, on_ord: Option<ElrReleaseFn>) -> R<Lsn> {
            let (pfx, end, elen, tid) = (self.2, self.3, self.4, self.1);
            let chk: WriteOpStream = Box::new(ops.map(move |it| { let op = it?; verify_tkey(op.key().as_ref(), &pfx, &end[..elen], tid)?; Ok(op) }));
            self.0.commit_stream_elr(tid, chk, dur, on_ord).await
        }
    }
    tenant_fwd! { key get_with_ts => get_raw_with_ts : Option<(Lsn, B)>; get_latest_commit_ts => get_latest_commit_ts : Option<Lsn>; get => get_raw : Option<B>; }
    tenant_fwd! { slice multi_get => multi_get_raw : Vec<Option<B>>; count_existing => count_existing_raw : u64; }
    tenant_fwd! {
        range scan() [false => vec![]] => scan_raw : Vec<(B, B)>; scan_limit(lim: usize) [lim == 0 => vec![]] => scan_raw_limit : Vec<(B, B)>;
        scan_budgeted(mr: usize, mb: usize) [mr == 0 => ScanPage::default()] => scan_raw_budgeted : ScanPage;
        scan_ordered(l: Option<usize>, rev: bool) [l == Some(0) => vec![]] => scan_raw_ordered : Vec<(B, B)>;
        visit_puts(f: VisFn<'_>) [false => ()] => visit_raw_puts : ();
        visit_puts_with_lsn(f: VisLsnFn<'_>) [false => ()] => visit_raw_puts_with_lsn : ();
        visit_puts_seek(f: VisSeekFn<'_>) [false => ()] => visit_raw_puts_seek : ();
        visit_puts_seek_opts(opts: &crate::sstable::ScanOpts, f: VisSeekFn<'_>) [false => ()] => visit_raw_puts_seek_opts : ();
    }
    #[allow(clippy::too_many_arguments)]
    pub async fn try_visit_pax_or_kv_opts(
        &self,
        s: &[u8],
        e: &[u8],
        ts: Lsn,
        opts: &crate::sstable::ScanOpts,
        mvcc_read_ts: Option<(u64, &mut crate::sstable::MvccPaxState)>,
        on_item: VisPaxItemFn<'_>,
    ) -> R<bool> {
        let (s, e) = self.clamp(s, e);
        ret_if!(s >= e, Ok(true));
        self.0.try_visit_pax_or_kv_opts(s, e, ts, opts, mvcc_read_ts, on_item).await
    }
    tenant_fwd! { commit commit_ops() => commit_batch; commit_insert_if_absent(key: B) => commit_insert_if_absent; commit_batch_insert_if_absent() => commit_batch_insert_if_absent; }
    tenant_fwd! {
        sync_range try_visit_memtable_puts(ts: Lsn, f: &mut dyn FnMut(&[u8], &B) -> R<bool>) [Some(Ok(()))] => try_visit_memtable_puts : Option<R<()>>;
        approx_range_entries() [0] => approx_range_entries : u64;
    }
    pub fn approx_table_rows(&self, table_id: TableId) -> u64 {
        self.0.approx_table_rows(self.1, table_id)
    }
}
struct LsmState(Arc<MemTable>, VecDeque<Arc<MemTable>>, Arc<Mf>);
impl LsmState {
    def_fns! {
        fn get_mem(&self, uk: &[u8], ts: Lsn) -> Option<Hit> { self.0.get_visible(uk, ts).or_else(|| self.1.iter().rev().find_map(|m| m.get_visible(uk, ts))) }
        fn has_ssts(&self) -> bool { !self.2.l0_ssts.is_empty() || self.2.levels.iter().any(|l| !l.is_empty()) }
        fn freeze_active(&mut self, cfg: &StorageConfig) { let old = std::mem::replace(&mut self.0, Arc::new(MemTable::for_storage(cfg))); self.1.push_back(old); }
        fn all_mems(&self) -> impl Iterator<Item = &Arc<MemTable>> { std::iter::once(&self.0).chain(self.1.iter()) }
    }
}
def_struct! {
    #[derive(Default)]
    struct CtrlBuf(Vec<oneshot::Sender<R<()>>>, Vec<(Tid, oneshot::Sender<R<()>>)>, Vec<(CommitHdr, WriteOpStream)>, Vec<(Lsn, oneshot::Sender<R<Lsn>>)>);
}
impl CtrlBuf {
    def_fns! {
        fn is_empty(&self) -> bool { self.0.is_empty() && self.1.is_empty() && self.2.is_empty() && self.3.is_empty() }
        fn route(&mut self, item: CommitItem) -> Option<CommitReq> {
            match item {
                CommitItem::Req(r) => return Some(r), CommitItem::Drain(d) => self.0.push(d),
                CommitItem::DropTenant(t, tx) => self.1.push((t, tx)), CommitItem::StreamReq(h, o) => self.2.push((h, o)),
                CommitItem::AdvanceLsn(m, tx) => self.3.push((m, tx)),
            }
            None
        }
    }
}
struct Batch(Vec<CommitReq>, usize, HashMap<Tid, usize>, usize, usize);
impl Batch {
    def_fns! {
        fn new(max_b: usize, tcap: usize) -> Self { Self(Vec::with_capacity(32), 0, HashMap::new(), max_b, tcap) }
        fn push(&mut self, req: CommitReq, deferred: &mut VecDeque<CommitReq>) -> bool {
            let tb = self.2.get(&req.0.0).copied().unwrap_or(0);
            // A single oversize transaction still makes progress through the
            // existing fallback. Never split it or let a later request pass it.
            if (!self.0.is_empty() && self.1.saturating_add(req.2) > self.3) || (tb > 0 && tb.saturating_add(req.2) > self.4) {
                deferred.push_front(req);
                return false;
            }
            self.1 += req.2; *self.2.entry(req.0.0).or_insert(0) += req.2; self.0.push(req); true
        }
        // Overlap collection with the previous durable frontier. A barrier,
        // a full batch or a deferred request always ends collection first.
        #[cfg(test)]
        async fn collect_pending(
            &mut self, rx: &mut mpsc::UnboundedReceiver<CommitItem>, def: &mut VecDeque<CommitReq>, ctrl: &mut CtrlBuf,
            confirmed: impl std::future::Future<Output = bool>, target: usize,
        ) {
            tokio::pin!(confirmed);
            while self.0.len() < target && self.1 < self.3 && def.is_empty() && ctrl.is_empty() {
                tokio::select! {
                    biased;
                    _ = &mut confirmed => {
                        self.drain(rx, def, ctrl);
                        break;
                    }
                    item = rx.recv() => {
                        let Some(req) = item.and_then(|it| ctrl.route(it)) else { break };
                        if !self.push(req, def) { break; }
                        self.drain(rx, def, ctrl);
                    }
                }
            }
        }
        // BUG-65: while control ops are pending, do not refill `deferred` from `rx`.
        fn drain(&mut self, rx: &mut mpsc::UnboundedReceiver<CommitItem>, def: &mut VecDeque<CommitReq>, ctrl: &mut CtrlBuf) {
            while self.0.len() < 256 && self.1 < self.3 {
                let next = def.pop_front().or_else(|| ctrl.is_empty().then(|| rx.try_recv().ok().and_then(|it| ctrl.route(it))).flatten());
                let req = some_or!(next => break); brk_if!(!self.push(req, def));
            }
        }
    }
}
impl RevSource {
    def_fns! {
        async fn prev(&mut self, below: Option<&[u8]>) -> R<Option<(B, Lsn, Ev)>> {
            match self { Self::Mem(m) => Ok(m.prev_visible(below)), Self::Sst(s) => s.prev_visible(below).await }
        }
    }
}
def_fns! {
    fn verify_tkey(k: &[u8], pfx: &[u8; 9], end: &[u8], tid: Tid) -> R<()> {
        ret_if!(k >= pfx.as_slice() && k < end, Ok(())); Err(E::Forbidden(format!("cross-tenant key access denied for tenant {tid}")))
    }
    fn record_meta_touch(key: &[u8], is_put: bool, tc: &mut bool, tcat: &mut Vec<Tid>, tstats: &mut bool) {
        if key.first() == Some(&NS_CLUSTER_META) { *tc = true; }
        else if key.first() == Some(&NS_TENANT) && key.len() > 10 && key[9] == TENANT_NS_CATALOG {
            // Exempt `stats/` (`ANALYZE TABLE`) from bumping tenant-wide schema epochs so
            // table/view/trigger/jpath caches aren't flushed; track stats invalidation via `stats_epoch`.
            if key[10..].starts_with(b"stats/") { *tstats = true; return; }
            if !key[10..].starts_with(b"seq/") && !key[10..].starts_with(b"idem/") && !(is_put && key[10..].starts_with(b"jpath/"))
                && let Some(tid) = extract_tenant_id(key)
            { when!(!tcat.contains(&tid) => tcat.push(tid)); }
        }
    }
    fn level_slice<'a>(lvl: &'a [Sm], dis: bool, s: &[u8], e: &[u8], inc: bool) -> &'a [Sm] {
        ret_if!(lvl.is_empty() || !dis, lvl); let lo = lvl.partition_point(|x| x.max_user_key.as_ref() < s);
        let hi = lvl.partition_point(|x| pick!(inc => x.min_user_key.as_ref() <= e ; x.min_user_key.as_ref() < e)); &lvl[lo..hi.max(lo)]
    }
    // BUG-108: exact (min, max) bounds so unsorted slices never bypass SST overlap checks.
    fn min_max_keys<'a>(mut ks: impl Iterator<Item = &'a [u8]>) -> Option<(&'a [u8], &'a [u8])> {
        let f = ks.next()?; Some(ks.fold((f, f), |(lo, hi), k| (lo.min(k), hi.max(k))))
    }
    fn sst_overlaps(s: &Sm, a: &[u8], b: &[u8], inc: bool, ts: Lsn) -> bool {
        s.min_ts <= ts && s.max_user_key.as_ref() >= a && pick!(inc => s.min_user_key.as_ref() <= b ; s.min_user_key.as_ref() < b)
    }
    fn check_gc_wm(m: &Mf, ts: Lsn, after: Option<Lsn>) -> R<()> {
        let wm = m.min_retained_gc_ts; bail_if!(ts < wm, sto(format!("read_ts {ts} precedes compacted GC watermark {wm}")));
        bail_if!(after.is_some_and(|a| a < wm), sto(format!("after_lsn precedes GC watermark {wm}"))); Ok(())
    }
    fn is_dropped(d: &BTreeMap<Tid, Lsn>, uk: &[u8], ts: Lsn) -> bool { !d.is_empty() && extract_tenant_id(uk).is_some_and(|t| d.get(&t).is_some_and(|&x| ts >= x)) }
    fn clip_allows(m: &Mf, id: &str, uk: &[u8]) -> bool { m.sst_clips.is_empty() || m.sst_clips.get(id).is_none_or(|c| c.allows_key(uk)) }
    fn manifest_max_sst_ts(m: &Mf) -> Lsn { m.l0_ssts.iter().chain(m.levels.iter().flatten()).map(|s| s.max_ts).max().unwrap_or(0) }
    /// Phase 2.5: Exact per-key check whether ANY SST in `levels[start_li..]` could contain a
    /// version strictly newer than `hit_ts` (restores full MemTable/L0/Ln read early-exit even
    /// after zero-copy splits while preserving 100% L0/L1/L2 ts-inversion safety).
    fn deeper_level_can_beat(m: &Mf, start_li: usize, uk: &[u8], hit_ts: Lsn, read_ts: Lsn) -> bool {
        if m.levels_max_ts_from(start_li) <= hit_ts { return false; }
        let cf = crate::manifest::classify_cf(uk); for (off, lvl) in m.levels.iter().skip(start_li).enumerate() {
            let li = start_li + off; if m.level_max_ts(li) <= hit_ts { continue; }
            let sl = level_slice(lvl, m.level_is_disjoint(li), uk, uk, true);
            if sl.iter().any(|s| s.max_ts > hit_ts && s.matches_cf(cf) && sst_overlaps(s, uk, uk, true, read_ts) && clip_allows(m, &s.id, uk)) {
                return true;
            }
        }
        false
    }
    fn any_sst_can_beat(m: &Mf, uk: &[u8], hit_ts: Lsn, read_ts: Lsn) -> bool {
        if m.max_sst_ts <= hit_ts { return false; }
        let cf = crate::manifest::classify_cf(uk);
        if m.l0_ssts.iter().any(|s| s.max_ts > hit_ts && s.matches_cf(cf) && sst_overlaps(s, uk, uk, true, read_ts) && clip_allows(m, &s.id, uk)) {
            return true;
        }
        deeper_level_can_beat(m, 0, uk, hit_ts, read_ts)
    }
    async fn drop_large_mem(m: Arc<MemTable>) -> R<()> { ret_if!(m.approx_size() < 1 << 20, Ok(())); blocking("reclaim mem", move || drop(m)).await }
    fn wal_path_for(meta: &dyn Mcb, ep: Epoch, seq: u64) -> String { pick!(meta.uses_epoch_paths() => epoch_wal_path(ep, seq) ; wal_path(seq)) }
    fn wal_ref_for(meta: &dyn Mcb, seg: &WalSegment) -> Wref {
        Wref::new(seg.wal_seq, seg.writer_epoch, seg.max_ts, seg.commit_unix_ms, wal_path_for(meta, seg.writer_epoch, seg.wal_seq), seg.is_fence_marker, None)
    }
    // BUG-69: strictly validate decoded wal_seq & optional content digest.
    pub(crate) fn decode_checked_wal(raw: &[u8], seq: u64, digest: Option<u64>) -> R<WalSegment> {
        let seg = WalSegment::decode(raw)?;
        bail_if!(seg.wal_seq != seq || digest.is_some_and(|d| crate::coord::blob_digest(raw) != d), cor(format!("WAL mismatch at {seq}"))); Ok(seg)
    }
    fn install_manifest_locked(g: &mut LsmState, mut u: Mf) -> u64 {
        ret_if!(u.manifest_id <= g.2.manifest_id, g.2.manifest_id); let retain_drops: Vec<(Tid, Lsn)> = g.2.dropped_tenants.iter()
            .filter_map(|(&t, &d)| (!crate::compaction::can_prune_dropped_tenant(&u, t, d)).then_some((t, d))).collect();
        u.merge_drops(retain_drops); let mid = u.manifest_id; u.refresh_level_disjoint(); g.2 = Arc::new(u); mid
    }
    fn fail_hdr(mut h: CommitHdr, err: Option<E>) { h.2.fire(); when!(let Some(e) = err => _ = h.3.send(Err(e))); }
    fn fail_waiters(ws: impl IntoIterator<Item = LsnWaiter>, err: &E) { ws.into_iter().for_each(|(tx, _)| _ = tx.send(Err(err.clone()))); }
    fn stage_wal_lock_puts(locks: &CellLockTable, seg: &WalSegment) {
        for op in seg.records.iter().flat_map(|r| &r.ops) {
            if let WriteOp::Put { key, value } = op && is_mvcc_lock_key(key) { locks.stage_wal_lock_put(key, value); }
        }
    }
    fn replay_wal_lock_ops(locks: &CellLockTable, seg: &WalSegment) {
        let mut lk_buf = Vec::new();
        for rec in &seg.records {
            for op in &rec.ops {
                if is_mvcc_lock_key(op.key()) {
                    let is_del = matches!(op, WriteOp::Delete { .. });
                    locks.apply_wal_lock_op(op.key(), pick!(let WriteOp::Put { value, .. } = op => Some(value) ; None));
                    if is_del { locks.record_lock_release_lsn(rec.commit_ts); }
                } else if simpledb_common::codec::is_mvcc_write_key(op.key()) {
                    let k = op.key();
                    if let Some((tid, tbl, _)) = simpledb_common::codec::extract_data_table_and_write_ts(k)
                        && simpledb_common::codec::decode_mvcc_write_logical_into(k, &mut lk_buf).is_ok()
                    {
                        locks.bump_stripe_for_write_parts(tid, tbl, &lk_buf);
                        if let WriteOp::Put { value, .. } = op && value.len() >= 8 {
                            let sts = u64::from_le_bytes(value[..8].try_into().unwrap());
                            let lock_k = encode_mvcc_lock_key(tid, tbl, &lk_buf);
                            locks.remove_unpersisted_if_owned((tid, tbl), &lock_k, sts);
                        }
                    }
                }
            }
        }
    }
    #[allow(clippy::type_complexity)]
    fn apply_wal_ops(mem: &MemTable, seg: &WalSegment) -> (bool, Vec<Tid>, Vec<(Tid, u32, u64)>, bool) {
        let (mut tc, mut tcat, mut tstats, mut tb, mut tbls) = (false, Vec::new(), false, Vec::<(Tid, u64)>::new(), Vec::<(Tid, u32, u64)>::new()); for rec in &seg.records {
            for op in &rec.ops {
                let k = op.key(); let (put, val) = pick!(let WriteOp::Put { value, .. } = op => (true, Ev::Put(value.clone())) ; (false, Ev::Delete));
                record_meta_touch(k, put, &mut tc, &mut tcat, &mut tstats);
                if let Some((tid, tbl, wts)) = simpledb_common::codec::extract_data_table_and_write_ts(k) {
                    let cts = wts.unwrap_or(rec.commit_ts);
                    if let Some(ent) = tbls.iter_mut().find(|(t, b, _)| *t == tid && *b == tbl) {
                        ent.2 = ent.2.max(cts);
                    } else {
                        tbls.push((tid, tbl, cts));
                    }
                }
                if let Some((tid, b)) = crate::memtable::tenant_data_entry_bytes(k, &val) {
                    pick!(let Some((_, a)) = tb.iter_mut().find(|(t, _)| *t == tid) => *a += b ; tb.push((tid, b)));
                }
                mem.insert_raw(k, rec.commit_ts, val, seg.wal_seq);
            }
        }
        when!(!tb.is_empty() => mem.add_tenant_bytes_batch(tb)); when!(seg.commit_unix_ms > 0 => mem.record_commit_ms(seg.commit_unix_ms)); (tc, tcat, tbls, tstats)
    }
}
impl LsmCore {
    def_fns! {
        fn get_a(&self, i: usize) -> u64 { self.atoms[i].load(ACQ) }
        fn effective_gc_sp(&self) -> u64 {
            let sp = self.get_a(A_GC_SP); ret_if!(sp == 0, 0); self.lock_table.min_active_lock_start_ts().map_or(sp, |m| sp.min(m.saturating_sub(1)))
        }
        fn tenant_catalog_meta(&self, tid: Tid) -> (u64, Lsn) {
            let (be, bl) = (self.get_a(A_BASE_EP), self.get_a(A_BASE_LSN));
            self.cat_shards[(tid as usize) & (TENANT_CAT_SHARDS - 1)].read().get(&tid).map_or((be, bl), |&(ed, tl)| (be.saturating_add(ed), bl.max(tl)))
        }
        fn apply_wal_drops(&self, drops: &[(Tid, Lsn)]) {
            ret_if!(drops.is_empty(), ()); let mut g = self.state.write(); let mut m = (*g.2).clone(); m.merge_drops(drops.iter().copied());
            m.refresh_level_disjoint(); g.2 = Arc::new(m);
            self.copr_global_epoch.fetch_add(1, AR);
        }
        /// Deterministic native Multi-Raft tenant purge: copy-on-write filters active `MemTable`
        /// (keeping any concurrent checkpoint deferred capture or reader on the previous `Arc`
        /// untouched), inserts the drop marker segment at `(seg.wal_seq, seg.max_ts)` so snapshot
        /// tail invariants hold, records `(tid, drop_ts)` in `Manifest.dropped_tenants` with an
        /// incremented `manifest_id`, clears `CellLockTable` & `table_write_state`, and bumps
        /// `copr_global_epoch`.
        pub(super) fn apply_native_tenant_drops(&self, drops: &[(Tid, Lsn)], seg: &WalSegment) -> u64 {
            let mid = {
                let mut g = self.state.write();
                let mem_has_dropped = drops.iter().any(|&(tid, _)| {
                    let (tp, te, tl) = simpledb_common::codec::tenant_key_bounds_stack(tid);
                    g.0.has_any_in_range(&tp, &te[..tl])
                });
                if mem_has_dropped {
                    let old_mem = g.0.clone();
                    let next = MemTable::for_storage(&self.cfg);
                    let old_seq = old_mem.max_wal_seq();
                    for (ik, val) in old_mem.internal_entries() {
                        if let Ok((uk, ts)) = decode_mvcc_key(&ik)
                            && !extract_tenant_id(uk).is_some_and(|t| drops.iter().any(|&(dt, _)| dt == t))
                        {
                            next.insert(uk, ts, val, old_seq);
                        }
                    }
                    let old_ms = old_mem.max_commit_ms();
                    if old_ms > 0 {
                        next.record_commit_ms(old_ms);
                    }
                    g.0 = Arc::new(next);
                }
                let _ = apply_wal_ops(&g.0, seg);
                let mut m = (*g.2).clone();
                m.merge_drops(drops.iter().copied());
                m.manifest_id = m.manifest_id.saturating_add(1);
                m.refresh_level_disjoint();
                let mid = m.manifest_id;
                g.2 = Arc::new(m);
                mid
            };
            for &(tid, dlsn) in drops {
                self.lock_table.clear_tenant(tid);
                self.evict_dropped_tenant_cat_shard(tid, dlsn);
            }
            mid
        }
        fn evict_dropped_tenant_cat_shard(&self, tid: Tid, dlsn: Lsn) {
            let prev_ed = self.cat_shards[(tid as usize) & (TENANT_CAT_SHARDS - 1)].write().remove(&tid).map_or(0, |(ed, _)| ed);
            self.atoms[A_CM_LSN].fetch_max(dlsn, AR); self.atoms[A_CM_EP].fetch_add(1, REL);
            self.atoms[A_BASE_LSN].fetch_max(dlsn, AR); self.atoms[A_BASE_EP].fetch_add(prev_ed.saturating_add(1), REL);
            self.atoms[A_CAT_LSN].fetch_max(dlsn, AR); self.atoms[A_CAT_EP].fetch_add(1, REL);
            self.table_write_state.retain(|&(t, _), _| t != tid);
            self.copr_global_epoch.fetch_add(1, AR);
        }
        fn record_table_writes(&self, tbls: &[(Tid, u32, u64)]) {
            for &(tid, tbl, max_cts) in tbls {
                self.table_write_state
                    .entry((tid, tbl))
                    .and_modify(|e| { e.0 = e.0.saturating_add(1); e.1 = e.1.max(max_cts); })
                    .or_insert((1, max_cts));
            }
        }
        fn record_table_write_ts(&self, tid: Tid, tbl: u32, cts: u64) {
            self.table_write_state
                .entry((tid, tbl))
                .and_modify(|e| { e.1 = e.1.max(cts); })
                .or_insert((0, cts));
        }
        fn table_write_state(&self, tid: Tid, tbl: u32) -> (u64, u64, u64) {
            let ep = self.copr_global_epoch.load(ACQ);
            let (wgen, cts) = self.table_write_state.get(&(tid, tbl)).map_or((0, 0), |v| *v.value());
            (wgen, cts, ep)
        }
        fn bump_copr_epoch(&self) {
            self.copr_global_epoch.fetch_add(1, AR);
            self.lock_table.bump_global_write_epoch();
        }
        fn bump_stats_epoch(&self) {
            self.stats_epoch.fetch_add(1, AR);
        }
        fn stats_meta_epoch(&self) -> u64 {
            self.stats_epoch.load(ACQ)
        }
        fn bump_meta_epochs(&self, tc: bool, tcat: &[Tid], all_cat: bool, max_ts: Lsn) {
            let bump = |l: usize, e: usize| { self.atoms[l].fetch_max(max_ts, AR); self.atoms[e].fetch_add(1, REL); };
            when!(tc => bump(A_CM_LSN, A_CM_EP)); when!(all_cat => bump(A_BASE_LSN, A_BASE_EP)); if all_cat || !tcat.is_empty() {
                for &tid in tcat {
                    let mut sh = self.cat_shards[(tid as usize) & (TENANT_CAT_SHARDS - 1)].write(); let e = sh.entry(tid).or_insert((0, 0));
                    (e.0, e.1) = (e.0.saturating_add(1), e.1.max(max_ts));
                }
                bump(A_CAT_LSN, A_CAT_EP);
            }
        }
        async fn footer(&self, sst: &Sm) -> R<Arc<SstFooterMeta>> { SstReader::load_footer(&self.store, &self.cache, sst, self.cfg.sst_small_whole_read_bytes).await }
        async fn probe_one(&self, f: &SstFooterMeta, pt: &Pt<'_>, best: &mut Option<Hit>) -> R<()> {
            when!(let Some((t, v)) = f.lookup(&self.store, &self.cache, pt).await?, best.as_ref().is_none_or(|(b, _)| t > *b) => *best = Some((t, v)));
            Ok(())
        }
        async fn probe_ssts_into(&self, m: &Mf, ssts: &[Sm], uk: &[u8], ts: Lsn, pt: &Pt<'_>, best: &mut Option<Hit>) -> R<()> {
            let cf = crate::manifest::classify_cf(uk); for sst in ssts.iter().rev() {
                cont_if!(!sst.matches_cf(cf) || best.as_ref().is_some_and(|(t, _)| *t >= sst.max_ts) || !sst_overlaps(sst, uk, uk, true, ts) || !clip_allows(m, &sst.id, uk));
                let f = self.footer(sst).await?; self.probe_one(&f, pt, best).await?;
            }
            Ok(())
        }
        // BUG-68 + Phase 2.5: verify cached level disjointness before binary search via `level_slice`,
        // and use exact per-key `deeper_level_can_beat` early-exit so reads never degrade permanently
        // after zero-copy splits while still catching any cross-level timestamp inversion.
        async fn probe_levels_into(&self, m: &Mf, uk: &[u8], ts: Lsn, pt: &Pt<'_>, best: &mut Option<Hit>) -> R<()> {
            let no_split_history = m.sst_clips.is_empty() && m.applied_split_refs.is_empty(); for (li, lvl) in m.levels.iter().enumerate() {
                if let Some((hit_ts, _)) = *best && (no_split_history || !deeper_level_can_beat(m, li, uk, hit_ts, ts)) { return Ok(()); }
                let sl = level_slice(lvl, m.level_is_disjoint(li), uk, uk, true); self.probe_ssts_into(m, sl, uk, ts, pt, best).await?;
                if let Some((hit_ts, _)) = *best && (no_split_history || !deeper_level_can_beat(m, li + 1, uk, hit_ts, ts)) { return Ok(()); }
            }
            Ok(())
        }
        fn mem_only(&self, s: &[u8], e: &[u8], inc: bool, ts: Lsn) -> Option<(Arc<MemTable>, Arc<Mf>)> {
            let g = self.state.read(); ret_if!(ts < g.2.min_retained_gc_ts || !g.1.is_empty(), None);
            let hit = |x: &Sm| (!inc && x.matches_range_cf(s, e) || inc) && sst_overlaps(x, s, e, inc, ts);
            let has = g.2.l0_ssts.iter().any(hit) || g.2.levels.iter().enumerate().any(|(li, lvl)| level_slice(lvl, g.2.level_is_disjoint(li), s, e, inc).iter().any(hit));
            (!has).then(|| (g.0.clone(), g.2.clone()))
        }
        fn try_count_memtable_sorted(&self, sk: &[&[u8]], ts: Lsn) -> Option<u64> {
            let (lo, hi) = some_or!(min_max_keys(sk.iter().copied()) => return Some(0)); let (a, m) = self.mem_only(lo, hi, true, ts)?;
            Some(a.count_visible_sorted_slices(sk, ts, |uk, _| is_dropped(&m.dropped_tenants, uk, ts)))
        }
        fn try_visit_memtable_puts(&self, s: &[u8], e: &[u8], ts: Lsn, f: &mut dyn FnMut(&[u8], &B) -> R<bool>) -> Option<R<()>> {
            ret_if!(s >= e, Some(Ok(()))); let (a, m) = self.mem_only(s, e, false, ts)?;
            Some(a.visit_puts_filtered(s, e, ts, |uk, _| is_dropped(&m.dropped_tenants, uk, ts), |r, l, v| f(&r[..l], v)))
        }
        async fn count_existing_sorted(&self, sk: &[B], ts: Lsn) -> R<u64> {
            let (lo, hi) = some_or!(min_max_keys(sk.iter().map(B::as_ref)) => return Ok(0));
            when!(let Some((a, m)) = self.mem_only(lo, hi, true, ts) => return Ok(a.count_visible_sorted(sk, ts, |uk, _| is_dropped(&m.dropped_tenants, uk, ts))));
            Ok(self.read_points_batch(sk, ts).await?.into_iter().filter(Option::is_some).count() as u64)
        }
        /// Single-lock, SST-range-pruned batch existence check for `INSERT` / `InsertBatch`
        /// uniqueness enforcement. For monotonic/append-only inserts whose `[min, max]` key
        /// interval does not overlap any SST, returns `Ok(false)` synchronously in microseconds
        /// with zero Bloom probes, zero BlockCache lookups, and zero per-key futures.
        pub(crate) async fn any_live_key_exists(&self, keys: &[&[u8]], ts: Lsn) -> R<bool> {
            ret_if!(keys.is_empty(), Ok(false));
            let (miss, m) = {
                let g = self.state.read();
                check_gc_wm(&g.2, ts, None)?;
                let has_ssts = g.has_ssts();
                let has_split = !g.2.sst_clips.is_empty() || !g.2.applied_split_refs.is_empty();
                let mut miss: Vec<(usize, bool)> = Vec::new();
                for (i, &uk) in keys.iter().enumerate() {
                    cont_if!(is_dropped(&g.2.dropped_tenants, uk, ts));
                    match g.get_mem(uk, ts) {
                        Some((hit_ts, Ev::Put(_))) => {
                            if !has_split || !has_ssts || !any_sst_can_beat(&g.2, uk, hit_ts, ts) {
                                return Ok(true);
                            }
                            miss.push((i, true));
                        }
                        Some((hit_ts, Ev::Delete)) => {
                            if has_split && has_ssts && any_sst_can_beat(&g.2, uk, hit_ts, ts) {
                                miss.push((i, false));
                            }
                        }
                        None => {
                            if has_ssts {
                                miss.push((i, false));
                            }
                        }
                    }
                }
                ret_if!(miss.is_empty(), Ok(false));
                // Fast SST range prune over `[lo, hi]` before leaving the read lock.
                let (lo, hi) = min_max_keys(miss.iter().map(|&(i, _)| keys[i])).unwrap();
                let any_sst_overlap = g.2.l0_ssts.iter().any(|s| sst_overlaps(s, lo, hi, true, ts))
                    || g.2.levels.iter().enumerate().any(|(li, lvl)| {
                        level_slice(lvl, g.2.level_is_disjoint(li), lo, hi, true)
                            .iter()
                            .any(|s| sst_overlaps(s, lo, hi, true, ts))
                    });
                if !any_sst_overlap {
                    return Ok(miss.iter().any(|&(_, is_mem_put)| is_mem_put));
                }
                // Narrow down to only keys that individually overlap at least one SST.
                let mut filtered: Vec<usize> = Vec::with_capacity(miss.len());
                for (i, is_mem_put) in miss {
                    let uk = keys[i];
                    let cf = crate::manifest::classify_cf(uk);
                    let overlaps = g.2.l0_ssts.iter().any(|s| {
                        s.matches_cf(cf)
                            && sst_overlaps(s, uk, uk, true, ts)
                            && clip_allows(&g.2, &s.id, uk)
                    }) || g.2.levels.iter().enumerate().any(|(li, lvl)| {
                        level_slice(lvl, g.2.level_is_disjoint(li), uk, uk, true)
                            .iter()
                            .any(|s| {
                                s.matches_cf(cf)
                                    && sst_overlaps(s, uk, uk, true, ts)
                                    && clip_allows(&g.2, &s.id, uk)
                            })
                    });
                    if overlaps {
                        filtered.push(i);
                    } else if is_mem_put {
                        return Ok(true);
                    }
                }
                ret_if!(filtered.is_empty(), Ok(false));
                (filtered, g.2.clone())
            };
            drop(m);
            if miss.len() == 1 {
                return Ok(matches!(self.read_entry(keys[miss[0]], ts).await?, Some((_, Ev::Put(_)))));
            }
            let own: Vec<B> = miss.into_iter().map(|i| B::copy_from_slice(keys[i])).collect();
            Ok(self.read_points_batch(&own, ts).await?.into_iter().any(|v| v.is_some()))
        }
        fn snap_read(&self, ts: Lsn, after: Option<Lsn>) -> R<ReadSnap> {
            let g = self.state.read(); check_gc_wm(&g.2, ts, after)?;
            Ok((std::iter::once(g.0.clone()).chain(g.1.iter().rev().cloned()).collect(), g.2.clone()))
        }
        async fn visit_puts(&self, s: &[u8], e: &[u8], ts: Lsn, f: VisFn<'_>) -> R<()> {
            self.visit_entries((s, e, None, ts), |uk, v| pick!(let Ev::Put(b) = v => f(uk, b) ; Ok(true))).await
        }
        async fn visit_puts_with_lsn(&self, s: &[u8], e: &[u8], ts: Lsn, f: VisLsnFn<'_>) -> R<()> {
            self.visit_entries_lsn((s, e, None, ts), |uk, v, kts| pick!(let Ev::Put(b) = v => f(uk, b, kts) ; Ok(true))).await
        }
        async fn visit_puts_seek(&self, s: &[u8], e: &[u8], ts: Lsn, f: VisSeekFn<'_>) -> R<()> {
            self.visit_puts_seek_opts(s, e, ts, &crate::sstable::ScanOpts::default(), f).await
        }
        async fn visit_puts_seek_opts(&self, s: &[u8], e: &[u8], ts: Lsn, opts: &crate::sstable::ScanOpts, f: VisSeekFn<'_>) -> R<()> {
            ret_if!(s >= e, Ok(()));
            let snap = self.snap_read(ts, None)?;
            self.visit_entries_snap_seek_opts(snap, (s, e, None, ts), opts, |uk, v, _, sb| {
                pick!(let Ev::Put(b) = v => f(uk, b, sb) ; Ok(VisitAction::Continue))
            }).await
        }
        #[allow(clippy::too_many_arguments)]
        async fn try_visit_pax_or_kv_opts(
            &self,
            s: &[u8],
            e: &[u8],
            ts: Lsn,
            opts: &crate::sstable::ScanOpts,
            mut mvcc_read_ts: Option<(u64, &mut crate::sstable::MvccPaxState)>,
            on_item: VisPaxItemFn<'_>,
        ) -> R<bool> {
            const MAX_HTAP_DELTA_KEYS: u64 = 65_536;
            ret_if!(s >= e, Ok(true));
            let (mems, m) = self.snap_read(ts, None)?;
            // Scope `dropped_tenants` to the target scan range rather than disabling PAX globally.
            if !m.dropped_tenants.is_empty() {
                let same_tenant = simpledb_common::codec::extract_tenant_id(s).filter(|&tid| {
                    s.len() >= 10
                        && simpledb_common::codec::prefix_end(&s[..10])
                            .is_some_and(|te| e <= te.as_ref())
                        && !m.dropped_tenants.get(&tid).is_some_and(|&d| d <= ts)
                });
                if same_tenant.is_none() {
                    return Ok(false);
                }
            }
            let active_mems: Vec<Arc<MemTable>> = mems
                .into_iter()
                .filter(|mt| mt.has_any_in_range(s, e))
                .collect();
            let (mut eager, mut groups, total) = Self::collect_ssts(&m, s, e, None, ts);
            if total == 0 {
                return if active_mems.is_empty() { Ok(true) } else { Ok(false) };
            }
            // Scope `sst_clips` to SSTs that actually overlap `[s, e)` instead of globally disabling PAX.
            if !m.sst_clips.is_empty()
                && eager
                    .iter()
                    .chain(groups.iter().flat_map(|(v, _)| v.iter()))
                    .any(|sst| m.sst_clips.contains_key(&sst.id))
            {
                return Ok(false);
            }
            // Identify bottom-most disjoint SST run eligible for zero-copy PAX + ZoneMap scanning.
            let bottom_run: Vec<Sm> = if let Some((last_lvl, dis)) = groups.last()
                && (last_lvl.len() == 1 || *dis)
            {
                groups.pop().unwrap().0
            } else if groups.is_empty() && eager.len() == 1 {
                std::mem::take(&mut eager)
            } else {
                return Ok(false);
            };
            let has_upper = !active_mems.is_empty() || !eager.is_empty() || !groups.is_empty();
            type HtapShadow = Option<std::collections::HashMap<B, (u64, bool)>>;
            // When `mvcc_read_ts` is present, Percolator owns the two-phase HTAP cursor:
            // build `(htap_shadow, htap_overlay)` once over `[swk, ewk)` on Pass 1 and
            // reuse `htap_shadow` across any `PutDataRef` pause/resume passes so bottom_run
            // is never re-emitted and upper MemTable/L0 deltas are never dropped.
            let reuse_mvcc_htap = mvcc_read_ts.as_ref().is_some_and(|(_, st)| st.htap_ready);
            let (mut local_shadowed, overlay_puts): (HtapShadow, Vec<(B, B, B)>) =
                if reuse_mvcc_htap || !has_upper {
                    (None, Vec::new())
                } else {
                if !opts.unordered {
                    return Ok(false);
                }
                let mem_est = active_mems
                    .iter()
                    .fold(0u64, |a, mt| a.saturating_add(mt.approx_range_entries(s, e)));
                if mem_est > MAX_HTAP_DELTA_KEYS {
                    return Ok(false);
                }
                // Build small upper-delta snapshot (upper mems + upper SSTs only) recording
                // exact commit_ts/kts so a newer bottom_run row is NEVER suppressed by an
                // older upper rollback/delete/secondary commit. Upper SSTs are bounded by actual
                // keys visited inside `[s, e)` rather than whole-SST `entry_count` across other tables.
                let mut upper_m = Mf {
                    l0_ssts: eager,
                    levels: groups.into_iter().map(|(v, _)| v).collect(),
                    ..Default::default()
                };
                upper_m.refresh_level_disjoint();
                let mut sh: std::collections::HashMap<B, (u64, bool)> =
                    std::collections::HashMap::with_capacity(
                        (mem_est as usize).clamp(64, MAX_HTAP_DELTA_KEYS as usize),
                    );
                let mut puts: Vec<(B, B, B)> = Vec::new();
                let mut bail_fallback = false;
                let read_ts_opt = mvcc_read_ts.as_ref().map(|(rt, _)| *rt);
                let mut max_fcts: Option<u64> = None;
                let upper_opts = crate::sstable::ScanOpts::default();
                self.visit_entries_snap_seek_opts(
                    (active_mems, Arc::new(upper_m)),
                    (s, e, None, ts),
                    &upper_opts,
                    |uk, ev, kts, _sb| {
                        if let Some(read_ts) = read_ts_opt {
                            let Ev::Put(vb) = ev else {
                                bail_fallback = true;
                                return Ok(VisitAction::Stop);
                            };
                            let Some((lk_pfx, cts)) =
                                simpledb_common::codec::mvcc_write_key_prefix_and_ts(uk)
                            else {
                                bail_fallback = true;
                                return Ok(VisitAction::Stop);
                            };
                            if cts > read_ts {
                                max_fcts = Some(max_fcts.map_or(cts, |p| p.max(cts)));
                                return Ok(VisitAction::Continue);
                            }
                            if sh.contains_key(lk_pfx) {
                                return Ok(VisitAction::Continue);
                            }
                            match crate::mvcc_lock::MvccWrite::decode_ref(vb.as_ref())? {
                                crate::mvcc_lock::MvccWriteRef::Rollback
                                | crate::mvcc_lock::MvccWriteRef::Lock => {}
                                crate::mvcc_lock::MvccWriteRef::Delete => {
                                    sh.insert(B::copy_from_slice(lk_pfx), (cts, false));
                                }
                                crate::mvcc_lock::MvccWriteRef::PutInline(_)
                                | crate::mvcc_lock::MvccWriteRef::PutDataRef(_) => {
                                    let lk_b = B::copy_from_slice(lk_pfx);
                                    sh.insert(lk_b.clone(), (cts, false));
                                    puts.push((lk_b, B::copy_from_slice(uk), vb.clone()));
                                }
                            }
                        } else {
                            let uk_b = B::copy_from_slice(uk);
                            sh.insert(uk_b.clone(), (kts, false));
                            if let Ev::Put(vb) = ev {
                                puts.push((uk_b.clone(), uk_b, vb.clone()));
                            }
                        }
                        if sh.len() as u64 > MAX_HTAP_DELTA_KEYS {
                            bail_fallback = true;
                            return Ok(VisitAction::Stop);
                        }
                        Ok(VisitAction::Continue)
                    },
                )
                .await?;
                if bail_fallback {
                    return Ok(false);
                }
                if let Some((_, st)) = mvcc_read_ts.as_mut() {
                    if let Some(cts) = max_fcts {
                        st.max_future_cts = Some(st.max_future_cts.map_or(cts, |p| p.max(cts)));
                    }
                    st.htap_shadow = Some(sh);
                    st.htap_overlay = puts;
                    st.htap_ready = true;
                    (None, Vec::new())
                } else {
                    (Some(sh), puts)
                }
            };
            let bypass = opts.bypass_cache;
            // INV-LSM-1: Disable ZoneMap block skipping when split history exists (`sst_clips` or
            // `applied_split_refs` non-empty) so a newer version in bottom_run can never be skipped
            // to unmask an older overwritten version in an upper level.
            let allow_zm = m.sst_clips.is_empty() && m.applied_split_refs.is_empty();
            let (zp, zc) = if allow_zm {
                (opts.zone_preds.clone(), opts.zonemap_blocks_skipped.clone())
            } else {
                (None, None)
            };
            let mut cur = SstCursor::concat_opts(
                self.store.clone(),
                self.cache.clone(),
                self.cfg.sst_small_whole_read_bytes,
                bottom_run,
                Some((s, e)),
                bypass,
                zp,
                zc,
            );
            self.scan_amp.range_scans.fetch_add(1, RLX);
            let mut stopped = false;
            let vk = if let Some((rt, st)) = mvcc_read_ts.as_mut() {
                let mut shadow = st.htap_shadow.take();
                let res = cur
                    .visit_single_pax_or_kv(
                        ts,
                        s,
                        e,
                        Some((*rt, &mut **st)),
                        shadow.as_mut(),
                        |item| {
                            let cont = on_item(item)?;
                            if !cont {
                                stopped = true;
                            }
                            Ok(cont)
                        },
                    )
                    .await;
                st.htap_shadow = shadow;
                res?
            } else {
                cur.visit_single_pax_or_kv(
                    ts,
                    s,
                    e,
                    None,
                    local_shadowed.as_mut(),
                    |item| {
                        let cont = on_item(item)?;
                        if !cont {
                            stopped = true;
                        }
                        Ok(cont)
                    },
                )
                .await?
            };
            if vk > 0 {
                self.scan_amp.internal_keys.fetch_add(vk, RLX);
            }
            if !stopped && !overlay_puts.is_empty() {
                let sh_ref = local_shadowed.as_ref();
                for (sh_key, uk, vb) in &overlay_puts {
                    if sh_ref.is_some_and(|sh| sh.get(sh_key).is_some_and(|&(_, bw)| bw)) {
                        continue;
                    }
                    if !on_item(crate::sstable::PaxOrKv::Kv(uk.as_ref(), vb.as_ref(), None))? {
                        break;
                    }
                }
            }
            Ok(true)
        }
        fn scan_amp_snapshot(&self) -> ScanAmpMetrics {
            ScanAmpMetrics {
                range_scans_total: self.scan_amp.range_scans.load(RLX),
                internal_keys_visited: self.scan_amp.internal_keys.load(RLX),
                mvcc_versions_skipped: self.scan_amp.mvcc_skipped.load(RLX),
                visible_rows_emitted: self.scan_amp.visible_rows.load(RLX),
                seek_jumps_total: self.scan_amp.seek_jumps.load(RLX),
                seek_blocks_skipped: self.scan_amp.seek_blocks_skipped.load(RLX),
            }
        }
        fn record_mvcc_scan_amp(&self, skipped: u64, visible: u64) {
            if skipped > 0 { self.scan_amp.mvcc_skipped.fetch_add(skipped, RLX); }
            if visible > 0 { self.scan_amp.visible_rows.fetch_add(visible, RLX); }
            if skipped >= 512 && skipped >= visible.saturating_mul(2)
                && let Some(w) = self.scan_amp_waker.get()
            {
                w.notify_one();
            }
        }
        fn approx_range_entries(&self, s: &[u8], e: &[u8]) -> u64 {
            ret_if!(s >= e, 0); let g = self.state.read();
            let mut est = g.all_mems().fold(0u64, |a, m| a.saturating_add(m.approx_range_entries(s, e)));
            let mut add = |x: &Sm| when!(x.matches_range_cf(s, e) && x.max_user_key.as_ref() >= s && x.min_user_key.as_ref() < e => est = est.saturating_add(x.entry_count.max(1)));
            g.2.l0_ssts.iter().for_each(&mut add);
            for (li, lvl) in g.2.levels.iter().enumerate() { level_slice(lvl, g.2.level_is_disjoint(li), s, e, false).iter().for_each(&mut add); }
            est
        }
        fn approx_table_rows(&self, tid: Tid, table_id: TableId) -> u64 {
            {
                let g = self.state.read();
                ret_if!(g.2.dropped_tenants.contains_key(&tid), 0);
            }
            let pfx = simpledb_common::codec::encode_table_row_prefix(tid, table_id);
            let direct = prefix_end(&pfx).map_or(0, |end| self.approx_range_entries(&pfx, &end));
            let mvcc_pfx = simpledb_common::codec::encode_mvcc_write_subtag_prefix(
                tid,
                table_id,
                simpledb_common::codec::MVCC_SUBTAG_ROW,
            );
            let mvcc = prefix_end(&mvcc_pfx).map_or(0, |end| self.approx_range_entries(&mvcc_pfx, &end));
            direct.max(mvcc)
        }
        fn tenant_storage_bytes(&self, tid: Tid) -> u64 {
            let g = self.state.read(); ret_if!(g.2.dropped_tenants.contains_key(&tid), 0);
            let m = g.all_mems().fold(0u64, |a, x| a.saturating_add(x.tenant_bytes(tid)));
            g.2.l0_ssts.iter().chain(g.2.levels.iter().flatten()).filter_map(|s| s.tenant_bytes.get(&tid).copied()).fold(m, u64::saturating_add)
        }
        fn base_metrics(&self, (dur, ep, batches, txns, pushed): (Lsn, Epoch, u64, u64, u64)) -> StorageMetricsSnapshot {
            let (g, vis) = (self.state.read(), self.atoms[A_VIS].load(RLX)); StorageMetricsSnapshot {
                visible_lsn: vis, durable_lsn: dur, writer_epoch: ep, manifest_id: g.2.manifest_id,
                active_memtable_bytes: g.0.approx_size(), l0_sst_count: g.2.l0_ssts.len(), l1_sst_count: g.2.levels.first().map_or(0, Vec::len),
                l2_plus_sst_count: g.2.levels.iter().skip(1).map(Vec::len).sum(),
                group_commit_batches: batches, group_commit_txns: txns, pushed_wal_applied: pushed,
                object_store: self.store.metrics(), cache: self.cache.metrics(), readable_lsn: vis, wal_commit: WalCommitMetrics::default(),
                scan_amp: self.scan_amp_snapshot(),
            }
        }
        fn all_tenant_storage_bytes(&self) -> HashMap<Tid, u64> {
            let (g, mut tot) = (self.state.read(), HashMap::new()); g.all_mems().for_each(|m| m.add_tenant_bytes_into(&mut tot));
            for sst in g.2.l0_ssts.iter().chain(g.2.levels.iter().flatten()) {
                for (&tid, &b) in &sst.tenant_bytes { let e = tot.entry(tid).or_insert(0); *e = e.saturating_add(b); }
            }
            g.2.dropped_tenants.keys().for_each(|t| _ = tot.remove(t)); tot
        }
        async fn read_entry(&self, uk: &[u8], ts: Lsn) -> OptHit {
            let (mut best, m) = {
                let g = self.state.read(); check_gc_wm(&g.2, ts, None)?;
                ret_if!(is_dropped(&g.2.dropped_tenants, uk, ts), Ok(None)); let hit = g.get_mem(uk, ts); if let Some((hit_ts, _)) = hit
                    && ((g.2.sst_clips.is_empty() && g.2.applied_split_refs.is_empty()) || !any_sst_can_beat(&g.2, uk, hit_ts, ts))
                { return Ok(hit); }
                ret_if!(!g.has_ssts(), Ok(hit)); (hit, g.2.clone())
            }; let pt = Pt::new(uk, ts); self.probe_ssts_into(&m, &m.l0_ssts, uk, ts, &pt, &mut best).await?; if let Some((hit_ts, _)) = best
                && ((m.sst_clips.is_empty() && m.applied_split_refs.is_empty()) || !deeper_level_can_beat(&m, 0, uk, hit_ts, ts))
            { return Ok(best); }
            self.probe_levels_into(&m, uk, ts, &pt, &mut best).await?; Ok(best)
        }
        async fn scan_limit(&self, s: &[u8], e: &[u8], ts: Lsn, lim: Option<usize>) -> KvVec {
            self.scan_limit_projected(s, e, ts, lim, None).await
        }
        async fn scan_limit_projected(
            &self,
            s: &[u8],
            e: &[u8],
            ts: Lsn,
            lim: Option<usize>,
            col_mask: Option<Arc<[bool]>>,
        ) -> KvVec {
            ret_if!(s >= e || lim == Some(0), Ok(vec![]));
            let snap = self.snap_read(ts, None)?;
            let opts = crate::sstable::ScanOpts { col_mask, ..Default::default() };
            let mut out = Vec::with_capacity(lim.unwrap_or(0).min(1024));
            self.visit_entries_snap_seek_opts(snap, (s, e, None, ts), &opts, |uk, v, _, _| {
                if let Ev::Put(b) = v {
                    out.push((B::copy_from_slice(uk), b.clone()));
                    ret_if!(lim.is_some_and(|l| out.len() >= l), Ok(VisitAction::Stop));
                }
                Ok(VisitAction::Continue)
            }).await?;
            Ok(out)
        }
        async fn open_with_cache(cfg: StorageConfig, store: Osc, active: Arc<MemTable>, mut m: Mf, vis: Lsn, shared_cache: Option<Tc>) -> R<Self> {
            let cache = match shared_cache {
                Some(c) => c,
                None => Tc::open_async_with_l2_cap(cfg.block_cache_bytes, cfg.local_disk_cache_dir.clone(), cfg.local_disk_cache_bytes).await,
            }; m.refresh_level_disjoint(); let core = Self {
                cfg, store, cache, state: RwLock::new(LsmState(active, VecDeque::new(), Arc::new(m))),
                atoms: [vis, 1, vis, 1, vis, 1, vis, 0, 0].map(AtomicU64::new),
                cat_shards: std::array::from_fn(|_| RwLock::new(HashMap::new())), lock_table: Arc::new(CellLockTable::new()),
                safe_ts_tx: watch::channel(0).0, scan_amp: ScanAmpCounters::default(),
                table_write_state: dashmap::DashMap::new(),
                copr_global_epoch: AtomicU64::new({
                    static NEXT_CORE_EPOCH: AtomicU64 = AtomicU64::new(1);
                    NEXT_CORE_EPOCH.fetch_add(1, RLX).wrapping_shl(32) | 1
                }),
                instance_id: {
                    static NEXT_CORE_INSTANCE_ID: AtomicU64 = AtomicU64::new(1);
                    NEXT_CORE_INSTANCE_ID.fetch_add(1, RLX)
                },
                stats_epoch: AtomicU64::new(1),
                scan_amp_waker: std::sync::OnceLock::new(),
            }; core.hydrate_locks_from_lsm(vis).await?;
            if let Some((_, Ev::Put(b))) = core.read_entry(crate::mvcc_lock::DIST_MAX_READ_TS_FLOOR_KEY, vis).await? && b.len() == 8
            {
                let floor = u64::from_be_bytes(b[..8].try_into().unwrap()); core.lock_table.observe_ts(floor);
                core.lock_table.set_persisted_read_ts_floor(floor);
            }
            Ok(core)
        }
        // BUG-V20-5 + STOR-P0-5: hydrate all Percolator locks from MemTable + SSTs and swap atomically.
        async fn load_locks_from_snap(&self, mems: &[Arc<MemTable>], m: &Arc<Mf>, vis: Lsn) -> R<Vec<(B, Arc<crate::mvcc_lock::MvccLock>)>> {
            let mut tables = m.mvcc_lock_tables.clone(); for mt in mems {
                let mut cur = mt.clone().cursor_range(&[NS_TENANT], &[NS_TENANT + 1]); while let Some((ik, _)) = cur.next_internal(None) {
                    when!(let Ok((uk, _)) = decode_mvcc_key(&ik), is_mvcc_lock_key(uk) => tables.insert(lock_table_id(uk)));
                }
            }
            ret_if!(tables.is_empty(), Ok(Vec::new())); check_gc_wm(m, vis, None)?; let mut entries = Vec::new(); for (tid, tbl) in tables {
                let pfx = encode_mvcc_lock_table_prefix(tid, tbl); let end = some_or!(prefix_end(&pfx) => continue);
                self.visit_entries_snap((mems.to_vec(), m.clone()), (&pfx, &end, None, vis), |uk, v| {
                    when!(let Ev::Put(val) = v, is_mvcc_lock_key(uk) => entries.push((B::copy_from_slice(uk), Arc::new(crate::mvcc_lock::MvccLock::decode(val)?))));
                    Ok(true)
                }).await?;
            }
            Ok(entries)
        }
        async fn hydrate_locks_from_lsm(&self, vis: Lsn) -> R<()> {
            let (mems, m) = { let st = self.state.read(); (std::iter::once(st.0.clone()).chain(st.1.iter().rev().cloned()).collect::<Vec<_>>(), st.2.clone()) };
            self.lock_table.replace_all(self.load_locks_from_snap(&mems, &m, vis).await?); Ok(())
        }
        async fn sample_range_boundaries(&self, s: &[u8], e: &[u8], max_samples: usize) -> Vec<B> {
            ret_if!(s >= e || max_samples == 0, Vec::new());
            let (mems, ssts) = {
                let g = self.state.read();
                let mems: Vec<_> = g.all_mems().filter(|m| !m.is_empty()).cloned().collect();
                let mut ssts = Vec::new();
                for sst in g.2.l0_ssts.iter().chain(g.2.levels.iter().flatten()) {
                    if sst.matches_range_cf(s, e) && sst.max_user_key.as_ref() >= s && sst.min_user_key.as_ref() < e {
                        ssts.push(sst.clone());
                    }
                }
                (mems, ssts)
            };
            let mut keys: Vec<B> = Vec::new();
            for sst in ssts.iter().take(64) {
                if sst.min_user_key.as_ref() >= s && sst.min_user_key.as_ref() < e {
                    keys.push(sst.min_user_key.clone());
                }
                if sst.max_user_key.as_ref() >= s && sst.max_user_key.as_ref() < e {
                    keys.push(sst.max_user_key.clone());
                }
                if let Ok(footer) = self.footer(sst).await {
                    let stride = (footer.index.len() / 16).max(1);
                    for ent in footer.index.iter().step_by(stride) {
                        if let Ok((uk, _)) = decode_mvcc_key(&ent.first_internal_key) && uk >= s && uk < e {
                            keys.push(B::copy_from_slice(uk));
                        }
                    }
                }
            }
            for mem in &mems {
                mem.sample_range_keys_into(s, e, max_samples, &mut keys);
            }
            keys.sort();
            keys.dedup();
            if keys.len() <= max_samples {
                return keys;
            }
            let n = keys.len();
            let mut out = Vec::with_capacity(max_samples);
            for i in 0..max_samples {
                let idx = (i * (n - 1)) / (max_samples - 1).max(1);
                out.push(keys[idx].clone());
            }
            out.dedup();
            out
        }
        fn collect_ssts(m: &Mf, s: &[u8], e: &[u8], after: Option<Lsn>, ts: Lsn) -> OverlapSsts {
            let has_c = !m.sst_clips.is_empty();
            let keep = |x: &&Sm| x.matches_range_cf(s, e) && sst_overlaps(x, s, e, false, ts) && after.is_none_or(|a| x.max_ts > a)
                && (!has_c || m.sst_clips.get(&x.id).is_none_or(|c| c.overlaps_range(s, e)));
            let l0: Vec<_> = m.l0_ssts.iter().filter(keep).cloned().collect(); let (mut gs, mut tot) = (Vec::with_capacity(m.levels.len()), l0.len());
            for (li, lvl) in m.levels.iter().enumerate() {
                let dis = m.level_is_disjoint(li); let mat: Vec<_> = level_slice(lvl, dis, s, e, false).iter().filter(keep).cloned().collect();
                let (n, gd) = (mat.len(), mat.len() > 1 && (dis || is_level_disjoint(&mat))); when!(n > 0 => tot += n; gs.push((mat, gd)));
            }
            (l0, gs, tot)
        }
        async fn read_points_batch(&self, keys: &[B], ts: Lsn) -> R<Vec<Option<B>>> {
            ret_if!(keys.is_empty(), Ok(vec![])); let (mut out, mut miss) = (vec![None; keys.len()], Vec::new()); let m = {
                let g = self.state.read(); check_gc_wm(&g.2, ts, None)?;
                let (has_ssts, has_split) = (g.has_ssts(), !g.2.sst_clips.is_empty() || !g.2.applied_split_refs.is_empty());
                for (i, uk) in keys.iter().enumerate() {
                    cont_if!(is_dropped(&g.2.dropped_tenants, uk, ts)); match g.get_mem(uk, ts) {
                        Some((hit_ts, val)) if has_split && has_ssts && any_sst_can_beat(&g.2, uk, hit_ts, ts) => { miss.push((i, Some((hit_ts, val)))); }
                        Some((_, Ev::Put(b))) => out[i] = Some(b), None if has_ssts => miss.push((i, None)), _ => {}
                    }
                }
                ret_if!(miss.is_empty(), Ok(out)); g.2.clone()
            };
            let (lo, hi) = min_max_keys(miss.iter().map(|&(i, _)| keys[i].as_ref())).unwrap();
            let l0_metas: Vec<Sm> = m.l0_ssts.iter().rev().filter(|s| sst_overlaps(s, lo, hi, true, ts)).cloned().collect();
            let l0_footers: Vec<Arc<SstFooterMeta>> = if l0_metas.len() <= 1 {
                let mut v = Vec::with_capacity(l0_metas.len());
                for sst in &l0_metas { v.push(self.footer(sst).await?); }
                v
            } else {
                let (st, ca, sm_sz) = (self.store.clone(), self.cache.clone(), self.cfg.sst_small_whole_read_bytes);
                futures::stream::iter(l0_metas.iter().cloned().map(move |sst| {
                    let (st, ca) = (st.clone(), ca.clone());
                    async move { SstReader::load_footer(&st, &ca, &sst, sm_sz).await }
                }))
                .buffered(16)
                .try_collect()
                .await?
            };
            let mut l0s = Vec::with_capacity(l0_metas.len());
            for (sst, f) in l0_metas.into_iter().zip(l0_footers) {
                let clip = m.sst_clips.get(&sst.id);
                l0s.push((sst.cf_filter(), sst.max_ts, f, clip));
            }
            // Wave 4.2: When >= 2 keys miss MemTable, load overlapping L1..Ln footers concurrently,
            // group missing data blocks by SST, coalesce adjacent blocks (gap <= 128 KiB, span <= 2 MiB)
            // into single S3 Range GETs, and warm L1/L2 concurrently (`concurrency = 16`) before
            // running the exact MVCC resolution pass.
            if miss.len() >= 2 {
                use crate::cache::BlockCacheKey as Bck;
                let mut cand_footers: Vec<Arc<SstFooterMeta>> = l0s.iter().map(|(_, _, f, _)| f.clone()).collect();
                let mut seen_ssts: std::collections::HashSet<u128> = cand_footers.iter().map(|f| f.sst_id_num).collect();
                let mut lvl_to_load: Vec<Sm> = Vec::new();
                for &(i, ref best) in &miss {
                    let uk = &keys[i];
                    let cf = crate::manifest::classify_cf(uk);
                    for (li, lvl) in m.levels.iter().enumerate() {
                        if let Some((hit_ts, _)) = *best && m.level_max_ts(li) <= hit_ts { continue; }
                        for sst in level_slice(lvl, m.level_is_disjoint(li), uk, uk, true) {
                            cont_if!(!sst.matches_cf(cf) || !sst_overlaps(sst, uk, uk, true, ts) || !clip_allows(&m, &sst.id, uk));
                            let sid = crate::cache::sst_id_key(&sst.id);
                            if seen_ssts.insert(sid) {
                                lvl_to_load.push(sst.clone());
                            }
                        }
                    }
                }
                if !lvl_to_load.is_empty() {
                    let (st, ca, sm_sz) = (self.store.clone(), self.cache.clone(), self.cfg.sst_small_whole_read_bytes);
                    let loaded: Vec<Arc<SstFooterMeta>> = futures::stream::iter(lvl_to_load.into_iter().map(move |sst| {
                        let (st, ca) = (st.clone(), ca.clone());
                        async move { SstReader::load_footer(&st, &ca, &sst, sm_sz).await }
                    }))
                    .buffer_unordered(16)
                    .try_collect()
                    .await?;
                    cand_footers.extend(loaded);
                }
                // Identify exact candidate block indices per SST after Bloom filter check.
                let mut missing_by_sst: std::collections::HashMap<u128, (Arc<SstFooterMeta>, Vec<usize>)> = std::collections::HashMap::new();
                let mut l2_jobs: Vec<(Bck, Arc<str>)> = Vec::new();
                let mut l2_seen: std::collections::HashSet<Bck> = std::collections::HashSet::new();
                for &(i, _) in &miss {
                    let uk = keys[i].as_ref();
                    let h = crate::bloom::double_hash(uk);
                    for f in &cand_footers {
                        if uk < f.bounds.min_user_key.as_ref()
                            || uk > f.bounds.max_user_key.as_ref()
                            || !f.bloom.may_contain_hashes(h)
                            || f.index.is_empty()
                        {
                            continue;
                        }
                        let idx = f
                            .index
                            .partition_point(|b| {
                                !simpledb_common::codec::cmp_internal_key_parts(
                                    &b.first_internal_key,
                                    uk,
                                    ts,
                                )
                                .is_gt()
                            })
                            .saturating_sub(1);
                        let bkey = Bck { sst_id: f.sst_id_num, offset: f.index[idx].offset };
                        if self.cache.has_l1_block(bkey) {
                            continue;
                        }
                        if self.cache.has_l2_block(bkey) {
                            if l2_seen.insert(bkey) {
                                l2_jobs.push((bkey, f.sst_id.clone()));
                            }
                        } else {
                            missing_by_sst
                                .entry(f.sst_id_num)
                                .or_insert_with(|| (f.clone(), Vec::new()))
                                .1
                                .push(idx);
                        }
                    }
                }
                // Warm L2-cached blocks into L1 concurrently.
                if !l2_jobs.is_empty() {
                    let cache = self.cache.clone();
                    let _: Vec<()> = futures::stream::iter(l2_jobs.into_iter().map(move |(bkey, sid)| {
                        let ca = cache.clone();
                        async move {
                            if let Some(dec) = ca.get_decoded_l2(bkey, &sid).await {
                                ca.put_decoded(bkey, &sid, dec, None);
                            }
                        }
                    }))
                    .buffer_unordered(16)
                    .collect()
                    .await;
                }
                // Coalesce cold S3 blocks per SST (gap <= 128 KiB, total span <= 2 MiB) and fetch concurrently!
                if !missing_by_sst.is_empty() {
                    const MAX_GAP: u64 = 128 << 10;
                    const MAX_SPAN: u64 = 2 << 20;
                    struct CoalescedSpan {
                        footer: Arc<SstFooterMeta>,
                        start_off: u64,
                        end_off: u64,
                        blk_indices: Vec<usize>,
                    }
                    let mut spans: Vec<CoalescedSpan> = Vec::new();
                    for (_, (footer, mut idxs)) in missing_by_sst {
                        idxs.sort_unstable();
                        idxs.dedup();
                        let mut i = 0;
                        while i < idxs.len() {
                            let first = &footer.index[idxs[i]];
                            bail_if!(
                                (first.len as usize) < crate::sstable::MIN_ENCODED_BLOCK_BYTES
                                    || (first.len as usize) > crate::sstable::MAX_ENCODED_BLOCK_BYTES,
                                cor("sst block len out of bounds")
                            );
                            let span_start = first.offset;
                            let mut span_end = first
                                .offset
                                .checked_add(first.len as u64)
                                .ok_or_else(|| cor("sst block range overflow"))?;
                            let mut group = vec![idxs[i]];
                            i += 1;
                            while i < idxs.len() {
                                let next = &footer.index[idxs[i]];
                                bail_if!(
                                    (next.len as usize) < crate::sstable::MIN_ENCODED_BLOCK_BYTES
                                        || (next.len as usize) > crate::sstable::MAX_ENCODED_BLOCK_BYTES,
                                    cor("sst block len out of bounds")
                                );
                                let next_end = next
                                    .offset
                                    .checked_add(next.len as u64)
                                    .ok_or_else(|| cor("sst block range overflow"))?;
                                if next.offset <= span_end.saturating_add(MAX_GAP)
                                    && next_end.saturating_sub(span_start) <= MAX_SPAN
                                {
                                    span_end = span_end.max(next_end);
                                    group.push(idxs[i]);
                                    i += 1;
                                } else {
                                    break;
                                }
                            }
                            spans.push(CoalescedSpan {
                                footer: footer.clone(),
                                start_off: span_start,
                                end_off: span_end,
                                blk_indices: group,
                            });
                        }
                    }
                    let store = self.store.clone();
                    let cache = self.cache.clone();
                    let _: Vec<()> = futures::stream::iter(spans.into_iter().map(move |sp| {
                        let (st, ca) = (store.clone(), cache.clone());
                        async move {
                            let raw_span = st.get_range(&sp.footer.sst_path, sp.start_off, sp.end_off).await?;
                            let dec_jobs: Vec<(u64, B)> = sp
                                .blk_indices
                                .iter()
                                .map(|&bi| {
                                    let b = &sp.footer.index[bi];
                                    let rel_s = usize::try_from(
                                        b.offset
                                            .checked_sub(sp.start_off)
                                            .ok_or_else(|| cor("coalesced SST span offset underflow"))?,
                                    )
                                    .map_err(|_| cor("coalesced SST span offset overflow"))?;
                                    let rel_e = rel_s
                                        .checked_add(b.len as usize)
                                        .ok_or_else(|| cor("coalesced SST span length overflow"))?;
                                    if rel_e > raw_span.len() {
                                        return Err(cor("coalesced SST span shorter than indexed block"));
                                    }
                                    Ok((b.offset, raw_span.slice(rel_s..rel_e)))
                                })
                                .collect::<R<_>>()?;
                            let decoded = blocking("multi_get decode", move || -> R<Vec<_>> {
                                let mut out = Vec::with_capacity(dec_jobs.len());
                                for (off, raw) in dec_jobs {
                                    let dec = crate::sstable::decode_data_block(&raw)?;
                                    out.push((off, Arc::new(dec), raw));
                                }
                                Ok(out)
                            })
                            .await??;
                            for (off, dec, raw) in decoded {
                                ca.put_decoded(
                                    Bck { sst_id: sp.footer.sst_id_num, offset: off },
                                    &sp.footer.sst_id,
                                    dec,
                                    Some(raw),
                                );
                            }
                            Ok::<(), E>(())
                        }
                    }))
                    .buffer_unordered(16)
                    .try_collect()
                    .await?;
                }
            }
            let no_split = m.sst_clips.is_empty() && m.applied_split_refs.is_empty(); for (i, mut best) in miss {
                let (uk, pt) = (&keys[i], Pt::new(&keys[i], ts)); let cf = crate::manifest::classify_cf(uk); for (scf, mts, f, clip) in &l0s {
                    cont_if!(scf.is_some_and(|c| c != cf) || best.as_ref().is_some_and(|(t, _)| *t >= *mts) || clip.is_some_and(|c| !c.allows_key(uk)));
                    self.probe_one(f, &pt, &mut best).await?;
                }
                if best.is_none() || (!no_split && deeper_level_can_beat(&m, 0, uk, best.as_ref().unwrap().0, ts)) {
                    self.probe_levels_into(&m, uk, ts, &pt, &mut best).await?;
                }
                when!(let Some((_, Ev::Put(b))) = best => out[i] = Some(b));
            }
            Ok(out)
        }
    }
    #[allow(clippy::too_many_arguments)]
    async fn open_range_sources<T>(
        &self, mems: Vec<Arc<MemTable>>, m: &Mf, (mut eager, groups): (Vec<Sm>, Vec<(Vec<Sm>, bool)>),
        (s, e, rev): (&[u8], &[u8], bool), mut mk_mem: impl FnMut(Arc<MemTable>) -> T,
        mut mk_cat: impl FnMut(Vec<Sm>, usize) -> T, mut mk_sst: impl FnMut(SstReader, &[u8], &[u8]) -> T,
    ) -> R<Vec<T>> {
        let sm = self.cfg.sst_small_whole_read_bytes; let mut srcs: Vec<_> = mems.into_iter().filter(|mt| !mt.is_empty()).map(&mut mk_mem).collect();
        let write_pfx_hash = (!rev).then(|| {
            if s.len() < 24 || s[0] != NS_TENANT || s[9] != simpledb_common::codec::TENANT_NS_DATA || s[14] != simpledb_common::DATA_TAG_MVCC_WRITE {
                return None;
            }
            let rem = simpledb_common::codec::skip_bytes_ascending(&s[15..]).ok()?;
            let pfx = match rem.len() { 0 => s, 8 => &s[..s.len() - 8], _ => return None };
            let end = simpledb_common::codec::prefix_end(pfx)?;
            (e <= end.as_ref()).then(|| crate::bloom::double_hash(pfx))
        }).flatten();
        for (mut mat, dis) in groups {
            when!(rev => mat.reverse());
            // BUG-29b + BUG-V20-4d: reverse Concat requires strict raw disjointness & no clips.
            let rdis = mat.len() > 1 && mat.windows(2).all(|w| w[0].min_user_key > w[1].max_user_key);
            // For single-key CF_WRITE prefix lookups, open eagerly so prefix Bloom filters reject non-matching SSTs with 0 block reads.
            pick!(write_pfx_hash.is_none() && m.sst_clips.is_empty() && pick!(rev => rdis; dis) => srcs.push(mk_cat(mat, sm)); eager.extend(mat));
        }
        let ids: Vec<_> = pick!(m.sst_clips.is_empty() => vec![]; eager.iter().map(|x| x.id.clone()).collect());
        let readers = open_sst_readers(&self.store, &self.cache, sm, eager).await?; for (i, r) in readers.into_iter().enumerate() {
            if let Some(h) = write_pfx_hash && !r.may_contain_write_prefix(h) { continue; }
            if let Some(clip) = ids.get(i).and_then(|id| m.sst_clips.get(id)) {
                let mut it = clip.clip_subranges(s, e).into_iter().flatten().peekable(); let mut ropt = Some(r);
                while let Some((es, ee)) = it.next() {
                    let cur = pick!(it.peek().is_some() => ropt.as_ref().unwrap().clone() ; ropt.take().unwrap()); srcs.push(mk_sst(cur, &es, &ee));
                }
            } else if s < e { srcs.push(mk_sst(r, s, e)); }
        }
        Ok(srcs)
    }
    def_fns! {
        async fn visit_entries(&self, rng: (&[u8], &[u8], Option<Lsn>, Lsn), mut on: impl FnMut(&[u8], &Ev) -> R<bool>) -> R<()> {
            self.visit_entries_lsn(rng, |uk, v, _| on(uk, v)).await
        }
        async fn visit_entries_lsn(&self, rng: (&[u8], &[u8], Option<Lsn>, Lsn), on: impl FnMut(&[u8], &Ev, Lsn) -> R<bool>) -> R<()> {
            ret_if!(rng.0 >= rng.1 || rng.2.is_some_and(|a| a >= rng.3), Ok(())); let snap = self.snap_read(rng.3, rng.2)?;
            self.visit_entries_snap_lsn(snap, rng, on).await
        }
        async fn visit_entries_snap(&self, snap: ReadSnap, rng: (&[u8], &[u8], Option<Lsn>, Lsn), mut on: impl FnMut(&[u8], &Ev) -> R<bool>) -> R<()> {
            self.visit_entries_snap_lsn(snap, rng, |uk, v, _| on(uk, v)).await
        }
        async fn visit_entries_snap_lsn(&self, snap: ReadSnap, rng: (&[u8], &[u8], Option<Lsn>, Lsn), mut on: impl FnMut(&[u8], &Ev, Lsn) -> R<bool>) -> R<()> {
            self.visit_entries_snap_seek(snap, rng, |uk, v, kts, _| {
                Ok(if on(uk, v, kts)? { VisitAction::Continue } else { VisitAction::Stop })
            }).await
        }
        async fn visit_entries_snap_seek(
            &self, snap: ReadSnap, rng: (&[u8], &[u8], Option<Lsn>, Lsn),
            on: impl FnMut(&[u8], &Ev, Lsn, &mut Vec<u8>) -> R<VisitAction>,
        ) -> R<()> {
            self.visit_entries_snap_seek_opts(snap, rng, &crate::sstable::ScanOpts::default(), on).await
        }
        async fn visit_entries_snap_seek_opts(
            &self, (mems, m): ReadSnap, (s, e, after, ts): (&[u8], &[u8], Option<Lsn>, Lsn),
            opts: &crate::sstable::ScanOpts,
            mut on: impl FnMut(&[u8], &Ev, Lsn, &mut Vec<u8>) -> R<VisitAction>,
        ) -> R<()> {
            ret_if!(s >= e || after.is_some_and(|a| a >= ts), Ok(())); let (eager, groups, total) = Self::collect_ssts(&m, s, e, after, ts);
            let skip = |uk: &[u8], t: Lsn| after.is_some_and(|x| t <= x) || is_dropped(&m.dropped_tenants, uk, ts);
            self.scan_amp.range_scans.fetch_add(1, RLX);
            if mems.len() == 1 && total == 0 {
                let (vis_k, jumps) = mems[0].visit_visible_filtered_seek(s, e, ts, skip, |r, l, kts, v, sb| on(&r[..l], v, kts, sb))?;
                if vis_k > 0 { self.scan_amp.internal_keys.fetch_add(vis_k, RLX); }
                if jumps > 0 { self.scan_amp.seek_jumps.fetch_add(jumps, RLX); }
                return Ok(());
            }
            // Stage 4 MVCC ZoneMap safety: ONLY allow block skipping on the bottom-most non-overlapping
            // SST(s) when no split history exists (`sst_clips` and `applied_split_refs` both empty),
            // guaranteeing no upper-level update can ever be skipped to unmask an older stale version.
            let bottom_ids: std::collections::HashSet<String> =
                if opts.zone_preds.is_some() && m.sst_clips.is_empty() && m.applied_split_refs.is_empty() {
                if let Some((last_lvl, dis)) = groups.last() {
                    if last_lvl.len() == 1 || *dis {
                        last_lvl.iter().map(|x| x.id.clone()).collect()
                    } else {
                        std::collections::HashSet::new()
                    }
                } else if eager.len() == 1 {
                    std::iter::once(eager[0].id.clone()).collect()
                } else {
                    std::collections::HashSet::new()
                }
            } else {
                std::collections::HashSet::new()
            };
            let bypass = opts.bypass_cache;
            let col_mask = opts.col_mask.clone();
            let (st, ca) = (&self.store, &self.cache); let mut srcs = self.open_range_sources(mems, &m, (eager, groups), (s, e, false),
                |mt| MergeSource::Mem(mt.cursor_range(s, e)),
                |mat, sm| {
                    let allow_zm = !bottom_ids.is_empty() && mat.iter().all(|x| bottom_ids.contains(&x.id));
                    let (zp, zc) = if allow_zm { (opts.zone_preds.clone(), opts.zonemap_blocks_skipped.clone()) } else { (None, None) };
                    MergeSource::Sst(Box::new(SstCursor::concat_opts(st.clone(), ca.clone(), sm, mat, Some((s, e)), bypass, zp, zc).with_col_mask(col_mask.clone())))
                },
                |r, a, b| {
                    let allow_zm = !bottom_ids.is_empty() && bottom_ids.contains(r.sst_id());
                    let (zp, zc) = if allow_zm { (opts.zone_preds.clone(), opts.zonemap_blocks_skipped.clone()) } else { (None, None) };
                    MergeSource::Sst(Box::new(r.into_cursor_range_opts(a, b, bypass, zp, zc).with_col_mask(col_mask.clone())))
                }).await?;
            let mut i = 0; while i < srcs.len() { pick!(srcs[i].seek_next_visible(ts, None, false).await? => i += 1 ; _ = srcs.swap_remove(i)); }
            // Hot-path acceleration: when scanning a single SST source with no dropped tenants or
            // `after` LSN filter (the 95% case in compacted OLAP tables), run the tight block-slice loop
            // directly instead of multi-way merge + double `decode_mvcc_key` per entry!
            if srcs.len() == 1 && after.is_none() && m.dropped_tenants.is_empty() && matches!(srcs[0], MergeSource::Sst(_)) {
                let MergeSource::Sst(mut cur) = srcs.pop().unwrap() else { unreachable!() };
                let (vk, sj, bs) = cur.visit_single_visible_seek(ts, e, on).await?;
                if vk > 0 { self.scan_amp.internal_keys.fetch_add(vk, RLX); }
                if sj > 0 { self.scan_amp.seek_jumps.fetch_add(sj, RLX); }
                if bs > 0 { self.scan_amp.seek_blocks_skipped.fetch_add(bs, RLX); }
                return Ok(());
            }
            let (mut last, mut has, mut seek_buf) = (Vec::with_capacity(64), false, Vec::with_capacity(64));
            let (mut vis_keys, mut seek_jumps, mut blocks_skipped) = (0u64, 0u64, 0u64);
            // Use an in-place zero-alloc index binary min-heap when merging >4 sources
            // (O(log K) per key instead of O(K) linear scan across L0+L1 SSTs).
            let mut heap: Vec<usize> = Vec::new();
            let sift_down = |h: &mut [usize], srcs: &[MergeSource], mut i: usize| {
                let n = h.len();
                loop {
                    let l = 2 * i + 1;
                    if l >= n { break; }
                    let r = l + 1;
                    let mut best = l;
                    if r < n && simpledb_common::codec::cmp_internal_key(srcs[h[r]].peek().unwrap().0, srcs[h[l]].peek().unwrap().0).is_lt() {
                        best = r;
                    }
                    if simpledb_common::codec::cmp_internal_key(srcs[h[best]].peek().unwrap().0, srcs[h[i]].peek().unwrap().0).is_lt() {
                        h.swap(i, best);
                        i = best;
                    } else {
                        break;
                    }
                }
            };
            let rebuild_heap = |h: &mut Vec<usize>, srcs: &[MergeSource]| {
                h.clear();
                if srcs.len() > 4 {
                    h.extend(0..srcs.len());
                    for i in (0..h.len() / 2).rev() {
                        sift_down(h, srcs, i);
                    }
                }
            };
            rebuild_heap(&mut heap, &srcs);
            let res: R<()> = async {
                while !srcs.is_empty() {
                    let idx = if !heap.is_empty() {
                        heap[0]
                    } else {
                        let mut best_i = 0;
                        if srcs.len() > 1 {
                            let mut best = srcs[0].peek().unwrap().0;
                            for (j, src) in srcs.iter().enumerate().skip(1) {
                                let k = src.peek().unwrap().0;
                                when!(simpledb_common::codec::cmp_internal_key(k, best).is_lt() => (best_i, best) = (j, k));
                            }
                        }
                        best_i
                    };
                    let mut act = VisitAction::Continue;
                    if let Some((ik, val)) = srcs[idx].peek() {
                        vis_keys += 1;
                        let (uk, kts) = decode_mvcc_key(ik)?; if !has || uk != last.as_slice() {
                            last.clear(); last.extend_from_slice(uk); has = true;
                            if !skip(&last, kts) {
                                act = on(&last, val, kts, &mut seek_buf)?;
                                if act == VisitAction::Stop { return Ok(()); }
                            }
                        }
                    }
                    if act == VisitAction::SeekTo && !seek_buf.is_empty() && seek_buf.as_slice() > last.as_slice() {
                        seek_jumps += 1;
                        if seek_buf.as_slice() >= e { return Ok(()); }
                        let mut si = 0usize;
                        while si < srcs.len() {
                            let needs_seek = srcs[si].peek().is_none_or(|(ik, _)| {
                                decode_mvcc_key(ik).is_ok_and(|(uk, _)| uk < seek_buf.as_slice())
                            });
                            if needs_seek {
                                let (alive, bskip) = srcs[si].seek_ge(&seek_buf, ts).await?;
                                blocks_skipped += bskip;
                                if !alive { srcs.swap_remove(si); continue; }
                            }
                            si += 1;
                        }
                        rebuild_heap(&mut heap, &srcs);
                        continue;
                    }
                    let alive = match srcs[idx].try_advance_in_mem(ts, Some(&last)) { Some(r) => r?, None => srcs[idx].seek_next_visible(ts, Some(&last), false).await? };
                    if !alive {
                        let swapped = srcs.len() - 1;
                        srcs.swap_remove(idx);
                        if !heap.is_empty() {
                            if srcs.len() <= 4 {
                                heap.clear();
                            } else {
                                // Remove root (which held `idx`) and remap `swapped -> idx` if swapped != idx.
                                heap.swap_remove(0);
                                if swapped != idx
                                    && let Some(slot) = heap.iter_mut().find(|s| **s == swapped)
                                {
                                    *slot = idx;
                                }
                                if !heap.is_empty() {
                                    sift_down(&mut heap, &srcs, 0);
                                }
                            }
                        }
                    } else if !heap.is_empty() {
                        sift_down(&mut heap, &srcs, 0);
                    }
                }
                Ok(())
            }.await;
            if vis_keys > 0 { self.scan_amp.internal_keys.fetch_add(vis_keys, RLX); }
            if seek_jumps > 0 { self.scan_amp.seek_jumps.fetch_add(seek_jumps, RLX); }
            if blocks_skipped > 0 { self.scan_amp.seek_blocks_skipped.fetch_add(blocks_skipped, RLX); }
            res
        }
        async fn scan_rev(&self, s: &[u8], e: &[u8], ts: Lsn, lim: Option<usize>) -> KvVec {
            self.scan_rev_projected(s, e, ts, lim, None).await
        }
        async fn scan_rev_projected(
            &self,
            s: &[u8],
            e: &[u8],
            ts: Lsn,
            lim: Option<usize>,
            col_mask: Option<Arc<[bool]>>,
        ) -> KvVec {
            ret_if!(s >= e || lim == Some(0), Ok(vec![])); let (mems, m) = self.snap_read(ts, None)?;
            let (eager, groups, _) = Self::collect_ssts(&m, s, e, None, ts); let (st, ca) = (&self.store, &self.cache);
            let mut srcs = self.open_range_sources(mems, &m, (eager, groups), (s, e, true),
                |mt| RevSource::Mem(mt.cursor_range_rev(s, e, ts)),
                |mat, sm| RevSource::Sst(Box::new(SstRevCursor::concat(st.clone(), ca.clone(), sm, mat, s, e, ts).with_col_mask(col_mask.clone()))),
                |r, a, b| RevSource::Sst(Box::new(r.into_cursor_range_rev(a, b, ts).with_col_mask(col_mask.clone())))).await?;
            let (mut heap, mut pvals) = (BinaryHeap::with_capacity(srcs.len()), vec![None; srcs.len()]); for (i, src) in srcs.iter_mut().enumerate() {
                when!(let Some((uk, kts, v)) = src.prev(None).await? => pvals[i] = Some(v); heap.push((uk, kts, i)));
            }
            let (mut out, mut emitted) = (Vec::with_capacity(lim.unwrap_or(0).min(1024)), None::<B>); while let Some((uk, _, i)) = heap.pop() {
                let (val, dup) = (pvals[i].take().unwrap(), emitted.as_ref() == Some(&uk));
                when!(let Some((nk, nts, nv)) = srcs[i].prev(Some(&uk)).await? => pvals[i] = Some(nv); heap.push((nk, nts, i))); cont_if!(dup);
                emitted = Some(uk.clone()); if !is_dropped(&m.dropped_tenants, &uk, ts) && let Ev::Put(b) = val {
                    out.push((uk, b)); brk_if!(lim.is_some_and(|l| out.len() >= l));
                }
            }
            Ok(out)
        }
    }
}
def_fns! {
    async fn collect_contig_wal_refs(meta: &dyn Mcb, after: u64, max_ep: Option<Epoch>, allow_gap: bool) -> R<(Vec<Wref>, bool)> {
        let refs = meta.list_wal_refs_after(after).await?;
        let (mut exp, mut out, mut gap) = (after.checked_add(1).ok_or_else(|| cor("u64 sequence overflow"))?, Vec::with_capacity(refs.len()), false);
        for w in refs {
            bail_if!(max_ep.is_some_and(|ep| w.writer_epoch > ep), E::WriterFenced); cont_if!(w.wal_seq <= after);
            if w.wal_seq != exp { bail_if!(!allow_gap, cor(format!("WAL gap: expected {exp}, found {}", w.wal_seq))); gap = true; break; }
            exp = exp.checked_add(1).ok_or_else(|| cor("u64 sequence overflow"))?; out.push(w);
        }
        Ok((out, gap))
    }
    async fn commit_or_read_wal(st: &Osc, meta: &dyn Mcb, fenced: &AtomicBool, ep: Epoch, seg: &WalSegment) -> R<Option<WalSegment>> {
        match meta.commit_wal_segment(&wal_ref_for(meta, seg), seg.encode()?, ep).await {
            Ok(()) => Ok(None), Err(Cpe::AlreadyExists) => {
                if let Some(ex) = meta.get_wal_ref(seg.wal_seq).await? && ex.writer_epoch <= ep {
                    let raw = read_wal(st, &ex.object_path).await?.ok_or_else(|| cor(format!("missing WAL object: {}", ex.object_path)))?;
                    let ex_seg = WalSegment::decode(&raw)?; ret_if!(ex_seg.writer_epoch <= ep, Ok(Some(ex_seg)));
                }
                fenced.store(true, REL); Err(E::WriterFenced)
            }
            Err(Cpe::Other(e)) => Err(e),
        }
    }
    fn ordered_wal_reads<'a>(st: &'a Osc, refs: &'a [Wref]) -> impl futures::Stream<Item = R<(&'a Wref, Option<B>)>> + 'a {
        futures::stream::iter(refs.iter().map(move |w| async move { Ok((w, read_wal(st, &w.object_path).await?)) })).buffered(8)
    }
    async fn replay_wals_after(
    st: &Osc, meta: &dyn Mcb, active: &MemTable, (after, max_ep, max_mid, allow_gap): (u64, Option<Epoch>, Option<u64>, bool),
) -> R<ReplayOut> {
    let (contig, mut gap) = collect_contig_wal_refs(meta, after, max_ep, allow_gap).await?;
    let mut fetched = ordered_wal_reads(st, &contig);
    let (mut mseq, mut mts, mut min_ms, mut max_ms, mut drops, mut tbls) = (after, 0, u64::MAX, 0u64, vec![], Vec::<(Tid, u32, u64)>::new()); while let Some(res) = fetched.next().await {
        let (w, raw_opt) = res?;
        let raw = some_or!(raw_opt => { bail_if!(!allow_gap, cor(format!("missing WAL object: {}", w.object_path))); gap = true; break; });
        let seg = decode_checked_wal(&raw, w.wal_seq, w.content_digest)?; bail_if!(max_ep.is_some_and(|ep| seg.writer_epoch > ep), E::WriterFenced);
        when!(max_mid.is_some_and(|mid| seg.required_manifest_id > mid) => gap = true; break);
        let (_, _, seg_tbls, _) = apply_wal_ops(active, &seg);
        for (tid, tbl, cts) in seg_tbls {
            if let Some(e) = tbls.iter_mut().find(|(t, b, _)| *t == tid && *b == tbl) { e.2 = e.2.max(cts); }
            else { tbls.push((tid, tbl, cts)); }
        }
        drops.extend_from_slice(&seg.dropped_tenants);
        (mseq, mts, max_ms) = (mseq.max(w.wal_seq), mts.max(seg.max_ts), max_ms.max(seg.commit_unix_ms));
        when!(seg.commit_unix_ms > 0 => min_ms = min_ms.min(seg.commit_unix_ms));
    }
    Ok((mseq, mts, pick!(min_ms == u64::MAX => 0 ; min_ms), max_ms, gap, drops, tbls))
    }
}
impl PrimaryInner {
    def_fns! {
        pub(super) fn fence_and_notify(&self) { self.fence_once("commit_worker", None); }
        fn p(&self, i: usize) -> u64 { self.atoms[i].load(ACQ) }
        fn check_unfenced(&self) -> R<()> { bail_if!(self.fenced.load(ACQ) || self.lease_expired(), E::WriterFenced); Ok(()) }
        fn check_writable(&self) -> R<()> { bail_if!(self.check_unfenced().is_err() || self.shutdown.load(ACQ), E::WriterFenced); Ok(()) }
        fn compaction_cancelled(&self) -> bool { self.shutdown.load(ACQ) || self.check_unfenced().is_err() }
        fn install_manifest(&self, u: Mf) -> u64 {
            let mut g = self.core.state.write();
            let struct_changed = g.2.sst_clips != u.sst_clips || g.2.dropped_tenants != u.dropped_tenants;
            let mid = install_manifest_locked(&mut g, u);
            drop(g);
            if struct_changed { self.core.bump_copr_epoch(); }
            mid
        }
        /// R2: Determine whether background L0->L1 compaction should trigger based on:
        /// 1. CF_LOCK fast purge (`lock_l0 >= 2`),
        /// 2. Configured L0 file-count threshold (`data_l0 >= l0_compaction_trigger`),
        /// 3. Overlapping L0 version-density byte threshold (`data_l0 >= 2`, overlapping ranges,
        ///    total L0 bytes >= max(256 KiB, memtable_size_bytes / 2)), preventing multi-version
        ///    stalls right below `l0_compaction_trigger`, or
        /// 4. Observed MVCC scan amplification (`data_l0 >= 1` overlapping L0/L1 and live
        ///    `mvcc_versions_skipped` delta >= 2x `visible_rows` delta with >= 500 rows).
        fn should_trigger_l0_compaction(&self, m: &Mf, consume_scan_amp: bool) -> bool {
            let lock_l0 = m.l0_ssts.iter().filter(|s| s.cf_filter() == Some(crate::manifest::ColumnFamily::Lock)).count();
            if lock_l0 >= 2 { return true; }
            let data_l0: Vec<&Sm> = m.l0_ssts.iter().filter(|s| s.cf_filter() != Some(crate::manifest::ColumnFamily::Lock)).collect();
            if data_l0.len() >= self.core.cfg.l0_compaction_trigger { return true; }
            if data_l0.is_empty() { return false; }
            let overlaps = |a: &Sm, b: &Sm| a.max_user_key.as_ref() >= b.min_user_key.as_ref() && b.max_user_key.as_ref() >= a.min_user_key.as_ref();
            let l1 = m.levels.first().map(Vec::as_slice).unwrap_or(&[]);
            let has_overlap = data_l0.iter().enumerate().any(|(i, a)| {
                data_l0[i + 1..].iter().any(|b| overlaps(a, b)) || l1.iter().any(|b| overlaps(a, b))
            });
            if !has_overlap { return false; }
            let data_l0_bytes: u64 = data_l0.iter().map(|s| s.file_size).sum();
            let density_bytes = (self.core.cfg.memtable_size_bytes as u64 / 2).max(256 << 10);
            if data_l0.len() >= 2 && data_l0_bytes >= density_bytes {
                return true;
            }
            let snap = self.core.scan_amp_snapshot();
            let mut prev = self.last_compact_scan_amp.lock();
            let d_skip = snap.mvcc_versions_skipped.saturating_sub(prev.0);
            let d_vis = snap.visible_rows_emitted.saturating_sub(prev.1);
            if d_vis >= 500 && d_skip >= d_vis.saturating_mul(2) {
                if consume_scan_amp { *prev = (snap.mvcc_versions_skipped, snap.visible_rows_emitted); }
                return true;
            }
            false
        }
        fn should_freeze_active_for_scan_amp(&self) -> bool {
            let (active_sz, has_ssts) = {
                let g = self.core.state.read();
                (g.0.approx_size(), g.has_ssts())
            };
            if !has_ssts || active_sz < (self.core.cfg.memtable_size_bytes / 2).max(256 << 10) {
                return false;
            }
            let snap = self.core.scan_amp_snapshot();
            let prev = self.last_compact_scan_amp.lock();
            let d_skip = snap.mvcc_versions_skipped.saturating_sub(prev.0);
            let d_vis = snap.visible_rows_emitted.saturating_sub(prev.1);
            d_vis >= 500 && d_skip >= d_vis.saturating_mul(2)
        }
        fn emit_manifest_event(&self, mid: u64) { self.emit_repl(0, self.core.get_a(A_VIS), mid, None); }
        async fn update_manifest(&self, emit: bool, f: impl FnMut(&mut Mf) + Send) -> R<()> {
            let mid = self.install_manifest(self.manifest_coord.update(f).await?); when!(emit => self.emit_manifest_event(mid)); Ok(())
        }
        // BUG-90: capture durable watermarks WHILE holding apply_lock.
        fn freeze_active(&self) -> (u64, Lsn, u64) {
            let _al = self.apply_lock.lock(); let mut g = self.core.state.write();
            when!(!g.0.is_empty() => g.freeze_active(&self.core.cfg)); (self.p(P_DUR_WAL), self.p(P_DUR_LSN), self.p(P_DUR_MS))
        }
        fn freeze_active_for_memory_pressure(&self) -> bool {
            let Some(ref b) = self.mem_budget else { return false; };
            if !b.memtable_pressure() { return false; }
            let over = b.memtable_over_budget();
            let _al = self.apply_lock.lock();
            let mut g = self.core.state.write();
            // Phase F3: Enforce a minimum active-memtable floor when immutables are already
            // draining so memory pressure never shatters tiny active memtables into 1-row L0 SSTs.
            let sz = g.0.approx_size();
            let should_freeze = !g.0.is_empty()
                && ((over && (sz >= (16 << 10) || g.1.is_empty())) || sz >= (64 << 10));
            if should_freeze {
                g.freeze_active(&self.core.cfg);
                true
            } else {
                false
            }
        }
        fn advance_durable(&self, wal_seq: u64, lsn: Lsn, cms: u64) {
            self.atoms[P_DUR_WAL].fetch_max(wal_seq, AR); self.atoms[P_DUR_LSN].fetch_max(lsn, AR);
            self.atoms[P_READ_LSN].fetch_max(lsn, REL); self.atoms[P_DUR_MS].fetch_max(cms, AR); self.durable_notify.notify_waiters();
        }
        /// W1: Dynamically adjust background compaction I/O bandwidth with hysteresis based on
        /// live WAL quorum-confirm EWMA and oldest pending commit age (floor 25%).
        pub(super) fn update_io_pressure(&self) {
            let ewma_us = self.commit_queue.quorum_confirm_ewma_us();
            let oldest_us = self.commit_queue.oldest_pending_us();
            let cur = self.io_limiter.pressure_pct();
            let next = if ewma_us >= 20_000 || oldest_us >= 35_000 {
                25
            } else if ewma_us >= 12_000 || oldest_us >= 20_000 {
                cur.min(50)
            } else if ewma_us <= 6_000 && oldest_us <= 10_000 {
                cur.saturating_add(25).min(100)
            } else {
                cur
            };
            if next != cur {
                self.io_limiter.set_pressure_pct(next);
            }
        }
        fn record_commit_stats(&self, tc: bool, tcat: &[Tid], ts: Lsn, has_sync: bool, txns: u64) {
            when!(has_sync => _ = self.atoms[P_SYNC_ELR].fetch_max(ts, REL)); self.core.bump_meta_epochs(tc, tcat, false, ts);
            self.core.atoms[A_VIS].store(ts, REL);
            self.atoms[P_BATCHES].fetch_add(1, RLX); self.atoms[P_TXNS].fetch_add(txns, RLX);
        }
        fn emit_repl(&self, wal_seq: u64, commit_lsn: Lsn, manifest_id: u64, inline: Option<B>) {
            when!(self.repl_tx.receiver_count() > 0 =>
                _ = self.repl_tx.send(ReplicationEvent { wal_seq, commit_lsn, manifest_id, writer_epoch: self.writer_epoch, inline_wal_bytes: inline }));
        }
        fn publish_durable_wal(&self, wal_seq: u64, lsn: Lsn, cms: u64, mid: u64, enc: B) {
            self.advance_durable(wal_seq, lsn, cms); self.wal_ring.push(wal_seq, enc.clone());
            self.emit_repl(wal_seq, lsn, mid, (enc.len() <= INLINE_SSE_WAL_MAX_BYTES).then_some(enc));
        }
        async fn run_gc(&self, wal_gc: WalGc) -> R<usize> {
            let on_m = |u: Mf| self.emit_manifest_event(self.install_manifest(u));
            let tracker = self.sst_refs.read().as_ref().map(|(_, t)| t.clone()); crate::compaction::run_gc_cycle_with_refs(
                &self.core.store, &self.manifest_coord, self.core.cfg.gc_grace_period_secs, crate::compaction::ORPHAN_SST_GRACE_SECS,
                tracker.as_ref(), &on_m, wal_gc,
            ).await
        }
        async fn wait_atomic_ge(&self, idx: usize, req: u64, allow_shutdown: bool) -> R<()> {
            ret_if!(self.p(idx) >= req, Ok(())); loop {
                let fut = self.durable_notify.notified(); tokio::pin!(fut); fut.as_mut().enable(); ret_if!(self.p(idx) >= req, Ok(()));
                if allow_shutdown { self.check_unfenced()?; } else { self.check_writable()?; }
                if self.lease_fence.get().is_some() { let _ = tokio::time::timeout(ms(250), fut).await; } else { fut.await; }
            }
        }
        async fn wait_wal_timeout(&self, seq: u64, dur: Duration) -> bool {
            tokio::time::timeout(dur, self.wait_atomic_ge(P_DUR_WAL, seq, false)).await.is_ok_and(|r| r.is_ok())
        }
        fn track_mem_delta(&self, delta: u64) {
            if delta == 0 { return; }
            if let Some(ref b) = self.mem_budget {
                self.tracked_mem_bytes.fetch_add(delta, AR);
                b.add_memtable_bytes(delta);
            }
        }
        fn release_tracked_mem(&self, bytes: u64) {
            if bytes == 0 { return; }
            if let Some(ref b) = self.mem_budget {
                let mut rel = 0u64;
                let _ = self.tracked_mem_bytes.try_update(AR, RLX, |cur| {
                    rel = cur.min(bytes);
                    Some(cur - rel)
                });
                if rel > 0 { b.release_memtable(rel); }
            }
        }
        async fn admit_write(&self, tid: Tid, approx: usize) -> R<CommitPermit> {
            self.check_writable()?;
            let (l0, imm) = { let g = self.core.state.read(); (g.2.l0_ssts.len(), g.1.len()) };
            bail_if!(l0 >= self.core.cfg.l0_stop_trigger || imm >= self.core.cfg.max_imm_memtables * 2, E::ServerBusy(format!("write backpressure active (l0={l0}, imm={imm})")));
            if let Some(ref b) = self.mem_budget && b.memtable_over_budget() {
                let _ = self.freeze_active_for_memory_pressure();
                b.notify_memtable_pressure();
                self.flush_notify.notify_one();
                for _ in 0..40 {
                    tokio::time::sleep(ms(10)).await;
                    if !b.memtable_over_budget() { break; }
                }
                bail_if!(b.memtable_over_budget(), E::ServerBusy(format!(
                    "DataNode global MemTable memory budget exceeded ({} >= {} bytes)",
                    b.memtable_in_use_bytes(), b.memtable_budget_bytes()
                )));
            }
            when!(l0 >= self.core.cfg.l0_slowdown_trigger => tokio::time::sleep(ms(5)).await);
            self.commit_queue.admit(tid, approx)
        }
        async fn run_compaction(&self, hint: Lsn, lvl: Option<(usize, u64)>, force: bool) -> R<bool> {
            let _cg = self.locks[L_COMPACT].lock().await; self.check_unfenced()?;
            let (vis, flushed) = (self.core.get_a(A_VIS), self.core.state.read().2.last_flushed_ts);
            let rd = pick!(self.core.cfg.readable_snapshots => self.p(P_READ_LSN) ; vis);
            let safe = hint.min(vis).min(flushed).min(rd).min(self.watermark_fn.read().as_ref().map_or(vis, |f| f())); let (cancel, on_m, wm_fn) = (
                || self.compaction_cancelled(), |cm: Mf| self.emit_manifest_event(self.install_manifest(cm)),
                || self.watermark_fn.read().as_ref().map_or(u64::MAX, |f| f()),
            ); let sst_refs = self.sst_refs.read().clone();
            let ctx = CompactionCtx { store: &self.core.store, cache: &self.core.cache, coord: &self.manifest_coord, cfg: &self.core.cfg, limiter: &self.io_limiter, cancel: &cancel, on_manifest: &on_m, global_gc_safepoint: self.core.effective_gc_sp(), active_watermark: &wm_fn, sst_refs };
            Ok(match lvl { None => ctx.compact_l0_to_l1(safe, force).await?.is_some(), Some((src, bud)) => ctx.compact_level(safe, src, bud).await?.is_some() })
        }
        async fn drain_immutables_fifo(&self, trigger: bool) -> R<()> {
            let mut need_c = false; {
                let _fg = self.locks[L_FLUSH].lock().await; while let Some(imm) = { self.core.state.read().1.front().cloned() } {
                    self.wait_atomic_ge(P_DUR_WAL, imm.max_wal_seq(), true).await?; self.check_unfenced()?;
                    let opt_m = flush_memtable_cached(&self.core.store, &self.manifest_coord, &imm, &self.core.cfg, Some(&self.core.cache))
                        .await.inspect_err(|e| when!(matches!(e, E::WriterFenced) => self.fence_and_notify()))?;
                    let (mid, need_now) = {
                        let mut g = self.core.state.write(); when!(let Some(p) = g.1.iter().position(|m| Arc::ptr_eq(m, &imm)) => _ = g.1.remove(p));
                        opt_m.map_or((None, false), |nm| {
                            let need = self.should_trigger_l0_compaction(&nm, false);
                            let mid = nm.manifest_id;
                            install_manifest_locked(&mut g, nm);
                            (Some(mid), need)
                        })
                    };
                    let imm_bytes = imm.approx_size() as u64;
                    when!(let Some(id) = mid => self.emit_manifest_event(id); need_c |= trigger && need_now); self.release_tracked_mem(imm_bytes); drop_large_mem(imm).await?;
                }
            }
            need_c |= trigger && {
                let g = self.core.state.read();
                self.should_trigger_l0_compaction(&g.2, false)
            }; when!(need_c => self.compact_notify.notify_one()); Ok(())
        }
    }
}
impl Drop for PrimaryInner {
    fn drop(&mut self) {
        let rem = self.tracked_mem_bytes.swap(0, AR);
        if rem > 0 && let Some(ref b) = self.mem_budget { b.release_memtable(rem); }
    }
}
impl Drop for PrimaryStorage {
    def_fns! {
        fn drop(&mut self) {
            self.inner.shutdown.store(true, REL); self.inner.flush_notify.notify_one(); self.inner.compact_notify.notify_one(); self.inner.durable_notify.notify_waiters();
        }
    }
}
impl PrimaryStorage {
    def_fns! {
        pub async fn open(cfg: StorageConfig) -> R<Arc<Self>> { Self::open_with_lease_context(cfg, 0, None).await }
        pub fn subscribe_replication(&self) -> broadcast::Receiver<ReplicationEvent> { self.inner.repl_tx.subscribe() }
        pub(crate) fn object_store(&self) -> &Osc { &self.inner.core.store }
        pub(crate) fn object_store_config(&self) -> &simpledb_common::config::ObjectStoreConfig { &self.inner.core.cfg.object_store }
        /// Attach a shared-SST reference-count tracker (Phase 2.5) for safe Zero-Copy Split S3 GC.
        pub fn set_sst_ref_tracker(&self, holder_id: impl Into<String>, tracker: Arc<dyn crate::split::SstRefTracker>) {
            *self.inner.sst_refs.write() = Some((holder_id.into(), tracker));
        }
        pub(crate) fn sst_ref_tracker(&self) -> Option<(String, Arc<dyn crate::split::SstRefTracker>)> { self.inner.sst_refs.read().clone() }
        /// Trigger an explicit GC sweep with custom retired/orphan SST grace periods (useful for tests & ops).
        pub async fn gc_now_with_sst_grace(&self, grace_secs: u64, orphan_sst_grace_secs: u64) -> R<usize> {
            self.inner.check_unfenced()?;
            let _gcg = self.inner.locks[L_GC].lock().await;
            self.inner.check_unfenced()?;
            let on_m = |u: Mf| self.inner.emit_manifest_event(self.inner.install_manifest(u));
            let tracker = self.inner.sst_refs.read().as_ref().map(|(_, t)| t.clone()); crate::compaction::run_gc_cycle_with_refs(
                &self.inner.core.store, &self.inner.manifest_coord, grace_secs, orphan_sst_grace_secs, tracker.as_ref(), &on_m, WalGc::Full,
            ).await
        }
        pub fn is_fenced(&self) -> bool { self.inner.check_unfenced().is_err() }
        pub fn mark_fenced(&self) { self.mark_fenced_for("retired"); }
        pub fn mark_fenced_for(&self, reason: &'static str) { self.inner.fence_once(reason, None); }
        pub fn current_manifest_snapshot(&self) -> Arc<Mf> { self.inner.core.state.read().2.clone() }
        pub async fn any_live_key_exists(&self, keys: &[&[u8]], ts: Lsn) -> R<bool> { self.inner.core.any_live_key_exists(keys, ts).await }
        pub fn durable_wal_seq(&self) -> u64 { self.inner.p(P_DUR_WAL) }
        pub async fn drain_commit_queue(&self) -> R<()> {
            let (tx, rx) = oneshot::channel();
            when!(self.commit_tx.send(CommitItem::Drain(tx)).is_err() => self.inner.fence_and_notify(); return Err(E::WriterFenced));
            rx.await.unwrap_or_else(|_| { self.inner.fence_and_notify(); Err(E::WriterFenced) })
        }
        pub async fn compact_level_with_budget(&self, src: usize, bud: u64, gc_ts: Lsn) -> R<bool> { self.inner.check_unfenced()?; self.inner.run_compaction(gc_ts, Some((src, bud)), false).await }
        pub async fn graceful_shutdown(&self) -> R<()> {
            self.inner.shutdown.store(true, REL); self.inner.durable_notify.notify_waiters(); self.inner.flush_notify.notify_one(); self.inner.compact_notify.notify_one();
            let _ = self.drain_commit_queue().await; when!(!self.is_fenced() => _ = self.flush_memtable().await); self.mark_fenced_for("shutdown"); Ok(())
        }
        pub(crate) async fn try_update_split_manifest(&self, f: impl FnOnce(&mut Mf) -> bool + Send) -> R<Option<u64>> {
            self.inner.check_unfenced()?; let _cg = self.inner.locks[L_COMPACT].lock().await; self.inner.check_unfenced()?;
            if let Some(u) = self.inner.manifest_coord.try_update(f).await? {
                let mid = u.manifest_id;
                self.inner.emit_manifest_event(self.inner.install_manifest(u));
                return Ok(Some(mid));
            }
            Ok(None)
        }
    }
    /// Phase F2: Acquire `L_COMPACT` across selecting split SSTs, pinning them in `SstRefTracker`,
    /// and committing the updated manifest so compaction cannot retire a split SST mid-export.
    pub(crate) async fn export_split_under_compact_lock<Fut, ROut>(
        &self,
        run: impl FnOnce(Arc<Mf>, Arc<crate::manifest::ManifestCoordinator>) -> Fut,
    ) -> R<ROut>
    where
        Fut: Future<Output = R<(Option<Mf>, ROut)>>,
    {
        self.inner.check_unfenced()?;
        let _cg = self.inner.locks[L_COMPACT].lock().await;
        self.inner.check_unfenced()?;
        let cur = self.inner.core.state.read().2.clone();
        let (updated, out) = run(cur, self.inner.manifest_coord.clone()).await?;
        if let Some(u) = updated {
            self.inner.emit_manifest_event(self.inner.install_manifest(u));
        }
        Ok(out)
    }
    def_fns! {
        pub(crate) async fn install_shared_split_ssts(&self, d: &SplitSnapshotDescriptor) -> R<()> {
            let new_mid = self.try_update_split_manifest(|m| {
                let mut added = false; for sst in &d.shared_ssts {
                    let clip = build_clip_meta(d, &sst.id); if let Some(ref rid) = clip.shared_ref_id
                        && (m.applied_split_refs.contains(rid) || m.sst_clips.values().any(|ex| ex.shared_ref_id.as_deref() == Some(rid.as_str())))
                    { continue; }
                    if let Some(ref rid) = clip.shared_ref_id { m.applied_split_refs.insert(rid.clone()); }
                    let mut c = sst.clone();
                    // STOR-P1-2: fresh local SST ID avoids collisions across splits sharing a parent SST.
                    (c.level, c.id) = (0, ulid::Ulid::new().to_string()); m.sst_clips.insert(c.id.clone(), clip);
                    c.tenant_bytes.retain(|&tid, _| tid == d.tenant_id); c.tenant_bytes.entry(d.tenant_id).or_insert(0); m.l0_ssts.push(c);
                    added = true;
                }
                added
            }).await?;
            // Phase F2: Emit a durable WAL barrier tagged with `required_manifest_id = new_mid`
            // so `ReplicaStorage` pulls the split manifest before advancing visible LSN past any
            // subsequent `apply_split_delta` writes.
            if let Some(mid) = new_mid {
                self.inner.split_barrier_mid.fetch_max(mid, AR);
                let _ = self.commit_batch(d.tenant_id, vec![], Durability::Sync).await?;
            }
            Ok(())
        }
        pub async fn open_with_lease_context(cfg: StorageConfig, term: u64, lid: Option<i64>) -> R<Arc<Self>> {
            Self::open_with_shared_cache(cfg, term, lid, None).await
        }
        pub async fn open_with_shared_cache(cfg: StorageConfig, term: u64, lid: Option<i64>, shared_cache: Option<Tc>) -> R<Arc<Self>> {
            Self::open_with_hooks(cfg, term, lid, StorageRuntimeHooks { shared_cache, ..Default::default() }).await
        }
        pub async fn open_with_hooks(cfg: StorageConfig, term: u64, lid: Option<i64>, hooks: StorageRuntimeHooks) -> R<Arc<Self>> {
            bail_if!(cfg.local_append_wal && (term != 0 || lid.is_some()), sto("local append WAL requires a private primary without lease fencing"));
            let store = Osc::open(&cfg.object_store, cfg.local_append_wal)?;
            let meta = build_metadata_backend(store.clone());
            Self::open_with_backends_and_hooks(cfg, store, meta, term, lid, hooks, None).await
        }
        /// Expose the underlying `TieredCache` so sibling shards or warm demotion can share L1/L2 cache.
        pub fn tiered_cache(&self) -> Tc { self.inner.core.cache.clone() }
        /// Close a primary whose commit queue has already been drained, or whose lease was lost.
        pub fn retire_primary(&self) {
            self.mark_fenced(); self.inner.shutdown.store(true, REL);
            self.inner.durable_notify.notify_waiters(); self.inner.flush_notify.notify_one();
            self.inner.compact_notify.notify_one();
        }
        pub async fn demote_to_replica_with_hooks(&self, hooks: StorageRuntimeHooks) -> R<Arc<ReplicaStorage>> {
            // R2.2: Drain already-queued (incl. client-ACK'd Async) WAL commits BEFORE marking
            // fenced so planned demotions never drop in-flight Async writes.
            let _ = tokio::time::timeout(Duration::from_secs(5), self.drain_commit_queue()).await;
            self.retire_primary();
            let mut cfg = self.inner.core.cfg.clone(); cfg.local_append_wal = false;
            ReplicaStorage::open_with_backends_and_hooks(cfg, self.inner.core.store.clone(), self.inner.meta_backend.clone(), hooks).await
        }
    }
    async fn send_commit<T>(&self, mk: impl FnOnce(oneshot::Sender<R<T>>) -> CommitItem) -> R<T> {
        let (tx, rx) = oneshot::channel();
        {
            let _admitted = self.admission.try_read().map_err(|_| E::WriterFenced)?;
            self.inner.check_writable()?;
            self.commit_tx.send(mk(tx)).map_err(|_| sto("group commit sequencer closed"))?;
        }
        rx.await.map_err(|_| sto("group commit waiter dropped"))?
    }
    def_fns! {
        pub async fn open_with_backends(cfg: StorageConfig, store: Osc, meta: Arc<dyn Mcb>, term: u64, lid: Option<i64>) -> R<Arc<Self>> {
            Self::open_with_backends_and_hooks(cfg, store, meta, term, lid, StorageRuntimeHooks::default(), None).await
        }
        /// Opens a `PrimaryStorage` optionally reusing a shared `TieredCache`, `GlobalMemoryBudget`,
        /// dedicated background runtime, and/or Warm Standby MemTable (<500ms RTO).
        #[allow(clippy::type_complexity)]
        pub(crate) async fn open_with_backends_and_hooks(
            cfg: StorageConfig, store: Osc, meta: Arc<dyn Mcb>, term: u64,
            lid: Option<i64>, hooks: StorageRuntimeHooks, warm_standby: Option<(Arc<MemTable>, u64, u64, Lsn, Vec<(Tid, Lsn)>)>,
        ) -> R<Arc<Self>> {
            bail_if!(cfg.local_append_wal != store.uses_append_wal() || (cfg.local_append_wal && (term != 0 || lid.is_some() || meta.uses_epoch_paths())), sto("append WAL requires matching private local storage and object coord"));
            let fenced = Arc::new(AtomicBool::new(false));
            let mc = Arc::new(ManifestCoordinator::open_with_backend(meta.clone(), fenced.clone(), term, lid).await?);
            let mut mf = mc.current().await; let (ep, fl_seq) = (mf.writer_epoch, mf.last_flushed_wal_seq);
            // Warm Standby fast path: if replica's MemTable is already aligned with `fl_seq` and
            // has applied up to `warm_seq >= fl_seq`, keep the warm MemTable and replay ONLY the
            // incremental delta tail after `warm_seq`!
            let (active, replay_after, warm_rts, warm_drops) = match warm_standby {
                Some((warm_mem, warm_seq, warm_fl_seq, warm_ts, wdrops)) if warm_fl_seq == fl_seq && warm_seq >= fl_seq => {
                    tracing::info!(
                        writer_epoch = ep, warm_wal_seq = warm_seq,
                        flushed_wal_seq = fl_seq, "warm in-place promotion: reusing hot MemTable & incremental WAL tail"
                    ); (warm_mem, warm_seq, warm_ts, wdrops)
                }
                _ => (Arc::new(MemTable::for_storage(&cfg)), fl_seq, 0, Vec::new()),
            };
            let (mut mseq, rts, min_ms, mut max_ms, _, mut drops, mut replayed_tbls) = replay_wals_after(&store, &*meta, &active, (replay_after, Some(ep), None, false)).await
                .inspect_err(|e| when!(matches!(e, E::WriterFenced) => fenced.store(true, REL)))?;
            drops.extend(warm_drops); let rts = rts.max(warm_rts);
            max_ms = max_ms.max(mf.last_flushed_unix_ms); if max_ms == 0 && fl_seq > 0 && let Ok(Some(w)) = meta.get_wal_ref(fl_seq).await {
                if w.commit_unix_ms > 0 { max_ms = max_ms.max(w.commit_unix_ms); }
                else if let Ok(Some(raw)) = read_wal(&store, &w.object_path).await && let Ok(seg) = WalSegment::decode(&raw) { max_ms = max_ms.max(seg.commit_unix_ms); }
            }
            let mut backfilled = None; if fl_seq > 0 && meta.get_wal_ref(fl_seq).await?.is_none() {
                // BUG-71: clamp backfilled timestamp <= min_ms for TimestampMs PITR monotonicity.
                let bms = [mf.last_flushed_unix_ms, min_ms].into_iter().filter(|&x| x > 0).min().unwrap_or_else(|| max_ms.max(now_unix_ms()));
                max_ms = max_ms.max(bms); let mk = WalSegment::marker((ep, fl_seq, mf.last_flushed_ts, bms), 0, vec![], mf.manifest_id);
                when!(commit_or_read_wal(&store, &*meta, &fenced, ep, &mk).await?.is_none() => backfilled = Some(fl_seq));
            }
            let mut max_ts = mf.last_flushed_ts.max(rts).max(manifest_max_sst_ts(&mf)); loop {
                let fseq = mseq.checked_add(1).ok_or_else(|| cor("u64 sequence overflow"))?; max_ms = max_ms.max(now_unix_ms());
                let seg = some_or!(commit_or_read_wal(&store, &*meta, &fenced, ep, &WalSegment::fence_marker_at(ep, fseq, max_ts, max_ms)).await? => { mseq = fseq; break });
                let (_, _, seg_tbls, _) = apply_wal_ops(&active, &seg);
                replayed_tbls.extend(seg_tbls);
                drops.extend_from_slice(&seg.dropped_tenants);
                (max_ts, max_ms, mseq) = (max_ts.max(seg.max_ts), max_ms.max(seg.commit_unix_ms), fseq);
            }
            let need_bf = backfilled.is_some() && meta.uses_epoch_paths();
            if need_bf || drops.iter().any(|(t, d)| mf.dropped_tenants.get(t).is_none_or(|c| *c > *d)) {
                mf = mc.update(|m| { m.merge_drops(drops.iter().copied()); when!(let Some(bs) = backfilled, need_bf => m.record_epoch_wal_range(ep, bs, bs)); }).await?;
            }
            let ((commit_tx, commit_rx), (repl_tx, _), cq, fnf, cnf) = (mpsc::unbounded_channel(), broadcast::channel(1024), CommitQueue::new(&cfg), Arc::new(Notify::new()), Arc::new(Notify::new()));
            let (ring_b, io_bps, init_mem_bytes, core) = (
                cfg.wal_ring_buffer_bytes, cfg.compaction_io_limit_bytes_per_sec, active.approx_size() as u64,
                LsmCore::open_with_cache(cfg, store, active, mf, max_ts, hooks.shared_cache).await?,
            );
            if !replayed_tbls.is_empty() { core.record_table_writes(&replayed_tbls); }
            let bg_rt = hooks.bg_runtime.clone().unwrap_or_else(tokio::runtime::Handle::current);
            if init_mem_bytes > 0 && let Some(ref b) = hooks.mem_budget { b.add_memtable_bytes(init_mem_bytes); }
            let mem_waker: Option<Arc<dyn Fn() + Send + Sync>> = hooks.mem_budget.as_ref().map(|b| {
                let f = fnf.clone();
                let cb: Arc<dyn Fn() + Send + Sync> = Arc::new(move || f.notify_one());
                b.register_flush_waker(Arc::downgrade(&cb));
                cb
            });
            let inner = Arc::new(PrimaryInner {
                lease_fence: std::sync::OnceLock::new(), core, manifest_coord: mc, meta_backend: meta, writer_epoch: ep, fenced,
                apply_lock: SyncMutex::new(()), locks: [(); 3].map(|_| AsyncMutex::new(())), flush_notify: fnf.clone(), compact_notify: cnf.clone(), durable_notify: Notify::new(),
                atoms: [mseq, max_ts, max_ms, max_ts, max_ts, 0, 0, max_ts].map(AtomicU64::new), commit_queue: cq, wal_ring: WalRingBuffer::new(ring_b),
                repl_tx, shutdown: AtomicBool::new(false), watermark_fn: RwLock::new(None), io_limiter: CompactionIoLimiter::new(io_bps),
                sst_refs: RwLock::new(None), mem_budget: hooks.mem_budget, tracked_mem_bytes: AtomicU64::new(init_mem_bytes), _mem_waker: mem_waker, split_barrier_mid: AtomicU64::new(0),
                last_compact_scan_amp: SyncMutex::new((0, 0)),
            });
            let _ = inner.core.scan_amp_waker.set(cnf.clone());
            let (commits, wk) = (run_group_commit_loop(inner.clone(), mseq, max_ms, commit_rx), Arc::downgrade(&inner));
            tokio::spawn(commits);
            // BUG-29a + Phase B1: Spawn background GC, Flush, and Compaction on `bg_rt` so
            // heavy LZ4/IO compaction never starves foreground OLTP workers.
            bg_rt.spawn(run_background_gc(wk.clone())); bg_rt.spawn(run_background_flush(wk.clone(), fnf));
            bg_rt.spawn(run_background_compaction(wk, cnf)); Ok(Arc::new(Self { inner, admission: Default::default(), commit_tx }))
        }
    }
}
def_fns! {
    fn apply_memtable(inner: &PrimaryInner, seg: &WalSegment, ts: Lsn, sync: bool) -> (bool, u64) {
        let (freeze, mid, tc, tcat, tbls, tstats) = {
            let _al = inner.apply_lock.lock(); let (a, mid) = { let g = inner.core.state.read(); (g.0.clone(), g.2.manifest_id) };
            let before_sz = a.approx_size() as u64;
            let (tc, tcat, tbls, tstats) = apply_wal_ops(&a, seg);
            let after_sz = a.approx_size() as u64;
            inner.track_mem_delta(after_sz.saturating_sub(before_sz));
            let lim = inner.core.cfg.memtable_size_bytes;
            let global_press = inner.mem_budget.as_ref().is_some_and(|b| b.memtable_pressure()) && after_sz >= (64 << 10);
            let should_freeze = a.approx_size() >= lim || global_press;
            let freeze = should_freeze && {
                let mut g = inner.core.state.write(); let ok = Arc::ptr_eq(&g.0, &a) && (g.0.approx_size() >= lim || global_press);
                when!(ok => g.freeze_active(&inner.core.cfg)); ok
            }; (freeze, mid, tc, tcat, tbls, tstats)
        };
        // Two-phase lock & copr-cache sync around A_VIS: stage incoming Put locks & bump per-table
        // write generations BEFORE advancing A_VIS, and apply exact WAL lock ops strictly AFTER.
        stage_wal_lock_puts(&inner.core.lock_table, seg);
        inner.core.record_table_writes(&tbls);
        when!(tstats => inner.core.bump_stats_epoch());
        inner.record_commit_stats(tc, &tcat, ts, sync, seg.records.len() as u64);
        replay_wal_lock_ops(&inner.core.lock_table, seg); (freeze, mid)
    }
}
struct SeqCtx<'a>(&'a PrimaryInner, &'a mpsc::Sender<PersistJob>, u64, u64);
impl SeqCtx<'_> {
    def_fns! {
        async fn drain_persister(&self) -> R<()> {
            let (dtx, drx) = oneshot::channel();
            when!(self.1.send(PersistJob::Drain(dtx)).await.is_err() => self.0.fence_and_notify(); return Err(E::WriterFenced));
            drx.await.unwrap_or_else(|_| { self.0.fence_and_notify(); Err(E::WriterFenced) })
        }
        async fn commit_ctrl_wal(&mut self, mk: impl FnOnce(u64, u64) -> WalSegment) -> R<B> {
            (self.2, self.3) = (self.2.checked_add(1).ok_or_else(|| cor("u64 sequence overflow"))?, self.3.max(now_unix_ms()));
            let seg = mk(self.2, self.3); let (enc, (atx, arx)) = (seg.encode()?, oneshot::channel());
            let job = (wal_ref_for(&*self.0.meta_backend, &seg), None, Some(enc.clone()), 0, vec![], Some(atx), vec![]);
            self.1.send(PersistJob::Wal(job)).await.map_err(|_| int_err("wal persister closed"))?; match arx.await {
                Ok(Ok(())) => self.0.check_unfenced().map(|()| enc).map_err(|_| {
                    E::CommitOutcomeUnknown(format!("primary fenced after ctrl WAL persist at epoch {} seq {}", self.0.writer_epoch, self.2))
                }),
                Ok(Err(Cpe::AlreadyExists)) => Err(E::WriterFenced),
                // BUG-25: never reuse wal_seq after an ambiguous persist failure; fence primary instead.
                Ok(Err(Cpe::Other(e))) => { self.0.fence_and_notify(); Err(e) }
                Err(_) => Err(int_err("wal persister dropped")),
            }
        }
        async fn handle_stream_commit(&mut self, ((tid, dur, mut on_ord, rtx, perm), ops): (CommitHdr, WriteOpStream)) {
            ret_if!(rtx.is_closed(), on_ord.fire()); perm.record_dequeued(); let (inner, cfg) = (self.0, &self.0.core.cfg); let res: R<Lsn> = async {
                self.drain_persister().await?; inner.check_unfenced()?; inner.freeze_active();
                inner.drain_immutables_fifo(false).await?; inner.check_unfenced()?; let (ts, nseq, cms) = (
                    inner.core.get_a(A_VIS).checked_add(1).ok_or_else(|| cor("u64 LSN overflow"))?,
                    self.2.checked_add(1).ok_or_else(|| cor("u64 sequence overflow"))?, self.3.max(now_unix_ms()),
                ); let (cap, blk, bloom) = (cfg.memtable_size_bytes.clamp(256 << 10, 8 << 20), cfg.sst_block_size_bytes, cfg.bloom_bits_per_key);
                let (ctx, mut crx) = mpsc::channel::<R<crate::sstable::BuiltSst>>(8);
                type StreamBuildMeta = (bool, Vec<Tid>, Vec<(Tid, TableId)>, Vec<(B, Option<B>)>, Vec<(Tid, u32, u64)>);
                let build = tokio::task::spawn_blocking(move || -> R<StreamBuildMeta> {
                    let (mut ops, mut b, mut ap, mut tc, mut tcat, mut prev) = (ops, SstBuilder::new(blk, bloom), 0usize, false, vec![], None::<B>);
                    let (mut lock_tbls, mut lock_ops, mut tbls) = (Vec::new(), Vec::new(), Vec::<(Tid, u32, u64)>::new()); for item in ops.by_ref() {
                        let op = item?; let k = op.key().clone(); bail_if!(prev.as_ref().is_some_and(|p| k <= *p), int_err("keys must ascend"));
                        if simpledb_common::codec::is_mvcc_lock_key(&k) {
                            lock_tbls.push(crate::lock_table_id(&k));
                            lock_ops.push((k.clone(), pick!(let WriteOp::Put { ref value, .. } = op => Some(value.clone()) ; None)));
                        }
                        if let Some((dtid, dtbl, wts)) = simpledb_common::codec::extract_data_table_and_write_ts(&k) {
                            let cts = wts.unwrap_or(ts);
                            if let Some(e) = tbls.iter_mut().find(|(t, tb, _)| *t == dtid && *tb == dtbl) { e.2 = e.2.max(cts); }
                            else { tbls.push((dtid, dtbl, cts)); }
                        }
                        let (put, val) = pick!(let WriteOp::Put { value, .. } = op => (true, Ev::Put(value)) ; (false, Ev::Delete));
                        let mut _tstats = false;
                        record_meta_touch(&k, put, &mut tc, &mut tcat, &mut _tstats); let ik = encode_mvcc_key(&k, ts);
                        ap += ik.len() + val.approx_len() + 16; b.add(ik, val)?; prev = Some(k); if ap >= cap && !b.is_empty() {
                            let built = std::mem::replace(&mut b, SstBuilder::new(blk, bloom)).finish()?; ap = 0;
                            ret_if!(ctx.blocking_send(Ok(built)).is_err(), Ok((tc, tcat, lock_tbls, lock_ops, tbls)));
                        }
                    }
                    drop(ops); when!(!b.is_empty() => _ = ctx.blocking_send(Ok(b.finish()?))); Ok((tc, tcat, lock_tbls, lock_ops, tbls))
                }); let (mut ssts, mut uerr, mut open, mut infl) = (vec![], None, true, futures::stream::FuturesOrdered::new());
                while open || !infl.is_empty() {
                    when!(let Err(e) = inner.check_unfenced() => uerr = Some(e); break); tokio::select! { biased;
                        Some(done) = infl.next(), if !infl.is_empty() => match done { Ok(m) => ssts.push(m), Err(e) => { uerr = Some(e); break; } },
                        c = crx.recv(), if open && infl.len() < 8 => match c {
                            Some(Ok(built)) => { let st = inner.core.store.clone(); infl.push_back(async move { write_built_sst(&st, 0, "l0", built, None).await }); }
                            Some(Err(e)) => { uerr = Some(e); break; }
                            None => open = false,
                        },
                    }
                }
                while let Some(done) = infl.next().await { when!(let Ok(m) = done => ssts.push(m)); }
                drop(crx); let bres = build.await.map_err(|e| int_err(format!("spill stream builder: {e}")))?;
                let pre = uerr.or_else(|| bres.as_ref().err().cloned()).or_else(|| inner.check_unfenced().err())
                    .or_else(|| (!ssts.is_empty() && rtx.is_closed()).then(|| sto("stream cancelled")));
                if let Some(e) = pre { for s in &ssts { let _ = inner.core.store.delete(&s.path).await; } return Err(e); }
                let (tc, tcat, lock_tbls, lock_ops, stream_tbls) = bres?; ret_if!(ssts.is_empty(), Ok(inner.core.get_a(A_VIS)));
                // BUG-65: commit WAL marker BEFORE publishing manifest SSTs under manifest coordinator lock.
                let (uses_ep, ep, pre_started) = (inner.manifest_coord.backend().uses_epoch_paths(), inner.writer_epoch, Arc::new(AtomicBool::new(false)));
                let (wref, pf) = (Wref::new(nseq, ep, ts, cms, wal_path_for(&*inner.meta_backend, ep, nseq), false, None), pre_started.clone());
                let updated = match inner.manifest_coord.update_after_checked(|nmid| {
                    let (wref, pf) = (wref.clone(), pf.clone()); async move {
                        let enc = WalSegment::marker((ep, nseq, ts, cms), tid, vec![], nmid).encode()?; pf.store(true, REL);
                        match wal_persist::retry(inner, 3, || inner.meta_backend.commit_wal_segment(&wref, enc.clone(), ep)).await {
                            Ok(()) => {
                                inner.check_unfenced().map_err(|_| E::CommitOutcomeUnknown(format!("primary fenced after stream WAL persist at epoch {ep} seq {nseq}")))?;
                                inner.wal_ring.push(nseq, enc); Ok(())
                            }
                            Err(e) => { inner.fence_and_notify(); Err(pick!(let Cpe::Other(e) = e => e ; E::WriterFenced)) }
                        }
                    }
                }, |m| { m.l0_ssts.extend(ssts.clone()); m.mvcc_lock_tables.extend(lock_tbls.iter().copied()); m.record_flushed_wal(nseq, ts, cms, uses_ep); })
                .await {
                    Ok(u) => u, Err((e, not_committed)) => {
                        when!(pre_started.load(ACQ) => inner.fence_and_notify());
                        if not_committed { for s in &ssts { let _ = inner.core.store.delete(&s.path).await; } }
                        return Err(e);
                    }
                }; (self.2, self.3) = (nseq, cms); let (l0_len, mid) = (updated.l0_ssts.len(), inner.install_manifest(updated));
                for (lk, val) in &lock_ops { if let Some(raw) = val { inner.core.lock_table.stage_wal_lock_put(lk, raw); } }
                inner.core.record_table_writes(&stream_tbls);
                inner.core.bump_copr_epoch();
                inner.record_commit_stats(tc, &tcat, ts, dur == Durability::Sync, 1);
                inner.core.lock_table.bump_global_write_epoch();
                for (lk, val) in &lock_ops { inner.core.lock_table.apply_wal_lock_op(lk, val.as_ref()); }
                inner.advance_durable(nseq, ts, cms); inner.emit_manifest_event(mid);
                when!(l0_len >= cfg.l0_compaction_trigger => inner.compact_notify.notify_one()); Ok(ts)
            }.await; on_ord.fire(); drop(perm);
            let ok = res.is_ok() && dur == Durability::Sync; when!(rtx.send(res).is_ok() && ok => inner.commit_queue.record_sync_confirmed(1));
        }
        async fn run_ctrl_wal(&mut self, ctrl: &mut CtrlBuf) {
            let (inner, ep) = (self.0, self.0.writer_epoch);
            for (tid, rtx) in ctrl.1.drain(..) {
                let res: R<()> = async {
                    self.drain_persister().await?; inner.check_unfenced()?;
                    let dlsn = inner.core.get_a(A_VIS).checked_add(1).ok_or_else(|| cor("u64 LSN overflow"))?;
                    let enc = self.commit_ctrl_wal(|s, cms| WalSegment::marker((ep, s, dlsn, cms), 0, vec![(tid, dlsn)], 0)).await?;
                    inner.core.apply_wal_drops(&[(tid, dlsn)]); inner.core.lock_table.clear_tenant(tid);
                    inner.core.evict_dropped_tenant_cat_shard(tid, dlsn); inner.core.atoms[A_VIS].store(dlsn, REL);
                    match inner.manifest_coord.update(|m| m.merge_drops([(tid, dlsn)])).await {
                        Ok(m) => {
                            inner.check_unfenced().map_err(|_| E::CommitOutcomeUnknown(format!("primary fenced after tenant {tid} drop manifest commit at epoch {ep}")))?;
                            let mid = inner.install_manifest(m);
                            inner.emit_manifest_event(mid); inner.publish_durable_wal(self.2, dlsn, self.3, mid, enc); Ok(())
                        }
                        Err(e) => {
                            inner.publish_durable_wal(self.2, dlsn, self.3, inner.core.state.read().2.manifest_id, enc);
                            inner.fence_and_notify();
                            Err(pick!(let E::WriterFenced = e => E::CommitOutcomeUnknown(format!("primary fenced after tenant {tid} drop WAL persist at epoch {ep}")) ; e))
                        }
                    }
                }.await; let _ = rtx.send(res);
            }
            for (target, rtx) in ctrl.3.drain(..) {
                let res: R<Lsn> = async {
                    bail_if!(target == u64::MAX, cor("u64 LSN overflow")); self.drain_persister().await?; inner.check_unfenced()?;
                    let cur = inner.core.get_a(A_VIS); ret_if!(cur >= target, Ok(cur));
                    let enc = self.commit_ctrl_wal(|s, cms| WalSegment::fence_marker_at(ep, s, target, cms)).await?;
                    inner.core.atoms[A_VIS].store(target, REL);
                    inner.publish_durable_wal(self.2, target, self.3, inner.core.state.read().2.manifest_id, enc); Ok(target)
                }.await; let _ = rtx.send(res);
            }
            for req in ctrl.2.drain(..) { self.handle_stream_commit(req).await; }
            for d in ctrl.0.drain(..) {
                if let Err(mpsc::error::SendError(PersistJob::Drain(d))) = self.1.send(PersistJob::Drain(d)).await {
                    self.0.fence_and_notify(); let _ = d.send(Err(E::WriterFenced));
                }
            }
        }
    }
}
def_fns! {
    async fn run_group_commit_loop(inner: Arc<PrimaryInner>, wal_seq: u64, last_ms: u64, mut rx: mpsc::UnboundedReceiver<CommitItem>) {
        let mut fg = FenceGuard::new(inner.clone()); let (mut deferred, mut ctrl, cfg) = (VecDeque::new(), CtrlBuf::default(), &inner.core.cfg);
        let (fwin, us, tnow) = (ms(cfg.group_commit_interval_ms.max(1)), Duration::from_micros, tokio::time::Instant::now);
        let mut last_sync_at = None; let (ptx, prx) = mpsc::channel(4096);
        let (phandle, mut sc) = (tokio::spawn(wal_persist::run(inner.clone(), prx)), SeqCtx(&inner, &ptx, wal_seq, last_ms)); loop {
            when!(deferred.is_empty() && !ctrl.is_empty() => sc.run_ctrl_wal(&mut ctrl).await); let first = some_or!(deferred.pop_front() => {
                let it = ok_or!(rx.try_recv() => some_or!(rx.recv().await => break)); some_or!(ctrl.route(it) => continue)
            });
            let mut b = Batch::new(cfg.group_commit_max_bytes, cfg.group_commit_tenant_max_bytes);
            let local_sync = cfg.local_append_wal && cfg.adaptive_group_commit;
            when!(local_sync && first.0.1 == Durability::Sync && deferred.is_empty() && ctrl.is_empty() && inner.p(P_DUR_WAL) < sc.2 =>
                _ = inner.wait_wal_timeout(sc.2, fwin.min(ms(5))).await);
            b.push(first, &mut deferred); b.drain(&mut rx, &mut deferred, &mut ctrl);
            let target = pick!(local_sync => 8 ; 256);
            let eligible = inner.check_writable().is_ok() && b.0.len() < target && b.1 < b.3
                && deferred.is_empty() && ctrl.is_empty() && b.0.iter().any(|r| r.0.1 != Durability::Async);
            if eligible {
                let (now, mut drain_after) = (tnow(), false);
                let out_now = sc.2.saturating_sub(inner.p(P_DUR_WAL));
                let (dl, linger) = if cfg.adaptive_group_commit {
                    let iv = fwin.min(ms(5));
                    let mut dl = last_sync_at.map_or(now, |l: tokio::time::Instant| l + iv);
                    if !local_sync && out_now > 0 {
                        drain_after = inner.meta_backend.uses_epoch_paths();
                        when!(inner.wait_wal_timeout(sc.2, iv).await => dl = dl.max(tnow() + us(350)));
                    }
                    (dl, iv)
                } else { (now + fwin.min(us(1200)), us(180)) };
                while b.0.len() < target && b.1 < b.3 {
                    let now = tnow();
                    let item = if now < dl {
                        tokio::time::timeout((dl - now).min(linger), rx.recv()).await.ok().flatten()
                    } else { pick!(drain_after => rx.try_recv().ok() ; None) };
                    let req = some_or!(item.and_then(|it| ctrl.route(it)) => break);
                    brk_if!(!b.push(req, &mut deferred)); b.drain(&mut rx, &mut deferred, &mut ctrl);
                    brk_if!(!deferred.is_empty() || !ctrl.is_empty());
                }
            }
            when!(inner.check_writable().is_err() => b.0.into_iter().for_each(|(h, _, _)| fail_hdr(h, Some(E::WriterFenced))); continue);
            let mut live = Vec::with_capacity(b.0.len());
            b.0.into_iter().for_each(|r| pick!(r.0.3.is_closed() => fail_hdr(r.0, None) ; live.push(r))); cont_if!(live.is_empty());
            let (base_ts, n) = (inner.core.get_a(A_VIS), live.len()); if base_ts.checked_add(n as u64).is_none() {
                inner.fence_once("lsn_overflow", None); live.into_iter().for_each(|(h, _, _)| fail_hdr(h, Some(cor("u64 LSN overflow")))); continue;
            }
            let Some(next_seq) = sc.2.checked_add(1) else {
                inner.fence_once("wal_seq_overflow", None); live.into_iter().for_each(|(h, _, _)| fail_hdr(h, Some(cor("u64 sequence overflow")))); continue;
            }; (sc.2, sc.3) = (next_seq, sc.3.max(now_unix_ms()));
            let (mut cur_ts, mut recs, mut sync_w, mut async_w, mut cbs, mut permits) = (base_ts, Vec::with_capacity(n), vec![], vec![], Vec::with_capacity(n), Vec::with_capacity(n));
            for ((tid, dur, on_ord, tx, permit), ops, _) in live {
                cur_ts += 1; recs.push(TxnWalRecord { commit_ts: cur_ts, tenant_id: tid, ops });
                permit.record_dequeued(); permits.push(permit); cbs.push(on_ord);
                pick!(dur == Durability::Async => async_w.push((tx, cur_ts)) ; sync_w.push((tx, cur_ts)));
            }
            let mut seg = WalSegment::default();
            (seg.writer_epoch, seg.wal_seq, seg.min_ts, seg.max_ts, seg.commit_unix_ms, seg.records) = (inner.writer_epoch, sc.2, base_ts + 1, cur_ts, sc.3, recs);
            let sb = inner.split_barrier_mid.swap(0, AR);
            if sb > 0 { seg.required_manifest_id = sb; }
            let est_bytes = b.1.saturating_mul(2).saturating_add(n.saturating_mul(32)).saturating_add(256);
            let (wref, has_sync) = (wal_ref_for(&*inner.meta_backend, &seg), !sync_w.is_empty());
            let encode_now = has_sync || est_bytes >= crate::wal::MAX_LZ4_DECOMPRESS_BYTES;
            let (seg, enc) = if encode_now {
                let s = Instant::now();
                let (seg, res) = if est_bytes >= 64 << 10 {
                    match blocking("wal encode", move || { let r = seg.encode(); (seg, r) }).await {
                        Ok(pair) => pair,
                        Err(e) => {
                            if sb > 0 { inner.split_barrier_mid.fetch_max(sb, AR); }
                            sc.2 -= 1; drop(cbs); fail_waiters(sync_w.into_iter().chain(async_w), &e); continue
                        }
                    }
                } else {
                    let r = seg.encode();
                    (seg, r)
                };
                inner.commit_queue.record_encode(s);
                let encoded = ok_or!(res => |e| {
                    if sb > 0 { inner.split_barrier_mid.fetch_max(sb, AR); }
                    sc.2 -= 1; drop(cbs); fail_waiters(sync_w.into_iter().chain(async_w), &e); continue
                });
                (seg, Some(encoded))
            } else { (seg, None) }; let (freeze, mid) = apply_memtable(&inner, &seg, cur_ts, has_sync); drop(cbs); if has_sync {
                if sc.2.saturating_sub(inner.p(P_DUR_WAL)) > 1 {
                    inner.commit_queue.record_pipelined_batch();
                }
                last_sync_at = Some(tnow());
            }
            let job = (wref, (!encode_now).then(|| Box::new(seg)), enc, mid, sync_w, None, permits);
            when!(let Err(mpsc::error::SendError(PersistJob::Wal(p))) = ptx.send(PersistJob::Wal(job)).await =>
                inner.fence_once("wal_channel_closed", Some(p.0.wal_seq)); fail_waiters(p.4.into_iter().chain(async_w), &int_err("wal persister closed")); continue);
            when!(freeze => inner.flush_notify.notify_one()); async_w.into_iter().for_each(|(tx, ts)| _ = tx.send(Ok(ts)));
        }
        let closed = || sto("group commit sequencer closed"); ctrl.3.into_iter().for_each(|(_, tx)| _ = tx.send(Err(closed())));
        ctrl.1.into_iter().for_each(|(_, tx)| _ = tx.send(Err(closed()))); ctrl.2.into_iter().for_each(|(h, _)| fail_hdr(h, Some(closed())));
        for d in ctrl.0 {
            if let Err(mpsc::error::SendError(PersistJob::Drain(d))) = ptx.send(PersistJob::Drain(d)).await {
                inner.fence_and_notify(); let _ = d.send(Err(E::WriterFenced));
            }
        }
        drop(ptx); when!(phandle.await.is_err() => inner.fence_and_notify()); inner.durable_notify.notify_waiters(); fg.disarm();
    }
    async fn run_background_gc(weak: Weak<PrimaryInner>) {
        let mut next_wal = Instant::now(); loop {
            tokio::time::sleep(Duration::from_secs(30)).await; let inner = some_or!(weak.upgrade().filter(|i| !i.compaction_cancelled()) => return);
            let _g = ok_or!(inner.locks[L_GC].try_lock() => continue);
            let scan = !inner.meta_backend.uses_epoch_paths() || Instant::now() >= next_wal;
            let mode = pick!(!scan => WalGc::Skip ; WalGc::Full);
            let secs = inner.core.cfg.gc_grace_period_secs.clamp(30, 300);
            when!(inner.run_gc(mode).await.is_ok() && scan => next_wal = Instant::now() + Duration::from_secs(secs));
        }
    }
    async fn run_background_flush(weak: Weak<PrimaryInner>, notify: Arc<Notify>) {
        loop {
            let _ = tokio::time::timeout(Duration::from_secs(30), notify.notified()).await;
            let inner = some_or!(weak.upgrade().filter(|i| !i.compaction_cancelled()) => return);
            let _ = inner.freeze_active_for_memory_pressure();
            when!(let Err(e) = inner.drain_immutables_fifo(true).await, !matches!(e, E::WriterFenced) => tracing::error!("memtable flush failed: {e}"));
        }
    }
    async fn run_background_compaction(weak: Weak<PrimaryInner>, notify: Arc<Notify>) {
        loop {
            let _ = tokio::time::timeout(Duration::from_secs(5), notify.notified()).await;
            let inner = some_or!(weak.upgrade().filter(|i| !i.compaction_cancelled()) => return);
            // R2: If active MemTable holds >= half a memtable of updates overlapping SSTs while live
            // scans experience heavy version amplification, flush it first so versions collapse to L1.
            if inner.should_freeze_active_for_scan_amp() && inner.check_unfenced().is_ok() {
                let _ = inner.freeze_active();
                let _ = inner.drain_immutables_fifo(false).await;
            }
            let need = {
                let g = inner.core.state.read();
                inner.should_trigger_l0_compaction(&g.2, true)
            };
            if need && inner.check_unfenced().is_ok()
                && let Err(e) = inner.run_compaction(inner.core.get_a(A_VIS), None, false).await && !matches!(e, E::WriterFenced)
            { tracing::error!("background compaction failed: {e}"); }
        }
    }
}
macro_rules! run_read {
    (native, $s:expr, $ts:expr, $op:expr) => {{ $s.ensure_visible($ts)?; let out = $op.await?; $s.ensure_visible($ts)?; Ok(out) }};
    (primary, $s:expr, $_ts:expr, $op:expr) => {{ $s.inner.check_unfenced()?; let out = $op.await?; $s.inner.check_unfenced()?; Ok(out) }};
    (replica, $s:expr, $ts:expr, $op:expr) => {
        match $op.await { Err(E::Storage(_)) if $ts >= $s.min_retained_gc_ts() => { let _ = $s.sync_once().await; $op.await } other => other }
    };
}
macro_rules! mode_bool {
    (native, ro) => { true }; (native, mem, $s:expr, $ts:expr) => { $s.ensure_visible($ts).is_ok() };
    (native, value, $s:expr, $i:expr) => { if $i == A_VIS { $s.limit() } else { $s.lsm_core().get_a($i) } };
    ($mode:ident, value, $s:expr, $i:expr) => { $s.lsm_core().get_a($i) };
    ($mode:ident, mem, $s:expr, $ts:expr) => { mode_bool!($mode, mem, $s) };
    (primary, ro) => { false }; (replica, ro) => { true }; (primary, mem, $s:expr) => { !$s.is_fenced() }; (replica, mem, $_s:expr) => { true };
}
macro_rules! impl_storage_engine {
    ($ty:ty, $mode:ident, $($f:ident).+, { $($extra:tt)* }) => {
        impl $ty {
            #[inline]
            fn lsm_core(&self) -> &LsmCore { &self.$($f).+ }
        }
        impl_storage_engine!(
            @gen $ty, $mode, [visible_lsn: A_VIS, cluster_meta_epoch: A_CM_EP, cluster_meta_lsn: A_CM_LSN,
             catalog_meta_epoch: A_CAT_EP, catalog_meta_lsn: A_CAT_LSN, safe_ts: A_SAFE_TS, global_gc_safepoint: A_GC_SP],
            { $($extra)* }
        );
    }; (@gen $ty:ty, $mode:ident, [$($ag:ident : $ai:ident),*], { $($extra:tt)* }) => {
        #[async_trait]
        impl StorageEngine for $ty {
            fn is_read_only(&self) -> bool { mode_bool!($mode, ro) }
            $(fn $ag(&self) -> u64 { mode_bool!($mode, value, self, $ai) })*
            fn tenant_catalog_meta(&self, tid: Tid) -> (u64, Lsn) { self.lsm_core().tenant_catalog_meta(tid) }
            fn min_retained_gc_ts(&self) -> Lsn { self.lsm_core().state.read().2.min_retained_gc_ts }
            fn approx_range_entries(&self, s: &[u8], e: &[u8]) -> u64 { self.lsm_core().approx_range_entries(s, e) }
            fn approx_table_rows(&self, tid: Tid, table_id: TableId) -> u64 { self.lsm_core().approx_table_rows(tid, table_id) }
            async fn sample_range_boundaries(&self, s: &[u8], e: &[u8], max_samples: usize) -> Vec<B> {
                self.lsm_core().sample_range_boundaries(s, e, max_samples).await
            }
            fn pinned_snapshots(&self) -> Vec<(String, Lsn)> {
                self.lsm_core().state.read().2.pinned_snapshots.iter().map(|(k, &v)| (k.clone(), v)).collect()
            }
            fn tenant_storage_bytes(&self, tid: Tid) -> u64 { self.lsm_core().tenant_storage_bytes(tid) }
            fn all_tenant_storage_bytes(&self) -> HashMap<Tid, u64> { self.lsm_core().all_tenant_storage_bytes() }
            fn lock_table(&self) -> Option<&Arc<CellLockTable>> { Some(&self.lsm_core().lock_table) }
            fn subscribe_safe_ts(&self) -> Option<watch::Receiver<u64>> { Some(self.lsm_core().safe_ts_tx.subscribe()) }
            fn set_safe_ts(&self, ts: u64) {
                if self.lsm_core().atoms[A_SAFE_TS].fetch_max(ts, AR) < ts {
                    self.lsm_core().safe_ts_tx.send_if_modified(|cur| { if ts > *cur { *cur = ts; true } else { false } });
                }
            }
            fn set_global_gc_safepoint(&self, ts: u64) { self.lsm_core().atoms[A_GC_SP].fetch_max(ts, AR); }
            fn record_mvcc_scan_amp(&self, skipped: u64, visible: u64) { self.lsm_core().record_mvcc_scan_amp(skipped, visible); }
            fn scan_amp_snapshot(&self) -> ScanAmpMetrics { self.lsm_core().scan_amp_snapshot() }
            fn table_write_state(&self, tid: Tid, tbl: u32) -> (u64, u64, u64) { self.lsm_core().table_write_state(tid, tbl) }
            fn record_table_write_ts(&self, tid: Tid, tbl: u32, cts: u64) { self.lsm_core().record_table_write_ts(tid, tbl, cts); }
            fn bump_copr_epoch(&self) { self.lsm_core().bump_copr_epoch(); }
            fn storage_instance_id(&self) -> u64 { self.lsm_core().instance_id }
            fn stats_meta_epoch(&self) -> u64 { self.lsm_core().stats_meta_epoch() }
            fn advance_replica_safe_ts(&self, ts: u64, req: Lsn) -> bool {
                ret_if!(self.lsm_core().get_a(A_VIS) < req, false); self.lsm_core().lock_table.observe_ts(ts);
                let next = self.lsm_core().lock_table.compute_safe_ts(ts); if self.lsm_core().atoms[A_SAFE_TS].fetch_max(next, AR) < next {
                    self.lsm_core().safe_ts_tx.send_if_modified(|cur| { if next > *cur { *cur = next; true } else { false } });
                }
                true
            }
            fn try_count_memtable_sorted(&self, sk: &[&[u8]], ts: Lsn) -> Option<u64> {
                if !mode_bool!($mode, mem, self, ts) { return None; }
                let res = self.lsm_core().try_count_memtable_sorted(sk, ts)?; mode_bool!($mode, mem, self, ts).then_some(res)
            }
            fn try_visit_memtable_puts(&self, s: &[u8], e: &[u8], ts: Lsn, f: &mut dyn FnMut(&[u8], &B) -> R<bool>) -> Option<R<()>> {
                if !mode_bool!($mode, mem, self, ts) { return None; }
                let res = self.lsm_core().try_visit_memtable_puts(s, e, ts, f)?;
                if res.is_ok() && !mode_bool!($mode, mem, self, ts) { return Some(Err(E::WriterFenced)); }
                Some(res)
            }
            async fn get_raw_with_ts(&self, k: &[u8], ts: Lsn) -> R<Option<(Lsn, B)>> {
                Ok(match run_read!($mode, self, ts, self.lsm_core().read_entry(k, ts))? { Some((t, Ev::Put(b))) => Some((t, b)), _ => None })
            }
            async fn get_raw(&self, k: &[u8], ts: Lsn) -> R<Option<B>> {
                Ok(match run_read!($mode, self, ts, self.lsm_core().read_entry(k, ts))? { Some((_, Ev::Put(b))) => Some(b), _ => None })
            }
            async fn multi_get_raw(&self, ks: &[B], ts: Lsn) -> R<Vec<Option<B>>> { run_read!($mode, self, ts, self.lsm_core().read_points_batch(ks, ts)) }
            async fn count_existing_raw(&self, sk: &[B], ts: Lsn) -> R<u64> { run_read!($mode, self, ts, self.lsm_core().count_existing_sorted(sk, ts)) }
            async fn get_latest_commit_ts(&self, k: &[u8], ts: Lsn) -> R<Option<Lsn>> { Ok(run_read!($mode, self, ts, self.lsm_core().read_entry(k, ts))?.map(|(t, _)| t)) }
            async fn scan_raw(&self, s: &[u8], e: &[u8], ts: Lsn) -> KvVec { run_read!($mode, self, ts, self.lsm_core().scan_limit(s, e, ts, None)) }
            async fn scan_raw_limit(&self, s: &[u8], e: &[u8], ts: Lsn, l: usize) -> KvVec { run_read!($mode, self, ts, self.lsm_core().scan_limit(s, e, ts, Some(l))) }
            async fn scan_raw_budgeted(&self, s: &[u8], e: &[u8], ts: Lsn, mr: usize, mb: usize) -> R<ScanPage> {
                ret_if!(s >= e || mr == 0, Ok(ScanPage::default())); run_read!($mode, self, ts, async {
                    let (mut out, mut used, mut more) = (Vec::with_capacity(mr.min(1024)), 0, false);
                    self.lsm_core().visit_entries((s, e, None, ts), |uk, v| {
                        when!(let Ev::Put(b) = v, !push_budget(&mut out, &mut used, mr, mb, B::copy_from_slice(uk), b.clone()) =>
                            more = true; return Ok(false));
                        Ok(true)
                    }).await?; Ok(ScanPage { entries: out, has_more: more })
                })
            }
            async fn scan_raw_ordered(&self, s: &[u8], e: &[u8], ts: Lsn, l: Option<usize>, rev: bool) -> KvVec {
                if rev { run_read!($mode, self, ts, self.lsm_core().scan_rev(s, e, ts, l)) }
                else { run_read!($mode, self, ts, self.lsm_core().scan_limit(s, e, ts, l)) }
            }
            async fn scan_raw_ordered_projected(
                &self,
                s: &[u8],
                e: &[u8],
                ts: Lsn,
                l: Option<usize>,
                rev: bool,
                col_mask: Option<&[bool]>,
            ) -> KvVec {
                let mask: Option<Arc<[bool]>> = col_mask.map(Arc::from);
                if rev {
                    run_read!($mode, self, ts, self.lsm_core().scan_rev_projected(s, e, ts, l, mask.clone()))
                } else {
                    run_read!($mode, self, ts, self.lsm_core().scan_limit_projected(s, e, ts, l, mask.clone()))
                }
            }
            async fn scan_changes_since(&self, s: &[u8], e: &[u8], a: Lsn, u: Lsn) -> R<Vec<(B, Option<B>)>> {
                run_read!($mode, self, change_check_bound!($mode, a, u), async {
                    let mut out = Vec::new(); self.lsm_core().visit_entries((s, e, Some(a), u), |uk, v| {
                        out.push((B::copy_from_slice(uk), pick!(let Ev::Put(b) = v => Some(b.clone()) ; None))); Ok(true)
                    }).await?; Ok(out)
                })
            }
            async fn scan_changes_since_page(&self, start: &[u8], end: &[u8], after: Lsn, up_to: Lsn, max_rows: usize, max_bytes: usize) -> R<(Vec<(B, Option<B>)>, bool)> {
                ret_if!(start >= end || after >= up_to || max_rows == 0, Ok((Vec::new(), false))); run_read!($mode, self, change_check_bound!($mode, after, up_to), async {
                    let (mut out, mut used, mut has_more) = (Vec::with_capacity(max_rows.min(1024)), 0usize, false);
                    self.lsm_core().visit_entries((start, end, Some(after), up_to), |uk, v| {
                        let vlen = pick!(let Ev::Put(b) = v => b.len() ; 0); let eb = uk.len().saturating_add(vlen).saturating_add(64);
                        when!(!out.is_empty() && (out.len() >= max_rows || used.saturating_add(eb) > max_bytes) => has_more = true; return Ok(false));
                        used = used.saturating_add(eb); out.push((B::copy_from_slice(uk), pick!(let Ev::Put(b) = v => Some(b.clone()) ; None)));
                        Ok(true)
                    }).await?; Ok((out, has_more))
                })
            }
            $($extra)*
        }
    };
}
macro_rules! change_check_bound {
    (native, $a:expr, $b:expr) => { $b };
    ($mode:ident, $a:expr, $b:expr) => { $a.min($b) };
}
pub mod native;
impl_storage_engine! {
    PrimaryStorage, primary, inner.core, {
        fn durable_lsn(&self) -> Lsn { self.inner.p(P_DUR_LSN) }
        fn readable_lsn(&self) -> Option<Lsn> {
            // R2.2: Use the zero-wait readable snapshot fast path at `P_READ_LSN` (`== P_DUR_LSN`)
            // whenever no ALREADY-ACKNOWLEDGED Async write is ahead of `P_DUR_LSN`. In-flight
            // unacknowledged Sync/Async writes never stall ordinary reads, while acknowledged Async
            // writes force subsequent reads through `visible_lsn() + ensure_external_read_durable`
            // so BOTH read-your-own-writes and durable external reads hold simultaneously.
            if !self.inner.core.cfg.readable_snapshots { return None; }
            let r = self.inner.p(P_READ_LSN);
            (r >= self.inner.p(P_ASYNC_ACK)).then_some(r)
        }
        fn check_readable_snapshot(&self) -> R<()> { self.inner.check_unfenced() }
        fn writer_epoch(&self) -> Epoch { self.inner.writer_epoch }
        fn set_snapshot_watermark(&self, p: WatermarkFn) { *self.inner.watermark_fn.write() = Some(p); }
        async fn visit_raw_puts(&self, s: &[u8], e: &[u8], ts: Lsn, f: VisFn<'_>) -> R<()> {
            self.inner.check_unfenced()?; self.inner.core.visit_puts(s, e, ts, f).await?; self.inner.check_unfenced()
        }
        async fn visit_raw_puts_with_lsn(&self, s: &[u8], e: &[u8], ts: Lsn, f: VisLsnFn<'_>) -> R<()> {
            self.inner.check_unfenced()?; self.inner.core.visit_puts_with_lsn(s, e, ts, f).await?; self.inner.check_unfenced()
        }
        async fn visit_raw_puts_seek(&self, s: &[u8], e: &[u8], ts: Lsn, f: VisSeekFn<'_>) -> R<()> {
            self.inner.check_unfenced()?; self.inner.core.visit_puts_seek(s, e, ts, f).await?; self.inner.check_unfenced()
        }
        async fn visit_raw_puts_seek_opts(&self, s: &[u8], e: &[u8], ts: Lsn, opts: &crate::sstable::ScanOpts, f: VisSeekFn<'_>) -> R<()> {
            self.inner.check_unfenced()?; self.inner.core.visit_puts_seek_opts(s, e, ts, opts, f).await?; self.inner.check_unfenced()
        }
        async fn try_visit_pax_or_kv_opts(
            &self,
            s: &[u8],
            e: &[u8],
            ts: Lsn,
            opts: &crate::sstable::ScanOpts,
            mvcc_read_ts: Option<(u64, &mut crate::sstable::MvccPaxState)>,
            on_item: VisPaxItemFn<'_>,
        ) -> R<bool> {
            self.inner.check_unfenced()?;
            let ok = self.inner.core.try_visit_pax_or_kv_opts(s, e, ts, opts, mvcc_read_ts, on_item).await?;
            self.inner.check_unfenced()?;
            Ok(ok)
        }
        async fn wait_for_lsn(&self, min_lsn: Lsn, _t: Duration) -> R<Lsn> {
            self.inner.check_unfenced()?; let cur = self.visible_lsn();
            bail_if!(min_lsn > cur, E::ReplicaStale { local_lsn: cur, required_lsn: min_lsn }); Ok(cur)
        }
        async fn commit_batch(&self, tid: Tid, ops: Vec<WriteOp>, dur: Durability) -> R<Lsn> { self.commit_batch_elr(tid, ops, dur, None).await }
        async fn commit_batch_elr(&self, tid: Tid, ops: Vec<WriteOp>, dur: Durability, on_ord: Option<ElrReleaseFn>) -> R<Lsn> {
            let on_ord = ElrGuard(on_ord); let approx = ops.iter().map(WriteOp::approx_bytes).sum::<usize>().max(1);
            let permit = self.inner.admit_write(tid, approx).await?;
            let ts = self.send_commit(|tx| CommitItem::Req(((tid, dur, on_ord, tx, permit), ops, approx))).await?;
            if dur == Durability::Async {
                let sync_target = ts.min(self.inner.p(P_SYNC_ELR));
                if self.inner.p(P_DUR_LSN) < sync_target {
                    let (s, r) = (Instant::now(), self.inner.wait_atomic_ge(P_DUR_LSN, sync_target, false).await);
                    self.inner.commit_queue.record_durability_wait(s); r?;
                }
                self.inner.atoms[P_ASYNC_ACK].fetch_max(ts, REL);
            }
            Ok(ts)
        }
        async fn commit_stream_elr(&self, tid: Tid, ops: WriteOpStream, dur: Durability, on_ord: Option<ElrReleaseFn>) -> R<Lsn> {
            let on_ord = ElrGuard(on_ord);
            let permit = self.inner.admit_write(tid, self.inner.core.cfg.memtable_size_bytes.clamp(256 << 10, 8 << 20)).await?;
            self.send_commit(|tx| CommitItem::StreamReq((tid, dur, on_ord, tx, permit), ops)).await
        }
        async fn ensure_external_read_durable(&self, ts: Lsn) -> R<()> {
            self.verify_lease_read().await?;
            // R2.2: External reads and tx_receipt lookups wait for actual `P_DUR_LSN >= ts`
            // (clamped to `visible_lsn()`) so unpersisted `Async` writes are never externally
            // certified as durable before their WAL reaches quorum.
            let target = ts.min(self.visible_lsn()); ret_if!(self.inner.p(P_DUR_LSN) >= target, Ok(()));
            let (s, r) = (Instant::now(), self.inner.wait_atomic_ge(P_DUR_LSN, target, false).await);
            self.inner.commit_queue.record_durability_wait(s); r
        }
        async fn advance_lsn_at_least(&self, min_lsn: Lsn) -> R<Lsn> {
            self.inner.check_writable()?; let cur = self.durable_lsn();
            ret_if!(cur >= min_lsn, Ok(cur)); self.send_commit(|tx| CommitItem::AdvanceLsn(min_lsn, tx)).await
        }
        async fn drop_tenant(&self, tid: Tid) -> R<()> { self.inner.check_writable()?; self.send_commit(|tx| CommitItem::DropTenant(tid, tx)).await }
        // BUG-21 & BUG-26: enforce lease fence & reject pinning below compacted GC watermark.
        async fn pin_snapshot(&self, name: String, lsn: Lsn) -> R<()> {
            self.inner.check_writable()?; let mut wm = 0u64; let Some(u) = self.inner.manifest_coord.try_update(|m| {
                when!(lsn < m.min_retained_gc_ts => wm = m.min_retained_gc_ts; return false); m.pinned_snapshots.insert(name, lsn); true
            }).await? else { return Err(sto(format!("cannot pin snapshot at lsn {lsn} < GC watermark {wm}"))) }; self.inner.install_manifest(u);
            Ok(())
        }
        async fn unpin_snapshot(&self, name: &str) -> R<()> { self.inner.check_unfenced()?; self.inner.update_manifest(false, |m| _ = m.pinned_snapshots.remove(name)).await }
        async fn clear_orphan_pins(&self, prefixes: &[&str]) -> R<usize> {
            self.inner.check_unfenced()?; let (mut rem, pfx): (usize, Vec<String>) = (0, prefixes.iter().map(|s| (*s).to_string()).collect());
            self.inner.update_manifest(false, |m| {
                let b = m.pinned_snapshots.len(); m.pinned_snapshots.retain(|k, _| !pfx.iter().any(|p| k.starts_with(p)));
                rem = b - m.pinned_snapshots.len();
            }).await?; Ok(rem)
        }
        async fn flush_memtable(&self) -> R<()> {
            self.inner.check_unfenced()?; self.drain_commit_queue().await?;
            let (sseq, slsn, sms) = self.inner.freeze_active(); self.inner.drain_immutables_fifo(false).await?;
            let need = || { let g = self.inner.core.state.read(); sseq > g.2.last_flushed_wal_seq || slsn > g.2.last_flushed_ts }; if need() {
                let _fg = self.inner.locks[L_FLUSH].lock().await; self.inner.check_unfenced()?; if need() {
                    let ep = self.inner.manifest_coord.backend().uses_epoch_paths();
                    self.inner.update_manifest(true, |m| m.record_flushed_wal(sseq, slsn, sms, ep)).await?;
                }
            }
            Ok(())
        }
        async fn compact_now(&self, safe_gc_ts: Lsn) -> R<()> {
            self.inner.check_unfenced()?; self.flush_memtable().await?;
            let _ = self.inner.run_compaction(safe_gc_ts, None, true).await?; let _gcg = self.inner.locks[L_GC].lock().await;
            self.inner.check_unfenced()?; let _ = self.inner.run_gc(WalGc::Full).await; Ok(())
        }
        fn object_store_ext_metrics(&self) -> Option<crate::store::ObjectStoreExtSnapshot> {
            Some(self.inner.core.store.ext_metrics())
        }
        fn cache_l2_resident_bytes(&self) -> u64 {
            self.inner.core.cache.l2_resident_bytes()
        }
        fn metrics_snapshot(&self) -> StorageMetricsSnapshot {
            let mut m = self.inner.core.base_metrics((
                self.durable_lsn(), self.inner.writer_epoch, self.inner.atoms[P_BATCHES].load(RLX), self.inner.atoms[P_TXNS].load(RLX), 0,
            ));
            let mut wc = self.inner.commit_queue.snapshot();
            wc.io_throttle_active_total = self.inner.io_limiter.throttle_active_total();
            wc.compaction_io_pct = u64::from(self.inner.io_limiter.pressure_pct());
            (m.readable_lsn, m.wal_commit) = (self.inner.p(P_READ_LSN), wc);
            m
        }
    }
}
impl Drop for ReplicaStorage {
    def_fns! {
        fn drop(&mut self) {
            let _ = self.shutdown_tx.send(true);
            let rem = self.tracked_mem_bytes.swap(0, AR);
            if rem > 0 && let Some(ref b) = self.mem_budget { b.release_replica_memtable(rem); }
        }
    }
}
impl ReplicaStorage {
    def_fns! {
        pub async fn open(cfg: StorageConfig) -> R<Arc<Self>> { Self::open_with_shared_cache(cfg, None).await }
        pub async fn open_with_shared_cache(cfg: StorageConfig, shared_cache: Option<Tc>) -> R<Arc<Self>> {
            Self::open_with_hooks(cfg, StorageRuntimeHooks { shared_cache, ..Default::default() }).await
        }
        pub async fn open_with_hooks(cfg: StorageConfig, hooks: StorageRuntimeHooks) -> R<Arc<Self>> {
            bail_if!(cfg.local_append_wal, sto("local append WAL requires a private primary")); let store = Osc::new(&cfg.object_store)?;
            let meta = build_metadata_backend(store.clone());
            Self::open_with_backends_and_hooks(cfg, store, meta, hooks).await
        }
        pub fn tiered_cache(&self) -> Tc { self.core.cache.clone() }
        /// Phase 2.2 Warm Standby in-place promotion: pauses replica sync, reuses the hot
        /// MemTable and 100% of the warm L1/NVMe-Slab L2 `TieredCache`, replays only the
        /// incremental WAL tail, and returns an active `PrimaryStorage` (<500ms RTO).
        pub async fn promote_in_place(&self, cfg: StorageConfig, term: u64, lid: Option<i64>) -> R<Arc<PrimaryStorage>> {
            self.promote_in_place_with_hooks(cfg, term, lid, StorageRuntimeHooks { shared_cache: Some(self.core.cache.clone()), ..Default::default() }).await
        }
        pub async fn promote_in_place_with_hooks(&self, cfg: StorageConfig, term: u64, lid: Option<i64>, hooks: StorageRuntimeHooks) -> R<Arc<PrimaryStorage>> {
            let store = Osc::open(&cfg.object_store, cfg.local_append_wal)?;
            let meta = build_metadata_backend(store.clone());
            self.promote_in_place_with_backends_and_hooks(cfg, store, meta, term, lid, hooks).await
        }
        pub fn stop_background_sync(&self) { let _ = self.shutdown_tx.send(true); }
        pub async fn promote_in_place_with_backends_and_hooks(
            &self, cfg: StorageConfig, store: Osc, meta: Arc<dyn Mcb>, term: u64, lid: Option<i64>, mut hooks: StorageRuntimeHooks,
        ) -> R<Arc<PrimaryStorage>> {
            let _sync_guard = self.sync_lock.lock().await; let (warm_mem, warm_fl_seq, warm_drops) = {
                let g = self.core.state.read(); let wdrops: Vec<(Tid, Lsn)> = g.2.dropped_tenants.iter().map(|(&t, &l)| (t, l)).collect();
                // Clone MemTable snapshot instead of sharing the live Replica MemTable so a preempted
                // promotion never mutates live Replica state, and keep Replica sync alive until swap.
                (g.0.snapshot_clone(), g.2.last_flushed_wal_seq, wdrops)
            }; let warm_seq = self.last_wal_seq.load(ACQ); let warm_ts = self.visible_lsn();
            if hooks.shared_cache.is_none() { hooks.shared_cache = Some(self.core.cache.clone()); }
            let primary = PrimaryStorage::open_with_backends_and_hooks(
                cfg, store, meta, term, lid, hooks, Some((warm_mem, warm_seq, warm_fl_seq, warm_ts, warm_drops)),
            ).await?; Ok(primary)
        }
        fn sync_replica_mem_budget(&self, active_bytes: u64) {
            let Some(ref b) = self.mem_budget else { return; };
            let prev = self.tracked_mem_bytes.swap(active_bytes, AR);
            if active_bytes > prev {
                b.add_replica_memtable_bytes(active_bytes - prev);
            } else if prev > active_bytes {
                b.release_replica_memtable(prev - active_bytes);
            }
        }
        fn apply_replica_seg(&self, seg: &WalSegment) -> Lsn {
            // Phase 1 (BEFORE A_VIS advances): stage any incoming lock Put ops so readers/safe_ts never skip them.
            stage_wal_lock_puts(&self.core.lock_table, seg); let active = self.core.state.read().0.clone();
            let (tc, mut tcat, tbls, tstats) = apply_wal_ops(&active, seg);
            self.sync_replica_mem_budget(active.approx_size() as u64);
            if !seg.dropped_tenants.is_empty() {
                for &(tid, _) in &seg.dropped_tenants { when!(!tcat.contains(&tid) => tcat.push(tid)); }
                self.core.apply_wal_drops(&seg.dropped_tenants);
            }
            self.core.record_table_writes(&tbls);
            when!(tstats => self.core.bump_stats_epoch());
            self.core.bump_meta_epochs(tc || !seg.dropped_tenants.is_empty(), &tcat, false, seg.max_ts);
            self.last_wal_seq.store(seg.wal_seq, REL); self.writer_epoch.fetch_max(seg.writer_epoch, AR);
            let vis = self.core.atoms[A_VIS].fetch_max(seg.max_ts, AR).max(seg.max_ts);
            // Phase 2 (STRICTLY AFTER A_VIS advances): apply lock Deletes/updates & clear dropped tenants.
            replay_wal_lock_ops(&self.core.lock_table, seg); for &(tid, _) in &seg.dropped_tenants { self.core.lock_table.clear_tenant(tid); }
            self.flush_pending_safe_ts(); vis
        }
        fn flush_pending_safe_ts(&self) {
            let (ts, req) = *self.pending_safe_ts.lock(); when!(ts > 0 && self.advance_replica_safe_ts(ts, req) => {
                let mut g = self.pending_safe_ts.lock(); if g.0 == ts && g.1 == req { *g = (0, 0); }
            });
        }
        pub async fn apply_pushed_wal(&self, raw: B) -> R<Lsn> {
            let (seg, g) = (WalSegment::decode(&raw)?, self.sync_lock.lock().await);
            ret_if!(seg.writer_epoch < self.writer_epoch.load(ACQ), Ok(self.visible_lsn())); let cur = self.last_wal_seq.load(ACQ);
            let next_seq = cur.checked_add(1).ok_or_else(|| cor("u64 sequence overflow"))?;
            when!(seg.required_manifest_id > self.core.state.read().2.manifest_id || seg.wal_seq > next_seq => drop(g); return self.sync_once().await);
            ret_if!(seg.wal_seq <= cur, Ok(self.visible_lsn())); let lsn = self.apply_replica_seg(&seg);
            self.pushed_wal_applied.fetch_add(1, RLX); self.lsn_notify.notify_waiters(); Ok(lsn)
        }
        pub async fn open_with_backends(cfg: StorageConfig, store: Osc, meta: Arc<dyn Mcb>) -> R<Arc<Self>> {
            Self::open_with_backends_and_hooks(cfg, store, meta, StorageRuntimeHooks::default()).await
        }
        pub(crate) async fn open_with_backends_and_hooks(cfg: StorageConfig, store: Osc, meta: Arc<dyn Mcb>, hooks: StorageRuntimeHooks) -> R<Arc<Self>> {
            let (mut m, mut active, mut lseq, mut rts, mut replayed_tbls) = (Mf::empty_replica(), Arc::new(MemTable::for_storage(&cfg)), 0u64, 0u64, Vec::new());
            for attempt in 0..3 {
                (m, active) = (meta.load_latest_manifest().await?.unwrap_or_else(Mf::empty_replica), Arc::new(MemTable::for_storage(&cfg)));
                let (seq, ts, _, _, gap, drops, tbls) = replay_wals_after(&store, &*meta, &active, (m.last_flushed_wal_seq, None, Some(m.manifest_id), attempt < 2)).await?;
                m.merge_drops(drops); (lseq, rts, replayed_tbls) = (seq, ts, tbls); brk_if!(!gap);
            }
            let (vis, ep, poll_ms, (shutdown_tx, mut srx)) = (m.last_flushed_ts.max(rts).max(manifest_max_sst_ts(&m)), m.writer_epoch, cfg.replica_poll_interval_ms.max(10), watch::channel(false));
            let init_mem_bytes = active.approx_size() as u64;
            let (mut wrx, core) = (meta.watch_metadata_notify(srx.clone()).await.ok().flatten(), LsmCore::open_with_cache(cfg, store, active, m, vis, hooks.shared_cache).await?);
            if !replayed_tbls.is_empty() { core.record_table_writes(&replayed_tbls); }
            let bg_rt = hooks.bg_runtime.unwrap_or_else(tokio::runtime::Handle::current);
            if init_mem_bytes > 0 && let Some(ref b) = hooks.mem_budget { b.add_replica_memtable_bytes(init_mem_bytes); }
            let replica = Arc::new(Self {
                core, meta_backend: meta, last_wal_seq: AtomicU64::new(lseq), writer_epoch: AtomicU64::new(ep),
                lsn_notify: Notify::new(), sync_lock: AsyncMutex::new(()), pushed_wal_applied: AtomicU64::new(0),
                pending_safe_ts: SyncMutex::new((0, 0)), shutdown_tx,
                mem_budget: hooks.mem_budget, tracked_mem_bytes: AtomicU64::new(init_mem_bytes),
            });
            let bg = Arc::downgrade(&replica);
            bg_rt.spawn(async move {
                let mut t = tokio::time::interval_at(tokio::time::Instant::now() + ms(poll_ms), ms(poll_ms)); t.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    let wait_w = async { match wrx.as_mut() { Some(rx) => rx.recv().await, None => std::future::pending().await } }; tokio::select! {
                        res = srx.changed() => brk_if!(res.is_err() || *srx.borrow()),
                        ev = wait_w => { when!(ev.is_none() => wrx = None; continue); }
                        _ = t.tick() => {}
                    }
                    let r = some_or!(bg.upgrade() => break);
                    let _ = r.sync_once().await;
                }
            }); Ok(replica)
        }
        async fn pull_newer_manifest(&self) -> R<bool> {
            let cur_mid = self.core.state.read().2.manifest_id;
            let mut m = some_or!(self.meta_backend.load_latest_manifest_after(cur_mid).await? => return Ok(false));
            let (ep, fseq, fts, cur_seq) = (m.writer_epoch, m.last_flushed_wal_seq, m.last_flushed_ts, self.last_wal_seq.load(ACQ));
            let (same_cp, sst_changed, old) = {
                let g = self.core.state.read();
                let sc = g.2.last_flushed_wal_seq == fseq && g.2.last_flushed_ts == fts;
                let sstc = g.2.l0_ssts != m.l0_ssts || g.2.sst_clips != m.sst_clips;
                (sc, sstc, g.0.clone())
            };
            let rebuilt = if same_cp || fts == 0 && fseq < cur_seq { None }
            else if fseq >= cur_seq { Some(Arc::new(MemTable::for_storage(&self.core.cfg))) }
            else if old.approx_size() >= 1 << 20 { let t = old.clone(); Some(Arc::new(blocking("prune replica mem", move || t.retain_gt_copy(fts)).await?)) }
            else { Some(Arc::new(old.retain_gt_copy(fts))) }; let (prev_vis, da, vis_ts, new_m) = {
                let g = self.core.state.read(); let da = m.dropped_tenants.iter().any(|(t, d)| g.2.dropped_tenants.get(t).is_none_or(|o| d < o));
                let retain_drops: Vec<(Tid, Lsn)> = g.2.dropped_tenants.iter()
                    .filter_map(|(&t, &d)| (!crate::compaction::can_prune_dropped_tenant(&m, t, d)).then_some((t, d))).collect();
                m.merge_drops(retain_drops); m.refresh_level_disjoint(); (self.core.get_a(A_VIS), da, fts, Arc::new(m))
            };
            // STOR-P0-5 & BUG-69/127 + Phase F2: hydrate locks BEFORE mutating replica state (also when split SSTs changed).
            let locks = if (!same_cp && fseq >= cur_seq) || (same_cp && sst_changed) {
                let mems = {
                    let g = self.core.state.read(); let na = rebuilt.as_ref().unwrap_or(&g.0).clone();
                    std::iter::once(na).chain(g.1.iter().rev().cloned()).collect::<Vec<_>>()
                }; Some(self.core.load_locks_from_snap(&mems, &new_m, vis_ts.max(prev_vis)).await?)
            } else { None }; let final_vis = prev_vis.max(vis_ts); let dropped: Vec<Tid> = if da && locks.is_none() {
                new_m.dropped_tenants.iter().filter_map(|(&tid, &dlsn)| (dlsn <= final_vis).then_some(tid)).collect()
            } else { Vec::new() }; let replaced = rebuilt.is_some();
            // Phase 1 (BEFORE swapping state & advancing A_VIS): conservatively upsert incoming locks.
            if let Some(ref entries) = locks { self.core.lock_table.upsert_all_conservative(entries); }
            {
                let mut g = self.core.state.write(); g.2 = new_m;
                when!(let Some(na) = rebuilt => g.0 = na); when!(fseq >= cur_seq => self.last_wal_seq.store(fseq, REL));
                self.writer_epoch.fetch_max(ep, AR);
                if replaced { self.sync_replica_mem_budget(g.0.approx_size() as u64); }
            }
            when!(fseq > cur_seq || vis_ts > prev_vis || da || sst_changed => {
                self.core.bump_meta_epochs(true, &[], true, vis_ts.max(prev_vis));
                self.core.bump_copr_epoch();
            });
            self.core.atoms[A_VIS].fetch_max(vis_ts, AR);
            // Phase 2 (STRICTLY AFTER A_VIS advances): finalize lock deletions / exact snapshot.
            if let Some(entries) = locks { self.core.lock_table.replace_all(entries); }
            else { for tid in dropped { self.core.lock_table.clear_tenant(tid); } }
            when!(replaced => drop_large_mem(old).await?); Ok(true)
        }
        pub async fn sync_once(&self) -> R<Lsn> {
            let _g = self.sync_lock.lock().await; let (mut m_chg, mut adv) = (false, false); for attempt in 0..3 {
                m_chg |= self.pull_newer_manifest().await?;
                let (mut cur, mid, mut retry) = (self.last_wal_seq.load(ACQ), self.core.state.read().2.manifest_id, false);
                let mut apply_raw = |raw: &[u8], seq: u64, dig: Option<u64>| -> R<bool> {
                    let seg = decode_checked_wal(raw, seq, dig)?; when!(seg.required_manifest_id > mid => retry = true; return Ok(false));
                    self.apply_replica_seg(&seg); adv = true; Ok(true)
                }; if self.meta_backend.uses_epoch_paths() {
                    let (contig, gap) = collect_contig_wal_refs(&*self.meta_backend, cur, None, true).await?;
                    cont_if!(contig.is_empty() && gap && attempt < 2);
                    let mut fetched = ordered_wal_reads(&self.core.store, &contig);
                    while let Some(next) = fetched.next().await {
                        let (w, Some(raw)) = next? else { break }; brk_if!(!apply_raw(&raw, w.wal_seq, w.content_digest)?);
                    }
                } else {
                    loop {
                        let next_seq = cur.checked_add(1).ok_or_else(|| cor("u64 sequence overflow"))?;
                        let Some(raw) = self.core.store.get(&wal_path(next_seq)).await? else { break }; brk_if!(!apply_raw(&raw, next_seq, None)?);
                        cur = next_seq;
                    }
                }
                brk_if!(!(retry && attempt < 2));
            }
            when!(adv || m_chg => self.flush_pending_safe_ts(); self.lsn_notify.notify_waiters()); Ok(self.visible_lsn())
        }
    }
}
impl_storage_engine! {
    ReplicaStorage, replica, core, {
        fn writer_epoch(&self) -> Epoch { self.writer_epoch.load(ACQ) }
        async fn visit_raw_puts(&self, s: &[u8], e: &[u8], ts: Lsn, f: VisFn<'_>) -> R<()> {
            let mut em = false;
            match self.core.visit_puts(s, e, ts, &mut |k, v| { em = true; f(k, v) }).await {
                Err(E::Storage(_)) if !em && ts >= self.min_retained_gc_ts() => { let _ = self.sync_once().await; self.core.visit_puts(s, e, ts, f).await }
                o => o,
            }
        }
        async fn visit_raw_puts_with_lsn(&self, s: &[u8], e: &[u8], ts: Lsn, f: VisLsnFn<'_>) -> R<()> {
            let mut em = false;
            match self.core.visit_puts_with_lsn(s, e, ts, &mut |k, v, l| { em = true; f(k, v, l) }).await {
                Err(E::Storage(_)) if !em && ts >= self.min_retained_gc_ts() => { let _ = self.sync_once().await; self.core.visit_puts_with_lsn(s, e, ts, f).await }
                o => o,
            }
        }
        async fn visit_raw_puts_seek(&self, s: &[u8], e: &[u8], ts: Lsn, f: VisSeekFn<'_>) -> R<()> {
            self.visit_raw_puts_seek_opts(s, e, ts, &crate::sstable::ScanOpts::default(), f).await
        }
        async fn visit_raw_puts_seek_opts(&self, s: &[u8], e: &[u8], ts: Lsn, opts: &crate::sstable::ScanOpts, f: VisSeekFn<'_>) -> R<()> {
            let mut em = false;
            match self.core.visit_puts_seek_opts(s, e, ts, opts, &mut |k, v, sb| { em = true; f(k, v, sb) }).await {
                Err(E::Storage(_)) if !em && ts >= self.min_retained_gc_ts() => { let _ = self.sync_once().await; self.core.visit_puts_seek_opts(s, e, ts, opts, f).await }
                o => o,
            }
        }
        async fn try_visit_pax_or_kv_opts(
            &self,
            s: &[u8],
            e: &[u8],
            ts: Lsn,
            opts: &crate::sstable::ScanOpts,
            mvcc_read_ts: Option<(u64, &mut crate::sstable::MvccPaxState)>,
            on_item: VisPaxItemFn<'_>,
        ) -> R<bool> {
            let mut em = false;
            match self.core.try_visit_pax_or_kv_opts(s, e, ts, opts, mvcc_read_ts, &mut |item| {
                em = true;
                on_item(item)
            }).await {
                Err(E::Storage(_)) if !em && ts >= self.min_retained_gc_ts() => {
                    let _ = self.sync_once().await;
                    Ok(false)
                }
                o => o,
            }
        }
        async fn wait_for_lsn(&self, min_lsn: Lsn, timeout: Duration) -> R<Lsn> {
            ret_if!(self.visible_lsn() >= min_lsn || self.sync_once().await? >= min_lsn, Ok(self.visible_lsn()));
            let dl = tokio::time::Instant::now() + timeout; loop {
                // BUG-64: pin & enable Notified BEFORE checking visible_lsn.
                let n = self.lsn_notify.notified(); tokio::pin!(n); n.as_mut().enable(); let cur = self.visible_lsn();
                ret_if!(cur >= min_lsn, Ok(cur)); let now = tokio::time::Instant::now();
                bail_if!(now >= dl, E::ReplicaStale { local_lsn: cur, required_lsn: min_lsn });
                let _ = tokio::time::timeout((dl - now).min(ms(15)), n).await; when!(self.visible_lsn() < min_lsn => _ = self.sync_once().await);
            }
        }
        fn object_store_ext_metrics(&self) -> Option<crate::store::ObjectStoreExtSnapshot> {
            Some(self.core.store.ext_metrics())
        }
        fn cache_l2_resident_bytes(&self) -> u64 {
            self.core.cache.l2_resident_bytes()
        }
        fn metrics_snapshot(&self) -> StorageMetricsSnapshot {
            self.core.base_metrics((self.visible_lsn(), self.writer_epoch(), 0, 0, self.pushed_wal_applied.load(RLX)))
        }
    }
}

#[cfg(test)]
mod pending_batch_tests {
    use super::*;

    #[tokio::test]
    async fn collection_stops_before_control_and_keeps_the_next_transaction_in_order() {
        let q = CommitQueue::new(&StorageConfig::default());
        let make = |tid: Tid, n| {
            let (tx, _) = oneshot::channel();
            ((tid, Durability::Sync, ElrGuard(None), tx, q.admit(tid, n).unwrap()), vec![], n)
        };
        let (tx, mut rx) = mpsc::unbounded_channel();
        let (mut def, mut ctrl) = (VecDeque::new(), CtrlBuf::default());
        let mut b = Batch::new(100, 80);
        assert!(b.push(make(1, 55), &mut def));
        tx.send(CommitItem::Req(make(2, 50))).ok().unwrap();
        tx.send(CommitItem::Drain(oneshot::channel().0)).ok().unwrap();
        tx.send(CommitItem::Req(make(3, 10))).ok().unwrap();
        b.collect_pending(&mut rx, &mut def, &mut ctrl, std::future::pending(), 32).await;
        assert_eq!((b.0.len(), b.1, def.len()), (1, 55, 1));
        let mut b = Batch::new(100, 80);
        b.drain(&mut rx, &mut def, &mut ctrl);
        assert_eq!((b.0.len(), b.1, ctrl.0.len(), rx.len()), (1, 50, 1, 1));
        assert!(def.is_empty());
        let mut ctrl = CtrlBuf::default();
        b.collect_pending(&mut rx, &mut def, &mut ctrl, std::future::ready(true), 32).await;
        assert_eq!((b.0.len(), b.1), (2, 60));
        assert!(!b.push(make(2, 35), &mut def));
        assert_eq!(def.front().unwrap().2, 35);
    }
}
