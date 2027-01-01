use super::rpc::{Call, Reply, decode, encode};
use super::*;
use bytes::Bytes;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use simpledb_catalog::native::objects::{ObjectAction, Operation};
use simpledb_common::{
    config::StorageConfig,
    native::{Group, Position},
};
use simpledb_consensus::Peer;
use simpledb_storage::engine::native::gate::Access;
use simpledb_storage::engine::native::transaction::Status as TxStatus;
use simpledb_storage::{
    ObjectStoreClient, StorageEngine,
    cache::TieredCache,
    engine::native::{Action, BatchResult, DataMachine, Frontier, ResultData},
};
use std::collections::BTreeMap;
use tokio::sync::{Mutex, OnceCell};
use uuid::Uuid;

mod pipeline;
pub use pipeline::Measurements;
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct LsmStatus {
    pub running: bool,
    pub pending: bool,
    pub caching: bool,
    pub cache_bytes_fetched: u64,
    pub cache_errors: u64,
    pub installed: u64,
    pub failed: u64,
    pub merges_us: u64,
    pub l0: usize,
    pub levels: Vec<usize>,
    pub live_bytes: u64,
    pub memtable_bytes: u64,
    pub retired_bytes: u64,
}

struct CachedUpload {
    prior: simpledb_storage::backup::Piece,
    owner: simpledb_storage::backup::Owner,
    seal: simpledb_storage::backup::Seal,
    piece: simpledb_storage::backup::Piece,
}
struct Slot {
    compact: Mutex<()>,
    cached: Mutex<Option<Arc<simpledb_storage::Manifest>>>,
    cache_version: std::sync::atomic::AtomicU64,
    lsm: parking_lot::Mutex<LsmStatus>,
    pipeline: pipeline::Writer,
    machine: Arc<DataMachine>,
    serial: tokio::sync::RwLock<u64>,
    flush: Mutex<()>,
    upload: Mutex<Option<CachedUpload>>,
}
pub(super) struct Data {
    reserved: Arc<std::sync::atomic::AtomicU64>,
    free_space: parking_lot::Mutex<Option<(std::time::Instant, u64)>>,
    pub(super) queries: Arc<simpledb_sql::qos::TenantMemRegistry>,
    pub(super) copr_cache: Arc<crate::internal_dist::CellCoprCache>,
    pool: OnceCell<Pool>,
    slots: RwLock<BTreeMap<u64, Arc<Slot>>>,
    cache: TieredCache,
    cache_bytes: u64,
    compactions: tokio::sync::Semaphore,
    limiter: simpledb_storage::compaction::CompactionIoLimiter,
    pub(super) store: ObjectStoreClient,
}

#[derive(Serialize, Deserialize, Debug)]
pub enum DataRead {
    Compute {
        access: Access,
        context: Bytes,
        request: Bytes,
        deadline_ms: u64,
        #[serde(default)]
        lightweight: bool,
    },
    Capture,
    StrictWindow {
        after: u64,
        round: u64,
    },
    StrictArchive {
        prior: simpledb_storage::backup::Piece,
        owner: simpledb_storage::backup::Owner,
        round: u64,
        end: Position,
        lsn: u64,
    },
    Archive {
        prior: simpledb_storage::backup::Piece,
        owner: simpledb_storage::backup::Owner,
        seal: simpledb_storage::backup::Seal,
    },
    Barrier(Access),
    PointBarrier(Access, Bytes),
    Progress,
    Resolve(Uuid),
    Transaction(Uuid),
    Unfinished,
    Version {
        access: Access,
        key: Bytes,
    },
    Page {
        access: Access,
        start: Bytes,
        end: Bytes,
        rows: usize,
        bytes: usize,
        reverse: bool,
    },
    Point {
        key: Bytes,
        ts: Option<u64>,
    },
    PointAccess {
        access: Access,
        key: Bytes,
    },
    SmallPoint(Access, Bytes),
    ArchiveWitness {
        from: Position,
        through: Position,
    },
    ConcurrentPoint(Access, Bytes),
    MultiPoint {
        access: Access,
        keys: Vec<Bytes>,
    },
    FastLeasePoint {
        instance: Uuid,
        schema: u64,
        min_ts: u64,
        key: Bytes,
    },
    FastLeasePointBatch {
        instance: Uuid,
        schema: u64,
        items: Vec<(u64, Bytes)>,
    },
    FastLeaseRangeLimit {
        instance: Uuid,
        schema: u64,
        min_ts: u64,
        start: Bytes,
        end: Bytes,
        limit: usize,
        reverse: bool,
        col_mask: Option<Vec<bool>>,
    },
}
impl DataRead {
    pub(super) fn access(&self) -> Option<&Access> {
        match self {
            Self::Compute { access, .. }
            | Self::Barrier(access)
            | Self::PointBarrier(access, _)
            | Self::Version { access, .. }
            | Self::Page { access, .. }
            | Self::PointAccess { access, .. }
            | Self::SmallPoint(access, _)
            | Self::ConcurrentPoint(access, _)
            | Self::MultiPoint { access, .. } => Some(access),
            _ => None,
        }
    }
}
/// Single-shard leader-side fast write (`Mode::Balanced` and `Mode::Strict`).
/// Executed atomically inside the shard leader's wave sequencer (`pipeline::Worker`),
/// folding concurrent hot-key updates into one deterministic `Action::FastWave` Raft entry.
/// In `Mode::Strict`, versions stay private until covered by an S3 `strict_prefix` archive proof
/// and `Cluster::fast_single_write` waits on `wait_strict_protected` before acknowledging.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum FastWriteOp {
    Insert {
        tenant: u64,
        instance: Uuid,
        schema: u64,
        #[serde(default)]
        min_ts: u64,
        #[serde(default)]
        guard: Option<simpledb_common::native::ClockGuard>,
        row_key: Bytes,
        row_val: Bytes,
        receipt_key: Bytes,
        receipt_val: Bytes,
    },
    AtomicUpdate {
        tenant: u64,
        instance: Uuid,
        schema: u64,
        #[serde(default)]
        min_ts: u64,
        #[serde(default)]
        guard: Option<simpledb_common::native::ClockGuard>,
        row_key: Bytes,
        expected_cols: u16,
        patches: Vec<simpledb_common::codec::RowColPatch>,
        receipt_key: Bytes,
        receipt_val: Bytes,
    },
    InsertBatch {
        tenant: u64,
        instance: Uuid,
        schema: u64,
        #[serde(default)]
        min_ts: u64,
        #[serde(default)]
        guard: Option<simpledb_common::native::ClockGuard>,
        rows: Vec<(Bytes, Bytes)>,
        #[serde(default)]
        extra_writes: Vec<(Bytes, Bytes)>,
        receipt_key: Bytes,
        receipt_val: Bytes,
    },
}
impl FastWriteOp {
    #[inline]
    pub fn instance(&self) -> Uuid {
        match self {
            Self::Insert { instance, .. }
            | Self::AtomicUpdate { instance, .. }
            | Self::InsertBatch { instance, .. } => *instance,
        }
    }
    #[inline]
    pub fn min_ts(&self) -> u64 {
        match self {
            Self::Insert { min_ts, .. }
            | Self::AtomicUpdate { min_ts, .. }
            | Self::InsertBatch { min_ts, .. } => *min_ts,
        }
    }
    #[inline]
    pub fn raise_min_ts(&mut self, floor: u64) {
        match self {
            Self::Insert { min_ts, .. }
            | Self::AtomicUpdate { min_ts, .. }
            | Self::InsertBatch { min_ts, .. } => *min_ts = (*min_ts).max(floor),
        }
    }
    #[inline]
    pub fn guard(&self) -> Option<simpledb_common::native::ClockGuard> {
        match self {
            Self::Insert { guard, .. }
            | Self::AtomicUpdate { guard, .. }
            | Self::InsertBatch { guard, .. } => *guard,
        }
    }
    #[inline]
    pub fn set_guard(&mut self, next: simpledb_common::native::ClockGuard) {
        match self {
            Self::Insert { guard, .. }
            | Self::AtomicUpdate { guard, .. }
            | Self::InsertBatch { guard, .. } => *guard = Some(next),
        }
    }
    #[inline]
    pub fn schema(&self) -> u64 {
        match self {
            Self::Insert { schema, .. }
            | Self::AtomicUpdate { schema, .. }
            | Self::InsertBatch { schema, .. } => *schema,
        }
    }
    #[inline]
    pub fn single_row_key(&self) -> Option<&Bytes> {
        match self {
            Self::Insert { row_key, .. } | Self::AtomicUpdate { row_key, .. } => Some(row_key),
            Self::InsertBatch { .. } => None,
        }
    }
    #[inline]
    pub fn for_each_row_key(&self, mut f: impl FnMut(&Bytes)) {
        match self {
            Self::Insert { row_key, .. } | Self::AtomicUpdate { row_key, .. } => f(row_key),
            Self::InsertBatch { rows, extra_writes, .. } => {
                for (rk, _) in rows {
                    f(rk);
                }
                for (ek, _) in extra_writes {
                    f(ek);
                }
            }
        }
    }
    #[inline]
    pub fn any_row_key(&self, mut f: impl FnMut(&Bytes) -> bool) -> bool {
        match self {
            Self::Insert { row_key, .. } | Self::AtomicUpdate { row_key, .. } => f(row_key),
            Self::InsertBatch { rows, extra_writes, .. } => {
                rows.iter().any(|(rk, _)| f(rk)) || extra_writes.iter().any(|(ek, _)| f(ek))
            }
        }
    }
    #[inline]
    pub fn receipt_key(&self) -> &Bytes {
        match self {
            Self::Insert { receipt_key, .. }
            | Self::AtomicUpdate { receipt_key, .. }
            | Self::InsertBatch { receipt_key, .. } => receipt_key,
        }
    }
    #[inline]
    pub fn is_atomic_update(&self) -> bool {
        matches!(self, Self::AtomicUpdate { .. })
    }
    #[inline]
    pub fn is_insert(&self) -> bool {
        matches!(self, Self::Insert { .. })
    }
    #[inline]
    pub fn is_insert_batch(&self) -> bool {
        matches!(self, Self::InsertBatch { .. })
    }
    #[inline]
    pub fn approx_bytes(&self) -> usize {
        match self {
            Self::Insert { row_key, row_val, receipt_key, receipt_val, .. } => {
                row_key.len() + row_val.len() + receipt_key.len() + receipt_val.len() + 128
            }
            Self::AtomicUpdate { row_key, receipt_key, receipt_val, patches, .. } => {
                row_key.len() + receipt_key.len() + receipt_val.len() + patches.len() * 48 + 128
            }
            Self::InsertBatch { rows, extra_writes, receipt_key, receipt_val, .. } => {
                rows.iter().map(|(k, v)| k.len() + v.len()).sum::<usize>()
                    + extra_writes.iter().map(|(k, v)| k.len() + v.len()).sum::<usize>()
                    + receipt_key.len()
                    + receipt_val.len()
                    + 256
            }
        }
    }
}
#[derive(Serialize, Deserialize, Debug)]
pub enum DataReply {
    Computed(Bytes),
    StrictWindow(simpledb_storage::engine::native::strict::Window),
    Captured(simpledb_storage::backup::Piece),
    Progress(Position, Box<Frontier>),
    Barrier(Position, Box<Frontier>, u64),
    Applied(ResultData),
    Resolution(Option<BatchResult>),
    Transaction(Option<Box<TxStatus>>),
    Unfinished(Vec<TxStatus>),
    Version(Option<u64>),
    Page(Vec<(Bytes, Bytes)>, bool),
    Point(Option<(u64, Bytes)>),
    SmallPoint(Option<simpledb_storage::engine::native::PointVersion>),
    ArchiveWitness(simpledb_storage::backup::archive::ArchiveWitness),
    MultiPoint(Vec<Option<Bytes>>),
    FastPoint(Option<(u64, Option<Bytes>)>),
    FastPointBatch(Vec<Option<(u64, Option<Bytes>)>>),
    FastRange(Option<(u64, Vec<(Bytes, Bytes)>)>),
    FastWrite(Option<(u64, u64)>),
    FastWriteStrict(Option<(u64, u64, Position, u64)>),
}
impl Data {
    pub async fn open(
        store: ObjectStoreClient,
        cache_dir: Option<std::path::PathBuf>,
    ) -> DbResult<Self> {
        let budget = simpledb_common::GlobalMemoryBudget::new(None);
        let budget_bytes = budget.block_cache_budget_bytes();
        let explicit_cap = std::env::var("SIMPLEDB_L2_CACHE_BYTES")
            .ok()
            .and_then(|v| v.parse::<u64>().ok());
        let l2_disabled = matches!(
            std::env::var("SIMPLEDB_L2_CACHE").ok().as_deref(),
            Some("0" | "false" | "off" | "none")
        ) || explicit_cap == Some(0);
        let (l2_dir, l2_cap) = if l2_disabled {
            (None, 0)
        } else if let Some(dir) = cache_dir {
            let avail = dir
                .parent()
                .and_then(|p| fs2::available_space(p).ok())
                .unwrap_or(u64::MAX);
            let auto_cap = budget_bytes
                .saturating_mul(4)
                .clamp(64 << 20, 16 << 30)
                .min(avail / 4);
            let cap = explicit_cap.unwrap_or(auto_cap);
            if cap >= (4 << 20) {
                (Some(dir.to_string_lossy().into_owned()), cap)
            } else {
                (None, 0)
            }
        } else {
            (None, 0)
        };
        let cache = TieredCache::open_async_with_l2_cap(budget_bytes, l2_dir, l2_cap).await;
        let copr_cache = Arc::new(crate::internal_dist::CellCoprCache::new(Some(&budget)));
        Ok(Self {
            reserved: Default::default(),
            free_space: Default::default(),
            queries: simpledb_sql::TenantMemRegistry::new_with_global_budget(Some(budget)),
            copr_cache,
            pool: Default::default(),
            slots: Default::default(),
            cache,
            cache_bytes: budget_bytes,
            compactions: tokio::sync::Semaphore::new(
                std::thread::available_parallelism()
                    .map(|n| (n.get() / 4).clamp(2, 4))
                    .unwrap_or(2),
            ),
            limiter: simpledb_storage::compaction::CompactionIoLimiter::new(
                StorageConfig::default().compaction_io_limit_bytes_per_sec,
            ),
            store,
        })
    }
    pub(super) fn unmount(&self, id: u64) {
        self.slots.write().remove(&id);
    }
    fn local(&self, id: u64) -> DbResult<Arc<Slot>> {
        self.slots
            .read()
            .get(&id)
            .cloned()
            .ok_or_else(|| crate::busy_err("stream not hosted"))
    }
    pub fn pipelines(&self) -> BTreeMap<u64, Measurements> {
        let slots = self.slots.read().clone();
        slots
            .into_iter()
            .map(|(id, s)| (id, s.pipeline.metrics()))
            .collect()
    }
    pub fn lsm(&self) -> BTreeMap<u64, LsmStatus> {
        self.slots
            .read()
            .iter()
            .map(|(&id, slot)| {
                let mut out = slot.lsm.lock().clone();
                let m = slot.machine.manifest();
                out.l0 = m.l0_ssts.len();
                out.pending = slot.machine.needs_compaction();
                out.caching = m.manifest_id
                    != slot
                        .cache_version
                        .load(std::sync::atomic::Ordering::Acquire);
                out.levels = m.levels.iter().map(Vec::len).collect();
                out.live_bytes = m
                    .l0_ssts
                    .iter()
                    .chain(m.levels.iter().flatten())
                    .map(|s| s.file_size)
                    .sum();
                out.memtable_bytes = slot.machine.resident_bytes();
                out.retired_bytes = slot.machine.retired_bytes();
                (id, out)
            })
            .collect()
    }
    pub fn objects(&self) -> simpledb_storage::store::ObjectStoreMetricsSnapshot {
        self.store.metrics()
    }
    pub fn object_store_ext_metrics(&self) -> simpledb_storage::store::ObjectStoreExtSnapshot {
        self.store.ext_metrics()
    }
    pub fn cache_metrics(&self) -> (simpledb_storage::cache::CacheMetricsSnapshot, u64) {
        (self.cache.metrics(), self.cache.l2_resident_bytes())
    }
    pub fn sync_stats(&self) -> Option<simpledb_consensus::SyncStats> {
        self.pool.get().map(|p| p.sync_stats())
    }
    pub(super) fn sizes(&self) -> BTreeMap<u64, u64> {
        // The engine shares files across groups. Use the whole pool as a
        // conservative bound on a group's uncompacted suffix when reserving.
        let log = self.pool.get().map_or(0, |p| p.bytes());
        self.slots
            .read()
            .iter()
            .map(|(&g, s)| {
                let f = s.machine.cursor();
                let live = s.machine.live_object_bytes();
                (
                    g,
                    live.saturating_add(log)
                        .saturating_add(f.debt)
                        .saturating_add(f.prewrite_bytes)
                        .saturating_add(f.staged_ddl_bytes)
                        .saturating_add(s.machine.resident_bytes())
                        .saturating_add(1 << 20),
                )
            })
            .collect()
    }
    pub(super) fn total_debt(&self) -> u64 {
        self.slots
            .read()
            .values()
            .fold(0u64, |acc, s| acc.saturating_add(s.machine.reserve_debt()))
    }
    pub fn cursors(&self) -> BTreeMap<u64, Frontier> {
        self.slots
            .read()
            .iter()
            .map(|(g, s)| (*g, s.machine.cursor()))
            .collect()
    }
}
impl Cluster {
    pub fn query_memory(&self) -> Arc<simpledb_sql::TenantMemRegistry> {
        self.data.queries.clone()
    }
    pub fn copr_cache(&self) -> Arc<crate::internal_dist::CellCoprCache> {
        self.data.copr_cache.clone()
    }
    pub fn cache_metrics(&self) -> (simpledb_storage::cache::CacheMetricsSnapshot, u64) {
        self.data.cache_metrics()
    }
    pub fn object_store_ext_metrics(&self) -> simpledb_storage::store::ObjectStoreExtSnapshot {
        self.data.object_store_ext_metrics()
    }
    pub(crate) fn is_stopping(&self) -> bool {
        self.stopping.load(std::sync::atomic::Ordering::Acquire)
    }
    pub fn local_machine(&self, id: u64) -> DbResult<Arc<DataMachine>> {
        let peer = self.net.peer(id).ok_or(DbError::WriterFenced)?;
        if !peer.is_healthy_voter() {
            return Err(DbError::WriterFenced);
        }
        Ok(self.data.local(id)?.machine.clone())
    }
    pub(super) async fn local_conditional(
        &self,
        id: u64,
        peer: &Peer,
        step: simpledb_storage::engine::native::transaction::Step,
        key: Bytes,
    ) -> DbResult<DataReply> {
        use simpledb_storage::engine::native::transaction::{Protocol, Step};
        let Step::Start { plan, .. } = &step else {
            return Err(DbError::WriterFenced);
        };
        // A peer rolling back the fast path may still receive a typed request.
        // Keep enforcing the condition with a fresh point barrier.
        if self.spec.dr.mode != simpledb_common::native::Mode::Balanced
            || plan.protocol != Protocol::One
            || plan.primary != id
            || plan.participants.len() != 1
        {
            return Err(DbError::WriterFenced);
        }
        let slot = self.data.local(id)?;
        let access = plan.access(id)?;
        if self.optimizations.guarded && !self.baseline.write {
            let t = peer.current_term();
            if let Some(result) = slot
                .pipeline
                .submit_inner(step.clone(), t, Some(key.clone()), true)
                .await?
            {
                return Ok(result);
            }
        }
        let DataReply::Barrier(at, ..) = self
            .local_read_inner(id, peer, &DataRead::PointBarrier(access, key.clone()), true)
            .await?
        else {
            return Err(DbError::WriterFenced);
        };
        slot.pipeline
            .submit_inner(step, at.term, Some(key), false)
            .await?
            .ok_or(DbError::WriterFenced)
    }
    pub(super) async fn local_batch_conditional(
        &self,
        id: u64,
        peer: &Peer,
        step: simpledb_storage::engine::native::transaction::Step,
        keys: Vec<Bytes>,
    ) -> DbResult<DataReply> {
        use simpledb_storage::engine::native::transaction::Step;
        if self.spec.dr.mode != simpledb_common::native::Mode::Balanced
            || !matches!(step, Step::Start { .. })
        {
            return Err(DbError::WriterFenced);
        }
        let slot = self.data.local(id)?;
        if keys.is_empty() {
            return slot.pipeline.submit(step, peer.current_term()).await;
        }
        slot.pipeline
            .submit_batch_conditional(step, peer.current_term(), keys)
            .await
    }
    pub(super) async fn local_fast_write(
        &self,
        id: u64,
        peer: &Peer,
        op: FastWriteOp,
    ) -> DbResult<DataReply> {
        if self.baseline.clock || self.baseline.write || !self.optimizations.conditional {
            return Ok(DataReply::FastWrite(None));
        }
        let slot = self.data.local(id)?;
        let reply = slot
            .pipeline
            .submit_fast_write(op, peer.current_term())
            .await?;
        if matches!(reply, DataReply::FastWriteStrict(Some(_))) {
            self.wake_strict_publisher();
        }
        Ok(reply)
    }
    pub(super) async fn local_write(
        &self,
        id: u64,
        peer: &Peer,
        action: Action,
    ) -> DbResult<DataReply> {
        let slot = self.data.local(id)?;
        match action {
            Action::Transaction(step) => {
                return slot.pipeline.submit(*step, peer.current_term()).await;
            }
            Action::Protect(proof) => {
                // Route Protect through the regular write pipeline so periodic DR publication
                // piggybacks on the active Raft propose_many batch instead of calling priority()
                // + serial.write() + synchronous Freeze across all 12 shards simultaneously.
                return slot
                    .pipeline
                    .submit_raw_action(Action::Protect(proof), peer.current_term())
                    .await;
            }
            Action::Wave(steps)
                if steps.iter().all(|s| {
                    matches!(
                        s,
                        simpledb_storage::engine::native::transaction::Step::Resolve(_)
                            | simpledb_storage::engine::native::transaction::Step::Complete { .. }
                    ) || (self.spec.dr.mode == simpledb_common::native::Mode::Balanced
                        && matches!(
                            s,
                            simpledb_storage::engine::native::transaction::Step::Decide { .. }
                        ))
                }) =>
            {
                return slot
                    .pipeline
                    .submit_raw_action(Action::Wave(steps), peer.current_term())
                    .await;
            }
            _ => {}
        }
        let waiting = slot.pipeline.priority();
        let mut seen = slot.serial.write().await;
        drop(waiting);
        let term = slot.enter(peer, &mut seen).await?;
        if let Action::Batch(b) = &action
            && slot.machine.receipt(b.request).is_none()
        {
            slot.machine.check_write(b.timestamp)?;
        }
        if let Action::Stage(b, _) | Action::Fence(b, None) = &action
            && let simpledb_storage::engine::native::gate::Operation::Rewrite { plan, .. } =
                &b.operation
            && !slot.machine.has_barrier(b.job)
        {
            slot.machine.check_write(plan.commit)?;
        }
        let incoming = match &action {
            Action::Batch(b) if slot.machine.receipt(b.request).is_none() => Some(&b.writes),
            Action::Stage(b, writes) if !slot.machine.has_barrier(b.job) => Some(writes),
            _ => None,
        };
        let reservation = if let Some(ops) = incoming {
            let bytes = ops.iter().map(|w| w.approx_bytes() as u64).sum::<u64>();
            Some(
                self.data
                    .reserve(&slot, &self.spec.dr, &self.volume.path, bytes, 0)?,
            )
        } else {
            None
        };
        let quiet = matches!(action, Action::Seal(_));
        let drop_tenant_id = match &action {
            Action::DropTenant { tenant, .. } => Some(*tenant),
            _ => None,
        };
        let cmd = slot.machine.command(term, action);
        let outcome = slot.ordered(peer, encode(&cmd)?, &mut seen).await;
        slot.pipeline.retain_unknown(&outcome, reservation);
        let receipt = outcome?;
        let result = decode::<DbResult<ResultData>>(&receipt.result)??;
        if let Some(tid) = drop_tenant_id {
            let _ = self.lock_service.evict_tenant_group(id, tid);
            self.data.copr_cache.invalidate_tenant(tid);
            if self.spec.dr.mode == simpledb_common::native::Mode::Strict {
                self.wake_strict_publisher();
            }
        }
        if quiet && slot.machine.needs_freeze() && !slot.machine.waiting_for_publication(u64::MAX) {
            // The next round is not admitted yet. Freeze at this naturally
            // drained boundary so steady prewrites cannot starve a flush.
            let freeze = Action::Freeze {
                through: slot.machine.cursor().visible_lsn,
            };
            let cmd = slot.machine.command(term, freeze);
            let ack = slot.ordered(peer, encode(&cmd)?, &mut seen).await?;
            decode::<DbResult<ResultData>>(&ack.result)??;
        }
        Ok(DataReply::Applied(result))
    }
    async fn read_bound_point(
        peer: &Peer,
        term: u64,
        view: simpledb_storage::engine::native::DataView,
        key: &Bytes,
        ts: u64,
    ) -> DbResult<DataReply> {
        let value = view.small_point(key, ts.min(view.limit())).await?;
        if !peer.is_leader_fast() || peer.current_term() != term {
            return Err(DbError::WriterFenced);
        }
        Ok(DataReply::SmallPoint(value))
    }
    pub(super) async fn local_read(
        &self,
        id: u64,
        peer: &Peer,
        q: &DataRead,
    ) -> DbResult<DataReply> {
        let leader_only = matches!(
            q,
            DataRead::SmallPoint(..)
                | DataRead::ConcurrentPoint(..)
                | DataRead::FastLeasePoint { .. }
                | DataRead::FastLeasePointBatch { .. }
                | DataRead::FastLeaseRangeLimit { .. }
        );
        self.local_read_inner(id, peer, q, leader_only).await
    }
    // A routed PointBarrier may be used to bind a follower view. Only the
    // conditional insert above consumes that barrier entirely on this leader.
    async fn local_read_inner(
        &self,
        id: u64,
        peer: &Peer,
        q: &DataRead,
        leader_only: bool,
    ) -> DbResult<DataReply> {
        if let DataRead::FastLeasePoint {
            instance,
            schema,
            min_ts,
            key,
        } = q
        {
            if self.spec.dr.mode != simpledb_common::native::Mode::Balanced
                || self.baseline.clock
                || self.baseline.separate_point
            {
                return Ok(DataReply::FastPoint(None));
            }
            let Some(at) = peer.wait_lease_read().await else {
                return Ok(DataReply::FastPoint(None));
            };
            let m = self.local_machine(id)?;
            let Some((read_ts, view)) =
                m.try_lease_point_view(at.index, *instance, *schema, *min_ts, key)
            else {
                return Ok(DataReply::FastPoint(None));
            };
            let val = view.get_raw_with_ts(key, read_ts).await?.map(|(_, b)| b);
            if !peer.is_leader_fast()
                || peer.current_term() != at.term
                || !peer.has_valid_lease()
            {
                return Ok(DataReply::FastPoint(None));
            }
            return Ok(DataReply::FastPoint(Some((read_ts, val))));
        }
        if let DataRead::FastLeasePointBatch {
            instance,
            schema,
            items,
        } = q
        {
            let n = items.len();
            if n == 0 {
                return Ok(DataReply::FastPointBatch(Vec::new()));
            }
            if n > 64
                || self.spec.dr.mode != simpledb_common::native::Mode::Balanced
                || self.baseline.clock
                || self.baseline.separate_point
            {
                return Ok(DataReply::FastPointBatch(vec![None; n]));
            }
            let Some(at) = peer.wait_lease_read().await else {
                return Ok(DataReply::FastPointBatch(vec![None; n]));
            };
            let m = self.local_machine(id)?;
            let Some((read_ts, view, mask)) =
                m.try_lease_point_views(at.index, *instance, *schema, items)
            else {
                return Ok(DataReply::FastPointBatch(vec![None; n]));
            };
            let mut hit_indices = Vec::with_capacity(n);
            let mut hit_keys = Vec::with_capacity(n);
            for (i, (&ok, (_, k))) in mask.iter().zip(items.iter()).enumerate() {
                if ok {
                    hit_indices.push(i);
                    hit_keys.push(k.clone());
                }
            }
            let vals = view.multi_get_raw(&hit_keys, read_ts).await?;
            if !peer.is_leader_fast()
                || peer.current_term() != at.term
                || !peer.has_valid_lease()
            {
                return Ok(DataReply::FastPointBatch(vec![None; n]));
            }
            let mut out = vec![None; n];
            for (i, val) in hit_indices.into_iter().zip(vals) {
                out[i] = Some((read_ts, val));
            }
            return Ok(DataReply::FastPointBatch(out));
        }
        if let DataRead::FastLeaseRangeLimit {
            instance,
            schema,
            min_ts,
            start,
            end,
            limit,
            reverse,
            col_mask,
        } = q
        {
            if self.spec.dr.mode != simpledb_common::native::Mode::Balanced
                || self.baseline.clock
                || self.baseline.separate_point
            {
                return Ok(DataReply::FastRange(None));
            }
            let Some(at) = peer.wait_lease_read().await else {
                return Ok(DataReply::FastRange(None));
            };
            let m = self.local_machine(id)?;
            let Some((read_ts, view)) =
                m.try_lease_range_view(at.index, *instance, *schema, *min_ts, start, end)
            else {
                return Ok(DataReply::FastRange(None));
            };
            let lim = (*limit).clamp(1, 4096);
            let entries = view
                .scan_raw_ordered_projected(
                    start,
                    end,
                    read_ts,
                    Some(lim),
                    *reverse,
                    col_mask.as_deref(),
                )
                .await?;
            if !peer.is_leader_fast()
                || peer.current_term() != at.term
                || !peer.has_valid_lease()
            {
                return Ok(DataReply::FastRange(None));
            }
            return Ok(DataReply::FastRange(Some((read_ts, entries))));
        }
        if let DataRead::Barrier(access)
        | DataRead::PointBarrier(access, _)
        | DataRead::SmallPoint(access, _)
        | DataRead::ConcurrentPoint(access, _) = q
        {
            let slot = self.data.local(id)?;
            let m = &slot.machine;
            let before = std::time::Instant::now();
            let point = matches!(
                q,
                DataRead::PointBarrier(..)
                    | DataRead::SmallPoint(..)
                    | DataRead::ConcurrentPoint(..)
            );
            // The sender checks the snapshot ticket. A receiving leader must
            // also opt in locally. Only the initial proof gets the point tag.
            let concurrent = leader_only
                && self.optimizations.point
                && self.spec.dr.mode == simpledb_common::native::Mode::Balanced
                && matches!(q, DataRead::ConcurrentPoint(..));
            // Do not suppress write coalescing/pipelining for concurrent point reads
            // that can bind lock-free without ever contending on slot.serial.
            let waiting = (!concurrent).then(|| slot.pipeline.priority()).flatten();
            let queue =
                concurrent && self.optimizations.point_queue && slot.serial.try_read().is_err();
            let point_id =
                (concurrent && self.optimizations.trace).then(|| Uuid::new_v4().as_u64_pair().0);
            let proof = async {
                if let Some(id) = point_id {
                    peer.read_index_point_traced(id).await
                } else if concurrent {
                    peer.read_index_point().await
                } else if leader_only {
                    peer.read_index_local().await
                } else {
                    peer.read_index().await
                }
            };
            let (mut at, proved, order, yielded) = pipeline::order_point_retry(
                &slot.serial,
                proof,
                |at| match q {
                    DataRead::ConcurrentPoint(_, key) if concurrent => {
                        match slot.pipeline.bind_point_attempt(m, peer, at, access, key) {
                            pipeline::BindAttempt::Bound(view) => {
                                pipeline::BindAttempt::Bound((view, key))
                            }
                            pipeline::BindAttempt::Validating => pipeline::BindAttempt::Validating,
                            pipeline::BindAttempt::Fallback => pipeline::BindAttempt::Fallback,
                        }
                    }
                    _ => pipeline::BindAttempt::Fallback,
                },
                queue,
            )
            .await?;
            drop(waiting);
            if queue {
                slot.pipeline.record_turn(yielded);
            }
            if point {
                let proof = proved.duration_since(before);
                let ordering = proved.elapsed();
                slot.pipeline.record_read(proof, ordering);
                if concurrent && self.optimizations.trace {
                    tracing::debug!(
                        target: "simpledb::native_perf",
                        group = id, term = at.term, index = at.index, point_id,
                        proof_us = proof.as_micros() as u64,
                        after_proof_us = ordering.as_micros() as u64,
                        queue, yielded, bound = matches!(order, pipeline::Order::Bound(_)),
                        "point ordered"
                    );
                }
            }
            let read_guard = match order {
                pipeline::Order::Bound((view, key)) => {
                    return Self::read_bound_point(peer, at.term, view, key, access.ts).await;
                }
                pipeline::Order::Turn(guard) => guard,
            };
            let try_advance_prefix = |at: &mut Position, latest: u64| -> bool {
                if latest <= at.index { return true; }
                let (applied, committed) = (peer.applied_index(), peer.committed_index());
                if peer.is_serving_leader()
                    && peer.is_leader_fast()
                    && peer.current_term() == at.term
                    && peer.config_index() <= at.index
                    && applied >= latest
                    && committed >= applied
                    && peer.is_healthy_fast()
                {
                    at.index = applied;
                    true
                } else {
                    false
                }
            };
            let check_pending = || -> DbResult<()> {
                m.check_access(access)?;
                if let DataRead::PointBarrier(_, key)
                | DataRead::SmallPoint(_, key)
                | DataRead::ConcurrentPoint(_, key) = q
                {
                    m.check_point_pending(access, key)
                } else if m.waiting_for_publication(access.ts) {
                    Err(crate::busy_err("read waiting for publication"))
                } else if m.has_pending_read(access) {
                    Err(crate::busy_err("read waiting for primary decision"))
                } else {
                    Ok(())
                }
            };
            // Fast concurrent shared-read path: multiple readers execute in parallel
            // whenever leadership term is already established and read_floor covers access.ts.
            if *read_guard == at.term
                && peer.is_leader_fast()
                && peer.current_term() == at.term
                && try_advance_prefix(&mut at, *m.subscribe().borrow())
            {
                let cur = m.cursor();
                if cur.read_floor >= access.ts
                    && cur.clock.is_some_and(|p| p.exclusive >= access.proof.exclusive)
                {
                    check_pending()?;
                    m.observe(access.ts);
                    if peer.current_term() != at.term || !peer.is_leader_fast() {
                        return Err(DbError::WriterFenced);
                    }
                    if let DataRead::SmallPoint(_, key) | DataRead::ConcurrentPoint(_, key) = q {
                        if cur.activated.is_none() || cur.protected_index == 0 {
                            return Err(crate::busy_err("initial baseline not installed"));
                        }
                        let view = m.view();
                        drop(read_guard);
                        return Self::read_bound_point(peer, at.term, view, key, access.ts).await;
                    }
                    return Ok(DataReply::Barrier(at, Box::new(cur), m.max_read()));
                }
            }
            drop(read_guard);
            let waiting = slot.pipeline.priority();
            let mut seen = slot.serial.write().await;
            drop(waiting);
            if slot.enter(peer, &mut seen).await? != at.term {
                return Err(DbError::WriterFenced);
            }
            // A write, resolution or Protect may have won the serial gate while this reader
            // was collecting its batched proof; strengthen the index or fetch a fresh read_index.
            if !try_advance_prefix(&mut at, *m.subscribe().borrow()) {
                at = peer.read_index().await?;
                if *seen != at.term || *m.subscribe().borrow() > at.index {
                    return Err(DbError::WriterFenced);
                }
            }
            let cur = m.cursor();
            check_pending()?;
            if cur.read_floor < access.ts
                || cur
                    .clock
                    .is_none_or(|p| p.exclusive < access.proof.exclusive)
            {
                let cmd = m.command(
                    at.term,
                    Action::ReadFloor {
                        proof: access.proof,
                        observed: access.ts,
                    },
                );
                let receipt = slot.ordered(peer, encode(&cmd)?, &mut seen).await?;
                decode::<DbResult<ResultData>>(&receipt.result)??;
                at = receipt.position;
            }
            m.observe(access.ts);
            if peer.current_term() != at.term || !peer.is_leader_fast() {
                return Err(DbError::WriterFenced);
            }
            if let DataRead::SmallPoint(_, key) | DataRead::ConcurrentPoint(_, key) = q {
                let bound = m.cursor();
                if bound.activated.is_none() || bound.protected_index == 0 {
                    return Err(crate::busy_err("initial baseline not installed"));
                }
                // No follower catchup or second quorum read. Bind the view
                // while sequenced and release the gate before any SST I/O.
                let view = m.view();
                drop(seen);
                return Self::read_bound_point(peer, at.term, view, key, access.ts).await;
            }
            return Ok(DataReply::Barrier(at, Box::new(m.cursor()), m.max_read()));
        }
        let machine = self.local_machine(id)?;
        // These requests return a complete result from this leader and
        // never ask an ingress replica to serve a view at the proof index.
        let at = match q {
            DataRead::Unfinished
            | DataRead::Archive { .. }
            | DataRead::Transaction(_)
            | DataRead::StrictWindow { .. }
            | DataRead::StrictArchive { .. } => peer.read_index_local().await?,
            _ => peer.read_index().await?,
        };
        let reply = match q {
            DataRead::Compute {
                access,
                context,
                request,
                deadline_ms,
                ..
            } => {
                machine.check_access(access)?;
                let view = machine.view();
                let out = self
                    .compute(view, access, context, request, *deadline_ms)
                    .await?;
                DataReply::Computed(out)
            }
            DataRead::StrictWindow { after, round } => {
                DataReply::StrictWindow(machine.strict_window(*after, *round)?)
            }
            DataRead::StrictArchive {
                prior,
                owner,
                round,
                end,
                lsn,
            } => {
                if owner.identity != self.spec.identity {
                    return Err(DbError::WriterFenced);
                }
                machine.strict_target(prior.position.index, *round, *end, *lsn)?;
                let p = self
                    .backup
                    .repo
                    .archive(peer, owner, *round, prior, *end, *lsn)
                    .await?;
                DataReply::Captured(p)
            }
            DataRead::ArchiveWitness { from, through } => {
                DataReply::ArchiveWitness(self.archive_witness(peer, *from, *through).await?)
            }
            DataRead::Archive { prior, owner, seal } => {
                if machine.cursor().sealed.as_ref() != Some(seal)
                    || owner.identity != self.spec.identity
                {
                    return Err(DbError::WriterFenced);
                }
                let slot = self.data.local(id)?;
                let mut cache = slot.upload.lock().await;
                let piece = if let Some(p) = cache
                    .as_ref()
                    .filter(|p| &p.seal == seal && &p.prior == prior && &p.owner == owner)
                {
                    p.piece.clone()
                } else {
                    let piece = self
                        .backup
                        .repo
                        .archive(peer, owner, seal.round, prior, seal.at, seal.lsn)
                        .await?;
                    *cache = Some(CachedUpload {
                        prior: prior.clone(),
                        owner: owner.clone(),
                        seal: seal.clone(),
                        piece: piece.clone(),
                    });
                    piece
                };
                DataReply::Captured(piece)
            }
            DataRead::Capture => {
                let snapshot = peer.capture().await?;
                let cursor = machine.cursor();
                if cursor.last_changed > snapshot.position.index {
                    return Err(crate::busy_err("base changed"));
                }
                let content = self.backup.repo.put(snapshot.result.into()).await?;
                DataReply::Captured(simpledb_storage::backup::Piece {
                    position: snapshot.position,
                    first: 0,
                    content,
                    lsn: cursor.lsn,
                })
            }
            DataRead::Barrier(_)
            | DataRead::PointBarrier(_, _)
            | DataRead::SmallPoint(_, _)
            | DataRead::ConcurrentPoint(..)
            | DataRead::FastLeasePoint { .. }
            | DataRead::FastLeasePointBatch { .. }
            | DataRead::FastLeaseRangeLimit { .. } => {
                unreachable!()
            }
            DataRead::Progress => DataReply::Progress(at, Box::new(machine.cursor())),
            DataRead::Transaction(id) => {
                DataReply::Transaction(machine.transaction_status(*id).map(Box::new))
            }
            DataRead::Unfinished => DataReply::Unfinished(machine.unfinished()),
            DataRead::Resolve(key) => DataReply::Resolution(machine.receipt(*key)),
            DataRead::Version { access, key } => {
                machine.check_access(access)?;
                let view = machine.view();
                DataReply::Version(
                    view.get_latest_commit_ts(key, access.ts.min(view.limit()))
                        .await?,
                )
            }
            DataRead::Page {
                access,
                start,
                end,
                rows,
                bytes,
                reverse,
            } => {
                machine.check_access(access)?;
                let view = machine.view();
                let ts = access.ts.min(view.limit());
                let rows = (*rows).clamp(1, 8192);
                let bytes = (*bytes).clamp(1, 4 << 20);
                if *reverse {
                    let mut entries = view
                        .scan_raw_ordered(start, end, ts, Some(rows + 1), true)
                        .await?;
                    let mut used = 0usize;
                    let n = entries
                        .iter()
                        .take(rows)
                        .take_while(|(k, v)| {
                            let first = used == 0;
                            used = used.saturating_add(k.len() + v.len());
                            first || used <= bytes
                        })
                        .count();
                    let more = n < entries.len();
                    entries.truncate(n);
                    DataReply::Page(entries, more)
                } else {
                    let p = view.scan_raw_budgeted(start, end, ts, rows, bytes).await?;
                    DataReply::Page(p.entries, p.has_more)
                }
            }
            DataRead::Point { key, ts } => {
                let view = machine.view();
                DataReply::Point(
                    view.get_raw_with_ts(key, ts.unwrap_or(view.limit()).min(view.limit()))
                        .await?,
                )
            }
            DataRead::PointAccess { access, key } => {
                machine.check_access(access)?;
                let view = machine.view();
                DataReply::Point(
                    view.get_raw_with_ts(key, access.ts.min(view.limit()))
                        .await?,
                )
            }
            DataRead::MultiPoint { access, keys } => {
                machine.check_access(access)?;
                let view = machine.view();
                let ts = access.ts.min(view.limit());
                DataReply::MultiPoint(view.multi_get_raw(keys, ts).await?)
            }
        };
        if !peer.is_leader_fast() || peer.current_term() != at.term {
            return Err(DbError::WriterFenced);
        }
        Ok(reply)
    }
    pub async fn read_barrier(
        &self,
        id: u64,
        snap: &Snapshot,
        tables: Vec<u64>,
    ) -> DbResult<(Position, Frontier)> {
        self.read_barrier_floor(id, snap, tables)
            .await
            .map(|(at, frontier, _)| (at, frontier))
    }
    pub async fn read_barrier_floor(
        &self,
        id: u64,
        snap: &Snapshot,
        tables: Vec<u64>,
    ) -> DbResult<(Position, Frontier, u64)> {
        self.read_barrier_for(id, snap, tables, None).await
    }
    pub async fn small_point(
        &self,
        id: u64,
        snap: &Snapshot,
        key: Bytes,
    ) -> DbResult<Option<simpledb_storage::engine::native::PointVersion>> {
        self.small_point_at(id, snap, snap.ts, key).await
    }
    /// Lock-free `ConcurrentPoint` lookup at `ts <= snap.ts`, supporting both autocommit
    /// (`ts == snap.ts`) and interactive transactions (`ts == tx.read_ts < snap.ts`) in
    /// Balanced mode without falling back to a 2-RPC `Barrier` + `Point` round-trip.
    pub async fn small_point_at(
        &self,
        id: u64,
        snap: &Snapshot,
        ts: u64,
        key: Bytes,
    ) -> DbResult<Option<simpledb_storage::engine::native::PointVersion>> {
        let mut a = Self::access(snap, vec![]);
        a.ts = ts.min(snap.ts);
        let point = if self.optimizations.point
            && !snap.historical
            && snap.ts == snap.ticket.first
            && self.spec.dr.mode == simpledb_common::native::Mode::Balanced
        {
            DataRead::ConcurrentPoint(a, key)
        } else {
            DataRead::SmallPoint(a, key)
        };
        match self.read_group(id, point).await? {
            DataReply::SmallPoint(point) => Ok(point),
            _ => Err(crate::cor_err("invalid point response")),
        }
    }
    /// Single-shard leader-side fast write (`FastWriteOp::Insert` / `AtomicUpdate` / `InsertBatch`)
    /// in both `Mode::Balanced` and `Mode::Strict` with a Meta TSO lower bound preserving Snapshot
    /// Isolation & External Consistency (`INV-EC-1`), and full zero-loss S3 archive protection
    /// (`wait_strict_protected`) before client ACK in `Mode::Strict`.
    pub async fn fast_single_write(
        &self,
        id: u64,
        mut op: FastWriteOp,
    ) -> DbResult<Option<(u64, u64)>> {
        if self.baseline.clock || self.baseline.write || !self.optimizations.conditional {
            return Ok(None);
        }
        let _commit_guard = self.track_commit()?;
        // INV-EC-1: Acquire a Meta TSO lower bound strictly above all prior snapshots and completed
        // cross-shard writes before committing so a quiet shard can never commit behind an already-
        // issued snapshot or earlier real-time write on another shard.
        let ticket = match self
            .timestamp(super::Demand {
                instance: Some(op.instance()),
                floor: op.min_ts(),
                ..Default::default()
            })
            .await
        {
            Ok(t) => t,
            Err(DbError::WriterFenced) => return Ok(None),
            Err(e) => return Err(e),
        };
        if ticket.schema != op.schema() || ticket.sealing {
            return Ok(None);
        }
        op.raise_min_ts(ticket.first);
        op.set_guard(ticket.guard);
        struct FastWriteAck {
            commit_ts: u64,
            affected: u64,
            strict_pos: Option<(Position, u64)>,
        }
        let call = Call::FastWrite(id, Box::new(op));
        let is_strict = self.spec.dr.mode == simpledb_common::native::Mode::Strict;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(12);
        let mut published = is_strict.then(|| self.publication_updates());
        let mut seal_retries = 0u8;
        let mut pub_wait_ms = 1u64;
        let reply: Option<FastWriteAck> = loop {
            if let Ok(clk) = self.local_clock()
                && clk.sealing
                && self.optimizations.seal_notify
            {
                let mut rx = self.meta.seal_updates();
                let _ = tokio::time::timeout(
                    Duration::from_millis(100),
                    rx.wait_for(|round| *round >= clk.round),
                )
                .await;
            }
            let r = match self.route(id, &call).await {
                Ok(Reply::Data(DataReply::FastWrite(Some((commit_ts, affected))))) => {
                    if is_strict {
                        return Err(DbError::CommitOutcomeUnknown(format!(
                            "strict fast write {commit_ts} missing archive position"
                        )));
                    }
                    Some(FastWriteAck {
                        commit_ts,
                        affected,
                        strict_pos: None,
                    })
                }
                Ok(Reply::Data(DataReply::FastWriteStrict(Some((
                    commit_ts,
                    affected,
                    pos,
                    round,
                ))))) => Some(FastWriteAck {
                    commit_ts,
                    affected,
                    strict_pos: Some((pos, round)),
                }),
                Ok(Reply::Data(DataReply::FastWrite(None) | DataReply::FastWriteStrict(None))) => {
                    None
                }
                Ok(_) => None,
                Err(DbError::WriterFenced) => None,
                Err(DbError::ServerBusy(msg))
                    if is_strict && msg == "waiting for publication" =>
                {
                    let now = tokio::time::Instant::now();
                    if now >= deadline {
                        return Err(DbError::ServerBusy(msg));
                    }
                    self.wake_strict_publisher();
                    let step = Duration::from_millis(pub_wait_ms).min(deadline - now);
                    if let Some(rx) = published.as_mut() {
                        if tokio::time::timeout(step, rx.changed()).await.is_ok() {
                            pub_wait_ms = 1;
                            let settle = Duration::from_millis(1)
                                .min(deadline.saturating_duration_since(tokio::time::Instant::now()));
                            if !settle.is_zero() {
                                tokio::time::sleep(settle).await;
                            }
                        } else {
                            pub_wait_ms = (pub_wait_ms + 1).min(5);
                        }
                    } else {
                        tokio::time::sleep(step).await;
                        pub_wait_ms = (pub_wait_ms + 1).min(5);
                    }
                    continue;
                }
                Err(e) => return Err(e),
            };
            if r.is_some()
                || seal_retries >= 1
                || !self.optimizations.seal_notify
                || !self.local_clock().is_ok_and(|c| c.sealing)
            {
                break r;
            }
            seal_retries += 1;
        };
        if let Some(FastWriteAck {
            commit_ts,
            affected,
            strict_pos,
        }) = reply
        {
            // Preserve strict external consistency (INV-EC-1): ensure Meta M has passed `commit_ts`.
            // Once M advances to wall-clock `now_ms << 18`, the next ~200k writes satisfy
            // `commit_ts <= max_known_m_ts + 1` with zero Meta TSO RPCs.
            let advance_m = async {
                if commit_ts > self.max_known_m_ts().saturating_add(1) {
                    self.timestamp(super::Demand {
                        floor: commit_ts,
                        ..Default::default()
                    })
                    .await
                    .map_err(|_| DbError::CommitOutcomeUnknown(format!("fast write {commit_ts}")))?;
                }
                Ok::<_, DbError>(())
            };
            if is_strict {
                let Some((pos, round)) = strict_pos else {
                    return Err(DbError::CommitOutcomeUnknown(format!(
                        "strict fast write {commit_ts} missing archive position"
                    )));
                };
                // Zero-loss DR safety: NEVER acknowledge a Mode::Strict write until the
                // committed Raft entry is covered by a published S3 `strict_prefix` proof.
                let protect = self.wait_strict_protected(pos, round, Duration::from_secs(12));
                tokio::try_join!(advance_m, protect)?;
            } else {
                advance_m.await?;
            }
            return Ok(Some((commit_ts, affected)));
        }
        Ok(None)
    }
    /// 0-hop (local leased leader) or 1-hop (remote leased leader) linearizable single-key
    /// point lookup bypassing Meta TSO and `slot.serial` locks in Balanced mode.
    pub async fn fast_lease_point(
        &self,
        id: u64,
        schema: u64,
        min_ts: u64,
        key: Bytes,
    ) -> DbResult<Option<(u64, Option<Bytes>)>> {
        if self.spec.dr.mode != simpledb_common::native::Mode::Balanced
            || self.baseline.clock
            || self.baseline.separate_point
        {
            return Ok(None);
        }
        let instance = self.clock.instance();
        if let (Ok(m), Some(peer)) = (self.local_machine(id), self.net.peer(id))
            && peer.is_healthy_fast()
            && let Some(at) = peer.wait_lease_read().await
        {
            let Some((read_ts, view)) =
                m.try_lease_point_view(at.index, instance, schema, min_ts, &key)
            else {
                return Ok(None);
            };
            let val = view.get_raw_with_ts(&key, read_ts).await?.map(|(_, b)| b);
            if !peer.is_leader_fast()
                || peer.current_term() != at.term
                || !peer.has_valid_lease()
            {
                return Ok(None);
            }
            return Ok(Some((read_ts, val)));
        }
        match self
            .read_group(
                id,
                DataRead::FastLeasePoint {
                    instance,
                    schema,
                    min_ts,
                    key,
                },
            )
            .await
        {
            Ok(DataReply::FastPoint(v)) => Ok(v),
            Ok(_) => Ok(None),
            Err(DbError::WriterFenced | DbError::ServerBusy(_)) => Ok(None),
            Err(e) => Err(e),
        }
    }
    /// 0-hop (local leased leader) or 1-hop (remote leased leader) linearizable single-partition
    /// ordered PK range LIMIT scan bypassing Meta TSO, `DistributedRuntime`, and `CellTask`.
    #[allow(clippy::too_many_arguments)]
    pub async fn fast_lease_range_limit(
        &self,
        id: u64,
        schema: u64,
        min_ts: u64,
        start: Bytes,
        end: Bytes,
        limit: usize,
        reverse: bool,
        col_mask: Option<Vec<bool>>,
    ) -> DbResult<Option<(u64, Vec<(Bytes, Bytes)>)>> {
        if self.spec.dr.mode != simpledb_common::native::Mode::Balanced
            || self.baseline.clock
            || self.baseline.separate_point
        {
            return Ok(None);
        }
        let instance = self.clock.instance();
        let lim = limit.clamp(1, 4096);
        if let (Ok(m), Some(peer)) = (self.local_machine(id), self.net.peer(id))
            && peer.is_healthy_fast()
            && let Some(at) = peer.wait_lease_read().await
        {
            let Some((read_ts, view)) =
                m.try_lease_range_view(at.index, instance, schema, min_ts, &start, &end)
            else {
                return Ok(None);
            };
            let entries = view
                .scan_raw_ordered_projected(
                    &start,
                    &end,
                    read_ts,
                    Some(lim),
                    reverse,
                    col_mask.as_deref(),
                )
                .await?;
            if !peer.is_leader_fast()
                || peer.current_term() != at.term
                || !peer.has_valid_lease()
            {
                return Ok(None);
            }
            return Ok(Some((read_ts, entries)));
        }
        match self
            .read_group(
                id,
                DataRead::FastLeaseRangeLimit {
                    instance,
                    schema,
                    min_ts,
                    start,
                    end,
                    limit: lim,
                    reverse,
                    col_mask,
                },
            )
            .await
        {
            Ok(DataReply::FastRange(v)) => Ok(v),
            Ok(_) => Ok(None),
            Err(DbError::WriterFenced | DbError::ServerBusy(_)) => Ok(None),
            Err(e) => Err(e),
        }
    }
    fn access(snap: &Snapshot, tables: Vec<u64>) -> Access {
        Access {
            instance: snap.instance,
            ts: snap.ts,
            proof: snap.ticket.guard,
            tables,
            schema: snap.ticket.schema,
            epoch: 1,
        }
    }
    pub async fn read_barrier_for(
        &self,
        id: u64,
        snap: &super::Snapshot,
        tables: Vec<u64>,
        key: Option<Bytes>,
    ) -> DbResult<(Position, Frontier, u64)> {
        let access = Self::access(snap, tables);
        let q = match key {
            Some(k) => DataRead::PointBarrier(access, k),
            None => DataRead::Barrier(access),
        };
        match self.read_group(id, q).await? {
            DataReply::Barrier(at, cur, floor) => Ok((at, *cur, floor)),
            _ => Err(crate::cor_err("missing read proof")),
        }
    }
    pub async fn read_group(&self, id: u64, q: DataRead) -> DbResult<DataReply> {
        match self.route(id, &Call::DataRead(id, q)).await? {
            Reply::Data(v) => Ok(v),
            _ => Err(crate::cor_err("unexpected data read reply")),
        }
    }
    pub async fn write_group(&self, id: u64, command: Action) -> DbResult<ResultData> {
        match self.route(id, &Call::DataWrite(id, command)).await? {
            Reply::Data(DataReply::Applied(v)) => Ok(v),
            _ => Err(crate::cor_err("unexpected data write reply")),
        }
    }

    pub fn local_tenant_storage_bytes(&self, tid: simpledb_common::TenantId) -> u64 {
        self.data
            .slots
            .read()
            .values()
            .fold(0u64, |acc, s| acc.saturating_add(s.machine.tenant_storage_bytes(tid)))
    }

    pub fn local_all_tenant_storage_bytes(
        &self,
    ) -> std::collections::HashMap<simpledb_common::TenantId, u64> {
        let mut totals = std::collections::HashMap::new();
        for s in self.data.slots.read().values() {
            for (tid, bytes) in s.machine.all_tenant_storage_bytes() {
                let e = totals.entry(tid).or_insert(0u64);
                *e = e.saturating_add(bytes);
            }
        }
        totals
    }

    /// Deterministically purge `tenant` on Data Raft group `group` at `(ts, round)`.
    /// In `Mode::Strict`, waits until an S3 Strict archive proof covers the committed
    /// `Action::DropTenant` Raft position before returning.
    pub async fn drop_tenant_group(
        &self,
        group: u64,
        tenant: simpledb_common::TenantId,
        ts: u64,
        round: u64,
    ) -> DbResult<Position> {
        if tenant == 0 || tenant == simpledb_common::DEFAULT_TENANT_ID {
            return Err(DbError::Forbidden(
                "cannot drop built-in default tenant".into(),
            ));
        }
        let ResultData::DroppedTenant { at, cursor } = self
            .write_group(group, Action::DropTenant { tenant, ts, round })
            .await?
        else {
            return Err(crate::cor_err("unexpected drop_tenant_group reply"));
        };
        if self.spec.dr.mode == simpledb_common::native::Mode::Strict
            && cursor.protected_index < at.index
        {
            let proof = self
                .wait_strict_protected(at, round, Duration::from_secs(15))
                .await?;
            // Ensure the shard leader has exposed the archived drop before returning.
            let DataReply::Progress(_, f) = self.read_group(group, DataRead::Progress).await?
            else {
                return Err(crate::cor_err("unexpected progress reply"));
            };
            if f.protected_index < at.index && f.publication <= proof.sequence {
                let _ = self.write_group(group, Action::Protect(proof)).await;
            }
        }
        Ok(at)
    }

    async fn settle_unfinished_tenant_txns(
        &self,
        tenant: simpledb_common::TenantId,
        group_ids: &[u64],
    ) -> DbResult<()> {
        use futures::{StreamExt, TryStreamExt, stream};
        use simpledb_storage::engine::native::transaction::{Protocol, Status};

        let pending = stream::iter(group_ids.iter().copied())
            .map(|g| async move {
                match self.read_group(g, DataRead::Unfinished).await? {
                    DataReply::Unfinished(v) => Ok::<_, DbError>(v),
                    _ => Err(crate::cor_err("unexpected unfinished reply")),
                }
            })
            .buffer_unordered(16)
            .try_collect::<Vec<_>>()
            .await?;
        let mut tenant_jobs: BTreeMap<Uuid, Status> = BTreeMap::new();
        for s in pending.into_iter().flatten() {
            if s.plan().tenant != tenant {
                continue;
            }
            let id = s.plan().id;
            // Prefer `Status::Final` over `Status::Prepared` if the primary already decided
            // while a secondary still reports `Prepared`, preserving 2PC atomicity.
            if !matches!(tenant_jobs.get(&id), Some(Status::Final { .. })) {
                tenant_jobs.insert(id, s);
            }
        }
        if !tenant_jobs.is_empty() {
            stream::iter(tenant_jobs.into_values())
                .map(|s| async move {
                    let v = match s {
                        Status::Final { verdict, .. } => verdict,
                        Status::Prepared(p, _) if p.protocol == Protocol::AsyncOneRtt => {
                            self.settle_async_1rtt(&p, true).await?
                        }
                        Status::Prepared(p, w) => self.abort_with_witness(&p, Some(&w)).await?,
                    };
                    self.complete_secondaries(&v).await
                })
                .buffer_unordered(16)
                .try_collect::<Vec<_>>()
                .await?;
        }
        Ok(())
    }

    /// Coordinate cluster-wide tenant fencing, in-flight 2PC settlement, and deterministic
    /// `Action::DropTenant` fan-out across all active Data Raft groups.
    pub async fn drop_tenant_all_groups(&self, tenant: simpledb_common::TenantId) -> DbResult<u64> {
        use futures::{StreamExt, TryStreamExt, stream};

        if tenant == 0 || tenant == simpledb_common::DEFAULT_TENANT_ID {
            return Err(DbError::Forbidden(
                "cannot drop built-in default tenant".into(),
            ));
        }
        // 1. Immediately fence active sessions, queries, txns, distributed row locks, and
        //    coprocessor cache entries for `tenant` across all cluster nodes (including non-Meta).
        self.broadcast_fence_tenant(tenant).await;

        let group_ids: Vec<u64> = self.spec.groups().skip(1).map(|g| g.id).collect();
        // 2. Settle any unfinished 2PC transactions belonging to `tenant` before dropping shards
        //    so cross-shard DR archive audits never observe half-settled tenant transactions.
        self.settle_unfinished_tenant_txns(tenant, &group_ids)
            .await?;

        // 3. Fan out `Action::DropTenant` across every Data Raft group, retrying cleanly on
        //    concurrent round seals, racing 2PC prewrites, or shard timestamp advances.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        let all_groups = Arc::new(group_ids.clone());
        let drop_timestamps: Vec<u64> = stream::iter(group_ids)
            .map(|gid| {
                let all_groups = Arc::clone(&all_groups);
                async move {
                    let mut backoff = Duration::from_millis(15);
                    loop {
                        let DataReply::Progress(_, f) =
                            self.read_group(gid, DataRead::Progress).await?
                        else {
                            return Err(crate::cor_err("unexpected progress reply"));
                        };
                        if f.closing.is_some() {
                            if tokio::time::Instant::now() >= deadline {
                                return Err(crate::busy_err(
                                    "waiting for closing round before tenant drop",
                                ));
                            }
                            tokio::time::sleep(backoff).await;
                            backoff = (backoff * 2).min(Duration::from_millis(150));
                            continue;
                        }
                        let floor = f.timestamp.max(f.read_floor).max(f.gc);
                        let ticket = self
                            .timestamp(super::Demand {
                                floor,
                                ..Default::default()
                            })
                            .await?;
                        if ticket.sealing || ticket.round != f.round {
                            if tokio::time::Instant::now() >= deadline {
                                return Err(crate::busy_err(
                                    "waiting for active recovery round before tenant drop",
                                ));
                            }
                            tokio::time::sleep(backoff).await;
                            backoff = (backoff * 2).min(Duration::from_millis(150));
                            continue;
                        }
                        let drop_ts = ticket.guard.next_commit(ticket.first.max(f.timestamp))?;
                        if f.clock
                            .is_some_and(|c| c.next_commit(drop_ts.saturating_sub(1)).is_err())
                        {
                            let _ = self
                                .write_group(
                                    gid,
                                    Action::ReadFloor {
                                        proof: ticket.guard,
                                        observed: 0,
                                    },
                                )
                                .await;
                        }
                        match self
                            .drop_tenant_group(gid, tenant, drop_ts, ticket.round)
                            .await
                        {
                            Ok(_) => return Ok::<_, DbError>(drop_ts),
                            Err(DbError::ServerBusy(ref msg))
                                if msg.contains("unfinished tenant transactions pending")
                                    && tokio::time::Instant::now() < deadline =>
                            {
                                tracing::debug!(
                                    group = gid,
                                    tenant,
                                    "settling racing 2PC transactions before retrying drop_tenant_group"
                                );
                                if let Err(se) = self
                                    .settle_unfinished_tenant_txns(tenant, &all_groups)
                                    .await
                                {
                                    tracing::debug!(
                                        group = gid,
                                        tenant,
                                        %se,
                                        "re-settling unfinished tenant txns pending"
                                    );
                                }
                                tokio::time::sleep(backoff).await;
                                backoff = (backoff * 2).min(Duration::from_millis(150));
                            }
                            Err(e)
                                if (matches!(
                                    &e,
                                    DbError::ServerBusy(_)
                                        | DbError::WriteConflict(_)
                                        | DbError::WriterFenced
                                )) && tokio::time::Instant::now() < deadline =>
                            {
                                tracing::debug!(group = gid, tenant, %e, "retrying drop_tenant_group");
                                tokio::time::sleep(backoff).await;
                                backoff = (backoff * 2).min(Duration::from_millis(150));
                            }
                            Err(e) => return Err(e),
                        }
                    }
                }
            })
            .buffer_unordered(16)
            .try_collect()
            .await?;

        let max_drop_ts = drop_timestamps.into_iter().max().unwrap_or(0);
        if max_drop_ts > self.max_known_m_ts().saturating_add(1) {
            let _ = self
                .timestamp(super::Demand {
                    floor: max_drop_ts,
                    ..Default::default()
                })
                .await;
        }
        Ok(max_drop_ts)
    }

    /// Trigger a freeze + flush on every Data Raft group that currently has un-flushed entries
    /// in its active MemTable, waiting until each frozen MemTable is installed as an L0 SST.
    pub async fn flush_all_groups(&self) -> DbResult<()> {
        use futures::{StreamExt, TryStreamExt, stream};

        let group_ids: Vec<u64> = self.spec.groups().skip(1).map(|g| g.id).collect();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        stream::iter(group_ids)
            .map(|gid| async move {
                let target_manifest = loop {
                    let DataReply::Progress(_, f) =
                        self.read_group(gid, DataRead::Progress).await?
                    else {
                        return Err(crate::cor_err("unexpected progress reply"));
                    };
                    if f.visible_lsn == 0 {
                        return Ok::<_, DbError>(());
                    }
                    if self.spec.dr.mode == simpledb_common::native::Mode::Strict
                        && f.pending_writes > 0
                    {
                        self.wake_strict_publisher();
                        if tokio::time::Instant::now() >= deadline {
                            return Err(crate::busy_err("strict publication pending before flush"));
                        }
                        tokio::time::sleep(Duration::from_millis(25)).await;
                        continue;
                    }
                    match self
                        .write_group(gid, Action::Freeze { through: f.visible_lsn })
                        .await
                    {
                        Ok(_) => break f.manifest.saturating_add(1),
                        Err(DbError::WriteConflict(_)) => {
                            // Active memtable was already empty or boundary shifted; nothing to flush.
                            return Ok(());
                        }
                        Err(DbError::ServerBusy(_)) if tokio::time::Instant::now() < deadline => {
                            tokio::time::sleep(Duration::from_millis(25)).await;
                        }
                        Err(e) => return Err(e),
                    }
                };
                loop {
                    let DataReply::Progress(_, f) =
                        self.read_group(gid, DataRead::Progress).await?
                    else {
                        return Err(crate::cor_err("unexpected progress reply"));
                    };
                    if f.manifest >= target_manifest {
                        return Ok(());
                    }
                    if tokio::time::Instant::now() >= deadline {
                        return Err(crate::busy_err("flush install timeout"));
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            })
            .buffer_unordered(16)
            .try_collect::<Vec<_>>()
            .await?;
        Ok(())
    }
    pub(super) async fn mount(&self, g: &Group, peer_id: u64) -> DbResult<()> {
        let id = g.id;
        let pool = self
            .data
            .pool
            .get_or_try_init(|| async {
                let workers = std::thread::available_parallelism()
                    .map(|n| (n.get() / 2).clamp(4, 8))
                    .unwrap_or(4);
                let p = Pool::open(&self.volume.path.join("data"), &self.net, false, workers)?;
                p.merge_writes(!self.baseline.sync);
                Ok::<_, DbError>(p)
            })
            .await?;
        let machine = DataMachine::new(
            &self.spec,
            g.clone(),
            StorageConfig::default(),
            self.data.store.clone(),
            Some(self.data.cache.clone()),
        )
        .await?;
        let rep = Replica {
            identity: self.spec.identity,
            group: g.clone(),
            peer: peer_id,
            learner: !g.voters.contains(&peer_id),
        };
        let peer = self.open_replica(pool, rep, machine.clone()).await?;
        self.net.attach(g, peer.clone())?;
        self.data.slots.write().insert(
            id,
            Arc::new_cyclic(|slot| Slot {
                pipeline: pipeline::Writer::new(self, slot.clone(), peer),
                machine,
                serial: tokio::sync::RwLock::new(0),
                flush: Mutex::new(()),
                compact: Mutex::new(()),
                cached: Mutex::new(None),
                cache_version: Default::default(),
                lsm: Default::default(),
                upload: Mutex::new(None),
            }),
        );
        Ok(())
    }

    async fn pin_sst(
        &self,
        owner: Uuid,
        object: simpledb_common::native::ObjectVersion,
    ) -> DbResult<()> {
        self.write_meta(MetaCommand::Object(ObjectAction {
            object,
            operation: Operation::Pin(owner),
        }))
        .await?;
        Ok(())
    }

    async fn compact(&self, id: u64, peer: &Peer, slot: &Slot) -> DbResult<()> {
        let Ok(_lock) = slot.compact.try_lock() else {
            return Ok(());
        };
        let term = peer.status().term;
        let cancel = || {
            let s = peer.status();
            !s.is_leader()
                || s.term != term
                || !s.serving
                || !self
                    .data
                    .local(id)
                    .is_ok_and(|s| std::ptr::eq(s.as_ref(), slot))
        };
        let _permit = self
            .data
            .compactions
            .acquire()
            .await
            .map_err(crate::int_err)?;
        if cancel() {
            return Ok(());
        }
        let start = std::time::Instant::now();
        slot.lsm.lock().running = true;
        let result = async {
            let Some(plan) = slot
                .machine
                .plan_compaction(&self.data.limiter, &cancel, |owner, v| {
                    self.pin_sst(owner, v)
                })
                .await?
            else {
                return Ok(false);
            };
            // Serialize only the swap with flush. A newly appended L0 file
            // can survive unchanged while an older prefix is being merged.
            let _install = slot.flush.lock().await;
            if cancel() {
                return Err(DbError::WriterFenced);
            }
            self.local_write(id, peer, plan).await?;
            Ok(true)
        }
        .await;
        let mut stats = slot.lsm.lock();
        stats.running = false;
        stats.merges_us += start.elapsed().as_micros() as u64;
        match result {
            Ok(merged) => {
                stats.installed += u64::from(merged);
                Ok(())
            }
            Err(e) => {
                stats.failed += 1;
                Err(e)
            }
        }
    }

    async fn local_freeze(&self, id: u64, peer: &Peer) -> DbResult<()> {
        let slot = self.data.local(id)?;
        let mut seen = slot.serial.write().await;
        let term = slot.enter(peer, &mut seen).await?;
        if slot.machine.has_frozen() || !slot.machine.needs_freeze() {
            return Ok(());
        }
        let action = Action::Freeze {
            through: slot.machine.cursor().visible_lsn,
        };
        let cmd = slot.machine.command(term, action);
        let receipt = slot.ordered(peer, encode(&cmd)?, &mut seen).await?;
        decode::<DbResult<ResultData>>(&receipt.result)??;
        Ok(())
    }

    async fn flush(&self, id: u64, peer: &Peer, slot: &Slot) -> DbResult<()> {
        let Ok(_g) = slot.flush.try_lock() else {
            return Ok(());
        };
        let term = peer.current_term();
        let machine = &slot.machine;
        if !machine.has_frozen() && machine.needs_freeze() {
            self.local_freeze(id, peer).await?;
        }
        let Some(upload) = machine.plan_flush().await? else {
            return Ok(());
        };
        let mut pin_futs = Vec::with_capacity(upload.plan.files.len());
        for (sst, v) in &upload.plan.files {
            let owner = ulid::Ulid::from_string(&sst.id).map_err(crate::cor_err)?;
            pin_futs.push(self.pin_sst(Uuid::from_bytes(owner.to_bytes()), v.clone()));
        }
        futures::future::try_join_all(pin_futs).await?;
        upload.upload().await?;
        if peer.current_term() != term || !peer.is_leader_fast() {
            return Err(DbError::WriterFenced);
        }
        self.local_write(id, peer, Action::Install(upload.plan))
            .await?;
        Ok(())
    }

    async fn refresh_cache(&self, id: u64, slot: &Slot) {
        let Ok(mut prior) = slot.cached.try_lock() else {
            return;
        };
        let m = slot.machine.manifest();
        if prior
            .as_ref()
            .is_some_and(|p| p.manifest_id == m.manifest_id)
        {
            return;
        }
        let allowance = self.data.cache_bytes / self.spec.streams.len().max(1) as u64;
        let cancelled = || {
            self.stopping.load(std::sync::atomic::Ordering::Acquire)
                || !self
                    .data
                    .local(id)
                    .is_ok_and(|s| std::ptr::eq(s.as_ref(), slot))
        };
        match slot
            .machine
            .refresh_cache(
                prior.as_deref(),
                &m,
                allowance,
                &self.data.limiter,
                &cancelled,
            )
            .await
        {
            Ok(bytes) => slot.lsm.lock().cache_bytes_fetched += bytes,
            Err(e) => {
                slot.lsm.lock().cache_errors += 1;
                tracing::warn!(id,%e,"SST cache refresh deferred to demand reads");
            }
        }
        slot.cache_version
            .store(m.manifest_id, std::sync::atomic::Ordering::Release);
        *prior = Some(m);
    }

    pub(super) async fn serve_streams(self: Arc<Self>, mut shutdown: watch::Receiver<bool>) {
        let mut tick = crate::skip_interval(Duration::from_millis(200));
        loop {
            tokio::select! {_=crate::tls::wait_shutdown(&mut shutdown)=>break,_=tick.tick()=>{}}
            for (id, cursor) in self.data.cursors() {
                if let Ok(slot) = self.data.local(id)
                    && cursor.manifest
                        != slot
                            .cache_version
                            .load(std::sync::atomic::Ordering::Acquire)
                    && slot.cached.try_lock().is_ok()
                {
                    let cluster = self.clone();
                    tokio::spawn(async move {
                        cluster.refresh_cache(id, &slot).await;
                    });
                }
                let Some(peer) = self.net.peer(id).filter(|p| p.is_leader_fast()) else {
                    continue;
                };
                if cursor.initialized.is_none() {
                    let init = Action::Initialize {
                        bootstrap: self.spec.bootstrap_id,
                        digest: self.spec.digest(),
                    };
                    if let Err(e) = self.local_write(id, &peer, init).await {
                        tracing::debug!(id,%e,"stream initialization pending");
                    }
                } else if let Ok(slot) = self.data.local(id) {
                    if slot.machine.needs_compaction() && slot.compact.try_lock().is_ok() {
                        let (cluster, slot, peer) = (self.clone(), slot.clone(), peer.clone());
                        tokio::spawn(async move {
                            if let Err(e) = cluster.compact(id, &peer, &slot).await {
                                tracing::warn!(id,%e,"stream compaction pending");
                            }
                        });
                    }
                    if !(slot.machine.needs_freeze() || slot.machine.has_frozen()) {
                        continue;
                    }
                    let cluster = self.clone();
                    tokio::spawn(async move {
                        if let Err(e) = cluster.flush(id, &peer, &slot).await {
                            tracing::warn!(id,%e,"stream flush pending");
                        }
                    });
                }
            }
        }
    }
}
