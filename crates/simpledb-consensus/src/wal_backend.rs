//! Pluggable WAL backend abstraction isolating Raft log storage engine details
//! (including `raft-engine 0.4` TLS block-cache pinning and panic containment)
//! behind a zero-overhead static-dispatch trait boundary.
//!
//! # Safety Contract
//!
//! Every [`WalBackend`] implementation MUST uphold these invariants:
//!
//! 1. **Atomicity & Durability**: [`WalBackend::write_sync`] applies every
//!    operation in a [`WalBatch`] atomically and durably (`fdatasync` or
//!    equivalent) before returning `Ok(())`. A failing or panicking write MUST
//!    never expose partially applied state.
//! 2. **Conflict Truncation**: Appending entries starting at `first_new =
//!    entries[0].index` via [`WalBatch::add_entries`] truncates any previously
//!    persisted uncommitted suffix at indices `>= first_new` for that group
//!    before storing the new entries (Raft §5.3 log overwrite semantics).
//! 3. **Clean vs Compaction**:
//!    - [`WalBatch::clean`] wipes all log entries and KV metadata for a group;
//!      subsequent operations in the same batch re-populate it atomically
//!      (used for snapshot installation and learner re-provisioning).
//!    - [`WalBatch::compact_before`] removes log entries strictly `< first_index`
//!      while preserving entries `>= first_index` and all KV metadata.
//! 4. **Bounded Entry Reads**: [`WalBackend::fetch_entries`] returns entries in
//!    `[low, high)` in strictly ascending index order. When `max_size` is
//!    `Some(limit)`, it returns at least one entry if `[low, high)` is
//!    non-empty and stops before exceeding `limit` serialized bytes.
//! 5. **Cross-Instance Read Isolation**: Backends with process-wide
//!    thread-local caches (such as `raft-engine 0.4`'s `BLOCK_CACHE`) MUST
//!    isolate distinct instances so reads on the same OS thread can never
//!    return blocks belonging to a different backend instance.
//! 6. **Panic Containment & Permanent Fencing**: Internal engine panics (such
//!    as `raft-engine 0.4` unwinding its write group on sync failure) MUST be
//!    contained via [`std::panic::catch_unwind`], returned as
//!    `Err(DbError::Storage(_))`, and MUST permanently fence that backend
//!    instance against all subsequent I/O until reopened.

use crate::fault;
use parking_lot::{Condvar, Mutex};
use protobuf::Message as _;
use raft::eraftpb::{Entry, HardState, Snapshot};
use raft_engine::{Command, Config, Engine, LogBatch, MessageExt, ReadableSize, RecoveryMode};
use simpledb_common::{DbError, DbResult};
use std::{
    collections::VecDeque,
    panic::{AssertUnwindSafe, catch_unwind},
    path::Path,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
};

/// Mutable write batch accepted by a [`WalBackend`].
///
/// Operations are accumulated per Raft `Ready` / lifecycle command and merged
/// across concurrent groups in the group-commit sync lane before a single
/// [`WalBackend::write_sync`] call.
pub trait WalBatch: Default + Send + 'static {
    fn is_empty(&self) -> bool;
    fn approximate_size(&self) -> usize;
    fn merge(&mut self, other: &mut Self) -> DbResult<()>;
    fn put_kv(&mut self, group_id: u64, key: Vec<u8>, value: Vec<u8>) -> DbResult<()>;
    fn put_hard_state(&mut self, group_id: u64, key: &[u8], hs: &HardState) -> DbResult<()>;
    fn put_snapshot(&mut self, group_id: u64, key: &[u8], snap: &Snapshot) -> DbResult<()>;
    fn add_entries(&mut self, group_id: u64, entries: &[Entry]) -> DbResult<()>;
    fn clean(&mut self, group_id: u64);
    fn compact_before(&mut self, group_id: u64, first_index: u64);
}

/// Durable storage engine backing one Raft WAL lane (`Journal`).
///
/// Static dispatch (`Journal<B: WalBackend = RaftEngineBackend>`) keeps the hot
/// Raft Ready / group-commit / replication path free of virtual-call overhead.
pub trait WalBackend: Send + Sync + 'static {
    type Batch: WalBatch;

    /// Atomically persist and sync `batch` (durable before returning `Ok(())`).
    fn write_sync(&self, batch: &mut Self::Batch) -> DbResult<()>;

    /// Read log entries for `group_id` in `[low, high)` bounded by `max_size`.
    fn fetch_entries(
        &self,
        group_id: u64,
        low: u64,
        high: u64,
        max_size: Option<usize>,
    ) -> DbResult<Vec<Entry>>;

    /// Read a single log entry for `group_id` at `index`.
    fn get_entry(&self, group_id: u64, index: u64) -> DbResult<Option<Entry>>;

    /// Lowest persisted log index for `group_id`, or `None` if no log entries exist.
    fn first_index(&self, group_id: u64) -> Option<u64>;

    /// Highest persisted log index for `group_id`, or `None` if no log entries exist.
    fn last_index(&self, group_id: u64) -> Option<u64>;

    /// Read raw metadata bytes stored at `(group_id, key)`.
    fn get_kv(&self, group_id: u64, key: &[u8]) -> DbResult<Option<Vec<u8>>>;

    /// Read a persisted [`HardState`] stored at `(group_id, key)`.
    fn get_hard_state(&self, group_id: u64, key: &[u8]) -> DbResult<Option<HardState>> {
        self.get_kv(group_id, key)?
            .map(|raw| HardState::parse_from_bytes(&raw).map_err(fault))
            .transpose()
    }

    /// Read a persisted [`Snapshot`] stored at `(group_id, key)`.
    fn get_snapshot(&self, group_id: u64, key: &[u8]) -> DbResult<Option<Snapshot>> {
        self.get_kv(group_id, key)?
            .map(|raw| Snapshot::parse_from_bytes(&raw).map_err(fault))
            .transpose()
    }

    /// List all Raft group IDs currently present in this backend.
    fn groups(&self) -> Vec<u64>;

    /// Reclaim obsolete compacted log space; returns group IDs blocking further purge.
    fn purge(&self) -> DbResult<Vec<u64>>;

    /// Approximate storage footprint in bytes across all groups in this backend.
    fn used_bytes(&self) -> u64;
}

// ---------------------------------------------------------------------------
// `raft-engine 0.4` backend implementation
// ---------------------------------------------------------------------------

struct Entries;
impl MessageExt for Entries {
    type Entry = Entry;
    fn index(e: &Entry) -> u64 {
        e.index
    }
}

/// Zero-overhead wrapper around `raft-engine`'s `LogBatch`.
#[repr(transparent)]
#[derive(Default)]
pub struct RaftEngineBatch(LogBatch);

impl WalBatch for RaftEngineBatch {
    #[inline]
    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
    #[inline]
    fn approximate_size(&self) -> usize {
        self.0.approximate_size()
    }
    #[inline]
    fn merge(&mut self, other: &mut Self) -> DbResult<()> {
        self.0.merge(&mut other.0).map_err(fault)
    }
    #[inline]
    fn put_kv(&mut self, group_id: u64, key: Vec<u8>, value: Vec<u8>) -> DbResult<()> {
        self.0.put(group_id, key, value).map_err(fault)
    }
    #[inline]
    fn put_hard_state(&mut self, group_id: u64, key: &[u8], hs: &HardState) -> DbResult<()> {
        self.0.put_message(group_id, key.to_vec(), hs).map_err(fault)
    }
    #[inline]
    fn put_snapshot(&mut self, group_id: u64, key: &[u8], snap: &Snapshot) -> DbResult<()> {
        self.0
            .put_message(group_id, key.to_vec(), snap)
            .map_err(fault)
    }
    #[inline]
    fn add_entries(&mut self, group_id: u64, entries: &[Entry]) -> DbResult<()> {
        self.0.add_entries::<Entries>(group_id, entries).map_err(fault)
    }
    #[inline]
    fn clean(&mut self, group_id: u64) {
        self.0.add_command(group_id, Command::Clean);
    }
    #[inline]
    fn compact_before(&mut self, group_id: u64, first_index: u64) {
        self.0
            .add_command(group_id, Command::Compact { index: first_index });
    }
}

static NEXT_ENGINE_ID: AtomicU64 = AtomicU64::new(1);

thread_local! {
    // `raft-engine 0.4` caches decoded entry blocks in a process-wide
    // `thread_local! BLOCK_CACHE` keyed only by `(FileId, offset, len)` with
    // no engine instance ID. Pin each OS thread to at most one backend
    // instance for entry reads and route cross-instance reads to that
    // instance's dedicated reader thread so separate engines (meta vs data,
    // multi-node in-process clusters, or drop-and-reopen) can never return
    // each other's log entries.
    static BOUND_ENGINE: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[derive(Default)]
struct ReadState {
    queue: VecDeque<Box<dyn FnOnce() + Send>>,
    worker_alive: bool,
    closed: bool,
}

#[derive(Default)]
pub(crate) struct ReadLane {
    state: Mutex<ReadState>,
    wake: Condvar,
}

impl ReadLane {
    pub(crate) fn close(&self) {
        let mut s = self.state.lock();
        s.closed = true;
        self.wake.notify_all();
    }
    pub(crate) fn run(self: &Arc<Self>, job: Box<dyn FnOnce() + Send>) -> DbResult<()> {
        let spawn = {
            let mut s = self.state.lock();
            if s.closed {
                return Err(fault("raft-read lane closed"));
            }
            s.queue.push_back(job);
            if s.worker_alive {
                self.wake.notify_one();
                false
            } else {
                s.worker_alive = true;
                true
            }
        };
        if spawn {
            let lane = Arc::clone(self);
            if let Err(e) = std::thread::Builder::new()
                .name("raft-read".into())
                .spawn(move || drain_reads(&lane))
            {
                let mut s = self.state.lock();
                s.worker_alive = false;
                s.queue.clear();
                return Err(fault(format!("spawn raft-read worker: {e}")));
            }
        }
        Ok(())
    }
}

struct ReadWorkerGuard<'a>(&'a ReadLane);
impl Drop for ReadWorkerGuard<'_> {
    fn drop(&mut self) {
        let mut s = self.0.state.lock();
        s.worker_alive = false;
        // Drop any remaining queued closures so waiting callers observe RecvError instead of deadlocking.
        s.queue.clear();
    }
}

fn drain_reads(lane: &Arc<ReadLane>) {
    const IDLE_PARK: std::time::Duration = std::time::Duration::from_secs(5);
    let guard = ReadWorkerGuard(lane);
    loop {
        let job = {
            let mut s = lane.state.lock();
            if let Some(job) = s.queue.pop_front() {
                Some(job)
            } else if s.closed {
                break;
            } else {
                let timed_out = lane.wake.wait_for(&mut s, IDLE_PARK).timed_out();
                if let Some(job) = s.queue.pop_front() {
                    Some(job)
                } else if timed_out || s.closed {
                    break;
                } else {
                    None
                }
            }
        };
        if let Some(job) = job {
            job();
        }
    }
    drop(guard);
}

struct EngineGuard {
    id: u64,
    engine: Engine,
    reader: Arc<ReadLane>,
    faulted: OnceLock<DbError>,
    #[cfg(test)]
    panic_next_sync: std::sync::atomic::AtomicBool,
}

impl EngineGuard {
    #[inline]
    fn healthy(&self) -> DbResult<()> {
        match self.faulted.get() {
            Some(e) => Err(e.clone()),
            None => Ok(()),
        }
    }

    fn latch_fault(&self, e: DbError) -> DbError {
        self.faulted.get_or_init(|| e).clone()
    }

    /// Execute an operation against the underlying `raft-engine` with panic
    /// containment (`catch_unwind`). Any panic permanently fences this backend
    /// instance so no subsequent caller can re-enter a broken write group.
    fn contained<R>(&self, f: impl FnOnce(&Engine) -> DbResult<R>) -> DbResult<R> {
        self.healthy()?;
        match catch_unwind(AssertUnwindSafe(|| f(&self.engine))) {
            Ok(Ok(val)) => {
                self.healthy()?;
                Ok(val)
            }
            Ok(Err(e)) => Err(e),
            Err(_) => Err(self.latch_fault(fault(
                "raft-engine I/O panicked, restart required",
            ))),
        }
    }

    fn isolated_read<R: Send + 'static>(
        self: &Arc<Self>,
        f: impl FnOnce(&Engine) -> DbResult<R> + Send + 'static,
    ) -> DbResult<R> {
        self.healthy()?;
        let id = self.id;
        let direct = BOUND_ENGINE.with(|b| {
            let cur = b.get();
            if cur == id {
                true
            } else if cur == 0 {
                b.set(id);
                true
            } else {
                false
            }
        });
        if direct {
            return self.contained(f);
        }
        let guard = Arc::clone(self);
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        self.reader.run(Box::new(move || {
            BOUND_ENGINE.with(|b| b.set(guard.id));
            let res = guard.contained(f);
            drop(guard);
            let _ = tx.send(res);
        }))?;
        match rx.recv() {
            Ok(res) => res,
            Err(_) => Err(self.latch_fault(fault(
                "raft-read worker exited unexpectedly, restart required",
            ))),
        }
    }
}

impl Drop for EngineGuard {
    fn drop(&mut self) {
        self.reader.close();
    }
}

/// Production [`WalBackend`] backed by `raft-engine 0.4`.
///
/// Isolates process-wide `BLOCK_CACHE` TLS state via `EngineGuard` /
/// `ReadLane` and contains internal write-group unwinds via `catch_unwind`.
pub struct RaftEngineBackend(Arc<EngineGuard>);

impl RaftEngineBackend {
    pub(crate) fn open_with_prefill(path: &Path, default_prefill: bool) -> DbResult<Self> {
        simpledb_common::native::validate_store_path(path)?;
        let prefill = match std::env::var("SIMPLEDB_RAFT_PREFILL_WAL").ok() {
            Some(v) => v == "1" || v.eq_ignore_ascii_case("true"),
            None => default_prefill,
        };
        let cfg = Config {
            dir: path
                .to_str()
                .ok_or_else(|| fault("invalid raft log path"))?
                .to_owned(),
            recovery_mode: RecoveryMode::TolerateTailCorruption,
            target_file_size: ReadableSize::mb(32),
            purge_threshold: if prefill {
                ReadableSize::mb(128)
            } else {
                ReadableSize::mb(256)
            },
            recovery_threads: 2,
            enable_log_recycle: true,
            prefill_for_recycle: prefill,
            prefill_limit: prefill.then_some(ReadableSize::mb(160)),
            batch_compression_threshold: ReadableSize::kb(2),
            ..Config::default()
        };
        let reader = Arc::new(ReadLane::default());
        let engine = Engine::open(cfg).map_err(fault)?;
        Ok(Self(Arc::new(EngineGuard {
            id: NEXT_ENGINE_ID.fetch_add(1, Ordering::Relaxed),
            engine,
            reader,
            faulted: OnceLock::new(),
            #[cfg(test)]
            panic_next_sync: std::sync::atomic::AtomicBool::new(false),
        })))
    }

    #[cfg(test)]
    pub(crate) fn panic_next_sync(&self) {
        self.0.panic_next_sync.store(true, Ordering::Relaxed);
    }
}

impl WalBackend for RaftEngineBackend {
    type Batch = RaftEngineBatch;

    fn write_sync(&self, batch: &mut Self::Batch) -> DbResult<()> {
        self.0.healthy()?;
        if batch.is_empty() {
            return Ok(());
        }
        // `raft-engine 0.4` aborts a failed sync by unwinding its write group.
        // Contain any panic here and latch permanent failure on this backend.
        let res = catch_unwind(AssertUnwindSafe(|| {
            #[cfg(test)]
            if self.0.panic_next_sync.swap(false, Ordering::Relaxed) {
                panic!("injected raft-engine write_sync panic");
            }
            self.0.engine.write(&mut batch.0, true).map_err(fault)
        }));
        match res {
            Ok(Ok(_)) => self.0.healthy(),
            Ok(Err(e)) => Err(self.0.latch_fault(e)),
            Err(_) => Err(self.0.latch_fault(fault(
                "raft-engine write_sync panicked, restart required",
            ))),
        }
    }

    fn fetch_entries(
        &self,
        group_id: u64,
        low: u64,
        high: u64,
        max_size: Option<usize>,
    ) -> DbResult<Vec<Entry>> {
        self.0.isolated_read(move |engine| {
            let mut entries = Vec::new();
            engine
                .fetch_entries_to::<Entries>(group_id, low, high, max_size, &mut entries)
                .map_err(fault)?;
            Ok(entries)
        })
    }

    fn get_entry(&self, group_id: u64, index: u64) -> DbResult<Option<Entry>> {
        self.0
            .isolated_read(move |engine| engine.get_entry::<Entries>(group_id, index).map_err(fault))
    }

    #[inline]
    fn first_index(&self, group_id: u64) -> Option<u64> {
        if self.0.faulted.get().is_some() {
            return None;
        }
        self.0.engine.first_index(group_id)
    }

    #[inline]
    fn last_index(&self, group_id: u64) -> Option<u64> {
        if self.0.faulted.get().is_some() {
            return None;
        }
        self.0.engine.last_index(group_id)
    }

    fn get_kv(&self, group_id: u64, key: &[u8]) -> DbResult<Option<Vec<u8>>> {
        self.0.contained(|engine| Ok(engine.get(group_id, key)))
    }

    fn get_hard_state(&self, group_id: u64, key: &[u8]) -> DbResult<Option<HardState>> {
        self.0
            .contained(|engine| engine.get_message::<HardState>(group_id, key).map_err(fault))
    }

    fn get_snapshot(&self, group_id: u64, key: &[u8]) -> DbResult<Option<Snapshot>> {
        self.0
            .contained(|engine| engine.get_message::<Snapshot>(group_id, key).map_err(fault))
    }

    fn groups(&self) -> Vec<u64> {
        if self.0.faulted.get().is_some() {
            return Vec::new();
        }
        self.0.engine.raft_groups()
    }

    fn purge(&self) -> DbResult<Vec<u64>> {
        self.0
            .isolated_read(|engine| engine.purge_expired_files().map_err(fault))
    }

    fn used_bytes(&self) -> u64 {
        self.0.engine.get_used_size() as u64
    }
}

// ---------------------------------------------------------------------------
// Lightweight in-memory `MemoryWalBackend` (test/mock backend proving drop-in
// swappability and enforcing the exact same `WalBackend` safety contract)
// ---------------------------------------------------------------------------

#[cfg(test)]
#[derive(Clone, Debug)]
enum MemOp {
    PutKv {
        group_id: u64,
        key: Vec<u8>,
        value: Vec<u8>,
    },
    PutEntries {
        group_id: u64,
        entries: Vec<Entry>,
    },
    Clean {
        group_id: u64,
    },
    CompactBefore {
        group_id: u64,
        first_index: u64,
    },
}

#[cfg(test)]
#[derive(Default)]
pub(crate) struct MemoryWalBatch {
    ops: Vec<MemOp>,
    approx_bytes: usize,
}

#[cfg(test)]
impl WalBatch for MemoryWalBatch {
    fn is_empty(&self) -> bool {
        self.ops.is_empty()
    }
    fn approximate_size(&self) -> usize {
        self.approx_bytes
    }
    fn merge(&mut self, other: &mut Self) -> DbResult<()> {
        self.approx_bytes = self.approx_bytes.saturating_add(other.approx_bytes);
        self.ops.append(&mut other.ops);
        other.approx_bytes = 0;
        Ok(())
    }
    fn put_kv(&mut self, group_id: u64, key: Vec<u8>, value: Vec<u8>) -> DbResult<()> {
        self.approx_bytes = self
            .approx_bytes
            .saturating_add(key.len() + value.len() + 16);
        self.ops.push(MemOp::PutKv {
            group_id,
            key,
            value,
        });
        Ok(())
    }
    fn put_hard_state(&mut self, group_id: u64, key: &[u8], hs: &HardState) -> DbResult<()> {
        let bytes = hs.write_to_bytes().map_err(fault)?;
        self.put_kv(group_id, key.to_vec(), bytes)
    }
    fn put_snapshot(&mut self, group_id: u64, key: &[u8], snap: &Snapshot) -> DbResult<()> {
        let bytes = snap.write_to_bytes().map_err(fault)?;
        self.put_kv(group_id, key.to_vec(), bytes)
    }
    fn add_entries(&mut self, group_id: u64, entries: &[Entry]) -> DbResult<()> {
        if entries.is_empty() {
            return Ok(());
        }
        for e in entries {
            self.approx_bytes = self
                .approx_bytes
                .saturating_add(e.data.len() + e.context.len() + 32);
        }
        self.ops.push(MemOp::PutEntries {
            group_id,
            entries: entries.to_vec(),
        });
        Ok(())
    }
    fn clean(&mut self, group_id: u64) {
        self.approx_bytes = self.approx_bytes.saturating_add(16);
        self.ops.push(MemOp::Clean { group_id });
    }
    fn compact_before(&mut self, group_id: u64, first_index: u64) {
        self.approx_bytes = self.approx_bytes.saturating_add(16);
        self.ops.push(MemOp::CompactBefore {
            group_id,
            first_index,
        });
    }
}

#[cfg(test)]
#[derive(Default)]
struct MemGroup {
    kv: std::collections::BTreeMap<Vec<u8>, Vec<u8>>,
    entries: std::collections::BTreeMap<u64, Entry>,
}

#[cfg(test)]
impl MemGroup {
    fn is_empty(&self) -> bool {
        self.kv.is_empty() && self.entries.is_empty()
    }
    fn used_bytes(&self) -> u64 {
        let kv_bytes: u64 = self
            .kv
            .iter()
            .map(|(k, v)| (k.len() + v.len()) as u64)
            .sum();
        let ent_bytes: u64 = self
            .entries
            .values()
            .map(|e| (e.data.len() + e.context.len() + 32) as u64)
            .sum();
        kv_bytes.saturating_add(ent_bytes)
    }
}

#[cfg(test)]
#[derive(Default)]
pub(crate) struct MemoryWalBackend {
    groups: Mutex<std::collections::BTreeMap<u64, MemGroup>>,
    faulted: OnceLock<DbError>,
    fail_next_sync: std::sync::atomic::AtomicBool,
    panic_next_sync: std::sync::atomic::AtomicBool,
    sync_count: AtomicU64,
}

#[cfg(test)]
impl MemoryWalBackend {
    pub(crate) fn new() -> Self {
        Self::default()
    }
    pub(crate) fn fail_next_sync(&self) {
        self.fail_next_sync.store(true, Ordering::Relaxed);
    }
    pub(crate) fn panic_next_sync(&self) {
        self.panic_next_sync.store(true, Ordering::Relaxed);
    }
    pub(crate) fn sync_count(&self) -> u64 {
        self.sync_count.load(Ordering::Relaxed)
    }
    fn healthy(&self) -> DbResult<()> {
        match self.faulted.get() {
            Some(e) => Err(e.clone()),
            None => Ok(()),
        }
    }
    fn latch_fault(&self, e: DbError) -> DbError {
        self.faulted.get_or_init(|| e).clone()
    }
}

#[cfg(test)]
impl WalBackend for MemoryWalBackend {
    type Batch = MemoryWalBatch;

    fn write_sync(&self, batch: &mut Self::Batch) -> DbResult<()> {
        self.healthy()?;
        if batch.is_empty() {
            return Ok(());
        }
        let ops = std::mem::take(&mut batch.ops);
        batch.approx_bytes = 0;
        let res = catch_unwind(AssertUnwindSafe(|| {
            if self.panic_next_sync.swap(false, Ordering::Relaxed) {
                panic!("injected memory wal sync panic");
            }
            if self.fail_next_sync.swap(false, Ordering::Relaxed) {
                return Err(fault("injected memory wal sync error"));
            }
            let mut map = self.groups.lock();
            for op in ops {
                match op {
                    MemOp::PutKv {
                        group_id,
                        key,
                        value,
                    } => {
                        map.entry(group_id).or_default().kv.insert(key, value);
                    }
                    MemOp::PutEntries { group_id, entries } => {
                        if let Some(first) = entries.first() {
                            let g = map.entry(group_id).or_default();
                            // Raft conflict truncation: drop any existing suffix >= first.index.
                            let _ = g.entries.split_off(&first.index);
                            for e in entries {
                                g.entries.insert(e.index, e);
                            }
                        }
                    }
                    MemOp::Clean { group_id } => {
                        map.remove(&group_id);
                    }
                    MemOp::CompactBefore {
                        group_id,
                        first_index,
                    } => {
                        if let Some(g) = map.get_mut(&group_id) {
                            let keep = g.entries.split_off(&first_index);
                            g.entries = keep;
                        }
                    }
                }
            }
            self.sync_count.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }));
        match res {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => Err(self.latch_fault(e)),
            Err(_) => Err(self.latch_fault(fault(
                "memory wal write_sync panicked, restart required",
            ))),
        }
    }

    fn fetch_entries(
        &self,
        group_id: u64,
        low: u64,
        high: u64,
        max_size: Option<usize>,
    ) -> DbResult<Vec<Entry>> {
        self.healthy()?;
        if low >= high {
            return Ok(Vec::new());
        }
        let map = self.groups.lock();
        let Some(g) = map.get(&group_id) else {
            return Ok(Vec::new());
        };
        let mut out = Vec::new();
        let mut size = 0usize;
        for (_, e) in g.entries.range(low..high) {
            let esz = e.compute_size() as usize;
            if !out.is_empty() && max_size.is_some_and(|lim| size.saturating_add(esz) > lim) {
                break;
            }
            size = size.saturating_add(esz);
            out.push(e.clone());
        }
        Ok(out)
    }

    fn get_entry(&self, group_id: u64, index: u64) -> DbResult<Option<Entry>> {
        self.healthy()?;
        Ok(self
            .groups
            .lock()
            .get(&group_id)
            .and_then(|g| g.entries.get(&index).cloned()))
    }

    fn first_index(&self, group_id: u64) -> Option<u64> {
        if self.faulted.get().is_some() {
            return None;
        }
        self.groups
            .lock()
            .get(&group_id)
            .and_then(|g| g.entries.keys().next().copied())
    }

    fn last_index(&self, group_id: u64) -> Option<u64> {
        if self.faulted.get().is_some() {
            return None;
        }
        self.groups
            .lock()
            .get(&group_id)
            .and_then(|g| g.entries.keys().next_back().copied())
    }

    fn get_kv(&self, group_id: u64, key: &[u8]) -> DbResult<Option<Vec<u8>>> {
        self.healthy()?;
        Ok(self
            .groups
            .lock()
            .get(&group_id)
            .and_then(|g| g.kv.get(key).cloned()))
    }

    fn groups(&self) -> Vec<u64> {
        if self.faulted.get().is_some() {
            return Vec::new();
        }
        self.groups
            .lock()
            .iter()
            .filter_map(|(&id, g)| (!g.is_empty()).then_some(id))
            .collect()
    }

    fn purge(&self) -> DbResult<Vec<u64>> {
        self.healthy()?;
        Ok(Vec::new())
    }

    fn used_bytes(&self) -> u64 {
        self.groups
            .lock()
            .values()
            .fold(0u64, |acc, g| acc.saturating_add(g.used_bytes()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Journal, Outbound, Peer, Replica, Settings, StateMachine};
    use parking_lot::RwLock;
    use raft::eraftpb::EntryType;
    use simpledb_common::native::Position;
    use std::{collections::BTreeMap, time::Duration};
    use tokio::sync::mpsc;

    fn make_entry(index: u64, term: u64, data: &[u8]) -> Entry {
        let mut e = Entry::default();
        e.set_entry_type(EntryType::EntryNormal);
        e.index = index;
        e.term = term;
        e.data = data.to_vec().into();
        e
    }

    /// Shared contract test suite verifying identical semantics across ANY
    /// [`WalBackend`] implementation (`RaftEngineBackend` and `MemoryWalBackend`).
    fn assert_wal_backend_contract<B: WalBackend>(backend: &B) {
        // 1. Metadata KV, HardState, Snapshot, and multi-group write_sync + merge.
        let mut b1 = B::Batch::default();
        assert!(b1.is_empty());
        b1.put_kv(2, b"meta".to_vec(), b"v1".to_vec()).unwrap();
        let hs = HardState {
            term: 3,
            vote: 1,
            commit: 4,
            ..Default::default()
        };
        b1.put_hard_state(2, b"hs", &hs).unwrap();
        let mut snap = Snapshot::default();
        snap.set_data(b"snap-bytes".to_vec().into());
        snap.mut_metadata().index = 2;
        snap.mut_metadata().term = 3;
        b1.put_snapshot(2, b"snap", &snap).unwrap();

        let mut b2 = B::Batch::default();
        let entries_g2 = vec![
            make_entry(1, 1, b"a"),
            make_entry(2, 1, b"bb"),
            make_entry(3, 2, b"ccc"),
            make_entry(4, 3, b"dddd"),
        ];
        b2.add_entries(2, &entries_g2).unwrap();
        b2.add_entries(3, &[make_entry(1, 1, b"g3-1")]).unwrap();
        assert!(!b2.is_empty());
        assert!(b2.approximate_size() > 0);
        b1.merge(&mut b2).unwrap();
        backend.write_sync(&mut b1).unwrap();

        let mut groups = backend.groups();
        groups.sort_unstable();
        assert_eq!(groups, vec![2, 3]);
        assert!(backend.used_bytes() > 0);
        assert_eq!(backend.get_kv(2, b"meta").unwrap(), Some(b"v1".to_vec()));
        assert_eq!(backend.get_hard_state(2, b"hs").unwrap(), Some(hs));
        assert_eq!(backend.get_snapshot(2, b"snap").unwrap(), Some(snap));
        assert_eq!(backend.first_index(2), Some(1));
        assert_eq!(backend.last_index(2), Some(4));
        assert_eq!(backend.get_entry(2, 3).unwrap().unwrap().data.as_ref(), b"ccc");
        assert_eq!(backend.get_entry(2, 99).unwrap(), None);

        // 2. Bounded fetch_entries returns >= 1 entry even with tiny max_size.
        let one = backend.fetch_entries(2, 1, 5, Some(1)).unwrap();
        assert_eq!(one.len(), 1);
        assert_eq!(one[0].index, 1);
        let all = backend.fetch_entries(2, 2, 5, None).unwrap();
        assert_eq!(all.iter().map(|e| e.index).collect::<Vec<_>>(), vec![2, 3, 4]);

        // 3. Conflict overwrite truncates existing suffix >= first_new.
        let mut overwrite = B::Batch::default();
        overwrite
            .add_entries(2, &[make_entry(3, 4, b"new-3")])
            .unwrap();
        backend.write_sync(&mut overwrite).unwrap();
        assert_eq!(backend.last_index(2), Some(3));
        assert_eq!(backend.get_entry(2, 3).unwrap().unwrap().term, 4);
        assert_eq!(backend.get_entry(2, 4).unwrap(), None);

        // 4. Compact removes entries < first_index while preserving >= first_index and KV.
        let mut compact = B::Batch::default();
        compact.compact_before(2, 3);
        backend.write_sync(&mut compact).unwrap();
        assert_eq!(backend.first_index(2), Some(3));
        assert_eq!(backend.last_index(2), Some(3));
        assert_eq!(backend.get_entry(2, 2).unwrap(), None);
        assert_eq!(backend.get_kv(2, b"meta").unwrap(), Some(b"v1".to_vec()));

        // 5. Atomic clean + re-populate wipes old entries/kv and installs replacement.
        let mut clean = B::Batch::default();
        clean.clean(2);
        clean.put_kv(2, b"meta".to_vec(), b"v2".to_vec()).unwrap();
        backend.write_sync(&mut clean).unwrap();
        assert_eq!(backend.first_index(2), None);
        assert_eq!(backend.last_index(2), None);
        assert_eq!(backend.get_hard_state(2, b"hs").unwrap(), None);
        assert_eq!(backend.get_kv(2, b"meta").unwrap(), Some(b"v2".to_vec()));
        // Unrelated group 3 is completely untouched.
        assert_eq!(backend.last_index(3), Some(1));

        // 6. Purge succeeds cleanly.
        let _ = backend.purge().unwrap();
    }

    #[test]
    fn raft_engine_backend_satisfies_wal_backend_contract() {
        let dir = tempfile::tempdir().unwrap();
        let backend = RaftEngineBackend::open_with_prefill(dir.path(), false).unwrap();
        assert_wal_backend_contract(&backend);
    }

    #[test]
    fn memory_wal_backend_satisfies_wal_backend_contract() {
        let backend = MemoryWalBackend::new();
        assert_wal_backend_contract(&backend);
        assert_eq!(backend.sync_count(), 4);
    }

    #[test]
    fn raft_engine_backend_isolates_tls_block_cache_across_instances() {
        let dir1 = tempfile::tempdir().unwrap();
        let dir2 = tempfile::tempdir().unwrap();
        let b1 = RaftEngineBackend::open_with_prefill(dir1.path(), false).unwrap();
        let b2 = RaftEngineBackend::open_with_prefill(dir2.path(), false).unwrap();

        let mut w1 = RaftEngineBatch::default();
        w1.add_entries(2, &[make_entry(1, 1, b"payload-from-engine-A")])
            .unwrap();
        b1.write_sync(&mut w1).unwrap();

        let mut w2 = RaftEngineBatch::default();
        w2.add_entries(2, &[make_entry(1, 1, b"payload-from-engine-B")])
            .unwrap();
        b2.write_sync(&mut w2).unwrap();

        for _ in 0..4 {
            assert_eq!(
                b1.fetch_entries(2, 1, 2, None).unwrap()[0].data.as_ref(),
                b"payload-from-engine-A"
            );
            assert_eq!(
                b2.fetch_entries(2, 1, 2, None).unwrap()[0].data.as_ref(),
                b"payload-from-engine-B"
            );
        }
    }

    #[test]
    fn sync_panic_is_contained_and_permanently_fences_backend() {
        // MemoryWalBackend: panic leaves zero partial writes and poisons backend.
        let mem = MemoryWalBackend::new();
        let mut init = MemoryWalBatch::default();
        init.put_kv(2, b"k".to_vec(), b"initial".to_vec()).unwrap();
        mem.write_sync(&mut init).unwrap();

        mem.panic_next_sync();
        let mut doomed = MemoryWalBatch::default();
        doomed.put_kv(2, b"k".to_vec(), b"partial".to_vec()).unwrap();
        assert!(mem.write_sync(&mut doomed).is_err());
        // Permanently fenced: future writes, reads, and purge all fail closed.
        let mut after = MemoryWalBatch::default();
        after.put_kv(2, b"k2".to_vec(), b"v".to_vec()).unwrap();
        assert!(mem.write_sync(&mut after).is_err());
        assert!(mem.get_kv(2, b"k").is_err());
        assert!(mem.purge().is_err());

        // MemoryWalBackend: error injection also fences atomically.
        let mem2 = MemoryWalBackend::new();
        mem2.fail_next_sync();
        let mut fail_b = MemoryWalBatch::default();
        fail_b.put_kv(2, b"x".to_vec(), b"y".to_vec()).unwrap();
        assert!(mem2.write_sync(&mut fail_b).is_err());
        assert!(mem2.get_kv(2, b"x").is_err());

        // RaftEngineBackend: sync panic is contained and permanently fences the instance.
        let dir = tempfile::tempdir().unwrap();
        let re = RaftEngineBackend::open_with_prefill(dir.path(), false).unwrap();
        re.panic_next_sync();
        let mut re_b = RaftEngineBatch::default();
        re_b.put_kv(2, b"p".to_vec(), b"v".to_vec()).unwrap();
        assert!(re.write_sync(&mut re_b).is_err());
        assert!(re.get_kv(2, b"p").is_err());
        assert!(re.purge().is_err());
    }

    #[derive(Default)]
    struct LogSm(RwLock<Vec<u8>>);

    #[async_trait::async_trait]
    impl StateMachine for LogSm {
        async fn apply(&self, _: Position, cmd: &[u8]) -> DbResult<Vec<u8>> {
            self.0.write().extend_from_slice(cmd);
            Ok(cmd.to_vec())
        }
        async fn checkpoint(&self, _: Position) -> DbResult<Option<Vec<u8>>> {
            Ok(Some(self.0.read().clone()))
        }
        async fn restore(&self, _: Position, buf: &[u8]) -> DbResult<()> {
            *self.0.write() = buf.to_vec();
            Ok(())
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn three_node_raft_cluster_runs_end_to_end_on_memory_wal_backend() {
        let spec = crate::tests::manifest();
        let group = spec.groups().nth(1).unwrap();
        let (tx, mut rx) = mpsc::channel::<Outbound>(256);
        let peers_map = Arc::new(RwLock::new(BTreeMap::<u64, Peer>::new()));
        let net = peers_map.clone();
        let pump = tokio::spawn(async move {
            while let Some(m) = rx.recv().await {
                if let Some(target) = net.read().get(&m.message.to).cloned() {
                    let _ = target.receive(m.message);
                }
            }
        });

        let settings = Settings {
            tick: Duration::from_millis(25),
            election_ticks: 10,
            deadline: Duration::from_secs(3),
            lease_read: true,
            ..Default::default()
        };
        let mut machines = BTreeMap::new();
        let mut journals = BTreeMap::new();
        for &id in &group.voters {
            let j = Journal::from_backend(MemoryWalBackend::new());
            let sm = Arc::new(LogSm::default());
            let rep = Replica {
                identity: spec.identity,
                group: group.clone(),
                peer: id,
                learner: false,
            };
            let peer = Peer::start_with_backend(j.clone(), rep, true, sm.clone(), tx.clone(), settings)
                .await
                .unwrap();
            peers_map.write().insert(id, peer);
            machines.insert(id, sm);
            journals.insert(id, j);
        }

        // Wait for leader election.
        let leader = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Some(p) = peers_map
                    .read()
                    .values()
                    .find(|p| p.status().is_leader() && p.status().serving)
                    .cloned()
                {
                    return p;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("memory-wal cluster elected leader");

        // Single propose, batched propose_many, linearizable read_index, log_range, checkpoint & purge.
        let r1 = leader.propose(b"hello-".to_vec()).await.unwrap();
        let wave = leader
            .propose_many(vec![b"memory-".to_vec(), b"wal!".to_vec()])
            .await;
        assert_eq!(wave.len(), 2);
        let last_pos = wave[1].as_ref().unwrap().position;
        let read_pos = leader.read_index().await.unwrap();
        assert!(read_pos.index >= last_pos.index);

        let range = leader.log_range(r1.position.index, last_pos.index).await.unwrap();
        assert_eq!(range.len(), 3);

        // Wait for all 3 replicas to apply the exact same bytes.
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if machines
                    .values()
                    .all(|sm| sm.0.read().as_slice() == b"hello-memory-wal!")
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("all memory-wal replicas applied identical log");

        // Checkpoint & purge via the trait boundary.
        let ckpt = leader.checkpoint().await.unwrap();
        assert!(ckpt.index >= last_pos.index);
        assert!(leader.purge_log_files().is_ok());
        assert!(journals.values().all(|j| j.sync_stats().flushes > 0));

        let peers: Vec<Peer> = peers_map.write().values().cloned().collect();
        for p in peers {
            p.shutdown().await;
        }
        drop(tx);
        pump.await.unwrap();
    }
}
