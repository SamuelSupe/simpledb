//! One engine per durability lane. All writes that authorize a Raft response are synchronous.
use crate::{Replica, fault};
use parking_lot::Mutex;
use protobuf::Message as _;
use raft::{
    GetEntriesContext, RaftState, Ready, Storage, StorageError,
    eraftpb::{Entry, HardState, Snapshot},
};
use raft_engine::{Command, Config, Engine, LogBatch, MessageExt, ReadableSize, RecoveryMode};
use simpledb_common::{DbError, DbResult};
use std::{collections::HashSet, path::Path, sync::Arc};
mod sync;
pub use sync::SyncStats;
pub(crate) use sync::{FSYNC_EWMA_INIT_US, SyncTicket};

const BIND: &[u8] = b"replica/v1";
const HS: &[u8] = b"hard-state";
const SNAP: &[u8] = b"snapshot";

struct Entries;
impl MessageExt for Entries {
    type Entry = Entry;
    fn index(e: &Entry) -> u64 {
        e.index
    }
}

fn other(e: impl std::fmt::Display) -> raft::Error {
    StorageError::Other(std::io::Error::other(e.to_string()).into()).into()
}

static NEXT_ENGINE_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

thread_local! {
    // `raft-engine 0.4` caches decoded entry blocks in a process-wide
    // `thread_local! BLOCK_CACHE` keyed only by `(FileId, offset, len)` with
    // no engine instance ID. Pin each OS thread to at most one `Journal`
    // instance for entry reads and route cross-instance reads to that
    // `Journal`'s dedicated reader thread so separate engines (meta vs data,
    // multi-node in-process clusters, or drop-and-reopen) can never return
    // each other's log entries.
    static BOUND_ENGINE: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[derive(Default)]
struct ReadState {
    queue: std::collections::VecDeque<Box<dyn FnOnce() + Send>>,
    worker_alive: bool,
    closed: bool,
}

#[derive(Default)]
struct ReadLane {
    state: Mutex<ReadState>,
    wake: parking_lot::Condvar,
}

impl ReadLane {
    fn close(&self) {
        let mut s = self.state.lock();
        s.closed = true;
        self.wake.notify_all();
    }
    fn run(self: &Arc<Self>, job: Box<dyn FnOnce() + Send>) -> DbResult<()> {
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
    lane: Arc<sync::Lane>,
    reader: Arc<ReadLane>,
}
impl EngineGuard {
    fn isolated_read<R: Send + 'static>(
        self: &Arc<Self>,
        f: impl FnOnce(&Engine) -> R + Send + 'static,
    ) -> DbResult<R> {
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
            return Ok(f(&self.engine));
        }
        let guard = Arc::clone(self);
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        self.reader.run(Box::new(move || {
            BOUND_ENGINE.with(|b| b.set(guard.id));
            let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| f(&guard.engine)));
            drop(guard);
            let _ = tx.send(res);
        }))?;
        match rx.recv() {
            Ok(Ok(val)) => Ok(val),
            Ok(Err(payload)) => std::panic::resume_unwind(payload),
            Err(_) => Err(fault("raft-read worker exited unexpectedly")),
        }
    }
}
impl std::ops::Deref for EngineGuard {
    type Target = Engine;
    fn deref(&self) -> &Self::Target {
        &self.engine
    }
}
impl Drop for EngineGuard {
    fn drop(&mut self) {
        self.lane.close();
        self.reader.close();
    }
}

#[derive(Clone)]
pub struct Journal(
    Arc<EngineGuard>,
    Arc<Mutex<HashSet<u64>>>,
    Arc<sync::Lane>,
    #[cfg(test)] Arc<std::sync::atomic::AtomicBool>,
);

pub(crate) struct Lease(Arc<Mutex<HashSet<u64>>>, u64);
impl Drop for Lease {
    fn drop(&mut self) {
        self.0.lock().remove(&self.1);
    }
}

impl Journal {
    // Concurrent subprocess tests can inherit the flock between fork and exec.
    // A persistent lock must fail the test, even if it expects a corrupt log.
    #[cfg(test)]
    pub(crate) async fn reopen_for_test(path: &Path) -> DbResult<Self> {
        use std::time::{Duration, Instant};
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            match Self::open(path) {
                Err(DbError::Storage(msg)) if msg.contains("Failed to lock file") => {
                    assert!(Instant::now() < deadline, "journal still locked: {msg}");
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                result => return result,
            }
        }
    }

    pub fn open(path: &Path) -> DbResult<Self> {
        Self::open_with_prefill(path, false)
    }

    pub fn open_with_prefill(path: &Path, default_prefill: bool) -> DbResult<Self> {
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
        let lane = Arc::new(sync::Lane::default());
        let reader = Arc::new(ReadLane::default());
        let engine = Engine::open(cfg).map_err(fault)?;
        Ok(Self(
            Arc::new(EngineGuard {
                id: NEXT_ENGINE_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
                engine,
                lane: lane.clone(),
                reader,
            }),
            Default::default(),
            lane,
            #[cfg(test)]
            Default::default(),
        ))
    }
    pub fn bytes(&self) -> u64 {
        self.0.get_used_size() as u64
    }
    #[inline]
    pub fn is_syncing(&self) -> bool {
        self.2.is_syncing()
    }
    #[inline]
    pub fn fsync_ewma_us(&self) -> u64 {
        self.2.fsync_ewma_us()
    }
    pub async fn wait_sync_done(&self) {
        self.2.wait_sync_done().await
    }
    #[cfg(test)]
    pub fn fail_writes(&self) {
        self.3.store(true, std::sync::atomic::Ordering::Relaxed);
    }
    pub fn groups(&self) -> Vec<u64> {
        self.0.raft_groups()
    }
    pub fn purge(&self) -> DbResult<Vec<u64>> {
        self.protected_io(|| {
            self.0
                .isolated_read(|engine| engine.purge_expired_files())?
                .map_err(fault)
        })
    }

    /// Install a verified recovery image as the *initial* log. A crash before
    /// the caller stamps the volume may retry the same seed, never replace a log.
    pub fn seed(&self, replica: &Replica, bytes: Vec<u8>) -> DbResult<()> {
        let id = replica.group.id;
        let active = self.1.lock();
        if active.contains(&id)
            || replica.learner
            || replica.identity.generation <= 1
            || !replica.group.voters.contains(&replica.peer)
            || bytes.is_empty()
            || bytes.len() > 60 << 20
        {
            return Err(fault("invalid recovery bootstrap"));
        }
        let mut snap = Snapshot::default();
        snap.set_data(bytes.into());
        let m = snap.mut_metadata();
        m.term = 1;
        m.index = 1;
        m.set_conf_state((replica.group.voters.to_vec(), Vec::<u64>::new()).into());
        if let Some(old) = self.binding(id)? {
            if old != *replica
                || self.0.get_message::<Snapshot>(id, SNAP).map_err(fault)? != Some(snap)
            {
                return Err(fault("conflicting recovery seed"));
            }
            return Ok(());
        }
        if self.groups().contains(&id) {
            return Err(fault("partial group, refusing to seed"));
        }
        let hs = HardState {
            term: 1,
            commit: 1,
            ..HardState::default()
        };
        let mut b = LogBatch::default();
        b.put(
            id,
            BIND.to_vec(),
            bincode::serialize(replica).map_err(fault)?,
        )
        .map_err(fault)?;
        b.put_message(id, SNAP.to_vec(), &snap).map_err(fault)?;
        b.put_message(id, HS.to_vec(), &hs).map_err(fault)?;
        self.write(b)
    }

    /// Provision a never-voted peer from the verified image of an M-published
    /// base. A prior local binding must already have a permanent M tombstone.
    /// Clean + identity + image are a single sync. A restart never repeats Clean.
    pub fn provision(
        &self,
        old: Option<&Replica>,
        next: &Replica,
        at: simpledb_common::native::Position,
        config: &[u8],
        image: Vec<u8>,
    ) -> DbResult<()> {
        let id = next.group.id;
        let active = self.1.lock();
        let cs = raft::eraftpb::ConfState::parse_from_bytes(config).map_err(fault)?;
        if active.contains(&id)
            || !next.learner
            || next.peer == 0
            || at.group != next.group.uuid
            || at.index == 0
            || at.term == 0
            || image.is_empty()
            || image.len() > 60 << 20
            || cs.voters.len() != 3
            || cs.voters.contains(&next.peer)
            || cs.voters_outgoing.contains(&next.peer)
            || self.binding(id)?.as_ref() != old
            || old.is_none() && self.groups().contains(&id)
            || old.is_some_and(|o| {
                o.group != next.group || o.identity != next.identity || o.peer == next.peer
            })
        {
            return Err(fault("unexpected binding or checkpoint for new learner"));
        }
        let mut snap = Snapshot::default();
        snap.set_data(image.into());
        let md = snap.mut_metadata();
        md.index = at.index;
        md.term = at.term;
        md.set_conf_state(cs);
        let hs = HardState {
            term: at.term,
            commit: at.index,
            ..HardState::default()
        };
        let mut batch = LogBatch::default();
        if old.is_some() {
            batch.add_command(id, Command::Clean);
        }
        batch
            .put(id, BIND.to_vec(), bincode::serialize(next).map_err(fault)?)
            .map_err(fault)?;
        batch.put_message(id, SNAP.to_vec(), &snap).map_err(fault)?;
        batch.put_message(id, HS.to_vec(), &hs).map_err(fault)?;
        self.write(batch)
    }

    pub fn binding(&self, id: u64) -> DbResult<Option<Replica>> {
        use bincode::Options as _;
        self.healthy()?;
        self.0
            .get(id, BIND)
            .map(|b| {
                bincode::DefaultOptions::new()
                    .with_fixint_encoding()
                    .reject_trailing_bytes()
                    .with_limit(b.len() as u64)
                    .deserialize(&b)
                    .map_err(fault)
            })
            .transpose()
    }

    pub(crate) fn attach(&self, spec: &Replica, create: bool) -> DbResult<Disk> {
        let id = spec.group.id;
        if !self.1.lock().insert(id) {
            return Err(fault("replica already active in journal"));
        }
        let lease = Lease(self.1.clone(), id);
        match self.binding(id)? {
            Some(current) if &current != spec => {
                return Err(DbError::Corruption(format!(
                    "wrong group or peer in local log {id}"
                )));
            }
            Some(_) => {}
            None if create && !self.groups().contains(&id) => {
                let mut b = LogBatch::default();
                b.put(id, BIND.to_vec(), bincode::serialize(spec).map_err(fault)?)
                    .map_err(fault)?;
                self.write(b)?;
            }
            None => {
                return Err(DbError::Corruption(format!(
                    "no valid persistent identity for group {id}"
                )));
            }
        }
        let snapshot = self
            .0
            .get_message::<Snapshot>(id, SNAP)
            .map_err(fault)?
            .unwrap_or_default();
        let md = snapshot.get_metadata();
        let disk = Disk {
            journal: self.clone(),
            replica: spec.clone(),
            base: md.index,
            base_term: md.term,
            lease: Arc::new(lease),
            durable_hs: self
                .0
                .get_message(id, HS)
                .map_err(fault)?
                .unwrap_or_default(),
            pending_hs: None,
            dirty_commit: None,
            entry_cache: Mutex::new(EntryCache::default()),
            snap_cache: Arc::new(Mutex::new(SnapCache::Empty)),
        };
        let hard = disk.durable_hs();
        let last = disk.last_index().map_err(fault)?;
        if hard.commit < disk.base
            || hard.commit > last
            || disk
                .journal
                .0
                .first_index(id)
                .is_some_and(|first| first != disk.base + 1)
            || (last > 0 && disk.term(last).map_err(fault)? > hard.term)
        {
            return Err(DbError::Corruption(format!(
                "invalid hard state or missing log in group {id}"
            )));
        }
        Ok(disk)
    }
}

const ENTRY_CACHE_MAX_LEN: usize = 2048;
const ENTRY_CACHE_MAX_BYTES: usize = 8 << 20;

#[derive(Default)]
struct EntryCache {
    entries: std::collections::VecDeque<Entry>,
    bytes: usize,
}
impl EntryCache {
    #[inline]
    fn approx_entry_bytes(e: &Entry) -> usize {
        e.data.len() + e.context.len() + 64
    }
    fn clear(&mut self) {
        self.entries.clear();
        self.bytes = 0;
    }
    fn compact_through(&mut self, base: u64) {
        while self.entries.front().is_some_and(|e| e.index <= base) {
            if let Some(old) = self.entries.pop_front() {
                self.bytes = self.bytes.saturating_sub(Self::approx_entry_bytes(&old));
            }
        }
    }
    fn append(&mut self, incoming: &[Entry]) {
        if incoming.is_empty() {
            return;
        }
        let first_new = incoming[0].index;
        if let Some(front) = self.entries.front() {
            let cache_first = front.index;
            let cache_next = cache_first + self.entries.len() as u64;
            if first_new <= cache_first || first_new > cache_next {
                self.clear();
            } else if first_new < cache_next {
                while self.entries.back().is_some_and(|e| e.index >= first_new) {
                    if let Some(old) = self.entries.pop_back() {
                        self.bytes = self.bytes.saturating_sub(Self::approx_entry_bytes(&old));
                    }
                }
            }
        }
        for e in incoming {
            self.bytes = self.bytes.saturating_add(Self::approx_entry_bytes(e));
            self.entries.push_back(e.clone());
        }
        while (self.entries.len() > ENTRY_CACHE_MAX_LEN || self.bytes > ENTRY_CACHE_MAX_BYTES)
            && self.entries.len() > 1
        {
            if let Some(old) = self.entries.pop_front() {
                self.bytes = self.bytes.saturating_sub(Self::approx_entry_bytes(&old));
            }
        }
    }
    fn term(&self, idx: u64) -> Option<u64> {
        let first = self.entries.front()?.index;
        if idx < first {
            return None;
        }
        let off = (idx - first) as usize;
        self.entries.get(off).map(|e| e.term)
    }
    fn entries(&self, low: u64, high: u64, limit: Option<usize>) -> Option<Vec<Entry>> {
        let first = self.entries.front()?.index;
        let next = first + self.entries.len() as u64;
        if low < first || high > next {
            return None;
        }
        let start = (low - first) as usize;
        let end = (high - first) as usize;
        let mut out = Vec::with_capacity((end - start).min(64));
        let mut size = 0usize;
        for e in self.entries.range(start..end) {
            let esz = e.compute_size() as usize;
            if !out.is_empty() && limit.is_some_and(|lim| size.saturating_add(esz) > lim) {
                break;
            }
            size = size.saturating_add(esz);
            out.push(e.clone());
        }
        Some(out)
    }
}

#[derive(Default)]
enum SnapCache {
    #[default]
    Empty,
    Loading(u64),
    Loaded {
        base: u64,
        snap: Snapshot,
        loaded_at: std::time::Instant,
    },
}

pub(crate) struct Disk {
    lease: Arc<Lease>,
    pub journal: Journal,
    replica: Replica,
    pub base: u64,
    base_term: u64,
    durable_hs: HardState,
    // Only the owning RawNode may see an update before the sync completes.
    pending_hs: Option<(u64, HardState)>,
    // Volatile commit-only HardState deferred until next must_sync write, checkpoint, or shutdown.
    dirty_commit: Option<HardState>,
    // Bounded in-memory ring of recently persisted Raft entries so steady-state leader
    // replication and `term()` lookups never hit disk or serialize on `ReadLane`.
    entry_cache: Mutex<EntryCache>,
    // Async-loaded snapshot cache so up-to-60 MiB protobuf parses never block Raft Tokio workers.
    snap_cache: Arc<Mutex<SnapCache>>,
}

impl Disk {
    fn id(&self) -> u64 {
        self.replica.group.id
    }
    pub(crate) fn submit_ready(
        &self,
        batch: LogBatch,
        trace: Option<(u64, u64)>,
    ) -> DbResult<SyncTicket> {
        if self.pending_hs.is_some() {
            return Err(fault("another HardState is pending"));
        }
        self.journal.submit(batch, trace, Some(self.lease.clone()))
    }
    pub(crate) fn durable_hs(&self) -> &HardState {
        &self.durable_hs
    }
    /// Record a commit-only HardState update in memory without an immediate fsync.
    /// The next must_sync Ready, checkpoint, or clean shutdown persists it.
    pub(crate) fn defer_commit_hs(&mut self, hs: HardState) {
        debug_assert_eq!(hs.term, self.durable_hs.term);
        debug_assert_eq!(hs.vote, self.durable_hs.vote);
        self.durable_hs = hs.clone();
        self.dirty_commit = Some(hs);
    }
    pub(crate) fn clear_dirty_commit(&mut self) {
        self.dirty_commit = None;
    }
    pub(crate) fn take_dirty_commit_batch(&mut self) -> DbResult<Option<LogBatch>> {
        let Some(hs) = self.dirty_commit.take() else {
            return Ok(None);
        };
        let mut b = LogBatch::default();
        b.put_message(self.id(), HS.to_vec(), &hs).map_err(fault)?;
        Ok(Some(b))
    }
    /// Expose only commit progress over already stable entries to Raft.
    pub(crate) fn stage_hs(&mut self, number: u64, hs: HardState) -> DbResult<()> {
        self.journal.healthy()?;
        if number == 0
            || self.pending_hs.is_some()
            || hs.term != self.durable_hs.term
            || hs.vote != self.durable_hs.vote
            || hs.commit <= self.durable_hs.commit
            || hs.commit > self.last_index().map_err(fault)?
        {
            return Err(fault("invalid commit-only HardState"));
        }
        self.pending_hs = Some((number, hs));
        Ok(())
    }
    /// Called after the original Ready's ticket succeeds, including on the
    /// synchronous path where Raft has not yet seen the new HardState.
    pub(crate) fn finish_hs(&mut self, number: u64, hs: HardState) -> DbResult<()> {
        self.journal.healthy()?;
        if self
            .pending_hs
            .as_ref()
            .is_some_and(|(n, h)| *n != number || *h != hs)
        {
            return Err(fault("HardState completion does not match staged Ready"));
        }
        self.durable_hs = hs;
        self.pending_hs = None;
        self.dirty_commit = None;
        Ok(())
    }
    pub fn prepare(&self, rd: &Ready, skip_commit_sync: bool) -> DbResult<LogBatch> {
        let id = self.id();
        let mut b = LogBatch::default();
        let snap = rd.snapshot();
        if !snap.is_empty() {
            let meta = snap.get_metadata();
            if meta.index <= self.base || rd.hs().is_none_or(|hs| hs.commit < meta.index) {
                return Err(fault("invalid incoming snapshot boundary"));
            }
            // The incoming snapshot replaces the entire old log, including divergent suffixes.
            b.add_command(id, Command::Clean);
            b.put(
                id,
                BIND.to_vec(),
                bincode::serialize(&self.replica).map_err(fault)?,
            )
            .map_err(fault)?;
            b.put_message(id, SNAP.to_vec(), snap).map_err(fault)?;
        }
        if !rd.entries().is_empty() {
            b.add_entries::<Entries>(id, rd.entries()).map_err(fault)?;
        }
        if let Some(hard) = rd.hs() {
            let commit_only = skip_commit_sync
                && !rd.must_sync()
                && b.is_empty()
                && hard.term == self.durable_hs.term
                && hard.vote == self.durable_hs.vote
                && hard.commit >= self.durable_hs.commit;
            if !commit_only {
                b.put_message(id, HS.to_vec(), hard).map_err(fault)?;
            }
        } else if !b.is_empty()
            && let Some(hard) = &self.dirty_commit
        {
            // Piggyback previously deferred commit progress onto this must_sync batch for free.
            b.put_message(id, HS.to_vec(), hard).map_err(fault)?;
        }
        Ok(b)
    }
    pub(crate) fn cache_entries(&self, entries: &[Entry]) {
        if !entries.is_empty() {
            self.entry_cache.lock().append(entries);
        }
    }
    pub(crate) fn load_snapshot_sync(&self) -> raft::Result<Snapshot> {
        let raw = self
            .journal
            .0
            .get(self.id(), SNAP)
            .ok_or(StorageError::Unavailable)?;
        Snapshot::parse_from_bytes(&raw).map_err(other)
    }
    pub(crate) fn evict_stale_snapshot(&self) {
        const SNAP_CACHE_TTL: std::time::Duration = std::time::Duration::from_secs(30);
        let mut g = self.snap_cache.lock();
        if let SnapCache::Loaded { loaded_at, .. } = &*g
            && loaded_at.elapsed() >= SNAP_CACHE_TTL
        {
            *g = SnapCache::Empty;
        }
    }
    pub fn installed(&mut self, s: &Snapshot) {
        self.base = s.get_metadata().index;
        self.base_term = s.get_metadata().term;
        // Snapshot installation emits `Command::Clean`, wiping any uncommitted divergent
        // suffix > `base` on disk; clear the entire cache so stale suffix entries never survive.
        self.entry_cache.lock().clear();
        *self.snap_cache.lock() = SnapCache::Empty;
    }
    pub async fn checkpoint(&mut self, s: Snapshot, hard: HardState) -> DbResult<()> {
        let md = s.get_metadata();
        if md.index <= self.base
            || md.index > hard.commit
            || self.term(md.index).map_err(fault)? != md.term
        {
            return Err(fault("checkpoint not within stable committed log"));
        }
        // Metadata, state image and compaction marker must recover atomically.
        let mut b = LogBatch::default();
        b.put_message(self.id(), SNAP.to_vec(), &s).map_err(fault)?;
        b.put_message(self.id(), HS.to_vec(), &hard)
            .map_err(fault)?;
        b.add_command(
            self.id(),
            Command::Compact {
                index: md.index + 1,
            },
        );
        self.submit_ready(b, None)?.await?;
        self.durable_hs = hard;
        self.dirty_commit = None;
        self.base = md.index;
        self.base_term = md.term;
        self.entry_cache.lock().compact_through(self.base);
        *self.snap_cache.lock() = SnapCache::Empty;
        Ok(())
    }
}

impl Storage for Disk {
    fn initial_state(&self) -> raft::Result<RaftState> {
        self.journal.healthy().map_err(other)?;
        let hs = self
            .pending_hs
            .as_ref()
            .map_or(&self.durable_hs, |(_, hs)| hs);
        let cs = if self.base > 0 {
            self.load_snapshot_sync()?.get_metadata().get_conf_state().clone()
        } else {
            // A new learner starts outside the bootstrap voters. It may replay from
            // index one or install a later snapshot with its actual membership.
            (self.replica.group.voters.to_vec(), Vec::<u64>::new()).into()
        };
        Ok(RaftState::new(hs.clone(), cs))
    }
    fn entries(
        &self,
        low: u64,
        high: u64,
        max_size: impl Into<Option<u64>>,
        _: GetEntriesContext,
    ) -> raft::Result<Vec<Entry>> {
        if low <= self.base {
            return Err(StorageError::Compacted.into());
        }
        if high < low || high > self.last_index()?.saturating_add(1) {
            return Err(StorageError::Unavailable.into());
        }
        if low == high {
            return Ok(Vec::new());
        }
        let limit = max_size
            .into()
            .map(|n| n.max(1).min(usize::MAX as u64) as usize);
        if let Some(cached) = self.entry_cache.lock().entries(low, high, limit) {
            return Ok(cached);
        }
        let region_id = self.id();
        let out = self
            .journal
            .0
            .isolated_read(move |engine| {
                let mut entries = Vec::new();
                engine.fetch_entries_to::<Entries>(region_id, low, high, limit, &mut entries)?;
                Ok::<_, raft_engine::Error>(entries)
            })
            .map_err(other)?
            .map_err(other)?;
        if out.is_empty()
            || out
                .iter()
                .enumerate()
                .any(|(i, e)| e.index != low + i as u64)
        {
            return Err(StorageError::Unavailable.into());
        }
        Ok(out)
    }
    fn term(&self, idx: u64) -> raft::Result<u64> {
        if idx == self.base {
            return Ok(self.base_term);
        }
        if idx < self.base {
            return Err(StorageError::Compacted.into());
        }
        if idx > self.last_index()? {
            return Err(StorageError::Unavailable.into());
        }
        if let Some(t) = self.entry_cache.lock().term(idx) {
            return Ok(t);
        }
        let region_id = self.id();
        self.journal
            .0
            .isolated_read(move |engine| engine.get_entry::<Entries>(region_id, idx))
            .map_err(other)?
            .map_err(other)?
            .map(|e| e.term)
            .ok_or_else(|| StorageError::Unavailable.into())
    }
    fn first_index(&self) -> raft::Result<u64> {
        Ok(self.base + 1)
    }
    fn last_index(&self) -> raft::Result<u64> {
        Ok(self.journal.0.last_index(self.id()).unwrap_or(self.base))
    }
    fn snapshot(&self, request_index: u64, _: u64) -> raft::Result<Snapshot> {
        if self.base == 0 || request_index > self.base {
            return Err(StorageError::SnapshotTemporarilyUnavailable.into());
        }
        let target_base = self.base;
        {
            let mut g = self.snap_cache.lock();
            match &mut *g {
                SnapCache::Loaded {
                    base,
                    snap,
                    loaded_at,
                } if *base == target_base => {
                    *loaded_at = std::time::Instant::now();
                    return Ok(snap.clone());
                }
                SnapCache::Loading(base) if *base == target_base => {
                    return Err(StorageError::SnapshotTemporarilyUnavailable.into());
                }
                _ => {
                    if let Ok(handle) = tokio::runtime::Handle::try_current() {
                        *g = SnapCache::Loading(target_base);
                        let cache = Arc::clone(&self.snap_cache);
                        let journal = self.journal.clone();
                        let id = self.id();
                        handle.spawn_blocking(move || {
                            let parsed = journal
                                .0
                                .get(id, SNAP)
                                .and_then(|raw| Snapshot::parse_from_bytes(&raw).ok());
                            let mut g = cache.lock();
                            if matches!(*g, SnapCache::Loading(b) if b == target_base) {
                                *g = match parsed {
                                    Some(snap) if snap.get_metadata().index == target_base => {
                                        SnapCache::Loaded {
                                            base: target_base,
                                            snap,
                                            loaded_at: std::time::Instant::now(),
                                        }
                                    }
                                    _ => SnapCache::Empty,
                                };
                            }
                        });
                        return Err(StorageError::SnapshotTemporarilyUnavailable.into());
                    }
                }
            }
        }
        self.load_snapshot_sync()
    }
}

/// Portable, ordered records. A replayed configuration record is a progress
/// marker, never an instruction to reinstate voting rights in another generation.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct Record {
    pub index: u64,
    pub term: u64,
    pub kind: RecordKind,
}
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub enum RecordKind {
    Noop,
    Membership(Vec<u8>),
    Command(Vec<u8>),
}
impl Journal {
    pub(crate) fn range(&self, id: u64, from: u64, through: u64) -> DbResult<Vec<Record>> {
        use raft::eraftpb::EntryType;
        let end = through
            .checked_add(1)
            .ok_or_else(|| fault("unbounded interval"))?;
        if from == 0 || from > end {
            return Err(fault("invalid archive interval"));
        }
        let entries = self
            .0
            .isolated_read(move |engine| {
                let mut entries = Vec::new();
                engine.fetch_entries_to::<Entries>(id, from, end, Some(4 << 20), &mut entries)?;
                Ok::<_, raft_engine::Error>(entries)
            })?
            .map_err(fault)?;
        if entries.is_empty()
            || entries
                .iter()
                .enumerate()
                .any(|(n, e)| e.index != from + n as u64 || e.term == 0 || e.index > through)
        {
            return Err(fault("gap in archived log range"));
        }
        Ok(entries
            .into_iter()
            .map(|e| Record {
                index: e.index,
                term: e.term,
                kind: match e.get_entry_type() {
                    EntryType::EntryNormal if e.data.is_empty() => RecordKind::Noop,
                    EntryType::EntryNormal => RecordKind::Command(e.data.into()),
                    _ => RecordKind::Membership(e.data.into()),
                },
            })
            .collect())
    }
}

#[cfg(test)]
mod isolation_tests {
    use super::*;
    use raft::eraftpb::EntryType;

    #[test]
    fn isolated_read_prevents_cross_journal_block_cache_contamination() {
        let dir1 = tempfile::tempdir().unwrap();
        let dir2 = tempfile::tempdir().unwrap();
        let j1 = Journal::open(dir1.path()).unwrap();
        let j2 = Journal::open(dir2.path()).unwrap();

        let make_entry = |payload: &[u8]| {
            let mut e = Entry::default();
            e.set_entry_type(EntryType::EntryNormal);
            e.term = 1;
            e.index = 1;
            e.data = payload.to_vec().into();
            e
        };
        // Write identical-length entries at the exact same FileBlockHandle in both journals.
        let mut b1 = LogBatch::default();
        b1.add_entries::<Entries>(2, &[make_entry(b"payload-from-journal-A")])
            .unwrap();
        j1.write(b1).unwrap();

        let mut b2 = LogBatch::default();
        b2.add_entries::<Entries>(2, &[make_entry(b"payload-from-journal-B")])
            .unwrap();
        j2.write(b2).unwrap();

        // Reading both journals sequentially on the exact same OS thread must never
        // return j1's cached block when reading j2 (or vice versa).
        for _ in 0..4 {
            let r1 = j1.range(2, 1, 1).unwrap();
            let r2 = j2.range(2, 1, 1).unwrap();
            assert_eq!(r1[0].kind, RecordKind::Command(b"payload-from-journal-A".to_vec()));
            assert_eq!(r2[0].kind, RecordKind::Command(b"payload-from-journal-B".to_vec()));
        }
    }

    #[test]
    fn snapshot_install_clears_divergent_entry_cache_suffix() {
        let dir = tempfile::tempdir().unwrap();
        let journal = Journal::open(dir.path()).unwrap();
        let group = simpledb_common::native::Group {
            id: 42,
            uuid: uuid::Uuid::from_bytes([7u8; 16]),
            name: "g42".into(),
            voters: [1, 2, 3],
        };
        let identity = simpledb_common::native::Identity {
            cluster_uuid: uuid::Uuid::from_bytes([1u8; 16]),
            generation: 1,
        };
        let replica = Replica { group, identity, peer: 1, learner: false };
        let lease = Arc::new(Lease(Arc::new(Mutex::new(HashSet::new())), 42));
        let mut disk = Disk {
            lease,
            journal: journal.clone(),
            replica,
            base: 0,
            base_term: 0,
            durable_hs: HardState::default(),
            pending_hs: None,
            dirty_commit: None,
            entry_cache: Mutex::new(EntryCache::default()),
            snap_cache: Arc::new(Mutex::new(SnapCache::Empty)),
        };
        let mut entries = Vec::new();
        for idx in 1..=10 {
            let mut e = Entry::default();
            e.set_entry_type(EntryType::EntryNormal);
            e.index = idx;
            e.term = if idx <= 5 { 1 } else { 2 };
            e.data = format!("e-{idx}").into_bytes().into();
            entries.push(e);
        }
        let mut b = LogBatch::default();
        b.add_entries::<Entries>(42, &entries).unwrap();
        journal.write(b).unwrap();
        disk.cache_entries(&entries);
        assert_eq!(disk.term(8).unwrap(), 2);

        // Simulate snapshot install at index 5 (which runs Command::Clean on disk).
        let mut clean = LogBatch::default();
        clean.add_command(42, Command::Clean);
        journal.write(clean).unwrap();
        let mut snap = Snapshot::default();
        snap.mut_metadata().index = 5;
        snap.mut_metadata().term = 3;
        disk.installed(&snap);

        assert_eq!(disk.term(5).unwrap(), 3);
        assert!(matches!(
            disk.term(8),
            Err(raft::Error::Store(StorageError::Unavailable))
        ));
    }

    #[test]
    fn corrupt_binding_bounded_and_closed_read_lane_returns_err() {
        let dir = tempfile::tempdir().unwrap();
        let journal = Journal::open(dir.path()).unwrap();
        let mut bomb = vec![0u8; 40];
        bomb[32..40].copy_from_slice(&0xFFFF_FFFF_FFFF_FFFFu64.to_le_bytes());
        let mut batch = LogBatch::default();
        batch.put(99, BIND.to_vec(), bomb).unwrap();
        journal.write(batch).unwrap();
        assert!(journal.binding(99).is_err(), "corrupt binding must fail cleanly");
        let lane = Arc::new(ReadLane::default());
        lane.close();
        assert!(lane.run(Box::new(|| {})).is_err());
    }
}
