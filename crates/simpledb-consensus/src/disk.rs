//! One engine per durability lane. All writes that authorize a Raft response are synchronous.
//!
//! Storage-engine specifics (`raft-engine 0.4` TLS cache isolation, batch format,
//! panic containment) live behind [`crate::wal_backend::WalBackend`].
use crate::{
    Replica, fault,
    wal_backend::{RaftEngineBackend, WalBackend, WalBatch},
};
use parking_lot::Mutex;
use protobuf::Message as _;
use raft::{
    GetEntriesContext, RaftState, Ready, Storage, StorageError,
    eraftpb::{Entry, HardState, Snapshot},
};
use simpledb_common::{DbError, DbResult};
use std::{collections::HashSet, path::Path, sync::Arc};
mod sync;
pub use sync::SyncStats;
pub(crate) use sync::{FSYNC_EWMA_INIT_US, LaneCore, SyncTicket};

const BIND: &[u8] = b"replica/v1";
const HS: &[u8] = b"hard-state";
const SNAP: &[u8] = b"snapshot";

fn other(e: impl std::fmt::Display) -> raft::Error {
    StorageError::Other(std::io::Error::other(e.to_string()).into()).into()
}

struct JournalInner<B: WalBackend> {
    backend: B,
    active: Arc<Mutex<HashSet<u64>>>,
    lane: Arc<sync::Lane<B>>,
    #[cfg(test)]
    fail_writes: std::sync::atomic::AtomicBool,
}

impl<B: WalBackend> Drop for JournalInner<B> {
    fn drop(&mut self) {
        self.lane.close();
    }
}

/// Type-erased handle for cold background operations (`purge_log_files`,
/// `log_range`, `journal_id`) retained weakly by [`crate::Peer`] so `Peer`
/// stays non-generic while the hot Raft driver stays statically monomorphized.
pub(crate) trait JournalHandle: Send + Sync {
    fn instance_id(&self) -> usize;
    fn purge(&self) -> DbResult<Vec<u64>>;
    fn range(&self, id: u64, from: u64, through: u64) -> DbResult<Vec<Record>>;
}

pub struct Journal<B: WalBackend = RaftEngineBackend>(Arc<JournalInner<B>>);

impl<B: WalBackend> Clone for Journal<B> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<B: WalBackend> JournalHandle for Journal<B> {
    fn instance_id(&self) -> usize {
        Arc::as_ptr(&self.0) as usize
    }
    fn purge(&self) -> DbResult<Vec<u64>> {
        Journal::purge(self)
    }
    fn range(&self, id: u64, from: u64, through: u64) -> DbResult<Vec<Record>> {
        Journal::range(self, id, from, through)
    }
}

pub(crate) struct Lease(Arc<Mutex<HashSet<u64>>>, u64);
impl Drop for Lease {
    fn drop(&mut self) {
        self.0.lock().remove(&self.1);
    }
}

impl Journal<RaftEngineBackend> {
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
        let backend = RaftEngineBackend::open_with_prefill(path, default_prefill)?;
        Ok(Self::from_backend(backend))
    }
}

impl<B: WalBackend> Journal<B> {
    pub(crate) fn from_backend(backend: B) -> Self {
        let lane = Arc::new(sync::Lane::default());
        Self(Arc::new(JournalInner {
            backend,
            active: Default::default(),
            lane,
            #[cfg(test)]
            fail_writes: Default::default(),
        }))
    }

    pub(crate) fn lane_core(&self) -> Arc<LaneCore> {
        self.0.lane.core()
    }

    pub fn bytes(&self) -> u64 {
        self.0.backend.used_bytes()
    }
    #[inline]
    pub fn is_syncing(&self) -> bool {
        self.0.lane.is_syncing()
    }
    #[inline]
    pub fn fsync_ewma_us(&self) -> u64 {
        self.0.lane.fsync_ewma_us()
    }
    pub async fn wait_sync_done(&self) {
        self.0.lane.wait_sync_done().await
    }
    #[cfg(test)]
    pub fn fail_writes(&self) {
        self.0
            .fail_writes
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }
    pub fn groups(&self) -> Vec<u64> {
        self.0.backend.groups()
    }
    pub fn purge(&self) -> DbResult<Vec<u64>> {
        self.protected_io(|| self.0.backend.purge())
    }

    /// Install a verified recovery image as the *initial* log. A crash before
    /// the caller stamps the volume may retry the same seed, never replace a log.
    pub fn seed(&self, replica: &Replica, bytes: Vec<u8>) -> DbResult<()> {
        let id = replica.group.id;
        let active = self.0.active.lock();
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
            if old != *replica || self.0.backend.get_snapshot(id, SNAP)? != Some(snap) {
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
        let mut b = B::Batch::default();
        b.put_kv(id, BIND.to_vec(), bincode::serialize(replica).map_err(fault)?)?;
        b.put_snapshot(id, SNAP, &snap)?;
        b.put_hard_state(id, HS, &hs)?;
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
        let active = self.0.active.lock();
        let cs = raft::eraftpb::ConfState::parse_from_bytes(config).map_err(fault)?;
        if active.contains(&id)
            || !next.learner
            || next.peer == 0
            || at.group != next.group.uuid
            || at.index == 0
            || at.term == 0
            || image.is_empty()
            || image.len() > 60 << 20
            || cs.voters.len() != next.group.voters.len()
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
        let mut batch = B::Batch::default();
        if old.is_some() {
            batch.clean(id);
        }
        batch.put_kv(id, BIND.to_vec(), bincode::serialize(next).map_err(fault)?)?;
        batch.put_snapshot(id, SNAP, &snap)?;
        batch.put_hard_state(id, HS, &hs)?;
        self.write(batch)
    }

    pub fn binding(&self, id: u64) -> DbResult<Option<Replica>> {
        use bincode::Options as _;
        #[derive(serde::Deserialize)]
        struct LegacyGroup {
            id: u64,
            uuid: uuid::Uuid,
            name: String,
            voters: [u64; 3],
        }
        #[derive(serde::Deserialize)]
        struct LegacyReplica {
            identity: simpledb_common::native::Identity,
            group: LegacyGroup,
            peer: u64,
            learner: bool,
        }
        self.healthy()?;
        self.0
            .backend
            .get_kv(id, BIND)?
            .map(|b| {
                let opts = bincode::DefaultOptions::new()
                    .with_fixint_encoding()
                    .reject_trailing_bytes()
                    .with_limit(b.len() as u64);
                if let Ok(r) = opts.deserialize::<Replica>(&b)
                    && simpledb_common::native::validate_voters(r.group.voters.len()).is_ok()
                {
                    return Ok(r);
                }
                opts.deserialize::<LegacyReplica>(&b)
                    .map(|r| Replica {
                        identity: r.identity,
                        group: simpledb_common::native::Group {
                            id: r.group.id,
                            uuid: r.group.uuid,
                            name: r.group.name,
                            voters: r.group.voters.to_vec(),
                        },
                        peer: r.peer,
                        learner: r.learner,
                    })
                    .map_err(fault)
            })
            .transpose()
    }

    pub(crate) fn attach(&self, spec: &Replica, create: bool) -> DbResult<Disk<B>> {
        let id = spec.group.id;
        if !self.0.active.lock().insert(id) {
            return Err(fault("replica already active in journal"));
        }
        let lease = Lease(self.0.active.clone(), id);
        match self.binding(id)? {
            Some(current) if &current != spec => {
                return Err(DbError::Corruption(format!(
                    "wrong group or peer in local log {id}"
                )));
            }
            Some(_) => {}
            None if create && !self.groups().contains(&id) => {
                let mut b = B::Batch::default();
                b.put_kv(id, BIND.to_vec(), bincode::serialize(spec).map_err(fault)?)?;
                self.write(b)?;
            }
            None => {
                return Err(DbError::Corruption(format!(
                    "no valid persistent identity for group {id}"
                )));
            }
        }
        let snapshot = self.0.backend.get_snapshot(id, SNAP)?.unwrap_or_default();
        let md = snapshot.get_metadata();
        let disk = Disk {
            journal: self.clone(),
            replica: spec.clone(),
            base: md.index,
            base_term: md.term,
            lease: Arc::new(lease),
            durable_hs: self.0.backend.get_hard_state(id, HS)?.unwrap_or_default(),
            dirty_commit: None,
            entry_cache: Mutex::new(EntryCache::default()),
            snap_cache: Arc::new(Mutex::new(SnapCache::Empty)),
        };
        let hard = &disk.durable_hs;
        let last = disk.last_index().map_err(fault)?;
        if hard.commit < disk.base
            || hard.commit > last
            || disk
                .journal
                .0
                .backend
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

pub(crate) struct Disk<B: WalBackend = RaftEngineBackend> {
    lease: Arc<Lease>,
    pub journal: Journal<B>,
    replica: Replica,
    pub base: u64,
    base_term: u64,
    durable_hs: HardState,
    // Volatile commit-only HardState deferred until next must_sync write, checkpoint, or shutdown.
    dirty_commit: Option<HardState>,
    // Bounded in-memory ring of recently persisted Raft entries so steady-state leader
    // replication and `term()` lookups never hit disk or serialize on backend readers.
    entry_cache: Mutex<EntryCache>,
    // Async-loaded snapshot cache so up-to-60 MiB protobuf parses never block Raft Tokio workers.
    snap_cache: Arc<Mutex<SnapCache>>,
}

impl<B: WalBackend> Disk<B> {
    fn id(&self) -> u64 {
        self.replica.group.id
    }
    pub(crate) fn submit_ready(
        &self,
        batch: B::Batch,
        trace: Option<(u64, u64)>,
    ) -> DbResult<SyncTicket<B>> {
        self.journal.submit(batch, trace, Some(self.lease.clone()))
    }
    #[cfg(test)]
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
    pub(crate) fn take_dirty_commit_batch(&mut self) -> DbResult<Option<B::Batch>> {
        let Some(hs) = self.dirty_commit.take() else {
            return Ok(None);
        };
        let mut b = B::Batch::default();
        b.put_hard_state(self.id(), HS, &hs)?;
        Ok(Some(b))
    }
    /// Called after a Ready sync ticket completes.
    pub(crate) fn finish_hs(&mut self, hs: HardState) -> DbResult<()> {
        self.journal.healthy()?;
        self.durable_hs = hs;
        self.dirty_commit = None;
        Ok(())
    }
    pub fn prepare(&self, rd: &Ready, skip_commit_sync: bool) -> DbResult<B::Batch> {
        let id = self.id();
        let mut b = B::Batch::default();
        let snap = rd.snapshot();
        if !snap.is_empty() {
            let meta = snap.get_metadata();
            if meta.index <= self.base || rd.hs().is_none_or(|hs| hs.commit < meta.index) {
                return Err(fault("invalid incoming snapshot boundary"));
            }
            // The incoming snapshot replaces the entire old log, including divergent suffixes.
            b.clean(id);
            b.put_kv(
                id,
                BIND.to_vec(),
                bincode::serialize(&self.replica).map_err(fault)?,
            )?;
            b.put_snapshot(id, SNAP, snap)?;
        }
        if !rd.entries().is_empty() {
            b.add_entries(id, rd.entries())?;
        }
        if let Some(hard) = rd.hs() {
            let commit_only = skip_commit_sync
                && !rd.must_sync()
                && b.is_empty()
                && hard.term == self.durable_hs.term
                && hard.vote == self.durable_hs.vote
                && hard.commit >= self.durable_hs.commit;
            if !commit_only {
                b.put_hard_state(id, HS, hard)?;
            }
        } else if !b.is_empty()
            && let Some(hard) = &self.dirty_commit
        {
            // Piggyback previously deferred commit progress onto this must_sync batch for free.
            b.put_hard_state(id, HS, hard)?;
        }
        Ok(b)
    }
    pub(crate) fn cache_entries(&self, entries: &[Entry]) {
        if !entries.is_empty() {
            self.entry_cache.lock().append(entries);
        }
    }
    pub(crate) fn load_snapshot_sync(&self) -> raft::Result<Snapshot> {
        self.journal
            .0
            .backend
            .get_snapshot(self.id(), SNAP)
            .map_err(other)?
            .ok_or_else(|| StorageError::Unavailable.into())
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
        // Snapshot installation emits `clean`, wiping any uncommitted divergent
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
        let mut b = B::Batch::default();
        b.put_snapshot(self.id(), SNAP, &s)?;
        b.put_hard_state(self.id(), HS, &hard)?;
        b.compact_before(self.id(), md.index + 1);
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

impl<B: WalBackend> Storage for Disk<B> {
    fn initial_state(&self) -> raft::Result<RaftState> {
        self.journal.healthy().map_err(other)?;
        let hs = &self.durable_hs;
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
        let out = self
            .journal
            .0
            .backend
            .fetch_entries(self.id(), low, high, limit)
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
        self.journal
            .0
            .backend
            .get_entry(self.id(), idx)
            .map_err(other)?
            .map(|e| e.term)
            .ok_or_else(|| StorageError::Unavailable.into())
    }
    fn first_index(&self) -> raft::Result<u64> {
        Ok(self.base + 1)
    }
    fn last_index(&self) -> raft::Result<u64> {
        Ok(self.journal.0.backend.last_index(self.id()).unwrap_or(self.base))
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
                            let parsed = journal.0.backend.get_snapshot(id, SNAP).ok().flatten();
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
impl<B: WalBackend> Journal<B> {
    pub(crate) fn range(&self, id: u64, from: u64, through: u64) -> DbResult<Vec<Record>> {
        use raft::eraftpb::EntryType;
        let end = through
            .checked_add(1)
            .ok_or_else(|| fault("unbounded interval"))?;
        if from == 0 || from > end {
            return Err(fault("invalid archive interval"));
        }
        let entries = self.0.backend.fetch_entries(id, from, end, Some(4 << 20))?;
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
    use crate::wal_backend::{MemoryWalBackend, RaftEngineBatch, ReadLane};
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
        let mut b1 = RaftEngineBatch::default();
        b1.add_entries(2, &[make_entry(b"payload-from-journal-A")])
            .unwrap();
        j1.write(b1).unwrap();

        let mut b2 = RaftEngineBatch::default();
        b2.add_entries(2, &[make_entry(b"payload-from-journal-B")])
            .unwrap();
        j2.write(b2).unwrap();

        // Reading both journals sequentially on the exact same OS thread must never
        // return j1's cached block when reading j2 (or vice versa).
        for _ in 0..4 {
            let r1 = j1.range(2, 1, 1).unwrap();
            let r2 = j2.range(2, 1, 1).unwrap();
            assert_eq!(
                r1[0].kind,
                RecordKind::Command(b"payload-from-journal-A".to_vec())
            );
            assert_eq!(
                r2[0].kind,
                RecordKind::Command(b"payload-from-journal-B".to_vec())
            );
        }
    }

    #[test]
    fn snapshot_install_clears_divergent_entry_cache_suffix() {
        let journal = Journal::from_backend(MemoryWalBackend::new());
        let group = simpledb_common::native::Group {
            id: 42,
            uuid: uuid::Uuid::from_bytes([7u8; 16]),
            name: "g42".into(),
            voters: vec![1, 2, 3],
        };
        let identity = simpledb_common::native::Identity {
            cluster_uuid: uuid::Uuid::from_bytes([1u8; 16]),
            generation: 1,
        };
        let replica = Replica {
            group,
            identity,
            peer: 1,
            learner: false,
        };
        let lease = Arc::new(Lease(Arc::new(Mutex::new(HashSet::new())), 42));
        let mut disk = Disk {
            lease,
            journal: journal.clone(),
            replica,
            base: 0,
            base_term: 0,
            durable_hs: HardState::default(),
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
        let mut b = <MemoryWalBackend as WalBackend>::Batch::default();
        b.add_entries(42, &entries).unwrap();
        journal.write(b).unwrap();
        disk.cache_entries(&entries);
        assert_eq!(disk.term(8).unwrap(), 2);

        // Simulate snapshot install at index 5 (which runs clean on backend).
        let mut clean = <MemoryWalBackend as WalBackend>::Batch::default();
        clean.clean(42);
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
        let mut batch = RaftEngineBatch::default();
        batch.put_kv(99, BIND.to_vec(), bomb).unwrap();
        journal.write(batch).unwrap();
        assert!(
            journal.binding(99).is_err(),
            "corrupt binding must fail cleanly"
        );
        let lane = Arc::new(ReadLane::default());
        lane.close();
        assert!(lane.run(Box::new(|| {})).is_err());
    }

    #[test]
    fn binding_decodes_legacy_fixed_three_voter_replica() {
        #[derive(serde::Serialize)]
        struct LegacyGroup {
            id: u64,
            uuid: uuid::Uuid,
            name: String,
            voters: [u64; 3],
        }
        #[derive(serde::Serialize)]
        struct LegacyReplica {
            identity: simpledb_common::native::Identity,
            group: LegacyGroup,
            peer: u64,
            learner: bool,
        }
        let dir = tempfile::tempdir().unwrap();
        let journal = Journal::open(dir.path()).unwrap();
        let id = uuid::Uuid::new_v4();
        // Cover all three starting-voter permutations, specifically including `[2, 3, 1]`
        // (exact 24-byte `Vec<u64>` len=2 ambiguity against `[u64; 3]`).
        for (group_id, voters) in [(2u64, [1, 2, 3]), (3u64, [2, 3, 1]), (4u64, [3, 1, 2])] {
            let group_uuid = uuid::Uuid::new_v4();
            let legacy = LegacyReplica {
                identity: simpledb_common::native::Identity {
                    cluster_uuid: id,
                    generation: 1,
                },
                group: LegacyGroup {
                    id: group_id,
                    uuid: group_uuid,
                    name: format!("ls-{}", group_id - 2),
                    voters,
                },
                peer: 2,
                learner: false,
            };
            let mut batch = RaftEngineBatch::default();
            batch
                .put_kv(group_id, BIND.to_vec(), bincode::serialize(&legacy).unwrap())
                .unwrap();
            journal.write(batch).unwrap();
            let loaded = journal.binding(group_id).unwrap().unwrap();
            assert_eq!(loaded.peer, 2);
            assert_eq!(loaded.group.uuid, group_uuid);
            assert_eq!(loaded.group.voters, voters.to_vec());
        }
    }
}
