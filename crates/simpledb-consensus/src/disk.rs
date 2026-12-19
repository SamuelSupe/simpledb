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
mod exact;
mod sync;
use exact::Exact;
pub use sync::SyncStats;
pub(crate) use sync::SyncTicket;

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

#[derive(Clone)]
pub struct Journal(
    Arc<Engine<Exact>>,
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
    pub fn open(path: &Path) -> DbResult<Self> {
        simpledb_common::native::validate_store_path(path)?;
        let cfg = Config {
            dir: path
                .to_str()
                .ok_or_else(|| fault("invalid raft log path"))?
                .to_owned(),
            recovery_mode: RecoveryMode::AbsoluteConsistency,
            target_file_size: ReadableSize::mb(32),
            purge_threshold: ReadableSize::mb(256),
            recovery_threads: 2,
            enable_log_recycle: false,
            ..Config::default()
        };
        Ok(Self(
            Arc::new(Engine::open_with_file_system(cfg, Arc::new(Exact)).map_err(fault)?),
            Default::default(),
            Default::default(),
            #[cfg(test)]
            Default::default(),
        ))
    }
    pub fn bytes(&self) -> u64 {
        self.0.get_used_size() as u64
    }
    #[cfg(test)]
    pub fn fail_writes(&self) {
        self.3.store(true, std::sync::atomic::Ordering::Relaxed);
    }
    pub fn groups(&self) -> Vec<u64> {
        self.0.raft_groups()
    }
    pub fn purge(&self) -> DbResult<Vec<u64>> {
        self.protected_io(|| self.0.purge_expired_files().map_err(fault))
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
        self.healthy()?;
        self.0
            .get(id, BIND)
            .map(|b| bincode::deserialize(&b).map_err(fault))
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

pub(crate) struct Disk {
    lease: Arc<Lease>,
    pub journal: Journal,
    replica: Replica,
    pub base: u64,
    base_term: u64,
    durable_hs: HardState,
    // Only the owning RawNode may see an update before the sync completes.
    pending_hs: Option<(u64, HardState)>,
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
        Ok(())
    }
    pub fn prepare(&self, rd: &Ready) -> DbResult<LogBatch> {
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
            b.put_message(id, HS.to_vec(), hard).map_err(fault)?;
        }
        Ok(b)
    }
    pub fn installed(&mut self, s: &Snapshot) {
        self.base = s.get_metadata().index;
        self.base_term = s.get_metadata().term;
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
        self.installed(&s);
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
            self.snapshot(0, 0)?.get_metadata().get_conf_state().clone()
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
        let mut out = Vec::new();
        if low == high {
            return Ok(out);
        }
        let limit = max_size
            .into()
            .map(|n| n.max(1).min(usize::MAX as u64) as usize);
        self.journal
            .0
            .fetch_entries_to::<Entries>(self.id(), low, high, limit, &mut out)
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
        self.journal
            .0
            .get_entry::<Entries>(self.id(), idx)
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
        let raw = self
            .journal
            .0
            .get(self.id(), SNAP)
            .ok_or(StorageError::Unavailable)?;
        Snapshot::parse_from_bytes(&raw).map_err(other)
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
        let mut entries = Vec::new();
        self.0
            .fetch_entries_to::<Entries>(id, from, end, Some(4 << 20), &mut entries)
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
