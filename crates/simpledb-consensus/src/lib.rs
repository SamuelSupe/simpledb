//! Independent Raft groups backed by durable, per-node log engines.
mod disk;
mod driver;
mod pool;
mod recovery;
mod wal_backend;
pub use recovery::{CopyBudget, CopyStats};
#[cfg(test)]
mod tests;
pub use pool::Pool;
pub mod transport;

pub use disk::{Journal, Record, RecordKind, SyncStats};
pub use driver::{Admission, Peer, PendingWave, WaveGuard};
pub use wal_backend::{RaftEngineBackend, RaftEngineBatch, WalBackend, WalBatch};
pub use raft::eraftpb::{
    ConfChangeSingle, ConfChangeTransition, ConfChangeType, ConfChangeV2, Message,
};
use serde::{Deserialize, Serialize};
use simpledb_common::{
    DbError, DbResult,
    native::{Group, Identity, Position},
};
use std::{collections::BTreeMap, time::Duration};

fn fault(e: impl std::fmt::Display) -> DbError {
    DbError::Storage(format!("raft: {e}"))
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Replica {
    pub identity: Identity,
    pub group: Group,
    pub peer: u64,
    pub learner: bool,
}

/// Cumulative counters for one live replica. Reset on process or replica restart.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub struct PipelineStats {
    pub read_requests: u64,
    pub read_rounds: u64,
    pub proposals: u64,
    pub proposal_bytes: u64,
    pub peak_pending: u64,
    pub peak_read_batch: u64,
    pub queue_us: u64,
    pub ready_sync_us: u64,
    pub durable_readies: u64,
    pub progress_readies: u64,
    pub progress_sync_us: u64,
    pub committed_us: u64,
    pub apply_us: u64,
    pub applied_commands: u64,
    pub barrier_us: u64,
    pub quorum_advance_us: u64,
    pub quorum_samples: u64,
    pub read_queue_us: u64,
    pub progress_with_backlog: u64,
    pub adjacent_pairs: u64,
    /// Fresh ReadIndex probes advertising only the receiver's known commit.
    #[serde(default)]
    pub deferred_read_commits: u64,
}

/// Per-replica counters. Only the versioned diagnostic response carries these
/// across the wire. Keep positional Status frames readable by older peers.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct OverlapStats {
    pub points: u64,
    pub eligible: u64,
    pub blocked: u64,
    pub early_rounds: u64,
    pub early_points: u64,
    pub proved_points: u64,
    pub early_hints: u64,
    pub early_sync_us: u64,
    pub early_apply_us: u64,
    pub ack_before_apply: u64,
    pub timed_rounds: u64,
    /// Wall time shared by a fresh probe and the remaining sync and apply.
    pub overlap_us: u64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Status {
    pub group: u64,
    pub peer: u64,
    pub leader: u64,
    /// Local eligibility for new work. Still requires a read/proposal barrier.
    pub serving: bool,
    pub transferring_to: Option<u64>,
    pub term: u64,
    pub committed: u64,
    pub applied: u64,
    pub stable: u64,
    pub snapshot: u64,
    pub config_index: u64,
    pub voters: Vec<u64>,
    pub outgoing: Vec<u64>,
    pub learners: Vec<u64>,
    pub matched: BTreeMap<u64, u64>,
    /// Monotonic age of the last authenticated append/heartbeat reply in this term.
    pub last_ack_ms: BTreeMap<u64, u64>,
    pub fault: Option<String>,
    pub counters: PipelineStats,
    #[serde(skip)]
    pub overlap: OverlapStats,
}

impl Status {
    pub fn is_leader(&self) -> bool {
        self.leader != 0 && self.leader == self.peer && self.fault.is_none()
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Settings {
    pub tick: Duration,
    pub election_ticks: usize,
    /// Stagger initial voter timeouts within Raft's normal [T, 2T)
    /// interval. A preference never grants leadership or suppresses votes.
    pub preferred_peer: Option<u64>,
    pub deadline: Duration,
    pub max_bytes: usize,
    pub queue: usize,
    pub batch_reads: bool,
    pub batch_proposals: bool,
    /// Permit the library to piggyback an empty commit notification on the
    /// next append or heartbeat. This changes no local sync or quorum rule.
    pub piggyback_commits: bool,
    pub trace_ready: bool,
    pub merge_ready: bool,
    /// Allow one fresh point proof during a data leader's commit-only sync.
    pub ready_read_overlap: bool,
    /// Restrict commit hints only on those fresh probes.
    pub overlap_commit_hint: bool,
    /// Skip synchronous fsync on commit-only HardState advances (!rd.must_sync()),
    /// deferring them to the next must_sync write, checkpoint, or graceful shutdown.
    pub skip_commit_sync: bool,
    /// Serve linearizable reads locally without a ReadIndex heartbeat RTT while
    /// the leader holds a monotonic-clock quorum lease strictly shorter than the
    /// minimum election timeout (requires check_quorum + pre_vote).
    pub lease_read: bool,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            tick: Duration::from_millis(100),
            election_ticks: 15,
            preferred_peer: None,
            deadline: Duration::from_secs(5),
            max_bytes: 32 << 20,
            queue: 1024,
            batch_reads: true,
            batch_proposals: true,
            piggyback_commits: false,
            trace_ready: false,
            merge_ready: false,
            ready_read_overlap: false,
            overlap_commit_hint: false,
            skip_commit_sync: false,
            lease_read: false,
        }
    }
}

#[derive(Debug, Clone)]
pub struct Receipt {
    pub position: Position,
    pub result: Vec<u8>,
}

/// Only deterministic commands reach the machine. Application-level rejections are encoded
/// in the result. Returning Err here quarantines the replica, including on recovery.
#[async_trait::async_trait]
pub trait StateMachine: Send + Sync + 'static {
    async fn apply(&self, at: Position, command: &[u8]) -> DbResult<Vec<u8>>;
    /// Optional fast path letting replicas skip result serialization when `need_result == false`
    /// (e.g. followers or recovery replay where no client awaits a `Receipt`).
    async fn apply_opt(&self, at: Position, command: &[u8], need_result: bool) -> DbResult<Vec<u8>> {
        let _ = need_result;
        self.apply(at, command).await
    }
    /// Return None when a consumer (backup, learner, etc.) still needs the current log.
    async fn checkpoint(&self, at: Position) -> DbResult<Option<Vec<u8>>>;
    /// Capture a portable base without authorizing truncation of any local log.
    async fn backup(&self, at: Position) -> DbResult<Option<Vec<u8>>> {
        self.checkpoint(at).await
    }
    /// Optional point-in-time capture split: captures immutable in-memory state synchronously
    /// on the Raft loop at `at` before returning an off-loop encoder closure.
    #[allow(clippy::type_complexity)]
    fn prepare_backup(
        &self,
        _at: Position,
    ) -> Option<DbResult<Option<Box<dyn FnOnce() -> DbResult<Option<Vec<u8>>> + Send>>>> {
        None
    }
    /// Validate and stage dependencies before an incoming image can replace the old log.
    async fn stage(&self, _at: Position, _image: &[u8]) -> DbResult<()> {
        Ok(())
    }
    async fn stage_learner(&self, at: Position, image: &[u8], _limit: &CopyBudget) -> DbResult<()> {
        self.stage(at, image).await
    }
    async fn restore(&self, at: Position, image: &[u8]) -> DbResult<()>;
}

pub struct Outbound {
    _bytes: tokio::sync::OwnedSemaphorePermit,
    probe: Option<std::sync::Arc<ProbeTiming>>,
    pub group: u64,
    pub message: Message,
    pub source: Peer,
}

struct ProbeTiming {
    round: u64,
    sent: std::sync::OnceLock<tokio::time::Instant>,
}
