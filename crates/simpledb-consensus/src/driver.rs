use crate::{
    disk::{Disk, JournalHandle, LaneCore},
    fault,
    wal_backend::{RaftEngineBackend, WalBackend, WalBatch},
    *,
};
use protobuf::Message as _;
use raft::{
    RawNode, SnapshotStatus, StateRole, Storage,
    eraftpb::{ConfChange, Entry, EntryType, MessageType, Snapshot},
};
use std::{
    collections::{HashMap, VecDeque},
    sync::{
        Arc, Weak,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch};
use tokio::time::{Instant, MissedTickBehavior};
use uuid::Uuid;

mod adjacent;

struct Inbox {
    rx: mpsc::Receiver<Event>,
    // Usually the single event carried over from adjacent batching.
    buffer: VecDeque<Event>,
    next_tick: Instant,
    tick: Duration,
}

impl Inbox {
    fn new(rx: mpsc::Receiver<Event>, settings: Settings) -> Self {
        Self {
            rx,
            buffer: VecDeque::new(),
            next_tick: Instant::now() + settings.tick,
            tick: settings.tick,
        }
    }

    fn try_next(&mut self) -> Option<Event> {
        self.buffer.pop_front().or_else(|| self.rx.try_recv().ok())
    }

    fn after_tick(&mut self, scheduled: Instant, now: Instant) {
        let period = self.tick;
        self.next_tick = scheduled + period;
        // Interval returns the old deadline even when Skip has already moved
        // the timer past several missed ticks. Keep the same phase. For very
        // short periods keep the conservative bound inside timer tolerance.
        let late = now.saturating_duration_since(scheduled);
        if late >= period
            && late > Duration::from_millis(5)
            && let Ok(offset) = u64::try_from(late.as_nanos() % period.as_nanos())
        {
            self.next_tick = now + (period - Duration::from_nanos(offset));
        }
    }
}

#[test]
fn missed_ticks_resume_on_the_original_interval_boundary() {
    let (_, rx) = mpsc::channel(1);
    let mut inbox = Inbox::new(rx, Settings::default());
    let period = inbox.tick;
    let start = inbox.next_tick;
    inbox.after_tick(start, start + period * 2 + period / 3);
    assert_eq!(inbox.next_tick, start + period * 3);
    inbox.after_tick(start + period * 3, start + period * 3 + period / 5);
    assert_eq!(inbox.next_tick, start + period * 4);
}

/// Validate that any `MsgAppend` carries strictly contiguous entry indices starting at
/// `msg.index + 1` (defense in depth against malformed peers and upstream raft-0.7.0 bugs).
#[inline]
pub(crate) fn valid_append_entries(msg: &Message) -> bool {
    msg.get_msg_type() != MessageType::MsgAppend
        || msg
            .get_entries()
            .iter()
            .enumerate()
            .all(|(i, e)| msg.index.checked_add(i as u64 + 1) == Some(e.index))
}

type Reply = oneshot::Sender<DbResult<Receipt>>;
enum Action {
    Fence,
    Propose(Vec<u8>),
    Change(ConfChangeV2, Option<(u64, u64)>),
    Read { local: bool, point: Option<u64> },
    Transfer(u64, Option<(u64, u64)>),
    Checkpoint,
    Archived(Position, Vec<u8>),
    Capture,
    ConfigAt(Position),
    Campaign,
}
enum Event {
    Proposals {
        guard: Option<WaveGuard>,
        admitted: Option<oneshot::Sender<Admission>>,
        entries: Vec<(Vec<u8>, Reply, OwnedSemaphorePermit)>,
        deadline: Instant,
        // Reserve one queue slot per command even though there is one
        // wakeup. Excess reservations are released on dequeue or stop.
        slots: Vec<mpsc::OwnedPermit<Event>>,
    },
    Request {
        cmd: Action,
        deadline: Instant,
        reply: Reply,
        bytes: OwnedSemaphorePermit,
    },
    Received(Message, OwnedSemaphorePermit, Option<Instant>),
    Feedback(u64, bool, bool),
    Shutdown(oneshot::Sender<()>),
}

static MONO_EPOCH: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();

#[inline]
fn mono_now_ns() -> u64 {
    let origin = *MONO_EPOCH.get_or_init(std::time::Instant::now);
    origin.elapsed().as_nanos().min(u64::MAX as u128) as u64
}

#[inline]
fn mono_instant_to_ns(at: Instant) -> u64 {
    let origin = *MONO_EPOCH.get_or_init(std::time::Instant::now);
    at.into_std()
        .saturating_duration_since(origin)
        .as_nanos()
        .min(u64::MAX as u128) as u64
}

struct Endpoint {
    peer_id: u64,
    group_id: u64,
    group_uuid: Uuid,
    applied: AtomicU64,
    committed: AtomicU64,
    stable: AtomicU64,
    config_index: AtomicU64,
    term: AtomicU64,
    leader: AtomicU64,
    serving: AtomicBool,
    has_outgoing: AtomicBool,
    transferring: AtomicBool,
    is_voter: AtomicBool,
    lease_term: AtomicU64,
    lease_until_ns: AtomicU64,
    lease_reads: AtomicU64,
    applied_notify: tokio::sync::Notify,
    journal: Weak<dyn JournalHandle>,
    lane: Arc<LaneCore>,
    tx: mpsc::Sender<Event>,
    budget: Arc<Semaphore>,
    inbound: Arc<Semaphore>,
    outbound: Arc<Semaphore>,
    stopped: watch::Receiver<bool>,
    status: watch::Receiver<Status>,
    settings: Settings,
}
#[derive(Clone)]
pub struct Peer(Arc<Endpoint>);

struct Proposal {
    sent: Instant,
    token: Vec<u8>,
    reply: Reply,
    _bytes: OwnedSemaphorePermit,
}
struct Reader {
    waiters: Vec<(Instant, Reply)>,
    index: Option<u64>,
    term: u64,
    since: Instant,
    timing: Option<Arc<ProbeTiming>>,
}

struct ApplyJob {
    at: Position,
    data: bytes::Bytes,
    context: bytes::Bytes,
    pending: Option<Proposal>,
}
struct ApplyDone {
    index: u64,
    term: u64,
    apply_us: u64,
    cmds: u64,
    error: Option<DbError>,
}

struct Driver<B: WalBackend = RaftEngineBackend> {
    node: RawNode<Disk<B>>,
    spec: Replica,
    machine: Arc<dyn StateMachine>,
    outbound: mpsc::Sender<Outbound>,
    endpoint: Weak<Endpoint>,
    view: watch::Sender<Status>,
    pending: BTreeMap<u64, Proposal>,
    reads: HashMap<Vec<u8>, Reader>,
    read_batch: Option<Vec<u8>>,
    waiting: usize,
    counters: PipelineStats,
    last_ack: BTreeMap<u64, (u64, Instant)>,
    applied: u64,
    dispatched_apply: u64,
    applied_term: u64,
    last_config: u64,
    trace_ready: bool,
    skip_commit_sync: bool,
    lease_read: bool,
    lease_duration: Duration,
    lease_term: u64,
    lease_until: Option<Instant>,
    lease_probe: Option<(Vec<u8>, u64, Instant)>,
    last_quorum: u64,
    configs: BTreeMap<u64, raft::eraftpb::ConfState>,
    cached_conf_index: u64,
    cached_conf: (Vec<u64>, Vec<u64>, Vec<u64>),
    apply_tx: mpsc::Sender<Vec<ApplyJob>>,
    apply_done_rx: mpsc::UnboundedReceiver<ApplyDone>,
}

fn busy(reason: impl Into<String>) -> DbError {
    DbError::ServerBusy(reason.into())
}
fn unknown() -> DbError {
    DbError::CommitOutcomeUnknown(
        "raft proposal must be resolved by original request identity".into(),
    )
}

/// Bound to a single driver. A guard for a successor is only minted after
/// every preceding command was accepted in order. It never proves durability.
#[derive(Clone, Copy, Debug)]
pub struct WaveGuard {
    group: u64,
    peer: u64,
    config: u64,
    term: u64,
    tail: u64,
    require_applied: bool,
}
impl WaveGuard {
    pub fn applied(s: &Status) -> Option<Self> {
        (s.is_leader()
            && s.serving
            && s.outgoing.is_empty()
            && s.applied == s.stable
            && s.applied == s.committed)
            .then_some(Self {
                group: s.group,
                peer: s.peer,
                config: s.config_index,
                term: s.term,
                tail: s.applied,
                require_applied: true,
            })
    }
    /// Lock-free / zero-allocation equivalent of `WaveGuard::applied(&peer.status())`.
    #[inline]
    pub fn applied_fast(p: &Peer) -> Option<Self> {
        if !p.is_serving_leader() || !p.is_leader_fast() || p.has_outgoing() || !p.is_healthy_fast()
        {
            return None;
        }
        let applied = p.applied_index();
        let stable = p.stable_index();
        let committed = p.committed_index();
        let term = p.current_term();
        let config = p.config_index();
        // Re-check serving & applied after reading the other atomics to ensure consistency.
        if applied == stable
            && applied == committed
            && p.is_serving_leader()
            && p.current_term() == term
            && !p.has_outgoing()
        {
            Some(Self {
                group: p.group_id(),
                peer: p.peer_id(),
                config,
                term,
                tail: applied,
                require_applied: true,
            })
        } else {
            None
        }
    }
    /// Only a complete contiguous append on the sampled driver can seed a successor.
    pub fn follows(&self, base: Self, count: usize) -> bool {
        !self.require_applied
            && base.require_applied
            && self.group == base.group
            && self.peer == base.peer
            && self.term == base.term
            && self.config == base.config
            && base.tail.checked_add(count as u64) == Some(self.tail)
    }
    /// Check that this post-admission tail immediately follows a previous post-admission tail
    /// (used when chaining multi-inflight speculative successor waves).
    pub fn follows_tail(&self, prev: Self, count: usize) -> bool {
        !self.require_applied
            && !prev.require_applied
            && self.group == prev.group
            && self.peer == prev.peer
            && self.term == prev.term
            && self.config == prev.config
            && prev.tail.checked_add(count as u64) == Some(self.tail)
    }
    pub fn term(&self) -> u64 {
        self.term
    }
    fn allows<B: WalBackend>(&self, d: &Driver<B>) -> bool {
        let r = &d.node.raft;
        self.group == d.spec.group.id
            && self.peer == d.spec.peer
            && self.config == d.last_config
            && self.term == r.term
            && d.applied_term == r.term
            && r.state == StateRole::Leader
            && r.lead_transferee.is_none()
            && !r.has_pending_conf()
            && r.prs().conf().to_conf_state().voters_outgoing.is_empty()
            && r.raft_log.last_index() == self.tail
            && (!self.require_applied
                || (d.applied == self.tail
                    && r.raft_log.committed == self.tail
                    && d.node.store().last_index().ok() == Some(self.tail)))
    }
}
#[derive(Debug)]
pub enum Admission {
    /// No command was offered to RawNode. Revalidation is safe.
    Stale,
    /// One or more commands may already be in the log. Await all receipts.
    Uncertain,
    Accepted(WaveGuard),
}
pub struct PendingWave {
    waiters: Vec<Wait>,
    admission: oneshot::Receiver<Admission>,
    deadline: Instant,
}
impl PendingWave {
    pub fn deadline(&self) -> Instant {
        self.deadline
    }
    pub async fn admission(&mut self) -> Admission {
        tokio::time::timeout_at(self.deadline, &mut self.admission)
            .await
            .ok()
            .and_then(Result::ok)
            .unwrap_or(Admission::Uncertain)
    }
    pub async fn finish(self) -> Vec<DbResult<Receipt>> {
        let mut out = Vec::with_capacity(self.waiters.len());
        for w in self.waiters {
            out.push(w.finish().await);
        }
        out
    }
}
struct Wait {
    rx: oneshot::Receiver<DbResult<Receipt>>,
    deadline: Instant,
    mutation: bool,
}
impl Wait {
    async fn finish(self) -> DbResult<Receipt> {
        match tokio::time::timeout_at(self.deadline, self.rx).await {
            Ok(Ok(r)) => r,
            _ if self.mutation => Err(unknown()),
            _ => Err(busy("raft barrier unavailable")),
        }
    }
}
impl Peer {
    /// Start one serialized group on the caller's runtime. Use a separate runtime and journal for Meta.
    pub async fn start(
        journal: Journal,
        spec: Replica,
        create: bool,
        machine: Arc<dyn StateMachine>,
        outbound: mpsc::Sender<Outbound>,
        settings: Settings,
    ) -> DbResult<Self> {
        Self::start_with_backend(journal, spec, create, machine, outbound, settings).await
    }

    /// Start one serialized group backed by any [`WalBackend`] implementation.
    pub(crate) async fn start_with_backend<B: WalBackend>(
        journal: Journal<B>,
        spec: Replica,
        create: bool,
        machine: Arc<dyn StateMachine>,
        outbound: mpsc::Sender<Outbound>,
        settings: Settings,
    ) -> DbResult<Self> {
        if settings.tick.is_zero()
            || settings.queue == 0
            || settings.max_bytes == 0
            || settings.max_bytes > u32::MAX as usize
            || spec.group.id == 0
            || spec.peer == 0
            || (!spec.learner && !spec.group.voters.contains(&spec.peer))
        {
            return Err(fault("invalid Raft runtime configuration"));
        }
        let bind = spec.clone();
        let disk = tokio::task::spawn_blocking(move || journal.attach(&bind, create))
            .await
            .map_err(fault)??;
        let applied = disk.base;
        let applied_term = disk.term(applied).map_err(fault)?;
        if applied != 0 {
            let snapshot = disk.load_snapshot_sync().map_err(fault)?;
            machine
                .restore(
                    Position {
                        group: spec.group.uuid,
                        index: applied,
                        term: applied_term,
                    },
                    snapshot.get_data(),
                )
                .await?;
        }
        let t = settings.election_ticks;
        let (min_election_tick, max_election_tick) = match settings.preferred_peer {
            Some(p) if t >= 6 && p == spec.peer => (t, t.saturating_add(t / 4)),
            Some(_) if t >= 6 => (t.saturating_add(t / 3), t.saturating_mul(2)),
            _ => (0, 0),
        };
        let config = raft::Config {
            min_election_tick,
            max_election_tick,
            id: spec.peer,
            applied,
            heartbeat_tick: 1,
            election_tick: settings.election_ticks,
            check_quorum: true,
            pre_vote: true,
            read_only_option: raft::ReadOnlyOption::Safe,
            max_size_per_msg: 1 << 20,
            max_inflight_msgs: 64,
            max_uncommitted_size: settings.max_bytes as u64,
            max_committed_size_per_ready: 8 << 20,
            // Kept enabled for single-RPC `propose_many` batching; coalescing in the driver loop
            // flushes `ready()` before stepping again whenever `raft.msgs` holds an empty
            // `MsgAppend`, avoiding upstream raft-0.7.0 `util::is_continuous_ents` merging
            // non-contiguous re-probed entries onto an empty `MsgAppend`.
            batch_append: true,
            // Keep the full synchronous Ready path. raft-rs still broadcasts
            // for pending membership changes and ReadIndex heartbeats.
            skip_bcast_commit: settings.piggyback_commits,
            ..Default::default()
        };
        let logger = slog::Logger::root(slog::Discard, slog::o!());
        let node = RawNode::new(&config, disk, &logger).map_err(fault)?;
        let (tx, rx) = mpsc::channel(settings.queue);
        let (view, status) = watch::channel(Status::default());
        let (done, stopped) = watch::channel(false);
        // A retained routing or monitoring handle must not keep the old
        // engine's exclusive file lock after shutdown has acknowledged.
        let lane = node.store().journal.lane_core();
        let journal: Arc<dyn JournalHandle> = Arc::new(node.store().journal.clone());
        let init_stable = node.store().last_index().unwrap_or(applied);
        let init_is_voter = node.raft.prs().conf().voters().contains(spec.peer);
        let inner = Arc::new(Endpoint {
            peer_id: spec.peer,
            group_id: spec.group.id,
            group_uuid: spec.group.uuid,
            applied: AtomicU64::new(applied),
            committed: AtomicU64::new(node.raft.raft_log.committed),
            stable: AtomicU64::new(init_stable),
            config_index: AtomicU64::new(0),
            term: AtomicU64::new(node.raft.term),
            leader: AtomicU64::new(node.raft.leader_id),
            serving: AtomicBool::new(false),
            has_outgoing: AtomicBool::new(false),
            transferring: AtomicBool::new(false),
            is_voter: AtomicBool::new(init_is_voter),
            lease_term: AtomicU64::new(0),
            lease_until_ns: AtomicU64::new(0),
            lease_reads: AtomicU64::new(0),
            applied_notify: tokio::sync::Notify::new(),
            journal: Arc::downgrade(&journal),
            lane,
            tx,
            budget: Arc::new(Semaphore::new(settings.max_bytes)),
            status,
            settings,
            stopped,
            inbound: Arc::new(Semaphore::new(64 << 20)),
            outbound: Arc::new(Semaphore::new(96 << 20)),
        });
        let election_timeout = settings.tick.saturating_mul(settings.election_ticks as u32);
        let lease_duration = if settings.election_ticks >= 4 {
            (election_timeout / 2).saturating_sub(settings.tick)
        } else {
            Duration::ZERO
        };
        let lease_read = settings.lease_read && !lease_duration.is_zero();
        let init_conf = node.raft.prs().conf().to_conf_state();
        let cached_conf = (
            init_conf.voters.clone(),
            init_conf.voters_outgoing.clone(),
            init_conf.learners.clone(),
        );
        let (apply_tx, mut apply_rx) = mpsc::channel::<Vec<ApplyJob>>(128);
        let (apply_done_tx, apply_done_rx) = mpsc::unbounded_channel::<ApplyDone>();
        {
            let apply_machine = machine.clone();
            let apply_ep = Arc::downgrade(&inner);
            tokio::spawn(async move {
                'worker: while let Some(batch) = apply_rx.recv().await {
                    let mut last_at = None::<Position>;
                    let mut total_us = 0u64;
                    let mut total_cmds = 0u64;
                    for job in batch {
                        let applying = Instant::now();
                        let need_result = job.pending.is_some();
                        let had_cmd = !job.data.is_empty();
                        let res = if had_cmd {
                            apply_machine
                                .apply_opt(job.at, &job.data, need_result)
                                .await
                        } else {
                            Ok(Vec::new())
                        };
                        if had_cmd {
                            total_us += applying.elapsed().as_micros() as u64;
                            total_cmds += 1;
                        }
                        match res {
                            Ok(result) => {
                                last_at = Some(job.at);
                                if let Some(ep) = apply_ep.upgrade() {
                                    ep.applied.store(job.at.index, Ordering::Release);
                                    ep.applied_notify.notify_waiters();
                                }
                                if let Some(p) = job.pending {
                                    let r = if p.token.as_slice() == job.context.as_ref() {
                                        Ok(Receipt {
                                            position: job.at,
                                            result,
                                        })
                                    } else {
                                        Err(unknown())
                                    };
                                    let _ = p.reply.send(r);
                                }
                            }
                            Err(e) => {
                                if let Some(p) = job.pending {
                                    let _ = p.reply.send(Err(e.clone()));
                                }
                                let _ = apply_done_tx.send(ApplyDone {
                                    index: job.at.index,
                                    term: job.at.term,
                                    apply_us: total_us,
                                    cmds: total_cmds,
                                    error: Some(e),
                                });
                                break 'worker;
                            }
                        }
                    }
                    if let Some(at) = last_at
                        && apply_done_tx
                            .send(ApplyDone {
                                index: at.index,
                                term: at.term,
                                apply_us: total_us,
                                cmds: total_cmds,
                                error: None,
                            })
                            .is_err()
                    {
                        break;
                    }
                }
            });
        }
        let mut driver = Driver {
            configs: BTreeMap::from([(applied, init_conf)]),
            node,
            spec,
            machine,
            outbound,
            endpoint: Arc::downgrade(&inner),
            view,
            pending: Default::default(),
            reads: Default::default(),
            read_batch: None,
            waiting: 0,
            counters: Default::default(),
            last_ack: Default::default(),
            applied,
            dispatched_apply: applied,
            applied_term,
            last_config: applied,
            trace_ready: settings.trace_ready,
            skip_commit_sync: settings.skip_commit_sync,
            lease_read,
            lease_duration,
            lease_term: 0,
            lease_until: None,
            lease_probe: None,
            last_quorum: applied,
            cached_conf_index: applied,
            cached_conf,
            apply_tx,
            apply_done_rx,
        };
        driver.ready().await?;
        driver.drain_apply().await?;
        driver.publish();
        tokio::spawn(async move {
            if let Err(e) = driver.run(rx, settings).await {
                tracing::error!(group=driver.spec.group.id,peer=driver.spec.peer, error=%e,"isolating failed Raft replica");
                driver.invalidate_lease();
                if let Some(ep) = driver.endpoint.upgrade() {
                    ep.leader.store(0, Ordering::Release);
                    ep.serving.store(false, Ordering::Release);
                }
                driver.view.send_modify(|s| {
                    s.fault = Some(e.to_string());
                    s.leader = 0;
                });
            }
            let _ = driver.drain_apply().await;
            driver.invalidate_lease();
            driver.flush_dirty_commit().await;
            driver.cancel();
            drop(driver);
            drop(journal);
            let _ = done.send(true);
        });
        Ok(Self(inner))
    }

    #[inline]
    pub fn peer_id(&self) -> u64 {
        self.0.peer_id
    }
    #[inline]
    pub fn group_id(&self) -> u64 {
        self.0.group_id
    }
    #[inline]
    pub fn applied_index(&self) -> u64 {
        self.0.applied.load(Ordering::Acquire)
    }
    #[inline]
    pub fn committed_index(&self) -> u64 {
        self.0.committed.load(Ordering::Acquire)
    }
    #[inline]
    pub fn stable_index(&self) -> u64 {
        self.0.stable.load(Ordering::Acquire)
    }
    #[inline]
    pub fn config_index(&self) -> u64 {
        self.0.config_index.load(Ordering::Acquire)
    }
    #[inline]
    pub fn current_term(&self) -> u64 {
        self.0.term.load(Ordering::Acquire)
    }
    #[inline]
    pub fn leader_id(&self) -> u64 {
        self.0.leader.load(Ordering::Acquire)
    }
    #[inline]
    pub fn is_leader_fast(&self) -> bool {
        let l = self.0.leader.load(Ordering::Acquire);
        l != 0 && l == self.0.peer_id
    }
    #[inline]
    pub fn is_serving_leader(&self) -> bool {
        self.0.serving.load(Ordering::Acquire)
    }
    #[inline]
    pub fn has_outgoing(&self) -> bool {
        self.0.has_outgoing.load(Ordering::Acquire)
    }
    #[inline]
    pub fn is_transferring(&self) -> bool {
        self.0.transferring.load(Ordering::Acquire)
    }
    #[inline]
    pub fn is_healthy_fast(&self) -> bool {
        !self.0.tx.is_closed() && self.0.lane.healthy().is_ok()
    }
    #[inline]
    pub fn is_healthy_voter(&self) -> bool {
        self.0.is_voter.load(Ordering::Acquire) && self.is_healthy_fast()
    }
    #[inline]
    pub fn journal_syncing(&self) -> bool {
        self.0.lane.is_syncing()
    }
    #[inline]
    pub fn journal_fsync_ewma_us(&self) -> u64 {
        self.0.lane.fsync_ewma_us()
    }
    pub async fn wait_journal_idle(&self) {
        self.0.lane.wait_sync_done().await;
    }
    pub fn status(&self) -> Status {
        let mut s = self.0.status.borrow().clone();
        // Lease proofs bypass the driver queue. Include their load in scheduling
        // without charging them a quorum round or waking the driver.
        s.counters.read_requests = s.counters.read_requests.saturating_add(
            self.0.lease_reads.load(Ordering::Relaxed),
        );
        let atomic_applied = self.0.applied.load(Ordering::Acquire);
        if atomic_applied > s.applied {
            s.applied = atomic_applied;
            s.stable = s.stable.max(atomic_applied);
            s.committed = s.committed.max(atomic_applied);
        }
        if s.fault.is_none() {
            if self.0.tx.is_closed() {
                s.fault = Some("stopped".into());
            } else if let Err(e) = self.0.lane.healthy() {
                s.fault = Some(e.to_string());
            }
        }
        if s.fault.is_some() {
            s.leader = 0;
            s.serving = false;
        }
        s
    }
    pub fn receive(&self, m: Message) -> DbResult<()> {
        if m.to != self.0.peer_id || m.from == 0 || m.from == m.to {
            return Err(fault("invalid Raft message identity"));
        }
        let bytes = self
            .0
            .inbound
            .clone()
            .try_acquire_many_owned(m.compute_size())
            .map_err(|_| busy("raft inbound bytes exhausted"))?;
        let arrival = (self.0.settings.trace_ready
            && m.get_msg_type() == MessageType::MsgHeartbeatResponse
            && !m.get_context().is_empty())
        .then(Instant::now);
        self.0
            .tx
            .try_send(Event::Received(m, bytes, arrival))
            .map_err(|_| busy("raft receive queue unavailable"))
    }
    pub fn feedback(&self, to: u64, snapshot: bool, success: bool) {
        if snapshot || !success {
            let _ = self.0.tx.try_send(Event::Feedback(to, snapshot, success));
        }
    }
    pub async fn shutdown(&self) {
        let (tx, rx) = oneshot::channel();
        if self.0.tx.send(Event::Shutdown(tx)).await.is_ok() {
            let _ = rx.await;
        }
        let _ = self.0.stopped.clone().wait_for(|done| *done).await;
    }
    fn enqueue(&self, cmd: Action) -> DbResult<Wait> {
        let size = match &cmd {
            Action::Archived(_, b) => b.len().min(self.0.settings.max_bytes),
            Action::Propose(b) => b.len(),
            Action::Change(c, _) => c.compute_size().max(1) as usize,
            _ => 1,
        };
        let mutation = matches!(cmd, Action::Fence | Action::Propose(_) | Action::Change(..));
        if size == 0 || size > self.0.settings.max_bytes {
            return Err(DbError::SemanticError("invalid Raft command size".into()));
        }
        let bytes = self
            .0
            .budget
            .clone()
            .try_acquire_many_owned(size as u32)
            .map_err(|_| busy("raft bytes exhausted"))?;
        let deadline = Instant::now() + self.0.settings.deadline;
        let (reply, rx) = oneshot::channel();
        self.0
            .tx
            .try_send(Event::Request {
                cmd,
                deadline,
                reply,
                bytes,
            })
            .map_err(|_| busy("raft queue unavailable"))?;
        Ok(Wait {
            rx,
            deadline,
            mutation,
        })
    }
    async fn call(&self, cmd: Action) -> DbResult<Receipt> {
        self.enqueue(cmd)?.finish().await
    }
    /// Optional successors yield to foreground and protocol work well before
    /// the existing bounded admission queues are exhausted.
    pub fn successor_capacity(&self, entries: usize, bytes: usize) -> bool {
        self.0.tx.capacity().saturating_sub(entries) >= self.0.settings.queue / 4
            && self.0.budget.available_permits().saturating_sub(bytes)
                >= self.0.settings.max_bytes / 4
    }
    /// Enqueue atomically with respect to other driver events. A successful
    /// enqueue is not a successful append, and neither proves application.
    pub fn submit_wave(
        &self,
        commands: Vec<Vec<u8>>,
        guard: Option<WaveGuard>,
    ) -> DbResult<PendingWave> {
        let n = commands.len();
        if !(1..=64).contains(&n) {
            return Err(busy("invalid wave width"));
        }
        let deadline = Instant::now() + self.0.settings.deadline;
        let mut slots = Vec::with_capacity(n - 1);
        for _ in 1..n {
            slots.push(
                self.0
                    .tx
                    .clone()
                    .try_reserve_owned()
                    .map_err(|_| busy("raft queue unavailable"))?,
            );
        }
        let mut entries = Vec::with_capacity(n);
        let mut waiters = Vec::with_capacity(n);
        for command in commands {
            if command.is_empty() || command.len() > self.0.settings.max_bytes {
                return Err(DbError::SemanticError("invalid Raft command size".into()));
            }
            let bytes = self
                .0
                .budget
                .clone()
                .try_acquire_many_owned(command.len() as u32)
                .map_err(|_| busy("raft bytes exhausted"))?;
            let (reply, rx) = oneshot::channel();
            entries.push((command, reply, bytes));
            waiters.push(Wait {
                rx,
                deadline,
                mutation: true,
            });
        }
        let (admitted, admission) = oneshot::channel();
        self.0
            .tx
            .try_send(Event::Proposals {
                entries,
                deadline,
                slots,
                guard,
                admitted: Some(admitted),
            })
            .map_err(|_| busy("raft queue unavailable"))?;
        Ok(PendingWave {
            waiters,
            admission,
            deadline,
        })
    }
    /// Enqueue in caller order, before waiting on the first receipt. Never
    /// enqueue a suffix if backpressure rejected a predecessor.
    pub async fn propose_many(&self, commands: Vec<Vec<u8>>) -> Vec<DbResult<Receipt>> {
        let n = commands.len();
        if self.0.settings.batch_proposals && (2..=64).contains(&n) {
            return match self.submit_wave(commands, None) {
                Ok(w) => w.finish().await,
                Err(e) => vec![Err(e); n],
            };
        }
        let mut blocked = false;
        let queued: Vec<_> = commands
            .into_iter()
            .map(|data| {
                if blocked {
                    return Err(busy("earlier proposal was not admitted"));
                }
                let r = self.enqueue(Action::Propose(data));
                blocked = r.is_err();
                r
            })
            .collect();
        let mut result = Vec::with_capacity(queued.len());
        for item in queued {
            result.push(match item {
                Ok(w) => w.finish().await,
                Err(e) => Err(e),
            });
        }
        result
    }
    pub async fn propose(&self, command: Vec<u8>) -> DbResult<Receipt> {
        self.call(Action::Propose(command)).await
    }
    /// Order a no-op behind an uncertain proposal before validating dependent writes.
    pub async fn fence(&self) -> DbResult<Position> {
        self.call(Action::Fence).await.map(|r| r.position)
    }
    #[inline]
    pub fn has_valid_lease(&self) -> bool {
        if !self.0.settings.lease_read {
            return false;
        }
        let until = self.0.lease_until_ns.load(Ordering::Acquire);
        until != 0 && mono_now_ns() < until && self.is_serving_leader() && !self.has_outgoing()
    }
    #[inline]
    fn try_lease_read_target(&self, term: u64, target: u64) -> Option<Position> {
        let applied = self.applied_index();
        if applied == 0 || applied < target {
            return None;
        }
        let until = self.0.lease_until_ns.load(Ordering::Acquire);
        if until == 0
            || mono_now_ns() >= until
            || self.current_term() != term
            || !self.is_serving_leader()
            || self.has_outgoing()
        {
            return None;
        }
        self.0.lease_reads.fetch_add(1, Ordering::Relaxed);
        Some(Position {
            group: self.0.group_uuid,
            index: applied,
            term,
        })
    }
    /// Lock-free linearizable read proof while this leader holds a valid
    /// monotonic-clock quorum lease and has applied through its committed index.
    #[inline]
    pub fn try_lease_read(&self) -> Option<Position> {
        if !self.0.settings.lease_read {
            return None;
        }
        let until = self.0.lease_until_ns.load(Ordering::Acquire);
        if until == 0 || mono_now_ns() >= until || !self.is_serving_leader() || self.has_outgoing()
        {
            return None;
        }
        let term = self.0.lease_term.load(Ordering::Acquire);
        if term == 0 || term != self.current_term() {
            return None;
        }
        let committed = self.committed_index();
        if committed == 0 {
            return None;
        }
        self.try_lease_read_target(term, committed)
    }
    /// Wait briefly for local apply catch-up against the `committed_index` snapshot
    /// captured when this read entered (fixed linearizable target), avoiding starvation
    /// behind newly arriving writes and eliminating unnecessary cross-node ReadIndex RTTs.
    pub async fn wait_lease_read(&self) -> Option<Position> {
        if !self.0.settings.lease_read {
            return None;
        }
        let until = self.0.lease_until_ns.load(Ordering::Acquire);
        if until == 0 || mono_now_ns() >= until || !self.is_serving_leader() || self.has_outgoing()
        {
            return None;
        }
        let term = self.0.lease_term.load(Ordering::Acquire);
        if term == 0 || term != self.current_term() {
            return None;
        }
        // Snapshot the linearizable ReadIndex target once while holding a valid lease.
        let target = self.committed_index();
        if target == 0 {
            return None;
        }
        if let Some(pos) = self.try_lease_read_target(term, target) {
            return Some(pos);
        }
        if self.0.tx.is_closed() {
            return None;
        }
        let deadline = tokio::time::Instant::now() + Duration::from_millis(2);
        loop {
            let notified = self.0.applied_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(pos) = self.try_lease_read_target(term, target) {
                return Some(pos);
            }
            if !self.has_valid_lease() || self.current_term() != term || self.0.tx.is_closed() {
                return None;
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                return self.try_lease_read_target(term, target);
            }
        }
    }
    pub async fn read_index(&self) -> DbResult<Position> {
        if let Some(pos) = self.wait_lease_read().await {
            return Ok(pos);
        }
        self.call(Action::Read {
            local: false,
            point: None,
        })
        .await
        .map(|r| r.position)
    }
    /// Safe ReadIndex for data consumed on this leader. Callers that wait
    /// for another replica to apply the result must use `read_index` instead.
    pub async fn read_index_local(&self) -> DbResult<Position> {
        if let Some(pos) = self.wait_lease_read().await {
            return Ok(pos);
        }
        self.local_proof(None).await
    }
    /// First Safe ReadIndex for a current point lookup consumed on this leader.
    /// The caller must still validate its view and any intervening mutations.
    pub async fn read_index_point(&self) -> DbResult<Position> {
        if let Some(pos) = self.wait_lease_read().await {
            return Ok(pos);
        }
        self.local_proof(Some(0)).await
    }
    /// The diagnostic id is process-local and never used to identify a proof.
    pub async fn read_index_point_traced(&self, id: u64) -> DbResult<Position> {
        if let Some(pos) = self.wait_lease_read().await {
            return Ok(pos);
        }
        self.local_proof(Some(id)).await
    }
    async fn local_proof(&self, point: Option<u64>) -> DbResult<Position> {
        let local = self.0.settings.merge_ready && self.0.settings.piggyback_commits;
        self.call(Action::Read { local, point })
            .await
            .map(|r| r.position)
    }
    /// Return the exact historical membership matching an archived state image.
    /// A Raft snapshot for that index predates a new learner and cannot simply
    /// have the current voters grafted onto it.
    pub async fn configuration_at(&self, at: Position) -> DbResult<Vec<u8>> {
        self.call(Action::ConfigAt(at)).await.map(|r| r.result)
    }
    pub async fn change(&self, c: ConfChangeV2) -> DbResult<Position> {
        self.call(Action::Change(c, None)).await.map(|r| r.position)
    }
    /// The queued change must still refer to exactly the inspected term and
    /// configuration, even if a cancellation has restored the same voter set.
    pub async fn change_if(&self, c: ConfChangeV2, seen: &Status) -> DbResult<Position> {
        self.call(Action::Change(c, Some((seen.term, seen.config_index))))
            .await
            .map(|r| r.position)
    }
    /// The caller obtains both the descriptor and digest from an accepted M
    /// publication. Validate bytes before entering the Raft driver's event loop.
    pub async fn checkpoint_archived(
        &self,
        at: Position,
        image: Vec<u8>,
        digest: [u8; 32],
    ) -> DbResult<Position> {
        use sha2::{Digest, Sha256};
        if image.is_empty()
            || image.len() > 60 << 20
            || <[u8; 32]>::from(Sha256::digest(&image)) != digest
        {
            return Err(fault("archived checkpoint digest or size"));
        }
        self.call(Action::Archived(at, image))
            .await
            .map(|r| r.position)
    }
    pub async fn checkpoint(&self) -> DbResult<Position> {
        self.call(Action::Checkpoint).await.map(|r| r.position)
    }
    pub fn journal_id(&self) -> Option<usize> {
        self.0.journal.upgrade().map(|j| j.instance_id())
    }
    pub fn purge_log_files(&self) -> DbResult<Vec<u64>> {
        self.0
            .journal
            .upgrade()
            .ok_or_else(|| busy("peer is stopped"))?
            .purge()
    }
    pub async fn log_range(&self, from: u64, through: u64) -> DbResult<Vec<crate::Record>> {
        let status = self.status();
        if status.applied < through
            || status.fault.is_some()
            || status.snapshot >= from
            || from > through
        {
            return Err(busy("requested archive range is not available"));
        }
        let journal = self
            .0
            .journal
            .upgrade()
            .ok_or_else(|| busy("peer is stopped"))?;
        tokio::task::spawn_blocking(move || journal.range(status.group, from, through))
            .await
            .map_err(fault)?
    }
    pub async fn capture(&self) -> DbResult<Receipt> {
        self.call(Action::Capture).await
    }
    pub async fn transfer(&self, to: u64) -> DbResult<()> {
        self.call(Action::Transfer(to, None)).await.map(|_| ())
    }
    pub async fn transfer_if(&self, to: u64, seen: &Status) -> DbResult<()> {
        self.call(Action::Transfer(to, Some((seen.term, seen.config_index))))
            .await
            .map(|_| ())
    }
    pub async fn campaign(&self) -> DbResult<()> {
        self.call(Action::Campaign).await.map(|_| ())
    }
}

impl<B: WalBackend> Driver<B> {
    fn at(&self, index: u64, term: u64) -> Position {
        Position {
            group: self.spec.group.uuid,
            index,
            term,
        }
    }
    fn receipt(&self) -> Receipt {
        Receipt {
            position: self.at(self.applied, self.applied_term),
            result: Vec::new(),
        }
    }
    async fn flush_dirty_commit(&mut self) {
        if self.node.store().journal.healthy().is_err() {
            return;
        }
        if let Ok(Some(batch)) = self.node.mut_store().take_dirty_commit_batch()
            && let Ok(ticket) = self.node.store().submit_ready(batch, None)
        {
            let _ = ticket.await;
        }
    }
    fn publish(&mut self) {
        let r = &self.node.raft;
        let conf_changed = self.cached_conf_index != self.last_config;
        if conf_changed {
            let mut conf = r.prs().conf().to_conf_state();
            self.cached_conf = (
                conf.take_voters(),
                conf.take_voters_outgoing(),
                conf.take_learners(),
            );
            self.cached_conf_index = self.last_config;
        }
        let stable = self.node.store().last_index().unwrap_or_default();
        let committed = r.raft_log.committed;
        let has_outgoing = !self.cached_conf.1.is_empty();
        let transferring = r.lead_transferee.is_some();
        let is_voter = self.cached_conf.0.contains(&self.spec.peer);
        let serving = r.state == StateRole::Leader
            && self.applied_term == r.term
            && r.lead_transferee.is_none()
            && (is_voter || has_outgoing);
        if let Some(ep) = self.endpoint.upgrade() {
            ep.applied.fetch_max(self.applied, Ordering::AcqRel);
            ep.committed.fetch_max(committed, Ordering::AcqRel);
            ep.stable.store(stable, Ordering::Release);
            ep.config_index.store(self.last_config, Ordering::Release);
            ep.term.store(r.term, Ordering::Release);
            ep.leader.store(r.leader_id, Ordering::Release);
            ep.serving.store(serving, Ordering::Release);
            ep.has_outgoing.store(has_outgoing, Ordering::Release);
            ep.transferring.store(transferring, Ordering::Release);
            ep.is_voter.store(is_voter, Ordering::Release);
        }
        let snapshot = self.node.store().base;
        let group = self.spec.group.id;
        let peer = self.spec.peer;
        let leader = r.leader_id;
        let transferring_to = r.lead_transferee;
        let term = r.term;
        let applied = self.applied;
        let config_index = self.last_config;
        let counters = self.counters;
        let is_leader_role = r.state == StateRole::Leader;
        let cached_conf = &self.cached_conf;
        let last_ack = &self.last_ack;
        // Mutate the watch slot in place to reuse Vec / BTreeMap buffers across events.
        self.view.send_modify(|s| {
            s.group = group;
            s.peer = peer;
            s.leader = leader;
            s.serving = serving;
            s.transferring_to = transferring_to;
            s.term = term;
            s.applied = applied;
            s.committed = committed;
            s.stable = stable;
            s.snapshot = snapshot;
            s.config_index = config_index;
            if conf_changed || s.voters.is_empty() {
                s.voters.clone_from(&cached_conf.0);
                s.outgoing.clone_from(&cached_conf.1);
                s.learners.clone_from(&cached_conf.2);
            }
            s.matched.retain(|id, _| r.prs().get(*id).is_some());
            for (id, p) in r.prs().iter() {
                s.matched.insert(*id, p.matched);
            }
            if is_leader_role {
                s.last_ack_ms.retain(|id, _| {
                    last_ack
                        .get(id)
                        .is_some_and(|(t, _)| *t == term && r.prs().get(*id).is_some())
                });
                for (&id, &(t, at)) in last_ack {
                    if t == term && r.prs().get(id).is_some() {
                        s.last_ack_ms.insert(id, at.elapsed().as_millis() as u64);
                    }
                }
            } else if !s.last_ack_ms.is_empty() {
                s.last_ack_ms.clear();
            }
            s.fault = None;
            s.counters = counters;
        });
    }
    fn can_hold_lease(&self) -> bool {
        let r = &self.node.raft;
        self.lease_read
            && r.state == StateRole::Leader
            && self.applied_term == r.term
            && r.lead_transferee.is_none()
            && !r.has_pending_conf()
            && r.prs().conf().voters().contains(self.spec.peer)
            && r.prs().conf().to_conf_state().voters_outgoing.is_empty()
    }
    /// When a leader removes itself from the voter set (e.g. after LeaveJoint on a
    /// 1-voter replacement), raft-rs keeps it in Leader state until leadership is
    /// handed off. Transfer immediately to the best remaining voter so the new
    /// configuration takes over cleanly without stalling on heartbeats.
    fn handoff_if_removed_leader(&mut self) {
        let r = &self.node.raft;
        if r.state != StateRole::Leader || r.lead_transferee.is_some() {
            return;
        }
        let cs = r.prs().conf().to_conf_state();
        if cs.voters.contains(&self.spec.peer) || !cs.voters_outgoing.is_empty() {
            return;
        }
        if let Some(target) = cs
            .voters
            .iter()
            .copied()
            .max_by_key(|id| r.prs().get(*id).map_or(0, |p| p.matched))
        {
            self.invalidate_lease();
            self.node.transfer_leader(target);
        }
    }
    fn invalidate_lease(&mut self) {
        self.lease_until = None;
        self.lease_probe = None;
        if let Some(ep) = self.endpoint.upgrade() {
            ep.lease_until_ns.store(0, Ordering::Release);
            ep.lease_term.store(0, Ordering::Release);
        }
    }
    fn renew_lease(&mut self, sent_at: Instant, term: u64) {
        if !self.can_hold_lease() || term != self.node.raft.term {
            self.invalidate_lease();
            return;
        }
        let until = sent_at + self.lease_duration;
        if until <= Instant::now() {
            return;
        }
        if self.lease_term != term || self.lease_until.is_none_or(|cur| until > cur) {
            self.lease_term = term;
            self.lease_until = Some(until);
            if let Some(ep) = self.endpoint.upgrade() {
                ep.lease_term.store(term, Ordering::Release);
                ep.lease_until_ns
                    .store(mono_instant_to_ns(until), Ordering::Release);
            }
        }
    }
    fn lease_valid(&self) -> bool {
        self.can_hold_lease()
            && self.lease_term == self.node.raft.term
            && self.lease_until.is_some_and(|u| Instant::now() < u)
    }
    fn maybe_refresh_lease(&mut self) {
        if !self.can_hold_lease() {
            self.invalidate_lease();
            return;
        }
        let now = Instant::now();
        if let Some((_, term, sent)) = &self.lease_probe {
            if *term != self.node.raft.term || now.saturating_duration_since(*sent) > self.lease_duration {
                self.lease_probe = None;
            } else {
                return;
            }
        }
        let needs_refresh = match self.lease_until {
            None => true,
            Some(until) => until.saturating_duration_since(now) <= self.lease_duration / 2,
        };
        if needs_refresh {
            let token = Uuid::new_v4().as_bytes().to_vec();
            self.lease_probe = Some((token.clone(), self.node.raft.term, now));
            self.node.read_index(token);
        }
    }
    fn cancel(&mut self) {
        self.invalidate_lease();
        for (_, p) in std::mem::take(&mut self.pending) {
            let _ = p.reply.send(Err(unknown()));
        }
        for (_, r) in self.reads.drain() {
            for (_, tx) in r.waiters {
                let _ = tx.send(Err(busy("lost raft leadership")));
            }
        }
        self.waiting = 0;
    }
    #[inline]
    fn has_empty_append_in_msgs(&self) -> bool {
        self.node
            .raft
            .msgs
            .iter()
            .any(|m| m.get_msg_type() == MessageType::MsgAppend && m.entries.is_empty())
    }
    fn dispatch(&self, messages: Vec<Message>, failed: &mut Vec<(u64, bool)>) {
        for m in messages {
            if !valid_append_entries(&m) {
                debug_assert!(false, "refusing to send non-contiguous MsgAppend: {m:?}");
                tracing::error!(
                    group = self.spec.group.id,
                    peer = self.spec.peer,
                    to = m.to,
                    index = m.index,
                    entries = m.entries.len(),
                    "dropped outbound non-contiguous MsgAppend"
                );
                continue;
            }
            let Some(source) = self.endpoint.upgrade() else {
                return;
            };
            let to = m.to;
            let snapshot = m.get_msg_type() == MessageType::MsgSnapshot;
            let sent = source
                .outbound
                .clone()
                .try_acquire_many_owned(m.compute_size())
                .is_ok_and(|_bytes| {
                    self.outbound
                        .try_send(Outbound {
                            _bytes,
                            group: self.spec.group.id,
                            probe: if m.get_msg_type() == MessageType::MsgHeartbeat
                                && !m.get_context().is_empty()
                            {
                                self.reads
                                    .get(m.get_context())
                                    .and_then(|r| r.timing.clone())
                            } else {
                                None
                            },
                            source: Peer(source),
                            message: m,
                        })
                        .is_ok()
                });
            if !sent {
                failed.push((to, snapshot));
            }
        }
    }
    fn apply_done(&mut self, done: ApplyDone) -> DbResult<()> {
        if let Some(err) = done.error {
            return Err(err);
        }
        if done.cmds > 0 {
            self.counters.apply_us += done.apply_us;
            self.counters.applied_commands += done.cmds;
        }
        self.applied = done.index;
        self.applied_term = done.term;
        self.node.advance_apply_to(done.index);
        if let Some(ep) = self.endpoint.upgrade() {
            ep.applied.fetch_max(done.index, Ordering::AcqRel);
            ep.committed
                .store(self.node.raft.raft_log.committed, Ordering::Release);
        }
        Ok(())
    }
    fn try_drain_apply(&mut self) -> DbResult<bool> {
        let mut progressed = false;
        while let Ok(done) = self.apply_done_rx.try_recv() {
            self.apply_done(done)?;
            progressed = true;
        }
        Ok(progressed)
    }
    async fn drain_apply(&mut self) -> DbResult<()> {
        while self.applied < self.dispatched_apply {
            let Some(done) = self.apply_done_rx.recv().await else {
                return Err(fault("apply worker exited unexpectedly"));
            };
            self.apply_done(done)?;
        }
        Ok(())
    }
    async fn apply(&mut self, e: Entry) -> DbResult<()> {
        self.drain_apply().await?;
        if e.index != self.applied + 1 {
            return Err(fault("noncontiguous apply"));
        }
        let at = self.at(e.index, e.term);
        if e.get_entry_type() != EntryType::EntryNormal {
            self.last_config = e.index;
        }
        let applying = Instant::now();
        let need_result = self.pending.contains_key(&e.index);
        if let Some(p) = self.pending.get(&e.index) {
            self.counters.committed_us += p.sent.elapsed().as_micros() as u64;
        }
        let result = match e.get_entry_type() {
            EntryType::EntryNormal if !e.data.is_empty() => {
                let result = self.machine.apply_opt(at, e.get_data(), need_result).await?;
                self.counters.apply_us += applying.elapsed().as_micros() as u64;
                self.counters.applied_commands += 1;
                result
            }
            EntryType::EntryNormal => Vec::new(),
            EntryType::EntryConfChange => {
                let cc = ConfChange::parse_from_bytes(e.get_data()).map_err(fault)?;
                self.node.apply_conf_change(&cc).map_err(fault)?;
                Vec::new()
            }
            EntryType::EntryConfChangeV2 => {
                let cc = ConfChangeV2::parse_from_bytes(e.get_data()).map_err(fault)?;
                self.node.apply_conf_change(&cc).map_err(fault)?;
                Vec::new()
            }
        };
        if e.get_entry_type() != EntryType::EntryNormal {
            self.invalidate_lease();
            self.last_ack
                .retain(|id, _| self.node.raft.prs().get(*id).is_some());
            let cs = self.node.raft.prs().conf().to_conf_state();
            if let Some(ep) = self.endpoint.upgrade() {
                ep.has_outgoing
                    .store(!cs.voters_outgoing.is_empty(), Ordering::Release);
            }
            self.configs.insert(e.index, cs);
            self.handoff_if_removed_leader();
        }
        self.applied = e.index;
        self.dispatched_apply = e.index;
        self.applied_term = e.term;
        self.node.advance_apply_to(e.index);
        if let Some(ep) = self.endpoint.upgrade() {
            ep.applied.fetch_max(e.index, Ordering::AcqRel);
            ep.committed
                .store(self.node.raft.raft_log.committed, Ordering::Release);
        }
        if let Some(p) = self.pending.remove(&e.index) {
            let r = if p.token == e.get_context() {
                Ok(Receipt {
                    position: at,
                    result,
                })
            } else {
                Err(unknown())
            };
            let _ = p.reply.send(r);
        }
        Ok(())
    }
    async fn dispatch_apply_batch(&mut self, entries: Vec<Entry>) -> DbResult<()> {
        let mut batch: Vec<ApplyJob> = Vec::with_capacity(entries.len());
        for e in entries {
            if e.get_entry_type() != EntryType::EntryNormal
                || (e.data.is_empty() && batch.is_empty() && self.applied == self.dispatched_apply)
            {
                if !batch.is_empty() {
                    self.apply_tx
                        .send(std::mem::take(&mut batch))
                        .await
                        .map_err(|_| fault("apply worker closed"))?;
                }
                self.apply(e).await?;
                continue;
            }
            if e.index != self.dispatched_apply + 1 {
                return Err(fault("noncontiguous apply"));
            }
            let at = self.at(e.index, e.term);
            let pending = self.pending.remove(&e.index);
            if let Some(p) = &pending {
                self.counters.committed_us += p.sent.elapsed().as_micros() as u64;
            }
            self.dispatched_apply = e.index;
            batch.push(ApplyJob {
                at,
                data: e.data,
                context: e.context,
                pending,
            });
        }
        if !batch.is_empty() {
            self.apply_tx
                .send(batch)
                .await
                .map_err(|_| fault("apply worker closed"))?;
        }
        Ok(())
    }
    fn new_reader(&mut self) -> Vec<u8> {
        let token = Uuid::new_v4().as_bytes().to_vec();
        self.counters.read_rounds += 1;
        self.reads.insert(
            token.clone(),
            Reader {
                waiters: Vec::new(),
                index: None,
                term: self.node.raft.term,
                since: Instant::now(),
                timing: self.trace_ready.then(|| {
                    Arc::new(ProbeTiming {
                        round: self.counters.read_rounds,
                        sent: Default::default(),
                    })
                }),
            },
        );
        token
    }
    fn add_reader(
        &mut self,
        token: &[u8],
        deadline: Instant,
        reply: Reply,
        point: Option<u64>,
    ) {
        let r = self.reads.get_mut(token).unwrap();
        r.waiters.push((deadline, reply));
        self.waiting += 1;
        self.counters.read_requests += 1;
        if let Some(peer) = self.endpoint.upgrade() {
            let queued = peer
                .settings
                .deadline
                .saturating_sub(deadline.saturating_duration_since(Instant::now()))
                .as_micros() as u64;
            self.counters.read_queue_us += queued;
            if self.trace_ready
                && let Some(point_id) = point
            {
                tracing::debug!(
                    target: "simpledb::native_perf",
                    group = self.spec.group.id,
                    term = r.term,
                    point_id,
                    queued_us = queued,
                    round = self.counters.read_rounds,
                    "point admitted"
                );
            }
        }
        self.counters.peak_read_batch = self.counters.peak_read_batch.max(r.waiters.len() as u64);
    }
    fn record_arrival(&mut self, msg: &Message, at: Instant) {
        if self.trace_ready
            && msg.term == self.node.raft.term
            && self.node.raft.prs().conf().voters().contains(msg.from)
            && let Some(reader) = self.reads.get(msg.get_context())
            && let Some(timing) = &reader.timing
        {
            tracing::debug!(
                target: "simpledb::native_perf",
                group = self.spec.group.id,
                round = timing.round,
                outbound_us = timing
                    .sent
                    .get()
                    .map(|t| t.saturating_duration_since(reader.since).as_micros() as u64),
                transport_us = timing
                    .sent
                    .get()
                    .map(|t| at.saturating_duration_since(*t).as_micros() as u64),
                probe_us = at.saturating_duration_since(reader.since).as_micros() as u64,
                ack_queue_us = at.elapsed().as_micros() as u64,
                "proof response"
            );
        }
    }
    fn record_proof(&mut self, reader: &Reader) {
        if self.trace_ready
            && let Some(timing) = &reader.timing
        {
            tracing::debug!(
                target: "simpledb::native_perf",
                group = self.spec.group.id,
                round = timing.round,
                index = reader.index,
                applied = self.applied,
                proof_us = reader.since.elapsed().as_micros() as u64,
                "proof delivered"
            );
        }
    }
    async fn ready(&mut self) -> DbResult<()> {
        self.node.store().journal.healthy()?;
        while self.node.has_ready() {
            let commit = self.node.raft.raft_log.committed;
            if commit > self.last_quorum {
                if let Some(ep) = self.endpoint.upgrade() {
                    ep.committed.store(commit, Ordering::Release);
                }
                let mut newest_sent = None::<Instant>;
                for (&index, prop) in self.pending.range((self.last_quorum + 1)..=commit) {
                    let us = prop.sent.elapsed().as_micros() as u64;
                    self.counters.quorum_samples += 1;
                    self.counters.quorum_advance_us += us;
                    newest_sent = Some(match newest_sent {
                        Some(cur) => cur.max(prop.sent),
                        None => prop.sent,
                    });
                    if self.trace_ready {
                        tracing::debug!(target:"simpledb::native_perf",group=self.spec.group.id,index,term=self.node.raft.term,quorum_us=us,"commit observed");
                    }
                }
                self.last_quorum = commit;
                if let Some(sent_at) = newest_sent {
                    self.renew_lease(sent_at, self.node.raft.term);
                }
            }
            let mut rd = self.node.ready();
            if !rd.snapshot().is_empty() {
                let snap = rd.snapshot();
                let md = snap.get_metadata();
                self.machine
                    .stage(self.at(md.index, md.term), snap.get_data())
                    .await?;
            }
            let batch = self.node.store().prepare(&rd, self.skip_commit_sync)?;
            // RawNode exposes only leader messages that need no disk
            // acknowledgement here. Replicate in parallel with the local
            // sync. Never step the node again until Ready is advanced.
            let mut failed = Vec::new();
            self.dispatch(rd.take_messages(), &mut failed);
            if batch.is_empty() {
                if self.skip_commit_sync
                    && !rd.must_sync()
                    && let Some(hs) = rd.hs()
                {
                    self.node.mut_store().defer_commit_hs(hs.clone());
                }
            } else {
                let before = Instant::now();
                let number = rd.number();
                let must_sync = rd.must_sync();
                let trace = self.trace_ready.then_some((self.spec.group.id, number));
                if let Some((group, ready)) = trace {
                    tracing::debug!(target:"simpledb::native_perf",group,ready,peer=self.spec.peer,leader=self.node.raft.leader_id,term=self.node.raft.term,config=self.last_config,first=rd.entries().first().map(|e|e.index),last=rd.entries().last().map(|e|e.index),commit=rd.hs().map(|h|h.commit),must_sync=rd.must_sync(),"ready");
                }
                if !rd.must_sync()
                    && self
                        .endpoint
                        .upgrade()
                        .is_some_and(|e| e.tx.capacity() < e.settings.queue)
                {
                    self.counters.progress_with_backlog += 1;
                }
                let ticket = self.node.store().submit_ready(batch, trace)?;
                ticket.await?;
                if !rd.entries().is_empty() {
                    self.node.store().cache_entries(rd.entries());
                }
                if let Some(hs) = rd.hs() {
                    self.node.mut_store().finish_hs(hs.clone())?;
                } else {
                    self.node.mut_store().clear_dirty_commit();
                }
                self.node.store().journal.healthy()?;
                let elapsed = before.elapsed().as_micros() as u64;
                self.counters.ready_sync_us += elapsed;
                // Account for commit-only progress separately. Both paths
                // have completed the same synchronous write at this point.
                if must_sync {
                    self.counters.durable_readies += 1;
                } else {
                    self.counters.progress_readies += 1;
                    self.counters.progress_sync_us += elapsed;
                }
            }
            if !rd.snapshot().is_empty() {
                self.drain_apply().await?;
                let snap = rd.snapshot();
                let md = snap.get_metadata();
                self.machine
                    .restore(self.at(md.index, md.term), snap.get_data())
                    .await?;
                self.node.mut_store().installed(snap);
                self.configs.clear();
                self.configs.insert(md.index, md.get_conf_state().clone());
                self.last_config = md.index;
                self.applied = md.index;
                self.dispatched_apply = md.index;
                self.applied_term = md.term;
                if let Some(ep) = self.endpoint.upgrade() {
                    ep.applied.store(md.index, Ordering::Release);
                    ep.committed
                        .store(self.node.raft.raft_log.committed.max(md.index), Ordering::Release);
                    ep.applied_notify.notify_waiters();
                }
            }
            let mut send = rd.take_persisted_messages();
            let mut apply = rd.take_committed_entries();
            for rs in rd.take_read_states() {
                if self
                    .lease_probe
                    .as_ref()
                    .is_some_and(|(tok, term, _)| tok == &rs.request_ctx && *term == self.node.raft.term)
                {
                    let (_, term, sent_at) = self.lease_probe.take().unwrap();
                    self.renew_lease(sent_at, term);
                    continue;
                }
                if let Some(r) = self.reads.get_mut(&rs.request_ctx) {
                    r.index = Some(rs.index);
                    let (since, term) = (r.since, r.term);
                    self.renew_lease(since, term);
                }
            }
            let mut light = self.node.advance_append(rd);
            send.extend(light.take_messages());
            apply.extend(light.take_committed_entries());
            // The LightReady commit index alone is volatile. Persisted entries and voter state
            // already suffice for elections. Checkpoints always save a matching HardState.
            if self.node.raft.raft_log.applied() < self.applied {
                self.node.advance_apply_to(self.applied);
            }
            self.dispatch(send, &mut failed);
            self.report_failures(failed);
            if let Some(ep) = self.endpoint.upgrade() {
                ep.committed
                    .fetch_max(self.node.raft.raft_log.committed, Ordering::AcqRel);
            }
            self.dispatch_apply_batch(apply).await?;
            self.try_drain_apply()?;
        }
        if !self.can_hold_lease() {
            self.invalidate_lease();
        }
        if self.node.raft.state != StateRole::Leader {
            self.cancel();
        }
        self.finish_reads()
    }
    fn finish_reads(&mut self) -> DbResult<()> {
        if self.reads.is_empty() {
            return Ok(());
        }
        self.node.store().journal.healthy()?;
        let mut completed = Vec::new();
        self.reads.retain(|id, r| {
            let n = r.waiters.len();
            r.waiters
                .retain(|(deadline, tx)| *deadline > Instant::now() && !tx.is_closed());
            self.waiting -= n - r.waiters.len();
            if r.waiters.is_empty() {
                return false;
            }
            if r.index.is_some_and(|idx| idx <= self.applied) || r.term != self.node.raft.term {
                completed.push(id.clone());
            }
            true
        });
        for id in completed {
            let r = self.reads.remove(&id).unwrap();
            let result = if self.node.raft.term == r.term {
                self.record_proof(&r);
                Ok(self.receipt())
            } else {
                Err(busy("obsolete read proof"))
            };
            self.waiting -= r.waiters.len();
            self.counters.barrier_us += r.since.elapsed().as_micros() as u64;
            for (_, tx) in r.waiters {
                let _ = tx.send(result.clone());
            }
        }
        Ok(())
    }
    fn report_failures(&mut self, failed: Vec<(u64, bool)>) {
        for (to, snapshot) in failed {
            if snapshot {
                self.node.report_snapshot(to, SnapshotStatus::Failure);
            }
            self.node.report_unreachable(to);
        }
    }
    async fn checkpoint(&mut self) -> DbResult<Receipt> {
        if self.node.store().base == self.applied {
            return Ok(self.receipt());
        }
        let receipt = self.receipt();
        let Some(data) = self.machine.checkpoint(receipt.position).await? else {
            return Err(busy("raft log still pinned"));
        };
        self.checkpoint_at(receipt.position, data).await
    }
    async fn checkpoint_at(&mut self, at: Position, data: Vec<u8>) -> DbResult<Receipt> {
        if at.group != self.spec.group.uuid
            || at.index > self.applied
            || at.index < self.last_config
            || at.index <= self.node.store().base
            || self.node.store().term(at.index).ok() != Some(at.term)
        {
            return Err(busy("archive base outside applied configuration"));
        }
        let receipt = Receipt {
            position: at,
            result: Vec::new(),
        };
        let mut snap = Snapshot::default();
        let md = snap.mut_metadata();
        md.index = at.index;
        md.term = at.term;
        md.set_conf_state(self.node.raft.prs().conf().to_conf_state());
        snap.set_data(data.into());
        let hs = self.node.raft.hard_state();
        self.node.mut_store().checkpoint(snap, hs).await?;
        // checkpoint_at does not compact across a later change.
        self.configs.clear();
        self.configs
            .insert(at.index, self.node.raft.prs().conf().to_conf_state());
        Ok(receipt)
    }

    fn check_change(&self, cc: &ConfChangeV2) -> DbResult<()> {
        if cc.changes.iter().any(|c| c.node_id == 0) {
            return Err(fault("zero peer id"));
        }
        let mut changer = raft::Changer::new(self.node.raft.prs());
        let (conf, _) = if cc.leave_joint() {
            changer.leave_joint()
        } else if let Some(auto) = cc.enter_joint() {
            changer.enter_joint(auto, &cc.changes)
        } else {
            changer.simple(&cc.changes)
        }
        .map_err(fault)?;
        let expected_voters = self.spec.group.voters.len();
        if conf.to_conf_state().voters.len() != expected_voters {
            return Err(fault(format!(
                "expected {expected_voters} incoming voters"
            )));
        }
        Ok(())
    }

    async fn request(
        &mut self,
        cmd: Action,
        deadline: Instant,
        reply: Reply,
        bytes: OwnedSemaphorePermit,
        max: usize,
    ) -> DbResult<()> {
        if deadline <= Instant::now() || reply.is_closed() {
            let _ = reply.send(Err(busy("expired in queue")));
            return Ok(());
        }
        let is_leader =
            self.node.raft.state == StateRole::Leader && self.applied_term == self.node.raft.term;
        let r = match cmd {
            Action::Campaign => self.node.campaign().map(|_| self.receipt()).map_err(fault),
            Action::Archived(at, data) => {
                self.drain_apply().await?;
                let result = self.checkpoint_at(at, data).await;
                if let Err(DbError::Storage(e)) = &result {
                    return Err(fault(e));
                }
                result
            }
            Action::Checkpoint => {
                self.drain_apply().await?;
                let result = self.checkpoint().await;
                if let Err(DbError::Storage(e)) = &result {
                    return Err(fault(e));
                }
                result
            }
            _ if !is_leader => Err(busy(format!(
                "group {} leader {}",
                self.spec.group.id, self.node.raft.leader_id
            ))),
            Action::ConfigAt(at) => {
                self.drain_apply().await?;
                if at.group != self.spec.group.uuid
                    || at.index == 0
                    || at.index > self.applied
                    || self.node.store().term(at.index).ok() != Some(at.term)
                {
                    Err(busy("checkpoint outside the local committed log"))
                } else if let Some((_, cfg)) = self.configs.range(..=at.index).next_back() {
                    cfg.write_to_bytes()
                        .map(|result| Receipt {
                            position: at,
                            result,
                        })
                        .map_err(fault)
                } else {
                    Err(busy("no matching historical configuration"))
                }
            }
            Action::Capture => {
                self.drain_apply().await?;
                let mut receipt = self.receipt();
                if let Some(prepared) = self.machine.prepare_backup(receipt.position) {
                    match prepared {
                        Ok(Some(encode_fn)) => {
                            // Snapshot is already captured atomically at `receipt.position`;
                            // only serialization & compression run off the Raft loop.
                            tokio::spawn(async move {
                                let res = match tokio::task::spawn_blocking(encode_fn).await {
                                    Ok(Ok(Some(image))) => {
                                        receipt.result = image;
                                        Ok(receipt)
                                    }
                                    Ok(Ok(None)) => Err(busy("group not ready to capture a base")),
                                    Ok(Err(e)) => Err(e),
                                    Err(e) => Err(fault(format!("backup capture task panicked: {e}"))),
                                };
                                let _ = reply.send(res);
                            });
                            return Ok(());
                        }
                        Ok(None) => Err(busy("group not ready to capture a base")),
                        Err(e) => Err(e),
                    }
                } else {
                    // Fallback for state machines without synchronous snapshot split:
                    // complete capture before returning to the Raft loop so entries N+1.. cannot race.
                    match self.machine.backup(receipt.position).await {
                        Ok(Some(image)) => {
                            receipt.result = image;
                            Ok(receipt)
                        }
                        Ok(None) => Err(busy("group not ready to capture a base")),
                        Err(e) => Err(e),
                    }
                }
            }
            Action::Transfer(_, Some(seen)) | Action::Change(_, Some(seen))
                if seen != (self.node.raft.term, self.last_config) =>
            {
                Err(busy("configuration guard expired"))
            }
            Action::Transfer(to, _) => {
                if self
                    .node
                    .raft
                    .prs()
                    .get(to)
                    .is_some_and(|p| p.matched >= self.applied)
                    && self
                        .node
                        .raft
                        .prs()
                        .conf()
                        .to_conf_state()
                        .voters
                        .contains(&to)
                {
                    self.invalidate_lease();
                    self.node.transfer_leader(to);
                    Ok(self.receipt())
                } else {
                    Err(busy("transfer target not ready"))
                }
            }
            Action::Read { local, point } if self.waiting < max => {
                if self.lease_valid() {
                    let committed = self.node.raft.raft_log.committed;
                    if self.applied >= committed {
                        let _ = reply.send(Ok(self.receipt()));
                        return Ok(());
                    }
                    // Wait locally for the already-committed prefix to finish applying (0 RTTs).
                    let token = Uuid::new_v4().as_bytes().to_vec();
                    self.reads.insert(
                        token.clone(),
                        Reader {
                            waiters: vec![(deadline, reply)],
                            index: Some(committed),
                            term: self.node.raft.term,
                            since: Instant::now(),
                            timing: None,
                        },
                    );
                    self.waiting += 1;
                    self.counters.read_requests += 1;
                    return Ok(());
                }
                if self.applied < self.dispatched_apply {
                    self.drain_apply().await?;
                }
                let token = if let Some(token) = &self.read_batch {
                    token.clone()
                } else {
                    let token = self.new_reader();
                    if local {
                        self.local_read_index(&token);
                    } else {
                        self.node.read_index(token.clone());
                    }
                    self.read_batch = Some(token.clone());
                    token
                };
                self.add_reader(&token, deadline, reply, point);
                return Ok(());
            }
            Action::Read { .. } => Err(busy("too many pending raft reads")),
            _ if self.pending.len() >= max => Err(busy("too many pending raft proposals")),
            Action::Change(..) if self.node.raft.has_pending_conf() => {
                Err(busy("membership transition pending"))
            }
            Action::Change(ref c, _) if let Err(e) = self.check_change(c) => Err(e),
            Action::Fence | Action::Propose(_) | Action::Change(..) => {
                if matches!(cmd, Action::Change(..)) {
                    self.invalidate_lease();
                }
                let index = self.node.raft.raft_log.last_index() + 1;
                let token = Uuid::new_v4().as_bytes().to_vec();
                let r = match cmd {
                    Action::Fence => self.node.propose(token.clone(), Vec::new()),
                    Action::Propose(data) => self.node.propose(token.clone(), data),
                    Action::Change(cc, _) => self.node.propose_conf_change(token.clone(), cc),
                    _ => unreachable!(),
                };
                if r.is_ok() && self.node.raft.raft_log.last_index() == index {
                    self.counters.proposals += 1;
                    self.counters.proposal_bytes += bytes.num_permits() as u64;
                    self.counters.peak_pending = self
                        .counters
                        .peak_pending
                        .max(self.pending.len() as u64 + 1);
                    self.pending.insert(
                        index,
                        Proposal {
                            sent: Instant::now(),
                            token,
                            reply,
                            _bytes: bytes,
                        },
                    );
                    return Ok(());
                }
                Err(busy("raft proposal rejected"))
            }
        };
        let _ = reply.send(r);
        Ok(())
    }
    async fn run(&mut self, rx: mpsc::Receiver<Event>, settings: Settings) -> DbResult<()> {
        let mut inbox = Inbox::new(rx, settings);
        let mut tick = tokio::time::interval_at(inbox.next_tick, settings.tick);
        tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        'driver: loop {
            if self.try_drain_apply()? {
                self.finish_reads()?;
                self.publish();
            }
            let mut event = if let Some(first) = inbox.buffer.pop_front() {
                Some(first)
            } else {
                tokio::select! {
                    biased;
                    done = self.apply_done_rx.recv(), if self.applied < self.dispatched_apply => {
                        match done {
                            Some(d) => {
                                self.apply_done(d)?;
                                self.try_drain_apply()?;
                                self.finish_reads()?;
                                self.publish();
                                continue 'driver;
                            }
                            None => return Err(fault("apply worker exited unexpectedly")),
                        }
                    }
                    scheduled = tick.tick() => {
                        inbox.after_tick(scheduled, Instant::now());
                        if self.spec.group.id == simpledb_common::native::META {
                            tracing::debug!(target: "simpledb::scheduling", "native-meta-late-us {}", scheduled.elapsed().as_micros());
                        }
                        self.node.mut_store().evict_stale_snapshot();
                        self.node.tick();
                        self.handoff_if_removed_leader();
                        if !self.can_hold_lease() {
                            self.invalidate_lease();
                            if let Some(ep) = self.endpoint.upgrade() {
                                ep.serving.store(false, Ordering::Release);
                                ep.term.store(self.node.raft.term, Ordering::Release);
                            }
                        } else {
                            self.maybe_refresh_lease();
                        }
                        None
                    },
                    next=inbox.rx.recv()=>match next{Some(e)=>Some(e),None=>break}
                }
            };
            // Another group on the same journal may have lost its disk
            // even while this idle group had no Ready of its own.
            self.node.store().journal.healthy()?;
            // Seal a read cohort before issuing its ReadIndex. An RPC arriving
            // after the proof starts must not consume the earlier proof.
            let merge = match &event {
                Some(Event::Request {
                    cmd: Action::Read { .. },
                    ..
                }) if settings.batch_reads => Some(true),
                Some(Event::Request {
                    cmd: Action::Propose(_),
                    ..
                }) if settings.batch_proposals => Some(false),
                _ => None,
            };
            if let Some(read) = merge {
                let mut cohort = vec![event.take().unwrap()];
                while cohort.len() < 64 {
                    match inbox.try_next() {
                        Some(e)
                            if matches!(
                                e,
                                Event::Request {
                                    cmd: Action::Read { .. },
                                    ..
                                }
                            ) && read =>
                        {
                            cohort.push(e)
                        }
                        Some(e)
                            if matches!(
                                e,
                                Event::Request {
                                    cmd: Action::Propose(_),
                                    ..
                                }
                            ) && !read =>
                        {
                            cohort.push(e)
                        }
                        Some(e) => {
                            inbox.buffer.push_front(e);
                            break;
                        }
                        None => break,
                    }
                }
                // Any reader waiting on a follower requires the original
                // commit hint, even if a local reader arrived first.
                let full = read
                    && cohort.iter().any(|e| {
                        matches!(
                            e,
                            Event::Request {
                                cmd: Action::Read { local: false, .. },
                                ..
                            }
                        )
                    });
                for e in cohort {
                    if let Event::Request {
                        cmd,
                        deadline,
                        reply,
                        bytes,
                    } = e
                    {
                        self.counters.queue_us += settings
                            .deadline
                            .saturating_sub(deadline.saturating_duration_since(Instant::now()))
                            .as_micros() as u64;
                        let mut cmd = cmd;
                        if full && let Action::Read { local, .. } = &mut cmd {
                            *local = false;
                        }
                        self.request(cmd, deadline, reply, bytes, settings.queue)
                            .await?
                    }
                }
            }
            let mut check_next = settings.merge_ready;
            let mut drained_recv = 0usize;
            while let Some(e) = event.take() {
                match e {
                    Event::Proposals {
                        entries: batch,
                        guard,
                        admitted,
                        deadline,
                        slots,
                    } => {
                        drop(slots);
                        let queued = settings
                            .deadline
                            .saturating_sub(deadline.saturating_duration_since(Instant::now()))
                            .as_micros() as u64;
                        self.counters.queue_us += queued * batch.len() as u64;
                        let width = batch.len() as u64;
                        if let Some(g) = guard
                            && g.require_applied
                            && self.applied < self.dispatched_apply
                            && self.dispatched_apply == g.tail
                        {
                            self.drain_apply().await?;
                        }
                        let stale = guard.is_some_and(|g| !g.allows(self));
                        let mut rejected = stale
                            || self.pending.len().saturating_add(batch.len()) > settings.queue;
                        for (command, reply, bytes) in batch {
                            if rejected {
                                let _ = reply.send(Err(busy("raft wave not admitted")));
                                continue;
                            }
                            let before = self.pending.len();
                            self.request(
                                Action::Propose(command),
                                deadline,
                                reply,
                                bytes,
                                settings.queue,
                            )
                            .await?;
                            rejected = self.pending.len() == before;
                        }
                        if let Some(tx) = admitted {
                            let answer = if stale {
                                Admission::Stale
                            } else if rejected {
                                Admission::Uncertain
                            } else {
                                Admission::Accepted(WaveGuard {
                                    group: self.spec.group.id,
                                    peer: self.spec.peer,
                                    config: self.last_config,
                                    term: self.node.raft.term,
                                    tail: self.node.raft.raft_log.last_index(),
                                    require_applied: false,
                                })
                            };
                            let _ = tx.send(answer);
                        }
                        // A successor may have queued while the previous append
                        // was syncing, just ahead of its quorum response. Let
                        // RawNode emit one Ready for both, in arrival order.
                        if check_next
                            && !rejected
                            && let Some(g) = guard
                            && !g.require_applied
                            && g.tail.checked_add(width)
                                == Some(self.node.raft.raft_log.last_index())
                            && let Some(next) = inbox.try_next()
                        {
                            if self.predecessor_ack(g, &next) {
                                self.counters.adjacent_pairs += 1;
                                event = Some(next);
                                check_next = false;
                            } else {
                                inbox.buffer.push_front(next);
                            }
                        }
                    }
                    Event::Received(msg, _bytes, arrival) => {
                        if !valid_append_entries(&msg) {
                            tracing::warn!(
                                group = self.spec.group.id,
                                peer = self.spec.peer,
                                from = msg.from,
                                index = msg.index,
                                entries = msg.entries.len(),
                                "dropped malformed non-contiguous MsgAppend"
                            );
                            continue;
                        }
                        let adjacent = check_next.then(|| self.adjacent_start(&msg)).flatten();
                        if let Some(at) = arrival {
                            self.record_arrival(&msg, at);
                        }
                        let ack = matches!(
                            msg.get_msg_type(),
                            MessageType::MsgAppendResponse | MessageType::MsgHeartbeatResponse
                        ) && msg.term == self.node.raft.term
                            && self.node.raft.state == StateRole::Leader;
                        let from = msg.from;
                        let term = msg.term;
                        if let Err(e) = self.node.step(msg) {
                            tracing::debug!(%e,"dropped raft message");
                        } else {
                            // Immediately revoke any active leader lease & serving flag on step-down
                            // or term bump strictly BEFORE `ready()` persists or dispatches replies.
                            if !self.can_hold_lease() {
                                self.invalidate_lease();
                                if let Some(ep) = self.endpoint.upgrade() {
                                    ep.serving.store(false, Ordering::Release);
                                    ep.term.store(self.node.raft.term, Ordering::Release);
                                }
                            }
                            if ack && self.node.raft.prs().get(from).is_some() {
                                self.last_ack.insert(from, (term, Instant::now()));
                            }
                            let advanced = matches!(&adjacent, Some(adjacent::First::Leader { committed, .. })
                                if self.node.raft.raft_log.committed > *committed);
                            if let Some(first) = adjacent
                                && !self.has_empty_append_in_msgs()
                                && let Some(next) = inbox.try_next()
                            {
                                if self.adjacent_end(first, &next) {
                                    self.counters.adjacent_pairs += 1;
                                    event = Some(next);
                                    check_next = false;
                                } else {
                                    inbox.buffer.push_front(next);
                                }
                            }
                            // Coalesce bursts of already-queued peer Raft messages into a single
                            // `ready()` + `fsync` cycle. Never coalesce across an already-queued
                            // empty `MsgAppend` because raft-0.7.0 `try_batching` /
                            // `is_continuous_ents` returns `true` for empty `msg.entries`, which
                            // would merge re-probed entries with `ents[0].index != msg.index + 1`
                            // onto the stale empty `MsgAppend`.
                            if event.is_none()
                                && !advanced
                                && !self.has_empty_append_in_msgs()
                                && drained_recv < 16
                                && let Some(next) = inbox.try_next()
                            {
                                if matches!(next, Event::Received(..)) {
                                    drained_recv += 1;
                                    event = Some(next);
                                } else {
                                    inbox.buffer.push_front(next);
                                }
                            }
                        }
                    }
                    Event::Feedback(to, snap, ok) => {
                        if snap {
                            self.node.report_snapshot(
                                to,
                                if ok {
                                    SnapshotStatus::Finish
                                } else {
                                    SnapshotStatus::Failure
                                },
                            );
                        }
                        if !ok {
                            self.node.report_unreachable(to);
                        }
                    }
                    Event::Request {
                        cmd,
                        deadline,
                        reply,
                        bytes,
                    } => {
                        self.counters.queue_us += settings
                            .deadline
                            .saturating_sub(deadline.saturating_duration_since(Instant::now()))
                            .as_micros() as u64;
                        self.request(cmd, deadline, reply, bytes, settings.queue)
                            .await?
                    }
                    Event::Shutdown(tx) => {
                        let _ = tx.send(());
                        break 'driver;
                    }
                }
            }
            self.read_batch = None;
            self.ready().await?;
            self.publish();
        }
        Ok(())
    }
}
