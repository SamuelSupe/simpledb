use crate::{disk::Disk, fault, *};
use protobuf::Message as _;
use raft::{
    RawNode, SnapshotStatus, StateRole, Storage,
    eraftpb::{ConfChange, Entry, EntryType, MessageType, Snapshot},
};
use std::{
    collections::HashMap,
    sync::{Arc, Weak},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch};
use tokio::time::{Instant, MissedTickBehavior};
use uuid::Uuid;

type Reply = oneshot::Sender<DbResult<Receipt>>;
enum Action {
    Propose(Vec<u8>),
    Change(ConfChangeV2),
    Read,
    Transfer(u64),
    Checkpoint,
    Archived(Position, Vec<u8>),
    Capture,
    Campaign,
}
enum Event {
    Request {
        cmd: Action,
        deadline: Instant,
        reply: Reply,
        bytes: OwnedSemaphorePermit,
    },
    Received(Message, OwnedSemaphorePermit),
    Feedback(u64, bool, bool),
    Shutdown(oneshot::Sender<()>),
}

struct Endpoint {
    journal: Weak<Journal>,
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
    token: Vec<u8>,
    reply: Reply,
    _bytes: OwnedSemaphorePermit,
}
struct Reader {
    deadline: Instant,
    index: Option<u64>,
    term: u64,
    reply: Reply,
}

struct Driver {
    node: RawNode<Disk>,
    spec: Replica,
    machine: Arc<dyn StateMachine>,
    outbound: mpsc::Sender<Outbound>,
    endpoint: Weak<Endpoint>,
    view: watch::Sender<Status>,
    pending: BTreeMap<u64, Proposal>,
    reads: HashMap<Vec<u8>, Reader>,
    applied: u64,
    applied_term: u64,
    last_config: u64,
}

fn busy(reason: impl Into<String>) -> DbError {
    DbError::ServerBusy(reason.into())
}
fn unknown() -> DbError {
    DbError::CommitOutcomeUnknown(
        "raft proposal must be resolved by original request identity".into(),
    )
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
            let snapshot = disk.snapshot(applied, spec.peer).map_err(fault)?;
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
        let config = raft::Config {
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
            batch_append: true,
            ..Default::default()
        };
        let logger = slog::Logger::root(slog::Discard, slog::o!());
        let node = RawNode::new(&config, disk, &logger).map_err(fault)?;
        let (tx, rx) = mpsc::channel(settings.queue);
        let (view, status) = watch::channel(Status::default());
        let (done, stopped) = watch::channel(false);
        // A retained routing or monitoring handle must not keep the old
        // engine's exclusive file lock after shutdown has acknowledged.
        let journal = Arc::new(node.store().journal.clone());
        let inner = Arc::new(Endpoint {
            journal: Arc::downgrade(&journal),
            tx,
            budget: Arc::new(Semaphore::new(settings.max_bytes)),
            status,
            settings,
            stopped,
            inbound: Arc::new(Semaphore::new(64 << 20)),
            outbound: Arc::new(Semaphore::new(96 << 20)),
        });
        let mut driver = Driver {
            node,
            spec,
            machine,
            outbound,
            endpoint: Arc::downgrade(&inner),
            view,
            pending: Default::default(),
            reads: Default::default(),
            applied,
            applied_term,
            last_config: applied,
        };
        driver.ready().await?;
        driver.publish();
        tokio::spawn(async move {
            if let Err(e) = driver.run(rx, settings).await {
                tracing::error!(group=driver.spec.group.id,peer=driver.spec.peer, error=%e,"isolating failed Raft replica");
                driver.view.send_modify(|s| {
                    s.fault = Some(e.to_string());
                    s.leader = 0;
                });
            }
            driver.cancel();
            drop(driver);
            drop(journal);
            let _ = done.send(true);
        });
        Ok(Self(inner))
    }

    pub fn status(&self) -> Status {
        let mut s = self.0.status.borrow().clone();
        if self.0.tx.is_closed() && s.fault.is_none() {
            s.leader = 0;
            s.fault = Some("stopped".into());
        }
        s
    }
    pub fn receive(&self, m: Message) -> DbResult<()> {
        if m.to != self.0.status.borrow().peer || m.from == 0 || m.from == m.to {
            return Err(fault("invalid Raft message identity"));
        }
        let bytes = self
            .0
            .inbound
            .clone()
            .try_acquire_many_owned(m.compute_size())
            .map_err(|_| busy("raft inbound bytes exhausted"))?;
        self.0
            .tx
            .try_send(Event::Received(m, bytes))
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
    async fn call(&self, cmd: Action) -> DbResult<Receipt> {
        let size = match &cmd {
            Action::Archived(_, b) => b.len().min(self.0.settings.max_bytes),
            Action::Propose(b) => b.len(),
            Action::Change(c) => c.compute_size().max(1) as usize,
            _ => 1,
        };
        let mutation = matches!(cmd, Action::Propose(_) | Action::Change(_));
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
        match tokio::time::timeout_at(deadline, rx).await {
            Ok(Ok(r)) => r,
            _ if mutation => Err(unknown()),
            _ => Err(busy("raft barrier unavailable")),
        }
    }
    pub async fn propose(&self, command: Vec<u8>) -> DbResult<Receipt> {
        self.call(Action::Propose(command)).await
    }
    pub async fn read_index(&self) -> DbResult<Position> {
        self.call(Action::Read).await.map(|r| r.position)
    }
    pub async fn change(&self, c: ConfChangeV2) -> DbResult<Position> {
        self.call(Action::Change(c)).await.map(|r| r.position)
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
        self.call(Action::Transfer(to)).await.map(|_| ())
    }
    pub async fn campaign(&self) -> DbResult<()> {
        self.call(Action::Campaign).await.map(|_| ())
    }
}

impl Driver {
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
    fn publish(&self) {
        let r = &self.node.raft;
        let mut conf = r.prs().conf().to_conf_state();
        let s = Status {
            group: self.spec.group.id,
            peer: self.spec.peer,
            leader: r.leader_id,
            term: r.term,
            applied: self.applied,
            committed: r.raft_log.committed,
            stable: self.node.store().last_index().unwrap_or_default(),
            snapshot: self.node.store().base,
            voters: conf.take_voters(),
            outgoing: conf.take_voters_outgoing(),
            learners: conf.take_learners(),
            matched: r.prs().iter().map(|(id, p)| (*id, p.matched)).collect(),
            fault: None,
        };
        self.view.send_replace(s);
    }
    fn cancel(&mut self) {
        for (_, p) in std::mem::take(&mut self.pending) {
            let _ = p.reply.send(Err(unknown()));
        }
        for (_, r) in self.reads.drain() {
            let _ = r.reply.send(Err(busy("lost raft leadership")));
        }
    }
    fn dispatch(&mut self, messages: Vec<Message>) {
        for m in messages {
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
                            source: Peer(source),
                            message: m,
                        })
                        .is_ok()
                });
            if !sent {
                if snapshot {
                    self.node.report_snapshot(to, SnapshotStatus::Failure);
                }
                self.node.report_unreachable(to);
            }
        }
    }
    async fn apply(&mut self, e: Entry) -> DbResult<()> {
        if e.index != self.applied + 1 {
            return Err(fault("noncontiguous apply"));
        }
        let at = self.at(e.index, e.term);
        if e.get_entry_type() != EntryType::EntryNormal {
            self.last_config = e.index;
        }
        let result = match e.get_entry_type() {
            EntryType::EntryNormal if !e.data.is_empty() => {
                self.machine.apply(at, e.get_data()).await?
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
        self.applied = e.index;
        self.applied_term = e.term;
        self.node.advance_apply_to(e.index);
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
    async fn ready(&mut self) -> DbResult<()> {
        while self.node.has_ready() {
            let mut rd = self.node.ready();
            if !rd.snapshot().is_empty() {
                let snap = rd.snapshot();
                let md = snap.get_metadata();
                self.machine
                    .stage(self.at(md.index, md.term), snap.get_data())
                    .await?;
            }
            let batch = self.node.store().prepare(&rd)?;
            self.node.store().journal.sync(batch).await?;
            if !rd.snapshot().is_empty() {
                let snap = rd.snapshot();
                let md = snap.get_metadata();
                self.machine
                    .restore(self.at(md.index, md.term), snap.get_data())
                    .await?;
                self.node.mut_store().installed(snap);
                self.last_config = md.index;
                self.applied = md.index;
                self.applied_term = md.term;
            }
            let mut send = rd.take_messages();
            send.extend(rd.take_persisted_messages());
            let mut apply = rd.take_committed_entries();
            for rs in rd.take_read_states() {
                if let Some(r) = self.reads.get_mut(&rs.request_ctx) {
                    r.index = Some(rs.index);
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
            self.dispatch(send);
            for e in apply {
                self.apply(e).await?;
            }
        }
        if self.node.raft.state != StateRole::Leader {
            self.cancel();
        }
        let mut completed = Vec::new();
        self.reads.retain(|id, r| {
            if r.deadline <= Instant::now() || r.reply.is_closed() {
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
                Ok(self.receipt())
            } else {
                Err(busy("obsolete read proof"))
            };
            let _ = r.reply.send(result);
        }
        Ok(())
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
        if conf.to_conf_state().voters.len() != 3 {
            return Err(fault("expected three incoming voters"));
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
                let result = self.checkpoint_at(at, data).await;
                if let Err(DbError::Storage(e)) = &result {
                    return Err(fault(e));
                }
                result
            }
            Action::Checkpoint => {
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
            Action::Capture => {
                let mut receipt = self.receipt();
                match self.machine.backup(receipt.position).await {
                    Ok(Some(image)) => {
                        receipt.result = image;
                        Ok(receipt)
                    }
                    Ok(None) => Err(busy("group not ready to capture a base")),
                    Err(e) => Err(e),
                }
            }
            Action::Transfer(to) => {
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
                    self.node.transfer_leader(to);
                    Ok(self.receipt())
                } else {
                    Err(busy("transfer target not ready"))
                }
            }
            Action::Read if self.reads.len() < max => {
                let token = Uuid::new_v4().as_bytes().to_vec();
                self.node.read_index(token.clone());
                self.reads.insert(
                    token,
                    Reader {
                        deadline,
                        index: None,
                        reply,
                        term: self.node.raft.term,
                    },
                );
                return Ok(());
            }
            Action::Read => Err(busy("too many pending raft reads")),
            _ if self.pending.len() >= max => Err(busy("too many pending raft proposals")),
            Action::Change(_) if self.node.raft.has_pending_conf() => {
                Err(busy("membership transition pending"))
            }
            Action::Change(ref c) if let Err(e) = self.check_change(c) => Err(e),
            Action::Propose(_) | Action::Change(_) => {
                let index = self.node.raft.raft_log.last_index() + 1;
                let token = Uuid::new_v4().as_bytes().to_vec();
                let r = match cmd {
                    Action::Propose(data) => self.node.propose(token.clone(), data),
                    Action::Change(cc) => self.node.propose_conf_change(token.clone(), cc),
                    _ => unreachable!(),
                };
                if r.is_ok() && self.node.raft.raft_log.last_index() == index {
                    self.pending.insert(
                        index,
                        Proposal {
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
    async fn run(&mut self, mut rx: mpsc::Receiver<Event>, settings: Settings) -> DbResult<()> {
        let mut tick = tokio::time::interval_at(Instant::now() + settings.tick, settings.tick);
        tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            let event = tokio::select! {
                _=tick.tick()=>{self.node.tick();None},
                next=rx.recv()=>match next{Some(e)=>Some(e),None=>break}
            };
            if let Some(e) = event {
                match e {
                    Event::Received(msg, _bytes) => {
                        if let Err(e) = self.node.step(msg) {
                            tracing::debug!(%e,"dropped raft message");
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
                        self.request(cmd, deadline, reply, bytes, settings.queue)
                            .await?
                    }
                    Event::Shutdown(tx) => {
                        let _ = tx.send(());
                        break;
                    }
                }
            }
            self.ready().await?;
            self.publish();
        }
        Ok(())
    }
}
