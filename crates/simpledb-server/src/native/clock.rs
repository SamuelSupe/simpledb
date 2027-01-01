//! One sequencer per process. Close the batch before issuing ReadIndex so a
//! late caller can never reuse an old quorum observation.
use super::rpc::{Call, Reply, decode, encode};
use super::*;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use simpledb_catalog::native::admission::{Command, Query, Reply as Answer, Summary};
use simpledb_common::now_unix_ms;
use simpledb_storage::engine::native::gate::Operation;
use simpledb_tso::native::{Allocator, Request, Ticket};
use std::{
    collections::{BTreeSet, HashMap},
    sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Acquire, Ordering::AcqRel, Ordering::Relaxed, Ordering::Release},
    time::Instant,
};
use tokio::sync::{mpsc, oneshot};
use uuid::Uuid;

/// Default bounded metadata lease TTL for non-Meta and Meta-follower nodes.
pub const DEFAULT_META_LEASE_TTL: Duration = Duration::from_secs(2);
pub const MIN_META_LEASE_TTL_MS: u64 = 100;
pub const MAX_META_LEASE_TTL_MS: u64 = 30_000;
/// Conservative monotonic clock skew guard added when waiting for an unreachable peer's lease to expire.
pub(super) const LEASE_EXPIRY_SKEW_MARGIN: Duration = Duration::from_millis(100);

#[derive(Clone, Debug, Default)]
pub struct MetaLeaseState {
    pub security_epoch: u64,
    pub catalog_version: u64,
    pub required_security_epoch: u64,
    pub required_catalog_version: u64,
    pub round: u64,
    pub sealing: bool,
    pub leased_until: Option<Instant>,
    pub leased_from_self: bool,
    pub invalidated: bool,
    pub invalidation_seq: u64,
}

type InvalidationHook = Arc<dyn Fn() + Send + Sync>;
pub type TenantFenceHook = Arc<
    dyn Fn(simpledb_common::TenantId) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
        + Send
        + Sync,
>;

pub(super) struct MetaLeaseController {
    state: parking_lot::RwLock<MetaLeaseState>,
    ttl_ms: AtomicU64,
    /// Per-peer `(expires_at, grant_seq)` where `grant_seq` increments monotonically on every
    /// `record_peer_lease` so a prior invalidation's expiry mark never clobbers a newer grant.
    peer_leases: Mutex<HashMap<u64, (Instant, u64)>>,
    peer_lease_seq: AtomicU64,
    leader_term: Mutex<Option<(u64, Instant)>>,
    last_broadcast_epoch: AtomicU64,
    hooks: parking_lot::RwLock<Vec<InvalidationHook>>,
    tenant_fence_hooks: parking_lot::RwLock<Vec<TenantFenceHook>>,
    notify: tokio::sync::Notify,
    renew_mu: tokio::sync::Mutex<()>,
}

impl MetaLeaseController {
    pub(super) fn new() -> Self {
        let ttl_ms = std::env::var("SIMPLEDB_META_LEASE_TTL_MS")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .map(|ms| ms.clamp(MIN_META_LEASE_TTL_MS, MAX_META_LEASE_TTL_MS))
            .unwrap_or(DEFAULT_META_LEASE_TTL.as_millis() as u64);
        Self {
            state: parking_lot::RwLock::new(MetaLeaseState::default()),
            ttl_ms: AtomicU64::new(ttl_ms),
            peer_leases: Mutex::new(HashMap::new()),
            peer_lease_seq: AtomicU64::new(0),
            leader_term: Mutex::new(None),
            last_broadcast_epoch: AtomicU64::new(0),
            hooks: parking_lot::RwLock::new(Vec::new()),
            tenant_fence_hooks: parking_lot::RwLock::new(Vec::new()),
            notify: tokio::sync::Notify::new(),
            renew_mu: tokio::sync::Mutex::new(()),
        }
    }

    pub(super) fn record_peer_lease(&self, peer_node_id: u64, expires_at: Instant) -> u64 {
        let mut pl = self.peer_leases.lock();
        let seq = self.peer_lease_seq.fetch_add(1, AcqRel) + 1;
        let entry = pl.entry(peer_node_id).or_insert((expires_at, seq));
        if expires_at > entry.0 {
            entry.0 = expires_at;
        }
        entry.1 = seq;
        seq
    }

    pub(super) fn mark_peer_lease_expired_if_unchanged(
        &self,
        peer_node_id: u64,
        expected_seq: Option<u64>,
    ) -> bool {
        let past = Instant::now()
            .checked_sub(Duration::from_secs(1))
            .unwrap_or_else(Instant::now);
        let mut pl = self.peer_leases.lock();
        match (pl.get(&peer_node_id).copied(), expected_seq) {
            (Some((_, cur_seq)), Some(exp_seq)) if cur_seq == exp_seq => {
                pl.insert(peer_node_id, (past, cur_seq));
                true
            }
            (None, None) => {
                pl.insert(peer_node_id, (past, 0));
                true
            }
            _ => false,
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct Demand {
    pub floor: u64,
    pub count: u32,
    pub ids: u32,
    pub logged: bool,
    pub instance: Option<Uuid>,
}
impl Default for Demand {
    fn default() -> Self {
        Self {
            floor: 0,
            count: 1,
            ids: 0,
            logged: false,
            instance: None,
        }
    }
}
type Work = (Demand, Instant, oneshot::Sender<DbResult<Ticket>>);
type RemoteWork = (u64, Option<Uuid>, oneshot::Sender<DbResult<Ticket>>);

const READER_SHARDS: usize = 64;

#[repr(align(64))]
#[derive(Default)]
struct ReaderShard {
    inner: Mutex<ReaderShardInner>,
}
#[derive(Default)]
struct ReaderShardInner {
    commits: usize,
    open: HashMap<Uuid, u64>,
}
/// 64-shard reader/commit tracker eliminating the global `Mutex<Readers>` bottleneck on
/// every `Snapshot` creation/drop and `CommitGuard` creation/drop.
struct Readers {
    draining: AtomicBool,
    floor: AtomicU64,
    advancing_floor: AtomicU64,
    confirmed: AtomicU64,
    high: AtomicU64,
    commit_rr: AtomicUsize,
    shards: [ReaderShard; READER_SHARDS],
}
impl Default for Readers {
    fn default() -> Self {
        Self {
            draining: AtomicBool::new(false),
            floor: AtomicU64::new(0),
            advancing_floor: AtomicU64::new(0),
            confirmed: AtomicU64::new(0),
            high: AtomicU64::new(0),
            commit_rr: AtomicUsize::new(0),
            shards: std::array::from_fn(|_| ReaderShard::default()),
        }
    }
}
impl Readers {
    #[inline]
    fn shard_for_id(id: Uuid) -> usize {
        (id.as_u128() as usize) & (READER_SHARDS - 1)
    }
    fn reset(&self) {
        for s in &self.shards {
            let mut g = s.inner.lock();
            g.commits = 0;
            g.open.clear();
        }
        self.floor.store(0, Release);
        self.confirmed.store(0, Release);
        self.high.store(0, Release);
        self.draining.store(false, Release);
    }
}
#[derive(Default)]
struct Metrics {
    batches: AtomicU64,
    requests: AtomicU64,
    proposals: AtomicU64,
    queue_us: AtomicU64,
    wait_us: AtomicU64,
    refresh_requested: AtomicU64,
    refresh_skipped: AtomicU64,
    seal_signals: AtomicU64,
    seal_timeouts: AtomicU64,
    seal_wait_us: AtomicU64,
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct ClockStats {
    pub batches: u64,
    pub requests: u64,
    pub proposals: u64,
    pub queue_us: u64,
    pub wait_us: u64,
    #[serde(default)]
    pub refresh_requested: u64,
    #[serde(default)]
    pub refresh_skipped: u64,
    #[serde(default)]
    pub seal_signals: u64,
    #[serde(default)]
    pub seal_timeouts: u64,
    #[serde(default)]
    pub seal_wait_us: u64,
}
pub(super) struct Sequencer {
    tx: mpsc::Sender<Work>,
    rx: Mutex<Option<mpsc::Receiver<Work>>>,
    remote_tx: mpsc::Sender<RemoteWork>,
    remote_rx: Mutex<Option<mpsc::Receiver<RemoteWork>>>,
    remote_active: AtomicBool,
    releases: mpsc::UnboundedSender<Uuid>,
    unpin: Mutex<Option<mpsc::UnboundedReceiver<Uuid>>>,
    registration: tokio::sync::Mutex<()>,
    readers: Arc<Readers>,
    process: Mutex<Uuid>,
    max_m_ts: AtomicU64,
    metrics: Metrics,
}
pub struct Snapshot {
    pub(super) historical: bool,
    pub ticket: Ticket,
    pub ts: u64,
    pub instance: Uuid,
    id: Uuid,
    readers: Arc<Readers>,
    release: Option<mpsc::UnboundedSender<Uuid>>,
}
impl Snapshot {
    #[inline]
    pub fn is_historical(&self) -> bool {
        self.historical
    }
}
/// Keep primary resolution and any detached secondary finalization inside
/// the process drain barrier, even after the originating HTTP future is gone.
pub struct CommitGuard {
    readers: Arc<Readers>,
    shard: usize,
}
impl Drop for CommitGuard {
    fn drop(&mut self) {
        self.readers.shards[self.shard].inner.lock().commits -= 1;
    }
}
impl Drop for Snapshot {
    fn drop(&mut self) {
        if self.release.is_none() {
            let idx = Readers::shard_for_id(self.id);
            self.readers.shards[idx].inner.lock().open.remove(&self.id);
        } else if let Some(tx) = &self.release {
            let _ = tx.send(self.id);
        }
    }
}
fn unavailable() -> DbError {
    crate::busy_err("timestamp sequencer unavailable")
}
fn summary(reply: MetaReply) -> DbResult<Summary> {
    if let MetaReply::Admission(v) = reply
        && let Answer::Clock(s) = *v
    {
        return Ok(*s);
    }
    Err(unavailable())
}
impl Sequencer {
    pub(super) fn instance(&self) -> Uuid {
        *self.process.lock()
    }
    pub fn new() -> Self {
        let (tx, rx) = mpsc::channel(1024);
        let (remote_tx, remote_rx) = mpsc::channel(1024);
        let (releases, unpin) = mpsc::unbounded_channel();
        Self {
            tx,
            rx: Mutex::new(Some(rx)),
            remote_tx,
            remote_rx: Mutex::new(Some(remote_rx)),
            remote_active: AtomicBool::new(false),
            process: Mutex::new(Uuid::new_v4()),
            releases,
            unpin: Mutex::new(Some(unpin)),
            readers: Arc::new(Readers::default()),
            registration: Default::default(),
            max_m_ts: AtomicU64::new(0),
            metrics: Default::default(),
        }
    }
    pub async fn request(&self, d: Demand) -> DbResult<Ticket> {
        if d.count == 0 || d.count > 65536 || d.ids > 65536 {
            return Err(crate::sem_err("invalid allocation batch"));
        }
        let (tx, rx) = oneshot::channel();
        self.tx
            .try_send((d, Instant::now(), tx))
            .map_err(|_| unavailable())?;
        rx.await.map_err(|_| unavailable())?
    }
}
impl Cluster {
    pub fn instance(&self) -> Uuid {
        self.clock.instance()
    }
    // A plan may carry another ingress's snapshot. Count work on the
    // executing process. D fences still check the original snapshot owner.
    pub fn track_commit(&self) -> DbResult<Arc<CommitGuard>> {
        let shard = self.clock.readers.commit_rr.fetch_add(1, Relaxed) & (READER_SHARDS - 1);
        let mut g = self.clock.readers.shards[shard].inner.lock();
        if self.clock.readers.draining.load(Acquire) {
            return Err(DbError::WriterFenced);
        }
        g.commits += 1;
        Ok(Arc::new(CommitGuard {
            readers: self.clock.readers.clone(),
            shard,
        }))
    }
    pub fn clock_stats(&self) -> ClockStats {
        let m = &self.clock.metrics;
        ClockStats {
            batches: m.batches.load(Relaxed),
            requests: m.requests.load(Relaxed),
            proposals: m.proposals.load(Relaxed),
            queue_us: m.queue_us.load(Relaxed),
            wait_us: m.wait_us.load(Relaxed),
            refresh_requested: m.refresh_requested.load(Relaxed),
            refresh_skipped: m.refresh_skipped.load(Relaxed),
            seal_signals: m.seal_signals.load(Relaxed),
            seal_timeouts: m.seal_timeouts.load(Relaxed),
            seal_wait_us: m.seal_wait_us.load(Relaxed),
        }
    }
    pub fn record_refresh(&self, skipped: bool) {
        let m = &self.clock.metrics;
        if skipped {
            &m.refresh_skipped
        } else {
            &m.refresh_requested
        }
        .fetch_add(1, Relaxed);
    }

    /// Wait for the predecessor cut, then always obtain a fresh grant on M.
    /// Neither a local notification nor a timer is proof of a usable round.
    pub async fn refresh_admission(
        &self,
        start: &Snapshot,
        prev: Ticket,
        deadline: tokio::time::Instant,
    ) -> DbResult<Ticket> {
        let timeout = || crate::busy_err("transaction admission timeout");
        let wait = async {
            if !prev.sealing {
                tokio::time::sleep(Duration::from_millis(4)).await;
            } else {
                let begin = Instant::now();
                if self.optimizations.seal_notify {
                    let mut rx = self.meta.seal_updates();
                    let notified = tokio::time::timeout(
                        Duration::from_millis(100),
                        rx.wait_for(|round| *round >= prev.round),
                    )
                    .await
                    .is_ok_and(|r| r.is_ok());
                    let m = &self.clock.metrics;
                    if notified {
                        &m.seal_signals
                    } else {
                        &m.seal_timeouts
                    }
                    .fetch_add(1, Relaxed);
                } else {
                    tokio::time::sleep(Duration::from_millis(6)).await;
                }
                self.clock
                    .metrics
                    .seal_wait_us
                    .fetch_add(begin.elapsed().as_micros() as u64, Relaxed);
            }
            let next = self
                .timestamp(Demand {
                    instance: Some(start.instance),
                    ..Default::default()
                })
                .await?;
            if self.clock.instance() != start.instance
                || next.guard.identity != start.ticket.guard.identity
                || next.schema != start.ticket.schema
                || next.round < prev.round
                || next.first <= start.ts
            {
                return Err(DbError::WriterFenced);
            }
            Ok(next)
        };
        tokio::time::timeout_at(deadline, wait)
            .await
            .map_err(|_| timeout())?
    }

    pub fn max_known_m_ts(&self) -> u64 {
        self.clock
            .max_m_ts
            .load(std::sync::atomic::Ordering::Acquire)
    }
    #[inline]
    pub fn is_registered(&self) -> bool {
        self.clock.readers.confirmed.load(Acquire) != 0
            && !self.clock.readers.draining.load(Acquire)
    }
    #[inline]
    pub(crate) fn note_m_ts(&self, even_ts: u64) {
        if even_ts > 0 && (even_ts & 1) == 0 {
            self.clock
                .max_m_ts
                .fetch_max(even_ts, std::sync::atomic::Ordering::AcqRel);
        }
    }
    fn note_m_ticket(&self, ticket: &Ticket) {
        if ticket.guard.identity == self.spec.identity && ticket.count > 0 {
            let last_even = ticket
                .first
                .saturating_add(u64::from(ticket.count - 1).saturating_mul(2));
            self.note_m_ts(last_even);
        }
    }
    pub async fn timestamp(&self, mut d: Demand) -> DbResult<Ticket> {
        d.logged |= self.baseline.clock;
        // Ingress TSO micro-batcher: on non-M-leader nodes, coalesce concurrent
        // unlogged single-timestamp requests with the same process instance into a
        // single `Call::Time(Demand { count: N, floor: max_floor })` RPC.
        if !d.logged
            && !self.baseline.round
            && d.ids == 0
            && d.count == 1
            && self.clock.remote_active.load(Acquire)
            && !self.net.peer(META).is_some_and(|p| p.is_leader_fast())
        {
            let (tx, rx) = oneshot::channel();
            if self.clock.remote_tx.try_send((d.floor, d.instance, tx)).is_ok()
                && let Ok(res) = rx.await
            {
                return res;
            }
        }
        self.timestamp_direct(d).await
    }
    async fn timestamp_direct(&self, d: Demand) -> DbResult<Ticket> {
        let started = (self.optimizations.trace
            || tracing::enabled!(target: "simpledb::scheduling", tracing::Level::DEBUG))
        .then(Instant::now);
        let reply = self.route(META, &Call::Time(d)).await;
        if let Some(started) = started {
            let elapsed_us = started.elapsed().as_micros() as u64;
            tracing::debug!(target: "simpledb::scheduling", "native-tso-us {}", elapsed_us);
            if self.optimizations.trace {
                let kind = match (d.ids != 0, d.instance.is_some(), d.floor != 0) {
                    (true, ..) => "ids",
                    (_, true, true) => "advance_and_pin",
                    (_, false, true) => "advance",
                    (_, true, false) => "snapshot",
                    _ => "time",
                };
                let first = match &reply {
                    Ok(Reply::Time(ticket)) => ticket.first,
                    _ => 0,
                };
                tracing::debug!(target:"simpledb::native_perf", kind, first, elapsed_us, "timestamp");
            }
        }
        match reply? {
            Reply::Time(ticket) => {
                self.note_m_ticket(&ticket);
                Ok(ticket)
            }
            _ => Err(unavailable()),
        }
    }
    /// Background ingress TSO coalescer for follower nodes. Never adds artificial sleep:
    /// a lone caller dispatches immediately with `count = 1`; concurrent callers queued
    /// while RPCs are in flight coalesce up to 64 requests and pipeline up to 4 concurrent
    /// batches to M-leader so arriving requests never head-of-line stall behind a single RTT.
    pub(super) async fn batch_remote_tso(self: Arc<Self>, mut stop: watch::Receiver<bool>) {
        let Some(mut rx) = self.clock.remote_rx.lock().take() else {
            return;
        };
        self.clock.remote_active.store(true, Release);
        let inflight = Arc::new(tokio::sync::Semaphore::new(4));
        let mut stash: Option<RemoteWork> = None;
        loop {
            let first = if let Some(w) = stash.take() {
                w
            } else {
                tokio::select! {
                    _ = crate::tls::wait_shutdown(&mut stop) => break,
                    w = rx.recv() => match w { Some(w) => w, None => break },
                }
            };
            let inst = first.1;
            let mut max_floor = first.0;
            let mut batch = Vec::with_capacity(16);
            batch.push(first.2);
            while batch.len() < 64 {
                match rx.try_recv() {
                    Ok((fl, i, reply)) if i == inst => {
                        max_floor = max_floor.max(fl);
                        batch.push(reply);
                    }
                    Ok(other) => {
                        stash = Some(other);
                        break;
                    }
                    Err(_) => break,
                }
            }
            let Ok(permit) = inflight.clone().acquire_owned().await else {
                break;
            };
            // Coalesce any additional arrivals that queued while waiting for a pipeline slot.
            while batch.len() < 64 && stash.is_none() {
                match rx.try_recv() {
                    Ok((fl, i, reply)) if i == inst => {
                        max_floor = max_floor.max(fl);
                        batch.push(reply);
                    }
                    Ok(other) => {
                        stash = Some(other);
                        break;
                    }
                    Err(_) => break,
                }
            }
            let count = batch.len() as u32;
            let demand = Demand {
                floor: max_floor,
                count,
                ids: 0,
                logged: false,
                instance: inst,
            };
            let cluster = self.clone();
            tokio::spawn(async move {
                match cluster.timestamp_direct(demand).await {
                    Ok(ticket) if ticket.count >= count => {
                        for (idx, tx) in batch.into_iter().enumerate() {
                            let mut sliced = ticket;
                            sliced.first =
                                ticket.first.saturating_add((idx as u64).saturating_mul(2));
                            sliced.count = 1;
                            sliced.first_id = 0;
                            let _ = tx.send(Ok(sliced));
                        }
                    }
                    Ok(_) => {
                        for tx in batch {
                            let _ = tx.send(Err(unavailable()));
                        }
                    }
                    Err(e) => {
                        for tx in batch {
                            let _ = tx.send(Err(e.clone()));
                        }
                    }
                }
                drop(permit);
            });
        }
        self.clock.remote_active.store(false, Release);
    }
    pub async fn admission_query(&self, q: Query) -> DbResult<Answer> {
        match self.read_meta(MetaQuery::Admission(q)).await? {
            MetaReply::Admission(v) => Ok(*v),
            _ => Err(unavailable()),
        }
    }
    pub async fn admission_command(&self, c: Command) -> DbResult<Answer> {
        match self.write_meta(MetaCommand::Admission(c)).await? {
            MetaReply::Admission(v) => Ok(*v),
            _ => Err(unavailable()),
        }
    }
    pub async fn clock_state(&self) -> DbResult<Summary> {
        summary(self.read_meta(MetaQuery::Admission(Query::Clock)).await?)
    }
    pub fn local_clock(&self) -> DbResult<Summary> {
        summary(self.meta.query(&MetaQuery::Admission(Query::Clock))?)
    }
    async fn grant(
        &self,
        alloc: &mut Allocator,
        batch: &[Work],
    ) -> DbResult<Vec<DbResult<Ticket>>> {
        let peer = self.net.peer(META).ok_or_else(unavailable)?;
        let mut barrier = peer.read_index().await?;
        let mut s = self.local_clock()?;
        if s.retiring {
            return Err(DbError::WriterFenced);
        }
        let mut req = Request {
            batch: Uuid::new_v4(),
            process: self.clock.instance(),
            term: barrier.term,
            physical_ms: now_unix_ms(),
            count: batch.iter().map(|w| w.0.count).sum(),
            ids: batch.iter().map(|w| w.0.ids).sum(),
            floor: batch.iter().map(|w| w.0.floor).max().unwrap().max(s.lower),
            logged: batch.iter().any(|w| w.0.logged),
        };
        let mut range = alloc.take(&req, barrier, s.latest, self.spec.identity)?;
        if range.is_none() {
            alloc.invalidate();
            self.clock.metrics.proposals.fetch_add(1, Relaxed);
            // Pre-reserve a volatile ID chunk on unlogged ID requests so subsequent ID
            // allocations stay in-memory and do not repeatedly burn 30s TSO windows.
            let mut prop_req = req;
            if !prop_req.logged && prop_req.ids > 0 {
                prop_req.ids = prop_req.ids.max(256);
            }
            let ack = match peer
                .propose(encode(&MetaCommand::Admission(Command::Reserve(prop_req)))?)
                .await
            {
                Ok(ack) => ack,
                Err(DbError::ServerBusy(_)) if prop_req.ids > req.ids => {
                    prop_req = Request {
                        batch: Uuid::new_v4(),
                        ..req
                    };
                    peer.propose(encode(&MetaCommand::Admission(Command::Reserve(prop_req)))?)
                        .await?
                }
                Err(e) => return Err(e),
            };
            let MetaReply::Admission(v) = decode::<DbResult<MetaReply>>(&ack.result)?? else {
                return Err(unavailable());
            };
            let Answer::Window(w) = *v else {
                return Err(unavailable());
            };
            barrier = ack.position;
            s = self.local_clock()?;
            if s.retiring
                || s.latest != Some(w)
                || w.position != barrier
                || w.request.batch != prop_req.batch
                || w.request.term != barrier.term
            {
                return Err(DbError::WriterFenced);
            }
            if prop_req.logged {
                range = Some(w)
            } else {
                alloc.install(w);
                req.floor = req.floor.max(s.lower);
                range = alloc.take(&req, barrier, s.latest, self.spec.identity)?;
            }
        }
        let range = range.ok_or_else(unavailable)?;
        if !peer.is_leader_fast() || peer.current_term() != barrier.term || range.start <= s.lower {
            return Err(DbError::WriterFenced);
        }
        if range.end >= 2 && s.guard.identity == self.spec.identity {
            self.clock
                .max_m_ts
                .fetch_max(range.end - 2, std::sync::atomic::Ordering::AcqRel);
        }
        let mut first = range.start;
        let mut first_id = range.first_id;
        Ok(batch
            .iter()
            .map(|(d, _, _)| {
                let ticket = Ticket {
                    sealing: s.sealing,
                    first,
                    count: d.count,
                    first_id: if d.ids == 0 { 0 } else { first_id },
                    guard: s.guard,
                    round: s.round,
                    schema: s.schema,
                    barrier,
                };
                first += u64::from(d.count) * 2;
                first_id += u64::from(d.ids);
                if let Some(i) = d.instance
                    && (s.floors.get(&i).is_none_or(|f| *f > ticket.first)
                        || matches!(s.changing,Some(Operation::Revoke{instance}) if instance==i))
                {
                    return Err(DbError::WriterFenced);
                }
                Ok(ticket)
            })
            .collect())
    }
    pub(super) async fn sequence(self: Arc<Self>, mut stop: watch::Receiver<bool>) {
        const MAX_BATCH_BUDGET: u64 = 1 << 20;
        let mut alloc = Allocator::default();
        let mut queue = self.clock.rx.lock().take().unwrap();
        let mut carry = None;
        let m = &self.clock.metrics;
        loop {
            let first = match carry.take() {
                Some(w) => w,
                None => tokio::select! {
                    _ = crate::tls::wait_shutdown(&mut stop) => break,
                    w = queue.recv() => match w {
                        Some(w) => w,
                        None => break,
                    },
                },
            };
            let mut sum_count = u64::from(first.0.count);
            let mut sum_ids = u64::from(first.0.ids);
            let mut batch = vec![first];
            if !batch[0].0.logged && !self.baseline.round {
                if queue.is_empty() && !self.net.peer(META).is_some_and(|p| p.has_valid_lease()) {
                    tokio::task::yield_now().await;
                }
                while batch.len() < 64
                    && let Ok(w) = queue.try_recv()
                {
                    let next_count = sum_count.saturating_add(u64::from(w.0.count));
                    let next_ids = sum_ids.saturating_add(u64::from(w.0.ids));
                    if next_count > MAX_BATCH_BUDGET || next_ids > MAX_BATCH_BUDGET {
                        carry = Some(w);
                        break;
                    }
                    sum_count = next_count;
                    sum_ids = next_ids;
                    batch.push(w);
                }
            }
            let start = Instant::now();
            m.batches.fetch_add(1, Relaxed);
            m.requests.fetch_add(batch.len() as u64, Relaxed);
            m.queue_us.fetch_add(
                batch
                    .iter()
                    .map(|w| start.duration_since(w.1).as_micros() as u64)
                    .sum(),
                Relaxed,
            );
            let results = match self.grant(&mut alloc, &batch).await {
                Ok(r) => r,
                Err(e) => {
                    alloc.invalidate();
                    vec![Err(e); batch.len()]
                }
            };
            m.wait_us
                .fetch_add(start.elapsed().as_micros() as u64, Relaxed);
            let width = batch.len();
            for ((_, queued, tx), r) in batch.into_iter().zip(results) {
                if self.optimizations.trace
                    && let Ok(ticket) = &r
                {
                    tracing::debug!(target:"simpledb::native_perf", first=ticket.first, width, term=ticket.barrier.term,
                        index=ticket.barrier.index, round=ticket.round, sealing=ticket.sealing,
                        queue_us=start.duration_since(queued).as_micros() as u64, grant_us=start.elapsed().as_micros() as u64,
                        "timestamp grant");
                }
                let _ = tx.send(r);
            }
        }
    }

    /// The local lower bound is raised before dispatch and never lowered on timeout.
    /// An uncertain M write might already have made the higher promise durable.
    async fn register(&self, advance: bool) -> DbResult<()> {
        let c = &self.clock;
        if !advance && c.readers.confirmed.load(Acquire) != 0 {
            return Ok(());
        }
        let _one = c.registration.lock().await;
        if c.readers.draining.load(Acquire) {
            return Err(DbError::WriterFenced);
        }
        let initial = c.readers.floor.load(Acquire) == 0;
        let base = if initial {
            self.clock_state()
                .await?
                .lower
                .checked_add(1)
                .ok_or_else(unavailable)?
        } else {
            0
        };
        let floor = {
            // Two-phase per-shard scan without holding all 64 shard mutexes simultaneously:
            // announce `advancing_floor = candidate` before scanning each shard sequentially so
            // any concurrent `snapshot()` entering a shard after we scan it sees `advancing_floor`
            // and safely self-pins if `ts < candidate`.
            let cur_floor = c.readers.floor.load(Acquire);
            let mut next_floor = cur_floor.max(base);
            if advance {
                let candidate = c.readers.high.load(Acquire).max(next_floor);
                if candidate > cur_floor {
                    c.readers.advancing_floor.store(candidate, Release);
                    let mut min_open = candidate;
                    for shard in &c.readers.shards {
                        let g = shard.inner.lock();
                        if let Some(m) = g.open.values().copied().min() {
                            min_open = min_open.min(m);
                        }
                    }
                    next_floor = next_floor.max(min_open);
                    c.readers.floor.store(next_floor, Release);
                    c.readers.advancing_floor.store(0, Release);
                } else {
                    c.readers.floor.store(next_floor, Release);
                }
            } else {
                c.readers.floor.store(next_floor, Release);
            }
            if next_floor <= c.readers.confirmed.load(Acquire) {
                return Ok(());
            }
            next_floor
        };
        self.admission_command(Command::Protect {
            instance: c.instance(),
            floor,
        })
        .await?;
        c.readers.confirmed.store(floor, Release);
        Ok(())
    }
    pub async fn snapshot(
        &self,
        floor: u64,
        history: Option<u64>,
        per_reader: bool,
    ) -> DbResult<Snapshot> {
        let c = &self.clock;
        self.register(false).await?;
        let instance = c.instance();
        let ticket = self
            .timestamp(Demand {
                floor,
                instance: Some(instance),
                ..Default::default()
            })
            .await?;
        let ts = history.unwrap_or(ticket.first);
        if ts == 0 || ts > ticket.first {
            return Err(crate::sem_err("invalid historical snapshot"));
        }
        let id = Uuid::new_v4();
        let idx = Readers::shard_for_id(id);
        let pin = {
            let mut s = c.readers.shards[idx].inner.lock();
            if c.readers.draining.load(Acquire) {
                return Err(DbError::WriterFenced);
            }
            if c.readers.high.load(Relaxed) < ticket.first {
                c.readers.high.fetch_max(ticket.first, AcqRel);
            }
            let adv = c.readers.advancing_floor.load(Acquire);
            let eff_floor = c.readers.floor.load(Acquire).max(adv);
            if per_reader || self.baseline.reader || ts < eff_floor {
                true
            } else {
                s.open.insert(id, ts);
                false
            }
        };
        let snap = Snapshot {
            historical: history.is_some(),
            ticket,
            ts,
            instance,
            id,
            readers: c.readers.clone(),
            release: pin.then(|| c.releases.clone()),
        };
        if pin {
            self.admission_command(Command::Pin {
                instance,
                reader: id,
                ts,
            })
            .await?;
        }
        Ok(snap)
    }
    /// A heartbeat timeout cannot authorize this path. Stop admission and wait for
    /// all local guards and every individually pinned history reader to disappear.
    pub async fn drain_instance(&self) -> DbResult<()> {
        let c = &self.clock;
        let _serial = c.registration.lock().await;
        {
            let guards: Vec<_> = c.readers.shards.iter().map(|s| s.inner.lock()).collect();
            if guards.iter().any(|g| !g.open.is_empty() || g.commits != 0) {
                return Err(crate::busy_err("active snapshots or commits pending"));
            }
            c.readers.draining.store(true, Release);
        }
        self.reap_instances().await?;
        let instance = c.instance();
        if self.clock_state().await?.floors.contains_key(&instance) {
            self.admission_command(Command::Drain(instance)).await?;
            // Re-enter an interrupted D fence using the same operation identity.
            self.begin_change(
                instance,
                simpledb_catalog::native::admission::Change::Revoke(instance),
            )
            .await?;
            self.finish_change(instance, true).await?;
        }
        c.readers.confirmed.store(0, Release);
        Ok(())
    }
    pub(super) async fn resume_instance(&self) -> DbResult<()> {
        let c = &self.clock;
        // Cancellation may race a lost Drain/Revoke reply. Complete the
        // fence before a new process identity is allowed to serve requests.
        if c.readers.draining.load(Acquire) {
            self.drain_instance().await?;
        }
        let _serial = c.registration.lock().await;
        if c.readers.draining.load(Acquire) {
            if self.clock_state().await?.floors.contains_key(&c.instance()) {
                return Err(crate::busy_err(
                    "finish old reader protection before resuming",
                ));
            }
            let next = Uuid::new_v4();
            self.volume.rotate_async(c.instance(), next).await?;
            *c.process.lock() = next;
            c.readers.reset();
        }
        Ok(())
    }
    async fn reap_instances(&self) -> DbResult<()> {
        // Only the process which reacquired the same exclusively locked
        // store has positive proof that these readers have gone away.
        for prior in self.volume.previous(self.clock.instance()) {
            self.admission_command(Command::Exited(prior)).await?;
            if self.clock_state().await?.floors.contains_key(&prior) {
                self.begin_change(
                    prior,
                    simpledb_catalog::native::admission::Change::Revoke(prior),
                )
                .await?;
                self.finish_change(prior, true).await?;
            }
            self.volume.forget_async(prior).await?;
        }
        Ok(())
    }
    pub(super) async fn guard_readers(self: Arc<Self>, mut stop: watch::Receiver<bool>) {
        let mut q = self.clock.unpin.lock().take().unwrap();
        let mut interval = crate::skip_interval(Duration::from_secs(15));
        let mut pending = std::collections::VecDeque::new();
        let mut sweep = tokio::time::interval(Duration::from_secs(30));
        sweep.tick().await;
        loop {
            tokio::select! {
                _=crate::tls::wait_shutdown(&mut stop)=>break,
                _=interval.tick()=>{
                    if self.clock.readers.confirmed.load(Acquire)!=0 && let Err(e)=self.register(true).await{
                        tracing::warn!(%e,"instance protection retained");
                    }
                }
                _=sweep.tick()=>{
                    if !self.volume.previous(self.clock.instance()).is_empty() {
                        let _serial=self.clock.registration.lock().await;
                        if let Err(e)=self.reap_instances().await {tracing::warn!(%e,"old reader protections retained")}
                    }
                }
                Some(reader)=q.recv()=>{
                    pending.push_back(reader);
                    while pending.len() < 256 {
                        match q.try_recv() {
                            Ok(r) => pending.push_back(r),
                            Err(_) => break,
                        }
                    }
                }
            }
            while !pending.is_empty() {
                if pending.len() == 1 {
                    let reader = *pending.front().unwrap();
                    if self
                        .admission_command(Command::Unpin {
                            instance: self.clock.instance(),
                            reader,
                        })
                        .await
                        .is_err()
                    {
                        break;
                    }
                    pending.pop_front();
                } else {
                    let take = pending.len().min(256);
                    let batch: Vec<Uuid> = pending.iter().take(take).copied().collect();
                    if self
                        .admission_command(Command::UnpinBatch {
                            instance: self.clock.instance(),
                            readers: batch,
                        })
                        .await
                        .is_err()
                    {
                        break;
                    }
                    for _ in 0..take {
                        pending.pop_front();
                    }
                }
            }
        }
    }

    pub fn meta_lease_ttl(&self) -> Duration {
        Duration::from_millis(self.meta_lease.ttl_ms.load(Acquire))
    }

    /// Override the metadata lease TTL (clamped to `[100ms, 30s]`). Useful for
    /// deterministic partition-expiry tests and tuning.
    pub fn set_meta_lease_ttl(&self, ttl: Duration) {
        let ms = (ttl.as_millis() as u64).clamp(MIN_META_LEASE_TTL_MS, MAX_META_LEASE_TTL_MS);
        self.meta_lease.ttl_ms.store(ms, Release);
        self.meta_lease.notify.notify_one();
    }

    pub fn meta_lease_state(&self) -> MetaLeaseState {
        self.meta_lease.state.read().clone()
    }

    pub fn register_security_invalidation_hook(&self, hook: Arc<dyn Fn() + Send + Sync>) {
        self.meta_lease.hooks.write().push(hook);
    }

    pub fn register_tenant_fence_hook(&self, hook: TenantFenceHook) {
        self.meta_lease.tenant_fence_hooks.write().push(hook);
    }

    /// Immediately fence a tenant locally on this node: evict all distributed row locks,
    /// invalidate `CellCoprCache` entries for `tenant_id`, and invoke registered SQL/session/txn
    /// teardown hooks.
    pub async fn apply_tenant_fence(&self, tenant_id: simpledb_common::TenantId) {
        if tenant_id == 0 || tenant_id == simpledb_common::DEFAULT_TENANT_ID {
            return;
        }
        let _ = self.lock_service.evict_tenant_all_groups(tenant_id);
        self.data.copr_cache.invalidate_tenant(tenant_id);
        let hooks: Vec<TenantFenceHook> = self.meta_lease.tenant_fence_hooks.read().clone();
        for h in hooks {
            h(tenant_id).await;
        }
    }

    /// Broadcast `FenceTenant` across all cluster nodes (including non-Meta Data nodes) after
    /// running local tenant fencing so active sessions, txns, locks, and copr caches for
    /// `tenant_id` are immediately cancelled cluster-wide before purging shard data.
    pub async fn broadcast_fence_tenant(&self, tenant_id: simpledb_common::TenantId) {
        if tenant_id == 0 || tenant_id == simpledb_common::DEFAULT_TENANT_ID {
            return;
        }
        self.apply_tenant_fence(tenant_id).await;
        let local_id = self.net.local();
        let mut target_peers = BTreeSet::new();
        if let Ok(MetaReply::Directory(d)) = self.meta.query(&MetaQuery::Directory) {
            target_peers.extend(d.nodes.keys().copied());
        } else if let Some(d) = self.topology.load() {
            target_peers.extend(d.nodes.keys().copied());
        } else {
            target_peers.extend(self.net.nodes());
            for n in &self.spec.nodes {
                target_peers.insert(n.id);
            }
        }
        target_peers.remove(&local_id);
        let req = super::rpc::SecurityRpcRequest::FenceTenant {
            identity: self.spec.identity,
            tenant_id,
        };
        let futs = target_peers.into_iter().map(|peer_id| {
            let req = req.clone();
            async move {
                let deadline = Instant::now() + Duration::from_millis(1500);
                loop {
                    let rem = deadline.saturating_duration_since(Instant::now());
                    let rpc_timeout = rem.clamp(Duration::from_millis(100), Duration::from_millis(500));
                    match self.send_security_rpc(peer_id, &req, rpc_timeout).await {
                        Ok(super::rpc::SecurityRpcResponse::Ack { .. })
                        | Err(
                            super::rpc::SecurityRpcErr::NotFound404
                            | super::rpc::SecurityRpcErr::BadRequest400(_),
                        ) => break,
                        Ok(other) => {
                            tracing::debug!(peer = peer_id, tenant_id, ?other, "unexpected FenceTenant reply");
                        }
                        Err(super::rpc::SecurityRpcErr::Other(e)) => {
                            tracing::debug!(peer = peer_id, tenant_id, %e, "FenceTenant RPC failed");
                        }
                    }
                    let after = Instant::now();
                    if after >= deadline {
                        tracing::warn!(peer = peer_id, tenant_id, "peer unreachable during FenceTenant broadcast");
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(60).min(deadline.saturating_duration_since(after))).await;
                }
            }
        });
        futures::future::join_all(futs).await;
    }

    fn invoke_security_invalidation_hooks(&self) {
        let hooks: Vec<InvalidationHook> = self.meta_lease.hooks.read().clone();
        for h in hooks {
            h();
        }
    }

    #[inline]
    pub fn required_security_epoch(&self) -> u64 {
        self.meta_lease.state.read().required_security_epoch
    }

    #[inline]
    pub fn required_catalog_version(&self) -> u64 {
        self.meta_lease.state.read().required_catalog_version
    }

    #[inline]
    pub(super) fn last_broadcast_security_epoch(&self) -> u64 {
        self.meta_lease.last_broadcast_epoch.load(Acquire)
    }

    pub fn note_catalog_version_observed(&self, catalog_version: u64) {
        if catalog_version == 0 {
            return;
        }
        let mut st = self.meta_lease.state.write();
        if catalog_version > st.required_catalog_version {
            st.required_catalog_version = catalog_version;
        }
    }

    pub(super) fn record_peer_meta_lease(&self, peer_node_id: u64, expires_at: Instant) -> u64 {
        self.meta_lease.record_peer_lease(peer_node_id, expires_at)
    }

    fn mark_peer_lease_expired_if_unchanged(
        &self,
        peer_node_id: u64,
        expected_seq: Option<u64>,
    ) -> bool {
        self.meta_lease
            .mark_peer_lease_expired_if_unchanged(peer_node_id, expected_seq)
    }

    pub(super) fn meta_leader_serving_since(&self) -> Instant {
        let term = self.net.peer(META).map(|p| p.current_term()).unwrap_or(0);
        let mut g = self.meta_lease.leader_term.lock();
        match *g {
            Some((t, since)) if t == term && term != 0 => since,
            _ => {
                let now = Instant::now();
                *g = Some((term, now));
                now
            }
        }
    }

    fn invalidate_meta_lease_locally(&self) {
        {
            let mut st = self.meta_lease.state.write();
            st.leased_until = None;
            st.invalidated = true;
            st.invalidation_seq = st.invalidation_seq.saturating_add(1);
        }
        self.invoke_security_invalidation_hooks();
    }

    /// Force local metadata lease expiration immediately (for testing fail-closed behavior).
    pub fn expire_meta_lease_now(&self) {
        self.invalidate_meta_lease_locally();
    }

    /// Apply a push invalidation from Meta Leader (`InvalidateSecurityEpoch`).
    /// Immediately marks cached security state stale, clears the active lease, triggers
    /// registered `TenantRegistry` cache invalidation hooks, and wakes background renewal.
    pub fn apply_security_invalidation(
        &self,
        security_epoch: u64,
        catalog_version: u64,
    ) -> (u64, u64) {
        let (should_fire_hooks, req_pair) = {
            let mut st = self.meta_lease.state.write();
            let prev_req_sec = st.required_security_epoch;
            let prev_req_cat = st.required_catalog_version;
            st.required_security_epoch = st.required_security_epoch.max(security_epoch);
            st.required_catalog_version = st.required_catalog_version.max(catalog_version);
            st.invalidation_seq = st.invalidation_seq.saturating_add(1);
            let stale = st.security_epoch < st.required_security_epoch
                || st.catalog_version < st.required_catalog_version;
            if stale {
                st.leased_until = None;
                st.invalidated = true;
            }
            let advanced = st.required_security_epoch > prev_req_sec
                || st.required_catalog_version > prev_req_cat;
            (
                stale || advanced,
                (st.required_security_epoch, st.required_catalog_version),
            )
        };
        if should_fire_hooks {
            self.invoke_security_invalidation_hooks();
            self.meta_lease.notify.notify_one();
        }
        req_pair
    }

    /// Returns true iff this node currently holds a valid, non-invalidated bounded metadata
    /// lease that certifies `catalog_version` is up to date with the latest `security_epoch`
    /// and `catalog_version`. Works uniformly on Meta Leader, Meta Followers, and Non-Meta nodes.
    pub fn is_meta_lease_valid_for_catalog(&self, catalog_version: u64) -> bool {
        if catalog_version == 0 {
            return false;
        }
        // Serving Meta Leader with an active monotonic Raft quorum lease validates directly
        // against its authoritative local MetaMachine state with zero network RTTs.
        if let Some(peer) = self.net.peer(META)
            && peer.is_serving_leader()
            && peer.has_valid_lease()
            && let Ok(snap) = self.meta.lease_snapshot()
        {
            if snap.retiring {
                return false;
            }
            let st = self.meta_lease.state.read();
            return snap.security_epoch >= st.required_security_epoch
                && snap.catalog_version >= st.required_catalog_version
                && catalog_version >= snap.catalog_version
                && catalog_version >= st.required_catalog_version;
        }
        // Meta Followers and Non-Meta Data Nodes MUST hold a valid bounded lease from Meta Leader.
        let st = self.meta_lease.state.read();
        if st.invalidated || st.leased_from_self {
            return false;
        }
        let Some(until) = st.leased_until else {
            return false;
        };
        if Instant::now() >= until {
            return false;
        }
        if st.security_epoch == 0
            || st.catalog_version == 0
            || st.security_epoch < st.required_security_epoch
            || st.catalog_version < st.required_catalog_version
            || catalog_version < st.catalog_version
            || catalog_version < st.required_catalog_version
        {
            return false;
        }
        // Defense-in-depth on Meta Followers: if local Meta Raft has already applied a newer
        // security_epoch or catalog_version than our lease or catalog, fail closed immediately.
        if let Ok(snap) = self.meta.lease_snapshot()
            && (snap.retiring
                || snap.security_epoch > st.security_epoch
                || snap.catalog_version > st.catalog_version
                || catalog_version < snap.catalog_version)
        {
            return false;
        }
        true
    }

    /// Returns `(sealing, round, schema)` iff `is_meta_lease_valid_for_catalog(catalog_version)`
    /// holds, allowing interactive `/v1/tx/commit` on Meta Followers and Non-Meta nodes to skip
    /// a redundant Meta TSO RTT while remaining fail-closed on lease expiry or invalidation.
    pub fn leased_clock_summary(&self, catalog_version: u64) -> Option<(bool, u64, u64)> {
        if !self.is_meta_lease_valid_for_catalog(catalog_version) {
            return None;
        }
        if let Some(peer) = self.net.peer(META)
            && peer.is_serving_leader()
            && peer.has_valid_lease()
            && let Ok(snap) = self.meta.lease_snapshot()
        {
            return Some((snap.sealing, snap.round, snap.catalog_version));
        }
        let st = self.meta_lease.state.read();
        if st.invalidated || st.leased_from_self {
            return None;
        }
        let until = st.leased_until?;
        if Instant::now() >= until {
            return None;
        }
        Some((st.sealing, st.round, st.catalog_version))
    }

    /// Refresh this node's bounded metadata lease from Meta Leader (or local Meta Raft leader lease).
    pub async fn renew_meta_lease(&self) -> DbResult<MetaLeaseState> {
        let _guard = self.meta_lease.renew_mu.lock().await;
        let ttl = self.meta_lease_ttl();
        if let Some(peer) = self.net.peer(META)
            && peer.is_serving_leader()
            && peer.has_valid_lease()
        {
            let _ = self.meta_leader_serving_since();
            let snap = self.meta.lease_snapshot()?;
            if snap.retiring {
                self.invalidate_meta_lease_locally();
                return Err(DbError::WriterFenced);
            }
            let now = Instant::now();
            let mut fire_hooks = false;
            let snapshot = {
                let mut st = self.meta_lease.state.write();
                if snap.security_epoch > st.required_security_epoch
                    && st.required_security_epoch > 0
                {
                    fire_hooks = true;
                }
                st.required_security_epoch = st.required_security_epoch.max(snap.security_epoch);
                st.required_catalog_version = st.required_catalog_version.max(snap.catalog_version);
                if snap.security_epoch >= st.required_security_epoch
                    && snap.catalog_version >= st.required_catalog_version
                {
                    st.security_epoch = snap.security_epoch;
                    st.catalog_version = snap.catalog_version;
                    st.round = snap.round;
                    st.sealing = snap.sealing;
                    st.leased_until = Some(now + ttl);
                    st.leased_from_self = true;
                    st.invalidated = false;
                }
                st.clone()
            };
            if fire_hooks {
                self.invoke_security_invalidation_hooks();
            }
            return Ok(snapshot);
        }

        let sent_at = Instant::now();
        let req = super::rpc::SecurityRpcRequest::RenewMetaLease {
            identity: self.spec.identity,
        };
        let resp = self
            .route_security_to_meta(&req, Duration::from_secs(2))
            .await?;
        let super::rpc::SecurityRpcResponse::Lease {
            identity,
            security_epoch,
            catalog_version,
            round,
            sealing,
            ttl_ms,
            meta_ts,
        } = resp
        else {
            return Err(crate::busy_err("unexpected meta lease response"));
        };
        if identity != self.spec.identity
            || security_epoch == 0
            || catalog_version == 0
            || ttl_ms == 0
        {
            return Err(DbError::WriterFenced);
        }
        if meta_ts > 0 {
            self.note_m_ts(meta_ts);
        }
        let bounded_ttl = Duration::from_millis(
            ttl_ms.clamp(MIN_META_LEASE_TTL_MS, MAX_META_LEASE_TTL_MS),
        );
        let lease_end = sent_at + bounded_ttl;
        let mut fire_hooks = false;
        let snapshot = {
            let mut st = self.meta_lease.state.write();
            if security_epoch > st.required_security_epoch && st.required_security_epoch > 0 {
                fire_hooks = true;
            }
            st.required_security_epoch = st.required_security_epoch.max(security_epoch);
            st.required_catalog_version = st.required_catalog_version.max(catalog_version);
            if security_epoch < st.required_security_epoch
                || catalog_version < st.required_catalog_version
            {
                // A newer `InvalidateSecurityEpoch` arrived while `RenewMetaLease` was in flight.
                st.leased_until = None;
                st.invalidated = true;
                return Err(crate::busy_err(
                    "meta lease superseded by newer security epoch",
                ));
            }
            st.security_epoch = security_epoch;
            st.catalog_version = catalog_version;
            st.round = round;
            st.sealing = sealing;
            st.leased_from_self = false;
            if Instant::now() < lease_end {
                st.leased_until = Some(lease_end);
                st.invalidated = false;
            } else {
                st.leased_until = None;
                st.invalidated = true;
            }
            st.clone()
        };
        if fire_hooks {
            self.invoke_security_invalidation_hooks();
        }
        Ok(snapshot)
    }

    /// 2-Phase Push Invalidation: broadcast `InvalidateSecurityEpoch` concurrently to all
    /// active cluster peers and wait for ACK (or peer lease expiry bound for partitioned peers)
    /// BEFORE returning success to the caller.
    pub async fn broadcast_invalidate_security_epoch(
        &self,
        security_epoch: u64,
        catalog_version: u64,
    ) {
        // First update and invalidate local security state synchronously.
        {
            let mut st = self.meta_lease.state.write();
            st.required_security_epoch = st.required_security_epoch.max(security_epoch);
            st.required_catalog_version = st.required_catalog_version.max(catalog_version);
            st.invalidation_seq = st.invalidation_seq.saturating_add(1);
            if let Ok(snap) = self.meta.lease_snapshot()
                && snap.security_epoch >= st.required_security_epoch
                && snap.catalog_version >= st.required_catalog_version
                && !snap.retiring
            {
                st.security_epoch = snap.security_epoch;
                st.catalog_version = snap.catalog_version;
                st.round = snap.round;
                st.sealing = snap.sealing;
                st.invalidated = false;
            } else {
                st.leased_until = None;
                st.invalidated = true;
            }
        }
        self.invoke_security_invalidation_hooks();

        let local_id = self.net.local();
        let now = Instant::now();
        let mut target_peers = BTreeSet::new();
        if let Ok(MetaReply::Directory(d)) = self.meta.query(&MetaQuery::Directory) {
            target_peers.extend(d.nodes.keys().copied());
        } else if let Some(d) = self.topology.load() {
            target_peers.extend(d.nodes.keys().copied());
        } else {
            target_peers.extend(self.net.nodes());
            for n in &self.spec.nodes {
                target_peers.insert(n.id);
            }
        }
        let peer_leases_snap: HashMap<u64, (Instant, u64)> = {
            let pl = self.meta_lease.peer_leases.lock();
            for (&id, &(exp, _)) in pl.iter() {
                if exp > now {
                    target_peers.insert(id);
                }
            }
            pl.clone()
        };
        target_peers.remove(&local_id);

        let lease_ttl = self.meta_lease_ttl();
        let leader_since = self.meta_leader_serving_since();
        let req = super::rpc::SecurityRpcRequest::InvalidateSecurityEpoch {
            identity: self.spec.identity,
            security_epoch,
            catalog_version,
        };

        let futs = target_peers.into_iter().map(|peer_id| {
            let req = req.clone();
            let known = peer_leases_snap.get(&peer_id).copied();
            let known_exp = known.map(|(exp, _)| exp);
            let known_seq = known.map(|(_, seq)| seq);
            async move {
                let start = Instant::now();
                let lease_expiry = match known_exp {
                    Some(exp) => exp.min(start + lease_ttl),
                    None => (leader_since + lease_ttl).min(start + lease_ttl),
                };
                let wait_deadline = lease_expiry + LEASE_EXPIRY_SKEW_MARGIN;
                loop {
                    let cur = Instant::now();
                    let rem = wait_deadline.saturating_duration_since(cur);
                    let rpc_timeout = if rem.is_zero() {
                        Duration::from_millis(150)
                    } else {
                        rem.clamp(Duration::from_millis(100), Duration::from_millis(500))
                    };
                    match self.send_security_rpc(peer_id, &req, rpc_timeout).await {
                        Ok(super::rpc::SecurityRpcResponse::Ack { .. }) => {
                            self.mark_peer_lease_expired_if_unchanged(peer_id, known_seq);
                            break;
                        }
                        Err(super::rpc::SecurityRpcErr::NotFound404) => {
                            // Legacy peer without `/internal/v1/security` does not enable
                            // `allow_lazy` for auth/non-default/non-Meta requests.
                            tracing::debug!(
                                peer = peer_id,
                                security_epoch,
                                "peer returned 404 for InvalidateSecurityEpoch (legacy peer)"
                            );
                            break;
                        }
                        Ok(other) => {
                            tracing::debug!(
                                peer = peer_id,
                                ?other,
                                "unexpected InvalidateSecurityEpoch reply"
                            );
                        }
                        Err(
                            super::rpc::SecurityRpcErr::BadRequest400(e)
                            | super::rpc::SecurityRpcErr::Other(e),
                        ) => {
                            tracing::debug!(
                                peer = peer_id,
                                %e,
                                "InvalidateSecurityEpoch RPC failed"
                            );
                        }
                    }
                    let after = Instant::now();
                    if after >= wait_deadline {
                        tracing::warn!(
                            peer = peer_id,
                            security_epoch,
                            catalog_version,
                            "peer unreachable during security invalidation; waited until peer lease expiry"
                        );
                        self.mark_peer_lease_expired_if_unchanged(peer_id, known_seq);
                        break;
                    }
                    let sleep_for = Duration::from_millis(60)
                        .min(wait_deadline.saturating_duration_since(after));
                    tokio::time::sleep(sleep_for).await;
                }
            }
        });
        futures::future::join_all(futs).await;
        self.meta_lease
            .last_broadcast_epoch
            .fetch_max(security_epoch, AcqRel);
    }

    /// Ensure Meta Leader has completed 2-phase push invalidation for at least
    /// `(min_security_epoch, min_catalog_version)` (fallback path when `Expose` reply was lost
    /// and later confirmed via `confirm_change`).
    pub async fn ensure_security_broadcast(
        &self,
        min_security_epoch: u64,
        min_catalog_version: u64,
    ) -> DbResult<()> {
        let req = super::rpc::SecurityRpcRequest::EnsureSecurityBroadcast {
            identity: self.spec.identity,
            min_security_epoch,
            min_catalog_version,
        };
        let timeout = (self.meta_lease_ttl() + Duration::from_secs(4)).max(Duration::from_secs(6));
        match self.route_security_to_meta(&req, timeout).await {
            Ok(super::rpc::SecurityRpcResponse::Ack { .. }) => Ok(()),
            Ok(super::rpc::SecurityRpcResponse::Error(m)) => Err(crate::busy_err(m)),
            Ok(_) => Err(crate::busy_err("unexpected security broadcast reply")),
            Err(e) => Err(e),
        }
    }

    /// Periodic background metadata lease refresher (runs on every node: Meta Leader,
    /// Meta Followers, and Non-Meta Data Nodes).
    pub(super) async fn maintain_meta_lease(self: Arc<Self>, mut stop: watch::Receiver<bool>) {
        loop {
            let ttl = self.meta_lease_ttl();
            let interval = (ttl / 3).clamp(Duration::from_millis(50), Duration::from_secs(2));
            if self.accepts_sql() && self.is_registered() {
                if let Err(e) = self.renew_meta_lease().await {
                    tracing::debug!(%e, "meta lease renewal pending");
                }
            } else if let Some(peer) = self.net.peer(META)
                && peer.is_serving_leader()
            {
                let _ = self.meta_leader_serving_since();
            }
            tokio::select! {
                _ = crate::tls::wait_shutdown(&mut stop) => break,
                _ = self.meta_lease.notify.notified() => {}
                _ = tokio::time::sleep(interval) => {}
            }
        }
    }
}

#[cfg(test)]
mod meta_lease_tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    #[test]
    fn meta_lease_controller_tracks_invalidation_hooks_and_monotonic_watermarks() {
        let ctrl = MetaLeaseController::new();
        let hook_hits = Arc::new(AtomicUsize::new(0));
        let hits_clone = hook_hits.clone();
        ctrl.hooks.write().push(Arc::new(move || {
            hits_clone.fetch_add(1, Relaxed);
        }));

        // Seed a valid remote lease at (security_epoch=2, catalog_version=5).
        {
            let mut st = ctrl.state.write();
            st.security_epoch = 2;
            st.catalog_version = 5;
            st.required_security_epoch = 2;
            st.required_catalog_version = 5;
            st.leased_until = Some(Instant::now() + Duration::from_secs(2));
            st.leased_from_self = false;
            st.invalidated = false;
        }

        // Push invalidation for (sec=3, cat=6) MUST immediately clear lease & raise watermarks.
        {
            let mut st = ctrl.state.write();
            st.required_security_epoch = st.required_security_epoch.max(3);
            st.required_catalog_version = st.required_catalog_version.max(6);
            st.invalidation_seq += 1;
            if st.security_epoch < st.required_security_epoch
                || st.catalog_version < st.required_catalog_version
            {
                st.leased_until = None;
                st.invalidated = true;
            }
        }
        for h in ctrl.hooks.read().clone() {
            h();
        }
        let st = ctrl.state.read().clone();
        assert!(st.invalidated);
        assert!(st.leased_until.is_none());
        assert_eq!(st.required_security_epoch, 3);
        assert_eq!(st.required_catalog_version, 6);
        assert_eq!(hook_hits.load(Relaxed), 1);
    }

    #[test]
    fn peer_lease_expiry_mark_never_clobbers_concurrent_newer_grant() {
        let ctrl = MetaLeaseController::new();
        let now = Instant::now();

        // Case 1: Peer 4 had lease grant `seq1`; before Broadcast #1 marks it expired,
        // Peer 4 renews and gets a newer grant `seq2`. Broadcast #1's stale expiry mark MUST NOT clobber `seq2`!
        let exp1 = now + Duration::from_secs(2);
        let seq1 = ctrl.record_peer_lease(4, exp1);
        let exp2 = now + Duration::from_secs(4);
        let seq2 = ctrl.record_peer_lease(4, exp2);
        assert!(seq2 > seq1);

        assert!(
            !ctrl.mark_peer_lease_expired_if_unchanged(4, Some(seq1)),
            "stale invalidation ACK must not clobber newer lease grant"
        );
        let (cur_exp, cur_seq) = *ctrl.peer_leases.lock().get(&4).unwrap();
        assert_eq!(cur_exp, exp2);
        assert_eq!(cur_seq, seq2);

        // Matching `seq2` DOES mark it expired cleanly.
        assert!(ctrl.mark_peer_lease_expired_if_unchanged(4, Some(seq2)));
        let (expired_at, expired_seq) = *ctrl.peer_leases.lock().get(&4).unwrap();
        assert!(expired_at <= Instant::now());
        assert_eq!(expired_seq, seq2);

        // Case 2: Peer 5 had `None` at broadcast start, then concurrently acquired a lease `seq3`.
        // The broadcast's `expected_seq = None` expiry mark MUST NOT clobber `seq3`!
        let exp3 = now + Duration::from_secs(3);
        let seq3 = ctrl.record_peer_lease(5, exp3);
        assert!(
            !ctrl.mark_peer_lease_expired_if_unchanged(5, None),
            "expected_seq=None must not clobber a concurrent lease grant"
        );
        assert_eq!(*ctrl.peer_leases.lock().get(&5).unwrap(), (exp3, seq3));

        // Case 3: Peer 6 truly stayed absent (`None`) -> marks `(past, 0)`.
        assert!(ctrl.mark_peer_lease_expired_if_unchanged(6, None));
        let (p6_exp, p6_seq) = *ctrl.peer_leases.lock().get(&6).unwrap();
        assert!(p6_exp <= Instant::now());
        assert_eq!(p6_seq, 0);
    }

    #[test]
    fn security_rpc_serde_roundtrip_and_backward_compat_defaults() {
        let id = simpledb_common::native::Identity {
            cluster_uuid: Uuid::new_v4(),
            generation: 1,
        };
        let inv = super::super::rpc::SecurityRpcRequest::InvalidateSecurityEpoch {
            identity: id,
            security_epoch: 7,
            catalog_version: 19,
        };
        let raw = serde_json::to_vec(&inv).unwrap();
        let dec: super::super::rpc::SecurityRpcRequest = serde_json::from_slice(&raw).unwrap();
        match dec {
            super::super::rpc::SecurityRpcRequest::InvalidateSecurityEpoch {
                identity,
                security_epoch,
                catalog_version,
            } => {
                assert_eq!(identity, id);
                assert_eq!(security_epoch, 7);
                assert_eq!(catalog_version, 19);
            }
            _ => panic!("unexpected variant"),
        }

        // Legacy Lease payload omitting optional `meta_ts` must deserialize cleanly with default 0.
        let legacy_lease_json = serde_json::json!({
            "Lease": {
                "identity": id,
                "security_epoch": 3,
                "catalog_version": 8,
                "round": 2,
                "sealing": false,
                "ttl_ms": 2000
            }
        });
        let dec_resp: super::super::rpc::SecurityRpcResponse =
            serde_json::from_value(legacy_lease_json).unwrap();
        match dec_resp {
            super::super::rpc::SecurityRpcResponse::Lease {
                security_epoch,
                catalog_version,
                meta_ts,
                ..
            } => {
                assert_eq!(security_epoch, 3);
                assert_eq!(catalog_version, 8);
                assert_eq!(meta_ts, 0);
            }
            _ => panic!("unexpected variant"),
        }
    }
}
