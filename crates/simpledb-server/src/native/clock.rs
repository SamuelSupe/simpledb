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
    collections::HashMap,
    sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Acquire, Ordering::AcqRel, Ordering::Relaxed, Ordering::Release},
    time::Instant,
};
use tokio::sync::{mpsc, oneshot};
use uuid::Uuid;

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
}
