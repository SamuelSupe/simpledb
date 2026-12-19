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
    collections::BTreeMap,
    sync::atomic::{AtomicU64, Ordering::Relaxed},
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
#[derive(Default)]
struct Readers {
    draining: bool,
    commits: usize,
    floor: u64,
    confirmed: u64,
    high: u64,
    open: BTreeMap<Uuid, u64>,
}
#[derive(Default)]
struct Metrics {
    batches: AtomicU64,
    requests: AtomicU64,
    proposals: AtomicU64,
    queue_us: AtomicU64,
    wait_us: AtomicU64,
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct ClockStats {
    pub batches: u64,
    pub requests: u64,
    pub proposals: u64,
    pub queue_us: u64,
    pub wait_us: u64,
}
pub(super) struct Sequencer {
    tx: mpsc::Sender<Work>,
    rx: Mutex<Option<mpsc::Receiver<Work>>>,
    releases: mpsc::UnboundedSender<Uuid>,
    unpin: Mutex<Option<mpsc::UnboundedReceiver<Uuid>>>,
    registration: tokio::sync::Mutex<()>,
    readers: Arc<Mutex<Readers>>,
    process: Mutex<Uuid>,
    metrics: Metrics,
}
pub struct Snapshot {
    pub ticket: Ticket,
    pub ts: u64,
    pub instance: Uuid,
    id: Uuid,
    readers: Arc<Mutex<Readers>>,
    release: Option<mpsc::UnboundedSender<Uuid>>,
}
/// Keep primary resolution and any detached secondary finalization inside
/// the process drain barrier, even after the originating HTTP future is gone.
pub struct CommitGuard(Arc<Mutex<Readers>>);
impl Drop for CommitGuard {
    fn drop(&mut self) {
        self.0.lock().commits -= 1;
    }
}
impl Drop for Snapshot {
    fn drop(&mut self) {
        self.readers.lock().open.remove(&self.id);
        if let Some(tx) = &self.release {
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
        let (releases, unpin) = mpsc::unbounded_channel();
        Self {
            tx,
            rx: Mutex::new(Some(rx)),
            process: Mutex::new(Uuid::new_v4()),
            releases,
            unpin: Mutex::new(Some(unpin)),
            readers: Default::default(),
            registration: Default::default(),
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
    // A plan may carry another ingress's snapshot. Count work on the
    // executing process. D fences still check the original snapshot owner.
    pub fn track_commit(&self) -> DbResult<Arc<CommitGuard>> {
        let mut r = self.clock.readers.lock();
        if r.draining {
            return Err(DbError::WriterFenced);
        }
        r.commits += 1;
        Ok(Arc::new(CommitGuard(self.clock.readers.clone())))
    }
    pub fn clock_stats(&self) -> ClockStats {
        let m = &self.clock.metrics;
        ClockStats {
            batches: m.batches.load(Relaxed),
            requests: m.requests.load(Relaxed),
            proposals: m.proposals.load(Relaxed),
            queue_us: m.queue_us.load(Relaxed),
            wait_us: m.wait_us.load(Relaxed),
        }
    }
    pub async fn timestamp(&self, mut d: Demand) -> DbResult<Ticket> {
        d.logged |= self.baseline.clock;
        let started = tracing::enabled!(target: "simpledb::scheduling", tracing::Level::DEBUG)
            .then(Instant::now);
        let reply = self.route(META, &Call::Time(d)).await;
        if let Some(started) = started {
            tracing::debug!(target: "simpledb::scheduling", "native-tso-us {}", started.elapsed().as_micros());
        }
        match reply? {
            Reply::Time(ticket) => Ok(ticket),
            _ => Err(unavailable()),
        }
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
    pub(super) fn local_clock(&self) -> DbResult<Summary> {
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
            logged: batch.iter().any(|w| w.0.logged || w.0.ids != 0),
        };
        let mut range = alloc.take(&req, barrier, s.latest, self.spec.identity)?;
        if range.is_none() {
            alloc.invalidate();
            self.clock.metrics.proposals.fetch_add(1, Relaxed);
            let ack = peer
                .propose(encode(&MetaCommand::Admission(Command::Reserve(req)))?)
                .await?;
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
                || w.request.batch != req.batch
                || w.request.term != barrier.term
            {
                return Err(DbError::WriterFenced);
            }
            if req.logged {
                range = Some(w)
            } else {
                alloc.install(w);
                req.floor = req.floor.max(s.lower);
                range = alloc.take(&req, barrier, s.latest, self.spec.identity)?;
            }
        }
        let range = range.ok_or_else(unavailable)?;
        let status = peer.status();
        if !status.is_leader() || status.term != barrier.term || range.start <= s.lower {
            return Err(DbError::WriterFenced);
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
        let mut alloc = Allocator::default();
        let mut queue = self.clock.rx.lock().take().unwrap();
        let m = &self.clock.metrics;
        loop {
            let first = tokio::select! {_=crate::tls::wait_shutdown(&mut stop)=>break,w=queue.recv()=>match w{Some(w)=>w,None=>break}};
            let mut batch = vec![first];
            if !batch[0].0.logged && !self.baseline.round {
                tokio::task::yield_now().await;
                while batch.len() < 16
                    && let Ok(w) = queue.try_recv()
                {
                    batch.push(w)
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
            for ((_, _, tx), r) in batch.into_iter().zip(results) {
                let _ = tx.send(r);
            }
        }
    }

    /// The local lower bound is raised before dispatch and never lowered on timeout.
    /// An uncertain M write might already have made the higher promise durable.
    async fn register(&self, advance: bool) -> DbResult<()> {
        let c = &self.clock;
        if !advance && c.readers.lock().confirmed != 0 {
            return Ok(());
        }
        let _one = c.registration.lock().await;
        if c.readers.lock().draining {
            return Err(DbError::WriterFenced);
        }
        let initial = c.readers.lock().floor == 0;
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
            let mut s = c.readers.lock();
            if advance {
                let target = s.open.values().copied().min().unwrap_or(s.high);
                s.floor = s.floor.max(target);
            }
            s.floor = s.floor.max(base);
            if s.floor <= s.confirmed {
                return Ok(());
            }
            s.floor
        };
        self.admission_command(Command::Protect {
            instance: c.instance(),
            floor,
        })
        .await?;
        c.readers.lock().confirmed = floor;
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
        let pin = {
            let mut s = c.readers.lock();
            if s.draining {
                return Err(DbError::WriterFenced);
            }
            s.high = s.high.max(ticket.first);
            if per_reader || self.baseline.reader || ts < s.floor {
                true
            } else {
                s.open.insert(id, ts);
                false
            }
        };
        let snap = Snapshot {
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
            let mut s = c.readers.lock();
            if !s.open.is_empty() || s.commits != 0 {
                return Err(crate::busy_err("active snapshots or commits pending"));
            }
            s.draining = true;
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
        c.readers.lock().confirmed = 0;
        Ok(())
    }
    pub(super) async fn resume_instance(&self) -> DbResult<()> {
        let c = &self.clock;
        // Cancellation may race a lost Drain/Revoke reply. Complete the
        // fence before a new process identity is allowed to serve requests.
        if c.readers.lock().draining {
            self.drain_instance().await?;
        }
        let _serial = c.registration.lock().await;
        if c.readers.lock().draining {
            if self.clock_state().await?.floors.contains_key(&c.instance()) {
                return Err(crate::busy_err(
                    "finish old reader protection before resuming",
                ));
            }
            let next = Uuid::new_v4();
            self.volume.rotate(c.instance(), next)?;
            *c.process.lock() = next;
            *c.readers.lock() = Readers::default();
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
            self.volume.forget(prior)?;
        }
        Ok(())
    }
    pub(super) async fn guard_readers(self: Arc<Self>, mut stop: watch::Receiver<bool>) {
        let mut q = self.clock.unpin.lock().take().unwrap();
        let mut interval = crate::skip_interval(Duration::from_secs(2));
        let mut pending = std::collections::VecDeque::new();
        let mut sweep = tokio::time::interval(Duration::from_secs(30));
        sweep.tick().await;
        loop {
            tokio::select! {
                _=crate::tls::wait_shutdown(&mut stop)=>break,
                _=interval.tick()=>{
                    if self.clock.readers.lock().confirmed!=0 && let Err(e)=self.register(true).await{
                        tracing::warn!(%e,"instance protection retained");
                    }
                }
                _=sweep.tick()=>{
                    if !self.volume.previous(self.clock.instance()).is_empty() {
                        let _serial=self.clock.registration.lock().await;
                        if let Err(e)=self.reap_instances().await {tracing::warn!(%e,"old reader protections retained")}
                    }
                }
                Some(reader)=q.recv()=>pending.push_back(reader)
            }
            while let Some(reader) = pending.front().copied() {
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
            }
        }
    }
}
