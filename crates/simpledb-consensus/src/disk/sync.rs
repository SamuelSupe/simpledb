//! Group commit within a single durability lane. Each driver has at most
//! one outstanding disk write and confirms persistence only on completion.
use super::*;
use std::{
    collections::VecDeque,
    pin::Pin,
    sync::atomic::{AtomicBool, AtomicU64, Ordering},
    task::{Context, Poll, ready},
    time::Instant,
};
use tokio::sync::oneshot;

pub(crate) const FSYNC_EWMA_INIT_US: u64 = 300;
pub(crate) const FSYNC_EWMA_MIN_US: u64 = 50;
pub(crate) const FSYNC_EWMA_MAX_US: u64 = 20_000;

/// Update an `fdatasync` EWMA (alpha = 1/8) in microseconds, clamping both the
/// incoming sample and resulting estimate to `[FSYNC_EWMA_MIN_US, FSYNC_EWMA_MAX_US]`.
#[inline]
pub(super) fn update_fsync_ewma(prev: u64, sample_us: u64) -> u64 {
    let sample = sample_us.clamp(FSYNC_EWMA_MIN_US, FSYNC_EWMA_MAX_US);
    let next = if sample >= prev {
        // Round toward `sample` so steady upward latency shifts converge cleanly.
        (prev.saturating_mul(7).saturating_add(sample).saturating_add(7)) / 8
    } else {
        (prev.saturating_mul(7).saturating_add(sample)) / 8
    };
    next.clamp(FSYNC_EWMA_MIN_US, FSYNC_EWMA_MAX_US)
}

/// Adaptive micro-linger budget derived from the lane's `fdatasync` EWMA:
/// ~60us on 300us NVMe, scaling up gracefully to 250us on 1-5ms cloud disks (EBS).
#[inline]
pub(super) fn adaptive_linger_us(ewma_us: u64) -> u64 {
    (ewma_us / 5).clamp(40, 250)
}

#[derive(Clone, Copy, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct SyncStats {
    pub requests: u64,
    pub flushes: u64,
    pub merged_flushes: u64,
    pub peak_batch: u64,
    pub bytes: u64,
    pub wait_us: u64,
    pub sync_us: u64,
    pub failures: u64,
}

struct Write {
    journal: Journal,
    batch: LogBatch,
    queued: Instant,
    done: oneshot::Sender<DbResult<()>>,
    trace: Option<(u64, u64)>,
    // A cancelled driver must not let a new incarnation attach until the
    // old write can no longer modify this group.
    lease: Option<Arc<Lease>>,
}

/// The batch is already queued. Dropping this handle never cancels the I/O.
#[must_use]
pub(crate) struct SyncTicket {
    done: oneshot::Receiver<DbResult<()>>,
    lane: Arc<Lane>,
}
impl SyncTicket {
    /// As with polling a Future to completion, Some consumes the result.
    pub(crate) fn try_complete(&mut self) -> Option<DbResult<()>> {
        use oneshot::error::TryRecvError;
        match self.done.try_recv() {
            Ok(result) => Some(result.and_then(|()| self.lane.healthy())),
            Err(TryRecvError::Empty) => None,
            Err(TryRecvError::Closed) => Some(Err(self.lane.lost_completion())),
        }
    }
}
impl Future for SyncTicket {
    type Output = DbResult<()>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Poll::Ready(match ready!(Pin::new(&mut self.done).poll(cx)) {
            Ok(result) => result.and_then(|()| self.lane.healthy()),
            Err(_) => Err(self.lane.lost_completion()),
        })
    }
}
#[derive(Default)]
struct State {
    queue: VecDeque<Write>,
    draining: bool,
    worker_alive: bool,
    paused: bool,
    closed: bool,
    last_flush: Option<Instant>,
    solo_lingers: u8,
    counters: SyncStats,
}
pub(super) struct Lane {
    state: Mutex<State>,
    wake: parking_lot::Condvar,
    separate: AtomicBool,
    syncing: AtomicBool,
    fsync_ewma_us: AtomicU64,
    sync_done: tokio::sync::Notify,
    append: Mutex<()>,
    failure: std::sync::OnceLock<DbError>,
    #[cfg(test)]
    panic_sync: AtomicBool,
    #[cfg(test)]
    crash_cut: std::sync::OnceLock<(bool, tokio::sync::Notify)>,
}

impl Default for Lane {
    fn default() -> Self {
        Self {
            state: Mutex::new(State::default()),
            wake: parking_lot::Condvar::new(),
            separate: AtomicBool::new(false),
            syncing: AtomicBool::new(false),
            fsync_ewma_us: AtomicU64::new(FSYNC_EWMA_INIT_US),
            sync_done: tokio::sync::Notify::new(),
            append: Mutex::new(()),
            failure: std::sync::OnceLock::new(),
            #[cfg(test)]
            panic_sync: AtomicBool::new(false),
            #[cfg(test)]
            crash_cut: std::sync::OnceLock::new(),
        }
    }
}

struct SyncGuard<'a>(&'a Lane);
impl<'a> SyncGuard<'a> {
    fn enter(lane: &'a Lane) -> Self {
        lane.syncing.store(true, Ordering::Release);
        Self(lane)
    }
}
impl Drop for SyncGuard<'_> {
    fn drop(&mut self) {
        self.0.syncing.store(false, Ordering::Release);
        self.0.sync_done.notify_waiters();
    }
}

impl Lane {
    #[inline]
    pub(super) fn is_syncing(&self) -> bool {
        self.syncing.load(Ordering::Acquire)
    }
    #[inline]
    pub(super) fn fsync_ewma_us(&self) -> u64 {
        self.fsync_ewma_us.load(Ordering::Acquire)
    }
    pub(super) fn record_fsync_us(&self, sample_us: u64) -> u64 {
        let mut cur = self.fsync_ewma_us.load(Ordering::Acquire);
        loop {
            let next = update_fsync_ewma(cur, sample_us);
            match self.fsync_ewma_us.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return next,
                Err(actual) => cur = actual,
            }
        }
    }
    pub(super) async fn wait_sync_done(&self) {
        if !self.is_syncing() {
            return;
        }
        let notified = self.sync_done.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if !self.is_syncing() {
            return;
        }
        notified.await;
    }
    pub(super) fn close(&self) {
        let mut s = self.state.lock();
        s.closed = true;
        self.wake.notify_all();
    }
    fn healthy(&self) -> DbResult<()> {
        match self.failure.get() {
            Some(e) => Err(e.clone()),
            None => Ok(()),
        }
    }
    fn lost_completion(&self) -> DbError {
        let (error, pending) = {
            let mut state = self.state.lock();
            let error = self.failure.get_or_init(|| {
                state.counters.failures += 1;
                fault("journal completion lost, restart required")
            });
            state.draining = false;
            state.worker_alive = false;
            self.wake.notify_all();
            (error.clone(), std::mem::take(&mut state.queue))
        };
        for write in pending {
            let _ = write.done.send(Err(error.clone()));
        }
        error
    }
}

// A worker thread must not hold a strong Arc<EngineGuard> while parked, or a
// fast drop-and-reopen of the same directory sees EAGAIN on the raft-engine flock.
// Keeping only Arc<Lane> lets EngineGuard drop immediately when idle while
// DrainWorker still fences the lane on unexpected unwinding.
struct DrainWorker(Option<Arc<Lane>>);
impl DrainWorker {
    fn run(mut self) {
        let lane = self.0.as_ref().unwrap().clone();
        drain_lane(&lane);
        self.0 = None;
    }
}
impl Drop for DrainWorker {
    fn drop(&mut self) {
        if let Some(lane) = &self.0 {
            lane.lost_completion();
        }
    }
}

fn drain_lane(lane: &Arc<Lane>) {
    const IDLE_PARK: std::time::Duration = std::time::Duration::from_secs(5);
    loop {
        let next_journal = {
            let mut s = lane.state.lock();
            if s.paused || lane.failure.get().is_some() {
                s.worker_alive = false;
                return;
            }
            if let Some(front) = s.queue.front() {
                let journal = front.journal.clone();
                s.draining = true;
                Some(journal)
            } else if s.closed {
                s.worker_alive = false;
                return;
            } else {
                let timed_out = lane.wake.wait_for(&mut s, IDLE_PARK).timed_out();
                if s.paused || lane.failure.get().is_some() {
                    s.worker_alive = false;
                    return;
                }
                if let Some(front) = s.queue.front() {
                    let journal = front.journal.clone();
                    s.draining = true;
                    Some(journal)
                } else if timed_out || s.closed {
                    s.worker_alive = false;
                    return;
                } else {
                    None
                }
            }
        };
        if let Some(journal) = next_journal {
            journal.drain_once();
            drop(journal);
        }
    }
}

impl Journal {
    #[cfg(test)]
    pub(crate) fn arm_crash_cut(&self, after_apply: bool) -> &tokio::sync::Notify {
        assert!(
            self.2
                .crash_cut
                .set((after_apply, Default::default()))
                .is_ok()
        );
        &self.2.crash_cut.get().unwrap().1
    }
    // Only armed inside a child that the test parent kills at the selected boundary.
    #[cfg(test)]
    pub(crate) fn crash_cut(&self, after_apply: bool) {
        if let Some((cut, reached)) = self.2.crash_cut.get()
            && *cut == after_apply
        {
            reached.notify_one();
            loop {
                std::thread::park();
            }
        }
    }
    #[cfg(test)]
    pub(crate) fn pending_flushes(&self) -> usize {
        self.2.state.lock().queue.len()
    }
    #[cfg(test)]
    pub(crate) fn flush_idle(&self) -> bool {
        let s = self.2.state.lock();
        !s.draining && s.queue.is_empty()
    }
    #[cfg(test)]
    pub(crate) fn pause_flush(&self) {
        let mut state = self.2.state.lock();
        assert!(!state.draining && state.queue.is_empty());
        state.paused = true;
        state.draining = true;
    }
    #[cfg(test)]
    pub(crate) fn resume_flush(&self) {
        {
            let mut state = self.2.state.lock();
            state.paused = false;
        }
        self.drain_once();
    }
    pub(crate) fn healthy(&self) -> DbResult<()> {
        self.2.healthy()
    }

    // raft-engine 0.4 aborts a sync by unwinding its write group. Discard
    // the entire lane until it is reopened. Never retry on this engine or
    // leave a queued driver waiting for a worker that has unwound.
    pub(super) fn protected_io<T>(&self, io: impl FnOnce() -> DbResult<T>) -> DbResult<T> {
        self.healthy()?;
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(io))
            .unwrap_or_else(|_| Err(fault("journal I/O panicked, restart required")))
        {
            Ok(value) => {
                self.healthy()?;
                Ok(value)
            }
            Err(e) => Err(self.2.failure.get_or_init(|| e).clone()),
        }
    }

    // Initialization and learner provisioning write synchronously too.
    // They must not enter the engine's internal write barrier behind a
    // failing worker and consume a result for an unsynced append.
    fn append(&self, build: impl FnOnce() -> DbResult<LogBatch>) -> DbResult<()> {
        let _one = self.2.append.lock();
        self.protected_io(|| {
            let mut batch = build()?;
            #[cfg(test)]
            {
                if self.3.load(Ordering::Relaxed) {
                    return Err(fault("injected sync failure"));
                }
                assert!(
                    !self.2.panic_sync.load(Ordering::Relaxed),
                    "injected sync panic"
                );
            }
            if !batch.is_empty() {
                self.0.write(&mut batch, true).map_err(fault)?;
            }
            Ok(())
        })
    }

    pub(super) fn write(&self, batch: LogBatch) -> DbResult<()> {
        self.append(|| Ok(batch))
    }

    pub fn merge_writes(&self, enable: bool) {
        self.2.separate.store(!enable, Ordering::Relaxed);
    }
    pub fn sync_stats(&self) -> SyncStats {
        self.2.state.lock().counters
    }
    #[cfg(test)]
    pub(crate) async fn sync(&self, batch: LogBatch) -> DbResult<()> {
        self.sync_ready(batch, None).await
    }
    #[cfg(test)]
    pub(crate) async fn sync_ready(
        &self,
        batch: LogBatch,
        trace: Option<(u64, u64)>,
    ) -> DbResult<()> {
        if batch.is_empty() {
            return self.healthy();
        }
        self.submit(batch, trace, None)?.await
    }
    pub(super) fn submit(
        &self,
        batch: LogBatch,
        trace: Option<(u64, u64)>,
        lease: Option<Arc<Lease>>,
    ) -> DbResult<SyncTicket> {
        if batch.is_empty() {
            return Err(fault("empty journal submission"));
        }
        let (done, rx) = oneshot::channel();
        let spawn_worker = {
            let mut s = self.2.state.lock();
            self.healthy()?;
            s.queue.push_back(Write {
                journal: self.clone(),
                batch,
                queued: Instant::now(),
                done,
                trace,
                lease,
            });
            if s.paused {
                false
            } else if s.worker_alive {
                s.draining = true;
                self.2.wake.notify_one();
                false
            } else {
                s.draining = true;
                s.worker_alive = true;
                true
            }
        };
        if spawn_worker {
            let worker = DrainWorker(Some(self.2.clone()));
            std::thread::Builder::new()
                .name("raft-sync".into())
                .spawn(move || worker.run())
                .map_err(fault)?;
        }
        Ok(SyncTicket {
            done: rx,
            lane: self.2.clone(),
        })
    }
    fn drain_once(&self) {
        const LINGER_ACTIVE_WINDOW: std::time::Duration = std::time::Duration::from_millis(10);
        const LINGER_TARGET_BATCH: usize = 8;
        loop {
            let mut work = {
                let mut s = self.2.state.lock();
                if s.paused {
                    return;
                }
                let Some(first) = s.queue.pop_front() else {
                    s.draining = false;
                    return;
                };
                let mut bytes = first.batch.approximate_size();
                let mut v = vec![first];
                if !self.2.separate.load(Ordering::Relaxed) {
                    while v.len() < 32
                        && s.queue.front().is_some_and(|w| {
                            bytes.saturating_add(w.batch.approximate_size()) <= 8 << 20
                        })
                    {
                        let next = s.queue.pop_front().unwrap();
                        bytes += next.batch.approximate_size();
                        v.push(next);
                    }
                    let initial_len = v.len();
                    if initial_len > 1 {
                        s.solo_lingers = 0;
                    }
                    // Adaptive micro-linger: under active write traffic (last flush < 10ms) and a
                    // small batch (< 8 groups), pause up to `(fsync_ewma_us / 5).clamp(40, 250)` us
                    // (~60us on 300us NVMe, up to 250us on 1-5ms EBS) so concurrent shard Ready
                    // flushes coalesce into one fdatasync. Self-disables on sequential c=1 traffic
                    // (`solo_lingers >= 2`, probing once every 16 flushes) so cold/serial latency
                    // pays ~0us.
                    let may_linger = initial_len > 1
                        || s.solo_lingers < 2
                        || s.counters.flushes.is_multiple_of(16);
                    if may_linger
                        && v.len() < LINGER_TARGET_BATCH
                        && bytes < (4 << 20)
                        && s.queue.is_empty()
                        && !s.closed
                        && !s.paused
                        && s.last_flush
                            .is_some_and(|t| t.elapsed() < LINGER_ACTIVE_WINDOW)
                    {
                        let linger = std::time::Duration::from_micros(adaptive_linger_us(
                            self.2.fsync_ewma_us(),
                        ));
                        let deadline = Instant::now() + linger;
                        while v.len() < LINGER_TARGET_BATCH
                            && bytes < (4 << 20)
                            && !s.closed
                            && !s.paused
                        {
                            let mut popped = false;
                            while v.len() < 32
                                && s.queue.front().is_some_and(|w| {
                                    bytes.saturating_add(w.batch.approximate_size()) <= 8 << 20
                                })
                            {
                                let next = s.queue.pop_front().unwrap();
                                bytes += next.batch.approximate_size();
                                v.push(next);
                                popped = true;
                            }
                            if v.len() >= LINGER_TARGET_BATCH
                                || bytes >= (4 << 20)
                                || (!s.queue.is_empty() && !popped)
                            {
                                break;
                            }
                            let now = Instant::now();
                            if now >= deadline {
                                break;
                            }
                            if self.2.wake.wait_for(&mut s, deadline - now).timed_out() {
                                while v.len() < 32
                                    && s.queue.front().is_some_and(|w| {
                                        bytes.saturating_add(w.batch.approximate_size()) <= 8 << 20
                                    })
                                {
                                    let next = s.queue.pop_front().unwrap();
                                    bytes += next.batch.approximate_size();
                                    v.push(next);
                                }
                                break;
                            }
                        }
                        if v.len() > initial_len {
                            s.solo_lingers = 0;
                        } else if initial_len == 1 {
                            s.solo_lingers = s.solo_lingers.saturating_add(1);
                        }
                    }
                }
                s.counters.bytes += bytes as u64;
                v
            };
            let start = Instant::now();
            let result = {
                let _syncing = SyncGuard::enter(&self.2);
                self.append(|| {
                    let mut batch = std::mem::take(&mut work[0].batch);
                    for w in &mut work[1..] {
                        batch.merge(&mut w.batch).map_err(fault)?;
                    }
                    Ok(batch)
                })
            };
            let sync_elapsed_us = start.elapsed().as_micros().min(u64::MAX as u128) as u64;
            if result.is_ok() {
                self.2.record_fsync_us(sync_elapsed_us);
            }
            let n = work.len() as u64;
            {
                let mut s = self.2.state.lock();
                s.last_flush = Some(Instant::now());
                let c = &mut s.counters;
                c.requests += n;
                c.flushes += 1;
                c.merged_flushes += u64::from(n > 1);
                c.peak_batch = c.peak_batch.max(n);
                c.wait_us += work
                    .iter()
                    .map(|w| start.duration_since(w.queued).as_micros() as u64)
                    .sum::<u64>();
                c.sync_us += sync_elapsed_us;
                if result.is_err() {
                    c.failures += 1;
                    work.extend(s.queue.drain(..));
                    s.draining = false;
                }
            }
            #[cfg(test)]
            if result.is_ok() {
                self.crash_cut(false);
            }
            let flush = work
                .iter()
                .any(|w| w.trace.is_some())
                .then(|| self.2.state.lock().counters.flushes);
            for w in work {
                if let (Some((group, ready)), Some(flush)) = (w.trace, flush) {
                    tracing::debug!(target:"simpledb::native_perf",group,ready,flush,merged=n,queue_us=start.duration_since(w.queued).as_micros() as u64, service_us=sync_elapsed_us,ok=result.is_ok(),"journal");
                }
                drop(w.lease);
                let _ = w.done.send(result.clone());
            }
            if result.is_err() {
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn data_replica() -> Replica {
        let spec = crate::tests::manifest();
        let group = spec.groups().nth(1).unwrap();
        Replica {
            identity: spec.identity,
            peer: group.voters[0],
            group,
            learner: false,
        }
    }

    #[tokio::test]
    async fn commit_overlay_is_private_until_sync_and_checkpoint_refreshes_durable_state() {
        let dir = tempfile::tempdir().unwrap();
        let j = Journal::open(dir.path()).unwrap();
        let r = data_replica();
        let id = r.group.id;
        let mut disk = j.attach(&r, true).unwrap();
        let hs = HardState {
            term: 1,
            vote: r.peer,
            ..Default::default()
        };
        let mut batch = LogBatch::default();
        let entries = [1, 2].map(|index| Entry {
            index,
            term: 1,
            ..Default::default()
        });
        batch.add_entries::<Entries>(id, &entries).unwrap();
        batch.put_message(id, HS.to_vec(), &hs).unwrap();
        j.pause_flush();
        let first = disk.submit_ready(batch, None).unwrap();
        j.resume_flush();
        first.await.unwrap();
        disk.finish_hs(1, hs.clone()).unwrap();

        let commit = HardState {
            commit: 1,
            ..hs.clone()
        };
        let mut batch = LogBatch::default();
        batch.put_message(id, HS.to_vec(), &commit).unwrap();
        j.pause_flush();
        let mut ticket = disk.submit_ready(batch, None).unwrap();
        assert_eq!(j.pending_flushes(), 1);
        disk.stage_hs(2, commit.clone()).unwrap();
        assert_eq!(disk.initial_state().unwrap().hard_state, commit);
        assert_eq!(disk.durable_hs(), &hs);
        assert_eq!(j.0.get_message::<HardState>(id, HS).unwrap(), Some(hs));
        assert!(ticket.try_complete().is_none());
        j.resume_flush();
        ticket.await.unwrap();
        assert!(disk.finish_hs(3, commit.clone()).is_err());
        disk.finish_hs(2, commit.clone()).unwrap();
        assert_eq!(disk.durable_hs(), &commit);

        // LightReady may advance commit in memory before checkpointing.
        let mut snapshot = Snapshot::default();
        let md = snapshot.mut_metadata();
        md.index = 2;
        md.term = 1;
        md.set_conf_state((r.group.voters.to_vec(), Vec::<u64>::new()).into());
        let checkpoint = HardState {
            commit: 2,
            ..commit
        };
        disk.checkpoint(snapshot, checkpoint.clone()).await.unwrap();
        assert_eq!(disk.durable_hs(), &checkpoint);
        drop(disk);
        let reopened = j.attach(&r, false).unwrap();
        assert_eq!(reopened.initial_state().unwrap().hard_state, checkpoint);
    }

    #[tokio::test]
    async fn cancelled_driver_cannot_be_replaced_while_its_write_is_queued() {
        let dir = tempfile::tempdir().unwrap();
        let j = Journal::open(dir.path()).unwrap();
        let r = data_replica();
        let disk = j.attach(&r, true).unwrap();
        let hard = HardState {
            term: 1,
            vote: r.peer,
            ..Default::default()
        };
        let mut batch = LogBatch::default();
        batch.put_message(r.group.id, HS.to_vec(), &hard).unwrap();
        j.pause_flush();
        drop(disk.submit_ready(batch, None).unwrap());
        drop(disk);
        assert!(j.attach(&r, false).is_err());
        j.resume_flush();
        assert_eq!(j.attach(&r, false).unwrap().durable_hs(), &hard);
    }

    #[tokio::test]
    async fn lost_completion_fences_other_tickets_sharing_the_journal() {
        let dir = tempfile::tempdir().unwrap();
        let j = Journal::open(dir.path()).unwrap();
        let submit = |id| {
            let mut batch = LogBatch::default();
            batch.put(id, b"key".to_vec(), vec![1]).unwrap();
            j.submit(batch, None, None)
        };
        j.pause_flush();
        let mut lost = submit(2).unwrap();
        let mut waiting = submit(3).unwrap();
        drop(j.2.state.lock().queue.pop_front().unwrap());
        assert!(lost.try_complete().unwrap().is_err());
        assert!(waiting.try_complete().unwrap().is_err());
        assert!(submit(4).is_err());
        assert_eq!(j.sync_stats().failures, 1);
    }

    #[tokio::test]
    async fn sync_panic_rejects_current_queued_and_future_appends_only_on_that_lane() {
        let root = tempfile::tempdir().unwrap();
        let journal = Journal::open(&root.path().join("data")).unwrap();
        let meta = Journal::open(&root.path().join("meta")).unwrap();
        let batch = |group| {
            let mut b = LogBatch::default();
            b.put(group, b"evidence".to_vec(), vec![1]).unwrap();
            b
        };

        // A failure in the first batch must also complete the two batches
        // waiting behind it. Clearing the OS fault must not revive this lane.
        journal.merge_writes(false);
        journal.pause_flush();
        let mut pending = Vec::new();
        for id in 2..=4 {
            let j = journal.clone();
            let b = batch(id);
            pending.push(tokio::spawn(async move { j.sync(b).await }));
        }
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            while journal.2.state.lock().queue.len() != 3 {
                tokio::task::yield_now().await;
            }
            journal.2.panic_sync.store(true, Ordering::Relaxed);
            journal.resume_flush();
            journal.2.panic_sync.store(false, Ordering::Relaxed);
            for waiter in pending {
                assert!(waiter.await.unwrap().is_err());
            }
            assert!(journal.sync(batch(5)).await.is_err());
            assert!(journal.write(batch(6)).is_err());
            meta.sync(batch(1)).await.unwrap();
        })
        .await
        .unwrap();
        assert_eq!(journal.sync_stats().failures, 1);
        assert_eq!(meta.0.get(1, b"evidence"), Some(vec![1]));
        assert!(journal.groups().is_empty());
    }

    #[tokio::test]
    async fn merged_ready_is_all_durable_or_all_failed() {
        for fail in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let j = Journal::open(dir.path()).unwrap();
            if fail {
                j.fail_writes();
            }
            // Hold the drain so the three requests are in a known cohort.
            j.pause_flush();
            let mut pending = Vec::new();
            for id in 2..=4 {
                let mut b = LogBatch::default();
                b.put(id, b"test".to_vec(), vec![id as u8]).unwrap();
                let journal = j.clone();
                pending.push(tokio::spawn(async move { journal.sync(b).await }));
            }
            while j.2.state.lock().queue.len() < 3 {
                tokio::task::yield_now().await
            }
            j.resume_flush();
            for job in pending {
                assert_eq!(job.await.unwrap().is_err(), fail);
            }
            let counters = j.sync_stats();
            assert_eq!(
                (counters.requests, counters.flushes, counters.peak_batch),
                (3, 1, 3)
            );
            if fail {
                let mut b = LogBatch::default();
                b.put(4, b"test".to_vec(), vec![4]).unwrap();
                assert!(j.sync(b).await.is_err());
            }
            drop(j);
            let rebuilt = Journal::reopen_for_test(dir.path()).await.unwrap();
            for id in 2..=4 {
                assert_eq!(
                    rebuilt.0.get(id, b"test"),
                    (!fail).then_some(vec![id as u8])
                );
            }
        }
    }

    #[test]
    fn fsync_ewma_adapts_between_nvme_and_ebs_and_clamps_extremes() {
        let lane = Lane::default();
        assert_eq!(lane.fsync_ewma_us(), FSYNC_EWMA_INIT_US);
        assert_eq!(adaptive_linger_us(lane.fsync_ewma_us()), 60);

        // Fast NVMe (~200us): EWMA converges down smoothly to 200us and linger settles at 40us.
        for _ in 0..40 {
            lane.record_fsync_us(200);
        }
        assert_eq!(lane.fsync_ewma_us(), 200);
        assert_eq!(adaptive_linger_us(lane.fsync_ewma_us()), 40);

        // Slow cloud EBS (~3000us): EWMA adapts upward monotonically to 3000us and linger hits 250us.
        let mut prev = lane.fsync_ewma_us();
        for _ in 0..64 {
            let next = lane.record_fsync_us(3_000);
            assert!(next >= prev, "ewma should adapt monotonically upward: {prev} -> {next}");
            prev = next;
        }
        assert_eq!(lane.fsync_ewma_us(), 3_000);
        assert_eq!(adaptive_linger_us(lane.fsync_ewma_us()), 250);

        // Single huge outlier (500ms) is clamped & damped by alpha = 1/8 rather than jumping to max.
        let after_spike = lane.record_fsync_us(500_000);
        assert!(after_spike > 3_000 && after_spike < 6_000, "unexpected spike jump: {after_spike}");

        // Sustained extremes respect [FSYNC_EWMA_MIN_US, FSYNC_EWMA_MAX_US] bounds.
        for _ in 0..128 {
            lane.record_fsync_us(500_000);
        }
        assert_eq!(lane.fsync_ewma_us(), FSYNC_EWMA_MAX_US);
        assert_eq!(adaptive_linger_us(lane.fsync_ewma_us()), 250);

        for _ in 0..128 {
            lane.record_fsync_us(0);
        }
        assert_eq!(lane.fsync_ewma_us(), FSYNC_EWMA_MIN_US);
        assert_eq!(adaptive_linger_us(lane.fsync_ewma_us()), 40);
    }

    #[tokio::test]
    async fn journal_exposes_bounded_fsync_ewma_after_sync() {
        let dir = tempfile::tempdir().unwrap();
        let j = Journal::open(dir.path()).unwrap();
        assert_eq!(j.fsync_ewma_us(), FSYNC_EWMA_INIT_US);
        let mut batch = LogBatch::default();
        batch.put(2, b"k".to_vec(), vec![1]).unwrap();
        j.sync(batch).await.unwrap();
        let ewma = j.fsync_ewma_us();
        assert!(
            (FSYNC_EWMA_MIN_US..=FSYNC_EWMA_MAX_US).contains(&ewma),
            "ewma out of bounds: {ewma}"
        );
    }
}
