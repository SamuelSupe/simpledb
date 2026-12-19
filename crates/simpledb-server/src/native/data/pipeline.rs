//! Disjoint prewrites share a validation snapshot. A wave submits separate
//! ordered Raft entries without waiting between them. Only actual apply
//! receipts escape the wave. No speculative version enters the read path.
use super::*;
use simpledb_common::native::{Backup, ClockGuard};
use simpledb_consensus::{Admission, Receipt, WaveGuard};
use simpledb_storage::engine::native::transaction::{Protocol, Step};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::{collections::BTreeSet, path::Path, sync::Weak, time::Instant};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};

const MAX_WAVE: usize = 64;
const MAX_QUEUED: u32 = 32 << 20;
const UNCERTAIN: u64 = u64::MAX;

pub(super) struct Reservation(Arc<std::sync::atomic::AtomicU64>, u64);
impl Drop for Reservation {
    fn drop(&mut self) {
        self.0.fetch_sub(self.1, Ordering::Release);
    }
}
pub(super) struct WaveReserveBudget {
    debt: u64,
    free: u64,
}
impl Data {
    fn cached_free_space(&self, path: &Path, min_safe: u64) -> DbResult<u64> {
        let now = Instant::now();
        {
            let guard = self.free_space.lock();
            if let Some((at, free)) = *guard
                && now.duration_since(at) < Duration::from_millis(500)
                && free >= min_safe.saturating_add(64 << 20)
            {
                return Ok(free);
            }
        }
        let free = fs2::available_space(path).map_err(crate::sto_err)?;
        *self.free_space.lock() = Some((now, free));
        Ok(free)
    }
    /// Snapshot cross-shard debt & disk free space ONCE per wave instead of per tx.
    pub(super) fn wave_budget(&self, dr: &Backup, path: &Path) -> DbResult<WaveReserveBudget> {
        let debt = self
            .slots
            .read()
            .values()
            .fold(0u64, |a, s| a.saturating_add(s.machine.reserve_debt()));
        let cur = self.reserved.load(Ordering::Acquire);
        let free = self.cached_free_space(path, dr.reserve_disk_bytes.saturating_add(cur))?;
        Ok(WaveReserveBudget { debt, free })
    }
    pub(super) fn reserve_in_wave(
        &self,
        slot: &Slot,
        dr: &Backup,
        path: &Path,
        budget: &mut WaveReserveBudget,
        incoming: u64,
        wave: u64,
    ) -> DbResult<Reservation> {
        if !slot.machine.accepts_writes(incoming.saturating_add(wave)) {
            return Err(crate::busy_err(
                "local backup, disk or flush capacity exhausted",
            ));
        }
        loop {
            let cur = self.reserved.load(Ordering::Acquire);
            let total = cur.saturating_add(incoming);
            let need_disk = dr.reserve_disk_bytes.saturating_add(total);
            if budget.free < need_disk {
                budget.free = self.cached_free_space(path, need_disk)?;
            }
            if total.saturating_add(budget.debt) > dr.max_unprotected_bytes
                || budget.free < need_disk
            {
                return Err(crate::busy_err(
                    "local backup, disk or flush capacity exhausted",
                ));
            }
            if self
                .reserved
                .compare_exchange_weak(cur, total, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return Ok(Reservation(self.reserved.clone(), incoming));
            }
        }
    }
    pub(super) fn reserve(
        &self,
        slot: &Slot,
        dr: &Backup,
        path: &Path,
        incoming: u64,
        wave: u64,
    ) -> DbResult<Reservation> {
        let mut budget = self.wave_budget(dr, path)?;
        self.reserve_in_wave(slot, dr, path, &mut budget, incoming, wave)
    }
}

impl Slot {
    pub(super) async fn enter(&self, peer: &Peer, seen: &mut u64) -> DbResult<u64> {
        if !peer.is_leader_fast() {
            return Err(DbError::WriterFenced);
        }
        let term = peer.current_term();
        if *seen != term {
            let at = if *seen == UNCERTAIN {
                peer.fence().await?
            } else {
                peer.read_index().await?
            };
            if at.term != term {
                return Err(DbError::WriterFenced);
            }
            // A successful applied fence resolves every older, ambiguous
            // append in this slot. Its bytes now count as debt or were discarded.
            if *seen == UNCERTAIN {
                self.pipeline.ambiguous.lock().clear();
            }
            self.machine.observe(self.machine.cursor().read_floor);
            *seen = at.term;
        }
        Ok(term)
    }
    pub(super) async fn ordered(
        &self,
        peer: &Peer,
        cmd: Vec<u8>,
        seen: &mut u64,
    ) -> DbResult<simpledb_consensus::Receipt> {
        let term = std::mem::replace(seen, UNCERTAIN);
        let ack = peer.propose(cmd).await?;
        if ack.position.term == term {
            *seen = term
        }
        Ok(ack)
    }
}

#[derive(Clone, Copy, Default, Debug, Serialize, Deserialize)]
pub struct Measurements {
    pub requests: u64,
    pub replayed: u64,
    pub starts: u64,
    pub decides: u64,
    pub aborted: u64,
    pub resolves: u64,
    pub completions: u64,
    pub waves: u64,
    pub peak_width: u64,
    pub overlaps: u64,
    pub queue_us: u64,
    pub validate_us: u64,
    pub raft_us: u64,
    pub errors: u64,
    pub unknown: u64,
    pub width_1: u64,
    pub width_2: u64,
    pub width_3_4: u64,
    pub width_5_8: u64,
    pub width_9_16: u64,
    pub read_barrier_us: u64,
    pub read_serial_us: u64,
    pub read_points: u64,
    pub conditional: u64,
    pub condition_us: u64,
    pub guarded: u64,
    pub guard_fallbacks: u64,
    pub serial_wait_us: u64,
    pub between_waves_us: u64,
    pub prepared: u64,
    pub prepared_bytes: u64,
    pub successors: u64,
    pub successor_entries: u64,
    pub peak_inflight_batches: u64,
    pub peak_inflight_bytes: u64,
    pub priority_yields: u64,
    pub prefix_fallbacks: u64,
    pub concurrent_points: u64,
    pub point_wait_visible: u64,
    pub point_wait_floor: u64,
    pub point_wait_prefix: u64,
    pub queued_points: u64,
    pub yielded_points: u64,
}
pub(super) struct Writer {
    tx: mpsc::Sender<Work>,
    slot: Weak<Slot>,
    budget: Arc<Semaphore>,
    staged: Option<Arc<Semaphore>>,
    metrics: parking_lot::Mutex<Measurements>,
    waiters: Option<AtomicUsize>,
    points: point::Points,
    ambiguous: parking_lot::Mutex<Vec<Reservation>>,
}
pub(super) struct Priority<'a>(&'a AtomicUsize);
impl Drop for Priority<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}
struct Work {
    probe: Option<simpledb_storage::engine::native::transaction::InsertProbe>,
    write_probe: Option<simpledb_storage::engine::native::transaction::WriteProbe>,
    guarded: bool,
    absent: Option<Bytes>,
    step: Step,
    term: u64,
    queued: Instant,
    _permit: OwnedSemaphorePermit,
    queued_slot: Option<OwnedSemaphorePermit>,
    reply: oneshot::Sender<DbResult<Option<DataReply>>>,
}
impl Work {
    fn covered_insert(&self, cur: &Frontier) -> bool {
        let Step::Start { plan, .. } = &self.step else {
            return false;
        };
        self.absent.is_some() && covered_start(cur, plan.guard, plan.start)
    }
    fn id(&self) -> Uuid {
        match &self.step {
            Step::Start { plan, .. } | Step::Decide { plan, .. } => plan.id,
            Step::Resolve(v) => v.plan.id,
            Step::Complete { tx, .. } => *tx,
        }
    }
}
// Publishing a new HEAD can advance the revision without extending the
// protected timestamp interval. Start installs that newer revision on apply.
fn covered_start(cur: &Frontier, next: ClockGuard, start: u64) -> bool {
    cur.protected_index != 0
        && cur.read_floor >= start
        && cur.clock.is_some_and(|old| {
            old.identity == next.identity
                && old.exclusive == next.exclusive
                && old.revision <= next.revision
        })
}
struct Worker {
    data: Weak<Data>,
    slot: Weak<Slot>,
    peer: Peer,
    width: usize,
    #[allow(dead_code)]
    coalesce: bool,
    opts: Optimizations,
    dr: Backup,
    path: PathBuf,
}
fn unknown() -> DbError {
    DbError::CommitOutcomeUnknown("data group changed during proposal, check primary".into())
}
impl Writer {
    pub(super) fn retain_unknown(&self, result: &DbResult<Receipt>, hold: Option<Reservation>) {
        if matches!(result, Err(DbError::CommitOutcomeUnknown(_)))
            && let Some(hold) = hold
        {
            self.ambiguous.lock().push(hold);
        }
    }
    pub(super) fn priority(&self) -> Option<Priority<'_>> {
        self.waiters.as_ref().map(|n| {
            n.fetch_add(1, Ordering::AcqRel);
            Priority(n)
        })
    }
    fn waiting(&self) -> bool {
        self.waiters
            .as_ref()
            .is_some_and(|n| n.load(Ordering::Acquire) > 0)
    }
    pub(super) fn new(c: &Cluster, slot: Weak<Slot>, peer: Peer) -> Self {
        let (tx, rx) = mpsc::channel(128);
        let worker = Worker {
            slot: slot.clone(),
            data: Arc::downgrade(&c.data),
            peer,
            width: if c.baseline.write { 1 } else { MAX_WAVE },
            opts: c.optimizations,
            coalesce: !c.baseline.immediate && !c.baseline.write,
            dr: c.spec.dr.clone(),
            path: c.volume.path.clone(),
        };
        tokio::spawn(worker.run(rx));
        Self {
            slot,
            tx,
            staged: (c.optimizations.prepare || c.optimizations.conditional)
                .then(|| Arc::new(Semaphore::new(128))),
            budget: Arc::new(Semaphore::new(MAX_QUEUED as usize)),
            metrics: Default::default(),
            waiters: c.optimizations.double.then(AtomicUsize::default),
            points: Default::default(),
            ambiguous: Default::default(),
        }
    }
    pub(super) fn record_turn(&self, yielded: bool) {
        let mut stats = self.metrics.lock();
        stats.queued_points += 1;
        stats.yielded_points += u64::from(yielded);
    }
    pub(super) fn record_read(&self, barrier: Duration, serial: Duration) {
        let mut stats = self.metrics.lock();
        stats.read_points += 1;
        stats.read_barrier_us += barrier.as_micros() as u64;
        stats.read_serial_us += serial.as_micros() as u64;
    }
    pub(super) fn metrics(&self) -> Measurements {
        *self.metrics.lock()
    }
    pub(super) async fn submit(&self, step: Step, term: u64) -> DbResult<DataReply> {
        self.submit_inner(step, term, None, false)
            .await?
            .ok_or(DbError::WriterFenced)
    }
    pub(super) async fn submit_inner(
        &self,
        step: Step,
        term: u64,
        absent: Option<Bytes>,
        guarded: bool,
    ) -> DbResult<Option<DataReply>> {
        let bytes = bincode::serialized_size(&step)
            .map_err(crate::int_err)?
            .saturating_add(absent.as_ref().map_or(0, |k| k.len() as u64));
        let size = u32::try_from(bytes).map_err(crate::sem_err)?;
        let permit = self
            .budget
            .clone()
            .try_acquire_many_owned(size)
            .map_err(|_| crate::busy_err("data pipeline byte limit"))?;
        let queued_slot = self
            .staged
            .as_ref()
            .map(|s| s.clone().try_acquire_owned())
            .transpose()
            .map_err(|_| crate::busy_err("data pipeline backlog"))?;
        let (probe, write_probe) = if let Some(key) = &absent {
            let slot = self.slot.upgrade().ok_or(DbError::WriterFenced)?;
            (slot.machine.prefetch_insert(&step, key).await, None)
        } else if matches!(step, Step::Start { .. }) {
            let slot = self.slot.upgrade().ok_or(DbError::WriterFenced)?;
            (None, slot.machine.prefetch_write(&step).await)
        } else {
            (None, None)
        };
        let (reply, rx) = oneshot::channel();
        self.tx
            .try_send(Work {
                queued_slot,
                probe,
                write_probe,
                guarded,
                absent,
                step,
                term,
                queued: Instant::now(),
                _permit: permit,
                reply,
            })
            .map_err(|_| crate::busy_err("data pipeline backlog"))?;
        rx.await.map_err(|_| unknown())?
    }
}
mod collect;
mod inflight;
mod point;
use collect::Collector;
use inflight::{Batch, Prefix, ReplyPermit};
pub(super) use point::{Order, order_point};
impl Worker {
    async fn run(self, rx: mpsc::Receiver<Work>) {
        let mut pending = Collector::new(rx);
        let mut last_wave = None::<Instant>;
        loop {
            let conflict = !pending.buffer.is_empty();
            let Some(first) = pending.first().await else {
                return;
            };
            let (Some(slot), Some(data)) = (self.slot.upgrade(), self.data.upgrade()) else {
                return;
            };
            let _ = conflict;
            let queued = Instant::now();
            let mut seen = slot.serial.write().await;
            {
                let mut stats = slot.pipeline.metrics.lock();
                stats.serial_wait_us += queued.elapsed().as_micros() as u64;
                if let Some(last) = last_wave {
                    stats.between_waves_us += last.elapsed().as_micros() as u64;
                }
            }
            let term = match slot.enter(&self.peer, &mut seen).await {
                Ok(t) => t,
                Err(e) => {
                    let _ = first.reply.send(Err(e));
                    continue;
                }
            };
            let mut batch = vec![first];
            let mut finishing = !matches!(batch[0].step, Step::Start { .. });
            let mut ids = BTreeSet::from([batch[0].id()]);
            let mut keys = BTreeSet::new();
            if self.width > 1 {
                if let Step::Start { writes, .. } = &batch[0].step {
                    keys.extend(writes.iter().map(|w| w.key().clone()))
                }
                if pending.rx.is_empty() {
                    tokio::task::yield_now().await;
                }
            }
            let mut deferred = Vec::new();
            while batch.len() < self.width {
                let Some(w) = pending.try_next() else { break };
                let is_finish = !matches!(w.step, Step::Start { .. });
                let key_conflict = match &w.step {
                    Step::Start { writes, .. } => {
                        let check_intent = finishing || w.guarded != batch[0].guarded;
                        (check_intent && slot.machine.has_write_intent(writes))
                            || writes.iter().any(|op| keys.contains(op.key()))
                    }
                    _ => false,
                };
                if ids.contains(&w.id()) || key_conflict {
                    slot.pipeline.metrics.lock().overlaps += 1;
                    pending.buffer.push_front(w);
                    break;
                }
                if w.guarded != batch[0].guarded {
                    if deferred.len() >= self.width {
                        pending.buffer.push_front(w);
                        break;
                    }
                    ids.insert(w.id());
                    if let Step::Start { writes, .. } = &w.step {
                        keys.extend(writes.iter().map(|op| op.key().clone()));
                    }
                    finishing |= is_finish;
                    deferred.push(w);
                    continue;
                }
                ids.insert(w.id());
                if let Step::Start { writes, .. } = &w.step {
                    keys.extend(writes.iter().map(|op| op.key().clone()));
                }
                finishing |= is_finish;
                batch.push(w);
            }
            for w in deferred.into_iter().rev() {
                pending.buffer.push_front(w);
            }
            // Finish steps may advance LSN and time. Validate and order
            // disjoint 1PC starts first (contiguous for Action::Wave packing,
            // sorted by start_ts ascending to minimize commit_ts inflation),
            // then 2PC starts, while keeping original order among finish steps.
            if batch.len() > 1 {
                batch.sort_by_key(|w| match &w.step {
                    Step::Start { plan, .. } if plan.protocol == Protocol::One => (0u8, plan.start),
                    Step::Start { plan, .. } => (1u8, plan.start),
                    _ => (2u8, 0),
                });
            }
            self.write(&slot, &data, batch, term, &mut seen, &mut pending)
                .await;
            last_wave = Some(Instant::now());
        }
    }
    async fn write(
        &self,
        slot: &Slot,
        data: &Data,
        batch: Vec<Work>,
        term: u64,
        seen: &mut u64,
        pending: &mut Collector,
    ) {
        let m = &slot.machine;
        let start = Instant::now();
        let guarded = batch[0].guarded;
        let pipeline = (self.opts.double || self.opts.point)
            && self.width > 1
            && self.dr.mode == simpledb_common::native::Mode::Balanced;
        let base = if guarded || pipeline {
            // Apply replies can wake this worker before the driver publishes
            // its updated Status. Align a whole waiting cohort once instead of
            // splitting it into independent barrier requests and re-enqueues.
            // The driver still checks the exact tail when admitting the batch.
            if guarded
                && batch.len() > 1
                && self.peer.current_term() == term
                && self.peer.is_leader_fast()
                && self.peer.applied_index() < *m.subscribe().borrow()
            {
                tokio::task::yield_now().await;
                if self.peer.applied_index() < *m.subscribe().borrow() {
                    let _ = self.peer.read_index_local().await;
                }
            }
            WaveGuard::applied_fast(&self.peer)
        } else {
            None
        };
        let guard = base.filter(|_| guarded);
        let cur = m.cursor();
        let prefix = base
            .filter(|_| pipeline)
            .and_then(|b| Prefix::new(b, slot, &batch, term, &cur));
        let (mut lsn, mut high) = (cur.lsn, cur.timestamp);
        let mut low = u64::MAX;
        let mut steps = Vec::with_capacity(batch.len());
        let mut replies = Vec::with_capacity(batch.len());
        let mut wave_bytes = 0;
        let mut reserve_budget = data.wave_budget(&self.dr, &self.path).ok();
        {
            let mut s = slot.pipeline.metrics.lock();
            s.requests += batch.len() as u64;
            s.queue_us += batch
                .iter()
                .map(|w| start.saturating_duration_since(w.queued).as_micros() as u64)
                .sum::<u64>();
        }
        for mut w in batch {
            if w.reply.is_closed() {
                continue;
            }
            if w.term == term
                && let Some(status) = m.completed_step(&w.step)
            {
                if guarded {
                    slot.pipeline.metrics.lock().guard_fallbacks += 1;
                    let _ = w.reply.send(Ok(None));
                    continue;
                }
                slot.pipeline.metrics.lock().replayed += 1;
                let _ = w
                    .reply
                    .send(Ok(Some(DataReply::Applied(ResultData::Transaction(
                        Box::new(status),
                    )))));
                continue;
            }
            {
                let mut stats = slot.pipeline.metrics.lock();
                match &w.step {
                    Step::Start { .. } => stats.starts += 1,
                    Step::Decide { commit, .. } => {
                        stats.decides += 1;
                        stats.aborted += u64::from(commit.is_none())
                    }
                    Step::Resolve(_) => stats.resolves += 1,
                    Step::Complete { .. } => stats.completions += 1,
                }
            }
            let id = w.id();
            let covered = !guarded || w.covered_insert(&cur);
            let planned = async {
                if w.term != term {
                    return Err(DbError::WriterFenced);
                }
                if w.queued.elapsed() > Duration::from_secs(5) {
                    return Err(crate::busy_err("expired before data admission"));
                }
                if guarded
                    && (guard.is_none_or(|g| g.term() != term)
                        || !covered
                        || m.transaction_status(id).is_some())
                {
                    return Err(DbError::WriterFenced);
                }
                if let Some(key) = &w.absent {
                    let check = Instant::now();
                    let result = m.validate_insert(&mut w.step, key, w.probe.as_ref()).await;
                    let mut stats = slot.pipeline.metrics.lock();
                    stats.conditional += 1;
                    stats.condition_us += check.elapsed().as_micros() as u64;
                    result?;
                } else {
                    m.validate_transaction_with_probe(&mut w.step, w.write_probe.as_ref())
                        .await?;
                }
                let mut hold = None;
                if let Step::Start {
                    plan,
                    writes,
                    expected_lsn,
                    min_commit,
                } = &mut w.step
                    && m.transaction_status(plan.id).is_none()
                {
                    let incoming = writes.iter().map(|w| w.approx_bytes() as u64).sum::<u64>();
                    let reservation = if let Some(ref mut wb) = reserve_budget {
                        data.reserve_in_wave(slot, &self.dr, &self.path, wb, incoming, wave_bytes)?
                    } else {
                        data.reserve(slot, &self.dr, &self.path, incoming, wave_bytes)?
                    };
                    *expected_lsn = lsn;
                    *min_commit = plan.guard.next_commit((*min_commit - 1).max(high))?;
                    if plan.protocol == Protocol::One {
                        lsn = lsn.checked_add(1).ok_or(DbError::WriterFenced)?;
                        high = *min_commit;
                        low = low.min(high);
                    }
                    wave_bytes += incoming;
                    hold = Some(reservation);
                }
                if self.opts.trace {
                    tracing::debug!(target:"simpledb::native_perf",tx=%id,term,wait_us=w.queued.elapsed().as_micros() as u64,"data admission");
                }
                Ok::<_, DbError>((w.step, hold))
            }
            .await;
            match planned {
                Err(e) => {
                    slot.pipeline.metrics.lock().errors += 1;
                    if guarded {
                        slot.pipeline.metrics.lock().guard_fallbacks += 1;
                        let _ = w.reply.send(Ok(None));
                    } else {
                        let _ = w.reply.send(Err(e));
                    }
                }
                Ok((step, hold)) => {
                    steps.push(step);
                    replies.push(ReplyPermit {
                        reply: w.reply,
                        hold,
                        _bytes: w._permit,
                        _slot: w.queued_slot,
                        id,
                    });
                }
            }
        }
        if steps.is_empty() {
            return;
        }
        // Pack contiguous Protocol::One Start steps (>= 2) into a single Action::Wave
        // Raft entry even when mixed with 2PC steps (keeping each 2PC step on its own
        // Raft index to preserve strict::Journal per-index 2PC mark invariants).
        let mut commands = Vec::with_capacity(steps.len());
        let mut cmd_counts = Vec::with_capacity(steps.len());
        let mut one_phase_run: Vec<Step> = Vec::new();
        let flush_one_phase = |run: &mut Vec<Step>,
                               commands: &mut Vec<Vec<u8>>,
                               cmd_counts: &mut Vec<usize>|
         -> DbResult<()> {
            if run.len() >= 2 {
                let n = run.len();
                let cmd = m.command(term, Action::Wave(std::mem::take(run)));
                commands.push(encode(&cmd)?);
                cmd_counts.push(n);
            } else if let Some(step) = run.pop() {
                let cmd = m.command(term, Action::Transaction(Box::new(step)));
                commands.push(encode(&cmd)?);
                cmd_counts.push(1);
            }
            Ok(())
        };
        let mut encode_err: Option<DbError> = None;
        for step in steps {
            if matches!(&step, Step::Start { plan, .. } if plan.protocol == Protocol::One) {
                one_phase_run.push(step);
            } else {
                if let Err(e) = flush_one_phase(&mut one_phase_run, &mut commands, &mut cmd_counts) {
                    encode_err = Some(e);
                    break;
                }
                let cmd = m.command(term, Action::Transaction(Box::new(step)));
                match encode(&cmd) {
                    Ok(bytes) => {
                        commands.push(bytes);
                        cmd_counts.push(1);
                    }
                    Err(e) => {
                        encode_err = Some(e);
                        break;
                    }
                }
            }
        }
        if encode_err.is_none()
            && let Err(e) = flush_one_phase(&mut one_phase_run, &mut commands, &mut cmd_counts)
        {
            encode_err = Some(e);
        }
        if let Some(e) = encode_err {
            for p in replies {
                let _ = p.reply.send(Err(e.clone()));
            }
            return;
        }
        let before = Instant::now();
        let reply_count = replies.len();
        let batch = Batch {
            replies,
            cmd_counts,
            start,
            before,
            term,
        };
        *seen = UNCERTAIN;
        let mut prefix = prefix.filter(|s| s.len() == reply_count && low != u64::MAX);
        if let Some(state) = &mut prefix {
            state.end(lsn, high, wave_bytes, low);
        }
        if guard.is_some() || prefix.is_some() {
            self.drain(slot, data, pending, batch, commands, guard, prefix, seen)
                .await;
            return;
        }
        let results = pending
            .collect_until(
                self.peer.propose_many(commands),
                self.width,
                self.opts.prepare,
                slot,
            )
            .await;
        if batch.complete(slot, results, self.opts.trace) {
            *seen = term;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn publishing_a_new_head_can_reuse_only_the_covered_read_interval() {
        let clock = ClockGuard {
            identity: simpledb_common::native::Identity {
                cluster_uuid: Uuid::new_v4(),
                generation: 1,
            },
            revision: 8,
            exclusive: 100,
        };
        let cur = Frontier {
            protected_index: 15,
            read_floor: 80,
            clock: Some(clock),
            ..Default::default()
        };
        let mut next = ClockGuard {
            revision: 9,
            ..clock
        };
        assert!(covered_start(&cur, next, 80));
        assert!(!covered_start(&cur, next, 82));
        next.exclusive = 200;
        assert!(!covered_start(&cur, next, 80));
        next.exclusive = clock.exclusive;
        next.identity.generation += 1;
        assert!(!covered_start(&cur, next, 80));
        next.identity = clock.identity;
        next.revision = 7;
        assert!(!covered_start(&cur, next, 80));
    }
}
