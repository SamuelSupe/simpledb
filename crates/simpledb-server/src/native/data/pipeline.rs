//! Disjoint prewrites share a validation snapshot. A wave submits separate
//! ordered Raft entries without waiting between them. Only actual apply
//! receipts escape the wave. No speculative version enters the read path.
use super::*;
use simpledb_common::native::{Backup, ClockGuard};
use simpledb_consensus::{Admission, Receipt, WaveGuard};
use simpledb_storage::engine::native::{
    FastBatchEntry, FastWaveEntry,
    transaction::{Protocol, Step},
};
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
    absent_many: Vec<Bytes>,
    fast_op: Option<FastWriteOp>,
    raw_action: Option<Action>,
    fast_id: Uuid,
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
        if self.fast_op.is_some() || self.raw_action.is_some() {
            return self.fast_id;
        }
        match &self.step {
            Step::Start { plan, .. } | Step::Decide { plan, .. } => plan.id,
            Step::Resolve(v) => v.plan.id,
            Step::Complete { tx, .. } => *tx,
        }
    }
}
enum PlannedItem {
    Fast {
        round: u64,
        epoch: u64,
        schema: u64,
        guard: ClockGuard,
        expected_lsn: u64,
        created_ms: u64,
        entry: FastWaveEntry,
    },
    FastBatch {
        round: u64,
        epoch: u64,
        schema: u64,
        guard: ClockGuard,
        expected_lsn: u64,
        created_ms: u64,
        tenant: u64,
        instance: Uuid,
        commit_ts: u64,
        rows: Vec<(Bytes, Bytes)>,
        extra_writes: Vec<(Bytes, Bytes)>,
        receipt_key: Bytes,
        receipt_val: Bytes,
    },
    Step(Step),
    Raw(Action),
}
fn pack_planned(
    m: &DataMachine,
    term: u64,
    balanced: bool,
    planned: Vec<PlannedItem>,
) -> DbResult<(Vec<Vec<u8>>, Vec<CmdKind>)> {
    let mut commands = Vec::with_capacity(planned.len());
    let mut cmd_kinds = Vec::with_capacity(planned.len());
    let mut fast_hdr: Option<(u64, u64, u64, ClockGuard, u64, u64)> = None;
    let mut fast_entries: Vec<FastWaveEntry> = Vec::new();
    let mut fast_batch_hdr: Option<(u64, u64, u64, ClockGuard, u64, u64)> = None;
    let mut fast_batches: Vec<FastBatchEntry> = Vec::new();
    let mut start_run: Vec<Step> = Vec::new();
    let mut finish_run: Vec<Step> = Vec::new();

    let flush_fast = |hdr: &mut Option<(u64, u64, u64, ClockGuard, u64, u64)>,
                      entries: &mut Vec<FastWaveEntry>,
                      commands: &mut Vec<Vec<u8>>,
                      cmd_kinds: &mut Vec<CmdKind>|
     -> DbResult<()> {
        if let Some((round, epoch, schema, guard, expected_lsn, created_ms)) = hdr.take() {
            let n = entries.len();
            let replies: usize = entries.iter().map(|e| 1 + e.extra_receipts.len()).sum();
            let cmd = m.command(
                term,
                Action::FastWave {
                    round,
                    epoch,
                    schema,
                    guard,
                    expected_lsn,
                    created_ms,
                    entries: std::mem::take(entries),
                },
            );
            commands.push(encode(&cmd)?);
            cmd_kinds.push(CmdKind::FastWave {
                entries: n,
                replies,
            });
        }
        Ok(())
    };
    let flush_fast_batches = |hdr: &mut Option<(u64, u64, u64, ClockGuard, u64, u64)>,
                              batches: &mut Vec<FastBatchEntry>,
                              commands: &mut Vec<Vec<u8>>,
                              cmd_kinds: &mut Vec<CmdKind>|
     -> DbResult<()> {
        if let Some((round, epoch, schema, guard, expected_lsn, created_ms)) = hdr.take() {
            let n = batches.len();
            let action = if n == 1 {
                let b = batches.pop().unwrap();
                Action::FastBatch {
                    round,
                    epoch,
                    schema,
                    guard,
                    expected_lsn,
                    created_ms,
                    tenant: b.tenant,
                    instance: b.instance,
                    commit_ts: b.commit_ts,
                    rows: b.rows,
                    extra_writes: b.extra_writes,
                    receipt_key: b.receipt_key,
                    receipt_val: b.receipt_val,
                }
            } else {
                Action::FastBatchWave {
                    round,
                    epoch,
                    schema,
                    guard,
                    expected_lsn,
                    created_ms,
                    batches: std::mem::take(batches),
                }
            };
            let cmd = m.command(term, action);
            commands.push(encode(&cmd)?);
            cmd_kinds.push(CmdKind::FastWave {
                entries: n,
                replies: n,
            });
        }
        Ok(())
    };
    let flush_steps = |run: &mut Vec<Step>,
                       commands: &mut Vec<Vec<u8>>,
                       cmd_kinds: &mut Vec<CmdKind>|
     -> DbResult<()> {
        if run.len() >= 2 {
            let n = run.len();
            let cmd = m.command(term, Action::Wave(std::mem::take(run)));
            commands.push(encode(&cmd)?);
            cmd_kinds.push(CmdKind::Wave(n));
        } else if let Some(step) = run.pop() {
            let cmd = m.command(term, Action::Transaction(Box::new(step)));
            commands.push(encode(&cmd)?);
            cmd_kinds.push(CmdKind::Single);
        }
        Ok(())
    };

    for item in planned {
        match item {
            PlannedItem::Fast {
                round,
                epoch,
                schema,
                guard,
                expected_lsn,
                created_ms,
                entry,
            } => {
                flush_fast_batches(&mut fast_batch_hdr, &mut fast_batches, &mut commands, &mut cmd_kinds)?;
                flush_steps(&mut start_run, &mut commands, &mut cmd_kinds)?;
                flush_steps(&mut finish_run, &mut commands, &mut cmd_kinds)?;
                let same_hdr = fast_hdr.is_some_and(|(r, e, s, g, exp, _)| {
                    r == round
                        && e == epoch
                        && s == schema
                        && g == guard
                        && exp.checked_add(fast_entries.len() as u64) == Some(expected_lsn)
                });
                if !same_hdr {
                    flush_fast(&mut fast_hdr, &mut fast_entries, &mut commands, &mut cmd_kinds)?;
                    fast_hdr = Some((round, epoch, schema, guard, expected_lsn, created_ms));
                }
                fast_entries.push(entry);
            }
            PlannedItem::FastBatch {
                round,
                epoch,
                schema,
                guard,
                expected_lsn,
                created_ms,
                tenant,
                instance,
                commit_ts,
                rows,
                extra_writes,
                receipt_key,
                receipt_val,
            } => {
                flush_fast(&mut fast_hdr, &mut fast_entries, &mut commands, &mut cmd_kinds)?;
                flush_steps(&mut start_run, &mut commands, &mut cmd_kinds)?;
                flush_steps(&mut finish_run, &mut commands, &mut cmd_kinds)?;
                let same_hdr = fast_batch_hdr.is_some_and(|(r, e, s, g, exp, _)| {
                    r == round
                        && e == epoch
                        && s == schema
                        && g == guard
                        && exp.checked_add(fast_batches.len() as u64) == Some(expected_lsn)
                });
                if !same_hdr {
                    flush_fast_batches(
                        &mut fast_batch_hdr,
                        &mut fast_batches,
                        &mut commands,
                        &mut cmd_kinds,
                    )?;
                    fast_batch_hdr = Some((round, epoch, schema, guard, expected_lsn, created_ms));
                }
                fast_batches.push(FastBatchEntry {
                    tenant,
                    instance,
                    commit_ts,
                    rows,
                    extra_writes,
                    receipt_key,
                    receipt_val,
                });
            }
            PlannedItem::Step(step) => {
                flush_fast(&mut fast_hdr, &mut fast_entries, &mut commands, &mut cmd_kinds)?;
                flush_fast_batches(&mut fast_batch_hdr, &mut fast_batches, &mut commands, &mut cmd_kinds)?;
                if matches!(&step, Step::Start { .. }) {
                    flush_steps(&mut finish_run, &mut commands, &mut cmd_kinds)?;
                    start_run.push(step);
                } else if balanced
                    && matches!(&step, Step::Resolve(_) | Step::Complete { .. })
                {
                    flush_steps(&mut start_run, &mut commands, &mut cmd_kinds)?;
                    finish_run.push(step);
                } else {
                    flush_steps(&mut start_run, &mut commands, &mut cmd_kinds)?;
                    flush_steps(&mut finish_run, &mut commands, &mut cmd_kinds)?;
                    let cmd = m.command(term, Action::Transaction(Box::new(step)));
                    commands.push(encode(&cmd)?);
                    cmd_kinds.push(CmdKind::Single);
                }
            }
            PlannedItem::Raw(action) => {
                flush_fast(&mut fast_hdr, &mut fast_entries, &mut commands, &mut cmd_kinds)?;
                flush_fast_batches(&mut fast_batch_hdr, &mut fast_batches, &mut commands, &mut cmd_kinds)?;
                flush_steps(&mut start_run, &mut commands, &mut cmd_kinds)?;
                flush_steps(&mut finish_run, &mut commands, &mut cmd_kinds)?;
                let cmd = m.command(term, action);
                commands.push(encode(&cmd)?);
                cmd_kinds.push(CmdKind::Single);
            }
        }
    }
    flush_fast(&mut fast_hdr, &mut fast_entries, &mut commands, &mut cmd_kinds)?;
    flush_fast_batches(&mut fast_batch_hdr, &mut fast_batches, &mut commands, &mut cmd_kinds)?;
    flush_steps(&mut start_run, &mut commands, &mut cmd_kinds)?;
    flush_steps(&mut finish_run, &mut commands, &mut cmd_kinds)?;
    Ok((commands, cmd_kinds))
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
        let (tx, rx) = mpsc::channel(256);
        let worker = Worker {
            slot: slot.clone(),
            data: Arc::downgrade(&c.data),
            peer,
            width: if c.baseline.write { 1 } else { MAX_WAVE },
            opts: c.optimizations,
            dr: c.spec.dr.clone(),
            path: c.volume.path.clone(),
        };
        tokio::spawn(worker.run(rx));
        Self {
            slot,
            tx,
            staged: (c.optimizations.prepare || c.optimizations.conditional)
                .then(|| Arc::new(Semaphore::new(256))),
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
        self.submit_ex(step, term, None, Vec::new(), false)
            .await?
            .ok_or(DbError::WriterFenced)
    }
    pub(super) async fn submit_batch_conditional(
        &self,
        step: Step,
        term: u64,
        absent_many: Vec<Bytes>,
    ) -> DbResult<DataReply> {
        self.submit_ex(step, term, None, absent_many, false)
            .await?
            .ok_or(DbError::WriterFenced)
    }
    pub(super) async fn submit_fast_write(&self, op: FastWriteOp, term: u64) -> DbResult<DataReply> {
        let size = u32::try_from(op.approx_bytes()).map_err(crate::sem_err)?;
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
        let (reply, rx) = oneshot::channel();
        self.tx
            .try_send(Work {
                queued_slot,
                probe: None,
                write_probe: None,
                guarded: false,
                absent: None,
                absent_many: Vec::new(),
                fast_op: Some(op),
                raw_action: None,
                fast_id: Uuid::new_v4(),
                step: Step::Complete {
                    tx: Uuid::nil(),
                    proofs: BTreeMap::new(),
                },
                term,
                queued: Instant::now(),
                _permit: permit,
                reply,
            })
            .map_err(|_| crate::busy_err("data pipeline backlog"))?;
        rx.await
            .map_err(|_| unknown())??
            .ok_or(DbError::WriterFenced)
    }
    pub(super) async fn submit_raw_action(&self, action: Action, term: u64) -> DbResult<DataReply> {
        let bytes = bincode::serialized_size(&action)
            .map_err(crate::int_err)?
            .max(64);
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
        let (reply, rx) = oneshot::channel();
        self.tx
            .try_send(Work {
                queued_slot,
                probe: None,
                write_probe: None,
                guarded: false,
                absent: None,
                absent_many: Vec::new(),
                fast_op: None,
                raw_action: Some(action),
                fast_id: Uuid::new_v4(),
                step: Step::Complete {
                    tx: Uuid::nil(),
                    proofs: BTreeMap::new(),
                },
                term,
                queued: Instant::now(),
                _permit: permit,
                reply,
            })
            .map_err(|_| crate::busy_err("data pipeline backlog"))?;
        rx.await
            .map_err(|_| unknown())??
            .ok_or(DbError::WriterFenced)
    }
    pub(super) async fn submit_inner(
        &self,
        step: Step,
        term: u64,
        absent: Option<Bytes>,
        guarded: bool,
    ) -> DbResult<Option<DataReply>> {
        self.submit_ex(step, term, absent, Vec::new(), guarded).await
    }
    async fn submit_ex(
        &self,
        step: Step,
        term: u64,
        absent: Option<Bytes>,
        absent_many: Vec<Bytes>,
        guarded: bool,
    ) -> DbResult<Option<DataReply>> {
        let extra_absent: u64 = absent.as_ref().map_or(0, |k| k.len() as u64)
            + absent_many.iter().map(|k| k.len() as u64).sum::<u64>();
        let bytes = bincode::serialized_size(&step)
            .map_err(crate::int_err)?
            .saturating_add(extra_absent);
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
        } else if absent_many.is_empty() && matches!(step, Step::Start { .. }) {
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
                absent_many,
                fast_op: None,
                raw_action: None,
                fast_id: Uuid::nil(),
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
use inflight::{Batch, CmdKind, Prefix, ReplyPermit};
pub(super) use point::{BindAttempt, Order, order_point_retry};
impl Worker {
    async fn run(self, rx: mpsc::Receiver<Work>) {
        let mut pending = Collector::new(rx);
        let mut last_wave = None::<Instant>;
        let mut solo_lingers: u8 = 0;
        let mut wave_seq: u64 = 0;
        loop {
            let conflict = !pending.buffer.is_empty();
            let Some(first) = pending.first().await else {
                return;
            };
            let (Some(slot), Some(data)) = (self.slot.upgrade(), self.data.upgrade()) else {
                return;
            };
            let _ = conflict;
            // Sync-lane-aligned wave coalescing BEFORE acquiring `slot.serial.write()` so
            // concurrent reads are never stalled during accumulation:
            // - When the shared WAL `sync::Lane` is actively mid-`fdatasync` (~1-2.5ms), proposing
            //   early would only queue behind disk I/O. Accumulate up to 16 incoming writes and
            //   wake the instant `fdatasync` completes (`wait_journal_idle`), collapsing width-1
            //   waves into packed `Action::FastWave`s at ~0us extra critical-path latency.
            // - When the journal is idle, fall back to a brief 60us adaptive micro-linger that
            //   self-disables on sequential c=1 traffic (`solo_lingers >= 2`, probing 1/16 waves).
            wave_seq = wave_seq.wrapping_add(1);
            let is_first_batch = first
                .fast_op
                .as_ref()
                .is_some_and(FastWriteOp::is_insert_batch);
            if self.width > 1
                && first.raw_action.is_none()
                && !slot.pipeline.waiting()
            {
                let target = if is_first_batch {
                    8.min(self.width)
                } else {
                    32.min(self.width)
                };
                if self.dr.mode == simpledb_common::native::Mode::Balanced
                    && self.peer.journal_syncing()
                    && pending.buffer.len() + 1 < target
                {
                    let idle = self.peer.wait_journal_idle();
                    tokio::pin!(idle);
                    let deadline = tokio::time::sleep(Duration::from_micros(1_200));
                    tokio::pin!(deadline);
                    let mut got_extra = false;
                    while pending.buffer.len() + 1 < target && !slot.pipeline.waiting() {
                        tokio::select! {
                            biased;
                            _ = &mut idle => break,
                            _ = &mut deadline => break,
                            w = pending.rx.recv() => match w {
                                Some(w) => {
                                    pending.buffer.push_back(w);
                                    got_extra = true;
                                }
                                None => break,
                            }
                        }
                    }
                    if got_extra || !pending.buffer.is_empty() {
                        solo_lingers = 0;
                    }
                } else if !is_first_batch
                    && pending.buffer.is_empty()
                    && pending.rx.is_empty()
                    && last_wave.is_some_and(|t| t.elapsed() < Duration::from_millis(5))
                    && (solo_lingers < 2 || wave_seq.is_multiple_of(16))
                {
                    let target = 8.min(self.width);
                    let deadline = tokio::time::Instant::now() + Duration::from_micros(60);
                    let mut got_extra = false;
                    while pending.buffer.len() + 1 < target && !slot.pipeline.waiting() {
                        let now = tokio::time::Instant::now();
                        if now >= deadline {
                            break;
                        }
                        match tokio::time::timeout(deadline - now, pending.rx.recv()).await {
                            Ok(Some(w)) => {
                                pending.buffer.push_back(w);
                                got_extra = true;
                            }
                            Ok(None) | Err(_) => break,
                        }
                    }
                    if got_extra {
                        solo_lingers = 0;
                    } else {
                        solo_lingers = solo_lingers.saturating_add(1);
                    }
                } else if !pending.buffer.is_empty() || !pending.rx.is_empty() {
                    solo_lingers = 0;
                }
            }
            let queued = Instant::now();
            let mut seen = slot.serial.write().await;
            let _write_guard = slot.pipeline.points.begin_write();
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
            let mut finishing = batch[0].raw_action.is_some()
                || (batch[0].fast_op.is_none() && !matches!(batch[0].step, Step::Start { .. }));
            let mut ids = BTreeSet::from([batch[0].id()]);
            let mut keys = BTreeSet::new();
            let mut fast_update_keys = BTreeSet::new();
            if self.width > 1 {
                if let Some(op) = &batch[0].fast_op {
                    if op.is_atomic_update() {
                        fast_update_keys.insert(op.single_row_key().expect("row key").clone());
                    } else {
                        op.for_each_row_key(|rk| {
                            keys.insert(rk.clone());
                        });
                    }
                    if !op.receipt_key().is_empty() {
                        keys.insert(op.receipt_key().clone());
                    }
                } else if batch[0].raw_action.is_none()
                    && let Step::Start { writes, .. } = &batch[0].step
                {
                    keys.extend(writes.iter().map(|w| w.key().clone()))
                }
                if pending.buffer.is_empty() && pending.rx.is_empty() {
                    tokio::task::yield_now().await;
                }
            }
            let mut deferred = Vec::new();
            while batch.len() < self.width {
                let Some(w) = pending.try_next() else { break };
                let is_finish = w.raw_action.is_some()
                    || (w.fast_op.is_none() && !matches!(w.step, Step::Start { .. }));
                let key_conflict = if let Some(op) = &w.fast_op {
                    let rck = op.receipt_key();
                    let rck_conflict =
                        !rck.is_empty() && (keys.contains(rck) || fast_update_keys.contains(rck));
                    if op.is_atomic_update() {
                        let rk = op.single_row_key().expect("row key");
                        // Multiple AtomicUpdates on the same hot key fold sequentially inside
                        // this wave via `wave_overlay` with ZERO OCC conflicts!
                        keys.contains(rk) || rck_conflict
                    } else {
                        rck_conflict
                            || op.any_row_key(|rk| keys.contains(rk) || fast_update_keys.contains(rk))
                    }
                } else if w.raw_action.is_some() {
                    false
                } else {
                    match &w.step {
                        Step::Start { writes, .. } => {
                            let check_intent = finishing || w.guarded != batch[0].guarded;
                            (check_intent && slot.machine.has_write_intent(writes))
                                || writes
                                    .iter()
                                    .any(|op| keys.contains(op.key()) || fast_update_keys.contains(op.key()))
                        }
                        _ => false,
                    }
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
                    if let Some(op) = &w.fast_op {
                        if op.is_atomic_update() {
                            fast_update_keys.insert(op.single_row_key().expect("row key").clone());
                        } else {
                            op.for_each_row_key(|rk| {
                                keys.insert(rk.clone());
                            });
                        }
                        if !op.receipt_key().is_empty() {
                            keys.insert(op.receipt_key().clone());
                        }
                    } else if w.raw_action.is_none()
                        && let Step::Start { writes, .. } = &w.step
                    {
                        keys.extend(writes.iter().map(|op| op.key().clone()));
                    }
                    finishing |= is_finish;
                    deferred.push(w);
                    continue;
                }
                ids.insert(w.id());
                if let Some(op) = &w.fast_op {
                    if op.is_atomic_update() {
                        fast_update_keys.insert(op.single_row_key().expect("row key").clone());
                    } else {
                        op.for_each_row_key(|rk| {
                            keys.insert(rk.clone());
                        });
                    }
                    if !op.receipt_key().is_empty() {
                        keys.insert(op.receipt_key().clone());
                    }
                } else if w.raw_action.is_none()
                    && let Step::Start { writes, .. } = &w.step
                {
                    keys.extend(writes.iter().map(|op| op.key().clone()));
                }
                finishing |= is_finish;
                batch.push(w);
            }
            for w in deferred.into_iter().rev() {
                pending.buffer.push_front(w);
            }
            // Group contiguous single-row FastWriteOps (Action::FastWave), FastBatches
            // (Action::FastBatchWave), 1PC starts, 2PC starts, Decides, Resolve/Complete,
            // and raw actions at the tail.
            if batch.len() > 1 {
                batch.sort_by_key(|w| {
                    if let Some(fop) = &w.fast_op {
                        (0u8, u64::from(fop.is_insert_batch()))
                    } else if w.raw_action.is_some() {
                        (5u8, 0u64)
                    } else {
                        match &w.step {
                            Step::Start { plan, .. } if plan.protocol == Protocol::One => {
                                (1u8, plan.start)
                            }
                            Step::Start { plan, .. } => (2u8, plan.start),
                            Step::Decide { .. } => (3u8, 0),
                            Step::Resolve(_) | Step::Complete { .. } => (4u8, 0),
                        }
                    }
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
        let (mut lsn, mut high) = (cur.lsn, cur.timestamp);
        let mut low = u64::MAX;
        let mut planned_items: Vec<PlannedItem> = Vec::with_capacity(batch.len());
        let mut replies = Vec::with_capacity(batch.len());
        let mut wave_bytes = 0;
        let mut wave_overlay: std::collections::HashMap<Bytes, Option<Bytes>> =
            std::collections::HashMap::new();
        let mut fast_update_row_keys: BTreeSet<Bytes> = BTreeSet::new();
        let mut fold_slots: std::collections::HashMap<Bytes, usize> =
            std::collections::HashMap::new();
        let mut fold_hdr: Option<(u64, u64, u64, ClockGuard)> = None;
        let mut reserve_budget = data.wave_budget(&self.dr, &self.path).ok();
        let now_ms = simpledb_common::now_unix_ms();
        // Wave-level parallel prefetch for distinct single-row fast writes so SST/BlockCache
        // reads execute concurrently instead of serially inside the wave admission loop.
        let prefetch_vis_ts = cur.visible_ts;
        let mut prefetched: std::collections::HashMap<Bytes, Option<Bytes>> =
            std::collections::HashMap::new();
        {
            let mut seen_ins: BTreeSet<Bytes> = BTreeSet::new();
            let mut ins_keys: Vec<Bytes> = Vec::new();
            let mut seen_upd: BTreeSet<Bytes> = BTreeSet::new();
            let mut upd_keys: Vec<Bytes> = Vec::new();
            for w in &batch {
                if w.term == term
                    && !w.reply.is_closed()
                    && let Some(ref fop) = w.fast_op
                    && let Some(rk) = fop.single_row_key()
                {
                    if fop.is_insert() {
                        if seen_ins.insert(rk.clone()) {
                            ins_keys.push(rk.clone());
                        }
                    } else if seen_upd.insert(rk.clone()) {
                        upd_keys.push(rk.clone());
                    }
                }
            }
            if !ins_keys.is_empty() {
                let refs: Vec<&[u8]> = ins_keys.iter().map(Bytes::as_ref).collect();
                if matches!(m.any_live_row_exists(&refs, prefetch_vis_ts).await, Ok(false)) {
                    prefetched.reserve(ins_keys.len());
                    for rk in ins_keys {
                        prefetched.insert(rk, None);
                    }
                }
            }
            if upd_keys.len() >= 2 {
                let futs = upd_keys
                    .iter()
                    .map(|rk| m.read_live_row(rk, prefetch_vis_ts));
                if let Ok(vals) = futures::future::try_join_all(futs).await {
                    prefetched.reserve(upd_keys.len());
                    for (rk, val) in upd_keys.into_iter().zip(vals) {
                        prefetched.insert(rk, val);
                    }
                }
            }
        }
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
            if let Some(raw) = w.raw_action.take() {
                let id = w.fast_id;
                if w.term != term {
                    slot.pipeline.metrics.lock().errors += 1;
                    let _ = w.reply.send(Err(DbError::WriterFenced));
                    continue;
                }
                if w.queued.elapsed() > Duration::from_secs(5) {
                    slot.pipeline.metrics.lock().errors += 1;
                    let _ = w
                        .reply
                        .send(Err(crate::busy_err("expired before data admission")));
                    continue;
                }
                if let Action::Wave(ref steps) = raw {
                    let stale = steps.iter().any(|s| {
                        matches!(
                            s,
                            Step::Resolve(v)
                                if v.plan.round != cur.round
                                    && m.transaction_status(v.plan.id).is_none()
                        )
                    });
                    if stale {
                        slot.pipeline.metrics.lock().errors += 1;
                        let _ = w.reply.send(Err(crate::busy_err("stale recovery round")));
                        continue;
                    }
                    let mut stats = slot.pipeline.metrics.lock();
                    for s in steps {
                        match s {
                            Step::Decide { .. } => stats.decides += 1,
                            Step::Resolve(_) => stats.resolves += 1,
                            Step::Complete { .. } => stats.completions += 1,
                            _ => {}
                        }
                    }
                }
                fold_slots.clear();
                fold_hdr = None;
                planned_items.push(PlannedItem::Raw(raw));
                replies.push(ReplyPermit {
                    reply: w.reply,
                    hold: None,
                    _bytes: w._permit,
                    _slot: w.queued_slot,
                    id,
                    fast_write: None,
                });
                continue;
            }
            if let Some(fop) = w.fast_op.take() {
                slot.pipeline.metrics.lock().starts += 1;
                let fast_id = w.fast_id;
                let is_fast_update = fop.is_atomic_update();
                let fast_row_key = fop.single_row_key().cloned();
                let min_ts = fop.min_ts();
                type PlannedFastWrite =
                    Option<(Option<PlannedItem>, Option<Reservation>, (u64, u64))>;
                let planned_fast: DbResult<PlannedFastWrite> = async {
                    if w.term != term {
                        return Ok(None);
                    }
                    if w.queued.elapsed() > Duration::from_secs(5) {
                        return Err(crate::busy_err("expired before data admission"));
                    }
                    match fop {
                        FastWriteOp::InsertBatch {
                            tenant,
                            instance,
                            schema: schema_ver,
                            rows,
                            extra_writes,
                            receipt_key,
                            receipt_val,
                            ..
                        } => {
                            if rows.is_empty() || rows.len() > 4096 || extra_writes.len() > 16_384 {
                                return Ok(None);
                            }
                            let mut check_keys: Vec<&[u8]> =
                                Vec::with_capacity(rows.len() + extra_writes.len() + 1);
                            for (rk, _) in &rows {
                                check_keys.push(rk.as_ref());
                            }
                            for (ek, _) in &extra_writes {
                                check_keys.push(ek.as_ref());
                            }
                            if !receipt_key.is_empty() {
                                check_keys.push(receipt_key.as_ref());
                            }
                            let Some((round, epoch, visible_ts, guard)) =
                                m.check_fast_write_gate(instance, schema_ver, min_ts, &check_keys)
                            else {
                                return Ok(None);
                            };
                            let Ok(commit_ts) =
                                guard.next_commit(high.max(m.max_read()).max(min_ts))
                            else {
                                return Ok(None);
                            };
                            let mut to_probe: Vec<&[u8]> = Vec::with_capacity(rows.len());
                            for (rk, _) in &rows {
                                if let Some(ov) = wave_overlay.get(rk) {
                                    if ov.is_some() {
                                        return Err(DbError::DuplicateKey("PRIMARY".into()));
                                    }
                                } else {
                                    to_probe.push(rk.as_ref());
                                }
                            }
                            if !to_probe.is_empty()
                                && m.any_live_row_exists(&to_probe, visible_ts).await?
                            {
                                return Err(DbError::DuplicateKey("PRIMARY".into()));
                            }
                            let incoming: u64 = rows
                                .iter()
                                .chain(extra_writes.iter())
                                .map(|(k, v)| (k.len() + v.len()) as u64)
                                .sum::<u64>()
                                .saturating_add((receipt_key.len() + receipt_val.len()) as u64);
                            let reservation = if let Some(ref mut wb) = reserve_budget {
                                data.reserve_in_wave(
                                    slot,
                                    &self.dr,
                                    &self.path,
                                    wb,
                                    incoming,
                                    wave_bytes,
                                )?
                            } else {
                                data.reserve(slot, &self.dr, &self.path, incoming, wave_bytes)?
                            };
                            let expected_lsn = lsn;
                            lsn = lsn.checked_add(1).ok_or(DbError::WriterFenced)?;
                            high = commit_ts;
                            low = low.min(high);
                            wave_bytes += incoming;
                            let aff = rows.len() as u64;
                            for (rk, rv) in &rows {
                                wave_overlay.insert(rk.clone(), Some(rv.clone()));
                            }
                            for (ek, ev) in &extra_writes {
                                wave_overlay.insert(ek.clone(), Some(ev.clone()));
                            }
                            let item = PlannedItem::FastBatch {
                                round,
                                epoch,
                                schema: schema_ver,
                                guard,
                                expected_lsn,
                                created_ms: now_ms,
                                tenant,
                                instance,
                                commit_ts,
                                rows,
                                extra_writes,
                                receipt_key,
                                receipt_val,
                            };
                            Ok(Some((Some(item), Some(reservation), (commit_ts, aff))))
                        }
                        single_op => {
                            let (tenant, instance, schema_ver, row_key, receipt_key) =
                                match &single_op {
                                    FastWriteOp::Insert {
                                        tenant,
                                        instance,
                                        schema,
                                        row_key,
                                        receipt_key,
                                        ..
                                    }
                                    | FastWriteOp::AtomicUpdate {
                                        tenant,
                                        instance,
                                        schema,
                                        row_key,
                                        receipt_key,
                                        ..
                                    } => (
                                        *tenant,
                                        *instance,
                                        *schema,
                                        row_key.clone(),
                                        receipt_key.clone(),
                                    ),
                                    FastWriteOp::InsertBatch { .. } => unreachable!(),
                                };
                            let gate_keys_buf: [&[u8]; 2] = [&row_key, &receipt_key];
                            let gate_keys: &[&[u8]] = if receipt_key.is_empty() {
                                &gate_keys_buf[..1]
                            } else {
                                &gate_keys_buf[..]
                            };
                            let Some((round, epoch, visible_ts, guard)) = m.check_fast_write_gate(
                                instance,
                                schema_ver,
                                min_ts,
                                gate_keys,
                            ) else {
                                return Ok(None);
                            };
                            let Ok(commit_ts) =
                                guard.next_commit(high.max(m.max_read()).max(min_ts))
                            else {
                                return Ok(None);
                            };
                            let (
                                row_pair,
                                receipt_key,
                                receipt_val,
                                incoming,
                                affected,
                                next_overlay,
                                foldable_update,
                            ) = match single_op {
                                FastWriteOp::Insert {
                                    row_key,
                                    row_val,
                                    receipt_key,
                                    receipt_val,
                                    ..
                                } => {
                                    let exists = match wave_overlay.get(&row_key) {
                                        Some(v) => v.is_some(),
                                        None if visible_ts == prefetch_vis_ts
                                            && prefetched.contains_key(&row_key) =>
                                        {
                                            prefetched[&row_key].is_some()
                                        }
                                        None => {
                                            m.any_live_row_exists(&[row_key.as_ref()], visible_ts)
                                                .await?
                                        }
                                    };
                                    if exists {
                                        return Err(DbError::DuplicateKey("PRIMARY".into()));
                                    }
                                    let incoming = (row_key.len()
                                        + row_val.len()
                                        + receipt_key.len()
                                        + receipt_val.len())
                                        as u64;
                                    (
                                        Some((row_key.clone(), row_val.clone())),
                                        receipt_key,
                                        receipt_val,
                                        incoming,
                                        1u64,
                                        Some((row_key, Some(row_val))),
                                        false,
                                    )
                                }
                                FastWriteOp::AtomicUpdate {
                                    row_key,
                                    expected_cols,
                                    patches,
                                    receipt_key,
                                    receipt_val,
                                    ..
                                } => {
                                    let cur_val = match wave_overlay.get(&row_key) {
                                        Some(v) => v.clone(),
                                        None if visible_ts == prefetch_vis_ts
                                            && prefetched.contains_key(&row_key) =>
                                        {
                                            prefetched[&row_key].clone()
                                        }
                                        None => m.read_live_row(&row_key, visible_ts).await?,
                                    };
                                    match cur_val {
                                        None => {
                                            let incoming =
                                                (receipt_key.len() + receipt_val.len()) as u64;
                                            (None, receipt_key, receipt_val, incoming, 0u64, None, false)
                                        }
                                        Some(old_bytes) => {
                                            let Some(new_bytes) =
                                                simpledb_common::codec::patch_encoded_row(
                                                    &old_bytes,
                                                    expected_cols as usize,
                                                    &patches,
                                                )?
                                            else {
                                                return Ok(None);
                                            };
                                            let incoming = (row_key.len()
                                                + new_bytes.len()
                                                + receipt_key.len()
                                                + receipt_val.len())
                                                as u64;
                                            (
                                                Some((row_key.clone(), new_bytes.clone())),
                                                receipt_key,
                                                receipt_val,
                                                incoming,
                                                1u64,
                                                Some((row_key, Some(new_bytes))),
                                                true,
                                            )
                                        }
                                    }
                                }
                                FastWriteOp::InsertBatch { .. } => unreachable!(),
                            };
                            // Fold same-wave hot-key AtomicUpdates inside the current contiguous
                            // FastWave into a single FastWaveEntry (1 row payload + extra receipts)
                            // while preserving strict MVCC linearizability (`min_ts < shared_ts`).
                            let hdr_key = (round, epoch, schema_ver, guard);
                            if fold_hdr != Some(hdr_key) {
                                fold_slots.clear();
                                fold_hdr = Some(hdr_key);
                            }
                            if foldable_update
                                && let Some((ref rk, ref rv)) = row_pair
                                && let Some(&slot_idx) = fold_slots.get(rk)
                                && let Some(PlannedItem::Fast { entry, .. }) =
                                    planned_items.get_mut(slot_idx)
                                && entry.tenant == tenant
                                && entry.instance == instance
                                && entry.row_key.as_ref() == Some(rk)
                                && min_ts < entry.commit_ts
                                && entry.extra_receipts.len() < 256
                            {
                                let prev_len = entry.row_val.as_ref().map_or(0, Bytes::len);
                                let delta_bytes = (receipt_key.len() + receipt_val.len()) as u64
                                    + rv.len().saturating_sub(prev_len) as u64;
                                let reservation = if let Some(ref mut wb) = reserve_budget {
                                    data.reserve_in_wave(
                                        slot,
                                        &self.dr,
                                        &self.path,
                                        wb,
                                        delta_bytes,
                                        wave_bytes,
                                    )?
                                } else {
                                    data.reserve(slot, &self.dr, &self.path, delta_bytes, wave_bytes)?
                                };
                                let shared_ts = entry.commit_ts;
                                entry.row_val = Some(rv.clone());
                                entry.extra_receipts.push((receipt_key, receipt_val));
                                wave_bytes += delta_bytes;
                                if let Some((k, v)) = next_overlay {
                                    wave_overlay.insert(k, v);
                                }
                                return Ok(Some((None, Some(reservation), (shared_ts, affected))));
                            }
                            let reservation = if let Some(ref mut wb) = reserve_budget {
                                data.reserve_in_wave(
                                    slot,
                                    &self.dr,
                                    &self.path,
                                    wb,
                                    incoming,
                                    wave_bytes,
                                )?
                            } else {
                                data.reserve(slot, &self.dr, &self.path, incoming, wave_bytes)?
                            };
                            let expected_lsn = lsn;
                            lsn = lsn.checked_add(1).ok_or(DbError::WriterFenced)?;
                            high = commit_ts;
                            low = low.min(high);
                            wave_bytes += incoming;
                            if let Some((k, v)) = next_overlay {
                                wave_overlay.insert(k, v);
                            }
                            let (row_key_opt, row_val_opt) = match row_pair {
                                Some((rk, rv)) => (Some(rk), Some(rv)),
                                None => (None, None),
                            };
                            let item = PlannedItem::Fast {
                                round,
                                epoch,
                                schema: schema_ver,
                                guard,
                                expected_lsn,
                                created_ms: now_ms,
                                entry: FastWaveEntry {
                                    tenant,
                                    instance,
                                    commit_ts,
                                    row_key: row_key_opt,
                                    row_val: row_val_opt,
                                    receipt_key,
                                    receipt_val,
                                    extra_receipts: Vec::new(),
                                },
                            };
                            Ok(Some((Some(item), Some(reservation), (commit_ts, affected))))
                        }
                    }
                }
                .await;
                match planned_fast {
                    Ok(Some((item_opt, hold, fast_meta))) => {
                        if is_fast_update && let Some(ref rk) = fast_row_key {
                            fast_update_row_keys.insert(rk.clone());
                        }
                        if let Some(item) = item_opt {
                            if matches!(&item, PlannedItem::FastBatch { .. }) {
                                fold_slots.clear();
                                fold_hdr = None;
                            } else if is_fast_update
                                && let Some(rk) = fast_row_key
                                && matches!(
                                    &item,
                                    PlannedItem::Fast { entry, .. } if entry.row_key.is_some()
                                )
                            {
                                fold_slots.insert(rk, planned_items.len());
                            }
                            planned_items.push(item);
                        }
                        replies.push(ReplyPermit {
                            reply: w.reply,
                            hold,
                            _bytes: w._permit,
                            _slot: w.queued_slot,
                            id: fast_id,
                            fast_write: Some(fast_meta),
                        });
                    }
                    Ok(None) => {
                        let _ = w.reply.send(Ok(Some(DataReply::FastWrite(None))));
                    }
                    Err(e) => {
                        slot.pipeline.metrics.lock().errors += 1;
                        let _ = w.reply.send(Err(e));
                    }
                }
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
                } else if !w.absent_many.is_empty() {
                    let check = Instant::now();
                    let result = m.validate_batch_insert(&mut w.step, &w.absent_many).await;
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
                    fold_slots.clear();
                    fold_hdr = None;
                    planned_items.push(PlannedItem::Step(step));
                    replies.push(ReplyPermit {
                        reply: w.reply,
                        hold,
                        _bytes: w._permit,
                        _slot: w.queued_slot,
                        id,
                        fast_write: None,
                    });
                }
            }
        }
        if planned_items.is_empty() {
            return;
        }
        let prefix = if pipeline && low != u64::MAX {
            base.and_then(|b| {
                Prefix::from_planned(
                    b,
                    slot,
                    guarded,
                    term,
                    &cur,
                    &planned_items,
                    &replies,
                    &fast_update_row_keys,
                    wave_overlay,
                    lsn,
                    high,
                    wave_bytes,
                    low,
                )
            })
        } else {
            None
        };
        let mut wave_keys: BTreeSet<Bytes> = BTreeSet::new();
        if self.opts.point
            && self.dr.mode == simpledb_common::native::Mode::Balanced
            && prefix.is_none()
        {
            for item in &planned_items {
                match item {
                    PlannedItem::Fast { entry, .. } => {
                        if let Some(rk) = &entry.row_key {
                            wave_keys.insert(rk.clone());
                        }
                        if !entry.receipt_key.is_empty() {
                            wave_keys.insert(entry.receipt_key.clone());
                        }
                        for (erk, _) in &entry.extra_receipts {
                            if !erk.is_empty() {
                                wave_keys.insert(erk.clone());
                            }
                        }
                    }
                    PlannedItem::FastBatch {
                        rows,
                        extra_writes,
                        receipt_key,
                        ..
                    } => {
                        for (rk, _) in rows {
                            wave_keys.insert(rk.clone());
                        }
                        for (ek, _) in extra_writes {
                            wave_keys.insert(ek.clone());
                        }
                        if !receipt_key.is_empty() {
                            wave_keys.insert(receipt_key.clone());
                        }
                    }
                    PlannedItem::Step(Step::Start { writes, .. }) => {
                        for op in writes.iter() {
                            wave_keys.insert(op.key().clone());
                        }
                    }
                    _ => {}
                }
            }
        }
        let balanced = self.dr.mode == simpledb_common::native::Mode::Balanced;
        let (commands, cmd_kinds) = match pack_planned(m, term, balanced, planned_items) {
            Ok(v) => v,
            Err(e) => {
                for p in replies {
                    let _ = p.reply.send(Err(e.clone()));
                }
                return;
            }
        };
        let before = Instant::now();
        let batch = Batch {
            replies,
            cmd_kinds,
            start,
            before,
            term,
        };
        *seen = UNCERTAIN;
        if guard.is_some() || prefix.is_some() {
            self.drain(slot, data, pending, batch, commands, guard, prefix, wave_keys, seen)
                .await;
            return;
        }
        let _window = (self.opts.point
            && self.dr.mode == simpledb_common::native::Mode::Balanced
            && cur.closing.is_none())
        .then(|| {
            slot.pipeline.points.open(
                term,
                0,
                cur.round,
                tokio::time::Instant::now() + Duration::from_secs(5),
                wave_keys,
            )
        });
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
