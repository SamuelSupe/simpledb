//! At most one speculative successor. Keep its inputs in the FIFO until the
//! driver accepts it. If the first receipt wins the race, planning is safely
//! cancellable: no request, allocation or response has changed ownership.
use super::*;
use simpledb_storage::engine::native::transaction::Plan;

pub(super) struct ReplyPermit {
    pub(super) reply: oneshot::Sender<DbResult<Option<DataReply>>>,
    pub(super) hold: Option<Reservation>,
    pub(super) _bytes: OwnedSemaphorePermit,
    pub(super) _slot: Option<OwnedSemaphorePermit>,
    pub(super) id: Uuid,
}
pub(super) struct Batch {
    pub(super) replies: Vec<ReplyPermit>,
    pub(super) cmd_counts: Vec<usize>,
    pub(super) start: Instant,
    pub(super) before: Instant,
    pub(super) term: u64,
}
impl Batch {
    fn bytes(&self) -> u64 {
        self.replies
            .iter()
            .map(|p| p._bytes.num_permits() as u64)
            .sum()
    }
    pub(super) fn complete(
        self,
        slot: &Slot,
        results: Vec<DbResult<Receipt>>,
        trace: bool,
    ) -> bool {
        let width = self.replies.len() as u64;
        let mut stable = results.len() == self.cmd_counts.len();
        let mut stats = slot.pipeline.metrics.lock();
        stats.waves += 1;
        stats.peak_inflight_batches = stats.peak_inflight_batches.max(1);
        stats.peak_inflight_bytes = stats.peak_inflight_bytes.max(self.bytes());
        match width {
            1 => stats.width_1 += 1,
            2 => stats.width_2 += 1,
            3..=4 => stats.width_3_4 += 1,
            5..=8 => stats.width_5_8 += 1,
            _ => stats.width_9_16 += 1,
        }
        stats.peak_width = stats.peak_width.max(width);
        stats.validate_us += self.before.duration_since(self.start).as_micros() as u64;
        stats.raft_us += self.before.elapsed().as_micros() as u64;
        // Releasing a reservation takes the cross-group capacity lock.
        // Never hold the metrics lock while dropping permits or waking RPCs.
        drop(stats);
        let (mut errors, mut unknown) = (0, 0);
        let mut replies_iter = self.replies.into_iter();
        for (result, count) in results.into_iter().zip(self.cmd_counts) {
            stable &= matches!(&result, Ok(ack) if ack.position.term == self.term);
            if count > 1 {
                let wave_res: DbResult<(
                    Position,
                    Vec<DbResult<simpledb_storage::engine::native::transaction::Status>>,
                )> = result.as_ref().map_err(Clone::clone).and_then(|ack| {
                    match decode::<DbResult<ResultData>>(&ack.result)?? {
                        ResultData::Wave(statuses) if statuses.len() == count => {
                            Ok((ack.position, statuses))
                        }
                        _ => Err(crate::cor_err("unexpected packed wave reply")),
                    }
                });
                match wave_res {
                    Ok((pos, statuses)) => {
                        let raft_us = self.before.elapsed().as_micros() as u64;
                        for status in statuses {
                            let Some(p) = replies_iter.next() else { break };
                            slot.pipeline.retain_unknown(&result, p.hold);
                            if trace {
                                tracing::debug!(target:"simpledb::native_perf",tx=%p.id, group=%pos.group, term=pos.term, index=pos.index, width, raft_us,"data receipt");
                            }
                            let out = status
                                .map(|s| DataReply::Applied(ResultData::Transaction(Box::new(s))));
                            errors += u64::from(out.is_err());
                            unknown +=
                                u64::from(matches!(out, Err(DbError::CommitOutcomeUnknown(_))));
                            let _ = p.reply.send(out.map(Some));
                        }
                    }
                    Err(e) => {
                        for _ in 0..count {
                            let Some(p) = replies_iter.next() else { break };
                            slot.pipeline.retain_unknown(&result, p.hold);
                            errors += 1;
                            unknown +=
                                u64::from(matches!(e, DbError::CommitOutcomeUnknown(_)));
                            let _ = p.reply.send(Err(e.clone()));
                        }
                    }
                }
            } else if let Some(p) = replies_iter.next() {
                slot.pipeline.retain_unknown(&result, p.hold);
                let out = result
                    .and_then(|ack| {
                        if trace {
                            tracing::debug!(target:"simpledb::native_perf",tx=%p.id, group=%ack.position.group, term=ack.position.term, index=ack.position.index, width, raft_us=self.before.elapsed().as_micros() as u64,"data receipt");
                        }
                        decode::<DbResult<ResultData>>(&ack.result)?
                    })
                    .map(DataReply::Applied);
                errors += u64::from(out.is_err());
                unknown += u64::from(matches!(out, Err(DbError::CommitOutcomeUnknown(_))));
                let _ = p.reply.send(out.map(Some));
            }
        }
        if errors != 0 {
            let mut stats = slot.pipeline.metrics.lock();
            stats.errors += errors;
            stats.unknown += unknown;
        }
        stable
    }
}

pub(super) struct Prefix {
    base: WaveGuard,
    guarded: bool,
    plan: Plan,
    ids: BTreeSet<Uuid>,
    keys: BTreeSet<Bytes>,
    lsn: u64,
    high: u64,
    bytes: u64,
    low: u64,
}
impl Prefix {
    pub(super) fn new(
        base: WaveGuard,
        slot: &Slot,
        batch: &[Work],
        term: u64,
        cur: &Frontier,
    ) -> Option<Self> {
        let first = batch.first()?;
        let Step::Start { plan, .. } = &first.step else {
            return None;
        };
        if base.term() != term
            || cur.round != plan.round
            || cur.closing.is_some()
            || cur.schema != plan.schema
            || cur.activated.is_none()
            || cur.protected_index == 0
            || plan.participants.get(&plan.primary)?.epoch != cur.epoch
        {
            return None;
        }
        let mut state = Self {
            base,
            guarded: first.guarded,
            plan: plan.clone(),
            ids: BTreeSet::new(),
            keys: BTreeSet::new(),
            lsn: cur.lsn,
            high: cur.timestamp,
            bytes: 0,
            low: u64::MAX,
        };
        batch.iter().all(|w| state.add(slot, w)).then_some(state)
    }
    fn add(&mut self, slot: &Slot, w: &Work) -> bool {
        let Step::Start { plan, writes, .. } = &w.step else {
            return false;
        };
        let a = &self.plan;
        // Each plan validates its own instance against the replicated gates.
        // Revocation, DDL and Close cannot cross the held group sequencer.
        w.guarded == self.guarded
            && w.term == self.base.term()
            && !w.reply.is_closed()
            && plan.protocol == Protocol::One
            && plan.guard == a.guard
            && plan.primary == a.primary
            && plan.round == a.round
            && plan.schema == a.schema
            && !plan.instance.is_nil()
            && plan
                .participants
                .get(&a.primary)
                .zip(a.participants.get(&a.primary))
                .is_some_and(|(b, a)| b.group == a.group && b.epoch == a.epoch)
            && self.ids.insert(plan.id)
            && slot.machine.transaction_status(plan.id).is_none()
            && !slot.machine.has_write_intent(writes)
            && writes.iter().all(|op| self.keys.insert(op.key().clone()))
    }
    pub(super) fn len(&self) -> usize {
        self.ids.len()
    }
    pub(super) fn end(&mut self, lsn: u64, high: u64, bytes: u64, low: u64) {
        self.lsn = lsn;
        self.high = high;
        self.bytes = bytes;
        self.low = low;
    }
}

struct Candidate {
    start: Instant,
    commands: Vec<Vec<u8>>,
    holds: Vec<Reservation>,
    keys: BTreeSet<Bytes>,
    low: u64,
}
impl Worker {
    async fn successor(
        &self,
        slot: &Slot,
        data: &Data,
        pending: &mut Collector,
        mut state: Prefix,
    ) -> Option<Candidate> {
        if slot.pipeline.waiting() {
            return None;
        }
        // Do not split a guarded burst into singleton Raft appends. This
        // future races the predecessor's completion, so sparse traffic pays no
        // extra wait. A partial cohort remains in FIFO order for the next wave.
        let minimum = if state.guarded { 2 } else { 1 };
        while pending.buffer.len() < minimum {
            let w = pending.rx.recv().await?;
            pending.buffer.push_back(w);
            if slot.pipeline.waiting() {
                return None;
            }
        }
        let start = Instant::now();
        let mut steps = Vec::new();
        let mut candidate = Candidate {
            start,
            commands: Vec::new(),
            holds: Vec::new(),
            keys: BTreeSet::new(),
            low: u64::MAX,
        };
        let m = &slot.machine;
        let mut reserve_budget = data.wave_budget(&self.dr, &self.path).ok();
        for i in 0..self.width {
            if i == pending.buffer.len() {
                let Ok(w) = pending.rx.try_recv() else { break };
                pending.buffer.push_back(w);
            }
            let w = &pending.buffer[i];
            if !state.add(slot, w)
                || w.queued.elapsed() > Duration::from_secs(5)
                || (w.guarded && !w.covered_insert(&m.cursor()))
            {
                break;
            }
            let mut step = w.step.clone();
            if let Some(key) = &w.absent {
                let before = Instant::now();
                m.validate_insert(&mut step, key, w.probe.as_ref())
                    .await
                    .ok()?;
                let mut stats = slot.pipeline.metrics.lock();
                stats.conditional += 1;
                stats.condition_us += before.elapsed().as_micros() as u64;
            } else {
                m.validate_transaction_with_probe(&mut step, w.write_probe.as_ref())
                    .await
                    .ok()?;
            }
            let Step::Start {
                writes,
                plan,
                expected_lsn,
                min_commit,
            } = &mut step
            else {
                return None;
            };
            let incoming = writes.iter().map(|w| w.approx_bytes() as u64).sum::<u64>();
            let hold = if let Some(ref mut wb) = reserve_budget {
                data.reserve_in_wave(slot, &self.dr, &self.path, wb, incoming, state.bytes)
                    .ok()?
            } else {
                data.reserve(slot, &self.dr, &self.path, incoming, state.bytes)
                    .ok()?
            };
            *expected_lsn = state.lsn;
            *min_commit = plan
                .guard
                .next_commit(min_commit.checked_sub(1)?.max(state.high).max(m.max_read()))
                .ok()?;
            state.lsn = state.lsn.checked_add(1)?;
            state.high = *min_commit;
            candidate.low = candidate.low.min(*min_commit);
            for op in writes.iter() {
                candidate.keys.insert(op.key().clone());
            }
            state.bytes = state.bytes.checked_add(incoming)?;
            steps.push(step);
            candidate.holds.push(hold);
        }
        if steps.len() < minimum
            || slot.pipeline.waiting()
            || !self.peer.is_leader_fast()
            || self.peer.current_term() != state.base.term()
        {
            return None;
        }
        let term = state.base.term();
        let cmd = if steps.len() >= 2 {
            m.command(term, Action::Wave(steps))
        } else {
            m.command(term, Action::Transaction(Box::new(steps.pop().unwrap())))
        };
        candidate.commands.push(encode(&cmd).ok()?);
        if !self.peer.successor_capacity(
            candidate.commands.len(),
            candidate.commands.iter().map(Vec::len).sum(),
        ) {
            return None;
        }
        Some(candidate)
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn drain(
        &self,
        slot: &Slot,
        data: &Data,
        pending: &mut Collector,
        first: Batch,
        commands: Vec<Vec<u8>>,
        guard: Option<WaveGuard>,
        state: Option<Prefix>,
        seen: &mut u64,
    ) {
        let term = first.term;
        let n_cmds = commands.len();
        let n_reqs = first.replies.len();
        let mut wave = match self.peer.submit_wave(commands, guard) {
            Ok(v) => v,
            Err(e) => {
                first.complete(slot, vec![Err(e); n_cmds], self.opts.trace);
                return;
            }
        };
        let admission = wave.admission().await;
        if guard.is_some() {
            if matches!(admission, Admission::Stale) {
                // No command was offered. Only this result permits the
                // caller to retry under a fresh point barrier.
                *seen = term;
                let mut stats = slot.pipeline.metrics.lock();
                stats.guard_fallbacks += n_reqs as u64;
                stats.errors += n_reqs as u64;
                drop(stats);
                for permit in first.replies {
                    let _ = permit.reply.send(Ok(None));
                }
                return;
            }
            slot.pipeline.metrics.lock().guarded += n_reqs as u64;
        }
        let (tail, state) = match (admission, state) {
            (Admission::Accepted(tail), Some(s)) if tail.follows(s.base, n_cmds) => (tail, s),
            _ => {
                let results = pending
                    .collect_until(wave.finish(), self.width, self.opts.prepare, slot)
                    .await;
                if first.complete(slot, results, self.opts.trace) {
                    *seen = term;
                }
                return;
            }
        };
        // The short mutex protects observe + view binding only. The worker
        // continues to exclude all conflicting writes and lifecycle commands.
        let deadline = wave.deadline();
        let mut window = self.opts.point.then(|| {
            slot.pipeline.points.open(
                term,
                state.low,
                state.plan.round,
                deadline,
                state.keys.clone(),
            )
        });
        let finish = wave.finish();
        tokio::pin!(finish);
        let mut next = None;
        if self.opts.double && !slot.pipeline.waiting() {
            let candidate = tokio::select! {
                biased;
                results=&mut finish=>{
                    if first.complete(slot,results,self.opts.trace){*seen=term}
                    return;
                },
                b=self.successor(slot,data,pending,state)=>b,
            };
            if let Some(b) = candidate
                && !slot.pipeline.waiting()
                && window
                    .as_ref()
                    .is_none_or(|w| w.extend_keys(&b.keys, b.low, &slot.machine))
            {
                let before = Instant::now();
                if let Ok(mut second) = self.peer.submit_wave(b.commands, Some(tail)) {
                    let admitted = second.admission().await;
                    if matches!(admitted, Admission::Uncertain) {
                        window.take();
                    }
                    if matches!(admitted, Admission::Stale) {
                        slot.pipeline.metrics.lock().prefix_fallbacks += 1;
                        if guard.is_some() {
                            let count = b.holds.len() as u64;
                            let mut stats = slot.pipeline.metrics.lock();
                            stats.requests += count;
                            stats.guard_fallbacks += count;
                            stats.errors += count;
                            drop(stats);
                            for _ in b.holds {
                                let w = pending.buffer.pop_front().expect("retained candidate");
                                let _ = w.reply.send(Ok(None));
                            }
                        }
                    } else {
                        // Even a partial append owns its requests until their
                        // individual outcomes arrive. Never resubmit this FIFO.
                        let mut replies = Vec::with_capacity(b.holds.len());
                        let mut stats = slot.pipeline.metrics.lock();
                        stats.successors += 1;
                        if guard.is_some() {
                            stats.guarded += b.holds.len() as u64;
                        }
                        for hold in b.holds {
                            let w = pending.buffer.pop_front().expect("retained candidate");
                            stats.successor_entries += 1;
                            stats.requests += 1;
                            stats.starts += 1;
                            stats.queue_us +=
                                before.saturating_duration_since(w.queued).as_micros() as u64;
                            replies.push(ReplyPermit {
                                id: w.id(),
                                reply: w.reply,
                                hold: Some(hold),
                                _bytes: w._permit,
                                _slot: w.queued_slot,
                            });
                        }
                        stats.peak_inflight_batches = 2;
                        let bytes = replies
                            .iter()
                            .map(|p| p._bytes.num_permits() as u64)
                            .sum::<u64>();
                        stats.peak_inflight_bytes =
                            stats.peak_inflight_bytes.max(first.bytes() + bytes);
                        let cmd_counts = vec![replies.len()];
                        next = Some((
                            Batch {
                                start: b.start,
                                before,
                                replies,
                                cmd_counts,
                                term,
                            },
                            second,
                        ));
                    }
                }
            }
        } else if slot.pipeline.waiting() {
            slot.pipeline.metrics.lock().priority_yields += 1;
        }
        let first_results = pending
            .collect_until(
                finish,
                self.width,
                self.opts.prepare && next.is_none(),
                slot,
            )
            .await;
        let mut ok = first.complete(slot, first_results, self.opts.trace);
        if !ok {
            window.take();
        }
        if let Some((batch, second)) = next {
            let result = pending
                .collect_until(second.finish(), self.width, self.opts.prepare, slot)
                .await;
            ok &= batch.complete(slot, result, self.opts.trace);
        }
        if ok {
            *seen = term
        }
    }
}
