//! Only a stable data leader may issue a single fresh ReadIndex while a
//! commit-only Ready syncs. Incoming responses still go through the FIFO.
use super::*;
use crate::disk::SyncTicket;
use raft::Ready;
use std::collections::VecDeque;

pub(super) struct Inbox {
    pub rx: mpsc::Receiver<Event>,
    // Usually the single event carried over from adjacent batching. Retain
    // the entire prefix, permits included, if sync wins while sealing it.
    pub buffer: VecDeque<Event>,
    pub next_tick: Instant,
    settings: Settings,
    observe: Option<(u64, Instant, Instant)>,
}

fn point(e: &Event) -> bool {
    matches!(
        e,
        Event::Request {
            cmd: Action::Read {
                local: true,
                point: Some(_)
            },
            ..
        }
    )
}

impl Inbox {
    pub fn new(rx: mpsc::Receiver<Event>, settings: Settings) -> Self {
        Self {
            rx,
            buffer: VecDeque::new(),
            next_tick: Instant::now() + settings.tick,
            settings,
            observe: None,
        }
    }

    pub fn try_next(&mut self) -> Option<Event> {
        self.buffer.pop_front().or_else(|| self.rx.try_recv().ok())
    }

    pub fn after_tick(&mut self, scheduled: Instant, now: Instant) {
        let period = self.settings.tick;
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

    // Observe the very next selection only. No peek into the channel and no
    // changes to admission, timing or message order in the control arm.
    pub fn observe_head<B: WalBackend>(&mut self, driver: &Driver<B>, event: Option<&Event>) {
        let Some((ready, start, end)) = self.observe.take() else {
            return;
        };
        let head = match event {
            Some(e) if point(e) => "point",
            Some(Event::Request {
                cmd: Action::Read { .. },
                ..
            }) => "read",
            Some(Event::Received(m, ..)) if m.get_msg_type() == MessageType::MsgAppendResponse => {
                "append_ack"
            }
            Some(Event::Received(..)) => "message",
            Some(
                Event::Proposals { .. }
                | Event::Request {
                    cmd: Action::Propose(_),
                    ..
                },
            ) => "write",
            Some(_) => "control",
            None => "tick",
        };
        let arrival = match event {
            Some(Event::Request { deadline, .. }) => deadline.checked_sub(self.settings.deadline),
            _ => None,
        };
        let point_id = match event {
            Some(Event::Request {
                cmd: Action::Read { point, .. },
                ..
            }) => *point,
            _ => None,
        };
        tracing::debug!(target:"simpledb::native_perf", group=driver.spec.group.id, ready, point_id,
            head, queued=arrival.is_some_and(|t|t<=start),
            remaining_us=arrival.map(|t|end.saturating_duration_since(t.max(start)).as_micros() as u64),
            "read opportunity");
    }

    fn seal(&mut self) -> usize {
        let limit = if self.settings.batch_reads {
            self.settings.queue.min(64)
        } else {
            1
        };
        let mut count = 0;
        while count < limit {
            if count == self.buffer.len() {
                let Ok(event) = self.rx.try_recv() else { break };
                self.buffer.push_back(event);
            }
            if !point(&self.buffer[count]) {
                break;
            }
            count += 1;
        }
        count
    }
}

#[test]
fn missed_ticks_resume_on_the_original_interval_boundary() {
    let (_, rx) = mpsc::channel(1);
    let mut inbox = Inbox::new(rx, Settings::default());
    let period = inbox.settings.tick;
    let start = inbox.next_tick;
    inbox.after_tick(start, start + period * 2 + period / 3);
    assert_eq!(inbox.next_tick, start + period * 3);
    inbox.after_tick(start + period * 3, start + period * 3 + period / 5);
    assert_eq!(inbox.next_tick, start + period * 4);
}

pub(super) struct ProofFence {
    pub config: u64,
    required: u64,
    minimum: u64,
    applied_at: Option<Instant>,
    arrival: Option<Instant>,
}
impl ProofFence {
    pub fn permits(
        &self,
        config: Option<u64>,
        persisted: u64,
        index: Option<u64>,
        applied: u64,
    ) -> bool {
        config == Some(self.config)
            && self.required <= persisted
            && self.applied_at.is_some()
            && index.is_some_and(|i| i >= self.minimum && i <= applied)
    }
}

pub(super) struct Early {
    entries: Vec<Entry>,
    token: Option<Vec<u8>>,
    through: u64,
}

impl<B: WalBackend> Driver<B> {
    pub(super) fn new_reader(&mut self, fence: Option<ProofFence>) -> Vec<u8> {
        let token = Uuid::new_v4().as_bytes().to_vec();
        self.counters.read_rounds += 1;
        self.reads.insert(
            token.clone(),
            Reader {
                waiters: Vec::new(),
                index: None,
                term: self.node.raft.term,
                since: Instant::now(),
                timing: (self.trace_ready || fence.is_some()).then(|| {
                    Arc::new(ProbeTiming {
                        round: self.counters.read_rounds,
                        sent: Default::default(),
                    })
                }),
                fence,
            },
        );
        token
    }

    pub(super) fn add_reader(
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
        self.overlap.points += u64::from(point.is_some());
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
                tracing::debug!(target:"simpledb::native_perf",group=self.spec.group.id,
                    term=r.term,point_id,queued_us=queued,early=r.fence.is_some(),
                    round=self.counters.read_rounds,"point admitted");
            }
        }
        self.counters.peak_read_batch = self.counters.peak_read_batch.max(r.waiters.len() as u64);
    }

    pub(super) fn proof_config(&self) -> Option<u64> {
        let r = &self.node.raft;
        (r.state == StateRole::Leader
            && r.lead_transferee.is_none()
            && !r.has_pending_conf()
            && self.applied_term == r.term
            && self.configs.last_key_value().is_some_and(|(_, c)| {
                c.voters.len() == 3
                    && c.voters_outgoing.is_empty()
                    && c.learners.is_empty()
                    && c.learners_next.is_empty()
            }))
        .then_some(self.last_config)
    }

    pub(super) fn can_overlap(&self, rd: &Ready) -> bool {
        let Some(hs) = rd.hs() else { return false };
        let r = &self.node.raft;
        let prev = self.node.store().durable_hs();
        self.spec.group.id != simpledb_common::native::META
            && !rd.must_sync()
            && rd.ss().is_none()
            && rd.entries().is_empty()
            && rd.snapshot().is_empty()
            && rd.persisted_messages().is_empty()
            && rd.read_states().is_empty()
            && self.reads.is_empty()
            && r.pending_read_count() == 0
            && r.ready_read_count() == 0
            && self.proof_config().is_some()
            && self.persisted_ready.checked_add(1) == Some(rd.number())
            && hs.term == r.term
            && hs.term == prev.term
            && hs.vote == prev.vote
            && hs.commit > prev.commit
            && hs.commit > self.applied
            && hs.commit == r.raft_log.committed
            && hs.commit == r.raft_log.persisted
            && hs.commit == r.raft_log.last_index()
            && hs.commit - self.applied == rd.committed_entries().len() as u64
            && rd.committed_entries().iter().enumerate().all(|(i, e)| {
                e.index == self.applied + 1 + i as u64
                    && e.term == r.term
                    && e.get_entry_type() == EntryType::EntryNormal
            })
    }

    pub(super) async fn wait_progress(
        &mut self,
        rd: &mut Ready,
        inbox: &mut Inbox,
        mut ticket: SyncTicket<B>,
        failed: &mut Vec<(u64, bool)>,
    ) -> DbResult<Option<Early>> {
        let number = rd.number();
        if !inbox.settings.ready_read_overlap || !inbox.settings.piggyback_commits {
            let start = Instant::now();
            ticket.await?;
            if self.trace_ready {
                inbox.observe = Some((number, start, Instant::now()));
            }
            return Ok(None);
        }
        if Instant::now() >= inbox.next_tick {
            self.overlap.blocked += 1;
            ticket.await?;
            return Ok(None);
        }
        if inbox.buffer.is_empty() {
            tokio::select! {
                biased;
                done = &mut ticket => {done?; return Ok(None);}
                event = inbox.rx.recv() => if let Some(e) = event {inbox.buffer.push_back(e);}
            }
        }
        let n = inbox.seal();
        let now = Instant::now();
        if n == 0 || now >= inbox.next_tick || !inbox.buffer.iter().take(n).any(|e|
            matches!(e,Event::Request{deadline,reply,..} if *deadline > now && !reply.is_closed())) {
            self.overlap.blocked += 1;
            ticket.await?;
            return Ok(None);
        }
        if let Some(done) = ticket.try_complete() {
            done?;
            return Ok(None);
        }

        // A failed invariant must still drain the original physical write.
        let hs = rd.hs().unwrap().clone();
        let early = self.start_probe(rd, inbox, n, failed);
        ticket.await?;
        let early = early?;
        self.node.mut_store().finish_hs(number, hs)?;
        // Cumulative acknowledgement is safe only because the sole successor
        // was checked to have no persistent work of its own.
        self.node.on_persist_ready(early.through);
        self.persisted_ready = early.through;
        Ok(Some(early))
    }

    fn start_probe(
        &mut self,
        rd: &mut Ready,
        inbox: &mut Inbox,
        n: usize,
        failed: &mut Vec<(u64, bool)>,
    ) -> DbResult<Early> {
        let number = rd.number();
        let hs = rd.hs().unwrap().clone();
        let minimum = hs.commit;
        self.node.mut_store().stage_hs(number, hs)?;
        let entries = rd.take_committed_entries();
        self.node.advance_append_async(std::mem::take(rd));
        let mut early = Early {
            entries,
            token: None,
            through: number,
        };
        if self.node.has_ready() {
            return Ok(early);
        }

        let now = Instant::now();
        let mut ctx = None;
        for event in inbox.buffer.drain(..n) {
            let Event::Request {
                cmd: Action::Read { point, .. },
                deadline,
                reply,
                ..
            } = event
            else {
                unreachable!()
            };
            if deadline <= now || reply.is_closed() {
                let _ = reply.send(Err(busy("expired in queue")));
                continue;
            }
            let token = ctx.get_or_insert_with(|| {
                self.new_reader(Some(ProofFence {
                    config: self.last_config,
                    required: number,
                    minimum,
                    applied_at: None,
                    arrival: None,
                }))
            });
            self.counters.queue_us += inbox
                .settings
                .deadline
                .saturating_sub(deadline.saturating_duration_since(now))
                .as_micros() as u64;
            self.add_reader(token, deadline, reply, point);
        }
        let Some(token) = ctx else { return Ok(early) };
        self.node.read_index(token.clone());
        if !self.node.has_ready() {
            return Err(fault("no Ready for fresh data read probe"));
        }
        let mut probe = self.node.ready();
        let msgs = probe.messages();
        if number.checked_add(1) != Some(probe.number())
            || probe.ss().is_some()
            || probe.hs().is_some()
            || probe.must_sync()
            || !probe.snapshot().is_empty()
            || !probe.entries().is_empty()
            || !probe.committed_entries().is_empty()
            || !probe.read_states().is_empty()
            || !probe.persisted_messages().is_empty()
            || msgs.len() != 2
            || msgs[0].to == msgs[1].to
            || !msgs.iter().all(|m| {
                m.get_msg_type() == MessageType::MsgHeartbeat
                    && m.term == self.node.raft.term
                    && m.from == self.spec.peer
                    && m.to != self.spec.peer
                    && self.node.raft.prs().conf().voters().contains(m.to)
                    && m.get_context() == token
                    && m.get_entries().is_empty()
                    && !m.has_snapshot()
            })
        {
            return Err(fault(format!(
                "unexpected read probe Ready after {number}, term {}",
                self.node.raft.term
            )));
        }
        let mut messages = probe.take_messages();
        if inbox.settings.overlap_commit_hint {
            self.restrict_probe_hints(&mut messages);
        }
        early.through = probe.number();
        self.reads.get_mut(&token).unwrap().since = Instant::now();
        self.dispatch(messages, failed);
        self.node.advance_append_async(probe);
        self.overlap.early_rounds += 1;
        self.overlap.early_points += self.reads[&token].waiters.len() as u64;
        early.token = Some(token);
        Ok(early)
    }

    pub(super) async fn apply_progress(&mut self, early: Early) -> DbResult<()> {
        let start = Instant::now();
        for e in early.entries {
            self.apply(e).await?;
        }
        if let Some(token) = early.token {
            let end = Instant::now();
            let reader = self.reads.get_mut(&token).unwrap();
            reader.fence.as_mut().unwrap().applied_at = Some(end);
            self.overlap.early_sync_us +=
                start.saturating_duration_since(reader.since).as_micros() as u64;
            self.overlap.early_apply_us += end.duration_since(start).as_micros() as u64;
        }
        Ok(())
    }

    pub(super) fn record_arrival(&mut self, msg: &Message, at: Instant) {
        if msg.term == self.node.raft.term
            && self.node.raft.prs().conf().voters().contains(msg.from)
            && let Some(reader) = self.reads.get_mut(msg.get_context())
        {
            if let Some(fence) = &mut reader.fence {
                fence.arrival.get_or_insert(at);
            }
            if self.trace_ready
                && let Some(timing) = &reader.timing
            {
                tracing::debug!(target:"simpledb::native_perf",group=self.spec.group.id,
                    round=timing.round,
                    outbound_us=timing.sent.get().map(|t| t.saturating_duration_since(reader.since).as_micros() as u64),
                    transport_us=timing.sent.get().map(|t| at.saturating_duration_since(*t).as_micros() as u64),
                    probe_us=at.saturating_duration_since(reader.since).as_micros() as u64,
                    ack_queue_us=at.elapsed().as_micros() as u64,
                    early=reader.fence.is_some(),"proof response");
            }
        }
    }

    pub(super) fn record_proof(&mut self, reader: &Reader) {
        if self.trace_ready
            && let Some(timing) = &reader.timing
        {
            tracing::debug!(target:"simpledb::native_perf",group=self.spec.group.id, round=timing.round,
                index=reader.index, applied=self.applied, proof_us=reader.since.elapsed().as_micros() as u64,
                "proof delivered");
        }
        let Some(f) = &reader.fence else { return };
        self.overlap.proved_points += reader.waiters.len() as u64;
        if let (Some(arrival), Some(applied)) = (f.arrival, f.applied_at) {
            self.overlap.ack_before_apply += u64::from(arrival < applied);
            let Some(timing) = &reader.timing else { return };
            let Some(&sent) = timing.sent.get() else {
                return;
            };
            self.overlap.timed_rounds += 1;
            let shared = arrival
                .min(applied)
                .saturating_duration_since(sent)
                .as_micros() as u64;
            self.overlap.overlap_us += shared;
            if self.trace_ready {
                tracing::debug!(target:"simpledb::native_perf",group=self.spec.group.id,
                    ready=f.required,round=timing.round,minimum=f.minimum,index=reader.index,overlap_us=shared,
                    waiters=reader.waiters.len(),proof_us=reader.since.elapsed().as_micros() as u64,"overlapped proof");
            }
        }
    }
}
