//! Multi-inflight speculative successor pipeline (up to MAX_INFLIGHT waves in Raft
//! simultaneously, capped at MAX_TOTAL_WAVES per sequencer turn to avoid starving readers).
//! Keeps successor inputs in the FIFO until Raft admits the wave so cancellation is lossless.
use super::*;
use std::collections::{HashMap, VecDeque};

const MAX_INFLIGHT: usize = 2;
const MAX_TOTAL_WAVES: usize = 3;

#[derive(Clone, Copy, Debug)]
pub(super) enum CmdKind {
    Single,
    Wave(usize),
    FastWave { entries: usize, replies: usize },
}

pub(super) struct ReplyPermit {
    pub(super) reply: oneshot::Sender<DbResult<Option<DataReply>>>,
    pub(super) hold: Option<Reservation>,
    pub(super) _bytes: OwnedSemaphorePermit,
    pub(super) _slot: Option<OwnedSemaphorePermit>,
    pub(super) id: Uuid,
    pub(super) fast_write: Option<(u64, u64)>,
}
pub(super) struct Batch {
    pub(super) replies: Vec<ReplyPermit>,
    pub(super) cmd_kinds: Vec<CmdKind>,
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
        let mut stable = results.len() == self.cmd_kinds.len();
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
        for (result, kind) in results.into_iter().zip(self.cmd_kinds) {
            stable &= matches!(&result, Ok(ack) if ack.position.term == self.term);
            match kind {
                CmdKind::FastWave { entries, replies } => {
                    let wave_res: DbResult<Position> =
                        result.as_ref().map_err(Clone::clone).and_then(|ack| {
                            match decode::<DbResult<ResultData>>(&ack.result)?? {
                                ResultData::FastWave(n) if n as usize == entries => {
                                    Ok(ack.position)
                                }
                                _ => Err(crate::cor_err("unexpected packed fast wave reply")),
                            }
                        });
                    match wave_res {
                        Ok(pos) => {
                            let raft_us = self.before.elapsed().as_micros() as u64;
                            for _ in 0..replies {
                                let Some(p) = replies_iter.next() else { break };
                                slot.pipeline.retain_unknown(&result, p.hold);
                                if trace {
                                    tracing::debug!(target:"simpledb::native_perf",tx=%p.id, group=%pos.group, term=pos.term, index=pos.index, width, raft_us,"data receipt");
                                }
                                let out = match p.fast_write {
                                    Some((cts, aff)) => Ok(DataReply::FastWrite(Some((cts, aff)))),
                                    None => Err(crate::cor_err("missing fast write metadata")),
                                };
                                errors += u64::from(out.is_err());
                                let _ = p.reply.send(out.map(Some));
                            }
                        }
                        Err(e) => {
                            for _ in 0..replies {
                                let Some(p) = replies_iter.next() else { break };
                                slot.pipeline.retain_unknown(&result, p.hold);
                                errors += 1;
                                unknown +=
                                    u64::from(matches!(e, DbError::CommitOutcomeUnknown(_)));
                                let _ = p.reply.send(Err(e.clone()));
                            }
                        }
                    }
                }
                CmdKind::Wave(count) => {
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
                                let out = status.map(|s| match p.fast_write {
                                    Some((cts, aff)) => DataReply::FastWrite(Some((cts, aff))),
                                    None => DataReply::Applied(ResultData::Transaction(Box::new(s))),
                                });
                                errors += u64::from(out.is_err());
                                unknown += u64::from(matches!(
                                    out,
                                    Err(DbError::CommitOutcomeUnknown(_))
                                ));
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
                }
                CmdKind::Single => {
                    if let Some(p) = replies_iter.next() {
                        slot.pipeline.retain_unknown(&result, p.hold);
                        let out = result
                            .and_then(|ack| {
                                if trace {
                                    tracing::debug!(target:"simpledb::native_perf",tx=%p.id, group=%ack.position.group, term=ack.position.term, index=ack.position.index, width, raft_us=self.before.elapsed().as_micros() as u64,"data receipt");
                                }
                                decode::<DbResult<ResultData>>(&ack.result)?
                            })
                            .map(|rd| match p.fast_write {
                                Some((cts, aff)) => DataReply::FastWrite(Some((cts, aff))),
                                None => DataReply::Applied(rd),
                            });
                        errors += u64::from(out.is_err());
                        unknown +=
                            u64::from(matches!(out, Err(DbError::CommitOutcomeUnknown(_))));
                        let _ = p.reply.send(out.map(Some));
                    }
                }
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

#[derive(Clone)]
pub(super) struct Prefix {
    base: WaveGuard,
    guarded: bool,
    primary: u64,
    group_uuid: Uuid,
    round: u64,
    epoch: u64,
    schema: u64,
    guard: ClockGuard,
    allow_fast: bool,
    ids: BTreeSet<Uuid>,
    keys: BTreeSet<Bytes>,
    fast_update_keys: BTreeSet<Bytes>,
    wave_overlay: HashMap<Bytes, Option<Bytes>>,
    lsn: u64,
    high: u64,
    bytes: u64,
    low: u64,
}
impl Prefix {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn from_planned(
        base: WaveGuard,
        slot: &Slot,
        guarded: bool,
        term: u64,
        cur: &Frontier,
        planned: &[PlannedItem],
        replies: &[ReplyPermit],
        fast_update_row_keys: &BTreeSet<Bytes>,
        wave_overlay: HashMap<Bytes, Option<Bytes>>,
        lsn: u64,
        high: u64,
        bytes: u64,
        low: u64,
    ) -> Option<Self> {
        let expected_replies: usize = planned
            .iter()
            .map(|item| match item {
                PlannedItem::Fast { entry, .. } => 1 + entry.extra_receipts.len(),
                _ => 1,
            })
            .sum();
        if base.term() != term
            || planned.is_empty()
            || expected_replies != replies.len()
            || cur.closing.is_some()
            || cur.activated.is_none()
            || cur.protected_index == 0
        {
            return None;
        }
        let primary = slot.machine.group_id();
        let group_uuid = slot.machine.group_uuid();
        let guard = match planned.first()? {
            PlannedItem::Fast {
                round,
                epoch,
                schema,
                guard,
                ..
            }
            | PlannedItem::FastBatch {
                round,
                epoch,
                schema,
                guard,
                ..
            } => {
                if *round != cur.round || *epoch != cur.epoch || *schema != cur.schema {
                    return None;
                }
                *guard
            }
            PlannedItem::Step(Step::Start { plan, .. }) => {
                if plan.protocol != Protocol::One
                    || plan.primary != primary
                    || plan.round != cur.round
                    || plan.schema != cur.schema
                    || plan.instance.is_nil()
                    || !plan
                        .participants
                        .get(&primary)
                        .is_some_and(|p| p.group == group_uuid && p.epoch == cur.epoch)
                {
                    return None;
                }
                plan.guard
            }
            _ => return None,
        };
        let allow_fast = !guarded && cur.clock == Some(guard);
        let mut ids = BTreeSet::new();
        let mut keys = BTreeSet::new();
        let mut fast_update_keys = fast_update_row_keys.clone();
        for r in replies {
            if !ids.insert(r.id) {
                return None;
            }
        }
        for item in planned {
            match item {
                PlannedItem::Fast {
                    round,
                    epoch,
                    schema,
                    guard: g,
                    entry,
                    ..
                } => {
                    if *round != cur.round
                        || *epoch != cur.epoch
                        || *schema != cur.schema
                        || *g != guard
                        || entry.instance.is_nil()
                    {
                        return None;
                    }
                    if let Some(rk) = &entry.row_key {
                        if fast_update_row_keys.contains(rk) {
                            fast_update_keys.insert(rk.clone());
                        } else {
                            keys.insert(rk.clone());
                        }
                    }
                    if !entry.receipt_key.is_empty() {
                        keys.insert(entry.receipt_key.clone());
                    }
                    for (erk, _) in &entry.extra_receipts {
                        if !erk.is_empty() {
                            keys.insert(erk.clone());
                        }
                    }
                }
                PlannedItem::FastBatch {
                    round,
                    epoch,
                    schema,
                    guard: g,
                    instance,
                    rows,
                    extra_writes,
                    receipt_key,
                    ..
                } => {
                    if *round != cur.round
                        || *epoch != cur.epoch
                        || *schema != cur.schema
                        || *g != guard
                        || instance.is_nil()
                    {
                        return None;
                    }
                    for (rk, _) in rows {
                        if fast_update_row_keys.contains(rk) {
                            return None;
                        }
                        keys.insert(rk.clone());
                    }
                    for (ek, _) in extra_writes {
                        if fast_update_row_keys.contains(ek) {
                            return None;
                        }
                        keys.insert(ek.clone());
                    }
                    if !receipt_key.is_empty() {
                        keys.insert(receipt_key.clone());
                    }
                }
                PlannedItem::Step(Step::Start { plan, writes, .. }) => {
                    if plan.protocol != Protocol::One
                        || plan.guard != guard
                        || plan.primary != primary
                        || plan.round != cur.round
                        || plan.schema != cur.schema
                        || plan.instance.is_nil()
                        || !plan
                            .participants
                            .get(&primary)
                            .is_some_and(|p| p.group == group_uuid && p.epoch == cur.epoch)
                    {
                        return None;
                    }
                    for op in writes {
                        let k = op.key();
                        if fast_update_row_keys.contains(k) {
                            fast_update_keys.insert(k.clone());
                        } else {
                            keys.insert(k.clone());
                        }
                    }
                }
                _ => return None,
            }
        }
        if keys.iter().any(|k| fast_update_keys.contains(k)) {
            return None;
        }
        Some(Self {
            base,
            guarded,
            primary,
            group_uuid,
            round: cur.round,
            epoch: cur.epoch,
            schema: cur.schema,
            guard,
            allow_fast,
            ids,
            keys,
            fast_update_keys,
            wave_overlay,
            lsn,
            high,
            bytes,
            low,
        })
    }
    fn all_write_keys(&self) -> BTreeSet<Bytes> {
        self.keys
            .iter()
            .chain(self.fast_update_keys.iter())
            .cloned()
            .collect()
    }
    fn can_add_std(&self, slot: &Slot, w: &Work) -> bool {
        if w.fast_op.is_some() || w.raw_action.is_some() {
            return false;
        }
        let Step::Start { plan, writes, .. } = &w.step else {
            return false;
        };
        // Each plan validates its own instance against the replicated gates.
        // Revocation, DDL and Close cannot cross the held group sequencer.
        w.guarded == self.guarded
            && w.term == self.base.term()
            && !w.reply.is_closed()
            && plan.protocol == Protocol::One
            && plan.guard == self.guard
            && plan.primary == self.primary
            && plan.round == self.round
            && plan.schema == self.schema
            && !plan.instance.is_nil()
            && plan
                .participants
                .get(&self.primary)
                .is_some_and(|p| p.group == self.group_uuid && p.epoch == self.epoch)
            && !self.ids.contains(&plan.id)
            && slot.machine.transaction_status(plan.id).is_none()
            && !slot.machine.has_write_intent(writes)
            && writes
                .iter()
                .all(|op| !self.keys.contains(op.key()) && !self.fast_update_keys.contains(op.key()))
    }
    fn can_add_fast(&self, slot: &Slot, w: &Work) -> bool {
        let Some(fop) = &w.fast_op else {
            return false;
        };
        if !self.allow_fast
            || w.guarded
            || w.term != self.base.term()
            || w.reply.is_closed()
            || self.ids.contains(&w.fast_id)
            || slot.machine.transaction_status(w.fast_id).is_some()
        {
            return false;
        }
        if fop.schema() != self.schema {
            return false;
        }
        let rck = fop.receipt_key();
        if !rck.is_empty() && (self.keys.contains(rck) || self.fast_update_keys.contains(rck)) {
            return false;
        }
        if fop.is_atomic_update() {
            let rk = fop.single_row_key().expect("row key");
            // Multiple AtomicUpdates on the same hot key fold sequentially across waves via
            // `wave_overlay` with zero OCC conflicts!
            !self.keys.contains(rk)
        } else {
            !fop.any_row_key(|rk| self.keys.contains(rk) || self.fast_update_keys.contains(rk))
        }
    }
}

struct Candidate {
    start: Instant,
    commands: Vec<Vec<u8>>,
    cmd_kinds: Vec<CmdKind>,
    items: Vec<(Reservation, Option<(u64, u64)>)>,
    keys: BTreeSet<Bytes>,
    low: u64,
}
impl Worker {
    async fn successor(
        &self,
        slot: &Slot,
        data: &Data,
        pending: &mut Collector,
        base_state: &Prefix,
    ) -> Option<(Candidate, Prefix)> {
        if slot.pipeline.waiting() {
            return None;
        }
        // Do not split a guarded burst into singleton Raft appends. This
        // future races the predecessor's completion, so sparse traffic pays no
        // extra wait. A partial cohort remains in FIFO order for the next wave.
        let minimum = if base_state.guarded { 2 } else { 1 };
        while pending.buffer.len() < minimum {
            let w = pending.rx.recv().await?;
            pending.buffer.push_back(w);
            if slot.pipeline.waiting() {
                return None;
            }
        }
        // While predecessor is syncing in Raft, align successor packing with the shared WAL
        // `sync::Lane` (up to 16 items until `fdatasync` completes or 1ms cap), or spend 180us
        // collecting up to 8 items when the journal is idle. Racing `head_finish` in `drain`'s
        // `tokio::select!` ensures 0us extra wait if Wave 1 completes earlier.
        let first_is_batch = pending
            .buffer
            .front()
            .and_then(|w| w.fast_op.as_ref())
            .is_some_and(FastWriteOp::is_insert_batch);
        if !base_state.guarded && !first_is_batch && self.width > 1 {
            let sync_target = 32.min(self.width);
            if self.peer.journal_syncing() && pending.buffer.len() < sync_target {
                let idle = self.peer.wait_journal_idle();
                tokio::pin!(idle);
                let deadline = tokio::time::sleep(Duration::from_micros(350));
                tokio::pin!(deadline);
                while pending.buffer.len() < sync_target && !slot.pipeline.waiting() {
                    tokio::select! {
                        biased;
                        _ = &mut idle => break,
                        _ = &mut deadline => break,
                        w = pending.rx.recv() => match w {
                            Some(w) => pending.buffer.push_back(w),
                            None => break,
                        }
                    }
                }
                if slot.pipeline.waiting() {
                    return None;
                }
            } else if pending.buffer.len() < 8 && pending.rx.is_empty() {
                let target = 8.min(self.width);
                let deadline = tokio::time::Instant::now() + Duration::from_micros(180);
                while pending.buffer.len() < target && !slot.pipeline.waiting() {
                    let now = tokio::time::Instant::now();
                    if now >= deadline {
                        break;
                    }
                    match tokio::time::timeout(deadline - now, pending.rx.recv()).await {
                        Ok(Some(w)) => pending.buffer.push_back(w),
                        Ok(None) | Err(_) => break,
                    }
                }
                if slot.pipeline.waiting() {
                    return None;
                }
            }
        }
        let mut state = base_state.clone();
        let start = Instant::now();
        let now_ms = simpledb_common::now_unix_ms();
        let mut planned_items: Vec<PlannedItem> = Vec::new();
        let mut candidate = Candidate {
            start,
            commands: Vec::new(),
            cmd_kinds: Vec::new(),
            items: Vec::new(),
            keys: BTreeSet::new(),
            low: u64::MAX,
        };
        let m = &slot.machine;
        let mut reserve_budget = data.wave_budget(&self.dr, &self.path).ok();
        let mut fold_slots: HashMap<Bytes, usize> = HashMap::new();
        let mut fold_hdr: Option<(u64, u64, u64, ClockGuard)> = None;
        // Parallel prefetch of distinct queued single-row fast write keys not yet in wave_overlay.
        let prefetch_vis_ts = m.cursor().visible_ts;
        let mut prefetched: HashMap<Bytes, Option<Bytes>> = HashMap::new();
        {
            let mut seen_ins: BTreeSet<Bytes> = BTreeSet::new();
            let mut ins_keys: Vec<Bytes> = Vec::new();
            let mut seen_upd: BTreeSet<Bytes> = BTreeSet::new();
            let mut upd_keys: Vec<Bytes> = Vec::new();
            for w in pending.buffer.iter().take(self.width) {
                if let Some(ref fop) = w.fast_op
                    && let Some(rk) = fop.single_row_key()
                    && !state.wave_overlay.contains_key(rk)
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
        for i in 0..self.width {
            if i == pending.buffer.len() {
                let Ok(w) = pending.rx.try_recv() else { break };
                pending.buffer.push_back(w);
            }
            let w = &pending.buffer[i];
            if w.queued.elapsed() > Duration::from_secs(5) {
                break;
            }
            if let Some(fop) = &w.fast_op {
                if !state.can_add_fast(slot, w) {
                    break;
                }
                let min_ts = fop.min_ts();
                if let FastWriteOp::InsertBatch {
                    tenant,
                    instance,
                    schema: schema_ver,
                    rows,
                    extra_writes,
                    receipt_key,
                    receipt_val,
                    ..
                } = fop
                {
                    if rows.is_empty() || rows.len() > 4096 || extra_writes.len() > 16_384 {
                        break;
                    }
                    let mut check_keys: Vec<&[u8]> =
                        Vec::with_capacity(rows.len() + extra_writes.len() + 1);
                    for (rk, _) in rows {
                        check_keys.push(rk.as_ref());
                    }
                    for (ek, _) in extra_writes {
                        check_keys.push(ek.as_ref());
                    }
                    if !receipt_key.is_empty() {
                        check_keys.push(receipt_key.as_ref());
                    }
                    let Some((round, epoch, visible_ts, guard)) =
                        m.check_fast_write_gate(*instance, *schema_ver, min_ts, &check_keys)
                    else {
                        break;
                    };
                    if round != state.round || epoch != state.epoch || guard != state.guard {
                        break;
                    }
                    let Ok(commit_ts) =
                        guard.next_commit(state.high.max(m.max_read()).max(min_ts))
                    else {
                        break;
                    };
                    let mut to_probe: Vec<&[u8]> = Vec::with_capacity(rows.len());
                    let mut dup = false;
                    for (rk, _) in rows {
                        if let Some(ov) = state.wave_overlay.get(rk) {
                            if ov.is_some() {
                                dup = true;
                                break;
                            }
                        } else {
                            to_probe.push(rk.as_ref());
                        }
                    }
                    if dup {
                        break;
                    }
                    if !to_probe.is_empty() {
                        match m.any_live_row_exists(&to_probe, visible_ts).await {
                            Ok(false) => {}
                            _ => break,
                        }
                    }
                    let incoming: u64 = rows
                        .iter()
                        .chain(extra_writes.iter())
                        .map(|(k, v)| (k.len() + v.len()) as u64)
                        .sum::<u64>()
                        .saturating_add((receipt_key.len() + receipt_val.len()) as u64);
                    let Some(next_bytes) = state.bytes.checked_add(incoming) else {
                        break;
                    };
                    let Some(next_lsn) = state.lsn.checked_add(1) else {
                        break;
                    };
                    let Ok(hold) = (if let Some(ref mut wb) = reserve_budget {
                        data.reserve_in_wave(slot, &self.dr, &self.path, wb, incoming, state.bytes)
                    } else {
                        data.reserve(slot, &self.dr, &self.path, incoming, state.bytes)
                    }) else {
                        break;
                    };
                    for (rk, rv) in rows {
                        candidate.keys.insert(rk.clone());
                        state.keys.insert(rk.clone());
                        state.wave_overlay.insert(rk.clone(), Some(rv.clone()));
                    }
                    for (ek, ev) in extra_writes {
                        candidate.keys.insert(ek.clone());
                        state.keys.insert(ek.clone());
                        state.wave_overlay.insert(ek.clone(), Some(ev.clone()));
                    }
                    if !receipt_key.is_empty() {
                        candidate.keys.insert(receipt_key.clone());
                        state.keys.insert(receipt_key.clone());
                    }
                    state.ids.insert(w.fast_id);
                    let item = PlannedItem::FastBatch {
                        round,
                        epoch,
                        schema: *schema_ver,
                        guard,
                        expected_lsn: state.lsn,
                        created_ms: now_ms,
                        tenant: *tenant,
                        instance: *instance,
                        commit_ts,
                        rows: rows.clone(),
                        extra_writes: extra_writes.clone(),
                        receipt_key: receipt_key.clone(),
                        receipt_val: receipt_val.clone(),
                    };
                    let aff = rows.len() as u64;
                    state.lsn = next_lsn;
                    state.high = commit_ts;
                    state.bytes = next_bytes;
                    candidate.low = candidate.low.min(commit_ts);
                    fold_slots.clear();
                    fold_hdr = None;
                    planned_items.push(item);
                    candidate.items.push((hold, Some((commit_ts, aff))));
                    continue;
                }
                let (tenant, instance, schema_ver, row_key, receipt_key) = match fop {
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
                    } => (*tenant, *instance, *schema, row_key.clone(), receipt_key.clone()),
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
                    break;
                };
                if round != state.round || epoch != state.epoch || guard != state.guard {
                    break;
                }
                let Ok(commit_ts) = guard.next_commit(state.high.max(m.max_read()).max(min_ts))
                else {
                    break;
                };
                let (row_pair, receipt_val, incoming, affected, next_overlay, foldable_update) =
                    match fop {
                        FastWriteOp::Insert {
                            row_key,
                            row_val,
                            receipt_key,
                            receipt_val,
                            ..
                        } => {
                            let exists = match state.wave_overlay.get(row_key) {
                                Some(v) => v.is_some(),
                                None if visible_ts == prefetch_vis_ts
                                    && prefetched.contains_key(row_key) =>
                                {
                                    prefetched[row_key].is_some()
                                }
                                None => match m.any_live_row_exists(&[row_key.as_ref()], visible_ts).await {
                                    Ok(v) => v,
                                    Err(_) => break,
                                },
                            };
                            if exists {
                                break;
                            }
                            let incoming = (row_key.len()
                                + row_val.len()
                                + receipt_key.len()
                                + receipt_val.len()) as u64;
                            (
                                Some((row_key.clone(), row_val.clone())),
                                receipt_val.clone(),
                                incoming,
                                1u64,
                                Some((row_key.clone(), Some(row_val.clone()))),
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
                            let cur_val = match state.wave_overlay.get(row_key) {
                                Some(v) => v.clone(),
                                None if visible_ts == prefetch_vis_ts
                                    && prefetched.contains_key(row_key) =>
                                {
                                    prefetched[row_key].clone()
                                }
                                None => match m.read_live_row(row_key, visible_ts).await {
                                    Ok(v) => v,
                                    Err(_) => break,
                                },
                            };
                            match cur_val {
                                None => {
                                    let incoming = (receipt_key.len() + receipt_val.len()) as u64;
                                    (None, receipt_val.clone(), incoming, 0u64, None, false)
                                }
                                Some(old_bytes) => {
                                    let Ok(Some(new_bytes)) =
                                        simpledb_common::codec::patch_encoded_row(
                                            &old_bytes,
                                            *expected_cols as usize,
                                            patches,
                                        )
                                    else {
                                        break;
                                    };
                                    let incoming = (row_key.len()
                                        + new_bytes.len()
                                        + receipt_key.len()
                                        + receipt_val.len())
                                        as u64;
                                    (
                                        Some((row_key.clone(), new_bytes.clone())),
                                        receipt_val.clone(),
                                        incoming,
                                        1u64,
                                        Some((row_key.clone(), Some(new_bytes))),
                                        true,
                                    )
                                }
                            }
                        }
                        FastWriteOp::InsertBatch { .. } => unreachable!(),
                    };
                let hdr_key = (round, epoch, schema_ver, guard);
                if fold_hdr != Some(hdr_key) {
                    fold_slots.clear();
                    fold_hdr = Some(hdr_key);
                }
                if foldable_update
                    && let Some((ref rk, ref rv)) = row_pair
                    && let Some(&slot_idx) = fold_slots.get(rk)
                    && let Some(PlannedItem::Fast { entry, .. }) = planned_items.get_mut(slot_idx)
                    && entry.tenant == tenant
                    && entry.instance == instance
                    && entry.row_key.as_ref() == Some(rk)
                    && min_ts < entry.commit_ts
                    && entry.extra_receipts.len() < 256
                {
                    let prev_len = entry.row_val.as_ref().map_or(0, Bytes::len);
                    let delta_bytes = (receipt_key.len() + receipt_val.len()) as u64
                        + rv.len().saturating_sub(prev_len) as u64;
                    let Some(next_bytes) = state.bytes.checked_add(delta_bytes) else {
                        break;
                    };
                    let Ok(hold) = (if let Some(ref mut wb) = reserve_budget {
                        data.reserve_in_wave(slot, &self.dr, &self.path, wb, delta_bytes, state.bytes)
                    } else {
                        data.reserve(slot, &self.dr, &self.path, delta_bytes, state.bytes)
                    }) else {
                        break;
                    };
                    let shared_ts = entry.commit_ts;
                    entry.row_val = Some(rv.clone());
                    entry
                        .extra_receipts
                        .push((receipt_key.clone(), receipt_val));
                    if !receipt_key.is_empty() {
                        candidate.keys.insert(receipt_key.clone());
                        state.keys.insert(receipt_key);
                    }
                    state.ids.insert(w.fast_id);
                    state.fast_update_keys.insert(row_key);
                    if let Some((k, v)) = next_overlay {
                        state.wave_overlay.insert(k, v);
                    }
                    state.bytes = next_bytes;
                    candidate.items.push((hold, Some((shared_ts, affected))));
                    continue;
                }
                let Some(next_bytes) = state.bytes.checked_add(incoming) else {
                    break;
                };
                let Some(next_lsn) = state.lsn.checked_add(1) else {
                    break;
                };
                let Ok(hold) = (if let Some(ref mut wb) = reserve_budget {
                    data.reserve_in_wave(slot, &self.dr, &self.path, wb, incoming, state.bytes)
                } else {
                    data.reserve(slot, &self.dr, &self.path, incoming, state.bytes)
                }) else {
                    break;
                };
                if let Some((ref rk, _)) = row_pair {
                    candidate.keys.insert(rk.clone());
                }
                if !receipt_key.is_empty() {
                    candidate.keys.insert(receipt_key.clone());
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
                    expected_lsn: state.lsn,
                    created_ms: now_ms,
                    entry: FastWaveEntry {
                        tenant,
                        instance,
                        commit_ts,
                        row_key: row_key_opt,
                        row_val: row_val_opt,
                        receipt_key: receipt_key.clone(),
                        receipt_val,
                        extra_receipts: Vec::new(),
                    },
                };
                state.ids.insert(w.fast_id);
                if !receipt_key.is_empty() {
                    state.keys.insert(receipt_key);
                }
                if foldable_update {
                    fold_slots.insert(row_key.clone(), planned_items.len());
                }
                if fop.is_atomic_update() {
                    state.fast_update_keys.insert(row_key);
                } else {
                    state.keys.insert(row_key);
                }
                if let Some((k, v)) = next_overlay {
                    state.wave_overlay.insert(k, v);
                }
                state.lsn = next_lsn;
                state.high = commit_ts;
                state.bytes = next_bytes;
                candidate.low = candidate.low.min(commit_ts);
                planned_items.push(item);
                candidate.items.push((hold, Some((commit_ts, affected))));
                continue;
            }
            if !state.can_add_std(slot, w) || (w.guarded && !w.covered_insert(&m.cursor())) {
                break;
            }
            let mut step = w.step.clone();
            if let Some(key) = &w.absent {
                let before = Instant::now();
                if m.validate_insert(&mut step, key, w.probe.as_ref())
                    .await
                    .is_err()
                {
                    break;
                }
                let mut stats = slot.pipeline.metrics.lock();
                stats.conditional += 1;
                stats.condition_us += before.elapsed().as_micros() as u64;
            } else if !w.absent_many.is_empty() {
                let before = Instant::now();
                if m.validate_batch_insert(&mut step, &w.absent_many)
                    .await
                    .is_err()
                {
                    break;
                }
                let mut stats = slot.pipeline.metrics.lock();
                stats.conditional += 1;
                stats.condition_us += before.elapsed().as_micros() as u64;
            } else if m
                .validate_transaction_with_probe(&mut step, w.write_probe.as_ref())
                .await
                .is_err()
            {
                break;
            }
            let Step::Start {
                writes,
                plan,
                expected_lsn,
                min_commit,
            } = &mut step
            else {
                break;
            };
            let incoming = writes.iter().map(|op| op.approx_bytes() as u64).sum::<u64>();
            let Some(next_bytes) = state.bytes.checked_add(incoming) else {
                break;
            };
            let Some(next_lsn) = state.lsn.checked_add(1) else {
                break;
            };
            let Some(prev_min) = min_commit.checked_sub(1) else {
                break;
            };
            let Ok(next_commit) = plan
                .guard
                .next_commit(prev_min.max(state.high).max(m.max_read()))
            else {
                break;
            };
            let Ok(hold) = (if let Some(ref mut wb) = reserve_budget {
                data.reserve_in_wave(slot, &self.dr, &self.path, wb, incoming, state.bytes)
            } else {
                data.reserve(slot, &self.dr, &self.path, incoming, state.bytes)
            }) else {
                break;
            };
            *expected_lsn = state.lsn;
            *min_commit = next_commit;
            state.ids.insert(plan.id);
            for op in writes.iter() {
                let k = op.key().clone();
                state.keys.insert(k.clone());
                candidate.keys.insert(k);
            }
            state.lsn = next_lsn;
            state.high = next_commit;
            state.bytes = next_bytes;
            candidate.low = candidate.low.min(next_commit);
            fold_slots.clear();
            fold_hdr = None;
            planned_items.push(PlannedItem::Step(step));
            candidate.items.push((hold, None));
        }
        if candidate.items.len() < minimum
            || slot.pipeline.waiting()
            || !self.peer.is_leader_fast()
            || self.peer.current_term() != state.base.term()
        {
            return None;
        }
        let term = state.base.term();
        let balanced = self.dr.mode == simpledb_common::native::Mode::Balanced;
        let (commands, cmd_kinds) = pack_planned(m, term, balanced, planned_items).ok()?;
        candidate.commands = commands;
        candidate.cmd_kinds = cmd_kinds;
        if !self.peer.successor_capacity(
            candidate.commands.len(),
            candidate.commands.iter().map(Vec::len).sum(),
        ) {
            return None;
        }
        Some((candidate, state))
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
        wave_keys: BTreeSet<Bytes>,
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
        let (mut tail, state) = match (admission, state) {
            (Admission::Accepted(tail), Some(s)) if tail.follows(s.base, n_cmds) => (tail, s),
            (adm, opt_state) => {
                let cur = slot.machine.cursor();
                let keys = match opt_state {
                    Some(s) => s.all_write_keys(),
                    None => wave_keys,
                };
                let _window = (self.opts.point
                    && self.dr.mode == simpledb_common::native::Mode::Balanced
                    && matches!(adm, Admission::Accepted(_))
                    && cur.closing.is_none())
                .then(|| {
                    slot.pipeline.points.open(
                        term,
                        0,
                        cur.round,
                        wave.deadline(),
                        keys,
                    )
                });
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
                state.round,
                deadline,
                state.all_write_keys(),
            )
        });
        let mut inflight: VecDeque<(Batch, simpledb_consensus::PendingWave)> =
            VecDeque::with_capacity(MAX_INFLIGHT);
        let mut active_bytes = first.bytes();
        let mut total_waves = 1usize;
        let mut prefix_state: Option<Prefix> = Some(state);
        let mut all_ok = true;
        inflight.push_back((first, wave));

        while let Some((head_batch, head_wave)) = inflight.pop_front() {
            let head_bytes = head_batch.bytes();
            let head_finish = head_wave.finish();
            tokio::pin!(head_finish);
            let mut head_results = None;

            if self.opts.double && slot.pipeline.waiting() && total_waves == 1 {
                slot.pipeline.metrics.lock().priority_yields += 1;
            }

            while self.opts.double
                && !slot.pipeline.waiting()
                && (1 + inflight.len()) < MAX_INFLIGHT
                && total_waves < MAX_TOTAL_WAVES
                && prefix_state.is_some()
            {
                let cur_prefix = prefix_state.as_ref().unwrap();
                let candidate = tokio::select! {
                    biased;
                    results = &mut head_finish => {
                        head_results = Some(results);
                        break;
                    }
                    b = self.successor(slot, data, pending, cur_prefix) => b,
                };
                let Some((b, next_state)) = candidate else {
                    prefix_state = None;
                    break;
                };
                if slot.pipeline.waiting()
                    || !window
                        .as_ref()
                        .is_none_or(|w| w.extend_keys(&b.keys, b.low, &slot.machine))
                {
                    prefix_state = None;
                    break;
                }
                let before = Instant::now();
                let n_next_cmds = b.commands.len();
                let Ok(mut next_wave) = self.peer.submit_wave(b.commands, Some(tail)) else {
                    prefix_state = None;
                    break;
                };
                let admitted = next_wave.admission().await;
                if matches!(admitted, Admission::Uncertain) {
                    window.take();
                }
                if matches!(admitted, Admission::Stale) {
                    slot.pipeline.metrics.lock().prefix_fallbacks += 1;
                    if guard.is_some() {
                        let count = b.items.len() as u64;
                        let mut stats = slot.pipeline.metrics.lock();
                        stats.requests += count;
                        stats.guard_fallbacks += count;
                        stats.errors += count;
                        drop(stats);
                        for _ in b.items {
                            let w = pending.buffer.pop_front().expect("retained candidate");
                            let _ = w.reply.send(Ok(None));
                        }
                    }
                    prefix_state = None;
                    break;
                }
                // Even a partial append owns its requests until their
                // individual outcomes arrive. Never resubmit this FIFO.
                let mut replies = Vec::with_capacity(b.items.len());
                {
                    let mut stats = slot.pipeline.metrics.lock();
                    stats.successors += 1;
                    if guard.is_some() {
                        stats.guarded += b.items.len() as u64;
                    }
                    for (hold, fast_write) in b.items {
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
                            fast_write,
                        });
                    }
                    let next_bytes = replies
                        .iter()
                        .map(|p| p._bytes.num_permits() as u64)
                        .sum::<u64>();
                    active_bytes = active_bytes.saturating_add(next_bytes);
                    let inflight_now = (2 + inflight.len()) as u64;
                    stats.peak_inflight_batches = stats.peak_inflight_batches.max(inflight_now);
                    stats.peak_inflight_bytes = stats.peak_inflight_bytes.max(active_bytes);
                }
                inflight.push_back((
                    Batch {
                        start: b.start,
                        before,
                        replies,
                        cmd_kinds: b.cmd_kinds,
                        term,
                    },
                    next_wave,
                ));
                total_waves += 1;
                match admitted {
                    Admission::Accepted(new_tail) if new_tail.follows_tail(tail, n_next_cmds) => {
                        tail = new_tail;
                        prefix_state = Some(next_state);
                    }
                    _ => {
                        prefix_state = None;
                        break;
                    }
                }
            }

            let results = match head_results {
                Some(r) => r,
                None => {
                    pending
                        .collect_until(
                            head_finish,
                            self.width,
                            self.opts.prepare && inflight.is_empty(),
                            slot,
                        )
                        .await
                }
            };
            active_bytes = active_bytes.saturating_sub(head_bytes);
            let ok = head_batch.complete(slot, results, self.opts.trace);
            all_ok &= ok;
            if !ok {
                window.take();
                prefix_state = None;
            }
        }
        if all_ok {
            *seen = term;
        }
    }
}
