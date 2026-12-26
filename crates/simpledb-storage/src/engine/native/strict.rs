//! Strict incremental backup. Every chosen end is a committed physical position.
//! If any cross-group decision is incomplete, cut *before* that decision on
//! every participant. The remaining prewrites are real archive data, not results.
use super::*;
use std::collections::{BTreeSet, VecDeque};
use transaction::{Prepared, Protocol, Status};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Prewrite {
    pub primary: u64,
    pub receipt: Prepared,
    /// `true` iff this prepared record uses `Protocol::AsyncOneRtt`, which commits
    /// once all participants prepare without a separate coordinator verdict record.
    /// Such prepares MUST NEVER remain unsettled in `Selection.open` (BUG-C1).
    #[serde(default)]
    pub async_1rtt: bool,
}
pub type Open = BTreeMap<(u64, Uuid), Prewrite>;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Decision {
    tx: Uuid,
    primary: u64,
    members: Vec<u64>,
    applied: Applied,
    commit: Option<u64>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
enum Event {
    Local,
    Prepare(Prewrite),
    Decision(Decision, bool),
    // Multiple disjoint transaction steps packed into one `Action::Wave` Raft index.
    Wave(Vec<Event>),
    // Catalog changes require an atomic M + all-D cut.
    Catalog,
    // Sticky journal overflow marker storing the highest Raft index dropped behind it.
    // Appended at the end of `Event` so bincode decoding of existing snapshots remains compatible.
    Overflow(u64),
}
impl Event {
    fn needs_cut(&self, round: u64) -> bool {
        match self {
            Self::Decision(d, _) => d.applied.round != round,
            Self::Catalog | Self::Overflow(_) => true,
            Self::Wave(evs) => evs.iter().any(|e| e.needs_cut(round)),
            Self::Local | Self::Prepare(_) => false,
        }
    }
    fn blocks_incremental(&self) -> bool {
        match self {
            Self::Catalog | Self::Overflow(_) => true,
            Self::Wave(evs) => evs.iter().any(Self::blocks_incremental),
            _ => false,
        }
    }
    fn is_local_or_prepare(&self) -> bool {
        match self {
            Self::Local => true,
            Self::Prepare(p) => !p.async_1rtt,
            Self::Wave(evs) => evs.iter().all(Self::is_local_or_prepare),
            Self::Decision(_, _) | Self::Catalog | Self::Overflow(_) => false,
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
struct Mark {
    at: Position,
    lsn: u64,
    event: Event,
}
const MAX_JOURNAL_MARKS: usize = 65536;
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(super) struct Journal(BTreeMap<u64, Mark>);
impl Journal {
    fn has_overflow(&self) -> bool {
        self.0
            .last_key_value()
            .is_some_and(|(_, m)| matches!(m.event, Event::Overflow(_)))
    }
    fn add(&mut self, at: Position, lsn: u64, event: Event) {
        if self.has_overflow() {
            if let Some(mut entry) = self.0.last_entry() {
                let m = entry.get_mut();
                if let Event::Overflow(last_dropped) = &mut m.event {
                    *last_dropped = (*last_dropped).max(at.index);
                }
                m.lsn = lsn;
            }
            return;
        }
        if let Some(existing) = self.0.get_mut(&at.index) {
            existing.lsn = lsn;
            match (&mut existing.event, event) {
                (Event::Local, ev) => existing.event = ev,
                (_, Event::Local) => {}
                (Event::Wave(list), Event::Wave(more)) => list.extend(more),
                (Event::Wave(list), ev) => list.push(ev),
                (prev, ev) => {
                    let first = std::mem::replace(prev, Event::Local);
                    *prev = Event::Wave(vec![first, ev]);
                }
            }
        } else if self.0.len() + 1 < MAX_JOURNAL_MARKS {
            self.0.insert(at.index, Mark { at, lsn, event });
        } else {
            // Reserve the final slot for a sticky overflow barrier so later marks
            // cannot insert past a dropped index after partial `published()` calls.
            self.0.insert(
                at.index,
                Mark {
                    at,
                    lsn,
                    event: Event::Overflow(at.index),
                },
            );
        }
    }
    pub(super) fn published(&mut self, through: u64) {
        let mut carried_overflow = None;
        while self.0.first_key_value().is_some_and(|(i, _)| *i <= through) {
            let (_, mark) = self.0.pop_first().unwrap();
            if let Event::Overflow(last_dropped) = mark.event
                && last_dropped > through
            {
                carried_overflow = Some((mark, last_dropped));
            }
        }
        if let Some((mut mark, last_dropped)) = carried_overflow {
            // Preserve the sticky barrier when writes beyond `through` (e.g. next-round
            // writes arriving between Seal and Protect) were dropped while overflowed.
            let anchor = through.saturating_add(1);
            mark.at.index = anchor;
            mark.event = Event::Overflow(last_dropped);
            self.0.insert(anchor, mark);
        }
    }
    pub(super) fn local(&mut self, at: Position, lsn: u64) {
        self.add(at, lsn, Event::Local)
    }
    pub(super) fn catalog(&mut self, at: Position, lsn: u64) {
        self.add(at, lsn, Event::Catalog)
    }
    pub(super) fn record(&mut self, at: Position, lsn: u64, s: &Status) {
        let p = s.plan();
        let event = match s {
            Status::Prepared(_, w) => Event::Prepare(Prewrite {
                primary: p.primary,
                receipt: w.clone(),
                async_1rtt: p.protocol == Protocol::AsyncOneRtt,
            }),
            Status::Final {
                verdict,
                local,
                complete,
                ..
            } if p.protocol != Protocol::One
                && (local.position == at || local.position == verdict.applied.position) =>
            {
                Event::Decision(
                    Decision {
                        tx: p.id,
                        primary: p.primary,
                        members: p.participants.keys().copied().collect(),
                        applied: verdict.applied.clone(),
                        commit: verdict.commit,
                    },
                    *complete,
                )
            }
            // One phase writes and repeated Resolve acknowledgments have no new dependency.
            _ => Event::Local,
        };
        self.add(at, lsn, event)
    }
    pub(super) fn full(&self) -> bool {
        self.0.len() + 1 >= MAX_JOURNAL_MARKS || self.has_overflow()
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Window {
    marks: Vec<Mark>,
    pub needs_cut: bool,
    pub installed: u64,
}
impl Window {
    pub fn is_empty(&self) -> bool {
        self.marks.is_empty()
    }
    pub fn len(&self) -> usize {
        self.marks.len()
    }
}
impl DataMachine {
    /// Replay may still have old marks because the real Protect entry followed
    /// the previous root. Use the verified previous boundary, never local time.
    pub fn strict_window(&self, after: u64, round: u64) -> R<Window> {
        let a = self.active.read();
        let s = &a.state;
        if s.cursor.round != round
            || s.cursor.closing.is_some()
            || after < s.cursor.protected_index
        {
            return Err(E::WriterFenced);
        }
        if s.strict.full() {
            return Ok(Window {
                marks: Vec::new(),
                needs_cut: true,
                installed: s.cursor.protected_index,
            });
        }
        let mut marks = Vec::new();
        let mut needs_cut = false;
        for (_, m) in s
            .strict
            .0
            .range((std::ops::Bound::Excluded(after), std::ops::Bound::Unbounded))
        {
            // A delayed rollback from a previously sealed round cannot
            // form a same-round delta. Reconcile the complete global cut
            // instead of waiting forever for an already archived partner.
            if m.event.needs_cut(round) || marks.len() == 16_384 {
                needs_cut = true;
                break;
            }
            marks.push(m.clone());
        }
        // If an upgraded/restored volume had unarchived writes predating incremental
        // journal tracking, fall back cleanly to a full sealed cut once.
        if marks.is_empty() && s.cursor.last_business > after {
            needs_cut = true;
        }
        Ok(Window {
            marks,
            needs_cut,
            installed: s.cursor.protected_index,
        })
    }
    pub fn strict_target(&self, after: u64, round: u64, end: Position, lsn: u64) -> R<()> {
        let a = self.active.read();
        let s = &a.state;
        if s.cursor.round != round
            || s.cursor.closing.is_some()
            || after < s.cursor.protected_index
            || after >= end.index
            || !s
                .strict
                .0
                .get(&end.index)
                .is_some_and(|m| m.at == end && m.lsn == lsn)
            || s.strict
                .0
                .range((after + 1)..=end.index)
                .any(|(_, m)| m.event.blocks_incremental())
        {
            return Err(E::WriterFenced);
        }
        Ok(())
    }
    pub fn outstanding_prepares(&self) -> Open {
        self.unfinished()
            .into_iter()
            .filter_map(|s| match s {
                Status::Prepared(p, w) => Some((
                    (self.group.id, p.id),
                    Prewrite {
                        primary: p.primary,
                        receipt: w,
                        async_1rtt: p.protocol == Protocol::AsyncOneRtt,
                    },
                )),
                _ => None,
            })
            .collect()
    }
    pub fn waiting_for_publication(&self, ts: u64) -> bool {
        self.mode == Mode::Strict
            && self
                .active
                .read()
                .state
                .pending
                .values()
                .any(|p| p.ts <= ts)
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Selection {
    pub ends: BTreeMap<u64, (Position, u64)>,
    pub open: Open,
    pub trimmed_async_1rtt: bool,
}
#[derive(Default)]
struct TxInfo<'a> {
    decision: Option<&'a Decision>,
    dec_first: BTreeMap<u64, usize>,
    dec_complete: BTreeMap<u64, usize>,
    preps: BTreeMap<u64, (usize, &'a Prewrite)>,
}

fn index_event<'a>(
    ev: &'a Event,
    id: u64,
    mark_idx: usize,
    mark_at: Position,
    prior: Option<&Open>,
    txs: &mut BTreeMap<Uuid, TxInfo<'a>>,
    mark_txs: &mut Vec<Uuid>,
) -> R<()> {
    match ev {
        Event::Local => Ok(()),
        Event::Catalog | Event::Overflow(_) => Err(E::WriterFenced),
        Event::Prepare(p) => {
            if p.receipt.applied.position != mark_at
                || prior.is_some_and(|o| o.contains_key(&(id, p.receipt.id)))
            {
                return Err(cor("inconsistent Strict prewrite"));
            }
            let info = txs.entry(p.receipt.id).or_default();
            if info.preps.insert(id, (mark_idx, p)).is_some() {
                return Err(cor("inconsistent Strict prewrite"));
            }
            mark_txs.push(p.receipt.id);
            Ok(())
        }
        Event::Decision(d, complete) => {
            let info = txs.entry(d.tx).or_default();
            if info.decision.is_some_and(|v| v != d)
                || !d.members.contains(&id)
                || (d.primary == id && !*complete && d.applied.position != mark_at)
            {
                return Err(cor("incompatible Strict decision"));
            }
            info.decision = Some(d);
            info.dec_first.entry(id).or_insert(mark_idx);
            if *complete {
                info.dec_complete.entry(id).or_insert(mark_idx);
            }
            mark_txs.push(d.tx);
            Ok(())
        }
        Event::Wave(evs) => {
            for sub in evs {
                index_event(sub, id, mark_idx, mark_at, prior, txs, mark_txs)?;
            }
            Ok(())
        }
    }
}

/// Select the greatest closed set of available prefixes. Truncating A can
/// remove evidence for B, so propagate trims via a worklist until every
/// remaining decision is whole and no unsettled `Protocol::AsyncOneRtt`
/// prepare remains open. Each mark is dropped at most once, guaranteeing
/// O(N log N) work even under full-window 2PC cascades.
pub fn select(windows: &BTreeMap<u64, Window>, prior: Option<&Open>) -> R<Selection> {
    if prior.is_some_and(|open| open.values().any(|p| p.async_1rtt)) {
        return Err(cor("unsettled AsyncOneRtt prepare in prior open set"));
    }
    let mut sizes: BTreeMap<u64, usize> =
        windows.iter().map(|(id, w)| (*id, w.marks.len())).collect();
    let mut txs = BTreeMap::<Uuid, TxInfo<'_>>::new();
    let mut mark_txs = BTreeMap::<u64, Vec<Vec<Uuid>>>::new();
    for (&id, w) in windows {
        let mut per_mark = Vec::with_capacity(w.marks.len());
        for (i, m) in w.marks.iter().enumerate() {
            let mut touched = Vec::new();
            index_event(&m.event, id, i, m.at, prior, &mut txs, &mut touched)?;
            per_mark.push(touched);
        }
        mark_txs.insert(id, per_mark);
    }

    let check_decision_redo = |tx: Uuid,
                               d: &Decision,
                               info: &TxInfo<'_>,
                               sizes: &BTreeMap<u64, usize>|
     -> R<()> {
        for g in &d.members {
            let limit = sizes.get(g).copied().unwrap_or(0);
            let active_prep = info
                .preps
                .get(g)
                .and_then(|&(pi, p)| (pi < limit).then_some(p))
                .or_else(|| prior.and_then(|o| o.get(&(*g, tx))));
            if d.commit.is_some() && active_prep.is_none()
                || active_prep.is_some_and(|p| {
                    p.primary != d.primary
                        || p.receipt.plan != d.applied.digest
                        || p.receipt.applied.identity != d.applied.identity
                        || p.receipt.applied.round != d.applied.round
                })
            {
                return Err(cor("Strict decision lacks matching redo"));
            }
        }
        Ok(())
    };

    // Pass 1: validate any decision that is already complete in the initial un-trimmed
    // windows (preserving exact error semantics with the naive fixed-point evaluator).
    let mut queue = VecDeque::with_capacity(txs.len());
    let mut queued = BTreeSet::new();
    for (&tx, info) in &txs {
        if let Some(d) = info.decision
            && d.members.iter().all(|g| {
                info.dec_complete
                    .get(g)
                    .is_some_and(|&ci| ci < sizes.get(g).copied().unwrap_or(0))
            })
        {
            check_decision_redo(tx, d, info, &sizes)?;
        }
        queue.push_back(tx);
        queued.insert(tx);
    }

    let shrink = |g: u64,
                  target: usize,
                  sizes: &mut BTreeMap<u64, usize>,
                  mark_txs: &BTreeMap<u64, Vec<Vec<Uuid>>>,
                  queue: &mut VecDeque<Uuid>,
                  queued: &mut BTreeSet<Uuid>| {
        let Some(cur) = sizes.get_mut(&g) else {
            return;
        };
        if target >= *cur {
            return;
        }
        let old = *cur;
        *cur = target;
        if let Some(per_mark) = mark_txs.get(&g) {
            for touched in &per_mark[target..old] {
                for &tx in touched {
                    if queued.insert(tx) {
                        queue.push_back(tx);
                    }
                }
            }
        }
    };

    let mut trimmed_async_1rtt = false;
    while let Some(tx) = queue.pop_front() {
        queued.remove(&tx);
        let Some(info) = txs.get(&tx) else {
            continue;
        };
        let has_active_dec = info
            .dec_first
            .iter()
            .any(|(g, &fi)| fi < sizes[g]);
        let is_complete = if has_active_dec {
            let d = info.decision.unwrap();
            d.members.iter().all(|g| {
                info.dec_complete
                    .get(g)
                    .is_some_and(|&ci| ci < sizes.get(g).copied().unwrap_or(0))
            })
        } else {
            false
        };
        if has_active_dec && !is_complete {
            for (&g, &fi) in &info.dec_first {
                shrink(g, fi, &mut sizes, &mark_txs, &mut queue, &mut queued);
            }
        } else if is_complete {
            check_decision_redo(tx, info.decision.unwrap(), info, &sizes)?;
        }
        // BUG-C1 invariant: `Protocol::AsyncOneRtt` commits without a prior verdict record,
        // so an unsettled AsyncOneRtt prepare must NEVER remain in `chosen.open` (where DR
        // restore would discard it as an abandoned Strict prepare). Cut before the prepare
        // on every participant whenever `tx` is not complete within `sizes`.
        if !is_complete {
            for (&g, &(pi, prep)) in &info.preps {
                if prep.async_1rtt && pi < sizes[&g] {
                    shrink(g, pi, &mut sizes, &mark_txs, &mut queue, &mut queued);
                }
            }
        }
    }
    // Canonical order-independent indicator: true iff an unsettled AsyncOneRtt prepare
    // sits directly at a truncated window boundary (blocking further prefix progress).
    for info in txs.values() {
        if info
            .preps
            .iter()
            .any(|(g, &(pi, prep))| prep.async_1rtt && pi == sizes[g])
        {
            trimmed_async_1rtt = true;
            break;
        }
    }

    // Assemble final Selection once from the converged prefix sizes.
    let mut chosen = Selection {
        open: prior.cloned().unwrap_or_default(),
        trimmed_async_1rtt,
        ..Default::default()
    };
    for (&id, w) in windows {
        let n = sizes[&id];
        if n > 0 {
            let m = &w.marks[n - 1];
            chosen.ends.insert(id, (m.at, m.lsn));
        }
    }
    for (&tx, info) in &txs {
        let has_active_dec = info.dec_first.iter().any(|(g, &fi)| fi < sizes[g]);
        if has_active_dec {
            let d = info.decision.unwrap();
            debug_assert!(d.members.iter().all(|g| {
                info.dec_complete
                    .get(g)
                    .is_some_and(|&ci| ci < sizes.get(g).copied().unwrap_or(0))
            }));
            for g in &d.members {
                chosen.open.remove(&(*g, tx));
            }
        } else {
            for (&g, &(pi, prep)) in &info.preps {
                if pi < sizes[&g] {
                    debug_assert!(!prep.async_1rtt);
                    chosen.open.insert((g, tx), prep.clone());
                }
            }
        }
    }
    debug_assert!(chosen.open.values().all(|p| !p.async_1rtt));
    Ok(chosen)
}

/// Diagnostic unbatched publisher. Prefer one independent local operation.
/// A distributed decision may force a larger prefix to close a dependency cycle.
pub fn single(windows: &BTreeMap<u64, Window>, prior: Option<&Open>) -> R<Selection> {
    for (&id, w) in windows {
        if let Some(first) = w.marks.first()
            && first.event.is_local_or_prepare()
        {
            let one = Window {
                marks: vec![first.clone()],
                needs_cut: false,
                installed: w.installed,
            };
            return select(&BTreeMap::from([(id, one)]), prior);
        }
    }
    let largest = windows
        .values()
        .map(|w| w.marks.len())
        .max()
        .unwrap_or_default();
    let mut n = 1;
    while n < largest {
        let prefix = windows
            .iter()
            .map(|(&id, w)| {
                (
                    id,
                    Window {
                        marks: w.marks[..n.min(w.marks.len())].to_vec(),
                        needs_cut: false,
                        installed: w.installed,
                    },
                )
            })
            .collect();
        let choice = select(&prefix, prior)?;
        if !choice.ends.is_empty() {
            return Ok(choice);
        }
        n *= 2;
    }
    select(windows, prior)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn at(g: u64, i: u64) -> Position {
        Position {
            group: Uuid::from_u128(u128::from(g)),
            index: i,
            term: 1,
        }
    }
    fn abort(primary: u64, secondary: u64, tx: u128, index: u64) -> Decision {
        Decision {
            tx: Uuid::from_u128(tx),
            primary,
            members: vec![primary, secondary],
            commit: None,
            applied: Applied {
                identity: Identity {
                    cluster_uuid: Uuid::from_u128(18),
                    generation: 1,
                },
                position: at(primary, index),
                digest: [tx as u8; 32],
                round: 1,
            },
        }
    }
    fn window(g: u64, events: Vec<Event>) -> Window {
        Window {
            needs_cut: false,
            installed: 0,
            marks: events
                .into_iter()
                .enumerate()
                .map(|(i, event)| Mark {
                    at: at(g, i as u64 + 1),
                    lsn: 0,
                    event,
                })
                .collect(),
        }
    }
    #[test]
    fn truncation_propagates_to_other_decisions_but_retains_independent_prefixes() {
        let a = abort(2, 3, 101, 2);
        let b = abort(3, 4, 102, 3);
        let mut w = BTreeMap::from([
            (
                2,
                window(2, vec![Event::Local, Event::Decision(a.clone(), false)]),
            ),
            (
                3,
                window(
                    3,
                    vec![
                        Event::Local,
                        Event::Decision(a.clone(), true),
                        Event::Decision(b.clone(), false),
                        Event::Decision(b.clone(), true),
                    ],
                ),
            ),
            (
                4,
                window(4, vec![Event::Local, Event::Decision(b.clone(), true)]),
            ),
        ]);
        let selected = select(&w, None).unwrap();
        for g in [2, 3, 4] {
            assert_eq!(selected.ends[&g].0, at(g, 1));
        }
        w.insert(
            2,
            window(
                2,
                vec![
                    Event::Local,
                    Event::Decision(a.clone(), false),
                    Event::Decision(a, true),
                ],
            ),
        );
        let selected = select(&w, None).unwrap();
        for (g, i) in [(2, 3), (3, 4), (4, 2)] {
            assert_eq!(selected.ends[&g].0, at(g, i));
        }
        let mut inconsistent = b;
        inconsistent.commit = Some(101);
        w.insert(4, window(4, vec![Event::Decision(inconsistent, true)]));
        assert!(select(&w, None).is_err());
    }

    #[test]
    fn packed_wave_marks_truncate_atomically_until_all_decisions_complete() {
        let a = abort(2, 3, 201, 2);
        let b = abort(2, 3, 202, 2);
        // Group 2 packs both Decide(a, false) and Decide(b, false) into Raft index 2.
        let mut g2 = Journal::default();
        g2.add(at(2, 1), 1, Event::Local);
        g2.add(at(2, 2), 2, Event::Decision(a.clone(), false));
        g2.add(at(2, 2), 3, Event::Decision(b.clone(), false));
        assert_eq!(g2.0.len(), 2);
        assert_eq!(g2.0[&2].lsn, 3);
        let w2 = Window {
            needs_cut: false,
            installed: 0,
            marks: g2.0.values().cloned().collect(),
        };
        // Only `a` completed on group 3, not `b` yet -> the entire wave at index 2 must be trimmed.
        let w3_partial = window(3, vec![Event::Local, Event::Decision(a.clone(), true)]);
        let sel = select(&BTreeMap::from([(2, w2.clone()), (3, w3_partial)]), None).unwrap();
        assert_eq!(sel.ends[&2].0, at(2, 1));
        assert_eq!(sel.ends[&3].0, at(3, 1));

        // Once both `a` and `b` complete on both participants, the full packed wave is selected.
        g2.add(at(2, 3), 3, Event::Decision(a.clone(), true));
        g2.add(at(2, 3), 3, Event::Decision(b.clone(), true));
        let w2_done = Window {
            needs_cut: false,
            installed: 0,
            marks: g2.0.values().cloned().collect(),
        };
        let mut g3 = Journal::default();
        g3.add(at(3, 1), 1, Event::Local);
        g3.add(at(3, 2), 2, Event::Decision(a, true));
        g3.add(at(3, 2), 3, Event::Decision(b, true));
        let w3_done = Window {
            needs_cut: false,
            installed: 0,
            marks: g3.0.values().cloned().collect(),
        };
        let sel = select(&BTreeMap::from([(2, w2_done), (3, w3_done)]), None).unwrap();
        assert_eq!(sel.ends[&2], (at(2, 3), 3));
        assert_eq!(sel.ends[&3], (at(3, 2), 3));
    }

    fn prewrite(g: u64, primary: u64, tx: u128, index: u64, async_1rtt: bool) -> Prewrite {
        Prewrite {
            primary,
            receipt: Prepared {
                id: Uuid::from_u128(tx),
                plan: [tx as u8; 32],
                applied: Applied {
                    identity: Identity {
                        cluster_uuid: Uuid::from_u128(18),
                        generation: 1,
                    },
                    position: at(g, index),
                    digest: [g as u8; 32],
                    round: 1,
                },
                min_commit: 101,
            },
            async_1rtt,
        }
    }

    fn commit(primary: u64, secondary: u64, tx: u128, decide_index: u64) -> Decision {
        Decision {
            tx: Uuid::from_u128(tx),
            primary,
            members: vec![primary, secondary],
            commit: Some(101),
            applied: Applied {
                identity: Identity {
                    cluster_uuid: Uuid::from_u128(18),
                    generation: 1,
                },
                position: at(primary, decide_index),
                digest: [tx as u8; 32],
                round: 1,
            },
        }
    }

    #[test]
    fn unsettled_async_1rtt_prepare_is_trimmed_while_settled_advances_cleanly() {
        // Group 2 & 3 have local writes at idx 1, then an AsyncOneRtt prepare at idx 2.
        let p2 = prewrite(2, 2, 301, 2, true);
        let p3 = prewrite(3, 2, 301, 2, true);
        let d = commit(2, 3, 301, 3);

        // Case 1: Only prepared (no Decide/Resolve/Complete yet) -> MUST trim before idx 2 on both groups.
        let w_unsettled = BTreeMap::from([
            (2, window(2, vec![Event::Local, Event::Prepare(p2.clone())])),
            (3, window(3, vec![Event::Local, Event::Prepare(p3.clone())])),
        ]);
        let sel = select(&w_unsettled, None).unwrap();
        assert_eq!(sel.ends[&2].0, at(2, 1));
        assert_eq!(sel.ends[&3].0, at(3, 1));
        assert!(sel.open.is_empty());
        assert!(sel.trimmed_async_1rtt);

        // Case 2: Primary decided & resolved on secondary, but Complete not yet on primary -> still unsettled!
        let w_partial = BTreeMap::from([
            (
                2,
                window(
                    2,
                    vec![
                        Event::Local,
                        Event::Prepare(p2.clone()),
                        Event::Decision(d.clone(), false),
                    ],
                ),
            ),
            (
                3,
                window(
                    3,
                    vec![
                        Event::Local,
                        Event::Prepare(p3.clone()),
                        Event::Decision(d.clone(), true),
                    ],
                ),
            ),
        ]);
        let sel = select(&w_partial, None).unwrap();
        assert_eq!(sel.ends[&2].0, at(2, 1));
        assert_eq!(sel.ends[&3].0, at(3, 1));
        assert!(sel.open.is_empty());
        assert!(sel.trimmed_async_1rtt);

        // Case 3: Settled (Decide + Complete on primary, Resolve on secondary) -> advances through all marks!
        let w_settled = BTreeMap::from([
            (
                2,
                window(
                    2,
                    vec![
                        Event::Local,
                        Event::Prepare(p2.clone()),
                        Event::Decision(d.clone(), false),
                        Event::Decision(d.clone(), true),
                    ],
                ),
            ),
            (
                3,
                window(
                    3,
                    vec![
                        Event::Local,
                        Event::Prepare(p3.clone()),
                        Event::Decision(d.clone(), true),
                    ],
                ),
            ),
        ]);
        let sel = select(&w_settled, None).unwrap();
        assert_eq!(sel.ends[&2].0, at(2, 4));
        assert_eq!(sel.ends[&3].0, at(3, 3));
        assert!(sel.open.is_empty());
        assert!(!sel.trimmed_async_1rtt);

        // Case 4: Non-AsyncOneRtt (Protocol::Two) prepare is still allowed in `chosen.open`.
        let two_p2 = prewrite(2, 2, 302, 2, false);
        let w_two = BTreeMap::from([(2, window(2, vec![Event::Local, Event::Prepare(two_p2.clone())]))]);
        let sel = select(&w_two, None).unwrap();
        assert_eq!(sel.ends[&2].0, at(2, 2));
        assert_eq!(sel.open.len(), 1);
        assert!(!sel.open[&(2, Uuid::from_u128(302))].async_1rtt);
        assert!(!sel.trimmed_async_1rtt);

        // Case 5: `prior` containing an unsettled AsyncOneRtt prepare MUST be rejected.
        let bad_prior = Open::from([((2, Uuid::from_u128(301)), p2)]);
        assert!(select(&BTreeMap::new(), Some(&bad_prior)).is_err());

        // Case 6: `single()` must never pick an unsettled AsyncOneRtt prepare at mark 0.
        let w_head_async = BTreeMap::from([
            (2, window(2, vec![Event::Prepare(prewrite(2, 2, 303, 1, true))])),
            (3, window(3, vec![Event::Local])),
        ]);
        let sel = single(&w_head_async, None).unwrap();
        assert_eq!(sel.ends.len(), 1);
        assert_eq!(sel.ends[&3].0, at(3, 1));
        assert!(sel.open.is_empty());
    }

    #[test]
    fn packed_wave_with_unsettled_async_1rtt_trims_atomically_and_propagates() {
        // Group 2 packs Local + AsyncOneRtt prepare(tx_a) at idx 2, followed by settled tx_b.
        // Trimming tx_a at idx 2 must also trim tx_b across group 3.
        let mut g2 = Journal::default();
        g2.add(at(2, 1), 1, Event::Local);
        g2.add(at(2, 2), 2, Event::Local);
        g2.add(at(2, 2), 3, Event::Prepare(prewrite(2, 2, 401, 2, true)));
        let tx_b = commit(2, 3, 402, 4);
        g2.add(at(2, 3), 4, Event::Prepare(prewrite(2, 2, 402, 3, true)));
        g2.add(at(2, 4), 5, Event::Decision(tx_b.clone(), false));
        g2.add(at(2, 5), 6, Event::Decision(tx_b.clone(), true));
        let w2 = Window {
            needs_cut: false,
            installed: 0,
            marks: g2.0.values().cloned().collect(),
        };
        let w3 = window(
            3,
            vec![
                Event::Local,
                Event::Prepare(prewrite(3, 2, 402, 2, true)),
                Event::Decision(tx_b, true),
            ],
        );
        let sel = select(&BTreeMap::from([(2, w2), (3, w3)]), None).unwrap();
        assert_eq!(sel.ends[&2].0, at(2, 1));
        assert_eq!(sel.ends[&3].0, at(3, 1));
        assert!(sel.open.is_empty());
        assert!(sel.trimmed_async_1rtt);
    }

    proptest::proptest! {
        #[test]
        fn prop_select_never_admits_unsettled_async_1rtt_and_is_idempotent(
            // Up to 10 synthetic cross-shard transactions across shards {2, 3, 4}, each with
            // independent protocol (AsyncOneRtt vs Two), abort vs commit, and completion stage.
            specs in proptest::collection::vec(
                (
                    2u64..=4u64,       // primary
                    0u8..2u8,          // secondary offset (1 or 2)
                    proptest::bool::ANY, // async_1rtt
                    proptest::bool::ANY, // is_commit (vs abort)
                    0u8..5u8,          // stage: 0=prep-prim, 1=prep-both, 2=decide, 3=resolve, 4=complete
                    0u8..3u8,          // local writes before tx
                ),
                1..=10,
            )
        ) {
            let mut journals: BTreeMap<u64, Vec<Event>> =
                BTreeMap::from([(2, Vec::new()), (3, Vec::new()), (4, Vec::new())]);
            for (idx, (prim, sec_off, async_1rtt, is_commit, stage, locals)) in specs.into_iter().enumerate() {
                let tx_num = 1000u128 + idx as u128;
                let sec = 2 + ((prim - 2 + 1 + u64::from(sec_off)) % 3);
                for _ in 0..locals {
                    journals.get_mut(&prim).unwrap().push(Event::Local);
                    journals.get_mut(&sec).unwrap().push(Event::Local);
                }
                let p_idx = journals[&prim].len() as u64 + 1;
                journals.get_mut(&prim).unwrap().push(Event::Prepare(prewrite(prim, prim, tx_num, p_idx, async_1rtt)));
                if stage >= 1 {
                    let s_idx = journals[&sec].len() as u64 + 1;
                    journals.get_mut(&sec).unwrap().push(Event::Prepare(prewrite(sec, prim, tx_num, s_idx, async_1rtt)));
                }
                if stage >= 2 {
                    let decide_idx = journals[&prim].len() as u64 + 1;
                    let dec = Decision {
                        tx: Uuid::from_u128(tx_num),
                        primary: prim,
                        members: vec![prim, sec],
                        commit: if is_commit { Some(101) } else { None },
                        applied: Applied {
                            identity: Identity {
                                cluster_uuid: Uuid::from_u128(18),
                                generation: 1,
                            },
                            position: at(prim, decide_idx),
                            digest: [tx_num as u8; 32],
                            round: 1,
                        },
                    };
                    journals.get_mut(&prim).unwrap().push(Event::Decision(dec.clone(), false));
                    if stage >= 3 {
                        journals.get_mut(&sec).unwrap().push(Event::Decision(dec.clone(), true));
                    }
                    if stage >= 4 {
                        journals.get_mut(&prim).unwrap().push(Event::Decision(dec, true));
                    }
                }
            }
            let windows: BTreeMap<u64, Window> = journals
                .into_iter()
                .map(|(g, evs)| (g, window(g, evs)))
                .collect();
            let sel = select(&windows, None).unwrap();
            // INVARIANT 1 (BUG-C1): No unsettled AsyncOneRtt prepare may EVER remain in `sel.open`.
            proptest::prop_assert!(sel.open.values().all(|p| !p.async_1rtt));
            // INVARIANT 2 (Replay idempotence): Re-running `select()` on the truncated prefix
            // (as `Rebuild::extend()` does during DR replay) MUST reproduce the exact same ends & open!
            let truncated: BTreeMap<u64, Window> = sel
                .ends
                .iter()
                .map(|(&g, &(pos, _))| {
                    let w = &windows[&g];
                    let take = pos.index as usize;
                    (
                        g,
                        Window {
                            needs_cut: false,
                            installed: 0,
                            marks: w.marks[..take].to_vec(),
                        },
                    )
                })
                .collect();
            let replay = select(&truncated, None).unwrap();
            proptest::prop_assert_eq!(&replay.ends, &sel.ends);
            proptest::prop_assert_eq!(&replay.open, &sel.open);
            // INVARIANT 3 (Equivalence with naive O(N^2) fixed-point specification).
            let naive = naive_select_oracle(&windows, None).unwrap();
            proptest::prop_assert_eq!(sel.ends, naive.ends);
            proptest::prop_assert_eq!(sel.open, naive.open);
            proptest::prop_assert_eq!(sel.trimmed_async_1rtt, naive.trimmed_async_1rtt);
            // INVARIANT 4: `single()` never admits unsettled AsyncOneRtt prepares either.
            let single_sel = single(&windows, None).unwrap();
            proptest::prop_assert!(single_sel.open.values().all(|p| !p.async_1rtt));
        }
    }

    #[test]
    fn select_linear_time_under_deep_2pc_cascade() {
        // Construct a 1,000-transaction overlapping chain across groups 2 & 3 ending in one
        // unsettled AsyncOneRtt prepare: naive O(N^2) takes ~1,000 full scans, whereas the
        // worklist algorithm finishes in linear time.
        let mut g2 = Vec::new();
        let mut g3 = Vec::new();
        let n_tx = 1_000u128;
        let mut prev_dec: Option<Decision> = None;
        for i in 0..n_tx {
            let tx_id = 50_000 + i;
            let p2 = g2.len() as u64 + 1;
            g2.push(Event::Prepare(prewrite(2, 2, tx_id, p2, true)));
            let p3 = g3.len() as u64 + 1;
            g3.push(Event::Prepare(prewrite(3, 2, tx_id, p3, true)));
            // Interleave previous transaction's completion AFTER this transaction's prepare
            // so trimming tx_{i} forces trimming tx_{i-1} all the way back to 0.
            if let Some(prev) = prev_dec.take() {
                g2.push(Event::Decision(prev.clone(), true));
                g3.push(Event::Decision(prev, true));
            }
            if i + 1 < n_tx {
                let d_idx = g2.len() as u64 + 1;
                let dec = commit(2, 3, tx_id, d_idx);
                g2.push(Event::Decision(dec.clone(), false));
                prev_dec = Some(dec);
            }
        }
        let windows = BTreeMap::from([(2, window(2, g2)), (3, window(3, g3))]);
        let start = std::time::Instant::now();
        let sel = select(&windows, None).unwrap();
        let elapsed = start.elapsed();
        assert!(sel.ends.is_empty());
        assert!(sel.open.is_empty());
        assert!(sel.trimmed_async_1rtt);
        assert!(
            elapsed < std::time::Duration::from_millis(500),
            "1,000-tx cascade took too long: {elapsed:?}"
        );
    }

    #[test]
    fn journal_overflow_stays_sticky_across_protect_without_holes() {
        let mut j = Journal::default();
        // Fill 65,535 valid marks (indices 1..=65535); the final slot (65536) turns into Event::Overflow.
        for i in 1..=(MAX_JOURNAL_MARKS as u64 - 1) {
            j.local(at(2, i), i);
        }
        assert_eq!(j.0.len(), MAX_JOURNAL_MARKS - 1);
        assert!(j.full());
        assert!(!j.has_overflow());

        // Same-index Wave merge on the 65,535th mark still succeeds without overflowing.
        j.local(at(2, MAX_JOURNAL_MARKS as u64 - 1), MAX_JOURNAL_MARKS as u64);
        assert!(!j.has_overflow());

        // Mark 65,536 triggers sticky Event::Overflow(65536).
        let ov_idx = MAX_JOURNAL_MARKS as u64;
        j.add(at(2, ov_idx), ov_idx, Event::Prepare(prewrite(2, 2, 701, ov_idx, true)));
        assert!(j.has_overflow());
        assert!(j.full());
        assert!(matches!(j.0[&ov_idx].event, Event::Overflow(x) if x == ov_idx));

        // Subsequent marks (AsyncOneRtt prepare + Catalog) are NOT inserted; last_dropped tracks them.
        j.add(at(2, ov_idx + 1), ov_idx + 1, Event::Prepare(prewrite(2, 2, 702, ov_idx + 1, true)));
        j.catalog(at(2, ov_idx + 2), ov_idx + 2);
        assert!(!j.0.contains_key(&(ov_idx + 1)));
        assert!(!j.0.contains_key(&(ov_idx + 2)));
        assert!(matches!(j.0[&ov_idx].event, Event::Overflow(x) if x == ov_idx + 2));

        // Partial Action::Protect(16384) shrinks len well below 65536, yet overflow MUST stay sticky
        // so subsequent indices cannot insert past dropped indices (no silent hole!).
        j.published(16_384);
        assert!(j.0.len() < MAX_JOURNAL_MARKS);
        assert!(j.has_overflow());
        assert!(j.full());
        j.local(at(2, ov_idx + 3), ov_idx + 3);
        assert!(!j.0.contains_key(&(ov_idx + 3)));
        assert!(matches!(j.0[&ov_idx].event, Event::Overflow(x) if x == ov_idx + 3));

        // Simulate Round R Seal at ov_idx + 4 followed by a Round R+1 write at ov_idx + 5
        // arriving BEFORE Action::Protect(ov_idx + 4): published(ov_idx + 4) MUST re-anchor
        // the overflow at ov_idx + 5 so ov_idx + 6 cannot create a hole in Round R+1.
        j.local(at(2, ov_idx + 5), ov_idx + 5);
        j.published(ov_idx + 4);
        assert!(j.has_overflow());
        assert!(j.full());
        assert_eq!(j.0.len(), 1);
        assert!(matches!(j.0[&(ov_idx + 5)].event, Event::Overflow(x) if x == ov_idx + 5));
        j.local(at(2, ov_idx + 6), ov_idx + 6);
        assert!(!j.0.contains_key(&(ov_idx + 6)));
        assert!(matches!(j.0[&(ov_idx + 5)].event, Event::Overflow(x) if x == ov_idx + 6));

        // Full cut Protect past last_dropped clears overflow completely and normal tracking resumes.
        j.published(ov_idx + 8);
        assert!(!j.has_overflow());
        assert!(!j.full());
        assert!(j.0.is_empty());
        j.local(at(2, ov_idx + 9), ov_idx + 9);
        assert!(matches!(j.0[&(ov_idx + 9)].event, Event::Local));
    }

    proptest::proptest! {
        #[test]
        fn prop_select_multi_delta_with_prior_and_async_1rtt_waves(
            // Delta-1 open Protocol::Two prepares across shards {2, 3, 4} (carried in `prior`),
            // followed by Delta-2 events that settle some prior txs (commit or abort), pack waves,
            // and interleave settled/unsettled AsyncOneRtt & Two transactions.
            prior_specs in proptest::collection::vec(
                (
                    2u64..=4u64,       // primary
                    0u8..2u8,          // secondary offset
                    proptest::bool::ANY, // sec_also_prepared_in_prior
                    0u8..3u8,          // delta2_action: 0=stay open, 1=commit complete, 2=abort complete
                ),
                1..=4,
            ),
            new_specs in proptest::collection::vec(
                (
                    2u64..=4u64,       // primary
                    0u8..2u8,          // secondary offset
                    proptest::bool::ANY, // async_1rtt
                    proptest::bool::ANY, // is_commit
                    0u8..5u8,          // stage
                    proptest::bool::ANY, // pack_into_wave_with_prev
                ),
                1..=8,
            ),
        ) {
            let mut prior = Open::new();
            let mut journals: BTreeMap<u64, Journal> =
                BTreeMap::from([(2, Journal::default()), (3, Journal::default()), (4, Journal::default())]);
            let mut next_idx: BTreeMap<u64, u64> = BTreeMap::from([(2, 10), (3, 10), (4, 10)]);

            let push_ev = |journals: &mut BTreeMap<u64, Journal>,
                           next_idx: &mut BTreeMap<u64, u64>,
                           g: u64,
                           ev: Event,
                           same_idx: bool|
             -> u64 {
                let idx = if same_idx && *next_idx.get(&g).unwrap() > 10 {
                    *next_idx.get(&g).unwrap() - 1
                } else {
                    let cur = *next_idx.get(&g).unwrap();
                    *next_idx.get_mut(&g).unwrap() = cur + 1;
                    cur
                };
                journals.get_mut(&g).unwrap().add(at(g, idx), idx, ev);
                idx
            };

            // Seed `prior` with non-AsyncOneRtt prepares (indices 1..=8 in prior delta).
            for (i, (prim, sec_off, both_prepped, action)) in prior_specs.into_iter().enumerate() {
                let tx_num = 2000u128 + i as u128;
                let sec = 2 + ((prim - 2 + 1 + u64::from(sec_off)) % 3);
                prior.insert((prim, Uuid::from_u128(tx_num)), prewrite(prim, prim, tx_num, i as u64 + 1, false));
                if both_prepped {
                    prior.insert((sec, Uuid::from_u128(tx_num)), prewrite(sec, prim, tx_num, i as u64 + 1, false));
                }
                match action {
                    0 => {}
                    1 => {
                        if !both_prepped {
                            let s_idx = *next_idx.get(&sec).unwrap();
                            *next_idx.get_mut(&sec).unwrap() = s_idx + 1;
                            journals.get_mut(&sec).unwrap().add(
                                at(sec, s_idx),
                                s_idx,
                                Event::Prepare(prewrite(sec, prim, tx_num, s_idx, false)),
                            );
                        }
                        let d_idx = *next_idx.get(&prim).unwrap();
                        *next_idx.get_mut(&prim).unwrap() = d_idx + 1;
                        let dec = Decision {
                            tx: Uuid::from_u128(tx_num),
                            primary: prim,
                            members: vec![prim, sec],
                            commit: Some(201),
                            applied: Applied {
                                identity: Identity { cluster_uuid: Uuid::from_u128(18), generation: 1 },
                                position: at(prim, d_idx),
                                digest: [tx_num as u8; 32],
                                round: 1,
                            },
                        };
                        journals.get_mut(&prim).unwrap().add(at(prim, d_idx), d_idx, Event::Decision(dec.clone(), false));
                        push_ev(&mut journals, &mut next_idx, sec, Event::Decision(dec.clone(), true), false);
                        push_ev(&mut journals, &mut next_idx, prim, Event::Decision(dec, true), false);
                    }
                    _ => {
                        let d_idx = *next_idx.get(&prim).unwrap();
                        *next_idx.get_mut(&prim).unwrap() = d_idx + 1;
                        let dec = Decision {
                            tx: Uuid::from_u128(tx_num),
                            primary: prim,
                            members: vec![prim, sec],
                            commit: None,
                            applied: Applied {
                                identity: Identity { cluster_uuid: Uuid::from_u128(18), generation: 1 },
                                position: at(prim, d_idx),
                                digest: [tx_num as u8; 32],
                                round: 1,
                            },
                        };
                        journals.get_mut(&prim).unwrap().add(at(prim, d_idx), d_idx, Event::Decision(dec.clone(), false));
                        push_ev(&mut journals, &mut next_idx, sec, Event::Decision(dec.clone(), true), false);
                        push_ev(&mut journals, &mut next_idx, prim, Event::Decision(dec, true), false);
                    }
                }
            }

            // Interleave new AsyncOneRtt & Two transactions, optionally packing marks into Wave events.
            for (i, (prim, sec_off, async_1rtt, is_commit, stage, pack_wave)) in new_specs.into_iter().enumerate() {
                let tx_num = 3000u128 + i as u128;
                let sec = 2 + ((prim - 2 + 1 + u64::from(sec_off)) % 3);
                let p_idx = if pack_wave && *next_idx.get(&prim).unwrap() > 10 {
                    *next_idx.get(&prim).unwrap() - 1
                } else {
                    let cur = *next_idx.get(&prim).unwrap();
                    *next_idx.get_mut(&prim).unwrap() = cur + 1;
                    cur
                };
                journals.get_mut(&prim).unwrap().add(
                    at(prim, p_idx),
                    p_idx,
                    Event::Prepare(prewrite(prim, prim, tx_num, p_idx, async_1rtt)),
                );
                if stage >= 1 {
                    let s_idx = if pack_wave && *next_idx.get(&sec).unwrap() > 10 {
                        *next_idx.get(&sec).unwrap() - 1
                    } else {
                        let cur = *next_idx.get(&sec).unwrap();
                        *next_idx.get_mut(&sec).unwrap() = cur + 1;
                        cur
                    };
                    journals.get_mut(&sec).unwrap().add(
                        at(sec, s_idx),
                        s_idx,
                        Event::Prepare(prewrite(sec, prim, tx_num, s_idx, async_1rtt)),
                    );
                }
                if stage >= 2 {
                    let d_idx = *next_idx.get(&prim).unwrap();
                    *next_idx.get_mut(&prim).unwrap() = d_idx + 1;
                    let dec = Decision {
                        tx: Uuid::from_u128(tx_num),
                        primary: prim,
                        members: vec![prim, sec],
                        commit: if is_commit { Some(301) } else { None },
                        applied: Applied {
                            identity: Identity { cluster_uuid: Uuid::from_u128(18), generation: 1 },
                            position: at(prim, d_idx),
                            digest: [tx_num as u8; 32],
                            round: 1,
                        },
                    };
                    journals.get_mut(&prim).unwrap().add(at(prim, d_idx), d_idx, Event::Decision(dec.clone(), false));
                    if stage >= 3 {
                        push_ev(&mut journals, &mut next_idx, sec, Event::Decision(dec.clone(), true), pack_wave);
                    }
                    if stage >= 4 {
                        push_ev(&mut journals, &mut next_idx, prim, Event::Decision(dec, true), pack_wave);
                    }
                }
            }

            let windows: BTreeMap<u64, Window> = journals
                .into_iter()
                .map(|(g, j)| {
                    (
                        g,
                        Window {
                            needs_cut: false,
                            installed: 9,
                            marks: j.0.into_values().collect(),
                        },
                    )
                })
                .collect();
            let sel = select(&windows, Some(&prior)).unwrap();
            // INVARIANT 1 (BUG-C1): ZERO unsettled AsyncOneRtt prepares in `sel.open`.
            proptest::prop_assert!(sel.open.values().all(|p| !p.async_1rtt));
            // INVARIANT 2 (`Rebuild::extend` replay with unchanged shards omitted & non-empty prior).
            let truncated: BTreeMap<u64, Window> = sel
                .ends
                .iter()
                .map(|(&g, &(pos, _))| {
                    let w = &windows[&g];
                    let marks: Vec<Mark> = w
                        .marks
                        .iter()
                        .take_while(|m| m.at.index <= pos.index)
                        .cloned()
                        .collect();
                    (
                        g,
                        Window {
                            needs_cut: false,
                            installed: 9,
                            marks,
                        },
                    )
                })
                .collect();
            let replay = select(&truncated, Some(&prior)).unwrap();
            proptest::prop_assert_eq!(&replay.ends, &sel.ends);
            proptest::prop_assert_eq!(&replay.open, &sel.open);
            // INVARIANT 3: Exact equivalence with naive O(N^2) fixed-point oracle.
            let naive = naive_select_oracle(&windows, Some(&prior)).unwrap();
            proptest::prop_assert_eq!(sel.ends, naive.ends);
            proptest::prop_assert_eq!(sel.open, naive.open);
            proptest::prop_assert_eq!(sel.trimmed_async_1rtt, naive.trimmed_async_1rtt);
        }
    }

    fn naive_select_oracle(windows: &BTreeMap<u64, Window>, prior: Option<&Open>) -> R<Selection> {
        #[derive(Default)]
        struct NaiveSeen<'a> {
            decision: Option<&'a Decision>,
            first: BTreeMap<u64, usize>,
            complete: BTreeSet<u64>,
        }
        fn walk<'a>(
            ev: &'a Event,
            id: u64,
            mark_idx: usize,
            mark_at: Position,
            chosen: &mut Selection,
            txs: &mut BTreeMap<Uuid, NaiveSeen<'a>>,
            async_preps: &mut BTreeMap<Uuid, BTreeMap<u64, usize>>,
        ) -> R<()> {
            match ev {
                Event::Local => Ok(()),
                Event::Catalog | Event::Overflow(_) => Err(E::WriterFenced),
                Event::Prepare(p) => {
                    if p.receipt.applied.position != mark_at
                        || chosen.open.insert((id, p.receipt.id), p.clone()).is_some()
                    {
                        return Err(cor("inconsistent Strict prewrite"));
                    }
                    if p.async_1rtt {
                        async_preps
                            .entry(p.receipt.id)
                            .or_default()
                            .entry(id)
                            .or_insert(mark_idx);
                    }
                    Ok(())
                }
                Event::Decision(d, complete) => {
                    let seen = txs.entry(d.tx).or_default();
                    if seen.decision.is_some_and(|v| v != d)
                        || !d.members.contains(&id)
                        || (d.primary == id && !*complete && d.applied.position != mark_at)
                    {
                        return Err(cor("incompatible Strict decision"));
                    }
                    seen.decision = Some(d);
                    seen.first.entry(id).or_insert(mark_idx);
                    if *complete {
                        seen.complete.insert(id);
                    }
                    Ok(())
                }
                Event::Wave(evs) => {
                    for sub in evs {
                        walk(sub, id, mark_idx, mark_at, chosen, txs, async_preps)?;
                    }
                    Ok(())
                }
            }
        }
        if prior.is_some_and(|open| open.values().any(|p| p.async_1rtt)) {
            return Err(cor("unsettled AsyncOneRtt prepare in prior open set"));
        }
        let mut sizes: BTreeMap<_, _> = windows.iter().map(|(id, w)| (*id, w.marks.len())).collect();
        let mut trimmed_async_1rtt = false;
        loop {
            let mut chosen = Selection {
                open: prior.cloned().unwrap_or_default(),
                trimmed_async_1rtt,
                ..Default::default()
            };
            let mut txs = BTreeMap::<Uuid, NaiveSeen>::new();
            let mut async_preps = BTreeMap::<Uuid, BTreeMap<u64, usize>>::new();
            for (&id, w) in windows {
                for (i, m) in w.marks[..sizes[&id]].iter().enumerate() {
                    walk(&m.event, id, i, m.at, &mut chosen, &mut txs, &mut async_preps)?;
                    chosen.ends.insert(id, (m.at, m.lsn));
                }
            }
            let mut trim = false;
            for (tx, seen) in txs {
                let d = seen.decision.unwrap();
                if !d.members.iter().all(|g| seen.complete.contains(g)) {
                    for (g, i) in seen.first {
                        sizes.entry(g).and_modify(|n| *n = (*n).min(i));
                    }
                    trim = true;
                    continue;
                }
                for g in &d.members {
                    let prep = chosen.open.remove(&(*g, tx));
                    if d.commit.is_some() && prep.is_none()
                        || prep.is_some_and(|p| {
                            p.primary != d.primary
                                || p.receipt.plan != d.applied.digest
                                || p.receipt.applied.identity != d.applied.identity
                                || p.receipt.applied.round != d.applied.round
                        })
                    {
                        return Err(cor("Strict decision lacks matching redo"));
                    }
                }
            }
            for (&(g, tx), prep) in &chosen.open {
                if !prep.async_1rtt {
                    continue;
                }
                let mark_idx = async_preps[&tx][&g];
                sizes.entry(g).and_modify(|n| *n = (*n).min(mark_idx));
                trim = true;
                trimmed_async_1rtt = true;
            }
            if !trim {
                chosen.trimmed_async_1rtt = windows.iter().any(|(g, w)| {
                    let s = sizes[g];
                    w.marks.get(s).is_some_and(|m| {
                        fn has_async_prep(ev: &Event) -> bool {
                            match ev {
                                Event::Prepare(p) => p.async_1rtt,
                                Event::Wave(evs) => evs.iter().any(has_async_prep),
                                _ => false,
                            }
                        }
                        has_async_prep(&m.event)
                    })
                });
                return Ok(chosen);
            }
        }
    }
}
