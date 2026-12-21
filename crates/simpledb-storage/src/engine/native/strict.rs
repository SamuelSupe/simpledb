//! Strict incremental backup. Every chosen end is a committed physical position.
//! If any cross-group decision is incomplete, cut *before* that decision on
//! every participant. The remaining prewrites are real archive data, not results.
use super::*;
use std::collections::BTreeSet;
use transaction::{Prepared, Protocol, Status};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Prewrite {
    pub primary: u64,
    pub receipt: Prepared,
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
}
impl Event {
    fn needs_cut(&self, round: u64) -> bool {
        match self {
            Self::Decision(d, _) => d.applied.round != round,
            Self::Catalog => true,
            Self::Wave(evs) => evs.iter().any(|e| e.needs_cut(round)),
            Self::Local | Self::Prepare(_) => false,
        }
    }
    fn has_catalog(&self) -> bool {
        match self {
            Self::Catalog => true,
            Self::Wave(evs) => evs.iter().any(Self::has_catalog),
            _ => false,
        }
    }
    fn is_local_or_prepare(&self) -> bool {
        match self {
            Self::Local | Self::Prepare(_) => true,
            Self::Wave(evs) => evs.iter().all(Self::is_local_or_prepare),
            Self::Decision(_, _) | Self::Catalog => false,
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
struct Mark {
    at: Position,
    lsn: u64,
    event: Event,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(super) struct Journal(BTreeMap<u64, Mark>);
impl Journal {
    fn add(&mut self, at: Position, lsn: u64, event: Event) {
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
        } else if self.0.len() < 65536 {
            self.0.insert(at.index, Mark { at, lsn, event });
        }
    }
    pub(super) fn published(&mut self, through: u64) {
        while self.0.first_key_value().is_some_and(|(i, _)| *i <= through) {
            self.0.pop_first();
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
        self.0.len() >= 65536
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
                .any(|(_, m)| m.event.has_catalog())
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
}
#[derive(Default)]
struct Seen<'a> {
    decision: Option<&'a Decision>,
    first: BTreeMap<u64, usize>,
    complete: BTreeSet<u64>,
}
fn visit_event<'a>(
    ev: &'a Event,
    id: u64,
    mark_idx: usize,
    mark_at: Position,
    chosen: &mut Selection,
    txs: &mut BTreeMap<Uuid, Seen<'a>>,
) -> R<()> {
    match ev {
        Event::Local => Ok(()),
        Event::Catalog => Err(E::WriterFenced),
        Event::Prepare(p) => {
            let key = (id, p.receipt.id);
            if p.receipt.applied.position != mark_at
                || chosen.open.insert(key, p.clone()).is_some()
            {
                return Err(cor("inconsistent Strict prewrite"));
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
                visit_event(sub, id, mark_idx, mark_at, chosen, txs)?;
            }
            Ok(())
        }
    }
}

/// Select the greatest closed set of available prefixes. Truncating A can
/// remove evidence for B, so repeat until every remaining decision is whole.
/// Each restart strictly shortens at least one prefix.
pub fn select(windows: &BTreeMap<u64, Window>, prior: Option<&Open>) -> R<Selection> {
    let mut sizes: BTreeMap<_, _> = windows.iter().map(|(id, w)| (*id, w.marks.len())).collect();
    loop {
        let mut chosen = Selection {
            open: prior.cloned().unwrap_or_default(),
            ..Default::default()
        };
        let mut txs = BTreeMap::<Uuid, Seen>::new();
        for (&id, w) in windows {
            for (i, m) in w.marks[..sizes[&id]].iter().enumerate() {
                visit_event(&m.event, id, i, m.at, &mut chosen, &mut txs)?;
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
        if !trim {
            return Ok(chosen);
        }
    }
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
}
