//! The only source of authorization for replica replacements is a committed
//! Meta decision. Group membership is observed separately, never inferred from
//! having sent the last request. Physical movement preserves the logical LS epoch.
use super::*;
use simpledb_common::native::Placement as Policy;
use simpledb_storage::backup::Authority;
use std::collections::BTreeSet;
mod balance;
mod maintenance;
pub use balance::{Automation, Balance, Control, Election, Reason, Switch};
pub use maintenance::{Checkpoint, Maintenance, NATIVE_FORMAT, Pod, Window};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Failure {
    Offline,
    FailedReplica,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Repair {
    pub group: u64,
    pub peer: u64,
    pub source: u64,
    pub witnesses: Vec<u64>,
    pub term: u64,
    pub leader: u64,
    pub meta_term: u64,
    pub elapsed_ms: u64,
    pub observations: u64,
    pub cause: Failure,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Intent {
    Join(Node),
    Drain(u64),
    Maintain(Maintenance),
    Repair(Repair),
    Balance(Balance),
}
impl Intent {
    pub fn automatic_move(&self) -> bool {
        matches!(self, Self::Repair(_)) || matches!(self,Self::Balance(p) if !p.transfer())
    }
    pub fn node(&self) -> u64 {
        match self {
            Self::Join(n) => n.id,
            Self::Drain(n) => *n,
            Self::Maintain(m) => m.node,
            Self::Repair(r) => r.source,
            Self::Balance(p) => p.source,
        }
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Request {
    pub job: Uuid,
    pub expected: u64,
    pub intent: Intent,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Resources {
    pub free: BTreeMap<u64, u64>,
    pub bytes: BTreeMap<u64, u64>,
    pub degraded: bool,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Move {
    pub group: u64,
    pub from: u64,
    pub to: u64,
    pub source: u64,
    pub target: u64,
    pub before: BTreeMap<u64, u64>,
    pub bytes: u64,
    pub zones: usize,
}
impl Move {
    pub fn after(&self) -> BTreeMap<u64, u64> {
        let mut next = self.before.clone();
        next.remove(&self.from);
        next.insert(self.to, self.target);
        next
    }
}
#[derive(Clone, Debug, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Phase {
    Joining,
    Draining,
    Quiescing,
    Offline,
    Transferring,
    Inconclusive,
    Adding,
    Catching(Position),
    Promoting,
    Joint,
    Verifying,
    Cancelling,
    Finalizing,
    Completed,
    Cancelled,
    /// The new configuration is committed and verified by a quorum, but
    /// another voter has since failed. No successful repair is reported.
    Degraded,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Stop {
    pub identity: Identity,
    pub node: u64,
    pub store: Uuid,
    pub peer_cert_sha256: Option<[u8; 32]>,
    pub instance: Uuid,
    pub job: Uuid,
    pub at: Position,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Job {
    pub request: Request,
    pub accepted: Position,
    pub phase: Phase,
    pub changes: Vec<Move>,
    pub completed: Vec<Position>,
    pub reserved: BTreeMap<u64, u64>,
    pub cancel: bool,
    pub unavailable: Option<u64>,
    pub stop: Option<Stop>,
    pub window: Option<Box<Window>>,
    pub election: Option<Election>,
    pub finished: Option<Position>,
}
impl Job {
    pub fn current(&self) -> Option<&Move> {
        self.changes.get(self.completed.len())
    }
    pub fn running(&self) -> bool {
        self.finished.is_none()
    }
    pub fn adding(&self) -> bool {
        matches!(
            self.phase,
            Phase::Adding
                | Phase::Catching(_)
                | Phase::Promoting
                | Phase::Joint
                | Phase::Verifying
                | Phase::Cancelling
        )
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Fleet {
    pub revision: u64,
    pub repairs: u64,
    pub control: Control,
    pub last_repair: Option<Uuid>,
    /// Tickets for replacement must never reuse a disk known to have lost a log.
    pub failed_stores: BTreeSet<Uuid>,
    pub next_peer: u64,
    pub current: Option<Job>,
    pub retired: BTreeMap<u64, Stop>,
    pub invalid_peers: BTreeSet<(u64, u64)>,
}
impl Fleet {
    pub(super) fn new(spec: &ClusterSpec) -> Self {
        Self {
            revision: 1,
            repairs: 0,
            control: Default::default(),
            last_repair: None,
            failed_stores: Default::default(),
            next_peer: spec
                .nodes
                .iter()
                .map(|n| n.id)
                .max()
                .unwrap_or(0)
                .saturating_add(1)
                .max(1 << 32),
            current: None,
            retired: Default::default(),
            invalid_peers: Default::default(),
        }
    }
    pub fn changing(&self) -> Option<&Move> {
        self.current
            .as_ref()
            .filter(|j| j.adding())
            .and_then(Job::current)
    }
    pub fn quiescing(&self, node: u64, instance: Uuid) -> bool {
        self.draining(node)
            || self.current.as_ref().is_some_and(
                |j| matches!(&j.request.intent, Intent::Maintain(t) if t.matches(node,instance)),
            )
    }
    pub fn draining(&self, node: u64) -> bool {
        self.current
            .as_ref()
            .is_some_and(|j| matches!(j.request.intent,Intent::Drain(id) if id==node))
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Command {
    Submit(Request, Resources),
    Advance {
        job: Uuid,
        revision: u64,
        evidence: Evidence,
        observed_ms: u64,
    },
    Unavailable {
        job: Uuid,
        revision: u64,
        peer: u64,
        term: u64,
        observations: u64,
        elapsed_ms: u64,
        cause: Failure,
    },
    Cancel {
        job: Uuid,
        revision: u64,
    },
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct Departure {
    pub instance: Uuid,
    pub publisher: Authority,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Evidence {
    Ready,
    Election(Election),
    Prepared(Checkpoint),
    Rejoined(Checkpoint),
    Learner(Position),
    CaughtUp,
    EnteredJoint,
    LeftJoint,
    Stable(Position),
    CancelFence(Position),
    Finished(Option<Departure>),
}

fn conflict(s: &str) -> DbError {
    DbError::WriteConflict(format!("membership: {s}"))
}
fn busy(s: &str) -> DbError {
    DbError::ServerBusy(format!("membership: {s}"))
}
pub fn zones(
    policy: Policy,
    voters_count: usize,
    nodes: &BTreeMap<u64, Node>,
    peers: &BTreeMap<u64, u64>,
    meta: bool,
) -> DbResult<usize> {
    if peers.len() != voters_count {
        return Err(conflict("unexpected voter count for group"));
    }
    let voters = peers
        .values()
        .map(|id| nodes.get(id).ok_or_else(|| conflict("unknown member")))
        .collect::<DbResult<Vec<_>>>()?;
    policy.check(&voters, meta)
}

impl Directory {
    pub fn routes(&self, id: u64) -> BTreeMap<u64, u64> {
        let mut peers = self
            .placements
            .get(&id)
            .map(|p| p.peers.clone())
            .unwrap_or_default();
        if let Some(m) = self.fleet.changing().filter(|m| m.group == id) {
            peers.insert(m.to, m.target);
        }
        peers
    }
    pub fn hosts(&self, node: u64) -> BTreeMap<u64, u64> {
        self.placements
            .keys()
            .filter_map(|&id| {
                self.routes(id)
                    .into_iter()
                    .find_map(|(peer, n)| (n == node).then_some((id, peer)))
            })
            .collect()
    }
    pub fn plan(
        &self,
        spec: &ClusterSpec,
        req: &Request,
        r: &Resources,
        at: Position,
    ) -> DbResult<Job> {
        if req.job.is_nil() || req.expected != self.fleet.revision {
            return Err(conflict("stale layout version or invalid job"));
        }
        if self.fleet.current.is_some() {
            return Err(busy("another placement operation is in progress"));
        }
        let mut nodes = self.nodes.clone();
        let phase = match &req.intent {
            Intent::Join(n) => {
                if nodes.contains_key(&n.id)
                    || self.fleet.retired.contains_key(&n.id)
                    || self.fleet.retired.values().any(|old| {
                        old.store == n.store_id
                            || (n.peer_cert_sha256.is_some()
                                && old.peer_cert_sha256 == n.peer_cert_sha256)
                    })
                {
                    return Err(conflict("node, certificate or store identity already used"));
                }
                n.validate()?;
                nodes.insert(n.id, n.clone());
                let mut check = spec.clone();
                check.nodes = nodes.values().cloned().collect();
                check.meta = self.placements[&META].peers.values().copied().collect();
                for g in self.placements.values().filter(|p| p.group.id != META) {
                    check
                        .streams
                        .insert(g.group.name.clone(), g.peers.values().copied().collect());
                }
                check.validate()?;
                Phase::Joining
            }
            Intent::Maintain(m) => m.check(self, r)?,
            Intent::Balance(plan) => plan.check(self, spec, r, at)?,
            Intent::Repair(f) => {
                if self.fleet.control.paused.contains(&Automation::Repair) {
                    return Err(busy("automatic repair paused"));
                }
                let p = self.placements.get(&f.group).ok_or(DbError::WriterFenced)?;
                let target_voters = spec.voters;
                let need_quorum = simpledb_common::native::quorum(target_voters);
                let surviving = p
                    .peers
                    .iter()
                    .filter(|(peer, _)| **peer != f.peer)
                    .map(|(_, &n)| n)
                    .collect::<BTreeSet<_>>();
                let witness_set = f.witnesses.iter().copied().collect::<BTreeSet<_>>();
                if target_voters < 3
                    || p.peers.len() != target_voters
                    || p.peers.get(&f.peer) != Some(&f.source)
                    || witness_set.len() != f.witnesses.len()
                    || witness_set.len() < need_quorum
                    || !witness_set.is_subset(&surviving)
                    || !p
                        .peers
                        .get(&f.leader)
                        .is_some_and(|n| witness_set.contains(n))
                    || f.leader == f.peer
                    || f.term == 0
                    || f.meta_term != at.term
                    || (f.group == META && f.term != at.term)
                    || f.elapsed_ms < spec.scheduling.offline_grace_ms
                    || f.observations < 3
                {
                    return Err(conflict(
                        "repair requires continuous failure, a surviving quorum of witnesses and a current M term",
                    ));
                }
                Phase::Adding
            }
            Intent::Drain(id) => {
                if !nodes.contains_key(id) || nodes.len() <= spec.voters {
                    return Err(conflict(
                        "draining requires more active hosts than the configured voter count",
                    ));
                }
                Phase::Draining
            }
        };
        let mut counts = nodes
            .keys()
            .map(|&n| (n, 0usize))
            .collect::<BTreeMap<_, _>>();
        for p in self.placements.values().filter(|p| p.group.id != META) {
            for id in p.peers.values() {
                *counts.get_mut(id).ok_or(DbError::WriterFenced)? += 1;
            }
        }
        let mut changes = vec![];
        let mut reserved = BTreeMap::<u64, u64>::new();
        let mut next = self.fleet.next_peer;
        let mut groups = self.placements.keys().copied().collect::<Vec<_>>();
        groups.sort_by_key(|&g| (g == META, g));
        for group in groups {
            // A join with a missing voter adds capacity first. Leave every
            // placement unchanged until the deficit is independently confirmed.
            if matches!(&req.intent, Intent::Maintain(_))
                || matches!(&req.intent, Intent::Join(_)) && r.degraded
            {
                break;
            }
            if matches!(&req.intent,Intent::Balance(p) if p.transfer() || p.group!=group)
                || matches!(&req.intent,Intent::Repair(f) if f.group!=group)
            {
                continue;
            }
            let before = &self.placements[&group].peers;
            let bytes = r.bytes.get(&group).copied().unwrap_or(0).max(1 << 20);
            let mut choices = vec![];
            let existing = zones(spec.placement, spec.voters, &nodes, before, group == META)?;
            for (&from, &source) in before {
                for &target in nodes.keys() {
                    if self.fleet.failed_stores.contains(&nodes[&target].store_id)
                        || before.values().any(|&v| v == target)
                    {
                        continue;
                    }
                    match &req.intent {
                        Intent::Join(n)
                            if group == META
                                || target != n.id
                                || counts[&source] <= counts[&target] + 1 =>
                        {
                            continue;
                        }
                        Intent::Drain(n) if source != *n || target == *n => continue,
                        Intent::Balance(p) if from != p.from || target != p.target => continue,
                        Intent::Repair(f) if from != f.peer => continue,
                        _ => {}
                    }
                    let mut peers = before.clone();
                    peers.insert(from, target);
                    let Ok(coverage) =
                        zones(spec.placement, spec.voters, &nodes, &peers, group == META)
                    else {
                        continue;
                    };
                    if let Intent::Balance(p) = &req.intent
                        && (coverage < existing || p.reason == Reason::Zone && coverage == existing)
                    {
                        continue;
                    }
                    let total = reserved
                        .get(&target)
                        .copied()
                        .unwrap_or(0)
                        .saturating_add(bytes);
                    if let Intent::Join(_) = req.intent {
                        if coverage < existing {
                            continue;
                        }
                    } else if r
                        .free
                        .get(&target)
                        .is_none_or(|free| free.saturating_sub(spec.dr.reserve_disk_bytes) < total)
                    {
                        continue;
                    }
                    choices.push((
                        std::cmp::Reverse(coverage),
                        counts[&target],
                        std::cmp::Reverse(counts[&source]),
                        target,
                        source,
                        from,
                    ));
                }
            }
            choices.sort();
            let Some((std::cmp::Reverse(zones), _, _, target, source, from)) =
                choices.first().copied()
            else {
                if req.intent.automatic_move() {
                    return Err(busy(
                        "no healthy target meeting host, zone, role and disk reservations",
                    ));
                }
                if let Intent::Drain(id) = req.intent
                    && before.values().any(|&n| n == id)
                {
                    return Err(busy(
                        "no eligible host, zone or disk capacity for evacuation",
                    ));
                }
                continue;
            };
            *reserved.entry(target).or_default() = reserved
                .get(&target)
                .copied()
                .unwrap_or(0)
                .checked_add(bytes)
                .ok_or(DbError::WriterFenced)?;
            if group != META {
                *counts.get_mut(&target).unwrap() += 1;
                *counts.get_mut(&source).unwrap() -= 1;
            }
            changes.push(Move {
                group,
                from,
                to: next,
                source,
                target,
                before: before.clone(),
                bytes,
                zones,
            });
            next = next.checked_add(1).ok_or(DbError::WriterFenced)?;
        }
        Ok(Job {
            request: req.clone(),
            accepted: at,
            phase,
            changes,
            completed: vec![],
            reserved,
            cancel: false,
            unavailable: None,
            stop: None,
            window: None,
            election: None,
            finished: None,
        })
    }
}

impl Image {
    pub(super) fn schedule(
        &mut self,
        spec: &ClusterSpec,
        at: Position,
        cmd: Command,
    ) -> DbResult<MetaReply> {
        let id = match &cmd {
            Command::Submit(req, _) => req.job,
            Command::Advance { job, .. }
            | Command::Unavailable { job, .. }
            | Command::Cancel { job, .. } => *job,
        };
        let current = self.layout.fleet.current.as_ref();
        let previous = self
            .history
            .get(&id)
            .or_else(|| current.filter(|j| j.request.job == id));
        if let (Command::Submit(req, _), Some(old)) = (&cmd, previous) {
            if req != &old.request {
                return Err(conflict(
                    "request identity reused with different parameters",
                ));
            }
            return self.query(&MetaQuery::Job(id));
        }
        if self.recovery.active.is_none()
            || self.recovery.retirement.is_some()
            || self.admission.current.is_some()
        {
            return Err(busy("activation, retirement or catalog barrier"));
        }
        // Do not expose half of a rejected transition, including reservations.
        let mut d = self.layout.clone();
        let mut observed_ms = 0;
        let mut job = match cmd {
            Command::Submit(req, r) => {
                let j = d.plan(spec, &req, &r, at)?;
                if let Intent::Join(n) = &req.intent {
                    d.nodes.insert(n.id, n.clone());
                }
                d.fleet.next_peer = d
                    .fleet
                    .next_peer
                    .checked_add(j.changes.len() as u64)
                    .ok_or(DbError::WriterFenced)?;
                j
            }
            Command::Advance {
                job,
                revision,
                evidence,
                observed_ms: now,
            } => {
                observed_ms = now;
                let mut j = d.take(job, revision)?;
                // The scheduler may lose leadership after reading the object
                // store. Never forward a stale publisher proof into a new term.
                if let Evidence::Finished(Some(proof)) = &evidence
                    && (!matches!(j.request.intent, Intent::Drain(id) if id != proof.publisher.node)
                        || j.cancel
                        || proof.publisher.grant.term != at.term
                        || Some(proof.publisher) != self.recovery.grant)
                {
                    return Err(DbError::WriterFenced);
                }
                d.advance(spec, at, &mut j, evidence)?;
                j
            }
            Command::Unavailable {
                job,
                revision,
                peer,
                term,
                observations,
                elapsed_ms,
                cause,
            } => {
                let mut j = d.take(job, revision)?;
                let can_unavail = j.request.intent.automatic_move()
                    || (matches!(j.request.intent, Intent::Drain(_)) && j.phase == Phase::Verifying);
                if !can_unavail
                    || j.unavailable.is_some()
                    || term != at.term
                    || observations < 3
                    || elapsed_ms < spec.scheduling.offline_grace_ms
                {
                    return Err(conflict(
                        "automatic repair interruption lacks fresh failure evidence",
                    ));
                }
                let m = j.current().cloned().ok_or(DbError::WriterFenced)?;
                let node = match j.phase {
                    Phase::Adding | Phase::Catching(_) | Phase::Promoting
                        if peer == m.to
                            || matches!(j.request.intent, Intent::Balance(_))
                                && m.before.contains_key(&peer) =>
                    {
                        // Never assume that a timed out promotion did not commit.
                        // A leader will either finish the joint or fence the old learner.
                        j.cancel = true;
                        j.phase = Phase::Cancelling;
                        if peer == m.to {
                            m.target
                        } else {
                            m.before[&peer]
                        }
                    }
                    Phase::Verifying => {
                        let node = *m.after().get(&peer).ok_or(DbError::WriterFenced)?;
                        j.unavailable = Some(peer);
                        node
                    }
                    _ => return Err(conflict("cannot abandon a voting configuration")),
                };
                if cause == Failure::FailedReplica {
                    d.fleet.failed_stores.insert(d.nodes[&node].store_id);
                }
                j
            }
            Command::Cancel { job, revision } => {
                let mut j = d.take(job, revision)?;
                // BUG-C2: Allow cancelling stalled Join/Maintain jobs in addition to Drain so
                // an unreachable joining/quiesced node cannot permanently deadlock `fleet.current`.
                let next_phase = match (&j.request.intent, j.phase) {
                    (Intent::Drain(_), Phase::Draining) => Phase::Finalizing,
                    (Intent::Drain(_), Phase::Adding | Phase::Catching(_) | Phase::Promoting) => {
                        Phase::Cancelling
                    }
                    (Intent::Drain(_), p) => p,
                    (Intent::Join(_), Phase::Joining) => Phase::Finalizing,
                    (Intent::Join(_), Phase::Adding | Phase::Catching(_) | Phase::Promoting) => {
                        Phase::Cancelling
                    }
                    (Intent::Maintain(_), Phase::Quiescing | Phase::Offline) => Phase::Finalizing,
                    _ => return Err(conflict("job cannot be cancelled in its current phase")),
                };
                j.cancel = true;
                j.phase = next_phase;
                j
            }
        };
        d.fleet.revision = d
            .fleet
            .revision
            .checked_add(1)
            .ok_or(DbError::WriterFenced)?;
        if job.running() {
            d.fleet.current = Some(job);
        } else {
            job.reserved.clear();
            d.fleet
                .control
                .finish(&job, observed_ms, spec.scheduling.cooldown_ms);
            if matches!(job.request.intent, Intent::Repair(_)) && !job.completed.is_empty() {
                if job.phase == Phase::Completed {
                    d.fleet.repairs = d.fleet.repairs.saturating_add(1);
                    d.fleet.last_repair = Some(id);
                }
                if let Intent::Repair(f) = &job.request.intent
                    && f.cause == Failure::FailedReplica
                {
                    d.fleet.failed_stores.insert(d.nodes[&f.source].store_id);
                }
            }
            self.history.insert(id, job);
            const MAX_HISTORY_JOBS: usize = 512;
            while self.history.len() > MAX_HISTORY_JOBS {
                let Some(oldest_id) = self
                    .history
                    .iter()
                    .min_by_key(|(k, j)| {
                        let pos = j.finished.unwrap_or(j.accepted);
                        (pos.term, pos.index, **k)
                    })
                    .map(|(k, _)| *k)
                else {
                    break;
                };
                self.history.remove(&oldest_id);
            }
        }
        self.layout = d;
        self.query(&MetaQuery::Job(id))
    }
}
impl Directory {
    fn take(&mut self, job: Uuid, revision: u64) -> DbResult<Job> {
        if self.fleet.revision != revision {
            return Err(conflict("another scheduler advanced"));
        }
        self.fleet
            .current
            .take()
            .filter(|j| j.request.job == job)
            .ok_or_else(|| conflict("not the active job"))
    }
    fn advance(
        &mut self,
        spec: &ClusterSpec,
        at: Position,
        j: &mut Job,
        evidence: Evidence,
    ) -> DbResult<()> {
        let cur = j.current().cloned();
        let check = |p: Position| -> DbResult<()> {
            let m = cur.as_ref().ok_or(DbError::WriterFenced)?;
            let group = self.placements.get(&m.group).ok_or(DbError::WriterFenced)?;
            if p.group != group.group.uuid || p.index == 0 || p.term == 0 || group.peers != m.before
            {
                return Err(DbError::WriterFenced);
            }
            Ok(())
        };
        j.phase = match (j.phase, evidence) {
            (Phase::Quiescing, Evidence::Prepared(p)) => self.maintain(j, at, p, false)?,
            (Phase::Quiescing | Phase::Offline, Evidence::Rejoined(p)) => {
                self.maintain(j, at, p, true)?
            }
            (Phase::Transferring, Evidence::Election(result)) => {
                self.election(spec, j, at, result)?
            }
            (Phase::Joining | Phase::Draining, Evidence::Ready) => {
                if cur.is_some() {
                    Phase::Adding
                } else {
                    Phase::Finalizing
                }
            }
            (Phase::Adding, Evidence::Learner(pos)) => {
                check(pos)?;
                Phase::Catching(pos)
            }
            (Phase::Catching(_), Evidence::CaughtUp) => Phase::Promoting,
            (Phase::Promoting | Phase::Cancelling, Evidence::EnteredJoint) => {
                if j.request.intent.automatic_move() {
                    j.cancel = false;
                }
                Phase::Joint
            }
            (Phase::Joint, Evidence::LeftJoint) => Phase::Verifying,
            (Phase::Verifying, Evidence::Stable(pos)) => {
                check(pos)?;
                let m = cur.unwrap();
                let peers = m.after();
                zones(spec.placement, spec.voters, &self.nodes, &peers, m.group == META)?;
                self.placements.get_mut(&m.group).unwrap().peers = peers;
                self.fleet.invalid_peers.insert((m.group, m.from));
                self.fleet.control.verified_leaders.remove(&m.group);
                let held = j.reserved.get_mut(&m.target).ok_or(DbError::WriterFenced)?;
                *held = held.checked_sub(m.bytes).ok_or(DbError::WriterFenced)?;
                j.completed.push(pos);
                if j.cancel || j.unavailable.is_some() || j.current().is_none() {
                    Phase::Finalizing
                } else {
                    Phase::Adding
                }
            }
            (Phase::Cancelling, Evidence::CancelFence(pos)) => {
                check(pos)?;
                let m = cur.unwrap();
                self.fleet.invalid_peers.insert((m.group, m.to));
                Phase::Finalizing
            }
            (Phase::Finalizing, Evidence::Finished(departure)) => {
                j.finished = Some(at);
                if j.unavailable.is_some() {
                    let degraded_ok = (j.request.intent.automatic_move() && j.completed.len() == 1)
                        || (matches!(j.request.intent, Intent::Drain(_)) && !j.completed.is_empty());
                    if !degraded_ok {
                        return Err(DbError::WriterFenced);
                    }
                    j.phase = Phase::Degraded;
                    return Ok(());
                }
                if j.cancel {
                    // CD-17: Remove phantom joining node from `self.nodes` when cancelling a
                    // stalled Join before any placement references it.
                    if let Intent::Join(n) = &j.request.intent
                        && j.completed.is_empty()
                        && !self
                            .placements
                            .values()
                            .any(|p| p.peers.values().any(|&node| node == n.id))
                    {
                        self.nodes.remove(&n.id);
                    }
                    return {
                        j.phase = Phase::Cancelled;
                        Ok(())
                    };
                }
                if let Intent::Drain(id) = j.request.intent {
                    if j.completed.len() != j.changes.len()
                        || self
                            .placements
                            .values()
                            .any(|p| p.peers.values().any(|&n| n == id))
                    {
                        return Err(busy("voters still depend on draining node"));
                    }
                    let n = self.nodes.remove(&id).ok_or(DbError::WriterFenced)?;
                    let cert = Stop {
                        identity: self.identity,
                        node: id,
                        store: n.store_id,
                        peer_cert_sha256: n.peer_cert_sha256,
                        instance: departure
                            .map(|p| p.instance)
                            .filter(|i| !i.is_nil())
                            .ok_or(DbError::WriterFenced)?,
                        job: j.request.job,
                        at,
                    };
                    self.fleet.retired.insert(id, cert.clone());
                    j.stop = Some(cert);
                }
                Phase::Completed
            }
            _ => return Err(conflict("out-of-order membership evidence")),
        };
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    pub(super) fn fixture() -> (ClusterSpec, Image, Position, Request, Resources) {
        let mut spec = ClusterSpec::parse(include_bytes!(
            "../../../../deploy/native/cluster.example.json"
        ))
        .unwrap();
        let mut n = spec.nodes[0].clone();
        n.id = 4;
        n.store_id = Uuid::new_v4();
        n.host = "db-4".into();
        n.zone = Some("zone-4".into());
        n.internal = "http://127.0.0.1:19104".into();
        n.sql = "http://127.0.0.1:19004".into();
        spec.nodes.push(n);
        spec.validate().unwrap();
        let at = Position {
            group: spec.groups().next().unwrap().uuid,
            index: 2,
            term: 1,
        };
        let mut r = Recovery::new(&spec, Uuid::new_v4());
        r.active = Some(simpledb_common::native::Published {
            identity: spec.identity,
            sequence: 1,
            round: 1,
            strict_delta: false,
            through: Default::default(),
            manifest: [1; 32],
        });
        let image = Image {
            layout: Directory::initial(&spec, at),
            history: Default::default(),
            recovery: r,
            admission: Default::default(),
            objects: Default::default(),
            buckets: vec![],
        };
        let req = Request {
            job: Uuid::new_v4(),
            expected: image.layout.fleet.revision,
            intent: Intent::Drain(1),
        };
        let r = Resources {
            degraded: false,
            free: BTreeMap::from([(4, spec.dr.reserve_disk_bytes + (4 << 20))]),
            bytes: BTreeMap::new(),
        };
        (spec, image, at, req, r)
    }
    #[test]
    fn repair_requires_current_survivors_independent_capacity_and_the_full_grace() {
        let (mut spec, mut image, at, req, mut r) = fixture();
        let f = Repair {
            group: META,
            peer: 3,
            source: 3,
            witnesses: vec![1, 2],
            term: at.term,
            leader: 1,
            meta_term: at.term,
            elapsed_ms: spec.scheduling.offline_grace_ms,
            observations: 3,
            cause: Failure::Offline,
        };
        let check = |d: &Directory, spec: &ClusterSpec, r: &Resources, f: Repair| {
            d.plan(
                spec,
                &Request {
                    intent: Intent::Repair(f),
                    ..req.clone()
                },
                r,
                at,
            )
        };
        let j = check(&image.layout, &spec, &r, f.clone()).unwrap();
        assert_eq!(j.changes.len(), 1);
        assert_eq!(j.changes[0].target, 4);
        assert_eq!(j.changes[0].from, 3);
        assert_eq!(j.reserved[&4], 1 << 20);
        for bad in [
            Repair {
                witnesses: vec![1, 1],
                ..f.clone()
            },
            Repair {
                witnesses: vec![1, 3],
                ..f.clone()
            },
            Repair {
                leader: 3,
                ..f.clone()
            },
            Repair {
                observations: 2,
                ..f.clone()
            },
            Repair {
                elapsed_ms: f.elapsed_ms - 1,
                ..f.clone()
            },
            Repair {
                meta_term: 2,
                ..f.clone()
            },
            Repair {
                term: 2,
                ..f.clone()
            },
            Repair {
                source: 4,
                ..f.clone()
            },
        ] {
            assert!(check(&image.layout, &spec, &r, bad).is_err());
        }
        let disk = image.layout.nodes[&4].store_id;
        image.layout.fleet.failed_stores.insert(disk);
        assert!(check(&image.layout, &spec, &r, f.clone()).is_err());
        image.layout.fleet.failed_stores.clear();
        r.free.insert(4, spec.dr.reserve_disk_bytes + (1 << 20) - 1);
        assert!(check(&image.layout, &spec, &r, f.clone()).is_err());
        r.free.insert(4, spec.dr.reserve_disk_bytes + (1 << 20));
        spec.placement = Policy::RequireThreeZones;
        image.layout.nodes.get_mut(&4).unwrap().zone = Some("ZONE-1".into());
        assert!(check(&image.layout, &spec, &r, f).is_err());
    }
    #[test]
    fn evacuation_checks_the_whole_reservation_and_the_final_meta_placement() {
        let (mut s, mut i, at, mut req, mut r) = fixture();
        let j = i.layout.plan(&s, &req, &r, at).unwrap();
        assert_eq!(j.changes.len(), 4);
        assert_eq!(j.changes.last().unwrap().group, META);
        assert_eq!(j.reserved[&4], 4 << 20);
        *r.free.get_mut(&4).unwrap() -= 1;
        assert!(i.layout.plan(&s, &req, &r, at).is_err());
        *r.free.get_mut(&4).unwrap() += 1;
        req.expected += 1;
        assert!(i.layout.plan(&s, &req, &r, at).is_err());
        req.expected -= 1;
        i.layout.nodes.get_mut(&4).unwrap().meta = false;
        assert!(i.layout.plan(&s, &req, &r, at).is_err());
        i.layout.nodes.get_mut(&4).unwrap().meta = true;
        i.layout.nodes.get_mut(&4).unwrap().host = "DB-2".into();
        assert!(i.layout.plan(&s, &req, &r, at).is_err());
        i.layout.nodes.get_mut(&4).unwrap().host = "db-4".into();
        s.placement = Policy::RequireThreeZones;
        i.layout.nodes.get_mut(&4).unwrap().zone = Some("ZONE-3".into());
        assert!(i.layout.plan(&s, &req, &r, at).is_err());
    }

    #[test]
    fn stop_requires_a_live_grant_in_the_committing_meta_term() {
        let (s, mut image, mut at, mut req, r) = fixture();
        req.intent = Intent::Drain(4);
        let job = req.job;
        image.schedule(&s, at, Command::Submit(req, r)).unwrap();
        let publisher = Authority { node: 1, grant: at };
        image.recovery.grant = Some(publisher);
        let revision = image.layout.fleet.revision;
        at.index += 1;
        image
            .schedule(
                &s,
                at,
                Command::Advance {
                    job,
                    revision,
                    observed_ms: 100,
                    evidence: Evidence::Ready,
                },
            )
            .unwrap();
        let frozen = image.layout.clone();
        let proof = Departure {
            publisher,
            instance: Uuid::new_v4(),
        };
        let advance = |proof| Command::Advance {
            job,
            revision: frozen.fleet.revision,
            observed_ms: 101,
            evidence: Evidence::Finished(Some(proof)),
        };
        at.index += 1;
        at.term += 1;
        assert!(image.schedule(&s, at, advance(proof)).is_err());
        let successor = Authority { node: 2, grant: at };
        image.recovery.grant = Some(successor);
        at.index += 1;
        let wrong_grant = Authority {
            node: 1,
            ..successor
        };
        assert!(
            image
                .schedule(
                    &s,
                    at,
                    advance(Departure {
                        publisher: wrong_grant,
                        ..proof
                    })
                )
                .is_err()
        );
        assert_eq!(image.layout, frozen);
        assert!(!image.history.contains_key(&job));
        at.index += 1;
        image
            .schedule(
                &s,
                at,
                advance(Departure {
                    publisher: successor,
                    ..proof
                }),
            )
            .unwrap();
        let stop = image.history[&job].stop.as_ref().unwrap();
        assert_eq!((stop.at, stop.instance, stop.node), (at, proof.instance, 4));
    }

    #[test]
    fn cancellation_fences_late_add_or_finishes_an_already_committed_joint() {
        for joint in [false, true] {
            let (s, mut image, mut at, req, resources) = fixture();
            let id = req.job;
            let submit = Command::Submit(req, resources);
            image.schedule(&s, at, submit.clone()).unwrap();
            let after = image.layout.clone();
            image.schedule(&s, at, submit.clone()).unwrap();
            assert_eq!(image.layout, after);
            let mut step = |img: &mut Image, cmd: Option<Evidence>| {
                at.index += 1;
                let revision = img.layout.fleet.revision;
                let c = match cmd {
                    None => Command::Cancel { job: id, revision },
                    Some(evidence) => Command::Advance {
                        job: id,
                        revision,
                        observed_ms: 100,
                        evidence,
                    },
                };
                img.schedule(&s, at, c).map(|_| ())
            };
            let m = after.fleet.current.as_ref().unwrap().changes[0].clone();
            let proof = Position {
                group: after.placements[&m.group].group.uuid,
                index: 23,
                term: 2,
            };
            step(&mut image, Some(Evidence::Ready)).unwrap();
            assert_eq!(image.layout.routes(m.group).get(&m.to), Some(&m.target));
            step(&mut image, Some(Evidence::Learner(proof))).unwrap();
            step(&mut image, Some(Evidence::CaughtUp)).unwrap();
            step(&mut image, None).unwrap();
            let frozen = image.layout.clone();
            assert!(step(&mut image, Some(Evidence::Finished(None))).is_err());
            assert_eq!(image.layout, frozen);
            if joint {
                step(&mut image, Some(Evidence::EnteredJoint)).unwrap();
                step(&mut image, Some(Evidence::LeftJoint)).unwrap();
                step(&mut image, Some(Evidence::Stable(proof))).unwrap();
                assert_eq!(image.layout.placements[&m.group].peers, m.after());
            } else {
                step(&mut image, Some(Evidence::CancelFence(proof))).unwrap();
                assert_eq!(image.layout.placements[&m.group].peers, m.before);
            }
            assert!(
                image
                    .layout
                    .fleet
                    .invalid_peers
                    .contains(&(m.group, if joint { m.from } else { m.to }))
            );
            assert!(step(&mut image, Some(Evidence::Learner(proof))).is_err());
            step(&mut image, Some(Evidence::Finished(None))).unwrap();
            assert!(image.layout.fleet.retired.is_empty());
            let saved = &image.history[&id];
            assert!(saved.cancel && saved.reserved.is_empty() && saved.stop.is_none());
            assert_eq!(saved.completed.len(), usize::from(joint));
            assert!(image.layout.fleet.current.is_none());
        }
    }

    #[test]
    fn bug_c2_cancel_join_maintain_and_drain_verifying_unavailable_unblocks_fleet() {
        // 1. Stalled Join in Phase::Joining can be cancelled and clears `fleet.current`.
        {
            let (s, mut image, mut at, _, resources) = fixture();
            let join_id = Uuid::new_v4();
            let mut new_node = s.nodes[0].clone();
            new_node.id = 5;
            new_node.store_id = Uuid::new_v4();
            new_node.host = "db-5".into();
            new_node.zone = Some("zone-5".into());
            new_node.internal = "http://127.0.0.1:19105".into();
            new_node.sql = "http://127.0.0.1:19005".into();
            let req = Request {
                job: join_id,
                expected: image.layout.fleet.revision,
                intent: Intent::Join(new_node.clone()),
            };
            image.schedule(&s, at, Command::Submit(req, resources.clone())).unwrap();
            assert_eq!(image.layout.fleet.current.as_ref().unwrap().phase, Phase::Joining);
            at.index += 1;
            let rev = image.layout.fleet.revision;
            image.schedule(&s, at, Command::Cancel { job: join_id, revision: rev }).unwrap();
            assert_eq!(image.layout.fleet.current.as_ref().unwrap().phase, Phase::Finalizing);
            at.index += 1;
            let rev = image.layout.fleet.revision;
            image.schedule(&s, at, Command::Advance {
                job: join_id, revision: rev, observed_ms: 200, evidence: Evidence::Finished(None),
            }).unwrap();
            assert!(image.layout.fleet.current.is_none());
            assert_eq!(image.history[&join_id].phase, Phase::Cancelled);
            // CD-17: Cancelled stalled Join must remove phantom node 5 from Directory.nodes
            // and allow re-submitting a Join with the same node ID/host/store/endpoints.
            assert!(
                !image.layout.nodes.contains_key(&5),
                "CD-17: cancelled stalled Join must not leak phantom node 5 in Directory.nodes"
            );
            image.layout.validate(&s).unwrap();
            at.index += 1;
            let retry_id = Uuid::new_v4();
            let retry_req = Request {
                job: retry_id,
                expected: image.layout.fleet.revision,
                intent: Intent::Join(new_node),
            };
            image.schedule(&s, at, Command::Submit(retry_req, resources)).unwrap();
            assert!(image.layout.nodes.contains_key(&5));
        }

        // 2. Stalled Maintain in Phase::Quiescing can be cancelled and clears `fleet.current`.
        {
            let (s, mut image, mut at, _, resources) = fixture();
            let m_id = Uuid::new_v4();
            let n4 = &image.layout.nodes[&4];
            let req = Request {
                job: m_id,
                expected: image.layout.fleet.revision,
                intent: Intent::Maintain(Maintenance {
                    node: 4,
                    store: n4.store_id,
                    instance: Uuid::new_v4(),
                    pod: None,
                    format: NATIVE_FORMAT,
                }),
            };
            image.schedule(&s, at, Command::Submit(req, resources)).unwrap();
            assert_eq!(image.layout.fleet.current.as_ref().unwrap().phase, Phase::Quiescing);
            at.index += 1;
            let rev = image.layout.fleet.revision;
            image.schedule(&s, at, Command::Cancel { job: m_id, revision: rev }).unwrap();
            assert_eq!(image.layout.fleet.current.as_ref().unwrap().phase, Phase::Finalizing);
            at.index += 1;
            let rev = image.layout.fleet.revision;
            image.schedule(&s, at, Command::Advance {
                job: m_id, revision: rev, observed_ms: 200, evidence: Evidence::Finished(None),
            }).unwrap();
            assert!(image.layout.fleet.current.is_none());
            assert_eq!(image.history[&m_id].phase, Phase::Cancelled);
        }

        // 3. Drain stuck in Phase::Verifying with an unavailable third voter transitions via
        // `Command::Unavailable` -> `Phase::Degraded` instead of deadlocking `fleet.current`.
        {
            let (s, mut image, mut at, req, resources) = fixture();
            let id = req.job;
            image.schedule(&s, at, Command::Submit(req, resources)).unwrap();
            let m = image.layout.fleet.current.as_ref().unwrap().changes[0].clone();
            let proof = Position { group: image.layout.placements[&m.group].group.uuid, index: 30, term: 2 };
            for ev in [Evidence::Ready, Evidence::Learner(proof), Evidence::CaughtUp, Evidence::EnteredJoint, Evidence::LeftJoint] {
                at.index += 1;
                let rev = image.layout.fleet.revision;
                image.schedule(&s, at, Command::Advance { job: id, revision: rev, observed_ms: 150, evidence: ev }).unwrap();
            }
            assert_eq!(image.layout.fleet.current.as_ref().unwrap().phase, Phase::Verifying);
            let victim_peer = *m.after().keys().next().unwrap();
            at.index += 1;
            let rev = image.layout.fleet.revision;
            image.schedule(&s, at, Command::Unavailable {
                job: id,
                revision: rev,
                peer: victim_peer,
                term: at.term,
                observations: 3,
                elapsed_ms: s.scheduling.offline_grace_ms,
                cause: Failure::Offline,
            }).unwrap();
            assert_eq!(image.layout.fleet.current.as_ref().unwrap().unavailable, Some(victim_peer));
            at.index += 1;
            let rev = image.layout.fleet.revision;
            image.schedule(&s, at, Command::Advance { job: id, revision: rev, observed_ms: 300, evidence: Evidence::Stable(proof) }).unwrap();
            assert_eq!(image.layout.fleet.current.as_ref().unwrap().phase, Phase::Finalizing);
            at.index += 1;
            let rev = image.layout.fleet.revision;
            image.schedule(&s, at, Command::Advance { job: id, revision: rev, observed_ms: 350, evidence: Evidence::Finished(None) }).unwrap();
            assert!(image.layout.fleet.current.is_none());
            assert_eq!(image.history[&id].phase, Phase::Degraded);
        }
    }

    fn sized_fixture(
        voters: usize,
        node_count: usize,
        placement: Policy,
        zone_fn: impl Fn(usize) -> Option<String>,
    ) -> (ClusterSpec, Image, Position, Resources) {
        let mut spec = ClusterSpec::parse(include_bytes!(
            "../../../../deploy/native/cluster.example.json"
        ))
        .unwrap();
        spec.voters = voters;
        spec.placement = placement;
        spec.nodes = (1..=node_count)
            .map(|i| Node {
                id: i as u64,
                store_id: Uuid::new_v4(),
                host: format!("db-{i}"),
                zone: zone_fn(i),
                sql: format!("http://127.0.0.1:{}", 19000 + i),
                internal: format!("http://127.0.0.1:{}", 19100 + i),
                peer_cert_sha256: None,
                meta: true,
                data: true,
            })
            .collect();
        let initial_voters: Vec<u64> = (1..=voters as u64).collect();
        spec.meta = initial_voters.clone();
        spec.streams = BTreeMap::from([
            ("ls-0".into(), initial_voters.clone()),
            ("ls-1".into(), initial_voters),
        ]);
        spec.default_cell = "ls-0".into();
        spec.validate().unwrap();
        let at = Position {
            group: spec.groups().next().unwrap().uuid,
            index: 2,
            term: 1,
        };
        let mut r = Recovery::new(&spec, Uuid::new_v4());
        r.active = Some(simpledb_common::native::Published {
            identity: spec.identity,
            sequence: 1,
            round: 1,
            strict_delta: false,
            through: Default::default(),
            manifest: [1; 32],
        });
        let image = Image {
            layout: Directory::initial(&spec, at),
            history: Default::default(),
            recovery: r,
            admission: Default::default(),
            objects: Default::default(),
            buckets: vec![],
        };
        let res = Resources {
            degraded: false,
            free: (1..=node_count as u64)
                .map(|id| (id, spec.dr.reserve_disk_bytes + (64 << 20)))
                .collect(),
            bytes: BTreeMap::new(),
        };
        (spec, image, at, res)
    }

    #[test]
    fn single_voter_drain_repair_and_recovery_rules() {
        // 1-node 1-voter cluster cannot drain its sole node.
        let (spec_1, img_1, at_1, res_1) =
            sized_fixture(1, 1, Policy::PreferZone, |i| Some(format!("z-{i}")));
        let drain_1 = Request {
            job: Uuid::new_v4(),
            expected: img_1.layout.fleet.revision,
            intent: Intent::Drain(1),
        };
        assert!(img_1.layout.plan(&spec_1, &drain_1, &res_1, at_1).is_err());

        // 2-node 1-voter cluster CAN drain node 1 -> node 2 across all 3 groups (ls-0, ls-1, meta).
        let (spec_2, mut img_2, at_2, res_2) =
            sized_fixture(1, 2, Policy::PreferZone, |i| Some(format!("z-{i}")));
        let drain_2 = Request {
            job: Uuid::new_v4(),
            expected: img_2.layout.fleet.revision,
            intent: Intent::Drain(1),
        };
        let job = img_2.layout.plan(&spec_2, &drain_2, &res_2, at_2).unwrap();
        assert_eq!(job.changes.len(), 3);
        assert!(job.changes.iter().all(|m| m.source == 1 && m.target == 2));
        assert_eq!(job.changes.last().unwrap().group, META);

        // Automatic Repair is rejected for 1-voter clusters (no surviving quorum).
        let repair_1 = Request {
            job: Uuid::new_v4(),
            expected: img_2.layout.fleet.revision,
            intent: Intent::Repair(Repair {
                group: META,
                peer: 1,
                source: 1,
                witnesses: vec![],
                term: at_2.term,
                leader: 1,
                meta_term: at_2.term,
                elapsed_ms: spec_2.scheduling.offline_grace_ms,
                observations: 3,
                cause: Failure::Offline,
            }),
        };
        assert!(img_2.layout.plan(&spec_2, &repair_1, &res_2, at_2).is_err());

        // RecoveryOp::Ready accepts 1-voter placements when voter 1 applied bootstrap.
        let ready_groups = img_2
            .layout
            .placements
            .iter()
            .map(|(&id, p)| {
                (
                    id,
                    recovery::Prepared {
                        position: Position {
                            group: p.group.uuid,
                            index: 2,
                            term: 1,
                        },
                        applied: BTreeMap::from([(1, 2)]),
                    },
                )
            })
            .collect();
        img_2
            .recovery
            .apply(&img_2.layout, at_2, recovery::RecoveryOp::Ready { groups: ready_groups })
            .unwrap();
        assert_eq!(img_2.recovery.ready, Some(at_2));
    }

    #[test]
    fn five_voter_drain_repair_anti_quorum_zones_and_recovery_rules() {
        // 5-node 5-voter cluster cannot drain without a 6th host.
        let (spec_5, img_5, at_5, res_5) = sized_fixture(
            5,
            5,
            Policy::RequireThreeZones,
            |i| Some(format!("z-{}", ((i - 1) % 3) + 1)),
        );
        let drain_5 = Request {
            job: Uuid::new_v4(),
            expected: img_5.layout.fleet.revision,
            intent: Intent::Drain(1),
        };
        assert!(img_5.layout.plan(&spec_5, &drain_5, &res_5, at_5).is_err());

        // 6-node 5-voter cluster with zones [z1, z2, z3, z1, z2, z3]:
        // Initial voters [1,2,3,4,5] have z1:2, z2:2, z3:1.
        // Node 6 is in z3 -> draining node 1 (z1) gives z1:1, z2:2, z3:2 (valid anti-quorum!).
        let (spec_6, mut img_6, at_6, res_6) = sized_fixture(
            5,
            6,
            Policy::RequireThreeZones,
            |i| Some(format!("z-{}", ((i - 1) % 3) + 1)),
        );
        let drain_6 = Request {
            job: Uuid::new_v4(),
            expected: img_6.layout.fleet.revision,
            intent: Intent::Drain(1),
        };
        let drain_job = img_6.layout.plan(&spec_6, &drain_6, &res_6, at_6).unwrap();
        assert_eq!(drain_job.changes.len(), 3);
        assert!(drain_job.changes.iter().all(|m| m.source == 1 && m.target == 6));

        // If node 6 were in z1 while replacing node 3 (z3), that would give z1:3, z2:2, z3:0 -> REJECTED!
        let mut bad_zone_img = img_6.clone();
        bad_zone_img.layout.nodes.get_mut(&6).unwrap().zone = Some("z-1".into());
        let drain_3 = Request {
            job: Uuid::new_v4(),
            expected: bad_zone_img.layout.fleet.revision,
            intent: Intent::Drain(3),
        };
        assert!(
            bad_zone_img
                .layout
                .plan(&spec_6, &drain_3, &res_6, at_6)
                .is_err(),
            "5-voter evacuation placing 3 voters in one zone must be rejected under RequireThreeZones"
        );

        // Repair on 5-voter group:
        // - 4 witnesses (1 node failed) -> OK
        // - 3 witnesses (2 nodes failed simultaneously, still quorum=3) -> OK
        // - 2 witnesses (< quorum 3) -> REJECTED
        let mk_repair = |witnesses: Vec<u64>| Request {
            job: Uuid::new_v4(),
            expected: img_6.layout.fleet.revision,
            intent: Intent::Repair(Repair {
                group: META,
                peer: 5,
                source: 5,
                witnesses,
                term: at_6.term,
                leader: 1,
                meta_term: at_6.term,
                elapsed_ms: spec_6.scheduling.offline_grace_ms,
                observations: 3,
                cause: Failure::Offline,
            }),
        };
        let r4 = img_6
            .layout
            .plan(&spec_6, &mk_repair(vec![1, 2, 3, 4]), &res_6, at_6)
            .unwrap();
        assert_eq!(r4.changes[0].from, 5);
        assert_eq!(r4.changes[0].target, 6);

        let r3 = img_6
            .layout
            .plan(&spec_6, &mk_repair(vec![1, 2, 3]), &res_6, at_6)
            .unwrap();
        assert_eq!(r3.changes[0].target, 6);

        assert!(
            img_6
                .layout
                .plan(&spec_6, &mk_repair(vec![1, 2]), &res_6, at_6)
                .is_err(),
            "5-voter repair with only 2 witnesses (< quorum 3) must fail"
        );
        assert!(
            img_6
                .layout
                .plan(&spec_6, &mk_repair(vec![1, 2, 2]), &res_6, at_6)
                .is_err(),
            "duplicate witnesses must fail"
        );
        assert!(
            img_6
                .layout
                .plan(&spec_6, &mk_repair(vec![2, 3, 4]), &res_6, at_6)
                .is_err(),
            "witnesses missing leader 1 must fail"
        );

        // RecoveryOp::Ready requires all 5 voters to have applied bootstrap.
        let ready_5 = |applied_ids: &[u64]| {
            img_6
                .layout
                .placements
                .iter()
                .map(|(&id, p)| {
                    (
                        id,
                        recovery::Prepared {
                            position: Position {
                                group: p.group.uuid,
                                index: 2,
                                term: 1,
                            },
                            applied: applied_ids.iter().map(|&v| (v, 2)).collect(),
                        },
                    )
                })
                .collect()
        };
        assert!(
            img_6
                .recovery
                .apply(
                    &img_6.layout,
                    at_6,
                    recovery::RecoveryOp::Ready {
                        groups: ready_5(&[1, 2, 3, 4]),
                    },
                )
                .is_err()
        );
        img_6
            .recovery
            .apply(
                &img_6.layout,
                at_6,
                recovery::RecoveryOp::Ready {
                    groups: ready_5(&[1, 2, 3, 4, 5]),
                },
            )
            .unwrap();
        assert_eq!(img_6.recovery.ready, Some(at_6));
    }
}
