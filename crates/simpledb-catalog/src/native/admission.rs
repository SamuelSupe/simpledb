//! Shared linearization point for timestamp grants, schema barriers and snapshot lifetime.
use super::*;
use sha2::{Digest, Sha256};
use simpledb_common::native::ClockGuard;
use simpledb_storage::engine::native::gate::{Barrier, Decision, Operation, Witness};
use simpledb_tso::native::{Clock, Request, Window};
use std::collections::{BTreeSet, VecDeque};

/// Initial monotonic `security_epoch` for a newly initialized Meta admission state.
/// Valid epochs are always `>= 1` so `0` unambiguously represents "uninitialized / invalidated".
pub const INITIAL_SECURITY_EPOCH: u64 = 1;

fn default_security_epoch() -> u64 {
    INITIAL_SECURITY_EPOCH
}

/// Returns true if a physical metadata key belongs to cluster-level security /
/// tenant / API-key / RBAC metadata (`NS_CLUSTER_META`).
#[inline]
pub fn is_security_meta_key(key: &[u8]) -> bool {
    key.first() == Some(&simpledb_common::codec::NS_CLUSTER_META)
}

/// Inspects a bincode-encoded catalog `Entry` (whose first field is `key: Bytes`)
/// and returns true when its key belongs to security / tenant / API-key / RBAC metadata.
pub fn is_security_definition_entry(raw: &[u8]) -> bool {
    if raw.len() < 9 {
        return false;
    }
    let len = u64::from_le_bytes(raw[..8].try_into().unwrap()) as usize;
    if len == 0 || raw.len().saturating_sub(8) < len {
        return false;
    }
    is_security_meta_key(&raw[8..8 + len])
}

#[derive(Clone, Debug, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct Definitions(pub BTreeMap<u64, Option<Vec<u8>>>);

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum Change {
    Schema {
        expected: u64,
        definitions: Definitions,
    },
    Collect {
        through: u64,
        now: u64,
        retain_ms: u64,
    },
    Revoke(Uuid),
    Rewrite {
        expected: u64,
        definitions: Definitions,
        plan: simpledb_storage::engine::native::gate::Rewrite,
    },
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Job {
    pub barrier: Barrier,
    pub change: Change,
    pub layout: u64,
    pub groups: BTreeMap<u64, (Uuid, u64)>,
    pub decision: Option<Decision>,
    pub finished: BTreeMap<u64, Witness>,
    pub final_at: Option<Position>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Command {
    Reserve(Request),
    Drain(Uuid),
    /// Evidence is reacquisition of the same store's exclusive lock.
    /// Never submitted on the basis of silence or elapsed time.
    Exited(Uuid),
    Protect {
        instance: Uuid,
        floor: u64,
    },
    Pin {
        instance: Uuid,
        reader: Uuid,
        ts: u64,
    },
    Unpin {
        instance: Uuid,
        reader: Uuid,
    },
    Begin {
        job: Uuid,
        change: Change,
    },
    Decide {
        job: Uuid,
        commit: bool,
        prepared: BTreeMap<u64, Witness>,
    },
    Finish {
        job: Uuid,
        done: BTreeMap<u64, Witness>,
    },
    Expose(Uuid),
    UnpinBatch {
        instance: Uuid,
        readers: Vec<Uuid>,
    },
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Query {
    Clock,
    Job(Option<Uuid>),
    Catalog {
        cursor: Option<(Identity, u64)>,
        tables: BTreeSet<u64>,
    },
    Collection {
        wall_ts: u64,
        retain_ms: u64,
    },
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct Collection {
    pub current: u64,
    pub now: u64,
    pub oldest_reader: Option<u64>,
    pub backup_safe_ts: u64,
    pub max_through: u64,
    pub changing: bool,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Reply {
    Window(Window),
    Clock(Box<Summary>),
    Job(Option<Box<Job>>),
    Catalog(Feed),
    Acknowledged,
    Collection(Collection),
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Summary {
    pub sealing: bool,
    pub retiring: bool,
    pub guard: ClockGuard,
    pub latest: Option<Window>,
    pub next: u64,
    pub next_id: u64,
    pub round: u64,
    pub schema: u64,
    pub lower: u64,
    pub floors: BTreeMap<Uuid, u64>,
    pub changing: Option<Operation>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Delta {
    pub at: Position,
    pub version: u64,
    pub values: Definitions,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Feed {
    pub identity: Identity,
    pub from: Option<u64>,
    pub version: u64,
    pub updates: Vec<Delta>,
}
#[derive(Clone, Debug, Default)]
pub struct CatalogCache {
    pub cursor: Option<(Identity, u64)>,
    pub objects: BTreeMap<u64, Vec<u8>>,
}
impl CatalogCache {
    pub fn accept(&mut self, expected: Identity, feed: Feed) -> DbResult<()> {
        if expected != feed.identity
            || feed
                .from
                .is_some_and(|v| self.cursor != Some((expected, v)))
            || (feed.from.is_none()
                && (feed.updates.len() != 1 || feed.updates[0].version != feed.version))
            || feed.from.is_some_and(|start| {
                start.checked_add(feed.updates.len() as u64) != Some(feed.version)
                    || feed
                        .updates
                        .iter()
                        .enumerate()
                        .any(|(i, d)| d.version != start + i as u64 + 1)
            })
        {
            self.cursor = None;
            self.objects.clear();
            return Err(DbError::WriterFenced);
        }
        if feed.from.is_none() {
            self.objects.clear()
        }
        for d in feed.updates {
            for (k, v) in d.values.0 {
                if let Some(v) = v {
                    self.objects.insert(k, v);
                } else {
                    self.objects.remove(&k);
                }
            }
        }
        self.cursor = Some((expected, feed.version));
        Ok(())
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Admission {
    pub clock: Clock,
    pub round: u64,
    pub schema: u64,
    pub gc: u64,
    pub floors: BTreeMap<Uuid, u64>,
    pub current: Option<Uuid>,
    pub jobs: BTreeMap<Uuid, Job>,
    readers: BTreeMap<Uuid, (Uuid, u64)>,
    revoked: BTreeSet<Uuid>,
    drained: BTreeSet<Uuid>,
    definitions: BTreeMap<u64, Vec<u8>>,
    history: VecDeque<Delta>,
    #[serde(default = "default_security_epoch")]
    pub security_epoch: u64,
}
/// Pre-`security_epoch` bincode snapshot layout for backward-compatible Meta checkpoint restore.
#[derive(Deserialize)]
pub(super) struct LegacyAdmission {
    clock: Clock,
    round: u64,
    schema: u64,
    gc: u64,
    floors: BTreeMap<Uuid, u64>,
    current: Option<Uuid>,
    jobs: BTreeMap<Uuid, Job>,
    readers: BTreeMap<Uuid, (Uuid, u64)>,
    revoked: BTreeSet<Uuid>,
    drained: BTreeSet<Uuid>,
    definitions: BTreeMap<u64, Vec<u8>>,
    history: VecDeque<Delta>,
}
impl From<LegacyAdmission> for Admission {
    fn from(l: LegacyAdmission) -> Self {
        Self {
            clock: l.clock,
            round: l.round,
            schema: l.schema,
            gc: l.gc,
            floors: l.floors,
            current: l.current,
            jobs: l.jobs,
            readers: l.readers,
            revoked: l.revoked,
            drained: l.drained,
            definitions: l.definitions,
            history: l.history,
            security_epoch: INITIAL_SECURITY_EPOCH,
        }
    }
}
impl Default for Admission {
    fn default() -> Self {
        Self {
            clock: Default::default(),
            round: 1,
            schema: 1,
            gc: 0,
            floors: Default::default(),
            readers: Default::default(),
            revoked: Default::default(),
            drained: Default::default(),
            current: None,
            jobs: Default::default(),
            definitions: Default::default(),
            history: Default::default(),
            security_epoch: INITIAL_SECURITY_EPOCH,
        }
    }
}
fn busy() -> DbError {
    DbError::ServerBusy("catalog, recovery or snapshot barrier pending".into())
}
fn guard(r: &Recovery) -> DbResult<ClockGuard> {
    if r.active.is_none() {
        return Err(busy());
    }
    Ok(ClockGuard {
        identity: r.owner.identity,
        revision: r.revision,
        exclusive: r.limits.timestamp,
    })
}
impl Job {
    fn check(&self, dir: &Directory, proofs: &BTreeMap<u64, Witness>, done: bool) -> DbResult<()> {
        if self.layout != dir.version
            || self.groups.len() != proofs.len()
            || !self.groups.iter().all(|(id, (group, epoch))| {
                dir.placements
                    .get(id)
                    .is_some_and(|p| p.group.uuid == *group && p.epoch == *epoch)
                    && proofs.get(id).is_some_and(|w| {
                        w.epoch == *epoch
                            && w.position.group == *group
                            && w.position.term != 0
                            && w.position.index != 0
                            && w.barrier == self.barrier
                            && if done {
                                w.decision == self.decision
                            } else {
                                w.decision.is_none()
                            }
                    })
            })
        {
            return Err(DbError::WriterFenced);
        }
        Ok(())
    }
}
impl Admission {
    pub(super) fn successor(&self, limits: simpledb_storage::backup::Limits) -> DbResult<Self> {
        if self.current.is_some()
            || self.clock.next > limits.timestamp
            || self.clock.next_id > limits.id
        {
            return Err(bad("unresolved catalog decision or unprotected clock"));
        }
        let mut next = Self {
            schema: self.schema,
            gc: self.gc,
            definitions: self.definitions.clone(),
            security_epoch: self.security_epoch.max(INITIAL_SECURITY_EPOCH),
            ..Default::default()
        };
        next.clock.skip(limits.timestamp, limits.id)?;
        Ok(next)
    }

    fn pending(&self) -> Option<&Operation> {
        self.current
            .and_then(|j| self.jobs.get(&j))
            .map(|j| &j.barrier.operation)
    }
    fn lower(&self) -> u64 {
        if let Some(Operation::Garbage { through }) = self.pending() {
            *through
        } else {
            self.gc
        }
    }
    fn blocked(&self, instance: Uuid) -> bool {
        instance.is_nil()
            || self.revoked.contains(&instance)
            || self.drained.contains(&instance)
            || matches!(self.pending(),Some(Operation::Revoke{instance:i}) if *i==instance)
    }
    fn oldest_reader(&self) -> Option<u64> {
        self.floors
            .values()
            .chain(self.readers.values().map(|(_, t)| t))
            .copied()
            .min()
    }
    fn safe(&self, through: u64) -> bool {
        self.oldest_reader().is_none_or(|v| v > through)
    }
    fn collection(&self, r: &Recovery, wall_ts: u64, retain_ms: u64) -> DbResult<Collection> {
        let now = wall_ts.min(self.clock.next);
        let oldest_reader = self.oldest_reader();
        let retention = retain_ms
            .max(10_000)
            .checked_mul(1 << simpledb_common::timestamp::TSO_LOGICAL_BITS)
            .ok_or_else(busy)?;
        let max_through = now
            .saturating_sub(retention)
            .min(r.safe_ts)
            .min(oldest_reader.unwrap_or(u64::MAX))
            .saturating_sub(1);
        Ok(Collection {
            current: self.gc,
            now,
            oldest_reader,
            backup_safe_ts: r.safe_ts,
            max_through,
            changing: self.current.is_some() || r.retirement.is_some(),
        })
    }
    pub(super) fn query(&self, dir: &Directory, r: &Recovery, q: &Query) -> DbResult<Reply> {
        Ok(match q {
            Query::Collection { wall_ts, retain_ms } => {
                Reply::Collection(self.collection(r, *wall_ts, *retain_ms)?)
            }
            Query::Clock => Reply::Clock(Box::new(Summary {
                retiring: r.retirement.is_some(),
                sealing: r.closing.as_ref().is_some_and(|c| c.seals.is_empty()),
                guard: guard(r)?,
                latest: self.clock.latest,
                next: self.clock.next,
                next_id: self.clock.next_id,
                round: self.round,
                schema: self.schema,
                lower: self.lower(),
                floors: self.floors.clone(),
                changing: self.pending().cloned(),
            })),
            Query::Job(job) => Reply::Job(
                job.or(self.current)
                    .and_then(|id| self.jobs.get(&id).cloned())
                    .map(Box::new),
            ),
            Query::Catalog { cursor, tables } => {
                guard(r)?;
                let from = cursor
                    .filter(|(i, n)| {
                        *i == dir.identity
                            && *n <= self.schema
                            && (*n == self.schema
                                || self
                                    .history
                                    .front()
                                    .is_some_and(|d| d.version <= n.saturating_add(1)))
                    })
                    .map(|(_, v)| v);
                let mut updates = match from {
                    Some(v) => self
                        .history
                        .iter()
                        .filter(|d| d.version > v)
                        .cloned()
                        .collect::<Vec<_>>(),
                    None => vec![Delta {
                        at: self.history.back().map_or(dir.initialized, |v| v.at),
                        version: self.schema,
                        values: Definitions(
                            self.definitions
                                .iter()
                                .map(|(k, v)| (*k, Some(v.clone())))
                                .collect(),
                        ),
                    }],
                };
                if !tables.is_empty() {
                    for d in &mut updates {
                        d.values.0.retain(|k, _| tables.contains(k));
                    }
                }
                Reply::Catalog(Feed {
                    identity: dir.identity,
                    from,
                    version: self.schema,
                    updates,
                })
            }
        })
    }
    pub(super) fn apply(
        &mut self,
        dir: &Directory,
        r: &Recovery,
        at: Position,
        cmd: Command,
    ) -> DbResult<Reply> {
        let proof = guard(r)?;
        match cmd {
            Command::Reserve(mut req) => {
                req.floor = req.floor.max(r.safe_ts).max(self.lower());
                Ok(Reply::Window(self.clock.reserve(
                    at,
                    req,
                    proof,
                    r.limits.id,
                )?))
            }
            Command::Exited(i) => {
                if i.is_nil() {
                    return Err(DbError::WriterFenced);
                }
                // With no floor no snapshot could have opened. Remember the
                // tombstone anyway to reject a delayed Protect from this owner.
                if !self.floors.contains_key(&i) {
                    self.revoked.insert(i);
                } else {
                    self.drained.insert(i);
                }
                Ok(Reply::Acknowledged)
            }
            Command::Drain(i) => {
                if !self.floors.contains_key(&i)
                    || self.readers.values().any(|(owner, _)| *owner == i)
                {
                    return Err(busy());
                }
                self.drained.insert(i);
                Ok(Reply::Acknowledged)
            }
            Command::Protect { instance, floor } => {
                if self.blocked(instance)
                    || floor <= self.lower()
                    || self.floors.get(&instance).is_some_and(|v| *v > floor)
                {
                    return Err(DbError::WriterFenced);
                }
                proof.next_commit(floor)?;
                self.floors.insert(instance, floor);
                Ok(Reply::Acknowledged)
            }
            Command::Pin {
                instance,
                reader,
                ts,
            } => {
                // A completed collection cannot be undone by retrying on
                // another leader. A pending one can still be aborted.
                if ts <= self.gc && self.gc != 0 {
                    return Err(DbError::SemanticError(format!(
                        "historical snapshot {ts} has expired at GC watermark {}",
                        self.gc
                    )));
                }
                if reader.is_nil()
                    || self.blocked(instance)
                    || !self.floors.contains_key(&instance)
                    || ts <= self.lower()
                    || self
                        .readers
                        .get(&reader)
                        .is_some_and(|v| *v != (instance, ts))
                {
                    return Err(DbError::WriterFenced);
                }
                proof.next_commit(ts)?;
                self.readers.insert(reader, (instance, ts));
                Ok(Reply::Acknowledged)
            }
            Command::Unpin { instance, reader } => {
                if self.readers.get(&reader).is_some_and(|v| v.0 != instance) {
                    return Err(DbError::WriterFenced);
                }
                self.readers.remove(&reader);
                Ok(Reply::Acknowledged)
            }
            Command::UnpinBatch { instance, readers } => {
                for reader in &readers {
                    if self.readers.get(reader).is_some_and(|v| v.0 != instance) {
                        return Err(DbError::WriterFenced);
                    }
                }
                for reader in readers {
                    self.readers.remove(&reader);
                }
                Ok(Reply::Acknowledged)
            }
            Command::Begin { job, change } => {
                if let Some(existing) = self.jobs.get(&job) {
                    return if existing.change == change {
                        Ok(Reply::Job(Some(Box::new(existing.clone()))))
                    } else {
                        Err(DbError::WriterFenced)
                    };
                }
                if job.is_nil()
                    || self.current.is_some()
                    || (dir.fleet.changing().is_some() && !matches!(change, Change::Revoke(_)))
                {
                    return Err(busy());
                }
                let operation = match &change {
                    Change::Rewrite {
                        expected,
                        definitions,
                        plan,
                    } => {
                        if *expected != self.schema
                            || *expected == u64::MAX
                            || definitions.0.is_empty()
                            || plan.parts.is_empty()
                            || plan.tenant == 0
                            || plan.start <= self.gc
                            || plan.commit <= plan.start
                            || plan.commit & 1 == 0
                            || plan.commit >= self.clock.next
                            || plan.commit >= r.limits.timestamp
                            || plan
                                .parts
                                .keys()
                                .any(|id| *id == META || !dir.placements.contains_key(id))
                        {
                            return Err(DbError::WriterFenced);
                        }
                        Operation::Rewrite {
                            before: *expected,
                            digest: Sha256::digest(bincode::serialize(definitions).map_err(bad)?)
                                .into(),
                            plan: plan.clone(),
                        }
                    }
                    Change::Schema {
                        expected,
                        definitions,
                    } => {
                        if *expected != self.schema
                            || *expected == u64::MAX
                            || definitions.0.is_empty()
                        {
                            return Err(DbError::WriterFenced);
                        }
                        Operation::Schema {
                            before: *expected,
                            tables: definitions.0.keys().copied().collect(),
                            digest: Sha256::digest(bincode::serialize(definitions).map_err(bad)?)
                                .into(),
                        }
                    }
                    Change::Collect {
                        through,
                        now,
                        retain_ms,
                    } => {
                        let limits = self.collection(r, *now, *retain_ms)?;
                        if limits.changing
                            || *now != limits.now
                            || *through <= limits.current
                            || *through > limits.max_through
                        {
                            return Err(busy());
                        }
                        Operation::Garbage { through: *through }
                    }
                    Change::Revoke(instance) => {
                        if !self.floors.contains_key(instance) || !self.drained.contains(instance) {
                            return Err(busy());
                        }
                        Operation::Revoke {
                            instance: *instance,
                        }
                    }
                };
                let entry = Job {
                    barrier: Barrier {
                        job,
                        begin: at,
                        operation,
                    },
                    layout: dir.version,
                    change,
                    groups: dir
                        .placements
                        .iter()
                        .filter(|(id, _)| **id != META)
                        .map(|(id, p)| (*id, (p.group.uuid, p.epoch)))
                        .collect(),
                    decision: None,
                    finished: Default::default(),
                    final_at: None,
                };
                self.current = Some(job);
                self.jobs.insert(job, entry);
                self.query(dir, r, &Query::Job(Some(job)))
            }
            Command::Decide {
                job,
                commit,
                prepared,
            } => {
                let j = self.jobs.get(&job).ok_or_else(busy)?;
                if let Some(d) = &j.decision {
                    if d.commit != commit {
                        return Err(DbError::WriterFenced);
                    }
                } else {
                    if self.current != Some(job) {
                        return Err(DbError::WriterFenced);
                    }
                    if commit {
                        j.check(dir, &prepared, false)?;
                        if let Change::Collect { through, .. } = j.change
                            && !self.safe(through)
                        {
                            return Err(busy());
                        }
                    }
                    self.jobs.get_mut(&job).unwrap().decision = Some(Decision { at, commit });
                }
                self.query(dir, r, &Query::Job(Some(job)))
            }
            Command::Finish { job, done } => {
                let j = self.jobs.get_mut(&job).ok_or_else(busy)?;
                if j.finished.is_empty() {
                    if j.decision.is_none() || self.current != Some(job) {
                        return Err(DbError::WriterFenced);
                    }
                    j.check(dir, &done, true)?;
                    j.finished = done;
                }
                self.query(dir, r, &Query::Job(Some(job)))
            }
            Command::Expose(job) => {
                let j = self.jobs.get_mut(&job).ok_or_else(busy)?;
                if j.final_at.is_none() {
                    let d = j.decision.as_ref().ok_or_else(busy)?;
                    if j.finished.is_empty() || self.current != Some(job) {
                        return Err(busy());
                    }
                    if dir.mode == Mode::Strict {
                        let root = r.active.as_ref().ok_or_else(busy)?;
                        for pos in
                            std::iter::once(d.at).chain(j.finished.values().map(|w| w.position))
                        {
                            if root
                                .through
                                .get(&pos.group)
                                .is_none_or(|idx| *idx < pos.index)
                            {
                                return Err(busy());
                            }
                        }
                    }
                    match &j.change {
                        Change::Schema { definitions, .. }
                        | Change::Rewrite { definitions, .. } => {
                            self.schema += 1;
                            let values = if d.commit {
                                definitions.clone()
                            } else {
                                Definitions::default()
                            };
                            let mut security_mutated = false;
                            for (k, v) in &values.0 {
                                if let Some(v) = v {
                                    if is_security_definition_entry(v) {
                                        security_mutated = true;
                                    }
                                    if let Some(prev) = self.definitions.insert(*k, v.clone())
                                        && is_security_definition_entry(&prev)
                                    {
                                        security_mutated = true;
                                    }
                                } else if let Some(prev) = self.definitions.remove(k)
                                    && is_security_definition_entry(&prev)
                                {
                                    security_mutated = true;
                                }
                            }
                            if security_mutated {
                                self.security_epoch = self
                                    .security_epoch
                                    .max(INITIAL_SECURITY_EPOCH)
                                    .saturating_add(1);
                            }
                            self.history.push_back(Delta {
                                at,
                                version: self.schema,
                                values,
                            });
                            while self.history.len() > 256 {
                                self.history.pop_front();
                            }
                        }
                        Change::Revoke(i) if d.commit => {
                            self.drained.remove(i);
                            self.revoked.insert(*i);
                            self.floors.remove(i);
                            self.readers.retain(|_, (owner, _)| owner != i);
                        }
                        Change::Collect { through, .. } if d.commit => self.gc = *through,
                        _ => {}
                    }
                    self.current = None;
                    j.final_at = Some(at);
                    // Prune oldest completed jobs (especially periodic GC `Collect` jobs) so
                    // Meta-Raft state & snapshots never grow unboundedly in long-running clusters.
                    const MAX_RETAINED_DONE_JOBS: usize = 256;
                    if self.jobs.len() > MAX_RETAINED_DONE_JOBS + 16 {
                        let mut done: Vec<(u64, Uuid)> = self
                            .jobs
                            .iter()
                            .filter_map(|(&id, j)| {
                                (id != job)
                                    .then_some(j.final_at.map(|pos| (pos.index, id)))
                                    .flatten()
                            })
                            .collect();
                        if done.len() > MAX_RETAINED_DONE_JOBS {
                            done.sort_unstable();
                            let drop_count = done.len() - MAX_RETAINED_DONE_JOBS;
                            for (_, old_id) in done.into_iter().take(drop_count) {
                                self.jobs.remove(&old_id);
                            }
                        }
                    }
                }
                self.query(dir, r, &Query::Job(Some(job)))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn pins_limit_gc_and_a_missing_router_cannot_be_evicted_by_age() {
        let spec = ClusterSpec::parse(include_bytes!(
            "../../../../deploy/native/cluster.example.json"
        ))
        .unwrap();
        let mut at = Position {
            group: spec.groups().next().unwrap().uuid,
            term: 1,
            index: 2,
        };
        let dir = Directory::initial(&spec, at);
        let mut r = Recovery::new(&spec, Uuid::new_v4());
        r.revision = 1;
        r.limits.timestamp = 90000 << 18;
        r.safe_ts = 70000 << 18;
        r.active = Some(simpledb_common::native::Published {
            strict_delta: false,
            identity: dir.identity,
            sequence: 1,
            round: 1,
            manifest: [1; 32],
            through: Default::default(),
        });
        let mut a = Admission::default();
        a.clock.next = 80000 << 18;
        let instance = Uuid::new_v4();
        let reader = Uuid::new_v4();
        let mut apply = |cmd| {
            at.index += 1;
            a.apply(&dir, &r, at, cmd)
        };
        apply(Command::Protect {
            instance,
            floor: 65000 << 18,
        })
        .unwrap();
        apply(Command::Pin {
            instance,
            reader,
            ts: 10000 << 18,
        })
        .unwrap();
        let begin = |ts: u64| Command::Begin {
            job: Uuid::new_v4(),
            change: Change::Collect {
                through: ts << 18,
                now: 70000 << 18,
                retain_ms: 1,
            },
        };
        assert!(apply(begin(20000)).is_err());
        assert!(apply(Command::Drain(instance)).is_err());
        apply(Command::Unpin { instance, reader }).unwrap();
        assert!(
            apply(Command::Begin {
                job: Uuid::new_v4(),
                change: Change::Revoke(instance)
            })
            .is_err()
        );
        assert!(apply(begin(61000)).is_err());
        let Reply::Job(Some(j)) = apply(begin(40000)).unwrap() else {
            panic!()
        };
        assert!(
            apply(Command::Pin {
                instance,
                reader,
                ts: 10000 << 18
            })
            .is_err()
        );
        assert!(
            apply(Command::Decide {
                job: j.barrier.job,
                commit: true,
                prepared: Default::default()
            })
            .is_err()
        );
        assert_eq!(a.gc, 0);
    }

    #[test]
    fn security_epoch_increments_only_on_security_meta_mutations_and_survives_successor() {
        let spec = ClusterSpec::parse(include_bytes!(
            "../../../../deploy/native/cluster.example.json"
        ))
        .unwrap();
        let mut at = Position {
            group: spec.groups().next().unwrap().uuid,
            term: 1,
            index: 2,
        };
        let dir = Directory::initial(&spec, at);
        let mut r = Recovery::new(&spec, Uuid::new_v4());
        r.revision = 1;
        r.limits.timestamp = 90000 << 18;
        r.safe_ts = 70000 << 18;
        r.active = Some(simpledb_common::native::Published {
            strict_delta: false,
            identity: dir.identity,
            sequence: 1,
            round: 1,
            manifest: [1; 32],
            through: Default::default(),
        });
        let mut a = Admission::default();
        assert_eq!(a.security_epoch, INITIAL_SECURITY_EPOCH);

        #[derive(Serialize)]
        struct FakeEntry {
            key: bytes::Bytes,
            versions: Vec<(u64, Option<bytes::Bytes>)>,
            logical: Option<Vec<u8>>,
        }
        let mk_entry = |key: bytes::Bytes| {
            bincode::serialize(&FakeEntry {
                key,
                versions: vec![(10, Some(bytes::Bytes::from_static(b"{}")))],
                logical: None,
            })
            .unwrap()
        };

        let mut commit_schema = |a: &mut Admission, defs: Definitions| {
            let job = Uuid::new_v4();
            at.index += 1;
            let Reply::Job(Some(j)) = a
                .apply(
                    &dir,
                    &r,
                    at,
                    Command::Begin {
                        job,
                        change: Change::Schema {
                            expected: a.schema,
                            definitions: defs,
                        },
                    },
                )
                .unwrap()
            else {
                panic!()
            };
            let prepared: BTreeMap<u64, Witness> = j
                .groups
                .iter()
                .map(|(&gid, &(guuid, epoch))| {
                    (
                        gid,
                        Witness {
                            epoch,
                            position: Position {
                                group: guuid,
                                index: at.index,
                                term: 1,
                            },
                            barrier: j.barrier.clone(),
                            decision: None,
                        },
                    )
                })
                .collect();
            at.index += 1;
            let Reply::Job(Some(decided)) = a
                .apply(
                    &dir,
                    &r,
                    at,
                    Command::Decide {
                        job,
                        commit: true,
                        prepared,
                    },
                )
                .unwrap()
            else {
                panic!()
            };
            let done: BTreeMap<u64, Witness> = j
                .groups
                .iter()
                .map(|(&gid, &(guuid, epoch))| {
                    (
                        gid,
                        Witness {
                            epoch,
                            position: Position {
                                group: guuid,
                                index: at.index + 1,
                                term: 1,
                            },
                            barrier: j.barrier.clone(),
                            decision: decided.decision.clone(),
                        },
                    )
                })
                .collect();
            at.index += 1;
            a.apply(&dir, &r, at, Command::Finish { job, done })
                .unwrap();
            at.index += 1;
            a.apply(&dir, &r, at, Command::Expose(job)).unwrap();
        };

        // 1. Regular table DDL (NS_TENANT) bumps `schema`, NOT `security_epoch`.
        let tbl_raw = mk_entry(simpledb_common::codec::encode_table_key(1, 1, "orders"));
        assert!(!is_security_definition_entry(&tbl_raw));
        commit_schema(&mut a, Definitions(BTreeMap::from([(100, Some(tbl_raw))])));
        assert_eq!(a.schema, 2);
        assert_eq!(a.security_epoch, INITIAL_SECURITY_EPOCH);

        // 2. Tenant / API-key / RBAC mutation (NS_CLUSTER_META) bumps BOTH `schema` and `security_epoch`!
        let tenant_raw = mk_entry(simpledb_common::codec::encode_tenant_slug_key("acme"));
        assert!(is_security_definition_entry(&tenant_raw));
        commit_schema(
            &mut a,
            Definitions(BTreeMap::from([(200, Some(tenant_raw))])),
        );
        assert_eq!(a.schema, 3);
        assert_eq!(a.security_epoch, INITIAL_SECURITY_EPOCH + 1);

        // 3. Removing a security slot also bumps `security_epoch`.
        commit_schema(&mut a, Definitions(BTreeMap::from([(200, None)])));
        assert_eq!(a.schema, 4);
        assert_eq!(a.security_epoch, INITIAL_SECURITY_EPOCH + 2);

        // 4. Generation successor preserves `security_epoch`.
        let succ = a.successor(r.limits).unwrap();
        assert_eq!(succ.security_epoch, INITIAL_SECURITY_EPOCH + 2);

        // 5. JSON backward compatibility: missing `security_epoch` defaults to INITIAL_SECURITY_EPOCH.
        let mut val = serde_json::to_value(&a).unwrap();
        val.as_object_mut().unwrap().remove("security_epoch");
        let parsed: Admission = serde_json::from_value(val).unwrap();
        assert_eq!(parsed.security_epoch, INITIAL_SECURITY_EPOCH);
    }
}
