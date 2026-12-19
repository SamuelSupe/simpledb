//! Barriers replicated by every affected data group. A completed or aborted
//! operation remains a fence even after its coordinator has gone away.
use super::*;
use simpledb_common::native::ClockGuard;
use std::collections::BTreeSet;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Operation {
    Schema {
        before: u64,
        tables: BTreeSet<u64>,
        digest: [u8; 32],
    },
    Garbage {
        through: u64,
    },
    Revoke {
        instance: Uuid,
    },
    Rewrite {
        before: u64,
        digest: [u8; 32],
        plan: Rewrite,
    },
}
/// Only the per-stream digests enter M. A prepared participant holds its own
/// redo in its snapshot. Neither a timeout nor a local restart resolves it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Rewrite {
    pub tenant: Tid,
    pub start: u64,
    pub commit: u64,
    pub parts: BTreeMap<u64, [u8; 32]>,
}
impl Rewrite {
    pub fn digest(writes: &[WriteOp]) -> R<[u8; 32]> {
        let bytes = bincode::serialize(writes).map_err(int_err)?;
        if bytes.len() > 16 << 20 {
            return Err(E::Unsupported(
                "DDL rewrite exceeds 16 MiB in a single stream".into(),
            ));
        }
        Ok(sum(&bytes))
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Barrier {
    pub job: Uuid,
    pub begin: Position,
    pub operation: Operation,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Decision {
    pub at: Position,
    pub commit: bool,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Witness {
    pub position: Position,
    pub epoch: u64,
    pub barrier: Barrier,
    pub decision: Option<Decision>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Access {
    pub instance: Uuid,
    pub ts: u64,
    pub proof: ClockGuard,
    pub tables: Vec<u64>,
    pub schema: u64,
    pub epoch: u64,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(super) struct Gates {
    pending: Option<(Witness, Vec<WriteOp>)>,
    completed: BTreeMap<Uuid, Witness>,
    revoked: BTreeSet<Uuid>,
    version: BTreeMap<u64, u64>,
    highest: u64,
}
impl Gates {
    pub(super) fn check(&self, c: &Frontier, a: &Access) -> R<()> {
        if a.instance.is_nil()
            || self.revoked.contains(&a.instance)
            || a.ts <= c.gc
            || a.epoch != c.epoch
            || a.schema > c.schema
            || a.schema == 0
            || self.version.get(&0).is_some_and(|v| a.schema < *v)
            || (a.tables.is_empty() && c.schema != a.schema)
            || a.tables
                .iter()
                .any(|t| self.version.get(t).is_some_and(|v| a.schema < *v))
        {
            return Err(E::WriterFenced);
        }
        if let Some((w, _)) = &self.pending {
            let conflict = match &w.barrier.operation {
                Operation::Rewrite { .. } => true,
                Operation::Schema { tables, .. } => {
                    a.tables.is_empty() || a.tables.iter().any(|t| tables.contains(t))
                }
                Operation::Garbage { through } => a.ts <= *through,
                Operation::Revoke { instance } => *instance == a.instance,
            };
            if conflict {
                return Err(E::ServerBusy("data barrier pending".into()));
            }
        }
        Ok(())
    }
    pub(super) fn apply(
        &mut self,
        meta: Uuid,
        c: &mut Frontier,
        at: Position,
        b: Barrier,
        d: Option<Decision>,
        rows: Vec<WriteOp>,
    ) -> R<(Witness, Vec<WriteOp>)> {
        if b.job.is_nil() || b.begin.group != meta || b.begin.term == 0 || b.begin.index == 0 {
            return Err(E::WriterFenced);
        }
        if let Some(w) = self.completed.get(&b.job) {
            return if w.barrier == b && d == w.decision {
                Ok((w.clone(), vec![]))
            } else {
                Err(E::WriterFenced)
            };
        }
        if let Some((w, _)) = &self.pending {
            if w.barrier != b {
                return Err(reject("another barrier is in progress"));
            }
            if d.is_none() && w.epoch == c.epoch {
                return Ok((w.clone(), vec![]));
            }
        } else if b.begin.index <= self.highest || d.as_ref().is_some_and(|d| d.commit) {
            return Err(E::WriterFenced);
        }
        match &b.operation {
            Operation::Rewrite { before, .. } if *before != c.schema || *before == u64::MAX => {
                return Err(E::WriterFenced);
            }
            Operation::Schema { before, tables, .. }
                if *before != c.schema || *before == u64::MAX || tables.is_empty() =>
            {
                return Err(reject("invalid schema barrier"));
            }
            Operation::Garbage { through } if *through <= c.gc => {
                return Err(reject("old safe point"));
            }
            Operation::Revoke { instance } if instance.is_nil() => return Err(E::WriterFenced),
            _ => {}
        }
        let proof = Witness {
            position: at,
            epoch: c.epoch,
            barrier: b.clone(),
            decision: d.clone(),
        };
        let mut committed = vec![];
        if let Some(d) = d {
            if d.at.group != meta
                || d.at.index <= b.begin.index
                || d.at.term < b.begin.term
                || (d.commit
                    && self
                        .pending
                        .as_ref()
                        .is_none_or(|(w, _)| w.epoch != c.epoch))
            {
                return Err(E::WriterFenced);
            }
            match b.operation {
                Operation::Rewrite { before, .. } => {
                    c.schema = before + 1;
                    self.version.insert(0, c.schema);
                    if d.commit {
                        committed = self.pending.take().unwrap().1;
                    }
                }
                Operation::Schema { before, tables, .. } => {
                    c.schema = before + 1;
                    for t in tables {
                        self.version.insert(t, c.schema);
                    }
                }
                Operation::Garbage { through } if d.commit => c.gc = through,
                Operation::Revoke { instance } if d.commit => {
                    self.revoked.insert(instance);
                }
                _ => {}
            }
            self.pending = None;
            self.completed.insert(b.job, proof.clone());
        } else {
            self.pending = Some((proof.clone(), rows));
        }
        self.highest = b.begin.index;
        c.last_changed = at.index;
        Ok((proof, committed))
    }
    pub(super) fn prune_completed(&mut self) {
        const KEEP_RECENT: usize = 1024;
        if self.completed.len() <= KEEP_RECENT {
            return;
        }
        let mut entries: Vec<(u64, Uuid)> = self
            .completed
            .iter()
            .map(|(&job, w)| (w.position.index, job))
            .collect();
        let excess = self.completed.len().saturating_sub(KEEP_RECENT);
        entries.select_nth_unstable(excess);
        for (_, job) in entries.into_iter().take(excess) {
            self.completed.remove(&job);
        }
    }
}

impl DataMachine {
    pub fn has_barrier(&self, job: Uuid) -> bool {
        let a = self.active.read();
        let g = &a.state.gates;
        g.completed.contains_key(&job)
            || g.pending
                .as_ref()
                .is_some_and(|(w, _)| w.barrier.job == job)
    }
    pub(super) fn fence(
        &self,
        state: &mut State,
        core: &LsmCore,
        at: Position,
        b: Barrier,
        d: Option<Decision>,
        rows: Vec<WriteOp>,
    ) -> R<ResultData> {
        let cur = &mut state.cursor;
        if cur.closing.is_some() {
            return Err(E::ServerBusy("round closing".into()));
        }
        if d.is_none() && state.transactions.blocks(&b.operation) {
            return Err(E::ServerBusy("unresolved transaction at barrier".into()));
        }
        if d.is_none()
            && let Operation::Garbage { through } = b.operation
            && core
                .lock_table
                .min_active_lock_start_ts()
                .is_some_and(|ts| ts <= through)
        {
            return Err(E::ServerBusy(
                "safe point blocked by unresolved locks".into(),
            ));
        }
        if !rows.is_empty() && (d.is_some() || !matches!(b.operation, Operation::Rewrite { .. })) {
            return Err(E::WriterFenced);
        }
        if d.is_none()
            && let Operation::Rewrite { plan, .. } = &b.operation
            && !state.gates.completed.contains_key(&b.job)
            && state.gates.pending.is_none()
        {
            if cur.timestamp > plan.start
                || plan.start <= cur.gc
                || plan.commit <= plan.start
                || cur.lsn == u64::MAX
            {
                return Err(reject("DDL snapshot changed before fence"));
            }
            if self.mode == Mode::Strict && !state.pending.is_empty() {
                return Err(E::ServerBusy(
                    "previous versions awaiting publication".into(),
                ));
            }
            if let Some(hash) = plan.parts.get(&self.group.id) {
                if rows.is_empty() {
                    return Err(E::ServerBusy("DDL redo not yet staged".into()));
                }
                if &Rewrite::digest(&rows)? != hash
                    || rows
                        .iter()
                        .any(|op| extract_tenant_id(op.key()) != Some(plan.tenant))
                {
                    return Err(E::WriterFenced);
                }
            } else if !rows.is_empty() {
                return Err(E::WriterFenced);
            }
        }
        let (w, edits) = state.gates.apply(self.meta, cur, at, b, d, rows)?;
        if w.position == at {
            cur.last_business = at.index;
            cur.staged_ddl_bytes = state.gates.pending.as_ref().map_or(0, |(_, ops)| {
                ops.iter().map(|w| w.approx_bytes() as u64).sum::<u64>()
            });
            state.strict.catalog(at, cur.lsn);
        }
        core.atoms[A_GC_SP].store(cur.gc, REL);
        if let Operation::Rewrite { plan, digest, .. } = &w.barrier.operation
            && !edits.is_empty()
        {
            let bytes = edits.iter().map(|op| op.approx_bytes() as u64).sum();
            let batch = BatchCommand {
                request: w.barrier.job,
                tenant: plan.tenant,
                expected_lsn: cur.lsn,
                schema: cur.schema,
                epoch: cur.epoch,
                round: cur.round,
                timestamp: plan.commit,
                unix_ms: plan.commit >> 18,
                writes: edits,
            };
            self.apply_batch(state, core, at, batch, *digest, bytes)?;
        }
        Ok(ResultData::Witness(w))
    }
    pub fn check_access(&self, a: &Access) -> R<()> {
        if a.proof.identity != self.identity {
            return Err(E::WriterFenced);
        }
        a.proof.next_commit(a.ts)?;
        let s = self.active.read();
        s.state.gates.check(&s.state.cursor, a)
    }
    /// Atomically bind a local follower view to the leader's visibility
    /// proof. A data entry can be applied long before its Strict release.
    pub fn certified_view(&self, a: &Access, required: &Frontier) -> R<DataView> {
        if a.proof.identity != self.identity {
            return Err(E::WriterFenced);
        }
        a.proof.next_commit(a.ts)?;
        let s = self.active.read();
        let cur = &s.state.cursor;
        s.state.gates.check(cur, a)?;
        if cur.activated != required.activated
            || cur.visible_lsn < required.visible_lsn
            || cur.protected_index < required.protected_index
            || cur.publication < required.publication
        {
            return Err(E::ServerBusy(
                "local replica behind visibility proof".into(),
            ));
        }
        Ok(DataView::new(s.core.clone(), cur.visible_ts))
    }
    pub fn observe(&self, ts: u64) {
        self.active.read().core.lock_table.observe_ts(ts);
    }
    pub fn max_read(&self) -> u64 {
        self.active.read().core.lock_table.max_read_ts()
    }
    pub fn check_write(&self, ts: u64) -> R<()> {
        let a = self.active.read();
        let cur = &a.state.cursor;
        if let Some(proof) = cur.clock {
            proof.next_commit(ts.saturating_sub(1))?;
            if ts <= a.core.lock_table.max_read_ts() || ts <= cur.gc {
                return Err(reject("commit behind reader or garbage collection"));
            }
        }
        Ok(())
    }
}
