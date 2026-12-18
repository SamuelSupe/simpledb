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
    pending: Option<Witness>,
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
            || (a.tables.is_empty() && c.schema != a.schema)
            || a.tables
                .iter()
                .any(|t| self.version.get(t).is_some_and(|v| a.schema < *v))
        {
            return Err(E::WriterFenced);
        }
        if let Some(w) = &self.pending {
            let conflict = match &w.barrier.operation {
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
    ) -> R<Witness> {
        if b.job.is_nil() || b.begin.group != meta || b.begin.term == 0 || b.begin.index == 0 {
            return Err(E::WriterFenced);
        }
        if let Some(w) = self.completed.get(&b.job) {
            return if w.barrier == b && d == w.decision {
                Ok(w.clone())
            } else {
                Err(E::WriterFenced)
            };
        }
        if let Some(w) = &self.pending {
            if w.barrier != b {
                return Err(reject("another barrier is in progress"));
            }
            if d.is_none() && w.epoch == c.epoch {
                return Ok(w.clone());
            }
        } else if b.begin.index <= self.highest || d.as_ref().is_some_and(|d| d.commit) {
            return Err(E::WriterFenced);
        }
        match &b.operation {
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
        if let Some(d) = d {
            if d.at.group != meta
                || d.at.index <= b.begin.index
                || d.at.term < b.begin.term
                || (d.commit && self.pending.as_ref().is_none_or(|w| w.epoch != c.epoch))
            {
                return Err(E::WriterFenced);
            }
            match b.operation {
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
            self.pending = Some(proof.clone());
        }
        self.highest = b.begin.index;
        c.last_changed = at.index;
        Ok(proof)
    }
}

impl DataMachine {
    pub fn check_access(&self, a: &Access) -> R<()> {
        if a.proof.identity != self.identity {
            return Err(E::WriterFenced);
        }
        a.proof.next_commit(a.ts)?;
        let s = self.active.read();
        s.state.gates.check(&s.state.cursor, a)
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
