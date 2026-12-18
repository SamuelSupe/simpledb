//! Bootstrap and publication authority are part of the Meta state machine.
use super::*;
use simpledb_common::native::Published;
use simpledb_storage::backup::{Authority, Lifecycle, Limits, Owner, Publication};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Prepared {
    pub position: Position,
    pub applied: BTreeMap<u64, u64>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum RecoveryOp {
    Grant {
        node: u64,
        term: u64,
    },
    Ready {
        groups: BTreeMap<u64, Prepared>,
    },
    Accepted(Box<Publication>),
    Extended {
        publisher: Authority,
        revision: u64,
        limits: Limits,
    },
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Recovery {
    pub owner: Owner,
    pub grant: Option<Authority>,
    pub ready: Option<Position>,
    pub active: Option<Published>,
    pub limits: Limits,
    pub revision: u64,
    pub safe_ts: u64,
}
impl Recovery {
    pub fn new(spec: &ClusterSpec, lineage: Uuid) -> Self {
        Self {
            owner: Owner::new(spec, lineage),
            grant: None,
            ready: None,
            active: None,
            limits: Limits::default(),
            revision: 0,
            safe_ts: 0,
        }
    }
    pub(super) fn apply(&mut self, dir: &Directory, at: Position, op: RecoveryOp) -> DbResult<()> {
        match op {
            RecoveryOp::Grant { node, term } => {
                if term != at.term || !dir.placements[&META].peers.values().any(|n| *n == node) {
                    return Err(DbError::WriterFenced);
                }
                if let Some(grant) = self.grant {
                    if term < grant.grant.term || (term == grant.grant.term && grant.node != node) {
                        return Err(DbError::WriterFenced);
                    }
                    if term == grant.grant.term {
                        return Ok(());
                    }
                }
                self.grant = Some(Authority { node, grant: at });
            }
            RecoveryOp::Ready { groups } => {
                if groups.len() != dir.placements.len()
                    || !dir.placements.iter().all(|(id, p)| {
                        groups.get(id).is_some_and(|g| {
                            g.position.group == p.group.uuid
                                && g.position.index > 0
                                && g.position.term > 0
                                && p.peers.len() == 3
                                && p.peers.keys().all(|v| {
                                    g.applied.get(v).is_some_and(|i| *i >= g.position.index)
                                })
                        })
                    })
                {
                    return Err(DbError::ServerBusy(
                        "all initial voters must apply bootstrap".into(),
                    ));
                }
                self.ready.get_or_insert(at);
            }
            RecoveryOp::Accepted(p) => {
                let head = &p.head;
                let m = &p.manifest;
                let tip = head
                    .tip
                    .as_ref()
                    .ok_or_else(|| bad("root lacks a manifest"))?;
                let decision = self.ready.ok_or_else(|| bad("activation missing"))?;
                if head.owner != self.owner
                    || head.owner != m.owner
                    || head.lifecycle != Lifecycle::Active
                    || self.grant != Some(head.publisher)
                    || head.publisher.grant.term != at.term
                    || m.sequence != head.sequence
                    || p.proof != m.proof(tip.digest)
                    || head.limits.timestamp <= m.safe_ts
                    || head.limits.id == 0
                    || p.proof.through.len() != dir.placements.len()
                    || m.safe_ts < self.safe_ts
                    || !dir.placements.values().all(|p| {
                        p.group.id == META || p.group.uuid != decision.group && p.peers.len() >= 3
                    })
                    || !dir.placements.values().all(|placement| {
                        p.proof.through.get(&placement.group.uuid).is_some_and(|i| {
                            *i > 0 && (placement.group.id != META || *i >= decision.index)
                        })
                    })
                    || self.active.as_ref().is_some_and(|old| {
                        old.sequence > m.sequence
                            || (old.sequence == m.sequence && old != &p.proof)
                            || old
                                .through
                                .iter()
                                .any(|(id, i)| p.proof.through.get(id).is_none_or(|n| n < i))
                    })
                {
                    return Err(DbError::WriterFenced);
                }
                self.safe_ts = m.safe_ts;
                self.revision = self.revision.max(head.revision);
                self.active = Some(p.proof);
                self.limits = self.limits.merge(head.limits);
            }
            RecoveryOp::Extended {
                publisher,
                revision,
                limits,
            } => {
                if self.active.is_none()
                    || publisher.grant.term != at.term
                    || self.grant != Some(publisher)
                    || revision < self.revision
                    || self.limits.merge(limits) != limits
                {
                    return Err(DbError::WriterFenced);
                }
                self.revision = revision;
                self.limits = limits;
            }
        }
        Ok(())
    }
}
