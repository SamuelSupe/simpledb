//! Bootstrap and publication authority are part of the Meta state machine.
use super::*;
use simpledb_common::native::Published;
use simpledb_storage::backup::{Authority, Cut, Lifecycle, Limits, Owner, Publication, Seal};
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Closing {
    pub cut: Cut,
    pub seals: BTreeMap<u64, Seal>,
}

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
    Sealed {
        round: u64,
        seals: BTreeMap<u64, Seal>,
    },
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
    pub closing: Option<Closing>,
    pub baseline: Option<simpledb_storage::backup::Manifest>,
    pub replay_bytes: u64,
    pub fast_batches: u64,
    /// Set in the same M entry that irrevocably closes the final round.
    pub retirement: Option<Uuid>,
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
            closing: None,
            baseline: None,
            replay_bytes: 0,
            fast_batches: 0,
            retirement: None,
        }
    }
    pub(super) fn apply(&mut self, dir: &Directory, at: Position, op: RecoveryOp) -> DbResult<()> {
        match op {
            RecoveryOp::Sealed { round, seals } => {
                let c = self.closing.as_mut().ok_or(DbError::WriterFenced)?;
                if c.cut.round != round
                    || seals.len() != c.cut.groups.len()
                    || (!c.seals.is_empty() && c.seals != seals)
                    || !seals.iter().all(|(id, s)| s.covers(&c.cut, *id))
                {
                    return Err(DbError::WriterFenced);
                }
                c.seals = seals;
            }
            RecoveryOp::Grant { node, term } => {
                if term != at.term || !dir.routes(META).values().any(|n| *n == node) {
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
                                && p.peers.len() == p.group.voters.len()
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
                        p.group.id == META
                            || p.group.uuid != decision.group
                                && p.peers.len() >= p.group.voters.len()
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
                if m.strict.is_some() && self.active.as_ref() != Some(&p.proof) {
                    let old = self.active.as_ref().ok_or(DbError::WriterFenced)?;
                    if m.base
                        || self.closing.is_some()
                        || m.round != old.round
                        || m.safe_ts != self.safe_ts
                        || old.sequence.checked_add(1) != Some(m.sequence)
                        || m.parent.as_ref().map(|v| v.digest) != Some(old.manifest)
                        || !m.pieces.iter().all(|(id, piece)| {
                            let prior = old.through.get(&piece.position.group);
                            prior.is_some_and(|prev| {
                                prev.checked_add(1) == Some(piece.first)
                                    && (*id != META || *prev == piece.position.index)
                            })
                        })
                        || p.proof.through == old.through
                    {
                        return Err(DbError::WriterFenced);
                    }
                    self.fast_batches = self.fast_batches.saturating_add(1);
                    self.replay_bytes = self.replay_bytes.saturating_add(
                        m.pieces
                            .values()
                            .filter(|v| v.first <= v.position.index)
                            .fold(0u64, |n, v| n.saturating_add(v.content.bytes)),
                    );
                } else if let Some(old) = &self.active
                    && m.round != old.round
                {
                    let pending = self.closing.as_ref().ok_or(DbError::WriterFenced)?;
                    if old.round.checked_add(1) != Some(m.round)
                        || m.round != pending.cut.round
                        || m.safe_ts != pending.cut.timestamp
                        || pending.seals.len() != pending.cut.groups.len()
                        || m.pieces
                            .get(&META)
                            .is_none_or(|v| v.position != pending.cut.at)
                        || !pending.seals.iter().all(|(id, s)| {
                            m.pieces
                                .get(id)
                                .is_some_and(|v| v.position == s.at && v.lsn == s.lsn)
                        })
                    {
                        return Err(DbError::WriterFenced);
                    }
                    self.replay_bytes = self.replay_bytes.saturating_add(
                        pending
                            .seals
                            .values()
                            .fold(0u64, |n, s| n.saturating_add(s.bytes)),
                    );
                    self.fast_batches = 0;
                    self.closing = None;
                } else if let Some(old) = &self.active
                    && (old.through != p.proof.through || m.safe_ts != self.safe_ts)
                {
                    return Err(DbError::WriterFenced);
                }
                if m.base {
                    self.baseline = Some(m.clone());
                    self.replay_bytes = 0;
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
