//! Durable scheduling policy and guards. Samples are advisory. They never
//! authorize a vote, a successful leadership transfer or the removal of a host.
use super::*;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Automation {
    Repair,
    Replica,
    Leader,
}
impl std::str::FromStr for Automation {
    type Err = &'static str;
    fn from_str(name: &str) -> Result<Self, Self::Err> {
        match name {
            "repair" => Ok(Self::Repair),
            "replica" => Ok(Self::Replica),
            "leader" => Ok(Self::Leader),
            _ => Err("expected repair, replica or leader"),
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Switch {
    pub revision: u64,
    pub kind: Automation,
    pub paused: bool,
}
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct Control {
    pub paused: BTreeSet<Automation>,
    pub leader_until_ms: BTreeMap<u64, u64>,
    pub replica_until_ms: BTreeMap<u64, u64>,
    pub transfers: u64,
    pub relocations: u64,
    pub inconclusive: u64,
    pub last_balance: Option<Uuid>,
    /// Last read-confirmed transfer result per group. A hint, never authority.
    pub verified_leaders: BTreeMap<u64, (u64, u64)>,
}
impl Control {
    pub fn eligible(&self, kind: Automation, group: u64, now: u64) -> bool {
        !self.paused.contains(&kind)
            && match kind {
                Automation::Leader => self
                    .leader_until_ms
                    .get(&group)
                    .is_none_or(|&until| now >= until),
                Automation::Replica => self
                    .replica_until_ms
                    .get(&group)
                    .is_none_or(|&until| now >= until),
                Automation::Repair => true,
            }
    }
    pub(super) fn finish(&mut self, j: &Job, when: u64, cooldown: u64) {
        let Intent::Balance(plan) = &j.request.intent else {
            return;
        };
        let until = when.max(plan.issued_ms).saturating_add(cooldown);
        self.last_balance = Some(j.request.job);
        if let Some((peer, pos)) = j.election.as_ref().and_then(|e| e.actual) {
            self.verified_leaders.insert(plan.group, (peer, pos.term));
        }
        let (map, counter) = if plan.transfer() {
            (&mut self.leader_until_ms, &mut self.transfers)
        } else {
            (&mut self.replica_until_ms, &mut self.relocations)
        };
        map.insert(plan.group, until);
        if j.phase == Phase::Completed {
            *counter = counter.saturating_add(1)
        } else {
            self.inconclusive = self.inconclusive.saturating_add(1)
        }
    }
}
impl Image {
    pub(in crate::native) fn set_automation(&mut self, op: Switch) -> DbResult<MetaReply> {
        let f = &mut self.layout.fleet;
        if self.recovery.retirement.is_some() || op.revision != f.revision {
            return Err(conflict("stale scheduling revision or retiring cluster"));
        }
        if op.paused != f.control.paused.contains(&op.kind) {
            f.revision = f.revision.checked_add(1).ok_or(DbError::WriterFenced)?;
            if op.paused {
                f.control.paused.insert(op.kind);
            } else {
                f.control.paused.remove(&op.kind);
            }
        }
        self.query(&MetaQuery::Directory)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
pub enum Reason {
    Capacity,
    Zone,
    LeaderLoad,
    LeaderCount,
    ReplicaLoad,
    ReplicaCount,
}
impl Reason {
    pub fn kind(self) -> Automation {
        match self {
            Self::LeaderCount | Self::LeaderLoad => Automation::Leader,
            _ => Automation::Replica,
        }
    }
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Balance {
    pub reason: Reason,
    pub group: u64,
    pub from: u64,
    pub source: u64,
    pub target: u64,
    pub leader: u64,
    pub term: u64,
    pub config_index: u64,
    pub meta_term: u64,
    pub issued_ms: u64,
    pub elapsed_ms: u64,
    pub observations: u64,
    pub before: u64,
    pub after: u64,
}
impl Balance {
    pub fn transfer(&self) -> bool {
        self.reason.kind() == Automation::Leader
    }
    pub fn deadline(&self, spec: &ClusterSpec) -> u64 {
        self.issued_ms
            .saturating_add(spec.scheduling.transfer_timeout_ms)
    }
    pub(super) fn check(
        &self,
        d: &Directory,
        spec: &ClusterSpec,
        r: &Resources,
        at: Position,
    ) -> DbResult<Phase> {
        let p = d.placements.get(&self.group).ok_or(DbError::WriterFenced)?;
        let target = d.nodes.get(&self.target).ok_or(DbError::WriterFenced)?;
        let in_group = p.peers.values().any(|&n| n == self.target);
        if self.meta_term != at.term
            || self.term == 0
            || self.issued_ms == 0
            || self.group == META
                && (self.term != at.term
                    || matches!(self.reason, Reason::LeaderCount | Reason::ReplicaCount))
            || p.peers.get(&self.from) != Some(&self.source)
            || self.source == self.target
            || !p.peers.contains_key(&self.leader)
            || self.transfer() && self.leader != self.from
            || in_group != self.transfer()
            || self.observations < 3
            || self.elapsed_ms < spec.scheduling.stable_ms
            || !d
                .fleet
                .control
                .eligible(self.reason.kind(), self.group, self.issued_ms)
            || d.fleet.failed_stores.contains(&target.store_id)
            || r.free
                .get(&self.target)
                .is_none_or(|v| *v <= spec.dr.reserve_disk_bytes)
            || self.after >= self.before
        {
            return Err(conflict("stale, ineligible or non-improving balance plan"));
        }
        if matches!(self.reason, Reason::LeaderLoad | Reason::ReplicaLoad)
            && (self.before - self.after) as u128 * 100
                < self.before as u128 * spec.scheduling.min_improvement_percent as u128
        {
            return Err(conflict("projected load gain is below threshold"));
        }
        if self.transfer() {
            Ok(Phase::Transferring)
        } else {
            Ok(Phase::Adding)
        }
    }
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Election {
    /// None means that a recheck after timeout could not reach a leader.
    pub actual: Option<(u64, Position)>,
    pub checked_ms: u64,
}
impl Directory {
    pub(super) fn election(
        &self,
        spec: &ClusterSpec,
        j: &mut Job,
        at: Position,
        result: Election,
    ) -> DbResult<Phase> {
        let Intent::Balance(plan) = &j.request.intent else {
            return Err(DbError::WriterFenced);
        };
        let p = &self.placements[&plan.group];
        let mut phase = Phase::Inconclusive;
        if let Some((peer, pos)) = result.actual {
            let node = *p.peers.get(&peer).ok_or(DbError::WriterFenced)?;
            if pos.group != p.group.uuid
                || pos.index == 0
                || pos.term < plan.term
                || (pos.term == plan.term && peer != plan.from)
            {
                return Err(conflict("invalid leadership evidence"));
            }
            if pos.term > plan.term && node == plan.target {
                phase = Phase::Completed;
            } else if pos.term == plan.term && result.checked_ms < plan.deadline(spec) {
                return Err(busy("transfer has not yet been resolved"));
            }
        } else if result.checked_ms < plan.deadline(spec) {
            return Err(busy("missing leadership evidence before recheck deadline"));
        }
        j.election = Some(result);
        j.finished = Some(at);
        Ok(phase)
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::fixture;
    use super::*;
    fn transfer(spec: &ClusterSpec) -> Balance {
        Balance {
            reason: Reason::LeaderLoad,
            group: 2,
            from: 1,
            source: 1,
            target: 2,
            leader: 1,
            term: 2,
            config_index: 5,
            meta_term: 1,
            issued_ms: 300_000,
            elapsed_ms: spec.scheduling.stable_ms,
            observations: 3,
            before: 120,
            after: 70,
        }
    }
    #[test]
    fn a_transfer_needs_a_new_term_and_a_matching_leader_proof() {
        for actual in [None, Some((1, 2)), Some((3, 3)), Some((2, 3))] {
            let (s, mut i, mut at, mut req, mut res) = fixture();
            let p = transfer(&s);
            req.intent = Intent::Balance(p.clone());
            res.free.insert(2, 1 << 34);
            let id = req.job;
            i.schedule(&s, at, Command::Submit(req, res)).unwrap();
            assert_eq!(
                i.layout.fleet.current.as_ref().unwrap().phase,
                Phase::Transferring
            );
            assert!(i.layout.fleet.changing().is_none());
            assert_eq!(i.layout.fleet.control.transfers, 0);
            let revision = i.layout.fleet.revision;
            let group = i.layout.placements[&2].group.uuid;
            let cmd = |actual: Option<(u64, u64)>, checked_ms: u64| Command::Advance {
                revision,
                job: id,
                observed_ms: checked_ms,
                evidence: Evidence::Election(Election {
                    checked_ms,
                    actual: actual.map(|(peer, term)| {
                        (
                            peer,
                            Position {
                                group,
                                index: 19,
                                term,
                            },
                        )
                    }),
                }),
            };
            at.index += 1;
            for wrong in [None, Some((1, 2)), Some((2, 2)), Some((3, 1)), Some((4, 3))] {
                assert!(i.schedule(&s, at, cmd(wrong, p.issued_ms + 50)).is_err());
            }
            let ts = p.deadline(&s) + 10;
            i.schedule(&s, at, cmd(actual, ts)).unwrap();
            let done = &i.history[&id];
            let success = actual == Some((2, 3));
            assert_eq!(
                done.phase,
                if success {
                    Phase::Completed
                } else {
                    Phase::Inconclusive
                }
            );
            assert!(i.layout.fleet.current.is_none() && done.stop.is_none());
            let policy = &i.layout.fleet.control;
            assert_eq!(policy.transfers, u64::from(success));
            assert_eq!(policy.inconclusive, u64::from(!success));
            assert!(!policy.eligible(Automation::Leader, 2, ts + s.scheduling.cooldown_ms - 1));
            assert!(policy.eligible(Automation::Leader, 2, ts + s.scheduling.cooldown_ms));
            assert!(policy.eligible(Automation::Replica, 2, ts));
        }
    }
    #[test]
    fn suspending_replica_work_preserves_the_joint_configuration_and_reservation() {
        let (s, mut i, mut at, mut req, res) = fixture();
        let p = Balance {
            reason: Reason::ReplicaCount,
            target: 4,
            ..transfer(&s)
        };
        req.intent = Intent::Balance(p);
        let id = req.job;
        i.schedule(&s, at, Command::Submit(req.clone(), res.clone()))
            .unwrap();
        let group = i.layout.placements[&2].group.uuid;
        let proof = Position {
            group,
            term: 3,
            index: 20,
        };
        let mut step = |i: &mut Image, evidence| {
            at.index += 1;
            let c = Command::Advance {
                job: id,
                revision: i.layout.fleet.revision,
                observed_ms: 300_001,
                evidence,
            };
            i.schedule(&s, at, c).unwrap();
        };
        step(&mut i, Evidence::Learner(proof));
        step(&mut i, Evidence::CaughtUp);
        step(&mut i, Evidence::EnteredJoint);
        let prior = i.layout.fleet.clone();
        let op = Switch {
            revision: prior.revision,
            kind: Automation::Replica,
            paused: true,
        };
        i.set_automation(op.clone()).unwrap();
        assert!(i.set_automation(op).is_err());
        assert_eq!(i.layout.fleet.current, prior.current);
        step(&mut i, Evidence::LeftJoint);
        step(&mut i, Evidence::Stable(proof));
        step(&mut i, Evidence::Finished(None));
        assert!(i.history[&id].reserved.is_empty());
        assert!(i.layout.placements[&2].peers.values().any(|&n| n == 4));
        assert_eq!(i.layout.fleet.control.relocations, 1);
        assert!(
            !i.layout
                .fleet
                .control
                .eligible(Automation::Replica, 3, 900_000)
        );
        assert!(
            i.layout
                .fleet
                .control
                .eligible(Automation::Repair, 3, 900_000)
        );
        assert!(
            i.layout
                .fleet
                .control
                .eligible(Automation::Leader, 3, 900_000)
        );
    }
    #[test]
    fn admission_rechecks_policy_evidence_and_destination() {
        let (s, i, at, req, mut r) = fixture();
        r.free.insert(2, 1 << 34);
        let p = transfer(&s);
        let check = |p: Balance| {
            i.layout.plan(
                &s,
                &Request {
                    intent: Intent::Balance(p),
                    ..req.clone()
                },
                &r,
                at,
            )
        };
        check(p.clone()).unwrap();
        for bad in [
            Balance {
                target: 4,
                ..p.clone()
            },
            Balance {
                after: 115,
                ..p.clone()
            },
            Balance {
                elapsed_ms: 10,
                ..p.clone()
            },
            Balance {
                observations: 1,
                ..p.clone()
            },
            Balance {
                meta_term: 2,
                ..p.clone()
            },
            Balance {
                source: 2,
                ..p.clone()
            },
            Balance {
                leader: 2,
                ..p.clone()
            },
            Balance {
                reason: Reason::ReplicaCount,
                ..p.clone()
            },
        ] {
            assert!(check(bad).is_err());
        }
    }
}
