//! A rolling restart is not a replica replacement. Hold the placement lock
//! across the outage, and record separate barriers for removal and return.
use super::*;

pub const NATIVE_FORMAT: u32 = 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pod {
    pub uid: Uuid,
    pub pvc: Uuid,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Maintenance {
    pub node: u64,
    pub store: Uuid,
    pub instance: Uuid,
    pub pod: Option<Pod>,
    pub format: u32,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Checkpoint {
    pub instance: Uuid,
    pub pod: Option<Pod>,
    /// Group id -> ReadIndex held fixed while verifying all configured voters.
    pub barriers: BTreeMap<u64, Position>,
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Window {
    pub before: Option<Checkpoint>,
    pub after: Option<Checkpoint>,
}

impl Maintenance {
    pub(super) fn check(&self, d: &Directory, r: &Resources) -> DbResult<Phase> {
        if d.nodes
            .get(&self.node)
            .is_none_or(|n| n.store_id != self.store)
            || self.instance.is_nil()
            || self.format != NATIVE_FORMAT
            || self.pod.is_some_and(|p| p.pvc.is_nil() || p.uid.is_nil())
            || r.degraded
        {
            return Err(conflict("invalid maintenance identity, format or voters"));
        }
        Ok(Phase::Quiescing)
    }
    pub fn matches(&self, node: u64, instance: Uuid) -> bool {
        self.node == node && self.instance == instance
    }
}

impl Directory {
    pub(super) fn maintain(
        &self,
        j: &mut Job,
        at: Position,
        proof: Checkpoint,
        returning: bool,
    ) -> DbResult<Phase> {
        let Intent::Maintain(t) = &j.request.intent else {
            return Err(DbError::WriterFenced);
        };
        if proof.instance.is_nil()
            || (proof.instance == t.instance) == returning
            || proof.pod.map(|p| p.pvc) != t.pod.map(|p| p.pvc)
            || proof.pod.is_some_and(|p| p.uid.is_nil())
            || (!returning && t.pod != proof.pod)
            || proof.barriers.len() != self.placements.len()
            || self.placements.iter().any(|(id, p)| {
                proof.barriers.get(id).is_none_or(|b| {
                    b.group != p.group.uuid
                        || b.index == 0
                        || b.term == 0
                        || (*id == META
                            && (b.index < j.accepted.index
                                || b.index >= at.index
                                || b.term != at.term))
                })
            })
        {
            return Err(conflict("stale restart proof or missing group"));
        }
        let w = j.window.get_or_insert_with(Default::default);
        if !returning {
            w.before = Some(proof);
            return Ok(Phase::Offline);
        }
        if let Some(old) = &w.before
            && old.barriers.iter().any(|(id, b)| {
                let next = &proof.barriers[id];
                next.term < b.term || next.index < b.index
            })
        {
            return Err(conflict("restart proof regressed"));
        }
        // A spontaneous crash before the permit, or a container restart
        // within the same Pod, must never be reported as an approved rollout.
        let updated = w.before.is_some() && (t.pod.is_none() || t.pod != proof.pod);
        w.after = Some(proof);
        j.finished = Some(at);
        Ok(if updated {
            Phase::Completed
        } else {
            Phase::Inconclusive
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn admission_recovery_is_not_a_voter_or_volume_proof() {
        let (spec, mut image, at, mut req, r) = super::super::tests::fixture();
        let pod = Pod {
            uid: Uuid::new_v4(),
            pvc: Uuid::new_v4(),
        };
        let instance = Uuid::new_v4();
        req.intent = Intent::Maintain(Maintenance {
            node: 1,
            instance,
            pod: Some(pod),
            format: NATIVE_FORMAT,
            store: spec.nodes[0].store_id,
        });
        let initial = image.layout.placements.clone();
        image
            .schedule(&spec, at, Command::Submit(req.clone(), r.clone()))
            .unwrap();
        let proof = Checkpoint {
            instance,
            pod: Some(pod),
            barriers: spec
                .groups()
                .map(|g| {
                    (
                        g.id,
                        Position {
                            group: g.uuid,
                            index: at.index,
                            term: at.term,
                        },
                    )
                })
                .collect(),
        };
        let advance = |img: &mut Image, ev| {
            img.schedule(
                &spec,
                Position {
                    index: at.index + 3,
                    ..at
                },
                Command::Advance {
                    job: req.job,
                    revision: img.layout.fleet.revision,
                    evidence: ev,
                    observed_ms: 1,
                },
            )
        };
        let mut partial = proof.clone();
        partial.barriers.remove(&2);
        assert!(advance(&mut image, Evidence::Prepared(partial)).is_err());
        advance(&mut image, Evidence::Prepared(proof.clone())).unwrap();
        let mut second = req.clone();
        second.job = Uuid::new_v4();
        second.expected = image.layout.fleet.revision;
        assert!(
            image
                .schedule(&spec, at, Command::Submit(second, r))
                .is_err()
        );
        let mut after = proof.clone();
        assert!(advance(&mut image, Evidence::Rejoined(after.clone())).is_err());
        after.instance = Uuid::new_v4();
        let mut crash = image.clone();
        advance(&mut crash, Evidence::Rejoined(after.clone())).unwrap();
        assert_eq!(crash.history[&req.job].phase, Phase::Inconclusive);
        after.pod = Some(Pod {
            uid: Uuid::new_v4(),
            pvc: Uuid::new_v4(),
        });
        assert!(advance(&mut image, Evidence::Rejoined(after.clone())).is_err());
        after.pod.as_mut().unwrap().pvc = pod.pvc;
        after.barriers.get_mut(&2).unwrap().index -= 1;
        assert!(advance(&mut image, Evidence::Rejoined(after.clone())).is_err());
        after.barriers.get_mut(&2).unwrap().index += 1;
        advance(&mut image, Evidence::Rejoined(after)).unwrap();
        let done = &image.history[&req.job];
        assert_eq!(done.phase, Phase::Completed);
        assert!(done.stop.is_none() && image.layout.fleet.current.is_none());
        assert_eq!(image.layout.placements, initial);
    }
}
