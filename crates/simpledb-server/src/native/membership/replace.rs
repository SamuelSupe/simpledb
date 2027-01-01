//! Reconcile actual Raft membership with M's assignment. No step treats
//! a send, elapsed time or the catch-up status of another term as a vote.
use super::*;
use simpledb_consensus::{
    ConfChangeSingle, ConfChangeTransition, ConfChangeType as Op, ConfChangeV2,
};

fn same(voters: &[u64], expect: &BTreeMap<u64, u64>) -> bool {
    voters.len() == expect.len() && voters.iter().all(|v| expect.contains_key(v))
}
fn config(changes: &[(u64, Op)], job: Uuid, revision: u64) -> ConfChangeV2 {
    let mut cc = ConfChangeV2::default();
    if changes.len() > 1 {
        cc.set_transition(ConfChangeTransition::Explicit)
    }
    for &(id, op) in changes {
        let mut c = ConfChangeSingle {
            node_id: id,
            ..Default::default()
        };
        c.set_change_type(op);
        cc.mut_changes().push(c);
    }
    cc.set_context(
        [job.as_bytes().as_slice(), &revision.to_be_bytes()]
            .concat()
            .into(),
    );
    cc
}

impl Cluster {
    async fn target_status(
        &self,
        d: &Directory,
        m: &Move,
        peer: u64,
        node: u64,
    ) -> DbResult<Status> {
        let info = self.node_info(d, node).await?;
        if info.revision < d.fleet.revision
            || (node == m.target && info.available < self.spec.dr.reserve_disk_bytes)
        {
            return Err(wait("catch-up route or disk space pending"));
        }
        info.groups
            .into_iter()
            .find(|s| s.group == m.group && s.peer == peer && s.fault.is_none())
            .ok_or_else(|| wait("target peer has not mounted its journal"))
    }
    async fn published_index(&self, group: u64) -> DbResult<u64> {
        let uuid = self
            .spec
            .groups()
            .find(|g| g.id == group)
            .ok_or(DbError::WriterFenced)?
            .uuid;
        self.recovery()
            .await?
            .active
            .and_then(|r| r.through.get(&uuid).copied())
            .ok_or(DbError::WriterFenced)
    }
    async fn caught_up(
        &self,
        p: &Peer,
        d: &Directory,
        m: &Move,
        s: &Status,
        barrier: u64,
    ) -> DbResult<Status> {
        // The read barrier stays fixed while replication progresses. Chasing
        // the newest commit each poll can starve the slowest healthy voter.
        let start = tokio::time::Instant::now();
        let target = loop {
            let target = self.target_status(d, m, m.to, m.target).await?;
            if target.applied >= barrier && target.stable >= barrier
                || start.elapsed() >= Duration::from_millis(400)
            {
                break target;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        let current = p.status();
        if !current.is_leader() || current.term != s.term || current.config_index != s.config_index
        {
            return Err(DbError::WriterFenced);
        }
        let s = &current;
        let published = self.published_index(s.group).await?;
        if target.snapshot > published
            || s.snapshot > published
            || target.leader != s.peer
            || target.term != s.term
            || !target.learners.contains(&m.to)
            || !same(&target.voters, &m.before)
            || target.applied < barrier
            || target.stable < barrier
            || s.matched
                .get(&m.to)
                .is_none_or(|&n| n < barrier || n.saturating_add(64) < s.committed)
        {
            return Err(wait("learner has not applied the current leader barrier"));
        }
        Ok(current)
    }
    async fn change_leader(&self, p: &Peer, s: &Status, m: &Move) -> DbResult<()> {
        if s.peer != m.from {
            return Ok(());
        }
        if m.before.len() <= 1 {
            // For a 1-voter group, `m.from` is the sole voter until joint consensus adds `m.to`.
            // Once in joint consensus (`s.voters` contains `m.to`), transfer leadership to `m.to`.
            if !s.outgoing.is_empty() && s.voters.contains(&m.to) {
                p.transfer_if(m.to, s).await?;
                return Err(wait("awaiting leadership transfer to replacement voter"));
            }
            return Ok(());
        }
        let to = m
            .before
            .keys()
            .copied()
            .filter(|&id| id != m.from)
            .max_by_key(|id| s.matched.get(id).copied().unwrap_or(0))
            .ok_or(DbError::WriterFenced)?;
        p.transfer_if(to, s).await?;
        Err(wait("awaiting leadership transfer to a retained voter"))
    }
    pub(in crate::native) async fn handoff(
        &self,
        p: &Peer,
        job: Uuid,
        revision: u64,
    ) -> DbResult<Evidence> {
        let _lock = self.topology.local_serial.lock().await;
        let at = p.read_index().await?;
        let s = p.status();
        if !s.is_leader() || s.term != at.term {
            return Err(DbError::WriterFenced);
        }
        let d = self.directory().await?;
        let j = d
            .fleet
            .current
            .as_ref()
            .filter(|j| {
                j.request.job == job
                    && d.fleet.revision == revision
                    && self.topology.revision() >= revision
            })
            .ok_or_else(|| wait("movement authorization not current"))?;
        if matches!(j.phase, Phase::Quiescing | Phase::Offline) {
            return self.yield_for_restart(p, &d, j, &s, at).await;
        }
        if j.phase == Phase::Transferring {
            return self.transfer_authorized(p, &d, j, &s, at).await;
        }
        let m = j
            .current()
            .filter(|m| m.group == s.group)
            .ok_or(DbError::WriterFenced)?;
        let before = same(&s.voters, &m.before) && s.outgoing.is_empty();
        let after = same(&s.voters, &m.after());
        let joint = after && same(&s.outgoing, &m.before);
        let stable = after && s.outgoing.is_empty() && s.learners.is_empty();
        let learner = s.learners == [m.to];
        let change = |ops: &[(u64, Op)]| config(ops, job, revision);
        if !s.learners.is_empty() && !learner
            || !before && !joint && !stable
            || d.placements[&s.group].peers != m.before
        {
            return Err(wait(
                "Raft configuration does not match the authorized replacement",
            ));
        }
        match j.phase {
            Phase::Adding if before => {
                let target = self.target_status(&d, m, m.to, m.target).await?;
                if target.peer != m.to || self.net.node(m.group, m.to) != Some(m.target) {
                    return Err(DbError::WriterFenced);
                }
                let witness = if learner {
                    at
                } else {
                    p.change_if(change(&[(m.to, Op::AddLearnerNode)]), &s)
                        .await?
                };
                Ok(Evidence::Learner(witness))
            }
            Phase::Catching(barrier) if before && learner => {
                let s = self
                    .caught_up(p, &d, m, &s, barrier.index.max(at.index))
                    .await?;
                self.change_leader(p, &s, m).await?;
                Ok(Evidence::CaughtUp)
            }
            Phase::Promoting if before && learner => {
                // Validate the same M authorization against the actual current
                // term. A retained voter and the learner must both be up to date.
                self.change_leader(p, &s, m).await?;
                let s = self.caught_up(p, &d, m, &s, at.index).await?;
                model::zones(
                    self.spec.placement,
                    self.spec.voters,
                    &d.nodes,
                    &m.after(),
                    s.group == META,
                )?;
                let needed_retained = m.before.len() / 2;
                let caught_up_retained = m
                    .before
                    .keys()
                    .filter(|&&id| id != m.from && id != s.peer)
                    .filter(|id| s.matched.get(id).is_some_and(|v| *v >= at.index))
                    .count();
                if caught_up_retained < needed_retained {
                    return Err(wait("remaining voters behind the promotion barrier"));
                }
                p.change_if(change(&[(m.to, Op::AddNode), (m.from, Op::RemoveNode)]), &s)
                    .await?;
                Ok(Evidence::EnteredJoint)
            }
            Phase::Promoting | Phase::Cancelling if joint || stable => Ok(Evidence::EnteredJoint),
            Phase::Cancelling if before => {
                // Even with no learner yet, commit an idempotent voter update.
                // Its config position invalidates an already queued AddLearner.
                let op = if learner {
                    (m.to, Op::RemoveNode)
                } else {
                    (s.peer, Op::AddNode)
                };
                Ok(Evidence::CancelFence(p.change_if(change(&[op]), &s).await?))
            }
            Phase::Joint if joint => {
                self.change_leader(p, &s, m).await?;
                p.change_if(change(&[]), &s).await?;
                Ok(Evidence::LeftJoint)
            }
            Phase::Joint if stable => Ok(Evidence::LeftJoint),
            Phase::Verifying if stable => {
                // All surviving snapshots must end within a proven archive.
                // The synced, contiguous suffix then covers every pending cut.
                let protected = self.published_index(s.group).await?;
                for (peer, node) in m.after() {
                    // Only M may authorize a degraded finish, and only for a
                    // repair whose replacement already left joint consensus.
                    if j.unavailable == Some(peer) && peer != s.peer {
                        if !(j.request.intent.automatic_move()
                            || matches!(j.request.intent, Intent::Drain(_)))
                        {
                            return Err(DbError::WriterFenced);
                        }
                        continue;
                    }
                    let actual = self.target_status(&d, m, peer, node).await?;
                    if !same(&actual.voters, &m.after())
                        || !actual.outgoing.is_empty()
                        || !actual.learners.is_empty()
                        || actual.term != at.term
                        || actual.leader != s.peer
                        || actual.snapshot > protected
                        || actual.applied < s.config_index
                        || actual.stable < s.config_index
                    {
                        return Err(wait("final voter still installing the configuration"));
                    }
                }
                let proof = p.read_index().await?;
                if proof.term != at.term || p.status().config_index != s.config_index {
                    return Err(DbError::WriterFenced);
                }
                Ok(Evidence::Stable(proof))
            }
            _ => Err(wait("waiting for membership transition")),
        }
    }
}
