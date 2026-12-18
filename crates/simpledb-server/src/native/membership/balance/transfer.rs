use super::*;
impl Cluster {
    pub(in crate::native::membership) async fn observe_transfer(
        &self,
        d: &Directory,
        j: &Job,
    ) -> DbResult<Evidence> {
        let Intent::Balance(plan) = &j.request.intent else {
            return Err(DbError::WriterFenced);
        };
        let call = Call::Handoff {
            group: plan.group,
            job: j.request.job,
            revision: d.fleet.revision,
        };
        let verify = || async {
            match self.route(plan.group, &call).await? {
                Reply::Handoff(e @ Evidence::Election(_)) => Ok(e),
                _ => Err(DbError::WriterFenced),
            }
        };
        let result = verify().await;
        if result.is_ok() || now_unix_ms() < plan.deadline(&self.spec) {
            return result;
        }
        // The first RPC may have lost the response to a successful handoff.
        // Expiration permits a final recheck, never a claim of success.
        self.dispatch.invalidate(plan.group);
        if let Ok(Ok(e)) = timeout(Duration::from_secs(2), verify()).await {
            return Ok(e);
        }
        Ok(Evidence::Election(Election {
            actual: None,
            checked_ms: now_unix_ms(),
        }))
    }

    pub(in crate::native::membership) async fn transfer_authorized(
        &self,
        p: &Peer,
        d: &Directory,
        j: &Job,
        s: &Status,
        at: Position,
    ) -> DbResult<Evidence> {
        let Intent::Balance(plan) = &j.request.intent else {
            return Err(DbError::WriterFenced);
        };
        if !plan.transfer() || plan.group != s.group || at.term != s.term || s.term < plan.term {
            return Err(DbError::WriterFenced);
        }
        let peers = &d.placements[&s.group].peers;
        if !health::exact(s, peers) || peers.get(&s.peer) != Some(&self.net.local()) {
            return Err(wait("non-stable leader configuration"));
        }
        let now = now_unix_ms();
        if s.term > plan.term || now >= plan.deadline(&self.spec) {
            return Ok(Evidence::Election(Election {
                actual: Some((s.peer, at)),
                checked_ms: now,
            }));
        }
        if plan.from != s.peer || s.config_index != plan.config_index {
            return Err(DbError::WriterFenced);
        }
        let (&to, _) = peers
            .iter()
            .find(|&(_, n)| *n == plan.target)
            .ok_or(DbError::WriterFenced)?;
        if self
            .topology
            .last_transfer
            .lock()
            .is_some_and(|(job, when)| {
                job == j.request.job && when.elapsed() < Duration::from_secs(2)
            })
        {
            return Err(wait("checking transfer outcome"));
        }
        self.check_shared_store().await?;
        let info = timeout(Duration::from_millis(700), self.node_info(d, plan.target))
            .await
            .map_err(|_| wait("target inspection timed out"))??;
        let target = info
            .groups
            .iter()
            .find(|t| t.group == s.group && t.peer == to)
            .ok_or_else(|| wait("target peer missing"))?;
        let current = p.status();
        if !info.sql_ready
            || info.revision != d.fleet.revision
            || !info.restoring.is_empty()
            || !info.mount_errors.is_empty()
            || info.available <= self.spec.dr.reserve_disk_bytes
            || !health::exact(target, peers)
            || target.term != at.term
            || target.leader != s.peer
            || target.applied < at.index
            || target.stable < at.index
            || !current.is_leader()
            || current.term != s.term
            || current.config_index != s.config_index
            || current.last_ack_ms.get(&to).is_none_or(|age| *age > 1500)
            || current.matched.get(&to).is_none_or(|i| *i < at.index)
            || self.topology.revision() != d.fleet.revision
            || now_unix_ms() >= plan.deadline(&self.spec)
        {
            return Err(wait("fresh leadership target or catch-up barrier required"));
        }
        p.transfer_if(to, &current).await?;
        *self.topology.last_transfer.lock() = Some((j.request.job, Instant::now()));
        Err(wait(
            "request sent, awaiting a higher term and verified leader",
        ))
    }
}
