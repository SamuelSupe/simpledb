//! One bounded, audited action at a time. Measurements never change Raft
//! configuration directly. Membership and handoff authority still come from M.
use super::*;
use model::{Automation, Balance, Election, Reason};
use simpledb_common::{
    native::{ClusterSpec, Position},
    now_unix_ms,
};
use tokio::time::{Instant, timeout};

mod transfer;

mod choose;
mod load;
pub use load::Report;
use load::Sample;

type Candidate = (Reason, u64, u64, u64, u64, u64);
#[derive(Default)]
pub(super) struct Monitor {
    previous: Option<Sample>,
    since: BTreeMap<Candidate, (Instant, u64)>,
}
impl Monitor {
    fn remember(
        &mut self,
        now: Instant,
        plans: &mut [Balance],
        spec: &ClusterSpec,
    ) -> Option<usize> {
        let mut next = BTreeMap::new();
        let mut chosen = None;
        for (idx, p) in plans.iter_mut().enumerate() {
            let key = (p.reason, p.group, p.from, p.target, p.term, p.config_index);
            let (start, n) = self.since.get(&key).copied().unwrap_or((now, 0));
            p.observations = n + 1;
            p.elapsed_ms = now.saturating_duration_since(start).as_millis() as u64;
            next.insert(key, (start, p.observations));
            if p.observations >= 3 && p.elapsed_ms >= spec.scheduling.stable_ms && chosen.is_none()
            {
                chosen = Some(idx);
            }
        }
        self.since = next;
        chosen
    }
}
impl Cluster {
    async fn submit_balance(&self, d: &Directory, r: &Resources, p: Balance) -> DbResult<()> {
        let meta = self.net.peer(META).ok_or(DbError::WriterFenced)?;
        let at = meta.read_index().await?;
        if at.term != p.meta_term || self.topology.revision() != d.fleet.revision {
            return Err(DbError::WriterFenced);
        }
        // Re-read both ends before reserving a copy or offering leadership.
        // The receiving group independently repeats these guards at execution.
        let leader = d.placements[&p.group].peers[&p.leader];
        let inspect = async {
            let (a, b) = tokio::try_join!(self.node_info(d, leader), self.node_info(d, p.target))?;
            let s = a
                .groups
                .iter()
                .find(|s| s.group == p.group && s.is_leader())
                .ok_or(DbError::WriterFenced)?;
            if a.revision != d.fleet.revision
                || b.revision != a.revision
                || !b.sql_ready
                || !b.restoring.is_empty()
                || !b.mount_errors.is_empty()
                || s.term != p.term
                || s.peer != p.leader
                || s.config_index != p.config_index
                || !health::exact(s, &d.placements[&p.group].peers)
            {
                return Err(DbError::WriterFenced);
            }
            Ok(b.available)
        };
        let available = timeout(Duration::from_millis(700), inspect)
            .await
            .map_err(|_| wait("balance recheck timed out"))??;
        let mut resources = r.clone();
        resources.free.insert(p.target, available);
        let req = Request {
            job: Uuid::new_v4(),
            expected: d.fleet.revision,
            intent: Intent::Balance(p),
        };
        d.plan(&self.spec, &req, &resources, at)?;
        self.record(model::Command::Submit(req, resources)).await?;
        Ok(())
    }
    pub(super) async fn balance_tick(
        &self,
        mon: &mut Monitor,
        d: &Directory,
        nodes: &BTreeMap<u64, Info>,
        r: &Resources,
        now: Instant,
    ) -> Report {
        let sample = Sample::new(d, nodes, now);
        let result = mon
            .previous
            .as_ref()
            .ok_or("waiting for fresh load samples")
            .and_then(|old| sample.measure(old, &self.spec, d, nodes, r));
        mon.previous = Some(sample);
        let mut view = match result {
            Ok(v) => v,
            Err(reason) => {
                mon.since.clear();
                return Report {
                    blocked: Some(reason.into()),
                    ..Default::default()
                };
            }
        };
        let (mut plans, cooling) = choose::choices(&self.spec, d, &view, now_unix_ms());
        view.candidates = plans.len();
        if plans.is_empty() {
            mon.since.clear();
            let ctl = &d.fleet.control;
            let reason = if view
                .groups
                .iter()
                .any(|(id, g)| g.caught_up.len() + 1 < d.placements[id].peers.len())
            {
                "voter catch-up or heartbeat pending"
            } else if !ctl.paused.is_empty() {
                "no eligible improvement with current scheduling switches"
            } else if cooling {
                "no improvement outside group cooldowns"
            } else if view.replica_gap > 1
                || view.leader_gap > 1
                || view
                    .groups
                    .iter()
                    .any(|(id, g)| g.zones < d.placements[id].peers.len().min(3))
            {
                "blocked by voter placement, zone, host, load or disk constraints"
            } else if view.groups.len().saturating_sub(1)
                < view.nodes.values().filter(|n| n.eligible).count()
            {
                "fewer data leaders than eligible hosts"
            } else {
                "no further improvement"
            };
            view.blocked = Some(reason.into());
            return view;
        }
        // A short HEAD recheck is only needed when there is actionable
        // imbalance. It is outside the foreground path and cannot cause repair.
        if !matches!(
            timeout(Duration::from_millis(350), self.check_shared_store()).await,
            Ok(Ok(_))
        ) {
            mon.since.clear();
            view.blocked = Some("shared object store slow or publication unavailable".into());
            return view;
        }
        let ready = mon.remember(now, &mut plans, &self.spec);
        let plan = plans.swap_remove(ready.unwrap_or(0));
        if !plan.transfer() {
            view.copy_bytes = view.groups[&plan.group].copy_bytes;
            view.copy_ms = view
                .copy_bytes
                .saturating_mul(1000)
                .div_ceil(self.spec.scheduling.recovery_bytes_per_sec);
        }
        view.candidate = Some(plan.clone());
        if ready.is_none() {
            view.blocked = Some("observing sustained improvement".into());
        } else {
            mon.since.clear();
            if let Err(e) = self.submit_balance(d, r, plan).await {
                view.blocked = Some(e.to_string());
            }
        }
        view
    }
}

#[cfg(test)]
mod tests;
