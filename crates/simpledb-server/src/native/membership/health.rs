//! A timeout starts observation. It never confers authority to change votes.
use super::*;
use futures::{StreamExt, stream};
use model::{Failure, Repair};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use tokio::time::{Instant, timeout};

const PROBE: Duration = Duration::from_millis(700);
const SAMPLE: Duration = Duration::from_secs(1);

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Health {
    pub term: u64,
    pub sampled_ms: u64,
    pub revision: u64,
    pub unreachable: Vec<u64>,
    pub degraded: Vec<Degraded>,
    pub zone_degraded: Vec<u64>,
    pub repair_blocker: Option<Degraded>,
    pub scheduling: Option<String>,
    pub balance: Option<balance::Report>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Degraded {
    pub group: u64,
    pub peer: u64,
    pub node: u64,
    pub cause: Failure,
    pub elapsed_ms: u64,
    pub observations: u64,
    pub blocked: String,
}
struct Missing {
    cause: Failure,
    since: Instant,
    last: Instant,
    observations: u64,
}
#[derive(Default)]
struct Monitor {
    term: u64,
    balance: balance::Monitor,
    missing: BTreeMap<(u64, u64), Missing>,
}
impl Monitor {
    fn observe(&mut self, now: Instant, group: u64, peer: u64, cause: Failure) -> (u64, u64) {
        let entry = self.missing.entry((group, peer)).or_insert(Missing {
            cause,
            since: now,
            last: now,
            observations: 0,
        });
        if cause != entry.cause || now.saturating_duration_since(entry.last) > SAMPLE * 4 {
            entry.since = now;
            entry.cause = cause;
            entry.observations = 0;
        }
        if entry.last != now || entry.observations == 0 {
            entry.observations += 1;
        }
        entry.last = now;
        (
            now.saturating_duration_since(entry.since).as_millis() as u64,
            entry.observations,
        )
    }
}
fn cause(info: Option<&Info>, group: u64, peer: u64) -> Option<Failure> {
    let Some(info) = info else {
        return Some(Failure::Offline);
    };
    if info.restoring.contains(&group) && !info.mount_errors.contains_key(&group) {
        return None;
    }
    if !info
        .groups
        .iter()
        .any(|s| s.group == group && s.peer == peer && s.fault.is_none())
    {
        return Some(Failure::FailedReplica);
    }
    None
}
pub(super) fn exact(s: &Status, peers: &BTreeMap<u64, u64>) -> bool {
    s.fault.is_none()
        && s.leader != 0
        && s.voters.len() == peers.len()
        && s.outgoing.is_empty()
        && s.learners.is_empty()
        && s.voters.iter().all(|peer| peers.contains_key(peer))
        && s.stable >= s.applied
        && s.applied >= s.config_index
}
pub(super) fn voters<'a>(
    nodes: &'a BTreeMap<u64, Info>,
    group: u64,
    peers: &BTreeMap<u64, u64>,
) -> Vec<&'a Status> {
    peers
        .iter()
        .filter_map(|(p, n)| {
            nodes
                .get(n)?
                .groups
                .iter()
                .find(|s| s.group == group && s.peer == *p && exact(s, peers))
        })
        .collect()
}
fn majority<'a>(
    observed: &[&'a Status],
    lost: u64,
    target_voters: usize,
) -> Result<(&'a Status, Vec<u64>), &'static str> {
    if target_voters < 3 {
        return Err("automatic repair requires at least three voters");
    }
    let need = simpledb_common::native::quorum(target_voters);
    if observed.iter().any(|s| s.peer == lost) {
        return Err("suspect voter is still healthy");
    }
    let leader = observed
        .iter()
        .copied()
        .filter(|s| s.is_leader())
        .max_by_key(|s| s.term)
        .ok_or("waiting for elected leader and majority")?;
    if leader.last_ack_ms.get(&lost).is_some_and(|age| *age < 1500) {
        return Err("Raft replies still observed");
    }
    let mut witness_peers = Vec::with_capacity(observed.len());
    for s in observed
        .iter()
        .copied()
        .filter(|s| s.leader == leader.peer && s.term == leader.term)
    {
        if s.peer == leader.peer {
            witness_peers.push(s.peer);
            continue;
        }
        if leader
            .last_ack_ms
            .get(&s.peer)
            .is_some_and(|age| *age <= 1500)
            && leader
                .matched
                .get(&s.peer)
                .is_some_and(|i| i.saturating_add(128) >= leader.committed)
        {
            witness_peers.push(s.peer);
        }
    }
    if witness_peers.len() < need {
        return Err("surviving quorum has not confirmed a common leader and term");
    }
    Ok((leader, witness_peers))
}
pub(super) fn resources(nodes: &BTreeMap<u64, Info>, d: &Directory) -> Resources {
    let mut r = Resources::default();
    for (&id, info) in nodes {
        if info.revision >= d.fleet.revision
            && info.sql_ready
            && info.mount_errors.is_empty()
            && info.restoring.is_empty()
            && info.groups.iter().all(|s| s.fault.is_none())
        {
            r.free.insert(id, info.available);
        }
        for (&g, &size) in &info.bytes {
            let val = r.bytes.entry(g).or_default();
            *val = (*val).max(size);
        }
    }
    r
}

impl Cluster {
    async fn probe(&self, d: &Directory, id: u64) -> Option<Info> {
        timeout(PROBE, self.node_info(d, id))
            .await
            .ok()
            .and_then(Result::ok)
    }
    pub(super) async fn inventory(&self, d: &Directory) -> BTreeMap<u64, Info> {
        stream::iter(d.nodes.keys().copied().collect::<Vec<_>>())
            .map(|id| async move { self.probe(d, id).await.map(|i| (id, i)) })
            .buffer_unordered(16)
            .filter_map(std::future::ready)
            .collect()
            .await
    }
    /// A second observer verifies its own group state and contacts the
    /// suspect independently. A stale M observation is insufficient.
    pub(in crate::native) async fn confirm(&self, f: &Repair, revision: u64) -> DbResult<()> {
        let d = self.topology.load().ok_or(DbError::WriterFenced)?;
        let peers = &d
            .placements
            .get(&f.group)
            .ok_or(DbError::WriterFenced)?
            .peers;
        let local = self.net.local();
        let s = self
            .net
            .peer(f.group)
            .ok_or(DbError::WriterFenced)?
            .status();
        if d.fleet.revision != revision
            || d.fleet.current.is_some()
            || !f.witnesses.contains(&local)
            || peers.get(&s.peer) != Some(&local)
            || peers.get(&f.peer) != Some(&f.source)
            || !exact(&s, peers)
            || s.leader != f.leader
            || s.term != f.term
        {
            return Err(wait("witness has a different configuration or term"));
        }
        if cause(self.probe(&d, f.source).await.as_ref(), f.group, f.peer) != Some(f.cause) {
            return Err(wait("independent observer does not confirm failure"));
        }
        Ok(())
    }
    async fn authorize_repair(&self, d: &Directory, r: &Resources, f: Repair) -> DbResult<()> {
        let p = self.net.peer(META).ok_or(DbError::WriterFenced)?;
        let at = p.read_index().await?;
        if at.term != f.meta_term {
            return Err(DbError::WriterFenced);
        }
        let revision = d.fleet.revision;
        let req = Request {
            job: Uuid::new_v4(),
            expected: revision,
            intent: Intent::Repair(f.clone()),
        };
        d.plan(&self.spec, &req, r, at)?;
        for &w in &f.witnesses {
            if w == self.net.local() {
                continue;
            }
            let reply = timeout(
                PROBE * 2,
                remote(
                    &self.net,
                    w,
                    &Call::Confirm {
                        failure: f.clone(),
                        revision,
                    },
                ),
            )
            .await
            .map_err(|_| wait("witness timed out"))???;
            if !matches!(reply, Reply::Confirmed) {
                return Err(DbError::WriterFenced);
            }
        }
        if p.read_index().await?.term != f.meta_term {
            return Err(DbError::WriterFenced);
        }
        self.record(model::Command::Submit(req, r.clone())).await?;
        Ok(())
    }
    pub(super) async fn check_shared_store(&self) -> DbResult<simpledb_storage::backup::Authority> {
        // Provisioning needs a verified base and a working object store.
        // Shared trouble must not be mistaken for independent failed disks.
        let recovery = self.recovery().await?;
        let head = timeout(PROBE * 2, self.backup.repo.read_head())
            .await
            .map_err(|_| wait("object store pending"))??
            .ok_or_else(|| wait("backup root missing"))?
            .0;
        if head.owner != recovery.owner
            || recovery.active.is_none()
            || head.tip.is_none()
            || recovery.retirement.is_some()
            || head.lifecycle != simpledb_storage::backup::Lifecycle::Active
            || Some(head.publisher) != recovery.grant
        {
            return Err(wait("backup ownership not ready"));
        }
        Ok(head.publisher)
    }
    // A second fault must neither wedge the serial placement queue on a
    // dead learner nor skip a joint configuration. Check actual Raft traffic
    // and a continuous grace period before asking M to authorize recovery.
    fn repair_blocker(
        &self,
        d: &Directory,
        nodes: &BTreeMap<u64, Info>,
        now: Instant,
        monitor: &mut Monitor,
        missing: &mut BTreeSet<(u64, u64)>,
    ) -> Option<Degraded> {
        let j = d.fleet.current.as_ref()?;
        let can_unavail = j.request.intent.automatic_move()
            || (matches!(j.request.intent, Intent::Drain(_)) && j.phase == Phase::Verifying);
        if !can_unavail || j.unavailable.is_some() {
            return None;
        }
        let m = j.current()?;
        let group = m.group;
        let after = m.after();
        let candidates = match j.phase {
            Phase::Adding | Phase::Catching(_) | Phase::Promoting => {
                // A planned move yields to a newly missing voter. A repair
                // intentionally starts without its old voter.
                if matches!(j.request.intent, Intent::Balance(_)) {
                    d.routes(group)
                } else {
                    BTreeMap::from([(m.to, m.target)])
                }
            }
            Phase::Verifying => after.clone(),
            _ => return None,
        };
        let leader = nodes
            .values()
            .flat_map(|n| &n.groups)
            .find(|s| s.group == group && s.is_leader())?;
        for (peer, node) in candidates {
            let info = nodes.get(&node);
            let Some(failure) = cause(info, group, peer) else {
                continue;
            };
            if info.is_some_and(|i| {
                i.revision < d.fleet.revision
                    || i.restoring.contains(&group)
                    || (!i.mount_errors.contains_key(&group)
                        && !i.groups.iter().any(|s| s.group == group && s.peer == peer))
            }) {
                continue;
            }
            if leader.peer == peer || leader.last_ack_ms.get(&peer).is_some_and(|age| *age < 1500) {
                continue;
            }
            let (elapsed_ms, observations) = monitor.observe(now, group, peer, failure);
            missing.insert((group, peer));
            let blocked = if j.phase == Phase::Verifying {
                "verifying a committed replacement after a second failure"
            } else {
                if peer == m.to {
                    "replacement learner unavailable"
                } else {
                    "voter failed during planned placement"
                }
            };
            return Some(Degraded {
                group,
                peer,
                node,
                cause: failure,
                elapsed_ms,
                observations,
                blocked: blocked.into(),
            });
        }
        None
    }
    async fn health_tick(&self, d: &Directory, monitor: &mut Monitor) -> Health {
        let nodes = self.inventory(d).await;
        let now = Instant::now();
        let mut health = Health {
            term: monitor.term,
            revision: d.fleet.revision,
            sampled_ms: simpledb_common::now_unix_ms(),
            unreachable: d
                .nodes
                .keys()
                .filter(|id| !nodes.contains_key(id))
                .copied()
                .collect(),
            ..Default::default()
        };
        let mut missing = BTreeSet::new();
        let mut plans = vec![];
        for (&group, p) in &d.placements {
            let min_zones = self.spec.voters.min(3);
            if model::zones(
                self.spec.placement,
                self.spec.voters,
                &d.nodes,
                &p.peers,
                group == META,
            )
            .is_ok_and(|n| n < min_zones)
            {
                health.zone_degraded.push(group)
            }
            let observed = voters(&nodes, group, &p.peers);
            for (&peer, &node) in &p.peers {
                let Some(failure) = cause(nodes.get(&node), group, peer) else {
                    continue;
                };
                // Losing the admin RPC alone must never start a clock which
                // later overrides a confirmed in-term Raft heartbeat.
                let ack_age = observed
                    .iter()
                    .find(|s| s.is_leader())
                    .and_then(|s| s.last_ack_ms.get(&peer))
                    .copied();
                if ack_age.is_some_and(|age| age < 1500) {
                    monitor.missing.remove(&(group, peer));
                }
                let (elapsed_ms, observations) = monitor.observe(now, group, peer, failure);
                let elapsed_ms = elapsed_ms.min(ack_age.unwrap_or(u64::MAX));
                missing.insert((group, peer));
                let reason = match majority(&observed, peer, p.peers.len()) {
                    Err(e) => e,
                    Ok(_) if d.fleet.current.is_some() => "placement in progress",
                    Ok(_) if d.fleet.control.paused.contains(&model::Automation::Repair) => {
                        "automatic repair paused"
                    }
                    Ok(_)
                        if elapsed_ms < self.spec.scheduling.offline_grace_ms
                            || observations < 3 =>
                    {
                        "within failure grace"
                    }
                    Ok((leader, witness_peers)) => {
                        let witnesses = witness_peers
                            .into_iter()
                            .map(|wp| p.peers[&wp])
                            .collect::<Vec<_>>();
                        plans.push((
                            health.degraded.len(),
                            Repair {
                                group,
                                source: node,
                                peer,
                                meta_term: monitor.term,
                                term: leader.term,
                                leader: leader.peer,
                                witnesses,
                                cause: failure,
                                observations,
                                elapsed_ms,
                            },
                        ));
                        "queued for repair"
                    }
                };
                health.degraded.push(Degraded {
                    group,
                    node,
                    peer,
                    cause: failure,
                    observations,
                    elapsed_ms,
                    blocked: reason.into(),
                });
            }
        }
        health.repair_blocker = self.repair_blocker(d, &nodes, now, monitor, &mut missing);
        monitor.missing.retain(|k, _| missing.contains(k));
        if let (Some(f), Some(j)) = (&health.repair_blocker, &d.fleet.current)
            && f.elapsed_ms >= self.spec.scheduling.offline_grace_ms
            && f.observations >= 3
        {
            let res = async {
                self.check_shared_store().await?;
                self.record(model::Command::Unavailable {
                    job: j.request.job,
                    revision: d.fleet.revision,
                    peer: f.peer,
                    term: monitor.term,
                    elapsed_ms: f.elapsed_ms,
                    observations: f.observations,
                    cause: f.cause,
                })
                .await
            }
            .await;
            health.scheduling = Some(match res {
                Ok(j) => format!("handling a second failure in {:?}", j.phase),
                Err(e) => e.to_string(),
            });
        }
        if d.fleet.current.is_some() || !health.degraded.is_empty() {
            monitor.balance = balance::Monitor::default();
        }
        // Group 1 is M. Only a single movement and reservation can be
        // admitted at a time. A blocked group cannot starve other repairs.
        if !plans.is_empty()
            && let Err(e) = self.check_shared_store().await
        {
            for (index, _) in plans {
                health.degraded[index].blocked = e.to_string();
            }
            health.scheduling = Some(e.to_string());
            return health;
        }
        let inventory = resources(&nodes, d);
        if d.fleet.current.is_none() && health.degraded.is_empty() {
            health.balance = Some(
                self.balance_tick(&mut monitor.balance, d, &nodes, &inventory, now)
                    .await,
            );
        }
        for (index, failure) in plans {
            let group = failure.group;
            match self.authorize_repair(d, &inventory, failure).await {
                Ok(()) => {
                    health.scheduling = Some(format!("approved replacement for group {group}"));
                    break;
                }
                Err(e) => health.degraded[index].blocked = e.to_string(),
            }
        }
        health
    }
    pub(in crate::native) async fn watch_health(self: Arc<Self>, mut stop: watch::Receiver<bool>) {
        let mut timer = crate::skip_interval(SAMPLE);
        let mut monitor = Monitor::default();
        loop {
            tokio::select! {_=crate::tls::wait_shutdown(&mut stop)=>break,_=timer.tick()=>{}}
            let Some(s) = self
                .net
                .peer(META)
                .map(|p| p.status())
                .filter(Status::is_leader)
            else {
                monitor = Monitor::default();
                continue;
            };
            if monitor.term != s.term {
                monitor = Monitor {
                    term: s.term,
                    ..Default::default()
                }
            }
            let Some(d) = self.topology.load() else {
                continue;
            };
            let health = tokio::select! {_=crate::tls::wait_shutdown(&mut stop)=>break,h=self.health_tick(&d,&mut monitor)=>h};
            *self.topology.health.write() = health;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn failures_need_distinct_samples_without_gaps_and_consistent_cause() {
        let mut m = Monitor::default();
        let t = Instant::now();
        let mut observe = |seconds, cause| m.observe(t + SAMPLE * seconds, 2, 7, cause);
        assert_eq!(observe(0, Failure::Offline), (0, 1));
        assert_eq!(observe(1, Failure::Offline), (1000, 2));
        assert_eq!(observe(1, Failure::Offline), (1000, 2));
        assert_eq!(observe(2, Failure::Offline), (2000, 3));
        assert_eq!(observe(3, Failure::FailedReplica), (0, 1));
        assert_eq!(observe(8, Failure::FailedReplica), (0, 1));
        assert_eq!(
            m.observe(t + SAMPLE * 9, 2, 8, Failure::FailedReplica),
            (0, 1)
        );
    }

    #[test]
    fn five_voter_majority_selects_highest_term_leader_and_ignores_stale_or_lagging_peer() {
        let mk = |peer: u64, leader: u64, term: u64, committed: u64| Status {
            group: 2,
            peer,
            leader,
            serving: peer == leader,
            term,
            committed,
            applied: committed,
            stable: committed,
            voters: vec![1, 2, 3, 4, 5],
            ..Default::default()
        };

        // 1) Node 5 is dead; node 1 is a stale partitioned leader at term 4;
        //    {2, 3, 4} form the current term-5 quorum led by node 3.
        let stale_leader = mk(1, 1, 4, 50);
        let mut current_leader = mk(3, 3, 5, 200);
        current_leader.last_ack_ms = BTreeMap::from([(2, 100), (4, 150), (5, 5000)]);
        current_leader.matched = BTreeMap::from([(2, 195), (3, 200), (4, 200), (5, 50)]);
        let f2 = mk(2, 3, 5, 195);
        let f4 = mk(4, 3, 5, 200);

        let observed = [&stale_leader, &f2, &current_leader, &f4];
        let (leader, witnesses) = majority(&observed, 5, 5).unwrap();
        assert_eq!((leader.peer, leader.term), (3, 5));
        assert_eq!(witnesses, vec![2, 3, 4]);

        // 2) Same-term lagging peer 1 (matched=10 << committed=200) must not block the 3-node quorum.
        let lagging_f1 = mk(1, 3, 5, 10);
        current_leader.last_ack_ms.insert(1, 200);
        current_leader.matched.insert(1, 10);
        let observed_lag = [&lagging_f1, &f2, &current_leader, &f4];
        let (leader2, witnesses2) = majority(&observed_lag, 5, 5).unwrap();
        assert_eq!(leader2.peer, 3);
        assert_eq!(witnesses2, vec![2, 3, 4]);

        // 3) Fewer than quorum (only 2 caught-up voters) must still be rejected.
        let observed_small = [&lagging_f1, &f2, &current_leader];
        assert!(majority(&observed_small, 5, 5).is_err());

        // 4) 1-voter group never authorizes automatic repair.
        let solo = Status {
            group: 2,
            peer: 1,
            leader: 1,
            serving: true,
            term: 2,
            voters: vec![1],
            ..Default::default()
        };
        assert!(majority(&[&solo], 1, 1).is_err());
    }
}
