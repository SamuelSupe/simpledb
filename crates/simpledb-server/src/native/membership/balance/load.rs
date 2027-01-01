use super::*;
use serde::{Deserialize, Serialize};
use simpledb_consensus::PipelineStats;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Report {
    pub interval_ms: u64,
    pub nodes: BTreeMap<u64, NodeLoad>,
    pub groups: BTreeMap<u64, GroupLoad>,
    pub replica_gap: u64,
    pub leader_gap: u64,
    pub candidates: usize,
    pub candidate: Option<Balance>,
    pub copy_bytes: u64,
    pub copy_ms: u64,
    pub blocked: Option<String>,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct NodeLoad {
    pub replicas: u64,
    pub leaders: u64,
    pub cpu_permille: Option<u64>,
    pub millicores: u64,
    pub available: u64,
    pub disk: u64,
    pub used_permille: u64,
    pub reserved: u64,
    pub apply_us_per_sec: u64,
    pub leader_load: u64,
    pub replica_load: u64,
    pub eligible: bool,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct GroupLoad {
    pub leader: u64,
    pub node: u64,
    pub term: u64,
    pub config_index: u64,
    pub zones: usize,
    pub copy_bytes: u64,
    pub requests_per_sec: u64,
    pub writes_per_sec: u64,
    pub write_bytes_per_sec: u64,
    pub queue_us_per_sec: u64,
    pub apply_us_per_sec: u64,
    pub leader_load: u64,
    pub replica_load: u64,
    pub max_lag: u64,
    pub caught_up: Vec<u64>,
}
pub(super) struct Sample {
    at: Instant,
    revision: u64,
    peers: BTreeMap<(u64, u64), (u64, u64, PipelineStats, u64)>,
    cpus: BTreeMap<u64, (Uuid, Option<(u64, u64)>)>,
}
pub(super) fn ratio(value: u64, base: u64) -> u64 {
    ((value as u128 * 1000) / base.max(1) as u128).min(1000) as u64
}
fn spread(values: impl Iterator<Item = u64>) -> u64 {
    let (min, max) = values.fold((u64::MAX, 0u64), |(a, b), x| (a.min(x), b.max(x)));
    max.saturating_sub(min)
}

impl Sample {
    pub(super) fn new(d: &Directory, nodes: &BTreeMap<u64, Info>, now: Instant) -> Self {
        let mut peers = BTreeMap::new();
        let mut cpus = BTreeMap::new();
        for (&n, i) in nodes {
            cpus.insert(n, (i.instance, i.cpu));
            for s in &i.groups {
                let writes = i.pipelines.get(&s.group).map_or(0, |p| p.requests);
                peers.insert((s.group, s.peer), (s.term, s.leader, s.counters, writes));
            }
        }
        Self {
            at: now,
            revision: d.fleet.revision,
            peers,
            cpus,
        }
    }
    pub(super) fn measure(
        &self,
        old: &Self,
        spec: &ClusterSpec,
        d: &Directory,
        nodes: &BTreeMap<u64, Info>,
        r: &Resources,
    ) -> Result<Report, &'static str> {
        let dt = self.at.saturating_duration_since(old.at).as_micros() as u64;
        if self.revision != old.revision
            || !(400_000..=4_000_000).contains(&dt)
            || self.cpus.len() != old.cpus.len()
            || self
                .cpus
                .iter()
                .any(|(id, (inst, _))| old.cpus.get(id).is_none_or(|(i, _)| i != inst))
        {
            return Err("sampling gap or changed process or directory");
        }
        let rate = |v: u64, last: u64| v.saturating_sub(last).saturating_mul(1_000_000) / dt;
        let mut report = Report {
            interval_ms: dt / 1000,
            ..Default::default()
        };
        for (&n, i) in nodes {
            let cpu = match (i.cpu, old.cpus[&n].1) {
                (Some((a, q)), Some((b, q0))) if q != 0 && q == q0 && a >= b => {
                    Some(ratio(rate(a, b), q * 1000))
                }
                _ => None,
            };
            let reserved = d
                .fleet
                .current
                .as_ref()
                .and_then(|j| j.reserved.get(&n))
                .copied()
                .unwrap_or_default();
            let available = i.available.saturating_sub(reserved);
            let eligible = r.free.contains_key(&n)
                && i.disk > 0
                && i.revision == d.fleet.revision
                && !d.fleet.failed_stores.contains(&i.store_id)
                && !d.fleet.draining(n)
                && available > spec.dr.reserve_disk_bytes;
            report.nodes.insert(
                n,
                NodeLoad {
                    reserved,
                    available,
                    eligible,
                    disk: i.disk,
                    used_permille: ratio(i.disk.saturating_sub(available), i.disk),
                    millicores: i.cpu.map_or(0, |c| c.1),
                    cpu_permille: cpu,
                    ..Default::default()
                },
            );
        }
        for (&g, p) in &d.placements {
            let n_voters = p.peers.len();
            let obs = health::voters(nodes, g, &p.peers);
            let s = *obs
                .iter()
                .find(|s| s.is_leader() && s.serving)
                .ok_or("missing group leader")?;
            if obs.len() != n_voters || obs.iter().any(|o| o.term != s.term || o.leader != s.peer) {
                return Err("stable voters do not yet agree on a leader");
            }
            let n = p.peers[&s.peer];
            let mut load = GroupLoad {
                leader: s.peer,
                node: n,
                term: s.term,
                config_index: s.config_index,
                copy_bytes: r.bytes.get(&g).copied().unwrap_or(0).max(1 << 20),
                zones: model::zones(spec.placement, spec.voters, &d.nodes, &p.peers, g == META)
                    .map_err(|_| "invalid zones")?,
                ..Default::default()
            };
            let mut apply = 0;
            for voter in obs {
                let id = p.peers[&voter.peer];
                let node = report.nodes.get_mut(&id).ok_or("missing node")?;
                let (term, leader, c, prev) = old.peers.get(&(g, voter.peer)).ok_or("new voter")?;
                if (*term, *leader) != (s.term, s.peer)
                    || nodes[&id].revision != d.fleet.revision
                    || !nodes[&id].restoring.is_empty()
                    || !nodes[&id].mount_errors.is_empty()
                {
                    return Err("configuration or term changing, or a replica is restoring");
                }
                let lag = s.committed.saturating_sub(voter.applied.min(voter.stable));
                load.max_lag = load.max_lag.max(lag);
                let applied = rate(voter.counters.apply_us, c.apply_us);
                node.apply_us_per_sec = node.apply_us_per_sec.saturating_add(applied);
                apply += applied;
                if g != META {
                    node.replicas += 1
                }
                if voter.peer != s.peer {
                    if lag <= 64
                        && s.last_ack_ms.get(&voter.peer).is_some_and(|v| *v <= 1500)
                        && s.matched
                            .get(&voter.peer)
                            .is_some_and(|v| v.saturating_add(64) >= s.committed)
                    {
                        load.caught_up.push(id);
                    }
                    continue;
                }
                if g != META {
                    node.leaders += 1
                }
                let stats = s.counters;
                load.requests_per_sec =
                    rate(stats.proposals, c.proposals) + rate(stats.read_requests, c.read_requests);
                load.write_bytes_per_sec = rate(stats.proposal_bytes, c.proposal_bytes);
                load.queue_us_per_sec = rate(stats.queue_us, c.queue_us);
                load.writes_per_sec = rate(self.peers[&(g, s.peer)].3, *prev);
                // Normalization is a ranking estimate. Actual disk percentage,
                // CPU and the raw rates are always reported independently.
                let bytes = load.write_bytes_per_sec / 32768;
                let queue = (load.queue_us_per_sec / 4000).min(load.requests_per_sec);
                load.leader_load = load.requests_per_sec + bytes + queue;
                node.leader_load += load.leader_load;
            }
            load.apply_us_per_sec = apply / n_voters.max(1) as u64;
            load.replica_load = load.apply_us_per_sec / 1000 + load.write_bytes_per_sec / 32768;
            for id in p.peers.values() {
                report.nodes.get_mut(id).unwrap().replica_load += load.replica_load;
            }
            report.groups.insert(g, load);
        }
        let eligible = report
            .nodes
            .iter()
            .filter(|(id, n)| d.nodes[id].data && (n.eligible || n.replicas > 0));
        report.replica_gap = spread(eligible.clone().map(|(_, n)| n.replicas));
        report.leader_gap = spread(eligible.map(|(_, n)| n.leaders));
        Ok(report)
    }
}
