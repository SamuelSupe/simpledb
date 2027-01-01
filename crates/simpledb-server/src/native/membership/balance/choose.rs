use super::*;
use load::{GroupLoad, NodeLoad, Report, ratio};
use std::collections::{BTreeSet, VecDeque};

fn load(n: &NodeLoad, leader: bool) -> u64 {
    let cpu = n.cpu_permille.unwrap_or_default();
    if leader {
        n.leader_load + cpu / 2
    } else {
        n.replica_load + cpu / 4 + n.apply_us_per_sec / 2000
    }
}
fn fit(from: &NodeLoad, to: &NodeLoad, amount: u64) -> u64 {
    if from.millicores > 0 && to.millicores > 0 {
        amount
            .saturating_mul(from.millicores)
            .div_ceil(to.millicores)
    } else {
        amount
    }
}
fn hot(g: &GroupLoad) -> bool {
    g.writes_per_sec >= 12 || g.requests_per_sec >= 80 || g.write_bytes_per_sec >= 1 << 20
}
fn gain(before: u64, after: u64, percent: u64) -> bool {
    after < before && (before - after) as u128 * 100 >= before as u128 * percent as u128
}
#[derive(Clone, Copy)]
struct Edge {
    group: u64,
    from: u64,
    source: u64,
    target: u64,
}
struct Planner<'a> {
    spec: &'a ClusterSpec,
    d: &'a Directory,
    r: &'a Report,
    ms: u64,
    selected: Vec<Balance>,
    leaders: Vec<Edge>,
    replicas: Vec<Edge>,
    peak: Vec<(u64, u64)>,
    replica_peak: Vec<(u64, u64)>,
    uniform: bool,
    cooling: bool,
}
impl Planner<'_> {
    fn add(&mut self, m: Edge, reason: Reason, before: u64, after: u64) {
        if after >= before {
            return;
        }
        let g = &self.r.groups[&m.group];
        self.selected.push(Balance {
            reason,
            group: m.group,
            from: m.from,
            source: m.source,
            target: m.target,
            leader: g.leader,
            term: g.term,
            config_index: g.config_index,
            meta_term: self.r.groups[&META].term,
            issued_ms: self.ms,
            elapsed_ms: 0,
            observations: 0,
            before,
            after,
        });
    }
    fn evaluate(&mut self, m: Edge, leader: bool, zones: usize) {
        let spec = self.spec;
        let g = &self.r.groups[&m.group];
        let a = &self.r.nodes[&m.source];
        let b = &self.r.nodes[&m.target];
        if !b.eligible || b.cpu_permille.is_some_and(|u| u >= 900) || b.used_permille >= 950 {
            return;
        }
        let threshold = spec.scheduling.min_improvement_percent;
        let (loads, amount) = if leader {
            (&self.peak, g.leader_load)
        } else {
            (&self.replica_peak, g.replica_load)
        };
        let before = loads[0].0;
        let other = loads
            .iter()
            .find(|(_, id)| *id != m.source && *id != m.target)
            .map_or(0, |x| x.0);
        let src = load(a, leader);
        let dst = load(b, leader);
        let after = other
            .max(src.saturating_sub(amount))
            .max(dst + fit(a, b, amount));
        if leader {
            // Avoid exchanging one undivided hotspot for the same bottleneck
            // elsewhere. CPU, M and all other groups stay on their hosts.
            if hot(g)
                && (m.group != META || a.cpu_permille.is_some_and(|u| u >= 850))
                && src == before
                && gain(before, after, threshold)
            {
                self.add(m, Reason::LeaderLoad, before, after);
            }
            if m.group != META
                && self.r.leader_gap > 1
                && (self.uniform || !hot(g))
                && (self.uniform || after <= before + 10)
            {
                self.leaders.push(m);
            }
            return;
        }
        let free = b.available.saturating_sub(g.copy_bytes);
        if free < spec.dr.reserve_disk_bytes || zones < g.zones {
            return;
        }
        let after_disk = ratio(b.disk.saturating_sub(free), b.disk);
        if after_disk >= 950 {
            return;
        }
        if a.used_permille >= 900
            || a.available < spec.dr.reserve_disk_bytes.saturating_add(g.copy_bytes)
        {
            // Compare the risk on the proposed target with the congested
            // source. Moving one replica cannot immediately free shared WAL.
            if after_disk.saturating_add(50) < a.used_permille {
                self.add(m, Reason::Capacity, a.used_permille, after_disk);
            }
        }
        if zones > g.zones {
            let max_zones = self.spec.voters;
            self.add(
                m,
                Reason::Zone,
                max_zones.saturating_sub(g.zones) as u64,
                max_zones.saturating_sub(zones) as u64,
            );
            return;
        }
        if m.group == META {
            return;
        }
        if hot(g)
            && amount >= 20
            && src == before
            && before >= 200
            && gain(before, after, threshold)
            && g.copy_bytes <= spec.scheduling.recovery_bytes_per_sec.saturating_mul(60)
        {
            self.add(m, Reason::ReplicaLoad, before, after);
        }
        // Do not spend a large copy for a small count difference, or move
        // to a host already materially busier than the source.
        if self.r.replica_gap > 1
            && (self.uniform || after <= before + 20)
            && (g.copy_bytes <= spec.scheduling.recovery_bytes_per_sec.saturating_mul(60)
                || a.replicas > b.replicas + 2)
        {
            self.replicas.push(m);
        }
    }
    fn collect(&mut self) {
        for (&group, g) in &self.r.groups {
            let p = &self.d.placements[&group].peers;
            if g.caught_up.len() + 1 != p.len() {
                continue;
            }
            let ctl = &self.d.fleet.control;
            if ctl.eligible(Automation::Leader, group, self.ms) {
                for &target in &g.caught_up {
                    self.evaluate(
                        Edge {
                            group,
                            from: g.leader,
                            source: g.node,
                            target,
                        },
                        true,
                        g.zones,
                    );
                }
            } else if !ctl.paused.contains(&Automation::Leader) {
                self.cooling = true;
            }
            if !ctl.eligible(Automation::Replica, group, self.ms) {
                self.cooling |= !ctl.paused.contains(&Automation::Replica);
                continue;
            }
            for (&from, &source) in p {
                for &target in self.r.nodes.keys() {
                    if p.values().any(|&id| id == target) {
                        continue;
                    }
                    let mut moved = p.clone();
                    moved.insert(from, target);
                    if let Ok(coverage) = model::zones(
                        self.spec.placement,
                        self.spec.voters,
                        &self.d.nodes,
                        &moved,
                        group == META,
                    ) {
                        self.evaluate(
                            Edge {
                                group,
                                from,
                                source,
                                target,
                            },
                            false,
                            coverage,
                        );
                    }
                }
            }
        }
        self.counts(true);
        self.counts(false);
    }
    // A local max may not have a vote on the least loaded host. Follow an
    // augmenting path through hosts one below the source. One step is safe to
    // perform now. Recompute the rest from the next verified configuration.
    fn counts(&mut self, leader: bool) {
        let edges = if leader {
            std::mem::take(&mut self.leaders)
        } else {
            std::mem::take(&mut self.replicas)
        };
        let count = |id: u64| {
            if leader {
                self.r.nodes[&id].leaders
            } else {
                self.r.nodes[&id].replicas
            }
        };
        let reason = if leader {
            Reason::LeaderCount
        } else {
            Reason::ReplicaCount
        };
        let mut direct = false;
        let mut adjacent = BTreeMap::<u64, Vec<Edge>>::new();
        for m in edges {
            let a = count(m.source);
            let b = count(m.target);
            if a > b + 1 {
                self.add(m, reason, a - b, a - b - 2);
                direct = true;
            }
            adjacent.entry(m.source).or_default().push(m);
        }
        if direct {
            return;
        }
        for (&id, first) in &adjacent {
            let a = count(id);
            if a < 2 {
                continue;
            }
            let mut seen = BTreeSet::from([id]);
            let mut todo = VecDeque::new();
            for &m in first {
                if count(m.target) + 1 == a && seen.insert(m.target) {
                    todo.push_back((m.target, m));
                }
            }
            while let Some((n, start)) = todo.pop_front() {
                for m in adjacent.get(&n).into_iter().flatten() {
                    if !seen.insert(m.target) {
                        continue;
                    }
                    let b = count(m.target);
                    if b + 1 < a {
                        self.add(start, reason, a - b, a - b - 2);
                        return;
                    }
                    if b + 1 == a {
                        todo.push_back((m.target, start));
                    }
                }
            }
        }
    }
}

pub(super) fn choices(
    spec: &ClusterSpec,
    d: &Directory,
    r: &Report,
    ms: u64,
) -> (Vec<Balance>, bool) {
    let mut traffic = r
        .groups
        .iter()
        .filter(|(id, _)| **id != META)
        .map(|(_, g)| g.leader_load);
    let hi = traffic.clone().max().unwrap_or_default();
    let lo = traffic.next().map_or(0, |x| traffic.fold(x, u64::min));
    let peaks = |leader| {
        // At most two nodes change. The three largest observations suffice
        // to retain the unaffected maximum for every candidate.
        let mut top = r
            .nodes
            .iter()
            .map(|(&id, n)| (load(n, leader), id))
            .collect::<Vec<_>>();
        top.sort_unstable_by(|a, b| b.cmp(a));
        top.truncate(3);
        top
    };
    let mut planner = Planner {
        spec,
        d,
        r,
        ms,
        peak: peaks(true),
        replica_peak: peaks(false),
        uniform: hi <= lo + lo / 2 + 32,
        leaders: vec![],
        replicas: vec![],
        selected: vec![],
        cooling: false,
    };
    planner.collect();
    let mut chosen = planner.selected;
    let cooling = planner.cooling;
    chosen.sort_by_key(|p| {
        let g = &r.groups[&p.group];
        let dest = &r.nodes[&p.target];
        let cost = if p.transfer() {
            fit(&r.nodes[&p.source], dest, g.leader_load)
        } else {
            g.copy_bytes
        };
        (
            p.reason,
            std::cmp::Reverse(p.before - p.after),
            std::cmp::Reverse(p.before),
            !p.transfer() && p.leader == p.from,
            cost,
            dest.used_permille / 20,
            dest.replicas,
            p.group,
            p.target,
            p.source,
        )
    });
    (chosen, cooling)
}
