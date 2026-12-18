//! The CLI, the scheduler and the request path use the same definition of
//! an eligible primary. A node registration is not evidence of an LS role.
use crate::RouterDirectory;
use futures::future::join_all;
use serde_json::{Value, json};
use simpledb_catalog::EtcdGlobalCatalog;
use simpledb_catalog::global_catalog::{ManagedSnapshot, PublishedLeader};
use simpledb_common::DbResult;
use simpledb_common::cluster::{NodeHealth, RouterReport, ShardHealth, derive_ls_url};
use simpledb_server::datanode::probe_managed_node;
use std::collections::{BTreeMap, HashMap};
use std::time::{Duration, Instant};

pub(super) struct Observation {
    pub started: Instant,
    pub snap: ManagedSnapshot,
    pub health: HashMap<String, NodeHealth>,
}

impl Observation {
    pub async fn read(cat: &EtcdGlobalCatalog, client: &reqwest::Client) -> DbResult<Self> {
        let started = Instant::now();
        let snap = cat.managed_snapshot().await?;
        let health = join_all(snap.nodes.values().map(|n| async move {
            Some((n.node_id.clone(), probe_managed_node(client, n).await?))
        }))
        .await
        .into_iter()
        .flatten()
        .collect();
        Ok(Self {
            started,
            snap,
            health,
        })
    }

    pub fn shard(&self, ls: &str, id: &str) -> Option<&ShardHealth> {
        self.snap.valid_registration(id)?;
        self.health.get(id)?.shards.get(ls)
    }

    pub fn primary(&self, ls: &str) -> Option<(&PublishedLeader, &ShardHealth)> {
        let l = self.snap.leaders.get(ls)?;
        let h = self.shard(ls, &l.leader_id)?;
        h.writable(l.term, l.writer_epoch).then_some((l, h))
    }

    pub fn covered(&self, ls: &str, id: &str, primary: &ShardHealth) -> bool {
        let pl = &self.snap.placements[ls];
        self.shard(ls, id).is_some_and(|r| {
            r.covers(primary) && (r.election_running || !pl.is_eligible_member(id))
        })
    }

    pub fn sufficient_capacity(&self, id: &str) -> bool {
        let Some(health) = self.health.get(id) else {
            return false;
        };
        health.capacity_available
            && self.snap.valid_registration(id).is_some()
            && self
                .snap
                .placements
                .values()
                .filter(|p| p.is_assigned_member(id))
                .all(|p| {
                    self.primary(&p.ls_id)
                        .is_some_and(|(l, h)| l.leader_id == id || self.covered(&p.ls_id, id, h))
                })
    }

    pub fn update_routes(&self, dir: &RouterDirectory, router_id: &str) -> RouterReport {
        let spec = &self.snap.persisted.spec;
        let mut routes = BTreeMap::new();
        let ttl = Duration::from_millis((spec.ha.lease_ttl_ms / 2).min(2_000));
        for s in &spec.streams {
            let ls = &s.id;
            let Some(cell) = dir.get_cell(ls) else {
                continue;
            };
            let primary = self.primary(ls);
            let mut replicas = Vec::new();
            if let Some(pl) = self.snap.placements.get(ls) {
                // Learners do not receive reads or safe timestamps. Reuse a
                // promoted temp only after its election loop is actually running.
                for id in pl.permanent_members.iter().chain(&pl.eligible_temp_members) {
                    if let Some(r) = self.shard(ls, id)
                        && r.role == "replica"
                        && r.election_running
                        && let Some(n) = spec.node(id)
                    {
                        replicas.push((derive_ls_url(&n.origin, ls), r));
                    }
                }
            }
            let local = dir.fused.get().and_then(|f| {
                let node = f.node.upgrade()?;
                if node.managed_cluster.as_deref() != Some(&spec.cluster_id) {
                    return None;
                }
                let reg = self.snap.valid_registration(&node.node_id)?;
                let health = self.shard(ls, &node.node_id)?;
                let url = derive_ls_url(&reg.origin, ls);
                if !primary.is_some_and(|(l, _)| l.leader_id == node.node_id)
                    && !replicas.iter().any(|(u, _)| *u == url)
                {
                    return None;
                }
                simpledb_server::datanode::local::LocalTarget::observe(
                    &node,
                    reg,
                    ls,
                    health,
                    self.started,
                    self.started + ttl,
                )
            });
            if let Some(route) = cell.install_verified_route(
                self.started,
                ttl,
                primary.map(|(l, h)| (l.route(), h)),
                replicas,
                local,
            ) {
                routes.insert(ls.clone(), route);
            }
        }
        RouterReport {
            router_id: router_id.to_owned(),
            observed_at_ms: simpledb_common::now_unix_ms()
                .saturating_sub(self.started.elapsed().as_millis() as u64),
            tso_ready: dir.tso_ready(),
            generation: self.snap.persisted.generation,
            routes,
        }
    }

    fn status(&self) -> Value {
        let snap = &self.snap;
        let spec = &snap.persisted.spec;
        let mut serving = true;
        let mut redundant = true;
        let mut balanced = snap.handoffs.is_empty() && snap.ops.is_empty();
        let mut counts: BTreeMap<&str, usize> =
            spec.nodes.iter().map(|n| (n.id.as_str(), 0)).collect();
        let mut streams = Vec::new();
        for s in &spec.streams {
            let ls = &s.id;
            let pl = snap.placements.get(ls);
            let valid = self.primary(ls);
            let l = valid.map(|(l, _)| l);
            if let Some(l) = l {
                *counts.entry(&l.leader_id).or_default() += 1;
            }
            let routed = l.is_some_and(|v| snap.routes_match(ls, v));
            let members: Vec<_> = s
                .members
                .iter()
                .filter(|n| self.shard(ls, n).is_some())
                .collect();
            let mut eligible = vec![];
            if let (Some(p), Some((_, h))) = (pl, valid) {
                eligible.extend(
                    p.permanent_members
                        .iter()
                        .chain(&p.eligible_temp_members)
                        .filter(|id| {
                            self.covered(ls, id, h)
                                && self.shard(ls, id).is_some_and(|r| r.election_running)
                        }),
                );
            }
            let protected = !eligible.is_empty();
            let steady = routed
                && protected
                && pl.is_some_and(|p| {
                    p.temp_members.is_empty() && p.eligible_temp_members.is_empty()
                })
                && !snap.handoffs.contains_key(ls)
                && self
                    .health
                    .iter()
                    .all(|(id, n)| !n.shards.contains_key(ls) || s.members.contains(id));
            let mut issues = Vec::new();
            if pl.is_none() {
                issues.push("missing_placement");
            }
            if !snap.leaders.contains_key(ls) {
                issues.push("no_published_leader");
            } else if valid.is_none() {
                issues.push("leader_not_write_ready");
            }
            if snap.routers.is_empty() {
                issues.push("no_router");
            } else if snap.routers.values().any(|r| !r.tso_ready) {
                issues.push("tso_not_ready");
            } else if !routed {
                issues.push("routes_not_converged");
            }
            if !protected {
                issues.push("no_caught_up_standby");
            }
            if snap.handoffs.contains_key(ls) {
                issues.push("handoff");
            }
            serving &= routed;
            redundant &= protected;
            balanced &= steady;
            streams.push(json!({
                "ls_id":ls, "preferred_primary":s.preferred_primary, "members":s.members, "live_members":members,
                "on_preferred_primary":l.is_some_and(|v| v.leader_id == s.preferred_primary),
                "init_state":pl.map(|p| p.init_state), "placement_version":pl.map(|p| p.placement_version),
                "temp_members":pl.map(|p| &p.temp_members), "eligible_temp_members":pl.map(|p| &p.eligible_temp_members),
                "hot_standbys":eligible, "published_leader":snap.leaders.get(ls),
                "leader_node_id":l.map(|l| &l.leader_id), "leader_url":l.map(|l| &l.advertise_url),
                "term":l.map(|l| l.term), "writer_epoch":l.map(|l| l.writer_epoch),
                "durable_lsn":valid.map(|(_,h)| h.durable_lsn), "wal_seq":valid.map(|(_,h)| h.wal_seq),
                "serving":routed, "redundancy_restored":protected, "balanced":steady, "issues":issues
            }));
        }
        balanced &= counts.values().max().unwrap_or(&0) - counts.values().min().unwrap_or(&0) <= 1;
        let live_nodes: Vec<_> = spec
            .nodes
            .iter()
            .filter_map(|n| snap.nodes.get(&n.id))
            .collect();
        json!({
            "cluster_id":spec.cluster_id, "generation":snap.persisted.generation, "mod_revision":snap.spec_revision,
            "observation_revision":snap.revision,"wal_mode":spec.wal_durability.mode, "serving":serving,
            "redundancy_restored":redundant,"balanced":balanced,"primary_counts":counts,
            "live_nodes":live_nodes,"node_health":self.health,"routers":snap.routers,
            "controller":snap.controller.as_ref().map(|(leader, _)| leader),
            "handoffs":snap.handoffs.values().collect::<Vec<_>>(),"ops":snap.ops,"streams":streams
        })
    }
}

pub async fn cluster_status(cat: &EtcdGlobalCatalog, client: &reqwest::Client) -> DbResult<Value> {
    Ok(Observation::read(cat, client).await?.status())
}
