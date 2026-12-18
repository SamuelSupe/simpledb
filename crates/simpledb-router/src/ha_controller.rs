//! One health observation per Router tick, shared between routing and HA
//! management. A slow planned migration must never stall route discovery.
mod observation;
use crate::pool::RouterDirectory;
use observation::Observation;
pub use observation::cluster_status;
use simpledb_catalog::EtcdGlobalCatalog;
use simpledb_common::cluster::{
    ManagedClusterSpec, ManagedControllerLeader, ManagedReconcileAction as Action, ReconcileInput,
    RouterReport, derive_ls_url, plan_cluster_reconcile,
};
use simpledb_common::config::EtcdConfig;
use simpledb_common::{DbResult, now_unix_ms};
use std::collections::HashMap;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tokio::task::JoinHandle;

pub fn spawn_managed_ha_controller(
    spec: ManagedClusterSpec,
    ec: EtcdConfig,
    dir: Arc<RouterDirectory>,
    token: Option<String>,
    ready: Arc<AtomicBool>,
    mut shutdown: watch::Receiver<bool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let id = dir.router_id.clone();
        while !*shutdown.borrow() {
            let cat = tokio::select! {
                _ = crate::wait_shutdown(&mut shutdown) => break,
                r = EtcdGlobalCatalog::connect(&ec) => match r {
                    Ok(c) => c,
                    Err(e) => {
                        tracing::warn!("HA catalog connection failed: {e}");
                        tokio::time::sleep(Duration::from_millis(500)).await;
                        continue;
                    }
                }
            };
            let (latest, rx) = watch::channel(None);
            let observe = async {
                let phase = id.bytes().fold(0u64, |v, b| (v * 31 + u64::from(b)) % 100);
                let start = tokio::time::Instant::now() + Duration::from_millis(phase);
                let mut tick = tokio::time::interval_at(start, Duration::from_millis(250));
                tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    tick.tick().await;
                    let obs = Observation::read(&cat, &dir.client).await?;
                    if obs.snap.persisted.spec.cluster_id != spec.cluster_id {
                        for cell in dir.cells.iter() {
                            cell.mark_no_leader();
                        }
                        break Err::<(), _>(crate::busy_err("managed cluster identity changed"));
                    }
                    let report = obs.update_routes(&dir, &id);
                    if ready.load(Ordering::Acquire) {
                        latest.send_replace(Some((Arc::new(obs), report)));
                    }
                }
            };
            let mut scheduler = Scheduler::default();
            let mut lease = None;
            let reports =
                publish_and_reconcile(&cat, &dir, token.as_deref(), &mut scheduler, &mut lease, rx);
            let stopping = tokio::select! {
                _ = crate::wait_shutdown(&mut shutdown) => true,
                r = observe => {
                    if let Err(e) = r { tracing::warn!("HA observation interrupted: {e}"); }
                    false
                },
                _ = reports => true
            };
            if let Some(lid) = lease {
                cat.release_ha_lease(lid).await;
            }
            scheduler.reset(&cat).await;
            if stopping {
                break;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
}

// The observer never waits for a write to etcd. Keep one in-flight report,
// coalesce superseded observations and give the scheduler only acknowledged
// reports. An interrupted publishing session cancels its scheduler as well.
async fn publish_and_reconcile(
    cat: &EtcdGlobalCatalog,
    dir: &RouterDirectory,
    token: Option<&str>,
    scheduler: &mut Scheduler,
    lease: &mut Option<i64>,
    mut latest: watch::Receiver<Option<(Arc<Observation>, RouterReport)>>,
) {
    loop {
        let (tx, mut rx) = watch::channel(None);
        let publisher = async {
            let mut last_keepalive = Instant::now();
            while latest.changed().await.is_ok() {
                let Some((obs, report)) = latest.borrow_and_update().clone() else {
                    continue;
                };
                let lid = match *lease {
                    Some(lid) => {
                        if last_keepalive.elapsed() >= Duration::from_secs(1) {
                            cat.keep_alive_node_lease(lid).await?;
                            last_keepalive = Instant::now();
                        }
                        lid
                    }
                    None => {
                        let lid = cat.grant_node_lease(5).await?;
                        *lease = Some(lid);
                        last_keepalive = Instant::now();
                        lid
                    }
                };
                let ttl =
                    Duration::from_millis((obs.snap.persisted.spec.ha.lease_ttl_ms / 2).min(2_000));
                if obs.started.elapsed() < ttl
                    && !latest.has_changed().unwrap_or(true)
                    && cat.publish_observed_routes(&obs.snap, &report, lid).await?
                    && !latest.has_changed().unwrap_or(true)
                    && obs.started.elapsed() < ttl
                {
                    tx.send_replace(Some(obs));
                }
            }
            Ok::<(), simpledb_common::DbError>(())
        };
        let reconcile = async {
            while rx.changed().await.is_ok() {
                let Some(obs) = rx.borrow_and_update().clone() else {
                    continue;
                };
                let ttl = (obs.snap.persisted.spec.ha.lease_ttl_ms / 2).min(2_000);
                if obs.started.elapsed() >= Duration::from_millis(ttl) {
                    continue;
                }
                if let Err(e) = scheduler
                    .tick(cat, &dir.router_id, &obs, &dir.client, token)
                    .await
                {
                    tracing::warn!("HA scheduler tick failed: {e}");
                }
            }
        };
        tokio::select! {
            r = publisher => match r {
                Ok(()) => break,
                Err(e) => tracing::warn!("HA route publication interrupted: {e}"),
            },
            _ = reconcile => break,
        }
        if let Some(lid) = lease.take() {
            cat.release_ha_lease(lid).await;
        }
        scheduler.reset(cat).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[derive(Default)]
struct Scheduler {
    lease: Option<i64>,
    last_election: Option<Instant>,
    online: HashMap<String, (String, u64)>,
    offline: HashMap<(String, String), u64>,
    last_attempt: HashMap<String, Instant>,
}

impl Scheduler {
    async fn reset(&mut self, cat: &EtcdGlobalCatalog) {
        if let Some(id) = self.lease.take() {
            cat.release_ha_lease(id).await;
        }
        *self = Self::default();
    }

    async fn controller(
        &mut self,
        cat: &EtcdGlobalCatalog,
        id: &str,
        obs: &Observation,
    ) -> DbResult<Option<i64>> {
        // KeepAlive only proves that a lease is alive. The key can be
        // deleted or acquired by a different Router while that is true.
        let owner = obs.snap.controller.as_ref().map(|(_, lease)| *lease);
        if self.lease.is_some() && self.lease != owner {
            self.reset(cat).await;
        }
        if owner.is_some() && self.lease.is_none() {
            return Ok(None);
        }
        if self
            .last_election
            .is_some_and(|t| t.elapsed() < Duration::from_secs(1))
        {
            return Ok(self.lease);
        }
        self.last_election = Some(Instant::now());
        if let Some(lid) = self.lease {
            if cat.keep_alive_node_lease(lid).await.is_ok() {
                return Ok(Some(lid));
            }
            self.reset(cat).await;
            return Ok(None);
        }
        let lid = cat.grant_node_lease(10).await?;
        let rec = ManagedControllerLeader {
            controller_id: id.to_owned(),
            cluster_id: obs.snap.persisted.spec.cluster_id.clone(),
            elected_at_unix_ms: now_unix_ms(),
        };
        if cat.try_acquire_ha_controller(&rec, lid).await? {
            self.lease = Some(lid);
        } else {
            cat.release_ha_lease(lid).await;
        }
        Ok(self.lease)
    }

    fn inputs(&mut self, obs: &Observation) -> ReconcileInput {
        let snap = &obs.snap;
        let now = now_unix_ms();
        let mut input = ReconcileInput {
            placements: snap.placements.clone(),
            now_ms: now,
            active_handoffs: snap.handoffs.keys().cloned().collect(),
            ..Default::default()
        };
        for n in &snap.persisted.spec.nodes {
            let id = &n.id;
            if let Some(reg) = snap
                .valid_registration(id)
                .filter(|_| obs.health.contains_key(id))
            {
                input.live_nodes.insert(id.clone(), reg.clone());
                if obs.sufficient_capacity(id) {
                    input.available_capacity.insert(id.clone());
                }
                if obs.health[id].capacity_available {
                    let entry = self
                        .online
                        .entry(id.clone())
                        .or_insert((reg.boot_id.clone(), now));
                    if entry.0 != reg.boot_id {
                        *entry = (reg.boot_id.clone(), now);
                    }
                    input.node_online_since_ms.insert(id.clone(), entry.1);
                    continue;
                }
            }
            self.online.remove(id);
        }
        for (ls, p) in &snap.placements {
            let Some((leader, h)) = obs.primary(ls) else {
                continue;
            };
            input
                .leaders
                .insert(ls.clone(), (leader.leader_id.clone(), h.durable_lsn));
            for id in p
                .permanent_members
                .iter()
                .chain(&p.temp_members)
                .chain(&p.eligible_temp_members)
            {
                let key = (ls.clone(), id.clone());
                let is_primary = id == &leader.leader_id;
                let mounted = obs.shard(ls, id).is_some_and(|r| {
                    is_primary
                        || (r.role == "replica"
                            && (!p.is_eligible_member(id) || r.election_running))
                });
                if mounted {
                    self.offline.remove(&key);
                    let r = obs.shard(ls, id).unwrap();
                    input
                        .member_health
                        .insert(key, (is_primary || obs.covered(ls, id, h), r.visible_lsn));
                } else {
                    let since = *self.offline.entry(key.clone()).or_insert(now);
                    input.member_offline_since_ms.insert(key, since);
                }
            }
        }
        input
    }

    async fn tick(
        &mut self,
        cat: &EtcdGlobalCatalog,
        id: &str,
        obs: &Observation,
        client: &reqwest::Client,
        token: Option<&str>,
    ) -> DbResult<()> {
        let snap = &obs.snap;
        let spec = &snap.persisted.spec;
        if !spec.repair.enabled
            && !spec.balance.enabled
            && snap
                .placements
                .values()
                .all(|p| p.temp_members.is_empty() && p.eligible_temp_members.is_empty())
        {
            if self.lease.is_some() {
                self.reset(cat).await;
            }
            return Ok(());
        }
        let Some(lid) = self.controller(cat, id, obs).await? else {
            return Ok(());
        };
        if obs.started.elapsed() >= Duration::from_secs(1) {
            return Ok(());
        }
        let input = self.inputs(obs);
        let actions = plan_cluster_reconcile(spec, &input);
        // Re-read after any membership change. In particular do not schedule a
        // migration against a placement we just changed in this tick.
        let Some(action) = actions.into_iter().min_by_key(|a| match a {
            Action::PromoteTempEligible { .. } => 0,
            Action::AddTempLearner { .. } => 1,
            Action::RemoveTempMember { .. } => 2,
            Action::StartHandoff { .. } => 3,
        }) else {
            return Ok(());
        };
        let mut next = match action {
            Action::AddTempLearner { ls_id, node_id } => {
                let mut p = snap.placements[&ls_id].clone();
                p.temp_members.push(node_id);
                p
            }
            Action::PromoteTempEligible { ls_id, node_id } => {
                let mut p = snap.placements[&ls_id].clone();
                p.temp_members.retain(|m| m != &node_id);
                p.eligible_temp_members.push(node_id);
                p
            }
            Action::RemoveTempMember { ls_id, node_id } => {
                let mut p = snap.placements[&ls_id].clone();
                p.temp_members.retain(|m| m != &node_id);
                p.eligible_temp_members.retain(|m| m != &node_id);
                p
            }
            Action::StartHandoff {
                ls_id,
                from_node_id,
                to_node_id,
                reason,
            } => {
                if self
                    .last_attempt
                    .get(&ls_id)
                    .is_some_and(|t| t.elapsed() < Duration::from_secs(2))
                {
                    return Ok(());
                }
                let (Some(from), Some(to)) = (spec.node(&from_node_id), spec.node(&to_node_id))
                else {
                    return Ok(());
                };
                let Some((l, _)) = obs.primary(&ls_id) else {
                    return Ok(());
                };
                if !snap.routes_match(&ls_id, l) {
                    return Ok(());
                }
                self.last_attempt.insert(ls_id.clone(), Instant::now());
                let url = format!(
                    "{}/v1/datanode/shards/{ls_id}/handoff",
                    from.origin.trim_end_matches('/')
                );
                let mut req = client.post(url).timeout(Duration::from_secs(20)).json(&serde_json::json!({
                    "target_node_id":to_node_id,"target_url":derive_ls_url(&to.origin,&ls_id),
                    "max_wait_ms":2000,"source_term":l.term,"placement_version":snap.placements[&ls_id].placement_version,
                    "controller_lease":lid,"reason":reason
                }));
                if let Some(tok) = token {
                    req = req.bearer_auth(tok);
                }
                let reply = req.send().await.map_err(crate::busy_err)?;
                if !reply.status().is_success() {
                    tracing::warn!(ls=%ls_id,status=%reply.status(),"controlled handoff failed; will reobserve");
                }
                return Ok(());
            }
        };
        next.placement_version += 1;
        if cat.reconcile_placement(snap, lid, &next).await? {
            tracing::info!(ls=%next.ls_id,version=next.placement_version,"managed placement committed");
        }
        Ok(())
    }
}
