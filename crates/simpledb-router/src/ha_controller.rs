//! M2: Managed Multi-LS HA Controller (Auto-Repair Learner/Eligible + Controlled 1/1/1 Balance).
use crate::pool::RouterDirectory;
use serde::Deserialize;
use simpledb_catalog::EtcdGlobalCatalog;
use simpledb_common::cluster::{
    ManagedClusterSpec, ManagedControllerLeader, ManagedHandoffLease, ManagedOpKind,
    ManagedOpsState, ManagedReconcileAction, ReconcileInput, derive_ls_url,
    plan_cluster_reconcile,
};
use simpledb_common::config::{CoordinatorConfig, EtcdConfig, EtcdCoordMode};
use simpledb_common::now_unix_ms;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tokio::task::JoinHandle;

#[derive(Deserialize)]
struct DnHealthMap {
    shards: HashMap<String, DnShardHealth>,
}
#[derive(Deserialize)]
struct DnShardHealth {
    visible_lsn: u64,
    #[serde(default)]
    write_ready: bool,
}

/// Spawn the leader-elected Router-side Managed HA Controller when `repair.enabled || balance.enabled`
/// (and always syncs placement temporary members into `RouterDirectory` replica pools).
pub fn spawn_managed_ha_controller(
    initial_spec: ManagedClusterSpec,
    base_etcd: EtcdConfig,
    dir: Arc<RouterDirectory>,
    admin_token: Option<String>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let controller_id = format!("router-ctrl-{}", uuid::Uuid::new_v4().simple());
        let mut global_ec = base_etcd.clone();
        global_ec.cell_id = "_global".into();
        let mut offline_since: HashMap<String, u64> = HashMap::new();
        let mut online_since: HashMap<String, u64> = HashMap::new();
        let mut lease_id: Option<i64> = None;

        while !*shutdown_rx.borrow() {
            let cat = match EtcdGlobalCatalog::connect(&global_ec).await {
                Ok(c) => c,
                Err(e) => {
                    tracing::warn!("M2 HA controller etcd connect failed: {e}");
                    tokio::select! {
                        biased;
                        _ = crate::wait_shutdown(&mut shutdown_rx) => break,
                        _ = tokio::time::sleep(Duration::from_secs(2)) => continue,
                    }
                }
            };

            let mut tick = tokio::time::interval(Duration::from_secs(1));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

            while !*shutdown_rx.borrow() {
                tokio::select! {
                    biased;
                    _ = crate::wait_shutdown(&mut shutdown_rx) => break,
                    _ = tick.tick() => {}
                }
                if *shutdown_rx.borrow() { break; }

                let spec = match cat.get_ha_spec_with_rev().await {
                    Ok(Some((p, _))) if p.spec.cluster_id == initial_spec.cluster_id => p.spec,
                    Ok(_) => continue,
                    Err(e) => { tracing::warn!("M2 HA controller read spec failed: {e}"); break; }
                };

                // Keep RouterDirectory's replica lists aligned with placement (permanent + temp members).
                let placements_vec = match cat.list_ha_placements().await {
                    Ok(v) => v,
                    Err(e) => { tracing::warn!("M2 HA controller list placements failed: {e}"); break; }
                };
                for pl in &placements_vec {
                    if let Some(pool) = dir.get_cell(&pl.ls_id) {
                        let urls: Vec<String> = pl.permanent_members.iter()
                            .chain(&pl.eligible_temp_members)
                            .chain(&pl.temp_members)
                            .filter_map(|nid| spec.node(nid).map(|n| derive_ls_url(&n.origin, &pl.ls_id)))
                            .collect();
                        pool.sync_replicas_marking_demoted(&urls, None);
                    }
                }

                if !spec.repair.enabled && !spec.balance.enabled {
                    if let Some(lid) = lease_id.take() {
                        let _ = cat.revoke_node_lease(lid, &controller_id).await;
                    }
                    continue;
                }

                // Leader election for `_global/ha/controller` (single active reconciler cluster-wide).
                let is_leader = if let Some(lid) = lease_id {
                    match cat.keep_alive_node_lease(lid).await {
                        Ok(()) => true,
                        Err(_) => { lease_id = None; false }
                    }
                } else {
                    match cat.grant_node_lease(10).await {
                        Ok(lid) => {
                            let rec = ManagedControllerLeader {
                                controller_id: controller_id.clone(),
                                cluster_id: spec.cluster_id.clone(),
                                elected_at_unix_ms: now_unix_ms(),
                            };
                            match cat.try_acquire_ha_controller(&rec, lid).await {
                                Ok(true) => {
                                    lease_id = Some(lid);
                                    tracing::info!(controller_id = %controller_id, cluster = %spec.cluster_id, "acquired M2 managed HA controller leadership");
                                    true
                                }
                                _ => {
                                    let _ = cat.revoke_node_lease(lid, &controller_id).await;
                                    false
                                }
                            }
                        }
                        Err(_) => false,
                    }
                };
                if !is_leader { continue; }

                if let Err(e) = reconcile_once(
                    &cat, &spec, &global_ec, &dir.client, admin_token.as_deref(),
                    &mut offline_since, &mut online_since,
                ).await {
                    tracing::warn!("M2 HA controller reconcile tick error: {e}");
                }
            }
            if let Some(lid) = lease_id.take() {
                let _ = cat.revoke_node_lease(lid, &controller_id).await;
            }
        }
    })
}

async fn reconcile_once(
    cat: &EtcdGlobalCatalog,
    spec: &ManagedClusterSpec,
    base_etcd: &EtcdConfig,
    http: &reqwest::Client,
    admin_token: Option<&str>,
    offline_since: &mut HashMap<String, u64>,
    online_since: &mut HashMap<String, u64>,
) -> simpledb_common::DbResult<()> {
    let now = now_unix_ms();
    let live_list = cat.list_ha_nodes().await?;
    let live_nodes: HashMap<String, _> = live_list.into_iter().map(|n| (n.node_id.clone(), n)).collect();
    for n in &spec.nodes {
        if live_nodes.contains_key(&n.id) {
            offline_since.remove(&n.id);
            online_since.entry(n.id.clone()).or_insert(now);
        } else {
            online_since.remove(&n.id);
            offline_since.entry(n.id.clone()).or_insert(now);
        }
    }

    // Batch-probe `/v1/datanode/health` once per live DataNode.
    let mut member_health: HashMap<(String, String), (bool, u64)> = HashMap::new();
    for (nid, reg) in &live_nodes {
        let url = format!("{}/v1/datanode/health", reg.origin.trim_end_matches('/'));
        if let Ok(resp) = http.get(&url).timeout(Duration::from_millis(600)).send().await
            && resp.status().is_success()
            && let Ok(h) = resp.json::<DnHealthMap>().await
        {
            for (ls_id, sh) in h.shards {
                member_health.insert((ls_id, nid.clone()), (true, sh.visible_lsn));
                let _ = sh.write_ready;
            }
        }
    }

    let mut placements = HashMap::new();
    let mut placement_revs = HashMap::new();
    let mut leaders = HashMap::new();
    for s in &spec.streams {
        if let Some((pl, rev)) = cat.get_ha_placement(&s.id).await? {
            placements.insert(s.id.clone(), pl);
            placement_revs.insert(s.id.clone(), rev);
        }
        let mut ls_ec = base_etcd.clone();
        ls_ec.cell_id = s.id.clone();
        ls_ec.mode = EtcdCoordMode::Full;
        if let Ok(bk) = simpledb_storage::build_lease_backend(&CoordinatorConfig::Etcd(ls_ec), None).await
            && let Ok(Some(l)) = bk.read_published_lease().await
        {
            let lsn = member_health.get(&(s.id.clone(), l.leader_id.clone())).map_or(0, |&(_, v)| v);
            leaders.insert(s.id.clone(), (l.leader_id, lsn));
        }
    }

    let active_handoffs: HashSet<String> = cat.list_ha_handoffs().await?.into_iter().map(|h| h.ls_id).collect();
    let input = ReconcileInput {
        placements: placements.clone(),
        live_nodes: live_nodes.clone(),
        node_offline_since_ms: offline_since.clone(),
        node_online_since_ms: online_since.clone(),
        leaders: leaders.clone(),
        member_health,
        active_handoffs,
        now_ms: now,
    };

    for act in plan_cluster_reconcile(spec, &input) {
        match act {
            ManagedReconcileAction::AddTempLearner { ls_id, node_id } => {
                if let (Some(mut pl), Some(&rev)) = (placements.get(&ls_id).cloned(), placement_revs.get(&ls_id)) {
                    pl.temp_members.push(node_id.clone());
                    pl.placement_version = pl.placement_version.saturating_add(1);
                    if cat.cas_update_ha_placement(&pl, rev).await? {
                        let _ = cat.put_ha_ops(&ManagedOpsState {
                            ls_id: ls_id.clone(), kind: ManagedOpKind::RepairAddLearner,
                            target_node_id: node_id.clone(), source_node_id: None,
                            started_at_unix_ms: now, note: "added temporary learner after offline grace".into(),
                        }).await;
                        tracing::info!(ls_id = %ls_id, node_id = %node_id, "M2.1 added temporary learner");
                    }
                }
            }
            ManagedReconcileAction::PromoteTempEligible { ls_id, node_id } => {
                if let (Some(mut pl), Some(&rev)) = (placements.get(&ls_id).cloned(), placement_revs.get(&ls_id)) {
                    pl.temp_members.retain(|m| m != &node_id);
                    if !pl.eligible_temp_members.iter().any(|m| m == &node_id) {
                        pl.eligible_temp_members.push(node_id.clone());
                    }
                    pl.placement_version = pl.placement_version.saturating_add(1);
                    if cat.cas_update_ha_placement(&pl, rev).await? {
                        let _ = cat.put_ha_ops(&ManagedOpsState {
                            ls_id: ls_id.clone(), kind: ManagedOpKind::RepairPromoteEligible,
                            target_node_id: node_id.clone(), source_node_id: None,
                            started_at_unix_ms: now, note: "learner caught up and promoted to eligible standby".into(),
                        }).await;
                        tracing::info!(ls_id = %ls_id, node_id = %node_id, "M2.1 promoted temp learner to eligible standby");
                    }
                }
            }
            ManagedReconcileAction::RemoveTempMember { ls_id, node_id } => {
                if let (Some(mut pl), Some(&rev)) = (placements.get(&ls_id).cloned(), placement_revs.get(&ls_id)) {
                    pl.temp_members.retain(|m| m != &node_id);
                    pl.eligible_temp_members.retain(|m| m != &node_id);
                    pl.placement_version = pl.placement_version.saturating_add(1);
                    if cat.cas_update_ha_placement(&pl, rev).await? {
                        let _ = cat.delete_ha_ops(&ls_id).await;
                        tracing::info!(ls_id = %ls_id, node_id = %node_id, "M2.1 retired temporary member after permanent redundancy restored");
                    }
                }
            }
            ManagedReconcileAction::StartHandoff { ls_id, from_node_id, to_node_id, reason } => {
                let Some(from_node) = spec.node(&from_node_id) else { continue };
                let Some(to_node) = spec.node(&to_node_id) else { continue };
                let Some((mut pl, rev)) = placements.get(&ls_id).cloned().zip(placement_revs.get(&ls_id).copied()) else { continue };
                let min_lsn = leaders.get(&ls_id).map_or(0, |&(_, lsn)| lsn);
                let handoff = ManagedHandoffLease {
                    ls_id: ls_id.clone(), from_node_id: from_node_id.clone(), to_node_id: to_node_id.clone(),
                    min_lsn, placement_version: pl.placement_version, created_at_unix_ms: now,
                };
                if cat.create_ha_handoff(&handoff, 10).await?.is_none() { continue; }
                let _ = cat.put_ha_ops(&ManagedOpsState {
                    ls_id: ls_id.clone(), kind: reason, target_node_id: to_node_id.clone(),
                    source_node_id: Some(from_node_id.clone()), started_at_unix_ms: now,
                    note: format!("controlled handoff {from_node_id} -> {to_node_id}"),
                }).await;
                let url = format!("{}/v1/datanode/shards/{ls_id}/handoff", from_node.origin.trim_end_matches('/'));
                let mut req = http.post(&url).timeout(Duration::from_secs(5)).json(&serde_json::json!({
                    "target_node_id": to_node_id,
                    "target_url": derive_ls_url(&to_node.origin, &ls_id),
                    "max_wait_ms": 2000,
                }));
                if let Some(tok) = admin_token { req = req.bearer_auth(tok); }
                match req.send().await {
                    Ok(r) if r.status().is_success() => {
                        pl.last_migration_unix_ms = now_unix_ms();
                        pl.placement_version = pl.placement_version.saturating_add(1);
                        let _ = cat.cas_update_ha_placement(&pl, rev).await;
                        tracing::info!(ls_id = %ls_id, from = %from_node_id, to = %to_node_id, "M2.2 controlled handoff succeeded");
                    }
                    Ok(r) => tracing::warn!(ls_id = %ls_id, status = %r.status(), "M2.2 controlled handoff rejected/aborted"),
                    Err(e) => tracing::warn!(ls_id = %ls_id, error = %e, "M2.2 controlled handoff RPC error"),
                }
                let _ = cat.delete_ha_handoff(&ls_id).await;
                let _ = cat.delete_ha_ops(&ls_id).await;
            }
        }
    }
    Ok(())
}
