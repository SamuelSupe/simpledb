//! A successful managed handoff includes re-arming the old primary and
//! observing the target's published term on every live Router.
use super::*;
use simpledb_catalog::EtcdGlobalCatalog;
use simpledb_catalog::global_catalog::ManagedSnapshot;
use simpledb_common::cluster::{ManagedHandoffLease, ManagedOpKind, ShardHealth};
use simpledb_common::now_unix_ms;

struct Transfer {
    catalog: Arc<EtcdGlobalCatalog>,
    snapshot: ManagedSnapshot,
    op: ManagedHandoffLease,
}

impl Transfer {
    async fn prepare(
        host: &LogStreamHost,
        body: &HandoffLsBody,
        ec: &EtcdConfig,
    ) -> DbResult<Self> {
        let session = ec.managed.as_ref().ok_or(DbError::WriterFenced)?;
        let catalog = EtcdGlobalCatalog::connect(ec).await?;
        let snapshot = catalog.managed_snapshot().await?;
        let ls = &host.ls_id;
        let leader = snapshot.leaders.get(ls).ok_or(DbError::WriterFenced)?;
        let pl = &snapshot.placements[ls];
        if leader.leader_id != session.node_id
            || body.source_term.is_some_and(|t| t != leader.term)
            || !host
                .shard_health()
                .writable(leader.term, leader.writer_epoch)
            || !snapshot
                .valid_registration(&session.node_id)
                .is_some_and(|n| n.boot_id == session.boot_id)
        {
            return Err(DbError::WriterFenced);
        }
        let target = snapshot
            .valid_registration(&body.target_node_id)
            .ok_or_else(|| sem_err("target has no live registration"))?;
        if !pl.is_eligible_member(&target.node_id)
            || target.node_id == session.node_id
            || body.target_url.trim_end_matches('/') != derive_ls_url(&target.origin, ls)
            || body
                .placement_version
                .is_some_and(|v| v != pl.placement_version)
        {
            return Err(sem_err(
                "handoff requires a different eligible member at its configured LS URL",
            ));
        }
        if !snapshot.handoffs.is_empty() || snapshot.routers.is_empty() {
            return Err(DbError::ServerBusy(
                "active migration or no live Router".into(),
            ));
        }
        let op = ManagedHandoffLease {
            operation_id: uuid::Uuid::new_v4().to_string(),
            source_term: leader.term,
            target_boot_id: target.boot_id.clone(),
            ls_id: ls.clone(),
            from_node_id: session.node_id.clone(),
            to_node_id: target.node_id.clone(),
            min_lsn: 0,
            min_wal_seq: 0,
            placement_version: pl.placement_version,
            created_at_unix_ms: now_unix_ms(),
        };
        Ok(Self {
            catalog,
            snapshot,
            op,
        })
    }

    async fn wait_for_target(
        &self,
        client: &reqwest::Client,
        boundary: &ShardHealth,
        timeout: Duration,
    ) -> DbResult<()> {
        let reg = &self.snapshot.nodes[&self.op.to_node_id];
        let mut reason = "no health response".to_owned();
        tokio::time::timeout(timeout, async {
            loop {
                reason = match probe_managed_node(client, reg).await {
                    None => "no verified session".to_owned(),
                    Some(h) if !h.capacity_available => {
                        format!("capacity blocked by {:?}", h.admission_blockers)
                    }
                    Some(h) => match h.shards.get(&self.op.ls_id) {
                        Some(s) if s.election_running && s.covers(boundary) => return,
                        Some(s) => format!(
                            "role={} visible_lsn={} wal_seq={} epoch={}",
                            s.role, s.visible_lsn, s.wal_seq, s.writer_epoch
                        ),
                        None => "stream not mounted".to_owned(),
                    },
                };
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
        })
        .await
        .map_err(|_| {
            DbError::ServerBusy(format!(
                "handoff target unavailable: {reason}, need lsn={} wal_seq={}",
                boundary.durable_lsn, boundary.wal_seq
            ))
        })
    }

    async fn await_convergence(
        &self,
        client: &reqwest::Client,
        host: &LogStreamHost,
    ) -> DbResult<u64> {
        let h = &self.op;
        let ls = &h.ls_id;
        let result = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                tokio::time::sleep(Duration::from_millis(50)).await;
                let Ok(snap) = self.catalog.managed_snapshot().await else {
                    continue;
                };
                if snap.handoffs.get(ls) != Some(h) {
                    break;
                }
                let Some(l) = snap.leaders.get(ls) else {
                    continue;
                };
                if l.term <= h.source_term
                    || l.leader_id != h.to_node_id
                    || !snap.routes_match(ls, l)
                {
                    continue;
                }
                let Some(reg) = snap.valid_registration(&l.leader_id) else {
                    continue;
                };
                if reg.boot_id != h.target_boot_id {
                    break;
                }
                let Some(node) = probe_managed_node(client, reg).await else {
                    continue;
                };
                let Some(leader) = node.shards.get(ls) else {
                    continue;
                };
                let source = host.shard_health();
                if leader.writable(l.term, l.writer_epoch)
                    && leader.durable_lsn >= h.min_lsn
                    && leader.wal_seq >= h.min_wal_seq
                    && source.election_running
                    && source.covers(leader)
                    && snap
                        .valid_registration(&h.from_node_id)
                        .is_some_and(|n| self.snapshot.nodes[&h.from_node_id].boot_id == n.boot_id)
                    && matches!(self.catalog.finish_handoff(&snap, h).await, Ok(true))
                {
                    return Some(l.term);
                }
            }
            None
        })
        .await;
        result.ok().flatten().ok_or_else(|| DbError::ServerBusy(format!(
            "handoff {} released source term {}; target/standby/Router convergence unconfirmed, check cluster status",
            h.operation_id,h.source_term)))
    }
}

impl LogStreamHost {
    /// Compatibility entry point for non-managed DataNodes.
    pub async fn controlled_handoff(&self, target_url: &str, max_wait_ms: u64) -> DbResult<u64> {
        let body = HandoffLsBody {
            target_node_id: String::new(),
            target_url: target_url.to_owned(),
            max_wait_ms,
            source_term: None,
            controller_lease: None,
            placement_version: None,
            reason: None,
        };
        Ok(self.handoff(&body).await?["final_lsn"]
            .as_u64()
            .unwrap_or_default())
    }

    pub(super) async fn handoff(&self, body: &HandoffLsBody) -> DbResult<serde_json::Value> {
        let _lifecycle = self.state.ha_lifecycle_lock.lock().await;
        let cur = self.state.current_runtime();
        let primary = cur.primary_storage.as_ref().ok_or(DbError::WriterFenced)?;
        if self.state.is_primary_fenced(&cur) {
            return Err(DbError::WriterFenced);
        }
        let client = build_http_client(self.state.client_tls.as_ref(), 4, 2)?;
        let mut transfer = match &self.state.storage_cfg.coordinator {
            CoordinatorConfig::Etcd(ec) if ec.managed.is_some() => {
                Some(Transfer::prepare(self, body, ec).await?)
            }
            _ => None,
        };
        let timeout = Duration::from_millis(body.max_wait_ms.clamp(200, 15_000));
        let preflight = Instant::now();
        if let Some(t) = &transfer {
            // Do not pause a healthy primary for an unreachable, overloaded or
            // lagging target. Recheck the final boundary after draining writers.
            t.wait_for_target(&client, &self.shard_health(), timeout)
                .await?;
            if self.state.is_primary_fenced(&cur) || *self.state.shutdown_rx.borrow() {
                return Err(DbError::WriterFenced);
            }
        }
        let remaining = timeout.saturating_sub(preflight.elapsed());
        let gate = primary.pause_commits().await;
        let paused = Instant::now();
        tokio::time::timeout(Duration::from_secs(3), primary.drain_commit_queue())
            .await
            .map_err(|_| DbError::ServerBusy("handoff drain timed out".into()))??;
        let boundary = self.shard_health();
        let final_lsn = boundary.durable_lsn;
        let target_url = body.target_url.trim_end_matches('/');
        if let Some(t) = &transfer {
            t.wait_for_target(&client, &boundary, remaining).await?;
        } else {
            tokio::time::timeout(timeout, async {
                loop {
                    if let Ok(reply) = client
                        .get(format!("{target_url}/v1/health"))
                        .timeout(Duration::from_millis(400))
                        .send()
                        .await
                        && reply.status().is_success()
                        && reply
                            .json::<serde_json::Value>()
                            .await
                            .ok()
                            .and_then(|j| j["visible_lsn"].as_u64())
                            .is_some_and(|v| v >= final_lsn)
                    {
                        return;
                    }
                    tokio::time::sleep(Duration::from_millis(30)).await;
                }
            })
            .await
            .map_err(|_| {
                DbError::ServerBusy(format!(
                    "handoff target unavailable or behind final_lsn={final_lsn}"
                ))
            })?;
        }

        // Prepare the replacement runtime before the irreversible lease release.
        // Failures above or here only drop the gate, leaving a valid source open.
        let mut hooks = self.state.runtime_hooks.clone();
        hooks.shared_cache = Some(primary.tiered_cache());
        let mut cfg = self.state.storage_cfg.clone();
        cfg.local_append_wal = false;
        let replica = ReplicaStorage::open_with_hooks(cfg, hooks).await?;
        let next = build_node_runtime_with_resources(
            self.ls_id.clone(),
            NodeRole::Replica,
            replica.clone(),
            None,
            Some(replica.clone()),
            &self.state.storage_cfg,
            self.state.txn_cfg.clone(),
            Some(self.mem_arbiter.clone()),
            self.state.shared_sql_plans.clone(),
        )
        .await?;
        if self.state.is_primary_fenced(&cur) || *self.state.shutdown_rx.borrow() {
            return Err(DbError::WriterFenced);
        }
        let reservation = if let Some(t) = &mut transfer {
            t.op.min_lsn = final_lsn;
            t.op.min_wal_seq = boundary.wal_seq;
            let kind = body.reason.unwrap_or(ManagedOpKind::ManualHandoff);
            Some(
                t.catalog
                    .begin_handoff(&t.snapshot, &t.op, body.controller_lease, kind)
                    .await?,
            )
        } else {
            None
        };
        self.state.ha_demoted.store(true, Ordering::Release);
        self.state.dump_sessions.close_all_sessions(&cur).await;
        cur.control.shutdown();
        self.lease_shutdown_tx.send_replace(true);
        primary.retire_primary();
        self.stop_lease_loop().await;
        self.state.swap_runtime(next);
        self.state.ha_demoted.store(false, Ordering::Release);
        if !*self.state.shutdown_rx.borrow() {
            self.lease_shutdown_tx.send_replace(false);
            if let Some(ha) = self
                .ha
                .clone()
                .filter(|ha| ha.enabled && (ha.auto_promote || transfer.is_some()))
            {
                let adv = ha.advertise_url.clone().unwrap_or_default();
                crate::ha::resume_standby(&self.state, ha, adv, replica);
            } else {
                self.bg_handles
                    .lock()
                    .await
                    .push(spawn_hybrid_follower_with_tls(
                        target_url.to_owned(),
                        replica,
                        client.clone(),
                        self.state.client_tls.clone(),
                        self.state.auth_cfg.admin_token.clone(),
                        self.state.shutdown_rx.clone(),
                    ));
            }
        }
        drop(gate);
        drop(_lifecycle);
        let mut result = json!({"ls_id":self.ls_id,"handed_off_to":body.target_node_id,
            "target_url":target_url,"final_lsn":final_lsn,"final_wal_seq":boundary.wal_seq,"demoted":true});
        if let (Some(t), Some(lid)) = (transfer, reservation) {
            let term = t.await_convergence(&client, self).await;
            // Only revoke the reservation owned by this RPC, including on
            // timeout. A failed target must not block normal elections.
            t.catalog.release_ha_lease(lid).await;
            result["new_term"] = json!(term?);
            result["source_term"] = json!(t.op.source_term);
            result["operation_id"] = json!(t.op.operation_id);
            result["convergence_ms"] = json!(paused.elapsed().as_millis());
        }
        Ok(result)
    }
}
