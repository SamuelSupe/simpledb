//! Every mutating distributed DDL has one durable job.
use crate::control::Access;
use crate::{DistributedRuntime, busy_err, conflict_err, cor_err, spawn_poller, unsup_err};
use simpledb_catalog::ddl::{DdlAction, DdlEntry, DdlJob};
use simpledb_catalog::f1_ddl::{SchemaState, TableDdlJob, TableDdlKind};
use simpledb_catalog::{EtcdGlobalCatalog, GlobalCatalogStore, GlobalTableMeta};
use simpledb_common::{DbError, DbResult, now_unix_ms};
use simpledb_server::dist_control::{Control, F1_TABLE_DDL_TAG};
use simpledb_server::internal_dist::wire::{DistRpcReq, DistRpcResp};
use std::sync::{Arc, Weak};
use std::time::Duration;
fns! {
    fn mk_entry(m: &GlobalTableMeta, before: u32, drop_t: bool) -> DdlEntry {
        DdlEntry { tenant: m.tenant_slug.clone(), db: m.db_name.clone(), name: m.schema.name.clone(), table_id: m.schema.table_id, before, after: if drop_t { 0 } else { m.physical_id() } }
    }
    fn mk_job(id: u64, version: u64, cells: Vec<String>, entries: Vec<DdlEntry>) -> DdlJob { DdlJob { id, version, cells, entries } }
}

impl DistributedRuntime {
    fns! {
        pub(crate) fn spawn_recovery(rt: Weak<Self>, stop: tokio::sync::watch::Receiver<bool>) -> tokio::task::JoinHandle<()> {
            spawn_poller(stop, Duration::from_secs(2), true, move || {
                let w = rt.clone(); async move {
                    let Some(rt) = w.upgrade() else { return };
                    if let Ok(Some(_)) = rt.pending_ddl().await && let Err(e) = rt.recover_ddl().await && !matches!(e, DbError::WriteConflict(_)) {
                        tracing::warn!("retrying distributed DDL recovery: {e}");
                    }
                    rt.recover_stale_f1_jobs().await;
                }
            })
        }
    }
    afns! {
        pub(crate) async fn acquire(&self, snapshot: Option<u64>, exclusive: bool) -> DbResult<Access> {
            for _ in 0..3 {
                let access = self.tso.bootstrap.enter_inner(snapshot, exclusive, true).await?; ret_if!(!access.pending, Ok(access));
                access.release().await; self.recover_ddl().await?;
            }
            Err(busy_err("DDL recovery in progress"))
        }
        async fn pending_ddl(&self) -> DbResult<Option<DdlJob>> {
            match self.tso.bootstrap.call(Control::PendingDdl).await? { DistRpcResp::PendingDdl(job) => Ok(job), _ => Err(cor_err("expected DDL journal")) }
        }
        async fn transition(&self, g: &Access, job: &DdlJob, act: DdlAction) -> DbResult<()> {
            self.tso.bootstrap.number(Control::Ddl(g.key().into(), job.clone(), act)).await?; Ok(())
        }
        pub(crate) async fn open_copy(&self, g: &Access, job: &DdlJob) -> DbResult<()> {
            self.transition(g, job, DdlAction::OpenCopy).await?; tracing::info!(ddl_id = job.id, "distributed DDL copying"); Ok(())
        }
        pub(crate) async fn close_copy(&self, g: &Access, job: &DdlJob) -> DbResult<()> {
            self.transition(g, job, DdlAction::CloseCopy).await?;
            // Stop admission first. Publish also checks for readers atomically.
            while self.tso.bootstrap.number(Control::CopyDrained).await? == 0 { tokio::time::sleep(Duration::from_millis(20)).await; }
            Ok(())
        }
        pub(crate) async fn publish_ddl(&self, g: &Access, job: &DdlJob, tables: Vec<GlobalTableMeta>) -> DbResult<u64> {
            let ts = self.tso.allocate().await?.as_u64(); self.transition(g, job, DdlAction::Publish(tables, ts)).await?;
            tracing::info!(ddl_id = job.id, version = job.version + 1, "distributed DDL committed"); self.reconcile_ddl(g, job, true).await?;
            Ok(job.version + 1)
        }
        async fn recover_ddl(&self) -> DbResult<()> {
            with_guard!(g = self.tso.bootstrap.enter(None, true).await?; Duration::from_secs(90) => {
                if let Some(job) = self.pending_ddl().await? {
                    self.transition(&g, &job, DdlAction::Renew).await?; g.renew_job(&job);
                    let pubd = job.published(g.version)?; tracing::info!(ddl_id = job.id, published = pubd, "recovering distributed DDL");
                    self.reconcile_ddl(&g, &job, pubd).await?;
                }
                Ok(())
            }).map_err(|_| DbError::LockWaitTimeout)?
        }
        pub(crate) async fn reconcile_ddl(&self, g: &Access, job: &DdlJob, published: bool) -> DbResult<()> {
            let ver = self.catalog.refresh().await?; bail_if!(job.published(ver)? != published, conflict_err("DDL version changed"));
            let mut entries = Vec::with_capacity(job.entries.len()); for e in &job.entries {
                let cur = self.catalog.get_cached(&e.tenant, &e.db, &e.name); let exp = if published { e.after } else { e.before };
                let bad = cur.as_ref().map_or(0, |m| m.physical_id()) != exp || cur.as_ref().is_some_and(|m| m.schema.table_id != e.table_id);
                bail_if!(bad, cor_err("DDL journal and catalog disagree")); entries.push((e.clone(), cur.map(|m| m.schema.clone())));
            }
            if job.cells.iter().any(|c| self.cell_pool(c).is_err()) && self.directory.has_topology_store()
            { let _ = self.directory.sync_topology_from_store().await; }
            for c in &job.cells { self.cell_pool(c).map_err(|_| busy_err(format!("DDL cell '{c}' missing from router topology")))?; }
            self.broadcast_rpc(&job.cells, &DistRpcReq::ApplyDdl(job.id, entries, published)).await?;
            self.transition(g, job, DdlAction::Finish).await?; tracing::info!(ddl_id = job.id, published, "distributed DDL reconciled"); Ok(())
        }
        async fn prepare_ddl_inner(&self, guard: &Access, changes: Vec<(&GlobalTableMeta, bool)>) -> DbResult<DdlJob> {
            let (cells, mut entries) = (self.cell_ids(), Vec::new());
            let mut by_tenant: std::collections::BTreeMap<String, (String, Vec<(String, String)>)> = std::collections::BTreeMap::new();
            for (m, drop_t) in changes {
                let old = self.catalog.get_cached(&m.tenant_slug, &m.db_name, &m.schema.name);
                bail_if!(old.as_ref().is_some_and(|o| o.schema.table_id != m.schema.table_id) || (drop_t && old.is_none()), conflict_err("DDL target changed"));
                let (_, tcreates) = by_tenant.entry(m.tenant_slug.to_ascii_lowercase()).or_insert_with(|| (m.tenant_slug.clone(), Vec::new()));
                when!(old.is_none() => tcreates.push((m.db_name.clone(), m.schema.name.clone())));
                entries.push(mk_entry(m, old.map_or(0, |v| v.physical_id()), drop_t));
            }
            bail_if!(entries.is_empty() || cells.is_empty(), unsup_err("expected DDL targets and a non-empty placement"));
            for cid in &cells { bail_if!(!self.is_cell_healthy(cid), busy_err(format!("cell '{cid}' is unhealthy"))); }
            for (_, (tenant_slug, tcreates)) in by_tenant {
                let probe = DistRpcReq::RestoreCheck(tenant_slug, tcreates);
                futures::future::try_join_all(cells.iter().map(|c| self.rpc_cell_timeout(c, &probe, Duration::from_secs(3)))).await?;
            }
            let job = mk_job(self.tso.allocate().await?.as_u64(), guard.version, cells, entries);
            self.transition(guard, &job, DdlAction::Prepare).await?; guard.renew_job(&job);
            tracing::info!(ddl_id = job.id, "distributed DDL prepared"); Ok(job)
        }
        async fn recover_stale_f1_jobs(&self) {
            let Some(etcd) = self.tso.bootstrap.etcd.clone() else { return; };
            let Ok(jobs) = etcd.list_table_ddl_jobs().await else { return; };
            let now = now_unix_ms();
            for job in jobs {
                if now.saturating_sub(job.updated_at_ms) < 65_000 { continue; }
                // Phase F2: Read live etcd table metadata directly (never rely on potentially stale
                // local cache) so recovery never rolls back a table that already reached `Public`.
                let Ok(cur) = etcd.get_table(&job.tenant_slug, &job.db_name, &job.table_name).await else { continue; };
                let sealed_id = job.job_id | F1_TABLE_DDL_TAG;
                let phys_id = job.eff_physical_id();
                let ok = match job.action {
                    TableDdlKind::CreateTable => {
                        if cur.as_ref().is_some_and(|m| m.schema.table_id == job.table_id && m.state == SchemaState::Public) {
                            true
                        } else {
                            let entry = DdlEntry {
                                tenant: job.tenant_slug.clone(),
                                db: job.db_name.clone(),
                                name: job.table_name.clone(),
                                table_id: job.table_id,
                                before: 0,
                                after: phys_id,
                            };
                            let req = DistRpcReq::ApplyDdl(sealed_id, vec![(entry, None)], false);
                            self.broadcast_rpc(&job.target_cells, &req).await.is_ok()
                        }
                    }
                    TableDdlKind::DropTable => {
                        if let Some(m) = cur.filter(|m| m.schema.table_id == job.table_id) {
                            etcd.restore_table_state_public(&job, &m).await.is_ok()
                        } else {
                            let entry = DdlEntry {
                                tenant: job.tenant_slug.clone(),
                                db: job.db_name.clone(),
                                name: job.table_name.clone(),
                                table_id: job.table_id,
                                before: phys_id,
                                after: 0,
                            };
                            let req = DistRpcReq::ApplyDdl(sealed_id, vec![(entry, None)], true);
                            self.broadcast_rpc(&job.target_cells, &req).await.is_ok()
                        }
                    }
                    _ => true,
                };
                if ok {
                    let _ = etcd.complete_table_ddl_job(&job).await;
                    let _ = self.catalog.refresh().await;
                }
            }
        }
        /// Phase C2: Google F1 table-level online `CREATE TABLE` when etcd is enabled.
        /// Locks only `(tenant, db, table)` under `ddl/jobs/` and touches only the table's target
        /// placement Cells (+ tenant default Cell for `RestoreCheck`), allowing unrelated tables
        /// to stay on `lease_fast` and avoiding stalls from unhealthy unrelated Cells.
        pub(crate) async fn exec_f1_create_table(&self, etcd: &Arc<EtcdGlobalCatalog>, meta: GlobalTableMeta) -> DbResult<u64> {
            let mut target_cells = meta
                .schema
                .partition
                .as_ref()
                .map(|p| p.distinct_cell_ids())
                .unwrap_or_default();
            let tenant_home = self.directory.resolve_cell(&meta.tenant_slug).cell_id.clone();
            if !target_cells.contains(&tenant_home) {
                target_cells.push(tenant_home);
            }
            target_cells.sort();
            target_cells.dedup();
            bail_if!(target_cells.is_empty(), unsup_err("expected non-empty F1 DDL target placement"));
            for cid in &target_cells {
                bail_if!(!self.is_cell_healthy(cid), busy_err(format!("cell '{cid}' is unhealthy")));
            }
            let probe = DistRpcReq::RestoreCheck(meta.tenant_slug.clone(), vec![(meta.db_name.clone(), meta.schema.name.clone())]);
            futures::future::try_join_all(
                target_cells.iter().map(|c| self.rpc_cell_timeout(c, &probe, Duration::from_secs(3))),
            )
            .await?;

            let job_id = self.tso.allocate().await?.as_u64();
            let cur_ver = self.catalog.refresh().await?;
            if self.catalog.get_cached(&meta.tenant_slug, &meta.db_name, &meta.schema.name).is_some() {
                return Err(DbError::TableExists(meta.schema.name));
            }
            let mut job = TableDdlJob {
                job_id,
                tenant_slug: meta.tenant_slug.clone(),
                db_name: meta.db_name.clone(),
                table_name: meta.schema.name.clone(),
                table_id: meta.schema.table_id,
                physical_id: meta.physical_id(),
                action: TableDdlKind::CreateTable,
                state: SchemaState::Absent,
                schema_version: cur_ver,
                target_cells: target_cells.clone(),
                owner_node: self.schema_lease.node_id().to_owned(),
                updated_at_ms: now_unix_ms(),
            };
            etcd.acquire_table_ddl_job(&job).await?;
            let lease_ttl = self.schema_lease.lease_ttl();
            let sealed_id = job.job_id | F1_TABLE_DDL_TAG;
            let mut converged = true;
            let res: DbResult<u64> = async {
                for step in [SchemaState::DeleteOnly, SchemaState::WriteOnly, SchemaState::WriteReorganization] {
                    let v = etcd.advance_table_ddl_state(&mut job, step, None).await?;
                    let _ = self.catalog.refresh().await;
                    self.schema_lease.record_sync(v);
                    etcd.wait_schema_synced(v, lease_ttl).await?;
                }
                let entry = mk_entry(&meta, 0, false);
                let apply_req = DistRpcReq::ApplyDdl(sealed_id, vec![(entry.clone(), Some(meta.schema.clone()))], true);
                if let Err(e) = self.broadcast_rpc(&target_cells, &apply_req).await {
                    let rollback_req = DistRpcReq::ApplyDdl(sealed_id, vec![(entry, None)], false);
                    converged = self.broadcast_rpc(&target_cells, &rollback_req).await.is_ok();
                    return Err(e);
                }
                let history_ts = self.tso.allocate().await?.as_u64();
                let final_v = match etcd
                    .advance_table_ddl_state_with_history(&mut job, SchemaState::Public, Some(meta.clone()), Some(history_ts))
                    .await
                {
                    Ok(v) => v,
                    Err(e) => {
                        // Phase F2: Re-check live etcd state on ambiguous error BEFORE rolling back
                        // so we never drop a live `Public` table on all Cells.
                        match etcd.get_table(&meta.tenant_slug, &meta.db_name, &meta.schema.name).await {
                            Ok(Some(live)) if live.schema.table_id == meta.schema.table_id && live.state == SchemaState::Public => {
                                live.schema_version
                            }
                            Ok(_) => {
                                let rollback_req = DistRpcReq::ApplyDdl(sealed_id, vec![(entry, None)], false);
                                converged = self.broadcast_rpc(&target_cells, &rollback_req).await.is_ok();
                                return Err(e);
                            }
                            Err(_) => {
                                converged = false;
                                return Err(e);
                            }
                        }
                    }
                };
                let _ = self.catalog.refresh().await;
                self.schema_lease.record_sync(final_v);
                etcd.wait_schema_synced(final_v, lease_ttl).await?;
                Ok(final_v)
            }
            .await;
            if res.is_ok() || converged {
                let _ = etcd.complete_table_ddl_job(&job).await;
            }
            let _ = self.catalog.refresh().await;
            res
        }
        /// Phase C2: Google F1 table-level online `DROP TABLE` (single partitioned table without
        /// global indexes) when etcd is enabled. Touches only the table's placement Cells (+ home).
        pub(crate) async fn exec_f1_drop_table(&self, etcd: &Arc<EtcdGlobalCatalog>, meta: GlobalTableMeta) -> DbResult<u64> {
            let mut target_cells = meta
                .schema
                .partition
                .as_ref()
                .map(|p| p.distinct_cell_ids())
                .unwrap_or_default();
            let tenant_home = self.directory.resolve_cell(&meta.tenant_slug).cell_id.clone();
            if !target_cells.contains(&tenant_home) {
                target_cells.push(tenant_home);
            }
            target_cells.sort();
            target_cells.dedup();
            bail_if!(target_cells.is_empty(), unsup_err("expected non-empty F1 DROP placement"));
            for cid in &target_cells {
                bail_if!(!self.is_cell_healthy(cid), busy_err(format!("cell '{cid}' is unhealthy")));
            }
            let job_id = self.tso.allocate().await?.as_u64();
            let cur_ver = self.catalog.refresh().await?;
            let Some(cur) = self.catalog.get_cached(&meta.tenant_slug, &meta.db_name, &meta.schema.name) else {
                return Err(DbError::TableNotFound(meta.schema.name));
            };
            bail_if!(cur.schema.table_id != meta.schema.table_id, conflict_err("DDL target changed"));
            let mut job = TableDdlJob {
                job_id,
                tenant_slug: meta.tenant_slug.clone(),
                db_name: meta.db_name.clone(),
                table_name: meta.schema.name.clone(),
                table_id: meta.schema.table_id,
                physical_id: meta.physical_id(),
                action: TableDdlKind::DropTable,
                state: SchemaState::Public,
                schema_version: cur_ver,
                target_cells: target_cells.clone(),
                owner_node: self.schema_lease.node_id().to_owned(),
                updated_at_ms: now_unix_ms(),
            };
            etcd.acquire_table_ddl_job(&job).await?;
            let lease_ttl = self.schema_lease.lease_ttl();
            let sealed_id = job.job_id | F1_TABLE_DDL_TAG;
            let res: DbResult<u64> = async {
                for step in [SchemaState::WriteOnly, SchemaState::DeleteOnly] {
                    let v = etcd.advance_table_ddl_state(&mut job, step, Some((*cur).clone())).await?;
                    let _ = self.catalog.refresh().await;
                    self.schema_lease.record_sync(v);
                    etcd.wait_schema_synced(v, lease_ttl).await?;
                }
                self.drain_prewrites_scoped(std::slice::from_ref(&cur), &target_cells).await?;
                let history_ts = self.tso.allocate().await?.as_u64();
                let final_v = etcd
                    .advance_table_ddl_state_with_history(&mut job, SchemaState::Absent, Some(meta.clone()), Some(history_ts))
                    .await?;
                let _ = self.catalog.refresh().await;
                self.schema_lease.record_sync(final_v);
                etcd.wait_schema_synced(final_v, lease_ttl).await?;
                let entry = mk_entry(&meta, meta.physical_id(), true);
                self.broadcast_rpc(&target_cells, &DistRpcReq::ApplyDdl(sealed_id, vec![(entry, None)], true)).await?;
                Ok(final_v)
            }
            .await;
            // Phase F2: Only delete the recovery job if DROP converged on all Cells OR cleanly
            // restored `Public` state before `Absent`. Otherwise keep the job for `recover_stale_f1_jobs`.
            let can_complete = if res.is_ok() {
                true
            } else if job.state != SchemaState::Absent {
                etcd.restore_table_state_public(&job, &cur).await.is_ok()
            } else {
                false
            };
            if can_complete {
                let _ = etcd.complete_table_ddl_job(&job).await;
            }
            let _ = self.catalog.refresh().await;
            res
        }
    }
    pub(crate) async fn prepare_ddl<'a>(&self, guard: &Access, changes: impl IntoIterator<Item = (&'a GlobalTableMeta, bool)>) -> DbResult<DdlJob> { self.prepare_ddl_inner(guard, changes.into_iter().collect()).await }
}
