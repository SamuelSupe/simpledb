//! Every mutating distributed DDL has one durable job.
use crate::control::Access;
use crate::{DistributedRuntime, busy_err, conflict_err, cor_err, spawn_poller, unsup_err};
use simpledb_catalog::GlobalTableMeta;
use simpledb_catalog::ddl::{DdlAction, DdlEntry, DdlJob};
use simpledb_common::{DbError, DbResult};
use simpledb_server::dist_control::Control;
use simpledb_server::internal_dist::wire::{DistRpcReq, DistRpcResp};
use std::sync::Weak;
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
                let w = rt.clone();
                async move {
                    let Some(rt) = w.upgrade() else { return };
                    if let Ok(Some(_)) = rt.pending_ddl().await && let Err(e) = rt.recover_ddl().await && !matches!(e, DbError::WriteConflict(_)) {
                        tracing::warn!("retrying distributed DDL recovery: {e}");
                    }
                }
            })
        }
    }
    afns! {
        pub(crate) async fn acquire(&self, snapshot: Option<u64>, exclusive: bool) -> DbResult<Access> {
            for _ in 0..3 {
                let access = self.tso.bootstrap.enter_inner(snapshot, exclusive, true).await?;
                ret_if!(!access.pending, Ok(access));
                access.release().await;
                self.recover_ddl().await?;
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
            self.transition(g, job, DdlAction::OpenCopy).await?;
            tracing::info!(ddl_id = job.id, "distributed DDL copying");
            Ok(())
        }
        pub(crate) async fn close_copy(&self, g: &Access, job: &DdlJob) -> DbResult<()> {
            self.transition(g, job, DdlAction::CloseCopy).await?;
            // Stop admission first. Publish also checks for readers atomically.
            while self.tso.bootstrap.number(Control::CopyDrained).await? == 0 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Ok(())
        }
        pub(crate) async fn publish_ddl(&self, g: &Access, job: &DdlJob, tables: Vec<GlobalTableMeta>) -> DbResult<u64> {
            let ts = self.tso.allocate().await?.as_u64();
            self.transition(g, job, DdlAction::Publish(tables, ts)).await?;
            tracing::info!(ddl_id = job.id, version = job.version + 1, "distributed DDL committed");
            self.reconcile_ddl(g, job, true).await?;
            Ok(job.version + 1)
        }
        async fn recover_ddl(&self) -> DbResult<()> {
            with_guard!(g = self.tso.bootstrap.enter(None, true).await?; Duration::from_secs(90) => {
                if let Some(job) = self.pending_ddl().await? {
                    self.transition(&g, &job, DdlAction::Renew).await?;
                    g.renew_job(&job);
                    let pubd = job.published(g.version)?;
                    tracing::info!(ddl_id = job.id, published = pubd, "recovering distributed DDL");
                    self.reconcile_ddl(&g, &job, pubd).await?;
                }
                Ok(())
            }).map_err(|_| DbError::LockWaitTimeout)?
        }
        pub(crate) async fn reconcile_ddl(&self, g: &Access, job: &DdlJob, published: bool) -> DbResult<()> {
            let ver = self.catalog.refresh().await?;
            bail_if!(job.published(ver)? != published, conflict_err("DDL version changed"));
            let mut entries = Vec::with_capacity(job.entries.len());
            for e in &job.entries {
                let cur = self.catalog.get_cached(&e.tenant, &e.db, &e.name);
                let exp = if published { e.after } else { e.before };
                let bad = cur.as_ref().map_or(0, |m| m.physical_id()) != exp || cur.as_ref().is_some_and(|m| m.schema.table_id != e.table_id);
                bail_if!(bad, cor_err("DDL journal and catalog disagree"));
                entries.push((e.clone(), cur.map(|m| m.schema.clone())));
            }
            if job.cells.iter().any(|c| self.cell_pool(c).is_err())
                && self.directory.has_topology_store()
            {
                let _ = self.directory.sync_topology_from_store().await;
            }
            for c in &job.cells {
                self.cell_pool(c).map_err(|_| busy_err(format!("DDL cell '{c}' missing from router topology")))?;
            }
            self.broadcast_rpc(&job.cells, &DistRpcReq::ApplyDdl(job.id, entries, published)).await?;
            self.transition(g, job, DdlAction::Finish).await?;
            tracing::info!(ddl_id = job.id, published, "distributed DDL reconciled");
            Ok(())
        }
        async fn prepare_ddl_inner(&self, guard: &Access, changes: Vec<(&GlobalTableMeta, bool)>) -> DbResult<DdlJob> {
            let (cells, mut entries) = (self.cell_ids(), Vec::new());
            let mut by_tenant: std::collections::BTreeMap<String, (String, Vec<(String, String)>)> = std::collections::BTreeMap::new();
            for (m, drop_t) in changes {
                let old = self.catalog.get_cached(&m.tenant_slug, &m.db_name, &m.schema.name);
                bail_if!(old.as_ref().is_some_and(|o| o.schema.table_id != m.schema.table_id) || (drop_t && old.is_none()), conflict_err("DDL target changed"));
                let (_, tcreates) = by_tenant
                    .entry(m.tenant_slug.to_ascii_lowercase())
                    .or_insert_with(|| (m.tenant_slug.clone(), Vec::new()));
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
            self.transition(guard, &job, DdlAction::Prepare).await?;
            guard.renew_job(&job);
            tracing::info!(ddl_id = job.id, "distributed DDL prepared");
            Ok(job)
        }
    }
    pub(crate) async fn prepare_ddl<'a>(
        &self,
        guard: &Access,
        changes: impl IntoIterator<Item = (&'a GlobalTableMeta, bool)>,
    ) -> DbResult<DdlJob> {
        self.prepare_ddl_inner(guard, changes.into_iter().collect())
            .await
    }
}
