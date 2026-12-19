//! Execute CellTask against an already fenced view of exactly one data group.
//! Only peers authenticated by the internal transport can supply a physical schema.
use super::*;
use crate::internal_dist::{
    bincode_decode_rpc,
    wire::{DistReadOp, DistRpcResp, TableTarget},
};
use bytes::Bytes;
use simpledb_catalog::TableSchema;
use simpledb_common::{Privilege, TenantContext};
use simpledb_sql::{cell_task, dist_cell::CellBudget, partial_agg};
use simpledb_storage::{
    StorageEngine,
    engine::native::{DataView, gate::Access},
};

fn check(t: &TenantContext, target: &TableTarget, schema: &TableSchema) -> DbResult<()> {
    if t.tenant_slug != target.tenant
        || target.table != schema.name
        || target.stamp
            != Some((
                schema.table_id,
                schema.schema_version,
                schema
                    .partition
                    .as_ref()
                    .ok_or(DbError::WriterFenced)?
                    .epoch,
            ))
    {
        return Err(DbError::WriterFenced);
    }
    t.check_privilege(&target.db, Some(&target.table), Privilege::Select)
}
impl Cluster {
    pub(super) async fn compute(
        &self,
        view: DataView,
        a: &Access,
        context: &Bytes,
        request: &Bytes,
    ) -> DbResult<Bytes> {
        let (tenant, primary, secondary): (TenantContext, TableSchema, Option<TableSchema>) =
            serde_json::from_slice(context).map_err(crate::cor_err)?;
        let ts = a.ts.min(view.limit());
        let eng: Arc<dyn StorageEngine> = Arc::new(view);
        let mem = &self.data.queries;
        let budget = CellBudget::for_tenant_with_global(
            &tenant,
            mem.counter_for(tenant.tenant_id),
            mem.global_budget(),
        );
        let started = std::time::Instant::now();
        let out = match bincode_decode_rpc::<DistReadOp>(request)? {
            DistReadOp::CellTask(pt, st, spec) => {
                check(&tenant, &pt, &primary)?;
                match (st, secondary.as_ref()) {
                    (Some(target), Some(schema)) => check(&tenant, &target, schema)?,
                    (None, None) => {}
                    _ => return Err(DbError::WriterFenced),
                }
                let rows = cell_task::execute_cell_task(
                    &eng,
                    &primary,
                    secondary.as_ref(),
                    tenant.tenant_id,
                    ts,
                    spec,
                    budget,
                )
                .await
                .map_err(|e| e.error)?;
                DistRpcResp::CellTask(rows)
            }
            DistReadOp::JoinPage(pt, after, scan) if secondary.is_none() => {
                check(&tenant, &pt, &primary)?;
                let compiled = scan.compile(&primary)?;
                let (rows, next) = compiled
                    .direct_page(
                        eng.as_ref(),
                        &primary,
                        tenant.tenant_id,
                        ts,
                        after.as_ref(),
                        budget,
                    )
                    .await?;
                DistRpcResp::RowPage(rows, next)
            }
            DistReadOp::PartialAgg(pt, plan, writes) if writes.is_empty() => {
                check(&tenant, &pt, &primary)?;
                let partial = partial_agg::execute_partial_agg_with_overlay_budgeted(
                    &eng,
                    &primary,
                    tenant.tenant_id,
                    &plan,
                    ts,
                    &Default::default(),
                    budget,
                )
                .await?;
                DistRpcResp::PartialAgg(partial)
            }
            _ => return Err(DbError::Unsupported("invalid native read task".into())),
        };
        let bytes = bincode::serialize(&out).map_err(crate::cor_err)?;
        if bytes.len() > 32 << 20 {
            return Err(cell_task::paged_join_refusal());
        }
        tracing::debug!(target:"simpledb::native_scan", table_id=primary.table_id, bytes=bytes.len(),us=started.elapsed().as_micros() as u64, "cell task");
        Ok(bytes.into())
    }
}
