//! Split and balance share a copy-before-publish path.
use crate::{DistributedRuntime, cor_err, int_err, sem_err, sto_err};
use serde_json::{Value, json};
use simpledb_catalog::{GlobalTableMeta, TableSchema};
use simpledb_common::{DbError, DbResult, Row};
use simpledb_server::internal_dist::wire::{DistRpcReq, DistRpcResp};
use simpledb_sql::dist_plan::route_row;
use std::{collections::BTreeMap, time::Duration};

impl DistributedRuntime {
    afns! {
        pub(crate) async fn load_generation(&self, job_id: u64, slug: &str, schema: &mut TableSchema, rows: Vec<Row>) -> DbResult<u64> {
            let spec = schema.partition.as_ref().ok_or_else(|| sem_err("missing partition spec"))?;
            spec.validate_against_schema(schema)?;
            let mut by_cell: BTreeMap<String, Vec<Row>> = BTreeMap::new();
            for row in rows {
                bail_if!(row.len() != schema.columns.len(), cor_err("wrong column count"));
                let pid = route_row(schema, spec, &row)?;
                let owner = spec.placement_for(pid).ok_or_else(|| cor_err("unplaced partition"))?;
                by_cell.entry(owner.cell_id.clone()).or_default().push(row);
            }
            let sts = self.tso.allocate().await?.as_u64();
            let commits = futures::future::try_join_all(by_cell.into_iter().map(|(cid, rows)| {
                let schema = schema.clone();
                async move {
                    let (mut high, mut rts) = (sts, sts);
                    for batch in rows.chunks(512) {
                        let req = DistRpcReq::LoadGeneration(job_id, slug.into(), schema.clone(), cid.clone(), rts, batch.to_vec());
                        let DistRpcResp::Ok(cts, n) = self.rpc_cell(&cid, &req).await? else { return Err(int_err("expected load count")); };
                        bail_if!(n != batch.len() as u64, cor_err("generation row count mismatch"));
                        high = high.max(cts);
                        rts = high;
                    }
                    Ok(high)
                }
            })).await?;
            self.tso.try_advance_at_least(commits.into_iter().max().unwrap_or(sts)).await?;
            let cut = self.tso.allocate().await?.as_u64();
            schema.partition.as_mut().unwrap().readable_since = cut;
            Ok(cut)
        }
        pub(crate) async fn publish_generation(&self, guard: &crate::control::Access, old: &GlobalTableMeta, mut schema: TableSchema, rows: Vec<Row>) -> DbResult<()> {
            let spec = schema.partition.as_mut().ok_or_else(|| sem_err("not partitioned"))?;
            spec.previous_storage_id = old.physical_id();
            spec.storage_id = self.catalog.store().alloc_global_table_id().await?;
            let mut next = old.clone();
            (next.partition_epoch, next.schema) = (spec.epoch, schema);
            let job = self.prepare_ddl(guard, [(&next, false)]).await?;
            self.load_generation(job.id, &old.tenant_slug, &mut next.schema, rows).await?;
            self.publish_ddl(guard, &job, vec![next]).await?;
            Ok(())
        }
        pub(crate) async fn rebalance(&self, tenant: Option<&str>, dry_run: bool) -> DbResult<Value> {
            with_guard!(g = self.acquire(None, true).await?; Duration::from_secs(90) => self.balance_tables(&g, tenant, dry_run).await).map_err(|_| DbError::LockWaitTimeout)?
        }
        async fn balance_tables(&self, guard: &crate::control::Access, tenant: Option<&str>, dry_run: bool) -> DbResult<Value> {
            self.catalog.refresh().await?;
            let (cells, mut moves, mut tables) = (self.cell_ids(), Vec::new(), self.catalog.cached_tables());
            tables.sort_by_key(|m| m.schema.table_id);
            for m in tables {
                let skip = tenant.is_some_and(|t| !t.eq_ignore_ascii_case(&m.tenant_slug)) || m.schema.partition_group.is_some();
                when!(skip => continue);
                let Some(spec) = m.schema.partition.as_ref() else { continue; };
                self.drain_prewrites(std::slice::from_ref(&m)).await?;
                let ts = self.tso.allocate().await?.as_u64();
                let (_, rows) = self.scan_entire_table(&m, ts, true, None).await?;
                let mut weights = BTreeMap::<u32, u64>::new();
                for r in &rows {
                    let sz = simpledb_sql::dist_cell::encode_row_inline(r).len() as u64;
                    *weights.entry(route_row(&m.schema, spec, r)?).or_default() += sz;
                }
                let mut loads: BTreeMap<_, _> = cells.iter().map(|id| (id.clone(), 0u64)).collect();
                for p in &spec.placements {
                    let slot = loads.get_mut(&p.cell_id).ok_or_else(|| sto_err("missing owner"))?;
                    *slot += weights.get(&p.partition_id).copied().unwrap_or(0);
                }
                let Some((dst, min)) = loads.iter().filter(|(id, _)| self.is_cell_healthy(id)).min_by_key(|(_, v)| *v) else { continue; };
                let best = spec.placements.iter().filter_map(|p| {
                    let w = *weights.get(&p.partition_id)?;
                    let gain = loads[&p.cell_id].saturating_sub(*min + w) as u128 * w as u128;
                    (gain > 0).then_some((gain, p))
                }).max_by_key(|(g, _)| *g);
                if let Some((_, p)) = best {
                    moves.push(json!({ "tenant": m.tenant_slug, "database": m.db_name, "table": m.schema.name, "partition": p.name, "from": p.cell_id, "to": dst, "bytes": weights[&p.partition_id] }));
                    if !dry_run {
                        let mut schema = m.schema.clone();
                        schema.schema_version += 1;
                        let next = schema.partition.as_mut().unwrap();
                        next.epoch += 1;
                        next.placements.iter_mut().find(|x| x.partition_id == p.partition_id).unwrap().cell_id = dst.clone();
                        self.publish_generation(guard, &m, schema, rows).await?;
                        break;
                    }
                }
            }
            Ok(json!({ "dry_run": dry_run, "moves": moves }))
        }
    }
}
