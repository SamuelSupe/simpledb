//! Split, balance and index backfill build a private generation before publication.
use crate::control::Access;
use crate::dist_exec::{global_index_row, indexed_row};
use crate::dist_txn::meta_target;
use crate::{DistributedRuntime, conflict_err, cor_err, int_err, sem_err, sto_err};
use bytes::Bytes;
use serde_json::{Value, json};
use simpledb_catalog::ddl::DdlJob;
use simpledb_catalog::{GlobalTableMeta, IndexDef, PartitionPlacement, TableSchema};
use simpledb_common::{DbError, DbResult, ReadPreference, Row};
use simpledb_server::internal_dist::wire::{DistReadOp, DistRpcReq, DistRpcResp};
use simpledb_sql::dist_plan::route_row;
use simpledb_sql::qos::approx_row_bytes;
use std::{collections::BTreeMap, sync::Arc, time::Duration};

struct Move {
    table: Arc<GlobalTableMeta>,
    partition: PartitionPlacement,
    target: String,
    bytes: u64,
}

impl Move {
    fn describe(&self) -> Value {
        json!({
            "tenant": self.table.tenant_slug, "database": self.table.db_name,
            "table": self.table.schema.name, "partition": self.partition.name,
            "from": self.partition.cell_id, "to": self.target, "bytes": self.bytes,
        })
    }
}

impl DistributedRuntime {
    pub(crate) async fn scan_page(
        &self,
        meta: &GlobalTableMeta,
        cid: &str,
        read_ts: u64,
        pref: ReadPreference,
        after: Option<Bytes>,
    ) -> DbResult<(Vec<Row>, Option<Bytes>)> {
        self.scan_columns_page(meta, cid, read_ts, pref, after, None)
            .await
    }

    async fn scan_columns_page(
        &self,
        meta: &GlobalTableMeta,
        cid: &str,
        read_ts: u64,
        pref: ReadPreference,
        after: Option<Bytes>,
        projection: Option<Vec<bool>>,
    ) -> DbResult<(Vec<Row>, Option<Bytes>)> {
        let op = DistReadOp::ScanPage(meta_target(meta), after.clone(), projection);
        let DistRpcResp::RowPage(rows, next) = self
            .partial_read_retry(meta, None, cid, read_ts, pref, op)
            .await?
        else {
            return Err(int_err("expected distributed row page"));
        };
        if next.is_some() && (rows.is_empty() || next <= after) {
            return Err(cor_err("invalid row page cursor"));
        }
        Ok((rows, next))
    }

    pub(crate) async fn copy_generation(
        &self,
        guard: &Access,
        job: &DdlJob,
        source: &GlobalTableMeta,
        dest: &mut TableSchema,
        index: Option<&IndexDef>,
    ) -> DbResult<BTreeMap<u32, u64>> {
        let spec = source
            .schema
            .partition
            .as_ref()
            .ok_or_else(|| sem_err("missing placement"))?;
        let dst = dest
            .partition
            .as_ref()
            .ok_or_else(|| sem_err("missing placement"))?;
        // Partition columns are part of the primary key. No unrelated payload
        // needs to cross the network during secondary index backfill.
        let projection = if let Some(idx) = index {
            let mut keep = vec![false; source.schema.columns.len()];
            for col in source.schema.primary_key.iter().chain(&idx.columns) {
                let pos = source
                    .schema
                    .column_index(col)
                    .ok_or_else(|| DbError::ColumnNotFound(col.clone()))?;
                keep[pos] = true;
            }
            Some(keep)
        } else {
            None
        };
        self.open_copy(guard, job).await?;
        let snapshot = self.tso.allocate().await?.as_u64();
        let mut weights = BTreeMap::new();
        let mut high = snapshot;
        for cid in spec.distinct_cell_ids() {
            let mut cursor = None;
            loop {
                let (batch, next) = if let Some(idx) = index {
                    let (rows, next) = self
                        .scan_columns_page(
                            source,
                            &cid,
                            snapshot,
                            ReadPreference::Primary,
                            cursor,
                            projection.clone(),
                        )
                        .await?;
                    let batch = rows
                        .iter()
                        .filter(|r| indexed_row(source, idx, r))
                        .map(|r| global_index_row(source, idx, dst, r).map(|(_, _, row)| row))
                        .collect::<DbResult<_>>()?;
                    (batch, next)
                } else {
                    // All partitions share one physical generation. Rebuild the
                    // unchanged rows on their owner and forward only moved rows.
                    let req = DistRpcReq::CopyGenerationPage {
                        job: job.id,
                        source: meta_target(source),
                        dest: dest.clone(),
                        cell: cid.clone(),
                        snapshot,
                        after: cursor.clone(),
                        start_ts: high,
                    };
                    let DistRpcResp::CopiedPage {
                        high: written,
                        moved,
                        next,
                        weights: page,
                    } = self.rpc_cell(&cid, &req).await?
                    else {
                        return Err(int_err("expected generation page"));
                    };
                    bail_if!(
                        written < high || (next.is_some() && next <= cursor),
                        cor_err("invalid generation page")
                    );
                    high = written;
                    for (pid, size) in page {
                        *weights.entry(pid).or_default() += size;
                    }
                    (moved, next)
                };
                // Keep source reads pinned. A later unique-index batch must see prior
                // target writes, even those originating on other source Cells.
                if !batch.is_empty() {
                    high = self
                        .write_generation_page(job.id, &source.tenant_slug, dest, high, batch)
                        .await?;
                }
                let Some(k) = next else { break };
                cursor = Some(k);
            }
        }
        self.seal_generation(dest, high).await?;
        self.close_copy(guard, job).await?;
        Ok(weights)
    }

    async fn write_generation_page(
        &self,
        job_id: u64,
        slug: &str,
        schema: &TableSchema,
        start: u64,
        rows: Vec<Row>,
    ) -> DbResult<u64> {
        let spec = schema
            .partition
            .as_ref()
            .ok_or_else(|| sem_err("missing partition spec"))?;
        spec.validate_against_schema(schema)?;
        let mut by_cell: BTreeMap<String, Vec<Row>> = BTreeMap::new();
        for row in rows {
            bail_if!(
                row.len() != schema.columns.len(),
                cor_err("wrong column count")
            );
            let pid = route_row(schema, spec, &row)?;
            let owner = spec
                .placement_for(pid)
                .ok_or_else(|| cor_err("unplaced partition"))?;
            by_cell.entry(owner.cell_id.clone()).or_default().push(row);
        }
        let commits =
            futures::future::try_join_all(by_cell.into_iter().map(|(cid, rows)| async move {
                let mut high = start;
                let mut batch = Vec::new();
                let mut size = 0u64;
                let mut rows = rows.into_iter().peekable();
                while let Some(row) = rows.next() {
                    size += approx_row_bytes(&row);
                    batch.push(row);
                    if batch.len() < 512
                        && rows
                            .peek()
                            .is_some_and(|r| size.saturating_add(approx_row_bytes(r)) <= 2 << 20)
                    {
                        continue;
                    }
                    let count = batch.len() as u64;
                    let req = DistRpcReq::LoadGeneration(
                        job_id,
                        slug.into(),
                        schema.clone(),
                        cid.clone(),
                        high,
                        std::mem::take(&mut batch),
                    );
                    let DistRpcResp::Ok(cts, n) = self.rpc_cell(&cid, &req).await? else {
                        return Err(int_err("expected load count"));
                    };
                    bail_if!(
                        n != count || cts <= high,
                        cor_err("invalid generation load result")
                    );
                    high = cts;
                    size = 0;
                }
                Ok(high)
            }))
            .await?;
        Ok(commits.into_iter().max().unwrap_or(start))
    }

    async fn seal_generation(&self, schema: &mut TableSchema, high: u64) -> DbResult<u64> {
        self.tso.try_advance_at_least(high).await?;
        let cut = self.tso.allocate().await?.as_u64();
        schema.partition.as_mut().unwrap().readable_since = cut;
        Ok(cut)
    }

    pub(crate) async fn load_generation(
        &self,
        job_id: u64,
        slug: &str,
        schema: &mut TableSchema,
        rows: Vec<Row>,
    ) -> DbResult<u64> {
        let start = self.tso.allocate().await?.as_u64();
        let high = self
            .write_generation_page(job_id, slug, schema, start, rows)
            .await?;
        self.seal_generation(schema, high).await
    }

    pub(crate) async fn publish_generation(
        &self,
        guard: &Access,
        old: &GlobalTableMeta,
        schema: TableSchema,
    ) -> DbResult<()> {
        let (job, next, _) = self.stage_generation(guard, old, schema).await?;
        self.publish_ddl(guard, &job, vec![next]).await?;
        Ok(())
    }

    async fn stage_generation(
        &self,
        guard: &Access,
        old: &GlobalTableMeta,
        mut schema: TableSchema,
    ) -> DbResult<(DdlJob, GlobalTableMeta, BTreeMap<u32, u64>)> {
        let spec = schema
            .partition
            .as_mut()
            .ok_or_else(|| sem_err("not partitioned"))?;
        spec.previous_storage_id = old.physical_id();
        spec.storage_id = self.catalog.store().alloc_global_table_id().await?;
        let mut next = old.clone();
        (next.partition_epoch, next.schema) = (spec.epoch, schema);
        let job = self.prepare_ddl(guard, [(&next, false)]).await?;
        let weights = self
            .copy_generation(guard, &job, old, &mut next.schema, None)
            .await?;
        Ok((job, next, weights))
    }

    pub(crate) async fn rebalance(&self, tenant: Option<&str>, dry_run: bool) -> DbResult<Value> {
        let ttl = Duration::from_secs(90);
        let mut moves = with_guard!(g = self.acquire(None, false).await?; ttl =>
            self.balance_candidates(tenant, dry_run).await
        )
        .map_err(|_| DbError::LockWaitTimeout)??;
        if !dry_run && let Some(plan) = moves.pop() {
            // Recheck metadata and weights under the exclusive guard. Never
            // reuse the advisory scan's rows or timestamp for copying.
            let updated = with_guard!(g = self.acquire(None, true).await?; ttl =>
                self.apply_move(&g, plan).await
            )
            .map_err(|_| DbError::LockWaitTimeout)??;
            moves.extend(updated);
        }
        Ok(
            json!({ "dry_run": dry_run, "moves": moves.iter().map(Move::describe).collect::<Vec<_>>() }),
        )
    }

    async fn balance_candidates(&self, tenant: Option<&str>, dry_run: bool) -> DbResult<Vec<Move>> {
        self.catalog.refresh().await?;
        let mut tables = self.catalog.cached_tables();
        tables.sort_by_key(|m| m.schema.table_id);
        let mut moves = Vec::new();
        for table in tables {
            if table.schema.partition_group.is_some()
                || tenant.is_some_and(|t| !t.eq_ignore_ascii_case(&table.tenant_slug))
            {
                continue;
            }
            if let Some(plan) = self.plan_move(&table).await? {
                moves.push(plan);
                if !dry_run {
                    break;
                }
            }
        }
        Ok(moves)
    }

    async fn apply_move(&self, guard: &Access, mut plan: Move) -> DbResult<Option<Move>> {
        self.catalog.refresh().await?;
        let prior = &plan.table;
        let m = self
            .catalog
            .get_cached(&prior.tenant_slug, &prior.db_name, &prior.schema.name)
            .filter(|m| {
                m.schema.table_id == prior.schema.table_id
                    && m.schema_version == prior.schema_version
            })
            .ok_or_else(|| conflict_err("rebalance target changed"))?;
        if !self.is_cell_healthy(&plan.target) {
            return Ok(None);
        }
        self.drain_prewrites(std::slice::from_ref(&m)).await?;
        let mut schema = m.schema.clone();
        schema.schema_version += 1;
        let next = schema.partition.as_mut().unwrap();
        next.epoch += 1;
        next.placements
            .iter_mut()
            .find(|x| x.partition_id == plan.partition.partition_id)
            .ok_or_else(|| cor_err("missing partition"))?
            .cell_id = plan.target.clone();
        let (job, next, weights) = self.stage_generation(guard, &m, schema).await?;
        // The advisory query ran alongside writers. Use the copied snapshot's
        // weights before publishing, without a second stop-the-world scan.
        let loads = self.cell_loads(&m, &weights)?;
        plan.bytes = weights
            .get(&plan.partition.partition_id)
            .copied()
            .unwrap_or(0);
        if plan.bytes == 0
            || !self.is_cell_healthy(&plan.target)
            || loads
                .get(&plan.target)
                .is_none_or(|dst| loads[&plan.partition.cell_id] <= dst.saturating_add(plan.bytes))
        {
            self.reconcile_ddl(guard, &job, false).await?;
            return Ok(None);
        }
        self.publish_ddl(guard, &job, vec![next]).await?;
        Ok(Some(plan))
    }

    fn cell_loads(
        &self,
        m: &GlobalTableMeta,
        weights: &BTreeMap<u32, u64>,
    ) -> DbResult<BTreeMap<String, u64>> {
        let spec = m
            .schema
            .partition
            .as_ref()
            .ok_or_else(|| sem_err("missing placement"))?;
        let mut loads: BTreeMap<_, _> = self.cell_ids().into_iter().map(|id| (id, 0u64)).collect();
        for p in &spec.placements {
            let slot = loads
                .get_mut(&p.cell_id)
                .ok_or_else(|| sto_err("missing owner"))?;
            *slot += weights.get(&p.partition_id).copied().unwrap_or(0);
        }
        Ok(loads)
    }

    async fn plan_move(&self, m: &Arc<GlobalTableMeta>) -> DbResult<Option<Move>> {
        let Some(spec) = m.schema.partition.as_ref() else {
            return Ok(None);
        };
        let ts = self.tso.allocate().await?.as_u64();
        let mut weights = BTreeMap::<u32, u64>::new();
        for cid in spec.distinct_cell_ids() {
            let mut cursor = None;
            loop {
                let op = DistReadOp::PartitionWeights(meta_target(m), cursor.clone());
                let DistRpcResp::PartitionWeights(page, next) = self
                    .partial_read_retry(m, None, &cid, ts, ReadPreference::Primary, op)
                    .await?
                else {
                    return Err(int_err("expected partition weights"));
                };
                for (pid, size) in page {
                    *weights.entry(pid).or_default() += size;
                }
                let Some(k) = next else { break };
                bail_if!(
                    cursor.as_ref().is_some_and(|prev| prev >= &k),
                    cor_err("invalid weight cursor")
                );
                cursor = Some(k);
            }
        }
        let loads = self.cell_loads(m, &weights)?;
        let Some((dst, min)) = loads
            .iter()
            .filter(|(id, _)| self.is_cell_healthy(id))
            .min_by_key(|(_, v)| *v)
        else {
            return Ok(None);
        };
        let best = spec
            .placements
            .iter()
            .filter_map(|p| {
                let w = *weights.get(&p.partition_id)?;
                let gain = loads[&p.cell_id].saturating_sub(min.saturating_add(w)) as u128 * w as u128;
                (gain > 0).then_some((gain, p, w))
            })
            .max_by_key(|(g, _, _)| *g);
        Ok(best.map(|(_, p, bytes)| Move {
            table: m.clone(),
            partition: p.clone(),
            target: dst.clone(),
            bytes,
        }))
    }
}
