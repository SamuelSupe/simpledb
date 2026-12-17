//! Split, balance and index backfill build a private generation before publication.
use crate::control::Access;
use crate::dist_exec::{global_index_row, indexed_row};
use crate::dist_txn::meta_target;
use crate::{DistributedRuntime, conflict_err, cor_err, int_err, sem_err, sto_err};
use bytes::Bytes;
use serde_json::{Value, json};
use simpledb_catalog::ddl::DdlJob;
use simpledb_catalog::{GlobalTableMeta, IndexDef, PartitionPlacement, PartitionStrategy, TableSchema};
use simpledb_common::{DataType, Datum, DbError, DbResult, ReadPreference, Row, codec};
use simpledb_server::internal_dist::wire::{DistReadOp, DistRpcReq, DistRpcResp, TableTarget};
use simpledb_sql::dist_plan::route_row;
use simpledb_sql::qos::approx_row_bytes;
use std::{collections::BTreeMap, sync::Arc, sync::atomic::Ordering, time::{Duration, Instant}};
#[derive(Debug, Clone)]
pub struct AutoSplitConfig {
    pub size_threshold_bytes: u64, pub entry_threshold: u64, pub max_delta_catchup_rounds: usize, pub cutover_delta_ops_target: usize,
}
impl Default for AutoSplitConfig {
    fn default() -> Self { Self { size_threshold_bytes: 256 << 20, entry_threshold: 250_000, max_delta_catchup_rounds: 8, cutover_delta_ops_target: 64 } }
}
#[derive(Debug, Clone, serde::Serialize)]
pub struct ZeroCopyTransferReport {
    pub split_id: String, pub tenant: String, pub database: String, pub table: String,
    pub source_cell: String, pub target_cell: String, pub shared_ssts_installed: usize,
    pub used_zero_copy_sst: bool, pub delta_rounds: usize, pub delta_ops_applied: u64, pub cutover_ms: u64, pub total_ms: u64,
}

struct Move { table: Arc<GlobalTableMeta>, partition: PartitionPlacement, target: String, bytes: u64 }
impl Move {
    fn describe(&self) -> Value {
        json!({ "tenant": self.table.tenant_slug, "database": self.table.db_name, "table": self.table.schema.name, "partition": self.partition.name, "from": self.partition.cell_id, "to": self.target, "bytes": self.bytes })
    }
}

impl DistributedRuntime {
    pub(crate) async fn scan_page(&self, meta: &GlobalTableMeta, cid: &str, read_ts: u64, pref: ReadPreference, after: Option<Bytes>) -> DbResult<(Vec<Row>, Option<Bytes>)> {
        self.scan_columns_page(meta, cid, read_ts, pref, after, None).await
    }
    async fn scan_columns_page(&self, meta: &GlobalTableMeta, cid: &str, read_ts: u64, pref: ReadPreference, after: Option<Bytes>, projection: Option<Vec<bool>>) -> DbResult<(Vec<Row>, Option<Bytes>)> {
        let DistRpcResp::RowPage(rows, next) = self.partial_read_retry(meta, None, cid, read_ts, pref, DistReadOp::ScanPage(meta_target(meta), after.clone(), projection)).await?
            else { return Err(int_err("expected distributed row page")); };
        if next.is_some() && (rows.is_empty() || next <= after) { return Err(cor_err("invalid row page cursor")); }
        Ok((rows, next))
    }
    pub(crate) async fn copy_generation(&self, guard: &Access, job: &DdlJob, source: &GlobalTableMeta, dest: &mut TableSchema, index: Option<&IndexDef>) -> DbResult<BTreeMap<u32, u64>> {
        let spec = source.schema.partition.as_ref().ok_or_else(|| sem_err("missing placement"))?;
        let dst = dest.partition.as_ref().ok_or_else(|| sem_err("missing placement"))?; let projection = if let Some(idx) = index {
            let mut keep = vec![false; source.schema.columns.len()]; for col in source.schema.primary_key.iter().chain(&idx.columns) {
                keep[source.schema.column_index(col).ok_or_else(|| DbError::ColumnNotFound(col.clone()))?] = true;
            }
            Some(keep)
        } else { None }; self.open_copy(guard, job).await?;
        let snapshot = self.tso.allocate().await?.as_u64(); let (mut weights, mut high) = (BTreeMap::new(), snapshot);
        for cid in spec.distinct_cell_ids() {
            let mut cursor = None; loop {
                let (batch, next) = if let Some(idx) = index {
                    let (rows, next) = self.scan_columns_page(source, &cid, snapshot, ReadPreference::Primary, cursor, projection.clone()).await?;
                    (rows.iter().filter(|r| indexed_row(source, idx, r)).map(|r| global_index_row(source, idx, dst, r).map(|(_, _, row)| row)).collect::<DbResult<_>>()?, next)
                } else {
                    let req = DistRpcReq::CopyGenerationPage { job: job.id, source: meta_target(source), dest: dest.clone(), cell: cid.clone(), snapshot, after: cursor.clone(), start_ts: high };
                    let DistRpcResp::CopiedPage { high: written, moved, next, weights: page } = self.rpc_cell(&cid, &req).await? else { return Err(int_err("expected generation page")); };
                    bail_if!(written < high || (next.is_some() && next <= cursor), cor_err("invalid generation page")); high = written;
                    for (pid, size) in page { *weights.entry(pid).or_default() += size; }
                    (moved, next)
                }; if !batch.is_empty() { high = self.write_generation_page(job.id, &source.tenant_slug, dest, high, batch).await?; }
                let Some(k) = next else { break }; cursor = Some(k);
            }
        }
        self.seal_generation(dest, high).await?; self.close_copy(guard, job).await?; Ok(weights)
    }
    pub(crate) async fn write_generation_page(&self, job_id: u64, slug: &str, schema: &TableSchema, start: u64, rows: Vec<Row>) -> DbResult<u64> {
        let spec = schema.partition.as_ref().ok_or_else(|| sem_err("missing partition spec"))?;
        spec.validate_against_schema(schema)?;
        let mut by_cell: BTreeMap<String, Vec<Row>> = BTreeMap::new();
        for row in rows {
            bail_if!(row.len() != schema.columns.len(), cor_err("wrong column count"));
            let owner = spec.placement_for(route_row(schema, spec, &row)?).ok_or_else(|| cor_err("unplaced partition"))?;
            by_cell.entry(owner.cell_id.clone()).or_default().push(row);
        }
        let schema_bin = Bytes::from(bincode::serialize(schema).map_err(int_err)?);
        let commits = futures::future::try_join_all(by_cell.into_iter().map(|(cid, rows)| {
            let schema_bin = schema_bin.clone();
            async move {
                let total_rows = rows.len() as u64;
                let mut batches: Vec<Vec<Row>> = Vec::new();
                let (mut cur, mut size, mut iter) = (Vec::new(), 0u64, rows.into_iter().peekable());
                while let Some(row) = iter.next() {
                    size += approx_row_bytes(&row);
                    cur.push(row);
                    if cur.len() < 512 && iter.peek().is_some_and(|r| size.saturating_add(approx_row_bytes(r)) <= 2 << 20) {
                        continue;
                    }
                    batches.push(std::mem::take(&mut cur));
                    size = 0;
                }
                if !batches.is_empty() {
                    let base = self.cell_pool(&cid)?.require_primary()?.url.clone();
                    if let Some((ep, ch)) = self.grpc.try_connect_origin(&base).await {
                        // Stream batches lazily one frame at a time without double-buffering `batches` + `frames`.
                        let (tx, rx) = tokio::sync::mpsc::channel(4);
                        let sent_any = Arc::new(std::sync::atomic::AtomicBool::new(false));
                        let (sa, slug_s, cid_s, sbin) = (sent_any.clone(), slug.to_owned(), cid.clone(), schema_bin.clone());
                        let enc_batches = std::mem::take(&mut batches);
                        let enc_task = tokio::spawn(async move {
                            for (idx, b) in enc_batches.into_iter().enumerate() {
                                let rows_bincode = Bytes::from(bincode::serialize(&b).map_err(int_err)?);
                                let frame = simpledb_proto::LoadChunkFrame {
                                    ddl_job_id: job_id,
                                    tenant_slug: slug_s.clone(),
                                    db_name: String::new(),
                                    start_ts: start,
                                    schema_bincode: if idx == 0 { sbin.clone() } else { Bytes::new() },
                                    rows_bincode,
                                    cell_id: cid_s.clone(),
                                };
                                if tx.send(frame).await.is_err() { break; }
                                sa.store(true, Ordering::Release);
                            }
                            Ok::<_, DbError>(())
                        });
                        let res = self
                            .grpc
                            .load_stream_with_channel(&base, &ep, ch, self.internal_token.as_deref(), rx, sent_any, Duration::from_secs(60))
                            .await;
                        let enc_res = enc_task.await.map_err(|e| int_err(format!("LoadStream encoder panicked: {e}")))?;
                        match res {
                            Ok(Some(summary)) => {
                                enc_res?;
                                bail_if!(
                                    summary.rows_loaded != total_rows || summary.high_commit_ts <= start,
                                    cor_err("invalid gRPC LoadStream generation result")
                                );
                                return Ok(summary.high_commit_ts);
                            }
                            Ok(None) => return Err(crate::busy_err("gRPC LoadStream unsupported; retry generation load")),
                            Err(e) => return Err(e),
                        }
                    }
                }
                let mut high = start;
                for batch in batches {
                    let count = batch.len() as u64;
                    let req = DistRpcReq::LoadGeneration(job_id, slug.into(), schema.clone(), cid.clone(), high, batch);
                    let DistRpcResp::Ok(cts, n) = self.rpc_cell(&cid, &req).await?
                        else { return Err(int_err("expected load count")); };
                    bail_if!(n != count || cts <= high, cor_err("invalid generation load result"));
                    high = cts;
                }
                Ok(high)
            }
        })).await?;
        Ok(commits.into_iter().max().unwrap_or(start))
    }
    pub(crate) async fn seal_generation(&self, schema: &mut TableSchema, high: u64) -> DbResult<u64> {
        self.tso.try_advance_at_least(high).await?; let cut = self.tso.allocate().await?.as_u64();
        schema.partition.as_mut().unwrap().readable_since = cut; Ok(cut)
    }
    pub(crate) async fn load_generation(&self, job_id: u64, slug: &str, schema: &mut TableSchema, rows: Vec<Row>) -> DbResult<u64> {
        let start = self.tso.allocate().await?.as_u64(); let high = self.write_generation_page(job_id, slug, schema, start, rows).await?;
        self.seal_generation(schema, high).await
    }
    pub(crate) async fn publish_generation(&self, guard: &Access, old: &GlobalTableMeta, schema: TableSchema) -> DbResult<()> {
        let (job, next, _) = self.stage_generation(guard, old, schema).await?; self.publish_ddl(guard, &job, vec![next]).await?; Ok(())
    }
    async fn stage_generation(&self, guard: &Access, old: &GlobalTableMeta, mut schema: TableSchema) -> DbResult<(DdlJob, GlobalTableMeta, BTreeMap<u32, u64>)> {
        let spec = schema.partition.as_mut().ok_or_else(|| sem_err("not partitioned"))?; spec.previous_storage_id = old.physical_id();
        spec.storage_id = self.catalog.store().alloc_global_table_id().await?; let mut next = old.clone();
        (next.partition_epoch, next.schema) = (spec.epoch, schema); let job = self.prepare_ddl(guard, [(&next, false)]).await?;
        let weights = self.copy_generation(guard, &job, old, &mut next.schema, None).await?; Ok((job, next, weights))
    }
    pub(crate) async fn rebalance(&self, tenant: Option<&str>, dry_run: bool) -> DbResult<Value> {
        let ttl = Duration::from_secs(90);
        let mut moves = with_guard!(g = self.acquire(None, false).await?; ttl => self.balance_candidates(tenant, dry_run).await).map_err(|_| DbError::LockWaitTimeout)??;
        if !dry_run && let Some(plan) = moves.pop() {
            let updated = with_guard!(g = self.acquire(None, true).await?; ttl => self.apply_move(&g, plan).await).map_err(|_| DbError::LockWaitTimeout)??;
            moves.extend(updated);
        }
        Ok(json!({ "dry_run": dry_run, "moves": moves.iter().map(Move::describe).collect::<Vec<_>>() }))
    }
    async fn balance_candidates(&self, tenant: Option<&str>, dry_run: bool) -> DbResult<Vec<Move>> {
        self.catalog.refresh().await?; let mut tables = self.catalog.cached_tables();
        tables.sort_by_key(|m| m.schema.table_id); let mut moves = Vec::new(); for table in tables {
            if table.schema.partition_group.is_some() || tenant.is_some_and(|t| !t.eq_ignore_ascii_case(&table.tenant_slug)) { continue; }
            if let Some(plan) = self.plan_move(&table).await? { moves.push(plan); if !dry_run { break; } }
        }
        Ok(moves)
    }
    async fn apply_move(&self, guard: &Access, mut plan: Move) -> DbResult<Option<Move>> {
        self.catalog.refresh().await?; let prior = &plan.table;
        let m = self.catalog.get_cached(&prior.tenant_slug, &prior.db_name, &prior.schema.name)
            .filter(|m| m.schema.table_id == prior.schema.table_id && m.schema_version == prior.schema_version)
            .ok_or_else(|| conflict_err("rebalance target changed"))?;
        if !self.is_cell_healthy(&plan.target) { return Ok(None); }
        self.drain_prewrites(std::slice::from_ref(&m)).await?; let mut schema = m.schema.clone();
        schema.schema_version += 1; let next = schema.partition.as_mut().unwrap(); next.epoch += 1;
        next.placements.iter_mut().find(|x| x.partition_id == plan.partition.partition_id).ok_or_else(|| cor_err("missing partition"))?.cell_id = plan.target.clone();
        let (job, next, weights) = self.stage_generation(guard, &m, schema).await?; let loads = self.cell_loads(&m, &weights)?;
        plan.bytes = weights.get(&plan.partition.partition_id).copied().unwrap_or(0);
        if plan.bytes == 0 || !self.is_cell_healthy(&plan.target) || loads.get(&plan.target).is_none_or(|dst| loads[&plan.partition.cell_id] <= dst.saturating_add(plan.bytes)) {
            self.reconcile_ddl(guard, &job, false).await?; return Ok(None);
        }
        self.publish_ddl(guard, &job, vec![next]).await?; Ok(Some(plan))
    }
    fn cell_loads(&self, m: &GlobalTableMeta, weights: &BTreeMap<u32, u64>) -> DbResult<BTreeMap<String, u64>> {
        let spec = m.schema.partition.as_ref().ok_or_else(|| sem_err("missing placement"))?;
        let mut loads: BTreeMap<_, _> = self.cell_ids().into_iter().map(|id| (id, 0u64)).collect();
        for p in &spec.placements { *loads.get_mut(&p.cell_id).ok_or_else(|| sto_err("missing owner"))? += weights.get(&p.partition_id).copied().unwrap_or(0); }
        Ok(loads)
    }
    async fn plan_move(&self, m: &Arc<GlobalTableMeta>) -> DbResult<Option<Move>> {
        let Some(spec) = m.schema.partition.as_ref() else { return Ok(None); };
        let (ts, mut weights) = (self.tso.allocate().await?.as_u64(), BTreeMap::<u32, u64>::new()); for cid in spec.distinct_cell_ids() {
            let mut cursor = None; loop {
                let DistRpcResp::PartitionWeights(page, next) = self.partial_read_retry(m, None, &cid, ts, ReadPreference::Primary, DistReadOp::PartitionWeights(meta_target(m), cursor.clone())).await?
                    else { return Err(int_err("expected partition weights")); };
                for (pid, size) in page { *weights.entry(pid).or_default() += size; }
                let Some(k) = next else { break }; bail_if!(cursor.as_ref().is_some_and(|prev| prev >= &k), cor_err("invalid weight cursor"));
                cursor = Some(k);
            }
        }
        let loads = self.cell_loads(m, &weights)?;
        let Some((dst, min)) = loads.iter().filter(|(id, _)| self.is_cell_healthy(id)).min_by_key(|(_, v)| *v) else { return Ok(None); };
        let best = spec.placements.iter().filter_map(|p| {
            let w = *weights.get(&p.partition_id)?; let gain = loads[&p.cell_id].saturating_sub(min.saturating_add(w)) as u128 * w as u128;
            (gain > 0).then_some((gain, p, w))
        }).max_by_key(|(g, _, _)| *g); Ok(best.map(|(_, p, bytes)| Move { table: m.clone(), partition: p.clone(), target: dst.clone(), bytes }))
    }
    #[allow(clippy::too_many_arguments)]
    async fn pull_and_apply_split_delta(&self, split_id: &str, source_cell: &str, target_cell: &str, target: TableTarget, after_lsn: u64, clip_start: &Option<Bytes>, clip_end: &Option<Bytes>) -> DbResult<(u64, usize, u64)> {
        let DistRpcResp::SplitDelta(batch) = self.rpc_cell(source_cell, &DistRpcReq::ExportSplitDelta { split_id: split_id.to_owned(), target, after_lsn, clip_start: clip_start.clone(), clip_end: clip_end.clone() }).await?
            else { return Err(int_err("expected SplitDelta")); };
        let (ops_n, up_to) = (batch.ops.len(), batch.up_to_lsn); let applied = if ops_n > 0 {
            let DistRpcResp::Ok(_, a) = self.rpc_cell(target_cell, &DistRpcReq::ApplySplitDelta(batch)).await? else { return Err(int_err("expected Ok from ApplySplitDelta")); };
            a
        } else { 0 }; Ok((up_to, ops_n, applied))
    }
    #[allow(clippy::too_many_arguments)]
    pub async fn transfer_partition_zero_copy(&self, meta: &GlobalTableMeta, source_cell: &str, target_cell: &str, clip_start: Option<Bytes>, clip_end: Option<Bytes>, cfg: &AutoSplitConfig, mut new_schema: TableSchema) -> DbResult<ZeroCopyTransferReport> {
        let (started, split_id, src_target) = (Instant::now(), format!("zcs-{}", uuid::Uuid::new_v4()), meta_target(meta));
        let (mut cursor_lsn, mut shared_ssts_installed, mut used_zero_copy_sst, mut delta_rounds, mut delta_ops_applied) = (0u64, 0usize, false, 0usize, 0u64);
        if source_cell != target_cell {
            if let DistRpcResp::SplitSnapshot(desc) = self.rpc_cell(source_cell, &DistRpcReq::ExportSplitSnapshot { split_id: split_id.clone(), source_cell: source_cell.to_owned(), target: src_target.clone(), clip_start: clip_start.clone(), clip_end: clip_end.clone() }).await? {
                let snap_lsn = desc.cutover_lsn; if desc.shared_ssts.is_empty() { cursor_lsn = snap_lsn; } else {
                    match self.rpc_cell(target_cell, &DistRpcReq::InstallSplitSnapshot(desc)).await {
                        Ok(DistRpcResp::Ok(n, _)) => (shared_ssts_installed, used_zero_copy_sst, cursor_lsn) = (n as usize, true, snap_lsn),
                        Err(e) => { tracing::debug!(split_id = %split_id, "zero-copy SST install fallback: {e}"); cursor_lsn = 0; }
                        Ok(_) => return Err(int_err("expected Ok from InstallSplitSnapshot")),
                    }
                }
            }
            for _ in 0..cfg.max_delta_catchup_rounds.max(1) {
                let (up_to, ops_n, applied) = self.pull_and_apply_split_delta(&split_id, source_cell, target_cell, src_target.clone(), cursor_lsn, &clip_start, &clip_end).await?;
                (cursor_lsn, delta_rounds, delta_ops_applied) = (up_to, delta_rounds + 1, delta_ops_applied + applied);
                if ops_n <= cfg.cutover_delta_ops_target { break; }
            }
        }
        let cutover_started = Instant::now();
        // R1.2: Track whether `publish_ddl` was entered so a cutover timeout/error after
        // etcd `DdlAction::Publish` NEVER sends `TrimSplitSource` to `target_cell` (which
        // would wipe the newly published live partition!).
        let publish_attempted = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let pub_flag = publish_attempted.clone();
        let cutover_res = with_guard!(g = self.acquire(None, true).await?; Duration::from_secs(30) => {
            self.catalog.refresh().await?; let cur = self.catalog.get_cached(&meta.tenant_slug, &meta.db_name, &meta.schema.name)
                .filter(|m| m.schema.table_id == meta.schema.table_id && m.schema_version == meta.schema_version)
                .ok_or_else(|| conflict_err("table schema changed during zero-copy transfer"))?;
            self.drain_prewrites(std::slice::from_ref(&cur)).await?; if source_cell != target_cell {
                let (_, _, applied) = self.pull_and_apply_split_delta(&split_id, source_cell, target_cell, meta_target(&cur), cursor_lsn, &clip_start, &clip_end).await?;
                delta_ops_applied += applied;
            }
            if let Some(p) = new_schema.partition.as_mut() {
                p.storage_id = cur.schema.partition.as_ref().map_or(0, |old_p| old_p.storage_id); p.previous_storage_id = cur.physical_id();
                p.readable_since = self.tso.allocate().await?.as_u64();
            }
            let mut next = (*cur).clone(); next.partition_epoch = new_schema.partition.as_ref().map_or(cur.partition_epoch + 1, |p| p.epoch);
            next.schema = new_schema; next.schema_version = next.schema.schema_version; let trim_target = meta_target(&next);
            let src_keeps_parts = next.schema.partition.as_ref().is_some_and(|p| p.distinct_cell_ids().iter().any(|c| c == source_cell));
            let job = self.prepare_ddl(&g, [(&next, false)]).await?;
            pub_flag.store(true, Ordering::Release);
            self.publish_ddl(&g, &job, vec![next]).await?;
            if source_cell != target_cell && (!src_keeps_parts || clip_start.is_some() || clip_end.is_some()) {
                let mut last_err = None;
                for attempt in 0..3 {
                    if attempt > 0 { tokio::time::sleep(Duration::from_millis(50 * attempt)).await; }
                    match self.rpc_cell(source_cell, &DistRpcReq::TrimSplitSource { target: trim_target.clone(), clip_start: clip_start.clone(), clip_end: clip_end.clone() }).await {
                        Ok(_) => { last_err = None; break; }
                        Err(e) => last_err = Some(e),
                    }
                }
                if let Some(e) = last_err { return Err(e); }
            }
            Ok::<_, DbError>(())
        });
        match cutover_res {
            Ok(Ok(())) => {}
            other => {
                // Phase F2 + R1.2: Clean up staged split rows on `target_cell` ONLY when cutover
                // deterministically aborted BEFORE `publish_ddl` was attempted.
                if !publish_attempted.load(Ordering::Acquire) && source_cell != target_cell && (used_zero_copy_sst || delta_ops_applied > 0) {
                    let _ = self.rpc_cell(target_cell, &DistRpcReq::TrimSplitSource { target: src_target, clip_start, clip_end }).await;
                }
                other.map_err(|_| DbError::LockWaitTimeout)??;
            }
        }
        let cutover_ms = cutover_started.elapsed().as_millis() as u64;
        self.splits_total.fetch_add(1, Ordering::Relaxed); Ok(ZeroCopyTransferReport {
            split_id, tenant: meta.tenant_slug.clone(), database: meta.db_name.clone(), table: meta.schema.name.clone(),
            source_cell: source_cell.to_owned(), target_cell: target_cell.to_owned(),
            shared_ssts_installed, used_zero_copy_sst, delta_rounds, delta_ops_applied, cutover_ms, total_ms: started.elapsed().as_millis() as u64,
        })
    }
    pub async fn check_and_run_auto_split(&self, tenant: Option<&str>, cfg: &AutoSplitConfig) -> DbResult<Vec<ZeroCopyTransferReport>> {
        self.catalog.refresh().await?; let mut tables = self.catalog.cached_tables();
        tables.sort_by_key(|m| m.schema.table_id); let (cells, mut reports) = (self.cell_ids(), Vec::new()); for meta in tables {
            if tenant.is_some_and(|t| !t.eq_ignore_ascii_case(&meta.tenant_slug)) { continue; }
            let Some(spec) = meta.schema.partition.as_ref() else { continue; };
            let PartitionStrategy::Range { column, ranges } = &spec.strategy else { continue; };
            let Some(col_idx) = meta.schema.column_index(column) else { continue; }; let col_def = &meta.schema.columns[col_idx];
            for cid in spec.distinct_cell_ids() {
                if !self.is_cell_healthy(&cid) { continue; }
                let stats_ts = self.tso.allocate().await?.as_u64();
                let Ok(DistRpcResp::TableStats { approx_bytes, approx_entries, sample_midpoint: Some(mid_raw) }) = self.rpc_cell(&cid, &DistRpcReq::TableStats(meta_target(&meta), stats_ts)).await else { continue; };
                if approx_bytes < cfg.size_threshold_bytes && approx_entries < cfg.entry_threshold { continue; }
                let Ok(casted) = simpledb_sql::row_io::cast_column(&mid_raw, col_def) else { continue; };
                let split_at = if matches!(col_def.data_type, DataType::Enum(_)) { casted } else { simpledb_sql::expr::normalize_datum_for_collation(&casted, col_def.collation) };
                let (mut target_part, mut prev_hi) = (None, None::<&Datum>); for r in ranges {
                    if prev_hi.is_none_or(|lo| split_at > *lo) && r.upper_bound.as_ref().is_none_or(|hi| split_at < *hi) && spec.placement_for(r.partition_id).is_some_and(|pl| pl.cell_id == cid) {
                        target_part = Some((r.name.clone(), r.upper_bound.clone())); break;
                    }
                    prev_hi = r.upper_bound.as_ref();
                }
                let Some((part_name, hi_bound)) = target_part else { continue; };
                let dst = cells.iter().find(|c| c.as_str() != cid.as_str() && self.is_cell_healthy(c)).cloned().unwrap_or_else(|| cid.clone());
                let mut upd = meta.schema.clone(); upd.schema_version += 1;
                let (left_name, right_name) = (format!("{part_name}_l{}", upd.schema_version), format!("{part_name}_r{}", upd.schema_version));
                if upd.partition.as_mut().unwrap().split_range_partition(&part_name, split_at.clone(), left_name, right_name, dst.clone()).is_err() { continue; }
                let (clip_start, clip_end) = if meta.schema.pk_col_indices().first() == Some(&col_idx) && !meta.schema.indexes.iter().any(|i| !i.is_global) {
                    let phys = meta.physical_id();
                    let mk = |d: Datum| codec::encode_mvcc_write_key_prefix(meta.tenant_id, phys, &codec::encode_mvcc_row_logical_key(&codec::encode_pk_suffix(&[d])));
                    (Some(mk(split_at)), hi_bound.map(mk))
                } else { (None, None) }; let target_shares_storage = dst != cid && spec.distinct_cell_ids().iter().any(|c| c == &dst);
                if (clip_start.is_none() && clip_end.is_none()) || target_shares_storage {
                    let t_start = Instant::now();
                    // Phase F2: Refresh catalog, verify schema_version, and drain prewrites under
                    // the exclusive guard so auto-split never overwrites a concurrent DDL.
                    with_guard!(g = self.acquire(None, true).await?; Duration::from_secs(60) => {
                        self.catalog.refresh().await?;
                        let cur = self.catalog.get_cached(&meta.tenant_slug, &meta.db_name, &meta.schema.name)
                            .filter(|m| m.schema.table_id == meta.schema.table_id && m.schema_version == meta.schema_version)
                            .ok_or_else(|| conflict_err("table schema changed during auto-split"))?;
                        self.drain_prewrites(std::slice::from_ref(&cur)).await?;
                        self.publish_generation(&g, &cur, upd).await
                    }).map_err(|_| DbError::LockWaitTimeout)??;
                    self.splits_total.fetch_add(1, Ordering::Relaxed); let ms = t_start.elapsed().as_millis() as u64;
                    reports.push(ZeroCopyTransferReport {
                        split_id: simpledb_common::short_id("autosplit-", 12), tenant: meta.tenant_slug.clone(), database: meta.db_name.clone(), table: meta.schema.name.clone(),
                        source_cell: cid, target_cell: dst, shared_ssts_installed: 0, used_zero_copy_sst: false, delta_rounds: 0, delta_ops_applied: 0, cutover_ms: ms, total_ms: ms,
                    }); break;
                }
                reports.push(self.transfer_partition_zero_copy(&meta, &cid, &dst, clip_start, clip_end, cfg, upd).await?); break;
            }
        }
        Ok(reports)
    }
}
