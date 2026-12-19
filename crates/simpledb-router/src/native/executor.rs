//! Connect the distributed optimizer to the same authenticated request snapshot.
use super::store::Read;
use super::{catalog::Draft, store::frame, *};
use futures::{StreamExt, TryStreamExt, stream};
use simpledb_catalog::GlobalTableMeta;
use simpledb_common::{ColumnMeta, Datum, Privilege, TenantContext};
use simpledb_common::{ReadPreference, Row};
use simpledb_server::internal_dist::{
    bincode_decode_rpc,
    wire::{DistReadOp, DistRpcResp, TableTarget},
};
use simpledb_sql::{
    DistributedPlan, SqlEngine, cell_task,
    dist_cell::join::JoinScan,
};
use simpledb_storage::StorageEngine;
use simpledb_sql::{
    ExecutionOutput, QueryQos, QueryRequestOpts,
    engine::DistributedQuery,
    parser::{ExtendedCommand, ParsedSql},
};
use std::{
    collections::HashSet,
    sync::{OnceLock, Weak},
};
#[derive(Default)]
pub(super) struct NativeQueries(OnceLock<Weak<SqlEngine>>);
impl NativeQueries {
    pub(super) fn bind(&self, sql: &Arc<SqlEngine>) -> DbResult<()> {
        self.0
            .set(Arc::downgrade(sql))
            .map_err(|_| DbError::WriterFenced)
    }
}
tokio::task_local! {static PHYSICAL_LEAF: ();}
#[async_trait::async_trait]
impl DistributedQuery for NativeQueries {
    async fn dispatch(
        &self,
        t: &TenantContext,
        opts: &QueryRequestOpts,
        raw: &str,
        parsed: &ParsedSql,
        params: &[Datum],
        qos: QueryQos,
    ) -> DbResult<Option<ExecutionOutput>> {
        if PHYSICAL_LEAF.try_with(|_| ()).is_ok() {
            return Ok(None);
        }
        let f = frame()?;
        *f.draft.lock() = None;
        if let Some(spec) = &parsed.partition_clause {
            if opts.as_of_lsn.is_some() {
                return Err(DbError::ReadOnly);
            }
            let [sqlparser::ast::Statement::CreateTable(ct)] = parsed.statements.as_slice() else {
                return Err(DbError::SemanticError(
                    "PARTITION BY is only supported on single CREATE TABLE statements".into(),
                ));
            };
            if ct.temporary {
                return Err(DbError::Unsupported(
                    "PARTITION BY is not supported on TEMPORARY tables".into(),
                ));
            }
            let part_name = |p: &sqlparser::ast::ObjectNamePart| match p {
                sqlparser::ast::ObjectNamePart::Identifier(id) => id.value.clone(),
                other => other.to_string().trim_matches('`').to_owned(),
            };
            let (eff_db, table) = match ct.name.0.as_slice() {
                [tbl] => (opts.database.to_ascii_lowercase(), part_name(tbl).to_ascii_lowercase()),
                [db, tbl] => (
                    part_name(db).to_ascii_lowercase(),
                    part_name(tbl).to_ascii_lowercase(),
                ),
                _ => {
                    return Err(DbError::SyntaxError(format!(
                        "unsupported multi-part object name '{}'",
                        ct.name
                    )));
                }
            };
            *f.draft.lock() = Some(Draft {
                slug: t.tenant_slug.clone(),
                tenant_id: t.tenant_id,
                db: eff_db,
                table,
                spec: spec.clone(),
            });
            return Ok(None);
        }
        let state = match opts.as_of_lsn {
            Some(ts) => f.history(ts).await?,
            None => f.read()?,
        };
        if let Some(ExtendedCommand::ShowPartitions { database, table }) = &parsed.extended {
            let db = database.as_ref().unwrap_or(&opts.database);
            t.check_privilege(db, Some(table), Privilege::Select)?;
            let meta = state
                .cat
                .global
                .get_cached(&t.tenant_slug, db, table)
                .ok_or_else(|| DbError::TableNotFound(table.clone()))?;
            let p = meta
                .schema
                .partition
                .as_ref()
                .ok_or(DbError::WriterFenced)?;
            let mut out = ExecutionOutput::empty_ok(state.snap.ts);
            out.columns = [
                ("partition_id", "INT"),
                ("partition_name", "VARCHAR"),
                ("cell_id", "VARCHAR"),
                ("state", "VARCHAR"),
                ("epoch", "BIGINT"),
            ]
            .into_iter()
            .map(|(name, data_type)| ColumnMeta {
                name: name.into(),
                data_type: data_type.into(),
            })
            .collect();
            out.rows = p
                .placements
                .iter()
                .map(|r| {
                    vec![
                        Datum::Int64(r.partition_id.into()),
                        Datum::String(r.name.clone()),
                        Datum::String(r.cell_id.clone()),
                        Datum::String(format!("{:?}", r.state)),
                        Datum::Int64(p.epoch as i64),
                    ]
                })
                .collect();
            return Ok(Some(out));
        }
        let [sqlparser::ast::Statement::Query(query)] = parsed.statements.as_slice() else {
            return Ok(None);
        };
        if state.cat.global.is_empty_fast() {
            return Ok(None);
        }
        let context = (&*t.tenant_slug, &*opts.database, state.cat.global.as_ref());
        let Some(mut plan) =
            simpledb_sql::plan_distributed_sql(context.0, context.1, raw, params, context.2)?
        else {
            return Ok(None);
        };
        if matches!(plan, DistributedPlan::DistributedJoin { .. }) {
            let bound_q = if params.is_empty() {
                std::borrow::Cow::Borrowed(query)
            } else {
                let mut st = sqlparser::ast::Statement::Query(query.clone());
                simpledb_sql::expr::bind_params(&mut st, params, &mut 0)?;
                let sqlparser::ast::Statement::Query(bq) = st else {
                    unreachable!()
                };
                std::borrow::Cow::Owned(bq)
            };
            plan = simpledb_sql::rel_plan::plan_relational_query(context, &bound_q)?;
        }
        let mut precompiled_select: Option<cell_task::NativeSelectPushdown> = None;
        let native_dispatchable = match &plan {
            DistributedPlan::Relational { .. }
            | DistributedPlan::TwoStageAgg { .. }
            | DistributedPlan::DistributedWindow { .. } => true,
            DistributedPlan::DistributedSelect {
                meta,
                targets,
                sql,
                params: sel_params,
                sl,
            } => {
                // Keep OLTP single-shard PK point reads on FastReadTemplate (`Store::get` / 0-RTT
                // local follower view) and locking SELECTs on the transactional path.
                let is_oltp_pk_point = targets.len() == 1
                    && matches!(
                        sl.access,
                        Some(simpledb_sql::planner::AccessPath::PkPointGet { .. })
                    );
                if !sl.lock_for_update && !sl.lock_for_share && !is_oltp_pk_point {
                    precompiled_select = cell_task::try_build_select_cell_task(
                        &meta.schema,
                        sql,
                        sel_params,
                        sl,
                    )?;
                    targets.is_empty() || precompiled_select.is_some()
                } else {
                    false
                }
            }
            _ => false,
        };
        if !native_dispatchable {
            return Ok(None);
        }
        for (db, name) in plan.referenced_tables() {
            t.check_privilege(&db, Some(&name), Privilege::Select)?;
        }
        let sql = self
            .0
            .get()
            .and_then(Weak::upgrade)
            .ok_or(DbError::WriterFenced)?;
        let ts = state.snap.ts;
        let rt = Arc::new(DistributedRuntime {
            sql,
            tenant: t.clone(),
            state,
            qos,
            ctx_cache: Default::default(),
            op_cache: Default::default(),
        });
        let result = match plan {
            DistributedPlan::Relational { root, .. } => {
                rt.execute_relational_plan(
                    &t.tenant_slug,
                    *root,
                    ts,
                    ReadPreference::Primary,
                    None,
                    Some(t),
                )
                .await?
            }
            other => {
                rt.execute_read_plan_with_select(
                    &t.tenant_slug,
                    other,
                    ts,
                    ReadPreference::Primary,
                    None,
                    Some(t),
                    precompiled_select,
                )
                .await?
            }
        };
        Ok(Some(result))
    }
}

pub(crate) struct DistributedRuntime {
    sql: Arc<SqlEngine>,
    tenant: TenantContext,
    state: Arc<Read>,
    qos: QueryQos,
    /// Per-query cache hoisting JSON schema context & shared bincode op serialization
    /// across all shard fanouts and JoinPage iterations.
    ctx_cache: parking_lot::Mutex<std::collections::HashMap<(u32, Option<u32>), bytes::Bytes>>,
    op_cache: parking_lot::Mutex<
        std::collections::HashMap<usize, (Arc<DistReadOp>, bytes::Bytes)>,
    >,
}
/// Explicit transactions use the engine's own transactional overlay. The
/// read-only relational fanout cannot be constructed with staged mutations.
pub(crate) enum StagedMap {}
impl StagedMap {
    pub(crate) fn is_empty(&self) -> bool {
        match *self {}
    }
}
pub(crate) fn meta_target(m: &GlobalTableMeta) -> TableTarget {
    TableTarget {
        tenant: m.tenant_slug.clone(),
        db: m.db_name.clone(),
        table: m.schema.name.clone(),
        stamp: Some((
            m.schema.table_id,
            m.schema.schema_version,
            m.partition_epoch,
        )),
    }
}

impl DistributedRuntime {
    pub(crate) fn collect_overlay(
        v: &StagedMap,
        _db: &str,
        _table: &str,
        _cid: &str,
    ) -> Vec<simpledb_storage::PercolatorMutation> {
        match *v {}
    }
    pub(crate) fn build_query_qos(&self, _slug: &str, _t: Option<&TenantContext>) -> QueryQos {
        self.qos.clone()
    }
    async fn physical(
        &self,
        db: &str,
        sql: &str,
        params: &[Datum],
        ts: u64,
    ) -> DbResult<ExecutionOutput> {
        if self.state.snap.ts != ts {
            return Err(DbError::WriterFenced);
        }
        let opts = QueryRequestOpts {
            database: db.into(),
            as_of_lsn: Some(ts),
            require_read_only: true,
            ..Default::default()
        };
        PHYSICAL_LEAF
            .scope(
                (),
                Box::pin(self.sql.execute(&self.tenant, opts, sql, params)),
            )
            .await
    }
    pub(crate) async fn read_unpartitioned(
        &self,
        db: &str,
        table: &str,
        ts: u64,
    ) -> DbResult<DistRpcResp> {
        let schema = self
            .sql
            .catalog()
            .get_table_arc_at(self.tenant.tenant_id, db, table, None, Some(ts))
            .await?
            .ok_or_else(|| DbError::TableNotFound(table.into()))?;
        let quoted = format!("SELECT * FROM `{}`", table.replace('`', "``"));
        let out = self.physical(db, &quoted, &[], ts).await?;
        Ok(DistRpcResp::UnpartTable(
            (*schema).clone(),
            out.columns,
            out.rows,
        ))
    }
    fn cached_op_bytes(&self, op: &Arc<DistReadOp>) -> DbResult<bytes::Bytes> {
        let op_ptr = Arc::as_ptr(op) as usize;
        if Arc::strong_count(op) > 1 {
            if let Some((cached_op, cached_bytes)) = self.op_cache.lock().get(&op_ptr).cloned()
                && Arc::ptr_eq(&cached_op, op)
            {
                return Ok(cached_bytes);
            }
            let encoded: bytes::Bytes = bincode::serialize(op.as_ref()).map_err(crate::int_err)?.into();
            self.op_cache
                .lock()
                .insert(op_ptr, (op.clone(), encoded.clone()));
            Ok(encoded)
        } else {
            Ok(bincode::serialize(op.as_ref()).map_err(crate::int_err)?.into())
        }
    }
    pub(crate) async fn partial_read_retry(
        &self,
        primary: &GlobalTableMeta,
        secondary: Option<&GlobalTableMeta>,
        cid: &str,
        ts: u64,
        _pref: ReadPreference,
        op: Arc<DistReadOp>,
    ) -> DbResult<DistRpcResp> {
        if self.state.snap.ts != ts
            || primary.tenant_id != self.tenant.tenant_id
            || secondary.is_some_and(|s| s.tenant_id != primary.tenant_id)
        {
            return Err(DbError::WriterFenced);
        }
        let id = self.state.cell_id(cid)?;
        let shard = self.state.shard(id).await?;
        let local_node = self.state.cluster.net.local();
        let home = self.state.cluster.compute_home(id);
        // Phase 3 direct local execution: execute directly in-process via the shared
        // `Cluster::execute_native_compute` path when this node is the deterministic home replica.
        if home == Some(local_node)
            && let Some(view) = &shard.view
        {
            let eff_ts = ts.min(view.limit());
            let eng: Arc<dyn StorageEngine> = view.clone();
            let cache_req = match op.as_ref() {
                DistReadOp::PartialAgg(_, plan, writes)
                    if writes.is_empty()
                        && simpledb_server::internal_dist::partial_agg_is_copr_cacheable_pub(plan) =>
                {
                    Some(self.cached_op_bytes(&op)?)
                }
                DistReadOp::CellTask(_, None, spec)
                    if secondary.is_none()
                        && simpledb_server::internal_dist::cell_task_is_copr_cacheable(spec) =>
                {
                    Some(self.cached_op_bytes(&op)?)
                }
                _ => None,
            };
            return match self
                .state
                .cluster
                .execute_native_compute(
                    eng,
                    eff_ts,
                    &self.tenant,
                    Arc::new(primary.schema.clone()),
                    secondary.map(|s| Arc::new(s.schema.clone())),
                    (*op).clone(),
                    Some(self.qos.deadline),
                    cache_req.as_ref(),
                )
                .await?
            {
                Ok(resp) => Ok(resp),
                Err(wire) => {
                    let dec = simpledb_storage::decompress_rpc_lz4(&wire, 32 << 20)?;
                    bincode_decode_rpc(&dec)
                }
            };
        }
        let ctx_key = (primary.schema.table_id, secondary.map(|s| s.schema.table_id));
        let context: bytes::Bytes = if let Some(cached) = self.ctx_cache.lock().get(&ctx_key).cloned() {
            cached
        } else {
            let encoded: bytes::Bytes =
                serde_json::to_vec(&(&self.tenant, &primary.schema, secondary.map(|s| &s.schema)))
                    .map_err(crate::int_err)?
                    .into();
            self.ctx_cache.lock().insert(ctx_key, encoded.clone());
            encoded
        };
        let request = self.cached_op_bytes(&op)?;
        let deadline_ms = self
            .qos
            .deadline
            .saturating_duration_since(std::time::Instant::now())
            .as_millis()
            .min(u64::MAX as u128) as u64;
        if deadline_ms == 0 {
            self.qos.check_deadline()?;
        }
        if context.len() + request.len() > 32 << 20 {
            return Err(simpledb_sql::cell_task::paged_join_refusal());
        }
        // Try the deterministic home replica first using the already-certified
        // quorum barrier (balanced 1-shard-per-node L1 cache & full cluster CPU),
        // falling back transparently to the group leader if the home replica is
        // lagging or unreachable.
        if let Some(target_node) = home
            && target_node != local_node
        {
            match self
                .state
                .cluster
                .certified_compute_on(
                    target_node,
                    id,
                    shard.at_index,
                    &shard.progress,
                    &shard.access,
                    context.clone(),
                    request.clone(),
                    deadline_ms,
                )
                .await
            {
                Ok(raw) => {
                    let dec = simpledb_storage::decompress_rpc_lz4(&raw, 32 << 20)?;
                    return bincode_decode_rpc(&dec);
                }
                Err(DbError::ServerBusy(_) | DbError::WriterFenced) => {}
                Err(e) => return Err(e),
            }
        }
        let read = DataRead::Compute {
            access: shard.access.clone(),
            context,
            request,
            deadline_ms,
        };
        let DataReply::Computed(raw) = self.state.cluster.read_group(id, read).await? else {
            return Err(DbError::WriterFenced);
        };
        let dec = simpledb_storage::decompress_rpc_lz4(&raw, 32 << 20)?;
        bincode_decode_rpc(&dec)
    }
    fn fanout_cells<'a>(
        &'a self,
        meta: &Arc<GlobalTableMeta>,
        targets: Vec<simpledb_catalog::PartitionPlacement>,
        ts: u64,
        pref: ReadPreference,
        op: Arc<DistReadOp>,
    ) -> impl futures::Stream<Item = DbResult<DistRpcResp>> + 'a {
        let mut seen = HashSet::new();
        let meta = meta.clone();
        stream::iter(
            targets
                .into_iter()
                .filter_map(move |p| seen.insert(p.cell_id.clone()).then_some(p.cell_id)),
        )
        .map(move |cid| {
            let (op, m) = (op.clone(), meta.clone());
            async move { self.partial_read_retry(&m, None, &cid, ts, pref, op).await }
        })
        .buffer_unordered(8)
    }

    pub(crate) async fn execute_read_plan(
        &self,
        slug: &str,
        p: DistributedPlan,
        ts: u64,
        pref: ReadPreference,
        staged: Option<&StagedMap>,
        tenant: Option<&TenantContext>,
    ) -> DbResult<ExecutionOutput> {
        self.execute_read_plan_with_select(slug, p, ts, pref, staged, tenant, None)
            .await
    }
    #[allow(clippy::too_many_arguments)]
    async fn execute_read_plan_with_select(
        &self,
        _slug: &str,
        p: DistributedPlan,
        ts: u64,
        pref: ReadPreference,
        _staged: Option<&StagedMap>,
        _tenant: Option<&TenantContext>,
        precompiled_select: Option<cell_task::NativeSelectPushdown>,
    ) -> DbResult<ExecutionOutput> {
        match p {
            DistributedPlan::DistributedSelect {
                meta,
                targets,
                sql,
                params,
                sl,
            } => {
                let pushdown = match precompiled_select {
                    Some(pd) => Some(pd),
                    None => cell_task::try_build_select_cell_task(&meta.schema, &sql, &params, &sl)?,
                };
                if let Some(pushdown) = pushdown {
                    if targets.is_empty() {
                        let mut out = ExecutionOutput::empty_ok(ts);
                        out.columns = pushdown.columns;
                        return Ok(out);
                    }
                    let op = Arc::new(DistReadOp::CellTask(meta_target(&meta), None, pushdown.spec));
                    let mut results = self.fanout_cells(&meta, targets, ts, pref, op);
                    let mut all_rows: Vec<Row> = Vec::new();
                    while let Some(reply) = results.try_next().await? {
                        self.qos.check_deadline()?;
                        let DistRpcResp::CellTask(cell_task::CellTaskOutput::Rows { rows, .. }) =
                            reply
                        else {
                            return Err(DbError::WriterFenced);
                        };
                        for r in &rows {
                            self.qos
                                .try_alloc(simpledb_sql::qos::approx_row_bytes(r))?;
                        }
                        all_rows.extend(rows);
                    }
                    let visible_cols = pushdown.visible_remap.len();
                    let is_identity = pushdown
                        .visible_remap
                        .iter()
                        .enumerate()
                        .all(|(i, &s)| i == s);
                    if pushdown.distinct {
                        let mut proj_colls: Vec<simpledb_common::Collation> = pushdown
                            .visible_remap
                            .iter()
                            .map(|&s| pushdown.scan_colls[s])
                            .collect();
                        let mut proj_order_by = Vec::with_capacity(pushdown.order_by.len());
                        for &(scan_i, desc, nf) in &pushdown.order_by {
                            let slot = visible_cols + proj_order_by.len();
                            proj_colls.push(pushdown.scan_colls[scan_i]);
                            proj_order_by.push((slot, desc, nf));
                        }
                        for r in &mut all_rows {
                            let mut nr = Vec::with_capacity(visible_cols + pushdown.order_by.len());
                            for &s in &pushdown.visible_remap {
                                nr.push(r.get(s).cloned().unwrap_or(Datum::Null));
                            }
                            for &(s, _, _) in &pushdown.order_by {
                                nr.push(r.get(s).cloned().unwrap_or(Datum::Null));
                            }
                            *r = nr;
                        }
                        simpledb_sql::collated_ops::sort_dedup_slice_collated(
                            &mut all_rows,
                            visible_cols,
                            true,
                            &proj_order_by,
                            pushdown.offset,
                            pushdown.limit,
                            &proj_colls,
                            Some(&self.qos),
                        )?;
                        for r in &mut all_rows {
                            if r.len() > visible_cols {
                                r.truncate(visible_cols);
                            }
                        }
                    } else {
                        simpledb_sql::collated_ops::sort_dedup_slice_collated(
                            &mut all_rows,
                            pushdown.scan_colls.len(),
                            false,
                            &pushdown.order_by,
                            pushdown.offset,
                            pushdown.limit,
                            &pushdown.scan_colls,
                            Some(&self.qos),
                        )?;
                        if is_identity {
                            for r in &mut all_rows {
                                if r.len() > visible_cols {
                                    r.truncate(visible_cols);
                                }
                            }
                        } else {
                            for r in &mut all_rows {
                                *r = pushdown
                                    .visible_remap
                                    .iter()
                                    .map(|&s| r.get(s).cloned().unwrap_or(Datum::Null))
                                    .collect();
                            }
                        }
                    }
                    let mut out = ExecutionOutput::empty_ok(ts);
                    out.columns = pushdown.columns;
                    out.rows = all_rows;
                    return Ok(out);
                }
                self.physical(&meta.db_name, &sql, &params, ts).await
            }
            DistributedPlan::DistributedWindow {
                meta,
                targets,
                sql,
                params,
                ..
            } => {
                if let Some((spec, col_indices)) =
                    simpledb_sql::dist_cell::build_window_cell_task(&meta.schema, &sql, &params)?
                {
                    let mut full_rows = Vec::new();
                    if !targets.is_empty() {
                        let op = Arc::new(DistReadOp::CellTask(meta_target(&meta), None, spec));
                        let mut results = self.fanout_cells(&meta, targets, ts, pref, op);
                        let width = meta.schema.columns.len();
                        while let Some(reply) = results.try_next().await? {
                            self.qos.check_deadline()?;
                            let DistRpcResp::CellTask(cell_task::CellTaskOutput::Rows {
                                rows, ..
                            }) = reply
                            else {
                                return Err(DbError::WriterFenced);
                            };
                            full_rows.reserve(rows.len());
                            for (i, mut r) in rows.into_iter().enumerate() {
                                if (i & 255) == 0 {
                                    self.qos.check_deadline()?;
                                }
                                let mut sparse = vec![Datum::Null; width];
                                for (src_i, &dst_i) in col_indices.iter().enumerate() {
                                    if src_i < r.len() && dst_i < width {
                                        sparse[dst_i] =
                                            std::mem::replace(&mut r[src_i], Datum::Null);
                                    }
                                }
                                self.qos
                                    .try_alloc(simpledb_sql::qos::approx_row_bytes(&sparse))?;
                                full_rows.push(sparse);
                            }
                        }
                    }
                    return simpledb_sql::dist_cell::eval_distributed_window(
                        &meta.schema,
                        &sql,
                        &params,
                        full_rows,
                        ts,
                        &self.qos,
                    );
                }
                self.physical(&meta.db_name, &sql, &params, ts).await
            }
            DistributedPlan::TwoStageAgg {
                meta,
                targets,
                partial_plan,
            } => {
                let mut merged = simpledb_sql::partial_agg::PartialAggMerger::new_with_qos(
                    &partial_plan,
                    Some(&meta.schema),
                    &self.qos,
                )?;
                let op = Arc::new(DistReadOp::PartialAgg(
                    meta_target(&meta),
                    partial_plan.clone(),
                    vec![],
                ));
                let mut results = self.fanout_cells(&meta, targets, ts, pref, op);
                while let Some(reply) = results.try_next().await? {
                    self.qos.check_deadline()?;
                    let DistRpcResp::PartialAgg(batch) = reply else {
                        return Err(DbError::WriterFenced);
                    };
                    merged.push_batch(batch)?;
                }
                merged.finish(ts)
            }
            _ => Err(DbError::Unsupported("unsupported distributed leaf".into())),
        }
    }
}

/// Filter and project pages where the certified table view lives. The
/// exchange holds both page slots and query-scoped byte credits.
pub(crate) struct Input {
    rx: tokio::sync::mpsc::Receiver<DbResult<crate::join::exchange::Page>>,
    driver: Option<tokio::task::JoinHandle<DbResult<()>>>,
}
impl Drop for Input {
    fn drop(&mut self) {
        if let Some(driver) = self.driver.take() {
            driver.abort();
        }
    }
}

impl Input {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn with_qos(
        rt: &Arc<DistributedRuntime>,
        meta: &GlobalTableMeta,
        scan: JoinScan,
        ts: u64,
        pref: ReadPreference,
        _staged: Option<&StagedMap>,
        sequential: bool,
        qos: &QueryQos,
    ) -> DbResult<(Self, bool)> {
        if ts != rt.state.snap.ts || rt.tenant.tenant_id != meta.tenant_id {
            return Err(DbError::WriterFenced);
        }
        let positions = simpledb_sql::dist_plan::prune_placements_for_filters(
            &meta.schema,
            scan.alias(),
            scan.filters(),
        )?;
        let mut seen = HashSet::new();
        let mut cells = Vec::new();
        let mut ordered = true;
        for p in positions {
            let group = rt.state.cell_id(&p.cell_id)?;
            if seen.insert(group) {
                cells.push((group, p.cell_id));
            } else if cells.last().is_none_or(|(prior, _)| *prior != group) {
                ordered = false;
            }
        }
        tracing::debug!(target:"simpledb::native_scan",table_id=meta.schema.table_id,groups=cells.len(),"projected join");
        let parallelism = if sequential && ordered {
            1
        } else {
            cells.len().clamp(1, 8)
        };
        let (tx, rx) = crate::join::exchange::Producer::channel(qos);
        let (rt, meta) = (rt.clone(), meta.clone());
        let driver = tokio::spawn(async move {
            // A local hot-cache scan can finish a page without yielding.
            // Schedule independent replicas, keeping a shared credit window
            // and aborting every child if the consumer or a sibling fails.
            let mut workers = tokio::task::JoinSet::new();
            for (_id, cid) in cells {
                if workers.len() == parallelism {
                    workers
                        .join_next()
                        .await
                        .expect("nonempty scan set")
                        .map_err(crate::int_err)??;
                }
                if tx.is_closed() {
                    break;
                }
                let (rt, meta, scan, tx) = (rt.clone(), meta.clone(), scan.clone(), tx.clone());
                workers.spawn(async move {
                    let meta = &meta;
                    let mut after = None;
                    while !tx.is_closed() {
                        tx.qos.check_deadline()?;
                        // Always route through `partial_read_retry` so local-home shards run via
                        // `Cluster::execute_native_compute` (isolated `olap_runtime()`, bounded
                        // `olap_compute_semaphore()`, and cached `JOIN_SCAN_CACHE`) without
                        // starving Raft/OLTP workers or recompiling `JoinScan` per shard.
                        let op = DistReadOp::JoinPage(
                            meta_target(meta),
                            after.clone(),
                            scan.clone(),
                        );
                        let DistRpcResp::RowPage(rows, next) = rt
                            .partial_read_retry(meta, None, &cid, ts, pref, Arc::new(op))
                            .await?
                        else {
                            return Err(DbError::WriterFenced);
                        };
                        if !rows.is_empty() && !tx.push(rows).await? {
                            return Ok(());
                        }
                        let Some(cursor) = next else {
                            break;
                        };
                        if after.as_ref().is_some_and(|prev| prev >= &cursor) {
                            return Err(crate::cor_err("non-advancing native join cursor"));
                        }
                        after = Some(cursor);
                    }
                    Ok::<_, DbError>(())
                });
            }
            while let Some(done) = workers.join_next().await {
                done.map_err(crate::int_err)??;
            }
            Ok(())
        });
        Ok((
            Self {
                rx,
                driver: Some(driver),
            },
            ordered,
        ))
    }
    pub(crate) async fn next(&mut self) -> DbResult<Option<Vec<Row>>> {
        if let Some(page) = self.rx.recv().await {
            return Ok(Some(page?.rows));
        }
        // A task failure must not be mistaken for end of input.
        if let Some(driver) = self.driver.take() {
            driver.await.map_err(crate::int_err)??;
        }
        Ok(None)
    }
}
