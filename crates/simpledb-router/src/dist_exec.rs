//! Distributed SQL Execution Engine (P2 + P3): DDL, Two-Stage Agg, Pruned Reads, Joins,
//! Epoch-First Zero-Copy Online Partition Split, and Full Global Secondary Index Lifecycle.

use crate::dist_txn::{DistributedRuntime, StagedMap, meta_target};
use bytes::Bytes;
use futures::future::try_join_all;
use simpledb_catalog::{
    GlobalTableMeta, IndexDef, IndexKind, IndexState, PartitionPlacement, PartitionSpec,
    TableSchema,
};
use simpledb_common::codec::{
    encode_datum_memcomparable, encode_mvcc_row_logical_key, encode_pk_suffix,
};
use simpledb_common::{
    ColumnMeta, Datum, DbError, DbResult, Lsn, Privilege, ReadPreference, Row, TenantContext,
    now_unix_ms,
};
use simpledb_server::internal_dist::wire::{
    DistReadOp, DistRpcReq, DistRpcResp, DistWriteOp, TableTarget,
};
use simpledb_sql::dist_cell::{execute_hash_join, sort_and_slice_by_indices};
use simpledb_sql::{
    DistributedPlan, ExecutionOutput, ParsedPartitionKind, ShuffleJoinType, SortLimit,
    merge_partial_agg_batches, plan_distributed_sql,
};
use simpledb_storage::{MutationKind, PercolatorMutation};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;

const MAX_READ_RETRIES: usize = 6;

/// R2-SEC-1: Enforce fine-grained table/database RBAC & read-only checks for EVERY distributed plan.
pub fn check_plan_rbac(ctx: &TenantContext, plan: &DistributedPlan) -> DbResult<()> {
    match plan {
        DistributedPlan::CreatePartitionedTable { db, table_name, .. } => {
            ctx.check_privilege(db, Some(table_name), Privilege::Ddl)
        }
        DistributedPlan::DropPartitionedTable { meta, .. }
        | DistributedPlan::CreateGlobalIndex { meta, .. }
        | DistributedPlan::SplitPartition { meta, .. } => {
            ctx.check_privilege(&meta.db_name, Some(&meta.schema.name), Privilege::Ddl)
        }
        DistributedPlan::DistributedInsert { meta, .. } => {
            ctx.check_privilege(&meta.db_name, Some(&meta.schema.name), Privilege::Insert)
        }
        DistributedPlan::DistributedDml {
            meta, is_delete, ..
        } => ctx.check_privilege(
            &meta.db_name,
            Some(&meta.schema.name),
            if *is_delete {
                Privilege::Delete
            } else {
                Privilege::Update
            },
        ),
        DistributedPlan::ShowPartitions { meta }
        | DistributedPlan::DistributedSelect { meta, .. }
        | DistributedPlan::TwoStageAgg { meta, .. } => {
            ctx.check_privilege(&meta.db_name, Some(&meta.schema.name), Privilege::Select)
        }
        DistributedPlan::DistributedJoin {
            left_meta,
            right_meta,
            right_unpart,
            ..
        } => {
            ctx.check_privilege(
                &left_meta.db_name,
                Some(&left_meta.schema.name),
                Privilege::Select,
            )?;
            if let Some(rm) = right_meta {
                ctx.check_privilege(&rm.db_name, Some(&rm.schema.name), Privilege::Select)?;
            } else if let Some((rdb, rtbl)) = right_unpart {
                ctx.check_privilege(rdb, Some(rtbl), Privilege::Select)?;
            }
            Ok(())
        }
        DistributedPlan::ExplainDistributed {
            referenced_tables, ..
        } => {
            for (db, tbl) in referenced_tables {
                ctx.check_privilege(db, Some(tbl), Privilege::Select)?;
            }
            Ok(())
        }
    }
}

impl DistributedRuntime {
    fn cell_ids(&self) -> Vec<String> {
        self.all_cells()
            .into_iter()
            .map(|c| c.cell_id.clone())
            .collect()
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn try_execute_query(
        self: &Arc<Self>,
        slug: &str,
        db: &str,
        sql: &str,
        params: &[Datum],
        tx_id: Option<&str>,
        as_of_lsn: Option<Lsn>,
        read_pref: ReadPreference,
        auth_ctx: Option<&TenantContext>,
    ) -> DbResult<Option<ExecutionOutput>> {
        let Some(plan) = plan_distributed_sql(slug, db, sql, params, &self.catalog)? else {
            return Ok(None);
        };
        if let Some(ctx) = auth_ctx {
            check_plan_rbac(ctx, &plan)?;
        }
        if let Some(tid) = tx_id
            && tid.starts_with(crate::dist_txn::GLOBAL_TX_PREFIX)
        {
            let s_arc = self
                .sessions
                .get(tid)
                .map(|e| e.value().clone())
                .ok_or_else(|| DbError::TransactionNotFound(tid.into()))?;
            let mut s = s_arc.lock().await;
            // SEC-V20-2: Enforce strict tenant ownership of interactive global transactions.
            if !s.tenant_slug.eq_ignore_ascii_case(slug) {
                return Err(DbError::Forbidden(format!(
                    "tenant '{slug}' cannot access transaction belonging to another tenant"
                )));
            }
            s.last_active_ms = now_unix_ms();
            let sts = s.start_ts;
            return match plan {
                DistributedPlan::DistributedInsert { .. }
                | DistributedPlan::DistributedDml { .. } => {
                    if s.read_only {
                        return Err(DbError::ReadOnly);
                    }
                    self.stage_plan_into_map(slug, db, sts, plan, &mut s.staged)
                        .await
                        .map(Some)
                }
                rp => {
                    let snap = (!s.staged.is_empty()).then(|| s.staged.clone());
                    drop(s);
                    self.execute_read_plan(slug, rp, Some(sts), read_pref, snap.as_ref())
                        .await
                        .map(Some)
                }
            };
        }
        match plan {
            DistributedPlan::CreatePartitionedTable {
                db: edb,
                table_name,
                base_create_sql,
                parsed_partition,
                if_not_exists,
            } => self
                .exec_create_part_table(
                    slug,
                    &edb,
                    &table_name,
                    &base_create_sql,
                    parsed_partition,
                    if_not_exists,
                )
                .await
                .map(Some),
            DistributedPlan::DropPartitionedTable { meta, .. } => {
                self.exec_drop_part_table(&meta).await.map(Some)
            }
            DistributedPlan::CreateGlobalIndex {
                meta,
                unique,
                index_name,
                columns,
            } => self
                .exec_create_global_index(&meta, unique, &index_name, &columns)
                .await
                .map(Some),
            DistributedPlan::SplitPartition {
                meta,
                target_partition,
                split_at,
                left_name,
                right_name,
                target_cell,
            } => self
                .exec_zero_copy_split(
                    &meta,
                    &target_partition,
                    split_at,
                    left_name,
                    right_name,
                    target_cell,
                )
                .await
                .map(Some),
            DistributedPlan::ShowPartitions { meta } => Ok(Some(show_partitions_out(&meta))),
            DistributedPlan::ExplainDistributed { plan_summary, .. } => Ok(Some(rows_out(
                vec![col_m("property", "VARCHAR"), col_m("value", "VARCHAR")],
                plan_summary
                    .into_iter()
                    .map(|(k, v)| vec![Datum::String(k), Datum::String(v)])
                    .collect(),
                0,
            ))),
            DistributedPlan::DistributedInsert { .. } | DistributedPlan::DistributedDml { .. } => {
                self.exec_autocommit_dml(slug, db, plan).await.map(Some)
            }
            rp => self
                .execute_read_plan(slug, rp, as_of_lsn, read_pref, None)
                .await
                .map(Some),
        }
    }

    async fn exec_autocommit_dml(
        self: &Arc<Self>,
        slug: &str,
        db: &str,
        plan: DistributedPlan,
    ) -> DbResult<ExecutionOutput> {
        if let DistributedPlan::DistributedDml {
            meta,
            targets,
            pk_logical_key: Some(lk),
            sql,
            params,
            ..
        } = &plan
            && targets.len() == 1
            && !meta.schema.indexes.iter().any(|i| i.is_global)
        {
            let (aff, cts) = self
                .run_1pc_with_retry(
                    meta,
                    &targets[0].cell_id,
                    None,
                    lk.clone(),
                    targets[0].partition_id,
                    meta.partition_epoch,
                    DistWriteOp::SqlStatements(vec![(sql.clone(), params.clone())]),
                )
                .await?;
            return Ok(ExecutionOutput::affected(aff.into_iter().sum(), None, cts));
        }
        let (sts, mut staged) = (self.tso.allocate().await?.as_u64(), BTreeMap::new());
        let mut out = self
            .stage_plan_into_map(slug, db, sts, plan, &mut staged)
            .await?;
        out.lsn = self.commit_staged_mutations(slug, sts, staged).await?;
        Ok(out)
    }

    async fn fanout_rows(
        &self,
        meta: &Arc<GlobalTableMeta>,
        targets: &[PartitionPlacement],
        read_ts: u64,
        primary_only: bool,
        sl: &SortLimit,
        mk: impl Fn(&str) -> DistReadOp,
    ) -> DbResult<ExecutionOutput> {
        let resps = try_join_all(dedup_cells(targets).into_iter().map(|cid| {
            let (m, op) = (meta.clone(), mk(&cid));
            async move {
                self.partial_read_retry(&m, &cid, read_ts, primary_only, op)
                    .await
            }
        }))
        .await?;
        let (cols, mut rows) = collect_row_resps(resps);
        sort_and_slice_named(&cols, &mut rows, sl);
        Ok(rows_out(cols, rows, read_ts))
    }

    async fn execute_read_plan(
        self: &Arc<Self>,
        slug: &str,
        plan: DistributedPlan,
        explicit_ts: Option<Lsn>,
        read_pref: ReadPreference,
        tx_staged: Option<&StagedMap>,
    ) -> DbResult<ExecutionOutput> {
        let read_ts = match explicit_ts {
            Some(ts) => ts,
            None => self.tso.allocate().await?.as_u64(),
        };
        let primary_only = read_pref == ReadPreference::Primary || tx_staged.is_some();
        match plan {
            DistributedPlan::TwoStageAgg {
                meta,
                targets,
                partial_plan,
            } => {
                self.partial_agg_total.fetch_add(1, Ordering::Relaxed);
                let batches = try_join_all(dedup_cells(&targets).into_iter().map(|cid| {
                    let (m, pp) = (meta.clone(), partial_plan.clone());
                    async move {
                        match self
                            .partial_read_retry(
                                &m,
                                &cid,
                                read_ts,
                                primary_only,
                                DistReadOp::PartialAgg(m.schema.name.clone(), pp),
                            )
                            .await?
                        {
                            DistRpcResp::PartialAgg(b) => Ok(b),
                            _ => Err(DbError::Internal("expected PartialAgg".into())),
                        }
                    }
                }))
                .await?;
                merge_partial_agg_batches(&partial_plan, batches, read_ts)
            }
            DistributedPlan::DistributedSelect {
                meta,
                targets,
                sql,
                params,
                sl,
            } => {
                if targets.is_empty() {
                    return Ok(rows_out(
                        meta.schema
                            .visible_columns()
                            .into_iter()
                            .map(|(_, c)| col_m(&c.name, &c.data_type.to_string()))
                            .collect(),
                        Vec::new(),
                        read_ts,
                    ));
                }
                self.fanout_rows(&meta, &targets, read_ts, primary_only, &sl, |cid| {
                    DistReadOp::Select(
                        meta.schema.name.clone(),
                        sql.clone(),
                        params.clone(),
                        tx_staged.map_or_else(Vec::new, |st| {
                            Self::collect_overlay(st, &meta.db_name, &meta.schema.name, cid)
                        }),
                    )
                })
                .await
            }
            DistributedPlan::DistributedJoin {
                left_meta,
                right_meta,
                right_unpart,
                targets,
                left_alias,
                right_alias,
                left_join_col,
                right_join_col,
                join_type,
                sql,
                params,
                sl,
                colocated,
            } => {
                if colocated && let Some(ref rm) = right_meta {
                    return self
                        .fanout_rows(&left_meta, &targets, read_ts, primary_only, &sl, |_| {
                            DistReadOp::ColocatedJoin(
                                left_meta.schema.name.clone(),
                                rm.schema.name.clone(),
                                sql.clone(),
                                params.clone(),
                            )
                        })
                        .await;
                }
                let (lc, lr) = self
                    .scan_entire_table(&left_meta, read_ts, primary_only)
                    .await?;
                let (rc, rr) = if let Some(ref rm) = right_meta {
                    self.scan_entire_table(rm, read_ts, primary_only).await?
                } else if let Some((rdb, rtbl)) = right_unpart {
                    self.fetch_unpart_rows(slug, &rdb, &rtbl).await?
                } else {
                    return Err(DbError::Internal("ShuffleJoin missing right".into()));
                };
                let l_ki = lc
                    .iter()
                    .position(|c| c.name.eq_ignore_ascii_case(&left_join_col))
                    .ok_or(DbError::ColumnNotFound(left_join_col))?;
                let r_ki = rc
                    .iter()
                    .position(|c| c.name.eq_ignore_ascii_case(&right_join_col))
                    .ok_or(DbError::ColumnNotFound(right_join_col))?;
                let mut out = execute_hash_join(
                    &left_alias,
                    &lc,
                    &lr,
                    l_ki,
                    &right_alias,
                    &rc,
                    &rr,
                    r_ki,
                    join_type == ShuffleJoinType::Left,
                    &sql,
                    &params,
                    read_ts,
                )?;
                sort_and_slice_named(&out.columns, &mut out.rows, &sl);
                Ok(out)
            }
            _ => Err(DbError::Internal("expected read plan".into())),
        }
    }

    async fn partial_read_retry(
        &self,
        meta: &GlobalTableMeta,
        cid: &str,
        read_ts: u64,
        primary_only: bool,
        op: DistReadOp,
    ) -> DbResult<DistRpcResp> {
        let mut force_p = primary_only;
        for _ in 0..=MAX_READ_RETRIES {
            let (url, rep) = self.pick_read_url(cid, read_ts, force_p)?;
            match self
                .rpc_url(
                    &url,
                    &DistRpcReq::PartialRead(
                        meta.tenant_slug.clone(),
                        meta.db_name.clone(),
                        read_ts,
                        if rep { 10 } else { 0 },
                        op.clone(),
                    ),
                )
                .await
            {
                Ok(r) => return Ok(r),
                Err(DbError::ReplicaStale { .. }) if rep => force_p = true,
                Err(DbError::KeyLocked {
                    primary_key_hex,
                    primary_partition,
                    start_ts,
                    ..
                }) => match self
                    .resolve_encountered_lock(
                        meta,
                        &primary_key_hex,
                        primary_partition,
                        start_ts,
                        read_ts,
                        Some(cid),
                    )
                    .await
                {
                    Ok(())
                    | Err(DbError::TransactionAborted(_))
                    | Err(DbError::WriteConflict(_)) => {}
                    Err(e) => return Err(e),
                },
                Err(e) => return Err(e),
            }
        }
        Err(DbError::LockWaitTimeout)
    }

    async fn scan_entire_table(
        &self,
        meta: &GlobalTableMeta,
        read_ts: u64,
        primary_only: bool,
    ) -> DbResult<(Vec<ColumnMeta>, Vec<Row>)> {
        let cells = meta
            .schema
            .partition
            .as_ref()
            .ok_or_else(|| DbError::Internal("missing partition spec".into()))?
            .distinct_cell_ids();
        let resps = try_join_all(cells.into_iter().map(|cid| {
            let m = meta.clone();
            async move {
                self.partial_read_retry(
                    &m,
                    &cid,
                    read_ts,
                    primary_only,
                    DistReadOp::ScanAllRows(m.schema.name.clone()),
                )
                .await
            }
        }))
        .await?;
        Ok(collect_row_resps(resps))
    }

    /// SEC-V20-1 + STAB-V20-4: Fetch unpartitioned join table via authenticated internal binary RPC.
    async fn fetch_unpart_rows(
        &self,
        slug: &str,
        db: &str,
        tbl: &str,
    ) -> DbResult<(Vec<ColumnMeta>, Vec<Row>)> {
        let base = self.directory.resolve_cell(slug).primary().url.clone();
        match self
            .rpc_url(
                &base,
                &DistRpcReq::PartialRead(
                    slug.into(),
                    db.into(),
                    0,
                    0,
                    DistReadOp::ScanUnpartTable(tbl.into()),
                ),
            )
            .await?
        {
            DistRpcResp::Rows(cols, rows) => Ok((cols, rows)),
            _ => Err(DbError::Internal(
                "expected Rows from ScanUnpartTable".into(),
            )),
        }
    }

    async fn broadcast_schema(
        &self,
        cells: &[String],
        t: &str,
        db: &str,
        s: &TableSchema,
    ) -> DbResult<()> {
        let _ = self
            .broadcast_rpc(
                cells,
                &DistRpcReq::SyncSchema(t.into(), db.into(), s.clone()),
            )
            .await?;
        Ok(())
    }

    async fn exec_create_part_table(
        &self,
        slug: &str,
        db: &str,
        tbl: &str,
        base_sql: &str,
        part: simpledb_sql::ParsedPartitionClause,
        if_ne: bool,
    ) -> DbResult<ExecutionOutput> {
        if let Some(ex) = self.catalog.get_cached(slug, db, tbl) {
            return if if_ne {
                Ok(ddl_ok(ex.schema_version))
            } else {
                Err(DbError::TableExists(tbl.into()))
            };
        }
        let (cells, gid) = (
            self.cell_ids(),
            self.catalog.store().alloc_global_table_id().await?,
        );
        let spec = match part.kind {
            ParsedPartitionKind::Hash {
                columns,
                algo,
                num_partitions,
            } => PartitionSpec::new_hash(columns, algo, num_partitions, &cells)?,
            ParsedPartitionKind::Key {
                columns,
                num_partitions,
            } => PartitionSpec::new_key(columns, num_partitions, &cells)?,
            ParsedPartitionKind::Range { column, ranges } => {
                let mut defs = Vec::with_capacity(ranges.len());
                for (name, bopt) in ranges {
                    let b = bopt
                        .map(|bs| {
                            let e = simpledb_sql::row_io::parse_single_expr(&bs)?;
                            simpledb_sql::expr::eval_expr(
                                &e,
                                &[],
                                &simpledb_sql::expr::RowScope::default(),
                            )
                        })
                        .transpose()?;
                    defs.push((name, b));
                }
                PartitionSpec::new_range(column, defs, &cells)?
            }
        };
        if cells.is_empty() {
            return Err(DbError::Storage("no cells registered".into()));
        }
        let DistRpcResp::Created(tenant_id, db_id, schema) = self
            .rpc_cell(
                &cells[0],
                &DistRpcReq::CreatePartitionedTable(
                    TableTarget::new(slug, db, tbl),
                    base_sql.into(),
                    gid,
                    spec,
                    part.partition_group,
                ),
            )
            .await?
        else {
            return Err(DbError::Internal("expected Created".into()));
        };
        let finalize: DbResult<Arc<GlobalTableMeta>> = async {
            if cells.len() > 1 {
                self.broadcast_schema(&cells[1..], slug, db, &schema)
                    .await?;
            }
            self.catalog
                .upsert_and_cache(GlobalTableMeta {
                    tenant_slug: slug.into(),
                    tenant_id,
                    db_name: db.into(),
                    db_id,
                    partition_epoch: schema.partition.as_ref().map_or(1, |p| p.epoch),
                    schema,
                    schema_version: 0,
                    updated_at_ms: now_unix_ms(),
                })
                .await
        }
        .await;
        match finalize {
            Ok(saved) => Ok(ddl_ok(saved.schema_version)),
            Err(err) => {
                // STAB-V20-4: Best-effort cleanup of partially created local tables so retries never fail with TableExists.
                let _ = self
                    .broadcast_rpc(
                        &cells,
                        &DistRpcReq::DropTable(TableTarget::new(slug, db, tbl), true),
                    )
                    .await;
                Err(err)
            }
        }
    }

    async fn exec_drop_part_table(&self, meta: &GlobalTableMeta) -> DbResult<ExecutionOutput> {
        let mut drop_list = vec![meta.schema.name.clone()];
        drop_list.extend(
            meta.schema
                .indexes
                .iter()
                .filter(|i| i.is_global)
                .map(|i| Self::global_index_table_name(meta.schema.table_id, &i.name)),
        );
        let cells = self.cell_ids();
        for tbl in &drop_list {
            let _ = self
                .broadcast_rpc(
                    &cells,
                    &DistRpcReq::DropTable(
                        TableTarget::new(&meta.tenant_slug, &meta.db_name, tbl),
                        true,
                    ),
                )
                .await?;
            let _ = self
                .catalog
                .delete_and_evict(&meta.tenant_slug, &meta.db_name, tbl)
                .await?;
        }
        Ok(ddl_ok(self.catalog.cached_version()))
    }

    async fn exec_zero_copy_split(
        &self,
        meta: &GlobalTableMeta,
        target_part: &str,
        split_at: Datum,
        left: String,
        right: String,
        target_cell: Option<String>,
    ) -> DbResult<ExecutionOutput> {
        let mut upd = meta.schema.clone();
        let spec = upd
            .partition
            .as_mut()
            .ok_or_else(|| DbError::SemanticError("not partitioned".into()))?;
        let src_pl = spec
            .placement_by_name(target_part)
            .ok_or_else(|| DbError::SemanticError(format!("partition '{target_part}' not found")))?
            .clone();
        let cells = self.cell_ids();
        let dst = target_cell.unwrap_or_else(|| {
            cells
                .iter()
                .find(|c| c.as_str() != src_pl.cell_id)
                .cloned()
                .unwrap_or_else(|| src_pl.cell_id.clone())
        });
        let (ci, col_def, orig_ub) = match &spec.strategy {
            simpledb_catalog::PartitionStrategy::Range { column, ranges } => {
                let ci = meta
                    .schema
                    .column_index(column)
                    .ok_or_else(|| DbError::ColumnNotFound(column.clone()))?;
                (
                    ci,
                    meta.schema.columns[ci].clone(),
                    ranges
                        .iter()
                        .find(|r| r.name.eq_ignore_ascii_case(target_part))
                        .and_then(|r| r.upper_bound.clone()),
                )
            }
            _ => return Err(DbError::Unsupported("SPLIT requires RANGE".into())),
        };
        let split_c = simpledb_sql::row_io::cast_column(&split_at, &col_def)?;
        let _ =
            spec.split_range_partition(target_part, split_c.clone(), left, right, dst.clone())?;
        let (new_epoch, is_lead) = (
            spec.epoch,
            meta.schema.pk_col_indices().first() == Some(&ci),
        );
        let enc_wk = |v: &Datum| {
            let mut b = bytes::BytesMut::with_capacity(16);
            encode_datum_memcomparable(v, &mut b);
            simpledb_common::codec::encode_mvcc_write_key(
                meta.tenant_id,
                meta.schema.table_id,
                &encode_mvcc_row_logical_key(&b),
                u64::MAX,
            )
        };
        let (rcs, rce) = if is_lead {
            (Some(enc_wk(&split_c)), orig_ub.as_ref().map(enc_wk))
        } else {
            (None, None)
        };
        let sid = format!("split_{}_{}", meta.schema.table_id, uuid::Uuid::new_v4());
        let DistRpcResp::SplitSnap(desc) = self
            .rpc_cell(
                &src_pl.cell_id,
                &DistRpcReq::SplitExportSnap(
                    sid.clone(),
                    meta_target(meta),
                    rcs.clone(),
                    rce.clone(),
                ),
            )
            .await?
        else {
            return Err(DbError::Internal("expected SplitSnap".into()));
        };
        let ref_ids: Vec<String> = desc
            .shared_ssts
            .iter()
            .map(|sst| format!("{sid}:{}", sst.id))
            .collect();
        for rid in &ref_ids {
            let _ = self
                .catalog
                .store()
                .add_s3_sst_ref(rid, &src_pl.cell_id)
                .await;
            let _ = self.catalog.store().add_s3_sst_ref(rid, &dst).await;
        }
        let mut caught = desc.cutover_lsn;
        if dst != src_pl.cell_id {
            let prep = async {
                self.rpc_cell(&dst, &DistRpcReq::SplitInstallSnap(desc))
                    .await?;
                self.transfer_delta(
                    meta,
                    &sid,
                    &src_pl.cell_id,
                    &dst,
                    caught,
                    rcs.clone(),
                    rce.clone(),
                )
                .await
            }
            .await;
            match prep {
                Ok(c) => caught = c,
                Err(err) => {
                    for rid in &ref_ids {
                        let _ = self.catalog.store().remove_s3_sst_ref(rid, &dst).await;
                    }
                    return Err(err);
                }
            }
        }
        let (tbl_esc, col_esc) = (esc_id(&meta.schema.name), esc_id(&col_def.name));
        // BUG-V20-18: Fence source epoch FIRST, catch up post-fence delta, cut over catalog, THEN prune source!
        self.broadcast_schema(
            &[src_pl.cell_id.clone()],
            &meta.tenant_slug,
            &meta.db_name,
            &upd,
        )
        .await?;
        if dst != src_pl.cell_id {
            let _ = self
                .transfer_delta(meta, &sid, &src_pl.cell_id, &dst, caught, rcs, rce)
                .await?;
            if !is_lead {
                self.prune_cell(
                    meta,
                    &dst,
                    src_pl.partition_id,
                    format!("DELETE FROM `{tbl_esc}` WHERE `{col_esc}` < ?"),
                    vec![split_c.clone()],
                )
                .await?;
            }
        }
        let others: Vec<_> = cells.into_iter().filter(|c| c != &src_pl.cell_id).collect();
        if !others.is_empty() {
            self.broadcast_schema(&others, &meta.tenant_slug, &meta.db_name, &upd)
                .await?;
        }
        let mut nm = meta.clone();
        nm.schema = upd;
        nm.partition_epoch = new_epoch;
        let saved = self.catalog.upsert_and_cache(nm).await?;
        if dst != src_pl.cell_id {
            let (sql, ps) = match &orig_ub {
                Some(ub) => (
                    format!("DELETE FROM `{tbl_esc}` WHERE `{col_esc}` >= ? AND `{col_esc}` < ?"),
                    vec![split_c, ub.clone()],
                ),
                None => (
                    format!("DELETE FROM `{tbl_esc}` WHERE `{col_esc}` >= ?"),
                    vec![split_c],
                ),
            };
            self.prune_cell(meta, &src_pl.cell_id, src_pl.partition_id, sql, ps)
                .await?;
        }
        self.splits_total.fetch_add(1, Ordering::Relaxed);
        Ok(ddl_ok(saved.schema_version))
    }

    #[allow(clippy::too_many_arguments)]
    async fn transfer_delta(
        &self,
        meta: &GlobalTableMeta,
        sid: &str,
        src: &str,
        dst: &str,
        after: Lsn,
        cs: Option<Bytes>,
        ce: Option<Bytes>,
    ) -> DbResult<Lsn> {
        let DistRpcResp::SplitDelta(b) = self
            .rpc_cell(
                src,
                &DistRpcReq::SplitExportDelta(sid.into(), meta_target(meta), after, cs, ce),
            )
            .await?
        else {
            return Err(DbError::Internal("expected SplitDelta".into()));
        };
        let up = b.up_to_lsn;
        self.rpc_cell(dst, &DistRpcReq::SplitApplyDelta(b)).await?;
        Ok(up)
    }

    async fn prune_cell(
        &self,
        meta: &GlobalTableMeta,
        cid: &str,
        pid: u32,
        sql: String,
        params: Vec<Datum>,
    ) -> DbResult<()> {
        let _ = self
            .run_1pc_with_retry(
                meta,
                cid,
                None,
                Bytes::from_static(b"split_prune"),
                pid,
                0,
                DistWriteOp::SqlStatements(vec![(sql, params)]),
            )
            .await?;
        Ok(())
    }

    pub fn global_index_table_name(tid: u32, name: &str) -> String {
        format!("__gidx_{tid}_{}", name.to_ascii_lowercase())
    }

    async fn exec_create_global_index(
        self: &Arc<Self>,
        meta: &GlobalTableMeta,
        unique: bool,
        idx_name: &str,
        cols: &[String],
    ) -> DbResult<ExecutionOutput> {
        for c in cols {
            if meta.schema.column_index(c).is_none() {
                return Err(DbError::ColumnNotFound(c.clone()));
            }
        }
        if meta
            .schema
            .indexes
            .iter()
            .any(|i| i.name.eq_ignore_ascii_case(idx_name))
        {
            return Err(DbError::IndexExists(idx_name.into()));
        }
        let gtbl = Self::global_index_table_name(meta.schema.table_id, idx_name);
        let mut cdefs: Vec<_> = cols
            .iter()
            .map(|c| {
                let ci = meta
                    .schema
                    .column_index(c)
                    .ok_or_else(|| DbError::ColumnNotFound(c.clone()))?;
                let cd = &meta.schema.columns[ci];
                Ok::<_, DbError>(format!("`{}` {}", esc_id(&cd.name), cd.data_type))
            })
            .collect::<DbResult<_>>()?;
        cdefs.push(if unique {
            "`__base_pk` VARBINARY(255)".into()
        } else {
            "`__base_pk` VARBINARY(255) NOT NULL".into()
        });
        cdefs.push("`__base_part` INT NOT NULL".into());
        let mut pk: Vec<_> = cols.iter().map(|c| format!("`{}`", esc_id(c))).collect();
        if !unique {
            pk.push("`__base_pk`".into());
        }
        let base_sql = format!(
            "CREATE TABLE `{}` ({}, PRIMARY KEY ({}))",
            esc_id(&gtbl),
            cdefs.join(", "),
            pk.join(", ")
        );
        self.exec_create_part_table(
            &meta.tenant_slug,
            &meta.db_name,
            &gtbl,
            &base_sql,
            simpledb_sql::ParsedPartitionClause {
                kind: ParsedPartitionKind::Key {
                    columns: cols.to_vec(),
                    num_partitions: self.all_cells().len().max(1) as u32,
                },
                partition_group: None,
            },
            true,
        )
        .await?;
        let snap_ts = self.tso.allocate().await?.as_u64();
        let (_, base_rows) = self.scan_entire_table(meta, snap_ts, true).await?;
        let mut upd = meta.schema.clone();
        let idx_id = upd.next_index_id;
        upd.next_index_id += 1;
        upd.indexes.push(IndexDef {
            index_id: idx_id,
            name: idx_name.into(),
            columns: cols.to_vec(),
            is_unique: unique,
            is_global: true,
            kind: IndexKind::BTree,
            state: IndexState::Ready,
        });
        let mut cand = meta.clone();
        cand.schema = upd.clone();
        if !base_rows.is_empty() {
            let (ds, mut st) = (
                base_rows
                    .into_iter()
                    .map(|r| (None, Some(r)))
                    .collect::<Vec<_>>(),
                BTreeMap::new(),
            );
            let res = async {
                self.stage_global_index_deltas(
                    &meta.tenant_slug,
                    &meta.db_name,
                    &cand,
                    &ds,
                    snap_ts,
                    &mut st,
                )
                .await?;
                self.commit_staged_mutations(&meta.tenant_slug, snap_ts, st)
                    .await
            }
            .await;
            if let Err(err) = res {
                if let Some(gm) = self
                    .catalog
                    .get_cached(&meta.tenant_slug, &meta.db_name, &gtbl)
                {
                    let _ = self.exec_drop_part_table(&gm).await;
                }
                return Err(err);
            }
        }
        let saved = self.catalog.upsert_and_cache(cand).await?;
        self.broadcast_schema(&self.cell_ids(), &meta.tenant_slug, &meta.db_name, &upd)
            .await?;
        Ok(ddl_ok(saved.schema_version))
    }

    pub async fn stage_global_index_deltas(
        &self,
        slug: &str,
        db: &str,
        base: &GlobalTableMeta,
        deltas: &[(Option<Row>, Option<Row>)],
        sts: u64,
        staged: &mut StagedMap,
    ) -> DbResult<()> {
        let (bspec, pk_idx) = (
            base.schema
                .partition
                .as_ref()
                .ok_or_else(|| DbError::Internal("missing base partition spec".into()))?,
            base.schema.pk_col_indices(),
        );
        for idx in base.schema.indexes.iter().filter(|i| i.is_global) {
            let gtbl = Self::global_index_table_name(base.schema.table_id, &idx.name);
            let Some(gmeta) = self.catalog.get_cached(slug, db, &gtbl) else {
                continue;
            };
            let (gspec, mut per_p) = (
                gmeta.schema.partition.as_ref().ok_or_else(|| {
                    DbError::Internal("missing global index partition spec".into())
                })?,
                BTreeMap::<u32, Vec<Row>>::new(),
            );
            let build = |r: &Row| -> DbResult<(u32, Bytes, Row)> {
                let kvs: Vec<_> = idx
                    .columns
                    .iter()
                    .map(|c| {
                        let ci = base
                            .schema
                            .column_index(c)
                            .ok_or_else(|| DbError::ColumnNotFound(c.clone()))?;
                        Ok::<_, DbError>(r.get(ci).cloned().unwrap_or(Datum::Null))
                    })
                    .collect::<DbResult<_>>()?;
                let bpk = encode_pk_suffix(
                    &pk_idx
                        .iter()
                        .map(|&ci| r.get(ci).cloned().unwrap_or(Datum::Null))
                        .collect::<Vec<_>>(),
                );
                let (mut ir, mut gpk) = (kvs.clone(), kvs.clone());
                ir.push(Datum::Bytes(bpk.clone()));
                ir.push(Datum::Int64(bspec.route_row(&base.schema, r)? as i64));
                if !idx.is_unique {
                    gpk.push(Datum::Bytes(bpk));
                }
                Ok((
                    gspec.route_values(&kvs)?,
                    encode_mvcc_row_logical_key(&encode_pk_suffix(&gpk)),
                    ir,
                ))
            };
            for (or, nr) in deltas {
                let (oe, ne) = (
                    or.as_ref().map(&build).transpose()?,
                    nr.as_ref().map(&build).transpose()?,
                );
                if let (Some((_, ok, _)), Some((_, nk, _))) = (&oe, &ne)
                    && ok == nk
                {
                    continue;
                }
                if let Some((gp, olk, _)) = oe
                    && let Some(pl) = gspec.placement_for(gp)
                {
                    staged
                        .entry((db.into(), gtbl.clone(), gp, pl.cell_id.clone()))
                        .or_default()
                        .push(PercolatorMutation {
                            logical_key: olk,
                            kind: MutationKind::Delete,
                        });
                }
                if let Some((gp, _, ir)) = ne {
                    per_p.entry(gp).or_default().push(ir);
                }
            }
            if !per_p.is_empty() {
                Box::pin(self.stage_plan_into_map(
                    slug,
                    db,
                    sts,
                    DistributedPlan::DistributedInsert {
                        meta: gmeta,
                        per_partition_rows: per_p,
                        ignore: false,
                    },
                    staged,
                ))
                .await?;
            }
        }
        Ok(())
    }
}

fn esc_id(s: &str) -> String {
    s.replace('`', "``")
}
fn col_m(n: &str, t: &str) -> ColumnMeta {
    ColumnMeta {
        name: n.into(),
        data_type: t.into(),
    }
}
fn ddl_ok(ver: Lsn) -> ExecutionOutput {
    ExecutionOutput {
        executed_ddl: true,
        ..ExecutionOutput::empty_ok(ver)
    }
}
fn dedup_cells(ts: &[PartitionPlacement]) -> Vec<String> {
    let mut o = Vec::new();
    for t in ts {
        if !o.contains(&t.cell_id) {
            o.push(t.cell_id.clone());
        }
    }
    o
}
fn collect_row_resps(rs: Vec<DistRpcResp>) -> (Vec<ColumnMeta>, Vec<Row>) {
    let (mut c, mut rows) = (Vec::new(), Vec::new());
    for r in rs {
        if let DistRpcResp::Rows(cs, rs) = r {
            if c.is_empty() {
                c = cs;
            }
            rows.extend(rs);
        }
    }
    (c, rows)
}
fn sort_and_slice_named(cols: &[ColumnMeta], rows: &mut Vec<Row>, sl: &SortLimit) {
    let ord: Vec<_> = sl
        .order_by
        .iter()
        .filter_map(|(n, d)| {
            cols.iter()
                .position(|c| c.name.eq_ignore_ascii_case(n))
                .map(|i| (i, *d))
        })
        .collect();
    sort_and_slice_by_indices(rows, &ord, sl.offset, sl.limit);
}
fn rows_out(columns: Vec<ColumnMeta>, rows: Vec<Row>, lsn: Lsn) -> ExecutionOutput {
    ExecutionOutput {
        columns,
        rows,
        rows_affected: 0,
        last_insert_id: None,
        lsn,
        new_database: None,
        executed_ddl: false,
        results: Vec::new(),
    }
}
fn show_partitions_out(meta: &GlobalTableMeta) -> ExecutionOutput {
    let cols = vec![
        col_m("partition_id", "INT"),
        col_m("partition_name", "VARCHAR"),
        col_m("cell_id", "VARCHAR"),
        col_m("state", "VARCHAR"),
        col_m("epoch", "BIGINT"),
    ];
    let rows = meta.schema.partition.as_ref().map_or_else(Vec::new, |s| {
        s.placements
            .iter()
            .map(|p| {
                vec![
                    Datum::Int64(p.partition_id as i64),
                    Datum::String(p.name.clone()),
                    Datum::String(p.cell_id.clone()),
                    Datum::String(format!("{:?}", p.state)),
                    Datum::Int64(s.epoch as i64),
                ]
            })
            .collect()
    });
    rows_out(cols, rows, meta.schema_version)
}
