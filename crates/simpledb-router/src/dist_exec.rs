//! Distributed SQL execution: DDL, two-stage agg, pruned reads, joins, splits, global indexes.
use crate::dist_txn::{DistributedRuntime, GLOBAL_TX_PREFIX, StagedMap, meta_target};
use crate::{conflict_err, cor_err, int_err, sem_err, sto_err, unsup_err};
use bytes::Bytes;
use futures::stream::{self, StreamExt, TryStreamExt};
use simpledb_catalog::{GlobalTableMeta, IndexDef, IndexKind, IndexState};
use simpledb_catalog::{PartitionPlacement, PartitionSpec, PartitionStrategy};
use simpledb_common::codec::{encode_mvcc_row_logical_key, encode_pk_suffix};
use simpledb_common::{Collation, ColumnMeta, DataType, Datum, DbError, DbResult};
use simpledb_common::{IsolationLevel, Lsn, Privilege, ReadPreference, Row};
use simpledb_common::{TenantContext, now_unix_ms};
use simpledb_server::dist_control::Control;
use simpledb_server::internal_dist::wire::{DistReadOp, DistRpcReq, DistRpcResp};
use simpledb_server::internal_dist::wire::{DistWriteOp, TableTarget};
use simpledb_sql::dist_cell::{execute_hash_join_collated, sort_and_slice_collated_nf};
use simpledb_sql::{DistributedPlan, ExecutionOutput, ParsedPartitionClause, ParsedPartitionKind};
use simpledb_sql::{ShuffleJoinType, SortLimit, dist_plan, expr, partial_agg};
use simpledb_sql::{plan_distributed_sql, row_io};
use simpledb_storage::{MutationKind, PercolatorMutation};
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::Ordering;

const MAX_READ_RETRIES: usize = 6;
const MAX_FANOUT_CONCURRENCY: usize = 16;
const MAX_FANOUT_ROWS: usize = 1_000_000;
const MAX_FANOUT_BYTES: u64 = 64 * 1024 * 1024;

async fn collect_bounded_rows<Fut>(futs: Vec<Fut>) -> DbResult<(Vec<ColumnMeta>, Vec<Row>)>
where
    Fut: std::future::Future<Output = DbResult<DistRpcResp>>,
{
    let mut st = stream::iter(futs).buffer_unordered(MAX_FANOUT_CONCURRENCY);
    let (mut cols, mut rows, mut bytes) = (Vec::new(), Vec::new(), 0u64);
    while let Some(resp) = st.next().await {
        if let DistRpcResp::Rows(cs, rs) = resp? {
            if cols.is_empty() {
                cols = cs;
            }
            bail_if!(
                rows.len().saturating_add(rs.len()) > MAX_FANOUT_ROWS,
                DbError::QueryLimitExceeded(format!(
                    "distributed query exceeded row limit ({MAX_FANOUT_ROWS})"
                ))
            );
            for r in rs {
                bytes = bytes.saturating_add(simpledb_sql::qos::approx_row_bytes(&r));
                bail_if!(
                    bytes > MAX_FANOUT_BYTES,
                    DbError::QueryLimitExceeded(format!(
                        "distributed query exceeded memory limit ({MAX_FANOUT_BYTES} bytes)"
                    ))
                );
                rows.push(r);
            }
        }
    }
    Ok((cols, rows))
}

fns! {
    /// R2-SEC-1: Enforce fine-grained table/database RBAC & read-only checks for EVERY distributed plan.
    pub fn check_plan_rbac(ctx: &TenantContext, plan: &DistributedPlan) -> DbResult<()> {
        let chk = |db: &str, tbl: &str, p| ctx.check_privilege(db, Some(tbl), p);
        match plan {
            DistributedPlan::CreatePartitionedTable { db, table_name, .. } => chk(db, table_name, Privilege::Ddl),
            DistributedPlan::DropPartitionedTable { meta, .. } | DistributedPlan::CreateGlobalIndex { meta, .. } | DistributedPlan::SplitPartition { meta, .. } => chk(&meta.db_name, &meta.schema.name, Privilege::Ddl),
            DistributedPlan::DistributedInsert { meta, .. } => chk(&meta.db_name, &meta.schema.name, Privilege::Insert),
            DistributedPlan::DistributedDml { meta, is_delete, .. } => chk(&meta.db_name, &meta.schema.name, if *is_delete { Privilege::Delete } else { Privilege::Update }),
            DistributedPlan::ShowPartitions { meta } | DistributedPlan::DistributedSelect { meta, .. } | DistributedPlan::TwoStageAgg { meta, .. } => chk(&meta.db_name, &meta.schema.name, Privilege::Select),
            DistributedPlan::DistributedJoin { left_meta, right_meta, right_unpart, .. } => {
                chk(&left_meta.db_name, &left_meta.schema.name, Privilege::Select)?;
                if let Some(rm) = right_meta { chk(&rm.db_name, &rm.schema.name, Privilege::Select) }
                else if let Some((rdb, rtbl)) = right_unpart { chk(rdb, rtbl, Privilege::Select) } else { Ok(()) }
            }
            DistributedPlan::ExplainDistributed { referenced_tables, .. } => referenced_tables.iter().try_for_each(|(db, tbl)| chk(db, tbl, Privilege::Select)),
        }
    }
    fn esc_id(s: &str) -> String { s.replace('`', "``") }
    fn col_m(n: &str, t: &str) -> ColumnMeta { ColumnMeta { name: n.into(), data_type: t.into() } }
    fn ddl_ok(ver: Lsn) -> ExecutionOutput { ExecutionOutput { executed_ddl: true, ..ExecutionOutput::empty_ok(ver) } }
    fn rows_out(columns: Vec<ColumnMeta>, rows: Vec<Row>, lsn: Lsn) -> ExecutionOutput { ExecutionOutput { columns, rows, ..ExecutionOutput::empty_ok(lsn) } }
    fn dedup_cells(ts: &[PartitionPlacement]) -> Vec<String> { let mut o = Vec::new(); for t in ts { if !o.contains(&t.cell_id) { o.push(t.cell_id.clone()); } } o }
    fn indexed_row(base: &GlobalTableMeta, idx: &IndexDef, r: &Row) -> bool {
        idx.columns.iter().all(|c| base.schema.column_index(c).and_then(|i| r.get(i)).is_some_and(|v| !matches!(v, Datum::Null)))
    }
    fn global_index_row(base: &GlobalTableMeta, idx: &IndexDef, gspec: &PartitionSpec, r: &Row) -> DbResult<(u32, Bytes, Row)> {
        let bspec = base.schema.partition.as_ref().ok_or_else(|| int_err("missing base partition spec"))?;
        let kvs: Vec<_> = idx.columns.iter().map(|c| {
            let ci = base.schema.column_index(c).ok_or_else(|| DbError::ColumnNotFound(c.clone()))?;
            let (col, v) = (&base.schema.columns[ci], r.get(ci).unwrap_or(&Datum::Null));
            Ok::<_, DbError>(if matches!(col.data_type, DataType::Enum(_)) { v.clone() } else { expr::normalize_datum_for_collation(v, col.collation) })
        }).collect::<DbResult<_>>()?;
        let bpk = row_io::encode_table_pk_suffix(&base.schema, r);
        let (mut ir, mut gpk) = (kvs.clone(), kvs.clone());
        ir.push(Datum::Bytes(bpk.clone()));
        ir.push(Datum::Int64(dist_plan::route_row(&base.schema, bspec, r)? as i64));
        when!(!idx.is_unique => gpk.push(Datum::Bytes(bpk)));
        Ok((gspec.route_values(&kvs)?, encode_mvcc_row_logical_key(&encode_pk_suffix(&gpk)), ir))
    }
    fn sort_and_slice_named(cols: &mut Vec<ColumnMeta>, rows: &mut Vec<Row>, sl: &SortLimit) -> DbResult<()> {
        let vis = cols.len().checked_sub(sl.hidden).ok_or_else(|| int_err("missing distributed sort keys"))?;
        if sl.distinct {
            let mut seen = HashSet::new();
            rows.retain(|row| {
                let key: Vec<_> = row[..vis].iter().enumerate().map(|(i, v)| expr::EqKey::from_datum(v, sl.collations.get(i).copied().unwrap_or(Collation::Utf8mb4Bin))).collect();
                seen.insert(key)
            });
        }
        let ord = sl.order_by.iter().enumerate().map(|(i, (name, desc))| {
            let col = if sl.hidden > 0 { vis + i } else { cols.iter().position(|c| c.name.eq_ignore_ascii_case(name)).ok_or_else(|| DbError::ColumnNotFound(name.clone()))? };
            Ok((col, *desc, sl.nulls_first.get(i).copied().flatten()))
        }).collect::<DbResult<Vec<_>>>()?;
        sort_and_slice_collated_nf(rows, &ord, sl.offset, sl.limit, &sl.collations);
        cols.truncate(vis);
        for row in rows { row.truncate(vis); }
        Ok(())
    }
    fn show_partitions_out(meta: &GlobalTableMeta) -> ExecutionOutput {
        let cols = vec![col_m("partition_id", "INT"), col_m("partition_name", "VARCHAR"), col_m("cell_id", "VARCHAR"), col_m("state", "VARCHAR"), col_m("epoch", "BIGINT")];
        let rows = meta.schema.partition.as_ref().map_or_else(Vec::new, |s| {
            s.placements.iter().map(|p| vec![Datum::Int64(p.partition_id as i64), Datum::String(p.name.clone()), Datum::String(p.cell_id.clone()), Datum::String(format!("{:?}", p.state)), Datum::Int64(s.epoch as i64)]).collect()
        });
        rows_out(cols, rows, meta.schema_version)
    }
    fn build_gidx_ddl(meta: &GlobalTableMeta, unique: bool, idx_name: &str, cols: &[String], ncells: usize) -> DbResult<(String, String, ParsedPartitionClause)> {
        let mut cdefs: Vec<_> = cols.iter().map(|c| {
            let ci = meta.schema.column_index(c).ok_or_else(|| DbError::ColumnNotFound(c.clone()))?;
            let cd = &meta.schema.columns[ci];
            let coll = if matches!(cd.data_type, DataType::Varchar(_) | DataType::Text | DataType::Enum(_)) { " COLLATE utf8mb4_0900_bin" } else { "" };
            Ok::<_, DbError>(format!("`{}` {}{coll}", esc_id(&cd.name), cd.data_type))
        }).collect::<DbResult<_>>()?;
        cdefs.extend([(if unique { "`__base_pk` VARBINARY(255)" } else { "`__base_pk` VARBINARY(255) NOT NULL" }).into(), "`__base_part` INT NOT NULL".into()]);
        let mut pk: Vec<_> = cols.iter().map(|c| format!("`{}`", esc_id(c))).collect();
        when!(!unique => pk.push("`__base_pk`".into()));
        let gtbl = DistributedRuntime::global_index_table_name(meta.schema.table_id, idx_name);
        let sql = format!("CREATE TABLE `{}` ({}, PRIMARY KEY ({}))", esc_id(&gtbl), cdefs.join(", "), pk.join(", "));
        let part = ParsedPartitionClause { kind: ParsedPartitionKind::Key { columns: cols.to_vec(), num_partitions: ncells.max(1) as u32 }, partition_group: None };
        Ok((gtbl, sql, part))
    }
    fn mk_global_meta(slug: &str, db: &str, tenant_id: u64, db_id: u32, schema: simpledb_catalog::TableSchema) -> GlobalTableMeta {
        GlobalTableMeta { tenant_slug: slug.into(), tenant_id, db_name: db.into(), db_id, partition_epoch: schema.partition.as_ref().map_or(1, |p| p.epoch), schema, schema_version: 0, updated_at_ms: now_unix_ms() }
    }
    fn mk_index_def(index_id: u32, name: &str, columns: &[String], is_unique: bool) -> IndexDef {
        IndexDef { index_id, name: name.into(), columns: columns.to_vec(), is_unique, is_global: true, kind: IndexKind::BTree, state: IndexState::Ready }
    }
    fn mk_del_mut(logical_key: Bytes) -> PercolatorMutation { PercolatorMutation { logical_key, kind: MutationKind::Delete } }
    fn mk_ins_plan(meta: Arc<GlobalTableMeta>, per_partition_rows: Vec<(u32, Row)>) -> DistributedPlan { DistributedPlan::DistributedInsert { meta, per_partition_rows, ignore: false } }
    fn build_part_spec(part: ParsedPartitionKind, cells: &[String]) -> DbResult<PartitionSpec> {
        match part {
            ParsedPartitionKind::Hash { columns, algo, num_partitions } => PartitionSpec::new_hash(columns, algo, num_partitions, cells),
            ParsedPartitionKind::Key { columns, num_partitions } => PartitionSpec::new_key(columns, num_partitions, cells),
            ParsedPartitionKind::Range { column, ranges } => {
                let defs = ranges.into_iter().map(|(name, bopt)| {
                    Ok::<_, DbError>((name, bopt.map(|bs| expr::eval_expr(&*row_io::parse_single_expr(&bs)?, &[], &expr::RowScope::default())).transpose()?))
                }).collect::<DbResult<Vec<_>>>()?;
                PartitionSpec::new_range_raw(column, defs, cells)
            }
        }
    }
    fn pruned_select_cols(s: &simpledb_catalog::TableSchema, sql: &str, hidden: usize) -> Vec<ColumnMeta> {
        use sqlparser::ast::{Expr as E, SelectItem as Si, SetExpr, Statement};
        fn bare(mut e: &E) -> Option<&str> { while let E::Nested(i) = e { e = i; } match e { E::Identifier(i) => Some(i.value.as_str()), E::CompoundIdentifier(v) => v.last().map(|i| i.value.as_str()), _ => None } }
        let vis = || s.visible_columns().into_iter().map(|(_, c)| col_m(&c.name, &c.data_type.to_string())).collect::<Vec<_>>();
        if let Ok(p) = simpledb_sql::parser::parse_mysql_sql(sql) && let Some(Statement::Query(q)) = p.statements.first() && let SetExpr::Select(sel) = q.body.as_ref() {
            let mut out = Vec::new();
            for it in &sel.projection[..sel.projection.len().saturating_sub(hidden)] {
                match it {
                    Si::Wildcard(_) | Si::QualifiedWildcard(_, _) => out.extend(vis()),
                    Si::ExprWithAlias { expr: e, alias } => out.push(col_m(&alias.value, &bare(e).and_then(|n| s.column_index(n)).map_or_else(|| "ANY".into(), |i| s.columns[i].data_type.to_string()))),
                    Si::UnnamedExpr(e) => out.push(bare(e).and_then(|n| s.column_index(n)).map_or_else(|| col_m(&bare(e).map_or_else(|| e.to_string(), str::to_owned), "ANY"), |i| col_m(&s.columns[i].name, &s.columns[i].data_type.to_string()))),
                    _ => return vis(),
                }
            }
            if !out.is_empty() { return out; }
        }
        vis()
    }
}

impl DistributedRuntime {
    fns! {
        pub(crate) fn cell_ids(&self) -> Vec<String> { self.all_cells().into_iter().map(|c| c.cell_id.clone()).collect() }
        pub(crate) fn is_cell_healthy(&self, cid: &str) -> bool { self.cell_pool(cid).is_ok_and(|p| p.primary().healthy.load(Ordering::Acquire)) }
        pub fn global_index_table_name(tid: u32, name: &str) -> String { format!("__gidx_{tid}_{}", name.to_ascii_lowercase()) }
        fn global_indexes(&self, m: &GlobalTableMeta) -> DbResult<Vec<Arc<GlobalTableMeta>>> {
            m.schema.indexes.iter().filter(|i| i.is_global).map(|idx| {
                let name = Self::global_index_table_name(m.schema.table_id, &idx.name);
                self.catalog.get_cached(&m.tenant_slug, &m.db_name, &name).ok_or(DbError::TableNotFound(name))
            }).collect()
        }
        fn replica_snapshot_ts(&self, plan: &DistributedPlan) -> Option<u64> {
            let mut cids = match plan {
                DistributedPlan::DistributedSelect { meta, targets, sl, .. } if !targets.is_empty() => {
                    let mut v = dedup_cells(targets);
                    if let Some((i, _)) = sl.index_read() && i.is_global && let Some(g) = self.catalog.get_cached(&meta.tenant_slug, &meta.db_name, &Self::global_index_table_name(meta.schema.table_id, &i.name)) && let Some(gp) = &g.schema.partition { v.extend(gp.distinct_cell_ids()); }
                    v
                }
                DistributedPlan::TwoStageAgg { targets, .. } | DistributedPlan::DistributedJoin { targets, colocated: true, right_meta: Some(_), .. } => dedup_cells(targets),
                DistributedPlan::DistributedJoin { left_meta, right_meta, .. } => left_meta.schema.partition.iter().chain(right_meta.as_deref().and_then(|m| m.schema.partition.as_ref())).flat_map(|p| p.distinct_cell_ids()).collect(),
                _ => return None,
            };
            cids.sort(); cids.dedup();
            (!cids.is_empty()).then(|| cids.iter().try_fold(u64::MAX, |acc, cid| self.cell_pool(cid).ok()?.snapshot().replicas.iter().filter(|r| r.healthy.load(Ordering::Acquire) && !r.draining.load(Ordering::Acquire)).map(|r| r.safe_ts.load(Ordering::Acquire)).max().map(|m| acc.min(m))))?
        }
    }
    afns! {
        #[allow(clippy::too_many_arguments)]
        pub async fn try_execute_query(self: &Arc<Self>, guard: &crate::control::Access, slug: &str, db: &str, sql: &str, params: &[Datum], tx_id: Option<&str>, as_of_lsn: Option<Lsn>, minimum: u64, read_pref: ReadPreference, auth_ctx: Option<&TenantContext>, key: Option<&crate::replay::ReplayKey>) -> DbResult<Option<ExecutionOutput>> {
            let Some(plan) = plan_distributed_sql(slug, db, sql, params, &self.catalog)? else {
                bail_if!(tx_id.is_some_and(|id| id.starts_with(GLOBAL_TX_PREFIX)), unsup_err("local statement in distributed transaction"));
                return Ok(None);
            };
            bail_if!(tx_id.is_some_and(|id| !id.starts_with(GLOBAL_TX_PREFIX)), unsup_err("distributed statement in local transaction"));
            let bad_hist = as_of_lsn.is_some() && matches!(plan, DistributedPlan::DistributedJoin { right_unpart: Some(_), .. });
            bail_if!(bad_hist, unsup_err("a local table cannot participate in a global historical snapshot"));
            if let Some(ctx) = auth_ctx { check_plan_rbac(ctx, &plan)?; }
            if let Some(tid) = tx_id && tid.starts_with(GLOBAL_TX_PREFIX) {
                let mut s = self.lock_owned_session(slug, auth_ctx.map(|c| c.principal.as_str()), tid, "access", false).await?;
                self.validate_session(&s)?;
                for (tdb, tbl) in plan.referenced_tables() {
                    let m = self.catalog.get_cached(slug, &tdb, &tbl).ok_or_else(|| unsup_err("mixed distributed and local tables"))?;
                    for t in std::iter::once(m.clone()).chain(self.global_indexes(&m)?) {
                        bail_if!(t.schema_version > s.catalog_version, conflict_err("table changed after transaction began"));
                        s.tables.insert((tdb.clone(), t.schema.name.clone()), t.schema_version);
                    }
                }
                self.tso.bootstrap.number(Control::Pin(tid.into(), s.start_ts)).await?;
                s.last_active_ms = now_unix_ms();
                let rc = s.isolation == IsolationLevel::ReadCommitted;
                let sts = if rc { self.tso.allocate().await?.as_u64() } else { s.start_ts };
                return match plan {
                    DistributedPlan::DistributedInsert { .. } | DistributedPlan::DistributedDml { .. } => {
                        bail_if!(s.read_only, DbError::ReadOnly);
                        let stmt = s.staged.statement(if rc { sts } else { 0 });
                        let out = self.stage_plan_into_map(slug, db, sts, plan, stmt.writes).await?;
                        stmt.accept();
                        s.write_ts = Some(s.write_ts.unwrap_or(sts));
                        Ok(Some(out))
                    }
                    rp => self.execute_read_plan(slug, rp, sts, read_pref, Some(&s.staged)).await.map(Some),
                };
            }
            if matches!(&plan, DistributedPlan::DropPartitionedTable { .. } | DistributedPlan::CreateGlobalIndex { .. } | DistributedPlan::SplitPartition { .. }) {
                let tables: Vec<_> = plan.referenced_tables().into_iter().filter_map(|(d, n)| self.catalog.get_cached(slug, &d, &n)).flat_map(|m| self.global_indexes(&m).unwrap_or_default().into_iter().chain([m])).collect();
                self.drain_prewrites(&tables).await?;
            }
            match plan {
                DistributedPlan::CreatePartitionedTable { db: edb, table_name, base_create_sql, parsed_partition, if_not_exists } => {
                    if let Some(ex) = self.catalog.get_cached(slug, &edb, &table_name) {
                        ret_if!(if_not_exists, Ok(Some(ddl_ok(ex.schema_version))));
                        return Err(DbError::TableExists(table_name));
                    }
                    let meta = self.draft_table((slug, &edb, &table_name), &base_create_sql, parsed_partition).await?;
                    let job = self.prepare_ddl(guard, [(&meta, false)]).await?;
                    self.publish_ddl(guard, &job, vec![meta]).await.map(|v| Some(ddl_ok(v)))
                }
                DistributedPlan::DropPartitionedTable { meta, .. } => {
                    let mut tables = vec![(*meta).clone()];
                    tables.extend(self.global_indexes(&meta)?.into_iter().map(|m| (*m).clone()));
                    let job = self.prepare_ddl(guard, tables.iter().map(|m| (m, true))).await?;
                    self.publish_ddl(guard, &job, vec![]).await.map(|v| Some(ddl_ok(v)))
                }
                DistributedPlan::CreateGlobalIndex { meta, unique, index_name, columns } => self.exec_create_global_index(guard, &meta, unique, &index_name, &columns).await.map(Some),
                DistributedPlan::SplitPartition { meta, target_partition, split_at, left_name, right_name, target_cell } => self.exec_generation_split(guard, &meta, (&target_partition, left_name, right_name, target_cell), split_at).await.map(Some),
                DistributedPlan::ShowPartitions { meta } => Ok(Some(show_partitions_out(&meta))),
                DistributedPlan::ExplainDistributed { plan_summary, .. } => {
                    let cols = vec![col_m("property", "VARCHAR"), col_m("value", "VARCHAR")];
                    let rows = plan_summary.into_iter().map(|(k, v)| vec![Datum::String(k), Datum::String(v)]).collect();
                    Ok(Some(rows_out(cols, rows, 0)))
                }
                DistributedPlan::DistributedInsert { .. } | DistributedPlan::DistributedDml { .. } => self.exec_autocommit_dml(slug, db, plan, key).await.map(Some),
                rp => {
                    let latest = self.tso.allocate().await?.as_u64();
                    let mut rts = (as_of_lsn.is_none() && read_pref == ReadPreference::Replica).then(|| self.replica_snapshot_ts(&rp)).flatten();
                    if let Some(mut v) = rts {
                        let floor = rp.referenced_tables().into_iter().filter_map(|(d, t)| self.catalog.get_cached(slug, &d, &t)?.schema.partition.as_ref().map(|p| p.readable_since)).fold(minimum.max(1), u64::max);
                        for _ in 0..7 {
                            if v >= floor || floor > latest { break; }
                            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                            match self.replica_snapshot_ts(&rp) { Some(n) => v = n, None => { rts = None; break; } }
                        }
                        rts = rts.and(Some(v).filter(|&t| t > 0));
                    }
                    let ts = as_of_lsn.or(rts.map(|t| t.min(latest))).unwrap_or(latest);
                    bail_if!(ts > latest || ts < minimum, DbError::ReplicaStale { local_lsn: ts.min(latest), required_lsn: minimum.max(ts) });
                    if as_of_lsn.is_some() || rts.is_some() { bail_if!(ts <= self.tso.bootstrap.number(Control::Gc(0)).await?, DbError::TransactionAborted("expired snapshot".into())); }
                    self.execute_read_plan(slug, rp, ts, read_pref, None).await.map(Some)
                }
            }
        }
        async fn exec_autocommit_dml(self: &Arc<Self>, slug: &str, db: &str, plan: DistributedPlan, key: Option<&crate::replay::ReplayKey>) -> DbResult<ExecutionOutput> {
            if key.is_none() && let DistributedPlan::DistributedDml { meta, targets, pk_logical_key: Some(lk), sql, params, .. } = &plan && targets.len() == 1 && !meta.schema.indexes.iter().any(|i| i.is_global) {
                let (op, pl) = (DistWriteOp::SqlStatements(vec![(sql.clone(), params.clone())]), &targets[0]);
                let (aff, cts) = self.run_1pc_with_retry(meta, &pl.cell_id, None, lk.clone(), pl.partition_id, meta.partition_epoch, op).await?;
                return Ok(ExecutionOutput::affected(aff.into_iter().sum(), None, cts));
            }
            let (sts, mut staged) = (self.tso.allocate().await?.as_u64(), StagedMap::new());
            if let Some(k) = key && let Some((ts, rows)) = k.lookup(self, slug, sts).await? { return Ok(ExecutionOutput::affected(rows[0], None, ts)); }
            let mut out = self.stage_plan_into_map(slug, db, sts, plan, &mut staged).await?;
            if let Some(k) = key { k.stage(self, &mut staged, &[out.rows_affected])?; }
            out.lsn = self.commit_staged_mutations(slug, sts, staged).await?;
            Ok(out)
        }
        #[allow(clippy::too_many_arguments)]
        async fn partial_read_retry(&self, meta: &GlobalTableMeta, extra_meta: Option<&GlobalTableMeta>, cid: &str, read_ts: u64, read_pref: ReadPreference, op: DistReadOp) -> DbResult<DistRpcResp> {
            let (mut force_p, mut busy) = (read_pref == ReadPreference::Primary, 0u64);
            for attempt in 0..=MAX_READ_RETRIES {
                let (target, rep) = self.pick_read_target(cid, read_ts, read_pref, force_p)?;
                let req = DistRpcReq::PartialRead(meta.tenant_slug.clone(), meta.db_name.clone(), read_ts, if rep { 10 } else { 0 }, op.clone());
                match self.rpc_url(&target.url, &req).await {
                    Ok(r) => return Ok(r),
                    Err(e @ (DbError::ServerBusy(_) | DbError::TransactionAborted(_) | DbError::ReplicaStale { .. } | DbError::WriteConflict(_) | DbError::StalePartitionEpoch { .. } | DbError::TableNotFound(_))) if rep && read_pref != ReadPreference::Replica && attempt < MAX_READ_RETRIES => {
                        when!(matches!(e, DbError::ServerBusy(_)) => target.healthy.store(false, Ordering::Release));
                        force_p = true;
                    }
                    Err(DbError::KeyLocked { primary_key_hex, primary_partition, start_ts, ttl_ms }) => {
                        let r = match extra_meta {
                            Some(em) => match (
                                self.resolve_encountered_lock_ttl(meta, &primary_key_hex, primary_partition, start_ts, read_ts, ttl_ms, Some(cid)).await,
                                self.resolve_encountered_lock_ttl(em, &primary_key_hex, primary_partition, start_ts, read_ts, ttl_ms, Some(cid)).await,
                            ) {
                                (Ok(()), Err(e @ DbError::ServerBusy(_))) => Err(e),
                                (a, b) => a.or(b),
                            },
                            None => self.resolve_encountered_lock_ttl(meta, &primary_key_hex, primary_partition, start_ts, read_ts, ttl_ms, Some(cid)).await,
                        };
                        match r {
                            Ok(()) | Err(DbError::TransactionAborted(_) | DbError::WriteConflict(_)) => {}
                            Err(DbError::ServerBusy(_)) if busy < 2 && attempt < MAX_READ_RETRIES => { busy += 1; tokio::time::sleep(std::time::Duration::from_millis(50 * busy)).await; }
                            Err(e) => return Err(e),
                        }
                    }
                    Err(e) => {
                        when!(rep && matches!(e, DbError::ServerBusy(_)) => target.healthy.store(false, Ordering::Release));
                        return Err(e);
                    }
                }
            }
            Err(DbError::LockWaitTimeout)
        }
        pub(crate) async fn scan_entire_table(&self, meta: &GlobalTableMeta, read_ts: u64, primary_only: bool, staged: Option<&StagedMap>) -> DbResult<(Vec<ColumnMeta>, Vec<Row>)> {
            self.scan_entire_table_pref(meta, read_ts, if primary_only { ReadPreference::Primary } else { ReadPreference::ReplicaPrefer }, staged).await
        }
        async fn scan_entire_table_pref(&self, meta: &GlobalTableMeta, read_ts: u64, read_pref: ReadPreference, staged: Option<&StagedMap>) -> DbResult<(Vec<ColumnMeta>, Vec<Row>)> {
            let cells = meta.schema.partition.as_ref().ok_or_else(|| int_err("missing partition spec"))?.distinct_cell_ids();
            let futs: Vec<_> = cells.into_iter().map(|cid| {
                let m = meta.clone();
                let op = match staged {
                    Some(st) => DistReadOp::Select(meta_target(&m), format!("SELECT * FROM `{}`", esc_id(&m.schema.name)), vec![], Self::collect_overlay(st, &m.db_name, &m.schema.name, &cid)),
                    None => DistReadOp::ScanAllRows(meta_target(&m)),
                };
                async move { self.partial_read_retry(&m, None, &cid, read_ts, read_pref, op).await }
            }).collect();
            collect_bounded_rows(futs).await
        }
        async fn draft_table(&self, (slug, db, tbl): (&str, &str, &str), base_sql: &str, part: ParsedPartitionClause) -> DbResult<GlobalTableMeta> {
            let (cells, gid) = (self.cell_ids(), self.catalog.store().alloc_global_table_id().await?);
            bail_if!(cells.is_empty(), sto_err("no cells registered"));
            let req = DistRpcReq::DraftTable(TableTarget::new(slug, db, tbl), base_sql.into(), gid, build_part_spec(part.kind, &cells)?, part.partition_group);
            let DistRpcResp::Created(tid, db_id, schema) = self.rpc_cell(&cells[0], &req).await? else { return Err(int_err("expected Created")); };
            Ok(mk_global_meta(slug, db, tid, db_id, schema))
        }
        async fn exec_generation_split(&self, guard: &crate::control::Access, meta: &GlobalTableMeta, (target_part, left, right, target_cell): (&str, String, String, Option<String>), split_at: Datum) -> DbResult<ExecutionOutput> {
            let mut upd = meta.schema.clone(); upd.schema_version += 1;
            let spec = upd.partition.as_mut().ok_or_else(|| sem_err("not partitioned"))?;
            let src_pl = spec.placement_by_name(target_part).ok_or_else(|| sem_err(format!("partition '{target_part}' not found")))?.clone();
            let cells = self.cell_ids();
            let dst = target_cell.unwrap_or_else(|| cells.iter().find(|c| c.as_str() != src_pl.cell_id && self.is_cell_healthy(c)).cloned().unwrap_or(src_pl.cell_id));
            bail_if!(!self.cell_pool(&dst)?.primary().healthy.load(Ordering::Acquire), crate::busy_err(format!("target cell '{dst}' is unhealthy")));
            let PartitionStrategy::Range { column, .. } = &spec.strategy else { return Err(unsup_err("SPLIT requires RANGE")); };
            let col = &meta.schema.columns[meta.schema.column_index(column).ok_or_else(|| DbError::ColumnNotFound(column.clone()))?];
            let sb = row_io::cast_column(&split_at, col)?;
            spec.split_range_partition(target_part, if matches!(col.data_type, DataType::Enum(_)) { sb } else { expr::normalize_datum_for_collation(&sb, col.collation) }, left, right, dst)?;
            let ts = self.tso.allocate().await?.as_u64();
            let (_, rows) = self.scan_entire_table(meta, ts, true, None).await?;
            self.publish_generation(guard, meta, upd, rows).await?;
            self.splits_total.fetch_add(1, Ordering::Relaxed);
            Ok(ddl_ok(self.catalog.cached_version()))
        }
        async fn exec_create_global_index(self: &Arc<Self>, guard: &crate::control::Access, meta: &GlobalTableMeta, unique: bool, idx_name: &str, cols: &[String]) -> DbResult<ExecutionOutput> {
            bail_if!(meta.schema.indexes.iter().any(|i| i.name.eq_ignore_ascii_case(idx_name)), DbError::IndexExists(idx_name.into()));
            let (gtbl, base_sql, part) = build_gidx_ddl(meta, unique, idx_name, cols, self.all_cells().len())?;
            let mut index_meta = self.draft_table((&meta.tenant_slug, &meta.db_name, &gtbl), &base_sql, part).await?;
            let (_, base_rows) = self.scan_entire_table(meta, self.tso.allocate().await?.as_u64(), true, None).await?;
            let mut cand = meta.clone();
            cand.schema.schema_version += 1;
            let idx_id = cand.schema.next_index_id;
            cand.schema.next_index_id += 1;
            cand.schema.indexes.push(mk_index_def(idx_id, idx_name, cols, unique));
            let (idx, gspec) = (cand.schema.indexes.last().unwrap(), index_meta.schema.partition.as_ref().unwrap());
            let rows = base_rows.iter().filter(|r| indexed_row(meta, idx, r)).map(|r| global_index_row(meta, idx, gspec, r).map(|(_, _, row)| row)).collect::<DbResult<Vec<_>>>()?;
            let job = self.prepare_ddl(guard, [(&cand, false), (&index_meta, false)]).await?;
            self.load_generation(job.id, &meta.tenant_slug, &mut index_meta.schema, rows).await?;
            self.publish_ddl(guard, &job, vec![cand, index_meta]).await.map(ddl_ok)
        }
        pub async fn stage_global_index_deltas(&self, slug: &str, db: &str, base: &GlobalTableMeta, deltas: &[(Option<Row>, Option<Row>)], sts: u64, staged: &mut StagedMap) -> DbResult<()> {
            for idx in base.schema.indexes.iter().filter(|i| i.is_global) {
                let gtbl = Self::global_index_table_name(base.schema.table_id, &idx.name);
                let gmeta = self.catalog.get_cached(slug, db, &gtbl).ok_or(DbError::TableNotFound(gtbl))?;
                let gspec = gmeta.schema.partition.as_ref().ok_or_else(|| int_err("missing global index partition spec"))?;
                let (mut per_p, build, indexed) = (BTreeMap::<u32, Vec<Row>>::new(), |r: &Row| global_index_row(base, idx, gspec, r), |r: &&Row| indexed_row(base, idx, r));
                for (or, nr) in deltas {
                    let (oe, ne) = (or.as_ref().filter(indexed).map(&build).transpose()?, nr.as_ref().filter(indexed).map(&build).transpose()?);
                    if let (Some((_, ok, _)), Some((_, nk, _))) = (&oe, &ne) && ok == nk { continue; }
                    if let Some((gp, olk, _)) = oe && let Some(pl) = gspec.placement_for(gp) { staged.stage(&gmeta, &pl.cell_id, gp, vec![mk_del_mut(olk)])?; }
                    if let Some((gp, _, ir)) = ne { per_p.entry(gp).or_default().push(ir); }
                }
                if !per_p.is_empty() {
                    let rows = per_p.into_iter().flat_map(|(pid, rs)| rs.into_iter().map(move |r| (pid, r))).collect();
                    Box::pin(self.stage_plan_into_map(slug, db, sts, mk_ins_plan(gmeta, rows), staged)).await?;
                }
            }
            Ok(())
        }
        async fn fanout_rows(&self, (meta, extra): (&Arc<GlobalTableMeta>, Option<&Arc<GlobalTableMeta>>), targets: &[PartitionPlacement], read: (u64, ReadPreference), sl: &SortLimit, mk: impl Fn(&str) -> DistReadOp) -> DbResult<ExecutionOutput> {
            let futs: Vec<_> = dedup_cells(targets).into_iter().map(|cid| {
                let (m, em, op) = (meta.clone(), extra.cloned(), mk(&cid));
                async move { self.partial_read_retry(&m, em.as_deref(), &cid, read.0, read.1, op).await }
            }).collect();
            let (mut cols, mut rows) = collect_bounded_rows(futs).await?;
            sort_and_slice_named(&mut cols, &mut rows, sl)?;
            Ok(rows_out(cols, rows, read.0))
        }
        async fn execute_read_plan(self: &Arc<Self>, slug: &str, plan: DistributedPlan, read_ts: u64, read_pref: ReadPreference, tx_staged: Option<&StagedMap>) -> DbResult<ExecutionOutput> {
            for (db, tbl) in plan.referenced_tables() {
                if let Some(m) = self.catalog.get_cached(slug, &db, &tbl) && m.schema.partition.as_ref().is_some_and(|p| read_ts < p.readable_since) {
                    return Err(conflict_err("snapshot predates partition generation"));
                }
            }
            let eff_pref = if tx_staged.is_some() { ReadPreference::Primary } else { read_pref };
            let read = (read_ts, eff_pref);
            let ov = |m: &GlobalTableMeta, cid: &str| tx_staged.map_or_else(Vec::new, |st| Self::collect_overlay(st, &m.db_name, &m.schema.name, cid));
            match plan {
                DistributedPlan::TwoStageAgg { meta, targets, partial_plan } => {
                    self.partial_agg_total.fetch_add(1, Ordering::Relaxed);
                    let futs: Vec<_> = dedup_cells(&targets).into_iter().map(|cid| {
                        let (m, op) = (meta.clone(), DistReadOp::PartialAgg(meta_target(&meta), partial_plan.clone(), ov(&meta, &cid)));
                        async move {
                            match self.partial_read_retry(&m, None, &cid, read_ts, eff_pref, op).await? {
                                DistRpcResp::PartialAgg(b) => Ok(b),
                                _ => Err(int_err("expected PartialAgg")),
                            }
                        }
                    }).collect();
                    let batches: Vec<_> = stream::iter(futs).buffer_unordered(MAX_FANOUT_CONCURRENCY).try_collect().await?;
                    partial_agg::merge_for_schema(&partial_plan, batches, read_ts, Some(&meta.schema))
                }
                DistributedPlan::DistributedSelect { meta, targets, sql, params, sl } => {
                    if targets.is_empty() { return Ok(rows_out(pruned_select_cols(&meta.schema, &sql, sl.hidden), vec![], read_ts)); }
                    if tx_staged.is_none() && let Some((idx, kvs)) = sl.index_read() && idx.is_global {
                        let tbl = Self::global_index_table_name(meta.schema.table_id, &idx.name);
                        let gm = self.catalog.get_cached(slug, &meta.db_name, &tbl).ok_or_else(|| DbError::TableNotFound(tbl.clone()))?;
                        let gp = gm.schema.partition.as_ref().ok_or_else(|| cor_err("missing index placement"))?;
                        if read_ts >= gp.readable_since {
                            let kvs: Vec<_> = idx.columns.iter().zip(kvs).map(|(c, v)| {
                                if let Some(ci) = meta.schema.column_index(c) && let DataType::Enum(ms) = &meta.schema.columns[ci].data_type && !matches!(v, Datum::Enum(..)) && let Some((i, m)) = ms.iter().enumerate().find(|(_, m)| expr::normalize_datum_for_collation(&Datum::String((*m).clone()), meta.schema.columns[ci].collation) == *v) { Datum::Enum((i + 1) as u16, m.clone()) } else { v.clone() }
                            }).collect();
                            let cell = &gp.placement_for(gp.route_values(&kvs)?).ok_or_else(|| cor_err("missing index owner"))?.cell_id;
                            let op = DistReadOp::IndexOwners(meta_target(&gm), encode_mvcc_row_logical_key(&encode_pk_suffix(&kvs)), kvs.len(), idx.is_unique);
                            let DistRpcResp::Rows(_, hits) = self.partial_read_retry(&gm, None, cell, read_ts, eff_pref, op).await? else { return Err(int_err("expected index owners")); };
                            let mut keys = BTreeMap::<String, Vec<Bytes>>::new();
                            for row in hits {
                                let [Datum::Bytes(pk)] = row.as_slice() else { return Err(cor_err("bad index row")); };
                                let pid = dist_plan::partition_for_pk(&meta.schema, pk)?;
                                if let Some(pl) = targets.iter().find(|p| p.partition_id == pid) { keys.entry(pl.cell_id.clone()).or_default().push(encode_mvcc_row_logical_key(pk)); }
                            }
                            let mut sub: Vec<_> = targets.iter().filter(|p| keys.contains_key(&p.cell_id)).cloned().collect();
                            when!(sub.is_empty() => sub.push(targets[0].clone()));
                            return self.fanout_rows((&meta, None), &sub, read, &sl, |cid| DistReadOp::SelectKeys(meta_target(&meta), sql.clone(), params.clone(), keys.get(cid).cloned().unwrap_or_default())).await;
                        }
                    }
                    self.fanout_rows((&meta, None), &targets, read, &sl, |cid| DistReadOp::Select(meta_target(&meta), sql.clone(), params.clone(), ov(&meta, cid))).await
                }
                DistributedPlan::DistributedJoin { left_meta, right_meta, right_unpart, targets, left_alias, right_alias, left_join_col, right_join_col, join_type, sql, params, mut sl, colocated } => {
                    bail_if!(tx_staged.is_some() && right_unpart.is_some(), unsup_err("mixed JOIN in distributed transaction"));
                    if tx_staged.is_none() && colocated && let Some(ref rm) = right_meta {
                        return self.fanout_rows((&left_meta, Some(rm)), &targets, read, &sl, |_| DistReadOp::ColocatedJoin(meta_target(&left_meta), meta_target(rm), sql.clone(), params.clone())).await;
                    }
                    let lf = self.scan_entire_table_pref(&left_meta, read_ts, eff_pref, tx_staged);
                    let rf = async {
                        if let Some(ref rm) = right_meta {
                            let (c, r) = self.scan_entire_table_pref(rm, read_ts, eff_pref, tx_staged).await?;
                            Ok((None, c, r))
                        } else if let Some((rdb, rtbl)) = right_unpart {
                            let base = self.directory.resolve_cell(slug).primary().url.clone();
                            let req = DistRpcReq::PartialRead(slug.into(), rdb, 0, 0, DistReadOp::ScanUnpartTable(rtbl));
                            match self.rpc_url(&base, &req).await? {
                                DistRpcResp::UnpartTable(sch, c, r) => Ok((Some(sch), c, r)),
                                DistRpcResp::Rows(c, r) => Ok((None, c, r)),
                                _ => Err(int_err("expected UnpartTable from ScanUnpartTable")),
                            }
                        } else { Err(int_err("ShuffleJoin missing right")) }
                    };
                    let ((lc, lr), (unpart_sch, rc, rr)) = tokio::try_join!(lf, rf)?;
                    let right_sch = right_meta.as_ref().map(|r| &r.schema).or(unpart_sch.as_ref());
                    let col_idx = |cs: &[ColumnMeta], name: String| cs.iter().position(|c| c.name.eq_ignore_ascii_case(&name)).ok_or(DbError::ColumnNotFound(name));
                    let (l_ki, r_ki) = (col_idx(&lc, left_join_col)?, col_idx(&rc, right_join_col)?);
                    let (mut out, out_colls) = execute_hash_join_collated(&left_meta.schema, right_sch, &left_alias, &lc, &lr, l_ki, &right_alias, &rc, &rr, r_ki, join_type == ShuffleJoinType::Left, &sql, &params, read_ts)?;
                    sl.collations = out_colls;
                    sort_and_slice_named(&mut out.columns, &mut out.rows, &sl)?;
                    Ok(out)
                }
                _ => Err(int_err("expected read plan")),
            }
        }
    }
}
