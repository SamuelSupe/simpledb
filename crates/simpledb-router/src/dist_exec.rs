//! Distributed SQL execution: DDL, two-stage agg, pruned reads, joins, splits, global indexes.
use crate::dist_txn::{DistributedRuntime, GLOBAL_TX_PREFIX, StagedMap, meta_target};
use crate::{conflict_err, cor_err, int_err, sem_err, sto_err, unsup_err};
use bytes::Bytes;
use futures::stream::{self, StreamExt, TryStreamExt};
use simpledb_catalog::{GlobalTableMeta, IndexDef, IndexKind, IndexState};
use simpledb_catalog::{PartitionPlacement, PartitionSpec, PartitionStrategy};
use simpledb_common::codec::{encode_mvcc_row_logical_key, encode_pk_suffix};
use simpledb_common::{ColumnMeta, DataType, Datum, DbError, DbResult};
use simpledb_common::{Lsn, Privilege, ReadPreference, Row};
use simpledb_common::{TenantContext, now_unix_ms};
use simpledb_server::dist_control::Control;
use simpledb_server::internal_dist::wire::{DistReadOp, DistRpcReq, DistRpcResp};
use simpledb_server::internal_dist::wire::{DistWriteOp, TableTarget};
use simpledb_sql::collated_ops::sort_dedup_slice_collated;
use simpledb_sql::{DistributedPlan, ExecutionOutput, ParsedPartitionClause, ParsedPartitionKind};
use simpledb_sql::{ShuffleJoinType, SortLimit, dist_plan, expr, partial_agg};
use simpledb_sql::{plan_distributed_sql, row_io};
use simpledb_storage::{MutationKind, PercolatorMutation};
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::Ordering;
fn direct_insert_target<'a>(meta: &'a GlobalTableMeta, pid: u32, row: &Row) -> DbResult<Option<&'a PartitionPlacement>> {
    let s = &meta.schema;
    let Some(spec) = &s.partition else { return Ok(None) };
    if s.has_implicit_rowid || s.primary_key.is_empty() || !s.indexes.is_empty()
        || s.has_triggers || !s.foreign_keys.is_empty() || s.has_inbound_fks
        || s.columns.len() != row.len() || s.columns.iter().any(|c| c.auto_increment || c.generated.is_some() || c.default_expr_sql.is_some())
        || s.primary_key.iter().any(|k| s.column_index(k).and_then(|i| row.get(i)).is_none_or(|v| matches!(v, Datum::Null)))
        || spec.epoch != meta.partition_epoch || meta.partition_epoch == 0
        || dist_plan::route_row(s, spec, row)? != pid
    {
        return Ok(None);
    }
    Ok(spec.placement_for(pid).filter(|pl| pl.state == simpledb_catalog::PartitionState::Active))
}

const MAX_RETRIES_PER_LOCK: usize = 6;
const MAX_LOCK_RESOLUTIONS: usize = 128;
const READ_LOCK_BUDGET: std::time::Duration = std::time::Duration::from_secs(1);
const MAX_FANOUT_CONCURRENCY: usize = 16;
const MAX_FANOUT_ROWS: usize = 1_000_000;
const MAX_FANOUT_BYTES: u64 = 64 * 1024 * 1024;

async fn collect_bounded_rows<Fut>(futs: Vec<Fut>) -> DbResult<(Vec<ColumnMeta>, Vec<Row>)>
where
    Fut: std::future::Future<Output = DbResult<DistRpcResp>>,
{
    let mut st = stream::iter(futs).buffer_unordered(MAX_FANOUT_CONCURRENCY); let (mut cols, mut rows, mut bytes) = (Vec::new(), Vec::new(), 0u64);
    while let Some(resp) = st.next().await {
        if let DistRpcResp::Rows(cs, rs) = resp? {
            if cols.is_empty() { cols = cs; }
            bail_if!(
                rows.len().saturating_add(rs.len()) > MAX_FANOUT_ROWS,
                DbError::QueryLimitExceeded(format!("distributed query exceeded row limit ({MAX_FANOUT_ROWS})"))
            ); for r in rs {
                bytes = bytes.saturating_add(simpledb_sql::qos::approx_row_bytes(&r)); bail_if!(
                    bytes > MAX_FANOUT_BYTES,
                    DbError::QueryLimitExceeded(format!("distributed query exceeded memory limit ({MAX_FANOUT_BYTES} bytes)"))
                ); rows.push(r);
            }
        }
    }
    Ok((cols, rows))
}
fns! {
    /// R2-SEC-1: Enforce fine-grained table/database RBAC & read-only checks for EVERY distributed plan.
    pub fn check_plan_rbac(ctx: &TenantContext, plan: &DistributedPlan) -> DbResult<()> {
        let chk = |db: &str, tbl: &str, p| ctx.check_privilege(db, Some(tbl), p); match plan {
            DistributedPlan::CreatePartitionedTable { db, table_name, .. } => chk(db, table_name, Privilege::Ddl),
            DistributedPlan::DropPartitionedTable { meta, .. } | DistributedPlan::CreateGlobalIndex { meta, .. } | DistributedPlan::SplitPartition { meta, .. } | DistributedPlan::TruncatePartitionedTable { meta } | DistributedPlan::AlterPartitionedTable { meta, .. } => chk(&meta.db_name, &meta.schema.name, Privilege::Ddl),
            DistributedPlan::DistributedInsert { meta, .. } => chk(&meta.db_name, &meta.schema.name, Privilege::Insert),
            DistributedPlan::DistributedUpsert { meta, replace_into, .. } => {
                chk(&meta.db_name, &meta.schema.name, Privilege::Insert)?;
                chk(&meta.db_name, &meta.schema.name, Privilege::Update)?;
                if *replace_into { chk(&meta.db_name, &meta.schema.name, Privilege::Delete)?; }
                Ok(())
            }
            DistributedPlan::DistributedInsertSelect { meta, source_plan, replace_into, on_dup_sql, .. } => {
                chk(&meta.db_name, &meta.schema.name, Privilege::Insert)?;
                if *replace_into || on_dup_sql.is_some() { chk(&meta.db_name, &meta.schema.name, Privilege::Update)?; }
                if *replace_into { chk(&meta.db_name, &meta.schema.name, Privilege::Delete)?; }
                check_plan_rbac(ctx, source_plan)
            }
            DistributedPlan::DistributedDml { meta, is_delete, .. }
            | DistributedPlan::DistributedLimitedDml { meta, is_delete, .. } => chk(&meta.db_name, &meta.schema.name, if *is_delete { Privilege::Delete } else { Privilege::Update }),
            DistributedPlan::ShowPartitions { meta } | DistributedPlan::DistributedSelect { meta, .. } | DistributedPlan::DistributedWindow { meta, .. } | DistributedPlan::TwoStageAgg { meta, .. } => chk(&meta.db_name, &meta.schema.name, Privilege::Select),
            DistributedPlan::DistributedJoin { left_meta, right_meta, right_unpart, .. } => {
                chk(&left_meta.db_name, &left_meta.schema.name, Privilege::Select)?;
                if let Some(rm) = right_meta { chk(&rm.db_name, &rm.schema.name, Privilege::Select) }
                else if let Some((rdb, rtbl)) = right_unpart { chk(rdb, rtbl, Privilege::Select) } else { Ok(()) }
            }
            DistributedPlan::ExplainDistributed { referenced_tables, .. }
            | DistributedPlan::Relational { referenced_tables, .. } => {
                referenced_tables.iter().try_for_each(|(db, tbl)| chk(db, tbl, Privilege::Select))
            }
        }
    }
    fn esc_id(s: &str) -> String { s.replace('`', "``") }
    fn col_m(n: &str, t: &str) -> ColumnMeta { ColumnMeta { name: n.into(), data_type: t.into() } }
    fn ddl_ok(ver: Lsn) -> ExecutionOutput { ExecutionOutput { executed_ddl: true, ..ExecutionOutput::empty_ok(ver) } }
    fn rows_out(columns: Vec<ColumnMeta>, rows: Vec<Row>, lsn: Lsn) -> ExecutionOutput { ExecutionOutput { columns, rows, ..ExecutionOutput::empty_ok(lsn) } }
    fn dedup_cells(ts: &[PartitionPlacement]) -> Vec<String> { let mut o = Vec::new(); for t in ts { if !o.contains(&t.cell_id) { o.push(t.cell_id.clone()); } } o }
    pub(crate) fn indexed_row(base: &GlobalTableMeta, idx: &IndexDef, r: &Row) -> bool {
        idx.columns.iter().all(|c| base.schema.column_index(c).and_then(|i| r.get(i)).is_some_and(|v| !matches!(v, Datum::Null)))
    }
    pub(crate) fn global_index_row(base: &GlobalTableMeta, idx: &IndexDef, gspec: &PartitionSpec, r: &Row) -> DbResult<(u32, Bytes, Row)> {
        let bspec = base.schema.partition.as_ref().ok_or_else(|| int_err("missing base partition spec"))?;
        let kvs: Vec<_> = idx.columns.iter().map(|c| {
            let ci = base.schema.column_index(c).ok_or_else(|| DbError::ColumnNotFound(c.clone()))?;
            let (col, v) = (&base.schema.columns[ci], r.get(ci).unwrap_or(&Datum::Null));
            Ok::<_, DbError>(if matches!(col.data_type, DataType::Enum(_)) { v.clone() } else { expr::normalize_datum_for_collation(v, col.collation) })
        }).collect::<DbResult<_>>()?; let bpk = row_io::encode_table_pk_suffix(&base.schema, r);
        let (mut ir, mut gpk) = (kvs.clone(), kvs.clone()); ir.push(Datum::Bytes(bpk.clone()));
        ir.push(Datum::Int64(dist_plan::route_row(&base.schema, bspec, r)? as i64)); when!(!idx.is_unique => gpk.push(Datum::Bytes(bpk)));
        Ok((gspec.route_values(&kvs)?, encode_mvcc_row_logical_key(&encode_pk_suffix(&gpk)), ir))
    }
    fn sort_and_slice_named_extract_pk(cols: &mut Vec<ColumnMeta>, rows: &mut Vec<Row>, sl: &SortLimit) -> DbResult<Vec<Vec<Datum>>> {
        let vis = cols.len().checked_sub(sl.hidden).ok_or_else(|| int_err("missing distributed sort keys"))?;
        let need_w = vis.saturating_add(sl.hidden_pk);
        for row in rows.iter() { if row.len() < need_w { return Err(cor_err("distributed row width shorter than projection")); } }
        let ord = sl.order_by.iter().enumerate().map(|(i, (name, desc))| {
            let col = if sl.hidden > sl.hidden_pk { vis + i } else { cols.iter().position(|c| c.name.eq_ignore_ascii_case(name)).ok_or_else(|| DbError::ColumnNotFound(name.clone()))? };
            Ok((col, *desc, sl.nulls_first.get(i).copied().flatten()))
        }).collect::<DbResult<Vec<_>>>()?;
        sort_dedup_slice_collated(rows, vis, sl.distinct, &ord, sl.offset, sl.limit, &sl.collations, None)?;
        let mut pks = Vec::new(); if sl.hidden_pk > 0 {
            pks.reserve(rows.len()); for row in rows.iter() {
                let start = row.len().checked_sub(sl.hidden_pk).ok_or_else(|| cor_err("missing hidden pk columns"))?; pks.push(row[start..].to_vec());
            }
        }
        cols.truncate(vis); for row in rows { row.truncate(vis); }
        Ok(pks)
    }
    fn sort_and_slice_named(cols: &mut Vec<ColumnMeta>, rows: &mut Vec<Row>, sl: &SortLimit) -> DbResult<()> {
        let _ = sort_and_slice_named_extract_pk(cols, rows, sl)?; Ok(())
    }
    fn show_partitions_out(meta: &GlobalTableMeta) -> ExecutionOutput {
        let cols = vec![col_m("partition_id", "INT"), col_m("partition_name", "VARCHAR"), col_m("cell_id", "VARCHAR"), col_m("state", "VARCHAR"), col_m("epoch", "BIGINT")];
        let rows = meta.schema.partition.as_ref().map_or_else(Vec::new, |s| {
            s.placements.iter().map(|p| vec![Datum::Int64(p.partition_id as i64), Datum::String(p.name.clone()), Datum::String(p.cell_id.clone()), Datum::String(format!("{:?}", p.state)), Datum::Int64(s.epoch as i64)]).collect()
        }); rows_out(cols, rows, meta.schema_version)
    }
    fn build_gidx_ddl(meta: &GlobalTableMeta, unique: bool, idx_name: &str, cols: &[String], ncells: usize) -> DbResult<(String, String, ParsedPartitionClause)> {
        let mut cdefs: Vec<_> = cols.iter().map(|c| {
            let ci = meta.schema.column_index(c).ok_or_else(|| DbError::ColumnNotFound(c.clone()))?; let cd = &meta.schema.columns[ci];
            let coll = if matches!(cd.data_type, DataType::Varchar(_) | DataType::Text | DataType::Enum(_)) { " COLLATE utf8mb4_0900_bin" } else { "" };
            Ok::<_, DbError>(format!("`{}` {}{coll}", esc_id(&cd.name), cd.data_type))
        }).collect::<DbResult<_>>()?;
        cdefs.extend([(if unique { "`__base_pk` VARBINARY(255)" } else { "`__base_pk` VARBINARY(255) NOT NULL" }).into(), "`__base_part` INT NOT NULL".into()]);
        let mut pk: Vec<_> = cols.iter().map(|c| format!("`{}`", esc_id(c))).collect(); when!(!unique => pk.push("`__base_pk`".into()));
        let gtbl = DistributedRuntime::global_index_table_name(meta.schema.table_id, idx_name);
        let sql = format!("CREATE TABLE `{}` ({}, PRIMARY KEY ({}))", esc_id(&gtbl), cdefs.join(", "), pk.join(", "));
        let part = ParsedPartitionClause { kind: ParsedPartitionKind::Key { columns: cols.to_vec(), num_partitions: ncells.max(1) as u32 }, partition_group: None };
        Ok((gtbl, sql, part))
    }
    fn mk_global_meta(slug: &str, db: &str, tenant_id: u64, db_id: u32, schema: simpledb_catalog::TableSchema) -> GlobalTableMeta {
        GlobalTableMeta { tenant_slug: slug.into(), tenant_id, db_name: db.into(), db_id, partition_epoch: schema.partition.as_ref().map_or(1, |p| p.epoch), schema, schema_version: 0, updated_at_ms: now_unix_ms(), state: Default::default(), index_states: Default::default() }
    }
    fn mk_index_def(index_id: u32, name: &str, columns: &[String], is_unique: bool) -> IndexDef {
        IndexDef { index_id, name: name.into(), columns: columns.to_vec(), is_unique, is_global: true, kind: IndexKind::BTree, state: IndexState::Ready, col_desc: vec![], prefix_lens: vec![] }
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
                }).collect::<DbResult<Vec<_>>>()?; PartitionSpec::new_range_raw(column, defs, cells)
            }
        }
    }
    fn pruned_select_cols(s: &simpledb_catalog::TableSchema, sql: &str, hidden: usize) -> Vec<ColumnMeta> {
        use sqlparser::ast::{Expr as E, SelectItem as Si, SetExpr, Statement};
        fn bare(mut e: &E) -> Option<&str> { while let E::Nested(i) = e { e = i; } match e { E::Identifier(i) => Some(i.value.as_str()), E::CompoundIdentifier(v) => v.last().map(|i| i.value.as_str()), _ => None } }
        let vis = || s.visible_columns().into_iter().map(|(_, c)| col_m(&c.name, &c.data_type.to_string())).collect::<Vec<_>>();
        if let Ok(p) = simpledb_sql::parser::parse_mysql_sql(sql) && let Some(Statement::Query(q)) = p.statements.first() && let SetExpr::Select(sel) = q.body.as_ref() {
            let mut out = Vec::new(); for it in &sel.projection[..sel.projection.len().saturating_sub(hidden)] {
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
        pub(crate) fn is_cell_healthy(&self, cid: &str) -> bool { self.cell_pool(cid).and_then(|p| p.require_primary()).is_ok_and(|p| p.healthy.load(Ordering::Acquire)) }
        pub fn global_index_table_name(tid: u32, name: &str) -> String { format!("__gidx_{tid}_{}", name.to_ascii_lowercase()) }
        fn global_indexes(&self, m: &GlobalTableMeta) -> DbResult<Vec<Arc<GlobalTableMeta>>> {
            m.schema.indexes.iter().filter(|i| i.is_global).map(|idx| {
                let name = Self::global_index_table_name(m.schema.table_id, &idx.name);
                self.catalog.get_cached(&m.tenant_slug, &m.db_name, &name).ok_or(DbError::TableNotFound(name))
            }).collect()
        }
        pub(crate) fn check_copy_plan(&self, guard: &crate::control::Access, plan: &DistributedPlan) -> DbResult<()> {
            let Some(job) = &guard.copying else { return Ok(()) }; match plan {
                DistributedPlan::DistributedInsert { meta, .. }
                | DistributedPlan::DistributedUpsert { meta, .. }
                | DistributedPlan::DistributedInsertSelect { meta, .. }
                | DistributedPlan::DistributedDml { meta, .. }
                | DistributedPlan::DistributedLimitedDml { meta, .. } => {
                    bail_if!(job.covers(meta) || self.global_indexes(meta)?.iter().any(|m| job.covers(m)), conflict_err("table or global index is being migrated"));
                }
                DistributedPlan::ShowPartitions { .. } | DistributedPlan::DistributedSelect { .. } |
                DistributedPlan::DistributedWindow { .. } | DistributedPlan::TwoStageAgg { .. } |
                DistributedPlan::DistributedJoin { .. } | DistributedPlan::ExplainDistributed { .. } |
                DistributedPlan::Relational { .. } => {}
                _ => return Err(conflict_err("distributed DDL in progress")),
            }
            Ok(())
        }
        fn plan_replica_cells(&self, plan: &DistributedPlan) -> Option<Vec<String>> {
            let mut cids = match plan {
                DistributedPlan::DistributedSelect { meta, targets, sl, .. } if !targets.is_empty() => {
                    let mut v = dedup_cells(targets);
                    if let Some((i, _)) = sl.index_read() && i.is_global && let Some(g) = self.catalog.get_cached(&meta.tenant_slug, &meta.db_name, &Self::global_index_table_name(meta.schema.table_id, &i.name)) && let Some(gp) = &g.schema.partition { v.extend(gp.distinct_cell_ids()); }
                    v
                }
                DistributedPlan::TwoStageAgg { targets, .. } | DistributedPlan::DistributedWindow { targets, .. } | DistributedPlan::DistributedJoin { targets, colocated: true, right_meta: Some(_), .. } => dedup_cells(targets),
                DistributedPlan::DistributedJoin { left_meta, right_meta, .. } => left_meta.schema.partition.iter().chain(right_meta.as_deref().and_then(|m| m.schema.partition.as_ref())).flat_map(|p| p.distinct_cell_ids()).collect(),
                DistributedPlan::Relational { root, has_unpart_table: false, .. } => {
                    let mut v = Vec::new();
                    if !root.collect_leaf_cell_ids_in(Some(&self.catalog), &mut v) { return None; }
                    v
                }
                _ => return None,
            }; cids.sort(); cids.dedup(); (!cids.is_empty()).then_some(cids)
        }
        fn replica_snapshot_ts(&self, plan: &DistributedPlan) -> Option<u64> {
            let cids = self.plan_replica_cells(plan)?;
            cids.iter().try_fold(u64::MAX, |acc, cid| self.cell_pool(cid).ok()?.replica_snapshot()?.replicas.iter().filter(|r| r.healthy.load(Ordering::Acquire) && !r.draining.load(Ordering::Acquire)).map(|r| r.safe_ts.load(Ordering::Acquire)).max().map(|m| acc.min(m)))
        }
    }
    afns! {
        #[allow(clippy::too_many_arguments)]
        pub async fn try_execute_query(self: &Arc<Self>, guard: &crate::control::Access, slug: &str, db: &str, sql: &str, params: &[Datum], tx_id: Option<&str>, as_of_lsn: Option<Lsn>, minimum: u64, read_pref: ReadPreference, auth_ctx: Option<&TenantContext>, key: Option<&crate::replay::ReplayKey>) -> DbResult<Option<ExecutionOutput>> {
            self.try_execute_query_with_plan(guard, slug, db, sql, params, tx_id, as_of_lsn, minimum, read_pref, auth_ctx, key, None).await
        }
        #[allow(clippy::too_many_arguments)]
        pub(crate) async fn try_execute_query_with_plan(self: &Arc<Self>, guard: &crate::control::Access, slug: &str, db: &str, sql: &str, params: &[Datum], tx_id: Option<&str>, as_of_lsn: Option<Lsn>, minimum: u64, read_pref: ReadPreference, auth_ctx: Option<&TenantContext>, key: Option<&crate::replay::ReplayKey>, preplanned: Option<DistributedPlan>) -> DbResult<Option<ExecutionOutput>> {
            let plan = match preplanned {
                Some(p) => p,
                None => match plan_distributed_sql(slug, db, sql, params, &self.catalog)? {
                    Some(p) => p,
                    None => {
                        bail_if!(tx_id.is_some_and(|id| id.starts_with(GLOBAL_TX_PREFIX)), unsup_err("local statement in distributed transaction"));
                        return Ok(None);
                    }
                },
            }; self.touch_activity();
            bail_if!(tx_id.is_some_and(|id| !id.starts_with(GLOBAL_TX_PREFIX)), unsup_err("distributed statement in local transaction"));
            let bad_hist = as_of_lsn.is_some() && matches!(
                plan,
                DistributedPlan::DistributedJoin { right_unpart: Some(_), .. }
                    | DistributedPlan::Relational { has_unpart_table: true, .. }
            );
            bail_if!(bad_hist, unsup_err("a local table cannot participate in a global historical snapshot"));
            if let Some(ctx) = auth_ctx { check_plan_rbac(ctx, &plan)?; }
            match &plan {
                DistributedPlan::DistributedInsert { meta, .. }
                | DistributedPlan::DistributedUpsert { meta, .. }
                | DistributedPlan::DistributedInsertSelect { meta, .. }
                | DistributedPlan::DistributedDml { meta, .. }
                | DistributedPlan::DistributedLimitedDml { meta, .. } => {
                    bail_if!(!meta.state.accepts_writes(), conflict_err("table schema is changing; retry"));
                }
                DistributedPlan::DistributedSelect { meta, sl, .. } if sl.lock_for_update || sl.lock_for_share => {
                    bail_if!(!meta.state.is_readable() || !meta.state.accepts_writes(), conflict_err("table schema is changing; retry"));
                }
                _ => {}
            }
            self.check_copy_plan(guard, &plan)?; if let Some(tid) = tx_id && tid.starts_with(GLOBAL_TX_PREFIX) {
                let mut s = self.lock_owned_session(slug, auth_ctx.map(|c| c.principal.as_str()), tid, "access", false).await?;
                self.validate_session(&s)?; for (tdb, tbl) in plan.referenced_tables() {
                    let m = self.catalog.get_cached(slug, &tdb, &tbl).ok_or_else(|| unsup_err("mixed distributed and local tables"))?;
                    for t in std::iter::once(m.clone()).chain(self.global_indexes(&m)?) {
                        bail_if!(guard.copying.as_ref().is_some_and(|job| job.covers(&t)), conflict_err("transaction references a table being migrated"));
                        bail_if!(t.schema_version > s.catalog_version, conflict_err("table changed after transaction began"));
                        s.tables.insert((tdb.clone(), t.schema.name.clone()), t.schema_version);
                    }
                }
                if self.tso.bootstrap.etcd.is_some() && self.schema_lease.is_lease_valid() { self.sync_min_active_tx_ts(); } else { self.tso.bootstrap.number(Control::Pin(tid.into(), s.start_ts)).await?; }
                s.last_active_ms = now_unix_ms();
                let policy = simpledb_common::IsolationPolicy::new(s.isolation);
                let snap_ts = match simpledb_common::IsolationRules::read_version(&policy, simpledb_common::ReadKind::Snapshot) {
                    simpledb_common::ReadVersion::StatementSnapshot | simpledb_common::ReadVersion::Current => self.tso.allocate().await?.as_u64(),
                    simpledb_common::ReadVersion::TransactionSnapshot => s.start_ts,
                };
                return match plan {
                    DistributedPlan::DistributedInsert { .. }
                    | DistributedPlan::DistributedUpsert { .. }
                    | DistributedPlan::DistributedInsertSelect { .. }
                    | DistributedPlan::DistributedDml { .. }
                    | DistributedPlan::DistributedLimitedDml { .. } => {
                        bail_if!(s.read_only, DbError::ReadOnly);
                        if let DistributedPlan::DistributedInsertSelect { ref source_plan, .. } = plan {
                            let has_local = matches!(
                                source_plan.as_ref(),
                                DistributedPlan::Relational { has_unpart_table: true, .. }
                                    | DistributedPlan::DistributedJoin { right_unpart: Some(_), .. }
                            );
                            bail_if!(has_local, unsup_err("mixed INSERT ... SELECT with local table in distributed transaction"));
                        }
                        let eff_ts = match simpledb_common::IsolationRules::read_version(&policy, simpledb_common::ReadKind::Dml) {
                            simpledb_common::ReadVersion::TransactionSnapshot => s.start_ts,
                            simpledb_common::ReadVersion::StatementSnapshot => snap_ts,
                            simpledb_common::ReadVersion::Current => self.tso.allocate().await?.as_u64(),
                        };
                        let (base_conflict_ts, lkt) = match simpledb_common::IsolationRules::conflict_rule(&policy) {
                            simpledb_common::ConflictRule::FirstWrite => (eff_ts, s.locked_key_ts.clone()),
                            simpledb_common::ConflictRule::TransactionOrLockedKey => (s.start_ts, s.locked_key_ts.clone()),
                            simpledb_common::ConflictRule::TransactionSnapshot => (s.start_ts, std::collections::HashMap::new()),
                        };
                        let stmt = s.staged.statement_with_locks(base_conflict_ts, &lkt);
                        let out = Box::pin(self.stage_plan_into_map(slug, db, eff_ts, plan, stmt.writes)).await?; stmt.accept();
                        s.write_ts = Some(s.write_ts.unwrap_or(s.start_ts)); Ok(Some(out))
                    }
                    DistributedPlan::DistributedSelect { meta, targets, sql, params, sl }
                        if sl.lock_for_update || sl.lock_for_share => {
                        bail_if!(s.read_only, DbError::ReadOnly);
                        Box::pin(self.execute_locking_select(slug, meta, targets, sql, params, sl, Some(&mut s))).await.map(Some)
                    }
                    DistributedPlan::ShowPartitions { meta } => Ok(Some(show_partitions_out(&meta))),
                    DistributedPlan::ExplainDistributed { plan_summary, .. } => {
                        let cols = vec![col_m("property", "VARCHAR"), col_m("value", "VARCHAR")];
                        let rows = plan_summary.into_iter().map(|(k, v)| vec![Datum::String(k), Datum::String(v)]).collect();
                        Ok(Some(rows_out(cols, rows, 0)))
                    }
                    DistributedPlan::CreatePartitionedTable { .. }
                    | DistributedPlan::DropPartitionedTable { .. }
                    | DistributedPlan::CreateGlobalIndex { .. }
                    | DistributedPlan::SplitPartition { .. }
                    | DistributedPlan::TruncatePartitionedTable { .. }
                    | DistributedPlan::AlterPartitionedTable { .. } => Err(unsup_err("distributed DDL is not supported inside an interactive transaction")),
                    rp => {
                        // Plain SELECT uses policy Snapshot version (start_ts for RR/StrictSnapshot, stmt_ts for RC).
                        Box::pin(self.execute_read_plan(slug, rp, snap_ts, read_pref, Some(&s.staged), auth_ctx)).await.map(Some)
                    }
                };
            }
            let is_ddl = matches!(
                &plan, DistributedPlan::CreatePartitionedTable { .. }
                    | DistributedPlan::DropPartitionedTable { .. }
                    | DistributedPlan::CreateGlobalIndex { .. }
                    | DistributedPlan::SplitPartition { .. }
                    | DistributedPlan::TruncatePartitionedTable { .. }
                    | DistributedPlan::AlterPartitionedTable { .. }
            ); if is_ddl && let Some(k) = key {
                let ts = self.alloc_u64().await?;
                if let Some((_, aff)) = k.lookup(self, slug, ts, None).await? { return Ok(Some(ddl_ok(aff.first().copied().unwrap_or(0)))); }
            }
            if matches!(&plan, DistributedPlan::DropPartitionedTable { .. } | DistributedPlan::CreateGlobalIndex { .. } | DistributedPlan::SplitPartition { .. } | DistributedPlan::TruncatePartitionedTable { .. } | DistributedPlan::AlterPartitionedTable { .. }) {
                let tables: Vec<_> = plan.referenced_tables().into_iter().filter_map(|(d, n)| self.catalog.get_cached(slug, &d, &n)).flat_map(|m| self.global_indexes(&m).unwrap_or_default().into_iter().chain([m])).collect();
                Box::pin(self.drain_prewrites(&tables)).await?;
            }
            if is_ddl {
                let out = match plan {
                    DistributedPlan::CreatePartitionedTable { db: edb, table_name, base_create_sql, parsed_partition, if_not_exists } => {
                        if let Some(ex) = self.catalog.get_cached(slug, &edb, &table_name) {
                            ret_if!(if_not_exists, Ok(Some(ddl_ok(ex.schema_version)))); return Err(DbError::TableExists(table_name));
                        }
                        let meta = Box::pin(self.draft_table((slug, &edb, &table_name), &base_create_sql, parsed_partition)).await?;
                        let job = Box::pin(self.prepare_ddl(guard, [(&meta, false)])).await?;
                        Box::pin(self.publish_ddl(guard, &job, vec![meta])).await.map(|v| Some(ddl_ok(v)))
                    }
                    DistributedPlan::DropPartitionedTable { meta, .. } => {
                        let mut tables = vec![(*meta).clone()]; tables.extend(self.global_indexes(&meta)?.into_iter().map(|m| (*m).clone()));
                        let job = Box::pin(self.prepare_ddl(guard, tables.iter().map(|m| (m, true)))).await?;
                        Box::pin(self.publish_ddl(guard, &job, vec![])).await.map(|v| Some(ddl_ok(v)))
                    }
                    DistributedPlan::TruncatePartitionedTable { meta } => Box::pin(self.exec_truncate_partitioned_table(guard, &meta)).await.map(Some),
                    DistributedPlan::AlterPartitionedTable { meta, sql } => Box::pin(self.exec_alter_partitioned_table(guard, &meta, &sql)).await.map(Some),
                    DistributedPlan::CreateGlobalIndex { meta, unique, index_name, columns } => Box::pin(self.exec_create_global_index(guard, &meta, unique, &index_name, &columns)).await.map(Some),
                    DistributedPlan::SplitPartition { meta, target_partition, split_at, left_name, right_name, target_cell } => Box::pin(self.exec_generation_split(guard, &meta, (&target_partition, left_name, right_name, target_cell), split_at)).await.map(Some),
                    _ => unreachable!(),
                }?; if let Some(k) = key && let Some(ref o) = out {
                    let mut st = StagedMap::new(); if k.stage(&mut st, &[o.lsn]).is_ok() && let Ok(sts) = self.alloc_u64().await {
                        let _ = Box::pin(self.commit_staged_mutations(slug, sts, st)).await;
                    }
                }
                return Ok(out);
            }
            match plan {
                DistributedPlan::ShowPartitions { meta } => Ok(Some(show_partitions_out(&meta))),
                DistributedPlan::ExplainDistributed { plan_summary, .. } => {
                    let cols = vec![col_m("property", "VARCHAR"), col_m("value", "VARCHAR")];
                    let rows = plan_summary.into_iter().map(|(k, v)| vec![Datum::String(k), Datum::String(v)]).collect();
                    Ok(Some(rows_out(cols, rows, 0)))
                }
                DistributedPlan::DistributedInsert { .. }
                | DistributedPlan::DistributedUpsert { .. }
                | DistributedPlan::DistributedInsertSelect { .. }
                | DistributedPlan::DistributedDml { .. }
                | DistributedPlan::DistributedLimitedDml { .. } => Box::pin(self.exec_autocommit_dml(slug, db, plan, key)).await.map(Some),
                DistributedPlan::DistributedSelect { meta, targets, sql, params, sl }
                    if sl.lock_for_update || sl.lock_for_share => {
                    bail_if!(as_of_lsn.is_some(), unsup_err("AS OF historical read cannot use FOR UPDATE / FOR SHARE"));
                    Box::pin(self.execute_locking_select(slug, meta, targets, sql, params, sl, None)).await.map(Some)
                }
                rp => {
                    let latest = self.tso.allocate().await?.as_u64();
                    let mut rts = (as_of_lsn.is_none() && read_pref == ReadPreference::Replica).then(|| self.replica_snapshot_ts(&rp)).flatten();
                    if let Some(mut v) = rts {
                        let floor = rp.referenced_tables().into_iter().filter_map(|(d, t)| self.catalog.get_cached(slug, &d, &t)?.schema.partition.as_ref().map(|p| p.readable_since)).fold(minimum.max(1), u64::max);
                        let cids = self.plan_replica_cells(&rp).unwrap_or_default(); for attempt in 0..7 {
                            if v >= floor || floor > latest { break; }
                            if attempt == 0 || attempt == 2 { Box::pin(self.refresh_safe_ts_for_cells(&cids)).await; } else { tokio::time::sleep(std::time::Duration::from_millis(50)).await; }
                            match self.replica_snapshot_ts(&rp) { Some(n) => v = n, None => { rts = None; break; } }
                        }
                        rts = rts.and(Some(v).filter(|&t| t > 0));
                    }
                    let ts = as_of_lsn.or(rts.map(|t| t.min(latest))).unwrap_or(latest);
                    bail_if!(ts > latest || ts < minimum, DbError::ReplicaStale { local_lsn: ts.min(latest), required_lsn: minimum.max(ts) });
                    let _read_pin = as_of_lsn.is_none().then(|| self.pin_active_ts(ts));
                    // INV-GC-2: Pin lagging replica snapshot before checking GC safepoint so GC cannot overtake `ts` mid-read.
                    let replica_pin = if rts.is_some() { Some(self.tso.bootstrap.pin_snapshot(ts).await?) } else { None };
                    if as_of_lsn.is_some() || rts.is_some() { bail_if!(ts <= self.tso.bootstrap.number(Control::Gc(0)).await?, DbError::TransactionAborted("expired snapshot".into())); }
                    let out = Box::pin(self.execute_read_plan(slug, rp, ts, read_pref, None, auth_ctx)).await.map(Some);
                    if let Some(pin) = replica_pin { pin.release().await; }
                    out
                }
            }
        }
        async fn exec_autocommit_dml(self: &Arc<Self>, slug: &str, db: &str, plan: DistributedPlan, key: Option<&crate::replay::ReplayKey>) -> DbResult<ExecutionOutput> {
            if key.is_none() && let DistributedPlan::DistributedDml { meta, targets, pk_logical_key: Some(lk), sql, params, .. } = &plan && targets.len() == 1 && !meta.schema.indexes.iter().any(|i| i.is_global) {
                // Phase A5: Serialize hot single-row autocommit writes per (tenant, table, pk)
                // on the same Router BEFORE TSO timestamp allocation, eliminating intra-Router
                // Percolator lock storms while retaining full cross-Router MVCC checks.
                let _turn = self.acquire_hot_key_turn(meta.tenant_id, meta.schema.table_id, lk.clone()).await;
                let (op, pl) = (DistWriteOp::SqlStatements(vec![(sql.clone(), params.clone())]), &targets[0]);
                let (aff, cts) = self.run_1pc_with_retry(meta, &pl.cell_id, None, lk.clone(), pl.partition_id, meta.partition_epoch, op).await?;
                return Ok(ExecutionOutput::affected(aff.into_iter().sum(), None, cts));
            }
            let (sts, mut staged) = (self.tso.allocate().await?.as_u64(), StagedMap::new());
            let _write_pin = self.pin_active_ts(sts);
            if let Some(k) = key && let Some((ts, rows)) = k.lookup(self, slug, sts, crate::replay::preferred_cell(&plan)).await? {
                let aff = *rows.first().ok_or_else(|| cor_err("empty replay payload"))?; return Ok(ExecutionOutput::affected(aff, None, ts));
            }
            // A plain single-key insert returns no intermediate Stage result.
            // The cell validates the row under the write gate and commits the
            // exact key synchronously before exposing its affected-row count.
            if self.direct_insert && key.is_none()
                && let DistributedPlan::DistributedInsert { meta, per_partition_rows, ignore: false } = &plan
                && let [(pid, row)] = per_partition_rows.as_slice()
                && let Some(pl) = direct_insert_target(meta, *pid, row)?
            {
                let pk = encode_mvcc_row_logical_key(&row_io::encode_table_pk_suffix(&meta.schema, row));
                let op = DistWriteOp::InsertRows { rows: vec![row.clone()], ignore: false };
                let (aff, cts) = self.run_1pc_with_retry(meta, &pl.cell_id, Some(sts), pk, *pid, meta.partition_epoch, op).await?;
                self.direct_inserts.fetch_add(1, Ordering::Relaxed);
                return Ok(ExecutionOutput::affected(aff.into_iter().sum(), None, cts));
            }
            let mut out = self.stage_plan_into_map(slug, db, sts, plan, &mut staged).await?;
            if let Some(k) = key { k.stage(&mut staged, &[out.rows_affected])?; }
            out.lsn = self.commit_staged_mutations(slug, sts, staged).await?; Ok(out)
        }
        #[allow(clippy::too_many_arguments)]
        pub(crate) async fn partial_read_retry(&self, meta: &GlobalTableMeta, extra_meta: Option<&GlobalTableMeta>, cid: &str, read_ts: u64, read_pref: ReadPreference, op: impl std::borrow::Borrow<DistReadOp>) -> DbResult<DistRpcResp> {
            let op = op.borrow();
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
            let (mut force_p, mut busy) = (read_pref == ReadPreference::Primary, 0u64);
            // A Cell reports just the first blocking lock. Retrying the same
            // snapshot may uncover another already decided transaction.
            let mut attempts = BTreeMap::<u64, usize>::new(); let mut resolution_start = None; let mut resolutions = 0; loop {
                let (target, rep) = match self.pick_read_target(cid, read_ts, read_pref, force_p) {
                    Err(DbError::WriterFenced) if force_p || read_pref != ReadPreference::Replica =>
                        (self.cell_pool(cid)?.primary_for_dispatch(deadline).await?, false),
                    result => result?,
                };
                let req = DistRpcReq::PartialRead(meta.tenant_slug.clone(), meta.db_name.clone(), read_ts, if rep { 10 } else { 0 }, op.clone());
                let (blocked, result) = match self.read_target(cid, &target, rep, req, deadline).await {
                    Ok(DistRpcResp::InputLocked(i, e)) => {
                        let table = match (i, extra_meta) {
                            (0, Some(_)) => meta,
                            // A broadcast probe or filtered aggregate reads one local
                            // table. Its scan still identifies a lock as input zero.
                            (0, None) if matches!(op, DistReadOp::CellTask(_, None, _)) => meta,
                            (1, Some(right)) => right,
                            _ => return Err(cor_err("unknown blocked join input")),
                        }; (table, Err(e))
                    }
                    // A legacy response without the input identity is retryable,
                    // but cannot authorize recovery in either table.
                    Err(e @ DbError::KeyLocked { .. }) if extra_meta.is_some() => return Err(e), other => (meta, other),
                }; match result {
                    Ok(r) => return Ok(r),
                    Err(e @ (DbError::ServerBusy(_) | DbError::TransactionAborted(_) | DbError::ReplicaStale { .. } | DbError::WriteConflict(_) | DbError::StalePartitionEpoch { .. } | DbError::TableNotFound(_))) if rep && read_pref != ReadPreference::Replica => {
                        when!(matches!(e, DbError::ServerBusy(_)) => target.healthy.store(false, Ordering::Release)); force_p = true;
                    }
                    Err(DbError::KeyLocked { primary_key_hex, primary_partition, start_ts, ttl_ms }) => {
                        let since = resolution_start.get_or_insert_with(std::time::Instant::now); let n = attempts.entry(start_ts).or_default();
                        bail_if!(*n >= MAX_RETRIES_PER_LOCK || resolutions >= MAX_LOCK_RESOLUTIONS
                            || since.elapsed() >= READ_LOCK_BUDGET, DbError::LockWaitTimeout);
                        *n += 1; resolutions += 1;
                        let r = self.resolve_encountered_lock_ttl(blocked, &primary_key_hex, primary_partition, start_ts, read_ts, ttl_ms, Some(cid)).await;
                        match r {
                            Ok(()) | Err(DbError::TransactionAborted(_) | DbError::WriteConflict(_)) => {}
                            Err(DbError::ServerBusy(_)) if busy < 2 => { busy += 1; tokio::time::sleep(std::time::Duration::from_millis(50 * busy)).await; }
                            Err(e) => return Err(e),
                        }
                    }
                    Err(e) => { when!(rep && matches!(e, DbError::ServerBusy(_)) => target.healthy.store(false, Ordering::Release)); return Err(e); }
                }
            }
        }
        async fn draft_table(&self, key: (&str, &str, &str), base_sql: &str, part: ParsedPartitionClause) -> DbResult<GlobalTableMeta> {
            let cells = self.cell_ids();
            self.draft_table_on_cells(key, base_sql, part, &cells).await
        }
        async fn draft_table_on_cells(&self, (slug, db, tbl): (&str, &str, &str), base_sql: &str, part: ParsedPartitionClause, cells: &[String]) -> DbResult<GlobalTableMeta> {
            bail_if!(cells.is_empty(), sto_err("no healthy cells registered"));
            let gid = self.catalog.store().alloc_global_table_id().await?;
            let req = DistRpcReq::DraftTable(TableTarget::new(slug, db, tbl), base_sql.into(), gid, build_part_spec(part.kind, cells)?, part.partition_group);
            let DistRpcResp::Created(tid, db_id, schema) = self.rpc_cell(&cells[0], &req).await? else { return Err(int_err("expected Created")); };
            Ok(mk_global_meta(slug, db, tid, db_id, schema))
        }
        /// Phase C2: Try executing single-table `CREATE TABLE ... PARTITION BY` or single-table
        /// `DROP TABLE` (without global indexes) through the Google F1 table-level DDL path when
        /// etcd is configured, avoiding cluster-wide `access/request/w/` pauses.
        /// Returns `Ok(None)` when the statement is not eligible or blocked by a legacy cluster DDL
        /// so the caller seamlessly falls back to the exclusive legacy DDL path.
        #[allow(clippy::too_many_arguments)]
        pub(crate) async fn try_execute_f1_table_ddl(
            self: &Arc<Self>,
            slug: &str,
            db: &str,
            sql: &str,
            params: &[Datum],
            auth_ctx: Option<&TenantContext>,
            key: Option<&crate::replay::ReplayKey>,
        ) -> DbResult<Option<ExecutionOutput>> {
            let Some(etcd) = self.tso.bootstrap.etcd.clone() else { return Ok(None); };
            if self.schema_lease.is_legacy_ddl_active() || self.schema_lease.is_exclusive_active() {
                return Ok(None);
            }
            let _ = self.catalog.refresh().await?;
            let Some(plan) = plan_distributed_sql(slug, db, sql, params, &self.catalog)? else { return Ok(None); };
            let eligible = match &plan {
                DistributedPlan::CreatePartitionedTable { .. } => true,
                DistributedPlan::DropPartitionedTable { meta, .. } => self.global_indexes(meta)?.is_empty(),
                _ => false,
            };
            if !eligible { return Ok(None); }
            if let Some(ctx) = auth_ctx { check_plan_rbac(ctx, &plan)?; }
            if let Some(k) = key {
                let ts = self.alloc_u64().await?;
                if let Some((_, aff)) = k.lookup(self, slug, ts, None).await? {
                    return Ok(Some(ddl_ok(aff.first().copied().unwrap_or(0))));
                }
            }
            let f1_res = match plan {
                DistributedPlan::CreatePartitionedTable { db: edb, table_name, base_create_sql, parsed_partition, if_not_exists } => {
                    if let Some(ex) = self.catalog.get_cached(slug, &edb, &table_name) {
                        ret_if!(if_not_exists, Ok(Some(ddl_ok(ex.schema_version))));
                        return Err(DbError::TableExists(table_name));
                    }
                    let healthy: Vec<String> = self.cell_ids().into_iter().filter(|c| self.is_cell_healthy(c)).collect();
                    let cells = if healthy.is_empty() { self.cell_ids() } else { healthy };
                    let meta = Box::pin(self.draft_table_on_cells((slug, &edb, &table_name), &base_create_sql, parsed_partition, &cells)).await?;
                    match self.exec_f1_create_table(&etcd, meta).await {
                        Ok(v) => Ok(Some(ddl_ok(v))),
                        Err(DbError::WriteConflict(ref m)) if m.contains("blocked by exclusive DDL") => Ok(None),
                        Err(e) => Err(e),
                    }
                }
                DistributedPlan::DropPartitionedTable { meta, .. } => {
                    match self.exec_f1_drop_table(&etcd, (*meta).clone()).await {
                        Ok(v) => Ok(Some(ddl_ok(v))),
                        Err(DbError::WriteConflict(ref m)) if m.contains("blocked by exclusive DDL") => Ok(None),
                        Err(e) => Err(e),
                    }
                }
                _ => unreachable!(),
            }?;
            if let Some(k) = key && let Some(ref o) = f1_res {
                let mut st = StagedMap::new();
                if k.stage(&mut st, &[o.lsn]).is_ok() && let Ok(sts) = self.alloc_u64().await {
                    let _ = Box::pin(self.commit_staged_mutations(slug, sts, st)).await;
                }
            }
            Ok(f1_res)
        }
        async fn exec_truncate_partitioned_table(&self, guard: &crate::control::Access, meta: &GlobalTableMeta) -> DbResult<ExecutionOutput> {
            let cut = self.tso.allocate().await?.as_u64();
            let mut next_tables = Vec::new();
            for orig in std::iter::once(meta.clone()).chain(self.global_indexes(meta)?.into_iter().map(|m| (*m).clone())) {
                let mut cand = orig.clone();
                cand.schema.schema_version += 1;
                let spec = cand.schema.partition.as_mut().ok_or_else(|| sem_err("not partitioned"))?;
                spec.previous_storage_id = orig.physical_id();
                spec.storage_id = self.catalog.store().alloc_global_table_id().await?;
                spec.readable_since = cut;
                next_tables.push(cand);
            }
            let job = self.prepare_ddl(guard, next_tables.iter().map(|m| (m, false))).await?;
            self.publish_ddl(guard, &job, next_tables).await.map(ddl_ok)
        }
        async fn exec_alter_partitioned_table(&self, guard: &crate::control::Access, meta: &GlobalTableMeta, alter_sql: &str) -> DbResult<ExecutionOutput> {
            use sqlparser::ast::{AlterColumnOperation as Aco, AlterTableOperation as Ato, ColumnOption as Co, Statement, TableConstraint as Tc};
            let parsed = simpledb_sql::parser::parse_mysql_sql(alter_sql)?;
            let Some(Statement::AlterTable(at)) = parsed.statements.into_iter().next() else {
                return Err(sem_err("expected ALTER TABLE"));
            };
            let mut new_schema = meta.schema.clone();
            let pcols: Vec<String> = new_schema.partition.as_ref().map(|p| p.partition_columns().into_iter().map(str::to_owned).collect()).unwrap_or_default();
            let is_pk_or_part = |s: &simpledb_catalog::TableSchema, name: &str| {
                s.primary_key.iter().any(|p| p.eq_ignore_ascii_case(name))
                    || pcols.iter().any(|p| p.eq_ignore_ascii_case(name))
            };
            for op in at.operations {
                match op {
                    Ato::AddColumn { column_def, .. } => {
                        let cname = expr::ident_name(&column_def.name);
                        bail_if!(cname.eq_ignore_ascii_case("_rowid") || new_schema.column_index(&cname).is_some(), sem_err(format!("invalid or duplicate column '{cname}'")));
                        let dt = expr::sql_type_to_data_type(&column_def.data_type)?;
                        let (mut nullable, mut def_sql, mut coll, mut comment) = (true, None, new_schema.default_collation, None);
                        for opt in column_def.options {
                            match opt.option {
                                Co::NotNull => nullable = false,
                                Co::Null => nullable = true,
                                Co::Default(e) => def_sql = Some(simpledb_sql::parser::format_mysql_node(&e)),
                                Co::Collation(c) => coll = simpledb_common::Collation::from_name(&c.to_string()),
                                Co::Comment(s) => comment = Some(s),
                                Co::Unique(_) => {
                                    let idx = IndexDef {
                                        index_id: new_schema.next_index_id, name: format!("uk_{cname}"),
                                        columns: vec![cname.clone()], is_unique: true, is_global: false,
                                        kind: IndexKind::BTree, state: IndexState::Ready, col_desc: vec![], prefix_lens: vec![],
                                    };
                                    new_schema.next_index_id += 1;
                                    new_schema.indexes.push(idx);
                                }
                                Co::Check(e) => {
                                    let ck_name = opt.name.map(|i| expr::ident_name(&i)).unwrap_or_else(|| format!("chk_{cname}"));
                                    new_schema.check_constraints.push(simpledb_catalog::CheckConstraintDef { name: ck_name, expr_sql: simpledb_sql::parser::format_mysql_node(&e) });
                                }
                                o => return Err(unsup_err(format!("unsupported ADD COLUMN option on partitioned table: {o}"))),
                            }
                        }
                        let cid = new_schema.next_col_id;
                        new_schema.next_col_id = cid.checked_add(1).ok_or_else(|| sem_err("column ID limit exceeded"))?;
                        new_schema.columns.push(simpledb_catalog::ColumnDef {
                            col_id: cid, name: cname, data_type: dt, declared_type: Some(column_def.data_type.to_string()),
                            nullable, default_expr_sql: def_sql, auto_increment: false, collation: coll,
                            generated: None, on_update_precision: None, comment,
                        });
                    }
                    Ato::DropColumn { column_names, if_exists, .. } => {
                        for col_id in column_names {
                            let cname = expr::ident_name(&col_id);
                            let Some(pos) = new_schema.column_index(&cname) else {
                                if if_exists { continue; } else { return Err(DbError::ColumnNotFound(cname)); }
                            };
                            bail_if!(is_pk_or_part(&new_schema, &cname), sem_err(format!("cannot drop PRIMARY KEY or partition column '{cname}'")));
                            bail_if!(new_schema.indexes.iter().any(|i| i.columns.iter().any(|c| c.eq_ignore_ascii_case(&cname))), sem_err(format!("cannot drop indexed column '{cname}'")));
                            new_schema.columns.remove(pos);
                        }
                    }
                    Ato::RenameColumn { old_column_name, new_column_name } => {
                        let (old_n, new_n) = (expr::ident_name(&old_column_name), expr::ident_name(&new_column_name));
                        let pos = new_schema.column_index(&old_n).ok_or_else(|| DbError::ColumnNotFound(old_n.clone()))?;
                        bail_if!(new_schema.column_index(&new_n).is_some(), sem_err(format!("duplicate column '{new_n}'")));
                        new_schema.columns[pos].name = new_n.clone();
                        for pk in &mut new_schema.primary_key { if pk.eq_ignore_ascii_case(&old_n) { *pk = new_n.clone(); } }
                        for idx in &mut new_schema.indexes {
                            for c in &mut idx.columns { if c.eq_ignore_ascii_case(&old_n) { *c = new_n.clone(); } }
                        }
                        if let Some(ref mut ps) = new_schema.partition {
                            match &mut ps.strategy {
                                PartitionStrategy::Hash { columns, .. } | PartitionStrategy::Key { columns, .. } => {
                                    for c in columns { if c.eq_ignore_ascii_case(&old_n) { *c = new_n.clone(); } }
                                }
                                PartitionStrategy::Range { column, .. } => {
                                    if column.eq_ignore_ascii_case(&old_n) { *column = new_n.clone(); }
                                }
                            }
                        }
                    }
                    Ato::ModifyColumn { col_name, data_type, options, .. } => {
                        let cname = expr::ident_name(&col_name);
                        let pos = new_schema.column_index(&cname).ok_or_else(|| DbError::ColumnNotFound(cname.clone()))?;
                        let new_dt = expr::sql_type_to_data_type(&data_type)?;
                        if is_pk_or_part(&new_schema, &cname) {
                            bail_if!(new_schema.columns[pos].data_type != new_dt, sem_err(format!("cannot change type of PK/partition column '{cname}'")));
                        }
                        let (mut nullable, mut def_sql, mut coll, mut comment) = (true, None, new_schema.columns[pos].collation, new_schema.columns[pos].comment.clone());
                        for opt in options {
                            match opt {
                                Co::NotNull => nullable = false, Co::Null => nullable = true,
                                Co::Default(e) => def_sql = Some(simpledb_sql::parser::format_mysql_node(&e)),
                                Co::Collation(c) => coll = simpledb_common::Collation::from_name(&c.to_string()),
                                Co::Comment(s) => comment = Some(s),
                                _ => {}
                            }
                        }
                        if is_pk_or_part(&new_schema, &cname) {
                            bail_if!(new_schema.columns[pos].collation != coll, sem_err(format!("cannot change collation of PK/partition column '{cname}'")));
                        }
                        new_schema.columns[pos].data_type = new_dt;
                        new_schema.columns[pos].declared_type = Some(data_type.to_string());
                        new_schema.columns[pos].nullable = nullable;
                        new_schema.columns[pos].default_expr_sql = def_sql;
                        new_schema.columns[pos].collation = coll;
                        new_schema.columns[pos].comment = comment;
                    }
                    Ato::ChangeColumn { old_name, new_name, data_type, options, .. } => {
                        let (old_n, new_n) = (expr::ident_name(&old_name), expr::ident_name(&new_name));
                        let pos = new_schema.column_index(&old_n).ok_or_else(|| DbError::ColumnNotFound(old_n.clone()))?;
                        let new_dt = expr::sql_type_to_data_type(&data_type)?;
                        if is_pk_or_part(&new_schema, &old_n) {
                            bail_if!(new_schema.columns[pos].data_type != new_dt, sem_err(format!("cannot change type of PK/partition column '{old_n}'")));
                        }
                        let (mut nullable, mut def_sql, mut coll, mut comment) = (true, None, new_schema.columns[pos].collation, new_schema.columns[pos].comment.clone());
                        for opt in options {
                            match opt {
                                Co::NotNull => nullable = false, Co::Null => nullable = true,
                                Co::Default(e) => def_sql = Some(simpledb_sql::parser::format_mysql_node(&e)),
                                Co::Collation(c) => coll = simpledb_common::Collation::from_name(&c.to_string()),
                                Co::Comment(s) => comment = Some(s),
                                _ => {}
                            }
                        }
                        new_schema.columns[pos].name = new_n.clone();
                        new_schema.columns[pos].data_type = new_dt;
                        new_schema.columns[pos].declared_type = Some(data_type.to_string());
                        new_schema.columns[pos].nullable = nullable;
                        new_schema.columns[pos].default_expr_sql = def_sql;
                        new_schema.columns[pos].collation = coll;
                        new_schema.columns[pos].comment = comment;
                        if !old_n.eq_ignore_ascii_case(&new_n) {
                            for pk in &mut new_schema.primary_key { if pk.eq_ignore_ascii_case(&old_n) { *pk = new_n.clone(); } }
                            for idx in &mut new_schema.indexes {
                                for c in &mut idx.columns { if c.eq_ignore_ascii_case(&old_n) { *c = new_n.clone(); } }
                            }
                        }
                    }
                    Ato::AlterColumn { column_name, op } => {
                        let cname = expr::ident_name(&column_name);
                        let pos = new_schema.column_index(&cname).ok_or_else(|| DbError::ColumnNotFound(cname.clone()))?;
                        match op {
                            Aco::SetDefault { value } => new_schema.columns[pos].default_expr_sql = Some(simpledb_sql::parser::format_mysql_node(&value)),
                            Aco::DropDefault => new_schema.columns[pos].default_expr_sql = None,
                            Aco::SetNotNull => new_schema.columns[pos].nullable = false,
                            Aco::DropNotNull => {
                                bail_if!(new_schema.primary_key.iter().any(|p| p.eq_ignore_ascii_case(&cname)), sem_err("PRIMARY KEY cannot be NULL"));
                                new_schema.columns[pos].nullable = true;
                            }
                            other => return Err(unsup_err(format!("unsupported ALTER COLUMN on partitioned table: {other}"))),
                        }
                    }
                    Ato::AddConstraint { constraint, .. } => match constraint {
                        Tc::Index(ix) => {
                            let cols: Vec<String> = ix.columns.iter().map(|c| c.column.expr.to_string().trim_matches('`').into()).collect();
                            for c in &cols { bail_if!(new_schema.column_index(c).is_none(), DbError::ColumnNotFound(c.clone())); }
                            let nm = ix.name.map(|i| expr::ident_name(&i)).unwrap_or_else(|| format!("idx_{}", new_schema.next_index_id));
                            bail_if!(new_schema.indexes.iter().any(|i| i.name.eq_ignore_ascii_case(&nm)), DbError::IndexExists(nm));
                            let idx = IndexDef {
                                index_id: new_schema.next_index_id, name: nm, columns: cols, is_unique: false, is_global: false,
                                kind: IndexKind::BTree, state: IndexState::Ready, col_desc: vec![], prefix_lens: vec![],
                            };
                            new_schema.next_index_id += 1; new_schema.indexes.push(idx);
                        }
                        Tc::Unique(uk) => {
                            let cols: Vec<String> = uk.columns.iter().map(|c| c.column.expr.to_string().trim_matches('`').into()).collect();
                            for c in &cols { bail_if!(new_schema.column_index(c).is_none(), DbError::ColumnNotFound(c.clone())); }
                            let nm = uk.name.map(|i| expr::ident_name(&i)).unwrap_or_else(|| format!("uk_{}", new_schema.next_index_id));
                            bail_if!(new_schema.indexes.iter().any(|i| i.name.eq_ignore_ascii_case(&nm)), DbError::IndexExists(nm));
                            let idx = IndexDef {
                                index_id: new_schema.next_index_id, name: nm, columns: cols, is_unique: true, is_global: false,
                                kind: IndexKind::BTree, state: IndexState::Ready, col_desc: vec![], prefix_lens: vec![],
                            };
                            new_schema.next_index_id += 1; new_schema.indexes.push(idx);
                        }
                        Tc::Check(ck) => {
                            let nm = ck.name.map(|i| expr::ident_name(&i)).unwrap_or_else(|| format!("chk_{}", new_schema.check_constraints.len() + 1));
                            new_schema.check_constraints.push(simpledb_catalog::CheckConstraintDef { name: nm, expr_sql: simpledb_sql::parser::format_mysql_node(&ck.expr) });
                        }
                        other => return Err(unsup_err(format!("unsupported ADD CONSTRAINT on partitioned table: {other}"))),
                    },
                    Ato::DropIndex { name } => {
                        let nm = expr::ident_name(&name);
                        bail_if!(new_schema.indexes.iter().any(|i| i.name.eq_ignore_ascii_case(&nm) && i.is_global), unsup_err("cannot drop global index via local DROP INDEX"));
                        let before = new_schema.indexes.len();
                        new_schema.indexes.retain(|i| !i.name.eq_ignore_ascii_case(&nm));
                        bail_if!(new_schema.indexes.len() == before, DbError::IndexNotFound(nm));
                    }
                    Ato::DropConstraint { name, if_exists, .. } => {
                        let nm = expr::ident_name(&name);
                        let before = new_schema.check_constraints.len();
                        new_schema.check_constraints.retain(|c| !c.name.eq_ignore_ascii_case(&nm));
                        bail_if!(!if_exists && new_schema.check_constraints.len() == before, sem_err(format!("constraint '{nm}' not found")));
                    }
                    other => return Err(unsup_err(format!("unsupported ALTER TABLE operation on partitioned table: {other}"))),
                }
            }
            new_schema.schema_version += 1;
            let spec = new_schema.partition.as_mut().ok_or_else(|| sem_err("not partitioned"))?;
            spec.previous_storage_id = meta.physical_id();
            spec.storage_id = self.catalog.store().alloc_global_table_id().await?;
            let mut next = meta.clone();
            next.schema = new_schema;
            let job = self.prepare_ddl(guard, [(&next, false)]).await?;
            self.open_copy(guard, &job).await?;
            let snapshot = self.tso.allocate().await?.as_u64();
            let mut high = snapshot;
            let old_by_cid: std::collections::HashMap<u16, usize> = meta.schema.columns.iter().enumerate().map(|(i, c)| (c.col_id, i)).collect();
            let defaults: Vec<Datum> = next.schema.columns.iter().map(|c| {
                if let Some(ref dsql) = c.default_expr_sql {
                    let e = row_io::parse_single_expr(dsql)?;
                    row_io::cast_column(&expr::eval_expr(&e, &[], &expr::RowScope::default())?, c)
                } else { Ok(Datum::Null) }
            }).collect::<DbResult<_>>()?;
            let src_spec = meta.schema.partition.as_ref().ok_or_else(|| sem_err("not partitioned"))?;
            for cid in src_spec.distinct_cell_ids() {
                let mut cursor = None;
                loop {
                    let (rows, next_c) = self.scan_page(meta, &cid, snapshot, ReadPreference::Primary, cursor).await?;
                    if !rows.is_empty() {
                        let mut transformed = Vec::with_capacity(rows.len());
                        for r in rows {
                            let mut nr = Vec::with_capacity(next.schema.columns.len());
                            for (ni, col) in next.schema.columns.iter().enumerate() {
                                let raw_v = match old_by_cid.get(&col.col_id) {
                                    Some(&oi) => r.get(oi).cloned().unwrap_or(Datum::Null),
                                    None => defaults[ni].clone(),
                                };
                                let v = row_io::cast_column(&raw_v, col)?;
                                bail_if!(!col.nullable && v.is_null(), DbError::NotNullViolation(col.name.clone()));
                                nr.push(v);
                            }
                            row_io::populate_generated_columns(&next.schema, &mut nr)?;
                            simpledb_sql::constraints::check_table_constraints(&next.schema, &nr)?;
                            transformed.push(nr);
                        }
                        high = self.write_generation_page(job.id, &meta.tenant_slug, &next.schema, high, transformed).await?;
                    }
                    let Some(k) = next_c else { break };
                    cursor = Some(k);
                }
            }
            self.seal_generation(&mut next.schema, high).await?;
            self.close_copy(guard, &job).await?;
            self.publish_ddl(guard, &job, vec![next]).await.map(ddl_ok)
        }
        async fn exec_generation_split(&self, guard: &crate::control::Access, meta: &GlobalTableMeta, (target_part, left, right, target_cell): (&str, String, String, Option<String>), split_at: Datum) -> DbResult<ExecutionOutput> {
            let mut upd = meta.schema.clone(); upd.schema_version += 1; let spec = upd.partition.as_mut().ok_or_else(|| sem_err("not partitioned"))?;
            let src_pl = spec.placement_by_name(target_part).ok_or_else(|| sem_err(format!("partition '{target_part}' not found")))?.clone();
            let cells = self.cell_ids();
            let dst = target_cell.unwrap_or_else(|| cells.iter().find(|c| c.as_str() != src_pl.cell_id && self.is_cell_healthy(c)).cloned().unwrap_or(src_pl.cell_id));
            bail_if!(!self.cell_pool(&dst)?.require_primary()?.healthy.load(Ordering::Acquire), crate::busy_err(format!("target cell '{dst}' is unhealthy")));
            let PartitionStrategy::Range { column, .. } = &spec.strategy else { return Err(unsup_err("SPLIT requires RANGE")); };
            let col = &meta.schema.columns[meta.schema.column_index(column).ok_or_else(|| DbError::ColumnNotFound(column.clone()))?];
            let sb = row_io::cast_column(&split_at, col)?;
            spec.split_range_partition(target_part, if matches!(col.data_type, DataType::Enum(_)) { sb } else { expr::normalize_datum_for_collation(&sb, col.collation) }, left, right, dst)?;
            self.publish_generation(guard, meta, upd).await?; self.splits_total.fetch_add(1, Ordering::Relaxed);
            Ok(ddl_ok(self.catalog.cached_version()))
        }
        async fn exec_create_global_index(self: &Arc<Self>, guard: &crate::control::Access, meta: &GlobalTableMeta, unique: bool, idx_name: &str, cols: &[String]) -> DbResult<ExecutionOutput> {
            bail_if!(meta.schema.indexes.iter().any(|i| i.name.eq_ignore_ascii_case(idx_name)), DbError::IndexExists(idx_name.into()));
            let (gtbl, base_sql, part) = build_gidx_ddl(meta, unique, idx_name, cols, self.all_cells().len())?;
            let mut index_meta = self.draft_table((&meta.tenant_slug, &meta.db_name, &gtbl), &base_sql, part).await?; let mut cand = meta.clone();
            cand.schema.schema_version += 1; let idx_id = cand.schema.next_index_id;
            cand.schema.next_index_id += 1; cand.schema.indexes.push(mk_index_def(idx_id, idx_name, cols, unique));
            let idx = cand.schema.indexes.last().unwrap(); let job = self.prepare_ddl(guard, [(&cand, false), (&index_meta, false)]).await?;
            self.copy_generation(guard, &job, meta, &mut index_meta.schema, Some(idx)).await?;
            self.publish_ddl(guard, &job, vec![cand, index_meta]).await.map(ddl_ok)
        }
        pub async fn stage_global_index_deltas(self: &Arc<Self>, slug: &str, db: &str, base: &GlobalTableMeta, deltas: &[(Option<Row>, Option<Row>)], sts: u64, staged: &mut StagedMap) -> DbResult<()> {
            let mut pending = Vec::new();
            for idx in base.schema.indexes.iter().filter(|i| i.is_global) {
                let gtbl = Self::global_index_table_name(base.schema.table_id, &idx.name);
                let gmeta = self.catalog.get_cached(slug, db, &gtbl).ok_or(DbError::TableNotFound(gtbl))?;
                let gspec = gmeta.schema.partition.as_ref().ok_or_else(|| int_err("missing global index partition spec"))?;
                let (mut per_p, build, indexed) = (BTreeMap::<u32, Vec<Row>>::new(), |r: &Row| global_index_row(base, idx, gspec, r), |r: &&Row| indexed_row(base, idx, r));
                for (or, nr) in deltas {
                    let row_lock_ts = or.as_ref().and_then(|r| {
                        let lk = encode_mvcc_row_logical_key(&simpledb_sql::row_io::encode_table_pk_suffix(&base.schema, r));
                        staged.stmt_key_ts_for(base.schema.table_id, &lk)
                    });
                    let (oe, ne) = (or.as_ref().filter(indexed).map(&build).transpose()?, nr.as_ref().filter(indexed).map(&build).transpose()?);
                    if let (Some((_, ok, _)), Some((_, nk, _))) = (&oe, &ne) && ok == nk { continue; }
                    if let Some((gp, olk, _)) = oe && let Some(pl) = gspec.placement_for(gp) {
                        staged.stage_with_override_ts(&gmeta, &pl.cell_id, gp, vec![mk_del_mut(olk)], row_lock_ts)?;
                    }
                    if let Some((gp, nlk, ir)) = ne {
                        if !idx.is_unique && let Some(lts) = row_lock_ts {
                            staged.add_stmt_key_ts(gmeta.schema.table_id, nlk, lts);
                        }
                        per_p.entry(gp).or_default().push(ir);
                    }
                }
                if !per_p.is_empty() {
                    pending.push((gmeta, per_p.into_iter().flat_map(|(pid, rs)| rs.into_iter().map(move |r| (pid, r))).collect()));
                }
            }
            if pending.len() == 1 {
                let (gmeta, rows) = pending.pop().unwrap();
                Box::pin(self.stage_plan_into_map(slug, db, sts, mk_ins_plan(gmeta, rows), staged)).await?;
            } else if pending.len() > 1 {
                // PERF-6b: Stage all independent global index tables concurrently across all Cells.
                let mut futs = Vec::new();
                for (gmeta, rows) in pending {
                    let gspec = gmeta.schema.partition.as_ref().ok_or_else(|| int_err("missing global index partition spec"))?;
                    let mut by_cell = BTreeMap::<String, (u32, Vec<Row>)>::new();
                    for (pid, row) in rows {
                        let pl = gspec.placement_for(pid).ok_or_else(|| int_err("missing placement"))?;
                        by_cell.entry(pl.cell_id.clone()).or_insert_with(|| (pl.partition_id, vec![])).1.push(row);
                    }
                    for (cid, (pid, crows)) in by_cell {
                        let ov = Self::collect_overlay(staged, &gmeta.db_name, &gmeta.schema.name, &cid);
                        let req = DistRpcReq::Stage(meta_target(&gmeta), sts, DistWriteOp::InsertRows { rows: crows, ignore: false }, ov);
                        let gm = gmeta.clone();
                        futs.push(async move {
                            let (_, muts, _) = self.stage_cell_retry(&gm, &cid, sts, &req).await?;
                            Ok::<_, DbError>((gm, cid, pid, muts))
                        });
                    }
                }
                for (gm, cid, pid, muts) in futures::future::try_join_all(futs).await? {
                    if !muts.is_empty() { staged.stage(&gm, &cid, pid, muts)?; }
                }
            }
            Ok(())
        }
        /// Phase 2.4: Distributed `SELECT ... FOR UPDATE / FOR SHARE` using in-memory pessimistic locks
        /// (`LockKind::Pessimistic`, 0 WAL RTT), canonical `(cell_id, key)` lock ordering, FIFO wait queues,
        /// deadlock detection, and `for_update_ts` write-conflict refresh retries.
        #[allow(clippy::too_many_arguments)]
        async fn execute_locking_select(
            self: &Arc<Self>, _slug: &str, meta: Arc<GlobalTableMeta>, targets: Vec<PartitionPlacement>,
            sql: String, params: Vec<Datum>, sl: SortLimit, mut sess: Option<&mut crate::dist_txn::DistTxSession>,
        ) -> DbResult<ExecutionOutput> {
            if targets.is_empty() {
                let ts = self.alloc_u64().await?; return Ok(rows_out(pruned_select_cols(&meta.schema, &sql, sl.hidden), vec![], ts));
            }
            let lock_ts = match sess.as_deref_mut() { Some(s) => *s.write_ts.get_or_insert(s.start_ts), None => self.alloc_u64().await? };
            let target_base = meta_target(&meta); let mut already_held: HashSet<(String, Bytes)> = HashSet::new(); if let Some(s) = sess.as_deref() {
                for (t, cid, ks) in &s.pessimistic_locks {
                    if t.db.eq_ignore_ascii_case(&meta.db_name) && t.table.eq_ignore_ascii_case(&meta.schema.name) {
                        for k in ks { already_held.insert((cid.clone(), k.clone())); }
                    }
                }
            }
            let pk_cols = meta.schema.pk_col_indices(); let spec = meta.schema.partition.as_ref().ok_or_else(|| int_err("missing partition spec"))?;
            let allow_refresh = sess.as_deref().is_none_or(|s| simpledb_common::IsolationRules::allow_lock_refresh(&simpledb_common::IsolationPolicy::new(s.isolation)));
            let fixed_snap_ts = sess.as_deref().map(|s| s.start_ts);
            'attempt: for attempt in 0..=16usize {
                let mut for_update_ts = if allow_refresh {
                    self.alloc_u64().await?
                } else {
                    fixed_snap_ts.unwrap_or(lock_ts)
                };
                if allow_refresh && let Some(s) = sess.as_deref() { for_update_ts = for_update_ts.max(s.for_update_ts); }
                let futs: Vec<_> = dedup_cells(&targets).into_iter().map(|cid| {
                    let ov = sess.as_deref().map_or_else(Vec::new, |s| Self::collect_overlay(&s.staged, &meta.db_name, &meta.schema.name, &cid));
                    let (m, op) = (meta.clone(), DistReadOp::Select(target_base.clone(), sql.clone(), params.clone(), ov));
                    async move { self.partial_read_retry(&m, None, &cid, for_update_ts, ReadPreference::Primary, op).await }
                }).collect(); let (mut cols, mut rows) = collect_bounded_rows(futs).await?;
                let pk_rows = sort_and_slice_named_extract_pk(&mut cols, &mut rows, &sl)?;
                let mut new_locks: BTreeMap<String, Vec<(u32, Bytes)>> = BTreeMap::new(); for pk_vals in pk_rows {
                    let norm: Vec<Datum> = pk_cols.iter()
                        .zip(&pk_vals).map(|(&ci, d)| expr::normalize_datum_for_collation(d, meta.schema.columns[ci].collation)).collect();
                    let sfx = encode_pk_suffix(&norm); let pid = dist_plan::partition_for_pk(&meta.schema, &sfx)?;
                    let lk = encode_mvcc_row_logical_key(&sfx);
                    let pl = spec.placement_for(pid).ok_or_else(|| cor_err("missing placement for locked row"))?;
                    if !already_held.contains(&(pl.cell_id.clone(), lk.clone())) { new_locks.entry(pl.cell_id.clone()).or_default().push((pid, lk)); }
                }
                if new_locks.is_empty() {
                    if allow_refresh && let Some(s) = sess.as_deref_mut() { s.for_update_ts = s.for_update_ts.max(for_update_ts); }
                    return Ok(rows_out(cols, rows, for_update_ts));
                }
                let first_loc = new_locks.iter()
                    .next().and_then(|(cid, ks)| ks.first().map(|(pid, k)| (target_base.clone(), cid.clone(), *pid, k.clone()))).unwrap();
                let (p_tgt, p_cid, p_part, p_key) = sess.as_deref().and_then(|s| s.pessimistic_primary.clone()).unwrap_or_else(|| first_loc.clone());
                let mut attempt_acquired = crate::dist_txn::PessLockDropGuard::new(self.clone(), lock_ts);
                for (cid, mut pid_ks) in new_locks {
                    pid_ks.sort_by(|a, b| a.1.cmp(&b.1)); pid_ks.dedup_by(|a, b| a.1 == b.1);
                    let keys: Vec<Bytes> = pid_ks.into_iter().map(|(_, k)| k).collect(); let same_tbl = p_tgt.db.eq_ignore_ascii_case(&meta.db_name)
                        && p_tgt.table.eq_ignore_ascii_case(&meta.schema.name);
                    let pk_ref = if same_tbl { p_key.clone() } else { crate::dist_txn::primary_reference(&p_tgt, &p_cid, &p_key)? };
                    let req = DistRpcReq::AcquirePessimisticLock {
                        target: target_base.clone(), start_ts: lock_ts, for_update_ts, primary_key: pk_ref,
                        primary_partition: p_part, ttl_ms: self.cfg.lock_ttl_ms, wait_timeout_ms: 5_000, keys,
                    }; match self.rpc_cell(&cid, &req).await {
                        Ok(DistRpcResp::PessimisticLocked(locked)) => { attempt_acquired.push((target_base.clone(), cid, locked)); }
                        Ok(_) => {
                            attempt_acquired.release().await;
                            return Err(int_err("expected PessimisticLocked"));
                        }
                        Err(DbError::WriteConflict(_)) if allow_refresh && attempt < 16 => {
                            attempt_acquired.release().await;
                            tokio::time::sleep(std::time::Duration::from_millis(((attempt as u64 + 1) * 2).min(16))).await;
                            self.tx_retries_total.fetch_add(1, Ordering::Relaxed);
                            continue 'attempt;
                        }
                        Err(DbError::KeyLocked { primary_key_hex, primary_partition, start_ts: lts, ttl_ms }) if attempt < 16 => {
                            attempt_acquired.release().await;
                            let _ = self.resolve_encountered_lock_ttl(&meta, &primary_key_hex, primary_partition, lts, for_update_ts, ttl_ms, Some(&cid)).await;
                            self.tx_retries_total.fetch_add(1, Ordering::Relaxed);
                            continue 'attempt;
                        }
                        Err(e) => { attempt_acquired.release().await; return Err(e); }
                    }
                }
                let acquired_vec = attempt_acquired.take_locks();
                if let Some(s) = sess.as_deref_mut() {
                    if s.pessimistic_primary.is_none() { s.pessimistic_primary = Some(first_loc); }
                    if allow_refresh {
                        for (_, _, ks) in &acquired_vec {
                            for k in ks {
                                if !s.staged.has_key(meta.schema.table_id, k) {
                                    s.locked_key_ts.entry((meta.schema.table_id, k.clone()))
                                        .and_modify(|ts| *ts = (*ts).max(for_update_ts)).or_insert(for_update_ts);
                                }
                            }
                        }
                        s.for_update_ts = s.for_update_ts.max(for_update_ts);
                    }
                    s.pessimistic_locks.extend(acquired_vec);
                } else { self.release_pessimistic_locks(lock_ts, acquired_vec).await; }
                return Ok(rows_out(cols, rows, for_update_ts));
            }
            Err(conflict_err("pessimistic SELECT FOR UPDATE exceeded retry budget"))
        }
        async fn sort_and_slice_offload(mut cols: Vec<ColumnMeta>, mut rows: Vec<Row>, sl: SortLimit) -> DbResult<(Vec<ColumnMeta>, Vec<Row>)> {
            if rows.len() > 4_096 {
                tokio::task::spawn_blocking(move || { sort_and_slice_named(&mut cols, &mut rows, &sl)?; Ok((cols, rows)) }).await
                .map_err(|e| int_err(format!("distributed sort worker: {e}")))?
            } else { sort_and_slice_named(&mut cols, &mut rows, &sl)?; Ok((cols, rows)) }
        }
        async fn fanout_rows(&self, (meta, extra): (&Arc<GlobalTableMeta>, Option<&Arc<GlobalTableMeta>>), targets: &[PartitionPlacement], read: (u64, ReadPreference), sl: &SortLimit, mk: impl Fn(&str) -> DistReadOp) -> DbResult<ExecutionOutput> {
            let futs: Vec<_> = dedup_cells(targets).into_iter().map(|cid| {
                let (m, em, op) = (meta.clone(), extra.cloned(), mk(&cid));
                async move { self.partial_read_retry(&m, em.as_deref(), &cid, read.0, read.1, op).await }
            }).collect(); Self::finish_rows(futs, read.0, sl).await
        }
        pub(crate) async fn finish_rows(futs: Vec<impl Future<Output = DbResult<DistRpcResp>>>, ts: u64, sl: &SortLimit) -> DbResult<ExecutionOutput> {
            let (cols, rows) = collect_bounded_rows(futs).await?; let (cols, rows) = Self::sort_and_slice_offload(cols, rows, sl.clone()).await?;
            Ok(rows_out(cols, rows, ts))
        }
        #[allow(clippy::too_many_arguments)]
        pub(crate) async fn execute_read_plan(self: &Arc<Self>, slug: &str, plan: DistributedPlan, read_ts: u64, read_pref: ReadPreference, tx_staged: Option<&StagedMap>, auth_ctx: Option<&TenantContext>) -> DbResult<ExecutionOutput> {
            for (db, tbl) in plan.referenced_tables() {
                if let Some(m) = self.catalog.get_cached(slug, &db, &tbl) {
                    bail_if!(!m.state.is_readable(), conflict_err("table schema is changing; retry"));
                    if m.schema.partition.as_ref().is_some_and(|p| read_ts < p.readable_since) {
                        return Err(conflict_err("snapshot predates partition generation"));
                    }
                }
            }
            let eff_pref = if tx_staged.is_some() { ReadPreference::Primary } else { read_pref }; let read = (read_ts, eff_pref);
            let ov = |m: &GlobalTableMeta, cid: &str| tx_staged.map_or_else(Vec::new, |st| Self::collect_overlay(st, &m.db_name, &m.schema.name, cid));
            match plan {
                DistributedPlan::DistributedWindow { meta, targets, sql, params, .. } => {
                    let (scan_sql, col_indices) = simpledb_sql::dist_cell::build_window_cell_scan_sql(&meta.schema, &sql, &params)?;
                    let qos = self.build_query_qos(slug, auth_ctx);
                    let mut full_rows = Vec::new();
                    if !targets.is_empty() {
                        let futs: Vec<_> = dedup_cells(&targets).into_iter().map(|cid| {
                            let (m, op) = (meta.clone(), DistReadOp::Select(meta_target(&meta), scan_sql.clone(), Vec::new(), ov(&meta, &cid)));
                            async move { self.partial_read_retry(&m, None, &cid, read_ts, eff_pref, op).await }
                        }).collect();
                        let (_, raw_rows) = collect_bounded_rows(futs).await?;
                        let width = meta.schema.columns.len();
                        full_rows.reserve(raw_rows.len());
                        for (i, r) in raw_rows.into_iter().enumerate() {
                            if (i & 255) == 0 { qos.check_deadline()?; }
                            let mut sparse = vec![Datum::Null; width];
                            for (src_i, &dst_i) in col_indices.iter().enumerate() {
                                if let Some(val) = r.get(src_i) && dst_i < width { sparse[dst_i] = val.clone(); }
                            }
                            qos.try_alloc(simpledb_sql::qos::approx_row_bytes(&sparse))?;
                            full_rows.push(sparse);
                        }
                    }
                    simpledb_sql::dist_cell::eval_distributed_window(&meta.schema, &sql, &params, full_rows, read_ts, &qos)
                }
                DistributedPlan::TwoStageAgg { meta, targets, partial_plan } => {
                    self.partial_agg_total.fetch_add(1, Ordering::Relaxed); let futs: Vec<_> = dedup_cells(&targets).into_iter().map(|cid| {
                        let (m, op) = (meta.clone(), DistReadOp::PartialAgg(meta_target(&meta), partial_plan.clone(), ov(&meta, &cid))); async move {
                            match self.partial_read_retry(&m, None, &cid, read_ts, eff_pref, op).await? {
                                DistRpcResp::PartialAgg(b) => Ok(b), _ => Err(int_err("expected PartialAgg")),
                            }
                        }
                    }).collect(); let mut merger = partial_agg::PartialAggMerger::new(&partial_plan, Some(&meta.schema))?;
                    let mut st = stream::iter(futs).buffer_unordered(MAX_FANOUT_CONCURRENCY);
                    while let Some(batch) = st.try_next().await? { merger.push_batch(batch)?; }
                    merger.finish(read_ts)
                }
                DistributedPlan::DistributedSelect { meta, targets, sql, params, sl } => {
                    if targets.is_empty() { return Ok(rows_out(pruned_select_cols(&meta.schema, &sql, sl.hidden), vec![], read_ts)); }
                    if tx_staged.is_none() && let Some((idx, kvs)) = sl.index_read() && idx.is_global {
                        let tbl = Self::global_index_table_name(meta.schema.table_id, &idx.name);
                        let gm = self.catalog.get_cached(slug, &meta.db_name, &tbl).ok_or_else(|| DbError::TableNotFound(tbl.clone()))?;
                        let gp = gm.schema.partition.as_ref().ok_or_else(|| cor_err("missing index placement"))?; if read_ts >= gp.readable_since {
                            let kvs: Vec<_> = idx.columns.iter().zip(kvs).map(|(c, v)| {
                                if let Some(ci) = meta.schema.column_index(c) && let DataType::Enum(ms) = &meta.schema.columns[ci].data_type && !matches!(v, Datum::Enum(..)) && let Some((i, m)) = ms.iter().enumerate().find(|(_, m)| expr::normalize_datum_for_collation(&Datum::String((*m).clone()), meta.schema.columns[ci].collation) == *v) { Datum::Enum((i + 1) as u16, m.clone()) } else { v.clone() }
                            }).collect(); let cell = &gp.placement_for(gp.route_values(&kvs)?).ok_or_else(|| cor_err("missing index owner"))?.cell_id;
                            let op = DistReadOp::IndexOwners(meta_target(&gm), encode_mvcc_row_logical_key(&encode_pk_suffix(&kvs)), kvs.len(), idx.is_unique);
                            let DistRpcResp::Rows(_, hits) = self.partial_read_retry(&gm, None, cell, read_ts, eff_pref, op).await? else { return Err(int_err("expected index owners")); };
                            let mut keys = BTreeMap::<String, Vec<Bytes>>::new(); for row in hits {
                                let [Datum::Bytes(pk)] = row.as_slice() else { return Err(cor_err("bad index row")); };
                                let pid = dist_plan::partition_for_pk(&meta.schema, pk)?;
                                if let Some(pl) = targets.iter().find(|p| p.partition_id == pid) { keys.entry(pl.cell_id.clone()).or_default().push(encode_mvcc_row_logical_key(pk)); }
                            }
                            let mut sub: Vec<_> = targets.iter().filter(|p| keys.contains_key(&p.cell_id)).cloned().collect();
                            when!(sub.is_empty() => sub.push(targets[0].clone()));
                            return self.fanout_rows((&meta, None), &sub, read, &sl, |cid| DistReadOp::SelectKeys(meta_target(&meta), sql.clone(), params.clone(), keys.get(cid).cloned().unwrap_or_default())).await;
                        }
                    }
                    // Fast path for single-Cell point / simple reads without sorting, DISTINCT, or hidden columns:
                    // bypass fanout futures allocation and sort_and_slice_offload.
                    if targets.len() == 1 && sl.order_by.is_empty() && !sl.distinct && sl.hidden == 0 {
                        let cid = &targets[0].cell_id;
                        let op = DistReadOp::Select(meta_target(&meta), sql, params, ov(&meta, cid));
                        let DistRpcResp::Rows(cols, mut rows) = self.partial_read_retry(&meta, None, cid, read_ts, eff_pref, op).await?
                            else { return Err(int_err("expected Rows from Select")); };
                        if sl.offset > 0 { rows.drain(..sl.offset.min(rows.len())); }
                        if let Some(lim) = sl.limit { rows.truncate(lim); }
                        return Ok(rows_out(cols, rows, read_ts));
                    }
                    // Ordered RANGE-partition sequential early-stop (BUG-T6: requires planner-verified
                    // `order_by_safe_part` so SELECT-alias shadowing never truncates results early).
                    if targets.len() > 1 && !sl.distinct && sl.order_by_safe_part && let Some(lim) = sl.limit
                        && let Some(spec) = meta.schema.partition.as_ref()
                        && let simpledb_catalog::PartitionStrategy::Range { column, .. } = &spec.strategy
                        && (sl.order_by.len() == 1 || (meta.schema.primary_key.len() == 1 && meta.schema.primary_key[0].eq_ignore_ascii_case(column)))
                    {
                        let mut ordered_cids: Vec<String> = Vec::with_capacity(targets.len());
                        let mut seen = HashSet::new();
                        let mut non_interleaved = true;
                        for pl in &targets {
                            if ordered_cids.last().is_some_and(|c| c == &pl.cell_id) { continue; }
                            if !seen.insert(pl.cell_id.clone()) { non_interleaved = false; break; }
                            ordered_cids.push(pl.cell_id.clone());
                        }
                        if non_interleaved {
                            let need = lim.saturating_add(sl.offset);
                            let (mut cols, mut all_rows) = (Vec::new(), Vec::new());
                            for cid in ordered_cids {
                                let op = DistReadOp::Select(meta_target(&meta), sql.clone(), params.clone(), ov(&meta, &cid));
                                let DistRpcResp::Rows(c, rs) = self.partial_read_retry(&meta, None, &cid, read_ts, eff_pref, op).await?
                                    else { return Err(int_err("expected Rows from Select")); };
                                if cols.is_empty() { cols = c; }
                                all_rows.extend(rs);
                                if all_rows.len() >= need { break; }
                            }
                            let (cols, rows) = Self::sort_and_slice_offload(cols, all_rows, sl).await?;
                            return Ok(rows_out(cols, rows, read_ts));
                        }
                    }
                    self.fanout_rows((&meta, None), &targets, read, &sl, |cid| DistReadOp::Select(meta_target(&meta), sql.clone(), params.clone(), ov(&meta, cid))).await
                }
                DistributedPlan::DistributedJoin { left_meta, right_meta, right_unpart, targets, left_alias, right_alias, left_join_col, right_join_col, join_type, sql, params, mut sl, colocated } => {
                    bail_if!(tx_staged.is_some() && right_unpart.is_some(), unsup_err("mixed JOIN in distributed transaction"));
                    if tx_staged.is_none() && colocated && let Some(ref rm) = right_meta {
                        return self.fanout_rows((&left_meta, Some(rm)), &targets, read, &sl, |_| DistReadOp::ColocatedJoin(meta_target(&left_meta), meta_target(rm), sql.clone(), params.clone())).await;
                    }
                    let need_order = sl.hidden == 0 && !sl.order_by.is_empty(); let (mut out, out_colls, extra_hidden) = self.paged_join(
                        slug, &left_meta, right_meta.as_deref(), right_unpart, &left_alias, &left_join_col, &right_alias, &right_join_col,
                        join_type == ShuffleJoinType::Left, &sql, &params, read_ts, eff_pref, tx_staged, need_order, &sl, &self.build_query_qos(slug, auth_ctx),
                    ).await?; sl.collations = out_colls; if sl.hidden == 0 { sl.hidden = extra_hidden; }
                    let (cols, rows) = Self::sort_and_slice_offload(out.columns, out.rows, sl).await?; out.columns = cols; out.rows = rows; Ok(out)
                }
                DistributedPlan::Relational { root, has_unpart_table, .. } => {
                    bail_if!(tx_staged.is_some() && has_unpart_table, unsup_err("mixed relational query with local table in distributed transaction"));
                    self.execute_relational_plan(slug, *root, read_ts, eff_pref, tx_staged, auth_ctx).await
                }
                _ => Err(int_err("expected read plan")),
            }
        }
    }
}

#[cfg(test)]
mod r6_stability_tests {
    use super::*;
    use simpledb_common::Collation;
    /// R6-D1: `sort_and_slice_named` rejects malformed short rows without panicking, uses O(N)
    /// EqKey hashing for homogeneous `Bytes` under CI collations, and caps exact comparisons.
    #[test]
    fn r6_d1_sort_and_slice_named_bounds_and_short_row_guard() {
        let sl = SortLimit {
            order_by: vec![], nulls_first: vec![], collations: vec![Collation::Utf8mb4GeneralCi], distinct: true,
            offset: 0, limit: None, hidden: 0,..Default::default()
        };
        // 1. Short row width must return Corruption instead of slice panic.
        let mut cols = vec![col_m("a", "BLOB"), col_m("b", "INT")]; let mut short_rows = vec![vec![Datum::Bytes(Bytes::from_static(b"x"))]];
        assert!(matches!(sort_and_slice_named(&mut cols, &mut short_rows, &sl), Err(DbError::Corruption(_))));
        // 2. 10,000 distinct homogeneous Bytes rows under CI collation take O(N) hash path (<1s).
        let mut cols = vec![col_m("b", "BLOB")]; let mut rows: Vec<Row> = (0..10_000u32)
            .map(|i| vec![Datum::Bytes(Bytes::from(i.to_be_bytes().to_vec()))]).collect();
        let t0 = std::time::Instant::now(); sort_and_slice_named(&mut cols, &mut rows, &sl).unwrap();
        assert_eq!(rows.len(), 10_000); assert!(t0.elapsed() < std::time::Duration::from_secs(2), "homogeneous Bytes DISTINCT must be O(N)");
        // 3. Adversarial mixed Bytes + String rows exceeding MAX_EXACT_DEDUP_CMPS abort cleanly.
        let mut cols = vec![col_m("v", "ANY")]; let mut mixed: Vec<Row> = (0..4_000u32)
            .map(|i| { if i % 2 == 0 { vec![Datum::Bytes(Bytes::from(format!("b{i}")))] } else { vec![Datum::String(format!("s{i}"))] } }).collect();
        let err = sort_and_slice_named(&mut cols, &mut mixed, &sl).unwrap_err(); assert!(matches!(err, DbError::QueryLimitExceeded(_)), "{err}");
    }

    #[test]
    fn rel_plan_enforces_recursive_rbac_across_cte_union_in_exists_and_multi_join() {
        use simpledb_catalog::{ColumnDef, GlobalCatalogCache, MemoryGlobalCatalog, PartitionSpec, TableSchema};
        use simpledb_common::{ApiKeyRole, Collation, DataType, RbacGrant};

        let mk_col = |col_id: u16, name: &str| ColumnDef {
            col_id, name: name.into(), data_type: DataType::BigInt, declared_type: None,
            nullable: false, default_expr_sql: None, on_update_precision: None,
            auto_increment: false, generated: None, collation: Collation::Utf8mb4Bin, comment: None,
        };
        let mk_meta = |id: u32, name: &str| {
            let mut schema = TableSchema {
                default_collation: Collation::Utf8mb4Bin,
                table_id: id,
                db_id: 1,
                name: name.into(),
                columns: vec![mk_col(1, "id"), mk_col(2, "grp"), mk_col(3, "band")],
                primary_key: vec!["id".into()],
                has_implicit_rowid: false,
                indexes: vec![],
                foreign_keys: vec![],
                check_constraints: vec![],
                has_inbound_fks: false,
                has_triggers: false,
                next_col_id: 4,
                next_index_id: 1,
                blob_inline_threshold_bytes: 4096,
                partition: Some(PartitionSpec::new_key(vec!["id".into()], 2, &["c1".into(), "c2".into()]).unwrap()),
                schema_version: 1,
                partition_group: None,
                comment: None,
                created_at_unix: 0,
            };
            schema.partition.as_mut().unwrap().epoch = 1;
            mk_global_meta("default", "default", 1, 1, schema)
        };
        let cat = GlobalCatalogCache::new(Arc::new(MemoryGlobalCatalog::default()));
        cat.replace_snapshot(1, vec![mk_meta(10, "perf_accounts"), mk_meta(11, "perf_dim")]);

        // Principal granted SELECT ONLY on `perf_accounts`, NOT on `perf_dim`.
        let mut only_accounts = TenantContext::default_tenant();
        only_accounts.role = ApiKeyRole::ReadOnly;
        only_accounts.grants = vec![RbacGrant {
            database: "default".into(),
            table: "perf_accounts".into(),
            privileges: vec![Privilege::Select],
        }];
        let mut only_other = TenantContext::default_tenant();
        only_other.role = ApiKeyRole::ReadOnly;
        only_other.grants = vec![RbacGrant {
            database: "default".into(),
            table: "unrelated_table".into(),
            privileges: vec![Privilege::Select],
        }];

        // 1. CTE referencing `perf_accounts` must deny `only_other` and allow `only_accounts`.
        let p_cte = plan_distributed_sql("default", "default", "WITH k AS (SELECT id FROM perf_accounts WHERE id < 5) SELECT id FROM k", &[], &cat).unwrap().unwrap();
        assert!(matches!(check_plan_rbac(&only_other, &p_cte), Err(DbError::Forbidden(_))));
        assert!(check_plan_rbac(&only_accounts, &p_cte).is_ok());

        // 2. IN subquery / EXISTS / 3-way JOIN touching `perf_dim` must deny `only_accounts`!
        for sql in [
            "SELECT id FROM perf_accounts WHERE grp IN (SELECT id FROM perf_dim WHERE band = 2)",
            "SELECT a.id FROM perf_accounts a WHERE EXISTS (SELECT 1 FROM perf_dim d WHERE d.id = a.grp)",
            "SELECT a.id, d.band FROM perf_accounts a JOIN perf_dim d ON a.grp = d.id JOIN perf_dim t ON a.grp = t.id",
            "SELECT id FROM perf_accounts WHERE id = 1 UNION ALL SELECT id FROM perf_dim WHERE id = 2",
        ] {
            let plan = plan_distributed_sql("default", "default", sql, &[], &cat).unwrap().unwrap();
            assert!(
                matches!(check_plan_rbac(&only_accounts, &plan), Err(DbError::Forbidden(_))),
                "recursive RBAC must deny unauthorized inner table perf_dim for SQL: {sql}"
            );
        }
    }
}
