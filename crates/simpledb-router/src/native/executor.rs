//! Connect the distributed optimizer to the same authenticated request snapshot.
use super::store::Read;
use super::{catalog::{Draft, DraftSpec}, store::frame, *};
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
type ParamSelectKey = (u64, String, u64, String);

const SELECT_CACHE_MAX_ENTRIES: usize = 1024;
const MAX_CACHED_SELECT_SQL_BYTES: usize = 4096;

#[derive(Default)]
pub(super) struct NativeQueries {
    sql: OnceLock<Weak<SqlEngine>>,
    select_cache: dashmap::DashMap<ParamSelectKey, Option<Arc<cell_task::ParamRangeSelectTemplate>>>,
}
impl NativeQueries {
    pub(super) fn bind(&self, sql: &Arc<SqlEngine>) -> DbResult<()> {
        self.sql
            .set(Arc::downgrade(sql))
            .map_err(|_| DbError::WriterFenced)
    }
    fn insert_select_cache(
        &self,
        key: ParamSelectKey,
        val: Option<Arc<cell_task::ParamRangeSelectTemplate>>,
    ) {
        if self.select_cache.len() >= SELECT_CACHE_MAX_ENTRIES {
            // Prefer evicting stale catalog-version entries before trimming a bounded slice
            // so hot current-version templates are preserved instead of wiping the entire cache.
            let cur_ver = key.2;
            let stale: Vec<ParamSelectKey> = self
                .select_cache
                .iter()
                .filter(|e| e.key().2 < cur_ver)
                .map(|e| e.key().clone())
                .collect();
            for sk in stale {
                self.select_cache.remove(&sk);
            }
            if self.select_cache.len() >= SELECT_CACHE_MAX_ENTRIES {
                let evict_n = (SELECT_CACHE_MAX_ENTRIES / 4).max(1);
                let victim_keys: Vec<ParamSelectKey> = self
                    .select_cache
                    .iter()
                    .take(evict_n)
                    .map(|e| e.key().clone())
                    .collect();
                for vk in victim_keys {
                    self.select_cache.remove(&vk);
                }
            }
        }
        self.select_cache.insert(key, val);
    }
}
tokio::task_local! {static PHYSICAL_LEAF: ();}
fn extract_db_table(default_db: &str, obj: &sqlparser::ast::ObjectName) -> DbResult<(String, String)> {
    let part_name = |p: &sqlparser::ast::ObjectNamePart| match p {
        sqlparser::ast::ObjectNamePart::Identifier(id) => id.value.clone(),
        other => other.to_string().trim_matches('`').to_owned(),
    };
    match obj.0.as_slice() {
        [tbl] => Ok((
            default_db.to_ascii_lowercase(),
            part_name(tbl).to_ascii_lowercase(),
        )),
        [db, tbl] => Ok((
            part_name(db).to_ascii_lowercase(),
            part_name(tbl).to_ascii_lowercase(),
        )),
        _ => Err(DbError::SyntaxError(format!(
            "unsupported multi-part object name '{obj}'"
        ))),
    }
}

enum NativeDispatchDecision {
    NativePushdown {
        plan: Box<DistributedPlan>,
        precompiled_select: Option<Box<cell_task::NativeSelectPushdown>>,
    },
    StoreFallback {
        plan_type: String,
        detail: String,
        referenced_tables: Vec<(String, String)>,
    },
    SingleCellPassthrough {
        detail: String,
    },
}

fn is_oltp_index_lookup(sl: &simpledb_sql::dist_plan::SortLimit) -> bool {
    match sl.access.as_ref() {
        Some(simpledb_sql::planner::AccessPath::IndexScan {
            index, eq_prefix, ..
        }) => {
            (index.is_unique && eq_prefix.len() == index.columns.len())
                || (sl.order_by.is_empty()
                    && sl
                        .limit
                        .is_some_and(|l| sl.offset.saturating_add(l) <= 4096))
        }
        Some(simpledb_sql::planner::AccessPath::IndexMultiPointScan { .. }) => {
            sl.order_by.is_empty()
                && sl
                    .limit
                    .is_some_and(|l| sl.offset.saturating_add(l) <= 4096)
        }
        _ => false,
    }
}

fn object_name_last(obj: &sqlparser::ast::ObjectName) -> String {
    obj.0
        .last()
        .map(|p| match p {
            sqlparser::ast::ObjectNamePart::Identifier(id) => id.value.clone(),
            other => other.to_string().trim_matches('`').to_owned(),
        })
        .unwrap_or_default()
}

fn check_not_internal_gidx(table: &str) -> DbResult<()> {
    if simpledb_sql::dist_plan::is_internal_gidx_table(table) {
        return Err(DbError::Forbidden(format!(
            "access to internal global index table '{table}' is forbidden"
        )));
    }
    Ok(())
}

/// CD-14: Enforce the `__gidx_*` internal shadow-table guard across all parsed statements and
/// extended commands (including inner SQL inside `EXPLAIN DISTRIBUTED`).
fn check_parsed_not_internal_gidx(parsed: &ParsedSql) -> DbResult<()> {
    use sqlparser::ast as a;
    use std::ops::ControlFlow::{Break, Continue};
    if let Some(
        ExtendedCommand::ShowIndexes { table, .. }
        | ExtendedCommand::RenameIndex { table, .. }
        | ExtendedCommand::ShowPartitions { table, .. }
        | ExtendedCommand::SplitPartition { table, .. }
        | ExtendedCommand::CreateGlobalIndex { table, .. },
    ) = &parsed.extended
    {
        check_not_internal_gidx(table)?;
    }
    for stmt in &parsed.statements {
        let chk = |n: &a::ObjectName| check_not_internal_gidx(&object_name_last(n));
        match stmt {
            a::Statement::RenameTable(rs) => {
                for r in rs {
                    chk(&r.old_name)?;
                    chk(&r.new_name)?;
                }
            }
            a::Statement::Drop { names, table, .. } => {
                for n in names {
                    chk(n)?;
                }
                if let Some(t) = table {
                    chk(t)?;
                }
            }
            a::Statement::CreateTrigger(ct) => chk(&ct.table_name)?,
            a::Statement::ShowCreate { obj_name, .. } => chk(obj_name)?,
            a::Statement::CreateIndex(ci) => chk(&ci.table_name)?,
            a::Statement::Truncate(tr) => {
                for t in &tr.table_names {
                    chk(&t.name)?;
                }
            }
            a::Statement::Analyze(an) => {
                if let Some(t) = &an.table_name {
                    chk(t)?;
                }
            }
            a::Statement::LockTables { tables } => {
                for tb in tables {
                    check_not_internal_gidx(&tb.table.value)?;
                }
            }
            a::Statement::CreateTable(ct) => {
                chk(&ct.name)?;
                if let Some(like_kind) = &ct.like {
                    let src = match like_kind {
                        a::CreateTableLikeKind::Plain(l)
                        | a::CreateTableLikeKind::Parenthesized(l) => &l.name,
                    };
                    chk(src)?;
                }
                for col in &ct.columns {
                    for opt in &col.options {
                        if let a::ColumnOption::ForeignKey(fk) = &opt.option {
                            chk(&fk.foreign_table)?;
                        }
                    }
                }
                for con in &ct.constraints {
                    if let a::TableConstraint::ForeignKey(fk) = con {
                        chk(&fk.foreign_table)?;
                    }
                }
            }
            a::Statement::AlterTable(at) => {
                chk(&at.name)?;
                for op in &at.operations {
                    match op {
                        a::AlterTableOperation::RenameTable {
                            table_name:
                                a::RenameTableNameKind::As(n) | a::RenameTableNameKind::To(n),
                        } => chk(n)?,
                        a::AlterTableOperation::AddColumn { column_def, .. } => {
                            for opt in &column_def.options {
                                if let a::ColumnOption::ForeignKey(fk) = &opt.option {
                                    chk(&fk.foreign_table)?;
                                }
                            }
                        }
                        a::AlterTableOperation::AddConstraint {
                            constraint: a::TableConstraint::ForeignKey(fk),
                            ..
                        } => chk(&fk.foreign_table)?,
                        _ => {}
                    }
                }
            }
            _ => {}
        }
        if let Break(e) = a::visit_relations(stmt, |n| match chk(n) {
            Err(e) => Break(e),
            Ok(()) => Continue(()),
        }) {
            return Err(e);
        }
    }
    Ok(())
}

fn collect_cte_names(stmt: &sqlparser::ast::Statement) -> HashSet<String> {
    use sqlparser::ast::{Visit, Visitor};
    struct CteCollector(HashSet<String>);
    impl Visitor for CteCollector {
        type Break = ();
        fn pre_visit_query(&mut self, query: &sqlparser::ast::Query) -> std::ops::ControlFlow<()> {
            if let Some(ref with) = query.with {
                for cte in &with.cte_tables {
                    self.0.insert(cte.alias.name.value.to_ascii_lowercase());
                }
            }
            std::ops::ControlFlow::Continue(())
        }
    }
    let mut c = CteCollector(HashSet::new());
    let _ = stmt.visit(&mut c);
    c.0
}

fn referenced_tables_from_stmt(
    default_db: &str,
    stmt: &sqlparser::ast::Statement,
) -> Vec<(String, String)> {
    use sqlparser::ast::visit_relations;
    let ctes = collect_cte_names(stmt);
    let mut out = Vec::new();
    let mut push_obj = |obj: &sqlparser::ast::ObjectName| {
        if let Ok(pair) = extract_db_table(default_db, obj) {
            let is_unqualified = obj.0.len() == 1;
            if is_unqualified && (ctes.contains(&pair.1) || pair.1 == "dual") {
                return;
            }
            if !out.contains(&pair) {
                out.push(pair);
            }
        }
    };
    if let sqlparser::ast::Statement::ShowCreate { obj_name, .. } = stmt {
        push_obj(obj_name);
    }
    let _ = visit_relations(stmt, |obj| {
        push_obj(obj);
        std::ops::ControlFlow::<()>::Continue(())
    });
    out
}

fn referenced_tables_from_parsed(default_db: &str, parsed: &ParsedSql) -> Vec<(String, String)> {
    let mut out = Vec::new();
    if let Some(
        ExtendedCommand::ShowPartitions { database, table }
        | ExtendedCommand::ShowIndexes { database, table }
        | ExtendedCommand::RenameIndex { database, table, .. }
        | ExtendedCommand::SplitPartition { database, table, .. }
        | ExtendedCommand::CreateGlobalIndex { database, table, .. },
    ) = &parsed.extended
    {
        let db = database
            .as_deref()
            .unwrap_or(default_db)
            .to_ascii_lowercase();
        let tbl = table.to_ascii_lowercase();
        out.push((db, tbl));
    }
    for st in &parsed.statements {
        for pair in referenced_tables_from_stmt(default_db, st) {
            if !out.contains(&pair) {
                out.push(pair);
            }
        }
    }
    out
}

fn check_table_lock_read(
    sql: &OnceLock<Weak<SqlEngine>>,
    tid: TenantId,
    db: &str,
    table: &str,
) -> DbResult<()> {
    if let Some(eng) = sql.get().and_then(Weak::upgrade) {
        eng.catalog().table_locks.check(tid, db, table, false)?;
    }
    Ok(())
}

/// Unified native dispatch & fallback classifier shared by BOTH `NativeQueries::dispatch()`
/// and `explain_distributed_output()` so `EXPLAIN DISTRIBUTED` always reports the exact
/// execution strategy used at runtime.
fn classify_native_dispatch(
    context: (&str, &str, &simpledb_catalog::GlobalCatalogCache),
    raw_sql: &str,
    parsed: &ParsedSql,
    params: &[Datum],
) -> DbResult<NativeDispatchDecision> {
    let default_db = context.1;
    let query_opt = match parsed.statements.as_slice() {
        [sqlparser::ast::Statement::Query(q)] => Some(q),
        _ => None,
    };
    let Some(mut plan) = (match simpledb_sql::plan_distributed_sql(
        context.0, context.1, raw_sql, params, context.2,
    ) {
        Ok(p) => p,
        Err(DbError::Unsupported(reason)) => {
            let referenced_tables = parsed
                .statements
                .iter()
                .flat_map(|st| referenced_tables_from_stmt(default_db, st))
                .collect();
            let plan_type = if query_opt.is_some() {
                "SqlEngineStoreFallback (unified partitioned read)"
            } else {
                "SqlEngineStoreFallback (unified partitioned DML via Store)"
            };
            return Ok(NativeDispatchDecision::StoreFallback {
                plan_type: plan_type.into(),
                detail: format!("fallback from distributed pushdown: {reason}"),
                referenced_tables,
            });
        }
        Err(e) => return Err(e),
    }) else {
        return Ok(NativeDispatchDecision::SingleCellPassthrough {
            detail: raw_sql.trim().to_owned(),
        });
    };
    let Some(query) = query_opt else {
        // Non-query statements (INSERT/UPDATE/DELETE/DDL) execute via SqlEngine over Store
        // (which routes physical row writes across partition shards with 1PC / Async-1RTT / 2PC).
        let desc = plan.describe();
        let inner_type = desc
            .first()
            .map(|(_, v)| v.as_str())
            .unwrap_or("DistributedDml");
        let inner_detail = desc
            .get(1)
            .map(|(_, v)| v.as_str())
            .unwrap_or_else(|| raw_sql.trim());
        return Ok(NativeDispatchDecision::StoreFallback {
            plan_type: format!("SqlEngineStoreFallback ({inner_type} via Store)"),
            detail: inner_detail.to_owned(),
            referenced_tables: plan.referenced_tables(),
        });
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
        plan = match simpledb_sql::rel_plan::plan_relational_query(context, &bound_q) {
            Ok(rel) => rel,
            Err(DbError::Unsupported(reason)) => {
                return Ok(NativeDispatchDecision::StoreFallback {
                    plan_type: "SqlEngineStoreFallback (unified partitioned read)".into(),
                    detail: format!("fallback from distributed pushdown: {reason}"),
                    referenced_tables: plan.referenced_tables(),
                });
            }
            Err(e) => return Err(e),
        };
    }
    match &plan {
        DistributedPlan::Relational { .. }
        | DistributedPlan::TwoStageAgg { .. }
        | DistributedPlan::DistributedWindow { .. } => {
            Ok(NativeDispatchDecision::NativePushdown {
                plan: Box::new(plan),
                precompiled_select: None,
            })
        }
        DistributedPlan::DistributedSelect {
            meta,
            targets,
            sql,
            params: sel_params,
            sl,
        } => {
            if sl.lock_for_update || sl.lock_for_share {
                let lock_kind = if sl.lock_for_update {
                    "FOR UPDATE"
                } else {
                    "FOR SHARE"
                };
                return Ok(NativeDispatchDecision::StoreFallback {
                    plan_type: "SqlEngineStoreFallback (locking read via Store)".into(),
                    detail: format!(
                        "{} {lock_kind} executes via SqlEngine over Store with leader-coordinated row locks",
                        meta.schema.name
                    ),
                    referenced_tables: plan.referenced_tables(),
                });
            }
            let is_oltp_pk_point = targets.len() == 1
                && matches!(
                    sl.access,
                    Some(simpledb_sql::planner::AccessPath::PkPointGet { .. })
                );
            if is_oltp_pk_point {
                return Ok(NativeDispatchDecision::StoreFallback {
                    plan_type: "SinglePartitionRead (OLTP PointGet via Store)".into(),
                    detail: format!(
                        "{} -> {} ({}) via SqlEngine/Store fast PK point-get",
                        meta.schema.name, targets[0].name, targets[0].cell_id
                    ),
                    referenced_tables: plan.referenced_tables(),
                });
            }
            if is_oltp_index_lookup(sl) {
                return Ok(NativeDispatchDecision::StoreFallback {
                    plan_type: "SqlEngineStoreFallback (OLTP index lookup via Store)".into(),
                    detail: format!(
                        "{} bounded/unique index lookup via SqlEngine over Store",
                        meta.schema.name
                    ),
                    referenced_tables: plan.referenced_tables(),
                });
            }
            let precompiled_select =
                match cell_task::try_build_select_cell_task(&meta.schema, sql, sel_params, sl) {
                    Ok(pd) => pd,
                    Err(DbError::Unsupported(reason)) => {
                        return Ok(NativeDispatchDecision::StoreFallback {
                            plan_type: "SqlEngineStoreFallback (unified partitioned read)".into(),
                            detail: format!("fallback from cell_task pushdown: {reason}"),
                            referenced_tables: plan.referenced_tables(),
                        });
                    }
                    Err(e) => return Err(e),
                };
            if targets.is_empty() || precompiled_select.is_some() {
                Ok(NativeDispatchDecision::NativePushdown {
                    plan: Box::new(plan),
                    precompiled_select: precompiled_select.map(Box::new),
                })
            } else {
                Ok(NativeDispatchDecision::StoreFallback {
                    plan_type: "SqlEngineStoreFallback (unified partitioned read)".into(),
                    detail: format!(
                        "{} SELECT not eligible for cell_task pushdown; executes via SqlEngine over Store",
                        meta.schema.name
                    ),
                    referenced_tables: plan.referenced_tables(),
                })
            }
        }
        _ => {
            let desc = plan.describe();
            let inner_type = desc
                .first()
                .map(|(_, v)| v.as_str())
                .unwrap_or("StoreFallback");
            let inner_detail = desc
                .get(1)
                .map(|(_, v)| v.as_str())
                .unwrap_or_else(|| raw_sql.trim());
            Ok(NativeDispatchDecision::StoreFallback {
                plan_type: format!("SqlEngineStoreFallback ({inner_type})"),
                detail: inner_detail.to_owned(),
                referenced_tables: plan.referenced_tables(),
            })
        }
    }
}

/// Build `SHOW PARTITIONS` rows in logical partition order, hiding `Retired` placements
/// and returning clean empty rows for unpartitioned tables (never `WriterFenced`).
pub(crate) fn show_partitions_rows(
    spec: Option<&simpledb_catalog::PartitionSpec>,
) -> Vec<Row> {
    let Some(p) = spec else {
        return Vec::new();
    };
    p.ordered_active_placements()
        .into_iter()
        .map(|r| {
            vec![
                Datum::Int64(r.partition_id.into()),
                Datum::String(r.name.clone()),
                Datum::String(r.cell_id.clone()),
                Datum::String(format!("{:?}", r.state)),
                Datum::Int64(p.epoch as i64),
            ]
        })
        .collect()
}

/// Build an `EXPLAIN DISTRIBUTED` output for `inner_sql` using the exact same
/// `classify_native_dispatch` logic as `NativeQueries::dispatch()`.
fn explain_distributed_output(
    t: &TenantContext,
    default_db: &str,
    inner_sql: &str,
    params: &[Datum],
    global: &simpledb_catalog::GlobalCatalogCache,
    ts: u64,
) -> DbResult<ExecutionOutput> {
    let inner_parsed = simpledb_sql::parser::parse_mysql_sql(inner_sql)?;
    if matches!(
        inner_parsed.extended,
        Some(ExtendedCommand::ExplainDistributed { .. })
    ) {
        return Err(DbError::SyntaxError(
            "nested EXPLAIN DISTRIBUTED is not supported".into(),
        ));
    }
    // CD-14: Enforce `__gidx_*` guard and `Privilege::Select` on ALL referenced relations BEFORE
    // invoking `classify_native_dispatch` to eliminate schema/partition/column planning oracles.
    check_parsed_not_internal_gidx(&inner_parsed)?;
    for (db, tbl) in referenced_tables_from_parsed(default_db, &inner_parsed) {
        t.check_privilege(&db, Some(&tbl), Privilege::Select)?;
    }
    let context = (&*t.tenant_slug, default_db, global);
    let summary: Vec<(String, String)> =
        match classify_native_dispatch(context, inner_sql, &inner_parsed, params)? {
            NativeDispatchDecision::NativePushdown { plan, .. } => {
                for (db, name) in plan.referenced_tables() {
                    t.check_privilege(&db, Some(&name), Privilege::Select)?;
                }
                plan.describe()
            }
            NativeDispatchDecision::StoreFallback {
                plan_type,
                detail,
                referenced_tables,
            } => {
                for (db, name) in referenced_tables {
                    t.check_privilege(&db, Some(&name), Privilege::Select)?;
                }
                vec![("plan_type".into(), plan_type), ("detail".into(), detail)]
            }
            NativeDispatchDecision::SingleCellPassthrough { detail } => vec![
                (
                    "plan_type".into(),
                    "SingleCellPassthrough (non-partitioned fast-path)".into(),
                ),
                ("detail".into(), detail),
            ],
        };
    let mut out = ExecutionOutput::empty_ok(ts);
    out.columns = [("property", "VARCHAR"), ("value", "VARCHAR")]
        .into_iter()
        .map(|(name, data_type)| ColumnMeta::simple(name, data_type))
        .collect();
    out.rows = summary
        .into_iter()
        .map(|(k, v)| vec![Datum::String(k), Datum::String(v)])
        .collect();
    Ok(out)
}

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
        check_parsed_not_internal_gidx(parsed)?;
        let f = frame()?;
        *f.draft.lock() = None;
        let draft_spec = parsed
            .partition_clause
            .clone()
            .map(DraftSpec::Standard)
            .or_else(|| parsed.extended_partition.clone().map(DraftSpec::Extended));
        if let Some(spec) = draft_spec {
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
                spec,
            });
            return Ok(None);
        }
        // Batch E-1: 0-RTT single-partition PK range LIMIT fast path bypassing Meta TSO,
        // DistributedRuntime, and CellTask when a cached parameterized PK range template
        // prunes to one Active partition with zero residual filters in Balanced mode.
        if parsed.extended.is_none()
            && opts.as_of_lsn.is_none()
            && opts.tx_id.is_none()
            && f.is_lazy()
            && !params.is_empty()
            && raw.len() <= MAX_CACHED_SELECT_SQL_BYTES
            && matches!(parsed.statements.as_slice(), [sqlparser::ast::Statement::Query(_)])
            && let Some(cat) = f.cached_catalog()
            && !cat.global.is_empty_fast()
        {
            let key = (
                t.tenant_id,
                opts.database.to_ascii_lowercase(),
                cat.version,
                raw.to_owned(),
            );
            let tmpl_opt = self
                .select_cache
                .get(&key)
                .and_then(|entry| entry.value().clone());
            if let Some(tmpl) = tmpl_opt
                && let Some(fast) = tmpl.instantiate_single_shard_fast(t.tenant_id, params)
            {
                t.check_privilege(&tmpl.db, Some(&tmpl.table), Privilege::Select)?;
                check_table_lock_read(&self.sql, t.tenant_id, &tmpl.db, &tmpl.table)?;
                if let Ok(gid) = f.cell_group_id(&fast.cell_id)
                    && let Some((read_ts, entries)) = f
                        .cluster()
                        .fast_lease_range_limit(
                            gid,
                            cat.version,
                            opts.min_lsn.unwrap_or(0),
                            fast.start_key,
                            fast.end_key,
                            fast.limit,
                            fast.reverse,
                            fast.col_mask.map(<[bool]>::to_vec),
                        )
                        .await?
                {
                    let mut rows: Vec<Row> = Vec::with_capacity(entries.len());
                    let mut row_buf: Row = Vec::with_capacity(fast.num_schema_cols);
                    let mut blobs = Vec::new();
                    let mut has_blob = false;
                    for (idx, (_, raw_val)) in entries.iter().enumerate() {
                        if (idx & 255) == 0 {
                            qos.check_deadline()?;
                        }
                        simpledb_common::codec::decode_row_into_slice(
                            raw_val,
                            fast.num_schema_cols,
                            fast.col_mask,
                            &mut row_buf,
                            &mut blobs,
                        )?;
                        if !blobs.is_empty() {
                            has_blob = true;
                            break;
                        }
                        let mut out_row = Vec::with_capacity(fast.proj_col_indices.len());
                        if fast.has_dup_proj {
                            for &ci in fast.proj_col_indices {
                                out_row.push(row_buf[ci].clone());
                            }
                        } else {
                            for &ci in fast.proj_col_indices {
                                out_row.push(std::mem::replace(&mut row_buf[ci], Datum::Null));
                            }
                        }
                        qos.try_alloc(simpledb_sql::qos::approx_row_bytes(&out_row))?;
                        rows.push(out_row);
                    }
                    if !has_blob {
                        let mut out = ExecutionOutput::empty_ok(read_ts);
                        out.columns = fast.out_cols.to_vec();
                        out.rows = rows;
                        return Ok(Some(out));
                    }
                }
            }
        }
        let state = match opts.as_of_lsn {
            Some(ts) => f.history(ts).await?,
            None => f.ensure_read().await?,
        };
        if let Some(ExtendedCommand::ShowPartitions { database, table }) = &parsed.extended {
            let db = database.as_ref().unwrap_or(&opts.database);
            t.check_privilege(db, Some(table), Privilege::Select)?;
            check_table_lock_read(&self.sql, t.tenant_id, db, table)?;
            let Some(meta) = state.cat.global.get_cached(&t.tenant_slug, db, table) else {
                // Unpartitioned or temporary table (or nonexistent table): let SqlEngine resolve
                // via CatalogManager / session temp tables and return empty rows or TableNotFound.
                return Ok(None);
            };
            let mut out = ExecutionOutput::empty_ok(state.snap.ts);
            out.columns = [
                ("partition_id", "INT"),
                ("partition_name", "VARCHAR"),
                ("cell_id", "VARCHAR"),
                ("state", "VARCHAR"),
                ("epoch", "BIGINT"),
            ]
            .into_iter()
            .map(|(name, data_type)| ColumnMeta::simple(name, data_type))
            .collect();
            out.rows = show_partitions_rows(meta.schema.partition.as_ref());
            return Ok(Some(out));
        }
        if let Some(ExtendedCommand::ExplainDistributed { inner_sql }) = &parsed.extended {
            return Ok(Some(explain_distributed_output(
                t,
                &opts.database,
                inner_sql,
                params,
                state.cat.global.as_ref(),
                state.snap.ts,
            )?));
        }
        if let [
            sqlparser::ast::Statement::ShowCreate {
                obj_type: sqlparser::ast::ShowCreateObject::Table,
                obj_name,
            },
        ] = parsed.statements.as_slice()
        {
            let (eff_db, table) = extract_db_table(&opts.database, obj_name)?;
            t.check_privilege(&eff_db, Some(&table), Privilege::Select)?;
            check_table_lock_read(&self.sql, t.tenant_id, &eff_db, &table)?;
            if let Some(meta) = state.cat.global.get_cached(&t.tenant_slug, &eff_db, &table)
                && meta.schema.partition.is_some()
            {
                let next_ai = if meta.schema.has_visible_auto_increment() {
                    let sql_eng = self
                        .sql
                        .get()
                        .and_then(Weak::upgrade)
                        .ok_or(DbError::WriterFenced)?;
                    Some(
                        sql_eng
                            .catalog()
                            .show_next_auto_increment(
                                t.tenant_id,
                                meta.schema.table_id,
                                None,
                                opts.as_of_lsn,
                            )
                            .await?,
                    )
                } else {
                    None
                };
                let ddl = state
                    .cat
                    .show_create_table_sql(t.tenant_id, &eff_db, &table, next_ai)
                    .unwrap_or_else(|| meta.schema.show_create_table_with_auto_increment(next_ai));
                let mut out = ExecutionOutput::empty_ok(state.snap.ts);
                out.columns = [("Table", "VARCHAR"), ("Create Table", "VARCHAR")]
                    .into_iter()
                    .map(|(name, data_type)| ColumnMeta::simple(name, data_type))
                    .collect();
                out.rows = vec![vec![
                    Datum::String(meta.schema.name.clone()),
                    Datum::String(ddl),
                ]];
                return Ok(Some(out));
            }
            return Ok(None);
        }
        let [sqlparser::ast::Statement::Query(_)] = parsed.statements.as_slice() else {
            return Ok(None);
        };
        if state.cat.global.is_empty_fast() {
            return Ok(None);
        }
        // CD-14 & CD-15: Enforce `Privilege::Select` and `table_locks.check(..., false)` on ALL
        // referenced relations BEFORE `select_cache` lookup, `classify_native_dispatch`, or
        // `select_cache` insertion.
        for (db, tbl) in referenced_tables_from_stmt(&opts.database, &parsed.statements[0]) {
            t.check_privilege(&db, Some(&tbl), Privilege::Select)?;
            check_table_lock_read(&self.sql, t.tenant_id, &db, &tbl)?;
        }
        let cache_key = (!params.is_empty() && raw.len() <= MAX_CACHED_SELECT_SQL_BYTES)
            .then(|| (t.tenant_id, opts.database.to_ascii_lowercase(), state.cat.version, raw.to_owned()));
        if let Some(ref key) = cache_key
            && let Some(entry) = self.select_cache.get(key)
            && let Some(ref tmpl) = *entry.value()
            && let Some((targets, pushdown)) = tmpl.instantiate(params)
        {
            t.check_privilege(&tmpl.db, Some(&tmpl.table), Privilege::Select)?;
            let sql_eng = self
                .sql
                .get()
                .and_then(Weak::upgrade)
                .ok_or(DbError::WriterFenced)?;
            sql_eng
                .catalog()
                .table_locks
                .check(t.tenant_id, &tmpl.db, &tmpl.table, false)?;
            let ts = state.snap.ts;
            let rt = Arc::new(DistributedRuntime {
                sql: sql_eng,
                tenant: t.clone(),
                state,
                qos,
                ctx_cache: Default::default(),
                op_cache: Default::default(),
            });
            let plan = DistributedPlan::DistributedSelect {
                meta: tmpl.meta.clone(),
                targets,
                sql: String::new(),
                params: Vec::new(),
                sl: Default::default(),
            };
            let result = rt
                .execute_read_plan_with_select(
                    &t.tenant_slug,
                    plan,
                    ts,
                    ReadPreference::Primary,
                    Some(t),
                    Some(pushdown),
                )
                .await?;
            return Ok(Some(result));
        }
        let context = (&*t.tenant_slug, &*opts.database, state.cat.global.as_ref());
        let (plan, precompiled_select) =
            match classify_native_dispatch(context, raw, parsed, params)? {
                NativeDispatchDecision::NativePushdown {
                    plan,
                    precompiled_select,
                } => {
                    let plan = *plan;
                    let precompiled_select = precompiled_select.map(|b| *b);
                    for (db, name) in plan.referenced_tables() {
                        t.check_privilege(&db, Some(&name), Privilege::Select)?;
                        check_table_lock_read(&self.sql, t.tenant_id, &db, &name)?;
                    }
                    if let Some(ref key) = cache_key
                        && !self.select_cache.contains_key(key)
                        && let DistributedPlan::DistributedSelect { meta, sl, .. } = &plan
                    {
                        let compiled = precompiled_select.as_ref().and_then(|pd| {
                            matches!(
                                sl.access,
                                Some(simpledb_sql::planner::AccessPath::PkRangeScan { .. })
                            )
                            .then(|| cell_task::try_compile_param_range_select(meta, raw, pd))
                            .flatten()
                            .map(Arc::new)
                        });
                        self.insert_select_cache(key.clone(), compiled);
                    }
                    (plan, precompiled_select)
                }
                NativeDispatchDecision::StoreFallback { detail, .. } => {
                    tracing::debug!(
                        %detail,
                        "falling back partitioned query to SqlEngine over Store"
                    );
                    return Ok(None);
                }
                NativeDispatchDecision::SingleCellPassthrough { .. } => return Ok(None),
            };
        let sql = self
            .sql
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
                    Some(t),
                )
                .await
            }
            other => {
                rt.execute_read_plan_with_select(
                    &t.tenant_slug,
                    other,
                    ts,
                    ReadPreference::Primary,
                    Some(t),
                    precompiled_select,
                )
                .await
            }
        };
        match result {
            Ok(out) => Ok(Some(out)),
            Err(DbError::Unsupported(reason)) => {
                tracing::debug!(
                    %reason,
                    "falling back partitioned query execution to SqlEngine over Store"
                );
                Ok(None)
            }
            Err(e) => Err(e),
        }
    }
}

type CachedOpEntry = (Arc<DistReadOp>, u64, Option<bytes::Bytes>);

pub(crate) struct DistributedRuntime {
    sql: Arc<SqlEngine>,
    tenant: TenantContext,
    state: Arc<Read>,
    qos: QueryQos,
    /// Per-query cache hoisting JSON schema context & shared bincode op serialization
    /// across all shard fanouts and JoinPage iterations.
    ctx_cache: parking_lot::Mutex<std::collections::HashMap<(u32, Option<u32>), bytes::Bytes>>,
    op_cache: parking_lot::Mutex<std::collections::HashMap<usize, CachedOpEntry>>,
}
/// Explicit transactions use the engine's own transactional overlay. The
/// read-only relational fanout cannot be constructed with staged mutations.
/// I-3: Sort RANGE partition entries by logical upper-bound order in `ranges`,
/// NOT by `partition_id` (which becomes non-monotonic after `SPLIT PARTITION`).
pub fn sort_range_partitions_logical<T>(
    entries: &mut [(u32, T)],
    ranges: &[simpledb_catalog::RangePartitionDef],
    desc: bool,
) {
    entries.sort_by_key(|(pid, _)| {
        ranges
            .iter()
            .position(|r| r.partition_id == *pid)
            .unwrap_or(usize::MAX)
    });
    if desc {
        entries.reverse();
    }
}

/// Computes a shard-count-aware geometric wave schedule for unordered `LIMIT`
/// probing across `shard_count` candidate shards.
///
/// Always probes 1 preferred (local-home leader) shard first, then expands
/// geometrically (`min(4, (n/4).max(2))`, `min(16, (n/2).max(4))`, `64`, ...)
/// up to the remaining shards while absorbing small trailing remainders so wave
/// sizes are positive, monotonically non-decreasing, and sum to `shard_count`.
pub(super) fn unordered_limit_waves(shard_count: usize) -> Vec<usize> {
    if shard_count == 0 {
        return Vec::new();
    }
    if shard_count == 1 {
        return vec![1];
    }
    let w2 = (shard_count / 4).clamp(2, 4);
    let w3 = (shard_count / 2).clamp(4, 16).max(w2);
    let mut waves = Vec::with_capacity(5);
    waves.push(1);
    let mut rem = shard_count - 1;
    let mut prev = 1usize;
    let mut push_step = |step: usize, rem: &mut usize, prev: &mut usize| {
        if *rem == 0 || step <= *prev {
            return;
        }
        if *rem >= step.saturating_mul(2) {
            waves.push(step);
            *rem -= step;
            *prev = step;
        }
    };
    push_step(w2, &mut rem, &mut prev);
    push_step(w3, &mut rem, &mut prev);
    let mut next = prev.saturating_mul(4);
    while next > prev && rem >= next.saturating_mul(2) {
        waves.push(next);
        rem -= next;
        prev = next;
        next = prev.saturating_mul(4);
    }
    if rem > 0 {
        waves.push(rem);
    }
    waves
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
    fn local_op_cache_id(&self, op: &Arc<DistReadOp>) -> Option<u64> {
        if Arc::strong_count(op) <= 1 {
            return None;
        }
        let op_ptr = Arc::as_ptr(op) as usize;
        let mut g = self.op_cache.lock();
        if let Some((cached_op, id, _)) = g.get(&op_ptr)
            && Arc::ptr_eq(cached_op, op)
        {
            return Some(*id);
        }
        let id = simpledb_server::native::compute::next_op_cache_id();
        g.insert(op_ptr, (op.clone(), id, None));
        Some(id)
    }
    fn cached_op_bytes(&self, op: &Arc<DistReadOp>) -> DbResult<bytes::Bytes> {
        let op_ptr = Arc::as_ptr(op) as usize;
        if Arc::strong_count(op) > 1 {
            if let Some((cached_op, _, Some(cached_bytes))) = self.op_cache.lock().get(&op_ptr).cloned()
                && Arc::ptr_eq(&cached_op, op)
            {
                return Ok(cached_bytes);
            }
            let raw = bincode::serialize(op.as_ref()).map_err(crate::int_err)?;
            let encoded = simpledb_server::native::compute::encode_compute_request(&raw);
            let mut g = self.op_cache.lock();
            if let Some((cached_op, _, slot)) = g.get_mut(&op_ptr)
                && Arc::ptr_eq(cached_op, op)
            {
                *slot = Some(encoded.clone());
            } else {
                let id = simpledb_server::native::compute::next_op_cache_id();
                g.insert(op_ptr, (op.clone(), id, Some(encoded.clone())));
            }
            Ok(encoded)
        } else {
            let raw = bincode::serialize(op.as_ref()).map_err(crate::int_err)?;
            Ok(simpledb_server::native::compute::encode_compute_request(&raw))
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
            let op_cache_id = self.local_op_cache_id(&op);
            return match self
                .state
                .cluster
                .execute_native_compute(
                    eng,
                    eff_ts,
                    &self.tenant,
                    Arc::new(primary.schema.clone()),
                    secondary.map(|s| Arc::new(s.schema.clone())),
                    op,
                    op_cache_id,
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
        let lightweight = op.is_lightweight_oltp();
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
                    lightweight,
                )
                .await
            {
                Ok(raw) => {
                    let dec = simpledb_storage::decompress_rpc_lz4(&raw, 32 << 20)?;
                    return bincode_decode_rpc(&dec);
                }
                Err(DbError::ServerBusy(ref msg)) if msg.contains("busy group endpoint") => {
                    tokio::time::sleep(std::time::Duration::from_millis(3)).await;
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
            lightweight,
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
        .buffer_unordered(16)
    }

    fn push_checked_cell_rows(&self, reply: DistRpcResp, all_rows: &mut Vec<Row>) -> DbResult<()> {
        self.qos.check_deadline()?;
        let DistRpcResp::CellTask(cell_task::CellTaskOutput::Rows { rows, .. }) = reply else {
            return Err(DbError::WriterFenced);
        };
        for r in &rows {
            self.qos
                .try_alloc(simpledb_sql::qos::approx_row_bytes(r))?;
        }
        all_rows.extend(rows);
        Ok(())
    }

    pub(crate) async fn execute_read_plan(
        &self,
        slug: &str,
        p: DistributedPlan,
        ts: u64,
        pref: ReadPreference,
        tenant: Option<&TenantContext>,
    ) -> DbResult<ExecutionOutput> {
        self.execute_read_plan_with_select(slug, p, ts, pref, tenant, None)
            .await
    }
    #[allow(clippy::too_many_arguments)]
    async fn execute_read_plan_with_select(
        &self,
        _slug: &str,
        p: DistributedPlan,
        ts: u64,
        pref: ReadPreference,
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
                    let mut all_rows: Vec<Row> = Vec::new();
                    if let Some(per_cell) = pushdown.batch_keys_by_cell {
                        if per_cell.is_empty() {
                            let mut out = ExecutionOutput::empty_ok(ts);
                            out.columns = pushdown.columns;
                            return Ok(out);
                        }
                        let base_spec = pushdown.spec;
                        let target_meta = meta_target(&meta);
                        let conc = per_cell.len().clamp(1, 12);
                        let mut results = stream::iter(per_cell)
                            .map(|(cid, keys)| {
                                let m = meta.clone();
                                let mut spec = base_spec.clone();
                                spec.scan.access = cell_task::CellAccess::BatchKeys(keys);
                                let op = Arc::new(DistReadOp::CellTask(
                                    target_meta.clone(),
                                    None,
                                    spec,
                                ));
                                async move {
                                    self.partial_read_retry(&m, None, &cid, ts, pref, op).await
                                }
                            })
                            .buffer_unordered(conc);
                        while let Some(reply) = results.try_next().await? {
                            self.push_checked_cell_rows(reply, &mut all_rows)?;
                        }
                    } else {
                        let need_cap = (!pushdown.distinct)
                            .then_some(pushdown.limit)
                            .flatten()
                            .map(|l| pushdown.offset.saturating_add(l));
                        let op =
                            Arc::new(DistReadOp::CellTask(meta_target(&meta), None, pushdown.spec));
                        let mut dedup_cells: Vec<(u32, String)> = Vec::with_capacity(targets.len());
                        let mut seen = HashSet::with_capacity(targets.len());
                        let mut all_distinct_cells = true;
                        for p in &targets {
                            if seen.insert(p.cell_id.clone()) {
                                dedup_cells.push((p.partition_id, p.cell_id.clone()));
                            } else {
                                all_distinct_cells = false;
                            }
                        }
                        let range_order_desc = if need_cap.is_some()
                            && all_distinct_cells
                            && dedup_cells.len() > 1
                            && let Some(&(proj_i, desc, _)) = pushdown.order_by.first()
                            && let Some(part) = &meta.schema.partition
                            && let simpledb_catalog::PartitionStrategy::Range { column, ranges } =
                                &part.strategy
                            && let Some(col_ci) = meta.schema.column_index(column)
                            && !meta.schema.columns[col_ci].collation.normalizes_keys()
                        {
                            match op.as_ref() {
                                DistReadOp::CellTask(_, None, spec)
                                    if spec.scan.columns.get(proj_i) == Some(&col_ci) =>
                                {
                                    Some((desc, ranges))
                                }
                                _ => None,
                            }
                        } else {
                            None
                        };
                        if let (Some(cap), Some((desc, ranges))) = (need_cap, range_order_desc) {
                            sort_range_partitions_logical(&mut dedup_cells, ranges, desc);
                            for (_, cid) in dedup_cells {
                                if all_rows.len() >= cap {
                                    break;
                                }
                                self.qos.check_deadline()?;
                                let req_op = if !all_rows.is_empty()
                                    && let DistReadOp::CellTask(pt, st, spec) = op.as_ref()
                                    && let [cell_task::CellStage::TopN { order_by, limit }] =
                                        spec.stages.as_slice()
                                    && *limit > cap - all_rows.len()
                                {
                                    let mut narrowed = spec.clone();
                                    narrowed.stages = vec![cell_task::CellStage::TopN {
                                        order_by: order_by.clone(),
                                        limit: cap - all_rows.len(),
                                    }];
                                    Arc::new(DistReadOp::CellTask(pt.clone(), st.clone(), narrowed))
                                } else {
                                    op.clone()
                                };
                                let reply = self
                                    .partial_read_retry(&meta, None, &cid, ts, pref, req_op)
                                    .await?;
                                self.push_checked_cell_rows(reply, &mut all_rows)?;
                            }
                        } else if let Some(cap) = need_cap
                            && pushdown.order_by.is_empty()
                            && dedup_cells.len() > 1
                        {
                            // Unordered LIMIT: prioritize local-home leader shards first and
                            // probe progressively along a shard-count-aware geometric schedule
                            // to avoid waking all shards when early local shards already fill LIMIT.
                            let local_node = self.state.cluster.net.local();
                            dedup_cells.sort_by_key(|(_, cid)| {
                                let Ok(gid) = self.state.cell_id(cid) else {
                                    return 3u8;
                                };
                                let is_home = self.state.cluster.compute_home(gid) == Some(local_node);
                                let is_leader = self
                                    .state
                                    .cluster
                                    .net
                                    .peer(gid)
                                    .is_some_and(|p| p.is_leader_fast());
                                match (is_home, is_leader) {
                                    (true, true) => 0u8,
                                    (true, false) => 1u8,
                                    (false, true) => 2u8,
                                    (false, false) => 3u8,
                                }
                            });
                            let mut idx = 0usize;
                            for wave_sz in unordered_limit_waves(dedup_cells.len()) {
                                if idx >= dedup_cells.len() || all_rows.len() >= cap {
                                    break;
                                }
                                let end = idx.saturating_add(wave_sz).min(dedup_cells.len());
                                let batch: Vec<String> =
                                    dedup_cells[idx..end].iter().map(|(_, c)| c.clone()).collect();
                                idx = end;
                                if batch.len() == 1 {
                                    self.qos.check_deadline()?;
                                    let reply = self
                                        .partial_read_retry(
                                            &meta,
                                            None,
                                            &batch[0],
                                            ts,
                                            pref,
                                            op.clone(),
                                        )
                                        .await?;
                                    self.push_checked_cell_rows(reply, &mut all_rows)?;
                                } else {
                                    let mut results = stream::iter(batch)
                                        .map(|cid| {
                                            let (op, m) = (op.clone(), meta.clone());
                                            async move {
                                                self.partial_read_retry(&m, None, &cid, ts, pref, op)
                                                    .await
                                            }
                                        })
                                        .buffer_unordered(16);
                                    while let Some(reply) = results.try_next().await? {
                                        self.push_checked_cell_rows(reply, &mut all_rows)?;
                                        if all_rows.len() >= cap {
                                            break;
                                        }
                                    }
                                }
                            }
                        } else {
                            let mut results = self.fanout_cells(&meta, targets, ts, pref, op);
                            while let Some(reply) = results.try_next().await? {
                                self.push_checked_cell_rows(reply, &mut all_rows)?;
                            }
                        }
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
            cells.len().clamp(1, 16)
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

#[cfg(test)]
mod tests {
    use super::*;
    use simpledb_catalog::{
        ColumnDef, GlobalCatalogCache, HashAlgo, MemoryGlobalCatalog, PartitionSpec, TableSchema,
    };
    use simpledb_common::{Collation, DataType};

    fn make_global_with_orders() -> Arc<GlobalCatalogCache> {
        let cells = vec!["c1".into(), "c2".into()];
        let part = PartitionSpec::new_hash(vec!["id".into()], HashAlgo::ConsistentFmix, 2, &cells)
            .unwrap();
        let schema = TableSchema {
            default_collation: Collation::MysqlGeneralCi,
            table_id: 10,
            db_id: 1,
            name: "orders".into(),
            columns: vec![
                ColumnDef {
                    col_id: 1,
                    name: "id".into(),
                    data_type: DataType::BigInt,
                    declared_type: None,
                    nullable: false,
                    default_expr_sql: None,
                    on_update_precision: None,
                    auto_increment: false,
                    generated: None,
                    collation: Collation::Utf8mb4Bin,
                    comment: None,
                },
                ColumnDef {
                    col_id: 2,
                    name: "region".into(),
                    data_type: DataType::Varchar(Some(32)),
                    declared_type: None,
                    nullable: false,
                    default_expr_sql: None,
                    on_update_precision: None,
                    auto_increment: false,
                    generated: None,
                    collation: Collation::MysqlGeneralCi,
                    comment: None,
                },
                ColumnDef {
                    col_id: 3,
                    name: "amount".into(),
                    data_type: DataType::BigInt,
                    declared_type: None,
                    nullable: false,
                    default_expr_sql: None,
                    on_update_precision: None,
                    auto_increment: false,
                    generated: None,
                    collation: Collation::Utf8mb4Bin,
                    comment: None,
                },
            ],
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
            partition: Some(part),
            schema_version: 1,
            partition_group: None,
            comment: None,
            created_at_unix: 0,
        };
        let meta = GlobalTableMeta {
            tenant_slug: "default".into(),
            tenant_id: 1,
            db_name: "default".into(),
            db_id: 1,
            schema,
            schema_version: 1,
            partition_epoch: 1,
            updated_at_ms: 0,
            state: Default::default(),
            index_states: Default::default(),
        };
        let g = GlobalCatalogCache::new(MemoryGlobalCatalog::new());
        g.replace_snapshot(1, vec![meta]);
        g
    }

    #[test]
    fn explain_distributed_formats_pushdown_and_unified_fallback_plans() {
        let t = TenantContext::default_tenant();
        let g = make_global_with_orders();

        // 1. Pruned single-partition SELECT
        let out = explain_distributed_output(
            &t,
            "default",
            "SELECT * FROM orders WHERE id = 42",
            &[],
            &g,
            100,
        )
        .unwrap();
        assert_eq!(out.columns.len(), 2);
        assert_eq!(out.columns[0].name, "property");
        assert_eq!(out.columns[1].name, "value");
        assert!(
            out.rows[0][1]
                .as_str()
                .unwrap()
                .contains("SinglePartitionRead"),
            "unexpected plan: {:?}",
            out.rows
        );

        // 2. Two-stage distributed aggregate
        let out_agg = explain_distributed_output(
            &t,
            "default",
            "SELECT region, SUM(amount) FROM orders GROUP BY region",
            &[],
            &g,
            100,
        )
        .unwrap();
        assert!(
            out_agg.rows[0][1]
                .as_str()
                .unwrap()
                .contains("TwoStagePartialFinalAgg"),
            "unexpected agg plan: {:?}",
            out_agg.rows
        );

        // 3. Unsupported partitioned query shape (WITH RECURSIVE / WITH ROLLUP) reports fallback cleanly!
        let out_rec = explain_distributed_output(
            &t,
            "default",
            "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT o.id FROM orders o JOIN r ON o.id = r.n",
            &[],
            &g,
            100,
        )
        .unwrap();
        assert!(
            out_rec.rows[0][1]
                .as_str()
                .unwrap()
                .contains("SqlEngineStoreFallback"),
            "WITH RECURSIVE must report unified fallback: {:?}",
            out_rec.rows
        );

        let out_rollup = explain_distributed_output(
            &t,
            "default",
            "SELECT region, SUM(amount) FROM orders GROUP BY region WITH ROLLUP",
            &[],
            &g,
            100,
        )
        .unwrap();
        assert!(
            out_rollup.rows[0][1]
                .as_str()
                .unwrap()
                .contains("SqlEngineStoreFallback"),
            "WITH ROLLUP must report unified fallback: {:?}",
            out_rollup.rows
        );

        // 4. Unpartitioned table reports SingleCellPassthrough
        let out_unpart =
            explain_distributed_output(&t, "default", "SELECT * FROM other_tbl", &[], &g, 100)
                .unwrap();
        assert!(
            out_unpart.rows[0][1]
                .as_str()
                .unwrap()
                .contains("SingleCellPassthrough"),
            "{:?}",
            out_unpart.rows
        );

        // 5. Nested EXPLAIN DISTRIBUTED is cleanly rejected with SyntaxError
        assert!(matches!(
            explain_distributed_output(
                &t,
                "default",
                "EXPLAIN DISTRIBUTED SELECT * FROM orders",
                &[],
                &g,
                100,
            ),
            Err(DbError::SyntaxError(_))
        ));

        // 6. EXEC-1: FOR UPDATE / FOR SHARE truthfully report SqlEngineStoreFallback (locking read),
        //    OLTP point-get reports Store point-get, and DML UPDATE works cleanly (never Unsupported error!).
        let out_fu = explain_distributed_output(
            &t,
            "default",
            "SELECT * FROM orders WHERE id = 42 FOR UPDATE",
            &[],
            &g,
            100,
        )
        .unwrap();
        assert!(
            out_fu.rows[0][1]
                .as_str()
                .unwrap()
                .contains("SqlEngineStoreFallback"),
            "FOR UPDATE must report Store fallback: {:?}",
            out_fu.rows
        );
        assert!(
            out_fu.rows[1][1].as_str().unwrap().contains("FOR UPDATE"),
            "{:?}",
            out_fu.rows
        );

        let out_upd = explain_distributed_output(
            &t,
            "default",
            "UPDATE orders SET amount = 1 WHERE id = 42",
            &[],
            &g,
            100,
        )
        .unwrap();
        assert!(
            out_upd.rows[0][1]
                .as_str()
                .unwrap()
                .contains("SqlEngineStoreFallback"),
            "DML UPDATE must report Store execution strategy: {:?}",
            out_upd.rows
        );
    }

    #[test]
    fn exec1_show_partitions_hides_retired_orders_logically_and_handles_unpartitioned() {
        use simpledb_catalog::PartitionState;
        // 1. Unpartitioned returns clean empty rows (never WriterFenced!).
        assert!(show_partitions_rows(None).is_empty());

        // 2. Partitioned table after SPLIT PARTITION + Retired placement: hides Retired & keeps logical order!
        let cells = vec!["c1".into(), "c2".into()];
        let mut spec = PartitionSpec::new_range(
            "id".into(),
            vec![
                ("p0".into(), Some(Datum::Int64(100))),
                ("p1".into(), Some(Datum::Int64(200))),
                ("pmax".into(), None),
            ],
            &cells,
        )
        .unwrap();
        spec.split_range_partition("p0", Datum::Int64(50), "p0_a".into(), "p0_b".into(), "c2".into())
            .unwrap();
        // Mark an extra Retired placement to prove SHOW PARTITIONS excludes it.
        spec.placements.push(simpledb_catalog::PartitionPlacement {
            partition_id: 99,
            name: "p_retired".into(),
            cell_id: "c1".into(),
            state: PartitionState::Retired,
        });
        let rows = show_partitions_rows(Some(&spec));
        let names: Vec<&str> = rows.iter().map(|r| r[1].as_str().unwrap()).collect();
        assert_eq!(
            names,
            vec!["p0_a", "p0_b", "p1", "pmax"],
            "SHOW PARTITIONS must hide Retired placements and iterate in logical range order"
        );
    }

    #[test]
    fn cd14_preauth_blocks_schema_oracle_and_internal_gidx_in_explain_distributed() {
        use simpledb_common::RbacGrant;

        let g = make_global_with_orders();
        // Restricted user with SELECT ONLY on `public.allowed` (zero privileges on `default.*`).
        let mut restricted = TenantContext::default_tenant();
        restricted.enforce_rbac = true;
        restricted.grants = vec![RbacGrant {
            database: "public".into(),
            table: "allowed".into(),
            privileges: vec![Privilege::Select],
        }];

        // 1. Existing partitioned table, nonexistent column -> MUST return Forbidden (NOT ColumnNotFound!).
        let err_col = explain_distributed_output(
            &restricted,
            "default",
            "SELECT nonexistent_probe_col FROM orders",
            &[],
            &g,
            100,
        )
        .unwrap_err();
        assert!(
            matches!(err_col, DbError::Forbidden(_)),
            "CD-14: missing column probe on restricted table must fail with Forbidden, got {err_col:?}"
        );

        // 2. Unpartitioned / nonexistent table -> MUST also return Forbidden (not 200 SingleCellPassthrough!).
        let err_unpart = explain_distributed_output(
            &restricted,
            "default",
            "SELECT * FROM unpartitioned_secret",
            &[],
            &g,
            100,
        )
        .unwrap_err();
        assert!(
            matches!(err_unpart, DbError::Forbidden(_)),
            "CD-14: restricted EXPLAIN DISTRIBUTED must not leak SingleCellPassthrough, got {err_unpart:?}"
        );

        // 3. Even full-admin tenant cannot bypass `__gidx_*` guard via EXPLAIN DISTRIBUTED!
        let admin = TenantContext::default_tenant();
        for gidx_sql in [
            "SELECT * FROM __gidx_10_idx",
            "SHOW PARTITIONS FROM __gidx_10_idx",
            "SHOW CREATE TABLE __gidx_10_idx",
        ] {
            let err_gidx = explain_distributed_output(&admin, "default", gidx_sql, &[], &g, 100)
                .unwrap_err();
            assert!(
                matches!(err_gidx, DbError::Forbidden(_)),
                "CD-14: `{gidx_sql}` must be blocked with Forbidden, got {err_gidx:?}"
            );
        }

        // 4. CTE aliases do not falsely trigger Forbidden for authorized users.
        let mut orders_reader = TenantContext::default_tenant();
        orders_reader.enforce_rbac = true;
        orders_reader.grants = vec![RbacGrant {
            database: "default".into(),
            table: "orders".into(),
            privileges: vec![Privilege::Select],
        }];
        let cte_res = explain_distributed_output(
            &orders_reader,
            "default",
            "WITH recent AS (SELECT id FROM orders) SELECT * FROM recent",
            &[],
            &g,
            100,
        );
        assert!(cte_res.is_ok(), "CTE alias must not be misidentified as unauthorized table: {cte_res:?}");
    }

    #[tokio::test]
    async fn cd15_table_locks_write_blocks_partitioned_read_helper() {
        use simpledb_catalog::txn::{LockMode, TxnManager};
        use simpledb_catalog::{CatalogManager, TenantRegistry};
        use simpledb_common::config::{ObjectStoreConfig, StorageConfig, TxnConfig};
        use simpledb_storage::PrimaryStorage;
        use std::collections::BTreeMap;

        let tmp = tempfile::tempdir().unwrap();
        let storage = PrimaryStorage::open(StorageConfig {
            object_store: ObjectStoreConfig::LocalFs {
                root: tmp.path().to_string_lossy().into(),
            },
            group_commit_interval_ms: 1,
            ..Default::default()
        })
        .await
        .unwrap();
        let cat = CatalogManager::new(storage.clone());
        let tenants = TenantRegistry::new(storage.clone());
        let txn = TxnManager::new("c1", TxnConfig::default(), storage.clone());
        let sql = SqlEngine::new(storage, txn, cat.clone(), tenants, 4096, 500);
        let slot: OnceLock<Weak<SqlEngine>> = OnceLock::new();
        slot.set(Arc::downgrade(&sql)).unwrap();

        // Acquire EXCLUSIVE (WRITE) table lock for session A.
        let sess_a = Uuid::new_v4();
        let mut locked = BTreeMap::new();
        locked.insert("orders".to_owned(), LockMode::Exclusive);
        cat.table_locks
            .install(
                sess_a,
                1,
                "default",
                locked,
                std::time::Instant::now() + Duration::from_secs(60),
            )
            .unwrap();

        // Session B (outside session A's lock context) MUST be blocked by check_table_lock_read!
        let err = check_table_lock_read(&slot, 1, "default", "orders").unwrap_err();
        assert!(
            matches!(err, DbError::LockWaitTimeout),
            "CD-15: WRITE table lock must reject concurrent partitioned reads, got {err:?}"
        );

        // Unlocking restores read access.
        cat.table_locks.release(sess_a);
        check_table_lock_read(&slot, 1, "default", "orders").unwrap();
    }

    #[test]
    fn unordered_limit_wave_schedule_scales_geometrically_across_shard_counts() {
        assert!(unordered_limit_waves(0).is_empty());
        assert_eq!(unordered_limit_waves(1), vec![1]);
        assert_eq!(unordered_limit_waves(2), vec![1, 1]);
        assert_eq!(unordered_limit_waves(3), vec![1, 2]);
        assert_eq!(unordered_limit_waves(12), vec![1, 3, 8]);
        assert_eq!(unordered_limit_waves(64), vec![1, 4, 16, 43]);
        assert_eq!(unordered_limit_waves(256), vec![1, 4, 16, 64, 171]);

        for n in [1usize, 2, 3, 4, 5, 8, 12, 16, 32, 64, 128, 256, 1024, 4096] {
            let waves = unordered_limit_waves(n);
            assert_eq!(
                waves.first().copied(),
                Some(1),
                "first wave must always probe 1 preferred shard for n={n}"
            );
            assert_eq!(
                waves.iter().sum::<usize>(),
                n,
                "waves {waves:?} must cover all {n} shards exactly once"
            );
            assert!(
                waves.iter().all(|&w| w > 0),
                "waves {waves:?} must be strictly positive for n={n}"
            );
            assert!(
                waves.windows(2).all(|w| w[0] <= w[1]),
                "waves {waves:?} must be monotonically non-decreasing for n={n}"
            );
        }
    }
}
