//! Network-free Distributed SQL & 2PC Planner + Shared Compiled Point-SQL Cache (P2 + P3).

use crate::executor::resolve_db_and_table;
use crate::expr::{
    RowScope, bind_params, eval_expr, expr_contains_agg, ident_name, object_name_last,
};
use crate::parser::{ExtendedCommand, ParsedPartitionClause, parse_mysql_sql};
use crate::partial_agg::{PartialAggItem, PartialAggOp, PartialAggPlan};
use crate::planner::collect_and_conjuncts;
use crate::row_io::{cast_column, parse_single_expr};
use bytes::Bytes;
use dashmap::DashMap;
use simpledb_catalog::{
    GlobalCatalogCache, GlobalTableMeta, PartitionPlacement, PartitionSpec, TableSchema,
};
use simpledb_common::codec::{encode_mvcc_row_logical_key, encode_pk_suffix};
use simpledb_common::{Datum, DbError, DbResult, Row};
use sqlparser::ast::{
    AssignmentTarget, BinaryOperator, DuplicateTreatment, Expr, FunctionArg, FunctionArgExpr,
    FunctionArguments, GroupByExpr, InTarget, JoinConstraint, JoinOperator, LimitClause,
    OrderByKind, OrderBySort, Query, Select, SelectItem, SetExpr, Statement, TableFactor, Value,
};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::Bound;
use std::sync::{Arc, OnceLock};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShuffleJoinType {
    Inner,
    Left,
}

#[derive(Debug, Clone, Default)]
pub struct SortLimit {
    pub order_by: Vec<(String, bool)>,
    pub limit: Option<usize>,
    pub offset: usize,
}

#[derive(Debug, Clone)]
pub enum DistributedPlan {
    CreatePartitionedTable {
        db: String,
        table_name: String,
        base_create_sql: String,
        parsed_partition: ParsedPartitionClause,
        if_not_exists: bool,
    },
    DropPartitionedTable {
        meta: Arc<GlobalTableMeta>,
        if_exists: bool,
    },
    CreateGlobalIndex {
        meta: Arc<GlobalTableMeta>,
        unique: bool,
        index_name: String,
        columns: Vec<String>,
    },
    SplitPartition {
        meta: Arc<GlobalTableMeta>,
        target_partition: String,
        split_at: Datum,
        left_name: String,
        right_name: String,
        target_cell: Option<String>,
    },
    ShowPartitions {
        meta: Arc<GlobalTableMeta>,
    },
    ExplainDistributed {
        plan_summary: Vec<(String, String)>,
        referenced_tables: Vec<(String, String)>,
    },
    DistributedSelect {
        meta: Arc<GlobalTableMeta>,
        targets: Vec<PartitionPlacement>,
        sql: String,
        params: Vec<Datum>,
        sl: SortLimit,
    },
    TwoStageAgg {
        meta: Arc<GlobalTableMeta>,
        targets: Vec<PartitionPlacement>,
        partial_plan: PartialAggPlan,
    },
    DistributedJoin {
        left_meta: Arc<GlobalTableMeta>,
        right_meta: Option<Arc<GlobalTableMeta>>,
        right_unpart: Option<(String, String)>,
        targets: Vec<PartitionPlacement>,
        left_alias: String,
        right_alias: String,
        left_join_col: String,
        right_join_col: String,
        join_type: ShuffleJoinType,
        sql: String,
        params: Vec<Datum>,
        sl: SortLimit,
        colocated: bool,
    },
    DistributedInsert {
        meta: Arc<GlobalTableMeta>,
        per_partition_rows: BTreeMap<u32, Vec<Row>>,
        ignore: bool,
    },
    DistributedDml {
        meta: Arc<GlobalTableMeta>,
        targets: Vec<PartitionPlacement>,
        pk_logical_key: Option<Bytes>,
        sql: String,
        params: Vec<Datum>,
        is_delete: bool,
    },
}

impl DistributedPlan {
    pub fn describe(&self) -> Vec<(String, String)> {
        let (pt, detail) = match self {
            Self::CreatePartitionedTable {
                table_name,
                parsed_partition,
                ..
            } => (
                "CreatePartitionedTable",
                format!("{table_name} ({:?})", parsed_partition.kind),
            ),
            Self::DropPartitionedTable { meta, .. } => {
                ("DropPartitionedTable", meta.schema.name.clone())
            }
            Self::CreateGlobalIndex {
                meta,
                index_name,
                columns,
                unique,
            } => (
                "CreateGlobalIndex",
                format!(
                    "{}.{index_name} unique={unique} ({})",
                    meta.schema.name,
                    columns.join(",")
                ),
            ),
            Self::SplitPartition {
                meta,
                target_partition,
                split_at,
                left_name,
                right_name,
                ..
            } => (
                "ZeroCopyOnlineSplit",
                format!(
                    "{}.{target_partition} at {split_at:?} -> {left_name},{right_name}",
                    meta.schema.name
                ),
            ),
            Self::ShowPartitions { meta } => ("ShowPartitions", meta.schema.name.clone()),
            Self::ExplainDistributed { plan_summary, .. } => return plan_summary.clone(),
            Self::DistributedSelect { meta, targets, .. } if targets.len() == 1 => (
                "SinglePartitionRead (Pruned)",
                format!(
                    "{} -> {} ({})",
                    meta.schema.name, targets[0].name, targets[0].cell_id
                ),
            ),
            Self::DistributedSelect {
                meta, targets, sl, ..
            } => (
                "ScatterGatherSelect",
                format!(
                    "{} ({} shards, limit={:?})",
                    meta.schema.name,
                    targets.len(),
                    sl.limit
                ),
            ),
            Self::TwoStageAgg {
                meta,
                targets,
                partial_plan,
            } => (
                "TwoStagePartialFinalAgg",
                format!(
                    "{} ({} shards, {} aggs)",
                    meta.schema.name,
                    targets.len(),
                    partial_plan.agg_items.len()
                ),
            ),
            Self::DistributedJoin {
                left_meta,
                right_meta,
                targets,
                colocated: true,
                ..
            } => (
                "ColocatedPartitionWiseJoin",
                format!(
                    "{} JOIN {} ({} shards)",
                    left_meta.schema.name,
                    right_meta.as_ref().map_or("", |m| m.schema.name.as_str()),
                    targets.len()
                ),
            ),
            Self::DistributedJoin {
                left_meta,
                right_meta,
                left_join_col,
                right_join_col,
                ..
            } => (
                "RouterHashShuffleJoin",
                format!(
                    "{} JOIN {} ON {left_join_col}={right_join_col}",
                    left_meta.schema.name,
                    right_meta
                        .as_ref()
                        .map_or("unpartitioned", |m| m.schema.name.as_str())
                ),
            ),
            Self::DistributedInsert {
                meta,
                per_partition_rows,
                ..
            } => (
                if per_partition_rows.len() <= 1 {
                    "DistributedInsert (1PC Fast-Path)"
                } else {
                    "DistributedInsert (Percolator 2PC)"
                },
                format!("{} ({} shards)", meta.schema.name, per_partition_rows.len()),
            ),
            Self::DistributedDml {
                meta,
                targets,
                pk_logical_key,
                ..
            } => (
                if pk_logical_key.is_some() {
                    "DistributedPointDml (1PC / Fused 2PC)"
                } else {
                    "DistributedScanDml (Percolator 2PC)"
                },
                format!("{} ({} shards)", meta.schema.name, targets.len()),
            ),
        };
        vec![("plan_type".into(), pt.into()), ("detail".into(), detail)]
    }

    /// R2-SEC-1: Tables referenced by this plan, used for `EXPLAIN DISTRIBUTED` RBAC checks.
    pub fn referenced_tables(&self) -> Vec<(String, String)> {
        match self {
            Self::CreatePartitionedTable { db, table_name, .. } => {
                vec![(db.clone(), table_name.clone())]
            }
            Self::DropPartitionedTable { meta, .. }
            | Self::CreateGlobalIndex { meta, .. }
            | Self::SplitPartition { meta, .. }
            | Self::ShowPartitions { meta }
            | Self::DistributedSelect { meta, .. }
            | Self::TwoStageAgg { meta, .. }
            | Self::DistributedInsert { meta, .. }
            | Self::DistributedDml { meta, .. } => {
                vec![(meta.db_name.clone(), meta.schema.name.clone())]
            }
            Self::DistributedJoin {
                left_meta,
                right_meta,
                right_unpart,
                ..
            } => {
                let mut v = vec![(left_meta.db_name.clone(), left_meta.schema.name.clone())];
                if let Some(rm) = right_meta {
                    v.push((rm.db_name.clone(), rm.schema.name.clone()));
                } else if let Some((rdb, rtbl)) = right_unpart {
                    v.push((rdb.clone(), rtbl.clone()));
                }
                v
            }
            Self::ExplainDistributed {
                referenced_tables, ..
            } => referenced_tables.clone(),
        }
    }
}

pub(crate) fn eval_const(e: &Expr) -> DbResult<Datum> {
    eval_expr(e, &[], &RowScope::default())
}
pub(crate) fn strip_nested(mut e: &Expr) -> &Expr {
    while let Expr::Nested(i) = e {
        e = i;
    }
    e
}
pub(crate) fn col_id_bare(e: &Expr) -> Option<String> {
    match strip_nested(e) {
        Expr::Identifier(i) => Some(ident_name(i)),
        Expr::CompoundIdentifier(is) => is.last().map(ident_name),
        _ => None,
    }
}
fn expr_col_name(e: &Expr) -> String {
    col_id_bare(e).unwrap_or_else(|| e.to_string())
}
fn is_ph(e: &Expr) -> bool {
    matches!(e, Expr::Value(v) if matches!(v.value, Value::Placeholder(_)))
}

// ---- 100× Shared Router + Cell Compiled Point-SQL Cache ----
pub(crate) enum FastSetVal {
    Param(usize),
    Const(Datum),
}
pub(crate) enum PointOp {
    Select {
        proj: Option<Vec<Option<String>>>,
        limit: Option<usize>,
        offset: usize,
    },
    Update {
        fast_set: Option<(String, FastSetVal, i8)>,
    },
    Delete,
}
pub(crate) struct CompiledPointSql {
    pub db: Option<String>,
    pub table: String,
    pub col: String,
    pub param_idx: usize,
    pub op: PointOp,
}
pub(crate) fn shared_sql_cache()
-> &'static DashMap<String, (Arc<Statement>, Option<Arc<CompiledPointSql>>)> {
    static C: OnceLock<DashMap<String, (Arc<Statement>, Option<Arc<CompiledPointSql>>)>> =
        OnceLock::new();
    C.get_or_init(|| DashMap::with_capacity(1024))
}
fn ph_count(e: &Expr) -> usize {
    match e {
        e if is_ph(e) => 1,
        Expr::BinaryOp { left, right, .. } => ph_count(left) + ph_count(right),
        Expr::UnaryOp { expr, .. } | Expr::Nested(expr) | Expr::Cast { expr, .. } => ph_count(expr),
        _ => 0,
    }
}
fn compile_point(stmt: &Arc<Statement>) -> Option<CompiledPointSql> {
    let (name, alias, we, p0, op) = match stmt.as_ref() {
        Statement::Update(u) => {
            let TableFactor::Table { name, alias, .. } = &u.table.relation else {
                return None;
            };
            let p0 = u.assignments.iter().map(|a| ph_count(&a.value)).sum();
            let fast_set = (u.assignments.len() == 1)
                .then(|| {
                    let AssignmentTarget::ColumnName(obj) = &u.assignments[0].target else {
                        return None;
                    };
                    let sc = obj.0.last()?.to_string().trim_matches('`').to_string();
                    let val_of = |e: &Expr| -> Option<FastSetVal> {
                        if is_ph(e) {
                            Some(FastSetVal::Param(0))
                        } else if ph_count(e) == 0 {
                            eval_const(e).ok().map(FastSetVal::Const)
                        } else {
                            None
                        }
                    };
                    let (fv, sign) = match &u.assignments[0].value {
                        Expr::BinaryOp {
                            left: l,
                            op: BinaryOperator::Plus,
                            right: r,
                        } if col_id_bare(l).is_some_and(|c| c.eq_ignore_ascii_case(&sc)) => {
                            (val_of(r)?, 1i8)
                        }
                        Expr::BinaryOp {
                            left: l,
                            op: BinaryOperator::Minus,
                            right: r,
                        } if col_id_bare(l).is_some_and(|c| c.eq_ignore_ascii_case(&sc)) => {
                            (val_of(r)?, -1i8)
                        }
                        e => (val_of(e)?, 0i8),
                    };
                    Some((sc, fv, sign))
                })
                .flatten();
            (
                name,
                alias,
                u.selection.as_ref()?,
                p0,
                PointOp::Update { fast_set },
            )
        }
        Statement::Delete(d) => {
            let ts = match &d.from {
                sqlparser::ast::FromTable::WithFromKeyword(v)
                | sqlparser::ast::FromTable::WithoutKeyword(v) => v,
            };
            let TableFactor::Table { name, alias, .. } = &ts.first()?.relation else {
                return None;
            };
            (name, alias, d.selection.as_ref()?, 0, PointOp::Delete)
        }
        Statement::Query(q) => {
            let SetExpr::Select(sel) = q.body.as_ref() else {
                return None;
            };
            let first = sel.from.first()?;
            if !first.joins.is_empty() || sel.from.len() != 1 || query_has_agg(sel) {
                return None;
            }
            let TableFactor::Table { name, alias, .. } = &first.relation else {
                return None;
            };
            let p0 = sel
                .projection
                .iter()
                .map(|it| match it {
                    SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => {
                        ph_count(e)
                    }
                    _ => 0,
                })
                .sum();
            let (limit, offset) = extract_limit_offset(q).ok()?;
            let proj = (q.order_by.is_none() && p0 == 0)
                .then(|| {
                    sel.projection
                        .iter()
                        .map(|it| match it {
                            SelectItem::Wildcard(_) => Some(None),
                            SelectItem::UnnamedExpr(e) => Some(Some(col_id_bare(e)?)),
                            _ => None,
                        })
                        .collect::<Option<Vec<_>>>()
                })
                .flatten();
            (
                name,
                alias,
                sel.selection.as_ref()?,
                p0,
                PointOp::Select {
                    proj,
                    limit,
                    offset,
                },
            )
        }
        _ => return None,
    };
    let (db, table): (Option<String>, String) = match name.0.len() {
        1 => (None, name.0[0].to_string().trim_matches('`').to_string()),
        2 => (
            Some(name.0[0].to_string().trim_matches('`').to_string()),
            name.0[1].to_string().trim_matches('`').to_string(),
        ),
        _ => return None,
    };
    let Expr::BinaryOp {
        left,
        op: BinaryOperator::Eq,
        right,
    } = strip_nested(we)
    else {
        return None;
    };
    let col = col_match_rel(left, alias.as_ref().map_or(&table, |a| &a.name.value))?;
    is_ph(right).then_some(CompiledPointSql {
        db,
        table,
        col,
        param_idx: p0,
        op,
    })
}

const MAX_CACHED_SQL_BYTES: usize = 16_384;

pub(crate) fn get_or_cache_stmt(
    sql: &str,
    cacheable: bool,
) -> DbResult<(Arc<Statement>, Option<Arc<CompiledPointSql>>)> {
    let can_cache = cacheable && sql.len() <= MAX_CACHED_SQL_BYTES;
    if can_cache && let Some(h) = shared_sql_cache().get(sql) {
        return Ok(h.value().clone());
    }
    let st = parse_mysql_sql(sql)?
        .statements
        .into_iter()
        .next()
        .ok_or_else(|| DbError::SyntaxError("empty SQL".into()))?;
    let arc = Arc::new(st);
    let pair = (
        arc.clone(),
        can_cache
            .then(|| compile_point(&arc).map(Arc::new))
            .flatten(),
    );
    if can_cache {
        let c = shared_sql_cache();
        if c.len() >= 4096 {
            c.clear();
        }
        c.insert(sql.into(), pair.clone());
    }
    Ok(pair)
}

/// R2-SEC-2: Reserve internal global index table prefix `__gidx_` against direct user SQL access.
fn check_not_internal_gidx(table: &str) -> DbResult<()> {
    if table.len() >= 7 && table.as_bytes()[..7].eq_ignore_ascii_case(b"__gidx_") {
        return Err(DbError::Forbidden(format!(
            "direct SQL access to internal global index table '{table}' is forbidden"
        )));
    }
    Ok(())
}

fn eval_fast(
    t: &CompiledPointSql,
    slug: &str,
    ddb: &str,
    sql: &str,
    params: &[Datum],
    cat: &GlobalCatalogCache,
) -> Option<DbResult<Option<DistributedPlan>>> {
    if let Err(e) = check_not_internal_gidx(&t.table) {
        return Some(Err(e));
    }
    let Some(meta) = cat.get_cached(slug, t.db.as_deref().unwrap_or(ddb), &t.table) else {
        return Some(Ok(None));
    };
    let spec = meta.schema.partition.as_ref()?;
    let (pcols, ci) = (spec.partition_columns(), meta.schema.column_index(&t.col)?);
    if pcols.len() != 1 || !pcols[0].eq_ignore_ascii_case(&t.col) {
        return None;
    }
    let raw = params.get(t.param_idx)?;
    if raw.is_null() {
        return None;
    }
    let cv = cast_column(raw, &meta.schema.columns[ci]).ok()?;
    let pl = spec
        .placement_for(spec.route_values(std::slice::from_ref(&cv)).ok()?)?
        .clone();
    match &t.op {
        PointOp::Select { limit, offset, .. } => {
            Some(Ok(Some(DistributedPlan::DistributedSelect {
                meta,
                targets: vec![pl],
                sql: sql.into(),
                params: params.to_vec(),
                sl: SortLimit {
                    order_by: Vec::new(),
                    limit: *limit,
                    offset: *offset,
                },
            })))
        }
        PointOp::Update { .. } | PointOp::Delete => {
            if meta.schema.pk_col_indices().as_slice() != [ci] {
                return None;
            }
            let lk = encode_mvcc_row_logical_key(&encode_pk_suffix(std::slice::from_ref(&cv)));
            Some(Ok(Some(DistributedPlan::DistributedDml {
                meta,
                targets: vec![pl],
                pk_logical_key: Some(lk),
                sql: sql.into(),
                params: params.to_vec(),
                is_delete: matches!(t.op, PointOp::Delete),
            })))
        }
    }
}

pub fn plan_distributed_sql(
    slug: &str,
    ddb: &str,
    sql: &str,
    params: &[Datum],
    cat: &GlobalCatalogCache,
) -> DbResult<Option<DistributedPlan>> {
    if let Some(parts) = crate::parser::split_sql_statements(sql)? {
        // The Cell executes a local script under a single session. Check all
        // statements before allowing even its first write to reach the Cell.
        let mut db = ddb.to_owned();
        for part in parts {
            let Ok(parsed) = parse_mysql_sql(part) else {
                // The Cell reports the failing statement and completed prefix.
                continue;
            };
            if references_global_table(slug, &db, &parsed, cat) {
                return Err(DbError::Unsupported(
                    "send partitioned statements separately or use /v1/tx/batch for DML".into(),
                ));
            }
            use sqlparser::ast::Use;
            if let [Statement::Use(Use::Object(n) | Use::Database(n) | Use::Schema(n))] =
                parsed.statements.as_slice()
            {
                db = object_name_last(n);
            }
        }
        return Ok(None);
    }
    plan_distributed_sql_inner(slug, ddb, sql, params, cat, 0)
}

fn references_global_table(
    slug: &str,
    db: &str,
    parsed: &crate::parser::ParsedSql,
    cat: &GlobalCatalogCache,
) -> bool {
    use sqlparser::ast::ObjectType;
    use std::ops::ControlFlow;
    if parsed.partition_clause.is_some() {
        return true;
    }
    match &parsed.extended {
        Some(
            ExtendedCommand::RenameIndex {
                database, table, ..
            }
            | ExtendedCommand::ShowIndexes { database, table },
        ) => {
            return cat
                .get_cached(slug, database.as_deref().unwrap_or(db), table)
                .is_some();
        }
        Some(
            ExtendedCommand::ShowPartitions { .. }
            | ExtendedCommand::CreateGlobalIndex { .. }
            | ExtendedCommand::SplitPartition { .. }
            | ExtendedCommand::ExplainDistributed { .. },
        ) => return true,
        _ => {}
    }
    parsed.statements.iter().any(|stmt| {
        if let Statement::Drop {
            object_type: ObjectType::Database | ObjectType::Schema,
            names,
            ..
        } = stmt
        {
            return names
                .iter()
                .any(|n| cat.has_tables_in_db(slug, &object_name_last(n)));
        }
        sqlparser::ast::visit_relations(stmt, |name| match resolve_db_and_table(db, name) {
            Ok((d, t)) if cat.get_cached(slug, &d, &t).is_some() => ControlFlow::Break(()),
            _ => ControlFlow::Continue(()),
        })
        .is_break()
    })
}

fn plan_distributed_sql_inner(
    slug: &str,
    ddb: &str,
    sql: &str,
    params: &[Datum],
    cat: &GlobalCatalogCache,
    depth: u8,
) -> DbResult<Option<DistributedPlan>> {
    if !params.is_empty()
        && let Some(h) = shared_sql_cache().get(sql)
        && let Some(ref t) = h.value().1
        && let Some(r) = eval_fast(t, slug, ddb, sql, params, cat)
    {
        return r;
    }
    let parsed = parse_mysql_sql(sql)?;
    if let Some(ext) = parsed.extended {
        return match ext {
            ExtendedCommand::ShowPartitions { database, table } => {
                check_not_internal_gidx(&table)?;
                Ok(cat
                    .get_cached(slug, database.as_deref().unwrap_or(ddb), &table)
                    .map(|meta| DistributedPlan::ShowPartitions { meta }))
            }
            ExtendedCommand::ExplainDistributed { inner_sql } => {
                // R2-SEC-3: Prevent recursive `EXPLAIN DISTRIBUTED EXPLAIN DISTRIBUTED ...` stack overflow!
                if depth >= 1 {
                    return Err(DbError::SyntaxError(
                        "nested EXPLAIN DISTRIBUTED is not supported".into(),
                    ));
                }
                let inner =
                    plan_distributed_sql_inner(slug, ddb, &inner_sql, params, cat, depth + 1)?;
                let (sum, referenced_tables) = match inner {
                    Some(p) => (p.describe(), p.referenced_tables()),
                    None => (
                        vec![(
                            "plan_type".into(),
                            "SingleCellPassthrough (non-partitioned fast-path)".into(),
                        )],
                        Vec::new(),
                    ),
                };
                Ok(Some(DistributedPlan::ExplainDistributed {
                    plan_summary: sum,
                    referenced_tables,
                }))
            }
            ExtendedCommand::SplitPartition {
                database,
                table,
                target_partition,
                split_at_sql,
                left_name,
                right_name,
                target_cell,
            } => {
                check_not_internal_gidx(&table)?;
                let meta = cat
                    .get_cached(slug, database.as_deref().unwrap_or(ddb), &table)
                    .ok_or_else(|| DbError::TableNotFound(table.clone()))?;
                let e = parse_single_expr(&split_at_sql)?;
                Ok(Some(DistributedPlan::SplitPartition {
                    meta,
                    target_partition,
                    split_at: eval_const(&e)?,
                    left_name,
                    right_name,
                    target_cell,
                }))
            }
            ExtendedCommand::CreateGlobalIndex {
                unique,
                index_name,
                database,
                table,
                columns,
            } => {
                check_not_internal_gidx(&table)?;
                let meta = cat
                    .get_cached(slug, database.as_deref().unwrap_or(ddb), &table)
                    .ok_or_else(|| DbError::TableNotFound(table.clone()))?;
                Ok(Some(DistributedPlan::CreateGlobalIndex {
                    meta,
                    unique,
                    index_name,
                    columns,
                }))
            }
            _ => Ok(None),
        };
    }
    let Some(mut stmt) = parsed.statements.into_iter().next() else {
        return Ok(None);
    };
    if let Statement::CreateTable(ref ct) = stmt
        && let Some(parsed_partition) = parsed.partition_clause
    {
        let ((db, table_name), (base_create_sql, _)) = (
            resolve_db_and_table(ddb, &ct.name)?,
            crate::parser::extract_partition_clause(sql)?,
        );
        check_not_internal_gidx(&table_name)?;
        return Ok(Some(DistributedPlan::CreatePartitionedTable {
            db: db.into_owned(),
            table_name,
            base_create_sql,
            parsed_partition,
            if_not_exists: ct.if_not_exists,
        }));
    }
    if cat.is_empty_fast() {
        return Ok(None);
    }
    if !params.is_empty() {
        if sql.len() <= MAX_CACHED_SQL_BYTES {
            let c = shared_sql_cache();
            if !c.contains_key(sql) {
                if c.len() >= 4096 {
                    c.clear();
                }
                let arc = Arc::new(stmt.clone());
                let tpl = compile_point(&arc).map(Arc::new);
                c.insert(sql.into(), (arc, tpl.clone()));
                if let Some(ref t) = tpl
                    && let Some(r) = eval_fast(t, slug, ddb, sql, params, cat)
                {
                    return r;
                }
            }
        }
        let mut cur = 0;
        bind_params(&mut stmt, params, &mut cur)?;
    }
    match &stmt {
        Statement::Drop {
            object_type: sqlparser::ast::ObjectType::Table,
            names,
            if_exists,
            ..
        } if names.len() == 1 => {
            let (db, tbl) = resolve_db_and_table(ddb, &names[0])?;
            check_not_internal_gidx(&tbl)?;
            Ok(cat
                .get_cached(slug, &db, &tbl)
                .map(|meta| DistributedPlan::DropPartitionedTable {
                    meta,
                    if_exists: *if_exists,
                }))
        }
        Statement::Insert(ins) => {
            let sqlparser::ast::TableObject::TableName(ref name) = ins.table else {
                return Ok(None);
            };
            let (db, tbl) = resolve_db_and_table(ddb, name)?;
            check_not_internal_gidx(&tbl)?;
            let Some(meta) = cat.get_cached(slug, &db, &tbl) else {
                return Ok(None);
            };
            let spec = meta
                .schema
                .partition
                .as_ref()
                .ok_or_else(|| DbError::Internal("missing spec".into()))?;
            Ok(Some(DistributedPlan::DistributedInsert {
                per_partition_rows: route_insert_values(&meta.schema, spec, ins)?,
                meta,
                ignore: ins.ignore,
            }))
        }
        Statement::Update(u) => {
            let TableFactor::Table { name, alias, .. } = &u.table.relation else {
                return Ok(None);
            };
            plan_dml(
                slug,
                ddb,
                name,
                alias.as_ref(),
                u.selection.as_ref(),
                sql,
                params,
                &stmt,
                false,
                cat,
            )
        }
        Statement::Delete(d) => {
            let ts = match &d.from {
                sqlparser::ast::FromTable::WithFromKeyword(v)
                | sqlparser::ast::FromTable::WithoutKeyword(v) => v,
            };
            let Some(TableFactor::Table { name, alias, .. }) = ts.first().map(|t| &t.relation)
            else {
                return Ok(None);
            };
            plan_dml(
                slug,
                ddb,
                name,
                alias.as_ref(),
                d.selection.as_ref(),
                sql,
                params,
                &stmt,
                true,
                cat,
            )
        }
        Statement::Query(q) => plan_query(slug, ddb, q, sql, params, &stmt, cat),
        _ => Ok(None),
    }
}

#[allow(clippy::too_many_arguments)]
fn plan_dml(
    slug: &str,
    ddb: &str,
    name: &sqlparser::ast::ObjectName,
    alias: Option<&sqlparser::ast::TableAlias>,
    sel: Option<&Expr>,
    raw: &str,
    params: &[Datum],
    bound: &Statement,
    is_delete: bool,
    cat: &GlobalCatalogCache,
) -> DbResult<Option<DistributedPlan>> {
    let (db, tbl) = resolve_db_and_table(ddb, name)?;
    check_not_internal_gidx(&tbl)?;
    let Some(meta) = cat.get_cached(slug, &db, &tbl) else {
        return Ok(None);
    };
    let (rel, spec) = (
        alias.map_or(tbl.as_str(), |a| a.name.value.as_str()),
        meta.schema
            .partition
            .as_ref()
            .ok_or_else(|| DbError::Internal("missing partition spec".into()))?,
    );
    let (sql, fwd) = if params.is_empty() {
        (bound.to_string(), Vec::new())
    } else {
        (raw.into(), params.to_vec())
    };
    let (targets, pk_logical_key) = match extract_exact_pk(&meta.schema, spec, rel, sel)? {
        Some((pl, lk)) => (vec![pl], Some(lk)),
        None => (prune_targets(&meta.schema, spec, rel, sel)?, None),
    };
    Ok(Some(DistributedPlan::DistributedDml {
        meta,
        targets,
        pk_logical_key,
        sql,
        params: fwd,
        is_delete,
    }))
}

fn query_has_agg(sel: &Select) -> bool {
    sel.projection.iter().any(|it| matches!(it, SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } | SelectItem::ExprWithAliases { expr: e, .. } if expr_contains_agg(e)))
        || !matches!(sel.group_by, GroupByExpr::Expressions(ref v, _) if v.is_empty())
}

fn plan_query(
    slug: &str,
    ddb: &str,
    q: &Query,
    raw: &str,
    params: &[Datum],
    bound: &Statement,
    cat: &GlobalCatalogCache,
) -> DbResult<Option<DistributedPlan>> {
    let SetExpr::Select(sel) = q.body.as_ref() else {
        return Ok(None);
    };
    let Some(first) = sel.from.first() else {
        return Ok(None);
    };
    let TableFactor::Table { name, alias, .. } = &first.relation else {
        return Ok(None);
    };
    let (db, tbl) = resolve_db_and_table(ddb, name)?;
    check_not_internal_gidx(&tbl)?;
    let (l_meta, (limit, offset), has_agg) = (
        cat.get_cached(slug, &db, &tbl),
        extract_limit_offset(q)?,
        query_has_agg(sel),
    );
    let sl = SortLimit {
        order_by: extract_order_by_names(q),
        limit,
        offset,
    };
    if let Some(j) = first.joins.first()
        && first.joins.len() == 1
        && let TableFactor::Table {
            name: rn,
            alias: ra_o,
            ..
        } = &j.relation
    {
        let (rdb, rtbl) = resolve_db_and_table(ddb, rn)?;
        check_not_internal_gidx(&rtbl)?;
        let r_meta = cat.get_cached(slug, &rdb, &rtbl);
        if l_meta.is_none() && r_meta.is_none() {
            return Ok(None);
        }
        let (la, ra) = (
            alias.as_ref().map_or(tbl.clone(), |a| ident_name(&a.name)),
            ra_o.as_ref().map_or(rtbl.clone(), |a| ident_name(&a.name)),
        );
        let jtype = if matches!(
            j.join_operator,
            JoinOperator::Left(_) | JoinOperator::LeftOuter(_)
        ) {
            ShuffleJoinType::Left
        } else {
            ShuffleJoinType::Inner
        };
        let on = match &j.join_operator {
            JoinOperator::Inner(JoinConstraint::On(e))
            | JoinOperator::Join(JoinConstraint::On(e))
            | JoinOperator::Left(JoinConstraint::On(e))
            | JoinOperator::LeftOuter(JoinConstraint::On(e)) => Some(e),
            _ => None,
        };
        if let Some((lc, rc)) = on.and_then(|e| extract_equi_join_cols(e, &la, &ra))
            && let Some(lm) = l_meta
        {
            let coloc = !has_agg
                && r_meta
                    .as_ref()
                    .is_some_and(|rm| is_colocated_join(&lm, rm, &lc, &rc));
            let targets = if coloc {
                lm.schema
                    .partition
                    .as_ref()
                    .ok_or_else(|| DbError::Internal("missing partition spec".into()))?
                    .all_active_placements()
                    .into_iter()
                    .cloned()
                    .collect()
            } else {
                Vec::new()
            };
            return Ok(Some(DistributedPlan::DistributedJoin {
                left_meta: lm,
                right_unpart: r_meta.is_none().then(|| (rdb.into_owned(), rtbl)),
                right_meta: r_meta,
                targets,
                left_alias: la,
                right_alias: ra,
                left_join_col: lc,
                right_join_col: rc,
                join_type: jtype,
                sql: bound.to_string(),
                params: Vec::new(),
                sl,
                colocated: coloc,
            }));
        }
    }
    let Some(meta) = l_meta else {
        return Ok(None);
    };
    let targets = prune_targets(
        &meta.schema,
        meta.schema
            .partition
            .as_ref()
            .ok_or_else(|| DbError::Internal("missing partition spec".into()))?,
        alias.as_ref().map_or(&tbl, |a| &a.name.value),
        sel.selection.as_ref(),
    )?;
    if has_agg && let Some(partial_plan) = build_partial_agg_plan(&db, &tbl, q, sel)? {
        return Ok(Some(DistributedPlan::TwoStageAgg {
            meta,
            targets,
            partial_plan,
        }));
    }
    let (sql, fwd) = if params.is_empty() {
        (bound.to_string(), Vec::new())
    } else {
        (raw.into(), params.to_vec())
    };
    Ok(Some(DistributedPlan::DistributedSelect {
        meta,
        targets,
        sql,
        params: fwd,
        sl,
    }))
}

pub fn is_colocated_join(l: &GlobalTableMeta, r: &GlobalTableMeta, lc: &str, rc: &str) -> bool {
    let (Some(lp), Some(rp)) = (&l.schema.partition, &r.schema.partition) else {
        return false;
    };
    let (lps, rps) = (lp.partition_columns(), rp.partition_columns());
    lps.len() == 1
        && rps.len() == 1
        && lps[0].eq_ignore_ascii_case(lc)
        && rps[0].eq_ignore_ascii_case(rc)
        && lp.is_colocated_with(rp)
}

pub(crate) fn extract_equi_join_cols(e: &Expr, la: &str, ra: &str) -> Option<(String, String)> {
    let Expr::BinaryOp {
        left,
        op: BinaryOperator::Eq,
        right,
    } = strip_nested(e)
    else {
        return None;
    };
    let sc = |x: &Expr| match x {
        Expr::CompoundIdentifier(is) if is.len() == 2 => {
            Some((ident_name(&is[0]), ident_name(&is[1])))
        }
        _ => None,
    };
    let ((a1, c1), (a2, c2)) = (sc(left)?, sc(right)?);
    if a1.eq_ignore_ascii_case(la) && a2.eq_ignore_ascii_case(ra) {
        Some((c1, c2))
    } else if a1.eq_ignore_ascii_case(ra) && a2.eq_ignore_ascii_case(la) {
        Some((c2, c1))
    } else {
        None
    }
}

pub(crate) fn extract_limit_offset(q: &Query) -> DbResult<(Option<usize>, usize)> {
    let ev = |e: &Expr| Ok::<_, DbError>(eval_const(e)?.as_i64().map(|n| n.max(0) as usize));
    match q.limit_clause.as_ref() {
        Some(LimitClause::LimitOffset { limit, offset, .. }) => Ok((
            limit.as_ref().map(ev).transpose()?.flatten(),
            offset
                .as_ref()
                .map(|o| ev(&o.value))
                .transpose()?
                .flatten()
                .unwrap_or(0),
        )),
        Some(LimitClause::OffsetCommaLimit { offset, limit }) => {
            Ok((ev(limit)?, ev(offset)?.unwrap_or(0)))
        }
        None => Ok((None, 0)),
    }
}

fn extract_order_by_names(q: &Query) -> Vec<(String, bool)> {
    let Some(OrderByKind::Expressions(es)) = q.order_by.as_ref().map(|o| &o.kind) else {
        return Vec::new();
    };
    es.iter()
        .map(|o| {
            (
                expr_col_name(&o.expr),
                matches!(o.options.sort, Some(OrderBySort::Desc)),
            )
        })
        .collect()
}

fn parse_agg_op(f: &sqlparser::ast::Function) -> Option<PartialAggOp> {
    if f.over.is_some() || f.filter.is_some() {
        return None;
    }
    let FunctionArguments::List(ref l) = f.args else {
        return None;
    };
    if l.args.len() != 1 {
        return None;
    }
    let d = matches!(l.duplicate_treatment, Some(DuplicateTreatment::Distinct));
    match (
        object_name_last(&f.name).to_ascii_uppercase().as_str(),
        &l.args[0],
    ) {
        (
            "COUNT",
            FunctionArg::Unnamed(FunctionArgExpr::Wildcard | FunctionArgExpr::QualifiedWildcard(_)),
        ) if !d => Some(PartialAggOp::CountStar),
        ("COUNT", FunctionArg::Unnamed(FunctionArgExpr::Expr(e))) => {
            Some(PartialAggOp::CountExpr {
                expr_sql: e.to_string(),
                distinct: d,
            })
        }
        ("SUM", FunctionArg::Unnamed(FunctionArgExpr::Expr(e))) => Some(PartialAggOp::Sum {
            expr_sql: e.to_string(),
            distinct: d,
        }),
        ("AVG", FunctionArg::Unnamed(FunctionArgExpr::Expr(e))) => Some(PartialAggOp::Avg {
            expr_sql: e.to_string(),
            distinct: d,
        }),
        ("MIN", FunctionArg::Unnamed(FunctionArgExpr::Expr(e))) if !d => Some(PartialAggOp::Min {
            expr_sql: e.to_string(),
        }),
        ("MAX", FunctionArg::Unnamed(FunctionArgExpr::Expr(e))) if !d => Some(PartialAggOp::Max {
            expr_sql: e.to_string(),
        }),
        _ => None,
    }
}

fn collect_having_aggs(e: &Expr, items: &mut Vec<PartialAggItem>) {
    match e {
        Expr::Function(f) => {
            if let Some(op) = parse_agg_op(f)
                && !items.iter().any(|i| i.op == op)
            {
                items.push(PartialAggItem {
                    out_name: format!("__agg_{}", items.len()),
                    op,
                });
            }
        }
        Expr::BinaryOp { left, right, .. } => {
            collect_having_aggs(left, items);
            collect_having_aggs(right, items);
        }
        Expr::UnaryOp { expr, .. }
        | Expr::Nested(expr)
        | Expr::IsNull(expr)
        | Expr::IsNotNull(expr) => collect_having_aggs(expr, items),
        Expr::Between {
            expr, low, high, ..
        } => {
            collect_having_aggs(expr, items);
            collect_having_aggs(low, items);
            collect_having_aggs(high, items);
        }
        _ => {}
    }
}

fn build_partial_agg_plan(
    db: &str,
    table: &str,
    q: &Query,
    sel: &Select,
) -> DbResult<Option<PartialAggPlan>> {
    let GroupByExpr::Expressions(ref ges, _) = sel.group_by else {
        return Ok(None);
    };
    let (gb_sql, gb_names): (Vec<_>, Vec<_>) = (
        ges.iter().map(ToString::to_string).collect(),
        ges.iter().map(expr_col_name).collect(),
    );
    let (mut items, mut proj) = (Vec::new(), Vec::new());
    for it in &sel.projection {
        let (e, out) = match it {
            SelectItem::UnnamedExpr(e) => (e, e.to_string()),
            SelectItem::ExprWithAlias { expr, alias } => (expr, ident_name(alias)),
            _ => return Ok(None),
        };
        if let Expr::Function(f) = e {
            let Some(op) = parse_agg_op(f) else {
                return Ok(None);
            };
            proj.push((false, items.len(), out.clone()));
            items.push(PartialAggItem { out_name: out, op });
        } else {
            let (es, en) = (e.to_string(), expr_col_name(e));
            let Some(gi) = gb_sql
                .iter()
                .zip(&gb_names)
                .position(|(gs, gn)| gs.eq_ignore_ascii_case(&es) || gn.eq_ignore_ascii_case(&en))
            else {
                return Ok(None);
            };
            proj.push((true, gi, out));
        }
    }
    if let Some(ref h) = sel.having {
        collect_having_aggs(h, &mut items);
    }
    let (limit, offset) = extract_limit_offset(q)?;
    let order_by = extract_order_by_names(q)
        .into_iter()
        .filter_map(|(n, d)| {
            proj.iter()
                .position(|(_, _, pn)| pn.eq_ignore_ascii_case(&n))
                .map(|p| (p, d))
        })
        .collect();
    Ok(Some(PartialAggPlan {
        database: db.into(),
        table: table.into(),
        where_sql: sel.selection.as_ref().map(ToString::to_string),
        group_by_sql: gb_sql,
        group_out_names: gb_names,
        projection_order: proj,
        agg_items: items,
        having_sql: sel.having.as_ref().map(ToString::to_string),
        order_by,
        limit,
        offset,
    }))
}

fn route_insert_values(
    schema: &TableSchema,
    spec: &PartitionSpec,
    ins: &sqlparser::ast::Insert,
) -> DbResult<BTreeMap<u32, Vec<Row>>> {
    let Some(SetExpr::Values(vals)) = ins.source.as_ref().map(|s| s.body.as_ref()) else {
        return Err(DbError::Unsupported("INSERT without VALUES".into()));
    };
    let cmap: Vec<usize> = if ins.columns.is_empty() {
        schema
            .visible_columns()
            .into_iter()
            .map(|(i, _)| i)
            .collect()
    } else {
        ins.columns
            .iter()
            .map(|c| {
                let n = object_name_last(c);
                schema.column_index(&n).ok_or(DbError::ColumnNotFound(n))
            })
            .collect::<DbResult<_>>()?
    };
    let mut grouped: BTreeMap<u32, Vec<Row>> = BTreeMap::new();
    for vrow in &vals.rows {
        if vrow.len() != cmap.len() {
            return Err(DbError::SemanticError(
                "INSERT column/value count mismatch".into(),
            ));
        }
        let mut row = vec![Datum::Null; schema.columns.len()];
        for (ci, col) in schema.columns.iter().enumerate() {
            if let Some(ref d) = col.default_expr_sql
                && let Ok(de) = parse_single_expr(d)
                && let Ok(dv) = eval_const(&de)
            {
                row[ci] = cast_column(&dv, col)?;
            }
        }
        for (e, &ci) in vrow.iter().zip(&cmap) {
            if schema.columns[ci].generated.is_some() {
                if !matches!(e, Expr::Identifier(id) if id.value.eq_ignore_ascii_case("default")) {
                    return Err(DbError::SemanticError(format!(
                        "The value specified for generated column '{}' in table '{}' is not allowed",
                        schema.columns[ci].name, schema.name
                    )));
                }
                continue;
            }
            row[ci] = cast_column(&eval_const(e)?, &schema.columns[ci])?;
        }
        crate::row_io::populate_generated_columns(schema, &mut row)?;
        grouped
            .entry(spec.route_row(schema, &row)?)
            .or_default()
            .push(row);
    }
    Ok(grouped)
}

fn col_match_rel(e: &Expr, rel: &str) -> Option<String> {
    match strip_nested(e) {
        Expr::Identifier(id) => Some(ident_name(id)),
        Expr::CompoundIdentifier(is)
            if is.len() == 2
                && (rel.is_empty() || ident_name(&is[0]).eq_ignore_ascii_case(rel)) =>
        {
            Some(ident_name(&is[1]))
        }
        _ => None,
    }
}

pub(crate) fn extract_eq_conjuncts(
    schema: &TableSchema,
    rel: &str,
    we: &Expr,
) -> HashMap<usize, Datum> {
    let (mut conjs, mut eq) = (Vec::new(), HashMap::new());
    collect_and_conjuncts(we, &mut conjs);
    for cur in conjs {
        if let Expr::BinaryOp {
            left,
            op: BinaryOperator::Eq,
            right,
        } = strip_nested(cur)
            && let Some((cn, ve)) = col_match_rel(left, rel)
                .map(|c| (c, right.as_ref()))
                .or_else(|| col_match_rel(right, rel).map(|c| (c, left.as_ref())))
            && let Some(ci) = schema.column_index(&cn)
            && let Ok(raw) = eval_const(ve)
            && !raw.is_null()
            && let Ok(cv) = cast_column(&raw, &schema.columns[ci])
        {
            eq.insert(ci, cv);
        }
    }
    eq
}

fn extract_exact_pk(
    schema: &TableSchema,
    spec: &PartitionSpec,
    rel: &str,
    we: Option<&Expr>,
) -> DbResult<Option<(PartitionPlacement, Bytes)>> {
    let Some(we) = we else { return Ok(None) };
    let (eq, pk) = (
        extract_eq_conjuncts(schema, rel, we),
        schema.pk_col_indices(),
    );
    if pk.is_empty() || !pk.iter().all(|c| eq.contains_key(c)) {
        return Ok(None);
    }
    let Some(pvs) = spec
        .partition_columns()
        .into_iter()
        .map(|pc| eq.get(&schema.column_index(pc)?).cloned())
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(None);
    };
    let Some(pl) = spec.placement_for(spec.route_values(&pvs)?).cloned() else {
        return Ok(None);
    };
    Ok(Some((
        pl,
        encode_mvcc_row_logical_key(&encode_pk_suffix(
            &pk.iter().map(|c| eq[c].clone()).collect::<Vec<_>>(),
        )),
    )))
}

fn tighten(cur: &mut Bound<Datum>, cand: Bound<Datum>, lo: bool) {
    let take = match (&*cur, &cand) {
        (Bound::Unbounded, _) => true,
        (_, Bound::Unbounded) => false,
        (Bound::Included(a), Bound::Excluded(b)) => {
            if lo {
                b >= a
            } else {
                b <= a
            }
        }
        (Bound::Included(a) | Bound::Excluded(a), Bound::Included(b) | Bound::Excluded(b)) => {
            if lo { b > a } else { b < a }
        }
    };
    if take {
        *cur = cand;
    }
}

fn prune_targets(
    schema: &TableSchema,
    spec: &PartitionSpec,
    rel: &str,
    we: Option<&Expr>,
) -> DbResult<Vec<PartitionPlacement>> {
    let all: Vec<_> = spec.all_active_placements().into_iter().cloned().collect();
    let Some(we) = we else { return Ok(all) };
    let pcols = spec.partition_columns();
    if pcols.len() != 1 {
        let eq = extract_eq_conjuncts(schema, rel, we);
        if let Some(vs) = pcols
            .into_iter()
            .map(|pc| eq.get(&schema.column_index(pc)?).cloned())
            .collect::<Option<Vec<_>>>()
            && let Ok(pid) = spec.route_values(&vs)
            && let Some(pl) = spec.placement_for(pid)
        {
            return Ok(vec![pl.clone()]);
        }
        return Ok(all);
    }
    let Some(pci) = schema.column_index(pcols[0]) else {
        return Ok(all);
    };
    let is_p = |e: &Expr| col_match_rel(e, rel).is_some_and(|n| n.eq_ignore_ascii_case(pcols[0]));
    let cast = |e: &Expr| {
        eval_const(e)
            .ok()
            .filter(|v| !v.is_null())
            .and_then(|v| cast_column(&v, &schema.columns[pci]).ok())
    };
    let (mut conjs, mut lo, mut hi, mut in_s) = (
        Vec::new(),
        Bound::Unbounded,
        Bound::Unbounded,
        None::<BTreeSet<u32>>,
    );
    collect_and_conjuncts(we, &mut conjs);
    for cur in conjs {
        match strip_nested(cur) {
            Expr::BinaryOp { left, op, right } => {
                let Some((is_l, ve)) = (if is_p(left) {
                    Some((true, right.as_ref()))
                } else if is_p(right) {
                    Some((false, left.as_ref()))
                } else {
                    None
                }) else {
                    continue;
                };
                let Some(cv) = cast(ve) else { continue };
                let eff = if is_l {
                    op.clone()
                } else {
                    match op {
                        BinaryOperator::Lt => BinaryOperator::Gt,
                        BinaryOperator::LtEq => BinaryOperator::GtEq,
                        BinaryOperator::Gt => BinaryOperator::Lt,
                        BinaryOperator::GtEq => BinaryOperator::LtEq,
                        o => o.clone(),
                    }
                };
                match eff {
                    BinaryOperator::Eq => {
                        tighten(&mut lo, Bound::Included(cv.clone()), true);
                        tighten(&mut hi, Bound::Included(cv), false);
                    }
                    BinaryOperator::Gt => tighten(&mut lo, Bound::Excluded(cv), true),
                    BinaryOperator::GtEq => tighten(&mut lo, Bound::Included(cv), true),
                    BinaryOperator::Lt => tighten(&mut hi, Bound::Excluded(cv), false),
                    BinaryOperator::LtEq => tighten(&mut hi, Bound::Included(cv), false),
                    _ => {}
                }
            }
            Expr::Between {
                expr,
                negated: false,
                low,
                high,
            } if is_p(expr) => {
                if let (Some(l), Some(h)) = (cast(low), cast(high)) {
                    tighten(&mut lo, Bound::Included(l), true);
                    tighten(&mut hi, Bound::Included(h), false);
                }
            }
            Expr::In {
                expr,
                negated: false,
                target: InTarget::List(list),
                ..
            } if is_p(expr) => {
                if let Some(ts) = list
                    .iter()
                    .map(|it| cast(it).map(|v| vec![v]))
                    .collect::<Option<Vec<_>>>()
                    && let Ok(ps) = spec.prune_in_set(&ts)
                {
                    let s: BTreeSet<u32> = ps.into_iter().collect();
                    in_s = Some(match in_s {
                        Some(p) => p.intersection(&s).copied().collect(),
                        None => s,
                    });
                }
            }
            _ => {}
        }
    }
    let rp = spec.prune_range(lo.as_ref(), hi.as_ref());
    Ok(rp
        .into_iter()
        .filter(|p| in_s.as_ref().is_none_or(|s| s.contains(p)))
        .filter_map(|p| spec.placement_for(p).cloned())
        .collect())
}

pub fn eval_range_bound_sql(expr_sql: &str, col: &simpledb_catalog::ColumnDef) -> DbResult<Datum> {
    let e = parse_single_expr(expr_sql)?;
    cast_column(&eval_const(&e)?, col)
}
