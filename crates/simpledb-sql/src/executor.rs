use std::cmp::Ordering;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::future::Future;
use std::ops::ControlFlow;
use std::pin::Pin;
use std::sync::{Arc, RwLock};

use bytes::{Bytes, BytesMut};
use rust_decimal::Decimal;
use simpledb_catalog::{
    CatalogManager, CheckConstraintDef, ColumnDef, ForeignKeyDef, GeneratedColumnDef, IndexDef,
    IndexKind, IndexState, InvertedIndexOptions, ReferentialAction, TableSchema, TenantRegistry,
    TriggerEvent, TriggerSchema, TriggerTiming, ViewSchema,
};
use simpledb_common::codec::{
    decode_datum_memcomparable, decode_row_cells_bytes, encode_blob_key, encode_canonical_json_val,
    encode_datum_memcomparable, encode_index_prefix, encode_inverted_index_prefix,
    encode_inverted_path_prefix, encode_inverted_val_prefix, encode_pk_suffix, encode_row_cells,
    encode_row_key_from_pk_bytes, encode_table_all_data_prefix, encode_table_row_prefix,
    extract_pk_from_inverted_key, prefix_end,
};
use simpledb_common::json_schema::CompiledSchema;
use simpledb_common::jsonb::{JsonPath, Jsonb};
use simpledb_common::{Collation, ColumnMeta, DataType, Datum, DbError, DbResult, IndexId, Lsn, PathId, Row, TenantContext, TenantId};
use simpledb_storage::{StorageEngine, TenantScopedStorage};
use simpledb_txn::{LockManager, LockMode, Transaction};
use sqlparser::ast::{
    AlterTableOperation, AssignmentTarget, BinaryOperator, ColumnOption, CreateIndex, CreateTable,
    CreateTrigger, CreateView, Delete, Expr, FromTable, FunctionArg, FunctionArgExpr,
    FunctionArguments, GroupByExpr, Ident, InTarget, Insert, Join, JoinConstraint, JoinOperator,
    LimitClause, LockType, ObjectType, OnInsert, OrderBy, OrderByExpr, OrderByKind, OrderBySort,
    Query, Select, SelectItem, SelectItemQualifiedWildcardKind, SetExpr, SetOperator,
    SetQuantifier, ShowCreateObject, Statement, TableConstraint, TableFactor, TableObject,
    TableWithJoins, TriggerEvent as AstTriggerEvent, TriggerPeriod, Value, visit_expressions,
    visit_expressions_mut,
};

use crate::constraints::{check_table_constraints, enforce_parent_foreign_keys, validate_child_foreign_keys};
use crate::expr::{
    ColumnBinding, RowScope, bind_params_in_expr, cmp_datum_collation, combine_collation_info,
    datum_to_ast_expr, datum_to_jsonb, datum_to_jsonb_value, eval_arithmetic, eval_binary_datum,
    eval_expr, eval_predicate, expr_collation, expr_collation_info, fn_arg_exprs,
    get_compiled_json_path, get_compiled_json_schema, get_compiled_json_schema_str, ident_name,
    normalize_datum_for_collation, object_name_last, sql_type_to_data_type,
    validate_datum_against_schema,
};
use crate::parser::parse_mysql_sql;
use crate::planner::{AccessPath, InvertedPred, RangeBound, choose_access_path, collect_referenced_col_ids, path_covered, to_inverted_val};
use crate::row_io::{
    apply_row_update, backfill_index, build_index_def, decode_row_from_cells, decode_row_with_mask,
    decode_row_with_pruning, delete_row_and_indexes, encode_table_pk_suffix,
    find_unique_conflict_pk, parse_single_expr, populate_generated_columns, table_scope,
    write_row_and_indexes, write_row_and_indexes_with_epk,
};
use crate::triggers::fire_triggers;
use crate::window::{evaluate_windows, projection_has_window};

type CteMap = HashMap<String, (Vec<ColumnMeta>, Vec<Collation>, Vec<Row>)>;
const MAX_RECURSIVE_CTE_ITERS: usize = 1000;
const MAX_VIEW_DEPTH: usize = 16;

#[derive(Debug, Clone)]
pub struct ExecutionOutput {
    pub columns: Vec<ColumnMeta>, pub rows: Vec<Row>, pub rows_affected: u64,
    pub last_insert_id: Option<u64>, pub lsn: Lsn, pub new_database: Option<String>,
}
impl ExecutionOutput {
    pub fn empty_ok(lsn: Lsn) -> Self { Self { columns: Vec::new(), rows: Vec::new(), rows_affected: 0, last_insert_id: None, lsn, new_database: None } }
    pub fn affected(rows_affected: u64, last_insert_id: Option<u64>, lsn: Lsn) -> Self { Self { columns: Vec::new(), rows: Vec::new(), rows_affected, last_insert_id, lsn, new_database: None } }
}

struct QueryOut { out: ExecutionOutput, collations: Vec<Collation> }

#[derive(Clone, Copy)]
pub struct ExecCtx<'a> {
    pub engine: &'a Arc<dyn StorageEngine>, pub scoped: &'a TenantScopedStorage, pub lock_mgr: &'a LockManager,
    pub catalog: &'a CatalogManager, pub tenants: &'a TenantRegistry, pub tenant: &'a TenantContext,
    pub database: &'a str, pub snapshot_lsn: Lsn, pub is_as_of: bool, pub blob_inline_threshold: usize,
    pub inverted_index_hint: bool, pub view_depth: usize, pub trigger_depth: usize,
}
impl ExecCtx<'_> {
    #[inline] pub(crate) fn catalog_as_of(&self) -> Option<Lsn> { self.is_as_of.then_some(self.snapshot_lsn) }
}

#[derive(Debug, Clone)] pub(crate) enum FastVal { Param(usize), Const(Datum) }
impl FastVal {
    #[inline] fn resolve(&self, params: &[Datum]) -> DbResult<Datum> {
        match self {
            Self::Param(i) => params.get(*i).cloned().ok_or_else(|| DbError::SemanticError(format!("missing query parameter at placeholder index {i}"))),
            Self::Const(d) => Ok(d.clone()),
        }
    }
}
#[derive(Debug, Clone)]
pub(crate) enum FastProjItem { Col { col: String, alias: String }, JsonArrow { col: String, path: Arc<JsonPath>, unquote: bool, alias: String } }
#[derive(Debug, Clone)] pub(crate) enum FastProj { Star, Items(Vec<FastProjItem>) }
#[derive(Debug, Clone)] pub(crate) enum FastAssignOp { Set(FastVal), AddSub { op: BinaryOperator, rhs: FastVal }, JsonSet { path: Arc<JsonPath>, rhs: FastVal } }

#[derive(Clone)] enum ResolvedProjOp { Col(usize), JsonArrow { ci: usize, path: Arc<JsonPath>, unquote: bool } }
pub(crate) struct CachedFastSelect { tid: TenantId, db: String, epoch: u64, schema: Arc<TableSchema>, pk_ci: usize, mask: Option<Vec<bool>>, ops: Vec<ResolvedProjOp>, columns: Vec<ColumnMeta> }
pub(crate) struct CachedFastInv { tid: TenantId, db: String, epoch: u64, schema: Arc<TableSchema>, idx_id: IndexId, pid: PathId, mask: Option<Vec<bool>>, ops: Vec<ResolvedProjOp>, covering: Option<Vec<bool>>, columns: Vec<ColumnMeta> }
pub(crate) struct CachedFastUpdate { tid: TenantId, db: String, epoch: u64, schema: Arc<TableSchema>, pk_ci: usize, col_idxs: Vec<usize> }

#[allow(clippy::enum_variant_names)]
pub(crate) enum FastPlan {
    PkPointSelect { table: String, pk_col: String, pk_val: FastVal, proj: FastProj, lock_mode: Option<LockMode>, cache: RwLock<Option<Arc<CachedFastSelect>>> },
    InvertedIndexEqLimit { table: String, jcol: String, norm_path: String, path_depth: usize, val: FastVal, limit: Option<usize>, proj: FastProj, cache: RwLock<Option<Arc<CachedFastInv>>> },
    JsonSchemaValid { schema_val: FastVal, doc_val: FastVal, compiled_const: Option<Arc<CompiledSchema>>, columns: Vec<ColumnMeta> },
    PkPointUpdate { table: String, pk_col: String, pk_val: FastVal, assigns: Vec<(String, FastAssignOp)>, cache: RwLock<Option<Arc<CachedFastUpdate>>> },
    PkPointDelete { table: String, pk_col: String, pk_val: FastVal },
}

fn has_explicit_collate(e: &Expr) -> bool {
    visit_expressions(e, |sub| if matches!(sub, Expr::Collate { .. }) { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }).is_break()
}
fn parse_fast_val(e: &Expr, cursor: &mut usize) -> Option<FastVal> {
    if has_explicit_collate(e) { return None; }
    if let Expr::Value(vw) = e && matches!(vw.value, Value::Placeholder(_)) { let i = *cursor; *cursor += 1; return Some(FastVal::Param(i)); }
    eval_expr(e, &[], &RowScope::default()).ok().map(FastVal::Const)
}
fn simple_col_name(e: &Expr) -> Option<String> {
    match e { Expr::Identifier(id) => Some(id.value.clone()), Expr::CompoundIdentifier(ids) => ids.last().map(|id| id.value.clone()), Expr::Nested(i) => simple_col_name(i), _ => None }
}
fn extract_pk_eq(e: &Expr, cursor: &mut usize) -> Option<(String, FastVal)> {
    let Expr::BinaryOp { left, op: BinaryOperator::Eq, right } = e else { return None; };
    if has_explicit_collate(left) || has_explicit_collate(right) { return None; }
    if let Some(c) = simple_col_name(left) && let Some(v) = parse_fast_val(right, cursor) { Some((c, v)) }
    else if let Some(c) = simple_col_name(right) && let Some(v) = parse_fast_val(left, cursor) { Some((c, v)) }
    else { None }
}
fn extract_jarrow_eq(e: &Expr, cursor: &mut usize) -> Option<(String, String, usize, FastVal)> {
    let Expr::BinaryOp { left, op: BinaryOperator::Eq, right } = e else { return None; };
    if has_explicit_collate(left) || has_explicit_collate(right) { return None; }
    let match_lhs = |expr: &Expr| -> Option<(String, String, usize)> {
        let Expr::BinaryOp { left: l, op: BinaryOperator::LongArrow, right: r } = expr else { return None; };
        let col = simple_col_name(l)?;
        let Datum::String(p) = eval_expr(r, &[], &RowScope::default()).ok()? else { return None; };
        let jp = get_compiled_json_path(&p).ok()?;
        (!jp.has_wildcard).then(|| (col, jp.normalized_inverted_path(), jp.segments.len()))
    };
    if let Some((c, np, d)) = match_lhs(left) && let Some(v) = parse_fast_val(right, cursor) { Some((c, np, d, v)) }
    else if let Some((c, np, d)) = match_lhs(right) && let Some(v) = parse_fast_val(left, cursor) { Some((c, np, d, v)) }
    else { None }
}
fn parse_fast_proj_item(expr: &Expr, alias: Option<String>) -> Option<FastProjItem> {
    if let Some(c) = simple_col_name(expr) { return Some(FastProjItem::Col { alias: alias.unwrap_or_else(|| c.clone()), col: c }); }
    if let Expr::BinaryOp { left, op: op @ (BinaryOperator::Arrow | BinaryOperator::LongArrow), right } = expr
        && let Some(c) = simple_col_name(left) && let Ok(Datum::String(p)) = eval_expr(right, &[], &RowScope::default())
        && let Ok(jp) = get_compiled_json_path(&p) && !jp.has_wildcard
    {
        return Some(FastProjItem::JsonArrow { col: c, path: jp, unquote: matches!(op, BinaryOperator::LongArrow), alias: alias.unwrap_or_else(|| expr.to_string()) });
    }
    None
}

type CompiledProjOps = (Vec<ResolvedProjOp>, Vec<ColumnMeta>, Option<Vec<bool>>);
fn compile_fast_proj_ops(schema: &TableSchema, proj: &FastProj, pk_ci: Option<usize>) -> DbResult<Option<CompiledProjOps>> {
    Ok(match proj {
        FastProj::Star => {
            let vis = schema.visible_columns();
            Some((vis.iter().map(|(i, _)| ResolvedProjOp::Col(*i)).collect(), vis.iter().map(|(_, c)| ColumnMeta { name: c.name.clone(), data_type: c.data_type.to_string() }).collect(), None))
        }
        FastProj::Items(items) => {
            let (mut ops, mut cols, mut mask) = (Vec::with_capacity(items.len()), Vec::with_capacity(items.len()), vec![false; schema.columns.len()]);
            if let Some(pi) = pk_ci { mask[pi] = true; }
            for it in items {
                match it {
                    FastProjItem::Col { col, alias } => {
                        let ci = schema.column_index(col).ok_or_else(|| DbError::ColumnNotFound(col.clone()))?;
                        if schema.columns[ci].generated.as_ref().is_some_and(|g| !g.stored) { return Ok(None); }
                        mask[ci] = true; ops.push(ResolvedProjOp::Col(ci));
                        cols.push(ColumnMeta { name: alias.clone(), data_type: schema.columns[ci].data_type.to_string() });
                    }
                    FastProjItem::JsonArrow { col, path, unquote, alias } => {
                        let ci = schema.column_index(col).ok_or_else(|| DbError::ColumnNotFound(col.clone()))?;
                        if schema.columns[ci].generated.as_ref().is_some_and(|g| !g.stored) { return Ok(None); }
                        mask[ci] = true; ops.push(ResolvedProjOp::JsonArrow { ci, path: path.clone(), unquote: *unquote });
                        cols.push(ColumnMeta { name: alias.clone(), data_type: if *unquote { "VARCHAR" } else { "JSON" }.into() });
                    }
                }
            }
            Some((ops, cols, Some(mask)))
        }
    })
}

/// P0-8 / INV-NEW-07: Never destructively `mem::replace` slots — clone so repeated projections (`SELECT a, a` / `SELECT payload, payload->>'$.x'`) stay intact!
fn project_fast_row(r: &[Datum], ops: &[ResolvedProjOp]) -> DbResult<Row> {
    let mut out = Vec::with_capacity(ops.len());
    for op in ops {
        match op {
            ResolvedProjOp::Col(ci) => out.push(r[*ci].clone()),
            ResolvedProjOp::JsonArrow { ci, path, unquote } => {
                let val = match &r[*ci] {
                    Datum::Null => Datum::Null,
                    Datum::Jsonb(jb) => match jb.as_ref().get_by_simple_path(path) {
                        Some(n) => if *unquote { Datum::String(n.unquote()) } else { Datum::Jsonb(n.to_owned_jsonb()) },
                        None => Datum::Null,
                    },
                    other => match datum_to_jsonb(other)?.as_ref().get_by_simple_path(path) {
                        Some(n) => if *unquote { Datum::String(n.unquote()) } else { Datum::Jsonb(n.to_owned_jsonb()) },
                        None => Datum::Null,
                    },
                };
                out.push(val);
            }
        }
    }
    Ok(out)
}

#[inline]
fn exact_cast_pk(raw: &Datum, dt: &DataType) -> Option<Datum> {
    if raw.is_null() { return None; }
    raw.cast_to(dt).ok().filter(|c| c.cmp_sql(raw) == Ordering::Equal)
}

impl FastPlan {
    #[inline]
    pub fn is_instant_readonly(&self) -> bool {
        matches!(self, Self::PkPointSelect { lock_mode: None, .. } | Self::InvertedIndexEqLimit { .. } | Self::JsonSchemaValid { .. })
    }

    pub fn try_compile(stmt: &Statement) -> Option<Self> {
        let mut cur = 0usize;
        match stmt {
            Statement::Query(q) => {
                if q.with.is_some() || q.order_by.is_some() { return None; }
                let SetExpr::Select(sel) = &*q.body else { return None; };
                if sel.distinct.is_some() || sel.having.is_some() || matches!(&sel.group_by, GroupByExpr::Expressions(v, _) if !v.is_empty()) { return None; }
                // 10x–30x FastPlan::JsonSchemaValid: `SELECT JSON_SCHEMA_VALID(?, ?)` (no FROM)
                if sel.from.is_empty() && q.limit_clause.is_none() && sel.selection.is_none() && sel.projection.len() == 1 {
                    let (expr, alias) = match &sel.projection[0] {
                        SelectItem::UnnamedExpr(e) => (e, e.to_string()),
                        SelectItem::ExprWithAlias { expr, alias } => (expr, ident_name(alias)),
                        _ => return None,
                    };
                    if let Expr::Function(f) = expr && f.over.is_none() && object_name_last(&f.name).eq_ignore_ascii_case("JSON_SCHEMA_VALID") {
                        let args = fn_arg_exprs(&f.args);
                        if args.len() == 2 {
                            let schema_val = parse_fast_val(args[0], &mut cur)?;
                            let doc_val = parse_fast_val(args[1], &mut cur)?;
                            let compiled_const = match &schema_val { FastVal::Const(Datum::String(s)) => get_compiled_json_schema_str(s).ok(), _ => None };
                            return Some(Self::JsonSchemaValid { schema_val, doc_val, compiled_const, columns: vec![ColumnMeta { name: alias, data_type: "ANY".into() }] });
                        }
                    }
                    return None;
                }
                if projection_has_window(&sel.projection) || sel.projection.iter().any(select_item_has_subquery) || sel.from.len() != 1 || !sel.from[0].joins.is_empty() { return None; }
                let (table, _) = extract_table_name_and_alias(&sel.from[0].relation).ok()?;
                let proj = if sel.projection.len() == 1 && matches!(sel.projection[0], SelectItem::Wildcard(_)) { FastProj::Star } else {
                    FastProj::Items(sel.projection.iter().map(|it| match it {
                        SelectItem::UnnamedExpr(e) => parse_fast_proj_item(e, None),
                        SelectItem::ExprWithAlias { expr, alias } => parse_fast_proj_item(expr, Some(ident_name(alias))),
                        _ => None,
                    }).collect::<Option<Vec<_>>>()?)
                };
                let sel_expr = sel.selection.as_ref()?;
                if q.limit_clause.is_none() && let Some((pk_col, pk_val)) = extract_pk_eq(sel_expr, &mut cur) {
                    let lock_mode = q.locks.first().map(|l| match l.lock_type { LockType::Update => LockMode::Exclusive, LockType::Share => LockMode::Shared });
                    return Some(Self::PkPointSelect { table, pk_col, pk_val, proj, lock_mode, cache: RwLock::new(None) });
                }
                if q.locks.is_empty() {
                    let (offset, limit) = parse_limit_offset(q).ok()?;
                    if offset == 0 && let Some((jcol, norm_path, path_depth, val)) = extract_jarrow_eq(sel_expr, &mut cur) {
                        return Some(Self::InvertedIndexEqLimit { table, jcol, norm_path, path_depth, val, limit, proj, cache: RwLock::new(None) });
                    }
                }
                None
            }
            Statement::Update(upd) => {
                if !upd.table.joins.is_empty() || upd.limit.is_some() { return None; }
                let (table, _) = extract_table_name_and_alias(&upd.table.relation).ok()?;
                let mut assigns = Vec::with_capacity(upd.assignments.len());
                for a in &upd.assignments {
                    let col = assignment_col_name(&a.target).ok()?;
                    let op = if let Some(v) = parse_fast_val(&a.value, &mut cur) { FastAssignOp::Set(v) }
                    else if let Expr::BinaryOp { left, op: bop @ (BinaryOperator::Plus | BinaryOperator::Minus), right } = &a.value
                        && simple_col_name(left).is_some_and(|c| c.eq_ignore_ascii_case(&col)) && let Some(rhs) = parse_fast_val(right, &mut cur)
                    { FastAssignOp::AddSub { op: bop.clone(), rhs } }
                    else if let Expr::Function(f) = &a.value && object_name_last(&f.name).eq_ignore_ascii_case("JSON_SET") {
                        let args = fn_arg_exprs(&f.args);
                        if args.len() != 3 || !simple_col_name(args[0]).is_some_and(|c| c.eq_ignore_ascii_case(&col)) { return None; }
                        let Datum::String(p) = eval_expr(args[1], &[], &RowScope::default()).ok()? else { return None; };
                        FastAssignOp::JsonSet { path: get_compiled_json_path(&p).ok()?, rhs: parse_fast_val(args[2], &mut cur)? }
                    } else { return None; };
                    assigns.push((col, op));
                }
                let (pk_col, pk_val) = extract_pk_eq(upd.selection.as_ref()?, &mut cur)?;
                Some(Self::PkPointUpdate { table, pk_col, pk_val, assigns, cache: RwLock::new(None) })
            }
            Statement::Delete(del) => {
                if del.limit.is_some() { return None; }
                let tables = match &del.from { FromTable::WithFromKeyword(t) | FromTable::WithoutKeyword(t) => t };
                if tables.len() != 1 || !tables[0].joins.is_empty() { return None; }
                let (table, _) = extract_table_name_and_alias(&tables[0].relation).ok()?;
                let (pk_col, pk_val) = extract_pk_eq(del.selection.as_ref()?, &mut cur)?;
                Some(Self::PkPointDelete { table, pk_col, pk_val })
            }
            _ => None,
        }
    }
}

pub(crate) async fn try_execute_fast_plan(ctx: &ExecCtx<'_>, mut tx: Option<&mut Transaction>, plan: &FastPlan, params: &[Datum]) -> DbResult<Option<ExecutionOutput>> {
    // P1-15 / INV-NEW-04: Never use current-epoch schema cache for `as_of_lsn` historical reads!
    let can_cache = !ctx.is_as_of && tx.as_deref().is_none_or(|t| t.write_buffer.is_empty() && t.read_ts >= ctx.engine.catalog_meta_lsn());
    let ep = ctx.engine.catalog_meta_epoch();
    match plan {
        FastPlan::JsonSchemaValid { schema_val, doc_val, compiled_const, columns } => {
            let doc = doc_val.resolve(params)?;
            let schema_d = if compiled_const.is_some() { None } else { Some(schema_val.resolve(params)?) };
            let res_datum = if doc.is_null() || schema_d.as_ref().is_some_and(Datum::is_null) {
                Datum::Null
            } else {
                let compiled = match compiled_const { Some(c) => c.clone(), None => get_compiled_json_schema(schema_d.as_ref().unwrap())? };
                Datum::Bool(validate_datum_against_schema(&compiled, &doc)?.is_ok())
            };
            Ok(Some(ExecutionOutput { columns: columns.clone(), rows: vec![vec![res_datum]], rows_affected: 0, last_insert_id: None, lsn: ctx.snapshot_lsn, new_database: None }))
        }
        FastPlan::PkPointSelect { table, pk_col, pk_val, proj, lock_mode, cache } => {
            let resolved = if can_cache && let Some(c) = cache.read().unwrap().as_ref().filter(|c| c.tid == ctx.tenant.tenant_id && c.epoch == ep && c.db == ctx.database) {
                c.clone()
            } else {
                let Some(schema) = ctx.catalog.get_table_arc_at(ctx.tenant.tenant_id, ctx.database, table, tx.as_deref(), ctx.catalog_as_of()).await? else { return Ok(None); };
                if !schema.is_fast_read_eligible() || schema.has_implicit_rowid || schema.primary_key.len() != 1 || !schema.primary_key[0].eq_ignore_ascii_case(pk_col) { return Ok(None); }
                let pk_ci = schema.column_index(pk_col).unwrap();
                let Some((ops, columns, mask)) = compile_fast_proj_ops(&schema, proj, Some(pk_ci))? else { return Ok(None); };
                let entry = Arc::new(CachedFastSelect { tid: ctx.tenant.tenant_id, db: ctx.database.into(), epoch: ep, schema, pk_ci, mask, ops, columns });
                if can_cache && ctx.engine.catalog_meta_epoch() == ep { *cache.write().unwrap() = Some(entry.clone()); }
                entry
            };
            let raw_pk = pk_val.resolve(params)?;
            // P2-20E: Non-castable PK literal returns 0 rows (matching slow path), never TypeError!
            let rows = if let Some(pk_datum) = exact_cast_pk(&raw_pk, &resolved.schema.columns[resolved.pk_ci].data_type) {
                let epk = encode_pk_suffix(std::slice::from_ref(&pk_datum));
                let rkey = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, resolved.schema.table_id, &epk);
                match read_row_key(ctx, tx.as_deref_mut(), rkey, *lock_mode).await? {
                    Some(raw) => {
                        let r = decode_opt_mask(ctx, tx.as_deref(), &resolved.schema, &epk, &raw, resolved.mask.as_deref(), lock_mode.is_some()).await?;
                        vec![project_fast_row(&r, &resolved.ops)?]
                    }
                    None => Vec::new(),
                }
            } else { Vec::new() };
            Ok(Some(ExecutionOutput { columns: resolved.columns.clone(), rows, rows_affected: 0, last_insert_id: None, lsn: ctx.snapshot_lsn, new_database: None }))
        }
        FastPlan::InvertedIndexEqLimit { table, jcol, norm_path, path_depth, val, limit, proj, cache } => {
            let raw_v = val.resolve(params)?;
            let Some(cv) = to_inverted_val(&raw_v, true) else { return Ok(None); };
            let resolved = if can_cache && let Some(c) = cache.read().unwrap().as_ref().filter(|c| c.tid == ctx.tenant.tenant_id && c.epoch == ep && c.db == ctx.database) {
                c.clone()
            } else {
                let Some(schema) = ctx.catalog.get_table_arc_at(ctx.tenant.tenant_id, ctx.database, table, tx.as_deref(), ctx.catalog_as_of()).await? else { return Ok(None); };
                if !schema.is_fast_read_eligible() { return Ok(None); }
                let Some(inv_idx) = schema.indexes.iter().find(|i| i.state == IndexState::Ready && matches!(&i.kind, IndexKind::Inverted(opts) if i.columns.first().is_some_and(|c| c.eq_ignore_ascii_case(jcol)) && path_covered(norm_path, *path_depth, opts))) else { return Ok(None); };
                let idx_id = inv_idx.index_id;
                let Some(pid) = ctx.catalog.lookup_path_id_at(ctx.tenant.tenant_id, schema.table_id, idx_id, norm_path, tx.as_deref(), ctx.catalog_as_of()).await? else {
                    let Some((_, cols, _)) = compile_fast_proj_ops(&schema, proj, None)? else { return Ok(None); };
                    return Ok(Some(ExecutionOutput { columns: cols, rows: Vec::new(), rows_affected: 0, last_insert_id: None, lsn: ctx.snapshot_lsn, new_database: None }));
                };
                let Some((ops, columns, mask)) = compile_fast_proj_ops(&schema, proj, None)? else { return Ok(None); };
                let covering = if !norm_path.contains("[*]") && !norm_path.contains(".*") && !schema.has_implicit_rowid && schema.primary_key.len() == 1
                    && let (Some(pk_ci), Some(jc_ci)) = (schema.column_index(&schema.primary_key[0]), schema.column_index(jcol))
                {
                    ops.iter().map(|op| match op {
                        ResolvedProjOp::Col(ci) if *ci == pk_ci => Some(true),
                        ResolvedProjOp::JsonArrow { ci, path, unquote: true } if *ci == jc_ci && !path.has_wildcard && path.normalized_inverted_path() == *norm_path => Some(false),
                        _ => None,
                    }).collect::<Option<Vec<bool>>>()
                } else { None };
                let entry = Arc::new(CachedFastInv { tid: ctx.tenant.tenant_id, db: ctx.database.into(), epoch: ep, schema, idx_id, pid, mask, ops, covering, columns });
                if can_cache && ctx.engine.catalog_meta_epoch() == ep { *cache.write().unwrap() = Some(entry.clone()); }
                entry
            };
            if *limit == Some(0) {
                return Ok(Some(ExecutionOutput { columns: resolved.columns.clone(), rows: Vec::new(), rows_affected: 0, last_insert_id: None, lsn: ctx.snapshot_lsn, new_database: None }));
            }
            let pfx = encode_inverted_val_prefix(ctx.tenant.tenant_id, resolved.schema.table_id, resolved.idx_id, resolved.pid, &cv);
            let end = prefix_end(&pfx).unwrap();
            let kvs = scan_range_limit(ctx, tx.as_deref(), &pfx, &end, *limit).await?;
            let mut rows = Vec::with_capacity(kvs.len());
            if let Some(cov) = &resolved.covering && matches!(cv, simpledb_common::jsonb::CanonicalJsonVal::String(_)) && matches!(raw_v, Datum::String(_)) {
                for (k, _) in kvs {
                    let Ok(epk) = extract_pk_from_inverted_key(&k) else { continue; };
                    let Ok((pk_val, _)) = simpledb_common::codec::decode_datum_memcomparable(epk) else { continue; };
                    rows.push(cov.iter().map(|&is_pk| if is_pk { pk_val.clone() } else { raw_v.clone() }).collect());
                }
            } else {
                for (k, _) in kvs {
                    let Ok(epk) = extract_pk_from_inverted_key(&k) else { continue; };
                    let rkey = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, resolved.schema.table_id, epk);
                    if let Some(raw) = read_row_key(ctx, tx.as_deref_mut(), rkey, None).await? {
                        let r = decode_opt_mask(ctx, tx.as_deref(), &resolved.schema, epk, &raw, resolved.mask.as_deref(), false).await?;
                        rows.push(project_fast_row(&r, &resolved.ops)?);
                    }
                }
            }
            Ok(Some(ExecutionOutput { columns: resolved.columns.clone(), rows, rows_affected: 0, last_insert_id: None, lsn: ctx.snapshot_lsn, new_database: None }))
        }
        FastPlan::PkPointUpdate { table, pk_col, pk_val, assigns, cache } => {
            let tx = tx.ok_or(DbError::ReadOnly)?;
            let resolved = if can_cache && let Some(c) = cache.read().unwrap().as_ref().filter(|c| c.tid == ctx.tenant.tenant_id && c.epoch == ep && c.db == ctx.database) {
                c.clone()
            } else {
                let schema = ctx.catalog.get_table_arc(ctx.tenant.tenant_id, ctx.database, table, Some(tx)).await?.ok_or_else(|| DbError::TableNotFound(table.clone()))?;
                if !schema.is_fast_write_eligible() || schema.has_implicit_rowid || schema.primary_key.len() != 1 || !schema.primary_key[0].eq_ignore_ascii_case(pk_col) { return Ok(None); }
                let pk_ci = schema.column_index(pk_col).unwrap();
                let mut col_idxs = Vec::with_capacity(assigns.len());
                for (cn, _) in assigns {
                    let ci = schema.column_index(cn).ok_or_else(|| DbError::ColumnNotFound(cn.clone()))?;
                    if ci == pk_ci { return Ok(None); }
                    col_idxs.push(ci);
                }
                let entry = Arc::new(CachedFastUpdate { tid: ctx.tenant.tenant_id, db: ctx.database.into(), epoch: ep, schema, pk_ci, col_idxs });
                if can_cache && ctx.engine.catalog_meta_epoch() == ep { *cache.write().unwrap() = Some(entry.clone()); }
                entry
            };
            let raw_pk = pk_val.resolve(params)?;
            let Some(pk_d) = exact_cast_pk(&raw_pk, &resolved.schema.columns[resolved.pk_ci].data_type) else { return Ok(Some(ExecutionOutput::affected(0, None, tx.read_ts))); };
            let epk = encode_pk_suffix(std::slice::from_ref(&pk_d));
            let Some(raw) = tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, resolved.schema.table_id, &epk), LockMode::Exclusive).await? else {
                return Ok(Some(ExecutionOutput::affected(0, None, tx.read_ts)));
            };
            let old_cells = decode_row_cells_bytes(&raw)?;
            let old_row = decode_row_from_cells(ctx, Some(tx), &resolved.schema, &epk, &old_cells, None, true).await?;
            let mut new_row = old_row.clone();
            for (&ci, (_, op)) in resolved.col_idxs.iter().zip(assigns) {
                let val = match op {
                    FastAssignOp::Set(v) => v.resolve(params)?,
                    FastAssignOp::AddSub { op, rhs } => { let rv = rhs.resolve(params)?; if old_row[ci].is_null() || rv.is_null() { Datum::Null } else { eval_arithmetic(&old_row[ci], op, &rv)? } }
                    FastAssignOp::JsonSet { path, rhs } => if old_row[ci].is_null() { Datum::Null } else { Datum::Jsonb(datum_to_jsonb(&old_row[ci])?.json_set(path, &datum_to_jsonb_value(&rhs.resolve(params)?))?) },
                };
                new_row[ci] = val.cast_to(&resolved.schema.columns[ci].data_type)?;
            }
            populate_generated_columns(&resolved.schema, &mut new_row)?;
            check_not_null(&resolved.schema, &new_row)?;
            let sp = tx.savepoint();
            match write_row_and_indexes_with_epk(ctx, tx, &resolved.schema, &new_row, Some((&old_row, &old_cells)), Some(&epk)).await {
                Ok(_) => Ok(Some(ExecutionOutput::affected(1, None, tx.read_ts))),
                Err(e) => { tx.rollback_to(sp); Err(e) }
            }
        }
        FastPlan::PkPointDelete { table, pk_col, pk_val } => {
            let tx = tx.ok_or(DbError::ReadOnly)?;
            let schema = ctx.catalog.get_table_arc(ctx.tenant.tenant_id, ctx.database, table, Some(tx)).await?.ok_or_else(|| DbError::TableNotFound(table.clone()))?;
            if !schema.is_fast_write_eligible() || schema.has_implicit_rowid || schema.primary_key.len() != 1 || !schema.primary_key[0].eq_ignore_ascii_case(pk_col) { return Ok(None); }
            let pk_ci = schema.column_index(pk_col).unwrap();
            let raw_pk = pk_val.resolve(params)?;
            let Some(pk_d) = exact_cast_pk(&raw_pk, &schema.columns[pk_ci].data_type) else { return Ok(Some(ExecutionOutput::affected(0, None, tx.read_ts))); };
            let epk = encode_pk_suffix(std::slice::from_ref(&pk_d));
            let Some(raw) = tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, schema.table_id, &epk), LockMode::Exclusive).await? else {
                return Ok(Some(ExecutionOutput::affected(0, None, tx.read_ts)));
            };
            let old_cells = decode_row_cells_bytes(&raw)?;
            let old_row = decode_row_from_cells(ctx, Some(tx), &schema, &epk, &old_cells, None, true).await?;
            let sp = tx.savepoint();
            match delete_row_and_indexes(ctx, tx, &schema, &old_row, &old_cells).await {
                Ok(()) => Ok(Some(ExecutionOutput::affected(1, None, tx.read_ts))),
                Err(e) => { tx.rollback_to(sp); Err(e) }
            }
        }
    }
}

fn check_not_null(schema: &TableSchema, row: &Row) -> DbResult<()> {
    for (i, c) in schema.columns.iter().enumerate() { if !c.nullable && row[i].is_null() { return Err(DbError::NotNullViolation(c.name.clone())); } }
    Ok(())
}

pub fn execute_statement<'a>(ctx: &'a ExecCtx<'a>, tx: Option<&'a mut Transaction>, mut stmt: Statement, params: &'a [Datum]) -> Pin<Box<dyn Future<Output = DbResult<ExecutionOutput>> + Send + 'a>> {
    Box::pin(async move {
        if !params.is_empty() {
            let mut cur = 0usize;
            if let ControlFlow::Break(err) = visit_expressions_mut(&mut stmt, |e| match bind_params_in_expr(e, params, &mut cur) { Ok(()) => ControlFlow::Continue(()), Err(err) => ControlFlow::Break(err) }) { return Err(err); }
        }
        let ro_lsn = tx.as_ref().map_or(ctx.snapshot_lsn, |t| t.read_ts);
        match stmt {
            Statement::Use(u) => {
                let db = match u { sqlparser::ast::Use::Object(n) | sqlparser::ast::Use::Database(n) | sqlparser::ast::Use::Schema(n) => object_name_last(&n), _ => return Err(DbError::Unsupported("USE syntax".into())) };
                if ctx.catalog.get_database_at(ctx.tenant.tenant_id, &db, tx.as_deref(), ctx.catalog_as_of()).await?.is_none() { return Err(DbError::DatabaseNotFound(db)); }
                let mut out = ExecutionOutput::empty_ok(ctx.engine.visible_lsn()); out.new_database = Some(db.to_ascii_lowercase()); Ok(out)
            }
            Statement::ShowDatabases { .. } => Ok(simple_rows_out(vec![("Database", "VARCHAR")], ctx.catalog.list_databases_at(ctx.tenant.tenant_id, tx.as_deref(), ctx.catalog_as_of()).await?.into_iter().map(|d| vec![Datum::String(d.name)]).collect(), ro_lsn)),
            Statement::ShowTables { full, show_options, .. } => {
                let db = show_options.show_in.and_then(|s| s.parent_name).map(|n| object_name_last(&n)).unwrap_or_else(|| ctx.database.into());
                let (tables, views) = (ctx.catalog.list_tables_at(ctx.tenant.tenant_id, &db, tx.as_deref(), ctx.catalog_as_of()).await?, ctx.catalog.list_views_at(ctx.tenant.tenant_id, &db, tx.as_deref(), ctx.catalog_as_of()).await?);
                let mut cols = vec![ColumnMeta { name: format!("Tables_in_{db}"), data_type: "VARCHAR".into() }];
                if full { cols.push(ColumnMeta { name: "Table_type".into(), data_type: "VARCHAR".into() }); }
                let mut rows: Vec<Row> = tables.into_iter().map(|t| if full { vec![Datum::String(t.name), Datum::String("BASE TABLE".into())] } else { vec![Datum::String(t.name)] }).collect();
                rows.extend(views.into_iter().map(|v| if full { vec![Datum::String(v.name), Datum::String("VIEW".into())] } else { vec![Datum::String(v.name)] }));
                Ok(ExecutionOutput { columns: cols, rows, rows_affected: 0, last_insert_id: None, lsn: ro_lsn, new_database: None })
            }
            Statement::ShowColumns { show_options, .. } => {
                let tn = show_options.show_in.and_then(|s| s.parent_name).map(|n| object_name_last(&n)).ok_or_else(|| DbError::SyntaxError("SHOW COLUMNS missing table name".into()))?;
                let s = ctx.catalog.get_table_at(ctx.tenant.tenant_id, ctx.database, &tn, tx.as_deref(), ctx.catalog_as_of()).await?.ok_or(DbError::TableNotFound(tn))?;
                let rows = s.visible_columns().into_iter().map(|(_, c)| {
                    let key = if s.primary_key.iter().any(|p| p.eq_ignore_ascii_case(&c.name)) { "PRI" }
                        else if s.indexes.iter().any(|i| i.state == IndexState::Ready && i.columns.first().is_some_and(|fc| fc.eq_ignore_ascii_case(&c.name))) { "MUL" } else { "" };
                    let extra = if c.auto_increment { "auto_increment" } else if let Some(g) = &c.generated { if g.stored { "STORED GENERATED" } else { "VIRTUAL GENERATED" } } else { "" };
                    vec![Datum::String(c.name.clone()), Datum::String(c.data_type.to_string()), Datum::String(if c.nullable { "YES" } else { "NO" }.into()), Datum::String(key.into()), c.default_expr_sql.clone().map(Datum::String).unwrap_or(Datum::Null), Datum::String(extra.into())]
                }).collect();
                Ok(simple_rows_out(vec![("Field","VARCHAR"),("Type","VARCHAR"),("Null","VARCHAR"),("Key","VARCHAR"),("Default","VARCHAR"),("Extra","VARCHAR")], rows, ro_lsn))
            }
            Statement::ShowCreate { obj_type, obj_name } => {
                let tn = object_name_last(&obj_name);
                if matches!(obj_type, ShowCreateObject::View) {
                    let v = ctx.catalog.get_view_at(ctx.tenant.tenant_id, ctx.database, &tn, tx.as_deref(), ctx.catalog_as_of()).await?.ok_or(DbError::TableNotFound(tn))?;
                    let cols = if v.columns.is_empty() { String::new() } else { format!(" ({})", v.columns.iter().map(|c| format!("`{c}`")).collect::<Vec<_>>().join(", ")) };
                    return Ok(simple_rows_out(vec![("View", "VARCHAR"), ("Create View", "TEXT")], vec![vec![Datum::String(v.name.clone()), Datum::String(format!("CREATE VIEW `{}`{cols} AS {}", v.name, v.query_sql))]], ro_lsn));
                }
                let s = ctx.catalog.get_table_at(ctx.tenant.tenant_id, ctx.database, &tn, tx.as_deref(), ctx.catalog_as_of()).await?.ok_or(DbError::TableNotFound(tn))?;
                Ok(simple_rows_out(vec![("Table","VARCHAR"),("Create Table","TEXT")], vec![vec![Datum::String(s.name.clone()), Datum::String(s.show_create_table())]], ro_lsn))
            }
            Statement::Explain { format, statement, .. } => execute_explain(ctx, tx.as_deref(), format.as_ref().is_some_and(|f| format!("{f:?}").to_uppercase().contains("JSON")), *statement).await,
            Statement::CreateDatabase { db_name, if_not_exists, .. } => { let tx = tx.ok_or(DbError::ReadOnly)?; ctx.catalog.create_database(ctx.tenant.tenant_id, &object_name_last(&db_name), if_not_exists, tx, ctx.lock_mgr).await?; Ok(ExecutionOutput::empty_ok(tx.read_ts)) }
            Statement::CreateTable(ct) => execute_create_table(ctx, tx.ok_or(DbError::ReadOnly)?, ct).await,
            Statement::CreateView(cv) => execute_create_view(ctx, tx.ok_or(DbError::ReadOnly)?, cv).await,
            Statement::CreateTrigger(ct) => execute_create_trigger(ctx, tx.ok_or(DbError::ReadOnly)?, ct).await,
            Statement::DropTrigger(dt) => { ctx.catalog.drop_trigger(ctx.tenant.tenant_id, ctx.database, &object_name_last(&dt.trigger_name), dt.if_exists, tx.ok_or(DbError::ReadOnly)?, ctx.lock_mgr).await?; Ok(ExecutionOutput::empty_ok(ro_lsn)) }
            Statement::CreateIndex(ci) => execute_create_index(ctx, tx.ok_or(DbError::ReadOnly)?, ci).await,
            Statement::Drop { object_type, if_exists, names, .. } => execute_drop(ctx, tx.ok_or(DbError::ReadOnly)?, object_type, if_exists, names).await,
            Statement::AlterTable(at) => execute_alter_table(ctx, tx.ok_or(DbError::ReadOnly)?, &object_name_last(&at.name), at.operations).await,
            Statement::Insert(ins) => execute_insert(ctx, tx.ok_or(DbError::ReadOnly)?, ins).await,
            Statement::Update(upd) => execute_update(ctx, tx.ok_or(DbError::ReadOnly)?, upd.table, upd.assignments, upd.selection, upd.limit).await,
            Statement::Delete(del) => execute_delete(ctx, tx.ok_or(DbError::ReadOnly)?, del).await,
            Statement::Savepoint { name } => { let tx = tx.ok_or_else(|| DbError::SavepointNotFound(ident_name(&name)))?; tx.set_named_savepoint(ident_name(&name)); Ok(ExecutionOutput::empty_ok(tx.read_ts)) }
            Statement::ReleaseSavepoint { name } => { let tx = tx.ok_or_else(|| DbError::SavepointNotFound(ident_name(&name)))?; tx.release_named_savepoint(&ident_name(&name))?; Ok(ExecutionOutput::empty_ok(tx.read_ts)) }
            Statement::Rollback { savepoint: Some(sp), .. } => { let tx = tx.ok_or_else(|| DbError::SavepointNotFound(ident_name(&sp)))?; tx.rollback_to_named_savepoint(&ident_name(&sp))?; Ok(ExecutionOutput::empty_ok(tx.read_ts)) }
            Statement::Query(q) => Ok(execute_query_with_ctes(ctx, tx, *q, &CteMap::new()).await?.out),
            other => Err(DbError::Unsupported(format!("unsupported SQL statement: {other}"))),
        }
    })
}

fn simple_rows_out(cols: Vec<(&str, &str)>, rows: Vec<Row>, lsn: Lsn) -> ExecutionOutput {
    ExecutionOutput { columns: cols.into_iter().map(|(n, t)| ColumnMeta { name: n.into(), data_type: t.into() }).collect(), rows, rows_affected: 0, last_insert_id: None, lsn, new_database: None }
}
fn map_ref_action(act: Option<sqlparser::ast::ReferentialAction>) -> ReferentialAction {
    match act { Some(sqlparser::ast::ReferentialAction::Cascade) => ReferentialAction::Cascade, Some(sqlparser::ast::ReferentialAction::SetNull) => ReferentialAction::SetNull, Some(sqlparser::ast::ReferentialAction::NoAction) => ReferentialAction::NoAction, _ => ReferentialAction::Restrict }
}
async fn resolve_fk_ref_cols(ctx: &ExecCtx<'_>, tx: &Transaction, self_table: &str, self_pks: &[String], cols: &[String], ref_table: &str, raw_refs: &[Ident]) -> DbResult<Vec<String>> {
    let ref_cols: Vec<String> = if !raw_refs.is_empty() { raw_refs.iter().map(ident_name).collect() }
    else if ref_table.eq_ignore_ascii_case(self_table) && !self_pks.is_empty() { self_pks.to_vec() }
    else if let Some(parent) = ctx.catalog.get_table_arc(ctx.tenant.tenant_id, ctx.database, ref_table, Some(tx)).await? && !parent.has_implicit_rowid { parent.primary_key.clone() }
    else { cols.to_vec() };
    if ref_cols.len() != cols.len() { return Err(DbError::SemanticError(format!("FOREIGN KEY column count ({}) != referenced column count ({})", cols.len(), ref_cols.len()))); }
    Ok(ref_cols)
}
async fn delete_prefix(ctx: &ExecCtx<'_>, tx: &mut Transaction, pfx: &[u8]) -> DbResult<()> {
    for (k, _) in tx.scan_snapshot(ctx.engine, ctx.scoped, pfx, &prefix_end(pfx).unwrap()).await? { tx.delete(ctx.engine, ctx.scoped, ctx.lock_mgr, k).await?; }
    Ok(())
}

async fn execute_create_table(ctx: &ExecCtx<'_>, tx: &mut Transaction, ct: CreateTable) -> DbResult<ExecutionOutput> {
    let (mut columns, mut pk_cols, mut indexes, mut foreign_keys, mut check_constraints, mut next_col_id, mut next_index_id) = (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new(), 1u16, 1u32);
    let table_name = object_name_last(&ct.name);
    let opts_str = format!("{:?}", ct.table_options).to_ascii_lowercase();
    let tbl_col = if opts_str.contains("unicode_ci") { Collation::Utf8mb4UnicodeCi } else if opts_str.contains("_ci") { Collation::Utf8mb4GeneralCi } else { Collation::Utf8mb4Bin };
    let mut pending_col_fks = Vec::new();
    for col in ct.columns {
        let (cname, data_type) = (ident_name(&col.name), sql_type_to_data_type(&col.data_type)?);
        let (mut nullable, mut def_sql, mut auto_inc, mut is_pk, mut is_uk, mut generated, mut collation) = (true, None, false, false, false, None, if matches!(data_type, DataType::Varchar(_) | DataType::Text) { tbl_col } else { Collation::Utf8mb4Bin });
        for opt in col.options {
            match opt.option {
                ColumnOption::Null => nullable = true, ColumnOption::NotNull => nullable = false,
                ColumnOption::Default(e) => def_sql = Some(e.to_string()),
                ColumnOption::PrimaryKey(_) => { is_pk = true; nullable = false; }
                ColumnOption::Unique(_) => is_uk = true,
                ColumnOption::Check(chk) => check_constraints.push(CheckConstraintDef { name: opt.name.map(|n| ident_name(&n)).unwrap_or_else(|| format!("chk_{cname}_{}", check_constraints.len() + 1)), expr_sql: chk.expr.to_string() }),
                ColumnOption::ForeignKey(fk) => pending_col_fks.push((opt.name.map(|n| ident_name(&n)), cname.clone(), fk)),
                ColumnOption::Collation(c) => collation = Collation::from_name(&c.to_string()),
                ColumnOption::DialectSpecific(toks) if toks.iter().any(|t| t.to_string().eq_ignore_ascii_case("AUTO_INCREMENT")) => auto_inc = true,
                ColumnOption::Generated { generation_expr: Some(ge), generation_expr_mode, .. } => generated = Some(GeneratedColumnDef { expr_sql: ge.to_string(), stored: generation_expr_mode.is_some_and(|m| format!("{m:?}").to_ascii_uppercase().contains("STORED")) }),
                other if other.to_string().to_ascii_uppercase().contains("AUTO_INCREMENT") => auto_inc = true,
                _ => {}
            }
        }
        if is_pk { pk_cols.push(cname.clone()); }
        if is_uk && !is_pk { indexes.push(IndexDef { index_id: next_index_id, name: format!("uk_{cname}"), columns: vec![cname.clone()], is_unique: true, kind: IndexKind::BTree, state: IndexState::Ready }); next_index_id += 1; }
        columns.push(ColumnDef { col_id: next_col_id, name: cname, data_type, nullable, default_expr_sql: def_sql, auto_increment: auto_inc, generated, collation });
        next_col_id += 1;
    }
    let mut pending_tbl_fks = Vec::new();
    for constraint in ct.constraints {
        match constraint {
            TableConstraint::PrimaryKey(pk) => {
                pk_cols = pk.columns.iter().map(|c| c.column.expr.to_string().trim_matches('`').into()).collect();
                for pkc in &pk_cols { if let Some(c) = columns.iter_mut().find(|c| c.name.eq_ignore_ascii_case(pkc)) { c.nullable = false; } }
            }
            TableConstraint::Unique(uk) => {
                let (kind, cols) = if uk.columns.len() == 1 && !matches!(uk.columns[0].column.expr, Expr::Identifier(_)) {
                    match &uk.columns[0].column.expr { Expr::Nested(inner) => classify_functional_or_mv_index(inner)?, other => classify_functional_or_mv_index(other)? }
                } else { (IndexKind::BTree, uk.columns.iter().map(|c| c.column.expr.to_string().trim_matches('`').into()).collect()) };
                indexes.push(IndexDef { index_id: next_index_id, name: uk.name.or(uk.index_name).map(|n| ident_name(&n)).unwrap_or_else(|| format!("uk_{next_index_id}")), columns: cols, is_unique: true, kind, state: IndexState::Ready }); next_index_id += 1;
            }
            TableConstraint::Index(ic) => {
                let is_inv = ic.index_type.as_ref().is_some_and(|t| { let s = t.to_string().to_ascii_uppercase(); s.contains("INVERTED") || s.contains("GIN") });
                let (kind, cols) = if is_inv || ic.columns.len() != 1 {
                    (if is_inv { IndexKind::Inverted(InvertedIndexOptions::default()) } else { IndexKind::BTree }, ic.columns.iter().map(|c| c.column.expr.to_string().trim_matches('`').into()).collect())
                } else {
                    match &ic.columns[0].column.expr { Expr::Identifier(id) => (IndexKind::BTree, vec![ident_name(id)]), Expr::Nested(inner) => classify_functional_or_mv_index(inner)?, other => classify_functional_or_mv_index(other)? }
                };
                indexes.push(IndexDef { index_id: next_index_id, name: ic.name.map(|n| ident_name(&n)).unwrap_or_else(|| format!("idx_{next_index_id}")), columns: cols, is_unique: false, kind, state: IndexState::Ready }); next_index_id += 1;
            }
            TableConstraint::ForeignKey(fk) => pending_tbl_fks.push(fk),
            TableConstraint::Check(chk) => check_constraints.push(CheckConstraintDef { name: chk.name.map(|n| ident_name(&n)).unwrap_or_else(|| format!("chk_{table_name}_{}", check_constraints.len() + 1)), expr_sql: chk.expr.to_string() }),
            _ => {}
        }
    }
    for (opt_name, cname, fk) in pending_col_fks {
        let ref_table = object_name_last(&fk.foreign_table);
        let ref_columns = resolve_fk_ref_cols(ctx, tx, &table_name, &pk_cols, std::slice::from_ref(&cname), &ref_table, &fk.referred_columns).await?;
        foreign_keys.push(ForeignKeyDef { name: opt_name.unwrap_or_else(|| format!("fk_{table_name}_{cname}")), columns: vec![cname], ref_table, ref_columns, on_delete: map_ref_action(fk.on_delete), on_update: map_ref_action(fk.on_update) });
    }
    for fk in pending_tbl_fks {
        let (cols, ref_table) = (fk.columns.iter().map(ident_name).collect::<Vec<_>>(), object_name_last(&fk.foreign_table));
        let ref_columns = resolve_fk_ref_cols(ctx, tx, &table_name, &pk_cols, &cols, &ref_table, &fk.referred_columns).await?;
        foreign_keys.push(ForeignKeyDef { name: fk.name.map(|n| ident_name(&n)).unwrap_or_else(|| format!("fk_{table_name}_{}", cols.join("_"))), columns: cols, ref_table, ref_columns, on_delete: map_ref_action(fk.on_delete), on_update: map_ref_action(fk.on_update) });
    }
    let has_implicit_rowid = pk_cols.is_empty();
    if has_implicit_rowid {
        columns.push(ColumnDef { col_id: next_col_id, name: "_rowid".into(), data_type: DataType::BigInt, nullable: false, default_expr_sql: None, auto_increment: true, generated: None, collation: Collation::Utf8mb4Bin });
        next_col_id += 1; pk_cols.push("_rowid".into());
    }
    let mut self_ref = ctx.catalog.list_tables(ctx.tenant.tenant_id, ctx.database, Some(tx)).await?.iter().any(|ex| ex.foreign_keys.iter().any(|efk| efk.ref_table.eq_ignore_ascii_case(&table_name)));
    for fk in &foreign_keys {
        if fk.ref_table.eq_ignore_ascii_case(&table_name) { self_ref = true; }
        else if let Some(mut parent) = ctx.catalog.get_table_for_update(ctx.tenant.tenant_id, ctx.database, &fk.ref_table, tx, ctx.lock_mgr).await? && !parent.has_inbound_fks {
            parent.has_inbound_fks = true; ctx.catalog.save_table_schema(ctx.tenant.tenant_id, &parent, tx, ctx.lock_mgr).await?;
        }
    }
    let schema = TableSchema { table_id: 0, db_id: 0, name: table_name, columns, primary_key: pk_cols, has_implicit_rowid, indexes, foreign_keys, check_constraints, has_inbound_fks: self_ref, has_triggers: false, next_col_id, next_index_id, blob_inline_threshold_bytes: ctx.blob_inline_threshold };
    ctx.catalog.create_table(ctx.tenant.tenant_id, ctx.database, schema, ct.if_not_exists, tx, ctx.lock_mgr).await?;
    Ok(ExecutionOutput::empty_ok(tx.read_ts))
}

async fn execute_create_index(ctx: &ExecCtx<'_>, tx: &mut Transaction, ci: CreateIndex) -> DbResult<ExecutionOutput> {
    let tname = object_name_last(&ci.table_name);
    let mut schema = ctx.catalog.get_table_for_update(ctx.tenant.tenant_id, ctx.database, &tname, tx, ctx.lock_mgr).await?.ok_or(DbError::TableNotFound(tname))?;
    let idx_name = ci.name.as_ref().map(object_name_last).unwrap_or_else(|| format!("idx_{}", schema.next_index_id));
    if schema.indexes.iter().any(|i| i.name.eq_ignore_ascii_case(&idx_name)) {
        return if ci.if_not_exists { Ok(ExecutionOutput::empty_ok(tx.read_ts)) } else { Err(DbError::IndexExists(idx_name)) };
    }
    let idx = build_index_def(&schema, &ci, ctx.inverted_index_hint, IndexState::Ready)?;
    schema.next_index_id += 1; schema.indexes.push(idx.clone());
    let sp = tx.savepoint();
    if let Err(e) = async { ctx.catalog.save_table_schema(ctx.tenant.tenant_id, &schema, tx, ctx.lock_mgr).await?; backfill_index(ctx, tx, &schema, &idx).await }.await { tx.rollback_to(sp); return Err(e); }
    Ok(ExecutionOutput::empty_ok(tx.read_ts))
}

pub(crate) fn classify_functional_or_mv_index(expr: &Expr) -> DbResult<(IndexKind, Vec<String>)> {
    if let Expr::Cast { expr: inner, data_type, .. } = expr && data_type.to_string().to_ascii_uppercase().ends_with(" ARRAY") {
        let dt = data_type.to_string().to_ascii_uppercase();
        let elem_type = match data_type {
            sqlparser::ast::DataType::Array(sqlparser::ast::ArrayElemTypeDef::AngleBracket(t) | sqlparser::ast::ArrayElemTypeDef::SquareBracket(t, _) | sqlparser::ast::ArrayElemTypeDef::Parenthesis(t)) => sql_type_to_data_type(t)?,
            _ if dt.contains("SIGNED") || dt.contains("INT") => DataType::BigInt,
            _ if dt.contains("DOUBLE") || dt.contains("FLOAT") => DataType::Double,
            _ => DataType::Varchar(None),
        };
        return Ok((IndexKind::MultiValued { expr_sql: inner.to_string(), elem_type }, Vec::new()));
    }
    Ok((IndexKind::Functional { expr_sql: expr.to_string() }, Vec::new()))
}

async fn execute_drop(ctx: &ExecCtx<'_>, tx: &mut Transaction, object_type: ObjectType, if_exists: bool, names: Vec<sqlparser::ast::ObjectName>) -> DbResult<ExecutionOutput> {
    match object_type {
        ObjectType::Database | ObjectType::Schema => for n in names {
            let db_name = object_name_last(&n);
            if ctx.catalog.get_database(ctx.tenant.tenant_id, &db_name, Some(tx)).await?.is_some() {
                for s in ctx.catalog.list_tables(ctx.tenant.tenant_id, &db_name, Some(tx)).await? {
                    delete_prefix(ctx, tx, &encode_table_all_data_prefix(ctx.tenant.tenant_id, s.table_id)).await?;
                    ctx.catalog.invalidate_table_caches(ctx.tenant.tenant_id, s.table_id);
                }
            }
            ctx.catalog.drop_database(ctx.tenant.tenant_id, &db_name, if_exists, tx, ctx.lock_mgr).await?;
        },
        ObjectType::Table => for n in names {
            let tn = object_name_last(&n);
            if let Some((child, fk)) = ctx.catalog.list_inbound_fks(ctx.tenant.tenant_id, ctx.database, &tn, Some(tx)).await?.iter().find(|(c, _)| !c.name.eq_ignore_ascii_case(&tn)) {
                return Err(DbError::ForeignKeyReferenced(format!("cannot drop table '{tn}': referenced by foreign key '{}' on '{}'", fk.name, child.name)));
            }
            if let Some(s) = ctx.catalog.drop_table(ctx.tenant.tenant_id, ctx.database, &tn, if_exists, tx, ctx.lock_mgr).await? {
                delete_prefix(ctx, tx, &encode_table_all_data_prefix(ctx.tenant.tenant_id, s.table_id)).await?;
                ctx.catalog.invalidate_table_caches(ctx.tenant.tenant_id, s.table_id);
            }
        },
        ObjectType::View => for n in names { ctx.catalog.drop_view(ctx.tenant.tenant_id, ctx.database, &object_name_last(&n), if_exists, tx, ctx.lock_mgr).await?; },
        ObjectType::Index => for n in names {
            let (idx_name, mut found) = (object_name_last(&n), false);
            for mut s in ctx.catalog.list_tables(ctx.tenant.tenant_id, ctx.database, Some(tx)).await? {
                if let Some(pos) = s.indexes.iter().position(|i| i.name.eq_ignore_ascii_case(&idx_name)) {
                    let rem = s.indexes.remove(pos);
                    let pfx = match rem.kind { IndexKind::Inverted(_) | IndexKind::MultiValued { .. } => encode_inverted_index_prefix(ctx.tenant.tenant_id, s.table_id, rem.index_id), _ => encode_index_prefix(ctx.tenant.tenant_id, s.table_id, rem.index_id) };
                    delete_prefix(ctx, tx, &pfx).await?;
                    ctx.catalog.save_table_schema(ctx.tenant.tenant_id, &s, tx, ctx.lock_mgr).await?;
                    found = true; break;
                }
            }
            if !found && !if_exists { return Err(DbError::IndexNotFound(idx_name)); }
        },
        other => return Err(DbError::Unsupported(format!("DROP {other:?}"))),
    }
    Ok(ExecutionOutput::empty_ok(tx.read_ts))
}

async fn execute_alter_table(ctx: &ExecCtx<'_>, tx: &mut Transaction, table_name: &str, ops: Vec<AlterTableOperation>) -> DbResult<ExecutionOutput> {
    let mut schema = ctx.catalog.get_table_for_update(ctx.tenant.tenant_id, ctx.database, table_name, tx, ctx.lock_mgr).await?.ok_or_else(|| DbError::TableNotFound(table_name.into()))?;
    let pfx = encode_table_row_prefix(ctx.tenant.tenant_id, schema.table_id);
    for op in ops {
        match op {
            AlterTableOperation::AddColumn { column_def, .. } => {
                let cname = ident_name(&column_def.name);
                if schema.column_index(&cname).is_some() { return Err(DbError::SemanticError(format!("duplicate column '{cname}'"))); }
                let (mut nullable, mut def_sql, mut collation) = (true, None, Collation::Utf8mb4Bin);
                for o in column_def.options { match o.option { ColumnOption::NotNull => nullable = false, ColumnOption::Default(e) => def_sql = Some(e.to_string()), ColumnOption::Collation(c) => collation = Collation::from_name(&c.to_string()), _ => {} } }
                let dt = sql_type_to_data_type(&column_def.data_type)?;
                let def_val = def_sql.as_deref().map(|ds| eval_expr(&*parse_single_expr(ds)?, &[], &RowScope::default())?.cast_to(&dt)).transpose()?;
                let existing = tx.scan_at(ctx.scoped, &pfx, &prefix_end(&pfx).unwrap(), ctx.engine.visible_lsn()).await?;
                if !existing.is_empty() {
                    if !nullable && def_val.as_ref().is_none_or(Datum::is_null) { return Err(DbError::NotNullViolation(cname)); }
                    if let Some(dv) = def_val {
                        for (rk, rv) in existing {
                            let mut cells = decode_row_cells_bytes(&rv)?;
                            cells.push(simpledb_common::codec::StoredCell::Inline(dv.clone()));
                            tx.put(ctx.engine, ctx.scoped, ctx.lock_mgr, rk, encode_row_cells(&cells)).await?;
                        }
                    }
                }
                schema.columns.push(ColumnDef { col_id: schema.next_col_id, name: cname, data_type: dt, nullable, default_expr_sql: def_sql, auto_increment: false, generated: None, collation });
                schema.next_col_id += 1;
            }
            AlterTableOperation::DropColumn { column_names, if_exists, .. } => for cn in column_names {
                let cname = ident_name(&cn);
                if let Some(pos) = schema.column_index(&cname) {
                    if schema.primary_key.iter().any(|p| p.eq_ignore_ascii_case(&cname)) { return Err(DbError::SemanticError(format!("cannot drop PRIMARY KEY column '{cname}'"))); }
                    if schema.foreign_keys.iter().any(|f| f.columns.iter().any(|c| c.eq_ignore_ascii_case(&cname))) { return Err(DbError::SemanticError(format!("cannot drop foreign key column '{cname}': drop constraint first"))); }
                    if ctx.catalog.list_inbound_fks(ctx.tenant.tenant_id, ctx.database, &schema.name, Some(tx)).await?.iter().any(|(_, f)| f.ref_columns.iter().any(|c| c.eq_ignore_ascii_case(&cname))) {
                        return Err(DbError::ForeignKeyReferenced(format!("cannot drop column '{cname}': referenced by foreign key")));
                    }
                    let mut drop_idxs = Vec::new();
                    schema.indexes.retain(|i| { let u = i.columns.iter().any(|c| c.eq_ignore_ascii_case(&cname)); if u { drop_idxs.push((i.index_id, matches!(i.kind, IndexKind::Inverted(_) | IndexKind::MultiValued { .. }))); } !u });
                    for (iid, is_inv) in drop_idxs {
                        let ipfx = if is_inv { encode_inverted_index_prefix(ctx.tenant.tenant_id, schema.table_id, iid) } else { encode_index_prefix(ctx.tenant.tenant_id, schema.table_id, iid) };
                        delete_prefix(ctx, tx, &ipfx).await?;
                    }
                    let rem_col = schema.columns.remove(pos);
                    for (rk, rv) in tx.scan_at(ctx.scoped, &pfx, &prefix_end(&pfx).unwrap(), ctx.engine.visible_lsn()).await? {
                        let mut cells = decode_row_cells_bytes(&rv)?;
                        if pos < cells.len() {
                            if let simpledb_common::codec::StoredCell::BlobRef(_) = cells.remove(pos) {
                                tx.delete(ctx.engine, ctx.scoped, ctx.lock_mgr, encode_blob_key(ctx.tenant.tenant_id, schema.table_id, &rk[pfx.len()..], rem_col.col_id)).await?;
                            }
                            tx.put(ctx.engine, ctx.scoped, ctx.lock_mgr, rk, encode_row_cells(&cells)).await?;
                        }
                    }
                } else if !if_exists { return Err(DbError::ColumnNotFound(cname)); }
            },
            AlterTableOperation::AddConstraint { constraint, .. } => match constraint {
                TableConstraint::Check(chk) => {
                    schema.check_constraints.push(CheckConstraintDef { name: chk.name.map(|n| ident_name(&n)).unwrap_or_else(|| format!("chk_{}_{}", schema.name, schema.check_constraints.len() + 1)), expr_sql: chk.expr.to_string() });
                    for (rk, rv) in tx.scan_at(ctx.scoped, &pfx, &prefix_end(&pfx).unwrap(), ctx.engine.visible_lsn()).await? {
                        check_table_constraints(&schema, &decode_row_with_pruning(ctx, Some(tx), &schema, &rk[pfx.len()..], &rv, None, true).await?)?;
                    }
                }
                TableConstraint::ForeignKey(fk) => {
                    let (cols, ref_table) = (fk.columns.iter().map(ident_name).collect::<Vec<_>>(), object_name_last(&fk.foreign_table));
                    let ref_columns = resolve_fk_ref_cols(ctx, tx, &schema.name, &schema.primary_key, &cols, &ref_table, &fk.referred_columns).await?;
                    if ref_table.eq_ignore_ascii_case(&schema.name) { schema.has_inbound_fks = true; }
                    else if let Some(mut parent) = ctx.catalog.get_table_for_update(ctx.tenant.tenant_id, ctx.database, &ref_table, tx, ctx.lock_mgr).await? {
                        parent.has_inbound_fks = true; ctx.catalog.save_table_schema(ctx.tenant.tenant_id, &parent, tx, ctx.lock_mgr).await?;
                    }
                    schema.foreign_keys.push(ForeignKeyDef { name: fk.name.map(|n| ident_name(&n)).unwrap_or_else(|| format!("fk_{}_{}", schema.name, cols.join("_"))), columns: cols, ref_table, ref_columns, on_delete: map_ref_action(fk.on_delete), on_update: map_ref_action(fk.on_update) });
                    for (rk, rv) in tx.scan_at(ctx.scoped, &pfx, &prefix_end(&pfx).unwrap(), ctx.engine.visible_lsn()).await? {
                        let row = decode_row_with_pruning(ctx, Some(tx), &schema, &rk[pfx.len()..], &rv, None, true).await?;
                        validate_child_foreign_keys(ctx, tx, &schema, &row).await?;
                    }
                }
                other => return Err(DbError::Unsupported(format!("ALTER TABLE ADD CONSTRAINT {other}"))),
            },
            AlterTableOperation::DropConstraint { name, if_exists, .. } => {
                let cname = ident_name(&name);
                let (b_fk, b_ck) = (schema.foreign_keys.len(), schema.check_constraints.len());
                schema.foreign_keys.retain(|f| !f.name.eq_ignore_ascii_case(&cname));
                schema.check_constraints.retain(|c| !c.name.eq_ignore_ascii_case(&cname));
                if schema.foreign_keys.len() == b_fk && schema.check_constraints.len() == b_ck && !if_exists { return Err(DbError::SemanticError(format!("constraint '{cname}' not found"))); }
            }
            other => return Err(DbError::Unsupported(format!("ALTER TABLE {other}"))),
        }
    }
    ctx.catalog.save_table_schema(ctx.tenant.tenant_id, &schema, tx, ctx.lock_mgr).await?;
    Ok(ExecutionOutput::empty_ok(tx.read_ts))
}

async fn execute_create_view(ctx: &ExecCtx<'_>, tx: &mut Transaction, cv: CreateView) -> DbResult<ExecutionOutput> {
    let view = ViewSchema { db_id: 0, name: object_name_last(&cv.name), query_sql: cv.query.to_string(), columns: cv.columns.into_iter().map(|c| ident_name(&c.name)).collect() };
    ctx.catalog.create_view(ctx.tenant.tenant_id, ctx.database, view, cv.or_replace || cv.or_alter, cv.if_not_exists, tx, ctx.lock_mgr).await?;
    Ok(ExecutionOutput::empty_ok(tx.read_ts))
}

async fn execute_create_trigger(ctx: &ExecCtx<'_>, tx: &mut Transaction, ct: CreateTrigger) -> DbResult<ExecutionOutput> {
    let timing = match ct.period { Some(TriggerPeriod::Before) => TriggerTiming::Before, Some(TriggerPeriod::After) => TriggerTiming::After, other => return Err(DbError::Unsupported(format!("trigger timing: {other:?}"))) };
    let event = match ct.events.first() { Some(AstTriggerEvent::Insert) => TriggerEvent::Insert, Some(AstTriggerEvent::Update(_)) => TriggerEvent::Update, Some(AstTriggerEvent::Delete) => TriggerEvent::Delete, other => return Err(DbError::Unsupported(format!("trigger event: {other:?}"))) };
    let body_sql = ct.statements.ok_or_else(|| DbError::SyntaxError("CREATE TRIGGER missing body statement(s)".into()))?.statements().iter().map(ToString::to_string).collect::<Vec<_>>().join("; ");
    let trig = TriggerSchema { db_id: 0, name: object_name_last(&ct.name), table_name: object_name_last(&ct.table_name), timing, event, body_sql };
    ctx.catalog.create_trigger(ctx.tenant.tenant_id, ctx.database, trig, ct.or_replace || ct.or_alter, tx, ctx.lock_mgr).await?;
    Ok(ExecutionOutput::empty_ok(tx.read_ts))
}

async fn commit_validated_update(ctx: &ExecCtx<'_>, tx: &mut Transaction, schema: &TableSchema, epk: &[u8], old_row: &Row, old_cells: &[simpledb_common::codec::StoredCell], new_row: &mut Row) -> DbResult<()> {
    fire_triggers(ctx, tx, schema, TriggerTiming::Before, TriggerEvent::Update, Some(old_row), Some(new_row)).await?;
    populate_generated_columns(schema, new_row)?; check_not_null(schema, new_row)?; check_table_constraints(schema, new_row)?;
    let _ = apply_row_update(ctx, tx, schema, epk, old_row, old_cells, new_row).await?;
    validate_child_foreign_keys(ctx, tx, schema, new_row).await?;
    enforce_parent_foreign_keys(ctx, tx, schema, old_row, Some(new_row), 0).await?;
    fire_triggers(ctx, tx, schema, TriggerTiming::After, TriggerEvent::Update, Some(old_row), Some(new_row)).await
}

async fn execute_insert(ctx: &ExecCtx<'_>, tx: &mut Transaction, ins: Insert) -> DbResult<ExecutionOutput> {
    let table_name = match &ins.table { TableObject::TableName(n) => object_name_last(n), o => return Err(DbError::Unsupported(format!("INSERT target {o}"))) };
    let schema = ctx.catalog.get_table_arc(ctx.tenant.tenant_id, ctx.database, &table_name, Some(tx)).await?.ok_or(DbError::TableNotFound(table_name))?;
    if ctx.tenants.approx_storage_bytes(ctx.tenant.tenant_id) >= ctx.tenant.quota.max_storage_bytes {
        return Err(DbError::StorageQuotaExceeded(format!("tenant '{}' exceeded storage quota {}", ctx.tenant.tenant_slug, ctx.tenant.quota.max_storage_bytes)));
    }
    let targets: Vec<usize> = if ins.columns.is_empty() { schema.visible_columns().into_iter().filter(|(_, c)| c.generated.is_none()).map(|(i, _)| i).collect() }
        else { ins.columns.iter().map(|c| { let cn = object_name_last(c); schema.column_index(&cn).ok_or(DbError::ColumnNotFound(cn)) }).collect::<DbResult<_>>()? };
    let src = ins.source.ok_or_else(|| DbError::SyntaxError("INSERT missing source".into()))?;
    let raw_rows: Vec<Vec<Datum>> = match *src.body {
        SetExpr::Values(v) => v.rows.into_iter().map(|rp| rp.content.into_iter().map(|e| eval_expr(&e, &[], &RowScope::default())).collect::<DbResult<_>>()).collect::<DbResult<_>>()?,
        _ => execute_query_with_ctes(ctx, Some(tx), *src, &CteMap::new()).await?.out.rows,
    };
    let on_dup = match ins.on { Some(OnInsert::DuplicateKeyUpdate(a)) => Some(a), _ => None };
    let sp = tx.savepoint();
    let res: DbResult<(u64, Option<u64>)> = async {
        let (mut affected, mut last_id, empty) = (0u64, None, RowScope::default());
        for in_row in raw_rows {
            if in_row.len() != targets.len() { return Err(DbError::SemanticError(format!("column count ({}) != value count ({})", targets.len(), in_row.len()))); }
            let (mut row, mut prov) = (vec![Datum::Null; schema.columns.len()], vec![false; schema.columns.len()]);
            for (&ci, val) in targets.iter().zip(in_row) { row[ci] = val.cast_to(&schema.columns[ci].data_type)?; prov[ci] = true; }
            for (i, col) in schema.columns.iter().enumerate() {
                if col.generated.is_none() && !col.auto_increment && !prov[i] && let Some(ds) = &col.default_expr_sql {
                    row[i] = eval_expr(&*parse_single_expr(ds)?, &[], &empty)?.cast_to(&col.data_type)?;
                }
            }
            fire_triggers(ctx, tx, &schema, TriggerTiming::Before, TriggerEvent::Insert, None, Some(&mut row)).await?;
            for (i, col) in schema.columns.iter().enumerate() {
                if col.generated.is_none() && col.auto_increment {
                    if row[i].is_null() { let nid = ctx.catalog.next_auto_increment(ctx.tenant.tenant_id, schema.table_id, None).await?; row[i] = Datum::Int64(nid as i64); last_id = Some(nid); }
                    else if let Some(ev) = row[i].as_i64() && ev > 0 { let _ = ctx.catalog.next_auto_increment(ctx.tenant.tenant_id, schema.table_id, Some(ev as u64)).await?; last_id = Some(ev as u64); }
                }
            }
            populate_generated_columns(&schema, &mut row)?;
            let pk_has_null = schema.pk_col_indices().into_iter().any(|i| row[i].is_null());
            let epk = encode_table_pk_suffix(&schema, &row);
            let rkey = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, schema.table_id, &epk);
            let conflict = if !pk_has_null && let Some(raw) = tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, rkey, LockMode::Exclusive).await? { Some((epk.clone(), raw)) }
            else if on_dup.is_some() && let Some(upk) = find_unique_conflict_pk(ctx, tx, &schema, &row).await?
                && let Some(raw) = tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, schema.table_id, &upk), LockMode::Exclusive).await?
            { Some((upk, raw)) } else { None };
            if let Some((cpk, old_raw)) = conflict {
                let Some(assigns) = &on_dup else { return Err(DbError::DuplicateKey("PRIMARY".into())); };
                let old_cells = decode_row_cells_bytes(&old_raw)?;
                let old_row = decode_row_from_cells(ctx, Some(tx), &schema, &cpk, &old_cells, None, true).await?;
                let (mut upd, scope) = (old_row.clone(), table_scope(&schema, None));
                for a in assigns { let cn = assignment_col_name(&a.target)?; let ci = schema.column_index(&cn).ok_or(DbError::ColumnNotFound(cn))?; upd[ci] = eval_expr(&a.value, &upd, &scope)?.cast_to(&schema.columns[ci].data_type)?; }
                commit_validated_update(ctx, tx, &schema, &cpk, &old_row, &old_cells, &mut upd).await?;
                affected += 2;
            } else {
                check_not_null(&schema, &row)?; check_table_constraints(&schema, &row)?;
                let _ = write_row_and_indexes(ctx, tx, &schema, &row, None).await?;
                validate_child_foreign_keys(ctx, tx, &schema, &row).await?;
                fire_triggers(ctx, tx, &schema, TriggerTiming::After, TriggerEvent::Insert, None, Some(&mut row)).await?;
                affected += 1;
            }
        }
        Ok((affected, last_id))
    }.await;
    match res { Ok((a, lid)) => Ok(ExecutionOutput::affected(a, lid, tx.read_ts)), Err(e) => { tx.rollback_to(sp); Err(e) } }
}

async fn prep_dml_selection(ctx: &ExecCtx<'_>, tx: &Transaction, schema: &TableSchema, alias: Option<&str>, selection: Option<Expr>, ctes: &CteMap) -> DbResult<(Option<Expr>, Vec<Bytes>)> {
    let outer_aliases = HashSet::from([alias.unwrap_or(&schema.name).to_ascii_lowercase()]);
    let sel = match selection {
        Some(we) if expr_has_subquery(&we) && !expr_has_correlated_subquery(ctx, Some(tx), &we, &outer_aliases, ctes).await => {
            Some(materialize_subqueries_impl(ctx, Some(tx), we, None, ctes).await?)
        }
        other => other,
    };
    let pks = scan_candidate_pks(ctx, Some(tx), schema, &choose_access_path(schema, sel.as_ref())).await?;
    Ok((sel, pks))
}

async fn execute_update(ctx: &ExecCtx<'_>, tx: &mut Transaction, table: TableWithJoins, assignments: Vec<sqlparser::ast::Assignment>, selection: Option<Expr>, limit: Option<Expr>) -> DbResult<ExecutionOutput> {
    let (tname, alias) = extract_table_name_and_alias(&table.relation)?;
    let schema = ctx.catalog.get_table_arc(ctx.tenant.tenant_id, ctx.database, &tname, Some(tx)).await?.ok_or(DbError::TableNotFound(tname))?;
    let (limit_n, empty_ctes, scope) = (limit.as_ref().and_then(|e| eval_expr(e, &[], &RowScope::default()).ok()?.as_i64().map(|n| n.max(0) as usize)), CteMap::new(), table_scope(&schema, alias.as_deref()));
    let (selection, pks) = prep_dml_selection(ctx, tx, &schema, alias.as_deref(), selection, &empty_ctes).await?;
    let sp = tx.savepoint();
    let res: DbResult<u64> = async {
        let mut cnt = 0u64;
        for epk in pks {
            if limit_n.is_some_and(|l| cnt as usize >= l) { break; }
            let Some(raw) = tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, schema.table_id, &epk), LockMode::Exclusive).await? else { continue; };
            let old_cells = decode_row_cells_bytes(&raw)?;
            let old_row = decode_row_from_cells(ctx, Some(tx), &schema, &epk, &old_cells, None, true).await?;
            if let Some(we) = &selection {
                let eff = if expr_has_subquery(we) { materialize_subqueries_impl(ctx, Some(tx), we.clone(), Some((&old_row, &scope)), &empty_ctes).await? } else { we.clone() };
                if !eval_predicate(&eff, &old_row, &scope)? { continue; }
            }
            let mut new_row = old_row.clone();
            for a in &assignments {
                let cn = assignment_col_name(&a.target)?; let ci = schema.column_index(&cn).ok_or(DbError::ColumnNotFound(cn))?;
                let ve = if expr_has_subquery(&a.value) { materialize_subqueries_impl(ctx, Some(tx), a.value.clone(), Some((&old_row, &scope)), &empty_ctes).await? } else { a.value.clone() };
                new_row[ci] = eval_expr(&ve, &old_row, &scope)?.cast_to(&schema.columns[ci].data_type)?;
            }
            commit_validated_update(ctx, tx, &schema, &epk, &old_row, &old_cells, &mut new_row).await?;
            cnt += 1;
        }
        Ok(cnt)
    }.await;
    match res { Ok(c) => Ok(ExecutionOutput::affected(c, None, tx.read_ts)), Err(e) => { tx.rollback_to(sp); Err(e) } }
}

async fn execute_delete(ctx: &ExecCtx<'_>, tx: &mut Transaction, del: Delete) -> DbResult<ExecutionOutput> {
    let tables = match del.from { FromTable::WithFromKeyword(t) | FromTable::WithoutKeyword(t) => t };
    let (tname, alias) = extract_table_name_and_alias(&tables.first().ok_or_else(|| DbError::SyntaxError("DELETE missing table".into()))?.relation)?;
    let schema = ctx.catalog.get_table_arc(ctx.tenant.tenant_id, ctx.database, &tname, Some(tx)).await?.ok_or(DbError::TableNotFound(tname))?;
    let (limit_n, empty_ctes, scope) = (del.limit.as_ref().and_then(|e| eval_expr(e, &[], &RowScope::default()).ok()?.as_i64().map(|n| n.max(0) as usize)), CteMap::new(), table_scope(&schema, alias.as_deref()));
    let (selection, pks) = prep_dml_selection(ctx, tx, &schema, alias.as_deref(), del.selection, &empty_ctes).await?;
    let sp = tx.savepoint();
    let res: DbResult<u64> = async {
        let mut cnt = 0u64;
        for epk in pks {
            if limit_n.is_some_and(|l| cnt as usize >= l) { break; }
            let Some(raw) = tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, schema.table_id, &epk), LockMode::Exclusive).await? else { continue; };
            let old_cells = decode_row_cells_bytes(&raw)?;
            let old_row = decode_row_from_cells(ctx, Some(tx), &schema, &epk, &old_cells, None, true).await?;
            if let Some(we) = &selection {
                let eff = if expr_has_subquery(we) { materialize_subqueries_impl(ctx, Some(tx), we.clone(), Some((&old_row, &scope)), &empty_ctes).await? } else { we.clone() };
                if !eval_predicate(&eff, &old_row, &scope)? { continue; }
            }
            fire_triggers(ctx, tx, &schema, TriggerTiming::Before, TriggerEvent::Delete, Some(&old_row), None).await?;
            delete_row_and_indexes(ctx, tx, &schema, &old_row, &old_cells).await?;
            enforce_parent_foreign_keys(ctx, tx, &schema, &old_row, None, 0).await?;
            fire_triggers(ctx, tx, &schema, TriggerTiming::After, TriggerEvent::Delete, Some(&old_row), None).await?;
            cnt += 1;
        }
        Ok(cnt)
    }.await;
    match res { Ok(c) => Ok(ExecutionOutput::affected(c, None, tx.read_ts)), Err(e) => { tx.rollback_to(sp); Err(e) } }
}

async fn execute_explain(ctx: &ExecCtx<'_>, tx: Option<&Transaction>, is_json: bool, stmt: Statement) -> DbResult<ExecutionOutput> {
    let (mut plan_parts, mut cte_names, mut possible_keys, mut extra_parts) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let (mut select_type, mut tbl_name, mut access_type, mut used_key) = ("SIMPLE".to_string(), String::new(), "ALL".to_string(), None::<String>);
    let (mut has_win, mut has_agg, mut has_sort, mut has_lim, mut pruned_blobs) = (false, false, false, false, 0usize);
    match stmt {
        Statement::Query(q) => {
            if let Some(w) = &q.with {
                if w.recursive { select_type = "RECURSIVE_CTE".into(); }
                cte_names = w.cte_tables.iter().map(|c| ident_name(&c.alias.name)).collect();
                plan_parts.push(format!("WithCTE({})", cte_names.join(", ")));
            }
            match *q.body {
                SetExpr::Select(sel) => {
                    has_win = projection_has_window(&sel.projection);
                    has_agg = !matches!(&sel.group_by, GroupByExpr::Expressions(v, _) if v.is_empty()) || has_aggregate_in_projection(&sel.projection);
                    (has_sort, has_lim) = (q.order_by.is_some(), q.limit_clause.is_some());
                    if let Some(first) = sel.from.first() && let Ok((tname, _)) = extract_table_name_and_alias(&first.relation) {
                        tbl_name = tname.clone();
                        if cte_names.iter().any(|c| c.eq_ignore_ascii_case(&tname)) { access_type = "CTE".into(); plan_parts.push(format!("CteScan({tname})")); }
                        else if let Some(s) = ctx.catalog.get_table_at(ctx.tenant.tenant_id, ctx.database, &tname, tx, ctx.catalog_as_of()).await? {
                            let (star, refs) = collect_select_ref_exprs(&sel, q.order_by.as_ref());
                            pruned_blobs = collect_referenced_col_ids(&s, &refs, star).map_or(0, |ids| s.columns.iter().filter(|c| matches!(c.data_type, DataType::Json | DataType::Blob | DataType::Text) && !ids.contains(&c.col_id)).count());
                            if !s.has_implicit_rowid { possible_keys.push("PRIMARY".into()); }
                            for i in s.indexes.iter().filter(|i| i.state == IndexState::Ready) { possible_keys.push(i.name.clone()); }
                            let ap = choose_access_path(&s, sel.selection.as_ref());
                            match &ap {
                                AccessPath::PkPointGet { .. } => { access_type = "const".into(); used_key = Some("PRIMARY".into()); }
                                AccessPath::PkRangeScan { .. } => { access_type = "range".into(); used_key = Some("PRIMARY".into()); }
                                AccessPath::IndexScan { index, .. } => { access_type = "ref".into(); used_key = Some(index.name.clone()); }
                                AccessPath::MultiValuedIndexScan { index, .. } => { access_type = "range".into(); used_key = Some(index.name.clone()); extra_parts.push("Using multivalued index".into()); }
                                AccessPath::InvertedIndexScan { index, .. } => { access_type = "index_merge".into(); used_key = Some(index.name.clone()); extra_parts.push("Using inverted index".into()); }
                                AccessPath::TableScan => { access_type = "ALL".into(); }
                            }
                            if pruned_blobs > 0 { extra_parts.push(format!("Pruned blobs={pruned_blobs}")); }
                            plan_parts.push(ap.describe(&s.name, pruned_blobs));
                        } else if ctx.catalog.get_view_at(ctx.tenant.tenant_id, ctx.database, &tname, tx, ctx.catalog_as_of()).await?.is_some() {
                            select_type = "VIEW".into(); access_type = "VIEW".into(); plan_parts.push(format!("ViewScan({tname})"));
                        } else { return Err(DbError::TableNotFound(tname)); }
                        for j in &first.joins { if let Ok((jt, _)) = extract_table_name_and_alias(&j.relation) { plan_parts.push(format!("HashJoin({jt})")); extra_parts.push(format!("HashJoin({jt})")); } }
                        if sel.selection.is_some() { plan_parts.push("Filter".into()); extra_parts.push("Using where".into()); }
                        if has_agg { plan_parts.push("HashAggregate".into()); extra_parts.push("Using temporary".into()); }
                        if has_win { plan_parts.push("Window".into()); extra_parts.push("Using window".into()); }
                        if has_sort { plan_parts.push("Sort".into()); extra_parts.push("Using filesort".into()); }
                        if has_lim { plan_parts.push("Limit".into()); }
                    } else { access_type = "CONST".into(); plan_parts.push("ConstantProjection".into()); }
                }
                SetExpr::SetOperation { op, .. } => { select_type = format!("{op:?}").to_uppercase(); plan_parts.push(format!("SetOperation({op:?})")); }
                _ => plan_parts.push("Query".into()),
            }
        }
        other => plan_parts.push(format!("DirectExecution({other})")),
    }
    let plan_str = plan_parts.join(" -> ");
    if is_json {
        let j = serde_json::json!({ "query_block": { "select_type": select_type, "table": tbl_name, "access_type": access_type, "possible_keys": possible_keys, "key": used_key, "plan": plan_str, "ctes": cte_names, "has_window": has_win, "has_aggregate": has_agg, "has_sort": has_sort, "has_limit": has_lim, "pruned_blobs": pruned_blobs, "extra": extra_parts.join("; ") } });
        return Ok(simple_rows_out(vec![("EXPLAIN", "JSON")], vec![vec![Datum::Jsonb(Jsonb::from_serde_value(&j))]], ctx.snapshot_lsn));
    }
    Ok(simple_rows_out(
        vec![("Plan","TEXT"),("select_type","VARCHAR"),("table","VARCHAR"),("type","VARCHAR"),("possible_keys","VARCHAR"),("key","VARCHAR"),("Extra","VARCHAR")],
        vec![vec![Datum::String(plan_str), Datum::String(select_type), Datum::String(tbl_name), Datum::String(access_type), if possible_keys.is_empty() { Datum::Null } else { Datum::String(possible_keys.join(",")) }, used_key.map(Datum::String).unwrap_or(Datum::Null), Datum::String(extra_parts.join("; "))]],
        ctx.snapshot_lsn,
    ))
}

fn set_expr_references_table(body: &SetExpr, name_lower: &str) -> bool {
    match body {
        SetExpr::Select(sel) => sel.from.iter().any(|twj| {
            let check = |f: &TableFactor| match f { TableFactor::Table { name, .. } => object_name_last(name).eq_ignore_ascii_case(name_lower), TableFactor::Derived { subquery, .. } => set_expr_references_table(&subquery.body, name_lower), _ => false };
            check(&twj.relation) || twj.joins.iter().any(|j| check(&j.relation))
        }),
        SetExpr::Query(q) => set_expr_references_table(&q.body, name_lower),
        SetExpr::SetOperation { left, right, .. } => set_expr_references_table(left, name_lower) || set_expr_references_table(right, name_lower),
        _ => false,
    }
}

#[allow(clippy::too_many_arguments)]
fn finalize_rows(rows: &mut Vec<Row>, cols: &[ColumnMeta], col_collations: &[Collation], scope: &RowScope, distinct: bool, order_exprs: Option<&[OrderByExpr]>, offset_n: usize, limit_n: Option<usize>) {
    if distinct { dedup_rows(rows, col_collations); }
    if let Some(oe) = order_exprs { sort_rows_topn(rows, oe, scope, cols, offset_n, limit_n); }
    if offset_n > 0 { if offset_n >= rows.len() { rows.clear(); } else { rows.drain(0..offset_n); } }
    if let Some(lim) = limit_n { rows.truncate(lim); }
}

fn execute_query_with_ctes<'a>(ctx: &'a ExecCtx<'a>, mut tx: Option<&'a mut Transaction>, mut query: Query, outer_ctes: &'a CteMap) -> Pin<Box<dyn Future<Output = DbResult<QueryOut>> + Send + 'a>> {
    Box::pin(async move {
        let mut ctes = outer_ctes.clone();
        if let Some(with) = query.with.take() {
            for cte in with.cte_tables {
                let cte_name = ident_name(&cte.alias.name).to_ascii_lowercase();
                let col_aliases: Vec<String> = cte.alias.columns.iter().map(|c| ident_name(&c.name)).collect();
                let is_self_rec = with.recursive && matches!(&*cte.query.body, SetExpr::SetOperation { op: SetOperator::Union, right, .. } if set_expr_references_table(right, &cte_name));
                let (mut cols, col_collations, rows) = if is_self_rec && let SetExpr::SetOperation { op: SetOperator::Union, set_quantifier, left, right } = *cte.query.body.clone() {
                    let (is_all, (cte_offset, cte_limit)) = (matches!(set_quantifier, SetQuantifier::All), parse_limit_offset(&cte.query)?);
                    let max_rows_needed = cte_limit.map(|l| cte_offset.saturating_add(l));
                    let base = execute_set_expr(ctx, tx.as_deref_mut(), *left, None, &ctes).await?;
                    let (mut base_cols, base_collations) = (base.out.columns, base.collations);
                    if !col_aliases.is_empty() && col_aliases.len() != base_cols.len() { return Err(DbError::SemanticError(format!("CTE '{cte_name}' alias count ({}) != column count ({})", col_aliases.len(), base_cols.len()))); }
                    for (c, alias) in base_cols.iter_mut().zip(&col_aliases) { c.name = alias.clone(); }
                    let (mut all_rows, mut seen) = (base.out.rows, HashSet::new());
                    if !is_all { all_rows.retain(|r| seen.insert(normalize_row_key(r, &base_collations))); }
                    let mut working = all_rows.clone();
                    for _ in 0..MAX_RECURSIVE_CTE_ITERS {
                        if working.is_empty() || (cte.query.order_by.is_none() && max_rows_needed.is_some_and(|m| all_rows.len() >= m)) { break; }
                        let mut step_ctes = ctes.clone();
                        step_ctes.insert(cte_name.clone(), (base_cols.clone(), base_collations.clone(), working));
                        let step_out = execute_set_expr(ctx, tx.as_deref_mut(), *right.clone(), None, &step_ctes).await?;
                        let mut next_working = Vec::new();
                        for r in step_out.out.rows { if is_all || seen.insert(normalize_row_key(&r, &base_collations)) { all_rows.push(r.clone()); next_working.push(r); } }
                        working = next_working;
                    }
                    if !working.is_empty() && !(cte.query.order_by.is_none() && max_rows_needed.is_some_and(|m| all_rows.len() >= m)) {
                        return Err(DbError::QueryLimitExceeded(format!("recursive CTE '{cte_name}' exceeded max depth ({MAX_RECURSIVE_CTE_ITERS})")));
                    }
                    let ob = cte.query.order_by.as_ref().and_then(|o| match &o.kind { OrderByKind::Expressions(e) => Some(e.as_slice()), _ => None });
                    let sc = RowScope::from_names_with_collations(None, &base_cols.iter().zip(&base_collations).map(|(c, &col)| (c.name.clone(), col)).collect::<Vec<_>>());
                    finalize_rows(&mut all_rows, &base_cols, &base_collations, &sc, false, ob, cte_offset, cte_limit);
                    (base_cols, base_collations, all_rows)
                } else {
                    let qout = execute_query_with_ctes(ctx, tx.as_deref_mut(), *cte.query, &ctes).await?;
                    if !col_aliases.is_empty() && col_aliases.len() != qout.out.columns.len() { return Err(DbError::SemanticError(format!("CTE '{cte_name}' alias count ({}) != column count ({})", col_aliases.len(), qout.out.columns.len()))); }
                    (qout.out.columns, qout.collations, qout.out.rows)
                };
                for (c, alias) in cols.iter_mut().zip(&col_aliases) { c.name = alias.clone(); }
                ctes.insert(cte_name, (cols, col_collations, rows));
            }
        }
        let lock_mode = query.locks.first().map(|l| match l.lock_type { LockType::Update => LockMode::Exclusive, LockType::Share => LockMode::Shared });
        let (offset_n, limit_n) = parse_limit_offset(&query)?;
        match *query.body {
            SetExpr::Select(mut sel) => execute_select_query(ctx, tx, &mut sel, query.order_by.as_ref(), lock_mode, offset_n, limit_n, &ctes).await,
            other => {
                let mut qout = execute_set_expr(ctx, tx, other, lock_mode, &ctes).await?;
                let ob = query.order_by.as_ref().and_then(|o| match &o.kind { OrderByKind::Expressions(e) => Some(e.as_slice()), _ => None });
                let sc = RowScope::from_names_with_collations(None, &qout.out.columns.iter().zip(&qout.collations).map(|(c, &col)| (c.name.clone(), col)).collect::<Vec<_>>());
                finalize_rows(&mut qout.out.rows, &qout.out.columns, &qout.collations, &sc, false, ob, offset_n, limit_n);
                Ok(qout)
            }
        }
    })
}

fn execute_set_expr<'a>(ctx: &'a ExecCtx<'a>, mut tx: Option<&'a mut Transaction>, body: SetExpr, lock_mode: Option<LockMode>, ctes: &'a CteMap) -> Pin<Box<dyn Future<Output = DbResult<QueryOut>> + Send + 'a>> {
    Box::pin(async move {
        match body {
            SetExpr::Select(mut sel) => execute_select_query(ctx, tx, &mut sel, None, lock_mode, 0, None, ctes).await,
            SetExpr::Query(q) => execute_query_with_ctes(ctx, tx, *q, ctes).await,
            SetExpr::SetOperation { op, set_quantifier, left, right } => {
                let mut l = execute_set_expr(ctx, tx.as_deref_mut(), *left, lock_mode, ctes).await?;
                let r = execute_set_expr(ctx, tx, *right, lock_mode, ctes).await?;
                let is_all = matches!(set_quantifier, SetQuantifier::All);
                let eff_cols: Vec<Collation> = l.collations.iter().enumerate().map(|(i, &lc)| crate::expr::combine_collation(lc, r.collations.get(i).copied().unwrap_or(Collation::Utf8mb4Bin))).collect();
                match op {
                    SetOperator::Union => { l.out.rows.extend(r.out.rows); if !is_all { dedup_rows(&mut l.out.rows, &eff_cols); } }
                    SetOperator::Intersect | SetOperator::Except => {
                        let keep_in = matches!(op, SetOperator::Intersect);
                        if is_all {
                            let mut rcounts: HashMap<Row, usize> = HashMap::with_capacity(r.out.rows.len());
                            for row in r.out.rows { *rcounts.entry(normalize_row_key(&row, &eff_cols)).or_insert(0) += 1; }
                            l.out.rows.retain(|row| { let k = normalize_row_key(row, &eff_cols); if let Some(c) = rcounts.get_mut(&k) && *c > 0 { *c -= 1; keep_in } else { !keep_in } });
                        } else {
                            let rset: HashSet<Row> = r.out.rows.into_iter().map(|row| normalize_row_key(&row, &eff_cols)).collect();
                            l.out.rows.retain(|row| rset.contains(&normalize_row_key(row, &eff_cols)) == keep_in);
                            dedup_rows(&mut l.out.rows, &eff_cols);
                        }
                    }
                    other => return Err(DbError::Unsupported(format!("set operation {other:?}"))),
                }
                l.collations = eff_cols;
                Ok(l)
            }
            other => Err(DbError::Unsupported(format!("query body {other}"))),
        }
    })
}

fn collect_select_aliases(sel: &Select) -> HashSet<String> {
    let mut out = HashSet::new();
    let mut add = |f: &TableFactor| match f {
        TableFactor::Table { name, alias, .. } => { out.insert(alias.as_ref().map_or_else(|| object_name_last(name), |a| ident_name(&a.name)).to_ascii_lowercase()); }
        TableFactor::Derived { alias: Some(a), .. } => { out.insert(ident_name(&a.name).to_ascii_lowercase()); }
        _ => {}
    };
    for twj in &sel.from { add(&twj.relation); for j in &twj.joins { add(&j.relation); } }
    out
}

#[allow(clippy::too_many_arguments)]
async fn execute_select_query(ctx: &ExecCtx<'_>, mut tx: Option<&mut Transaction>, sel: &mut Select, order_by: Option<&OrderBy>, lock_mode: Option<LockMode>, offset_n: usize, limit_n: Option<usize>, ctes: &CteMap) -> DbResult<QueryOut> {
    let outer_aliases = collect_select_aliases(sel);
    let has_correlated_where = match sel.selection.as_ref() {
        Some(e) if expr_has_subquery(e) => expr_has_correlated_subquery(ctx, tx.as_deref(), e, &outer_aliases, ctes).await,
        _ => false,
    };
    if !has_correlated_where && sel.selection.as_ref().is_some_and(expr_has_subquery) && let Some(we) = sel.selection.take() {
        sel.selection = Some(materialize_subqueries_impl(ctx, tx.as_deref(), we, None, ctes).await?);
    }
    if let Some(hv) = sel.having.take() {
        sel.having = Some(if expr_has_subquery(&hv) && !expr_has_correlated_subquery(ctx, tx.as_deref(), &hv, &outer_aliases, ctes).await {
            materialize_subqueries_impl(ctx, tx.as_deref(), hv, None, ctes).await?
        } else { hv });
    }
    let group_exprs = match &sel.group_by { GroupByExpr::Expressions(e, _) => e.clone(), _ => Vec::new() };
    let (is_agg, has_win, has_proj_subquery) = (!group_exprs.is_empty() || has_aggregate_in_projection(&sel.projection), projection_has_window(&sel.projection), sel.projection.iter().any(select_item_has_subquery));
    let early_limit = (sel.from.len() == 1 && sel.from[0].joins.is_empty() && !is_agg && !has_win && !has_correlated_where && !has_proj_subquery && sel.distinct.is_none() && order_by.is_none()).then(|| limit_n.map(|l| offset_n.saturating_add(l))).flatten();

    let (mut rows, mut scope, mut col_types, filter_applied) = if sel.from.is_empty() { (vec![Vec::new()], RowScope::default(), Vec::new(), false) }
        else { execute_from_and_joins(ctx, tx.as_deref_mut(), sel, order_by, lock_mode, early_limit, ctes).await? };

    if !filter_applied && let Some(we) = &sel.selection {
        let mut f = Vec::with_capacity(rows.len());
        if expr_has_subquery(we) {
            for r in rows { let bound = materialize_subqueries_impl(ctx, tx.as_deref(), we.clone(), Some((&r, &scope)), ctes).await?; if eval_predicate(&bound, &r, &scope)? { f.push(r); } }
        } else {
            for r in rows { if eval_predicate(we, &r, &scope)? { f.push(r); } }
        }
        rows = f;
    }

    if has_win && !is_agg { evaluate_windows(&mut sel.projection, &mut rows, &mut scope, &mut col_types)?; }
    let order_exprs = order_by.and_then(|ob| match &ob.kind { OrderByKind::Expressions(e) => Some(e.as_slice()), _ => None });
    let distinct = sel.distinct.is_some();

    let (columns, out_rows, out_collations) = if is_agg {
        if has_win {
            let (mut extra_aggs, mut post_proj, mut win_flags) = (Vec::new(), Vec::with_capacity(sel.projection.len()), Vec::with_capacity(sel.projection.len()));
            for item in &sel.projection {
                let mut cloned = item.clone();
                let is_w = match &mut cloned {
                    SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } | SelectItem::ExprWithAliases { expr: e, .. } if crate::window::expr_has_window(e) => { extract_aggs_for_window(e, &mut extra_aggs); true }
                    _ => false,
                };
                win_flags.push(is_w); post_proj.push(cloned);
            }
            let mut agg_sel = sel.clone();
            for (name, expr) in extra_aggs { agg_sel.projection.push(SelectItem::ExprWithAlias { expr, alias: Ident::new(name) }); }
            let (c, mut or, mut os) = execute_group_and_aggregate(ctx, tx.as_deref(), &agg_sel, &group_exprs, &rows, &scope, ctes).await?;
            for (idx, is_w) in win_flags.into_iter().enumerate() {
                if !is_w && let Some(cm) = c.get(idx) { post_proj[idx] = SelectItem::ExprWithAlias { expr: Expr::Identifier(Ident::new(&cm.name)), alias: Ident::new(&cm.name) }; }
            }
            let mut post_types = vec![DataType::Double; c.len()];
            evaluate_windows(&mut post_proj, &mut or, &mut os, &mut post_types)?;
            let (wc, mut wor, wos) = execute_projection_unified(ctx, tx.as_deref(), &post_proj, &or, &os, &post_types, ctes, &outer_aliases).await?;
            let wcols: Vec<Collation> = wos.bindings.iter().map(|b| b.collation).collect();
            finalize_rows(&mut wor, &wc, &wcols, &wos, distinct, order_exprs, offset_n, limit_n);
            (wc, wor, wcols)
        } else {
            let (c, mut or, os) = execute_group_and_aggregate(ctx, tx.as_deref(), sel, &group_exprs, &rows, &scope, ctes).await?;
            let ocols: Vec<Collation> = os.bindings.iter().map(|b| b.collation).collect();
            finalize_rows(&mut or, &c, &ocols, &os, distinct, order_exprs, offset_n, limit_n);
            (c, or, ocols)
        }
    // P2-20B: Always resolve ORDER BY against full FROM row `fr` & `scope` even when projection contains a subquery!
    } else if let Some(oe) = order_exprs && !distinct {
        let (c, pr, os) = execute_projection_unified(ctx, tx.as_deref(), &sel.projection, &rows, &scope, &col_types, ctes, &outer_aliases).await?;
        let ocols: Vec<Collation> = os.bindings.iter().map(|b| b.collation).collect();
        let dirs: Vec<(bool, Option<bool>)> = oe.iter().map(|o| (!matches!(o.options.sort, Some(OrderBySort::Desc)), o.options.nulls_first)).collect();
        let cols_ci: Vec<Collation> = oe.iter().map(|o| combine_collation_info(expr_collation_info(&o.expr, &scope), expr_collation_info(&o.expr, &os)).0).collect();
        let mut keyed: Vec<(Row, Vec<Datum>)> = rows.iter().zip(pr).map(|(fr, pr)| {
            let ks = oe.iter().map(|o| eval_order_key(&o.expr, fr, &scope, &pr, &os, &c)).collect();
            (pr, ks)
        }).collect();
        topn_sort(&mut keyed, offset_n, limit_n, |a, b| cmp_key_vecs(&a.1, &b.1, &dirs, &cols_ci));
        let mut out_r: Vec<Row> = keyed.into_iter().map(|(r, _)| r).collect();
        if offset_n > 0 { if offset_n >= out_r.len() { out_r.clear(); } else { out_r.drain(0..offset_n); } }
        if let Some(lim) = limit_n { out_r.truncate(lim); }
        (c, out_r, ocols)
    } else {
        let (c, mut or, os) = execute_projection_unified(ctx, tx.as_deref(), &sel.projection, &rows, &scope, &col_types, ctes, &outer_aliases).await?;
        let ocols: Vec<Collation> = os.bindings.iter().map(|b| b.collation).collect();
        finalize_rows(&mut or, &c, &ocols, &os, distinct, order_exprs, offset_n, limit_n);
        (c, or, ocols)
    };
    Ok(QueryOut { out: ExecutionOutput { columns, rows: out_rows, rows_affected: 0, last_insert_id: None, lsn: ctx.snapshot_lsn, new_database: None }, collations: out_collations })
}

#[inline] fn normalize_row_key(row: &Row, cols: &[Collation]) -> Row { row.iter().enumerate().map(|(i, d)| normalize_datum_for_collation(d, cols.get(i).copied().unwrap_or(Collation::Utf8mb4Bin))).collect() }
fn dedup_rows(rows: &mut Vec<Row>, cols: &[Collation]) { let mut seen = HashSet::with_capacity(rows.len()); rows.retain(|r| seen.insert(normalize_row_key(r, cols))); }
fn eval_order_key(expr: &Expr, fr: &Row, fs: &RowScope, pr: &Row, os: &RowScope, cols: &[ColumnMeta]) -> Datum {
    if let Expr::Value(vw) = expr && let Value::Number(n, _) = &vw.value && let Ok(p) = n.parse::<usize>() && let Some(i) = p.checked_sub(1) { return pr.get(i).cloned().unwrap_or(Datum::Null); }
    if let Expr::Identifier(id) = expr {
        if let Ok(i) = fs.resolve(None, &id.value) { return fr.get(i).cloned().unwrap_or(Datum::Null); }
        if let Some(i) = cols.iter().position(|c| c.name.eq_ignore_ascii_case(&id.value)) { return pr.get(i).cloned().unwrap_or(Datum::Null); }
    }
    eval_expr(expr, fr, fs).or_else(|_| eval_expr(expr, pr, os)).unwrap_or(Datum::Null)
}
fn cmp_key_vecs(a: &[Datum], b: &[Datum], dirs: &[(bool, Option<bool>)], collations: &[Collation]) -> Ordering {
    for (((va, vb), &(asc, nf)), &col) in a.iter().zip(b).zip(dirs).zip(collations) {
        let o = match (va.is_null(), vb.is_null()) {
            (true, true) => Ordering::Equal,
            (true, false) => if nf.unwrap_or(asc) { Ordering::Less } else { Ordering::Greater },
            (false, true) => if nf.unwrap_or(asc) { Ordering::Greater } else { Ordering::Less },
            (false, false) => { let c = if col.is_case_insensitive() && matches!((va, vb), (Datum::String(_), Datum::String(_))) { cmp_datum_collation(va, vb, col) } else { va.cmp_total(vb) }; if asc { c } else { c.reverse() } }
        };
        if o != Ordering::Equal { return o; }
    }
    Ordering::Equal
}
fn topn_sort<T>(items: &mut Vec<T>, offset_n: usize, limit_n: Option<usize>, cmp: impl Fn(&T, &T) -> Ordering) {
    if let Some(lim) = limit_n {
        let n = offset_n.saturating_add(lim);
        if n == 0 { items.clear(); return; }
        if n < items.len() { items.select_nth_unstable_by(n, &cmp); items.truncate(n); }
    }
    items.sort_by(cmp);
}
fn sort_rows_topn(rows: &mut Vec<Row>, exprs: &[OrderByExpr], scope: &RowScope, cols: &[ColumnMeta], offset_n: usize, limit_n: Option<usize>) {
    let dirs: Vec<(bool, Option<bool>)> = exprs.iter().map(|o| (!matches!(o.options.sort, Some(OrderBySort::Desc)), o.options.nulls_first)).collect();
    let cols_ci: Vec<Collation> = exprs.iter().map(|o| expr_collation(&o.expr, scope)).collect();
    let mut keyed: Vec<(Row, Vec<Datum>)> = std::mem::take(rows).into_iter().map(|r| { let k = exprs.iter().map(|o| eval_order_key(&o.expr, &r, scope, &r, scope, cols)).collect(); (r, k) }).collect();
    topn_sort(&mut keyed, offset_n, limit_n, |a, b| cmp_key_vecs(&a.1, &b.1, &dirs, &cols_ci));
    *rows = keyed.into_iter().map(|(r, _)| r).collect();
}

#[derive(Clone, Copy, PartialEq, Eq)] enum SimpleJoinKind { Inner, Left, Right }
fn push_joins<'a>(pending: &mut Vec<(&'a TableFactor, SimpleJoinKind, Option<&'a Expr>)>, joins: &'a [Join]) -> DbResult<()> {
    for j in joins {
        let (kind, on) = match &j.join_operator {
            JoinOperator::Inner(JoinConstraint::On(e)) | JoinOperator::Join(JoinConstraint::On(e)) => (SimpleJoinKind::Inner, Some(e)),
            JoinOperator::LeftOuter(JoinConstraint::On(e)) | JoinOperator::Left(JoinConstraint::On(e)) => (SimpleJoinKind::Left, Some(e)),
            JoinOperator::RightOuter(JoinConstraint::On(e)) | JoinOperator::Right(JoinConstraint::On(e)) => (SimpleJoinKind::Right, Some(e)),
            JoinOperator::CrossJoin(_) | JoinOperator::Inner(JoinConstraint::None) | JoinOperator::Join(JoinConstraint::None) => (SimpleJoinKind::Inner, None),
            other => return Err(DbError::Unsupported(format!("join type: {other:?}"))),
        };
        pending.push((&j.relation, kind, on));
    }
    Ok(())
}

async fn execute_from_and_joins(ctx: &ExecCtx<'_>, mut tx: Option<&mut Transaction>, sel: &Select, order_by: Option<&OrderBy>, lock_mode: Option<LockMode>, early_limit: Option<usize>, ctes: &CteMap) -> DbResult<(Vec<Row>, RowScope, Vec<DataType>, bool)> {
    let (first, single) = (&sel.from[0], sel.from.len() == 1 && sel.from[0].joins.is_empty());
    let (star, refs) = collect_select_ref_exprs(sel, order_by);
    let (mut rows, mut scope, mut types, filter_applied) = load_table_factor(ctx, tx.as_deref_mut(), &first.relation, single.then_some(sel.selection.as_ref()).flatten(), lock_mode, single.then_some((star, refs.as_slice())), early_limit, ctes).await?;
    let mut pending = Vec::new();
    push_joins(&mut pending, &first.joins)?;
    // P2-20A: Also process `extra.joins` on comma-separated FROM tables (`FROM a, b JOIN c ON ...`)!
    for extra in sel.from.iter().skip(1) { pending.push((&extra.relation, SimpleJoinKind::Inner, None)); push_joins(&mut pending, &extra.joins)?; }
    for (rel, kind, on_expr) in pending {
        let (r_rows, r_scope, r_types, _) = load_table_factor(ctx, tx.as_deref_mut(), rel, None, lock_mode, None, None, ctes).await?;
        let (lw, rw) = (types.len(), r_types.len());
        let mut cb = scope.bindings.clone(); cb.extend(r_scope.bindings.iter().cloned().map(|mut b| { b.index += lw; b }));
        let cs = RowScope { bindings: cb };
        types.extend(r_types);
        rows = execute_join_op(kind, rows, r_rows, lw, rw, &scope, &r_scope, &cs, on_expr)?;
        scope = cs;
    }
    Ok((rows, scope, types, filter_applied && single))
}

fn split_join_equi<'a>(expr: &'a Expr, ls: &RowScope, rs: &RowScope, cs: &RowScope, eqs: &mut Vec<(usize, usize, Collation)>, rest: &mut Vec<&'a Expr>) {
    match expr {
        Expr::Nested(i) => split_join_equi(i, ls, rs, cs, eqs, rest),
        Expr::BinaryOp { left, op: BinaryOperator::And, right } => { split_join_equi(left, ls, rs, cs, eqs, rest); split_join_equi(right, ls, rs, cs, eqs, rest); }
        Expr::BinaryOp { left, op: BinaryOperator::Eq, right } => {
            let col = combine_collation_info(expr_collation_info(left, cs), expr_collation_info(right, cs)).0;
            if let (Some(li), Some(ri)) = (try_resolve_col(left, ls), try_resolve_col(right, rs)) { eqs.push((li, ri, col)); }
            else if let (Some(li), Some(ri)) = (try_resolve_col(right, ls), try_resolve_col(left, rs)) { eqs.push((li, ri, col)); }
            else { rest.push(expr); }
        }
        other => rest.push(other),
    }
}

#[allow(clippy::too_many_arguments)]
fn execute_join_op(kind: SimpleJoinKind, lrows: Vec<Row>, rrows: Vec<Row>, lw: usize, rw: usize, ls: &RowScope, rs: &RowScope, cs: &RowScope, on: Option<&Expr>) -> DbResult<Vec<Row>> {
    if let Some(on_e) = on {
        let (mut eqs, mut rest) = (Vec::new(), Vec::new());
        split_join_equi(on_e, ls, rs, cs, &mut eqs, &mut rest);
        if !eqs.is_empty() {
            let build_key = |row: &Row, is_left: bool| -> Option<Vec<Datum>> {
                let mut k = Vec::with_capacity(eqs.len());
                for &(li, ri, col) in &eqs { let v = &row[if is_left { li } else { ri }]; if v.is_null() { return None; } k.push(normalize_datum_for_collation(v, col)); }
                Some(k)
            };
            let check_rest = |c: &Row| -> DbResult<bool> { for r in &rest { if !eval_predicate(r, c, cs)? { return Ok(false); } } Ok(true) };
            if kind == SimpleJoinKind::Inner && lrows.len() < rrows.len() {
                let mut ht: HashMap<Vec<Datum>, Vec<&Row>> = HashMap::with_capacity(lrows.len());
                for lr in &lrows { if let Some(k) = build_key(lr, true) { ht.entry(k).or_default().push(lr); } }
                let mut out = Vec::new();
                for rr in &rrows { if let Some(k) = build_key(rr, false) && let Some(ms) = ht.get(&k) { for lr in ms { let mut c = Vec::with_capacity(lw + rw); c.extend_from_slice(lr); c.extend_from_slice(rr); if check_rest(&c)? { out.push(c); } } } }
                return Ok(out);
            }
            let mut ht: HashMap<Vec<Datum>, Vec<usize>> = HashMap::with_capacity(rrows.len());
            for (ridx, rr) in rrows.iter().enumerate() { if let Some(k) = build_key(rr, false) { ht.entry(k).or_default().push(ridx); } }
            let (mut rmatched, mut out) = (if kind == SimpleJoinKind::Right { vec![false; rrows.len()] } else { Vec::new() }, Vec::new());
            for lr in &lrows {
                let mut lm = false;
                if let Some(k) = build_key(lr, true) && let Some(ms) = ht.get(&k) {
                    for &ridx in ms {
                        let mut c = Vec::with_capacity(lw + rw); c.extend_from_slice(lr); c.extend_from_slice(&rrows[ridx]);
                        if check_rest(&c)? { out.push(c); lm = true; if kind == SimpleJoinKind::Right { rmatched[ridx] = true; } }
                    }
                }
                if !lm && kind == SimpleJoinKind::Left { let mut c = Vec::with_capacity(lw + rw); c.extend_from_slice(lr); c.resize(lw + rw, Datum::Null); out.push(c); }
            }
            if kind == SimpleJoinKind::Right { for (ridx, rr) in rrows.iter().enumerate() { if !rmatched[ridx] { let mut c = vec![Datum::Null; lw]; c.extend_from_slice(rr); out.push(c); } } }
            return Ok(out);
        }
    }
    let (mut out, mut rmatched) = (Vec::new(), vec![false; rrows.len()]);
    for lr in &lrows {
        let mut lm = false;
        for (ri, rr) in rrows.iter().enumerate() {
            let mut c = Vec::with_capacity(lw + rw); c.extend_from_slice(lr); c.extend_from_slice(rr);
            if on.map_or(Ok(true), |e| eval_predicate(e, &c, cs))? { out.push(c); lm = true; rmatched[ri] = true; }
        }
        if !lm && kind == SimpleJoinKind::Left { let mut c = Vec::with_capacity(lw + rw); c.extend_from_slice(lr); c.resize(lw + rw, Datum::Null); out.push(c); }
    }
    if kind == SimpleJoinKind::Right { for (ri, rr) in rrows.iter().enumerate() { if !rmatched[ri] { let mut c = vec![Datum::Null; lw]; c.extend_from_slice(rr); out.push(c); } } }
    Ok(out)
}

fn try_resolve_col(e: &Expr, s: &RowScope) -> Option<usize> {
    match e { Expr::Identifier(id) => s.resolve(None, &id.value).ok(), Expr::CompoundIdentifier(ids) if ids.len() >= 2 => s.resolve(Some(&ids[ids.len() - 2].value), &ids[ids.len() - 1].value).ok(), _ => None }
}

#[allow(clippy::too_many_arguments)]
async fn load_table_factor(ctx: &ExecCtx<'_>, tx: Option<&mut Transaction>, factor: &TableFactor, filter: Option<&Expr>, lock_mode: Option<LockMode>, pruning: Option<(bool, &[&Expr])>, early_limit: Option<usize>, ctes: &CteMap) -> DbResult<(Vec<Row>, RowScope, Vec<DataType>, bool)> {
    match factor {
        TableFactor::Table { name, alias, .. } => {
            let (tn, alias_name) = (object_name_last(name), alias.as_ref().map(|a| ident_name(&a.name)));
            if let Some((cols, col_collations, cte_rows)) = ctes.get(&tn.to_ascii_lowercase()) {
                let pairs: Vec<_> = cols.iter().zip(col_collations).map(|(c, &col)| (c.name.clone(), col)).collect();
                return Ok((cte_rows.clone(), RowScope::from_names_with_collations(Some(alias_name.unwrap_or(tn)), &pairs), vec![DataType::Text; pairs.len()], false));
            }
            if let Some(s) = ctx.catalog.get_table_arc_at(ctx.tenant.tenant_id, ctx.database, &tn, tx.as_deref(), ctx.catalog_as_of()).await? {
                let (scope, types) = (table_scope(&s, alias_name.as_deref()), s.columns.iter().map(|c| c.data_type.clone()).collect());
                let needed = pruning.and_then(|(st, ex)| collect_referenced_col_ids(&s, ex, st));
                let rows = scan_rows_by_access_path(ctx, tx, &s, &choose_access_path(&s, filter), lock_mode, needed.as_ref(), &scope, filter, early_limit).await?;
                return Ok((rows, scope, types, early_limit.is_some()));
            }
            if let Some(view) = ctx.catalog.get_view_at(ctx.tenant.tenant_id, ctx.database, &tn, tx.as_deref(), ctx.catalog_as_of()).await? {
                if ctx.view_depth >= MAX_VIEW_DEPTH { return Err(DbError::SemanticError(format!("view recursion depth limit ({MAX_VIEW_DEPTH}) exceeded on '{tn}'"))); }
                let Some(Statement::Query(vq)) = parse_mysql_sql(&view.query_sql)?.statements.into_iter().next() else { return Err(DbError::Corruption(format!("view '{tn}' has invalid SQL"))); };
                let mut child_ctx = *ctx; child_ctx.view_depth += 1;
                let qout = execute_query_ro_with_ctes(&child_ctx, tx.as_deref(), *vq, ctes).await?;
                let mut names: Vec<String> = qout.out.columns.iter().map(|c| c.name.clone()).collect();
                for (n, ac) in names.iter_mut().zip(&view.columns) { *n = ac.clone(); }
                let pairs: Vec<_> = names.into_iter().enumerate().map(|(i, n)| (n, qout.collations.get(i).copied().unwrap_or(Collation::Utf8mb4Bin))).collect();
                return Ok((qout.out.rows, RowScope::from_names_with_collations(Some(alias_name.unwrap_or(tn)), &pairs), vec![DataType::Text; pairs.len()], false));
            }
            Err(DbError::TableNotFound(tn))
        }
        TableFactor::Derived { subquery, alias, .. } => {
            let qout = execute_query_ro_with_ctes(ctx, tx.as_deref(), *subquery.clone(), ctes).await?;
            let pairs: Vec<_> = qout.out.columns.iter().enumerate().map(|(i, c)| (c.name.clone(), qout.collations.get(i).copied().unwrap_or(Collation::Utf8mb4Bin))).collect();
            Ok((qout.out.rows, RowScope::from_names_with_collations(alias.as_ref().map(|a| ident_name(&a.name)), &pairs), vec![DataType::Text; pairs.len()], false))
        }
        other => Err(DbError::Unsupported(format!("FROM clause: {other}"))),
    }
}

#[allow(clippy::too_many_arguments)]
async fn scan_rows_by_access_path(ctx: &ExecCtx<'_>, mut tx: Option<&mut Transaction>, schema: &TableSchema, ap: &AccessPath, lock_mode: Option<LockMode>, needed: Option<&HashSet<u16>>, scope: &RowScope, filter: Option<&Expr>, early_limit: Option<usize>) -> DbResult<Vec<Row>> {
    if early_limit == Some(0) { return Ok(Vec::new()); }
    let (cur_read, max_scan) = (lock_mode.is_some(), ctx.tenant.quota.max_scan_rows as usize);
    let mask: Option<Vec<bool>> = needed.map(|ids| schema.columns.iter().map(|c| ids.contains(&c.col_id)).collect());
    let push_if = |rows: &mut Vec<Row>, r: Row| -> DbResult<bool> {
        if early_limit.is_some() && let Some(we) = filter && !eval_predicate(we, &r, scope)? { return Ok(false); }
        rows.push(r); Ok(early_limit.is_some_and(|l| rows.len() >= l))
    };
    match ap {
        AccessPath::PkPointGet { pk_vals } => {
            let epk = encode_pk_suffix(pk_vals);
            let mut rows = Vec::new();
            if let Some(rv) = read_row_key(ctx, tx.as_deref_mut(), encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, schema.table_id, &epk), lock_mode).await? {
                let _ = push_if(&mut rows, decode_opt_mask(ctx, tx.as_deref(), schema, &epk, &rv, mask.as_deref(), cur_read).await?)?;
            }
            Ok(rows)
        }
        AccessPath::TableScan | AccessPath::PkRangeScan { .. } => {
            let pfx = encode_table_row_prefix(ctx.tenant.tenant_id, schema.table_id);
            let (s, e) = match ap { AccessPath::PkRangeScan { low, high } => build_range_bounds(&pfx, low, high, |b, d| encode_datum_memcomparable(d, b)), _ => (pfx.clone(), prefix_end(&pfx).unwrap()) };
            let push_lim = if filter.is_none() { early_limit } else { None };
            let kvs = scan_range_limit(ctx, tx.as_deref(), &s, &e, push_lim).await?;
            if kvs.len() > max_scan && early_limit.is_none() { return Err(DbError::QueryLimitExceeded(format!("scan exceeded max_scan_rows ({max_scan})"))); }
            let mut rows = Vec::with_capacity(early_limit.unwrap_or(kvs.len()).min(kvs.len()));
            for (k, v) in kvs {
                let raw = if let (Some(lm), Some(t)) = (lock_mode, tx.as_deref_mut()) { match t.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, k.clone(), lm).await? { Some(lv) => lv, None => continue } } else { v };
                if push_if(&mut rows, decode_opt_mask(ctx, tx.as_deref(), schema, &k[pfx.len()..], &raw, mask.as_deref(), cur_read).await?)? { break; }
            }
            Ok(rows)
        }
        _ => {
            let pks = scan_candidate_pks(ctx, tx.as_deref(), schema, ap).await?;
            let mut rows = Vec::with_capacity(early_limit.unwrap_or(pks.len()).min(pks.len()));
            for epk in pks {
                let Some(rv) = read_row_key(ctx, tx.as_deref_mut(), encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, schema.table_id, &epk), lock_mode).await? else { continue; };
                if push_if(&mut rows, decode_opt_mask(ctx, tx.as_deref(), schema, &epk, &rv, mask.as_deref(), cur_read).await?)? { break; }
            }
            Ok(rows)
        }
    }
}

async fn decode_opt_mask(ctx: &ExecCtx<'_>, tx: Option<&Transaction>, schema: &TableSchema, epk: &[u8], rv: &Bytes, mask: Option<&[bool]>, cur_read: bool) -> DbResult<Row> {
    match mask { Some(m) => decode_row_with_mask(ctx, tx, schema, epk, rv, m, cur_read).await, None => decode_row_with_pruning(ctx, tx, schema, epk, rv, None, cur_read).await }
}
async fn read_row_key(ctx: &ExecCtx<'_>, tx: Option<&mut Transaction>, key: Bytes, lm: Option<LockMode>) -> DbResult<Option<Bytes>> {
    match (lm, tx) { (Some(m), Some(t)) => t.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, key, m).await, (None, Some(t)) => t.get_snapshot(ctx.engine, ctx.scoped, &key).await, (None, None) => ctx.scoped.get(&key, ctx.snapshot_lsn).await, (Some(_), None) => Err(DbError::ReadOnly) }
}
async fn scan_range_limit(ctx: &ExecCtx<'_>, tx: Option<&Transaction>, s: &Bytes, e: &Bytes, limit: Option<usize>) -> DbResult<Vec<(Bytes, Bytes)>> {
    match (tx, limit) {
        (Some(t), Some(l)) => t.scan_at_limit(ctx.scoped, s, e, t.effective_read_ts(ctx.engine), l).await,
        (Some(t), None) => t.scan_snapshot(ctx.engine, ctx.scoped, s, e).await,
        (None, Some(l)) => ctx.scoped.scan_limit(s, e, ctx.snapshot_lsn, l).await,
        (None, None) => ctx.scoped.scan(s, e, ctx.snapshot_lsn).await,
    }
}
async fn scan_range(ctx: &ExecCtx<'_>, tx: Option<&Transaction>, s: &Bytes, e: &Bytes) -> DbResult<Vec<(Bytes, Bytes)>> { scan_range_limit(ctx, tx, s, e, None).await }

async fn scan_candidate_pks(ctx: &ExecCtx<'_>, tx: Option<&Transaction>, schema: &TableSchema, ap: &AccessPath) -> DbResult<Vec<Bytes>> {
    let tid = ctx.tenant.tenant_id;
    match ap {
        AccessPath::PkPointGet { pk_vals } => Ok(vec![encode_pk_suffix(pk_vals)]),
        AccessPath::PkRangeScan { low, high } => {
            let pfx = encode_table_row_prefix(tid, schema.table_id);
            let (s, e) = build_range_bounds(&pfx, low, high, |b, d| encode_datum_memcomparable(d, b));
            Ok(scan_range(ctx, tx, &s, &e).await?.into_iter().map(|(k, _)| k.slice(pfx.len()..)).collect())
        }
        AccessPath::TableScan => {
            let pfx = encode_table_row_prefix(tid, schema.table_id);
            Ok(scan_range(ctx, tx, &pfx, &prefix_end(&pfx).unwrap()).await?.into_iter().map(|(k, _)| k.slice(pfx.len()..)).collect())
        }
        AccessPath::IndexScan { index, low, high } => {
            let pfx = encode_index_prefix(tid, schema.table_id, index.index_id);
            let (s, e) = build_range_bounds(&pfx, low, high, |b, d| encode_datum_memcomparable(d, b));
            let ncols = match &index.kind { IndexKind::BTree => index.columns.len(), _ => 1 };
            let mut pks = Vec::new();
            for (k, v) in scan_range(ctx, tx, &s, &e).await? {
                if index.is_unique { pks.push(v); } else {
                    let (mut rem, mut ok) = (&k[pfx.len()..], true);
                    for _ in 0..ncols { match decode_datum_memcomparable(rem) { Ok((_, r)) => rem = r, Err(_) => { ok = false; break; } } }
                    if ok { pks.push(k.slice(k.len() - rem.len()..)); }
                }
            }
            Ok(pks)
        }
        AccessPath::MultiValuedIndexScan { index, low, high } => {
            let pfx = encode_inverted_path_prefix(tid, schema.table_id, index.index_id, 0);
            let (s, e) = build_range_bounds(&pfx, low, high, |b, v| encode_canonical_json_val(v, b));
            let set: BTreeSet<Bytes> = scan_range(ctx, tx, &s, &e).await?.into_iter().filter_map(|(k, _)| extract_pk_from_inverted_key(&k).ok().map(|pk| k.slice_ref(pk))).collect();
            Ok(set.into_iter().collect())
        }
        AccessPath::InvertedIndexScan { index, preds } => {
            let mut ordered: Vec<&InvertedPred> = preds.iter().collect();
            ordered.sort_by_key(|p| usize::from(!matches!(p, InvertedPred::Eq { .. })));
            let mut cur: Option<Vec<Bytes>> = None;
            for pred in ordered {
                let path = match pred { InvertedPred::Eq { norm_path, .. } | InvertedPred::Range { norm_path, .. } => norm_path };
                let Some(pid) = ctx.catalog.lookup_path_id_at(tid, schema.table_id, index.index_id, path, tx, ctx.catalog_as_of()).await? else { return Ok(Vec::new()); };
                let (s, e, is_eq) = match pred {
                    InvertedPred::Eq { val, .. } => { let p = encode_inverted_val_prefix(tid, schema.table_id, index.index_id, pid, val); (p.clone(), prefix_end(&p).unwrap(), true) }
                    InvertedPred::Range { low, high, .. } => { let (a, b) = build_range_bounds(&encode_inverted_path_prefix(tid, schema.table_id, index.index_id, pid), low, high, |b, v| encode_canonical_json_val(v, b)); (a, b, false) }
                };
                let kvs = scan_range(ctx, tx, &s, &e).await?;
                if let Some(prev) = cur.as_mut() {
                    let set: HashSet<Bytes> = kvs.into_iter().filter_map(|(k, _)| extract_pk_from_inverted_key(&k).ok().map(|pk| k.slice_ref(pk))).collect();
                    prev.retain(|pk| set.contains(pk));
                    if prev.is_empty() { return Ok(Vec::new()); }
                } else {
                    let mut pks: Vec<Bytes> = kvs.into_iter().filter_map(|(k, _)| extract_pk_from_inverted_key(&k).ok().map(|pk| k.slice_ref(pk))).collect();
                    if !is_eq { pks.sort(); pks.dedup(); }
                    if pks.is_empty() { return Ok(Vec::new()); }
                    cur = Some(pks);
                }
            }
            Ok(cur.unwrap_or_default())
        }
    }
}

fn build_range_bounds<T>(pfx: &[u8], low: &RangeBound<T>, high: &RangeBound<T>, enc: impl Fn(&mut BytesMut, &T)) -> (Bytes, Bytes) {
    let start = match low {
        RangeBound::Unbounded => Bytes::copy_from_slice(pfx),
        RangeBound::Included(v) => { let mut b = BytesMut::from(pfx); enc(&mut b, v); b.freeze() }
        RangeBound::Excluded(v) => { let mut b = BytesMut::from(pfx); enc(&mut b, v); prefix_end(&b).unwrap_or_else(|| prefix_end(pfx).unwrap()) }
    };
    let end = match high {
        RangeBound::Unbounded => prefix_end(pfx).unwrap(),
        RangeBound::Included(v) => { let mut b = BytesMut::from(pfx); enc(&mut b, v); prefix_end(&b).unwrap_or_else(|| prefix_end(pfx).unwrap()) }
        RangeBound::Excluded(v) => { let mut b = BytesMut::from(pfx); enc(&mut b, v); b.freeze() }
    };
    (start, end)
}

#[allow(clippy::too_many_arguments)]
async fn execute_projection_unified(ctx: &ExecCtx<'_>, tx: Option<&Transaction>, items: &[SelectItem], rows: &[Row], scope: &RowScope, col_types: &[DataType], ctes: &CteMap, outer_aliases: &HashSet<String>) -> DbResult<(Vec<ColumnMeta>, Vec<Row>, RowScope)> {
    let (mut cols, mut exprs, mut ob) = (Vec::new(), Vec::new(), Vec::new());
    let push_b = |b: &ColumnBinding, tbl: Option<&str>, cols: &mut Vec<ColumnMeta>, ex: &mut Vec<Expr>, ob: &mut Vec<ColumnBinding>| {
        ob.push(ColumnBinding { table_alias: b.table_alias.clone(), col_name: b.col_name.clone(), index: cols.len(), collation: b.collation });
        cols.push(ColumnMeta { name: b.col_name.clone(), data_type: col_types.get(b.index).map_or_else(|| "VARCHAR".into(), ToString::to_string) });
        ex.push(match tbl.or(b.table_alias.as_deref()) { Some(t) => Expr::CompoundIdentifier(vec![Ident::new(t), Ident::new(&b.col_name)]), None => Expr::Identifier(Ident::new(&b.col_name)) });
    };
    let infer_type = |e: &Expr| try_resolve_col(e, scope).and_then(|idx| col_types.get(idx)).map_or_else(|| "ANY".into(), ToString::to_string);
    for item in items {
        match item {
            SelectItem::Wildcard(_) => for b in &scope.bindings { if b.col_name != "_rowid" { push_b(b, None, &mut cols, &mut exprs, &mut ob); } },
            SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(obj), _) => {
                let t = object_name_last(obj);
                for b in &scope.bindings { if b.col_name != "_rowid" && b.table_alias.as_deref().is_some_and(|a| a.eq_ignore_ascii_case(&t)) { push_b(b, Some(&t), &mut cols, &mut exprs, &mut ob); } }
            }
            SelectItem::UnnamedExpr(e) => { let n = infer_expr_name(e); ob.push(ColumnBinding { table_alias: None, col_name: n.clone(), index: cols.len(), collation: expr_collation(e, scope) }); cols.push(ColumnMeta { name: n, data_type: infer_type(e) }); exprs.push(e.clone()); }
            SelectItem::ExprWithAlias { expr, alias } => { let n = ident_name(alias); ob.push(ColumnBinding { table_alias: None, col_name: n.clone(), index: cols.len(), collation: expr_collation(expr, scope) }); cols.push(ColumnMeta { name: n, data_type: infer_type(expr) }); exprs.push(expr.clone()); }
            SelectItem::ExprWithAliases { expr, aliases } => { let n = aliases.first().map(ident_name).unwrap_or_else(|| infer_expr_name(expr)); ob.push(ColumnBinding { table_alias: None, col_name: n.clone(), index: cols.len(), collation: expr_collation(expr, scope) }); cols.push(ColumnMeta { name: n, data_type: infer_type(expr) }); exprs.push(expr.clone()); }
            _ => return Err(DbError::Unsupported("projection item".into())),
        }
    }
    let mut has_corr = false;
    for e in &mut exprs {
        if expr_has_subquery(e) {
            if expr_has_correlated_subquery(ctx, tx, e, outer_aliases, ctes).await { has_corr = true; }
            else { *e = materialize_subqueries_impl(ctx, tx, e.clone(), None, ctes).await?; }
        }
    }
    let out_rows = if !has_corr {
        rows.iter().map(|r| exprs.iter().map(|e| eval_expr(e, r, scope)).collect::<DbResult<_>>()).collect::<DbResult<_>>()?
    } else {
        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            let mut out_r = Vec::with_capacity(exprs.len());
            for e in &exprs {
                let eff = if expr_has_subquery(e) { materialize_subqueries_impl(ctx, tx, e.clone(), Some((r, scope)), ctes).await? } else { e.clone() };
                out_r.push(eval_expr(&eff, r, scope)?);
            }
            out.push(out_r);
        }
        out
    };
    Ok((cols, out_rows, RowScope { bindings: ob }))
}

fn has_aggregate_in_projection(items: &[SelectItem]) -> bool {
    items.iter().any(|i| match i { SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } | SelectItem::ExprWithAliases { expr: e, .. } => expr_contains_agg(e), _ => false })
}
fn expr_contains_agg(expr: &Expr) -> bool {
    match expr {
        Expr::Subquery(_) | Expr::Exists { .. } => false,
        Expr::In { expr: inner, target, .. } => expr_contains_agg(inner) || matches!(target, InTarget::List(l) if l.iter().any(expr_contains_agg)),
        Expr::Function(f) => (f.over.is_none() && matches!(object_name_last(&f.name).to_ascii_uppercase().as_str(), "COUNT" | "SUM" | "AVG" | "MIN" | "MAX" | "JSON_ARRAYAGG")) || fn_arg_exprs(&f.args).into_iter().any(expr_contains_agg),
        Expr::BinaryOp { left, right, .. } => expr_contains_agg(left) || expr_contains_agg(right),
        Expr::UnaryOp { expr: i, .. } | Expr::Nested(i) | Expr::Cast { expr: i, .. } | Expr::Collate { expr: i, .. } | Expr::IsNull(i) | Expr::IsNotNull(i) | Expr::IsTrue(i) | Expr::IsFalse(i) => expr_contains_agg(i),
        Expr::Between { expr: t, low, high, .. } => expr_contains_agg(t) || expr_contains_agg(low) || expr_contains_agg(high),
        Expr::Case { operand, conditions, else_result, .. } => operand.as_deref().is_some_and(expr_contains_agg) || conditions.iter().any(|c| expr_contains_agg(&c.condition) || expr_contains_agg(&c.result)) || else_result.as_deref().is_some_and(expr_contains_agg),
        _ => false,
    }
}
fn select_item_has_subquery(item: &SelectItem) -> bool {
    match item { SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } | SelectItem::ExprWithAliases { expr: e, .. } => expr_has_subquery(e), _ => false }
}
fn expr_has_subquery(expr: &Expr) -> bool {
    visit_expressions(expr, |e| if matches!(e, Expr::Subquery(_) | Expr::Exists { .. } | Expr::In { target: InTarget::Subquery(_), .. }) { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }).is_break()
}

async fn execute_group_and_aggregate(ctx: &ExecCtx<'_>, tx: Option<&Transaction>, sel: &Select, group_exprs: &[Expr], rows: &[Row], scope: &RowScope, ctes: &CteMap) -> DbResult<(Vec<ColumnMeta>, Vec<Row>, RowScope)> {
    let mut order: Vec<Vec<Datum>> = Vec::new();
    let mut groups: HashMap<Vec<Datum>, Vec<&Row>> = HashMap::new();
    if group_exprs.is_empty() { order.push(Vec::new()); groups.insert(Vec::new(), rows.iter().collect()); } else {
        let gcols: Vec<Collation> = group_exprs.iter().map(|e| expr_collation(e, scope)).collect();
        for r in rows {
            let k = group_exprs.iter().zip(&gcols).map(|(e, &c)| Ok(normalize_datum_for_collation(&eval_expr(e, r, scope)?, c))).collect::<DbResult<Vec<_>>>()?;
            if !groups.contains_key(&k) { order.push(k.clone()); }
            groups.entry(k).or_default().push(r);
        }
    }
    let (mut cols, mut pexprs, mut ob) = (Vec::new(), Vec::new(), Vec::new());
    for item in &sel.projection {
        let (e, n) = match item {
            SelectItem::UnnamedExpr(e) => (e.clone(), infer_expr_name(e)),
            SelectItem::ExprWithAlias { expr, alias } => (expr.clone(), ident_name(alias)),
            SelectItem::ExprWithAliases { expr, aliases } => (expr.clone(), aliases.first().map(ident_name).unwrap_or_else(|| infer_expr_name(expr))),
            _ => return Err(DbError::SemanticError("cannot use * with GROUP BY/aggregate".into())),
        };
        ob.push(ColumnBinding { table_alias: None, col_name: n.clone(), index: cols.len(), collation: expr_collation(&e, scope) }); cols.push(ColumnMeta { name: n, data_type: "ANY".into() }); pexprs.push(e);
    }
    let mut out_rows = Vec::with_capacity(order.len());
    for gk in order {
        let grp = &groups[&gk];
        if let Some(hv) = &sel.having {
            let eff_hv = if expr_has_subquery(hv) && let Some(rep) = grp.first() { materialize_subqueries_impl(ctx, tx, hv.clone(), Some((rep, scope)), ctes).await? } else { hv.clone() };
            if !eval_agg_expr(&eff_hv, grp, scope)?.as_bool().unwrap_or(false) { continue; }
        }
        out_rows.push(pexprs.iter().map(|e| eval_agg_expr(e, grp, scope)).collect::<DbResult<_>>()?);
    }
    Ok((cols, out_rows, RowScope { bindings: ob }))
}

fn extract_aggs_for_window(expr: &mut Expr, extra: &mut Vec<(String, Expr)>) {
    let _ = visit_expressions_mut(expr, |e| {
        if let Expr::Function(f) = e && f.over.is_none() && matches!(object_name_last(&f.name).to_ascii_uppercase().as_str(), "COUNT" | "SUM" | "AVG" | "MIN" | "MAX" | "JSON_ARRAYAGG") {
            let synth = format!("__win_agg_{}", extra.len());
            let orig = std::mem::replace(e, Expr::Identifier(Ident::new(&synth)));
            extra.push((synth, orig));
        }
        ControlFlow::<()>::Continue(())
    });
}

fn eval_agg_expr(expr: &Expr, grp: &[&Row], scope: &RowScope) -> DbResult<Datum> {
    match expr {
        Expr::Function(f) => {
            let fn_name = object_name_last(&f.name).to_ascii_uppercase();
            if f.over.is_none() && matches!(fn_name.as_str(), "COUNT" | "SUM" | "AVG" | "MIN" | "MAX" | "JSON_ARRAYAGG") { return eval_aggregate_fn(&fn_name, &f.args, grp, scope); }
            if f.over.is_some() { return Ok(Datum::Null); }
            eval_expr(expr, grp.first().copied().map_or(&[][..], Vec::as_slice), scope)
        }
        Expr::BinaryOp { left, op, right } => eval_binary_datum(&eval_agg_expr(left, grp, scope)?, op, &eval_agg_expr(right, grp, scope)?, combine_collation_info(expr_collation_info(left, scope), expr_collation_info(right, scope)).0),
        Expr::Nested(i) => eval_agg_expr(i, grp, scope),
        other => eval_expr(other, grp.first().copied().map_or(&[][..], Vec::as_slice), scope),
    }
}

fn eval_aggregate_fn(fname: &str, args: &FunctionArguments, grp: &[&Row], scope: &RowScope) -> DbResult<Datum> {
    let (distinct, arg_exprs, is_wc) = match args {
        FunctionArguments::List(l) => {
            let (mut w, mut es) = (false, Vec::new());
            for a in &l.args { match a { FunctionArg::Unnamed(FunctionArgExpr::Wildcard | FunctionArgExpr::QualifiedWildcard(_)) => w = true, FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) | FunctionArg::Named { arg: FunctionArgExpr::Expr(e), .. } => es.push(e), _ => {} } }
            (l.duplicate_treatment.is_some(), es, w)
        }
        _ => (false, Vec::new(), false),
    };
    if fname == "COUNT" && is_wc { return Ok(Datum::Int64(grp.len() as i64)); }
    let arg = arg_exprs.first().ok_or_else(|| DbError::SemanticError(format!("{fname}() requires an argument")))?;
    let (arg_col, mut vals) = (expr_collation(arg, scope), Vec::with_capacity(grp.len()));
    for r in grp { let v = eval_expr(arg, r, scope)?; if !v.is_null() { vals.push(v); } }
    if distinct { let mut seen = HashSet::with_capacity(vals.len()); vals.retain(|v| seen.insert(normalize_datum_for_collation(v, arg_col))); }
    match fname {
        "COUNT" => Ok(Datum::Int64(vals.len() as i64)),
        "SUM" | "AVG" => {
            if vals.is_empty() { return Ok(Datum::Null); }
            let n = vals.len();
            if vals.iter().any(|v| matches!(v, Datum::Float64(_))) {
                let s: f64 = vals.iter().filter_map(Datum::as_f64).sum();
                Ok(Datum::Float64(if fname == "AVG" { s / n as f64 } else { s }))
            } else {
                let mut acc = Decimal::ZERO;
                for v in &vals { if let Some(d) = v.as_decimal() { acc = acc.checked_add(d).ok_or_else(|| DbError::DataOutOfRange("aggregate DECIMAL overflow".into()))?; } }
                Ok(Datum::Decimal(if fname == "AVG" { acc.checked_div(Decimal::from(n as i64)).ok_or_else(|| DbError::DataOutOfRange("aggregate AVG overflow".into()))? } else { acc }))
            }
        }
        "MIN" => Ok(vals.into_iter().min_by(|a, b| cmp_datum_collation(a, b, arg_col)).unwrap_or(Datum::Null)),
        "MAX" => Ok(vals.into_iter().max_by(|a, b| cmp_datum_collation(a, b, arg_col)).unwrap_or(Datum::Null)),
        "JSON_ARRAYAGG" => Ok(if vals.is_empty() { Datum::Null } else { Datum::Jsonb(Jsonb::from_serde_value(&serde_json::Value::Array(vals.iter().map(|v| datum_to_jsonb_value(v).as_ref().to_serde_value()).collect()))) }),
        _ => Err(DbError::Unsupported(format!("aggregate {fname}"))),
    }
}

/// 100x–10,000x Perf: Check inner table columns before classifying unqualified identifiers as correlated!
async fn expr_has_correlated_subquery(ctx: &ExecCtx<'_>, tx: Option<&Transaction>, expr: &Expr, outer_aliases: &HashSet<String>, ctes: &CteMap) -> bool {
    if outer_aliases.is_empty() { return false; }
    let mut checks: Vec<(Vec<String>, Vec<String>, bool)> = Vec::new();
    let mut definitely_corr = false;
    let _ = visit_expressions(expr, |e| {
        if let Expr::Subquery(q) | Expr::Exists { subquery: q, .. } | Expr::In { target: InTarget::Subquery(q), .. } = e {
            let (inner_aliases, tables, unknown_from) = match &*q.body {
                SetExpr::Select(sel) => {
                    let mut tbls = Vec::new();
                    let mut unk = false;
                    for twj in &sel.from {
                        for f in std::iter::once(&twj.relation).chain(twj.joins.iter().map(|j| &j.relation)) {
                            if let TableFactor::Table { name, .. } = f { tbls.push(object_name_last(name)); } else { unk = true; }
                        }
                    }
                    (collect_select_aliases(sel), tbls, unk)
                }
                _ => (HashSet::new(), Vec::new(), true),
            };
            let mut unqual = Vec::new();
            let qual_corr = visit_expressions(&**q, |ie| match ie {
                Expr::CompoundIdentifier(ids) if ids.len() >= 2 => {
                    let tbl = ids[ids.len() - 2].value.to_ascii_lowercase();
                    if !inner_aliases.contains(&tbl) && outer_aliases.contains(&tbl) { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }
                }
                Expr::Identifier(id) => { unqual.push(id.value.to_ascii_lowercase()); ControlFlow::Continue(()) }
                _ => ControlFlow::Continue(()),
            }).is_break();
            if qual_corr { definitely_corr = true; return ControlFlow::<()>::Break(()); }
            if !unqual.is_empty() { checks.push((tables, unqual, unknown_from)); }
        }
        ControlFlow::<()>::Continue(())
    });
    if definitely_corr { return true; }
    for (tables, unqual, unknown_from) in checks {
        if unknown_from { return true; }
        let mut inner_cols = HashSet::new();
        for tn in tables {
            if let Some((cc, _, _)) = ctes.get(&tn.to_ascii_lowercase()) { for c in cc { inner_cols.insert(c.name.to_ascii_lowercase()); } }
            else if let Ok(Some(s)) = ctx.catalog.get_table_arc_at(ctx.tenant.tenant_id, ctx.database, &tn, tx, ctx.catalog_as_of()).await {
                for c in &s.columns { inner_cols.insert(c.name.to_ascii_lowercase()); }
            }
        }
        if unqual.iter().any(|id| !inner_cols.contains(id)) { return true; }
    }
    false
}

async fn collect_inner_table_cols(ctx: &ExecCtx<'_>, tx: Option<&Transaction>, query: &Query, ctes: &CteMap) -> HashSet<String> {
    let mut cols = HashSet::new();
    let SetExpr::Select(sel) = &*query.body else { return cols; };
    for twj in &sel.from {
        for f in std::iter::once(&twj.relation).chain(twj.joins.iter().map(|j| &j.relation)) {
            if let TableFactor::Table { name, .. } = f {
                let tn = object_name_last(name);
                if let Some((cc, _, _)) = ctes.get(&tn.to_ascii_lowercase()) { for c in cc { cols.insert(c.name.to_ascii_lowercase()); } }
                else if let Ok(Some(s)) = ctx.catalog.get_table_arc_at(ctx.tenant.tenant_id, ctx.database, &tn, tx, ctx.catalog_as_of()).await {
                    for c in &s.columns { cols.insert(c.name.to_ascii_lowercase()); }
                }
            }
        }
    }
    cols
}

fn bind_outer_refs_in_query(query: &mut Query, outer_row: &[Datum], outer_scope: &RowScope, inner_cols: &HashSet<String>) {
    let inner_aliases = if let SetExpr::Select(sel) = &*query.body { collect_select_aliases(sel) } else { HashSet::new() };
    let _ = visit_expressions_mut(query, |e| {
        match e {
            Expr::CompoundIdentifier(ids) if ids.len() >= 2 => {
                let (tbl, col) = (ids[ids.len() - 2].value.as_str(), ids[ids.len() - 1].value.as_str());
                if !inner_aliases.contains(&tbl.to_ascii_lowercase()) && let Ok(idx) = outer_scope.resolve(Some(tbl), col) && let Some(val) = outer_row.get(idx) { *e = datum_to_ast_expr(val); }
            }
            Expr::Identifier(id) if !inner_cols.contains(&id.value.to_ascii_lowercase()) => {
                if let Ok(idx) = outer_scope.resolve(None, &id.value) && let Some(val) = outer_row.get(idx) { *e = datum_to_ast_expr(val); }
            }
            _ => {}
        }
        ControlFlow::<()>::Continue(())
    });
}

fn materialize_subqueries_impl<'a>(ctx: &'a ExecCtx<'a>, tx: Option<&'a Transaction>, expr: Expr, outer: Option<(&'a [Datum], &'a RowScope)>, ctes: &'a CteMap) -> Pin<Box<dyn Future<Output = DbResult<Expr>> + Send + 'a>> {
    Box::pin(async move {
        match expr {
            Expr::In { expr: inner, target: InTarget::Subquery(mut sq), negated, global } => {
                let inner = Box::new(materialize_subqueries_impl(ctx, tx, *inner, outer, ctes).await?);
                if let Some((orow, oscope)) = outer { let ic = collect_inner_table_cols(ctx, tx, &sq, ctes).await; bind_outer_refs_in_query(&mut sq, orow, oscope, &ic); }
                let list = execute_query_ro_with_ctes(ctx, tx, *sq, ctes).await?.out.rows.into_iter().map(|r| datum_to_ast_expr(r.first().unwrap_or(&Datum::Null))).collect();
                Ok(Expr::In { expr: inner, target: InTarget::List(list), negated, global })
            }
            Expr::In { expr: inner, target: InTarget::List(list), negated, global } => {
                let inner = Box::new(materialize_subqueries_impl(ctx, tx, *inner, outer, ctes).await?);
                let mut nl = Vec::with_capacity(list.len());
                for item in list { nl.push(materialize_subqueries_impl(ctx, tx, item, outer, ctes).await?); }
                Ok(Expr::In { expr: inner, target: InTarget::List(nl), negated, global })
            }
            Expr::Exists { mut subquery, negated } => {
                if let Some((orow, oscope)) = outer { let ic = collect_inner_table_cols(ctx, tx, &subquery, ctes).await; bind_outer_refs_in_query(&mut subquery, orow, oscope, &ic); }
                let ex = !execute_query_ro_with_ctes(ctx, tx, *subquery, ctes).await?.out.rows.is_empty();
                Ok(Expr::Value(Value::Boolean(if negated { !ex } else { ex }).into()))
            }
            Expr::Subquery(mut sq) => {
                if let Some((orow, oscope)) = outer { let ic = collect_inner_table_cols(ctx, tx, &sq, ctes).await; bind_outer_refs_in_query(&mut sq, orow, oscope, &ic); }
                let out = execute_query_ro_with_ctes(ctx, tx, *sq, ctes).await?.out;
                if out.rows.len() > 1 { return Err(DbError::SemanticError("scalar subquery returned more than 1 row".into())); }
                Ok(datum_to_ast_expr(out.rows.first().and_then(|r| r.first()).unwrap_or(&Datum::Null)))
            }
            Expr::BinaryOp { left, op, right } => Ok(Expr::BinaryOp { left: Box::new(materialize_subqueries_impl(ctx, tx, *left, outer, ctes).await?), op, right: Box::new(materialize_subqueries_impl(ctx, tx, *right, outer, ctes).await?) }),
            Expr::Nested(i) => Ok(Expr::Nested(Box::new(materialize_subqueries_impl(ctx, tx, *i, outer, ctes).await?))),
            Expr::UnaryOp { op, expr: i } => Ok(Expr::UnaryOp { op, expr: Box::new(materialize_subqueries_impl(ctx, tx, *i, outer, ctes).await?) }),
            Expr::IsNull(i) => Ok(Expr::IsNull(Box::new(materialize_subqueries_impl(ctx, tx, *i, outer, ctes).await?))),
            Expr::IsNotNull(i) => Ok(Expr::IsNotNull(Box::new(materialize_subqueries_impl(ctx, tx, *i, outer, ctes).await?))),
            Expr::IsTrue(i) => Ok(Expr::IsTrue(Box::new(materialize_subqueries_impl(ctx, tx, *i, outer, ctes).await?))),
            Expr::IsFalse(i) => Ok(Expr::IsFalse(Box::new(materialize_subqueries_impl(ctx, tx, *i, outer, ctes).await?))),
            Expr::Collate { expr: i, collation } => Ok(Expr::Collate { expr: Box::new(materialize_subqueries_impl(ctx, tx, *i, outer, ctes).await?), collation }),
            Expr::Cast { kind, expr: i, data_type, format } => Ok(Expr::Cast { kind, expr: Box::new(materialize_subqueries_impl(ctx, tx, *i, outer, ctes).await?), data_type, format }),
            Expr::Between { expr: t, negated, low, high } => Ok(Expr::Between { expr: Box::new(materialize_subqueries_impl(ctx, tx, *t, outer, ctes).await?), negated, low: Box::new(materialize_subqueries_impl(ctx, tx, *low, outer, ctes).await?), high: Box::new(materialize_subqueries_impl(ctx, tx, *high, outer, ctes).await?) }),
            Expr::Case { case_token, end_token, operand, conditions, else_result } => {
                let operand = match operand { Some(o) => Some(Box::new(materialize_subqueries_impl(ctx, tx, *o, outer, ctes).await?)), None => None };
                let mut nc = Vec::with_capacity(conditions.len());
                for mut cw in conditions { cw.condition = materialize_subqueries_impl(ctx, tx, cw.condition, outer, ctes).await?; cw.result = materialize_subqueries_impl(ctx, tx, cw.result, outer, ctes).await?; nc.push(cw); }
                let else_result = match else_result { Some(e) => Some(Box::new(materialize_subqueries_impl(ctx, tx, *e, outer, ctes).await?)), None => None };
                Ok(Expr::Case { case_token, end_token, operand, conditions: nc, else_result })
            }
            Expr::Function(mut f) => {
                if let FunctionArguments::List(ref mut list) = f.args {
                    for a in &mut list.args {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) | FunctionArg::Named { arg: FunctionArgExpr::Expr(e), .. } = a {
                            let orig = std::mem::replace(e, Expr::Value(Value::Null.into()));
                            *e = materialize_subqueries_impl(ctx, tx, orig, outer, ctes).await?;
                        }
                    }
                }
                Ok(Expr::Function(f))
            }
            other => Ok(other),
        }
    })
}

async fn execute_query_ro_with_ctes(ctx: &ExecCtx<'_>, tx: Option<&Transaction>, query: Query, ctes: &CteMap) -> DbResult<QueryOut> {
    let mut temp = tx.map(|t| { let mut c = Transaction::new(t.tx_id, t.tenant_id, t.read_ts, t.isolation, true, std::time::Duration::from_secs(1)); c.write_buffer = t.write_buffer.clone_snapshot(); c });
    execute_query_with_ctes(ctx, temp.as_mut(), query, ctes).await
}
fn parse_limit_offset(q: &Query) -> DbResult<(usize, Option<usize>)> {
    let eval_u = |e: &Expr| -> DbResult<usize> { Ok(eval_expr(e, &[], &RowScope::default())?.as_i64().unwrap_or(0).max(0) as usize) };
    match &q.limit_clause {
        Some(LimitClause::LimitOffset { limit, offset, .. }) => Ok((match offset { Some(o) => eval_u(&o.value)?, None => 0 }, match limit { Some(l) => Some(eval_u(l)?), None => None })),
        Some(LimitClause::OffsetCommaLimit { offset, limit }) => Ok((eval_u(offset)?, Some(eval_u(limit)?))),
        None => Ok((0, None)),
    }
}
fn extract_table_name_and_alias(f: &TableFactor) -> DbResult<(String, Option<String>)> {
    match f { TableFactor::Table { name, alias, .. } => Ok((object_name_last(name), alias.as_ref().map(|a| ident_name(&a.name)))), o => Err(DbError::Unsupported(format!("expected table reference, got {o}"))) }
}
fn assignment_col_name(t: &AssignmentTarget) -> DbResult<String> {
    match t { AssignmentTarget::ColumnName(o) => Ok(object_name_last(o)), o => Err(DbError::Unsupported(format!("assignment target {o}"))) }
}
fn infer_expr_name(e: &Expr) -> String {
    match e { Expr::Identifier(id) => id.value.clone(), Expr::CompoundIdentifier(ids) => ids.last().map_or_else(|| e.to_string(), |i| i.value.clone()), o => o.to_string() }
}
fn collect_select_ref_exprs<'a>(sel: &'a Select, ob: Option<&'a OrderBy>) -> (bool, Vec<&'a Expr>) {
    let (mut star, mut exprs) = (false, Vec::new());
    for it in &sel.projection { match it { SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _) => star = true, SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } | SelectItem::ExprWithAliases { expr: e, .. } => exprs.push(e) } }
    if let Some(we) = &sel.selection { exprs.push(we); }
    if let GroupByExpr::Expressions(ge, _) = &sel.group_by { exprs.extend(ge.iter()); }
    if let Some(hv) = &sel.having { exprs.push(hv); }
    if let Some(ob) = ob && let OrderByKind::Expressions(oes) = &ob.kind { exprs.extend(oes.iter().map(|o| &o.expr)); }
    (star, exprs)
}
