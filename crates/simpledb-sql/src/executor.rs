use std::borrow::Cow; use std::cmp::Ordering; use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet}; use std::future::Future; use std::ops::ControlFlow;
use std::pin::Pin; use std::sync::Arc; use bytes::{Bytes, BytesMut}; use moka::sync::Cache; use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive; use simpledb_catalog::{
    CatalogManager, CheckConstraintDef, ColumnDef, ForeignKeyDef, GeneratedColumnDef, IndexDef,
    IndexKind, IndexState, InvertedIndexOptions, ReferentialAction, TableSchema, TableStats, TenantRegistry,
    TriggerEvent, TriggerSchema, TriggerTiming, ViewSchema, }; use simpledb_common::codec::{
    BlobRef, StoredCell, decode_datum_memcomparable, decode_row_cells_bytes, decode_row_into,
    encode_blob_key, encode_canonical_json_val, encode_datum_memcomparable, encode_index_prefix,
    encode_inverted_index_prefix, encode_inverted_path_prefix, encode_inverted_val_prefix,
    encode_jpath_prefix, encode_pk_suffix, encode_row_cells, encode_row_key, encode_row_key_from_pk_bytes,
    encode_table_all_data_prefix, encode_table_db_prefix, encode_table_key, encode_table_row_prefix, extract_pk_from_inverted_key, prefix_end, };
use simpledb_common::json_schema::CompiledSchema; use simpledb_common::jsonb::{CanonicalJsonVal, JsonPath, Jsonb, PathSegment};
use simpledb_common::{Collation, ColumnMeta, DataType, Datum, DbError, DbResult, IndexId, IsolationLevel, Lsn, PathId, Privilege, Row, TableId, TenantContext, TenantId, dec_json, enc_json};
use simpledb_storage::{StorageEngine, TenantScopedStorage}; use simpledb_txn::{LockManager, LockMode, Transaction}; use sqlparser::ast::{
    AlterColumnOperation, AlterIndexOperation, AlterTableOperation, Analyze, Assignment, AssignmentTarget, BinaryOperator, ColumnOption, CreateIndex,
    CreateTable, Delete, Distinct, DuplicateTreatment, Expr, FromTable,
    FunctionArg, FunctionArgExpr, FunctionArguments, GroupByExpr, Ident, InTarget, Insert, Join,
    JoinConstraint, JoinOperator, LimitClause, LockType, ObjectName, ObjectType, OnInsert, OrderBy,
    OrderByExpr, OrderByKind, OrderBySort, Query, RenameTableNameKind, Select, SelectItem,
    SelectItemQualifiedWildcardKind, SetExpr, SetOperator, SetQuantifier, ShowCreateObject,
    Statement, TableConstraint, TableFactor, TableObject, TableWithJoins,
    TriggerEvent as AstTriggerEvent, TriggerPeriod, Use, Value, WindowType, visit_expressions, visit_expressions_mut, };
use crate::cbo::{AutoAnalyzeTracker, PhysicalJoinKind, choose_access_path_cbo, choose_physical_join, compute_table_stats_storage, estimate_filter_selectivity};
use crate::constraints::{check_table_constraints, enforce_parent_foreign_keys, enforce_parent_foreign_keys_batch, validate_child_foreign_keys, validate_fk_for_existing_rows_batched};
use crate::info_schema::{
    col_key_and_extra, execute_show_indexes, execute_show_status, execute_show_table_status, execute_show_triggers,
    execute_show_variables, extract_show_like_pattern, load_information_schema_table, match_show_like, simple_out as simple_rows_out,
};
use crate::qos::{QueryQos, approx_row_bytes};
use crate::unnest::{
    UnnestSpec, apply_exists_unnest, apply_in_unnest, apply_scalar_agg_cmp_unnest,
    build_outer_corr_key, build_scalar_agg_map, has_json_corr_values, try_plan_scalar_proj_unnest, try_plan_where_unnest,
}; use crate::expr::{
    Coercibility, ColumnBinding, CompiledPred, InSetScope, RowScope, bind_params, cmp_datum_collation,
    combine_collation_info, datum_to_ast_expr, datum_to_jsonb,
    datum_to_jsonb_value, eval_arithmetic, eval_binary_datum, eval_expr, eval_predicate,
    expr_collation, expr_collation_info, expr_contains_agg, expr_has_subquery, expr_visit_no_subquery_mut,
    fn_arg_exprs, get_compiled_json_path, get_compiled_json_schema, get_compiled_json_schema_str,
    has_explicit_collate, ident_name, is_deterministic_expr, is_agg_fn_name, make_in_set_expr, normalize_datum_for_collation,
    object_name_last, parse_in_set_call, sql_type_to_data_type, try_resolve_col, validate_datum_against_schema, wrap_column_collation, wrap_explicit_collation, };
use crate::parser::{ExtendedCommand, parse_mysql_sql}; use crate::planner::{ AccessPath, InvertedPred, RangeBound, choose_access_path, choose_access_path_for,
    collect_and_conjuncts as collect_top_and_conjuncts, collect_referenced_col_ids, explicit_collation_conflicts, path_covered, to_inverted_val, unique_btree_null_complete, };
use crate::row_io::{ BlobReadMode, apply_row_update, backfill_index, build_index_def, decode_row_from_cells, decode_row_with_mask,
    decode_row_with_pruning, delete_row_and_indexes, encode_table_pk_suffix,
    find_all_unique_conflict_pks, find_unique_conflict_pk, generated_col_eval_order, parse_single_expr,
    populate_generated_columns, table_scope, write_row_and_indexes, write_row_and_indexes_with_epk, }; use crate::triggers::{fire_triggers, validate_trigger_statements};
use crate::window::{evaluate_windows, expr_has_window, projection_has_window};
type CteMap = HashMap<String, Arc<(Vec<ColumnMeta>, Vec<Collation>, Vec<Row>)>>; const MAX_RECURSIVE_CTE_ITERS: usize = 1000;
const MAX_VIEW_DEPTH: usize = 16; const INLJ_MAX_DRIVING_ROWS: usize = 256;
#[derive(Debug, Clone)] pub struct ExecutionOutput { pub columns: Vec<ColumnMeta>, pub rows: Vec<Row>, pub rows_affected: u64,
    pub last_insert_id: Option<u64>, pub lsn: Lsn, pub new_database: Option<String>, pub executed_ddl: bool, }
impl ExecutionOutput {
    pub fn empty_ok(lsn: Lsn) -> Self { Self { columns: Vec::new(), rows: Vec::new(), rows_affected: 0, last_insert_id: None, lsn, new_database: None, executed_ddl: false } }
    pub fn affected(rows_affected: u64, last_insert_id: Option<u64>, lsn: Lsn) -> Self { Self { columns: Vec::new(), rows: Vec::new(), rows_affected, last_insert_id, lsn, new_database: None, executed_ddl: false } }
    }
pub(crate) fn resolve_db_and_table<'a>(default_db: &'a str, obj: &ObjectName) -> DbResult<(Cow<'a, str>, String)> {
    match obj.0.len() {
        0 => Err(DbError::SyntaxError("empty object name".into())),
        1 => Ok((Cow::Borrowed(default_db), object_name_last(obj))),
        2 => {
            let db = obj.0[0].to_string().trim_matches('`').trim_matches('"').to_string();
            let tbl = obj.0[1].to_string().trim_matches('`').trim_matches('"').to_string();
            Ok((Cow::Owned(db), tbl))
        }
        _ => Err(DbError::Unsupported(format!("unsupported multi-part object name '{obj}'"))),
    }
}
fn extract_db_table_and_alias<'a>(default_db: &'a str, f: &TableFactor) -> DbResult<(Cow<'a, str>, String, Option<String>)> {
    match f {
        TableFactor::Table { name, alias, .. } => {
            let (db, tn) = resolve_db_and_table(default_db, name)?;
            Ok((db, tn, alias.as_ref().map(|a| ident_name(&a.name))))
        }
        o => Err(DbError::Unsupported(format!("expected table reference, got {o}"))),
    }
}
struct QueryOut { out: ExecutionOutput, collations: Vec<Collation>, coercibilities: Vec<Coercibility> }
#[derive(Clone, Copy)] pub struct ExecCtx<'a> {
    pub engine: &'a Arc<dyn StorageEngine>, pub scoped: &'a TenantScopedStorage, pub lock_mgr: &'a LockManager,
    pub catalog: &'a Arc<CatalogManager>, pub tenants: &'a TenantRegistry, pub tenant: &'a TenantContext,
    pub database: &'a str, pub snapshot_lsn: Lsn, pub is_as_of: bool, pub blob_inline_threshold: usize,
    pub inverted_index_hint: bool, pub view_depth: usize, pub trigger_depth: usize,
    pub qos: &'a QueryQos, pub auto_analyze: Option<&'a Arc<AutoAnalyzeTracker>>, }
impl ExecCtx<'_> {
    #[inline] pub(crate) fn catalog_as_of(&self) -> Option<Lsn> { self.is_as_of.then_some(self.snapshot_lsn) }
    #[inline] pub(crate) fn catalog_lsn(&self, tx: Option<&Transaction>) -> Option<Lsn> { (self.is_as_of || tx.is_none()).then_some(self.snapshot_lsn) }
    #[inline] pub(crate) fn check_timeout(&self) -> DbResult<()> { self.qos.check_deadline() }
    #[inline] pub(crate) fn charge_mem(&self, bytes: u64) -> DbResult<()> { self.qos.try_alloc(bytes) }
    #[inline] pub(crate) fn notify_table_write(&self, schema: &Arc<TableSchema>, rows_delta: u64) {
        if let Some(aa) = self.auto_analyze {
            aa.record_write_and_maybe_spawn(self.engine.clone(), self.catalog.clone(), self.tenant.tenant_id, self.database, schema.clone(), rows_delta);
        }
    }
}
#[derive(Debug, Clone)] pub(crate) enum FastVal { Param(usize), Const(Datum) } impl FastVal {
    #[inline] fn resolve(&self, params: &[Datum]) -> DbResult<Datum> {
        match self { Self::Param(i) => params.get(*i).cloned().ok_or_else(|| DbError::SemanticError(format!("missing query parameter at placeholder index {i}"))), Self::Const(d) => Ok(d.clone()) }
        } }
#[derive(Debug, Clone)] pub(crate) enum FastProjItem { Col { col: String, alias: String }, JsonArrow { col: String, path: Arc<JsonPath>, unquote: bool, alias: String } }
#[derive(Debug, Clone)] pub(crate) enum FastProj { Star, Items(Vec<FastProjItem>) }
#[derive(Debug, Clone)] pub(crate) enum FastAssignOp { Set(FastVal), AddSub { op: BinaryOperator, rhs: FastVal }, JsonSet { path: Arc<JsonPath>, rhs: FastVal } }
type FastPlanCache<T> = Cache<(TenantId, String), Arc<T>>;
#[inline] fn new_fast_cache<T: Send + Sync + 'static>() -> FastPlanCache<T> { Cache::builder().max_capacity(256).build() }
trait FastDmlCached { fn epoch(&self) -> u64; fn schema(&self) -> &TableSchema; }
#[derive(Clone)] enum ResolvedProjOp { Col(usize), CopyCol(usize), JsonArrow { ci: usize, path: Arc<JsonPath>, unquote: bool } }
pub(crate) struct CachedFastSelect { epoch: u64, schema: Arc<TableSchema>, pk_ci: usize, mask: Option<Vec<bool>>, ops: Vec<ResolvedProjOp>, columns: Vec<ColumnMeta> }
pub(crate) struct CachedFastInv { epoch: u64, schema: Arc<TableSchema>, idx_id: IndexId, pid: PathId, mask: Option<Vec<bool>>, ops: Vec<ResolvedProjOp>, covering: Option<Vec<bool>>, columns: Vec<ColumnMeta> }
pub(crate) struct CachedFastUpdate { epoch: u64, schema: Arc<TableSchema>, pk_ci: usize, col_idxs: Vec<usize>, inline_column: Option<usize> }

impl FastAssignOp {
    fn evaluate(&self, old: &Datum, params: &[Datum], col: &ColumnDef) -> DbResult<Datum> {
        let value = match self {
            Self::Set(v) => v.resolve(params)?,
            Self::AddSub { op, rhs } => {
                let rv = rhs.resolve(params)?;
                if old.is_null() || rv.is_null() { Datum::Null } else { eval_arithmetic(old, op, &rv)? }
            }
            Self::JsonSet { path, rhs } => if old.is_null() { Datum::Null } else {
                Datum::Jsonb(datum_to_jsonb(old)?.json_set(path, &datum_to_jsonb_value(&rhs.resolve(params)?))?)
            },
        };
        cast_column(&value, col)
    }
}

// Cache the proof with the schema epoch. Automatic timestamps and generated
// values can change other cells even on a single-column update.
fn inline_update_column(schema: &TableSchema, targets: &[usize]) -> Option<usize> {
    let &[ci] = targets else { return None; };
    if schema.columns.iter().any(|c| c.generated.is_some() || c.on_update_precision.is_some() || c.data_type == DataType::Json) {
        return None;
    }
    schema.indexes.iter().all(|idx| matches!(idx.kind, IndexKind::BTree)
        && idx.columns.iter().all(|name| schema.column_index(name).is_some_and(|i| i != ci))
    ).then_some(ci)
}

impl CachedFastUpdate {
    fn patch_inline(&self, cells: &mut [StoredCell], op: &FastAssignOp, params: &[Datum]) -> DbResult<bool> {
        let Some(ci) = self.inline_column else { return Ok(false); };
        // Older row formats and out-of-line cells need the full decoder.
        if cells.len() != self.schema.columns.len() || !cells.iter().zip(&self.schema.columns).all(|(cell, col)| {
            matches!(cell, StoredCell::Inline(d) if !matches!(d, Datum::Jsonb(_)) && (col.nullable || !d.is_null()))
        }) {
            return Ok(false);
        }
        let StoredCell::Inline(old) = &mut cells[ci] else { return Ok(false); };
        let col = &self.schema.columns[ci];
        let new = op.evaluate(old, params, col)?;
        if !col.nullable && new.is_null() { return Err(DbError::NotNullViolation(col.name.clone())); }
        *old = new;
        Ok(true)
    }
}
pub(crate) struct CachedFastDelete { epoch: u64, schema: Arc<TableSchema>, pk_ci: usize }
pub(crate) struct CachedFastInsert { epoch: u64, schema: Arc<TableSchema>, targets: Vec<usize>, template_row: Vec<Datum>, auto_inc_cols: Vec<usize>, pk_indices: Vec<usize>, has_generated: bool }
impl FastDmlCached for CachedFastSelect { fn epoch(&self) -> u64 { self.epoch } fn schema(&self) -> &TableSchema { &self.schema } }
impl FastDmlCached for CachedFastUpdate { fn epoch(&self) -> u64 { self.epoch } fn schema(&self) -> &TableSchema { &self.schema } }
impl FastDmlCached for CachedFastDelete { fn epoch(&self) -> u64 { self.epoch } fn schema(&self) -> &TableSchema { &self.schema } }
impl FastDmlCached for CachedFastInsert { fn epoch(&self) -> u64 { self.epoch } fn schema(&self) -> &TableSchema { &self.schema } }
#[allow(clippy::enum_variant_names)] pub(crate) enum FastPlan {
    PkPointSelect { table: String, pk_col: String, pk_val: FastVal, proj: FastProj, lock_mode: Option<LockMode>, cache: FastPlanCache<CachedFastSelect> },
    InvertedIndexEqLimit { table: String, jcol: String, norm_path: String, path_depth: usize, val: FastVal, limit: Option<usize>, proj: FastProj, cache: FastPlanCache<CachedFastInv> },
    JsonSchemaValid { schema_val: FastVal, doc_val: FastVal, compiled_const: Option<Arc<CompiledSchema>>, columns: Vec<ColumnMeta> },
    PkPointUpdate { table: String, pk_col: String, pk_val: FastVal, assigns: Vec<(String, FastAssignOp)>, cache: FastPlanCache<CachedFastUpdate> },
    PkPointDelete { table: String, pk_col: String, pk_val: FastVal, cache: FastPlanCache<CachedFastDelete> },
    PkPointInsert { table: String, cols: Vec<String>, rows: Vec<Vec<FastVal>>, cache: FastPlanCache<CachedFastInsert> }, }
fn parse_fast_val(e: &Expr, cur: &mut usize) -> Option<FastVal> {
    if has_explicit_collate(e) || !is_deterministic_expr(e) { return None; }
    if let Expr::Value(vw) = e && let Value::Placeholder(p) = &vw.value {
        let i = if p == "?" { let i = *cur; *cur += 1; i }
            else { p.strip_prefix('$').and_then(|s| s.parse::<usize>().ok()).and_then(|n| n.checked_sub(1))? };
        return Some(FastVal::Param(i));
    }
    eval_expr(e, &[], &RowScope::default()).ok().map(FastVal::Const) }
fn simple_col_for_rel(e: &Expr, eff_rel: &str) -> Option<String> { match e { Expr::Identifier(id) => Some(id.value.clone()),
        Expr::CompoundIdentifier(ids) if ids.len() == 2 && ids[0].value.eq_ignore_ascii_case(eff_rel) => Some(ids[1].value.clone()),
        Expr::Nested(i) => simple_col_for_rel(i, eff_rel), _ => None, } }
fn extract_pk_eq(e: &Expr, eff_rel: &str, cur: &mut usize) -> Option<(String, FastVal)> {
    let Expr::BinaryOp { left, op: BinaryOperator::Eq, right } = e else { return None; };
    if has_explicit_collate(left) || has_explicit_collate(right) { return None; }
    if let Some(c) = simple_col_for_rel(left, eff_rel) && let Some(v) = parse_fast_val(right, cur) { Some((c, v)) }
    else if let Some(c) = simple_col_for_rel(right, eff_rel) && let Some(v) = parse_fast_val(left, cur) { Some((c, v)) } else { None } }
fn extract_jarrow_eq(e: &Expr, eff_rel: &str, cur: &mut usize) -> Option<(String, String, usize, FastVal)> {
    let Expr::BinaryOp { left, op: BinaryOperator::Eq, right } = e else { return None; };
    if has_explicit_collate(left) || has_explicit_collate(right) { return None; }
    let match_lhs = |expr: &Expr| -> Option<(String, String, usize)> {
        let Expr::BinaryOp { left: l, op: BinaryOperator::LongArrow, right: r } = expr else { return None; };
        let col = simple_col_for_rel(l, eff_rel)?;
        let Datum::String(p) = eval_expr(r, &[], &RowScope::default()).ok()? else { return None; };
        let jp = get_compiled_json_path(&p).ok()?;
        jp.segments.iter().all(|s| matches!(s, PathSegment::Field(_))).then(|| (col, jp.normalized_inverted_path(), jp.segments.len())) };
    if let Some((c, np, d)) = match_lhs(left) && let Some(v) = parse_fast_val(right, cur) { Some((c, np, d, v)) }
    else if let Some((c, np, d)) = match_lhs(right) && let Some(v) = parse_fast_val(left, cur) { Some((c, np, d, v)) } else { None } }
fn parse_fast_proj_item(expr: &Expr, eff_rel: &str, alias: Option<String>) -> Option<FastProjItem> {
    if let Some(c) = simple_col_for_rel(expr, eff_rel) { return Some(FastProjItem::Col { alias: alias.unwrap_or_else(|| c.clone()), col: c }); }
    if let Expr::BinaryOp { left, op: op @ (BinaryOperator::Arrow | BinaryOperator::LongArrow), right } = expr
    && let Some(c) = simple_col_for_rel(left, eff_rel) && let Ok(Datum::String(p)) = eval_expr(right, &[], &RowScope::default())
    && let Ok(jp) = get_compiled_json_path(&p) && !jp.has_wildcard {
        return Some(FastProjItem::JsonArrow { col: c, path: jp, unquote: matches!(op, BinaryOperator::LongArrow), alias: alias.unwrap_or_else(|| expr.to_string()) });
        } None } type CompiledProjOps = (Vec<ResolvedProjOp>, Vec<ColumnMeta>, Option<Vec<bool>>);
fn compile_fast_proj_ops(schema: &TableSchema, proj: &FastProj, pk_ci: Option<usize>) -> DbResult<Option<CompiledProjOps>> { Ok(match proj {
        FastProj::Star => { let vis = schema.visible_columns();
            Some((vis.iter().map(|(i, _)| ResolvedProjOp::Col(*i)).collect(), vis.iter().map(|(_, c)| ColumnMeta { name: c.name.clone(), data_type: c.data_type.to_string() }).collect(), None))
            } FastProj::Items(items) => {
            let (mut ops, mut cols, mut mask) = (Vec::with_capacity(items.len()), Vec::with_capacity(items.len()), vec![false; schema.columns.len()]);
            if let Some(pi) = pk_ci { mask[pi] = true; } for it in items { match it { FastProjItem::Col { col, alias } => {
            let ci = schema.column_index(col).ok_or_else(|| DbError::ColumnNotFound(col.clone()))?;
            if schema.columns[ci].generated.as_ref().is_some_and(|g| !g.stored) { return Ok(None); }
            mask[ci] = true; ops.push(ResolvedProjOp::Col(ci));
            cols.push(ColumnMeta { name: alias.clone(), data_type: schema.columns[ci].data_type.to_string() }); }
            FastProjItem::JsonArrow { col, path, unquote, alias } => {
            let ci = schema.column_index(col).ok_or_else(|| DbError::ColumnNotFound(col.clone()))?;
            if schema.columns[ci].generated.as_ref().is_some_and(|g| !g.stored) { return Ok(None); }
            mask[ci] = true; ops.push(ResolvedProjOp::JsonArrow { ci, path: path.clone(), unquote: *unquote });
            cols.push(ColumnMeta { name: alias.clone(), data_type: if *unquote { "VARCHAR" } else { "JSON" }.into() }); } } }
            // A decoded row is consumed by the projection. Only an earlier
            // reference to the same value needs to copy it (including a later
            // JSON expression that reads the column).
            let mut used = vec![false; schema.columns.len()];
            for op in ops.iter_mut().rev() {
                match *op {
                    ResolvedProjOp::Col(ci) if used[ci] => *op = ResolvedProjOp::CopyCol(ci),
                    ResolvedProjOp::Col(ci) | ResolvedProjOp::CopyCol(ci) | ResolvedProjOp::JsonArrow { ci, .. } => used[ci] = true,
                }
            }
            Some((ops, cols, Some(mask))) } }) }
fn project_fast_row(mut r: Row, ops: &[ResolvedProjOp]) -> DbResult<Row> {
    if r.len() == ops.len() && ops.iter().enumerate().all(|(i, op)| matches!(op, ResolvedProjOp::Col(ci) if i == *ci)) {
        return Ok(r);
    }
    let mut out = Vec::with_capacity(ops.len()); for op in ops {
        match op {
            ResolvedProjOp::Col(ci) => out.push(std::mem::replace(&mut r[*ci], Datum::Null)),
            ResolvedProjOp::CopyCol(ci) => out.push(r[*ci].clone()),
            ResolvedProjOp::JsonArrow { ci, path, unquote } => {
            let fmt = |n: simpledb_common::jsonb::JsonbRef<'_>| if *unquote { Datum::String(n.unquote()) } else { Datum::Jsonb(n.to_owned_jsonb()) };
            out.push(match &r[*ci] { Datum::Null => Datum::Null,
            Datum::Jsonb(jb) => jb.as_ref().get_by_simple_path(path).map_or(Datum::Null, fmt),
            other => datum_to_jsonb(other)?.as_ref().get_by_simple_path(path).map_or(Datum::Null, fmt), }); } } } Ok(out) }
#[inline] fn exact_cast_pk(raw: &Datum, dt: &DataType) -> Option<Datum> {
    if raw.is_null() || matches!(dt, DataType::Json) || matches!(raw, Datum::Jsonb(_)) { return None; }
    raw.cast_to(dt).ok().filter(|c| c.cmp_sql(raw) == Ordering::Equal)
}
impl FastPlan {
    #[inline] pub fn is_instant_readonly(&self) -> bool {
        matches!(self, Self::PkPointSelect { lock_mode: None, .. } | Self::InvertedIndexEqLimit { limit: Some(0..=128), .. } | Self::JsonSchemaValid { .. }) }
    pub fn try_compile(stmt: &Statement) -> Option<Self> {
        let unqualified_table = |f: &TableFactor| -> Option<(String, Option<String>)> {
            match f {
                TableFactor::Table { name, alias, .. } if name.0.len() == 1 => Some((object_name_last(name), alias.as_ref().map(|a| ident_name(&a.name)))),
                _ => None,
            }
        };
        let mut cur = 0usize; match stmt { Statement::Query(q) => {
            if q.with.is_some() || q.order_by.is_some() { return None; } let SetExpr::Select(sel) = &*q.body else { return None; };
            if sel.distinct.is_some() || sel.having.is_some() || sel.qualify.is_some() || sel.top.is_some() || sel.prewhere.is_some() || !sel.named_window.is_empty() || !matches!(&sel.group_by, GroupByExpr::Expressions(v, mods) if v.is_empty() && mods.is_empty()) { return None; }
            if sel.from.is_empty() && q.limit_clause.is_none() && q.fetch.is_none() && sel.selection.is_none() && sel.projection.len() == 1 {
            let (expr, alias) = match &sel.projection[0] { SelectItem::UnnamedExpr(e) => (e, e.to_string()), SelectItem::ExprWithAlias { expr, alias } => (expr, ident_name(alias)), _ => return None };
            if let Expr::Function(f) = expr && f.over.is_none() && object_name_last(&f.name).eq_ignore_ascii_case("JSON_SCHEMA_VALID") {
            let args = fn_arg_exprs(&f.args); if args.len() == 2 {
            let (schema_val, doc_val) = (parse_fast_val(args[0], &mut cur)?, parse_fast_val(args[1], &mut cur)?);
            let compiled_const = match &schema_val { FastVal::Const(Datum::String(s)) => get_compiled_json_schema_str(s).ok(), _ => None };
            return Some(Self::JsonSchemaValid { schema_val, doc_val, compiled_const, columns: vec![ColumnMeta { name: alias, data_type: "ANY".into() }] });
            } } return None; }
            if projection_has_window(&sel.projection) || sel.projection.iter().any(select_item_has_subquery) || sel.from.len() != 1 || !sel.from[0].joins.is_empty() { return None; }
            let (table, tbl_alias) = unqualified_table(&sel.from[0].relation)?;
            let eff_rel = tbl_alias.as_deref().unwrap_or(&table);
            let proj = if sel.projection.len() == 1 && matches!(sel.projection[0], SelectItem::Wildcard(_)) { FastProj::Star } else {
            FastProj::Items(sel.projection.iter().map(|it| match it { SelectItem::UnnamedExpr(e) => parse_fast_proj_item(e, eff_rel, None),
            SelectItem::ExprWithAlias { expr, alias } => parse_fast_proj_item(expr, eff_rel, Some(ident_name(alias))), _ => None,
            }).collect::<Option<Vec<_>>>()?) }; let sel_expr = sel.selection.as_ref()?;
            if q.limit_clause.is_none() && q.fetch.is_none() && let Some((pk_col, pk_val)) = extract_pk_eq(sel_expr, eff_rel, &mut cur) {
            let lock_mode = q.locks.first().map(|l| match l.lock_type { LockType::Update => LockMode::Exclusive, LockType::Share => LockMode::Shared });
            return Some(Self::PkPointSelect { table, pk_col, pk_val, proj, lock_mode, cache: new_fast_cache() }); }
            if q.locks.is_empty() && let (0, limit) = parse_limit_offset(q).ok()? && let Some((jcol, norm_path, path_depth, val)) = extract_jarrow_eq(sel_expr, eff_rel, &mut cur) {
            return Some(Self::InvertedIndexEqLimit { table, jcol, norm_path, path_depth, val, limit, proj, cache: new_fast_cache() }); }
            None } Statement::Update(upd) => { if !upd.table.joins.is_empty() || upd.from.is_some() || upd.limit.is_some() || upd.returning.is_some() { return None; }
            let (table, tbl_alias) = unqualified_table(&upd.table.relation)?;
            let eff_rel = tbl_alias.as_deref().unwrap_or(&table); let mut assigns = Vec::with_capacity(upd.assignments.len());
            for a in &upd.assignments { let col = match &a.target {
            AssignmentTarget::ColumnName(o) if o.0.len() == 1 || (o.0.len() == 2 && o.0[0].to_string().trim_matches('`').eq_ignore_ascii_case(eff_rel)) => object_name_last(o),
            _ => return None, }; let op = if let Some(v) = parse_fast_val(&a.value, &mut cur) { FastAssignOp::Set(v) }
            else if let Expr::BinaryOp { left, op: bop @ (BinaryOperator::Plus | BinaryOperator::Minus), right } = &a.value
            && simple_col_for_rel(left, eff_rel).is_some_and(|c| c.eq_ignore_ascii_case(&col)) && let Some(rhs) = parse_fast_val(right, &mut cur)
            { FastAssignOp::AddSub { op: bop.clone(), rhs } }
            else if let Expr::Function(f) = &a.value && object_name_last(&f.name).eq_ignore_ascii_case("JSON_SET") {
            let args = fn_arg_exprs(&f.args);
            if args.len() != 3 || !simple_col_for_rel(args[0], eff_rel).is_some_and(|c| c.eq_ignore_ascii_case(&col)) { return None; }
            let Datum::String(p) = eval_expr(args[1], &[], &RowScope::default()).ok()? else { return None; };
            FastAssignOp::JsonSet { path: get_compiled_json_path(&p).ok()?, rhs: parse_fast_val(args[2], &mut cur)? }
            } else { return None; }; assigns.push((col, op)); }
            let (pk_col, pk_val) = extract_pk_eq(upd.selection.as_ref()?, eff_rel, &mut cur)?;
            Some(Self::PkPointUpdate { table, pk_col, pk_val, assigns, cache: new_fast_cache() }) } Statement::Delete(del) => {
            if del.limit.is_some() || del.returning.is_some() || !del.tables.is_empty() || del.using.is_some() { return None; }
            let tables = match &del.from { FromTable::WithFromKeyword(t) | FromTable::WithoutKeyword(t) => t };
            if tables.len() != 1 || !tables[0].joins.is_empty() { return None; }
            let (table, tbl_alias) = unqualified_table(&tables[0].relation)?;
            let (pk_col, pk_val) = extract_pk_eq(del.selection.as_ref()?, tbl_alias.as_deref().unwrap_or(&table), &mut cur)?;
            Some(Self::PkPointDelete { table, pk_col, pk_val, cache: new_fast_cache() }) } Statement::Insert(ins) => {
            if ins.replace_into || ins.ignore || ins.on.is_some() || ins.returning.is_some() { return None; }
            let TableObject::TableName(n) = &ins.table else { return None; };
            if n.0.len() != 1 { return None; }
            let src = ins.source.as_ref()?;
            if src.with.is_some() || src.order_by.is_some() || src.limit_clause.is_some() || src.fetch.is_some() { return None; }
            let SetExpr::Values(v) = &*src.body else { return None; }; if v.rows.is_empty() || v.rows.len() > 1024 { return None; }
            let rows = v.rows.iter().map(|rp| rp.content.iter().map(|e| parse_fast_val(e, &mut cur)).collect::<Option<Vec<_>>>()).collect::<Option<Vec<_>>>()?;
            Some(Self::PkPointInsert { table: object_name_last(n), cols: ins.columns.iter().map(object_name_last).collect(), rows, cache: new_fast_cache() })
            } _ => None, } } }
async fn resolve_fast_dml_cached<T: FastDmlCached + Send + Sync + 'static>(
ctx: &ExecCtx<'_>, tx: &mut Transaction, table: &str, cache: &FastPlanCache<T>,
can_cache: bool, ep: u64, compile: impl Fn(Arc<TableSchema>, u64) -> DbResult<Option<Arc<T>>>, ) -> DbResult<Option<Arc<T>>> {
    let key = (ctx.tenant.tenant_id, ctx.database.to_ascii_lowercase());
    if let Some(c) = can_cache.then(|| cache.get(&key).filter(|c| c.epoch() == ep)).flatten() {
        tx.acquire_lock(ctx.lock_mgr, encode_table_key(ctx.tenant.tenant_id, c.schema().db_id, &c.schema().name), LockMode::Shared).await?;
        let (ep2, lsn2) = ctx.engine.tenant_catalog_meta(ctx.tenant.tenant_id);
        if ep2 == ep && (tx.isolation == IsolationLevel::ReadCommitted || lsn2 <= tx.read_ts) { return Ok(Some(c)); }
        let schema = ctx.catalog.get_table_for_dml(ctx.tenant.tenant_id, ctx.database, table, tx, ctx.lock_mgr).await?.ok_or_else(|| DbError::TableNotFound(table.into()))?;
        return compile(schema, ctx.engine.tenant_catalog_meta(ctx.tenant.tenant_id).0); }
    let schema = ctx.catalog.get_table_for_dml(ctx.tenant.tenant_id, ctx.database, table, tx, ctx.lock_mgr).await?.ok_or_else(|| DbError::TableNotFound(table.into()))?;
    let Some(entry) = compile(schema, ep)? else { return Ok(None); };
    if can_cache && ctx.engine.tenant_catalog_meta(ctx.tenant.tenant_id).0 == ep { cache.insert(key, entry.clone()); } Ok(Some(entry)) }
#[derive(Default)]
struct InsertIds {
    first_generated: Option<u64>,
    last_explicit: Option<u64>,
}

impl InsertIds {
    fn absorb(&mut self, row: Self) {
        self.first_generated = self.first_generated.or(row.first_generated);
        self.last_explicit = row.last_explicit.or(self.last_explicit);
    }

    fn reported(self) -> Option<u64> {
        self.first_generated.or(self.last_explicit)
    }
}

async fn assign_auto_inc_col(
    ctx: &ExecCtx<'_>,
    table_id: u32,
    col: &ColumnDef,
    slot: &mut Datum,
    ids: &mut InsertIds,
) -> DbResult<()> {
    if slot.is_null() {
        let next = ctx
            .catalog
            .next_auto_increment(ctx.tenant.tenant_id, table_id, None)
            .await?;
        *slot = Datum::UInt64(next).cast_to(&col.data_type)?;
        ids.first_generated.get_or_insert(next);
    } else if let Some(explicit) = slot.as_decimal().and_then(|d| d.to_u64())
        && explicit > 0
    {
        ctx.catalog
            .next_auto_increment(ctx.tenant.tenant_id, table_id, Some(explicit))
            .await?;
        ids.last_explicit = Some(explicit);
    }
    Ok(())
}

pub(crate) async fn try_execute_fast_plan(ctx: &ExecCtx<'_>, mut tx: Option<&mut Transaction>, plan: &FastPlan, params: &[Datum]) -> DbResult<Option<ExecutionOutput>> {
    if !matches!(plan, FastPlan::JsonSchemaValid { .. }) && ctx.database.eq_ignore_ascii_case("information_schema") { return Ok(None); }
    let (ep, tcat_lsn) = ctx.engine.tenant_catalog_meta(ctx.tenant.tenant_id);
    let can_cache = !ctx.is_as_of && match tx.as_deref() {
        Some(t) => t.write_buffer.is_empty() && t.read_ts >= tcat_lsn,
        None => ctx.snapshot_lsn >= tcat_lsn,
    };
    let ckey = || (ctx.tenant.tenant_id, ctx.database.to_ascii_lowercase()); match plan {
        FastPlan::JsonSchemaValid { schema_val, doc_val, compiled_const, columns } => { let doc = doc_val.resolve(params)?;
            let schema_d = if compiled_const.is_some() { None } else { Some(schema_val.resolve(params)?) };
            let res_d = if doc.is_null() || schema_d.as_ref().is_some_and(Datum::is_null) { Datum::Null } else {
            let compiled = match compiled_const { Some(c) => c.clone(), None => get_compiled_json_schema(schema_d.as_ref().unwrap())? };
            Datum::Bool(validate_datum_against_schema(&compiled, &doc)?.is_ok()) };
            Ok(Some(ExecutionOutput { columns: columns.clone(), rows: vec![vec![res_d]], rows_affected: 0, last_insert_id: None, lsn: ctx.snapshot_lsn, new_database: None, executed_ddl: false }))
            } FastPlan::PkPointSelect { table, pk_col, pk_val, proj, lock_mode, cache } => {
            ctx.tenant.check_privilege(ctx.database, Some(table), Privilege::Select)?;
            if lock_mode.is_some() && tx.as_deref().is_none_or(|t| t.read_only) { return Err(DbError::ReadOnly); }
            let key = ckey();
            let resolved = if lock_mode.is_some() {
                let t = tx.as_deref_mut().ok_or(DbError::ReadOnly)?;
                let Some(entry) = resolve_fast_dml_cached(ctx, t, table, cache, can_cache, ep, |schema, cep| {
                    if !schema.is_fast_read_eligible() || schema.has_implicit_rowid || schema.primary_key.len() != 1 || !schema.primary_key[0].eq_ignore_ascii_case(pk_col) { return Ok(None); }
                    let Some(pk_ci) = schema.column_index(pk_col) else { return Ok(None); };
                    if schema.columns[pk_ci].data_type == DataType::Json { return Ok(None); }
                    let Some((ops, columns, mask)) = compile_fast_proj_ops(&schema, proj, Some(pk_ci))? else { return Ok(None); };
                    Ok(Some(Arc::new(CachedFastSelect { epoch: cep, schema, pk_ci, mask, ops, columns })))
                }).await? else { return Ok(None); };
                entry
            } else if can_cache && let Some(c) = cache.get(&key).filter(|c| c.epoch == ep) { c } else {
            let Some(schema) = ctx.catalog.get_table_arc_at(ctx.tenant.tenant_id, ctx.database, table, tx.as_deref(), ctx.catalog_lsn(tx.as_deref())).await? else { return Ok(None); };
            if !schema.is_fast_read_eligible() || schema.has_implicit_rowid || schema.primary_key.len() != 1 || !schema.primary_key[0].eq_ignore_ascii_case(pk_col) { return Ok(None); }
            let Some(pk_ci) = schema.column_index(pk_col) else { return Ok(None); };
            if schema.columns[pk_ci].data_type == DataType::Json { return Ok(None); }
            let Some((ops, columns, mask)) = compile_fast_proj_ops(&schema, proj, Some(pk_ci))? else { return Ok(None); };
            let entry = Arc::new(CachedFastSelect { epoch: ep, schema, pk_ci, mask, ops, columns });
            if can_cache && ctx.engine.tenant_catalog_meta(ctx.tenant.tenant_id).0 == ep { cache.insert(key, entry.clone()); } entry };
            let raw_pk = pk_val.resolve(params)?;
            if matches!(raw_pk, Datum::Jsonb(_)) { return Ok(None); }
            let rows = if let Some(pk_d) = exact_cast_pk(&raw_pk, &resolved.schema.columns[resolved.pk_ci].data_type) {
            let epk = encode_pk_suffix(std::slice::from_ref(&pk_d));
            let rkey = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, resolved.schema.table_id, &epk);
            if lock_mode.is_some() && let Some(t) = tx.as_deref() && t.isolation == IsolationLevel::StrictSnapshot && t.get_snapshot(ctx.engine, ctx.scoped, &rkey).await?.is_none() { Vec::new() }
            else if let Some(raw) = read_row_key(ctx, tx.as_deref_mut(), rkey, *lock_mode).await? {
            vec![project_fast_row(decode_opt_mask(ctx, tx.as_deref(), &resolved.schema, &epk, &raw, resolved.mask.as_deref(), lock_mode.is_some()).await?, &resolved.ops)?]
            } else { Vec::new() } } else { Vec::new() };
            Ok(Some(ExecutionOutput { columns: resolved.columns.clone(), rows, rows_affected: 0, last_insert_id: None, lsn: ctx.snapshot_lsn, new_database: None, executed_ddl: false }))
            } FastPlan::InvertedIndexEqLimit { table, jcol, norm_path, path_depth, val, limit, proj, cache } => {
            ctx.tenant.check_privilege(ctx.database, Some(table), Privilege::Select)?;
            let raw_v = val.resolve(params)?; let Some(cv) = to_inverted_val(&raw_v, true) else { return Ok(None); }; let key = ckey();
            let resolved = if can_cache && let Some(c) = cache.get(&key).filter(|c| c.epoch == ep) { c } else {
            let Some(schema) = ctx.catalog.get_table_arc_at(ctx.tenant.tenant_id, ctx.database, table, tx.as_deref(), ctx.catalog_lsn(tx.as_deref())).await? else { return Ok(None); };
            if !schema.is_fast_read_eligible() || !schema.column_index(jcol).is_some_and(|ci| schema.columns[ci].data_type == DataType::Json) { return Ok(None); }
            let Some(inv_idx) = schema.indexes.iter().find(|i| i.state == IndexState::Ready && matches!(&i.kind, IndexKind::Inverted(opts) if i.columns.first().is_some_and(|c| c.eq_ignore_ascii_case(jcol)) && path_covered(norm_path, *path_depth, opts))) else { return Ok(None); };
            let idx_id = inv_idx.index_id;
            let Some(pid) = ctx.catalog.lookup_path_id_at(ctx.tenant.tenant_id, schema.table_id, idx_id, norm_path, tx.as_deref(), ctx.catalog_as_of()).await? else {
            let Some((_, cols, _)) = compile_fast_proj_ops(&schema, proj, None)? else { return Ok(None); };
            return Ok(Some(ExecutionOutput { columns: cols, rows: Vec::new(), rows_affected: 0, last_insert_id: None, lsn: ctx.snapshot_lsn, new_database: None, executed_ddl: false }));
            }; let Some((ops, columns, mask)) = compile_fast_proj_ops(&schema, proj, None)? else { return Ok(None); };
            let covering = if !norm_path.contains("[*]") && !norm_path.contains(".*") && !schema.has_implicit_rowid && schema.primary_key.len() == 1
            && let (Some(pk_ci), Some(jc_ci)) = (schema.column_index(&schema.primary_key[0]), schema.column_index(jcol))
            && is_covering_lossless_col(&schema.columns[pk_ci]) {
            ops.iter().map(|op| match op { ResolvedProjOp::Col(ci) | ResolvedProjOp::CopyCol(ci) if *ci == pk_ci => Some(true),
            ResolvedProjOp::JsonArrow { ci, path, unquote: true } if *ci == jc_ci && !path.has_wildcard && path.normalized_inverted_path() == *norm_path => Some(false),
            _ => None, }).collect::<Option<Vec<bool>>>() } else { None };
            let entry = Arc::new(CachedFastInv { epoch: ep, schema, idx_id, pid, mask, ops, covering, columns });
            if can_cache && ctx.engine.tenant_catalog_meta(ctx.tenant.tenant_id).0 == ep { cache.insert(key, entry.clone()); } entry };
            if *limit == Some(0) { return Ok(Some(ExecutionOutput { columns: resolved.columns.clone(), rows: Vec::new(), rows_affected: 0, last_insert_id: None, lsn: ctx.snapshot_lsn, new_database: None, executed_ddl: false })); }
            let max_scan = ctx.tenant.quota.max_scan_rows as usize;
            let eff_lim = match *limit { Some(l) if l <= max_scan => Some(l), _ => Some(max_scan.saturating_add(1)) };
            let pfx = encode_inverted_val_prefix(ctx.tenant.tenant_id, resolved.schema.table_id, resolved.idx_id, resolved.pid, &cv);
            let kvs = scan_range_limit(ctx, tx.as_deref(), &pfx, &prefix_end(&pfx).unwrap(), eff_lim).await?;
            if kvs.len() > max_scan { return Err(DbError::QueryLimitExceeded(format!("scan exceeded max_scan_rows ({max_scan})"))); }
            let mut rows = Vec::with_capacity(kvs.len());
            if let Some(cov) = &resolved.covering && matches!(cv, CanonicalJsonVal::String(_)) && matches!(raw_v, Datum::String(_)) {
                for (i, (k, _)) in kvs.into_iter().enumerate() {
                    if i & 63 == 0 { ctx.check_timeout()?; }
                    if let Ok(epk) = extract_pk_from_inverted_key(&k) && let Ok((pk_v, _)) = decode_datum_memcomparable(epk) {
                        let r: Row = cov.iter().map(|&is_pk| if is_pk { pk_v.clone() } else { raw_v.clone() }).collect();
                        ctx.charge_mem(approx_row_bytes(&r))?;
                        rows.push(r);
                    }
                }
            } else {
                for (i, (k, _)) in kvs.into_iter().enumerate() {
                    if i & 63 == 0 { ctx.check_timeout()?; }
                    let Ok(epk) = extract_pk_from_inverted_key(&k) else { continue; };
                    let rkey = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, resolved.schema.table_id, epk);
                    if let Some(raw) = read_row_key(ctx, tx.as_deref_mut(), rkey, None).await? {
                        let r = project_fast_row(decode_opt_mask(ctx, tx.as_deref(), &resolved.schema, epk, &raw, resolved.mask.as_deref(), false).await?, &resolved.ops)?;
                        ctx.charge_mem(approx_row_bytes(&r))?;
                        rows.push(r);
                    }
                }
            }
            Ok(Some(ExecutionOutput { columns: resolved.columns.clone(), rows, rows_affected: 0, last_insert_id: None, lsn: ctx.snapshot_lsn, new_database: None, executed_ddl: false }))
            } FastPlan::PkPointUpdate { table, pk_col, pk_val, assigns, cache } => { let tx = tx.ok_or(DbError::ReadOnly)?;
            ctx.tenant.check_privilege(ctx.database, Some(table), Privilege::Update)?;
            let Some(resolved) = resolve_fast_dml_cached(ctx, tx, table, cache, can_cache, ep, |schema, cep| {
            if !schema.is_fast_write_eligible() || schema.has_implicit_rowid || schema.primary_key.len() != 1 || !schema.primary_key[0].eq_ignore_ascii_case(pk_col) { return Ok(None); }
            let Some(pk_ci) = schema.column_index(pk_col) else { return Ok(None); };
            if schema.columns[pk_ci].generated.is_some() || schema.columns[pk_ci].data_type == DataType::Json { return Ok(None); }
            let mut col_idxs = Vec::with_capacity(assigns.len()); for (cn, _) in assigns {
            let ci = schema.column_index(cn).ok_or_else(|| DbError::ColumnNotFound(cn.clone()))?; if ci == pk_ci { return Ok(None); }
            col_idxs.push(ci); }
            let inline_column = inline_update_column(&schema, &col_idxs);
            Ok(Some(Arc::new(CachedFastUpdate { epoch: cep, schema, pk_ci, col_idxs, inline_column })))
            }).await? else { return Ok(None); };
            let raw_pk = pk_val.resolve(params)?;
            if matches!(raw_pk, Datum::Jsonb(_)) { return Ok(None); }
            let Some(pk_d) = exact_cast_pk(&raw_pk, &resolved.schema.columns[resolved.pk_ci].data_type) else { return Ok(Some(ExecutionOutput::affected(0, None, tx.read_ts))); };
            let epk = encode_pk_suffix(std::slice::from_ref(&pk_d));
            let rkey = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, resolved.schema.table_id, &epk);
            if tx.isolation == IsolationLevel::StrictSnapshot && tx.get_snapshot(ctx.engine, ctx.scoped, &rkey).await?.is_none() { return Ok(Some(ExecutionOutput::affected(0, None, tx.read_ts))); }
            let Some(raw) = tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, rkey.clone(), LockMode::Exclusive).await? else { return Ok(Some(ExecutionOutput::affected(0, None, tx.read_ts))); };
            let mut old_cells = decode_row_cells_bytes(&raw)?;
            let sp = tx.savepoint();
            let result = if let [(_, op)] = assigns.as_slice() && resolved.patch_inline(&mut old_cells, op, params)? {
                tx.put(ctx.engine, ctx.scoped, ctx.lock_mgr, rkey, encode_row_cells(&old_cells)).await
            } else {
                let old_row = decode_row_from_cells(ctx, Some(tx), &resolved.schema, &epk, &old_cells, None, true).await?;
                let mut new_row = old_row.clone();
                for (&ci, (_, op)) in resolved.col_idxs.iter().zip(assigns) {
                    new_row[ci] = op.evaluate(&old_row[ci], params, &resolved.schema.columns[ci])?;
                }
                refresh_timestamps(ctx, &resolved.schema, &old_row, &mut new_row, |i| resolved.col_idxs.contains(&i));
                populate_generated_columns(&resolved.schema, &mut new_row)?;
                check_not_null(&resolved.schema, &new_row)?;
                write_row_and_indexes_with_epk(ctx, tx, &resolved.schema, &new_row, Some((&old_row, &old_cells)), Some(&epk)).await.map(|_| ())
            };
            match result {
            Ok(_) => { ctx.notify_table_write(&resolved.schema, 1); Ok(Some(ExecutionOutput::affected(1, None, tx.read_ts))) } Err(e) => { tx.rollback_to(sp); Err(e) } } }
        FastPlan::PkPointDelete { table, pk_col, pk_val, cache } => { let tx = tx.ok_or(DbError::ReadOnly)?;
            ctx.tenant.check_privilege(ctx.database, Some(table), Privilege::Delete)?;
            let Some(resolved) = resolve_fast_dml_cached(ctx, tx, table, cache, can_cache, ep, |schema, cep| {
            if !schema.is_fast_write_eligible() || schema.has_implicit_rowid || schema.primary_key.len() != 1 || !schema.primary_key[0].eq_ignore_ascii_case(pk_col) { return Ok(None); }
            let Some(pk_ci) = schema.column_index(pk_col) else { return Ok(None); };
            if schema.columns[pk_ci].data_type == DataType::Json { return Ok(None); }
            Ok(Some(Arc::new(CachedFastDelete { epoch: cep, pk_ci, schema })))
            }).await? else { return Ok(None); };
            let raw_pk = pk_val.resolve(params)?;
            if matches!(raw_pk, Datum::Jsonb(_)) { return Ok(None); }
            let Some(pk_d) = exact_cast_pk(&raw_pk, &resolved.schema.columns[resolved.pk_ci].data_type) else { return Ok(Some(ExecutionOutput::affected(0, None, tx.read_ts))); };
            let epk = encode_pk_suffix(std::slice::from_ref(&pk_d));
            let rkey = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, resolved.schema.table_id, &epk);
            if tx.isolation == IsolationLevel::StrictSnapshot && tx.get_snapshot(ctx.engine, ctx.scoped, &rkey).await?.is_none() { return Ok(Some(ExecutionOutput::affected(0, None, tx.read_ts))); }
            let Some(raw) = tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, rkey, LockMode::Exclusive).await? else { return Ok(Some(ExecutionOutput::affected(0, None, tx.read_ts))); };
            let old_cells = decode_row_cells_bytes(&raw)?;
            let old_row = decode_row_from_cells(ctx, Some(tx), &resolved.schema, &epk, &old_cells, None, true).await?;
            let sp = tx.savepoint(); match delete_row_and_indexes(ctx, tx, &resolved.schema, &old_row, &old_cells).await {
            Ok(()) => { ctx.notify_table_write(&resolved.schema, 1); Ok(Some(ExecutionOutput::affected(1, None, tx.read_ts))) } Err(e) => { tx.rollback_to(sp); Err(e) } } }
        FastPlan::PkPointInsert { table, cols, rows, cache } => { let tx = tx.ok_or(DbError::ReadOnly)?;
            ctx.tenant.check_privilege(ctx.database, Some(table), Privilege::Insert)?; check_tenant_quota(ctx)?;
            let Some(resolved) = resolve_fast_dml_cached(ctx, tx, table, cache, can_cache, ep, |schema, cep| {
            if !schema.is_fast_write_eligible() || schema.has_implicit_rowid { return Ok(None); }
            let targets: Vec<usize> = if cols.is_empty() { schema.visible_columns().into_iter().filter(|(_, c)| c.generated.is_none()).map(|(i, _)| i).collect() } else {
            let mut ts = Vec::with_capacity(cols.len()); for cn in cols {
            let ci = schema.column_index(cn).ok_or_else(|| DbError::ColumnNotFound(cn.clone()))?;
            if schema.columns[ci].generated.is_some() { return Ok(None); } ts.push(ci); } ts };
            let (mut template_row, mut provided, mut auto_inc_cols) = (vec![Datum::Null; schema.columns.len()], vec![false; schema.columns.len()], Vec::new());
            for &ci in &targets { provided[ci] = true; } for (i, col) in schema.columns.iter().enumerate() {
            if col.generated.is_none() && col.auto_increment { auto_inc_cols.push(i); }
            else if col.generated.is_none() && !provided[i] {
                if let Some(ds) = &col.default_expr_sql && !is_deterministic_expr(&*parse_single_expr(ds)?) { return Ok(None); }
                template_row[i] = default_column_value(col)?;
            } }
            let (pk_indices, has_generated) = (schema.pk_col_indices(), schema.has_generated_columns());
            Ok(Some(Arc::new(CachedFastInsert { epoch: cep, schema, targets, template_row, auto_inc_cols, pk_indices, has_generated })))
            }).await? else { return Ok(None); }; let sp = tx.savepoint(); let ins_res: DbResult<(u64, Option<u64>)> = async {
            let mut ids = InsertIds::default(); for in_vals in rows {
            if in_vals.len() != resolved.targets.len() { return Err(DbError::SemanticError(format!("column count ({}) != value count ({})", resolved.targets.len(), in_vals.len()))); }
            let mut row = resolved.template_row.clone();
            for (&ci, fv) in resolved.targets.iter().zip(in_vals) { row[ci] = cast_column(&fv.resolve(params)?, &resolved.schema.columns[ci])?; }
            for &ai in &resolved.auto_inc_cols { assign_auto_inc_col(ctx, resolved.schema.table_id, &resolved.schema.columns[ai], &mut row[ai], &mut ids).await?; }
            if resolved.has_generated { populate_generated_columns(&resolved.schema, &mut row)?; }
            let pk_has_null = resolved.pk_indices.iter().any(|&i| row[i].is_null());
            let epk = encode_table_pk_suffix(&resolved.schema, &row);
            if !pk_has_null && tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, resolved.schema.table_id, &epk), LockMode::Exclusive).await?.is_some() {
            return Err(DbError::DuplicateKey("PRIMARY".into())); } check_not_null(&resolved.schema, &row)?;
            write_row_and_indexes_with_epk(ctx, tx, &resolved.schema, &row, None, Some(&epk)).await?; } Ok((rows.len() as u64, ids.reported()))
            }.await;
            match ins_res { Ok((aff, lid)) => { ctx.notify_table_write(&resolved.schema, aff); Ok(Some(ExecutionOutput::affected(aff, lid, tx.read_ts))) } Err(e) => { tx.rollback_to(sp); Err(e) } }
            } } }
fn check_tenant_quota(ctx: &ExecCtx<'_>) -> DbResult<()> {
    if ctx.tenants.approx_storage_bytes(ctx.tenant.tenant_id) >= ctx.tenant.quota.max_storage_bytes {
        return Err(DbError::StorageQuotaExceeded(format!("tenant '{}' exceeded storage quota {}", ctx.tenant.tenant_slug, ctx.tenant.quota.max_storage_bytes)));
        } Ok(()) }
fn check_not_null(schema: &TableSchema, row: &Row) -> DbResult<()> {
    for (i, c) in schema.columns.iter().enumerate() { if !c.nullable && row[i].is_null() { return Err(DbError::NotNullViolation(c.name.clone())); } }
    Ok(()) }
fn map_ref_action(act: Option<sqlparser::ast::ReferentialAction>) -> ReferentialAction {
    match act { Some(sqlparser::ast::ReferentialAction::Cascade) => ReferentialAction::Cascade, Some(sqlparser::ast::ReferentialAction::SetNull) => ReferentialAction::SetNull, Some(sqlparser::ast::ReferentialAction::NoAction) => ReferentialAction::NoAction, _ => ReferentialAction::Restrict }
    }
fn extract_show_opts_like(opts: &sqlparser::ast::ShowStatementOptions) -> Option<String> {
    match &opts.filter_position {
        Some(sqlparser::ast::ShowStatementFilterPosition::Infix(f))
        | Some(sqlparser::ast::ShowStatementFilterPosition::Suffix(f)) => extract_show_like_pattern(&Some(f.clone())),
        None => None,
    }
}

async fn execute_describe_table(ctx: &ExecCtx<'_>, tx: Option<&Transaction>, db: &str, tn: &str, like: Option<&str>, lsn: Lsn) -> DbResult<ExecutionOutput> {
    ctx.tenant.check_privilege(db, Some(tn), Privilege::Select)?;
    let s = ctx.catalog.get_table_at(ctx.tenant.tenant_id, db, tn, tx, ctx.catalog_lsn(tx)).await?.ok_or_else(|| DbError::TableNotFound(tn.into()))?;
    let rows = s.visible_columns().into_iter().filter(|(_, c)| match_show_like(&c.name, like)).map(|(_, c)| {
        let (key, extra) = col_key_and_extra(&s, c);
        vec![Datum::String(c.name.clone()), Datum::String(c.data_type.to_string()), Datum::String(if c.nullable { "YES" } else { "NO" }.into()), Datum::String(key.into()), c.default_expr_sql.clone().map(Datum::String).unwrap_or(Datum::Null), Datum::String(extra.into())]
    }).collect();
    Ok(simple_rows_out(vec![("Field","VARCHAR"),("Type","VARCHAR"),("Null","VARCHAR"),("Key","VARCHAR"),("Default","VARCHAR"),("Extra","VARCHAR")], rows, lsn))
}

pub async fn execute_extended_command(ctx: &ExecCtx<'_>, tx: Option<&mut Transaction>, cmd: ExtendedCommand) -> DbResult<ExecutionOutput> {
    let ro_lsn = tx.as_ref().map_or(ctx.snapshot_lsn, |t| t.read_ts);
    match cmd {
        ExtendedCommand::RenameIndex { database, table, old_name, new_name } => {
            let tx = tx.ok_or(DbError::ReadOnly)?;
            let eff_db = database.as_deref().unwrap_or(ctx.database);
            ctx.tenant.check_privilege(eff_db, Some(&table), Privilege::Ddl)?;
            let mut schema = ctx.catalog.get_table_for_update(ctx.tenant.tenant_id, eff_db, &table, tx, ctx.lock_mgr).await?.ok_or(DbError::TableNotFound(table))?;
            if schema.indexes.iter().any(|i| i.name.eq_ignore_ascii_case(&new_name)) {
                return Err(DbError::IndexExists(new_name));
            }
            let idx = schema.indexes.iter_mut().find(|i| i.name.eq_ignore_ascii_case(&old_name))
                .ok_or(DbError::IndexNotFound(old_name))?;
            idx.name = new_name;
            ctx.catalog.save_table_schema(ctx.tenant.tenant_id, &schema, tx, ctx.lock_mgr).await?;
            Ok(ExecutionOutput::empty_ok(tx.read_ts))
        }
        ExtendedCommand::ShowIndexes { table, database } => execute_show_indexes(ctx, tx.as_deref(), &table, database.as_deref(), ro_lsn).await,
        ExtendedCommand::ShowTableStatus { database, like } => execute_show_table_status(ctx, tx.as_deref(), database.as_deref(), like.as_deref(), ro_lsn).await,
        ExtendedCommand::ShowTriggers { database, like } => execute_show_triggers(ctx, tx.as_deref(), database.as_deref(), like.as_deref(), ro_lsn).await,
        ExtendedCommand::ShowEngines => {
            let (rows, _, _) = load_information_schema_table(ctx, tx.as_deref(), "engines", None).await?;
            Ok(simple_rows_out(vec![("Engine","VARCHAR"),("Support","VARCHAR"),("Comment","VARCHAR"),("Transactions","VARCHAR"),("XA","VARCHAR"),("Savepoints","VARCHAR")], rows, ro_lsn))
        }
        ExtendedCommand::ShowCreateDatabase { database } => {
            if !ctx.tenant.can_see_database(&database) { return Err(DbError::Forbidden(format!("access denied to database '{database}'"))); }
            let d = ctx.catalog.get_database_at(ctx.tenant.tenant_id, &database, tx.as_deref(), ctx.catalog_lsn(tx.as_deref())).await?.ok_or(DbError::DatabaseNotFound(database))?;
            Ok(simple_rows_out(vec![("Database","VARCHAR"),("Create Database","TEXT")], vec![vec![Datum::String(d.name.clone()), Datum::String(format!("CREATE DATABASE `{}` DEFAULT CHARACTER SET utf8mb4", d.name))]], ro_lsn))
        }
    }
}

async fn execute_analyze(ctx: &ExecCtx<'_>, tx: Option<&mut Transaction>, an: Analyze) -> DbResult<ExecutionOutput> {
    if ctx.engine.is_read_only() || ctx.tenant.is_read_only() || tx.as_deref().is_some_and(|t| t.read_only) { return Err(DbError::ReadOnly); }
    let lsn = tx.as_ref().map_or(ctx.snapshot_lsn, |t| t.read_ts);
    let (eff_db, tables_to_analyze): (Cow<'_, str>, Vec<TableSchema>) = if let Some(obj) = an.table_name {
        let (edb, tn) = resolve_db_and_table(ctx.database, &obj)?;
        ctx.tenant.check_privilege(&edb, Some(&tn), Privilege::Ddl)?;
        let s = ctx.catalog.get_table_at(ctx.tenant.tenant_id, &edb, &tn, tx.as_deref(), None).await?.ok_or(DbError::TableNotFound(tn))?;
        (edb, vec![s])
    } else {
        ctx.tenant.check_privilege(ctx.database, None, Privilege::Ddl)?;
        (Cow::Borrowed(ctx.database), ctx.catalog.list_tables_at(ctx.tenant.tenant_id, ctx.database, tx.as_deref(), None).await?)
    };
    let mut tx = tx;
    let mut rows = Vec::with_capacity(tables_to_analyze.len());
    for s in tables_to_analyze {
        let st = if let Some(t) = tx.as_deref_mut() {
            let Some(locked) = ctx.catalog.get_table_for_dml(ctx.tenant.tenant_id, &eff_db, &s.name, t, ctx.lock_mgr).await? else { continue; };
            let stats = compute_table_stats_storage(ctx.engine, ctx.tenant.tenant_id, &locked, ctx.engine.visible_lsn(), Some(t)).await?;
            ctx.catalog.save_table_stats_in_tx(ctx.tenant.tenant_id, stats, t, ctx.lock_mgr).await?
        } else {
            let stats = compute_table_stats_storage(ctx.engine, ctx.tenant.tenant_id, &s, ctx.engine.visible_lsn(), None).await?;
            let col_ids: Vec<u16> = s.columns.iter().map(|c| c.col_id).collect();
            match ctx.catalog.save_table_stats_checked(ctx.tenant.tenant_id, &s.name, &col_ids, stats, ctx.lock_mgr).await? {
                Some(arc) => arc,
                None => continue,
            }
        };
        rows.push(vec![
            Datum::String(format!("{eff_db}.{}", s.name)),
            Datum::String("analyze".into()),
            Datum::String("status".into()),
            Datum::String(format!("OK (rows={}, sampled={})", st.row_count, st.sample_rows)),
        ]);
    }
    Ok(simple_rows_out(vec![("Table","VARCHAR"),("Op","VARCHAR"),("Msg_type","VARCHAR"),("Msg_text","VARCHAR")], rows, lsn))
}

pub fn execute_statement<'a>(ctx: &'a ExecCtx<'a>, tx: Option<&'a mut Transaction>, mut stmt: Statement, params: &'a [Datum]) -> Pin<Box<dyn Future<Output = DbResult<ExecutionOutput>> + Send + 'a>> {
    Box::pin(async move {
        bind_params(&mut stmt, params, &mut 0)?;
        let ro_lsn = tx.as_ref().map_or(ctx.snapshot_lsn, |t| t.read_ts); match stmt { Statement::Use(u) => {
            let db = match u { Use::Object(n) | Use::Database(n) | Use::Schema(n) => object_name_last(&n), _ => return Err(DbError::Unsupported("USE syntax".into())) };
            if !db.eq_ignore_ascii_case("information_schema") {
                if !ctx.tenant.can_see_database(&db) { return Err(DbError::Forbidden(format!("access denied to database '{db}'"))); }
                if ctx.catalog.get_database_at(ctx.tenant.tenant_id, &db, tx.as_deref(), ctx.catalog_lsn(tx.as_deref())).await?.is_none() { return Err(DbError::DatabaseNotFound(db)); }
            }
            let mut out = ExecutionOutput::empty_ok(ctx.engine.visible_lsn()); out.new_database = Some(db.to_ascii_lowercase()); Ok(out) }
            Statement::ShowDatabases { show_options, .. } | Statement::ShowSchemas { show_options, .. } => {
                let like = extract_show_opts_like(&show_options);
                let rows = ctx.catalog.list_databases_at(ctx.tenant.tenant_id, tx.as_deref(), ctx.catalog_lsn(tx.as_deref())).await?
                    .into_iter().filter(|d| ctx.tenant.can_see_database(&d.name) && match_show_like(&d.name, like.as_deref()))
                    .map(|d| vec![Datum::String(d.name)]).collect();
                Ok(simple_rows_out(vec![("Database", "VARCHAR")], rows, ro_lsn))
            }
            Statement::ShowTables { full, show_options, .. } => {
                let like = extract_show_opts_like(&show_options);
                let db = show_options.show_in.and_then(|s| s.parent_name).map(|n| object_name_last(&n)).unwrap_or_else(|| ctx.database.into());
                if !ctx.tenant.can_see_database(&db) { return Err(DbError::Forbidden(format!("access denied to database '{db}'"))); }
                let (tables, views) = (ctx.catalog.list_tables_at(ctx.tenant.tenant_id, &db, tx.as_deref(), ctx.catalog_lsn(tx.as_deref())).await?, ctx.catalog.list_views_at(ctx.tenant.tenant_id, &db, tx.as_deref(), ctx.catalog_lsn(tx.as_deref())).await?);
                let mut cols = vec![ColumnMeta { name: format!("Tables_in_{db}"), data_type: "VARCHAR".into() }];
                if full { cols.push(ColumnMeta { name: "Table_type".into(), data_type: "VARCHAR".into() }); }
                let mut rows: Vec<Row> = tables.into_iter().filter(|t| ctx.tenant.can_see_table(&db, &t.name) && match_show_like(&t.name, like.as_deref())).map(|t| if full { vec![Datum::String(t.name), Datum::String("BASE TABLE".into())] } else { vec![Datum::String(t.name)] }).collect();
                rows.extend(views.into_iter().filter(|v| ctx.tenant.can_see_table(&db, &v.name) && match_show_like(&v.name, like.as_deref())).map(|v| if full { vec![Datum::String(v.name), Datum::String("VIEW".into())] } else { vec![Datum::String(v.name)] }));
                Ok(ExecutionOutput { columns: cols, rows, rows_affected: 0, last_insert_id: None, lsn: ro_lsn, new_database: None, executed_ddl: false })
            }
            Statement::ShowViews { show_options, .. } => {
                let like = extract_show_opts_like(&show_options);
                let db = show_options.show_in.and_then(|s| s.parent_name).map(|n| object_name_last(&n)).unwrap_or_else(|| ctx.database.into());
                if !ctx.tenant.can_see_database(&db) { return Err(DbError::Forbidden(format!("access denied to database '{db}'"))); }
                let rows = ctx.catalog.list_views_at(ctx.tenant.tenant_id, &db, tx.as_deref(), ctx.catalog_lsn(tx.as_deref())).await?
                    .into_iter().filter(|v| ctx.tenant.can_see_table(&db, &v.name) && match_show_like(&v.name, like.as_deref()))
                    .map(|v| vec![Datum::String(v.name)]).collect();
                Ok(simple_rows_out(vec![("View", "VARCHAR")], rows, ro_lsn))
            }
            Statement::ShowColumns { show_options, .. } => {
                let like = extract_show_opts_like(&show_options);
                let parent_obj = show_options.show_in.and_then(|s| s.parent_name).ok_or_else(|| DbError::SyntaxError("SHOW COLUMNS missing table name".into()))?;
                let (eff_db, tn) = resolve_db_and_table(ctx.database, &parent_obj)?;
                execute_describe_table(ctx, tx.as_deref(), &eff_db, &tn, like.as_deref(), ro_lsn).await
            }
            Statement::ExplainTable { table_name, .. } => {
                let (eff_db, tn) = resolve_db_and_table(ctx.database, &table_name)?;
                execute_describe_table(ctx, tx.as_deref(), &eff_db, &tn, None, ro_lsn).await
            }
            Statement::ShowVariables { filter, .. } => Ok(execute_show_variables(ctx, extract_show_like_pattern(&filter).as_deref(), ro_lsn)),
            Statement::ShowStatus { filter, .. } => Ok(execute_show_status(ctx, extract_show_like_pattern(&filter).as_deref(), ro_lsn)),
            Statement::ShowCollation { filter } => {
                let like = extract_show_like_pattern(&filter);
                let rows = [("utf8mb4_bin", "utf8mb4", ""), ("utf8mb4_general_ci", "utf8mb4", "Yes"), ("utf8mb4_unicode_ci", "utf8mb4", "")]
                    .into_iter().filter(|(n, _, _)| match_show_like(n, like.as_deref()))
                    .map(|(n, cs, d)| vec![Datum::String(n.into()), Datum::String(cs.into()), Datum::String(d.into())]).collect();
                Ok(simple_rows_out(vec![("Collation","VARCHAR"),("Charset","VARCHAR"),("Default","VARCHAR")], rows, ro_lsn))
            }
            Statement::ShowCreate { obj_type, obj_name } => { let (eff_db, tn) = resolve_db_and_table(ctx.database, &obj_name)?;
            ctx.tenant.check_privilege(&eff_db, Some(&tn), Privilege::Select)?;
            if matches!(obj_type, ShowCreateObject::View) {
            let v = ctx.catalog.get_view_at(ctx.tenant.tenant_id, &eff_db, &tn, tx.as_deref(), ctx.catalog_lsn(tx.as_deref())).await?.ok_or(DbError::TableNotFound(tn))?;
            let cols = if v.columns.is_empty() { String::new() } else { format!(" ({})", v.columns.iter().map(|c| format!("`{c}`")).collect::<Vec<_>>().join(", ")) };
            return Ok(simple_rows_out(vec![("View", "VARCHAR"), ("Create View", "TEXT")], vec![vec![Datum::String(v.name.clone()), Datum::String(format!("CREATE VIEW `{}`{cols} AS {}", v.name, v.query_sql))]], ro_lsn));
            }
            let s = ctx.catalog.get_table_at(ctx.tenant.tenant_id, &eff_db, &tn, tx.as_deref(), ctx.catalog_lsn(tx.as_deref())).await?.ok_or(DbError::TableNotFound(tn))?;
            Ok(simple_rows_out(vec![("Table","VARCHAR"),("Create Table","TEXT")], vec![vec![Datum::String(s.name.clone()), Datum::String(s.show_create_table())]], ro_lsn))
            }
            Statement::Analyze(an) => execute_analyze(ctx, tx, an).await,
            Statement::Explain { format, statement, .. } => execute_explain(ctx, tx.as_deref(), format.as_ref().is_some_and(|f| format!("{f:?}").to_uppercase().contains("JSON")), *statement).await,
            Statement::CreateDatabase { db_name, if_not_exists, .. } => {
                let tx = tx.ok_or(DbError::ReadOnly)?; let dbn = object_name_last(&db_name);
                ctx.tenant.check_privilege(&dbn, None, Privilege::Ddl)?;
                ctx.catalog.create_database(ctx.tenant.tenant_id, &dbn, if_not_exists, tx, ctx.lock_mgr).await?; Ok(ExecutionOutput::empty_ok(tx.read_ts))
            }
            Statement::Set(sqlparser::ast::Set::SingleAssignment { variable, values, .. }) if object_name_last(&variable).eq_ignore_ascii_case("sql_mode") && values.len() == 1 => {
                let v = eval_expr(&values[0], &[], &RowScope::default())?;
                crate::session::set_mode(v.as_str().ok_or_else(|| DbError::TypeError("sql_mode requires a string".into()))?)?;
                Ok(ExecutionOutput::empty_ok(ro_lsn))
            }
            Statement::CreateTable(ct) => execute_create_table(ctx, tx.ok_or(DbError::ReadOnly)?, ct).await, Statement::CreateView(cv) => {
            let tx = tx.ok_or(DbError::ReadOnly)?; let (eff_db, vname) = resolve_db_and_table(ctx.database, &cv.name)?;
            ctx.tenant.check_privilege(&eff_db, Some(&vname), Privilege::Ddl)?;
            let view = ViewSchema { db_id: 0, name: vname, query_sql: cv.query.to_string(), columns: cv.columns.into_iter().map(|c| ident_name(&c.name)).collect() };
            ctx.catalog.create_view(ctx.tenant.tenant_id, &eff_db, view, cv.or_replace || cv.or_alter, cv.if_not_exists, tx, ctx.lock_mgr).await?;
            Ok(ExecutionOutput::empty_ok(tx.read_ts)) } Statement::CreateTrigger(ct) => { let tx = tx.ok_or(DbError::ReadOnly)?;
            let (eff_db, tname) = resolve_db_and_table(ctx.database, &ct.table_name)?;
            let (tr_db, tr_name) = resolve_db_and_table(&eff_db, &ct.name)?;
            if !tr_db.eq_ignore_ascii_case(&eff_db) { return Err(DbError::Unsupported("cross-database CREATE TRIGGER is not supported".into())); }
            ctx.tenant.check_privilege(&eff_db, Some(&tname), Privilege::Ddl)?;
            let timing = match ct.period { Some(TriggerPeriod::Before) => TriggerTiming::Before, Some(TriggerPeriod::After) => TriggerTiming::After, o => return Err(DbError::Unsupported(format!("trigger timing: {o:?}"))) };
            let event = match ct.events.first() { Some(AstTriggerEvent::Insert) => TriggerEvent::Insert, Some(AstTriggerEvent::Update(_)) => TriggerEvent::Update, Some(AstTriggerEvent::Delete) => TriggerEvent::Delete, o => return Err(DbError::Unsupported(format!("trigger event: {o:?}"))) };
            let body_stmts = ct.statements.ok_or_else(|| DbError::SyntaxError("CREATE TRIGGER missing body statement(s)".into()))?;
            validate_trigger_statements(body_stmts.statements(), timing, event)?;
            let body_sql = body_stmts.statements().iter().map(ToString::to_string).collect::<Vec<_>>().join("; ");
            ctx.catalog.create_trigger(ctx.tenant.tenant_id, &eff_db, TriggerSchema { db_id: 0, name: tr_name, table_name: tname, timing, event, body_sql }, ct.or_replace || ct.or_alter, tx, ctx.lock_mgr).await?;
            Ok(ExecutionOutput::empty_ok(tx.read_ts)) }
            Statement::DropTrigger(dt) => {
                let (eff_db, tr_name) = resolve_db_and_table(ctx.database, &dt.trigger_name)?;
                ctx.tenant.check_privilege(&eff_db, None, Privilege::Ddl)?;
                ctx.catalog.drop_trigger(ctx.tenant.tenant_id, &eff_db, &tr_name, dt.if_exists, tx.ok_or(DbError::ReadOnly)?, ctx.lock_mgr).await?; Ok(ExecutionOutput::empty_ok(ro_lsn))
            }
            Statement::CreateIndex(ci) => execute_create_index(ctx, tx.ok_or(DbError::ReadOnly)?, ci).await,
            Statement::AlterIndex { name, operation } => {
                let tx = tx.ok_or(DbError::ReadOnly)?;
                let AlterIndexOperation::RenameIndex { index_name } = operation;
                let (eff_db, old_n) = resolve_db_and_table(ctx.database, &name)?;
                let new_n = object_name_last(&index_name);
                let target_tbl = ctx.catalog.list_tables(ctx.tenant.tenant_id, &eff_db, Some(tx)).await?
                    .into_iter().find(|s| s.indexes.iter().any(|i| i.name.eq_ignore_ascii_case(&old_n))).map(|s| s.name)
                    .ok_or_else(|| DbError::IndexNotFound(old_n.clone()))?;
                execute_extended_command(ctx, Some(tx), ExtendedCommand::RenameIndex { database: Some(eff_db.into_owned()), table: target_tbl, old_name: old_n, new_name: new_n }).await
            }
            Statement::RenameTable(renames) => {
                let tx = tx.ok_or(DbError::ReadOnly)?;
                for r in renames {
                    let (old_db, old_t) = resolve_db_and_table(ctx.database, &r.old_name)?;
                    let (new_db, new_t) = resolve_db_and_table(ctx.database, &r.new_name)?;
                    if !old_db.eq_ignore_ascii_case(&new_db) {
                        return Err(DbError::Unsupported("cross-database RENAME TABLE is not supported".into()));
                    }
                    ctx.tenant.check_privilege(&old_db, Some(&old_t), Privilege::Ddl)?;
                    ctx.tenant.check_privilege(&old_db, Some(&new_t), Privilege::Ddl)?;
                    let _ = ctx.catalog.rename_table(ctx.tenant.tenant_id, &old_db, &old_t, &new_t, tx, ctx.lock_mgr).await?;
                }
                Ok(ExecutionOutput::empty_ok(tx.read_ts))
            }
            Statement::Drop { object_type, if_exists, names, .. } => execute_drop(ctx, tx.ok_or(DbError::ReadOnly)?, object_type, if_exists, names).await,
            Statement::AlterTable(at) => {
                let (eff_db, tname) = resolve_db_and_table(ctx.database, &at.name)?;
                let mut local_ctx = *ctx;
                local_ctx.database = &eff_db;
                execute_alter_table(&local_ctx, tx.ok_or(DbError::ReadOnly)?, &tname, at.operations).await
            }
            Statement::Insert(ins) => execute_insert(ctx, tx.ok_or(DbError::ReadOnly)?, ins).await,
            Statement::Update(upd) => execute_update(ctx, tx.ok_or(DbError::ReadOnly)?, upd.table, upd.assignments, upd.selection, upd.order_by, upd.limit, upd.returning).await,
            Statement::Delete(del) => execute_delete(ctx, tx.ok_or(DbError::ReadOnly)?, del).await,
            Statement::Savepoint { name } => { let tx = tx.ok_or_else(|| DbError::SavepointNotFound(ident_name(&name)))?; tx.set_named_savepoint(ident_name(&name)); Ok(ExecutionOutput::empty_ok(tx.read_ts)) }
            Statement::ReleaseSavepoint { name } => { let tx = tx.ok_or_else(|| DbError::SavepointNotFound(ident_name(&name)))?; tx.release_named_savepoint(&ident_name(&name))?; Ok(ExecutionOutput::empty_ok(tx.read_ts)) }
            Statement::Rollback { savepoint: Some(sp), .. } => { let tx = tx.ok_or_else(|| DbError::SavepointNotFound(ident_name(&sp)))?; tx.rollback_to_named_savepoint(&ident_name(&sp))?; Ok(ExecutionOutput::empty_ok(tx.read_ts)) }
            Statement::Query(q) => Ok(execute_query_with_ctes(ctx, tx, *q, &CteMap::new()).await?.out),
            other => Err(DbError::Unsupported(format!("unsupported SQL statement: {other}"))), } }) }
async fn resolve_fk_ref_cols(ctx: &ExecCtx<'_>, tx: &Transaction, self_table: &str, self_pks: &[String], cols: &[String], ref_table: &str, raw_refs: &[Ident]) -> DbResult<Vec<String>> {
    let parent_opt = if ref_table.eq_ignore_ascii_case(self_table) { None } else { ctx.catalog.get_table_arc(ctx.tenant.tenant_id, ctx.database, ref_table, Some(tx)).await? };
    let ref_cols: Vec<String> = if !raw_refs.is_empty() { raw_refs.iter().map(ident_name).collect() }
    else if ref_table.eq_ignore_ascii_case(self_table) && !self_pks.is_empty() { self_pks.to_vec() }
    else if let Some(ref parent) = parent_opt && !parent.has_implicit_rowid { parent.primary_key.clone() } else { cols.to_vec() };
    if ref_cols.len() != cols.len() { return Err(DbError::SemanticError(format!("FOREIGN KEY column count ({}) != referenced column count ({})", cols.len(), ref_cols.len()))); }
    if let Some(ref parent) = parent_opt {
        for rc in &ref_cols {
            if parent.column_index(rc).is_none() {
                return Err(DbError::ColumnNotFound(format!("{}.{rc}", parent.name)));
            }
        }
    }
    Ok(ref_cols) }
async fn list_tables_for_ddl(ctx: &ExecCtx<'_>, db: &str, tx: &Transaction) -> DbResult<Vec<TableSchema>> {
    let Some(d) = ctx.catalog.get_database(ctx.tenant.tenant_id, db, Some(tx)).await? else { return Ok(Vec::new()); };
    let tbp = encode_table_db_prefix(ctx.tenant.tenant_id, d.db_id);
    let vis = ctx.engine.visible_lsn();
    tx.scan_at(ctx.scoped, &tbp, &prefix_end(&tbp).unwrap(), vis).await?.into_iter().map(|(_, v)| dec_json::<TableSchema>(&v)).collect()
}
async fn delete_prefix(ctx: &ExecCtx<'_>, tx: &mut Transaction, pfx: &[u8]) -> DbResult<()> {
    for (k, _) in tx.scan_at(ctx.scoped, pfx, &prefix_end(pfx).unwrap(), ctx.engine.visible_lsn()).await? { tx.delete(ctx.engine, ctx.scoped, ctx.lock_mgr, k).await?; }
    Ok(()) }
async fn execute_create_table(ctx: &ExecCtx<'_>, tx: &mut Transaction, ct: CreateTable) -> DbResult<ExecutionOutput> {
    if ct.query.is_some() || ct.like.is_some() || ct.clone.is_some() {
        return Err(DbError::Unsupported("CREATE TABLE ... AS SELECT / LIKE / CLONE is not supported".into()));
    }
    if ct.columns.is_empty() {
        return Err(DbError::SyntaxError("CREATE TABLE must define at least one column".into()));
    }
    let (eff_db, table_name) = resolve_db_and_table(ctx.database, &ct.name)?;
    let mut local_ctx = *ctx;
    local_ctx.database = &eff_db;
    let ctx = &local_ctx;
    let (mut columns, mut pk_cols, mut indexes, mut foreign_keys, mut check_constraints, mut next_col_id, mut next_index_id) = (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new(), 1u16, 1u32);
    ctx.tenant.check_privilege(ctx.database, Some(&table_name), Privilege::Ddl)?;
    let tbl_col = match &ct.table_options {
        sqlparser::ast::CreateTableOptions::Plain(options) => options.iter().rev().find_map(|opt| match opt {
            sqlparser::ast::SqlOption::KeyValue { key, value } if matches!(object_name_last(key).as_str(), "COLLATE" | "DEFAULT COLLATE") =>
                Some(Collation::from_name(&value.to_string())),
            _ => None,
        }),
        _ => None,
    }.unwrap_or(Collation::MysqlGeneralCi);
    let mut seen_cols: HashSet<String> = HashSet::with_capacity(ct.columns.len());
    let mut pending_col_fks = Vec::new(); for col in ct.columns {
        let (cname, data_type) = (ident_name(&col.name), sql_type_to_data_type(&col.data_type)?);
        if !seen_cols.insert(cname.to_ascii_lowercase()) {
            return Err(DbError::SemanticError(format!("duplicate column '{cname}'")));
        }
        let (mut nullable, mut def_sql, mut auto_inc, mut is_pk, mut is_uk, mut generated, mut collation) = (true, None, false, false, false, None, if matches!(data_type, DataType::Varchar(_) | DataType::Text | DataType::Enum(_)) { tbl_col } else { Collation::Utf8mb4Bin });
        let mut on_update_precision = None;
        for opt in col.options { match opt.option { ColumnOption::Null => nullable = true, ColumnOption::NotNull => nullable = false,
            ColumnOption::Default(e) => def_sql = Some(e.to_string()), ColumnOption::PrimaryKey(_) => { is_pk = true; nullable = false; }
            ColumnOption::OnUpdate(e) => on_update_precision = Some(timestamp_update_precision(&data_type, &e)?),
            ColumnOption::Unique(_) => is_uk = true,
            ColumnOption::Check(chk) => check_constraints.push(CheckConstraintDef { name: opt.name.map(|n| ident_name(&n)).unwrap_or_else(|| format!("chk_{cname}_{}", check_constraints.len() + 1)), expr_sql: chk.expr.to_string() }),
            ColumnOption::ForeignKey(fk) => pending_col_fks.push((opt.name.map(|n| ident_name(&n)), cname.clone(), fk)),
            ColumnOption::Collation(c) => collation = Collation::from_name(&c.to_string()),
            ColumnOption::DialectSpecific(toks) if toks.iter().any(|t| t.to_string().eq_ignore_ascii_case("AUTO_INCREMENT")) => auto_inc = true,
            ColumnOption::Generated { generation_expr: Some(ge), generation_expr_mode, .. } => generated = Some(GeneratedColumnDef { expr_sql: ge.to_string(), stored: generation_expr_mode.is_some_and(|m| format!("{m:?}").to_ascii_uppercase().contains("STORED")) }),
            other if other.to_string().to_ascii_uppercase().contains("AUTO_INCREMENT") => auto_inc = true, _ => {} } }
        if is_pk { pk_cols.push(cname.clone()); }
        if is_uk && !is_pk { indexes.push(IndexDef { index_id: next_index_id, name: format!("uk_{cname}"), columns: vec![cname.clone()], is_unique: true, kind: IndexKind::BTree, state: IndexState::Ready }); next_index_id += 1; }
        columns.push(ColumnDef { col_id: next_col_id, name: cname, data_type, nullable, default_expr_sql: def_sql, on_update_precision, auto_increment: auto_inc, generated, collation });
        next_col_id += 1; }
    generated_col_eval_order(&columns)?;
    let mut pending_tbl_fks = Vec::new(); for constraint in ct.constraints { match constraint {
            TableConstraint::PrimaryKey(pk) => {
            pk_cols = pk.columns.iter().map(|c| c.column.expr.to_string().trim_matches('`').into()).collect();
            for (i, pkc) in pk_cols.iter().enumerate() {
                if pk_cols[..i].iter().any(|prev| prev.eq_ignore_ascii_case(pkc)) {
                    return Err(DbError::SemanticError(format!("duplicate column '{pkc}' in PRIMARY KEY")));
                }
                let Some(c) = columns.iter_mut().find(|c| c.name.eq_ignore_ascii_case(pkc)) else {
                    return Err(DbError::ColumnNotFound(pkc.clone()));
                };
                c.nullable = false;
            } }
            TableConstraint::Unique(uk) => {
            let (kind, cols) = if uk.columns.len() == 1 && !matches!(uk.columns[0].column.expr, Expr::Identifier(_)) {
            match &uk.columns[0].column.expr { Expr::Nested(inner) => classify_functional_or_mv_index(inner)?, other => classify_functional_or_mv_index(other)? }
            } else { (IndexKind::BTree, uk.columns.iter().map(|c| c.column.expr.to_string().trim_matches('`').into()).collect()) };
            for (i, icn) in cols.iter().enumerate() {
                if !columns.iter().any(|c| c.name.eq_ignore_ascii_case(icn)) { return Err(DbError::ColumnNotFound(icn.clone())); }
                if cols[..i].iter().any(|prev| prev.eq_ignore_ascii_case(icn)) {
                    return Err(DbError::SemanticError(format!("duplicate column '{icn}' in UNIQUE constraint")));
                }
            }
            if matches!(kind, IndexKind::Inverted(_) | IndexKind::MultiValued { .. }) {
                return Err(DbError::Unsupported("UNIQUE is not supported on inverted or multi-valued indexes".into()));
            }
            indexes.push(IndexDef { index_id: next_index_id, name: uk.name.or(uk.index_name).map(|n| ident_name(&n)).unwrap_or_else(|| format!("uk_{next_index_id}")), columns: cols, is_unique: true, kind, state: IndexState::Ready }); next_index_id += 1;
            } TableConstraint::Index(ic) => {
            let is_inv = ic.index_type.as_ref().is_some_and(|t| { let s = t.to_string().to_ascii_uppercase(); s.contains("INVERTED") || s.contains("GIN") })
                || ic.index_options.iter().any(|o| { let s = o.to_string().to_ascii_uppercase(); s.contains("INVERTED") || s.contains("GIN") });
            let (kind, cols) = if is_inv || ic.columns.len() != 1 { (if is_inv { IndexKind::Inverted(InvertedIndexOptions::default()) } else { IndexKind::BTree }, ic.columns.iter().map(|c| c.column.expr.to_string().trim_matches('`').into()).collect()) }
            else { match &ic.columns[0].column.expr { Expr::Identifier(id) => (IndexKind::BTree, vec![ident_name(id)]), Expr::Nested(inner) => classify_functional_or_mv_index(inner)?, other => classify_functional_or_mv_index(other)? } };
            for (i, icn) in cols.iter().enumerate() {
                if !columns.iter().any(|c| c.name.eq_ignore_ascii_case(icn)) { return Err(DbError::ColumnNotFound(icn.clone())); }
                if cols[..i].iter().any(|prev| prev.eq_ignore_ascii_case(icn)) {
                    return Err(DbError::SemanticError(format!("duplicate column '{icn}' in INDEX")));
                }
            }
            if is_inv {
                if cols.len() != 1 { return Err(DbError::Unsupported("inverted index must reference a single JSON column".into())); }
                let col_def = columns.iter().find(|c| c.name.eq_ignore_ascii_case(&cols[0])).unwrap();
                if col_def.data_type != DataType::Json {
                    return Err(DbError::SemanticError(format!("inverted index requires a JSON column, got {} for '{}'", col_def.data_type, cols[0])));
                }
            }
            indexes.push(IndexDef { index_id: next_index_id, name: ic.name.map(|n| ident_name(&n)).unwrap_or_else(|| format!("idx_{next_index_id}")), columns: cols, is_unique: false, kind, state: IndexState::Ready }); next_index_id += 1;
            } TableConstraint::ForeignKey(fk) => pending_tbl_fks.push(fk),
            TableConstraint::Check(chk) => check_constraints.push(CheckConstraintDef { name: chk.name.map(|n| ident_name(&n)).unwrap_or_else(|| format!("chk_{table_name}_{}", check_constraints.len() + 1)), expr_sql: chk.expr.to_string() }),
            _ => {} } } for (opt_name, cname, fk) in pending_col_fks {
        let (fk_db, ref_table) = resolve_db_and_table(ctx.database, &fk.foreign_table)?;
        if !fk_db.eq_ignore_ascii_case(ctx.database) { return Err(DbError::Unsupported("cross-database FOREIGN KEY is not supported".into())); }
        ctx.tenant.check_privilege(ctx.database, Some(&ref_table), Privilege::Select)?;
        let ref_columns = resolve_fk_ref_cols(ctx, tx, &table_name, &pk_cols, std::slice::from_ref(&cname), &ref_table, &fk.referred_columns).await?;
        if ref_table.eq_ignore_ascii_case(&table_name) {
            for rc in &ref_columns { if !columns.iter().any(|c| c.name.eq_ignore_ascii_case(rc)) { return Err(DbError::ColumnNotFound(rc.clone())); } }
        }
        foreign_keys.push(ForeignKeyDef { name: opt_name.unwrap_or_else(|| format!("fk_{table_name}_{cname}")), columns: vec![cname], ref_table, ref_columns, on_delete: map_ref_action(fk.on_delete), on_update: map_ref_action(fk.on_update) });
        } for fk in pending_tbl_fks {
        let cols = fk.columns.iter().map(ident_name).collect::<Vec<_>>();
        for fc in &cols { if !columns.iter().any(|c| c.name.eq_ignore_ascii_case(fc)) { return Err(DbError::ColumnNotFound(fc.clone())); } }
        let (fk_db, ref_table) = resolve_db_and_table(ctx.database, &fk.foreign_table)?;
        if !fk_db.eq_ignore_ascii_case(ctx.database) { return Err(DbError::Unsupported("cross-database FOREIGN KEY is not supported".into())); }
        ctx.tenant.check_privilege(ctx.database, Some(&ref_table), Privilege::Select)?;
        let ref_columns = resolve_fk_ref_cols(ctx, tx, &table_name, &pk_cols, &cols, &ref_table, &fk.referred_columns).await?;
        if ref_table.eq_ignore_ascii_case(&table_name) {
            for rc in &ref_columns { if !columns.iter().any(|c| c.name.eq_ignore_ascii_case(rc)) { return Err(DbError::ColumnNotFound(rc.clone())); } }
        }
        foreign_keys.push(ForeignKeyDef { name: fk.name.map(|n| ident_name(&n)).unwrap_or_else(|| format!("fk_{table_name}_{}", cols.join("_"))), columns: cols, ref_table, ref_columns, on_delete: map_ref_action(fk.on_delete), on_update: map_ref_action(fk.on_update) });
        }
    for column in &columns { validate_enum_definition(column)?; }
    let has_implicit_rowid = pk_cols.is_empty(); if has_implicit_rowid {
        columns.push(ColumnDef { col_id: next_col_id, name: "_rowid".into(), data_type: DataType::BigInt, nullable: false, default_expr_sql: None, on_update_precision: None, auto_increment: true, generated: None, collation: Collation::Utf8mb4Bin });
        next_col_id += 1; pk_cols.push("_rowid".into()); }
    // Lock target table key and referenced parent table keys in canonical sorted order BEFORE scanning inbound FKs
    // so concurrent CREATE TABLE child REFERENCES parent and CREATE TABLE parent serialize deterministically.
    let db_meta = ctx.catalog.get_database(ctx.tenant.tenant_id, ctx.database, Some(tx)).await?.ok_or_else(|| DbError::DatabaseNotFound(ctx.database.into()))?;
    let mut lock_keys: BTreeSet<Bytes> = BTreeSet::new();
    lock_keys.insert(encode_table_key(ctx.tenant.tenant_id, db_meta.db_id, &table_name.to_ascii_lowercase()));
    for fk in &foreign_keys {
        lock_keys.insert(encode_table_key(ctx.tenant.tenant_id, db_meta.db_id, &fk.ref_table.to_ascii_lowercase()));
    }
    for lk in lock_keys { tx.acquire_lock(ctx.lock_mgr, lk, LockMode::Exclusive).await?; }
    let mut self_ref = list_tables_for_ddl(ctx, ctx.database, tx).await?.iter().any(|ex| ex.foreign_keys.iter().any(|efk| efk.ref_table.eq_ignore_ascii_case(&table_name)));
    for fk in &foreign_keys { if fk.ref_table.eq_ignore_ascii_case(&table_name) { self_ref = true; }
        else if let Some(mut parent) = ctx.catalog.get_table_for_update(ctx.tenant.tenant_id, ctx.database, &fk.ref_table, tx, ctx.lock_mgr).await? {
            parent.has_inbound_fks = true; ctx.catalog.save_table_schema(ctx.tenant.tenant_id, &parent, tx, ctx.lock_mgr).await?; } }
    let schema = TableSchema { default_collation: tbl_col, table_id: 0, db_id: 0, name: table_name, columns, primary_key: pk_cols, has_implicit_rowid, indexes, foreign_keys, check_constraints, has_inbound_fks: self_ref, has_triggers: false, next_col_id, next_index_id, blob_inline_threshold_bytes: ctx.blob_inline_threshold };
    ctx.catalog.create_table(ctx.tenant.tenant_id, ctx.database, schema, ct.if_not_exists, tx, ctx.lock_mgr).await?;
    Ok(ExecutionOutput::empty_ok(tx.read_ts)) }
async fn ensure_no_concurrent_table_writes(ctx: &ExecCtx<'_>, tx: &Transaction, table_id: u32, table_name: &str) -> DbResult<()> {
    if tx.isolation == IsolationLevel::ReadCommitted { return Ok(()); }
    let vis = ctx.engine.visible_lsn();
    if vis <= tx.read_ts { return Ok(()); }
    let rp = encode_table_row_prefix(ctx.tenant.tenant_id, table_id);
    let end = prefix_end(&rp).unwrap();
    if !ctx.engine.scan_changes_since(&rp, &end, tx.read_ts, vis).await?.is_empty() {
        return Err(DbError::WriteConflict(format!("table '{table_name}' modified concurrently; retry transaction")));
    }
    Ok(())
}
async fn execute_create_index(ctx: &ExecCtx<'_>, tx: &mut Transaction, ci: CreateIndex) -> DbResult<ExecutionOutput> {
    let (eff_db, tname) = resolve_db_and_table(ctx.database, &ci.table_name)?;
    let mut local_ctx = *ctx;
    local_ctx.database = &eff_db;
    let ctx = &local_ctx;
    ctx.tenant.check_privilege(ctx.database, Some(&tname), Privilege::Ddl)?;
    let mut schema = ctx.catalog.get_table_for_update(ctx.tenant.tenant_id, ctx.database, &tname, tx, ctx.lock_mgr).await?.ok_or(DbError::TableNotFound(tname))?;
    ensure_no_concurrent_table_writes(ctx, tx, schema.table_id, &schema.name).await?;
    let idx_name = ci.name.as_ref().map(object_name_last).unwrap_or_else(|| format!("idx_{}", schema.next_index_id));
    if schema.indexes.iter().any(|i| i.name.eq_ignore_ascii_case(&idx_name)) { return if ci.if_not_exists { Ok(ExecutionOutput::empty_ok(tx.read_ts)) } else { Err(DbError::IndexExists(idx_name)) }; }
    let idx = build_index_def(&schema, &ci, ctx.inverted_index_hint, IndexState::Ready)?;
    schema.next_index_id += 1; schema.indexes.push(idx.clone()); let sp = tx.savepoint();
    if let Err(e) = async { ctx.catalog.save_table_schema(ctx.tenant.tenant_id, &schema, tx, ctx.lock_mgr).await?; backfill_index(ctx, tx, &schema, &idx).await }.await { tx.rollback_to(sp); return Err(e); }
    Ok(ExecutionOutput::empty_ok(tx.read_ts)) }
pub(crate) fn classify_functional_or_mv_index(expr: &Expr) -> DbResult<(IndexKind, Vec<String>)> {
    if let Expr::Cast { expr: inner, data_type, .. } = expr && data_type.to_string().to_ascii_uppercase().ends_with(" ARRAY") {
        let dt = data_type.to_string().to_ascii_uppercase(); let elem_type = match data_type {
            sqlparser::ast::DataType::Array(sqlparser::ast::ArrayElemTypeDef::AngleBracket(t) | sqlparser::ast::ArrayElemTypeDef::SquareBracket(t, _) | sqlparser::ast::ArrayElemTypeDef::Parenthesis(t)) => sql_type_to_data_type(t)?,
            _ if dt.contains("SIGNED") || dt.contains("INT") => DataType::BigInt,
            _ if dt.contains("DOUBLE") || dt.contains("FLOAT") => DataType::Double, _ => DataType::Varchar(None), };
        return Ok((IndexKind::MultiValued { expr_sql: inner.to_string(), elem_type }, Vec::new())); }
    Ok((IndexKind::Functional { expr_sql: expr.to_string() }, Vec::new())) }
async fn execute_drop(ctx: &ExecCtx<'_>, tx: &mut Transaction, object_type: ObjectType, if_exists: bool, names: Vec<ObjectName>) -> DbResult<ExecutionOutput> {
    match object_type { ObjectType::Database | ObjectType::Schema => for n in names { let db_name = object_name_last(&n);
            ctx.tenant.check_privilege(&db_name, None, Privilege::Ddl)?;
            let dropped_tids = ctx.catalog.drop_database_returning_table_ids(ctx.tenant.tenant_id, &db_name, if_exists, tx, ctx.lock_mgr).await?;
            for table_id in dropped_tids {
            delete_prefix(ctx, tx, &encode_table_all_data_prefix(ctx.tenant.tenant_id, table_id)).await?;
            ctx.catalog.invalidate_table_caches(ctx.tenant.tenant_id, table_id);
            if let Some(aa) = ctx.auto_analyze { aa.remove_table(ctx.tenant.tenant_id, table_id); } } },
        ObjectType::Table => for n in names { let (eff_db, tn) = resolve_db_and_table(ctx.database, &n)?;
            ctx.tenant.check_privilege(&eff_db, Some(&tn), Privilege::Ddl)?;
            // Acquire Exclusive catalog lock on target table BEFORE checking inbound FKs (prevents TOCTOU with concurrent CREATE TABLE REFERENCES).
            let locked_tbl = ctx.catalog.get_table_for_update(ctx.tenant.tenant_id, &eff_db, &tn, tx, ctx.lock_mgr).await?;
            if locked_tbl.is_some() {
                for child in list_tables_for_ddl(ctx, &eff_db, tx).await? {
                    if !child.name.eq_ignore_ascii_case(&tn)
                        && let Some(fk) = child.foreign_keys.iter().find(|f| f.ref_table.eq_ignore_ascii_case(&tn))
                    {
                        return Err(DbError::ForeignKeyReferenced(format!("cannot drop table '{tn}': referenced by foreign key '{}' on '{}'", fk.name, child.name)));
                    }
                }
            }
            if let Some(s) = ctx.catalog.drop_table(ctx.tenant.tenant_id, &eff_db, &tn, if_exists, tx, ctx.lock_mgr).await? {
            delete_prefix(ctx, tx, &encode_table_all_data_prefix(ctx.tenant.tenant_id, s.table_id)).await?;
            ctx.catalog.invalidate_table_caches(ctx.tenant.tenant_id, s.table_id);
            if let Some(aa) = ctx.auto_analyze { aa.remove_table(ctx.tenant.tenant_id, s.table_id); } } },
        ObjectType::View => for n in names { let (eff_db, vn) = resolve_db_and_table(ctx.database, &n)?; ctx.tenant.check_privilege(&eff_db, Some(&vn), Privilege::Ddl)?; ctx.catalog.drop_view(ctx.tenant.tenant_id, &eff_db, &vn, if_exists, tx, ctx.lock_mgr).await?; },
        ObjectType::Index => for n in names { let (eff_db, idx_name) = resolve_db_and_table(ctx.database, &n)?; let mut found = false;
            let target_tbl = ctx.catalog.list_tables(ctx.tenant.tenant_id, &eff_db, Some(tx)).await?.into_iter().find(|s| s.indexes.iter().any(|i| i.name.eq_ignore_ascii_case(&idx_name))).map(|s| s.name);
            if let Some(tname) = target_tbl {
            ctx.tenant.check_privilege(&eff_db, Some(&tname), Privilege::Ddl)?;
            if let Some(mut s) = ctx.catalog.get_table_for_update(ctx.tenant.tenant_id, &eff_db, &tname, tx, ctx.lock_mgr).await? && let Some(pos) = s.indexes.iter().position(|i| i.name.eq_ignore_ascii_case(&idx_name)) {
            let rem = s.indexes.remove(pos);
            let pfx = match rem.kind { IndexKind::Inverted(_) | IndexKind::MultiValued { .. } => encode_inverted_index_prefix(ctx.tenant.tenant_id, s.table_id, rem.index_id), _ => encode_index_prefix(ctx.tenant.tenant_id, s.table_id, rem.index_id) };
            delete_prefix(ctx, tx, &pfx).await?;
            if matches!(rem.kind, IndexKind::Inverted(_)) {
                delete_prefix(ctx, tx, &encode_jpath_prefix(ctx.tenant.tenant_id, s.table_id, rem.index_id)).await?;
                ctx.catalog.invalidate_index_path_dict(ctx.tenant.tenant_id, s.table_id, rem.index_id);
            }
            ctx.catalog.save_table_schema(ctx.tenant.tenant_id, &s, tx, ctx.lock_mgr).await?;
            found = true; } }
            if !found && !if_exists { return Err(DbError::IndexNotFound(idx_name)); } },
        other => return Err(DbError::Unsupported(format!("DROP {other:?}"))), } Ok(ExecutionOutput::empty_ok(tx.read_ts)) }
fn expr_sql_refs_col(sql_e: &str, col_name: &str) -> bool {
    parse_single_expr(sql_e).ok().is_some_and(|pe| visit_expressions(&*pe, |e| match e {
        Expr::Identifier(id) if id.value.eq_ignore_ascii_case(col_name) => ControlFlow::Break(()),
        Expr::CompoundIdentifier(ids) if ids.last().is_some_and(|id| id.value.eq_ignore_ascii_case(col_name)) => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    }).is_break())
}

async fn rename_column_refs_in_schema(ctx: &ExecCtx<'_>, tx: &mut Transaction, schema: &mut TableSchema, old_name: &str, new_name: &str) -> DbResult<()> {
    if let Some(ck) = schema.check_constraints.iter().find(|c| expr_sql_refs_col(&c.expr_sql, old_name)) {
        return Err(DbError::SemanticError(format!("cannot rename column '{old_name}': referenced by CHECK constraint '{}'", ck.name)));
    }
    if let Some(gc) = schema.columns.iter().find(|c| !c.name.eq_ignore_ascii_case(new_name) && c.generated.as_ref().is_some_and(|g| expr_sql_refs_col(&g.expr_sql, old_name))) {
        return Err(DbError::SemanticError(format!("cannot rename column '{old_name}': referenced by generated column '{}'", gc.name)));
    }
    if let Some(idx) = schema.indexes.iter().find(|i| match &i.kind { IndexKind::Functional { expr_sql } | IndexKind::MultiValued { expr_sql, .. } => expr_sql_refs_col(expr_sql, old_name), _ => false }) {
        return Err(DbError::SemanticError(format!("cannot rename column '{old_name}': referenced by expression index '{}'", idx.name)));
    }
    for pk in &mut schema.primary_key { if pk.eq_ignore_ascii_case(old_name) { *pk = new_name.into(); } }
    for idx in &mut schema.indexes {
        for c in &mut idx.columns { if c.eq_ignore_ascii_case(old_name) { *c = new_name.into(); } }
    }
    let tbl_name = schema.name.clone();
    for fk in &mut schema.foreign_keys {
        for c in &mut fk.columns { if c.eq_ignore_ascii_case(old_name) { *c = new_name.into(); } }
        if fk.ref_table.eq_ignore_ascii_case(&tbl_name) {
            for rc in &mut fk.ref_columns { if rc.eq_ignore_ascii_case(old_name) { *rc = new_name.into(); } }
        }
    }
    // Update inbound FK ref_columns on child tables referencing this table
    let tbp = encode_table_db_prefix(ctx.tenant.tenant_id, schema.db_id);
    let vis = ctx.engine.visible_lsn();
    let mut child_keys: Vec<Bytes> = tx.scan_at(ctx.scoped, &tbp, &prefix_end(&tbp).unwrap(), vis).await?
        .into_iter()
        .filter_map(|(ck, cv)| {
            let cs: TableSchema = dec_json(&cv).ok()?;
            (cs.table_id != schema.table_id && cs.foreign_keys.iter().any(|fk| fk.ref_table.eq_ignore_ascii_case(&tbl_name) && fk.ref_columns.iter().any(|rc| rc.eq_ignore_ascii_case(old_name)))).then_some(ck)
        }).collect();
    child_keys.sort();
    for ck in child_keys {
        if let Some(cv) = tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, ck.clone(), LockMode::Exclusive).await? {
            let mut cs: TableSchema = dec_json(&cv)?;
            let mut changed = false;
            for fk in &mut cs.foreign_keys {
                if fk.ref_table.eq_ignore_ascii_case(&tbl_name) {
                    for rc in &mut fk.ref_columns {
                        if rc.eq_ignore_ascii_case(old_name) { *rc = new_name.into(); changed = true; }
                    }
                }
            }
            if changed { tx.put(ctx.engine, ctx.scoped, ctx.lock_mgr, ck, enc_json(&cs)?).await?; }
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn apply_modify_or_change_column(
    ctx: &ExecCtx<'_>,
    tx: &mut Transaction,
    schema: &mut TableSchema,
    pfx: &[u8],
    old_name: &str,
    new_name: &str,
    new_dt: DataType,
    options: Vec<ColumnOption>,
) -> DbResult<()> {
    if schema.has_implicit_rowid && old_name.eq_ignore_ascii_case("_rowid") {
        return Err(DbError::SemanticError("cannot modify implicit '_rowid' column".into()));
    }
    let pos = schema.column_index(old_name).ok_or_else(|| DbError::ColumnNotFound(old_name.into()))?;
    if schema.columns[pos].generated.is_some() {
        return Err(DbError::Unsupported(format!("cannot MODIFY/CHANGE generated column '{old_name}'")));
    }
    let renaming = !old_name.eq_ignore_ascii_case(new_name);
    if renaming && (new_name.eq_ignore_ascii_case("_rowid") || schema.column_index(new_name).is_some()) {
        return Err(DbError::SemanticError(format!("invalid or duplicate column '{new_name}'")));
    }
    let is_pk = schema.primary_key.iter().any(|p| p.eq_ignore_ascii_case(old_name));
    let mut nullable = !is_pk;
    let mut def_sql = None;
    let mut auto_inc = false;
    let mut on_update_precision = None;
    let old_collation = schema.columns[pos].collation;
    let mut collation = old_collation;
    let mut explicit_collation = false;
    for opt in options {
        match opt {
            ColumnOption::Null => if !is_pk { nullable = true; },
            ColumnOption::NotNull => nullable = false,
            ColumnOption::Default(e) => def_sql = Some(e.to_string()),
            ColumnOption::OnUpdate(e) => on_update_precision = Some(timestamp_update_precision(&new_dt, &e)?),
            ColumnOption::Collation(c) => { collation = Collation::from_name(&c.to_string()); explicit_collation = true; }
            ColumnOption::DialectSpecific(toks) if toks.iter().any(|t| t.to_string().eq_ignore_ascii_case("AUTO_INCREMENT")) => auto_inc = true,
            ColumnOption::Comment(_) | ColumnOption::CharacterSet(_) => {}
            other if other.to_string().to_ascii_uppercase().contains("AUTO_INCREMENT") => auto_inc = true,
            other => return Err(DbError::Unsupported(format!("ALTER TABLE MODIFY/CHANGE COLUMN option: {other}"))),
        }
    }
    if !explicit_collation {
        if !matches!(new_dt, DataType::Varchar(_) | DataType::Text | DataType::Enum(_)) {
            collation = Collation::Utf8mb4Bin;
        } else if !matches!(schema.columns[pos].data_type, DataType::Varchar(_) | DataType::Text | DataType::Enum(_)) {
            collation = schema.default_collation;
        }
    }
    if is_pk && (schema.columns[pos].data_type != new_dt || old_collation != collation) {
        return Err(DbError::SemanticError(format!("cannot change data type or collation of PRIMARY KEY column '{old_name}'")));
    }
    let type_or_coll_changed = schema.columns[pos].data_type != new_dt || old_collation != collation;
    if type_or_coll_changed {
        for pk_name in &schema.primary_key {
            if let Some(pk_ci) = schema.column_index(pk_name)
                && let Some(ref g) = schema.columns[pk_ci].generated
                && expr_sql_refs_col(&g.expr_sql, old_name)
            {
                return Err(DbError::Unsupported(format!(
                    "cannot change data type or collation of column '{old_name}' referenced by generated PRIMARY KEY column '{pk_name}'"
                )));
            }
        }
    }
    let old_nullable = schema.columns[pos].nullable;
    let old_auto_inc = schema.columns[pos].auto_increment;
    if renaming { rename_column_refs_in_schema(ctx, tx, schema, old_name, new_name).await?; }
    schema.columns[pos].name = new_name.to_string();
    schema.columns[pos].data_type = new_dt.clone();
    schema.columns[pos].nullable = nullable;
    schema.columns[pos].default_expr_sql = def_sql;
    schema.columns[pos].auto_increment = auto_inc;
    schema.columns[pos].on_update_precision = on_update_precision;
    schema.columns[pos].collation = collation;
    validate_enum_definition(&schema.columns[pos])?;

    let mut max_pos_auto_inc: u64 = 0;
    let mut scanned_for_auto_inc = false;
    if type_or_coll_changed || (old_nullable && !nullable) {
        scanned_for_auto_inc = true;
        let has_gen = schema.has_generated_columns();
        let has_stored_gen = schema.columns.iter().any(|c| c.generated.as_ref().is_some_and(|g| g.stored));
        let track_fk_rows = type_or_coll_changed && (!schema.foreign_keys.is_empty() || schema.has_inbound_fks);
        let mut changed_fk_rows: Vec<(Row, Row)> = Vec::new();
        let rows = tx.scan_at(ctx.scoped, pfx, &prefix_end(pfx).unwrap(), ctx.engine.visible_lsn()).await?;
        for (rk, rv) in rows {
            let epk = &rk[pfx.len()..];
            let mut row = decode_row_with_pruning(ctx, Some(tx), schema, epk, &rv, None, true).await?;
            let old_row = track_fk_rows.then(|| row.clone());
            let val = cast_column(&row[pos], &schema.columns[pos])?;
            if !nullable && val.is_null() { return Err(DbError::NotNullViolation(new_name.into())); }
            if auto_inc && !old_auto_inc && let Some(v) = val.as_decimal().and_then(|d| d.to_u64()) { max_pos_auto_inc = max_pos_auto_inc.max(v); }
            row[pos] = val;
            if has_gen {
                populate_generated_columns(schema, &mut row)?;
                if encode_table_pk_suffix(schema, &row).as_ref() != epk {
                    return Err(DbError::Unsupported(format!(
                        "cannot modify column '{old_name}' in a way that changes a generated PRIMARY KEY value"
                    )));
                }
            }
            check_table_constraints(schema, &row)?;
            let mut cells = decode_row_cells_bytes(&rv)?;
            while cells.len() < schema.columns.len() { cells.push(StoredCell::Inline(Datum::Null)); }
            if let StoredCell::BlobRef(ref old_br) = cells[pos] {
                let old_bkey = encode_blob_key(ctx.tenant.tenant_id, schema.table_id, epk, old_br.col_id);
                tx.delete(ctx.engine, ctx.scoped, ctx.lock_mgr, old_bkey).await?;
            }
            cells[pos] = match &row[pos] {
                Datum::Jsonb(jb) if jb.len() > schema.blob_inline_threshold_bytes => {
                    let col_id = schema.columns[pos].col_id;
                    let nr = BlobRef { col_id, byte_len: jb.len() as u32, fingerprint: jb.fingerprint() };
                    tx.put(ctx.engine, ctx.scoped, ctx.lock_mgr, encode_blob_key(ctx.tenant.tenant_id, schema.table_id, epk, col_id), jb.as_bytes().clone()).await?;
                    StoredCell::BlobRef(nr)
                }
                d => StoredCell::Inline(d.clone()),
            };
            if has_stored_gen {
                for (gi, col) in schema.columns.iter().enumerate() {
                    if col.generated.as_ref().is_some_and(|g| g.stored) {
                        if let StoredCell::BlobRef(ref old_br) = cells[gi] {
                            let old_bkey = encode_blob_key(ctx.tenant.tenant_id, schema.table_id, epk, old_br.col_id);
                            tx.delete(ctx.engine, ctx.scoped, ctx.lock_mgr, old_bkey).await?;
                        }
                        cells[gi] = match &row[gi] {
                            Datum::Jsonb(jb) if jb.len() > schema.blob_inline_threshold_bytes => {
                                let nr = BlobRef { col_id: col.col_id, byte_len: jb.len() as u32, fingerprint: jb.fingerprint() };
                                tx.put(ctx.engine, ctx.scoped, ctx.lock_mgr, encode_blob_key(ctx.tenant.tenant_id, schema.table_id, epk, col.col_id), jb.as_bytes().clone()).await?;
                                StoredCell::BlobRef(nr)
                            }
                            d => StoredCell::Inline(d.clone()),
                        };
                    }
                }
            }
            tx.put(ctx.engine, ctx.scoped, ctx.lock_mgr, rk, encode_row_cells(&cells)).await?;
            if let Some(orow) = old_row { changed_fk_rows.push((orow, row)); }
        }
        if type_or_coll_changed {
            let affected_idxs: Vec<IndexDef> = schema.indexes.iter()
                .filter(|i| {
                    i.columns.iter().any(|c| c.eq_ignore_ascii_case(new_name))
                        || match &i.kind {
                            IndexKind::Functional { expr_sql } | IndexKind::MultiValued { expr_sql, .. } => expr_sql_refs_col(expr_sql, new_name),
                            _ => false,
                        }
                        || has_gen
                })
                .cloned()
                .collect();
            for idx in affected_idxs {
                let ipfx = match idx.kind {
                    IndexKind::Inverted(_) | IndexKind::MultiValued { .. } => encode_inverted_index_prefix(ctx.tenant.tenant_id, schema.table_id, idx.index_id),
                    _ => encode_index_prefix(ctx.tenant.tenant_id, schema.table_id, idx.index_id),
                };
                delete_prefix(ctx, tx, &ipfx).await?;
                backfill_index(ctx, tx, schema, &idx).await?;
            }
            if !schema.foreign_keys.is_empty() || schema.has_inbound_fks {
                // Stage updated schema in tx before FK validation/cascading so lookups see the new column type & collation.
                ctx.catalog.save_table_schema(ctx.tenant.tenant_id, schema, tx, ctx.lock_mgr).await?;
            }
            if old_collation != collation && schema.has_inbound_fks {
                for child in list_tables_for_ddl(ctx, ctx.database, tx).await? {
                    let refs_this_col = child.foreign_keys.iter().any(|fk| {
                        fk.ref_table.eq_ignore_ascii_case(&schema.name)
                            && fk.ref_columns.iter().any(|rc| rc.eq_ignore_ascii_case(new_name))
                    });
                    if !refs_this_col { continue; }
                    let Some(locked_child) = ctx.catalog.get_table_for_dml(ctx.tenant.tenant_id, ctx.database, &child.name, tx, ctx.lock_mgr).await? else { continue; };
                    let cpfx = encode_table_row_prefix(ctx.tenant.tenant_id, locked_child.table_id);
                    for (crk, crv) in tx.scan_at(ctx.scoped, &cpfx, &prefix_end(&cpfx).unwrap(), ctx.engine.visible_lsn()).await? {
                        let crow = decode_row_with_pruning(ctx, Some(tx), &locked_child, &crk[cpfx.len()..], &crv, None, true).await?;
                        validate_child_foreign_keys(ctx, tx, &locked_child, &crow).await?;
                    }
                }
            }
            if !changed_fk_rows.is_empty() {
                let trans: Vec<(&Row, &Row)> = changed_fk_rows.iter().map(|(o, n)| (o, n)).collect();
                enforce_parent_foreign_keys_batch(ctx, tx, schema, &trans, 0).await?;
                for (_, nrow) in &changed_fk_rows {
                    validate_child_foreign_keys(ctx, tx, schema, nrow).await?;
                }
            }
        }
    }
    if auto_inc && !old_auto_inc {
        if !scanned_for_auto_inc {
            let mut mask = vec![false; schema.columns.len()];
            mask[pos] = true;
            let rows = tx.scan_at(ctx.scoped, pfx, &prefix_end(pfx).unwrap(), ctx.engine.visible_lsn()).await?;
            for (rk, rv) in rows {
                let row = decode_row_with_mask(ctx, Some(tx), schema, &rk[pfx.len()..], &rv, &mask, true).await?;
                if let Some(v) = row[pos].as_decimal().and_then(|d| d.to_u64()) { max_pos_auto_inc = max_pos_auto_inc.max(v); }
            }
        }
        if max_pos_auto_inc > 0 {
            ctx.catalog.next_auto_increment(ctx.tenant.tenant_id, schema.table_id, Some(max_pos_auto_inc)).await?;
        }
    }
    Ok(())
}

async fn find_max_auto_inc_in_table(ctx: &ExecCtx<'_>, tx: &Transaction, schema: &TableSchema, col_idx: usize) -> DbResult<u64> {
    let pfx = encode_table_row_prefix(ctx.tenant.tenant_id, schema.table_id);
    let end = prefix_end(&pfx).unwrap();
    let scan_ts = ctx.engine.visible_lsn();
    let mut mask = vec![false; schema.columns.len()];
    mask[col_idx] = true;
    let mut row_buf = Vec::with_capacity(schema.columns.len());
    let mut blobs_buf = Vec::new();
    if !schema.has_implicit_rowid
        && schema.primary_key.len() == 1
        && schema.primary_key[0].eq_ignore_ascii_case(&schema.columns[col_idx].name)
    {
        let last = tx.scan_at_ordered(ctx.scoped, &pfx, &end, scan_ts, Some(1), true).await?;
        if let Some((_, rv)) = last.first() {
            decode_row_into(rv, schema.columns.len(), Some(&mask), &mut row_buf, &mut blobs_buf)?;
            if let Some(v) = row_buf[col_idx].as_decimal().and_then(|d| d.to_u64()) {
                return Ok(v);
            }
        }
        return Ok(0);
    }
    let eff_mem = ctx.tenant.quota.max_query_memory_bytes
        .min(ctx.tenant.quota.max_tenant_memory_bytes)
        .max(64 * 1024) as usize;
    let batch_bytes = (eff_mem / 8).clamp(64 * 1024, 1024 * 1024);
    let mut cursor = pfx.clone();
    let mut max_val = 0u64;
    loop {
        ctx.qos.check_deadline()?;
        let page = tx.scan_at_budgeted(ctx.scoped, &cursor, &end, scan_ts, 512, batch_bytes).await?;
        if page.entries.is_empty() { break; }
        let last_k = page.entries.last().unwrap().0.clone();
        let has_more = page.has_more;
        for (_, rv) in &page.entries {
            decode_row_into(rv, schema.columns.len(), Some(&mask), &mut row_buf, &mut blobs_buf)?;
            if let Some(v) = row_buf[col_idx].as_decimal().and_then(|d| d.to_u64()) {
                max_val = max_val.max(v);
            }
        }
        drop(page);
        if !has_more { break; }
        let mut next = BytesMut::with_capacity(last_k.len() + 1);
        next.extend_from_slice(&last_k);
        next.extend_from_slice(&[0]);
        cursor = next.freeze();
    }
    Ok(max_val)
}

async fn reposition_column(
    ctx: &ExecCtx<'_>,
    tx: &mut Transaction,
    schema: &mut TableSchema,
    prefix: &[u8],
    name: &str,
    position: Option<sqlparser::ast::MySQLColumnPosition>,
) -> DbResult<()> {
    use sqlparser::ast::MySQLColumnPosition;
    let Some(position) = position else { return Ok(()) };
    let from = schema
        .column_index(name)
        .ok_or_else(|| DbError::ColumnNotFound(name.into()))?;
    let to = match position {
        MySQLColumnPosition::First => 0,
        MySQLColumnPosition::After(id) => {
            let after = schema
                .column_index(&id.value)
                .filter(|&i| i != from)
                .ok_or_else(|| DbError::ColumnNotFound(id.value.clone()))?;
            if after < from { after + 1 } else { after }
        }
    };
    if to == from {
        return Ok(());
    }
    // Rows are positional; blob keys and indexes reference stable column IDs or names.
    for (key, raw) in tx
        .scan_at(
            ctx.scoped,
            prefix,
            &prefix_end(prefix).unwrap(),
            ctx.engine.visible_lsn(),
        )
        .await?
    {
        let mut cells = decode_row_cells_bytes(&raw)?;
        cells.resize(schema.columns.len(), StoredCell::Inline(Datum::Null));
        let moved = cells.remove(from);
        cells.insert(to, moved);
        tx.put(ctx.engine, ctx.scoped, ctx.lock_mgr, key, encode_row_cells(&cells))
            .await?;
    }
    let moved = schema.columns.remove(from);
    schema.columns.insert(to, moved);
    Ok(())
}

async fn execute_alter_table(ctx: &ExecCtx<'_>, tx: &mut Transaction, table_name: &str, ops: Vec<AlterTableOperation>) -> DbResult<ExecutionOutput> {
    ctx.tenant.check_privilege(ctx.database, Some(table_name), Privilege::Ddl)?;
    let mut schema = ctx.catalog.get_table_for_update(ctx.tenant.tenant_id, ctx.database, table_name, tx, ctx.lock_mgr).await?.ok_or_else(|| DbError::TableNotFound(table_name.into()))?;
    ensure_no_concurrent_table_writes(ctx, tx, schema.table_id, &schema.name).await?;
    let pfx = encode_table_row_prefix(ctx.tenant.tenant_id, schema.table_id);
    let mut renamed_table_to: Option<String> = None;
    let mut schema_changed = false;
    for op in ops {
        if !matches!(op, AlterTableOperation::AutoIncrement { .. }) {
            schema_changed = true;
        }
        match op {
            AlterTableOperation::AddColumn { column_def, column_position, .. } => {
            let cname = ident_name(&column_def.name);
            if schema.column_index(&cname).is_some() { return Err(DbError::SemanticError(format!("duplicate column '{cname}'"))); }
            let dt = sql_type_to_data_type(&column_def.data_type)?;
            let mut on_update_precision = None;
            let (mut nullable, mut def_sql, mut collation) = (true, None, if matches!(dt,DataType::Varchar(_) | DataType::Text | DataType::Enum(_)) { schema.default_collation } else { Collation::Utf8mb4Bin });
            for o in column_def.options { match o.option {
                ColumnOption::Null => nullable = true,
                ColumnOption::NotNull => nullable = false,
                ColumnOption::OnUpdate(e) => on_update_precision = Some(timestamp_update_precision(&dt, &e)?),
                ColumnOption::Default(e) => def_sql = Some(e.to_string()),
                ColumnOption::Collation(c) => collation = Collation::from_name(&c.to_string()),
                ColumnOption::Comment(_) | ColumnOption::CharacterSet(_) => {}
                other => return Err(DbError::Unsupported(format!("ALTER TABLE ADD COLUMN option: {other}"))),
            } }
            let column = ColumnDef { col_id: schema.next_col_id, name: cname.clone(), data_type: dt, nullable, default_expr_sql: def_sql, on_update_precision, auto_increment: false, generated: None, collation };
            validate_enum_definition(&column)?;
            let def_val = default_column_value(&column)?;
            let existing = tx.scan_at(ctx.scoped, &pfx, &prefix_end(&pfx).unwrap(), ctx.engine.visible_lsn()).await?;
            if !existing.is_empty() {
            if !nullable && def_val.is_null() { return Err(DbError::NotNullViolation(cname)); }
            if !def_val.is_null() { let pre_len = schema.columns.len(); for (rk, rv) in existing {
            let mut cells = decode_row_cells_bytes(&rv)?; while cells.len() < pre_len { cells.push(StoredCell::Inline(Datum::Null)); }
            cells.push(StoredCell::Inline(def_val.clone())); tx.put(ctx.engine, ctx.scoped, ctx.lock_mgr, rk, encode_row_cells(&cells)).await?; }
            } }
            schema.columns.push(column);
            schema.next_col_id += 1;
            reposition_column(ctx, tx, &mut schema, &pfx, &cname, column_position).await?; }
            AlterTableOperation::ModifyColumn { col_name, data_type, options, column_position } => {
                let cname = ident_name(&col_name);
                let dt = sql_type_to_data_type(&data_type)?;
                apply_modify_or_change_column(ctx, tx, &mut schema, &pfx, &cname, &cname, dt, options).await?;
                reposition_column(ctx, tx, &mut schema, &pfx, &cname, column_position).await?;
            }
            AlterTableOperation::ChangeColumn { old_name, new_name, data_type, options, column_position } => {
                let (old_n, new_n) = (ident_name(&old_name), ident_name(&new_name));
                let dt = sql_type_to_data_type(&data_type)?;
                apply_modify_or_change_column(ctx, tx, &mut schema, &pfx, &old_n, &new_n, dt, options).await?;
                reposition_column(ctx, tx, &mut schema, &pfx, &new_n, column_position).await?;
            }
            AlterTableOperation::RenameColumn { old_column_name, new_column_name } => {
                let (old_n, new_n) = (ident_name(&old_column_name), ident_name(&new_column_name));
                if schema.has_implicit_rowid && old_n.eq_ignore_ascii_case("_rowid") {
                    return Err(DbError::SemanticError("cannot rename implicit '_rowid' column".into()));
                }
                let pos = schema.column_index(&old_n).ok_or_else(|| DbError::ColumnNotFound(old_n.clone()))?;
                if !old_n.eq_ignore_ascii_case(&new_n) && (new_n.eq_ignore_ascii_case("_rowid") || schema.column_index(&new_n).is_some()) {
                    return Err(DbError::SemanticError(format!("invalid or duplicate column '{new_n}'")));
                }
                rename_column_refs_in_schema(ctx, tx, &mut schema, &old_n, &new_n).await?;
                schema.columns[pos].name = new_n;
            }
            AlterTableOperation::AlterColumn { column_name, op } => {
                let cname = ident_name(&column_name);
                let pos = schema.column_index(&cname).ok_or_else(|| DbError::ColumnNotFound(cname.clone()))?;
                match op {
                    AlterColumnOperation::SetDefault { value } => schema.columns[pos].default_expr_sql = Some(value.to_string()),
                    AlterColumnOperation::DropDefault => schema.columns[pos].default_expr_sql = None,
                    AlterColumnOperation::DropNotNull => {
                        if schema.primary_key.iter().any(|p| p.eq_ignore_ascii_case(&cname)) {
                            return Err(DbError::SemanticError(format!("PRIMARY KEY column '{cname}' cannot be nullable")));
                        }
                        schema.columns[pos].nullable = true;
                    }
                    AlterColumnOperation::SetNotNull => {
                        for (rk, rv) in tx.scan_at(ctx.scoped, &pfx, &prefix_end(&pfx).unwrap(), ctx.engine.visible_lsn()).await? {
                            let row = decode_row_with_pruning(ctx, Some(tx), &schema, &rk[pfx.len()..], &rv, None, true).await?;
                            if row[pos].is_null() { return Err(DbError::NotNullViolation(cname)); }
                        }
                        schema.columns[pos].nullable = false;
                    }
                    AlterColumnOperation::SetDataType { data_type, .. } => {
                        let dt = sql_type_to_data_type(&data_type)?;
                        let mut opts = Vec::new();
                        if !schema.columns[pos].nullable { opts.push(ColumnOption::NotNull); }
                        if let Some(ds) = &schema.columns[pos].default_expr_sql && let Ok(pe) = parse_single_expr(ds) {
                            opts.push(ColumnOption::Default((*pe).clone()));
                        }
                        if schema.columns[pos].auto_increment {
                            opts.push(ColumnOption::DialectSpecific(vec![sqlparser::tokenizer::Token::make_word("AUTO_INCREMENT", None)]));
                        }
                        apply_modify_or_change_column(ctx, tx, &mut schema, &pfx, &cname, &cname, dt, opts).await?;
                    }
                    other => return Err(DbError::Unsupported(format!("ALTER COLUMN {other}"))),
                }
                validate_enum_definition(&schema.columns[pos])?;
            }
            AlterTableOperation::RenameTable { table_name: target } => {
                let (new_db, new_t) = match target { RenameTableNameKind::As(n) | RenameTableNameKind::To(n) => resolve_db_and_table(ctx.database, &n)? };
                if !new_db.eq_ignore_ascii_case(ctx.database) {
                    return Err(DbError::Unsupported("cross-database RENAME TABLE is not supported".into()));
                }
                ctx.tenant.check_privilege(ctx.database, Some(&new_t), Privilege::Ddl)?;
                renamed_table_to = Some(new_t);
            }
            AlterTableOperation::DropColumn { column_names, if_exists, .. } => for cn in column_names {
            let cname = ident_name(&cn); if let Some(pos) = schema.column_index(&cname) {
            if schema.primary_key.iter().any(|p| p.eq_ignore_ascii_case(&cname)) { return Err(DbError::SemanticError(format!("cannot drop PRIMARY KEY column '{cname}'"))); }
            if schema.foreign_keys.iter().any(|f| f.columns.iter().any(|c| c.eq_ignore_ascii_case(&cname))) { return Err(DbError::SemanticError(format!("cannot drop foreign key column '{cname}': drop constraint first"))); }
            for child in list_tables_for_ddl(ctx, ctx.database, tx).await? {
                if child.foreign_keys.iter().any(|f| f.ref_table.eq_ignore_ascii_case(&schema.name) && f.ref_columns.iter().any(|c| c.eq_ignore_ascii_case(&cname))) {
                    return Err(DbError::ForeignKeyReferenced(format!("cannot drop column '{cname}': referenced by foreign key")));
                }
            }
            let expr_refs_col = |sql_e: &str| parse_single_expr(sql_e).ok().is_some_and(|pe| visit_expressions(&*pe, |e| match e {
            Expr::Identifier(id) if id.value.eq_ignore_ascii_case(&cname) => ControlFlow::Break(()),
            Expr::CompoundIdentifier(ids) if ids.last().is_some_and(|id| id.value.eq_ignore_ascii_case(&cname)) => ControlFlow::Break(()),
            _ => ControlFlow::Continue(()), }).is_break());
            if let Some(ck) = schema.check_constraints.iter().find(|c| expr_refs_col(&c.expr_sql)) { return Err(DbError::SemanticError(format!("cannot drop column '{cname}': referenced by CHECK constraint '{}'", ck.name))); }
            if let Some(gc) = schema.columns.iter().find(|c| !c.name.eq_ignore_ascii_case(&cname) && c.generated.as_ref().is_some_and(|g| expr_refs_col(&g.expr_sql))) { return Err(DbError::SemanticError(format!("cannot drop column '{cname}': referenced by generated column '{}'", gc.name))); }
            let mut drop_idxs = Vec::new(); schema.indexes.retain(|i| {
            let u = i.columns.iter().any(|c| c.eq_ignore_ascii_case(&cname)) || match &i.kind { IndexKind::Functional { expr_sql } | IndexKind::MultiValued { expr_sql, .. } => expr_refs_col(expr_sql), _ => false };
            if u { drop_idxs.push((i.index_id, matches!(i.kind, IndexKind::Inverted(_) | IndexKind::MultiValued { .. }), matches!(i.kind, IndexKind::Inverted(_)))); } !u });
            for (iid, is_inv_pfx, is_inverted_kind) in drop_idxs {
            let ipfx = if is_inv_pfx { encode_inverted_index_prefix(ctx.tenant.tenant_id, schema.table_id, iid) } else { encode_index_prefix(ctx.tenant.tenant_id, schema.table_id, iid) };
            delete_prefix(ctx, tx, &ipfx).await?;
            if is_inverted_kind {
                delete_prefix(ctx, tx, &encode_jpath_prefix(ctx.tenant.tenant_id, schema.table_id, iid)).await?;
                ctx.catalog.invalidate_index_path_dict(ctx.tenant.tenant_id, schema.table_id, iid);
            } } let rem_col = schema.columns.remove(pos);
            for (rk, rv) in tx.scan_at(ctx.scoped, &pfx, &prefix_end(&pfx).unwrap(), ctx.engine.visible_lsn()).await? {
            let mut cells = decode_row_cells_bytes(&rv)?; if pos < cells.len() {
            if let StoredCell::BlobRef(_) = cells.remove(pos) { tx.delete(ctx.engine, ctx.scoped, ctx.lock_mgr, encode_blob_key(ctx.tenant.tenant_id, schema.table_id, &rk[pfx.len()..], rem_col.col_id)).await?; }
            tx.put(ctx.engine, ctx.scoped, ctx.lock_mgr, rk, encode_row_cells(&cells)).await?; } }
            } else if !if_exists { return Err(DbError::ColumnNotFound(cname)); } },
            AlterTableOperation::AddConstraint { constraint, .. } => match constraint { TableConstraint::Check(chk) => {
            schema.check_constraints.push(CheckConstraintDef { name: chk.name.map(|n| ident_name(&n)).unwrap_or_else(|| format!("chk_{}_{}", schema.name, schema.check_constraints.len() + 1)), expr_sql: chk.expr.to_string() });
            for (rk, rv) in tx.scan_at(ctx.scoped, &pfx, &prefix_end(&pfx).unwrap(), ctx.engine.visible_lsn()).await? { check_table_constraints(&schema, &decode_row_with_pruning(ctx, Some(tx), &schema, &rk[pfx.len()..], &rv, None, true).await?)?; }
            } TableConstraint::ForeignKey(fk) => {
            let cols = fk.columns.iter().map(ident_name).collect::<Vec<_>>();
            for fc in &cols { if schema.column_index(fc).is_none() { return Err(DbError::ColumnNotFound(fc.clone())); } }
            let (fk_db, ref_table) = resolve_db_and_table(ctx.database, &fk.foreign_table)?;
            if !fk_db.eq_ignore_ascii_case(ctx.database) { return Err(DbError::Unsupported("cross-database FOREIGN KEY is not supported".into())); }
            ctx.tenant.check_privilege(ctx.database, Some(&ref_table), Privilege::Select)?;
            let ref_columns = resolve_fk_ref_cols(ctx, tx, &schema.name, &schema.primary_key, &cols, &ref_table, &fk.referred_columns).await?;
            let is_self_ref_fk = ref_table.eq_ignore_ascii_case(&schema.name);
            let fk_name = fk.name.map(|n| ident_name(&n)).unwrap_or_else(|| format!("fk_{}_{}", schema.name, cols.join("_")));
            let parent_schema = if is_self_ref_fk {
                for rc in &ref_columns { if schema.column_index(rc).is_none() { return Err(DbError::ColumnNotFound(rc.clone())); } }
                schema.has_inbound_fks = true;
                None
            } else {
                let mut parent = ctx.catalog.get_table_for_update(ctx.tenant.tenant_id, ctx.database, &ref_table, tx, ctx.lock_mgr).await?
                    .ok_or_else(|| DbError::ForeignKeyViolation(format!("{fk_name}: referenced table '{ref_table}' not found")))?;
                ensure_no_concurrent_table_writes(ctx, tx, parent.table_id, &parent.name).await?;
                parent.has_inbound_fks = true;
                ctx.catalog.save_table_schema(ctx.tenant.tenant_id, &parent, tx, ctx.lock_mgr).await?;
                Some(parent)
            };
            let new_fk = ForeignKeyDef { name: fk_name, columns: cols, ref_table, ref_columns, on_delete: map_ref_action(fk.on_delete), on_update: map_ref_action(fk.on_update) };
            let parent_ref = parent_schema.as_ref().unwrap_or(&schema);
            validate_fk_for_existing_rows_batched(ctx, tx, &schema, parent_ref, &new_fk).await?;
            schema.foreign_keys.push(new_fk); }
            other => return Err(DbError::Unsupported(format!("ALTER TABLE ADD CONSTRAINT {other}"))), },
            AlterTableOperation::DropConstraint { name, if_exists, .. } => {
            let (cname, b_fk, b_ck) = (ident_name(&name), schema.foreign_keys.len(), schema.check_constraints.len());
            schema.foreign_keys.retain(|f| !f.name.eq_ignore_ascii_case(&cname));
            schema.check_constraints.retain(|c| !c.name.eq_ignore_ascii_case(&cname));
            if schema.foreign_keys.len() == b_fk && schema.check_constraints.len() == b_ck && !if_exists { return Err(DbError::SemanticError(format!("constraint '{cname}' not found"))); }
            }
            AlterTableOperation::AutoIncrement { value, .. } => {
                let next_value: u64 = match &value.value {
                    sqlparser::ast::Value::Number(s, _) => s
                        .parse::<u64>()
                        .map_err(|_| DbError::SemanticError(format!("invalid AUTO_INCREMENT value '{s}' (must be a non-negative integer)")))?,
                    other => return Err(DbError::SemanticError(format!("invalid AUTO_INCREMENT value '{other}' (must be a non-negative integer)"))),
                };
                let auto_col_idx = schema.visible_columns().into_iter().find(|(_, c)| c.auto_increment).map(|(i, _)| i)
                    .or_else(|| schema.columns.iter().position(|c| c.auto_increment));
                if let Some(ci) = auto_col_idx {
                    let table_max = find_max_auto_inc_in_table(ctx, tx, &schema, ci).await?;
                    let floor = next_value.max(table_max.saturating_add(1)).max(1);
                    let _ = ctx.catalog.raise_auto_increment(ctx.tenant.tenant_id, schema.table_id, floor).await?;
                }
            }
            other => return Err(DbError::Unsupported(format!("ALTER TABLE {other}"))), } }
    if schema_changed {
        ctx.catalog.save_table_schema(ctx.tenant.tenant_id, &schema, tx, ctx.lock_mgr).await?;
        if let Some(new_t) = renamed_table_to {
            let _ = ctx.catalog.rename_table(ctx.tenant.tenant_id, ctx.database, &schema.name, &new_t, tx, ctx.lock_mgr).await?;
        }
        ctx.catalog.delete_table_stats_in_tx(ctx.tenant.tenant_id, schema.db_id, schema.table_id, tx, ctx.lock_mgr).await?;
    }
    Ok(ExecutionOutput { executed_ddl: true, ..ExecutionOutput::empty_ok(tx.read_ts) }) }
fn default_column_value(col: &ColumnDef) -> DbResult<Datum> {
    if let Some(sql) = &col.default_expr_sql {
        let value = eval_expr(&*parse_single_expr(sql)?, &[], &RowScope::default())?;
        return cast_column(&value, col);
    }
    if !col.nullable
        && let DataType::Enum(members) = &col.data_type
    {
        return Ok(Datum::Enum(1, members[0].clone()));
    }
    Ok(Datum::Null)
}

fn validate_enum_definition(col: &ColumnDef) -> DbResult<()> {
    let DataType::Enum(members) = &col.data_type else {
        return Ok(());
    };
    let mut seen = HashSet::new();
    for label in members {
        if !seen.insert(normalize_datum_for_collation(
            &Datum::String(label.clone()),
            col.collation,
        )) {
            return Err(DbError::SemanticError(format!("duplicate ENUM member '{label}'")));
        }
    }
    let value = default_column_value(col)?;
    if matches!(value, Datum::Enum(0, _)) || (!col.nullable && value.is_null()) {
        return Err(DbError::SemanticError(format!("invalid default for '{}'", col.name)));
    }
    Ok(())
}

fn cast_column(value: &Datum, col: &ColumnDef) -> DbResult<Datum> {
    if let DataType::Enum(labels) = &col.data_type
        && !value.is_null()
    {
        if let Some(s) = value.as_str() {
            if let Some((i, label)) = labels.iter().enumerate().find(|(_, l)| {
                cmp_datum_collation(&Datum::String((*l).clone()), &Datum::String(s.into()), col.collation)
                    == Ordering::Equal
            }) {
                return Ok(Datum::Enum((i + 1) as u16, label.clone()));
            }
            if let Ok(n) = s.parse::<i64>()
                && let Ok(v) = Datum::Int64(n).cast_to(&col.data_type)
            {
                return Ok(v);
            }
        }
        let cast = value.cast_to(&col.data_type);
        if cast.is_err()
            && !crate::session::sql_mode()
                .split(',')
                .any(|m| m.trim().starts_with("STRICT_"))
        {
            return Ok(Datum::Enum(0, String::new()));
        }
        return cast;
    }
    value.cast_to(&col.data_type)
}

fn timestamp_update_precision(ty: &DataType, expr: &Expr) -> DbResult<u8> {
    if matches!(
        ty,
        DataType::Timestamp | DataType::DateTime | DataType::TimestampFsp(_) | DataType::DateTimeFsp(_)
    ) {
        let sql = expr.to_string().to_ascii_uppercase();
        if sql == "CURRENT_TIMESTAMP" || sql == "CURRENT_TIMESTAMP()" {
            return Ok(0);
        }
        if let Some(p) = sql
            .strip_prefix("CURRENT_TIMESTAMP(")
            .and_then(|s| s.strip_suffix(')'))
            .and_then(|s| s.parse::<u8>().ok())
            .filter(|&p| p <= 6)
        {
            return Ok(p);
        }
    }
    Err(DbError::SemanticError(format!("invalid ON UPDATE {expr} for {ty}")))
}

fn refresh_timestamps(
    ctx: &ExecCtx<'_>,
    schema: &TableSchema,
    old: &[Datum],
    new: &mut [Datum],
    assigned: impl Fn(usize) -> bool,
) {
    if old == new {
        return;
    }
    for (i, col) in schema.columns.iter().enumerate() {
        if let Some(p) = col.on_update_precision
            && !assigned(i)
        {
            let unit = 10_i64.pow(6 - u32::from(p));
            new[i] = Datum::Timestamp(ctx.qos.statement_micros / unit * unit);
        }
    }
}

async fn commit_validated_update(ctx: &ExecCtx<'_>, tx: &mut Transaction, schema: &TableSchema, epk: &[u8], old_row: &Row, old_cells: &[StoredCell], new_row: &mut Row) -> DbResult<()> {
    fire_triggers(ctx, tx, schema, TriggerTiming::Before, TriggerEvent::Update, Some(old_row), Some(new_row)).await?;
    let (eff_cells, eff_row) = if schema.has_triggers {
        let Some(latest) = tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, schema.table_id, epk), LockMode::Exclusive).await? else { return Ok(()); };
        let lc = decode_row_cells_bytes(&latest)?; let lr = decode_row_from_cells(ctx, Some(tx), schema, epk, &lc, None, true).await?; (Some(lc), Some(lr))
        } else { (None, None) }; let (u_row, u_cells) = (eff_row.as_ref().unwrap_or(old_row), eff_cells.as_deref().unwrap_or(old_cells));
    populate_generated_columns(schema, new_row)?; check_not_null(schema, new_row)?; check_table_constraints(schema, new_row)?;
    let _ = apply_row_update(ctx, tx, schema, epk, u_row, u_cells, new_row).await?;
    enforce_parent_foreign_keys(ctx, tx, schema, u_row, Some(new_row), 0).await?;
    if schema.has_inbound_fks && schema.foreign_keys.iter().any(|f| f.ref_table.eq_ignore_ascii_case(&schema.name)) {
        let new_epk = encode_table_pk_suffix(schema, new_row);
        let new_rk = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, schema.table_id, &new_epk);
        if let Some(raw_now) = tx.get_at(ctx.scoped, &new_rk, ctx.engine.visible_lsn()).await? {
            *new_row = decode_row_from_cells(ctx, Some(tx), schema, &new_epk, &decode_row_cells_bytes(&raw_now)?, None, true).await?;
        }
    }
    validate_child_foreign_keys(ctx, tx, schema, new_row).await?;
    fire_triggers(ctx, tx, schema, TriggerTiming::After, TriggerEvent::Update, Some(u_row), Some(new_row)).await }
async fn delete_locked_row_full(ctx: &ExecCtx<'_>, tx: &mut Transaction, schema: &TableSchema, rk: Bytes, epk: &[u8], old_cells: Vec<StoredCell>, old_row: Row) -> DbResult<bool> {
    fire_triggers(ctx, tx, schema, TriggerTiming::Before, TriggerEvent::Delete, Some(&old_row), None).await?;
    let (ec, er) = if schema.has_triggers {
        let Some(lat) = tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, rk, LockMode::Exclusive).await? else { return Ok(false); };
        let lc = decode_row_cells_bytes(&lat)?; let lr = decode_row_from_cells(ctx, Some(tx), schema, epk, &lc, None, true).await?; (lc, lr)
        } else { (old_cells, old_row) }; delete_row_and_indexes(ctx, tx, schema, &er, &ec).await?;
    enforce_parent_foreign_keys(ctx, tx, schema, &er, None, 0).await?;
    fire_triggers(ctx, tx, schema, TriggerTiming::After, TriggerEvent::Delete, Some(&er), None).await?; Ok(true) }
#[allow(clippy::too_many_arguments)]
async fn project_returning_rows(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    schema: &TableSchema,
    alias: Option<&str>,
    returning: &[SelectItem],
    rows: Vec<Row>,
    affected: u64,
    last_id: Option<u64>,
    lsn: Lsn,
) -> DbResult<ExecutionOutput> {
    let scope = table_scope(schema, alias);
    let col_types: Vec<DataType> = schema.columns.iter().map(|c| c.data_type.clone()).collect();
    let empty_ctes = CteMap::new();
    let outer_aliases = HashSet::from([alias.unwrap_or(&schema.name).to_ascii_lowercase()]);
    let (columns, out_rows, _, _) = execute_projection_owned(ctx, tx, returning, rows, &scope, &col_types, &empty_ctes, &outer_aliases).await?;
    Ok(ExecutionOutput { columns, rows: out_rows, rows_affected: affected, last_insert_id: last_id, lsn, new_database: None, executed_ddl: false })
}

async fn execute_insert(ctx: &ExecCtx<'_>, tx: &mut Transaction, ins: Insert) -> DbResult<ExecutionOutput> {
    let orig_ctx = ctx;
    let (eff_db, table_name) = match &ins.table { TableObject::TableName(n) => resolve_db_and_table(ctx.database, n)?, o => return Err(DbError::Unsupported(format!("INSERT target {o}"))) };
    let mut local_ctx = *ctx;
    local_ctx.database = &eff_db;
    let ctx = &local_ctx;
    ctx.tenant.check_privilege(ctx.database, Some(&table_name), Privilege::Insert)?;
    let (replace_into, ignore_errs, on_dup, returning) = (ins.replace_into, ins.ignore, match ins.on { Some(OnInsert::DuplicateKeyUpdate(a)) => Some(a), _ => None }, ins.returning);
    if replace_into || on_dup.is_some() { ctx.tenant.check_privilege(ctx.database, Some(&table_name), Privilege::Update)?; }
    if replace_into { ctx.tenant.check_privilege(ctx.database, Some(&table_name), Privilege::Delete)?; }
    if returning.is_some() { ctx.tenant.check_privilege(ctx.database, Some(&table_name), Privilege::Select)?; }
    let schema = ctx.catalog.get_table_for_dml(ctx.tenant.tenant_id, ctx.database, &table_name, tx, ctx.lock_mgr).await?.ok_or(DbError::TableNotFound(table_name))?;
    check_tenant_quota(ctx)?;
    let targets: Vec<usize> = if ins.columns.is_empty() { schema.visible_columns().into_iter().filter(|(_, c)| c.generated.is_none()).map(|(i, _)| i).collect() }
    else { ins.columns.iter().map(|c| { let cn = object_name_last(c); schema.column_index(&cn).ok_or(DbError::ColumnNotFound(cn)) }).collect::<DbResult<_>>()? };
    let src = ins.source.ok_or_else(|| DbError::SyntaxError("INSERT missing source".into()))?;
    let raw_rows: Vec<Vec<Datum>> = match *src.body {
        SetExpr::Values(v) => {
            let empty_ctes = CteMap::new();
            let mut ins_in_sets = InSetScope::new();
            let mut out = Vec::with_capacity(v.rows.len());
            for rp in v.rows {
                let mut r = Vec::with_capacity(rp.content.len());
                for e in rp.content {
                    let eff = if expr_has_subquery(&e) {
                        materialize_subqueries_impl(orig_ctx, Some(tx), e, None, &empty_ctes, &mut ins_in_sets).await?
                    } else { e };
                    r.push(eval_expr(&eff, &[], &RowScope::default())?);
                }
                out.push(r);
            }
            out
        }
        _ => execute_query_with_ctes(orig_ctx, Some(tx), *src, &CteMap::new()).await?.out.rows, };
    let want_ret = returning.is_some();
    let sp = tx.savepoint(); let res: DbResult<(u64, Option<u64>, Vec<Row>)> = async {
        let (mut affected, mut ids, mut ret_rows) = (0u64, InsertIds::default(), Vec::new());
        for in_row in raw_rows {
            ctx.check_timeout()?;
            if in_row.len() != targets.len() { return Err(DbError::SemanticError(format!("column count ({}) != value count ({})", targets.len(), in_row.len()))); }
            let row_sp = ignore_errs.then(|| tx.savepoint()); let row_res: DbResult<(u64, InsertIds, Option<Row>)> = async {
            let (mut row, mut prov, mut row_last_id) = (vec![Datum::Null; schema.columns.len()], vec![false; schema.columns.len()], InsertIds::default());
            for (&ci, val) in targets.iter().zip(in_row) { row[ci] = cast_column(&val, &schema.columns[ci])?; prov[ci] = true; }
            for (i, col) in schema.columns.iter().enumerate() {
            if col.generated.is_none() && !col.auto_increment && !prov[i] { row[i] = default_column_value(col)?; }
            } fire_triggers(ctx, tx, &schema, TriggerTiming::Before, TriggerEvent::Insert, None, Some(&mut row)).await?;
            let pre_dup_conflict = if !replace_into && on_dup.is_some()
                && schema.columns.iter().enumerate().any(|(i, c)| c.generated.is_none() && c.auto_increment && row[i].is_null())
            {
                let mut probe = row.clone();
                let _ = populate_generated_columns(&schema, &mut probe);
                let pre_pk_has_null = schema.pk_col_indices().into_iter().any(|i| probe[i].is_null());
                if !pre_pk_has_null {
                    let pre_epk = encode_table_pk_suffix(&schema, &probe);
                    let pre_rkey = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, schema.table_id, &pre_epk);
                    if let Some(raw) = tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, pre_rkey, LockMode::Exclusive).await? {
                        Some((pre_epk, raw))
                    } else if let Some(upk) = find_unique_conflict_pk(ctx, tx, &schema, &probe).await?
                        && let Some(raw) = tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, schema.table_id, &upk), LockMode::Exclusive).await?
                    {
                        Some((upk, raw))
                    } else { None }
                } else if let Some(upk) = find_unique_conflict_pk(ctx, tx, &schema, &probe).await?
                    && let Some(raw) = tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, schema.table_id, &upk), LockMode::Exclusive).await?
                {
                    Some((upk, raw))
                } else { None }
            } else { None };
            if pre_dup_conflict.is_none() {
                for (i, col) in schema.columns.iter().enumerate() {
                    if col.generated.is_none() && col.auto_increment { assign_auto_inc_col(ctx, schema.table_id, col, &mut row[i], &mut row_last_id).await?; }
                }
                populate_generated_columns(&schema, &mut row)?;
            } else {
                let _ = populate_generated_columns(&schema, &mut row);
            }
            let (pk_has_null, epk) = (schema.pk_col_indices().into_iter().any(|i| row[i].is_null()), encode_table_pk_suffix(&schema, &row));
            let rkey = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, schema.table_id, &epk); if replace_into {
            check_not_null(&schema, &row)?; check_table_constraints(&schema, &row)?; let mut cpks = Vec::new();
            if !pk_has_null && tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, rkey.clone(), LockMode::Exclusive).await?.is_some() { cpks.push(epk.clone()); }
            for upk in find_all_unique_conflict_pks(ctx, tx, &schema, &row).await? { if !cpks.contains(&upk) { cpks.push(upk); } }
            let mut row_aff = 0u64; for cpk in cpks { let crk = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, schema.table_id, &cpk);
            let Some(old_raw) = tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, crk.clone(), LockMode::Exclusive).await? else { continue; };
            let oc = decode_row_cells_bytes(&old_raw)?; let or = decode_row_from_cells(ctx, Some(tx), &schema, &cpk, &oc, None, true).await?;
            if delete_locked_row_full(ctx, tx, &schema, crk, &cpk, oc, or).await? { row_aff += 1; } }
            let _ = write_row_and_indexes(ctx, tx, &schema, &row, None).await?; validate_child_foreign_keys(ctx, tx, &schema, &row).await?;
            fire_triggers(ctx, tx, &schema, TriggerTiming::After, TriggerEvent::Insert, None, Some(&mut row)).await?;
            return Ok((row_aff + 1, row_last_id, want_ret.then_some(row))); }
            let conflict = if let Some(pc) = pre_dup_conflict { Some(pc) }
            else if !pk_has_null && let Some(raw) = tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, rkey, LockMode::Exclusive).await? { Some((epk.clone(), raw)) }
            else if on_dup.is_some() && let Some(upk) = find_unique_conflict_pk(ctx, tx, &schema, &row).await? && let Some(raw) = tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, schema.table_id, &upk), LockMode::Exclusive).await? { Some((upk, raw)) } else { None };
            if let Some((cpk, old_raw)) = conflict {
            let Some(assigns) = &on_dup else { return Err(DbError::DuplicateKey("PRIMARY".into())); };
            let oc = decode_row_cells_bytes(&old_raw)?; let or = decode_row_from_cells(ctx, Some(tx), &schema, &cpk, &oc, None, true).await?;
            let (mut upd, scope) = (or.clone(), table_scope(&schema, None));
            let empty_ctes = CteMap::new();
            for a in assigns {
                let cn = assignment_col_name(&a.target)?;
                let ci = schema.column_index(&cn).ok_or(DbError::ColumnNotFound(cn))?;
                let mut ve = a.value.clone();
                let mut val_err: Option<DbError> = None;
                let _ = visit_expressions_mut(&mut ve, |e| {
                    if let Expr::Function(f) = e && object_name_last(&f.name).eq_ignore_ascii_case("VALUES") {
                        let args = fn_arg_exprs(&f.args);
                        if args.len() == 1 {
                            let col_opt = match args[0] {
                                Expr::Identifier(id) => Some(id.value.as_str()),
                                Expr::CompoundIdentifier(ids) => ids.last().map(|id| id.value.as_str()),
                                _ => None,
                            };
                            if let Some(col_name) = col_opt {
                                match schema.column_index(col_name) {
                                    Some(vci) => { *e = wrap_column_collation(datum_to_ast_expr(&row[vci]), schema.columns[vci].collation); }
                                    None => { val_err = Some(DbError::ColumnNotFound(col_name.into())); return ControlFlow::Break(()); }
                                }
                            }
                        }
                    }
                    ControlFlow::Continue(())
                });
                if let Some(err) = val_err { return Err(err); }
                let mut rs = InSetScope::new();
                let eff_ve = if expr_has_subquery(&ve) {
                    materialize_subqueries_impl(orig_ctx, Some(tx), ve, Some((&or, &scope)), &empty_ctes, &mut rs).await?
                } else { ve };
                upd[ci] = cast_column(&eval_expr(&eff_ve, &or, &scope)?, &schema.columns[ci])?;
            }
            refresh_timestamps(ctx, &schema, &or, &mut upd, |i| assigns.iter().any(|a| assignment_col_name(&a.target).is_ok_and(|n| schema.columns[i].name.eq_ignore_ascii_case(&n))));
            commit_validated_update(ctx, tx, &schema, &cpk, &or, &oc, &mut upd).await?; Ok((2, InsertIds::default(), want_ret.then_some(upd))) } else {
            check_not_null(&schema, &row)?; check_table_constraints(&schema, &row)?;
            let _ = write_row_and_indexes(ctx, tx, &schema, &row, None).await?; validate_child_foreign_keys(ctx, tx, &schema, &row).await?;
            fire_triggers(ctx, tx, &schema, TriggerTiming::After, TriggerEvent::Insert, None, Some(&mut row)).await?; Ok((1, row_last_id, want_ret.then_some(row))) }
            }.await; match row_res { Ok((a, lid, rr)) => {
                affected += a;
                ids.absorb(lid);
                if let Some(r) = rr { ret_rows.push(r); }
            }
            Err(e) if ignore_errs && matches!(e, DbError::DuplicateKey(_) | DbError::NotNullViolation(_) | DbError::CheckConstraintViolation(_) | DbError::ForeignKeyViolation(_) | DbError::DataOutOfRange(_) | DbError::TypeError(_)) => { if let Some(rsp) = row_sp { tx.rollback_to(rsp); } }
            Err(e) => return Err(e), } } Ok((affected, ids.reported(), ret_rows)) }.await;
    match res {
        Ok((a, lid, ret_rows)) => {
            ctx.notify_table_write(&schema, a);
            if let Some(ret_items) = returning {
                project_returning_rows(ctx, Some(tx), &schema, None, &ret_items, ret_rows, a, lid, tx.read_ts).await
            } else {
                Ok(ExecutionOutput::affected(a, lid, tx.read_ts))
            }
        }
        Err(e) => { tx.rollback_to(sp); Err(e) }
    }
}
fn snapshot_tx_for_dml(tx: &Transaction) -> Transaction {
    let mut c = Transaction::new(tx.tx_id, tx.tenant_id, tx.read_ts, tx.isolation, true, std::time::Duration::from_secs(1));
    c.stmt_read_ts = tx.stmt_read_ts;
    c.observe_read_ts(tx.max_observed_read_ts());
    c.write_buffer = tx.write_buffer.clone_snapshot(); c }
async fn eval_dml_predicate(ctx: &ExecCtx<'_>, pre_tx: Option<&Transaction>, tx: &Transaction, we: &Expr, row: &Row, scope: &RowScope, ctes: &CteMap) -> DbResult<bool> {
    if expr_has_subquery(we) { let mut rs = InSetScope::new();
        let eff = materialize_subqueries_impl(ctx, pre_tx.or(Some(tx)), we.clone(), Some((row, scope)), ctes, &mut rs).await?;
        eval_predicate(&eff, row, scope) } else { eval_predicate(we, row, scope) } }
#[allow(clippy::too_many_arguments)] async fn discover_and_order_dml_pks(
ctx: &ExecCtx<'_>, subq_ctx: &ExecCtx<'_>, tx: &Transaction, pre_tx: Option<&Transaction>, schema: &TableSchema,
eff_rel: &str, scope: &RowScope, selection: Option<&Expr>, order_by: &[OrderByExpr], ctes: &CteMap, ) -> DbResult<Vec<Bytes>> {
    let (scan_ts, ap, max_scan) = (tx.dml_scan_ts(ctx.engine), choose_access_path_for(schema, Some(eff_rel), selection), ctx.tenant.quota.max_scan_rows as usize);
    let mask: Option<Vec<bool>> = selection.filter(|we| !expr_has_subquery(we)).and_then(|we| collect_referenced_col_ids(schema, &[we], false)).map(|ids| schema.columns.iter().map(|c| ids.contains(&c.col_id)).collect());
    let fast_pred = selection.filter(|we| !expr_has_subquery(we)).and_then(|we| CompiledPred::try_compile(we, scope));
    let mut pks = match &ap { AccessPath::TableScan | AccessPath::PkRangeScan { .. } => {
            let pfx = encode_table_row_prefix(ctx.tenant.tenant_id, schema.table_id);
            let (s, e) = match &ap { AccessPath::PkRangeScan { eq_prefix, low, high } => build_prefixed_range_bounds(&pfx, eq_prefix, low, high), _ => (pfx.clone(), prefix_end(&pfx).unwrap()) };
            let (kvs, mut out, mut scanned) = (scan_range_at_limit(ctx, Some(tx), &s, &e, scan_ts, Some(max_scan.saturating_add(1))).await?, Vec::new(), 0usize);
            for (k, v) in kvs { scanned += 1;
            if scanned & 63 == 0 { ctx.check_timeout()?; }
            if scanned > max_scan { return Err(DbError::QueryLimitExceeded(format!("scan exceeded max_scan_rows ({max_scan})"))); }
            let epk = k.slice(pfx.len()..); if let Some(we) = selection {
            let row = decode_opt_mask(ctx, Some(tx), schema, &epk, &v, mask.as_deref(), BlobReadMode::At(scan_ts)).await?;
            if !match &fast_pred { Some(fp) => fp.eval(&row)?, None => eval_dml_predicate(subq_ctx, pre_tx, tx, we, &row, scope, ctes).await? } { continue; }
            } ctx.charge_mem(epk.len() as u64 + 32)?; out.push(epk); } out } _ => { let raw_pks = scan_candidate_pks_at(ctx, Some(tx), schema, &ap, scan_ts).await?;
            let mut out = Vec::with_capacity(raw_pks.len()); for (idx, epk) in raw_pks.into_iter().enumerate() {
            if idx & 63 == 0 { ctx.check_timeout()?; }
            let Some(raw) = tx.get_at(ctx.scoped, &encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, schema.table_id, &epk), scan_ts).await? else { continue; };
            if let Some(we) = selection { let row = decode_opt_mask(ctx, Some(tx), schema, &epk, &raw, mask.as_deref(), BlobReadMode::At(scan_ts)).await?;
            if !match &fast_pred { Some(fp) => fp.eval(&row)?, None => eval_dml_predicate(subq_ctx, pre_tx, tx, we, &row, scope, ctes).await? } { continue; }
            } ctx.charge_mem(epk.len() as u64 + 32)?; out.push(epk); } out } }; if !order_by.is_empty() {
        let dirs: Vec<(bool, Option<bool>)> = order_by.iter().map(|o| (!matches!(o.options.sort, Some(OrderBySort::Desc)), o.options.nulls_first)).collect();
        let cols_ci: Vec<Collation> = order_by.iter().map(|o| expr_collation(&o.expr, scope)).collect();
        let mut keyed = Vec::with_capacity(pks.len()); for (idx, epk) in pks.into_iter().enumerate() {
            if idx & 63 == 0 { ctx.check_timeout()?; }
            let Some(raw) = tx.get_at(ctx.scoped, &encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, schema.table_id, &epk), scan_ts).await? else { continue; };
            let row = decode_row_from_cells(ctx, Some(tx), schema, &epk, &decode_row_cells_bytes(&raw)?, None, BlobReadMode::At(scan_ts)).await?;
            if let Some(we) = selection && !eval_dml_predicate(subq_ctx, pre_tx, tx, we, &row, scope, ctes).await? { continue; }
            let kvec = order_by.iter().map(|o| eval_expr(&o.expr, &row, scope)).collect::<DbResult<Vec<_>>>()?;
            ctx.charge_mem(approx_row_bytes(&kvec) + epk.len() as u64 + 32)?;
            keyed.push((epk, kvec)); }
        keyed.sort_by(|a, b| cmp_key_vecs(&a.1, &b.1, &dirs, &cols_ci)); pks = keyed.into_iter().map(|(k, _)| k).collect(); } Ok(pks) }
fn update_touches_unique_or_pk(schema: &TableSchema, assigns: &[Assignment], eff_rel: &str) -> bool {
    let assigned: Vec<String> = assigns.iter()
        .filter_map(|a| assignment_col_table_checked(&a.target, eff_rel).ok())
        .map(|s| s.to_ascii_lowercase())
        .collect();
    if assigned.is_empty() { return false; }
    let has_gen = schema.has_generated_columns();
    if schema.primary_key.iter().any(|pk| {
        assigned.iter().any(|a| a.eq_ignore_ascii_case(pk))
            || (has_gen && schema.column_index(pk).is_some_and(|ci| schema.columns[ci].generated.is_some()))
    }) {
        return true;
    }
    schema.indexes.iter().filter(|i| i.is_unique && matches!(i.state, IndexState::Ready | IndexState::WriteOnly)).any(|idx| {
        match &idx.kind {
            IndexKind::BTree => idx.columns.iter().any(|ic| {
                assigned.iter().any(|a| a.eq_ignore_ascii_case(ic))
                    || (has_gen && schema.column_index(ic).is_some_and(|ci| schema.columns[ci].generated.is_some()))
            }),
            IndexKind::Functional { expr_sql } | IndexKind::MultiValued { expr_sql, .. } => {
                has_gen || assigned.iter().any(|a| expr_sql_refs_col(expr_sql, a))
            }
            _ => false,
        }
    })
}
enum DmlOp { Update(Vec<Assignment>), Delete }
#[allow(clippy::too_many_arguments)]
async fn execute_dml_scan(ctx: &ExecCtx<'_>, tx: &mut Transaction, rel: &TableFactor, mut op: DmlOp, selection: Option<Expr>, order_by: Vec<OrderByExpr>, limit: Option<Expr>, returning: Option<Vec<SelectItem>>) -> DbResult<ExecutionOutput> {
    let orig_ctx = ctx;
    let (eff_db, tname, alias) = extract_db_table_and_alias(ctx.database, rel)?;
    let mut local_ctx = *ctx;
    local_ctx.database = &eff_db;
    let ctx = &local_ctx;
    ctx.tenant.check_privilege(ctx.database, Some(&tname), match &op { DmlOp::Update(_) => Privilege::Update, DmlOp::Delete => Privilege::Delete })?;
    if returning.is_some() { ctx.tenant.check_privilege(ctx.database, Some(&tname), Privilege::Select)?; }
    let schema = ctx.catalog.get_table_for_dml(ctx.tenant.tenant_id, ctx.database, &tname, tx, ctx.lock_mgr).await?.ok_or(DbError::TableNotFound(tname))?;
    let (eff_rel, empty_ctes, scope) = (alias.as_deref().unwrap_or(&schema.name), CteMap::new(), table_scope(&schema, alias.as_deref()));
    let limit_n = limit.as_ref().map(|e| eval_strict_limit(e, "LIMIT")).transpose()?;
    let (outer_aliases, mut dml_in_sets) = (HashSet::from([eff_rel.to_ascii_lowercase()]), InSetScope::new());
    if let DmlOp::Update(ref mut assigns) = op { for a in assigns {
            if expr_has_subquery(&a.value) && !expr_has_conditional_subquery(&a.value) && !expr_has_correlated_subquery(orig_ctx, Some(tx), &a.value, &outer_aliases, &empty_ctes).await {
            let orig = std::mem::replace(&mut a.value, Expr::Value(Value::Null.into()));
            a.value = materialize_subqueries_impl(orig_ctx, Some(tx), orig, None, &empty_ctes, &mut dml_in_sets).await?; } } }
    let selection = match selection {
        Some(we) if expr_has_subquery(&we) && !expr_has_conditional_subquery(&we) && !expr_has_correlated_subquery(orig_ctx, Some(tx), &we, &outer_aliases, &empty_ctes).await => Some(materialize_subqueries_impl(orig_ctx, Some(tx), we, None, &empty_ctes, &mut dml_in_sets).await?),
        o => o, }; let assign_sq = matches!(&op, DmlOp::Update(a) if a.iter().any(|x| expr_has_subquery(&x.value)));
    let pre_tx = (selection.as_ref().is_some_and(expr_has_subquery) || assign_sq).then(|| snapshot_tx_for_dml(tx));
    let pks = discover_and_order_dml_pks(ctx, orig_ctx, tx, pre_tx.as_ref(), &schema, eff_rel, &scope, selection.as_ref(), &order_by, &empty_ctes).await?;
    let want_ret = returning.is_some();
    let sp = tx.savepoint(); let res: DbResult<(u64, Vec<Row>)> = async {
        let (mut cnt, mut ret_rows) = (0u64, Vec::new());
        if let DmlOp::Update(ref assigns) = op
            && pks.len() > 1
            && limit_n != Some(1)
            && (update_touches_unique_or_pk(&schema, assigns, eff_rel) || schema.has_inbound_fks)
        {
            let mut staged: Vec<(Bytes, Row, Vec<StoredCell>, Row)> = Vec::with_capacity(pks.len());
            for epk in pks {
                ctx.check_timeout()?;
                if limit_n.is_some_and(|l| staged.len() >= l) { break; }
                let rk = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, schema.table_id, &epk);
                let (raw_opt, newly_locked) = tx.lock_and_get_latest_provisional(ctx.engine, ctx.scoped, ctx.lock_mgr, rk.clone(), LockMode::Exclusive).await?;
                let Some(raw) = raw_opt else { if newly_locked { tx.unlock_provisional(ctx.lock_mgr, &rk); } continue; };
                let old_cells = decode_row_cells_bytes(&raw)?;
                let old_row = decode_row_from_cells(ctx, Some(tx), &schema, &epk, &old_cells, None, true).await?;
                if let Some(we) = &selection && !eval_dml_predicate(orig_ctx, pre_tx.as_ref(), tx, we, &old_row, &scope, &empty_ctes).await? {
                    if newly_locked { tx.unlock_provisional(ctx.lock_mgr, &rk); }
                    continue;
                }
                let mut new_row = old_row.clone();
                for a in assigns {
                    let cn = assignment_col_table_checked(&a.target, eff_rel)?;
                    let ci = schema.column_index(&cn).ok_or(DbError::ColumnNotFound(cn))?;
                    let mut rs = InSetScope::new();
                    let ve = if expr_has_subquery(&a.value) { materialize_subqueries_impl(orig_ctx, pre_tx.as_ref(), a.value.clone(), Some((&old_row, &scope)), &empty_ctes, &mut rs).await? } else { a.value.clone() };
                    new_row[ci] = cast_column(&eval_expr(&ve, &old_row, &scope)?, &schema.columns[ci])?;
                }
                refresh_timestamps(ctx, &schema, &old_row, &mut new_row, |i| assigns.iter().any(|a| assignment_col_name(&a.target).is_ok_and(|n| schema.columns[i].name.eq_ignore_ascii_case(&n))));
                fire_triggers(ctx, tx, &schema, TriggerTiming::Before, TriggerEvent::Update, Some(&old_row), Some(&mut new_row)).await?;
                let (eff_cells, eff_row) = if schema.has_triggers {
                    let Some(latest) = tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, rk, LockMode::Exclusive).await? else { continue; };
                    let lc = decode_row_cells_bytes(&latest)?;
                    let lr = decode_row_from_cells(ctx, Some(tx), &schema, &epk, &lc, None, true).await?;
                    (lc, lr)
                } else { (old_cells, old_row) };
                populate_generated_columns(&schema, &mut new_row)?;
                check_not_null(&schema, &new_row)?;
                check_table_constraints(&schema, &new_row)?;
                ctx.charge_mem(approx_row_bytes(&new_row) + approx_row_bytes(&eff_row) + epk.len() as u64 + 64)?;
                staged.push((epk, eff_row, eff_cells, new_row));
            }
            let mut skipped = vec![false; staged.len()];
            for (i, (epk, old_row, old_cells, _)) in staged.iter_mut().enumerate() {
                if schema.has_triggers {
                    let rk = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, schema.table_id, epk);
                    let Some(latest) = tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, rk, LockMode::Exclusive).await? else {
                        skipped[i] = true;
                        continue;
                    };
                    let lc = decode_row_cells_bytes(&latest)?;
                    let lr = decode_row_from_cells(ctx, Some(tx), &schema, epk, &lc, None, true).await?;
                    *old_cells = lc;
                    *old_row = lr;
                }
                delete_row_and_indexes(ctx, tx, &schema, old_row, old_cells).await?;
            }
            for (i, (_, _, _, new_row)) in staged.iter().enumerate() {
                if skipped[i] { continue; }
                let new_epk = encode_table_pk_suffix(&schema, new_row);
                let new_rk = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, schema.table_id, &new_epk);
                if tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, new_rk, LockMode::Exclusive).await?.is_some() {
                    return Err(DbError::DuplicateKey("PRIMARY".into()));
                }
                let _ = write_row_and_indexes_with_epk(ctx, tx, &schema, new_row, None, Some(&new_epk)).await?;
            }
            if schema.has_inbound_fks {
                let transitions: Vec<(&Row, &Row)> = staged.iter().enumerate()
                    .filter(|(i, _)| !skipped[*i])
                    .map(|(_, (_, old_row, _, new_row))| (old_row, new_row))
                    .collect();
                enforce_parent_foreign_keys_batch(ctx, tx, &schema, &transitions, 0).await?;
            }
            let is_self_ref = schema.has_inbound_fks && schema.foreign_keys.iter().any(|f| f.ref_table.eq_ignore_ascii_case(&schema.name));
            for (i, (_, old_row, _, mut new_row)) in staged.into_iter().enumerate() {
                if skipped[i] { continue; }
                if is_self_ref {
                    let new_epk = encode_table_pk_suffix(&schema, &new_row);
                    let new_rk = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, schema.table_id, &new_epk);
                    if let Some(raw_now) = tx.get_at(ctx.scoped, &new_rk, ctx.engine.visible_lsn()).await? {
                        new_row = decode_row_from_cells(ctx, Some(tx), &schema, &new_epk, &decode_row_cells_bytes(&raw_now)?, None, true).await?;
                    }
                }
                validate_child_foreign_keys(ctx, tx, &schema, &new_row).await?;
                fire_triggers(ctx, tx, &schema, TriggerTiming::After, TriggerEvent::Update, Some(&old_row), Some(&mut new_row)).await?;
                cnt += 1;
                if want_ret { ret_rows.push(new_row); }
            }
            return Ok((cnt, ret_rows));
        }
        for epk in pks {
            ctx.check_timeout()?;
            if limit_n.is_some_and(|l| cnt as usize >= l) { break; }
            let rk = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, schema.table_id, &epk);
            let (raw_opt, newly_locked) = tx.lock_and_get_latest_provisional(ctx.engine, ctx.scoped, ctx.lock_mgr, rk.clone(), LockMode::Exclusive).await?;
            let Some(raw) = raw_opt else { if newly_locked { tx.unlock_provisional(ctx.lock_mgr, &rk); } continue; };
            let old_cells = decode_row_cells_bytes(&raw)?;
            let old_row = decode_row_from_cells(ctx, Some(tx), &schema, &epk, &old_cells, None, true).await?;
            if let Some(we) = &selection && !eval_dml_predicate(orig_ctx, pre_tx.as_ref(), tx, we, &old_row, &scope, &empty_ctes).await? {
            if newly_locked { tx.unlock_provisional(ctx.lock_mgr, &rk); } continue; } match &op { DmlOp::Update(assigns) => {
            let mut new_row = old_row.clone(); for a in assigns {
            let cn = assignment_col_table_checked(&a.target, eff_rel)?; let ci = schema.column_index(&cn).ok_or(DbError::ColumnNotFound(cn))?;
            let mut rs = InSetScope::new();
            let ve = if expr_has_subquery(&a.value) { materialize_subqueries_impl(orig_ctx, pre_tx.as_ref(), a.value.clone(), Some((&old_row, &scope)), &empty_ctes, &mut rs).await? } else { a.value.clone() };
            new_row[ci] = cast_column(&eval_expr(&ve, &old_row, &scope)?, &schema.columns[ci])?; }
                refresh_timestamps(ctx, &schema, &old_row, &mut new_row, |i| assigns.iter().any(|a| assignment_col_name(&a.target).is_ok_and(|n| schema.columns[i].name.eq_ignore_ascii_case(&n))));
            commit_validated_update(ctx, tx, &schema, &epk, &old_row, &old_cells, &mut new_row).await?; cnt += 1; if want_ret { ret_rows.push(new_row); } }
            DmlOp::Delete => { let ret_copy = want_ret.then(|| old_row.clone()); if delete_locked_row_full(ctx, tx, &schema, rk, &epk, old_cells, old_row).await? { cnt += 1; if let Some(rc) = ret_copy { ret_rows.push(rc); } } }, } } Ok((cnt, ret_rows))
        }.await;
    if let Some(ref pt) = pre_tx { tx.observe_read_ts(pt.max_observed_read_ts()); }
    match res {
        Ok((c, ret_rows)) => {
            ctx.notify_table_write(&schema, c);
            if let Some(ret_items) = returning {
                project_returning_rows(ctx, Some(tx), &schema, alias.as_deref(), &ret_items, ret_rows, c, None, tx.read_ts).await
            } else {
                Ok(ExecutionOutput::affected(c, None, tx.read_ts))
            }
        }
        Err(e) => { tx.rollback_to(sp); Err(e) }
    } }

struct MultiJoinPart {
    db_name: String,
    schema: Arc<TableSchema>,
    alias_lower: String,
    col_offset: usize,
    pk_col_slot: usize,
}

fn resolve_multi_join_part(parts: &[MultiJoinPart], db_opt: Option<&str>, name_lower: &str) -> DbResult<usize> {
    if let Some(db) = db_opt {
        let matches: Vec<usize> = parts.iter().enumerate()
            .filter(|(_, p)| p.db_name.eq_ignore_ascii_case(db) && (p.alias_lower == name_lower || p.schema.name.eq_ignore_ascii_case(name_lower)))
            .map(|(i, _)| i)
            .collect();
        return match matches.len() {
            1 => Ok(matches[0]),
            0 => Err(DbError::TableNotFound(format!("{db}.{name_lower}"))),
            _ => Err(DbError::SemanticError(format!("ambiguous table '{db}.{name_lower}'"))),
        };
    }
    let alias_matches: Vec<usize> = parts.iter().enumerate().filter(|(_, p)| p.alias_lower == name_lower).map(|(i, _)| i).collect();
    if alias_matches.len() == 1 { return Ok(alias_matches[0]); }
    if alias_matches.len() > 1 { return Err(DbError::SemanticError(format!("ambiguous table '{name_lower}'"))); }
    let name_matches: Vec<usize> = parts.iter().enumerate().filter(|(_, p)| p.schema.name.eq_ignore_ascii_case(name_lower)).map(|(i, _)| i).collect();
    match name_matches.len() {
        1 => Ok(name_matches[0]),
        0 => Err(DbError::TableNotFound(name_lower.to_string())),
        _ => Err(DbError::SemanticError(format!("ambiguous table '{name_lower}'"))),
    }
}

async fn load_joined_rows_with_pks(
    ctx: &ExecCtx<'_>,
    tx: &mut Transaction,
    twj_list: &[TableWithJoins],
    selection: Option<&Expr>,
) -> DbResult<(Vec<MultiJoinPart>, Vec<Row>, RowScope, Vec<DataType>)> {
    let scan_ts = resolve_scan_ts(ctx, Some(tx), true);
    let max_scan = ctx.tenant.quota.max_scan_rows as usize;
    let mut alias_counts: HashMap<String, usize> = HashMap::new();
    for twj in twj_list {
        for f in std::iter::once(&twj.relation).chain(twj.joins.iter().map(|j| &j.relation)) {
            if let Ok((tn, al)) = extract_table_name_and_alias(f) {
                *alias_counts.entry(al.unwrap_or(tn).to_ascii_lowercase()).or_insert(0) += 1;
            }
        }
    }
    let unique_aliases: HashSet<String> = alias_counts.into_iter().filter_map(|(k, c)| (c == 1).then_some(k)).collect();
    let load_one = |schema: Arc<TableSchema>, alias: Option<String>| {
        let pfx = encode_table_row_prefix(ctx.tenant.tenant_id, schema.table_id);
        let scope_base = table_scope(&schema, alias.as_deref());
        let mut types: Vec<DataType> = schema.columns.iter().map(|c| c.data_type.clone()).collect();
        types.push(DataType::Blob);
        let mut bindings = scope_base.bindings;
        bindings.push(ColumnBinding { table_alias: None, col_name: format!("__epk_{}", schema.table_id), index: schema.columns.len(), collation: Collation::Utf8mb4Bin });
        (pfx, RowScope { bindings }, types, alias.unwrap_or_else(|| schema.name.clone()).to_ascii_lowercase())
    };
    let mut parts = Vec::new();
    let mut cur_rows: Option<Vec<Row>> = None;
    let mut cur_scope = RowScope::default();
    let mut cur_types: Vec<DataType> = Vec::new();

    for twj in twj_list {
        let base_offset = cur_types.len();
        let mut twj_rows: Option<Vec<Row>> = None;
        let mut twj_scope = RowScope::default();
        let mut twj_types: Vec<DataType> = Vec::new();
        let mut items: Vec<(&TableFactor, SimpleJoinKind, Option<&Expr>)> = vec![(&twj.relation, SimpleJoinKind::Inner, None)];
        push_joins(&mut items, &twj.joins)?;
        let last_right = items.iter().rposition(|(_, k, _)| *k == SimpleJoinKind::Right);
        for (idx, (factor, kind, on_expr)) in items.into_iter().enumerate() {
            let (eff_db, tname, alias) = extract_db_table_and_alias(ctx.database, factor)?;
            ctx.tenant.check_privilege(&eff_db, Some(&tname), Privilege::Select)?;
            let schema = ctx.catalog.get_table_for_dml(ctx.tenant.tenant_id, &eff_db, &tname, tx, ctx.lock_mgr).await?.ok_or(DbError::TableNotFound(tname))?;
            let (pfx, r_scope, r_types, eff_alias) = load_one(schema.clone(), alias);
            let can_push = (idx == 0 && last_right.is_none()) || (idx > 0 && kind != SimpleJoinKind::Left && last_right.is_none_or(|lr| lr <= idx));
            let pushed = can_push.then(|| extract_pushed_join_filter(factor, selection, &unique_aliases)).flatten();
            let mut ap = pushed.as_ref().map_or(AccessPath::TableScan, |pf| choose_access_path_for(&schema, Some(&eff_alias), Some(pf)));
            let fast_pred = pushed.as_ref().and_then(|pf| CompiledPred::try_compile(pf, &r_scope));
            // INLJ pushdown for multi-table UPDATE/DELETE JOIN: probe right table via PK/Index using driving rows!
            let mut skip_right_scan = false;
            if let Some(ref l_rows) = twj_rows && matches!(kind, SimpleJoinKind::Inner | SimpleJoinKind::Left) {
                if l_rows.is_empty() {
                    skip_right_scan = true;
                } else if l_rows.len() <= INLJ_MAX_DRIVING_ROWS && !matches!(ap, AccessPath::PkPointGet { .. }) && let Some(oe) = on_expr {
                    let lw = twj_types.len();
                    let mut cb = twj_scope.bindings.clone();
                    cb.extend(r_scope.bindings.iter().cloned().map(|mut b| { b.index += lw; b }));
                    let cs = RowScope { bindings: cb };
                    if let Some(jp) = choose_inlj_plan(&schema, &twj_types, &r_types, &twj_scope, &r_scope, &cs, oe) {
                        let pairs = jp.pairs();
                        let (mut seen_keys, mut key_tuples, mut supported) = (HashSet::with_capacity(l_rows.len()), Vec::with_capacity(l_rows.len()), true);
                        for lr in l_rows {
                            let (mut tuple, mut matched) = (Vec::with_capacity(pairs.len()), true);
                            for &(li, ri) in pairs {
                                match inlj_cast_key_datum(&lr[li], &schema.columns[ri]) {
                                    InljKeyCast::Val(d) => tuple.push(d),
                                    InljKeyCast::NoMatch => { matched = false; break; }
                                    InljKeyCast::Unsupported => { supported = false; break; }
                                }
                            }
                            if !supported { break; }
                            if matched && seen_keys.insert(tuple.clone()) { key_tuples.push(tuple); }
                        }
                        if supported {
                            if key_tuples.is_empty() {
                                skip_right_scan = true;
                            } else {
                                match jp {
                                    JoinIndexPlan::PkPoint { .. } => ap = AccessPath::PkMultiPointGet { pk_vals_list: key_tuples },
                                    JoinIndexPlan::SecondaryIndex { index, .. } => ap = AccessPath::IndexMultiPointScan { index, prefix_list: key_tuples },
                                    JoinIndexPlan::PkPrefix { .. } if key_tuples.len() == 1 => {
                                        ap = AccessPath::PkRangeScan { eq_prefix: key_tuples.pop().unwrap(), low: RangeBound::Unbounded, high: RangeBound::Unbounded };
                                    }
                                    JoinIndexPlan::PkPrefix { .. } => {}
                                }
                            }
                        }
                    }
                }
            }
            let mut r_rows = Vec::new();
            if !skip_right_scan { match &ap {
                AccessPath::TableScan | AccessPath::PkRangeScan { .. } => {
                    let (s, e) = match &ap {
                        AccessPath::PkRangeScan { eq_prefix, low, high } => build_prefixed_range_bounds(&pfx, eq_prefix, low, high),
                        _ => (pfx.clone(), prefix_end(&pfx).unwrap()),
                    };
                    let kvs = scan_range_at_limit(ctx, Some(tx), &s, &e, scan_ts, Some(max_scan.saturating_add(1))).await?;
                    if kvs.len() > max_scan { return Err(DbError::QueryLimitExceeded(format!("scan exceeded max_scan_rows ({max_scan})"))); }
                    r_rows.reserve(kvs.len());
                    for (k, v) in kvs {
                        ctx.check_timeout()?;
                        let epk = k.slice(pfx.len()..);
                        let mut row = decode_row_with_pruning(ctx, Some(tx), &schema, &epk, &v, None, BlobReadMode::At(scan_ts)).await?;
                        if let Some(ref fp) = fast_pred { if !fp.eval(&row)? { continue; } }
                        else if let Some(ref pf) = pushed && !eval_predicate(pf, &row, &r_scope)? { continue; }
                        row.push(Datum::Bytes(epk));
                        ctx.charge_mem(approx_row_bytes(&row))?;
                        r_rows.push(row);
                    }
                }
                _ => {
                    let pks = scan_candidate_pks_at(ctx, Some(tx), &schema, &ap, scan_ts).await?;
                    r_rows.reserve(pks.len());
                    for epk in pks {
                        ctx.check_timeout()?;
                        let rk = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, schema.table_id, &epk);
                        let Some(v) = tx.get_at(ctx.scoped, &rk, scan_ts).await? else { continue; };
                        let mut row = decode_row_with_pruning(ctx, Some(tx), &schema, &epk, &v, None, BlobReadMode::At(scan_ts)).await?;
                        if let Some(ref fp) = fast_pred { if !fp.eval(&row)? { continue; } }
                        else if let Some(ref pf) = pushed && !eval_predicate(pf, &row, &r_scope)? { continue; }
                        row.push(Datum::Bytes(epk));
                        ctx.charge_mem(approx_row_bytes(&row))?;
                        r_rows.push(row);
                    }
                }
            } }
            let col_offset = base_offset + twj_types.len();
            let pk_col_slot = col_offset + schema.columns.len();
            parts.push(MultiJoinPart { db_name: eff_db.into_owned(), schema, alias_lower: eff_alias, col_offset, pk_col_slot });
            match twj_rows.take() {
                None => { twj_rows = Some(r_rows); twj_scope = r_scope; twj_types = r_types; }
                Some(l_rows) => {
                    let (lw, rw) = (twj_types.len(), r_types.len());
                    let mut cb = twj_scope.bindings.clone();
                    cb.extend(r_scope.bindings.iter().cloned().map(|mut b| { b.index += lw; b }));
                    let cs = RowScope { bindings: cb };
                    let joined = execute_join_op(ctx, kind, l_rows, r_rows, lw, rw, &twj_types, &r_types, &twj_scope, &r_scope, &cs, on_expr, false, false)?;
                    twj_rows = Some(joined);
                    twj_types.extend(r_types);
                    twj_scope = cs;
                }
            }
        }
        let twj_final = twj_rows.unwrap_or_default();
        match cur_rows.take() {
            None => { cur_rows = Some(twj_final); cur_scope = twj_scope; cur_types = twj_types; }
            Some(l_rows) => {
                let (lw, rw) = (cur_types.len(), twj_types.len());
                let mut cb = cur_scope.bindings.clone();
                cb.extend(twj_scope.bindings.iter().cloned().map(|mut b| { b.index += lw; b }));
                let cs = RowScope { bindings: cb };
                let joined = execute_join_op(ctx, SimpleJoinKind::Inner, l_rows, twj_final, lw, rw, &cur_types, &twj_types, &cur_scope, &twj_scope, &cs, None, false, false)?;
                cur_rows = Some(joined);
                cur_types.extend(twj_types);
                cur_scope = cs;
            }
        }
    }
    let mut rows = cur_rows.unwrap_or_default();
    if let Some(we) = selection {
        let empty_ctes = CteMap::new();
        rows = filter_rows_with_unnest(ctx, Some(tx), rows, we, &cur_scope, &empty_ctes).await?;
    }
    Ok((parts, rows, cur_scope, cur_types))
}

#[allow(clippy::too_many_arguments)]
async fn execute_update(ctx: &ExecCtx<'_>, tx: &mut Transaction, table: TableWithJoins, assignments: Vec<Assignment>, selection: Option<Expr>, order_by: Vec<OrderByExpr>, limit: Option<Expr>, returning: Option<Vec<SelectItem>>) -> DbResult<ExecutionOutput> {
    if table.joins.is_empty() {
        return execute_dml_scan(ctx, tx, &table.relation, DmlOp::Update(assignments), selection, order_by, limit, returning).await;
    }
    if returning.is_some() { return Err(DbError::Unsupported("RETURNING is not supported with multi-table UPDATE ... JOIN".into())); }
    if !order_by.is_empty() || limit.is_some() { return Err(DbError::Unsupported("ORDER BY / LIMIT is not supported with multi-table UPDATE ... JOIN".into())); }
    // Pre-check Update privilege on explicitly qualified target tables before scanning
    let pre_factors: Vec<(String, String, String)> = std::iter::once(&table.relation)
        .chain(table.joins.iter().map(|j| &j.relation))
        .filter_map(|f| extract_db_table_and_alias(ctx.database, f).ok().map(|(db, tn, al)| (al.unwrap_or_else(|| tn.clone()).to_ascii_lowercase(), db.into_owned(), tn)))
        .collect();
    for a in &assignments {
        if let AssignmentTarget::ColumnName(obj) = &a.target && obj.0.len() >= 2 {
            let tclean = obj.0[obj.0.len() - 2].to_string().trim_matches('`').to_ascii_lowercase();
            if let Some((_, dbn, tname)) = pre_factors.iter().find(|(al, _, _)| *al == tclean).or_else(|| pre_factors.iter().find(|(_, _, tn)| tn.eq_ignore_ascii_case(&tclean))) {
                ctx.tenant.check_privilege(dbn, Some(tname), Privilege::Update)?;
            }
        }
    }
    let (parts, joined_rows, scope, _types) = load_joined_rows_with_pks(ctx, tx, std::slice::from_ref(&table), selection.as_ref()).await?;
    let mut grouped: Vec<(usize, usize, Expr)> = Vec::with_capacity(assignments.len());
    let mut target_parts: BTreeSet<usize> = BTreeSet::new();
    for a in assignments {
        let AssignmentTarget::ColumnName(obj) = &a.target else { return Err(DbError::Unsupported(format!("assignment target {}", a.target))); };
        let (part_idx, col_idx) = if obj.0.len() >= 2 {
            let db_opt = (obj.0.len() >= 3).then(|| obj.0[obj.0.len() - 3].to_string().trim_matches('`').to_ascii_lowercase());
            let tbl_clean = obj.0[obj.0.len() - 2].to_string().trim_matches('`').to_ascii_lowercase();
            let col_n = object_name_last(obj);
            let pi = resolve_multi_join_part(&parts, db_opt.as_deref(), &tbl_clean)?;
            let ci = parts[pi].schema.column_index(&col_n).ok_or(DbError::ColumnNotFound(col_n))?;
            (pi, ci)
        } else {
            let col_n = object_name_last(obj);
            let matches: Vec<(usize, usize)> = parts.iter().enumerate().filter_map(|(pi, p)| p.schema.column_index(&col_n).map(|ci| (pi, ci))).collect();
            if matches.is_empty() { return Err(DbError::ColumnNotFound(col_n)); }
            if matches.len() > 1 { return Err(DbError::SemanticError(format!("column '{col_n}' in field list is ambiguous"))); }
            matches[0]
        };
        target_parts.insert(part_idx);
        grouped.push((part_idx, col_idx, a.value));
    }
    for &pi in &target_parts {
        ctx.tenant.check_privilege(&parts[pi].db_name, Some(&parts[pi].schema.name), Privilege::Update)?;
    }
    let has_rhs_sq = grouped.iter().any(|(_, _, e)| expr_has_subquery(e));
    let pre_tx = (has_rhs_sq || selection.as_ref().is_some_and(expr_has_subquery)).then(|| snapshot_tx_for_dml(tx));
    let mut join_ons: Vec<(usize, usize, SimpleJoinKind, Expr)> = Vec::new();
    {
        let mut items: Vec<(&TableFactor, SimpleJoinKind, Option<&Expr>)> = vec![(&table.relation, SimpleJoinKind::Inner, None)];
        push_joins(&mut items, &table.joins)?;
        for (pi, (_, kind, on_opt)) in items.into_iter().enumerate() {
            if let Some(oe) = on_opt { join_ons.push((0, pi, kind, oe.clone())); }
        }
    }
    let empty_ctes = CteMap::new();
    let sp = tx.savepoint();
    let res: DbResult<u64> = async {
        // Phase 1: Lock ALL participating physical rows globally in canonical (table_id, orig_epk) order
        // and re-validate ON / WHERE against the true pre-statement locked versions BEFORE mutating any row
        // (prevents 1:N join-key updates from invalidating sibling rows on later iterations).
        let mut global_lock_plan: BTreeMap<(TableId, Bytes), (Bytes, bool, Arc<TableSchema>)> = BTreeMap::new();
        for jrow in &joined_rows {
            for (pi, p) in parts.iter().enumerate() {
                if let Datum::Bytes(orig_epk) = &jrow[p.pk_col_slot] {
                    let rk = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, p.schema.table_id, orig_epk);
                    let is_tgt = target_parts.contains(&pi);
                    global_lock_plan.entry((p.schema.table_id, orig_epk.clone()))
                        .and_modify(|e| { e.1 |= is_tgt; })
                        .or_insert((rk, is_tgt, p.schema.clone()));
                }
            }
        }
        let mut prov_locks: HashMap<(TableId, Bytes), (Bytes, bool)> = HashMap::with_capacity(global_lock_plan.len());
        let mut pre_stmt_data: HashMap<(TableId, Bytes), (Vec<StoredCell>, Row)> = HashMap::with_capacity(global_lock_plan.len());
        for ((tid_k, orig_epk), (rk, is_tgt, schema)) in global_lock_plan {
            ctx.check_timeout()?;
            let mode = if is_tgt { LockMode::Exclusive } else { LockMode::Shared };
            let (raw_opt, newly) = tx.lock_and_get_latest_provisional(ctx.engine, ctx.scoped, ctx.lock_mgr, rk.clone(), mode).await?;
            prov_locks.insert((tid_k, orig_epk.clone()), (rk, newly));
            if let Some(raw) = raw_opt {
                let cells = decode_row_cells_bytes(&raw)?;
                let row = decode_row_from_cells(ctx, Some(tx), &schema, &orig_epk, &cells, None, true).await?;
                pre_stmt_data.insert((tid_k, orig_epk), (cells, row));
            }
        }
        type ValidJoinTuple = (Row, Vec<Option<(TableId, Bytes)>>);
        let mut valid_tuples: Vec<ValidJoinTuple> = Vec::with_capacity(joined_rows.len());
        let mut used_keys: HashSet<(TableId, Bytes)> = HashSet::new();
        for mut jrow in joined_rows {
            ctx.check_timeout()?;
            let mut part_keys: Vec<Option<(TableId, Bytes)>> = vec![None; parts.len()];
            let mut row_missing = false;
            for (pi, p) in parts.iter().enumerate() {
                if let Datum::Bytes(orig_epk) = &jrow[p.pk_col_slot] {
                    let k = (p.schema.table_id, orig_epk.clone());
                    let Some((_, row)) = pre_stmt_data.get(&k) else { row_missing = true; break; };
                    for (ci, v) in row.iter().enumerate() { jrow[p.col_offset + ci] = v.clone(); }
                    part_keys[pi] = Some(k);
                }
            }
            if row_missing { continue; }
            let mut valid = true;
            for (twj_start, rhs_pi, _kind, on_e) in &join_ons {
                let should_check = part_keys[*rhs_pi].is_some() && part_keys[*twj_start..*rhs_pi].iter().any(Option::is_some);
                if should_check && !eval_predicate(on_e, &jrow, &scope)? { valid = false; break; }
            }
            if valid && let Some(ref we) = selection {
                valid = eval_dml_predicate(ctx, pre_tx.as_ref(), tx, we, &jrow, &scope, &empty_ctes).await?;
            }
            if valid {
                for pk in part_keys.iter().flatten() { used_keys.insert(pk.clone()); }
                valid_tuples.push((jrow, part_keys));
            }
        }
        for (k, (rk, newly)) in prov_locks {
            if newly && !used_keys.contains(&k) { tx.unlock_provisional(ctx.lock_mgr, &rk); }
        }
        // Phase 2: Apply assignments at most once per distinct physical target row (MySQL UPDATE ... JOIN semantics).
        let mut live_pk: HashMap<(TableId, Bytes), Bytes> = HashMap::new();
        let mut live_data: HashMap<(TableId, Bytes), (Vec<StoredCell>, Row)> = pre_stmt_data;
        let mut touched_distinct: HashSet<(TableId, Bytes)> = HashSet::new();
        let any_side_effects = parts.iter().any(|p| p.schema.has_triggers || p.schema.has_inbound_fks);
        for (mut jrow, part_keys) in valid_tuples {
            ctx.check_timeout()?;
            let mut pending_parts: Vec<usize> = Vec::new();
            for &pi in &target_parts {
                if let Some(ref k) = part_keys[pi] && !touched_distinct.contains(k) {
                    pending_parts.push(pi);
                }
            }
            if pending_parts.is_empty() { continue; }
            for (pi, pk_info) in part_keys.iter().enumerate() {
                if let Some((tid_k, orig_epk)) = pk_info {
                    let cur_epk = live_pk.get(&(*tid_k, orig_epk.clone())).cloned().unwrap_or_else(|| orig_epk.clone());
                    let row_ref = if any_side_effects {
                        let rk = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, *tid_k, &cur_epk);
                        if let Some(raw) = tx.get_at(ctx.scoped, &rk, ctx.engine.visible_lsn()).await? {
                            let c = decode_row_cells_bytes(&raw)?;
                            let r = decode_row_from_cells(ctx, Some(tx), &parts[pi].schema, &cur_epk, &c, None, true).await?;
                            live_data.insert((*tid_k, orig_epk.clone()), (c, r));
                        }
                        live_data.get(&(*tid_k, orig_epk.clone())).map(|(_, r)| r)
                    } else {
                        live_data.get(&(*tid_k, orig_epk.clone())).map(|(_, r)| r)
                    };
                    if let Some(row) = row_ref {
                        for (ci, v) in row.iter().enumerate() { jrow[parts[pi].col_offset + ci] = v.clone(); }
                    }
                }
            }
            let mut eval_vals: Vec<(usize, usize, Datum)> = Vec::with_capacity(grouped.len());
            for (tpi, ci, val_expr) in &grouped {
                if !pending_parts.contains(tpi) { continue; }
                let mut rs = InSetScope::new();
                let ve = if expr_has_subquery(val_expr) {
                    materialize_subqueries_impl(ctx, pre_tx.as_ref().or(Some(tx)), val_expr.clone(), Some((&jrow, &scope)), &empty_ctes, &mut rs).await?
                } else {
                    val_expr.clone()
                };
                let v = cast_column(&eval_expr(&ve, &jrow, &scope)?, &parts[*tpi].schema.columns[*ci])?;
                eval_vals.push((*tpi, *ci, v));
            }
            let mut physical_targets: Vec<(TableId, Bytes, usize, Vec<usize>)> = Vec::with_capacity(pending_parts.len());
            for pi in pending_parts {
                let Some((tid_k, orig_epk)) = part_keys[pi].clone() else { continue; };
                if let Some(existing) = physical_targets.iter_mut().find(|(t, k, _, _)| *t == tid_k && *k == orig_epk) {
                    existing.3.push(pi);
                } else {
                    physical_targets.push((tid_k, orig_epk, pi, vec![pi]));
                }
            }
            for (tid_k, orig_epk, primary_pi, pis) in physical_targets {
                let schema = &parts[primary_pi].schema;
                let cur_epk = live_pk.get(&(tid_k, orig_epk.clone())).cloned().unwrap_or_else(|| orig_epk.clone());
                let (old_cells, old_row) = if any_side_effects {
                    let rk = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, schema.table_id, &cur_epk);
                    let Some(raw) = tx.get_at(ctx.scoped, &rk, ctx.engine.visible_lsn()).await? else { continue; };
                    let c = decode_row_cells_bytes(&raw)?;
                    let r = decode_row_from_cells(ctx, Some(tx), schema, &cur_epk, &c, None, true).await?;
                    live_data.remove(&(tid_k, orig_epk.clone()));
                    (c, r)
                } else {
                    match live_data.remove(&(tid_k, orig_epk.clone())) {
                        Some(v) => v,
                        None => {
                            let rk = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, schema.table_id, &cur_epk);
                            let Some(raw) = tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, rk, LockMode::Exclusive).await? else { continue; };
                            let c = decode_row_cells_bytes(&raw)?;
                            let r = decode_row_from_cells(ctx, Some(tx), schema, &cur_epk, &c, None, true).await?;
                            (c, r)
                        }
                    }
                };
                let mut new_row = old_row.clone();
                for (tpi, ci, v) in &eval_vals {
                    if pis.contains(tpi) { new_row[*ci] = v.clone(); }
                }
                refresh_timestamps(ctx, schema, &old_row, &mut new_row, |i| eval_vals.iter().any(|(pi, ci, _)| pis.contains(pi) && *ci == i));
                let mut part_ctx = *ctx;
                part_ctx.database = &parts[primary_pi].db_name;
                commit_validated_update(&part_ctx, tx, schema, &cur_epk, &old_row, &old_cells, &mut new_row).await?;
                let new_epk = encode_table_pk_suffix(schema, &new_row);
                let new_rk = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, schema.table_id, &new_epk);
                if let Some(raw_now) = tx.get_at(ctx.scoped, &new_rk, ctx.engine.visible_lsn()).await? {
                    let nc = decode_row_cells_bytes(&raw_now)?;
                    let nr = decode_row_from_cells(ctx, Some(tx), schema, &new_epk, &nc, None, true).await?;
                    live_data.insert((tid_k, orig_epk.clone()), (nc, nr));
                }
                live_pk.insert((schema.table_id, orig_epk.clone()), new_epk);
                touched_distinct.insert((schema.table_id, orig_epk));
            }
        }
        Ok(touched_distinct.len() as u64)
    }.await;
    if let Some(ref pt) = pre_tx { tx.observe_read_ts(pt.max_observed_read_ts()); }
    match res {
        Ok(c) => {
            for &pi in &target_parts {
                let mut part_ctx = *ctx;
                part_ctx.database = &parts[pi].db_name;
                part_ctx.notify_table_write(&parts[pi].schema, c);
            }
            Ok(ExecutionOutput::affected(c, None, tx.read_ts))
        }
        Err(e) => { tx.rollback_to(sp); Err(e) }
    }
}

async fn execute_delete(ctx: &ExecCtx<'_>, tx: &mut Transaction, del: Delete) -> DbResult<ExecutionOutput> {
    let tables = match del.from { FromTable::WithFromKeyword(t) | FromTable::WithoutKeyword(t) => t };
    let is_multi = tables.len() > 1 || !del.tables.is_empty() || tables.first().is_some_and(|t| !t.joins.is_empty()) || del.using.is_some();
    if !is_multi {
        let rel = &tables.first().ok_or_else(|| DbError::SyntaxError("DELETE missing table".into()))?.relation;
        return execute_dml_scan(ctx, tx, rel, DmlOp::Delete, del.selection, del.order_by, del.limit, del.returning).await;
    }
    if del.returning.is_some() { return Err(DbError::Unsupported("RETURNING is not supported with multi-table DELETE ... JOIN".into())); }
    if !del.order_by.is_empty() || del.limit.is_some() { return Err(DbError::Unsupported("ORDER BY / LIMIT is not supported with multi-table DELETE ... JOIN".into())); }
    let join_sources: Vec<TableWithJoins> = if let Some(using_tbls) = del.using {
        let using_keys: HashSet<(String, String)> = using_tbls.iter()
            .flat_map(|twj| std::iter::once(&twj.relation).chain(twj.joins.iter().map(|j| &j.relation)))
            .filter_map(|f| extract_db_table_and_alias(ctx.database, f).ok().map(|(db, tn, al)| (db.to_ascii_lowercase(), al.unwrap_or(tn).to_ascii_lowercase())))
            .collect();
        let mut combined = Vec::new();
        for t in &tables {
            if let Ok((db, tn, al)) = extract_db_table_and_alias(ctx.database, &t.relation)
                && !using_keys.contains(&(db.to_ascii_lowercase(), al.unwrap_or(tn).to_ascii_lowercase()))
            {
                combined.push(t.clone());
            }
        }
        combined.extend(using_tbls);
        combined
    } else {
        tables.clone()
    };
    let target_specs: Vec<(Option<String>, String)> = if !del.tables.is_empty() {
        del.tables.iter().map(|n| -> DbResult<(Option<String>, String)> {
            if n.0.len() >= 2 {
                let (db, tn) = resolve_db_and_table(ctx.database, n)?;
                Ok((Some(db.to_ascii_lowercase()), tn.to_ascii_lowercase()))
            } else {
                Ok((None, object_name_last(n).to_ascii_lowercase()))
            }
        }).collect::<DbResult<_>>()?
    } else {
        tables.iter().filter_map(|twj| {
            extract_db_table_and_alias(ctx.database, &twj.relation).ok().map(|(db, tn, al)| {
                if let Some(a) = al { (None, a.to_ascii_lowercase()) } else { (Some(db.to_ascii_lowercase()), tn.to_ascii_lowercase()) }
            })
        }).collect()
    };
    // Pre-check Delete privilege on target tables before scanning
    let pre_factors: Vec<(String, String, String)> = join_sources.iter()
        .flat_map(|twj| std::iter::once(&twj.relation).chain(twj.joins.iter().map(|j| &j.relation)))
        .filter_map(|f| extract_db_table_and_alias(ctx.database, f).ok().map(|(db, tn, al)| (al.unwrap_or_else(|| tn.clone()).to_ascii_lowercase(), db.into_owned(), tn)))
        .collect();
    for (db_opt, tn) in &target_specs {
        let hit = if let Some(db) = db_opt {
            pre_factors.iter().find(|(al, dbn, name)| dbn.eq_ignore_ascii_case(db) && (al == tn || name.eq_ignore_ascii_case(tn)))
        } else {
            pre_factors.iter().find(|(al, _, _)| al == tn).or_else(|| pre_factors.iter().find(|(_, _, name)| name.eq_ignore_ascii_case(tn)))
        };
        if let Some((_, dbn, tname)) = hit {
            ctx.tenant.check_privilege(dbn, Some(tname), Privilege::Delete)?;
        }
    }
    let (parts, joined_rows, del_scope, _types) = load_joined_rows_with_pks(ctx, tx, &join_sources, del.selection.as_ref()).await?;
    let mut join_ons: Vec<(usize, usize, SimpleJoinKind, Expr)> = Vec::new();
    {
        let mut part_cursor = 0usize;
        for twj in &join_sources {
            let twj_start = part_cursor;
            let mut items: Vec<(&TableFactor, SimpleJoinKind, Option<&Expr>)> = vec![(&twj.relation, SimpleJoinKind::Inner, None)];
            push_joins(&mut items, &twj.joins)?;
            for (_, kind, on_opt) in items {
                if let Some(oe) = on_opt { join_ons.push((twj_start, part_cursor, kind, oe.clone())); }
                part_cursor += 1;
            }
        }
    }
    let mut target_parts = BTreeSet::new();
    for (db_opt, tn) in target_specs {
        target_parts.insert(resolve_multi_join_part(&parts, db_opt.as_deref(), &tn)?);
    }
    for &pi in &target_parts {
        ctx.tenant.check_privilege(&parts[pi].db_name, Some(&parts[pi].schema.name), Privilege::Delete)?;
    }
    let pre_tx = del.selection.as_ref().is_some_and(expr_has_subquery).then(|| snapshot_tx_for_dml(tx));
    let empty_ctes = CteMap::new();
    let sp = tx.savepoint();
    let res: DbResult<u64> = async {
        // Phase 1: Lock, refresh, and re-validate ALL joined tuples before deleting any row
        // (prevents 1:N / M:N multi-table DELETE JOIN from prematurely deleting a shared row and skipping siblings).
        let mut to_delete_set: HashSet<(TableId, Bytes)> = HashSet::new();
        let mut to_delete_order: Vec<(usize, TableId, Bytes)> = Vec::new();
        for mut jrow in joined_rows {
            ctx.check_timeout()?;
            let mut lock_plan: BTreeMap<(TableId, Bytes), (Bytes, bool, Arc<TableSchema>)> = BTreeMap::new();
            let mut part_keys: Vec<Option<(TableId, Bytes)>> = vec![None; parts.len()];
            for (pi, p) in parts.iter().enumerate() {
                if let Datum::Bytes(epk) = &jrow[p.pk_col_slot] {
                    let rk = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, p.schema.table_id, epk);
                    let is_tgt = target_parts.contains(&pi);
                    part_keys[pi] = Some((p.schema.table_id, epk.clone()));
                    lock_plan.entry((p.schema.table_id, epk.clone()))
                        .and_modify(|e| { e.1 |= is_tgt; })
                        .or_insert((rk, is_tgt, p.schema.clone()));
                }
            }
            let mut prov_locks: Vec<(Bytes, bool)> = Vec::with_capacity(lock_plan.len());
            let mut locked_rows: HashMap<(TableId, Bytes), Row> = HashMap::with_capacity(lock_plan.len());
            let mut row_missing = false;
            for ((tid_k, epk), (rk, is_tgt, schema)) in lock_plan {
                let mode = if is_tgt { LockMode::Exclusive } else { LockMode::Shared };
                let (raw_opt, newly) = tx.lock_and_get_latest_provisional(ctx.engine, ctx.scoped, ctx.lock_mgr, rk.clone(), mode).await?;
                prov_locks.push((rk.clone(), newly));
                let Some(raw) = raw_opt else { row_missing = true; break; };
                let cells = decode_row_cells_bytes(&raw)?;
                let row = decode_row_from_cells(ctx, Some(tx), &schema, &epk, &cells, None, true).await?;
                locked_rows.insert((tid_k, epk), row);
            }
            if row_missing {
                for (rk, newly) in prov_locks { if newly { tx.unlock_provisional(ctx.lock_mgr, &rk); } }
                continue;
            }
            for (pi, pk_info) in part_keys.iter().enumerate() {
                if let Some((tid_k, epk)) = pk_info && let Some(row) = locked_rows.get(&(*tid_k, epk.clone())) {
                    for (ci, v) in row.iter().enumerate() { jrow[parts[pi].col_offset + ci] = v.clone(); }
                }
            }
            let mut valid = true;
            for (twj_start, rhs_pi, _kind, on_e) in &join_ons {
                let should_check = part_keys[*rhs_pi].is_some() && part_keys[*twj_start..*rhs_pi].iter().any(Option::is_some);
                if should_check && !eval_predicate(on_e, &jrow, &del_scope)? { valid = false; break; }
            }
            if valid && let Some(ref we) = del.selection {
                valid = eval_dml_predicate(ctx, pre_tx.as_ref(), tx, we, &jrow, &del_scope, &empty_ctes).await?;
            }
            if !valid {
                for (rk, newly) in prov_locks { if newly { tx.unlock_provisional(ctx.lock_mgr, &rk); } }
                continue;
            }
            for &pi in &target_parts {
                let Some((tid_k, epk)) = part_keys[pi].clone() else { continue; };
                if to_delete_set.insert((tid_k, epk.clone())) {
                    to_delete_order.push((pi, tid_k, epk));
                }
            }
        }
        // Phase 2: Delete all validated target rows while holding their Exclusive locks.
        let mut cnt = 0u64;
        for (pi, _tid_k, epk) in to_delete_order {
            ctx.check_timeout()?;
            let schema = &parts[pi].schema;
            let rk = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, schema.table_id, &epk);
            let Some(raw) = tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, rk.clone(), LockMode::Exclusive).await? else { continue; };
            let old_cells = decode_row_cells_bytes(&raw)?;
            let old_row = decode_row_from_cells(ctx, Some(tx), schema, &epk, &old_cells, None, true).await?;
            let mut part_ctx = *ctx;
            part_ctx.database = &parts[pi].db_name;
            if delete_locked_row_full(&part_ctx, tx, schema, rk, &epk, old_cells, old_row).await? { cnt += 1; }
        }
        Ok(cnt)
    }.await;
    if let Some(ref pt) = pre_tx { tx.observe_read_ts(pt.max_observed_read_ts()); }
    match res {
        Ok(c) => {
            for &pi in &target_parts {
                let mut part_ctx = *ctx;
                part_ctx.database = &parts[pi].db_name;
                part_ctx.notify_table_write(&parts[pi].schema, c);
            }
            Ok(ExecutionOutput::affected(c, None, tx.read_ts))
        }
        Err(e) => { tx.rollback_to(sp); Err(e) }
    }
}
#[allow(clippy::too_many_arguments)]
fn record_explain_table_ap(s: &TableSchema, ap: &AccessPath, needed: Option<&HashSet<u16>>, filter: Option<&Expr>, possible_keys: &mut Vec<String>, access_type: &mut String, used_key: &mut Option<String>, extra_parts: &mut Vec<String>) -> usize {
    let pruned_blobs = needed.map_or(0, |ids| s.columns.iter().filter(|c| matches!(c.data_type, DataType::Json | DataType::Blob | DataType::Text) && !ids.contains(&c.col_id)).count());
    if !s.has_implicit_rowid { possible_keys.push("PRIMARY".into()); }
    for i in s.indexes.iter().filter(|i| i.state == IndexState::Ready) { possible_keys.push(i.name.clone()); } match ap {
        AccessPath::PkPointGet { .. } => { *access_type = "const".into(); *used_key = Some("PRIMARY".into()); }
        AccessPath::PkMultiPointGet { .. } | AccessPath::PkRangeScan { .. } => { *access_type = "range".into(); *used_key = Some("PRIMARY".into()); }
        AccessPath::IndexScan { index, .. } | AccessPath::IndexMultiPointScan { index, .. } => {
            *access_type = "ref".into(); *used_key = Some(index.name.clone());
            if try_build_covering_index_map(s, index, needed, filter).is_some() { extra_parts.push("Using index".into()); } }
        AccessPath::MultiValuedIndexScan { index, .. } => { *access_type = "range".into(); *used_key = Some(index.name.clone()); extra_parts.push("Using multivalued index".into()); }
        AccessPath::InvertedIndexScan { index, .. } => { *access_type = "index_merge".into(); *used_key = Some(index.name.clone()); extra_parts.push("Using inverted index".into()); }
        AccessPath::TableScan => *access_type = "ALL".into(), } pruned_blobs }
fn is_info_schema_name(ctx: &ExecCtx<'_>, obj: &ObjectName) -> Option<String> {
    if obj.0.len() >= 2 {
        let schema_part = obj.0[obj.0.len() - 2].to_string();
        if schema_part.trim_matches('`').eq_ignore_ascii_case("information_schema") {
            return Some(object_name_last(obj));
        }
    }
    if obj.0.len() == 1 && ctx.database.eq_ignore_ascii_case("information_schema") {
        return Some(object_name_last(obj));
    }
    None
}

async fn table_stats_and_rows(ctx: &ExecCtx<'_>, schema: &TableSchema) -> (Option<Arc<TableStats>>, u64) {
    let stats = ctx.catalog.get_table_stats(ctx.tenant.tenant_id, schema.db_id, schema.table_id).await.ok().flatten();
    // The fallback estimate walks up to 4096 entries per memtable, even for a
    // query with a small LIMIT. Stored statistics already supply this count.
    let rows = stats.as_ref().map_or_else(|| {
        let pfx = encode_table_row_prefix(ctx.tenant.tenant_id, schema.table_id);
        ctx.scoped.approx_range_entries(&pfx, &prefix_end(&pfx).unwrap())
    }, |stats| stats.row_count);
    (stats, rows.max(1))
}

async fn cbo_access_path_for_table(
    ctx: &ExecCtx<'_>,
    schema: &TableSchema,
    eff_rel: Option<&str>,
    filter: Option<&Expr>,
    needed: Option<&HashSet<u16>>,
) -> crate::cbo::CboAccessChoice {
    let (stats, base) = table_stats_and_rows(ctx, schema).await;
    let eval_we = filter.filter(|f| !expr_has_subquery(f));
    choose_access_path_cbo(schema, eff_rel, eval_we, stats.as_deref(), base, |idx| {
        try_build_covering_index_map(schema, idx, needed, eval_we).is_some()
    })
}

#[allow(clippy::too_many_arguments)]
fn describe_explain_join(
    ctx: &ExecCtx<'_>, l_schema: Option<&TableSchema>, l_pk_ord: bool, l_est: u64, l_types: &[DataType], l_scope: &RowScope,
    r_schema: &TableSchema, r_est: u64, r_types: &[DataType], r_scope: &RowScope,
    cs: &RowScope, jkind: Option<SimpleJoinKind>, on_expr: Option<&Expr>, r_name: &str,
) -> String {
    let is_inner = matches!(jkind, Some(SimpleJoinKind::Inner));
    let inlj = if matches!(jkind, Some(SimpleJoinKind::Inner | SimpleJoinKind::Left)) && let Some(oe) = on_expr {
        choose_inlj_plan(r_schema, l_types, r_types, l_scope, r_scope, cs, oe)
    } else { None };
    let (mut eqs, mut _rest) = (Vec::new(), Vec::new());
    if let Some(oe) = on_expr { split_join_equi(oe, l_types, r_types, l_scope, r_scope, cs, &mut eqs, &mut _rest); }
    let inlj_u = inlj.as_ref().is_some_and(|jp| match jp { JoinIndexPlan::PkPoint { .. } => true, JoinIndexPlan::SecondaryIndex { index, pairs } => index.is_unique && pairs.len() == index.columns.len(), _ => false });
    let l_sorted = l_pk_ord && l_schema.is_some_and(|ls| !eqs.is_empty() && is_eq_cols_pk_prefix(ls, &eqs.iter().map(|e| e.0).collect::<Vec<_>>()));
    let r_sorted = !eqs.is_empty() && is_eq_cols_pk_prefix(r_schema, &eqs.iter().map(|e| e.1).collect::<Vec<_>>());
    let phys = choose_physical_join(!eqs.is_empty(), inlj.is_some() && l_est <= INLJ_MAX_DRIVING_ROWS as u64, inlj_u, is_inner, l_est, r_est, l_sorted, r_sorted, false, (ctx.tenant.quota.max_query_memory_bytes / 128).max(64));
    match (phys, inlj) {
        (PhysicalJoinKind::Inlj, Some(jp)) => jp.describe(r_name),
        (PhysicalJoinKind::MergeJoin { .. }, _) => format!("MergeJoin({r_name})"),
        (PhysicalJoinKind::HashJoin { .. }, _) => format!("HashJoin({r_name})"),
        _ => format!("NestedLoopJoin({r_name})"),
    }
}

fn check_expr_subquery_privileges(ctx: &ExecCtx<'_>, expr: &Expr, ctes: &HashSet<String>) -> DbResult<()> {
    let mut err: Option<DbError> = None;
    let _ = visit_expressions(expr, |e| {
        if let Expr::Subquery(sq) | Expr::Exists { subquery: sq, .. } | Expr::In { target: InTarget::Subquery(sq), .. } = e
            && let Err(e) = check_query_explain_privileges(ctx, sq, ctes)
        {
            err = Some(e);
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    });
    if let Some(e) = err { Err(e) } else { Ok(()) }
}

fn check_set_expr_explain_privileges(ctx: &ExecCtx<'_>, body: &SetExpr, ctes: &HashSet<String>) -> DbResult<()> {
    match body {
        SetExpr::Select(sel) => {
            for twj in &sel.from {
                for f in std::iter::once(&twj.relation).chain(twj.joins.iter().map(|j| &j.relation)) {
                    match f {
                        TableFactor::Table { name, .. } => {
                            if is_info_schema_name(ctx, name).is_some() { continue; }
                            let (eff_db, tn) = resolve_db_and_table(ctx.database, name)?;
                            if name.0.len() == 1 && ctes.contains(&tn.to_ascii_lowercase()) { continue; }
                            ctx.tenant.check_privilege(&eff_db, Some(&tn), Privilege::Select)?;
                        }
                        TableFactor::Derived { subquery, .. } => check_query_explain_privileges(ctx, subquery, ctes)?,
                        _ => {}
                    }
                }
                for j in &twj.joins {
                    if let JoinOperator::Inner(JoinConstraint::On(e)) | JoinOperator::Join(JoinConstraint::On(e))
                        | JoinOperator::CrossJoin(JoinConstraint::On(e))
                        | JoinOperator::LeftOuter(JoinConstraint::On(e)) | JoinOperator::Left(JoinConstraint::On(e))
                        | JoinOperator::RightOuter(JoinConstraint::On(e)) | JoinOperator::Right(JoinConstraint::On(e)) = &j.join_operator
                    {
                        check_expr_subquery_privileges(ctx, e, ctes)?;
                    }
                }
            }
            for item in &sel.projection {
                if let SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } | SelectItem::ExprWithAliases { expr: e, .. } = item {
                    check_expr_subquery_privileges(ctx, e, ctes)?;
                }
            }
            if let Some(we) = &sel.selection { check_expr_subquery_privileges(ctx, we, ctes)?; }
            if let Some(hv) = &sel.having { check_expr_subquery_privileges(ctx, hv, ctes)?; }
            Ok(())
        }
        SetExpr::Query(q) => check_query_explain_privileges(ctx, q, ctes),
        SetExpr::SetOperation { left, right, .. } => {
            check_set_expr_explain_privileges(ctx, left, ctes)?;
            check_set_expr_explain_privileges(ctx, right, ctes)
        }
        _ => Ok(()),
    }
}

fn check_query_explain_privileges(ctx: &ExecCtx<'_>, q: &Query, outer_ctes: &HashSet<String>) -> DbResult<()> {
    let mut local_ctes = outer_ctes.clone();
    if let Some(w) = &q.with {
        for cte in &w.cte_tables {
            if w.recursive { local_ctes.insert(ident_name(&cte.alias.name).to_ascii_lowercase()); }
            check_query_explain_privileges(ctx, &cte.query, &local_ctes)?;
            local_ctes.insert(ident_name(&cte.alias.name).to_ascii_lowercase());
        }
    }
    check_set_expr_explain_privileges(ctx, &q.body, &local_ctes)
}

async fn execute_explain(ctx: &ExecCtx<'_>, tx: Option<&Transaction>, is_json: bool, stmt: Statement) -> DbResult<ExecutionOutput> {
    let (mut plan_parts, mut cte_names, mut possible_keys, mut extra_parts) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let (mut select_type, mut tbl_name, mut access_type, mut used_key) = ("SIMPLE".to_string(), String::new(), "ALL".to_string(), None::<String>);
    let (mut has_win, mut has_agg, mut has_sort, mut has_lim, mut pruned_blobs) = (false, false, false, false, 0usize);
    let (mut est_rows, mut est_cost, mut used_stats) = (0u64, 0.0f64, false);
    match stmt {
        Statement::Query(q) => {
            check_query_explain_privileges(ctx, &q, &HashSet::new())?;
            if let Some(w) = &q.with { if w.recursive { select_type = "RECURSIVE_CTE".into(); }
            cte_names = w.cte_tables.iter().map(|c| ident_name(&c.alias.name)).collect();
            plan_parts.push(format!("WithCTE({})", cte_names.join(", "))); } match *q.body { SetExpr::Select(sel) => {
            has_win = projection_has_window(&sel.projection);
            has_agg = !matches!(&sel.group_by, GroupByExpr::Expressions(v, _) if v.is_empty()) || has_aggregate_in_projection(&sel.projection);
            (has_sort, has_lim) = (q.order_by.is_some(), q.limit_clause.is_some());
            if let Some(first) = sel.from.first() && let Ok((first_db, tname, talias)) = extract_db_table_and_alias(ctx.database, &first.relation) {
            let first_unqualified = matches!(&first.relation, TableFactor::Table { name, .. } if name.0.len() == 1);
            tbl_name = tname.clone();
            if let TableFactor::Table { name: obj_n, .. } = &first.relation && let Some(ist) = is_info_schema_name(ctx, obj_n) {
                access_type = "SYSTEM".into();
                plan_parts.push(format!("InformationSchemaScan({ist})"));
            } else {
            let (single_exp, (star, refs)) = (sel.from.len() == 1 && first.joins.is_empty(), collect_select_ref_exprs(&sel, q.order_by.as_ref()));
            let unique_aliases_exp = if single_exp { HashSet::new() } else { collect_unique_table_aliases(&sel) };
            let cte_set_exp: HashSet<String> = cte_names.iter().map(|c| c.to_ascii_lowercase()).collect(); let mut cbo_handled = false;
            if !single_exp && let Ok(pending_exp) = { let mut p = Vec::new(); push_joins(&mut p, &first.joins).map(|()| p) }
            && let Some(cbo) = try_cbo_plan_inner_joins(ctx, tx, &first.relation, &pending_exp, sel.selection.as_ref(), &unique_aliases_exp, &cte_set_exp).await?
            {
            cbo_handled = true; let drv = &cbo.nodes[cbo.driving_idx]; tbl_name = drv.table_name.clone();
            let needed_drv = collect_referenced_col_ids(&drv.schema, &refs, star);
            let choice = cbo_access_path_for_table(ctx, &drv.schema, None, drv.pushed_filter.as_ref(), needed_drv.as_ref()).await;
            (est_rows, est_cost, used_stats) = (choice.est_rows, choice.est_cost, choice.used_stats);
            let ap = choice.path;
            pruned_blobs = record_explain_table_ap(&drv.schema, &ap, needed_drv.as_ref(), drv.pushed_filter.as_ref(), &mut possible_keys, &mut access_type, &mut used_key, &mut extra_parts);
            extra_parts.push("CBO join reorder".into()); if pruned_blobs > 0 { extra_parts.push(format!("Pruned blobs={pruned_blobs}")); }
            plan_parts.push(ap.describe(&drv.schema.name, pruned_blobs));
            let (mut cur_scope, mut cur_types, mut cur_rows_est) = (drv.scope.clone(), drv.types.clone(), drv.est_rows);
            let mut cur_sorted_pk = is_pk_ordered_ap(&ap);
            for step in &cbo.steps {
            let (rn, lw) = (&cbo.nodes[step.table_idx], cur_types.len());
            let mut cb = cur_scope.bindings.clone(); cb.extend(rn.scope.bindings.iter().cloned().map(|mut b| { b.index += lw; b }));
            let cs = RowScope { bindings: cb };
            let jl = describe_explain_join(ctx, Some(&drv.schema), cur_sorted_pk, cur_rows_est, &cur_types, &cur_scope, &rn.schema, rn.est_rows, &rn.types, &rn.scope, &cs, Some(SimpleJoinKind::Inner), step.on_expr.as_ref(), &rn.table_name);
            plan_parts.push(jl.clone()); extra_parts.push(jl);
            cur_rows_est = cur_rows_est.min(rn.est_rows).max(1);
            cur_sorted_pk = false;
            cur_types.extend(rn.types.iter().cloned()); cur_scope = cs; } }
            let mut full_scope_for_unnest: Option<RowScope> = None;
            type ExpJoinState = (RowScope, Vec<DataType>, u64, Option<Arc<TableSchema>>, bool);
            if !cbo_handled { let mut exp_join_state: Option<ExpJoinState> = None;
            if first_unqualified && cte_names.iter().any(|c| c.eq_ignore_ascii_case(&tname)) { access_type = "CTE".into(); plan_parts.push(format!("CteScan({tname})")); }
            else if let Some(s) = ctx.catalog.get_table_arc_at(ctx.tenant.tenant_id, &first_db, &tname, tx, ctx.catalog_lsn(tx)).await? {
            let t_scope = table_scope(&s, talias.as_deref());
            let needed_ids = collect_referenced_col_ids(&s, &refs, star);
            let (eff_exp_rel, shadow_exp) = (talias.as_deref().unwrap_or(&s.name), collect_shadowing_aliases(&sel.projection, &t_scope));
            let oe_exp = q.order_by.as_ref().and_then(|ob| match &ob.kind { OrderByKind::Expressions(e) => Some(e.as_slice()), _ => None });
            let choice = cbo_access_path_for_table(ctx, &s, Some(eff_exp_rel), sel.selection.as_ref(), needed_ids.as_ref()).await;
            (est_rows, est_cost, used_stats) = (choice.est_rows, choice.est_cost, choice.used_stats);
            let (ap, rev_scan, order_sat) = if single_exp && !has_agg && !has_win && sel.having.is_none() && sel.distinct.is_none() {
                choose_ordered_access_path_with_base(&s, &t_scope, choice.path, oe_exp, &shadow_exp, has_lim)
            } else { (choice.path, false, false) };
            let l_is_pk_ord = is_pk_ordered_ap(&ap);
            exp_join_state = Some((t_scope.clone(), s.columns.iter().map(|c| c.data_type.clone()).collect(), est_rows, Some(s.clone()), l_is_pk_ord));
            if order_sat { has_sort = false; }
            if rev_scan { extra_parts.push("Backward index scan".into()); }
            pruned_blobs = record_explain_table_ap(&s, &ap, needed_ids.as_ref(), sel.selection.as_ref(), &mut possible_keys, &mut access_type, &mut used_key, &mut extra_parts);
            if pruned_blobs > 0 { extra_parts.push(format!("Pruned blobs={pruned_blobs}")); }
            plan_parts.push(ap.describe(&s.name, pruned_blobs));
            } else if ctx.catalog.get_view_at(ctx.tenant.tenant_id, &first_db, &tname, tx, ctx.catalog_lsn(tx)).await?.is_some() {
            select_type = "VIEW".into(); access_type = "VIEW".into(); plan_parts.push(format!("ViewScan({tname})"));
            } else { return Err(DbError::TableNotFound(tname)); }
            for j in &first.joins {
            if let Ok((jdb, jt, jalias)) = extract_db_table_and_alias(ctx.database, &j.relation) { let (jkind, jon) = match &j.join_operator {
            JoinOperator::Inner(JoinConstraint::On(e)) | JoinOperator::Join(JoinConstraint::On(e)) | JoinOperator::CrossJoin(JoinConstraint::On(e)) => (Some(SimpleJoinKind::Inner), Some(e)),
            JoinOperator::LeftOuter(JoinConstraint::On(e)) | JoinOperator::Left(JoinConstraint::On(e)) => (Some(SimpleJoinKind::Left), Some(e)),
            JoinOperator::RightOuter(JoinConstraint::On(e)) | JoinOperator::Right(JoinConstraint::On(e)) => (Some(SimpleJoinKind::Right), Some(e)),
            _ => (None, None), }; let mut jl = format!("HashJoin({jt})");
            if let Some(rs_schema) = ctx.catalog.get_table_arc_at(ctx.tenant.tenant_id, &jdb, &jt, tx, ctx.catalog_lsn(tx)).await? {
            let r_est = estimate_filtered_rows_cbo(ctx, &rs_schema, None).await;
            let (r_scope, r_types) = (table_scope(&rs_schema, jalias.as_deref()), rs_schema.columns.iter().map(|c| c.data_type.clone()).collect::<Vec<_>>());
            if let Some((l_scope, mut l_types, l_est, l_schema_opt, l_pk_ord)) = exp_join_state.take() { let lw = l_types.len();
            let mut cb = l_scope.bindings.clone(); cb.extend(r_scope.bindings.iter().cloned().map(|mut b| { b.index += lw; b }));
            let cs = RowScope { bindings: cb };
            jl = describe_explain_join(ctx, l_schema_opt.as_deref(), l_pk_ord, l_est, &l_types, &l_scope, &rs_schema, r_est, &r_types, &r_scope, &cs, jkind, jon, &jt);
            l_types.extend(r_types); exp_join_state = Some((cs, l_types, l_est.min(r_est).max(1), None, false)); } } else { exp_join_state = None; }
            plan_parts.push(jl.clone()); extra_parts.push(jl); } }
            if let Some((sc, _, _, _, _)) = exp_join_state { full_scope_for_unnest = Some(sc); } }
            // Check unnestable correlated subqueries in WHERE for EXPLAIN visibility
            if let (Some(we), Some(ref fscope)) = (sel.selection.as_ref(), full_scope_for_unnest) && expr_has_subquery(we) {
                let mut wconj = Vec::new();
                collect_top_and_conjuncts(we, &mut wconj);
                for c in wconj {
                    if let Some(spec) = try_plan_where_unnest_sync(ctx, tx, c, fscope).await {
                        let d = spec.describe().to_string();
                        plan_parts.push(d.clone()); extra_parts.push(d);
                    }
                }
            } }
            if used_stats { extra_parts.push(format!("Using table stats (est_rows={est_rows})")); }
            if sel.selection.is_some() { plan_parts.push("Filter".into()); extra_parts.push("Using where".into()); }
            if has_agg { plan_parts.push("HashAggregate".into()); extra_parts.push("Using temporary".into()); }
            if has_win { plan_parts.push("Window".into()); extra_parts.push("Using window".into()); }
            if has_sort { plan_parts.push("Sort".into()); extra_parts.push("Using filesort".into()); }
            if has_lim { plan_parts.push("Limit".into()); }
            } else { access_type = "CONST".into(); plan_parts.push("ConstantProjection".into()); } }
            SetExpr::SetOperation { op, .. } => { select_type = format!("{op:?}").to_uppercase(); plan_parts.push(format!("SetOperation({op:?})")); }
            _ => plan_parts.push("Query".into()), } } other => plan_parts.push(format!("DirectExecution({other})")), }
    let plan_str = plan_parts.join(" -> "); if is_json {
        let j = serde_json::json!({ "query_block": { "select_type": select_type, "table": tbl_name, "access_type": access_type, "possible_keys": possible_keys, "key": used_key, "rows": est_rows, "cost": (est_cost * 100.0).round() / 100.0, "used_stats": used_stats, "plan": plan_str, "ctes": cte_names, "has_window": has_win, "has_aggregate": has_agg, "has_sort": has_sort, "has_limit": has_lim, "pruned_blobs": pruned_blobs, "extra": extra_parts.join("; ") } });
        return Ok(simple_rows_out(vec![("EXPLAIN", "JSON")], vec![vec![Datum::Jsonb(Jsonb::from_serde_value(&j))]], ctx.snapshot_lsn)); }
    Ok(simple_rows_out(
    vec![("Plan","TEXT"),("select_type","VARCHAR"),("table","VARCHAR"),("type","VARCHAR"),("possible_keys","VARCHAR"),("key","VARCHAR"),("Extra","VARCHAR")],
    vec![vec![Datum::String(plan_str), Datum::String(select_type), Datum::String(tbl_name), Datum::String(access_type), if possible_keys.is_empty() { Datum::Null } else { Datum::String(possible_keys.join(",")) }, used_key.map(Datum::String).unwrap_or(Datum::Null), Datum::String(extra_parts.join("; "))]],
    ctx.snapshot_lsn, )) }
fn set_expr_references_table(body: &SetExpr, name_lower: &str) -> bool { match body { SetExpr::Select(sel) => sel.from.iter().any(|twj| {
            let check = |f: &TableFactor| match f { TableFactor::Table { name, .. } => name.0.len() == 1 && object_name_last(name).eq_ignore_ascii_case(name_lower), TableFactor::Derived { subquery, .. } => set_expr_references_table(&subquery.body, name_lower), _ => false };
            check(&twj.relation) || twj.joins.iter().any(|j| check(&j.relation)) }),
        SetExpr::Query(q) => set_expr_references_table(&q.body, name_lower),
        SetExpr::SetOperation { left, right, .. } => set_expr_references_table(left, name_lower) || set_expr_references_table(right, name_lower),
        _ => false, } }
#[allow(clippy::too_many_arguments)]
fn finalize_rows(rows: &mut Vec<Row>, cols: &[ColumnMeta], col_collations: &[Collation], scope: &RowScope, distinct: bool, order_exprs: Option<&[OrderByExpr]>, offset_n: usize, limit_n: Option<usize>) -> DbResult<()> {
    if distinct { dedup_rows(rows, col_collations); }
    if let Some(oe) = order_exprs { sort_rows_topn(rows, oe, scope, cols, offset_n, limit_n)?; }
    if offset_n > 0 { if offset_n >= rows.len() { rows.clear(); } else { rows.drain(0..offset_n); } }
    if let Some(lim) = limit_n { rows.truncate(lim); } Ok(()) }
fn execute_query_with_ctes<'a>(ctx: &'a ExecCtx<'a>, mut tx: Option<&'a mut Transaction>, mut query: Query, outer_ctes: &'a CteMap) -> Pin<Box<dyn Future<Output = DbResult<QueryOut>> + Send + 'a>> {
    Box::pin(async move { let mut ctes = outer_ctes.clone(); if let Some(with) = query.with.take() { for cte in with.cte_tables {
            let (cte_name, col_aliases) = (ident_name(&cte.alias.name).to_ascii_lowercase(), cte.alias.columns.iter().map(|c| ident_name(&c.name)).collect::<Vec<_>>());
            let is_self_rec = with.recursive && matches!(&*cte.query.body, SetExpr::SetOperation { op: SetOperator::Union, right, .. } if set_expr_references_table(right, &cte_name));
            let (mut cols, col_collations, rows) = if is_self_rec && let SetExpr::SetOperation { op: SetOperator::Union, set_quantifier, left, right } = *cte.query.body.clone() {
            let (is_all, (cte_off, cte_lim)) = (matches!(set_quantifier, SetQuantifier::All), parse_limit_offset(&cte.query)?);
            let max_need = cte_lim.map(|l| cte_off.saturating_add(l));
            let base = execute_set_expr(ctx, tx.as_deref_mut(), *left, None, &ctes).await?;
            let (mut base_cols, mut base_collations, mut base_coercs) = (base.out.columns, base.collations, base.coercibilities);
            if !col_aliases.is_empty() && col_aliases.len() != base_cols.len() { return Err(DbError::SemanticError(format!("CTE '{cte_name}' alias count ({}) != column count ({})", col_aliases.len(), base_cols.len()))); }
            for (c, alias) in base_cols.iter_mut().zip(&col_aliases) { c.name = alias.clone(); }
            let (mut all_rows, mut seen) = (base.out.rows, HashSet::new());
            if !is_all { all_rows.retain(|r| seen.insert(normalize_row_key(r, &base_collations))); } let mut working = all_rows.clone();
            let mut merged_rec_coll = false;
            for _ in 0..MAX_RECURSIVE_CTE_ITERS {
            ctx.check_timeout()?;
            if working.is_empty() || (cte.query.order_by.is_none() && max_need.is_some_and(|m| all_rows.len() >= m)) { break; }
            let mut step_ctes = ctes.clone(); step_ctes.insert(cte_name.clone(), Arc::new((base_cols.clone(), base_collations.clone(), working)));
            let step_out = execute_set_expr(ctx, tx.as_deref_mut(), *right.clone(), None, &step_ctes).await?;
            if step_out.out.columns.len() != base_cols.len() {
                return Err(DbError::SemanticError(format!("recursive CTE '{cte_name}' column count mismatch: {} vs {}", base_cols.len(), step_out.out.columns.len())));
            }
            if !merged_rec_coll {
                merged_rec_coll = true;
                let (new_cols, new_coercs): (Vec<Collation>, Vec<Coercibility>) = base_collations.iter().enumerate().map(|(i, &lc)| {
                    let lco = base_coercs.get(i).copied().unwrap_or(Coercibility::Column);
                    let rc = step_out.collations.get(i).copied().unwrap_or(Collation::Utf8mb4Bin);
                    let rco = step_out.coercibilities.get(i).copied().unwrap_or(Coercibility::Column);
                    combine_collation_info((lc, lco), (rc, rco))
                }).unzip();
                if new_cols != base_collations {
                    base_collations = new_cols;
                    if !is_all {
                        seen.clear();
                        all_rows.retain(|r| seen.insert(normalize_row_key(r, &base_collations)));
                    }
                }
                base_coercs = new_coercs;
            }
            let mut next_working = Vec::new();
            for r in step_out.out.rows { if is_all || seen.insert(normalize_row_key(&r, &base_collations)) { ctx.charge_mem(approx_row_bytes(&r))?; all_rows.push(r.clone()); next_working.push(r); } }
            working = next_working; }
            if !working.is_empty() && !(cte.query.order_by.is_none() && max_need.is_some_and(|m| all_rows.len() >= m)) { return Err(DbError::QueryLimitExceeded(format!("recursive CTE '{cte_name}' exceeded max depth ({MAX_RECURSIVE_CTE_ITERS})"))); }
            let ob = cte.query.order_by.as_ref().and_then(|o| match &o.kind { OrderByKind::Expressions(e) => Some(e.as_slice()), _ => None });
            let sc = RowScope::from_names_with_collations(None, &base_cols.iter().zip(&base_collations).map(|(c, &col)| (c.name.clone(), col)).collect::<Vec<_>>());
            finalize_rows(&mut all_rows, &base_cols, &base_collations, &sc, false, ob, cte_off, cte_lim)?;
            (base_cols, base_collations, all_rows) } else {
            let qout = execute_query_with_ctes(ctx, tx.as_deref_mut(), *cte.query, &ctes).await?;
            if !col_aliases.is_empty() && col_aliases.len() != qout.out.columns.len() { return Err(DbError::SemanticError(format!("CTE '{cte_name}' alias count ({}) != column count ({})", col_aliases.len(), qout.out.columns.len()))); }
            (qout.out.columns, qout.collations, qout.out.rows) };
            for (c, alias) in cols.iter_mut().zip(&col_aliases) { c.name = alias.clone(); }
            ctes.insert(cte_name, Arc::new((cols, col_collations, rows))); } }
        if !query.locks.is_empty() && tx.as_ref().is_some_and(|t| t.read_only) { return Err(DbError::ReadOnly); }
        let lock_mode = query.locks.first().map(|l| match l.lock_type { LockType::Update => LockMode::Exclusive, LockType::Share => LockMode::Shared });
        let (offset_n, limit_n) = parse_limit_offset(&query)?; match *query.body {
            SetExpr::Select(mut sel) => execute_select_query(ctx, tx, &mut sel, query.order_by.as_ref(), lock_mode, offset_n, limit_n, &ctes).await,
            other => { let mut qout = execute_set_expr(ctx, tx, other, lock_mode, &ctes).await?;
            let ob = query.order_by.as_ref().and_then(|o| match &o.kind { OrderByKind::Expressions(e) => Some(e.as_slice()), _ => None });
            let sc = RowScope::from_names_with_collations(None, &qout.out.columns.iter().zip(&qout.collations).map(|(c, &col)| (c.name.clone(), col)).collect::<Vec<_>>());
            finalize_rows(&mut qout.out.rows, &qout.out.columns, &qout.collations, &sc, false, ob, offset_n, limit_n)?; Ok(qout) } } }) }
fn execute_set_expr<'a>(ctx: &'a ExecCtx<'a>, mut tx: Option<&'a mut Transaction>, body: SetExpr, lock_mode: Option<LockMode>, ctes: &'a CteMap) -> Pin<Box<dyn Future<Output = DbResult<QueryOut>> + Send + 'a>> {
    Box::pin(async move { match body {
            SetExpr::Select(mut sel) => execute_select_query(ctx, tx, &mut sel, None, lock_mode, 0, None, ctes).await,
            SetExpr::Query(q) => execute_query_with_ctes(ctx, tx, *q, ctes).await,
            SetExpr::SetOperation { op, set_quantifier, left, right } => {
            let mut l = execute_set_expr(ctx, tx.as_deref_mut(), *left, lock_mode, ctes).await?;
            let r = execute_set_expr(ctx, tx, *right, lock_mode, ctes).await?;
            if l.out.columns.len() != r.out.columns.len() {
                return Err(DbError::SemanticError(format!("set operation column count mismatch: {} vs {}", l.out.columns.len(), r.out.columns.len())));
            }
            let is_all = matches!(set_quantifier, SetQuantifier::All);
            let (eff_cols, eff_coercs): (Vec<Collation>, Vec<Coercibility>) = l.collations.iter().enumerate().map(|(i, &lc)| {
                let lco = l.coercibilities.get(i).copied().unwrap_or(Coercibility::Column);
                let rc = r.collations.get(i).copied().unwrap_or(Collation::Utf8mb4Bin);
                let rco = r.coercibilities.get(i).copied().unwrap_or(Coercibility::Column);
                combine_collation_info((lc, lco), (rc, rco))
            }).unzip();
            match op { SetOperator::Union => { l.out.rows.extend(r.out.rows); if !is_all { ctx.check_timeout()?; ctx.charge_mem((l.out.rows.len() as u64).saturating_mul(64))?; dedup_rows(&mut l.out.rows, &eff_cols); } }
            SetOperator::Intersect | SetOperator::Except => { let keep_in = matches!(op, SetOperator::Intersect); if is_all {
            let mut rcounts: HashMap<Row, usize> = HashMap::with_capacity(r.out.rows.len());
            for (i, row) in r.out.rows.into_iter().enumerate() { if i & 255 == 0 { ctx.check_timeout()?; } let k = normalize_row_key(&row, &eff_cols); if !rcounts.contains_key(&k) { ctx.charge_mem(approx_row_bytes(&k) + 32)?; } *rcounts.entry(k).or_insert(0) += 1; }
            l.out.rows.retain(|row| { let k = normalize_row_key(row, &eff_cols); if let Some(c) = rcounts.get_mut(&k) && *c > 0 { *c -= 1; keep_in } else { !keep_in } });
            } else {
            let mut rset: HashSet<Row> = HashSet::with_capacity(r.out.rows.len());
            for (i, row) in r.out.rows.into_iter().enumerate() { if i & 255 == 0 { ctx.check_timeout()?; } let k = normalize_row_key(&row, &eff_cols); if rset.insert(k) { ctx.charge_mem(64)?; } }
            l.out.rows.retain(|row| rset.contains(&normalize_row_key(row, &eff_cols)) == keep_in); dedup_rows(&mut l.out.rows, &eff_cols); }
            } other => return Err(DbError::Unsupported(format!("set operation {other:?}"))), } l.collations = eff_cols; l.coercibilities = eff_coercs; Ok(l) }
            other => Err(DbError::Unsupported(format!("query body {other}"))), } }) }
fn collect_select_aliases(sel: &Select) -> HashSet<String> { let mut out = HashSet::new(); let mut add = |f: &TableFactor| match f {
        TableFactor::Table { name, alias, .. } => { out.insert(alias.as_ref().map_or_else(|| object_name_last(name), |a| ident_name(&a.name)).to_ascii_lowercase()); }
        TableFactor::Derived { alias: Some(a), .. } => { out.insert(ident_name(&a.name).to_ascii_lowercase()); } _ => {} };
    for twj in &sel.from { add(&twj.relation); for j in &twj.joins { add(&j.relation); } } out }
fn collect_explicit_alias_map(items: &[SelectItem]) -> HashMap<String, usize> { let (mut map, mut idx) = (HashMap::new(), 0usize);
    for it in items { match it {
            SelectItem::ExprWithAlias { alias, .. } => { map.entry(ident_name(alias).to_ascii_lowercase()).or_insert(idx); idx += 1; }
            SelectItem::ExprWithAliases { aliases, .. } => { if let Some(a) = aliases.first() { map.entry(ident_name(a).to_ascii_lowercase()).or_insert(idx); } idx += 1; }
            SelectItem::UnnamedExpr(_) => idx += 1, _ => {} } } map }
fn collect_shadowing_aliases(items: &[SelectItem], scope: &RowScope) -> HashSet<String> { let mut out = HashSet::new(); for it in items {
        let (expr, alias_opt) = match it { SelectItem::ExprWithAlias { expr, alias } => (expr, Some(ident_name(alias))), SelectItem::ExprWithAliases { expr, aliases } => (expr, aliases.first().map(ident_name)), _ => continue };
        if let Some(alias) = alias_opt && !scope.resolve(None, &alias).ok().is_some_and(|ci| try_resolve_col(expr, scope) == Some(ci)) {
            out.insert(alias.to_ascii_lowercase()); } } out }
enum FastAggKind { CountStar, MinMax { ci: usize, is_max: bool } }
fn is_exact_single_pk_filter(schema: &TableSchema, eff_rel: &str, we: &Expr) -> bool {
    if schema.has_implicit_rowid || schema.primary_key.len() != 1 || schema.has_ci_pk() { return false; }
    let pk_name = &schema.primary_key[0]; let Some(pk_ci) = schema.column_index(pk_name) else { return false; }; let pk_col = &schema.columns[pk_ci];
    if pk_col.data_type == DataType::Json { return false; }
    match we {
        Expr::Nested(i) => is_exact_single_pk_filter(schema, eff_rel, i), Expr::BinaryOp { left, op: BinaryOperator::Eq, right } => {
            !explicit_collation_conflicts(left, pk_col.collation) && !explicit_collation_conflicts(right, pk_col.collation)
            && ((simple_col_for_rel(left, eff_rel).is_some_and(|c| c.eq_ignore_ascii_case(pk_name)) && eval_expr(right, &[], &RowScope::default()).is_ok())
            || (simple_col_for_rel(right, eff_rel).is_some_and(|c| c.eq_ignore_ascii_case(pk_name)) && eval_expr(left, &[], &RowScope::default()).is_ok()))
            } Expr::In { expr: target, target: InTarget::List(list), negated: false, .. } => {
            !explicit_collation_conflicts(target, pk_col.collation) && simple_col_for_rel(target, eff_rel).is_some_and(|c| c.eq_ignore_ascii_case(pk_name))
            && list.iter().all(|it| !explicit_collation_conflicts(it, pk_col.collation) && eval_expr(it, &[], &RowScope::default()).is_ok())
            }
        _ => parse_in_set_call(we).is_some_and(|(target, set, negated)| !negated && !(set.coercibility == Coercibility::Explicit && set.collation != pk_col.collation) && (!set.collation.is_case_insensitive() || pk_col.collation.is_case_insensitive()) && !explicit_collation_conflicts(target, pk_col.collation) && simple_col_for_rel(target, eff_rel).is_some_and(|c| c.eq_ignore_ascii_case(pk_name))),
        } }
async fn try_fast_single_table_agg(ctx: &ExecCtx<'_>, mut tx: Option<&mut Transaction>, sel: &Select, limit_n: Option<usize>, ctes: &CteMap) -> DbResult<Option<QueryOut>> {
    let TableFactor::Table { name, alias, .. } = &sel.from[0].relation else { return Ok(None); };
    if is_info_schema_name(ctx, name).is_some() { return Ok(None); }
    let (eff_db, tn) = resolve_db_and_table(ctx.database, name)?;
    let alias_name = alias.as_ref().map(|a| ident_name(&a.name));
    if name.0.len() == 1 && ctes.contains_key(&tn.to_ascii_lowercase()) { return Ok(None); }
    ctx.tenant.check_privilege(&eff_db, Some(&tn), Privilege::Select)?;
    let Some(schema) = ctx.catalog.get_table_arc_at(ctx.tenant.tenant_id, &eff_db, &tn, tx.as_deref(), ctx.catalog_lsn(tx.as_deref())).await? else { return Ok(None); };
    let (eff_rel, scope) = (alias_name.as_deref().unwrap_or(&schema.name), table_scope(&schema, alias_name.as_deref()));
    let (mut cols, mut ocols, mut ops) = (Vec::with_capacity(sel.projection.len()), Vec::with_capacity(sel.projection.len()), Vec::with_capacity(sel.projection.len()));
    for item in &sel.projection { let (e, out_name) = match item { SelectItem::UnnamedExpr(e) => (e, infer_expr_name(e)),
            SelectItem::ExprWithAlias { expr, alias } => (expr, ident_name(alias)),
            SelectItem::ExprWithAliases { expr, aliases } => (expr, aliases.first().map(ident_name).unwrap_or_else(|| infer_expr_name(expr))),
            _ => return Ok(None), }; let Expr::Function(f) = e else { return Ok(None); };
        let FunctionArguments::List(ref l) = f.args else { return Ok(None); }; if f.over.is_some() || f.filter.is_some() || l.args.len() != 1 { return Ok(None); }
        let (fname, distinct) = (object_name_last(&f.name).to_ascii_uppercase(), matches!(l.duplicate_treatment, Some(DuplicateTreatment::Distinct)));
        if fname == "COUNT" && !distinct && matches!(l.args[0], FunctionArg::Unnamed(FunctionArgExpr::Wildcard | FunctionArgExpr::QualifiedWildcard(_))) {
            ops.push(FastAggKind::CountStar); cols.push(ColumnMeta { name: out_name, data_type: "ANY".into() }); ocols.push(Collation::Utf8mb4Bin);
            } else if (fname == "MIN" || fname == "MAX") && let FunctionArg::Unnamed(FunctionArgExpr::Expr(ref ae)) = l.args[0] && let Some(ci) = try_resolve_col(ae, &scope) && is_covering_lossless_col(&schema.columns[ci]) {
            ops.push(FastAggKind::MinMax { ci, is_max: fname == "MAX" }); cols.push(ColumnMeta { name: out_name, data_type: "ANY".into() }); ocols.push(schema.columns[ci].collation);
            } else { return Ok(None); } }
    if ops.is_empty() { return Ok(None); }
    let (tid, max_scan, scan_ts) = (ctx.tenant.tenant_id, ctx.tenant.quota.max_scan_rows as usize, resolve_scan_ts(ctx, tx.as_deref(), false));
    let mut row = Vec::with_capacity(ops.len()); if let Some(we) = &sel.selection {
        if !ops.iter().all(|o| matches!(o, FastAggKind::CountStar)) || !is_exact_single_pk_filter(&schema, eff_rel, we) { return Ok(None); }
        if tx.as_ref().is_none_or(|t| t.write_buffer.is_empty()) && let Some((_, set, false)) = parse_in_set_call(we) {
            let Some(pk_ci) = schema.column_index(&schema.primary_key[0]) else { return Ok(None); };
            let pk_col = &schema.columns[pk_ci];
            if set.vals.len() > max_scan { return Err(DbError::QueryLimitExceeded(format!("scan exceeded max_scan_rows ({max_scan})"))); }
            let row_pfx = encode_table_row_prefix(tid, schema.table_id);
            let (mut arena, mut offsets) = (BytesMut::with_capacity(set.vals.len() * (row_pfx.len() + 10)), Vec::with_capacity(set.vals.len()));
            for v in &set.vals { if matches!(v, Datum::Jsonb(_)) { return Ok(None); }
            if let Ok(c) = v.cast_to(&pk_col.data_type) && c.cmp_sql(v) == Ordering::Equal {
            let st = arena.len(); arena.extend_from_slice(&row_pfx); encode_datum_memcomparable(&normalize_datum_for_collation(&c, pk_col.collation), &mut arena); offsets.push((st, arena.len()));
            } } let frozen = arena.freeze(); let mut refs: Vec<&[u8]> = offsets.iter().map(|&(s, e)| &frozen[s..e]).collect();
            if !refs.is_sorted() { refs.sort_unstable(); } refs.dedup();
            let cnt = if let Some(c) = ctx.scoped.try_count_memtable_sorted(&refs, scan_ts)? { c as i64 } else {
            let mut skeys: Vec<Bytes> = offsets.iter().map(|&(s, e)| frozen.slice(s..e)).collect();
            if !skeys.is_sorted() { skeys.sort_unstable(); } skeys.dedup(); ctx.scoped.count_existing(&skeys, scan_ts).await? as i64 };
            row.resize(ops.len(), Datum::Int64(cnt));
            let ocoercs = vec![Coercibility::Default; ocols.len()];
            return Ok(Some(QueryOut { out: ExecutionOutput { columns: cols, rows: if limit_n == Some(0) { Vec::new() } else { vec![row] }, rows_affected: 0, last_insert_id: None, lsn: ctx.snapshot_lsn, new_database: None, executed_ddl: false }, collations: ocols, coercibilities: ocoercs }));
            } let cnt: i64 = match choose_access_path_for(&schema, Some(eff_rel), Some(we)) { AccessPath::PkPointGet { pk_vals } => {
            if 1 > max_scan { return Err(DbError::QueryLimitExceeded(format!("scan exceeded max_scan_rows ({max_scan})"))); }
            i64::from(read_row_key(ctx, tx.as_deref_mut(), encode_row_key_from_pk_bytes(tid, schema.table_id, &encode_pk_suffix(&pk_vals)), None).await?.is_some())
            } AccessPath::PkMultiPointGet { pk_vals_list } => {
            if pk_vals_list.len() > max_scan { return Err(DbError::QueryLimitExceeded(format!("scan exceeded max_scan_rows ({max_scan})"))); }
            if tx.as_ref().is_none_or(|t| t.write_buffer.is_empty()) {
            let mut keys: Vec<Bytes> = pk_vals_list.iter().map(|pk| encode_row_key(tid, schema.table_id, pk)).collect();
            keys.sort_unstable(); keys.dedup(); ctx.scoped.count_existing(&keys, scan_ts).await? as i64 } else { let mut c = 0i64;
            for pk_vals in &pk_vals_list { if read_row_key(ctx, tx.as_deref_mut(), encode_row_key_from_pk_bytes(tid, schema.table_id, &encode_pk_suffix(pk_vals)), None).await?.is_some() { c += 1; } }
            c } } _ => return Ok(None), }; row.resize(ops.len(), Datum::Int64(cnt)); } else {
        let pfx = encode_table_row_prefix(tid, schema.table_id); let (end, mut cached_cnt) = (prefix_end(&pfx).unwrap(), None::<i64>);
        for op in &ops { match *op { FastAggKind::CountStar => { let c = match cached_cnt { Some(v) => v, None => {
            let mut fast_cnt: Option<i64> = None;
            if tx.as_deref().is_none_or(|t| t.write_buffer.is_empty()) {
                let mut n = 0usize;
                if let Some(res) = ctx.scoped.try_visit_memtable_puts(&pfx, &end, scan_ts, &mut |_, _| {
                    n += 1;
                    if n & 255 == 0 { ctx.check_timeout()?; }
                    if n > max_scan { return Err(DbError::QueryLimitExceeded(format!("scan exceeded max_scan_rows ({max_scan})"))); }
                    Ok(true)
                }) { res?; fast_cnt = Some(n as i64); }
            }
            let v = match fast_cnt {
                Some(n) => n,
                None => {
                    let kvs = scan_range_at_ordered(ctx, tx.as_deref(), &pfx, &end, scan_ts, Some(max_scan.saturating_add(1)), false).await?;
                    if kvs.len() > max_scan { return Err(DbError::QueryLimitExceeded(format!("scan exceeded max_scan_rows ({max_scan})"))); }
                    kvs.len() as i64
                }
            };
            cached_cnt = Some(v); v } }; row.push(Datum::Int64(c)); } FastAggKind::MinMax { ci, is_max } => {
            if 1 > max_scan { return Err(DbError::QueryLimitExceeded(format!("scan exceeded max_scan_rows ({max_scan})"))); }
            if !schema.has_implicit_rowid && schema.primary_key.first().is_some_and(|pk| schema.column_index(pk) == Some(ci)) {
            let kvs = scan_range_at_ordered(ctx, tx.as_deref(), &pfx, &end, scan_ts, Some(1), is_max).await?;
            row.push(match kvs.first() { Some((k, _)) => decode_datum_memcomparable(&k[pfx.len()..])?.0, None => Datum::Null });
            } else if let Some(idx) = schema.indexes.iter().find(|i| i.state == IndexState::Ready && matches!(i.kind, IndexKind::BTree) && i.columns.first().is_some_and(|ic| schema.column_index(ic) == Some(ci)) && unique_btree_null_complete(&schema, i, 1)) {
            let ipfx = encode_index_prefix(tid, schema.table_id, idx.index_id);
            let (s, e) = build_prefixed_range_bounds(&ipfx, &[], &RangeBound::Excluded(Datum::Null), &RangeBound::Unbounded);
            let kvs = scan_range_at_ordered(ctx, tx.as_deref(), &s, &e, scan_ts, Some(1), is_max).await?;
            row.push(match kvs.first() { Some((k, _)) => decode_datum_memcomparable(&k[ipfx.len()..])?.0, None => Datum::Null });
            } else { return Ok(None); } } } } }
    let ocoercs: Vec<Coercibility> = ops.iter().map(|op| match op { FastAggKind::CountStar => Coercibility::Default, FastAggKind::MinMax { .. } => Coercibility::Column }).collect();
    Ok(Some(QueryOut { out: ExecutionOutput { columns: cols, rows: if limit_n == Some(0) { Vec::new() } else { vec![row] }, rows_affected: 0, last_insert_id: None, lsn: ctx.snapshot_lsn, new_database: None, executed_ddl: false }, collations: ocols, coercibilities: ocoercs }))
    }
async fn try_pk_semijoin_count(ctx: &ExecCtx<'_>, tx: Option<&Transaction>, sel: &Select, limit_n: Option<usize>, ctes: &CteMap) -> DbResult<Option<QueryOut>> {
    if tx.is_some_and(|t| !t.write_buffer.is_empty()) || sel.projection.len() != 1 || sel.from.len() != 1 || !sel.from[0].joins.is_empty() || sel.having.is_some() || sel.distinct.is_some() || sel.qualify.is_some() || sel.top.is_some() || sel.prewhere.is_some() || !sel.named_window.is_empty() || !matches!(sel.group_by, GroupByExpr::Expressions(ref e, ref mods) if e.is_empty() && mods.is_empty()) { return Ok(None); }
    let (e_proj, out_name) = match &sel.projection[0] { SelectItem::UnnamedExpr(e) => (e, infer_expr_name(e)), SelectItem::ExprWithAlias { expr, alias } => (expr, ident_name(alias)), _ => return Ok(None) };
    let Expr::Function(f) = e_proj else { return Ok(None); }; let FunctionArguments::List(ref l) = f.args else { return Ok(None); };
    if f.over.is_some() || f.filter.is_some() || !object_name_last(&f.name).eq_ignore_ascii_case("COUNT") || matches!(l.duplicate_treatment, Some(DuplicateTreatment::Distinct)) || l.args.len() != 1 || !matches!(l.args[0], FunctionArg::Unnamed(FunctionArgExpr::Wildcard | FunctionArgExpr::QualifiedWildcard(_))) { return Ok(None); }
    let Some(Expr::In { expr: target, target: InTarget::Subquery(sq), negated: false, .. }) = sel.selection.as_ref() else { return Ok(None); };
    if sq.with.is_some() || sq.order_by.is_some() || sq.limit_clause.is_some() || sq.fetch.is_some() || !sq.locks.is_empty() { return Ok(None); }
    let SetExpr::Select(isel) = &*sq.body else { return Ok(None); };
    if isel.projection.len() != 1 || isel.from.len() != 1 || !isel.from[0].joins.is_empty() || isel.having.is_some() || isel.qualify.is_some() || isel.top.is_some() || isel.prewhere.is_some() || !isel.named_window.is_empty() || !matches!(isel.group_by, GroupByExpr::Expressions(ref e, ref mods) if e.is_empty() && mods.is_empty()) || has_aggregate_in_projection(&isel.projection) || projection_has_window(&isel.projection) { return Ok(None); }
    let (TableFactor::Table { name: an, alias: aa, .. }, TableFactor::Table { name: bn, alias: ba, .. }) = (&sel.from[0].relation, &isel.from[0].relation) else { return Ok(None); };
    if is_info_schema_name(ctx, an).is_some() || is_info_schema_name(ctx, bn).is_some() { return Ok(None); }
    let ((adb, atn), (bdb, btn)) = (resolve_db_and_table(ctx.database, an)?, resolve_db_and_table(ctx.database, bn)?);
    if (an.0.len() == 1 && ctes.contains_key(&atn.to_ascii_lowercase())) || (bn.0.len() == 1 && ctes.contains_key(&btn.to_ascii_lowercase())) { return Ok(None); }
    ctx.tenant.check_privilege(&adb, Some(&atn), Privilege::Select)?;
    ctx.tenant.check_privilege(&bdb, Some(&btn), Privilege::Select)?;
    let (Some(sa), Some(sb)) = (ctx.catalog.get_table_arc_at(ctx.tenant.tenant_id, &adb, &atn, tx, ctx.catalog_lsn(tx)).await?, ctx.catalog.get_table_arc_at(ctx.tenant.tenant_id, &bdb, &btn, tx, ctx.catalog_lsn(tx)).await?) else { return Ok(None); };
    if sa.has_implicit_rowid || sb.has_implicit_rowid || sa.primary_key.len() != 1 || sb.primary_key.len() != 1 || sa.has_ci_pk() || sb.has_ci_pk() || sb.columns.iter().any(|c| c.generated.as_ref().is_some_and(|g| !g.stored)) { return Ok(None); }
    let (Some(apk_i), Some(bpk_i)) = (sa.column_index(&sa.primary_key[0]), sb.column_index(&sb.primary_key[0])) else { return Ok(None); };
    let (apk, bpk) = (&sa.columns[apk_i], &sb.columns[bpk_i]);
    if apk.data_type != bpk.data_type || apk.data_type == DataType::Json || apk.collation != bpk.collation || explicit_collation_conflicts(target, apk.collation) { return Ok(None); }
    if !simple_col_for_rel(target, aa.as_ref().map(|a| ident_name(&a.name)).as_deref().unwrap_or(&sa.name)).is_some_and(|c| c.eq_ignore_ascii_case(&apk.name)) { return Ok(None); }
    let b_scope = table_scope(&sb, ba.as_ref().map(|a| ident_name(&a.name)).as_deref());
    let (SelectItem::UnnamedExpr(iproj) | SelectItem::ExprWithAlias { expr: iproj, .. } | SelectItem::ExprWithAliases { expr: iproj, .. }) = &isel.projection[0] else { return Ok(None); };
    if try_resolve_col(iproj, &b_scope) != sb.column_index(&bpk.name) || isel.selection.as_ref().is_some_and(expr_has_subquery) { return Ok(None); }
    let fast_pred = match &isel.selection { Some(we) => Some(match CompiledPred::try_compile(we, &b_scope) { Some(fp) => fp, None => return Ok(None) }), None => None };
    let mask = match &isel.selection { Some(we) => collect_referenced_col_ids(&sb, &[we], false).map(|ids| sb.columns.iter().map(|c| ids.contains(&c.col_id)).collect()), None => Some(vec![false; sb.columns.len()]) };
    let (tid, scan_ts, max_scan) = (ctx.tenant.tenant_id, resolve_scan_ts(ctx, tx, false), ctx.tenant.quota.max_scan_rows as usize);
    let (apfx, bpfx) = (encode_table_row_prefix(tid, sa.table_id), encode_table_row_prefix(tid, sb.table_id));
    let (mut arena, mut offsets, mut scanned, mut hit_blob) = (Vec::<u8>::with_capacity(2048), Vec::<(usize, usize)>::with_capacity(128), 0usize, false);
    let (mut s_row, mut s_blobs) = (Vec::with_capacity(sb.columns.len()), Vec::<(usize, BlobRef)>::new());
    let Some(res) = ctx.scoped.try_visit_memtable_puts(&bpfx, &prefix_end(&bpfx).unwrap(), scan_ts, &mut |uk, v| { scanned += 1;
        if scanned & 63 == 0 { ctx.check_timeout()?; }
        if scanned > max_scan { return Err(DbError::QueryLimitExceeded(format!("scan exceeded max_scan_rows ({max_scan})"))); }
        if let Some(ref fp) = fast_pred { decode_row_into(v, sb.columns.len(), mask.as_deref(), &mut s_row, &mut s_blobs)?;
            if !s_blobs.is_empty() && s_blobs.iter().any(|&(idx, _)| mask.as_deref().is_none_or(|m| m.get(idx).copied().unwrap_or(false))) { hit_blob = true; return Ok(false); }
            if !fp.eval(&s_row)? { return Ok(true); } }
        let st = arena.len(); arena.extend_from_slice(&apfx); arena.extend_from_slice(&uk[bpfx.len()..]); offsets.push((st, arena.len()));
        ctx.charge_mem((arena.len() - st) as u64 + 16)?;
        Ok(true) }) else { return Ok(None); }; res?;
    if offsets.len() > max_scan { return Err(DbError::QueryLimitExceeded(format!("scan exceeded max_scan_rows ({max_scan})"))); }
    if hit_blob { return Ok(None); } let refs: Vec<&[u8]> = offsets.iter().map(|&(s, e)| &arena[s..e]).collect();
    let Some(cnt) = ctx.scoped.try_count_memtable_sorted(&refs, scan_ts)? else { return Ok(None); };
    Ok(Some(QueryOut { out: ExecutionOutput { columns: vec![ColumnMeta { name: out_name, data_type: "ANY".into() }], rows: if limit_n == Some(0) { Vec::new() } else { vec![vec![Datum::Int64(cnt as i64)]] }, rows_affected: 0, last_insert_id: None, lsn: ctx.snapshot_lsn, new_database: None, executed_ddl: false }, collations: vec![Collation::Utf8mb4Bin], coercibilities: vec![Coercibility::Default] }))
    }
async fn collect_select_inner_cols_map(ctx: &ExecCtx<'_>, tx: Option<&Transaction>, isel: &Select, ctes: &CteMap) -> HashSet<String> {
    let empty_ectes = HashMap::new();
    collect_set_expr_cols(ctx, tx, &SetExpr::Select(Box::new(isel.clone())), ctes, &empty_ectes, 0).await
}

async fn plan_where_unnest_for_conjunct(ctx: &ExecCtx<'_>, tx: Option<&Transaction>, conjunct: &Expr, outer_scope: &RowScope, ctes: &CteMap) -> Option<UnnestSpec> {
    let mut cols_by_ptr: HashMap<usize, HashSet<String>> = HashMap::new();
    match conjunct {
        Expr::Exists { subquery, .. } | Expr::In { target: InTarget::Subquery(subquery), .. } => {
            if let SetExpr::Select(isel) = &*subquery.body {
                cols_by_ptr.insert((&**isel) as *const Select as usize, collect_select_inner_cols_map(ctx, tx, isel, ctes).await);
            }
        }
        Expr::BinaryOp { left, right, .. } => {
            for side in [right.as_ref(), left.as_ref()] {
                if let Expr::Subquery(sq) = side && let SetExpr::Select(isel) = &*sq.body {
                    cols_by_ptr.insert((&**isel) as *const Select as usize, collect_select_inner_cols_map(ctx, tx, isel, ctes).await);
                }
            }
        }
        _ => {}
    }
    try_plan_where_unnest(conjunct, outer_scope, &|isel| cols_by_ptr.get(&(isel as *const Select as usize)).cloned().unwrap_or_default())
}

async fn try_plan_where_unnest_sync(ctx: &ExecCtx<'_>, tx: Option<&Transaction>, conjunct: &Expr, outer_scope: &RowScope) -> Option<UnnestSpec> {
    plan_where_unnest_for_conjunct(ctx, tx, conjunct, outer_scope, &CteMap::new()).await
}

async fn filter_rows_with_unnest(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    mut rows: Vec<Row>,
    pe: &Expr,
    scope: &RowScope,
    ctes: &CteMap,
) -> DbResult<Vec<Row>> {
    let apply_plain = |rows: Vec<Row>, expr: &Expr| -> DbResult<Vec<Row>> {
        let mut f = Vec::with_capacity(rows.len());
        if let Some(fp) = CompiledPred::try_compile(expr, scope) {
            for (i, r) in rows.into_iter().enumerate() {
                if i & 63 == 0 { ctx.check_timeout()?; }
                if fp.eval(&r)? { f.push(r); }
            }
        } else {
            for (i, r) in rows.into_iter().enumerate() {
                if i & 63 == 0 { ctx.check_timeout()?; }
                if eval_predicate(expr, &r, scope)? { f.push(r); }
            }
        }
        Ok(f)
    };
    if !expr_has_subquery(pe) { return apply_plain(rows, pe); }
    let mut conjuncts = Vec::new();
    collect_top_and_conjuncts(pe, &mut conjuncts);
    // 1. Evaluate all cheap non-subquery predicates FIRST (correct short-circuiting & huge speedup!)
    let mut sq_conjuncts: Vec<&Expr> = Vec::new();
    for c in conjuncts {
        if expr_has_subquery(c) { sq_conjuncts.push(c); } else {
            rows = apply_plain(rows, c)?;
            if rows.is_empty() { return Ok(rows); }
        }
    }
    if sq_conjuncts.is_empty() || rows.is_empty() { return Ok(rows); }
    let outer_aliases: HashSet<String> = scope.bindings.iter().filter_map(|b| b.table_alias.as_ref().map(|a| a.to_ascii_lowercase())).collect();
    let mut local_in_sets = InSetScope::new();
    let mut remaining: Vec<Expr> = Vec::new();
    // 2. Pre-materialize uncorrelated subquery conjuncts once, or unnest correlated ones
    for c in sq_conjuncts {
        if !expr_has_conditional_subquery(c) && !expr_has_correlated_subquery(ctx, tx, c, &outer_aliases, ctes).await {
            let mat = materialize_subqueries_impl(ctx, tx, c.clone(), None, ctes, &mut local_in_sets).await?;
            rows = apply_plain(rows, &mat)?;
            if rows.is_empty() { return Ok(rows); }
            continue;
        }
        if !expr_has_conditional_subquery(c) && let Some(spec) = plan_where_unnest_for_conjunct(ctx, tx, c, scope, ctes).await {
            let applied = match spec {
                UnnestSpec::Exists { negated, corr_eqs, inner_query } => {
                    let iq = execute_query_ro_with_ctes(ctx, tx, inner_query, ctes).await?;
                    if has_json_corr_values(&rows, &iq.out.rows, &corr_eqs, false) {
                        false
                    } else {
                        rows = apply_exists_unnest(std::mem::take(&mut rows), negated, &corr_eqs, iq.out.rows, &iq.collations, ctx.qos)?;
                        true
                    }
                }
                UnnestSpec::InSubquery { negated, lhs_expr, corr_eqs, inner_query } => {
                    let iq = execute_query_ro_with_ctes(ctx, tx, inner_query, ctes).await?;
                    if has_json_corr_values(&rows, &iq.out.rows, &corr_eqs, true) {
                        false
                    } else {
                        match apply_in_unnest(std::mem::take(&mut rows), scope, negated, &lhs_expr, &corr_eqs, iq.out.rows, &iq.collations, &iq.coercibilities, ctx.qos)? {
                            Ok(filtered) => { rows = filtered; true }
                            Err(orig) => { rows = orig; false }
                        }
                    }
                }
                UnnestSpec::ScalarAggCmp { lhs_expr, op, agg_kind, corr_eqs, inner_query, subquery_on_left } => {
                    let iq = execute_query_ro_with_ctes(ctx, tx, inner_query, ctes).await?;
                    if has_json_corr_values(&rows, &iq.out.rows, &corr_eqs, false) {
                        false
                    } else {
                        rows = apply_scalar_agg_cmp_unnest(std::mem::take(&mut rows), scope, &lhs_expr, &op, agg_kind, subquery_on_left, &corr_eqs, iq.out.rows, &iq.collations, &iq.coercibilities, ctx.qos)?;
                        true
                    }
                }
            };
            if applied {
                if rows.is_empty() { return Ok(rows); }
                continue;
            }
        }
        remaining.push(c.clone());
    }
    // 3. Fallback per-row evaluation for non-unnestable correlated subqueries
    for rem in remaining {
        let mut f = Vec::with_capacity(rows.len());
        for r in rows {
            ctx.check_timeout()?;
            let mut rs = InSetScope::new();
            let b = materialize_subqueries_impl(ctx, tx, rem.clone(), Some((&r, scope)), ctes, &mut rs).await?;
            if eval_predicate(&b, &r, scope)? { f.push(r); }
        }
        rows = f;
        if rows.is_empty() { return Ok(rows); }
    }
    Ok(rows)
}

#[allow(clippy::too_many_arguments)]
async fn execute_select_query(ctx: &ExecCtx<'_>, mut tx: Option<&mut Transaction>, sel: &mut Select, order_by: Option<&OrderBy>, lock_mode: Option<LockMode>, offset_n: usize, limit_n: Option<usize>, ctes: &CteMap) -> DbResult<QueryOut> {
    if sel.qualify.is_some() { return Err(DbError::Unsupported("QUALIFY clause is not supported".into())); }
    if sel.top.is_some() { return Err(DbError::Unsupported("TOP clause is not supported".into())); }
    if sel.prewhere.is_some() { return Err(DbError::Unsupported("PREWHERE clause is not supported".into())); }
    if !sel.named_window.is_empty() { return Err(DbError::Unsupported("named WINDOW clause is not supported".into())); }
    let group_exprs = match &sel.group_by {
        GroupByExpr::Expressions(e, mods) => {
            if !mods.is_empty() { return Err(DbError::Unsupported(format!("GROUP BY modifiers ({mods:?}) are not supported"))); }
            e.clone()
        }
        GroupByExpr::All(_) => return Err(DbError::Unsupported("GROUP BY ALL is not supported".into())),
    };
    if lock_mode.is_none() && order_by.is_none() && offset_n == 0 && let Some(fast) = try_pk_semijoin_count(ctx, tx.as_deref(), sel, limit_n, ctes).await? { return Ok(fast); }
    let (mut query_in_sets, outer_aliases) = (InSetScope::new(), collect_select_aliases(sel));
    let has_correlated_where = match sel.selection.as_ref() { Some(e) if expr_has_subquery(e) => expr_has_conditional_subquery(e) || expr_has_correlated_subquery(ctx, tx.as_deref(), e, &outer_aliases, ctes).await, _ => false };
    if !has_correlated_where && sel.selection.as_ref().is_some_and(expr_has_subquery) && let Some(we) = sel.selection.take() {
        sel.selection = Some(materialize_subqueries_impl(ctx, tx.as_deref(), we, None, ctes, &mut query_in_sets).await?); }
    if let Some(hv) = sel.having.take() {
        sel.having = Some(if expr_has_subquery(&hv) && !expr_contains_agg(&hv) && !expr_has_conditional_subquery(&hv) && !expr_has_correlated_subquery(ctx, tx.as_deref(), &hv, &outer_aliases, ctes).await { materialize_subqueries_impl(ctx, tx.as_deref(), hv, None, ctes, &mut query_in_sets).await? } else { hv });
    }
    let (is_agg, has_win, has_proj_sq) = (!group_exprs.is_empty() || has_aggregate_in_projection(&sel.projection) || sel.having.as_ref().is_some_and(expr_contains_agg), projection_has_window(&sel.projection), sel.projection.iter().any(select_item_has_subquery));
    let order_exprs = order_by.and_then(|ob| match &ob.kind { OrderByKind::Expressions(e) => Some(e.as_slice()), _ => None });
    if is_agg && sel.from.len() == 1 && sel.from[0].joins.is_empty() && lock_mode.is_none() && group_exprs.is_empty() && sel.having.is_none() && sel.distinct.is_none() && !has_win && !has_correlated_where && !has_proj_sq && order_by.is_none() && offset_n == 0
    && let Some(fast_agg) = try_fast_single_table_agg(ctx, tx.as_deref_mut(), sel, limit_n, ctes).await? { return Ok(fast_agg); }
    let can_push_single = sel.from.len() == 1 && sel.from[0].joins.is_empty() && !is_agg && !has_win && !has_correlated_where && !has_proj_sq && sel.having.is_none() && sel.distinct.is_none();
    let raw_limit_cap = limit_n.map(|l| offset_n.saturating_add(l));
    let (early_limit, order_push_hint) = ((can_push_single && order_by.is_none()).then_some(raw_limit_cap).flatten(), order_exprs.filter(|_| can_push_single && lock_mode.is_none()).map(|oe| (oe, raw_limit_cap)));
    let (mut rows, mut scope, mut col_types, filter_applied, order_satisfied) = if sel.from.is_empty() { (vec![Vec::new()], RowScope::default(), Vec::new(), false, false) }
    else { execute_from_and_joins_ext(ctx, tx.as_deref_mut(), sel, order_by, lock_mode, early_limit, order_push_hint, ctes).await? };
    for pe in [(!filter_applied).then_some(sel.selection.as_ref()).flatten()].into_iter().flatten() {
        rows = filter_rows_with_unnest(ctx, tx.as_deref(), rows, pe, &scope, ctes).await?;
    }
    if let Some(hv) = sel.having.as_ref() {
        sel.having = Some(resolve_select_aliases_in_expr(hv, &sel.projection, &scope, is_agg, "HAVING")?);
    }
    if !is_agg && let Some(hv) = sel.having.as_ref() {
        rows = filter_rows_with_unnest(ctx, tx.as_deref(), rows, hv, &scope, ctes).await?;
    }
    let resolved_group_exprs = if group_exprs.is_empty() {
        Vec::new()
    } else {
        resolve_group_by_exprs(&group_exprs, &sel.projection, &scope)?
    };
    if has_win && !is_agg {
        for item in &mut sel.projection {
            if let SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } | SelectItem::ExprWithAliases { expr: e, .. } = item
                && expr_has_window(e) && expr_has_subquery(e)
                && !expr_has_conditional_subquery(e)
                && !expr_has_correlated_subquery(ctx, tx.as_deref(), e, &outer_aliases, ctes).await
            {
                let orig = std::mem::replace(e, Expr::Value(Value::Null.into()));
                *e = materialize_subqueries_impl(ctx, tx.as_deref(), orig, None, ctes, &mut query_in_sets).await?;
            }
        }
        evaluate_windows(&mut sel.projection, &mut rows, &mut scope, &mut col_types, ctx.qos)?;
    }
    let distinct = match &sel.distinct { None | Some(Distinct::All) => false, Some(Distinct::Distinct) => true, Some(o) => return Err(DbError::Unsupported(format!("SELECT {o:?} is not supported"))) };
    let (eff_order_exprs, explicit_aliases) = (if order_satisfied { None } else { order_exprs }, collect_explicit_alias_map(&sel.projection));
    let (columns, out_rows, out_collations, out_coercibilities) = if is_agg { if has_win {
            let (mut extra_aggs, mut post_proj, mut win_flags) = (Vec::new(), Vec::with_capacity(sel.projection.len()), Vec::with_capacity(sel.projection.len()));
            for item in &sel.projection { let mut cloned = item.clone();
            let is_w = match &mut cloned { SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } | SelectItem::ExprWithAliases { expr: e, .. } if expr_has_window(e) => { extract_aggs_for_window(e, &mut extra_aggs); true } _ => false };
            win_flags.push(is_w); post_proj.push(cloned); }
            let mut eff_order_vec: Option<Vec<OrderByExpr>> = order_exprs.map(|oe| oe.to_vec());
            if let Some(ref mut eov) = eff_order_vec {
                for o in eov.iter_mut() { extract_aggs_for_window(&mut o.expr, &mut extra_aggs); }
            }
            let mut agg_sel = sel.clone();
            for (name, expr) in extra_aggs { agg_sel.projection.push(SelectItem::ExprWithAlias { expr, alias: Ident::new(name) }); }
            // Expose unprojected GROUP BY columns so OVER(PARTITION BY/ORDER BY gcol) and ORDER BY gcol can resolve them.
            let proj_has_col = |t_alias: Option<&str>, c_name: &str| {
                sel.projection.iter().any(|it| match it {
                    SelectItem::UnnamedExpr(pe) => try_resolve_col(pe, &scope)
                        .and_then(|ci| scope.bindings.get(ci))
                        .is_some_and(|b| b.col_name.eq_ignore_ascii_case(c_name) && t_alias.is_none_or(|ta| b.table_alias.as_deref().is_some_and(|ba| ba.eq_ignore_ascii_case(ta)))),
                    SelectItem::ExprWithAlias { alias, .. } => ident_name(alias).eq_ignore_ascii_case(c_name),
                    SelectItem::ExprWithAliases { aliases, .. } => aliases.first().is_some_and(|a| ident_name(a).eq_ignore_ascii_case(c_name)),
                    _ => false,
                })
            };
            for ge in &resolved_group_exprs {
                if let Some(ci) = try_resolve_col(ge, &scope) && let Some(b) = scope.bindings.get(ci)
                    && !proj_has_col(b.table_alias.as_deref(), &b.col_name)
                {
                    agg_sel.projection.push(SelectItem::UnnamedExpr(ge.clone()));
                }
            }
            let (c, mut or, mut os, orig_coercs, _) = execute_group_and_aggregate(ctx, tx.as_deref(), &agg_sel, &resolved_group_exprs, &rows, &scope, ctes, None, &explicit_aliases).await?;
            for (idx, it) in sel.projection.iter().enumerate() {
                if let SelectItem::ExprWithAlias { expr: pe, alias } = it
                    && let Some(ci) = try_resolve_col(pe, &scope)
                    && let Some(sb) = scope.bindings.get(ci)
                    && ident_name(alias).eq_ignore_ascii_case(&sb.col_name)
                    && let Some(ob) = os.bindings.get_mut(idx)
                    && ob.table_alias.is_none()
                {
                    ob.table_alias = sb.table_alias.clone();
                }
            }
            for (idx, is_w) in win_flags.iter().copied().enumerate() { if !is_w && let Some(cm) = c.get(idx) {
                let synth = format!("__grp_out_{idx}");
                os.bindings.push(ColumnBinding { table_alias: None, col_name: synth.clone(), index: idx, collation: os.bindings.get(idx).map_or(Collation::Utf8mb4Bin, |b| b.collation) });
                post_proj[idx] = SelectItem::ExprWithAlias { expr: Expr::Identifier(Ident::new(synth)), alias: Ident::new(&cm.name) };
            } }
            for item in &mut post_proj {
                if let SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } | SelectItem::ExprWithAliases { expr: e, .. } = item
                    && expr_has_window(e) && expr_has_subquery(e)
                    && !expr_has_conditional_subquery(e)
                    && !expr_has_correlated_subquery(ctx, tx.as_deref(), e, &outer_aliases, ctes).await
                {
                    let orig = std::mem::replace(e, Expr::Value(Value::Null.into()));
                    *e = materialize_subqueries_impl(ctx, tx.as_deref(), orig, None, ctes, &mut query_in_sets).await?;
                }
            }
            let mut post_types = vec![DataType::Double; c.len()]; evaluate_windows(&mut post_proj, &mut or, &mut os, &mut post_types, ctx.qos)?;
            if let Some(ref eov) = eff_order_vec {
                let (wc, wor, mut wos, mut wcoercs) = execute_projection_unified(ctx, tx.as_deref(), &post_proj, &or, &os, &post_types, ctes, &outer_aliases).await?;
                for (idx, is_w) in win_flags.into_iter().enumerate() {
                    if !is_w && let (Some(dst), Some(&src)) = (wcoercs.get_mut(idx), orig_coercs.get(idx)) { *dst = src; }
                }
                for (idx, b) in wos.bindings.iter_mut().enumerate() {
                    if b.table_alias.is_none() && let Some(ta) = os.bindings.get(idx).and_then(|ob| ob.table_alias.as_ref()) {
                        b.table_alias = Some(ta.clone());
                    }
                }
                let wcols: Vec<Collation> = wos.bindings.iter().map(|b| b.collation).collect();
                let dirs: Vec<(bool, Option<bool>)> = eov.iter().map(|o| (!matches!(o.options.sort, Some(OrderBySort::Desc)), o.options.nulls_first)).collect();
                let cols_ci: Vec<Collation> = eov.iter().map(|o| order_by_collation(&o.expr, &os, &wos, &wcols, &explicit_aliases)).collect();
                let keyed = or.iter().zip(wor).map(|(fr, pr)| Ok((pr.clone(), eov.iter().map(|o| eval_order_key_ext(&o.expr, fr, &os, &pr, &wos, &wc, &explicit_aliases)).collect::<DbResult<Vec<_>>>()?))).collect::<DbResult<Vec<_>>>()?;
                (wc, finish_keyed_topn(keyed, &wcols, distinct, &dirs, &cols_ci, offset_n, limit_n), wcols, wcoercs)
            } else {
                let (wc, mut wor, mut wos, mut wcoercs) = execute_projection_owned(ctx, tx.as_deref(), &post_proj, or, &os, &post_types, ctes, &outer_aliases).await?;
                for (idx, is_w) in win_flags.into_iter().enumerate() {
                    if !is_w && let (Some(dst), Some(&src)) = (wcoercs.get_mut(idx), orig_coercs.get(idx)) { *dst = src; }
                }
                for (idx, b) in wos.bindings.iter_mut().enumerate() {
                    if b.table_alias.is_none() && let Some(ta) = os.bindings.get(idx).and_then(|ob| ob.table_alias.as_ref()) {
                        b.table_alias = Some(ta.clone());
                    }
                }
                let wcols: Vec<Collation> = wos.bindings.iter().map(|b| b.collation).collect();
                finalize_rows(&mut wor, &wc, &wcols, &wos, distinct, None, offset_n, limit_n)?; (wc, wor, wcols, wcoercs)
            } } else {
            let (c, mut or, os, ocoercs, order_keys) = execute_group_and_aggregate(ctx, tx.as_deref(), sel, &resolved_group_exprs, &rows, &scope, ctes, order_exprs, &explicit_aliases).await?;
            let ocols: Vec<Collation> = os.bindings.iter().map(|b| b.collation).collect();
            if let (Some(oe), Some(oks)) = (order_exprs, order_keys) {
            let dirs: Vec<(bool, Option<bool>)> = oe.iter().map(|o| (!matches!(o.options.sort, Some(OrderBySort::Desc)), o.options.nulls_first)).collect();
            let cols_ci: Vec<Collation> = oe.iter().map(|o| order_by_collation(&o.expr, &scope, &os, &ocols, &explicit_aliases)).collect();
            or = finish_keyed_topn(or.into_iter().zip(oks).collect(), &ocols, distinct, &dirs, &cols_ci, offset_n, limit_n);
            } else { finalize_rows(&mut or, &c, &ocols, &os, distinct, None, offset_n, limit_n)?; } (c, or, ocols, ocoercs) }
        } else if let Some(oe) = eff_order_exprs {
        let (c, pr, os, ocoercs) = execute_projection_unified(ctx, tx.as_deref(), &sel.projection, &rows, &scope, &col_types, ctes, &outer_aliases).await?;
        let ocols: Vec<Collation> = os.bindings.iter().map(|b| b.collation).collect();
        let dirs: Vec<(bool, Option<bool>)> = oe.iter().map(|o| (!matches!(o.options.sort, Some(OrderBySort::Desc)), o.options.nulls_first)).collect();
        let cols_ci: Vec<Collation> = oe.iter().map(|o| order_by_collation(&o.expr, &scope, &os, &ocols, &explicit_aliases)).collect();
        let keyed = rows.iter().zip(pr).map(|(fr, pr)| Ok((pr.clone(), oe.iter().map(|o| eval_order_key_ext(&o.expr, fr, &scope, &pr, &os, &c, &explicit_aliases)).collect::<DbResult<Vec<_>>>()?))).collect::<DbResult<Vec<_>>>()?;
        (c, finish_keyed_topn(keyed, &ocols, distinct, &dirs, &cols_ci, offset_n, limit_n), ocols, ocoercs) } else {
        let (c, mut or, os, ocoercs) = execute_projection_owned(ctx, tx.as_deref(), &sel.projection, rows, &scope, &col_types, ctes, &outer_aliases).await?;
        let ocols: Vec<Collation> = os.bindings.iter().map(|b| b.collation).collect();
        finalize_rows(&mut or, &c, &ocols, &os, distinct, None, offset_n, limit_n)?; (c, or, ocols, ocoercs) };
    Ok(QueryOut { out: ExecutionOutput { columns, rows: out_rows, rows_affected: 0, last_insert_id: None, lsn: ctx.snapshot_lsn, new_database: None, executed_ddl: false }, collations: out_collations, coercibilities: out_coercibilities })
    }
fn order_by_collation(expr: &Expr, scope: &RowScope, out_scope: &RowScope, ocols: &[Collation], explicit_aliases: &HashMap<String, usize>) -> Collation {
    if let Expr::Value(vw) = expr && let Value::Number(n, _) = &vw.value && let Ok(p) = n.parse::<usize>() && let Some(i) = p.checked_sub(1) {
        return ocols.get(i).copied().unwrap_or(Collation::Utf8mb4Bin);
    }
    if let Expr::Identifier(id) = expr && let Some(&pi) = explicit_aliases.get(&id.value.to_ascii_lowercase()) {
        return ocols.get(pi).copied().unwrap_or(Collation::Utf8mb4Bin);
    }
    combine_collation_info(expr_collation_info(expr, scope), expr_collation_info(expr, out_scope)).0
}
fn finish_keyed_topn(mut keyed: Vec<(Row, Vec<Datum>)>, ocols: &[Collation], distinct: bool, dirs: &[(bool, Option<bool>)], cols_ci: &[Collation], offset_n: usize, limit_n: Option<usize>) -> Vec<Row> {
    if distinct { let mut seen = HashSet::with_capacity(keyed.len()); keyed.retain(|(r, _)| seen.insert(normalize_row_key(r, ocols))); }
    topn_sort(&mut keyed, offset_n, limit_n, |a, b| cmp_key_vecs(&a.1, &b.1, dirs, cols_ci));
    let mut out: Vec<Row> = keyed.into_iter().map(|(r, _)| r).collect();
    if offset_n > 0 { if offset_n >= out.len() { out.clear(); } else { out.drain(0..offset_n); } }
    if let Some(lim) = limit_n { out.truncate(lim); } out }
#[inline] fn normalize_row_key(row: &Row, cols: &[Collation]) -> Row { row.iter().enumerate().map(|(i, d)| normalize_datum_for_collation(d, cols.get(i).copied().unwrap_or(Collation::Utf8mb4Bin))).collect() }
fn dedup_rows(rows: &mut Vec<Row>, cols: &[Collation]) { let mut seen = HashSet::with_capacity(rows.len()); rows.retain(|r| seen.insert(normalize_row_key(r, cols))); }
fn eval_order_key_ext(expr: &Expr, fr: &Row, fs: &RowScope, pr: &Row, os: &RowScope, cols: &[ColumnMeta], explicit_aliases: &HashMap<String, usize>) -> DbResult<Datum> {
    if let Expr::Value(vw) = expr && let Value::Number(n, _) = &vw.value && let Ok(p) = n.parse::<usize>() && let Some(i) = p.checked_sub(1) { return Ok(pr.get(i).cloned().unwrap_or(Datum::Null)); }
    if let Expr::Identifier(id) = expr {
        if let Some(&pi) = explicit_aliases.get(&id.value.to_ascii_lowercase()) { return Ok(pr.get(pi).cloned().unwrap_or(Datum::Null)); }
        if let Ok(i) = fs.resolve(None, &id.value) { return Ok(fr.get(i).cloned().unwrap_or(Datum::Null)); }
        if let Some(i) = cols.iter().position(|c| c.name.eq_ignore_ascii_case(&id.value)) { return Ok(pr.get(i).cloned().unwrap_or(Datum::Null)); }
        } eval_expr(expr, fr, fs).or_else(|_| eval_expr(expr, pr, os)) }
fn cmp_key_vecs(a: &[Datum], b: &[Datum], dirs: &[(bool, Option<bool>)], collations: &[Collation]) -> Ordering {
    for (((va, vb), &(asc, nf)), &col) in a.iter().zip(b).zip(dirs).zip(collations) { let o = match (va.is_null(), vb.is_null()) {
            (true, true) => Ordering::Equal, (true, false) => if nf.unwrap_or(asc) { Ordering::Less } else { Ordering::Greater },
            (false, true) => if nf.unwrap_or(asc) { Ordering::Greater } else { Ordering::Less },
            (false, false) => { let c = if let (Datum::Enum(a,_), Datum::Enum(b,_)) = (va,vb) { a.cmp(b) } else if col.is_case_insensitive() && matches!((va, vb), (Datum::String(_), Datum::String(_))) { cmp_datum_collation(va, vb, col) } else { va.cmp_total(vb) }; if asc { c } else { c.reverse() } }
            }; if o != Ordering::Equal { return o; } } Ordering::Equal }
fn topn_sort<T>(items: &mut Vec<T>, offset_n: usize, limit_n: Option<usize>, cmp: impl Fn(&T, &T) -> Ordering) {
    if let Some(lim) = limit_n { let n = offset_n.saturating_add(lim); if n == 0 { items.clear(); return; }
        if n < items.len() { items.select_nth_unstable_by(n, &cmp); items.truncate(n); } } items.sort_by(cmp); }
fn sort_rows_topn(rows: &mut Vec<Row>, exprs: &[OrderByExpr], scope: &RowScope, cols: &[ColumnMeta], offset_n: usize, limit_n: Option<usize>) -> DbResult<()> {
    let dirs: Vec<(bool, Option<bool>)> = exprs.iter().map(|o| (!matches!(o.options.sort, Some(OrderBySort::Desc)), o.options.nulls_first)).collect();
    let ocols: Vec<Collation> = scope.bindings.iter().map(|b| b.collation).collect();
    let empty_aliases = HashMap::new();
    let cols_ci: Vec<Collation> = exprs.iter().map(|o| order_by_collation(&o.expr, scope, scope, &ocols, &empty_aliases)).collect();
    let mut keyed: Vec<(Row, Vec<Datum>)> = std::mem::take(rows).into_iter().map(|r| {
        let k = exprs.iter().map(|o| eval_order_key_ext(&o.expr, &r, scope, &r, scope, cols, &empty_aliases)).collect::<DbResult<Vec<_>>>()?;
        Ok((r, k)) }).collect::<DbResult<Vec<_>>>()?;
    topn_sort(&mut keyed, offset_n, limit_n, |a, b| cmp_key_vecs(&a.1, &b.1, &dirs, &cols_ci));
    *rows = keyed.into_iter().map(|(r, _)| r).collect(); Ok(()) }
#[derive(Clone, Copy, PartialEq, Eq)] enum SimpleJoinKind { Inner, Left, Right }
fn push_joins<'a>(pending: &mut Vec<(&'a TableFactor, SimpleJoinKind, Option<&'a Expr>)>, joins: &'a [Join]) -> DbResult<()> {
    for j in joins { let (kind, on) = match &j.join_operator {
            JoinOperator::Inner(JoinConstraint::On(e)) | JoinOperator::Join(JoinConstraint::On(e)) | JoinOperator::CrossJoin(JoinConstraint::On(e)) => (SimpleJoinKind::Inner, Some(e)),
            JoinOperator::LeftOuter(JoinConstraint::On(e)) | JoinOperator::Left(JoinConstraint::On(e)) => (SimpleJoinKind::Left, Some(e)),
            JoinOperator::RightOuter(JoinConstraint::On(e)) | JoinOperator::Right(JoinConstraint::On(e)) => (SimpleJoinKind::Right, Some(e)),
            JoinOperator::CrossJoin(JoinConstraint::None) | JoinOperator::Inner(JoinConstraint::None) | JoinOperator::Join(JoinConstraint::None) => (SimpleJoinKind::Inner, None),
            other => return Err(DbError::Unsupported(format!("join type: {other:?}"))), }; pending.push((&j.relation, kind, on)); } Ok(()) }
fn collect_unique_table_aliases(sel: &Select) -> HashSet<String> { let mut counts: HashMap<String, usize> = HashMap::new();
    let mut add = |f: &TableFactor| match f {
        TableFactor::Table { name, alias, .. } => *counts.entry(alias.as_ref().map_or_else(|| object_name_last(name), |a| ident_name(&a.name)).to_ascii_lowercase()).or_insert(0) += 1,
        TableFactor::Derived { alias: Some(a), .. } => *counts.entry(ident_name(&a.name).to_ascii_lowercase()).or_insert(0) += 1, _ => {} };
    for twj in &sel.from { add(&twj.relation); for j in &twj.joins { add(&j.relation); } }
    counts.into_iter().filter_map(|(k, c)| (c == 1).then_some(k)).collect() }
fn expr_exclusively_refs_qualifier(expr: &Expr, target_alias: &str) -> bool { let mut has_ref = false;
    visit_expressions(expr, |sub| match sub { Expr::Identifier(_) => ControlFlow::Break(()),
        Expr::CompoundIdentifier(ids) => if ids.len() == 2 && ids[0].value.eq_ignore_ascii_case(target_alias) { has_ref = true; ControlFlow::Continue(()) } else { ControlFlow::Break(()) },
        _ => ControlFlow::Continue(()), }).is_continue() && has_ref }
fn extract_pushed_join_filter(factor: &TableFactor, selection: Option<&Expr>, unique_aliases: &HashSet<String>) -> Option<Expr> {
    let (we, TableFactor::Table { name, alias, .. }) = (selection?, factor) else { return None; };
    let eff = alias.as_ref().map_or_else(|| object_name_last(name), |a| ident_name(&a.name)).to_ascii_lowercase();
    if !unique_aliases.contains(&eff) { return None; } let mut conjuncts = Vec::new(); collect_top_and_conjuncts(we, &mut conjuncts);
    conjuncts.into_iter().filter(|c| !expr_has_subquery(c) && expr_exclusively_refs_qualifier(c, &eff)).cloned().reduce(|acc, c| Expr::BinaryOp { left: Box::new(acc), op: BinaryOperator::And, right: Box::new(c) })
    }
#[derive(Debug, Clone)]
enum JoinIndexPlan { PkPoint { pairs: Vec<(usize, usize)> }, PkPrefix { pairs: Vec<(usize, usize)> }, SecondaryIndex { index: IndexDef, pairs: Vec<(usize, usize)> } }
impl JoinIndexPlan { fn describe(&self, table: &str) -> String {
        match self { Self::PkPoint { .. } => format!("PkLookupJoin({table})"), Self::PkPrefix { .. } => format!("PkPrefixLookupJoin({table})"), Self::SecondaryIndex { index, .. } => format!("IndexNestedLoopJoin({table} USING {})", index.name) }
        }
    fn pairs(&self) -> &[(usize, usize)] { match self { Self::PkPoint { pairs } | Self::PkPrefix { pairs } | Self::SecondaryIndex { pairs, .. } => pairs } }
    }
enum InljKeyCast { Val(Datum), NoMatch, Unsupported }
fn inlj_cast_key_datum(lv: &Datum, rcol: &ColumnDef) -> InljKeyCast { if lv.is_null() { return InljKeyCast::NoMatch; }
    let same_family = matches!((&rcol.data_type, lv), (DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt | DataType::Decimal { .. } | DataType::Float | DataType::Double, Datum::Int64(_) | Datum::Decimal(_) | Datum::Float64(_)) | (DataType::Varchar(_) | DataType::Text, Datum::String(_)) | (DataType::Date, Datum::Date(_)) | (DataType::DateTime | DataType::Timestamp, Datum::Timestamp(_)) | (DataType::Boolean, Datum::Bool(_)));
    if !same_family { return InljKeyCast::Unsupported; }
    match lv.cast_to(&rcol.data_type).ok().filter(|c| c.cmp_sql(lv) == Ordering::Equal) { Some(c) => InljKeyCast::Val(normalize_datum_for_collation(&c, rcol.collation)), None => InljKeyCast::NoMatch }
    }
fn choose_inlj_plan(r_schema: &TableSchema, l_types: &[DataType], r_types: &[DataType], ls: &RowScope, rs: &RowScope, cs: &RowScope, on_expr: &Expr) -> Option<JoinIndexPlan> {
    let (mut eqs, mut rest) = (Vec::new(), Vec::new()); split_join_equi(on_expr, l_types, r_types, ls, rs, cs, &mut eqs, &mut rest);
    let mut eq_by_rcol: HashMap<usize, usize> = HashMap::new(); for (li, ri, col) in eqs {
        if let Some(rcol) = r_schema.columns.get(ri) && !matches!(rcol.data_type, DataType::Json | DataType::Blob) && (!col.is_case_insensitive() || rcol.collation.is_case_insensitive()) {
            eq_by_rcol.entry(ri).or_insert(li); } }
    if eq_by_rcol.is_empty() { return None; } let mut pk_pairs = Vec::new();
    if !r_schema.has_implicit_rowid && !r_schema.primary_key.is_empty() { for pk_col in &r_schema.primary_key {
            let Some(ri) = r_schema.column_index(pk_col) else { break; };
            if let Some(&li) = eq_by_rcol.get(&ri) { pk_pairs.push((li, ri)); } else { break; } }
        if pk_pairs.len() == r_schema.primary_key.len() { return Some(JoinIndexPlan::PkPoint { pairs: pk_pairs }); } }
    type SecJoinCand = (IndexDef, Vec<(usize, usize)>, (usize, usize)); let mut best_sec: Option<SecJoinCand> = None;
    for idx in r_schema.indexes.iter().filter(|i| i.state == IndexState::Ready && matches!(i.kind, IndexKind::BTree)) {
        let mut pairs = Vec::new(); for cn in &idx.columns { let Some(ri) = r_schema.column_index(cn) else { break; };
            if let Some(&li) = eq_by_rcol.get(&ri) { pairs.push((li, ri)); } else { break; } }
        if !pairs.is_empty() && unique_btree_null_complete(r_schema, idx, pairs.len()) {
            let score = (usize::from(idx.is_unique && pairs.len() == idx.columns.len() && !idx.columns.is_empty()), pairs.len());
            if best_sec.as_ref().is_none_or(|b| score > b.2) { best_sec = Some((idx.clone(), pairs, score)); } } }
    if let Some((idx, pairs, (full_unique, sec_len))) = best_sec && (full_unique == 1 || sec_len > pk_pairs.len()) {
        return Some(JoinIndexPlan::SecondaryIndex { index: idx, pairs }); }
    (!pk_pairs.is_empty()).then_some(JoinIndexPlan::PkPrefix { pairs: pk_pairs }) }
#[allow(clippy::too_many_arguments)]
async fn try_load_join_right_fast(ctx: &ExecCtx<'_>, mut tx: Option<&mut Transaction>, rel: &TableFactor, kind: SimpleJoinKind, on_expr: Option<&Expr>, l_rows: &[Row], l_scope: &RowScope, l_types: &[DataType], r_pushed: Option<&Expr>, lock_mode: Option<LockMode>, proj_refs: Option<(bool, &[&Expr])>, ctes: &CteMap) -> DbResult<Option<(Vec<Row>, RowScope, Vec<DataType>)>> {
    if lock_mode.is_some() || !matches!(kind, SimpleJoinKind::Inner | SimpleJoinKind::Left) { return Ok(None); }
    let TableFactor::Table { name, alias, .. } = rel else { return Ok(None); };
    if is_info_schema_name(ctx, name).is_some() { return Ok(None); }
    let (eff_db, tn) = resolve_db_and_table(ctx.database, name)?;
    let alias_name = alias.as_ref().map(|a| ident_name(&a.name));
    if name.0.len() == 1 && ctes.contains_key(&tn.to_ascii_lowercase()) { return Ok(None); }
    ctx.tenant.check_privilege(&eff_db, Some(&tn), Privilege::Select)?;
    let Some(r_schema) = ctx.catalog.get_table_arc_at(ctx.tenant.tenant_id, &eff_db, &tn, tx.as_deref(), ctx.catalog_lsn(tx.as_deref())).await? else { return Ok(None); };
    let (r_scope, r_types) = (table_scope(&r_schema, alias_name.as_deref()), r_schema.columns.iter().map(|c| c.data_type.clone()).collect::<Vec<_>>());
    if l_rows.is_empty() { return Ok(Some((Vec::new(), r_scope, r_types))); }
    if l_rows.len() > INLJ_MAX_DRIVING_ROWS { return Ok(None); } let Some(on_e) = on_expr else { return Ok(None); };
    if r_pushed.is_some() && matches!(choose_access_path(&r_schema, r_pushed), AccessPath::PkPointGet { .. }) { return Ok(None); }
    let lw = l_types.len();
    let mut cb = l_scope.bindings.clone(); cb.extend(r_scope.bindings.iter().cloned().map(|mut b| { b.index += lw; b }));
    let cs = RowScope { bindings: cb };
    let Some(plan) = choose_inlj_plan(&r_schema, l_types, &r_types, l_scope, &r_scope, &cs, on_e) else { return Ok(None); };
    let (pairs, mut seen_keys, mut key_tuples) = (plan.pairs(), HashSet::with_capacity(l_rows.len()), Vec::with_capacity(l_rows.len()));
    for lr in l_rows { let (mut tuple, mut matched) = (Vec::with_capacity(pairs.len()), true); for &(li, ri) in pairs {
            match inlj_cast_key_datum(&lr[li], &r_schema.columns[ri]) { InljKeyCast::Val(d) => tuple.push(d),
            InljKeyCast::NoMatch => { matched = false; break; } InljKeyCast::Unsupported => return Ok(None), } }
        if matched && seen_keys.insert(tuple.clone()) { key_tuples.push(tuple); } }
    if key_tuples.is_empty() { return Ok(Some((Vec::new(), r_scope, r_types))); }
    let needed = proj_refs.and_then(|(st, ex)| collect_referenced_col_ids(&r_schema, ex, st));
    let mask = needed.as_ref().map(|ids| r_schema.columns.iter().map(|c| ids.contains(&c.col_id)).collect::<Vec<_>>());
    let (eval_we, tid, max_scan, scan_ts) = (r_pushed.filter(|f| !expr_has_subquery(f)), ctx.tenant.tenant_id, ctx.tenant.quota.max_scan_rows as usize, resolve_scan_ts(ctx, tx.as_deref(), false));
    let (mut scanned, mut out_rows) = (0usize, Vec::new()); match plan { JoinIndexPlan::PkPoint { .. } => for tuple in &key_tuples {
            scanned += 1;
            if scanned & 63 == 0 { ctx.check_timeout()?; }
            if scanned > max_scan { return Err(DbError::QueryLimitExceeded(format!("scan exceeded max_scan_rows ({max_scan})"))); }
            let epk = encode_pk_suffix(tuple);
            if let Some(rv) = read_row_key(ctx, tx.as_deref_mut(), encode_row_key_from_pk_bytes(tid, r_schema.table_id, &epk), None).await? {
            let r = decode_opt_mask(ctx, tx.as_deref(), &r_schema, &epk, &rv, mask.as_deref(), false).await?;
            if let Some(we) = eval_we && !eval_predicate(we, &r, &r_scope)? { continue; } ctx.charge_mem(approx_row_bytes(&r))?; out_rows.push(r); } },
        JoinIndexPlan::PkPrefix { .. } => { let pfx = encode_table_row_prefix(tid, r_schema.table_id); for tuple in &key_tuples {
            let (s, e) = build_prefixed_range_bounds(&pfx, tuple, &RangeBound::Unbounded, &RangeBound::Unbounded);
            for (k, v) in scan_range_at_limit(ctx, tx.as_deref(), &s, &e, scan_ts, Some(max_scan.saturating_sub(scanned).saturating_add(1))).await? {
            scanned += 1;
            if scanned & 63 == 0 { ctx.check_timeout()?; }
            if scanned > max_scan { return Err(DbError::QueryLimitExceeded(format!("scan exceeded max_scan_rows ({max_scan})"))); }
            let r = decode_opt_mask(ctx, tx.as_deref(), &r_schema, &k[pfx.len()..], &v, mask.as_deref(), false).await?;
            if let Some(we) = eval_we && !eval_predicate(we, &r, &r_scope)? { continue; } ctx.charge_mem(approx_row_bytes(&r))?; out_rows.push(r); } } }
        JoinIndexPlan::SecondaryIndex { index, .. } => {
            let (pfx, ncols, cov_map, mut seen_epks) = (encode_index_prefix(tid, r_schema.table_id, index.index_id), index.columns.len(), try_build_covering_index_map(&r_schema, &index, needed.as_ref(), eval_we), HashSet::new());
            for tuple in &key_tuples {
            let (s, e) = build_prefixed_range_bounds(&pfx, tuple, &RangeBound::Unbounded, &RangeBound::Unbounded);
            for (k, v) in scan_range_at_limit(ctx, tx.as_deref(), &s, &e, scan_ts, Some(max_scan.saturating_sub(scanned).saturating_add(1))).await? {
            scanned += 1;
            if scanned & 63 == 0 { ctx.check_timeout()?; }
            if scanned > max_scan { return Err(DbError::QueryLimitExceeded(format!("scan exceeded max_scan_rows ({max_scan})"))); }
            let Some(r) = decode_btree_index_row(ctx, tx.as_deref_mut(), &r_schema, &index, pfx.len(), ncols, &k, &v, cov_map.as_ref(), mask.as_deref(), Some(&mut seen_epks)).await? else { continue; };
            if let Some(we) = eval_we && !eval_predicate(we, &r, &r_scope)? { continue; } ctx.charge_mem(approx_row_bytes(&r))?; out_rows.push(r); } } } }
    Ok(Some((out_rows, r_scope, r_types))) }
struct CboTableNode<'a> { factor: &'a TableFactor, table_name: String, schema: Arc<TableSchema>, scope: RowScope, types: Vec<DataType>, pushed_filter: Option<Expr>, est_rows: u64 }
struct CboJoinStep { table_idx: usize, on_expr: Option<Expr> }
struct CboInnerJoinPlan<'a> { nodes: Vec<CboTableNode<'a>>, driving_idx: usize, steps: Vec<CboJoinStep> }
fn is_pk_ordered_ap(ap: &AccessPath) -> bool {
    matches!(ap, AccessPath::TableScan | AccessPath::PkRangeScan { .. } | AccessPath::PkPointGet { .. })
}

fn is_eq_cols_pk_prefix(schema: &TableSchema, cols: &[usize]) -> bool {
    if schema.has_implicit_rowid || schema.primary_key.is_empty() || cols.is_empty() { return false; }
    let pk_idx = schema.pk_col_indices();
    cols.len() <= pk_idx.len() && cols.iter().zip(&pk_idx).all(|(a, b)| a == b)
}

async fn estimate_filtered_rows_cbo(ctx: &ExecCtx<'_>, schema: &TableSchema, filter: Option<&Expr>) -> u64 {
    let (stats, base) = table_stats_and_rows(ctx, schema).await;
    match filter {
        Some(f) if !expr_has_subquery(f) => {
            if let Some(ref st) = stats {
                let sel = estimate_filter_selectivity(schema, Some(st), None, f);
                ((base as f64) * sel).round().max(1.0) as u64
            } else {
                choose_access_path_cbo(schema, None, Some(f), None, base, |_| false).est_rows
            }
        }
        _ => base,
    }
}

fn classify_join_conjunct_tables(expr: &Expr, nodes: &[CboTableNode<'_>], alias_map: &HashMap<String, usize>) -> Option<u8> {
    let mut mask = 0u8; visit_expressions(expr, |sub| match sub { Expr::CompoundIdentifier(ids) => {
            if ids.len() != 2 { return ControlFlow::Break(()); }
            let Some(&ti) = alias_map.get(&ids[0].value.to_ascii_lowercase()) else { return ControlFlow::Break(()); };
            if nodes[ti].schema.column_index(&ids[1].value).is_none() { return ControlFlow::Break(()); }
            mask |= 1u8 << ti; ControlFlow::Continue(()) } Expr::Identifier(id) => { let mut matched = None;
            for (ti, n) in nodes.iter().enumerate() { if n.schema.column_index(&id.value).is_some() {
            if matched.is_some() { return ControlFlow::Break(()); } matched = Some(ti); } }
            let Some(ti) = matched else { return ControlFlow::Break(()); }; mask |= 1u8 << ti; ControlFlow::Continue(()) }
        _ => ControlFlow::Continue(()), }).is_continue().then_some(mask) }
async fn try_cbo_plan_inner_joins<'a>(ctx: &ExecCtx<'_>, tx: Option<&Transaction>, first_rel: &'a TableFactor, pending: &[(&'a TableFactor, SimpleJoinKind, Option<&'a Expr>)], selection: Option<&Expr>, unique_aliases: &HashSet<String>, cte_names_lower: &HashSet<String>) -> DbResult<Option<CboInnerJoinPlan<'a>>> {
    if pending.is_empty() || pending.len() > 6 || pending.iter().any(|(_, k, _)| *k != SimpleJoinKind::Inner) { return Ok(None); }
    let (mut nodes, mut alias_map) = (Vec::with_capacity(1 + pending.len()), HashMap::with_capacity(1 + pending.len()));
    for (idx, factor) in std::iter::once(first_rel).chain(pending.iter().map(|(r, _, _)| *r)).enumerate() {
        let TableFactor::Table { name, alias, .. } = factor else { return Ok(None); };
        if is_info_schema_name(ctx, name).is_some() { return Ok(None); }
        let (eff_db, tn) = resolve_db_and_table(ctx.database, name)?;
        if name.0.len() == 1 && cte_names_lower.contains(&tn.to_ascii_lowercase()) { return Ok(None); }
        let alias_str = alias.as_ref().map(|a| ident_name(&a.name));
        let eff_alias = alias_str.as_deref().unwrap_or(&tn).to_ascii_lowercase();
        if !unique_aliases.contains(&eff_alias) { return Ok(None); }
        let Some(schema) = ctx.catalog.get_table_arc_at(ctx.tenant.tenant_id, &eff_db, &tn, tx, ctx.catalog_lsn(tx)).await? else { return Ok(None); };
        let (scope, types, pushed_filter) = (table_scope(&schema, alias_str.as_deref()), schema.columns.iter().map(|c| c.data_type.clone()).collect(), extract_pushed_join_filter(factor, selection, unique_aliases));
        let est_rows = estimate_filtered_rows_cbo(ctx, &schema, pushed_filter.as_ref()).await; alias_map.insert(eff_alias, idx);
        nodes.push(CboTableNode { factor, table_name: tn, schema, scope, types, pushed_filter, est_rows }); }
    let mut conjuncts = Vec::new(); for &(_, _, on_opt) in pending { if let Some(on_e) = on_opt {
            if expr_has_subquery(on_e) { return Ok(None); } let mut parts = Vec::new(); collect_top_and_conjuncts(on_e, &mut parts);
            for p in parts { let Some(m) = classify_join_conjunct_tables(p, &nodes, &alias_map) else { return Ok(None); }; conjuncts.push((p.clone(), m)); }
            } } let driving_idx = (0..nodes.len()).min_by_key(|&i| (nodes[i].est_rows, i)).unwrap();
    let (mut joined_mask, mut used_conj, mut cur_scope, mut cur_types, mut steps) = (1u8 << driving_idx, vec![false; conjuncts.len()], nodes[driving_idx].scope.clone(), nodes[driving_idx].types.clone(), Vec::with_capacity(nodes.len() - 1));
    for _ in 1..nodes.len() { type CboStepCand = (usize, Option<Expr>, Vec<usize>, (u8, u64, usize));
        let mut best: Option<CboStepCand> = None; for (cand, cand_node) in nodes.iter().enumerate() {
            if (joined_mask & (1u8 << cand)) != 0 { continue; }
            let (next_mask, mut step_on, mut newly_used, mut connected) = (joined_mask | (1u8 << cand), None, Vec::new(), false);
            for (ci, (ce, cm)) in conjuncts.iter().enumerate() { if !used_conj[ci] && (*cm & !next_mask) == 0 {
            if (*cm & joined_mask) != 0 && (*cm & (1u8 << cand)) != 0 { connected = true; } newly_used.push(ci);
            step_on = Some(match step_on { None => ce.clone(), Some(acc) => Expr::BinaryOp { left: Box::new(acc), op: BinaryOperator::And, right: Box::new(ce.clone()) } });
            } } let lw = cur_types.len();
            let mut cb = cur_scope.bindings.clone(); cb.extend(cand_node.scope.bindings.iter().cloned().map(|mut b| { b.index += lw; b }));
            let cs = RowScope { bindings: cb };
            let (tier, est) = if connected && let Some(ref oe) = step_on && let Some(jp) = choose_inlj_plan(&cand_node.schema, &cur_types, &cand_node.types, &cur_scope, &cand_node.scope, &cs, oe) {
            match jp { JoinIndexPlan::PkPoint { .. } => (0u8, 1u64), JoinIndexPlan::SecondaryIndex { ref index, ref pairs } if index.is_unique && pairs.len() == index.columns.len() => (0u8, 1u64), _ => (1u8, (cand_node.est_rows / 8).max(2)) }
            } else if connected { (2u8, cand_node.est_rows) } else { (3u8, 1_000_000 + cand_node.est_rows) }; let score = (tier, est, cand);
            if best.as_ref().is_none_or(|b| score < b.3) { best = Some((cand, step_on, newly_used, score)); } }
        let (chosen, step_on, newly_used, _) = best.unwrap(); for ci in newly_used { used_conj[ci] = true; } joined_mask |= 1u8 << chosen;
        let lw = cur_types.len(); cur_scope.bindings.extend(nodes[chosen].scope.bindings.iter().cloned().map(|mut b| { b.index += lw; b }));
        cur_types.extend(nodes[chosen].types.iter().cloned()); steps.push(CboJoinStep { table_idx: chosen, on_expr: step_on }); }
    if driving_idx == 0 && steps.iter().enumerate().all(|(i, st)| st.table_idx == i + 1) { return Ok(None); }
    Ok(Some(CboInnerJoinPlan { nodes, driving_idx, steps })) } type OrderPushHint<'a> = (&'a [OrderByExpr], Option<usize>, HashSet<String>);
#[allow(clippy::too_many_arguments)]
async fn eval_table_with_joins(ctx: &ExecCtx<'_>, mut tx: Option<&mut Transaction>, item: &TableWithJoins, selection: Option<&Expr>, single: bool, unique_aliases: &HashSet<String>, lock_mode: Option<LockMode>, proj_refs: Option<(bool, &[&Expr])>, early_limit: Option<usize>, order_hint: Option<OrderPushHint<'_>>, ctes: &CteMap) -> DbResult<(Vec<Row>, RowScope, Vec<DataType>, bool, bool)> {
    let mut pending = Vec::new(); push_joins(&mut pending, &item.joins)?; if !single && lock_mode.is_none() {
        let cte_keys: HashSet<String> = ctes.keys().cloned().collect();
        if let Some(cbo) = try_cbo_plan_inner_joins(ctx, tx.as_deref(), &item.relation, &pending, selection, unique_aliases, &cte_keys).await? {
            let drv = &cbo.nodes[cbo.driving_idx];
            let (mut rows, mut scope, mut types, _, _) = load_table_factor_ext(ctx, tx.as_deref_mut(), drv.factor, drv.pushed_filter.as_ref(), None, proj_refs, None, None, ctes).await?;
            let mut table_offsets = vec![0usize; cbo.nodes.len()]; for step in &cbo.steps { let rn = &cbo.nodes[step.table_idx];
            table_offsets[step.table_idx] = types.len();
            let (r_rows, r_scope, r_types) = match try_load_join_right_fast(ctx, tx.as_deref_mut(), rn.factor, SimpleJoinKind::Inner, step.on_expr.as_ref(), &rows, &scope, &types, rn.pushed_filter.as_ref(), None, proj_refs, ctes).await? {
            Some(fast) => fast,
            None => { let (rr, rs, rt, _, _) = load_table_factor_ext(ctx, tx.as_deref_mut(), rn.factor, rn.pushed_filter.as_ref(), None, proj_refs, None, None, ctes).await?; (rr, rs, rt) }
            }; let (lw, rw) = (types.len(), r_types.len());
            let mut cb = scope.bindings.clone(); cb.extend(r_scope.bindings.iter().cloned().map(|mut b| { b.index += lw; b }));
            let cs = RowScope { bindings: cb };
            rows = execute_join_op(ctx, SimpleJoinKind::Inner, rows, r_rows, lw, rw, &types, &r_types, &scope, &r_scope, &cs, step.on_expr.as_ref(), false, false)?;
            types.extend(r_types); scope = cs; }
            let (mut orig_bindings, mut orig_types, mut col_perm) = (Vec::with_capacity(types.len()), Vec::with_capacity(types.len()), Vec::with_capacity(types.len()));
            for (ti, n) in cbo.nodes.iter().enumerate() { let (base_out, reord_off) = (orig_types.len(), table_offsets[ti]);
            for mut b in n.scope.bindings.iter().cloned() { b.index += base_out; orig_bindings.push(b); }
            for c in 0..n.types.len() { col_perm.push(reord_off + c); } orig_types.extend(n.types.iter().cloned()); }
            let remapped = rows.into_iter().map(|mut r| col_perm.iter().map(|&src| std::mem::replace(&mut r[src], Datum::Null)).collect()).collect();
            return Ok((remapped, RowScope { bindings: orig_bindings }, orig_types, false, false)); } }
    let last_right = pending.iter().rposition(|(_, k, _)| *k == SimpleJoinKind::Right);
    let first_pushed = (!single && last_right.is_none()).then(|| extract_pushed_join_filter(&item.relation, selection, unique_aliases)).flatten();
    let (mut rows, mut scope, mut types, filter_applied, order_sat) = load_table_factor_ext(ctx, tx.as_deref_mut(), &item.relation, if single { selection } else { first_pushed.as_ref() }, lock_mode, proj_refs, early_limit, if single { order_hint } else { None }, ctes).await?;
    for (j_idx, (rel, kind, on_expr)) in pending.into_iter().enumerate() {
        let r_pushed = (kind != SimpleJoinKind::Left && last_right.is_none_or(|lr| lr <= j_idx)).then(|| extract_pushed_join_filter(rel, selection, unique_aliases)).flatten();
        let (r_rows, r_scope, r_types) = match try_load_join_right_fast(ctx, tx.as_deref_mut(), rel, kind, on_expr, &rows, &scope, &types, r_pushed.as_ref(), lock_mode, proj_refs, ctes).await? {
            Some(fast) => fast,
            None => { let (rr, rs, rt, _, _) = load_table_factor_ext(ctx, tx.as_deref_mut(), rel, r_pushed.as_ref(), lock_mode, proj_refs, None, None, ctes).await?; (rr, rs, rt) }
            }; let (lw, rw) = (types.len(), r_types.len());
        let mut cb = scope.bindings.clone(); cb.extend(r_scope.bindings.iter().cloned().map(|mut b| { b.index += lw; b }));
        let cs = RowScope { bindings: cb };
        rows = execute_join_op(ctx, kind, rows, r_rows, lw, rw, &types, &r_types, &scope, &r_scope, &cs, on_expr, false, false)?;
        types.extend(r_types); scope = cs; } Ok((rows, scope, types, filter_applied && single, order_sat && single)) }
#[allow(clippy::too_many_arguments)]
async fn execute_from_and_joins_ext(ctx: &ExecCtx<'_>, mut tx: Option<&mut Transaction>, sel: &Select, order_by: Option<&OrderBy>, lock_mode: Option<LockMode>, early_limit: Option<usize>, order_hint: Option<(&[OrderByExpr], Option<usize>)>, ctes: &CteMap) -> DbResult<(Vec<Row>, RowScope, Vec<DataType>, bool, bool)> {
    let (first, single) = (&sel.from[0], sel.from.len() == 1 && sel.from[0].joins.is_empty());
    let (star, refs) = collect_select_ref_exprs(sel, order_by);
    let (unique_aliases, proj_refs) = (if single { HashSet::new() } else { collect_unique_table_aliases(sel) }, Some((star, refs.as_slice())));
    let order_hint_shadow = if single && let Some((oe, lim)) = order_hint { let mut approx_bindings = Vec::new();
        if let TableFactor::Table { name, alias, .. } = &first.relation && let Ok((eff_db, tn)) = resolve_db_and_table(ctx.database, name) && let Ok(Some(s)) = ctx.catalog.get_table_arc_at(ctx.tenant.tenant_id, &eff_db, &tn, tx.as_deref(), ctx.catalog_lsn(tx.as_deref())).await {
            approx_bindings = table_scope(&s, alias.as_ref().map(|a| ident_name(&a.name)).as_deref()).bindings; }
        Some((oe, lim, collect_shadowing_aliases(&sel.projection, &RowScope { bindings: approx_bindings }))) } else { None };
    let (mut rows, mut scope, mut types, filter_applied, order_sat) = eval_table_with_joins(ctx, tx.as_deref_mut(), first, sel.selection.as_ref(), single, &unique_aliases, lock_mode, proj_refs, early_limit, order_hint_shadow, ctes).await?;
    for extra in sel.from.iter().skip(1) {
        let (r_rows, r_scope, r_types, _, _) = eval_table_with_joins(ctx, tx.as_deref_mut(), extra, sel.selection.as_ref(), false, &unique_aliases, lock_mode, proj_refs, None, None, ctes).await?;
        let (lw, rw) = (types.len(), r_types.len());
        let mut cb = scope.bindings.clone(); cb.extend(r_scope.bindings.iter().cloned().map(|mut b| { b.index += lw; b }));
        let cs = RowScope { bindings: cb };
        rows = execute_join_op(ctx, SimpleJoinKind::Inner, rows, r_rows, lw, rw, &types, &r_types, &scope, &r_scope, &cs, None, false, false)?;
        types.extend(r_types); scope = cs; } Ok((rows, scope, types, filter_applied && single, order_sat && single)) }
#[allow(clippy::too_many_arguments)]
fn split_join_equi<'a>(expr: &'a Expr, ltypes: &[DataType], rtypes: &[DataType], ls: &RowScope, rs: &RowScope, cs: &RowScope, eqs: &mut Vec<(usize, usize, Collation)>, rest: &mut Vec<&'a Expr>) {
    match expr { Expr::Nested(i) => split_join_equi(i, ltypes, rtypes, ls, rs, cs, eqs, rest),
        Expr::BinaryOp { left, op: BinaryOperator::And, right } => { split_join_equi(left, ltypes, rtypes, ls, rs, cs, eqs, rest); split_join_equi(right, ltypes, rtypes, ls, rs, cs, eqs, rest); }
        Expr::BinaryOp { left, op: BinaryOperator::Eq, right } => {
            if matches!(left.as_ref(), Expr::Identifier(id) if cs.resolve(None, &id.value).is_err()) || matches!(right.as_ref(), Expr::Identifier(id) if cs.resolve(None, &id.value).is_err()) { rest.push(expr); return; }
            let col = combine_collation_info(expr_collation_info(left, cs), expr_collation_info(right, cs)).0;
            let pair = try_resolve_col(left, ls).zip(try_resolve_col(right, rs)).or_else(|| try_resolve_col(right, ls).zip(try_resolve_col(left, rs)));
            if let Some((li, ri)) = pair && ltypes.get(li) != Some(&DataType::Json) && rtypes.get(ri) != Some(&DataType::Json) { eqs.push((li, ri, col)); } else { rest.push(expr); }
            } other => rest.push(other), } }
#[derive(PartialEq, Eq, Hash)]
enum JoinKey { One(Datum), Multi(Vec<Datum>) }
impl JoinKey {
    fn component(value: &Datum, collation: Collation) -> Datum {
        match value {
            Datum::Bool(b) => Datum::Int64(i64::from(*b)),
            value => normalize_datum_for_collation(value, collation),
        }
    }

    #[inline]
    fn build(row: &Row, eqs: &[(usize, usize, Collation)], is_left: bool) -> Option<Self> {
        if eqs.len() == 1 {
            let (li, ri, col) = eqs[0];
            let v = &row[if is_left { li } else { ri }];
            (!v.is_null()).then(|| Self::One(Self::component(v, col)))
        } else {
            let mut k = Vec::with_capacity(eqs.len());
            for &(li, ri, col) in eqs {
                let v = &row[if is_left { li } else { ri }];
                if v.is_null() { return None; }
                k.push(Self::component(v, col));
            }
            Some(Self::Multi(k))
        }
    }
    #[inline]
    fn cmp_key(&self, o: &Self) -> Ordering {
        match (self, o) {
            (Self::One(a), Self::One(b)) => a.cmp_total(b),
            (Self::Multi(a), Self::Multi(b)) => {
                for (x, y) in a.iter().zip(b.iter()) { let c = x.cmp_total(y); if c != Ordering::Equal { return c; } }
                a.len().cmp(&b.len())
            }
            _ => Ordering::Equal,
        }
    }
}
#[inline]
#[allow(clippy::too_many_arguments)]
fn try_push_join_pair(ctx: &ExecCtx<'_>, out: &mut Vec<Row>, lr: &[Datum], rr: &[Datum], lw: usize, rw: usize, rest: &[&Expr], cs: &RowScope) -> DbResult<bool> {
    let mut c = Vec::with_capacity(lw + rw); c.extend_from_slice(lr); c.extend_from_slice(rr);
    for r in rest { if !eval_predicate(r, &c, cs)? { return Ok(false); } }
    ctx.charge_mem(approx_row_bytes(&c))?; out.push(c); Ok(true)
}
#[inline]
fn push_left_null_pad(ctx: &ExecCtx<'_>, out: &mut Vec<Row>, lr: &[Datum], lw: usize, rw: usize) -> DbResult<()> {
    let mut c = Vec::with_capacity(lw + rw); c.extend_from_slice(lr); c.resize(lw + rw, Datum::Null);
    ctx.charge_mem(approx_row_bytes(&c))?; out.push(c); Ok(())
}
#[inline]
fn push_right_null_pad(ctx: &ExecCtx<'_>, out: &mut Vec<Row>, rr: &[Datum], lw: usize) -> DbResult<()> {
    let mut c = vec![Datum::Null; lw]; c.extend_from_slice(rr);
    ctx.charge_mem(approx_row_bytes(&c))?; out.push(c); Ok(())
}

#[allow(clippy::too_many_arguments)]
fn execute_merge_join(
    ctx: &ExecCtx<'_>, kind: SimpleJoinKind, lrows: Vec<Row>, rrows: Vec<Row>, lw: usize, rw: usize,
    eqs: &[(usize, usize, Collation)], rest: &[&Expr], cs: &RowScope, left_sorted: bool, right_sorted: bool,
) -> DbResult<Vec<Row>> {
    type KeyedIdx = (Vec<(JoinKey, usize)>, Vec<usize>);
    let extract = |rows: &[Row], is_left: bool| -> DbResult<KeyedIdx> {
        let (mut valid, mut nulls) = (Vec::with_capacity(rows.len()), Vec::new());
        for (i, r) in rows.iter().enumerate() {
            if i & 255 == 0 { ctx.check_timeout()?; }
            match JoinKey::build(r, eqs, is_left) { Some(k) => valid.push((k, i)), None => nulls.push(i) }
        }
        Ok((valid, nulls))
    };
    let ((mut l_valid, l_nulls), (mut r_valid, r_nulls)) = (extract(&lrows, true)?, extract(&rrows, false)?);
    ctx.charge_mem(((l_valid.len() + r_valid.len()) as u64) * 48)?;
    if !left_sorted || !l_valid.is_sorted_by(|a, b| a.0.cmp_key(&b.0) != Ordering::Greater) { l_valid.sort_by(|a, b| a.0.cmp_key(&b.0)); }
    if !right_sorted || !r_valid.is_sorted_by(|a, b| a.0.cmp_key(&b.0) != Ordering::Greater) { r_valid.sort_by(|a, b| a.0.cmp_key(&b.0)); }
    let (mut out, mut li, mut ri, mut steps) = (Vec::new(), 0usize, 0usize, 0usize);
    while li < l_valid.len() && ri < r_valid.len() {
        steps += 1; if steps & 255 == 0 { ctx.check_timeout()?; }
        match l_valid[li].0.cmp_key(&r_valid[ri].0) {
            Ordering::Less => { if kind == SimpleJoinKind::Left { push_left_null_pad(ctx, &mut out, &lrows[l_valid[li].1], lw, rw)?; } li += 1; }
            Ordering::Greater => { if kind == SimpleJoinKind::Right { push_right_null_pad(ctx, &mut out, &rrows[r_valid[ri].1], lw)?; } ri += 1; }
            Ordering::Equal => {
                let mut l_end = li + 1; while l_end < l_valid.len() && l_valid[l_end].0.cmp_key(&l_valid[li].0) == Ordering::Equal { l_end += 1; }
                let mut r_end = ri + 1; while r_end < r_valid.len() && r_valid[r_end].0.cmp_key(&r_valid[ri].0) == Ordering::Equal { r_end += 1; }
                let mut r_matched = if kind == SimpleJoinKind::Right { vec![false; r_end - ri] } else { Vec::new() };
                for l_pos in li..l_end {
                    let (lr, mut lm) = (&lrows[l_valid[l_pos].1], false);
                    for r_pos in ri..r_end {
                        if (r_pos - ri) & 255 == 0 { ctx.check_timeout()?; }
                        if try_push_join_pair(ctx, &mut out, lr, &rrows[r_valid[r_pos].1], lw, rw, rest, cs)? {
                            lm = true; if kind == SimpleJoinKind::Right { r_matched[r_pos - ri] = true; }
                        }
                    }
                    if !lm && kind == SimpleJoinKind::Left { push_left_null_pad(ctx, &mut out, lr, lw, rw)?; }
                }
                if kind == SimpleJoinKind::Right { for (off, &m) in r_matched.iter().enumerate() { if !m { push_right_null_pad(ctx, &mut out, &rrows[r_valid[ri + off].1], lw)?; } } }
                li = l_end; ri = r_end;
            }
        }
    }
    if kind == SimpleJoinKind::Left {
        for &(_, idx) in &l_valid[li..] { push_left_null_pad(ctx, &mut out, &lrows[idx], lw, rw)?; }
        for idx in l_nulls { push_left_null_pad(ctx, &mut out, &lrows[idx], lw, rw)?; }
    } else if kind == SimpleJoinKind::Right {
        for &(_, idx) in &r_valid[ri..] { push_right_null_pad(ctx, &mut out, &rrows[idx], lw)?; }
        for idx in r_nulls { push_right_null_pad(ctx, &mut out, &rrows[idx], lw)?; }
    }
    Ok(out)
}

fn rows_are_join_key_sorted(rows: &[Row], eqs: &[(usize, usize, Collation)], is_left: bool) -> bool {
    if rows.len() < 2 { return true; }
    let mut prev: Option<JoinKey> = None;
    for r in rows {
        let Some(cur) = JoinKey::build(r, eqs, is_left) else { continue; };
        if let Some(ref p) = prev && p.cmp_key(&cur) == Ordering::Greater { return false; }
        prev = Some(cur);
    }
    true
}

#[allow(clippy::too_many_arguments)]
fn execute_join_op(ctx: &ExecCtx<'_>, kind: SimpleJoinKind, lrows: Vec<Row>, rrows: Vec<Row>, lw: usize, rw: usize, ltypes: &[DataType], rtypes: &[DataType], ls: &RowScope, rs: &RowScope, cs: &RowScope, on: Option<&Expr>, left_sorted: bool, right_sorted: bool) -> DbResult<Vec<Row>> {
    if let Some(on_e) = on { let (mut eqs, mut rest) = (Vec::new(), Vec::new());
        split_join_equi(on_e, ltypes, rtypes, ls, rs, cs, &mut eqs, &mut rest);
        let has_json_eq = eqs.iter().any(|&(li, ri, _)| {
            lrows.iter().any(|r| matches!(r.get(li), Some(Datum::Jsonb(_))))
                || rrows.iter().any(|r| matches!(r.get(ri), Some(Datum::Jsonb(_))))
        });
        if !eqs.is_empty() && !has_json_eq {
            let l_sorted = left_sorted || (lrows.len() >= 16 && rows_are_join_key_sorted(&lrows, &eqs, true));
            let r_sorted = right_sorted || (rrows.len() >= 16 && rows_are_join_key_sorted(&rrows, &eqs, false));
            let max_hash_rows = (ctx.tenant.quota.max_query_memory_bytes / 128).max(64);
            let phys = choose_physical_join(true, false, false, kind == SimpleJoinKind::Inner, lrows.len() as u64, rrows.len() as u64, l_sorted, r_sorted, false, max_hash_rows);
            if let PhysicalJoinKind::MergeJoin { left_sorted: ls_flag, right_sorted: rs_flag } = phys {
                return execute_merge_join(ctx, kind, lrows, rrows, lw, rw, &eqs, &rest, cs, ls_flag, rs_flag);
            }
            if kind == SimpleJoinKind::Inner && lrows.len() < rrows.len() {
                let mut ht: HashMap<JoinKey, Vec<&Row>> = HashMap::with_capacity(lrows.len());
                for (idx, lr) in lrows.iter().enumerate() {
                    if idx & 255 == 0 { ctx.check_timeout()?; }
                    if let Some(k) = JoinKey::build(lr, &eqs, true) { ctx.charge_mem(64)?; ht.entry(k).or_default().push(lr); }
                }
                let mut out = Vec::new();
                for (idx, rr) in rrows.iter().enumerate() {
                    if idx & 255 == 0 { ctx.check_timeout()?; }
                    if let Some(k) = JoinKey::build(rr, &eqs, false) && let Some(ms) = ht.get(&k) {
                        for (mi, lr) in ms.iter().enumerate() { if mi & 255 == 0 { ctx.check_timeout()?; } let _ = try_push_join_pair(ctx, &mut out, lr, rr, lw, rw, &rest, cs)?; }
                    }
                }
                return Ok(out);
            }
            let mut ht: HashMap<JoinKey, Vec<usize>> = HashMap::with_capacity(rrows.len());
            for (ridx, rr) in rrows.iter().enumerate() {
                if ridx & 255 == 0 { ctx.check_timeout()?; }
                if let Some(k) = JoinKey::build(rr, &eqs, false) { ctx.charge_mem(64)?; ht.entry(k).or_default().push(ridx); }
            }
            let (mut rmatched, mut out) = (if kind == SimpleJoinKind::Right { vec![false; rrows.len()] } else { Vec::new() }, Vec::new());
            for (lidx, lr) in lrows.iter().enumerate() {
                if lidx & 255 == 0 { ctx.check_timeout()?; }
                let mut lm = false;
                if let Some(k) = JoinKey::build(lr, &eqs, true) && let Some(ms) = ht.get(&k) {
                    for (mi, &ridx) in ms.iter().enumerate() {
                        if mi & 255 == 0 { ctx.check_timeout()?; }
                        if try_push_join_pair(ctx, &mut out, lr, &rrows[ridx], lw, rw, &rest, cs)? {
                            lm = true; if kind == SimpleJoinKind::Right { rmatched[ridx] = true; }
                        }
                    }
                }
                if !lm && kind == SimpleJoinKind::Left { push_left_null_pad(ctx, &mut out, lr, lw, rw)?; }
            }
            if kind == SimpleJoinKind::Right { for (ridx, rr) in rrows.iter().enumerate() { if !rmatched[ridx] { push_right_null_pad(ctx, &mut out, rr, lw)?; } } }
            return Ok(out); } }
    let (mut out, mut rmatched, on_slice) = (Vec::new(), vec![false; rrows.len()], on.into_iter().collect::<Vec<_>>());
    for (lidx, lr) in lrows.iter().enumerate() {
        if lidx & 63 == 0 { ctx.check_timeout()?; }
        let mut lm = false;
        for (ri, rr) in rrows.iter().enumerate() {
            if ri & 255 == 0 { ctx.check_timeout()?; }
            if try_push_join_pair(ctx, &mut out, lr, rr, lw, rw, &on_slice, cs)? { lm = true; rmatched[ri] = true; }
        }
        if !lm && kind == SimpleJoinKind::Left { push_left_null_pad(ctx, &mut out, lr, lw, rw)?; }
    }
    if kind == SimpleJoinKind::Right { for (ri, rr) in rrows.iter().enumerate() { if !rmatched[ri] { push_right_null_pad(ctx, &mut out, rr, lw)?; } } }
    Ok(out) }
struct CoveringIndexMap { idx_to_col: Vec<Option<usize>>, pk_to_col: Vec<Option<usize>>, needs_pk: bool }
fn is_covering_lossless_col(col: &ColumnDef) -> bool { !col.generated.as_ref().is_some_and(|g| !g.stored) && match &col.data_type {
        DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt | DataType::Boolean | DataType::Date | DataType::DateTime | DataType::Timestamp => true,
        DataType::Varchar(_) | DataType::Text => !col.collation.is_case_insensitive(), _ => false, } }
fn try_build_covering_index_map(schema: &TableSchema, index: &IndexDef, needed: Option<&HashSet<u16>>, filter: Option<&Expr>) -> Option<CoveringIndexMap> {
    if !matches!(index.kind, IndexKind::BTree) { return None; }
    let all_vis = || schema.columns.iter().filter(|c| c.name != "_rowid").map(|c| c.col_id);
    let mut req_ids: HashSet<u16> = match needed { Some(ids) => ids.clone(), None => all_vis().collect() };
    if let Some(f) = filter { match collect_referenced_col_ids(schema, &[f], false) { Some(f_ids) => req_ids.extend(f_ids), None => req_ids.extend(all_vis()) } }
    let (mut covered_cols, mut idx_to_col, mut pk_to_col, mut needs_pk) = (HashSet::new(), Vec::with_capacity(index.columns.len()), Vec::new(), false);
    for cn in &index.columns { let ci = schema.column_index(cn)?; let col = &schema.columns[ci];
        if req_ids.contains(&col.col_id) && is_covering_lossless_col(col) { covered_cols.insert(ci); idx_to_col.push(Some(ci)); } else { idx_to_col.push(None); }
        }
    if !schema.has_implicit_rowid { for pkn in &schema.primary_key { let ci = schema.column_index(pkn)?; let col = &schema.columns[ci];
            if req_ids.contains(&col.col_id) && !covered_cols.contains(&ci) && is_covering_lossless_col(col) { covered_cols.insert(ci); pk_to_col.push(Some(ci)); needs_pk = true; } else { pk_to_col.push(None); }
            } } for &cid in &req_ids { if !covered_cols.contains(&schema.columns.iter().position(|c| c.col_id == cid)?) { return None; } }
    Some(CoveringIndexMap { idx_to_col, pk_to_col, needs_pk }) }
fn decode_covering_index_row(schema: &TableSchema, index: &IndexDef, pfx_len: usize, k: &[u8], v: &[u8], map: &CoveringIndexMap) -> DbResult<Row> {
    let mut row = vec![Datum::Null; schema.columns.len()];
    let mut rem = k.get(pfx_len..).ok_or_else(|| DbError::Corruption("short index key".into()))?;
    for &slot in &map.idx_to_col { let (d, next) = decode_datum_memcomparable(rem)?; rem = next; if let Some(ci) = slot { row[ci] = d; } }
    if map.needs_pk { let mut pk_rem: &[u8] = if index.is_unique { v } else { rem };
        for &slot in &map.pk_to_col { let (d, next) = decode_datum_memcomparable(pk_rem)?; pk_rem = next; if let Some(ci) = slot { row[ci] = d; } }
        } Ok(row) }
fn extract_btree_epk(index: &IndexDef, pfx_len: usize, ncols: usize, k: &Bytes, v: &Bytes) -> Option<Bytes> {
    if index.is_unique { return Some(v.clone()); } let mut rem = k.get(pfx_len..)?;
    for _ in 0..ncols { rem = decode_datum_memcomparable(rem).ok()?.1; } Some(k.slice(k.len() - rem.len()..)) }
#[allow(clippy::too_many_arguments)]
async fn decode_btree_index_row(
    ctx: &ExecCtx<'_>, mut tx: Option<&mut Transaction>, schema: &TableSchema, index: &IndexDef,
    pfx_len: usize, ncols: usize, k: &Bytes, v: &Bytes, cov_map: Option<&CoveringIndexMap>,
    mask: Option<&[bool]>, mut seen_epks: Option<&mut HashSet<Bytes>>,
) -> DbResult<Option<Row>> {
    if let Some(cmap) = cov_map { return Ok(Some(decode_covering_index_row(schema, index, pfx_len, k, v, cmap)?)); }
    let Some(epk) = extract_btree_epk(index, pfx_len, ncols, k, v) else { return Ok(None); };
    if let Some(seen) = seen_epks.as_mut() && !seen.insert(epk.clone()) { return Ok(None); }
    let Some(rv) = read_row_key(ctx, tx.as_deref_mut(), encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, schema.table_id, &epk), None).await? else { return Ok(None); };
    Ok(Some(decode_opt_mask(ctx, tx.as_deref(), schema, &epk, &rv, mask, false).await?))
}
fn extract_uniform_order_cols(schema: &TableSchema, scope: &RowScope, order_exprs: &[OrderByExpr], shadowed: &HashSet<String>) -> Option<(Vec<usize>, bool)> {
    if order_exprs.is_empty() { return None; } let asc = !matches!(order_exprs[0].options.sort, Some(OrderBySort::Desc));
    let mut cols = Vec::with_capacity(order_exprs.len()); for o in order_exprs {
        if (!matches!(o.options.sort, Some(OrderBySort::Desc))) != asc { return None; }
        if let Expr::Identifier(id) = &o.expr && shadowed.contains(&id.value.to_ascii_lowercase()) { return None; }
        let ci = try_resolve_col(&o.expr, scope)?; let col = schema.columns.get(ci)?;
        if matches!(col.data_type, DataType::Json | DataType::Enum(_)) || explicit_collation_conflicts(&o.expr, col.collation) || (col.nullable && o.options.nulls_first.unwrap_or(asc) != asc) { return None; }
        cols.push(ci); } Some((cols, !asc)) }
fn access_path_satisfies_order(schema: &TableSchema, ap: &AccessPath, order_cols: &[usize]) -> bool {
    let (key_cols, eq_len): (Vec<usize>, usize) = match ap { AccessPath::PkPointGet { .. } => return true,
        AccessPath::TableScan if !schema.has_implicit_rowid && !schema.primary_key.is_empty() => (schema.pk_col_indices(), 0),
        AccessPath::PkRangeScan { eq_prefix, .. } if !schema.has_implicit_rowid && !schema.primary_key.is_empty() => (schema.pk_col_indices(), eq_prefix.len()),
        AccessPath::IndexScan { index, eq_prefix, .. } if matches!(index.kind, IndexKind::BTree) => {
            let mut kc: Vec<usize> = index.columns.iter().filter_map(|c| schema.column_index(c)).collect();
            if kc.len() != index.columns.len() { return false; }
            if !index.is_unique && !schema.has_implicit_rowid { for pk_i in schema.pk_col_indices() { if !kc.contains(&pk_i) { kc.push(pk_i); } } }
            (kc, eq_prefix.len()) } _ => return false, }; let pinned_end = eq_len.min(key_cols.len());
    let (pinned, mut cursor) = (&key_cols[..pinned_end], pinned_end); for &oc in order_cols { if pinned.contains(&oc) { continue; }
        if key_cols.get(cursor) == Some(&oc) { cursor += 1; } else { return false; } } true }
fn choose_ordered_access_path_with_base(schema: &TableSchema, scope: &RowScope, base_ap: AccessPath, order_exprs: Option<&[OrderByExpr]>, shadowed: &HashSet<String>, has_limit: bool) -> (AccessPath, bool, bool) {
    let Some(oe) = order_exprs else { return (base_ap, false, false); };
    let Some((order_cols, reverse)) = extract_uniform_order_cols(schema, scope, oe, shadowed) else { return (base_ap, false, false); };
    if access_path_satisfies_order(schema, &base_ap, &order_cols) { return (base_ap, reverse, true); }
    if has_limit && matches!(base_ap, AccessPath::TableScan) {
        for idx in schema.indexes.iter().filter(|i| i.state == IndexState::Ready && matches!(i.kind, IndexKind::BTree)) {
            if !unique_btree_null_complete(schema, idx, 0) { continue; }
            let cand_ap = AccessPath::IndexScan { index: idx.clone(), eq_prefix: Vec::new(), low: RangeBound::Unbounded, high: RangeBound::Unbounded };
            if access_path_satisfies_order(schema, &cand_ap, &order_cols) { return (cand_ap, reverse, true); } } } (base_ap, false, false) }
#[allow(clippy::too_many_arguments)]
async fn load_table_factor_ext(ctx: &ExecCtx<'_>, mut tx: Option<&mut Transaction>, factor: &TableFactor, filter: Option<&Expr>, lock_mode: Option<LockMode>, pruning: Option<(bool, &[&Expr])>, early_limit: Option<usize>, order_hint: Option<OrderPushHint<'_>>, ctes: &CteMap) -> DbResult<(Vec<Row>, RowScope, Vec<DataType>, bool, bool)> {
    match factor { TableFactor::Table { name, alias, .. } => {
            let alias_name = alias.as_ref().map(|a| ident_name(&a.name));
            if let Some(info_tbl) = is_info_schema_name(ctx, name) {
                let (rows, scope, types) = load_information_schema_table(ctx, tx.as_deref(), &info_tbl, alias_name.as_deref()).await?;
                return Ok((rows, scope, types, false, false));
            }
            let (eff_db, tn) = resolve_db_and_table(ctx.database, name)?;
            if name.0.len() == 1 && let Some(entry) = ctes.get(&tn.to_ascii_lowercase()) {
            let (cols, col_collations, cte_rows) = entry.as_ref();
            let pairs: Vec<_> = cols.iter().zip(col_collations).map(|(c, &col)| (c.name.clone(), col)).collect();
            return Ok((cte_rows.clone(), RowScope::from_names_with_collations(Some(alias_name.unwrap_or(tn)), &pairs), vec![DataType::Text; pairs.len()], false, false));
            }
            let table_opt = if lock_mode.is_some() {
                let t = tx.as_deref_mut().ok_or(DbError::ReadOnly)?;
                if t.read_only { return Err(DbError::ReadOnly); }
                ctx.catalog.get_table_for_dml(ctx.tenant.tenant_id, &eff_db, &tn, t, ctx.lock_mgr).await?
            } else {
                ctx.catalog.get_table_arc_at(ctx.tenant.tenant_id, &eff_db, &tn, tx.as_deref(), ctx.catalog_lsn(tx.as_deref())).await?
            };
            if let Some(s) = table_opt {
            ctx.tenant.check_privilege(&eff_db, Some(&s.name), Privilege::Select)?;
            let (eff_rel, scope, types) = (alias_name.as_deref().unwrap_or(&s.name), table_scope(&s, alias_name.as_deref()), s.columns.iter().map(|c| c.data_type.clone()).collect());
            let (needed, filter_applied) = (pruning.and_then(|(st, ex)| collect_referenced_col_ids(&s, ex, st)), filter.is_some_and(|f| !expr_has_subquery(f)));
            let cbo_ap = cbo_access_path_for_table(ctx, &s, Some(eff_rel), filter, needed.as_ref()).await.path;
            let (ap, rev, order_sat, eff_limit) = if let Some((oe, lim_cap, ref shadow)) = order_hint && (filter.is_none() || filter_applied) {
            let (ca, r, sat) = choose_ordered_access_path_with_base(&s, &scope, cbo_ap, Some(oe), shadow, lim_cap.is_some());
            (ca, r, sat, if sat { lim_cap } else { early_limit })
            } else { (cbo_ap, false, false, early_limit) };
            let rows = scan_rows_by_access_path_ordered(ctx, tx, &s, &ap, lock_mode, needed.as_ref(), &scope, filter, eff_limit, rev).await?;
            return Ok((rows, scope, types, filter_applied, order_sat)); }
            if let Some(view) = ctx.catalog.get_view_at(ctx.tenant.tenant_id, &eff_db, &tn, tx.as_deref(), ctx.catalog_lsn(tx.as_deref())).await? {
            ctx.tenant.check_privilege(&eff_db, Some(&view.name), Privilege::Select)?;
            if ctx.view_depth >= MAX_VIEW_DEPTH { return Err(DbError::SemanticError(format!("view recursion depth limit ({MAX_VIEW_DEPTH}) exceeded on '{tn}'"))); }
            let Some(Statement::Query(vq)) = parse_mysql_sql(&view.query_sql)?.statements.into_iter().next() else { return Err(DbError::Corruption(format!("view '{tn}' has invalid SQL"))); };
            let mut child_ctx = *ctx; child_ctx.view_depth += 1; child_ctx.database = &eff_db;
            let empty_view_ctes = CteMap::new();
            let qout = execute_query_ro_with_ctes(&child_ctx, tx.as_deref(), *vq, &empty_view_ctes).await?;
            let mut names: Vec<String> = qout.out.columns.iter().map(|c| c.name.clone()).collect();
            for (n, ac) in names.iter_mut().zip(&view.columns) { *n = ac.clone(); }
            let pairs: Vec<_> = names.into_iter().enumerate().map(|(i, n)| (n, qout.collations.get(i).copied().unwrap_or(Collation::Utf8mb4Bin))).collect();
            return Ok((qout.out.rows, RowScope::from_names_with_collations(Some(alias_name.unwrap_or(tn)), &pairs), vec![DataType::Text; pairs.len()], false, false));
            } Err(DbError::TableNotFound(tn)) } TableFactor::Derived { subquery, alias, .. } => {
            let qout = execute_query_ro_with_ctes(ctx, tx.as_deref(), *subquery.clone(), ctes).await?;
            let col_aliases: Vec<String> = alias.as_ref().map(|a| a.columns.iter().map(|c| ident_name(&c.name)).collect()).unwrap_or_default();
            if !col_aliases.is_empty() && col_aliases.len() != qout.out.columns.len() {
                return Err(DbError::SemanticError(format!("derived table alias column count ({}) != column count ({})", col_aliases.len(), qout.out.columns.len())));
            }
            let pairs: Vec<_> = qout.out.columns.iter().enumerate().map(|(i, c)| {
                let cname = col_aliases.get(i).cloned().unwrap_or_else(|| c.name.clone());
                (cname, qout.collations.get(i).copied().unwrap_or(Collation::Utf8mb4Bin))
            }).collect();
            Ok((qout.out.rows, RowScope::from_names_with_collations(alias.as_ref().map(|a| ident_name(&a.name)), &pairs), vec![DataType::Text; pairs.len()], false, false))
            } other => Err(DbError::Unsupported(format!("FROM clause: {other}"))), } }
#[inline] fn resolve_scan_ts(ctx: &ExecCtx<'_>, tx: Option<&Transaction>, locking_or_dml: bool) -> Lsn {
    match tx { Some(t) => if locking_or_dml { t.dml_scan_ts(ctx.engine) } else { t.effective_read_ts(ctx.engine) }, None => ctx.snapshot_lsn }
    }
#[allow(clippy::too_many_arguments)]
async fn lock_and_verify_kv(ctx: &ExecCtx<'_>, t: &mut Transaction, schema: &TableSchema, rk: &Bytes, epk: &[u8], cand_v: &Bytes, lm: LockMode, mask: Option<&[bool]>, pre_scan_ts: Lsn, eval_we: Option<&Expr>, scope: &RowScope) -> DbResult<Option<Row>> {
    if let Some(we) = eval_we && !eval_predicate(we, &decode_opt_mask(ctx, Some(&*t), schema, epk, cand_v, mask, BlobReadMode::At(pre_scan_ts)).await?, scope)? { return Ok(None); }
    let (lv_opt, newly_locked) = t.lock_and_get_latest_provisional(ctx.engine, ctx.scoped, ctx.lock_mgr, rk.clone(), lm).await?;
    let Some(lv) = lv_opt else { if newly_locked { t.unlock_provisional(ctx.lock_mgr, rk); } return Ok(None); };
    let r = decode_opt_mask(ctx, Some(&*t), schema, epk, &lv, mask, true).await?;
    if let Some(we) = eval_we && !eval_predicate(we, &r, scope)? { if newly_locked { t.unlock_provisional(ctx.lock_mgr, rk); } return Ok(None); }
    Ok(Some(r)) }
// Continue the same [start, end) snapshot without skipping keys that
// extend the last key or re-charging rows rejected by a residual predicate.
fn advance_ordered_page(start: &mut Bytes, end: &mut Bytes, last: &Bytes, reverse: bool, page: &mut usize) {
    if reverse {
        *end = last.clone();
    } else {
        let mut next = BytesMut::with_capacity(last.len() + 1);
        next.extend_from_slice(last);
        next.extend_from_slice(&[0]);
        *start = next.freeze();
    }
    *page = page.saturating_mul(4).clamp(16, 1024);
}
#[allow(clippy::too_many_arguments)]
async fn scan_rows_by_access_path_ordered(ctx: &ExecCtx<'_>, mut tx: Option<&mut Transaction>, schema: &TableSchema, ap: &AccessPath, lock_mode: Option<LockMode>, needed: Option<&HashSet<u16>>, scope: &RowScope, filter: Option<&Expr>, early_limit: Option<usize>, reverse: bool) -> DbResult<Vec<Row>> {
    if early_limit == Some(0) { return Ok(Vec::new()); }
    if lock_mode.is_some() && tx.as_deref().is_none_or(|t| t.read_only) { return Err(DbError::ReadOnly); }
    let (cur_read, max_scan) = (lock_mode.is_some(), ctx.tenant.quota.max_scan_rows as usize);
    let scan_ts = resolve_scan_ts(ctx, tx.as_deref(), cur_read);
    let eval_we = filter.filter(|f| !expr_has_subquery(f)); let fast_pred = eval_we.and_then(|we| CompiledPred::try_compile(we, scope));
    let mask: Option<Vec<bool>> = needed.map(|ids| schema.columns.iter().map(|c| ids.contains(&c.col_id)).collect());
    let eval_filter = |r: &Row| match (&fast_pred, eval_we) { (Some(fp), _) => fp.eval(r), (None, Some(we)) => eval_predicate(we, r, scope), (None, None) => Ok(true) };
    let push_if = |rows: &mut Vec<Row>, r: Row| -> DbResult<bool> {
        if rows.len() & 63 == 0 { ctx.check_timeout()?; }
        if !eval_filter(&r)? { return Ok(false); }
        ctx.charge_mem(approx_row_bytes(&r))?;
        rows.push(r);
        Ok(early_limit.is_some_and(|l| rows.len() >= l))
    };
    match ap { AccessPath::PkMultiPointGet { pk_vals_list } if !cur_read => {
            let (mut rows, mut scanned) = (Vec::with_capacity(early_limit.unwrap_or(pk_vals_list.len()).min(pk_vals_list.len())), 0usize);
            for pk_vals in pk_vals_list { scanned += 1;
            if scanned > max_scan { return Err(DbError::QueryLimitExceeded(format!("scan exceeded max_scan_rows ({max_scan})"))); }
            let epk = encode_pk_suffix(pk_vals);
            if let Some(rv) = read_row_key(ctx, tx.as_deref_mut(), encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, schema.table_id, &epk), None).await?
            && push_if(&mut rows, decode_opt_mask(ctx, tx.as_deref(), schema, &epk, &rv, mask.as_deref(), false).await?)? { break; } }
            Ok(rows) } AccessPath::IndexMultiPointScan { index, prefix_list } if !cur_read => {
            let (pfx, ncols, cov_map) = (encode_index_prefix(ctx.tenant.tenant_id, schema.table_id, index.index_id), index.columns.len(), try_build_covering_index_map(schema, index, needed, eval_we));
            let (mut rows, mut scanned) = (Vec::new(), 0usize); for eq_prefix in prefix_list {
            let (s, e) = build_prefixed_range_bounds(&pfx, eq_prefix, &RangeBound::Unbounded, &RangeBound::Unbounded);
            for (k, v) in scan_range_at_ordered(ctx, tx.as_deref(), &s, &e, scan_ts, Some(max_scan.saturating_sub(scanned).saturating_add(1)), false).await? {
            scanned += 1;
            if scanned > max_scan { return Err(DbError::QueryLimitExceeded(format!("scan exceeded max_scan_rows ({max_scan})"))); }
            let Some(r) = decode_btree_index_row(ctx, tx.as_deref_mut(), schema, index, pfx.len(), ncols, &k, &v, cov_map.as_ref(), mask.as_deref(), None).await? else { continue; };
            if push_if(&mut rows, r)? { return Ok(rows); } } } Ok(rows) } AccessPath::PkPointGet { pk_vals } => {
            let epk = encode_pk_suffix(pk_vals); let rk = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, schema.table_id, &epk);
            let mut rows = Vec::new(); if let (Some(lm), Some(t)) = (lock_mode, tx.as_deref_mut()) {
            if let Some(cand_v) = t.get_at(ctx.scoped, &rk, scan_ts).await? && let Some(r) = lock_and_verify_kv(ctx, t, schema, &rk, &epk, &cand_v, lm, mask.as_deref(), scan_ts, eval_we, scope).await? { rows.push(r); }
            } else if let Some(rv) = read_row_key(ctx, tx.as_deref_mut(), rk, None).await? {
            let _ = push_if(&mut rows, decode_opt_mask(ctx, tx.as_deref(), schema, &epk, &rv, mask.as_deref(), false).await?)?; } Ok(rows) }
        AccessPath::TableScan | AccessPath::PkRangeScan { .. } => {
            let pfx = encode_table_row_prefix(ctx.tenant.tenant_id, schema.table_id);
            let (s, e) = match ap { AccessPath::PkRangeScan { eq_prefix, low, high } => build_prefixed_range_bounds(&pfx, eq_prefix, low, high), _ => (pfx.clone(), prefix_end(&pfx).unwrap()) };
            let has_vgen = schema.columns.iter().any(|c| c.generated.as_ref().is_some_and(|g| !g.stored));
            if !cur_read && !reverse && !has_vgen && tx.as_deref().is_none_or(|t| t.write_buffer.is_empty()) {
            let (col_len, row_cap) = (schema.columns.len(), schema.columns.len() + 1);
            let (mut fast_rows, mut scanned, mut hit_blob) = (Vec::with_capacity(early_limit.unwrap_or(64).min(1024)), 0usize, false);
            let (mut s_row, mut s_blobs) = (Vec::with_capacity(row_cap), Vec::<(usize, BlobRef)>::new());
            if let Some(res) = ctx.scoped.try_visit_memtable_puts(&s, &e, scan_ts, &mut |_uk, v| { scanned += 1;
            if scanned & 63 == 0 { ctx.check_timeout()?; }
            if scanned > max_scan { return Err(DbError::QueryLimitExceeded(format!("scan exceeded max_scan_rows ({max_scan})"))); }
            decode_row_into(v, col_len, mask.as_deref(), &mut s_row, &mut s_blobs)?;
            if !s_blobs.is_empty() && s_blobs.iter().any(|&(idx, _)| mask.as_deref().is_none_or(|m| m.get(idx).copied().unwrap_or(false))) { hit_blob = true; return Ok(false); }
            if eval_filter(&s_row)? { let out_r = std::mem::replace(&mut s_row, Vec::with_capacity(row_cap)); ctx.charge_mem(approx_row_bytes(&out_r))?; fast_rows.push(out_r);
            if early_limit.is_some_and(|l| fast_rows.len() >= l) { return Ok(false); } } Ok(true) }) { res?;
            if !hit_blob { return Ok(fast_rows); } } }
            if !cur_read && let Some(want) = early_limit {
                let (mut s, mut e) = (s, e);
                let mut page = want.min(256);
                let (mut rows, mut scanned) = (Vec::with_capacity(page), 0usize);
                loop {
                    let cap = page.min(max_scan.saturating_sub(scanned).saturating_add(1));
                    let kvs = scan_range_at_ordered(ctx, tx.as_deref(), &s, &e, scan_ts, Some(cap), reverse).await?;
                    for (k, v) in &kvs {
                        scanned += 1;
                        if scanned > max_scan { return Err(DbError::QueryLimitExceeded(format!("scan exceeded max_scan_rows ({max_scan})"))); }
                        if scanned & 63 == 0 { ctx.check_timeout()?; }
                        let row = decode_opt_mask(ctx, tx.as_deref(), schema, &k[pfx.len()..], v, mask.as_deref(), BlobReadMode::At(scan_ts)).await?;
                        if push_if(&mut rows, row)? { return Ok(rows); }
                    }
                    if kvs.len() < cap { return Ok(rows); }
                    advance_ordered_page(&mut s, &mut e, &kvs.last().unwrap().0, reverse, &mut page);
                }
            }
            let kvs = scan_range_at_ordered(ctx, tx.as_deref(), &s, &e, scan_ts, Some(max_scan.saturating_add(1)), reverse).await?;
            let (mut rows, mut scanned) = (Vec::with_capacity(early_limit.unwrap_or(kvs.len()).min(kvs.len())), 0usize);
            if !cur_read && !has_vgen { let (col_len, row_cap) = (schema.columns.len(), schema.columns.len() + 1);
            let (mut s_row, mut s_blobs) = (Vec::with_capacity(row_cap), Vec::<(usize, BlobRef)>::new()); for (k, v) in kvs { scanned += 1;
            if scanned & 63 == 0 { ctx.check_timeout()?; }
            if scanned > max_scan { return Err(DbError::QueryLimitExceeded(format!("scan exceeded max_scan_rows ({max_scan})"))); }
            decode_row_into(&v, col_len, mask.as_deref(), &mut s_row, &mut s_blobs)?; if !s_blobs.is_empty() { let epk = &k[pfx.len()..];
            for &(idx, ref br) in &s_blobs { if mask.as_deref().is_none_or(|m| m.get(idx).copied().unwrap_or(false)) {
            let bkey = encode_blob_key(ctx.tenant.tenant_id, schema.table_id, epk, br.col_id);
            let bb = match tx.as_deref() { Some(t) => { t.observe_read_ts(scan_ts); t.get_at(ctx.scoped, &bkey, scan_ts).await? } None => ctx.scoped.get(&bkey, scan_ts).await? };
            s_row[idx] = bb.map_or(Datum::Null, |b| Datum::Jsonb(Jsonb::from_trusted_bytes(b))); } } }
            if eval_filter(&s_row)? { let out_r = std::mem::replace(&mut s_row, Vec::with_capacity(row_cap)); ctx.charge_mem(approx_row_bytes(&out_r))?; rows.push(out_r);
            if early_limit.is_some_and(|l| rows.len() >= l) { break; } } } return Ok(rows); } for (k, v) in kvs { scanned += 1;
            if scanned & 63 == 0 { ctx.check_timeout()?; }
            if scanned > max_scan { return Err(DbError::QueryLimitExceeded(format!("scan exceeded max_scan_rows ({max_scan})"))); }
            let epk = &k[pfx.len()..]; if let (Some(lm), Some(t)) = (lock_mode, tx.as_deref_mut()) {
            if let Some(r) = lock_and_verify_kv(ctx, t, schema, &k, epk, &v, lm, mask.as_deref(), scan_ts, eval_we, scope).await? {
            ctx.charge_mem(approx_row_bytes(&r))?;
            rows.push(r); if early_limit.is_some_and(|l| rows.len() >= l) { break; } }
            } else if push_if(&mut rows, decode_opt_mask(ctx, tx.as_deref(), schema, epk, &v, mask.as_deref(), BlobReadMode::At(scan_ts)).await?)? { break; } }
            Ok(rows) } AccessPath::IndexScan { index, eq_prefix, low, high } if !cur_read => {
            let pfx = encode_index_prefix(ctx.tenant.tenant_id, schema.table_id, index.index_id);
            let (mut s, mut e) = build_prefixed_range_bounds(&pfx, eq_prefix, low, high);
            let ncols = match &index.kind { IndexKind::BTree => index.columns.len(), _ => 1 };
            let cov_map = try_build_covering_index_map(schema, index, needed, eval_we);
            let mut page = early_limit.map_or(max_scan.saturating_add(1), |n| n.min(256));
            let mut rows = Vec::with_capacity(page.min(256));
            let mut scanned = 0;
            loop {
                let cap = page.min(max_scan.saturating_sub(scanned).saturating_add(1));
                let kvs = scan_range_at_ordered(ctx, tx.as_deref(), &s, &e, scan_ts, Some(cap), reverse).await?;
                for (k, v) in &kvs {
                    scanned += 1;
                    if scanned > max_scan { return Err(DbError::QueryLimitExceeded(format!("scan exceeded max_scan_rows ({max_scan})"))); }
                    if scanned & 63 == 0 { ctx.check_timeout()?; }
                    let Some(r) = decode_btree_index_row(ctx, tx.as_deref_mut(), schema, index, pfx.len(), ncols, k, v, cov_map.as_ref(), mask.as_deref(), None).await? else { continue; };
                    if push_if(&mut rows, r)? { return Ok(rows); }
                }
                if kvs.len() < cap { return Ok(rows); }
                advance_ordered_page(&mut s, &mut e, &kvs.last().unwrap().0, reverse, &mut page);
            }
        }
        _ => {
            let pks = scan_candidate_pks_at(ctx, tx.as_deref(), schema, ap, scan_ts).await?;
            let mut rows = Vec::with_capacity(early_limit.unwrap_or(pks.len()).min(pks.len())); for (i, epk) in pks.into_iter().enumerate() {
            if i & 63 == 0 { ctx.check_timeout()?; }
            let rk = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, schema.table_id, &epk);
            if let (Some(lm), Some(t)) = (lock_mode, tx.as_deref_mut()) {
            if let Some(cand_v) = t.get_at(ctx.scoped, &rk, scan_ts).await? && let Some(r) = lock_and_verify_kv(ctx, t, schema, &rk, &epk, &cand_v, lm, mask.as_deref(), scan_ts, eval_we, scope).await? {
            ctx.charge_mem(approx_row_bytes(&r))?;
            rows.push(r); if early_limit.is_some_and(|l| rows.len() >= l) { break; } }
            } else if let Some(rv) = read_row_key(ctx, tx.as_deref_mut(), rk, None).await? && push_if(&mut rows, decode_opt_mask(ctx, tx.as_deref(), schema, &epk, &rv, mask.as_deref(), false).await?)? { break; }
            } Ok(rows) } } }
async fn decode_opt_mask(ctx: &ExecCtx<'_>, tx: Option<&Transaction>, schema: &TableSchema, epk: &[u8], rv: &Bytes, mask: Option<&[bool]>, mode: impl Into<BlobReadMode>) -> DbResult<Row> {
    let mode = mode.into();
    match mask { Some(m) => decode_row_with_mask(ctx, tx, schema, epk, rv, m, mode).await, None => decode_row_with_pruning(ctx, tx, schema, epk, rv, None, mode).await }
    }
async fn read_row_key(ctx: &ExecCtx<'_>, tx: Option<&mut Transaction>, key: Bytes, lm: Option<LockMode>) -> DbResult<Option<Bytes>> {
    match (lm, tx) { (Some(m), Some(t)) => t.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, key, m).await, (None, Some(t)) => t.get_snapshot(ctx.engine, ctx.scoped, &key).await, (None, None) => ctx.scoped.get(&key, ctx.snapshot_lsn).await, (Some(_), None) => Err(DbError::ReadOnly) }
    }
async fn scan_range_at_ordered(ctx: &ExecCtx<'_>, tx: Option<&Transaction>, s: &Bytes, e: &Bytes, ts: Lsn, limit: Option<usize>, reverse: bool) -> DbResult<Vec<(Bytes, Bytes)>> {
    match tx { Some(t) => t.scan_at_ordered(ctx.scoped, s, e, ts, limit, reverse).await, None => ctx.scoped.scan_ordered(s, e, ts, limit, reverse).await }
    }
async fn scan_range_at_limit(ctx: &ExecCtx<'_>, tx: Option<&Transaction>, s: &Bytes, e: &Bytes, ts: Lsn, limit: Option<usize>) -> DbResult<Vec<(Bytes, Bytes)>> { scan_range_at_ordered(ctx, tx, s, e, ts, limit, false).await }
async fn scan_range_limit(ctx: &ExecCtx<'_>, tx: Option<&Transaction>, s: &Bytes, e: &Bytes, limit: Option<usize>) -> DbResult<Vec<(Bytes, Bytes)>> { scan_range_at_limit(ctx, tx, s, e, resolve_scan_ts(ctx, tx, false), limit).await }
async fn scan_candidate_pks_at(ctx: &ExecCtx<'_>, tx: Option<&Transaction>, schema: &TableSchema, ap: &AccessPath, scan_ts: Lsn) -> DbResult<Vec<Bytes>> {
    let (tid, max_scan) = (ctx.tenant.tenant_id, ctx.tenant.quota.max_scan_rows as usize);
    let check_max = |n: usize| if n > max_scan { Err(DbError::QueryLimitExceeded(format!("scan exceeded max_scan_rows ({max_scan})"))) } else { Ok(()) };
    match ap { AccessPath::PkPointGet { pk_vals } => Ok(vec![encode_pk_suffix(pk_vals)]),
        AccessPath::PkMultiPointGet { pk_vals_list } => { check_max(pk_vals_list.len())?; Ok(pk_vals_list.iter().map(|v| encode_pk_suffix(v)).collect()) }
        AccessPath::IndexMultiPointScan { index, prefix_list } => {
            let (pfx, ncols, mut pks, mut total) = (encode_index_prefix(tid, schema.table_id, index.index_id), index.columns.len(), Vec::new(), 0usize);
            for eq_prefix in prefix_list {
            let (s, e) = build_prefixed_range_bounds(&pfx, eq_prefix, &RangeBound::Unbounded, &RangeBound::Unbounded);
            let kvs = scan_range_at_limit(ctx, tx, &s, &e, scan_ts, Some(max_scan.saturating_sub(total).saturating_add(1))).await?; total += kvs.len(); check_max(total)?;
            for (k, v) in kvs { if let Some(epk) = extract_btree_epk(index, pfx.len(), ncols, &k, &v) { pks.push(epk); } } } Ok(pks) }
        AccessPath::PkRangeScan { eq_prefix, low, high } => { let pfx = encode_table_row_prefix(tid, schema.table_id);
            let (s, e) = build_prefixed_range_bounds(&pfx, eq_prefix, low, high); let kvs = scan_range_at_limit(ctx, tx, &s, &e, scan_ts, Some(max_scan.saturating_add(1))).await?;
            check_max(kvs.len())?; Ok(kvs.into_iter().map(|(k, _)| k.slice(pfx.len()..)).collect()) } AccessPath::TableScan => {
            let pfx = encode_table_row_prefix(tid, schema.table_id);
            let kvs = scan_range_at_limit(ctx, tx, &pfx, &prefix_end(&pfx).unwrap(), scan_ts, Some(max_scan.saturating_add(1))).await?; check_max(kvs.len())?;
            Ok(kvs.into_iter().map(|(k, _)| k.slice(pfx.len()..)).collect()) } AccessPath::IndexScan { index, eq_prefix, low, high } => {
            let pfx = encode_index_prefix(tid, schema.table_id, index.index_id);
            let ((s, e), ncols) = (build_prefixed_range_bounds(&pfx, eq_prefix, low, high), match &index.kind { IndexKind::BTree => index.columns.len(), _ => 1 });
            let kvs = scan_range_at_limit(ctx, tx, &s, &e, scan_ts, Some(max_scan.saturating_add(1))).await?; check_max(kvs.len())?;
            Ok(kvs.into_iter().filter_map(|(k, v)| extract_btree_epk(index, pfx.len(), ncols, &k, &v)).collect()) }
        AccessPath::MultiValuedIndexScan { index, low, high } => {
            let (s, e) = build_range_bounds(&encode_inverted_path_prefix(tid, schema.table_id, index.index_id, 0), low, high, |b, v| encode_canonical_json_val(v, b));
            let kvs = scan_range_at_limit(ctx, tx, &s, &e, scan_ts, Some(max_scan.saturating_add(1))).await?; check_max(kvs.len())?;
            Ok(kvs.into_iter().filter_map(|(k, _)| extract_pk_from_inverted_key(&k).ok().map(|pk| k.slice_ref(pk))).collect::<BTreeSet<_>>().into_iter().collect())
            } AccessPath::InvertedIndexScan { index, preds } => { let mut ordered: Vec<&InvertedPred> = preds.iter().collect();
            ordered.sort_by_key(|p| usize::from(!matches!(p, InvertedPred::Eq { .. })));
            // `jpath/` entries are immutable & append-only; use `ctx.catalog_as_of()` so StrictSnapshot sees its own newly-allocated JSON paths!
            let (mut cur, cat_as_of) = (None::<Vec<Bytes>>, ctx.catalog_as_of());
            for pred in ordered {
            let (path, also_wc) = match pred {
                InvertedPred::Eq { norm_path, also_array_wildcard, .. } | InvertedPred::Range { norm_path, also_array_wildcard, .. } => (norm_path, *also_array_wildcard),
            };
            let mut pids = Vec::with_capacity(2);
            if let Some(pid) = ctx.catalog.lookup_path_id_at(tid, schema.table_id, index.index_id, path, tx, cat_as_of).await? { pids.push(pid); }
            if also_wc {
                let arr_path = format!("{path}[*]");
                if let Some(apid) = ctx.catalog.lookup_path_id_at(tid, schema.table_id, index.index_id, &arr_path, tx, cat_as_of).await? { pids.push(apid); }
            }
            if pids.is_empty() { return Ok(Vec::new()); }
            let multi_pid = pids.len() > 1;
            let mut is_eq = true;
            let mut pred_pks: Vec<Bytes> = Vec::new();
            for pid in pids {
                let (s, e, eq_flag) = match pred {
                    InvertedPred::Eq { val, .. } => { let p = encode_inverted_val_prefix(tid, schema.table_id, index.index_id, pid, val); (p.clone(), prefix_end(&p).unwrap(), true) }
                    InvertedPred::Range { low, high, .. } => { let (a, b) = build_range_bounds(&encode_inverted_path_prefix(tid, schema.table_id, index.index_id, pid), low, high, |b, v| encode_canonical_json_val(v, b)); (a, b, false) }
                };
                is_eq &= eq_flag;
                let kvs = scan_range_at_limit(ctx, tx, &s, &e, scan_ts, Some(max_scan.saturating_sub(pred_pks.len()).saturating_add(1))).await?;
                check_max(pred_pks.len() + kvs.len())?;
                pred_pks.extend(kvs.into_iter().filter_map(|(k, _)| extract_pk_from_inverted_key(&k).ok().map(|pk| k.slice_ref(pk))));
            }
            if let Some(prev) = cur.as_mut() {
                let set: HashSet<Bytes> = pred_pks.into_iter().collect();
                prev.retain(|pk| set.contains(pk)); if prev.is_empty() { return Ok(Vec::new()); }
            } else {
                if !is_eq || multi_pid { pred_pks.sort(); pred_pks.dedup(); }
                if pred_pks.is_empty() { return Ok(Vec::new()); }
                cur = Some(pred_pks);
            } } Ok(cur.unwrap_or_default()) } } }
fn build_prefixed_range_bounds(base_pfx: &[u8], eq_prefix: &[Datum], low: &RangeBound<Datum>, high: &RangeBound<Datum>) -> (Bytes, Bytes) {
    if eq_prefix.is_empty() { return build_range_bounds(base_pfx, low, high, |b, d| encode_datum_memcomparable(d, b)); }
    let mut pfx = BytesMut::with_capacity(base_pfx.len() + eq_prefix.len() * 12); pfx.extend_from_slice(base_pfx);
    for v in eq_prefix { encode_datum_memcomparable(v, &mut pfx); }
    build_range_bounds(&pfx, low, high, |b, d| encode_datum_memcomparable(d, b)) }
fn build_range_bounds<T>(pfx: &[u8], low: &RangeBound<T>, high: &RangeBound<T>, enc: impl Fn(&mut BytesMut, &T)) -> (Bytes, Bytes) {
    let start = match low { RangeBound::Unbounded => Bytes::copy_from_slice(pfx), RangeBound::Included(v) => { let mut b = BytesMut::from(pfx); enc(&mut b, v); b.freeze() } RangeBound::Excluded(v) => { let mut b = BytesMut::from(pfx); enc(&mut b, v); prefix_end(&b).unwrap_or_else(|| prefix_end(pfx).unwrap()) } };
    let end = match high { RangeBound::Unbounded => prefix_end(pfx).unwrap(), RangeBound::Included(v) => { let mut b = BytesMut::from(pfx); enc(&mut b, v); prefix_end(&b).unwrap_or_else(|| prefix_end(pfx).unwrap()) } RangeBound::Excluded(v) => { let mut b = BytesMut::from(pfx); enc(&mut b, v); b.freeze() } };
    (start, end) }
#[allow(clippy::too_many_arguments)]
async fn execute_projection_owned(ctx: &ExecCtx<'_>, tx: Option<&Transaction>, items: &[SelectItem], mut rows: Vec<Row>, scope: &RowScope, col_types: &[DataType], ctes: &CteMap, outer_aliases: &HashSet<String>) -> DbResult<(Vec<ColumnMeta>, Vec<Row>, RowScope, Vec<Coercibility>)> {
    if items.len() <= 8 && !rows.is_empty() {
        let (mut direct, mut cols, mut ob, mut coercs, mut ok) = (Vec::with_capacity(items.len()), Vec::with_capacity(items.len()), Vec::with_capacity(items.len()), Vec::with_capacity(items.len()), true);
        let infer_type = |ci: usize| col_types.get(ci).map_or_else(|| "ANY".into(), ToString::to_string); for item in items {
            let (e, n) = match item { SelectItem::UnnamedExpr(e) => (e, infer_expr_name(e)),
            SelectItem::ExprWithAlias { expr, alias } => (expr, ident_name(alias)), _ => { ok = false; break; } };
            if let Some(ci) = try_resolve_col(e, scope) {
            let (col, coerc) = expr_collation_info(e, scope);
            ob.push(ColumnBinding { table_alias: None, col_name: n.clone(), index: cols.len(), collation: col });
            coercs.push(coerc);
            cols.push(ColumnMeta { name: n, data_type: infer_type(ci) }); direct.push(ci); } else { ok = false; break; } }
        if ok && !direct.is_empty() && rows.iter().all(|r| direct.len() <= r.len()) { let k = direct.len();
            if direct.iter().enumerate().all(|(i, &ci)| i == ci) { for r in &mut rows { r.truncate(k); } } else { for r in &mut rows {
            let mut tmp: [Datum; 8] = std::array::from_fn(|i| if i < k { r.get(direct[i]).cloned().unwrap_or(Datum::Null) } else { Datum::Null });
            for (slot, val) in r.iter_mut().take(k).zip(tmp.iter_mut()) { *slot = std::mem::replace(val, Datum::Null); } r.truncate(k); } }
            return Ok((cols, rows, RowScope { bindings: ob }, coercs)); } }
    execute_projection_unified(ctx, tx, items, &rows, scope, col_types, ctes, outer_aliases).await }
#[allow(clippy::too_many_arguments)]
async fn execute_projection_unified(ctx: &ExecCtx<'_>, tx: Option<&Transaction>, items: &[SelectItem], rows: &[Row], scope: &RowScope, col_types: &[DataType], ctes: &CteMap, outer_aliases: &HashSet<String>) -> DbResult<(Vec<ColumnMeta>, Vec<Row>, RowScope, Vec<Coercibility>)> {
    enum ProjSpec { DirectCol(usize), Expr(Box<Expr>), UnnestedScalar { corr_eqs: Vec<crate::unnest::CorrEq>, inner_collations: Vec<Collation>, map: HashMap<Vec<Datum>, Datum>, empty_val: Datum } }
    let (mut cols, mut specs, mut ob, mut coercs) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let push_b = |b: &ColumnBinding, cols: &mut Vec<ColumnMeta>, sp: &mut Vec<ProjSpec>, ob: &mut Vec<ColumnBinding>, coercs: &mut Vec<Coercibility>| {
        ob.push(ColumnBinding { table_alias: b.table_alias.clone(), col_name: b.col_name.clone(), index: cols.len(), collation: b.collation });
        coercs.push(Coercibility::Column);
        cols.push(ColumnMeta { name: b.col_name.clone(), data_type: col_types.get(b.index).map_or_else(|| "VARCHAR".into(), ToString::to_string) });
        sp.push(ProjSpec::DirectCol(b.index)); };
    let infer_type = |e: &Expr| try_resolve_col(e, scope).and_then(|idx| col_types.get(idx)).map_or_else(|| "ANY".into(), ToString::to_string);
    for item in items { match item {
            SelectItem::Wildcard(_) => for b in &scope.bindings { if b.col_name != "_rowid" && !b.col_name.starts_with("__win_") { push_b(b, &mut cols, &mut specs, &mut ob, &mut coercs); } },
            SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(obj), _) => { let t = object_name_last(obj);
            for b in &scope.bindings { if b.col_name != "_rowid" && !b.col_name.starts_with("__win_") && b.table_alias.as_deref().is_some_and(|a| a.eq_ignore_ascii_case(&t)) { push_b(b, &mut cols, &mut specs, &mut ob, &mut coercs); } }
            } SelectItem::UnnamedExpr(e) => { let n = infer_expr_name(e);
            let (col, coerc) = expr_collation_info(e, scope);
            ob.push(ColumnBinding { table_alias: None, col_name: n.clone(), index: cols.len(), collation: col });
            coercs.push(coerc);
            cols.push(ColumnMeta { name: n, data_type: infer_type(e) });
            specs.push(match try_resolve_col(e, scope) { Some(ci) => ProjSpec::DirectCol(ci), None => ProjSpec::Expr(Box::new(e.clone())) });
            } SelectItem::ExprWithAlias { expr, alias } => { let n = ident_name(alias);
            let (col, coerc) = expr_collation_info(expr, scope);
            ob.push(ColumnBinding { table_alias: None, col_name: n.clone(), index: cols.len(), collation: col });
            coercs.push(coerc);
            cols.push(ColumnMeta { name: n, data_type: infer_type(expr) });
            specs.push(match try_resolve_col(expr, scope) { Some(ci) => ProjSpec::DirectCol(ci), None => ProjSpec::Expr(Box::new(expr.clone())) });
            } SelectItem::ExprWithAliases { expr, aliases } => {
            let n = aliases.first().map(ident_name).unwrap_or_else(|| infer_expr_name(expr));
            let (col, coerc) = expr_collation_info(expr, scope);
            ob.push(ColumnBinding { table_alias: None, col_name: n.clone(), index: cols.len(), collation: col });
            coercs.push(coerc);
            cols.push(ColumnMeta { name: n, data_type: infer_type(expr) }); specs.push(ProjSpec::Expr(Box::new(expr.clone()))); }
            _ => return Err(DbError::Unsupported("projection item".into())), } }
    let (mut proj_in_sets, mut has_corr) = (InSetScope::new(), false); for sp in &mut specs {
        if let ProjSpec::Expr(e) = sp && expr_has_subquery(e) {
            if expr_has_conditional_subquery(e) {
                has_corr = true;
            } else if expr_has_correlated_subquery(ctx, tx, e, outer_aliases, ctes).await {
                if !rows.is_empty() && let Expr::Subquery(sq) = e.as_ref() && let SetExpr::Select(isel) = &*sq.body {
                    let inner_cols = collect_select_inner_cols_map(ctx, tx, isel, ctes).await;
                    if let Some(plan) = try_plan_scalar_proj_unnest(e, scope, &inner_cols) {
                        let iq = execute_query_ro_with_ctes(ctx, tx, plan.inner_query, ctes).await?;
                        if !has_json_corr_values(rows, &iq.out.rows, &plan.corr_eqs, false) {
                            let map = build_scalar_agg_map(plan.agg_kind, &plan.corr_eqs, iq.out.rows, &iq.collations, ctx.qos)?;
                            let empty_val = if matches!(plan.agg_kind, crate::unnest::ScalarAggKind::CountStar | crate::unnest::ScalarAggKind::CountExpr) { Datum::Int64(0) } else { Datum::Null };
                            *sp = ProjSpec::UnnestedScalar { corr_eqs: plan.corr_eqs, inner_collations: iq.collations, map, empty_val };
                            continue;
                        }
                    }
                }
                has_corr = true;
            } else { **e = materialize_subqueries_impl(ctx, tx, (**e).clone(), None, ctes, &mut proj_in_sets).await?; } } }
    let out_rows = if !has_corr {
        let mut out = Vec::with_capacity(rows.len());
        for (ri, r) in rows.iter().enumerate() {
            if ri & 255 == 0 { ctx.check_timeout()?; }
            let out_r: Row = specs.iter().map(|sp| match sp {
                ProjSpec::DirectCol(idx) => Ok(r.get(*idx).cloned().unwrap_or(Datum::Null)),
                ProjSpec::Expr(e) => eval_expr(e, r, scope),
                ProjSpec::UnnestedScalar { corr_eqs, inner_collations, map, empty_val } => {
                    Ok(build_outer_corr_key(r, corr_eqs, inner_collations).and_then(|k| map.get(&k).cloned()).unwrap_or_else(|| empty_val.clone()))
                }
            }).collect::<DbResult<_>>()?;
            ctx.charge_mem(approx_row_bytes(&out_r))?;
            out.push(out_r);
        }
        out
        } else { let mut out = Vec::with_capacity(rows.len()); for r in rows { ctx.check_timeout()?; let mut out_r = Vec::with_capacity(specs.len());
            for sp in &specs { match sp { ProjSpec::DirectCol(idx) => out_r.push(r.get(*idx).cloned().unwrap_or(Datum::Null)),
            ProjSpec::UnnestedScalar { corr_eqs, inner_collations, map, empty_val } => {
                out_r.push(build_outer_corr_key(r, corr_eqs, inner_collations).and_then(|k| map.get(&k).cloned()).unwrap_or_else(|| empty_val.clone()));
            }
            ProjSpec::Expr(e) => { let mut rs = InSetScope::new();
            let eff = if expr_has_subquery(e) { materialize_subqueries_impl(ctx, tx, (**e).clone(), Some((r, scope)), ctes, &mut rs).await? } else { (**e).clone() };
            out_r.push(eval_expr(&eff, r, scope)?); } } } ctx.charge_mem(approx_row_bytes(&out_r))?; out.push(out_r); } out }; Ok((cols, out_rows, RowScope { bindings: ob }, coercs)) }
fn has_aggregate_in_projection(items: &[SelectItem]) -> bool {
    items.iter().any(|i| matches!(i, SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } | SelectItem::ExprWithAliases { expr: e, .. } if expr_contains_agg(e)))
    }
fn select_item_has_subquery(item: &SelectItem) -> bool {
    matches!(item, SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } | SelectItem::ExprWithAliases { expr: e, .. } if expr_has_subquery(e))
    }
fn resolve_select_aliases_in_expr(
    expr: &Expr,
    projection: &[SelectItem],
    scope: &RowScope,
    allow_agg: bool,
    clause_name: &str,
) -> DbResult<Expr> {
    let mut out = expr.clone();
    expr_visit_no_subquery_mut(&mut out, &mut |e| {
        if let Expr::Identifier(id) = e {
            match scope.resolve(None, &id.value) {
                Ok(_) => return Ok(false),
                Err(DbError::ColumnNotFound(_)) => {
                    let mut matched: Option<&Expr> = None;
                    for item in projection {
                        let (pe, alias_opt) = match item {
                            SelectItem::ExprWithAlias { expr, alias } => (expr, Some(ident_name(alias))),
                            SelectItem::ExprWithAliases { expr, aliases } => (expr, aliases.first().map(ident_name)),
                            _ => continue,
                        };
                        if alias_opt.is_some_and(|a| a.eq_ignore_ascii_case(&id.value)) {
                            if matched.is_some() {
                                return Err(DbError::SemanticError(format!(
                                    "column '{}' in {} is ambiguous",
                                    id.value, clause_name
                                )));
                            }
                            matched = Some(pe);
                        }
                    }
                    if let Some(pe) = matched {
                        if expr_has_window(pe) || (!allow_agg && expr_contains_agg(pe)) {
                            return Err(DbError::SemanticError(format!(
                                "cannot reference '{}' in {}",
                                id.value, clause_name
                            )));
                        }
                        *e = pe.clone();
                        return Ok(false);
                    }
                }
                Err(_) => return Ok(false),
            }
        }
        Ok(true)
    })?;
    Ok(out)
}
fn resolve_group_by_exprs(group_exprs: &[Expr], projection: &[SelectItem], scope: &RowScope) -> DbResult<Vec<Expr>> {
    group_exprs.iter().map(|e| {
        if let Expr::Value(vw) = e && let Value::Number(n, _) = &vw.value && let Ok(pos) = n.parse::<usize>() {
            let idx = pos.checked_sub(1).ok_or_else(|| DbError::SemanticError(format!("GROUP BY position {pos} out of range")))?;
            let pe = match projection.get(idx).ok_or_else(|| DbError::SemanticError(format!("GROUP BY position {pos} out of range")))? {
                SelectItem::UnnamedExpr(pe) | SelectItem::ExprWithAlias { expr: pe, .. } | SelectItem::ExprWithAliases { expr: pe, .. } => pe,
                _ => return Err(DbError::SemanticError(format!("cannot reference wildcard at GROUP BY position {pos}"))),
            };
            if expr_contains_agg(pe) || expr_has_window(pe) {
                return Err(DbError::SemanticError(format!("cannot group on position {pos}")));
            }
            Ok(pe.clone())
        } else {
            resolve_select_aliases_in_expr(e, projection, scope, false, "GROUP BY")
        }
    }).collect()
}
#[allow(clippy::too_many_arguments)] #[allow(clippy::type_complexity)]
async fn execute_group_and_aggregate(ctx: &ExecCtx<'_>, tx: Option<&Transaction>, sel: &Select, resolved_ge: &[Expr], rows: &[Row], scope: &RowScope, ctes: &CteMap, order_exprs: Option<&[OrderByExpr]>, explicit_aliases: &HashMap<String, usize>) -> DbResult<(Vec<ColumnMeta>, Vec<Row>, RowScope, Vec<Coercibility>, Option<Vec<Vec<Datum>>>)> {
    let (mut order, mut groups) = (Vec::<Vec<Datum>>::new(), HashMap::<Vec<Datum>, Vec<&Row>>::new());
    if resolved_ge.is_empty() { order.push(Vec::new()); groups.insert(Vec::new(), rows.iter().collect()); } else {
        let gcols: Vec<Collation> = resolved_ge.iter().map(|e| expr_collation(e, scope)).collect();
        for (ridx, r) in rows.iter().enumerate() {
            if ridx & 255 == 0 { ctx.check_timeout()?; }
            let k = resolved_ge.iter().zip(&gcols).map(|(e, &c)| Ok(normalize_datum_for_collation(&eval_expr(e, r, scope)?, c))).collect::<DbResult<Vec<_>>>()?;
            if !groups.contains_key(&k) { ctx.charge_mem(96)?; order.push(k.clone()); } groups.entry(k).or_default().push(r); } }
    let (mut cols, mut pexprs, mut ob, mut coercs) = (Vec::new(), Vec::new(), Vec::new(), Vec::new()); for item in &sel.projection { let (e, n) = match item {
            SelectItem::UnnamedExpr(e) => (e.clone(), infer_expr_name(e)),
            SelectItem::ExprWithAlias { expr, alias } => (expr.clone(), ident_name(alias)),
            SelectItem::ExprWithAliases { expr, aliases } => (expr.clone(), aliases.first().map(ident_name).unwrap_or_else(|| infer_expr_name(expr))),
            _ => return Err(DbError::SemanticError("cannot use * with GROUP BY/aggregate".into())), };
        let tbl_alias = if matches!(item, SelectItem::UnnamedExpr(_)) {
            match &e {
                Expr::CompoundIdentifier(ids) if ids.len() >= 2 => Some(ids[ids.len() - 2].value.clone()),
                _ => try_resolve_col(&e, scope).and_then(|ci| scope.bindings.get(ci)).and_then(|b| b.table_alias.clone()),
            }
        } else { None };
        let (col, coerc) = expr_collation_info(&e, scope);
        ob.push(ColumnBinding { table_alias: tbl_alias, col_name: n.clone(), index: cols.len(), collation: col }); coercs.push(coerc); cols.push(ColumnMeta { name: n, data_type: "ANY".into() }); pexprs.push(e);
        }
    let (out_scope, mut out_rows, mut out_okeys) = (RowScope { bindings: ob }, Vec::with_capacity(order.len()), order_exprs.map(|_| Vec::with_capacity(order.len())));
    for (gidx, gk) in order.into_iter().enumerate() {
        if gidx & 63 == 0 { ctx.check_timeout()?; }
        let grp = &groups[&gk];
        if let Some(hv) = &sel.having
            && !eval_agg_expr(ctx, tx, hv, grp, scope, ctes).await?.as_bool().unwrap_or(false)
        {
            continue;
        }
        let mut pr: Row = Vec::with_capacity(pexprs.len());
        for e in &pexprs {
            pr.push(eval_agg_expr(ctx, tx, e, grp, scope, ctes).await?);
        }
        if let (Some(oe), Some(okeys)) = (order_exprs, out_okeys.as_mut()) {
            let mut krow = Vec::with_capacity(oe.len());
            for o in oe {
                if let Expr::Value(vw) = &o.expr && let Value::Number(n, _) = &vw.value && let Ok(p) = n.parse::<usize>() && let Some(i) = p.checked_sub(1) { krow.push(pr.get(i).cloned().unwrap_or(Datum::Null)); continue; }
                if let Expr::Identifier(id) = &o.expr {
                    let pos = explicit_aliases.get(&id.value.to_ascii_lowercase()).copied()
                        .or_else(|| cols.iter().position(|c| c.name.eq_ignore_ascii_case(&id.value)));
                    if let Some(i) = pos { krow.push(pr.get(i).cloned().unwrap_or(Datum::Null)); continue; }
                }
                if expr_contains_agg(&o.expr) {
                    krow.push(eval_agg_expr(ctx, tx, &o.expr, grp, scope, ctes).await?);
                } else {
                    let eff_o = if expr_has_subquery(&o.expr) {
                        let mut rs = InSetScope::new();
                        materialize_subqueries_impl(ctx, tx, o.expr.clone(), grp.first().map(|r| (r.as_slice(), scope)), ctes, &mut rs).await?
                    } else { o.expr.clone() };
                    if matches!(eff_o, Expr::CompoundIdentifier(_)) {
                        krow.push(match eval_agg_expr(ctx, tx, &eff_o, grp, scope, ctes).await {
                            Ok(v) => v,
                            Err(_) => eval_expr(&eff_o, &pr, &out_scope)?,
                        });
                    } else {
                        krow.push(match eval_expr(&eff_o, &pr, &out_scope) {
                            Ok(v) => v,
                            Err(_) => eval_agg_expr(ctx, tx, &eff_o, grp, scope, ctes).await?,
                        });
                    }
                }
            }
            okeys.push(krow);
        }
        out_rows.push(pr); } Ok((cols, out_rows, out_scope, coercs, out_okeys)) }
fn extract_aggs_for_window(expr: &mut Expr, extra: &mut Vec<(String, Expr)>) {
    let _ = expr_visit_no_subquery_mut(expr, &mut |e| {
        if let Expr::Function(f) = e && f.over.is_none() && is_agg_fn_name(&object_name_last(&f.name).to_ascii_uppercase()) {
            let synth = format!("__win_agg_{}", extra.len());
            let orig = std::mem::replace(e, Expr::Identifier(Ident::new(&synth)));
            extra.push((synth, orig));
            return Ok(false);
        }
        Ok(true)
    });
}
async fn replace_agg_leaves_no_subquery(ctx: &ExecCtx<'_>, tx: Option<&Transaction>, expr: &mut Expr, grp: &[&Row], scope: &RowScope, ctes: &CteMap) -> DbResult<()> {
    let mut leaves: Vec<(String, Expr)> = Vec::new();
    expr_visit_no_subquery_mut(expr, &mut |e| {
        if let Expr::Function(f) = e {
            let fn_name = object_name_last(&f.name).to_ascii_uppercase();
            if f.over.is_none() && is_agg_fn_name(&fn_name) {
                let synth = format!("__agg_leaf_{}", leaves.len());
                let orig = std::mem::replace(e, Expr::Identifier(Ident::new(&synth)));
                leaves.push((synth, orig));
                return Ok(false);
            }
            if f.over.is_some() { *e = datum_to_ast_expr(&Datum::Null); return Ok(false); }
        }
        Ok(true)
    })?;
    let mut resolved: HashMap<String, Expr> = HashMap::with_capacity(leaves.len());
    for (synth, leaf) in leaves {
        let Expr::Function(f) = leaf else { continue; };
        let fn_name = object_name_last(&f.name).to_ascii_uppercase();
        let val = eval_aggregate_fn(ctx, tx, &fn_name, &f.args, f.filter.as_deref(), grp, scope, ctes).await?;
        let lit = datum_to_ast_expr(&val);
        let eff_lit = if matches!(fn_name.as_str(), "MIN" | "MAX") && matches!(val, Datum::String(_)) {
            let (col, coerc) = fn_arg_exprs(&f.args).first().map_or((Collation::Utf8mb4Bin, Coercibility::Default), |a| expr_collation_info(a, scope));
            if coerc == Coercibility::Explicit { wrap_explicit_collation(lit, col) } else { wrap_column_collation(lit, col) }
        } else { lit };
        resolved.insert(synth, eff_lit);
    }
    expr_visit_no_subquery_mut(expr, &mut |e| {
        if let Expr::Identifier(id) = e && let Some(rep_e) = resolved.get(&id.value) {
            *e = rep_e.clone();
            return Ok(false);
        }
        Ok(true)
    })
}
type CollationInfo = (Collation, Coercibility);
type AggColFut<'a> = Pin<Box<dyn Future<Output = DbResult<(Datum, CollationInfo)>> + Send + 'a>>;
fn eval_agg_expr<'a>(ctx: &'a ExecCtx<'a>, tx: Option<&'a Transaction>, expr: &'a Expr, grp: &'a [&'a Row], scope: &'a RowScope, ctes: &'a CteMap) -> Pin<Box<dyn Future<Output = DbResult<Datum>> + Send + 'a>> {
    Box::pin(async move { Ok(eval_agg_expr_col(ctx, tx, expr, grp, scope, ctes).await?.0) })
}
fn eval_agg_expr_col<'a>(ctx: &'a ExecCtx<'a>, tx: Option<&'a Transaction>, expr: &'a Expr, grp: &'a [&'a Row], scope: &'a RowScope, ctes: &'a CteMap) -> AggColFut<'a> {
    Box::pin(async move {
        let rep = grp.first().copied().map_or(&[][..], Vec::as_slice);
        let rep_outer = grp.first().map(|r| (r.as_slice(), scope));
        let def_col = (Collation::Utf8mb4Bin, Coercibility::Default);
        match expr {
            Expr::Collate { expr: i, collation } => {
                let (v, _) = eval_agg_expr_col(ctx, tx, i, grp, scope, ctes).await?;
                Ok((v, (Collation::from_name(&collation.to_string()), Coercibility::Explicit)))
            }
            Expr::Nested(i) => eval_agg_expr_col(ctx, tx, i, grp, scope, ctes).await,
            Expr::BinaryOp { left, op: op @ (BinaryOperator::And | BinaryOperator::Or), right } => {
                let is_or = matches!(op, BinaryOperator::Or);
                let l = eval_agg_expr_col(ctx, tx, left, grp, scope, ctes).await?.0.as_bool();
                if l == Some(is_or) { return Ok((Datum::Bool(is_or), def_col)); }
                let r = eval_agg_expr_col(ctx, tx, right, grp, scope, ctes).await?.0.as_bool();
                Ok((if r == Some(is_or) { Datum::Bool(is_or) } else if l == Some(!is_or) && r == Some(!is_or) { Datum::Bool(!is_or) } else { Datum::Null }, def_col))
            }
            Expr::BinaryOp { left, op, right } => {
                let (lv, lc) = eval_agg_expr_col(ctx, tx, left, grp, scope, ctes).await?;
                let (rv, rc) = eval_agg_expr_col(ctx, tx, right, grp, scope, ctes).await?;
                Ok((eval_binary_datum(&lv, op, &rv, combine_collation_info(lc, rc).0)?, def_col))
            }
            Expr::Case { operand, conditions, else_result, .. } => {
                let op_v = match operand { Some(e) => Some(eval_agg_expr_col(ctx, tx, e, grp, scope, ctes).await?), None => None };
                for cw in conditions {
                    let (cond, ccol) = eval_agg_expr_col(ctx, tx, &cw.condition, grp, scope, ctes).await?;
                    if match &op_v { Some((ov, ocol)) => !ov.is_null() && !cond.is_null() && cmp_datum_collation(ov, &cond, combine_collation_info(*ocol, ccol).0) == Ordering::Equal, None => cond.as_bool() == Some(true) } {
                        return eval_agg_expr_col(ctx, tx, &cw.result, grp, scope, ctes).await;
                    }
                }
                match else_result { Some(e) => eval_agg_expr_col(ctx, tx, e, grp, scope, ctes).await, None => Ok((Datum::Null, def_col)) }
            }
            Expr::Function(f) => {
                let fn_name = object_name_last(&f.name).to_ascii_uppercase();
                if f.over.is_none() && is_agg_fn_name(&fn_name) {
                    let v = eval_aggregate_fn(ctx, tx, &fn_name, &f.args, f.filter.as_deref(), grp, scope, ctes).await?;
                    let col = if matches!(fn_name.as_str(), "MIN" | "MAX") {
                        fn_arg_exprs(&f.args).first().map_or(def_col, |a| expr_collation_info(a, scope))
                    } else { def_col };
                    return Ok((v, col));
                }
                if f.over.is_some() { return Ok((Datum::Null, def_col)); }
                let mut rw = expr.clone();
                if expr_contains_agg(&rw) { replace_agg_leaves_no_subquery(ctx, tx, &mut rw, grp, scope, ctes).await?; }
                let mut rs = InSetScope::new();
                if expr_has_subquery(&rw) { rw = materialize_subqueries_impl(ctx, tx, rw, rep_outer, ctes, &mut rs).await?; }
                let col = expr_collation_info(&rw, scope);
                Ok((eval_expr(&rw, rep, scope)?, col))
            }
            other => {
                let mut rw = other.clone();
                if expr_contains_agg(&rw) { replace_agg_leaves_no_subquery(ctx, tx, &mut rw, grp, scope, ctes).await?; }
                let mut rs = InSetScope::new();
                if expr_has_subquery(&rw) { rw = materialize_subqueries_impl(ctx, tx, rw, rep_outer, ctes, &mut rs).await?; }
                let col = expr_collation_info(&rw, scope);
                Ok((eval_expr(&rw, rep, scope)?, col))
            }
        }
    })
}
#[allow(clippy::too_many_arguments)]
async fn eval_aggregate_fn(ctx: &ExecCtx<'_>, tx: Option<&Transaction>, fname: &str, args: &FunctionArguments, filter: Option<&Expr>, grp: &[&Row], scope: &RowScope, ctes: &CteMap) -> DbResult<Datum> {
    let (distinct, arg_exprs, is_wc) = match args { FunctionArguments::List(l) => { let (mut w, mut es) = (false, Vec::new());
            for a in &l.args { match a { FunctionArg::Unnamed(FunctionArgExpr::Wildcard | FunctionArgExpr::QualifiedWildcard(_)) => w = true, FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) | FunctionArg::Named { arg: FunctionArgExpr::Expr(e), .. } => es.push(e), _ => {} } }
            (matches!(l.duplicate_treatment, Some(DuplicateTreatment::Distinct)), es, w) } _ => (false, Vec::new(), false), };
    let flt_has_sq = filter.is_some_and(expr_has_subquery);
    if fname == "COUNT" && is_wc {
        if let Some(flt) = filter {
            let mut cnt = 0i64;
            for (idx, r) in grp.iter().enumerate() {
                if idx & 255 == 0 { ctx.check_timeout()?; }
                let passed = if flt_has_sq {
                    let mut rs = InSetScope::new();
                    let ef = materialize_subqueries_impl(ctx, tx, flt.clone(), Some((r.as_slice(), scope)), ctes, &mut rs).await?;
                    eval_predicate(&ef, r, scope)?
                } else { eval_predicate(flt, r, scope)? };
                if passed { cnt += 1; }
            }
            return Ok(Datum::Int64(cnt));
        }
        return Ok(Datum::Int64(grp.len() as i64));
    }
    let arg = arg_exprs.first().ok_or_else(|| DbError::SemanticError(format!("{fname}() requires an argument")))?;
    let arg_has_sq = expr_has_subquery(arg);
    let arg_col = expr_collation(arg, scope); let mut seen = distinct.then(|| HashSet::with_capacity(grp.len()));
    async fn eval_agg_row_filter(
        ctx: &ExecCtx<'_>, tx: Option<&Transaction>, ctes: &CteMap, scope: &RowScope,
        filter: Option<&Expr>, flt_has_sq: bool, r: &Row,
    ) -> DbResult<bool> {
        let Some(flt) = filter else { return Ok(true); };
        if flt_has_sq {
            let mut rs = InSetScope::new();
            let ef = materialize_subqueries_impl(ctx, tx, flt.clone(), Some((r.as_slice(), scope)), ctes, &mut rs).await?;
            eval_predicate(&ef, r, scope)
        } else { eval_predicate(flt, r, scope) }
    }
    async fn eval_agg_row_arg(
        ctx: &ExecCtx<'_>, tx: Option<&Transaction>, ctes: &CteMap, scope: &RowScope,
        arg: &Expr, arg_has_sq: bool, r: &Row,
    ) -> DbResult<Datum> {
        if arg_has_sq {
            let mut rs = InSetScope::new();
            let ea = materialize_subqueries_impl(ctx, tx, arg.clone(), Some((r.as_slice(), scope)), ctes, &mut rs).await?;
            eval_expr(&ea, r, scope)
        } else { eval_expr(arg, r, scope) }
    }
    match fname { "COUNT" => {
            let mut cnt = 0i64; for (idx, r) in grp.iter().enumerate() {
            if idx & 255 == 0 { ctx.check_timeout()?; }
            if !eval_agg_row_filter(ctx, tx, ctes, scope, filter, flt_has_sq, r).await? { continue; }
            let v = eval_agg_row_arg(ctx, tx, ctes, scope, arg, arg_has_sq, r).await?;
            if !v.is_null() {
                if let Some(s) = seen.as_mut() { if !s.insert(normalize_datum_for_collation(&v, arg_col)) { continue; } ctx.charge_mem(64)?; }
                cnt += 1;
            } }
            Ok(Datum::Int64(cnt)) } "SUM" | "AVG" => {
            let mut wide: Option<bigdecimal::BigDecimal> = None;
            let (mut cnt, mut has_float, mut f_sum, mut d_sum) = (0usize, false, 0.0f64, Decimal::ZERO); for (idx, r) in grp.iter().enumerate() {
            if idx & 255 == 0 { ctx.check_timeout()?; }
            if !eval_agg_row_filter(ctx, tx, ctes, scope, filter, flt_has_sq, r).await? { continue; }
            let mut v = eval_agg_row_arg(ctx, tx, ctes, scope, arg, arg_has_sq, r).await?;
            if v.is_null() { continue; }
            if let Datum::Jsonb(ref j) = v && j.as_ref().object_len().is_none() && j.as_ref().array_len().is_none() {
                v = j.as_ref().to_datum();
                if v.is_null() { continue; }
            }
            if let Some(s) = seen.as_mut() { if !s.insert(normalize_datum_for_collation(&v, arg_col)) { continue; } ctx.charge_mem(64)?; }
            cnt += 1;
            if has_float { if let Some(f) = v.as_f64() { f_sum += f; } }
            else if let Datum::Float64(f) = v { has_float = true; f_sum = wide.as_ref().and_then(ToPrimitive::to_f64).or_else(|| d_sum.to_f64()).unwrap_or(0.0) + f; }
            else if wide.is_some() || matches!(v, Datum::WideDecimal(_)) {
                let total = wide.get_or_insert_with(|| Datum::Decimal(d_sum).as_big_decimal().unwrap());
                if let Some(n) = v.as_big_decimal() { *total += n; }
            }
            else if let Some(d) = v.as_decimal() { d_sum = d_sum.checked_add(d).ok_or_else(|| DbError::DataOutOfRange("aggregate DECIMAL overflow".into()))?; }
            else if let Some(f) = v.as_f64() { has_float = true; f_sum = d_sum.to_f64().unwrap_or(0.0) + f; }
            }
            if cnt == 0 { return Ok(Datum::Null); }
            if has_float { Ok(Datum::Float64(if fname == "AVG" { f_sum / cnt as f64 } else { f_sum })) }
            else if let Some(d) = wide { Ok(Datum::exact_decimal(if fname == "AVG" { (d / bigdecimal::BigDecimal::from(cnt as u64)).round(38).normalized() } else { d })) }
            else { Ok(Datum::Decimal(if fname == "AVG" { d_sum.checked_div(Decimal::from(cnt as i64)).ok_or_else(|| DbError::DataOutOfRange("aggregate AVG overflow".into()))? } else { d_sum })) }
            } "MIN" | "MAX" => { let (is_max, mut best) = (fname == "MAX", None::<Datum>); for (idx, r) in grp.iter().enumerate() {
            if idx & 255 == 0 { ctx.check_timeout()?; }
            if !eval_agg_row_filter(ctx, tx, ctes, scope, filter, flt_has_sq, r).await? { continue; }
            let v = eval_agg_row_arg(ctx, tx, ctes, scope, arg, arg_has_sq, r).await?;
            if v.is_null() { continue; } best = Some(match best { None => v,
            Some(cur) => { let ord = cmp_datum_collation(&v, &cur, arg_col); if (is_max && ord == Ordering::Greater) || (!is_max && ord == Ordering::Less) { v } else { cur } }
            }); } Ok(best.unwrap_or(Datum::Null)) } "JSON_ARRAYAGG" => { let mut arr = Vec::with_capacity(grp.len()); for (idx, r) in grp.iter().enumerate() {
            if idx & 255 == 0 { ctx.check_timeout()?; }
            if !eval_agg_row_filter(ctx, tx, ctes, scope, filter, flt_has_sq, r).await? { continue; }
            let v = eval_agg_row_arg(ctx, tx, ctes, scope, arg, arg_has_sq, r).await?;
            if !v.is_null() {
                if let Some(s) = seen.as_mut() { if !s.insert(normalize_datum_for_collation(&v, arg_col)) { continue; } ctx.charge_mem(64)?; }
                ctx.charge_mem(32)?;
                arr.push(datum_to_jsonb_value(&v).as_ref().to_serde_value());
            }
            } Ok(if arr.is_empty() { Datum::Null } else { Datum::Jsonb(Jsonb::try_from_serde_value(&serde_json::Value::Array(arr))?) }) }
        _ => Err(DbError::Unsupported(format!("aggregate {fname}"))), } }
fn expr_has_conditional_subquery(expr: &Expr) -> bool {
    visit_expressions(expr, |e| {
        if let Expr::Case { conditions, else_result, .. } = e
            && (conditions.iter().any(|cw| expr_has_subquery(&cw.result) || expr_has_subquery(&cw.condition))
                || else_result.as_deref().is_some_and(expr_has_subquery))
        {
            return ControlFlow::Break(());
        }
        if let Expr::Function(f) = e {
            let fname = object_name_last(&f.name).to_ascii_uppercase();
            let args = fn_arg_exprs(&f.args);
            if fname == "IF" && args.len() >= 3 && (expr_has_subquery(args[1]) || expr_has_subquery(args[2])) {
                return ControlFlow::Break(());
            }
            if matches!(fname.as_str(), "COALESCE" | "IFNULL") && args.iter().skip(1).any(|a| expr_has_subquery(a)) {
                return ControlFlow::Break(());
            }
        }
        ControlFlow::Continue(())
    }).is_break()
}
async fn expr_has_correlated_subquery(ctx: &ExecCtx<'_>, tx: Option<&Transaction>, expr: &Expr, outer_aliases: &HashSet<String>, ctes: &CteMap) -> bool {
    let (mut checks, mut definitely_corr) = (Vec::<(Vec<(Option<String>, String)>, Vec<String>, bool)>::new(), false); let _ = visit_expressions(expr, |e| {
        if let Expr::Subquery(q) | Expr::Exists { subquery: q, .. } | Expr::In { target: InTarget::Subquery(q), .. } = e {
            let (inner_aliases, tables, unknown_from) = match &*q.body { SetExpr::Select(sel) => {
            let (mut tbls, mut unk) = (Vec::new(), false);
            for twj in &sel.from { for f in std::iter::once(&twj.relation).chain(twj.joins.iter().map(|j| &j.relation)) {
                if let TableFactor::Table { name, .. } = f {
                    if let Ok((edb, tn)) = resolve_db_and_table(ctx.database, name) {
                        tbls.push(((name.0.len() >= 2).then(|| edb.into_owned()), tn));
                    } else { unk = true; }
                } else { unk = true; }
            } }
            (collect_select_aliases(sel), tbls, unk) } _ => (HashSet::new(), Vec::new(), true), }; let mut unqual = Vec::new();
            let qual_corr = visit_expressions(&**q, |ie| match ie {
            Expr::CompoundIdentifier(ids) if ids.len() >= 2 => { let tbl = ids[ids.len() - 2].value.to_ascii_lowercase(); if !inner_aliases.contains(&tbl) && outer_aliases.contains(&tbl) { ControlFlow::Break(()) } else { ControlFlow::Continue(()) } }
            Expr::Identifier(id) => { unqual.push(id.value.to_ascii_lowercase()); ControlFlow::Continue(()) }
            _ => ControlFlow::Continue(()), }).is_break(); if qual_corr { definitely_corr = true; return ControlFlow::<()>::Break(()); }
            if !unqual.is_empty() { checks.push((tables, unqual, unknown_from)); } } ControlFlow::<()>::Continue(()) });
    if definitely_corr { return true; } for (tables, unqual, unknown_from) in checks { if unknown_from { return true; }
        let mut inner_cols = HashSet::new(); for (db_opt, tn) in tables {
            if db_opt.is_none() && let Some(entry) = ctes.get(&tn.to_ascii_lowercase()) { for c in &entry.0 { inner_cols.insert(c.name.to_ascii_lowercase()); } }
            else if let Ok(Some(s)) = ctx.catalog.get_table_arc_at(ctx.tenant.tenant_id, db_opt.as_deref().unwrap_or(ctx.database), &tn, tx, ctx.catalog_lsn(tx)).await { for c in &s.columns { inner_cols.insert(c.name.to_ascii_lowercase()); } }
            }
        if unqual.iter().any(|id| !inner_cols.contains(id)) { return true; } } false }
fn collect_set_expr_cols<'a>(ctx: &'a ExecCtx<'a>, tx: Option<&'a Transaction>, body: &'a SetExpr, ctes: &'a CteMap, extra_ctes: &'a HashMap<String, HashSet<String>>, depth: usize) -> Pin<Box<dyn Future<Output = HashSet<String>> + Send + 'a>> {
    Box::pin(async move { let mut cols = HashSet::new(); if depth > 8 { return cols; } match body {
            SetExpr::Select(sel) => for twj in &sel.from {
            for f in std::iter::once(&twj.relation).chain(twj.joins.iter().map(|j| &j.relation)) { match f {
            TableFactor::Table { name, .. } => {
            let Ok((eff_db, tn_raw)) = resolve_db_and_table(ctx.database, name) else { continue; };
            let tn = tn_raw.to_ascii_lowercase();
            if name.0.len() == 1 && let Some(ec) = extra_ctes.get(&tn) { cols.extend(ec.iter().cloned()); }
            else if name.0.len() == 1 && let Some(entry) = ctes.get(&tn) { for c in &entry.0 { cols.insert(c.name.to_ascii_lowercase()); } }
            else if let Ok(Some(s)) = ctx.catalog.get_table_arc_at(ctx.tenant.tenant_id, &eff_db, &tn, tx, ctx.catalog_lsn(tx)).await { for c in &s.columns { cols.insert(c.name.to_ascii_lowercase()); } }
            else if let Ok(Some(v)) = ctx.catalog.get_view_at(ctx.tenant.tenant_id, &eff_db, &tn, tx, ctx.catalog_lsn(tx)).await {
            if !v.columns.is_empty() { for c in &v.columns { cols.insert(c.to_ascii_lowercase()); } }
            else if let Ok(p) = parse_mysql_sql(&v.query_sql) && let Some(Statement::Query(vq)) = p.statements.first() {
                let mut vctx = *ctx;
                vctx.database = &eff_db;
                let empty_ctes = CteMap::new();
                let empty_extra = HashMap::new();
                cols.extend(collect_query_output_cols(&vctx, tx, vq, &empty_ctes, &empty_extra, depth + 1).await);
            }
            } }
            TableFactor::Derived { subquery, alias, .. } => if let Some(a) = alias && !a.columns.is_empty() { for c in &a.columns { cols.insert(ident_name(&c.name).to_ascii_lowercase()); } } else { cols.extend(collect_query_output_cols(ctx, tx, subquery, ctes, extra_ctes, depth + 1).await); },
            _ => {} } } }, SetExpr::Query(q) => cols.extend(collect_query_output_cols(ctx, tx, q, ctes, extra_ctes, depth + 1).await),
            SetExpr::SetOperation { left, right, .. } => { cols.extend(collect_set_expr_cols(ctx, tx, left, ctes, extra_ctes, depth + 1).await); cols.extend(collect_set_expr_cols(ctx, tx, right, ctes, extra_ctes, depth + 1).await); }
            _ => {} } cols }) }
fn collect_query_output_cols<'a>(ctx: &'a ExecCtx<'a>, tx: Option<&'a Transaction>, query: &'a Query, ctes: &'a CteMap, extra_ctes: &'a HashMap<String, HashSet<String>>, depth: usize) -> Pin<Box<dyn Future<Output = HashSet<String>> + Send + 'a>> {
    Box::pin(async move { let mut out = HashSet::new(); if depth > 8 { return out; } let mut local_ctes = extra_ctes.clone();
        if let Some(with) = &query.with { for cte in &with.cte_tables { let cn = ident_name(&cte.alias.name).to_ascii_lowercase();
            let cc = if !cte.alias.columns.is_empty() { cte.alias.columns.iter().map(|c| ident_name(&c.name).to_ascii_lowercase()).collect() } else { collect_query_output_cols(ctx, tx, &cte.query, ctes, &local_ctes, depth + 1).await };
            local_ctes.insert(cn, cc); } } match &*query.body { SetExpr::Select(sel) => { let mut has_star = false;
            for item in &sel.projection { match item { SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _) => has_star = true,
            SelectItem::UnnamedExpr(e) => { out.insert(infer_expr_name(e).to_ascii_lowercase()); }
            SelectItem::ExprWithAlias { alias, .. } => { out.insert(ident_name(alias).to_ascii_lowercase()); }
            SelectItem::ExprWithAliases { aliases, expr } => { out.insert(aliases.first().map(ident_name).unwrap_or_else(|| infer_expr_name(expr)).to_ascii_lowercase()); }
            } }
            if has_star { out.extend(collect_set_expr_cols(ctx, tx, &query.body, ctes, &local_ctes, depth + 1).await); } }
            SetExpr::Query(q) => out.extend(collect_query_output_cols(ctx, tx, q, ctes, &local_ctes, depth + 1).await),
            SetExpr::SetOperation { left, .. } => if let SetExpr::Select(_) = &**left {
            let fake = Query { with: None, body: left.clone(), order_by: None, limit_clause: None, fetch: None, locks: Vec::new(), for_clause: None, settings: None, format_clause: None, pipe_operators: Vec::new() };
            out.extend(collect_query_output_cols(ctx, tx, &fake, ctes, &local_ctes, depth + 1).await);
            } else { out.extend(collect_set_expr_cols(ctx, tx, left, ctes, &local_ctes, depth + 1).await); }, _ => {} } out }) }
#[allow(clippy::too_many_arguments)]
fn bind_outer_refs_in_expr<'a>(ctx: &'a ExecCtx<'a>, tx: Option<&'a Transaction>, expr: &'a mut Expr, orow: &'a [Datum], oscope: &'a RowScope, ctes: &'a CteMap, ectes: &'a HashMap<String, HashSet<String>>, sa: &'a HashSet<String>, sc: &'a HashSet<String>) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
    Box::pin(async move { match expr { Expr::CompoundIdentifier(ids) if ids.len() >= 2 => {
            let (tbl, col) = (ids[ids.len() - 2].value.as_str(), ids[ids.len() - 1].value.as_str());
            if !sa.contains(&tbl.to_ascii_lowercase()) && let Ok(idx) = oscope.resolve(Some(tbl), col) && let Some(val) = orow.get(idx) {
                let col_coll = oscope.collation_of(Some(tbl), col).unwrap_or(Collation::Utf8mb4Bin);
                *expr = if matches!(val, Datum::String(_)) { wrap_column_collation(datum_to_ast_expr(val), col_coll) } else { datum_to_ast_expr(val) };
            }
            }
            Expr::Identifier(id) if !sc.contains(&id.value.to_ascii_lowercase()) => if let Ok(idx) = oscope.resolve(None, &id.value) && let Some(val) = orow.get(idx) {
                let col_coll = oscope.collation_of(None, &id.value).unwrap_or(Collation::Utf8mb4Bin);
                *expr = if matches!(val, Datum::String(_)) { wrap_column_collation(datum_to_ast_expr(val), col_coll) } else { datum_to_ast_expr(val) };
            },
            Expr::Subquery(sq) | Expr::Exists { subquery: sq, .. } => bind_outer_refs_in_query(ctx, tx, sq, orow, oscope, ctes, ectes, sa, sc).await,
            Expr::In { expr: inner, target, .. } => { bind_outer_refs_in_expr(ctx, tx, inner, orow, oscope, ctes, ectes, sa, sc).await;
            match target { InTarget::Subquery(sq) => bind_outer_refs_in_query(ctx, tx, sq, orow, oscope, ctes, ectes, sa, sc).await, InTarget::List(l) => for it in l { bind_outer_refs_in_expr(ctx, tx, it, orow, oscope, ctes, ectes, sa, sc).await; }, _ => {} }
            }
            Expr::BinaryOp { left, right, .. } | Expr::Like { expr: left, pattern: right, .. } | Expr::ILike { expr: left, pattern: right, .. } => {
            bind_outer_refs_in_expr(ctx, tx, left, orow, oscope, ctes, ectes, sa, sc).await; bind_outer_refs_in_expr(ctx, tx, right, orow, oscope, ctes, ectes, sa, sc).await;
            }
            Expr::UnaryOp { expr: i, .. } | Expr::Nested(i) | Expr::Cast { expr: i, .. } | Expr::Collate { expr: i, .. } | Expr::IsNull(i) | Expr::IsNotNull(i) | Expr::IsTrue(i) | Expr::IsFalse(i) | Expr::Floor { expr: i, .. } | Expr::Ceil { expr: i, .. } => bind_outer_refs_in_expr(ctx, tx, i, orow, oscope, ctes, ectes, sa, sc).await,
            Expr::Trim { expr: i, trim_what, .. } => {
                bind_outer_refs_in_expr(ctx, tx, i, orow, oscope, ctes, ectes, sa, sc).await;
                if let Some(w) = trim_what { bind_outer_refs_in_expr(ctx, tx, w, orow, oscope, ctes, ectes, sa, sc).await; }
            }
            Expr::Substring { expr: i, substring_from, substring_for, .. } => {
                bind_outer_refs_in_expr(ctx, tx, i, orow, oscope, ctes, ectes, sa, sc).await;
                if let Some(f) = substring_from { bind_outer_refs_in_expr(ctx, tx, f, orow, oscope, ctes, ectes, sa, sc).await; }
                if let Some(l) = substring_for { bind_outer_refs_in_expr(ctx, tx, l, orow, oscope, ctes, ectes, sa, sc).await; }
            }
            Expr::Between { expr: t, low, high, .. } => for sub in [t, low, high] { bind_outer_refs_in_expr(ctx, tx, sub, orow, oscope, ctes, ectes, sa, sc).await; },
            Expr::Case { operand, conditions, else_result, .. } => {
            if let Some(o) = operand { bind_outer_refs_in_expr(ctx, tx, o, orow, oscope, ctes, ectes, sa, sc).await; }
            for cw in conditions { bind_outer_refs_in_expr(ctx, tx, &mut cw.condition, orow, oscope, ctes, ectes, sa, sc).await; bind_outer_refs_in_expr(ctx, tx, &mut cw.result, orow, oscope, ctes, ectes, sa, sc).await; }
            if let Some(el) = else_result { bind_outer_refs_in_expr(ctx, tx, el, orow, oscope, ctes, ectes, sa, sc).await; } }
            Expr::Function(f) => {
                if let FunctionArguments::List(l) = &mut f.args {
                    for arg in &mut l.args { if let FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) | FunctionArg::Named { arg: FunctionArgExpr::Expr(e), .. } = arg { bind_outer_refs_in_expr(ctx, tx, e, orow, oscope, ctes, ectes, sa, sc).await; } }
                }
                if let Some(flt) = &mut f.filter { bind_outer_refs_in_expr(ctx, tx, flt, orow, oscope, ctes, ectes, sa, sc).await; }
            }, _ => {} } }) }
#[allow(clippy::too_many_arguments)]
fn bind_outer_refs_in_set_expr<'a>(ctx: &'a ExecCtx<'a>, tx: Option<&'a Transaction>, body: &'a mut SetExpr, orow: &'a [Datum], oscope: &'a RowScope, ctes: &'a CteMap, ectes: &'a HashMap<String, HashSet<String>>, pa: &'a HashSet<String>, pc: &'a HashSet<String>) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
    Box::pin(async move { match body { SetExpr::Select(sel) => { let (mut aliases, mut cols) = (pa.clone(), pc.clone());
            aliases.extend(collect_select_aliases(sel));
            cols.extend(collect_set_expr_cols(ctx, tx, &SetExpr::Select(sel.clone()), ctes, ectes, 0).await); for twj in &mut sel.from {
            if let TableFactor::Derived { subquery, .. } = &mut twj.relation { bind_outer_refs_in_query(ctx, tx, subquery, orow, oscope, ctes, ectes, &aliases, &cols).await; }
            for j in &mut twj.joins {
            if let TableFactor::Derived { subquery, .. } = &mut j.relation { bind_outer_refs_in_query(ctx, tx, subquery, orow, oscope, ctes, ectes, &aliases, &cols).await; }
            if let JoinOperator::Inner(JoinConstraint::On(e)) | JoinOperator::Join(JoinConstraint::On(e)) | JoinOperator::CrossJoin(JoinConstraint::On(e)) | JoinOperator::LeftOuter(JoinConstraint::On(e)) | JoinOperator::Left(JoinConstraint::On(e)) | JoinOperator::RightOuter(JoinConstraint::On(e)) | JoinOperator::Right(JoinConstraint::On(e)) = &mut j.join_operator {
            bind_outer_refs_in_expr(ctx, tx, e, orow, oscope, ctes, ectes, &aliases, &cols).await; } } }
            if let Some(we) = &mut sel.selection { bind_outer_refs_in_expr(ctx, tx, we, orow, oscope, ctes, ectes, &aliases, &cols).await; }
            let mut group_cols = cols.clone();
            for item in &sel.projection {
                match item {
                    SelectItem::ExprWithAlias { alias, .. } => { group_cols.insert(ident_name(alias).to_ascii_lowercase()); }
                    SelectItem::ExprWithAliases { aliases: item_aliases, .. } => {
                        if let Some(a) = item_aliases.first() { group_cols.insert(ident_name(a).to_ascii_lowercase()); }
                    }
                    _ => {}
                }
            }
            if let Some(hv) = &mut sel.having { bind_outer_refs_in_expr(ctx, tx, hv, orow, oscope, ctes, ectes, &aliases, &group_cols).await; }
            if let GroupByExpr::Expressions(es, _) = &mut sel.group_by { for e in es { bind_outer_refs_in_expr(ctx, tx, e, orow, oscope, ctes, ectes, &aliases, &group_cols).await; } }
            for item in &mut sel.projection { if let SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } | SelectItem::ExprWithAliases { expr: e, .. } = item { bind_outer_refs_in_expr(ctx, tx, e, orow, oscope, ctes, ectes, &aliases, &cols).await; } }
            } SetExpr::Query(q) => bind_outer_refs_in_query(ctx, tx, q, orow, oscope, ctes, ectes, pa, pc).await,
            SetExpr::SetOperation { left, right, .. } => { bind_outer_refs_in_set_expr(ctx, tx, left, orow, oscope, ctes, ectes, pa, pc).await; bind_outer_refs_in_set_expr(ctx, tx, right, orow, oscope, ctes, ectes, pa, pc).await; }
            _ => {} } }) }
#[allow(clippy::too_many_arguments)]
fn bind_outer_refs_in_query<'a>(ctx: &'a ExecCtx<'a>, tx: Option<&'a Transaction>, query: &'a mut Query, orow: &'a [Datum], oscope: &'a RowScope, ctes: &'a CteMap, ectes: &'a HashMap<String, HashSet<String>>, pa: &'a HashSet<String>, pc: &'a HashSet<String>) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
    Box::pin(async move { let mut local_ctes = ectes.clone(); if let Some(with) = &mut query.with { for cte in &mut with.cte_tables {
            let cn = ident_name(&cte.alias.name).to_ascii_lowercase();
            if with.recursive {
                let pre_cc = if !cte.alias.columns.is_empty() {
                    cte.alias.columns.iter().map(|c| ident_name(&c.name).to_ascii_lowercase()).collect()
                } else if let SetExpr::SetOperation { left, .. } = &*cte.query.body {
                    let fake = Query { with: None, body: left.clone(), order_by: None, limit_clause: None, fetch: None, locks: Vec::new(), for_clause: None, settings: None, format_clause: None, pipe_operators: Vec::new() };
                    collect_query_output_cols(ctx, tx, &fake, ctes, &local_ctes, 0).await
                } else {
                    collect_query_output_cols(ctx, tx, &cte.query, ctes, &local_ctes, 0).await
                };
                local_ctes.insert(cn.clone(), pre_cc);
            }
            bind_outer_refs_in_query(ctx, tx, &mut cte.query, orow, oscope, ctes, &local_ctes, pa, pc).await;
            let cc = if !cte.alias.columns.is_empty() { cte.alias.columns.iter().map(|c| ident_name(&c.name).to_ascii_lowercase()).collect() } else { collect_query_output_cols(ctx, tx, &cte.query, ctes, &local_ctes, 0).await };
            local_ctes.insert(cn, cc); } }
        bind_outer_refs_in_set_expr(ctx, tx, &mut query.body, orow, oscope, ctes, &local_ctes, pa, pc).await; if query.order_by.is_some() {
            let (mut cols, mut aliases) = (pc.clone(), pa.clone());
            cols.extend(collect_query_output_cols(ctx, tx, query, ctes, &local_ctes, 0).await);
            cols.extend(collect_set_expr_cols(ctx, tx, &query.body, ctes, &local_ctes, 0).await);
            if let SetExpr::Select(sel) = &*query.body { aliases.extend(collect_select_aliases(sel)); }
            if let Some(ob) = &mut query.order_by && let OrderByKind::Expressions(es) = &mut ob.kind {
            for o in es { bind_outer_refs_in_expr(ctx, tx, &mut o.expr, orow, oscope, ctes, &local_ctes, &aliases, &cols).await; } } } }) }
fn materialize_subqueries_impl<'a>(ctx: &'a ExecCtx<'a>, tx: Option<&'a Transaction>, expr: Expr, outer: Option<(&'a [Datum], &'a RowScope)>, ctes: &'a CteMap, in_sets: &'a mut InSetScope) -> Pin<Box<dyn Future<Output = DbResult<Expr>> + Send + 'a>> {
    Box::pin(async move { let (empty_ctes, empty_set) = (HashMap::new(), HashSet::new()); match expr {
            Expr::In { expr: inner, target: InTarget::Subquery(mut sq), negated, .. } => {
            let inner = materialize_subqueries_impl(ctx, tx, *inner, outer, ctes, in_sets).await?;
            if outer.is_none() && let Some((fast_items, fast_coll_info)) = try_collect_simple_in_subquery(ctx, tx, &sq, ctes).await? { return Ok(make_in_set_expr(inner, in_sets.register_with_collation_info(fast_items, fast_coll_info), negated)); }
            if let Some((orow, oscope)) = outer { bind_outer_refs_in_query(ctx, tx, &mut sq, orow, oscope, ctes, &empty_ctes, &empty_set, &empty_set).await; }
            let qout = execute_query_ro_with_ctes(ctx, tx, *sq, ctes).await?;
            let sub_coll = qout.collations.first().copied().unwrap_or(Collation::Utf8mb4Bin);
            let sub_coerc = qout.coercibilities.first().copied().unwrap_or(Coercibility::Column);
            let items: Vec<Datum> = qout.out.rows.into_iter().map(|mut r| if r.is_empty() { Datum::Null } else { r.swap_remove(0) }).collect();
            Ok(make_in_set_expr(inner, in_sets.register_with_collation_info(items, (sub_coll, sub_coerc)), negated)) }
            Expr::In { expr: inner, target: InTarget::List(list), negated, global } => {
            let inner = Box::new(materialize_subqueries_impl(ctx, tx, *inner, outer, ctes, in_sets).await?);
            let mut nl = Vec::with_capacity(list.len());
            for item in list { nl.push(materialize_subqueries_impl(ctx, tx, item, outer, ctes, in_sets).await?); }
            Ok(Expr::In { expr: inner, target: InTarget::List(nl), negated, global }) } Expr::Exists { mut subquery, negated } => {
            if let Some((orow, oscope)) = outer { bind_outer_refs_in_query(ctx, tx, &mut subquery, orow, oscope, ctes, &empty_ctes, &empty_set, &empty_set).await; }
            let ex = !execute_query_ro_with_ctes(ctx, tx, *subquery, ctes).await?.out.rows.is_empty();
            Ok(Expr::Value(Value::Boolean(if negated { !ex } else { ex }).into())) } Expr::Subquery(mut sq) => {
            if let Some((orow, oscope)) = outer { bind_outer_refs_in_query(ctx, tx, &mut sq, orow, oscope, ctes, &empty_ctes, &empty_set, &empty_set).await; }
            let qout = execute_query_ro_with_ctes(ctx, tx, *sq, ctes).await?;
            let out = qout.out;
            if out.rows.len() > 1 { return Err(DbError::SemanticError("scalar subquery returned more than 1 row".into())); }
            let val = out.rows.first().and_then(|r| r.first()).unwrap_or(&Datum::Null);
            let out_col = qout.collations.first().copied().unwrap_or(Collation::Utf8mb4Bin);
            let out_coerc = qout.coercibilities.first().copied().unwrap_or(Coercibility::Column);
            let lit = datum_to_ast_expr(val);
            if matches!(val, Datum::String(_)) {
                if out_coerc == Coercibility::Explicit {
                    Ok(wrap_explicit_collation(lit, out_col))
                } else if out_col.is_case_insensitive() {
                    Ok(wrap_column_collation(lit, out_col))
                } else {
                    Ok(lit)
                }
            } else {
                Ok(lit)
            } }
            Expr::BinaryOp { left, op, right } => Ok(Expr::BinaryOp { left: Box::new(materialize_subqueries_impl(ctx, tx, *left, outer, ctes, in_sets).await?), op, right: Box::new(materialize_subqueries_impl(ctx, tx, *right, outer, ctes, in_sets).await?) }),
            Expr::Like { negated, any, expr: t, pattern: p, escape_char } => Ok(Expr::Like { negated, any, expr: Box::new(materialize_subqueries_impl(ctx, tx, *t, outer, ctes, in_sets).await?), pattern: Box::new(materialize_subqueries_impl(ctx, tx, *p, outer, ctes, in_sets).await?), escape_char }),
            Expr::ILike { negated, any, expr: t, pattern: p, escape_char } => Ok(Expr::ILike { negated, any, expr: Box::new(materialize_subqueries_impl(ctx, tx, *t, outer, ctes, in_sets).await?), pattern: Box::new(materialize_subqueries_impl(ctx, tx, *p, outer, ctes, in_sets).await?), escape_char }),
            Expr::Substring { expr: i, substring_from, substring_for, special, shorthand } => {
                let i = Box::new(materialize_subqueries_impl(ctx, tx, *i, outer, ctes, in_sets).await?);
                let substring_from = match substring_from { Some(f) => Some(Box::new(materialize_subqueries_impl(ctx, tx, *f, outer, ctes, in_sets).await?)), None => None };
                let substring_for = match substring_for { Some(l) => Some(Box::new(materialize_subqueries_impl(ctx, tx, *l, outer, ctes, in_sets).await?)), None => None };
                Ok(Expr::Substring { expr: i, substring_from, substring_for, special, shorthand })
            }
            Expr::Nested(i) => Ok(Expr::Nested(Box::new(materialize_subqueries_impl(ctx, tx, *i, outer, ctes, in_sets).await?))),
            Expr::UnaryOp { op, expr: i } => Ok(Expr::UnaryOp { op, expr: Box::new(materialize_subqueries_impl(ctx, tx, *i, outer, ctes, in_sets).await?) }),
            Expr::IsNull(i) => Ok(Expr::IsNull(Box::new(materialize_subqueries_impl(ctx, tx, *i, outer, ctes, in_sets).await?))),
            Expr::IsNotNull(i) => Ok(Expr::IsNotNull(Box::new(materialize_subqueries_impl(ctx, tx, *i, outer, ctes, in_sets).await?))),
            Expr::IsTrue(i) => Ok(Expr::IsTrue(Box::new(materialize_subqueries_impl(ctx, tx, *i, outer, ctes, in_sets).await?))),
            Expr::IsFalse(i) => Ok(Expr::IsFalse(Box::new(materialize_subqueries_impl(ctx, tx, *i, outer, ctes, in_sets).await?))),
            Expr::Collate { expr: i, collation } => Ok(Expr::Collate { expr: Box::new(materialize_subqueries_impl(ctx, tx, *i, outer, ctes, in_sets).await?), collation }),
            Expr::Cast { kind, expr: i, data_type, format } => Ok(Expr::Cast { kind, expr: Box::new(materialize_subqueries_impl(ctx, tx, *i, outer, ctes, in_sets).await?), data_type, format }),
            Expr::Floor { expr: i, field } => Ok(Expr::Floor { expr: Box::new(materialize_subqueries_impl(ctx, tx, *i, outer, ctes, in_sets).await?), field }),
            Expr::Ceil { expr: i, field } => Ok(Expr::Ceil { expr: Box::new(materialize_subqueries_impl(ctx, tx, *i, outer, ctes, in_sets).await?), field }),
            Expr::Trim { expr: i, trim_where, trim_what, trim_characters } => {
                let i = Box::new(materialize_subqueries_impl(ctx, tx, *i, outer, ctes, in_sets).await?);
                let trim_what = match trim_what { Some(w) => Some(Box::new(materialize_subqueries_impl(ctx, tx, *w, outer, ctes, in_sets).await?)), None => None };
                Ok(Expr::Trim { expr: i, trim_where, trim_what, trim_characters })
            }
            Expr::Between { expr: t, negated, low, high } => Ok(Expr::Between { expr: Box::new(materialize_subqueries_impl(ctx, tx, *t, outer, ctes, in_sets).await?), negated, low: Box::new(materialize_subqueries_impl(ctx, tx, *low, outer, ctes, in_sets).await?), high: Box::new(materialize_subqueries_impl(ctx, tx, *high, outer, ctes, in_sets).await?) }),
            Expr::Case { case_token, end_token, operand, conditions, else_result } => {
                let operand = match operand { Some(o) => Some(Box::new(materialize_subqueries_impl(ctx, tx, *o, outer, ctes, in_sets).await?)), None => None };
                let empty_scope = RowScope::default();
                let (eval_row, eval_scope, can_eval_now) = match outer {
                    Some((r, s)) => (r, s, true),
                    None => (&[][..], &empty_scope, false),
                };
                let op_eval = match operand.as_deref() {
                    Some(o) => match eval_expr(o, eval_row, eval_scope) {
                        Ok(v) => Some(Ok((v, expr_collation_info(o, eval_scope)))),
                        Err(e) if can_eval_now => return Err(e),
                        Err(_) => Some(Err(())),
                    },
                    None => None,
                };
                if !matches!(op_eval, Some(Err(()))) {
                    let mut short_circuited = true;
                    let mut nc = Vec::with_capacity(conditions.len());
                    for mut cw in conditions {
                        cw.condition = materialize_subqueries_impl(ctx, tx, cw.condition, outer, ctes, in_sets).await?;
                        if short_circuited {
                            match eval_expr(&cw.condition, eval_row, eval_scope) {
                                Ok(cond_v) => {
                                    let matched = match &op_eval {
                                        Some(Ok((ov, ocol))) => !ov.is_null() && !cond_v.is_null()
                                            && cmp_datum_collation(ov, &cond_v, combine_collation_info(*ocol, expr_collation_info(&cw.condition, eval_scope)).0) == Ordering::Equal,
                                        None => cond_v.as_bool() == Some(true),
                                        Some(Err(())) => false,
                                    };
                                    if matched {
                                        return materialize_subqueries_impl(ctx, tx, cw.result, outer, ctes, in_sets).await;
                                    }
                                }
                                Err(e) if can_eval_now => return Err(e),
                                Err(_) => {
                                    short_circuited = false;
                                    cw.result = materialize_subqueries_impl(ctx, tx, cw.result, outer, ctes, in_sets).await?;
                                }
                            }
                        } else {
                            cw.result = materialize_subqueries_impl(ctx, tx, cw.result, outer, ctes, in_sets).await?;
                        }
                        nc.push(cw);
                    }
                    if short_circuited {
                        return match else_result {
                            Some(e) => materialize_subqueries_impl(ctx, tx, *e, outer, ctes, in_sets).await,
                            None => Ok(Expr::Value(Value::Null.into())),
                        };
                    }
                    let else_result = match else_result { Some(e) => Some(Box::new(materialize_subqueries_impl(ctx, tx, *e, outer, ctes, in_sets).await?)), None => None };
                    Ok(Expr::Case { case_token, end_token, operand, conditions: nc, else_result })
                } else {
                    let mut nc = Vec::with_capacity(conditions.len());
                    for mut cw in conditions {
                        cw.condition = materialize_subqueries_impl(ctx, tx, cw.condition, outer, ctes, in_sets).await?;
                        cw.result = materialize_subqueries_impl(ctx, tx, cw.result, outer, ctes, in_sets).await?;
                        nc.push(cw);
                    }
                    let else_result = match else_result { Some(e) => Some(Box::new(materialize_subqueries_impl(ctx, tx, *e, outer, ctes, in_sets).await?)), None => None };
                    Ok(Expr::Case { case_token, end_token, operand, conditions: nc, else_result })
                }
            } Expr::Function(mut f) => {
            let fname = object_name_last(&f.name).to_ascii_uppercase();
            if f.over.is_none() && f.filter.is_none() && matches!(fname.as_str(), "IF" | "COALESCE" | "IFNULL")
                && let FunctionArguments::List(ref mut list) = f.args
                && list.args.iter().all(|a| matches!(a, FunctionArg::Unnamed(FunctionArgExpr::Expr(_))))
            {
                let empty_scope = RowScope::default();
                let (eval_row, eval_scope, can_eval_now) = match outer {
                    Some((r, s)) => (r, s, true),
                    None => (&[][..], &empty_scope, false),
                };
                if fname == "IF" && list.args.len() == 3 {
                    let mut raw_args: Vec<Expr> = std::mem::take(&mut list.args).into_iter().map(|a| match a {
                        FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => e,
                        _ => unreachable!(),
                    }).collect();
                    let then_e = raw_args.remove(1);
                    let else_e = raw_args.remove(1);
                    let cond_e = materialize_subqueries_impl(ctx, tx, raw_args.remove(0), outer, ctes, in_sets).await?;
                    match eval_expr(&cond_e, eval_row, eval_scope) {
                        Ok(cv) => {
                            return materialize_subqueries_impl(ctx, tx, if cv.as_bool() == Some(true) { then_e } else { else_e }, outer, ctes, in_sets).await;
                        }
                        Err(e) if can_eval_now => return Err(e),
                        Err(_) => {
                            let t_mat = materialize_subqueries_impl(ctx, tx, then_e, outer, ctes, in_sets).await?;
                            let e_mat = materialize_subqueries_impl(ctx, tx, else_e, outer, ctes, in_sets).await?;
                            list.args = vec![
                                FunctionArg::Unnamed(FunctionArgExpr::Expr(cond_e)),
                                FunctionArg::Unnamed(FunctionArgExpr::Expr(t_mat)),
                                FunctionArg::Unnamed(FunctionArgExpr::Expr(e_mat)),
                            ];
                            return Ok(Expr::Function(f));
                        }
                    }
                } else if matches!(fname.as_str(), "COALESCE" | "IFNULL") && !list.args.is_empty() {
                    let raw_args: Vec<Expr> = std::mem::take(&mut list.args).into_iter().map(|a| match a {
                        FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => e,
                        _ => unreachable!(),
                    }).collect();
                    let mut kept = Vec::with_capacity(raw_args.len());
                    let mut short_circuited = true;
                    for a in raw_args {
                        let mat = materialize_subqueries_impl(ctx, tx, a, outer, ctes, in_sets).await?;
                        if short_circuited {
                            match eval_expr(&mat, eval_row, eval_scope) {
                                Ok(v) => {
                                    if !v.is_null() {
                                        let lit = datum_to_ast_expr(&v);
                                        let (col, coerc) = expr_collation_info(&mat, eval_scope);
                                        return Ok(if matches!(v, Datum::String(_)) {
                                            if coerc == Coercibility::Explicit { wrap_explicit_collation(lit, col) }
                                            else if col.is_case_insensitive() { wrap_column_collation(lit, col) }
                                            else { lit }
                                        } else { lit });
                                    }
                                }
                                Err(e) if can_eval_now => return Err(e),
                                Err(_) => {
                                    short_circuited = false;
                                    kept.push(FunctionArg::Unnamed(FunctionArgExpr::Expr(mat)));
                                }
                            }
                        } else {
                            kept.push(FunctionArg::Unnamed(FunctionArgExpr::Expr(mat)));
                        }
                    }
                    if short_circuited {
                        return Ok(Expr::Value(Value::Null.into()));
                    }
                    list.args = kept;
                    return Ok(Expr::Function(f));
                }
            }
            if let FunctionArguments::List(ref mut list) = f.args {
            for a in &mut list.args { if let FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) | FunctionArg::Named { arg: FunctionArgExpr::Expr(e), .. } = a { let orig = std::mem::replace(e, Expr::Value(Value::Null.into())); *e = materialize_subqueries_impl(ctx, tx, orig, outer, ctes, in_sets).await?; } }
            }
            if let Some(flt) = f.filter.take() {
                f.filter = Some(Box::new(materialize_subqueries_impl(ctx, tx, *flt, outer, ctes, in_sets).await?));
            }
            if let Some(WindowType::WindowSpec(ref mut spec)) = f.over {
                for e in &mut spec.partition_by {
                    let orig = std::mem::replace(e, Expr::Value(Value::Null.into()));
                    *e = materialize_subqueries_impl(ctx, tx, orig, outer, ctes, in_sets).await?;
                }
                for o in &mut spec.order_by {
                    let orig = std::mem::replace(&mut o.expr, Expr::Value(Value::Null.into()));
                    o.expr = materialize_subqueries_impl(ctx, tx, orig, outer, ctes, in_sets).await?;
                }
            }
            Ok(Expr::Function(f)) } other => Ok(other), } }) }
async fn try_collect_simple_in_subquery(ctx: &ExecCtx<'_>, tx: Option<&Transaction>, sq: &Query, ctes: &CteMap) -> DbResult<Option<(Vec<Datum>, (Collation, Coercibility))>> {
    if sq.with.is_some() || sq.order_by.is_some() || sq.limit_clause.is_some() || sq.fetch.is_some() || !sq.locks.is_empty() || tx.is_some_and(|t| !t.write_buffer.is_empty()) { return Ok(None); }
    let SetExpr::Select(sel) = &*sq.body else { return Ok(None); };
    if sel.projection.len() != 1 || sel.from.len() != 1 || !sel.from[0].joins.is_empty() || sel.having.is_some() || sel.qualify.is_some() || sel.top.is_some() || sel.prewhere.is_some() || !sel.named_window.is_empty() || !matches!(sel.group_by, GroupByExpr::Expressions(ref e, ref mods) if e.is_empty() && mods.is_empty()) || has_aggregate_in_projection(&sel.projection) || projection_has_window(&sel.projection) { return Ok(None); }
    let TableFactor::Table { name, alias, .. } = &sel.from[0].relation else { return Ok(None); };
    if is_info_schema_name(ctx, name).is_some() { return Ok(None); }
    let (eff_db, tn) = resolve_db_and_table(ctx.database, name)?;
    let alias_name = alias.as_ref().map(|a| ident_name(&a.name));
    if name.0.len() == 1 && ctes.contains_key(&tn.to_ascii_lowercase()) { return Ok(None); }
    ctx.tenant.check_privilege(&eff_db, Some(&tn), Privilege::Select)?;
    let Some(schema) = ctx.catalog.get_table_arc_at(ctx.tenant.tenant_id, &eff_db, &tn, tx, ctx.catalog_lsn(tx)).await? else { return Ok(None); };
    if schema.columns.iter().any(|c| c.generated.as_ref().is_some_and(|g| !g.stored)) { return Ok(None); }
    let (eff_rel, scope) = (alias_name.as_deref().unwrap_or(&schema.name), table_scope(&schema, alias_name.as_deref()));
    let (SelectItem::UnnamedExpr(proj_expr) | SelectItem::ExprWithAlias { expr: proj_expr, .. } | SelectItem::ExprWithAliases { expr: proj_expr, .. }) = &sel.projection[0] else { return Ok(None); };
    let Some(proj_ci) = try_resolve_col(proj_expr, &scope) else { return Ok(None); };
    let proj_coll = expr_collation_info(proj_expr, &scope);
    if sel.selection.as_ref().is_some_and(expr_has_subquery) || !matches!(choose_access_path_for(&schema, Some(eff_rel), sel.selection.as_ref()), AccessPath::TableScan) { return Ok(None); }
    let fast_pred = match &sel.selection { Some(we) => Some(match CompiledPred::try_compile(we, &scope) { Some(fp) => fp, None => return Ok(None) }), None => None };
    let mut refs = vec![proj_expr]; if let Some(we) = &sel.selection { refs.push(we); }
    let mask = collect_referenced_col_ids(&schema, &refs, false).map(|ids| schema.columns.iter().map(|c| ids.contains(&c.col_id)).collect::<Vec<_>>());
    let pfx = encode_table_row_prefix(ctx.tenant.tenant_id, schema.table_id);
    let (scan_ts, max_scan, col_len) = (resolve_scan_ts(ctx, tx, false), ctx.tenant.quota.max_scan_rows as usize, schema.columns.len());
    let (mut items, mut scanned, mut hit_blob) = (Vec::with_capacity(128), 0usize, false);
    let (mut s_row, mut s_blobs) = (Vec::with_capacity(col_len), Vec::<(usize, BlobRef)>::new());
    match ctx.scoped.try_visit_memtable_puts(&pfx, &prefix_end(&pfx).unwrap(), scan_ts, &mut |_uk, v| { scanned += 1;
        if scanned & 63 == 0 { ctx.check_timeout()?; }
        if scanned > max_scan { return Err(DbError::QueryLimitExceeded(format!("scan exceeded max_scan_rows ({max_scan})"))); }
        decode_row_into(v, col_len, mask.as_deref(), &mut s_row, &mut s_blobs)?;
        if !s_blobs.is_empty() && s_blobs.iter().any(|&(idx, _)| mask.as_deref().is_none_or(|m| m.get(idx).copied().unwrap_or(false))) { hit_blob = true; return Ok(false); }
        if fast_pred.as_ref().map_or(Ok(true), |fp| fp.eval(&s_row))? {
            let val = std::mem::replace(&mut s_row[proj_ci], Datum::Null);
            ctx.charge_mem(32 + match &val { Datum::String(s) => s.len() as u64, Datum::Bytes(b) => b.len() as u64, _ => 0 })?;
            items.push(val);
        }
        Ok(true) }) { Some(res) => { res?; Ok((!hit_blob).then_some((items, proj_coll))) } None => Ok(None) } }
async fn execute_query_ro_with_ctes(ctx: &ExecCtx<'_>, tx: Option<&Transaction>, query: Query, ctes: &CteMap) -> DbResult<QueryOut> {
    if !query.locks.is_empty() { return Err(DbError::Unsupported("locking clause FOR UPDATE/FOR SHARE is not allowed in subqueries, views, or derived tables".into())); }
    let mut temp = tx.map(snapshot_tx_for_dml);
    let res = execute_query_with_ctes(ctx, temp.as_mut(), query, ctes).await;
    if let (Some(orig), Some(t)) = (tx, temp.as_ref()) { orig.observe_read_ts(t.max_observed_read_ts()); }
    res }
fn eval_strict_limit(e: &Expr, what: &str) -> DbResult<usize> {
    if expr_has_subquery(e) {
        return Err(DbError::SemanticError(format!("{what} cannot contain a subquery")));
    }
    let v = eval_expr(e, &[], &RowScope::default())?;
    match v {
        Datum::Int64(i) => {
            if i < 0 { return Err(DbError::SemanticError(format!("{what} cannot be negative"))); }
            Ok(i as usize)
        }
        Datum::Decimal(d) if d.fract().is_zero() => {
            if d.is_sign_negative() { return Err(DbError::SemanticError(format!("{what} cannot be negative"))); }
            Ok(d.to_u128().map_or(usize::MAX, |u| usize::try_from(u).unwrap_or(usize::MAX)))
        }
        _ => Err(DbError::SemanticError(format!("{what} must be a non-negative integer"))),
    }
}
fn parse_limit_offset(q: &Query) -> DbResult<(usize, Option<usize>)> {
    let (offset, mut limit) = match &q.limit_clause {
        Some(LimitClause::LimitOffset { limit, offset, .. }) => (
            match offset { Some(o) => eval_strict_limit(&o.value, "OFFSET")?, None => 0 },
            match limit { Some(l) => Some(eval_strict_limit(l, "LIMIT")?), None => None },
        ),
        Some(LimitClause::OffsetCommaLimit { offset, limit }) => (
            eval_strict_limit(offset, "OFFSET")?,
            Some(eval_strict_limit(limit, "LIMIT")?),
        ),
        None => (0, None),
    };
    if let Some(fetch) = &q.fetch {
        if fetch.with_ties || fetch.percent {
            return Err(DbError::Unsupported("FETCH ... WITH TIES / PERCENT is not supported".into()));
        }
        let fn_n = match &fetch.quantity { Some(e) => eval_strict_limit(e, "FETCH")?, None => 1 };
        limit = Some(limit.map_or(fn_n, |l| l.min(fn_n)));
    }
    Ok((offset, limit)) }
fn extract_table_name_and_alias(f: &TableFactor) -> DbResult<(String, Option<String>)> {
    match f { TableFactor::Table { name, alias, .. } => Ok((object_name_last(name), alias.as_ref().map(|a| ident_name(&a.name)))), o => Err(DbError::Unsupported(format!("expected table reference, got {o}"))) }
    }
fn assignment_col_name(t: &AssignmentTarget) -> DbResult<String> { match t { AssignmentTarget::ColumnName(o) => Ok(object_name_last(o)), o => Err(DbError::Unsupported(format!("assignment target {o}"))) } }
fn assignment_col_table_checked(t: &AssignmentTarget, eff_rel: &str) -> DbResult<String> { match t {
        AssignmentTarget::ColumnName(o) => if o.0.len() == 2 && !o.0[0].to_string().trim_matches('`').eq_ignore_ascii_case(eff_rel) { Err(DbError::ColumnNotFound(o.to_string())) } else { Ok(object_name_last(o)) },
        o => Err(DbError::Unsupported(format!("assignment target {o}"))), } }
fn infer_expr_name(e: &Expr) -> String { match e { Expr::Identifier(id) => id.value.clone(), Expr::CompoundIdentifier(ids) => ids.last().map_or_else(|| e.to_string(), |i| i.value.clone()), o => o.to_string() } }
fn collect_select_ref_exprs<'a>(sel: &'a Select, ob: Option<&'a OrderBy>) -> (bool, Vec<&'a Expr>) {
    let (mut star, mut exprs) = (false, Vec::new());
    for it in &sel.projection { match it { SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _) => star = true, SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } | SelectItem::ExprWithAliases { expr: e, .. } => exprs.push(e) } }
    for twj in &sel.from { for j in &twj.joins {
            if let JoinOperator::Inner(JoinConstraint::On(e)) | JoinOperator::Join(JoinConstraint::On(e)) | JoinOperator::CrossJoin(JoinConstraint::On(e)) | JoinOperator::LeftOuter(JoinConstraint::On(e)) | JoinOperator::Left(JoinConstraint::On(e)) | JoinOperator::RightOuter(JoinConstraint::On(e)) | JoinOperator::Right(JoinConstraint::On(e)) = &j.join_operator { exprs.push(e); }
            } }
    if let Some(we) = &sel.selection { exprs.push(we); }
    if let GroupByExpr::Expressions(ge, _) = &sel.group_by { exprs.extend(ge.iter()); }
    if let Some(hv) = &sel.having { exprs.push(hv); }
    if let Some(ob) = ob && let OrderByKind::Expressions(oes) = &ob.kind { exprs.extend(oes.iter().map(|o| &o.expr)); } (star, exprs) }
