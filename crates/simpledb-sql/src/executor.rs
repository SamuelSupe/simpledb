use crate::cbo::{
    AutoAnalyzeTracker, PhysicalJoinKind, choose_access_path_cbo, choose_physical_join,
    compute_table_stats_storage, estimate_filter_selectivity,
};
use crate::constraints::{
    check_table_constraints, enforce_parent_foreign_keys, enforce_parent_foreign_keys_batch,
    enforce_parent_foreign_keys_delete_batch, validate_child_foreign_keys,
    validate_fk_for_existing_rows_batched,
};
use crate::expr::{
    Coercibility, ColumnBinding, CompiledPred, EqKey, InSetScope, RowScope, bind_params,
    cmp_datum_collation, combine_collation_info, datum_to_ast_expr, datum_to_jsonb_value,
    eval_binary_datum, eval_expr, eval_predicate, expr_collation, expr_collation_info,
    expr_contains_agg, expr_has_subquery, expr_visit_no_subquery_mut, fn_arg_exprs, ident_name,
    is_agg_fn_name, is_deterministic_expr, make_in_set_expr, normalize_datum_for_collation,
    object_name_last, parse_in_set_call, sql_type_to_data_type, try_resolve_col,
    wrap_column_collation, wrap_explicit_collation,
};
use crate::info_schema::{
    col_key_and_extra, execute_show_indexes, execute_show_status, execute_show_table_status,
    execute_show_triggers, execute_show_variables, extract_show_like_pattern,
    load_information_schema_table, match_show_like, simple_out as simple_rows_out,
};
use crate::parser::{ExtendedCommand, parse_mysql_sql};
use crate::planner::{
    AccessPath, InvertedPred, RangeBound, choose_access_path, choose_access_path_for,
    collect_and_conjuncts as collect_top_and_conjuncts, collect_referenced_col_ids,
    exact_eq_cast_for_collation, explicit_collation_conflicts, extract_json_path_ref,
    unique_btree_null_complete,
};
use crate::qos::{QueryQos, approx_row_bytes};
use crate::row_io::{
    BlobReadMode, apply_row_update, backfill_index, build_index_def, cast_column,
    decode_row_from_cells, decode_row_with_mask, decode_row_with_pruning, delete_row_and_indexes,
    encode_table_pk_suffix, find_all_unique_conflict_pks, find_unique_conflict_pk,
    generated_col_eval_order, parse_inverted_index_options, parse_single_expr,
    populate_generated_columns, table_scope, write_row_and_indexes, write_row_and_indexes_with_epk,
};
use crate::triggers::{fire_triggers, validate_trigger_statements};
use crate::unnest::{
    CorrEq, ScalarAggKind, ScalarProjKind, UnnestSpec, apply_exists_unnest, apply_in_unnest,
    apply_scalar_agg_cmp_unnest, build_scalar_proj_map, has_json_corr_values, lookup_scalar_proj,
    try_plan_scalar_proj_unnest, try_plan_where_unnest,
};
use crate::window::{evaluate_windows, expr_has_window, projection_has_window};
use bytes::{Bytes, BytesMut};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use simpledb_catalog::{
    CatalogManager, CheckConstraintDef, ColumnDef, ForeignKeyDef, GeneratedColumnDef, IndexDef,
    IndexKind, IndexState, ReferentialAction, TableSchema, TableStats, TenantRegistry,
    TriggerEvent, TriggerSchema, TriggerTiming, ViewSchema,
};
use simpledb_common::codec::{
    BlobRef, StoredCell, decode_datum_memcomparable, decode_row_cells_bytes, decode_row_into,
    encode_blob_key, encode_canonical_json_val, encode_datum_memcomparable, encode_index_prefix,
    encode_inverted_index_prefix, encode_inverted_path_prefix, encode_inverted_val_prefix,
    encode_jpath_prefix, encode_pk_suffix, encode_row_cells, encode_row_key,
    encode_row_key_from_pk_bytes, encode_table_all_data_prefix, encode_table_db_prefix,
    encode_table_key, encode_table_row_prefix, extract_int_cols_from_row,
    extract_pk_from_inverted_key, prefix_end,
};
use simpledb_common::jsonb::Jsonb;
use simpledb_common::{
    Collation, ColumnMeta, DataType, Datum, DbError, DbResult, IsolationLevel, Lsn, Privilege, Row,
    TableId, TenantContext, dec_json, enc_json,
};
use simpledb_storage::{StorageEngine, TenantScopedStorage};
use simpledb_txn::{LockManager, LockMode, Transaction};
use sqlparser::ast::{
    AlterColumnOperation, AlterIndexOperation, AlterTableOperation, Analyze, Assignment,
    AssignmentTarget, BinaryOperator, ColumnOption, CreateIndex, CreateTable, Delete, Distinct,
    DuplicateTreatment, Expr, FromTable, FunctionArg, FunctionArgExpr, FunctionArguments,
    GroupByExpr, Ident, InTarget, Insert, Join, JoinConstraint, JoinOperator, LimitClause,
    LockType, MySQLColumnPosition, ObjectName, ObjectType, OnInsert, OrderBy, OrderByExpr,
    OrderByKind, OrderBySort, Query, RenameTableNameKind, Select, SelectItem,
    SelectItemQualifiedWildcardKind, SetExpr, SetOperator, SetQuantifier, ShowCreateObject,
    Statement, TableConstraint, TableFactor, TableObject, TableWithJoins,
    TriggerEvent as AstTriggerEvent, TriggerPeriod, Use, Value, visit_expressions,
    visit_expressions_mut,
};
use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::future::Future;
use std::ops::ControlFlow;
use std::pin::Pin;
use std::sync::Arc;
type CteMap = HashMap<String, Arc<(Vec<ColumnMeta>, Vec<Collation>, Vec<Row>)>>;
const MAX_RECURSIVE_CTE_ITERS: usize = 1000;
const MAX_VIEW_DEPTH: usize = 16;
const INLJ_MAX_DRIVING_ROWS: usize = 256;
#[derive(Debug, Clone)]
pub struct ExecutionOutput {
    pub columns: Vec<ColumnMeta>,
    pub rows: Vec<Row>,
    pub rows_affected: u64,
    pub last_insert_id: Option<u64>,
    pub lsn: Lsn,
    pub new_database: Option<String>,
    pub executed_ddl: bool,
    /// One output per statement for a SQL script. Empty for a single statement.
    pub results: Vec<ExecutionOutput>,
}
impl ExecutionOutput {
    pub fn empty_ok(lsn: Lsn) -> Self {
        Self {
            columns: Vec::new(),
            rows: Vec::new(),
            rows_affected: 0,
            last_insert_id: None,
            lsn,
            new_database: None,
            executed_ddl: false,
            results: Vec::new(),
        }
    }
    pub fn affected(rows_affected: u64, last_insert_id: Option<u64>, lsn: Lsn) -> Self {
        Self {
            columns: Vec::new(),
            rows: Vec::new(),
            rows_affected,
            last_insert_id,
            lsn,
            new_database: None,
            executed_ddl: false,
            results: Vec::new(),
        }
    }
}
pub(crate) fn resolve_db_and_table<'a>(
    default_db: &'a str,
    obj: &ObjectName,
) -> DbResult<(Cow<'a, str>, String)> {
    match obj.0.len() {
        0 => Err(DbError::SyntaxError("empty object name".into())),
        1 => Ok((Cow::Borrowed(default_db), object_name_last(obj))),
        2 => Ok((
            Cow::Owned(
                obj.0[0]
                    .to_string()
                    .trim_matches('`')
                    .trim_matches('"')
                    .into(),
            ),
            obj.0[1]
                .to_string()
                .trim_matches('`')
                .trim_matches('"')
                .into(),
        )),
        _ => Err(DbError::Unsupported(format!(
            "unsupported multi-part object name '{obj}'"
        ))),
    }
}
fn extract_db_table_and_alias<'a>(
    default_db: &'a str,
    f: &TableFactor,
) -> DbResult<(Cow<'a, str>, String, Option<String>)> {
    match f {
        TableFactor::Table { name, alias, .. } => {
            let (db, tn) = resolve_db_and_table(default_db, name)?;
            Ok((db, tn, alias.as_ref().map(|a| ident_name(&a.name))))
        }
        o => Err(DbError::Unsupported(format!(
            "expected table reference, got {o}"
        ))),
    }
}
static VIEW_AST_CACHE: std::sync::LazyLock<moka::sync::Cache<String, Arc<Query>>> =
    std::sync::LazyLock::new(|| moka::sync::Cache::new(512));

fn parse_view_query_cached(view_name: &str, sql: &str) -> DbResult<Arc<Query>> {
    if let Some(q) = VIEW_AST_CACHE.get(sql) {
        return Ok(q);
    }
    let Some(Statement::Query(vq)) = parse_mysql_sql(sql)?.statements.into_iter().next() else {
        return Err(DbError::Corruption(format!(
            "view '{view_name}' has invalid SQL"
        )));
    };
    let arc = Arc::new(*vq);
    VIEW_AST_CACHE.insert(sql.to_owned(), arc.clone());
    Ok(arc)
}

#[inline]
fn reject_generated_write(schema: &TableSchema, ci: usize) -> DbResult<()> {
    // BUG-133: Reject writes to generated columns AND hidden implicit `_rowid` columns so
    // UPDATE/INSERT/triggers can never relocate implicit PKs behind the auto-increment sequence.
    if schema.has_implicit_rowid && schema.columns[ci].name.eq_ignore_ascii_case("_rowid") {
        return Err(DbError::SemanticError(format!(
            "cannot modify implicit '_rowid' column in table '{}'",
            schema.name
        )));
    }
    if schema.columns[ci].generated.is_some() {
        return Err(DbError::SemanticError(format!(
            "the value specified for generated column '{}' in table '{}' is not allowed",
            schema.columns[ci].name, schema.name
        )));
    }
    Ok(())
}

struct QueryOut {
    out: ExecutionOutput,
    collations: Vec<Collation>,
    coercibilities: Vec<Coercibility>,
}
#[derive(Clone, Copy)]
pub struct ExecCtx<'a> {
    pub engine: &'a Arc<dyn StorageEngine>,
    pub scoped: &'a TenantScopedStorage,
    pub lock_mgr: &'a LockManager,
    pub catalog: &'a Arc<CatalogManager>,
    pub tenants: &'a TenantRegistry,
    pub tenant: &'a TenantContext,
    pub database: &'a str,
    pub snapshot_lsn: Lsn,
    pub is_as_of: bool,
    pub blob_inline_threshold: usize,
    pub inverted_index_hint: bool,
    pub view_depth: usize,
    pub trigger_depth: usize,
    pub qos: &'a QueryQos,
    pub auto_analyze: Option<&'a Arc<AutoAnalyzeTracker>>,
}
impl ExecCtx<'_> {
    #[inline]
    pub(crate) fn catalog_as_of(&self) -> Option<Lsn> {
        self.is_as_of.then_some(self.snapshot_lsn)
    }
    #[inline]
    pub(crate) fn catalog_lsn(&self, tx: Option<&Transaction>) -> Option<Lsn> {
        (self.is_as_of || tx.is_none()).then_some(self.snapshot_lsn)
    }
    #[inline]
    pub(crate) fn check_timeout(&self) -> DbResult<()> {
        self.qos.check_deadline()
    }
    #[inline]
    pub(crate) fn charge_mem(&self, bytes: u64) -> DbResult<()> {
        self.qos.try_alloc(bytes)
    }
    #[inline]
    pub(crate) fn notify_table_write(&self, schema: &Arc<TableSchema>, rows_delta: u64) {
        if let Some(aa) = self.auto_analyze {
            aa.record_write_and_maybe_spawn(
                self.engine.clone(),
                self.catalog.clone(),
                self.tenant.tenant_id,
                self.database,
                schema.clone(),
                rows_delta,
            );
        }
    }
}
fn simple_col_for_rel(e: &Expr, eff_rel: &str) -> Option<String> {
    match e {
        Expr::Identifier(id) => Some(id.value.clone()),
        Expr::CompoundIdentifier(ids)
            if ids.len() == 2 && ids[0].value.eq_ignore_ascii_case(eff_rel) =>
        {
            Some(ids[1].value.clone())
        }
        Expr::Nested(i) => simple_col_for_rel(i, eff_rel),
        _ => None,
    }
}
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
async fn allocate_auto_increment(
    ctx: &ExecCtx<'_>,
    tx: &mut Transaction,
    table: TableId,
    explicit: Option<u64>,
) -> DbResult<u64> {
    if let Some(value) = ctx
        .catalog
        .advance_reset_sequence(tx, ctx.lock_mgr, table, explicit)
        .await?
    {
        return Ok(value);
    }
    ctx.catalog
        .next_auto_increment(ctx.tenant.tenant_id, table, explicit)
        .await
}
async fn assign_auto_inc_col(
    ctx: &ExecCtx<'_>,
    tx: &mut Transaction,
    table_id: u32,
    col: &ColumnDef,
    slot: &mut Datum,
    ids: &mut InsertIds,
) -> DbResult<()> {
    if slot.is_null() {
        let next = allocate_auto_increment(ctx, tx, table_id, None).await?;
        *slot = Datum::UInt64(next).cast_to(&col.data_type)?;
        ids.first_generated.get_or_insert(next);
    } else if let Some(explicit) = slot.as_decimal().and_then(|d| d.to_u64())
        && explicit > 0
    {
        allocate_auto_increment(ctx, tx, table_id, Some(explicit)).await?;
        ids.last_explicit = Some(explicit);
    }
    Ok(())
}
#[inline]
fn row_key(ctx: &ExecCtx<'_>, table_id: TableId, epk: &[u8]) -> Bytes {
    encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, table_id, epk)
}
#[inline]
fn check_scan_limit(n: usize, max_scan: usize) -> DbResult<()> {
    if n > max_scan {
        Err(DbError::QueryLimitExceeded(format!(
            "scan exceeded max_scan_rows ({max_scan})"
        )))
    } else {
        Ok(())
    }
}
#[inline]
fn table_col_types(s: &TableSchema) -> Vec<DataType> {
    s.columns.iter().map(|c| c.data_type.clone()).collect()
}
#[inline]
fn eval_opt_pred(
    fp: Option<&CompiledPred>,
    we: Option<&Expr>,
    r: &Row,
    sc: &RowScope,
) -> DbResult<bool> {
    match (fp, we) {
        (Some(p), _) => p.eval(r),
        (None, Some(w)) => eval_predicate(w, r, sc),
        _ => Ok(true),
    }
}
async fn scan_prefix_latest(
    ctx: &ExecCtx<'_>,
    tx: &Transaction,
    pfx: &[u8],
) -> DbResult<Vec<(Bytes, Bytes)>> {
    tx.scan_at(
        ctx.scoped,
        pfx,
        &prefix_end(pfx).unwrap(),
        ctx.engine.visible_lsn(),
    )
    .await
}
async fn decode_cells_and_row(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    schema: &TableSchema,
    epk: &[u8],
    raw: &Bytes,
) -> DbResult<(Vec<StoredCell>, Row)> {
    let cells = decode_row_cells_bytes(raw)?;
    let row = decode_row_from_cells(ctx, tx, schema, epk, &cells, None, true).await?;
    Ok((cells, row))
}
fn wrap_body_query(body: Box<SetExpr>) -> Query {
    Query {
        with: None,
        body,
        order_by: None,
        limit_clause: None,
        fetch: None,
        locks: Vec::new(),
        for_clause: None,
        settings: None,
        format_clause: None,
        pipe_operators: Vec::new(),
    }
}
fn select_item_expr(item: &SelectItem) -> Option<&Expr> {
    match item {
        SelectItem::UnnamedExpr(e)
        | SelectItem::ExprWithAlias { expr: e, .. }
        | SelectItem::ExprWithAliases { expr: e, .. } => Some(e),
        _ => None,
    }
}
fn select_item_expr_mut(item: &mut SelectItem) -> Option<&mut Expr> {
    match item {
        SelectItem::UnnamedExpr(e)
        | SelectItem::ExprWithAlias { expr: e, .. }
        | SelectItem::ExprWithAliases { expr: e, .. } => Some(e),
        _ => None,
    }
}
fn select_item_name(item: &SelectItem) -> Option<String> {
    match item {
        SelectItem::UnnamedExpr(e) => Some(infer_expr_name(e)),
        SelectItem::ExprWithAlias { alias, .. } => Some(ident_name(alias)),
        SelectItem::ExprWithAliases { aliases, expr } => Some(
            aliases
                .first()
                .map(ident_name)
                .unwrap_or_else(|| infer_expr_name(expr)),
        ),
        _ => None,
    }
}
async fn resolve_base_table(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    factor: &TableFactor,
    ctes: &CteMap,
    check_priv: bool,
) -> DbResult<Option<(Arc<TableSchema>, Option<String>, String)>> {
    let TableFactor::Table { name, alias, .. } = factor else {
        return Ok(None);
    };
    if is_info_schema_name(ctx, name).is_some() {
        return Ok(None);
    }
    let (eff_db, tn) = resolve_db_and_table(ctx.database, name)?;
    if name.0.len() == 1 && ctes.contains_key(&tn.to_ascii_lowercase()) {
        return Ok(None);
    }
    if check_priv {
        ctx.tenant
            .check_privilege(&eff_db, Some(&tn), Privilege::Select)?;
    }
    let Some(s) = ctx
        .catalog
        .get_table_arc_at(ctx.tenant.tenant_id, &eff_db, &tn, tx, ctx.catalog_lsn(tx))
        .await?
    else {
        return Ok(None);
    };
    Ok(Some((s, alias.as_ref().map(|a| ident_name(&a.name)), tn)))
}
fn check_tenant_quota(ctx: &ExecCtx<'_>) -> DbResult<()> {
    if ctx.tenants.approx_storage_bytes(ctx.tenant.tenant_id) >= ctx.tenant.quota.max_storage_bytes
    {
        return Err(DbError::StorageQuotaExceeded(format!(
            "tenant '{}' exceeded storage quota {}",
            ctx.tenant.tenant_slug, ctx.tenant.quota.max_storage_bytes
        )));
    }
    Ok(())
}
fn check_not_null(schema: &TableSchema, row: &Row) -> DbResult<()> {
    for (i, c) in schema.columns.iter().enumerate() {
        if !c.nullable && row[i].is_null() {
            return Err(DbError::NotNullViolation(c.name.clone()));
        }
    }
    Ok(())
}
fn map_ref_action(act: Option<sqlparser::ast::ReferentialAction>) -> ReferentialAction {
    match act {
        Some(sqlparser::ast::ReferentialAction::Cascade) => ReferentialAction::Cascade,
        Some(sqlparser::ast::ReferentialAction::SetNull) => ReferentialAction::SetNull,
        Some(sqlparser::ast::ReferentialAction::NoAction) => ReferentialAction::NoAction,
        _ => ReferentialAction::Restrict,
    }
}
fn extract_show_opts_like(opts: &sqlparser::ast::ShowStatementOptions) -> Option<String> {
    match &opts.filter_position {
        Some(
            sqlparser::ast::ShowStatementFilterPosition::Infix(f)
            | sqlparser::ast::ShowStatementFilterPosition::Suffix(f),
        ) => extract_show_like_pattern(&Some(f.clone())),
        None => None,
    }
}
async fn execute_describe_table(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    db: &str,
    tn: &str,
    like: Option<&str>,
    lsn: Lsn,
) -> DbResult<ExecutionOutput> {
    ctx.tenant
        .check_privilege(db, Some(tn), Privilege::Select)?;
    let s = ctx
        .catalog
        .get_table_at(ctx.tenant.tenant_id, db, tn, tx, ctx.catalog_lsn(tx))
        .await?
        .ok_or_else(|| DbError::TableNotFound(tn.into()))?;
    let rows = s
        .visible_columns()
        .into_iter()
        .filter(|(_, c)| match_show_like(&c.name, like))
        .map(|(_, c)| {
            let (key, extra) = col_key_and_extra(&s, c);
            vec![
                Datum::String(c.name.clone()),
                Datum::String(c.sql_type()),
                Datum::String(if c.nullable { "YES" } else { "NO" }.into()),
                Datum::String(key.into()),
                c.default_expr_sql
                    .clone()
                    .map(Datum::String)
                    .unwrap_or(Datum::Null),
                Datum::String(extra),
            ]
        })
        .collect();
    Ok(simple_rows_out(
        vec![
            ("Field", "VARCHAR"),
            ("Type", "VARCHAR"),
            ("Null", "VARCHAR"),
            ("Key", "VARCHAR"),
            ("Default", "VARCHAR"),
            ("Extra", "VARCHAR"),
        ],
        rows,
        lsn,
    ))
}
pub async fn execute_extended_command(
    ctx: &ExecCtx<'_>,
    tx: Option<&mut Transaction>,
    cmd: ExtendedCommand,
) -> DbResult<ExecutionOutput> {
    let ro_lsn = tx.as_ref().map_or(ctx.snapshot_lsn, |t| t.read_ts);
    match cmd {
        ExtendedCommand::RenameIndex {
            database,
            table,
            old_name,
            new_name,
        } => {
            let tx = tx.ok_or(DbError::ReadOnly)?;
            let eff_db = database.as_deref().unwrap_or(ctx.database);
            ctx.tenant
                .check_privilege(eff_db, Some(&table), Privilege::Ddl)?;
            let mut schema = ctx
                .catalog
                .get_table_for_update(ctx.tenant.tenant_id, eff_db, &table, tx, ctx.lock_mgr)
                .await?
                .ok_or(DbError::TableNotFound(table))?;
            if schema
                .indexes
                .iter()
                .any(|i| i.name.eq_ignore_ascii_case(&new_name))
            {
                return Err(DbError::IndexExists(new_name));
            }
            let idx = schema
                .indexes
                .iter_mut()
                .find(|i| i.name.eq_ignore_ascii_case(&old_name))
                .ok_or(DbError::IndexNotFound(old_name))?;
            idx.name = new_name;
            ctx.catalog
                .save_table_schema(ctx.tenant.tenant_id, &schema, tx, ctx.lock_mgr)
                .await?;
            Ok(ExecutionOutput::empty_ok(tx.read_ts))
        }
        ExtendedCommand::ShowIndexes { table, database } => {
            execute_show_indexes(ctx, tx.as_deref(), &table, database.as_deref(), ro_lsn).await
        }
        ExtendedCommand::ShowTableStatus { database, like } => {
            execute_show_table_status(
                ctx,
                tx.as_deref(),
                database.as_deref(),
                like.as_deref(),
                ro_lsn,
            )
            .await
        }
        ExtendedCommand::ShowTriggers { database, like } => {
            execute_show_triggers(
                ctx,
                tx.as_deref(),
                database.as_deref(),
                like.as_deref(),
                ro_lsn,
            )
            .await
        }
        ExtendedCommand::ShowEngines => {
            let (rows, _, _) =
                load_information_schema_table(ctx, tx.as_deref(), "engines", None).await?;
            Ok(simple_rows_out(
                vec![
                    ("Engine", "VARCHAR"),
                    ("Support", "VARCHAR"),
                    ("Comment", "VARCHAR"),
                    ("Transactions", "VARCHAR"),
                    ("XA", "VARCHAR"),
                    ("Savepoints", "VARCHAR"),
                ],
                rows,
                ro_lsn,
            ))
        }
        ExtendedCommand::ShowCreateDatabase { database } => {
            if !ctx.tenant.can_see_database(&database) {
                return Err(DbError::Forbidden(format!(
                    "access denied to database '{database}'"
                )));
            }
            let d = ctx
                .catalog
                .get_database_at(
                    ctx.tenant.tenant_id,
                    &database,
                    tx.as_deref(),
                    ctx.catalog_lsn(tx.as_deref()),
                )
                .await?
                .ok_or(DbError::DatabaseNotFound(database))?;
            Ok(simple_rows_out(
                vec![("Database", "VARCHAR"), ("Create Database", "TEXT")],
                vec![vec![
                    Datum::String(d.name.clone()),
                    Datum::String(format!(
                        "CREATE DATABASE `{}` DEFAULT CHARACTER SET utf8mb4",
                        d.name
                    )),
                ]],
                ro_lsn,
            ))
        }
        ExtendedCommand::ShowPartitions { database, table } => {
            let eff_db = database.as_deref().unwrap_or(ctx.database);
            let tbl = ctx
                .catalog
                .get_table_arc_at(
                    ctx.tenant.tenant_id,
                    eff_db,
                    &table,
                    tx.as_deref(),
                    ctx.catalog_lsn(tx.as_deref()),
                )
                .await?
                .ok_or_else(|| DbError::TableNotFound(table.clone()))?;
            let rows: Vec<Row> = match &tbl.partition {
                Some(spec) => spec
                    .placements
                    .iter()
                    .map(|p| {
                        vec![
                            Datum::Int64(p.partition_id as i64),
                            Datum::String(p.name.clone()),
                            Datum::String(p.cell_id.clone()),
                            Datum::String(format!("{:?}", p.state)),
                            Datum::Int64(spec.epoch as i64),
                        ]
                    })
                    .collect(),
                None => Vec::new(),
            };
            Ok(simple_rows_out(
                vec![
                    ("partition_id", "BIGINT"),
                    ("partition_name", "VARCHAR"),
                    ("cell_id", "VARCHAR"),
                    ("state", "VARCHAR"),
                    ("epoch", "BIGINT"),
                ],
                rows,
                ro_lsn,
            ))
        }
        ExtendedCommand::ExplainDistributed { .. }
        | ExtendedCommand::SplitPartition { .. }
        | ExtendedCommand::CreateGlobalIndex { .. } => Err(DbError::Unsupported(
            "distributed command must be executed through a distributed-enabled SimpleDB Router"
                .into(),
        )),
    }
}
async fn execute_analyze(
    ctx: &ExecCtx<'_>,
    mut tx: Option<&mut Transaction>,
    an: Analyze,
) -> DbResult<ExecutionOutput> {
    if ctx.engine.is_read_only()
        || ctx.tenant.is_read_only()
        || tx.as_deref().is_some_and(|t| t.read_only)
    {
        return Err(DbError::ReadOnly);
    }
    let lsn = tx.as_ref().map_or(ctx.snapshot_lsn, |t| t.read_ts);
    let (eff_db, tables) = if let Some(obj) = an.table_name {
        let (edb, tn) = resolve_db_and_table(ctx.database, &obj)?;
        ctx.tenant
            .check_privilege(&edb, Some(&tn), Privilege::Ddl)?;
        let tbl = ctx
            .catalog
            .get_table_at(ctx.tenant.tenant_id, &edb, &tn, tx.as_deref(), None)
            .await?
            .ok_or(DbError::TableNotFound(tn))?;
        (edb, vec![tbl])
    } else {
        ctx.tenant
            .check_privilege(ctx.database, None, Privilege::Ddl)?;
        (
            Cow::Borrowed(ctx.database),
            ctx.catalog
                .list_tables_at(ctx.tenant.tenant_id, ctx.database, tx.as_deref(), None)
                .await?,
        )
    };
    let mut rows = Vec::with_capacity(tables.len());
    for s in tables {
        let st = if let Some(t) = tx.as_deref_mut() {
            let Some(locked) = ctx
                .catalog
                .get_table_for_dml(ctx.tenant.tenant_id, &eff_db, &s.name, t, ctx.lock_mgr)
                .await?
            else {
                continue;
            };
            let stats = compute_table_stats_storage(
                ctx.engine,
                ctx.tenant.tenant_id,
                &locked,
                ctx.engine.visible_lsn(),
                Some(t),
            )
            .await?;
            ctx.catalog
                .save_table_stats_in_tx(ctx.tenant.tenant_id, stats, t, ctx.lock_mgr)
                .await?
        } else {
            let stats = compute_table_stats_storage(
                ctx.engine,
                ctx.tenant.tenant_id,
                &s,
                ctx.engine.visible_lsn(),
                None,
            )
            .await?;
            let cids: Vec<u16> = s.columns.iter().map(|c| c.col_id).collect();
            let Some(arc) = ctx
                .catalog
                .save_table_stats_checked(ctx.tenant.tenant_id, &s.name, &cids, stats, ctx.lock_mgr)
                .await?
            else {
                continue;
            };
            arc
        };
        rows.push(vec![
            Datum::String(format!("{eff_db}.{}", s.name)),
            Datum::String("analyze".into()),
            Datum::String("status".into()),
            Datum::String(format!(
                "OK (rows={}, sampled={})",
                st.row_count, st.sample_rows
            )),
        ]);
    }
    Ok(simple_rows_out(
        vec![
            ("Table", "VARCHAR"),
            ("Op", "VARCHAR"),
            ("Msg_type", "VARCHAR"),
            ("Msg_text", "VARCHAR"),
        ],
        rows,
        lsn,
    ))
}
pub fn execute_statement<'a>(
    ctx: &'a ExecCtx<'a>,
    tx: Option<&'a mut Transaction>,
    mut stmt: Statement,
    params: &'a [Datum],
) -> Pin<Box<dyn Future<Output = DbResult<ExecutionOutput>> + Send + 'a>> {
    Box::pin(async move {
        bind_params(&mut stmt, params, &mut 0)?;
        let ro_lsn = tx.as_ref().map_or(ctx.snapshot_lsn, |t| t.read_ts);
        match stmt {
            Statement::Use(u) => {
                let db = match u {
                    Use::Object(n) | Use::Database(n) | Use::Schema(n) => object_name_last(&n),
                    _ => return Err(DbError::Unsupported("USE syntax".into())),
                };
                if !db.eq_ignore_ascii_case("information_schema") {
                    if !ctx.tenant.can_see_database(&db) {
                        return Err(DbError::Forbidden(format!(
                            "access denied to database '{db}'"
                        )));
                    }
                    if ctx
                        .catalog
                        .get_database_at(
                            ctx.tenant.tenant_id,
                            &db,
                            tx.as_deref(),
                            ctx.catalog_lsn(tx.as_deref()),
                        )
                        .await?
                        .is_none()
                    {
                        return Err(DbError::DatabaseNotFound(db));
                    }
                }
                let mut out = ExecutionOutput::empty_ok(ctx.engine.visible_lsn());
                out.new_database = Some(db.to_ascii_lowercase());
                Ok(out)
            }
            Statement::ShowDatabases { show_options, .. }
            | Statement::ShowSchemas { show_options, .. } => {
                let like = extract_show_opts_like(&show_options);
                let rows = ctx
                    .catalog
                    .list_databases_at(
                        ctx.tenant.tenant_id,
                        tx.as_deref(),
                        ctx.catalog_lsn(tx.as_deref()),
                    )
                    .await?
                    .into_iter()
                    .filter(|d| {
                        ctx.tenant.can_see_database(&d.name)
                            && match_show_like(&d.name, like.as_deref())
                    })
                    .map(|d| vec![Datum::String(d.name)])
                    .collect();
                Ok(simple_rows_out(vec![("Database", "VARCHAR")], rows, ro_lsn))
            }
            Statement::ShowTables {
                full, show_options, ..
            } => {
                let like = extract_show_opts_like(&show_options);
                let db = show_options
                    .show_in
                    .and_then(|s| s.parent_name)
                    .map(|n| object_name_last(&n))
                    .unwrap_or_else(|| ctx.database.into());
                if !ctx.tenant.can_see_database(&db) {
                    return Err(DbError::Forbidden(format!(
                        "access denied to database '{db}'"
                    )));
                }
                let (tables, views) = (
                    ctx.catalog
                        .list_tables_at(
                            ctx.tenant.tenant_id,
                            &db,
                            tx.as_deref(),
                            ctx.catalog_lsn(tx.as_deref()),
                        )
                        .await?,
                    ctx.catalog
                        .list_views_at(
                            ctx.tenant.tenant_id,
                            &db,
                            tx.as_deref(),
                            ctx.catalog_lsn(tx.as_deref()),
                        )
                        .await?,
                );
                let mut cols = vec![ColumnMeta {
                    name: format!("Tables_in_{db}"),
                    data_type: "VARCHAR".into(),
                }];
                if full {
                    cols.push(ColumnMeta {
                        name: "Table_type".into(),
                        data_type: "VARCHAR".into(),
                    });
                }
                let fmt = |name: String, ty: &str| {
                    if full {
                        vec![Datum::String(name), Datum::String(ty.into())]
                    } else {
                        vec![Datum::String(name)]
                    }
                };
                let mut rows: Vec<Row> = tables
                    .into_iter()
                    .filter(|t| {
                        ctx.tenant.can_see_table(&db, &t.name)
                            && match_show_like(&t.name, like.as_deref())
                    })
                    .map(|t| fmt(t.name, "BASE TABLE"))
                    .collect();
                rows.extend(
                    views
                        .into_iter()
                        .filter(|v| {
                            ctx.tenant.can_see_table(&db, &v.name)
                                && match_show_like(&v.name, like.as_deref())
                        })
                        .map(|v| fmt(v.name, "VIEW")),
                );
                Ok(ExecutionOutput {
                    columns: cols,
                    rows,
                    rows_affected: 0,
                    last_insert_id: None,
                    lsn: ro_lsn,
                    new_database: None,
                    executed_ddl: false,
                    results: Vec::new(),
                })
            }
            Statement::ShowViews { show_options, .. } => {
                let like = extract_show_opts_like(&show_options);
                let db = show_options
                    .show_in
                    .and_then(|s| s.parent_name)
                    .map(|n| object_name_last(&n))
                    .unwrap_or_else(|| ctx.database.into());
                if !ctx.tenant.can_see_database(&db) {
                    return Err(DbError::Forbidden(format!(
                        "access denied to database '{db}'"
                    )));
                }
                let rows = ctx
                    .catalog
                    .list_views_at(
                        ctx.tenant.tenant_id,
                        &db,
                        tx.as_deref(),
                        ctx.catalog_lsn(tx.as_deref()),
                    )
                    .await?
                    .into_iter()
                    .filter(|v| {
                        ctx.tenant.can_see_table(&db, &v.name)
                            && match_show_like(&v.name, like.as_deref())
                    })
                    .map(|v| vec![Datum::String(v.name)])
                    .collect();
                Ok(simple_rows_out(vec![("View", "VARCHAR")], rows, ro_lsn))
            }
            Statement::ShowColumns { show_options, .. } => {
                let like = extract_show_opts_like(&show_options);
                let obj = show_options
                    .show_in
                    .and_then(|s| s.parent_name)
                    .ok_or_else(|| {
                        DbError::SyntaxError("SHOW COLUMNS missing table name".into())
                    })?;
                let (eff_db, tn) = resolve_db_and_table(ctx.database, &obj)?;
                execute_describe_table(ctx, tx.as_deref(), &eff_db, &tn, like.as_deref(), ro_lsn)
                    .await
            }
            Statement::ExplainTable { table_name, .. } => {
                let (eff_db, tn) = resolve_db_and_table(ctx.database, &table_name)?;
                execute_describe_table(ctx, tx.as_deref(), &eff_db, &tn, None, ro_lsn).await
            }
            Statement::ShowVariables { filter, .. } => Ok(execute_show_variables(
                ctx,
                extract_show_like_pattern(&filter).as_deref(),
                ro_lsn,
            )),
            Statement::ShowStatus { filter, .. } => Ok(execute_show_status(
                ctx,
                extract_show_like_pattern(&filter).as_deref(),
                ro_lsn,
            )),
            Statement::ShowCollation { filter } => {
                let like = extract_show_like_pattern(&filter);
                let rows = [
                    ("utf8mb4_bin", "utf8mb4", ""),
                    ("utf8mb4_0900_bin", "utf8mb4", ""),
                    ("utf8mb4_general_ci", "utf8mb4", "Yes"),
                    ("utf8mb4_unicode_ci", "utf8mb4", ""),
                ]
                .into_iter()
                .filter(|(n, _, _)| match_show_like(n, like.as_deref()))
                .map(|(n, cs, d)| {
                    vec![
                        Datum::String(n.into()),
                        Datum::String(cs.into()),
                        Datum::String(d.into()),
                    ]
                })
                .collect();
                Ok(simple_rows_out(
                    vec![
                        ("Collation", "VARCHAR"),
                        ("Charset", "VARCHAR"),
                        ("Default", "VARCHAR"),
                    ],
                    rows,
                    ro_lsn,
                ))
            }
            Statement::ShowCreate { obj_type, obj_name } => {
                let (eff_db, tn) = resolve_db_and_table(ctx.database, &obj_name)?;
                ctx.tenant
                    .check_privilege(&eff_db, Some(&tn), Privilege::Select)?;
                if matches!(obj_type, ShowCreateObject::View) {
                    let v = ctx
                        .catalog
                        .get_view_at(
                            ctx.tenant.tenant_id,
                            &eff_db,
                            &tn,
                            tx.as_deref(),
                            ctx.catalog_lsn(tx.as_deref()),
                        )
                        .await?
                        .ok_or(DbError::TableNotFound(tn))?;
                    let esc = |s: &str| s.replace('`', "``");
                    let cols = if v.columns.is_empty() {
                        String::new()
                    } else {
                        format!(
                            " ({})",
                            v.columns
                                .iter()
                                .map(|c| format!("`{}`", esc(c)))
                                .collect::<Vec<_>>()
                                .join(", ")
                        )
                    };
                    return Ok(simple_rows_out(
                        vec![("View", "VARCHAR"), ("Create View", "TEXT")],
                        vec![vec![
                            Datum::String(v.name.clone()),
                            Datum::String(format!(
                                "CREATE VIEW `{}`{cols} AS {}",
                                esc(&v.name),
                                v.query_sql
                            )),
                        ]],
                        ro_lsn,
                    ));
                }
                let s = ctx
                    .catalog
                    .get_table_at(
                        ctx.tenant.tenant_id,
                        &eff_db,
                        &tn,
                        tx.as_deref(),
                        ctx.catalog_lsn(tx.as_deref()),
                    )
                    .await?
                    .ok_or(DbError::TableNotFound(tn))?;
                let mut ddl = s.show_create_table();
                if s.has_visible_auto_increment() {
                    let next = ctx
                        .catalog
                        .show_next_auto_increment(
                            ctx.tenant.tenant_id,
                            s.table_id,
                            tx.as_deref(),
                            ctx.catalog_as_of(),
                        )
                        .await?;
                    ddl.push_str(&format!(" AUTO_INCREMENT={next}"));
                }
                Ok(simple_rows_out(
                    vec![("Table", "VARCHAR"), ("Create Table", "TEXT")],
                    vec![vec![Datum::String(s.name.clone()), Datum::String(ddl)]],
                    ro_lsn,
                ))
            }
            Statement::Analyze(an) => execute_analyze(ctx, tx, an).await,
            Statement::Truncate(tr) => {
                let tx = tx.ok_or(DbError::ReadOnly)?;
                let (db, name) = resolve_db_and_table(ctx.database, truncate_target(&tr)?)?;
                ctx.tenant
                    .check_privilege(&db, Some(&name), Privilege::Ddl)?;
                let tid = ctx.tenant.tenant_id;
                let schema = ctx
                    .catalog
                    .get_table_for_update(tid, &db, &name, tx, ctx.lock_mgr)
                    .await?
                    .ok_or_else(|| DbError::TableNotFound(name.clone()))?;
                if schema
                    .indexes
                    .iter()
                    .any(|i| i.state == IndexState::WriteOnly)
                {
                    return Err(DbError::ServerBusy(format!(
                        "index build on '{name}' in progress"
                    )));
                }
                check_referencing_tables(ctx, &db, &name, tx, "truncate").await?;
                crate::table_data::clear(ctx, tx, schema.table_id).await?;
                if let Some(aa) = ctx.auto_analyze {
                    aa.remove_table(tid, schema.table_id);
                }
                ctx.catalog
                    .reset_table_storage(tid, schema, tx, ctx.lock_mgr)
                    .await?;
                Ok(ExecutionOutput::empty_ok(tx.read_ts))
            }
            Statement::Explain {
                format, statement, ..
            } => {
                Box::pin(execute_explain(
                    ctx,
                    tx.as_deref(),
                    format
                        .as_ref()
                        .is_some_and(|f| format!("{f:?}").to_uppercase().contains("JSON")),
                    *statement,
                ))
                .await
            }
            Statement::CreateDatabase {
                db_name,
                if_not_exists,
                ..
            } => {
                let tx = tx.ok_or(DbError::ReadOnly)?;
                let dbn = object_name_last(&db_name);
                ctx.tenant.check_privilege(&dbn, None, Privilege::Ddl)?;
                ctx.catalog
                    .create_database(ctx.tenant.tenant_id, &dbn, if_not_exists, tx, ctx.lock_mgr)
                    .await?;
                Ok(ExecutionOutput::empty_ok(tx.read_ts))
            }
            // HTTP requests and results are always UTF-8, including without a SQL session.
            Statement::Set(sqlparser::ast::Set::SetNames {
                charset_name,
                collation_name,
            }) => {
                if !charset_name
                    .value
                    .eq_ignore_ascii_case(crate::info_schema::CONNECTION_CHARSET)
                    || collation_name.as_deref().is_some_and(|c| {
                        !c.eq_ignore_ascii_case(Collation::MysqlGeneralCi.sql_name())
                    })
                {
                    return Err(DbError::Unsupported(
                        "SET NAMES supports only utf8mb4 with utf8mb4_general_ci".into(),
                    ));
                }
                Ok(ExecutionOutput::empty_ok(ro_lsn))
            }
            Statement::Set(sqlparser::ast::Set::SingleAssignment {
                variable, values, ..
            }) if object_name_last(&variable).eq_ignore_ascii_case("sql_mode")
                && values.len() == 1 =>
            {
                let v = eval_expr(&values[0], &[], &RowScope::default())?;
                crate::session::set_mode(
                    v.as_str()
                        .ok_or_else(|| DbError::TypeError("sql_mode requires a string".into()))?,
                )?;
                Ok(ExecutionOutput::empty_ok(ro_lsn))
            }
            Statement::CreateTable(ct) => {
                Box::pin(execute_create_table(ctx, tx.ok_or(DbError::ReadOnly)?, ct)).await
            }
            Statement::CreateView(cv) => {
                let tx = tx.ok_or(DbError::ReadOnly)?;
                let (eff_db, vname) = resolve_db_and_table(ctx.database, &cv.name)?;
                ctx.tenant
                    .check_privilege(&eff_db, Some(&vname), Privilege::Ddl)?;
                ctx.catalog
                    .create_view(
                        ctx.tenant.tenant_id,
                        &eff_db,
                        ViewSchema {
                            db_id: 0,
                            name: vname,
                            query_sql: cv.query.to_string(),
                            columns: cv
                                .columns
                                .into_iter()
                                .map(|c| ident_name(&c.name))
                                .collect(),
                        },
                        cv.or_replace || cv.or_alter,
                        cv.if_not_exists,
                        tx,
                        ctx.lock_mgr,
                    )
                    .await?;
                Ok(ExecutionOutput::empty_ok(tx.read_ts))
            }
            Statement::CreateTrigger(ct) => {
                let tx = tx.ok_or(DbError::ReadOnly)?;
                let (eff_db, tname) = resolve_db_and_table(ctx.database, &ct.table_name)?;
                let (tr_db, tr_name) = resolve_db_and_table(&eff_db, &ct.name)?;
                if !tr_db.eq_ignore_ascii_case(&eff_db) {
                    return Err(DbError::Unsupported(
                        "cross-database CREATE TRIGGER is not supported".into(),
                    ));
                }
                ctx.tenant
                    .check_privilege(&eff_db, Some(&tname), Privilege::Ddl)?;
                let timing = match ct.period {
                    Some(TriggerPeriod::Before) => TriggerTiming::Before,
                    Some(TriggerPeriod::After) => TriggerTiming::After,
                    o => return Err(DbError::Unsupported(format!("trigger timing: {o:?}"))),
                };
                let event = match ct.events.first() {
                    Some(AstTriggerEvent::Insert) => TriggerEvent::Insert,
                    Some(AstTriggerEvent::Update(_)) => TriggerEvent::Update,
                    Some(AstTriggerEvent::Delete) => TriggerEvent::Delete,
                    o => return Err(DbError::Unsupported(format!("trigger event: {o:?}"))),
                };
                let body_stmts = ct.statements.ok_or_else(|| {
                    DbError::SyntaxError("CREATE TRIGGER missing body statement(s)".into())
                })?;
                validate_trigger_statements(body_stmts.statements(), timing, event)?;
                let body_sql = body_stmts
                    .statements()
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join("; ");
                ctx.catalog
                    .create_trigger(
                        ctx.tenant.tenant_id,
                        &eff_db,
                        TriggerSchema {
                            db_id: 0,
                            name: tr_name,
                            table_name: tname,
                            timing,
                            event,
                            body_sql,
                        },
                        ct.or_replace || ct.or_alter,
                        tx,
                        ctx.lock_mgr,
                    )
                    .await?;
                Ok(ExecutionOutput::empty_ok(tx.read_ts))
            }
            Statement::DropTrigger(dt) => {
                let (eff_db, tr_name) = resolve_db_and_table(ctx.database, &dt.trigger_name)?;
                ctx.tenant.check_privilege(&eff_db, None, Privilege::Ddl)?;
                ctx.catalog
                    .drop_trigger(
                        ctx.tenant.tenant_id,
                        &eff_db,
                        &tr_name,
                        dt.if_exists,
                        tx.ok_or(DbError::ReadOnly)?,
                        ctx.lock_mgr,
                    )
                    .await?;
                Ok(ExecutionOutput::empty_ok(ro_lsn))
            }
            Statement::CreateIndex(ci) => {
                execute_create_index(ctx, tx.ok_or(DbError::ReadOnly)?, ci).await
            }
            Statement::AlterIndex {
                name,
                operation: AlterIndexOperation::RenameIndex { index_name },
            } => {
                let tx = tx.ok_or(DbError::ReadOnly)?;
                let (eff_db, old_n) = resolve_db_and_table(ctx.database, &name)?;
                let target_tbl = ctx
                    .catalog
                    .list_tables(ctx.tenant.tenant_id, &eff_db, Some(tx))
                    .await?
                    .into_iter()
                    .find(|s| {
                        s.indexes
                            .iter()
                            .any(|i| i.name.eq_ignore_ascii_case(&old_n))
                    })
                    .map(|s| s.name)
                    .ok_or_else(|| DbError::IndexNotFound(old_n.clone()))?;
                execute_extended_command(
                    ctx,
                    Some(tx),
                    ExtendedCommand::RenameIndex {
                        database: Some(eff_db.into_owned()),
                        table: target_tbl,
                        old_name: old_n,
                        new_name: object_name_last(&index_name),
                    },
                )
                .await
            }
            Statement::RenameTable(renames) => {
                let tx = tx.ok_or(DbError::ReadOnly)?;
                for r in renames {
                    let ((old_db, old_t), (new_db, new_t)) = (
                        resolve_db_and_table(ctx.database, &r.old_name)?,
                        resolve_db_and_table(ctx.database, &r.new_name)?,
                    );
                    if !old_db.eq_ignore_ascii_case(&new_db) {
                        return Err(DbError::Unsupported(
                            "cross-database RENAME TABLE is not supported".into(),
                        ));
                    }
                    ctx.tenant
                        .check_privilege(&old_db, Some(&old_t), Privilege::Ddl)?;
                    ctx.tenant
                        .check_privilege(&old_db, Some(&new_t), Privilege::Ddl)?;
                    ctx.catalog
                        .rename_table(
                            ctx.tenant.tenant_id,
                            &old_db,
                            &old_t,
                            &new_t,
                            tx,
                            ctx.lock_mgr,
                        )
                        .await?;
                }
                Ok(ExecutionOutput::empty_ok(tx.read_ts))
            }
            Statement::Drop {
                object_type,
                if_exists,
                names,
                table,
                ..
            } => {
                Box::pin(execute_drop(
                    ctx,
                    tx.ok_or(DbError::ReadOnly)?,
                    object_type,
                    if_exists,
                    names,
                    table,
                ))
                .await
            }
            Statement::AlterTable(at) => {
                let (eff_db, tname) = resolve_db_and_table(ctx.database, &at.name)?;
                let mut lctx = *ctx;
                lctx.database = &eff_db;
                Box::pin(execute_alter_table(
                    &lctx,
                    tx.ok_or(DbError::ReadOnly)?,
                    &tname,
                    at.operations,
                ))
                .await
            }
            Statement::Insert(ins) => {
                Box::pin(execute_insert(ctx, tx.ok_or(DbError::ReadOnly)?, ins)).await
            }
            Statement::Update(upd) => {
                Box::pin(execute_update(
                    ctx,
                    tx.ok_or(DbError::ReadOnly)?,
                    upd.table,
                    upd.assignments,
                    upd.selection,
                    upd.order_by,
                    upd.limit,
                    upd.returning,
                ))
                .await
            }
            Statement::Delete(del) => {
                Box::pin(execute_delete(ctx, tx.ok_or(DbError::ReadOnly)?, del)).await
            }
            Statement::Savepoint { name } => {
                let tx = tx.ok_or_else(|| DbError::SavepointNotFound(ident_name(&name)))?;
                tx.set_named_savepoint(ident_name(&name));
                Ok(ExecutionOutput::empty_ok(tx.read_ts))
            }
            Statement::ReleaseSavepoint { name } => {
                let tx = tx.ok_or_else(|| DbError::SavepointNotFound(ident_name(&name)))?;
                tx.release_named_savepoint(&ident_name(&name))?;
                Ok(ExecutionOutput::empty_ok(tx.read_ts))
            }
            Statement::Rollback {
                savepoint: Some(sp),
                ..
            } => {
                let tx = tx.ok_or_else(|| DbError::SavepointNotFound(ident_name(&sp)))?;
                tx.rollback_to_named_savepoint(&ident_name(&sp))?;
                Ok(ExecutionOutput::empty_ok(tx.read_ts))
            }
            Statement::Query(q) => {
                Ok(
                    Box::pin(execute_query_with_ctes(ctx, tx, *q, &CteMap::new()))
                        .await?
                        .out,
                )
            }
            other => Err(DbError::Unsupported(format!(
                "unsupported SQL statement: {other}"
            ))),
        }
    })
}
async fn resolve_fk_ref_cols(
    ctx: &ExecCtx<'_>,
    tx: &Transaction,
    self_table: &str,
    self_pks: &[String],
    cols: &[String],
    ref_table: &str,
    raw_refs: &[Ident],
) -> DbResult<Vec<String>> {
    let parent_opt = if ref_table.eq_ignore_ascii_case(self_table) {
        None
    } else {
        ctx.catalog
            .get_table_arc(ctx.tenant.tenant_id, ctx.database, ref_table, Some(tx))
            .await?
    };
    let ref_cols: Vec<String> = if !raw_refs.is_empty() {
        raw_refs.iter().map(ident_name).collect()
    } else if ref_table.eq_ignore_ascii_case(self_table) && !self_pks.is_empty() {
        self_pks.to_vec()
    } else if let Some(ref p) = parent_opt
        && !p.has_implicit_rowid
    {
        p.primary_key.clone()
    } else {
        cols.to_vec()
    };
    if ref_cols.len() != cols.len() {
        return Err(DbError::SemanticError(format!(
            "FOREIGN KEY column count ({}) != referenced column count ({})",
            cols.len(),
            ref_cols.len()
        )));
    }
    if let Some(ref parent) = parent_opt {
        for rc in &ref_cols {
            if parent.column_index(rc).is_none() {
                return Err(DbError::ColumnNotFound(format!("{}.{rc}", parent.name)));
            }
        }
    }
    Ok(ref_cols)
}
async fn list_tables_for_ddl(
    ctx: &ExecCtx<'_>,
    db: &str,
    tx: &Transaction,
) -> DbResult<Vec<TableSchema>> {
    let Some(d) = ctx
        .catalog
        .get_database(ctx.tenant.tenant_id, db, Some(tx))
        .await?
    else {
        return Ok(Vec::new());
    };
    scan_prefix_latest(
        ctx,
        tx,
        &encode_table_db_prefix(ctx.tenant.tenant_id, d.db_id),
    )
    .await?
    .into_iter()
    .map(|(_, v)| dec_json::<TableSchema>(&v))
    .collect()
}
async fn drop_index_data(
    ctx: &ExecCtx<'_>,
    tx: &mut Transaction,
    table_id: u32,
    idx_id: u32,
    kind: &IndexKind,
) -> DbResult<()> {
    let ipfx = match kind {
        IndexKind::Inverted(_) | IndexKind::MultiValued { .. } => {
            encode_inverted_index_prefix(ctx.tenant.tenant_id, table_id, idx_id)
        }
        _ => encode_index_prefix(ctx.tenant.tenant_id, table_id, idx_id),
    };
    delete_prefix(ctx, tx, &ipfx).await?;
    if matches!(kind, IndexKind::Inverted(_)) {
        delete_prefix(
            ctx,
            tx,
            &encode_jpath_prefix(ctx.tenant.tenant_id, table_id, idx_id),
        )
        .await?;
        ctx.catalog
            .invalidate_index_path_dict(ctx.tenant.tenant_id, table_id, idx_id);
    }
    Ok(())
}
async fn delete_prefix(ctx: &ExecCtx<'_>, tx: &mut Transaction, pfx: &[u8]) -> DbResult<()> {
    for (k, _) in scan_prefix_latest(ctx, tx, pfx).await? {
        tx.delete(ctx.engine, ctx.scoped, ctx.lock_mgr, k).await?;
    }
    Ok(())
}
struct ParsedColOpts {
    nullable: bool,
    def_sql: Option<String>,
    on_upd: Option<u8>,
    auto_inc: bool,
    is_pk: bool,
    is_uk: bool,
    generated: Option<GeneratedColumnDef>,
    collation: Collation,
    explicit_coll: bool,
}
#[allow(clippy::too_many_arguments)]
fn parse_col_opts(
    dt: &DataType,
    def_coll: Collation,
    init_null: bool,
    is_pk_col: bool,
    allow_all: bool,
    allow_ai: bool,
    opts: Vec<(Option<Ident>, ColumnOption)>,
    cname: &str,
    chks: &mut Vec<CheckConstraintDef>,
    fks: &mut Vec<(
        Option<String>,
        Vec<String>,
        sqlparser::ast::ForeignKeyConstraint,
    )>,
) -> DbResult<ParsedColOpts> {
    let mut o = ParsedColOpts {
        nullable: init_null,
        def_sql: None,
        on_upd: None,
        auto_inc: false,
        is_pk: false,
        is_uk: false,
        generated: None,
        collation: def_coll,
        explicit_coll: false,
    };
    for (name, opt) in opts {
        match opt {
            ColumnOption::Null => {
                if !is_pk_col {
                    o.nullable = true;
                }
            }
            ColumnOption::NotNull => o.nullable = false,
            ColumnOption::Default(e) => o.def_sql = Some(e.to_string()),
            ColumnOption::OnUpdate(e) => o.on_upd = Some(timestamp_update_precision(dt, &e)?),
            ColumnOption::Collation(c) => {
                o.collation = Collation::from_name(&c.to_string());
                o.explicit_coll = true;
            }
            // BUG-38: Do NOT match AUTO_INCREMENT via `.to_string().contains(...)` (spoofed by COMMENT 'AUTO_INCREMENT')!
            ColumnOption::DialectSpecific(toks)
                if allow_ai
                    && toks
                        .iter()
                        .any(|t| t.to_string().eq_ignore_ascii_case("AUTO_INCREMENT")) =>
            {
                o.auto_inc = true
            }
            ColumnOption::Identity(_) if allow_ai => o.auto_inc = true,
            ColumnOption::PrimaryKey(_) if allow_all => {
                o.is_pk = true;
                o.nullable = false;
            }
            ColumnOption::Unique(_) if allow_all => o.is_uk = true,
            ColumnOption::Check(chk) if allow_all => chks.push(CheckConstraintDef {
                name: name
                    .map(|n| ident_name(&n))
                    .unwrap_or_else(|| format!("chk_{cname}_{}", chks.len() + 1)),
                expr_sql: chk.expr.to_string(),
            }),
            ColumnOption::ForeignKey(fk) if allow_all => {
                fks.push((name.map(|n| ident_name(&n)), vec![cname.to_string()], fk))
            }
            ColumnOption::Generated {
                generation_expr: Some(ge),
                generation_expr_mode,
                ..
            } if allow_all => {
                o.generated = Some(GeneratedColumnDef {
                    expr_sql: ge.to_string(),
                    stored: generation_expr_mode
                        .is_some_and(|m| format!("{m:?}").to_ascii_uppercase().contains("STORED")),
                })
            }
            ColumnOption::Comment(_) | ColumnOption::CharacterSet(_) => {}
            _ if allow_all => {}
            other => {
                return Err(DbError::Unsupported(format!(
                    "ALTER TABLE column option: {other}"
                )));
            }
        }
    }
    Ok(o)
}
#[allow(clippy::too_many_arguments)]
async fn resolve_fk_def(
    ctx: &ExecCtx<'_>,
    tx: &Transaction,
    self_table: &str,
    self_pks: &[String],
    self_cols: &[ColumnDef],
    opt_name: Option<String>,
    cols: Vec<String>,
    fk: sqlparser::ast::ForeignKeyConstraint,
) -> DbResult<ForeignKeyDef> {
    for fc in &cols {
        if !self_cols.iter().any(|c| c.name.eq_ignore_ascii_case(fc)) {
            return Err(DbError::ColumnNotFound(fc.clone()));
        }
    }
    let (fk_db, ref_table) = resolve_db_and_table(ctx.database, &fk.foreign_table)?;
    if !fk_db.eq_ignore_ascii_case(ctx.database) {
        return Err(DbError::Unsupported(
            "cross-database FOREIGN KEY is not supported".into(),
        ));
    }
    ctx.tenant
        .check_privilege(ctx.database, Some(&ref_table), Privilege::Select)?;
    let ref_columns = resolve_fk_ref_cols(
        ctx,
        tx,
        self_table,
        self_pks,
        &cols,
        &ref_table,
        &fk.referred_columns,
    )
    .await?;
    if ref_table.eq_ignore_ascii_case(self_table) {
        for rc in &ref_columns {
            if !self_cols.iter().any(|c| c.name.eq_ignore_ascii_case(rc)) {
                return Err(DbError::ColumnNotFound(rc.clone()));
            }
        }
    }
    Ok(ForeignKeyDef {
        name: opt_name.unwrap_or_else(|| format!("fk_{self_table}_{}", cols.join("_"))),
        columns: cols,
        ref_table,
        ref_columns,
        on_delete: map_ref_action(fk.on_delete),
        on_update: map_ref_action(fk.on_update),
    })
}
fn declared_column_type(dt: &sqlparser::ast::DataType) -> Option<String> {
    use sqlparser::ast::DataType as SqlType;
    match dt {
        SqlType::Char(_)
        | SqlType::TinyText
        | SqlType::MediumText
        | SqlType::LongText
        | SqlType::TinyBlob
        | SqlType::MediumBlob
        | SqlType::LongBlob
        | SqlType::Binary(_)
        | SqlType::Varbinary(_) => Some(dt.to_string()),
        _ => None,
    }
}
fn check_idx_cols(cols: &[String], what: &str, columns: &[ColumnDef]) -> DbResult<()> {
    for (i, icn) in cols.iter().enumerate() {
        if !columns.iter().any(|c| c.name.eq_ignore_ascii_case(icn)) {
            return Err(DbError::ColumnNotFound(icn.clone()));
        }
        if cols[..i].iter().any(|p| p.eq_ignore_ascii_case(icn)) {
            return Err(DbError::SemanticError(format!(
                "duplicate column '{icn}' in {what}"
            )));
        }
    }
    Ok(())
}
fn index_from_constraint(
    constraint: TableConstraint,
    columns: &[ColumnDef],
    next_index_id: u32,
) -> DbResult<IndexDef> {
    let (name, keys, unique, inverted) = match constraint {
        TableConstraint::Unique(uk) => (uk.name.or(uk.index_name), uk.columns, true, None),
        TableConstraint::Index(ic) => {
            let is_inverted = |s: String| {
                let s = s.to_ascii_uppercase();
                s.contains("INVERTED") || s.contains("GIN")
            };
            let inverted = if ic
                .index_type
                .as_ref()
                .is_some_and(|t| is_inverted(t.to_string()))
                || ic.index_options.iter().any(|o| is_inverted(o.to_string()))
            {
                Some(parse_inverted_index_options(&ic.index_options)?)
            } else {
                None
            };
            (ic.name, ic.columns, false, inverted)
        }
        other => {
            return Err(DbError::Unsupported(format!(
                "ALTER TABLE ADD CONSTRAINT {other}"
            )));
        }
    };
    let (kind, cols) = if let [key] = keys.as_slice()
        && inverted.is_none()
    {
        match &key.column.expr {
            Expr::Identifier(id) => (IndexKind::BTree, vec![ident_name(id)]),
            Expr::Nested(i) => classify_functional_or_mv_index(i)?,
            other => classify_functional_or_mv_index(other)?,
        }
    } else {
        let cols = keys
            .iter()
            .map(|k| match &k.column.expr {
                Expr::Identifier(id) => ident_name(id),
                e => e.to_string().trim_matches('`').into(),
            })
            .collect();
        (inverted.map_or(IndexKind::BTree, IndexKind::Inverted), cols)
    };
    check_idx_cols(
        &cols,
        if unique { "UNIQUE constraint" } else { "INDEX" },
        columns,
    )?;
    if unique && matches!(kind, IndexKind::MultiValued { .. }) {
        return Err(DbError::Unsupported(
            "UNIQUE is not supported on multi-valued indexes".into(),
        ));
    }
    if matches!(kind, IndexKind::Inverted(_)) {
        let [column] = cols.as_slice() else {
            return Err(DbError::Unsupported(
                "inverted index must reference a single JSON column".into(),
            ));
        };
        let cd = columns
            .iter()
            .find(|c| c.name.eq_ignore_ascii_case(column))
            .unwrap();
        if cd.data_type != DataType::Json {
            return Err(DbError::SemanticError(format!(
                "inverted index requires a JSON column, got {} for '{}'",
                cd.data_type, column
            )));
        }
    }
    let prefix = if unique { "uk" } else { "idx" };
    Ok(IndexDef {
        index_id: next_index_id,
        name: name
            .map(|n| ident_name(&n))
            .unwrap_or_else(|| format!("{prefix}_{next_index_id}")),
        columns: cols,
        is_unique: unique,
        is_global: false,
        kind,
        state: IndexState::Ready,
    })
}
fn parse_auto_increment(value: &Value) -> DbResult<u64> {
    if let Value::Number(s, _) = value
        && let Ok(n) = s.parse::<u64>()
    {
        return Ok(n.max(1));
    }
    Err(DbError::SemanticError(format!(
        "invalid AUTO_INCREMENT value '{value}' (must be a non-negative integer)"
    )))
}
async fn execute_create_table(
    ctx: &ExecCtx<'_>,
    tx: &mut Transaction,
    ct: CreateTable,
) -> DbResult<ExecutionOutput> {
    if ct.query.is_some() || ct.like.is_some() || ct.clone.is_some() {
        return Err(DbError::Unsupported(
            "CREATE TABLE ... AS SELECT / LIKE / CLONE is not supported".into(),
        ));
    }
    if ct.columns.is_empty() {
        return Err(DbError::SyntaxError(
            "CREATE TABLE must define at least one column".into(),
        ));
    }
    let (eff_db, table_name) = resolve_db_and_table(ctx.database, &ct.name)?;
    let mut lctx = *ctx;
    lctx.database = &eff_db;
    let ctx = &lctx;
    ctx.tenant
        .check_privilege(ctx.database, Some(&table_name), Privilege::Ddl)?;
    let mut tbl_col = Collation::MysqlGeneralCi;
    let mut auto_increment_start = None;
    if let sqlparser::ast::CreateTableOptions::Plain(opts) = &ct.table_options {
        for opt in opts {
            let sqlparser::ast::SqlOption::KeyValue { key, value } = opt else {
                continue;
            };
            match object_name_last(key).to_ascii_uppercase().as_str() {
                "COLLATE" | "DEFAULT COLLATE" => tbl_col = Collation::from_name(&value.to_string()),
                "AUTO_INCREMENT" => {
                    let Expr::Value(v) = value else {
                        return Err(DbError::SemanticError(format!(
                            "invalid AUTO_INCREMENT value '{value}'"
                        )));
                    };
                    auto_increment_start = Some(parse_auto_increment(&v.value)?);
                }
                _ => {}
            }
        }
    }
    let (
        mut columns,
        mut pk_cols,
        mut indexes,
        mut foreign_keys,
        mut check_constraints,
        mut next_col_id,
        mut next_index_id,
    ) = (
        Vec::new(),
        Vec::new(),
        Vec::new(),
        Vec::new(),
        Vec::new(),
        1u16,
        1u32,
    );
    let (mut seen_cols, mut pending_fks) = (HashSet::with_capacity(ct.columns.len()), Vec::new());
    for col in ct.columns {
        let (cname, data_type) = (
            ident_name(&col.name),
            sql_type_to_data_type(&col.data_type)?,
        );
        // BUG-131: Reserve `_rowid` in CREATE TABLE (matching ALTER TABLE) to prevent duplicate
        // implicit PK columns and hidden-column ambiguity.
        if cname.eq_ignore_ascii_case("_rowid") {
            return Err(DbError::SemanticError(
                "column name '_rowid' is reserved".into(),
            ));
        }
        if !seen_cols.insert(cname.to_ascii_lowercase()) {
            return Err(DbError::SemanticError(format!(
                "duplicate column '{cname}'"
            )));
        }
        let def_coll = if matches!(
            data_type,
            DataType::Varchar(_) | DataType::Text | DataType::Enum(_)
        ) {
            tbl_col
        } else {
            Collation::Utf8mb4Bin
        };
        let o = parse_col_opts(
            &data_type,
            def_coll,
            true,
            false,
            true,
            true,
            col.options
                .into_iter()
                .map(|x| (x.name, x.option))
                .collect(),
            &cname,
            &mut check_constraints,
            &mut pending_fks,
        )?;
        if o.is_pk {
            pk_cols.push(cname.clone());
        }
        if o.is_uk && !o.is_pk {
            indexes.push(IndexDef {
                index_id: next_index_id,
                name: format!("uk_{cname}"),
                columns: vec![cname.clone()],
                is_unique: true,
                is_global: false,
                kind: IndexKind::BTree,
                state: IndexState::Ready,
            });
            next_index_id += 1;
        }
        columns.push(ColumnDef {
            col_id: next_col_id,
            name: cname,
            data_type,
            declared_type: declared_column_type(&col.data_type),
            nullable: o.nullable,
            default_expr_sql: o.def_sql,
            on_update_precision: o.on_upd,
            auto_increment: o.auto_inc,
            generated: o.generated,
            collation: o.collation,
        });
        next_col_id += 1;
    }
    generated_col_eval_order(&columns)?;
    for constraint in ct.constraints {
        match constraint {
            TableConstraint::PrimaryKey(pk) => {
                pk_cols = pk
                    .columns
                    .iter()
                    .map(|c| c.column.expr.to_string().trim_matches('`').into())
                    .collect();
                check_idx_cols(&pk_cols, "PRIMARY KEY", &columns)?;
                for pkc in &pk_cols {
                    columns
                        .iter_mut()
                        .find(|c| c.name.eq_ignore_ascii_case(pkc))
                        .unwrap()
                        .nullable = false;
                }
            }
            index @ (TableConstraint::Unique(_) | TableConstraint::Index(_)) => {
                indexes.push(index_from_constraint(index, &columns, next_index_id)?);
                next_index_id += 1;
            }
            TableConstraint::ForeignKey(fk) => pending_fks.push((
                fk.name.clone().map(|n| ident_name(&n)),
                fk.columns.iter().map(ident_name).collect(),
                fk,
            )),
            TableConstraint::Check(chk) => check_constraints.push(CheckConstraintDef {
                name: chk
                    .name
                    .map(|n| ident_name(&n))
                    .unwrap_or_else(|| format!("chk_{table_name}_{}", check_constraints.len() + 1)),
                expr_sql: chk.expr.to_string(),
            }),
            _ => {}
        }
    }
    for (opt_name, cols, fk) in pending_fks {
        foreign_keys.push(
            resolve_fk_def(ctx, tx, &table_name, &pk_cols, &columns, opt_name, cols, fk).await?,
        );
    }
    for col in &columns {
        validate_enum_definition(col)?;
    }
    let has_implicit_rowid = pk_cols.is_empty();
    if has_implicit_rowid {
        columns.push(ColumnDef {
            col_id: next_col_id,
            name: "_rowid".into(),
            declared_type: None,
            data_type: DataType::BigInt,
            nullable: false,
            default_expr_sql: None,
            on_update_precision: None,
            auto_increment: true,
            generated: None,
            collation: Collation::Utf8mb4Bin,
        });
        next_col_id += 1;
        pk_cols.push("_rowid".into());
    }
    let db_meta = ctx
        .catalog
        .get_database(ctx.tenant.tenant_id, ctx.database, Some(tx))
        .await?
        .ok_or_else(|| DbError::DatabaseNotFound(ctx.database.into()))?;
    let mut lock_keys: BTreeSet<Bytes> = BTreeSet::from([encode_table_key(
        ctx.tenant.tenant_id,
        db_meta.db_id,
        &table_name.to_ascii_lowercase(),
    )]);
    for fk in &foreign_keys {
        lock_keys.insert(encode_table_key(
            ctx.tenant.tenant_id,
            db_meta.db_id,
            &fk.ref_table.to_ascii_lowercase(),
        ));
    }
    for lk in lock_keys {
        tx.acquire_lock(ctx.lock_mgr, lk, LockMode::Exclusive)
            .await?;
    }
    let mut self_ref = list_tables_for_ddl(ctx, ctx.database, tx)
        .await?
        .iter()
        .any(|ex| {
            ex.foreign_keys
                .iter()
                .any(|efk| efk.ref_table.eq_ignore_ascii_case(&table_name))
        });
    for fk in &foreign_keys {
        if fk.ref_table.eq_ignore_ascii_case(&table_name) {
            self_ref = true;
        } else if let Some(mut parent) = ctx
            .catalog
            .get_table_for_update(
                ctx.tenant.tenant_id,
                ctx.database,
                &fk.ref_table,
                tx,
                ctx.lock_mgr,
            )
            .await?
        {
            parent.has_inbound_fks = true;
            ctx.catalog
                .save_table_schema(ctx.tenant.tenant_id, &parent, tx, ctx.lock_mgr)
                .await?;
        }
    }
    let schema = TableSchema {
        default_collation: tbl_col,
        table_id: 0,
        db_id: 0,
        name: table_name,
        columns,
        primary_key: pk_cols,
        has_implicit_rowid,
        indexes,
        foreign_keys,
        check_constraints,
        has_inbound_fks: self_ref,
        has_triggers: false,
        next_col_id,
        next_index_id,
        blob_inline_threshold_bytes: ctx.blob_inline_threshold,
        partition: None,
        schema_version: 0,
        partition_group: None,
    };
    ctx.catalog
        .create_table_with_auto_increment(
            ctx.tenant.tenant_id,
            ctx.database,
            schema,
            ct.if_not_exists,
            auto_increment_start,
            tx,
            ctx.lock_mgr,
        )
        .await?;
    Ok(ExecutionOutput::empty_ok(tx.read_ts))
}
async fn ensure_no_concurrent_table_writes(
    ctx: &ExecCtx<'_>,
    tx: &Transaction,
    table_id: u32,
    table_name: &str,
) -> DbResult<()> {
    if tx.isolation == IsolationLevel::ReadCommitted {
        return Ok(());
    }
    let vis = ctx.engine.visible_lsn();
    if vis <= tx.read_ts {
        return Ok(());
    }
    let rp = encode_table_row_prefix(ctx.tenant.tenant_id, table_id);
    if !ctx
        .engine
        .scan_changes_since(&rp, &prefix_end(&rp).unwrap(), tx.read_ts, vis)
        .await?
        .is_empty()
    {
        return Err(DbError::WriteConflict(format!(
            "table '{table_name}' modified concurrently; retry transaction"
        )));
    }
    Ok(())
}
async fn execute_create_index(
    ctx: &ExecCtx<'_>,
    tx: &mut Transaction,
    ci: CreateIndex,
) -> DbResult<ExecutionOutput> {
    let (eff_db, tname) = resolve_db_and_table(ctx.database, &ci.table_name)?;
    let mut lctx = *ctx;
    lctx.database = &eff_db;
    let ctx = &lctx;
    ctx.tenant
        .check_privilege(ctx.database, Some(&tname), Privilege::Ddl)?;
    let mut schema = ctx
        .catalog
        .get_table_for_update(ctx.tenant.tenant_id, ctx.database, &tname, tx, ctx.lock_mgr)
        .await?
        .ok_or(DbError::TableNotFound(tname))?;
    ensure_no_concurrent_table_writes(ctx, tx, schema.table_id, &schema.name).await?;
    let idx_name = ci
        .name
        .as_ref()
        .map(object_name_last)
        .unwrap_or_else(|| format!("idx_{}", schema.next_index_id));
    if schema
        .indexes
        .iter()
        .any(|i| i.name.eq_ignore_ascii_case(&idx_name))
    {
        return if ci.if_not_exists {
            Ok(ExecutionOutput::empty_ok(tx.read_ts))
        } else {
            Err(DbError::IndexExists(idx_name))
        };
    }
    let idx = build_index_def(&schema, &ci, ctx.inverted_index_hint, IndexState::Ready)?;
    schema.next_index_id += 1;
    schema.indexes.push(idx.clone());
    let sp = tx.savepoint();
    if let Err(e) = async {
        ctx.catalog
            .save_table_schema(ctx.tenant.tenant_id, &schema, tx, ctx.lock_mgr)
            .await?;
        backfill_index(ctx, tx, &schema, &idx).await
    }
    .await
    {
        tx.rollback_to(sp);
        return Err(e);
    }
    Ok(ExecutionOutput::empty_ok(tx.read_ts))
}
pub(crate) fn classify_functional_or_mv_index(expr: &Expr) -> DbResult<(IndexKind, Vec<String>)> {
    if let Expr::Cast {
        expr: inner,
        data_type,
        ..
    } = expr
        && data_type
            .to_string()
            .to_ascii_uppercase()
            .ends_with(" ARRAY")
    {
        let dt = data_type.to_string().to_ascii_uppercase();
        let elem_type = match data_type {
            sqlparser::ast::DataType::Array(
                sqlparser::ast::ArrayElemTypeDef::AngleBracket(t)
                | sqlparser::ast::ArrayElemTypeDef::SquareBracket(t, _)
                | sqlparser::ast::ArrayElemTypeDef::Parenthesis(t),
            ) => sql_type_to_data_type(t)?,
            _ if dt.contains("SIGNED") || dt.contains("INT") => DataType::BigInt,
            _ if dt.contains("DOUBLE") || dt.contains("FLOAT") => DataType::Double,
            _ => DataType::Varchar(None),
        };
        return Ok((
            IndexKind::MultiValued {
                expr_sql: inner.to_string(),
                elem_type,
            },
            Vec::new(),
        ));
    }
    Ok((
        IndexKind::Functional {
            expr_sql: expr.to_string(),
        },
        Vec::new(),
    ))
}
pub(crate) fn truncate_target(tr: &sqlparser::ast::Truncate) -> DbResult<&ObjectName> {
    if tr.table_names.len() != 1
        || tr.partitions.is_some()
        || tr.if_exists
        || tr.identity.is_some()
        || tr.cascade.is_some()
        || tr.on_cluster.is_some()
        || tr.table_names[0].only
        || tr.table_names[0].has_asterisk
    {
        return Err(DbError::Unsupported(format!("TRUNCATE options: {tr}")));
    }
    Ok(&tr.table_names[0].name)
}
async fn check_referencing_tables(
    ctx: &ExecCtx<'_>,
    db: &str,
    name: &str,
    tx: &Transaction,
    action: &str,
) -> DbResult<()> {
    for child in list_tables_for_ddl(ctx, db, tx).await? {
        if !child.name.eq_ignore_ascii_case(name)
            && let Some(fk) = child
                .foreign_keys
                .iter()
                .find(|f| f.ref_table.eq_ignore_ascii_case(name))
        {
            return Err(DbError::ForeignKeyReferenced(format!(
                "cannot {action} table '{name}': referenced by foreign key '{}' on '{}'",
                fk.name, child.name
            )));
        }
    }
    Ok(())
}
async fn execute_drop(
    ctx: &ExecCtx<'_>,
    tx: &mut Transaction,
    object_type: ObjectType,
    if_exists: bool,
    names: Vec<ObjectName>,
    table: Option<ObjectName>,
) -> DbResult<ExecutionOutput> {
    match object_type {
        ObjectType::Database | ObjectType::Schema => {
            for n in names {
                let db_name = object_name_last(&n);
                ctx.tenant.check_privilege(&db_name, None, Privilege::Ddl)?;
                for tid in ctx
                    .catalog
                    .drop_database_returning_table_ids(
                        ctx.tenant.tenant_id,
                        &db_name,
                        if_exists,
                        tx,
                        ctx.lock_mgr,
                    )
                    .await?
                {
                    delete_prefix(
                        ctx,
                        tx,
                        &encode_table_all_data_prefix(ctx.tenant.tenant_id, tid),
                    )
                    .await?;
                    ctx.catalog
                        .invalidate_table_caches(ctx.tenant.tenant_id, tid);
                    if let Some(aa) = ctx.auto_analyze {
                        aa.remove_table(ctx.tenant.tenant_id, tid);
                    }
                }
            }
        }
        ObjectType::Table => {
            for n in names {
                let (eff_db, tn) = resolve_db_and_table(ctx.database, &n)?;
                ctx.tenant
                    .check_privilege(&eff_db, Some(&tn), Privilege::Ddl)?;
                if ctx
                    .catalog
                    .get_table_for_update(ctx.tenant.tenant_id, &eff_db, &tn, tx, ctx.lock_mgr)
                    .await?
                    .is_some()
                {
                    check_referencing_tables(ctx, &eff_db, &tn, tx, "drop").await?;
                }
                if let Some(s) = ctx
                    .catalog
                    .drop_table(
                        ctx.tenant.tenant_id,
                        &eff_db,
                        &tn,
                        if_exists,
                        tx,
                        ctx.lock_mgr,
                    )
                    .await?
                {
                    delete_prefix(
                        ctx,
                        tx,
                        &encode_table_all_data_prefix(ctx.tenant.tenant_id, s.table_id),
                    )
                    .await?;
                    ctx.catalog
                        .invalidate_table_caches(ctx.tenant.tenant_id, s.table_id);
                    if let Some(aa) = ctx.auto_analyze {
                        aa.remove_table(ctx.tenant.tenant_id, s.table_id);
                    }
                }
            }
        }
        ObjectType::View => {
            for n in names {
                let (eff_db, vn) = resolve_db_and_table(ctx.database, &n)?;
                ctx.tenant
                    .check_privilege(&eff_db, Some(&vn), Privilege::Ddl)?;
                ctx.catalog
                    .drop_view(
                        ctx.tenant.tenant_id,
                        &eff_db,
                        &vn,
                        if_exists,
                        tx,
                        ctx.lock_mgr,
                    )
                    .await?;
            }
        }
        ObjectType::Index => {
            // BUG-130: Honor `ON [db.]table` when present instead of scanning all tables and
            // silently dropping another table's index / UNIQUE constraint.
            if let Some(ref tbl_obj) = table {
                let (tbl_db, tname) = resolve_db_and_table(ctx.database, tbl_obj)?;
                ctx.tenant
                    .check_privilege(&tbl_db, Some(&tname), Privilege::Ddl)?;
                for n in names {
                    let idx_name = if n.0.len() >= 2 {
                        let (idx_db, iname) = resolve_db_and_table(ctx.database, &n)?;
                        if !idx_db.eq_ignore_ascii_case(&tbl_db) {
                            return Err(DbError::SemanticError(format!(
                                "conflicting database qualifiers '{idx_db}' and '{tbl_db}' in DROP INDEX"
                            )));
                        }
                        iname
                    } else {
                        object_name_last(&n)
                    };
                    let Some(mut s) = ctx
                        .catalog
                        .get_table_for_update(
                            ctx.tenant.tenant_id,
                            &tbl_db,
                            &tname,
                            tx,
                            ctx.lock_mgr,
                        )
                        .await?
                    else {
                        if if_exists {
                            continue;
                        }
                        return Err(DbError::TableNotFound(tname.clone()));
                    };
                    if let Some(pos) = s
                        .indexes
                        .iter()
                        .position(|i| i.name.eq_ignore_ascii_case(&idx_name))
                    {
                        let rem = s.indexes.remove(pos);
                        drop_index_data(ctx, tx, s.table_id, rem.index_id, &rem.kind).await?;
                        ctx.catalog
                            .save_table_schema(ctx.tenant.tenant_id, &s, tx, ctx.lock_mgr)
                            .await?;
                    } else if !if_exists {
                        return Err(DbError::IndexNotFound(idx_name));
                    }
                }
            } else {
                for n in names {
                    let (eff_db, idx_name) = resolve_db_and_table(ctx.database, &n)?;
                    let mut found = false;
                    if let Some(tname) = ctx
                        .catalog
                        .list_tables(ctx.tenant.tenant_id, &eff_db, Some(tx))
                        .await?
                        .into_iter()
                        .find(|s| {
                            s.indexes
                                .iter()
                                .any(|i| i.name.eq_ignore_ascii_case(&idx_name))
                        })
                        .map(|s| s.name)
                    {
                        ctx.tenant
                            .check_privilege(&eff_db, Some(&tname), Privilege::Ddl)?;
                        if let Some(mut s) = ctx
                            .catalog
                            .get_table_for_update(
                                ctx.tenant.tenant_id,
                                &eff_db,
                                &tname,
                                tx,
                                ctx.lock_mgr,
                            )
                            .await?
                            && let Some(pos) = s
                                .indexes
                                .iter()
                                .position(|i| i.name.eq_ignore_ascii_case(&idx_name))
                        {
                            let rem = s.indexes.remove(pos);
                            drop_index_data(ctx, tx, s.table_id, rem.index_id, &rem.kind).await?;
                            ctx.catalog
                                .save_table_schema(ctx.tenant.tenant_id, &s, tx, ctx.lock_mgr)
                                .await?;
                            found = true;
                        }
                    }
                    if !found && !if_exists {
                        return Err(DbError::IndexNotFound(idx_name));
                    }
                }
            }
        }
        other => return Err(DbError::Unsupported(format!("DROP {other:?}"))),
    }
    Ok(ExecutionOutput::empty_ok(tx.read_ts))
}
fn expr_sql_refs_col(sql_e: &str, col_name: &str) -> bool {
    parse_single_expr(sql_e).ok().is_some_and(|pe| {
        visit_expressions(&*pe, |e| match e {
            Expr::Identifier(id) if id.value.eq_ignore_ascii_case(col_name) => {
                ControlFlow::Break(())
            }
            Expr::CompoundIdentifier(ids)
                if ids
                    .last()
                    .is_some_and(|id| id.value.eq_ignore_ascii_case(col_name)) =>
            {
                ControlFlow::Break(())
            }
            _ => ControlFlow::Continue(()),
        })
        .is_break()
    })
}
async fn rename_column_refs_in_schema(
    ctx: &ExecCtx<'_>,
    tx: &mut Transaction,
    schema: &mut TableSchema,
    old_name: &str,
    new_name: &str,
) -> DbResult<()> {
    if let Some(ck) = schema
        .check_constraints
        .iter()
        .find(|c| expr_sql_refs_col(&c.expr_sql, old_name))
    {
        return Err(DbError::SemanticError(format!(
            "cannot rename column '{old_name}': referenced by CHECK constraint '{}'",
            ck.name
        )));
    }
    if let Some(gc) = schema.columns.iter().find(|c| {
        !c.name.eq_ignore_ascii_case(new_name)
            && c.generated
                .as_ref()
                .is_some_and(|g| expr_sql_refs_col(&g.expr_sql, old_name))
    }) {
        return Err(DbError::SemanticError(format!(
            "cannot rename column '{old_name}': referenced by generated column '{}'",
            gc.name
        )));
    }
    if let Some(idx) = schema.indexes.iter().find(|i| matches!(&i.kind, IndexKind::Functional { expr_sql } | IndexKind::MultiValued { expr_sql, .. } if expr_sql_refs_col(expr_sql, old_name))) { return Err(DbError::SemanticError(format!("cannot rename column '{old_name}': referenced by expression index '{}'", idx.name))); }
    for pk in &mut schema.primary_key {
        if pk.eq_ignore_ascii_case(old_name) {
            *pk = new_name.into();
        }
    }
    for idx in &mut schema.indexes {
        for c in &mut idx.columns {
            if c.eq_ignore_ascii_case(old_name) {
                *c = new_name.into();
            }
        }
    }
    let tbl_name = schema.name.clone();
    for fk in &mut schema.foreign_keys {
        for c in &mut fk.columns {
            if c.eq_ignore_ascii_case(old_name) {
                *c = new_name.into();
            }
        }
        if fk.ref_table.eq_ignore_ascii_case(&tbl_name) {
            for rc in &mut fk.ref_columns {
                if rc.eq_ignore_ascii_case(old_name) {
                    *rc = new_name.into();
                }
            }
        }
    }
    let tbp = encode_table_db_prefix(ctx.tenant.tenant_id, schema.db_id);
    let mut child_keys: Vec<Bytes> = tx
        .scan_at(
            ctx.scoped,
            &tbp,
            &prefix_end(&tbp).unwrap(),
            ctx.engine.visible_lsn(),
        )
        .await?
        .into_iter()
        .filter_map(|(ck, cv)| {
            let cs: TableSchema = dec_json(&cv).ok()?;
            (cs.table_id != schema.table_id
                && cs.foreign_keys.iter().any(|fk| {
                    fk.ref_table.eq_ignore_ascii_case(&tbl_name)
                        && fk
                            .ref_columns
                            .iter()
                            .any(|rc| rc.eq_ignore_ascii_case(old_name))
                }))
            .then_some(ck)
        })
        .collect();
    child_keys.sort();
    for ck in child_keys {
        if let Some(cv) = tx
            .lock_and_get_latest(
                ctx.engine,
                ctx.scoped,
                ctx.lock_mgr,
                ck.clone(),
                LockMode::Exclusive,
            )
            .await?
        {
            let (mut cs, mut changed) = (dec_json::<TableSchema>(&cv)?, false);
            for fk in &mut cs.foreign_keys {
                if fk.ref_table.eq_ignore_ascii_case(&tbl_name) {
                    for rc in &mut fk.ref_columns {
                        if rc.eq_ignore_ascii_case(old_name) {
                            *rc = new_name.into();
                            changed = true;
                        }
                    }
                }
            }
            if changed {
                tx.put(ctx.engine, ctx.scoped, ctx.lock_mgr, ck, enc_json(&cs)?)
                    .await?;
            }
        }
    }
    Ok(())
}
async fn write_cell_blob(
    ctx: &ExecCtx<'_>,
    tx: &mut Transaction,
    schema: &TableSchema,
    epk: &[u8],
    col_id: u16,
    old_cell: &StoredCell,
    datum: &Datum,
) -> DbResult<StoredCell> {
    if let StoredCell::BlobRef(old_br) = old_cell {
        tx.delete(
            ctx.engine,
            ctx.scoped,
            ctx.lock_mgr,
            encode_blob_key(ctx.tenant.tenant_id, schema.table_id, epk, old_br.col_id),
        )
        .await?;
    }
    Ok(match datum {
        Datum::Jsonb(jb) if jb.len() > schema.blob_inline_threshold_bytes => {
            let nr = BlobRef {
                col_id,
                byte_len: jb.len() as u32,
                fingerprint: jb.fingerprint(),
            };
            tx.put(
                ctx.engine,
                ctx.scoped,
                ctx.lock_mgr,
                encode_blob_key(ctx.tenant.tenant_id, schema.table_id, epk, col_id),
                jb.as_bytes().clone(),
            )
            .await?;
            StoredCell::BlobRef(nr)
        }
        d => StoredCell::Inline(d.clone()),
    })
}
#[allow(clippy::too_many_arguments)]
async fn apply_modify_or_change_column(
    ctx: &ExecCtx<'_>,
    tx: &mut Transaction,
    schema: &mut TableSchema,
    pfx: &[u8],
    old_name: &str,
    new_name: &str,
    declared_dt: &sqlparser::ast::DataType,
    options: Vec<ColumnOption>,
) -> DbResult<()> {
    let new_dt = sql_type_to_data_type(declared_dt)?;
    if schema.has_implicit_rowid && old_name.eq_ignore_ascii_case("_rowid") {
        return Err(DbError::SemanticError(
            "cannot modify implicit '_rowid' column".into(),
        ));
    }
    let pos = schema
        .column_index(old_name)
        .ok_or_else(|| DbError::ColumnNotFound(old_name.into()))?;
    if schema.columns[pos].generated.is_some() {
        return Err(DbError::Unsupported(format!(
            "cannot MODIFY/CHANGE generated column '{old_name}'"
        )));
    }
    let renaming = !old_name.eq_ignore_ascii_case(new_name);
    if renaming
        && (new_name.eq_ignore_ascii_case("_rowid") || schema.column_index(new_name).is_some())
    {
        return Err(DbError::SemanticError(format!(
            "invalid or duplicate column '{new_name}'"
        )));
    }
    let (is_pk, old_collation) = (
        schema
            .primary_key
            .iter()
            .any(|p| p.eq_ignore_ascii_case(old_name)),
        schema.columns[pos].collation,
    );
    let mut o = parse_col_opts(
        &new_dt,
        old_collation,
        !is_pk,
        is_pk,
        false,
        true,
        options.into_iter().map(|x| (None, x)).collect(),
        new_name,
        &mut Vec::new(),
        &mut Vec::new(),
    )?;
    if !o.explicit_coll {
        if !matches!(
            new_dt,
            DataType::Varchar(_) | DataType::Text | DataType::Enum(_)
        ) {
            o.collation = Collation::Utf8mb4Bin;
        } else if !matches!(
            schema.columns[pos].data_type,
            DataType::Varchar(_) | DataType::Text | DataType::Enum(_)
        ) {
            o.collation = schema.default_collation;
        }
    }
    let (nullable, def_sql, auto_inc, on_upd, collation) =
        (o.nullable, o.def_sql, o.auto_inc, o.on_upd, o.collation);
    if is_pk && (schema.columns[pos].data_type != new_dt || old_collation != collation) {
        return Err(DbError::SemanticError(format!(
            "cannot change data type or collation of PRIMARY KEY column '{old_name}'"
        )));
    }
    // BUG-38b: Reject changing a JSON column to non-JSON while an inverted index references it.
    if new_dt != DataType::Json
        && schema.indexes.iter().any(|i| {
            matches!(i.kind, IndexKind::Inverted(_))
                && i.columns.iter().any(|c| c.eq_ignore_ascii_case(old_name))
        })
    {
        return Err(DbError::SemanticError(format!(
            "cannot change column '{old_name}' from JSON to {new_dt} while referenced by an inverted index"
        )));
    }
    let type_or_coll_changed =
        schema.columns[pos].data_type != new_dt || old_collation != collation;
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
    let (old_nullable, old_auto_inc) = (
        schema.columns[pos].nullable,
        schema.columns[pos].auto_increment,
    );
    if renaming {
        rename_column_refs_in_schema(ctx, tx, schema, old_name, new_name).await?;
    }
    let c = &mut schema.columns[pos];
    c.name = new_name.to_string();
    c.data_type = new_dt;
    c.declared_type = declared_column_type(declared_dt);
    c.nullable = nullable;
    c.default_expr_sql = def_sql;
    c.auto_increment = auto_inc;
    c.on_update_precision = on_upd;
    c.collation = collation;
    validate_enum_definition(&schema.columns[pos])?;
    let (mut max_pos_ai, mut scanned_ai) = (0u64, false);
    if type_or_coll_changed || (old_nullable && !nullable) {
        scanned_ai = true;
        let (has_gen, has_stored_gen) = (
            schema.has_generated_columns(),
            schema
                .columns
                .iter()
                .any(|c| c.generated.as_ref().is_some_and(|g| g.stored)),
        );
        let track_fk =
            type_or_coll_changed && (!schema.foreign_keys.is_empty() || schema.has_inbound_fks);
        let mut changed_fk_rows = Vec::new();
        for (rk, rv) in tx
            .scan_at(
                ctx.scoped,
                pfx,
                &prefix_end(pfx).unwrap(),
                ctx.engine.visible_lsn(),
            )
            .await?
        {
            let epk = &rk[pfx.len()..];
            let mut row =
                decode_row_with_pruning(ctx, Some(tx), schema, epk, &rv, None, true).await?;
            let old_row = track_fk.then(|| row.clone());
            let val = cast_column(&row[pos], &schema.columns[pos])?;
            if !nullable && val.is_null() {
                return Err(DbError::NotNullViolation(new_name.into()));
            }
            if auto_inc
                && !old_auto_inc
                && let Some(v) = val.as_decimal().and_then(|d| d.to_u64())
            {
                max_pos_ai = max_pos_ai.max(v);
            }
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
            while cells.len() < schema.columns.len() {
                cells.push(StoredCell::Inline(Datum::Null));
            }
            cells[pos] = write_cell_blob(
                ctx,
                tx,
                schema,
                epk,
                schema.columns[pos].col_id,
                &cells[pos],
                &row[pos],
            )
            .await?;
            if has_stored_gen {
                for (gi, col) in schema.columns.iter().enumerate() {
                    if col.generated.as_ref().is_some_and(|g| g.stored) {
                        cells[gi] =
                            write_cell_blob(ctx, tx, schema, epk, col.col_id, &cells[gi], &row[gi])
                                .await?;
                    }
                }
            }
            tx.put(
                ctx.engine,
                ctx.scoped,
                ctx.lock_mgr,
                rk,
                encode_row_cells(&cells),
            )
            .await?;
            if let Some(orow) = old_row {
                changed_fk_rows.push((orow, row));
            }
        }
        if type_or_coll_changed {
            let affected: Vec<IndexDef> = schema.indexes.iter().filter(|i| i.columns.iter().any(|c| c.eq_ignore_ascii_case(new_name)) || matches!(&i.kind, IndexKind::Functional { expr_sql } | IndexKind::MultiValued { expr_sql, .. } if expr_sql_refs_col(expr_sql, new_name)) || has_gen).cloned().collect();
            for idx in affected {
                drop_index_data(ctx, tx, schema.table_id, idx.index_id, &idx.kind).await?;
                backfill_index(ctx, tx, schema, &idx).await?;
            }
            if !schema.foreign_keys.is_empty() || schema.has_inbound_fks {
                ctx.catalog
                    .save_table_schema(ctx.tenant.tenant_id, schema, tx, ctx.lock_mgr)
                    .await?;
            }
            if old_collation != collation && schema.has_inbound_fks {
                for child in list_tables_for_ddl(ctx, ctx.database, tx).await? {
                    if !child.foreign_keys.iter().any(|fk| {
                        fk.ref_table.eq_ignore_ascii_case(&schema.name)
                            && fk
                                .ref_columns
                                .iter()
                                .any(|rc| rc.eq_ignore_ascii_case(new_name))
                    }) {
                        continue;
                    }
                    let Some(lc) = ctx
                        .catalog
                        .get_table_for_dml(
                            ctx.tenant.tenant_id,
                            ctx.database,
                            &child.name,
                            tx,
                            ctx.lock_mgr,
                        )
                        .await?
                    else {
                        continue;
                    };
                    let cpfx = encode_table_row_prefix(ctx.tenant.tenant_id, lc.table_id);
                    for (crk, crv) in tx
                        .scan_at(
                            ctx.scoped,
                            &cpfx,
                            &prefix_end(&cpfx).unwrap(),
                            ctx.engine.visible_lsn(),
                        )
                        .await?
                    {
                        let crow = decode_row_with_pruning(
                            ctx,
                            Some(tx),
                            &lc,
                            &crk[cpfx.len()..],
                            &crv,
                            None,
                            true,
                        )
                        .await?;
                        validate_child_foreign_keys(ctx, tx, &lc, &crow).await?;
                    }
                }
            }
            if !changed_fk_rows.is_empty() {
                let trans: Vec<(&Row, &Row)> =
                    changed_fk_rows.iter().map(|(o, n)| (o, n)).collect();
                enforce_parent_foreign_keys_batch(ctx, tx, schema, &trans, 0).await?;
                for (_, nrow) in &changed_fk_rows {
                    validate_child_foreign_keys(ctx, tx, schema, nrow).await?;
                }
            }
        }
    }
    if auto_inc && !old_auto_inc {
        if !scanned_ai {
            let mut mask = vec![false; schema.columns.len()];
            mask[pos] = true;
            for (rk, rv) in tx
                .scan_at(
                    ctx.scoped,
                    pfx,
                    &prefix_end(pfx).unwrap(),
                    ctx.engine.visible_lsn(),
                )
                .await?
            {
                let row =
                    decode_row_with_mask(ctx, Some(tx), schema, &rk[pfx.len()..], &rv, &mask, true)
                        .await?;
                if let Some(v) = row[pos].as_decimal().and_then(|d| d.to_u64()) {
                    max_pos_ai = max_pos_ai.max(v);
                }
            }
        }
        if max_pos_ai > 0 {
            allocate_auto_increment(ctx, tx, schema.table_id, Some(max_pos_ai)).await?;
        }
    }
    Ok(())
}
async fn find_max_auto_inc_in_table(
    ctx: &ExecCtx<'_>,
    tx: &Transaction,
    schema: &TableSchema,
    col_idx: usize,
) -> DbResult<u64> {
    let (pfx, scan_ts) = (
        encode_table_row_prefix(ctx.tenant.tenant_id, schema.table_id),
        ctx.engine.visible_lsn(),
    );
    let end = prefix_end(&pfx).unwrap();
    let (mut mask, mut row_buf, mut blobs_buf) = (
        vec![false; schema.columns.len()],
        Vec::with_capacity(schema.columns.len()),
        Vec::new(),
    );
    mask[col_idx] = true;
    if !schema.has_implicit_rowid
        && schema.primary_key.len() == 1
        && schema.primary_key[0].eq_ignore_ascii_case(&schema.columns[col_idx].name)
    {
        if let Some((_, rv)) = tx
            .scan_at_ordered(ctx.scoped, &pfx, &end, scan_ts, Some(1), true)
            .await?
            .first()
        {
            decode_row_into(
                rv,
                schema.columns.len(),
                Some(&mask),
                &mut row_buf,
                &mut blobs_buf,
            )?;
            return Ok(row_buf[col_idx]
                .as_decimal()
                .and_then(|d| d.to_u64())
                .unwrap_or(0));
        }
        return Ok(0);
    }
    let batch_bytes = (ctx
        .tenant
        .quota
        .max_query_memory_bytes
        .min(ctx.tenant.quota.max_tenant_memory_bytes)
        .max(64 * 1024) as usize
        / 8)
    .clamp(64 * 1024, 1024 * 1024);
    let (mut cursor, mut max_val) = (pfx, 0u64);
    loop {
        ctx.qos.check_deadline()?;
        let page = tx
            .scan_at_budgeted(ctx.scoped, &cursor, &end, scan_ts, 512, batch_bytes)
            .await?;
        if page.entries.is_empty() {
            break;
        }
        let (last_k, has_more) = (page.entries.last().unwrap().0.clone(), page.has_more);
        for (_, rv) in &page.entries {
            decode_row_into(
                rv,
                schema.columns.len(),
                Some(&mask),
                &mut row_buf,
                &mut blobs_buf,
            )?;
            if let Some(v) = row_buf[col_idx].as_decimal().and_then(|d| d.to_u64()) {
                max_val = max_val.max(v);
            }
        }
        if !has_more {
            break;
        }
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
    position: Option<MySQLColumnPosition>,
) -> DbResult<()> {
    let Some(position) = position else {
        return Ok(());
    };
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
        tx.put(
            ctx.engine,
            ctx.scoped,
            ctx.lock_mgr,
            key,
            encode_row_cells(&cells),
        )
        .await?;
    }
    let moved = schema.columns.remove(from);
    schema.columns.insert(to, moved);
    Ok(())
}
async fn execute_alter_table(
    ctx: &ExecCtx<'_>,
    tx: &mut Transaction,
    table_name: &str,
    ops: Vec<AlterTableOperation>,
) -> DbResult<ExecutionOutput> {
    ctx.tenant
        .check_privilege(ctx.database, Some(table_name), Privilege::Ddl)?;
    let mut schema = ctx
        .catalog
        .get_table_for_update(
            ctx.tenant.tenant_id,
            ctx.database,
            table_name,
            tx,
            ctx.lock_mgr,
        )
        .await?
        .ok_or_else(|| DbError::TableNotFound(table_name.into()))?;
    ensure_no_concurrent_table_writes(ctx, tx, schema.table_id, &schema.name).await?;
    let pfx = encode_table_row_prefix(ctx.tenant.tenant_id, schema.table_id);
    let (mut renamed_table_to, mut schema_changed) = (None, false);
    for op in ops {
        if !matches!(op, AlterTableOperation::AutoIncrement { .. }) {
            schema_changed = true;
        }
        match op {
            AlterTableOperation::AddColumn {
                column_def,
                column_position,
                ..
            } => {
                let cname = ident_name(&column_def.name);
                if cname.eq_ignore_ascii_case("_rowid") {
                    return Err(DbError::SemanticError(
                        "column name '_rowid' is reserved".into(),
                    ));
                }
                if schema.column_index(&cname).is_some() {
                    return Err(DbError::SemanticError(format!(
                        "duplicate column '{cname}'"
                    )));
                }
                let dt = sql_type_to_data_type(&column_def.data_type)?;
                let def_coll = if matches!(
                    dt,
                    DataType::Varchar(_) | DataType::Text | DataType::Enum(_)
                ) {
                    schema.default_collation
                } else {
                    Collation::Utf8mb4Bin
                };
                let o = parse_col_opts(
                    &dt,
                    def_coll,
                    true,
                    false,
                    false,
                    false,
                    column_def
                        .options
                        .into_iter()
                        .map(|x| (x.name, x.option))
                        .collect(),
                    &cname,
                    &mut Vec::new(),
                    &mut Vec::new(),
                )?;
                let column = ColumnDef {
                    col_id: schema.next_col_id,
                    name: cname.clone(),
                    data_type: dt,
                    declared_type: declared_column_type(&column_def.data_type),
                    nullable: o.nullable,
                    default_expr_sql: o.def_sql,
                    on_update_precision: o.on_upd,
                    auto_increment: false,
                    generated: None,
                    collation: o.collation,
                };
                validate_enum_definition(&column)?;
                let def_val = default_column_value(&column)?;
                let existing = tx
                    .scan_at(
                        ctx.scoped,
                        &pfx,
                        &prefix_end(&pfx).unwrap(),
                        ctx.engine.visible_lsn(),
                    )
                    .await?;
                if !existing.is_empty() {
                    if !o.nullable && def_val.is_null() {
                        return Err(DbError::NotNullViolation(cname));
                    }
                    if !def_val.is_null() {
                        let pre_len = schema.columns.len();
                        for (rk, rv) in existing {
                            let mut cells = decode_row_cells_bytes(&rv)?;
                            cells.resize(pre_len, StoredCell::Inline(Datum::Null));
                            let cell = write_cell_blob(
                                ctx,
                                tx,
                                &schema,
                                &rk[pfx.len()..],
                                column.col_id,
                                &StoredCell::Inline(Datum::Null),
                                &def_val,
                            )
                            .await?;
                            cells.push(cell);
                            tx.put(
                                ctx.engine,
                                ctx.scoped,
                                ctx.lock_mgr,
                                rk,
                                encode_row_cells(&cells),
                            )
                            .await?;
                        }
                    }
                }
                schema.columns.push(column);
                schema.next_col_id += 1;
                reposition_column(ctx, tx, &mut schema, &pfx, &cname, column_position).await?;
            }
            AlterTableOperation::ModifyColumn {
                col_name,
                data_type,
                options,
                column_position,
            } => {
                let cn = ident_name(&col_name);
                apply_modify_or_change_column(
                    ctx,
                    tx,
                    &mut schema,
                    &pfx,
                    &cn,
                    &cn,
                    &data_type,
                    options,
                )
                .await?;
                reposition_column(ctx, tx, &mut schema, &pfx, &cn, column_position).await?;
            }
            AlterTableOperation::ChangeColumn {
                old_name,
                new_name,
                data_type,
                options,
                column_position,
            } => {
                let (on, nn) = (ident_name(&old_name), ident_name(&new_name));
                apply_modify_or_change_column(
                    ctx,
                    tx,
                    &mut schema,
                    &pfx,
                    &on,
                    &nn,
                    &data_type,
                    options,
                )
                .await?;
                reposition_column(ctx, tx, &mut schema, &pfx, &nn, column_position).await?;
            }
            AlterTableOperation::RenameColumn {
                old_column_name,
                new_column_name,
            } => {
                let (on, nn) = (ident_name(&old_column_name), ident_name(&new_column_name));
                if schema.has_implicit_rowid && on.eq_ignore_ascii_case("_rowid") {
                    return Err(DbError::SemanticError(
                        "cannot rename implicit '_rowid' column".into(),
                    ));
                }
                let pos = schema
                    .column_index(&on)
                    .ok_or_else(|| DbError::ColumnNotFound(on.clone()))?;
                if !on.eq_ignore_ascii_case(&nn)
                    && (nn.eq_ignore_ascii_case("_rowid") || schema.column_index(&nn).is_some())
                {
                    return Err(DbError::SemanticError(format!(
                        "invalid or duplicate column '{nn}'"
                    )));
                }
                rename_column_refs_in_schema(ctx, tx, &mut schema, &on, &nn).await?;
                schema.columns[pos].name = nn;
            }
            AlterTableOperation::AlterColumn { column_name, op } => {
                let cname = ident_name(&column_name);
                let pos = schema
                    .column_index(&cname)
                    .ok_or_else(|| DbError::ColumnNotFound(cname.clone()))?;
                match op {
                    AlterColumnOperation::SetDefault { value } => {
                        schema.columns[pos].default_expr_sql = Some(value.to_string())
                    }
                    AlterColumnOperation::DropDefault => {
                        schema.columns[pos].default_expr_sql = None
                    }
                    AlterColumnOperation::DropNotNull => {
                        if schema
                            .primary_key
                            .iter()
                            .any(|p| p.eq_ignore_ascii_case(&cname))
                        {
                            return Err(DbError::SemanticError(format!(
                                "PRIMARY KEY column '{cname}' cannot be nullable"
                            )));
                        }
                        schema.columns[pos].nullable = true;
                    }
                    AlterColumnOperation::SetNotNull => {
                        for (rk, rv) in tx
                            .scan_at(
                                ctx.scoped,
                                &pfx,
                                &prefix_end(&pfx).unwrap(),
                                ctx.engine.visible_lsn(),
                            )
                            .await?
                        {
                            if decode_row_with_pruning(
                                ctx,
                                Some(tx),
                                &schema,
                                &rk[pfx.len()..],
                                &rv,
                                None,
                                true,
                            )
                            .await?[pos]
                                .is_null()
                            {
                                return Err(DbError::NotNullViolation(cname));
                            }
                        }
                        schema.columns[pos].nullable = false;
                    }
                    AlterColumnOperation::SetDataType { data_type, .. } => {
                        let mut opts = Vec::new();
                        if !schema.columns[pos].nullable {
                            opts.push(ColumnOption::NotNull);
                        }
                        if let Some(ds) = &schema.columns[pos].default_expr_sql
                            && let Ok(pe) = parse_single_expr(ds)
                        {
                            opts.push(ColumnOption::Default((*pe).clone()));
                        }
                        if schema.columns[pos].auto_increment {
                            opts.push(ColumnOption::DialectSpecific(vec![
                                sqlparser::tokenizer::Token::make_word("AUTO_INCREMENT", None),
                            ]));
                        }
                        apply_modify_or_change_column(
                            ctx,
                            tx,
                            &mut schema,
                            &pfx,
                            &cname,
                            &cname,
                            &data_type,
                            opts,
                        )
                        .await?;
                    }
                    other => return Err(DbError::Unsupported(format!("ALTER COLUMN {other}"))),
                }
                validate_enum_definition(&schema.columns[pos])?;
            }
            AlterTableOperation::RenameTable { table_name: target } => {
                let (new_db, new_t) = match target {
                    RenameTableNameKind::As(n) | RenameTableNameKind::To(n) => {
                        resolve_db_and_table(ctx.database, &n)?
                    }
                };
                if !new_db.eq_ignore_ascii_case(ctx.database) {
                    return Err(DbError::Unsupported(
                        "cross-database RENAME TABLE is not supported".into(),
                    ));
                }
                ctx.tenant
                    .check_privilege(ctx.database, Some(&new_t), Privilege::Ddl)?;
                renamed_table_to = Some(new_t);
            }
            AlterTableOperation::DropColumn {
                column_names,
                if_exists,
                ..
            } => {
                for cn in column_names {
                    let cname = ident_name(&cn);
                    if let Some(pos) = schema.column_index(&cname) {
                        if schema
                            .primary_key
                            .iter()
                            .any(|p| p.eq_ignore_ascii_case(&cname))
                        {
                            return Err(DbError::SemanticError(format!(
                                "cannot drop PRIMARY KEY column '{cname}'"
                            )));
                        }
                        if schema
                            .foreign_keys
                            .iter()
                            .any(|f| f.columns.iter().any(|c| c.eq_ignore_ascii_case(&cname)))
                        {
                            return Err(DbError::SemanticError(format!(
                                "cannot drop foreign key column '{cname}': drop constraint first"
                            )));
                        }
                        for child in list_tables_for_ddl(ctx, ctx.database, tx).await? {
                            if child.foreign_keys.iter().any(|f| {
                                f.ref_table.eq_ignore_ascii_case(&schema.name)
                                    && f.ref_columns.iter().any(|c| c.eq_ignore_ascii_case(&cname))
                            }) {
                                return Err(DbError::ForeignKeyReferenced(format!(
                                    "cannot drop column '{cname}': referenced by foreign key"
                                )));
                            }
                        }
                        if let Some(ck) = schema
                            .check_constraints
                            .iter()
                            .find(|c| expr_sql_refs_col(&c.expr_sql, &cname))
                        {
                            return Err(DbError::SemanticError(format!(
                                "cannot drop column '{cname}': referenced by CHECK constraint '{}'",
                                ck.name
                            )));
                        }
                        if let Some(gc) = schema.columns.iter().find(|c| {
                            !c.name.eq_ignore_ascii_case(&cname)
                                && c.generated
                                    .as_ref()
                                    .is_some_and(|g| expr_sql_refs_col(&g.expr_sql, &cname))
                        }) {
                            return Err(DbError::SemanticError(format!(
                                "cannot drop column '{cname}': referenced by generated column '{}'",
                                gc.name
                            )));
                        }
                        let mut drop_idxs = Vec::new();
                        schema.indexes.retain(|i| {
                        let u = i.columns.iter().any(|c| c.eq_ignore_ascii_case(&cname)) || matches!(&i.kind, IndexKind::Functional { expr_sql } | IndexKind::MultiValued { expr_sql, .. } if expr_sql_refs_col(expr_sql, &cname));
                        if u { drop_idxs.push((i.index_id, i.kind.clone())); } !u });
                        for (iid, kind) in drop_idxs {
                            drop_index_data(ctx, tx, schema.table_id, iid, &kind).await?;
                        }
                        let rem_col = schema.columns.remove(pos);
                        for (rk, rv) in tx
                            .scan_at(
                                ctx.scoped,
                                &pfx,
                                &prefix_end(&pfx).unwrap(),
                                ctx.engine.visible_lsn(),
                            )
                            .await?
                        {
                            let mut cells = decode_row_cells_bytes(&rv)?;
                            if pos < cells.len() {
                                if let StoredCell::BlobRef(_) = cells.remove(pos) {
                                    tx.delete(
                                        ctx.engine,
                                        ctx.scoped,
                                        ctx.lock_mgr,
                                        encode_blob_key(
                                            ctx.tenant.tenant_id,
                                            schema.table_id,
                                            &rk[pfx.len()..],
                                            rem_col.col_id,
                                        ),
                                    )
                                    .await?;
                                }
                                tx.put(
                                    ctx.engine,
                                    ctx.scoped,
                                    ctx.lock_mgr,
                                    rk,
                                    encode_row_cells(&cells),
                                )
                                .await?;
                            }
                        }
                    } else if !if_exists {
                        return Err(DbError::ColumnNotFound(cname));
                    }
                }
            }
            AlterTableOperation::DropIndex { name } => {
                let name = ident_name(&name);
                let pos = schema
                    .indexes
                    .iter()
                    .position(|i| i.name.eq_ignore_ascii_case(&name))
                    .ok_or_else(|| DbError::IndexNotFound(name.clone()))?;
                let idx = schema.indexes.remove(pos);
                drop_index_data(ctx, tx, schema.table_id, idx.index_id, &idx.kind).await?;
            }
            AlterTableOperation::AddConstraint { constraint, .. } => match constraint {
                index @ (TableConstraint::Index(_) | TableConstraint::Unique(_)) => {
                    let idx = index_from_constraint(index, &schema.columns, schema.next_index_id)?;
                    if idx.name.eq_ignore_ascii_case("PRIMARY")
                        || schema
                            .indexes
                            .iter()
                            .any(|i| i.name.eq_ignore_ascii_case(&idx.name))
                    {
                        return Err(DbError::IndexExists(idx.name));
                    }
                    backfill_index(ctx, tx, &schema, &idx).await?;
                    schema.next_index_id += 1;
                    schema.indexes.push(idx);
                }
                TableConstraint::Check(chk) => {
                    schema.check_constraints.push(CheckConstraintDef {
                        name: chk.name.map(|n| ident_name(&n)).unwrap_or_else(|| {
                            format!("chk_{}_{}", schema.name, schema.check_constraints.len() + 1)
                        }),
                        expr_sql: chk.expr.to_string(),
                    });
                    for (rk, rv) in tx
                        .scan_at(
                            ctx.scoped,
                            &pfx,
                            &prefix_end(&pfx).unwrap(),
                            ctx.engine.visible_lsn(),
                        )
                        .await?
                    {
                        check_table_constraints(
                            &schema,
                            &decode_row_with_pruning(
                                ctx,
                                Some(tx),
                                &schema,
                                &rk[pfx.len()..],
                                &rv,
                                None,
                                true,
                            )
                            .await?,
                        )?;
                    }
                }
                TableConstraint::ForeignKey(fk) => {
                    let cols: Vec<String> = fk.columns.iter().map(ident_name).collect();
                    let new_fk = resolve_fk_def(
                        ctx,
                        tx,
                        &schema.name,
                        &schema.primary_key,
                        &schema.columns,
                        fk.name.clone().map(|n| ident_name(&n)),
                        cols,
                        fk,
                    )
                    .await?;
                    let parent_schema = if new_fk.ref_table.eq_ignore_ascii_case(&schema.name) {
                        schema.has_inbound_fks = true;
                        None
                    } else {
                        let mut parent = ctx
                            .catalog
                            .get_table_for_update(
                                ctx.tenant.tenant_id,
                                ctx.database,
                                &new_fk.ref_table,
                                tx,
                                ctx.lock_mgr,
                            )
                            .await?
                            .ok_or_else(|| {
                                DbError::ForeignKeyViolation(format!(
                                    "{}: referenced table '{}' not found",
                                    new_fk.name, new_fk.ref_table
                                ))
                            })?;
                        ensure_no_concurrent_table_writes(ctx, tx, parent.table_id, &parent.name)
                            .await?;
                        parent.has_inbound_fks = true;
                        ctx.catalog
                            .save_table_schema(ctx.tenant.tenant_id, &parent, tx, ctx.lock_mgr)
                            .await?;
                        Some(parent)
                    };
                    validate_fk_for_existing_rows_batched(
                        ctx,
                        tx,
                        &schema,
                        parent_schema.as_ref().unwrap_or(&schema),
                        &new_fk,
                    )
                    .await?;
                    schema.foreign_keys.push(new_fk);
                }
                other => {
                    return Err(DbError::Unsupported(format!(
                        "ALTER TABLE ADD CONSTRAINT {other}"
                    )));
                }
            },
            AlterTableOperation::DropConstraint {
                name, if_exists, ..
            } => {
                let (cname, b_fk, b_ck) = (
                    ident_name(&name),
                    schema.foreign_keys.len(),
                    schema.check_constraints.len(),
                );
                schema
                    .foreign_keys
                    .retain(|f| !f.name.eq_ignore_ascii_case(&cname));
                schema
                    .check_constraints
                    .retain(|c| !c.name.eq_ignore_ascii_case(&cname));
                if schema.foreign_keys.len() == b_fk
                    && schema.check_constraints.len() == b_ck
                    && !if_exists
                {
                    return Err(DbError::SemanticError(format!(
                        "constraint '{cname}' not found"
                    )));
                }
            }
            AlterTableOperation::AutoIncrement { value, .. } => {
                let next_v = parse_auto_increment(&value.value)?;
                if let Some(ci) = schema
                    .visible_columns()
                    .into_iter()
                    .find(|(_, c)| c.auto_increment)
                    .map(|(i, _)| i)
                    .or_else(|| schema.columns.iter().position(|c| c.auto_increment))
                {
                    let floor = next_v
                        .max(
                            find_max_auto_inc_in_table(ctx, tx, &schema, ci)
                                .await?
                                .saturating_add(1),
                        )
                        .max(1);
                    if ctx
                        .catalog
                        .advance_reset_sequence(tx, ctx.lock_mgr, schema.table_id, Some(floor - 1))
                        .await?
                        .is_none()
                    {
                        ctx.catalog
                            .raise_auto_increment(ctx.tenant.tenant_id, schema.table_id, floor)
                            .await?;
                    }
                }
            }
            other => return Err(DbError::Unsupported(format!("ALTER TABLE {other}"))),
        }
    }
    if schema_changed {
        ctx.catalog
            .save_table_schema(ctx.tenant.tenant_id, &schema, tx, ctx.lock_mgr)
            .await?;
        if let Some(new_t) = renamed_table_to {
            ctx.catalog
                .rename_table(
                    ctx.tenant.tenant_id,
                    ctx.database,
                    &schema.name,
                    &new_t,
                    tx,
                    ctx.lock_mgr,
                )
                .await?;
        }
        ctx.catalog
            .delete_table_stats_in_tx(
                ctx.tenant.tenant_id,
                schema.db_id,
                schema.table_id,
                tx,
                ctx.lock_mgr,
            )
            .await?;
    }
    Ok(ExecutionOutput {
        executed_ddl: true,
        ..ExecutionOutput::empty_ok(tx.read_ts)
    })
}
fn default_column_value(col: &ColumnDef) -> DbResult<Datum> {
    if let Some(sql) = &col.default_expr_sql {
        return cast_column(
            &eval_expr(&*parse_single_expr(sql)?, &[], &RowScope::default())?,
            col,
        );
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
            return Err(DbError::SemanticError(format!(
                "duplicate ENUM member '{label}'"
            )));
        }
    }
    let value = default_column_value(col)?;
    if matches!(value, Datum::Enum(0, _)) || (!col.nullable && value.is_null()) {
        return Err(DbError::SemanticError(format!(
            "invalid default for '{}'",
            col.name
        )));
    }
    Ok(())
}
fn timestamp_update_precision(ty: &DataType, expr: &Expr) -> DbResult<u8> {
    if matches!(
        ty,
        DataType::Timestamp
            | DataType::DateTime
            | DataType::TimestampFsp(_)
            | DataType::DateTimeFsp(_)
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
    Err(DbError::SemanticError(format!(
        "invalid ON UPDATE {expr} for {ty}"
    )))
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
async fn commit_validated_update(
    ctx: &ExecCtx<'_>,
    tx: &mut Transaction,
    schema: &TableSchema,
    epk: &[u8],
    old_row: &Row,
    old_cells: &[StoredCell],
    new_row: &mut Row,
) -> DbResult<bool> {
    fire_triggers(
        ctx,
        tx,
        schema,
        TriggerTiming::Before,
        TriggerEvent::Update,
        Some(old_row),
        Some(new_row),
    )
    .await?;
    let eff = if schema.has_triggers {
        let Some(lat) = tx
            .lock_and_get_latest(
                ctx.engine,
                ctx.scoped,
                ctx.lock_mgr,
                row_key(ctx, schema.table_id, epk),
                LockMode::Exclusive,
            )
            .await?
        else {
            return Ok(false);
        };
        Some(decode_cells_and_row(ctx, Some(tx), schema, epk, &lat).await?)
    } else {
        None
    };
    let (u_cells, u_row) = eff
        .as_ref()
        .map_or((old_cells, old_row), |(c, r)| (c.as_slice(), r));
    populate_generated_columns(schema, new_row)?;
    check_not_null(schema, new_row)?;
    check_table_constraints(schema, new_row)?;
    let _ = apply_row_update(ctx, tx, schema, epk, u_row, u_cells, new_row).await?;
    enforce_parent_foreign_keys(ctx, tx, schema, u_row, Some(new_row), 0).await?;
    if schema.has_inbound_fks
        && schema
            .foreign_keys
            .iter()
            .any(|f| f.ref_table.eq_ignore_ascii_case(&schema.name))
    {
        let new_epk = encode_table_pk_suffix(schema, new_row);
        if let Some(raw) = tx
            .get_at(
                ctx.scoped,
                &row_key(ctx, schema.table_id, &new_epk),
                ctx.engine.visible_lsn(),
            )
            .await?
        {
            *new_row = decode_cells_and_row(ctx, Some(tx), schema, &new_epk, &raw)
                .await?
                .1;
        }
    }
    validate_child_foreign_keys(ctx, tx, schema, new_row).await?;
    fire_triggers(
        ctx,
        tx,
        schema,
        TriggerTiming::After,
        TriggerEvent::Update,
        Some(u_row),
        Some(new_row),
    )
    .await?;
    Ok(true)
}
async fn delete_locked_row_full(
    ctx: &ExecCtx<'_>,
    tx: &mut Transaction,
    schema: &TableSchema,
    rk: Bytes,
    epk: &[u8],
    old_cells: Vec<StoredCell>,
    old_row: Row,
) -> DbResult<bool> {
    fire_triggers(
        ctx,
        tx,
        schema,
        TriggerTiming::Before,
        TriggerEvent::Delete,
        Some(&old_row),
        None,
    )
    .await?;
    let (ec, er) = if schema.has_triggers {
        let Some(lat) = tx
            .lock_and_get_latest(
                ctx.engine,
                ctx.scoped,
                ctx.lock_mgr,
                rk,
                LockMode::Exclusive,
            )
            .await?
        else {
            return Ok(false);
        };
        decode_cells_and_row(ctx, Some(tx), schema, epk, &lat).await?
    } else {
        (old_cells, old_row)
    };
    delete_row_and_indexes(ctx, tx, schema, &er, &ec).await?;
    enforce_parent_foreign_keys(ctx, tx, schema, &er, None, 0).await?;
    fire_triggers(
        ctx,
        tx,
        schema,
        TriggerTiming::After,
        TriggerEvent::Delete,
        Some(&er),
        None,
    )
    .await?;
    Ok(true)
}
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
    let (scope, col_types, empty_ctes) = (
        table_scope(schema, alias),
        table_col_types(schema),
        CteMap::new(),
    );
    let outer_aliases = HashSet::from([alias.unwrap_or(&schema.name).to_ascii_lowercase()]);
    let (columns, out_rows, _, _) = execute_projection_unified(
        ctx,
        tx,
        returning,
        Cow::Owned(rows),
        &scope,
        &col_types,
        &empty_ctes,
        &outer_aliases,
    )
    .await?;
    Ok(ExecutionOutput {
        columns,
        rows: out_rows,
        rows_affected: affected,
        last_insert_id: last_id,
        lsn,
        new_database: None,
        executed_ddl: false,
        results: Vec::new(),
    })
}
async fn find_insert_conflict(
    ctx: &ExecCtx<'_>,
    tx: &mut Transaction,
    schema: &TableSchema,
    row: &Row,
    check_uk: bool,
) -> DbResult<Option<(Bytes, Bytes)>> {
    if !schema
        .pk_col_indices()
        .into_iter()
        .any(|i| row[i].is_null())
    {
        let epk = encode_table_pk_suffix(schema, row);
        if let Some(raw) = tx
            .lock_and_get_latest(
                ctx.engine,
                ctx.scoped,
                ctx.lock_mgr,
                row_key(ctx, schema.table_id, &epk),
                LockMode::Exclusive,
            )
            .await?
        {
            return Ok(Some((epk, raw)));
        }
    }
    if check_uk
        && let Some(upk) = find_unique_conflict_pk(ctx, tx, schema, row).await?
        && let Some(raw) = tx
            .lock_and_get_latest(
                ctx.engine,
                ctx.scoped,
                ctx.lock_mgr,
                row_key(ctx, schema.table_id, &upk),
                LockMode::Exclusive,
            )
            .await?
    {
        return Ok(Some((upk, raw)));
    }
    Ok(None)
}
async fn execute_insert(
    ctx: &ExecCtx<'_>,
    tx: &mut Transaction,
    ins: Insert,
) -> DbResult<ExecutionOutput> {
    let orig_ctx = ctx;
    let (eff_db, table_name) = match &ins.table {
        TableObject::TableName(n) => resolve_db_and_table(ctx.database, n)?,
        o => return Err(DbError::Unsupported(format!("INSERT target {o}"))),
    };
    let mut lctx = *ctx;
    lctx.database = &eff_db;
    let ctx = &lctx;
    ctx.tenant
        .check_privilege(ctx.database, Some(&table_name), Privilege::Insert)?;
    let (replace_into, ignore_errs, on_dup, returning) = (
        ins.replace_into,
        ins.ignore,
        match ins.on {
            Some(OnInsert::DuplicateKeyUpdate(a)) => Some(a),
            _ => None,
        },
        ins.returning,
    );
    if replace_into || on_dup.is_some() {
        ctx.tenant
            .check_privilege(ctx.database, Some(&table_name), Privilege::Update)?;
    }
    if replace_into {
        ctx.tenant
            .check_privilege(ctx.database, Some(&table_name), Privilege::Delete)?;
    }
    if returning.is_some() {
        ctx.tenant
            .check_privilege(ctx.database, Some(&table_name), Privilege::Select)?;
    }
    let schema = ctx
        .catalog
        .get_table_for_dml(
            ctx.tenant.tenant_id,
            ctx.database,
            &table_name,
            tx,
            ctx.lock_mgr,
        )
        .await?
        .ok_or(DbError::TableNotFound(table_name))?;
    check_tenant_quota(ctx)?;
    let targets: Vec<usize> = if ins.columns.is_empty() {
        schema
            .visible_columns()
            .into_iter()
            .filter(|(_, c)| c.generated.is_none())
            .map(|(i, _)| i)
            .collect()
    } else {
        ins.columns
            .iter()
            .map(|c| {
                let cn = object_name_last(c);
                let ci = schema
                    .column_index(&cn)
                    .ok_or(DbError::ColumnNotFound(cn))?;
                reject_generated_write(&schema, ci)?;
                Ok(ci)
            })
            .collect::<DbResult<_>>()?
    };
    let src = ins
        .source
        .ok_or_else(|| DbError::SyntaxError("INSERT missing source".into()))?;
    let raw_rows: Vec<Vec<Datum>> = match *src.body {
        SetExpr::Values(v) => {
            let (empty_ctes, mut ins_in_sets, mut out) = (
                CteMap::new(),
                InSetScope::new(),
                Vec::with_capacity(v.rows.len()),
            );
            // R2-07: hoist deterministic uncorrelated subqueries once across multi-row INSERT VALUES.
            let mut sq_cache: HashMap<String, Expr> = HashMap::new();
            let multi_row = v.rows.len() > 1;
            for rp in v.rows {
                let mut r = Vec::with_capacity(rp.content.len());
                for e in rp.content {
                    let eff = if expr_has_subquery(&e) {
                        if multi_row && is_deterministic_expr(&e) {
                            let key = e.to_string();
                            if let Some(cached) = sq_cache.get(&key) {
                                cached.clone()
                            } else {
                                let m = materialize_subqueries_impl(
                                    orig_ctx,
                                    Some(tx),
                                    e,
                                    None,
                                    &empty_ctes,
                                    &mut ins_in_sets,
                                )
                                .await?;
                                sq_cache.insert(key, m.clone());
                                m
                            }
                        } else {
                            materialize_subqueries_impl(
                                orig_ctx,
                                Some(tx),
                                e,
                                None,
                                &empty_ctes,
                                &mut ins_in_sets,
                            )
                            .await?
                        }
                    } else {
                        e
                    };
                    r.push(eval_expr(&eff, &[], &RowScope::default())?);
                }
                out.push(r);
            }
            out
        }
        _ => {
            execute_query_with_ctes(orig_ctx, Some(tx), *src, &CteMap::new())
                .await?
                .out
                .rows
        }
    };
    let (want_ret, sp) = (returning.is_some(), tx.savepoint());
    let res: DbResult<(u64, Option<u64>, Vec<Row>)> = async {
        let (mut affected, mut ids, mut ret_rows) = (0u64, InsertIds::default(), Vec::new());
        for in_row in raw_rows {
            ctx.check_timeout()?;
            if in_row.len() != targets.len() {
                return Err(DbError::SemanticError(format!(
                    "column count ({}) != value count ({})",
                    targets.len(),
                    in_row.len()
                )));
            }
            let row_sp = ignore_errs.then(|| tx.savepoint());
            let row_res: DbResult<(u64, InsertIds, Option<Row>)> = async {
                let (mut row, mut prov, mut row_last_id) = (
                    vec![Datum::Null; schema.columns.len()],
                    vec![false; schema.columns.len()],
                    InsertIds::default(),
                );
                for (&ci, val) in targets.iter().zip(in_row) {
                    row[ci] = cast_column(&val, &schema.columns[ci])?;
                    prov[ci] = true;
                }
                for (i, col) in schema.columns.iter().enumerate() {
                    if col.generated.is_none() && !col.auto_increment && !prov[i] {
                        row[i] = default_column_value(col)?;
                    }
                }
                fire_triggers(
                    ctx,
                    tx,
                    &schema,
                    TriggerTiming::Before,
                    TriggerEvent::Insert,
                    None,
                    Some(&mut row),
                )
                .await?;
                let pre_dup =
                    if !replace_into
                        && on_dup.is_some()
                        && schema.columns.iter().enumerate().any(|(i, c)| {
                            c.generated.is_none() && c.auto_increment && row[i].is_null()
                        })
                    {
                        let mut probe = row.clone();
                        let _ = populate_generated_columns(&schema, &mut probe);
                        find_insert_conflict(ctx, tx, &schema, &probe, true).await?
                    } else {
                        None
                    };
                if pre_dup.is_none() {
                    for (i, col) in schema.columns.iter().enumerate() {
                        if col.generated.is_none() && col.auto_increment {
                            assign_auto_inc_col(
                                ctx,
                                tx,
                                schema.table_id,
                                col,
                                &mut row[i],
                                &mut row_last_id,
                            )
                            .await?;
                        }
                    }
                    populate_generated_columns(&schema, &mut row)?;
                } else {
                    let _ = populate_generated_columns(&schema, &mut row);
                }
                let mut row_aff = 0u64;
                if replace_into {
                    check_not_null(&schema, &row)?;
                    check_table_constraints(&schema, &row)?;
                    let (pk_has_null, epk) = (
                        schema
                            .pk_col_indices()
                            .into_iter()
                            .any(|i| row[i].is_null()),
                        encode_table_pk_suffix(&schema, &row),
                    );
                    let mut cpks = Vec::new();
                    if !pk_has_null
                        && tx
                            .lock_and_get_latest(
                                ctx.engine,
                                ctx.scoped,
                                ctx.lock_mgr,
                                row_key(ctx, schema.table_id, &epk),
                                LockMode::Exclusive,
                            )
                            .await?
                            .is_some()
                    {
                        cpks.push(epk);
                    }
                    for upk in find_all_unique_conflict_pks(ctx, tx, &schema, &row).await? {
                        if !cpks.contains(&upk) {
                            cpks.push(upk);
                        }
                    }
                    for cpk in cpks {
                        let crk = row_key(ctx, schema.table_id, &cpk);
                        let Some(old_raw) = tx
                            .lock_and_get_latest(
                                ctx.engine,
                                ctx.scoped,
                                ctx.lock_mgr,
                                crk.clone(),
                                LockMode::Exclusive,
                            )
                            .await?
                        else {
                            continue;
                        };
                        let (oc, or) =
                            decode_cells_and_row(ctx, Some(tx), &schema, &cpk, &old_raw).await?;
                        if delete_locked_row_full(ctx, tx, &schema, crk, &cpk, oc, or).await? {
                            row_aff += 1;
                        }
                    }
                } else if let Some((cpk, old_raw)) = match pre_dup {
                    Some(p) => Some(p),
                    None => find_insert_conflict(ctx, tx, &schema, &row, on_dup.is_some()).await?,
                } {
                    let Some(assigns) = &on_dup else {
                        return Err(DbError::DuplicateKey("PRIMARY".into()));
                    };
                    let (oc, or) =
                        decode_cells_and_row(ctx, Some(tx), &schema, &cpk, &old_raw).await?;
                    let (mut upd, scope, empty_ctes) =
                        (or.clone(), table_scope(&schema, None), CteMap::new());
                    for a in assigns {
                        let cn = assignment_col_name(&a.target)?;
                        let ci = schema
                            .column_index(&cn)
                            .ok_or(DbError::ColumnNotFound(cn))?;
                        reject_generated_write(&schema, ci)?;
                        let (mut ve, mut val_err) = (a.value.clone(), None);
                        let _ = visit_expressions_mut(&mut ve, |e| {
                            if let Expr::Function(f) = e
                                && object_name_last(&f.name).eq_ignore_ascii_case("VALUES")
                            {
                                let args = fn_arg_exprs(&f.args);
                                if args.len() == 1
                                    && let Some(col_n) = match args[0] {
                                        Expr::Identifier(id) => Some(id.value.as_str()),
                                        Expr::CompoundIdentifier(ids) => {
                                            ids.last().map(|id| id.value.as_str())
                                        }
                                        _ => None,
                                    }
                                {
                                    match schema.column_index(col_n) {
                                        Some(vci) => {
                                            *e = wrap_column_collation(
                                                datum_to_ast_expr(&row[vci]),
                                                schema.columns[vci].collation,
                                            )
                                        }
                                        None => {
                                            val_err = Some(DbError::ColumnNotFound(col_n.into()));
                                            return ControlFlow::Break(());
                                        }
                                    }
                                }
                            }
                            ControlFlow::Continue(())
                        });
                        if let Some(err) = val_err {
                            return Err(err);
                        }
                        let mut rs = InSetScope::new();
                        let eff_ve = if expr_has_subquery(&ve) {
                            materialize_subqueries_impl(
                                orig_ctx,
                                Some(tx),
                                ve,
                                Some((&or, &scope)),
                                &empty_ctes,
                                &mut rs,
                            )
                            .await?
                        } else {
                            ve
                        };
                        upd[ci] =
                            cast_column(&eval_expr(&eff_ve, &or, &scope)?, &schema.columns[ci])?;
                    }
                    refresh_timestamps(ctx, &schema, &or, &mut upd, |i| {
                        assigns.iter().any(|a| {
                            assignment_col_name(&a.target)
                                .is_ok_and(|n| schema.columns[i].name.eq_ignore_ascii_case(&n))
                        })
                    });
                    if commit_validated_update(ctx, tx, &schema, &cpk, &or, &oc, &mut upd).await? {
                        return Ok((2, InsertIds::default(), want_ret.then_some(upd)));
                    }
                    return Ok((0, InsertIds::default(), None));
                } else {
                    check_not_null(&schema, &row)?;
                    check_table_constraints(&schema, &row)?;
                }
                let _ = write_row_and_indexes(ctx, tx, &schema, &row, None).await?;
                validate_child_foreign_keys(ctx, tx, &schema, &row).await?;
                fire_triggers(
                    ctx,
                    tx,
                    &schema,
                    TriggerTiming::After,
                    TriggerEvent::Insert,
                    None,
                    Some(&mut row),
                )
                .await?;
                Ok((row_aff + 1, row_last_id, want_ret.then_some(row)))
            }
            .await;
            match row_res {
                Ok((a, lid, rr)) => {
                    affected += a;
                    ids.absorb(lid);
                    if let Some(r) = rr {
                        ret_rows.push(r);
                    }
                }
                Err(e)
                    if ignore_errs
                        && matches!(
                            e,
                            DbError::DuplicateKey(_)
                                | DbError::NotNullViolation(_)
                                | DbError::CheckConstraintViolation(_)
                                | DbError::ForeignKeyViolation(_)
                                | DbError::DataOutOfRange(_)
                                | DbError::TypeError(_)
                        ) =>
                {
                    if let Some(rsp) = row_sp {
                        tx.rollback_to(rsp);
                    }
                }
                Err(e) => return Err(e),
            }
        }
        Ok((affected, ids.reported(), ret_rows))
    }
    .await;
    match res {
        Ok((a, lid, ret_rows)) => {
            ctx.notify_table_write(&schema, a);
            if let Some(ret_items) = returning {
                project_returning_rows(
                    ctx,
                    Some(tx),
                    &schema,
                    None,
                    &ret_items,
                    ret_rows,
                    a,
                    lid,
                    tx.read_ts,
                )
                .await
            } else {
                Ok(ExecutionOutput::affected(a, lid, tx.read_ts))
            }
        }
        Err(e) => {
            tx.rollback_to(sp);
            Err(e)
        }
    }
}
fn snapshot_tx_for_dml(tx: &Transaction) -> Transaction {
    let mut c = Transaction::new(
        tx.tx_id,
        tx.tenant_id,
        tx.read_ts,
        tx.isolation,
        true,
        std::time::Duration::from_secs(1),
    );
    c.stmt_read_ts = tx.stmt_read_ts;
    c.observe_read_ts(tx.max_observed_read_ts());
    c.write_buffer = tx.write_buffer.clone_snapshot();
    c
}
async fn eval_dml_predicate(
    ctx: &ExecCtx<'_>,
    pre_tx: Option<&Transaction>,
    tx: &Transaction,
    we: &Expr,
    row: &Row,
    scope: &RowScope,
    ctes: &CteMap,
) -> DbResult<bool> {
    if expr_has_subquery(we) {
        let mut rs = InSetScope::new();
        eval_predicate(
            &materialize_subqueries_impl(
                ctx,
                pre_tx.or(Some(tx)),
                we.clone(),
                Some((row, scope)),
                ctes,
                &mut rs,
            )
            .await?,
            row,
            scope,
        )
    } else {
        eval_predicate(we, row, scope)
    }
}
/// Bench #03: Paged ordered early-stop DML PK discovery + single-pass TopN sort when ORDER BY is not index-satisfied.
#[allow(clippy::too_many_arguments)]
async fn discover_and_order_dml_pks(
    ctx: &ExecCtx<'_>,
    subq_ctx: &ExecCtx<'_>,
    tx: &Transaction,
    pre_tx: Option<&Transaction>,
    schema: &TableSchema,
    eff_rel: &str,
    scope: &RowScope,
    selection: Option<&Expr>,
    order_by: &[OrderByExpr],
    limit_n: Option<usize>,
    ctes: &CteMap,
) -> DbResult<(Vec<Bytes>, bool)> {
    if limit_n == Some(0) {
        return Ok((Vec::new(), false));
    }
    let (scan_ts, max_scan) = (
        tx.dml_scan_ts(ctx.engine),
        ctx.tenant.quota.max_scan_rows as usize,
    );
    let base_ap = choose_access_path_for(schema, Some(eff_rel), selection);
    let (ap, rev, order_sat) = if !order_by.is_empty() {
        choose_ordered_access_path_with_base(
            schema,
            scope,
            base_ap,
            Some(order_by),
            &HashSet::new(),
            limit_n.is_some(),
        )
    } else {
        (base_ap, false, true)
    };
    let need_sort = !order_by.is_empty() && !order_sat;
    let early_stop = (!need_sort).then_some(limit_n).flatten();
    let mut ref_exprs: Vec<&Expr> = Vec::new();
    if let Some(we) = selection
        && !expr_has_subquery(we)
    {
        ref_exprs.push(we);
    }
    if need_sort {
        ref_exprs.extend(order_by.iter().map(|o| &o.expr));
    }
    let mask: Option<Vec<bool>> =
        if (selection.is_some() || need_sort) && !selection.is_some_and(expr_has_subquery) {
            collect_referenced_col_ids(schema, &ref_exprs, false).map(|ids| {
                schema
                    .columns
                    .iter()
                    .map(|c| ids.contains(&c.col_id))
                    .collect()
            })
        } else {
            None
        };
    let fast_pred = selection
        .filter(|we| !expr_has_subquery(we))
        .and_then(|we| CompiledPred::try_compile(we, scope));
    let (mut pks, mut keyed, mut truncated) =
        (Vec::new(), Vec::<(Bytes, Vec<Datum>)>::new(), false);
    // Paged ordered scan when early_stop is active on PK/Table/BTree Index scan (Bench #03: O(LIMIT) instead of O(N))!
    if let Some(want) = early_stop
        && matches!(
            &ap,
            AccessPath::TableScan | AccessPath::PkRangeScan { .. } | AccessPath::IndexScan { .. }
        )
    {
        let (is_idx, pfx, mut s, mut e, idx_info) = match &ap {
            AccessPath::TableScan => {
                let p = encode_table_row_prefix(ctx.tenant.tenant_id, schema.table_id);
                (false, p.clone(), p.clone(), prefix_end(&p).unwrap(), None)
            }
            AccessPath::PkRangeScan {
                eq_prefix,
                low,
                high,
            } => {
                let p = encode_table_row_prefix(ctx.tenant.tenant_id, schema.table_id);
                let (s, e) = build_prefixed_range_bounds(&p, eq_prefix, low, high);
                (false, p, s, e, None)
            }
            AccessPath::IndexScan {
                index,
                eq_prefix,
                low,
                high,
            } => {
                let p = encode_index_prefix(ctx.tenant.tenant_id, schema.table_id, index.index_id);
                let (s, e) = build_prefixed_range_bounds(&p, eq_prefix, low, high);
                let nc = match &index.kind {
                    IndexKind::BTree => index.columns.len(),
                    _ => 1,
                };
                (true, p, s, e, Some((index, nc)))
            }
            _ => unreachable!(),
        };
        let (mut page, mut scanned) = (want.clamp(1, 256), 0usize);
        loop {
            let cap = page.min(max_scan.saturating_sub(scanned).saturating_add(1));
            let kvs = scan_range_at_ordered(ctx, Some(tx), &s, &e, scan_ts, Some(cap), rev).await?;
            for (k, v) in &kvs {
                scanned += 1;
                if scanned & 63 == 0 {
                    ctx.check_timeout()?;
                }
                if scanned > max_scan {
                    return Err(DbError::QueryLimitExceeded(format!(
                        "scan exceeded max_scan_rows ({max_scan})"
                    )));
                }
                let (epk, raw_v) = if is_idx {
                    let (idx, nc) = idx_info.unwrap();
                    let Some(epk) = extract_btree_epk(idx, pfx.len(), nc, k, v) else {
                        continue;
                    };
                    let rk =
                        encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, schema.table_id, &epk);
                    let Some(rv) = tx.get_at(ctx.scoped, &rk, scan_ts).await? else {
                        continue;
                    };
                    (epk, rv)
                } else {
                    (k.slice(pfx.len()..), v.clone())
                };
                if let Some(we) = selection {
                    let row = decode_opt_mask(
                        ctx,
                        Some(tx),
                        schema,
                        &epk,
                        &raw_v,
                        mask.as_deref(),
                        BlobReadMode::At(scan_ts),
                    )
                    .await?;
                    if !match &fast_pred {
                        Some(fp) => fp.eval(&row)?,
                        None => {
                            eval_dml_predicate(subq_ctx, pre_tx, tx, we, &row, scope, ctes).await?
                        }
                    } {
                        continue;
                    }
                }
                ctx.charge_mem(epk.len() as u64 + 32)?;
                pks.push(epk);
                if pks.len() >= want {
                    truncated = true;
                    return Ok((pks, truncated));
                }
            }
            if kvs.len() < cap {
                break;
            }
            advance_ordered_page(&mut s, &mut e, &kvs.last().unwrap().0, rev, &mut page);
        }
        return Ok((pks, truncated));
    }
    // Single-pass scan (computes ORDER BY keys inline when need_sort, eliminating the redundant 2nd tx.get_at pass!).
    let raw_pairs: Vec<(Bytes, Bytes)> = match &ap {
        AccessPath::TableScan | AccessPath::PkRangeScan { .. } => {
            let pfx = encode_table_row_prefix(ctx.tenant.tenant_id, schema.table_id);
            let (s, e) = match &ap {
                AccessPath::PkRangeScan {
                    eq_prefix,
                    low,
                    high,
                } => build_prefixed_range_bounds(&pfx, eq_prefix, low, high),
                _ => (pfx.clone(), prefix_end(&pfx).unwrap()),
            };
            let kvs = scan_range_at_ordered(
                ctx,
                Some(tx),
                &s,
                &e,
                scan_ts,
                Some(max_scan.saturating_add(1)),
                rev,
            )
            .await?;
            if kvs.len() > max_scan {
                return Err(DbError::QueryLimitExceeded(format!(
                    "scan exceeded max_scan_rows ({max_scan})"
                )));
            }
            kvs.into_iter()
                .map(|(k, v)| (k.slice(pfx.len()..), v))
                .collect()
        }
        _ => {
            let mut pairs = Vec::new();
            for (idx, epk) in scan_candidate_pks_at(ctx, Some(tx), schema, &ap, scan_ts)
                .await?
                .into_iter()
                .enumerate()
            {
                if idx & 63 == 0 {
                    ctx.check_timeout()?;
                }
                if let Some(raw) = tx
                    .get_at(
                        ctx.scoped,
                        &encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, schema.table_id, &epk),
                        scan_ts,
                    )
                    .await?
                {
                    pairs.push((epk, raw));
                }
            }
            pairs
        }
    };
    for (idx, (epk, raw)) in raw_pairs.into_iter().enumerate() {
        if idx & 63 == 0 {
            ctx.check_timeout()?;
        }
        if selection.is_some() || need_sort {
            let row = decode_opt_mask(
                ctx,
                Some(tx),
                schema,
                &epk,
                &raw,
                mask.as_deref(),
                BlobReadMode::At(scan_ts),
            )
            .await?;
            if let Some(we) = selection
                && !match &fast_pred {
                    Some(fp) => fp.eval(&row)?,
                    None => eval_dml_predicate(subq_ctx, pre_tx, tx, we, &row, scope, ctes).await?,
                }
            {
                continue;
            }
            if need_sort {
                let kvec = order_by
                    .iter()
                    .map(|o| eval_expr(&o.expr, &row, scope))
                    .collect::<DbResult<Vec<_>>>()?;
                ctx.charge_mem(approx_row_bytes(&kvec) + epk.len() as u64 + 32)?;
                keyed.push((epk, kvec));
                continue;
            }
        }
        ctx.charge_mem(epk.len() as u64 + 32)?;
        pks.push(epk);
    }
    if need_sort {
        let dirs: Vec<(bool, Option<bool>)> = order_by
            .iter()
            .map(|o| {
                (
                    !matches!(o.options.sort, Some(OrderBySort::Desc)),
                    o.options.nulls_first,
                )
            })
            .collect();
        let cols_ci: Vec<Collation> = order_by
            .iter()
            .map(|o| expr_collation(&o.expr, scope))
            .collect();
        // BUG-75: check truncation BEFORE topn_sort truncates `keyed` to `limit_n`.
        if limit_n.is_some_and(|l| keyed.len() > l) {
            truncated = true;
        }
        topn_sort(&mut keyed, 0, limit_n, |a, b| {
            cmp_key_vecs(&a.1, &b.1, &dirs, &cols_ci)
        });
        pks = keyed.into_iter().map(|(k, _)| k).collect();
    }
    Ok((pks, truncated))
}
fn update_touches_unique_or_pk(
    schema: &TableSchema,
    assigns: &[Assignment],
    eff_rel: &str,
) -> bool {
    let assigned: Vec<String> = assigns
        .iter()
        .filter_map(|a| assignment_col_table_checked(&a.target, eff_rel).ok())
        .map(|s| s.to_ascii_lowercase())
        .collect();
    if assigned.is_empty() {
        return false;
    }
    // BUG-78: BEFORE UPDATE triggers can modify PK/UNIQUE columns, requiring staged swap.
    if schema.has_triggers
        && (!schema.primary_key.is_empty()
            || schema.indexes.iter().any(|i| {
                i.is_unique && matches!(i.state, IndexState::Ready | IndexState::WriteOnly)
            }))
    {
        return true;
    }
    let has_gen = schema.has_generated_columns();
    let hits = |cn: &str| {
        assigned.iter().any(|a| a.eq_ignore_ascii_case(cn))
            || (has_gen
                && schema
                    .column_index(cn)
                    .is_some_and(|ci| schema.columns[ci].generated.is_some()))
    };
    schema.primary_key.iter().any(|pk| hits(pk))
        || schema
            .indexes
            .iter()
            .filter(|i| i.is_unique && matches!(i.state, IndexState::Ready | IndexState::WriteOnly))
            .any(|idx| match &idx.kind {
                IndexKind::BTree => idx.columns.iter().any(|ic| hits(ic)),
                IndexKind::Functional { expr_sql } | IndexKind::MultiValued { expr_sql, .. } => {
                    has_gen || assigned.iter().any(|a| expr_sql_refs_col(expr_sql, a))
                }
                _ => false,
            })
}
#[allow(clippy::too_many_arguments)]
async fn lock_and_filter_dml_row(
    ctx: &ExecCtx<'_>,
    orig_ctx: &ExecCtx<'_>,
    tx: &mut Transaction,
    pre_tx: Option<&Transaction>,
    schema: &TableSchema,
    epk: &[u8],
    rk: &Bytes,
    selection: Option<&Expr>,
    scope: &RowScope,
    ctes: &CteMap,
) -> DbResult<Option<(Vec<StoredCell>, Row)>> {
    let (raw_opt, newly) = tx
        .lock_and_get_latest_provisional(
            ctx.engine,
            ctx.scoped,
            ctx.lock_mgr,
            rk.clone(),
            LockMode::Exclusive,
        )
        .await?;
    let Some(raw) = raw_opt else {
        if newly {
            tx.unlock_provisional(ctx.lock_mgr, rk);
        }
        return Ok(None);
    };
    let cells = decode_row_cells_bytes(&raw)?;
    let row = decode_row_from_cells(ctx, Some(tx), schema, epk, &cells, None, true).await?;
    if let Some(we) = selection
        && !eval_dml_predicate(orig_ctx, pre_tx, tx, we, &row, scope, ctes).await?
    {
        if newly {
            tx.unlock_provisional(ctx.lock_mgr, rk);
        }
        return Ok(None);
    }
    Ok(Some((cells, row)))
}
struct CompiledAssigns {
    items: Vec<(usize, bool)>,
    explicit_mask: Vec<bool>,
}
fn compile_update_assigns(
    schema: &TableSchema,
    assigns: &[Assignment],
    eff_rel: &str,
) -> DbResult<CompiledAssigns> {
    let mut items = Vec::with_capacity(assigns.len());
    let mut explicit_mask = vec![false; schema.columns.len()];
    for a in assigns {
        let cn = assignment_col_table_checked(&a.target, eff_rel)?;
        let ci = schema
            .column_index(&cn)
            .ok_or(DbError::ColumnNotFound(cn))?;
        reject_generated_write(schema, ci)?;
        explicit_mask[ci] = true;
        items.push((ci, expr_has_subquery(&a.value)));
    }
    Ok(CompiledAssigns {
        items,
        explicit_mask,
    })
}
#[allow(clippy::too_many_arguments)]
async fn eval_update_assigns(
    ctx: &ExecCtx<'_>,
    orig_ctx: &ExecCtx<'_>,
    pre_tx: Option<&Transaction>,
    schema: &TableSchema,
    assigns: &[Assignment],
    compiled: &CompiledAssigns,
    old_row: &Row,
    scope: &RowScope,
    ctes: &CteMap,
) -> DbResult<Row> {
    let mut new_row = old_row.clone();
    for (a, &(ci, has_sq)) in assigns.iter().zip(&compiled.items) {
        let val = if has_sq {
            let mut rs = InSetScope::new();
            let ve = materialize_subqueries_impl(
                orig_ctx,
                pre_tx,
                a.value.clone(),
                Some((old_row, scope)),
                ctes,
                &mut rs,
            )
            .await?;
            eval_expr(&ve, old_row, scope)?
        } else {
            eval_expr(&a.value, old_row, scope)?
        };
        new_row[ci] = cast_column(&val, &schema.columns[ci])?;
    }
    refresh_timestamps(ctx, schema, old_row, &mut new_row, |i| {
        compiled.explicit_mask[i]
    });
    Ok(new_row)
}
enum DmlOp {
    Update(Vec<Assignment>),
    Delete,
}
#[allow(clippy::too_many_arguments)]
async fn execute_dml_scan(
    ctx: &ExecCtx<'_>,
    tx: &mut Transaction,
    rel: &TableFactor,
    mut op: DmlOp,
    selection: Option<Expr>,
    order_by: Vec<OrderByExpr>,
    limit: Option<Expr>,
    returning: Option<Vec<SelectItem>>,
) -> DbResult<ExecutionOutput> {
    let orig_ctx = ctx;
    let (eff_db, tname, alias) = extract_db_table_and_alias(ctx.database, rel)?;
    let mut lctx = *ctx;
    lctx.database = &eff_db;
    let ctx = &lctx;
    ctx.tenant.check_privilege(
        ctx.database,
        Some(&tname),
        match &op {
            DmlOp::Update(_) => Privilege::Update,
            DmlOp::Delete => Privilege::Delete,
        },
    )?;
    if returning.is_some() {
        ctx.tenant
            .check_privilege(ctx.database, Some(&tname), Privilege::Select)?;
    }
    let schema = ctx
        .catalog
        .get_table_for_dml(ctx.tenant.tenant_id, ctx.database, &tname, tx, ctx.lock_mgr)
        .await?
        .ok_or(DbError::TableNotFound(tname))?;
    let (eff_rel, empty_ctes, scope) = (
        alias.as_deref().unwrap_or(&schema.name),
        CteMap::new(),
        table_scope(&schema, alias.as_deref()),
    );
    let limit_n = limit
        .as_ref()
        .map(|e| eval_strict_limit(e, "LIMIT"))
        .transpose()?;
    let (outer_aliases, mut dml_in_sets) = (
        HashSet::from([eff_rel.to_ascii_lowercase()]),
        InSetScope::new(),
    );
    if let DmlOp::Update(ref mut assigns) = op {
        for a in assigns {
            if expr_has_subquery(&a.value)
                && !expr_has_conditional_subquery(&a.value)
                && !expr_has_correlated_subquery(
                    orig_ctx,
                    Some(tx),
                    &a.value,
                    &outer_aliases,
                    &empty_ctes,
                )
                .await
            {
                let orig = std::mem::replace(&mut a.value, Expr::Value(Value::Null.into()));
                a.value = materialize_subqueries_impl(
                    orig_ctx,
                    Some(tx),
                    orig,
                    None,
                    &empty_ctes,
                    &mut dml_in_sets,
                )
                .await?;
            }
        }
    }
    let selection = match selection {
        Some(we)
            if expr_has_subquery(&we)
                && !expr_has_conditional_subquery(&we)
                && !expr_has_correlated_subquery(
                    orig_ctx,
                    Some(tx),
                    &we,
                    &outer_aliases,
                    &empty_ctes,
                )
                .await =>
        {
            Some(
                materialize_subqueries_impl(
                    orig_ctx,
                    Some(tx),
                    we,
                    None,
                    &empty_ctes,
                    &mut dml_in_sets,
                )
                .await?,
            )
        }
        o => o,
    };
    let assign_sq =
        matches!(&op, DmlOp::Update(a) if a.iter().any(|x| expr_has_subquery(&x.value)));
    let pre_tx = (selection.as_ref().is_some_and(expr_has_subquery) || assign_sq)
        .then(|| snapshot_tx_for_dml(tx));
    let compiled_assigns = match &op {
        DmlOp::Update(assigns) => Some(compile_update_assigns(&schema, assigns, eff_rel)?),
        DmlOp::Delete => None,
    };
    let (mut pks, mut truncated) = Box::pin(discover_and_order_dml_pks(
        ctx,
        orig_ctx,
        tx,
        pre_tx.as_ref(),
        &schema,
        eff_rel,
        &scope,
        selection.as_ref(),
        &order_by,
        limit_n,
        &empty_ctes,
    ))
    .await?;
    let want_ret = returning.is_some();
    for pass in 0..2 {
        let sp = tx.savepoint();
        let res: DbResult<(u64, Vec<Row>, bool)> = async {
            let (mut cnt, mut ret_rows, mut skipped_any) = (0u64, Vec::new(), false);
            if let DmlOp::Update(ref assigns) = op
                && pks.len() > 1
                && limit_n != Some(1)
                && (update_touches_unique_or_pk(&schema, assigns, eff_rel)
                    || schema.has_inbound_fks)
            {
                let mut staged: Vec<(Bytes, Row, Vec<StoredCell>, Row)> =
                    Vec::with_capacity(pks.len());
                for epk in &pks {
                    ctx.check_timeout()?;
                    if limit_n.is_some_and(|l| staged.len() >= l) {
                        break;
                    }
                    let rk =
                        encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, schema.table_id, epk);
                    let Some((old_cells, old_row)) = lock_and_filter_dml_row(
                        ctx,
                        orig_ctx,
                        tx,
                        pre_tx.as_ref(),
                        &schema,
                        epk,
                        &rk,
                        selection.as_ref(),
                        &scope,
                        &empty_ctes,
                    )
                    .await?
                    else {
                        skipped_any = true;
                        continue;
                    };
                    let mut new_row = eval_update_assigns(
                        ctx,
                        orig_ctx,
                        pre_tx.as_ref(),
                        &schema,
                        assigns,
                        compiled_assigns.as_ref().unwrap(),
                        &old_row,
                        &scope,
                        &empty_ctes,
                    )
                    .await?;
                    fire_triggers(
                        ctx,
                        tx,
                        &schema,
                        TriggerTiming::Before,
                        TriggerEvent::Update,
                        Some(&old_row),
                        Some(&mut new_row),
                    )
                    .await?;
                    let (eff_cells, eff_row) = if schema.has_triggers {
                        let Some(lat) = tx
                            .lock_and_get_latest(
                                ctx.engine,
                                ctx.scoped,
                                ctx.lock_mgr,
                                rk,
                                LockMode::Exclusive,
                            )
                            .await?
                        else {
                            skipped_any = true;
                            continue;
                        };
                        let lc = decode_row_cells_bytes(&lat)?;
                        let lr =
                            decode_row_from_cells(ctx, Some(tx), &schema, epk, &lc, None, true)
                                .await?;
                        (lc, lr)
                    } else {
                        (old_cells, old_row)
                    };
                    populate_generated_columns(&schema, &mut new_row)?;
                    check_not_null(&schema, &new_row)?;
                    check_table_constraints(&schema, &new_row)?;
                    ctx.charge_mem(
                        approx_row_bytes(&new_row)
                            + approx_row_bytes(&eff_row)
                            + epk.len() as u64
                            + 64,
                    )?;
                    staged.push((epk.clone(), eff_row, eff_cells, new_row));
                }
                let mut skipped = vec![false; staged.len()];
                for (i, (epk, old_row, old_cells, _)) in staged.iter_mut().enumerate() {
                    if schema.has_triggers {
                        let Some(lat) = tx
                            .lock_and_get_latest(
                                ctx.engine,
                                ctx.scoped,
                                ctx.lock_mgr,
                                encode_row_key_from_pk_bytes(
                                    ctx.tenant.tenant_id,
                                    schema.table_id,
                                    epk,
                                ),
                                LockMode::Exclusive,
                            )
                            .await?
                        else {
                            skipped[i] = true;
                            continue;
                        };
                        *old_cells = decode_row_cells_bytes(&lat)?;
                        *old_row = decode_row_from_cells(
                            ctx,
                            Some(tx),
                            &schema,
                            epk,
                            old_cells,
                            None,
                            true,
                        )
                        .await?;
                    }
                    delete_row_and_indexes(ctx, tx, &schema, old_row, old_cells).await?;
                }
                for (i, (_, _, _, new_row)) in staged.iter().enumerate() {
                    if skipped[i] {
                        continue;
                    }
                    let new_epk = encode_table_pk_suffix(&schema, new_row);
                    if tx
                        .lock_and_get_latest(
                            ctx.engine,
                            ctx.scoped,
                            ctx.lock_mgr,
                            encode_row_key_from_pk_bytes(
                                ctx.tenant.tenant_id,
                                schema.table_id,
                                &new_epk,
                            ),
                            LockMode::Exclusive,
                        )
                        .await?
                        .is_some()
                    {
                        return Err(DbError::DuplicateKey("PRIMARY".into()));
                    }
                    let _ = write_row_and_indexes_with_epk(
                        ctx,
                        tx,
                        &schema,
                        new_row,
                        None,
                        Some(&new_epk),
                    )
                    .await?;
                }
                if schema.has_inbound_fks {
                    let trans: Vec<(&Row, &Row)> = staged
                        .iter()
                        .enumerate()
                        .filter(|(i, _)| !skipped[*i])
                        .map(|(_, (_, o, _, n))| (o, n))
                        .collect();
                    enforce_parent_foreign_keys_batch(ctx, tx, &schema, &trans, 0).await?;
                }
                let is_self_ref = schema.has_inbound_fks
                    && schema
                        .foreign_keys
                        .iter()
                        .any(|f| f.ref_table.eq_ignore_ascii_case(&schema.name));
                for (i, (_, old_row, _, mut new_row)) in staged.into_iter().enumerate() {
                    if skipped[i] {
                        continue;
                    }
                    if is_self_ref {
                        let new_epk = encode_table_pk_suffix(&schema, &new_row);
                        if let Some(raw_now) = tx
                            .get_at(
                                ctx.scoped,
                                &encode_row_key_from_pk_bytes(
                                    ctx.tenant.tenant_id,
                                    schema.table_id,
                                    &new_epk,
                                ),
                                ctx.engine.visible_lsn(),
                            )
                            .await?
                        {
                            new_row = decode_row_from_cells(
                                ctx,
                                Some(tx),
                                &schema,
                                &new_epk,
                                &decode_row_cells_bytes(&raw_now)?,
                                None,
                                true,
                            )
                            .await?;
                        }
                    }
                    validate_child_foreign_keys(ctx, tx, &schema, &new_row).await?;
                    fire_triggers(
                        ctx,
                        tx,
                        &schema,
                        TriggerTiming::After,
                        TriggerEvent::Update,
                        Some(&old_row),
                        Some(&mut new_row),
                    )
                    .await?;
                    cnt += 1;
                    if want_ret {
                        ret_rows.push(new_row);
                    }
                }
                return Ok((cnt, ret_rows, skipped_any));
            }
            if matches!(op, DmlOp::Delete)
                && pks.len() > 1
                && limit_n != Some(1)
                && schema.has_inbound_fks
                && !schema.has_triggers
            {
                let mut deleted_rows = Vec::with_capacity(pks.len());
                for epk in &pks {
                    ctx.check_timeout()?;
                    if limit_n.is_some_and(|l| deleted_rows.len() >= l) {
                        break;
                    }
                    let rk =
                        encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, schema.table_id, epk);
                    let Some((old_cells, old_row)) = lock_and_filter_dml_row(
                        ctx,
                        orig_ctx,
                        tx,
                        pre_tx.as_ref(),
                        &schema,
                        epk,
                        &rk,
                        selection.as_ref(),
                        &scope,
                        &empty_ctes,
                    )
                    .await?
                    else {
                        skipped_any = true;
                        continue;
                    };
                    delete_row_and_indexes(ctx, tx, &schema, &old_row, &old_cells).await?;
                    ctx.charge_mem(approx_row_bytes(&old_row))?;
                    deleted_rows.push(old_row);
                }
                if !deleted_rows.is_empty() {
                    enforce_parent_foreign_keys_delete_batch(ctx, tx, &schema, &deleted_rows, 0)
                        .await?;
                }
                let c = deleted_rows.len() as u64;
                return Ok((
                    c,
                    if want_ret { deleted_rows } else { Vec::new() },
                    skipped_any,
                ));
            }
            for epk in &pks {
                ctx.check_timeout()?;
                if limit_n.is_some_and(|l| cnt as usize >= l) {
                    break;
                }
                let rk = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, schema.table_id, epk);
                let Some((old_cells, old_row)) = lock_and_filter_dml_row(
                    ctx,
                    orig_ctx,
                    tx,
                    pre_tx.as_ref(),
                    &schema,
                    epk,
                    &rk,
                    selection.as_ref(),
                    &scope,
                    &empty_ctes,
                )
                .await?
                else {
                    skipped_any = true;
                    continue;
                };
                match &op {
                    DmlOp::Update(assigns) => {
                        let mut new_row = eval_update_assigns(
                            ctx,
                            orig_ctx,
                            pre_tx.as_ref(),
                            &schema,
                            assigns,
                            compiled_assigns.as_ref().unwrap(),
                            &old_row,
                            &scope,
                            &empty_ctes,
                        )
                        .await?;
                        if Box::pin(commit_validated_update(
                            ctx,
                            tx,
                            &schema,
                            epk,
                            &old_row,
                            &old_cells,
                            &mut new_row,
                        ))
                        .await?
                        {
                            cnt += 1;
                            if want_ret {
                                ret_rows.push(new_row);
                            }
                        }
                    }
                    DmlOp::Delete => {
                        let rc = want_ret.then(|| old_row.clone());
                        if Box::pin(delete_locked_row_full(
                            ctx, tx, &schema, rk, epk, old_cells, old_row,
                        ))
                        .await?
                        {
                            cnt += 1;
                            if let Some(r) = rc {
                                ret_rows.push(r);
                            }
                        }
                    }
                }
            }
            Ok((cnt, ret_rows, skipped_any))
        }
        .await;
        match res {
            Ok((c, _, true))
                if pass == 0 && truncated && limit_n.is_some_and(|l| (c as usize) < l) =>
            {
                tx.rollback_to(sp);
                pks = Box::pin(discover_and_order_dml_pks(
                    ctx,
                    orig_ctx,
                    tx,
                    pre_tx.as_ref(),
                    &schema,
                    eff_rel,
                    &scope,
                    selection.as_ref(),
                    &order_by,
                    None,
                    &empty_ctes,
                ))
                .await?
                .0;
                truncated = false;
            }
            Ok((c, ret_rows, _)) => {
                if let Some(ref pt) = pre_tx {
                    tx.observe_read_ts(pt.max_observed_read_ts());
                }
                ctx.notify_table_write(&schema, c);
                return if let Some(ret_items) = returning {
                    project_returning_rows(
                        ctx,
                        Some(tx),
                        &schema,
                        alias.as_deref(),
                        &ret_items,
                        ret_rows,
                        c,
                        None,
                        tx.read_ts,
                    )
                    .await
                } else {
                    Ok(ExecutionOutput::affected(c, None, tx.read_ts))
                };
            }
            Err(e) => {
                if let Some(ref pt) = pre_tx {
                    tx.observe_read_ts(pt.max_observed_read_ts());
                }
                tx.rollback_to(sp);
                return Err(e);
            }
        }
    }
    unreachable!()
}
struct MultiJoinPart {
    db_name: String,
    schema: Arc<TableSchema>,
    alias_lower: String,
    col_offset: usize,
    pk_col_slot: usize,
}
fn resolve_multi_join_part(
    parts: &[MultiJoinPart],
    db_opt: Option<&str>,
    name_lower: &str,
) -> DbResult<usize> {
    let pick = |m: Vec<usize>, label: &str| match m.len() {
        1 => Ok(m[0]),
        0 => Err(DbError::TableNotFound(label.into())),
        _ => Err(DbError::SemanticError(format!("ambiguous table '{label}'"))),
    };
    if let Some(db) = db_opt {
        return pick(
            parts
                .iter()
                .enumerate()
                .filter(|(_, p)| {
                    p.db_name.eq_ignore_ascii_case(db)
                        && (p.alias_lower == name_lower
                            || p.schema.name.eq_ignore_ascii_case(name_lower))
                })
                .map(|(i, _)| i)
                .collect(),
            &format!("{db}.{name_lower}"),
        );
    }
    let am: Vec<usize> = parts
        .iter()
        .enumerate()
        .filter(|(_, p)| p.alias_lower == name_lower)
        .map(|(i, _)| i)
        .collect();
    if !am.is_empty() {
        return pick(am, name_lower);
    }
    pick(
        parts
            .iter()
            .enumerate()
            .filter(|(_, p)| p.schema.name.eq_ignore_ascii_case(name_lower))
            .map(|(i, _)| i)
            .collect(),
        name_lower,
    )
}
async fn load_joined_rows_with_pks(
    ctx: &ExecCtx<'_>,
    tx: &mut Transaction,
    twj_list: &[TableWithJoins],
    selection: Option<&Expr>,
) -> DbResult<(Vec<MultiJoinPart>, Vec<Row>, RowScope, Vec<DataType>)> {
    let (scan_ts, max_scan) = (
        resolve_scan_ts(ctx, Some(tx), true),
        ctx.tenant.quota.max_scan_rows as usize,
    );
    let mut alias_counts: HashMap<String, usize> = HashMap::new();
    for twj in twj_list {
        for f in std::iter::once(&twj.relation).chain(twj.joins.iter().map(|j| &j.relation)) {
            if let Ok((tn, al)) = extract_table_name_and_alias(f) {
                *alias_counts
                    .entry(al.unwrap_or(tn).to_ascii_lowercase())
                    .or_insert(0) += 1;
            }
        }
    }
    let unique_aliases: HashSet<String> = alias_counts
        .into_iter()
        .filter_map(|(k, c)| (c == 1).then_some(k))
        .collect();
    let (mut parts, mut cur_rows, mut cur_scope, mut cur_types) = (
        Vec::new(),
        None::<Vec<Row>>,
        RowScope::default(),
        Vec::<DataType>::new(),
    );
    for twj in twj_list {
        let base_offset = cur_types.len();
        let (mut twj_rows, mut twj_scope, mut twj_types) = (
            None::<Vec<Row>>,
            RowScope::default(),
            Vec::<DataType>::new(),
        );
        let mut items: Vec<(&TableFactor, SimpleJoinKind, Option<&Expr>)> =
            vec![(&twj.relation, SimpleJoinKind::Inner, None)];
        push_joins(&mut items, &twj.joins)?;
        let last_right = items.iter().rposition(|(_, k, _)| k.preserves_right());
        for (idx, (factor, kind, on_expr)) in items.into_iter().enumerate() {
            let (eff_db, tname, alias) = extract_db_table_and_alias(ctx.database, factor)?;
            ctx.tenant
                .check_privilege(&eff_db, Some(&tname), Privilege::Select)?;
            let schema = ctx
                .catalog
                .get_table_for_dml(ctx.tenant.tenant_id, &eff_db, &tname, tx, ctx.lock_mgr)
                .await?
                .ok_or(DbError::TableNotFound(tname))?;
            let pfx = encode_table_row_prefix(ctx.tenant.tenant_id, schema.table_id);
            let mut r_types: Vec<DataType> =
                schema.columns.iter().map(|c| c.data_type.clone()).collect();
            r_types.push(DataType::Blob);
            let mut bindings = table_scope(&schema, alias.as_deref()).bindings;
            bindings.push(ColumnBinding {
                table_alias: None,
                col_name: format!("__epk_{}", schema.table_id),
                index: schema.columns.len(),
                collation: Collation::Utf8mb4Bin,
            });
            let (r_scope, eff_alias) = (
                RowScope { bindings },
                alias
                    .unwrap_or_else(|| schema.name.clone())
                    .to_ascii_lowercase(),
            );
            let can_push = (idx == 0 && last_right.is_none())
                || (idx > 0 && !kind.preserves_left() && last_right.is_none_or(|lr| lr <= idx));
            let pushed = can_push
                .then(|| extract_pushed_join_filter(factor, selection, &unique_aliases))
                .flatten();
            let mut ap = pushed.as_ref().map_or(AccessPath::TableScan, |pf| {
                choose_access_path_for(&schema, Some(&eff_alias), Some(pf))
            });
            let fast_pred = pushed
                .as_ref()
                .and_then(|pf| CompiledPred::try_compile(pf, &r_scope));
            let mut skip_right = false;
            if let Some(ref l_rows) = twj_rows
                && matches!(kind, SimpleJoinKind::Inner | SimpleJoinKind::Left)
            {
                if l_rows.is_empty() {
                    skip_right = true;
                } else if l_rows.len() <= INLJ_MAX_DRIVING_ROWS
                    && !matches!(ap, AccessPath::PkPointGet { .. })
                    && let Some(oe) = on_expr
                {
                    let cs = combine_scopes(&twj_scope, &r_scope, twj_types.len());
                    if let Some(jp) = choose_inlj_plan(
                        &schema, &twj_types, &r_types, &twj_scope, &r_scope, &cs, oe,
                    ) && let Some(mut key_tuples) =
                        build_inlj_key_tuples(l_rows, jp.pairs(), &schema)
                    {
                        if key_tuples.is_empty() {
                            skip_right = true;
                        } else {
                            match jp {
                                JoinIndexPlan::PkPoint { .. } => {
                                    ap = AccessPath::PkMultiPointGet {
                                        pk_vals_list: key_tuples,
                                    }
                                }
                                JoinIndexPlan::SecondaryIndex { index, .. } => {
                                    ap = AccessPath::IndexMultiPointScan {
                                        index,
                                        prefix_list: key_tuples,
                                    }
                                }
                                JoinIndexPlan::PkPrefix { .. } if key_tuples.len() == 1 => {
                                    ap = AccessPath::PkRangeScan {
                                        eq_prefix: key_tuples.pop().unwrap(),
                                        low: RangeBound::Unbounded,
                                        high: RangeBound::Unbounded,
                                    }
                                }
                                JoinIndexPlan::PkPrefix { .. } => {}
                            }
                        }
                    }
                }
            }
            let mut r_rows = Vec::new();
            if !skip_right {
                match &ap {
                    AccessPath::TableScan | AccessPath::PkRangeScan { .. } => {
                        let (s, e) = match &ap {
                            AccessPath::PkRangeScan {
                                eq_prefix,
                                low,
                                high,
                            } => build_prefixed_range_bounds(&pfx, eq_prefix, low, high),
                            _ => (pfx.clone(), prefix_end(&pfx).unwrap()),
                        };
                        let kvs = scan_range_at_limit(
                            ctx,
                            Some(tx),
                            &s,
                            &e,
                            scan_ts,
                            Some(max_scan.saturating_add(1)),
                        )
                        .await?;
                        if kvs.len() > max_scan {
                            return Err(DbError::QueryLimitExceeded(format!(
                                "scan exceeded max_scan_rows ({max_scan})"
                            )));
                        }
                        for (k, v) in kvs {
                            ctx.check_timeout()?;
                            let epk = k.slice(pfx.len()..);
                            let mut row = decode_row_with_pruning(
                                ctx,
                                Some(tx),
                                &schema,
                                &epk,
                                &v,
                                None,
                                BlobReadMode::At(scan_ts),
                            )
                            .await?;
                            if let Some(ref fp) = fast_pred {
                                if !fp.eval(&row)? {
                                    continue;
                                }
                            } else if let Some(ref pf) = pushed
                                && !eval_predicate(pf, &row, &r_scope)?
                            {
                                continue;
                            }
                            row.push(Datum::Bytes(epk));
                            ctx.charge_mem(approx_row_bytes(&row))?;
                            r_rows.push(row);
                        }
                    }
                    _ => {
                        for epk in
                            scan_candidate_pks_at(ctx, Some(tx), &schema, &ap, scan_ts).await?
                        {
                            ctx.check_timeout()?;
                            let Some(v) = tx
                                .get_at(
                                    ctx.scoped,
                                    &encode_row_key_from_pk_bytes(
                                        ctx.tenant.tenant_id,
                                        schema.table_id,
                                        &epk,
                                    ),
                                    scan_ts,
                                )
                                .await?
                            else {
                                continue;
                            };
                            let mut row = decode_row_with_pruning(
                                ctx,
                                Some(tx),
                                &schema,
                                &epk,
                                &v,
                                None,
                                BlobReadMode::At(scan_ts),
                            )
                            .await?;
                            if let Some(ref fp) = fast_pred {
                                if !fp.eval(&row)? {
                                    continue;
                                }
                            } else if let Some(ref pf) = pushed
                                && !eval_predicate(pf, &row, &r_scope)?
                            {
                                continue;
                            }
                            row.push(Datum::Bytes(epk));
                            ctx.charge_mem(approx_row_bytes(&row))?;
                            r_rows.push(row);
                        }
                    }
                }
            }
            let col_offset = base_offset + twj_types.len();
            parts.push(MultiJoinPart {
                db_name: eff_db.into_owned(),
                pk_col_slot: col_offset + schema.columns.len(),
                schema,
                alias_lower: eff_alias,
                col_offset,
            });
            match twj_rows.take() {
                None => {
                    twj_rows = Some(r_rows);
                    twj_scope = r_scope;
                    twj_types = r_types;
                }
                Some(l_rows) => {
                    let (lw, rw) = (twj_types.len(), r_types.len());
                    let cs = combine_scopes(&twj_scope, &r_scope, lw);
                    twj_rows = Some(execute_join_op(
                        ctx, kind, l_rows, r_rows, lw, rw, &twj_types, &r_types, &twj_scope,
                        &r_scope, &cs, on_expr, false, false, None,
                    )?);
                    twj_types.extend(r_types);
                    twj_scope = cs;
                }
            }
        }
        let twj_final = twj_rows.unwrap_or_default();
        match cur_rows.take() {
            None => {
                cur_rows = Some(twj_final);
                cur_scope = twj_scope;
                cur_types = twj_types;
            }
            Some(l_rows) => {
                let (lw, rw) = (cur_types.len(), twj_types.len());
                let cs = combine_scopes(&cur_scope, &twj_scope, lw);
                cur_rows = Some(execute_join_op(
                    ctx,
                    SimpleJoinKind::Inner,
                    l_rows,
                    twj_final,
                    lw,
                    rw,
                    &cur_types,
                    &twj_types,
                    &cur_scope,
                    &twj_scope,
                    &cs,
                    None,
                    false,
                    false,
                    None,
                )?);
                cur_types.extend(twj_types);
                cur_scope = cs;
            }
        }
    }
    let mut rows = cur_rows.unwrap_or_default();
    if let Some(we) = selection {
        rows = filter_rows_with_unnest(ctx, Some(tx), rows, we, &cur_scope, &CteMap::new()).await?;
    }
    Ok((parts, rows, cur_scope, cur_types))
}
type JoinRowKeys = Vec<Option<(TableId, Bytes)>>;
type ValidJoinTuple = (Row, JoinRowKeys);
type PreStmtData = HashMap<(TableId, Bytes), (Vec<StoredCell>, Row)>;
/// Unified Phase-1 locking & revalidation for multi-table UPDATE/DELETE JOIN.
/// BUG-39e: Preserves LEFT/RIGHT outer-join rows as NULL-padded when a nullable match vanishes or fails ON concurrently!
#[allow(clippy::too_many_arguments)]
async fn lock_and_revalidate_join_tuples(
    ctx: &ExecCtx<'_>,
    tx: &mut Transaction,
    pre_tx: Option<&Transaction>,
    parts: &[MultiJoinPart],
    target_parts: &BTreeSet<usize>,
    join_ons: &[(usize, usize, SimpleJoinKind, Expr)],
    joined_rows: Vec<Row>,
    scope: &RowScope,
    selection: Option<&Expr>,
) -> DbResult<(Vec<ValidJoinTuple>, PreStmtData)> {
    let mut global_lock_plan: BTreeMap<(TableId, Bytes), (Bytes, bool, Arc<TableSchema>)> =
        BTreeMap::new();
    for jrow in &joined_rows {
        for (pi, p) in parts.iter().enumerate() {
            if let Datum::Bytes(orig_epk) = &jrow[p.pk_col_slot] {
                let rk =
                    encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, p.schema.table_id, orig_epk);
                let is_tgt = target_parts.contains(&pi);
                global_lock_plan
                    .entry((p.schema.table_id, orig_epk.clone()))
                    .and_modify(|e| {
                        e.1 |= is_tgt;
                    })
                    .or_insert((rk, is_tgt, p.schema.clone()));
            }
        }
    }
    let (mut prov_locks, mut pre_stmt_data) = (
        HashMap::with_capacity(global_lock_plan.len()),
        HashMap::with_capacity(global_lock_plan.len()),
    );
    for ((tid_k, orig_epk), (rk, is_tgt, schema)) in global_lock_plan {
        ctx.check_timeout()?;
        let (raw_opt, newly) = tx
            .lock_and_get_latest_provisional(
                ctx.engine,
                ctx.scoped,
                ctx.lock_mgr,
                rk.clone(),
                if is_tgt {
                    LockMode::Exclusive
                } else {
                    LockMode::Shared
                },
            )
            .await?;
        prov_locks.insert((tid_k, orig_epk.clone()), (rk, newly));
        if let Some(raw) = raw_opt {
            let cells = decode_row_cells_bytes(&raw)?;
            let row = decode_row_from_cells(ctx, Some(tx), &schema, &orig_epk, &cells, None, true)
                .await?;
            pre_stmt_data.insert((tid_k, orig_epk), (cells, row));
        }
    }
    let null_pad_part = |jrow: &mut Row, pks: &mut [Option<(TableId, Bytes)>], pi: usize| {
        pks[pi] = None;
        for ci in 0..=parts[pi].schema.columns.len() {
            jrow[parts[pi].col_offset + ci] = Datum::Null;
        }
    };
    let (empty_ctes, mut valid_tuples, mut used_keys) = (
        CteMap::new(),
        Vec::with_capacity(joined_rows.len()),
        HashSet::new(),
    );
    let mut matched_left: HashSet<(usize, JoinRowKeys)> = HashSet::new();
    let mut matched_right: HashSet<(usize, (TableId, Bytes))> = HashSet::new();
    let mut deferred_outer: Vec<(usize, bool, JoinRowKeys, Row, JoinRowKeys)> = Vec::new();
    for mut jrow in joined_rows {
        ctx.check_timeout()?;
        let mut part_keys: JoinRowKeys = vec![None; parts.len()];
        let (mut missing_parts, mut hard_missing) = (Vec::new(), false);
        for (pi, p) in parts.iter().enumerate() {
            if let Datum::Bytes(orig_epk) = &jrow[p.pk_col_slot] {
                let k = (p.schema.table_id, orig_epk.clone());
                if let Some((_, row)) = pre_stmt_data.get(&k) {
                    for (ci, v) in row.iter().enumerate() {
                        jrow[p.col_offset + ci] = v.clone();
                    }
                    part_keys[pi] = Some(k);
                } else {
                    missing_parts.push(pi);
                }
            }
        }
        let mut outer_fallback: Option<(usize, bool, JoinRowKeys)> = None;
        for &mp in &missing_parts {
            if let Some(&(ts, rp, SimpleJoinKind::Left, _)) = join_ons
                .iter()
                .find(|&&(_, rp, k, _)| rp == mp && k == SimpleJoinKind::Left)
                && part_keys[ts..rp].iter().any(Option::is_some)
            {
                null_pad_part(&mut jrow, &mut part_keys, mp);
                outer_fallback = Some((rp, true, part_keys[ts..rp].to_vec()));
            } else if let Some(&(ts, rp, SimpleJoinKind::Right, _)) = join_ons
                .iter()
                .find(|&&(ts, rp, k, _)| mp >= ts && mp < rp && k == SimpleJoinKind::Right)
                && let Some(rk) = part_keys[rp].clone()
            {
                for lpi in ts..rp {
                    null_pad_part(&mut jrow, &mut part_keys, lpi);
                }
                outer_fallback = Some((rp, false, vec![Some(rk)]));
            } else {
                hard_missing = true;
                break;
            }
        }
        if hard_missing {
            continue;
        }
        let mut on_ok = true;
        for &(ts, rp, kind, ref on_e) in join_ons {
            if part_keys[rp].is_some()
                && part_keys[ts..rp].iter().any(Option::is_some)
                && !eval_predicate(on_e, &jrow, scope)?
            {
                match kind {
                    SimpleJoinKind::Left if outer_fallback.is_none() => {
                        null_pad_part(&mut jrow, &mut part_keys, rp);
                        outer_fallback = Some((rp, true, part_keys[ts..rp].to_vec()));
                    }
                    SimpleJoinKind::Right if outer_fallback.is_none() => {
                        let rk = part_keys[rp].clone();
                        for lpi in ts..rp {
                            null_pad_part(&mut jrow, &mut part_keys, lpi);
                        }
                        outer_fallback = Some((rp, false, vec![rk]));
                    }
                    _ => {
                        on_ok = false;
                        break;
                    }
                }
            }
        }
        if !on_ok {
            continue;
        }
        if let Some((rp, is_left, side_key)) = outer_fallback {
            deferred_outer.push((rp, is_left, side_key, jrow, part_keys));
            continue;
        }
        for &(ts, rp, kind, _) in join_ons {
            if kind == SimpleJoinKind::Left && part_keys[rp].is_some() {
                matched_left.insert((rp, part_keys[ts..rp].to_vec()));
            }
            if kind == SimpleJoinKind::Right
                && part_keys[ts..rp].iter().any(Option::is_some)
                && let Some(ref rk) = part_keys[rp]
            {
                matched_right.insert((rp, rk.clone()));
            }
        }
        if selection.as_ref().is_none()
            || eval_dml_predicate(
                ctx,
                pre_tx,
                tx,
                selection.unwrap(),
                &jrow,
                scope,
                &empty_ctes,
            )
            .await?
        {
            for pk in part_keys.iter().flatten() {
                used_keys.insert(pk.clone());
            }
            valid_tuples.push((jrow, part_keys));
        }
    }
    let mut emitted_outer = HashSet::new();
    for (rp, is_left, side_key, jrow, part_keys) in deferred_outer {
        let already = if is_left {
            matched_left.contains(&(rp, side_key.clone()))
        } else {
            side_key
                .first()
                .and_then(|o| o.as_ref())
                .is_some_and(|rk| matched_right.contains(&(rp, rk.clone())))
        };
        if already || !emitted_outer.insert((rp, is_left, side_key)) {
            continue;
        }
        if selection.as_ref().is_none()
            || eval_dml_predicate(
                ctx,
                pre_tx,
                tx,
                selection.unwrap(),
                &jrow,
                scope,
                &empty_ctes,
            )
            .await?
        {
            for pk in part_keys.iter().flatten() {
                used_keys.insert(pk.clone());
            }
            valid_tuples.push((jrow, part_keys));
        }
    }
    for (k, (rk, newly)) in prov_locks {
        if newly && !used_keys.contains(&k) {
            tx.unlock_provisional(ctx.lock_mgr, &rk);
        }
    }
    Ok((valid_tuples, pre_stmt_data))
}
fn collect_join_ons(
    sources: &[TableWithJoins],
) -> DbResult<Vec<(usize, usize, SimpleJoinKind, Expr)>> {
    let (mut out, mut pc) = (Vec::new(), 0usize);
    for twj in sources {
        let ts = pc;
        let mut items: Vec<(&TableFactor, SimpleJoinKind, Option<&Expr>)> =
            vec![(&twj.relation, SimpleJoinKind::Inner, None)];
        push_joins(&mut items, &twj.joins)?;
        for (_, kind, on_opt) in items {
            if let Some(oe) = on_opt {
                out.push((ts, pc, kind, oe.clone()));
            }
            pc += 1;
        }
    }
    Ok(out)
}
fn finish_multi_dml(
    ctx: &ExecCtx<'_>,
    tx: &mut Transaction,
    pre_tx: Option<Transaction>,
    sp: usize,
    parts: &[MultiJoinPart],
    target_parts: &BTreeSet<usize>,
    res: DbResult<u64>,
) -> DbResult<ExecutionOutput> {
    if let Some(ref pt) = pre_tx {
        tx.observe_read_ts(pt.max_observed_read_ts());
    }
    match res {
        Ok(c) => {
            for &pi in target_parts {
                let mut pctx = *ctx;
                pctx.database = &parts[pi].db_name;
                pctx.notify_table_write(&parts[pi].schema, c);
            }
            Ok(ExecutionOutput::affected(c, None, tx.read_ts))
        }
        Err(e) => {
            tx.rollback_to(sp);
            Err(e)
        }
    }
}
fn precheck_multi_dml_privs(
    ctx: &ExecCtx<'_>,
    sources: &[TableWithJoins],
    specs: &[(Option<String>, String)],
    priv_: Privilege,
) -> DbResult<()> {
    let pre: Vec<(String, String, String)> = sources
        .iter()
        .flat_map(|twj| std::iter::once(&twj.relation).chain(twj.joins.iter().map(|j| &j.relation)))
        .filter_map(|f| {
            extract_db_table_and_alias(ctx.database, f)
                .ok()
                .map(|(db, tn, al)| {
                    (
                        al.unwrap_or_else(|| tn.clone()).to_ascii_lowercase(),
                        db.into_owned(),
                        tn,
                    )
                })
        })
        .collect();
    for (db_opt, tn) in specs {
        let hit = if let Some(db) = db_opt {
            pre.iter().find(|(al, dbn, name)| {
                dbn.eq_ignore_ascii_case(db) && (al == tn || name.eq_ignore_ascii_case(tn))
            })
        } else {
            pre.iter().find(|(al, _, _)| al == tn).or_else(|| {
                pre.iter()
                    .find(|(_, _, name)| name.eq_ignore_ascii_case(tn))
            })
        };
        if let Some((_, dbn, tname)) = hit {
            ctx.tenant.check_privilege(dbn, Some(tname), priv_)?;
        }
    }
    Ok(())
}
#[allow(clippy::too_many_arguments)]
async fn execute_update(
    ctx: &ExecCtx<'_>,
    tx: &mut Transaction,
    table: TableWithJoins,
    assignments: Vec<Assignment>,
    selection: Option<Expr>,
    order_by: Vec<OrderByExpr>,
    limit: Option<Expr>,
    returning: Option<Vec<SelectItem>>,
) -> DbResult<ExecutionOutput> {
    if table.joins.is_empty() {
        return Box::pin(execute_dml_scan(
            ctx,
            tx,
            &table.relation,
            DmlOp::Update(assignments),
            selection,
            order_by,
            limit,
            returning,
        ))
        .await;
    }
    if returning.is_some() {
        return Err(DbError::Unsupported(
            "RETURNING is not supported with multi-table UPDATE ... JOIN".into(),
        ));
    }
    if !order_by.is_empty() || limit.is_some() {
        return Err(DbError::Unsupported(
            "ORDER BY / LIMIT is not supported with multi-table UPDATE ... JOIN".into(),
        ));
    }
    let pre_specs: Vec<_> = assignments
        .iter()
        .filter_map(|a| match &a.target {
            AssignmentTarget::ColumnName(o) if o.0.len() >= 2 => Some((
                None,
                o.0[o.0.len() - 2]
                    .to_string()
                    .trim_matches('`')
                    .to_ascii_lowercase(),
            )),
            _ => None,
        })
        .collect();
    precheck_multi_dml_privs(
        ctx,
        std::slice::from_ref(&table),
        &pre_specs,
        Privilege::Update,
    )?;
    let (parts, joined_rows, scope, _) = Box::pin(load_joined_rows_with_pks(
        ctx,
        tx,
        std::slice::from_ref(&table),
        selection.as_ref(),
    ))
    .await?;
    let (mut grouped, mut target_parts) = (Vec::with_capacity(assignments.len()), BTreeSet::new());
    for a in assignments {
        let AssignmentTarget::ColumnName(obj) = &a.target else {
            return Err(DbError::Unsupported(format!(
                "assignment target {}",
                a.target
            )));
        };
        let (pi, ci) = if obj.0.len() >= 2 {
            let db_opt = (obj.0.len() >= 3).then(|| {
                obj.0[obj.0.len() - 3]
                    .to_string()
                    .trim_matches('`')
                    .to_ascii_lowercase()
            });
            let (tbl, col_n) = (
                obj.0[obj.0.len() - 2]
                    .to_string()
                    .trim_matches('`')
                    .to_ascii_lowercase(),
                object_name_last(obj),
            );
            let pi = resolve_multi_join_part(&parts, db_opt.as_deref(), &tbl)?;
            (
                pi,
                parts[pi]
                    .schema
                    .column_index(&col_n)
                    .ok_or(DbError::ColumnNotFound(col_n))?,
            )
        } else {
            let col_n = object_name_last(obj);
            let m: Vec<_> = parts
                .iter()
                .enumerate()
                .filter_map(|(pi, p)| p.schema.column_index(&col_n).map(|ci| (pi, ci)))
                .collect();
            match m.len() {
                1 => m[0],
                0 => return Err(DbError::ColumnNotFound(col_n)),
                _ => {
                    return Err(DbError::SemanticError(format!(
                        "column '{col_n}' in field list is ambiguous"
                    )));
                }
            }
        };
        reject_generated_write(&parts[pi].schema, ci)?;
        target_parts.insert(pi);
        grouped.push((pi, ci, a.value));
    }
    for &pi in &target_parts {
        ctx.tenant.check_privilege(
            &parts[pi].db_name,
            Some(&parts[pi].schema.name),
            Privilege::Update,
        )?;
    }
    let (pre_tx, join_ons, empty_ctes, sp) = (
        (grouped.iter().any(|(_, _, e)| expr_has_subquery(e))
            || selection.as_ref().is_some_and(expr_has_subquery))
        .then(|| snapshot_tx_for_dml(tx)),
        collect_join_ons(std::slice::from_ref(&table))?,
        CteMap::new(),
        tx.savepoint(),
    );
    let res: DbResult<u64> = async {
        let (valid_tuples, mut live_data) = Box::pin(lock_and_revalidate_join_tuples(
            ctx,
            tx,
            pre_tx.as_ref(),
            &parts,
            &target_parts,
            &join_ons,
            joined_rows,
            &scope,
            selection.as_ref(),
        ))
        .await?;
        let (mut live_pk, mut touched_distinct, any_se) = (
            HashMap::<(TableId, Bytes), Bytes>::new(),
            HashSet::<(TableId, Bytes)>::new(),
            parts
                .iter()
                .any(|p| p.schema.has_triggers || p.schema.has_inbound_fks),
        );
        for (mut jrow, part_keys) in valid_tuples {
            ctx.check_timeout()?;
            let pending_parts: Vec<usize> = target_parts
                .iter()
                .copied()
                .filter(|&pi| {
                    part_keys[pi]
                        .as_ref()
                        .is_some_and(|k| !touched_distinct.contains(k))
                })
                .collect();
            if pending_parts.is_empty() {
                continue;
            }
            for (pi, pk_info) in part_keys.iter().enumerate() {
                if let Some((tid_k, orig_epk)) = pk_info {
                    let cur_epk = live_pk
                        .get(&(*tid_k, orig_epk.clone()))
                        .cloned()
                        .unwrap_or_else(|| orig_epk.clone());
                    if any_se
                        && let Some(raw) = tx
                            .get_at(
                                ctx.scoped,
                                &encode_row_key_from_pk_bytes(
                                    ctx.tenant.tenant_id,
                                    *tid_k,
                                    &cur_epk,
                                ),
                                ctx.engine.visible_lsn(),
                            )
                            .await?
                    {
                        let c = decode_row_cells_bytes(&raw)?;
                        let r = decode_row_from_cells(
                            ctx,
                            Some(tx),
                            &parts[pi].schema,
                            &cur_epk,
                            &c,
                            None,
                            true,
                        )
                        .await?;
                        live_data.insert((*tid_k, orig_epk.clone()), (c, r));
                    }
                    if let Some((_, row)) = live_data.get(&(*tid_k, orig_epk.clone())) {
                        for (ci, v) in row.iter().enumerate() {
                            jrow[parts[pi].col_offset + ci] = v.clone();
                        }
                    }
                }
            }
            let mut eval_vals = Vec::with_capacity(grouped.len());
            for (tpi, ci, val_expr) in &grouped {
                if !pending_parts.contains(tpi) {
                    continue;
                }
                let mut rs = InSetScope::new();
                let ve = if expr_has_subquery(val_expr) {
                    materialize_subqueries_impl(
                        ctx,
                        pre_tx.as_ref().or(Some(tx)),
                        val_expr.clone(),
                        Some((&jrow, &scope)),
                        &empty_ctes,
                        &mut rs,
                    )
                    .await?
                } else {
                    val_expr.clone()
                };
                eval_vals.push((
                    *tpi,
                    *ci,
                    cast_column(
                        &eval_expr(&ve, &jrow, &scope)?,
                        &parts[*tpi].schema.columns[*ci],
                    )?,
                ));
            }
            let mut physical: Vec<(TableId, Bytes, usize, Vec<usize>)> =
                Vec::with_capacity(pending_parts.len());
            for pi in pending_parts {
                let Some((tid_k, orig_epk)) = part_keys[pi].clone() else {
                    continue;
                };
                if let Some(ex) = physical
                    .iter_mut()
                    .find(|(t, k, _, _)| *t == tid_k && *k == orig_epk)
                {
                    ex.3.push(pi);
                } else {
                    physical.push((tid_k, orig_epk, pi, vec![pi]));
                }
            }
            for (tid_k, orig_epk, primary_pi, pis) in physical {
                let schema = &parts[primary_pi].schema;
                let cur_epk = live_pk
                    .get(&(tid_k, orig_epk.clone()))
                    .cloned()
                    .unwrap_or_else(|| orig_epk.clone());
                let (old_cells, old_row) = if any_se {
                    let Some(raw) = tx
                        .get_at(
                            ctx.scoped,
                            &encode_row_key_from_pk_bytes(
                                ctx.tenant.tenant_id,
                                schema.table_id,
                                &cur_epk,
                            ),
                            ctx.engine.visible_lsn(),
                        )
                        .await?
                    else {
                        continue;
                    };
                    live_data.remove(&(tid_k, orig_epk.clone()));
                    let c = decode_row_cells_bytes(&raw)?;
                    let r = decode_row_from_cells(ctx, Some(tx), schema, &cur_epk, &c, None, true)
                        .await?;
                    (c, r)
                } else if let Some(v) = live_data.remove(&(tid_k, orig_epk.clone())) {
                    v
                } else {
                    let Some(raw) = tx
                        .lock_and_get_latest(
                            ctx.engine,
                            ctx.scoped,
                            ctx.lock_mgr,
                            encode_row_key_from_pk_bytes(
                                ctx.tenant.tenant_id,
                                schema.table_id,
                                &cur_epk,
                            ),
                            LockMode::Exclusive,
                        )
                        .await?
                    else {
                        continue;
                    };
                    let c = decode_row_cells_bytes(&raw)?;
                    let r = decode_row_from_cells(ctx, Some(tx), schema, &cur_epk, &c, None, true)
                        .await?;
                    (c, r)
                };
                let mut new_row = old_row.clone();
                for (tpi, ci, v) in &eval_vals {
                    if pis.contains(tpi) {
                        new_row[*ci] = v.clone();
                    }
                }
                refresh_timestamps(ctx, schema, &old_row, &mut new_row, |i| {
                    eval_vals
                        .iter()
                        .any(|(pi, ci, _)| pis.contains(pi) && *ci == i)
                });
                let mut pctx = *ctx;
                pctx.database = &parts[primary_pi].db_name;
                if commit_validated_update(
                    &pctx,
                    tx,
                    schema,
                    &cur_epk,
                    &old_row,
                    &old_cells,
                    &mut new_row,
                )
                .await?
                {
                    let new_epk = encode_table_pk_suffix(schema, &new_row);
                    if let Some(raw_now) = tx
                        .get_at(
                            ctx.scoped,
                            &encode_row_key_from_pk_bytes(
                                ctx.tenant.tenant_id,
                                schema.table_id,
                                &new_epk,
                            ),
                            ctx.engine.visible_lsn(),
                        )
                        .await?
                    {
                        let nc = decode_row_cells_bytes(&raw_now)?;
                        let nr =
                            decode_row_from_cells(ctx, Some(tx), schema, &new_epk, &nc, None, true)
                                .await?;
                        live_data.insert((tid_k, orig_epk.clone()), (nc, nr));
                    }
                    live_pk.insert((schema.table_id, orig_epk.clone()), new_epk);
                    touched_distinct.insert((schema.table_id, orig_epk));
                }
            }
        }
        Ok(touched_distinct.len() as u64)
    }
    .await;
    finish_multi_dml(ctx, tx, pre_tx, sp, &parts, &target_parts, res)
}
async fn execute_delete(
    ctx: &ExecCtx<'_>,
    tx: &mut Transaction,
    del: Delete,
) -> DbResult<ExecutionOutput> {
    let tables = match del.from {
        FromTable::WithFromKeyword(t) | FromTable::WithoutKeyword(t) => t,
    };
    if tables.len() <= 1
        && del.tables.is_empty()
        && !tables.first().is_some_and(|t| !t.joins.is_empty())
        && del.using.is_none()
    {
        let rel = &tables
            .first()
            .ok_or_else(|| DbError::SyntaxError("DELETE missing table".into()))?
            .relation;
        return Box::pin(execute_dml_scan(
            ctx,
            tx,
            rel,
            DmlOp::Delete,
            del.selection,
            del.order_by,
            del.limit,
            del.returning,
        ))
        .await;
    }
    if del.returning.is_some() {
        return Err(DbError::Unsupported(
            "RETURNING is not supported with multi-table DELETE ... JOIN".into(),
        ));
    }
    if !del.order_by.is_empty() || del.limit.is_some() {
        return Err(DbError::Unsupported(
            "ORDER BY / LIMIT is not supported with multi-table DELETE ... JOIN".into(),
        ));
    }
    let join_sources: Vec<TableWithJoins> = if let Some(using_tbls) = del.using {
        let using_keys: HashSet<(String, String)> = using_tbls
            .iter()
            .flat_map(|twj| {
                std::iter::once(&twj.relation).chain(twj.joins.iter().map(|j| &j.relation))
            })
            .filter_map(|f| {
                extract_db_table_and_alias(ctx.database, f)
                    .ok()
                    .map(|(db, tn, al)| {
                        (
                            db.to_ascii_lowercase(),
                            al.unwrap_or(tn).to_ascii_lowercase(),
                        )
                    })
            })
            .collect();
        let mut c: Vec<_> = tables
            .iter()
            .filter(|t| {
                extract_db_table_and_alias(ctx.database, &t.relation)
                    .ok()
                    .is_some_and(|(db, tn, al)| {
                        !using_keys.contains(&(
                            db.to_ascii_lowercase(),
                            al.unwrap_or(tn).to_ascii_lowercase(),
                        ))
                    })
            })
            .cloned()
            .collect();
        c.extend(using_tbls);
        c
    } else {
        tables.clone()
    };
    let target_specs: Vec<(Option<String>, String)> = if !del.tables.is_empty() {
        del.tables
            .iter()
            .map(|n| {
                if n.0.len() >= 2 {
                    let (db, tn) = resolve_db_and_table(ctx.database, n)?;
                    Ok((Some(db.to_ascii_lowercase()), tn.to_ascii_lowercase()))
                } else {
                    Ok((None, object_name_last(n).to_ascii_lowercase()))
                }
            })
            .collect::<DbResult<_>>()?
    } else {
        tables
            .iter()
            .filter_map(|twj| {
                extract_db_table_and_alias(ctx.database, &twj.relation)
                    .ok()
                    .map(|(db, tn, al)| {
                        if let Some(a) = al {
                            (None, a.to_ascii_lowercase())
                        } else {
                            (Some(db.to_ascii_lowercase()), tn.to_ascii_lowercase())
                        }
                    })
            })
            .collect()
    };
    precheck_multi_dml_privs(ctx, &join_sources, &target_specs, Privilege::Delete)?;
    let (parts, joined_rows, del_scope, _) = Box::pin(load_joined_rows_with_pks(
        ctx,
        tx,
        &join_sources,
        del.selection.as_ref(),
    ))
    .await?;
    let join_ons = collect_join_ons(&join_sources)?;
    let mut target_parts = BTreeSet::new();
    for (db_opt, tn) in target_specs {
        target_parts.insert(resolve_multi_join_part(&parts, db_opt.as_deref(), &tn)?);
    }
    for &pi in &target_parts {
        ctx.tenant.check_privilege(
            &parts[pi].db_name,
            Some(&parts[pi].schema.name),
            Privilege::Delete,
        )?;
    }
    let (pre_tx, sp) = (
        del.selection
            .as_ref()
            .is_some_and(expr_has_subquery)
            .then(|| snapshot_tx_for_dml(tx)),
        tx.savepoint(),
    );
    let res: DbResult<u64> = async {
        let (valid_tuples, _) = Box::pin(lock_and_revalidate_join_tuples(
            ctx,
            tx,
            pre_tx.as_ref(),
            &parts,
            &target_parts,
            &join_ons,
            joined_rows,
            &del_scope,
            del.selection.as_ref(),
        ))
        .await?;
        let (mut to_del_set, mut to_del_order, mut cnt) = (HashSet::new(), Vec::new(), 0u64);
        for (_, part_keys) in valid_tuples {
            for &pi in &target_parts {
                if let Some((tid_k, epk)) = part_keys[pi].clone()
                    && to_del_set.insert((tid_k, epk.clone()))
                {
                    to_del_order.push((pi, epk));
                }
            }
        }
        for (pi, epk) in to_del_order {
            ctx.check_timeout()?;
            let schema = &parts[pi].schema;
            let rk = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, schema.table_id, &epk);
            let Some(raw) = tx
                .lock_and_get_latest(
                    ctx.engine,
                    ctx.scoped,
                    ctx.lock_mgr,
                    rk.clone(),
                    LockMode::Exclusive,
                )
                .await?
            else {
                continue;
            };
            let old_cells = decode_row_cells_bytes(&raw)?;
            let old_row =
                decode_row_from_cells(ctx, Some(tx), schema, &epk, &old_cells, None, true).await?;
            let mut pctx = *ctx;
            pctx.database = &parts[pi].db_name;
            if delete_locked_row_full(&pctx, tx, schema, rk, &epk, old_cells, old_row).await? {
                cnt += 1;
            }
        }
        Ok(cnt)
    }
    .await;
    finish_multi_dml(ctx, tx, pre_tx, sp, &parts, &target_parts, res)
}
#[inline]
fn combine_scopes(ls: &RowScope, rs: &RowScope, lw: usize) -> RowScope {
    let mut cb = Vec::with_capacity(ls.bindings.len() + rs.bindings.len());
    cb.extend(ls.bindings.iter().cloned());
    cb.extend(rs.bindings.iter().cloned().map(|mut b| {
        b.index += lw;
        b
    }));
    RowScope { bindings: cb }
}
fn build_inlj_key_tuples(
    l_rows: &[Row],
    pairs: &[(usize, usize)],
    r_schema: &TableSchema,
) -> Option<Vec<Vec<Datum>>> {
    let (mut seen, mut out) = (
        HashSet::with_capacity(l_rows.len()),
        Vec::with_capacity(l_rows.len()),
    );
    for lr in l_rows {
        let (mut tuple, mut matched) = (Vec::with_capacity(pairs.len()), true);
        for &(li, ri) in pairs {
            match inlj_cast_key_datum(&lr[li], &r_schema.columns[ri]) {
                InljKeyCast::Val(d) => tuple.push(d),
                InljKeyCast::NoMatch => {
                    matched = false;
                    break;
                }
                InljKeyCast::Unsupported => return None,
            }
        }
        if matched && seen.insert(tuple.clone()) {
            out.push(tuple);
        }
    }
    Some(out)
}
#[allow(clippy::too_many_arguments)]
fn record_explain_table_ap(
    s: &TableSchema,
    ap: &AccessPath,
    needed: Option<&HashSet<u16>>,
    filter: Option<&Expr>,
    possible_keys: &mut Vec<String>,
    access_type: &mut String,
    used_key: &mut Option<String>,
    extra_parts: &mut Vec<String>,
) -> usize {
    let pruned_blobs = needed.map_or(0, |ids| {
        s.columns
            .iter()
            .filter(|c| {
                matches!(
                    c.data_type,
                    DataType::Json | DataType::Blob | DataType::Text
                ) && !ids.contains(&c.col_id)
            })
            .count()
    });
    if !s.has_implicit_rowid {
        possible_keys.push("PRIMARY".into());
    }
    for i in s.indexes.iter().filter(|i| i.state == IndexState::Ready) {
        possible_keys.push(i.name.clone());
    }
    match ap {
        AccessPath::PkPointGet { .. } => {
            *access_type = "const".into();
            *used_key = Some("PRIMARY".into());
        }
        AccessPath::PkMultiPointGet { .. } | AccessPath::PkRangeScan { .. } => {
            *access_type = "range".into();
            *used_key = Some("PRIMARY".into());
        }
        AccessPath::IndexScan { index, .. } | AccessPath::IndexMultiPointScan { index, .. } => {
            *access_type = "ref".into();
            *used_key = Some(index.name.clone());
            if try_build_covering_index_map(s, index, needed, filter).is_some() {
                extra_parts.push("Using index".into());
            }
        }
        AccessPath::MultiValuedIndexScan { index, .. } => {
            *access_type = "range".into();
            *used_key = Some(index.name.clone());
            extra_parts.push("Using multivalued index".into());
        }
        AccessPath::InvertedIndexScan { index, .. } => {
            *access_type = "index_merge".into();
            *used_key = Some(index.name.clone());
            extra_parts.push("Using inverted index".into());
        }
        AccessPath::TableScan => *access_type = "ALL".into(),
    }
    pruned_blobs
}
fn is_info_schema_name(ctx: &ExecCtx<'_>, obj: &ObjectName) -> Option<String> {
    if obj.0.len() >= 2
        && obj.0[obj.0.len() - 2]
            .to_string()
            .trim_matches('`')
            .eq_ignore_ascii_case("information_schema")
    {
        return Some(object_name_last(obj));
    }
    if obj.0.len() == 1 && ctx.database.eq_ignore_ascii_case("information_schema") {
        return Some(object_name_last(obj));
    }
    None
}
async fn table_stats_and_rows(
    ctx: &ExecCtx<'_>,
    schema: &TableSchema,
) -> (Option<Arc<TableStats>>, u64) {
    let stats = ctx
        .catalog
        .get_table_stats(ctx.tenant.tenant_id, schema.db_id, schema.table_id)
        .await
        .ok()
        .flatten();
    let rows = stats.as_ref().map_or_else(
        || {
            let p = encode_table_row_prefix(ctx.tenant.tenant_id, schema.table_id);
            ctx.scoped
                .approx_range_entries(&p, &prefix_end(&p).unwrap())
        },
        |s| s.row_count,
    );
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
    ctx: &ExecCtx<'_>,
    l_schema: Option<&TableSchema>,
    l_pk_ord: bool,
    l_est: u64,
    l_types: &[DataType],
    l_scope: &RowScope,
    r_schema: &TableSchema,
    r_est: u64,
    r_types: &[DataType],
    r_scope: &RowScope,
    cs: &RowScope,
    jkind: Option<SimpleJoinKind>,
    on_expr: Option<&Expr>,
    r_name: &str,
) -> String {
    let is_inner = matches!(jkind, Some(SimpleJoinKind::Inner));
    let inlj = if matches!(jkind, Some(SimpleJoinKind::Inner | SimpleJoinKind::Left))
        && let Some(oe) = on_expr
    {
        choose_inlj_plan(r_schema, l_types, r_types, l_scope, r_scope, cs, oe)
    } else {
        None
    };
    let (mut eqs, mut _rest) = (Vec::new(), Vec::new());
    if let Some(oe) = on_expr {
        split_join_equi(
            oe, l_types, r_types, l_scope, r_scope, cs, &mut eqs, &mut _rest,
        );
    }
    let inlj_u = inlj.as_ref().is_some_and(|jp| match jp {
        JoinIndexPlan::PkPoint { .. } => true,
        JoinIndexPlan::SecondaryIndex { index, pairs } => {
            index.is_unique && pairs.len() == index.columns.len()
        }
        _ => false,
    });
    let col_eqs: Vec<(usize, usize)> = eqs
        .iter()
        .filter_map(|&(l, r, _)| match (l, r) {
            (JoinKeySide::Col(li), JoinKeySide::Col(ri)) => Some((li, ri)),
            _ => None,
        })
        .collect();
    let l_sorted = l_pk_ord
        && col_eqs.len() == eqs.len()
        && l_schema.is_some_and(|ls| {
            !col_eqs.is_empty()
                && is_eq_cols_pk_prefix(ls, &col_eqs.iter().map(|e| e.0).collect::<Vec<_>>())
        });
    let r_sorted = col_eqs.len() == eqs.len()
        && !col_eqs.is_empty()
        && is_eq_cols_pk_prefix(r_schema, &col_eqs.iter().map(|e| e.1).collect::<Vec<_>>());
    let phys = choose_physical_join(
        !eqs.is_empty(),
        inlj.is_some() && l_est <= INLJ_MAX_DRIVING_ROWS as u64,
        inlj_u,
        is_inner,
        l_est,
        r_est,
        l_sorted,
        r_sorted,
        false,
        (ctx.tenant.quota.max_query_memory_bytes / 128).max(64),
    );
    match (phys, inlj) {
        (PhysicalJoinKind::Inlj, Some(jp)) => jp.describe(r_name),
        (PhysicalJoinKind::MergeJoin { .. }, _) => format!("MergeJoin({r_name})"),
        (PhysicalJoinKind::HashJoin { .. }, _) => format!("HashJoin({r_name})"),
        _ => format!("NestedLoopJoin({r_name})"),
    }
}
fn check_expr_subquery_privileges(
    ctx: &ExecCtx<'_>,
    expr: &Expr,
    ctes: &HashSet<String>,
) -> DbResult<()> {
    let mut err = None;
    let _ = visit_expressions(expr, |e| {
        if let Expr::Subquery(sq)
        | Expr::Exists { subquery: sq, .. }
        | Expr::In {
            target: InTarget::Subquery(sq),
            ..
        } = e
            && let Err(e) = check_query_explain_privileges(ctx, sq, ctes)
        {
            err = Some(e);
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    });
    err.map_or(Ok(()), Err)
}
fn check_set_expr_explain_privileges(
    ctx: &ExecCtx<'_>,
    body: &SetExpr,
    ctes: &HashSet<String>,
) -> DbResult<()> {
    match body {
        SetExpr::Select(sel) => {
            for twj in &sel.from {
                for f in std::iter::once(&twj.relation).chain(twj.joins.iter().map(|j| &j.relation))
                {
                    match f {
                        TableFactor::Table { name, .. }
                            if is_info_schema_name(ctx, name).is_none() =>
                        {
                            let (eff_db, tn) = resolve_db_and_table(ctx.database, name)?;
                            if !(name.0.len() == 1 && ctes.contains(&tn.to_ascii_lowercase())) {
                                ctx.tenant.check_privilege(
                                    &eff_db,
                                    Some(&tn),
                                    Privilege::Select,
                                )?;
                            }
                        }
                        TableFactor::Derived { subquery, .. } => {
                            check_query_explain_privileges(ctx, subquery, ctes)?
                        }
                        _ => {}
                    }
                }
                for j in &twj.joins {
                    if let Some(e) = join_on_expr(&j.join_operator) {
                        check_expr_subquery_privileges(ctx, e, ctes)?;
                    }
                }
            }
            for item in &sel.projection {
                if let SelectItem::UnnamedExpr(e)
                | SelectItem::ExprWithAlias { expr: e, .. }
                | SelectItem::ExprWithAliases { expr: e, .. } = item
                {
                    check_expr_subquery_privileges(ctx, e, ctes)?;
                }
            }
            if let Some(we) = &sel.selection {
                check_expr_subquery_privileges(ctx, we, ctes)?;
            }
            if let Some(hv) = &sel.having {
                check_expr_subquery_privileges(ctx, hv, ctes)?;
            }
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
fn check_query_explain_privileges(
    ctx: &ExecCtx<'_>,
    q: &Query,
    outer_ctes: &HashSet<String>,
) -> DbResult<()> {
    let mut local = outer_ctes.clone();
    if let Some(w) = &q.with {
        for cte in &w.cte_tables {
            if w.recursive {
                local.insert(ident_name(&cte.alias.name).to_ascii_lowercase());
            }
            check_query_explain_privileges(ctx, &cte.query, &local)?;
            local.insert(ident_name(&cte.alias.name).to_ascii_lowercase());
        }
    }
    check_set_expr_explain_privileges(ctx, &q.body, &local)
}
async fn execute_explain(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    is_json: bool,
    stmt: Statement,
) -> DbResult<ExecutionOutput> {
    let (mut plan_parts, mut cte_names, mut possible_keys, mut extra_parts) =
        (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let (mut select_type, mut tbl_name, mut access_type, mut used_key) = (
        "SIMPLE".to_string(),
        String::new(),
        "ALL".to_string(),
        None::<String>,
    );
    let (mut has_win, mut has_agg, mut has_sort, mut has_lim, mut pruned_blobs) =
        (false, false, false, false, 0usize);
    let (mut est_rows, mut est_cost, mut used_stats) = (0u64, 0.0f64, false);
    match stmt {
        Statement::Query(q) => {
            check_query_explain_privileges(ctx, &q, &HashSet::new())?;
            if let Some(w) = &q.with {
                if w.recursive {
                    select_type = "RECURSIVE_CTE".into();
                }
                cte_names = w
                    .cte_tables
                    .iter()
                    .map(|c| ident_name(&c.alias.name))
                    .collect();
                plan_parts.push(format!("WithCTE({})", cte_names.join(", ")));
            }
            match *q.body {
                SetExpr::Select(sel) => {
                    has_win = projection_has_window(&sel.projection);
                    has_agg = !matches!(&sel.group_by, GroupByExpr::Expressions(v, _) if v.is_empty())
                        || has_aggregate_in_projection(&sel.projection);
                    (has_sort, has_lim) = (q.order_by.is_some(), q.limit_clause.is_some());
                    if let Some(first) = sel.from.first()
                        && let Ok((first_db, tname, talias)) =
                            extract_db_table_and_alias(ctx.database, &first.relation)
                    {
                        let first_unqual = matches!(&first.relation, TableFactor::Table { name, .. } if name.0.len() == 1);
                        tbl_name = tname.clone();
                        if let TableFactor::Table { name: obj_n, .. } = &first.relation
                            && let Some(ist) = is_info_schema_name(ctx, obj_n)
                        {
                            access_type = "SYSTEM".into();
                            plan_parts.push(format!("InformationSchemaScan({ist})"));
                        } else {
                            let (single_exp, (star, refs)) = (
                                sel.from.len() == 1 && first.joins.is_empty(),
                                collect_select_ref_exprs(&sel, q.order_by.as_ref()),
                            );
                            let unique_aliases_exp = if single_exp {
                                HashSet::new()
                            } else {
                                collect_unique_table_aliases(&sel)
                            };
                            let cte_set: HashSet<String> =
                                cte_names.iter().map(|c| c.to_ascii_lowercase()).collect();
                            let mut cbo_handled = false;
                            if !single_exp
                                && let Ok(pending_exp) = {
                                    let mut p = Vec::new();
                                    push_joins(&mut p, &first.joins).map(|()| p)
                                }
                                && let Some(cbo) = try_cbo_plan_inner_joins(
                                    ctx,
                                    tx,
                                    &first.relation,
                                    &pending_exp,
                                    sel.selection.as_ref(),
                                    &unique_aliases_exp,
                                    &cte_set,
                                )
                                .await?
                            {
                                cbo_handled = true;
                                let drv = &cbo.nodes[cbo.driving_idx];
                                tbl_name = drv.table_name.clone();
                                let needed_drv =
                                    collect_referenced_col_ids(&drv.schema, &refs, star);
                                let choice = cbo_access_path_for_table(
                                    ctx,
                                    &drv.schema,
                                    None,
                                    drv.pushed_filter.as_ref(),
                                    needed_drv.as_ref(),
                                )
                                .await;
                                (est_rows, est_cost, used_stats) =
                                    (choice.est_rows, choice.est_cost, choice.used_stats);
                                pruned_blobs = record_explain_table_ap(
                                    &drv.schema,
                                    &choice.path,
                                    needed_drv.as_ref(),
                                    drv.pushed_filter.as_ref(),
                                    &mut possible_keys,
                                    &mut access_type,
                                    &mut used_key,
                                    &mut extra_parts,
                                );
                                extra_parts.push("CBO join reorder".into());
                                if pruned_blobs > 0 {
                                    extra_parts.push(format!("Pruned blobs={pruned_blobs}"));
                                }
                                plan_parts
                                    .push(choice.path.describe(&drv.schema.name, pruned_blobs));
                                let (mut cur_scope, mut cur_types, mut cur_est, mut cur_pk_ord) = (
                                    drv.scope.clone(),
                                    drv.types.clone(),
                                    drv.est_rows,
                                    is_pk_ordered_ap(&choice.path),
                                );
                                for step in &cbo.steps {
                                    let rn = &cbo.nodes[step.table_idx];
                                    let cs = combine_scopes(&cur_scope, &rn.scope, cur_types.len());
                                    let jl = describe_explain_join(
                                        ctx,
                                        Some(&drv.schema),
                                        cur_pk_ord,
                                        cur_est,
                                        &cur_types,
                                        &cur_scope,
                                        &rn.schema,
                                        rn.est_rows,
                                        &rn.types,
                                        &rn.scope,
                                        &cs,
                                        Some(SimpleJoinKind::Inner),
                                        step.on_expr.as_ref(),
                                        &rn.table_name,
                                    );
                                    plan_parts.push(jl.clone());
                                    extra_parts.push(jl);
                                    cur_est = cur_est.min(rn.est_rows).max(1);
                                    cur_pk_ord = false;
                                    cur_types.extend(rn.types.iter().cloned());
                                    cur_scope = cs;
                                }
                            }
                            let mut full_scope_for_unnest = None;
                            if !cbo_handled {
                                let mut exp_state = None;
                                if first_unqual
                                    && cte_names.iter().any(|c| c.eq_ignore_ascii_case(&tname))
                                {
                                    access_type = "CTE".into();
                                    plan_parts.push(format!("CteScan({tname})"));
                                } else if let Some(s) = ctx
                                    .catalog
                                    .get_table_arc_at(
                                        ctx.tenant.tenant_id,
                                        &first_db,
                                        &tname,
                                        tx,
                                        ctx.catalog_lsn(tx),
                                    )
                                    .await?
                                {
                                    let (t_scope, needed) = (
                                        table_scope(&s, talias.as_deref()),
                                        collect_referenced_col_ids(&s, &refs, star),
                                    );
                                    let (eff_rel, shadow) = (
                                        talias.as_deref().unwrap_or(&s.name),
                                        collect_shadowing_aliases(&sel.projection, &t_scope),
                                    );
                                    let oe = q.order_by.as_ref().and_then(|ob| match &ob.kind {
                                        OrderByKind::Expressions(e) => Some(e.as_slice()),
                                        _ => None,
                                    });
                                    let choice = cbo_access_path_for_table(
                                        ctx,
                                        &s,
                                        Some(eff_rel),
                                        sel.selection.as_ref(),
                                        needed.as_ref(),
                                    )
                                    .await;
                                    (est_rows, est_cost, used_stats) =
                                        (choice.est_rows, choice.est_cost, choice.used_stats);
                                    let (ap, rev, osat) = if single_exp
                                        && !has_agg
                                        && !has_win
                                        && sel.having.is_none()
                                        && sel.distinct.is_none()
                                    {
                                        choose_ordered_access_path_with_base(
                                            &s,
                                            &t_scope,
                                            choice.path,
                                            oe,
                                            &shadow,
                                            has_lim,
                                        )
                                    } else {
                                        (choice.path, false, false)
                                    };
                                    exp_state = Some((
                                        t_scope,
                                        s.columns
                                            .iter()
                                            .map(|c| c.data_type.clone())
                                            .collect::<Vec<_>>(),
                                        est_rows,
                                        Some(s.clone()),
                                        is_pk_ordered_ap(&ap),
                                    ));
                                    if osat {
                                        has_sort = false;
                                    }
                                    if rev {
                                        extra_parts.push("Backward index scan".into());
                                    }
                                    pruned_blobs = record_explain_table_ap(
                                        &s,
                                        &ap,
                                        needed.as_ref(),
                                        sel.selection.as_ref(),
                                        &mut possible_keys,
                                        &mut access_type,
                                        &mut used_key,
                                        &mut extra_parts,
                                    );
                                    if pruned_blobs > 0 {
                                        extra_parts.push(format!("Pruned blobs={pruned_blobs}"));
                                    }
                                    plan_parts.push(ap.describe(&s.name, pruned_blobs));
                                } else if ctx
                                    .catalog
                                    .get_view_at(
                                        ctx.tenant.tenant_id,
                                        &first_db,
                                        &tname,
                                        tx,
                                        ctx.catalog_lsn(tx),
                                    )
                                    .await?
                                    .is_some()
                                {
                                    select_type = "VIEW".into();
                                    access_type = "VIEW".into();
                                    plan_parts.push(format!("ViewScan({tname})"));
                                } else {
                                    return Err(DbError::TableNotFound(tname));
                                }
                                for j in &first.joins {
                                    if let Ok((jdb, jt, jalias)) =
                                        extract_db_table_and_alias(ctx.database, &j.relation)
                                    {
                                        let (jkind, jon) = join_kind_and_on(&j.join_operator);
                                        let mut jl = format!("HashJoin({jt})");
                                        if let Some(rs_schema) = ctx
                                            .catalog
                                            .get_table_arc_at(
                                                ctx.tenant.tenant_id,
                                                &jdb,
                                                &jt,
                                                tx,
                                                ctx.catalog_lsn(tx),
                                            )
                                            .await?
                                        {
                                            let r_est =
                                                estimate_filtered_rows_cbo(ctx, &rs_schema, None)
                                                    .await;
                                            let (r_scope, r_types) = (
                                                table_scope(&rs_schema, jalias.as_deref()),
                                                rs_schema
                                                    .columns
                                                    .iter()
                                                    .map(|c| c.data_type.clone())
                                                    .collect::<Vec<_>>(),
                                            );
                                            if let Some((
                                                l_scope,
                                                mut l_types,
                                                l_est,
                                                l_schema_opt,
                                                l_pk_ord,
                                            )) = exp_state.take()
                                            {
                                                let cs = combine_scopes(
                                                    &l_scope,
                                                    &r_scope,
                                                    l_types.len(),
                                                );
                                                jl = describe_explain_join(
                                                    ctx,
                                                    l_schema_opt.as_deref(),
                                                    l_pk_ord,
                                                    l_est,
                                                    &l_types,
                                                    &l_scope,
                                                    &rs_schema,
                                                    r_est,
                                                    &r_types,
                                                    &r_scope,
                                                    &cs,
                                                    jkind,
                                                    jon,
                                                    &jt,
                                                );
                                                l_types.extend(r_types);
                                                exp_state = Some((
                                                    cs,
                                                    l_types,
                                                    l_est.min(r_est).max(1),
                                                    None,
                                                    false,
                                                ));
                                            }
                                        } else {
                                            exp_state = None;
                                        }
                                        plan_parts.push(jl.clone());
                                        extra_parts.push(jl);
                                    }
                                }
                                if let Some((sc, _, _, _, _)) = exp_state {
                                    full_scope_for_unnest = Some(sc);
                                }
                            }
                            if let (Some(we), Some(ref fscope)) =
                                (sel.selection.as_ref(), full_scope_for_unnest)
                                && expr_has_subquery(we)
                            {
                                let mut wconj = Vec::new();
                                collect_top_and_conjuncts(we, &mut wconj);
                                for c in wconj {
                                    if let Some(spec) = plan_where_unnest_for_conjunct(
                                        ctx,
                                        tx,
                                        c,
                                        fscope,
                                        &CteMap::new(),
                                    )
                                    .await
                                    {
                                        let d = spec.describe().to_string();
                                        plan_parts.push(d.clone());
                                        extra_parts.push(d);
                                    }
                                }
                            }
                        }
                        if used_stats {
                            extra_parts.push(format!("Using table stats (est_rows={est_rows})"));
                        }
                        if sel.selection.is_some() {
                            plan_parts.push("Filter".into());
                            extra_parts.push("Using where".into());
                        }
                        if has_agg {
                            plan_parts.push("HashAggregate".into());
                            extra_parts.push("Using temporary".into());
                        }
                        if has_win {
                            plan_parts.push("Window".into());
                            extra_parts.push("Using window".into());
                        }
                        if has_sort {
                            plan_parts.push("Sort".into());
                            extra_parts.push("Using filesort".into());
                        }
                        if has_lim {
                            plan_parts.push("Limit".into());
                        }
                    } else {
                        access_type = "CONST".into();
                        plan_parts.push("ConstantProjection".into());
                    }
                }
                SetExpr::SetOperation { op, .. } => {
                    select_type = format!("{op:?}").to_uppercase();
                    plan_parts.push(format!("SetOperation({op:?})"));
                }
                _ => plan_parts.push("Query".into()),
            }
        }
        other => plan_parts.push(format!("DirectExecution({other})")),
    }
    let plan_str = plan_parts.join(" -> ");
    if is_json {
        let j = serde_json::json!({ "query_block": { "select_type": select_type, "table": tbl_name, "access_type": access_type, "possible_keys": possible_keys, "key": used_key, "rows": est_rows, "cost": (est_cost * 100.0).round() / 100.0, "used_stats": used_stats, "plan": plan_str, "ctes": cte_names, "has_window": has_win, "has_aggregate": has_agg, "has_sort": has_sort, "has_limit": has_lim, "pruned_blobs": pruned_blobs, "extra": extra_parts.join("; ") } });
        return Ok(simple_rows_out(
            vec![("EXPLAIN", "JSON")],
            vec![vec![Datum::Jsonb(Jsonb::from_serde_value(&j))]],
            ctx.snapshot_lsn,
        ));
    }
    Ok(simple_rows_out(
        vec![
            ("Plan", "TEXT"),
            ("select_type", "VARCHAR"),
            ("table", "VARCHAR"),
            ("type", "VARCHAR"),
            ("possible_keys", "VARCHAR"),
            ("key", "VARCHAR"),
            ("Extra", "VARCHAR"),
        ],
        vec![vec![
            Datum::String(plan_str),
            Datum::String(select_type),
            Datum::String(tbl_name),
            Datum::String(access_type),
            if possible_keys.is_empty() {
                Datum::Null
            } else {
                Datum::String(possible_keys.join(","))
            },
            used_key.map(Datum::String).unwrap_or(Datum::Null),
            Datum::String(extra_parts.join("; ")),
        ]],
        ctx.snapshot_lsn,
    ))
}
fn set_expr_references_table(body: &SetExpr, name_lower: &str) -> bool {
    fn factor_refs(f: &TableFactor, name_lower: &str) -> bool {
        match f {
            TableFactor::Table { name, .. } => {
                name.0.len() == 1 && object_name_last(name).eq_ignore_ascii_case(name_lower)
            }
            TableFactor::Derived { subquery, .. } => {
                set_expr_references_table(&subquery.body, name_lower)
            }
            TableFactor::NestedJoin {
                table_with_joins, ..
            } => {
                factor_refs(&table_with_joins.relation, name_lower)
                    || table_with_joins
                        .joins
                        .iter()
                        .any(|j| factor_refs(&j.relation, name_lower))
            }
            _ => false,
        }
    }
    match body {
        SetExpr::Select(sel) => sel.from.iter().any(|twj| {
            factor_refs(&twj.relation, name_lower)
                || twj
                    .joins
                    .iter()
                    .any(|j| factor_refs(&j.relation, name_lower))
        }),
        SetExpr::Query(q) => set_expr_references_table(&q.body, name_lower),
        SetExpr::SetOperation { left, right, .. } => {
            set_expr_references_table(left, name_lower)
                || set_expr_references_table(right, name_lower)
        }
        _ => false,
    }
}
#[allow(clippy::too_many_arguments)]
fn finalize_rows(
    rows: &mut Vec<Row>,
    cols: &[ColumnMeta],
    col_collations: &[Collation],
    scope: &RowScope,
    distinct: bool,
    order_exprs: Option<&[OrderByExpr]>,
    offset_n: usize,
    limit_n: Option<usize>,
) -> DbResult<()> {
    if distinct {
        dedup_rows(rows, col_collations);
    }
    if let Some(oe) = order_exprs {
        sort_rows_topn(rows, oe, scope, cols, offset_n, limit_n)?;
    }
    if offset_n > 0 {
        if offset_n >= rows.len() {
            rows.clear();
        } else {
            rows.drain(0..offset_n);
        }
    }
    if let Some(lim) = limit_n {
        rows.truncate(lim);
    }
    Ok(())
}
fn execute_query_with_ctes<'a>(
    ctx: &'a ExecCtx<'a>,
    mut tx: Option<&'a mut Transaction>,
    mut query: Query,
    outer_ctes: &'a CteMap,
) -> Pin<Box<dyn Future<Output = DbResult<QueryOut>> + Send + 'a>> {
    Box::pin(async move {
        let mut ctes = outer_ctes.clone();
        if let Some(with) = query.with.take() {
            for cte in with.cte_tables {
                let (cte_name, col_aliases) = (
                    ident_name(&cte.alias.name).to_ascii_lowercase(),
                    cte.alias
                        .columns
                        .iter()
                        .map(|c| ident_name(&c.name))
                        .collect::<Vec<_>>(),
                );
                let is_self_rec = with.recursive
                    && matches!(&*cte.query.body, SetExpr::SetOperation { op: SetOperator::Union, right, .. } if set_expr_references_table(right, &cte_name));
                let (mut cols, col_collations, rows) = if is_self_rec
                    && let SetExpr::SetOperation {
                        op: SetOperator::Union,
                        set_quantifier,
                        left,
                        right,
                    } = *cte.query.body.clone()
                {
                    let (is_all, (cte_off, cte_lim)) = (
                        matches!(set_quantifier, SetQuantifier::All),
                        parse_limit_offset(&cte.query)?,
                    );
                    let max_need = cte_lim.map(|l| cte_off.saturating_add(l));
                    let base = execute_set_expr(ctx, tx.as_deref_mut(), *left, None, &ctes).await?;
                    let (mut base_cols, mut base_colls, mut base_coercs) =
                        (base.out.columns, base.collations, base.coercibilities);
                    if !col_aliases.is_empty() && col_aliases.len() != base_cols.len() {
                        return Err(DbError::SemanticError(format!(
                            "CTE '{cte_name}' alias count ({}) != column count ({})",
                            col_aliases.len(),
                            base_cols.len()
                        )));
                    }
                    for (c, alias) in base_cols.iter_mut().zip(&col_aliases) {
                        c.name = alias.clone();
                    }
                    let (mut all_rows, mut seen) = (base.out.rows, HashSet::new());
                    if !is_all {
                        all_rows.retain(|r| seen.insert(normalize_row_key(r, &base_colls)));
                    }
                    let (mut working, mut merged_coll) = (all_rows.clone(), false);
                    let mut iter_count = 0usize;
                    while iter_count < MAX_RECURSIVE_CTE_ITERS {
                        ctx.check_timeout()?;
                        if working.is_empty()
                            || (cte.query.order_by.is_none()
                                && max_need.is_some_and(|m| all_rows.len() >= m))
                        {
                            break;
                        }
                        let mut step_ctes = ctes.clone();
                        step_ctes.insert(
                            cte_name.clone(),
                            Arc::new((base_cols.clone(), base_colls.clone(), working)),
                        );
                        let step_out = execute_set_expr(
                            ctx,
                            tx.as_deref_mut(),
                            *right.clone(),
                            None,
                            &step_ctes,
                        )
                        .await?;
                        if step_out.out.columns.len() != base_cols.len() {
                            return Err(DbError::SemanticError(format!(
                                "recursive CTE '{cte_name}' column count mismatch: {} vs {}",
                                base_cols.len(),
                                step_out.out.columns.len()
                            )));
                        }
                        if !merged_coll {
                            merged_coll = true;
                            let (nc, nco): (Vec<_>, Vec<_>) = base_colls
                                .iter()
                                .enumerate()
                                .map(|(i, &lc)| {
                                    combine_collation_info(
                                        (
                                            lc,
                                            base_coercs
                                                .get(i)
                                                .copied()
                                                .unwrap_or(Coercibility::Column),
                                        ),
                                        (
                                            step_out
                                                .collations
                                                .get(i)
                                                .copied()
                                                .unwrap_or(Collation::Utf8mb4Bin),
                                            step_out
                                                .coercibilities
                                                .get(i)
                                                .copied()
                                                .unwrap_or(Coercibility::Column),
                                        ),
                                    )
                                })
                                .unzip();
                            base_coercs = nco;
                            // BUG-80: if recursive branch widened collations, re-run iteration 0 under the fixpoint collations.
                            if nc != base_colls {
                                base_colls = nc;
                                if !is_all {
                                    seen.clear();
                                    all_rows
                                        .retain(|r| seen.insert(normalize_row_key(r, &base_colls)));
                                }
                                working = all_rows.clone();
                                continue;
                            }
                        }
                        iter_count += 1;
                        let mut next_working = Vec::new();
                        for r in step_out.out.rows {
                            if is_all || seen.insert(normalize_row_key(&r, &base_colls)) {
                                ctx.charge_mem(approx_row_bytes(&r))?;
                                all_rows.push(r.clone());
                                next_working.push(r);
                            }
                        }
                        working = next_working;
                    }
                    if !working.is_empty()
                        && !(cte.query.order_by.is_none()
                            && max_need.is_some_and(|m| all_rows.len() >= m))
                    {
                        return Err(DbError::QueryLimitExceeded(format!(
                            "recursive CTE '{cte_name}' exceeded max depth ({MAX_RECURSIVE_CTE_ITERS})"
                        )));
                    }
                    let ob = cte.query.order_by.as_ref().and_then(|o| match &o.kind {
                        OrderByKind::Expressions(e) => Some(e.as_slice()),
                        _ => None,
                    });
                    let sc = RowScope::from_names_with_collations(
                        None,
                        &base_cols
                            .iter()
                            .zip(&base_colls)
                            .map(|(c, &col)| (c.name.clone(), col))
                            .collect::<Vec<_>>(),
                    );
                    finalize_rows(
                        &mut all_rows,
                        &base_cols,
                        &base_colls,
                        &sc,
                        false,
                        ob,
                        cte_off,
                        cte_lim,
                    )?;
                    (base_cols, base_colls, all_rows)
                } else {
                    let qout =
                        execute_query_with_ctes(ctx, tx.as_deref_mut(), *cte.query, &ctes).await?;
                    if !col_aliases.is_empty() && col_aliases.len() != qout.out.columns.len() {
                        return Err(DbError::SemanticError(format!(
                            "CTE '{cte_name}' alias count ({}) != column count ({})",
                            col_aliases.len(),
                            qout.out.columns.len()
                        )));
                    }
                    (qout.out.columns, qout.collations, qout.out.rows)
                };
                for (c, alias) in cols.iter_mut().zip(&col_aliases) {
                    c.name = alias.clone();
                }
                ctes.insert(cte_name, Arc::new((cols, col_collations, rows)));
            }
        }
        if !query.locks.is_empty() && tx.as_ref().is_some_and(|t| t.read_only) {
            return Err(DbError::ReadOnly);
        }
        let lock_mode = query.locks.first().map(|l| match l.lock_type {
            LockType::Update => LockMode::Exclusive,
            LockType::Share => LockMode::Shared,
        });
        let (offset_n, limit_n) = parse_limit_offset(&query)?;
        match *query.body {
            SetExpr::Select(mut sel) => {
                Box::pin(execute_select_query(
                    ctx,
                    tx,
                    &mut sel,
                    query.order_by.as_ref(),
                    lock_mode,
                    offset_n,
                    limit_n,
                    &ctes,
                ))
                .await
            }
            other => {
                let mut qout = execute_set_expr(ctx, tx, other, lock_mode, &ctes).await?;
                let ob = query.order_by.as_ref().and_then(|o| match &o.kind {
                    OrderByKind::Expressions(e) => Some(e.as_slice()),
                    _ => None,
                });
                let sc = RowScope::from_names_with_collations(
                    None,
                    &qout
                        .out
                        .columns
                        .iter()
                        .zip(&qout.collations)
                        .map(|(c, &col)| (c.name.clone(), col))
                        .collect::<Vec<_>>(),
                );
                finalize_rows(
                    &mut qout.out.rows,
                    &qout.out.columns,
                    &qout.collations,
                    &sc,
                    false,
                    ob,
                    offset_n,
                    limit_n,
                )?;
                Ok(qout)
            }
        }
    })
}
fn execute_set_expr<'a>(
    ctx: &'a ExecCtx<'a>,
    mut tx: Option<&'a mut Transaction>,
    body: SetExpr,
    lock_mode: Option<LockMode>,
    ctes: &'a CteMap,
) -> Pin<Box<dyn Future<Output = DbResult<QueryOut>> + Send + 'a>> {
    Box::pin(async move {
        match body {
            SetExpr::Select(mut sel) => {
                Box::pin(execute_select_query(
                    ctx, tx, &mut sel, None, lock_mode, 0, None, ctes,
                ))
                .await
            }
            SetExpr::Query(q) => execute_query_with_ctes(ctx, tx, *q, ctes).await,
            SetExpr::SetOperation {
                op,
                set_quantifier,
                left,
                right,
            } => {
                let mut l =
                    execute_set_expr(ctx, tx.as_deref_mut(), *left, lock_mode, ctes).await?;
                let r = execute_set_expr(ctx, tx, *right, lock_mode, ctes).await?;
                if l.out.columns.len() != r.out.columns.len() {
                    return Err(DbError::SemanticError(format!(
                        "set operation column count mismatch: {} vs {}",
                        l.out.columns.len(),
                        r.out.columns.len()
                    )));
                }
                let is_all = matches!(set_quantifier, SetQuantifier::All);
                let (eff_cols, eff_coercs): (Vec<_>, Vec<_>) = l
                    .collations
                    .iter()
                    .enumerate()
                    .map(|(i, &lc)| {
                        combine_collation_info(
                            (
                                lc,
                                l.coercibilities
                                    .get(i)
                                    .copied()
                                    .unwrap_or(Coercibility::Column),
                            ),
                            (
                                r.collations
                                    .get(i)
                                    .copied()
                                    .unwrap_or(Collation::Utf8mb4Bin),
                                r.coercibilities
                                    .get(i)
                                    .copied()
                                    .unwrap_or(Coercibility::Column),
                            ),
                        )
                    })
                    .unzip();
                match op {
                    SetOperator::Union => {
                        l.out.rows.extend(r.out.rows);
                        if !is_all {
                            ctx.check_timeout()?;
                            ctx.charge_mem((l.out.rows.len() as u64).saturating_mul(64))?;
                            dedup_rows(&mut l.out.rows, &eff_cols);
                        }
                    }
                    SetOperator::Intersect | SetOperator::Except => {
                        let keep_in = matches!(op, SetOperator::Intersect);
                        if is_all {
                            let mut rcounts: HashMap<Vec<EqKey>, usize> =
                                HashMap::with_capacity(r.out.rows.len());
                            for (i, row) in r.out.rows.into_iter().enumerate() {
                                if i & 255 == 0 {
                                    ctx.check_timeout()?;
                                }
                                let k = normalize_row_key(&row, &eff_cols);
                                if !rcounts.contains_key(&k) {
                                    ctx.charge_mem(64)?;
                                }
                                *rcounts.entry(k).or_insert(0) += 1;
                            }
                            l.out.rows.retain(|row| {
                                let k = normalize_row_key(row, &eff_cols);
                                if let Some(c) = rcounts.get_mut(&k)
                                    && *c > 0
                                {
                                    *c -= 1;
                                    keep_in
                                } else {
                                    !keep_in
                                }
                            });
                        } else {
                            let mut rset: HashSet<Vec<EqKey>> =
                                HashSet::with_capacity(r.out.rows.len());
                            for (i, row) in r.out.rows.into_iter().enumerate() {
                                if i & 255 == 0 {
                                    ctx.check_timeout()?;
                                }
                                if rset.insert(normalize_row_key(&row, &eff_cols)) {
                                    ctx.charge_mem(64)?;
                                }
                            }
                            l.out.rows.retain(|row| {
                                rset.contains(&normalize_row_key(row, &eff_cols)) == keep_in
                            });
                            dedup_rows(&mut l.out.rows, &eff_cols);
                        }
                    }
                    other => return Err(DbError::Unsupported(format!("set operation {other:?}"))),
                }
                l.collations = eff_cols;
                l.coercibilities = eff_coercs;
                Ok(l)
            }
            other => Err(DbError::Unsupported(format!("query body {other}"))),
        }
    })
}
fn collect_select_aliases(sel: &Select) -> HashSet<String> {
    let mut out = HashSet::new();
    let mut add = |f: &TableFactor| match f {
        TableFactor::Table { name, alias, .. } => {
            out.insert(
                alias
                    .as_ref()
                    .map_or_else(|| object_name_last(name), |a| ident_name(&a.name))
                    .to_ascii_lowercase(),
            );
        }
        TableFactor::Derived { alias: Some(a), .. } => {
            out.insert(ident_name(&a.name).to_ascii_lowercase());
        }
        _ => {}
    };
    for twj in &sel.from {
        add(&twj.relation);
        for j in &twj.joins {
            add(&j.relation);
        }
    }
    out
}
// BUG-74: advance post-wildcard output column index accurately across `*` and `t.*`.
fn collect_explicit_alias_map(items: &[SelectItem], scope: &RowScope) -> HashMap<String, usize> {
    let (mut map, mut idx) = (HashMap::new(), 0usize);
    for it in items {
        match it {
            SelectItem::Wildcard(_) => {
                idx += scope
                    .bindings
                    .iter()
                    .filter(|b| b.col_name != "_rowid" && !b.col_name.starts_with("__win_"))
                    .count();
            }
            SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(obj), _) => {
                let t = object_name_last(obj);
                idx += scope
                    .bindings
                    .iter()
                    .filter(|b| {
                        b.col_name != "_rowid"
                            && !b.col_name.starts_with("__win_")
                            && b.table_alias
                                .as_deref()
                                .is_some_and(|a| a.eq_ignore_ascii_case(&t))
                    })
                    .count();
            }
            SelectItem::ExprWithAlias { alias, .. } => {
                map.entry(ident_name(alias).to_ascii_lowercase())
                    .or_insert(idx);
                idx += 1;
            }
            SelectItem::ExprWithAliases { aliases, .. } => {
                if let Some(a) = aliases.first() {
                    map.entry(ident_name(a).to_ascii_lowercase()).or_insert(idx);
                }
                idx += 1;
            }
            SelectItem::UnnamedExpr(_) => idx += 1,
            _ => {}
        }
    }
    map
}
fn collect_shadowing_aliases(items: &[SelectItem], scope: &RowScope) -> HashSet<String> {
    let mut out = HashSet::new();
    for it in items {
        let (expr, alias_opt) = match it {
            SelectItem::ExprWithAlias { expr, alias } => (expr, Some(ident_name(alias))),
            SelectItem::ExprWithAliases { expr, aliases } => {
                (expr, aliases.first().map(ident_name))
            }
            _ => continue,
        };
        if let Some(alias) = alias_opt
            && !scope
                .resolve(None, &alias)
                .ok()
                .is_some_and(|ci| try_resolve_col(expr, scope) == Some(ci))
        {
            out.insert(alias.to_ascii_lowercase());
        }
    }
    out
}
enum FastAggKind {
    CountStar,
    MinMax { ci: usize, is_max: bool },
}
fn is_exact_single_pk_filter(schema: &TableSchema, eff_rel: &str, we: &Expr) -> bool {
    if schema.has_implicit_rowid || schema.primary_key.len() != 1 || schema.has_normalized_pk() {
        return false;
    }
    let pk_name = &schema.primary_key[0];
    let Some(pk_ci) = schema.column_index(pk_name) else {
        return false;
    };
    let pk_col = &schema.columns[pk_ci];
    if pk_col.data_type == DataType::Json {
        return false;
    }
    match we {
        Expr::Nested(i) => is_exact_single_pk_filter(schema, eff_rel, i),
        Expr::BinaryOp {
            left,
            op: BinaryOperator::Eq,
            right,
        } => {
            !explicit_collation_conflicts(left, pk_col.collation)
                && !explicit_collation_conflicts(right, pk_col.collation)
                && ((simple_col_for_rel(left, eff_rel)
                    .is_some_and(|c| c.eq_ignore_ascii_case(pk_name))
                    && eval_expr(right, &[], &RowScope::default()).is_ok())
                    || (simple_col_for_rel(right, eff_rel)
                        .is_some_and(|c| c.eq_ignore_ascii_case(pk_name))
                        && eval_expr(left, &[], &RowScope::default()).is_ok()))
        }
        Expr::In {
            expr: target,
            target: InTarget::List(list),
            negated: false,
            ..
        } => {
            !explicit_collation_conflicts(target, pk_col.collation)
                && simple_col_for_rel(target, eff_rel)
                    .is_some_and(|c| c.eq_ignore_ascii_case(pk_name))
                && list.iter().all(|it| {
                    !explicit_collation_conflicts(it, pk_col.collation)
                        && eval_expr(it, &[], &RowScope::default()).is_ok()
                })
        }
        // BUG-32: Require exact collation equality for CI sets.
        _ => parse_in_set_call(we).is_some_and(|(t, set, neg)| {
            !neg && !(set.coercibility == Coercibility::Explicit
                && set.collation != pk_col.collation)
                && (!set.collation.normalizes_keys() || pk_col.collation == set.collation)
                && !explicit_collation_conflicts(t, pk_col.collation)
                && simple_col_for_rel(t, eff_rel).is_some_and(|c| c.eq_ignore_ascii_case(pk_name))
        }),
    }
}
fn decode_nth_memcomparable(mut rem: &[u8], skip: usize) -> DbResult<Datum> {
    for _ in 0..skip {
        rem = decode_datum_memcomparable(rem)?.1;
    }
    Ok(decode_datum_memcomparable(rem)?.0)
}
/// Unified O(1) index MIN/MAX lookup (both unfiltered `eq_map.is_empty()` and filtered `WHERE eq_prefix` — Bench #05!).
async fn fast_index_minmax(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    schema: &TableSchema,
    ci: usize,
    is_max: bool,
    eq_map: &HashMap<usize, Datum>,
    scan_ts: Lsn,
) -> DbResult<Option<Datum>> {
    let (tid, k, pk_cols) = (ctx.tenant.tenant_id, eq_map.len(), schema.pk_col_indices());
    if !schema.has_implicit_rowid
        && pk_cols.len() > k
        && pk_cols[k] == ci
        && pk_cols[..k].iter().all(|c| eq_map.contains_key(c))
    {
        let pfx = encode_table_row_prefix(tid, schema.table_id);
        let ep: Vec<Datum> = pk_cols[..k].iter().map(|c| eq_map[c].clone()).collect();
        let (s, e) =
            build_prefixed_range_bounds(&pfx, &ep, &RangeBound::Unbounded, &RangeBound::Unbounded);
        let kvs = scan_range_at_ordered(ctx, tx, &s, &e, scan_ts, Some(1), is_max).await?;
        return Ok(Some(match kvs.first() {
            Some((key, _)) => decode_nth_memcomparable(&key[pfx.len()..], k)?,
            None => Datum::Null,
        }));
    }
    for idx in schema.indexes.iter().filter(|i| {
        i.state == IndexState::Ready
            && matches!(i.kind, IndexKind::BTree)
            && unique_btree_null_complete(schema, i, k + 1)
    }) {
        let ic: Vec<usize> = idx
            .columns
            .iter()
            .filter_map(|c| schema.column_index(c))
            .collect();
        if ic.len() == idx.columns.len()
            && ic.len() > k
            && ic[k] == ci
            && ic[..k].iter().collect::<HashSet<_>>().len() == k
            && ic[..k].iter().all(|c| eq_map.contains_key(c))
        {
            let ipfx = encode_index_prefix(tid, schema.table_id, idx.index_id);
            let ep: Vec<Datum> = ic[..k].iter().map(|c| eq_map[c].clone()).collect();
            let (s, e) = build_prefixed_range_bounds(
                &ipfx,
                &ep,
                &RangeBound::Excluded(Datum::Null),
                &RangeBound::Unbounded,
            );
            let kvs = scan_range_at_ordered(ctx, tx, &s, &e, scan_ts, Some(1), is_max).await?;
            return Ok(Some(match kvs.first() {
                Some((key, _)) => decode_nth_memcomparable(&key[ipfx.len()..], k)?,
                None => Datum::Null,
            }));
        }
    }
    Ok(None)
}
/// Fast path for single-table COUNT(*) and MIN/MAX (unfiltered AND filtered by leading index equality prefix — Bench #05!).
async fn try_fast_single_table_agg(
    ctx: &ExecCtx<'_>,
    mut tx: Option<&mut Transaction>,
    sel: &Select,
    limit_n: Option<usize>,
    ctes: &CteMap,
) -> DbResult<Option<QueryOut>> {
    let Some((schema, alias_name, _)) =
        resolve_base_table(ctx, tx.as_deref(), &sel.from[0].relation, ctes, true).await?
    else {
        return Ok(None);
    };
    let (eff_rel, scope) = (
        alias_name.as_deref().unwrap_or(&schema.name),
        table_scope(&schema, alias_name.as_deref()),
    );
    let (mut cols, mut ocols, mut ops) = (
        Vec::with_capacity(sel.projection.len()),
        Vec::with_capacity(sel.projection.len()),
        Vec::with_capacity(sel.projection.len()),
    );
    for item in &sel.projection {
        let (Some(e), Some(out_name)) = (select_item_expr(item), select_item_name(item)) else {
            return Ok(None);
        };
        let Expr::Function(f) = e else {
            return Ok(None);
        };
        let FunctionArguments::List(ref l) = f.args else {
            return Ok(None);
        };
        if f.over.is_some() || f.filter.is_some() || l.args.len() != 1 {
            return Ok(None);
        }
        let (fname, distinct) = (
            object_name_last(&f.name).to_ascii_uppercase(),
            matches!(l.duplicate_treatment, Some(DuplicateTreatment::Distinct)),
        );
        if fname == "COUNT"
            && !distinct
            && matches!(
                l.args[0],
                FunctionArg::Unnamed(
                    FunctionArgExpr::Wildcard | FunctionArgExpr::QualifiedWildcard(_)
                )
            )
        {
            ops.push(FastAggKind::CountStar);
            cols.push(ColumnMeta {
                name: out_name,
                data_type: "ANY".into(),
            });
            ocols.push(Collation::Utf8mb4Bin);
        } else if (fname == "MIN" || fname == "MAX")
            && let FunctionArg::Unnamed(FunctionArgExpr::Expr(ref ae)) = l.args[0]
            && let Some(ci) = try_resolve_col(ae, &scope)
            && is_covering_lossless_col(&schema.columns[ci])
        {
            ops.push(FastAggKind::MinMax {
                ci,
                is_max: fname == "MAX",
            });
            cols.push(ColumnMeta {
                name: out_name,
                data_type: "ANY".into(),
            });
            ocols.push(schema.columns[ci].collation);
        } else {
            return Ok(None);
        }
    }
    if ops.is_empty() {
        return Ok(None);
    }
    let (tid, max_scan, scan_ts) = (
        ctx.tenant.tenant_id,
        ctx.tenant.quota.max_scan_rows as usize,
        resolve_scan_ts(ctx, tx.as_deref(), false),
    );
    let mut row = Vec::with_capacity(ops.len());
    if let Some(we) = &sel.selection {
        if ops.iter().all(|o| matches!(o, FastAggKind::MinMax { .. })) {
            check_scan_limit(1, max_scan)?;
            let (mut conjs, mut eq_map, mut contra) =
                (Vec::new(), HashMap::<usize, Datum>::new(), false);
            collect_top_and_conjuncts(we, &mut conjs);
            for c in conjs {
                let mut cur = c;
                while let Expr::Nested(i) = cur {
                    cur = i;
                }
                let Expr::BinaryOp {
                    left,
                    op: BinaryOperator::Eq,
                    right,
                } = cur
                else {
                    return Ok(None);
                };
                let (cname, ve) = if let Some(cn) = simple_col_for_rel(left, eff_rel) {
                    (cn, right.as_ref())
                } else if let Some(cn) = simple_col_for_rel(right, eff_rel) {
                    (cn, left.as_ref())
                } else {
                    return Ok(None);
                };
                if !is_deterministic_expr(ve) || expr_has_subquery(ve) {
                    return Ok(None);
                }
                let Some(col_i) = schema.column_index(&cname) else {
                    return Ok(None);
                };
                let col = &schema.columns[col_i];
                if col.data_type == DataType::Json
                    || explicit_collation_conflicts(left, col.collation)
                    || explicit_collation_conflicts(right, col.collation)
                {
                    return Ok(None);
                }
                let Ok(rv) = eval_expr(ve, &[], &RowScope::default()) else {
                    return Ok(None);
                };
                if matches!(rv, Datum::Jsonb(_))
                    || (col.collation.normalizes_keys() && matches!(rv, Datum::Bytes(_)))
                {
                    return Ok(None);
                }
                // BUG-100: only treat literal NULL as a contradiction; when exact_eq_cast fails for
                // a non-NULL RHS (e.g. out-of-range/collation edge), fall back safely to full scan.
                if rv.is_null() {
                    contra = true;
                    continue;
                }
                let Some(cv) = exact_eq_cast_for_collation(&rv, &col.data_type, col.collation)
                else {
                    return Ok(None);
                };
                let nv = normalize_datum_for_collation(&cv, col.collation);
                if let Some(prev) = eq_map.insert(col_i, nv.clone())
                    && prev != nv
                {
                    contra = true;
                }
            }
            if contra {
                row.resize(ops.len(), Datum::Null);
            } else {
                for op in &ops {
                    let FastAggKind::MinMax { ci, is_max } = *op else {
                        unreachable!()
                    };
                    let Some(v) = fast_index_minmax(
                        ctx,
                        tx.as_deref(),
                        &schema,
                        ci,
                        is_max,
                        &eq_map,
                        scan_ts,
                    )
                    .await?
                    else {
                        return Ok(None);
                    };
                    row.push(v);
                }
            }
        } else {
            if !ops.iter().all(|o| matches!(o, FastAggKind::CountStar))
                || !is_exact_single_pk_filter(&schema, eff_rel, we)
            {
                return Ok(None);
            }
            let cnt: i64 = match choose_access_path_for(&schema, Some(eff_rel), Some(we)) {
                AccessPath::PkPointGet { pk_vals } => {
                    check_scan_limit(1, max_scan)?;
                    i64::from(
                        read_row_key(
                            ctx,
                            tx.as_deref_mut(),
                            row_key(ctx, schema.table_id, &encode_pk_suffix(&pk_vals)),
                            None,
                        )
                        .await?
                        .is_some(),
                    )
                }
                AccessPath::PkMultiPointGet { pk_vals_list } => {
                    check_scan_limit(pk_vals_list.len(), max_scan)?;
                    if tx.as_ref().is_none_or(|t| t.write_buffer.is_empty()) {
                        let mut keys: Vec<Bytes> = pk_vals_list
                            .iter()
                            .map(|pk| encode_row_key(tid, schema.table_id, pk))
                            .collect();
                        keys.sort_unstable();
                        keys.dedup();
                        ctx.scoped.count_existing(&keys, scan_ts).await? as i64
                    } else {
                        let mut c = 0i64;
                        for pk_vals in &pk_vals_list {
                            if read_row_key(
                                ctx,
                                tx.as_deref_mut(),
                                row_key(ctx, schema.table_id, &encode_pk_suffix(pk_vals)),
                                None,
                            )
                            .await?
                            .is_some()
                            {
                                c += 1;
                            }
                        }
                        c
                    }
                }
                _ => return Ok(None),
            };
            row.resize(ops.len(), Datum::Int64(cnt));
        }
    } else {
        let (pfx, empty_eq, mut cached_cnt) = (
            encode_table_row_prefix(tid, schema.table_id),
            HashMap::new(),
            None::<i64>,
        );
        let end = prefix_end(&pfx).unwrap();
        for op in &ops {
            match *op {
                FastAggKind::CountStar => {
                    let c = match cached_cnt {
                        Some(v) => v,
                        None => {
                            let mut fast_cnt = None;
                            if tx.as_deref().is_none_or(|t| t.write_buffer.is_empty()) {
                                let mut n = 0usize;
                                if let Some(res) = ctx.scoped.try_visit_memtable_puts(
                                    &pfx,
                                    &end,
                                    scan_ts,
                                    &mut |_, _| {
                                        n += 1;
                                        if n & 255 == 0 {
                                            ctx.check_timeout()?;
                                        }
                                        check_scan_limit(n, max_scan)?;
                                        Ok(true)
                                    },
                                ) {
                                    res?;
                                    fast_cnt = Some(n as i64);
                                }
                            }
                            let v = match fast_cnt {
                                Some(n) => n,
                                None => {
                                    let kvs = scan_range_at_ordered(
                                        ctx,
                                        tx.as_deref(),
                                        &pfx,
                                        &end,
                                        scan_ts,
                                        Some(max_scan.saturating_add(1)),
                                        false,
                                    )
                                    .await?;
                                    check_scan_limit(kvs.len(), max_scan)?;
                                    kvs.len() as i64
                                }
                            };
                            cached_cnt = Some(v);
                            v
                        }
                    };
                    row.push(Datum::Int64(c));
                }
                FastAggKind::MinMax { ci, is_max } => {
                    check_scan_limit(1, max_scan)?;
                    let Some(v) = fast_index_minmax(
                        ctx,
                        tx.as_deref(),
                        &schema,
                        ci,
                        is_max,
                        &empty_eq,
                        scan_ts,
                    )
                    .await?
                    else {
                        return Ok(None);
                    };
                    row.push(v);
                }
            }
        }
    }
    let ocoercs = ops
        .iter()
        .map(|op| match op {
            FastAggKind::CountStar => Coercibility::Default,
            FastAggKind::MinMax { .. } => Coercibility::Column,
        })
        .collect();
    Ok(Some(QueryOut {
        out: ExecutionOutput {
            columns: cols,
            rows: if limit_n == Some(0) {
                Vec::new()
            } else {
                vec![row]
            },
            rows_affected: 0,
            last_insert_id: None,
            lsn: ctx.snapshot_lsn,
            new_database: None,
            executed_ddl: false,
            results: Vec::new(),
        },
        collations: ocols,
        coercibilities: ocoercs,
    }))
}
fn is_plain_signed_int_col(col: &ColumnDef) -> bool {
    matches!(
        col.data_type,
        DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt
    ) && col.default_expr_sql.is_none()
        && col.generated.is_none()
}
fn eval_const_i64(expr: &Expr) -> Option<i64> {
    // BUG-117: Reject non-deterministic expressions (`RAND()`, etc.) so they evaluate per-row.
    if !is_deterministic_expr(expr) {
        return None;
    }
    match eval_expr(expr, &[], &RowScope::default()).ok()? {
        Datum::Int64(v) => Some(v),
        _ => None,
    }
}
/// Parses a WHERE clause that is 100% equivalent to a closed integer PK range `[lo, hi]`
/// on a single-column signed integer primary key. Returns `None` if any conjunct cannot be
/// proven completely consumed by the PK range (safe fallback to full executor).
fn extract_exact_int_pk_range(
    where_expr: Option<&Expr>,
    pk_ci: usize,
    scope: &RowScope,
) -> Option<(Option<i64>, Option<i64>)> {
    let Some(we) = where_expr else {
        return Some((None, None));
    };
    let (mut lo, mut hi) = (None::<i64>, None::<i64>);
    let tighten_lo = |cur: &mut Option<i64>, v: i64| {
        *cur = Some(cur.map_or(v, |c| c.max(v)));
    };
    let tighten_hi = |cur: &mut Option<i64>, v: i64| {
        *cur = Some(cur.map_or(v, |c| c.min(v)));
    };
    let mut conj = Vec::new();
    collect_top_and_conjuncts(we, &mut conj);
    for c in conj {
        let c = match c {
            Expr::Nested(inner) => inner.as_ref(),
            other => other,
        };
        match c {
            Expr::Between {
                expr,
                negated: false,
                low,
                high,
            } if try_resolve_col(expr, scope) == Some(pk_ci) => {
                let (l, h) = (eval_const_i64(low)?, eval_const_i64(high)?);
                tighten_lo(&mut lo, l);
                tighten_hi(&mut hi, h);
            }
            Expr::BinaryOp { left, op, right } => {
                let (v, eff_op) = if try_resolve_col(left, scope) == Some(pk_ci) {
                    (eval_const_i64(right)?, op.clone())
                } else if try_resolve_col(right, scope) == Some(pk_ci) {
                    let flipped = match op {
                        BinaryOperator::Eq => BinaryOperator::Eq,
                        BinaryOperator::Lt => BinaryOperator::Gt,
                        BinaryOperator::LtEq => BinaryOperator::GtEq,
                        BinaryOperator::Gt => BinaryOperator::Lt,
                        BinaryOperator::GtEq => BinaryOperator::LtEq,
                        _ => return None,
                    };
                    (eval_const_i64(left)?, flipped)
                } else {
                    return None;
                };
                match eff_op {
                    BinaryOperator::Eq => {
                        tighten_lo(&mut lo, v);
                        tighten_hi(&mut hi, v);
                    }
                    BinaryOperator::GtEq => tighten_lo(&mut lo, v),
                    BinaryOperator::Gt => {
                        if let Some(n) = v.checked_add(1) {
                            tighten_lo(&mut lo, n);
                        } else {
                            // `pk > i64::MAX` is impossible -> empty range
                            return Some((Some(1), Some(0)));
                        }
                    }
                    BinaryOperator::LtEq => tighten_hi(&mut hi, v),
                    BinaryOperator::Lt => {
                        if let Some(n) = v.checked_sub(1) {
                            tighten_hi(&mut hi, n);
                        } else {
                            return Some((Some(1), Some(0)));
                        }
                    }
                    _ => return None,
                }
            }
            _ => return None,
        }
    }
    Some((lo, hi))
}
#[derive(Clone, Copy)]
enum PrimGroupProj {
    GroupKey,
    CountStar,
    CountCol(usize),
    SumCol(usize),
    AvgCol(usize),
    MinCol(usize),
    MaxCol(usize),
}
#[derive(Clone, Copy)]
struct PrimIntAgg {
    cnt: u64,
    sum: i128,
    min: i64,
    max: i64,
}
impl Default for PrimIntAgg {
    fn default() -> Self {
        Self {
            cnt: 0,
            sum: 0,
            min: i64::MAX,
            max: i64::MIN,
        }
    }
}
#[derive(Clone)]
struct PrimGroupState {
    row_cnt: u64,
    aggs: [PrimIntAgg; 7],
}
impl PrimGroupState {
    fn new() -> Self {
        Self {
            row_cnt: 0,
            aggs: [PrimIntAgg::default(); 7],
        }
    }
    #[inline]
    fn feed(&mut self, vals: &[Option<i64>], n_aggs: usize) {
        self.row_cnt += 1;
        for s in 0..n_aggs {
            if let Some(v) = vals[s + 1] {
                let a = &mut self.aggs[s];
                a.cnt += 1;
                a.sum += i128::from(v);
                if v < a.min {
                    a.min = v;
                }
                if v > a.max {
                    a.max = v;
                }
            }
        }
    }
}
fn i128_to_sum_datum(sum: i128) -> Datum {
    match Decimal::try_from_i128_with_scale(sum, 0) {
        Ok(d) => Datum::Decimal(d),
        Err(_) => Datum::exact_decimal(bigdecimal::BigDecimal::from(sum)),
    }
}
/// Item 4: zero-allocation storage-pushdown primitive GROUP BY aggregation for single-table
/// signed-integer group keys and COUNT/SUM/AVG/MIN/MAX aggregates over unfiltered or exact PK-range scans.
#[allow(clippy::too_many_arguments)]
async fn try_fast_single_table_group_agg(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    sel: &Select,
    group_expr: &Expr,
    limit_n: Option<usize>,
    offset_n: usize,
    ctes: &CteMap,
) -> DbResult<Option<QueryOut>> {
    let Some((schema, alias_name, _)) =
        resolve_base_table(ctx, tx, &sel.from[0].relation, ctes, true).await?
    else {
        return Ok(None);
    };
    if schema
        .columns
        .iter()
        .any(|c| c.generated.as_ref().is_some_and(|g| !g.stored))
    {
        return Ok(None);
    }
    let scope = table_scope(&schema, alias_name.as_deref());
    let Some(grp_ci) = try_resolve_col(group_expr, &scope) else {
        return Ok(None);
    };
    if !is_plain_signed_int_col(&schema.columns[grp_ci]) {
        return Ok(None);
    }
    // Check WHERE: either unfiltered or exact single-column signed-int PK range.
    // BUG-113: Use `resolve_scan_ts(ctx, tx, false)` so `READ COMMITTED` uses statement snapshot.
    let (tid, max_scan, scan_ts) = (
        ctx.tenant.tenant_id,
        ctx.tenant.quota.max_scan_rows as usize,
        resolve_scan_ts(ctx, tx, false),
    );
    let table_pfx = encode_table_row_prefix(tid, schema.table_id);
    let (mut start_k, end_k, exact_int_bounds, empty_range) = if sel.selection.is_some() {
        if schema.primary_key.len() != 1 {
            return Ok(None);
        }
        let pk_ci = schema.pk_col_indices()[0];
        if !is_plain_signed_int_col(&schema.columns[pk_ci]) {
            return Ok(None);
        }
        let Some((lo, hi)) = extract_exact_int_pk_range(sel.selection.as_ref(), pk_ci, &scope)
        else {
            return Ok(None);
        };
        if let (Some(l), Some(h)) = (lo, hi)
            && l > h
        {
            // BUG-116: Defer returning 0 rows until after projection validation below so invalid
            // columns or unsupported projection expressions still surface errors cleanly.
            (Bytes::new(), Bytes::new(), None, true)
        } else {
            let s = match lo {
                Some(l) => encode_row_key(tid, schema.table_id, &[Datum::Int64(l)]),
                None => table_pfx.clone(),
            };
            let e = match hi {
                Some(h) => prefix_end(&encode_row_key(tid, schema.table_id, &[Datum::Int64(h)]))
                    .unwrap_or_else(|| prefix_end(&table_pfx).unwrap()),
                None => prefix_end(&table_pfx).unwrap(),
            };
            (s, e, lo.zip(hi), false)
        }
    } else {
        let e = prefix_end(&table_pfx).unwrap();
        (table_pfx, e, None, false)
    };
    // Parse projections into primitive operations.
    let mut targets = Vec::<usize>::with_capacity(8);
    targets.push(grp_ci); // slot 0 = group key
    let mut add_agg_col = |ci: usize| -> Option<usize> {
        if let Some(pos) = targets[1..].iter().position(|&c| c == ci) {
            return Some(pos);
        }
        if targets.len() >= 8 {
            return None;
        }
        let slot = targets.len() - 1;
        targets.push(ci);
        Some(slot)
    };
    let (mut projs, mut cols) = (
        Vec::with_capacity(sel.projection.len()),
        Vec::with_capacity(sel.projection.len()),
    );
    for item in &sel.projection {
        let (Some(e), Some(out_name)) = (select_item_expr(item), select_item_name(item)) else {
            return Ok(None);
        };
        if try_resolve_col(e, &scope) == Some(grp_ci) {
            projs.push(PrimGroupProj::GroupKey);
            cols.push(ColumnMeta {
                name: out_name,
                data_type: "ANY".into(),
            });
            continue;
        }
        let Expr::Function(f) = e else {
            return Ok(None);
        };
        let FunctionArguments::List(ref l) = f.args else {
            return Ok(None);
        };
        if f.over.is_some()
            || f.filter.is_some()
            || l.args.len() != 1
            || matches!(l.duplicate_treatment, Some(DuplicateTreatment::Distinct))
        {
            return Ok(None);
        }
        let fname = object_name_last(&f.name).to_ascii_uppercase();
        if fname == "COUNT"
            && matches!(
                l.args[0],
                FunctionArg::Unnamed(
                    FunctionArgExpr::Wildcard | FunctionArgExpr::QualifiedWildcard(_)
                )
            )
        {
            projs.push(PrimGroupProj::CountStar);
            cols.push(ColumnMeta {
                name: out_name,
                data_type: "ANY".into(),
            });
            continue;
        }
        let FunctionArg::Unnamed(FunctionArgExpr::Expr(ref ae)) = l.args[0] else {
            return Ok(None);
        };
        let Some(ci) = try_resolve_col(ae, &scope) else {
            return Ok(None);
        };
        if !is_plain_signed_int_col(&schema.columns[ci]) {
            return Ok(None);
        }
        let Some(slot) = add_agg_col(ci) else {
            return Ok(None);
        };
        let op = match fname.as_str() {
            "COUNT" => PrimGroupProj::CountCol(slot),
            "SUM" => PrimGroupProj::SumCol(slot),
            "AVG" => PrimGroupProj::AvgCol(slot),
            "MIN" => PrimGroupProj::MinCol(slot),
            "MAX" => PrimGroupProj::MaxCol(slot),
            _ => return Ok(None),
        };
        projs.push(op);
        cols.push(ColumnMeta {
            name: out_name,
            data_type: "ANY".into(),
        });
    }
    if projs.is_empty() {
        return Ok(None);
    }
    if empty_range {
        let n = cols.len();
        return Ok(Some(QueryOut {
            out: ExecutionOutput {
                columns: cols,
                rows: Vec::new(),
                rows_affected: 0,
                last_insert_id: None,
                lsn: ctx.snapshot_lsn,
                new_database: None,
                executed_ddl: false,
                results: Vec::new(),
            },
            collations: vec![Collation::Utf8mb4Bin; n],
            coercibilities: vec![Coercibility::Default; n],
        }));
    }
    let max_target = targets.iter().copied().max().unwrap_or(0);
    let n_aggs = targets.len() - 1;
    struct AbortOnDrop<T>(Option<tokio::task::JoinHandle<T>>);
    impl<T> Drop for AbortOnDrop<T> {
        fn drop(&mut self) {
            if let Some(h) = self.0.take() {
                h.abort();
            }
        }
    }
    struct PrimAggRun {
        small: Vec<Option<PrimGroupState>>,
        small_keys: Vec<usize>,
        overflow: HashMap<Option<i64>, PrimGroupState>,
        scanned: usize,
        unflushed_scanned: usize,
        fallback: bool,
        vals_buf: [Option<i64>; 8],
    }
    impl PrimAggRun {
        #[allow(clippy::too_many_arguments)]
        fn feed(
            &mut self,
            deadline: std::time::Instant,
            max_scan: usize,
            targets: &[usize],
            max_target: usize,
            n_aggs: usize,
            raw: &[u8],
            mem: &crate::qos::QosMemTracker,
            shared: Option<(
                &std::sync::atomic::AtomicUsize,
                &std::sync::atomic::AtomicBool,
                usize,
            )>,
        ) -> DbResult<bool> {
            const SMALL_CAP: usize = 4096;
            self.scanned += 1;
            self.unflushed_scanned += 1;
            if self.scanned & 255 == 0 && std::time::Instant::now() >= deadline {
                return Err(DbError::QueryLimitExceeded(
                    "query execution timeout exceeded".into(),
                ));
            }
            check_scan_limit(self.scanned, max_scan)?;
            if let Some((shared_scanned, shared_fallback, batch)) = shared
                && self.unflushed_scanned >= batch
            {
                if shared_fallback.load(std::sync::atomic::Ordering::Acquire) {
                    self.fallback = true;
                    return Ok(false);
                }
                let prev = shared_scanned
                    .fetch_add(self.unflushed_scanned, std::sync::atomic::Ordering::Relaxed);
                let total = prev.saturating_add(self.unflushed_scanned);
                self.unflushed_scanned = 0;
                check_scan_limit(total, max_scan)?;
            }
            if !extract_int_cols_from_row(raw, targets, max_target, &mut self.vals_buf)? {
                self.fallback = true;
                if let Some((_, shared_fallback, _)) = shared {
                    shared_fallback.store(true, std::sync::atomic::Ordering::Release);
                }
                return Ok(false);
            }
            let gk = self.vals_buf[0];
            if let Some(k) = gk
                && (0..SMALL_CAP as i64).contains(&k)
            {
                let idx = k as usize;
                if idx >= self.small.len() {
                    let old_len = self.small.len();
                    let new_len = idx + 1;
                    let delta_bytes = ((new_len - old_len)
                        * std::mem::size_of::<Option<PrimGroupState>>())
                        as u64;
                    mem.try_alloc(delta_bytes)?;
                    self.small.resize(new_len, None);
                }
                let entry = self.small[idx].get_or_insert_with(|| {
                    self.small_keys.push(idx);
                    PrimGroupState::new()
                });
                entry.feed(&self.vals_buf, n_aggs);
            } else {
                use std::collections::hash_map::Entry;
                match self.overflow.entry(gk) {
                    Entry::Occupied(mut o) => o.get_mut().feed(&self.vals_buf, n_aggs),
                    Entry::Vacant(v) => {
                        let entry_bytes =
                            (std::mem::size_of::<(Option<i64>, PrimGroupState)>() + 32) as u64;
                        mem.try_alloc(entry_bytes)?;
                        v.insert(PrimGroupState::new()).feed(&self.vals_buf, n_aggs);
                    }
                }
            }
            Ok(true)
        }
        fn merge_state(dst: &mut PrimGroupState, src: &PrimGroupState, n_aggs: usize) {
            dst.row_cnt += src.row_cnt;
            for s in 0..n_aggs {
                let a = &src.aggs[s];
                if a.cnt > 0 {
                    let d = &mut dst.aggs[s];
                    d.cnt += a.cnt;
                    d.sum += a.sum;
                    if a.min < d.min {
                        d.min = a.min;
                    }
                    if a.max > d.max {
                        d.max = a.max;
                    }
                }
            }
        }
        fn merge(&mut self, other: Self, n_aggs: usize) {
            self.scanned += other.scanned;
            self.fallback |= other.fallback;
            for idx in other.small_keys {
                if let Some(ref st) = other.small[idx] {
                    if idx >= self.small.len() {
                        self.small.resize(idx + 1, None);
                    }
                    let entry = self.small[idx].get_or_insert_with(|| {
                        self.small_keys.push(idx);
                        PrimGroupState::new()
                    });
                    Self::merge_state(entry, st, n_aggs);
                }
            }
            for (gk, st) in other.overflow {
                let entry = self.overflow.entry(gk).or_insert_with(PrimGroupState::new);
                Self::merge_state(entry, &st, n_aggs);
            }
        }
    }
    let mk_run = || PrimAggRun {
        small: Vec::new(),
        small_keys: Vec::new(),
        overflow: HashMap::new(),
        scanned: 0,
        unflushed_scanned: 0,
        fallback: false,
        vals_buf: [None; 8],
    };
    let mut run = mk_run();
    let deadline = ctx.qos.deadline;
    let mem_tracker = ctx.qos.mem_tracker();

    if tx.is_none_or(|t| t.write_buffer.is_empty()) {
        if let Some((lo, hi)) = exact_int_bounds
            && hi.abs_diff(lo) >= 4000
        {
            // Item 4 + BUG-118 + BUG-120: 2-shard parallel single-pass streaming scan over
            // MemTable + SSTs with cancellation abort guard, shared scan limit, shared memory
            // quota, and coordinated fallback signaling.
            let mid = lo + (hi.abs_diff(lo) / 2) as i64;
            let mid_next = encode_row_key(tid, schema.table_id, &[Datum::Int64(mid + 1)]);
            let scoped2 = ctx.scoped.clone();
            let mid_next2 = mid_next.clone();
            let end_k2 = end_k.clone();
            let targets2 = targets.clone();
            let mem2 = mem_tracker.clone();
            let shared_scanned = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let shared_fallback = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let batch = (max_scan / 8).clamp(1, 64);
            let ss2 = shared_scanned.clone();
            let sf2 = shared_fallback.clone();
            let mut shard2 = AbortOnDrop(Some(tokio::spawn(async move {
                let mut run2 = PrimAggRun {
                    small: Vec::new(),
                    small_keys: Vec::new(),
                    overflow: HashMap::new(),
                    scanned: 0,
                    unflushed_scanned: 0,
                    fallback: false,
                    vals_buf: [None; 8],
                };
                scoped2
                    .visit_puts(&mid_next2, &end_k2, scan_ts, &mut |_, v| {
                        run2.feed(
                            deadline,
                            max_scan,
                            &targets2,
                            max_target,
                            n_aggs,
                            v,
                            &mem2,
                            Some((&ss2, &sf2, batch)),
                        )
                    })
                    .await?;
                Ok::<PrimAggRun, DbError>(run2)
            })));
            let r1 = ctx
                .scoped
                .visit_puts(&start_k, &mid_next, scan_ts, &mut |_, v| {
                    run.feed(
                        deadline,
                        max_scan,
                        &targets,
                        max_target,
                        n_aggs,
                        v,
                        &mem_tracker,
                        Some((&shared_scanned, &shared_fallback, batch)),
                    )
                })
                .await;
            if run.fallback || shared_fallback.load(std::sync::atomic::Ordering::Acquire) {
                drop(shard2);
                return Ok(None);
            }
            if let Err(e) = r1 {
                drop(shard2);
                return Err(e);
            }
            let r2 = shard2
                .0
                .take()
                .unwrap()
                .await
                .map_err(|e| DbError::Internal(format!("agg shard join error: {e}")))?;
            if shared_fallback.load(std::sync::atomic::Ordering::Acquire) {
                return Ok(None);
            }
            run.merge(r2?, n_aggs);
            if run.fallback {
                return Ok(None);
            }
            check_scan_limit(run.scanned, max_scan)?;
        } else {
            ctx.scoped
                .visit_puts(&start_k, &end_k, scan_ts, &mut |_, v| {
                    run.feed(
                        deadline,
                        max_scan,
                        &targets,
                        max_target,
                        n_aggs,
                        v,
                        &mem_tracker,
                        None,
                    )
                })
                .await?;
        }
        if run.fallback {
            return Ok(None);
        }
    } else {
        const PAGE: usize = 2048;
        loop {
            let cap = PAGE.min(max_scan.saturating_sub(run.scanned).saturating_add(1));
            let kvs =
                scan_range_at_ordered(ctx, tx, &start_k, &end_k, scan_ts, Some(cap), false).await?;
            for (_, v) in &kvs {
                if !run.feed(
                    deadline,
                    max_scan,
                    &targets,
                    max_target,
                    n_aggs,
                    v,
                    &mem_tracker,
                    None,
                )? {
                    return Ok(None);
                }
            }
            if kvs.len() < cap {
                break;
            }
            let mut next_s = kvs.last().unwrap().0.to_vec();
            next_s.push(0);
            start_k = Bytes::from(next_s);
            if start_k >= end_k {
                break;
            }
        }
    }
    let total_groups = run.small_keys.len() + run.overflow.len();
    let mut rows = Vec::with_capacity(total_groups);
    let build_row = |gk: Option<i64>, st: &PrimGroupState| -> DbResult<Row> {
        let mut r = Vec::with_capacity(projs.len());
        for &p in &projs {
            let d = match p {
                PrimGroupProj::GroupKey => gk.map_or(Datum::Null, Datum::Int64),
                PrimGroupProj::CountStar => Datum::Int64(st.row_cnt as i64),
                PrimGroupProj::CountCol(s) => Datum::Int64(st.aggs[s].cnt as i64),
                PrimGroupProj::SumCol(s) => {
                    if st.aggs[s].cnt == 0 {
                        Datum::Null
                    } else {
                        i128_to_sum_datum(st.aggs[s].sum)
                    }
                }
                PrimGroupProj::AvgCol(s) => {
                    if st.aggs[s].cnt == 0 {
                        Datum::Null
                    } else {
                        let sum = Decimal::try_from_i128_with_scale(st.aggs[s].sum, 0).ok();
                        match sum.and_then(|d| d.checked_div(Decimal::from(st.aggs[s].cnt as i64)))
                        {
                            Some(q) => Datum::Decimal(q),
                            None => Datum::exact_decimal(
                                (bigdecimal::BigDecimal::from(st.aggs[s].sum)
                                    / bigdecimal::BigDecimal::from(st.aggs[s].cnt))
                                .round(38)
                                .normalized(),
                            ),
                        }
                    }
                }
                PrimGroupProj::MinCol(s) => {
                    if st.aggs[s].cnt == 0 {
                        Datum::Null
                    } else {
                        Datum::Int64(st.aggs[s].min)
                    }
                }
                PrimGroupProj::MaxCol(s) => {
                    if st.aggs[s].cnt == 0 {
                        Datum::Null
                    } else {
                        Datum::Int64(st.aggs[s].max)
                    }
                }
            };
            r.push(d);
        }
        Ok(r)
    };
    for idx in run.small_keys {
        if let Some(ref st) = run.small[idx] {
            let row = build_row(Some(idx as i64), st)?;
            ctx.charge_mem(approx_row_bytes(&row))?;
            rows.push(row);
        }
    }
    for (gk, st) in &run.overflow {
        let row = build_row(*gk, st)?;
        ctx.charge_mem(approx_row_bytes(&row))?;
        rows.push(row);
    }
    if offset_n > 0 {
        rows = rows.into_iter().skip(offset_n).collect();
    }
    if let Some(l) = limit_n {
        rows.truncate(l);
    }
    let n = cols.len();
    Ok(Some(QueryOut {
        out: ExecutionOutput {
            columns: cols,
            rows,
            rows_affected: 0,
            last_insert_id: None,
            lsn: ctx.snapshot_lsn,
            new_database: None,
            executed_ddl: false,
            results: Vec::new(),
        },
        collations: vec![Collation::Utf8mb4Bin; n],
        coercibilities: vec![Coercibility::Default; n],
    }))
}
#[derive(Clone, Copy)]
enum InvCovProj {
    PkPos(usize),
    EqStringVal,
}
/// Item 5: covering inverted-index fast path for `SELECT pk, col->>'$.path' FROM t WHERE col->>'$.path' = ? LIMIT N`.
/// Eliminates primary-table lookups and JSONB decoding completely, and pushes LIMIT directly into the index scan.
async fn try_fast_covering_inverted_select(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    sel: &Select,
    limit_n: Option<usize>,
    offset_n: usize,
    ctes: &CteMap,
) -> DbResult<Option<QueryOut>> {
    let Some(we) = sel.selection.as_ref() else {
        return Ok(None);
    };
    let mut conj = Vec::new();
    collect_top_and_conjuncts(we, &mut conj);
    if conj.len() != 1 {
        return Ok(None);
    }
    let Some((schema, alias_name, _)) =
        resolve_base_table(ctx, tx, &sel.from[0].relation, ctes, true).await?
    else {
        return Ok(None);
    };
    let eff_rel = alias_name.as_deref().unwrap_or(&schema.name);
    let ap = choose_access_path_for(&schema, Some(eff_rel), Some(we));
    let AccessPath::InvertedIndexScan { index, preds } = ap else {
        return Ok(None);
    };
    if preds.len() != 1 {
        return Ok(None);
    }
    let InvertedPred::Eq {
        ref norm_path,
        val: ref cval @ simpledb_common::jsonb::CanonicalJsonVal::String(ref eq_str),
        also_array_wildcard: false,
    } = preds[0]
    else {
        return Ok(None);
    };
    // Normalized inverted paths map array indices (`$.tags[0]`) to `$.tags[*]`, which is a superset
    // requiring primary-table recheck; only pure object-field paths are exact for covering scans.
    if norm_path.contains("[*]") {
        return Ok(None);
    }
    let Some(json_col) = index.columns.first() else {
        return Ok(None);
    };
    let pk_indices = schema.pk_col_indices();
    if pk_indices.is_empty()
        || !pk_indices
            .iter()
            .all(|&ci| is_covering_lossless_col(&schema.columns[ci]))
    {
        return Ok(None);
    }
    let scope = table_scope(&schema, alias_name.as_deref());
    let (mut projs, mut cols, mut ocols) = (
        Vec::with_capacity(sel.projection.len()),
        Vec::with_capacity(sel.projection.len()),
        Vec::with_capacity(sel.projection.len()),
    );
    for item in &sel.projection {
        let (Some(e), Some(out_name)) = (select_item_expr(item), select_item_name(item)) else {
            return Ok(None);
        };
        if let Some(ci) = try_resolve_col(e, &scope)
            && let Some(pk_pos) = pk_indices.iter().position(|&p| p == ci)
        {
            projs.push(InvCovProj::PkPos(pk_pos));
            cols.push(ColumnMeta {
                name: out_name,
                data_type: schema.columns[ci].data_type.to_string(),
            });
            ocols.push(schema.columns[ci].collation);
        } else if let Some((np, _, true, false)) = extract_json_path_ref(e, Some(eff_rel), json_col)
            && np == *norm_path
        {
            projs.push(InvCovProj::EqStringVal);
            cols.push(ColumnMeta {
                name: out_name,
                data_type: "TEXT".into(),
            });
            ocols.push(Collation::Utf8mb4Bin);
        } else {
            return Ok(None);
        }
    }
    if projs.is_empty() {
        return Ok(None);
    }
    let n_cols = cols.len();
    if limit_n == Some(0) {
        return Ok(Some(QueryOut {
            out: ExecutionOutput {
                columns: cols,
                rows: Vec::new(),
                rows_affected: 0,
                last_insert_id: None,
                lsn: ctx.snapshot_lsn,
                new_database: None,
                executed_ddl: false,
                results: Vec::new(),
            },
            collations: ocols,
            coercibilities: vec![Coercibility::Default; n_cols],
        }));
    }
    // BUG-113: Use `resolve_scan_ts(ctx, tx, false)` so `READ COMMITTED` uses statement snapshot.
    let (tid, max_scan, scan_ts) = (
        ctx.tenant.tenant_id,
        ctx.tenant.quota.max_scan_rows as usize,
        resolve_scan_ts(ctx, tx, false),
    );
    let Some(pid) = ctx
        .catalog
        .lookup_path_id_at(
            tid,
            schema.table_id,
            index.index_id,
            norm_path,
            tx,
            ctx.catalog_lsn(tx),
        )
        .await?
    else {
        return Ok(Some(QueryOut {
            out: ExecutionOutput {
                columns: cols,
                rows: Vec::new(),
                rows_affected: 0,
                last_insert_id: None,
                lsn: ctx.snapshot_lsn,
                new_database: None,
                executed_ddl: false,
                results: Vec::new(),
            },
            collations: ocols,
            coercibilities: vec![Coercibility::Default; n_cols],
        }));
    };
    let pfx = encode_inverted_val_prefix(tid, schema.table_id, index.index_id, pid, cval);
    let end = prefix_end(&pfx).unwrap();
    let need = limit_n.map(|l| offset_n.saturating_add(l));
    let mut rows = Vec::with_capacity(limit_n.unwrap_or(16).min(1024));
    let mut seen = 0usize;
    let pk_len = pk_indices.len();

    let mut push_key = |k: &[u8]| -> DbResult<bool> {
        seen += 1;
        if seen & 63 == 0 {
            ctx.check_timeout()?;
        }
        check_scan_limit(seen, max_scan)?;
        if seen <= offset_n {
            return Ok(true);
        }
        let mut rem = k
            .get(pfx.len()..)
            .ok_or_else(|| DbError::Corruption("short inverted index key".into()))?;
        let mut pk_vals = Vec::with_capacity(pk_len);
        for _ in 0..pk_len {
            let (d, next) = decode_datum_memcomparable(rem)?;
            rem = next;
            pk_vals.push(d);
        }
        let mut row = Vec::with_capacity(projs.len());
        for &p in &projs {
            match p {
                InvCovProj::PkPos(pos) => row.push(pk_vals[pos].clone()),
                InvCovProj::EqStringVal => row.push(Datum::String(eq_str.clone())),
            }
        }
        ctx.charge_mem(approx_row_bytes(&row))?;
        rows.push(row);
        Ok(limit_n.is_none_or(|l| rows.len() < l))
    };

    if tx.is_none_or(|t| t.write_buffer.is_empty()) {
        ctx.scoped
            .visit_puts(&pfx, &end, scan_ts, &mut |k, _| push_key(k))
            .await?;
    } else {
        let cap = need
            .map(|n| n.min(max_scan.saturating_add(1)))
            .unwrap_or(max_scan.saturating_add(1));
        let kvs = scan_range_at_limit(ctx, tx, &pfx, &end, scan_ts, Some(cap)).await?;
        for (k, _) in &kvs {
            if !push_key(k)? {
                break;
            }
        }
    }
    Ok(Some(QueryOut {
        out: ExecutionOutput {
            columns: cols,
            rows,
            rows_affected: 0,
            last_insert_id: None,
            lsn: ctx.snapshot_lsn,
            new_database: None,
            executed_ddl: false,
            results: Vec::new(),
        },
        collations: ocols,
        coercibilities: vec![Coercibility::Default; n_cols],
    }))
}
#[derive(Clone, Copy)]
enum BTreeCovEqProj {
    PkPos(usize),
    IdxCol,
}
/// Item 5: single-pass streaming fast path for single-column covering B-Tree equality lookups
/// (`SELECT id, city FROM t WHERE city = ? LIMIT N`), skipping full-table Row allocation and AST projection.
async fn try_fast_covering_btree_eq_select(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    sel: &Select,
    limit_n: Option<usize>,
    offset_n: usize,
    ctes: &CteMap,
) -> DbResult<Option<QueryOut>> {
    let Some(we) = sel.selection.as_ref() else {
        return Ok(None);
    };
    let mut conj = Vec::new();
    collect_top_and_conjuncts(we, &mut conj);
    if conj.len() != 1 {
        return Ok(None);
    }
    let mut c0 = conj[0];
    while let Expr::Nested(inner) = c0 {
        c0 = inner;
    }
    let Expr::BinaryOp {
        left,
        op: BinaryOperator::Eq,
        right,
    } = c0
    else {
        return Ok(None);
    };
    let Some((schema, alias_name, _)) =
        resolve_base_table(ctx, tx, &sel.from[0].relation, ctes, true).await?
    else {
        return Ok(None);
    };
    let eff_rel = alias_name.as_deref().unwrap_or(&schema.name);
    let ap = choose_access_path_for(&schema, Some(eff_rel), Some(we));
    let AccessPath::IndexScan {
        index,
        eq_prefix,
        low: RangeBound::Unbounded,
        high: RangeBound::Unbounded,
    } = ap
    else {
        return Ok(None);
    };
    if !matches!(index.kind, IndexKind::BTree)
        || index.columns.len() != 1
        || eq_prefix.len() != 1
        || matches!(eq_prefix[0], Datum::Null)
    {
        return Ok(None);
    }
    let Some(idx_ci) = schema.column_index(&index.columns[0]) else {
        return Ok(None);
    };
    if !is_covering_lossless_col(&schema.columns[idx_ci]) {
        return Ok(None);
    }
    let pk_indices = schema.pk_col_indices();
    if pk_indices.is_empty()
        || !pk_indices
            .iter()
            .all(|&ci| is_covering_lossless_col(&schema.columns[ci]))
    {
        return Ok(None);
    }
    let scope = table_scope(&schema, alias_name.as_deref());
    // BUG-114: Verify the WHERE predicate directly compares the indexed column itself against a
    // deterministic constant (rejecting generated-column rewrites like `WHERE x = 1` hitting a
    // `STORED` generated column `g INT AS (x)` index, which require residual filtering).
    let pred_is_direct_idx_eq = (try_resolve_col(left, &scope) == Some(idx_ci)
        && crate::planner::eval_const(right).is_some())
        || (try_resolve_col(right, &scope) == Some(idx_ci)
            && crate::planner::eval_const(left).is_some());
    if !pred_is_direct_idx_eq {
        return Ok(None);
    }
    let (mut projs, mut cols, mut ocols) = (
        Vec::with_capacity(sel.projection.len()),
        Vec::with_capacity(sel.projection.len()),
        Vec::with_capacity(sel.projection.len()),
    );
    for item in &sel.projection {
        let (Some(e), Some(out_name)) = (select_item_expr(item), select_item_name(item)) else {
            return Ok(None);
        };
        let Some(ci) = try_resolve_col(e, &scope) else {
            return Ok(None);
        };
        if let Some(pk_pos) = pk_indices.iter().position(|&p| p == ci) {
            projs.push(BTreeCovEqProj::PkPos(pk_pos));
        } else if ci == idx_ci {
            projs.push(BTreeCovEqProj::IdxCol);
        } else {
            return Ok(None);
        }
        cols.push(ColumnMeta {
            name: out_name,
            data_type: schema.columns[ci].data_type.to_string(),
        });
        ocols.push(schema.columns[ci].collation);
    }
    if projs.is_empty() {
        return Ok(None);
    }
    let n_cols = cols.len();
    if limit_n == Some(0) {
        return Ok(Some(QueryOut {
            out: ExecutionOutput {
                columns: cols,
                rows: Vec::new(),
                rows_affected: 0,
                last_insert_id: None,
                lsn: ctx.snapshot_lsn,
                new_database: None,
                executed_ddl: false,
                results: Vec::new(),
            },
            collations: ocols,
            coercibilities: vec![Coercibility::Column; n_cols],
        }));
    }
    // BUG-113: Use `resolve_scan_ts(ctx, tx, false)` so `READ COMMITTED` uses statement snapshot.
    let (tid, max_scan, scan_ts) = (
        ctx.tenant.tenant_id,
        ctx.tenant.quota.max_scan_rows as usize,
        resolve_scan_ts(ctx, tx, false),
    );
    let pfx = encode_index_prefix(tid, schema.table_id, index.index_id);
    let (s, e) = build_prefixed_range_bounds(
        &pfx,
        &eq_prefix,
        &RangeBound::Unbounded,
        &RangeBound::Unbounded,
    );
    let eq_val = eq_prefix[0].clone();
    let is_unique = index.is_unique;
    let pk_len = pk_indices.len();
    let need = limit_n.map(|l| offset_n.saturating_add(l));
    let mut rows = Vec::with_capacity(limit_n.unwrap_or(16).min(1024));
    let mut seen = 0usize;

    let mut push_kv = |k: &[u8], v: &[u8]| -> DbResult<bool> {
        seen += 1;
        if seen & 63 == 0 {
            ctx.check_timeout()?;
        }
        check_scan_limit(seen, max_scan)?;
        if seen <= offset_n {
            return Ok(true);
        }
        let mut pk_rem = if is_unique {
            v
        } else {
            k.get(s.len()..)
                .ok_or_else(|| DbError::Corruption("short btree index key".into()))?
        };
        let mut pk_vals = Vec::with_capacity(pk_len);
        for _ in 0..pk_len {
            let (d, next) = decode_datum_memcomparable(pk_rem)?;
            pk_rem = next;
            pk_vals.push(d);
        }
        let mut row = Vec::with_capacity(projs.len());
        for &p in &projs {
            match p {
                BTreeCovEqProj::PkPos(pos) => row.push(pk_vals[pos].clone()),
                BTreeCovEqProj::IdxCol => row.push(eq_val.clone()),
            }
        }
        ctx.charge_mem(approx_row_bytes(&row))?;
        rows.push(row);
        Ok(limit_n.is_none_or(|l| rows.len() < l))
    };

    if tx.is_none_or(|t| t.write_buffer.is_empty()) {
        ctx.scoped
            .visit_puts(&s, &e, scan_ts, &mut |k, v| push_kv(k, v))
            .await?;
    } else {
        let cap = need
            .map(|n| n.min(max_scan.saturating_add(1)))
            .unwrap_or(max_scan.saturating_add(1));
        let kvs = scan_range_at_limit(ctx, tx, &s, &e, scan_ts, Some(cap)).await?;
        for (k, v) in &kvs {
            if !push_kv(k, v)? {
                break;
            }
        }
    }
    Ok(Some(QueryOut {
        out: ExecutionOutput {
            columns: cols,
            rows,
            rows_affected: 0,
            last_insert_id: None,
            lsn: ctx.snapshot_lsn,
            new_database: None,
            executed_ddl: false,
            results: Vec::new(),
        },
        collations: ocols,
        coercibilities: vec![Coercibility::Column; n_cols],
    }))
}
async fn collect_select_inner_cols_map(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    isel: &Select,
    ctes: &CteMap,
) -> HashSet<String> {
    collect_set_expr_cols(
        ctx,
        tx,
        &SetExpr::Select(Box::new(isel.clone())),
        ctes,
        &HashMap::new(),
        0,
    )
    .await
}
async fn plan_where_unnest_for_conjunct(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    conjunct: &Expr,
    outer_scope: &RowScope,
    ctes: &CteMap,
) -> Option<UnnestSpec> {
    let mut cols_by_ptr: HashMap<usize, HashSet<String>> = HashMap::new();
    match conjunct {
        Expr::Exists { subquery, .. }
        | Expr::In {
            target: InTarget::Subquery(subquery),
            ..
        } => {
            if let SetExpr::Select(isel) = &*subquery.body {
                cols_by_ptr.insert(
                    (&**isel) as *const Select as usize,
                    collect_select_inner_cols_map(ctx, tx, isel, ctes).await,
                );
            }
        }
        Expr::BinaryOp { left, right, .. } => {
            for side in [right.as_ref(), left.as_ref()] {
                if let Expr::Subquery(sq) = side
                    && let SetExpr::Select(isel) = &*sq.body
                {
                    cols_by_ptr.insert(
                        (&**isel) as *const Select as usize,
                        collect_select_inner_cols_map(ctx, tx, isel, ctes).await,
                    );
                }
            }
        }
        _ => {}
    }
    try_plan_where_unnest(conjunct, outer_scope, &|isel| {
        cols_by_ptr
            .get(&(isel as *const Select as usize))
            .cloned()
            .unwrap_or_default()
    })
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
                if i & 63 == 0 {
                    ctx.check_timeout()?;
                }
                if fp.eval(&r)? {
                    f.push(r);
                }
            }
        } else {
            for (i, r) in rows.into_iter().enumerate() {
                if i & 63 == 0 {
                    ctx.check_timeout()?;
                }
                if eval_predicate(expr, &r, scope)? {
                    f.push(r);
                }
            }
        }
        Ok(f)
    };
    if !expr_has_subquery(pe) {
        return apply_plain(rows, pe);
    }
    let (mut conjuncts, mut sq_conjs) = (Vec::new(), Vec::new());
    collect_top_and_conjuncts(pe, &mut conjuncts);
    for c in conjuncts {
        if expr_has_subquery(c) {
            sq_conjs.push(c);
        } else {
            rows = apply_plain(rows, c)?;
            if rows.is_empty() {
                return Ok(rows);
            }
        }
    }
    if sq_conjs.is_empty() || rows.is_empty() {
        return Ok(rows);
    }
    let outer_aliases: HashSet<String> = scope
        .bindings
        .iter()
        .filter_map(|b| b.table_alias.as_ref().map(|a| a.to_ascii_lowercase()))
        .collect();
    let (mut local_in_sets, mut remaining) = (InSetScope::new(), Vec::new());
    for c in sq_conjs {
        if !expr_has_conditional_subquery(c)
            && !expr_has_correlated_subquery(ctx, tx, c, &outer_aliases, ctes).await
        {
            let mat =
                materialize_subqueries_impl(ctx, tx, c.clone(), None, ctes, &mut local_in_sets)
                    .await?;
            rows = apply_plain(rows, &mat)?;
            if rows.is_empty() {
                return Ok(rows);
            }
            continue;
        }
        if !expr_has_conditional_subquery(c)
            && let Some(spec) = plan_where_unnest_for_conjunct(ctx, tx, c, scope, ctes).await
        {
            let applied = match spec {
                UnnestSpec::Exists {
                    negated,
                    corr_eqs,
                    inner_query,
                } => {
                    let iq = execute_query_ro_with_ctes(ctx, tx, inner_query, ctes).await?;
                    if has_json_corr_values(&rows, &iq.out.rows, &corr_eqs, false) {
                        false
                    } else {
                        rows = apply_exists_unnest(
                            std::mem::take(&mut rows),
                            negated,
                            &corr_eqs,
                            iq.out.rows,
                            &iq.collations,
                            ctx.qos,
                        )?;
                        true
                    }
                }
                UnnestSpec::InSubquery {
                    negated,
                    lhs_expr,
                    corr_eqs,
                    inner_query,
                } => {
                    let iq = execute_query_ro_with_ctes(ctx, tx, inner_query, ctes).await?;
                    if has_json_corr_values(&rows, &iq.out.rows, &corr_eqs, true) {
                        false
                    } else {
                        match apply_in_unnest(
                            std::mem::take(&mut rows),
                            scope,
                            negated,
                            &lhs_expr,
                            &corr_eqs,
                            iq.out.rows,
                            &iq.collations,
                            &iq.coercibilities,
                            ctx.qos,
                        )? {
                            Ok(f) => {
                                rows = f;
                                true
                            }
                            Err(orig) => {
                                rows = orig;
                                false
                            }
                        }
                    }
                }
                UnnestSpec::ScalarAggCmp {
                    lhs_expr,
                    op,
                    kind,
                    corr_eqs,
                    inner_query,
                    subquery_on_left,
                } => {
                    let iq = execute_query_ro_with_ctes(ctx, tx, inner_query, ctes).await?;
                    if has_json_corr_values(&rows, &iq.out.rows, &corr_eqs, false) {
                        false
                    } else {
                        rows = apply_scalar_agg_cmp_unnest(
                            std::mem::take(&mut rows),
                            scope,
                            &lhs_expr,
                            &op,
                            kind,
                            subquery_on_left,
                            &corr_eqs,
                            iq.out.rows,
                            &iq.collations,
                            &iq.coercibilities,
                            ctx.qos,
                        )?;
                        true
                    }
                }
            };
            if applied {
                if rows.is_empty() {
                    return Ok(rows);
                }
                continue;
            }
        }
        remaining.push(c.clone());
    }
    for rem in remaining {
        let mut f = Vec::with_capacity(rows.len());
        for r in rows {
            ctx.check_timeout()?;
            let mut rs = InSetScope::new();
            let b =
                materialize_subqueries_impl(ctx, tx, rem.clone(), Some((&r, scope)), ctes, &mut rs)
                    .await?;
            if eval_predicate(&b, &r, scope)? {
                f.push(r);
            }
        }
        rows = f;
        if rows.is_empty() {
            return Ok(rows);
        }
    }
    Ok(rows)
}
#[allow(clippy::too_many_arguments)]
async fn execute_select_query(
    ctx: &ExecCtx<'_>,
    mut tx: Option<&mut Transaction>,
    sel: &mut Select,
    order_by: Option<&OrderBy>,
    lock_mode: Option<LockMode>,
    offset_n: usize,
    limit_n: Option<usize>,
    ctes: &CteMap,
) -> DbResult<QueryOut> {
    if sel.qualify.is_some() {
        return Err(DbError::Unsupported(
            "QUALIFY clause is not supported".into(),
        ));
    }
    if sel.top.is_some() {
        return Err(DbError::Unsupported("TOP clause is not supported".into()));
    }
    if sel.prewhere.is_some() {
        return Err(DbError::Unsupported(
            "PREWHERE clause is not supported".into(),
        ));
    }
    if !sel.named_window.is_empty() {
        return Err(DbError::Unsupported(
            "named WINDOW clause is not supported".into(),
        ));
    }
    let group_exprs = match &sel.group_by {
        GroupByExpr::Expressions(e, mods) => {
            if !mods.is_empty() {
                return Err(DbError::Unsupported(format!(
                    "GROUP BY modifiers ({mods:?}) are not supported"
                )));
            }
            e.clone()
        }
        GroupByExpr::All(_) => {
            return Err(DbError::Unsupported("GROUP BY ALL is not supported".into()));
        }
    };
    let (mut query_in_sets, outer_aliases) = (InSetScope::new(), collect_select_aliases(sel));
    let has_corr_where = match sel.selection.as_ref() {
        Some(e) if expr_has_subquery(e) => {
            expr_has_conditional_subquery(e)
                || Box::pin(expr_has_correlated_subquery(
                    ctx,
                    tx.as_deref(),
                    e,
                    &outer_aliases,
                    ctes,
                ))
                .await
        }
        _ => false,
    };
    if !has_corr_where
        && sel.selection.as_ref().is_some_and(expr_has_subquery)
        && let Some(we) = sel.selection.take()
    {
        sel.selection = Some(
            materialize_subqueries_impl(ctx, tx.as_deref(), we, None, ctes, &mut query_in_sets)
                .await?,
        );
    }
    if let Some(hv) = sel.having.take() {
        sel.having = Some(
            if expr_has_subquery(&hv)
                && !expr_contains_agg(&hv)
                && !expr_has_conditional_subquery(&hv)
                && !Box::pin(expr_has_correlated_subquery(
                    ctx,
                    tx.as_deref(),
                    &hv,
                    &outer_aliases,
                    ctes,
                ))
                .await
            {
                materialize_subqueries_impl(ctx, tx.as_deref(), hv, None, ctes, &mut query_in_sets)
                    .await?
            } else {
                hv
            },
        );
    }
    let (is_agg, has_win, has_proj_sq) = (
        !group_exprs.is_empty()
            || has_aggregate_in_projection(&sel.projection)
            || sel.having.as_ref().is_some_and(expr_contains_agg),
        projection_has_window(&sel.projection),
        sel.projection.iter().any(select_item_has_subquery),
    );
    let order_exprs = order_by.and_then(|ob| match &ob.kind {
        OrderByKind::Expressions(e) => Some(e.as_slice()),
        _ => None,
    });
    if is_agg
        && sel.from.len() == 1
        && sel.from[0].joins.is_empty()
        && lock_mode.is_none()
        && group_exprs.is_empty()
        && sel.having.is_none()
        && sel.distinct.is_none()
        && !has_win
        && !has_corr_where
        && !has_proj_sq
        && order_by.is_none()
        && offset_n == 0
        && let Some(fast_agg) = Box::pin(try_fast_single_table_agg(
            ctx,
            tx.as_deref_mut(),
            sel,
            limit_n,
            ctes,
        ))
        .await?
    {
        return Ok(fast_agg);
    }
    // Item 4: zero-allocation pushdown primitive GROUP BY aggregation.
    if is_agg
        && sel.from.len() == 1
        && sel.from[0].joins.is_empty()
        && lock_mode.is_none()
        && group_exprs.len() == 1
        && sel.having.is_none()
        && sel.distinct.is_none()
        && !has_win
        && !has_corr_where
        && !has_proj_sq
        && order_by.is_none()
        && let Some(fast_grp) = Box::pin(try_fast_single_table_group_agg(
            ctx,
            tx.as_deref(),
            sel,
            &group_exprs[0],
            limit_n,
            offset_n,
            ctes,
        ))
        .await?
    {
        return Ok(fast_grp);
    }
    // Item 5: covering inverted-index & covering B-Tree equality fast paths (zero primary lookups + LIMIT pushdown).
    if !is_agg
        && sel.from.len() == 1
        && sel.from[0].joins.is_empty()
        && lock_mode.is_none()
        && sel.having.is_none()
        && sel.distinct.is_none()
        && !has_win
        && !has_corr_where
        && !has_proj_sq
        && order_by.is_none()
        && sel.selection.is_some()
    {
        if let Some(fast_inv) = Box::pin(try_fast_covering_inverted_select(
            ctx,
            tx.as_deref(),
            sel,
            limit_n,
            offset_n,
            ctes,
        ))
        .await?
        {
            return Ok(fast_inv);
        }
        if let Some(fast_bt) = Box::pin(try_fast_covering_btree_eq_select(
            ctx,
            tx.as_deref(),
            sel,
            limit_n,
            offset_n,
            ctes,
        ))
        .await?
        {
            return Ok(fast_bt);
        }
    }
    let simple_query = !is_agg
        && !has_win
        && !has_corr_where
        && !has_proj_sq
        && sel.having.is_none()
        && sel.distinct.is_none();
    let can_push_single = sel.from.len() == 1 && sel.from[0].joins.is_empty() && simple_query;
    let raw_limit_cap = limit_n.map(|l| offset_n.saturating_add(l));
    let early_limit = (can_push_single && order_by.is_none())
        .then_some(raw_limit_cap)
        .flatten();
    let join_limit = (sel.from.len() == 1
        && !sel.from[0].joins.is_empty()
        && simple_query
        && order_by.is_none()
        && lock_mode.is_none()
        && sel.selection.as_ref().is_none_or(|w| !expr_has_subquery(w)))
    .then_some(raw_limit_cap)
    .flatten();
    let order_push_hint = order_exprs
        .filter(|_| can_push_single && lock_mode.is_none())
        .map(|oe| (oe, raw_limit_cap));
    let (mut rows, mut scope, mut col_types, filter_applied, order_satisfied) =
        if sel.from.is_empty() {
            (
                vec![Vec::new()],
                RowScope::default(),
                Vec::new(),
                false,
                false,
            )
        } else {
            Box::pin(execute_from_and_joins_ext(
                ctx,
                tx.as_deref_mut(),
                sel,
                order_by,
                lock_mode,
                early_limit,
                join_limit,
                order_push_hint,
                ctes,
            ))
            .await?
        };
    if !filter_applied && let Some(pe) = sel.selection.as_ref() {
        rows = Box::pin(filter_rows_with_unnest(
            ctx,
            tx.as_deref(),
            rows,
            pe,
            &scope,
            ctes,
        ))
        .await?;
    }
    if let Some(hv) = sel.having.as_ref() {
        sel.having = Some(resolve_select_aliases_in_expr(
            hv,
            &sel.projection,
            &scope,
            is_agg,
            "HAVING",
        )?);
    }
    if !is_agg && let Some(hv) = sel.having.as_ref() {
        rows = Box::pin(filter_rows_with_unnest(
            ctx,
            tx.as_deref(),
            rows,
            hv,
            &scope,
            ctes,
        ))
        .await?;
    }
    let resolved_ge = if group_exprs.is_empty() {
        Vec::new()
    } else {
        resolve_group_by_exprs(&group_exprs, &sel.projection, &scope)?
    };
    // R2-07: hoist uncorrelated non-conditional subqueries in HAVING once before group loop.
    if is_agg
        && (!rows.is_empty() || resolved_ge.is_empty())
        && let Some(hv) = sel.having.as_ref()
        && expr_has_subquery(hv)
        && !expr_has_conditional_subquery(hv)
        && !expr_has_correlated_subquery(ctx, tx.as_deref(), hv, &outer_aliases, ctes).await
    {
        let orig = sel.having.take().unwrap();
        sel.having = Some(
            materialize_subqueries_impl(ctx, tx.as_deref(), orig, None, ctes, &mut query_in_sets)
                .await?,
        );
    }
    if has_win && !is_agg {
        for item in &mut sel.projection {
            if let Some(e) = select_item_expr_mut(item)
                && expr_has_window(e)
                && expr_has_subquery(e)
                && !expr_has_conditional_subquery(e)
                && !expr_has_correlated_subquery(ctx, tx.as_deref(), e, &outer_aliases, ctes).await
            {
                let orig = std::mem::replace(e, Expr::Value(Value::Null.into()));
                *e = materialize_subqueries_impl(
                    ctx,
                    tx.as_deref(),
                    orig,
                    None,
                    ctes,
                    &mut query_in_sets,
                )
                .await?;
            }
        }
        evaluate_windows(
            &mut sel.projection,
            &mut rows,
            &mut scope,
            &mut col_types,
            ctx.qos,
        )?;
    }
    let distinct = match &sel.distinct {
        None | Some(Distinct::All) => false,
        Some(Distinct::Distinct) => true,
        Some(o) => {
            return Err(DbError::Unsupported(format!(
                "SELECT {o:?} is not supported"
            )));
        }
    };
    let (eff_order_exprs, explicit_aliases) = (
        if order_satisfied { None } else { order_exprs },
        collect_explicit_alias_map(&sel.projection, &scope),
    );
    let (columns, out_rows, out_collations, out_coercibilities) = if is_agg {
        if has_win {
            let (mut extra_aggs, mut post_proj, mut win_flags) = (
                Vec::new(),
                Vec::with_capacity(sel.projection.len()),
                Vec::with_capacity(sel.projection.len()),
            );
            for item in &sel.projection {
                let mut cloned = item.clone();
                let is_w = select_item_expr_mut(&mut cloned).is_some_and(|e| {
                    if expr_has_window(e) {
                        extract_aggs_for_window(e, &mut extra_aggs);
                        true
                    } else {
                        false
                    }
                });
                win_flags.push(is_w);
                post_proj.push(cloned);
            }
            let mut eff_order_vec: Option<Vec<OrderByExpr>> = order_exprs.map(|oe| oe.to_vec());
            if let Some(ref mut eov) = eff_order_vec {
                for o in eov.iter_mut() {
                    extract_aggs_for_window(&mut o.expr, &mut extra_aggs);
                }
            }
            let mut agg_sel = sel.clone();
            // BUG-35: Replace window-bearing items with NULL placeholders during aggregation so expressions like `1/COALESCE(ROW_NUMBER() OVER(...), 0)` never fail early!
            for (idx, &is_w) in win_flags.iter().enumerate() {
                if is_w {
                    agg_sel.projection[idx] =
                        SelectItem::UnnamedExpr(Expr::Value(Value::Null.into()));
                }
            }
            for (name, expr) in extra_aggs {
                agg_sel.projection.push(SelectItem::ExprWithAlias {
                    expr,
                    alias: Ident::new(name),
                });
            }
            let proj_has_col = |t_alias: Option<&str>, c_name: &str| {
                sel.projection.iter().any(|it| match it {
                    SelectItem::UnnamedExpr(pe) => try_resolve_col(pe, &scope)
                        .and_then(|ci| scope.bindings.get(ci))
                        .is_some_and(|b| {
                            b.col_name.eq_ignore_ascii_case(c_name)
                                && t_alias.is_none_or(|ta| {
                                    b.table_alias
                                        .as_deref()
                                        .is_some_and(|ba| ba.eq_ignore_ascii_case(ta))
                                })
                        }),
                    _ => select_item_name(it).is_some_and(|n| n.eq_ignore_ascii_case(c_name)),
                })
            };
            for ge in &resolved_ge {
                if let Some(ci) = try_resolve_col(ge, &scope)
                    && let Some(b) = scope.bindings.get(ci)
                    && !proj_has_col(b.table_alias.as_deref(), &b.col_name)
                {
                    agg_sel.projection.push(SelectItem::UnnamedExpr(ge.clone()));
                }
            }
            let (c, mut or, mut os, orig_coercs, _) = Box::pin(execute_group_and_aggregate(
                ctx,
                tx.as_deref(),
                &agg_sel,
                &resolved_ge,
                &rows,
                &scope,
                ctes,
                None,
                &explicit_aliases,
            ))
            .await?;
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
            for (idx, is_w) in win_flags.iter().copied().enumerate() {
                if !is_w && let Some(cm) = c.get(idx) {
                    let synth = format!("__grp_out_{idx}");
                    os.bindings.push(ColumnBinding {
                        table_alias: None,
                        col_name: synth.clone(),
                        index: idx,
                        collation: os
                            .bindings
                            .get(idx)
                            .map_or(Collation::Utf8mb4Bin, |b| b.collation),
                    });
                    post_proj[idx] = SelectItem::ExprWithAlias {
                        expr: Expr::Identifier(Ident::new(synth)),
                        alias: Ident::new(&cm.name),
                    };
                }
            }
            for item in &mut post_proj {
                if let Some(e) = select_item_expr_mut(item)
                    && expr_has_window(e)
                    && expr_has_subquery(e)
                    && !expr_has_conditional_subquery(e)
                    && !expr_has_correlated_subquery(ctx, tx.as_deref(), e, &outer_aliases, ctes)
                        .await
                {
                    let orig = std::mem::replace(e, Expr::Value(Value::Null.into()));
                    *e = materialize_subqueries_impl(
                        ctx,
                        tx.as_deref(),
                        orig,
                        None,
                        ctes,
                        &mut query_in_sets,
                    )
                    .await?;
                }
            }
            let mut post_types = vec![DataType::Double; c.len()];
            evaluate_windows(&mut post_proj, &mut or, &mut os, &mut post_types, ctx.qos)?;
            let proj_in = if eff_order_vec.is_some() {
                Cow::Borrowed(or.as_slice())
            } else {
                Cow::Owned(std::mem::take(&mut or))
            };
            let (wc, mut wor, mut wos, mut wcoercs) = Box::pin(execute_projection_unified(
                ctx,
                tx.as_deref(),
                &post_proj,
                proj_in,
                &os,
                &post_types,
                ctes,
                &outer_aliases,
            ))
            .await?;
            for (idx, is_w) in win_flags.into_iter().enumerate() {
                if !is_w && let (Some(d), Some(&s)) = (wcoercs.get_mut(idx), orig_coercs.get(idx)) {
                    *d = s;
                }
            }
            for (idx, b) in wos.bindings.iter_mut().enumerate() {
                if b.table_alias.is_none()
                    && let Some(ta) = os.bindings.get(idx).and_then(|ob| ob.table_alias.as_ref())
                {
                    b.table_alias = Some(ta.clone());
                }
            }
            let wcols: Vec<Collation> = wos.bindings.iter().map(|b| b.collation).collect();
            if let Some(ref eov) = eff_order_vec {
                let s = sort_keyed_output(
                    eov,
                    &or,
                    wor,
                    &os,
                    &wos,
                    &wc,
                    &wcols,
                    &explicit_aliases,
                    distinct,
                    offset_n,
                    limit_n,
                )?;
                (wc, s, wcols, wcoercs)
            } else {
                finalize_rows(
                    &mut wor, &wc, &wcols, &wos, distinct, None, offset_n, limit_n,
                )?;
                (wc, wor, wcols, wcoercs)
            }
        } else {
            let (c, mut or, os, ocoercs, order_keys) = Box::pin(execute_group_and_aggregate(
                ctx,
                tx.as_deref(),
                sel,
                &resolved_ge,
                &rows,
                &scope,
                ctes,
                order_exprs,
                &explicit_aliases,
            ))
            .await?;
            let ocols: Vec<Collation> = os.bindings.iter().map(|b| b.collation).collect();
            if let (Some(oe), Some(oks)) = (order_exprs, order_keys) {
                validate_order_by_positions(oe, c.len())?;
                let dirs: Vec<_> = oe
                    .iter()
                    .map(|o| {
                        (
                            !matches!(o.options.sort, Some(OrderBySort::Desc)),
                            o.options.nulls_first,
                        )
                    })
                    .collect();
                let cols_ci: Vec<_> = oe
                    .iter()
                    .map(|o| order_by_collation(&o.expr, &scope, &os, &ocols, &explicit_aliases))
                    .collect();
                or = finish_keyed_topn(
                    or.into_iter().zip(oks).collect(),
                    &ocols,
                    distinct,
                    &dirs,
                    &cols_ci,
                    offset_n,
                    limit_n,
                );
            } else {
                finalize_rows(&mut or, &c, &ocols, &os, distinct, None, offset_n, limit_n)?;
            }
            (c, or, ocols, ocoercs)
        }
    } else if let Some(oe) = eff_order_exprs {
        let (c, pr, os, ocoercs) = Box::pin(execute_projection_unified(
            ctx,
            tx.as_deref(),
            &sel.projection,
            Cow::Borrowed(rows.as_slice()),
            &scope,
            &col_types,
            ctes,
            &outer_aliases,
        ))
        .await?;
        let ocols: Vec<Collation> = os.bindings.iter().map(|b| b.collation).collect();
        let s = sort_keyed_output(
            oe,
            &rows,
            pr,
            &scope,
            &os,
            &c,
            &ocols,
            &explicit_aliases,
            distinct,
            offset_n,
            limit_n,
        )?;
        (c, s, ocols, ocoercs)
    } else {
        let (c, mut or, os, ocoercs) = Box::pin(execute_projection_unified(
            ctx,
            tx.as_deref(),
            &sel.projection,
            Cow::Owned(rows),
            &scope,
            &col_types,
            ctes,
            &outer_aliases,
        ))
        .await?;
        let ocols: Vec<Collation> = os.bindings.iter().map(|b| b.collation).collect();
        finalize_rows(&mut or, &c, &ocols, &os, distinct, None, offset_n, limit_n)?;
        (c, or, ocols, ocoercs)
    };
    Ok(QueryOut {
        out: ExecutionOutput {
            columns,
            rows: out_rows,
            rows_affected: 0,
            last_insert_id: None,
            lsn: ctx.snapshot_lsn,
            new_database: None,
            executed_ddl: false,
            results: Vec::new(),
        },
        collations: out_collations,
        coercibilities: out_coercibilities,
    })
}
#[allow(clippy::too_many_arguments)]
fn sort_keyed_output(
    oe: &[OrderByExpr],
    from_rows: &[Row],
    proj_rows: Vec<Row>,
    from_scope: &RowScope,
    out_scope: &RowScope,
    cols: &[ColumnMeta],
    ocols: &[Collation],
    explicit_aliases: &HashMap<String, usize>,
    distinct: bool,
    offset_n: usize,
    limit_n: Option<usize>,
) -> DbResult<Vec<Row>> {
    validate_order_by_positions(oe, cols.len())?;
    let dirs: Vec<_> = oe
        .iter()
        .map(|o| {
            (
                !matches!(o.options.sort, Some(OrderBySort::Desc)),
                o.options.nulls_first,
            )
        })
        .collect();
    let cols_ci: Vec<_> = oe
        .iter()
        .map(|o| order_by_collation(&o.expr, from_scope, out_scope, ocols, explicit_aliases))
        .collect();
    let keyed = from_rows
        .iter()
        .zip(proj_rows)
        .map(|(fr, pr)| {
            let ks = oe
                .iter()
                .map(|o| {
                    eval_order_key_ext(
                        &o.expr,
                        fr,
                        from_scope,
                        &pr,
                        out_scope,
                        cols,
                        explicit_aliases,
                    )
                })
                .collect::<DbResult<Vec<_>>>()?;
            Ok((pr, ks))
        })
        .collect::<DbResult<Vec<_>>>()?;
    Ok(finish_keyed_topn(
        keyed, ocols, distinct, &dirs, &cols_ci, offset_n, limit_n,
    ))
}
// BUG-39c: Validate positional ORDER BY integers (0 or > column count is an error, even on empty result sets!).
fn validate_order_by_positions(order_exprs: &[OrderByExpr], ncols: usize) -> DbResult<()> {
    for o in order_exprs {
        if let Expr::Value(vw) = &o.expr
            && let Value::Number(n, _) = &vw.value
            && let Ok(p) = n.parse::<usize>()
            && (p == 0 || p > ncols)
        {
            return Err(DbError::SemanticError(format!(
                "ORDER BY position {p} out of range"
            )));
        }
    }
    Ok(())
}
fn order_by_collation(
    expr: &Expr,
    scope: &RowScope,
    out_scope: &RowScope,
    ocols: &[Collation],
    explicit_aliases: &HashMap<String, usize>,
) -> Collation {
    if let Expr::Value(vw) = expr
        && let Value::Number(n, _) = &vw.value
        && let Ok(p) = n.parse::<usize>()
        && let Some(i) = p.checked_sub(1)
    {
        return ocols.get(i).copied().unwrap_or(Collation::Utf8mb4Bin);
    }
    if let Expr::Identifier(id) = expr
        && let Some(&pi) = explicit_aliases.get(&id.value.to_ascii_lowercase())
    {
        return ocols.get(pi).copied().unwrap_or(Collation::Utf8mb4Bin);
    }
    combine_collation_info(
        expr_collation_info(expr, scope),
        expr_collation_info(expr, out_scope),
    )
    .0
}
fn finish_keyed_topn(
    mut keyed: Vec<(Row, Vec<Datum>)>,
    ocols: &[Collation],
    distinct: bool,
    dirs: &[(bool, Option<bool>)],
    cols_ci: &[Collation],
    offset_n: usize,
    limit_n: Option<usize>,
) -> Vec<Row> {
    if distinct {
        let mut seen = HashSet::with_capacity(keyed.len());
        keyed.retain(|(r, _)| seen.insert(normalize_row_key(r, ocols)));
    }
    topn_sort(&mut keyed, offset_n, limit_n, |a, b| {
        cmp_key_vecs(&a.1, &b.1, dirs, cols_ci)
    });
    let mut out: Vec<Row> = keyed.into_iter().map(|(r, _)| r).collect();
    if offset_n > 0 {
        if offset_n >= out.len() {
            out.clear();
        } else {
            out.drain(0..offset_n);
        }
    }
    if let Some(lim) = limit_n {
        out.truncate(lim);
    }
    out
}
// BUG-34: Canonical EqKey row normalization (Bool==Int64, GbkChineseCi disjoint from Bytes, UTF-8 Bytes==String under binary).
#[inline]
fn normalize_row_key(row: &Row, cols: &[Collation]) -> Vec<EqKey> {
    row.iter()
        .enumerate()
        .map(|(i, d)| EqKey::from_datum(d, cols.get(i).copied().unwrap_or(Collation::Utf8mb4Bin)))
        .collect()
}
fn dedup_rows(rows: &mut Vec<Row>, cols: &[Collation]) {
    let mut seen = HashSet::with_capacity(rows.len());
    rows.retain(|r| seen.insert(normalize_row_key(r, cols)));
}
fn eval_order_key_ext(
    expr: &Expr,
    fr: &Row,
    fs: &RowScope,
    pr: &Row,
    os: &RowScope,
    cols: &[ColumnMeta],
    explicit_aliases: &HashMap<String, usize>,
) -> DbResult<Datum> {
    if let Expr::Value(vw) = expr
        && let Value::Number(n, _) = &vw.value
        && let Ok(p) = n.parse::<usize>()
    {
        if p == 0 || p > cols.len() {
            return Err(DbError::SemanticError(format!(
                "ORDER BY position {p} out of range"
            )));
        }
        return Ok(pr.get(p - 1).cloned().unwrap_or(Datum::Null));
    }
    if let Expr::Identifier(id) = expr {
        if let Some(&pi) = explicit_aliases.get(&id.value.to_ascii_lowercase()) {
            return Ok(pr.get(pi).cloned().unwrap_or(Datum::Null));
        }
        if let Ok(i) = fs.resolve(None, &id.value) {
            return Ok(fr.get(i).cloned().unwrap_or(Datum::Null));
        }
        if let Some(i) = cols
            .iter()
            .position(|c| c.name.eq_ignore_ascii_case(&id.value))
        {
            return Ok(pr.get(i).cloned().unwrap_or(Datum::Null));
        }
    }
    eval_expr(expr, fr, fs).or_else(|_| eval_expr(expr, pr, os))
}
fn cmp_key_vecs(
    a: &[Datum],
    b: &[Datum],
    dirs: &[(bool, Option<bool>)],
    collations: &[Collation],
) -> Ordering {
    for (((va, vb), &(asc, nf)), &col) in a.iter().zip(b).zip(dirs).zip(collations) {
        let o = match (va.is_null(), vb.is_null()) {
            (true, true) => Ordering::Equal,
            (true, false) => {
                if nf.unwrap_or(asc) {
                    Ordering::Less
                } else {
                    Ordering::Greater
                }
            }
            (false, true) => {
                if nf.unwrap_or(asc) {
                    Ordering::Greater
                } else {
                    Ordering::Less
                }
            }
            (false, false) => {
                // BUG-99 / BUG-105: delegate to `cmp_datum_collation` so BOOL vs INT, cross-column
                // ENUMs, and PAD SPACE / CI collations sort identically to WHERE comparisons.
                let c = cmp_datum_collation(va, vb, col);
                if asc { c } else { c.reverse() }
            }
        };
        if o != Ordering::Equal {
            return o;
        }
    }
    Ordering::Equal
}
fn topn_sort<T>(
    items: &mut Vec<T>,
    offset_n: usize,
    limit_n: Option<usize>,
    cmp: impl Fn(&T, &T) -> Ordering,
) {
    if let Some(lim) = limit_n {
        let n = offset_n.saturating_add(lim);
        if n == 0 {
            items.clear();
            return;
        }
        if n < items.len() {
            items.select_nth_unstable_by(n, &cmp);
            items.truncate(n);
        }
    }
    items.sort_by(cmp);
}
fn sort_rows_topn(
    rows: &mut Vec<Row>,
    exprs: &[OrderByExpr],
    scope: &RowScope,
    cols: &[ColumnMeta],
    offset_n: usize,
    limit_n: Option<usize>,
) -> DbResult<()> {
    validate_order_by_positions(exprs, cols.len())?;
    let dirs: Vec<_> = exprs
        .iter()
        .map(|o| {
            (
                !matches!(o.options.sort, Some(OrderBySort::Desc)),
                o.options.nulls_first,
            )
        })
        .collect();
    let ocols: Vec<_> = scope.bindings.iter().map(|b| b.collation).collect();
    let empty_aliases = HashMap::new();
    let cols_ci: Vec<_> = exprs
        .iter()
        .map(|o| order_by_collation(&o.expr, scope, scope, &ocols, &empty_aliases))
        .collect();
    let mut keyed: Vec<(Row, Vec<Datum>)> = std::mem::take(rows)
        .into_iter()
        .map(|r| {
            let ks = exprs
                .iter()
                .map(|o| eval_order_key_ext(&o.expr, &r, scope, &r, scope, cols, &empty_aliases))
                .collect::<DbResult<Vec<_>>>()?;
            Ok((r, ks))
        })
        .collect::<DbResult<Vec<_>>>()?;
    topn_sort(&mut keyed, offset_n, limit_n, |a, b| {
        cmp_key_vecs(&a.1, &b.1, &dirs, &cols_ci)
    });
    *rows = keyed.into_iter().map(|(r, _)| r).collect();
    Ok(())
}
#[derive(Clone, Copy, PartialEq, Eq)]
enum SimpleJoinKind {
    Inner,
    Left,
    Right,
    Full,
}
impl SimpleJoinKind {
    #[inline]
    fn preserves_left(self) -> bool {
        matches!(self, Self::Left | Self::Full)
    }
    #[inline]
    fn preserves_right(self) -> bool {
        matches!(self, Self::Right | Self::Full)
    }
}
fn join_on_expr(op: &JoinOperator) -> Option<&Expr> {
    match op {
        JoinOperator::Inner(JoinConstraint::On(e))
        | JoinOperator::Join(JoinConstraint::On(e))
        | JoinOperator::CrossJoin(JoinConstraint::On(e))
        | JoinOperator::LeftOuter(JoinConstraint::On(e))
        | JoinOperator::Left(JoinConstraint::On(e))
        | JoinOperator::RightOuter(JoinConstraint::On(e))
        | JoinOperator::Right(JoinConstraint::On(e))
        | JoinOperator::FullOuter(JoinConstraint::On(e)) => Some(e),
        _ => None,
    }
}
fn join_kind_and_on(op: &JoinOperator) -> (Option<SimpleJoinKind>, Option<&Expr>) {
    match op {
        JoinOperator::Inner(JoinConstraint::On(e))
        | JoinOperator::Join(JoinConstraint::On(e))
        | JoinOperator::CrossJoin(JoinConstraint::On(e)) => (Some(SimpleJoinKind::Inner), Some(e)),
        JoinOperator::LeftOuter(JoinConstraint::On(e))
        | JoinOperator::Left(JoinConstraint::On(e)) => (Some(SimpleJoinKind::Left), Some(e)),
        JoinOperator::RightOuter(JoinConstraint::On(e))
        | JoinOperator::Right(JoinConstraint::On(e)) => (Some(SimpleJoinKind::Right), Some(e)),
        JoinOperator::FullOuter(JoinConstraint::On(e)) => (Some(SimpleJoinKind::Full), Some(e)),
        _ => (None, None),
    }
}
fn push_joins<'a>(
    pending: &mut Vec<(&'a TableFactor, SimpleJoinKind, Option<&'a Expr>)>,
    joins: &'a [Join],
) -> DbResult<()> {
    for j in joins {
        let (kind, on) = match &j.join_operator {
            JoinOperator::Inner(JoinConstraint::On(e))
            | JoinOperator::Join(JoinConstraint::On(e))
            | JoinOperator::CrossJoin(JoinConstraint::On(e)) => (SimpleJoinKind::Inner, Some(e)),
            JoinOperator::LeftOuter(JoinConstraint::On(e))
            | JoinOperator::Left(JoinConstraint::On(e)) => (SimpleJoinKind::Left, Some(e)),
            JoinOperator::RightOuter(JoinConstraint::On(e))
            | JoinOperator::Right(JoinConstraint::On(e)) => (SimpleJoinKind::Right, Some(e)),
            JoinOperator::FullOuter(JoinConstraint::On(e)) => (SimpleJoinKind::Full, Some(e)),
            JoinOperator::CrossJoin(JoinConstraint::None)
            | JoinOperator::Inner(JoinConstraint::None)
            | JoinOperator::Join(JoinConstraint::None) => (SimpleJoinKind::Inner, None),
            other => return Err(DbError::Unsupported(format!("join type: {other:?}"))),
        };
        pending.push((&j.relation, kind, on));
    }
    Ok(())
}
fn collect_unique_table_aliases(sel: &Select) -> HashSet<String> {
    let mut counts: HashMap<String, usize> = HashMap::new();
    let mut add = |f: &TableFactor| match f {
        TableFactor::Table { name, alias, .. } => {
            *counts
                .entry(
                    alias
                        .as_ref()
                        .map_or_else(|| object_name_last(name), |a| ident_name(&a.name))
                        .to_ascii_lowercase(),
                )
                .or_insert(0) += 1
        }
        TableFactor::Derived { alias: Some(a), .. } => {
            *counts
                .entry(ident_name(&a.name).to_ascii_lowercase())
                .or_insert(0) += 1
        }
        _ => {}
    };
    for twj in &sel.from {
        add(&twj.relation);
        for j in &twj.joins {
            add(&j.relation);
        }
    }
    counts
        .into_iter()
        .filter_map(|(k, c)| (c == 1).then_some(k))
        .collect()
}
fn expr_exclusively_refs_qualifier(expr: &Expr, target_alias: &str) -> bool {
    let mut has_ref = false;
    visit_expressions(expr, |sub| match sub {
        Expr::Identifier(_) => ControlFlow::Break(()),
        Expr::CompoundIdentifier(ids) => {
            if ids.len() == 2 && ids[0].value.eq_ignore_ascii_case(target_alias) {
                has_ref = true;
                ControlFlow::Continue(())
            } else {
                ControlFlow::Break(())
            }
        }
        _ => ControlFlow::Continue(()),
    })
    .is_continue()
        && has_ref
}
// BUG-72: never push non-deterministic or error-raising (div/mod/cast/regex) filters below joins.
fn expr_is_join_pushdown_safe(expr: &Expr) -> bool {
    is_deterministic_expr(expr) && visit_expressions(expr, |sub| match sub {
        Expr::BinaryOp {
            op: BinaryOperator::Divide | BinaryOperator::Modulo | BinaryOperator::MyIntegerDivide,
            ..
        }
        | Expr::Cast { .. }
        | Expr::RLike { .. } => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    })
    .is_continue()
}
fn extract_pushed_join_filter(
    factor: &TableFactor,
    selection: Option<&Expr>,
    unique_aliases: &HashSet<String>,
) -> Option<Expr> {
    let (we, TableFactor::Table { name, alias, .. }) = (selection?, factor) else {
        return None;
    };
    let eff = alias
        .as_ref()
        .map_or_else(|| object_name_last(name), |a| ident_name(&a.name))
        .to_ascii_lowercase();
    if !unique_aliases.contains(&eff) {
        return None;
    }
    let mut conjs = Vec::new();
    collect_top_and_conjuncts(we, &mut conjs);
    conjs
        .into_iter()
        .filter(|c| {
            !expr_has_subquery(c)
                && expr_is_join_pushdown_safe(c)
                && expr_exclusively_refs_qualifier(c, &eff)
        })
        .cloned()
        .reduce(|acc, c| Expr::BinaryOp {
            left: Box::new(acc),
            op: BinaryOperator::And,
            right: Box::new(c),
        })
}
#[derive(Debug, Clone)]
enum JoinIndexPlan {
    PkPoint {
        pairs: Vec<(usize, usize)>,
    },
    PkPrefix {
        pairs: Vec<(usize, usize)>,
    },
    SecondaryIndex {
        index: IndexDef,
        pairs: Vec<(usize, usize)>,
    },
}
impl JoinIndexPlan {
    fn describe(&self, table: &str) -> String {
        match self {
            Self::PkPoint { .. } => format!("PkLookupJoin({table})"),
            Self::PkPrefix { .. } => format!("PkPrefixLookupJoin({table})"),
            Self::SecondaryIndex { index, .. } => {
                format!("IndexNestedLoopJoin({table} USING {})", index.name)
            }
        }
    }
    fn pairs(&self) -> &[(usize, usize)] {
        match self {
            Self::PkPoint { pairs }
            | Self::PkPrefix { pairs }
            | Self::SecondaryIndex { pairs, .. } => pairs,
        }
    }
}
enum InljKeyCast {
    Val(Datum),
    NoMatch,
    Unsupported,
}
fn inlj_cast_key_datum(lv: &Datum, rcol: &ColumnDef) -> InljKeyCast {
    if lv.is_null() {
        return InljKeyCast::NoMatch;
    }
    let same = matches!(
        (&rcol.data_type, lv),
        (
            DataType::TinyInt
                | DataType::SmallInt
                | DataType::Int
                | DataType::BigInt
                | DataType::Decimal { .. }
                | DataType::Float
                | DataType::Double,
            Datum::Int64(_) | Datum::Decimal(_) | Datum::Float64(_)
        ) | (DataType::Varchar(_) | DataType::Text, Datum::String(_))
            | (DataType::Date, Datum::Date(_))
            | (
                DataType::DateTime | DataType::Timestamp,
                Datum::Timestamp(_)
            )
            | (DataType::Boolean, Datum::Bool(_))
    );
    if !same {
        return InljKeyCast::Unsupported;
    }
    // BUG-73: use collation-aware exact cast so PAD SPACE trailing spaces match VARCHAR(N).
    match exact_eq_cast_for_collation(lv, &rcol.data_type, rcol.collation) {
        Some(c) => InljKeyCast::Val(normalize_datum_for_collation(&c, rcol.collation)),
        None => InljKeyCast::NoMatch,
    }
}
fn choose_inlj_plan(
    r_schema: &TableSchema,
    l_types: &[DataType],
    r_types: &[DataType],
    ls: &RowScope,
    rs: &RowScope,
    cs: &RowScope,
    on_expr: &Expr,
) -> Option<JoinIndexPlan> {
    let (mut eqs, mut rest) = (Vec::new(), Vec::new());
    split_join_equi(on_expr, l_types, r_types, ls, rs, cs, &mut eqs, &mut rest);
    let mut eq_by_rcol: HashMap<usize, usize> = HashMap::new();
    for (lside, rside, col) in eqs {
        // BUG-32: Require exact collation equality when join collation is case-insensitive!
        if let (JoinKeySide::Col(li), JoinKeySide::Col(ri)) = (lside, rside)
            && let Some(rcol) = r_schema.columns.get(ri)
            && !matches!(rcol.data_type, DataType::Json | DataType::Blob)
            && (!col.normalizes_keys() || rcol.collation == col)
        {
            eq_by_rcol.entry(ri).or_insert(li);
        }
    }
    if eq_by_rcol.is_empty() {
        return None;
    }
    let mut pk_pairs = Vec::new();
    if !r_schema.has_implicit_rowid && !r_schema.primary_key.is_empty() {
        for pk_col in &r_schema.primary_key {
            let Some(ri) = r_schema.column_index(pk_col) else {
                break;
            };
            if let Some(&li) = eq_by_rcol.get(&ri) {
                pk_pairs.push((li, ri));
            } else {
                break;
            }
        }
        if pk_pairs.len() == r_schema.primary_key.len() {
            return Some(JoinIndexPlan::PkPoint { pairs: pk_pairs });
        }
    }
    type IndexCandidate = (IndexDef, Vec<(usize, usize)>, (usize, usize));
    let mut best_sec: Option<IndexCandidate> = None;
    for idx in r_schema
        .indexes
        .iter()
        .filter(|i| i.state == IndexState::Ready && matches!(i.kind, IndexKind::BTree))
    {
        let mut pairs = Vec::new();
        for cn in &idx.columns {
            let Some(ri) = r_schema.column_index(cn) else {
                break;
            };
            if let Some(&li) = eq_by_rcol.get(&ri) {
                pairs.push((li, ri));
            } else {
                break;
            }
        }
        if !pairs.is_empty() && unique_btree_null_complete(r_schema, idx, pairs.len()) {
            let score = (
                usize::from(
                    idx.is_unique && pairs.len() == idx.columns.len() && !idx.columns.is_empty(),
                ),
                pairs.len(),
            );
            if best_sec.as_ref().is_none_or(|b| score > b.2) {
                best_sec = Some((idx.clone(), pairs, score));
            }
        }
    }
    if let Some((idx, pairs, (fu, sl))) = best_sec
        && (fu == 1 || sl > pk_pairs.len())
    {
        return Some(JoinIndexPlan::SecondaryIndex { index: idx, pairs });
    }
    (!pk_pairs.is_empty()).then_some(JoinIndexPlan::PkPrefix { pairs: pk_pairs })
}
#[allow(clippy::too_many_arguments)]
async fn probe_inlj_tuple(
    ctx: &ExecCtx<'_>,
    mut tx: Option<&mut Transaction>,
    schema: &TableSchema,
    plan: &JoinIndexPlan,
    tuple: &[Datum],
    cov: Option<&CoveringIndexMap>,
    mask: Option<&[bool]>,
    mut seen_epks: Option<&mut HashSet<Bytes>>,
    scan_ts: Lsn,
    max_scan: usize,
    scanned: &mut usize,
) -> DbResult<Vec<Row>> {
    let tid = ctx.tenant.tenant_id;
    let mut out = Vec::new();
    match plan {
        JoinIndexPlan::PkPoint { .. } => {
            *scanned += 1;
            if *scanned & 63 == 0 {
                ctx.check_timeout()?;
            }
            if *scanned > max_scan {
                return Err(DbError::QueryLimitExceeded(format!(
                    "scan exceeded max_scan_rows ({max_scan})"
                )));
            }
            let epk = encode_pk_suffix(tuple);
            if let Some(rv) = read_row_key(
                ctx,
                tx.as_deref_mut(),
                encode_row_key_from_pk_bytes(tid, schema.table_id, &epk),
                None,
            )
            .await?
            {
                out.push(
                    decode_opt_mask(ctx, tx.as_deref(), schema, &epk, &rv, mask, false).await?,
                );
            }
        }
        JoinIndexPlan::PkPrefix { .. } => {
            let pfx = encode_table_row_prefix(tid, schema.table_id);
            let (s, e) = build_prefixed_range_bounds(
                &pfx,
                tuple,
                &RangeBound::Unbounded,
                &RangeBound::Unbounded,
            );
            for (k, v) in scan_range_at_limit(
                ctx,
                tx.as_deref(),
                &s,
                &e,
                scan_ts,
                Some(max_scan.saturating_sub(*scanned).saturating_add(1)),
            )
            .await?
            {
                *scanned += 1;
                if *scanned & 63 == 0 {
                    ctx.check_timeout()?;
                }
                if *scanned > max_scan {
                    return Err(DbError::QueryLimitExceeded(format!(
                        "scan exceeded max_scan_rows ({max_scan})"
                    )));
                }
                out.push(
                    decode_opt_mask(ctx, tx.as_deref(), schema, &k[pfx.len()..], &v, mask, false)
                        .await?,
                );
            }
        }
        JoinIndexPlan::SecondaryIndex { index, .. } => {
            let (pfx, ncols) = (
                encode_index_prefix(tid, schema.table_id, index.index_id),
                index.columns.len(),
            );
            let (s, e) = build_prefixed_range_bounds(
                &pfx,
                tuple,
                &RangeBound::Unbounded,
                &RangeBound::Unbounded,
            );
            for (k, v) in scan_range_at_limit(
                ctx,
                tx.as_deref(),
                &s,
                &e,
                scan_ts,
                Some(max_scan.saturating_sub(*scanned).saturating_add(1)),
            )
            .await?
            {
                *scanned += 1;
                if *scanned & 63 == 0 {
                    ctx.check_timeout()?;
                }
                if *scanned > max_scan {
                    return Err(DbError::QueryLimitExceeded(format!(
                        "scan exceeded max_scan_rows ({max_scan})"
                    )));
                }
                if let Some(r) = decode_btree_index_row(
                    ctx,
                    tx.as_deref_mut(),
                    schema,
                    index,
                    pfx.len(),
                    ncols,
                    &k,
                    &v,
                    cov,
                    mask,
                    seen_epks.as_deref_mut(),
                )
                .await?
                {
                    out.push(r);
                }
            }
        }
    }
    Ok(out)
}
#[allow(clippy::too_many_arguments)]
async fn try_load_join_right_fast(
    ctx: &ExecCtx<'_>,
    mut tx: Option<&mut Transaction>,
    rel: &TableFactor,
    kind: SimpleJoinKind,
    on_expr: Option<&Expr>,
    l_rows: &[Row],
    l_scope: &RowScope,
    l_types: &[DataType],
    r_pushed: Option<&Expr>,
    lock_mode: Option<LockMode>,
    proj_refs: Option<(bool, &[&Expr])>,
    ctes: &CteMap,
) -> DbResult<Option<(Vec<Row>, RowScope, Vec<DataType>)>> {
    if lock_mode.is_some() || !matches!(kind, SimpleJoinKind::Inner | SimpleJoinKind::Left) {
        return Ok(None);
    }
    let Some((r_schema, alias_name, _)) =
        resolve_base_table(ctx, tx.as_deref(), rel, ctes, true).await?
    else {
        return Ok(None);
    };
    let (r_scope, r_types) = (
        table_scope(&r_schema, alias_name.as_deref()),
        table_col_types(&r_schema),
    );
    if l_rows.is_empty() {
        return Ok(Some((Vec::new(), r_scope, r_types)));
    }
    if l_rows.len() > INLJ_MAX_DRIVING_ROWS {
        return Ok(None);
    }
    let Some(on_e) = on_expr else {
        return Ok(None);
    };
    if r_pushed.is_some()
        && matches!(
            choose_access_path(&r_schema, r_pushed),
            AccessPath::PkPointGet { .. }
        )
    {
        return Ok(None);
    }
    let cs = combine_scopes(l_scope, &r_scope, l_types.len());
    let Some(plan) = choose_inlj_plan(&r_schema, l_types, &r_types, l_scope, &r_scope, &cs, on_e)
    else {
        return Ok(None);
    };
    let Some(key_tuples) = build_inlj_key_tuples(l_rows, plan.pairs(), &r_schema) else {
        return Ok(None);
    };
    if key_tuples.is_empty() {
        return Ok(Some((Vec::new(), r_scope, r_types)));
    }
    let needed = proj_refs.and_then(|(st, ex)| collect_referenced_col_ids(&r_schema, ex, st));
    let mask = needed.as_ref().map(|ids| {
        r_schema
            .columns
            .iter()
            .map(|c| ids.contains(&c.col_id))
            .collect::<Vec<_>>()
    });
    let (eval_we, max_scan, scan_ts) = (
        r_pushed.filter(|f| !expr_has_subquery(f)),
        ctx.tenant.quota.max_scan_rows as usize,
        resolve_scan_ts(ctx, tx.as_deref(), false),
    );
    let cov = match &plan {
        JoinIndexPlan::SecondaryIndex { index, .. } => {
            try_build_covering_index_map(&r_schema, index, needed.as_ref(), eval_we)
        }
        _ => None,
    };
    let (mut scanned, mut seen_epks, mut out_rows) = (0usize, HashSet::new(), Vec::new());
    for tuple in &key_tuples {
        for r in probe_inlj_tuple(
            ctx,
            tx.as_deref_mut(),
            &r_schema,
            &plan,
            tuple,
            cov.as_ref(),
            mask.as_deref(),
            Some(&mut seen_epks),
            scan_ts,
            max_scan,
            &mut scanned,
        )
        .await?
        {
            if let Some(we) = eval_we
                && !eval_predicate(we, &r, &r_scope)?
            {
                continue;
            }
            ctx.charge_mem(approx_row_bytes(&r))?;
            out_rows.push(r);
        }
    }
    Ok(Some((out_rows, r_scope, r_types)))
}
#[allow(clippy::too_many_arguments)]
async fn try_pipelined_join_limit(
    ctx: &ExecCtx<'_>,
    mut tx: Option<&mut Transaction>,
    l_rel: &TableFactor,
    r_rel: &TableFactor,
    kind: SimpleJoinKind,
    on_expr: Option<&Expr>,
    selection: Option<&Expr>,
    unique_aliases: &HashSet<String>,
    proj_refs: Option<(bool, &[&Expr])>,
    want: usize,
    ctes: &CteMap,
) -> DbResult<Option<(Vec<Row>, RowScope, Vec<DataType>, bool)>> {
    if !matches!(kind, SimpleJoinKind::Inner | SimpleJoinKind::Left) || want > 1024 {
        return Ok(None);
    }
    let (Some(on_e), Some((ls_schema, la_s, _)), Some((rs_schema, ra_s, _))) = (
        on_expr,
        resolve_base_table(ctx, tx.as_deref(), l_rel, ctes, true).await?,
        resolve_base_table(ctx, tx.as_deref(), r_rel, ctes, true).await?,
    ) else {
        return Ok(None);
    };
    let (l_scope, r_scope, l_types, r_types) = (
        table_scope(&ls_schema, la_s.as_deref()),
        table_scope(&rs_schema, ra_s.as_deref()),
        table_col_types(&ls_schema),
        table_col_types(&rs_schema),
    );
    let (lw, rw, cs) = (
        l_types.len(),
        r_types.len(),
        combine_scopes(&l_scope, &r_scope, l_types.len()),
    );
    let mut all_types = l_types.clone();
    all_types.extend(r_types.iter().cloned());
    if want == 0 {
        return Ok(Some((Vec::new(), cs, all_types, true)));
    }
    let Some(jp) = choose_inlj_plan(
        &rs_schema, &l_types, &r_types, &l_scope, &r_scope, &cs, on_e,
    ) else {
        return Ok(None);
    };
    let l_pushed = extract_pushed_join_filter(l_rel, selection, unique_aliases);
    let l_ap = choose_access_path_for(
        &ls_schema,
        Some(la_s.as_deref().unwrap_or(&ls_schema.name)),
        l_pushed.as_ref(),
    );
    if !matches!(l_ap, AccessPath::TableScan | AccessPath::PkRangeScan { .. }) {
        return Ok(None);
    }
    let (l_needed, r_needed) = (
        proj_refs.and_then(|(st, ex)| collect_referenced_col_ids(&ls_schema, ex, st)),
        proj_refs.and_then(|(st, ex)| collect_referenced_col_ids(&rs_schema, ex, st)),
    );
    let l_mask = l_needed.as_ref().map(|ids| {
        ls_schema
            .columns
            .iter()
            .map(|c| ids.contains(&c.col_id))
            .collect::<Vec<_>>()
    });
    let r_mask = r_needed.as_ref().map(|ids| {
        rs_schema
            .columns
            .iter()
            .map(|c| ids.contains(&c.col_id))
            .collect::<Vec<_>>()
    });
    let r_cov = match &jp {
        JoinIndexPlan::SecondaryIndex { index, .. } => {
            try_build_covering_index_map(&rs_schema, index, r_needed.as_ref(), None)
        }
        _ => None,
    };
    let (scan_ts, max_scan, lpfx) = (
        resolve_scan_ts(ctx, tx.as_deref(), false),
        ctx.tenant.quota.max_scan_rows as usize,
        encode_table_row_prefix(ctx.tenant.tenant_id, ls_schema.table_id),
    );
    let (mut s, mut e) = match &l_ap {
        AccessPath::PkRangeScan {
            eq_prefix,
            low,
            high,
        } => build_prefixed_range_bounds(&lpfx, eq_prefix, low, high),
        _ => (lpfx.clone(), prefix_end(&lpfx).unwrap()),
    };
    let (mut page, mut l_scanned, mut r_scanned, mut out) =
        (want.clamp(16, 64), 0usize, 0usize, Vec::with_capacity(want));
    let (l_pred, sel_pred) = (
        l_pushed
            .as_ref()
            .and_then(|p| CompiledPred::try_compile(p, &l_scope)),
        selection.and_then(|p| CompiledPred::try_compile(p, &cs)),
    );
    let pairs = jp.pairs();
    loop {
        let cap = page.min(max_scan.saturating_sub(l_scanned).saturating_add(1));
        let kvs =
            scan_range_at_ordered(ctx, tx.as_deref(), &s, &e, scan_ts, Some(cap), false).await?;
        for (k, v) in &kvs {
            l_scanned += 1;
            check_scan_limit(l_scanned, max_scan)?;
            if l_scanned & 63 == 0 {
                ctx.check_timeout()?;
            }
            let lr = decode_opt_mask(
                ctx,
                tx.as_deref(),
                &ls_schema,
                &k[lpfx.len()..],
                v,
                l_mask.as_deref(),
                BlobReadMode::At(scan_ts),
            )
            .await?;
            if !eval_opt_pred(l_pred.as_ref(), l_pushed.as_ref(), &lr, &l_scope)? {
                continue;
            }
            let (mut tuple, mut key_ok) = (Vec::with_capacity(pairs.len()), true);
            for &(li, ri) in pairs {
                match inlj_cast_key_datum(&lr[li], &rs_schema.columns[ri]) {
                    InljKeyCast::Val(d) => tuple.push(d),
                    InljKeyCast::NoMatch => {
                        key_ok = false;
                        break;
                    }
                    InljKeyCast::Unsupported => return Ok(None),
                }
            }
            let mut matched = false;
            if key_ok {
                for rr in probe_inlj_tuple(
                    ctx,
                    tx.as_deref_mut(),
                    &rs_schema,
                    &jp,
                    &tuple,
                    r_cov.as_ref(),
                    r_mask.as_deref(),
                    None,
                    scan_ts,
                    max_scan,
                    &mut r_scanned,
                )
                .await?
                {
                    let mut comb = Vec::with_capacity(lw + rw);
                    comb.extend_from_slice(&lr);
                    comb.extend(rr);
                    if !eval_predicate(on_e, &comb, &cs)? {
                        continue;
                    }
                    matched = true;
                    if eval_opt_pred(sel_pred.as_ref(), selection, &comb, &cs)? {
                        ctx.charge_mem(approx_row_bytes(&comb))?;
                        out.push(comb);
                        if out.len() >= want {
                            return Ok(Some((out, cs, all_types, true)));
                        }
                    }
                }
            }
            if !matched && kind == SimpleJoinKind::Left {
                let mut comb = Vec::with_capacity(lw + rw);
                comb.extend_from_slice(&lr);
                comb.resize(lw + rw, Datum::Null);
                if eval_opt_pred(sel_pred.as_ref(), selection, &comb, &cs)? {
                    ctx.charge_mem(approx_row_bytes(&comb))?;
                    out.push(comb);
                    if out.len() >= want {
                        return Ok(Some((out, cs, all_types, true)));
                    }
                }
            }
        }
        if kvs.len() < cap {
            return Ok(Some((out, cs, all_types, true)));
        }
        if l_scanned > 512 && out.len() < want {
            return Ok(None);
        }
        advance_ordered_page(&mut s, &mut e, &kvs.last().unwrap().0, false, &mut page);
    }
}
struct CboTableNode<'a> {
    factor: &'a TableFactor,
    table_name: String,
    schema: Arc<TableSchema>,
    scope: RowScope,
    types: Vec<DataType>,
    pushed_filter: Option<Expr>,
    est_rows: u64,
}
struct CboJoinStep {
    table_idx: usize,
    on_expr: Option<Expr>,
}
struct CboInnerJoinPlan<'a> {
    nodes: Vec<CboTableNode<'a>>,
    driving_idx: usize,
    steps: Vec<CboJoinStep>,
}
fn is_pk_ordered_ap(ap: &AccessPath) -> bool {
    matches!(
        ap,
        AccessPath::TableScan | AccessPath::PkRangeScan { .. } | AccessPath::PkPointGet { .. }
    )
}
fn is_eq_cols_pk_prefix(schema: &TableSchema, cols: &[usize]) -> bool {
    if schema.has_implicit_rowid || schema.primary_key.is_empty() || cols.is_empty() {
        return false;
    }
    let pk_idx = schema.pk_col_indices();
    cols.len() <= pk_idx.len() && cols.iter().zip(&pk_idx).all(|(a, b)| a == b)
}
async fn estimate_filtered_rows_cbo(
    ctx: &ExecCtx<'_>,
    schema: &TableSchema,
    filter: Option<&Expr>,
) -> u64 {
    let (stats, base) = table_stats_and_rows(ctx, schema).await;
    match filter {
        Some(f) if !expr_has_subquery(f) => {
            if let Some(ref st) = stats {
                ((base as f64) * estimate_filter_selectivity(schema, Some(st), None, f))
                    .round()
                    .max(1.0) as u64
            } else {
                choose_access_path_cbo(schema, None, Some(f), None, base, |_| false).est_rows
            }
        }
        _ => base,
    }
}
fn classify_join_conjunct_tables(
    expr: &Expr,
    nodes: &[CboTableNode<'_>],
    alias_map: &HashMap<String, usize>,
) -> Option<u8> {
    let mut mask = 0u8;
    visit_expressions(expr, |sub| match sub {
        Expr::CompoundIdentifier(ids) => {
            if ids.len() != 2 {
                return ControlFlow::Break(());
            }
            let Some(&ti) = alias_map.get(&ids[0].value.to_ascii_lowercase()) else {
                return ControlFlow::Break(());
            };
            if nodes[ti].schema.column_index(&ids[1].value).is_none() {
                return ControlFlow::Break(());
            }
            mask |= 1u8 << ti;
            ControlFlow::Continue(())
        }
        Expr::Identifier(id) => {
            let mut matched = None;
            for (ti, n) in nodes.iter().enumerate() {
                if n.schema.column_index(&id.value).is_some() {
                    if matched.is_some() {
                        return ControlFlow::Break(());
                    }
                    matched = Some(ti);
                }
            }
            let Some(ti) = matched else {
                return ControlFlow::Break(());
            };
            mask |= 1u8 << ti;
            ControlFlow::Continue(())
        }
        _ => ControlFlow::Continue(()),
    })
    .is_continue()
    .then_some(mask)
}
async fn try_cbo_plan_inner_joins<'a>(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    first_rel: &'a TableFactor,
    pending: &[(&'a TableFactor, SimpleJoinKind, Option<&'a Expr>)],
    selection: Option<&Expr>,
    unique_aliases: &HashSet<String>,
    cte_names_lower: &HashSet<String>,
) -> DbResult<Option<CboInnerJoinPlan<'a>>> {
    if pending.is_empty()
        || pending.len() > 6
        || pending.iter().any(|(_, k, _)| *k != SimpleJoinKind::Inner)
    {
        return Ok(None);
    }
    let (mut nodes, mut alias_map) = (
        Vec::with_capacity(1 + pending.len()),
        HashMap::with_capacity(1 + pending.len()),
    );
    for (idx, factor) in std::iter::once(first_rel)
        .chain(pending.iter().map(|(r, _, _)| *r))
        .enumerate()
    {
        let TableFactor::Table { name, alias, .. } = factor else {
            return Ok(None);
        };
        if is_info_schema_name(ctx, name).is_some() {
            return Ok(None);
        }
        let (eff_db, tn) = resolve_db_and_table(ctx.database, name)?;
        if name.0.len() == 1 && cte_names_lower.contains(&tn.to_ascii_lowercase()) {
            return Ok(None);
        }
        let alias_str = alias.as_ref().map(|a| ident_name(&a.name));
        let eff_alias = alias_str.as_deref().unwrap_or(&tn).to_ascii_lowercase();
        if !unique_aliases.contains(&eff_alias) {
            return Ok(None);
        }
        let Some(schema) = ctx
            .catalog
            .get_table_arc_at(ctx.tenant.tenant_id, &eff_db, &tn, tx, ctx.catalog_lsn(tx))
            .await?
        else {
            return Ok(None);
        };
        let (scope, types, pushed) = (
            table_scope(&schema, alias_str.as_deref()),
            schema.columns.iter().map(|c| c.data_type.clone()).collect(),
            extract_pushed_join_filter(factor, selection, unique_aliases),
        );
        let est_rows = estimate_filtered_rows_cbo(ctx, &schema, pushed.as_ref()).await;
        alias_map.insert(eff_alias, idx);
        nodes.push(CboTableNode {
            factor,
            table_name: tn,
            schema,
            scope,
            types,
            pushed_filter: pushed,
            est_rows,
        });
    }
    let mut conjuncts = Vec::new();
    for &(_, _, on_opt) in pending {
        if let Some(on_e) = on_opt {
            if expr_has_subquery(on_e) {
                return Ok(None);
            }
            let mut parts = Vec::new();
            collect_top_and_conjuncts(on_e, &mut parts);
            for p in parts {
                let Some(m) = classify_join_conjunct_tables(p, &nodes, &alias_map) else {
                    return Ok(None);
                };
                conjuncts.push((p.clone(), m));
            }
        }
    }
    let driving_idx = (0..nodes.len())
        .min_by_key(|&i| (nodes[i].est_rows, i))
        .unwrap();
    let (mut joined_mask, mut used_conj, mut cur_scope, mut cur_types, mut steps) = (
        1u8 << driving_idx,
        vec![false; conjuncts.len()],
        nodes[driving_idx].scope.clone(),
        nodes[driving_idx].types.clone(),
        Vec::with_capacity(nodes.len() - 1),
    );
    for _ in 1..nodes.len() {
        type JoinCandidate = (usize, Option<Expr>, Vec<usize>, (u8, u64, usize));
        let mut best: Option<JoinCandidate> = None;
        for (cand, cn) in nodes.iter().enumerate() {
            if (joined_mask & (1u8 << cand)) != 0 {
                continue;
            }
            let (next_mask, mut step_on, mut newly, mut connected) =
                (joined_mask | (1u8 << cand), None, Vec::new(), false);
            for (ci, (ce, cm)) in conjuncts.iter().enumerate() {
                if !used_conj[ci] && (*cm & !next_mask) == 0 {
                    if (*cm & joined_mask) != 0 && (*cm & (1u8 << cand)) != 0 {
                        connected = true;
                    }
                    newly.push(ci);
                    step_on = Some(match step_on {
                        None => ce.clone(),
                        Some(acc) => Expr::BinaryOp {
                            left: Box::new(acc),
                            op: BinaryOperator::And,
                            right: Box::new(ce.clone()),
                        },
                    });
                }
            }
            let cs = combine_scopes(&cur_scope, &cn.scope, cur_types.len());
            let (tier, est) = if connected
                && let Some(ref oe) = step_on
                && let Some(jp) = choose_inlj_plan(
                    &cn.schema, &cur_types, &cn.types, &cur_scope, &cn.scope, &cs, oe,
                ) {
                match jp {
                    JoinIndexPlan::PkPoint { .. } => (0u8, 1u64),
                    JoinIndexPlan::SecondaryIndex {
                        ref index,
                        ref pairs,
                    } if index.is_unique && pairs.len() == index.columns.len() => (0u8, 1u64),
                    _ => (1u8, (cn.est_rows / 8).max(2)),
                }
            } else if connected {
                (2u8, cn.est_rows)
            } else {
                (3u8, 1_000_000 + cn.est_rows)
            };
            let score = (tier, est, cand);
            if best.as_ref().is_none_or(|b| score < b.3) {
                best = Some((cand, step_on, newly, score));
            }
        }
        let (chosen, step_on, newly, _) = best.unwrap();
        for ci in newly {
            used_conj[ci] = true;
        }
        joined_mask |= 1u8 << chosen;
        cur_scope = combine_scopes(&cur_scope, &nodes[chosen].scope, cur_types.len());
        cur_types.extend(nodes[chosen].types.iter().cloned());
        steps.push(CboJoinStep {
            table_idx: chosen,
            on_expr: step_on,
        });
    }
    if driving_idx == 0
        && steps
            .iter()
            .enumerate()
            .all(|(i, st)| st.table_idx == i + 1)
    {
        return Ok(None);
    }
    Ok(Some(CboInnerJoinPlan {
        nodes,
        driving_idx,
        steps,
    }))
}
type OrderPushHint<'a> = (&'a [OrderByExpr], Option<usize>, HashSet<String>);
#[allow(clippy::too_many_arguments)]
async fn eval_table_with_joins(
    ctx: &ExecCtx<'_>,
    mut tx: Option<&mut Transaction>,
    item: &TableWithJoins,
    selection: Option<&Expr>,
    single: bool,
    unique_aliases: &HashSet<String>,
    lock_mode: Option<LockMode>,
    proj_refs: Option<(bool, &[&Expr])>,
    early_limit: Option<usize>,
    join_limit: Option<usize>,
    order_hint: Option<OrderPushHint<'_>>,
    ctes: &CteMap,
) -> DbResult<(Vec<Row>, RowScope, Vec<DataType>, bool, bool)> {
    let mut pending = Vec::new();
    push_joins(&mut pending, &item.joins)?;
    // Bench #07b: Try Pipelined Paged INLJ with LIMIT for 2-table INNER/LEFT joins!
    if pending.len() == 1
        && lock_mode.is_none()
        && let Some(want) = join_limit
    {
        let (r_rel, kind, on_e) = pending[0];
        if let Some((rows, scope, types, fa)) = Box::pin(try_pipelined_join_limit(
            ctx,
            tx.as_deref_mut(),
            &item.relation,
            r_rel,
            kind,
            on_e,
            selection,
            unique_aliases,
            proj_refs,
            want,
            ctes,
        ))
        .await?
        {
            return Ok((rows, scope, types, fa, false));
        }
    }
    let final_jlim = (selection.is_none()).then_some(join_limit).flatten();
    if !single && lock_mode.is_none() {
        let cte_keys: HashSet<String> = ctes.keys().cloned().collect();
        if let Some(cbo) = try_cbo_plan_inner_joins(
            ctx,
            tx.as_deref(),
            &item.relation,
            &pending,
            selection,
            unique_aliases,
            &cte_keys,
        )
        .await?
        {
            let drv = &cbo.nodes[cbo.driving_idx];
            let (mut rows, mut scope, mut types, _, _) = Box::pin(load_table_factor_ext(
                ctx,
                tx.as_deref_mut(),
                drv.factor,
                drv.pushed_filter.as_ref(),
                None,
                proj_refs,
                None,
                None,
                ctes,
            ))
            .await?;
            let (mut table_offsets, n_steps) = (vec![0usize; cbo.nodes.len()], cbo.steps.len());
            for (si, step) in cbo.steps.iter().enumerate() {
                let rn = &cbo.nodes[step.table_idx];
                table_offsets[step.table_idx] = types.len();
                let (r_rows, r_scope, r_types) = match Box::pin(try_load_join_right_fast(
                    ctx,
                    tx.as_deref_mut(),
                    rn.factor,
                    SimpleJoinKind::Inner,
                    step.on_expr.as_ref(),
                    &rows,
                    &scope,
                    &types,
                    rn.pushed_filter.as_ref(),
                    None,
                    proj_refs,
                    ctes,
                ))
                .await?
                {
                    Some(fast) => fast,
                    None => {
                        let (rr, rs, rt, _, _) = Box::pin(load_table_factor_ext(
                            ctx,
                            tx.as_deref_mut(),
                            rn.factor,
                            rn.pushed_filter.as_ref(),
                            None,
                            proj_refs,
                            None,
                            None,
                            ctes,
                        ))
                        .await?;
                        (rr, rs, rt)
                    }
                };
                let (lw, rw) = (types.len(), r_types.len());
                let cs = combine_scopes(&scope, &r_scope, lw);
                let step_lim = (si + 1 == n_steps).then_some(final_jlim).flatten();
                rows = execute_join_op(
                    ctx,
                    SimpleJoinKind::Inner,
                    rows,
                    r_rows,
                    lw,
                    rw,
                    &types,
                    &r_types,
                    &scope,
                    &r_scope,
                    &cs,
                    step.on_expr.as_ref(),
                    false,
                    false,
                    step_lim,
                )?;
                types.extend(r_types);
                scope = cs;
            }
            let (mut orig_bindings, mut orig_types, mut col_perm) = (
                Vec::with_capacity(types.len()),
                Vec::with_capacity(types.len()),
                Vec::with_capacity(types.len()),
            );
            for (ti, n) in cbo.nodes.iter().enumerate() {
                let (base_out, reord_off) = (orig_types.len(), table_offsets[ti]);
                for mut b in n.scope.bindings.iter().cloned() {
                    b.index += base_out;
                    orig_bindings.push(b);
                }
                for c in 0..n.types.len() {
                    col_perm.push(reord_off + c);
                }
                orig_types.extend(n.types.iter().cloned());
            }
            let remapped = rows
                .into_iter()
                .map(|mut r| {
                    col_perm
                        .iter()
                        .map(|&src| std::mem::replace(&mut r[src], Datum::Null))
                        .collect()
                })
                .collect();
            return Ok((
                remapped,
                RowScope {
                    bindings: orig_bindings,
                },
                orig_types,
                false,
                false,
            ));
        }
    }
    let last_right = pending.iter().rposition(|(_, k, _)| k.preserves_right());
    let first_pushed = (!single && last_right.is_none())
        .then(|| extract_pushed_join_filter(&item.relation, selection, unique_aliases))
        .flatten();
    let (mut rows, mut scope, mut types, filter_applied, order_sat) =
        Box::pin(load_table_factor_ext(
            ctx,
            tx.as_deref_mut(),
            &item.relation,
            if single {
                selection
            } else {
                first_pushed.as_ref()
            },
            lock_mode,
            proj_refs,
            early_limit,
            if single { order_hint } else { None },
            ctes,
        ))
        .await?;
    let n_pending = pending.len();
    for (j_idx, (rel, kind, on_expr)) in pending.into_iter().enumerate() {
        let r_pushed = (!kind.preserves_left() && last_right.is_none_or(|lr| lr <= j_idx))
            .then(|| extract_pushed_join_filter(rel, selection, unique_aliases))
            .flatten();
        let (r_rows, r_scope, r_types) = match Box::pin(try_load_join_right_fast(
            ctx,
            tx.as_deref_mut(),
            rel,
            kind,
            on_expr,
            &rows,
            &scope,
            &types,
            r_pushed.as_ref(),
            lock_mode,
            proj_refs,
            ctes,
        ))
        .await?
        {
            Some(fast) => fast,
            None => {
                let (rr, rs, rt, _, _) = Box::pin(load_table_factor_ext(
                    ctx,
                    tx.as_deref_mut(),
                    rel,
                    r_pushed.as_ref(),
                    lock_mode,
                    proj_refs,
                    None,
                    None,
                    ctes,
                ))
                .await?;
                (rr, rs, rt)
            }
        };
        let (lw, rw) = (types.len(), r_types.len());
        let cs = combine_scopes(&scope, &r_scope, lw);
        let step_lim = (j_idx + 1 == n_pending).then_some(final_jlim).flatten();
        rows = execute_join_op(
            ctx, kind, rows, r_rows, lw, rw, &types, &r_types, &scope, &r_scope, &cs, on_expr,
            false, false, step_lim,
        )?;
        types.extend(r_types);
        scope = cs;
    }
    Ok((
        rows,
        scope,
        types,
        filter_applied && single,
        order_sat && single,
    ))
}
#[allow(clippy::too_many_arguments)]
async fn execute_from_and_joins_ext(
    ctx: &ExecCtx<'_>,
    mut tx: Option<&mut Transaction>,
    sel: &Select,
    order_by: Option<&OrderBy>,
    lock_mode: Option<LockMode>,
    early_limit: Option<usize>,
    join_limit: Option<usize>,
    order_hint: Option<(&[OrderByExpr], Option<usize>)>,
    ctes: &CteMap,
) -> DbResult<(Vec<Row>, RowScope, Vec<DataType>, bool, bool)> {
    let (first, single) = (
        &sel.from[0],
        sel.from.len() == 1 && sel.from[0].joins.is_empty(),
    );
    let (star, refs) = collect_select_ref_exprs(sel, order_by);
    let (unique_aliases, proj_refs) = (
        if single {
            HashSet::new()
        } else {
            collect_unique_table_aliases(sel)
        },
        Some((star, refs.as_slice())),
    );
    let order_hint_shadow = if single && let Some((oe, lim)) = order_hint {
        let mut approx_bindings = Vec::new();
        if let TableFactor::Table { name, alias, .. } = &first.relation
            && let Ok((eff_db, tn)) = resolve_db_and_table(ctx.database, name)
            && let Ok(Some(s)) = ctx
                .catalog
                .get_table_arc_at(
                    ctx.tenant.tenant_id,
                    &eff_db,
                    &tn,
                    tx.as_deref(),
                    ctx.catalog_lsn(tx.as_deref()),
                )
                .await
        {
            approx_bindings =
                table_scope(&s, alias.as_ref().map(|a| ident_name(&a.name)).as_deref()).bindings;
        }
        Some((
            oe,
            lim,
            collect_shadowing_aliases(
                &sel.projection,
                &RowScope {
                    bindings: approx_bindings,
                },
            ),
        ))
    } else {
        None
    };
    let (mut rows, mut scope, mut types, filter_applied, order_sat) =
        Box::pin(eval_table_with_joins(
            ctx,
            tx.as_deref_mut(),
            first,
            sel.selection.as_ref(),
            single,
            &unique_aliases,
            lock_mode,
            proj_refs,
            early_limit,
            join_limit,
            order_hint_shadow,
            ctes,
        ))
        .await?;
    for extra in sel.from.iter().skip(1) {
        let (r_rows, r_scope, r_types, _, _) = Box::pin(eval_table_with_joins(
            ctx,
            tx.as_deref_mut(),
            extra,
            sel.selection.as_ref(),
            false,
            &unique_aliases,
            lock_mode,
            proj_refs,
            None,
            None,
            None,
            ctes,
        ))
        .await?;
        let (lw, rw) = (types.len(), r_types.len());
        let cs = combine_scopes(&scope, &r_scope, lw);
        rows = execute_join_op(
            ctx,
            SimpleJoinKind::Inner,
            rows,
            r_rows,
            lw,
            rw,
            &types,
            &r_types,
            &scope,
            &r_scope,
            &cs,
            None,
            false,
            false,
            None,
        )?;
        types.extend(r_types);
        scope = cs;
    }
    Ok((
        rows,
        scope,
        types,
        filter_applied && single,
        order_sat && single,
    ))
}
/// Bench #02: Generalized equi-join side supporting BOTH column indices and arbitrary single-side expressions (e.g. `ja.k + 0 = jb.k`).
#[derive(Clone, Copy)]
enum JoinKeySide<'a> {
    Col(usize),
    Expr(&'a Expr),
}
type JoinEq<'a> = (JoinKeySide<'a>, JoinKeySide<'a>, Collation);
fn expr_resolves_only_in(expr: &Expr, target: &RowScope, cs: &RowScope) -> bool {
    if !is_deterministic_expr(expr) || expr_has_subquery(expr) {
        return false;
    }
    let mut has_ref = false;
    visit_expressions(expr, |sub| match sub {
        Expr::CompoundIdentifier(ids) if ids.len() >= 2 => {
            let (t, c) = (&ids[ids.len() - 2].value, &ids[ids.len() - 1].value);
            if cs.resolve(Some(t), c).is_ok() && target.resolve(Some(t), c).is_ok() {
                has_ref = true;
                ControlFlow::Continue(())
            } else {
                ControlFlow::Break(())
            }
        }
        Expr::Identifier(id) => {
            if cs.resolve(None, &id.value).is_ok() && target.resolve(None, &id.value).is_ok() {
                has_ref = true;
                ControlFlow::Continue(())
            } else {
                ControlFlow::Break(())
            }
        }
        _ => ControlFlow::Continue(()),
    })
    .is_continue()
        && has_ref
}
#[allow(clippy::too_many_arguments)]
fn split_join_equi<'a>(
    expr: &'a Expr,
    ltypes: &[DataType],
    rtypes: &[DataType],
    ls: &RowScope,
    rs: &RowScope,
    cs: &RowScope,
    eqs: &mut Vec<JoinEq<'a>>,
    rest: &mut Vec<&'a Expr>,
) {
    match expr {
        Expr::Nested(i) => split_join_equi(i, ltypes, rtypes, ls, rs, cs, eqs, rest),
        Expr::BinaryOp {
            left,
            op: BinaryOperator::And,
            right,
        } => {
            split_join_equi(left, ltypes, rtypes, ls, rs, cs, eqs, rest);
            split_join_equi(right, ltypes, rtypes, ls, rs, cs, eqs, rest);
        }
        Expr::BinaryOp {
            left,
            op: BinaryOperator::Eq,
            right,
        } => {
            if matches!(left.as_ref(), Expr::Identifier(id) if cs.resolve(None, &id.value).is_err())
                || matches!(right.as_ref(), Expr::Identifier(id) if cs.resolve(None, &id.value).is_err())
            {
                rest.push(expr);
                return;
            }
            let col = combine_collation_info(
                expr_collation_info(left, cs),
                expr_collation_info(right, cs),
            )
            .0;
            if let Some((li, ri)) = try_resolve_col(left, ls)
                .zip(try_resolve_col(right, rs))
                .or_else(|| try_resolve_col(right, ls).zip(try_resolve_col(left, rs)))
            {
                if ltypes.get(li) != Some(&DataType::Json)
                    && rtypes.get(ri) != Some(&DataType::Json)
                {
                    eqs.push((JoinKeySide::Col(li), JoinKeySide::Col(ri), col));
                    return;
                }
            } else if expr_resolves_only_in(left, ls, cs) && expr_resolves_only_in(right, rs, cs) {
                eqs.push((JoinKeySide::Expr(left), JoinKeySide::Expr(right), col));
                return;
            } else if expr_resolves_only_in(right, ls, cs) && expr_resolves_only_in(left, rs, cs) {
                eqs.push((JoinKeySide::Expr(right), JoinKeySide::Expr(left), col));
                return;
            }
            rest.push(expr);
        }
        other => rest.push(other),
    }
}
#[derive(PartialEq, Eq, Hash)]
enum JoinKey {
    One(EqKey),
    Multi(Vec<EqKey>),
}
impl JoinKey {
    #[inline]
    fn cmp_key(&self, o: &Self) -> Ordering {
        match (self, o) {
            (Self::One(a), Self::One(b)) => a.cmp_key(b),
            (Self::Multi(a), Self::Multi(b)) => {
                for (x, y) in a.iter().zip(b.iter()) {
                    let c = x.cmp_key(y);
                    if c != Ordering::Equal {
                        return c;
                    }
                }
                a.len().cmp(&b.len())
            }
            _ => Ordering::Equal,
        }
    }
}
/// Evaluates join keys for all rows of one side in O(N), tracking whether JSON or Bytes/String types appear (BUG-31/BUG-34).
enum ExtractedJoinKeys {
    Ok {
        keys: Vec<Option<JoinKey>>,
        has_bytes: bool,
        has_str: bool,
    },
    FallbackNlj,
}
fn extract_side_join_keys(
    ctx: &ExecCtx<'_>,
    rows: &[Row],
    eqs: &[JoinEq<'_>],
    is_left: bool,
    scope: &RowScope,
    has_rest: bool,
) -> DbResult<ExtractedJoinKeys> {
    let (mut keys, mut has_bytes, mut has_str) = (Vec::with_capacity(rows.len()), false, false);
    for (ri, r) in rows.iter().enumerate() {
        if ri & 255 == 0 {
            ctx.check_timeout()?;
        }
        let (mut multi, mut one, mut has_null) = (
            if eqs.len() > 1 {
                Vec::with_capacity(eqs.len())
            } else {
                Vec::new()
            },
            None,
            false,
        );
        for &(ls, rs, col) in eqs {
            let val_cow = match if is_left { ls } else { rs } {
                JoinKeySide::Col(ci) => Cow::Borrowed(&r[ci]),
                JoinKeySide::Expr(e) => match eval_expr(e, r, scope) {
                    Ok(v) => Cow::Owned(v),
                    Err(_) if has_rest || eqs.len() > 1 => {
                        return Ok(ExtractedJoinKeys::FallbackNlj);
                    }
                    Err(e) => return Err(e),
                },
            };
            let v = val_cow.as_ref();
            if matches!(v, Datum::Jsonb(_)) {
                return Ok(ExtractedJoinKeys::FallbackNlj);
            }
            if matches!(v, Datum::Bytes(_)) {
                has_bytes = true;
            } else if matches!(v, Datum::String(_) | Datum::Enum(_, _)) {
                has_str = true;
            }
            if v.is_null() {
                has_null = true;
                break;
            }
            let ek = EqKey::from_datum(v, col);
            if eqs.len() == 1 {
                one = Some(ek);
            } else {
                multi.push(ek);
            }
        }
        keys.push(if has_null {
            None
        } else if eqs.len() == 1 {
            one.map(JoinKey::One)
        } else {
            Some(JoinKey::Multi(multi))
        });
    }
    Ok(ExtractedJoinKeys::Ok {
        keys,
        has_bytes,
        has_str,
    })
}
#[inline]
#[allow(clippy::too_many_arguments)]
fn try_push_join_pair(
    ctx: &ExecCtx<'_>,
    out: &mut Vec<Row>,
    lr: &[Datum],
    rr: &[Datum],
    lw: usize,
    rw: usize,
    rest: &[&Expr],
    cs: &RowScope,
) -> DbResult<bool> {
    let mut c = Vec::with_capacity(lw + rw);
    c.extend_from_slice(lr);
    c.extend_from_slice(rr);
    for r in rest {
        if !eval_predicate(r, &c, cs)? {
            return Ok(false);
        }
    }
    ctx.charge_mem(approx_row_bytes(&c))?;
    out.push(c);
    Ok(true)
}
#[inline]
fn push_left_null_pad(
    ctx: &ExecCtx<'_>,
    out: &mut Vec<Row>,
    lr: &[Datum],
    lw: usize,
    rw: usize,
) -> DbResult<()> {
    let mut c = Vec::with_capacity(lw + rw);
    c.extend_from_slice(lr);
    c.resize(lw + rw, Datum::Null);
    ctx.charge_mem(approx_row_bytes(&c))?;
    out.push(c);
    Ok(())
}
#[inline]
fn push_right_null_pad(
    ctx: &ExecCtx<'_>,
    out: &mut Vec<Row>,
    rr: &[Datum],
    lw: usize,
) -> DbResult<()> {
    let mut c = vec![Datum::Null; lw];
    c.extend_from_slice(rr);
    ctx.charge_mem(approx_row_bytes(&c))?;
    out.push(c);
    Ok(())
}
#[allow(clippy::too_many_arguments)]
fn execute_merge_join(
    ctx: &ExecCtx<'_>,
    kind: SimpleJoinKind,
    lrows: Vec<Row>,
    rrows: Vec<Row>,
    lkeys: Vec<Option<JoinKey>>,
    rkeys: Vec<Option<JoinKey>>,
    lw: usize,
    rw: usize,
    rest: &[&Expr],
    cs: &RowScope,
    left_sorted: bool,
    right_sorted: bool,
    join_limit: Option<usize>,
) -> DbResult<Vec<Row>> {
    let split = |ks: Vec<Option<JoinKey>>| {
        let (mut v, mut n) = (Vec::with_capacity(ks.len()), Vec::new());
        for (i, k) in ks.into_iter().enumerate() {
            match k {
                Some(k) => v.push((k, i)),
                None => n.push(i),
            }
        }
        (v, n)
    };
    let ((mut lv, ln), (mut rv, rn)) = (split(lkeys), split(rkeys));
    ctx.charge_mem(((lv.len() + rv.len()) as u64) * 48)?;
    if !left_sorted || !lv.is_sorted_by(|a, b| a.0.cmp_key(&b.0) != Ordering::Greater) {
        lv.sort_by(|a, b| a.0.cmp_key(&b.0));
    }
    if !right_sorted || !rv.is_sorted_by(|a, b| a.0.cmp_key(&b.0) != Ordering::Greater) {
        rv.sort_by(|a, b| a.0.cmp_key(&b.0));
    }
    let (mut out, mut li, mut ri, mut steps) = (Vec::new(), 0usize, 0usize, 0usize);
    let hit_lim = |o: &[Row]| join_limit.is_some_and(|l| o.len() >= l);
    while li < lv.len() && ri < rv.len() {
        if hit_lim(&out) {
            return Ok(out);
        }
        steps += 1;
        if steps & 255 == 0 {
            ctx.check_timeout()?;
        }
        match lv[li].0.cmp_key(&rv[ri].0) {
            Ordering::Less => {
                if kind.preserves_left() {
                    push_left_null_pad(ctx, &mut out, &lrows[lv[li].1], lw, rw)?;
                }
                li += 1;
            }
            Ordering::Greater => {
                if kind.preserves_right() {
                    push_right_null_pad(ctx, &mut out, &rrows[rv[ri].1], lw)?;
                }
                ri += 1;
            }
            Ordering::Equal => {
                let mut l_end = li + 1;
                while l_end < lv.len() && lv[l_end].0.cmp_key(&lv[li].0) == Ordering::Equal {
                    l_end += 1;
                }
                let mut r_end = ri + 1;
                while r_end < rv.len() && rv[r_end].0.cmp_key(&rv[ri].0) == Ordering::Equal {
                    r_end += 1;
                }
                let mut r_matched = if kind.preserves_right() {
                    vec![false; r_end - ri]
                } else {
                    Vec::new()
                };
                for l_pos in li..l_end {
                    let (lr, mut lm) = (&lrows[lv[l_pos].1], false);
                    for r_pos in ri..r_end {
                        if (r_pos - ri) & 255 == 0 {
                            ctx.check_timeout()?;
                        }
                        if try_push_join_pair(
                            ctx,
                            &mut out,
                            lr,
                            &rrows[rv[r_pos].1],
                            lw,
                            rw,
                            rest,
                            cs,
                        )? {
                            lm = true;
                            if kind.preserves_right() {
                                r_matched[r_pos - ri] = true;
                            }
                            if hit_lim(&out) {
                                return Ok(out);
                            }
                        }
                    }
                    if !lm && kind.preserves_left() {
                        push_left_null_pad(ctx, &mut out, lr, lw, rw)?;
                        if hit_lim(&out) {
                            return Ok(out);
                        }
                    }
                }
                if kind.preserves_right() {
                    for (off, &m) in r_matched.iter().enumerate() {
                        if !m {
                            push_right_null_pad(ctx, &mut out, &rrows[rv[ri + off].1], lw)?;
                            if hit_lim(&out) {
                                return Ok(out);
                            }
                        }
                    }
                }
                li = l_end;
                ri = r_end;
            }
        }
    }
    if kind.preserves_left() {
        for &(_, idx) in &lv[li..] {
            if hit_lim(&out) {
                return Ok(out);
            }
            push_left_null_pad(ctx, &mut out, &lrows[idx], lw, rw)?;
        }
        for idx in ln {
            if hit_lim(&out) {
                return Ok(out);
            }
            push_left_null_pad(ctx, &mut out, &lrows[idx], lw, rw)?;
        }
    }
    if kind.preserves_right() {
        for &(_, idx) in &rv[ri..] {
            if hit_lim(&out) {
                return Ok(out);
            }
            push_right_null_pad(ctx, &mut out, &rrows[idx], lw)?;
        }
        for idx in rn {
            if hit_lim(&out) {
                return Ok(out);
            }
            push_right_null_pad(ctx, &mut out, &rrows[idx], lw)?;
        }
    }
    Ok(out)
}
#[allow(clippy::too_many_arguments)]
fn execute_join_op(
    ctx: &ExecCtx<'_>,
    kind: SimpleJoinKind,
    lrows: Vec<Row>,
    rrows: Vec<Row>,
    lw: usize,
    rw: usize,
    ltypes: &[DataType],
    rtypes: &[DataType],
    ls: &RowScope,
    rs: &RowScope,
    cs: &RowScope,
    on: Option<&Expr>,
    left_sorted: bool,
    right_sorted: bool,
    join_limit: Option<usize>,
) -> DbResult<Vec<Row>> {
    if join_limit == Some(0) {
        return Ok(Vec::new());
    }
    let hit_lim = |o: &[Row]| join_limit.is_some_and(|l| o.len() >= l);
    // Fast empty-side handling (preserves exact NLJ semantics: ON is never evaluated when either side is empty!)
    if lrows.is_empty() || rrows.is_empty() {
        let mut out = Vec::new();
        if kind.preserves_left() && rrows.is_empty() {
            for lr in &lrows {
                if hit_lim(&out) {
                    break;
                }
                push_left_null_pad(ctx, &mut out, lr, lw, rw)?;
            }
        }
        if kind.preserves_right() && lrows.is_empty() {
            for rr in &rrows {
                if hit_lim(&out) {
                    break;
                }
                push_right_null_pad(ctx, &mut out, rr, lw)?;
            }
        }
        return Ok(out);
    }
    if let Some(on_e) = on {
        let (mut eqs, mut rest) = (Vec::new(), Vec::new());
        split_join_equi(on_e, ltypes, rtypes, ls, rs, cs, &mut eqs, &mut rest);
        if !eqs.is_empty()
            && let ExtractedJoinKeys::Ok {
                keys: lkeys,
                has_bytes: lb,
                has_str: ls_str,
            } = extract_side_join_keys(ctx, &lrows, &eqs, true, ls, !rest.is_empty())?
            && let ExtractedJoinKeys::Ok {
                keys: rkeys,
                has_bytes: rb,
                has_str: rs_str,
            } = extract_side_join_keys(ctx, &rrows, &eqs, false, rs, !rest.is_empty())?
            && !((lb && rs_str) || (rb && ls_str))
        {
            let is_sorted_ks = |ks: &[Option<JoinKey>]| {
                let mut p: Option<&JoinKey> = None;
                for k in ks.iter().flatten() {
                    if let Some(prev) = p
                        && prev.cmp_key(k) == Ordering::Greater
                    {
                        return false;
                    }
                    p = Some(k);
                }
                true
            };
            let l_sorted = left_sorted || (lrows.len() >= 16 && is_sorted_ks(&lkeys));
            let r_sorted = right_sorted || (rrows.len() >= 16 && is_sorted_ks(&rkeys));
            let phys = choose_physical_join(
                true,
                false,
                false,
                kind == SimpleJoinKind::Inner,
                lrows.len() as u64,
                rrows.len() as u64,
                l_sorted,
                r_sorted,
                false,
                (ctx.tenant.quota.max_query_memory_bytes / 128).max(64),
            );
            if let PhysicalJoinKind::MergeJoin {
                left_sorted: lsf,
                right_sorted: rsf,
            } = phys
            {
                return execute_merge_join(
                    ctx, kind, lrows, rrows, lkeys, rkeys, lw, rw, &rest, cs, lsf, rsf, join_limit,
                );
            }
            let build_ht = |keys: Vec<Option<JoinKey>>| -> DbResult<HashMap<JoinKey, Vec<usize>>> {
                let mut ht: HashMap<JoinKey, Vec<usize>> = HashMap::with_capacity(keys.len());
                for (i, k) in keys.into_iter().enumerate() {
                    if i & 255 == 0 {
                        ctx.check_timeout()?;
                    }
                    if let Some(k) = k {
                        ctx.charge_mem(64)?;
                        ht.entry(k).or_default().push(i);
                    }
                }
                Ok(ht)
            };
            let mut out = Vec::new();
            if kind == SimpleJoinKind::Inner && lrows.len() < rrows.len() {
                let ht = build_ht(lkeys)?;
                for (ridx, k) in rkeys.into_iter().enumerate() {
                    if ridx & 255 == 0 {
                        ctx.check_timeout()?;
                    }
                    if let Some(k) = k
                        && let Some(ms) = ht.get(&k)
                    {
                        for (mi, &lidx) in ms.iter().enumerate() {
                            if mi & 255 == 0 {
                                ctx.check_timeout()?;
                            }
                            if try_push_join_pair(
                                ctx,
                                &mut out,
                                &lrows[lidx],
                                &rrows[ridx],
                                lw,
                                rw,
                                &rest,
                                cs,
                            )? && hit_lim(&out)
                            {
                                return Ok(out);
                            }
                        }
                    }
                }
            } else {
                let (ht, mut rmatched) = (
                    build_ht(rkeys)?,
                    if kind.preserves_right() {
                        vec![false; rrows.len()]
                    } else {
                        Vec::new()
                    },
                );
                for (lidx, k) in lkeys.into_iter().enumerate() {
                    if lidx & 255 == 0 {
                        ctx.check_timeout()?;
                    }
                    let (lr, mut lm) = (&lrows[lidx], false);
                    if let Some(k) = k
                        && let Some(ms) = ht.get(&k)
                    {
                        for (mi, &ridx) in ms.iter().enumerate() {
                            if mi & 255 == 0 {
                                ctx.check_timeout()?;
                            }
                            if try_push_join_pair(
                                ctx,
                                &mut out,
                                lr,
                                &rrows[ridx],
                                lw,
                                rw,
                                &rest,
                                cs,
                            )? {
                                lm = true;
                                if kind.preserves_right() {
                                    rmatched[ridx] = true;
                                }
                                if hit_lim(&out) {
                                    return Ok(out);
                                }
                            }
                        }
                    }
                    if !lm && kind.preserves_left() {
                        push_left_null_pad(ctx, &mut out, lr, lw, rw)?;
                        if hit_lim(&out) {
                            return Ok(out);
                        }
                    }
                }
                if kind.preserves_right() {
                    for (ridx, rr) in rrows.iter().enumerate() {
                        if !rmatched[ridx] {
                            push_right_null_pad(ctx, &mut out, rr, lw)?;
                            if hit_lim(&out) {
                                return Ok(out);
                            }
                        }
                    }
                }
            }
            return Ok(out);
        }
    }
    let (mut out, mut rmatched, on_slice) = (
        Vec::new(),
        vec![false; rrows.len()],
        on.into_iter().collect::<Vec<_>>(),
    );
    for (lidx, lr) in lrows.iter().enumerate() {
        if lidx & 63 == 0 {
            ctx.check_timeout()?;
        }
        let mut lm = false;
        for (ri, rr) in rrows.iter().enumerate() {
            if ri & 255 == 0 {
                ctx.check_timeout()?;
            }
            if try_push_join_pair(ctx, &mut out, lr, rr, lw, rw, &on_slice, cs)? {
                lm = true;
                rmatched[ri] = true;
                if hit_lim(&out) {
                    return Ok(out);
                }
            }
        }
        if !lm && kind.preserves_left() {
            push_left_null_pad(ctx, &mut out, lr, lw, rw)?;
            if hit_lim(&out) {
                return Ok(out);
            }
        }
    }
    if kind.preserves_right() {
        for (ri, rr) in rrows.iter().enumerate() {
            if !rmatched[ri] {
                push_right_null_pad(ctx, &mut out, rr, lw)?;
                if hit_lim(&out) {
                    return Ok(out);
                }
            }
        }
    }
    Ok(out)
}
struct CoveringIndexMap {
    idx_to_col: Vec<Option<usize>>,
    pk_to_col: Vec<Option<usize>>,
    needs_pk: bool,
}
fn is_covering_lossless_col(col: &ColumnDef) -> bool {
    !col.generated.as_ref().is_some_and(|g| !g.stored)
        && match &col.data_type {
            DataType::TinyInt
            | DataType::SmallInt
            | DataType::Int
            | DataType::BigInt
            | DataType::UnsignedBigInt
            | DataType::Boolean
            | DataType::Date
            | DataType::DateTime
            | DataType::Timestamp
            | DataType::TimestampFsp(_) => true,
            DataType::Varchar(_) | DataType::Text => !col.collation.normalizes_keys(),
            _ => false,
        }
}
fn try_build_covering_index_map(
    schema: &TableSchema,
    index: &IndexDef,
    needed: Option<&HashSet<u16>>,
    filter: Option<&Expr>,
) -> Option<CoveringIndexMap> {
    if !matches!(index.kind, IndexKind::BTree) {
        return None;
    }
    let all_vis = || {
        schema
            .columns
            .iter()
            .filter(|c| !(schema.has_implicit_rowid && c.name == "_rowid"))
            .map(|c| c.col_id)
    };
    let mut req_ids: HashSet<u16> = match needed {
        Some(ids) => ids.clone(),
        None => all_vis().collect(),
    };
    if let Some(f) = filter {
        match collect_referenced_col_ids(schema, &[f], false) {
            Some(f_ids) => req_ids.extend(f_ids),
            None => req_ids.extend(all_vis()),
        }
    }
    let (mut covered, mut idx_to_col, mut pk_to_col, mut needs_pk) = (
        HashSet::new(),
        Vec::with_capacity(index.columns.len()),
        Vec::new(),
        false,
    );
    for cn in &index.columns {
        let ci = schema.column_index(cn)?;
        let col = &schema.columns[ci];
        let stores_original = !index.is_unique
            && index.columns.len() > 1
            && col.collation == Collation::MysqlBin
            && matches!(col.data_type, DataType::Varchar(_) | DataType::Text)
            && !col.generated.as_ref().is_some_and(|g| !g.stored);
        if req_ids.contains(&col.col_id) && (is_covering_lossless_col(col) || stores_original) {
            covered.insert(ci);
            idx_to_col.push(Some(ci));
        } else {
            idx_to_col.push(None);
        }
    }
    // PERF-23: also cover PK-less tables by decoding `_rowid` directly from the index key PK suffix.
    for pkn in &schema.primary_key {
        let ci = schema.column_index(pkn)?;
        let col = &schema.columns[ci];
        if req_ids.contains(&col.col_id) && !covered.contains(&ci) && is_covering_lossless_col(col)
        {
            covered.insert(ci);
            pk_to_col.push(Some(ci));
            needs_pk = true;
        } else {
            pk_to_col.push(None);
        }
    }
    for &cid in &req_ids {
        if !covered.contains(&schema.columns.iter().position(|c| c.col_id == cid)?) {
            return None;
        }
    }
    Some(CoveringIndexMap {
        idx_to_col,
        pk_to_col,
        needs_pk,
    })
}
fn decode_covering_index_row(
    schema: &TableSchema,
    index: &IndexDef,
    pfx_len: usize,
    k: &[u8],
    v: &[u8],
    map: &CoveringIndexMap,
) -> DbResult<Row> {
    let mut row = vec![Datum::Null; schema.columns.len()];
    let mut rem = k
        .get(pfx_len..)
        .ok_or_else(|| DbError::Corruption("short index key".into()))?;
    for &slot in &map.idx_to_col {
        let (d, next) = decode_datum_memcomparable(rem)?;
        rem = next;
        if let Some(ci) = slot {
            row[ci] = d;
        }
    }
    if !index.is_unique && index.columns.len() > 1 {
        let mut originals = v;
        while !originals.is_empty() {
            let (slot, bytes) = originals
                .split_first_chunk::<4>()
                .ok_or_else(|| DbError::Corruption("short composite index payload".into()))?;
            let ci = map
                .idx_to_col
                .get(u32::from_be_bytes(*slot) as usize)
                .ok_or_else(|| DbError::Corruption("invalid composite index slot".into()))?;
            let (original, next) = decode_datum_memcomparable(bytes)?;
            if let Some(ci) = ci {
                row[*ci] = original;
            }
            originals = next;
        }
    }
    if map.needs_pk {
        let mut pk_rem: &[u8] = if index.is_unique { v } else { rem };
        for &slot in &map.pk_to_col {
            let (d, next) = decode_datum_memcomparable(pk_rem)?;
            pk_rem = next;
            if let Some(ci) = slot {
                row[ci] = d;
            }
        }
    }
    Ok(row)
}
fn extract_btree_epk(
    index: &IndexDef,
    pfx_len: usize,
    ncols: usize,
    k: &Bytes,
    v: &Bytes,
) -> Option<Bytes> {
    if index.is_unique {
        return Some(v.clone());
    }
    let mut rem = k.get(pfx_len..)?;
    for _ in 0..ncols {
        rem = decode_datum_memcomparable(rem).ok()?.1;
    }
    Some(k.slice(k.len() - rem.len()..))
}
#[allow(clippy::too_many_arguments)]
async fn decode_btree_index_row(
    ctx: &ExecCtx<'_>,
    mut tx: Option<&mut Transaction>,
    schema: &TableSchema,
    index: &IndexDef,
    pfx_len: usize,
    ncols: usize,
    k: &Bytes,
    v: &Bytes,
    cov_map: Option<&CoveringIndexMap>,
    mask: Option<&[bool]>,
    mut seen_epks: Option<&mut HashSet<Bytes>>,
) -> DbResult<Option<Row>> {
    if let Some(cmap) = cov_map {
        return Ok(Some(decode_covering_index_row(
            schema, index, pfx_len, k, v, cmap,
        )?));
    }
    let Some(epk) = extract_btree_epk(index, pfx_len, ncols, k, v) else {
        return Ok(None);
    };
    if let Some(seen) = seen_epks.as_mut()
        && !seen.insert(epk.clone())
    {
        return Ok(None);
    }
    let Some(rv) = read_row_key(
        ctx,
        tx.as_deref_mut(),
        encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, schema.table_id, &epk),
        None,
    )
    .await?
    else {
        return Ok(None);
    };
    Ok(Some(
        decode_opt_mask(ctx, tx.as_deref(), schema, &epk, &rv, mask, false).await?,
    ))
}
fn extract_uniform_order_cols(
    schema: &TableSchema,
    scope: &RowScope,
    order_exprs: &[OrderByExpr],
    shadowed: &HashSet<String>,
) -> Option<(Vec<usize>, bool)> {
    if order_exprs.is_empty() {
        return None;
    }
    let asc = !matches!(order_exprs[0].options.sort, Some(OrderBySort::Desc));
    let mut cols = Vec::with_capacity(order_exprs.len());
    for o in order_exprs {
        if (!matches!(o.options.sort, Some(OrderBySort::Desc))) != asc {
            return None;
        }
        if let Expr::Identifier(id) = &o.expr
            && shadowed.contains(&id.value.to_ascii_lowercase())
        {
            return None;
        }
        let ci = try_resolve_col(&o.expr, scope)?;
        let col = schema.columns.get(ci)?;
        if matches!(col.data_type, DataType::Json | DataType::Enum(_))
            || explicit_collation_conflicts(&o.expr, col.collation)
            || (col.nullable && o.options.nulls_first.unwrap_or(asc) != asc)
        {
            return None;
        }
        cols.push(ci);
    }
    Some((cols, !asc))
}
fn access_path_satisfies_order(
    schema: &TableSchema,
    ap: &AccessPath,
    order_cols: &[usize],
) -> bool {
    let (key_cols, eq_len) = match ap {
        AccessPath::PkPointGet { .. } => return true,
        AccessPath::TableScan if !schema.has_implicit_rowid && !schema.primary_key.is_empty() => {
            (schema.pk_col_indices(), 0)
        }
        AccessPath::PkRangeScan { eq_prefix, .. }
            if !schema.has_implicit_rowid && !schema.primary_key.is_empty() =>
        {
            (schema.pk_col_indices(), eq_prefix.len())
        }
        AccessPath::IndexScan {
            index, eq_prefix, ..
        } if matches!(index.kind, IndexKind::BTree) => {
            let mut kc: Vec<usize> = index
                .columns
                .iter()
                .filter_map(|c| schema.column_index(c))
                .collect();
            if kc.len() != index.columns.len() {
                return false;
            }
            if !index.is_unique && !schema.has_implicit_rowid {
                for pk_i in schema.pk_col_indices() {
                    if !kc.contains(&pk_i) {
                        kc.push(pk_i);
                    }
                }
            }
            (kc, eq_prefix.len())
        }
        _ => return false,
    };
    let pinned_end = eq_len.min(key_cols.len());
    let (pinned, mut cursor) = (&key_cols[..pinned_end], pinned_end);
    for &oc in order_cols {
        if pinned.contains(&oc) {
            continue;
        }
        if key_cols.get(cursor) == Some(&oc) {
            cursor += 1;
        } else {
            return false;
        }
    }
    true
}
fn choose_ordered_access_path_with_base(
    schema: &TableSchema,
    scope: &RowScope,
    base_ap: AccessPath,
    order_exprs: Option<&[OrderByExpr]>,
    shadowed: &HashSet<String>,
    has_limit: bool,
) -> (AccessPath, bool, bool) {
    let Some((order_cols, reverse)) =
        order_exprs.and_then(|oe| extract_uniform_order_cols(schema, scope, oe, shadowed))
    else {
        return (base_ap, false, false);
    };
    if access_path_satisfies_order(schema, &base_ap, &order_cols) {
        return (base_ap, reverse, true);
    }
    if has_limit && matches!(base_ap, AccessPath::TableScan) {
        for idx in schema.indexes.iter().filter(|i| {
            i.state == IndexState::Ready
                && matches!(i.kind, IndexKind::BTree)
                && unique_btree_null_complete(schema, i, 0)
        }) {
            let cand = AccessPath::IndexScan {
                index: idx.clone(),
                eq_prefix: Vec::new(),
                low: RangeBound::Unbounded,
                high: RangeBound::Unbounded,
            };
            if access_path_satisfies_order(schema, &cand, &order_cols) {
                return (cand, reverse, true);
            }
        }
    }
    (base_ap, false, false)
}
#[allow(clippy::too_many_arguments)]
async fn load_table_factor_ext(
    ctx: &ExecCtx<'_>,
    mut tx: Option<&mut Transaction>,
    factor: &TableFactor,
    filter: Option<&Expr>,
    lock_mode: Option<LockMode>,
    pruning: Option<(bool, &[&Expr])>,
    early_limit: Option<usize>,
    order_hint: Option<OrderPushHint<'_>>,
    ctes: &CteMap,
) -> DbResult<(Vec<Row>, RowScope, Vec<DataType>, bool, bool)> {
    match factor {
        TableFactor::Table { name, alias, .. } => {
            let alias_name = alias.as_ref().map(|a| ident_name(&a.name));
            if let Some(info_tbl) = is_info_schema_name(ctx, name) {
                let (rows, scope, types) = load_information_schema_table(
                    ctx,
                    tx.as_deref(),
                    &info_tbl,
                    alias_name.as_deref(),
                )
                .await?;
                return Ok((rows, scope, types, false, false));
            }
            let (eff_db, tn) = resolve_db_and_table(ctx.database, name)?;
            if name.0.len() == 1
                && let Some(entry) = ctes.get(&tn.to_ascii_lowercase())
            {
                let (cols, col_collations, cte_rows) = entry.as_ref();
                let pairs: Vec<_> = cols
                    .iter()
                    .zip(col_collations)
                    .map(|(c, &col)| (c.name.clone(), col))
                    .collect();
                return Ok((
                    cte_rows.clone(),
                    RowScope::from_names_with_collations(Some(alias_name.unwrap_or(tn)), &pairs),
                    vec![DataType::Text; pairs.len()],
                    false,
                    false,
                ));
            }
            let table_opt = if lock_mode.is_some() {
                let t = tx.as_deref_mut().ok_or(DbError::ReadOnly)?;
                if t.read_only {
                    return Err(DbError::ReadOnly);
                }
                ctx.catalog
                    .get_table_for_dml(ctx.tenant.tenant_id, &eff_db, &tn, t, ctx.lock_mgr)
                    .await?
            } else {
                ctx.catalog
                    .get_table_arc_at(
                        ctx.tenant.tenant_id,
                        &eff_db,
                        &tn,
                        tx.as_deref(),
                        ctx.catalog_lsn(tx.as_deref()),
                    )
                    .await?
            };
            if let Some(s) = table_opt {
                ctx.tenant
                    .check_privilege(&eff_db, Some(&s.name), Privilege::Select)?;
                let (eff_rel, scope, types) = (
                    alias_name.as_deref().unwrap_or(&s.name),
                    table_scope(&s, alias_name.as_deref()),
                    s.columns.iter().map(|c| c.data_type.clone()).collect(),
                );
                let (needed, filter_applied) = (
                    pruning.and_then(|(st, ex)| collect_referenced_col_ids(&s, ex, st)),
                    filter.is_some_and(|f| !expr_has_subquery(f)),
                );
                let cbo_ap =
                    cbo_access_path_for_table(ctx, &s, Some(eff_rel), filter, needed.as_ref())
                        .await
                        .path;
                let (ap, rev, osat, eff_lim) = if let Some((oe, lim_cap, ref shadow)) = order_hint
                    && (filter.is_none() || filter_applied)
                {
                    let (ca, r, sat) = choose_ordered_access_path_with_base(
                        &s,
                        &scope,
                        cbo_ap,
                        Some(oe),
                        shadow,
                        lim_cap.is_some(),
                    );
                    (ca, r, sat, if sat { lim_cap } else { early_limit })
                } else {
                    (cbo_ap, false, false, early_limit)
                };
                let rows = Box::pin(scan_rows_by_access_path_ordered(
                    ctx,
                    tx,
                    &s,
                    &ap,
                    lock_mode,
                    needed.as_ref(),
                    &scope,
                    filter,
                    eff_lim,
                    rev,
                ))
                .await?;
                return Ok((rows, scope, types, filter_applied, osat));
            }
            if let Some(view) = ctx
                .catalog
                .get_view_at(
                    ctx.tenant.tenant_id,
                    &eff_db,
                    &tn,
                    tx.as_deref(),
                    ctx.catalog_lsn(tx.as_deref()),
                )
                .await?
            {
                ctx.tenant
                    .check_privilege(&eff_db, Some(&view.name), Privilege::Select)?;
                if ctx.view_depth >= MAX_VIEW_DEPTH {
                    return Err(DbError::SemanticError(format!(
                        "view recursion depth limit ({MAX_VIEW_DEPTH}) exceeded on '{tn}'"
                    )));
                }
                let vq = parse_view_query_cached(&tn, &view.query_sql)?;
                let mut child_ctx = *ctx;
                child_ctx.view_depth += 1;
                child_ctx.database = &eff_db;
                let qout = execute_query_ro_with_ctes(
                    &child_ctx,
                    tx.as_deref(),
                    (*vq).clone(),
                    &CteMap::new(),
                )
                .await?;
                let mut names: Vec<String> =
                    qout.out.columns.iter().map(|c| c.name.clone()).collect();
                for (n, ac) in names.iter_mut().zip(&view.columns) {
                    *n = ac.clone();
                }
                let pairs: Vec<_> = names
                    .into_iter()
                    .enumerate()
                    .map(|(i, n)| {
                        (
                            n,
                            qout.collations
                                .get(i)
                                .copied()
                                .unwrap_or(Collation::Utf8mb4Bin),
                        )
                    })
                    .collect();
                return Ok((
                    qout.out.rows,
                    RowScope::from_names_with_collations(Some(alias_name.unwrap_or(tn)), &pairs),
                    vec![DataType::Text; pairs.len()],
                    false,
                    false,
                ));
            }
            Err(DbError::TableNotFound(tn))
        }
        TableFactor::Derived {
            subquery, alias, ..
        } => {
            let qout =
                execute_query_ro_with_ctes(ctx, tx.as_deref(), *subquery.clone(), ctes).await?;
            let col_aliases: Vec<String> = alias
                .as_ref()
                .map(|a| a.columns.iter().map(|c| ident_name(&c.name)).collect())
                .unwrap_or_default();
            if !col_aliases.is_empty() && col_aliases.len() != qout.out.columns.len() {
                return Err(DbError::SemanticError(format!(
                    "derived table alias column count ({}) != column count ({})",
                    col_aliases.len(),
                    qout.out.columns.len()
                )));
            }
            let pairs: Vec<_> = qout
                .out
                .columns
                .iter()
                .enumerate()
                .map(|(i, c)| {
                    (
                        col_aliases
                            .get(i)
                            .cloned()
                            .unwrap_or_else(|| c.name.clone()),
                        qout.collations
                            .get(i)
                            .copied()
                            .unwrap_or(Collation::Utf8mb4Bin),
                    )
                })
                .collect();
            Ok((
                qout.out.rows,
                RowScope::from_names_with_collations(
                    alias.as_ref().map(|a| ident_name(&a.name)),
                    &pairs,
                ),
                vec![DataType::Text; pairs.len()],
                false,
                false,
            ))
        }
        other => Err(DbError::Unsupported(format!("FROM clause: {other}"))),
    }
}
#[inline]
fn resolve_scan_ts(ctx: &ExecCtx<'_>, tx: Option<&Transaction>, locking_or_dml: bool) -> Lsn {
    match tx {
        Some(t) => {
            if locking_or_dml {
                t.dml_scan_ts(ctx.engine)
            } else {
                t.effective_read_ts(ctx.engine)
            }
        }
        None => ctx.snapshot_lsn,
    }
}
#[allow(clippy::too_many_arguments)]
async fn lock_and_verify_kv(
    ctx: &ExecCtx<'_>,
    t: &mut Transaction,
    schema: &TableSchema,
    rk: &Bytes,
    epk: &[u8],
    cand_v: &Bytes,
    lm: LockMode,
    mask: Option<&[bool]>,
    pre_scan_ts: Lsn,
    eval_we: Option<&Expr>,
    scope: &RowScope,
) -> DbResult<Option<Row>> {
    if let Some(we) = eval_we
        && !eval_predicate(
            we,
            &decode_opt_mask(
                ctx,
                Some(&*t),
                schema,
                epk,
                cand_v,
                mask,
                BlobReadMode::At(pre_scan_ts),
            )
            .await?,
            scope,
        )?
    {
        return Ok(None);
    }
    let (lv_opt, newly) = t
        .lock_and_get_latest_provisional(ctx.engine, ctx.scoped, ctx.lock_mgr, rk.clone(), lm)
        .await?;
    let Some(lv) = lv_opt else {
        if newly {
            t.unlock_provisional(ctx.lock_mgr, rk);
        }
        return Ok(None);
    };
    let r = decode_opt_mask(ctx, Some(&*t), schema, epk, &lv, mask, true).await?;
    if let Some(we) = eval_we
        && !eval_predicate(we, &r, scope)?
    {
        if newly {
            t.unlock_provisional(ctx.lock_mgr, rk);
        }
        return Ok(None);
    }
    Ok(Some(r))
}
fn advance_ordered_page(
    start: &mut Bytes,
    end: &mut Bytes,
    last: &Bytes,
    reverse: bool,
    page: &mut usize,
) {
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
async fn scan_rows_by_access_path_ordered(
    ctx: &ExecCtx<'_>,
    mut tx: Option<&mut Transaction>,
    schema: &TableSchema,
    ap: &AccessPath,
    lock_mode: Option<LockMode>,
    needed: Option<&HashSet<u16>>,
    scope: &RowScope,
    filter: Option<&Expr>,
    early_limit: Option<usize>,
    reverse: bool,
) -> DbResult<Vec<Row>> {
    if early_limit == Some(0) {
        return Ok(Vec::new());
    }
    if lock_mode.is_some() && tx.as_deref().is_none_or(|t| t.read_only) {
        return Err(DbError::ReadOnly);
    }
    let (cur_read, max_scan) = (lock_mode.is_some(), ctx.tenant.quota.max_scan_rows as usize);
    let scan_ts = resolve_scan_ts(ctx, tx.as_deref(), cur_read);
    let eval_we = filter.filter(|f| !expr_has_subquery(f));
    let fast_pred = eval_we.and_then(|we| CompiledPred::try_compile(we, scope));
    let mask: Option<Vec<bool>> = needed.map(|ids| {
        schema
            .columns
            .iter()
            .map(|c| ids.contains(&c.col_id))
            .collect()
    });
    let eval_filter = |r: &Row| match (&fast_pred, eval_we) {
        (Some(fp), _) => fp.eval(r),
        (None, Some(we)) => eval_predicate(we, r, scope),
        (None, None) => Ok(true),
    };
    let push_if = |rows: &mut Vec<Row>, r: Row| -> DbResult<bool> {
        if rows.len() & 63 == 0 {
            ctx.check_timeout()?;
        }
        if !eval_filter(&r)? {
            return Ok(false);
        }
        ctx.charge_mem(approx_row_bytes(&r))?;
        rows.push(r);
        Ok(early_limit.is_some_and(|l| rows.len() >= l))
    };
    match ap {
        AccessPath::PkMultiPointGet { pk_vals_list } if !cur_read => {
            let (mut rows, mut scanned) = (
                Vec::with_capacity(
                    early_limit
                        .unwrap_or(pk_vals_list.len())
                        .min(pk_vals_list.len()),
                ),
                0usize,
            );
            for pk_vals in pk_vals_list {
                scanned += 1;
                if scanned > max_scan {
                    return Err(DbError::QueryLimitExceeded(format!(
                        "scan exceeded max_scan_rows ({max_scan})"
                    )));
                }
                let epk = encode_pk_suffix(pk_vals);
                if let Some(rv) = read_row_key(
                    ctx,
                    tx.as_deref_mut(),
                    encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, schema.table_id, &epk),
                    None,
                )
                .await?
                    && push_if(
                        &mut rows,
                        decode_opt_mask(
                            ctx,
                            tx.as_deref(),
                            schema,
                            &epk,
                            &rv,
                            mask.as_deref(),
                            false,
                        )
                        .await?,
                    )?
                {
                    break;
                }
            }
            Ok(rows)
        }
        AccessPath::IndexMultiPointScan { index, prefix_list } if !cur_read => {
            let (pfx, ncols, cov_map) = (
                encode_index_prefix(ctx.tenant.tenant_id, schema.table_id, index.index_id),
                index.columns.len(),
                try_build_covering_index_map(schema, index, needed, eval_we),
            );
            let (mut rows, mut scanned) = (Vec::new(), 0usize);
            for eq_prefix in prefix_list {
                let (s, e) = build_prefixed_range_bounds(
                    &pfx,
                    eq_prefix,
                    &RangeBound::Unbounded,
                    &RangeBound::Unbounded,
                );
                for (k, v) in scan_range_at_ordered(
                    ctx,
                    tx.as_deref(),
                    &s,
                    &e,
                    scan_ts,
                    Some(max_scan.saturating_sub(scanned).saturating_add(1)),
                    false,
                )
                .await?
                {
                    scanned += 1;
                    if scanned > max_scan {
                        return Err(DbError::QueryLimitExceeded(format!(
                            "scan exceeded max_scan_rows ({max_scan})"
                        )));
                    }
                    let Some(r) = decode_btree_index_row(
                        ctx,
                        tx.as_deref_mut(),
                        schema,
                        index,
                        pfx.len(),
                        ncols,
                        &k,
                        &v,
                        cov_map.as_ref(),
                        mask.as_deref(),
                        None,
                    )
                    .await?
                    else {
                        continue;
                    };
                    if push_if(&mut rows, r)? {
                        return Ok(rows);
                    }
                }
            }
            Ok(rows)
        }
        AccessPath::PkPointGet { pk_vals } => {
            let epk = encode_pk_suffix(pk_vals);
            let rk = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, schema.table_id, &epk);
            let mut rows = Vec::new();
            if let (Some(lm), Some(t)) = (lock_mode, tx.as_deref_mut()) {
                if let Some(cv) = t.get_at(ctx.scoped, &rk, scan_ts).await?
                    && let Some(r) = lock_and_verify_kv(
                        ctx,
                        t,
                        schema,
                        &rk,
                        &epk,
                        &cv,
                        lm,
                        mask.as_deref(),
                        scan_ts,
                        eval_we,
                        scope,
                    )
                    .await?
                {
                    rows.push(r);
                }
            } else if let Some(rv) = read_row_key(ctx, tx.as_deref_mut(), rk, None).await? {
                let _ = push_if(
                    &mut rows,
                    decode_opt_mask(
                        ctx,
                        tx.as_deref(),
                        schema,
                        &epk,
                        &rv,
                        mask.as_deref(),
                        false,
                    )
                    .await?,
                )?;
            }
            Ok(rows)
        }
        AccessPath::TableScan | AccessPath::PkRangeScan { .. } => {
            let pfx = encode_table_row_prefix(ctx.tenant.tenant_id, schema.table_id);
            let (mut s, mut e) = match ap {
                AccessPath::PkRangeScan {
                    eq_prefix,
                    low,
                    high,
                } => build_prefixed_range_bounds(&pfx, eq_prefix, low, high),
                _ => (pfx.clone(), prefix_end(&pfx).unwrap()),
            };
            let has_vgen = schema
                .columns
                .iter()
                .any(|c| c.generated.as_ref().is_some_and(|g| !g.stored));
            if !cur_read
                && !reverse
                && !has_vgen
                && tx.as_deref().is_none_or(|t| t.write_buffer.is_empty())
            {
                let (col_len, row_cap) = (schema.columns.len(), schema.columns.len() + 1);
                let (mut fast_rows, mut scanned, mut hit_blob) = (
                    Vec::with_capacity(early_limit.unwrap_or(64).min(1024)),
                    0usize,
                    false,
                );
                let (mut s_row, mut s_blobs) =
                    (Vec::with_capacity(row_cap), Vec::<(usize, BlobRef)>::new());
                if let Some(res) =
                    ctx.scoped
                        .try_visit_memtable_puts(&s, &e, scan_ts, &mut |_, v| {
                            scanned += 1;
                            if scanned & 63 == 0 {
                                ctx.check_timeout()?;
                            }
                            check_scan_limit(scanned, max_scan)?;
                            decode_row_into(v, col_len, mask.as_deref(), &mut s_row, &mut s_blobs)?;
                            if !s_blobs.is_empty()
                                && s_blobs.iter().any(|&(idx, _)| {
                                    mask.as_deref()
                                        .is_none_or(|m| m.get(idx).copied().unwrap_or(false))
                                })
                            {
                                hit_blob = true;
                                return Ok(false);
                            }
                            if eval_filter(&s_row)? {
                                let out_r =
                                    std::mem::replace(&mut s_row, Vec::with_capacity(row_cap));
                                ctx.charge_mem(approx_row_bytes(&out_r))?;
                                fast_rows.push(out_r);
                                if early_limit.is_some_and(|l| fast_rows.len() >= l) {
                                    return Ok(false);
                                }
                            }
                            Ok(true)
                        })
                {
                    res?;
                    if !hit_blob {
                        return Ok(fast_rows);
                    }
                }
            }
            let (mut page, mut scanned, mut rows) = (
                if !cur_read {
                    early_limit.map_or(max_scan.saturating_add(1), |n| n.min(256))
                } else {
                    max_scan.saturating_add(1)
                },
                0usize,
                Vec::new(),
            );
            loop {
                let cap = page.min(max_scan.saturating_sub(scanned).saturating_add(1));
                let kvs =
                    scan_range_at_ordered(ctx, tx.as_deref(), &s, &e, scan_ts, Some(cap), reverse)
                        .await?;
                for (k, v) in &kvs {
                    scanned += 1;
                    check_scan_limit(scanned, max_scan)?;
                    if scanned & 63 == 0 {
                        ctx.check_timeout()?;
                    }
                    let epk = &k[pfx.len()..];
                    if let (Some(lm), Some(t)) = (lock_mode, tx.as_deref_mut()) {
                        if let Some(r) = lock_and_verify_kv(
                            ctx,
                            t,
                            schema,
                            k,
                            epk,
                            v,
                            lm,
                            mask.as_deref(),
                            scan_ts,
                            eval_we,
                            scope,
                        )
                        .await?
                        {
                            ctx.charge_mem(approx_row_bytes(&r))?;
                            rows.push(r);
                            if early_limit.is_some_and(|l| rows.len() >= l) {
                                return Ok(rows);
                            }
                        }
                    } else if push_if(
                        &mut rows,
                        decode_opt_mask(
                            ctx,
                            tx.as_deref(),
                            schema,
                            epk,
                            v,
                            mask.as_deref(),
                            BlobReadMode::At(scan_ts),
                        )
                        .await?,
                    )? {
                        return Ok(rows);
                    }
                }
                if kvs.len() < cap {
                    return Ok(rows);
                }
                advance_ordered_page(&mut s, &mut e, &kvs.last().unwrap().0, reverse, &mut page);
            }
        }
        AccessPath::IndexScan {
            index,
            eq_prefix,
            low,
            high,
        } if !cur_read => {
            let pfx = encode_index_prefix(ctx.tenant.tenant_id, schema.table_id, index.index_id);
            let (mut s, mut e) = build_prefixed_range_bounds(&pfx, eq_prefix, low, high);
            let (ncols, cov_map) = (
                match &index.kind {
                    IndexKind::BTree => index.columns.len(),
                    _ => 1,
                },
                try_build_covering_index_map(schema, index, needed, eval_we),
            );
            // Item 5: zero-allocation memtable visitor fast path for covering secondary B-Tree scans.
            if let Some(ref cmap) = cov_map
                && !reverse
                && tx.as_deref().is_none_or(|t| t.write_buffer.is_empty())
            {
                let mut fast_rows = Vec::with_capacity(early_limit.unwrap_or(64).min(1024));
                let mut scanned = 0usize;
                if let Some(res) =
                    ctx.scoped
                        .try_visit_memtable_puts(&s, &e, scan_ts, &mut |k, v| {
                            scanned += 1;
                            if scanned & 63 == 0 {
                                ctx.check_timeout()?;
                            }
                            check_scan_limit(scanned, max_scan)?;
                            let r =
                                decode_covering_index_row(schema, index, pfx.len(), k, v, cmap)?;
                            Ok(!push_if(&mut fast_rows, r)?)
                        })
                {
                    res?;
                    return Ok(fast_rows);
                }
            }
            let (mut page, mut rows, mut scanned) = (
                early_limit.map_or(max_scan.saturating_add(1), |n| n.min(256)),
                Vec::new(),
                0,
            );
            loop {
                let cap = page.min(max_scan.saturating_sub(scanned).saturating_add(1));
                let kvs =
                    scan_range_at_ordered(ctx, tx.as_deref(), &s, &e, scan_ts, Some(cap), reverse)
                        .await?;
                for (k, v) in &kvs {
                    scanned += 1;
                    if scanned > max_scan {
                        return Err(DbError::QueryLimitExceeded(format!(
                            "scan exceeded max_scan_rows ({max_scan})"
                        )));
                    }
                    if scanned & 63 == 0 {
                        ctx.check_timeout()?;
                    }
                    let Some(r) = decode_btree_index_row(
                        ctx,
                        tx.as_deref_mut(),
                        schema,
                        index,
                        pfx.len(),
                        ncols,
                        k,
                        v,
                        cov_map.as_ref(),
                        mask.as_deref(),
                        None,
                    )
                    .await?
                    else {
                        continue;
                    };
                    if push_if(&mut rows, r)? {
                        return Ok(rows);
                    }
                }
                if kvs.len() < cap {
                    return Ok(rows);
                }
                advance_ordered_page(&mut s, &mut e, &kvs.last().unwrap().0, reverse, &mut page);
            }
        }
        _ => {
            let pks = scan_candidate_pks_at_limit(
                ctx,
                tx.as_deref(),
                schema,
                ap,
                scan_ts,
                eval_we.is_none().then_some(early_limit).flatten(),
            )
            .await?;
            let mut rows = Vec::with_capacity(early_limit.unwrap_or(pks.len()).min(pks.len()));
            for (i, epk) in pks.into_iter().enumerate() {
                if i & 63 == 0 {
                    ctx.check_timeout()?;
                }
                let rk = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, schema.table_id, &epk);
                if let (Some(lm), Some(t)) = (lock_mode, tx.as_deref_mut()) {
                    if let Some(cv) = t.get_at(ctx.scoped, &rk, scan_ts).await?
                        && let Some(r) = lock_and_verify_kv(
                            ctx,
                            t,
                            schema,
                            &rk,
                            &epk,
                            &cv,
                            lm,
                            mask.as_deref(),
                            scan_ts,
                            eval_we,
                            scope,
                        )
                        .await?
                    {
                        ctx.charge_mem(approx_row_bytes(&r))?;
                        rows.push(r);
                        if early_limit.is_some_and(|l| rows.len() >= l) {
                            break;
                        }
                    }
                } else if let Some(rv) = read_row_key(ctx, tx.as_deref_mut(), rk, None).await?
                    && push_if(
                        &mut rows,
                        decode_opt_mask(
                            ctx,
                            tx.as_deref(),
                            schema,
                            &epk,
                            &rv,
                            mask.as_deref(),
                            false,
                        )
                        .await?,
                    )?
                {
                    break;
                }
            }
            Ok(rows)
        }
    }
}
async fn decode_opt_mask(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    schema: &TableSchema,
    epk: &[u8],
    rv: &Bytes,
    mask: Option<&[bool]>,
    mode: impl Into<BlobReadMode>,
) -> DbResult<Row> {
    match mask {
        Some(m) => decode_row_with_mask(ctx, tx, schema, epk, rv, m, mode).await,
        None => decode_row_with_pruning(ctx, tx, schema, epk, rv, None, mode).await,
    }
}
async fn read_row_key(
    ctx: &ExecCtx<'_>,
    tx: Option<&mut Transaction>,
    key: Bytes,
    lm: Option<LockMode>,
) -> DbResult<Option<Bytes>> {
    match (lm, tx) {
        (Some(m), Some(t)) => {
            t.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, key, m)
                .await
        }
        (None, Some(t)) => t.get_snapshot(ctx.engine, ctx.scoped, &key).await,
        (None, None) => ctx.scoped.get(&key, ctx.snapshot_lsn).await,
        (Some(_), None) => Err(DbError::ReadOnly),
    }
}
async fn scan_range_at_ordered(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    s: &Bytes,
    e: &Bytes,
    ts: Lsn,
    limit: Option<usize>,
    reverse: bool,
) -> DbResult<Vec<(Bytes, Bytes)>> {
    match tx {
        Some(t) => {
            t.scan_at_ordered(ctx.scoped, s, e, ts, limit, reverse)
                .await
        }
        None => ctx.scoped.scan_ordered(s, e, ts, limit, reverse).await,
    }
}
async fn scan_range_at_limit(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    s: &Bytes,
    e: &Bytes,
    ts: Lsn,
    limit: Option<usize>,
) -> DbResult<Vec<(Bytes, Bytes)>> {
    scan_range_at_ordered(ctx, tx, s, e, ts, limit, false).await
}
async fn scan_candidate_pks_at(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    schema: &TableSchema,
    ap: &AccessPath,
    scan_ts: Lsn,
) -> DbResult<Vec<Bytes>> {
    scan_candidate_pks_at_limit(ctx, tx, schema, ap, scan_ts, None).await
}
async fn scan_candidate_pks_at_limit(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    schema: &TableSchema,
    ap: &AccessPath,
    scan_ts: Lsn,
    early_limit: Option<usize>,
) -> DbResult<Vec<Bytes>> {
    let (tid, max_scan) = (
        ctx.tenant.tenant_id,
        ctx.tenant.quota.max_scan_rows as usize,
    );
    match ap {
        AccessPath::PkPointGet { pk_vals } => Ok(vec![encode_pk_suffix(pk_vals)]),
        AccessPath::PkMultiPointGet { pk_vals_list } => {
            check_scan_limit(pk_vals_list.len(), max_scan)?;
            Ok(pk_vals_list.iter().map(|v| encode_pk_suffix(v)).collect())
        }
        AccessPath::IndexMultiPointScan { index, prefix_list } => {
            let (pfx, ncols, mut pks, mut total) = (
                encode_index_prefix(tid, schema.table_id, index.index_id),
                index.columns.len(),
                Vec::new(),
                0usize,
            );
            for eq_prefix in prefix_list {
                let (s, e) = build_prefixed_range_bounds(
                    &pfx,
                    eq_prefix,
                    &RangeBound::Unbounded,
                    &RangeBound::Unbounded,
                );
                let kvs = scan_range_at_limit(
                    ctx,
                    tx,
                    &s,
                    &e,
                    scan_ts,
                    Some(max_scan.saturating_sub(total).saturating_add(1)),
                )
                .await?;
                total += kvs.len();
                check_scan_limit(total, max_scan)?;
                for (k, v) in kvs {
                    if let Some(epk) = extract_btree_epk(index, pfx.len(), ncols, &k, &v) {
                        pks.push(epk);
                    }
                }
            }
            Ok(pks)
        }
        AccessPath::TableScan | AccessPath::PkRangeScan { .. } => {
            let pfx = encode_table_row_prefix(tid, schema.table_id);
            let (s, e) = match ap {
                AccessPath::PkRangeScan {
                    eq_prefix,
                    low,
                    high,
                } => build_prefixed_range_bounds(&pfx, eq_prefix, low, high),
                _ => (pfx.clone(), prefix_end(&pfx).unwrap()),
            };
            let kvs =
                scan_range_at_limit(ctx, tx, &s, &e, scan_ts, Some(max_scan.saturating_add(1)))
                    .await?;
            check_scan_limit(kvs.len(), max_scan)?;
            Ok(kvs.into_iter().map(|(k, _)| k.slice(pfx.len()..)).collect())
        }
        AccessPath::IndexScan {
            index,
            eq_prefix,
            low,
            high,
        } => {
            let pfx = encode_index_prefix(tid, schema.table_id, index.index_id);
            let ((s, e), ncols) = (
                build_prefixed_range_bounds(&pfx, eq_prefix, low, high),
                match &index.kind {
                    IndexKind::BTree => index.columns.len(),
                    _ => 1,
                },
            );
            let kvs =
                scan_range_at_limit(ctx, tx, &s, &e, scan_ts, Some(max_scan.saturating_add(1)))
                    .await?;
            check_scan_limit(kvs.len(), max_scan)?;
            Ok(kvs
                .into_iter()
                .filter_map(|(k, v)| extract_btree_epk(index, pfx.len(), ncols, &k, &v))
                .collect())
        }
        AccessPath::MultiValuedIndexScan { index, low, high } => {
            let (s, e) = build_range_bounds(
                &encode_inverted_path_prefix(tid, schema.table_id, index.index_id, 0),
                low,
                high,
                |b, v| encode_canonical_json_val(v, b),
            );
            let kvs =
                scan_range_at_limit(ctx, tx, &s, &e, scan_ts, Some(max_scan.saturating_add(1)))
                    .await?;
            check_scan_limit(kvs.len(), max_scan)?;
            Ok(kvs
                .into_iter()
                .filter_map(|(k, _)| {
                    extract_pk_from_inverted_key(&k)
                        .ok()
                        .map(|pk| k.slice_ref(pk))
                })
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect())
        }
        AccessPath::InvertedIndexScan { index, preds } => {
            let mut ordered: Vec<&InvertedPred> = preds.iter().collect();
            ordered.sort_by_key(|p| usize::from(!matches!(p, InvertedPred::Eq { .. })));
            let (mut cur, cat_as_of) = (None::<Vec<Bytes>>, ctx.catalog_as_of());
            for pred in ordered {
                let (path, also_wc) = match pred {
                    InvertedPred::Eq {
                        norm_path,
                        also_array_wildcard,
                        ..
                    }
                    | InvertedPred::Range {
                        norm_path,
                        also_array_wildcard,
                        ..
                    } => (norm_path, *also_array_wildcard),
                };
                let mut pids = Vec::with_capacity(2);
                if let Some(pid) = ctx
                    .catalog
                    .lookup_path_id_at(tid, schema.table_id, index.index_id, path, tx, cat_as_of)
                    .await?
                {
                    pids.push(pid);
                }
                if also_wc
                    && let Some(apid) = ctx
                        .catalog
                        .lookup_path_id_at(
                            tid,
                            schema.table_id,
                            index.index_id,
                            &format!("{path}[*]"),
                            tx,
                            cat_as_of,
                        )
                        .await?
                {
                    pids.push(apid);
                }
                if pids.is_empty() {
                    return Ok(Vec::new());
                }
                let (multi_pid, mut is_eq, mut pred_pks) = (pids.len() > 1, true, Vec::new());
                for pid in pids {
                    let (s, e, eq_f) = match pred {
                        InvertedPred::Eq { val, .. } => {
                            let p = encode_inverted_val_prefix(
                                tid,
                                schema.table_id,
                                index.index_id,
                                pid,
                                val,
                            );
                            (p.clone(), prefix_end(&p).unwrap(), true)
                        }
                        InvertedPred::Range { low, high, .. } => {
                            let (a, b) = build_range_bounds(
                                &encode_inverted_path_prefix(
                                    tid,
                                    schema.table_id,
                                    index.index_id,
                                    pid,
                                ),
                                low,
                                high,
                                |b, v| encode_canonical_json_val(v, b),
                            );
                            (a, b, false)
                        }
                    };
                    is_eq &= eq_f;
                    // Item 5: when single exact pure-object Eq predicate has no residual filter, push early_limit down.
                    let scan_cap = if preds.len() == 1
                        && !multi_pid
                        && eq_f
                        && !path.contains("[*]")
                        && let Some(lim) = early_limit
                    {
                        lim.min(max_scan.saturating_add(1))
                    } else {
                        max_scan.saturating_sub(pred_pks.len()).saturating_add(1)
                    };
                    let kvs = scan_range_at_limit(ctx, tx, &s, &e, scan_ts, Some(scan_cap)).await?;
                    check_scan_limit(pred_pks.len() + kvs.len(), max_scan)?;
                    pred_pks.extend(kvs.into_iter().filter_map(|(k, _)| {
                        if eq_f && k.len() >= s.len() {
                            Some(k.slice(s.len()..))
                        } else {
                            extract_pk_from_inverted_key(&k)
                                .ok()
                                .map(|pk| k.slice_ref(pk))
                        }
                    }));
                }
                if let Some(prev) = cur.as_mut() {
                    let set: HashSet<Bytes> = pred_pks.into_iter().collect();
                    prev.retain(|pk| set.contains(pk));
                    if prev.is_empty() {
                        return Ok(Vec::new());
                    }
                } else {
                    if !is_eq || multi_pid {
                        pred_pks.sort();
                        pred_pks.dedup();
                    }
                    if pred_pks.is_empty() {
                        return Ok(Vec::new());
                    }
                    cur = Some(pred_pks);
                }
            }
            Ok(cur.unwrap_or_default())
        }
    }
}
fn build_prefixed_range_bounds(
    base_pfx: &[u8],
    eq_prefix: &[Datum],
    low: &RangeBound<Datum>,
    high: &RangeBound<Datum>,
) -> (Bytes, Bytes) {
    if eq_prefix.is_empty() {
        return build_range_bounds(base_pfx, low, high, |b, d| encode_datum_memcomparable(d, b));
    }
    let mut pfx = BytesMut::with_capacity(base_pfx.len() + eq_prefix.len() * 12);
    pfx.extend_from_slice(base_pfx);
    for v in eq_prefix {
        encode_datum_memcomparable(v, &mut pfx);
    }
    build_range_bounds(&pfx, low, high, |b, d| encode_datum_memcomparable(d, b))
}
fn build_range_bounds<T>(
    pfx: &[u8],
    low: &RangeBound<T>,
    high: &RangeBound<T>,
    enc: impl Fn(&mut BytesMut, &T),
) -> (Bytes, Bytes) {
    let start = match low {
        RangeBound::Unbounded => Bytes::copy_from_slice(pfx),
        RangeBound::Included(v) => {
            let mut b = BytesMut::from(pfx);
            enc(&mut b, v);
            b.freeze()
        }
        RangeBound::Excluded(v) => {
            let mut b = BytesMut::from(pfx);
            enc(&mut b, v);
            prefix_end(&b).unwrap_or_else(|| prefix_end(pfx).unwrap())
        }
    };
    let end = match high {
        RangeBound::Unbounded => prefix_end(pfx).unwrap(),
        RangeBound::Included(v) => {
            let mut b = BytesMut::from(pfx);
            enc(&mut b, v);
            prefix_end(&b).unwrap_or_else(|| prefix_end(pfx).unwrap())
        }
        RangeBound::Excluded(v) => {
            let mut b = BytesMut::from(pfx);
            enc(&mut b, v);
            b.freeze()
        }
    };
    (start, end)
}
#[allow(clippy::too_many_arguments)]
async fn execute_projection_unified(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    items: &[SelectItem],
    rows: Cow<'_, [Row]>,
    scope: &RowScope,
    col_types: &[DataType],
    ctes: &CteMap,
    outer_aliases: &HashSet<String>,
) -> DbResult<(Vec<ColumnMeta>, Vec<Row>, RowScope, Vec<Coercibility>)> {
    let owned_buf;
    let rows: &[Row] = match rows {
        Cow::Owned(mut owned) => {
            if items.len() <= 8 && !owned.is_empty() {
                let (mut direct, mut cols, mut ob, mut coercs, mut ok) = (
                    Vec::with_capacity(items.len()),
                    Vec::with_capacity(items.len()),
                    Vec::with_capacity(items.len()),
                    Vec::with_capacity(items.len()),
                    true,
                );
                for item in items {
                    let (e, n) = match item {
                        SelectItem::UnnamedExpr(e) => (e, infer_expr_name(e)),
                        SelectItem::ExprWithAlias { expr, alias } => (expr, ident_name(alias)),
                        _ => {
                            ok = false;
                            break;
                        }
                    };
                    if let Some(ci) = try_resolve_col(e, scope) {
                        let (col, coerc) = expr_collation_info(e, scope);
                        ob.push(ColumnBinding {
                            table_alias: None,
                            col_name: n.clone(),
                            index: cols.len(),
                            collation: col,
                        });
                        coercs.push(coerc);
                        cols.push(ColumnMeta {
                            name: n,
                            data_type: col_types
                                .get(ci)
                                .map_or_else(|| "ANY".into(), ToString::to_string),
                        });
                        direct.push(ci);
                    } else {
                        ok = false;
                        break;
                    }
                }
                if ok && !direct.is_empty() && owned.iter().all(|r| direct.len() <= r.len()) {
                    let k = direct.len();
                    if direct.iter().enumerate().all(|(i, &ci)| i == ci) {
                        for r in &mut owned {
                            r.truncate(k);
                        }
                    } else {
                        for r in &mut owned {
                            let mut tmp: [Datum; 8] = std::array::from_fn(|i| {
                                if i < k {
                                    r.get(direct[i]).cloned().unwrap_or(Datum::Null)
                                } else {
                                    Datum::Null
                                }
                            });
                            for (slot, val) in r.iter_mut().take(k).zip(tmp.iter_mut()) {
                                *slot = std::mem::replace(val, Datum::Null);
                            }
                            r.truncate(k);
                        }
                    }
                    return Ok((cols, owned, RowScope { bindings: ob }, coercs));
                }
            }
            owned_buf = owned;
            &owned_buf
        }
        Cow::Borrowed(s) => s,
    };
    enum ProjSpec {
        DirectCol(usize),
        Expr(Box<Expr>),
        UnnestedScalar {
            corr_eqs: Vec<CorrEq>,
            inner_collations: Vec<Collation>,
            map: HashMap<Vec<EqKey>, Option<Datum>>,
            empty_val: Datum,
        },
    }
    let (mut cols, mut specs, mut ob, mut coercs) =
        (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let push_b = |b: &ColumnBinding,
                  cols: &mut Vec<ColumnMeta>,
                  sp: &mut Vec<ProjSpec>,
                  ob: &mut Vec<ColumnBinding>,
                  coercs: &mut Vec<Coercibility>| {
        ob.push(ColumnBinding {
            table_alias: b.table_alias.clone(),
            col_name: b.col_name.clone(),
            index: cols.len(),
            collation: b.collation,
        });
        coercs.push(Coercibility::Column);
        cols.push(ColumnMeta {
            name: b.col_name.clone(),
            data_type: col_types
                .get(b.index)
                .map_or_else(|| "VARCHAR".into(), ToString::to_string),
        });
        sp.push(ProjSpec::DirectCol(b.index));
    };
    let infer_type = |e: &Expr| {
        try_resolve_col(e, scope)
            .and_then(|idx| col_types.get(idx))
            .map_or_else(|| "ANY".into(), ToString::to_string)
    };
    for item in items {
        match item {
            SelectItem::Wildcard(_) => {
                for b in &scope.bindings {
                    if b.col_name != "_rowid" && !b.col_name.starts_with("__win_") {
                        push_b(b, &mut cols, &mut specs, &mut ob, &mut coercs);
                    }
                }
            }
            SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(obj), _) => {
                let t = object_name_last(obj);
                for b in &scope.bindings {
                    if b.col_name != "_rowid"
                        && !b.col_name.starts_with("__win_")
                        && b.table_alias
                            .as_deref()
                            .is_some_and(|a| a.eq_ignore_ascii_case(&t))
                    {
                        push_b(b, &mut cols, &mut specs, &mut ob, &mut coercs);
                    }
                }
            }
            SelectItem::UnnamedExpr(e)
            | SelectItem::ExprWithAlias { expr: e, .. }
            | SelectItem::ExprWithAliases { expr: e, .. } => {
                let n = match item {
                    SelectItem::UnnamedExpr(e) => infer_expr_name(e),
                    SelectItem::ExprWithAlias { alias, .. } => ident_name(alias),
                    SelectItem::ExprWithAliases { aliases, expr } => aliases
                        .first()
                        .map(ident_name)
                        .unwrap_or_else(|| infer_expr_name(expr)),
                    _ => unreachable!(),
                };
                let (col, coerc) = expr_collation_info(e, scope);
                ob.push(ColumnBinding {
                    table_alias: None,
                    col_name: n.clone(),
                    index: cols.len(),
                    collation: col,
                });
                coercs.push(coerc);
                cols.push(ColumnMeta {
                    name: n,
                    data_type: infer_type(e),
                });
                specs.push(if matches!(item, SelectItem::ExprWithAliases { .. }) {
                    ProjSpec::Expr(Box::new(e.clone()))
                } else {
                    try_resolve_col(e, scope)
                        .map_or_else(|| ProjSpec::Expr(Box::new(e.clone())), ProjSpec::DirectCol)
                });
            }
            _ => return Err(DbError::Unsupported("projection item".into())),
        }
    }
    let (mut proj_in_sets, mut has_corr) = (InSetScope::new(), false);
    for (sp_idx, sp) in specs.iter_mut().enumerate() {
        if let ProjSpec::Expr(e) = sp
            && expr_has_subquery(e)
        {
            if expr_has_conditional_subquery(e) {
                has_corr = true;
            } else if expr_has_correlated_subquery(ctx, tx, e, outer_aliases, ctes).await {
                // Bench #04: Unnest correlated scalar lookup & aggregate subqueries in SELECT projection!
                if !rows.is_empty()
                    && let Expr::Subquery(sq) = e.as_ref()
                    && let SetExpr::Select(isel) = &*sq.body
                {
                    let inner_cols = collect_select_inner_cols_map(ctx, tx, isel, ctes).await;
                    if let Some(plan) = try_plan_scalar_proj_unnest(e, scope, &inner_cols) {
                        let iq =
                            execute_query_ro_with_ctes(ctx, tx, plan.inner_query, ctes).await?;
                        if !has_json_corr_values(rows, &iq.out.rows, &plan.corr_eqs, false) {
                            let map = build_scalar_proj_map(
                                plan.kind,
                                &plan.corr_eqs,
                                iq.out.rows,
                                &iq.collations,
                                ctx.qos,
                            )?;
                            let empty_val = if matches!(
                                plan.kind,
                                ScalarProjKind::Agg(
                                    ScalarAggKind::CountStar | ScalarAggKind::CountExpr
                                )
                            ) {
                                Datum::Int64(0)
                            } else {
                                Datum::Null
                            };
                            if matches!(
                                plan.kind,
                                ScalarProjKind::Lookup
                                    | ScalarProjKind::Agg(ScalarAggKind::Min | ScalarAggKind::Max)
                            ) {
                                if let Some(&ic) = iq.collations.get(plan.corr_eqs.len()) {
                                    ob[sp_idx].collation = ic;
                                }
                                if let Some(&ico) = iq.coercibilities.get(plan.corr_eqs.len()) {
                                    coercs[sp_idx] = ico;
                                }
                            }
                            *sp = ProjSpec::UnnestedScalar {
                                corr_eqs: plan.corr_eqs,
                                inner_collations: iq.collations,
                                map,
                                empty_val,
                            };
                            continue;
                        }
                    }
                }
                has_corr = true;
            } else {
                **e = materialize_subqueries_impl(
                    ctx,
                    tx,
                    (**e).clone(),
                    None,
                    ctes,
                    &mut proj_in_sets,
                )
                .await?;
            }
        }
    }
    let mut out = Vec::with_capacity(rows.len());
    for (ri, r) in rows.iter().enumerate() {
        if ri & 255 == 0 {
            ctx.check_timeout()?;
        }
        let mut out_r = Vec::with_capacity(specs.len());
        for sp in &specs {
            match sp {
                ProjSpec::DirectCol(idx) => out_r.push(r.get(*idx).cloned().unwrap_or(Datum::Null)),
                ProjSpec::UnnestedScalar {
                    corr_eqs,
                    inner_collations,
                    map,
                    empty_val,
                } => out_r.push(lookup_scalar_proj(
                    r,
                    corr_eqs,
                    inner_collations,
                    map,
                    empty_val,
                )?),
                ProjSpec::Expr(e) if has_corr && expr_has_subquery(e) => {
                    let mut rs = InSetScope::new();
                    let eff = materialize_subqueries_impl(
                        ctx,
                        tx,
                        (**e).clone(),
                        Some((r, scope)),
                        ctes,
                        &mut rs,
                    )
                    .await?;
                    out_r.push(eval_expr(&eff, r, scope)?);
                }
                ProjSpec::Expr(e) => out_r.push(eval_expr(e, r, scope)?),
            }
        }
        ctx.charge_mem(approx_row_bytes(&out_r))?;
        out.push(out_r);
    }
    Ok((cols, out, RowScope { bindings: ob }, coercs))
}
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
            let not_in_scope = matches!(
                scope.resolve(None, &id.value),
                Err(DbError::ColumnNotFound(_))
            );
            // BUG-74: in HAVING (with aggregates), explicit SELECT aggregate aliases take priority
            // over shadowing base table columns (e.g. `SELECT a, SUM(b) AS b ... HAVING b > 15`).
            let check_having_agg_alias = allow_agg && clause_name == "HAVING";
            if not_in_scope || check_having_agg_alias {
                let mut matched = None;
                for item in projection {
                    let (pe, alias_opt) = match item {
                        SelectItem::ExprWithAlias { expr, alias } => {
                            (expr, Some(ident_name(alias)))
                        }
                        SelectItem::ExprWithAliases { expr, aliases } => {
                            (expr, aliases.first().map(ident_name))
                        }
                        _ => continue,
                    };
                    if alias_opt.is_some_and(|a| a.eq_ignore_ascii_case(&id.value)) {
                        if matched.is_some() {
                            return Err(DbError::SemanticError(format!(
                                "column '{}' in {clause_name} is ambiguous",
                                id.value
                            )));
                        }
                        matched = Some(pe);
                    }
                }
                if let Some(pe) = matched
                    && (not_in_scope || expr_contains_agg(pe))
                {
                    if expr_has_window(pe) || (!allow_agg && expr_contains_agg(pe)) {
                        return Err(DbError::SemanticError(format!(
                            "cannot reference '{}' in {clause_name}",
                            id.value
                        )));
                    }
                    *e = pe.clone();
                    return Ok(false);
                }
            }
        }
        Ok(true)
    })?;
    Ok(out)
}
fn resolve_group_by_exprs(
    group_exprs: &[Expr],
    projection: &[SelectItem],
    scope: &RowScope,
) -> DbResult<Vec<Expr>> {
    group_exprs
        .iter()
        .map(|e| {
            if let Expr::Value(vw) = e
                && let Value::Number(n, _) = &vw.value
                && let Ok(pos) = n.parse::<usize>()
            {
                let idx = pos.checked_sub(1).ok_or_else(|| {
                    DbError::SemanticError(format!("GROUP BY position {pos} out of range"))
                })?;
                let pe = match projection.get(idx).ok_or_else(|| {
                    DbError::SemanticError(format!("GROUP BY position {pos} out of range"))
                })? {
                    SelectItem::UnnamedExpr(pe)
                    | SelectItem::ExprWithAlias { expr: pe, .. }
                    | SelectItem::ExprWithAliases { expr: pe, .. } => pe,
                    _ => {
                        return Err(DbError::SemanticError(format!(
                            "cannot reference wildcard at GROUP BY position {pos}"
                        )));
                    }
                };
                if expr_contains_agg(pe) || expr_has_window(pe) {
                    return Err(DbError::SemanticError(format!(
                        "cannot group on position {pos}"
                    )));
                }
                Ok(pe.clone())
            } else {
                resolve_select_aliases_in_expr(e, projection, scope, false, "GROUP BY")
            }
        })
        .collect()
}
#[derive(Clone, Copy, PartialEq, Eq)]
enum StreamAggKind {
    CountStar,
    Count,
    Sum,
    Avg,
    Min,
    Max,
    JsonArrayAgg,
}
struct FastAggSpec {
    kind: StreamAggKind,
    distinct: bool,
    arg: Option<Expr>,
    arg_col_idx: Option<usize>,
    arg_coll: Collation,
    filter: Option<Expr>,
}
#[derive(Default)]
struct FastAggAcc {
    cnt: usize,
    sum_i64: i64,
    has_dec: bool,
    d_sum: Decimal,
    has_float: bool,
    f_sum: f64,
    wide: Option<bigdecimal::BigDecimal>,
    best: Option<Datum>,
    arr: Vec<serde_json::Value>,
    seen: Option<HashSet<EqKey>>,
}
impl FastAggAcc {
    fn feed(
        &mut self,
        ctx: &ExecCtx<'_>,
        spec: &FastAggSpec,
        r: &Row,
        scope: &RowScope,
    ) -> DbResult<()> {
        if let Some(ref flt) = spec.filter
            && !eval_predicate(flt, r, scope)?
        {
            return Ok(());
        }
        if spec.kind == StreamAggKind::CountStar {
            self.cnt += 1;
            return Ok(());
        }
        let val_cow = match spec.arg_col_idx {
            Some(ci) => Cow::Borrowed(&r[ci]),
            None => Cow::Owned(eval_expr(spec.arg.as_ref().unwrap(), r, scope)?),
        };
        self.feed_val(
            ctx,
            spec.kind,
            spec.distinct,
            spec.arg_coll,
            val_cow.as_ref(),
        )
    }
    fn feed_val(
        &mut self,
        ctx: &ExecCtx<'_>,
        kind: StreamAggKind,
        distinct: bool,
        arg_coll: Collation,
        raw: &Datum,
    ) -> DbResult<()> {
        let v_owned;
        let v_ref = if matches!(kind, StreamAggKind::Sum | StreamAggKind::Avg)
            && let Datum::Jsonb(ref j) = *raw
            && j.as_ref().object_len().is_none()
            && j.as_ref().array_len().is_none()
        {
            v_owned = j.as_ref().to_datum();
            &v_owned
        } else {
            raw
        };
        if v_ref.is_null() {
            return Ok(());
        }
        if distinct
            && matches!(
                kind,
                StreamAggKind::Count
                    | StreamAggKind::Sum
                    | StreamAggKind::Avg
                    | StreamAggKind::JsonArrayAgg
            )
        {
            let s = self.seen.get_or_insert_with(HashSet::new);
            if !s.insert(EqKey::from_datum(v_ref, arg_coll)) {
                return Ok(());
            }
            ctx.charge_mem(64)?;
        }
        match kind {
            StreamAggKind::CountStar => unreachable!(),
            StreamAggKind::Count => self.cnt += 1,
            StreamAggKind::Sum | StreamAggKind::Avg => {
                self.cnt += 1;
                if self.has_float {
                    if let Some(f) = v_ref.as_f64() {
                        self.f_sum += f;
                    }
                } else if let Datum::Float64(f) = *v_ref {
                    self.has_float = true;
                    let cur = self
                        .wide
                        .as_ref()
                        .and_then(ToPrimitive::to_f64)
                        .or_else(|| self.has_dec.then(|| self.d_sum.to_f64()).flatten())
                        .unwrap_or(self.sum_i64 as f64);
                    self.f_sum = cur + f;
                } else if self.wide.is_some() || matches!(v_ref, Datum::WideDecimal(_)) {
                    if let Some(n) = v_ref.as_big_decimal() {
                        let base = if self.has_dec {
                            Datum::Decimal(self.d_sum).as_big_decimal().unwrap()
                        } else {
                            bigdecimal::BigDecimal::from(self.sum_i64)
                        };
                        *self.wide.get_or_insert(base) += n;
                    }
                } else if let Datum::Int64(i) = *v_ref {
                    if !self.has_dec
                        && let Some(s) = self.sum_i64.checked_add(i)
                    {
                        self.sum_i64 = s;
                    } else {
                        let base = if self.has_dec {
                            self.d_sum
                        } else {
                            Decimal::from(self.sum_i64)
                        };
                        self.has_dec = true;
                        match base.checked_add(Decimal::from(i)) {
                            Some(s) => self.d_sum = s,
                            None => {
                                let mut w = Datum::Decimal(base).as_big_decimal().unwrap();
                                w += bigdecimal::BigDecimal::from(i);
                                self.wide = Some(w);
                            }
                        }
                    }
                } else if let Some(d) = v_ref.as_decimal() {
                    let base = if self.has_dec {
                        self.d_sum
                    } else {
                        Decimal::from(self.sum_i64)
                    };
                    self.has_dec = true;
                    match base.checked_add(d) {
                        Some(s) => self.d_sum = s,
                        None => {
                            let mut w = Datum::Decimal(base).as_big_decimal().unwrap();
                            w += Datum::Decimal(d).as_big_decimal().unwrap();
                            self.wide = Some(w);
                        }
                    }
                } else if let Some(f) = v_ref.as_f64() {
                    self.has_float = true;
                    let cur = if self.has_dec {
                        self.d_sum.to_f64().unwrap_or(0.0)
                    } else {
                        self.sum_i64 as f64
                    };
                    self.f_sum = cur + f;
                }
            }
            StreamAggKind::Min | StreamAggKind::Max => {
                let is_max = kind == StreamAggKind::Max;
                let replace = match &self.best {
                    None => true,
                    Some(cur) => {
                        let o = cmp_datum_collation(v_ref, cur, arg_coll);
                        (is_max && o == Ordering::Greater) || (!is_max && o == Ordering::Less)
                    }
                };
                if replace {
                    self.best = Some(v_ref.clone());
                }
            }
            StreamAggKind::JsonArrayAgg => {
                ctx.charge_mem(32)?;
                self.arr
                    .push(datum_to_jsonb_value(v_ref).as_ref().to_serde_value());
            }
        }
        Ok(())
    }
    fn finalize(self, kind: StreamAggKind) -> DbResult<Datum> {
        Ok(match kind {
            StreamAggKind::CountStar | StreamAggKind::Count => Datum::Int64(self.cnt as i64),
            StreamAggKind::Sum | StreamAggKind::Avg => {
                if self.cnt == 0 {
                    Datum::Null
                } else if self.has_float {
                    Datum::Float64(if kind == StreamAggKind::Avg {
                        self.f_sum / self.cnt as f64
                    } else {
                        self.f_sum
                    })
                } else if let Some(d) = self.wide {
                    Datum::exact_decimal(if kind == StreamAggKind::Avg {
                        (d / bigdecimal::BigDecimal::from(self.cnt as u64))
                            .round(38)
                            .normalized()
                    } else {
                        d
                    })
                } else {
                    let sum = if self.has_dec {
                        self.d_sum
                    } else {
                        Decimal::from(self.sum_i64)
                    };
                    Datum::Decimal(if kind == StreamAggKind::Avg {
                        sum.checked_div(Decimal::from(self.cnt as i64))
                            .ok_or_else(|| {
                                DbError::DataOutOfRange("aggregate AVG overflow".into())
                            })?
                    } else {
                        sum
                    })
                }
            }
            StreamAggKind::Min | StreamAggKind::Max => self.best.unwrap_or(Datum::Null),
            StreamAggKind::JsonArrayAgg => {
                if self.arr.is_empty() {
                    Datum::Null
                } else {
                    Datum::Jsonb(Jsonb::try_from_serde_value(&serde_json::Value::Array(
                        self.arr,
                    ))?)
                }
            }
        })
    }
}
#[derive(PartialEq, Eq, Hash)]
enum GroupKey {
    One(EqKey),
    Multi(Vec<EqKey>),
}
fn expr_has_cond_agg(expr: &Expr) -> bool {
    visit_expressions(expr, |e| match e {
        Expr::Case { .. }
        | Expr::BinaryOp {
            op: BinaryOperator::And | BinaryOperator::Or,
            ..
        } if expr_contains_agg(e) => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    })
    .is_break()
}
fn compile_agg_template(
    orig: &Expr,
    scope: &RowScope,
    base_len: usize,
    specs: &mut Vec<FastAggSpec>,
    agg_bindings: &mut Vec<ColumnBinding>,
) -> Option<Expr> {
    if expr_has_subquery(orig) || expr_has_cond_agg(orig) {
        return None;
    }
    let (mut tpl, mut ok) = (orig.clone(), true);
    let _ = expr_visit_no_subquery_mut(&mut tpl, &mut |e| {
        if let Expr::Function(f) = e {
            let fname = object_name_last(&f.name).to_ascii_uppercase();
            if f.over.is_some() {
                *e = datum_to_ast_expr(&Datum::Null);
                return Ok(false);
            }
            if is_agg_fn_name(&fname) {
                let FunctionArguments::List(ref l) = f.args else {
                    ok = false;
                    return Ok(false);
                };
                let distinct = matches!(l.duplicate_treatment, Some(DuplicateTreatment::Distinct));
                let (mut is_wc, mut arg_expr) = (false, None);
                for a in &l.args {
                    match a {
                        FunctionArg::Unnamed(
                            FunctionArgExpr::Wildcard | FunctionArgExpr::QualifiedWildcard(_),
                        ) => is_wc = true,
                        FunctionArg::Unnamed(FunctionArgExpr::Expr(ae))
                        | FunctionArg::Named {
                            arg: FunctionArgExpr::Expr(ae),
                            ..
                        } if arg_expr.is_none() => arg_expr = Some(ae),
                        _ => {
                            ok = false;
                            return Ok(false);
                        }
                    }
                }
                let kind = match (fname.as_str(), is_wc) {
                    ("COUNT", true) => StreamAggKind::CountStar,
                    ("COUNT", false) => StreamAggKind::Count,
                    ("SUM", false) => StreamAggKind::Sum,
                    ("AVG", false) => StreamAggKind::Avg,
                    ("MIN", false) => StreamAggKind::Min,
                    ("MAX", false) => StreamAggKind::Max,
                    ("JSON_ARRAYAGG", false) => StreamAggKind::JsonArrayAgg,
                    _ => {
                        ok = false;
                        return Ok(false);
                    }
                };
                if kind != StreamAggKind::CountStar && arg_expr.is_none() {
                    ok = false;
                    return Ok(false);
                }
                if f.filter.as_deref().is_some_and(expr_has_subquery)
                    || arg_expr.is_some_and(expr_has_subquery)
                {
                    ok = false;
                    return Ok(false);
                }
                let (arg_coll, arg_coerc) = arg_expr
                    .map_or((Collation::Utf8mb4Bin, Coercibility::Default), |ae| {
                        expr_collation_info(ae, scope)
                    });
                let slot = specs.len();
                let synth = format!("__fagg_{slot}");
                specs.push(FastAggSpec {
                    kind,
                    distinct,
                    arg_col_idx: arg_expr.and_then(|ae| try_resolve_col(ae, scope)),
                    arg: arg_expr.cloned(),
                    arg_coll,
                    filter: f.filter.as_deref().cloned(),
                });
                let out_coll = if matches!(kind, StreamAggKind::Min | StreamAggKind::Max) {
                    arg_coll
                } else {
                    Collation::Utf8mb4Bin
                };
                agg_bindings.push(ColumnBinding {
                    table_alias: None,
                    col_name: synth.clone(),
                    index: base_len + slot,
                    collation: out_coll,
                });
                let id_expr = Expr::Identifier(Ident::new(synth));
                *e = if matches!(kind, StreamAggKind::Min | StreamAggKind::Max)
                    && arg_coerc == Coercibility::Explicit
                {
                    wrap_explicit_collation(id_expr, arg_coll)
                } else {
                    id_expr
                };
                return Ok(false);
            }
        }
        Ok(true)
    });
    ok.then_some(tpl)
}
#[allow(clippy::too_many_arguments, clippy::type_complexity)]
fn try_execute_group_agg_fast(
    ctx: &ExecCtx<'_>,
    sel: &Select,
    resolved_ge: &[Expr],
    rows: &[Row],
    scope: &RowScope,
    pexprs: &[Expr],
    cols: &[ColumnMeta],
    out_scope: &RowScope,
    order_exprs: Option<&[OrderByExpr]>,
    resolved_order_aggs: &[Option<Expr>],
    explicit_aliases: &HashMap<String, usize>,
) -> DbResult<Option<(Vec<Row>, Option<Vec<Vec<Datum>>>)>> {
    let base_len = scope.bindings.len();
    let (mut specs, mut agg_bindings) = (Vec::new(), scope.bindings.clone());
    let having_tpl = match &sel.having {
        Some(hv) => {
            match compile_agg_template(hv, scope, base_len, &mut specs, &mut agg_bindings) {
                Some(t) => Some(t),
                None => return Ok(None),
            }
        }
        None => None,
    };
    let mut pexpr_tpls = Vec::with_capacity(pexprs.len());
    for pe in pexprs {
        let Some(t) = compile_agg_template(pe, scope, base_len, &mut specs, &mut agg_bindings)
        else {
            return Ok(None);
        };
        pexpr_tpls.push(t);
    }
    let mut ord_agg_tpls: Vec<Option<Expr>> = Vec::with_capacity(resolved_order_aggs.len());
    if let Some(oe) = order_exprs {
        for (o, ra) in oe.iter().zip(resolved_order_aggs) {
            if expr_has_subquery(&o.expr) {
                return Ok(None);
            }
            if let Some(re) = ra {
                let Some(t) =
                    compile_agg_template(re, scope, base_len, &mut specs, &mut agg_bindings)
                else {
                    return Ok(None);
                };
                ord_agg_tpls.push(Some(t));
            } else {
                ord_agg_tpls.push(None);
            }
        }
    }
    let agg_scope = RowScope {
        bindings: agg_bindings,
    };
    let pexpr_direct: Vec<Option<usize>> = pexpr_tpls
        .iter()
        .map(|t| try_resolve_col(t, &agg_scope))
        .collect();
    let ge_compiled: Vec<(Option<usize>, &Expr, Collation)> = resolved_ge
        .iter()
        .map(|e| (try_resolve_col(e, scope), e, expr_collation(e, scope)))
        .collect();
    let n_specs = specs.len();
    let make_accs = || {
        (0..n_specs)
            .map(|_| FastAggAcc::default())
            .collect::<Vec<_>>()
    };
    let mut groups: Vec<(Option<usize>, Vec<FastAggAcc>)> = Vec::new();
    if ge_compiled.is_empty() {
        groups.push(((!rows.is_empty()).then_some(0), make_accs()));
        let accs = &mut groups[0].1;
        for (ridx, r) in rows.iter().enumerate() {
            if ridx & 255 == 0 {
                ctx.check_timeout()?;
            }
            for (acc, spec) in accs.iter_mut().zip(&specs) {
                acc.feed(ctx, spec, r, scope)?;
            }
        }
    } else {
        let mut gmap: HashMap<GroupKey, usize> = HashMap::new();
        for (ridx, r) in rows.iter().enumerate() {
            if ridx & 255 == 0 {
                ctx.check_timeout()?;
            }
            let gk = if ge_compiled.len() == 1 {
                let (ci, e, c) = ge_compiled[0];
                let ek = match ci {
                    Some(i) => EqKey::from_datum(&r[i], c),
                    None => EqKey::from_datum(&eval_expr(e, r, scope)?, c),
                };
                GroupKey::One(ek)
            } else {
                let mut ks = Vec::with_capacity(ge_compiled.len());
                for &(ci, e, c) in &ge_compiled {
                    let ek = match ci {
                        Some(i) => EqKey::from_datum(&r[i], c),
                        None => EqKey::from_datum(&eval_expr(e, r, scope)?, c),
                    };
                    ks.push(ek);
                }
                GroupKey::Multi(ks)
            };
            let gid = match gmap.entry(gk) {
                std::collections::hash_map::Entry::Occupied(e) => *e.get(),
                std::collections::hash_map::Entry::Vacant(e) => {
                    ctx.charge_mem(96)?;
                    let id = groups.len();
                    groups.push((Some(ridx), make_accs()));
                    e.insert(id);
                    id
                }
            };
            let accs = &mut groups[gid].1;
            for (acc, spec) in accs.iter_mut().zip(&specs) {
                acc.feed(ctx, spec, r, scope)?;
            }
        }
    }
    let (mut out_rows, mut out_okeys) = (
        Vec::with_capacity(groups.len()),
        order_exprs.map(|_| Vec::with_capacity(groups.len())),
    );
    let mut eval_buf: Vec<Datum> = Vec::with_capacity(base_len + n_specs);
    for (gidx, (first_row, accs)) in groups.into_iter().enumerate() {
        if gidx & 63 == 0 {
            ctx.check_timeout()?;
        }
        eval_buf.clear();
        match first_row {
            Some(ri) => {
                eval_buf.extend_from_slice(&rows[ri]);
                eval_buf.resize(base_len, Datum::Null);
            }
            None => eval_buf.resize(base_len, Datum::Null),
        }
        for (acc, spec) in accs.into_iter().zip(&specs) {
            eval_buf.push(acc.finalize(spec.kind)?);
        }
        if let Some(ref hv) = having_tpl
            && !eval_expr(hv, &eval_buf, &agg_scope)?
                .as_bool()
                .unwrap_or(false)
        {
            continue;
        }
        let mut pr = Vec::with_capacity(pexpr_tpls.len());
        for (tpl, &dir_ci) in pexpr_tpls.iter().zip(&pexpr_direct) {
            pr.push(match dir_ci {
                Some(i) => eval_buf.get(i).cloned().unwrap_or(Datum::Null),
                None => eval_expr(tpl, &eval_buf, &agg_scope)?,
            });
        }
        if let (Some(oe), Some(okeys)) = (order_exprs, out_okeys.as_mut()) {
            let mut krow = Vec::with_capacity(oe.len());
            for (o, agg_tpl) in oe.iter().zip(&ord_agg_tpls) {
                if let Expr::Value(vw) = &o.expr
                    && let Value::Number(n, _) = &vw.value
                    && let Ok(p) = n.parse::<usize>()
                {
                    if p == 0 || p > cols.len() {
                        return Err(DbError::SemanticError(format!(
                            "ORDER BY position {p} out of range"
                        )));
                    }
                    krow.push(pr.get(p - 1).cloned().unwrap_or(Datum::Null));
                    continue;
                }
                if let Expr::Identifier(id) = &o.expr
                    && let Some(i) = explicit_aliases
                        .get(&id.value.to_ascii_lowercase())
                        .copied()
                        .or_else(|| {
                            cols.iter()
                                .position(|c| c.name.eq_ignore_ascii_case(&id.value))
                        })
                {
                    krow.push(pr.get(i).cloned().unwrap_or(Datum::Null));
                    continue;
                }
                if let Some(tpl) = agg_tpl {
                    krow.push(eval_expr(tpl, &eval_buf, &agg_scope)?);
                } else if matches!(o.expr, Expr::CompoundIdentifier(_)) {
                    krow.push(
                        eval_expr(&o.expr, &eval_buf, &agg_scope)
                            .or_else(|_| eval_expr(&o.expr, &pr, out_scope))?,
                    );
                } else {
                    krow.push(
                        eval_expr(&o.expr, &pr, out_scope)
                            .or_else(|_| eval_expr(&o.expr, &eval_buf, &agg_scope))?,
                    );
                }
            }
            okeys.push(krow);
        }
        out_rows.push(pr);
    }
    Ok(Some((out_rows, out_okeys)))
}
#[allow(clippy::too_many_arguments, clippy::type_complexity)]
async fn execute_group_and_aggregate(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    sel: &Select,
    resolved_ge: &[Expr],
    rows: &[Row],
    scope: &RowScope,
    ctes: &CteMap,
    order_exprs: Option<&[OrderByExpr]>,
    explicit_aliases: &HashMap<String, usize>,
) -> DbResult<(
    Vec<ColumnMeta>,
    Vec<Row>,
    RowScope,
    Vec<Coercibility>,
    Option<Vec<Vec<Datum>>>,
)> {
    let (mut cols, mut pexprs, mut ob, mut coercs) =
        (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    for item in &sel.projection {
        let (e, n) = match item {
            SelectItem::UnnamedExpr(e) => (e.clone(), infer_expr_name(e)),
            SelectItem::ExprWithAlias { expr, alias } => (expr.clone(), ident_name(alias)),
            SelectItem::ExprWithAliases { expr, aliases } => (
                expr.clone(),
                aliases
                    .first()
                    .map(ident_name)
                    .unwrap_or_else(|| infer_expr_name(expr)),
            ),
            _ => {
                return Err(DbError::SemanticError(
                    "cannot use * with GROUP BY/aggregate".into(),
                ));
            }
        };
        let tbl_alias = if matches!(item, SelectItem::UnnamedExpr(_)) {
            match &e {
                Expr::CompoundIdentifier(ids) if ids.len() >= 2 => {
                    Some(ids[ids.len() - 2].value.clone())
                }
                _ => try_resolve_col(&e, scope)
                    .and_then(|ci| scope.bindings.get(ci))
                    .and_then(|b| b.table_alias.clone()),
            }
        } else {
            None
        };
        let (col, coerc) = expr_collation_info(&e, scope);
        ob.push(ColumnBinding {
            table_alias: tbl_alias,
            col_name: n.clone(),
            index: cols.len(),
            collation: col,
        });
        coercs.push(coerc);
        cols.push(ColumnMeta {
            name: n,
            data_type: "ANY".into(),
        });
        pexprs.push(e);
    }
    let out_scope = RowScope { bindings: ob };
    // BUG-116: Even when `rows` is empty under GROUP BY, validate that column references in
    // `GROUP BY` and `SELECT` exist in `scope` instead of silently returning 0 rows.
    if rows.is_empty() && !resolved_ge.is_empty() && !scope.bindings.is_empty() {
        let check_cols = |e: &Expr| -> DbResult<()> {
            let mut tmp = e.clone();
            expr_visit_no_subquery_mut(&mut tmp, &mut |sub| {
                match sub {
                    Expr::Identifier(id) => {
                        scope.resolve(None, &id.value)?;
                    }
                    Expr::CompoundIdentifier(ids) if ids.len() >= 2 => {
                        scope
                            .resolve(Some(&ids[ids.len() - 2].value), &ids[ids.len() - 1].value)?;
                    }
                    _ => {}
                }
                Ok(true)
            })
        };
        for ge in resolved_ge {
            check_cols(ge)?;
        }
        for pe in &pexprs {
            check_cols(pe)?;
        }
    }
    let mut resolved_order_aggs: Vec<Option<Expr>> = Vec::new();
    if let Some(oe) = order_exprs {
        validate_order_by_positions(oe, cols.len())?;
        // BUG-74: resolve SELECT aliases in aggregate ORDER BY expressions (e.g. `ORDER BY SUM(b) + total`).
        for o in oe {
            if expr_contains_agg(&o.expr) {
                resolved_order_aggs.push(Some(resolve_select_aliases_in_expr(
                    &o.expr,
                    &sel.projection,
                    scope,
                    true,
                    "ORDER BY",
                )?));
            } else {
                resolved_order_aggs.push(None);
            }
        }
    }
    // R2-12: single-pass streaming GROUP BY + pre-compiled leaf-slot evaluation (zero per-group AST clones).
    if let Some((out_rows, out_okeys)) = try_execute_group_agg_fast(
        ctx,
        sel,
        resolved_ge,
        rows,
        scope,
        &pexprs,
        &cols,
        &out_scope,
        order_exprs,
        &resolved_order_aggs,
        explicit_aliases,
    )? {
        return Ok((cols, out_rows, out_scope, coercs, out_okeys));
    }
    // Fallback for subqueries or conditional aggregates.
    // BUG-34: Use Vec<EqKey> as grouping key so Bool==Int64 & GbkChineseCi/Bytes stay collision-free.
    let (mut order, mut groups) = (
        Vec::<Vec<EqKey>>::new(),
        HashMap::<Vec<EqKey>, Vec<&Row>>::new(),
    );
    if resolved_ge.is_empty() {
        order.push(Vec::new());
        groups.insert(Vec::new(), rows.iter().collect());
    } else {
        let gcols: Vec<Collation> = resolved_ge
            .iter()
            .map(|e| expr_collation(e, scope))
            .collect();
        for (ridx, r) in rows.iter().enumerate() {
            if ridx & 255 == 0 {
                ctx.check_timeout()?;
            }
            let k = resolved_ge
                .iter()
                .zip(&gcols)
                .map(|(e, &c)| Ok(EqKey::from_datum(&eval_expr(e, r, scope)?, c)))
                .collect::<DbResult<Vec<_>>>()?;
            if !groups.contains_key(&k) {
                ctx.charge_mem(96)?;
                order.push(k.clone());
            }
            groups.entry(k).or_default().push(r);
        }
    }
    let (mut out_rows, mut out_okeys) = (
        Vec::with_capacity(order.len()),
        order_exprs.map(|_| Vec::with_capacity(order.len())),
    );
    for (gidx, gk) in order.into_iter().enumerate() {
        if gidx & 63 == 0 {
            ctx.check_timeout()?;
        }
        let grp = &groups[&gk];
        if let Some(hv) = &sel.having
            && !eval_agg_expr(ctx, tx, hv, grp, scope, ctes)
                .await?
                .as_bool()
                .unwrap_or(false)
        {
            continue;
        }
        let mut pr = Vec::with_capacity(pexprs.len());
        for e in &pexprs {
            pr.push(eval_agg_expr(ctx, tx, e, grp, scope, ctes).await?);
        }
        if let (Some(oe), Some(okeys)) = (order_exprs, out_okeys.as_mut()) {
            let mut krow = Vec::with_capacity(oe.len());
            for (o, ra) in oe.iter().zip(&resolved_order_aggs) {
                if let Expr::Value(vw) = &o.expr
                    && let Value::Number(n, _) = &vw.value
                    && let Ok(p) = n.parse::<usize>()
                {
                    if p == 0 || p > cols.len() {
                        return Err(DbError::SemanticError(format!(
                            "ORDER BY position {p} out of range"
                        )));
                    }
                    krow.push(pr.get(p - 1).cloned().unwrap_or(Datum::Null));
                    continue;
                }
                if let Expr::Identifier(id) = &o.expr
                    && let Some(i) = explicit_aliases
                        .get(&id.value.to_ascii_lowercase())
                        .copied()
                        .or_else(|| {
                            cols.iter()
                                .position(|c| c.name.eq_ignore_ascii_case(&id.value))
                        })
                {
                    krow.push(pr.get(i).cloned().unwrap_or(Datum::Null));
                    continue;
                }
                if let Some(re) = ra {
                    krow.push(eval_agg_expr(ctx, tx, re, grp, scope, ctes).await?);
                } else {
                    let eff_o = if expr_has_subquery(&o.expr) {
                        let mut rs = InSetScope::new();
                        materialize_subqueries_impl(
                            ctx,
                            tx,
                            o.expr.clone(),
                            grp.first().map(|r| (r.as_slice(), scope)),
                            ctes,
                            &mut rs,
                        )
                        .await?
                    } else {
                        o.expr.clone()
                    };
                    krow.push(if matches!(eff_o, Expr::CompoundIdentifier(_)) {
                        match eval_agg_expr(ctx, tx, &eff_o, grp, scope, ctes).await {
                            Ok(v) => v,
                            Err(_) => eval_expr(&eff_o, &pr, &out_scope)?,
                        }
                    } else {
                        match eval_expr(&eff_o, &pr, &out_scope) {
                            Ok(v) => v,
                            Err(_) => eval_agg_expr(ctx, tx, &eff_o, grp, scope, ctes).await?,
                        }
                    });
                }
            }
            okeys.push(krow);
        }
        out_rows.push(pr);
    }
    Ok((cols, out_rows, out_scope, coercs, out_okeys))
}
fn extract_aggs_for_window(expr: &mut Expr, extra: &mut Vec<(String, Expr)>) {
    let _ = expr_visit_no_subquery_mut(expr, &mut |e| {
        if let Expr::Function(f) = e
            && f.over.is_none()
            && is_agg_fn_name(&object_name_last(&f.name).to_ascii_uppercase())
        {
            let synth = format!("__win_agg_{}", extra.len());
            let orig = std::mem::replace(e, Expr::Identifier(Ident::new(&synth)));
            extra.push((synth, orig));
            return Ok(false);
        }
        Ok(true)
    });
}
async fn replace_agg_leaves_no_subquery(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    expr: &mut Expr,
    grp: &[&Row],
    scope: &RowScope,
    ctes: &CteMap,
) -> DbResult<()> {
    let mut leaves = Vec::new();
    expr_visit_no_subquery_mut(expr, &mut |e| {
        if let Expr::Function(f) = e {
            let fn_name = object_name_last(&f.name).to_ascii_uppercase();
            if f.over.is_none() && is_agg_fn_name(&fn_name) {
                let synth = format!("__agg_leaf_{}", leaves.len());
                leaves.push((
                    synth.clone(),
                    std::mem::replace(e, Expr::Identifier(Ident::new(&synth))),
                ));
                return Ok(false);
            }
            if f.over.is_some() {
                *e = datum_to_ast_expr(&Datum::Null);
                return Ok(false);
            }
        }
        Ok(true)
    })?;
    let mut resolved = HashMap::with_capacity(leaves.len());
    for (synth, leaf) in leaves {
        let Expr::Function(f) = leaf else {
            continue;
        };
        let fn_name = object_name_last(&f.name).to_ascii_uppercase();
        let val = Box::pin(eval_aggregate_fn(
            ctx,
            tx,
            &fn_name,
            &f.args,
            f.filter.as_deref(),
            grp,
            scope,
            ctes,
        ))
        .await?;
        let lit = datum_to_ast_expr(&val);
        let eff_lit =
            if matches!(fn_name.as_str(), "MIN" | "MAX") && matches!(val, Datum::String(_)) {
                let (col, coerc) = fn_arg_exprs(&f.args)
                    .first()
                    .map_or((Collation::Utf8mb4Bin, Coercibility::Default), |a| {
                        expr_collation_info(a, scope)
                    });
                if coerc == Coercibility::Explicit {
                    wrap_explicit_collation(lit, col)
                } else {
                    wrap_column_collation(lit, col)
                }
            } else {
                lit
            };
        resolved.insert(synth, eff_lit);
    }
    expr_visit_no_subquery_mut(expr, &mut |e| {
        if let Expr::Identifier(id) = e
            && let Some(rep) = resolved.get(&id.value)
        {
            *e = rep.clone();
            return Ok(false);
        }
        Ok(true)
    })
}
type CollationInfo = (Collation, Coercibility);
type AggColFut<'a> = Pin<Box<dyn Future<Output = DbResult<(Datum, CollationInfo)>> + Send + 'a>>;
fn eval_agg_expr<'a>(
    ctx: &'a ExecCtx<'a>,
    tx: Option<&'a Transaction>,
    expr: &'a Expr,
    grp: &'a [&'a Row],
    scope: &'a RowScope,
    ctes: &'a CteMap,
) -> Pin<Box<dyn Future<Output = DbResult<Datum>> + Send + 'a>> {
    Box::pin(async move { Ok(eval_agg_expr_col(ctx, tx, expr, grp, scope, ctes).await?.0) })
}
fn eval_agg_expr_col<'a>(
    ctx: &'a ExecCtx<'a>,
    tx: Option<&'a Transaction>,
    expr: &'a Expr,
    grp: &'a [&'a Row],
    scope: &'a RowScope,
    ctes: &'a CteMap,
) -> AggColFut<'a> {
    Box::pin(async move {
        let (rep, rep_outer, def_col) = (
            grp.first().copied().map_or(&[][..], Vec::as_slice),
            grp.first().map(|r| (r.as_slice(), scope)),
            (Collation::Utf8mb4Bin, Coercibility::Default),
        );
        match expr {
            Expr::Collate { expr: i, collation } => Ok((
                eval_agg_expr_col(ctx, tx, i, grp, scope, ctes).await?.0,
                (
                    Collation::from_name(&collation.to_string()),
                    Coercibility::Explicit,
                ),
            )),
            Expr::Nested(i) => eval_agg_expr_col(ctx, tx, i, grp, scope, ctes).await,
            Expr::BinaryOp {
                left,
                op: op @ (BinaryOperator::And | BinaryOperator::Or),
                right,
            } => {
                let is_or = matches!(op, BinaryOperator::Or);
                let l = eval_agg_expr_col(ctx, tx, left, grp, scope, ctes)
                    .await?
                    .0
                    .as_bool();
                if l == Some(is_or) {
                    return Ok((Datum::Bool(is_or), def_col));
                }
                let r = eval_agg_expr_col(ctx, tx, right, grp, scope, ctes)
                    .await?
                    .0
                    .as_bool();
                Ok((
                    if r == Some(is_or) {
                        Datum::Bool(is_or)
                    } else if l == Some(!is_or) && r == Some(!is_or) {
                        Datum::Bool(!is_or)
                    } else {
                        Datum::Null
                    },
                    def_col,
                ))
            }
            Expr::BinaryOp { left, op, right } => {
                let ((lv, lc), (rv, rc)) = (
                    eval_agg_expr_col(ctx, tx, left, grp, scope, ctes).await?,
                    eval_agg_expr_col(ctx, tx, right, grp, scope, ctes).await?,
                );
                Ok((
                    eval_binary_datum(&lv, op, &rv, combine_collation_info(lc, rc).0)?,
                    def_col,
                ))
            }
            Expr::Case {
                operand,
                conditions,
                else_result,
                ..
            } => {
                let op_v = match operand {
                    Some(e) => Some(eval_agg_expr_col(ctx, tx, e, grp, scope, ctes).await?),
                    None => None,
                };
                for cw in conditions {
                    let (cond, ccol) =
                        eval_agg_expr_col(ctx, tx, &cw.condition, grp, scope, ctes).await?;
                    if match &op_v {
                        Some((ov, ocol)) => {
                            !ov.is_null()
                                && !cond.is_null()
                                && cmp_datum_collation(
                                    ov,
                                    &cond,
                                    combine_collation_info(*ocol, ccol).0,
                                ) == Ordering::Equal
                        }
                        None => cond.as_bool() == Some(true),
                    } {
                        return eval_agg_expr_col(ctx, tx, &cw.result, grp, scope, ctes).await;
                    }
                }
                match else_result {
                    Some(e) => eval_agg_expr_col(ctx, tx, e, grp, scope, ctes).await,
                    None => Ok((Datum::Null, def_col)),
                }
            }
            Expr::Function(f) if f.over.is_some() => Ok((Datum::Null, def_col)),
            Expr::Function(f)
                if is_agg_fn_name(&object_name_last(&f.name).to_ascii_uppercase()) =>
            {
                let fn_name = object_name_last(&f.name).to_ascii_uppercase();
                let v = Box::pin(eval_aggregate_fn(
                    ctx,
                    tx,
                    &fn_name,
                    &f.args,
                    f.filter.as_deref(),
                    grp,
                    scope,
                    ctes,
                ))
                .await?;
                let col = if matches!(fn_name.as_str(), "MIN" | "MAX") {
                    fn_arg_exprs(&f.args)
                        .first()
                        .map_or(def_col, |a| expr_collation_info(a, scope))
                } else {
                    def_col
                };
                Ok((v, col))
            }
            other => {
                let mut rw = other.clone();
                if expr_contains_agg(&rw) {
                    replace_agg_leaves_no_subquery(ctx, tx, &mut rw, grp, scope, ctes).await?;
                }
                let mut rs = InSetScope::new();
                if expr_has_subquery(&rw) {
                    rw = materialize_subqueries_impl(ctx, tx, rw, rep_outer, ctes, &mut rs).await?;
                }
                let col = expr_collation_info(&rw, scope);
                Ok((eval_expr(&rw, rep, scope)?, col))
            }
        }
    })
}
#[allow(clippy::too_many_arguments)]
async fn eval_aggregate_fn(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    fname: &str,
    args: &FunctionArguments,
    filter: Option<&Expr>,
    grp: &[&Row],
    scope: &RowScope,
    ctes: &CteMap,
) -> DbResult<Datum> {
    let (distinct, arg_exprs, is_wc) = match args {
        FunctionArguments::List(l) => {
            let (mut w, mut es) = (false, Vec::new());
            for a in &l.args {
                match a {
                    FunctionArg::Unnamed(
                        FunctionArgExpr::Wildcard | FunctionArgExpr::QualifiedWildcard(_),
                    ) => w = true,
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(e))
                    | FunctionArg::Named {
                        arg: FunctionArgExpr::Expr(e),
                        ..
                    } => es.push(e),
                    _ => {}
                }
            }
            (
                matches!(l.duplicate_treatment, Some(DuplicateTreatment::Distinct)),
                es,
                w,
            )
        }
        _ => (false, Vec::new(), false),
    };
    let kind = match (fname, is_wc) {
        ("COUNT", true) => StreamAggKind::CountStar,
        ("COUNT", false) => StreamAggKind::Count,
        ("SUM", _) => StreamAggKind::Sum,
        ("AVG", _) => StreamAggKind::Avg,
        ("MIN", _) => StreamAggKind::Min,
        ("MAX", _) => StreamAggKind::Max,
        ("JSON_ARRAYAGG", _) => StreamAggKind::JsonArrayAgg,
        _ => return Err(DbError::Unsupported(format!("aggregate {fname}"))),
    };
    let flt_sq = filter.is_some_and(expr_has_subquery);
    if kind == StreamAggKind::CountStar && filter.is_none() {
        return Ok(Datum::Int64(grp.len() as i64));
    }
    let arg = if kind == StreamAggKind::CountStar {
        None
    } else {
        Some(
            *arg_exprs
                .first()
                .ok_or_else(|| DbError::SemanticError(format!("{fname}() requires an argument")))?,
        )
    };
    let (arg_sq, arg_col) = arg.map_or((false, Collation::Utf8mb4Bin), |a| {
        (expr_has_subquery(a), expr_collation(a, scope))
    });
    let mut acc = FastAggAcc::default();
    for (idx, r) in grp.iter().enumerate() {
        if idx & 255 == 0 {
            ctx.check_timeout()?;
        }
        if let Some(flt) = filter {
            let ok = if flt_sq {
                let mut rs = InSetScope::new();
                let m = materialize_subqueries_impl(
                    ctx,
                    tx,
                    flt.clone(),
                    Some((r.as_slice(), scope)),
                    ctes,
                    &mut rs,
                )
                .await?;
                eval_predicate(&m, r, scope)?
            } else {
                eval_predicate(flt, r, scope)?
            };
            if !ok {
                continue;
            }
        }
        if kind == StreamAggKind::CountStar {
            acc.cnt += 1;
            continue;
        }
        let a = arg.unwrap();
        let v = if arg_sq {
            let mut rs = InSetScope::new();
            let m = materialize_subqueries_impl(
                ctx,
                tx,
                a.clone(),
                Some((r.as_slice(), scope)),
                ctes,
                &mut rs,
            )
            .await?;
            eval_expr(&m, r, scope)?
        } else {
            eval_expr(a, r, scope)?
        };
        acc.feed_val(ctx, kind, distinct, arg_col, &v)?;
    }
    acc.finalize(kind)
}
fn expr_has_conditional_subquery(expr: &Expr) -> bool {
    visit_expressions(expr, |e| {
        if let Expr::Case {
            conditions,
            else_result,
            ..
        } = e
            && (conditions
                .iter()
                .any(|cw| expr_has_subquery(&cw.result) || expr_has_subquery(&cw.condition))
                || else_result.as_deref().is_some_and(expr_has_subquery))
        {
            return ControlFlow::Break(());
        }
        if let Expr::Function(f) = e {
            let (fname, args) = (
                object_name_last(&f.name).to_ascii_uppercase(),
                fn_arg_exprs(&f.args),
            );
            if (fname == "IF"
                && args.len() >= 3
                && (expr_has_subquery(args[1]) || expr_has_subquery(args[2])))
                || (matches!(fname.as_str(), "COALESCE" | "IFNULL")
                    && args.iter().skip(1).any(|a| expr_has_subquery(a)))
            {
                return ControlFlow::Break(());
            }
        }
        ControlFlow::Continue(())
    })
    .is_break()
}
async fn expr_has_correlated_subquery(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    expr: &Expr,
    outer_aliases: &HashSet<String>,
    ctes: &CteMap,
) -> bool {
    let (mut checks, mut def_corr) = (Vec::new(), false);
    let _ = visit_expressions(expr, |e| {
        if let Expr::Subquery(q)
        | Expr::Exists { subquery: q, .. }
        | Expr::In {
            target: InTarget::Subquery(q),
            ..
        } = e
        {
            let (inner_aliases, is_sel) = match &*q.body {
                SetExpr::Select(sel) => (collect_select_aliases(sel), true),
                _ => (HashSet::new(), false),
            };
            let mut unqual = Vec::new();
            if visit_expressions(&**q, |ie| match ie {
                Expr::CompoundIdentifier(ids) if ids.len() >= 2 => {
                    let t = ids[ids.len() - 2].value.to_ascii_lowercase();
                    if !inner_aliases.contains(&t) && outer_aliases.contains(&t) {
                        ControlFlow::Break(())
                    } else {
                        ControlFlow::Continue(())
                    }
                }
                Expr::Identifier(id) => {
                    unqual.push(id.value.to_ascii_lowercase());
                    ControlFlow::Continue(())
                }
                _ => ControlFlow::Continue(()),
            })
            .is_break()
            {
                def_corr = true;
                return ControlFlow::<()>::Break(());
            }
            if !unqual.is_empty() {
                checks.push((q.body.clone(), unqual, !is_sel));
            }
        }
        ControlFlow::<()>::Continue(())
    });
    if def_corr {
        return true;
    }
    for (body, unqual, unk) in checks {
        if unk {
            return true;
        }
        let inner_cols = collect_set_expr_cols(ctx, tx, &body, ctes, &HashMap::new(), 0).await;
        if unqual.iter().any(|id| !inner_cols.contains(id)) {
            return true;
        }
    }
    false
}
fn collect_set_expr_cols<'a>(
    ctx: &'a ExecCtx<'a>,
    tx: Option<&'a Transaction>,
    body: &'a SetExpr,
    ctes: &'a CteMap,
    extra_ctes: &'a HashMap<String, HashSet<String>>,
    depth: usize,
) -> Pin<Box<dyn Future<Output = HashSet<String>> + Send + 'a>> {
    Box::pin(async move {
        let mut cols = HashSet::new();
        if depth > 8 {
            return cols;
        }
        match body {
            SetExpr::Select(sel) => {
                for twj in &sel.from {
                    for f in
                        std::iter::once(&twj.relation).chain(twj.joins.iter().map(|j| &j.relation))
                    {
                        match f {
                            TableFactor::Table { name, .. } => {
                                let Ok((eff_db, tn_raw)) = resolve_db_and_table(ctx.database, name)
                                else {
                                    continue;
                                };
                                let tn = tn_raw.to_ascii_lowercase();
                                if name.0.len() == 1
                                    && let Some(ec) = extra_ctes.get(&tn)
                                {
                                    cols.extend(ec.iter().cloned());
                                } else if name.0.len() == 1
                                    && let Some(entry) = ctes.get(&tn)
                                {
                                    for c in &entry.0 {
                                        cols.insert(c.name.to_ascii_lowercase());
                                    }
                                } else if let Ok(Some(s)) = ctx
                                    .catalog
                                    .get_table_arc_at(
                                        ctx.tenant.tenant_id,
                                        &eff_db,
                                        &tn,
                                        tx,
                                        ctx.catalog_lsn(tx),
                                    )
                                    .await
                                {
                                    for c in &s.columns {
                                        cols.insert(c.name.to_ascii_lowercase());
                                    }
                                } else if let Ok(Some(v)) = ctx
                                    .catalog
                                    .get_view_at(
                                        ctx.tenant.tenant_id,
                                        &eff_db,
                                        &tn,
                                        tx,
                                        ctx.catalog_lsn(tx),
                                    )
                                    .await
                                {
                                    if !v.columns.is_empty() {
                                        cols.extend(
                                            v.columns.iter().map(|c| c.to_ascii_lowercase()),
                                        );
                                    } else if let Ok(vq) =
                                        parse_view_query_cached(&tn, &v.query_sql)
                                    {
                                        let mut vctx = *ctx;
                                        vctx.database = &eff_db;
                                        cols.extend(
                                            collect_query_output_cols(
                                                &vctx,
                                                tx,
                                                &vq,
                                                &CteMap::new(),
                                                &HashMap::new(),
                                                depth + 1,
                                            )
                                            .await,
                                        );
                                    }
                                }
                            }
                            TableFactor::Derived {
                                subquery, alias, ..
                            } => {
                                if let Some(a) = alias
                                    && !a.columns.is_empty()
                                {
                                    cols.extend(
                                        a.columns
                                            .iter()
                                            .map(|c| ident_name(&c.name).to_ascii_lowercase()),
                                    );
                                } else {
                                    cols.extend(
                                        collect_query_output_cols(
                                            ctx,
                                            tx,
                                            subquery,
                                            ctes,
                                            extra_ctes,
                                            depth + 1,
                                        )
                                        .await,
                                    );
                                }
                            }
                            _ => {}
                        }
                    }
                }
            }
            SetExpr::Query(q) => cols
                .extend(collect_query_output_cols(ctx, tx, q, ctes, extra_ctes, depth + 1).await),
            SetExpr::SetOperation { left, right, .. } => {
                cols.extend(
                    collect_set_expr_cols(ctx, tx, left, ctes, extra_ctes, depth + 1).await,
                );
                cols.extend(
                    collect_set_expr_cols(ctx, tx, right, ctes, extra_ctes, depth + 1).await,
                );
            }
            _ => {}
        }
        cols
    })
}
fn collect_query_output_cols<'a>(
    ctx: &'a ExecCtx<'a>,
    tx: Option<&'a Transaction>,
    query: &'a Query,
    ctes: &'a CteMap,
    extra_ctes: &'a HashMap<String, HashSet<String>>,
    depth: usize,
) -> Pin<Box<dyn Future<Output = HashSet<String>> + Send + 'a>> {
    Box::pin(async move {
        let mut out = HashSet::new();
        if depth > 8 {
            return out;
        }
        let mut local_ctes = extra_ctes.clone();
        if let Some(with) = &query.with {
            for cte in &with.cte_tables {
                let cn = ident_name(&cte.alias.name).to_ascii_lowercase();
                let cc = if !cte.alias.columns.is_empty() {
                    cte.alias
                        .columns
                        .iter()
                        .map(|c| ident_name(&c.name).to_ascii_lowercase())
                        .collect()
                } else {
                    collect_query_output_cols(ctx, tx, &cte.query, ctes, &local_ctes, depth + 1)
                        .await
                };
                local_ctes.insert(cn, cc);
            }
        }
        match &*query.body {
            SetExpr::Select(sel) => {
                let mut has_star = false;
                for item in &sel.projection {
                    match item {
                        SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _) => {
                            has_star = true
                        }
                        SelectItem::UnnamedExpr(e) => {
                            out.insert(infer_expr_name(e).to_ascii_lowercase());
                        }
                        SelectItem::ExprWithAlias { alias, .. } => {
                            out.insert(ident_name(alias).to_ascii_lowercase());
                        }
                        SelectItem::ExprWithAliases { aliases, expr } => {
                            out.insert(
                                aliases
                                    .first()
                                    .map(ident_name)
                                    .unwrap_or_else(|| infer_expr_name(expr))
                                    .to_ascii_lowercase(),
                            );
                        }
                    }
                }
                if has_star {
                    out.extend(
                        collect_set_expr_cols(ctx, tx, &query.body, ctes, &local_ctes, depth + 1)
                            .await,
                    );
                }
            }
            SetExpr::Query(q) => out
                .extend(collect_query_output_cols(ctx, tx, q, ctes, &local_ctes, depth + 1).await),
            SetExpr::SetOperation { left, .. } => {
                if let SetExpr::Select(_) = &**left {
                    out.extend(
                        collect_query_output_cols(
                            ctx,
                            tx,
                            &wrap_body_query(left.clone()),
                            ctes,
                            &local_ctes,
                            depth + 1,
                        )
                        .await,
                    );
                } else {
                    out.extend(
                        collect_set_expr_cols(ctx, tx, left, ctes, &local_ctes, depth + 1).await,
                    );
                }
            }
            _ => {}
        }
        out
    })
}
fn empty_query_box() -> Box<Query> {
    Box::new(wrap_body_query(Box::new(SetExpr::Values(
        sqlparser::ast::Values {
            explicit_row: false,
            value_keyword: false,
            rows: Vec::new(),
        },
    ))))
}
#[allow(clippy::too_many_arguments)]
#[derive(Clone, Copy)]
struct OuterBind<'a> {
    ctx: &'a ExecCtx<'a>,
    tx: Option<&'a Transaction>,
    orow: &'a [Datum],
    oscope: &'a RowScope,
    ctes: &'a CteMap,
}
fn bind_outer_refs_in_expr<'a>(
    ob: OuterBind<'a>,
    expr: &'a mut Expr,
    ectes: &'a HashMap<String, HashSet<String>>,
    sa: &'a HashSet<String>,
    sc: &'a HashSet<String>,
) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
    Box::pin(async move {
        let wrap_val = |v: &Datum, coll: Collation| {
            let lit = datum_to_ast_expr(v);
            if matches!(v, Datum::String(_) | Datum::Enum(_, _)) {
                wrap_column_collation(lit, coll)
            } else {
                lit
            }
        };
        let mut subqs: Vec<Box<Query>> = Vec::new();
        let _ = expr_visit_no_subquery_mut(expr, &mut |e| {
            match e {
                Expr::CompoundIdentifier(ids) if ids.len() >= 2 => {
                    let (tbl, col) = (
                        ids[ids.len() - 2].value.as_str(),
                        ids[ids.len() - 1].value.as_str(),
                    );
                    if !sa.contains(&tbl.to_ascii_lowercase())
                        && let Ok(idx) = ob.oscope.resolve(Some(tbl), col)
                        && let Some(v) = ob.orow.get(idx)
                    {
                        *e = wrap_val(
                            v,
                            ob.oscope
                                .collation_of(Some(tbl), col)
                                .unwrap_or(Collation::Utf8mb4Bin),
                        );
                    }
                    return Ok(false);
                }
                Expr::Identifier(id) if !sc.contains(&id.value.to_ascii_lowercase()) => {
                    if let Ok(idx) = ob.oscope.resolve(None, &id.value)
                        && let Some(v) = ob.orow.get(idx)
                    {
                        *e = wrap_val(
                            v,
                            ob.oscope
                                .collation_of(None, &id.value)
                                .unwrap_or(Collation::Utf8mb4Bin),
                        );
                    }
                    return Ok(false);
                }
                Expr::Subquery(sq) | Expr::Exists { subquery: sq, .. } => {
                    subqs.push(std::mem::replace(sq, empty_query_box()));
                    return Ok(false);
                }
                Expr::In {
                    target: InTarget::Subquery(sq),
                    ..
                } => {
                    subqs.push(std::mem::replace(sq, empty_query_box()));
                }
                _ => {}
            }
            Ok(true)
        });
        if !subqs.is_empty() {
            for sq in &mut subqs {
                bind_outer_refs_in_query(ob, sq, ectes, sa, sc).await;
            }
            let mut it = subqs.into_iter();
            let _ = expr_visit_no_subquery_mut(expr, &mut |e| {
                match e {
                    Expr::Subquery(sq) | Expr::Exists { subquery: sq, .. } => {
                        if let Some(q) = it.next() {
                            *sq = q;
                        }
                        return Ok(false);
                    }
                    Expr::In {
                        target: InTarget::Subquery(sq),
                        ..
                    } => {
                        if let Some(q) = it.next() {
                            *sq = q;
                        }
                    }
                    _ => {}
                }
                Ok(true)
            });
        }
    })
}
fn bind_outer_refs_in_set_expr<'a>(
    ob: OuterBind<'a>,
    body: &'a mut SetExpr,
    ectes: &'a HashMap<String, HashSet<String>>,
    pa: &'a HashSet<String>,
    pc: &'a HashSet<String>,
) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
    Box::pin(async move {
        match body {
            SetExpr::Select(sel) => {
                let (mut aliases, mut cols) = (pa.clone(), pc.clone());
                aliases.extend(collect_select_aliases(sel));
                cols.extend(
                    collect_set_expr_cols(
                        ob.ctx,
                        ob.tx,
                        &SetExpr::Select(sel.clone()),
                        ob.ctes,
                        ectes,
                        0,
                    )
                    .await,
                );
                // BUG-104: derived tables live in the outer query's scope (pa, pc), not the
                // current SELECT's own FROM aliases/columns, so they never shadow outer references.
                for twj in &mut sel.from {
                    if let TableFactor::Derived { subquery, .. } = &mut twj.relation {
                        bind_outer_refs_in_query(ob, subquery, ectes, pa, pc).await;
                    }
                    for j in &mut twj.joins {
                        if let TableFactor::Derived { subquery, .. } = &mut j.relation {
                            bind_outer_refs_in_query(ob, subquery, ectes, pa, pc).await;
                        }
                        if let JoinOperator::Inner(JoinConstraint::On(e))
                        | JoinOperator::Join(JoinConstraint::On(e))
                        | JoinOperator::CrossJoin(JoinConstraint::On(e))
                        | JoinOperator::LeftOuter(JoinConstraint::On(e))
                        | JoinOperator::Left(JoinConstraint::On(e))
                        | JoinOperator::RightOuter(JoinConstraint::On(e))
                        | JoinOperator::Right(JoinConstraint::On(e))
                        | JoinOperator::FullOuter(JoinConstraint::On(e)) = &mut j.join_operator
                        {
                            bind_outer_refs_in_expr(ob, e, ectes, &aliases, &cols).await;
                        }
                    }
                }
                if let Some(we) = &mut sel.selection {
                    bind_outer_refs_in_expr(ob, we, ectes, &aliases, &cols).await;
                }
                let mut gcols = cols.clone();
                for item in &sel.projection {
                    match item {
                        SelectItem::ExprWithAlias { alias, .. } => {
                            gcols.insert(ident_name(alias).to_ascii_lowercase());
                        }
                        SelectItem::ExprWithAliases { aliases: a, .. } => {
                            if let Some(x) = a.first() {
                                gcols.insert(ident_name(x).to_ascii_lowercase());
                            }
                        }
                        _ => {}
                    }
                }
                if let Some(hv) = &mut sel.having {
                    bind_outer_refs_in_expr(ob, hv, ectes, &aliases, &gcols).await;
                }
                if let GroupByExpr::Expressions(es, _) = &mut sel.group_by {
                    for e in es {
                        bind_outer_refs_in_expr(ob, e, ectes, &aliases, &gcols).await;
                    }
                }
                for item in &mut sel.projection {
                    if let SelectItem::UnnamedExpr(e)
                    | SelectItem::ExprWithAlias { expr: e, .. }
                    | SelectItem::ExprWithAliases { expr: e, .. } = item
                    {
                        bind_outer_refs_in_expr(ob, e, ectes, &aliases, &cols).await;
                    }
                }
            }
            SetExpr::Query(q) => bind_outer_refs_in_query(ob, q, ectes, pa, pc).await,
            SetExpr::SetOperation { left, right, .. } => {
                bind_outer_refs_in_set_expr(ob, left, ectes, pa, pc).await;
                bind_outer_refs_in_set_expr(ob, right, ectes, pa, pc).await;
            }
            _ => {}
        }
    })
}
fn bind_outer_refs_in_query<'a>(
    ob: OuterBind<'a>,
    query: &'a mut Query,
    ectes: &'a HashMap<String, HashSet<String>>,
    pa: &'a HashSet<String>,
    pc: &'a HashSet<String>,
) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
    Box::pin(async move {
        let mut local_ctes = ectes.clone();
        if let Some(with) = &mut query.with {
            for cte in &mut with.cte_tables {
                let cn = ident_name(&cte.alias.name).to_ascii_lowercase();
                let alias_cols = || {
                    cte.alias
                        .columns
                        .iter()
                        .map(|c| ident_name(&c.name).to_ascii_lowercase())
                        .collect::<HashSet<_>>()
                };
                if with.recursive {
                    let pre = if !cte.alias.columns.is_empty() {
                        alias_cols()
                    } else if let SetExpr::SetOperation { left, .. } = &*cte.query.body {
                        collect_query_output_cols(
                            ob.ctx,
                            ob.tx,
                            &wrap_body_query(left.clone()),
                            ob.ctes,
                            &local_ctes,
                            0,
                        )
                        .await
                    } else {
                        collect_query_output_cols(
                            ob.ctx,
                            ob.tx,
                            &cte.query,
                            ob.ctes,
                            &local_ctes,
                            0,
                        )
                        .await
                    };
                    local_ctes.insert(cn.clone(), pre);
                }
                bind_outer_refs_in_query(ob, &mut cte.query, &local_ctes, pa, pc).await;
                let cc = if !cte.alias.columns.is_empty() {
                    alias_cols()
                } else {
                    collect_query_output_cols(ob.ctx, ob.tx, &cte.query, ob.ctes, &local_ctes, 0)
                        .await
                };
                local_ctes.insert(cn, cc);
            }
        }
        bind_outer_refs_in_set_expr(ob, &mut query.body, &local_ctes, pa, pc).await;
        if query.order_by.is_some() {
            let (mut cols, mut aliases) = (pc.clone(), pa.clone());
            cols.extend(
                collect_query_output_cols(ob.ctx, ob.tx, query, ob.ctes, &local_ctes, 0).await,
            );
            cols.extend(
                collect_set_expr_cols(ob.ctx, ob.tx, &query.body, ob.ctes, &local_ctes, 0).await,
            );
            if let SetExpr::Select(sel) = &*query.body {
                aliases.extend(collect_select_aliases(sel));
            }
            if let Some(ob_clause) = &mut query.order_by
                && let OrderByKind::Expressions(es) = &mut ob_clause.kind
            {
                for o in es {
                    bind_outer_refs_in_expr(ob, &mut o.expr, &local_ctes, &aliases, &cols).await;
                }
            }
        }
    })
}
fn wrap_scalar_lit(val: &Datum, col: Collation, coerc: Coercibility) -> Expr {
    let lit = datum_to_ast_expr(val);
    if matches!(val, Datum::String(_) | Datum::Enum(_, _)) {
        if coerc == Coercibility::Explicit {
            wrap_explicit_collation(lit, col)
        } else if col.normalizes_keys() {
            wrap_column_collation(lit, col)
        } else {
            lit
        }
    } else {
        lit
    }
}
fn materialize_subqueries_impl<'a>(
    ctx: &'a ExecCtx<'a>,
    tx: Option<&'a Transaction>,
    mut expr: Expr,
    outer: Option<(&'a [Datum], &'a RowScope)>,
    ctes: &'a CteMap,
    in_sets: &'a mut InSetScope,
) -> Pin<Box<dyn Future<Output = DbResult<Expr>> + Send + 'a>> {
    Box::pin(async move {
        if !expr_has_subquery(&expr) {
            return Ok(expr);
        }
        let (empty_ctes, empty_set) = (HashMap::new(), HashSet::new());
        macro_rules! mat { ($e:expr) => { materialize_subqueries_impl(ctx, tx, $e, outer, ctes, in_sets).await? }; }
        match expr {
            mut orig @ Expr::In {
                target: InTarget::Subquery(_),
                ..
            } => {
                let (raw_inner, mut sq, negated) = match &mut orig {
                    Expr::In {
                        expr,
                        target,
                        negated,
                        ..
                    } => {
                        let InTarget::Subquery(sq) =
                            std::mem::replace(target, InTarget::List(Vec::new()))
                        else {
                            unreachable!()
                        };
                        (
                            std::mem::replace(expr.as_mut(), Expr::Value(Value::Null.into())),
                            sq,
                            *negated,
                        )
                    }
                    _ => unreachable!(),
                };
                let inner = mat!(raw_inner);
                if let Some((orow, oscope)) = outer {
                    let ob = OuterBind {
                        ctx,
                        tx,
                        orow,
                        oscope,
                        ctes,
                    };
                    bind_outer_refs_in_query(ob, &mut sq, &empty_ctes, &empty_set, &empty_set)
                        .await;
                }
                let qout = execute_query_ro_with_ctes(ctx, tx, *sq, ctes).await?;
                // BUG-80 / BUG-102: materialize tuple `(a, b) IN (SELECT x, y ...)` as a flat
                // `InTarget::List` of `Expr::Tuple` rows so `mysql::tuple_in` runs with O(1) AST
                // depth and evaluates each LHS expression once per row.
                if let Expr::Tuple(lhs_exprs) = inner {
                    if qout.out.columns.len() != lhs_exprs.len() {
                        return Err(DbError::SemanticError(format!(
                            "Operand should contain {} column(s)",
                            lhs_exprs.len()
                        )));
                    }
                    if qout.out.rows.is_empty() {
                        return Ok(Expr::Value(Value::Boolean(negated).into()));
                    }
                    let tuple_rows: Vec<Expr> = qout
                        .out
                        .rows
                        .into_iter()
                        .map(|r| {
                            Expr::Tuple(
                                (0..lhs_exprs.len())
                                    .map(|j| {
                                        let val = r.get(j).unwrap_or(&Datum::Null);
                                        wrap_scalar_lit(
                                            val,
                                            qout.collations
                                                .get(j)
                                                .copied()
                                                .unwrap_or(Collation::Utf8mb4Bin),
                                            qout.coercibilities
                                                .get(j)
                                                .copied()
                                                .unwrap_or(Coercibility::Column),
                                        )
                                    })
                                    .collect(),
                            )
                        })
                        .collect();
                    if let Expr::In { expr, target, .. } = &mut orig {
                        **expr = Expr::Tuple(lhs_exprs);
                        *target = InTarget::List(tuple_rows);
                    }
                    return Ok(orig);
                }
                if qout.out.columns.len() != 1 {
                    return Err(DbError::SemanticError(
                        "Operand should contain 1 column(s)".into(),
                    ));
                }
                let info = (
                    qout.collations
                        .first()
                        .copied()
                        .unwrap_or(Collation::Utf8mb4Bin),
                    qout.coercibilities
                        .first()
                        .copied()
                        .unwrap_or(Coercibility::Column),
                );
                let items: Vec<Datum> = qout
                    .out
                    .rows
                    .into_iter()
                    .map(|mut r| {
                        if r.is_empty() {
                            Datum::Null
                        } else {
                            r.swap_remove(0)
                        }
                    })
                    .collect();
                Ok(make_in_set_expr(
                    inner,
                    in_sets.register_with_collation_info(items, info),
                    negated,
                ))
            }
            Expr::Exists {
                mut subquery,
                negated,
            } => {
                if let Some((orow, oscope)) = outer {
                    let ob = OuterBind {
                        ctx,
                        tx,
                        orow,
                        oscope,
                        ctes,
                    };
                    bind_outer_refs_in_query(
                        ob,
                        &mut subquery,
                        &empty_ctes,
                        &empty_set,
                        &empty_set,
                    )
                    .await;
                }
                // R2-06: EXISTS only needs 1 matching row — inject LIMIT 1 (and drop ORDER BY when no OFFSET).
                if subquery.fetch.is_none() {
                    match &mut subquery.limit_clause {
                        None => {
                            subquery.order_by = None;
                            subquery.limit_clause = Some(LimitClause::LimitOffset {
                                limit: Some(Expr::Value(Value::Number("1".into(), false).into())),
                                offset: None,
                                limit_by: Vec::new(),
                            });
                        }
                        Some(LimitClause::LimitOffset { limit, offset, .. }) if limit.is_none() => {
                            if offset.is_none() {
                                subquery.order_by = None;
                            }
                            *limit = Some(Expr::Value(Value::Number("1".into(), false).into()));
                        }
                        _ => {}
                    }
                }
                Ok(Expr::Value(
                    Value::Boolean(
                        !execute_query_ro_with_ctes(ctx, tx, *subquery, ctes)
                            .await?
                            .out
                            .rows
                            .is_empty()
                            ^ negated,
                    )
                    .into(),
                ))
            }
            Expr::Subquery(mut sq) => {
                if let Some((orow, oscope)) = outer {
                    let ob = OuterBind {
                        ctx,
                        tx,
                        orow,
                        oscope,
                        ctes,
                    };
                    bind_outer_refs_in_query(ob, &mut sq, &empty_ctes, &empty_set, &empty_set)
                        .await;
                }
                let qout = execute_query_ro_with_ctes(ctx, tx, *sq, ctes).await?;
                if qout.out.columns.len() != 1 {
                    return Err(DbError::SemanticError(
                        "Operand should contain 1 column(s)".into(),
                    ));
                }
                if qout.out.rows.len() > 1 {
                    return Err(DbError::SemanticError(
                        "scalar subquery returned more than 1 row".into(),
                    ));
                }
                let val = qout
                    .out
                    .rows
                    .first()
                    .and_then(|r| r.first())
                    .unwrap_or(&Datum::Null);
                Ok(wrap_scalar_lit(
                    val,
                    qout.collations
                        .first()
                        .copied()
                        .unwrap_or(Collation::Utf8mb4Bin),
                    qout.coercibilities
                        .first()
                        .copied()
                        .unwrap_or(Coercibility::Column),
                ))
            }
            Expr::Case {
                case_token,
                end_token,
                operand,
                conditions,
                else_result,
            } => {
                let operand = match operand {
                    Some(o) => Some(Box::new(mat!(*o))),
                    None => None,
                };
                let (empty_sc, (er, es, can_now)) = (
                    RowScope::default(),
                    match outer {
                        Some((r, s)) => (r, s, true),
                        None => (&[][..], &RowScope::default(), false),
                    },
                );
                let es = if can_now { es } else { &empty_sc };
                let op_eval = match operand.as_deref() {
                    Some(o) => match eval_expr(o, er, es) {
                        Ok(v) => Some(Ok((v, expr_collation_info(o, es)))),
                        Err(e) if can_now => return Err(e),
                        Err(_) => Some(Err(())),
                    },
                    None => None,
                };
                let (mut sc, mut nc) = (
                    !matches!(op_eval, Some(Err(()))),
                    Vec::with_capacity(conditions.len()),
                );
                for mut cw in conditions {
                    cw.condition = mat!(cw.condition);
                    if sc {
                        match eval_expr(&cw.condition, er, es) {
                            Ok(cv) => {
                                if match &op_eval {
                                    Some(Ok((ov, oc))) => {
                                        !ov.is_null()
                                            && !cv.is_null()
                                            && cmp_datum_collation(
                                                ov,
                                                &cv,
                                                combine_collation_info(
                                                    *oc,
                                                    expr_collation_info(&cw.condition, es),
                                                )
                                                .0,
                                            ) == Ordering::Equal
                                    }
                                    None => cv.as_bool() == Some(true),
                                    Some(Err(())) => false,
                                } {
                                    return Ok(mat!(cw.result));
                                }
                            }
                            Err(e) if can_now => return Err(e),
                            Err(_) => {
                                sc = false;
                                cw.result = mat!(cw.result);
                            }
                        }
                    } else {
                        cw.result = mat!(cw.result);
                    }
                    nc.push(cw);
                }
                if sc {
                    return Ok(match else_result {
                        Some(e) => mat!(*e),
                        None => Expr::Value(Value::Null.into()),
                    });
                }
                Ok(Expr::Case {
                    case_token,
                    end_token,
                    operand,
                    conditions: nc,
                    else_result: match else_result {
                        Some(e) => Some(Box::new(mat!(*e))),
                        None => None,
                    },
                })
            }
            Expr::Function(mut f)
                if f.over.is_none()
                    && f.filter.is_none()
                    && matches!(
                        object_name_last(&f.name).to_ascii_uppercase().as_str(),
                        "IF" | "COALESCE" | "IFNULL"
                    )
                    && matches!(&f.args, FunctionArguments::List(l) if l.args.iter().all(|a| matches!(a, FunctionArg::Unnamed(FunctionArgExpr::Expr(_))))) =>
            {
                let (fname, empty_sc) = (
                    object_name_last(&f.name).to_ascii_uppercase(),
                    RowScope::default(),
                );
                let (er, es, can_now) = match outer {
                    Some((r, s)) => (r, s, true),
                    None => (&[][..], &empty_sc, false),
                };
                let FunctionArguments::List(ref mut list) = f.args else {
                    unreachable!()
                };
                let mut raw: Vec<Expr> = std::mem::take(&mut list.args)
                    .into_iter()
                    .map(|a| match a {
                        FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => e,
                        _ => unreachable!(),
                    })
                    .collect();
                if fname == "IF" && raw.len() == 3 {
                    let (ce, te, ee) = (mat!(raw.remove(0)), raw.remove(0), raw.remove(0));
                    match eval_expr(&ce, er, es) {
                        Ok(cv) => {
                            return Ok(mat!(if cv.as_bool() == Some(true) { te } else { ee }));
                        }
                        Err(e) if can_now => return Err(e),
                        Err(_) => {
                            list.args = [ce, mat!(te), mat!(ee)]
                                .into_iter()
                                .map(|e| FunctionArg::Unnamed(FunctionArgExpr::Expr(e)))
                                .collect();
                            return Ok(Expr::Function(f));
                        }
                    }
                } else if matches!(fname.as_str(), "COALESCE" | "IFNULL") && !raw.is_empty() {
                    let (mut kept, mut sc) = (Vec::with_capacity(raw.len()), true);
                    for a in raw {
                        let m = mat!(a);
                        if sc {
                            match eval_expr(&m, er, es) {
                                Ok(v) if !v.is_null() => {
                                    let (col, coerc) = expr_collation_info(&m, es);
                                    return Ok(wrap_scalar_lit(&v, col, coerc));
                                }
                                Ok(_) => {}
                                Err(e) if can_now => return Err(e),
                                Err(_) => {
                                    sc = false;
                                    kept.push(FunctionArg::Unnamed(FunctionArgExpr::Expr(m)));
                                }
                            }
                        } else {
                            kept.push(FunctionArg::Unnamed(FunctionArgExpr::Expr(m)));
                        }
                    }
                    if sc {
                        return Ok(Expr::Value(Value::Null.into()));
                    }
                    list.args = kept;
                    return Ok(Expr::Function(f));
                }
                for a in &mut raw {
                    let o = std::mem::replace(a, Expr::Value(Value::Null.into()));
                    *a = mat!(o);
                }
                list.args = raw
                    .into_iter()
                    .map(|e| FunctionArg::Unnamed(FunctionArgExpr::Expr(e)))
                    .collect();
                Ok(Expr::Function(f))
            }
            _ => {
                let mut slots = Vec::new();
                let is_target = |e: &Expr| {
                    matches!(
                        e,
                        Expr::Subquery(_)
                            | Expr::Exists { .. }
                            | Expr::In {
                                target: InTarget::Subquery(_),
                                ..
                            }
                            | Expr::Case { .. }
                    ) || matches!(e, Expr::Function(f) if f.over.is_none() && f.filter.is_none() && matches!(object_name_last(&f.name).to_ascii_uppercase().as_str(), "IF" | "COALESCE" | "IFNULL"))
                };
                let _ = expr_visit_no_subquery_mut(&mut expr, &mut |e| {
                    if is_target(e) && expr_has_subquery(e) {
                        let tag = format!("__smdb_mat_{}", slots.len());
                        slots.push((
                            tag.clone(),
                            std::mem::replace(e, Expr::Identifier(Ident::new(tag))),
                        ));
                        return Ok(false);
                    }
                    Ok(true)
                });
                if !slots.is_empty() {
                    let mut done = HashMap::with_capacity(slots.len());
                    for (tag, sub) in slots {
                        done.insert(tag, mat!(sub));
                    }
                    let _ = expr_visit_no_subquery_mut(&mut expr, &mut |e| {
                        if let Expr::Identifier(id) = e
                            && let Some(rep) = done.remove(&id.value)
                        {
                            *e = rep;
                            return Ok(false);
                        }
                        Ok(true)
                    });
                }
                Ok(expr)
            }
        }
    })
}
async fn execute_query_ro_with_ctes(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    query: Query,
    ctes: &CteMap,
) -> DbResult<QueryOut> {
    if !query.locks.is_empty() {
        return Err(DbError::Unsupported("locking clause FOR UPDATE/FOR SHARE is not allowed in subqueries, views, or derived tables".into()));
    }
    let mut temp = tx.map(snapshot_tx_for_dml);
    let res = execute_query_with_ctes(ctx, temp.as_mut(), query, ctes).await;
    if let (Some(orig), Some(t)) = (tx, temp.as_ref()) {
        orig.observe_read_ts(t.max_observed_read_ts());
    }
    res
}
fn eval_strict_limit(e: &Expr, what: &str) -> DbResult<usize> {
    if expr_has_subquery(e) {
        return Err(DbError::SemanticError(format!(
            "{what} cannot contain a subquery"
        )));
    }
    match eval_expr(e, &[], &RowScope::default())? {
        Datum::Int64(i) if i >= 0 => Ok(i as usize),
        Datum::Int64(_) => Err(DbError::SemanticError(format!("{what} cannot be negative"))),
        Datum::UInt64(u) => Ok(usize::try_from(u).unwrap_or(usize::MAX)),
        Datum::Decimal(d) if d.fract().is_zero() && !d.is_sign_negative() => Ok(d
            .to_u128()
            .map_or(usize::MAX, |u| usize::try_from(u).unwrap_or(usize::MAX))),
        Datum::Decimal(d) if d.fract().is_zero() => {
            Err(DbError::SemanticError(format!("{what} cannot be negative")))
        }
        Datum::WideDecimal(ref d) if d.is_integer() => {
            if d.sign() == bigdecimal::num_bigint::Sign::Minus {
                Err(DbError::SemanticError(format!("{what} cannot be negative")))
            } else {
                Ok(d.to_u128()
                    .map_or(usize::MAX, |u| usize::try_from(u).unwrap_or(usize::MAX)))
            }
        }
        _ => Err(DbError::SemanticError(format!(
            "{what} must be a non-negative integer"
        ))),
    }
}
fn parse_limit_offset(q: &Query) -> DbResult<(usize, Option<usize>)> {
    let (offset, mut limit) = match &q.limit_clause {
        Some(LimitClause::LimitOffset { limit, offset, .. }) => (
            match offset {
                Some(o) => eval_strict_limit(&o.value, "OFFSET")?,
                None => 0,
            },
            match limit {
                Some(l) => Some(eval_strict_limit(l, "LIMIT")?),
                None => None,
            },
        ),
        Some(LimitClause::OffsetCommaLimit { offset, limit }) => (
            eval_strict_limit(offset, "OFFSET")?,
            Some(eval_strict_limit(limit, "LIMIT")?),
        ),
        None => (0, None),
    };
    if let Some(fetch) = &q.fetch {
        if fetch.with_ties || fetch.percent {
            return Err(DbError::Unsupported(
                "FETCH ... WITH TIES / PERCENT is not supported".into(),
            ));
        }
        let fn_n = match &fetch.quantity {
            Some(e) => eval_strict_limit(e, "FETCH")?,
            None => 1,
        };
        limit = Some(limit.map_or(fn_n, |l| l.min(fn_n)));
    }
    Ok((offset, limit))
}
fn extract_table_name_and_alias(f: &TableFactor) -> DbResult<(String, Option<String>)> {
    match f {
        TableFactor::Table { name, alias, .. } => Ok((
            object_name_last(name),
            alias.as_ref().map(|a| ident_name(&a.name)),
        )),
        o => Err(DbError::Unsupported(format!(
            "expected table reference, got {o}"
        ))),
    }
}
fn assignment_col_name(t: &AssignmentTarget) -> DbResult<String> {
    match t {
        AssignmentTarget::ColumnName(o) => Ok(object_name_last(o)),
        o => Err(DbError::Unsupported(format!("assignment target {o}"))),
    }
}
fn assignment_col_table_checked(t: &AssignmentTarget, eff_rel: &str) -> DbResult<String> {
    match t {
        AssignmentTarget::ColumnName(o) => {
            if o.0.len() == 2
                && !o.0[0]
                    .to_string()
                    .trim_matches('`')
                    .eq_ignore_ascii_case(eff_rel)
            {
                Err(DbError::ColumnNotFound(o.to_string()))
            } else {
                Ok(object_name_last(o))
            }
        }
        o => Err(DbError::Unsupported(format!("assignment target {o}"))),
    }
}
fn infer_expr_name(e: &Expr) -> String {
    match e {
        Expr::Identifier(id) => id.value.clone(),
        Expr::CompoundIdentifier(ids) => ids
            .last()
            .map_or_else(|| e.to_string(), |i| i.value.clone()),
        o => o.to_string(),
    }
}
fn collect_select_ref_exprs<'a>(sel: &'a Select, ob: Option<&'a OrderBy>) -> (bool, Vec<&'a Expr>) {
    let (mut star, mut exprs) = (false, Vec::new());
    for it in &sel.projection {
        match it {
            SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _) => star = true,
            SelectItem::UnnamedExpr(e)
            | SelectItem::ExprWithAlias { expr: e, .. }
            | SelectItem::ExprWithAliases { expr: e, .. } => exprs.push(e),
        }
    }
    for twj in &sel.from {
        for j in &twj.joins {
            if let Some(e) = join_on_expr(&j.join_operator) {
                exprs.push(e);
            }
        }
    }
    if let Some(we) = &sel.selection {
        exprs.push(we);
    }
    if let GroupByExpr::Expressions(ge, _) = &sel.group_by {
        exprs.extend(ge.iter());
    }
    if let Some(hv) = &sel.having {
        exprs.push(hv);
    }
    if let Some(ob) = ob
        && let OrderByKind::Expressions(oes) = &ob.kind
    {
        exprs.extend(oes.iter().map(|o| &o.expr));
    }
    (star, exprs)
}

#[test]
fn grouped_integer_sum_preserves_values_outside_decimal_range() {
    let first_wide = Decimal::MAX.mantissa() + 1;
    for sum in [first_wide, -first_wide, i128::MAX, i128::MIN] {
        assert_eq!(i128_to_sum_datum(sum).as_big_decimal(), Some(sum.into()));
    }
}
