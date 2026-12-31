use crate::cbo::{
    AutoAnalyzeTracker, CboAccessChoice, PhysicalJoinKind, choose_access_path_cbo,
    choose_physical_join, compute_table_stats_storage, estimate_filter_selectivity,
};
use crate::constraints::{
    check_table_constraints, enforce_parent_foreign_keys, enforce_parent_foreign_keys_batch,
    enforce_parent_foreign_keys_delete_batch, validate_child_foreign_keys, validate_fk_for_existing_rows_batched,
};
use crate::dist_plan::check_not_internal_gidx;
use crate::expr::{
    Coercibility as Coerc, ColumnBinding, CompiledExpr, CompiledPred, EqKey, InSetScope,
    MAX_BOUND_AST_BYTES, RowScope as Scope, bind_params, cmp_datum_collation, cmp_datum_sort,
    combine_collation_info, datum_ast_bytes, datum_to_ast_expr, datum_to_jsonb_value,
    eval_binary_datum, eval_expr, eval_predicate, expr_any_no_subquery, expr_collation, expr_collation_info,
    expr_contains_agg, expr_has_subquery, expr_visit_no_subquery_mut, fn_arg_exprs, ident_name,
    is_agg_fn_name, is_deterministic_expr, make_in_set_expr, make_quant_expr, make_tuple_in_set_expr, normalize_datum_for_collation,
    object_name_last, sql_type_to_data_type, try_resolve_col, update_exact_col_flags, wrap_column_collation, wrap_explicit_collation,
};
use crate::info_schema::{
    apply_show_where, col_key_and_extra, execute_show_charset, execute_show_collation,
    execute_show_count_errors, execute_show_count_warnings, execute_show_errors,
    execute_show_events, execute_show_grants, execute_show_indexes_with_filter,
    execute_show_processlist, execute_show_routine_status, execute_show_status,
    execute_show_table_status_with_filter, execute_show_triggers_with_filter,
    execute_show_variables, execute_show_warnings, extract_show_like_pattern,
    load_information_schema_table, match_show_like, simple_out as simple_rows_out,
};
use crate::parser::{ExtendedCommand, format_mysql_node, parse_mysql_sql};
use crate::planner::{
    AccessPath as Ap, InvertedPred, RangeBound as Rb, choose_access_path, choose_access_path_for,
    collect_and_conjuncts as collect_top_and_conjuncts, collect_referenced_col_ids,
    exact_eq_cast_for_collation, explicit_collation_conflicts, unique_btree_null_complete,
};
use crate::qos::{QueryQos, approx_row_bytes};
use crate::row_io::{
    BlobReadMode, apply_row_update, backfill_index, build_index_def, cast_column,
    decode_row_from_cells, decode_row_with_mask, decode_row_with_pruning, delete_row_and_indexes,
    encode_table_pk_suffix, find_all_unique_conflict_pks, find_unique_conflict_pk,
    generated_col_eval_order, parse_inverted_index_options, parse_single_expr,
    populate_generated_columns, populate_generated_columns_best_effort, table_scope, write_row_and_indexes_with_epk,
};
use crate::triggers::{fire_triggers, validate_trigger_statements};
use crate::unnest::{
    CorrEq, ScalarAggKind, ScalarProjKind, UnnestSpec, apply_exists_unnest, apply_in_unnest,
    apply_scalar_agg_cmp_unnest, build_scalar_proj_map, has_json_corr_values, lookup_scalar_proj, try_plan_scalar_proj_unnest, try_plan_where_unnest,
};
use crate::window::{evaluate_windows, expr_has_window, projection_has_window};
use bytes::{Bytes, BytesMut};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use simpledb_catalog::{
    CatalogManager, CheckConstraintDef, ColumnDef as Col, ForeignKeyDef, GeneratedColumnDef,
    IndexDef as Idx, IndexKind as Ik, IndexKind, IndexState as Is, ReferentialAction,
    TableSchema as Schema, TableSchema, TableStats, TenantRegistry, TriggerEvent, TriggerSchema, TriggerTiming, ViewSchema,
};
use simpledb_common::codec::{
    BlobRef, StoredCell, decode_datum_memcomparable, decode_row_cells_bytes, encode_blob_key,
    encode_canonical_json_val, encode_datum_memcomparable, encode_index_prefix,
    encode_inverted_index_prefix, encode_inverted_path_prefix, encode_inverted_val_prefix,
    encode_jpath_prefix, encode_pk_suffix, encode_row_key_from_pk_bytes, encode_table_all_data_prefix, encode_table_db_prefix, encode_table_key,
    encode_table_row_prefix, extract_pk_from_inverted_key, prefix_end, try_encode_row_cells,
};
use simpledb_common::jsonb::{CanonicalJsonVal as Jv, Jsonb};
use simpledb_common::{
    Collation as Coll, ColumnMeta, DataType as Dt, Datum as D, Datum, DbError, DbResult,
    IsolationLevel, Lsn, Privilege as P, Row, TableId, TenantContext, TenantId, dec_json, enc_json,
};
use simpledb_storage::{StorageEngine, TenantScopedStorage};
use simpledb_txn::{LockManager, LockMode as Lm, Transaction as Tx, Transaction};
use sqlparser::ast::{
    AlterColumnOperation as Aco, AlterIndexOperation, AlterTableOperation as Ato, Analyze,
    Assignment, AssignmentTarget, BinaryOperator as Bo, ColumnOption as Co, CreateIndex,
    CreateTable, DataType as AstDt, Delete, Distinct, DuplicateTreatment, Expr as E, Expr,
    FromTable, Function, FunctionArg, FunctionArgExpr, FunctionArguments, GroupByExpr, Ident,
    InTarget, Insert, Join, JoinConstraint as Jc, JoinOperator as Jo, LimitClause, LockType,
    MySQLColumnPosition, ObjectName, ObjectType, OnInsert, OrderBy, OrderByExpr as Obe,
    OrderByKind, OrderBySort, Query, RenameTableNameKind, Select, SelectItem as Si,
    SelectItemQualifiedWildcardKind, SetExpr as Se, SetOperator, SetQuantifier, ShowCreateObject,
    Statement as Stmt, Statement, TableAlias, TableConstraint as Tc, TableFactor as Tf,
    TableObject, TableWithJoins as Twj, TriggerEvent as AstTriggerEvent, TriggerPeriod, Update, Use, Value, visit_expressions, visit_expressions_mut,
};
use std::borrow::Cow;
use std::cmp::Ordering as Ord;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::future::Future;
use std::ops::ControlFlow as Cf;
use std::pin::Pin;
use std::sync::Arc;
macro_rules! items { ($($i:item)*) => { $($i)* }; }
macro_rules! fns {
    ($($(#[$m:meta])* $v:vis fn $n:ident $(<$($lt:lifetime),*>)? ($($a:tt)*) $(-> $r:ty)? $b:block)*) => {
        $($(#[$m])* $v fn $n $(<$($lt),*>)? ($($a)*) $(-> $r)? $b)*
    };
}
macro_rules! afns {
    ($($(#[$m:meta])* $v:vis async fn $n:ident $(<$($lt:lifetime),*>)? ($($a:tt)*) $(-> $r:ty)? $b:block)*) => {
        $($(#[$m])* $v async fn $n $(<$($lt),*>)? ($($a)*) $(-> $r)? $b)*
    };
}
type Ctx<'a> = ExecCtx<'a>;
type Out = ExecutionOutput;
type Res<T> = DbResult<T>;
type CteMap = HashMap<String, Arc<(Vec<ColumnMeta>, Vec<Coll>, Vec<Row>)>>;
type Rel = (Vec<Row>, Scope, Vec<Dt>);
type Side<'a> = (&'a [Dt], &'a Scope);
type BoxFut<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
type OptTx<'a> = Option<&'a Tx>;
type OptMutTx<'a> = Option<&'a mut Tx>;
type ArcSchema = Arc<Schema>;
type RowCells = (Vec<StoredCell>, Row);
type StrSet = HashSet<String>;
type ColSet<'a> = Option<&'a HashSet<u16>>;
type Kv = (Bytes, Bytes);
type OptU = Option<usize>;
type Page = (bool, usize, OptU);
type BaseTbl = (ArcSchema, Option<String>);
type RowDec<'a> = (&'a Schema, &'a [u8], &'a Bytes, Option<&'a [bool]>);
type Kr<'a> = (&'a Bytes, &'a Bytes);
type OptCells = Option<RowCells>;
type MutExec<'a> = (&'a Ctx<'a>, OptMutTx<'a>, &'a CteMap);
type QFut<'a> = BoxFut<'a, Res<QueryOut>>;
#[derive(Clone, Copy)]
struct QEnv<'a>(&'a Ctx<'a>, OptTx<'a>, &'a CteMap);
const MAX_RECURSIVE_CTE_ITERS: usize = 1000;
const MAX_VIEW_DEPTH: usize = if cfg!(debug_assertions) { 6 } else { 16 };
const MAX_QUERY_DEPTH: usize = if cfg!(debug_assertions) { 6 } else { 24 };
const INLJ_MAX_DRIVING_ROWS: usize = 4096;
macro_rules! ensure { ($c:expr, $e:expr) => { if !($c) { return Err($e); } }; }
macro_rules! ret_if { ($c:expr => $v:expr) => { if $c { return $v; } }; ($c:expr) => { if $c { return Ok(None); } }; }
macro_rules! cont_if { ($c:expr) => { if $c { continue; } }; }
macro_rules! brk_if { ($c:expr) => { if $c { break; } }; }
macro_rules! sem_err { ($($t:tt)*) => { DbError::SemanticError(format!($($t)*)) }; }
macro_rules! unsup { ($($t:tt)*) => { DbError::Unsupported(format!($($t)*)) }; }

mod agg_subquery;
mod ddl;
mod dml;
mod explain;
pub(crate) mod fast_write;
mod join;
mod query;
mod scan;
mod temp;
use {agg_subquery::*, ddl::*, dml::*, explain::*, join::*, query::*, scan::*};
pub(crate) use agg_subquery::eval_strict_limit;
pub(crate) use ddl::{classify_functional_or_mv_index, create_temp_index, truncate_target};
pub use ddl::{
    PartitionAddSpec, apply_alter_table_option, execute_alter_table_add_partition,
    execute_alter_table_convert_charset, execute_alter_table_drop_partition,
    execute_alter_table_index_visibility, execute_alter_table_truncate_partition,
};
pub(crate) use scan::{ap_key_ranges as scan_ap_key_ranges, btree_epk as scan_btree_epk};
fns! {
    fn eq_ci(a: &str, b: &str) -> bool { a.eq_ignore_ascii_case(b) }
    fn lc(s: &str) -> String { s.to_ascii_lowercase() }
    fn uc(s: &str) -> String { s.to_ascii_uppercase() }
    fn obj_uc(o: &ObjectName) -> String { uc(&object_name_last(o)) }
    fn null_expr() -> E { E::Value(Value::Null.into()) }
    fn col_meta(name: impl Into<String>, ty: impl Into<String>) -> ColumnMeta { ColumnMeta::simple(name, ty) }
    fn col_bind(ta: Option<String>, cn: String, idx: usize, col: Coll) -> ColumnBinding {
        ColumnBinding { table_alias: ta, col_name: cn, index: idx, collation: col }
    }
    fn scope_colls(s: &Scope) -> Vec<Coll> { s.bindings.iter().map(|b| b.collation).collect() }
    fn dstr(s: impl Into<String>) -> D { D::String(s.into()) }
    fn pend(p: &[u8]) -> Bytes { prefix_end(p).unwrap() }
}
items! { fn finish_sp<T>(tx: &mut Tx, sp: usize, r: Res<T>) -> Res<T> { if r.is_err() { tx.rollback_to(sp); } r } }
fns! {
    fn need_tx<'a>(tx: OptMutTx<'a>) -> Res<&'a mut Tx> { tx.ok_or(DbError::ReadOnly) }
    fn subst_tags(expr: &mut E, mut done: HashMap<String, E>) {
        let _ = expr_visit_no_subquery_mut(expr, &mut |e| {
            if let E::Identifier(id) = e && let Some(rep) = done.remove(&id.value)
            { *e = rep; return Ok(false); }
            Ok(true)
        });
    }
}
type TagList = Vec<(String, E)>;
fns! {
    fn extract_tagged(e: &mut E, pfx: &str, out: &mut TagList, mut f: impl FnMut(&mut E) -> bool) {
        let _ = expr_visit_no_subquery_mut(e, &mut |sub| {
            if f(sub) {
                let tag = format!("{pfx}{}", out.len()); out.push((tag.clone(), std::mem::replace(sub, E::Identifier(Ident::new(&tag)))));
                return Ok(false);
            }
            Ok(true)
        });
    }
}
#[derive(Debug, Clone)]
pub struct ExecutionOutput {
    pub columns: Vec<ColumnMeta>, pub rows: Vec<Row>, pub rows_affected: u64, pub last_insert_id: Option<u64>,
    pub lsn: Lsn, pub new_database: Option<String>, pub executed_ddl: bool, pub results: Vec<ExecutionOutput>,
    pub exec_profile: Option<crate::qos::ExecProfileSummary>,
    pub rows_changed: Option<u64>,
    pub warnings: Vec<simpledb_common::SqlWarning>,
    pub tx_committed_implicitly: bool,
}

impl ExecutionOutput {
    fns! {
        pub fn empty_ok(lsn: Lsn) -> Self { Self::affected(0, None, lsn) }
        pub fn affected(rows_affected: u64, last_insert_id: Option<u64>, lsn: Lsn) -> Self {
            Self {
                columns: Vec::new(), rows: Vec::new(), rows_affected, last_insert_id,
                lsn, new_database: None, executed_ddl: false, results: Vec::new(), exec_profile: None,
                rows_changed: None, warnings: Vec::new(), tx_committed_implicitly: false,
            }
        }
        fn rows(columns: Vec<ColumnMeta>, rows: Vec<Row>, lsn: Lsn) -> Self { Self { columns, rows,..Self::empty_ok(lsn) } }
    }
}
pub(crate) fn eval_expr_async<'a>(
    expr: &'a E,
    row: &'a [D],
    scope: &'a Scope,
) -> BoxFut<'a, Res<D>> {
    Box::pin(async move {
        if !crate::expr::expr_has_get_lock(expr) {
            return eval_expr(expr, row, scope);
        }
        if let E::Function(f) = expr && eq_ci(&object_name_last(&f.name), "GET_LOCK") {
            let ae = fn_arg_exprs(&f.args);
            let mut vals = Vec::with_capacity(ae.len());
            for &arg in &ae {
                vals.push(eval_expr_async(arg, row, scope).await?);
            }
            return crate::session::get_lock_async(&vals).await;
        }
        let mut cloned = expr.clone();
        let mut tags = Vec::new();
        extract_tagged(&mut cloned, "__gl_", &mut tags, |sub| {
            matches!(sub, E::Function(f) if eq_ci(&object_name_last(&f.name), "GET_LOCK"))
        });
        let mut done = HashMap::with_capacity(tags.len());
        for (tag, call) in tags {
            let val = eval_expr_async(&call, row, scope).await?;
            done.insert(tag, datum_to_ast_expr(&val));
        }
        subst_tags(&mut cloned, done);
        eval_expr(&cloned, row, scope)
    })
}
items! { struct QueryOut { out: Out, collations: Vec<Coll>, coercibilities: Vec<Coerc> } }
impl QueryOut {
    fns! {
        fn new(c: Vec<ColumnMeta>, r: Vec<Row>, cl: Vec<Coll>, co: Vec<Coerc>, lsn: Lsn) -> Self {
            Self { out: Out::rows(c, r, lsn), collations: cl, coercibilities: co }
        }
    }
}
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum LockWait { Wait, NoWait, SkipLocked }
#[derive(Clone, Debug)]
pub(super) struct RowLock { pub(super) mode: Lm, pub(super) wait: LockWait, pub(super) of: Option<String> }
impl RowLock {
    pub(super) fn applies_to(&self, table: &str, alias: Option<&str>) -> bool {
        self.of.as_deref().is_none_or(|o| eq_ci(o, table) || alias.is_some_and(|a| eq_ci(o, a)))
    }
}
#[derive(Clone, Copy)]
pub struct ExecCtx<'a> {
    pub engine: &'a Arc<dyn StorageEngine>, pub scoped: &'a TenantScopedStorage, pub lock_mgr: &'a LockManager, pub catalog: &'a Arc<CatalogManager>,
    pub tenants: &'a TenantRegistry, pub tenant: &'a TenantContext, pub database: &'a str, pub snapshot_lsn: Lsn,
    pub is_as_of: bool, pub blob_inline_threshold: usize, pub inverted_index_hint: bool, pub dml_ignore: bool, pub view_depth: usize,
    pub trigger_depth: usize, pub query_depth: usize, pub qos: &'a QueryQos, pub auto_analyze: Option<&'a Arc<AutoAnalyzeTracker>>,
    pub active_queries: Option<&'a Arc<crate::qos::ActiveQueryRegistry>>,
    pub statement_stats: Option<&'a Arc<dyn crate::qos::StatementStatsProvider>>,
    pub active_txns: usize,
    pub plan_cache_stats: (u64, u64),
}

impl<'a> ExecCtx<'a> {
    fns! {
        pub(crate) fn catalog_as_of(&self) -> Option<Lsn> { self.is_as_of.then_some(self.snapshot_lsn) }
        pub(crate) fn catalog_lsn(&self, tx: Option<&Transaction>) -> Option<Lsn> { (self.is_as_of || tx.is_none()).then_some(self.snapshot_lsn) }
        pub(crate) fn check_timeout(&self) -> DbResult<()> { self.qos.check_deadline() }
        pub(crate) fn charge_mem(&self, bytes: u64) -> DbResult<()> { self.qos.try_alloc(bytes) }
        pub(crate) fn notify_table_write(&self, schema: &Arc<TableSchema>, rows_delta: u64) {
            if let Some(aa) = self.auto_analyze {
                aa.record_write_and_maybe_spawn(self.engine.clone(), self.catalog.clone(), self.tid(), self.database, schema.clone(), rows_delta);
            }
        }
        fn tid(&self) -> TenantId { self.tenant.tenant_id }
        fn max_scan(&self) -> usize { self.tenant.quota.max_scan_rows as usize }
        fn with_db<'b>(&'b self, db: &'b str) -> Ctx<'b> { Ctx { database: db, ..*self } }
        fn check_query_depth(&self) -> Res<()> {
            ensure!(self.query_depth < MAX_QUERY_DEPTH, DbError::QueryLimitExceeded("maximum query nesting depth exceeded".into()));
            Ok(())
        }
        fn deeper(&self) -> Ctx<'a> { Ctx { query_depth: self.query_depth + 1, ..*self } }
        fn priv_check(&self, db: &str, tbl: Option<&str>, p: P) -> Res<()> { self.tenant.check_privilege(db, tbl, p) }
        fn res_priv(&self, obj: &ObjectName, p: P) -> Res<(Cow<'a, str>, String)> {
            let (db, tn) = resolve_db_and_table(self.database, obj)?; self.priv_check(&db, Some(&tn), p)?; Ok((db, tn))
        }
        fn lsn(&self, tx: OptTx<'_>) -> Lsn { tx.map_or(self.snapshot_lsn, |t| t.read_ts) }
        fn can_see_db(&self, db: &str) -> Res<()> {
            let ok = self.tenant.can_see_database(db); ensure!(ok, DbError::Forbidden(format!("access denied to database '{db}'"))); Ok(())
        }
        fn row_pfx(&self, id: TableId) -> Bytes { encode_table_row_prefix(self.tid(), id) }
        fn row_key(&self, id: TableId, epk: &[u8]) -> Bytes { encode_row_key_from_pk_bytes(self.tid(), id, epk) }
        pub(crate) fn charge_row(&self, r: &[D]) -> Res<()> { self.charge_mem(approx_row_bytes(r)) }
        fn tick(&self, i: usize) -> Res<()> { if i & 63 == 0 { self.check_timeout()?; } Ok(()) }
        fn check_scan(&self, n: usize, max_scan: usize) -> Res<()> { self.tick(n)?; check_scan_limit(n, max_scan) }
        fn check_storage_quota(&self, extra: u64) -> Res<()> {
            let m = self.tenant.quota.max_storage_bytes;
            ensure!(self.tenants.approx_storage_bytes(self.tid()).saturating_add(extra) < m, DbError::StorageQuotaExceeded(format!("tenant '{}' exceeded storage quota {m}", self.tenant.tenant_slug))); Ok(())
        }
        fn add_quota(&self, wb: &mut u64, n: u64) -> Res<()> { *wb = wb.saturating_add(n); self.check_storage_quota(*wb) }
    }
    afns! {
        async fn table_at(&self, db: &str, tn: &str, tx: OptTx<'_>) -> Res<Option<Schema>> {
            self.catalog.get_table_at(self.tid(), db, tn, tx, self.catalog_lsn(tx)).await
        }
        async fn table_arc_at(&self, db: &str, tn: &str, tx: OptTx<'_>) -> Res<Option<ArcSchema>> {
            self.catalog.get_local_table_arc_at(self.tid(), db, tn, tx, self.catalog_lsn(tx)).await
        }
        async fn table_for_upd(&self, db: &str, tn: &str, tx: &mut Tx) -> Res<Option<Schema>> {
            let out = self.catalog.get_table_for_update(self.tid(), db, tn, tx, self.lock_mgr).await?;
            if let Some(ref s) = out && s.partition.is_some() {
                return Err(unsup!("partitioned table '{}' must be modified through a distributed Router", s.name));
            }
            Ok(out)
        }
        async fn need_tbl_upd(&self, db: &str, tn: &str, tx: &mut Tx) -> Res<Schema> {
            temp::require_persistent(db, tn)?;
            self.table_for_upd(db, tn, tx).await?.ok_or_else(|| DbError::TableNotFound(tn.into()))
        }
        async fn table_for_dml(&self, db: &str, tn: &str, tx: &mut Tx) -> Res<Option<ArcSchema>> {
            let out = self.catalog.get_table_for_dml(self.tid(), db, tn, tx, self.lock_mgr).await?;
            if let Some(ref s) = out && s.partition.is_some() {
                return Err(unsup!("partitioned table '{}' must be accessed through a distributed Router", s.name));
            }
            Ok(out)
        }
        async fn need_tbl_dml(&self, db: &str, tn: &str, tx: &mut Tx) -> Res<ArcSchema> {
            self.table_for_dml(db, tn, tx).await?.ok_or_else(|| DbError::TableNotFound(tn.into()))
        }
        async fn view_at(&self, db: &str, vn: &str, tx: OptTx<'_>) -> Res<Option<ViewSchema>> {
            self.catalog.get_view_at(self.tid(), db, vn, tx, self.catalog_lsn(tx)).await
        }
        async fn save_schema(&self, s: &Schema, tx: &mut Tx) -> Res<()> { self.catalog.save_table_schema(self.tid(), s, tx, self.lock_mgr).await }
        async fn put(&self, tx: &mut Tx, k: Bytes, v: Bytes) -> Res<()> { tx.put(self.engine, self.scoped, self.lock_mgr, k, v).await }
        async fn del(&self, tx: &mut Tx, k: Bytes) -> Res<()> { tx.delete(self.engine, self.scoped, self.lock_mgr, k).await }
        async fn lock_get(&self, tx: &mut Tx, k: Bytes, m: Lm) -> Res<Option<Bytes>> {
            tx.lock_and_get_latest(self.engine, self.scoped, self.lock_mgr, k, m).await
        }
        async fn lock_get_prov(&self, tx: &mut Tx, k: Bytes, m: Lm) -> Res<(Option<Bytes>, bool)> {
            tx.lock_and_get_latest_provisional(self.engine, self.scoped, self.lock_mgr, k, m).await
        }
        async fn lock_get_prov_ts(&self, tx: &mut Tx, k: Bytes, m: Lm) -> Res<(Option<Bytes>, Lsn, bool)> {
            tx.lock_and_get_latest_provisional_with_ts(self.engine, self.scoped, self.lock_mgr, k, m).await
        }
        async fn try_lock_get_prov_ts(&self, tx: &mut Tx, k: Bytes, m: Lm) -> Res<Option<(Option<Bytes>, Lsn, bool)>> {
            tx.try_lock_and_get_latest_provisional_with_ts(self.engine, self.scoped, self.lock_mgr, k, m).await
        }
        async fn scan_latest(&self, tx: &Tx, pfx: &[u8]) -> Res<Vec<(Bytes, Bytes)>> {
            tx.scan_at(self.scoped, pfx, &pend(pfx), self.engine.visible_lsn()).await
        }
        async fn scan_latest_page(&self, tx: &Tx, cur: &mut Bytes, end: &Bytes, ts: Lsn) -> Res<Option<Vec<Kv>>> {
            ret_if!(*cur >= *end => Ok(None)); self.check_timeout()?; let p = tx.scan_at_budgeted(self.scoped, cur, end, ts, 512, 2 << 20).await?;
            *cur = match p.entries.last() { Some((k, _)) if p.has_more => Bytes::from([&k[..], &[0u8]].concat()), _ => end.clone() };
            Ok((!p.entries.is_empty()).then_some(p.entries))
        }
        async fn dec_row(&self, tx: OptTx<'_>, s: &Schema, epk: &[u8], rv: &Bytes) -> Res<Row> {
            decode_row_with_pruning(self, tx, s, epk, rv, None, true).await
        }
        async fn dec_mask(&self, tx: OptTx<'_>, d: RowDec<'_>, m: impl Into<BlobReadMode>) -> Res<Row> {
            match d.3 {
                Some(ms) => decode_row_with_mask(self, tx, d.0, d.1, d.2, ms, m).await,
                None => decode_row_with_pruning(self, tx, d.0, d.1, d.2, None, m).await,
            }
        }
        async fn scan_ord(&self, t: OptTx<'_>, r: Kr<'_>, ts: Lsn, o: (OptU, bool)) -> Res<Vec<Kv>> {
            match t {
                Some(t) => t.scan_at_ordered(self.scoped, r.0, r.1, ts, o.0, o.1).await,
                None => self.scoped.scan_ordered(r.0, r.1, ts, o.0, o.1).await,
            }
        }
        async fn scan_ap_raw(&self, tx: &Tx, s: &Schema, ap: &Ap, ts: Lsn, rev: bool) -> Res<Vec<Kv>> {
            let max_s = self.max_scan(); if let Some((pfx, ranges, None)) = ap_key_ranges(self, s, ap) {
                let (lo, hi) = &ranges[0]; let kvs = self.scan_ord(Some(tx), (lo, hi), ts, (Some(max_s.saturating_add(1)), rev)).await?;
                check_scan_limit(kvs.len(), max_s)?; return Ok(kvs.into_iter().map(|(k, v)| (k.slice(pfx.len()..), v)).collect());
            }
            let mut pairs = Vec::new(); for (i, epk) in self.scan_pks(Some(tx), s, ap, (ts, None), rev).await?.into_iter().enumerate() {
                self.tick(i)?; if let Some(raw) = tx.get_at(self.scoped, &self.row_key(s.table_id, &epk), ts).await? { pairs.push((epk, raw)); }
            }
            Ok(pairs)
        }
        async fn dec_cells(&self, tx: OptTx<'_>, s: &Schema, epk: &[u8], rv: &Bytes) -> Res<RowCells> {
            let cells = decode_row_cells_bytes(rv)?; let row = decode_row_from_cells(self, tx, s, epk, &cells, None, true).await?; Ok((cells, row))
        }
        async fn get_full(&self, tx: &Tx, s: &Schema, epk: &[u8]) -> Res<OptCells> {
            let k = self.row_key(s.table_id, epk); match tx.get_at(self.scoped, &k, self.engine.visible_lsn()).await? {
                Some(raw) => Ok(Some(self.dec_cells(Some(tx), s, epk, &raw).await?)), None => Ok(None),
            }
        }
        async fn get_snap(&self, tx: OptTx<'_>, k: &[u8]) -> Res<Option<Bytes>> {
            match tx { Some(t) => t.get_snapshot(self.engine, self.scoped, k).await, None => self.scoped.get(k, self.snapshot_lsn).await }
        }
        async fn eval_mat(&self, tx: OptTx<'_>, e: &E, r: &[D], s: &Scope, c: &CteMap) -> Res<D> {
            if !expr_has_subquery(e) {
                return if crate::expr::expr_has_get_lock(e) {
                    eval_expr_async(e, r, s).await
                } else {
                    eval_expr(e, r, s)
                };
            }
            let mut rs = InSetScope::new();
            let m = QEnv(self, tx, c).mat_sq(e.clone(), Some((r, s)), &mut rs).await?;
            if crate::expr::expr_has_get_lock(&m) {
                eval_expr_async(&m, r, s).await
            } else {
                eval_expr(&m, r, s)
            }
        }
        async fn eval_pred(&self, tx: OptTx<'_>, e: &E, r: &[D], s: &Scope, c: &CteMap) -> Res<bool> {
            Ok(self.eval_mat(tx, e, r, s, c).await?.as_bool() == Some(true))
        }
        async fn list_tables_ddl(&self, db: &str, tx: &Tx) -> Res<Vec<Schema>> {
            let Some(d) = self.catalog.get_database(self.tid(), db, Some(tx)).await? else { return Ok(Vec::new()); };
            self.scan_latest(tx, &encode_table_db_prefix(self.tid(), d.db_id)).await?.into_iter().map(|(_, v)| dec_json(&v)).collect()
        }
        async fn del_prefix(&self, tx: &mut Tx, pfx: &[u8]) -> Res<()> {
            let (mut cur, end, vis) = (Bytes::copy_from_slice(pfx), pend(pfx), self.engine.visible_lsn());
            while let Some(pg) = self.scan_latest_page(tx, &mut cur, &end, vis).await? { for (k, _) in pg { self.del(tx, k).await?; } }
            Ok(())
        }
        async fn drop_idx_data(&self, tx: &mut Tx, tid: u32, iid: u32, kind: &Ik) -> Res<()> {
            let ipfx = match kind {
                Ik::Inverted(_) | Ik::MultiValued { .. } => { encode_inverted_index_prefix(self.tid(), tid, iid) }
                _ => encode_index_prefix(self.tid(), tid, iid),
            }; self.del_prefix(tx, &ipfx).await?; if matches!(kind, Ik::Inverted(_)) {
                self.del_prefix(tx, &encode_jpath_prefix(self.tid(), tid, iid)).await?; self.catalog.invalidate_index_path_dict(self.tid(), tid, iid);
            }
            Ok(())
        }
        async fn drop_tbl_storage(&self, tx: &mut Tx, phys: TableId, log: TableId) -> Res<()> {
            self.del_prefix(tx, &encode_table_all_data_prefix(self.tid(), phys)).await?; self.catalog.invalidate_table_caches(self.tid(), log);
            if let Some(aa) = self.auto_analyze { aa.remove_table(self.tid(), log); }
            Ok(())
        }
        async fn no_concurrent_writes(&self, tx: &Tx, tid: u32, name: &str) -> Res<()> {
            // In Native Multi-Raft mode, snapshot catalog fencing + atomic Change::Rewrite
            // validates [start..commit] across shards without local scan_changes_since.
            ret_if!(self.engine.is_snapshot_catalog_fenced() => Ok(()));
            let vis = self.engine.visible_lsn(); ret_if!(tx.isolation == IsolationLevel::ReadCommitted || vis <= tx.read_ts => Ok(()));
            let rp = self.row_pfx(tid); let end = pend(&rp); let chg = self.engine.scan_changes_since(&rp, &end, tx.read_ts, vis).await?;
            let msg = format!("table '{name}' modified concurrently; retry transaction"); ensure!(chg.is_empty(), DbError::WriteConflict(msg)); Ok(())
        }
        async fn check_refs(&self, db: &str, t: &str, c: Option<&str>, tx: &Tx, act: &str) -> Res<()> {
            ret_if!(!crate::session::foreign_key_checks() => Ok(()));
            for child in self.list_tables_ddl(db, tx).await? {
                if (c.is_some() || !eq_ci(&child.name, t)) && let Some(fk) = child.foreign_keys.iter().find(|f| fk_refs_table_col(f, t, c))
                {
                    let w = c.map_or_else(|| format!("table '{t}'"), |x| format!("column '{x}'")); let (fnm, cn) = (&fk.name, &child.name);
                    return Err(DbError::ForeignKeyReferenced(format!("cannot {act} {w}: referenced by foreign key '{fnm}' on '{cn}'")));
                }
            }
            Ok(())
        }
        async fn find_idx_table(&self, db: &str, idx: &str, tx: &Tx) -> Res<Option<String>> {
            let has_db_ddl = self.priv_check(db, None, P::Ddl).is_ok();
            let ts = self.catalog.list_tables(self.tid(), db, Some(tx)).await?;
            Ok(ts
                .into_iter()
                .filter(|s| has_db_ddl || self.priv_check(db, Some(&s.name), P::Ddl).is_ok())
                .find(|s| s.indexes.iter().any(|i| eq_ci(&i.name, idx)))
                .map(|s| s.name))
        }
        async fn base_table(&self, tx: OptTx<'_>, f: &Tf, c: &CteMap) -> Res<Option<BaseTbl>> {
            let Tf::Table { name, alias, .. } = f else { return Ok(None); }; ret_if!(is_info_schema_name(self, name).is_some());
            let (eff_db, tn) = resolve_db_and_table(self.database, name)?; ret_if!(name.0.len() == 1 && c.contains_key(&lc(&tn)));
            ret_if!(self.view_depth == 0 && crate::session::has_temp_table(&eff_db, &tn));
            self.priv_check(&eff_db, Some(&tn), P::Select)?; let al = alias.as_ref().map(|a| ident_name(&a.name));
            let out = self.table_arc_at(&eff_db, &tn, tx).await?; if let Some(ref s) = out && s.partition.is_some() {
                return Err(unsup!("partitioned table '{}' must be queried through a distributed Router", s.name));
            }
            Ok(out.map(|s| (s, al)))
        }
        async fn desc_tbl(&self, tx: OptTx<'_>, o: &ObjectName, lk: Option<&str>, full: bool) -> Res<Out> {
            let (db, tn) = self.res_priv(o, P::Select)?;
            let spec = if full {
                "Field Type Collation Null Key Default Extra Privileges Comment"
            } else {
                "Field Type Null Key Default Extra"
            };
            let s = if let Some(ts) = crate::session::get_temp_table_schema(&db, &tn) {
                ts
            } else if let Some(s) = self.table_at(&db, &tn, tx).await? {
                s
            } else if let Some(v) = self.view_at(&db, &tn, tx).await? {
                let bound_cols = crate::describe::describe_view_columns(self, tx, &db, &v).await?;
                let privs = crate::info_schema::format_column_privileges(self.tenant, &db, &v.name);
                let rows = bound_cols
                    .into_iter()
                    .enumerate()
                    .filter_map(|(i, bc)| {
                        let col_name = v.columns.get(i).cloned().unwrap_or(bc.meta.name);
                        if !match_show_like(&col_name, lk) {
                            return None;
                        }
                        let ty_str = if bc.meta.data_type.is_empty()
                            || bc.meta.data_type.eq_ignore_ascii_case("ANY")
                            || bc.meta.data_type.eq_ignore_ascii_case("NULL")
                        {
                            "VARCHAR(255)".to_owned()
                        } else {
                            bc.meta.data_type
                        };
                        let nl = if bc.nullable { "YES" } else { "NO" };
                        Some(if full {
                            let is_str = matches!(
                                bc.data_type,
                                Some(Dt::Varchar(_) | Dt::Text | Dt::Enum(_))
                            ) || {
                                let ty_u = ty_str.to_ascii_uppercase();
                                ty_u.starts_with("VARCHAR")
                                    || ty_u.starts_with("CHAR")
                                    || ty_u.ends_with("TEXT")
                                    || ty_u.starts_with("ENUM")
                            };
                            let coll = if is_str {
                                dstr(bc.collation.sql_name())
                            } else {
                                D::Null
                            };
                            vec![
                                dstr(col_name), dstr(ty_str), coll, dstr(nl), dstr(""), D::Null,
                                dstr(""), dstr(&privs), dstr(""),
                            ]
                        } else {
                            vec![dstr(col_name), dstr(ty_str), dstr(nl), dstr(""), D::Null, dstr("")]
                        })
                    })
                    .collect();
                return Ok(show_out(spec, rows, self.lsn(tx)));
            } else {
                return Err(DbError::TableNotFound(tn));
            };
            let privs = crate::info_schema::format_column_privileges(self.tenant, &db, &s.name);
            let rows = s.visible_columns().into_iter().filter(|(_, c)| match_show_like(&c.name, lk)).map(|(_, c)| {
                    let (key, extra) = col_key_and_extra(&s, c); let nl = if c.nullable { "YES" } else { "NO" };
                    let def = c.default_expr_sql.clone().map_or(D::Null, dstr);
                    if full {
                        let coll = if matches!(c.data_type, Dt::Varchar(_) | Dt::Text | Dt::Enum(_)) {
                            dstr(c.collation.sql_name())
                        } else {
                            D::Null
                        };
                        let cm = c.comment.as_deref().unwrap_or("");
                        vec![
                            dstr(&c.name), dstr(c.sql_type()), coll, dstr(nl), dstr(key), def,
                            dstr(extra), dstr(&privs), dstr(cm),
                        ]
                    } else {
                        vec![dstr(&c.name), dstr(c.sql_type()), dstr(nl), dstr(key), def, dstr(extra)]
                    }
                }).collect();
            Ok(show_out(spec, rows, self.lsn(tx)))
        }
    }
}
pub(crate) fn resolve_db_and_table<'a>(default_db: &'a str, obj: &ObjectName) -> DbResult<(Cow<'a, str>, String)> {
    match obj.0.len() {
        0 => Err(DbError::SyntaxError("empty object name".into())), 1 => Ok((Cow::Borrowed(default_db), object_name_last(obj))),
        2 => Ok((Cow::Owned(crate::expr::object_name_part(&obj.0[0])), crate::expr::object_name_part(&obj.0[1]))), _ => Err(unsup!("unsupported multi-part object name '{obj}'")),
    }
}
fn db_table_alias<'a>(db: &'a str, f: &Tf) -> Res<(Cow<'a, str>, String, Option<String>)> {
    match f {
        Tf::Table { name, alias, .. } => { let (db, tn) = resolve_db_and_table(db, name)?; Ok((db, tn, alias.as_ref().map(|a| ident_name(&a.name)))) }
        o => Err(unsup!("expected table reference, got {o}")),
    }
}
static VIEW_AST_CACHE: std::sync::LazyLock<moka::sync::Cache<String, Arc<Query>>> = std::sync::LazyLock::new(|| moka::sync::Cache::new(512));
fns! {
    fn parse_view_query_cached(view_name: &str, sql: &str) -> Res<Arc<Query>> {
        const MAX_CACHED_VIEW_SQL_BYTES: usize = 16_384;
        if sql.len() <= MAX_CACHED_VIEW_SQL_BYTES && let Some(q) = VIEW_AST_CACHE.get(sql) { return Ok(q); }
        let Some(Stmt::Query(vq)) = parse_mysql_sql(sql)?.statements.into_iter().next() else {
            return Err(DbError::Corruption(format!("view '{view_name}' has invalid SQL")));
        }; let arc = Arc::new(*vq); if sql.len() <= MAX_CACHED_VIEW_SQL_BYTES { VIEW_AST_CACHE.insert(sql.to_owned(), arc.clone()); }
        Ok(arc)
    }
    fn reject_generated_write(s: &Schema, ci: usize) -> Res<()> {
        // BUG-133: Reject writes to generated columns AND hidden implicit `_rowid` columns.
        let c = &s.columns[ci]; let bad_id = s.has_implicit_rowid && eq_ci(&c.name, "_rowid");
        ensure!(!bad_id, sem_err!("cannot modify implicit '_rowid' column in table '{}'", s.name));
        ensure!(c.generated.is_none(), sem_err!("the value specified for generated column '{}' in table '{}' is not allowed", c.name, s.name)); Ok(())
    }
}
afns! {
    async fn alloc_auto_inc(ctx: &Ctx<'_>, tx: &mut Tx, tid: TableId, exp: Option<u64>) -> Res<u64> {
        if let Some(v) = ctx.catalog.advance_reset_sequence(tx, ctx.lock_mgr, tid, exp).await? { return Ok(v); }
        ctx.catalog.next_auto_increment(ctx.tid(), tid, exp).await
    }
}
fns! {
    fn check_scan_limit(n: usize, max: usize) -> Res<()> {
        ensure!(n <= max, DbError::QueryLimitExceeded(format!("scan exceeded max_scan_rows ({max})"))); Ok(())
    }
    fn table_col_types(s: &Schema) -> Vec<Dt> { s.columns.iter().map(|c| c.data_type.clone()).collect() }
    fn def_col_collation(dt: &Dt, tbl_coll: Coll) -> Coll {
        match dt {
            Dt::Varchar(_) | Dt::Text | Dt::Enum(_) => tbl_coll,
            Dt::Binary(_) | Dt::Varbinary(_) => Coll::Binary,
            _ => Coll::Utf8mb4Bin,
        }
    }
    fn col_mask(schema: &Schema, needed: ColSet<'_>) -> Option<Vec<bool>> {
        needed.map(|ids| { schema.columns.iter().map(|c| ids.contains(&c.col_id)).collect() })
    }
    fn order_by_exprs(ob: Option<&OrderBy>) -> Option<&[Obe]> {
        ob.and_then(|o| match &o.kind { OrderByKind::Expressions(e) => Some(e.as_slice()), _ => None })
    }
    fn order_dirs(oe: &[Obe]) -> Vec<(bool, Option<bool>)> {
        let asc = |o: &Obe| !matches!(o.options.sort, Some(OrderBySort::Desc)); oe.iter().map(|o| (asc(o), o.options.nulls_first)).collect()
    }
    fn scope_from_cols(alias: Option<String>, cols: &[ColumnMeta], colls: &[Coll]) -> Scope {
        let pairs: Vec<_> = cols.iter().enumerate().map(|(i, c)| { (c.name.clone(), colls.get(i).copied().unwrap_or(Coll::Utf8mb4Bin)) }).collect();
        Scope::from_names_with_collations(alias, &pairs)
    }
    fn apply_offset_limit(rows: &mut Vec<Row>, offset_n: usize, limit_n: OptU) {
        if offset_n > 0 { rows.drain(..offset_n.min(rows.len())); }
        if let Some(lim) = limit_n { rows.truncate(lim); }
    }
    fn eval_opt_pred(fp: Option<&CompiledPred>, we: Option<&E>, r: &Row, sc: &Scope) -> Res<bool> {
        match (fp, we) { (Some(p), _) => p.eval(r), (None, Some(w)) => eval_predicate(w, r, sc), _ => Ok(true) }
    }
    fn decoded_cells(raw: &Bytes, min_len: usize) -> Res<Vec<StoredCell>> {
        let mut cells = decode_row_cells_bytes(raw)?; if cells.len() < min_len { cells.resize(min_len, StoredCell::Inline(D::Null)); }
        Ok(cells)
    }
    fn wrap_body_query(body: Box<Se>) -> Query {
        Query {
            with: None, body, order_by: None, limit_clause: None, fetch: None, locks: Vec::new(), for_clause: None, settings: None,
            format_clause: None, pipe_operators: Vec::new(),
        }
    }
    fn select_item_expr(item: &Si) -> Option<&E> {
        match item { Si::UnnamedExpr(e) | Si::ExprWithAlias { expr: e,.. } | Si::ExprWithAliases { expr: e,.. } => Some(e), _ => None }
    }
    fn select_item_expr_mut(item: &mut Si) -> Option<&mut E> {
        match item { Si::UnnamedExpr(e) | Si::ExprWithAlias { expr: e,.. } | Si::ExprWithAliases { expr: e,.. } => Some(e), _ => None }
    }
    fn item_alias(it: &Si) -> Option<(&E, String)> {
        match it {
            Si::ExprWithAlias { expr, alias } => Some((expr, ident_name(alias))),
            Si::ExprWithAliases { expr, aliases } => Some((expr, ident_name(aliases.first()?))), _ => None,
        }
    }
    fn select_item_name(item: &Si) -> Option<String> {
        item_alias(item).map(|(_, a)| a).or_else(|| {
            select_item_expr(item).map(|e| match e {
                E::Identifier(id) => id.value.clone(), E::CompoundIdentifier(ids) => ids.last().map_or_else(|| e.to_string(), |i| i.value.clone()),
                o => o.to_string(),
            })
        })
    }
    fn validate_row(schema: &Schema, row: &Row) -> Res<()> {
        for (i, c) in schema.columns.iter().enumerate() { ensure!(c.nullable || !row[i].is_null(), DbError::NotNullViolation(c.name.clone())); }
        check_table_constraints(schema, row)
    }
    fn validate_insert_row(schema: &Schema, row: &Row, provided: &[bool]) -> Res<()> {
        for (i, c) in schema.columns.iter().enumerate() {
            if !c.nullable && row[i].is_null() {
                if !provided.get(i).copied().unwrap_or(true)
                    && c.default_expr_sql.is_none()
                    && !c.auto_increment
                    && c.generated.is_none()
                {
                    return Err(DbError::NoDefaultForField(c.name.clone()));
                }
                return Err(DbError::NotNullViolation(c.name.clone()));
            }
        }
        check_table_constraints(schema, row)
    }
    fn show_out(spec: &str, rows: Vec<Row>, lsn: Lsn) -> Out {
        let cols = spec.split_whitespace().map(|s| s.split_once(':').unwrap_or((s, "VARCHAR"))); simple_rows_out(cols.collect(), rows, lsn)
    }
    fn ddl_out(h1: &str, h2: &str, nm: String, ddl: String, lsn: Lsn) -> Out {
        simple_rows_out(vec![(h1, "VARCHAR"), (h2, "TEXT")], vec![vec![dstr(nm), dstr(ddl)]], lsn)
    }
    fn can_see_like(ctx: &Ctx<'_>, db: &str, n: &str, lk: Option<&str>) -> bool { ctx.tenant.can_see_table(db, n) && match_show_like(n, lk) }
    fn exec_savepoint(tx: OptMutTx<'_>, name: &Ident, op: u8, ro_lsn: Lsn) -> Res<Out> {
        let n = ident_name(name);
        match op {
            0 => {
                // MySQL 8.0: SAVEPOINT outside an explicit transaction (autocommit=1) is a silent no-op.
                let Some(tx) = tx else { return Ok(Out::empty_ok(ro_lsn)); };
                tx.set_named_savepoint(n);
                Ok(Out::empty_ok(tx.read_ts))
            }
            1 => {
                // MySQL 8.0: RELEASE SAVEPOINT outside an explicit transaction is a silent no-op;
                // inside an explicit transaction it returns 1305 if the savepoint does not exist.
                let Some(tx) = tx else { return Ok(Out::empty_ok(ro_lsn)); };
                match tx.release_named_savepoint(&n) {
                    Ok(()) => Ok(Out::empty_ok(tx.read_ts)),
                    Err(DbError::SavepointNotFound(_))
                        if tx.tx_id.get_variant() != uuid::Variant::RFC4122
                            && tx.named_savepoints.is_empty()
                            && tx.write_buffer.is_empty() =>
                    {
                        Ok(Out::empty_ok(tx.read_ts))
                    }
                    Err(e) => Err(e),
                }
            }
            _ => {
                let tx = tx.ok_or_else(|| DbError::SavepointNotFound(n.clone()))?;
                tx.rollback_to_named_savepoint(&n)?;
                Ok(Out::empty_ok(tx.read_ts))
            }
        }
    }
    fn show_like(opts: &sqlparser::ast::ShowStatementOptions) -> Option<String> {
        use sqlparser::ast::ShowStatementFilterPosition::{Infix, Suffix};
        let Some(Infix(f) | Suffix(f)) = &opts.filter_position else { return None; }; extract_show_like_pattern(&Some(f.clone()))
    }
    fn show_target_db(ctx: &Ctx<'_>, opts: &sqlparser::ast::ShowStatementOptions) -> Res<String> {
        let db = opts.show_in.as_ref().and_then(|s| s.parent_name.as_ref()).map(object_name_last); let db = db.unwrap_or_else(|| ctx.database.into());
        ctx.can_see_db(&db)?; Ok(db)
    }
}
afns! {
    pub async fn execute_extended_command(ctx: &ExecCtx<'_>, tx: Option<&mut Transaction>, cmd: ExtendedCommand) -> DbResult<ExecutionOutput> {
        execute_extended_command_with_filter(ctx, tx, cmd, None).await
    }
    pub async fn execute_extended_command_with_filter(
        ctx: &ExecCtx<'_>,
        tx: Option<&mut Transaction>,
        cmd: ExtendedCommand,
        show_where: Option<&E>,
    ) -> DbResult<ExecutionOutput> {
        let lsn = ctx.lsn(tx.as_deref());
        let filt = show_where.map(|e| sqlparser::ast::ShowStatementFilter::Where(e.clone()));
        match cmd {
            ExtendedCommand::RenameIndex { database, table, old_name, new_name } => {
                let (tx, db) = (need_tx(tx)?, database.as_deref().unwrap_or(ctx.database)); ctx.priv_check(db, Some(&table), P::Ddl)?;
                if ddl::rename_temp_index(db, &table, &old_name, &new_name)? {
                    return Ok(Out::empty_ok(tx.read_ts));
                }
                let mut s = ctx.need_tbl_upd(db, &table, tx).await?;
                ensure!(!s.indexes.iter().any(|i| eq_ci(&i.name, &new_name)), DbError::IndexExists(new_name));
                let ix = s.indexes.iter_mut().find(|i| eq_ci(&i.name, &old_name)); ix.ok_or(DbError::IndexNotFound(old_name))?.name = new_name;
                ctx.save_schema(&s, tx).await?; Ok(Out::empty_ok(tx.read_ts))
            }
            ExtendedCommand::ShowIndexes { table, database } => {
                execute_show_indexes_with_filter(ctx, tx.as_deref(), &table, database.as_deref(), filt.as_ref(), lsn).await
            }
            ExtendedCommand::ShowTableStatus { database, like } => {
                let (d, l) = (database.as_deref(), like.as_deref());
                execute_show_table_status_with_filter(ctx, tx.as_deref(), d, l, filt.as_ref(), lsn).await
            }
            ExtendedCommand::ShowTriggers { database, like } => {
                execute_show_triggers_with_filter(ctx, tx.as_deref(), database.as_deref(), like.as_deref(), filt.as_ref(), lsn).await
            }
            ExtendedCommand::ShowEngines => {
                let rows = load_information_schema_table(ctx, tx.as_deref(), "engines", None).await?.0;
                Ok(show_out("Engine Support Comment Transactions XA Savepoints", rows, lsn))
            }
            ExtendedCommand::ShowProcesslist { full } => Ok(execute_show_processlist(ctx, full, lsn)),
            ExtendedCommand::KillQuery { query_id } => {
                let reg = ctx
                    .active_queries
                    .ok_or_else(|| unsup!("KILL QUERY is not supported in this execution context"))?;
                let can_kill_others = ctx.tenant.is_tenant_admin();
                let restrict = (!can_kill_others).then_some(ctx.tenant.principal.as_str());
                let killed = reg.kill(query_id, Some(ctx.tenant.tenant_id), restrict)?;
                if !killed {
                    return Err(DbError::UnknownThreadId(query_id));
                }
                Ok(Out::empty_ok(lsn))
            }
            ExtendedCommand::ShowCreateDatabase { database } => {
                ctx.can_see_db(&database)?; let (t, cl) = (tx.as_deref(), ctx.catalog_lsn(tx.as_deref()));
                let d = ctx.catalog.get_database_at(ctx.tid(), &database, t, cl).await?; let d = d.ok_or(DbError::DatabaseNotFound(database))?;
                let ddl = format!("CREATE DATABASE `{}` DEFAULT CHARACTER SET utf8mb4", d.name.replace('`', "``"));
                Ok(ddl_out("Database", "Create Database", d.name, ddl, lsn))
            }
            ExtendedCommand::ShowPartitions { database, table } => {
                let db = database.as_deref().unwrap_or(ctx.database); ctx.priv_check(db, Some(&table), P::Select)?;
                let tbl = match crate::session::get_temp_table_schema(db, &table) {
                    Some(s) => Arc::new(s),
                    None => ctx.table_arc_at(db, &table, tx.as_deref()).await?.ok_or(DbError::TableNotFound(table))?,
                };
                let rows = tbl.partition.iter().flat_map(|sp| {
                        sp.placements.iter().map(move |p| {
                            let (pid, ep) = (D::Int64(p.partition_id as i64), D::Int64(sp.epoch as i64));
                            vec![pid, dstr(&p.name), dstr(&p.cell_id), dstr(format!("{:?}", p.state)), ep]
                        })
                    }).collect();
                Ok(show_out("partition_id:BIGINT partition_name cell_id state epoch:BIGINT", rows, lsn))
            }
            ExtendedCommand::ExplainDistributed { .. } | ExtendedCommand::SplitPartition { .. }
            | ExtendedCommand::CreateGlobalIndex { .. } => Err(unsup!(
                "distributed command must be executed through a distributed-enabled SimpleDB Router"
            )),
        }
    }
    async fn execute_analyze(ctx: &Ctx<'_>, tx: OptMutTx<'_>, an: Analyze) -> Res<Out> {
        let targets = an.table_name.into_iter().collect();
        execute_analyze_tables(ctx, tx, targets).await
    }
    /// Analyze one or more tables (or all tables in the active database when `tables` is empty).
    pub async fn execute_analyze_tables(ctx: &Ctx<'_>, mut tx: OptMutTx<'_>, tables: Vec<ObjectName>) -> Res<Out> {
        let ro = ctx.engine.is_read_only() || ctx.tenant.is_read_only() || tx.as_deref().is_some_and(|t| t.read_only);
        ensure!(!ro, DbError::ReadOnly);
        let lsn = ctx.lsn(tx.as_deref());
        let explicit_tbl = !tables.is_empty();
        let mut targets: Vec<(String, Schema)> = Vec::new();
        if explicit_tbl {
            for obj in tables {
                let (edb, tn) = ctx.res_priv(&obj, P::Ddl)?;
                check_not_internal_gidx(&tn)?;
                temp::require_persistent(&edb, &tn)?;
                let t = ctx.catalog.get_table_at(ctx.tid(), &edb, &tn, tx.as_deref(), None).await?
                    .ok_or(DbError::TableNotFound(tn))?;
                targets.push((edb.into_owned(), t));
            }
        } else {
            ctx.priv_check(ctx.database, None, P::Ddl)?;
            for t in ctx.catalog.list_tables_at(ctx.tid(), ctx.database, tx.as_deref(), None).await? {
                if crate::dist_plan::is_internal_gidx_table(&t.name) {
                    continue;
                }
                targets.push((ctx.database.to_owned(), t));
            }
        }
        let (mut rows, vis) = (Vec::with_capacity(targets.len()), ctx.engine.visible_lsn());
        for (eff_db, s) in targets {
            if s.partition.is_some() {
                ensure!(!explicit_tbl, unsup!("partitioned table '{}' must be analyzed through a distributed Router", s.name));
                continue;
            }
            let st = if let Some(t) = tx.as_deref_mut() {
                let Some(lk) = ctx.table_for_dml(&eff_db, &s.name, t).await? else { continue; };
                let st = compute_table_stats_storage(ctx.engine, ctx.tid(), &lk, vis, Some(t)).await?;
                ctx.catalog.save_table_stats_in_tx(ctx.tid(), st, t, ctx.lock_mgr).await?
            } else {
                let st = compute_table_stats_storage(ctx.engine, ctx.tid(), &s, vis, None).await?;
                let cids: Vec<_> = s.columns.iter().map(|c| c.col_id).collect();
                let sv = ctx.catalog
                    .save_table_stats_checked(ctx.tid(), &s.name, &cids, st, ctx.lock_mgr).await?;
                let Some(arc) = sv else { continue };
                arc
            };
            let msg = format!("OK (rows={}, sampled={})", st.row_count, st.sample_rows);
            rows.push(vec![dstr(format!("{eff_db}.{}", s.name)), dstr("analyze"), dstr("status"), dstr(msg)]);
        }
        Ok(show_out("Table Op Msg_type Msg_text", rows, lsn))
    }
}
#[inline(never)]
fn exec_stmt_boxed<'a>(ctx: &'a Ctx<'a>, tx: OptMutTx<'a>, stmt: Stmt) -> BoxFut<'a, Res<Out>> {
    Box::pin(exec_stmt(ctx, tx, stmt))
}
#[inline(never)]
fn exec_query_root_boxed<'a>(ctx: &'a Ctx<'a>, tx: OptMutTx<'a>, q: Query) -> BoxFut<'a, Res<Out>> {
    Box::pin(async move {
        let empty = CteMap::new();
        Ok(exec_query((ctx, tx, &empty), q).await?.out)
    })
}
#[inline(never)]
fn execute_create_table_boxed<'a>(ctx: &'a Ctx<'a>, tx: &'a mut Tx, ct: CreateTable) -> BoxFut<'a, Res<Out>> {
    Box::pin(execute_create_table(ctx, tx, ct))
}
#[inline(never)]
fn execute_create_index_boxed<'a>(ctx: &'a Ctx<'a>, tx: &'a mut Tx, ci: CreateIndex) -> BoxFut<'a, Res<Out>> {
    Box::pin(execute_create_index(ctx, tx, ci))
}
#[inline(never)]
fn execute_extended_command_boxed<'a>(ctx: &'a Ctx<'a>, tx: OptMutTx<'a>, cmd: ExtendedCommand) -> BoxFut<'a, Res<Out>> {
    Box::pin(execute_extended_command(ctx, tx, cmd))
}
#[inline(never)]
fn execute_analyze_boxed<'a>(ctx: &'a Ctx<'a>, tx: OptMutTx<'a>, an: Analyze) -> BoxFut<'a, Res<Out>> {
    Box::pin(execute_analyze(ctx, tx, an))
}
#[inline(never)]
fn execute_explain_boxed<'a>(ctx: &'a Ctx<'a>, tx: OptMutTx<'a>, fmt: ExplainFmt, stmt: Stmt) -> BoxFut<'a, Res<Out>> {
    Box::pin(execute_explain(ctx, tx, fmt, stmt))
}
#[inline(never)]
fn execute_drop_boxed<'a>(ctx: &'a Ctx<'a>, tx: &'a mut Tx, d: DropArgs) -> BoxFut<'a, Res<Out>> {
    Box::pin(execute_drop(ctx, tx, d))
}
#[inline(never)]
fn execute_alter_table_boxed<'a>(ctx: &'a Ctx<'a>, tx: &'a mut Tx, tbl: &'a str, ops: Vec<Ato>) -> BoxFut<'a, Res<Out>> {
    Box::pin(execute_alter_table(ctx, tx, tbl, ops))
}
#[inline(never)]
fn execute_insert_boxed<'a>(ctx: &'a Ctx<'a>, tx: &'a mut Tx, ins: Insert) -> BoxFut<'a, Res<Out>> {
    let dml_write = !ctx.dml_ignore && !ins.ignore;
    Box::pin(crate::session::scope_dml_write(dml_write, execute_insert(ctx, tx, ins)))
}
#[inline(never)]
fn execute_update_boxed<'a>(ctx: &'a Ctx<'a>, tx: &'a mut Tx, u: Update) -> BoxFut<'a, Res<Out>> {
    let dml_write = !ctx.dml_ignore;
    Box::pin(crate::session::scope_dml_write(dml_write, execute_update(ctx, tx, u)))
}
#[inline(never)]
fn execute_delete_boxed<'a>(ctx: &'a Ctx<'a>, tx: &'a mut Tx, del: Delete) -> BoxFut<'a, Res<Out>> {
    Box::pin(execute_delete(ctx, tx, del))
}
fn query_is_strict_dml_write(ctx: &Ctx<'_>, q: &Query) -> bool {
    if ctx.dml_ignore {
        return false;
    }
    match q.body.as_ref() {
        Se::Insert(Stmt::Insert(ins)) => !ins.ignore,
        Se::Update(_) => true,
        _ => false,
    }
}
#[inline(never)]
pub fn execute_statement<'a>(
    ctx: &'a ExecCtx<'a>, tx: Option<&'a mut Transaction>, mut stmt: Statement, params: &'a [Datum],
) -> Pin<Box<dyn Future<Output = DbResult<ExecutionOutput>> + Send + 'a>> {
    Box::pin(async move {
        bind_params(&mut stmt, params, &mut 0)?;
        if let Stmt::Query(q) = stmt {
            let dml_write = query_is_strict_dml_write(ctx, &q);
            return crate::session::scope_dml_write(dml_write, exec_query_root_boxed(ctx, tx, *q)).await;
        }
        exec_stmt_boxed(ctx, tx, stmt).await
    })
}
afns! {
    async fn exec_stmt(ctx: &Ctx<'_>, tx: OptMutTx<'_>, stmt: Stmt) -> Res<Out> {
        let (ro_lsn, cat_lsn) = (ctx.lsn(tx.as_deref()), ctx.catalog_lsn(tx.as_deref())); match stmt {
            Stmt::Use(u) => {
                let db = match u {
                    Use::Object(n) | Use::Database(n) | Use::Schema(n) => object_name_last(&n), _ => return Err(unsup!("USE syntax")),
                }; if !eq_ci(&db, "information_schema") {
                    ctx.can_see_db(&db)?; let d = ctx.catalog.get_database_at(ctx.tid(), &db, tx.as_deref(), cat_lsn).await?;
                    ensure!(d.is_some(), DbError::DatabaseNotFound(db));
                }
                let lsn = ctx.engine.visible_lsn(); Ok(Out { new_database: Some(lc(&db)), ..Out::empty_ok(lsn) })
            }
            Stmt::ShowDatabases { show_options, .. } | Stmt::ShowSchemas { show_options, .. } => {
                let like = show_like(&show_options); let dbs = ctx.catalog.list_databases_at(ctx.tid(), tx.as_deref(), cat_lsn).await?;
                let mut names: Vec<String> = dbs.into_iter().filter(|d| ctx.tenant.can_see_database(&d.name)).map(|d| d.name).collect();
                if !names.iter().any(|n| eq_ci(n, "information_schema")) {
                    names.push("information_schema".into());
                }
                names.sort();
                let rows = names.into_iter().filter(|n| match_show_like(n, like.as_deref())).map(|n| vec![dstr(n)]).collect();
                apply_show_where(show_out("Database", rows, ro_lsn), show_options.filter_position.as_ref().map(|p| match p {
                    sqlparser::ast::ShowStatementFilterPosition::Infix(f) | sqlparser::ast::ShowStatementFilterPosition::Suffix(f) => f,
                }))
            }
            Stmt::ShowTables { full, show_options,.. } => {
                let (like, db) = (show_like(&show_options), show_target_db(ctx, &show_options)?);
                let ts = ctx.catalog.list_tables_at(ctx.tid(), &db, tx.as_deref(), cat_lsn).await?;
                let vs = ctx.catalog.list_views_at(ctx.tid(), &db, tx.as_deref(), cat_lsn).await?;
                let mut cols = vec![col_meta(format!("Tables_in_{db}"), "VARCHAR")]; cols.extend(full.then(|| col_meta("Table_type", "VARCHAR")));
                let all = ts.into_iter().filter(|t| check_not_internal_gidx(&t.name).is_ok())
                    .map(|t| (t.name, "BASE TABLE")).chain(vs.into_iter().map(|v| (v.name, "VIEW")));
                let rows = all.filter(|(n, _)| can_see_like(ctx, &db, n, like.as_deref()))
                    .map(|(n, ty)| { [Some(dstr(n)), full.then(|| dstr(ty))].into_iter().flatten().collect() }).collect();
                apply_show_where(Out::rows(cols, rows, ro_lsn), show_options.filter_position.as_ref().map(|p| match p {
                    sqlparser::ast::ShowStatementFilterPosition::Infix(f) | sqlparser::ast::ShowStatementFilterPosition::Suffix(f) => f,
                }))
            }
            Stmt::ShowViews { show_options, .. } => {
                let (like, db) = (show_like(&show_options), show_target_db(ctx, &show_options)?);
                let vs = ctx.catalog.list_views_at(ctx.tid(), &db, tx.as_deref(), cat_lsn).await?; let rows = vs.into_iter()
                    .filter(|v| can_see_like(ctx, &db, &v.name, like.as_deref())).map(|v| vec![dstr(v.name)]).collect();
                apply_show_where(show_out("View", rows, ro_lsn), show_options.filter_position.as_ref().map(|p| match p {
                    sqlparser::ast::ShowStatementFilterPosition::Infix(f) | sqlparser::ast::ShowStatementFilterPosition::Suffix(f) => f,
                }))
            }
            Stmt::ShowColumns { full, show_options, .. } => {
                let like = show_like(&show_options);
                let filt = show_options.filter_position.as_ref().map(|p| match p {
                    sqlparser::ast::ShowStatementFilterPosition::Infix(f) | sqlparser::ast::ShowStatementFilterPosition::Suffix(f) => f.clone(),
                });
                let obj = show_options.show_in.and_then(|s| s.parent_name);
                let obj = obj.ok_or_else(|| DbError::SyntaxError("SHOW COLUMNS missing table".into()))?;
                let out = ctx.desc_tbl(tx.as_deref(), &obj, like.as_deref(), full).await?;
                apply_show_where(out, filt.as_ref())
            }
            Stmt::ExplainTable { table_name, .. } => { ctx.desc_tbl(tx.as_deref(), &table_name, None, false).await }
            Stmt::ShowVariables { filter, .. } => apply_show_where(execute_show_variables(ctx, extract_show_like_pattern(&filter).as_deref(), ro_lsn), filter.as_ref()),
            Stmt::ShowStatus { filter, .. } => apply_show_where(execute_show_status(ctx, extract_show_like_pattern(&filter).as_deref(), ro_lsn), filter.as_ref()),
            Stmt::ShowCharset(sc) => execute_show_charset(sc.filter.as_ref(), ro_lsn),
            Stmt::ShowCollation { filter } => execute_show_collation(filter.as_ref(), ro_lsn),
            Stmt::ShowProcessList { full } => Ok(execute_show_processlist(ctx, full, ro_lsn)),
            Stmt::ShowVariable { variable } => {
                let words: Vec<String> = variable.iter().map(|i| uc(&ident_name(i))).collect();
                execute_show_named(ctx, &words, None, ro_lsn).await
            }
            Stmt::ShowCreate { obj_type, obj_name } => {
                let (eff_db, tn) = ctx.res_priv(&obj_name, P::Select)?; check_not_internal_gidx(&tn)?;
                let render_view = |v: ViewSchema| {
                    let esc = |s: &str| s.replace('`', "``");
                    let cl: Vec<_> = v.columns.iter().map(|c| format!("`{}`", esc(c))).collect();
                    let cols = if !cl.is_empty() { format!(" ({})", cl.join(", ")) } else { Default::default() };
                    let sql = format!("CREATE VIEW `{}`{cols} AS {}", esc(&v.name), v.query_sql);
                    let cs_client = crate::session::character_set_client();
                    let coll_conn = crate::session::collation_connection().sql_name();
                    simple_rows_out(
                        vec![
                            ("View", "VARCHAR"),
                            ("Create View", "TEXT"),
                            ("character_set_client", "VARCHAR"),
                            ("collation_connection", "VARCHAR"),
                        ],
                        vec![vec![dstr(v.name), dstr(sql), dstr(cs_client), dstr(coll_conn)]],
                        ro_lsn,
                    )
                };
                match obj_type {
                    ShowCreateObject::View => {
                        let v = ctx.view_at(&eff_db, &tn, tx.as_deref()).await?.ok_or(DbError::TableNotFound(tn))?;
                        Ok(render_view(v))
                    }
                    ShowCreateObject::Trigger => {
                        let trs = ctx.catalog.list_triggers_at(ctx.tid(), &eff_db, tx.as_deref(), cat_lsn).await?;
                        let tr = trs
                            .into_iter()
                            .find(|r| eq_ci(&r.name, &tn))
                            .ok_or_else(|| DbError::SemanticError(format!("Trigger '{tn}' does not exist")))?;
                        ctx.priv_check(&eff_db, Some(&tr.table_name), P::Select)?;
                        let esc = |s: &str| s.replace('`', "``");
                        let timing = format!("{:?}", tr.timing).to_ascii_uppercase();
                        let event = format!("{:?}", tr.event).to_ascii_uppercase();
                        let body_clause = crate::triggers::format_trigger_body_compound(&tr.body_sql);
                        let orig_sql = format!(
                            "CREATE DEFINER=`{}`@`%` TRIGGER `{}` {timing} {event} ON `{}` FOR EACH ROW {body_clause}",
                            esc(&ctx.tenant.principal),
                            esc(&tr.name),
                            esc(&tr.table_name),
                        );
                        let sql_mode = crate::session::sql_mode();
                        let cs_client = crate::session::character_set_client();
                        let coll_conn = crate::session::collation_connection().sql_name();
                        let db_coll = crate::session::DEFAULT_UTF8MB4_COLLATION.sql_name();
                        Ok(simple_rows_out(
                            vec![
                                ("Trigger", "VARCHAR"),
                                ("sql_mode", "VARCHAR"),
                                ("SQL Original Statement", "TEXT"),
                                ("character_set_client", "VARCHAR"),
                                ("collation_connection", "VARCHAR"),
                                ("Database Collation", "VARCHAR"),
                                ("Created", "TIMESTAMP"),
                            ],
                            vec![vec![
                                dstr(tr.name),
                                dstr(sql_mode),
                                dstr(orig_sql),
                                dstr(cs_client),
                                dstr(coll_conn),
                                dstr(db_coll),
                                D::Null,
                            ]],
                            ro_lsn,
                        ))
                    }
                    _ => {
                        if let Some(s) = crate::session::get_temp_table_schema(&eff_db, &tn) {
                            let ddl = s.show_create_table().replacen("CREATE TABLE ", "CREATE TEMPORARY TABLE ", 1);
                            Ok(ddl_out("Table", "Create Table", s.name, ddl, ro_lsn))
                        } else if let Some(s) = ctx
                            .catalog
                            .get_table_with_partition_at(ctx.tid(), &eff_db, &tn, tx.as_deref(), cat_lsn)
                            .await?
                        {
                            let next_ai = if s.has_visible_auto_increment() {
                                let (t, a) = (tx.as_deref(), ctx.catalog_as_of());
                                Some(ctx.catalog.show_next_auto_increment(ctx.tid(), s.table_id, t, a).await?)
                            } else {
                                None
                            };
                            let ddl = s.show_create_table_with_auto_increment(next_ai);
                            Ok(ddl_out("Table", "Create Table", s.name, ddl, ro_lsn))
                        } else if let Some(v) = ctx.view_at(&eff_db, &tn, tx.as_deref()).await? {
                            Ok(render_view(v))
                        } else {
                            Err(DbError::TableNotFound(tn))
                        }
                    }
                }
            }
            Stmt::Analyze(an) => execute_analyze_boxed(ctx, tx, an).await, Stmt::Explain { analyze, format, statement, .. } => {
                let fmt = if analyze {
                    ExplainFmt::Analyze
                } else if let Some(ref f) = format {
                    let u = uc(&format!("{f:?}"));
                    if u.contains("JSON") { ExplainFmt::Json }
                    else if u.contains("TREE") { ExplainFmt::Tree }
                    else { ExplainFmt::Traditional }
                } else { ExplainFmt::Traditional };
                execute_explain_boxed(ctx, tx, fmt, *statement).await
            }
            Stmt::Set(set_stmt) => execute_set_statement(set_stmt, ro_lsn).await,
            Stmt::Savepoint { name } => exec_savepoint(tx, &name, 0, ro_lsn),
            Stmt::ReleaseSavepoint { name } => exec_savepoint(tx, &name, 1, ro_lsn),
            Stmt::Rollback { savepoint: Some(s), .. } => exec_savepoint(tx, &s, 2, ro_lsn),
            Stmt::Query(q) => {
                let dml_write = query_is_strict_dml_write(ctx, &q);
                crate::session::scope_dml_write(dml_write, exec_query_root_boxed(ctx, tx, *q)).await
            }
            Stmt::Truncate(tr) => {
                let tx = need_tx(tx)?; let (db, name) = ctx.res_priv(truncate_target(&tr)?, P::Ddl)?;
                if let Some(result) = crate::session::truncate_temp_table(tx, &db, &name) {
                    result?;
                    return Ok(Out::empty_ok(tx.read_ts));
                }
                let s = ctx.need_tbl_upd(&db, &name, tx).await?; let busy = s.indexes.iter().any(|i| i.state == Is::WriteOnly);
                ensure!(!busy, DbError::ServerBusy(format!("index build on '{name}' in progress")));
                ctx.check_refs(&db, &name, None, tx, "truncate").await?; crate::table_data::clear(ctx, tx, s.table_id).await?;
                if let Some(aa) = ctx.auto_analyze { aa.remove_table(ctx.tid(), s.table_id); }
                ctx.catalog.reset_table_storage(ctx.tid(), s, tx, ctx.lock_mgr).await?; Ok(Out::empty_ok(tx.read_ts))
            }
            Stmt::CreateDatabase { db_name, if_not_exists, .. } => {
                let (tx, dbn) = (need_tx(tx)?, object_name_last(&db_name)); ctx.priv_check(&dbn, None, P::Ddl)?;
                ctx.catalog.create_database(ctx.tid(), &dbn, if_not_exists, tx, ctx.lock_mgr).await?; Ok(Out::empty_ok(tx.read_ts))
            }
            Stmt::CreateTable(ct) => execute_create_table_boxed(ctx, need_tx(tx)?, ct).await, Stmt::CreateView(cv) => {
                let tx = need_tx(tx)?; let (eff_db, name) = ctx.res_priv(&cv.name, P::Ddl)?;
                // Explicitly reject WITH [CASCADED|LOCAL] CHECK OPTION instead of silently ignoring.
                let opt_slice = match &cv.options {
                    sqlparser::ast::CreateTableOptions::With(o)
                    | sqlparser::ast::CreateTableOptions::Options(o)
                    | sqlparser::ast::CreateTableOptions::Plain(o)
                    | sqlparser::ast::CreateTableOptions::TableProperties(o) => o.as_slice(),
                    sqlparser::ast::CreateTableOptions::None => &[],
                };
                for o in opt_slice {
                    check_view_no_check_option(&o.to_string())?;
                }
                // Accept & sanitize MySQL DEFINER / SQL SECURITY / ALGORITHM clauses (mysqldump compat).
                let _sanitized_params = cv.params.as_ref();
                ensure!(!crate::session::query_uses_temp(&eff_db, &cv.query), unsup!("a view cannot reference a temporary table"));
                let vcols: Vec<String> = cv.columns.into_iter().map(|c| ident_name(&c.name)).collect(); let mut seen_vc = StrSet::new();
                for c in &vcols { ensure!(seen_vc.insert(lc(c)), sem_err!("duplicate column name '{c}' in view '{name}'")); }
                if !vcols.is_empty() && let Se::Select(s) = cv.query.body.as_ref()
                    && !s.projection.iter().any(|p| matches!(p, Si::Wildcard(_) | Si::QualifiedWildcard(_, _)))
                {
                    let (al, cl) = (vcols.len(), s.projection.len());
                    ensure!(al == cl, sem_err!("view '{name}' column list count ({al}) != query column count ({cl})"));
                }
                let vs = ViewSchema { db_id: 0, name, query_sql: format_mysql_node(&*cv.query), columns: vcols };
                let rep = cv.or_replace || cv.or_alter;
                ctx.catalog.create_view(ctx.tid(), &eff_db, vs, rep, cv.if_not_exists, tx, ctx.lock_mgr).await?; Ok(Out::empty_ok(tx.read_ts))
            }
            Stmt::CreateTrigger(ct) => {
                let tx = need_tx(tx)?; let (eff_db, table_name) = resolve_db_and_table(ctx.database, &ct.table_name)?;
                check_not_internal_gidx(&table_name)?; let (tr_db, name) = resolve_db_and_table(&eff_db, &ct.name)?;
                ensure!(eq_ci(&tr_db, &eff_db), unsup!("cross-database CREATE TRIGGER is not supported"));
                ctx.priv_check(&eff_db, Some(&table_name), P::Ddl)?;
                temp::require_persistent(&eff_db, &table_name)?;
                let timing = match ct.period {
                    Some(TriggerPeriod::Before) => TriggerTiming::Before, Some(TriggerPeriod::After) => TriggerTiming::After,
                    o => return Err(unsup!("trigger timing: {o:?}")),
                }; let event = match ct.events.first() {
                    Some(AstTriggerEvent::Insert) => TriggerEvent::Insert, Some(AstTriggerEvent::Update(_)) => TriggerEvent::Update,
                    Some(AstTriggerEvent::Delete) => TriggerEvent::Delete, o => return Err(unsup!("trigger event: {o:?}")),
                }; let body = ct.statements.ok_or_else(|| DbError::SyntaxError("CREATE TRIGGER missing body".into()))?;
                validate_trigger_statements(body.statements(), timing, event)?;
                crate::triggers::authorize_trigger_statements(ctx, &eff_db, body.statements())?;
                let raw_body_sql = body.statements().iter().map(format_mysql_node).collect::<Vec<_>>().join("; ");
                let body_sql = crate::triggers::format_trigger_body_mysql(&raw_body_sql);
                let tr = TriggerSchema {
                    db_id: 0,
                    name,
                    table_name,
                    timing,
                    event,
                    body_sql,
                    definer_role: Some(ctx.tenant.role),
                    definer_enforce_rbac: ctx.tenant.has_custom_grants(),
                    definer_grants: ctx.tenant.grants.clone(),
                }; let rep = ct.or_replace || ct.or_alter;
                ctx.catalog.create_trigger(ctx.tid(), &eff_db, tr, rep, tx, ctx.lock_mgr).await?; Ok(Out::empty_ok(tx.read_ts))
            }
            Stmt::DropTrigger(dt) => {
                let tx = need_tx(tx)?; let (eff_db, tr_name) = resolve_db_and_table(ctx.database, &dt.trigger_name)?;
                ctx.priv_check(&eff_db, None, P::Ddl)?; ctx.catalog.drop_trigger(ctx.tid(), &eff_db, &tr_name, dt.if_exists, tx, ctx.lock_mgr).await?;
                Ok(Out::empty_ok(tx.read_ts))
            }
            Stmt::CreateIndex(ci) => execute_create_index_boxed(ctx, need_tx(tx)?, ci).await,
            Stmt::AlterIndex { name, operation: AlterIndexOperation::RenameIndex { index_name } } => {
                let tx = need_tx(tx)?; let (eff_db, old_name) = resolve_db_and_table(ctx.database, &name)?;
                ctx.can_see_db(&eff_db)?;
                let has_db_ddl = ctx.priv_check(&eff_db, None, P::Ddl).is_ok();
                let table = match ctx.find_idx_table(&eff_db, &old_name, tx).await? {
                    Some(t) => t,
                    None if has_db_ddl => return Err(DbError::IndexNotFound(old_name)),
                    None => {
                        return Err(DbError::Forbidden(format!(
                            "principal '{}' lacks Ddl privilege on '{eff_db}.{old_name}'",
                            ctx.tenant.principal
                        )));
                    }
                };
                let cmd = ExtendedCommand::RenameIndex {
                    database: Some(eff_db.into_owned()), table, old_name, new_name: object_name_last(&index_name),
                }; execute_extended_command_boxed(ctx, Some(tx), cmd).await
            }
            Stmt::RenameTable(renames) => {
                let tx = need_tx(tx)?; for r in renames {
                    let (old_db, old_t) = resolve_db_and_table(ctx.database, &r.old_name)?;
                    let (new_db, new_t) = resolve_db_and_table(ctx.database, &r.new_name)?;
                    ensure!(eq_ci(&old_db, &new_db), unsup!("cross-database RENAME TABLE is not supported")); check_not_internal_gidx(&old_t)?;
                    check_not_internal_gidx(&new_t)?; ctx.priv_check(&old_db, Some(&old_t), P::Ddl)?; ctx.priv_check(&old_db, Some(&new_t), P::Ddl)?;
                    ctx.catalog.rename_table(ctx.tid(), &old_db, &old_t, &new_t, tx, ctx.lock_mgr).await?;
                }
                Ok(Out::empty_ok(tx.read_ts))
            }
            Stmt::Drop { object_type, if_exists, names, table, temporary, .. } => {
                execute_drop_boxed(ctx, need_tx(tx)?, (object_type, if_exists, names, table, temporary)).await
            }
            Stmt::AlterTable(at) => {
                let tx = need_tx(tx)?; let (eff_db, tname) = resolve_db_and_table(ctx.database, &at.name)?;
                check_not_internal_gidx(&tname)?; execute_alter_table_boxed(&ctx.with_db(&eff_db), tx, &tname, at.operations).await
            }
            Stmt::Insert(ins) => execute_insert_boxed(ctx, need_tx(tx)?, ins).await,
            Stmt::Update(u) => execute_update_boxed(ctx, need_tx(tx)?, u).await,
            Stmt::Delete(del) => execute_delete_boxed(ctx, need_tx(tx)?, del).await, other => Err(unsup!("unsupported SQL statement: {other}")),
        }
    }
}

/// Dispatch `SHOW WARNINGS`, `SHOW ERRORS`, `SHOW GRANTS`, `SHOW EVENTS`,
/// `SHOW PROCEDURE STATUS`, `SHOW FUNCTION STATUS`, and `SHOW COUNT(*) WARNINGS/ERRORS`.
pub async fn execute_show_named(
    ctx: &Ctx<'_>,
    words: &[String],
    filter: Option<&sqlparser::ast::ShowStatementFilter>,
    lsn: Lsn,
) -> Res<Out> {
    let refs: Vec<&str> = words.iter().map(String::as_str).collect();
    match refs.as_slice() {
        ["WARNINGS"] => Ok(execute_show_warnings(lsn)),
        ["ERRORS"] => Ok(execute_show_errors(lsn)),
        ["COUNT", "WARNINGS"] => Ok(execute_show_count_warnings(lsn)),
        ["COUNT", "ERRORS"] => Ok(execute_show_count_errors(lsn)),
        ["GRANTS"] => execute_show_grants(ctx, None, lsn).await,
        ["GRANTS", "FOR", rest @ ..] if !rest.is_empty() => {
            execute_show_grants(ctx, Some(&rest.join(" ")), lsn).await
        }
        ["EVENTS"] => execute_show_events(filter, lsn),
        ["PROCEDURE", "STATUS"] | ["FUNCTION", "STATUS"] => {
            execute_show_routine_status(filter, lsn)
        }
        _ => Err(unsup!("unsupported SHOW statement: SHOW {}", words.join(" "))),
    }
}

/// Reject `CREATE VIEW ... WITH [CASCADED|LOCAL] CHECK OPTION` using SQL lexical scanning
/// (immune to newlines/tabs/multiple spaces while ignoring string literals and comments).
pub fn check_view_no_check_option(raw_sql: &str) -> Res<()> {
    let b = raw_sql.as_bytes();
    let mut i = 0usize;
    let mut in_cond = false;
    let mut prev_is_check = false;
    let no_bs = crate::expr::no_backslash_escapes();
    while i < b.len() {
        let c = b[i];
        if c.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if c == b'#'
            || (c == b'-'
                && b.get(i + 1) == Some(&b'-')
                && b.get(i + 2).is_none_or(|x| x.is_ascii_whitespace() || x.is_ascii_control()))
        {
            i = raw_sql[i..].find('\n').map_or(b.len(), |p| i + p + 1);
            continue;
        }
        if c == b'/' && b.get(i + 1) == Some(&b'*') {
            if b.get(i + 2) == Some(&b'!') {
                let d = b[i + 3..(i + 9).min(b.len())]
                    .iter()
                    .take_while(|x| x.is_ascii_digit())
                    .count();
                in_cond = true;
                i += 3 + d;
            } else {
                i = raw_sql[i + 2..].find("*/").map_or(b.len(), |p| i + 2 + p + 2);
            }
            continue;
        }
        if in_cond && c == b'*' && b.get(i + 1) == Some(&b'/') {
            in_cond = false;
            i += 2;
            continue;
        }
        if matches!(c, b'\'' | b'"' | b'`') {
            let q = c;
            i += 1;
            while i < b.len() {
                if b[i] == b'\\' && q != b'`' && !no_bs {
                    i = (i + 2).min(b.len());
                } else if b[i] == q && b.get(i + 1) == Some(&q) {
                    i += 2;
                } else if b[i] == q {
                    i += 1;
                    break;
                } else {
                    i += 1;
                }
            }
            prev_is_check = false;
            continue;
        }
        if c.is_ascii_alphanumeric() || c == b'_' {
            let start = i;
            i += 1;
            while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_') {
                i += 1;
            }
            let word = &raw_sql[start..i];
            if prev_is_check && word.eq_ignore_ascii_case("OPTION") {
                return Err(unsup!("CREATE VIEW ... WITH CHECK OPTION is not supported"));
            }
            prev_is_check = word.eq_ignore_ascii_case("CHECK");
            continue;
        }
        prev_is_check = false;
        i += raw_sql[i..].chars().next().map_or(1, char::len_utf8);
    }
    Ok(())
}

fn parse_mysql_bool(val: &D, var_name: &str) -> Res<bool> {
    match val {
        D::Bool(b) => Ok(*b),
        D::Int64(0) | D::UInt64(0) => Ok(false),
        D::Int64(1) | D::UInt64(1) => Ok(true),
        D::String(s) => match s.trim().to_ascii_uppercase().as_str() {
            "ON" | "TRUE" | "1" => Ok(true),
            "OFF" | "FALSE" | "0" => Ok(false),
            _ => Err(DbError::TypeError(format!(
                "Variable '{var_name}' can't be set to the value of '{s}'"
            ))),
        },
        other => Err(DbError::TypeError(format!(
            "Variable '{var_name}' can't be set to the value of '{other:?}'"
        ))),
    }
}

fn eval_sys_var_expr(expr: &E) -> Res<(bool, D)> {
    if let E::Identifier(id) = expr {
        if eq_ci(&id.value, "DEFAULT") {
            return Ok((true, D::Null));
        }
        return Ok((false, D::String(id.value.clone())));
    }
    Ok((false, eval_expr(expr, &[], &Scope::default())?))
}

async fn apply_set_assignment(
    scope: Option<sqlparser::ast::ContextModifier>,
    variable: &ObjectName,
    value_expr: &E,
) -> Res<()> {
    if matches!(scope, Some(sqlparser::ast::ContextModifier::Global)) {
        return Err(DbError::Forbidden(
            "SET GLOBAL is not supported; use SESSION scope".into(),
        ));
    }
    let raw_joined = variable
        .0
        .iter()
        .map(crate::expr::object_name_part)
        .collect::<Vec<_>>()
        .join(".");
    let trimmed = raw_joined.trim();

    // User-defined session variable: `SET @x = <expr>` (single `@`, not `@@`).
    if let Some(user_var) = trimmed.strip_prefix('@')
        && !user_var.starts_with('@')
    {
        ensure!(
            !user_var.is_empty(),
            DbError::SyntaxError("empty user variable name".into())
        );
        let val = if crate::expr::expr_has_get_lock(value_expr) {
            eval_expr_async(value_expr, &[], &Scope::default()).await?
        } else {
            eval_expr(value_expr, &[], &Scope::default())?
        };
        crate::session::set_user_var(user_var, val)?;
        return Ok(());
    }

    // System variable: strip leading `@@`, check `global.` / `session.` / `local.`.
    let no_at = trimmed.strip_prefix("@@").unwrap_or(trimmed);
    let lower = no_at.to_ascii_lowercase();
    if lower.starts_with("global.") {
        return Err(DbError::Forbidden(
            "SET GLOBAL is not supported; use SESSION scope".into(),
        ));
    }
    let var_name = lower
        .strip_prefix("session.")
        .or_else(|| lower.strip_prefix("local."))
        .unwrap_or(&lower);

    let (is_def, val) = eval_sys_var_expr(value_expr)?;
    match var_name {
        "foreign_key_checks" => {
            let b = if is_def {
                true
            } else {
                parse_mysql_bool(&val, var_name)?
            };
            crate::session::set_foreign_key_checks(b)?;
        }
        "time_zone" => {
            let tz_str = if is_def {
                "UTC"
            } else {
                val.as_str().ok_or_else(|| {
                    DbError::UnknownTimeZone(val.to_string_lossy().unwrap_or_default())
                })?
            };
            crate::session::set_time_zone(tz_str)?;
        }
        "innodb_lock_wait_timeout" => {
            let secs = if is_def {
                50u64
            } else {
                let n = val.as_i64().ok_or_else(|| {
                    DbError::TypeError("innodb_lock_wait_timeout requires an integer".into())
                })?;
                ensure!(
                    (1..=107_374_182).contains(&n),
                    DbError::DataOutOfRange(
                        "innodb_lock_wait_timeout must be between 1 and 107374182".into()
                    )
                );
                n as u64
            };
            crate::session::set_innodb_lock_wait_timeout(secs)?;
        }
        "group_concat_max_len" => {
            let len = if is_def {
                1024usize
            } else {
                let n = val.as_i64().ok_or_else(|| {
                    DbError::TypeError("group_concat_max_len requires an integer".into())
                })?;
                ensure!(
                    n >= 4,
                    DbError::DataOutOfRange("group_concat_max_len must be >= 4".into())
                );
                n as usize
            };
            crate::session::set_group_concat_max_len(len)?;
        }
        "sql_mode" => {
            let s = if is_def {
                crate::session::DEFAULT_SQL_MODE
            } else {
                val.as_str()
                    .ok_or_else(|| DbError::TypeError("sql_mode requires a string".into()))?
            };
            crate::session::set_mode(s)?;
            if !is_def {
                let stored_only = crate::session::stored_only_sql_mode_flags(s);
                if !stored_only.is_empty() {
                    crate::session::push_warning(simpledb_common::SqlWarning::note(
                        1235,
                        format!(
                            "sql_mode flag(s) {} stored for compatibility only and not enforced at runtime",
                            stored_only.join(", ")
                        ),
                    ));
                }
            }
        }
        "names" => {
            if is_def || val.is_null() {
                ignore_no_session(crate::session::set_names(
                    "utf8mb4",
                    crate::session::DEFAULT_UTF8MB4_COLLATION,
                ))?;
            } else {
                let cs = val.as_str().ok_or_else(|| {
                    DbError::TypeError("names requires a character set string".into())
                })?;
                let coll = crate::session::default_collation_for_charset(cs)?;
                ignore_no_session(crate::session::set_names(coll.charset(), coll))?;
            }
        }
        "character_set_client" => {
            if is_def || val.is_null() {
                ignore_no_session(crate::session::set_character_set_client("utf8mb4"))?;
            } else {
                let cs = val.as_str().ok_or_else(|| {
                    DbError::TypeError("character_set_client requires a character set string".into())
                })?;
                let _ = crate::session::default_collation_for_charset(cs)?;
                ignore_no_session(crate::session::set_character_set_client(cs))?;
            }
        }
        "character_set_connection" => {
            if is_def || val.is_null() {
                ignore_no_session(crate::session::set_character_set_connection(
                    "utf8mb4",
                    Some(crate::session::DEFAULT_UTF8MB4_COLLATION),
                ))?;
            } else {
                let cs = val.as_str().ok_or_else(|| {
                    DbError::TypeError("character_set_connection requires a character set string".into())
                })?;
                let coll = crate::session::default_collation_for_charset(cs)?;
                ignore_no_session(crate::session::set_character_set_connection(
                    coll.charset(),
                    Some(coll),
                ))?;
            }
        }
        "character_set_results" => {
            if is_def {
                ignore_no_session(crate::session::set_character_set_results("utf8mb4"))?;
            } else if val.is_null() {
                ignore_no_session(crate::session::set_character_set_results(""))?;
            } else {
                let cs = val.as_str().ok_or_else(|| {
                    DbError::TypeError("character_set_results requires a character set string".into())
                })?;
                let _ = crate::session::default_collation_for_charset(cs)?;
                ignore_no_session(crate::session::set_character_set_results(cs))?;
            }
        }
        "collation_connection" => {
            let coll = if is_def {
                crate::session::DEFAULT_UTF8MB4_COLLATION
            } else {
                let cn = val.as_str().ok_or_else(|| {
                    DbError::TypeError("collation_connection requires a string".into())
                })?;
                Coll::try_from_name(cn)?
            };
            ignore_no_session(crate::session::set_collation_connection(coll.charset(), coll))?;
        }
        "unique_checks" => {
            if !is_def && !parse_mysql_bool(&val, var_name)? {
                crate::session::push_warning(simpledb_common::SqlWarning::note(
                    1235,
                    "SET unique_checks = 0 accepted as compatibility no-op; unique constraints remain enforced",
                ));
            }
        }
        "autocommit" => {
            let b = if is_def { true } else { parse_mysql_bool(&val, var_name)? };
            ignore_no_session(crate::session::set_autocommit(b))?;
        }
        "transaction_read_only" | "tx_read_only" => {
            let b = if is_def { false } else { parse_mysql_bool(&val, var_name)? };
            ignore_no_session(crate::session::set_transaction_read_only(b))?;
        }
        "sql_auto_is_null" => {
            let b = if is_def { false } else { parse_mysql_bool(&val, var_name)? };
            ignore_no_session(crate::session::set_sql_auto_is_null(b))?;
            if !is_def && b {
                crate::session::push_warning(simpledb_common::SqlWarning::note(
                    1235,
                    "SET sql_auto_is_null = 1 accepted as compatibility no-op; WHERE auto_increment_col IS NULL lookup is not supported",
                ));
            }
        }
        "max_execution_time" => {
            let v = if is_def {
                None
            } else {
                let n = parse_mysql_u64(&val, var_name)?;
                Some(n)
            };
            ignore_no_session(crate::session::set_max_execution_time_ms(v))?;
        }
        "information_schema_stats_expiry" => {
            let secs = if is_def { 86_400 } else { parse_mysql_u64(&val, var_name)? };
            ignore_no_session(crate::session::set_information_schema_stats_expiry(secs))?;
            if !is_def && secs != 86_400 {
                crate::session::push_warning(simpledb_common::SqlWarning::note(
                    1235,
                    format!(
                        "SET information_schema_stats_expiry = {secs} accepted as compatibility no-op; INFORMATION_SCHEMA statistics are computed live"
                    ),
                ));
            }
        }
        "lc_time_names" => {
            let loc = if is_def {
                "en_US"
            } else {
                val.as_str()
                    .ok_or_else(|| DbError::TypeError("lc_time_names requires a string".into()))?
            };
            ignore_no_session(crate::session::set_lc_time_names(loc))?;
            if !is_def && !loc.trim().eq_ignore_ascii_case("en_US") {
                crate::session::push_warning(simpledb_common::SqlWarning::note(
                    1235,
                    format!(
                        "SET lc_time_names = '{}' accepted as compatibility no-op; date/time names remain en_US",
                        loc.trim()
                    ),
                ));
            }
        }
        "wait_timeout" => {
            let secs = if is_def { 28_800 } else { parse_mysql_u64(&val, var_name)? };
            ignore_no_session(crate::session::set_wait_timeout(secs))?;
        }
        "interactive_timeout" => {
            let secs = if is_def { 28_800 } else { parse_mysql_u64(&val, var_name)? };
            ignore_no_session(crate::session::set_interactive_timeout(secs))?;
        }
        "net_read_timeout" => {
            let secs = if is_def { 30 } else { parse_mysql_u64(&val, var_name)? };
            ignore_no_session(crate::session::set_net_read_timeout(secs))?;
        }
        "net_write_timeout" => {
            let secs = if is_def { 60 } else { parse_mysql_u64(&val, var_name)? };
            ignore_no_session(crate::session::set_net_write_timeout(secs))?;
        }
        "lock_wait_timeout" => {
            if is_def {
                ignore_no_session(crate::session::reset_lock_wait_timeout())?;
            } else {
                let secs = parse_mysql_u64(&val, var_name)?;
                ignore_no_session(crate::session::set_lock_wait_timeout(secs))?;
            }
        }
        "div_precision_increment" => {
            let inc = if is_def {
                4u8
            } else {
                let n = parse_mysql_u64(&val, var_name)?;
                ensure!(
                    n <= 30,
                    DbError::DataOutOfRange(format!("div_precision_increment {n} out of range (0..=30)"))
                );
                n as u8
            };
            ignore_no_session(crate::session::set_div_precision_increment(inc))?;
        }
        // Standard mysqldump / connector session variables accepted as compatibility no-ops.
        "sql_notes" | "sql_quote_show_create" => {
            if !is_def {
                let _ = parse_mysql_bool(&val, var_name)?;
            }
        }
        "sql_require_primary_key" => {
            if !is_def && parse_mysql_bool(&val, var_name)? {
                crate::session::push_warning(simpledb_common::SqlWarning::note(
                    1235,
                    "SET sql_require_primary_key = 1 accepted as compatibility no-op; tables without primary key remain allowed",
                ));
            }
        }
        "sql_safe_updates" => {
            if !is_def && parse_mysql_bool(&val, var_name)? {
                crate::session::push_warning(simpledb_common::SqlWarning::note(
                    1235,
                    "SET sql_safe_updates = 1 accepted as compatibility no-op; unindexed UPDATE/DELETE restrictions are not enforced",
                ));
            }
        }
        "character_set_database" | "collation_database" | "old_passwords" => {}
        _ => return Err(DbError::UnknownSystemVariable(var_name.to_owned())),
    }
    Ok(())
}

fn ignore_no_session(res: Res<()>) -> Res<()> {
    match res {
        Ok(()) => Ok(()),
        Err(DbError::SemanticError(_)) if crate::session::ACTIVE.try_with(|_| ()).is_err() => Ok(()),
        Err(e) => Err(e),
    }
}

fn parse_mysql_u64(val: &D, var_name: &str) -> Res<u64> {
    match val {
        D::Int64(n) if *n >= 0 => Ok(*n as u64),
        D::UInt64(u) => Ok(*u),
        D::Bool(b) => Ok(u64::from(*b)),
        D::Int64(n) => Err(DbError::DataOutOfRange(format!(
            "Variable '{var_name}' cannot be negative ({n})"
        ))),
        _ => Err(DbError::TypeError(format!(
            "Variable '{var_name}' requires a non-negative integer"
        ))),
    }
}

async fn execute_set_statement(set_stmt: sqlparser::ast::Set, ro_lsn: Lsn) -> Res<Out> {
    use sqlparser::ast::Set;
    match set_stmt {
        Set::SetNames {
            charset_name,
            collation_name,
        } => {
            let def_coll = crate::session::default_collation_for_charset(&charset_name.value)?;
            let eff_coll = match collation_name {
                Some(cn) => {
                    let parsed = Coll::try_from_name(&cn)?;
                    ddl::check_charset_collation_compat(&charset_name.value, parsed)?;
                    parsed
                }
                None => def_coll,
            };
            ignore_no_session(crate::session::set_names(eff_coll.charset(), eff_coll))?;
            Ok(Out::empty_ok(ro_lsn))
        }
        Set::SetNamesDefault {} => {
            ignore_no_session(crate::session::set_names(
                "utf8mb4",
                crate::session::DEFAULT_UTF8MB4_COLLATION,
            ))?;
            Ok(Out::empty_ok(ro_lsn))
        }
        Set::SetTimeZone { value, .. } => {
            let (is_def, val) = eval_sys_var_expr(&value)?;
            let tz_str = if is_def {
                "UTC"
            } else {
                val.as_str().ok_or_else(|| {
                    DbError::UnknownTimeZone(val.to_string_lossy().unwrap_or_default())
                })?
            };
            crate::session::set_time_zone(tz_str)?;
            Ok(Out::empty_ok(ro_lsn))
        }
        Set::SingleAssignment {
            scope,
            variable,
            values,
            ..
        } => {
            ensure!(
                values.len() == 1,
                DbError::SyntaxError("SET assignment requires a single value".into())
            );
            apply_set_assignment(scope, &variable, &values[0]).await?;
            Ok(Out::empty_ok(ro_lsn))
        }
        Set::MultipleAssignments { assignments } => {
            for a in assignments {
                apply_set_assignment(a.scope, &a.name, &a.value).await?;
            }
            Ok(Out::empty_ok(ro_lsn))
        }
        other => Err(unsup!("unsupported SQL statement: SET {other}")),
    }
}

#[cfg(test)]
mod wave2_ddl_meta_tests {
    use super::*;
    use crate::{QueryRequestOpts, SqlEngine};
    use simpledb_catalog::{CatalogManager, TenantRegistry};
    use simpledb_common::config::{ObjectStoreConfig, StorageConfig, TxnConfig};
    use simpledb_common::{IsolationLevel, TenantContext};
    use simpledb_storage::PrimaryStorage;
    use simpledb_txn::TxnManager;

    async fn setup_engine() -> (tempfile::TempDir, Arc<SqlEngine>, TenantContext) {
        let dir = tempfile::tempdir().unwrap();
        let scfg = StorageConfig {
            object_store: ObjectStoreConfig::LocalFs {
                root: dir.path().to_string_lossy().into(),
            },
            group_commit_interval_ms: 2,
            blob_inline_threshold_bytes: 128,
            ..Default::default()
        };
        let storage = PrimaryStorage::open(scfg.clone()).await.unwrap();
        let tenants = TenantRegistry::new(storage.clone());
        tenants.bootstrap().await.unwrap();
        let sql = SqlEngine::new(
            storage.clone(),
            TxnManager::new("cell-0", TxnConfig::default(), storage.clone()),
            CatalogManager::new(storage.clone()),
            tenants,
            scfg.blob_inline_threshold_bytes,
            500,
        );
        (dir, sql, TenantContext::default_tenant())
    }

    fn opts(sid: Option<uuid::Uuid>, tx_id: Option<uuid::Uuid>) -> QueryRequestOpts {
        QueryRequestOpts {
            database: "default".into(),
            tx_id,
            session_id: sid,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn wave2_session_vars_fk_checks_savepoint_and_set_names() {
        let (_dir, sql, t) = setup_engine().await;
        let sid = sql.sessions.open(&t).unwrap();
        let q = |s: &'static str| sql.execute(&t, opts(Some(sid), None), s, &[]);

        // SET NAMES supports latin1, utf8mb4 + explicit collation, rejects invalid collation (1273) & mismatch.
        q("SET NAMES latin1").await.unwrap();
        q("SET NAMES utf8mb4 COLLATE utf8mb4_0900_ai_ci").await.unwrap();
        let bad_coll = q("SET NAMES utf8mb4 COLLATE bogus_coll").await.unwrap_err();
        assert_eq!(bad_coll.mysql_errno(), 1273);
        assert!(q("SET NAMES latin1 COLLATE utf8mb4_bin").await.is_err());

        // SET session variables, @user_vars, SET GLOBAL rejection, unknown sysvar (1193), invalid tz (1298).
        q("SET time_zone = '+08:00'").await.unwrap();
        let tz_out = q("SHOW VARIABLES LIKE 'time_zone'").await.unwrap();
        assert_eq!(tz_out.rows[0][1].as_str(), Some("+08:00"));
        assert_eq!(q("SET time_zone = 'Mars/Olympus'").await.unwrap_err().mysql_errno(), 1298);

        q("SET innodb_lock_wait_timeout = 12").await.unwrap();
        assert_eq!(
            q("SHOW VARIABLES LIKE 'innodb_lock_wait_timeout'").await.unwrap().rows[0][1].as_str(),
            Some("12")
        );
        q("SET group_concat_max_len = 8192").await.unwrap();
        assert_eq!(
            q("SHOW VARIABLES LIKE 'group_concat_max_len'").await.unwrap().rows[0][1].as_str(),
            Some("8192")
        );
        q("SET @my_var = 42").await.unwrap();
        assert_eq!(
            sql.sessions.get_user_var(&t, sid, "my_var").unwrap(),
            Some(D::Int64(42))
        );
        assert!(matches!(
            q("SET GLOBAL foreign_key_checks = 0").await.unwrap_err(),
            DbError::Forbidden(_)
        ));
        assert_eq!(q("SET no_such_mysql_var = 1").await.unwrap_err().mysql_errno(), 1193);

        // foreign_key_checks = 0 bypasses child INSERT, parent DROP/TRUNCATE, and ADD FK checks.
        q("CREATE TABLE p (id INT PRIMARY KEY)").await.unwrap();
        q("CREATE TABLE c (id INT PRIMARY KEY, pid INT, CONSTRAINT fk_p FOREIGN KEY (pid) REFERENCES p(id))").await.unwrap();
        assert!(q("INSERT INTO c VALUES (1, 999)").await.is_err());
        q("SET foreign_key_checks = 0").await.unwrap();
        q("INSERT INTO c VALUES (1, 999)").await.unwrap();
        q("TRUNCATE TABLE p").await.unwrap();
        q("DROP TABLE p").await.unwrap();
        q("SET foreign_key_checks = 1").await.unwrap();

        // Autocommit SAVEPOINT / RELEASE SAVEPOINT are silent no-ops; ROLLBACK TO still errors 1305.
        q("SAVEPOINT sp_auto").await.unwrap();
        q("RELEASE SAVEPOINT sp_auto").await.unwrap();
        assert_eq!(
            q("ROLLBACK TO SAVEPOINT sp_auto").await.unwrap_err().mysql_errno(),
            1305
        );
        // Inside an explicit BEGIN tx, missing RELEASE SAVEPOINT still errors 1305.
        let (tok, _) = sql.txn_manager().begin(&t, IsolationLevel::RepeatableRead, false).unwrap();
        assert_eq!(
            sql.execute(&t, opts(Some(sid), Some(tok.tx_id)), "RELEASE SAVEPOINT missing_sp", &[])
                .await
                .unwrap_err()
                .mysql_errno(),
            1305
        );
        sql.txn_manager().rollback(t.tenant_id, tok.tx_id).await.unwrap();
    }

    #[tokio::test]
    async fn wave2_ddl_charset_fk_index_autoinc_lower_temp_alter_and_triggers() {
        let (_dir, sql, t) = setup_engine().await;
        let sid = sql.sessions.open(&t).unwrap();
        let q = |s: &'static str| sql.execute(&t, opts(Some(sid), None), s, &[]);

        // Reject invalid collation (1273), FULLTEXT index, ON DELETE SET DEFAULT.
        assert_eq!(
            q("CREATE TABLE bad_c (a VARCHAR(10) COLLATE not_a_collation)").await.unwrap_err().mysql_errno(),
            1273
        );
        assert!(matches!(
            q("CREATE TABLE bad_ft (id INT PRIMARY KEY, body TEXT, FULLTEXT KEY ft_b (body))").await.unwrap_err(),
            DbError::Unsupported(_)
        ));
        q("CREATE TABLE parent_u (id INT PRIMARY KEY, code VARCHAR(16), UNIQUE KEY uk_code (code))").await.unwrap();
        assert!(matches!(
            q("CREATE TABLE bad_sd (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES parent_u(id) ON DELETE SET DEFAULT)").await.unwrap_err(),
            DbError::Unsupported(_)
        ));

        // DEFAULT CHARSET + column CHARACTER SET + AUTO_INCREMENT lowering + NOT ENFORCED CHECK + ON UPDATE NOW().
        q("CREATE TABLE items (
            id MEDIUMINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            tag CHAR(6) CHARACTER SET ascii,
            bin4 BINARY(4),
            vbin VARBINARY(8),
            val INT CHECK (val > 0) NOT ENFORCED,
            upd DATETIME(3) ON UPDATE NOW(3)
        ) DEFAULT CHARSET=latin1 AUTO_INCREMENT=100").await.unwrap();
        // NOT ENFORCED check allows val = -5; CHAR(6) trims trailing spaces; BINARY(4) zero-pads.
        q("INSERT INTO items (tag, bin4, vbin, val) VALUES ('ab   ', X'0102', X'AA', -5)").await.unwrap();
        let r = q("SELECT id, tag, bin4, vbin, val FROM items").await.unwrap().rows;
        assert_eq!(r[0][0], D::UInt64(100));
        assert_eq!(r[0][1], D::String("ab".into()));
        assert_eq!(r[0][2], D::Bytes(vec![1, 2, 0, 0].into()));
        assert_eq!(r[0][3], D::Bytes(vec![0xAA].into()));
        assert_eq!(r[0][4], D::Int64(-5));

        // Raise then lower AUTO_INCREMENT down to max+1 (101).
        q("ALTER TABLE items AUTO_INCREMENT = 500, ALGORITHM = INPLACE, LOCK = NONE").await.unwrap();
        let ddl_hi = q("SHOW CREATE TABLE items").await.unwrap().rows[0][1].as_str().unwrap().to_owned();
        assert!(ddl_hi.contains("AUTO_INCREMENT=500"), "{ddl_hi}");
        q("ALTER TABLE items AUTO_INCREMENT = 10").await.unwrap();
        let ddl_lo = q("SHOW CREATE TABLE items").await.unwrap().rows[0][1].as_str().unwrap().to_owned();
        assert!(ddl_lo.contains("AUTO_INCREMENT=101"), "{ddl_lo}");
        assert_eq!(q("INSERT INTO items (tag, val) VALUES ('z', 1)").await.unwrap().last_insert_id, Some(101));

        // Child FK auto-creates non-unique B-Tree index when no leading index exists;
        // REFERENTIAL_CONSTRAINTS resolves actual referenced UNIQUE constraint name (`uk_code`).
        q("CREATE TABLE child_fk (
            id INT PRIMARY KEY,
            pcode VARCHAR(16),
            CONSTRAINT fk_pcode FOREIGN KEY (pcode) REFERENCES parent_u(code)
        )").await.unwrap();
        let idx_rows = q("SHOW INDEX FROM child_fk").await.unwrap();
        assert_eq!(idx_rows.columns.len(), 15);
        assert!(idx_rows.rows.iter().any(|r| r[2].as_str() == Some("fk_pcode") && r[4].as_str() == Some("pcode")));
        let rc = q("SELECT UNIQUE_CONSTRAINT_NAME FROM information_schema.referential_constraints WHERE CONSTRAINT_NAME = 'fk_pcode'").await.unwrap();
        assert_eq!(rc.rows[0][0].as_str(), Some("uk_code"));

        // TEMPORARY TABLE ALTER TABLE + CREATE/DROP/RENAME INDEX.
        q("CREATE TEMPORARY TABLE tmp_t (id INT PRIMARY KEY, a INT)").await.unwrap();
        q("INSERT INTO tmp_t VALUES (1, 10), (2, 20)").await.unwrap();
        q("ALTER TABLE tmp_t ADD COLUMN b VARCHAR(16) DEFAULT 'hi'").await.unwrap();
        q("CREATE UNIQUE INDEX idx_tmp_a ON tmp_t (a)").await.unwrap();
        assert!(q("INSERT INTO tmp_t VALUES (3, 10, 'dup')").await.is_err());
        q("ALTER TABLE tmp_t RENAME INDEX idx_tmp_a TO idx_tmp_a2").await.unwrap();
        q("DROP INDEX idx_tmp_a2 ON tmp_t").await.unwrap();
        q("INSERT INTO tmp_t VALUES (3, 10, 'ok')").await.unwrap();
        assert_eq!(q("SELECT COUNT(*) FROM tmp_t").await.unwrap().rows[0][0], D::Int64(3));

        // Trigger with IF / ELSEIF / ELSE / END IF + SIGNAL SQLSTATE directly via `execute`!
        q("CREATE TABLE tr_tbl (id INT PRIMARY KEY, v INT)").await.unwrap();
        q(
            "CREATE TRIGGER trg_check BEFORE INSERT ON tr_tbl FOR EACH ROW \
             BEGIN \
               IF NEW.v < 0 THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'must be non-negative'; \
               ELSEIF NEW.v = 0 THEN SET NEW.v = 100; \
               ELSE SET NEW.v = NEW.v + 1; \
               END IF; \
             END",
        )
        .await
        .unwrap();
        let sig_err = q("INSERT INTO tr_tbl VALUES (1, -3)").await.unwrap_err().to_string();
        assert!(sig_err.contains("must be non-negative"), "{sig_err}");
        q("INSERT INTO tr_tbl VALUES (2, 0), (3, 5)").await.unwrap();
        assert_eq!(
            q("SELECT id, v FROM tr_tbl ORDER BY id").await.unwrap().rows,
            vec![vec![D::Int64(2), D::Int64(100)], vec![D::Int64(3), D::Int64(6)]]
        );
    }

    #[tokio::test]
    async fn wave2_show_and_information_schema_mysql84_completeness() {
        let (_dir, sql, t) = setup_engine().await;
        let sid = sql.sessions.open(&t).unwrap();
        let q = |s: &'static str| sql.execute(&t, opts(Some(sid), None), s, &[]);

        q("CREATE TABLE meta_t (id BIGINT UNSIGNED PRIMARY KEY, name VARCHAR(32) COMMENT 'user name', INDEX idx_n (name)) COMMENT='meta table'").await.unwrap();
        q("CREATE DEFINER='root'@'localhost' SQL SECURITY DEFINER VIEW meta_v AS SELECT id, name FROM meta_t").await.unwrap();
        q("CREATE TRIGGER meta_tr AFTER INSERT ON meta_t FOR EACH ROW SELECT 1").await.unwrap();

        // Exact MySQL 8.0/8.4 SHOW column counts & contents.
        assert_eq!(q("SHOW COLUMNS FROM meta_t").await.unwrap().columns.len(), 6);
        let full_cols = q("SHOW FULL COLUMNS FROM meta_t").await.unwrap();
        assert_eq!(full_cols.columns.len(), 9);
        assert_eq!(full_cols.rows[1][8].as_str(), Some("user name"));
        assert_eq!(q("SHOW INDEX FROM meta_t").await.unwrap().columns.len(), 15);
        assert_eq!(q("SHOW TABLE STATUS").await.unwrap().columns.len(), 18);
        assert_eq!(q("SHOW CREATE VIEW meta_v").await.unwrap().columns.len(), 4);
        assert_eq!(q("SHOW TRIGGERS").await.unwrap().columns.len(), 11);
        assert_eq!(q("SHOW CREATE TRIGGER meta_tr").await.unwrap().columns.len(), 7);
        assert_eq!(q("SHOW CHARACTER SET").await.unwrap().columns.len(), 4);
        assert_eq!(q("SHOW COLLATION").await.unwrap().columns.len(), 7);
        assert_eq!(q("SHOW PROCESSLIST").await.unwrap().columns.len(), 8);
        assert_eq!(q("SHOW PROCEDURE STATUS").await.unwrap().columns.len(), 11);
        assert_eq!(q("SHOW FUNCTION STATUS").await.unwrap().columns.len(), 11);
        assert_eq!(q("SHOW EVENTS").await.unwrap().columns.len(), 15);
        assert_eq!(q("SHOW WARNINGS").await.unwrap().columns.len(), 3);
        assert_eq!(q("SHOW ERRORS").await.unwrap().columns.len(), 3);
        let grants = q("SHOW GRANTS").await.unwrap();
        assert!(!grants.rows.is_empty());
        assert!(grants.rows[0][0].as_str().unwrap().starts_with("GRANT "));
        let dbs = q("SHOW DATABASES").await.unwrap();
        assert!(dbs.rows.iter().any(|r| r[0].as_str() == Some("information_schema")));

        // Verify SHOW VARIABLES version = 8.4.4-... and key mysqldump/ORM variables exist.
        let ver = q("SHOW VARIABLES LIKE 'version'").await.unwrap().rows[0][1].as_str().unwrap().to_owned();
        assert!(ver.starts_with("8.4.4-SimpleDB-"), "{ver}");
        assert_eq!(q("SHOW VARIABLES LIKE 'gtid_mode'").await.unwrap().rows[0][1].as_str(), Some("OFF"));
        assert_eq!(q("SHOW VARIABLES LIKE 'log_bin'").await.unwrap().rows[0][1].as_str(), Some("OFF"));

        // Verify all INFORMATION_SCHEMA tables query cleanly with exact MySQL 8.0 schemas.
        let cases: &[(&str, usize)] = &[
            ("tables", 21), ("columns", 22), ("statistics", 18), ("table_constraints", 7),
            ("key_column_usage", 12), ("referential_constraints", 11), ("schemata", 6),
            ("views", 10), ("triggers", 22), ("processlist", 8), ("partitions", 25),
            ("character_sets", 4), ("collations", 7), ("collation_character_set_applicability", 2),
            ("user_privileges", 4), ("schema_privileges", 5), ("table_privileges", 6),
            ("routines", 31), ("parameters", 16), ("events", 24), ("files", 38),
            ("column_statistics", 4),
        ];
        for &(tbl, expected_cols) in cases {
            let sql_s = format!("SELECT * FROM information_schema.{tbl}");
            let out = sql.execute(&t, opts(Some(sid), None), &sql_s, &[]).await.unwrap();
            assert_eq!(out.columns.len(), expected_cols, "I_S.{tbl} column count mismatch");
        }
        // Verify UnsignedBigInt precision is 20 in INFORMATION_SCHEMA.COLUMNS.
        let ubig = q("SELECT NUMERIC_PRECISION FROM information_schema.columns WHERE TABLE_NAME = 'meta_t' AND COLUMN_NAME = 'id'").await.unwrap();
        assert_eq!(ubig.rows[0][0], D::Int64(20));
    }
}
