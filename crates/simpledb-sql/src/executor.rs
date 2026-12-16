use crate::cbo::{
    AutoAnalyzeTracker, CboAccessChoice, PhysicalJoinKind, choose_access_path_cbo,
    choose_physical_join, compute_table_stats_storage, estimate_filter_selectivity,
};
use crate::constraints::{
    check_table_constraints, enforce_parent_foreign_keys, enforce_parent_foreign_keys_batch,
    enforce_parent_foreign_keys_delete_batch, validate_child_foreign_keys,
    validate_fk_for_existing_rows_batched,
};
use crate::dist_plan::check_not_internal_gidx;
use crate::expr::{
    Coercibility as Coerc, ColumnBinding, CompiledPred, EqKey, InSetScope, MAX_BOUND_AST_BYTES,
    RowScope as Scope, bind_params, cmp_datum_collation, cmp_datum_sort, combine_collation_info,
    datum_ast_bytes, datum_to_ast_expr, datum_to_jsonb_value, eval_binary_datum, eval_expr,
    eval_predicate, expr_collation, expr_collation_info, expr_contains_agg, expr_has_subquery,
    expr_visit_no_subquery_mut, fn_arg_exprs, ident_name, is_agg_fn_name, is_deterministic_expr,
    make_in_set_expr, normalize_datum_for_collation, object_name_last, sql_type_to_data_type,
    try_resolve_col, update_exact_col_flags, wrap_column_collation, wrap_explicit_collation,
};
use crate::info_schema::{
    col_key_and_extra, execute_show_indexes, execute_show_status, execute_show_table_status,
    execute_show_triggers, execute_show_variables, extract_show_like_pattern,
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
    populate_generated_columns, populate_generated_columns_best_effort, table_scope,
    write_row_and_indexes, write_row_and_indexes_with_epk,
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
    CatalogManager, CheckConstraintDef, ColumnDef as Col, ForeignKeyDef, GeneratedColumnDef,
    IndexDef as Idx, IndexKind as Ik, IndexKind, IndexState as Is, ReferentialAction,
    TableSchema as Schema, TableSchema, TableStats, TenantRegistry, TriggerEvent, TriggerSchema,
    TriggerTiming, ViewSchema,
};
use simpledb_common::codec::{
    BlobRef, StoredCell, decode_datum_memcomparable, decode_row_cells_bytes, encode_blob_key,
    encode_canonical_json_val, encode_datum_memcomparable, encode_index_prefix,
    encode_inverted_index_prefix, encode_inverted_path_prefix, encode_inverted_val_prefix,
    encode_jpath_prefix, encode_pk_suffix, encode_row_key_from_pk_bytes,
    encode_table_all_data_prefix, encode_table_db_prefix, encode_table_key,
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
    TableObject, TableWithJoins as Twj, TriggerEvent as AstTriggerEvent, TriggerPeriod, Update,
    Use, Value, visit_expressions, visit_expressions_mut,
};
use std::borrow::Cow;
use std::cmp::Ordering as Ord;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::future::Future;
use std::ops::ControlFlow as Cf;
use std::pin::Pin;
use std::sync::Arc;

macro_rules! items {
    ($($i:item)*) => { $($i)* };
}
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
const INLJ_MAX_DRIVING_ROWS: usize = 256;
macro_rules! ensure {
    ($c:expr, $e:expr) => {
        if !($c) {
            return Err($e);
        }
    };
}
macro_rules! ret_if {
    ($c:expr => $v:expr) => {
        if $c {
            return $v;
        }
    };
    ($c:expr) => {
        if $c {
            return Ok(None);
        }
    };
}
macro_rules! cont_if {
    ($c:expr) => {
        if $c {
            continue;
        }
    };
}
macro_rules! brk_if {
    ($c:expr) => {
        if $c {
            break;
        }
    };
}
macro_rules! sem_err {
    ($($t:tt)*) => {
        DbError::SemanticError(format!($($t)*))
    };
}
macro_rules! unsup {
    ($($t:tt)*) => {
        DbError::Unsupported(format!($($t)*))
    };
}
fns! {
    fn eq_ci(a: &str, b: &str) -> bool { a.eq_ignore_ascii_case(b) }
    fn lc(s: &str) -> String { s.to_ascii_lowercase() }
    fn uc(s: &str) -> String { s.to_ascii_uppercase() }
    fn obj_uc(o: &ObjectName) -> String { uc(&object_name_last(o)) }
    fn null_expr() -> E { E::Value(Value::Null.into()) }
    fn col_meta(name: impl Into<String>, ty: impl Into<String>) -> ColumnMeta {
        ColumnMeta { name: name.into(), data_type: ty.into() }
    }
    fn col_bind(ta: Option<String>, cn: String, idx: usize, col: Coll) -> ColumnBinding {
        ColumnBinding { table_alias: ta, col_name: cn, index: idx, collation: col }
    }
    fn scope_colls(s: &Scope) -> Vec<Coll> { s.bindings.iter().map(|b| b.collation).collect() }
    fn dstr(s: impl Into<String>) -> D { D::String(s.into()) }
    fn pend(p: &[u8]) -> Bytes { prefix_end(p).unwrap() }
}
items! {
    fn finish_sp<T>(tx: &mut Tx, sp: usize, r: Res<T>) -> Res<T> { if r.is_err() { tx.rollback_to(sp); } r }
}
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
                let tag = format!("{pfx}{}", out.len());
                out.push((tag.clone(), std::mem::replace(sub, E::Identifier(Ident::new(&tag)))));
                return Ok(false);
            }
            Ok(true)
        });
    }
}
#[derive(Debug, Clone)]
pub struct ExecutionOutput {
    pub columns: Vec<ColumnMeta>,
    pub rows: Vec<Row>,
    pub rows_affected: u64,
    pub last_insert_id: Option<u64>,
    pub lsn: Lsn,
    pub new_database: Option<String>,
    pub executed_ddl: bool,
    pub results: Vec<ExecutionOutput>,
}

impl ExecutionOutput {
    fns! {
        pub fn empty_ok(lsn: Lsn) -> Self { Self::affected(0, None, lsn) }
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
        fn rows(columns: Vec<ColumnMeta>, rows: Vec<Row>, lsn: Lsn) -> Self {
            Self { columns, rows, ..Self::empty_ok(lsn) }
        }
    }
}

items! {
    struct QueryOut { out: Out, collations: Vec<Coll>, coercibilities: Vec<Coerc> }
}
impl QueryOut {
    fns! {
        fn new(c: Vec<ColumnMeta>, r: Vec<Row>, cl: Vec<Coll>, co: Vec<Coerc>, lsn: Lsn) -> Self {
            Self { out: Out::rows(c, r, lsn), collations: cl, coercibilities: co }
        }
    }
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
    pub query_depth: usize,
    pub qos: &'a QueryQos,
    pub auto_analyze: Option<&'a Arc<AutoAnalyzeTracker>>,
}

impl<'a> ExecCtx<'a> {
    fns! {
        pub(crate) fn catalog_as_of(&self) -> Option<Lsn> { self.is_as_of.then_some(self.snapshot_lsn) }
        pub(crate) fn catalog_lsn(&self, tx: Option<&Transaction>) -> Option<Lsn> {
            (self.is_as_of || tx.is_none()).then_some(self.snapshot_lsn)
        }
        pub(crate) fn check_timeout(&self) -> DbResult<()> { self.qos.check_deadline() }
        pub(crate) fn charge_mem(&self, bytes: u64) -> DbResult<()> { self.qos.try_alloc(bytes) }
        pub(crate) fn notify_table_write(&self, schema: &Arc<TableSchema>, rows_delta: u64) {
            if let Some(aa) = self.auto_analyze {
                aa.record_write_and_maybe_spawn(
                    self.engine.clone(),
                    self.catalog.clone(),
                    self.tid(),
                    self.database,
                    schema.clone(),
                    rows_delta,
                );
            }
        }
        fn tid(&self) -> TenantId { self.tenant.tenant_id }
        fn max_scan(&self) -> usize { self.tenant.quota.max_scan_rows as usize }
        fn with_db<'b>(&'b self, db: &'b str) -> Ctx<'b> { Ctx { database: db, ..*self } }
        fn deeper(&self) -> Ctx<'a> { Ctx { query_depth: self.query_depth + 1, ..*self } }
        fn priv_check(&self, db: &str, tbl: Option<&str>, p: P) -> Res<()> {
            self.tenant.check_privilege(db, tbl, p)
        }
        fn res_priv(&self, obj: &ObjectName, p: P) -> Res<(Cow<'a, str>, String)> {
            let (db, tn) = resolve_db_and_table(self.database, obj)?;
            self.priv_check(&db, Some(&tn), p)?;
            Ok((db, tn))
        }
        fn lsn(&self, tx: OptTx<'_>) -> Lsn { tx.map_or(self.snapshot_lsn, |t| t.read_ts) }
        fn can_see_db(&self, db: &str) -> Res<()> {
            let ok = self.tenant.can_see_database(db);
            ensure!(ok, DbError::Forbidden(format!("access denied to database '{db}'")));
            Ok(())
        }
        fn row_pfx(&self, id: TableId) -> Bytes { encode_table_row_prefix(self.tid(), id) }
        fn row_key(&self, id: TableId, epk: &[u8]) -> Bytes {
            encode_row_key_from_pk_bytes(self.tid(), id, epk)
        }
        pub(crate) fn charge_row(&self, r: &[D]) -> Res<()> { self.charge_mem(approx_row_bytes(r)) }
        fn tick(&self, i: usize) -> Res<()> { if i & 63 == 0 { self.check_timeout()?; } Ok(()) }
        fn check_scan(&self, n: usize, max_scan: usize) -> Res<()> {
            self.tick(n)?;
            check_scan_limit(n, max_scan)
        }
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
        async fn save_schema(&self, s: &Schema, tx: &mut Tx) -> Res<()> {
            self.catalog.save_table_schema(self.tid(), s, tx, self.lock_mgr).await
        }
        async fn put(&self, tx: &mut Tx, k: Bytes, v: Bytes) -> Res<()> {
            tx.put(self.engine, self.scoped, self.lock_mgr, k, v).await
        }
        async fn del(&self, tx: &mut Tx, k: Bytes) -> Res<()> {
            tx.delete(self.engine, self.scoped, self.lock_mgr, k).await
        }
        async fn lock_get(&self, tx: &mut Tx, k: Bytes, m: Lm) -> Res<Option<Bytes>> {
            tx.lock_and_get_latest(self.engine, self.scoped, self.lock_mgr, k, m).await
        }
        async fn lock_get_prov(&self, tx: &mut Tx, k: Bytes, m: Lm) -> Res<(Option<Bytes>, bool)> {
            tx.lock_and_get_latest_provisional(self.engine, self.scoped, self.lock_mgr, k, m).await
        }
        async fn scan_latest(&self, tx: &Tx, pfx: &[u8]) -> Res<Vec<(Bytes, Bytes)>> {
            tx.scan_at(self.scoped, pfx, &pend(pfx), self.engine.visible_lsn()).await
        }
        async fn scan_latest_page(&self, tx: &Tx, cur: &mut Bytes, end: &Bytes, ts: Lsn) -> Res<Option<Vec<Kv>>> {
            ret_if!(*cur >= *end => Ok(None));
            self.check_timeout()?;
            let p = tx.scan_at_budgeted(self.scoped, cur, end, ts, 512, 2 << 20).await?;
            *cur = match p.entries.last() {
                Some((k, _)) if p.has_more => Bytes::from([&k[..], &[0u8]].concat()),
                _ => end.clone(),
            };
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
            let max_s = self.max_scan();
            if let Some((pfx, ranges, None)) = ap_key_ranges(self, s, ap) {
                let (lo, hi) = &ranges[0];
                let kvs = self.scan_ord(Some(tx), (lo, hi), ts, (Some(max_s.saturating_add(1)), rev)).await?;
                check_scan_limit(kvs.len(), max_s)?;
                return Ok(kvs.into_iter().map(|(k, v)| (k.slice(pfx.len()..), v)).collect());
            }
            let mut pairs = Vec::new();
            for (i, epk) in self.scan_pks(Some(tx), s, ap, (ts, None), rev).await?.into_iter().enumerate() {
                self.tick(i)?;
                if let Some(raw) = tx.get_at(self.scoped, &self.row_key(s.table_id, &epk), ts).await? {
                    pairs.push((epk, raw));
                }
            }
            Ok(pairs)
        }
        async fn dec_cells(&self, tx: OptTx<'_>, s: &Schema, epk: &[u8], rv: &Bytes) -> Res<RowCells> {
            let cells = decode_row_cells_bytes(rv)?;
            let row = decode_row_from_cells(self, tx, s, epk, &cells, None, true).await?;
            Ok((cells, row))
        }
        async fn get_full(&self, tx: &Tx, s: &Schema, epk: &[u8]) -> Res<OptCells> {
            let k = self.row_key(s.table_id, epk);
            match tx.get_at(self.scoped, &k, self.engine.visible_lsn()).await? {
                Some(raw) => Ok(Some(self.dec_cells(Some(tx), s, epk, &raw).await?)),
                None => Ok(None),
            }
        }
        async fn get_snap(&self, tx: OptTx<'_>, k: &[u8]) -> Res<Option<Bytes>> {
            match tx {
                Some(t) => t.get_snapshot(self.engine, self.scoped, k).await,
                None => self.scoped.get(k, self.snapshot_lsn).await,
            }
        }
        async fn eval_mat(&self, tx: OptTx<'_>, e: &E, r: &[D], s: &Scope, c: &CteMap) -> Res<D> {
            ret_if!(!expr_has_subquery(e) => eval_expr(e, r, s));
            let mut rs = InSetScope::new();
            let m = QEnv(self, tx, c).mat_sq(e.clone(), Some((r, s)), &mut rs).await?;
            eval_expr(&m, r, s)
        }
        async fn eval_pred(&self, tx: OptTx<'_>, e: &E, r: &[D], s: &Scope, c: &CteMap) -> Res<bool> {
            Ok(self.eval_mat(tx, e, r, s, c).await?.as_bool() == Some(true))
        }
        async fn list_tables_ddl(&self, db: &str, tx: &Tx) -> Res<Vec<Schema>> {
            let Some(d) = self.catalog.get_database(self.tid(), db, Some(tx)).await? else {
                return Ok(Vec::new());
            };
            self.scan_latest(tx, &encode_table_db_prefix(self.tid(), d.db_id)).await?
                .into_iter().map(|(_, v)| dec_json(&v)).collect()
        }
        async fn del_prefix(&self, tx: &mut Tx, pfx: &[u8]) -> Res<()> {
            let (mut cur, end, vis) = (Bytes::copy_from_slice(pfx), pend(pfx), self.engine.visible_lsn());
            while let Some(pg) = self.scan_latest_page(tx, &mut cur, &end, vis).await? {
                for (k, _) in pg { self.del(tx, k).await?; }
            }
            Ok(())
        }
        async fn drop_idx_data(&self, tx: &mut Tx, tid: u32, iid: u32, kind: &Ik) -> Res<()> {
            let ipfx = match kind {
                Ik::Inverted(_) | Ik::MultiValued { .. } => {
                    encode_inverted_index_prefix(self.tid(), tid, iid)
                }
                _ => encode_index_prefix(self.tid(), tid, iid),
            };
            self.del_prefix(tx, &ipfx).await?;
            if matches!(kind, Ik::Inverted(_)) {
                self.del_prefix(tx, &encode_jpath_prefix(self.tid(), tid, iid)).await?;
                self.catalog.invalidate_index_path_dict(self.tid(), tid, iid);
            }
            Ok(())
        }
        async fn drop_tbl_storage(&self, tx: &mut Tx, phys: TableId, log: TableId) -> Res<()> {
            self.del_prefix(tx, &encode_table_all_data_prefix(self.tid(), phys)).await?;
            self.catalog.invalidate_table_caches(self.tid(), log);
            if let Some(aa) = self.auto_analyze { aa.remove_table(self.tid(), log); }
            Ok(())
        }
        async fn no_concurrent_writes(&self, tx: &Tx, tid: u32, name: &str) -> Res<()> {
            let vis = self.engine.visible_lsn();
            ret_if!(tx.isolation == IsolationLevel::ReadCommitted || vis <= tx.read_ts => Ok(()));
            let rp = self.row_pfx(tid);
            let end = pend(&rp);
            let chg = self.engine.scan_changes_since(&rp, &end, tx.read_ts, vis).await?;
            let msg = format!("table '{name}' modified concurrently; retry transaction");
            ensure!(chg.is_empty(), DbError::WriteConflict(msg));
            Ok(())
        }
        async fn check_refs(&self, db: &str, t: &str, c: Option<&str>, tx: &Tx, act: &str) -> Res<()> {
            for child in self.list_tables_ddl(db, tx).await? {
                if (c.is_some() || !eq_ci(&child.name, t)) && let Some(fk) = child.foreign_keys.iter()
                        .find(|f| fk_refs_table_col(f, t, c))
                {
                    let w = c.map_or_else(|| format!("table '{t}'"), |x| format!("column '{x}'"));
                    let (fnm, cn) = (&fk.name, &child.name);
                    return Err(DbError::ForeignKeyReferenced(format!(
                        "cannot {act} {w}: referenced by foreign key '{fnm}' on '{cn}'"
                    )));
                }
            }
            Ok(())
        }
        async fn find_idx_table(&self, db: &str, idx: &str, tx: &Tx) -> Res<Option<String>> {
            let ts = self.catalog.list_tables(self.tid(), db, Some(tx)).await?;
            Ok(ts.into_iter().find(|s| s.indexes.iter().any(|i| eq_ci(&i.name, idx))).map(|s| s.name))
        }
        async fn base_table(&self, tx: OptTx<'_>, f: &Tf, c: &CteMap) -> Res<Option<BaseTbl>> {
            let Tf::Table { name, alias, .. } = f else { return Ok(None); };
            ret_if!(is_info_schema_name(self, name).is_some());
            let (eff_db, tn) = resolve_db_and_table(self.database, name)?;
            ret_if!(name.0.len() == 1 && c.contains_key(&lc(&tn)));
            self.priv_check(&eff_db, Some(&tn), P::Select)?;
            let al = alias.as_ref().map(|a| ident_name(&a.name));
            let out = self.table_arc_at(&eff_db, &tn, tx).await?;
            if let Some(ref s) = out && s.partition.is_some() {
                return Err(unsup!("partitioned table '{}' must be queried through a distributed Router", s.name));
            }
            Ok(out.map(|s| (s, al)))
        }
        async fn desc_tbl(&self, tx: OptTx<'_>, o: &ObjectName, lk: Option<&str>) -> Res<Out> {
            let (db, tn) = self.res_priv(o, P::Select)?;
            let s = self.table_at(&db, &tn, tx).await?.ok_or(DbError::TableNotFound(tn))?;
            let rows = s.visible_columns().into_iter().filter(|(_, c)| match_show_like(&c.name, lk))
                .map(|(_, c)| {
                    let (key, extra) = col_key_and_extra(&s, c);
                    let nl = if c.nullable { "YES" } else { "NO" };
                    let def = c.default_expr_sql.clone().map_or(D::Null, dstr);
                    vec![dstr(&c.name), dstr(c.sql_type()), dstr(nl), dstr(key), def, dstr(extra)]
                }).collect();
            Ok(show_out("Field Type Null Key Default Extra", rows, self.lsn(tx)))
        }
    }
}

pub(crate) fn resolve_db_and_table<'a>(
    default_db: &'a str,
    obj: &ObjectName,
) -> DbResult<(Cow<'a, str>, String)> {
    let strip = |p: &sqlparser::ast::ObjectNamePart| {
        p.to_string().trim_matches('`').trim_matches('"').into()
    };
    match obj.0.len() {
        0 => Err(DbError::SyntaxError("empty object name".into())),
        1 => Ok((Cow::Borrowed(default_db), object_name_last(obj))),
        2 => Ok((Cow::Owned(strip(&obj.0[0])), strip(&obj.0[1]))),
        _ => Err(unsup!("unsupported multi-part object name '{obj}'")),
    }
}
fn db_table_alias<'a>(db: &'a str, f: &Tf) -> Res<(Cow<'a, str>, String, Option<String>)> {
    match f {
        Tf::Table { name, alias, .. } => {
            let (db, tn) = resolve_db_and_table(db, name)?;
            Ok((db, tn, alias.as_ref().map(|a| ident_name(&a.name))))
        }
        o => Err(unsup!("expected table reference, got {o}")),
    }
}
static VIEW_AST_CACHE: std::sync::LazyLock<moka::sync::Cache<String, Arc<Query>>> =
    std::sync::LazyLock::new(|| moka::sync::Cache::new(512));
fns! {
    fn parse_view_query_cached(view_name: &str, sql: &str) -> Res<Arc<Query>> {
        const MAX_CACHED_VIEW_SQL_BYTES: usize = 16_384;
        if sql.len() <= MAX_CACHED_VIEW_SQL_BYTES && let Some(q) = VIEW_AST_CACHE.get(sql) {
            return Ok(q);
        }
        let Some(Stmt::Query(vq)) = parse_mysql_sql(sql)?.statements.into_iter().next() else {
            return Err(DbError::Corruption(format!("view '{view_name}' has invalid SQL")));
        };
        let arc = Arc::new(*vq);
        if sql.len() <= MAX_CACHED_VIEW_SQL_BYTES {
            VIEW_AST_CACHE.insert(sql.to_owned(), arc.clone());
        }
        Ok(arc)
    }
    fn reject_generated_write(s: &Schema, ci: usize) -> Res<()> {
        // BUG-133: Reject writes to generated columns AND hidden implicit `_rowid` columns.
        let c = &s.columns[ci];
        let bad_id = s.has_implicit_rowid && eq_ci(&c.name, "_rowid");
        ensure!(!bad_id, sem_err!("cannot modify implicit '_rowid' column in table '{}'", s.name));
        ensure!(
            c.generated.is_none(),
            sem_err!(
                "the value specified for generated column '{}' in table '{}' is not allowed",
                c.name,
                s.name
            )
        );
        Ok(())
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
        ensure!(n <= max, DbError::QueryLimitExceeded(format!("scan exceeded max_scan_rows ({max})")));
        Ok(())
    }
    fn table_col_types(s: &Schema) -> Vec<Dt> { s.columns.iter().map(|c| c.data_type.clone()).collect() }
    fn def_col_collation(dt: &Dt, tbl_coll: Coll) -> Coll {
        match dt { Dt::Varchar(_) | Dt::Text | Dt::Enum(_) => tbl_coll, _ => Coll::Utf8mb4Bin }
    }
    fn col_mask(schema: &Schema, needed: ColSet<'_>) -> Option<Vec<bool>> {
        needed.map(|ids| { schema.columns.iter().map(|c| ids.contains(&c.col_id)).collect() })
    }
    fn order_by_exprs(ob: Option<&OrderBy>) -> Option<&[Obe]> {
        ob.and_then(|o| match &o.kind { OrderByKind::Expressions(e) => Some(e.as_slice()), _ => None })
    }
    fn order_dirs(oe: &[Obe]) -> Vec<(bool, Option<bool>)> {
        let asc = |o: &Obe| !matches!(o.options.sort, Some(OrderBySort::Desc));
        oe.iter().map(|o| (asc(o), o.options.nulls_first)).collect()
    }
    fn scope_from_cols(alias: Option<String>, cols: &[ColumnMeta], colls: &[Coll]) -> Scope {
        let pairs: Vec<_> = cols.iter().enumerate().map(|(i, c)| {
                (c.name.clone(), colls.get(i).copied().unwrap_or(Coll::Utf8mb4Bin))
            }).collect();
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
        let mut cells = decode_row_cells_bytes(raw)?;
        if cells.len() < min_len { cells.resize(min_len, StoredCell::Inline(D::Null)); }
        Ok(cells)
    }
    fn wrap_body_query(body: Box<Se>) -> Query {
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
    fn select_item_expr(item: &Si) -> Option<&E> {
        match item {
            Si::UnnamedExpr(e) | Si::ExprWithAlias { expr: e, .. }
            | Si::ExprWithAliases { expr: e, .. } => Some(e),
            _ => None,
        }
    }
    fn select_item_expr_mut(item: &mut Si) -> Option<&mut E> {
        match item {
            Si::UnnamedExpr(e) | Si::ExprWithAlias { expr: e, .. }
            | Si::ExprWithAliases { expr: e, .. } => Some(e),
            _ => None,
        }
    }
    fn item_alias(it: &Si) -> Option<(&E, String)> {
        match it {
            Si::ExprWithAlias { expr, alias } => Some((expr, ident_name(alias))),
            Si::ExprWithAliases { expr, aliases } => Some((expr, ident_name(aliases.first()?))),
            _ => None,
        }
    }
    fn select_item_name(item: &Si) -> Option<String> {
        item_alias(item).map(|(_, a)| a).or_else(|| {
            select_item_expr(item).map(|e| match e {
                E::Identifier(id) => id.value.clone(),
                E::CompoundIdentifier(ids) => ids.last().map_or_else(|| e.to_string(), |i| i.value.clone()),
                o => o.to_string(),
            })
        })
    }
    fn validate_row(schema: &Schema, row: &Row) -> Res<()> {
        for (i, c) in schema.columns.iter().enumerate() {
            ensure!(c.nullable || !row[i].is_null(), DbError::NotNullViolation(c.name.clone()));
        }
        check_table_constraints(schema, row)
    }
    fn show_out(spec: &str, rows: Vec<Row>, lsn: Lsn) -> Out {
        let cols = spec.split_whitespace().map(|s| s.split_once(':').unwrap_or((s, "VARCHAR")));
        simple_rows_out(cols.collect(), rows, lsn)
    }
    fn ddl_out(h1: &str, h2: &str, nm: String, ddl: String, lsn: Lsn) -> Out {
        simple_rows_out(vec![(h1, "VARCHAR"), (h2, "TEXT")], vec![vec![dstr(nm), dstr(ddl)]], lsn)
    }
    fn can_see_like(ctx: &Ctx<'_>, db: &str, n: &str, lk: Option<&str>) -> bool {
        ctx.tenant.can_see_table(db, n) && match_show_like(n, lk)
    }
    fn exec_savepoint(tx: OptMutTx<'_>, name: &Ident, op: u8) -> Res<Out> {
        let n = ident_name(name);
        let tx = tx.ok_or_else(|| DbError::SavepointNotFound(n.clone()))?;
        match op {
            0 => tx.set_named_savepoint(n),
            1 => tx.release_named_savepoint(&n)?,
            _ => tx.rollback_to_named_savepoint(&n)?,
        }
        Ok(Out::empty_ok(tx.read_ts))
    }
    fn show_like(opts: &sqlparser::ast::ShowStatementOptions) -> Option<String> {
        use sqlparser::ast::ShowStatementFilterPosition::{Infix, Suffix};
        let Some(Infix(f) | Suffix(f)) = &opts.filter_position else { return None; };
        extract_show_like_pattern(&Some(f.clone()))
    }
    fn show_target_db(ctx: &Ctx<'_>, opts: &sqlparser::ast::ShowStatementOptions) -> Res<String> {
        let db = opts.show_in.as_ref().and_then(|s| s.parent_name.as_ref()).map(object_name_last);
        let db = db.unwrap_or_else(|| ctx.database.into());
        ctx.can_see_db(&db)?;
        Ok(db)
    }
}
afns! {
    pub async fn execute_extended_command(
        ctx: &ExecCtx<'_>,
        tx: Option<&mut Transaction>,
        cmd: ExtendedCommand,
    ) -> DbResult<ExecutionOutput> {
        let lsn = ctx.lsn(tx.as_deref());
        match cmd {
            ExtendedCommand::RenameIndex {
                database,
                table,
                old_name,
                new_name,
            } => {
                let (tx, db) = (need_tx(tx)?, database.as_deref().unwrap_or(ctx.database));
                ctx.priv_check(db, Some(&table), P::Ddl)?;
                let mut s = ctx.need_tbl_upd(db, &table, tx).await?;
                ensure!(!s.indexes.iter().any(|i| eq_ci(&i.name, &new_name)), DbError::IndexExists(new_name));
                let ix = s.indexes.iter_mut().find(|i| eq_ci(&i.name, &old_name));
                ix.ok_or(DbError::IndexNotFound(old_name))?.name = new_name;
                ctx.save_schema(&s, tx).await?;
                Ok(Out::empty_ok(tx.read_ts))
            }
            ExtendedCommand::ShowIndexes { table, database } => {
                execute_show_indexes(ctx, tx.as_deref(), &table, database.as_deref(), lsn).await
            }
            ExtendedCommand::ShowTableStatus { database, like } => {
                let (d, l) = (database.as_deref(), like.as_deref());
                execute_show_table_status(ctx, tx.as_deref(), d, l, lsn).await
            }
            ExtendedCommand::ShowTriggers { database, like } => {
                execute_show_triggers(ctx, tx.as_deref(), database.as_deref(), like.as_deref(), lsn).await
            }
            ExtendedCommand::ShowEngines => {
                let rows = load_information_schema_table(ctx, tx.as_deref(), "engines", None).await?.0;
                Ok(show_out("Engine Support Comment Transactions XA Savepoints", rows, lsn))
            }
            ExtendedCommand::ShowCreateDatabase { database } => {
                ctx.can_see_db(&database)?;
                let (t, cl) = (tx.as_deref(), ctx.catalog_lsn(tx.as_deref()));
                let d = ctx.catalog.get_database_at(ctx.tid(), &database, t, cl).await?;
                let d = d.ok_or(DbError::DatabaseNotFound(database))?;
                let ddl = format!("CREATE DATABASE `{}` DEFAULT CHARACTER SET utf8mb4", d.name);
                Ok(ddl_out("Database", "Create Database", d.name, ddl, lsn))
            }
            ExtendedCommand::ShowPartitions { database, table } => {
                let db = database.as_deref().unwrap_or(ctx.database);
                ctx.priv_check(db, Some(&table), P::Select)?;
                let tbl = ctx.table_arc_at(db, &table, tx.as_deref())
                    .await?.ok_or(DbError::TableNotFound(table))?;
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
    async fn execute_analyze(ctx: &Ctx<'_>, mut tx: OptMutTx<'_>, an: Analyze) -> Res<Out> {
        let ro = ctx.engine.is_read_only() || ctx.tenant.is_read_only()
            || tx.as_deref().is_some_and(|t| t.read_only);
        ensure!(!ro, DbError::ReadOnly);
        let lsn = ctx.lsn(tx.as_deref());
        let explicit_tbl = an.table_name.is_some();
        let (eff_db, tables) = if let Some(obj) = an.table_name {
            let (edb, tn) = ctx.res_priv(&obj, P::Ddl)?;
            let t = ctx.catalog.get_table_at(ctx.tid(), &edb, &tn, tx.as_deref(), None).await?;
            (edb, vec![t.ok_or(DbError::TableNotFound(tn))?])
        } else {
            ctx.priv_check(ctx.database, None, P::Ddl)?;
            let ts = ctx.catalog.list_tables_at(ctx.tid(), ctx.database, tx.as_deref(), None).await?;
            (Cow::Borrowed(ctx.database), ts)
        };
        let (mut rows, vis) = (Vec::with_capacity(tables.len()), ctx.engine.visible_lsn());
        for s in tables {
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
pub fn execute_statement<'a>(
    ctx: &'a ExecCtx<'a>,
    tx: Option<&'a mut Transaction>,
    stmt: Statement,
    params: &'a [Datum],
) -> Pin<Box<dyn Future<Output = DbResult<ExecutionOutput>> + Send + 'a>> {
    Box::pin(exec_stmt(ctx, tx, stmt, params))
}
afns! {
    async fn exec_stmt(ctx: &Ctx<'_>, tx: OptMutTx<'_>, mut stmt: Stmt, params: &[D]) -> Res<Out> {
        bind_params(&mut stmt, params, &mut 0)?;
        let (ro_lsn, cat_lsn) = (ctx.lsn(tx.as_deref()), ctx.catalog_lsn(tx.as_deref()));
        match stmt {
            Stmt::Use(u) => {
                let db = match u {
                    Use::Object(n) | Use::Database(n) | Use::Schema(n) => object_name_last(&n),
                    _ => return Err(unsup!("USE syntax")),
                };
                if !eq_ci(&db, "information_schema") {
                    ctx.can_see_db(&db)?;
                    let d = ctx.catalog.get_database_at(ctx.tid(), &db, tx.as_deref(), cat_lsn).await?;
                    ensure!(d.is_some(), DbError::DatabaseNotFound(db));
                }
                let lsn = ctx.engine.visible_lsn();
                Ok(Out { new_database: Some(lc(&db)), ..Out::empty_ok(lsn) })
            }
            Stmt::ShowDatabases { show_options, .. } | Stmt::ShowSchemas { show_options, .. } => {
                let like = show_like(&show_options);
                let dbs = ctx.catalog.list_databases_at(ctx.tid(), tx.as_deref(), cat_lsn).await?;
                let ok = |n: &str| ctx.tenant.can_see_database(n) && match_show_like(n, like.as_deref());
                let rows = dbs.into_iter().filter(|d| ok(&d.name)).map(|d| vec![dstr(d.name)]).collect();
                Ok(show_out("Database", rows, ro_lsn))
            }
            Stmt::ShowTables {
                full, show_options, ..
            } => {
                let (like, db) = (show_like(&show_options), show_target_db(ctx, &show_options)?);
                let ts = ctx.catalog.list_tables_at(ctx.tid(), &db, tx.as_deref(), cat_lsn).await?;
                let vs = ctx.catalog.list_views_at(ctx.tid(), &db, tx.as_deref(), cat_lsn).await?;
                let mut cols = vec![col_meta(format!("Tables_in_{db}"), "VARCHAR")];
                cols.extend(full.then(|| col_meta("Table_type", "VARCHAR")));
                let all = ts.into_iter()
                    .filter(|t| check_not_internal_gidx(&t.name).is_ok())
                    .map(|t| (t.name, "BASE TABLE")).chain(vs.into_iter().map(|v| (v.name, "VIEW")));
                let rows = all.filter(|(n, _)| can_see_like(ctx, &db, n, like.as_deref()))
                    .map(|(n, ty)| { [Some(dstr(n)), full.then(|| dstr(ty))].into_iter().flatten().collect() })
                    .collect();
                Ok(Out::rows(cols, rows, ro_lsn))
            }
            Stmt::ShowViews { show_options, .. } => {
                let (like, db) = (show_like(&show_options), show_target_db(ctx, &show_options)?);
                let vs = ctx.catalog.list_views_at(ctx.tid(), &db, tx.as_deref(), cat_lsn).await?;
                let rows = vs.into_iter()
                    .filter(|v| can_see_like(ctx, &db, &v.name, like.as_deref())).map(|v| vec![dstr(v.name)])
                    .collect();
                Ok(show_out("View", rows, ro_lsn))
            }
            Stmt::ShowColumns { show_options, .. } => {
                let like = show_like(&show_options);
                let obj = show_options.show_in.and_then(|s| s.parent_name);
                let obj = obj.ok_or_else(|| DbError::SyntaxError("SHOW COLUMNS missing table".into()))?;
                ctx.desc_tbl(tx.as_deref(), &obj, like.as_deref()).await
            }
            Stmt::ExplainTable { table_name, .. } => { ctx.desc_tbl(tx.as_deref(), &table_name, None).await }
            Stmt::ShowVariables { filter, .. } => Ok(execute_show_variables(
                ctx,
                extract_show_like_pattern(&filter).as_deref(),
                ro_lsn,
            )),
            Stmt::ShowStatus { filter, .. } => Ok(execute_show_status(
                ctx,
                extract_show_like_pattern(&filter).as_deref(),
                ro_lsn,
            )),
            Stmt::ShowCollation { filter } => {
                let like = extract_show_like_pattern(&filter);
                let cs = [
                    ("utf8mb4_bin", ""),
                    ("utf8mb4_0900_bin", ""),
                    ("utf8mb4_general_ci", "Yes"),
                    ("utf8mb4_unicode_ci", ""),
                ];
                let rows = cs.into_iter().filter(|(n, _)| match_show_like(n, like.as_deref()))
                    .map(|(n, d)| vec![dstr(n), dstr("utf8mb4"), dstr(d)]).collect();
                Ok(show_out("Collation Charset Default", rows, ro_lsn))
            }
            Stmt::ShowCreate { obj_type, obj_name } => {
                let (eff_db, tn) = ctx.res_priv(&obj_name, P::Select)?;
                check_not_internal_gidx(&tn)?;
                let (h1, h2, nm, ddl) = if matches!(obj_type, ShowCreateObject::View) {
                    let v = ctx.view_at(&eff_db, &tn, tx.as_deref()).await?.ok_or(DbError::TableNotFound(tn))?;
                    let esc = |s: &str| s.replace('`', "``");
                    let cl: Vec<_> = v.columns.iter().map(|c| format!("`{}`", esc(c))).collect();
                    let cols = if !cl.is_empty() { format!(" ({})", cl.join(", ")) } else { Default::default() };
                    let sql = format!("CREATE VIEW `{}`{cols} AS {}", esc(&v.name), v.query_sql);
                    ("View", "Create View", v.name, sql)
                } else {
                    let s = ctx.table_at(&eff_db, &tn, tx.as_deref()).await?.ok_or(DbError::TableNotFound(tn))?;
                    let mut ddl = s.show_create_table();
                    if s.has_visible_auto_increment() {
                        let (t, a) = (tx.as_deref(), ctx.catalog_as_of());
                        let next = ctx.catalog.show_next_auto_increment(ctx.tid(), s.table_id, t, a).await?;
                        ddl.push_str(&format!(" AUTO_INCREMENT={next}"));
                    }
                    ("Table", "Create Table", s.name, ddl)
                };
                Ok(ddl_out(h1, h2, nm, ddl, ro_lsn))
            }
            Stmt::Analyze(an) => execute_analyze(ctx, tx, an).await,
            Stmt::Explain { format, statement, .. } => {
                let json = format.as_ref().is_some_and(|f| uc(&format!("{f:?}")).contains("JSON"));
                Box::pin(execute_explain(ctx, tx.as_deref(), json, *statement)).await
            }
            Stmt::Set(sqlparser::ast::Set::SetNames { charset_name, collation_name }) => {
                let ok = eq_ci(&charset_name.value, crate::info_schema::CONNECTION_CHARSET) && collation_name
                    .as_deref().is_none_or(|c| eq_ci(c, Coll::MysqlGeneralCi.sql_name()));
                ensure!(ok, unsup!("SET NAMES supports only utf8mb4 with utf8mb4_general_ci"));
                Ok(Out::empty_ok(ro_lsn))
            }
            Stmt::Set(sqlparser::ast::Set::SingleAssignment { variable, values, .. })
                if eq_ci(&object_name_last(&variable), "sql_mode") && values.len() == 1 =>
            {
                let v = eval_expr(&values[0], &[], &Scope::default())?;
                let s = v.as_str().ok_or_else(|| DbError::TypeError("sql_mode requires a string".into()))?;
                crate::session::set_mode(s)?;
                Ok(Out::empty_ok(ro_lsn))
            }
            Stmt::Savepoint { name } => exec_savepoint(tx, &name, 0),
            Stmt::ReleaseSavepoint { name } => exec_savepoint(tx, &name, 1),
            Stmt::Rollback { savepoint: Some(s), .. } => exec_savepoint(tx, &s, 2),
            Stmt::Query(q) => Ok(Box::pin(exec_query((ctx, tx, &CteMap::new()), *q)).await?.out),
            Stmt::Truncate(tr) => {
                let tx = need_tx(tx)?;
                let (db, name) = ctx.res_priv(truncate_target(&tr)?, P::Ddl)?;
                let s = ctx.need_tbl_upd(&db, &name, tx).await?;
                let busy = s.indexes.iter().any(|i| i.state == Is::WriteOnly);
                ensure!(!busy, DbError::ServerBusy(format!("index build on '{name}' in progress")));
                ctx.check_refs(&db, &name, None, tx, "truncate").await?;
                crate::table_data::clear(ctx, tx, s.table_id).await?;
                if let Some(aa) = ctx.auto_analyze { aa.remove_table(ctx.tid(), s.table_id); }
                ctx.catalog.reset_table_storage(ctx.tid(), s, tx, ctx.lock_mgr).await?;
                Ok(Out::empty_ok(tx.read_ts))
            }
            Stmt::CreateDatabase { db_name, if_not_exists, .. } => {
                let (tx, dbn) = (need_tx(tx)?, object_name_last(&db_name));
                ctx.priv_check(&dbn, None, P::Ddl)?;
                ctx.catalog.create_database(ctx.tid(), &dbn, if_not_exists, tx, ctx.lock_mgr).await?;
                Ok(Out::empty_ok(tx.read_ts))
            }
            Stmt::CreateTable(ct) => Box::pin(execute_create_table(ctx, need_tx(tx)?, ct)).await,
            Stmt::CreateView(cv) => {
                let tx = need_tx(tx)?;
                let (eff_db, name) = ctx.res_priv(&cv.name, P::Ddl)?;
                let vcols: Vec<String> = cv.columns.into_iter().map(|c| ident_name(&c.name)).collect();
                let mut seen_vc = StrSet::new();
                for c in &vcols {
                    ensure!(seen_vc.insert(lc(c)), sem_err!("duplicate column name '{c}' in view '{name}'"));
                }
                if !vcols.is_empty()
                    && let Se::Select(s) = cv.query.body.as_ref()
                    && !s.projection.iter().any(|p| matches!(p, Si::Wildcard(_) | Si::QualifiedWildcard(_, _)))
                {
                    let (al, cl) = (vcols.len(), s.projection.len());
                    ensure!(al == cl, sem_err!("view '{name}' column list count ({al}) != query column count ({cl})"));
                }
                let vs = ViewSchema {
                    db_id: 0,
                    name,
                    query_sql: format_mysql_node(&*cv.query),
                    columns: vcols,
                };
                let rep = cv.or_replace || cv.or_alter;
                ctx.catalog.create_view(ctx.tid(), &eff_db, vs, rep, cv.if_not_exists, tx, ctx.lock_mgr).await?;
                Ok(Out::empty_ok(tx.read_ts))
            }
            Stmt::CreateTrigger(ct) => {
                let tx = need_tx(tx)?;
                let (eff_db, table_name) = resolve_db_and_table(ctx.database, &ct.table_name)?;
                check_not_internal_gidx(&table_name)?;
                let (tr_db, name) = resolve_db_and_table(&eff_db, &ct.name)?;
                ensure!(eq_ci(&tr_db, &eff_db), unsup!("cross-database CREATE TRIGGER is not supported"));
                ctx.priv_check(&eff_db, Some(&table_name), P::Ddl)?;
                let timing = match ct.period {
                    Some(TriggerPeriod::Before) => TriggerTiming::Before,
                    Some(TriggerPeriod::After) => TriggerTiming::After,
                    o => return Err(unsup!("trigger timing: {o:?}")),
                };
                let event = match ct.events.first() {
                    Some(AstTriggerEvent::Insert) => TriggerEvent::Insert,
                    Some(AstTriggerEvent::Update(_)) => TriggerEvent::Update,
                    Some(AstTriggerEvent::Delete) => TriggerEvent::Delete,
                    o => return Err(unsup!("trigger event: {o:?}")),
                };
                let body = ct.statements
                    .ok_or_else(|| DbError::SyntaxError("CREATE TRIGGER missing body".into()))?;
                validate_trigger_statements(body.statements(), timing, event)?;
                let body_sql = body.statements().iter().map(format_mysql_node).collect::<Vec<_>>().join("; ");
                let tr = TriggerSchema { db_id: 0, name, table_name, timing, event, body_sql };
                let rep = ct.or_replace || ct.or_alter;
                ctx.catalog.create_trigger(ctx.tid(), &eff_db, tr, rep, tx, ctx.lock_mgr).await?;
                Ok(Out::empty_ok(tx.read_ts))
            }
            Stmt::DropTrigger(dt) => {
                let tx = need_tx(tx)?;
                let (eff_db, tr_name) = resolve_db_and_table(ctx.database, &dt.trigger_name)?;
                ctx.priv_check(&eff_db, None, P::Ddl)?;
                ctx.catalog.drop_trigger(ctx.tid(), &eff_db, &tr_name, dt.if_exists, tx, ctx.lock_mgr).await?;
                Ok(Out::empty_ok(tx.read_ts))
            }
            Stmt::CreateIndex(ci) => execute_create_index(ctx, need_tx(tx)?, ci).await,
            Stmt::AlterIndex { name, operation: AlterIndexOperation::RenameIndex { index_name } } => {
                let tx = need_tx(tx)?;
                let (eff_db, old_name) = resolve_db_and_table(ctx.database, &name)?;
                let table = ctx.find_idx_table(&eff_db, &old_name, tx).await?
                    .ok_or_else(|| DbError::IndexNotFound(old_name.clone()))?;
                let cmd = ExtendedCommand::RenameIndex {
                    database: Some(eff_db.into_owned()), table, old_name, new_name: object_name_last(&index_name),
                };
                execute_extended_command(ctx, Some(tx), cmd).await
            }
            Stmt::RenameTable(renames) => {
                let tx = need_tx(tx)?;
                for r in renames {
                    let (old_db, old_t) = resolve_db_and_table(ctx.database, &r.old_name)?;
                    let (new_db, new_t) = resolve_db_and_table(ctx.database, &r.new_name)?;
                    ensure!(eq_ci(&old_db, &new_db), unsup!("cross-database RENAME TABLE is not supported"));
                    check_not_internal_gidx(&old_t)?;
                    check_not_internal_gidx(&new_t)?;
                    ctx.priv_check(&old_db, Some(&old_t), P::Ddl)?;
                    ctx.priv_check(&old_db, Some(&new_t), P::Ddl)?;
                    ctx.catalog.rename_table(ctx.tid(), &old_db, &old_t, &new_t, tx, ctx.lock_mgr).await?;
                }
                Ok(Out::empty_ok(tx.read_ts))
            }
            Stmt::Drop { object_type, if_exists, names, table, .. } => {
                Box::pin(execute_drop(ctx, need_tx(tx)?, (object_type, if_exists, names, table))).await
            }
            Stmt::AlterTable(at) => {
                let tx = need_tx(tx)?;
                let (eff_db, tname) = resolve_db_and_table(ctx.database, &at.name)?;
                check_not_internal_gidx(&tname)?;
                Box::pin(execute_alter_table(&ctx.with_db(&eff_db), tx, &tname, at.operations)).await
            }
            Stmt::Insert(ins) => Box::pin(execute_insert(ctx, need_tx(tx)?, ins)).await,
            Stmt::Update(u) => Box::pin(execute_update(ctx, need_tx(tx)?, u)).await,
            Stmt::Delete(del) => Box::pin(execute_delete(ctx, need_tx(tx)?, del)).await,
            other => Err(unsup!("unsupported SQL statement: {other}")),
        }
    }
}
fns! {
    fn is_pk_col(s: &Schema, name: &str) -> bool { s.primary_key.iter().any(|p| eq_ci(p, name)) }
    fn fk_refs_table_col(f: &ForeignKeyDef, tbl: &str, col: Option<&str>) -> bool {
        eq_ci(&f.ref_table, tbl) && col.is_none_or(|c| f.ref_columns.iter().any(|rc| eq_ci(rc, c)))
    }
    fn expr_idx_refs_col(i: &Idx, col: &str) -> bool {
        matches!(&i.kind, Ik::Functional { expr_sql } | Ik::MultiValued { expr_sql, .. } if expr_sql_refs_col(expr_sql, col))
    }
    fn index_refs_col(i: &Idx, col: &str) -> bool {
        i.columns.iter().any(|c| eq_ci(c, col)) || expr_idx_refs_col(i, col)
    }
    fn mk_check(name: Option<Ident>, pfx: &str, n: usize, expr: &E) -> CheckConstraintDef {
        let name = name.map_or_else(|| format!("chk_{pfx}_{n}"), |id| ident_name(&id));
        CheckConstraintDef { name, expr_sql: format_mysql_node(expr) }
    }
    fn mk_index(index_id: u32, name: String, columns: Vec<String>, is_unique: bool, kind: Ik) -> Idx {
        Idx { index_id, name, columns, is_unique, is_global: false, kind, state: Is::Ready }
    }
}
items! {
    type PendingFk = (Option<String>, Vec<String>, sqlparser::ast::ForeignKeyConstraint);
    type ColExtra<'a> = (&'a mut Vec<CheckConstraintDef>, &'a mut Vec<PendingFk>);
    type ColOptIn<'a> = (&'a str, &'a Dt, Coll, bool, bool);
    #[derive(Default)]
    struct ParsedColOpts {
        nullable: bool,
        def_sql: Option<String>,
        on_upd: Option<u8>,
        auto_inc: bool,
        is_pk: bool,
        is_uk: bool,
        generated: Option<GeneratedColumnDef>,
        collation: Coll,
        explicit_coll: bool,
    }
}
fns! {
    fn parse_col_opts(
        (cname, dt, coll, is_pk, allow_ai): ColOptIn<'_>,
        opts: impl IntoIterator<Item = (Option<Ident>, Co)>,
        mut extra: Option<ColExtra<'_>>,
    ) -> Res<ParsedColOpts> {
        let mut o = ParsedColOpts { nullable: !is_pk, collation: coll, ..Default::default() };
        for (name, opt) in opts {
            match opt {
                Co::Null if !is_pk => o.nullable = true,
                Co::Null | Co::Comment(_) | Co::CharacterSet(_) => {}
                Co::NotNull => o.nullable = false,
                Co::Default(e) => o.def_sql = Some(format_mysql_node(&e)),
                Co::OnUpdate(e) => {
                    let ts = matches!(
                        dt,
                        Dt::Timestamp | Dt::DateTime | Dt::TimestampFsp(_) | Dt::DateTimeFsp(_)
                    );
                    let p = ts.then(|| match uc(&e.to_string()).as_str() {
                        "CURRENT_TIMESTAMP" | "CURRENT_TIMESTAMP()" => Some(0),
                        s => s.strip_prefix("CURRENT_TIMESTAMP(")?.strip_suffix(')')?.parse::<u8>()
                            .ok().filter(|&p| p <= 6),
                    });
                    o.on_upd = Some(p.flatten().ok_or_else(|| sem_err!("invalid ON UPDATE {e} for {dt}"))?);
                }
                Co::Collation(c) => { (o.collation, o.explicit_coll) = (Coll::from_name(&c.to_string()), true) }
                // BUG-38: Never match AUTO_INCREMENT via `.to_string().contains(...)`.
                Co::DialectSpecific(toks)
                    if allow_ai && toks.iter().any(|t| eq_ci(&t.to_string(), "AUTO_INCREMENT")) => {
                    o.auto_inc = true;
                }
                Co::Identity(_) if allow_ai => o.auto_inc = true,
                Co::PrimaryKey(_) if extra.is_some() => (o.is_pk, o.nullable) = (true, false),
                Co::Unique(_) if extra.is_some() => o.is_uk = true,
                Co::Check(chk) if extra.is_some() => {
                    let chks = &mut extra.as_mut().unwrap().0;
                    chks.push(mk_check(name, cname, chks.len() + 1, &chk.expr));
                }
                Co::ForeignKey(fk) if extra.is_some() => {
                    let n = name.map(|x| ident_name(&x));
                    extra.as_mut().unwrap().1.push((n, vec![cname.into()], fk));
                }
                Co::Generated {
                    generation_expr: Some(ge),
                    generation_expr_mode,
                    ..
                } if extra.is_some() => {
                    let stored = generation_expr_mode.is_some_and(|m| uc(&format!("{m:?}")).contains("STORED"));
                    o.generated = Some(GeneratedColumnDef { expr_sql: format_mysql_node(&ge), stored });
                }
                _ if extra.is_some() => {}
                other => return Err(unsup!("ALTER TABLE column option: {other}")),
            }
        }
        if o.auto_inc {
            ensure!(
                matches!(dt, Dt::TinyInt | Dt::SmallInt | Dt::Int | Dt::BigInt | Dt::UnsignedBigInt),
                sem_err!("incorrect column specifier for column '{cname}': AUTO_INCREMENT requires an integer type")
            );
            ensure!(
                o.generated.is_none(),
                sem_err!("generated column '{cname}' cannot be AUTO_INCREMENT")
            );
        }
        Ok(o)
    }
    fn make_col_def(col_id: u16, name: String, data_type: Dt, sdt: &AstDt, o: ParsedColOpts) -> Col {
        let declared_type = matches!(
            sdt,
            AstDt::Char(_) | AstDt::TinyText | AstDt::MediumText | AstDt::LongText
                | AstDt::TinyBlob | AstDt::MediumBlob | AstDt::LongBlob | AstDt::Binary(_) | AstDt::Varbinary(_)
        ).then(|| sdt.to_string());
        Col {
            col_id,
            name,
            data_type,
            declared_type,
            nullable: o.nullable,
            default_expr_sql: o.def_sql,
            on_update_precision: o.on_upd,
            auto_increment: o.auto_inc,
            generated: o.generated,
            collation: o.collation,
        }
    }
}
type FkSelf<'a> = (&'a str, &'a [String], &'a [Col]);
afns! {
    async fn resolve_fk(ctx: &Ctx<'_>, tx: &Tx, s: FkSelf<'_>, f: PendingFk) -> Res<ForeignKeyDef> {
        let ((self_table, self_pks, self_cols), (opt_name, cols, fk)) = (s, f);
        let has_self = |n: &str| self_cols.iter().any(|c| eq_ci(&c.name, n));
        for fc in &cols { ensure!(has_self(fc), DbError::ColumnNotFound(fc.clone())); }
        let (fk_db, ref_table) = resolve_db_and_table(ctx.database, &fk.foreign_table)?;
        ensure!(eq_ci(&fk_db, ctx.database), unsup!("cross-database FOREIGN KEY is not supported"));
        ctx.priv_check(ctx.database, Some(&ref_table), P::Select)?;
        let is_self = eq_ci(&ref_table, self_table);
        let parent = if is_self {
            None
        } else { ctx.catalog.get_table_arc(ctx.tid(), ctx.database, &ref_table, Some(tx)).await? };
        let ref_columns: Vec<String> = if !fk.referred_columns.is_empty() {
            fk.referred_columns.iter().map(ident_name).collect()
        } else if is_self && !self_pks.is_empty() { self_pks.to_vec() } else if let Some(ref p) = parent
            && !p.has_implicit_rowid
        { p.primary_key.clone() } else { cols.clone() };
        let (cl, rl) = (cols.len(), ref_columns.len());
        ensure!(rl == cl, sem_err!("FOREIGN KEY column count ({cl}) != referenced column count ({rl})"));
        for rc in &ref_columns {
            if let Some(ref p) = parent {
                ensure!(p.column_index(rc).is_some(), DbError::ColumnNotFound(format!("{}.{rc}", p.name)));
            } else if is_self { ensure!(has_self(rc), DbError::ColumnNotFound(rc.clone())); }
        }
        let act = |a| match a {
            Some(sqlparser::ast::ReferentialAction::Cascade) => ReferentialAction::Cascade,
            Some(sqlparser::ast::ReferentialAction::SetNull) => ReferentialAction::SetNull,
            Some(sqlparser::ast::ReferentialAction::NoAction) => ReferentialAction::NoAction,
            _ => ReferentialAction::Restrict,
        };
        let name = opt_name.unwrap_or_else(|| format!("fk_{self_table}_{}", cols.join("_")));
        let (on_delete, on_update) = (act(fk.on_delete), act(fk.on_update));
        Ok(ForeignKeyDef { name, columns: cols, ref_table, ref_columns, on_delete, on_update })
    }
}
fns! {
    fn check_idx_cols(cols: &[String], what: &str, columns: &[Col]) -> Res<()> {
        for (i, icn) in cols.iter().enumerate() {
            ensure!(columns.iter().any(|c| eq_ci(&c.name, icn)), DbError::ColumnNotFound(icn.clone()));
            ensure!(!cols[..i].iter().any(|p| eq_ci(p, icn)), sem_err!("duplicate column '{icn}' in {what}"));
        }
        Ok(())
    }
    fn index_from_constraint(c: Tc, columns: &[Col], next_id: u32) -> Res<Idx> {
        let (name, keys, unique, inverted) = match c {
            Tc::Unique(uk) => (uk.name.or(uk.index_name), uk.columns, true, None),
            Tc::Index(ic) => {
                let is_inv = |s: String| { let u = uc(&s); u.contains("INVERTED") || u.contains("GIN") };
                let inv = (ic.index_type.as_ref().is_some_and(|t| is_inv(t.to_string()))
                    || ic.index_options.iter().any(|o| is_inv(o.to_string())))
                .then(|| parse_inverted_index_options(&ic.index_options)).transpose()?;
                (ic.name, ic.columns, false, inv)
            }
            other => return Err(unsup!("ALTER TABLE ADD CONSTRAINT {other}")),
        };
        let (kind, cols) = if let [key] = keys.as_slice() && inverted.is_none()
        {
            match &key.column.expr {
                E::Identifier(id) => (Ik::BTree, vec![ident_name(id)]),
                E::Nested(i) => classify_functional_or_mv_index(i)?,
                other => classify_functional_or_mv_index(other)?,
            }
        } else {
            let cols = keys.iter().map(|k| match &k.column.expr {
                    E::Identifier(id) => ident_name(id),
                    e => e.to_string().trim_matches('`').into(),
                }).collect();
            (inverted.map_or(Ik::BTree, Ik::Inverted), cols)
        };
        let label = if unique { "UNIQUE constraint" } else { "INDEX" };
        check_idx_cols(&cols, label, columns)?;
        let bad_mv = unique && matches!(kind, Ik::MultiValued { .. });
        ensure!(!bad_mv, unsup!("UNIQUE is not supported on multi-valued indexes"));
        if matches!(kind, Ik::Inverted(_)) {
            let [col] = cols.as_slice() else {
                return Err(unsup!("inverted index must reference a single JSON column"));
            };
            let cd = columns.iter().find(|c| eq_ci(&c.name, col)).unwrap();
            let err = sem_err!("inverted index requires a JSON column, got {} for '{col}'", cd.data_type);
            ensure!(cd.data_type == Dt::Json, err);
        }
        let pfx = if unique { "uk" } else { "idx" };
        let nm = name.map_or_else(|| format!("{pfx}_{next_id}"), |n| ident_name(&n));
        Ok(mk_index(next_id, nm, cols, unique, kind))
    }
    fn parse_auto_increment(value: &Value) -> Res<u64> {
        if let Value::Number(s, _) = value && let Ok(n) = s.parse::<u64>()
        { return Ok(n.max(1)); }
        Err(sem_err!("invalid AUTO_INCREMENT value '{value}' (must be a non-negative integer)"))
    }
}
afns! {
    async fn execute_create_table(ctx: &Ctx<'_>, tx: &mut Tx, ct: CreateTable) -> Res<Out> {
        ensure!(
            ct.query.is_none() && ct.like.is_none() && ct.clone.is_none(),
            unsup!("CREATE TABLE ... AS SELECT / LIKE / CLONE is not supported")
        );
        const MAX_TABLE_COLUMNS: usize = 4_096;
        let empty_err = || DbError::SyntaxError("CREATE TABLE must define at least one column".into());
        ensure!(!ct.columns.is_empty(), empty_err());
        ensure!(
            ct.columns.len() <= MAX_TABLE_COLUMNS,
            sem_err!("too many columns in table (max {MAX_TABLE_COLUMNS})")
        );
        let (eff_db, table_name) = ctx.res_priv(&ct.name, P::Ddl)?;
        let lctx = ctx.with_db(&eff_db);
        let ctx = &lctx;
        let (mut tbl_col, mut ai_start) = (Coll::MysqlGeneralCi, None);
        if let sqlparser::ast::CreateTableOptions::Plain(opts) = &ct.table_options {
            for opt in opts {
                let sqlparser::ast::SqlOption::KeyValue { key, value } = opt else { continue; };
                match obj_uc(key).as_str() {
                    "COLLATE" | "DEFAULT COLLATE" => tbl_col = Coll::from_name(&value.to_string()),
                    "AUTO_INCREMENT" => {
                        let E::Value(v) = value else {
                            return Err(sem_err!("invalid AUTO_INCREMENT value '{value}'"));
                        };
                        ai_start = Some(parse_auto_increment(&v.value)?);
                    }
                    _ => {}
                }
            }
        }
        let (mut columns, mut pk_cols, mut indexes, mut foreign_keys, mut chks) =
            (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
        let (mut next_cid, mut next_iid, mut seen, mut pfks) = (
            1u16,
            1u32,
            HashSet::with_capacity(ct.columns.len()),
            Vec::new(),
        );
        for col in ct.columns {
            let (cname, dt) = (ident_name(&col.name), sql_type_to_data_type(&col.data_type)?);
            // BUG-131: Reserve `_rowid` in CREATE TABLE.
            ensure!(!eq_ci(&cname, "_rowid"), sem_err!("column name '_rowid' is reserved"));
            ensure!(seen.insert(lc(&cname)), sem_err!("duplicate column '{cname}'"));
            let opts = col.options.into_iter().map(|x| (x.name, x.option));
            let dc = def_col_collation(&dt, tbl_col);
            let o = parse_col_opts((&cname, &dt, dc, false, true), opts, Some((&mut chks, &mut pfks)))?;
            if o.is_pk {
                pk_cols.push(cname.clone());
            } else if o.is_uk {
                indexes.push(mk_index(next_iid, format!("uk_{cname}"), vec![cname.clone()], true, Ik::BTree));
                next_iid += 1;
            }
            columns.push(make_col_def(next_cid, cname, dt, &col.data_type, o));
            next_cid = next_cid.checked_add(1).ok_or_else(|| sem_err!("too many columns in table"))?;
        }
        generated_col_eval_order(&columns)?;
        for c in ct.constraints {
            match c {
                Tc::PrimaryKey(pk) => {
                    pk_cols = pk.columns.iter().map(|c| c.column.expr.to_string().trim_matches('`').into())
                        .collect();
                    check_idx_cols(&pk_cols, "PRIMARY KEY", &columns)?;
                    pk_cols.iter().for_each(|p| {
                        columns.iter_mut().find(|c| eq_ci(&c.name, p)).unwrap().nullable = false
                    });
                }
                idx @ (Tc::Unique(_) | Tc::Index(_)) => {
                    indexes.push(index_from_constraint(idx, &columns, next_iid)?);
                    next_iid += 1;
                }
                Tc::ForeignKey(fk) => {
                    let nm = fk.name.clone().map(|n| ident_name(&n));
                    pfks.push((nm, fk.columns.iter().map(ident_name).collect(), fk));
                }
                Tc::Check(chk) => chks.push(mk_check(chk.name, &table_name, chks.len() + 1, &chk.expr)),
                _ => {}
            }
        }
        for pfk in pfks {
            foreign_keys.push(resolve_fk(ctx, tx, (&table_name, &pk_cols, &columns), pfk).await?);
        }
        columns.iter().try_for_each(validate_enum_definition)?;
        let has_implicit_rowid = pk_cols.is_empty();
        if has_implicit_rowid {
            let o = ParsedColOpts { collation: Coll::Utf8mb4Bin, auto_inc: true, ..Default::default() };
            columns.push(make_col_def(next_cid, "_rowid".into(), Dt::BigInt, &AstDt::BigInt(None), o));
            next_cid = next_cid.checked_add(1).ok_or_else(|| sem_err!("too many columns in table"))?;
            pk_cols.push("_rowid".into());
        }
        ensure!(
            columns.iter().filter(|c| c.auto_increment).count() <= 1,
            sem_err!("incorrect table definition; there can be only one auto column and it must be defined as a key")
        );
        let db = ctx.catalog.get_database(ctx.tid(), ctx.database, Some(tx)).await?;
        let db_id = db.ok_or_else(|| DbError::DatabaseNotFound(ctx.database.into()))?.db_id;
        let lock_keys: BTreeSet<Bytes> = std::iter::once(&table_name)
            .chain(foreign_keys.iter().map(|fk| &fk.ref_table))
            .map(|n| encode_table_key(ctx.tid(), db_id, &lc(n))).collect();
        for lk in lock_keys { tx.acquire_lock(ctx.lock_mgr, lk, Lm::Exclusive).await?; }
        let mut self_ref = ctx.list_tables_ddl(ctx.database, tx).await?.iter()
            .any(|ex| { ex.foreign_keys.iter().any(|f| fk_refs_table_col(f, &table_name, None)) });
        for fk in &foreign_keys {
            if eq_ci(&fk.ref_table, &table_name) {
                self_ref = true;
            } else if let Some(mut p) = ctx.table_for_upd(ctx.database, &fk.ref_table, tx).await? {
                p.has_inbound_fks = true;
                ctx.save_schema(&p, tx).await?;
            }
        }
        let schema = Schema {
            default_collation: tbl_col,
            table_id: 0,
            db_id: 0,
            name: table_name,
            columns,
            primary_key: pk_cols,
            has_implicit_rowid,
            indexes,
            foreign_keys,
            check_constraints: chks,
            has_inbound_fks: self_ref,
            has_triggers: false,
            next_col_id: next_cid,
            next_index_id: next_iid,
            blob_inline_threshold_bytes: ctx.blob_inline_threshold,
            partition: None,
            schema_version: 0,
            partition_group: None,
        };
        ctx.catalog.create_table_with_auto_increment(
                ctx.tid(),
                ctx.database,
                schema,
                ct.if_not_exists,
                ai_start,
                tx,
                ctx.lock_mgr,
            ).await?;
        Ok(Out::empty_ok(tx.read_ts))
    }
    async fn execute_create_index(ctx: &Ctx<'_>, tx: &mut Tx, ci: CreateIndex) -> Res<Out> {
        let (eff_db, tname) = ctx.res_priv(&ci.table_name, P::Ddl)?;
        let lctx = ctx.with_db(&eff_db);
        let ctx = &lctx;
        let mut schema = ctx.need_tbl_upd(ctx.database, &tname, tx).await?;
        ctx.no_concurrent_writes(tx, schema.table_id, &schema.name).await?;
        let idx_name = ci.name
            .as_ref().map_or_else(|| format!("idx_{}", schema.next_index_id), object_name_last);
        if schema.indexes.iter().any(|i| eq_ci(&i.name, &idx_name)) {
            ret_if!(ci.if_not_exists => Ok(Out::empty_ok(tx.read_ts)));
            return Err(DbError::IndexExists(idx_name));
        }
        let idx = build_index_def(&schema, &ci, ctx.inverted_index_hint, Is::Ready)?;
        schema.next_index_id += 1;
        schema.indexes.push(idx.clone());
        let sp = tx.savepoint();
        let res = async { ctx.save_schema(&schema, tx).await?; backfill_index(ctx, tx, &schema, &idx).await }
        .await;
        finish_sp(tx, sp, res)?;
        Ok(Out::empty_ok(tx.read_ts))
    }
}
pub(crate) fn classify_functional_or_mv_index(expr: &Expr) -> DbResult<(IndexKind, Vec<String>)> {
    if let E::Cast {
        expr: inner,
        data_type,
        ..
    } = expr
        && uc(&data_type.to_string()).ends_with(" ARRAY")
    {
        let dt = uc(&data_type.to_string());
        let elem_type = match data_type {
            AstDt::Array(
                sqlparser::ast::ArrayElemTypeDef::AngleBracket(t)
                | sqlparser::ast::ArrayElemTypeDef::SquareBracket(t, _)
                | sqlparser::ast::ArrayElemTypeDef::Parenthesis(t),
            ) => sql_type_to_data_type(t)?,
            _ if dt.contains("SIGNED") || dt.contains("INT") => Dt::BigInt,
            _ if dt.contains("DOUBLE") || dt.contains("FLOAT") => Dt::Double,
            _ => Dt::Varchar(None),
        };
        return Ok((
            Ik::MultiValued {
                expr_sql: format_mysql_node(inner),
                elem_type,
            },
            Vec::new(),
        ));
    }
    Ok((
        Ik::Functional {
            expr_sql: format_mysql_node(expr),
        },
        Vec::new(),
    ))
}
pub(crate) fn truncate_target(tr: &sqlparser::ast::Truncate) -> DbResult<&ObjectName> {
    let ok = tr.table_names.len() == 1
        && tr.partitions.is_none()
        && !tr.if_exists
        && tr.identity.is_none()
        && tr.cascade.is_none()
        && tr.on_cluster.is_none()
        && !tr.table_names[0].only
        && !tr.table_names[0].has_asterisk;
    ensure!(ok, unsup!("TRUNCATE options: {tr}"));
    Ok(&tr.table_names[0].name)
}
type DropArgs = (ObjectType, bool, Vec<ObjectName>, Option<ObjectName>);
afns! {
    async fn execute_drop(ctx: &Ctx<'_>, tx: &mut Tx, d: DropArgs) -> Res<Out> {
        let (ot, ie, names, table) = d;
        let (tid, lm) = (ctx.tid(), ctx.lock_mgr);
        match ot {
            ObjectType::Database | ObjectType::Schema => {
                for n in names {
                    let dbn = object_name_last(&n);
                    ctx.priv_check(&dbn, None, P::Ddl)?;
                    if let Some(pt) = ctx.list_tables_ddl(&dbn, tx).await?.into_iter().find(|t| t.partition.is_some()) {
                        return Err(unsup!("database '{dbn}' contains partitioned table '{}' and cannot be dropped locally", pt.name));
                    }
                    let tids = ctx.catalog.drop_database_returning_table_ids(tid, &dbn, ie, tx, lm).await?;
                    for t in tids { ctx.drop_tbl_storage(tx, t, t).await?; }
                }
            }
            ObjectType::Table => {
                for n in names {
                    let (db, tn) = ctx.res_priv(&n, P::Ddl)?;
                    check_not_internal_gidx(&tn)?;
                    if ctx.table_for_upd(&db, &tn, tx).await?.is_some() {
                        ctx.check_refs(&db, &tn, None, tx, "drop").await?;
                    }
                    if let Some(s) = ctx.catalog.drop_table(tid, &db, &tn, ie, tx, lm).await? {
                        let phys = s.partition.as_ref().map_or(s.table_id, |p| p.physical_id(s.table_id));
                        ctx.drop_tbl_storage(tx, phys, s.table_id).await?;
                    }
                }
            }
            ObjectType::View => {
                for n in names {
                    let (db, vn) = ctx.res_priv(&n, P::Ddl)?;
                    ctx.catalog.drop_view(tid, &db, &vn, ie, tx, lm).await?;
                }
            }
            ObjectType::Index => {
                // BUG-130: Honor `ON [db.]table` when present.
                let tgt = table.as_ref().map(|t| ctx.res_priv(t, P::Ddl)).transpose()?;
                if let Some((_, ref tn)) = tgt { check_not_internal_gidx(tn)?; }
                for n in names {
                    let (db, t_opt, inm) = if let Some((ref tdb, ref tn)) = tgt {
                        let (idb, inm) = resolve_db_and_table(tdb, &n)?;
                        let m = format!("conflicting database qualifiers '{idb}' and '{tdb}' in DROP INDEX");
                        ensure!(eq_ci(&idb, tdb), DbError::SemanticError(m));
                        (tdb.clone(), Some(tn.clone()), inm)
                    } else {
                        let (edb, inm) = resolve_db_and_table(ctx.database, &n)?;
                        let tn = ctx.find_idx_table(&edb, &inm, tx).await?;
                        if let Some(ref t) = tn { ctx.priv_check(&edb, Some(t), P::Ddl)?; }
                        (edb, tn, inm)
                    };
                    let Some(tn) = t_opt else { ensure!(ie, DbError::IndexNotFound(inm)); continue; };
                    let Some(mut s) = ctx.table_for_upd(&db, &tn, tx).await? else {
                        ensure!(ie, DbError::TableNotFound(tn));
                        continue;
                    };
                    let Some(pos) = s.indexes.iter().position(|i| eq_ci(&i.name, &inm)) else {
                        ensure!(ie, DbError::IndexNotFound(inm));
                        continue;
                    };
                    let rem = s.indexes.remove(pos);
                    ctx.drop_idx_data(tx, s.table_id, rem.index_id, &rem.kind).await?;
                    ctx.save_schema(&s, tx).await?;
                }
            }
            other => return Err(unsup!("DROP {other:?}")),
        }
        Ok(Out::empty_ok(tx.read_ts))
    }
}
fns! {
    fn expr_sql_refs_col(sql_e: &str, col_name: &str) -> bool {
        parse_single_expr(sql_e).ok().is_some_and(|pe| {
            visit_expressions(&*pe, |e| match e {
                E::Identifier(id) if eq_ci(&id.value, col_name) => Cf::Break(()),
                E::CompoundIdentifier(ids)
                    if ids.last().is_some_and(|id| eq_ci(&id.value, col_name)) => { Cf::Break(()) }
                _ => Cf::Continue(()),
            }).is_break()
        })
    }
    fn check_col_expr_refs(s: &Schema, col: &str, skip: &str, action: &str, expr_idx: bool) -> Res<()> {
        let err = |w: &str, nm: &str| sem_err!("cannot {action} column '{col}': referenced by {w} '{nm}'");
        if let Some(ck) = s.check_constraints.iter().find(|c| expr_sql_refs_col(&c.expr_sql, col))
        { return Err(err("CHECK constraint", &ck.name)); }
        if let Some(gc) = s.columns.iter().find(|c| {
            !eq_ci(&c.name, skip) && c.generated.as_ref().is_some_and(|g| expr_sql_refs_col(&g.expr_sql, col))
        }) {
            return Err(err("generated column", &gc.name));
        }
        if expr_idx && let Some(idx) = s.indexes.iter().find(|i| expr_idx_refs_col(i, col)) {
            return Err(err("expression index", &idx.name));
        }
        Ok(())
    }
    fn check_col_rename_target(s: &Schema, old: &str, new: &str, verb: &str) -> Res<usize> {
        let imp = s.has_implicit_rowid && eq_ci(old, "_rowid");
        ensure!(!imp, sem_err!("cannot {verb} implicit '_rowid' column"));
        let pos = s.column_index(old).ok_or_else(|| DbError::ColumnNotFound(old.into()))?;
        let dup = !eq_ci(old, new) && (eq_ci(new, "_rowid") || s.column_index(new).is_some());
        ensure!(!dup, sem_err!("invalid or duplicate column '{new}'"));
        Ok(pos)
    }
}
afns! {
    async fn rename_col_refs(ctx: &Ctx<'_>, tx: &mut Tx, s: &mut Schema, o: &str, n: &str) -> Res<()> {
        check_col_expr_refs(s, o, n, "rename", true)?;
        let ren = |v: &mut [String]| -> bool {
            let mut hit = false;
            for c in v.iter_mut().filter(|c| eq_ci(c, o)) { (*c, hit) = (n.into(), true); }
            hit
        };
        ren(&mut s.primary_key);
        s.indexes.iter_mut().for_each(|idx| { ren(&mut idx.columns); });
        let tbl_name = s.name.clone();
        for fk in &mut s.foreign_keys {
            ren(&mut fk.columns);
            if eq_ci(&fk.ref_table, &tbl_name) { ren(&mut fk.ref_columns); }
        }
        let mut ckeys: Vec<Bytes> = ctx.scan_latest(tx, &encode_table_db_prefix(ctx.tid(), s.db_id))
            .await?.into_iter().filter_map(|(ck, cv)| {
                let cs: Schema = dec_json(&cv).ok()?;
                let refs = cs.foreign_keys.iter().any(|fk| fk_refs_table_col(fk, &tbl_name, Some(o)));
                (cs.table_id != s.table_id && refs).then_some(ck)
            }).collect();
        ckeys.sort();
        for ck in ckeys {
            if let Some(cv) = ctx.lock_get(tx, ck.clone(), Lm::Exclusive).await? {
                let (mut cs, mut changed) = (dec_json::<Schema>(&cv)?, false);
                for fk in cs.foreign_keys.iter_mut().filter(|f| eq_ci(&f.ref_table, &tbl_name))
                { changed |= ren(&mut fk.ref_columns); }
                if changed { ctx.put(tx, ck, enc_json(&cs)?).await?; }
            }
        }
        Ok(())
    }
}
type CellRef<'a> = (&'a [u8], u16, Option<&'a StoredCell>, &'a D);
afns! {
    async fn write_blob(ctx: &Ctx<'_>, tx: &mut Tx, s: &Schema, c: CellRef<'_>) -> Res<StoredCell> {
        let (epk, col_id, old_cell, datum) = c;
        if let Some(StoredCell::BlobRef(old_br)) = old_cell {
            ctx.del(tx, encode_blob_key(ctx.tid(), s.table_id, epk, old_br.col_id)).await?;
        }
        Ok(match datum {
            D::Jsonb(jb) if jb.len() > s.blob_inline_threshold_bytes => {
                let nr = BlobRef { col_id, byte_len: jb.len() as u32, fingerprint: jb.fingerprint() };
                let bk = encode_blob_key(ctx.tid(), s.table_id, epk, col_id);
                ctx.put(tx, bk, jb.as_bytes().clone()).await?;
                StoredCell::BlobRef(nr)
            }
            d => StoredCell::Inline(d.clone()),
        })
    }
}
items! {
    type ModColSpec<'a> = (&'a str, &'a str, &'a AstDt, Option<Vec<Co>>, Option<MySQLColumnPosition>);
}
afns! {
    async fn modify_col(ctx: &Ctx<'_>, tx: &mut Tx, s: &mut Schema, sp: ModColSpec<'_>) -> Res<()> {
        let (old_name, new_name, declared_dt, options, position) = sp;
        let (new_dt, pfx) = (sql_type_to_data_type(declared_dt)?, ctx.row_pfx(s.table_id));
        let pos = check_col_rename_target(s, old_name, new_name, "modify")?;
        ensure!(
            s.columns[pos].generated.is_none(),
            unsup!("cannot MODIFY/CHANGE generated column '{old_name}'")
        );
        let (renaming, is_pk) = (!eq_ci(old_name, new_name), is_pk_col(s, old_name));
        let (old_coll, old_null, old_ai, cid) = {
            let c = &s.columns[pos];
            (c.collation, c.nullable, c.auto_increment, c.col_id)
        };
        let mut o = match options {
            Some(raw) => parse_col_opts(
                (new_name, &new_dt, old_coll, is_pk, true),
                raw.into_iter().map(|x| (None, x)),
                None,
            )?,
            None => {
                let c = &s.columns[pos];
                ParsedColOpts {
                    nullable: old_null && !is_pk,
                    def_sql: c.default_expr_sql.clone(),
                    on_upd: c.on_update_precision,
                    auto_inc: old_ai,
                    collation: old_coll,
                    ..Default::default()
                }
            }
        };
        if !o.explicit_coll {
            let base = matches!(s.columns[pos].data_type, Dt::Varchar(_) | Dt::Text | Dt::Enum(_))
            .then_some(old_coll).unwrap_or(s.default_collation);
            o.collation = def_col_collation(&new_dt, base);
        }
        let (nullable, auto_inc, collation) = (o.nullable, o.auto_inc, o.collation);
        if auto_inc {
            ensure!(
                s.columns[pos].generated.is_none(),
                sem_err!("generated column '{old_name}' cannot be AUTO_INCREMENT")
            );
            ensure!(
                !s.columns.iter().enumerate().any(|(i, c)| i != pos && c.auto_increment),
                sem_err!("incorrect table definition; there can be only one auto column and it must be defined as a key")
            );
        }
        let tc_changed = s.columns[pos].data_type != new_dt || old_coll != collation;
        let pk_chg = is_pk && tc_changed;
        ensure!(!pk_chg, sem_err!("cannot change data type or collation of PRIMARY KEY column '{old_name}'"));
        // BUG-38b: Reject changing a JSON column to non-JSON while an inverted index references it.
        let inv_hit = new_dt != Dt::Json && s.indexes
                .iter().any(|i| matches!(i.kind, Ik::Inverted(_)) && index_refs_col(i, old_name));
        let im = format!(
            "cannot change column '{old_name}' from JSON to {new_dt} while referenced by an inverted index"
        );
        ensure!(!inv_hit, DbError::SemanticError(im));
        if tc_changed && let Some(gp) = s.primary_key.iter().find(|pkn| {
                s.column_index(pkn).and_then(|i| s.columns[i].generated.as_ref())
                    .is_some_and(|g| expr_sql_refs_col(&g.expr_sql, old_name))
            })
        { return Err(unsup!("cannot change column '{old_name}' referenced by generated PRIMARY KEY '{gp}'")); }
        if renaming { rename_col_refs(ctx, tx, s, old_name, new_name).await?; }
        s.columns[pos] = make_col_def(cid, new_name.into(), new_dt, declared_dt, o);
        validate_enum_definition(&s.columns[pos])?;
        let (mut max_ai, mut scanned_ai) = (0u64, false);
        if tc_changed || (old_null && !nullable) {
            ctx.check_storage_quota(0)?; scanned_ai = true;
            let (has_gen, has_fk) = (
                s.has_generated_columns(),
                !s.foreign_keys.is_empty() || s.has_inbound_fks,
            );
            let gen_s = s.columns.iter().enumerate()
                .filter_map(|(i, c)| c.generated.as_ref().is_some_and(|g| g.stored).then_some(i));
            let ridxs: Vec<usize> = std::iter::once(pos).chain(gen_s).collect();
            let mut fk_rows = Vec::new();
            let (mut cur, end, vis, mut wb) = (pfx.clone(), pend(&pfx), ctx.engine.visible_lsn(), 0u64);
            while let Some(pg) = ctx.scan_latest_page(tx, &mut cur, &end, vis).await? {
                for (rk, rv) in pg {
                    let epk = &rk[pfx.len()..];
                    let mut row = ctx.dec_row(Some(tx), s, epk, &rv).await?;
                    let old_row = (tc_changed && has_fk).then(|| row.clone());
                    let val = cast_column(&row[pos], &s.columns[pos])?;
                    ensure!(nullable || !val.is_null(), DbError::NotNullViolation(new_name.into()));
                    if auto_inc && !old_ai && let Some(v) = val.as_decimal().and_then(|d| d.to_u64())
                    { max_ai = max_ai.max(v); }
                    row[pos] = val;
                    if has_gen {
                        populate_generated_columns(s, &mut row)?;
                        ensure!(
                            encode_table_pk_suffix(s, &row).as_ref() == epk,
                            unsup!(
                                "cannot modify column '{old_name}' in a way that changes a generated PRIMARY KEY value"
                            )
                        );
                    }
                    check_table_constraints(s, &row)?;
                    let mut cells = decoded_cells(&rv, s.columns.len())?;
                    for &ci in &ridxs {
                        let cell = write_blob(ctx, tx, s, (epk, s.columns[ci].col_id, Some(&cells[ci]), &row[ci])).await?;
                        if let StoredCell::BlobRef(r) = &cell { wb = wb.saturating_add(r.byte_len as u64); } cells[ci] = cell;
                    }
                    let enc = try_encode_row_cells(&cells)?; ctx.add_quota(&mut wb, enc.len() as u64)?; ctx.put(tx, rk, enc).await?;
                    if let Some(o) = old_row {
                        ctx.charge_row(&row)?;
                        fk_rows.push((o, row));
                    }
                }
            }
            if tc_changed {
                let idxs: Vec<_> = s.indexes.iter().filter(|i| index_refs_col(i, new_name) || has_gen)
                    .cloned().collect();
                for idx in idxs {
                    ctx.drop_idx_data(tx, s.table_id, idx.index_id, &idx.kind).await?;
                    backfill_index(ctx, tx, s, &idx).await?;
                }
                if has_fk { ctx.save_schema(s, tx).await?; }
                if old_coll != collation && s.has_inbound_fks {
                    for child in ctx.list_tables_ddl(ctx.database, tx).await? {
                        cont_if!(!child.foreign_keys.iter().any(|fk| fk_refs_table_col(
                            fk,
                            &s.name,
                            Some(new_name)
                        )));
                        let Some(lc) = ctx.table_for_dml(ctx.database, &child.name, tx).await? else {
                            continue;
                        };
                        let cpfx = ctx.row_pfx(lc.table_id);
                        let (mut cur, cend, vis) = (cpfx.clone(), pend(&cpfx), ctx.engine.visible_lsn());
                        while let Some(pg) = ctx.scan_latest_page(tx, &mut cur, &cend, vis).await? {
                            for (crk, crv) in pg {
                                let crow = ctx.dec_row(Some(tx), &lc, &crk[cpfx.len()..], &crv).await?;
                                validate_child_foreign_keys(ctx, tx, &lc, &crow).await?;
                            }
                        }
                    }
                }
                if !fk_rows.is_empty() {
                    let trans: Vec<_> = fk_rows.iter().map(|(o, n)| (o, n)).collect();
                    enforce_parent_foreign_keys_batch(ctx, tx, s, &trans, 0).await?;
                    for (_, nrow) in &fk_rows { validate_child_foreign_keys(ctx, tx, s, nrow).await?; }
                }
            }
        }
        if auto_inc && !old_ai {
            let max_v = match scanned_ai { true => max_ai, false => max_auto_inc(ctx, tx, s, pos).await? };
            if max_v > 0 { alloc_auto_inc(ctx, tx, s.table_id, Some(max_v)).await?; }
        }
        reposition_col(ctx, tx, s, new_name, position).await
    }
    async fn max_auto_inc(ctx: &Ctx<'_>, tx: &Tx, s: &Schema, ci: usize) -> Res<u64> {
        let (pfx, ts, mut mask) = (
            ctx.row_pfx(s.table_id),
            ctx.engine.visible_lsn(),
            vec![false; s.columns.len()],
        );
        mask[ci] = true;
        let one_pk = !s.has_implicit_rowid && s.primary_key.len() == 1
            && eq_ci(&s.primary_key[0], &s.columns[ci].name);
        let (mut max_v, end) = (0u64, pend(&pfx));
        if one_pk {
            for (rk, rv) in ctx.scan_ord(Some(tx), (&pfx, &end), ts, (Some(1), true)).await? {
                let row = decode_row_with_mask(ctx, Some(tx), s, &rk[pfx.len()..], &rv, &mask, true).await?;
                max_v = max_v.max(row[ci].as_decimal().and_then(|d| d.to_u64()).unwrap_or(0));
            }
        } else {
            let mut cur = pfx.clone();
            while let Some(pg) = ctx.scan_latest_page(tx, &mut cur, &end, ts).await? {
                for (rk, rv) in pg {
                    let row = decode_row_with_mask(ctx, Some(tx), s, &rk[pfx.len()..], &rv, &mask, true).await?;
                    max_v = max_v.max(row[ci].as_decimal().and_then(|d| d.to_u64()).unwrap_or(0));
                }
            }
        }
        Ok(max_v)
    }
    async fn reposition_col(
        ctx: &Ctx<'_>,
        tx: &mut Tx,
        s: &mut Schema,
        name: &str,
        pos: Option<MySQLColumnPosition>,
    ) -> Res<()> {
        let Some(pos) = pos else { return Ok(()) };
        let from = s.column_index(name).ok_or_else(|| DbError::ColumnNotFound(name.into()))?;
        let to = match pos {
            MySQLColumnPosition::First => 0,
            MySQLColumnPosition::After(id) => {
                let a = s.column_index(&id.value).filter(|&i| i != from);
                let a = a.ok_or_else(|| DbError::ColumnNotFound(id.value.clone()))?;
                if a < from { a + 1 } else { a }
            }
        };
        ret_if!(to == from => Ok(()));
        ctx.check_storage_quota(0)?;
        let pfx = ctx.row_pfx(s.table_id);
        let (mut cur, end, vis) = (pfx.clone(), pend(&pfx), ctx.engine.visible_lsn());
        while let Some(pg) = ctx.scan_latest_page(tx, &mut cur, &end, vis).await? {
            for (key, raw) in pg {
                let mut cells = decoded_cells(&raw, s.columns.len())?;
                let moved = cells.remove(from);
                cells.insert(to, moved);
                ctx.put(tx, key, try_encode_row_cells(&cells)?).await?;
            }
        }
        let moved = s.columns.remove(from);
        s.columns.insert(to, moved);
        Ok(())
    }
    async fn execute_alter_table(ctx: &Ctx<'_>, tx: &mut Tx, tbl: &str, ops: Vec<Ato>) -> Res<Out> {
        ctx.priv_check(ctx.database, Some(tbl), P::Ddl)?;
        let mut schema = ctx.need_tbl_upd(ctx.database, tbl, tx).await?;
        ctx.no_concurrent_writes(tx, schema.table_id, &schema.name).await?;
        let (pfx, mut renamed_to, mut changed) = (ctx.row_pfx(schema.table_id), None, false);
        for op in ops {
            changed |= !matches!(op, Ato::AutoIncrement { .. });
            match op {
                Ato::AddColumn {
                    column_def,
                    column_position,
                    ..
                } => {
                    const MAX_TABLE_COLUMNS: usize = 4_096;
                    let cname = ident_name(&column_def.name);
                    let ok = !eq_ci(&cname, "_rowid") && schema.column_index(&cname).is_none();
                    ensure!(ok, sem_err!("invalid or duplicate column '{cname}'"));
                    ensure!(
                        schema.columns.len() < MAX_TABLE_COLUMNS,
                        sem_err!("too many columns in table '{}' (max {MAX_TABLE_COLUMNS})", schema.name)
                    );
                    let next_cid = schema.next_col_id.checked_add(1).ok_or_else(|| {
                        sem_err!("too many columns in table '{}' (column ID limit exceeded)", schema.name)
                    })?;
                    let dt = sql_type_to_data_type(&column_def.data_type)?;
                    let opts = column_def.options.into_iter().map(|x| (x.name, x.option));
                    let dc = def_col_collation(&dt, schema.default_collation);
                    let o = parse_col_opts((&cname, &dt, dc, false, false), opts, None)?;
                    let col = make_col_def(schema.next_col_id, cname.clone(), dt, &column_def.data_type, o);
                    validate_enum_definition(&col)?;
                    let (def_val, end, vis) = (default_column_value(&col)?, pend(&pfx), ctx.engine.visible_lsn());
                    if !col.nullable && def_val.is_null() {
                        let any = !tx.scan_at_limit(ctx.scoped, &pfx, &end, vis, 1).await?.is_empty();
                        ensure!(!any, DbError::NotNullViolation(cname));
                    } else if !def_val.is_null() {
                        ctx.check_storage_quota(0)?;
                        let (pre_len, mut cur, mut wb) = (schema.columns.len(), pfx.clone(), 0u64);
                        while let Some(pg) = ctx.scan_latest_page(tx, &mut cur, &end, vis).await? {
                            for (rk, rv) in pg {
                                let mut cells = decoded_cells(&rv, pre_len)?;
                                let cell = write_blob(ctx, tx, &schema, (&rk[pfx.len()..], col.col_id, None, &def_val)).await?;
                                if let StoredCell::BlobRef(r) = &cell { wb = wb.saturating_add(r.byte_len as u64); } cells.push(cell);
                                let enc = try_encode_row_cells(&cells)?; ctx.add_quota(&mut wb, enc.len() as u64)?; ctx.put(tx, rk, enc).await?;
                            }
                        }
                    }
                    schema.columns.push(col);
                    schema.next_col_id = next_cid;
                    reposition_col(ctx, tx, &mut schema, &cname, column_position).await?;
                }
                Ato::ModifyColumn {
                    col_name,
                    data_type,
                    options,
                    column_position,
                } => {
                    let cn = ident_name(&col_name);
                    modify_col(ctx, tx, &mut schema, (&cn, &cn, &data_type, Some(options), column_position))
                    .await?;
                }
                Ato::ChangeColumn {
                    old_name,
                    new_name,
                    data_type,
                    options,
                    column_position,
                } => {
                    let (on, nn) = (ident_name(&old_name), ident_name(&new_name));
                    modify_col(ctx, tx, &mut schema, (&on, &nn, &data_type, Some(options), column_position))
                    .await?;
                }
                Ato::RenameColumn {
                    old_column_name,
                    new_column_name,
                } => {
                    let (on, nn) = (ident_name(&old_column_name), ident_name(&new_column_name));
                    let pos = check_col_rename_target(&schema, &on, &nn, "rename")?;
                    rename_col_refs(ctx, tx, &mut schema, &on, &nn).await?;
                    schema.columns[pos].name = nn;
                }
                Ato::AlterColumn { column_name, op } => {
                    let cname = ident_name(&column_name);
                    ensure!(
                        !(schema.has_implicit_rowid && eq_ci(&cname, "_rowid")),
                        sem_err!("cannot alter implicit '_rowid' column")
                    );
                    let pos = schema.column_index(&cname)
                        .ok_or_else(|| DbError::ColumnNotFound(cname.clone()))?;
                    match op {
                        Aco::SetDefault { value } => {
                            ensure!(
                                schema.columns[pos].generated.is_none(),
                                sem_err!("cannot set DEFAULT on generated column '{cname}'")
                            );
                            schema.columns[pos].default_expr_sql = Some(format_mysql_node(&value));
                        }
                        Aco::DropDefault => {
                            ensure!(
                                schema.columns[pos].generated.is_none(),
                                sem_err!("cannot drop DEFAULT on generated column '{cname}'")
                            );
                            schema.columns[pos].default_expr_sql = None;
                        }
                        Aco::DropNotNull => {
                            ensure!(
                                !is_pk_col(&schema, &cname),
                                sem_err!("PRIMARY KEY column '{cname}' cannot be nullable")
                            );
                            schema.columns[pos].nullable = true;
                        }
                        Aco::SetNotNull => {
                            let (mut cur, end, vis) = (pfx.clone(), pend(&pfx), ctx.engine.visible_lsn());
                            while let Some(pg) = ctx.scan_latest_page(tx, &mut cur, &end, vis).await? {
                                for (rk, rv) in pg {
                                    let r = ctx.dec_row(Some(tx), &schema, &rk[pfx.len()..], &rv).await?;
                                    ensure!(!r[pos].is_null(), DbError::NotNullViolation(cname));
                                }
                            }
                            schema.columns[pos].nullable = false;
                        }
                        Aco::SetDataType { data_type, .. } => {
                            modify_col(ctx, tx, &mut schema, (&cname, &cname, &data_type, None, None)).await?;
                        }
                        other => return Err(unsup!("ALTER COLUMN {other}")),
                    }
                    validate_enum_definition(&schema.columns[pos])?;
                }
                Ato::RenameTable { table_name: target } => {
                    let (new_db, new_t) = match target {
                        RenameTableNameKind::As(n) | RenameTableNameKind::To(n) => resolve_db_and_table(ctx.database, &n)?,
                    };
                    ensure!(eq_ci(&new_db, ctx.database), unsup!("cross-database RENAME TABLE is not supported"));
                    check_not_internal_gidx(&new_t)?;
                    ctx.priv_check(ctx.database, Some(&new_t), P::Ddl)?;
                    renamed_to = Some(new_t);
                }
                Ato::DropColumn {
                    column_names,
                    if_exists,
                    ..
                } => {
                    for cn in column_names {
                        let cname = ident_name(&cn);
                        let Some(pos) = schema.column_index(&cname) else {
                            ensure!(if_exists, DbError::ColumnNotFound(cname));
                            continue;
                        };
                        ensure!(
                            !is_pk_col(&schema, &cname),
                            sem_err!("cannot drop PRIMARY KEY column '{cname}'")
                        );
                        ensure!(
                            schema.visible_columns().len() > 1,
                            sem_err!("cannot drop the only remaining column '{cname}' from table '{}'", schema.name)
                        );
                        let fk_hit = schema.foreign_keys
                            .iter().any(|f| f.columns.iter().any(|c| eq_ci(c, &cname)));
                        ensure!(
                            !fk_hit,
                            sem_err!("cannot drop foreign key column '{cname}': drop constraint first")
                        );
                        ctx.check_refs(ctx.database, &schema.name, Some(&cname), tx, "drop").await?;
                        check_col_expr_refs(&schema, &cname, &cname, "drop", false)?;
                        let (drop_idxs, keep): (Vec<_>, _) = schema.indexes
                            .drain(..).partition(|i| index_refs_col(i, &cname));
                        schema.indexes = keep;
                        for i in drop_idxs {
                            ctx.drop_idx_data(tx, schema.table_id, i.index_id, &i.kind).await?;
                        }
                        let rem_col = schema.columns.remove(pos);
                        let (mut cur, end, vis) = (pfx.clone(), pend(&pfx), ctx.engine.visible_lsn());
                        while let Some(pg) = ctx.scan_latest_page(tx, &mut cur, &end, vis).await? {
                            for (rk, rv) in pg {
                                let mut cells = decode_row_cells_bytes(&rv)?;
                                if pos < cells.len() {
                                    if let StoredCell::BlobRef(_) = cells.remove(pos) {
                                        let bk = encode_blob_key(
                                            ctx.tid(),
                                            schema.table_id,
                                            &rk[pfx.len()..],
                                            rem_col.col_id,
                                        );
                                        ctx.del(tx, bk).await?;
                                    }
                                    ctx.put(tx, rk, try_encode_row_cells(&cells)?).await?;
                                }
                            }
                        }
                    }
                }
                Ato::DropIndex { name } => {
                    let name = ident_name(&name);
                    let pos = schema.indexes.iter().position(|i| eq_ci(&i.name, &name));
                    let idx = schema.indexes.remove(pos.ok_or(DbError::IndexNotFound(name))?);
                    ctx.drop_idx_data(tx, schema.table_id, idx.index_id, &idx.kind).await?;
                }
                Ato::AddConstraint { constraint, .. } => match constraint {
                    index @ (Tc::Index(_) | Tc::Unique(_)) => {
                        let idx = index_from_constraint(index, &schema.columns, schema.next_index_id)?;
                        let dup = eq_ci(&idx.name, "PRIMARY")
                            || schema.indexes.iter().any(|i| eq_ci(&i.name, &idx.name));
                        ensure!(!dup, DbError::IndexExists(idx.name));
                        backfill_index(ctx, tx, &schema, &idx).await?;
                        schema.next_index_id += 1;
                        schema.indexes.push(idx);
                    }
                    Tc::Check(chk) => {
                        let n = schema.check_constraints.len() + 1;
                        schema.check_constraints.push(mk_check(chk.name, &schema.name, n, &chk.expr));
                        let (mut cur, end, vis) = (pfx.clone(), pend(&pfx), ctx.engine.visible_lsn());
                        while let Some(pg) = ctx.scan_latest_page(tx, &mut cur, &end, vis).await? {
                            for (rk, rv) in pg {
                                let r = ctx.dec_row(Some(tx), &schema, &rk[pfx.len()..], &rv).await?;
                                check_table_constraints(&schema, &r)?;
                            }
                        }
                    }
                    Tc::ForeignKey(fk) => {
                        let cols: Vec<_> = fk.columns.iter().map(ident_name).collect();
                        let opt = fk.name.clone().map(|n| ident_name(&n));
                        let sf = (&*schema.name, schema.primary_key.as_slice(), schema.columns.as_slice());
                        let new_fk = resolve_fk(ctx, tx, sf, (opt, cols, fk)).await?;
                        let parent_s = if eq_ci(&new_fk.ref_table, &schema.name) {
                            schema.has_inbound_fks = true;
                            None
                        } else {
                            let mut p = ctx.table_for_upd(ctx.database, &new_fk.ref_table, tx)
                                .await?.ok_or_else(|| {
                                    let m = format!(
                                        "{}: referenced table '{}' not found",
                                        new_fk.name, new_fk.ref_table
                                    );
                                    DbError::ForeignKeyViolation(m)
                                })?;
                            ctx.no_concurrent_writes(tx, p.table_id, &p.name).await?;
                            p.has_inbound_fks = true;
                            ctx.save_schema(&p, tx).await?;
                            Some(p)
                        };
                        let ps = parent_s.as_ref().unwrap_or(&schema);
                        validate_fk_for_existing_rows_batched(ctx, tx, &schema, ps, &new_fk).await?;
                        schema.foreign_keys.push(new_fk);
                    }
                    other => return Err(unsup!("ALTER TABLE ADD CONSTRAINT {other}")),
                },
                Ato::DropConstraint {
                    name, if_exists, ..
                } => {
                    let (cname, b_fk, b_ck) = (
                        ident_name(&name),
                        schema.foreign_keys.len(),
                        schema.check_constraints.len(),
                    );
                    schema.foreign_keys.retain(|f| !eq_ci(&f.name, &cname));
                    schema.check_constraints.retain(|c| !eq_ci(&c.name, &cname));
                    let miss = schema.foreign_keys.len() == b_fk && schema.check_constraints.len() == b_ck;
                    ensure!(!(miss && !if_exists), sem_err!("constraint '{cname}' not found"));
                }
                Ato::AutoIncrement { value, .. } => {
                    let next_v = parse_auto_increment(&value.value)?;
                    let ai_col = schema.visible_columns()
                        .into_iter().find_map(|(i, c)| c.auto_increment.then_some(i))
                        .or_else(|| schema.columns.iter().position(|c| c.auto_increment));
                    if let Some(ci) = ai_col {
                        let floor = next_v.max(max_auto_inc(ctx, tx, &schema, ci).await?.saturating_add(1))
                            .max(1);
                        let tid = schema.table_id;
                        if ctx.catalog.advance_reset_sequence(tx, ctx.lock_mgr, tid, Some(floor - 1)).await?
                            .is_none()
                        { ctx.catalog.raise_auto_increment(ctx.tid(), tid, floor).await?; }
                    }
                }
                other => return Err(unsup!("ALTER TABLE {other}")),
            }
        }
        if changed {
            ctx.save_schema(&schema, tx).await?;
            if let Some(new_t) = renamed_to {
                ctx.catalog.rename_table(
                        ctx.tid(),
                        ctx.database,
                        &schema.name,
                        &new_t,
                        tx,
                        ctx.lock_mgr,
                    ).await?;
            }
            let (db_id, tid) = (schema.db_id, schema.table_id);
            ctx.catalog.delete_table_stats_in_tx(ctx.tid(), db_id, tid, tx, ctx.lock_mgr).await?;
        }
        Ok(Out { executed_ddl: true, ..Out::empty_ok(tx.read_ts) })
    }
}
fns! {
    fn default_column_value(col: &Col) -> Res<D> {
        if let Some(sql) = &col.default_expr_sql {
            return cast_column(&eval_expr(&*parse_single_expr(sql)?, &[], &Scope::default())?, col);
        }
        if !col.nullable && let Dt::Enum(members) = &col.data_type
        { return Ok(D::Enum(1, members[0].clone())); }
        Ok(D::Null)
    }
    fn validate_enum_definition(col: &Col) -> Res<()> {
        let Dt::Enum(members) = &col.data_type else { return Ok(()); };
        let mut seen = HashSet::new();
        for label in members {
            let key = normalize_datum_for_collation(&D::String(label.clone()), col.collation);
            ensure!(seen.insert(key), sem_err!("duplicate ENUM member '{label}'"));
        }
        let v = default_column_value(col)?;
        let bad = matches!(v, D::Enum(0, _)) || (!col.nullable && v.is_null());
        ensure!(!bad, sem_err!("invalid default for '{}'", col.name));
        Ok(())
    }
}
type TrigKind = (TriggerTiming, TriggerEvent);
#[derive(Clone, Copy)]
struct RowMut<'a>(&'a Ctx<'a>, &'a Schema);
impl RowMut<'_> {
    async fn trig(self, t: &mut Tx, k: TrigKind, o: Option<&Row>, n: Option<&mut Row>) -> Res<()> {
        fire_triggers(self.0, t, self.1, k.0, k.1, o, n).await
    }
    fn refresh_ts(self, old: &[D], new: &mut [D], assigned: impl Fn(usize) -> bool) {
        if old == new {
            return;
        }
        for (i, col) in self.1.columns.iter().enumerate() {
            if let Some(p) = col.on_update_precision
                && !assigned(i)
            {
                let unit = 10_i64.pow(6 - u32::from(p));
                new[i] = D::Timestamp(self.0.qos.statement_micros / unit * unit);
            }
        }
    }
    afns! {
        async fn reload(self, tx: &mut Tx, epk: &[u8]) -> Res<OptCells> {
            let rk = self.0.row_key(self.1.table_id, epk);
            let Some(lat) = self.0.lock_get(tx, rk, Lm::Exclusive).await? else { return Ok(None); };
            Ok(Some(self.0.dec_cells(Some(tx), self.1, epk, &lat).await?))
        }
        async fn before(self, t: &mut Tx, k: &[u8], o: RowCells, n: Option<&mut Row>) -> Res<OptCells> {
            let ev = n.as_ref().map_or(TriggerEvent::Delete, |_| TriggerEvent::Update);
            self.trig(t, (TriggerTiming::Before, ev), Some(&o.1), n).await?;
            match self.1.has_triggers { true => self.reload(t, k).await, false => Ok(Some(o)) }
        }
        async fn prep_upd(self, tx: &mut Tx, k: &[u8], old: RowCells, nr: &mut Row) -> Res<OptCells> {
            let Some(res) = self.before(tx, k, old, Some(nr)).await? else { return Ok(None); };
            populate_generated_columns(self.1, nr)?;
            validate_row(self.1, nr)?;
            Ok(Some(res))
        }
        async fn post_upd(self, tx: &mut Tx, old_r: &Row, new_r: &mut Row) -> Res<()> {
            if self.1.has_inbound_fks && self.1.foreign_keys
                    .iter().any(|f| fk_refs_table_col(f, &self.1.name, None)) && let Some((_, r)) = self.0
                    .get_full(tx, self.1, &encode_table_pk_suffix(self.1, new_r)).await? { *new_r = r; }
            validate_child_foreign_keys(self.0, tx, self.1, new_r).await?;
            self.trig(tx, (TriggerTiming::After, TriggerEvent::Update), Some(old_r), Some(new_r)).await
        }
        async fn commit_upd(self, tx: &mut Tx, epk: &[u8], old: RowCells, nr: &mut Row) -> Res<Option<u64>> {
            let Some((uc, ur)) = self.prep_upd(tx, epk, old, nr).await? else { return Ok(None); };
            let d = apply_row_update(self.0, tx, self.1, epk, &ur, &uc, nr).await?.max(0) as u64;
            enforce_parent_foreign_keys(self.0, tx, self.1, &ur, Some(nr), 0).await?;
            self.post_upd(tx, &ur, nr).await?;
            Ok(Some(d))
        }
        async fn delete(self, tx: &mut Tx, epk: &[u8], old: RowCells) -> Res<bool> {
            let Some((ec, er)) = self.before(tx, epk, old, None).await? else { return Ok(false); };
            delete_row_and_indexes(self.0, tx, self.1, &er, &ec).await?;
            enforce_parent_foreign_keys(self.0, tx, self.1, &er, None, 0).await?;
            self.trig(tx, (TriggerTiming::After, TriggerEvent::Delete), Some(&er), None).await?;
            Ok(true)
        }
        async fn conflict(self, tx: &mut Tx, row: &Row, check_uk: bool) -> Res<Option<Kv>> {
            let tid = self.1.table_id;
            if !self.1.pk_col_indices().into_iter().any(|i| row[i].is_null())
            {
                let epk = encode_table_pk_suffix(self.1, row);
                if let Some(raw) = self.0.lock_get(tx, self.0.row_key(tid, &epk), Lm::Exclusive).await?
                { return Ok(Some((epk, raw))); }
            }
            if check_uk && let Some(upk) = find_unique_conflict_pk(self.0, tx, self.1, row).await?
                && let Some(raw) = self.0.lock_get(tx, self.0.row_key(tid, &upk), Lm::Exclusive).await?
            { return Ok(Some((upk, raw))); }
            Ok(None)
        }
    }
}
type DmlOut = (Vec<Row>, u64, Option<u64>);
type DmlRet<'a> = (Option<&'a str>, Option<Vec<Si>>, DmlOut);
afns! {
    async fn finish_dml(ctx: &Ctx<'_>, tx: &Tx, s: &ArcSchema, r: DmlRet<'_>) -> Res<Out> {
        let (al, ret, (rows, aff, lid)) = r;
        ctx.notify_table_write(s, aff);
        let Some(ret_items) = ret else { return Ok(Out::affected(aff, lid, tx.read_ts)); };
        let (scope, types, empty) = (table_scope(s, al), table_col_types(s), CteMap::new());
        let oa = HashSet::from([lc(al.unwrap_or(&s.name))]);
        let (columns, rows, _, _) = QEnv(ctx, Some(tx), &empty)
            .project(&ret_items, (Cow::Owned(rows), &scope, &types), &oa).await?;
        Ok(Out { columns, rows, ..Out::affected(aff, lid, tx.read_ts) })
    }
    async fn execute_insert(ctx: &Ctx<'_>, tx: &mut Tx, ins: Insert) -> Res<Out> {
        let orig_ctx = ctx;
        let TableObject::TableName(ref tn_obj) = ins.table else {
            return Err(unsup!("INSERT target {}", ins.table));
        };
        let (eff_db, tname) = resolve_db_and_table(ctx.database, tn_obj)?;
        let (lctx, replace_into, ignore_errs, returning) = (
            ctx.with_db(&eff_db),
            ins.replace_into,
            ins.ignore,
            ins.returning,
        );
        let ctx = &lctx;
        let on_dup = match ins.on { Some(OnInsert::DuplicateKeyUpdate(a)) => Some(a), _ => None };
        for (on, p) in [
            (true, P::Insert),
            (replace_into || on_dup.is_some(), P::Update),
            (replace_into, P::Delete),
            (returning.is_some(), P::Select),
        ] {
            if on { ctx.priv_check(ctx.database, Some(&tname), p)?; }
        }
        let schema = ctx.need_tbl_dml(ctx.database, &tname, tx).await?;
        ctx.check_storage_quota(0)?;
        let targets: Vec<usize> = if ins.columns.is_empty() {
            schema.visible_columns().into_iter().filter(|(_, c)| c.generated.is_none())
                .map(|(i, _)| i).collect()
        } else {
            let mut seen_cols = HashSet::with_capacity(ins.columns.len());
            ins.columns.iter().map(|c| {
                    let cn = object_name_last(c);
                    let ci = schema.column_index(&cn).ok_or_else(|| DbError::ColumnNotFound(cn.clone()))?;
                    ensure!(seen_cols.insert(ci), sem_err!("column '{cn}' specified twice"));
                    reject_generated_write(&schema, ci)?;
                    Ok(ci)
                }).collect::<Res<_>>()?
        };
        let src = ins.source.ok_or_else(|| DbError::SyntaxError("INSERT missing source".into()))?;
        let raw_rows: Vec<Vec<D>> = match *src.body {
            Se::Values(v) => {
                let (ctes, mut isets, mut cache) = (
                    CteMap::new(),
                    InSetScope::new(),
                    HashMap::<String, E>::new(),
                );
                let (multi, mut out) = (v.rows.len() > 1, Vec::with_capacity(v.rows.len()));
                for (i, rp) in v.rows.into_iter().enumerate() {
                    ctx.tick(i)?;
                    let mut r = Vec::with_capacity(rp.content.len());
                    for mut e in rp.content {
                        if expr_has_subquery(&e) {
                            let k = (multi && is_deterministic_expr(&e)).then(|| e.to_string());
                            if let Some(c) = k.as_deref().and_then(|k| cache.get(k)) {
                                e = c.clone();
                            } else {
                                e = QEnv(orig_ctx, Some(tx), &ctes).mat_sq(e, None, &mut isets).await?;
                                if let Some(k) = k { cache.insert(k, e.clone()); }
                            }
                        }
                        r.push(eval_expr(&e, &[], &Scope::default())?);
                    }
                    ctx.charge_row(&r)?;
                    out.push(r);
                }
                out
            }
            _ => { exec_query((orig_ctx, Some(tx), &CteMap::new()), *src).await?.out.rows }
        };
        let (rm, want_ret, sp) = (RowMut(ctx, &schema), returning.is_some(), tx.savepoint());
        let res: Res<(u64, Option<u64>, Vec<Row>)> = async {
            let (mut aff, mut first_gen, mut last_exp, mut ret_rows, mut wb) = (0u64, None, None, Vec::new(), 0u64);
            for in_row in raw_rows {
                ctx.check_timeout()?; if wb > 0 { ctx.check_storage_quota(wb)?; }
                let (tl, rl) = (targets.len(), in_row.len());
                ensure!(rl == tl, sem_err!("column count ({tl}) != value count ({rl})"));
                let row_sp = ignore_errs.then(|| tx.savepoint());
                let row_res: Res<_> = async {
                    let n = schema.columns.len();
                    let (mut row, mut prov, mut ids) = (vec![D::Null; n], vec![false; n], (None, None));
                    for (&ci, val) in targets.iter().zip(in_row) {
                        (row[ci], prov[ci]) = (cast_column(&val, &schema.columns[ci])?, true);
                    }
                    for (i, col) in schema.columns.iter().enumerate() {
                        if col.generated.is_none() && !col.auto_increment && !prov[i] {
                            row[i] = default_column_value(col)?;
                        }
                    }
                    rm.trig(tx, (TriggerTiming::Before, TriggerEvent::Insert), None, Some(&mut row)).await?;
                    let null_ai = schema.columns.iter().enumerate().any(|(i, c)| {
                            c.generated.is_none() && c.auto_increment && row[i].is_null()
                        });
                    let pre_dup = if !replace_into && on_dup.is_some() && null_ai {
                        let mut probe = row.clone();
                        populate_generated_columns_best_effort(&schema, &mut probe);
                        rm.conflict(tx, &probe, true).await?
                    } else { None };
                    if pre_dup.is_none() {
                        for (i, col) in schema.columns.iter().enumerate() {
                            cont_if!(col.generated.is_some() || !col.auto_increment);
                            if row[i].is_null() {
                                let next = alloc_auto_inc(ctx, tx, schema.table_id, None).await?;
                                row[i] = D::UInt64(next).cast_to(&col.data_type)?;
                                ids.0.get_or_insert(next);
                            } else if let Some(exp) = row[i].as_decimal().and_then(|d| d.to_u64()) && exp > 0
                            { alloc_auto_inc(ctx, tx, schema.table_id, Some(exp)).await?; ids.1 = Some(exp); }
                        }
                        populate_generated_columns(&schema, &mut row)?;
                    } else { populate_generated_columns_best_effort(&schema, &mut row); }
                    let mut row_aff = 0u64;
                    if replace_into {
                        validate_row(&schema, &row)?;
                        let mut cpks: Vec<Bytes> = rm.conflict(tx, &row, false).await?.into_iter()
                            .map(|(p, _)| p).collect();
                        for upk in find_all_unique_conflict_pks(ctx, tx, &schema, &row).await? {
                            if !cpks.contains(&upk) { cpks.push(upk); }
                        }
                        for cpk in cpks {
                            if let Some(old) = rm.reload(tx, &cpk).await? && rm.delete(tx, &cpk, old).await?
                            { row_aff += 1; }
                        }
                    } else if let Some((cpk, old_raw)) = match pre_dup {
                        Some(p) => Some(p),
                        None => rm.conflict(tx, &row, on_dup.is_some()).await?,
                    } {
                        let assigns = on_dup.as_ref().ok_or_else(|| DbError::DuplicateKey("PRIMARY".into()))?;
                        let (oc, or) = ctx.dec_cells(Some(tx), &schema, &cpk, &old_raw).await?;
                        let (mut upd, scope, ctes, mut exp) = (
                            or.clone(),
                            table_scope(&schema, None),
                            CteMap::new(),
                            vec![false; n],
                        );
                        for a in assigns {
                            let cn = assignment_col(&a.target, None)?;
                            let ci = schema.column_index(&cn).ok_or(DbError::ColumnNotFound(cn))?;
                            reject_generated_write(&schema, ci)?;
                            exp[ci] = true;
                            let mut ve = a.value.clone();
                            let res = visit_expressions_mut(&mut ve, |e| {
                                if let E::Function(f) = e && eq_ci(&object_name_last(&f.name), "VALUES")
                                    && let [a0] = fn_arg_exprs(&f.args).as_slice() && let Some(c) = match a0 {
                                        E::Identifier(id) => Some(id.value.as_str()),
                                        E::CompoundIdentifier(ids) => { ids.last().map(|id| id.value.as_str()) }
                                        _ => None,
                                    }
                                {
                                    let Some(vci) = schema.column_index(c) else {
                                        return Cf::Break(DbError::ColumnNotFound(c.into()));
                                    };
                                    *e = wrap_column_collation(
                                        datum_to_ast_expr(&row[vci]),
                                        schema.columns[vci].collation,
                                    );
                                }
                                Cf::Continue(())
                            });
                            if let Cf::Break(err) = res { return Err(err); }
                            let val = orig_ctx.eval_mat(Some(tx), &ve, &or, &scope, &ctes).await?;
                            upd[ci] = cast_column(&val, &schema.columns[ci])?;
                        }
                        rm.refresh_ts(&or, &mut upd, |i| exp[i]);
                        let d = rm.commit_upd(tx, &cpk, (oc, or), &mut upd).await?;
                        return Ok((u64::from(d.is_some()) * 2, d.unwrap_or(0), (None, None), (d.is_some() && want_ret).then_some(upd)));
                    } else { validate_row(&schema, &row)?; }
                    let d = write_row_and_indexes(ctx, tx, &schema, &row, None).await?.max(0) as u64;
                    validate_child_foreign_keys(ctx, tx, &schema, &row).await?;
                    rm.trig(tx, (TriggerTiming::After, TriggerEvent::Insert), None, Some(&mut row)).await?;
                    Ok((row_aff + 1, d, ids, want_ret.then_some(row)))
                }.await;
                match row_res {
                    Ok((a, d, (fg, le), rr)) => {
                        (wb, aff, first_gen, last_exp) = (wb.saturating_add(d), aff + a, first_gen.or(fg), le.or(last_exp));
                        ret_rows.extend(rr);
                    }
                    Err(
                        DbError::DuplicateKey(_) | DbError::NotNullViolation(_)
                        | DbError::CheckConstraintViolation(_) | DbError::ForeignKeyViolation(_)
                        | DbError::DataOutOfRange(_) | DbError::TypeError(_),
                    ) if ignore_errs => {
                        if let Some(rsp) = row_sp { tx.rollback_to(rsp); }
                    }
                    Err(e) => return Err(e),
                }
            }
            Ok((aff, first_gen.or(last_exp), ret_rows))
        }.await;
        let (a, lid, rr) = finish_sp(tx, sp, res)?;
        finish_dml(ctx, tx, &schema, (None, returning, (rr, a, lid))).await
    }
}
fn snapshot_tx_for_dml(tx: &Tx) -> Tx {
    let mut c = Tx::new(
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
type AssignPlan = (Vec<(usize, bool)>, Vec<bool>);
#[derive(Clone, Copy)]
struct DmlCtx<'a>(
    &'a Ctx<'a>,
    &'a Ctx<'a>,
    OptTx<'a>,
    &'a Schema,
    &'a str,
    &'a Scope,
    Option<&'a E>,
    &'a CteMap,
);
impl DmlCtx<'_> {
    afns! {
        async fn pks(self, tx: &Tx, ob: &[Obe], lim: OptU) -> Res<(Vec<Bytes>, bool)> {
            ret_if!(lim == Some(0) => Ok((Vec::new(), false)));
            let (scan_ts, base_ap) = (
                tx.dml_scan_ts(self.0.engine),
                choose_access_path_for(self.3, Some(self.4), self.6),
            );
            let (ap, rev, osat) = if ob.is_empty() {
                (base_ap, false, true)
            } else { ordered_ap(self.3, self.5, base_ap, (Some(ob), &HashSet::new(), lim.is_some())) };
            let (need_sort, plain_we) = (!ob.is_empty() && !osat, self.6.filter(|we| !expr_has_subquery(we)));
            let mut refs: Vec<&E> = plain_we.into_iter().collect();
            if need_sort { refs.extend(ob.iter().map(|o| &o.expr)); }
            let mask = ((self.6.is_some() || need_sort) && !self.6.is_some_and(expr_has_subquery)).then(|| {
                    col_mask(self.3, collect_referenced_col_ids(self.3, &refs, false).as_ref())
                }).flatten();
            let fp = plain_we.and_then(|we| CompiledPred::try_compile(we, self.5));
            let (mut pks, mut keyed, mut trunc) = (Vec::new(), Vec::<(Bytes, Vec<D>)>::new(), false);
            let pairs = self.0.scan_ap_raw(tx, self.3, &ap, scan_ts, rev).await?;
            for (idx, (epk, raw)) in pairs.into_iter().enumerate() {
                self.0.tick(idx)?;
                if self.6.is_some() || need_sort {
                    let d = (self.3, epk.as_ref(), &raw, mask.as_deref());
                    let row = self.0.dec_mask(Some(tx), d, BlobReadMode::At(scan_ts)).await?;
                    if let Some(we) = self.6 {
                        let ok = match &fp {
                            Some(p) => p.eval(&row)?,
                            None => { self.1.eval_pred(self.2.or(Some(tx)), we, &row, self.5, self.7).await? }
                        };
                        cont_if!(!ok);
                    }
                    if need_sort {
                        let kv = ob.iter().map(|o| eval_expr(&o.expr, &row, self.5)).collect::<Res<Vec<_>>>()?;
                        self.0.charge_mem(approx_row_bytes(&kv) + epk.len() as u64 + 32)?;
                        keyed.push((epk, kv));
                        continue;
                    }
                }
                if lim.is_some_and(|l| pks.len() >= l) { trunc = true; break; }
                self.0.charge_mem(epk.len() as u64 + 32)?;
                pks.push(epk);
            }
            if need_sort {
                let (dirs, cols_ci) = (
                    order_dirs(ob),
                    ob.iter().map(|o| expr_collation(&o.expr, self.5)).collect::<Vec<_>>(),
                );
                // BUG-75: check truncation BEFORE topn_sort truncates `keyed`.
                trunc = lim.is_some_and(|l| keyed.len() > l);
                topn_sort(&mut keyed, 0, lim, |a, b| { cmp_key_vecs(&a.1, &b.1, &dirs, &cols_ci) });
                pks = keyed.into_iter().map(|(k, _)| k).collect();
            }
            Ok((pks, trunc))
        }
        async fn lock_row(self, tx: &mut Tx, epk: &[u8]) -> Res<OptCells> {
            let rk = self.0.row_key(self.3.table_id, epk);
            let (raw_opt, newly) = self.0.lock_get_prov(tx, rk.clone(), Lm::Exclusive).await?;
            if let Some(raw) = raw_opt {
                let (cells, row) = self.0.dec_cells(Some(tx), self.3, epk, &raw).await?;
                let ok = match self.6 {
                    Some(we) => { self.1.eval_pred(self.2.or(Some(tx)), we, &row, self.5, self.7).await? }
                    None => true,
                };
                ret_if!(ok => Ok(Some((cells, row))));
            }
            if newly { tx.unlock_provisional(self.0.lock_mgr, &rk); }
            Ok(None)
        }
        async fn eval_set(self, a: &[Assignment], (comp, exp): &AssignPlan, old: &Row) -> Res<Row> {
            let mut nr = old.clone();
            for (a, &(ci, has_sq)) in a.iter().zip(comp) {
                let val = if has_sq {
                    self.1.eval_mat(self.2, &a.value, old, self.5, self.7).await?
                } else { eval_expr(&a.value, old, self.5)? };
                nr[ci] = cast_column(&val, &self.3.columns[ci])?;
            }
            RowMut(self.0, self.3).refresh_ts(old, &mut nr, |i| exp[i]);
            Ok(nr)
        }
    }
}
items! {
    enum DmlOp { Update(Vec<Assignment>), Delete }
    type DmlClauses = (Option<E>, Vec<Obe>, Option<E>, Option<Vec<Si>>);
}
afns! {
    async fn dml_scan(ctx: &Ctx<'_>, tx: &mut Tx, rel: &Tf, mut op: DmlOp, cl: DmlClauses) -> Res<Out> {
        let (selection, order_by, limit, returning) = cl;
        let (orig_ctx, (eff_db, tname, alias)) = (ctx, db_table_alias(ctx.database, rel)?);
        let lctx = ctx.with_db(&eff_db);
        let ctx = &lctx;
        let is_upd = matches!(op, DmlOp::Update(_));
        ctx.priv_check(ctx.database, Some(&tname), if is_upd { P::Update } else { P::Delete })?;
        if returning.is_some() { ctx.priv_check(ctx.database, Some(&tname), P::Select)?; }
        let schema = ctx.need_tbl_dml(ctx.database, &tname, tx).await?;
        if is_upd { ctx.check_storage_quota(0)?; }
        let (eff_rel, ctes, scope) = (
            alias.as_deref().unwrap_or(&schema.name),
            CteMap::new(),
            table_scope(&schema, alias.as_deref()),
        );
        let limit_n = limit.as_ref().map(|e| eval_strict_limit(e, "LIMIT")).transpose()?;
        let (oa, mut isets, qe) = (
            HashSet::from([lc(eff_rel)]),
            InSetScope::new(),
            QEnv(orig_ctx, Some(tx), &ctes),
        );
        if let DmlOp::Update(ref mut assigns) = op {
            for a in assigns {
                let orig = std::mem::replace(&mut a.value, null_expr());
                a.value = qe.hoist_uncorr(orig, &oa, &mut isets).await?;
            }
        }
        let selection = match selection {
            Some(we) => Some(qe.hoist_uncorr(we, &oa, &mut isets).await?),
            None => None,
        };
        let assign_sq = matches!(&op, DmlOp::Update(a) if a.iter().any(|x| expr_has_subquery(&x.value)));
        let pre_tx = (selection.as_ref().is_some_and(expr_has_subquery) || assign_sq)
            .then(|| snapshot_tx_for_dml(tx));
        let (compiled, need_stage) = match &op {
            DmlOp::Update(assigns) => {
                let (mut items, mut exp, mut key_hit) = (
                    Vec::with_capacity(assigns.len()),
                    vec![false; schema.columns.len()],
                    false,
                );
                for a in assigns {
                    let cn = assignment_col(&a.target, Some(eff_rel))?;
                    let ci = schema.column_index(&cn).ok_or(DbError::ColumnNotFound(cn.clone()))?;
                    reject_generated_write(&schema, ci)?;
                    exp[ci] = true;
                    key_hit |= is_pk_col(&schema, &cn) || schema.indexes.iter().any(|i| {
                            i.is_unique && matches!(i.state, Is::Ready | Is::WriteOnly)
                                && index_refs_col(i, &cn)
                        });
                    items.push((ci, expr_has_subquery(&a.value)));
                }
                // BUG-78: BEFORE UPDATE triggers / PK / UNIQUE / generated / inbound FKs require staged swap.
                let stage = !items.is_empty() && (schema.has_triggers
                        || schema.has_inbound_fks || schema.has_generated_columns() || key_hit);
                (Some((items, exp)), stage)
            }
            DmlOp::Delete => (None, false),
        };
        let dml = DmlCtx(ctx, orig_ctx, pre_tx.as_ref(), &schema, eff_rel, &scope, selection.as_ref(), &ctes);
        let (rm, want_ret) = (RowMut(ctx, &schema), returning.is_some());
        let (mut pks, mut truncated) = Box::pin(dml.pks(tx, &order_by, limit_n)).await?;
        for pass in 0..2 {
            let sp = tx.savepoint();
            let res: Res<(u64, Vec<Row>, bool)> = async {
                let (mut cnt, mut ret_rows, mut skipped_any) = (0u64, Vec::new(), false);
                let multi_ok = pks.len() > 1 && limit_n != Some(1);
                if let DmlOp::Update(ref assigns) = op && multi_ok && need_stage
                {
                    let (plan, mut staged) = (compiled.as_ref().unwrap(), Vec::with_capacity(pks.len()));
                    for epk in &pks {
                        ctx.check_timeout()?;
                        brk_if!(limit_n.is_some_and(|l| staged.len() >= l));
                        let Some(old) = dml.lock_row(tx, epk).await? else { skipped_any = true; continue; };
                        let mut nr = dml.eval_set(assigns, plan, &old.1).await?;
                        let Some((ec, er)) = rm.prep_upd(tx, epk, old, &mut nr).await? else {
                            skipped_any = true;
                            continue;
                        };
                        ctx.charge_mem(approx_row_bytes(&nr) + approx_row_bytes(&er) + epk.len() as u64 + 64)?;
                        staged.push((epk.clone(), er, ec, nr));
                    }
                    let (mut live, mut wb) = (Vec::with_capacity(staged.len()), 0u64);
                    for (epk, mut or, mut oc, mut nr) in staged {
                        if schema.has_triggers {
                            let Some((lc, lr)) = rm.reload(tx, &epk).await? else { continue; };
                            if lr != or {
                                for i in 0..nr.len() { if lr[i] != or[i] && nr[i] == or[i] { nr[i] = lr[i].clone(); } }
                                populate_generated_columns(&schema, &mut nr)?; validate_row(&schema, &nr)?;
                                if !schema.foreign_keys.is_empty() && !schema.foreign_keys.iter().any(|f| eq_ci(&f.ref_table, &schema.name)) { validate_child_foreign_keys(ctx, tx, &schema, &nr).await?; }
                            }
                            (oc, or) = (lc, lr);
                        }
                        delete_row_and_indexes(ctx, tx, &schema, &or, &oc).await?;
                        live.push((or, nr));
                    }
                    for (_, nr) in &live {
                        let nepk = encode_table_pk_suffix(&schema, nr);
                        let rk = ctx.row_key(schema.table_id, &nepk);
                        ensure!(ctx.lock_get(tx, rk, Lm::Exclusive).await?.is_none(), DbError::DuplicateKey("PRIMARY".into()));
                        let d = write_row_and_indexes_with_epk(ctx, tx, &schema, nr, None, Some(&nepk)).await?;
                        if d > 0 { ctx.add_quota(&mut wb, d as u64)?; }
                    }
                    if schema.has_inbound_fks {
                        let trans: Vec<_> = live.iter().map(|(o, n)| (o, n)).collect();
                        enforce_parent_foreign_keys_batch(ctx, tx, &schema, &trans, 0).await?;
                    }
                    for (or, mut nr) in live {
                        rm.post_upd(tx, &or, &mut nr).await?;
                        cnt += 1;
                        ret_rows.extend(want_ret.then_some(nr));
                    }
                    return Ok((cnt, ret_rows, skipped_any));
                }
                let batch_del = !is_upd && multi_ok && schema.has_inbound_fks && !schema.has_triggers;
                let (mut batch_deleted, mut wb) = (Vec::new(), 0u64);
                for epk in &pks {
                    ctx.check_timeout()?;
                    let done = if batch_del { batch_deleted.len() } else { cnt as usize };
                    brk_if!(limit_n.is_some_and(|l| done >= l));
                    let Some((oc, or)) = dml.lock_row(tx, epk).await? else { skipped_any = true; continue; };
                    if batch_del {
                        delete_row_and_indexes(ctx, tx, &schema, &or, &oc).await?;
                        ctx.charge_row(&or)?;
                        batch_deleted.push(or);
                    } else if let DmlOp::Update(ref assigns) = op {
                        let mut nr = dml.eval_set(assigns, compiled.as_ref().unwrap(), &or).await?;
                        if let Some(d) = Box::pin(rm.commit_upd(tx, epk, (oc, or), &mut nr)).await? {
                            if d > 0 { ctx.add_quota(&mut wb, d)?; } cnt += 1; ret_rows.extend(want_ret.then_some(nr));
                        }
                    } else {
                        let rc = want_ret.then(|| or.clone());
                        if Box::pin(rm.delete(tx, epk, (oc, or))).await? { cnt += 1; ret_rows.extend(rc); }
                    }
                }
                if batch_del {
                    if !batch_deleted.is_empty() {
                        enforce_parent_foreign_keys_delete_batch(ctx, tx, &schema, &batch_deleted, 0).await?;
                    }
                    let c = batch_deleted.len() as u64;
                    return Ok((c, if want_ret { batch_deleted } else { Default::default() }, skipped_any));
                }
                Ok((cnt, ret_rows, skipped_any))
            }.await;
            if let Ok((c, _, true)) = res && pass == 0 && truncated && limit_n.is_some_and(|l| (c as usize) < l)
            {
                tx.rollback_to(sp);
                pks = Box::pin(dml.pks(tx, &order_by, None)).await?.0;
                truncated = false;
                continue;
            }
            if let Some(ref pt) = pre_tx { tx.observe_read_ts(pt.max_observed_read_ts()); }
            let (c, rr, _) = finish_sp(tx, sp, res)?;
            return finish_dml(ctx, tx, &schema, (alias.as_deref(), returning, (rr, c, None))).await;
        }
        unreachable!()
    }
}
struct JoinPart(String, ArcSchema, String, usize, usize);
fns! {
    fn find_join_part(parts: &[JoinPart], db_opt: Option<&str>, name_lc: &str) -> Res<usize> {
        let pick = |m: Vec<usize>, label: &str| match m.len() {
            1 => Ok(m[0]),
            0 => Err(DbError::TableNotFound(label.into())),
            _ => Err(sem_err!("ambiguous table '{label}'")),
        };
        let find = |p: &dyn Fn(&JoinPart) -> bool| -> Vec<usize> {
            parts.iter().enumerate().filter(|(_, x)| p(x)).map(|(i, _)| i).collect()
        };
        if let Some(db) = db_opt {
            let m = find(&|p| eq_ci(&p.0, db) && (p.2 == name_lc || eq_ci(&p.1.name, name_lc)));
            return pick(m, &format!("{db}.{name_lc}"));
        }
        let am = find(&|p| p.2 == name_lc);
        ret_if!(!am.is_empty() => pick(am, name_lc));
        pick(find(&|p| eq_ci(&p.1.name, name_lc)), name_lc)
    }
}
type JoinRowKeys = Vec<Option<(TableId, Bytes)>>;
type OuterFb = (usize, bool, JoinRowKeys);
type ValidJoinTuple = (Row, JoinRowKeys);
type PreStmtData = HashMap<(TableId, Bytes), RowCells>;
type JoinOnSpec = (usize, usize, Jk, E);
type MultiPrep = (Vec<JoinPart>, Vec<Row>, Scope, Vec<JoinOnSpec>);
type RevalIn<'a> = (
    &'a [JoinPart],
    &'a BTreeSet<usize>,
    &'a [JoinOnSpec],
    Vec<Row>,
    &'a Scope,
    Option<&'a E>,
);
type RevalOut = (Vec<ValidJoinTuple>, PreStmtData);
afns! {
    /// BUG-39e: Phase-1 locking & revalidation preserving LEFT/RIGHT outer-join rows as NULL-padded.
    async fn lock_reval(ctx: &Ctx<'_>, t: &mut Tx, pt: OptTx<'_>, r: RevalIn<'_>) -> Res<RevalOut> {
        let (parts, target_parts, join_ons, joined_rows, scope, selection) = r;
        let mut lock_plan: BTreeMap<(TableId, Bytes), (Bytes, bool, ArcSchema)> = BTreeMap::new();
        for jrow in &joined_rows {
            for (pi, p) in parts.iter().enumerate() {
                if let D::Bytes(epk) = &jrow[p.4] {
                    let tgt = target_parts.contains(&pi);
                    lock_plan.entry((p.1.table_id, epk.clone())).and_modify(|e| e.1 |= tgt)
                        .or_insert_with(|| (ctx.row_key(p.1.table_id, epk), tgt, p.1.clone()));
                }
            }
        }
        let (mut prov, mut pre_data) = (
            HashMap::with_capacity(lock_plan.len()),
            HashMap::with_capacity(lock_plan.len()),
        );
        for ((tid_k, epk), (rk, tgt, schema)) in lock_plan {
            ctx.check_timeout()?;
            let (raw_opt, newly) = ctx
                .lock_get_prov(t, rk.clone(), if tgt { Lm::Exclusive } else { Lm::Shared }).await?;
            prov.insert((tid_k, epk.clone()), (rk, newly));
            if let Some(raw) = raw_opt {
                pre_data.insert((tid_k, epk.clone()), ctx.dec_cells(Some(t), &schema, &epk, &raw).await?);
            }
        }
        let null_pad = |jr: &mut Row, pks: &mut [Option<(TableId, Bytes)>], miss: &mut [bool], pi: usize| {
            pks[pi] = None;
            miss[pi] = false;
            jr[parts[pi].3..=parts[pi].3 + parts[pi].1.columns.len()].fill(D::Null);
        };
        let record_matches = |pks: &[Option<(TableId, Bytes)>], matched: &mut HashSet<OuterFb>| {
            for &(ts, rp, kind, _) in join_ons {
                if kind == Jk::Left && pks[rp].is_some() && pks[ts..rp].iter().any(Option::is_some) {
                    matched.insert((rp, true, pks[ts..rp].to_vec()));
                } else if kind == Jk::Right
                    && pks[ts..rp].iter().any(Option::is_some)
                    && pks[rp].is_some()
                {
                    matched.insert((rp, false, vec![pks[rp].clone()]));
                }
            }
        };
        let (mut direct, mut matched, mut deferred) = (
            Vec::with_capacity(joined_rows.len()),
            HashSet::new(),
            Vec::new(),
        );
        'rows: for mut jrow in joined_rows {
            ctx.check_timeout()?;
            let (mut pks, mut missing) = (vec![None; parts.len()], vec![false; parts.len()]);
            for (pi, p) in parts.iter().enumerate() {
                if let D::Bytes(epk) = &jrow[p.4] {
                    let k = (p.1.table_id, epk.clone());
                    if let Some((_, row)) = pre_data.get(&k) {
                        jrow[p.3..p.3 + row.len()].clone_from_slice(row);
                        pks[pi] = Some(k);
                    } else { missing[pi] = true; }
                }
            }
            let mut fbs: Vec<OuterFb> = Vec::new();
            for &(ts, rp, kind, ref on_e) in join_ons {
                match kind {
                    Jk::Left => {
                        let left_any = pks[ts..rp].iter().any(Option::is_some);
                        let left_miss = (ts..rp).any(|i| missing[i]);
                        let bad = missing[rp]
                            || (pks[rp].is_some()
                                && left_any
                                && !left_miss
                                && !eval_predicate(on_e, &jrow, scope)?);
                        if bad && left_any && !left_miss {
                            null_pad(&mut jrow, &mut pks, &mut missing, rp);
                            fbs.push((rp, true, pks[ts..rp].to_vec()));
                        }
                    }
                    Jk::Right => {
                        let left_any = pks[ts..rp].iter().any(Option::is_some);
                        let left_miss = (ts..rp).any(|i| missing[i]);
                        let bad = left_miss
                            || (pks[rp].is_some()
                                && !missing[rp]
                                && left_any
                                && !eval_predicate(on_e, &jrow, scope)?);
                        if bad {
                            if pks[rp].is_some() && !missing[rp] {
                                (ts..rp).for_each(|lpi| null_pad(&mut jrow, &mut pks, &mut missing, lpi));
                                fbs.retain(|(frp, _, _)| *frp < ts || *frp >= rp);
                                fbs.push((rp, false, vec![pks[rp].clone()]));
                            } else {
                                missing[rp] = true;
                            }
                        }
                    }
                    _ => {
                        let left_any = pks[ts..rp].iter().any(Option::is_some);
                        let left_miss = (ts..rp).any(|i| missing[i]);
                        if pks[rp].is_some()
                            && !missing[rp]
                            && left_any
                            && !left_miss
                            && !eval_predicate(on_e, &jrow, scope)?
                        {
                            missing[rp] = true;
                        }
                    }
                }
            }
            if missing.iter().any(|&m| m) { continue 'rows; }
            if !fbs.is_empty() {
                deferred.push((fbs, jrow, pks));
                continue;
            }
            record_matches(&pks, &mut matched);
            direct.push((jrow, pks));
        }
        deferred.sort_by_key(|(fbs, _, _)| {
            (std::cmp::Reverse(fbs.iter().map(|f| f.0).min().unwrap_or(0)), fbs.len())
        });
        let (mut seen_def_pks, mut kept_def) = (HashSet::new(), Vec::new());
        for (fbs, jr, pks) in deferred {
            if fbs.iter().all(|fb| !matched.contains(fb)) && seen_def_pks.insert(pks.clone()) {
                record_matches(&pks, &mut matched);
                kept_def.push((jr, pks));
            }
        }
        let (ctes, mut valid, mut used) = (CteMap::new(), Vec::with_capacity(direct.len()), HashSet::new());
        for (jrow, pks) in direct.into_iter().chain(kept_def) {
            if selection.is_none() || ctx
                    .eval_pred(pt.or(Some(t)), selection.unwrap(), &jrow, scope, &ctes).await?
            { used.extend(pks.iter().flatten().cloned()); valid.push((jrow, pks)); }
        }
        for (k, (rk, newly)) in prov {
            if newly && !used.contains(&k) { t.unlock_provisional(ctx.lock_mgr, &rk); }
        }
        Ok((valid, pre_data))
    }
}
items! {
    type MultiIn<'a> = (&'a str, bool, bool, P, &'a [Twj], &'a [(Option<String>, String)], Option<&'a E>);
}
afns! {
    async fn prep_multi_dml(ctx: &Ctx<'_>, tx: &mut Tx, m: MultiIn<'_>) -> Res<MultiPrep> {
        let (what, has_ret, has_ob_lim, priv_, sources, specs, selection) = m;
        ensure!(!has_ret, unsup!("RETURNING is not supported with multi-table {what}"));
        ensure!(!has_ob_lim, unsup!("ORDER BY / LIMIT is not supported with multi-table {what}"));
        let pre: Vec<_> = from_factors(sources).filter_map(|f| {
                db_table_alias(ctx.database, f).ok()
                    .map(|(db, tn, al)| (lc(al.as_deref().unwrap_or(&tn)), db.into_owned(), tn))
            }).collect();
        for (db_opt, tn) in specs {
            let hit = match db_opt {
                Some(db) => pre.iter().find(|(al, d, n)| eq_ci(d, db) && (al == tn || eq_ci(n, tn))),
                None => pre.iter()
                    .find(|(al, _, _)| al == tn).or_else(|| pre.iter().find(|(_, _, n)| eq_ci(n, tn))),
            };
            if let Some((_, dbn, tname)) = hit { ctx.priv_check(dbn, Some(tname), priv_)?; }
        }
        let (scan_ts, ualiases) = (
            resolve_scan_ts(ctx, Some(tx), true),
            collect_unique_table_aliases_from(sources),
        );
        let (mut parts, mut join_ons, mut cur) = (Vec::new(), Vec::new(), None::<Rel>);
        for twj in sources {
            let (ts_idx, base_off, mut tr) = (parts.len(), cur.as_ref().map_or(0, |c| c.2.len()), None::<Rel>);
            let mut items = vec![(&twj.relation, Jk::Inner, None)];
            push_joins(&mut items, &twj.joins)?;
            let last_right = items.iter().rposition(|(_, k, _)| k.preserves_right());
            for (idx, (factor, kind, on_expr)) in items.into_iter().enumerate() {
                if let Some(oe) = on_expr { join_ons.push((ts_idx, parts.len(), kind, oe.clone())); }
                let (eff_db, tname, alias) = db_table_alias(ctx.database, factor)?;
                ctx.priv_check(&eff_db, Some(&tname), P::Select)?;
                let schema = ctx.need_tbl_dml(&eff_db, &tname, tx).await?;
                let (mut r_types, mut bindings) = (
                    table_col_types(&schema),
                    table_scope(&schema, alias.as_deref()).bindings,
                );
                r_types.push(Dt::Blob);
                bindings.push(col_bind(
                    None,
                    format!("__epk_{}", schema.table_id),
                    schema.columns.len(),
                    Coll::Utf8mb4Bin,
                ));
                let (r_scope, eff_alias) = (Scope { bindings }, lc(alias.as_deref().unwrap_or(&schema.name)));
                let can_push = (idx == 0 && last_right.is_none())
                    || (idx > 0 && !kind.preserves_left() && last_right.is_none_or(|lr| lr <= idx));
                let pushed = can_push.then(|| extract_pushed_join_filter(factor, selection, &ualiases))
                    .flatten();
                let ap = pushed.as_ref().map_or(Ap::TableScan, |pf| {
                    choose_access_path_for(&schema, Some(&eff_alias), Some(pf))
                });
                let fp = pushed.as_ref().and_then(|pf| CompiledPred::try_compile(pf, &r_scope));
                let mut r_rows = Vec::new();
                for (epk, v) in ctx.scan_ap_raw(tx, &schema, &ap, scan_ts, false).await? {
                    ctx.check_timeout()?;
                    let mut row = ctx.dec_mask(
                            Some(tx),
                            (&schema, &epk, &v, None),
                            BlobReadMode::At(scan_ts),
                        ).await?;
                    cont_if!(!eval_opt_pred(fp.as_ref(), pushed.as_ref(), &row, &r_scope)?);
                    row.push(D::Bytes(epk));
                    ctx.charge_row(&row)?;
                    r_rows.push(row);
                }
                let off = base_off + tr.as_ref().map_or(0, |t| t.2.len());
                let pk_slot = off + schema.columns.len();
                parts.push(JoinPart(eff_db.into_owned(), schema, eff_alias, off, pk_slot));
                let rel = (r_rows, r_scope, r_types);
                tr = Some(match tr { None => rel, Some(l) => exec_join(ctx, kind, l, rel, on_expr, None)? });
            }
            if let Some(t) = tr {
                cur = Some(match cur { None => t, Some(l) => exec_join(ctx, Jk::Inner, l, t, None, None)? });
            }
        }
        let (mut rows, cur_scope, _) = cur.unwrap_or_default();
        if let Some(we) = selection {
            let empty = CteMap::new();
            rows = QEnv(ctx, Some(tx), &empty).filter_rows(rows, we, &cur_scope).await?;
        }
        Ok((parts, rows, cur_scope, join_ons))
    }
}
items! {
    enum MultiDmlOp { Update(Vec<(usize, usize, E)>), Delete }
    type MultiRun<'a> = (MultiPrep, BTreeSet<usize>, Option<&'a E>, MultiDmlOp);
}
afns! {
    async fn run_multi_dml(ctx: &Ctx<'_>, tx: &mut Tx, r: MultiRun<'_>) -> Res<Out> {
        let ((parts, joined_rows, scope, join_ons), targets, sel, op) = r;
        let is_upd = matches!(op, MultiDmlOp::Update(_));
        let priv_ = if is_upd { P::Update } else { P::Delete };
        for &pi in &targets { ctx.priv_check(&parts[pi].0, Some(&parts[pi].1.name), priv_)?; } if is_upd { ctx.check_storage_quota(0)?; }
        let op_sq = matches!(&op, MultiDmlOp::Update(g) if g.iter().any(|(_, _, e)| expr_has_subquery(e)));
        let pre_tx = (op_sq || sel.is_some_and(expr_has_subquery)).then(|| snapshot_tx_for_dml(tx));
        let (ctes, sp) = (CteMap::new(), tx.savepoint());
        let res: Res<u64> = async {
            let rv = (&parts[..], &targets, &join_ons[..], joined_rows, &scope, sel);
            let (valid_tuples, mut live_data) = Box::pin(lock_reval(ctx, tx, pre_tx.as_ref(), rv)).await?;
            match op {
                MultiDmlOp::Update(grouped) => {
                    let (mut live_pk, mut touched, mut wb) = (HashMap::<(TableId, Bytes), Bytes>::new(), HashSet::new(), 0u64);
                    let any_trig = parts.iter().any(|p| p.1.has_triggers);
                    let any_se = any_trig || parts.iter().any(|p| p.1.has_inbound_fks);
                    let need_stage = !any_trig
                        && valid_tuples.len() > 1
                        && targets.iter().any(|&pi| {
                            let schema = &parts[pi].1;
                            let key_hit = grouped.iter().any(|(tpi, ci, _)| {
                                *tpi == pi && {
                                    let cn = &schema.columns[*ci].name;
                                    schema.primary_key.iter().any(|pk| eq_ci(pk, cn))
                                        || schema.indexes.iter().any(|idx| idx.is_unique && index_refs_col(idx, cn))
                                }
                            });
                            key_hit || schema.has_inbound_fks || schema.has_generated_columns()
                        });
                    if need_stage {
                        let mut staged: Vec<(usize, Bytes, RowCells, Row)> = Vec::with_capacity(valid_tuples.len());
                        for (mut jrow, pks) in valid_tuples {
                            ctx.check_timeout()?;
                            let pending: Vec<usize> = targets.iter()
                                .copied().filter(|&pi| pks[pi].as_ref().is_some_and(|k| !touched.contains(k)))
                                .collect();
                            cont_if!(pending.is_empty());
                            for (pi, pk_info) in pks.iter().enumerate() {
                                if let Some((tid_k, oepk)) = pk_info
                                    && let Some((_, row)) = live_data.get(&(*tid_k, oepk.clone()))
                                {
                                    jrow[parts[pi].3..parts[pi].3 + row.len()].clone_from_slice(row);
                                }
                            }
                            let mut eval_vals = Vec::with_capacity(grouped.len());
                            for (tpi, ci, ve) in &grouped {
                                cont_if!(!pending.contains(tpi));
                                let val = ctx.eval_mat(pre_tx.as_ref().or(Some(tx)), ve, &jrow, &scope, &ctes)
                                    .await?;
                                eval_vals.push((*tpi, *ci, cast_column(&val, &parts[*tpi].1.columns[*ci])?));
                            }
                            let mut physical: Vec<(TableId, Bytes, usize, Vec<usize>)> =
                                Vec::with_capacity(pending.len());
                            for pi in pending {
                                let Some((tid_k, oepk)) = pks[pi].clone() else { continue; };
                                if let Some(ex) = physical.iter_mut().find(|(t, k, _, _)| *t == tid_k && *k == oepk)
                                { ex.3.push(pi); } else { physical.push((tid_k, oepk, pi, vec![pi])); }
                            }
                            for (tid_k, oepk, primary_pi, pis) in physical {
                                let (schema, k) = (&parts[primary_pi].1, (tid_k, oepk.clone()));
                                let cur = match live_data.remove(&k) {
                                    Some(v) => Some(v),
                                    None => RowMut(ctx, schema).reload(tx, &oepk).await?,
                                };
                                let Some((oc, or)) = cur else { continue };
                                let mut nr = or.clone();
                                for (tpi, ci, v) in &eval_vals { if pis.contains(tpi) { nr[*ci] = v.clone(); } }
                                let pctx = ctx.with_db(&parts[primary_pi].0);
                                let rm = RowMut(&pctx, schema);
                                rm.refresh_ts(&or, &mut nr, |i| {
                                    eval_vals.iter().any(|(pi, ci, _)| pis.contains(pi) && *ci == i)
                                });
                                let Some((ec, er)) = rm.prep_upd(tx, &oepk, (oc, or), &mut nr).await? else { continue; };
                                ctx.charge_mem(approx_row_bytes(&nr) + approx_row_bytes(&er) + oepk.len() as u64 + 64)?;
                                live_data.insert(k.clone(), (Vec::new(), nr.clone()));
                                touched.insert(k);
                                staged.push((primary_pi, oepk, (ec, er), nr));
                            }
                        }
                        for (pi, _, (oc, or), _) in &staged {
                            let pctx = ctx.with_db(&parts[*pi].0);
                            delete_row_and_indexes(&pctx, tx, &parts[*pi].1, or, oc).await?;
                        }
                        for (pi, _, _, nr) in &staged {
                            let (pctx, schema) = (ctx.with_db(&parts[*pi].0), &parts[*pi].1);
                            let nepk = encode_table_pk_suffix(schema, nr);
                            let rk = pctx.row_key(schema.table_id, &nepk);
                            ensure!(pctx.lock_get(tx, rk, Lm::Exclusive).await?.is_none(), DbError::DuplicateKey("PRIMARY".into()));
                            let d = write_row_and_indexes_with_epk(&pctx, tx, schema, nr, None, Some(&nepk)).await?;
                            if d > 0 { ctx.add_quota(&mut wb, d as u64)?; }
                        }
                        let mut by_tbl: Vec<(usize, Vec<(&Row, &Row)>)> = Vec::new();
                        for (pi, _, (_, or), nr) in &staged {
                            if !parts[*pi].1.has_inbound_fks { continue; }
                            let tid_k = parts[*pi].1.table_id;
                            if let Some(g) = by_tbl.iter_mut().find(|(gpi, _)| parts[*gpi].1.table_id == tid_k) {
                                g.1.push((or, nr));
                            } else {
                                by_tbl.push((*pi, vec![(or, nr)]));
                            }
                        }
                        let cascaded = !by_tbl.is_empty();
                        for (pi, trans) in by_tbl {
                            let pctx = ctx.with_db(&parts[pi].0);
                            enforce_parent_foreign_keys_batch(&pctx, tx, &parts[pi].1, &trans, 0).await?;
                        }
                        for (pi, _, (_, or), mut nr) in staged {
                            let pctx = ctx.with_db(&parts[pi].0);
                            let schema = &parts[pi].1;
                            if cascaded && !schema.foreign_keys.is_empty() {
                                let nepk = encode_table_pk_suffix(schema, &nr);
                                let Some((_, fresh)) = pctx.get_full(tx, schema, &nepk).await? else {
                                    continue;
                                };
                                nr = fresh;
                            }
                            RowMut(&pctx, schema).post_upd(tx, &or, &mut nr).await?;
                        }
                        return Ok(touched.len() as u64);
                    }
                    for (mut jrow, pks) in valid_tuples {
                        ctx.check_timeout()?;
                        let pending: Vec<usize> = targets.iter()
                            .copied().filter(|&pi| pks[pi].as_ref().is_some_and(|k| !touched.contains(k)))
                            .collect();
                        cont_if!(pending.is_empty());
                        for (pi, pk_info) in pks.iter().enumerate() {
                            if let Some((tid_k, oepk)) = pk_info {
                                let k = (*tid_k, oepk.clone());
                                let cepk = live_pk.get(&k).cloned().unwrap_or_else(|| oepk.clone());
                                if any_se && let Some(cr) = ctx.get_full(tx, &parts[pi].1, &cepk).await?
                                { live_data.insert(k.clone(), cr); }
                                if let Some((_, row)) = live_data.get(&k) {
                                    jrow[parts[pi].3..parts[pi].3 + row.len()].clone_from_slice(row);
                                }
                            }
                        }
                        let mut eval_vals = Vec::with_capacity(grouped.len());
                        for (tpi, ci, ve) in &grouped {
                            cont_if!(!pending.contains(tpi));
                            let val = ctx.eval_mat(pre_tx.as_ref().or(Some(tx)), ve, &jrow, &scope, &ctes)
                                .await?;
                            eval_vals.push((*tpi, *ci, cast_column(&val, &parts[*tpi].1.columns[*ci])?));
                        }
                        let mut physical: Vec<(TableId, Bytes, usize, Vec<usize>)> =
                            Vec::with_capacity(pending.len());
                        for pi in pending {
                            let Some((tid_k, oepk)) = pks[pi].clone() else { continue; };
                            if let Some(ex) = physical.iter_mut().find(|(t, k, _, _)| *t == tid_k && *k == oepk)
                            { ex.3.push(pi); } else { physical.push((tid_k, oepk, pi, vec![pi])); }
                        }
                        for (tid_k, oepk, primary_pi, pis) in physical {
                            let (schema, k) = (&parts[primary_pi].1, (tid_k, oepk.clone()));
                            let cepk = live_pk.get(&k).cloned().unwrap_or_else(|| oepk.clone());
                            let cur = match (any_se, live_data.remove(&k)) {
                                (true, _) => ctx.get_full(tx, schema, &cepk).await?,
                                (false, Some(v)) => Some(v),
                                (false, None) => RowMut(ctx, schema).reload(tx, &cepk).await?,
                            };
                            let Some((oc, or)) = cur else { continue };
                            let mut nr = or.clone();
                            for (tpi, ci, v) in &eval_vals { if pis.contains(tpi) { nr[*ci] = v.clone(); } }
                            let pctx = ctx.with_db(&parts[primary_pi].0);
                            let rm = RowMut(&pctx, schema);
                            rm.refresh_ts(&or, &mut nr, |i| {
                                eval_vals.iter().any(|(pi, ci, _)| pis.contains(pi) && *ci == i)
                            });
                            if let Some(d) = rm.commit_upd(tx, &cepk, (oc, or), &mut nr).await? {
                                if d > 0 { ctx.add_quota(&mut wb, d)?; }
                                let nepk = encode_table_pk_suffix(schema, &nr);
                                if let Some(cr) = ctx.get_full(tx, schema, &nepk).await? {
                                    live_data.insert(k.clone(), cr);
                                }
                                live_pk.insert(k.clone(), nepk);
                                touched.insert(k);
                            }
                        }
                    }
                    Ok(touched.len() as u64)
                }
                MultiDmlOp::Delete => {
                    let (mut seen, mut cnt) = (HashSet::new(), 0u64);
                    for (_, pks) in valid_tuples {
                        for &pi in &targets {
                            if let Some((tid_k, epk)) = pks[pi].clone() && seen.insert((tid_k, epk.clone()))
                            {
                                ctx.check_timeout()?;
                                let pctx = ctx.with_db(&parts[pi].0);
                                let rm = RowMut(&pctx, &parts[pi].1);
                                if let Some(old) = rm.reload(tx, &epk).await? && rm.delete(tx, &epk, old).await?
                                { cnt += 1; }
                            }
                        }
                    }
                    Ok(cnt)
                }
            }
        }.await;
        if let Some(ref pt) = pre_tx { tx.observe_read_ts(pt.max_observed_read_ts()); }
        let c = finish_sp(tx, sp, res)?;
        for &pi in &targets { ctx.with_db(&parts[pi].0).notify_table_write(&parts[pi].1, c); }
        Ok(Out::affected(c, None, tx.read_ts))
    }
    async fn execute_update(ctx: &Ctx<'_>, tx: &mut Tx, u: Update) -> Res<Out> {
        let Update { table, assignments, from, selection, order_by, limit, returning, .. } = u;
        ensure!(from.is_none(), unsup!("UPDATE ... FROM is not supported; use UPDATE t1 JOIN t2 SET ..."));
        if table.joins.is_empty() {
            let cl = (selection, order_by, limit, returning);
            return Box::pin(dml_scan(ctx, tx, &table.relation, DmlOp::Update(assignments), cl)).await;
        }
        let strip = |o: &ObjectName, back: usize| lc(o.0[o.0.len() - back].to_string().trim_matches('`'));
        let pre_specs: Vec<_> = assignments.iter().filter_map(|a| match &a.target {
            AssignmentTarget::ColumnName(o) if o.0.len() >= 2 => Some((None, strip(o, 2))),
            _ => None,
        }).collect();
        let ob_lim = !order_by.is_empty() || limit.is_some();
        let inp = ("UPDATE ... JOIN", returning.is_some(), ob_lim, P::Update,
            std::slice::from_ref(&table), &pre_specs[..], selection.as_ref());
        let prep = prep_multi_dml(ctx, tx, inp).await?;
        let (mut grouped, mut target_parts) = (Vec::with_capacity(assignments.len()), BTreeSet::new());
        for a in assignments {
            let AssignmentTarget::ColumnName(obj) = &a.target else {
                return Err(unsup!("assignment target {}", a.target));
            };
            let col_n = object_name_last(obj);
            let (pi, ci) = if obj.0.len() >= 2 {
                let db_opt = (obj.0.len() >= 3).then(|| strip(obj, 3));
                let pi = find_join_part(&prep.0, db_opt.as_deref(), &strip(obj, 2))?;
                (pi, prep.0[pi].1.column_index(&col_n).ok_or(DbError::ColumnNotFound(col_n))?)
            } else {
                let m: Vec<_> = prep.0.iter().enumerate()
                    .filter_map(|(i, p)| p.1.column_index(&col_n).map(|c| (i, c))).collect();
                match m.len() {
                    1 => m[0],
                    0 => return Err(DbError::ColumnNotFound(col_n)),
                    _ => return Err(sem_err!("column '{col_n}' in field list is ambiguous")),
                }
            };
            reject_generated_write(&prep.0[pi].1, ci)?;
            target_parts.insert(pi);
            grouped.push((pi, ci, a.value));
        }
        run_multi_dml(ctx, tx, (prep, target_parts, selection.as_ref(), MultiDmlOp::Update(grouped))).await
    }
    async fn execute_delete(ctx: &Ctx<'_>, tx: &mut Tx, del: Delete) -> Res<Out> {
        let tables = match del.from { FromTable::WithFromKeyword(t) | FromTable::WithoutKeyword(t) => t };
        let single = tables.len() <= 1 && del.tables.is_empty()
            && !tables.first().is_some_and(|t| !t.joins.is_empty());
        if single && del.using.is_none() {
            let rel = &tables.first()
                .ok_or_else(|| DbError::SyntaxError("DELETE missing table".into()))?.relation;
            let cl = (del.selection, del.order_by, del.limit, del.returning);
            return Box::pin(dml_scan(ctx, tx, rel, DmlOp::Delete, cl)).await;
        }
        let sources: Vec<Twj> = match del.using {
            Some(using_tbls) => {
                let fkey = |f: &Tf| {
                    db_table_alias(ctx.database, f).ok()
                        .map(|(db, tn, al)| (lc(&db), lc(al.as_deref().unwrap_or(&tn))))
                };
                let ukeys: HashSet<_> = from_factors(&using_tbls).filter_map(fkey).collect();
                tables.iter().filter(|t| fkey(&t.relation).is_some_and(|k| !ukeys.contains(&k))).cloned()
                    .chain(using_tbls).collect()
            }
            None => tables.clone(),
        };
        let target_specs: Vec<(Option<String>, String)> = if !del.tables.is_empty() {
            del.tables.iter().map(|n| {
                    Ok(if n.0.len() >= 2 {
                        let (db, tn) = resolve_db_and_table(ctx.database, n)?;
                        (Some(lc(&db)), lc(&tn))
                    } else {
                        (None, lc(&object_name_last(n)))
                    })
                }).collect::<Res<_>>()?
        } else {
            tables.iter().filter_map(|twj| db_table_alias(ctx.database, &twj.relation).ok())
                .map(|(db, tn, al)| al.map_or_else(|| (Some(lc(&db)), lc(&tn)), |a| (None, lc(&a)))).collect()
        };
        let ob_lim = !del.order_by.is_empty() || del.limit.is_some();
        let inp = (
            "DELETE ... JOIN",
            del.returning.is_some(),
            ob_lim,
            P::Delete,
            &sources[..],
            &target_specs[..],
            del.selection.as_ref(),
        );
        let prep = prep_multi_dml(ctx, tx, inp).await?;
        let target_parts: BTreeSet<usize> = target_specs.into_iter()
            .map(|(d, tn)| find_join_part(&prep.0, d.as_deref(), &tn)).collect::<Res<_>>()?;
        run_multi_dml(ctx, tx, (prep, target_parts, del.selection.as_ref(), MultiDmlOp::Delete)).await
    }
}
fns! {
    fn combine_scopes(ls: &Scope, rs: &Scope, lw: usize) -> Scope {
        let mut bindings = Vec::with_capacity(ls.bindings.len() + rs.bindings.len());
        bindings.extend(ls.bindings.iter().cloned());
        bindings.extend(rs.bindings.iter().cloned().map(|mut b| { b.index += lw; b }));
        Scope { bindings }
    }
}
type ExpLeft = (Scope, Vec<Dt>, u64, Option<ArcSchema>, bool);
type ExpRight<'a> = (&'a Schema, u64, Side<'a>, &'a str);
type ExpJoin<'a> = (ExpRight<'a>, Option<Jk>, Option<&'a E>);
type ExpSel<'a> = (&'a Query, &'a Select, &'a [String]);
type ApIn<'a> = (Option<&'a str>, Option<&'a E>, ColSet<'a>);
type Flags4 = (bool, bool, bool, bool);
#[derive(Default)]
struct ExplainState {
    plan: Vec<String>,
    pkeys: Vec<String>,
    extra: Vec<String>,
    sel_type: String,
    tbl: String,
    acc_type: String,
    used_key: Option<String>,
    est_rows: u64,
    est_cost: f64,
    used_stats: bool,
    pruned: usize,
}
impl ExplainState {
    fns! {
        fn set_stats(&mut self, ch: &CboAccessChoice) {
            (self.est_rows, self.est_cost, self.used_stats) = (ch.est_rows, ch.est_cost, ch.used_stats);
        }
        fn record_ap(&mut self, s: &Schema, ap: &Ap, nd: ColSet<'_>, flt: Option<&E>) -> bool {
            self.pruned = nd.map_or(0, |ids| {
                s.columns.iter().filter(|c| {
                        matches!(c.data_type, Dt::Json | Dt::Blob | Dt::Text) && !ids.contains(&c.col_id)
                    }).count()
            });
            self.pkeys.extend((!s.has_implicit_rowid).then(|| "PRIMARY".into()));
            self.pkeys.extend(s.indexes.iter().filter(|i| i.state == Is::Ready).map(|i| i.name.clone()));
            let (at, uk, ex) = match ap {
                Ap::PkPointGet { .. } => ("const", Some("PRIMARY".into()), None),
                Ap::PkMultiPointGet { .. } | Ap::PkRangeScan { .. } => {
                    ("range", Some("PRIMARY".into()), None)
                }
                Ap::IndexScan { index, .. } | Ap::IndexMultiPointScan { index, .. } => {
                    let cov = covering_map(s, index, nd, flt).map(|_| "Using index");
                    ("ref", Some(index.name.clone()), cov)
                }
                Ap::MultiValuedIndexScan { index, .. } => (
                    "range",
                    Some(index.name.clone()),
                    Some("Using multivalued index"),
                ),
                Ap::InvertedIndexScan { index, .. } => (
                    "index_merge",
                    Some(index.name.clone()),
                    Some("Using inverted index"),
                ),
                Ap::TableScan => ("ALL", None, None),
            };
            (self.acc_type, self.used_key) = (at.into(), uk);
            self.extra.extend(ex.map(String::from));
            self.extra.extend((self.pruned > 0).then(|| format!("Pruned blobs={}", self.pruned)));
            self.plan.push(ap.describe(&s.name, self.pruned));
            matches!(ap, Ap::TableScan | Ap::PkRangeScan { .. } | Ap::PkPointGet { .. })
        }
        fn push_both(&mut self, s: String) { self.plan.push(s.clone()); self.extra.push(s); }
        fn step_join(&mut self, ctx: &Ctx<'_>, l: &mut ExpLeft, r: ExpJoin<'_>) {
            use PhysicalJoinKind as Pjk;
            let (((rs, r_est, r_side, r_name), jk, on), l_side) = (r, (&l.1[..], &l.0));
            let (cs, mut sp) = (combine_scopes(&l.0, r_side.1, l.1.len()), (Vec::new(), Vec::new()));
            if let Some(oe) = on { split_join_equi(oe, (l_side, r_side), &cs, &mut sp); }
            let eqs = sp.0;
            let inlj = matches!(jk, Some(Jk::Inner | Jk::Left)).then(|| choose_inlj_from_eqs(rs, &eqs))
                .flatten();
            let col_eqs: Vec<_> = eqs.iter().filter_map(|&(li, ri, _)| match (li, ri) {
                    (JoinKeySide::Col(a), JoinKeySide::Col(b)) => Some((a, b)),
                    _ => None,
                }).collect();
            let all_cols = !col_eqs.is_empty() && col_eqs.len() == eqs.len();
            let pk_pfx = |s: &Schema, right: bool| {
                !s.has_implicit_rowid && col_eqs.len() <= s.primary_key.len() && col_eqs.iter()
                        .zip(s.pk_col_indices()).all(|(&(a, b), p)| (if right { b } else { a }) == p)
            };
            let l_sorted = l.4 && all_cols && l.3.as_deref().is_some_and(|ls| pk_pfx(ls, false));
            let phys = choose_physical_join(
                !eqs.is_empty(),
                inlj.is_some() && l.2 <= INLJ_MAX_DRIVING_ROWS as u64,
                inlj.as_ref().is_some_and(JoinIndexPlan::is_unique),
                matches!(jk, Some(Jk::Inner)),
                l.2,
                r_est,
                l_sorted,
                all_cols && pk_pfx(rs, true),
                false,
                (ctx.tenant.quota.max_query_memory_bytes / 128).max(64),
            );
            self.push_both(match (phys, inlj) {
                (Pjk::Inlj, Some(jp)) => jp.describe(r_name),
                (Pjk::MergeJoin { .. }, _) => format!("MergeJoin({r_name})"),
                (Pjk::HashJoin { .. }, _) => format!("HashJoin({r_name})"),
                _ => format!("NestedLoopJoin({r_name})"),
            });
            l.0 = cs;
            l.1.extend_from_slice(r_side.0);
            (l.2, l.3, l.4) = (l.2.min(r_est).max(1), None, false);
        }
    }
    afns! {
        async fn plan_select(&mut self, ctx: &Ctx<'_>, tx: OptTx<'_>, qs: ExpSel<'_>) -> Res<Flags4> {
            let (q, sel, ctes) = qs;
            let has_win = projection_has_window(&sel.projection);
            let has_agg = !matches!(&sel.group_by, GroupByExpr::Expressions(v, _) if v.is_empty())
                || has_aggregate_in_projection(&sel.projection);
            let (mut has_sort, has_lim) = (q.order_by.is_some(), q.limit_clause.is_some());
            let Some((first, (first_db, tname, talias))) = sel.from.first().and_then(|f| {
                db_table_alias(ctx.database, &f.relation).ok().map(|x| (f, x))
            }) else {
                self.acc_type = "CONST".into();
                self.plan.push("ConstantProjection".into());
                return Ok((has_win, has_agg, has_sort, has_lim));
            };
            let unqual = matches!(&first.relation, Tf::Table { name, .. } if name.0.len() == 1);
            self.tbl = tname.clone();
            if let Tf::Table { name: obj_n, .. } = &first.relation
                && let Some(ist) = is_info_schema_name(ctx, obj_n)
            {
                self.acc_type = "SYSTEM".into();
                self.plan.push(format!("InformationSchemaScan({ist})"));
            } else {
                let single = sel.from.len() == 1 && first.joins.is_empty();
                let (star, refs) = collect_select_ref_exprs(sel, q.order_by.as_ref());
                let ual = if !single { collect_unique_table_aliases_from(&sel.from) } else { Default::default() };
                let cte_set: StrSet = ctes.iter().map(|c| lc(c)).collect();
                let mut pend = Vec::new();
                let cbo_opt = if !single && push_joins(&mut pend, &first.joins).is_ok() {
                    plan_cbo_joins(ctx, tx, (&first.relation, &pend, sel.selection.as_ref(), &ual, &cte_set))
                    .await?
                } else { None };
                let unnest_scope = if let Some(cbo) = cbo_opt {
                    let drv = &cbo.nodes[cbo.driving_idx];
                    self.tbl = drv.table_name.clone();
                    let (nd, flt) = (
                        collect_referenced_col_ids(&drv.schema, &refs, star),
                        drv.pushed_filter.as_ref(),
                    );
                    let ch = cbo_ap(ctx, &drv.schema, (None, flt, nd.as_ref())).await;
                    self.set_stats(&ch);
                    let pk_ord = self.record_ap(&drv.schema, &ch.path, nd.as_ref(), flt);
                    self.extra.push("CBO join reorder".into());
                    let mut exp_l: ExpLeft = (
                        drv.scope.clone(),
                        drv.types.clone(),
                        drv.est_rows,
                        Some(drv.schema.clone()),
                        pk_ord,
                    );
                    for step in &cbo.steps {
                        let rn = &cbo.nodes[step.0];
                        let ri = (&*rn.schema, rn.est_rows, (&rn.types[..], &rn.scope), rn.table_name.as_str());
                        self.step_join(ctx, &mut exp_l, (ri, Some(Jk::Inner), step.1.as_ref()));
                    }
                    None
                } else {
                    let mut exp_state: Option<ExpLeft> = None;
                    if unqual && ctes.iter().any(|c| eq_ci(c, &tname)) {
                        self.acc_type = "CTE".into();
                        self.plan.push(format!("CteScan({tname})"));
                    } else if let Some(s) = ctx.table_arc_at(&first_db, &tname, tx).await? {
                        let t_sc = table_scope(&s, talias.as_deref());
                        let nd = collect_referenced_col_ids(&s, &refs, star);
                        let (eff_rel, flt) = (talias.as_deref().unwrap_or(&s.name), sel.selection.as_ref());
                        let ch = cbo_ap(ctx, &s, (Some(eff_rel), flt, nd.as_ref())).await;
                        self.set_stats(&ch);
                        let can_ord = single && !(has_agg || has_win)
                            && sel.having.is_none() && sel.distinct.is_none();
                        let (ap, rev, osat) = if can_ord {
                            let sh = collect_shadowing_aliases(&sel.projection, &t_sc);
                            ordered_ap(&s, &t_sc, ch.path, (order_by_exprs(q.order_by.as_ref()), &sh, has_lim))
                        } else { (ch.path, false, false) };
                        has_sort &= !osat;
                        self.extra.extend(rev.then(|| "Backward index scan".into()));
                        let pk_ord = self.record_ap(&s, &ap, nd.as_ref(), flt);
                        exp_state = Some((t_sc, table_col_types(&s), self.est_rows, Some(s), pk_ord));
                    } else if ctx.view_at(&first_db, &tname, tx).await?.is_some() {
                        (self.sel_type, self.acc_type) = ("VIEW".into(), "VIEW".into());
                        self.plan.push(format!("ViewScan({tname})"));
                    } else { return Err(DbError::TableNotFound(tname)); }
                    for j in &first.joins {
                        if let Ok((jdb, jt, jal)) = db_table_alias(ctx.database, &j.relation) {
                            let (jk, jon) = join_kind_and_on(&j.join_operator);
                            if let Some(rs) = ctx.table_arc_at(&jdb, &jt, tx).await?
                                && let Some(l) = exp_state.as_mut()
                            {
                                let r_est = estimate_filtered_rows_cbo(ctx, &rs, None).await;
                                let (r_sc, r_t) = (table_scope(&rs, jal.as_deref()), table_col_types(&rs));
                                self.step_join(ctx, l, ((&rs, r_est, (&r_t, &r_sc), &jt), jk, jon));
                            } else { exp_state = None; self.push_both(format!("HashJoin({jt})")); }
                        }
                    }
                    exp_state.map(|(sc, _, _, _, _)| sc)
                };
                if let (Some(we), Some(ref fsc)) = (sel.selection.as_ref(), unnest_scope)
                    && expr_has_subquery(we)
                {
                    let (empty, mut wconj) = (CteMap::new(), Vec::new());
                    collect_top_and_conjuncts(we, &mut wconj);
                    for c in wconj {
                        if let Some(sp) = QEnv(ctx, tx, &empty).plan_where_unnest(c, fsc).await {
                            self.push_both(sp.describe().to_string());
                        }
                    }
                }
            }
            self.extra.extend(
                self.used_stats.then(|| format!("Using table stats (est_rows={})", self.est_rows)),
            );
            for (on, p, e) in [
                (sel.selection.is_some(), "Filter", Some("Using where")),
                (has_agg, "HashAggregate", Some("Using temporary")),
                (has_win, "Window", Some("Using window")),
                (has_sort, "Sort", Some("Using filesort")),
                (has_lim, "Limit", None),
            ] {
                if on { self.plan.push(p.into()); self.extra.extend(e.map(String::from)); }
            }
            Ok((has_win, has_agg, has_sort, has_lim))
        }
    }
}
fns! {
    fn from_factors(from: &[Twj]) -> impl Iterator<Item = &Tf> {
        from.iter().flat_map(|t| std::iter::once(&t.relation).chain(t.joins.iter().map(|j| &j.relation)))
    }
    fn is_info_schema_name(ctx: &Ctx<'_>, obj: &ObjectName) -> Option<String> {
        let n = obj.0.len();
        let hit = (n >= 2 && eq_ci(obj.0[n - 2].to_string().trim_matches('`'), "information_schema"))
            || (n == 1 && eq_ci(ctx.database, "information_schema"));
        hit.then(|| object_name_last(obj))
    }
}
afns! {
    async fn table_stats_and_rows(ctx: &Ctx<'_>, s: &Schema) -> (Option<Arc<TableStats>>, u64) {
        let stats = ctx.catalog.get_table_stats(ctx.tid(), s.db_id, s.table_id).await.ok().flatten();
        let rows = stats.as_ref().map_or_else(|| {
                let p = ctx.row_pfx(s.table_id);
                ctx.scoped.approx_range_entries(&p, &pend(&p))
            }, |st| st.row_count,
        );
        (stats, rows.max(1))
    }
    async fn cbo_ap(ctx: &Ctx<'_>, s: &Schema, (rel, flt, nd): ApIn<'_>) -> CboAccessChoice {
        let ((stats, base), ew) = (table_stats_and_rows(ctx, s).await, flt.filter(|f| !expr_has_subquery(f)));
        choose_access_path_cbo(s, rel, ew, stats.as_deref(), base, |i| { covering_map(s, i, nd, ew).is_some() })
    }
}
fns! {
    fn check_exp_se(ctx: &Ctx<'_>, body: &Se, ctes: &StrSet) -> Res<()> {
        match body {
            Se::Select(sel) => {
                for f in from_factors(&sel.from) {
                    match f {
                        Tf::Table { name, .. } if is_info_schema_name(ctx, name).is_none() => {
                            let (db, tn) = resolve_db_and_table(ctx.database, name)?;
                            if !(name.0.len() == 1 && ctes.contains(&lc(&tn))) {
                                ctx.priv_check(&db, Some(&tn), P::Select)?;
                            }
                        }
                        Tf::Derived { subquery, .. } => check_exp_q(ctx, subquery, ctes)?,
                        _ => {}
                    }
                }
                for e in collect_select_ref_exprs(sel, None).1 {
                    if let Cf::Break(er) = visit_expressions(e, |sub| match sub {
                        E::Subquery(sq) | E::Exists { subquery: sq, .. } | E::In {
                            target: InTarget::Subquery(sq),
                            ..
                        } => check_exp_q(ctx, sq, ctes).map_or_else(Cf::Break, Cf::Continue),
                        _ => Cf::Continue(()),
                    }) {
                        return Err(er);
                    }
                }
                Ok(())
            }
            Se::Query(q) => check_exp_q(ctx, q, ctes),
            Se::SetOperation { left, right, .. } => {
                check_exp_se(ctx, left, ctes)?;
                check_exp_se(ctx, right, ctes)
            }
            _ => Ok(()),
        }
    }
    fn check_exp_q(ctx: &Ctx<'_>, q: &Query, outer: &StrSet) -> Res<()> {
        let mut local = outer.clone();
        if let Some(w) = &q.with {
            for cte in &w.cte_tables {
                let cn = lc(&ident_name(&cte.alias.name));
                if w.recursive { local.insert(cn.clone()); }
                check_exp_q(ctx, &cte.query, &local)?;
                local.insert(cn);
            }
        }
        check_exp_se(ctx, &q.body, &local)
    }
}
afns! {
    async fn execute_explain(ctx: &Ctx<'_>, tx: OptTx<'_>, is_json: bool, stmt: Stmt) -> Res<Out> {
        let mut st = ExplainState { sel_type: "SIMPLE".into(), acc_type: "ALL".into(), ..Default::default() };
        let (mut cte_names, mut flags) = (Vec::new(), (false, false, false, false));
        match stmt {
            Stmt::Query(q) => {
                check_exp_q(ctx, &q, &HashSet::new())?;
                if let Some(w) = &q.with {
                    if w.recursive { st.sel_type = "RECURSIVE_CTE".into(); }
                    cte_names = w.cte_tables.iter().map(|c| ident_name(&c.alias.name)).collect();
                    st.plan.push(format!("WithCTE({})", cte_names.join(", ")));
                }
                match &*q.body {
                    Se::Select(sel) => flags = st.plan_select(ctx, tx, (&q, sel, &cte_names)).await?,
                    Se::SetOperation { op, .. } => {
                        st.sel_type = uc(&format!("{op:?}"));
                        st.plan.push(format!("SetOperation({op:?})"));
                    }
                    _ => st.plan.push("Query".into()),
                }
            }
            other => st.plan.push(format!("DirectExecution({other})")),
        }
        let ((has_win, has_agg, has_sort, has_lim), plan_str, extra_str) =
            (flags, st.plan.join(" -> "), st.extra.join("; "));
        if is_json {
            let j = serde_json::json!({
                "query_block": {
                    "select_type": st.sel_type, "table": st.tbl, "access_type": st.acc_type,
                    "possible_keys": st.pkeys, "key": st.used_key, "rows": st.est_rows,
                    "cost": (st.est_cost * 100.0).round() / 100.0, "used_stats": st.used_stats,
                    "plan": plan_str, "ctes": cte_names, "has_window": has_win,
                    "has_aggregate": has_agg, "has_sort": has_sort, "has_limit": has_lim,
                    "pruned_blobs": st.pruned, "extra": extra_str
                }
            });
            let row = vec![vec![D::Jsonb(Jsonb::from_serde_value(&j))]];
            return Ok(simple_rows_out(vec![("EXPLAIN", "JSON")], row, ctx.snapshot_lsn));
        }
        let pk_val = if !st.pkeys.is_empty() { dstr(st.pkeys.join(",")) } else { D::Null };
        let row = vec![
            dstr(plan_str),
            dstr(st.sel_type),
            dstr(st.tbl),
            dstr(st.acc_type),
            pk_val,
            st.used_key.map_or(D::Null, dstr),
            dstr(extra_str),
        ];
        Ok(show_out("Plan:TEXT select_type table type possible_keys key Extra", vec![row], ctx.snapshot_lsn))
    }
}
fn set_expr_references_table(body: &Se, name_lc: &str) -> bool {
    fn factor_refs(f: &Tf, name_lc: &str) -> bool {
        match f {
            Tf::Table { name, .. } => name.0.len() == 1 && eq_ci(&object_name_last(name), name_lc),
            Tf::Derived { subquery, .. } => set_expr_references_table(&subquery.body, name_lc),
            Tf::NestedJoin {
                table_with_joins: t,
                ..
            } => from_factors(std::slice::from_ref(t)).any(|x| factor_refs(x, name_lc)),
            _ => false,
        }
    }
    match body {
        Se::Select(sel) => from_factors(&sel.from).any(|f| factor_refs(f, name_lc)),
        Se::Query(q) => set_expr_references_table(&q.body, name_lc),
        Se::SetOperation { left, right, .. } => {
            set_expr_references_table(left, name_lc) || set_expr_references_table(right, name_lc)
        }
        _ => false,
    }
}
fn flatten_union(body: &Se, out: &mut Vec<(bool, Se)>) {
    match body {
        Se::SetOperation {
            op: SetOperator::Union,
            set_quantifier,
            left,
            right,
        } => {
            let all = matches!(set_quantifier, SetQuantifier::All);
            flatten_union(left, out);
            let n = out.len();
            flatten_union(right, out);
            if let Some(first_r) = out.get_mut(n) {
                first_r.0 &= all;
            }
        }
        Se::Query(q)
            if q.with.is_none()
                && q.order_by.is_none()
                && q.limit_clause.is_none()
                && matches!(
                    &*q.body,
                    Se::SetOperation {
                        op: SetOperator::Union,
                        ..
                    }
                ) =>
        {
            flatten_union(&q.body, out)
        }
        _ => out.push((true, body.clone())),
    }
}
type ColInfo<'a> = (&'a [Coll], &'a [Coerc]);
fn combine_col_info((lc, lco): ColInfo<'_>, (rc, rco): ColInfo<'_>) -> (Vec<Coll>, Vec<Coerc>) {
    let gc = |v: &[Coll], i| v.get(i).copied().unwrap_or(Coll::Utf8mb4Bin);
    let gk = |v: &[Coerc], i| v.get(i).copied().unwrap_or(Coerc::Column);
    lc.iter()
        .enumerate()
        .map(|(i, &c)| combine_collation_info((c, gk(lco, i)), (gc(rc, i), gk(rco, i))))
        .unzip()
}
items! {
    type FinSpec<'a> = (&'a [ColumnMeta], &'a [Coll], Option<&'a OrderBy>, usize, OptU);
}
fns! {
    fn finalize_rows(ctx: &Ctx<'_>, rows: &mut Vec<Row>, (cols, colls, ob, off, lim): FinSpec<'_>) -> Res<()> {
        let (sc, empty) = (scope_from_cols(None, cols, colls), HashMap::new());
        *rows = finish_sel_rows(
            ctx, order_by_exprs(ob), (std::mem::take(rows), None), (&sc, None, &sc, colls, &empty), (false, off, lim),
        )?;
        Ok(())
    }
    fn exec_query<'a>((ctx, mut tx, oc): MutExec<'a>, mut query: Query) -> QFut<'a> {
        Box::pin(async move {
            ensure!(ctx.query_depth < MAX_QUERY_DEPTH, DbError::QueryLimitExceeded("maximum query nesting depth exceeded".into()));
            let next = ctx.deeper();
            let ctx = &next;
            let mut ctes = oc.clone();
            if let Some(ref w) = query.with {
                ensure!(
                    w.cte_tables.len() <= 64,
                    DbError::QueryLimitExceeded("query exceeds maximum number of CTEs (64)".into())
                );
            }
            for (rec, cte) in query.with.take().into_iter()
                .flat_map(|w| w.cte_tables.into_iter().map(move |c| (w.recursive, c)))
            {
                let cn = lc(&ident_name(&cte.alias.name));
                let cali: Vec<_> = cte.alias.columns.iter().map(|c| ident_name(&c.name)).collect();
                let apply_aliases = |cols: &mut [ColumnMeta]| -> Res<()> {
                    let (al, cl) = (cali.len(), cols.len());
                    ensure!(al == 0 || al == cl, sem_err!("CTE '{cn}' alias count ({al}) != column count ({cl})"));
                    cols.iter_mut().zip(&cali).for_each(|(c, a)| c.name = a.clone());
                    Ok(())
                };
                let rec_parts = (rec && set_expr_references_table(&cte.query.body, &cn)).then(|| {
                    let mut flat = Vec::new();
                    flatten_union(&cte.query.body, &mut flat);
                    let first_rec = flat.iter().position(|(_, b)| set_expr_references_table(b, &cn));
                    let last_rec_distinct = first_rec.and_then(|fr| {
                        flat.iter().enumerate().skip(fr).rfind(|(_, (a, _))| !*a).map(|(i, _)| i)
                    });
                    let mut base = Vec::new();
                    let mut rbrs = Vec::new();
                    for (idx, (all, b)) in flat.into_iter().enumerate() {
                        if set_expr_references_table(&b, &cn) {
                            let dedup = last_rec_distinct.is_some_and(|ld| idx <= ld);
                            rbrs.push((dedup, b));
                        } else {
                            let after_ld = last_rec_distinct.is_some_and(|ld| idx > ld);
                            base.push((all, after_ld, b));
                        }
                    }
                    (base, rbrs, last_rec_distinct.is_some())
                }).filter(|(b, r, _)| !b.is_empty() && !r.is_empty());
                let (cols, colls, rows) = if let Some((base, rbrs, has_rec_distinct)) = rec_parts {
                    let (co, cl) = parse_limit_offset(&cte.query)?;
                    let max_need = cl.map(|l| co.saturating_add(l));
                    let mut b_it = base.into_iter();
                    let (_, first_after_ld, first_se) = b_it.next().unwrap();
                    let first = exec_set_expr((ctx, tx.as_deref_mut(), &ctes), first_se, None).await?;
                    let (mut bcols, mut bcolls, mut bcoercs) =
                        (first.out.columns, first.collations, first.coercibilities);
                    apply_aliases(&mut bcols)?;
                    let (mut pre_rows, mut post_rows) = if first_after_ld {
                        (Vec::new(), first.out.rows)
                    } else {
                        (first.out.rows, Vec::new())
                    };
                    for (all, after_ld, bse) in b_it {
                        let b = exec_set_expr((ctx, tx.as_deref_mut(), &ctes), bse, None).await?;
                        let (bl, sl) = (bcols.len(), b.out.columns.len());
                        ensure!(sl == bl, sem_err!("recursive CTE '{cn}' column count mismatch: {bl} vs {sl}"));
                        (bcolls, bcoercs) = combine_col_info((&bcolls, &bcoercs), (&b.collations, &b.coercibilities));
                        if after_ld {
                            for r in b.out.rows { ctx.charge_row(&r)?; post_rows.push(r); }
                        } else {
                            for r in b.out.rows { ctx.charge_row(&r)?; pre_rows.push(r); }
                            if !all { dedup_rows(ctx, &mut pre_rows, &bcolls)?; }
                        }
                    }
                    let (mut seen, mut seen_exact, mut dedup_rows_buf, mut exact) =
                        (HashSet::new(), Vec::<Row>::new(), Vec::<Row>::new(), false);
                    let mut col_flags = vec![0u8; bcolls.len()];
                    let seed_distinct = |pre: &mut Vec<Row>, cols: &[Coll], seen: &mut HashSet<Vec<EqKey>>, seen_exact: &mut Vec<Row>, dedup_buf: &mut Vec<Row>, flags: &mut Vec<u8>, exact: &mut bool| -> Res<()> {
                        seen.clear();
                        seen_exact.clear();
                        dedup_buf.clear();
                        flags.fill(0);
                        *exact = false;
                        for (i, r) in pre.iter().enumerate() {
                            ctx.tick(i)?;
                            if update_exact_col_flags(r, cols, flags) { *exact = true; }
                        }
                        if !has_rec_distinct { return Ok(()); }
                        if *exact {
                            let mut kept = Vec::with_capacity(pre.len());
                            let mut steps = 0usize;
                            for r in std::mem::take(pre) {
                                let mut dup = false;
                                for o in seen_exact.iter() {
                                    steps = steps.wrapping_add(1);
                                    ctx.tick(steps)?;
                                    if rows_eq_col(o, &r, cols) { dup = true; break; }
                                }
                                if !dup {
                                    seen_exact.push(r.clone());
                                    kept.push(r);
                                }
                            }
                            *pre = kept;
                        } else {
                            let mut out = Vec::with_capacity(pre.len());
                            for (i, r) in std::mem::take(pre).into_iter().enumerate() {
                                ctx.tick(i)?;
                                if seen.insert(normalize_row_key(&r, cols)) { out.push(r); }
                            }
                            *pre = out;
                        }
                        dedup_buf.extend(pre.iter().cloned());
                        Ok(())
                    };
                    seed_distinct(&mut pre_rows, &bcolls, &mut seen, &mut seen_exact, &mut dedup_rows_buf, &mut col_flags, &mut exact)?;
                    let mut all_rows = pre_rows.clone();
                    all_rows.extend(post_rows.iter().cloned());
                    let (mut working, mut merged, mut iters) = (all_rows.clone(), false, 0usize);
                    let hit = |n| cte.query.order_by.is_none() && max_need.is_some_and(|m| n >= m);
                    while iters < MAX_RECURSIVE_CTE_ITERS {
                        ctx.check_timeout()?;
                        brk_if!(working.is_empty() || hit(all_rows.len()));
                        let mut sctes = ctes.clone();
                        sctes.insert(cn.clone(), Arc::new((bcols.clone(), bcolls.clone(), working)));
                        let mut steps = Vec::with_capacity(rbrs.len());
                        for (dedup, rse) in &rbrs {
                            let step = exec_set_expr((ctx, tx.as_deref_mut(), &sctes), rse.clone(), None).await?;
                            let (bl, sl) = (bcols.len(), step.out.columns.len());
                            ensure!(sl == bl, sem_err!("recursive CTE '{cn}' column count mismatch: {bl} vs {sl}"));
                            steps.push((*dedup, step));
                        }
                        if !merged {
                            merged = true;
                            let orig = bcolls.clone();
                            for (_, s) in &steps {
                                (bcolls, bcoercs) = combine_col_info((&bcolls, &bcoercs), (&s.collations, &s.coercibilities));
                            }
                            // BUG-80: re-run iteration 0 under fixpoint collations if widened.
                            if bcolls != orig {
                                seed_distinct(&mut pre_rows, &bcolls, &mut seen, &mut seen_exact, &mut dedup_rows_buf, &mut col_flags, &mut exact)?;
                                all_rows = pre_rows.clone();
                                all_rows.extend(post_rows.iter().cloned());
                                working = all_rows.clone();
                                continue;
                            }
                        }
                        iters += 1;
                        let mut next_w = Vec::new();
                        let mut cmp_steps = 0usize;
                        for (dedup, step) in steps {
                            for r in step.out.rows {
                                cmp_steps = cmp_steps.wrapping_add(1);
                                ctx.tick(cmp_steps)?;
                                let is_new = if !dedup {
                                    true
                                } else {
                                    if !exact && update_exact_col_flags(&r, &bcolls, &mut col_flags) {
                                        exact = true;
                                        seen.clear();
                                        seen_exact = dedup_rows_buf.clone();
                                    }
                                    let fresh = if exact {
                                        let mut dup = false;
                                        for o in seen_exact.iter() {
                                            cmp_steps = cmp_steps.wrapping_add(1);
                                            ctx.tick(cmp_steps)?;
                                            if rows_eq_col(o, &r, &bcolls) { dup = true; break; }
                                        }
                                        if !dup { seen_exact.push(r.clone()); }
                                        !dup
                                    } else {
                                        seen.insert(normalize_row_key(&r, &bcolls))
                                    };
                                    if fresh { dedup_rows_buf.push(r.clone()); }
                                    fresh
                                };
                                if is_new {
                                    ctx.charge_row(&r)?;
                                    all_rows.push(r.clone());
                                    next_w.push(r);
                                }
                            }
                        }
                        working = next_w;
                    }
                    let em = format!("recursive CTE '{cn}' exceeded max depth ({MAX_RECURSIVE_CTE_ITERS})");
                    ensure!(working.is_empty() || hit(all_rows.len()), DbError::QueryLimitExceeded(em));
                    finalize_rows(ctx, &mut all_rows, (&bcols, &bcolls, cte.query.order_by.as_ref(), co, cl))?;
                    (bcols, bcolls, all_rows)
                } else {
                    let mut qout = exec_query((ctx, tx.as_deref_mut(), &ctes), *cte.query).await?;
                    apply_aliases(&mut qout.out.columns)?;
                    (qout.out.columns, qout.collations, qout.out.rows)
                };
                ctes.insert(cn, Arc::new((cols, colls, rows)));
            }
            ensure!(query.locks.is_empty() || !tx.as_ref().is_some_and(|t| t.read_only), DbError::ReadOnly);
            let lm = query.locks.first().map(|l| match l.lock_type {
                LockType::Update => Lm::Exclusive, LockType::Share => Lm::Shared,
            });
            let (off, lim) = parse_limit_offset(&query)?;
            match *query.body {
                Se::Select(mut sel) => Box::pin(exec_select((ctx, tx, &ctes), &mut sel, (query.order_by.as_ref(), lm, off, lim))).await,
                other => {
                    let mut q = exec_set_expr((ctx, tx, &ctes), other, lm).await?;
                    finalize_rows(ctx, &mut q.out.rows, (&q.out.columns, &q.collations, query.order_by.as_ref(), off, lim))?;
                    Ok(q)
                }
            }
        })
    }
    fn exec_set_expr<'a>((ctx, mut tx, ctes): MutExec<'a>, body: Se, lm: Option<Lm>) -> QFut<'a> {
        Box::pin(async move {
            match body {
                Se::Select(mut sel) => Box::pin(exec_select((ctx, tx, ctes), &mut sel, (None, lm, 0, None))).await,
                Se::Query(q) => exec_query((ctx, tx, ctes), *q).await,
                Se::SetOperation { op, set_quantifier, left, right } => {
                    ensure!(ctx.query_depth < MAX_QUERY_DEPTH, DbError::QueryLimitExceeded("maximum query nesting depth exceeded".into()));
                    let next = ctx.deeper();
                    let ctx = &next;
                    let mut l = exec_set_expr((ctx, tx.as_deref_mut(), ctes), *left, lm).await?;
                    let r = exec_set_expr((ctx, tx, ctes), *right, lm).await?;
                    let (ll, rl) = (l.out.columns.len(), r.out.columns.len());
                    ensure!(ll == rl, sem_err!("set operation column count mismatch: {ll} vs {rl}"));
                    let is_all = matches!(set_quantifier, SetQuantifier::All);
                    let (ec, eco) = combine_col_info((&l.collations, &l.coercibilities), (&r.collations, &r.coercibilities));
                    match op {
                        SetOperator::Union => {
                            ctx.check_timeout()?;
                            if !r.out.rows.is_empty() {
                                ctx.qos.try_alloc((r.out.rows.len() as u64).saturating_mul(24))?;
                            }
                            l.out.rows.extend(r.out.rows);
                            if !is_all { dedup_rows(ctx, &mut l.out.rows, &ec)?; }
                        }
                        SetOperator::Intersect | SetOperator::Except => {
                            let keep_in = matches!(op, SetOperator::Intersect);
                            let mut kept = Vec::new();
                            if rows_pair_need_exact(&l.out.rows, &r.out.rows, &ec) {
                                let mut used = vec![false; r.out.rows.len()];
                                let mut cmp_steps = 0usize;
                                for (i, row) in l.out.rows.into_iter().enumerate() {
                                    ctx.tick(i)?;
                                    let mut hit = None;
                                    for (j, rr) in r.out.rows.iter().enumerate() {
                                        cmp_steps = cmp_steps.wrapping_add(1);
                                        ctx.tick(cmp_steps)?;
                                        if (!is_all || !used[j]) && rows_eq_col(&row, rr, &ec) {
                                            hit = Some(j);
                                            break;
                                        }
                                    }
                                    if let Some(j) = hit && is_all { used[j] = true; }
                                    if hit.is_some() == keep_in { kept.push(row); }
                                }
                            } else {
                                let mut rc: HashMap<Vec<EqKey>, usize> = HashMap::with_capacity(r.out.rows.len());
                                for (i, row) in r.out.rows.into_iter().enumerate() {
                                    ctx.tick(i)?;
                                    let rb = approx_row_bytes(&row);
                                    let c = rc.entry(normalize_row_key(&row, &ec)).or_insert(0);
                                    if *c == 0 { ctx.charge_mem(rb)?; }
                                    *c += 1;
                                }
                                for (i, row) in l.out.rows.into_iter().enumerate() {
                                    ctx.tick(i)?;
                                    let k = normalize_row_key(&row, &ec);
                                    let ok = if is_all {
                                        rc.get_mut(&k).filter(|c| **c > 0).map_or(!keep_in, |c| { *c -= 1; keep_in })
                                    } else { rc.contains_key(&k) == keep_in };
                                    if ok { kept.push(row); }
                                }
                            }
                            l.out.rows = kept;
                            if !is_all { dedup_rows(ctx, &mut l.out.rows, &ec)?; }
                        }
                        other => return Err(unsup!("set operation {other:?}")),
                    }
                    (l.collations, l.coercibilities) = (ec, eco);
                    Ok(l)
                }
                other => Err(unsup!("query body {other}")),
            }
        })
    }
    fn collect_table_alias_counts(from: &[Twj]) -> AliasMap {
        let mut counts = HashMap::new();
        for f in from_factors(from) {
            let key = match f {
                Tf::Table { name, alias, .. } => alias.as_ref()
                    .map_or_else(|| object_name_last(name), |a| ident_name(&a.name)),
                Tf::Derived { alias: Some(a), .. } => ident_name(&a.name),
                _ => continue,
            };
            *counts.entry(lc(&key)).or_insert(0) += 1;
        }
        counts
    }
    fn collect_select_aliases(sel: &Select) -> StrSet {
        collect_table_alias_counts(&sel.from).into_keys().collect()
    }
    fn collect_unique_table_aliases_from(from: &[Twj]) -> StrSet {
        collect_table_alias_counts(from).into_iter().filter_map(|(k, c)| (c == 1).then_some(k)).collect()
    }
    // BUG-74: advance post-wildcard output column index accurately across `*` and `t.*`.
    fn collect_explicit_alias_map(items: &[Si], scope: &Scope) -> AliasMap {
        let (mut map, mut idx) = (HashMap::new(), 0usize);
        for it in items {
            match it {
                Si::Wildcard(_) => idx += vis_binds(scope, None).count(),
                Si::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(o), _) => {
                    idx += vis_binds(scope, Some(&object_name_last(o))).count();
                }
                _ if select_item_expr(it).is_some() => {
                    if let Some((_, a)) = item_alias(it) { map.entry(lc(&a)).or_insert(idx); }
                    idx += 1;
                }
                _ => {}
            }
        }
        map
    }
    fn collect_shadowing_aliases(items: &[Si], scope: &Scope) -> StrSet {
        items.iter().filter_map(item_alias).filter(|(e, a)| {
                !scope.resolve(None, a).ok().is_some_and(|ci| try_resolve_col(e, scope) == Some(ci))
            }).map(|(_, a)| lc(&a)).collect()
    }
    fn i128_to_sum_datum(sum: i128) -> D {
        match Decimal::try_from_i128_with_scale(sum, 0) {
            Ok(d) => D::Decimal(d),
            Err(_) => D::exact_decimal(bigdecimal::BigDecimal::from(sum)),
        }
    }
    fn and_expr(l: E, r: E) -> E { E::BinaryOp { left: Box::new(l), op: Bo::And, right: Box::new(r) } }
}
type GroupOrd<'a> = (Option<&'a [Obe]>, &'a AliasMap);
type InScope<'a> = &'a mut InSetScope;
impl<'a> QEnv<'a> {
    afns! {
        /// Fast path for O(1) unfiltered single-table index MIN/MAX.
        async fn fast_single_agg(self, sel: &Select, lim: OptU) -> Res<Option<QueryOut>> {
            ret_if!(sel.selection.is_some());
            let Some((schema, alias_name)) = self.0.base_table(self.1, &sel.from[0].relation, self.2).await?
            else { return Ok(None); };
            let scope = table_scope(&schema, alias_name.as_deref());
            let (mut cols, mut ocols, mut ops) = (Vec::new(), Vec::new(), Vec::new());
            for item in &sel.projection {
                let (Some(E::Function(f)), Some(name)) = (select_item_expr(item), select_item_name(item))
                else { return Ok(None); };
                ret_if!(
                    f.over.is_some() || f.filter.is_some()
                        || !matches!(&f.args, FunctionArguments::List(l) if l.args.len() == 1)
                );
                let is_max = match obj_uc(&f.name).as_str() {
                    "MIN" => false,
                    "MAX" => true,
                    _ => return Ok(None),
                };
                let Some(ci) = fn_arg_exprs(&f.args).into_iter()
                    .next().and_then(|ae| try_resolve_col(ae, &scope))
                else { return Ok(None); };
                ret_if!(!is_covering_lossless_col(&schema.columns[ci]));
                ops.push((ci, is_max));
                ocols.push(schema.columns[ci].collation);
                cols.push(col_meta(name, "ANY"));
            }
            ret_if!(ops.is_empty());
            let (max_scan, scan_ts) = (self.0.max_scan(), resolve_scan_ts(self.0, self.1, false));
            let pk0 = (!schema.has_implicit_rowid).then(|| schema.pk_col_indices().first().copied()).flatten();
            let mut row = Vec::with_capacity(ops.len());
            for &(ci, is_max) in &ops {
                check_scan_limit(1, max_scan)?;
                let (pfx, s, e) = if pk0 == Some(ci) {
                    let p = self.0.row_pfx(schema.table_id);
                    let end = pend(&p);
                    (p.clone(), p, end)
                } else if let Some(idx) = schema.indexes.iter().find(|i| {
                    i.state == Is::Ready && matches!(i.kind, Ik::BTree)
                        && unique_btree_null_complete(&schema, i, 1)
                        && i.columns.first().and_then(|c| schema.column_index(c)) == Some(ci)
                }) {
                    let p = encode_index_prefix(self.0.tid(), schema.table_id, idx.index_id);
                    let (lo, hi) = prefixed_range_bounds(&p, &[], &Rb::Excluded(D::Null), &Rb::Unbounded);
                    (p, lo, hi)
                } else { return Ok(None); };
                let kvs = self.0.scan_ord(self.1, (&s, &e), scan_ts, (Some(1), is_max)).await?;
                row.push(match kvs.first() {
                    Some((k, _)) => decode_datum_memcomparable(&k[pfx.len()..])?.0,
                    None => D::Null,
                });
            }
            let rows = if lim != Some(0) { vec![row] } else { Default::default() };
            Ok(Some(QueryOut::new(cols, rows, ocols, vec![Coerc::Column; ops.len()], self.0.snapshot_lsn)))
        }
        async fn plan_where_unnest(self, conjunct: &E, outer_scope: &Scope) -> Option<UnnestSpec> {
            let mut cols_by_ptr: HashMap<usize, StrSet> = HashMap::new();
            let sqs: Vec<&Query> = match conjunct {
                E::Exists { subquery, .. } | E::In {
                    target: InTarget::Subquery(subquery),
                    ..
                } => vec![subquery],
                E::BinaryOp { left, right, .. } => [right.as_ref(), left.as_ref()].into_iter()
                    .filter_map(|s| match s { E::Subquery(sq) => Some(&**sq), _ => None }).collect(),
                _ => Vec::new(),
            };
            let empty = HashMap::new();
            for sq in sqs {
                if let Se::Select(isel) = &*sq.body {
                    let key = (&**isel) as *const Select as usize;
                    cols_by_ptr.insert(key, self.from_cols(&isel.from, &empty, 0).await);
                }
            }
            try_plan_where_unnest(conjunct, outer_scope, &|isel| {
                cols_by_ptr.get(&(isel as *const Select as usize)).cloned().unwrap_or_default()
            })
        }
        async fn filter_rows(self, mut rows: Vec<Row>, pe: &E, scope: &Scope) -> Res<Vec<Row>> {
            use UnnestSpec as Us;
            let apply_plain = |rows: Vec<Row>, expr: &E| -> Res<Vec<Row>> {
                let (fp, mut f) = (CompiledPred::try_compile(expr, scope), Vec::with_capacity(rows.len()));
                for (i, r) in rows.into_iter().enumerate() {
                    self.0.tick(i)?;
                    if eval_opt_pred(fp.as_ref(), Some(expr), &r, scope)? { f.push(r); }
                }
                Ok(f)
            };
            ret_if!(!expr_has_subquery(pe) => apply_plain(rows, pe));
            let (mut conjuncts, mut sq_conjs) = (Vec::new(), Vec::new());
            collect_top_and_conjuncts(pe, &mut conjuncts);
            for c in conjuncts {
                if expr_has_subquery(c) {
                    sq_conjs.push(c);
                } else { rows = apply_plain(rows, c)?; ret_if!(rows.is_empty() => Ok(rows)); }
            }
            ret_if!(sq_conjs.is_empty() || rows.is_empty() => Ok(rows));
            let outer_aliases: StrSet = scope.bindings.iter().filter_map(|b| b.table_alias.as_deref().map(lc))
                .collect();
            let (mut in_sets, mut remaining) = (InSetScope::new(), Vec::new());
            for c in sq_conjs {
                if !expr_has_conditional_subquery(c) {
                    if !self.has_corr_sq(c, &outer_aliases).await {
                        let mat = self.mat_sq(c.clone(), None, &mut in_sets).await?;
                        rows = apply_plain(rows, &mat)?;
                        ret_if!(rows.is_empty() => Ok(rows));
                        continue;
                    }
                    if let Some(spec) = self.plan_where_unnest(c, scope).await {
                        let (inner_q, check_in, corr_eqs) = match &spec {
                            Us::Exists { corr_eqs, inner_query, .. }
                            | Us::ScalarAggCmp { corr_eqs, inner_query, .. } => (inner_query, false, corr_eqs),
                            Us::InSubquery { corr_eqs, inner_query, .. } => (inner_query, true, corr_eqs),
                        };
                        let iq = self.exec_ro(inner_q.clone()).await?;
                        if !has_json_corr_values(&rows, &iq.out.rows, corr_eqs, check_in) {
                            let r = std::mem::take(&mut rows);
                            let res = match spec {
                                Us::Exists {
                                    negated, corr_eqs, ..
                                } => Ok(apply_exists_unnest(
                                    r,
                                    negated,
                                    &corr_eqs,
                                    iq.out.rows,
                                    &iq.collations,
                                    self.0.qos,
                                )?),
                                Us::InSubquery {
                                    negated,
                                    lhs_expr,
                                    corr_eqs,
                                    ..
                                } => apply_in_unnest(
                                    r,
                                    scope,
                                    negated,
                                    &lhs_expr,
                                    &corr_eqs,
                                    iq.out.rows,
                                    &iq.collations,
                                    &iq.coercibilities,
                                    self.0.qos,
                                )?,
                                Us::ScalarAggCmp {
                                    lhs_expr,
                                    op,
                                    kind,
                                    corr_eqs,
                                    subquery_on_left,
                                    ..
                                } => Ok(apply_scalar_agg_cmp_unnest(
                                    r,
                                    scope,
                                    &lhs_expr,
                                    &op,
                                    kind,
                                    subquery_on_left,
                                    &corr_eqs,
                                    iq.out.rows,
                                    &iq.collations,
                                    &iq.coercibilities,
                                    self.0.qos,
                                )?),
                            };
                            match res {
                                Ok(f) => { rows = f; ret_if!(rows.is_empty() => Ok(rows)); continue; }
                                Err(orig) => rows = orig,
                            }
                        }
                    }
                }
                remaining.push(c);
            }
            for rem in remaining {
                let mut f = Vec::with_capacity(rows.len());
                for r in rows {
                    self.0.check_timeout()?;
                    if self.eval_pred(rem, &r, scope).await? { f.push(r); }
                }
                rows = f;
                ret_if!(rows.is_empty() => Ok(rows));
            }
            Ok(rows)
        }
        async fn hoist_uncorr(self, expr: E, oa: &StrSet, in_s: &mut InSetScope) -> Res<E> {
            if expr_has_subquery(&expr) && !expr_has_conditional_subquery(&expr)
                && !Box::pin(self.has_corr_sq(&expr, oa)).await
            { self.mat_sq(expr, None, in_s).await } else { Ok(expr) }
        }
        async fn hoist_win(self, items: &mut [Si], oa: &StrSet, in_s: &mut InSetScope) -> Res<()> {
            for item in items {
                if let Some(e) = select_item_expr_mut(item) && expr_has_window(e) && expr_has_subquery(e)
                { let orig = std::mem::replace(e, null_expr()); *e = self.hoist_uncorr(orig, oa, in_s).await?; }
            }
            Ok(())
        }
    }
}
items! {
    type FinRows = (Vec<Row>, Option<(Vec<Vec<D>>, Vec<Coll>)>);
    type FinCtx<'a> = (&'a Scope, Option<&'a [Row]>, &'a Scope, &'a [Coll], &'a AliasMap);
}
fns! {
    fn expr_all_idents_in_scope(e: &E, sc: &Scope) -> bool {
        let mut ok = true;
        let _ = crate::expr::expr_visit_no_subquery_mut(&mut e.clone(), &mut |sub| {
            match sub {
                E::Identifier(id) if sc.resolve(None, &id.value).is_err() => { ok = false; return Ok(false); }
                E::CompoundIdentifier(ids) if ids.len() >= 2
                    && sc.resolve(Some(&ids[ids.len() - 2].value), &ids[ids.len() - 1].value).is_err() =>
                { ok = false; return Ok(false); }
                _ => {}
            }
            Ok(true)
        });
        ok
    }
    fn finish_sel_rows(ctx: &Ctx<'_>, oe: Option<&[Obe]>, r: FinRows, c: FinCtx<'_>, pg: Page) -> Res<Vec<Row>> {
        let ((mut proj_rows, pre_keys), (fs, from_rows, os, ocols, al), (dist, off, lim)) = (r, c, pg);
        let Some(oe) = oe else {
            if dist { dedup_rows(ctx, &mut proj_rows, ocols)?; }
            apply_offset_limit(&mut proj_rows, off, lim);
            return Ok(proj_rows);
        };
        validate_order_by_positions(oe, os.bindings.len())?;
        let alias_pos = |e: &E| {
            order_pos(e).and_then(|p| p.checked_sub(1))
                .or_else(|| match e { E::Identifier(id) => al.get(&lc(&id.value)).copied(), _ => None })
        };
        let (pre_rows, pre_colls) = match pre_keys {
            Some((ks, kc)) => (Some(ks), Some(kc)),
            None => (None, None),
        };
        let cols_ci: Vec<_> = match pre_colls {
            Some(kc) => kc,
            None => oe.iter().map(|o| {
                if let Some(i) = alias_pos(&o.expr) {
                    return ocols.get(i).copied().unwrap_or(Coll::Utf8mb4Bin);
                }
                if let E::Identifier(id) = &o.expr {
                    if let Ok(ci) = fs.resolve(None, &id.value) {
                        return fs.bindings.get(ci).map_or(Coll::Utf8mb4Bin, |b| b.collation);
                    }
                    if let Some(ci) = os.bindings.iter().position(|b| eq_ci(&b.col_name, &id.value)) {
                        return ocols.get(ci).copied().unwrap_or(Coll::Utf8mb4Bin);
                    }
                }
                if expr_all_idents_in_scope(&o.expr, fs) {
                    expr_collation(&o.expr, fs)
                } else {
                    expr_collation(&o.expr, os)
                }
            }).collect(),
        };
        let cell = |r: &Row, i| Ok(r.get(i).cloned().unwrap_or(D::Null));
        let mut keyed: Vec<(Row, Vec<D>)> = match pre_rows {
            Some(ks) => proj_rows.into_iter().zip(ks).collect(),
            None => proj_rows.into_iter().enumerate().map(|(i, pr)| {
                    ctx.tick(i)?;
                    let fr = from_rows.map_or(&pr, |frs| &frs[i]);
                    let ks = oe.iter().map(|o| {
                            if let Some(pi) = alias_pos(&o.expr) { return cell(&pr, pi); }
                            if let E::Identifier(id) = &o.expr {
                                if let Ok(ci) = fs.resolve(None, &id.value) { return cell(fr, ci); }
                                if let Some(ci) = os.bindings.iter().position(|b| eq_ci(&b.col_name, &id.value))
                                { return cell(&pr, ci); }
                            }
                            eval_expr(&o.expr, fr, fs).or_else(|_| eval_expr(&o.expr, &pr, os))
                        }).collect::<Res<Vec<_>>>()?;
                    ctx.charge_row(&ks)?;
                    Ok((pr, ks))
                }).collect::<Res<Vec<_>>>()?,
        };
        if dist { dedup_by(ctx, &mut keyed, ocols, |(r, _)| r)?; }
        ctx.check_timeout()?;
        let dirs = order_dirs(oe);
        topn_sort(&mut keyed, off, lim, |a, b| { cmp_key_vecs(&a.1, &b.1, &dirs, &cols_ci) });
        let mut out: Vec<Row> = keyed.into_iter().map(|(r, _)| r).collect();
        apply_offset_limit(&mut out, off, lim);
        Ok(out)
    }
}
type SelOpts<'a> = (Option<&'a OrderBy>, Option<Lm>, usize, OptU);
afns! {
    async fn exec_select(m: MutExec<'_>, sel: &mut Select, o: SelOpts<'_>) -> Res<QueryOut> {
        let ((ctx, mut tx, ctes), (ob, lm, off, lim)) = (m, o);
        for (bad, msg) in [
            (sel.qualify.is_some(), "QUALIFY clause is not supported"),
            (sel.top.is_some(), "TOP clause is not supported"),
            (sel.prewhere.is_some(), "PREWHERE clause is not supported"),
            (!sel.named_window.is_empty(), "named WINDOW clause is not supported"),
        ] {
            ensure!(!bad, unsup!("{msg}"));
        }
        let group_exprs = match &sel.group_by {
            GroupByExpr::Expressions(e, mods) if mods.is_empty() => e.clone(),
            GroupByExpr::Expressions(_, mods) => {
                return Err(unsup!("GROUP BY modifiers ({mods:?}) are not supported"));
            }
            GroupByExpr::All(_) => return Err(unsup!("GROUP BY ALL is not supported")),
        };
        let (mut in_sets, oa, mut has_corr_where) = (InSetScope::new(), collect_select_aliases(sel), false);
        let qe = QEnv(ctx, tx.as_deref(), ctes);
        if let Some(mut we) = sel.selection.take() {
            if expr_has_subquery(&we) {
                has_corr_where = expr_has_conditional_subquery(&we) || Box::pin(qe.has_corr_sq(&we, &oa)).await;
                if !has_corr_where { we = qe.mat_sq(we, None, &mut in_sets).await?; }
            }
            sel.selection = Some(we);
        }
        if let Some(mut hv) = sel.having.take() {
            if !expr_contains_agg(&hv) { hv = qe.hoist_uncorr(hv, &oa, &mut in_sets).await?; }
            sel.having = Some(hv);
        }
        let (oe, single_from) = (order_by_exprs(ob), sel.from.len() == 1 && sel.from[0].joins.is_empty());
        let is_agg = !group_exprs.is_empty() || has_aggregate_in_projection(&sel.projection)
            || sel.having.as_ref().is_some_and(expr_contains_agg)
            || oe.is_some_and(|es| es.iter().any(|o| expr_contains_agg(&o.expr)));
        let has_win = projection_has_window(&sel.projection);
        let has_proj_sq = sel.projection.iter().any(|i| select_item_expr(i).is_some_and(expr_has_subquery));
        let fast_ok = is_agg && single_from && lm.is_none() && group_exprs.is_empty()
            && sel.having.is_none() && sel.distinct.is_none()
            && !(has_win || has_corr_where || has_proj_sq) && ob.is_none() && off == 0;
        if fast_ok && let Some(fast) = Box::pin(qe.fast_single_agg(sel, lim)).await? { return Ok(fast); }
        let simple = !(is_agg || has_win || has_corr_where || has_proj_sq
            || sel.having.is_some() || sel.distinct.is_some());
        let (can_push, raw_cap) = (single_from && simple, lim.map(|l| off.saturating_add(l)));
        let early_lim = (can_push && ob.is_none()).then_some(raw_cap).flatten();
        let jlim_ok = sel.from.len() == 1 && !sel.from[0].joins.is_empty() && simple && ob.is_none()
            && lm.is_none() && sel.selection.as_ref().is_none_or(|w| !expr_has_subquery(w));
        let join_lim = jlim_ok.then_some(raw_cap).flatten();
        let order_hint = oe.filter(|_| can_push && lm.is_none()).map(|e| (e, raw_cap));
        let ((mut rows, mut scope, mut col_types), filter_applied, order_sat) = if sel.from.is_empty() {
            ((vec![Vec::new()], Scope::default(), Vec::new()), false, false)
        } else {
            let (star, refs) = collect_select_ref_exprs(sel, ob);
            let fc = FromCtx(ctx, lm, Some((star, &refs)), ctes);
            Box::pin(fc.eval_from(tx.as_deref_mut(), sel, (early_lim, join_lim, order_hint))).await?
        };
        let qe = QEnv(ctx, tx.as_deref(), ctes);
        if !filter_applied && let Some(pe) = sel.selection.as_ref() {
            rows = Box::pin(qe.filter_rows(rows, pe, &scope)).await?;
        }
        if let Some(hv) = sel.having.as_ref() {
            sel.having = Some(resolve_select_aliases(hv, &sel.projection, &scope, is_agg, "HAVING")?);
        }
        if !is_agg && let Some(hv) = sel.having.as_ref() {
            rows = Box::pin(qe.filter_rows(rows, hv, &scope)).await?;
        }
        let rge = match group_exprs.is_empty() {
            true => Vec::new(),
            false => resolve_group_by_exprs(&group_exprs, &sel.projection, &scope)?,
        };
        if is_agg && (!rows.is_empty() || rge.is_empty()) && let Some(hv) = sel.having.take()
        { sel.having = Some(qe.hoist_uncorr(hv, &oa, &mut in_sets).await?); }
        if has_win && !is_agg {
            qe.hoist_win(&mut sel.projection, &oa, &mut in_sets).await?;
            evaluate_windows(&mut sel.projection, &mut rows, &mut scope, &mut col_types, ctx.qos)?;
        }
        let distinct = match &sel.distinct {
            None | Some(Distinct::All) => false,
            Some(Distinct::Distinct) => true,
            Some(o) => return Err(unsup!("SELECT {o:?} is not supported")),
        };
        let eff_ord = (!order_sat).then_some(oe).flatten();
        let (exp_al, page) = (collect_explicit_alias_map(&sel.projection, &scope), (distinct, off, lim));
        let (columns, out_rows, out_colls, out_coercs) = if is_agg && has_win {
            let (mut extra_aggs, mut post_proj, mut agg_sel) =
                (Vec::new(), sel.projection.clone(), sel.clone());
            // BUG-35: Replace window-bearing items with NULL placeholders during aggregation.
            let win_flags: Vec<bool> = post_proj.iter_mut().zip(&mut agg_sel.projection).map(|(pi, ai)| {
                    let w = select_item_expr_mut(pi).is_some_and(|e| {
                        let w = expr_has_window(e);
                        if w { extract_aggs_for_window(e, &mut extra_aggs); }
                        w
                    });
                    if w { *ai = Si::UnnamedExpr(null_expr()); }
                    w
                }).collect();
            let mut eff_ov = oe.map(|x| x.to_vec());
            eff_ov.iter_mut().flatten().for_each(|o| extract_aggs_for_window(&mut o.expr, &mut extra_aggs));
            agg_sel.projection.extend(extra_aggs.into_iter().map(|(n, expr)| Si::ExprWithAlias {
                    expr,
                    alias: Ident::new(n),
                }));
            let (mut grp_exprs, mut grp_col_cis) = (Vec::new(), Vec::new());
            for (gi, ge) in rge.iter().enumerate() {
                if let Some(ge_ci) = try_resolve_col(ge, &scope)
                    && let Some(b) = scope.bindings.get(ge_ci)
                {
                    grp_col_cis.push((ge_ci, b.col_name.clone()));
                    let in_proj = sel.projection.iter().any(|it| match it {
                        Si::UnnamedExpr(pe) => try_resolve_col(pe, &scope) == Some(ge_ci),
                        Si::ExprWithAlias { expr: pe, alias } => {
                            try_resolve_col(pe, &scope) == Some(ge_ci)
                                && eq_ci(&ident_name(alias), &b.col_name)
                        }
                        _ => false,
                    });
                    if !in_proj { agg_sel.projection.push(Si::UnnamedExpr(ge.clone())); }
                } else {
                    let synth = format!("__grp_key_{gi}");
                    agg_sel.projection.push(Si::ExprWithAlias {
                        expr: ge.clone(),
                        alias: Ident::new(&synth),
                    });
                    grp_exprs.push((synth, ge.clone()));
                }
            }
            if !grp_exprs.is_empty() {
                let rewrite_ge = |expr: &mut E| {
                    let _ = expr_visit_no_subquery_mut(expr, &mut |sub| {
                        if let Some((synth, _)) = grp_exprs.iter().find(|(_, ge)| sub == ge) {
                            *sub = E::Identifier(Ident::new(synth));
                            return Ok(false);
                        }
                        Ok(true)
                    });
                };
                for (pi, &w) in post_proj.iter_mut().zip(&win_flags) {
                    if w && let Some(e) = select_item_expr_mut(pi) { rewrite_ge(e); }
                }
                for o in eff_ov.iter_mut().flatten() { rewrite_ge(&mut o.expr); }
            }
            let (c, mut or, mut os, orig_coercs, _) =
                Box::pin(qe.group_agg((&agg_sel, &rge, &rows, &scope), (None, &exp_al))).await?;
            for (i, (&w, it)) in win_flags.iter().zip(&sel.projection).enumerate() {
                if let Si::ExprWithAlias { expr: pe, alias } = it
                    && let Some(sb) = try_resolve_col(pe, &scope).and_then(|ci| scope.bindings.get(ci))
                    && eq_ci(&ident_name(alias), &sb.col_name) && let Some(ob) = os.bindings.get_mut(i)
                    && ob.table_alias.is_none()
                { ob.table_alias = sb.table_alias.clone(); }
                if !w && let Some(cm) = c.get(i) {
                    let synth = format!("__grp_out_{i}");
                    if let Si::ExprWithAlias { expr: pe, alias } = it
                        && grp_col_cis.iter().any(|(gci, gn)| {
                            eq_ci(&ident_name(alias), gn) && try_resolve_col(pe, &scope) != Some(*gci)
                        })
                        && let Some(ob) = os.bindings.get_mut(i)
                    {
                        ob.col_name = synth.clone();
                    } else {
                        let col = os.bindings.get(i).map_or(Coll::Utf8mb4Bin, |b| b.collation);
                        os.bindings.push(col_bind(None, synth.clone(), i, col));
                    }
                    post_proj[i] = Si::ExprWithAlias {
                        expr: E::Identifier(Ident::new(synth)),
                        alias: Ident::new(&cm.name),
                    };
                }
            }
            qe.hoist_win(&mut post_proj, &oa, &mut in_sets).await?;
            let mut pt = vec![Dt::Double; c.len()];
            evaluate_windows(&mut post_proj, &mut or, &mut os, &mut pt, ctx.qos)?;
            let (in_or, pre_or) = if eff_ov.is_some() {
                (Cow::Borrowed(or.as_slice()), Some(or.as_slice()))
            } else { (Cow::Owned(or), None) };
            let (wc, wor, mut wos, mut wcoercs) =
                Box::pin(qe.project(&post_proj, (in_or, &os, &pt), &oa)).await?;
            for (i, b) in wos.bindings.iter_mut().enumerate() {
                if win_flags.get(i) == Some(&false)
                    && let (Some(d), Some(&s)) = (wcoercs.get_mut(i), orig_coercs.get(i))
                { *d = s; }
                if b.table_alias.is_none() {
                    b.table_alias = os.bindings.get(i).and_then(|ob| ob.table_alias.clone());
                }
            }
            let wcols = scope_colls(&wos);
            let res = finish_sel_rows(
                ctx,
                eff_ov.as_deref(),
                (wor, None),
                (&os, pre_or, &wos, &wcols, &exp_al),
                page,
            )?;
            (wc, res, wcols, wcoercs)
        } else if is_agg {
            let (c, or, os, ocoercs, okeys) =
                Box::pin(qe.group_agg((sel, &rge, &rows, &scope), (oe, &exp_al))).await?;
            let ocols = scope_colls(&os);
            let res = finish_sel_rows(
                ctx,
                okeys.as_ref().and(oe),
                (or, okeys),
                (&scope, None, &os, &ocols, &exp_al),
                page,
            )?;
            (c, res, ocols, ocoercs)
        } else {
            let (in_r, pre_r) = if eff_ord.is_some() {
                (Cow::Borrowed(rows.as_slice()), Some(rows.as_slice()))
            } else { (Cow::Owned(rows), None) };
            let (c, pr, os, ocoercs) =
                Box::pin(qe.project(&sel.projection, (in_r, &scope, &col_types), &oa)).await?;
            let ocols = scope_colls(&os);
            let res = finish_sel_rows(ctx, eff_ord, (pr, None), (&scope, pre_r, &os, &ocols, &exp_al), page)?;
            (c, res, ocols, ocoercs)
        };
        Ok(QueryOut::new(columns, out_rows, out_colls, out_coercs, ctx.snapshot_lsn))
    }
}
fns! {
    // BUG-39c: Validate positional ORDER BY integers (0 or > column count is an error, even on empty sets!).
    fn validate_order_by_positions(order_exprs: &[Obe], ncols: usize) -> Res<()> {
        for o in order_exprs {
            if let Some(p) = order_pos(&o.expr) {
                ensure!(p > 0 && p <= ncols, sem_err!("ORDER BY position {p} out of range"));
            }
        }
        Ok(())
    }
    fn rows_pair_need_exact(a: &[Row], b: &[Row], cols: &[Coll]) -> bool {
        let mut flags = vec![0u8; cols.len()];
        for r in a.iter().chain(b.iter()) {
            if update_exact_col_flags(r, cols, &mut flags) { return true; }
        }
        false
    }
    fn rows_eq_col(a: &[D], b: &[D], cols: &[Coll]) -> bool {
        a.len() == b.len() && a.iter().zip(b).enumerate().all(|(i, (x, y))| {
            cmp_datum_collation(x, y, cols.get(i).copied().unwrap_or(Coll::Utf8mb4Bin)) == Ord::Equal
        })
    }
    // BUG-34: Canonical EqKey row normalization.
    fn normalize_row_key(row: &Row, cols: &[Coll]) -> Vec<EqKey> {
        row.iter().enumerate()
            .map(|(i, d)| EqKey::from_datum(d, cols.get(i).copied().unwrap_or(Coll::Utf8mb4Bin))).collect()
    }
    fn dedup_rows(ctx: &Ctx<'_>, rows: &mut Vec<Row>, cols: &[Coll]) -> Res<()> { dedup_by(ctx, rows, cols, |r| r) }
    fn cmp_key_vecs(a: &[D], b: &[D], dirs: &[(bool, Option<bool>)], collations: &[Coll]) -> Ord {
        for (((va, vb), &(asc, nf)), &col) in a.iter().zip(b).zip(dirs).zip(collations) {
            let (an, bn) = (va.is_null(), vb.is_null());
            let o = if an || bn {
                let c = an.cmp(&bn);
                if nf.unwrap_or(asc) { c.reverse() } else { c }
            } else { let c = cmp_datum_sort(va, vb, col); if asc { c } else { c.reverse() } };
            ret_if!(o != Ord::Equal => o);
        }
        Ord::Equal
    }
}
items! {
    fn dedup_by<T>(ctx: &Ctx<'_>, rows: &mut Vec<T>, cols: &[Coll], key: impl Fn(&T) -> &Row) -> Res<()> {
        let mut flags = vec![0u8; cols.len()];
        let mut exact = false;
        for (i, x) in rows.iter().enumerate() {
            ctx.tick(i)?;
            if update_exact_col_flags(key(x), cols, &mut flags) { exact = true; break; }
        }
        let (mut seen, mut out) = (HashSet::with_capacity(if exact { 0 } else { rows.len() }), Vec::with_capacity(rows.len()));
        let mut cmp_steps = 0usize;
        for (i, item) in std::mem::take(rows).into_iter().enumerate() {
            ctx.tick(i)?;
            let r = key(&item);
            let keep = if exact {
                let mut dup = false;
                for o in &out {
                    cmp_steps = cmp_steps.wrapping_add(1);
                    ctx.tick(cmp_steps)?;
                    if rows_eq_col(key(o), r, cols) { dup = true; break; }
                }
                !dup
            } else {
                seen.insert(normalize_row_key(r, cols))
            };
            if keep { ctx.charge_row(r)?; out.push(item); }
        }
        *rows = out;
        Ok(())
    }
    fn topn_sort<T>(v: &mut Vec<T>, off: usize, lim: OptU, cmp: impl Fn(&T, &T) -> Ord) {
        if let Some(lim) = lim {
            let n = off.saturating_add(lim);
            if n == 0 { v.clear(); return; }
            if n < v.len() { v.select_nth_unstable_by(n, &cmp); v.truncate(n); }
        }
        v.sort_by(cmp);
    }
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Jk { Inner, Left, Right, Full }
}
impl Jk {
    fns! {
        fn preserves_left(self) -> bool { matches!(self, Self::Left | Self::Full) }
        fn preserves_right(self) -> bool { matches!(self, Self::Right | Self::Full) }
    }
}
fn join_kind_and_on(op: &Jo) -> (Option<Jk>, Option<&E>) {
    match op {
        Jo::Inner(Jc::On(e)) | Jo::Join(Jc::On(e)) | Jo::CrossJoin(Jc::On(e)) => {
            (Some(Jk::Inner), Some(e))
        }
        Jo::Inner(Jc::None) | Jo::Join(Jc::None) | Jo::CrossJoin(Jc::None) => {
            (Some(Jk::Inner), None)
        }
        Jo::LeftOuter(Jc::On(e)) | Jo::Left(Jc::On(e)) => (Some(Jk::Left), Some(e)),
        Jo::RightOuter(Jc::On(e)) | Jo::Right(Jc::On(e)) => (Some(Jk::Right), Some(e)),
        Jo::FullOuter(Jc::On(e)) => (Some(Jk::Full), Some(e)),
        _ => (None, None),
    }
}
type PendingJoin<'a> = (&'a Tf, Jk, Option<&'a E>);
fns! {
    fn push_joins<'a>(pending: &mut Vec<PendingJoin<'a>>, joins: &'a [Join]) -> Res<()> {
        for j in joins {
            let (Some(k), on) = join_kind_and_on(&j.join_operator) else {
                return Err(unsup!("join type: {:?}", j.join_operator));
            };
            pending.push((&j.relation, k, on));
        }
        Ok(())
    }
    // BUG-72 + R5-Q8: Allowlist strictly non-error-raising expressions for JOIN filter pushdown.
    fn extract_pushed_join_filter(factor: &Tf, sel: Option<&E>, uniq: &StrSet) -> Option<E> {
        use sqlparser::ast::UnaryOperator as Uo;
        let (we, Tf::Table { name, alias, .. }) = (sel?, factor) else { return None; };
        let eff = lc(&alias.as_ref().map_or_else(|| object_name_last(name), |a| ident_name(&a.name)));
        ret_if!(!uniq.contains(&eff) => None);
        let mut conjs = Vec::new();
        collect_top_and_conjuncts(we, &mut conjs);
        conjs.into_iter().filter(|c| {
                ret_if!(expr_has_subquery(c) || !is_deterministic_expr(c) => false);
                let mut has_ref = false;
                visit_expressions(*c, |sub| match sub {
                    E::BinaryOp {
                        op: Bo::And | Bo::Or | Bo::Eq | Bo::NotEq | Bo::Lt | Bo::LtEq
                            | Bo::Gt | Bo::GtEq | Bo::Spaceship,
                        ..
                    }
                    | E::UnaryOp { op: Uo::Not, .. }
                    | E::IsNull(_) | E::IsNotNull(_)
                    | E::IsTrue(_) | E::IsNotTrue(_)
                    | E::IsFalse(_) | E::IsNotFalse(_)
                    | E::Between { .. } | E::In { target: InTarget::List(_), .. }
                    | E::Like { escape_char: None, .. } | E::ILike { escape_char: None, .. }
                    | E::Nested(_) | E::Collate { .. } | E::Value(_) => Cf::Continue(()),
                    E::UnaryOp { op: Uo::Plus | Uo::Minus, expr } if matches!(expr.as_ref(), E::Value(_)) => {
                        Cf::Continue(())
                    }
                    E::CompoundIdentifier(ids) if ids.len() == 2 && eq_ci(&ids[0].value, &eff) => {
                        has_ref = true;
                        Cf::Continue(())
                    }
                    _ => Cf::Break(()),
                }).is_continue() && has_ref
            }).cloned().reduce(and_expr)
    }
}
#[derive(Debug, Clone)]
enum JoinIndexPlan {
    PkPoint(Vec<(usize, usize)>),
    PkPrefix(Vec<(usize, usize)>),
    SecondaryIndex(Idx, Vec<(usize, usize)>),
}
impl JoinIndexPlan {
    fn describe(&self, table: &str) -> String {
        match self {
            Self::PkPoint(_) => format!("PkLookupJoin({table})"),
            Self::PkPrefix(_) => format!("PkPrefixLookupJoin({table})"),
            Self::SecondaryIndex(i, _) => format!("IndexNestedLoopJoin({table} USING {})", i.name),
        }
    }
    fn pairs(&self) -> &[(usize, usize)] {
        match self {
            Self::PkPoint(p) | Self::PkPrefix(p) | Self::SecondaryIndex(_, p) => p,
        }
    }
    fn is_unique(&self) -> bool {
        match self {
            Self::PkPoint(_) => true,
            Self::SecondaryIndex(i, p) => i.is_unique && p.len() == i.columns.len(),
            Self::PkPrefix(_) => false,
        }
    }
}
fns! {
    fn choose_inlj_from_eqs(rs: &Schema, eqs: &[JoinEq<'_>]) -> Option<JoinIndexPlan> {
        let mut eq_by_rcol = HashMap::new();
        for &(ls, rside, col) in eqs {
            // BUG-32: Require exact collation equality when join collation is case-insensitive.
            if let (JoinKeySide::Col(li), JoinKeySide::Col(ri)) = (ls, rside)
                && let Some(rcol) = rs.columns.get(ri) && !matches!(rcol.data_type, Dt::Json | Dt::Blob)
                && (!col.normalizes_keys() || rcol.collation == col)
            { eq_by_rcol.entry(ri).or_insert(li); }
        }
        ret_if!(eq_by_rcol.is_empty() => None);
        let match_pfx = |cols: &[String]| -> Vec<(usize, usize)> {
            cols.iter().map_while(|cn| {
                    rs.column_index(cn).and_then(|ri| Some((*eq_by_rcol.get(&ri)?, ri)))
                }).collect()
        };
        let pk_pairs = if !rs.has_implicit_rowid && !rs.primary_key.is_empty() {
            let p = match_pfx(&rs.primary_key);
            ret_if!(p.len() == rs.primary_key.len() => Some(JoinIndexPlan::PkPoint(p)));
            p
        } else { Vec::new() };
        #[allow(clippy::type_complexity)] let mut best_sec: Option<(Idx, Vec<(usize, usize)>, (usize, usize))> = None;
        for idx in rs.indexes.iter().filter(|i| i.state == Is::Ready && matches!(i.kind, Ik::BTree))
        {
            let pairs = match_pfx(&idx.columns);
            if !pairs.is_empty() && unique_btree_null_complete(rs, idx, pairs.len()) {
                let full_u = idx.is_unique && pairs.len() == idx.columns.len() && !idx.columns.is_empty();
                let score = (usize::from(full_u), pairs.len());
                if best_sec.as_ref().is_none_or(|b| score > b.2) {
                    best_sec = Some((idx.clone(), pairs, score));
                }
            }
        }
        if let Some((idx, pairs, (fu, sl))) = best_sec && (fu == 1 || sl > pk_pairs.len())
        { return Some(JoinIndexPlan::SecondaryIndex(idx, pairs)); }
        (!pk_pairs.is_empty()).then_some(JoinIndexPlan::PkPrefix(pk_pairs))
    }
    fn choose_inlj(rs: &Schema, l: Side<'_>, r: Side<'_>, cs: &Scope, on: &E) -> Option<JoinIndexPlan> {
        let mut sp = (Vec::new(), Vec::new());
        split_join_equi(on, (l, r), cs, &mut sp);
        choose_inlj_from_eqs(rs, &sp.0)
    }
}
items! {
    struct CboNode<'a> {
        factor: &'a Tf,
        table_name: String,
        schema: ArcSchema,
        scope: Scope,
        types: Vec<Dt>,
        pushed_filter: Option<E>,
        est_rows: u64,
    }
    struct CboJoinStep(usize, Option<E>);
    struct CboPlan<'a> { nodes: Vec<CboNode<'a>>, driving_idx: usize, steps: Vec<CboJoinStep> }
}
async fn estimate_filtered_rows_cbo(ctx: &Ctx<'_>, s: &Schema, filter: Option<&E>) -> u64 {
    let (stats, base) = table_stats_and_rows(ctx, s).await;
    match filter {
        Some(f) if !expr_has_subquery(f) => match stats {
            Some(ref st) => ((base as f64) * estimate_filter_selectivity(s, Some(st), None, f))
                .round()
                .max(1.0) as u64,
            None => choose_access_path_cbo(s, None, Some(f), None, base, |_| false).est_rows,
        },
        _ => base,
    }
}
items! {
    type CboIn<'a> = (&'a Tf, &'a [PendingJoin<'a>], Option<&'a E>, &'a StrSet, &'a StrSet);
}
afns! {
    async fn plan_cbo_joins<'a>(cx: &Ctx<'_>, tx: OptTx<'_>, i: CboIn<'a>) -> Res<Option<CboPlan<'a>>> {
        let (ctx, (first_rel, pending, sel, ual, ctes)) = (cx, i);
        ret_if!(pending.is_empty() || pending.len() > 6 || pending.iter().any(|(_, k, _)| *k != Jk::Inner));
        let n = 1 + pending.len();
        let (mut nodes, mut alias_map) = (Vec::with_capacity(n), HashMap::with_capacity(n));
        for (idx, factor) in std::iter::once(first_rel).chain(pending.iter().map(|(r, _, _)| *r)).enumerate()
        {
            let Tf::Table { name, alias, .. } = factor else { return Ok(None); };
            ret_if!(is_info_schema_name(ctx, name).is_some());
            let (eff_db, tn) = resolve_db_and_table(ctx.database, name)?;
            ret_if!(name.0.len() == 1 && ctes.contains(&lc(&tn)));
            let al = alias.as_ref().map(|a| ident_name(&a.name));
            let eff = lc(al.as_deref().unwrap_or(&tn));
            ret_if!(!ual.contains(&eff));
            let Some(schema) = ctx.table_arc_at(&eff_db, &tn, tx).await? else { return Ok(None); };
            ensure!(
                schema.partition.is_none(),
                unsup!("partitioned table '{}' must be queried through a distributed Router", schema.name)
            );
            let pushed_filter = extract_pushed_join_filter(factor, sel, ual);
            let est_rows = estimate_filtered_rows_cbo(ctx, &schema, pushed_filter.as_ref()).await;
            let (scope, types) = (table_scope(&schema, al.as_deref()), table_col_types(&schema));
            alias_map.insert(eff, idx);
            nodes.push(CboNode { factor, table_name: tn, schema, scope, types, pushed_filter, est_rows });
        }
        let mut conjuncts = Vec::new();
        for &(_, _, on_opt) in pending {
            let Some(on_e) = on_opt else { continue };
            ret_if!(expr_has_subquery(on_e));
            let mut parts = Vec::new();
            collect_top_and_conjuncts(on_e, &mut parts);
            for p in parts {
                let mut mask = 0u8;
                let ok = visit_expressions(p, |sub| match sub {
                    E::CompoundIdentifier(ids) => {
                        ret_if!(ids.len() != 2 => Cf::Break(()));
                        let Some(&ti) = alias_map.get(&lc(&ids[0].value)) else { return Cf::Break(()) };
                        ret_if!(nodes[ti].schema.column_index(&ids[1].value).is_none() => Cf::Break(()));
                        mask |= 1u8 << ti;
                        Cf::Continue(())
                    }
                    E::Identifier(id) => {
                        let mut hits = nodes.iter().enumerate().filter(|(_, nd)| nd.schema.column_index(&id.value).is_some());
                        match (hits.next(), hits.next()) {
                            (Some((ti, _)), None) => { mask |= 1u8 << ti; Cf::Continue(()) }
                            _ => Cf::Break(()),
                        }
                    }
                    _ => Cf::Continue(()),
                }).is_continue();
                ret_if!(!ok);
                conjuncts.push((p.clone(), mask));
            }
        }
        let driving_idx = (0..nodes.len()).min_by_key(|&i| (nodes[i].est_rows, i)).unwrap();
        let (mut joined, mut used) = (1u8 << driving_idx, vec![false; conjuncts.len()]);
        let (mut cur_sc, mut cur_ty) = (nodes[driving_idx].scope.clone(), nodes[driving_idx].types.clone());
        let mut steps = Vec::with_capacity(nodes.len() - 1);
        for _ in 1..nodes.len() {
            #[allow(clippy::type_complexity)] let mut best: Option<(usize, Option<E>, Vec<usize>, (u8, u64, usize))> = None;
            for (cand, cn) in nodes.iter().enumerate() {
                cont_if!((joined & (1u8 << cand)) != 0);
                let (nm, mut step_on, mut newly, mut conn) = (joined | (1u8 << cand), None, Vec::new(), false);
                for (ci, (ce, cm)) in conjuncts.iter().enumerate() {
                    if !used[ci] && (*cm & !nm) == 0 {
                        conn |= (*cm & joined) != 0 && (*cm & (1u8 << cand)) != 0;
                        newly.push(ci);
                        step_on = Some(step_on.map_or_else(|| ce.clone(), |acc| and_expr(acc, ce.clone())));
                    }
                }
                let cs = combine_scopes(&cur_sc, &cn.scope, cur_ty.len());
                let (tier, est) = if conn && let Some(ref oe) = step_on && let Some(jp) = choose_inlj(
                        &cn.schema,
                        (&cur_ty, &cur_sc),
                        (&cn.types, &cn.scope),
                        &cs,
                        oe,
                    ) {
                    match jp.is_unique() { true => (0u8, 1u64), false => (1u8, (cn.est_rows / 8).max(2)) }
                } else if conn { (2u8, cn.est_rows) } else { (3u8, 1_000_000 + cn.est_rows) };
                let score = (tier, est, cand);
                if best.as_ref().is_none_or(|b| score < b.3) { best = Some((cand, step_on, newly, score)); }
            }
            let (chosen, step_on, newly, _) = best.unwrap();
            newly.into_iter().for_each(|ci| used[ci] = true);
            joined |= 1u8 << chosen;
            cur_sc = combine_scopes(&cur_sc, &nodes[chosen].scope, cur_ty.len());
            cur_ty.extend(nodes[chosen].types.iter().cloned());
            steps.push(CboJoinStep(chosen, step_on));
        }
        ret_if!(driving_idx == 0 && steps.iter().enumerate().all(|(i, st)| st.0 == i + 1));
        Ok(Some(CboPlan { nodes, driving_idx, steps }))
    }
}
items! {
    type OrderPushHint<'a> = (&'a [Obe], OptU, StrSet);
    type JoinStep<'a> = (&'a Tf, Jk, Option<&'a E>, Option<&'a E>);
    type FromHints<'a> = (OptU, OptU, Option<(&'a [Obe], OptU)>);
    type TwjHints<'a> = (OptU, OptU, Option<OrderPushHint<'a>>);
    type TwjIn<'a> = (&'a Twj, Option<&'a E>, bool, &'a StrSet, TwjHints<'a>);
    type FactorIn<'a> = (&'a Tf, Option<&'a E>, OptU, Option<OrderPushHint<'a>>);
    type FromOut = (Rel, bool, bool);
    #[derive(Clone, Copy)]
    struct FromCtx<'a>(&'a Ctx<'a>, Option<Lm>, Option<(bool, &'a [&'a E])>, &'a CteMap);
}
impl FromCtx<'_> {
    afns! {
        async fn load_r_fast(self, tx: OptMutTx<'_>, sp: JoinStep<'_>, l: &Rel) -> Res<Option<Rel>> {
            let (rel, kind, on_expr, r_pushed) = sp;
            ret_if!(self.1.is_some() || !matches!(kind, Jk::Inner | Jk::Left));
            let Some((rs, alias_name)) = self.0.base_table(tx.as_deref(), rel, self.3).await? else {
                return Ok(None);
            };
            let (l_rows, l_scope, l_types) = l;
            let (r_scope, r_types) = (table_scope(&rs, alias_name.as_deref()), table_col_types(&rs));
            ret_if!(l_rows.is_empty() => Ok(Some((Vec::new(), r_scope, r_types))));
            let Some(on_e) = on_expr.filter(|_| l_rows.len() <= INLJ_MAX_DRIVING_ROWS) else {
                return Ok(None);
            };
            ret_if!(r_pushed.is_some() && matches!(choose_access_path(&rs, r_pushed), Ap::PkPointGet { .. }));
            let cs = combine_scopes(l_scope, &r_scope, l_types.len());
            let Some(plan) = choose_inlj(&rs, (l_types, l_scope), (&r_types, &r_scope), &cs, on_e)
            else { return Ok(None); };
            let (mut seen, mut key_tuples) = (
                HashSet::with_capacity(l_rows.len()),
                Vec::with_capacity(l_rows.len()),
            );
            'lr: for lr in l_rows {
                let mut tup = Vec::with_capacity(plan.pairs().len());
                for &(li, ri) in plan.pairs() {
                    let (lv, rcol) = (&lr[li], &rs.columns[ri]);
                    if lv.is_null() { continue 'lr; }
                    let same = matches!(
                        (&rcol.data_type, lv),
                        (
                            Dt::TinyInt | Dt::SmallInt | Dt::Int | Dt::BigInt
                                | Dt::Decimal { .. } | Dt::Float | Dt::Double,
                            D::Int64(_) | D::Decimal(_) | D::Float64(_)
                        ) | (Dt::Varchar(_) | Dt::Text, D::String(_)) | (Dt::Date, D::Date(_))
                            | (Dt::DateTime | Dt::Timestamp, D::Timestamp(_)) | (Dt::Boolean, D::Bool(_))
                    );
                    ret_if!(!same);
                    // BUG-73: collation-aware exact cast so PAD SPACE trailing spaces match VARCHAR(N).
                    let Some(c) = exact_eq_cast_for_collation(lv, &rcol.data_type, rcol.collation)
                    else { continue 'lr; };
                    tup.push(normalize_datum_for_collation(&c, rcol.collation));
                }
                if seen.insert(tup.clone()) { key_tuples.push(tup); }
            }
            ret_if!(key_tuples.is_empty() => Ok(Some((Vec::new(), r_scope, r_types))));
            let needed = self.2.and_then(|(st, ex)| collect_referenced_col_ids(&rs, ex, st));
            let so = ScanCtx::new(self.0, &rs, (None, needed.as_ref(), &r_scope, r_pushed, None));
            let out_rows = match plan {
                JoinIndexPlan::PkPoint(_) => {
                    so.by_ap(tx, &Ap::PkMultiPointGet { pk_vals_list: key_tuples }, false).await?
                }
                JoinIndexPlan::SecondaryIndex(index, _) => {
                    so.by_ap(tx, &Ap::IndexMultiPointScan { index, prefix_list: key_tuples }, false).await?
                }
                JoinIndexPlan::PkPrefix(_) => {
                    let pfx = self.0.row_pfx(rs.table_id);
                    let ranges = key_tuples.iter()
                        .map(|t| prefixed_range_bounds(&pfx, t, &Rb::Unbounded, &Rb::Unbounded)).collect();
                    so.key_ranges(tx, (&pfx, ranges, None, false)).await?
                }
            };
            Ok(Some((out_rows, r_scope, r_types)))
        }
        async fn join_step(self, mut t: OptMutTx<'_>, sp: JoinStep<'_>, lim: OptU, l: Rel) -> Res<Rel> {
            let r = match Box::pin(self.load_r_fast(t.as_deref_mut(), sp, &l)).await? {
                Some(fast) => fast,
                None => { Box::pin(self.load_factor(t, (sp.0, sp.3, None, None))).await?.0 }
            };
            exec_join(self.0, sp.1, l, r, sp.2, lim)
        }
        async fn eval_twj(self, mut tx: OptMutTx<'_>, inp: TwjIn<'_>) -> Res<FromOut> {
            let (item, sel, single, ual, (early_limit, join_limit, order_hint)) = inp;
            let mut pending = Vec::new();
            push_joins(&mut pending, &item.joins)?;
            let final_jlim = sel.is_none().then_some(join_limit).flatten();
            if !single && self.1.is_none() {
                let cte_keys: StrSet = self.3.keys().cloned().collect();
                if let Some(cbo) = plan_cbo_joins(
                    self.0,
                    tx.as_deref(),
                    (&item.relation, &pending, sel, ual, &cte_keys),
                ).await? {
                    let drv = &cbo.nodes[cbo.driving_idx];
                    let mut l = Box::pin(self.load_factor(
                        tx.as_deref_mut(),
                        (drv.factor, drv.pushed_filter.as_ref(), None, None),
                    )).await?.0;
                    let (mut offs, n_steps) = (vec![0usize; cbo.nodes.len()], cbo.steps.len());
                    for (si, step) in cbo.steps.iter().enumerate() {
                        let rn = &cbo.nodes[step.0];
                        offs[step.0] = l.2.len();
                        let step_lim = (si + 1 == n_steps).then_some(final_jlim).flatten();
                        let spec = (rn.factor, Jk::Inner, step.1.as_ref(), rn.pushed_filter.as_ref());
                        l = self.join_step(tx.as_deref_mut(), spec, step_lim, l).await?;
                    }
                    let (mut orig_b, mut orig_t, mut perm) = (Vec::new(), Vec::new(), Vec::new());
                    for (ti, n) in cbo.nodes.iter().enumerate() {
                        let (base, roff) = (orig_t.len(), offs[ti]);
                        orig_b.extend(n.scope.bindings.iter().cloned().map(|mut b| { b.index += base; b }));
                        perm.extend((0..n.types.len()).map(|c| roff + c));
                        orig_t.extend(n.types.iter().cloned());
                    }
                    let remapped = l.0.into_iter().map(|mut r| {
                                perm.iter().map(|&s| std::mem::replace(&mut r[s], D::Null)).collect()
                            }).collect();
                    return Ok(((remapped, Scope { bindings: orig_b }, orig_t), false, false));
                }
            }
            let last_right = pending.iter().rposition(|(_, k, _)| k.preserves_right());
            let first_pushed = (!single && last_right.is_none())
                .then(|| extract_pushed_join_filter(&item.relation, sel, ual)).flatten();
            let (flt, oh) = match single { true => (sel, order_hint), false => (first_pushed.as_ref(), None) };
            let (mut l, filter_applied, order_sat) =
                Box::pin(self.load_factor(tx.as_deref_mut(), (&item.relation, flt, early_limit, oh))).await?;
            let n_pending = pending.len();
            for (j_idx, (rel, kind, on_expr)) in pending.into_iter().enumerate() {
                let r_pushed = (!kind.preserves_left() && last_right.is_none_or(|lr| lr <= j_idx))
                    .then(|| extract_pushed_join_filter(rel, sel, ual)).flatten();
                let step_lim = (j_idx + 1 == n_pending).then_some(final_jlim).flatten();
                l = self.join_step(
                        tx.as_deref_mut(),
                        (rel, kind, on_expr, r_pushed.as_ref()),
                        step_lim,
                        l,
                    ).await?;
            }
            Ok((l, filter_applied && single, order_sat && single))
        }
        async fn eval_from(self, mut tx: OptMutTx<'_>, sel: &Select, h: FromHints<'_>) -> Res<FromOut> {
            let (early_lim, join_lim, order_hint) = h;
            let (first, single) = (&sel.from[0], sel.from.len() == 1 && sel.from[0].joins.is_empty());
            let ual = if !single { collect_unique_table_aliases_from(&sel.from) } else { Default::default() };
            let oh = if single && let Some((oe, lim)) = order_hint {
                let mut ab = Vec::new();
                if let Tf::Table { name, alias, .. } = &first.relation
                    && let Ok((db, tn)) = resolve_db_and_table(self.0.database, name)
                    && let Ok(Some(s)) = self.0.table_arc_at(&db, &tn, tx.as_deref()).await
                { ab = table_scope(&s, alias.as_ref().map(|a| ident_name(&a.name)).as_deref()).bindings; }
                Some((oe, lim, collect_shadowing_aliases(&sel.projection, &Scope { bindings: ab })))
            } else { None };
            let (mut l, flt_app, osat) = Box::pin(self.eval_twj(
                tx.as_deref_mut(),
                (first, sel.selection.as_ref(), single, &ual, (early_lim, join_lim, oh)),
            )).await?;
            for extra in sel.from.iter().skip(1) {
                let r = Box::pin(self.eval_twj(
                    tx.as_deref_mut(),
                    (extra, sel.selection.as_ref(), false, &ual, (None, None, None)),
                )).await?.0;
                l = exec_join(self.0, Jk::Inner, l, r, None, None)?;
            }
            Ok((l, flt_app && single, osat && single))
        }
        async fn load_factor(self, mut tx: OptMutTx<'_>, inp: FactorIn<'_>) -> Res<FromOut> {
            let (factor, flt, early_lim, oh) = inp;
            let ctx = self.0;
            match factor {
                Tf::Table { name, alias, .. } => {
                    let alias_name = alias.as_ref().map(|a| ident_name(&a.name));
                    if let Some(info_tbl) = is_info_schema_name(ctx, name) {
                        let rel = load_information_schema_table(
                            ctx,
                            tx.as_deref(),
                            &info_tbl,
                            alias_name.as_deref(),
                        ).await?;
                        return Ok((rel, false, false));
                    }
                    let (eff_db, tn) = resolve_db_and_table(ctx.database, name)?;
                    if name.0.len() == 1 && let Some(entry) = self.3.get(&lc(&tn))
                    {
                        let (cols, colls, rows) = entry.as_ref();
                        // R6-Q1: Charge QoS memory and check deadline BEFORE cloning CTE rows.
                        for (i, r) in rows.iter().enumerate() {
                            ctx.tick(i)?;
                            ctx.charge_row(r)?;
                        }
                        let sc = scope_from_cols(Some(alias_name.unwrap_or(tn)), cols, colls);
                        return Ok(((rows.clone(), sc, vec![Dt::Text; cols.len()]), false, false));
                    }
                    let table_opt = if self.1.is_some() {
                        let t = tx.as_deref_mut().filter(|t| !t.read_only).ok_or(DbError::ReadOnly)?;
                        ctx.table_for_dml(&eff_db, &tn, t).await?
                    } else { ctx.table_arc_at(&eff_db, &tn, tx.as_deref()).await? };
                    if let Some(s) = table_opt {
                        ensure!(
                            s.partition.is_none(),
                            unsup!("partitioned table '{}' must be queried through a distributed Router", s.name)
                        );
                        ctx.priv_check(&eff_db, Some(&s.name), P::Select)?;
                        let eff_rel = alias_name.as_deref().unwrap_or(&s.name);
                        let (scope, types) = (table_scope(&s, alias_name.as_deref()), table_col_types(&s));
                        let needed = self.2.and_then(|(st, ex)| collect_referenced_col_ids(&s, ex, st));
                        let filter_applied = flt.is_some_and(|f| !expr_has_subquery(f));
                        let base_ap = cbo_ap(ctx, &s, (Some(eff_rel), flt, needed.as_ref())).await.path;
                        let (ap, rev, osat, eff_lim) = if let Some((oe, lim_cap, ref shadow)) = oh
                            && (flt.is_none() || filter_applied)
                        {
                            let (ca, r, sat) =
                                ordered_ap(&s, &scope, base_ap, (Some(oe), shadow, lim_cap.is_some()));
                            (ca, r, sat, if sat { lim_cap } else { early_lim })
                        } else { (base_ap, false, false, early_lim) };
                        let so = ScanCtx::new(ctx, &s, (self.1, needed.as_ref(), &scope, flt, eff_lim));
                        let rows = Box::pin(so.by_ap(tx, &ap, rev)).await?;
                        return Ok(((rows, scope, types), filter_applied, osat));
                    }
                    if let Some(view) = ctx.view_at(&eff_db, &tn, tx.as_deref()).await? {
                        ctx.priv_check(&eff_db, Some(&view.name), P::Select)?;
                        ensure!(
                            ctx.view_depth < MAX_VIEW_DEPTH,
                            sem_err!("view recursion depth limit ({MAX_VIEW_DEPTH}) exceeded on '{tn}'")
                        );
                        let vq = parse_view_query_cached(&tn, &view.query_sql)?;
                        let (mut vctx, empty) = (ctx.with_db(&eff_db), CteMap::new());
                        vctx.view_depth += 1;
                        let qout = Box::pin(QEnv(&vctx, tx.as_deref(), &empty).exec_ro((*vq).clone())).await?;
                        let (al, cl) = (view.columns.len(), qout.out.columns.len());
                        ensure!(
                            al == 0 || al == cl,
                            sem_err!("view '{}' column list count ({al}) != query column count ({cl})", view.name)
                        );
                        return Ok(finish_sq_factor(qout, Some(alias_name.unwrap_or(tn)), &view.columns));
                    }
                    Err(DbError::TableNotFound(tn))
                }
                Tf::Derived {
                    subquery, alias, ..
                } => {
                    let qout = Box::pin(QEnv(ctx, tx.as_deref(), self.3).exec_ro(*subquery.clone())).await?;
                    let ca: Vec<_> = alias.as_ref()
                        .map(|a| a.columns.iter().map(|c| ident_name(&c.name)).collect()).unwrap_or_default();
                    let (al, cl) = (ca.len(), qout.out.columns.len());
                    ensure!(
                        al == 0 || al == cl,
                        sem_err!("derived table alias column count ({al}) != column count ({cl})")
                    );
                    Ok(finish_sq_factor(qout, alias.as_ref().map(|a| ident_name(&a.name)), &ca))
                }
                other => Err(unsup!("FROM clause: {other}")),
            }
        }
    }
}
items! {
    #[derive(Clone, Copy)]
    enum JoinKeySide<'a> { Col(usize), Expr(&'a E) }
    type JoinEq<'a> = (JoinKeySide<'a>, JoinKeySide<'a>, Coll);
    type SplitOut<'a> = (Vec<JoinEq<'a>>, Vec<&'a E>);
}
fns! {
    fn expr_resolves_only_in(expr: &E, target: &Scope, cs: &Scope) -> bool {
        ret_if!(!is_deterministic_expr(expr) || expr_has_subquery(expr) => false);
        let mut has_ref = false;
        visit_expressions(expr, |sub| {
            let ok = match sub {
                E::CompoundIdentifier(ids) if ids.len() >= 2 => {
                    let (t, c) = (&ids[ids.len() - 2].value, &ids[ids.len() - 1].value);
                    cs.resolve(Some(t), c).is_ok() && target.resolve(Some(t), c).is_ok()
                }
                E::Identifier(id) => {
                    cs.resolve(None, &id.value).is_ok() && target.resolve(None, &id.value).is_ok()
                }
                _ => return Cf::Continue(()),
            };
            if ok { has_ref = true; Cf::Continue(()) } else { Cf::Break(()) }
        }).is_continue() && has_ref
    }
    fn split_join_equi<'a>(e: &'a E, lr: (Side<'_>, Side<'_>), cs: &Scope, out: &mut SplitOut<'a>) {
        let (l, r) = lr;
        match e {
            E::Nested(i) => split_join_equi(i, lr, cs, out),
            E::BinaryOp {
                left,
                op: Bo::And,
                right,
            } => { split_join_equi(left, lr, cs, out); split_join_equi(right, lr, cs, out); }
            E::BinaryOp {
                left,
                op: Bo::Eq,
                right,
            } => {
                let unres = |x: &E| match x {
                    E::Identifier(id) => cs.resolve(None, &id.value).is_err(),
                    E::CompoundIdentifier(ids) if ids.len() >= 2 => cs
                        .resolve(Some(&ids[ids.len() - 2].value), &ids[ids.len() - 1].value)
                        .is_err(),
                    _ => false,
                };
                if unres(left) || unres(right) { out.1.push(e); return; }
                let col = combine_collation_info(expr_collation_info(left, cs), expr_collation_info(right, cs))
                .0;
                if let Some((li, ri)) = try_resolve_col(left, l.1).zip(try_resolve_col(right, r.1))
                    .or_else(|| try_resolve_col(right, l.1).zip(try_resolve_col(left, r.1)))
                {
                    if l.0.get(li) != Some(&Dt::Json) && r.0.get(ri) != Some(&Dt::Json) {
                        out.0.push((JoinKeySide::Col(li), JoinKeySide::Col(ri), col));
                        return;
                    }
                } else if expr_resolves_only_in(left, l.1, cs) && expr_resolves_only_in(right, r.1, cs)
                {
                    out.0.push((JoinKeySide::Expr(left), JoinKeySide::Expr(right), col));
                    return;
                } else if expr_resolves_only_in(right, l.1, cs) && expr_resolves_only_in(left, r.1, cs)
                { out.0.push((JoinKeySide::Expr(right), JoinKeySide::Expr(left), col)); return; }
                out.1.push(e);
            }
            other => out.1.push(other),
        }
    }
}
type JoinKey = Vec<EqKey>;
type SideKeys = (Vec<Option<JoinKey>>, bool, bool);
type KeyExtract<'a> = (&'a [Row], &'a [JoinEq<'a>], bool, &'a Scope, bool);
fns! {
    fn cmp_join_key(a: &[EqKey], b: &[EqKey]) -> Ord {
        a.iter().zip(b).map(|(x, y)| x.cmp_key(y)).find(|&c| c != Ord::Equal)
            .unwrap_or_else(|| a.len().cmp(&b.len()))
    }
    fn extract_join_keys(ctx: &Ctx<'_>, k: KeyExtract<'_>) -> Res<Option<SideKeys>> {
        let (rows, eqs, is_left, scope, has_rest) = k;
        let (mut keys, mut has_bytes, mut has_str) = (Vec::with_capacity(rows.len()), false, false);
        for (ri, r) in rows.iter().enumerate() {
            ctx.tick(ri)?;
            let (mut kv, mut has_null) = (Vec::with_capacity(eqs.len()), false);
            for &(ls, rs, col) in eqs {
                let val_cow = match if is_left { ls } else { rs } {
                    JoinKeySide::Col(ci) => Cow::Borrowed(&r[ci]),
                    JoinKeySide::Expr(e) => match eval_expr(e, r, scope) {
                        Ok(v) => Cow::Owned(v),
                        Err(_) if has_rest || eqs.len() > 1 => return Ok(None),
                        Err(e) => return Err(e),
                    },
                };
                let v = val_cow.as_ref();
                ret_if!(matches!(v, D::Jsonb(_)));
                has_bytes |= matches!(v, D::Bytes(_));
                has_str |= matches!(v, D::String(_) | D::Enum(_, _));
                if v.is_null() { has_null = true; break; }
                kv.push(EqKey::from_datum(v, col));
            }
            keys.push((!has_null).then_some(kv));
        }
        Ok(Some((keys, has_bytes, has_str)))
    }
}
items! {
    type OutRm<'a> = (&'a mut Vec<Row>, &'a mut [bool]);
    type SideSort = (Vec<Option<JoinKey>>, bool);
    #[derive(Clone, Copy)]
    struct JoinCtx<'a>(&'a Ctx<'a>, Jk, (&'a [Row], &'a [Row]), (usize, usize), &'a [&'a E], &'a Scope, OptU);
}
impl JoinCtx<'_> {
    fns! {
        fn hit_lim(self, o: &[Row]) -> bool { self.6.is_some_and(|l| o.len() >= l) }
        fn push_pair(self, out: &mut Vec<Row>, lr: &[D], rr: &[D]) -> Res<bool> {
            let mut c = Vec::with_capacity(self.3.0 + self.3.1);
            c.extend_from_slice(lr);
            c.extend_from_slice(rr);
            for r in self.4 { ret_if!(!eval_predicate(r, &c, self.5)? => Ok(false)); }
            self.0.charge_row(&c)?;
            out.push(c);
            Ok(true)
        }
        fn push_pad(self, out: &mut Vec<Row>, side: &[D], pad_right: bool) -> Res<()> {
            let mut c = Vec::with_capacity(self.3.0 + self.3.1);
            if pad_right {
                c.extend_from_slice(side);
                c.resize(self.3.0 + self.3.1, D::Null);
            } else { c.resize(self.3.0, D::Null); c.extend_from_slice(side); }
            self.0.charge_row(&c)?;
            out.push(c);
            Ok(())
        }
        fn pad_iter(self, out: &mut Vec<Row>, it: impl Iterator<Item = usize>, right: bool) -> Res<()> {
            let rs = if right { self.2.0 } else { self.2.1 };
            for i in it { ret_if!(self.hit_lim(out) => Ok(())); self.push_pad(out, &rs[i], right)?; }
            Ok(())
        }
        fn finish_right(self, out: &mut Vec<Row>, rm: &[bool]) -> Res<()> {
            if self.1.preserves_right() { self.pad_iter(out, (0..self.2.1.len()).filter(|&i| !rm[i]), false)?; }
            Ok(())
        }
        fn probe(self, or: OutRm<'_>, lr: &[D], c: impl Iterator<Item = (usize, usize)>) -> Res<bool> {
            let ((out, rm), mut lm) = (or, false);
            for (step, (ri, mslot)) in c.enumerate() {
                self.0.tick(step)?;
                if self.push_pair(out, lr, &self.2.1[ri])? {
                    lm = true;
                    if self.1.preserves_right() { rm[mslot] = true; }
                    ret_if!(self.hit_lim(out) => Ok(true));
                }
            }
            if !lm && self.1.preserves_left() {
                self.push_pad(out, lr, true)?;
                ret_if!(self.hit_lim(out) => Ok(true));
            }
            Ok(false)
        }
        fn merge_join(self, (lkeys, ls): SideSort, (rkeys, rs): SideSort) -> Res<Vec<Row>> {
            let split_sort = |ks: Vec<Option<JoinKey>>, sorted: bool| {
                let (mut v, mut n) = (Vec::with_capacity(ks.len()), Vec::new());
                for (i, k) in ks.into_iter().enumerate() {
                    match k { Some(k) => v.push((k, i)), None => n.push(i) }
                }
                if !sorted || !v.is_sorted_by(|a, b| cmp_join_key(&a.0, &b.0) != Ord::Greater) {
                    v.sort_by(|a, b| cmp_join_key(&a.0, &b.0));
                }
                (v, n)
            };
            let run_end = |v: &[(JoinKey, usize)], i: usize| {
                let mut e = i + 1;
                while e < v.len() && cmp_join_key(&v[e].0, &v[i].0) == Ord::Equal { e += 1; }
                e
            };
            let ((lv, ln), (rv, rn)) = (split_sort(lkeys, ls), split_sort(rkeys, rs));
            self.0.charge_mem(((lv.len() + rv.len()) as u64) * 48)?;
            let (mut out, mut li, mut ri, mut steps) = (Vec::new(), 0usize, 0usize, 0usize);
            while li < lv.len() && ri < rv.len() {
                ret_if!(self.hit_lim(&out) => Ok(out));
                steps += 1;
                self.0.tick(steps)?;
                match cmp_join_key(&lv[li].0, &rv[ri].0) {
                    Ord::Less => {
                        if self.1.preserves_left() { self.push_pad(&mut out, &self.2.0[lv[li].1], true)?; }
                        li += 1;
                    }
                    Ord::Greater => {
                        if self.1.preserves_right() { self.push_pad(&mut out, &self.2.1[rv[ri].1], false)?; }
                        ri += 1;
                    }
                    Ord::Equal => {
                        let (l_end, r_end) = (run_end(&lv, li), run_end(&rv, ri));
                        let mut rm = vec![false; usize::from(self.1.preserves_right()) * (r_end - ri)];
                        for lp in li..l_end {
                            let cands = (0..r_end - ri).map(|o| (rv[ri + o].1, o));
                            ret_if!(self.probe((&mut out, &mut rm), &self.2.0[lv[lp].1], cands)? => Ok(out));
                        }
                        let unm = rm.iter().enumerate().filter_map(|(o, &m)| (!m).then_some(rv[ri + o].1));
                        self.pad_iter(&mut out, unm, false)?;
                        ret_if!(self.hit_lim(&out) => Ok(out));
                        (li, ri) = (l_end, r_end);
                    }
                }
            }
            if self.1.preserves_left() {
                self.pad_iter(&mut out, lv[li..].iter().map(|&(_, i)| i).chain(ln), true)?;
            }
            if self.1.preserves_right() {
                self.pad_iter(&mut out, rv[ri..].iter().map(|&(_, i)| i).chain(rn), false)?;
            }
            Ok(out)
        }
    }
}
fns! {
    fn exec_join(ctx: &Ctx<'_>, kind: Jk, l: Rel, r: Rel, on: Option<&E>, lim: OptU) -> Res<Rel> {
        let ((lrows, ls, mut ltypes), (rrows, rs, rtypes)) = (l, r);
        let (w, cs) = ((ltypes.len(), rtypes.len()), combine_scopes(&ls, &rs, ltypes.len()));
        let mk_rm = || vec![false; usize::from(kind.preserves_right()) * rrows.len()];
        let mut out_opt = None;
        if lim == Some(0) {
            out_opt = Some(Vec::new());
        } else if lrows.is_empty() || rrows.is_empty() {
            let (jc, mut out) = (JoinCtx(ctx, kind, (&lrows, &rrows), w, &[], &cs, lim), Vec::new());
            if kind.preserves_left() && rrows.is_empty() {
                jc.pad_iter(&mut out, 0..lrows.len(), true)?;
            } else if kind.preserves_right() && lrows.is_empty() {
                jc.pad_iter(&mut out, 0..rrows.len(), false)?;
            }
            out_opt = Some(out);
        } else if let Some(on_e) = on {
            let mut sp = (Vec::new(), Vec::new());
            split_join_equi(on_e, ((&ltypes, &ls), (&rtypes, &rs)), &cs, &mut sp);
            let (eqs, rest) = sp;
            if !eqs.is_empty() && let Some((lkeys, lb, ls_str)) =
                    extract_join_keys(ctx, (&lrows, &eqs, true, &ls, !rest.is_empty()))?
                && let Some((rkeys, rb, rs_str)) =
                    extract_join_keys(ctx, (&rrows, &eqs, false, &rs, !rest.is_empty()))?
                && !((lb && rs_str) || (rb && ls_str))
            {
                let is_sorted = |ks: &[Option<JoinKey>]| {
                    ks.iter().flatten()
                        .is_sorted_by(|a, b| cmp_join_key(a.as_slice(), b.as_slice()) != Ord::Greater)
                };
                let jc = JoinCtx(ctx, kind, (&lrows, &rrows), w, &rest, &cs, lim);
                let phys = choose_physical_join(
                    true,
                    false,
                    false,
                    kind == Jk::Inner,
                    lrows.len() as u64,
                    rrows.len() as u64,
                    lrows.len() >= 16 && is_sorted(&lkeys),
                    rrows.len() >= 16 && is_sorted(&rkeys),
                    false,
                    (ctx.tenant.quota.max_query_memory_bytes / 128).max(64),
                );
                let out = if let PhysicalJoinKind::MergeJoin { left_sorted: lsf, right_sorted: rsf } = phys
                {
                    jc.merge_join((lkeys, lsf), (rkeys, rsf))?
                } else {
                    let build_ht = |keys: Vec<Option<JoinKey>>| -> Res<HashMap<JoinKey, Vec<usize>>> {
                        let mut ht: HashMap<JoinKey, Vec<usize>> = HashMap::with_capacity(keys.len());
                        for (i, k) in keys.into_iter().enumerate() {
                            ctx.tick(i)?;
                            if let Some(k) = k { ctx.charge_mem(64)?; ht.entry(k).or_default().push(i); }
                        }
                        Ok(ht)
                    };
                    let mut out = Vec::new();
                    if kind == Jk::Inner && lrows.len() < rrows.len() {
                        let ht = build_ht(lkeys)?;
                        'probe: for (ridx, k) in rkeys.into_iter().enumerate() {
                            ctx.tick(ridx)?;
                            for (mi, &lidx) in
                                k.and_then(|k| ht.get(&k)).into_iter().flatten().enumerate()
                            {
                                ctx.tick(mi)?;
                                if jc.push_pair(&mut out, &lrows[lidx], &rrows[ridx])? && jc.hit_lim(&out)
                                { break 'probe; }
                            }
                        }
                    } else {
                        let (ht, mut rm) = (build_ht(rkeys)?, mk_rm());
                        for (lidx, k) in lkeys.into_iter().enumerate() {
                            ctx.tick(lidx)?;
                            let cands = k.and_then(|k| ht.get(&k)).into_iter().flatten().map(|&ri| (ri, ri));
                            brk_if!(jc.probe((&mut out, &mut rm), &lrows[lidx], cands)?);
                        }
                        jc.finish_right(&mut out, &rm)?;
                    }
                    out
                };
                out_opt = Some(out);
            }
        }
        let out = match out_opt {
            Some(o) => o,
            None => {
                let on_s = on.as_slice();
                let (jc, mut out, mut rm) = (
                    JoinCtx(ctx, kind, (&lrows, &rrows), w, on_s, &cs, lim),
                    Vec::new(),
                    mk_rm(),
                );
                for (lidx, lr) in lrows.iter().enumerate() {
                    ctx.tick(lidx)?;
                    brk_if!(jc.probe((&mut out, &mut rm), lr, (0..rrows.len()).map(|ri| (ri, ri)))?);
                }
                jc.finish_right(&mut out, &rm)?;
                out
            }
        };
        ltypes.extend(rtypes);
        Ok((out, cs, ltypes))
    }
}
type CovMap = (Vec<OptU>, Vec<OptU>);
fns! {
    fn is_covering_lossless_col(col: &Col) -> bool {
        !col.generated.as_ref().is_some_and(|g| !g.stored) && match &col.data_type {
                Dt::TinyInt | Dt::SmallInt | Dt::Int | Dt::BigInt
                | Dt::UnsignedBigInt | Dt::Boolean | Dt::Date | Dt::DateTime
                | Dt::Timestamp | Dt::TimestampFsp(_) => true,
                Dt::Varchar(_) | Dt::Text => !col.collation.normalizes_keys(),
                _ => false,
            }
    }
    fn covering_map(s: &Schema, idx: &Idx, nd: ColSet<'_>, flt: Option<&E>) -> Option<CovMap> {
        ret_if!(!matches!(idx.kind, Ik::BTree) => None);
        let all_vis = || {
            s.columns.iter().filter(|c| !(s.has_implicit_rowid && c.name == "_rowid")).map(|c| c.col_id)
        };
        let mut req: HashSet<u16> = nd.cloned().unwrap_or_else(|| all_vis().collect());
        if let Some(f) = flt {
            match collect_referenced_col_ids(s, &[f], false) {
                Some(ids) => req.extend(ids),
                None => req.extend(all_vis()),
            }
        }
        let (mut cov, orig_ok) = (HashSet::new(), !idx.is_unique && idx.columns.len() > 1);
        let mut map_cols = |cols: &[String], is_idx: bool| -> Option<Vec<OptU>> {
            cols.iter().map(|cn| {
                    let ci = s.column_index(cn)?;
                    let col = &s.columns[ci];
                    let orig = is_idx && orig_ok
                        && col.collation == Coll::MysqlBin && matches!(col.data_type, Dt::Varchar(_) | Dt::Text)
                        && !col.generated.as_ref().is_some_and(|g| !g.stored);
                    let take = req.contains(&col.col_id) && (is_idx || !cov.contains(&ci))
                        && (is_covering_lossless_col(col) || orig);
                    Some(take.then(|| { cov.insert(ci); ci }))
                }).collect()
        };
        let idx_to_col = map_cols(&idx.columns, true)?;
        // PERF-23: cover PK-less tables by decoding `_rowid` directly from the index key PK suffix.
        let pk_to_col = map_cols(&s.primary_key, false)?;
        req.iter().all(|&cid| {
                s.columns.iter().position(|c| c.col_id == cid).is_some_and(|i| cov.contains(&i))
            }).then_some((idx_to_col, pk_to_col))
    }
    fn decode_cov_row(s: &Schema, idx: &Idx, pl: usize, kv: (&[u8], &[u8]), m: &CovMap) -> Res<Row> {
        let ((k, v), (i2c, p2c), mut row) = (kv, m, vec![D::Null; s.columns.len()]);
        fn fill<'a>(row: &mut [D], mut src: &'a [u8], slots: &[OptU]) -> Res<&'a [u8]> {
            for &slot in slots {
                let (d, next) = decode_datum_memcomparable(src)?;
                src = next;
                if let Some(ci) = slot { row[ci] = d; }
            }
            Ok(src)
        }
        let rem = fill(
            &mut row,
            k.get(pl..).ok_or_else(|| DbError::Corruption("short index key".into()))?,
            i2c,
        )?;
        if !idx.is_unique && idx.columns.len() > 1 {
            let mut orig = v;
            while !orig.is_empty() {
                let err = || DbError::Corruption("short composite index payload".into());
                let (slot, bytes) = orig.split_first_chunk::<4>().ok_or_else(err)?;
                let ci = i2c.get(u32::from_be_bytes(*slot) as usize)
                    .ok_or_else(|| DbError::Corruption("invalid composite index slot".into()))?;
                let (val, next) = decode_datum_memcomparable(bytes)?;
                if let Some(ci) = ci { row[*ci] = val; }
                orig = next;
            }
        }
        if p2c.iter().any(Option::is_some) { fill(&mut row, if idx.is_unique { v } else { rem }, p2c)?; }
        Ok(row)
    }
    fn btree_epk(idx: &Idx, pfx_len: usize, nc: usize, k: &Bytes, v: &Bytes) -> Option<Bytes> {
        ret_if!(idx.is_unique => Some(v.clone()));
        let mut rem = k.get(pfx_len..)?;
        for _ in 0..nc { rem = decode_datum_memcomparable(rem).ok()?.1; }
        Some(k.slice(k.len() - rem.len()..))
    }
    fn access_path_satisfies_order(schema: &Schema, ap: &Ap, order_cols: &[usize]) -> bool {
        let pk_ok = !schema.has_implicit_rowid && !schema.primary_key.is_empty();
        let (key_cols, eq_len) = match ap {
            Ap::PkPointGet { .. } => return true,
            Ap::TableScan if pk_ok => (schema.pk_col_indices(), 0),
            Ap::PkRangeScan { eq_prefix, .. } if pk_ok => (schema.pk_col_indices(), eq_prefix.len()),
            Ap::IndexScan {
                index, eq_prefix, ..
            } if matches!(index.kind, Ik::BTree) => {
                let mut kc: Vec<_> = index.columns.iter().filter_map(|c| schema.column_index(c)).collect();
                ret_if!(kc.len() != index.columns.len() => false);
                if !index.is_unique && !schema.has_implicit_rowid {
                    for pk_i in schema.pk_col_indices() { if !kc.contains(&pk_i) { kc.push(pk_i); } }
                }
                (kc, eq_prefix.len())
            }
            _ => return false,
        };
        let pinned_end = eq_len.min(key_cols.len());
        let (pinned, mut cursor) = (&key_cols[..pinned_end], pinned_end);
        for &oc in order_cols {
            cont_if!(pinned.contains(&oc));
            ret_if!(key_cols.get(cursor) != Some(&oc) => false);
            cursor += 1;
        }
        true
    }
}
type OrdIn<'a> = (Option<&'a [Obe]>, &'a StrSet, bool);
fns! {
    fn ordered_ap(s: &Schema, sc: &Scope, base: Ap, (oe, sh, has_lim): OrdIn<'_>) -> (Ap, bool, bool) {
        let Some(oe) = oe.filter(|oe| !oe.is_empty()) else { return (base, false, false); };
        let asc = !matches!(oe[0].options.sort, Some(OrderBySort::Desc));
        let Some(order_cols) = oe.iter().map(|o| {
                ret_if!((!matches!(o.options.sort, Some(OrderBySort::Desc))) != asc => None);
                ret_if!(matches!(&o.expr, E::Identifier(id) if sh.contains(&lc(&id.value))) => None);
                let ci = try_resolve_col(&o.expr, sc)?;
                let col = s.columns.get(ci)?;
                (!(matches!(col.data_type, Dt::Json | Dt::Enum(_))
                    || explicit_collation_conflicts(&o.expr, col.collation)
                    || (col.nullable && o.options.nulls_first.unwrap_or(asc) != asc))).then_some(ci)
            }).collect::<Option<Vec<_>>>()
        else { return (base, false, false); };
        let reverse = !asc;
        ret_if!(access_path_satisfies_order(s, &base, &order_cols) => (base, reverse, true));
        if has_lim && matches!(base, Ap::TableScan) {
            for idx in s.indexes.iter().filter(|i| {
                i.state == Is::Ready && matches!(i.kind, Ik::BTree) && unique_btree_null_complete(s, i, 0)
            }) {
                let cand = Ap::IndexScan {
                    index: idx.clone(),
                    eq_prefix: Vec::new(),
                    low: Rb::Unbounded,
                    high: Rb::Unbounded,
                };
                ret_if!(access_path_satisfies_order(s, &cand, &order_cols) => (cand, reverse, true));
            }
        }
        (base, false, false)
    }
    fn finish_sq_factor(mut q: QueryOut, al: Option<String>, ca: &[String]) -> FromOut {
        q.out.columns.iter_mut().zip(ca).for_each(|(c, ac)| c.name = ac.clone());
        let sc = scope_from_cols(al, &q.out.columns, &q.collations);
        let n = q.out.columns.len();
        ((q.out.rows, sc, vec![Dt::Text; n]), false, false)
    }
    fn resolve_scan_ts(ctx: &Ctx<'_>, tx: OptTx<'_>, locking_or_dml: bool) -> Lsn {
        match tx {
            Some(t) if locking_or_dml => t.dml_scan_ts(ctx.engine),
            Some(t) => t.effective_read_ts(ctx.engine),
            None => ctx.snapshot_lsn,
        }
    }
}
type KeyRangePlan<'a> = (Bytes, Vec<Kv>, Option<(&'a Idx, usize)>);
fns! {
    fn ap_key_ranges<'a>(ctx: &Ctx<'_>, schema: &Schema, ap: &'a Ap) -> Option<KeyRangePlan<'a>> {
        let rng = |p: &Bytes, ep: &[D], lo, hi| prefixed_range_bounds(p, ep, lo, hi);
        let nc = |i: &Idx| { matches!(i.kind, Ik::BTree).then_some(i.columns.len()).unwrap_or(1) };
        let ipfx = |i: &Idx| encode_index_prefix(ctx.tid(), schema.table_id, i.index_id);
        match ap {
            Ap::TableScan => {
                let p = ctx.row_pfx(schema.table_id);
                let e = pend(&p);
                Some((p.clone(), vec![(p, e)], None))
            }
            Ap::PkRangeScan {
                eq_prefix,
                low,
                high,
            } => {
                let p = ctx.row_pfx(schema.table_id);
                Some((p.clone(), vec![rng(&p, eq_prefix, low, high)], None))
            }
            Ap::IndexScan {
                index,
                eq_prefix,
                low,
                high,
            } => {
                let p = ipfx(index);
                Some((p.clone(), vec![rng(&p, eq_prefix, low, high)], Some((index, nc(index)))))
            }
            Ap::IndexMultiPointScan { index, prefix_list } => {
                let (p, u) = (ipfx(index), &Rb::Unbounded);
                let rs = prefix_list.iter().map(|ep| rng(&p, ep, u, u)).collect();
                Some((p, rs, Some((index, nc(index)))))
            }
            _ => None,
        }
    }
}
items! {
    type ScanSpec<'a> = (Option<Lm>, ColSet<'a>, &'a Scope, Option<&'a E>, OptU);
    type LockKv<'a> = (&'a Bytes, &'a [u8], &'a Bytes, Lm, Option<&'a [bool]>, Lsn);
    type RangeIn<'a> = (&'a Bytes, Vec<Kv>, Option<(&'a Idx, usize)>, bool);
    #[derive(Clone, Copy)]
    struct ScanCtx<'a>(&'a Ctx<'a>, &'a Schema, Option<Lm>, ColSet<'a>, &'a Scope, Option<&'a E>, OptU);
}
impl<'a> ScanCtx<'a> {
    fns! {
        fn new(ctx: &'a Ctx<'a>, s: &'a Schema, (lm, nd, sc, flt, lim): ScanSpec<'a>) -> Self {
            Self(ctx, s, lm, nd, sc, flt.filter(|f| !expr_has_subquery(f)), lim)
        }
        fn push(self, rows: &mut Vec<Row>, r: Row) -> Res<bool> {
            self.0.charge_row(&r)?;
            rows.push(r);
            Ok(self.6.is_some_and(|l| rows.len() >= l))
        }
    }
    afns! {
        async fn lock_verify(self, t: &mut Tx, kv: LockKv<'_>) -> Res<Option<Row>> {
            let (rk, epk, cv, lm, mask, ts) = kv;
            if let Some(we) = self.5 {
                let d = (self.1, epk, cv, mask);
                let pre = self.0.dec_mask(Some(&*t), d, BlobReadMode::At(ts)).await?;
                ret_if!(!eval_predicate(we, &pre, self.4)?);
            }
            let (lv_opt, newly) = self.0.lock_get_prov(t, rk.clone(), lm).await?;
            if let Some(lv) = lv_opt {
                let r = self.0.dec_mask(Some(&*t), (self.1, epk, &lv, mask), true).await?;
                if self.5.map_or(Ok(true), |we| eval_predicate(we, &r, self.4))? { return Ok(Some(r)); }
            }
            if newly { t.unlock_provisional(self.0.lock_mgr, rk); }
            Ok(None)
        }
        async fn key_ranges(self, mut tx: OptMutTx<'_>, r: RangeIn<'_>) -> Res<Vec<Row>> {
            let ((pfx, ranges, sec, rev), (cx, s, cur)) = (r, (self.0, self.1, self.2.is_some()));
            let (max_s, ts) = (cx.max_scan(), resolve_scan_ts(cx, tx.as_deref(), cur));
            let (fp, mask) = (self.5.and_then(|w| CompiledPred::try_compile(w, self.4)), col_mask(s, self.3));
            let cov = sec.and_then(|(idx, _)| covering_map(s, idx, self.3, self.5));
            let (mut rows, mut scanned, pl) = (Vec::new(), 0usize, pfx.len());
            for (mut lo, mut hi) in ranges {
                let mut page = if cur { 1024 } else { self.6.map_or(1024, |n| n.clamp(1, 256)) };
                loop {
                    let cap = page.min(max_s.saturating_sub(scanned).saturating_add(1));
                    let kvs = cx.scan_ord(tx.as_deref(), (&lo, &hi), ts, (Some(cap), rev)).await?;
                    for (k, v) in &kvs {
                        scanned += 1;
                        cx.check_scan(scanned, max_s)?;
                        let r_opt = if let Some((idx, nc)) = sec {
                            if let Some(cmap) = cov.as_ref() {
                                Some(decode_cov_row(s, idx, pl, (k, v), cmap)?)
                            } else if let Some(epk) = btree_epk(idx, pl, nc, k, v) && let Some(rv) = cx
                                    .get_snap(tx.as_deref(), &cx.row_key(s.table_id, &epk)).await? {
                                Some(cx.dec_mask(tx.as_deref(), (s, &epk, &rv, mask.as_deref()), false).await?)
                            } else { None }
                        } else if let (Some(lm), Some(t)) = (self.2, tx.as_deref_mut()) {
                            self.lock_verify(t, (k, &k[pl..], v, lm, mask.as_deref(), ts)).await?
                        } else {
                            let d = (s, &k[pl..], v, mask.as_deref());
                            Some(cx.dec_mask(tx.as_deref(), d, BlobReadMode::At(ts)).await?)
                        };
                        if let Some(r) = r_opt && (cur || eval_opt_pred(fp.as_ref(), self.5, &r, self.4)?)
                        { ret_if!(self.push(&mut rows, r)? => Ok(rows)); }
                    }
                    brk_if!(kvs.len() < cap);
                    let last = &kvs.last().unwrap().0;
                    if rev {
                        hi = last.clone();
                    } else { let mut next = last.to_vec(); next.push(0); lo = Bytes::from(next); }
                    page = page.saturating_mul(4).clamp(16, 1024);
                }
            }
            Ok(rows)
        }
        async fn by_ap(self, mut tx: OptMutTx<'_>, ap: &Ap, reverse: bool) -> Res<Vec<Row>> {
            ret_if!(self.6 == Some(0) => Ok(Vec::new()));
            ensure!(self.2.is_none() || tx.as_deref().is_some_and(|t| !t.read_only), DbError::ReadOnly);
            let (cx, s, cur, max_s) = (self.0, self.1, self.2.is_some(), self.0.max_scan());
            let rev = !matches!(ap, Ap::IndexMultiPointScan { .. }) && reverse;
            if let Some((pfx, ranges, sec)) = ap_key_ranges(cx, s, ap) && (sec.is_none() || !cur) {
                return self.key_ranges(tx, (&pfx, ranges, sec, rev)).await;
            }
            let ts = resolve_scan_ts(cx, tx.as_deref(), cur);
            let (fp, mask) = (self.5.and_then(|w| CompiledPred::try_compile(w, self.4)), col_mask(s, self.3));
            let (pks, count_scan) = match ap {
                Ap::PkMultiPointGet { pk_vals_list } if !cur =>
                    (pk_vals_list.iter().map(|v| encode_pk_suffix(v)).collect::<Vec<_>>(), true),
                _ => (cx.scan_pks(tx.as_deref(), s, ap, (ts, self.5.is_none().then_some(self.6).flatten()), rev).await?, false),
            };
            let mut rows = Vec::with_capacity(self.6.unwrap_or(pks.len()).min(pks.len()));
            for (i, epk) in pks.into_iter().enumerate() {
                if count_scan { cx.check_scan(i + 1, max_s)?; } else { cx.tick(i)?; }
                let rk = cx.row_key(s.table_id, &epk);
                let r_opt = if let (Some(lm), Some(t)) = (self.2, tx.as_deref_mut()) {
                    match t.get_at(cx.scoped, &rk, ts).await? {
                        Some(cv) => { self.lock_verify(t, (&rk, &epk, &cv, lm, mask.as_deref(), ts)).await? }
                        None => None,
                    }
                } else if let Some(rv) = cx.get_snap(tx.as_deref(), &rk).await? {
                    let r = cx.dec_mask(tx.as_deref(), (s, &epk, &rv, mask.as_deref()), false).await?;
                    eval_opt_pred(fp.as_ref(), self.5, &r, self.4)?.then_some(r)
                } else { None };
                if let Some(r) = r_opt { ret_if!(self.push(&mut rows, r)? => Ok(rows)); }
            }
            Ok(rows)
        }
    }
}
impl<'a> ExecCtx<'a> {
    afns! {
        async fn scan_pks(&self, t: OptTx<'_>, s: &Schema, a: &Ap, o: (Lsn, OptU), rev: bool) -> Res<Vec<Bytes>> {
            use InvertedPred as Ip;
            let ((ts, lim), tid, tbl, max_s) = (o, self.tid(), s.table_id, self.max_scan());
            if let Some((pfx, mut ranges, sec)) = ap_key_ranges(self, s, a) {
                if rev { ranges.reverse(); }
                let (mut pks, mut total, pl) = (Vec::new(), 0usize, pfx.len());
                for (mut lo, mut hi) in ranges {
                    loop {
                        self.check_timeout()?;
                        let cap = 1024usize.min(max_s.saturating_sub(total).saturating_add(1));
                        let kvs = self.scan_ord(t, (&lo, &hi), ts, (Some(cap), rev)).await?;
                        total += kvs.len();
                        check_scan_limit(total, max_s)?;
                        let last = (kvs.len() >= cap).then(|| kvs.last().unwrap().0.clone());
                        match sec {
                            Some((i, nc)) => pks.extend(kvs.into_iter().filter_map(|(k, v)| btree_epk(i, pl, nc, &k, &v))),
                            None => pks.extend(kvs.into_iter().map(|(k, _)| k.slice(pl..))),
                        }
                        let Some(lk) = last else { break };
                        if rev { hi = lk; } else { lo = Bytes::from([&lk[..], &[0u8]].concat()); }
                    }
                }
                return Ok(pks);
            }
            let inv_pk = |k: &Bytes| { extract_pk_from_inverted_key(k).ok().map(|pk| k.slice_ref(pk)) };
            let jrng = |p: &[u8], lo: &Rb<Jv>, hi: &Rb<Jv>| range_bounds(p, (lo, hi), |b, v| encode_canonical_json_val(v, b));
            match a {
                Ap::PkPointGet { pk_vals } => Ok(vec![encode_pk_suffix(pk_vals)]),
                Ap::PkMultiPointGet { pk_vals_list } => {
                    check_scan_limit(pk_vals_list.len(), max_s)?;
                    Ok(pk_vals_list.iter().map(|v| encode_pk_suffix(v)).collect())
                }
                Ap::MultiValuedIndexScan { index, low, high } => {
                    let (lo, hi) = jrng(&encode_inverted_path_prefix(tid, tbl, index.index_id, 0), low, high);
                    let kvs = self.scan_ord(t, (&lo, &hi), ts, (Some(max_s.saturating_add(1)), false)).await?;
                    check_scan_limit(kvs.len(), max_s)?;
                    let set: BTreeSet<_> = kvs.into_iter().filter_map(|(k, _)| inv_pk(&k)).collect();
                    Ok(set.into_iter().collect())
                }
                Ap::InvertedIndexScan { index, preds } => {
                    let mut ordered: Vec<&Ip> = preds.iter().collect();
                    ordered.sort_by_key(|p| usize::from(!matches!(p, Ip::Eq { .. })));
                    let (mut cur, as_of, iid) = (None::<Vec<Bytes>>, self.catalog_as_of(), index.index_id);
                    for pred in ordered {
                        let (path, also_wc) = match pred {
                            Ip::Eq { norm_path, also_array_wildcard, .. } | Ip::Range {
                                norm_path,
                                also_array_wildcard,
                                ..
                            } => (norm_path, *also_array_wildcard),
                        };
                        let wc = also_wc.then(|| format!("{path}[*]"));
                        let mut pids = Vec::with_capacity(2);
                        for p in std::iter::once(path.as_str()).chain(wc.as_deref()) {
                            pids.extend(self.catalog.lookup_path_id_at(tid, tbl, iid, p, t, as_of).await?);
                        }
                        ret_if!(pids.is_empty() => Ok(Vec::new()));
                        let (mut multi, mut is_eq, mut ppks) = (pids.len() > 1, true, Vec::new());
                        for pid in pids {
                            let eq_s = |v: &Jv| {
                                let p = encode_inverted_val_prefix(tid, tbl, iid, pid, v);
                                let e = pend(&p);
                                (p, e, true)
                            };
                            let mut scans = Vec::with_capacity(3);
                            match pred {
                                Ip::Eq { val, .. } => {
                                    scans.push(eq_s(val));
                                    if let Jv::Bool(b) = val { scans.push(eq_s(&Jv::from_i64(i64::from(*b)))); }
                                    else if *val == Jv::from_i64(0) { scans.push(eq_s(&Jv::Bool(false))); }
                                    else if *val == Jv::from_i64(1) { scans.push(eq_s(&Jv::Bool(true))); }
                                }
                                Ip::Range { low, high, .. } => {
                                    let nhi = match high {
                                        Rb::Included(Jv::Bool(v)) => Rb::Included(Jv::from_i64(i64::from(*v))),
                                        Rb::Excluded(Jv::Bool(v)) => Rb::Excluded(Jv::from_i64(i64::from(*v))),
                                        o => o.clone(),
                                    };
                                    let (a, b) = jrng(&encode_inverted_path_prefix(tid, tbl, iid, pid), low, &nhi);
                                    if matches!(low, Rb::Included(Jv::Number(_)) | Rb::Excluded(Jv::Number(_))) {
                                        for bv in [false, true] {
                                            let nv = Jv::from_i64(i64::from(bv));
                                            let ok_l = match low { Rb::Included(l) => nv >= *l, Rb::Excluded(l) => nv > *l, _ => false };
                                            let ok_h = match &nhi { Rb::Unbounded => true, Rb::Included(h) => nv <= *h, Rb::Excluded(h) => nv < *h };
                                            if ok_l && ok_h { scans.push(eq_s(&Jv::Bool(bv))); }
                                        }
                                    }
                                    scans.push((a, b, false));
                                }
                            }
                            multi |= scans.len() > 1;
                            for (lo, hi, eq_f) in scans {
                                is_eq &= eq_f;
                                // Item 5: push early_limit down for single exact pure-object Eq predicate.
                                let push_l = preds.len() == 1 && !multi && eq_f && !path.contains("[*]");
                                let cap = push_l.then_some(lim)
                                    .flatten().map_or(max_s.saturating_sub(ppks.len()).saturating_add(1), |l| {
                                        l.min(max_s.saturating_add(1))
                                    });
                                let kvs = self.scan_ord(t, (&lo, &hi), ts, (Some(cap), false)).await?;
                                check_scan_limit(ppks.len() + kvs.len(), max_s)?;
                                let ll = lo.len();
                                ppks.extend(kvs.into_iter().filter_map(|(k, _)| {
                                    (eq_f && k.len() >= ll).then(|| k.slice(ll..)).or_else(|| inv_pk(&k))
                                }));
                            }
                        }
                        if let Some(prev) = cur.as_mut() {
                            let set: HashSet<Bytes> = ppks.into_iter().collect();
                            prev.retain(|pk| set.contains(pk));
                        } else { if !is_eq || multi { ppks.sort(); ppks.dedup(); } cur = Some(ppks); }
                        ret_if!(cur.as_ref().is_some_and(Vec::is_empty) => Ok(Vec::new()));
                    }
                    Ok(cur.unwrap_or_default())
                }
                _ => unreachable!(),
            }
        }
    }
}
fn prefixed_range_bounds(base: &[u8], eq: &[D], lo: &Rb<D>, hi: &Rb<D>) -> Kv {
    let mut pfx = BytesMut::with_capacity(base.len() + eq.len() * 12);
    pfx.extend_from_slice(base);
    eq.iter()
        .for_each(|v| encode_datum_memcomparable(v, &mut pfx));
    range_bounds(&pfx, (lo, hi), |b, d| encode_datum_memcomparable(d, b))
}
items! {
    fn range_bounds<T>(pfx: &[u8], (lo, hi): (&Rb<T>, &Rb<T>), f: impl Fn(&mut BytesMut, &T)) -> Kv {
        let enc_buf = |v: &T| { let mut b = BytesMut::from(pfx); f(&mut b, v); b };
        let end_or = |b: &BytesMut| prefix_end(b).unwrap_or_else(|| pend(pfx));
        let start = match lo {
            Rb::Unbounded => Bytes::copy_from_slice(pfx),
            Rb::Included(v) => enc_buf(v).freeze(),
            Rb::Excluded(v) => end_or(&enc_buf(v)),
        };
        let end = match hi {
            Rb::Unbounded => pend(pfx),
            Rb::Included(v) => end_or(&enc_buf(v)),
            Rb::Excluded(v) => enc_buf(v).freeze(),
        };
        (start, end)
    }
}
fns! {
    fn order_pos(e: &E) -> OptU {
        match e {
            E::Value(vw) => match &vw.value { Value::Number(n, _) => n.parse::<usize>().ok(), _ => None },
            _ => None,
        }
    }
    fn vis_binds<'a>(sc: &'a Scope, q: Option<&'a str>) -> impl Iterator<Item = &'a ColumnBinding> {
        sc.bindings.iter().filter(move |b| {
            b.col_name != "_rowid" && !b.col_name.starts_with("__win_")
                && q.is_none_or(|t| b.table_alias.as_deref().is_some_and(|a| eq_ci(a, t)))
        })
    }
}
items! {
    type ProjIn<'a> = (Cow<'a, [Row]>, &'a Scope, &'a [Dt]);
    type ProjOut = (Vec<ColumnMeta>, Vec<Row>, Scope, Vec<Coerc>);
    type AggIn<'a> = (&'a Select, &'a [E], &'a [Row], &'a Scope);
    type GroupOut = (Vec<ColumnMeta>, Vec<Row>, Scope, Vec<Coerc>, Option<(Vec<Vec<D>>, Vec<Coll>)>);
    type OuterRef<'a> = (&'a [D], &'a Scope);
    type AliasMap = HashMap<String, usize>;
    impl<'a> QEnv<'a> {
        async fn eval_mat(self, e: &E, r: &[D], s: &Scope) -> Res<D> {
            self.0.eval_mat(self.1, e, r, s, self.2).await
        }
        async fn eval_pred(self, e: &E, r: &[D], s: &Scope) -> Res<bool> {
            self.0.eval_pred(self.1, e, r, s, self.2).await
        }
        async fn project(self, items: &[Si], (mut rows, sc, ts): ProjIn<'_>, oa: &StrSet) -> Res<ProjOut> {
            use ScalarAggKind as Sak;
            use ScalarProjKind as Spk;
            enum Spec {
                Col(usize),
                Expr(Box<E>),
                Unn(Vec<CorrEq>, Vec<Coll>, HashMap<Vec<EqKey>, Option<D>>, D),
            }
            let (mut cols, mut specs, mut ob, mut coercs) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
            for item in items {
                match item {
                    Si::Wildcard(_)
                    | Si::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(_), _) => {
                        let q = match item {
                            Si::QualifiedWildcard(
                                SelectItemQualifiedWildcardKind::ObjectName(o),
                                _,
                            ) => Some(object_name_last(o)),
                            _ => None,
                        };
                        for b in vis_binds(sc, q.as_deref()) {
                            ob.push(ColumnBinding { index: cols.len(), ..b.clone() });
                            coercs.push(Coerc::Column);
                            let dt = ts.get(b.index).map_or_else(|| "VARCHAR".into(), ToString::to_string);
                            cols.push(col_meta(&b.col_name, dt));
                            specs.push(Spec::Col(b.index));
                        }
                    }
                    _ if select_item_expr(item).is_some() => {
                        let (e, n) = (select_item_expr(item).unwrap(), select_item_name(item).unwrap());
                        let ((col, coerc), ci) = (expr_collation_info(e, sc), try_resolve_col(e, sc));
                        ob.push(col_bind(None, n.clone(), cols.len(), col));
                        coercs.push(coerc);
                        let dt = ci.and_then(|k| ts.get(k)).map_or("ANY".into(), ToString::to_string);
                        cols.push(col_meta(n, dt));
                        specs.push(match ci {
                            Some(k) if !matches!(item, Si::ExprWithAliases { .. }) => Spec::Col(k),
                            _ => Spec::Expr(Box::new(e.clone())),
                        });
                    }
                    _ => return Err(unsup!("projection item")),
                }
            }
            if let Cow::Owned(mut owned) = rows {
                let direct: Option<Vec<usize>> = (!specs.is_empty()).then(|| {
                        specs.iter().map(|s| match s { Spec::Col(i) => Some(*i), _ => None }).collect()
                    }).flatten();
                if let Some(d) = direct && d.iter().enumerate().all(|(i, c)| !d[..i].contains(c))
                    && owned.iter().all(|r| d.iter().all(|&c| c < r.len()))
                {
                    let k = d.len();
                    if d.iter().enumerate().all(|(i, &c)| i == c) {
                        owned.iter_mut().for_each(|r| r.truncate(k));
                    } else {
                        for r in &mut owned {
                            *r = d.iter().map(|&c| std::mem::replace(&mut r[c], D::Null)).collect();
                        }
                    }
                    return Ok((cols, owned, Scope { bindings: ob }, coercs));
                }
                rows = Cow::Owned(owned);
            }
            let rows: &[Row] = &rows;
            let (mut isets, mut has_corr) = (InSetScope::new(), false);
            for (i, sp) in specs.iter_mut().enumerate() {
                let Spec::Expr(e) = sp else { continue };
                cont_if!(!expr_has_subquery(e));
                if expr_has_conditional_subquery(e) {
                    has_corr = true;
                } else if self.has_corr_sq(e, oa).await {
                    if !rows.is_empty() && let E::Subquery(sq) = e.as_ref() && let Se::Select(isel) = &*sq.body
                    {
                        let ic = self.from_cols(&isel.from, &HashMap::new(), 0).await;
                        if let Some(p) = try_plan_scalar_proj_unnest(e, sc, &ic) {
                            let iq = self.exec_ro(p.inner_query).await?;
                            if !has_json_corr_values(rows, &iq.out.rows, &p.corr_eqs, false) {
                                let (eqs, qos) = (&p.corr_eqs, self.0.qos);
                                let map = build_scalar_proj_map(p.kind, eqs, iq.out.rows, &iq.collations, qos)?;
                                let cnt = matches!(p.kind, Spk::Agg(Sak::CountStar | Sak::CountExpr));
                                let ev = if cnt { D::Int64(0) } else { D::Null };
                                if matches!(p.kind, Spk::Lookup | Spk::Agg(Sak::Min | Sak::Max)) {
                                    let ci = eqs.len();
                                    if let Some(&c) = iq.collations.get(ci) { ob[i].collation = c; }
                                    if let Some(&co) = iq.coercibilities.get(ci) { coercs[i] = co; }
                                }
                                *sp = Spec::Unn(p.corr_eqs, iq.collations, map, ev);
                                continue;
                            }
                        }
                    }
                    has_corr = true;
                } else { **e = self.mat_sq((**e).clone(), None, &mut isets).await?; }
            }
            let mut out = Vec::with_capacity(rows.len());
            for (ri, r) in rows.iter().enumerate() {
                self.0.tick(ri)?;
                let mut out_r = Vec::with_capacity(specs.len());
                for sp in &specs {
                    out_r.push(match sp {
                        Spec::Col(idx) => r.get(*idx).cloned().unwrap_or(D::Null),
                        Spec::Unn(eqs, ic, map, ev) => lookup_scalar_proj(r, eqs, ic, map, ev)?,
                        Spec::Expr(e) if has_corr && expr_has_subquery(e) => { self.eval_mat(e, r, sc).await? }
                        Spec::Expr(e) => eval_expr(e, r, sc)?,
                    });
                }
                self.0.charge_row(&out_r)?;
                out.push(out_r);
            }
            Ok((cols, out, Scope { bindings: ob }, coercs))
        }
        async fn group_agg(self, a: AggIn<'_>, o: GroupOrd<'_>) -> Res<GroupOut> {
            let ((sel, ge, rows, sc), (oe, al)) = (a, o);
            let (mut cols, mut pexprs, mut ob, mut coercs) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
            for item in &sel.projection {
                let Some(e) = select_item_expr(item).cloned() else {
                    return Err(sem_err!("cannot use * with GROUP BY/aggregate"));
                };
                let n = select_item_name(item).unwrap();
                let ta = matches!(item, Si::UnnamedExpr(_)).then(|| match &e {
                        E::CompoundIdentifier(ids) if ids.len() >= 2 => {
                            Some(ids[ids.len() - 2].value.clone())
                        }
                        _ => try_resolve_col(&e, sc).and_then(|ci| sc.bindings.get(ci))?.table_alias.clone(),
                    }).flatten();
                let (col, coerc) = expr_collation_info(&e, sc);
                ob.push(col_bind(ta, n.clone(), cols.len(), col));
                coercs.push(coerc);
                cols.push(col_meta(n, "ANY"));
                pexprs.push(e);
            }
            let out_sc = Scope { bindings: ob };
            // BUG-116: Even when `rows` is empty under GROUP BY, validate column references in scope.
            if rows.is_empty() && !ge.is_empty() && !sc.bindings.is_empty() {
                for e in ge.iter().chain(&pexprs) {
                    expr_visit_no_subquery_mut(&mut e.clone(), &mut |sub| match sub {
                        E::Identifier(id) => sc.resolve(None, &id.value).map(|_| true),
                        E::CompoundIdentifier(ids) if ids.len() >= 2 => sc
                            .resolve(Some(&ids[ids.len() - 2].value), &ids[ids.len() - 1].value).map(|_| true),
                        _ => Ok(true),
                    })?;
                }
            }
            let mut ord_aggs = Vec::new();
            if let Some(oe) = oe {
                validate_order_by_positions(oe, cols.len())?;
                for o in oe {
                    let is_direct = order_pos(&o.expr).is_some()
                        || matches!(&o.expr, E::Identifier(id) if al.contains_key(&lc(&id.value)) || cols.iter().any(|c| eq_ci(&c.name, &id.value)));
                    ord_aggs.push(if is_direct {
                        None
                    } else {
                        let re = resolve_select_aliases(&o.expr, &sel.projection, sc, true, "ORDER BY")?;
                        (expr_contains_agg(&re) || re != o.expr).then_some(re)
                    });
                }
            }
            // BUG-34 + R4-Q4 + R5-D6: Vec<EqKey> fast grouping with exact cmp_datum_collation fallback
            // when Bytes/Jsonb values appear under normalizing collations or Bytes meets Enum/Jsonb.
            let mut groups_rows: Vec<Vec<&Row>> = Vec::new();
            if ge.is_empty() {
                groups_rows.push(rows.iter().collect());
            } else {
                let gcols: Vec<_> = ge.iter().map(|e| expr_collation(e, sc)).collect();
                let mut group_keys: Vec<Vec<D>> = Vec::new();
                let mut fast_map: HashMap<Vec<EqKey>, usize> = HashMap::new();
                let mut col_flags = vec![0u8; gcols.len()];
                let mut exact = false;
                for (ridx, r) in rows.iter().enumerate() {
                    self.0.tick(ridx)?;
                    let (mut raw_k, mut kb, mut hit_exact) = (Vec::with_capacity(ge.len()), 96u64, false);
                    for (ci, e) in ge.iter().enumerate() {
                        let d = eval_expr(e, r, sc)?;
                        kb = kb.saturating_add(approx_row_bytes(std::slice::from_ref(&d)));
                        if gcols[ci].normalizes_keys() && matches!(d, D::Bytes(_) | D::Jsonb(_)) {
                            hit_exact = true;
                        }
                        match d {
                            D::Bytes(_) => col_flags[ci] |= 1,
                            D::Enum(..) | D::Jsonb(_) => col_flags[ci] |= 2,
                            _ => {}
                        }
                        if col_flags[ci] == 3 { hit_exact = true; }
                        raw_k.push(d);
                    }
                    if !exact && hit_exact {
                        exact = true;
                        fast_map.clear();
                        if group_keys.is_empty() && !groups_rows.is_empty() {
                            group_keys.reserve(groups_rows.len());
                            for g in &groups_rows {
                                let rep = g[0];
                                let mut k = Vec::with_capacity(ge.len());
                                for e in ge { k.push(eval_expr(e, rep, sc)?); }
                                group_keys.push(k);
                            }
                        }
                    }
                    let gidx = if exact {
                        group_keys.iter().position(|ek| rows_eq_col(ek, &raw_k, &gcols))
                    } else {
                        let ek: Vec<EqKey> = raw_k.iter().zip(&gcols).map(|(d, &c)| EqKey::from_datum(d, c)).collect();
                        if let Some(&idx) = fast_map.get(&ek) {
                            Some(idx)
                        } else {
                            fast_map.insert(ek, groups_rows.len());
                            None
                        }
                    };
                    match gidx {
                        Some(idx) => groups_rows[idx].push(r),
                        None => {
                            self.0.charge_mem(kb)?;
                            if exact { group_keys.push(raw_k); }
                            groups_rows.push(vec![r]);
                        }
                    }
                }
            }
            let out_ocolls: Option<Vec<Coll>> = oe.map(|oe| {
                oe.iter().zip(&ord_aggs).map(|(o, ra)| {
                    let pos_idx = order_pos(&o.expr).map(|p| p - 1).or_else(|| match &o.expr {
                        E::Identifier(id) => al.get(&lc(&id.value))
                            .copied().or_else(|| cols.iter().position(|c| eq_ci(&c.name, &id.value))),
                        _ => None,
                    });
                    if let Some(i) = pos_idx {
                        out_sc.bindings.get(i).map_or(Coll::Utf8mb4Bin, |b| b.collation)
                    } else if let Some(re) = ra {
                        expr_collation(re, sc)
                    } else if matches!(o.expr, E::CompoundIdentifier(_)) {
                        if expr_all_idents_in_scope(&o.expr, sc) {
                            expr_collation(&o.expr, sc)
                        } else {
                            expr_collation(&o.expr, &out_sc)
                        }
                    } else if expr_all_idents_in_scope(&o.expr, &out_sc) {
                        expr_collation(&o.expr, &out_sc)
                    } else {
                        expr_collation(&o.expr, sc)
                    }
                }).collect()
            });
            let (mut out_rows, mut out_okeys) = (
                Vec::with_capacity(groups_rows.len()),
                oe.map(|_| Vec::with_capacity(groups_rows.len())),
            );
            for (gidx, grp) in groups_rows.iter().enumerate() {
                self.0.tick(gidx)?;
                let ac = AggCtx(self, grp, sc);
                if let Some(hv) = &sel.having { cont_if!(!ac.eval(hv).await?.as_bool().unwrap_or(false)); }
                let mut pr = Vec::with_capacity(pexprs.len());
                for e in &pexprs { pr.push(ac.eval(e).await?); }
                if let (Some(oe), Some(okeys)) = (oe, out_okeys.as_mut()) {
                    let mut krow = Vec::with_capacity(oe.len());
                    for (o, ra) in oe.iter().zip(&ord_aggs) {
                        let pos_idx = order_pos(&o.expr).map(|p| p - 1).or_else(|| match &o.expr {
                            E::Identifier(id) => al.get(&lc(&id.value))
                                .copied().or_else(|| cols.iter().position(|c| eq_ci(&c.name, &id.value))),
                            _ => None,
                        });
                        krow.push(if let Some(i) = pos_idx {
                            pr.get(i).cloned().unwrap_or(D::Null)
                        } else if let Some(re) = ra {
                            ac.eval(re).await?
                        } else {
                            let mut rs = InSetScope::new();
                            let eff = match expr_has_subquery(&o.expr) {
                                true => self.mat_sq(o.expr.clone(), ac.rep_outer(), &mut rs).await?,
                                false => o.expr.clone(),
                            };
                            match matches!(eff, E::CompoundIdentifier(_)) {
                                true => match ac.eval(&eff).await {
                                    Ok(v) => v,
                                    Err(_) => eval_expr(&eff, &pr, &out_sc)?,
                                },
                                false => match eval_expr(&eff, &pr, &out_sc) {
                                    Ok(v) => v,
                                    Err(_) => ac.eval(&eff).await?,
                                },
                            }
                        });
                    }
                    self.0.charge_row(&krow)?;
                    okeys.push(krow);
                }
                self.0.charge_row(&pr)?;
                out_rows.push(pr);
            }
            let out_ord = out_okeys.zip(out_ocolls);
            Ok((cols, out_rows, out_sc, coercs, out_ord))
        }
        async fn has_corr_sq(self, expr: &E, oa: &StrSet) -> bool {
            let (mut checks, mut def_corr) = (Vec::new(), false);
            let _ = visit_expressions(expr, |e| {
                if let E::Subquery(q) | E::Exists { subquery: q, .. }
                | E::In { target: InTarget::Subquery(q), .. } = e
                {
                    let (ia, is_sel) = match &*q.body {
                        Se::Select(sel) => (collect_select_aliases(sel), true),
                        _ => (HashSet::new(), false),
                    };
                    let mut unqual = Vec::new();
                    let hit = visit_expressions(&**q, |ie| match ie {
                        E::CompoundIdentifier(ids) if ids.len() >= 2 => {
                            let t = lc(&ids[ids.len() - 2].value);
                            if !ia.contains(&t) && oa.contains(&t) { Cf::Break(()) } else { Cf::Continue(()) }
                        }
                        E::Identifier(id) => { unqual.push(lc(&id.value)); Cf::Continue(()) }
                        _ => Cf::Continue(()),
                    }).is_break();
                    if hit { def_corr = true; return Cf::<()>::Break(()); }
                    if !unqual.is_empty() { checks.push((q.body.clone(), unqual, !is_sel)); }
                }
                Cf::<()>::Continue(())
            });
            ret_if!(def_corr => true);
            for (body, unqual, unk) in checks {
                ret_if!(unk => true);
                let inner = self.set_expr_cols(&body, &HashMap::new(), 0).await;
                ret_if!(unqual.iter().any(|id| !inner.contains(id)) => true);
            }
            false
        }
        #[allow(clippy::wrong_self_convention)] async fn from_cols(self, from: &[Twj], ectes: &CteColMap, depth: usize) -> StrSet {
            let mut cols = HashSet::new();
            ret_if!(depth > 8 => cols);
            for f in from_factors(from) {
                match f {
                    Tf::Table { name, .. } => {
                        let Ok((db, raw)) = resolve_db_and_table(self.0.database, name) else { continue; };
                        let tn = lc(&raw);
                        if name.0.len() == 1 && let Some(ec) = ectes.get(&tn)
                        { cols.extend(ec.iter().cloned()); } else if name.0.len() == 1
                            && let Some(e) = self.2.get(&tn)
                        {
                            cols.extend(e.0.iter().map(|c| lc(&c.name)));
                        } else if let Ok(Some(s)) = self.0.table_arc_at(&db, &tn, self.1).await {
                            cols.extend(s.columns.iter().map(|c| lc(&c.name)));
                        } else if let Ok(Some(v)) = self.0.view_at(&db, &tn, self.1).await {
                            if !v.columns.is_empty() {
                                cols.extend(v.columns.iter().map(|c| lc(c)));
                            } else if let Ok(vq) = parse_view_query_cached(&tn, &v.query_sql) {
                                let (vc, ec, ee) = (self.0.with_db(&db), CteMap::new(), HashMap::new());
                                cols.extend(QEnv(&vc, self.1, &ec).query_cols(&vq, &ee, depth + 1).await);
                            }
                        }
                    }
                    Tf::Derived {
                        subquery, alias, ..
                    } => {
                        if let Some(a) = alias && !a.columns.is_empty()
                        {
                            cols.extend(table_alias_cols(a));
                        } else { cols.extend(self.query_cols(subquery, ectes, depth + 1).await); }
                    }
                    _ => {}
                }
            }
            cols
        }
        fn set_expr_cols<'b>(self, body: &'b Se, ectes: &'b CteColMap, d: usize) -> BoxFut<'b, StrSet>
        where
            'a: 'b,
        {
            Box::pin(async move {
                ret_if!(d > 8 => HashSet::new());
                match body {
                    Se::Select(sel) => self.from_cols(&sel.from, ectes, d).await,
                    Se::Query(q) => self.query_cols(q, ectes, d + 1).await,
                    Se::SetOperation { left, right, .. } => {
                        let mut cols = self.set_expr_cols(left, ectes, d + 1).await;
                        cols.extend(self.set_expr_cols(right, ectes, d + 1).await);
                        cols
                    }
                    _ => HashSet::new(),
                }
            })
        }
        fn query_cols<'b>(self, query: &'b Query, ectes: &'b CteColMap, d: usize) -> BoxFut<'b, StrSet>
        where
            'a: 'b,
        {
            Box::pin(async move {
                let mut out = HashSet::new();
                ret_if!(d > 8 => out);
                let mut lctes = ectes.clone();
                for cte in query.with.iter().flat_map(|w| &w.cte_tables) {
                    let cn = lc(&ident_name(&cte.alias.name));
                    let cc = if !cte.alias.columns.is_empty() {
                        table_alias_cols(&cte.alias)
                    } else { self.query_cols(&cte.query, &lctes, d + 1).await };
                    lctes.insert(cn, cc);
                }
                match &*query.body {
                    Se::Select(sel) => {
                        let mut star = false;
                        for it in &sel.projection {
                            if let Some(n) = select_item_name(it) { out.insert(lc(&n)); } else { star = true; }
                        }
                        if star { out.extend(self.from_cols(&sel.from, &lctes, d + 1).await); }
                    }
                    Se::Query(q) => out.extend(self.query_cols(q, &lctes, d + 1).await),
                    Se::SetOperation { left, .. } => {
                        out.extend(if let Se::Select(_) = &**left {
                            self.query_cols(&wrap_body_query(left.clone()), &lctes, d + 1).await
                        } else {
                            self.set_expr_cols(left, &lctes, d + 1).await
                        });
                    }
                    _ => {}
                }
                out
            })
        }
        async fn exec_sq(self, mut sq: Query, o: Option<OuterRef<'_>>, lim1: bool) -> Res<QueryOut> {
            if let Some((orow, osc)) = o {
                let (ec, ea, ecols) = (HashMap::new(), HashSet::new(), HashSet::new());
                let bound_bytes = std::sync::atomic::AtomicUsize::new(0);
                OuterBind(self, orow, osc, &bound_bytes).query(&mut sq, (&ec, &ea, &ecols)).await?;
            }
            // R2-06: EXISTS only needs 1 matching row — inject LIMIT 1 (and drop ORDER BY when no OFFSET).
            if lim1 && sq.fetch.is_none() {
                let one = || Some(E::Value(Value::Number("1".into(), false).into()));
                match &mut sq.limit_clause {
                    None => {
                        sq.order_by = None;
                        sq.limit_clause = Some(LimitClause::LimitOffset {
                            limit: one(),
                            offset: None,
                            limit_by: Vec::new(),
                        });
                    }
                    Some(LimitClause::LimitOffset { limit, offset, .. }) if limit.is_none() => {
                        if offset.is_none() { sq.order_by = None; }
                        *limit = one();
                    }
                    _ => {}
                }
            }
            self.exec_ro(sq).await
        }
        fn mat_sq<'b>(self, mut e: E, o: Option<OuterRef<'b>>, is: InScope<'b>) -> BoxFut<'b, Res<E>>
        where
            'a: 'b,
        {
            Box::pin(async move {
                use std::mem::replace;
                ret_if!(!expr_has_subquery(&e) => Ok(e));
                let empty_sc = Scope::default();
                let es = o.map_or(&empty_sc, |(_, s)| s);
                let qcol = |q: &QueryOut, j: usize| {
                    (
                        q.collations.get(j).copied().unwrap_or(Coll::Utf8mb4Bin),
                        q.coercibilities.get(j).copied().unwrap_or(Coerc::Column),
                    )
                };
                match e {
                    mut orig @ E::In {
                        target: InTarget::Subquery(_),
                        ..
                    } => {
                        let E::In { expr: ex, target, negated, .. } = &mut orig
                        else { unreachable!() };
                        let InTarget::Subquery(sq) = replace(target, InTarget::List(Vec::new())) else {
                            unreachable!()
                        };
                        let (inner, neg) = (
                            self.mat_sq(replace(ex.as_mut(), null_expr()), o, is).await?,
                            *negated,
                        );
                        let q = self.exec_sq(*sq, o, false).await?;
                        // BUG-80/102: materialize tuple `(a, b) IN (SELECT x, y ...)` as flat list.
                        if let E::Tuple(lhs) = inner {
                            let w = lhs.len();
                            ensure!(q.out.columns.len() == w, sem_err!("Operand should contain {w} column(s)"));
                            ret_if!(q.out.rows.is_empty() => Ok(E::Value(Value::Boolean(neg).into())));
                            let cell = |r: &Row, j| {
                                let (c, k) = qcol(&q, j);
                                wrap_scalar_lit(r.get(j).unwrap_or(&D::Null), c, k)
                            };
                            let rows = q.out.rows.iter()
                                .map(|r| E::Tuple((0..w).map(|j| cell(r, j)).collect()));
                            *target = InTarget::List(rows.collect());
                            **ex = E::Tuple(lhs);
                            return Ok(orig);
                        }
                        ensure!(q.out.columns.len() == 1, sem_err!("Operand should contain 1 column(s)"));
                        let info = qcol(&q, 0);
                        let items = q.out.rows.into_iter().map(|mut r| {
                            if !r.is_empty() { r.swap_remove(0) } else { D::Null }
                        });
                        let sid = is.register_with_collation_info(items.collect(), info);
                        Ok(make_in_set_expr(inner, sid, neg))
                    }
                    E::Exists { subquery, negated } => {
                        let q = self.exec_sq(*subquery, o, true).await?;
                        Ok(E::Value(Value::Boolean(!q.out.rows.is_empty() ^ negated).into()))
                    }
                    E::Subquery(sq) => {
                        let q = self.exec_sq(*sq, o, false).await?;
                        ensure!(q.out.columns.len() == 1, sem_err!("Operand should contain 1 column(s)"));
                        ensure!(q.out.rows.len() <= 1, sem_err!("scalar subquery returned more than 1 row"));
                        let (c, k) = qcol(&q, 0);
                        Ok(wrap_scalar_lit(
                            q.out.rows.first().and_then(|r| r.first()).unwrap_or(&D::Null),
                            c,
                            k,
                        ))
                    }
                    E::Case {
                        case_token,
                        end_token,
                        operand,
                        conditions,
                        else_result,
                    } => {
                        let operand = match operand {
                            Some(x) => Some(Box::new(self.mat_sq(*x, o, is).await?)),
                            None => None,
                        };
                        let (mut sc, mut op_eval) = (true, None);
                        if let Some(x) = operand.as_deref() {
                            match try_eval_sc(x, o)? {
                                Some(v) => op_eval = Some((v, expr_collation_info(x, es))),
                                None => sc = false,
                            }
                        }
                        let mut nc = Vec::with_capacity(conditions.len());
                        for mut cw in conditions {
                            cw.condition = self.mat_sq(cw.condition, o, is).await?;
                            if sc {
                                if let Some(cv) = try_eval_sc(&cw.condition, o)? {
                                    if case_when_hit(op_eval.as_ref(), &cv, &cw.condition, es) {
                                        return self.mat_sq(cw.result, o, is).await;
                                    }
                                    nc.push(cw);
                                    continue;
                                }
                                sc = false;
                            }
                            cw.result = self.mat_sq(cw.result, o, is).await?;
                            nc.push(cw);
                        }
                        let el = match else_result {
                            Some(x) => Some(Box::new(self.mat_sq(*x, o, is).await?)),
                            None => None,
                        };
                        ret_if!(sc => Ok(el.map_or_else(null_expr, |x| *x)));
                        Ok(E::Case { case_token, end_token, operand, conditions: nc, else_result: el })
                    }
                    E::Function(mut f) if is_short_circuit_fn(&f) => {
                        let fname = obj_uc(&f.name);
                        let FunctionArguments::List(ref mut list) = f.args else { unreachable!() };
                        let wrap = |x| FunctionArg::Unnamed(FunctionArgExpr::Expr(x));
                        let raw: Vec<E> = std::mem::take(&mut list.args).into_iter().map(|a| match a {
                                FunctionArg::Unnamed(FunctionArgExpr::Expr(x)) => x,
                                _ => unreachable!(),
                            }).collect();
                        if fname == "IF" {
                            let [ce, te, ee]: [E; 3] = raw.try_into().unwrap();
                            let ce = self.mat_sq(ce, o, is).await?;
                            if let Some(cv) = try_eval_sc(&ce, o)? {
                                let branch = if cv.as_bool() == Some(true) { te } else { ee };
                                return self.mat_sq(branch, o, is).await;
                            }
                            list.args = [ce, self.mat_sq(te, o, is).await?, self.mat_sq(ee, o, is).await?]
                            .into_iter().map(wrap).collect();
                        } else {
                            let (mut kept, mut sc) = (Vec::with_capacity(raw.len()), true);
                            for a in raw {
                                let m = self.mat_sq(a, o, is).await?;
                                if sc {
                                    match try_eval_sc(&m, o)? {
                                        Some(v) if !v.is_null() => {
                                            let (c, k) = expr_collation_info(&m, es);
                                            return Ok(wrap_scalar_lit(&v, c, k));
                                        }
                                        Some(_) => continue,
                                        None => sc = false,
                                    }
                                }
                                kept.push(wrap(m));
                            }
                            ret_if!(sc => Ok(null_expr()));
                            if kept.len() == 1
                                && let Some(FunctionArg::Unnamed(FunctionArgExpr::Expr(only))) = kept.pop()
                            {
                                return Ok(only);
                            }
                            list.args = kept;
                        }
                        Ok(E::Function(f))
                    }
                    E::BinaryOp { left, op: op @ (Bo::And | Bo::Or), right } if expr_has_subquery(&right) => {
                        let is_or = matches!(op, Bo::Or);
                        let left = self.mat_sq(*left, o, is).await?;
                        if let Some(lv) = try_eval_sc(&left, o)?
                            && lv.as_bool() == Some(is_or)
                        {
                            return Ok(E::Value(Value::Boolean(is_or).into()));
                        }
                        let right = self.mat_sq(*right, o, is).await?;
                        Ok(E::BinaryOp { left: Box::new(left), op, right: Box::new(right) })
                    }
                    _ => {
                        let mut slots = Vec::new();
                        extract_tagged(&mut e, "__smdb_mat_", &mut slots, |s| {
                            let t = matches!(
                                s,
                                E::Subquery(_) | E::Exists { .. } | E::Case { .. } | E::In {
                                        target: InTarget::Subquery(_),
                                        ..
                                    }
                            ) || matches!(s, E::Function(f) if is_short_circuit_fn(f))
                                || matches!(s, E::BinaryOp { op: Bo::And | Bo::Or, right, .. } if expr_has_subquery(right));
                            t && expr_has_subquery(s)
                        });
                        if !slots.is_empty() {
                            let mut done = HashMap::with_capacity(slots.len());
                            for (tag, sub) in slots { done.insert(tag, self.mat_sq(sub, o, is).await?); }
                            subst_tags(&mut e, done);
                        }
                        Ok(e)
                    }
                }
            })
        }
        async fn exec_ro(self, query: Query) -> Res<QueryOut> {
            ensure!(
                query.locks.is_empty(),
                unsup!(
                    "locking clause FOR UPDATE/FOR SHARE is not allowed in subqueries, views, or derived tables"
                )
            );
            let mut temp = self.1.map(snapshot_tx_for_dml);
            let res = exec_query((self.0, temp.as_mut(), self.2), query).await;
            if let (Some(orig), Some(t)) = (self.1, temp.as_ref()) {
                orig.observe_read_ts(t.max_observed_read_ts());
            }
            res
        }
    }
}
fns! {
    fn has_aggregate_in_projection(items: &[Si]) -> bool {
        items.iter().any(|i| select_item_expr(i).is_some_and(expr_contains_agg))
    }
    fn resolve_select_aliases(e: &E, proj: &[Si], sc: &Scope, agg: bool, cl: &str) -> Res<E> {
        let mut out = e.clone();
        expr_visit_no_subquery_mut(&mut out, &mut |sub| {
            // Arguments inside aggregate calls (e.g. `SUM(val)` when `SUM(val) AS val`) must
            // resolve against base columns, never substitute into nested `SUM(SUM(val))`.
            if let E::Function(f) = sub && f.over.is_none() && is_agg_fn_name(&obj_uc(&f.name)) {
                return Ok(false);
            }
            if let E::Identifier(id) = sub {
                let not_in = matches!(sc.resolve(None, &id.value), Err(DbError::ColumnNotFound(_)));
                // BUG-74: in HAVING / ORDER BY (with aggregates), explicit SELECT aggregate aliases take priority.
                if not_in || (agg && matches!(cl, "HAVING" | "ORDER BY")) {
                    let mut matched = None;
                    for (pe, a) in proj.iter().filter_map(item_alias) {
                        if eq_ci(&a, &id.value) {
                            ensure!(matched.is_none(), sem_err!("column '{}' in {cl} is ambiguous", id.value));
                            matched = Some(pe);
                        }
                    }
                    if let Some(pe) = matched && (not_in || expr_contains_agg(pe))
                    {
                        let bad = expr_has_window(pe) || (!agg && expr_contains_agg(pe));
                        ensure!(!bad, sem_err!("cannot reference '{}' in {cl}", id.value));
                        *sub = pe.clone();
                        return Ok(false);
                    }
                }
            }
            Ok(true)
        })?;
        Ok(out)
    }
    fn resolve_group_by_exprs(group_exprs: &[E], projection: &[Si], scope: &Scope) -> Res<Vec<E>> {
        group_exprs.iter().map(|e| {
                let Some(pos) = order_pos(e) else {
                    return resolve_select_aliases(e, projection, scope, false, "GROUP BY");
                };
                let item = pos.checked_sub(1).and_then(|i| projection.get(i))
                    .ok_or_else(|| sem_err!("GROUP BY position {pos} out of range"))?;
                let pe = select_item_expr(item)
                    .ok_or_else(|| sem_err!("cannot reference wildcard at GROUP BY position {pos}"))?;
                let bad = expr_contains_agg(pe) || expr_has_window(pe);
                ensure!(!bad, sem_err!("cannot group on position {pos}"));
                Ok(pe.clone())
            }).collect()
    }
}
items! {
    #[derive(Clone, Copy)]
    struct AggCtx<'a>(QEnv<'a>, &'a [&'a Row], &'a Scope);
    impl<'a> AggCtx<'a> {
        fn rep_outer(self) -> Option<OuterRef<'a>> { self.1.first().map(|r| (r.as_slice(), self.2)) }
        async fn replace_leaves(self, expr: &mut E) -> Res<()> {
            let mut leaves = Vec::new();
            extract_tagged(expr, "__agg_leaf_", &mut leaves, |e| {
                let E::Function(f) = e else { return false };
                if f.over.is_some() { *e = null_expr(); return false; }
                is_agg_fn_name(&obj_uc(&f.name))
            });
            let mut resolved = HashMap::with_capacity(leaves.len());
            for (synth, leaf) in leaves {
                let E::Function(f) = leaf else { continue };
                let (fn_name, val) = (obj_uc(&f.name), Box::pin(self.eval_fn(&f)).await?);
                let lit = datum_to_ast_expr(&val);
                let eff = if matches!(fn_name.as_str(), "MIN" | "MAX") && matches!(val, D::String(_) | D::Enum(_, _)) {
                    let (col, coerc) = fn_arg_exprs(&f.args).first()
                        .map_or((Coll::Utf8mb4Bin, Coerc::Default), |a| expr_collation_info(a, self.2));
                    if coerc == Coerc::Explicit { wrap_explicit_collation(lit, col) } else { wrap_column_collation(lit, col) }
                } else { lit };
                resolved.insert(synth, eff);
            }
            subst_tags(expr, resolved);
            Ok(())
        }
        fn eval<'b>(self, expr: &'b E) -> BoxFut<'b, Res<D>>
        where
            'a: 'b,
        {
            Box::pin(async move {
                let has_lazy = |e: &E| {
                    visit_expressions(e, |s| match s {
                        E::Case { .. } | E::BinaryOp { op: Bo::And | Bo::Or, .. } => Cf::Break(()),
                        _ => Cf::Continue(()),
                    }).is_break()
                };
                match expr {
                    E::Nested(i) => self.eval(i).await,
                    E::BinaryOp {
                        left,
                        op: op @ (Bo::And | Bo::Or),
                        right,
                    } => {
                        let is_or = matches!(op, Bo::Or);
                        let l = self.eval(left).await?.as_bool();
                        ret_if!(l == Some(is_or) => Ok(D::Bool(is_or)));
                        let r = self.eval(right).await?.as_bool();
                        Ok(match (l, r) {
                            (_, Some(b)) if b == is_or => D::Bool(is_or),
                            (Some(a), Some(b)) if a != is_or && b != is_or => D::Bool(!is_or),
                            _ => D::Null,
                        })
                    }
                    E::BinaryOp { left, op, right } if has_lazy(left) || has_lazy(right) => {
                        let (lv, rv) = (self.eval(left).await?, self.eval(right).await?);
                        let lc = expr_collation_info(left, self.2);
                        let col = combine_collation_info(lc, expr_collation_info(right, self.2)).0;
                        eval_binary_datum(&lv, op, &rv, col)
                    }
                    E::Case {
                        operand,
                        conditions,
                        else_result,
                        ..
                    } => {
                        let op_v = match operand {
                            Some(e) => Some((self.eval(e).await?, expr_collation_info(e, self.2))),
                            None => None,
                        };
                        for cw in conditions {
                            let cond = self.eval(&cw.condition).await?;
                            if case_when_hit(op_v.as_ref(), &cond, &cw.condition, self.2) {
                                return self.eval(&cw.result).await;
                            }
                        }
                        match else_result { Some(e) => self.eval(e).await, None => Ok(D::Null) }
                    }
                    other => {
                        let mut rw = other.clone();
                        if expr_contains_agg(&rw) { self.replace_leaves(&mut rw).await?; }
                        let mut rs = InSetScope::new();
                        if expr_has_subquery(&rw) { rw = self.0.mat_sq(rw, self.rep_outer(), &mut rs).await?; }
                        let rep = self.1.first().copied().map_or(&[][..], Vec::as_slice);
                        eval_expr(&rw, rep, self.2)
                    }
                }
            })
        }
        async fn eval_fn(self, f: &Function) -> Res<D> {
            use bigdecimal::BigDecimal as Bd;
            let fname = obj_uc(&f.name);
            let (distinct, is_wc, arg_exprs, raw_len) = match &f.args {
                FunctionArguments::List(l) => (
                    matches!(l.duplicate_treatment, Some(DuplicateTreatment::Distinct)),
                    l.args.iter().any(|a| {
                        matches!(
                            a,
                            FunctionArg::Unnamed(
                                FunctionArgExpr::Wildcard | FunctionArgExpr::QualifiedWildcard(_)
                            )
                        )
                    }),
                    fn_arg_exprs(&f.args),
                    l.args.len(),
                ),
                _ => (false, false, Vec::new(), 0),
            };
            let ok = matches!(fname.as_str(), "COUNT" | "SUM" | "AVG" | "MIN" | "MAX" | "JSON_ARRAYAGG");
            ensure!(ok, unsup!("aggregate {fname}"));
            if is_wc {
                ensure!(
                    fname == "COUNT" && !distinct && raw_len == 1,
                    DbError::SyntaxError(format!("invalid wildcard argument in {fname}()"))
                );
            }
            let is_cstar = fname == "COUNT" && is_wc;
            let is_multi_cd = fname == "COUNT" && distinct && arg_exprs.len() > 1;
            ensure!(
                is_cstar || is_multi_cd || (arg_exprs.len() == 1 && raw_len == 1),
                if arg_exprs.is_empty() {
                    sem_err!("{fname}() requires an argument")
                } else {
                    DbError::SyntaxError(format!("invalid argument count ({raw_len}) for aggregate {fname}()"))
                }
            );
            ensure!(
                !is_multi_cd || arg_exprs.len() == raw_len,
                DbError::SyntaxError("invalid argument in COUNT(DISTINCT ...)".into())
            );
            let arg = arg_exprs.first().copied();
            let filter = f.filter.as_deref();
            ret_if!(is_cstar && filter.is_none() => Ok(D::Int64(self.1.len() as i64)));
            if is_multi_cd {
                let arg_cols: Vec<Coll> = arg_exprs.iter().map(|a| expr_collation(a, self.2)).collect();
                let (mut cnt, mut seen, mut seen_exact, mut exact) = (0usize, HashSet::<Vec<EqKey>>::new(), Vec::<Row>::new(), false);
                let mut col_flags = vec![0u8; arg_cols.len()];
                for (idx, r) in self.1.iter().enumerate() {
                    self.0.0.tick(idx)?;
                    if let Some(flt) = filter { cont_if!(!self.0.eval_pred(flt, r, self.2).await?); }
                    let mut vals = Vec::with_capacity(arg_exprs.len());
                    let mut has_null = false;
                    let mut hit_exact = false;
                    for (ci, e) in arg_exprs.iter().enumerate() {
                        let v = self.0.eval_mat(e, r, self.2).await?;
                        if v.is_null() { has_null = true; break; }
                        if arg_cols[ci].normalizes_keys() && matches!(v, D::Bytes(_) | D::Jsonb(_)) {
                            hit_exact = true;
                        }
                        match v {
                            D::Bytes(_) => col_flags[ci] |= 1,
                            D::Enum(..) | D::Jsonb(_) => col_flags[ci] |= 2,
                            _ => {}
                        }
                        if col_flags[ci] == 3 { hit_exact = true; }
                        vals.push(v);
                    }
                    cont_if!(has_null);
                    if !exact && hit_exact {
                        exact = true;
                        seen.clear();
                    }
                    let is_new = if exact {
                        let dup = seen_exact.iter().any(|o| rows_eq_col(o, &vals, &arg_cols));
                        if !dup {
                            self.0.0.charge_mem(approx_row_bytes(&vals) + 32)?;
                            seen_exact.push(vals);
                        }
                        !dup
                    } else {
                        let k = normalize_row_key(&vals, &arg_cols);
                        let ins = seen.insert(k);
                        if ins {
                            self.0.0.charge_mem(approx_row_bytes(&vals) + 32)?;
                            seen_exact.push(vals);
                        }
                        ins
                    };
                    if is_new { cnt += 1; }
                }
                return Ok(D::Int64(cnt as i64));
            }
            enum Sum { I(i128), W(Bd), F(f64) }
            let to_f = |s: &Sum| match s {
                Sum::I(i) => *i as f64,
                Sum::W(w) => w.to_f64().unwrap_or(0.0),
                Sum::F(f) => *f,
            };
            let (arg_col, mut cnt, mut sum, mut best) = (
                arg.map_or(Coll::Utf8mb4Bin, |a| expr_collation(a, self.2)),
                0usize,
                Sum::I(0),
                None::<D>,
            );
            let (mut arr, mut seen, mut seen_exact, mut dflags) =
                (Vec::new(), None::<HashSet<EqKey>>, Vec::<D>::new(), 0u8);
            for (idx, r) in self.1.iter().enumerate() {
                self.0.0.tick(idx)?;
                if let Some(flt) = filter { cont_if!(!self.0.eval_pred(flt, r, self.2).await?); }
                if is_cstar { cnt += 1; continue; }
                let mut v = self.0.eval_mat(arg.unwrap(), r, self.2).await?;
                if matches!(fname.as_str(), "SUM" | "AVG") && let D::Jsonb(ref j) = v
                    && j.as_ref().object_len().is_none() && j.as_ref().array_len().is_none()
                { v = j.as_ref().to_datum(); }
                cont_if!(v.is_null());
                if distinct && !matches!(fname.as_str(), "MIN" | "MAX") {
                    match v {
                        D::Bytes(_) => dflags |= 1,
                        D::Enum(..) | D::Jsonb(_) => dflags |= 2,
                        _ => {}
                    }
                    if (dflags & 4) == 0
                        && ((dflags & 3) == 3
                            || (arg_col.normalizes_keys() && matches!(v, D::Bytes(_) | D::Jsonb(_))))
                    {
                        dflags |= 4;
                        seen = None;
                    }
                    let is_new = if (dflags & 4) != 0 {
                        let dup = seen_exact.iter().any(|o| cmp_datum_collation(o, &v, arg_col) == Ord::Equal);
                        if !dup { seen_exact.push(v.clone()); }
                        !dup
                    } else {
                        let ins = seen.get_or_insert_with(HashSet::new).insert(EqKey::from_datum(&v, arg_col));
                        if ins { seen_exact.push(v.clone()); }
                        ins
                    };
                    cont_if!(!is_new);
                    self.0.0.charge_mem(approx_row_bytes(std::slice::from_ref(&v)) + 32)?;
                }
                match fname.as_str() {
                    "COUNT" => cnt += 1,
                    "SUM" | "AVG" => {
                        cnt += 1;
                        sum = match (sum, &v) {
                            (Sum::F(f), _) => Sum::F(v.as_f64().map_or(f, |x| f + x)),
                            (s, D::Float64(x)) => Sum::F(to_f(&s) + x),
                            (Sum::I(a), D::Int64(i)) => a.checked_add(i128::from(*i))
                                .map_or_else(|| Sum::W(Bd::from(a) + Bd::from(*i)), Sum::I),
                            (s, _) if matches!(v, D::WideDecimal(_)) || v.as_decimal().is_some() => {
                                match v.as_big_decimal() {
                                    Some(n) => Sum::W(match s {
                                        Sum::I(i) => Bd::from(i) + n,
                                        Sum::W(w) => w + n,
                                        Sum::F(_) => unreachable!(),
                                    }),
                                    None => s,
                                }
                            }
                            (s, _) => match v.as_f64() { Some(x) => Sum::F(to_f(&s) + x), None => s },
                        };
                    }
                    "MIN" | "MAX" => {
                        let gt = fname == "MAX";
                        let want = if gt { Ord::Greater } else { Ord::Less };
                        if best.as_ref().is_none_or(|c| cmp_datum_collation(&v, c, arg_col) == want)
                        { best = Some(v); }
                    }
                    "JSON_ARRAYAGG" => {
                        self.0.0.charge_mem(approx_row_bytes(std::slice::from_ref(&v)) + 32)?;
                        arr.push(datum_to_jsonb_value(&v).as_ref().to_serde_value());
                    }
                    _ => unreachable!(),
                }
            }
            Ok(match fname.as_str() {
                "COUNT" => D::Int64(cnt as i64),
                "SUM" | "AVG" if cnt == 0 => D::Null,
                "SUM" | "AVG" => match sum {
                    Sum::F(f) => D::Float64(if fname == "AVG" { f / cnt as f64 } else { f }),
                    s => {
                        let tot = match s {
                            Sum::I(i) => i128_to_sum_datum(i),
                            Sum::W(w) => D::exact_decimal(w),
                            _ => unreachable!(),
                        };
                        match tot {
                            _ if fname != "AVG" => tot,
                            D::Decimal(d) => {
                                D::Decimal(d.checked_div(Decimal::from(cnt as i64)).ok_or_else(
                                    || DbError::DataOutOfRange("aggregate AVG overflow".into()),
                                )?)
                            }
                            D::WideDecimal(w) => {
                                D::exact_decimal((w / Bd::from(cnt as u64)).round(38).normalized())
                            }
                            _ => unreachable!(),
                        }
                    }
                },
                "MIN" | "MAX" => best.unwrap_or(D::Null),
                "JSON_ARRAYAGG" if arr.is_empty() => D::Null,
                "JSON_ARRAYAGG" => { D::Jsonb(Jsonb::try_from_serde_value(&serde_json::Value::Array(arr))?) }
                _ => unreachable!(),
            })
        }
    }
}
fn extract_aggs_for_window(expr: &mut E, extra: &mut TagList) {
    extract_tagged(
        expr,
        "__win_agg_",
        extra,
        |e| matches!(e, E::Function(f) if f.over.is_none() && is_agg_fn_name(&obj_uc(&f.name))),
    );
}
fn case_when_hit(op_eval: Option<&(D, (Coll, Coerc))>, cv: &D, ce: &E, scope: &Scope) -> bool {
    match op_eval {
        Some((ov, oc)) => {
            let col = combine_collation_info(*oc, expr_collation_info(ce, scope)).0;
            !ov.is_null() && !cv.is_null() && cmp_datum_collation(ov, cv, col) == Ord::Equal
        }
        None => cv.as_bool() == Some(true),
    }
}
type CteColMap = HashMap<String, StrSet>;
type BindScope<'a> = (&'a CteColMap, &'a StrSet, &'a StrSet);
fns! {
    fn is_short_circuit_fn(f: &Function) -> bool {
        ret_if!(f.over.is_some() || f.filter.is_some() => false);
        let FunctionArguments::List(l) = &f.args else { return false; };
        let nm = obj_uc(&f.name);
        let ok = match nm.as_str() {
            "IF" => l.args.len() == 3,
            "COALESCE" | "IFNULL" => !l.args.is_empty(),
            _ => false,
        };
        ok && l.args.iter().all(|a| matches!(a, FunctionArg::Unnamed(FunctionArgExpr::Expr(_))))
    }
    fn table_alias_cols(a: &TableAlias) -> StrSet {
        a.columns.iter().map(|c| lc(&ident_name(&c.name))).collect()
    }
    fn subq_slot_mut(e: &mut E) -> Option<(&mut Box<Query>, bool)> {
        match e {
            E::Subquery(sq) | E::Exists { subquery: sq, .. } => Some((sq, false)),
            E::In { target: InTarget::Subquery(sq), .. } => Some((sq, true)),
            _ => None,
        }
    }
    fn expr_has_conditional_subquery(expr: &E) -> bool {
        visit_expressions(expr, |e| {
            let hit = match e {
                E::Case {
                    conditions,
                    else_result,
                    ..
                } => {
                    conditions.iter().any(|c| expr_has_subquery(&c.result) || expr_has_subquery(&c.condition))
                        || else_result.as_deref().is_some_and(expr_has_subquery)
                }
                E::Function(f) => {
                    let (nm, args) = (obj_uc(&f.name), fn_arg_exprs(&f.args));
                    match nm.as_str() {
                        "IF" => {
                            args.len() >= 3 && (expr_has_subquery(args[1]) || expr_has_subquery(args[2]))
                        }
                        "COALESCE" | "IFNULL" => args.iter().skip(1).any(|a| expr_has_subquery(a)),
                        _ => false,
                    }
                }
                E::BinaryOp { op: Bo::And | Bo::Or, right, .. } => expr_has_subquery(right),
                _ => false,
            };
            if hit { Cf::Break(()) } else { Cf::Continue(()) }
        }).is_break()
    }
    fn join_on_mut(op: &mut Jo) -> Option<&mut E> {
        match op {
            Jo::Inner(Jc::On(e)) | Jo::Join(Jc::On(e)) | Jo::CrossJoin(Jc::On(e)) | Jo::LeftOuter(Jc::On(e))
            | Jo::Left(Jc::On(e)) | Jo::RightOuter(Jc::On(e))
            | Jo::Right(Jc::On(e)) | Jo::FullOuter(Jc::On(e)) => Some(e),
            _ => None,
        }
    }
}
items! {
    #[derive(Clone, Copy)]
    struct OuterBind<'a>(QEnv<'a>, &'a [D], &'a Scope, &'a std::sync::atomic::AtomicUsize);
    impl<'a> OuterBind<'a> {
        fn resolve(self, tbl: Option<&str>, col: &str) -> Res<Option<E>> {
            let Some(idx) = self.2.resolve(tbl, col).ok() else { return Ok(None); };
            let Some(v) = self.1.get(idx) else { return Ok(None); };
            let add = datum_ast_bytes(v);
            let next = self.3.load(std::sync::atomic::Ordering::Relaxed).saturating_add(add);
            ensure!(
                next <= MAX_BOUND_AST_BYTES,
                DbError::QueryLimitExceeded(format!(
                    "correlated outer-binding AST size exceeds limit ({MAX_BOUND_AST_BYTES} bytes)"
                ))
            );
            self.0.0.qos.try_alloc(add as u64)?;
            self.3.store(next, std::sync::atomic::Ordering::Relaxed);
            let lit = datum_to_ast_expr(v);
            let coll = self.2.collation_of(tbl, col).unwrap_or(Coll::Utf8mb4Bin);
            Ok(Some(match v { D::String(_) | D::Enum(_, _) => wrap_column_collation(lit, coll), _ => lit }))
        }
        fn expr<'b>(self, expr: &'b mut E, bs: BindScope<'b>) -> BoxFut<'b, Res<()>>
        where
            'a: 'b,
        {
            Box::pin(async move {
                let (_, sa, sc) = bs;
                let empty_q = || {
                    let v = sqlparser::ast::Values {
                        explicit_row: false,
                        value_keyword: false,
                        rows: Vec::new(),
                    };
                    Box::new(wrap_body_query(Box::new(Se::Values(v))))
                };
                let mut subqs = Vec::new();
                expr_visit_no_subquery_mut(expr, &mut |e| {
                    if let Some((sq, cont)) = subq_slot_mut(e) {
                        subqs.push(std::mem::replace(sq, empty_q()));
                        return Ok(cont);
                    }
                    let bound = match e {
                        E::CompoundIdentifier(ids) if ids.len() >= 2 => {
                            let (t, c) = (&ids[ids.len() - 2].value, &ids[ids.len() - 1].value);
                            if !sa.contains(&lc(t)) {
                                Some(self.resolve(Some(t), c)?)
                            } else {
                                Some(None)
                            }
                        }
                        E::Identifier(id) if !sc.contains(&lc(&id.value)) => {
                            Some(self.resolve(None, &id.value)?)
                        }
                        _ => None,
                    };
                    if let Some(rep) = bound { if let Some(r) = rep { *e = r; } return Ok(false); }
                    Ok(true)
                })?;
                if !subqs.is_empty() {
                    for sq in &mut subqs { self.query(sq, bs).await?; }
                    let mut it = subqs.into_iter();
                    let _ = expr_visit_no_subquery_mut(expr, &mut |e| {
                        if let Some((sq, cont)) = subq_slot_mut(e) {
                            if let Some(q) = it.next() { *sq = q; }
                            return Ok(cont);
                        }
                        Ok(true)
                    });
                }
                Ok(())
            })
        }
        fn set_expr<'b>(self, body: &'b mut Se, (ec, pa, pc): BindScope<'b>) -> BoxFut<'b, Res<()>>
        where
            'a: 'b,
        {
            Box::pin(async move {
                match body {
                    Se::Select(sel) => {
                        let (mut aliases, mut cols) = (pa.clone(), pc.clone());
                        aliases.extend(collect_select_aliases(sel));
                        cols.extend(self.0.from_cols(&sel.from, ec, 0).await);
                        // BUG-104: derived tables live in outer query's scope (pa, pc).
                        for twj in &mut sel.from {
                            if let Tf::Derived { subquery, .. } = &mut twj.relation {
                                self.query(subquery, (ec, pa, pc)).await?;
                            }
                            for j in &mut twj.joins {
                                if let Tf::Derived { subquery, .. } = &mut j.relation {
                                    self.query(subquery, (ec, pa, pc)).await?;
                                }
                                if let Some(e) = join_on_mut(&mut j.join_operator) {
                                    self.expr(e, (ec, &aliases, &cols)).await?;
                                }
                            }
                        }
                        let bs = (ec, &aliases, &cols);
                        for e in sel.selection
                            .iter_mut().chain(sel.projection.iter_mut().filter_map(select_item_expr_mut))
                        { self.expr(e, bs).await?; }
                        let mut gcols = cols;
                        gcols.extend(sel.projection.iter().filter_map(item_alias).map(|(_, a)| lc(&a)));
                        let gbs = (ec, &aliases, &gcols);
                        if let Some(hv) = &mut sel.having { self.expr(hv, gbs).await?; }
                        if let GroupByExpr::Expressions(es, _) = &mut sel.group_by {
                            for e in es { self.expr(e, gbs).await?; }
                        }
                    }
                    Se::Query(q) => self.query(q, (ec, pa, pc)).await?,
                    Se::SetOperation { left, right, .. } => {
                        self.set_expr(left, (ec, pa, pc)).await?;
                        self.set_expr(right, (ec, pa, pc)).await?;
                    }
                    _ => {}
                }
                Ok(())
            })
        }
        fn query<'b>(self, query: &'b mut Query, (ec, pa, pc): BindScope<'b>) -> BoxFut<'b, Res<()>>
        where
            'a: 'b,
        {
            Box::pin(async move {
                let mut lctes = ec.clone();
                if let Some(with) = &mut query.with {
                    for cte in &mut with.cte_tables {
                        let cn = lc(&ident_name(&cte.alias.name));
                        let acols = (!cte.alias.columns.is_empty()).then(|| table_alias_cols(&cte.alias));
                        if with.recursive {
                            let pre = match &acols {
                                Some(c) => c.clone(),
                                None => match &*cte.query.body {
                                    Se::SetOperation { left, .. } => {
                                        let wq = wrap_body_query(left.clone());
                                        self.0.query_cols(&wq, &lctes, 0).await
                                    }
                                    _ => self.0.query_cols(&cte.query, &lctes, 0).await,
                                },
                            };
                            lctes.insert(cn.clone(), pre);
                        }
                        self.query(&mut cte.query, (&lctes, pa, pc)).await?;
                        let cc = match acols {
                            Some(c) => c,
                            None => self.0.query_cols(&cte.query, &lctes, 0).await,
                        };
                        lctes.insert(cn, cc);
                    }
                }
                self.set_expr(&mut query.body, (&lctes, pa, pc)).await?;
                if query.order_by.is_some() {
                    let (mut cols, mut aliases) = (pc.clone(), pa.clone());
                    cols.extend(self.0.query_cols(query, &lctes, 0).await);
                    cols.extend(self.0.set_expr_cols(&query.body, &lctes, 0).await);
                    if let Se::Select(sel) = &*query.body { aliases.extend(collect_select_aliases(sel)); }
                    if let Some(OrderByKind::Expressions(es)) = query.order_by.as_mut().map(|o| &mut o.kind)
                    { for o in es { self.expr(&mut o.expr, (&lctes, &aliases, &cols)).await?; } }
                }
                Ok(())
            })
        }
    }
}
fns! {
    fn wrap_scalar_lit(val: &D, col: Coll, coerc: Coerc) -> E {
        let lit = datum_to_ast_expr(val);
        ret_if!(!matches!(val, D::String(_) | D::Enum(_, _)) => lit);
        if coerc == Coerc::Explicit { wrap_explicit_collation(lit, col) }
        else if coerc == Coerc::Column || col != Coll::MysqlGeneralCi { wrap_column_collation(lit, col) } else { lit }
    }
    fn try_eval_sc(e: &E, outer: Option<OuterRef<'_>>) -> Res<Option<D>> {
        let empty = Scope::default();
        let (r, s) = outer.unwrap_or((&[], &empty));
        match eval_expr(e, r, s) {
            Ok(v) => Ok(Some(v)),
            Err(err) if outer.is_some() => Err(err),
            Err(_) => Ok(None),
        }
    }
    pub(crate) fn eval_strict_limit(e: &E, what: &str) -> Res<usize> {
        ensure!(!expr_has_subquery(e), sem_err!("{what} cannot contain a subquery"));
        let neg = || sem_err!("{what} cannot be negative");
        let u = |v: Option<u128>| v.map_or(usize::MAX, |n| usize::try_from(n).unwrap_or(usize::MAX));
        match eval_expr(e, &[], &Scope::default())? {
            D::Int64(i) if i >= 0 => Ok(i as usize),
            D::Int64(_) => Err(neg()),
            D::UInt64(v) => Ok(usize::try_from(v).unwrap_or(usize::MAX)),
            D::Decimal(d) if d.fract().is_zero() => (!d.is_sign_negative()).then(|| u(d.to_u128()))
                .ok_or_else(neg),
            D::WideDecimal(ref d) if d.is_integer() => (d.sign() != bigdecimal::num_bigint::Sign::Minus)
                .then(|| u(d.to_u128())).ok_or_else(neg),
            _ => Err(sem_err!("{what} must be a non-negative integer")),
        }
    }
    fn parse_limit_offset(q: &Query) -> Res<(usize, OptU)> {
        let (offset, mut limit) = match &q.limit_clause {
            Some(LimitClause::LimitOffset { limit, offset, .. }) => (
                offset.as_ref().map(|o| eval_strict_limit(&o.value, "OFFSET")).transpose()?.unwrap_or(0),
                limit.as_ref().map(|l| eval_strict_limit(l, "LIMIT")).transpose()?,
            ),
            Some(LimitClause::OffsetCommaLimit { offset, limit }) => (
                eval_strict_limit(offset, "OFFSET")?,
                Some(eval_strict_limit(limit, "LIMIT")?),
            ),
            None => (0, None),
        };
        if let Some(fetch) = &q.fetch {
            let bad = fetch.with_ties || fetch.percent;
            ensure!(!bad, unsup!("FETCH ... WITH TIES / PERCENT is not supported"));
            let n = fetch.quantity.as_ref().map_or(Ok(1), |e| eval_strict_limit(e, "FETCH"))?;
            limit = Some(limit.map_or(n, |l| l.min(n)));
        }
        Ok((offset, limit))
    }
    fn assignment_col(t: &AssignmentTarget, eff_rel: Option<&str>) -> Res<String> {
        let AssignmentTarget::ColumnName(o) = t else { return Err(unsup!("assignment target {t}")); };
        let ok = eff_rel.is_none_or(|r| o.0.len() != 2 || eq_ci(o.0[0].to_string().trim_matches('`'), r));
        ensure!(ok, DbError::ColumnNotFound(o.to_string()));
        Ok(object_name_last(o))
    }
    fn collect_select_ref_exprs<'a>(sel: &'a Select, ob: Option<&'a OrderBy>) -> (bool, Vec<&'a E>) {
        let (mut star, mut exprs) = (false, Vec::new());
        for it in &sel.projection {
            if let Some(e) = select_item_expr(it) { exprs.push(e); } else { star = true; }
        }
        exprs.extend(
            sel.from.iter().flat_map(|t| &t.joins).filter_map(|j| join_kind_and_on(&j.join_operator).1),
        );
        exprs.extend(sel.selection.as_ref());
        if let GroupByExpr::Expressions(ge, _) = &sel.group_by { exprs.extend(ge); }
        exprs.extend(sel.having.as_ref());
        exprs.extend(order_by_exprs(ob).into_iter().flatten().map(|o| &o.expr));
        (star, exprs)
    }
}
#[test]
fn grouped_integer_sum_preserves_values_outside_decimal_range() {
    let first_wide = Decimal::MAX.mantissa() + 1;
    for sum in [first_wide, -first_wide, i128::MAX, i128::MIN] {
        assert_eq!(i128_to_sum_datum(sum).as_big_decimal(), Some(sum.into()));
    }
}
