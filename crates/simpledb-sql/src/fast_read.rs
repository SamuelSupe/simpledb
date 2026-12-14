use crate::executor::ExecutionOutput;
use crate::expr::{ident_name, normalize_datum_for_collation, object_name_last};
use crate::parser::ParsedSql;
use crate::planner::{explicit_collation_conflicts, extract_json_path_ref, path_covered};
use crate::qos::{TenantMemRegistry, approx_row_bytes};
use bytes::{Bytes, BytesMut};
use simpledb_catalog::{CatalogManager, ColumnDef, IndexKind, IndexState, TableSchema};
use simpledb_common::codec::{
    decode_datum_memcomparable, decode_projected_row, encode_datum_memcomparable,
    encode_index_prefix, encode_inverted_val_prefix, encode_row_key, prefix_end,
};
use simpledb_common::jsonb::CanonicalJsonVal;
use simpledb_common::{
    Collation, ColumnMeta, DataType, Datum, DbError, DbResult, Lsn, Privilege, TableId,
    TenantContext, TenantId,
};
use simpledb_storage::{StorageEngine, TenantScopedStorage};
use sqlparser::ast::{
    BinaryOperator, Expr, GroupByExpr, InTarget, LimitClause, OrderByKind, OrderBySort, SelectItem,
    SetExpr, Statement, TableFactor, UnaryOperator, Value,
};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

#[derive(Clone)]
enum FastArg {
    Param(usize),
    LitInt(i64),
    LitStr(String),
}

#[derive(Clone)]
enum RawProj {
    Star,
    Cols(Vec<(String, String)>), // (col_name, output_name)
}

#[derive(Clone)]
enum RawInvProj {
    Col(String, String), // (col_name, output_name)
    JsonPath(String),    // output_name for the matching json->>'$.path'
}

#[derive(Clone)]
enum FastKind {
    /// `SELECT <proj> FROM t WHERE <col> = <arg> [LIMIT N [OFFSET M]]`
    /// Resolves to either `PkPointGet` (if `<col>` is single signed-int PK) or `CoveringBTreeEq`.
    SingleColEq {
        proj: RawProj,
        where_col: String,
        arg: FastArg,
    },
    /// `SELECT <proj> FROM t WHERE <pk> IN (<a1>, <a2>, ...) [LIMIT N [OFFSET M]]`
    PkMultiGet {
        proj: RawProj,
        where_col: String,
        args: Vec<FastArg>,
    },
    /// `SELECT <proj> FROM t WHERE <pk> BETWEEN <lo> AND <hi> [ORDER BY <pk> [ASC|DESC]] [LIMIT N [OFFSET M]]`
    PkRangeLimit {
        proj: RawProj,
        where_col: String,
        lo: FastArg,
        hi: FastArg,
        reverse: bool,
    },
    /// `SELECT <pk>, <json>->>'$.path' FROM t WHERE <json>->>'$.path' = <arg> [LIMIT N [OFFSET M]]`
    CoveringInvEq {
        projs: Vec<RawInvProj>,
        json_col: String,
        norm_path: String,
        path_depth: usize,
        arg: FastArg,
    },
}

pub(crate) struct FastReadTemplate {
    explicit_db: Option<String>,
    table_name: String,
    kind: FastKind,
    limit: Option<usize>,
    offset: usize,
    min_params: usize,
    cache: RwLock<Option<Arc<ResolvedCacheEntry>>>,
}

impl FastReadTemplate {
    /// BUG-118 + BUG-134: Wrap `execute_fast_read` in `tokio::time::timeout` for short timeouts
    /// or potentially large/unbounded scans (including `offset + limit > 1024`), while keeping
    /// verified same-tenant/db/epoch O(1) `PkPointGet` lock-free on the default 30s timeout.
    pub(crate) fn needs_async_timeout(
        &self,
        timeout: Duration,
        tid: TenantId,
        database: &str,
        catalog_epoch: u64,
    ) -> bool {
        if timeout < Duration::from_secs(10) {
            return true;
        }
        let eff_db = self.explicit_db.as_deref().unwrap_or(database);
        if let Some(ref e) = *self.cache.read().unwrap_or_else(|e| e.into_inner())
            && e.tid == tid
            && e.catalog_epoch == catalog_epoch
            && e.db_lower.eq_ignore_ascii_case(eff_db)
            && matches!(e.plan, ResolvedPlan::PkPointGet(_))
        {
            return false;
        }
        match &self.kind {
            FastKind::PkMultiGet { args, .. } => args.len() > 256,
            _ => self
                .limit
                .is_none_or(|l| self.offset.saturating_add(l) > 1024),
        }
    }
}

/// BUG-118: Zero-contention RAII memory quota guard for `execute_fast_read`.
/// Always enforces `max_query_memory_bytes` per row; batches `tenant_mem` atomics in 16 KiB
/// chunks when `max_tenant_mem > 4 MiB` (0 atomics on hot O(1) OLTP reads) and flushes every
/// byte immediately when `max_tenant_mem <= 4 MiB`.
struct FastMemGuard<'a> {
    max_query_mem: u64,
    max_tenant_mem: u64,
    local_used: u64,
    charged_tenant: u64,
    flush_threshold: u64,
    tenant_mem_reg: &'a TenantMemRegistry,
    tenant_mem: Option<Arc<AtomicU64>>,
    tid: TenantId,
    tenant_slug: &'a str,
}

impl<'a> FastMemGuard<'a> {
    #[inline]
    fn new(tenant: &'a TenantContext, tenant_mem_reg: &'a TenantMemRegistry) -> Self {
        let max_query_mem = tenant.quota.max_query_memory_bytes.max(64 * 1024);
        let max_tenant_mem = tenant.quota.max_tenant_memory_bytes.max(64 * 1024);
        let flush_threshold = if max_tenant_mem <= 4 * 1024 * 1024 {
            1
        } else {
            16 * 1024
        };
        Self {
            max_query_mem,
            max_tenant_mem,
            local_used: 0,
            charged_tenant: 0,
            flush_threshold,
            tenant_mem_reg,
            tenant_mem: None,
            tid: tenant.tenant_id,
            tenant_slug: &tenant.tenant_slug,
        }
    }

    #[inline]
    fn charge(&mut self, bytes: u64) -> DbResult<()> {
        if bytes == 0 {
            return Ok(());
        }
        let next_local = self.local_used.saturating_add(bytes);
        if next_local > self.max_query_mem {
            return Err(DbError::QueryLimitExceeded(format!(
                "query memory quota exceeded ({next_local} > {} bytes)",
                self.max_query_mem
            )));
        }
        self.local_used = next_local;
        let delta = self.local_used.saturating_sub(self.charged_tenant);
        if delta >= self.flush_threshold {
            self.flush_tenant(delta)?;
        }
        Ok(())
    }

    #[cold]
    fn flush_tenant(&mut self, delta: u64) -> DbResult<()> {
        let counter = self
            .tenant_mem
            .get_or_insert_with(|| self.tenant_mem_reg.counter_for(self.tid));
        let mut cur = counter.load(Ordering::Relaxed);
        loop {
            let next = cur.saturating_add(delta);
            if next > self.max_tenant_mem {
                return Err(DbError::QueryLimitExceeded(format!(
                    "tenant '{}' working memory quota exceeded ({next} > {} bytes)",
                    self.tenant_slug, self.max_tenant_mem
                )));
            }
            match counter.compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Relaxed) {
                Ok(_) => {
                    self.charged_tenant = self.charged_tenant.saturating_add(delta);
                    return Ok(());
                }
                Err(actual) => cur = actual,
            }
        }
    }
}

impl Drop for FastMemGuard<'_> {
    fn drop(&mut self) {
        if self.charged_tenant > 0
            && let Some(ref counter) = self.tenant_mem
        {
            counter.fetch_sub(self.charged_tenant, Ordering::AcqRel);
        }
    }
}

struct ResolvedCacheEntry {
    tid: TenantId,
    db_lower: String,
    catalog_epoch: u64,
    plan: ResolvedPlan,
}

enum ResolvedPlan {
    Unsupported,
    PkPointGet(ResolvedTableScan),
    PkMultiGet(ResolvedTableScan),
    PkRangeLimit(ResolvedTableScan),
    CoveringInvEq(ResolvedInvEq),
    CoveringBTreeEq(ResolvedBTreeEq),
}

struct ResolvedTableScan {
    table_name: String,
    table_id: TableId,
    pk_type: DataType,
    schema_col_count: usize,
    proj_cols: Vec<usize>,
    col_needed: Vec<bool>,
    is_identity_prefix: bool,
    columns: Vec<ColumnMeta>,
}

#[derive(Clone, Copy)]
enum CovProj {
    PkPos(usize),
    EqVal,
}

struct ResolvedInvEq {
    table_name: String,
    table_id: TableId,
    index_id: u32,
    norm_path: String,
    /// `0` = not yet resolved; `pid + 1` = immutable assigned path_id.
    cached_path_id: AtomicU64,
    pk_len: usize,
    projs: Vec<CovProj>,
    columns: Vec<ColumnMeta>,
}

struct ResolvedBTreeEq {
    table_name: String,
    table_id: TableId,
    index_id: u32,
    is_unique: bool,
    col_type: DataType,
    collation: Collation,
    needs_idx_val: bool,
    pk_len: usize,
    projs: Vec<CovProj>,
    columns: Vec<ColumnMeta>,
}

#[inline]
fn unwrap_nested(mut e: &Expr) -> &Expr {
    while let Expr::Nested(inner) = e {
        e = inner;
    }
    e
}

fn extract_col_name_for_rel(e: &Expr, eff_rel: &str) -> Option<String> {
    match unwrap_nested(e) {
        Expr::Identifier(id) => Some(id.value.clone()),
        Expr::CompoundIdentifier(ids)
            if ids.len() == 2 && ids[0].value.eq_ignore_ascii_case(eff_rel) =>
        {
            Some(ids[1].value.clone())
        }
        _ => None,
    }
}

fn extract_arg(e: &Expr, next_qmark: &mut usize) -> Option<FastArg> {
    match unwrap_nested(e) {
        Expr::Value(vw) => match &vw.value {
            Value::Placeholder(p) => {
                if p == "?" {
                    let idx = *next_qmark;
                    *next_qmark += 1;
                    Some(FastArg::Param(idx))
                } else if let Some(n) = p.strip_prefix('$').and_then(|s| s.parse::<usize>().ok())
                    && n >= 1
                {
                    Some(FastArg::Param(n - 1))
                } else {
                    None
                }
            }
            Value::Number(s, false) => s.parse::<i64>().ok().map(FastArg::LitInt),
            Value::SingleQuotedString(s) | Value::DoubleQuotedString(s) => {
                Some(FastArg::LitStr(s.clone()))
            }
            _ => None,
        },
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } => {
            if let Expr::Value(vw) = unwrap_nested(expr)
                && let Value::Number(s, false) = &vw.value
            {
                format!("-{s}").parse::<i64>().ok().map(FastArg::LitInt)
            } else {
                None
            }
        }
        _ => None,
    }
}

fn parse_static_nonneg_usize(e: &Expr) -> Option<usize> {
    if let Expr::Value(vw) = unwrap_nested(e)
        && let Value::Number(s, false) = &vw.value
    {
        return s.parse::<usize>().ok();
    }
    None
}

fn parse_raw_proj(items: &[SelectItem], eff_rel: &str) -> Option<RawProj> {
    if items.len() == 1 && matches!(items[0], SelectItem::Wildcard(_)) {
        return Some(RawProj::Star);
    }
    let mut cols = Vec::with_capacity(items.len());
    for it in items {
        let (e, alias) = match it {
            SelectItem::UnnamedExpr(e) => (e, None),
            SelectItem::ExprWithAlias { expr, alias } => (expr, Some(ident_name(alias))),
            _ => return None,
        };
        let cn = extract_col_name_for_rel(e, eff_rel)?;
        let out_name = alias.unwrap_or_else(|| cn.clone());
        cols.push((cn, out_name));
    }
    (!cols.is_empty()).then_some(RawProj::Cols(cols))
}

fn extract_inv_eq_pred(
    we: &Expr,
    eff_rel: &str,
    next_qmark: &mut usize,
) -> Option<(String, String, usize, FastArg)> {
    let Expr::BinaryOp {
        left,
        op: BinaryOperator::Eq,
        right,
    } = unwrap_nested(we)
    else {
        return None;
    };
    // BUG-112: Inverted indexes always use binary collation; reject conflicting explicit collations.
    if explicit_collation_conflicts(left, Collation::Utf8mb4Bin)
        || explicit_collation_conflicts(right, Collation::Utf8mb4Bin)
    {
        return None;
    }
    let try_side =
        |je: &Expr, ve: &Expr, nq: &mut usize| -> Option<(String, String, usize, FastArg)> {
            // Identify the column name inside JSON_UNQUOTE(JSON_EXTRACT(col, '$.path')) or col->>'$.path'.
            let json_col = extract_json_col_name(je, eff_rel)?;
            let (norm_path, path_depth, true, false) =
                extract_json_path_ref(je, Some(eff_rel), &json_col)?
            else {
                return None;
            };
            // BUG-Q4: array paths (`$.tags[0]` -> `$.tags[*]`) are superset matches requiring primary-row recheck.
            if norm_path.contains("[*]") {
                return None;
            }
            let arg = extract_arg(ve, nq)?;
            Some((json_col, norm_path, path_depth, arg))
        };
    let mut nq = *next_qmark;
    if let Some(hit) = try_side(left, right, &mut nq) {
        *next_qmark = nq;
        return Some(hit);
    }
    let mut nq = *next_qmark;
    if let Some(hit) = try_side(right, left, &mut nq) {
        *next_qmark = nq;
        return Some(hit);
    }
    None
}

fn extract_json_col_name(e: &Expr, eff_rel: &str) -> Option<String> {
    match unwrap_nested(e) {
        Expr::BinaryOp {
            left,
            op: BinaryOperator::LongArrow,
            ..
        } => extract_col_name_for_rel(left, eff_rel),
        Expr::JsonAccess { value, .. } => extract_col_name_for_rel(value, eff_rel),
        Expr::Function(f) => {
            let fname = object_name_last(&f.name);
            let sqlparser::ast::FunctionArguments::List(ref l) = f.args else {
                return None;
            };
            if fname.eq_ignore_ascii_case("JSON_UNQUOTE") && l.args.len() == 1 {
                let sqlparser::ast::FunctionArg::Unnamed(sqlparser::ast::FunctionArgExpr::Expr(
                    ref inner,
                )) = l.args[0]
                else {
                    return None;
                };
                return extract_json_col_name(inner, eff_rel);
            }
            if fname.eq_ignore_ascii_case("JSON_EXTRACT") && l.args.len() == 2 {
                let sqlparser::ast::FunctionArg::Unnamed(sqlparser::ast::FunctionArgExpr::Expr(
                    ref col_e,
                )) = l.args[0]
                else {
                    return None;
                };
                return extract_col_name_for_rel(col_e, eff_rel);
            }
            None
        }
        _ => None,
    }
}

pub(crate) fn compile_fast_read(parsed: &ParsedSql) -> Option<FastReadTemplate> {
    if parsed.extended.is_some() || parsed.statements.len() != 1 {
        return None;
    }
    let Statement::Query(q) = &parsed.statements[0] else {
        return None;
    };
    if q.with.is_some()
        || !q.locks.is_empty()
        || q.fetch.is_some()
        || q.for_clause.is_some()
        || q.settings.is_some()
        || q.format_clause.is_some()
        || !q.pipe_operators.is_empty()
    {
        return None;
    }
    let SetExpr::Select(sel) = q.body.as_ref() else {
        return None;
    };
    // BUG-119: Reject all unsupported or non-trivial SELECT clauses so the full executor raises
    // `DbError::Unsupported` (or executes them) instead of silently ignoring them.
    if sel.from.len() != 1
        || !sel.from[0].joins.is_empty()
        || sel.distinct.is_some()
        || sel.having.is_some()
        || sel.selection.is_none()
        || sel.qualify.is_some()
        || sel.top.is_some()
        || sel.prewhere.is_some()
        || !sel.named_window.is_empty()
        || sel.into.is_some()
        || !sel.lateral_views.is_empty()
        || !sel.cluster_by.is_empty()
        || !sel.distribute_by.is_empty()
        || !sel.sort_by.is_empty()
    {
        return None;
    }
    if let GroupByExpr::Expressions(ge, mods) = &sel.group_by
        && (!ge.is_empty() || !mods.is_empty())
    {
        return None;
    } else if matches!(sel.group_by, GroupByExpr::All(_)) {
        return None;
    }
    let TableFactor::Table { name, alias, .. } = &sel.from[0].relation else {
        return None;
    };
    if alias.as_ref().is_some_and(|a| !a.columns.is_empty()) {
        return None;
    }
    let (explicit_db, table_name) = match name.0.as_slice() {
        [t] => (None, t.to_string().trim_matches('`').to_string()),
        [d, t] => {
            let db = d.to_string().trim_matches('`').to_string();
            if db.eq_ignore_ascii_case("information_schema") {
                return None;
            }
            (Some(db), t.to_string().trim_matches('`').to_string())
        }
        _ => return None,
    };
    let eff_rel = alias
        .as_ref()
        .map(|a| ident_name(&a.name))
        .unwrap_or_else(|| table_name.clone());

    let (offset, limit) = match &q.limit_clause {
        None => (0, None),
        Some(LimitClause::LimitOffset {
            limit,
            offset,
            limit_by,
            ..
        }) => {
            if !limit_by.is_empty() {
                return None;
            }
            let lim = match limit {
                Some(l) => Some(parse_static_nonneg_usize(l)?),
                None => None,
            };
            let off = match offset {
                Some(o) => parse_static_nonneg_usize(&o.value)?,
                None => 0,
            };
            (off, lim)
        }
        Some(LimitClause::OffsetCommaLimit { offset, limit }) => (
            parse_static_nonneg_usize(offset)?,
            Some(parse_static_nonneg_usize(limit)?),
        ),
    };

    let we = sel.selection.as_ref()?;
    let mut next_qmark = 0usize;

    // 1) Covering Inverted Index equality (`W7a` pattern): no ORDER BY.
    if q.order_by.is_none()
        && let Some((json_col, norm_path, path_depth, arg)) =
            extract_inv_eq_pred(we, &eff_rel, &mut next_qmark)
    {
        let mut projs = Vec::with_capacity(sel.projection.len());
        let mut ok = !sel.projection.is_empty();
        for it in &sel.projection {
            let (e, alias) = match it {
                SelectItem::UnnamedExpr(e) => (e, None),
                SelectItem::ExprWithAlias { expr, alias } => (expr, Some(ident_name(alias))),
                _ => {
                    ok = false;
                    break;
                }
            };
            if let Some(cn) = extract_col_name_for_rel(e, &eff_rel) {
                let out_name = alias.unwrap_or_else(|| cn.clone());
                projs.push(RawInvProj::Col(cn, out_name));
            } else if !explicit_collation_conflicts(e, Collation::Utf8mb4Bin)
                && let Some((np, _, true, false)) =
                    extract_json_path_ref(e, Some(&eff_rel), &json_col)
                && np == norm_path
            {
                let out_name = alias.unwrap_or_else(|| e.to_string());
                projs.push(RawInvProj::JsonPath(out_name));
            } else {
                ok = false;
                break;
            }
        }
        if ok {
            let min_params = match arg {
                FastArg::Param(i) => i + 1,
                _ => 0,
            };
            return Some(FastReadTemplate {
                explicit_db,
                table_name,
                kind: FastKind::CoveringInvEq {
                    projs,
                    json_col,
                    norm_path,
                    path_depth,
                    arg,
                },
                limit,
                offset,
                min_params,
                cache: RwLock::new(None),
            });
        }
    }

    // 2) Column-projection patterns: SingleColEq (`W1a`/`W1b`/`W7b`), PkMultiGet (`W8a`), PkRangeLimit (`W5`).
    let proj = parse_raw_proj(&sel.projection, &eff_rel)?;
    next_qmark = 0;

    match unwrap_nested(we) {
        Expr::BinaryOp {
            left,
            op: BinaryOperator::Eq,
            right,
        } if q.order_by.is_none() => {
            let (where_col, arg) = if let Some(c) = extract_col_name_for_rel(left, &eff_rel) {
                (c, extract_arg(right, &mut next_qmark)?)
            } else {
                let c = extract_col_name_for_rel(right, &eff_rel)?;
                (c, extract_arg(left, &mut next_qmark)?)
            };
            let min_params = match arg {
                FastArg::Param(i) => i + 1,
                _ => 0,
            };
            Some(FastReadTemplate {
                explicit_db,
                table_name,
                kind: FastKind::SingleColEq {
                    proj,
                    where_col,
                    arg,
                },
                limit,
                offset,
                min_params,
                cache: RwLock::new(None),
            })
        }
        Expr::In {
            expr,
            target: InTarget::List(list),
            negated: false,
            ..
        } if q.order_by.is_none() && !list.is_empty() && list.len() <= 1024 => {
            let where_col = extract_col_name_for_rel(expr, &eff_rel)?;
            let mut args = Vec::with_capacity(list.len());
            let mut min_params = 0usize;
            for item in list {
                let a = extract_arg(item, &mut next_qmark)?;
                if let FastArg::Param(i) = a {
                    min_params = min_params.max(i + 1);
                }
                args.push(a);
            }
            Some(FastReadTemplate {
                explicit_db,
                table_name,
                kind: FastKind::PkMultiGet {
                    proj,
                    where_col,
                    args,
                },
                limit,
                offset,
                min_params,
                cache: RwLock::new(None),
            })
        }
        Expr::Between {
            expr,
            negated: false,
            low,
            high,
        } => {
            let where_col = extract_col_name_for_rel(expr, &eff_rel)?;
            let reverse = match &q.order_by {
                None => false,
                Some(ob) => {
                    let OrderByKind::Expressions(ref oes) = ob.kind else {
                        return None;
                    };
                    if oes.len() != 1 || oes[0].options.nulls_first.is_some() {
                        return None;
                    }
                    // BUG-132: Unqualified `ORDER BY id` is shadowed by explicit `SELECT v AS id`;
                    // fall back to full executor when any output alias shadows the ORDER BY ident.
                    if let Expr::Identifier(ob_ident) = unwrap_nested(&oes[0].expr)
                        && let RawProj::Cols(ref cols) = proj
                        && cols.iter().any(|(cn, out_name)| {
                            out_name.eq_ignore_ascii_case(&ob_ident.value)
                                && !cn.eq_ignore_ascii_case(out_name)
                        })
                    {
                        return None;
                    }
                    let ob_col = extract_col_name_for_rel(&oes[0].expr, &eff_rel)?;
                    if !ob_col.eq_ignore_ascii_case(&where_col) {
                        return None;
                    }
                    matches!(oes[0].options.sort, Some(OrderBySort::Desc))
                }
            };
            let lo = extract_arg(low, &mut next_qmark)?;
            let hi = extract_arg(high, &mut next_qmark)?;
            let mut min_params = 0usize;
            for a in [&lo, &hi] {
                if let FastArg::Param(i) = *a {
                    min_params = min_params.max(i + 1);
                }
            }
            Some(FastReadTemplate {
                explicit_db,
                table_name,
                kind: FastKind::PkRangeLimit {
                    proj,
                    where_col,
                    lo,
                    hi,
                    reverse,
                },
                limit,
                offset,
                min_params,
                cache: RwLock::new(None),
            })
        }
        _ => None,
    }
}

#[inline]
fn is_plain_signed_int(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt
    )
}

#[inline]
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

#[inline]
fn int_fits_type(v: i64, dt: &DataType) -> bool {
    match dt {
        DataType::TinyInt => (i8::MIN as i64..=i8::MAX as i64).contains(&v),
        DataType::SmallInt => (i16::MIN as i64..=i16::MAX as i64).contains(&v),
        DataType::Int => (i32::MIN as i64..=i32::MAX as i64).contains(&v),
        DataType::BigInt => true,
        _ => false,
    }
}

#[inline]
fn eval_int_arg(arg: &FastArg, params: &[Datum], dt: &DataType) -> Option<i64> {
    let v = match arg {
        FastArg::LitInt(i) => *i,
        FastArg::Param(idx) => match params.get(*idx)? {
            Datum::Int64(i) => *i,
            Datum::UInt64(u) => i64::try_from(*u).ok()?,
            _ => return None,
        },
        FastArg::LitStr(_) => return None,
    };
    int_fits_type(v, dt).then_some(v)
}

#[inline]
fn eval_str_arg<'a>(arg: &'a FastArg, params: &'a [Datum]) -> Option<&'a str> {
    match arg {
        FastArg::LitStr(s) => Some(s.as_str()),
        FastArg::Param(idx) => match params.get(*idx)? {
            Datum::String(s) => Some(s.as_str()),
            _ => None,
        },
        FastArg::LitInt(_) => None,
    }
}

#[inline]
fn eval_typed_eq_arg(arg: &FastArg, params: &[Datum], dt: &DataType) -> Option<Datum> {
    match dt {
        DataType::Varchar(_) | DataType::Text => {
            eval_str_arg(arg, params).map(|s| Datum::String(s.to_owned()))
        }
        dt if is_plain_signed_int(dt) => eval_int_arg(arg, params, dt).map(Datum::Int64),
        _ => None,
    }
}

fn build_table_scan(
    schema: &TableSchema,
    proj: &RawProj,
    where_col: &str,
) -> Option<ResolvedTableScan> {
    if schema.primary_key.len() != 1
        || schema
            .columns
            .iter()
            .any(|c| c.generated.as_ref().is_some_and(|g| !g.stored))
    {
        return None;
    }
    let pk_ci = schema.pk_col_indices()[0];
    if !schema.columns[pk_ci].name.eq_ignore_ascii_case(where_col)
        || !is_plain_signed_int(&schema.columns[pk_ci].data_type)
    {
        return None;
    }
    let mut proj_cols = Vec::new();
    let mut columns = Vec::new();
    let mut col_needed = vec![false; schema.columns.len()];
    match proj {
        RawProj::Star => {
            for (ci, col) in schema.columns.iter().enumerate() {
                if schema.has_implicit_rowid && col.name == "_rowid" {
                    continue;
                }
                proj_cols.push(ci);
                col_needed[ci] = true;
                columns.push(ColumnMeta {
                    name: col.name.clone(),
                    data_type: col.data_type.to_string(),
                });
            }
        }
        RawProj::Cols(list) => {
            for (cn, out_name) in list {
                let ci = schema.column_index(cn)?;
                proj_cols.push(ci);
                col_needed[ci] = true;
                columns.push(ColumnMeta {
                    name: out_name.clone(),
                    data_type: schema.columns[ci].data_type.to_string(),
                });
            }
        }
    }
    let is_identity_prefix = proj_cols.windows(2).all(|w| w[0] < w[1]);
    Some(ResolvedTableScan {
        table_name: schema.name.clone(),
        table_id: schema.table_id,
        pk_type: schema.columns[pk_ci].data_type.clone(),
        schema_col_count: schema.columns.len(),
        proj_cols,
        col_needed,
        is_identity_prefix,
        columns,
    })
}

fn resolve_plan_for_schema(tpl: &FastReadTemplate, schema: &TableSchema) -> ResolvedPlan {
    match &tpl.kind {
        FastKind::SingleColEq {
            proj, where_col, ..
        } => {
            if let Some(ts) = build_table_scan(schema, proj, where_col) {
                return ResolvedPlan::PkPointGet(ts);
            }
            // Otherwise check single-column covering B-Tree equality (`W7b`).
            let RawProj::Cols(proj_list) = proj else {
                return ResolvedPlan::Unsupported;
            };
            let Some(idx_ci) = schema.column_index(where_col) else {
                return ResolvedPlan::Unsupported;
            };
            let idx_col = &schema.columns[idx_ci];
            if idx_col.generated.as_ref().is_some_and(|g| !g.stored) {
                return ResolvedPlan::Unsupported;
            }
            let pk_indices = schema.pk_col_indices();
            if pk_indices.is_empty()
                || !pk_indices
                    .iter()
                    .all(|&ci| is_covering_lossless_col(&schema.columns[ci]))
            {
                return ResolvedPlan::Unsupported;
            }
            let Some(index) = schema.indexes.iter().find(|ix| {
                ix.state == IndexState::Ready
                    && matches!(ix.kind, IndexKind::BTree)
                    && ix.columns.len() == 1
                    && ix.columns[0].eq_ignore_ascii_case(where_col)
            }) else {
                return ResolvedPlan::Unsupported;
            };
            let (mut projs, mut columns, mut needs_idx_val) = (
                Vec::with_capacity(proj_list.len()),
                Vec::with_capacity(proj_list.len()),
                false,
            );
            for (cn, out_name) in proj_list {
                let Some(ci) = schema.column_index(cn) else {
                    return ResolvedPlan::Unsupported;
                };
                if let Some(pk_pos) = pk_indices.iter().position(|&p| p == ci) {
                    projs.push(CovProj::PkPos(pk_pos));
                } else if ci == idx_ci {
                    projs.push(CovProj::EqVal);
                    needs_idx_val = true;
                } else {
                    return ResolvedPlan::Unsupported;
                }
                columns.push(ColumnMeta {
                    name: out_name.clone(),
                    data_type: schema.columns[ci].data_type.to_string(),
                });
            }
            // Lossless covering check: exact-collation cols are always lossless; normalized
            // non-unique VARCHAR/TEXT cols carry their original value in the index entry value
            // (`[1]` = exact normalized, `[2]||orig` = original UTF-8).
            let normalized_supported =
                matches!(idx_col.data_type, DataType::Varchar(_) | DataType::Text)
                    && idx_col.collation.normalizes_keys()
                    && (!needs_idx_val || !index.is_unique);
            if !is_covering_lossless_col(idx_col) && !normalized_supported {
                return ResolvedPlan::Unsupported;
            }
            ResolvedPlan::CoveringBTreeEq(ResolvedBTreeEq {
                table_name: schema.name.clone(),
                table_id: schema.table_id,
                index_id: index.index_id,
                is_unique: index.is_unique,
                col_type: idx_col.data_type.clone(),
                collation: idx_col.collation,
                needs_idx_val,
                pk_len: pk_indices.len(),
                projs,
                columns,
            })
        }
        FastKind::PkMultiGet {
            proj, where_col, ..
        } => build_table_scan(schema, proj, where_col)
            .map(ResolvedPlan::PkMultiGet)
            .unwrap_or(ResolvedPlan::Unsupported),
        FastKind::PkRangeLimit {
            proj, where_col, ..
        } => build_table_scan(schema, proj, where_col)
            .map(ResolvedPlan::PkRangeLimit)
            .unwrap_or(ResolvedPlan::Unsupported),
        FastKind::CoveringInvEq {
            projs: raw_projs,
            json_col,
            norm_path,
            path_depth,
            ..
        } => {
            let pk_indices = schema.pk_col_indices();
            if pk_indices.is_empty()
                || !pk_indices
                    .iter()
                    .all(|&ci| is_covering_lossless_col(&schema.columns[ci]))
            {
                return ResolvedPlan::Unsupported;
            }
            // BUG-111: Verify `path_covered(norm_path, path_depth, opts)` (`max_depth` and
            // `exclude_paths`) before using an inverted index for covering reads.
            let Some(index) = schema.indexes.iter().find(|ix| {
                ix.state == IndexState::Ready
                    && matches!(
                        ix.kind,
                        IndexKind::Inverted(ref opts) if path_covered(norm_path, *path_depth, opts)
                    )
                    && ix.columns.len() == 1
                    && ix.columns[0].eq_ignore_ascii_case(json_col)
            }) else {
                return ResolvedPlan::Unsupported;
            };
            let (mut projs, mut columns) = (
                Vec::with_capacity(raw_projs.len()),
                Vec::with_capacity(raw_projs.len()),
            );
            for item in raw_projs {
                match item {
                    RawInvProj::Col(cn, out_name) => {
                        let Some(ci) = schema.column_index(cn) else {
                            return ResolvedPlan::Unsupported;
                        };
                        let Some(pk_pos) = pk_indices.iter().position(|&p| p == ci) else {
                            return ResolvedPlan::Unsupported;
                        };
                        projs.push(CovProj::PkPos(pk_pos));
                        columns.push(ColumnMeta {
                            name: out_name.clone(),
                            data_type: schema.columns[ci].data_type.to_string(),
                        });
                    }
                    RawInvProj::JsonPath(out_name) => {
                        projs.push(CovProj::EqVal);
                        columns.push(ColumnMeta {
                            name: out_name.clone(),
                            data_type: "TEXT".into(),
                        });
                    }
                }
            }
            ResolvedPlan::CoveringInvEq(ResolvedInvEq {
                table_name: schema.name.clone(),
                table_id: schema.table_id,
                index_id: index.index_id,
                norm_path: norm_path.clone(),
                cached_path_id: AtomicU64::new(0),
                pk_len: pk_indices.len(),
                projs,
                columns,
            })
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn execute_fast_read(
    tpl: &FastReadTemplate,
    engine: &Arc<dyn StorageEngine>,
    catalog: &Arc<CatalogManager>,
    tenant_mem_reg: &TenantMemRegistry,
    tenant: &TenantContext,
    database: &str,
    snap_lsn: Lsn,
    params: &[Datum],
    deadline: Instant,
) -> DbResult<Option<ExecutionOutput>> {
    if params.len() != tpl.min_params {
        return Ok(None);
    }
    let eff_db = tpl.explicit_db.as_deref().unwrap_or(database);
    let tid = tenant.tenant_id;
    catalog
        .table_locks
        .check(tid, eff_db, &tpl.table_name, false)?;
    let max_scan = tenant.quota.max_scan_rows as usize;
    if max_scan == 0 {
        return Ok(None);
    }
    let (ep, clsn) = engine.tenant_catalog_meta(tid);
    if snap_lsn < clsn {
        return Ok(None);
    }
    let entry = {
        let hit = tpl.cache.read().unwrap_or_else(|e| e.into_inner()).clone();
        if let Some(e) = hit
            && e.tid == tid
            && e.catalog_epoch == ep
            && e.db_lower.eq_ignore_ascii_case(eff_db)
        {
            e
        } else {
            // Check views first so a view shadowing a table never takes the base-table fast path.
            if catalog
                .get_view_at(tid, eff_db, &tpl.table_name, None, Some(snap_lsn))
                .await?
                .is_some()
            {
                return Ok(None);
            }
            let Some(schema) = catalog
                .get_table_arc_at(tid, eff_db, &tpl.table_name, None, Some(snap_lsn))
                .await?
            else {
                return Ok(None);
            };
            let plan = resolve_plan_for_schema(tpl, &schema);
            let e = Arc::new(ResolvedCacheEntry {
                tid,
                db_lower: eff_db.to_ascii_lowercase(),
                catalog_epoch: ep,
                plan,
            });
            *tpl.cache.write().unwrap_or_else(|e| e.into_inner()) = Some(e.clone());
            e
        }
    };

    let scoped = TenantScopedStorage::new(engine.clone(), tid);
    let mut mem_guard = FastMemGuard::new(tenant, tenant_mem_reg);

    match (&entry.plan, &tpl.kind) {
        (ResolvedPlan::Unsupported, _) => Ok(None),

        // W1a / W1b: Single-PK point lookup (ZERO AST clone, ZERO timeout wheel, ZERO CBO).
        (ResolvedPlan::PkPointGet(ts), FastKind::SingleColEq { arg, .. }) => {
            tenant.check_privilege(eff_db, Some(&ts.table_name), Privilege::Select)?;
            let Some(pk_val) = eval_int_arg(arg, params, &ts.pk_type) else {
                return Ok(None);
            };
            let mut rows = Vec::with_capacity(1);
            if tpl.limit != Some(0) && tpl.offset == 0 {
                let rk = encode_row_key(tid, ts.table_id, &[Datum::Int64(pk_val)]);
                if let Some(raw) = scoped.get(&rk, snap_lsn).await? {
                    let Some(row) = decode_projected_row(
                        &raw,
                        ts.schema_col_count,
                        &ts.proj_cols,
                        &ts.col_needed,
                        ts.is_identity_prefix,
                    )?
                    else {
                        return Ok(None);
                    };
                    mem_guard.charge(approx_row_bytes(&row))?;
                    rows.push(row);
                }
            }
            Ok(Some(ExecutionOutput {
                columns: ts.columns.clone(),
                rows,
                rows_affected: 0,
                last_insert_id: None,
                lsn: snap_lsn,
                new_database: None,
                executed_ddl: false,
                results: Vec::new(),
            }))
        }

        // W8a: Multi-PK `IN (?, ?, ...)` via single-snapshot `multi_get`.
        (ResolvedPlan::PkMultiGet(ts), FastKind::PkMultiGet { args, .. }) => {
            tenant.check_privilege(eff_db, Some(&ts.table_name), Privilege::Select)?;
            let mut ids = Vec::with_capacity(args.len());
            for a in args {
                let Some(v) = eval_int_arg(a, params, &ts.pk_type) else {
                    return Ok(None);
                };
                ids.push(v);
            }
            ids.sort_unstable();
            ids.dedup();
            if ids.len() > max_scan {
                return Err(DbError::QueryLimitExceeded(format!(
                    "scan exceeded max_scan_rows ({max_scan})"
                )));
            }
            if tpl.limit == Some(0) {
                return Ok(Some(ExecutionOutput {
                    columns: ts.columns.clone(),
                    rows: Vec::new(),
                    rows_affected: 0,
                    last_insert_id: None,
                    lsn: snap_lsn,
                    new_database: None,
                    executed_ddl: false,
                    results: Vec::new(),
                }));
            }
            let keys: Vec<Bytes> = ids
                .iter()
                .map(|&id| encode_row_key(tid, ts.table_id, &[Datum::Int64(id)]))
                .collect();
            let vals = scoped.multi_get(&keys, snap_lsn).await?;
            let raw_bytes: u64 = vals
                .iter()
                .filter_map(|v| v.as_ref().map(|b| (b.len() + 24) as u64))
                .sum();
            mem_guard.charge(raw_bytes)?;
            let mut rows = Vec::with_capacity(tpl.limit.unwrap_or(vals.len()).min(vals.len()));
            let mut matched = 0usize;
            for (i, raw_opt) in vals.into_iter().enumerate() {
                if i & 63 == 0 && Instant::now() >= deadline {
                    return Err(DbError::QueryLimitExceeded(
                        "query execution timeout exceeded".into(),
                    ));
                }
                let Some(raw) = raw_opt else {
                    continue;
                };
                matched += 1;
                if matched <= tpl.offset {
                    continue;
                }
                let Some(row) = decode_projected_row(
                    &raw,
                    ts.schema_col_count,
                    &ts.proj_cols,
                    &ts.col_needed,
                    ts.is_identity_prefix,
                )?
                else {
                    return Ok(None);
                };
                mem_guard.charge(approx_row_bytes(&row))?;
                rows.push(row);
                if tpl.limit.is_some_and(|l| rows.len() >= l) {
                    break;
                }
            }
            Ok(Some(ExecutionOutput {
                columns: ts.columns.clone(),
                rows,
                rows_affected: 0,
                last_insert_id: None,
                lsn: snap_lsn,
                new_database: None,
                executed_ddl: false,
                results: Vec::new(),
            }))
        }

        // W5: PK range scan with optional `ORDER BY pk [ASC|DESC] LIMIT N [OFFSET M]`.
        (
            ResolvedPlan::PkRangeLimit(ts),
            FastKind::PkRangeLimit {
                lo, hi, reverse, ..
            },
        ) => {
            tenant.check_privilege(eff_db, Some(&ts.table_name), Privilege::Select)?;
            let Some(lo_v) = eval_int_arg(lo, params, &ts.pk_type) else {
                return Ok(None);
            };
            let Some(hi_v) = eval_int_arg(hi, params, &ts.pk_type) else {
                return Ok(None);
            };
            if lo_v > hi_v || tpl.limit == Some(0) {
                return Ok(Some(ExecutionOutput {
                    columns: ts.columns.clone(),
                    rows: Vec::new(),
                    rows_affected: 0,
                    last_insert_id: None,
                    lsn: snap_lsn,
                    new_database: None,
                    executed_ddl: false,
                    results: Vec::new(),
                }));
            }
            let start_k = encode_row_key(tid, ts.table_id, &[Datum::Int64(lo_v)]);
            let hi_k = encode_row_key(tid, ts.table_id, &[Datum::Int64(hi_v)]);
            let Some(end_k) = prefix_end(&hi_k) else {
                return Ok(None);
            };
            let need = tpl.limit.map(|l| tpl.offset.saturating_add(l));
            let scan_cap = need
                .map(|n| n.min(max_scan.saturating_add(1)))
                .unwrap_or(max_scan.saturating_add(1));
            let kvs = scoped
                .scan_ordered(&start_k, &end_k, snap_lsn, Some(scan_cap), *reverse)
                .await?;
            if kvs.len() > max_scan {
                return Err(DbError::QueryLimitExceeded(format!(
                    "scan exceeded max_scan_rows ({max_scan})"
                )));
            }
            let raw_bytes: u64 = kvs
                .iter()
                .map(|(k, v)| (k.len() + v.len() + 32) as u64)
                .sum();
            mem_guard.charge(raw_bytes)?;
            let mut rows = Vec::with_capacity(
                tpl.limit
                    .unwrap_or(kvs.len())
                    .min(kvs.len().saturating_sub(tpl.offset)),
            );
            for (i, (_, raw)) in kvs.iter().skip(tpl.offset).enumerate() {
                if i & 63 == 0 && Instant::now() >= deadline {
                    return Err(DbError::QueryLimitExceeded(
                        "query execution timeout exceeded".into(),
                    ));
                }
                let Some(row) = decode_projected_row(
                    raw,
                    ts.schema_col_count,
                    &ts.proj_cols,
                    &ts.col_needed,
                    ts.is_identity_prefix,
                )?
                else {
                    return Ok(None);
                };
                mem_guard.charge(approx_row_bytes(&row))?;
                rows.push(row);
                if tpl.limit.is_some_and(|l| rows.len() >= l) {
                    break;
                }
            }
            Ok(Some(ExecutionOutput {
                columns: ts.columns.clone(),
                rows,
                rows_affected: 0,
                last_insert_id: None,
                lsn: snap_lsn,
                new_database: None,
                executed_ddl: false,
                results: Vec::new(),
            }))
        }

        // W7a: Covering Inverted Index equality with cached `path_id` + zero-clone `visit_puts`.
        (ResolvedPlan::CoveringInvEq(inv), FastKind::CoveringInvEq { arg, .. }) => {
            tenant.check_privilege(eff_db, Some(&inv.table_name), Privilege::Select)?;
            let Some(eq_str) = eval_str_arg(arg, params) else {
                return Ok(None);
            };
            // C-6.4: unquoted `->>` can stringify JSON numbers/booleans/null/objects/arrays, which are
            // not stored under `CanonicalJsonVal::String`; fall back to general path for those values.
            let trimmed = eq_str.trim();
            if matches!(trimmed, "true" | "false" | "null")
                || trimmed.starts_with('{')
                || trimmed.starts_with('[')
                || trimmed.parse::<f64>().is_ok()
            {
                return Ok(None);
            }
            if tpl.limit == Some(0) {
                return Ok(Some(ExecutionOutput {
                    columns: inv.columns.clone(),
                    rows: Vec::new(),
                    rows_affected: 0,
                    last_insert_id: None,
                    lsn: snap_lsn,
                    new_database: None,
                    executed_ddl: false,
                    results: Vec::new(),
                }));
            }
            let cached = inv.cached_path_id.load(Ordering::Acquire);
            let pid = if cached != 0 {
                (cached - 1) as u32
            } else {
                let Some(p) = catalog
                    .lookup_path_id_at(
                        tid,
                        inv.table_id,
                        inv.index_id,
                        &inv.norm_path,
                        None,
                        Some(snap_lsn),
                    )
                    .await?
                else {
                    return Ok(Some(ExecutionOutput {
                        columns: inv.columns.clone(),
                        rows: Vec::new(),
                        rows_affected: 0,
                        last_insert_id: None,
                        lsn: snap_lsn,
                        new_database: None,
                        executed_ddl: false,
                        results: Vec::new(),
                    }));
                };
                inv.cached_path_id
                    .store(u64::from(p) + 1, Ordering::Release);
                p
            };
            let cval = CanonicalJsonVal::String(eq_str.to_owned());
            let pfx = encode_inverted_val_prefix(tid, inv.table_id, inv.index_id, pid, &cval);
            let end = prefix_end(&pfx).unwrap();
            let mut rows = Vec::with_capacity(tpl.limit.unwrap_or(16).min(1024));
            let mut seen = 0usize;
            let pk_len = inv.pk_len;
            let limit_n = tpl.limit;
            let offset_n = tpl.offset;
            let projs = &inv.projs;
            let eq_datum = Datum::String(eq_str.to_owned());
            scoped
                .visit_puts(&pfx, &end, snap_lsn, &mut |k, _| {
                    seen += 1;
                    if seen & 63 == 0 && Instant::now() >= deadline {
                        return Err(DbError::QueryLimitExceeded(
                            "query execution timeout exceeded".into(),
                        ));
                    }
                    if seen > max_scan {
                        return Err(DbError::QueryLimitExceeded(format!(
                            "scan exceeded max_scan_rows ({max_scan})"
                        )));
                    }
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
                    for &p in projs {
                        match p {
                            CovProj::PkPos(pos) => row.push(pk_vals[pos].clone()),
                            CovProj::EqVal => row.push(eq_datum.clone()),
                        }
                    }
                    mem_guard.charge(approx_row_bytes(&row))?;
                    rows.push(row);
                    Ok(limit_n.is_none_or(|l| rows.len() < l))
                })
                .await?;
            Ok(Some(ExecutionOutput {
                columns: inv.columns.clone(),
                rows,
                rows_affected: 0,
                last_insert_id: None,
                lsn: snap_lsn,
                new_database: None,
                executed_ddl: false,
                results: Vec::new(),
            }))
        }

        // W7b: Covering B-Tree single-column equality (`SELECT id, city FROM bench_ev_idx WHERE city = ? LIMIT 10`).
        (ResolvedPlan::CoveringBTreeEq(bt), FastKind::SingleColEq { arg, .. }) => {
            tenant.check_privilege(eff_db, Some(&bt.table_name), Privilege::Select)?;
            let Some(eq_val) = eval_typed_eq_arg(arg, params, &bt.col_type) else {
                return Ok(None);
            };
            if tpl.limit == Some(0) {
                return Ok(Some(ExecutionOutput {
                    columns: bt.columns.clone(),
                    rows: Vec::new(),
                    rows_affected: 0,
                    last_insert_id: None,
                    lsn: snap_lsn,
                    new_database: None,
                    executed_ddl: false,
                    results: Vec::new(),
                }));
            }
            let normalized = bt.collation.normalizes_keys();
            let norm_val = if normalized {
                normalize_datum_for_collation(&eq_val, bt.collation)
            } else {
                eq_val.clone()
            };
            let pfx = encode_index_prefix(tid, bt.table_id, bt.index_id);
            let mut s_buf = BytesMut::with_capacity(pfx.len() + 32);
            s_buf.extend_from_slice(&pfx);
            encode_datum_memcomparable(&norm_val, &mut s_buf);
            let s = s_buf.freeze();
            let e = prefix_end(&s).unwrap();
            let mut rows = Vec::with_capacity(tpl.limit.unwrap_or(16).min(1024));
            let mut seen = 0usize;
            let mut fallback = false;
            let pk_len = bt.pk_len;
            let is_unique = bt.is_unique;
            let needs_idx_val = bt.needs_idx_val;
            let limit_n = tpl.limit;
            let offset_n = tpl.offset;
            let projs = &bt.projs;
            scoped
                .visit_puts(&s, &e, snap_lsn, &mut |k, v| {
                    seen += 1;
                    if seen & 63 == 0 && Instant::now() >= deadline {
                        return Err(DbError::QueryLimitExceeded(
                            "query execution timeout exceeded".into(),
                        ));
                    }
                    if seen > max_scan {
                        return Err(DbError::QueryLimitExceeded(format!(
                            "scan exceeded max_scan_rows ({max_scan})"
                        )));
                    }
                    if seen <= offset_n {
                        return Ok(true);
                    }
                    let idx_datum = if !needs_idx_val {
                        Datum::Null
                    } else if !normalized {
                        eq_val.clone()
                    } else {
                        match v.as_ref() {
                            [1] => norm_val.clone(),
                            [2, rest @ ..] => {
                                let orig = std::str::from_utf8(rest).map_err(|_| {
                                    DbError::Corruption("invalid utf8 in CI index payload".into())
                                })?;
                                Datum::String(orig.to_owned())
                            }
                            _ => {
                                // Legacy empty-value SST entry -> fall back cleanly to primary lookup.
                                fallback = true;
                                return Ok(false);
                            }
                        }
                    };
                    let mut pk_rem = if is_unique {
                        v.as_ref()
                    } else {
                        k.get(s.len()..)
                            .ok_or_else(|| DbError::Corruption("short btree index key".into()))?
                    };
                    let mut pk_vals = Vec::with_capacity(pk_len);
                    for _ in 0..pk_len {
                        let (d, next) = decode_datum_memcomparable(pk_rem)?;
                        rem_assign(&mut pk_rem, next);
                        pk_vals.push(d);
                    }
                    let mut row = Vec::with_capacity(projs.len());
                    for &p in projs {
                        match p {
                            CovProj::PkPos(pos) => row.push(pk_vals[pos].clone()),
                            CovProj::EqVal => row.push(idx_datum.clone()),
                        }
                    }
                    mem_guard.charge(approx_row_bytes(&row))?;
                    rows.push(row);
                    Ok(limit_n.is_none_or(|l| rows.len() < l))
                })
                .await?;
            if fallback {
                return Ok(None);
            }
            Ok(Some(ExecutionOutput {
                columns: bt.columns.clone(),
                rows,
                rows_affected: 0,
                last_insert_id: None,
                lsn: snap_lsn,
                new_database: None,
                executed_ddl: false,
                results: Vec::new(),
            }))
        }
        _ => Ok(None),
    }
}

#[inline]
fn rem_assign<'a>(dst: &mut &'a [u8], src: &'a [u8]) {
    *dst = src;
}
