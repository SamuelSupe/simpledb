//! Fast point-write template (`INSERT`/`UPDATE`/`DELETE` by PK) eliminating per-statement
//! AST cloning, `bind_params`, `hoist_uncorr`, and `CompiledPred`/`CompiledExpr` overhead
//! on hot OLTP write paths while preserving exact locking, quota, privilege, and MVCC semantics.
use super::*;
use crate::parser::ParsedSql;
use sqlparser::ast::{UnaryOperator as Uo, Value};

#[derive(Clone)]
enum FastVal {
    Lit(D),
    Param(usize),
}

impl FastVal {
    fn extract(e: &E, nq: &mut usize) -> Option<Self> {
        let mut cur = e;
        while let E::Nested(inner) = cur {
            cur = inner;
        }
        match cur {
            E::Value(vw) => match &vw.value {
                Value::Placeholder(p) if p == "?" => {
                    *nq += 1;
                    Some(Self::Param(*nq - 1))
                }
                Value::Placeholder(p) => p
                    .strip_prefix('$')?
                    .parse::<usize>()
                    .ok()?
                    .checked_sub(1)
                    .map(Self::Param),
                _ => crate::expr::eval_value(&vw.value).ok().map(Self::Lit),
            },
            E::UnaryOp { op: Uo::Minus, expr } => {
                let mut inner = expr.as_ref();
                while let E::Nested(i) = inner {
                    inner = i;
                }
                if let E::Value(vw) = inner
                    && let Value::Number(s, false) = &vw.value
                    && let Ok(v) = format!("-{s}").parse::<i64>()
                {
                    return Some(Self::Lit(D::Int64(v)));
                }
                None
            }
            _ => None,
        }
    }

    #[inline]
    fn eval<'a>(&'a self, params: &'a [D]) -> Option<&'a D> {
        match self {
            Self::Lit(d) => Some(d),
            Self::Param(i) => params.get(*i),
        }
    }
}

#[derive(Clone)]
enum FastAssign {
    Val(FastVal),
    /// Self-referencing integer delta: `col = col + delta` or `col = col - delta`.
    Delta { delta: FastVal, sub: bool },
}

impl FastAssign {
    fn extract(e: &E, target_col: &str, table: &str, alias: Option<&str>, nq: &mut usize) -> Option<Self> {
        if let Some(fv) = FastVal::extract(e, nq) {
            return Some(Self::Val(fv));
        }
        let mut cur = e;
        while let E::Nested(inner) = cur {
            cur = inner;
        }
        let E::BinaryOp { left, op, right } = cur else {
            return None;
        };
        match op {
            Bo::Plus | Bo::Minus => {
                if col_for_target(left, table, alias).is_some_and(|c| c.eq_ignore_ascii_case(target_col)) {
                    let delta = FastVal::extract(right, nq)?;
                    return Some(Self::Delta { delta, sub: matches!(op, Bo::Minus) });
                }
                if matches!(op, Bo::Plus)
                    && col_for_target(right, table, alias).is_some_and(|c| c.eq_ignore_ascii_case(target_col))
                {
                    let delta = FastVal::extract(left, nq)?;
                    return Some(Self::Delta { delta, sub: false });
                }
                None
            }
            _ => None,
        }
    }

    fn min_param(&self) -> usize {
        match self {
            Self::Val(v) | Self::Delta { delta: v, .. } => val_min_param(v),
        }
    }
}

enum FastWriteKind {
    Insert {
        db: Option<String>,
        table: String,
        columns: Vec<String>,
        values: Vec<FastVal>,
    },
    UpdatePk {
        db: Option<String>,
        table: String,
        assigns: Vec<(String, FastAssign)>,
        where_col: String,
        pk_val: FastVal,
    },
    DeletePk {
        db: Option<String>,
        table: String,
        where_col: String,
        pk_val: FastVal,
    },
}

type CachedFastSchema = Option<(TenantId, String, u64, Arc<Schema>)>;

pub(crate) struct FastWriteTemplate {
    kind: FastWriteKind,
    min_params: usize,
    /// Negative eligibility cache `(tenant_id, lower_db, catalog_epoch)` for tables whose
    /// schema structurally disqualifies this template (triggers, FKs, UNIQUE, generated, etc.).
    unsupported: std::sync::RwLock<Vec<(TenantId, String, u64)>>,
    /// Positive schema cache `(tenant_id, lower_db, catalog_epoch, Arc<TableSchema>)` used by
    /// 0/1-hop single-shard direct writes (before `ensure_snapshot`) and `/v1/tx/batch` prefetch.
    schema_cache: std::sync::RwLock<CachedFastSchema>,
}

impl FastWriteTemplate {
    fn new(kind: FastWriteKind, min_params: usize) -> Self {
        Self {
            kind,
            min_params,
            unsupported: std::sync::RwLock::new(Vec::new()),
            schema_cache: std::sync::RwLock::new(None),
        }
    }
    fn cached_schema(&self, tid: TenantId, db: &str, ep: u64) -> Option<Arc<Schema>> {
        let g = self.schema_cache.read().unwrap_or_else(|e| e.into_inner());
        g.as_ref()
            .filter(|(t, d, e, _)| *t == tid && *e == ep && d.eq_ignore_ascii_case(db))
            .map(|(_, _, _, s)| s.clone())
    }
    fn store_schema(&self, tid: TenantId, db: &str, ep: u64, schema: &Arc<Schema>) {
        let mut g = self.schema_cache.write().unwrap_or_else(|e| e.into_inner());
        *g = Some((tid, db.to_ascii_lowercase(), ep, schema.clone()));
    }
    fn is_unsupported(&self, tid: TenantId, db: &str, ep: u64) -> bool {
        let g = self.unsupported.read().unwrap_or_else(|e| e.into_inner());
        g.iter().any(|(t, d, e)| *t == tid && *e == ep && d.eq_ignore_ascii_case(db))
    }
    fn mark_unsupported(&self, tid: TenantId, db: &str, ep: u64) {
        let low = db.to_ascii_lowercase();
        let mut g = self.unsupported.write().unwrap_or_else(|e| e.into_inner());
        g.retain(|(t, d, _)| !(*t == tid && *d == low));
        if g.len() >= 16 { g.remove(0); }
        g.push((tid, low, ep));
    }
}

fn split_obj_name(obj: &ObjectName) -> Option<(Option<String>, String)> {
    match obj.0.as_slice() {
        [t] => Some((None, ident_name(t.as_ident()?))),
        [d, t] => Some((Some(ident_name(d.as_ident()?)), ident_name(t.as_ident()?))),
        _ => None,
    }
}

fn col_for_target(e: &E, table: &str, alias: Option<&str>) -> Option<String> {
    let mut cur = e;
    while let E::Nested(i) = cur {
        cur = i;
    }
    let rel = alias.unwrap_or(table);
    match cur {
        E::Identifier(id) => Some(id.value.clone()),
        E::CompoundIdentifier(parts)
            if parts.len() == 2 && parts[0].value.eq_ignore_ascii_case(rel) =>
        {
            Some(parts[1].value.clone())
        }
        _ => None,
    }
}

fn extract_pk_eq(we: &E, table: &str, alias: Option<&str>, nq: &mut usize) -> Option<(String, FastVal)> {
    let mut cur = we;
    while let E::Nested(i) = cur {
        cur = i;
    }
    let E::BinaryOp {
        left,
        op: Bo::Eq,
        right,
    } = cur
    else {
        return None;
    };
    if let Some(c) = col_for_target(left, table, alias) {
        Some((c, FastVal::extract(right, nq)?))
    } else {
        Some((
            col_for_target(right, table, alias)?,
            FastVal::extract(left, nq)?,
        ))
    }
}

fn val_min_param(v: &FastVal) -> usize {
    match *v {
        FastVal::Param(i) => i + 1,
        FastVal::Lit(_) => 0,
    }
}

pub(crate) fn compile_fast_write(parsed: &ParsedSql) -> Option<FastWriteTemplate> {
    if parsed.extended.is_some()
        || parsed.dml_ignore
        || parsed.statements.len() != 1
    {
        return None;
    }
    let mut nq = 0usize;
    match &parsed.statements[0] {
        Stmt::Insert(ins) => {
            if ins.on.is_some()
                || ins.ignore
                || ins.replace_into
                || ins.returning.is_some()
                || !ins.assignments.is_empty()
                || ins.partitioned.is_some()
            {
                return None;
            }
            let TableObject::TableName(tn) = &ins.table else {
                return None;
            };
            let (db, table) = split_obj_name(tn)?;
            let src = ins.source.as_ref()?;
            let Se::Values(vals) = &*src.body else {
                return None;
            };
            if vals.rows.len() != 1 {
                return None;
            }
            let columns: Vec<String> = ins.columns.iter().map(object_name_last).collect();
            let mut values = Vec::with_capacity(vals.rows[0].content.len());
            let mut min_params = 0usize;
            for expr in &vals.rows[0].content {
                let fv = FastVal::extract(expr, &mut nq)?;
                min_params = min_params.max(val_min_param(&fv));
                values.push(fv);
            }
            Some(FastWriteTemplate::new(
                FastWriteKind::Insert {
                    db,
                    table,
                    columns,
                    values,
                },
                min_params,
            ))
        }
        Stmt::Update(u) => {
            if !u.table.joins.is_empty()
                || u.from.is_some()
                || u.returning.is_some()
                || u.limit.is_some()
                || !u.order_by.is_empty()
                || u.or.is_some()
                || u.assignments.is_empty()
            {
                return None;
            }
            let Tf::Table { name, alias, .. } = &u.table.relation else {
                return None;
            };
            let (db, table) = split_obj_name(name)?;
            let al = alias.as_ref().map(|a| ident_name(&a.name));
            let rel = al.as_deref().unwrap_or(&table);
            let mut assigns = Vec::with_capacity(u.assignments.len());
            let mut min_params = 0usize;
            for a in &u.assignments {
                let cn = assignment_col(&a.target, Some(rel)).ok()?;
                let fa = FastAssign::extract(&a.value, &cn, &table, al.as_deref(), &mut nq)?;
                min_params = min_params.max(fa.min_param());
                assigns.push((cn, fa));
            }
            let (where_col, pk_val) = extract_pk_eq(u.selection.as_ref()?, &table, al.as_deref(), &mut nq)?;
            min_params = min_params.max(val_min_param(&pk_val));
            Some(FastWriteTemplate::new(
                FastWriteKind::UpdatePk {
                    db,
                    table,
                    assigns,
                    where_col,
                    pk_val,
                },
                min_params,
            ))
        }
        Stmt::Delete(d) => {
            if d.returning.is_some()
                || d.limit.is_some()
                || !d.order_by.is_empty()
                || d.using.is_some()
                || !d.tables.is_empty()
            {
                return None;
            }
            let tables = match &d.from {
                FromTable::WithFromKeyword(t) | FromTable::WithoutKeyword(t) => t,
            };
            if tables.len() != 1 || !tables[0].joins.is_empty() {
                return None;
            }
            let Tf::Table { name, alias, .. } = &tables[0].relation else {
                return None;
            };
            let (db, table) = split_obj_name(name)?;
            let al = alias.as_ref().map(|a| ident_name(&a.name));
            let (where_col, pk_val) = extract_pk_eq(d.selection.as_ref()?, &table, al.as_deref(), &mut nq)?;
            let min_params = val_min_param(&pk_val);
            Some(FastWriteTemplate::new(
                FastWriteKind::DeletePk {
                    db,
                    table,
                    where_col,
                    pk_val,
                },
                min_params,
            ))
        }
        _ => None,
    }
}

#[inline]
fn index_may_depend_on(idx: &simpledb_catalog::IndexDef, col_name: &str) -> bool {
    // I-IDX-COLS: Functional and MultiValued indexes store their column dependencies in
    // `expr_sql` with `idx.columns = Vec::new()`, so never bypass index maintenance for them.
    matches!(
        idx.kind,
        simpledb_catalog::IndexKind::Functional { .. }
            | simpledb_catalog::IndexKind::MultiValued { .. }
    ) || idx.columns.iter().any(|ic| ic.eq_ignore_ascii_case(col_name))
}

#[inline]
fn schema_base_fast_safe(s: &Schema) -> bool {
    !s.has_triggers
        && !s.has_inbound_fks
        && s.foreign_keys.is_empty()
        && s.check_constraints.is_empty()
        && !s.has_implicit_rowid
}

#[inline]
fn schema_has_virtual_generated(s: &Schema) -> bool {
    s.columns
        .iter()
        .any(|c| c.generated.as_ref().is_some_and(|g| !g.stored))
}

#[inline]
fn schema_has_unsupported_index_kind(s: &Schema) -> bool {
    s.indexes.iter().any(|i| {
        i.is_global
            || matches!(
                i.kind,
                simpledb_catalog::IndexKind::Functional { .. }
                    | simpledb_catalog::IndexKind::MultiValued { .. }
            )
    })
}

/// Per-operation eligibility for compiled single-row `INSERT` inside `Tx`.
/// Allows `AUTO_INCREMENT`, `ON UPDATE CURRENT_TIMESTAMP`, `STORED` generated columns,
/// and local `BTree` (including `UNIQUE`) / `Inverted` indexes.
#[inline]
fn schema_is_fast_insert_safe(s: &Schema) -> bool {
    schema_base_fast_safe(s)
        && !schema_has_virtual_generated(s)
        && !schema_has_unsupported_index_kind(s)
}

/// Eligibility for 0/1-hop direct `FastWriteOp::Insert` (single row key, no secondary indexes,
/// no `AUTO_INCREMENT` sequence reservation before snapshot). Allows `ON UPDATE CURRENT_TIMESTAMP`.
#[inline]
fn schema_is_fast_insert_direct_safe(s: &Schema) -> bool {
    schema_is_fast_insert_safe(s)
        && !s.has_generated_columns()
        && !s.columns.iter().any(|c| c.auto_increment)
        && !s.primary_key.is_empty()
        && s.indexes.is_empty()
}

/// Per-operation eligibility for compiled `UPDATE ... WHERE pk = ?`.
/// Allows `AUTO_INCREMENT`, `ON UPDATE CURRENT_TIMESTAMP`, and `UNIQUE` indexes whenever
/// NO unique-indexed column is modified (verified per-statement after resolving assignments).
#[inline]
fn schema_is_fast_update_safe(s: &Schema) -> bool {
    schema_base_fast_safe(s)
        && !s.has_generated_columns()
        && !schema_has_unsupported_index_kind(s)
}

/// Per-operation eligibility for compiled `DELETE ... WHERE pk = ?`.
/// Allows `AUTO_INCREMENT`, `ON UPDATE CURRENT_TIMESTAMP`, and `UNIQUE` indexes (properly
/// deleting all unique / secondary / inverted index entries via `delete_row_and_indexes`).
#[inline]
fn schema_is_fast_delete_safe(s: &Schema) -> bool {
    schema_base_fast_safe(s)
        && !schema_has_virtual_generated(s)
        && !schema_has_unsupported_index_kind(s)
}

/// Per-operation eligibility for `execute_fast_batch_insert` (multi-row literal `INSERT` inside `Tx`).
/// Allows `AUTO_INCREMENT`, `ON UPDATE CURRENT_TIMESTAMP`, `STORED` generated columns, and
/// local `BTree` (including `UNIQUE`) / `Inverted` indexes.
#[inline]
fn schema_is_fast_batch_safe(s: &Schema) -> bool {
    schema_base_fast_safe(s)
        && !schema_has_virtual_generated(s)
        && !schema_has_unsupported_index_kind(s)
}

/// Eligibility for 0/1-hop direct `FastWriteOp::InsertBatch` / `AsyncOneRtt` multi-row insert.
/// Allows `ON UPDATE CURRENT_TIMESTAMP` and `STORED` generated columns; delegates `AUTO_INCREMENT`
/// and `UNIQUE` / `Inverted` indexes to `execute_fast_batch_insert`.
#[inline]
fn schema_is_fast_batch_direct_safe(s: &Schema) -> bool {
    schema_is_fast_batch_safe(s)
        && !s.columns.iter().any(|c| c.auto_increment)
        && !s.primary_key.is_empty()
        && s.indexes.iter().all(|i| {
            !i.is_unique
                && i.state == Is::Ready
                && matches!(i.kind, simpledb_catalog::IndexKind::BTree)
        })
}

#[inline]
fn is_fast_pk_col_write(col: &Col) -> bool {
    matches!(
        col.data_type,
        Dt::TinyInt
            | Dt::SmallInt
            | Dt::Int
            | Dt::BigInt
            | Dt::UnsignedTinyInt
            | Dt::UnsignedSmallInt
            | Dt::UnsignedInt
            | Dt::UnsignedBigInt
    ) || (matches!(col.data_type, Dt::Varchar(_) | Dt::Text) && !col.collation.normalizes_keys())
}

/// Lossless PK coercion for `FastWriteTemplate` `WHERE pk = <val>`.
/// Rejects cross-domain values (e.g., `1.5` or `'1.5'` against an `INT` PK, or `1` against a
/// `VARCHAR` PK) so lossy `cast_column` rounding (`1.5 -> 2`) can NEVER delete/overwrite unrelated rows.
fn coerce_exact_pk_write(raw_pk: &D, pk_col: &Col) -> Option<D> {
    let same_domain = match (&pk_col.data_type, raw_pk) {
        (Dt::TinyInt | Dt::SmallInt | Dt::Int | Dt::BigInt, D::Int64(_) | D::UInt64(_)) => true,
        (
            Dt::UnsignedTinyInt | Dt::UnsignedSmallInt | Dt::UnsignedInt | Dt::UnsignedBigInt,
            D::UInt64(_),
        ) => true,
        (
            Dt::UnsignedTinyInt | Dt::UnsignedSmallInt | Dt::UnsignedInt | Dt::UnsignedBigInt,
            D::Int64(v),
        ) if *v >= 0 => true,
        (Dt::Varchar(_) | Dt::Text, D::String(_)) => true,
        _ => false,
    };
    if !same_domain {
        return None;
    }
    let pk_cast = cast_column(raw_pk, pk_col).ok()?;
    (crate::expr::cmp_datum_collation(&pk_cast, raw_pk, pk_col.collation)
        == std::cmp::Ordering::Equal)
        .then_some(pk_cast)
}

enum ResolvedAssign<'a> {
    Val(usize, &'a D),
    Delta(usize, i64, bool),
}

impl ResolvedAssign<'_> {
    #[inline]
    fn col_idx(&self) -> usize {
        match *self {
            Self::Val(ci, _) | Self::Delta(ci, _, _) => ci,
        }
    }
}

#[inline]
fn datum_exceeds_inline(v: &D, limit: usize) -> bool {
    match v {
        D::Jsonb(jb) => jb.len() > limit,
        D::Bytes(b) => b.len() > limit,
        D::String(s) => s.len() > limit,
        _ => false,
    }
}

#[inline]
fn pk_matches_where_col(schema: &Schema, where_col: &str) -> bool {
    schema.primary_key.len() == 1
        && schema.columns[schema.pk_col_indices()[0]]
            .name
            .eq_ignore_ascii_case(where_col)
        && is_fast_pk_col_write(&schema.columns[schema.pk_col_indices()[0]])
}

#[inline]
fn is_update_pk_eligible(schema: &Schema, where_col: &str) -> bool {
    schema_is_fast_update_safe(schema) && pk_matches_where_col(schema, where_col)
}

#[inline]
fn is_delete_pk_eligible(schema: &Schema, where_col: &str) -> bool {
    schema_is_fast_delete_safe(schema) && pk_matches_where_col(schema, where_col)
}

#[inline]
fn explicit_positive_auto_inc(v: &D) -> Option<u64> {
    match *v {
        D::Int64(n) if n > 0 => Some(n as u64),
        D::UInt64(n) if n > 0 => Some(n),
        _ => v
            .as_decimal()
            .and_then(|d| rust_decimal::prelude::ToPrimitive::to_u64(&d))
            .filter(|&n| n > 0),
    }
}

/// Evaluate the `ON UPDATE CURRENT_TIMESTAMP(fsp)` timestamp value for `col` matching
/// `RowMut::refresh_ts` in `dml.rs` (UTC for `TIMESTAMP`, session local time for `DATETIME`).
#[inline]
fn eval_on_update_ts(col: &Col, stmt_micros: i64) -> D {
    let p = col.on_update_precision.unwrap_or(0);
    let unit = 10_i64.pow(6 - u32::from(p));
    let raw_us = match col.data_type {
        Dt::Timestamp | Dt::TimestampFsp(_) => stmt_micros,
        _ => crate::session::time_zone().utc_to_local_micros(stmt_micros),
    };
    D::Timestamp(raw_us / unit * unit)
}

/// Return column indices with `on_update_precision.is_some()` that are NOT explicitly assigned.
fn collect_untouched_on_update_cols(schema: &Schema, resolved: &[ResolvedAssign<'_>]) -> Vec<usize> {
    let mut out = Vec::new();
    for (i, col) in schema.columns.iter().enumerate() {
        if col.on_update_precision.is_some() && !resolved.iter().any(|ra| ra.col_idx() == i) {
            out.push(i);
        }
    }
    out
}

/// Apply `ON UPDATE CURRENT_TIMESTAMP(fsp)` to untouched `on_update` columns iff `nr != or`.
fn apply_on_update_ts(
    schema: &Schema,
    or: &[D],
    nr: &mut [D],
    untouched_on_update: &[usize],
    stmt_micros: i64,
) {
    if untouched_on_update.is_empty() || or == nr {
        return;
    }
    for &ci in untouched_on_update {
        nr[ci] = eval_on_update_ts(&schema.columns[ci], stmt_micros);
    }
}

/// True iff any column modified by the `UPDATE` (explicit assignments OR auto-injected
/// `on_update_precision` columns) is referenced by any `UNIQUE` index.
fn update_touches_unique_index(
    schema: &Schema,
    resolved: &[ResolvedAssign<'_>],
    untouched_on_update: &[usize],
) -> bool {
    let any_unique = schema.indexes.iter().any(|i| i.is_unique);
    if !any_unique {
        return false;
    }
    let touches = |ci: usize| {
        let cname = &schema.columns[ci].name;
        schema
            .indexes
            .iter()
            .any(|idx| idx.is_unique && index_may_depend_on(idx, cname))
    };
    resolved.iter().any(|ra| touches(ra.col_idx()))
        || untouched_on_update.iter().any(|&ci| touches(ci))
}

/// True iff raw byte equality of the patched cell is 1-to-1 with `Datum::eq` (used when checking
/// `after_explicit != raw` to decide whether `ON UPDATE CURRENT_TIMESTAMP` must fire).
#[inline]
fn patch_has_exact_byte_eq(p: &simpledb_common::codec::RowColPatch) -> bool {
    match p {
        simpledb_common::codec::RowColPatch::IntDelta { .. } => true,
        simpledb_common::codec::RowColPatch::SetDatum { value, .. } => !matches!(
            value,
            D::Float64(_) | D::Decimal(_) | D::WideDecimal(_) | D::Jsonb(_)
        ),
    }
}

/// True iff `explicit_patches` is mathematically guaranteed to change any existing row (or error),
/// allowing leader-side `FastWriteOp::AtomicUpdate` to unconditionally inject `on_update` timestamps.
fn patches_guarantee_row_change(patches: &[simpledb_common::codec::RowColPatch]) -> bool {
    patches.iter().any(|p| {
        let simpledb_common::codec::RowColPatch::IntDelta {
            col_idx,
            delta,
            not_null: true,
            ..
        } = *p
        else {
            return false;
        };
        delta != 0
            && patches
                .iter()
                .filter(|other| match **other {
                    simpledb_common::codec::RowColPatch::IntDelta { col_idx: c, .. }
                    | simpledb_common::codec::RowColPatch::SetDatum { col_idx: c, .. } => {
                        c == col_idx
                    }
                })
                .count()
                == 1
    })
}

fn resolve_insert_targets_and_provided(
    schema: &Schema,
    columns: &[String],
    val_len: usize,
    skip_generated: bool,
    allow_dynamic_defaults: bool,
) -> Option<(Vec<usize>, Vec<bool>)> {
    let targets: Vec<usize> = if columns.is_empty() {
        schema
            .visible_columns()
            .into_iter()
            .filter(|(_, c)| !skip_generated || c.generated.is_none())
            .map(|(i, _)| i)
            .collect()
    } else {
        let mut out = Vec::with_capacity(columns.len());
        for cn in columns {
            let ci = schema.column_index(cn)?;
            if (skip_generated && schema.columns[ci].generated.is_some()) || out.contains(&ci) {
                return None;
            }
            out.push(ci);
        }
        out
    };
    if targets.len() != val_len {
        return None;
    }
    let mut provided = vec![false; schema.columns.len()];
    for &ci in &targets {
        provided[ci] = true;
    }
    if !allow_dynamic_defaults {
        for (i, c) in schema.columns.iter().enumerate() {
            if !provided[i]
                && (!skip_generated || c.generated.is_none())
                && !c.auto_increment
                && let Some(ref def_sql) = c.default_expr_sql
            {
                let ast = parse_single_expr(def_sql).ok()?;
                if !is_deterministic_expr(&ast) {
                    return None;
                }
            }
        }
    }
    Some((targets, provided))
}

enum BatchMissingDefault {
    Fixed(usize, D),
    Dynamic(usize),
}

type BatchInsertTargets = (Vec<usize>, Vec<bool>, Vec<BatchMissingDefault>);

fn resolve_batch_targets_and_defaults(
    schema: &Schema,
    columns: &[String],
    val_len: usize,
    allow_dynamic_defaults: bool,
) -> Res<Option<BatchInsertTargets>> {
    let Some((targets, provided)) = resolve_insert_targets_and_provided(
        schema,
        columns,
        val_len,
        true,
        allow_dynamic_defaults,
    ) else {
        return Ok(None);
    };
    let mut missing_defaults = Vec::new();
    for (i, col) in schema.columns.iter().enumerate() {
        if !provided[i] && col.generated.is_none() && !col.auto_increment {
            match &col.default_expr_sql {
                Some(sql) => {
                    let ast = parse_single_expr(sql)?;
                    if is_deterministic_expr(&ast) {
                        let v = cast_column_dml(&default_column_value(col)?, col)?;
                        missing_defaults.push(BatchMissingDefault::Fixed(i, v));
                    } else {
                        missing_defaults.push(BatchMissingDefault::Dynamic(i));
                    }
                }
                None => {
                    missing_defaults.push(BatchMissingDefault::Fixed(i, default_column_value(col)?));
                }
            }
        }
    }
    Ok(Some((targets, provided, missing_defaults)))
}

fn build_single_insert_row_base(
    schema: &Schema,
    targets: &[usize],
    provided: &[bool],
    values: &[FastVal],
    params: &[D],
) -> Res<Option<Vec<D>>> {
    let mut row = vec![D::Null; schema.columns.len()];
    for (&ci, fv) in targets.iter().zip(values.iter()) {
        let Some(raw_v) = fv.eval(params) else { return Ok(None); };
        row[ci] = cast_column_dml(raw_v, &schema.columns[ci])?;
    }
    for (i, col) in schema.columns.iter().enumerate() {
        if !provided[i] && col.generated.is_none() && !col.auto_increment {
            row[i] = if col.default_expr_sql.is_some() {
                cast_column_dml(&default_column_value(col)?, col)?
            } else {
                default_column_value(col)?
            };
        }
    }
    Ok(Some(row))
}

async fn populate_auto_inc_for_row(
    ctx: &Ctx<'_>,
    tx: &mut Tx,
    schema: &Schema,
    row: &mut [D],
    first_gen: &mut Option<u64>,
    last_exp: &mut Option<u64>,
) -> Res<()> {
    for (i, col) in schema.columns.iter().enumerate() {
        if col.generated.is_some() || !col.auto_increment {
            continue;
        }
        if is_auto_inc_trigger(&row[i]) {
            let next = alloc_auto_inc(ctx, tx, schema.table_id, None).await?;
            row[i] = D::UInt64(next).cast_to(&col.data_type)?;
            first_gen.get_or_insert(next);
        } else if let Some(exp) = explicit_positive_auto_inc(&row[i]) {
            alloc_auto_inc(ctx, tx, schema.table_id, Some(exp)).await?;
            *last_exp = Some(exp);
        }
    }
    Ok(())
}

fn resolve_assigns<'a>(
    schema: &Schema,
    pk_ci: usize,
    assigns: &'a [(String, FastAssign)],
    params: &'a [D],
) -> Result<Option<Vec<ResolvedAssign<'a>>>, ()> {
    let mut out = Vec::with_capacity(assigns.len());
    for (cn, fa) in assigns {
        let Some(ci) = schema.column_index(cn) else { return Err(()); };
        if ci == pk_ci || schema.columns[ci].generated.is_some() {
            return Err(());
        }
        match fa {
            FastAssign::Val(fv) => {
                let Some(rv) = fv.eval(params) else { return Ok(None); };
                out.push(ResolvedAssign::Val(ci, rv));
            }
            FastAssign::Delta { delta, sub } => {
                if !matches!(
                    schema.columns[ci].data_type,
                    Dt::TinyInt | Dt::SmallInt | Dt::MediumInt | Dt::Int | Dt::BigInt
                ) {
                    return Err(());
                }
                let Some(dv) = delta.eval(params) else { return Ok(None); };
                let d_i64 = match dv {
                    D::Int64(v) => *v,
                    D::UInt64(u) => match i64::try_from(*u) {
                        Ok(v) => v,
                        Err(_) => return Ok(None),
                    },
                    _ => return Ok(None),
                };
                out.push(ResolvedAssign::Delta(ci, d_i64, *sub));
            }
        }
    }
    Ok(Some(out))
}

fn build_inplace_patches(
    schema: &Schema,
    resolved: &[ResolvedAssign<'_>],
    untouched_on_update: &[usize],
) -> Option<Vec<simpledb_common::codec::RowColPatch>> {
    for &ci in untouched_on_update {
        let col = &schema.columns[ci];
        if schema.indexes.iter().any(|idx| index_may_depend_on(idx, &col.name)) {
            return None;
        }
    }
    let mut patches = Vec::with_capacity(resolved.len());
    for ra in resolved {
        let ci = ra.col_idx();
        let col = &schema.columns[ci];
        if schema.indexes.iter().any(|idx| index_may_depend_on(idx, &col.name)) {
            return None;
        }
        match *ra {
            ResolvedAssign::Val(_, rv) => {
                let cast_v = cast_column_dml(rv, col).ok()?;
                if (cast_v.is_null() && !col.nullable)
                    || matches!(
                        (&col.data_type, &cast_v),
                        (Dt::Varchar(Some(max_l)), D::String(s)) if s.chars().count() > *max_l as usize
                    )
                    || datum_exceeds_inline(&cast_v, schema.blob_inline_threshold_bytes)
                {
                    return None;
                }
                patches.push(simpledb_common::codec::RowColPatch::SetDatum {
                    col_idx: ci as u16,
                    value: cast_v,
                });
            }
            ResolvedAssign::Delta(_, d, sub) => {
                let (min, max) = signed_int_bounds(&col.data_type)?;
                patches.push(simpledb_common::codec::RowColPatch::IntDelta {
                    col_idx: ci as u16,
                    delta: d,
                    sub,
                    min,
                    max,
                    not_null: !col.nullable,
                });
            }
        }
    }
    if !untouched_on_update.is_empty() && !patches.iter().all(patch_has_exact_byte_eq) {
        return None;
    }
    Some(patches)
}

/// Apply `explicit_patches` via zero-decode raw-byte splicing, then splice any untouched
/// `ON UPDATE CURRENT_TIMESTAMP(fsp)` columns iff the row actually changed (`after_explicit != raw`).
fn apply_inplace_patches_with_on_update(
    raw: &[u8],
    schema: &Schema,
    explicit_patches: &[simpledb_common::codec::RowColPatch],
    untouched_on_update: &[usize],
    stmt_micros: i64,
) -> Res<Option<Bytes>> {
    let Some(after_explicit) = simpledb_common::codec::patch_encoded_row(
        raw,
        schema.columns.len(),
        explicit_patches,
    )?
    else {
        return Ok(None);
    };
    if untouched_on_update.is_empty() || after_explicit.as_ref() == raw {
        return Ok(Some(after_explicit));
    }
    let on_upd_patches: Vec<simpledb_common::codec::RowColPatch> = untouched_on_update
        .iter()
        .map(|&ci| simpledb_common::codec::RowColPatch::SetDatum {
            col_idx: ci as u16,
            value: eval_on_update_ts(&schema.columns[ci], stmt_micros),
        })
        .collect();
    simpledb_common::codec::patch_encoded_row(
        &after_explicit,
        schema.columns.len(),
        &on_upd_patches,
    )
}

fn apply_resolved_assigns(
    schema: &Schema,
    or: &[D],
    resolved: &[ResolvedAssign<'_>],
) -> Res<Vec<D>> {
    let mut nr = or.to_vec();
    for ra in resolved {
        match *ra {
            ResolvedAssign::Val(ci, rv) => {
                nr[ci] = cast_column_dml(rv, &schema.columns[ci])?;
            }
            ResolvedAssign::Delta(ci, d, sub) => match &nr[ci] {
                D::Null => {
                    nr[ci] = cast_column_dml(&D::Null, &schema.columns[ci])?;
                }
                D::Int64(cur) => {
                    let next = if sub { cur.checked_sub(d) } else { cur.checked_add(d) }
                        .ok_or_else(|| {
                            DbError::DataOutOfRange(format!(
                                "BIGINT value is out of range in '{}'",
                                schema.columns[ci].name
                            ))
                        })?;
                    nr[ci] = cast_column_dml(&D::Int64(next), &schema.columns[ci])?;
                }
                other => {
                    return Err(DbError::TypeError(format!(
                        "unexpected non-integer datum {:?} for column '{}'",
                        other, schema.columns[ci].name
                    )));
                }
            },
        }
    }
    Ok(nr)
}

#[allow(clippy::too_many_arguments)]
fn encode_simple_btree_entry(
    tid: TenantId,
    table_id: u32,
    iid: u32,
    val: &D,
    cc: simpledb_common::Collation,
    norm_str: bool,
    epk: &[u8],
    idx_val_buf: &mut [D; 1],
) -> (Bytes, Bytes) {
    let norm = crate::expr::normalize_datum_for_collation(val, cc);
    let val_bytes = if norm_str
        && let (D::String(o), D::String(n)) = (val, &norm)
    {
        if o == n {
            Bytes::from_static(&[1])
        } else {
            Bytes::from([&[2u8][..], o.as_bytes()].concat())
        }
    } else {
        Bytes::new()
    };
    idx_val_buf[0] = norm;
    let ik = simpledb_common::codec::encode_index_key_ordered(
        tid,
        table_id,
        iid,
        idx_val_buf,
        &[],
        Some(epk),
    );
    (ik, val_bytes)
}

pub(crate) async fn execute_fast_write(
    ctx: &Ctx<'_>,
    tx: &mut Tx,
    tpl: &FastWriteTemplate,
    params: &[D],
) -> Res<Option<Out>> {
    if ctx.dml_ignore || ctx.trigger_depth > 0 || params.len() < tpl.min_params {
        return Ok(None);
    }
    match &tpl.kind {
        FastWriteKind::Insert {
            db,
            table,
            columns,
            values,
        } => {
            let eff_db = db.as_deref().unwrap_or(ctx.database);
            if crate::session::has_temp_table(eff_db, table) {
                return Ok(None);
            }
            let tid = ctx.tenant.tenant_id;
            let (ep, _) = ctx.engine.tenant_catalog_meta(tid);
            let cache_ok = tx.write_buffer.catalog_write_count() == 0;
            if cache_ok && tpl.is_unsupported(tid, eff_db, ep) {
                return Ok(None);
            }
            let lctx = ctx.with_db(eff_db);
            let ctx = &lctx;
            ctx.priv_check(ctx.database, Some(table), P::Insert)?;
            let schema = ctx.need_tbl_dml(ctx.database, table, tx).await?;
            if !schema_is_fast_insert_safe(&schema) {
                if cache_ok { tpl.mark_unsupported(tid, eff_db, ep); }
                return Ok(None);
            }
            if cache_ok { tpl.store_schema(tid, eff_db, ep, &schema); }
            let has_gen = schema.has_generated_columns();
            let Some((targets, provided)) =
                resolve_insert_targets_and_provided(&schema, columns, values.len(), has_gen, true)
            else {
                if cache_ok { tpl.mark_unsupported(tid, eff_db, ep); }
                return Ok(None);
            };
            ctx.check_storage_quota(0)?;
            let Some(mut row) =
                build_single_insert_row_base(&schema, &targets, &provided, values, params)?
            else {
                return Ok(None);
            };
            let sp = tx.savepoint();
            let res: Res<Option<u64>> = async {
                let (mut first_gen, mut last_exp) = (None, None);
                if schema.columns.iter().any(|c| c.generated.is_none() && c.auto_increment) {
                    populate_auto_inc_for_row(
                        ctx,
                        tx,
                        &schema,
                        &mut row,
                        &mut first_gen,
                        &mut last_exp,
                    )
                    .await?;
                }
                if has_gen {
                    populate_generated_columns(&schema, &mut row)?;
                }
                validate_insert_row(&schema, &row, &provided)?;
                if schema.pk_col_indices().into_iter().any(|pi| row[pi].is_null()) {
                    return Err(DbError::NotNullViolation("PRIMARY".into()));
                }
                let epk = encode_table_pk_suffix(&schema, &row);
                let row_key = ctx.row_key(schema.table_id, &epk);
                let conditional = tx.write_buffer.catalog_write_count() == 0
                    && schema.indexes.is_empty()
                    && row.iter().all(|v| {
                        !matches!(v, D::Jsonb(jb) if jb.len() > schema.blob_inline_threshold_bytes)
                    });
                let deferred = if conditional {
                    tx.defer_insert_if_supported(ctx.engine, ctx.lock_mgr, row_key.clone())
                        .await?
                } else {
                    false
                };
                if !deferred && ctx.lock_get(tx, row_key, Lm::Exclusive).await?.is_some() {
                    return Err(DbError::DuplicateKey("PRIMARY".into()));
                }
                let d = write_row_and_indexes_with_epk(ctx, tx, &schema, &row, None, Some(&epk))
                    .await?
                    .max(0) as u64;
                if d > 0 {
                    ctx.check_storage_quota(d)?;
                }
                Ok(first_gen.or(last_exp))
            }
            .await;
            let lid = finish_sp(tx, sp, res)?;
            ctx.notify_table_write(&schema, 1);
            if let Some(id) = lid {
                crate::session::set_last_insert_id(id);
            }
            Ok(Some(Out::affected(1, lid, tx.read_ts)))
        }
        FastWriteKind::UpdatePk { db, table, assigns, where_col, pk_val } => {
            let eff_db = db.as_deref().unwrap_or(ctx.database);
            if crate::session::has_temp_table(eff_db, table) { return Ok(None); }
            let tid = ctx.tenant.tenant_id;
            let (ep, _) = ctx.engine.tenant_catalog_meta(tid);
            let cache_ok = tx.write_buffer.catalog_write_count() == 0;
            if cache_ok && tpl.is_unsupported(tid, eff_db, ep) { return Ok(None); }
            let lctx = ctx.with_db(eff_db);
            let ctx = &lctx;
            ctx.priv_check(ctx.database, Some(table), P::Update)?;
            let schema = ctx.need_tbl_dml(ctx.database, table, tx).await?;
            if !is_update_pk_eligible(&schema, where_col) {
                if cache_ok { tpl.mark_unsupported(tid, eff_db, ep); }
                return Ok(None);
            }
            let pk_ci = schema.pk_col_indices()[0];
            // Validate all assignment target columns BEFORE any `pk IS NULL` / 0-row early return.
            let resolved_assigns = match resolve_assigns(&schema, pk_ci, assigns, params) {
                Ok(Some(v)) => v,
                Ok(None) => return Ok(None),
                Err(()) => {
                    if cache_ok { tpl.mark_unsupported(tid, eff_db, ep); }
                    return Ok(None);
                }
            };
            let untouched_on_update = collect_untouched_on_update_cols(&schema, &resolved_assigns);
            if update_touches_unique_index(&schema, &resolved_assigns, &untouched_on_update) {
                if cache_ok { tpl.mark_unsupported(tid, eff_db, ep); }
                return Ok(None);
            }
            if cache_ok { tpl.store_schema(tid, eff_db, ep, &schema); }
            let Some(raw_pk) = pk_val.eval(params) else { return Ok(None); };
            if raw_pk.is_null() {
                return Ok(Some(Out::affected(0, None, tx.read_ts)));
            }
            let Some(pk_cast) = coerce_exact_pk_write(raw_pk, &schema.columns[pk_ci]) else {
                return Ok(None);
            };
            ctx.check_storage_quota(0)?;
            // Zero-decode raw-byte splicing when no modified column (explicit or untouched
            // `ON UPDATE CURRENT_TIMESTAMP`) is indexed: avoids decoding untouched columns into
            // `Vec<Datum>`, cloning the row, validating unchanged columns, and re-encoding.
            let (epk, oc, or) =
                if let Some(patches) = build_inplace_patches(&schema, &resolved_assigns, &untouched_on_update) {
                    let epk = encode_pk_suffix(std::slice::from_ref(&pk_cast));
                    let rk = ctx.row_key(schema.table_id, &epk);
                    let Some(raw) = ctx.lock_get(tx, rk.clone(), Lm::Exclusive).await? else {
                        ctx.notify_table_write(&schema, 0);
                        return Ok(Some(Out::affected(0, None, tx.read_ts)));
                    };
                    if let Some(new_bytes) = apply_inplace_patches_with_on_update(
                        &raw,
                        &schema,
                        &patches,
                        &untouched_on_update,
                        ctx.qos.statement_micros,
                    )? {
                        let changed = u64::from(new_bytes != raw);
                        let d = new_bytes.len().saturating_sub(raw.len()) as u64;
                        if d > 0 { ctx.check_storage_quota(d)?; }
                        ctx.put(tx, rk, new_bytes).await?;
                        ctx.notify_table_write(&schema, 1);
                        crate::session::record_rows_changed(changed);
                        return Ok(Some(Out::affected(1, None, tx.read_ts)));
                    }
                    let (oc, or) = ctx.dec_cells(Some(tx), &schema, &epk, &raw).await?;
                    (epk, oc, or)
                } else {
                    let Some(locked) = lock_and_decode_pk(ctx, tx, &schema, &pk_cast).await? else {
                        return Ok(Some(Out::affected(0, None, tx.read_ts)));
                    };
                    locked
                };
            let mut nr = apply_resolved_assigns(&schema, &or, &resolved_assigns)?;
            apply_on_update_ts(&schema, &or, &mut nr, &untouched_on_update, ctx.qos.statement_micros);
            validate_row(&schema, &nr)?;
            let changed = u64::from(nr != or);
            let sp = tx.savepoint();
            let res: Res<()> = async {
                let d = apply_row_update(ctx, tx, &schema, &epk, &or, &oc, &nr).await?.max(0) as u64;
                if d > 0 { ctx.check_storage_quota(d)?; }
                Ok(())
            }
            .await;
            finish_sp(tx, sp, res)?;
            ctx.notify_table_write(&schema, 1);
            crate::session::record_rows_changed(changed);
            Ok(Some(Out::affected(1, None, tx.read_ts)))
        }
        FastWriteKind::DeletePk { db, table, where_col, pk_val } => {
            let eff_db = db.as_deref().unwrap_or(ctx.database);
            if crate::session::has_temp_table(eff_db, table) { return Ok(None); }
            let tid = ctx.tenant.tenant_id;
            let (ep, _) = ctx.engine.tenant_catalog_meta(tid);
            let cache_ok = tx.write_buffer.catalog_write_count() == 0;
            if cache_ok && tpl.is_unsupported(tid, eff_db, ep) { return Ok(None); }
            let lctx = ctx.with_db(eff_db);
            let ctx = &lctx;
            ctx.priv_check(ctx.database, Some(table), P::Delete)?;
            let schema = ctx.need_tbl_dml(ctx.database, table, tx).await?;
            if !is_delete_pk_eligible(&schema, where_col) {
                if cache_ok { tpl.mark_unsupported(tid, eff_db, ep); }
                return Ok(None);
            }
            if cache_ok { tpl.store_schema(tid, eff_db, ep, &schema); }
            let pk_ci = schema.pk_col_indices()[0];
            let Some(raw_pk) = pk_val.eval(params) else { return Ok(None); };
            if raw_pk.is_null() {
                return Ok(Some(Out::affected(0, None, tx.read_ts)));
            }
            let Some(pk_cast) = coerce_exact_pk_write(raw_pk, &schema.columns[pk_ci]) else {
                return Ok(None);
            };
            let Some((_, oc, or)) = lock_and_decode_pk(ctx, tx, &schema, &pk_cast).await? else {
                return Ok(Some(Out::affected(0, None, tx.read_ts)));
            };
            let sp = tx.savepoint();
            let res = delete_row_and_indexes(ctx, tx, &schema, &or, &oc).await;
            finish_sp(tx, sp, res)?;
            ctx.notify_table_write(&schema, 1);
            Ok(Some(Out::affected(1, None, tx.read_ts)))
        }
    }
}

async fn lock_and_decode_pk(
    ctx: &Ctx<'_>, tx: &mut Tx, schema: &Arc<Schema>, pk_cast: &D,
) -> Res<Option<(Bytes, Vec<simpledb_common::codec::StoredCell>, Row)>> {
    let epk = encode_pk_suffix(std::slice::from_ref(pk_cast));
    let rk = ctx.row_key(schema.table_id, &epk);
    let Some(raw) = ctx.lock_get(tx, rk, Lm::Exclusive).await? else {
        ctx.notify_table_write(schema, 0);
        return Ok(None);
    };
    let (oc, or) = ctx.dec_cells(Some(tx), schema, &epk, &raw).await?;
    Ok(Some((epk, oc, or)))
}

#[inline]
fn signed_int_bounds(dt: &Dt) -> Option<(i64, i64)> {
    match dt {
        Dt::TinyInt => Some((i8::MIN as i64, i8::MAX as i64)),
        Dt::SmallInt => Some((i16::MIN as i64, i16::MAX as i64)),
        Dt::MediumInt => Some((-8_388_608, 8_388_607)),
        Dt::Int => Some((i32::MIN as i64, i32::MAX as i64)),
        Dt::BigInt => Some((i64::MIN, i64::MAX)),
        _ => None,
    }
}

/// Extract the exact encoded row key for a cached `FastWriteTemplate::UpdatePk` / `DeletePk`
/// (used by `/v1/tx/batch` to prefetch multiple PK rows across shards in 1 parallel RTT).
pub(crate) fn extract_fast_pk_row_key(
    tpl: &FastWriteTemplate,
    tid: TenantId,
    catalog_epoch: u64,
    default_db: &str,
    params: &[D],
) -> Option<Bytes> {
    if params.len() < tpl.min_params {
        return None;
    }
    let (exp_db, pk_val) = match &tpl.kind {
        FastWriteKind::UpdatePk { db, pk_val, .. } | FastWriteKind::DeletePk { db, pk_val, .. } => {
            (db.as_deref(), pk_val)
        }
        FastWriteKind::Insert { .. } => return None,
    };
    let eff_db = exp_db.unwrap_or(default_db);
    let schema = tpl.cached_schema(tid, eff_db, catalog_epoch)?;
    if schema.primary_key.len() != 1 {
        return None;
    }
    let pk_ci = schema.pk_col_indices()[0];
    let raw_pk = pk_val.eval(params)?;
    if raw_pk.is_null() {
        return None;
    }
    let pk_cast = coerce_exact_pk_write(raw_pk, &schema.columns[pk_ci])?;
    let epk = encode_pk_suffix(std::slice::from_ref(&pk_cast));
    Some(simpledb_common::codec::encode_row_key_from_pk_bytes(
        tid,
        schema.table_id,
        &epk,
    ))
}

/// 0/1-hop single-shard direct fast write (`INSERT` or leader-side `AtomicUpdate` by PK)
/// bypassing Meta TSO and pre-read RPCs before `ensure_snapshot()`.
/// Returns `Ok(Some(ExecutionOutput))` when completed atomically on the shard leader,
/// or `Ok(None)` to fall back transparently to the standard SQL transaction path.
/// Standalone direct fast-write path for single-row PK `UPDATE` (in-place patch).
/// Uses atomic catalog epoch verification + Shared catalog key lock + Exclusive row key lock
/// to guarantee 100% DDL/MVCC/2PL serializability while bypassing LSM catalog JSON deserialization,
/// `Transaction`/`WriteBuffer` allocation, `ActiveQueryRegistry`, and `with_timeout_or_cancel`.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn try_execute_fast_single_write_standalone(
    tpl: &FastWriteTemplate,
    engine: &Arc<dyn simpledb_storage::StorageEngine>,
    catalog: &Arc<simpledb_catalog::CatalogManager>,
    txn: &Arc<simpledb_txn::TxnManager>,
    auto_analyze: &Arc<crate::cbo::AutoAnalyzeTracker>,
    tenant: &TenantContext,
    database: &str,
    params: &[D],
    durability: simpledb_common::Durability,
) -> Res<Option<Out>> {
    if params.len() < tpl.min_params {
        return Ok(None);
    }
    let tid = tenant.tenant_id;
    let (ep, _) = engine.tenant_catalog_meta(tid);
    let FastWriteKind::UpdatePk { db, table, assigns, where_col, pk_val } = &tpl.kind else {
        return Ok(None);
    };
    let eff_db = db.as_deref().unwrap_or(database);
    if crate::session::has_temp_table(eff_db, table) || tpl.is_unsupported(tid, eff_db, ep) {
        return Ok(None);
    }
    let Some(schema) = tpl.cached_schema(tid, eff_db, ep) else {
        // Let the regular path run once to validate & warm the cached schema.
        return Ok(None);
    };
    if !is_update_pk_eligible(&schema, where_col) {
        return Ok(None);
    }
    catalog.table_locks.check(tid, eff_db, table, true)?;
    tenant.check_privilege(eff_db, Some(table), P::Update)?;
    let pk_ci = schema.pk_col_indices()[0];
    let Ok(Some(resolved)) = resolve_assigns(&schema, pk_ci, assigns, params) else {
        return Ok(None);
    };
    let untouched_on_update = collect_untouched_on_update_cols(&schema, &resolved);
    if update_touches_unique_index(&schema, &resolved, &untouched_on_update) {
        return Ok(None);
    }
    let Some(patches) = build_inplace_patches(&schema, &resolved, &untouched_on_update) else {
        return Ok(None);
    };
    let Some(raw_pk) = pk_val.eval(params) else { return Ok(None); };
    if raw_pk.is_null() {
        return Ok(Some(Out::affected(0, None, engine.visible_lsn())));
    }
    let Some(pk_cast) = coerce_exact_pk_write(raw_pk, &schema.columns[pk_ci]) else {
        return Ok(None);
    };
    let max_bytes = tenant.quota.max_storage_bytes;
    if engine.tenant_storage_bytes(tid) >= max_bytes {
        return Ok(None);
    }
    let row_key = match pk_cast {
        D::Int64(v) => {
            let mut k = [0u8; 24];
            k[0] = simpledb_common::codec::NS_TENANT;
            k[1..9].copy_from_slice(&tid.to_be_bytes());
            k[9] = simpledb_common::codec::TENANT_NS_DATA;
            k[10..14].copy_from_slice(&schema.table_id.to_be_bytes());
            k[14] = simpledb_common::codec::DATA_TAG_ROW;
            k[15] = 2u8; // MC_INT64
            k[16..24].copy_from_slice(&((v as u64) ^ (1u64 << 63)).to_be_bytes());
            bytes::Bytes::copy_from_slice(&k)
        }
        other => {
            let epk = encode_pk_suffix(std::slice::from_ref(&other));
            simpledb_common::codec::encode_row_key_from_pk_bytes(tid, schema.table_id, &epk)
        }
    };
    let cat_key = simpledb_common::codec::encode_table_key(tid, schema.db_id, &schema.name);
    let _wgate = txn.acquire_tenant_write_gate(tid).await;
    // Monotonic synthetic lock owner ID (high bit set so it never collides with random v4 UUIDs).
    static FAST_LOCK_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let seq = FAST_LOCK_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let lock_tx_id = uuid::Uuid::from_u128((1u128 << 127) | u128::from(seq));
    let lm = txn.lock_manager();
    struct TwoKeyLockGuard<'a> {
        lm: &'a simpledb_txn::LockManager,
        tx_id: uuid::Uuid,
        keys: [bytes::Bytes; 2],
        held: usize,
    }
    impl Drop for TwoKeyLockGuard<'_> {
        fn drop(&mut self) {
            if self.held > 0 {
                self.lm.release_all(self.tx_id, &self.keys[..self.held]);
            }
        }
    }
    let mut guard = TwoKeyLockGuard {
        lm,
        tx_id: lock_tx_id,
        keys: [cat_key.clone(), row_key.clone()],
        held: 0,
    };
    if !lm.try_lock(lock_tx_id, cat_key, Lm::Shared) {
        return Ok(None);
    }
    guard.held = 1;
    // Re-verify catalog epoch under Shared catalog lock so concurrent DDL is 100% serialized.
    if engine.tenant_catalog_meta(tid).0 != ep {
        return Ok(None);
    }
    if !lm.try_lock(lock_tx_id, row_key.clone(), Lm::Exclusive) {
        return Ok(None);
    }
    guard.held = 2;
    let vis_lsn = engine.visible_lsn();
    let Some(raw) = engine.get_raw(&row_key, vis_lsn).await? else {
        return Ok(Some(Out::affected(0, None, vis_lsn)));
    };
    let stmt_micros = crate::qos::STATEMENT_MICROS
        .try_with(|m| *m)
        .unwrap_or_else(|_| chrono::Utc::now().timestamp_micros());
    let Some(patched) = apply_inplace_patches_with_on_update(
        &raw,
        &schema,
        &patches,
        &untouched_on_update,
        stmt_micros,
    )?
    else {
        return Ok(None);
    };
    let changed = u64::from(patched != raw);
    let delta = patched.len().saturating_sub(raw.len()) as u64;
    if delta > 0 && engine.tenant_storage_bytes(tid).saturating_add(delta) >= max_bytes {
        return Ok(None);
    }
    let lsn = engine
        .commit_batch(
            tid,
            vec![simpledb_storage::WriteOp::Put {
                key: row_key,
                value: patched,
            }],
            durability,
        )
        .await?;
    drop(guard);
    drop(_wgate);
    engine.record_table_write_ts(tid, schema.table_id, lsn);
    auto_analyze.record_write_and_maybe_spawn(
        engine.clone(),
        catalog.clone(),
        tid,
        eff_db,
        schema,
        1,
    );
    crate::session::record_rows_changed(changed);
    let mut out = Out::affected(1, None, lsn);
    out.rows_changed = Some(changed);
    Ok(Some(out))
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn try_execute_fast_single_write_direct(
    tpl: &FastWriteTemplate,
    engine: &Arc<dyn simpledb_storage::StorageEngine>,
    catalog: &Arc<simpledb_catalog::CatalogManager>,
    tenant: &TenantContext,
    database: &str,
    params: &[D],
    receipt_id: &str,
    min_ts: u64,
) -> Res<Option<Out>> {
    if params.len() < tpl.min_params {
        return Ok(None);
    }
    let tid = tenant.tenant_id;
    let (ep, _) = engine.tenant_catalog_meta(tid);
    if ep == 0 {
        return Ok(None);
    }
    match &tpl.kind {
        FastWriteKind::Insert { db, table, columns, values } => {
            let eff_db = db.as_deref().unwrap_or(database);
            if crate::session::has_temp_table(eff_db, table) || tpl.is_unsupported(tid, eff_db, ep) {
                return Ok(None);
            }
            let Some(schema) = tpl.cached_schema(tid, eff_db, ep).or_else(|| {
                let s = catalog.get_table_cached(tid, eff_db, table)?;
                tpl.store_schema(tid, eff_db, ep, &s);
                Some(s)
            }) else {
                return Ok(None);
            };
            if !schema_is_fast_insert_direct_safe(&schema) {
                return Ok(None);
            }
            catalog.table_locks.check(tid, eff_db, table, true)?;
            tenant.check_privilege(eff_db, Some(table), P::Insert)?;
            let Some((targets, provided)) =
                resolve_insert_targets_and_provided(&schema, columns, values.len(), false, false)
            else {
                return Ok(None);
            };
            let Some(row) =
                build_single_insert_row_base(&schema, &targets, &provided, values, params)?
            else {
                return Ok(None);
            };
            if schema.pk_col_indices().into_iter().any(|pi| row[pi].is_null()) {
                return Ok(None);
            }
            if row
                .iter()
                .any(|v| datum_exceeds_inline(v, schema.blob_inline_threshold_bytes))
            {
                return Ok(None);
            }
            validate_insert_row(&schema, &row, &provided)?;
            let epk = encode_table_pk_suffix(&schema, &row);
            let row_key = simpledb_common::codec::encode_row_key_from_pk_bytes(
                tid,
                schema.table_id,
                &epk,
            );
            let row_val = simpledb_common::codec::try_encode_row_inline_ref(&row)?;
            let max_bytes = tenant.quota.max_storage_bytes;
            let used = engine.tenant_storage_bytes(tid);
            let delta = (row_key.len() + row_val.len()) as u64;
            if used.saturating_add(delta) >= max_bytes {
                return Ok(None);
            }
            if let Some(lsn) = engine
                .try_fast_single_insert(tid, ep, row_key, row_val, receipt_id, min_ts)
                .await?
            {
                engine.record_table_write_ts(tid, schema.table_id, lsn);
                engine.bump_copr_epoch();
                return Ok(Some(Out::affected(1, None, lsn)));
            }
            Ok(None)
        }
        FastWriteKind::UpdatePk { db, table, assigns, where_col, pk_val } => {
            let eff_db = db.as_deref().unwrap_or(database);
            if crate::session::has_temp_table(eff_db, table) || tpl.is_unsupported(tid, eff_db, ep) {
                return Ok(None);
            }
            let Some(schema) = tpl.cached_schema(tid, eff_db, ep).or_else(|| {
                let s = catalog.get_table_cached(tid, eff_db, table)?;
                tpl.store_schema(tid, eff_db, ep, &s);
                Some(s)
            }) else {
                return Ok(None);
            };
            if !is_update_pk_eligible(&schema, where_col) {
                return Ok(None);
            }
            catalog.table_locks.check(tid, eff_db, table, true)?;
            tenant.check_privilege(eff_db, Some(table), P::Update)?;
            let pk_ci = schema.pk_col_indices()[0];
            let Ok(Some(resolved)) = resolve_assigns(&schema, pk_ci, assigns, params) else {
                return Ok(None);
            };
            let untouched_on_update = collect_untouched_on_update_cols(&schema, &resolved);
            if update_touches_unique_index(&schema, &resolved, &untouched_on_update) {
                return Ok(None);
            }
            let Some(mut patches) = build_inplace_patches(&schema, &resolved, &untouched_on_update)
            else {
                return Ok(None);
            };
            let guaranteed_change = !untouched_on_update.is_empty()
                && patches_guarantee_row_change(&patches);
            if !untouched_on_update.is_empty() {
                // Leader-side `AtomicUpdate` cannot inspect `old == new` before applying
                // `SetDatum` patches; only inject `ON UPDATE CURRENT_TIMESTAMP` on this 0/1-hop
                // path when an explicit non-null nonzero `IntDelta` guarantees the row changes.
                // Otherwise fall back cleanly to `execute_fast_write` for exact MySQL no-op semantics.
                if !guaranteed_change {
                    return Ok(None);
                }
                let stmt_micros = crate::qos::STATEMENT_MICROS
                    .try_with(|m| *m)
                    .unwrap_or_else(|_| chrono::Utc::now().timestamp_micros());
                for &ci in &untouched_on_update {
                    patches.push(simpledb_common::codec::RowColPatch::SetDatum {
                        col_idx: ci as u16,
                        value: eval_on_update_ts(&schema.columns[ci], stmt_micros),
                    });
                }
            }
            let Some(raw_pk) = pk_val.eval(params) else { return Ok(None); };
            if raw_pk.is_null() {
                return Ok(None);
            }
            let Some(pk_cast) = coerce_exact_pk_write(raw_pk, &schema.columns[pk_ci]) else {
                return Ok(None);
            };
            let epk = encode_pk_suffix(std::slice::from_ref(&pk_cast));
            let row_key = simpledb_common::codec::encode_row_key_from_pk_bytes(
                tid,
                schema.table_id,
                &epk,
            );
            let max_bytes = tenant.quota.max_storage_bytes;
            let patch_upper: u64 = patches
                .iter()
                .map(|p| match p {
                    simpledb_common::codec::RowColPatch::IntDelta { .. } => 16u64,
                    simpledb_common::codec::RowColPatch::SetDatum { value, .. } => match value {
                        D::String(s) => s.len() as u64 + 8,
                        D::Bytes(b) => b.len() as u64 + 8,
                        D::Jsonb(j) => j.len() as u64 + 8,
                        _ => 32,
                    },
                })
                .sum();
            if engine.tenant_storage_bytes(tid).saturating_add(patch_upper) >= max_bytes {
                return Ok(None);
            }
            if let Some((lsn, aff)) = engine
                .try_fast_atomic_update(
                    tid,
                    ep,
                    row_key,
                    schema.columns.len() as u16,
                    &patches,
                    receipt_id,
                    min_ts,
                )
                .await?
            {
                if aff > 0 {
                    engine.record_table_write_ts(tid, schema.table_id, lsn);
                    engine.bump_copr_epoch();
                }
                let mut out = Out::affected(aff, None, lsn);
                if guaranteed_change {
                    crate::session::record_rows_changed(aff);
                    out.rows_changed = Some(aff);
                }
                return Ok(Some(out));
            }
            Ok(None)
        }
        FastWriteKind::DeletePk { .. } => Ok(None),
    }
}

/// Zero-AST parsed multi-row literal `INSERT INTO [db.]table [(cols)] VALUES (...), (...)`.
pub(crate) struct FastBatchInsert {
    pub(crate) db: Option<String>,
    pub(crate) table: String,
    pub(crate) columns: Vec<String>,
    pub(crate) rows: Vec<Vec<D>>,
}

/// Fast zero-alloc lexer parser for plain multi-row literal `INSERT INTO ... VALUES (...), (...)`
/// (>= 2 rows) that bypasses `sqlparser` AST construction and Moka plan cache churn.
/// Conservatively returns `None` on any syntax outside plain literals (placeholders, comments,
/// backslash escapes, expressions, subqueries, `ON DUPLICATE`, `RETURNING`, multiple statements).
pub(crate) fn try_parse_fast_batch_insert(sql: &str) -> Option<FastBatchInsert> {
    use simpledb_common::sql_lex::{LexConfig, Op, Punct, SqlLexer, TokenKind, unquote_single};

    let bytes = sql.as_bytes();
    let mut lexer = SqlLexer::with_config(sql, LexConfig::new().with_emit_comments(true));
    let expect_kw = |lex: &mut SqlLexer<'_>, kw: &str| -> bool {
        lex.next_token().is_some_and(|t| t.is_word_ci(sql, kw))
    };
    let parse_ident = |lex: &mut SqlLexer<'_>| -> Option<String> {
        let tok = lex.next_token()?;
        match tok.kind {
            TokenKind::BacktickIdent { terminated: true } => {
                let inner = &sql[tok.start + 1..tok.end - 1];
                if inner.is_empty() || inner.contains('`') {
                    return None; // empty or escaped backtick -> fallback
                }
                Some(inner.to_owned())
            }
            TokenKind::Word => {
                let s = tok.slice(sql);
                let first = s.as_bytes().first().copied()?;
                if !(first.is_ascii_alphabetic() || first == b'_')
                    || !s.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
                {
                    return None;
                }
                Some(s.to_owned())
            }
            _ => None,
        }
    };

    if !expect_kw(&mut lexer, "INSERT") || !expect_kw(&mut lexer, "INTO") {
        return None;
    }
    let first = parse_ident(&mut lexer)?;
    let (db, table) = if matches!(lexer.peek().map(|t| t.kind), Some(TokenKind::Punct(Punct::Dot))) {
        let _ = lexer.next_token();
        (Some(first), parse_ident(&mut lexer)?)
    } else {
        (None, first)
    };
    let mut columns = Vec::new();
    if matches!(
        lexer.peek().map(|t| t.kind),
        Some(TokenKind::Punct(Punct::LParen))
    ) {
        let _ = lexer.next_token();
        loop {
            columns.push(parse_ident(&mut lexer)?);
            match lexer.next_token()?.kind {
                TokenKind::Punct(Punct::Comma) => continue,
                TokenKind::Punct(Punct::RParen) => break,
                _ => return None,
            }
        }
    }
    if !expect_kw(&mut lexer, "VALUES") {
        return None;
    }

    let mut rows: Vec<Vec<D>> = Vec::with_capacity(64);
    let mut expected_cols: Option<usize> = None;
    loop {
        if !matches!(
            lexer.next_token().map(|t| t.kind),
            Some(TokenKind::Punct(Punct::LParen))
        ) {
            return None;
        }
        if rows.len() >= 4096 {
            return None;
        }
        let mut row = Vec::with_capacity(expected_cols.unwrap_or(8));
        loop {
            let tok = lexer.next_token()?;
            let datum = match tok.kind {
                TokenKind::SingleQuoted { terminated: true } => {
                    let inner = &sql[tok.start + 1..tok.end - 1];
                    if inner.as_bytes().contains(&b'\\') {
                        return None; // conservative fallback on backslash escape
                    }
                    D::String(unquote_single(tok.slice(sql), true)?.into_owned())
                }
                TokenKind::Op(Op::Minus) => {
                    let num = lexer.next_token()?;
                    if num.kind != TokenKind::Number || num.start != tok.end {
                        return None;
                    }
                    parse_fast_batch_number(sql, bytes, tok.start, num.end)?
                }
                TokenKind::Number => parse_fast_batch_number(sql, bytes, tok.start, tok.end)?,
                TokenKind::Word => {
                    let w = tok.slice(sql);
                    if w.eq_ignore_ascii_case("NULL") {
                        D::Null
                    } else if w.eq_ignore_ascii_case("TRUE") {
                        D::Bool(true)
                    } else if w.eq_ignore_ascii_case("FALSE") {
                        D::Bool(false)
                    } else {
                        return None;
                    }
                }
                _ => return None,
            };
            row.push(datum);
            match lexer.next_token()?.kind {
                TokenKind::Punct(Punct::Comma) => continue,
                TokenKind::Punct(Punct::RParen) => break,
                _ => return None,
            }
        }
        if row.is_empty() {
            return None;
        }
        match expected_cols {
            Some(ec) if ec != row.len() => return None,
            None => expected_cols = Some(row.len()),
            _ => {}
        }
        rows.push(row);
        if matches!(
            lexer.peek().map(|t| t.kind),
            Some(TokenKind::Punct(Punct::Comma))
        ) {
            let _ = lexer.next_token();
            continue;
        }
        break;
    }
    if rows.len() < 2 {
        return None;
    }
    if matches!(
        lexer.peek().map(|t| t.kind),
        Some(TokenKind::Punct(Punct::Semi))
    ) {
        let _ = lexer.next_token();
    }
    if lexer.next_token().is_some() {
        return None;
    }
    Some(FastBatchInsert { db, table, columns, rows })
}

fn parse_fast_batch_number(sql: &str, bytes: &[u8], start: usize, end: usize) -> Option<D> {
    let num_s = &sql[start..end];
    let body = num_s.strip_prefix('-').unwrap_or(num_s);
    // Reject hex (`0x...`), leading dot (`.5`), or trailing identifier/dot suffix.
    if body.is_empty()
        || !body.as_bytes()[0].is_ascii_digit()
        || body.as_bytes().get(1).is_some_and(|&c| matches!(c, b'x' | b'X'))
        || bytes
            .get(end)
            .is_some_and(|&c| c == b'.' || c.is_ascii_alphanumeric() || c == b'_')
    {
        return None;
    }
    let has_exp = body.bytes().any(|c| matches!(c, b'e' | b'E'));
    let has_dot = body.bytes().any(|c| c == b'.');
    if has_exp {
        let f = num_s.parse::<f64>().ok()?;
        if !f.is_finite() {
            return None;
        }
        Some(D::Float64(f))
    } else if !has_dot && let Ok(v) = num_s.parse::<i64>() {
        Some(D::Int64(v))
    } else if let Ok(d) = rust_decimal::Decimal::from_str_exact(num_s) {
        Some(D::Decimal(d))
    } else {
        None
    }
}

/// Direct multi-row `INSERT` bypassing local `Transaction`, `LockManager`, and `WriteBuffer`
/// (0/1-hop single-shard `FastWriteOp::InsertBatch` when rows + indexes share a shard, or direct
/// 1-RTT `AsyncOneRtt` batch commit across shards). Supports optional `STORED` generated columns
/// and non-unique local BTree secondary indexes; falls back cleanly to `execute_fast_batch_insert`
/// otherwise.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn try_execute_fast_batch_insert_direct(
    batch: &FastBatchInsert,
    engine: &Arc<dyn simpledb_storage::StorageEngine>,
    catalog: &Arc<simpledb_catalog::CatalogManager>,
    tenant: &TenantContext,
    database: &str,
    receipt_id: &str,
    min_ts: u64,
) -> Res<Option<Out>> {
    if batch.rows.len() < 2 || batch.rows.len() > 4096 {
        return Ok(None);
    }
    crate::dist_plan::check_not_internal_gidx(&batch.table)?;
    let eff_db = batch.db.as_deref().unwrap_or(database);
    if crate::session::has_temp_table(eff_db, &batch.table) {
        return Ok(None);
    }
    let tid = tenant.tenant_id;
    // BUG-C3: capture schema epoch BEFORE reading cached table schema so any concurrent DDL
    // between schema lookup and `try_fast_single_shard_batch_insert` fails closed to standard path.
    let (ep, _) = engine.tenant_catalog_meta(tid);
    if ep == 0 {
        return Ok(None);
    }
    let Some(schema) = catalog.get_table_cached(tid, eff_db, &batch.table) else {
        return Ok(None);
    };
    if !schema_is_fast_batch_direct_safe(&schema) {
        return Ok(None);
    }
    let est_idx_writes = batch.rows.len().saturating_mul(schema.indexes.len());
    if est_idx_writes > 16_384 {
        return Ok(None);
    }
    catalog.table_locks.check(tid, eff_db, &batch.table, true)?;
    tenant.check_privilege(eff_db, Some(&batch.table), P::Insert)?;
    let has_gen = schema.has_generated_columns();
    let Some((targets, provided, missing_defaults)) =
        resolve_batch_targets_and_defaults(&schema, &batch.columns, batch.rows[0].len(), true)?
    else {
        return Ok(None);
    };
    let ncols = schema.columns.len();
    enum DirectBtreeSpec {
        Single { iid: u32, ci: usize, cc: simpledb_common::Collation, norm_str: bool },
        General(usize),
    }
    let mut idx_specs: Vec<DirectBtreeSpec> = Vec::with_capacity(schema.indexes.len());
    for (idx_pos, idx) in schema.indexes.iter().enumerate() {
        if !idx.has_prefix() && !idx.has_desc() && idx.columns.len() == 1 {
            let Some(ci) = schema.column_index(&idx.columns[0]) else {
                return Ok(None);
            };
            let cc = schema.columns[ci].collation;
            let norm_str = matches!(schema.columns[ci].data_type, Dt::Varchar(_) | Dt::Text)
                && cc.normalizes_keys();
            idx_specs.push(DirectBtreeSpec::Single { iid: idx.index_id, ci, cc, norm_str });
        } else {
            idx_specs.push(DirectBtreeSpec::General(idx_pos));
        }
    }
    let pk_cols = schema.pk_col_indices();
    let mut encoded: Vec<(Bytes, Bytes)> = Vec::with_capacity(batch.rows.len());
    let mut extra_writes: Vec<(Bytes, Bytes)> = Vec::with_capacity(est_idx_writes);
    let mut seen_epks: HashSet<Bytes> = HashSet::with_capacity(batch.rows.len());
    let mut idx_val_buf = [D::Null];
    let mut total_bytes = 0u64;
    for in_row in &batch.rows {
        let mut row = vec![D::Null; ncols];
        for (&ci, val) in targets.iter().zip(in_row.iter()) {
            row[ci] = cast_column_dml(val, &schema.columns[ci])?;
        }
        for def in &missing_defaults {
            match def {
                BatchMissingDefault::Fixed(i, v) => row[*i] = v.clone(),
                BatchMissingDefault::Dynamic(i) => {
                    let col = &schema.columns[*i];
                    row[*i] = cast_column_dml(&default_column_value(col)?, col)?;
                }
            }
        }
        if has_gen {
            populate_generated_columns(&schema, &mut row)?;
        }
        if row
            .iter()
            .any(|v| datum_exceeds_inline(v, schema.blob_inline_threshold_bytes))
        {
            return Ok(None);
        }
        validate_insert_row(&schema, &row, &provided)?;
        if pk_cols.iter().any(|&pi| row[pi].is_null()) {
            return Err(DbError::NotNullViolation("PRIMARY".into()));
        }
        let epk = encode_table_pk_suffix(&schema, &row);
        if !seen_epks.insert(epk.clone()) {
            return Err(DbError::DuplicateKey("PRIMARY".into()));
        }
        for spec in &idx_specs {
            let (ik, iv) = match *spec {
                DirectBtreeSpec::Single { iid, ci, cc, norm_str } => encode_simple_btree_entry(
                    tid,
                    schema.table_id,
                    iid,
                    &row[ci],
                    cc,
                    norm_str,
                    &epk,
                    &mut idx_val_buf,
                ),
                DirectBtreeSpec::General(idx_pos) => {
                    let idx = &schema.indexes[idx_pos];
                    let (vals, origs) = crate::row_io::eval_idx(&schema, idx, &row)?;
                    let ik = simpledb_common::codec::encode_index_key_ordered(
                        tid,
                        schema.table_id,
                        idx.index_id,
                        &vals,
                        &idx.col_desc,
                        Some(&epk),
                    );
                    let iv = if idx.columns.len() == 1
                        && let Some(ci) = schema.column_index(&idx.columns[0])
                        && matches!(schema.columns[ci].data_type, Dt::Varchar(_) | Dt::Text)
                        && schema.columns[ci].collation.normalizes_keys()
                        && let (D::String(o), Some(D::String(n))) = (&row[ci], vals.first())
                    {
                        if o == n {
                            Bytes::from_static(&[1])
                        } else {
                            Bytes::from([&[2u8][..], o.as_bytes()].concat())
                        }
                    } else {
                        origs
                    };
                    (ik, iv)
                }
            };
            total_bytes = total_bytes.saturating_add((ik.len() + iv.len()) as u64);
            extra_writes.push((ik, iv));
        }
        let rk = simpledb_common::codec::encode_row_key_from_pk_bytes(tid, schema.table_id, &epk);
        let rv = simpledb_common::codec::try_encode_row_inline_ref(&row)?;
        total_bytes = total_bytes.saturating_add((rk.len() + rv.len()) as u64);
        encoded.push((rk, rv));
    }
    let max_bytes = tenant.quota.max_storage_bytes;
    if max_bytes > 0 && engine.tenant_storage_bytes(tid).saturating_add(total_bytes) > max_bytes {
        return Ok(None);
    }
    let aff = encoded.len() as u64;
    if let Some(lsn) = engine
        .try_fast_single_shard_batch_insert(tid, ep, encoded, extra_writes, receipt_id, min_ts)
        .await?
    {
        engine.record_table_write_ts(tid, schema.table_id, lsn);
        engine.bump_copr_epoch();
        return Ok(Some(Out::affected(aff, None, lsn)));
    }
    Ok(None)
}

pub(crate) async fn execute_fast_batch_insert(
    ctx: &Ctx<'_>,
    tx: &mut Tx,
    batch: &FastBatchInsert,
) -> Res<Option<Out>> {
    if ctx.dml_ignore || ctx.trigger_depth > 0 || batch.rows.len() < 2 {
        return Ok(None);
    }
    crate::dist_plan::check_not_internal_gidx(&batch.table)?;
    let eff_db = batch.db.as_deref().unwrap_or(ctx.database);
    if crate::session::has_temp_table(eff_db, &batch.table) {
        return Ok(None);
    }
    let lctx = ctx.with_db(eff_db);
    let ctx = &lctx;
    ctx.priv_check(ctx.database, Some(&batch.table), P::Insert)?;
    let schema = ctx.need_tbl_dml(ctx.database, &batch.table, tx).await?;
    if !schema_is_fast_batch_safe(&schema) || schema.primary_key.is_empty() {
        return Ok(None);
    }
    let has_gen = schema.has_generated_columns();
    let has_ai = schema
        .columns
        .iter()
        .any(|c| c.generated.is_none() && c.auto_increment);
    let has_unique = schema.indexes.iter().any(|i| i.is_unique);
    let Some((targets, provided, missing_defaults)) =
        resolve_batch_targets_and_defaults(&schema, &batch.columns, batch.rows[0].len(), true)?
    else {
        return Ok(None);
    };
    let ncols = schema.columns.len();
    // Pre-resolve single-column non-unique BTree index metadata once per batch before savepoint.
    let btree_specs_opt = if schema.indexes.iter().all(|idx| {
        !idx.is_unique
            && matches!(idx.kind, simpledb_catalog::IndexKind::BTree)
            && !idx.has_prefix()
            && !idx.has_desc()
            && idx.columns.len() == 1
    }) {
        let mut specs = Vec::with_capacity(schema.indexes.len());
        for idx in &schema.indexes {
            let Some(ci) = schema.column_index(&idx.columns[0]) else {
                return Ok(None);
            };
            let cc = schema.columns[ci].collation;
            let norm_str = matches!(schema.columns[ci].data_type, Dt::Varchar(_) | Dt::Text)
                && cc.normalizes_keys();
            specs.push((idx.index_id, ci, cc, norm_str));
        }
        Some(specs)
    } else {
        None
    };
    ctx.check_storage_quota(0)?;
    let pk_cols = schema.pk_col_indices();
    let aff = batch.rows.len() as u64;
    let sp = tx.savepoint();
    let res: Res<Option<u64>> = async {
        let mut prepared: Vec<(Row, Bytes, Bytes)> = Vec::with_capacity(batch.rows.len());
        let mut seen_epks: HashSet<Bytes> = HashSet::with_capacity(batch.rows.len());
        let mut all_inline = true;
        let (mut first_gen, mut last_exp) = (None, None);
        for in_row in &batch.rows {
            ctx.check_timeout()?;
            let mut row = vec![D::Null; ncols];
            for (&ci, val) in targets.iter().zip(in_row.iter()) {
                row[ci] = cast_column_dml(val, &schema.columns[ci])?;
            }
            for def in &missing_defaults {
                match def {
                    BatchMissingDefault::Fixed(i, v) => row[*i] = v.clone(),
                    BatchMissingDefault::Dynamic(i) => {
                        let col = &schema.columns[*i];
                        row[*i] = cast_column_dml(&default_column_value(col)?, col)?;
                    }
                }
            }
            if has_ai {
                populate_auto_inc_for_row(
                    ctx,
                    tx,
                    &schema,
                    &mut row,
                    &mut first_gen,
                    &mut last_exp,
                )
                .await?;
            }
            if has_gen {
                populate_generated_columns(&schema, &mut row)?;
            }
            if all_inline {
                all_inline = !row
                    .iter()
                    .any(|v| datum_exceeds_inline(v, schema.blob_inline_threshold_bytes));
            }
            validate_insert_row(&schema, &row, &provided)?;
            if pk_cols.iter().any(|&pi| row[pi].is_null()) {
                return Err(DbError::NotNullViolation("PRIMARY".into()));
            }
            let epk = encode_table_pk_suffix(&schema, &row);
            if !seen_epks.insert(epk.clone()) {
                return Err(DbError::DuplicateKey("PRIMARY".into()));
            }
            let rk = ctx.row_key(schema.table_id, &epk);
            prepared.push((row, epk, rk));
        }
        let mut sorted_rks: Vec<Bytes> = prepared.iter().map(|(_, _, rk)| rk.clone()).collect();
        sorted_rks.sort();
        for rk in sorted_rks {
            tx.acquire_lock(ctx.lock_mgr, rk, Lm::Exclusive).await?;
        }
        let mut probe_keys: Vec<Bytes> = Vec::with_capacity(prepared.len());
        for (_, _, rk) in &prepared {
            match tx.write_buffer.get_async(rk).await? {
                Some(Some(_)) => return Err(DbError::DuplicateKey("PRIMARY".into())),
                Some(None) => {}
                None => probe_keys.push(rk.clone()),
            }
        }
        let can_defer_batch = all_inline
            && !has_unique
            && tx.write_buffer.catalog_write_count() == 0;
        if !probe_keys.is_empty()
            && !(can_defer_batch && tx.defer_batch_insert_if_supported(ctx.engine, probe_keys.len()))
        {
            let scan_ts = tx.dml_scan_ts(ctx.engine);
            let existing = ctx.scoped.multi_get(&probe_keys, scan_ts).await?;
            if existing.iter().any(Option::is_some) {
                return Err(DbError::DuplicateKey("PRIMARY".into()));
            }
        }
        // Batch-prewarm PathDict once across all rows for any JSON inverted index so per-row
        // index maintenance hits `fast_read` with zero `alloc_mu` contention.
        let tid = ctx.scoped.tenant_id();
        for idx in &schema.indexes {
            if let simpledb_catalog::IndexKind::Inverted(opts) = &idx.kind
                && let Some(ci) = idx.columns.first().and_then(|n| schema.column_index(n))
            {
                let mut distinct_paths: HashSet<String> = HashSet::new();
                for (row, _, _) in &prepared {
                    if let D::Jsonb(jb) = &row[ci] {
                        for (p, _) in jb.extract_leaves(opts.max_depth, &opts.exclude_paths) {
                            distinct_paths.insert(p);
                        }
                    }
                }
                if !distinct_paths.is_empty() {
                    let refs: Vec<&str> = distinct_paths.iter().map(String::as_str).collect();
                    let _ = ctx
                        .catalog
                        .get_or_alloc_path_ids_batch(tid, schema.table_id, idx.index_id, &refs)
                        .await?;
                }
            }
        }
        let mut wb = 0u64;
        if all_inline
            && let Some(btree_specs) = &btree_specs_opt
        {
            let mut idx_val_buf = [D::Null];
            for (row, epk, rk) in prepared {
                ctx.check_timeout()?;
                if wb > 0 { ctx.check_storage_quota(wb)?; }
                for &(iid, ci, cc, norm_str) in btree_specs {
                    let (ik, val_bytes) = encode_simple_btree_entry(
                        tid,
                        schema.table_id,
                        iid,
                        &row[ci],
                        cc,
                        norm_str,
                        &epk,
                        &mut idx_val_buf,
                    );
                    tx.put_with_baseline(ctx.engine, ctx.scoped, ctx.lock_mgr, ik, val_bytes, None)
                        .await?;
                }
                let pay = simpledb_common::codec::try_encode_row_inline_ref(&row)?;
                let d = pay.len() as u64;
                tx.put_with_baseline(ctx.engine, ctx.scoped, ctx.lock_mgr, rk, pay, None)
                    .await?;
                wb = wb.saturating_add(d);
            }
        } else {
            for (row, epk, _) in prepared {
                ctx.check_timeout()?;
                if wb > 0 { ctx.check_storage_quota(wb)?; }
                let d = write_row_and_indexes_with_epk(ctx, tx, &schema, &row, None, Some(&epk)).await?.max(0) as u64;
                wb = wb.saturating_add(d);
            }
        }
        if wb > 0 { ctx.check_storage_quota(wb)?; }
        Ok(first_gen.or(last_exp))
    }
    .await;
    let lid = finish_sp(tx, sp, res)?;
    ctx.notify_table_write(&schema, aff);
    if let Some(id) = lid {
        crate::session::set_last_insert_id(id);
    }
    Ok(Some(Out::affected(aff, lid, tx.read_ts)))
}

#[cfg(test)]
mod fast_batch_tests {
    use super::*;

    #[test]
    fn parses_multi_row_insert_literals_and_escapes() {
        let sql = "INSERT INTO `bench`.`bench_items` (id, name, price, active, note) VALUES \
                   (1, 'item''s 1', 12.5, TRUE, NULL), \
                   (2, 'plain', -42, FALSE, 'ok'), \
                   (3, 'hi-prec', 1000000000000000.0001, TRUE, NULL);";
        let parsed = try_parse_fast_batch_insert(sql).expect("should parse multi-row insert");
        assert_eq!(parsed.db.as_deref(), Some("bench"));
        assert_eq!(parsed.table, "bench_items");
        assert_eq!(parsed.columns, vec!["id", "name", "price", "active", "note"]);
        assert_eq!(parsed.rows.len(), 3);
        assert_eq!(parsed.rows[0][0], D::Int64(1));
        assert_eq!(parsed.rows[0][1], D::String("item's 1".into()));
        assert_eq!(
            parsed.rows[0][2],
            D::Decimal(rust_decimal::Decimal::from_str_exact("12.5").unwrap())
        );
        assert_eq!(parsed.rows[0][3], D::Bool(true));
        assert_eq!(parsed.rows[0][4], D::Null);
        assert_eq!(parsed.rows[1][2], D::Int64(-42));
        assert_eq!(parsed.rows[1][3], D::Bool(false));
        assert_eq!(
            parsed.rows[2][2],
            D::Decimal(rust_decimal::Decimal::from_str_exact("1000000000000000.0001").unwrap())
        );
    }

    #[test]
    fn rejects_single_row_or_unsafe_batch_forms() {
        // Single row belongs to FastWriteTemplate / single-shard FastWriteOp
        assert!(try_parse_fast_batch_insert("INSERT INTO t VALUES (1, 'a')").is_none());
        // Trailing ON DUPLICATE KEY UPDATE must fall back to full parser
        assert!(
            try_parse_fast_batch_insert(
                "INSERT INTO t VALUES (1, 'a'), (2, 'b') ON DUPLICATE KEY UPDATE a=1"
            )
            .is_none()
        );
        // Backslash escape falls back conservatively
        assert!(
            try_parse_fast_batch_insert(r"INSERT INTO t VALUES (1, 'a\'b'), (2, 'c')").is_none()
        );
        // Mismatched column count falls back
        assert!(try_parse_fast_batch_insert("INSERT INTO t VALUES (1, 2), (3)").is_none());
        // Expressions / placeholders fall back
        assert!(try_parse_fast_batch_insert("INSERT INTO t VALUES (1, 1+2), (2, 3)").is_none());
        assert!(try_parse_fast_batch_insert("INSERT INTO t VALUES (?, 'a'), (?, 'b')").is_none());
    }

    #[test]
    fn per_operation_fast_write_eligibility_guards_business_tables_and_unsafe_features() {
        use simpledb_catalog::{ColumnDef, GeneratedColumnDef, IndexDef, IndexKind, IndexState, TableSchema};
        use simpledb_common::{Collation, DataType};

        let mk_col = |id: u16, name: &str, dt: DataType, ai: bool, on_upd: Option<u8>| ColumnDef {
            col_id: id,
            name: name.into(),
            data_type: dt,
            declared_type: None,
            nullable: false,
            default_expr_sql: None,
            on_update_precision: on_upd,
            auto_increment: ai,
            generated: None,
            collation: Collation::Utf8mb4Bin,
            comment: None,
        };
        let mut s = TableSchema {
            default_collation: Collation::Utf8mb4Bin,
            table_id: 1,
            db_id: 1,
            name: "biz".into(),
            next_col_id: 6,
            columns: vec![
                mk_col(1, "id", DataType::BigInt, true, None),
                mk_col(2, "sku", DataType::Varchar(Some(64)), false, None),
                mk_col(3, "qty", DataType::BigInt, false, None),
                mk_col(4, "note", DataType::Varchar(Some(64)), false, None),
                mk_col(5, "updated_at", DataType::TimestampFsp(3), false, Some(3)),
            ],
            primary_key: vec!["id".into()],
            has_implicit_rowid: false,
            indexes: vec![IndexDef {
                index_id: 1,
                name: "uk_sku".into(),
                columns: vec!["sku".into()],
                is_unique: true,
                is_global: false,
                kind: IndexKind::BTree,
                state: IndexState::Ready,
                col_desc: vec![],
                prefix_lens: vec![],
                visible: true,
            }],
            foreign_keys: vec![],
            check_constraints: vec![],
            has_inbound_fks: false,
            has_triggers: false,
            next_index_id: 2,
            blob_inline_threshold_bytes: 4096,
            partition: None,
            schema_version: 1,
            partition_group: None,
            comment: None,
            created_at_unix: 0,
        };

        // Business table with AUTO_INCREMENT + ON UPDATE + UNIQUE is eligible for all FastWrite ops!
        assert!(schema_is_fast_insert_safe(&s));
        assert!(schema_is_fast_batch_safe(&s));
        assert!(is_update_pk_eligible(&s, "id"));
        assert!(is_delete_pk_eligible(&s, "id"));

        // UPDATE touching non-unique `qty`/`note` does NOT touch unique index; touching `sku` DOES!
        let r_safe = vec![ResolvedAssign::Delta(2, 1, false)];
        let untouched = collect_untouched_on_update_cols(&s, &r_safe);
        assert_eq!(untouched, vec![4]);
        assert!(!update_touches_unique_index(&s, &r_safe, &untouched));
        let patches = build_inplace_patches(&s, &r_safe, &untouched).expect("in-place patch ok");
        assert!(patches_guarantee_row_change(&patches));

        let v_x = D::String("X".into());
        let r_sku = vec![ResolvedAssign::Val(1, &v_x)];
        assert!(update_touches_unique_index(&s, &r_sku, &untouched));

        // Explicit assignment to `updated_at` removes it from `untouched_on_update`
        let v_ok = D::String("ok".into());
        let v_ts = D::Timestamp(1_700_000_000_000_000);
        let r_explicit_ts = vec![
            ResolvedAssign::Val(3, &v_ok),
            ResolvedAssign::Val(4, &v_ts),
        ];
        assert!(collect_untouched_on_update_cols(&s, &r_explicit_ts).is_empty());

        // Strict guards: triggers, FKs, CHECK, virtual generated, Functional/MultiValued indexes MUST fail
        let mut with_trig = s.clone();
        with_trig.has_triggers = true;
        assert!(!schema_is_fast_insert_safe(&with_trig));
        assert!(!schema_is_fast_update_safe(&with_trig));
        assert!(!schema_is_fast_delete_safe(&with_trig));
        assert!(!schema_is_fast_batch_safe(&with_trig));

        let mut with_virt = s.clone();
        with_virt.columns[3].generated = Some(GeneratedColumnDef {
            expr_sql: "UPPER(sku)".into(),
            stored: false,
        });
        assert!(!schema_is_fast_insert_safe(&with_virt));
        assert!(!schema_is_fast_update_safe(&with_virt));
        assert!(!schema_is_fast_delete_safe(&with_virt));
        assert!(!schema_is_fast_batch_safe(&with_virt));

        s.indexes.push(IndexDef {
            index_id: 2,
            name: "idx_func".into(),
            columns: vec![],
            is_unique: false,
            is_global: false,
            kind: IndexKind::Functional { expr_sql: "LOWER(sku)".into() },
            state: IndexState::Ready,
            col_desc: vec![],
            prefix_lens: vec![],
            visible: true,
        });
        assert!(!schema_is_fast_insert_safe(&s));
        assert!(!schema_is_fast_update_safe(&s));
        assert!(!schema_is_fast_delete_safe(&s));
        assert!(!schema_is_fast_batch_safe(&s));
    }
}
