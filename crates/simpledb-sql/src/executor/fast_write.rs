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
fn schema_is_fast_write_safe(s: &Schema, check_unique: bool) -> bool {
    !s.has_triggers
        && !s.has_inbound_fks
        && s.foreign_keys.is_empty()
        && s.check_constraints.is_empty()
        && !s.has_generated_columns()
        && !s
            .columns
            .iter()
            .any(|c| c.auto_increment || c.on_update_precision.is_some())
        && (!check_unique
            || s.indexes
                .iter()
                .all(|i| !i.is_unique && i.state == Is::Ready))
}

#[inline]
fn schema_is_fast_batch_safe(s: &Schema) -> bool {
    !s.has_triggers
        && !s.has_inbound_fks
        && s.foreign_keys.is_empty()
        && s.check_constraints.is_empty()
        && !s
            .columns
            .iter()
            .any(|c| c.generated.as_ref().is_some_and(|g| !g.stored))
        && !s
            .columns
            .iter()
            .any(|c| c.auto_increment || c.on_update_precision.is_some())
        && s.indexes
            .iter()
            .all(|i| !i.is_unique && !i.is_global && i.state == Is::Ready)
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
            if !schema_is_fast_write_safe(&schema, true) {
                if cache_ok { tpl.mark_unsupported(tid, eff_db, ep); }
                return Ok(None);
            }
            if cache_ok { tpl.store_schema(tid, eff_db, ep, &schema); }
            let targets: Vec<usize> = if columns.is_empty() {
                schema
                    .visible_columns()
                    .into_iter()
                    .map(|(i, _)| i)
                    .collect()
            } else {
                let mut out = Vec::with_capacity(columns.len());
                for cn in columns {
                    let Some(ci) = schema.column_index(cn) else {
                        if cache_ok { tpl.mark_unsupported(tid, eff_db, ep); }
                        return Ok(None);
                    };
                    if out.contains(&ci) {
                        if cache_ok { tpl.mark_unsupported(tid, eff_db, ep); }
                        return Ok(None);
                    }
                    out.push(ci);
                }
                out
            };
            if targets.len() != values.len() {
                if cache_ok { tpl.mark_unsupported(tid, eff_db, ep); }
                return Ok(None);
            }
            // Fall back if any omitted column has a non-trivial SQL default expression.
            let mut provided = vec![false; schema.columns.len()];
            for &ci in &targets {
                provided[ci] = true;
            }
            if schema
                .columns
                .iter()
                .enumerate()
                .any(|(i, c)| !provided[i] && c.default_expr_sql.is_some())
            {
                if cache_ok { tpl.mark_unsupported(tid, eff_db, ep); }
                return Ok(None);
            }
            ctx.check_storage_quota(0)?;
            let mut row = vec![D::Null; schema.columns.len()];
            for (&ci, fv) in targets.iter().zip(values.iter()) {
                let Some(raw_v) = fv.eval(params) else {
                    return Ok(None);
                };
                row[ci] = cast_column(raw_v, &schema.columns[ci])?;
            }
            for (i, col) in schema.columns.iter().enumerate() {
                if !provided[i] {
                    row[i] = default_column_value(col)?;
                }
            }
            if schema
                .pk_col_indices()
                .into_iter()
                .any(|pi| row[pi].is_null())
            {
                return Ok(None);
            }
            validate_row(&schema, &row)?;
            let epk = encode_table_pk_suffix(&schema, &row);
            let row_key = ctx.row_key(schema.table_id, &epk);
            let conditional = !schema.has_implicit_rowid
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
            ctx.notify_table_write(&schema, 1);
            Ok(Some(Out::affected(1, None, tx.read_ts)))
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
            if !schema_is_fast_write_safe(&schema, true)
                || schema.primary_key.len() != 1
                || !schema.columns[schema.pk_col_indices()[0]].name.eq_ignore_ascii_case(where_col)
                || !is_fast_pk_col_write(&schema.columns[schema.pk_col_indices()[0]])
            {
                if cache_ok { tpl.mark_unsupported(tid, eff_db, ep); }
                return Ok(None);
            }
            if cache_ok { tpl.store_schema(tid, eff_db, ep, &schema); }
            let pk_ci = schema.pk_col_indices()[0];
            enum ResolvedAssign<'a> {
                Val(usize, &'a D),
                Delta(usize, i64, bool),
            }
            // Validate all assignment target columns BEFORE any `pk IS NULL` / 0-row early return.
            let mut resolved_assigns = Vec::with_capacity(assigns.len());
            for (cn, fa) in assigns {
                let Some(ci) = schema.column_index(cn) else {
                    if cache_ok { tpl.mark_unsupported(tid, eff_db, ep); }
                    return Ok(None);
                };
                if ci == pk_ci || schema.columns[ci].generated.is_some() {
                    if cache_ok { tpl.mark_unsupported(tid, eff_db, ep); }
                    return Ok(None);
                }
                match fa {
                    FastAssign::Val(fv) => {
                        let Some(rv) = fv.eval(params) else { return Ok(None); };
                        resolved_assigns.push(ResolvedAssign::Val(ci, rv));
                    }
                    FastAssign::Delta { delta, sub } => {
                        if !matches!(
                            schema.columns[ci].data_type,
                            Dt::TinyInt | Dt::SmallInt | Dt::Int | Dt::BigInt
                        ) {
                            if cache_ok { tpl.mark_unsupported(tid, eff_db, ep); }
                            return Ok(None);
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
                        resolved_assigns.push(ResolvedAssign::Delta(ci, d_i64, *sub));
                    }
                }
            }
            let Some(raw_pk) = pk_val.eval(params) else { return Ok(None); };
            if raw_pk.is_null() {
                return Ok(Some(Out::affected(0, None, tx.read_ts)));
            }
            let Some(pk_cast) = coerce_exact_pk_write(raw_pk, &schema.columns[pk_ci]) else {
                return Ok(None);
            };
            ctx.check_storage_quota(0)?;
            // Zero-decode in-place row patch when no assigned column is indexed: avoids decoding
            // all cells into Vec<Datum>, cloning the row, validating unchanged columns, and
            // re-encoding the full row on every interactive-tx PK UPDATE (`ACID_*_Tx`).
            let can_inplace_patch = !resolved_assigns.iter().any(|ra| {
                let ci = match ra {
                    ResolvedAssign::Val(ci, _) | ResolvedAssign::Delta(ci, _, _) => *ci,
                };
                let cname = &schema.columns[ci].name;
                schema.indexes.iter().any(|idx| {
                    idx.columns.iter().any(|ic| ic.eq_ignore_ascii_case(cname))
                })
            });
            if can_inplace_patch {
                let mut patches = Vec::with_capacity(resolved_assigns.len());
                let mut patches_ok = true;
                for ra in &resolved_assigns {
                    match *ra {
                        ResolvedAssign::Val(ci, rv) => {
                            let col = &schema.columns[ci];
                            let Ok(cast_v) = cast_column(rv, col) else {
                                patches_ok = false;
                                break;
                            };
                            if (cast_v.is_null() && !col.nullable)
                                || matches!(
                                    (&col.data_type, &cast_v),
                                    (Dt::Varchar(Some(max_l)), D::String(s)) if s.chars().count() > *max_l as usize
                                )
                                || match &cast_v {
                                    D::Jsonb(jb) => jb.len() > schema.blob_inline_threshold_bytes,
                                    D::Bytes(b) => b.len() > schema.blob_inline_threshold_bytes,
                                    D::String(s) => s.len() > schema.blob_inline_threshold_bytes,
                                    _ => false,
                                }
                            {
                                patches_ok = false;
                                break;
                            }
                            patches.push(simpledb_common::codec::RowColPatch::SetDatum {
                                col_idx: ci as u16,
                                value: cast_v,
                            });
                        }
                        ResolvedAssign::Delta(ci, d, sub) => {
                            let col = &schema.columns[ci];
                            let Some((min, max)) = signed_int_bounds(&col.data_type) else {
                                patches_ok = false;
                                break;
                            };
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
                if patches_ok {
                    let epk = encode_pk_suffix(std::slice::from_ref(&pk_cast));
                    let rk = ctx.row_key(schema.table_id, &epk);
                    let Some(raw) = ctx.lock_get(tx, rk.clone(), Lm::Exclusive).await? else {
                        ctx.notify_table_write(&schema, 0);
                        return Ok(Some(Out::affected(0, None, tx.read_ts)));
                    };
                    if let Some(new_bytes) = simpledb_common::codec::patch_encoded_row(
                        &raw,
                        schema.columns.len(),
                        &patches,
                    )? {
                        let d = new_bytes.len().saturating_sub(raw.len()) as u64;
                        ctx.put(tx, rk, new_bytes).await?;
                        if d > 0 {
                            ctx.check_storage_quota(d)?;
                        }
                        ctx.notify_table_write(&schema, 1);
                        return Ok(Some(Out::affected(1, None, tx.read_ts)));
                    }
                    // Fallback if row contains out-of-line blob refs or non-patchable cells.
                    let (oc, or) = ctx.dec_cells(Some(tx), &schema, &epk, &raw).await?;
                    let mut nr = or.clone();
                    for ra in resolved_assigns {
                        match ra {
                            ResolvedAssign::Val(ci, rv) => {
                                nr[ci] = cast_column(rv, &schema.columns[ci])?;
                            }
                            ResolvedAssign::Delta(ci, d, sub) => match &or[ci] {
                                D::Null => {
                                    nr[ci] = cast_column(&D::Null, &schema.columns[ci])?;
                                }
                                D::Int64(cur) => {
                                    let next = if sub {
                                        cur.checked_sub(d)
                                    } else {
                                        cur.checked_add(d)
                                    }
                                    .ok_or_else(|| {
                                        DbError::DataOutOfRange(format!(
                                            "BIGINT value is out of range in '{}'",
                                            schema.columns[ci].name
                                        ))
                                    })?;
                                    nr[ci] = cast_column(&D::Int64(next), &schema.columns[ci])?;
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
                    validate_row(&schema, &nr)?;
                    let d = apply_row_update(ctx, tx, &schema, &epk, &or, &oc, &nr)
                        .await?
                        .max(0) as u64;
                    if d > 0 {
                        ctx.check_storage_quota(d)?;
                    }
                    ctx.notify_table_write(&schema, 1);
                    return Ok(Some(Out::affected(1, None, tx.read_ts)));
                }
            }
            let Some((epk, oc, or)) = lock_and_decode_pk(ctx, tx, &schema, &pk_cast).await? else {
                return Ok(Some(Out::affected(0, None, tx.read_ts)));
            };
            // Cast assignment values ONLY once a matching row is locked so 0-row UPDATEs match standard SQL.
            let mut nr = or.clone();
            for ra in resolved_assigns {
                match ra {
                    ResolvedAssign::Val(ci, rv) => {
                        nr[ci] = cast_column(rv, &schema.columns[ci])?;
                    }
                    ResolvedAssign::Delta(ci, d, sub) => match &or[ci] {
                        D::Null => {
                            nr[ci] = cast_column(&D::Null, &schema.columns[ci])?;
                        }
                        D::Int64(cur) => {
                            let next = if sub {
                                cur.checked_sub(d)
                            } else {
                                cur.checked_add(d)
                            }
                            .ok_or_else(|| {
                                DbError::DataOutOfRange(format!(
                                    "BIGINT value is out of range in '{}'",
                                    schema.columns[ci].name
                                ))
                            })?;
                            nr[ci] = cast_column(&D::Int64(next), &schema.columns[ci])?;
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
            validate_row(&schema, &nr)?;
            let d = apply_row_update(ctx, tx, &schema, &epk, &or, &oc, &nr).await?.max(0) as u64;
            if d > 0 { ctx.check_storage_quota(d)?; }
            ctx.notify_table_write(&schema, 1);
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
            if !schema_is_fast_write_safe(&schema, false)
                || schema.primary_key.len() != 1
                || !schema.columns[schema.pk_col_indices()[0]].name.eq_ignore_ascii_case(where_col)
                || !is_fast_pk_col_write(&schema.columns[schema.pk_col_indices()[0]])
            {
                if cache_ok { tpl.mark_unsupported(tid, eff_db, ep); }
                return Ok(None);
            }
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
            delete_row_and_indexes(ctx, tx, &schema, &or, &oc).await?;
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
    match &tpl.kind {
        FastWriteKind::Insert { db, table, columns, values } => {
            let eff_db = db.as_deref().unwrap_or(database);
            if crate::session::has_temp_table(eff_db, table) {
                return Ok(None);
            }
            let Some(schema) = tpl.cached_schema(tid, eff_db, ep).or_else(|| {
                let s = catalog.get_table_cached(tid, eff_db, table)?;
                tpl.store_schema(tid, eff_db, ep, &s);
                Some(s)
            }) else {
                return Ok(None);
            };
            if !schema_is_fast_write_safe(&schema, true)
                || schema.has_implicit_rowid
                || schema.primary_key.is_empty()
                || !schema.indexes.is_empty()
            {
                return Ok(None);
            }
            catalog.table_locks.check(tid, eff_db, table, true)?;
            tenant.check_privilege(eff_db, Some(table), P::Insert)?;
            let targets: Vec<usize> = if columns.is_empty() {
                schema.visible_columns().into_iter().map(|(i, _)| i).collect()
            } else {
                let mut out = Vec::with_capacity(columns.len());
                for cn in columns {
                    let Some(ci) = schema.column_index(cn) else { return Ok(None); };
                    if out.contains(&ci) { return Ok(None); }
                    out.push(ci);
                }
                out
            };
            if targets.len() != values.len() {
                return Ok(None);
            }
            let mut provided = vec![false; schema.columns.len()];
            for &ci in &targets { provided[ci] = true; }
            if schema.columns.iter().enumerate().any(|(i, c)| !provided[i] && c.default_expr_sql.is_some()) {
                return Ok(None);
            }
            let mut row = vec![D::Null; schema.columns.len()];
            for (&ci, fv) in targets.iter().zip(values.iter()) {
                let Some(raw_v) = fv.eval(params) else { return Ok(None); };
                row[ci] = cast_column(raw_v, &schema.columns[ci])?;
            }
            for (i, col) in schema.columns.iter().enumerate() {
                if !provided[i] {
                    row[i] = default_column_value(col)?;
                }
            }
            if schema.pk_col_indices().into_iter().any(|pi| row[pi].is_null()) {
                return Ok(None);
            }
            if row.iter().any(|v| match v {
                D::Jsonb(jb) => jb.len() > schema.blob_inline_threshold_bytes,
                D::Bytes(b) => b.len() > schema.blob_inline_threshold_bytes,
                D::String(s) => s.len() > schema.blob_inline_threshold_bytes,
                _ => false,
            }) {
                return Ok(None);
            }
            validate_row(&schema, &row)?;
            let epk = encode_table_pk_suffix(&schema, &row);
            let row_key = simpledb_common::codec::encode_row_key_from_pk_bytes(
                tid,
                schema.table_id,
                &epk,
            );
            let row_val = simpledb_common::codec::try_encode_row_inline_ref(&row)?;
            let max_bytes = tenant.quota.max_storage_bytes;
            if max_bytes > 0 {
                let used = engine.tenant_storage_bytes(tid);
                let delta = (row_key.len() + row_val.len()) as u64;
                if used.saturating_add(delta) > max_bytes {
                    return Ok(None);
                }
            }
            if let Some(lsn) = engine
                .try_fast_single_insert(tid, row_key, row_val, receipt_id, min_ts)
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
            if crate::session::has_temp_table(eff_db, table) {
                return Ok(None);
            }
            let Some(schema) = tpl.cached_schema(tid, eff_db, ep).or_else(|| {
                let s = catalog.get_table_cached(tid, eff_db, table)?;
                tpl.store_schema(tid, eff_db, ep, &s);
                Some(s)
            }) else {
                return Ok(None);
            };
            if !schema_is_fast_write_safe(&schema, true)
                || schema.primary_key.len() != 1
                || !schema.columns[schema.pk_col_indices()[0]].name.eq_ignore_ascii_case(where_col)
                || !is_fast_pk_col_write(&schema.columns[schema.pk_col_indices()[0]])
            {
                return Ok(None);
            }
            catalog.table_locks.check(tid, eff_db, table, true)?;
            tenant.check_privilege(eff_db, Some(table), P::Update)?;
            let pk_ci = schema.pk_col_indices()[0];
            let mut patches = Vec::with_capacity(assigns.len());
            for (cn, fa) in assigns {
                let Some(ci) = schema.column_index(cn) else { return Ok(None); };
                if ci == pk_ci || schema.columns[ci].generated.is_some() {
                    return Ok(None);
                }
                let col = &schema.columns[ci];
                // Never bypass secondary/inverted index maintenance if any assigned col is indexed.
                if schema.indexes.iter().any(|idx| {
                    idx.columns.iter().any(|ic| ic.eq_ignore_ascii_case(&col.name))
                }) {
                    return Ok(None);
                }
                match fa {
                    FastAssign::Val(fv) => {
                        let Some(rv) = fv.eval(params) else { return Ok(None); };
                        let Ok(cast_v) = cast_column(rv, col) else { return Ok(None); };
                        if cast_v.is_null() && !col.nullable {
                            return Ok(None);
                        }
                        if let Dt::Varchar(Some(max_l)) = col.data_type
                            && let D::String(s) = &cast_v
                            && s.chars().count() > max_l as usize
                        {
                            return Ok(None);
                        }
                        if match &cast_v {
                            D::Jsonb(jb) => jb.len() > schema.blob_inline_threshold_bytes,
                            D::Bytes(b) => b.len() > schema.blob_inline_threshold_bytes,
                            D::String(s) => s.len() > schema.blob_inline_threshold_bytes,
                            _ => false,
                        } {
                            return Ok(None);
                        }
                        patches.push(simpledb_common::codec::RowColPatch::SetDatum {
                            col_idx: ci as u16,
                            value: cast_v,
                        });
                    }
                    FastAssign::Delta { delta, sub } => {
                        let Some((min, max)) = signed_int_bounds(&col.data_type) else {
                            return Ok(None);
                        };
                        let Some(dv) = delta.eval(params) else { return Ok(None); };
                        let d_i64 = match dv {
                            D::Int64(v) => *v,
                            D::UInt64(u) => match i64::try_from(*u) {
                                Ok(v) => v,
                                Err(_) => return Ok(None),
                            },
                            _ => return Ok(None),
                        };
                        patches.push(simpledb_common::codec::RowColPatch::IntDelta {
                            col_idx: ci as u16,
                            delta: d_i64,
                            sub: *sub,
                            min,
                            max,
                            not_null: !col.nullable,
                        });
                    }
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
            if max_bytes > 0 && engine.tenant_storage_bytes(tid) > max_bytes {
                return Ok(None);
            }
            if let Some((lsn, aff)) = engine
                .try_fast_atomic_update(
                    tid,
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
                return Ok(Some(Out::affected(aff, None, lsn)));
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

/// Fast byte-level parser for plain multi-row literal `INSERT INTO ... VALUES (...), (...)`
/// (>= 2 rows) that bypasses `sqlparser` AST construction and Moka plan cache churn.
/// Conservatively returns `None` on any syntax outside plain literals (placeholders, comments,
/// backslash escapes, expressions, subqueries, `ON DUPLICATE`, `RETURNING`, multiple statements).
pub(crate) fn try_parse_fast_batch_insert(sql: &str) -> Option<FastBatchInsert> {
    let b = sql.as_bytes();
    let n = b.len();
    let mut i = 0usize;
    let skip_ws = |i: &mut usize| {
        while *i < n && b[*i].is_ascii_whitespace() {
            *i += 1;
        }
    };
    let match_kw = |i: &mut usize, kw: &[u8]| -> bool {
        skip_ws(i);
        if *i + kw.len() > n {
            return false;
        }
        if !b[*i..*i + kw.len()].eq_ignore_ascii_case(kw) {
            return false;
        }
        let end = *i + kw.len();
        if end < n && (b[end].is_ascii_alphanumeric() || b[end] == b'_') {
            return false;
        }
        *i = end;
        true
    };
    let parse_ident = |i: &mut usize| -> Option<String> {
        skip_ws(i);
        if *i >= n {
            return None;
        }
        if b[*i] == b'`' {
            *i += 1;
            let start = *i;
            while *i < n && b[*i] != b'`' {
                *i += 1;
            }
            if *i >= n || *i == start {
                return None;
            }
            let s = std::str::from_utf8(&b[start..*i]).ok()?.to_owned();
            *i += 1;
            if *i < n && b[*i] == b'`' {
                return None; // escaped backtick -> fallback
            }
            Some(s)
        } else if b[*i].is_ascii_alphabetic() || b[*i] == b'_' {
            let start = *i;
            *i += 1;
            while *i < n && (b[*i].is_ascii_alphanumeric() || b[*i] == b'_') {
                *i += 1;
            }
            Some(std::str::from_utf8(&b[start..*i]).ok()?.to_owned())
        } else {
            None
        }
    };

    if !match_kw(&mut i, b"INSERT") || !match_kw(&mut i, b"INTO") {
        return None;
    }
    let first = parse_ident(&mut i)?;
    skip_ws(&mut i);
    let (db, table) = if i < n && b[i] == b'.' {
        i += 1;
        (Some(first), parse_ident(&mut i)?)
    } else {
        (None, first)
    };
    skip_ws(&mut i);
    let mut columns = Vec::new();
    if i < n && b[i] == b'(' {
        i += 1;
        loop {
            columns.push(parse_ident(&mut i)?);
            skip_ws(&mut i);
            if i < n && b[i] == b',' {
                i += 1;
                continue;
            }
            if i < n && b[i] == b')' {
                i += 1;
                break;
            }
            return None;
        }
    }
    if !match_kw(&mut i, b"VALUES") {
        return None;
    }

    let mut rows: Vec<Vec<D>> = Vec::with_capacity(64);
    let mut expected_cols: Option<usize> = None;
    loop {
        skip_ws(&mut i);
        if i >= n || b[i] != b'(' {
            return None;
        }
        i += 1;
        let mut row = Vec::with_capacity(expected_cols.unwrap_or(8));
        loop {
            skip_ws(&mut i);
            if i >= n {
                return None;
            }
            let datum = match b[i] {
                b'\'' => {
                    i += 1;
                    let start = i;
                    let mut owned: Option<String> = None;
                    let mut seg_start = start;
                    while i < n {
                        let ch = b[i];
                        if ch == b'\\' {
                            return None; // conservative fallback on backslash escape
                        }
                        if ch == b'\'' {
                            if i + 1 < n && b[i + 1] == b'\'' {
                                let buf = owned.get_or_insert_with(String::new);
                                buf.push_str(std::str::from_utf8(&b[seg_start..i]).ok()?);
                                buf.push('\'');
                                i += 2;
                                seg_start = i;
                                continue;
                            }
                            let val = match owned {
                                Some(mut buf) => {
                                    buf.push_str(std::str::from_utf8(&b[seg_start..i]).ok()?);
                                    buf
                                }
                                None => std::str::from_utf8(&b[start..i]).ok()?.to_owned(),
                            };
                            i += 1;
                            owned = Some(val);
                            break;
                        }
                        i += 1;
                    }
                    D::String(owned?)
                }
                b'-' | b'0'..=b'9' => {
                    let start = i;
                    if b[i] == b'-' {
                        i += 1;
                        if i >= n || !b[i].is_ascii_digit() {
                            return None;
                        }
                    }
                    while i < n && b[i].is_ascii_digit() {
                        i += 1;
                    }
                    let mut has_dot = false;
                    let mut has_exp = false;
                    if i < n && b[i] == b'.' {
                        has_dot = true;
                        i += 1;
                        if i >= n || !b[i].is_ascii_digit() {
                            return None;
                        }
                        while i < n && b[i].is_ascii_digit() {
                            i += 1;
                        }
                    }
                    if i < n && (b[i] == b'e' || b[i] == b'E') {
                        has_exp = true;
                        i += 1;
                        if i < n && (b[i] == b'+' || b[i] == b'-') {
                            i += 1;
                        }
                        if i >= n || !b[i].is_ascii_digit() {
                            return None;
                        }
                        while i < n && b[i].is_ascii_digit() {
                            i += 1;
                        }
                    }
                    let num_s = std::str::from_utf8(&b[start..i]).ok()?;
                    if has_exp {
                        let f = num_s.parse::<f64>().ok()?;
                        if !f.is_finite() {
                            return None;
                        }
                        D::Float64(f)
                    } else if !has_dot && let Ok(v) = num_s.parse::<i64>() {
                        D::Int64(v)
                    } else if let Ok(d) = rust_decimal::Decimal::from_str_exact(num_s) {
                        D::Decimal(d)
                    } else {
                        return None;
                    }
                }
                c if c.is_ascii_alphabetic() => {
                    let start = i;
                    while i < n && (b[i].is_ascii_alphanumeric() || b[i] == b'_') {
                        i += 1;
                    }
                    let word = &b[start..i];
                    if word.eq_ignore_ascii_case(b"NULL") {
                        D::Null
                    } else if word.eq_ignore_ascii_case(b"TRUE") {
                        D::Bool(true)
                    } else if word.eq_ignore_ascii_case(b"FALSE") {
                        D::Bool(false)
                    } else {
                        return None;
                    }
                }
                _ => return None,
            };
            row.push(datum);
            skip_ws(&mut i);
            if i < n && b[i] == b',' {
                i += 1;
                continue;
            }
            if i < n && b[i] == b')' {
                i += 1;
                break;
            }
            return None;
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
        skip_ws(&mut i);
        if i < n && b[i] == b',' {
            i += 1;
            continue;
        }
        break;
    }
    if rows.len() < 2 {
        return None;
    }
    skip_ws(&mut i);
    if i < n && b[i] == b';' {
        i += 1;
        skip_ws(&mut i);
    }
    if i != n {
        return None;
    }
    Some(FastBatchInsert { db, table, columns, rows })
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
    let eff_db = batch.db.as_deref().unwrap_or(database);
    if crate::session::has_temp_table(eff_db, &batch.table) {
        return Ok(None);
    }
    let tid = tenant.tenant_id;
    let Some(schema) = catalog.get_table_cached(tid, eff_db, &batch.table) else {
        return Ok(None);
    };
    if !schema_is_fast_batch_safe(&schema)
        || schema.has_implicit_rowid
        || schema.primary_key.is_empty()
        || !schema
            .indexes
            .iter()
            .all(|idx| matches!(idx.kind, simpledb_catalog::IndexKind::BTree))
    {
        return Ok(None);
    }
    let est_idx_writes = batch.rows.len().saturating_mul(schema.indexes.len());
    if est_idx_writes > 16_384 {
        return Ok(None);
    }
    catalog.table_locks.check(tid, eff_db, &batch.table, true)?;
    tenant.check_privilege(eff_db, Some(&batch.table), P::Insert)?;
    let has_gen = schema.has_generated_columns();
    let targets: Vec<usize> = if batch.columns.is_empty() {
        schema
            .visible_columns()
            .into_iter()
            .filter(|(_, c)| c.generated.is_none())
            .map(|(i, _)| i)
            .collect()
    } else {
        let mut out = Vec::with_capacity(batch.columns.len());
        for cn in &batch.columns {
            let Some(ci) = schema.column_index(cn) else {
                return Ok(None);
            };
            if schema.columns[ci].generated.is_some() || out.contains(&ci) {
                return Ok(None);
            }
            out.push(ci);
        }
        out
    };
    if targets.len() != batch.rows[0].len() {
        return Ok(None);
    }
    let ncols = schema.columns.len();
    let mut provided = vec![false; ncols];
    for &ci in &targets {
        provided[ci] = true;
    }
    if schema
        .columns
        .iter()
        .enumerate()
        .any(|(i, c)| !provided[i] && c.generated.is_none() && c.default_expr_sql.is_some())
    {
        return Ok(None);
    }
    let mut missing_defaults = Vec::new();
    for (i, col) in schema.columns.iter().enumerate() {
        if !provided[i] && col.generated.is_none() {
            missing_defaults.push((i, default_column_value(col)?));
        }
    }
    enum DirectBtreeSpec {
        Single {
            iid: u32,
            ci: usize,
            cc: simpledb_common::Collation,
            norm_str: bool,
        },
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
            idx_specs.push(DirectBtreeSpec::Single {
                iid: idx.index_id,
                ci,
                cc,
                norm_str,
            });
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
            row[ci] = cast_column(val, &schema.columns[ci])?;
        }
        for (i, def_v) in &missing_defaults {
            row[*i] = def_v.clone();
        }
        if has_gen {
            populate_generated_columns(&schema, &mut row)?;
        }
        let any_too_big = row.iter().any(|v| match v {
            D::Jsonb(jb) => jb.len() > schema.blob_inline_threshold_bytes,
            D::Bytes(b) => b.len() > schema.blob_inline_threshold_bytes,
            D::String(s) => s.len() > schema.blob_inline_threshold_bytes,
            _ => false,
        });
        if any_too_big {
            return Ok(None);
        }
        validate_row(&schema, &row)?;
        if pk_cols.iter().any(|&pi| row[pi].is_null()) {
            return Err(DbError::NotNullViolation("PRIMARY".into()));
        }
        let epk = encode_table_pk_suffix(&schema, &row);
        if !seen_epks.insert(epk.clone()) {
            return Err(DbError::DuplicateKey("PRIMARY".into()));
        }
        for spec in &idx_specs {
            let (ik, iv) = match *spec {
                DirectBtreeSpec::Single {
                    iid,
                    ci,
                    cc,
                    norm_str,
                } => {
                    let norm = crate::expr::normalize_datum_for_collation(&row[ci], cc);
                    let val_bytes = if norm_str
                        && let (D::String(o), D::String(n)) = (&row[ci], &norm)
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
                        schema.table_id,
                        iid,
                        &idx_val_buf,
                        &[],
                        Some(&epk),
                    );
                    (ik, val_bytes)
                }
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
        .try_fast_single_shard_batch_insert(tid, encoded, extra_writes, receipt_id, min_ts)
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
    let eff_db = batch.db.as_deref().unwrap_or(ctx.database);
    if crate::session::has_temp_table(eff_db, &batch.table) {
        return Ok(None);
    }
    let lctx = ctx.with_db(eff_db);
    let ctx = &lctx;
    ctx.priv_check(ctx.database, Some(&batch.table), P::Insert)?;
    let schema = ctx.need_tbl_dml(ctx.database, &batch.table, tx).await?;
    if !schema_is_fast_batch_safe(&schema)
        || schema.has_implicit_rowid
        || schema.primary_key.is_empty()
    {
        return Ok(None);
    }
    let has_gen = schema.has_generated_columns();
    let targets: Vec<usize> = if batch.columns.is_empty() {
        schema
            .visible_columns()
            .into_iter()
            .filter(|(_, c)| c.generated.is_none())
            .map(|(i, _)| i)
            .collect()
    } else {
        let mut out = Vec::with_capacity(batch.columns.len());
        for cn in &batch.columns {
            let Some(ci) = schema.column_index(cn) else { return Ok(None); };
            if schema.columns[ci].generated.is_some() || out.contains(&ci) {
                return Ok(None);
            }
            out.push(ci);
        }
        out
    };
    if targets.len() != batch.rows[0].len() {
        return Ok(None);
    }
    let ncols = schema.columns.len();
    let mut provided = vec![false; ncols];
    for &ci in &targets { provided[ci] = true; }
    if schema
        .columns
        .iter()
        .enumerate()
        .any(|(i, c)| !provided[i] && c.generated.is_none() && c.default_expr_sql.is_some())
    {
        return Ok(None);
    }
    let mut missing_defaults = Vec::new();
    for (i, col) in schema.columns.iter().enumerate() {
        if !provided[i] && col.generated.is_none() {
            missing_defaults.push((i, default_column_value(col)?));
        }
    }
    ctx.check_storage_quota(0)?;
    let pk_cols = schema.pk_col_indices();
    let mut prepared: Vec<(Row, Bytes, Bytes)> = Vec::with_capacity(batch.rows.len());
    let mut seen_epks: HashSet<Bytes> = HashSet::with_capacity(batch.rows.len());
    let mut all_inline = true;
    for in_row in &batch.rows {
        ctx.check_timeout()?;
        let mut row = vec![D::Null; ncols];
        for (&ci, val) in targets.iter().zip(in_row.iter()) {
            row[ci] = cast_column(val, &schema.columns[ci])?;
        }
        for (i, def_v) in &missing_defaults {
            row[*i] = def_v.clone();
        }
        if has_gen {
            populate_generated_columns(&schema, &mut row)?;
        }
        if all_inline {
            all_inline = row.iter().all(|v| match v {
                D::Jsonb(jb) => jb.len() <= schema.blob_inline_threshold_bytes,
                D::Bytes(b) => b.len() <= schema.blob_inline_threshold_bytes,
                D::String(s) => s.len() <= schema.blob_inline_threshold_bytes,
                _ => true,
            });
        }
        validate_row(&schema, &row)?;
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
    let probe_keys: Vec<Bytes> = prepared.iter().map(|(_, _, rk)| rk.clone()).collect();
    if !(all_inline && tx.defer_batch_insert_if_supported(ctx.engine, probe_keys.len())) {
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
    let simple_btree_fast = all_inline
        && schema.indexes.iter().all(|idx| {
            !idx.is_unique
                && matches!(idx.kind, simpledb_catalog::IndexKind::BTree)
                && !idx.has_prefix()
                && !idx.has_desc()
                && idx.columns.len() == 1
        });
    let mut wb = 0u64;
    let aff = prepared.len() as u64;
    if simple_btree_fast {
        // Pre-resolve single-column non-unique BTree index metadata once per batch.
        let mut btree_specs: Vec<(u32, usize, simpledb_common::Collation, bool)> =
            Vec::with_capacity(schema.indexes.len());
        for idx in &schema.indexes {
            let Some(ci) = schema.column_index(&idx.columns[0]) else {
                return Ok(None);
            };
            let cc = schema.columns[ci].collation;
            let norm_str = matches!(schema.columns[ci].data_type, Dt::Varchar(_) | Dt::Text)
                && cc.normalizes_keys();
            btree_specs.push((idx.index_id, ci, cc, norm_str));
        }
        let mut idx_val_buf = [D::Null];
        for (row, epk, rk) in prepared {
            ctx.check_timeout()?;
            if wb > 0 { ctx.check_storage_quota(wb)?; }
            for &(iid, ci, cc, norm_str) in &btree_specs {
                let norm = crate::expr::normalize_datum_for_collation(&row[ci], cc);
                let val_bytes = if norm_str
                    && let (D::String(o), D::String(n)) = (&row[ci], &norm)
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
                    schema.table_id,
                    iid,
                    &idx_val_buf,
                    &[],
                    Some(&epk),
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
    ctx.notify_table_write(&schema, aff);
    Ok(Some(Out::affected(aff, None, tx.read_ts)))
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
}
