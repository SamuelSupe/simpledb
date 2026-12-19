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
        assigns: Vec<(String, FastVal)>,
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

pub(crate) struct FastWriteTemplate {
    kind: FastWriteKind,
    min_params: usize,
    /// Negative eligibility cache `(tenant_id, lower_db, catalog_epoch)` for tables whose
    /// schema structurally disqualifies this template (triggers, FKs, UNIQUE, generated, etc.).
    unsupported: std::sync::RwLock<Vec<(TenantId, String, u64)>>,
}

impl FastWriteTemplate {
    fn new(kind: FastWriteKind, min_params: usize) -> Self {
        Self { kind, min_params, unsupported: std::sync::RwLock::new(Vec::new()) }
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
                let fv = FastVal::extract(&a.value, &mut nq)?;
                min_params = min_params.max(val_min_param(&fv));
                assigns.push((cn, fv));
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
            let pk_ci = schema.pk_col_indices()[0];
            // Validate all assignment target columns BEFORE any `pk IS NULL` / 0-row early return.
            let mut resolved_assigns = Vec::with_capacity(assigns.len());
            for (cn, fv) in assigns {
                let Some(ci) = schema.column_index(cn) else {
                    if cache_ok { tpl.mark_unsupported(tid, eff_db, ep); }
                    return Ok(None);
                };
                if ci == pk_ci || schema.columns[ci].generated.is_some() {
                    if cache_ok { tpl.mark_unsupported(tid, eff_db, ep); }
                    return Ok(None);
                }
                let Some(rv) = fv.eval(params) else { return Ok(None); };
                resolved_assigns.push((ci, rv));
            }
            let Some(raw_pk) = pk_val.eval(params) else { return Ok(None); };
            if raw_pk.is_null() {
                return Ok(Some(Out::affected(0, None, tx.read_ts)));
            }
            let Some(pk_cast) = coerce_exact_pk_write(raw_pk, &schema.columns[pk_ci]) else {
                return Ok(None);
            };
            ctx.check_storage_quota(0)?;
            let Some((epk, oc, or)) = lock_and_decode_pk(ctx, tx, &schema, &pk_cast).await? else {
                return Ok(Some(Out::affected(0, None, tx.read_ts)));
            };
            // Cast assignment values ONLY once a matching row is locked so 0-row UPDATEs match standard SQL.
            let mut nr = or.clone();
            for (ci, rv) in resolved_assigns { nr[ci] = cast_column(rv, &schema.columns[ci])?; }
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
