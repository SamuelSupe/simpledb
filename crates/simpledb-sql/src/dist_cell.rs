//! Cell-side SQL execution, mutation staging, shared Hash-Join, and Shared Compiled Point Fast-Path (P2 + P3).

use crate::dist_plan::{
    FastSetVal, PointOp, col_id_bare, extract_eq_conjuncts, extract_equi_join_cols,
    extract_limit_offset, get_or_cache_stmt,
};
use crate::executor::ExecutionOutput;
use crate::expr::{
    CompiledPred, EqKey, RowScope, bind_params, cmp_datum_collation, eval_expr, eval_predicate,
    ident_name,
};
use crate::row_io::{cast_column, parse_single_expr, table_scope};
use bytes::Bytes;
use simpledb_catalog::{IndexKind, TableSchema};
use simpledb_common::codec::{
    MVCC_SUBTAG_ROW, StoredCell, decode_row_cells_bytes, encode_datum_memcomparable,
    encode_mvcc_index_logical_key, encode_mvcc_row_logical_key, encode_mvcc_write_subtag_prefix,
    encode_pk_suffix, encode_row_cells, prefix_end,
};
use simpledb_common::{Collation, ColumnMeta, Datum, DbError, DbResult, Lsn, Row, TenantId};
use simpledb_storage::{MutationKind, PercolatorMutation, PercolatorStorage, StorageEngine};
use sqlparser::ast::{
    AssignmentTarget, Expr, OrderByKind, OrderBySort, Select, SelectItem, SetExpr, Statement,
};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

pub fn sort_and_slice_by_indices(
    rows: &mut Vec<Row>,
    order_by: &[(usize, bool)],
    offset: usize,
    limit: Option<usize>,
) {
    if !order_by.is_empty() {
        rows.sort_by(|a, b| {
            for &(ci, desc) in order_by {
                let o = cmp_datum_collation(
                    a.get(ci).unwrap_or(&Datum::Null),
                    b.get(ci).unwrap_or(&Datum::Null),
                    Collation::Utf8mb4Bin,
                );
                if o != std::cmp::Ordering::Equal {
                    return if desc { o.reverse() } else { o };
                }
            }
            std::cmp::Ordering::Equal
        });
    }
    if offset > 0 {
        if offset >= rows.len() {
            rows.clear();
        } else {
            rows.drain(..offset);
        }
    }
    if let Some(lim) = limit {
        rows.truncate(lim);
    }
}

fn parse_bound_stmt(sql: &str, params: &[Datum]) -> DbResult<Statement> {
    let mut st = (*get_or_cache_stmt(sql, !params.is_empty())?.0).clone();
    if !params.is_empty() {
        let mut cur = 0;
        bind_params(&mut st, params, &mut cur)?;
    }
    Ok(st)
}

fn col_metas(schema: &TableSchema, vis: bool) -> (Vec<ColumnMeta>, Vec<usize>) {
    let it: Vec<(usize, &simpledb_catalog::ColumnDef)> = if vis {
        schema.visible_columns()
    } else {
        schema.columns.iter().enumerate().collect()
    };
    (
        it.iter()
            .map(|(_, c)| ColumnMeta {
                name: c.name.clone(),
                data_type: c.data_type.to_string(),
            })
            .collect(),
        it.iter().map(|(i, _)| *i).collect(),
    )
}

pub fn decode_row_inline(schema: &TableSchema, raw: &Bytes) -> DbResult<Row> {
    let mut row: Row = decode_row_cells_bytes(raw)?
        .into_iter()
        .map(|c| match c {
            StoredCell::Inline(d) => d,
            _ => Datum::Null,
        })
        .collect();
    row.resize(schema.columns.len(), Datum::Null);
    if schema
        .columns
        .iter()
        .any(|c| c.generated.as_ref().is_some_and(|g| !g.stored))
    {
        crate::row_io::populate_generated_columns(schema, &mut row)?;
    }
    Ok(row)
}
pub fn encode_row_inline(row: &[Datum]) -> Bytes {
    encode_row_cells(
        &row.iter()
            .cloned()
            .map(StoredCell::Inline)
            .collect::<Vec<_>>(),
    )
}
fn encode_row_pk_lk(schema: &TableSchema, row: &[Datum]) -> Bytes {
    let pk: Vec<_> = schema
        .pk_col_indices()
        .into_iter()
        .map(|ci| row.get(ci).cloned().unwrap_or(Datum::Null))
        .collect();
    encode_mvcc_row_logical_key(&encode_pk_suffix(&pk))
}

fn build_local_index_mutations(
    schema: &TableSchema,
    old_r: Option<&Row>,
    new_r: Option<&Row>,
    out: &mut Vec<PercolatorMutation>,
) {
    let enc = |idx: &simpledb_catalog::IndexDef, r: &Row| -> Option<Bytes> {
        let mut buf = bytes::BytesMut::with_capacity(24);
        for c in &idx.columns {
            encode_datum_memcomparable(
                r.get(schema.column_index(c)?).unwrap_or(&Datum::Null),
                &mut buf,
            );
        }
        let pk: Vec<_> = schema
            .pk_col_indices()
            .into_iter()
            .map(|ci| r.get(ci).cloned().unwrap_or(Datum::Null))
            .collect();
        buf.extend_from_slice(&encode_pk_suffix(&pk));
        Some(encode_mvcc_index_logical_key(idx.index_id, &buf))
    };
    for idx in schema
        .indexes
        .iter()
        .filter(|i| !i.is_global && i.kind == IndexKind::BTree)
    {
        let (ok, nk) = (
            old_r.and_then(|r| enc(idx, r)),
            new_r.and_then(|r| enc(idx, r)),
        );
        if ok == nk {
            continue;
        }
        if let Some(k) = ok {
            out.push(PercolatorMutation {
                logical_key: k,
                kind: MutationKind::Delete,
            });
        }
        if let Some(k) = nk {
            out.push(PercolatorMutation {
                logical_key: k,
                kind: MutationKind::Put(Bytes::new()),
            });
        }
    }
}

fn validate_row(schema: &TableSchema, row: &Row) -> DbResult<()> {
    for (ci, col) in schema.columns.iter().enumerate() {
        if !col.nullable && row.get(ci).is_none_or(Datum::is_null) {
            return Err(DbError::NotNullViolation(col.name.clone()));
        }
    }
    if !schema.check_constraints.is_empty() {
        let scope = table_scope(schema, None);
        for ck in &schema.check_constraints {
            let e = parse_single_expr(&ck.expr_sql)?;
            if matches!(
                eval_expr(&e, row, &scope)?,
                Datum::Bool(false) | Datum::Int64(0)
            ) {
                return Err(DbError::CheckConstraintViolation(ck.name.clone()));
            }
        }
    }
    Ok(())
}

async fn collect_rows_with_overlay(
    perc: &PercolatorStorage,
    schema: &TableSchema,
    tid: TenantId,
    read_ts: u64,
    sel: Option<&Expr>,
    scope: &RowScope,
    ov: &HashMap<Bytes, Option<Bytes>>,
    early: Option<usize>,
) -> DbResult<Vec<(Bytes, Row)>> {
    let cp = sel.and_then(|e| CompiledPred::try_compile(e, scope));
    let hit = |r: &Row| match (&cp, sel) {
        (Some(c), _) => c.eval(r),
        (None, Some(w)) => eval_predicate(w, r, scope),
        _ => Ok(true),
    };
    let mut out = Vec::new();
    let pk = schema.pk_col_indices();
    if let Some(we) = sel
        && !pk.is_empty()
    {
        let eq = extract_eq_conjuncts(schema, "", we);
        if pk.iter().all(|c| eq.contains_key(c)) {
            let lk = encode_mvcc_row_logical_key(&encode_pk_suffix(
                &pk.iter().map(|c| eq[c].clone()).collect::<Vec<_>>(),
            ));
            let raw = match ov.get(&lk) {
                Some(o) => o.clone(),
                None => perc.mvcc_get(tid, schema.table_id, &lk, read_ts).await?,
            };
            if let Some(raw) = raw {
                let r = decode_row_inline(schema, &raw)?;
                if hit(&r)? {
                    out.push((lk, r));
                }
            }
            return Ok(out);
        }
    }
    let sk = encode_mvcc_write_subtag_prefix(tid, schema.table_id, MVCC_SUBTAG_ROW);
    let ek = prefix_end(&sk).ok_or_else(|| DbError::Internal("prefix overflow".into()))?;
    let mut seen = HashSet::new();
    perc.mvcc_visit_puts(tid, schema.table_id, &sk, &ek, read_ts, |lk, raw| {
        let lkb = Bytes::copy_from_slice(lk);
        let eff = if let Some(o) = ov.get(&lkb) {
            seen.insert(lkb.clone());
            match o {
                Some(b) => b,
                None => return Ok(true),
            }
        } else {
            raw
        };
        let r = decode_row_inline(schema, eff)?;
        if hit(&r)? {
            out.push((lkb, r));
            if ov.is_empty() && early.is_some_and(|c| out.len() >= c) {
                return Ok(false);
            }
        }
        Ok(true)
    })
    .await?;
    for (lkb, o) in ov {
        if !seen.contains(lkb)
            && lkb.first() == Some(&MVCC_SUBTAG_ROW)
            && let Some(raw) = o
        {
            let r = decode_row_inline(schema, raw)?;
            if hit(&r)? {
                out.push((lkb.clone(), r));
            }
        }
    }
    Ok(out)
}

pub async fn cell_stage_insert_rows_with_overlay(
    engine: &Arc<dyn StorageEngine>,
    schema: &TableSchema,
    tid: TenantId,
    rows: &[Row],
    ignore: bool,
    start_ts: u64,
    ov: &mut HashMap<Bytes, Option<Bytes>>,
) -> DbResult<(u64, Vec<PercolatorMutation>)> {
    let (perc, mut muts, mut seen, mut aff) = (
        PercolatorStorage::new(engine.clone()),
        Vec::with_capacity(rows.len()),
        HashSet::with_capacity(rows.len()),
        0u64,
    );
    for row in rows {
        validate_row(schema, row)?;
        let lk = encode_row_pk_lk(schema, row);
        let (in_ov, del_ov) = (
            ov.get(&lk).is_some_and(Option::is_some),
            ov.get(&lk).is_some_and(Option::is_none),
        );
        if !seen.insert(lk.clone())
            || in_ov
            || (!del_ov
                && perc
                    .mvcc_get(tid, schema.table_id, &lk, start_ts)
                    .await?
                    .is_some())
        {
            if ignore {
                continue;
            }
            return Err(DbError::DuplicateKey("PRIMARY".into()));
        }
        let enc = encode_row_inline(row);
        ov.insert(lk.clone(), Some(enc.clone()));
        muts.push(PercolatorMutation {
            logical_key: lk,
            kind: MutationKind::Put(enc),
        });
        build_local_index_mutations(schema, None, Some(row), &mut muts);
        aff += 1;
    }
    Ok((aff, muts))
}

pub async fn cell_stage_dml_with_overlay_and_deltas(
    engine: &Arc<dyn StorageEngine>,
    schema: &TableSchema,
    tid: TenantId,
    sql: &str,
    params: &[Datum],
    start_ts: u64,
    ov: &mut HashMap<Bytes, Option<Bytes>>,
) -> DbResult<(
    ExecutionOutput,
    Vec<PercolatorMutation>,
    Vec<(Option<Row>, Option<Row>)>,
)> {
    let perc = PercolatorStorage::new(engine.clone());
    // 100× Cell Fast-Path via shared CompiledPointSql cache (R2-STAB-4: guard generated/on_update/triggers)!
    if !params.is_empty()
        && schema.indexes.is_empty()
        && schema.check_constraints.is_empty()
        && !schema.has_triggers
        && !schema
            .columns
            .iter()
            .any(|c| c.generated.is_some() || c.on_update_precision.is_some())
        && let Ok((_, Some(fast))) = get_or_cache_stmt(sql, true)
        && let PointOp::Update {
            fast_set: Some((ref sc, ref fv, sign)),
        } = fast.op
        && let (Some(pci), Some(sci)) = (schema.column_index(&fast.col), schema.column_index(sc))
        && schema.pk_col_indices().as_slice() == [pci]
        && sci != pci
        && let (Some(pv), Some(vv)) = (
            params.get(fast.param_idx),
            match fv {
                FastSetVal::Param(vp) => params.get(*vp),
                FastSetVal::Const(c) => Some(c),
            },
        )
        && !pv.is_null()
    {
        let lk = encode_mvcc_row_logical_key(&encode_pk_suffix(std::slice::from_ref(
            &cast_column(pv, &schema.columns[pci])?,
        )));
        let raw = match ov.get(&lk) {
            Some(o) => o.clone(),
            None => perc.mvcc_get(tid, schema.table_id, &lk, start_ts).await?,
        };
        let Some(raw) = raw else {
            return Ok((
                ExecutionOutput::affected(0, None, start_ts),
                Vec::new(),
                Vec::new(),
            ));
        };
        let mut row = decode_row_inline(schema, &raw)?;
        let nv = match (sign, &row[sci], vv) {
            (0, _, v) => Some(v.clone()),
            (1, Datum::Int64(a), Datum::Int64(b)) => a.checked_add(*b).map(Datum::Int64),
            (-1, Datum::Int64(a), Datum::Int64(b)) => a.checked_sub(*b).map(Datum::Int64),
            (1, Datum::Float64(a), Datum::Float64(b)) => Some(Datum::Float64(a + b)),
            (-1, Datum::Float64(a), Datum::Float64(b)) => Some(Datum::Float64(a - b)),
            _ => None,
        };
        if let Some(nv) = nv {
            row[sci] = cast_column(&nv, &schema.columns[sci])?;
            if !schema.columns[sci].nullable && row[sci].is_null() {
                return Err(DbError::NotNullViolation(schema.columns[sci].name.clone()));
            }
            let enc = encode_row_inline(&row);
            ov.insert(lk.clone(), Some(enc.clone()));
            return Ok((
                ExecutionOutput::affected(1, None, start_ts),
                vec![PercolatorMutation {
                    logical_key: lk,
                    kind: MutationKind::Put(enc),
                }],
                Vec::new(),
            ));
        }
    }
    let (stmt, scope, track_g) = (
        parse_bound_stmt(sql, params)?,
        table_scope(schema, None),
        schema.indexes.iter().any(|i| i.is_global),
    );
    let (sel, assigns) = match &stmt {
        Statement::Update(u) => (u.selection.as_ref(), Some(&u.assignments)),
        Statement::Delete(d) => (d.selection.as_ref(), None),
        o => {
            return Err(DbError::Unsupported(format!(
                "cell_stage_dml unsupported: {o}"
            )));
        }
    };
    let cands =
        collect_rows_with_overlay(&perc, schema, tid, start_ts, sel, &scope, ov, None).await?;
    let (mut muts, mut deltas, aff) = (
        Vec::with_capacity(cands.len()),
        Vec::new(),
        cands.len() as u64,
    );
    for (old_lk, old_r) in cands {
        let new_r = if let Some(asgs) = assigns {
            let mut nr = old_r.clone();
            let mut assigned = vec![false; schema.columns.len()];
            for a in asgs {
                let AssignmentTarget::ColumnName(obj) = &a.target else {
                    return Err(DbError::Unsupported("tuple assignment".into()));
                };
                let cn = obj
                    .0
                    .last()
                    .map(|p| p.to_string().trim_matches('`').to_string())
                    .unwrap_or_default();
                let ci = schema
                    .column_index(&cn)
                    .ok_or(DbError::ColumnNotFound(cn))?;
                if schema.columns[ci].generated.is_some() {
                    return Err(DbError::SemanticError(format!(
                        "The value specified for generated column '{}' in table '{}' is not allowed",
                        schema.columns[ci].name, schema.name
                    )));
                }
                assigned[ci] = true;
                nr[ci] = cast_column(&eval_expr(&a.value, &old_r, &scope)?, &schema.columns[ci])?;
            }
            if nr != old_r {
                let now_us = chrono::Utc::now().timestamp_micros();
                for (i, col) in schema.columns.iter().enumerate() {
                    if let Some(p) = col.on_update_precision
                        && !assigned[i]
                    {
                        let unit = 10_i64.pow(6 - u32::from(p));
                        nr[i] = Datum::Timestamp(now_us / unit * unit);
                    }
                }
            }
            crate::row_io::populate_generated_columns(schema, &mut nr)?;
            validate_row(schema, &nr)?;
            if encode_row_pk_lk(schema, &nr) != old_lk {
                return Err(DbError::Unsupported(
                    "updating PK/partition key requires DELETE + INSERT".into(),
                ));
            }
            Some(nr)
        } else {
            None
        };
        let kind = match &new_r {
            Some(nr) => {
                let enc = encode_row_inline(nr);
                ov.insert(old_lk.clone(), Some(enc.clone()));
                MutationKind::Put(enc)
            }
            None => {
                ov.insert(old_lk.clone(), None);
                MutationKind::Delete
            }
        };
        muts.push(PercolatorMutation {
            logical_key: old_lk,
            kind,
        });
        build_local_index_mutations(schema, Some(&old_r), new_r.as_ref(), &mut muts);
        if track_g {
            deltas.push((Some(old_r), new_r));
        }
    }
    Ok((ExecutionOutput::affected(aff, None, start_ts), muts, deltas))
}

pub async fn cell_execute_select_with_overlay(
    engine: &Arc<dyn StorageEngine>,
    schema: &TableSchema,
    tid: TenantId,
    sql: &str,
    params: &[Datum],
    read_ts: u64,
    ov: &HashMap<Bytes, Option<Bytes>>,
) -> DbResult<ExecutionOutput> {
    let perc = PercolatorStorage::new(engine.clone());
    // 100× Cell Fast-Path via shared CompiledPointSql cache!
    if !params.is_empty()
        && let Ok((_, Some(fast))) = get_or_cache_stmt(sql, true)
        && let PointOp::Select {
            proj: Some(ref proj),
            limit,
            offset,
        } = fast.op
        && let Some(pci) = schema.column_index(&fast.col)
        && schema.pk_col_indices().as_slice() == [pci]
        && let Some(pv) = params.get(fast.param_idx)
        && !pv.is_null()
    {
        let (mut cols, mut idxs, mut ok) = (Vec::new(), Vec::new(), true);
        for p in proj {
            match p {
                None => {
                    let (vc, vi) = col_metas(schema, true);
                    cols.extend(vc);
                    idxs.extend(vi);
                }
                Some(cn) => match schema.column_index(cn) {
                    Some(i) => {
                        cols.push(ColumnMeta {
                            name: schema.columns[i].name.clone(),
                            data_type: schema.columns[i].data_type.to_string(),
                        });
                        idxs.push(i);
                    }
                    None => {
                        ok = false;
                        break;
                    }
                },
            }
        }
        if ok {
            let lk = encode_mvcc_row_logical_key(&encode_pk_suffix(std::slice::from_ref(
                &cast_column(pv, &schema.columns[pci])?,
            )));
            let raw = match ov.get(&lk) {
                Some(o) => o.clone(),
                None => perc.mvcc_get(tid, schema.table_id, &lk, read_ts).await?,
            };
            let mut rows = Vec::new();
            if offset == 0
                && limit.is_none_or(|l| l > 0)
                && let Some(raw) = raw
            {
                let r = decode_row_inline(schema, &raw)?;
                rows.push(
                    idxs.into_iter()
                        .map(|i| r.get(i).cloned().unwrap_or(Datum::Null))
                        .collect(),
                );
            }
            return Ok(ExecutionOutput {
                columns: cols,
                rows,
                rows_affected: 0,
                last_insert_id: None,
                lsn: read_ts,
                new_database: None,
                executed_ddl: false,
                results: Vec::new(),
            });
        }
    }
    let Statement::Query(q) = parse_bound_stmt(sql, params)? else {
        return Err(DbError::SemanticError("expected SELECT".into()));
    };
    let SetExpr::Select(ref sel) = *q.body else {
        return Err(DbError::Unsupported("non-SELECT body".into()));
    };
    let alias = sel.from.first().and_then(|t| match &t.relation {
        sqlparser::ast::TableFactor::Table { alias, .. } => {
            alias.as_ref().map(|a| ident_name(&a.name))
        }
        _ => None,
    });
    let (scope, (lim, off)) = (
        table_scope(schema, alias.as_deref()),
        extract_limit_offset(&q)?,
    );
    let early = q
        .order_by
        .is_none()
        .then(|| lim.map(|l| l.saturating_add(off)))
        .flatten();
    let mut rows: Vec<Row> = collect_rows_with_overlay(
        &perc,
        schema,
        tid,
        read_ts,
        sel.selection.as_ref(),
        &scope,
        ov,
        early,
    )
    .await?
    .into_iter()
    .map(|(_, r)| r)
    .collect();
    if let Some(OrderByKind::Expressions(oes)) = q.order_by.as_ref().map(|o| &o.kind) {
        let mut keyed: Vec<(Vec<Datum>, Row)> = rows
            .into_iter()
            .map(|r| {
                Ok::<_, DbError>((
                    oes.iter()
                        .map(|o| eval_expr(&o.expr, &r, &scope))
                        .collect::<DbResult<_>>()?,
                    r,
                ))
            })
            .collect::<DbResult<_>>()?;
        let dirs: Vec<_> = oes
            .iter()
            .map(|o| matches!(o.options.sort, Some(OrderBySort::Desc)))
            .collect();
        keyed.sort_by(|(a, _), (b, _)| {
            for (i, &d) in dirs.iter().enumerate() {
                let o = cmp_datum_collation(&a[i], &b[i], Collation::Utf8mb4Bin);
                if o != std::cmp::Ordering::Equal {
                    return if d { o.reverse() } else { o };
                }
            }
            std::cmp::Ordering::Equal
        });
        rows = keyed.into_iter().map(|(_, r)| r).collect();
    }
    if let Some(l) = lim {
        rows.truncate(l.saturating_add(off));
    }
    let (cols, idxs) = col_metas(schema, true);
    project_rows_generic(
        &[(alias.as_deref().unwrap_or(&schema.name), &cols, &idxs)],
        sel,
        &scope,
        rows,
        read_ts,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn execute_hash_join(
    la: &str,
    lc: &[ColumnMeta],
    l_rows: &[Row],
    l_ki: usize,
    ra: &str,
    rc: &[ColumnMeta],
    r_rows: &[Row],
    r_ki: usize,
    is_left: bool,
    sql: &str,
    params: &[Datum],
    lsn: Lsn,
) -> DbResult<ExecutionOutput> {
    let mut ht: HashMap<EqKey, Vec<&Row>> = HashMap::with_capacity(r_rows.len());
    for rr in r_rows {
        let k = rr.get(r_ki).unwrap_or(&Datum::Null);
        if !k.is_null() {
            ht.entry(EqKey::from_datum(k, Collation::Utf8mb4Bin))
                .or_default()
                .push(rr);
        }
    }
    let (null_r, mut joined) = (vec![Datum::Null; rc.len()], Vec::new());
    for lr in l_rows {
        let (k, mut hit) = (lr.get(l_ki).unwrap_or(&Datum::Null), false);
        if !k.is_null()
            && let Some(ms) = ht.get(&EqKey::from_datum(k, Collation::Utf8mb4Bin))
        {
            for rr in ms {
                let mut r = lr.clone();
                r.extend_from_slice(rr);
                joined.push(r);
                hit = true;
            }
        }
        if is_left && !hit {
            let mut r = lr.clone();
            r.extend_from_slice(&null_r);
            joined.push(r);
        }
    }
    let snames: Vec<_> = lc
        .iter()
        .map(|c| (Some(la.into()), c.name.clone()))
        .chain(rc.iter().map(|c| (Some(ra.into()), c.name.clone())))
        .collect();
    let scope = RowScope::from_qualified(&snames);
    let Statement::Query(q) = parse_bound_stmt(sql, params)? else {
        return Err(DbError::SemanticError("expected SELECT JOIN".into()));
    };
    let SetExpr::Select(ref sel) = *q.body else {
        return Err(DbError::Unsupported("non-SELECT join".into()));
    };
    if let Some(ref we) = sel.selection {
        let mut f = Vec::with_capacity(joined.len());
        for r in joined {
            if eval_predicate(we, &r, &scope)? {
                f.push(r);
            }
        }
        joined = f;
    }
    let (li, ri): (Vec<_>, Vec<_>) = (
        (0..lc.len()).collect(),
        (lc.len()..lc.len() + rc.len()).collect(),
    );
    project_rows_generic(&[(la, lc, &li), (ra, rc, &ri)], sel, &scope, joined, lsn)
}

pub async fn cell_execute_colocated_join(
    engine: &Arc<dyn StorageEngine>,
    ls: &TableSchema,
    rs: &TableSchema,
    tid: TenantId,
    sql: &str,
    params: &[Datum],
    read_ts: u64,
) -> DbResult<ExecutionOutput> {
    let Statement::Query(q) = parse_bound_stmt(sql, params)? else {
        return Err(DbError::SemanticError("expected SELECT JOIN".into()));
    };
    let SetExpr::Select(ref sel) = *q.body else {
        return Err(DbError::Unsupported("non-SELECT join".into()));
    };
    let al = |tf: &sqlparser::ast::TableFactor, d: &str| match tf {
        sqlparser::ast::TableFactor::Table { alias: Some(a), .. } => ident_name(&a.name),
        _ => d.into(),
    };
    let (la, join) = (
        al(&sel.from[0].relation, &ls.name),
        sel.from[0]
            .joins
            .first()
            .ok_or_else(|| DbError::SemanticError("missing JOIN".into()))?,
    );
    let ra = al(&join.relation, &rs.name);
    let is_left = matches!(
        join.join_operator,
        sqlparser::ast::JoinOperator::Left(_) | sqlparser::ast::JoinOperator::LeftOuter(_)
    );
    let on = match &join.join_operator {
        sqlparser::ast::JoinOperator::Inner(sqlparser::ast::JoinConstraint::On(e))
        | sqlparser::ast::JoinOperator::Join(sqlparser::ast::JoinConstraint::On(e))
        | sqlparser::ast::JoinOperator::Left(sqlparser::ast::JoinConstraint::On(e))
        | sqlparser::ast::JoinOperator::LeftOuter(sqlparser::ast::JoinConstraint::On(e)) => e,
        _ => return Err(DbError::Unsupported("JOIN requires ON".into())),
    };
    let (lc_n, rc_n) = extract_equi_join_cols(on, &la, &ra)
        .ok_or_else(|| DbError::Unsupported("JOIN requires table-qualified equi-join".into()))?;
    let (l_ki, r_ki) = (
        ls.column_index(&lc_n)
            .ok_or(DbError::ColumnNotFound(lc_n))?,
        rs.column_index(&rc_n)
            .ok_or(DbError::ColumnNotFound(rc_n))?,
    );
    let (lr, rr) = (
        scan_all_partition_rows(engine, ls, tid, read_ts).await?,
        scan_all_partition_rows(engine, rs, tid, read_ts).await?,
    );
    execute_hash_join(
        &la,
        &col_metas(ls, false).0,
        &lr,
        l_ki,
        &ra,
        &col_metas(rs, false).0,
        &rr,
        r_ki,
        is_left,
        sql,
        params,
        read_ts,
    )
}

pub async fn scan_all_partition_rows(
    engine: &Arc<dyn StorageEngine>,
    schema: &TableSchema,
    tid: TenantId,
    read_ts: u64,
) -> DbResult<Vec<Row>> {
    let perc = PercolatorStorage::new(engine.clone());
    let sk = encode_mvcc_write_subtag_prefix(tid, schema.table_id, MVCC_SUBTAG_ROW);
    let ek = prefix_end(&sk).ok_or_else(|| DbError::Internal("prefix overflow".into()))?;
    let mut rows = Vec::new();
    perc.mvcc_visit_puts(tid, schema.table_id, &sk, &ek, read_ts, |_lk, raw| {
        rows.push(decode_row_inline(schema, raw)?);
        Ok(true)
    })
    .await?;
    Ok(rows)
}

fn project_rows_generic(
    tables: &[(&str, &[ColumnMeta], &[usize])],
    sel: &Select,
    scope: &RowScope,
    rows: Vec<Row>,
    lsn: Lsn,
) -> DbResult<ExecutionOutput> {
    enum Step<'a> {
        Idx(usize),
        Expr(&'a Expr),
    }
    let (mut cols, mut steps) = (Vec::new(), Vec::new());
    for it in &sel.projection {
        match it {
            SelectItem::Wildcard(_) => {
                for &(_, cs, is) in tables {
                    cols.extend(cs.iter().cloned());
                    steps.extend(is.iter().map(|&i| Step::Idx(i)));
                }
            }
            SelectItem::QualifiedWildcard(obj, _) => {
                let qn = obj.to_string();
                let qn = qn.trim_matches('`');
                for &(al, cs, is) in tables {
                    if al.eq_ignore_ascii_case(qn) {
                        cols.extend(cs.iter().cloned());
                        steps.extend(is.iter().map(|&i| Step::Idx(i)));
                    }
                }
            }
            SelectItem::UnnamedExpr(e) => {
                cols.push(ColumnMeta {
                    name: col_id_bare(e).unwrap_or_else(|| e.to_string()),
                    data_type: "ANY".into(),
                });
                steps.push(Step::Expr(e));
            }
            SelectItem::ExprWithAlias { expr, alias } => {
                cols.push(ColumnMeta {
                    name: ident_name(alias),
                    data_type: "ANY".into(),
                });
                steps.push(Step::Expr(expr));
            }
            _ => return Err(DbError::Unsupported("unsupported projection item".into())),
        }
    }
    let out_rows = rows
        .into_iter()
        .map(|r| {
            steps
                .iter()
                .map(|s| match s {
                    Step::Idx(i) => Ok(r.get(*i).cloned().unwrap_or(Datum::Null)),
                    Step::Expr(e) => eval_expr(e, &r, scope),
                })
                .collect::<DbResult<Row>>()
        })
        .collect::<DbResult<Vec<_>>>()?;
    Ok(ExecutionOutput {
        columns: cols,
        rows: out_rows,
        rows_affected: 0,
        last_insert_id: None,
        lsn,
        new_database: None,
        executed_ddl: false,
        results: Vec::new(),
    })
}
