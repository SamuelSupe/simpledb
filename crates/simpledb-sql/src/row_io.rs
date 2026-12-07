use std::collections::{BTreeSet, HashSet};
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use dashmap::DashMap;
use simpledb_catalog::{IndexDef, IndexKind, IndexState, InvertedIndexOptions, TableSchema};
use simpledb_common::codec::{
    BlobRef, StoredCell, decode_row_cells_bytes, decode_row_projected, encode_blob_key,
    encode_index_key, encode_inverted_index_key, encode_pk_suffix, encode_row_cells,
    encode_row_key_from_pk_bytes, encode_table_row_prefix, prefix_end,
};
use simpledb_common::jsonb::{CanonicalJsonVal, Jsonb};
use simpledb_common::{Datum, DbError, DbResult, Row};
use simpledb_txn::{LockMode, Transaction};
use sqlparser::ast::{CreateIndex, Expr};

use crate::executor::{ExecCtx, classify_functional_or_mv_index};
use crate::expr::{RowScope, datum_to_jsonb, eval_expr, ident_name, normalize_datum_for_collation, object_name_last};
use crate::parser::parse_sql;

static EXPR_PARSE_CACHE: OnceLock<DashMap<String, Arc<Expr>>> = OnceLock::new();

pub fn parse_single_expr(expr_sql: &str) -> DbResult<Arc<Expr>> {
    let cache = EXPR_PARSE_CACHE.get_or_init(DashMap::new);
    if let Some(hit) = cache.get(expr_sql) { return Ok(hit.value().clone()); }
    if let Some(sqlparser::ast::Statement::Query(q)) = parse_sql(&format!("SELECT {expr_sql}"))?.into_iter().next()
        && let sqlparser::ast::SetExpr::Select(sel) = *q.body
        && let Some(sqlparser::ast::SelectItem::UnnamedExpr(e)) = sel.projection.into_iter().next()
    {
        let arc = Arc::new(e);
        if cache.len() < 8_192 { cache.insert(expr_sql.to_string(), arc.clone()); }
        return Ok(arc);
    }
    Err(DbError::SyntaxError(format!("invalid SQL expression: {expr_sql}")))
}

pub fn build_index_def(schema: &TableSchema, ci: &CreateIndex, inverted_hint: bool, state: IndexState) -> DbResult<IndexDef> {
    let idx_name = ci.name.as_ref().map(object_name_last).unwrap_or_else(|| format!("idx_{}", schema.next_index_id));
    let is_inv = inverted_hint || ci.using.as_ref().is_some_and(|u| { let s = u.to_string().to_ascii_uppercase(); s.contains("INVERTED") || s.contains("GIN") });
    let (kind, columns) = if is_inv || ci.columns.len() != 1 {
        let cols: Vec<String> = ci.columns.iter().map(|c| c.column.expr.to_string().trim_matches('`').into()).collect();
        for c in &cols { if schema.column_index(c).is_none() { return Err(DbError::ColumnNotFound(c.clone())); } }
        (if is_inv { IndexKind::Inverted(InvertedIndexOptions::default()) } else { IndexKind::BTree }, cols)
    } else {
        match &ci.columns[0].column.expr {
            Expr::Identifier(id) => { let cn = ident_name(id); if schema.column_index(&cn).is_none() { return Err(DbError::ColumnNotFound(cn)); } (IndexKind::BTree, vec![cn]) }
            Expr::Nested(inner) => classify_functional_or_mv_index(inner)?,
            other => classify_functional_or_mv_index(other)?,
        }
    };
    Ok(IndexDef { index_id: schema.next_index_id, name: idx_name, columns, is_unique: ci.unique, kind, state })
}

pub fn table_scope(schema: &TableSchema, alias: Option<&str>) -> RowScope {
    let cols: Vec<(String, simpledb_common::Collation)> = schema.columns.iter().map(|c| (c.name.clone(), c.collation)).collect();
    RowScope::from_names_with_collations(Some(alias.unwrap_or(&schema.name).into()), &cols)
}

pub fn encode_table_pk_suffix(schema: &TableSchema, row: &Row) -> Bytes {
    let vals: Vec<Datum> = schema.pk_col_indices().iter().map(|&i| normalize_datum_for_collation(&row[i], schema.columns[i].collation)).collect();
    encode_pk_suffix(&vals)
}

pub fn populate_generated_columns(schema: &TableSchema, row: &mut Row) -> DbResult<()> {
    if !schema.has_generated_columns() { return Ok(()); }
    let scope = table_scope(schema, None);
    for (i, col) in schema.columns.iter().enumerate() {
        if let Some(g) = &col.generated {
            let casted = eval_expr(&*parse_single_expr(&g.expr_sql)?, row, &scope)?.cast_to(&col.data_type)?;
            if !col.nullable && casted.is_null() { return Err(DbError::NotNullViolation(col.name.clone())); }
            row[i] = casted;
        }
    }
    Ok(())
}

async fn resolve_blob(ctx: &ExecCtx<'_>, tx: Option<&Transaction>, table_id: u32, epk: &[u8], col_id: u16, current_read: bool) -> DbResult<Datum> {
    let bkey = encode_blob_key(ctx.scoped.tenant_id(), table_id, epk, col_id);
    let blob_bytes = if current_read {
        match tx { Some(t) => match t.write_buffer.get(&bkey)? { Some(b) => b, None => ctx.scoped.get(&bkey, ctx.engine.visible_lsn()).await? }, None => ctx.scoped.get(&bkey, ctx.engine.visible_lsn()).await? }
    } else {
        match tx { Some(t) => t.get_snapshot(ctx.engine, ctx.scoped, &bkey).await?, None => ctx.scoped.get(&bkey, ctx.snapshot_lsn).await? }
    };
    Ok(match blob_bytes { Some(b) => Datum::Jsonb(Jsonb::from_trusted_bytes(b)), None => Datum::Null })
}

fn fill_virtual_generated(schema: &TableSchema, row: &mut Row, include: impl Fn(usize, u16) -> bool) -> DbResult<()> {
    if !schema.columns.iter().any(|c| c.generated.as_ref().is_some_and(|g| !g.stored)) { return Ok(()); }
    let scope = table_scope(schema, None);
    for (i, col) in schema.columns.iter().enumerate() {
        if let Some(g) = &col.generated && !g.stored && include(i, col.col_id) {
            row[i] = eval_expr(&*parse_single_expr(&g.expr_sql)?, row, &scope)?.cast_to(&col.data_type)?;
        }
    }
    Ok(())
}

pub async fn decode_row_from_cells(ctx: &ExecCtx<'_>, tx: Option<&Transaction>, schema: &TableSchema, encoded_pk: &[u8], cells: &[StoredCell], needed_col_ids: Option<&HashSet<u16>>, current_read: bool) -> DbResult<Row> {
    let mut row = Vec::with_capacity(schema.columns.len());
    for idx in 0..schema.columns.len() {
        row.push(match cells.get(idx) {
            Some(StoredCell::Inline(d)) => d.clone(),
            Some(StoredCell::BlobRef(r)) if needed_col_ids.is_none_or(|s| s.contains(&r.col_id)) => resolve_blob(ctx, tx, schema.table_id, encoded_pk, r.col_id, current_read).await?,
            _ => Datum::Null,
        });
    }
    fill_virtual_generated(schema, &mut row, |_, cid| needed_col_ids.is_none_or(|s| s.contains(&cid)))?;
    Ok(row)
}

pub async fn decode_row_with_mask(ctx: &ExecCtx<'_>, tx: Option<&Transaction>, schema: &TableSchema, encoded_pk: &[u8], raw_val: &Bytes, mask: &[bool], current_read: bool) -> DbResult<Row> {
    let mut row = Vec::with_capacity(schema.columns.len());
    for (idx, cell) in decode_row_projected(raw_val, mask)?.into_iter().enumerate() {
        row.push(match cell {
            StoredCell::Inline(d) => d,
            StoredCell::BlobRef(r) if mask.get(idx).copied().unwrap_or(true) => resolve_blob(ctx, tx, schema.table_id, encoded_pk, r.col_id, current_read).await?,
            StoredCell::BlobRef(_) => Datum::Null,
        });
    }
    if row.len() < schema.columns.len() { row.resize(schema.columns.len(), Datum::Null); }
    fill_virtual_generated(schema, &mut row, |i, _| mask.get(i).copied().unwrap_or(true))?;
    Ok(row)
}

pub async fn decode_row_with_pruning(ctx: &ExecCtx<'_>, tx: Option<&Transaction>, schema: &TableSchema, encoded_pk: &[u8], raw_val: &Bytes, needed_col_ids: Option<&HashSet<u16>>, current_read: bool) -> DbResult<Row> {
    if let Some(ids) = needed_col_ids {
        let mask: Vec<bool> = schema.columns.iter().map(|c| ids.contains(&c.col_id)).collect();
        return decode_row_with_mask(ctx, tx, schema, encoded_pk, raw_val, &mask, current_read).await;
    }
    decode_row_from_cells(ctx, tx, schema, encoded_pk, &decode_row_cells_bytes(raw_val)?, None, current_read).await
}

pub async fn find_unique_conflict_pk(ctx: &ExecCtx<'_>, tx: &mut Transaction, schema: &TableSchema, row: &Row) -> DbResult<Option<Bytes>> {
    Ok(find_all_unique_conflict_pks(ctx, tx, schema, row).await?.into_iter().next())
}

pub async fn find_all_unique_conflict_pks(ctx: &ExecCtx<'_>, tx: &mut Transaction, schema: &TableSchema, row: &Row) -> DbResult<Vec<Bytes>> {
    let tid = ctx.scoped.tenant_id();
    let mut out = Vec::new();
    for idx in &schema.indexes {
        if idx.state != IndexState::Ready || !idx.is_unique || !matches!(idx.kind, IndexKind::BTree | IndexKind::Functional { .. }) { continue; }
        let vals = eval_index_values(schema, idx, row)?;
        if vals.iter().any(Datum::is_null) { continue; }
        if let Some(ex) = tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, encode_index_key(tid, schema.table_id, idx.index_id, &vals, None), LockMode::Exclusive).await?
            && !out.contains(&ex)
        {
            out.push(ex);
        }
    }
    Ok(out)
}

pub async fn apply_row_update(ctx: &ExecCtx<'_>, tx: &mut Transaction, schema: &TableSchema, old_epk: &[u8], old_row: &Row, old_cells: &[StoredCell], new_row: &Row) -> DbResult<i64> {
    let new_epk = encode_table_pk_suffix(schema, new_row);
    if new_epk.as_ref() != old_epk {
        let dest = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, schema.table_id, &new_epk);
        if tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, dest, LockMode::Exclusive).await?.is_some() { return Err(DbError::DuplicateKey("PRIMARY".into())); }
        delete_row_and_indexes(ctx, tx, schema, old_row, old_cells).await?;
        write_row_and_indexes_with_epk(ctx, tx, schema, new_row, None, Some(&new_epk)).await
    } else {
        write_row_and_indexes_with_epk(ctx, tx, schema, new_row, Some((old_row, old_cells)), Some(old_epk)).await
    }
}

pub async fn write_row_and_indexes(ctx: &ExecCtx<'_>, tx: &mut Transaction, schema: &TableSchema, row: &Row, old_row: Option<(&Row, &[StoredCell])>) -> DbResult<i64> {
    write_row_and_indexes_with_epk(ctx, tx, schema, row, old_row, None).await
}

pub async fn write_row_and_indexes_with_epk(ctx: &ExecCtx<'_>, tx: &mut Transaction, schema: &TableSchema, row: &Row, old_row: Option<(&Row, &[StoredCell])>, pre_epk: Option<&[u8]>) -> DbResult<i64> {
    let tid = ctx.scoped.tenant_id();
    let owned_epk;
    let encoded_pk: &[u8] = match pre_epk { Some(e) => e, None => { owned_epk = encode_table_pk_suffix(schema, row); &owned_epk } };
    let (row_key, mut delta, mut cells) = (encode_row_key_from_pk_bytes(tid, schema.table_id, encoded_pk), 0i64, Vec::with_capacity(schema.columns.len()));
    for (i, col) in schema.columns.iter().enumerate() {
        if col.generated.as_ref().is_some_and(|g| !g.stored) { cells.push(StoredCell::Inline(Datum::Null)); continue; }
        match &row[i] {
            Datum::Jsonb(jb) if jb.len() > schema.blob_inline_threshold_bytes => {
                let new_ref = BlobRef { col_id: col.col_id, byte_len: jb.len() as u32, fingerprint: jb.fingerprint() };
                let unchanged = old_row.is_some_and(|(or, oc)| matches!(oc.get(i), Some(StoredCell::BlobRef(r)) if r == &new_ref) && matches!(&or[i], Datum::Jsonb(oj) if oj.as_bytes() == jb.as_bytes()));
                if !unchanged {
                    delta += jb.len() as i64;
                    tx.put(ctx.engine, ctx.scoped, ctx.lock_mgr, encode_blob_key(tid, schema.table_id, encoded_pk, col.col_id), jb.as_bytes().clone()).await?;
                }
                cells.push(StoredCell::BlobRef(new_ref));
            }
            val => {
                if let Some((_, oc)) = old_row && let Some(StoredCell::BlobRef(r)) = oc.get(i) {
                    delta -= r.byte_len as i64;
                    tx.delete(ctx.engine, ctx.scoped, ctx.lock_mgr, encode_blob_key(tid, schema.table_id, encoded_pk, r.col_id)).await?;
                }
                cells.push(StoredCell::Inline(val.clone()));
            }
        }
    }
    let old_ref = old_row.map(|(r, _)| r);
    for idx in &schema.indexes { maintain_index(ctx, tx, schema, idx, encoded_pk, Some(row), old_ref).await?; }
    let payload = encode_row_cells(&cells);
    delta += payload.len() as i64;
    tx.put(ctx.engine, ctx.scoped, ctx.lock_mgr, row_key, payload).await?;
    Ok(delta)
}

pub async fn delete_row_and_indexes(ctx: &ExecCtx<'_>, tx: &mut Transaction, schema: &TableSchema, row: &Row, old_cells: &[StoredCell]) -> DbResult<()> {
    let tid = ctx.scoped.tenant_id();
    let epk = encode_table_pk_suffix(schema, row);
    for cell in old_cells { if let StoredCell::BlobRef(r) = cell { tx.delete(ctx.engine, ctx.scoped, ctx.lock_mgr, encode_blob_key(tid, schema.table_id, &epk, r.col_id)).await?; } }
    for idx in &schema.indexes { maintain_index(ctx, tx, schema, idx, &epk, None, Some(row)).await?; }
    tx.delete(ctx.engine, ctx.scoped, ctx.lock_mgr, encode_row_key_from_pk_bytes(tid, schema.table_id, &epk)).await
}

async fn maintain_index(ctx: &ExecCtx<'_>, tx: &mut Transaction, schema: &TableSchema, idx: &IndexDef, epk: &[u8], new_row: Option<&Row>, old_row: Option<&Row>) -> DbResult<()> {
    let tid = ctx.scoped.tenant_id();
    match &idx.kind {
        IndexKind::BTree | IndexKind::Functional { .. } => {
            let old_v = old_row.map(|r| eval_index_values(schema, idx, r)).transpose()?;
            let new_v = new_row.map(|r| eval_index_values(schema, idx, r)).transpose()?;
            let old_k = old_v.as_ref().filter(|v| !(idx.is_unique && v.iter().any(Datum::is_null)))
                .map(|ov| encode_index_key(tid, schema.table_id, idx.index_id, ov, (!idx.is_unique).then_some(epk)));
            let new_k = new_v.as_ref().filter(|v| !(idx.is_unique && v.iter().any(Datum::is_null)))
                .map(|nv| encode_index_key(tid, schema.table_id, idx.index_id, nv, (!idx.is_unique).then_some(epk)));
            // Compare encoded key bytes (NOT semantic Datum::eq) so cross-variant updates never orphan old keys!
            if old_k == new_k { return Ok(()); }
            if let Some(old_k) = old_k {
                if idx.is_unique {
                    if let Some(ex) = tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, old_k.clone(), LockMode::Exclusive).await? && ex.as_ref() == epk { tx.delete(ctx.engine, ctx.scoped, ctx.lock_mgr, old_k).await?; }
                } else { tx.delete(ctx.engine, ctx.scoped, ctx.lock_mgr, old_k).await?; }
            }
            if let Some(k) = new_k {
                if idx.is_unique {
                    if let Some(ex) = tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, k.clone(), LockMode::Exclusive).await? && ex.as_ref() != epk { return Err(DbError::DuplicateKey(idx.name.clone())); }
                    tx.put(ctx.engine, ctx.scoped, ctx.lock_mgr, k, Bytes::copy_from_slice(epk)).await?;
                } else { tx.put(ctx.engine, ctx.scoped, ctx.lock_mgr, k, Bytes::new()).await?; }
            }
        }
        IndexKind::MultiValued { expr_sql, elem_type } => {
            let old_e = old_row.map(|r| eval_multivalued_elems(schema, expr_sql, elem_type, r)).transpose()?.unwrap_or_default();
            let new_e = new_row.map(|r| eval_multivalued_elems(schema, expr_sql, elem_type, r)).transpose()?.unwrap_or_default();
            for rem in old_e.difference(&new_e) { tx.delete(ctx.engine, ctx.scoped, ctx.lock_mgr, encode_inverted_index_key(tid, schema.table_id, idx.index_id, 0, rem, epk)).await?; }
            for add in new_e.difference(&old_e) { tx.put(ctx.engine, ctx.scoped, ctx.lock_mgr, encode_inverted_index_key(tid, schema.table_id, idx.index_id, 0, add, epk), Bytes::new()).await?; }
        }
        IndexKind::Inverted(opts) => {
            let Some(ci) = idx.columns.first().and_then(|c| schema.column_index(c)) else { return Ok(()); };
            let (old_jb, new_jb) = (old_row.and_then(|r| match &r[ci] { Datum::Jsonb(j) => Some(j), _ => None }), new_row.and_then(|r| match &r[ci] { Datum::Jsonb(j) => Some(j), _ => None }));
            let (removed, added) = match (old_jb, new_jb) {
                (Some(o), Some(n)) => if o.as_bytes() == n.as_bytes() { return Ok(()); } else { Jsonb::diff_leaves(o, n, opts.max_depth, &opts.exclude_paths) },
                (Some(o), None) => (o.extract_leaves(opts.max_depth, &opts.exclude_paths).into_iter().collect(), Vec::new()),
                (None, Some(n)) => (Vec::new(), n.extract_leaves(opts.max_depth, &opts.exclude_paths).into_iter().collect()),
                (None, None) => return Ok(()),
            };
            for (path, val) in removed {
                if let Some(pid) = ctx.catalog.lookup_path_id(tid, schema.table_id, idx.index_id, &path, Some(tx)).await? {
                    tx.delete(ctx.engine, ctx.scoped, ctx.lock_mgr, encode_inverted_index_key(tid, schema.table_id, idx.index_id, pid, &val, epk)).await?;
                }
            }
            if !added.is_empty() {
                let paths: Vec<&str> = added.iter().map(|(p, _)| p.as_str()).collect();
                let pids = ctx.catalog.get_or_alloc_path_ids_batch(tid, schema.table_id, idx.index_id, &paths).await?;
                for ((_, val), pid) in added.into_iter().zip(pids) {
                    tx.put(ctx.engine, ctx.scoped, ctx.lock_mgr, encode_inverted_index_key(tid, schema.table_id, idx.index_id, pid, &val, epk), Bytes::new()).await?;
                }
            }
        }
    }
    Ok(())
}

pub async fn maintain_index_entry(ctx: &ExecCtx<'_>, tx: &mut Transaction, schema: &TableSchema, idx: &IndexDef, epk: &[u8], new_row: Option<&Row>, old_row: Option<&Row>) -> DbResult<()> {
    maintain_index(ctx, tx, schema, idx, epk, new_row, old_row).await
}

pub async fn backfill_index(ctx: &ExecCtx<'_>, tx: &mut Transaction, schema: &TableSchema, idx: &IndexDef) -> DbResult<()> {
    let pfx = encode_table_row_prefix(ctx.scoped.tenant_id(), schema.table_id);
    for (k, v) in tx.scan_at(ctx.scoped, &pfx, &prefix_end(&pfx).unwrap(), ctx.engine.visible_lsn()).await? {
        let epk = &k[pfx.len()..];
        let row = decode_row_with_pruning(ctx, Some(tx), schema, epk, &v, None, true).await?;
        maintain_index(ctx, tx, schema, idx, epk, Some(&row), None).await?;
    }
    Ok(())
}

pub(crate) fn canonicalize_functional_datum(val: Datum) -> Datum {
    use rust_decimal::prelude::ToPrimitive;
    use simpledb_common::types::CanonicalNum;
    match val {
        Datum::Float64(f) if f.is_finite() => {
            if f == 0.0 { return Datum::Int64(0); }
            if f.fract() == 0.0 && f >= (i64::MIN as f64) && f < 9_223_372_036_854_775_808.0 {
                return Datum::Int64(f as i64);
            }
            if let Ok(dec) = rust_decimal::Decimal::try_from(f)
                && CanonicalNum::from_decimal(dec) == CanonicalNum::from_f64(f)
            {
                return Datum::Decimal(dec.normalize());
            }
            Datum::Float64(f)
        }
        Datum::Decimal(dec) => {
            if dec.fract().is_zero() && let Some(i) = dec.to_i64() { Datum::Int64(i) }
            else { Datum::Decimal(dec.normalize()) }
        }
        other => other,
    }
}

fn eval_index_values(schema: &TableSchema, idx: &IndexDef, row: &Row) -> DbResult<Vec<Datum>> {
    match &idx.kind {
        IndexKind::BTree => idx.columns.iter().map(|c| { let ci = schema.column_index(c).ok_or_else(|| DbError::ColumnNotFound(c.clone()))?; Ok(normalize_datum_for_collation(&row[ci], schema.columns[ci].collation)) }).collect(),
        IndexKind::Functional { expr_sql } => {
            let parsed = parse_single_expr(expr_sql)?;
            let scope = table_scope(schema, None);
            let mut val = eval_expr(&parsed, row, &scope)?;
            if let Datum::Jsonb(ref j) = val && j.as_ref().object_len().is_none() && j.as_ref().array_len().is_none() {
                val = j.as_ref().to_datum();
            }
            let val = canonicalize_functional_datum(val);
            Ok(vec![normalize_datum_for_collation(&val, crate::expr::expr_collation(&parsed, &scope))])
        }
        _ => Ok(Vec::new()),
    }
}

fn eval_multivalued_elems(schema: &TableSchema, expr_sql: &str, elem_type: &simpledb_common::DataType, row: &Row) -> DbResult<BTreeSet<CanonicalJsonVal>> {
    let val = eval_expr(&*parse_single_expr(expr_sql)?, row, &table_scope(schema, None))?;
    if val.is_null() { return Ok(BTreeSet::new()); }
    let mut out = BTreeSet::new();
    for e in datum_to_jsonb(&val)?.as_ref().array_iter() {
        if let Some(cv) = CanonicalJsonVal::from_datum(&e.to_datum().cast_to(elem_type)?) { out.insert(cv); }
    }
    Ok(out)
}
