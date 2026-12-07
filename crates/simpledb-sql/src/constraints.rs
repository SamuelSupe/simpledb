use std::cmp::Ordering;
use std::future::Future;
use std::pin::Pin;

use bytes::{Bytes, BytesMut};
use simpledb_catalog::{ForeignKeyDef, IndexDef, IndexKind, IndexState, ReferentialAction, TableSchema, TriggerEvent, TriggerTiming};
use simpledb_common::codec::{
    decode_datum_memcomparable, decode_row_cells_bytes, encode_datum_memcomparable, encode_index_key,
    encode_index_prefix, encode_pk_suffix, encode_row_key_from_pk_bytes, encode_table_row_prefix, prefix_end,
};
use simpledb_common::{Datum, DbError, DbResult, Row};
use simpledb_txn::{LockMode, Transaction};

use crate::executor::ExecCtx;
use crate::expr::{cmp_datum_collation, combine_collation, eval_expr, normalize_datum_for_collation};
use crate::row_io::{apply_row_update, decode_row_from_cells, delete_row_and_indexes, parse_single_expr, populate_generated_columns, table_scope};
use crate::triggers::fire_triggers;

const MAX_CASCADE_DEPTH: usize = 32;

pub fn check_table_constraints(schema: &TableSchema, row: &Row) -> DbResult<()> {
    if schema.check_constraints.is_empty() { return Ok(()); }
    let scope = table_scope(schema, None);
    for ck in &schema.check_constraints {
        let val = eval_expr(&*parse_single_expr(&ck.expr_sql)?, row, &scope)?;
        if !val.is_null() && val.as_bool() == Some(false) {
            return Err(DbError::CheckConstraintViolation(format!("Check constraint '{}' is violated", ck.name)));
        }
    }
    Ok(())
}

pub async fn validate_child_foreign_keys(ctx: &ExecCtx<'_>, tx: &mut Transaction, schema: &TableSchema, row: &Row) -> DbResult<()> {
    if schema.foreign_keys.is_empty() { return Ok(()); }
    for fk in &schema.foreign_keys {
        let mut fk_vals = Vec::with_capacity(fk.columns.len());
        let mut any_null = false;
        for c in &fk.columns {
            let ci = schema.column_index(c).ok_or_else(|| DbError::ColumnNotFound(c.clone()))?;
            if row[ci].is_null() { any_null = true; break; }
            fk_vals.push(row[ci].clone());
        }
        if any_null { continue; }
        let parent = ctx.catalog.get_table_arc(ctx.tenant.tenant_id, ctx.database, &fk.ref_table, Some(tx)).await?
            .ok_or_else(|| DbError::ForeignKeyViolation(format!("{}: referenced table '{}' not found", fk.name, fk.ref_table)))?;
        if !parent_row_exists_and_lock(ctx, tx, &parent, &fk.ref_columns, &fk_vals).await? {
            return Err(DbError::ForeignKeyViolation(format!("{} (`{}` -> `{}`)", fk.name, schema.name, fk.ref_table)));
        }
    }
    Ok(())
}

fn find_matching_btree_index<'a>(schema: &'a TableSchema, cols: &[String], require_ci_if: &[bool]) -> Option<(&'a IndexDef, Vec<usize>)> {
    'outer: for idx in &schema.indexes {
        if idx.state != IndexState::Ready || !matches!(idx.kind, IndexKind::BTree) || idx.columns.len() < cols.len() { continue; }
        let mut perm = Vec::with_capacity(cols.len());
        for ic in &idx.columns[..cols.len()] {
            let Some(pos) = cols.iter().position(|c| c.eq_ignore_ascii_case(ic)) else { continue 'outer; };
            let Some(ci) = schema.column_index(ic) else { continue 'outer; };
            if require_ci_if[pos] && !schema.columns[ci].collation.is_case_insensitive() { continue 'outer; }
            perm.push(pos);
        }
        return Some((idx, perm));
    }
    None
}

async fn scan_index_candidate_epks(ctx: &ExecCtx<'_>, tx: &mut Transaction, schema: &TableSchema, idx: &IndexDef, ordered_vals: &[Datum]) -> DbResult<Vec<Bytes>> {
    let (tid, vis) = (ctx.tenant.tenant_id, ctx.engine.visible_lsn());
    if idx.is_unique && ordered_vals.len() == idx.columns.len() {
        let key = encode_index_key(tid, schema.table_id, idx.index_id, ordered_vals, None);
        let hit = match tx.write_buffer.get(&key)? { Some(v) => v, None => ctx.scoped.get(&key, vis).await? };
        return Ok(hit.into_iter().collect());
    }
    let pfx = encode_index_prefix(tid, schema.table_id, idx.index_id);
    let mut b = BytesMut::from(pfx.as_ref());
    for d in ordered_vals { encode_datum_memcomparable(d, &mut b); }
    let start = b.freeze();
    let end = prefix_end(&start).unwrap_or_else(|| prefix_end(&pfx).unwrap());
    let (ncols, mut pks) = (idx.columns.len(), Vec::new());
    for (k, v) in tx.scan_at(ctx.scoped, &start, &end, vis).await? {
        if idx.is_unique { pks.push(v); } else {
            let (mut rem, mut ok) = (&k[pfx.len()..], true);
            for _ in 0..ncols { match decode_datum_memcomparable(rem) { Ok((_, r)) => rem = r, Err(_) => { ok = false; break; } } }
            if ok { pks.push(k.slice(k.len() - rem.len()..)); }
        }
    }
    Ok(pks)
}

async fn parent_row_exists_and_lock(ctx: &ExecCtx<'_>, tx: &mut Transaction, parent: &TableSchema, ref_cols: &[String], vals: &[Datum]) -> DbResult<bool> {
    let ref_indices: Vec<usize> = ref_cols.iter().map(|c| parent.column_index(c).ok_or_else(|| DbError::ColumnNotFound(c.clone()))).collect::<DbResult<_>>()?;
    // P2-20D: Require exact SQL equality after cast (`c.cmp_sql(v) == Equal`) so lossy casts (e.g. 1.5 -> 1) NEVER falsely pass FK checks!
    let mut casted = Vec::with_capacity(ref_indices.len());
    for (&ci, v) in ref_indices.iter().zip(vals) {
        let Ok(c) = v.cast_to(&parent.columns[ci].data_type) else { return Ok(false); };
        if c.cmp_sql(v) != Ordering::Equal { return Ok(false); }
        casted.push(normalize_datum_for_collation(&c, parent.columns[ci].collation));
    }

    if !parent.has_implicit_rowid && parent.primary_key.len() == ref_cols.len() && parent.primary_key.iter().zip(ref_cols).all(|(a, b)| a.eq_ignore_ascii_case(b)) {
        let rkey = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, parent.table_id, &encode_pk_suffix(&casted));
        return Ok(tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, rkey, LockMode::Shared).await?.is_some());
    }
    let row_matches = |r: &Row| ref_indices.iter().zip(vals).all(|(&ci, v)| {
        v.cast_to(&parent.columns[ci].data_type).is_ok_and(|cv| cv.cmp_sql(v) == Ordering::Equal && cmp_datum_collation(&r[ci], &cv, parent.columns[ci].collation) == Ordering::Equal)
    });
    if let Some((idx, perm)) = find_matching_btree_index(parent, ref_cols, &vec![false; ref_cols.len()]) {
        let ordered: Vec<Datum> = perm.iter().map(|&p| casted[p].clone()).collect();
        for epk in scan_index_candidate_epks(ctx, tx, parent, idx, &ordered).await? {
            let rk = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, parent.table_id, &epk);
            let Some(raw) = tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, rk, LockMode::Shared).await? else { continue; };
            let prow = decode_row_from_cells(ctx, Some(tx), parent, &epk, &decode_row_cells_bytes(&raw)?, None, true).await?;
            if row_matches(&prow) { return Ok(true); }
        }
        return Ok(false);
    }
    let pfx = encode_table_row_prefix(ctx.tenant.tenant_id, parent.table_id);
    for (rk, cand_raw) in tx.scan_at(ctx.scoped, &pfx, &prefix_end(&pfx).unwrap(), ctx.engine.visible_lsn()).await? {
        let epk = &rk[pfx.len()..];
        if !row_matches(&decode_row_from_cells(ctx, Some(tx), parent, epk, &decode_row_cells_bytes(&cand_raw)?, None, true).await?) { continue; }
        let Some(raw) = tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, rk.clone(), LockMode::Shared).await? else { continue; };
        if row_matches(&decode_row_from_cells(ctx, Some(tx), parent, epk, &decode_row_cells_bytes(&raw)?, None, true).await?) { return Ok(true); }
    }
    Ok(false)
}

pub fn enforce_parent_foreign_keys<'a>(ctx: &'a ExecCtx<'a>, tx: &'a mut Transaction, parent: &'a TableSchema, old_parent_row: &'a Row, new_parent_row: Option<&'a Row>, depth: usize) -> Pin<Box<dyn Future<Output = DbResult<()>> + Send + 'a>> {
    Box::pin(async move {
        if !parent.has_inbound_fks { return Ok(()); }
        if depth > MAX_CASCADE_DEPTH { return Err(DbError::ForeignKeyReferenced(format!("foreign key cascade depth limit ({MAX_CASCADE_DEPTH}) exceeded on '{}'", parent.name))); }
        for (child, fk) in ctx.catalog.list_inbound_fks(ctx.tenant.tenant_id, ctx.database, &parent.name, Some(tx)).await?.iter() {
            enforce_single_fk(ctx, tx, parent, child, fk, old_parent_row, new_parent_row, depth).await?;
        }
        Ok(())
    })
}

#[allow(clippy::too_many_arguments)]
async fn enforce_single_fk(ctx: &ExecCtx<'_>, tx: &mut Transaction, parent: &TableSchema, child: &TableSchema, fk: &ForeignKeyDef, old_parent_row: &Row, new_parent_row: Option<&Row>, depth: usize) -> DbResult<()> {
    let ref_idxs: Vec<usize> = fk.ref_columns.iter().map(|c| parent.column_index(c).ok_or_else(|| DbError::ColumnNotFound(c.clone()))).collect::<DbResult<_>>()?;
    let old_ref_vals: Vec<Datum> = ref_idxs.iter().map(|&i| old_parent_row[i].clone()).collect();
    if old_ref_vals.iter().any(Datum::is_null) { return Ok(()); }
    let new_ref_vals: Option<Vec<Datum>> = new_parent_row.map(|nr| ref_idxs.iter().map(|&i| nr[i].clone()).collect());
    if let Some(ref nvals) = new_ref_vals && old_ref_vals.iter().zip(nvals).zip(&ref_idxs).all(|((a, b), &ri)| cmp_datum_collation(a, b, parent.columns[ri].collation) == Ordering::Equal) { return Ok(()); }

    let action = if new_ref_vals.is_some() { fk.on_update } else { fk.on_delete };
    let child_idxs: Vec<usize> = fk.columns.iter().map(|c| child.column_index(c).ok_or_else(|| DbError::ColumnNotFound(c.clone()))).collect::<DbResult<_>>()?;
    let parent_is_ci: Vec<bool> = ref_idxs.iter().map(|&ri| parent.columns[ri].collation.is_case_insensitive()).collect();

    let candidate_epks: Option<Vec<Bytes>> = if let Some((idx, perm)) = find_matching_btree_index(child, &fk.columns, &parent_is_ci) {
        let ordered: Option<Vec<Datum>> = perm.iter().map(|&p| {
            let ci = child_idxs[p];
            old_ref_vals[p].cast_to(&child.columns[ci].data_type).ok().filter(|c| c.cmp_sql(&old_ref_vals[p]) == Ordering::Equal).map(|c| normalize_datum_for_collation(&c, child.columns[ci].collation))
        }).collect();
        match ordered { Some(ord) => Some(scan_index_candidate_epks(ctx, tx, child, idx, &ord).await?), None => None }
    } else if !child.has_implicit_rowid && child.primary_key.len() >= fk.columns.len()
        && child.primary_key.iter().zip(&fk.columns).zip(&parent_is_ci).all(|((a, b), &pci)| a.eq_ignore_ascii_case(b) && (!pci || child.column_index(a).is_some_and(|ci| child.columns[ci].collation.is_case_insensitive())))
    {
        let pfx = encode_table_row_prefix(ctx.tenant.tenant_id, child.table_id);
        let (mut b, mut ok) = (BytesMut::from(pfx.as_ref()), true);
        for (&ci, rv) in child_idxs.iter().zip(&old_ref_vals) {
            if let Ok(c) = rv.cast_to(&child.columns[ci].data_type) && c.cmp_sql(rv) == Ordering::Equal { encode_datum_memcomparable(&normalize_datum_for_collation(&c, child.columns[ci].collation), &mut b); }
            else { ok = false; break; }
        }
        if ok {
            let s = b.freeze(); let e = prefix_end(&s).unwrap_or_else(|| prefix_end(&pfx).unwrap());
            Some(tx.scan_at(ctx.scoped, &s, &e, ctx.engine.visible_lsn()).await?.into_iter().map(|(k, _)| k.slice(pfx.len()..)).collect())
        } else { None }
    } else { None };

    let matches_fk = |r: &Row| child_idxs.iter().zip(&old_ref_vals).zip(&ref_idxs).all(|((&ci, rv), &ri)| {
        !r[ci].is_null() && cmp_datum_collation(&r[ci], rv, combine_collation(child.columns[ci].collation, parent.columns[ri].collation)) == Ordering::Equal
    });

    let epks_to_lock: Vec<Bytes> = match candidate_epks {
        Some(epks) => epks,
        None => {
            let pfx = encode_table_row_prefix(ctx.tenant.tenant_id, child.table_id);
            let mut out = Vec::new();
            for (rk, cand_raw) in tx.scan_at(ctx.scoped, &pfx, &prefix_end(&pfx).unwrap(), ctx.engine.visible_lsn()).await? {
                let epk = rk.slice(pfx.len()..);
                if matches_fk(&decode_row_from_cells(ctx, Some(tx), child, &epk, &decode_row_cells_bytes(&cand_raw)?, None, true).await?) { out.push(epk); }
            }
            out
        }
    };

    for epk in epks_to_lock {
        let rk = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, child.table_id, &epk);
        let Some(raw) = tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, rk, LockMode::Exclusive).await? else { continue; };
        let old_cells = decode_row_cells_bytes(&raw)?;
        let child_row = decode_row_from_cells(ctx, Some(tx), child, &epk, &old_cells, None, true).await?;
        if !matches_fk(&child_row) { continue; }
        match action {
            ReferentialAction::Restrict | ReferentialAction::NoAction => return Err(DbError::ForeignKeyReferenced(format!("{} (`{}` references `{}`)", fk.name, child.name, parent.name))),
            ReferentialAction::Cascade if new_ref_vals.is_none() => {
                fire_triggers(ctx, tx, child, TriggerTiming::Before, TriggerEvent::Delete, Some(&child_row), None).await?;
                let (eff_cells, eff_row) = if child.has_triggers {
                    let Some(latest) = tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, child.table_id, &epk), LockMode::Exclusive).await? else { continue; };
                    let lc = decode_row_cells_bytes(&latest)?;
                    let lr = decode_row_from_cells(ctx, Some(tx), child, &epk, &lc, None, true).await?;
                    (lc, lr)
                } else { (old_cells, child_row) };
                delete_row_and_indexes(ctx, tx, child, &eff_row, &eff_cells).await?;
                enforce_parent_foreign_keys(ctx, tx, child, &eff_row, None, depth + 1).await?;
                fire_triggers(ctx, tx, child, TriggerTiming::After, TriggerEvent::Delete, Some(&eff_row), None).await?;
            }
            ReferentialAction::Cascade | ReferentialAction::SetNull => {
                let mut updated = child_row.clone();
                if action == ReferentialAction::SetNull {
                    for &ci in &child_idxs { if !child.columns[ci].nullable { return Err(DbError::NotNullViolation(child.columns[ci].name.clone())); } updated[ci] = Datum::Null; }
                } else if let Some(ref nvals) = new_ref_vals {
                    for (&ci, nv) in child_idxs.iter().zip(nvals) { updated[ci] = nv.cast_to(&child.columns[ci].data_type)?; }
                }
                fire_triggers(ctx, tx, child, TriggerTiming::Before, TriggerEvent::Update, Some(&child_row), Some(&mut updated)).await?;
                let (eff_cells, eff_row) = if child.has_triggers {
                    let Some(latest) = tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, child.table_id, &epk), LockMode::Exclusive).await? else { continue; };
                    let lc = decode_row_cells_bytes(&latest)?;
                    let lr = decode_row_from_cells(ctx, Some(tx), child, &epk, &lc, None, true).await?;
                    (lc, lr)
                } else { (old_cells, child_row) };
                populate_generated_columns(child, &mut updated)?;
                for (i, c) in child.columns.iter().enumerate() { if !c.nullable && updated[i].is_null() { return Err(DbError::NotNullViolation(c.name.clone())); } }
                check_table_constraints(child, &updated)?;
                validate_child_foreign_keys(ctx, tx, child, &updated).await?;
                let _ = apply_row_update(ctx, tx, child, &epk, &eff_row, &eff_cells, &updated).await?;
                enforce_parent_foreign_keys(ctx, tx, child, &eff_row, Some(&updated), depth + 1).await?;
                fire_triggers(ctx, tx, child, TriggerTiming::After, TriggerEvent::Update, Some(&eff_row), Some(&mut updated)).await?;
            }
        }
    }
    Ok(())
}
