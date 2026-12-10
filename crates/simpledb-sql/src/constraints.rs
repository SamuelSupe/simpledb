use std::cmp::Ordering; use std::collections::{BTreeSet, HashMap, HashSet}; use std::future::Future; use std::pin::Pin; use bytes::{BufMut, Bytes, BytesMut};
use simpledb_catalog::{ForeignKeyDef, IndexDef, IndexKind, IndexState, ReferentialAction, TableSchema, TriggerEvent, TriggerTiming};
use simpledb_common::codec::{ decode_datum_memcomparable, decode_row_cells_bytes, decode_row_into, encode_blob_key, encode_datum_memcomparable, encode_index_key,
    encode_index_prefix, encode_pk_suffix, encode_row_key_from_pk_bytes, encode_table_db_prefix, encode_table_row_prefix, prefix_end, };
use simpledb_common::jsonb::Jsonb;
use simpledb_common::{Datum, DbError, DbResult, Lsn, Row, dec_json}; use simpledb_txn::{LockMode, Transaction}; use crate::executor::ExecCtx;
use crate::expr::{cmp_datum_collation, eval_expr, normalize_datum_for_collation};
use crate::row_io::{BlobReadMode, apply_row_update, decode_row_from_cells, decode_row_with_mask, delete_row_and_indexes, encode_table_pk_suffix, parse_single_expr, populate_generated_columns, table_scope, write_row_and_indexes_with_epk};
use crate::triggers::fire_triggers; const MAX_CASCADE_DEPTH: usize = 32;
pub fn check_table_constraints(schema: &TableSchema, row: &Row) -> DbResult<()> { if schema.check_constraints.is_empty() { return Ok(()); }
    let scope = table_scope(schema, None); for ck in &schema.check_constraints {
        let val = eval_expr(&*parse_single_expr(&ck.expr_sql)?, row, &scope)?;
        if !val.is_null() && val.as_bool() == Some(false) { return Err(DbError::CheckConstraintViolation(format!("Check constraint '{}' is violated", ck.name))); }
        } Ok(()) }
pub async fn validate_child_foreign_keys(ctx: &ExecCtx<'_>, tx: &mut Transaction, schema: &TableSchema, row: &Row) -> DbResult<()> {
    for fk in &schema.foreign_keys { let (mut vals, mut any_null) = (Vec::with_capacity(fk.columns.len()), false); for c in &fk.columns {
            let ci = schema.column_index(c).ok_or_else(|| DbError::ColumnNotFound(c.clone()))?;
            if row[ci].is_null() { any_null = true; break; } vals.push(row[ci].clone()); }
        if any_null { continue; } let parent = ctx.catalog.get_table_for_dml(ctx.tenant.tenant_id, ctx.database, &fk.ref_table, tx, ctx.lock_mgr).await?
        .ok_or_else(|| DbError::ForeignKeyViolation(format!("{}: referenced table '{}' not found", fk.name, fk.ref_table)))?;
        if !parent_row_exists_and_lock(ctx, tx, &parent, &fk.ref_columns, &vals).await? {
            return Err(DbError::ForeignKeyViolation(format!("{} (`{}` -> `{}`)", fk.name, schema.name, fk.ref_table))); } } Ok(()) }
fn build_fk_col_mask(schema: &TableSchema, col_indices: &[usize]) -> (Vec<bool>, bool) {
    let needs_virtual = col_indices
        .iter()
        .any(|&ci| schema.columns[ci].generated.as_ref().is_some_and(|g| !g.stored));
    if needs_virtual {
        return (vec![true; schema.columns.len()], true);
    }
    let mut mask = vec![false; schema.columns.len()];
    for &ci in col_indices {
        mask[ci] = true;
    }
    (mask, false)
}
#[allow(clippy::too_many_arguments)]
async fn decode_pruned_row_at(
    ctx: &ExecCtx<'_>,
    tx: &Transaction,
    schema: &TableSchema,
    epk: &[u8],
    rv: &Bytes,
    mask: &[bool],
    needs_virtual: bool,
    scan_ts: Lsn,
    row_buf: &mut Vec<Datum>,
    blobs_buf: &mut Vec<(usize, simpledb_common::codec::BlobRef)>,
) -> DbResult<()> {
    if needs_virtual {
        *row_buf = decode_row_with_mask(ctx, Some(tx), schema, epk, rv, mask, BlobReadMode::At(scan_ts)).await?;
        return Ok(());
    }
    decode_row_into(rv, schema.columns.len(), Some(mask), row_buf, blobs_buf)?;
    for &(bi, ref br) in blobs_buf.iter() {
        let bkey = encode_blob_key(ctx.tenant.tenant_id, schema.table_id, epk, br.col_id);
        row_buf[bi] = match tx.get_at(ctx.scoped, &bkey, scan_ts).await? {
            Some(b) => Datum::Jsonb(Jsonb::from_trusted_bytes(b)),
            None => Datum::Null,
        };
    }
    Ok(())
}
#[allow(clippy::too_many_arguments)]
async fn parent_row_exists_unlocked_batched(
    ctx: &ExecCtx<'_>,
    tx: &mut Transaction,
    parent: &TableSchema,
    ridxs: &[usize],
    vals: &[Datum],
    casted: &[Datum],
    pk_sig: &Bytes,
    parent_pk_match: bool,
    parent_idx: Option<(&IndexDef, &[usize])>,
    parent_mask: &[bool],
    parent_needs_virtual: bool,
    batch_bytes: usize,
    scan_ts: Lsn,
) -> DbResult<bool> {
    if parent_pk_match {
        let rk = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, parent.table_id, pk_sig);
        return Ok(tx.get_at(ctx.scoped, &rk, scan_ts).await?.is_some());
    }
    let row_matches = |r: &[Datum]| -> bool {
        ridxs.iter().zip(vals).all(|(&ci, v)| {
            v.cast_to(&parent.columns[ci].data_type).is_ok_and(|cv| {
                cv.cmp_sql(v) == Ordering::Equal
                    && cmp_datum_collation(&r[ci], &cv, parent.columns[ci].collation) == Ordering::Equal
            })
        })
    };
    let mut p_row = Vec::with_capacity(parent.columns.len());
    let mut p_blobs = Vec::new();
    if let Some((idx, perm)) = parent_idx {
        let ordered: Vec<Datum> = perm.iter().map(|&p| casted[p].clone()).collect();
        for epk in scan_index_candidate_epks(ctx, tx, parent, idx, &ordered).await? {
            let rk = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, parent.table_id, &epk);
            let Some(raw) = tx.get_at(ctx.scoped, &rk, scan_ts).await? else { continue; };
            decode_pruned_row_at(ctx, tx, parent, &epk, &raw, parent_mask, parent_needs_virtual, scan_ts, &mut p_row, &mut p_blobs).await?;
            if row_matches(&p_row) { return Ok(true); }
        }
        return Ok(false);
    }
    let pfx = encode_table_row_prefix(ctx.tenant.tenant_id, parent.table_id);
    let end = prefix_end(&pfx).unwrap();
    let mut cursor = pfx.clone();
    loop {
        ctx.qos.check_deadline()?;
        let page = tx.scan_at_budgeted(ctx.scoped, &cursor, &end, scan_ts, 512, batch_bytes).await?;
        if page.entries.is_empty() { break; }
        let last_k = page.entries.last().unwrap().0.clone();
        let has_more = page.has_more;
        for (rk, cand) in &page.entries {
            let epk = &rk[pfx.len()..];
            decode_pruned_row_at(ctx, tx, parent, epk, cand, parent_mask, parent_needs_virtual, scan_ts, &mut p_row, &mut p_blobs).await?;
            if row_matches(&p_row) { return Ok(true); }
        }
        drop(page);
        if !has_more { break; }
        let mut next = BytesMut::with_capacity(last_k.len() + 1);
        next.extend_from_slice(&last_k);
        next.put_u8(0);
        cursor = next.freeze();
    }
    Ok(false)
}
pub async fn validate_fk_for_existing_rows_batched(
    ctx: &ExecCtx<'_>,
    tx: &mut Transaction,
    child: &TableSchema,
    parent: &TableSchema,
    fk: &ForeignKeyDef,
) -> DbResult<()> {
    const FK_VALIDATE_BATCH_ROWS: usize = 512;
    const VERIFIED_CACHE_CAP: usize = 4096;
    let cidxs: Vec<usize> = fk.columns.iter()
        .map(|c| child.column_index(c).ok_or_else(|| DbError::ColumnNotFound(c.clone())))
        .collect::<DbResult<_>>()?;
    let ridxs: Vec<usize> = fk.ref_columns.iter()
        .map(|c| parent.column_index(c).ok_or_else(|| DbError::ColumnNotFound(c.clone())))
        .collect::<DbResult<_>>()?;
    let (child_mask, child_needs_virtual) = build_fk_col_mask(child, &cidxs);
    let (parent_mask, parent_needs_virtual) = build_fk_col_mask(parent, &ridxs);
    let eff_mem = ctx.tenant.quota.max_query_memory_bytes
        .min(ctx.tenant.quota.max_tenant_memory_bytes)
        .max(64 * 1024) as usize;
    let batch_bytes = (eff_mem / 8).clamp(64 * 1024, 1024 * 1024);

    let parent_pk_match = !parent.has_implicit_rowid
        && parent.primary_key.len() == fk.ref_columns.len()
        && parent.primary_key.iter().zip(&fk.ref_columns).all(|(a, b)| a.eq_ignore_ascii_case(b));
    let parent_idx_owned = (!parent_pk_match)
        .then(|| find_matching_btree_index(parent, &fk.ref_columns, &vec![false; fk.ref_columns.len()]))
        .flatten();
    let parent_idx_ref = parent_idx_owned.as_ref().map(|(idx, perm)| (*idx, perm.as_slice()));

    let child_pfx = encode_table_row_prefix(ctx.tenant.tenant_id, child.table_id);
    let child_end = prefix_end(&child_pfx).unwrap();
    let mut child_cursor = child_pfx.clone();
    let scan_ts = ctx.engine.visible_lsn();
    let mut child_row = Vec::with_capacity(child.columns.len());
    let mut child_blobs = Vec::new();
    let mut vals = Vec::with_capacity(cidxs.len());
    let mut casted = Vec::with_capacity(ridxs.len());
    let mut verified_cache: HashSet<Bytes> = HashSet::new();

    loop {
        ctx.qos.check_deadline()?;
        let page = tx.scan_at_budgeted(ctx.scoped, &child_cursor, &child_end, scan_ts, FK_VALIDATE_BATCH_ROWS, batch_bytes).await?;
        if page.entries.is_empty() { break; }
        let last_k = page.entries.last().unwrap().0.clone();
        let has_more = page.has_more;
        for (rk, rv) in &page.entries {
            let epk = &rk[child_pfx.len()..];
            decode_pruned_row_at(ctx, tx, child, epk, rv, &child_mask, child_needs_virtual, scan_ts, &mut child_row, &mut child_blobs).await?;
            vals.clear();
            let mut any_null = false;
            for &ci in &cidxs {
                if child_row[ci].is_null() { any_null = true; break; }
                vals.push(child_row[ci].clone());
            }
            if any_null { continue; }
            casted.clear();
            let mut cast_ok = true;
            for (&rci, v) in ridxs.iter().zip(&vals) {
                match v.cast_to(&parent.columns[rci].data_type) {
                    Ok(c) if c.cmp_sql(v) == Ordering::Equal => {
                        casted.push(normalize_datum_for_collation(&c, parent.columns[rci].collation));
                    }
                    _ => { cast_ok = false; break; }
                }
            }
            if !cast_ok {
                return Err(DbError::ForeignKeyViolation(format!("{} (`{}` -> `{}`)", fk.name, child.name, fk.ref_table)));
            }
            let pk_sig = encode_pk_suffix(&casted);
            if verified_cache.contains(&pk_sig) { continue; }
            let exists = parent_row_exists_unlocked_batched(
                ctx, tx, parent, &ridxs, &vals, &casted, &pk_sig, parent_pk_match,
                parent_idx_ref, &parent_mask, parent_needs_virtual, batch_bytes, scan_ts,
            ).await?;
            if !exists {
                return Err(DbError::ForeignKeyViolation(format!("{} (`{}` -> `{}`)", fk.name, child.name, fk.ref_table)));
            }
            if verified_cache.len() < VERIFIED_CACHE_CAP {
                verified_cache.insert(pk_sig);
            }
        }
        drop(page);
        if !has_more { break; }
        let mut next = BytesMut::with_capacity(last_k.len() + 1);
        next.extend_from_slice(&last_k);
        next.put_u8(0);
        child_cursor = next.freeze();
    }
    Ok(())
}
fn ref_cols_are_unique_in_parent(parent: &TableSchema, ref_cols: &[String]) -> bool {
    if !parent.has_implicit_rowid && !parent.primary_key.is_empty() && parent.primary_key.len() <= ref_cols.len()
        && parent.primary_key.iter().all(|pk| ref_cols.iter().any(|rc| rc.eq_ignore_ascii_case(pk)))
    {
        return true;
    }
    parent.indexes.iter().any(|idx| {
        idx.state == IndexState::Ready
            && idx.is_unique
            && matches!(idx.kind, IndexKind::BTree)
            && !idx.columns.is_empty()
            && idx.columns.len() <= ref_cols.len()
            && idx.columns.iter().all(|ic| ref_cols.iter().any(|rc| rc.eq_ignore_ascii_case(ic)))
    })
}
fn self_update_changed_fk_cols(child: &TableSchema, cidxs: &[usize], old_row: &Row, new_row: &Row) -> bool {
    cidxs.iter().any(|&ci| cmp_datum_collation(&old_row[ci], &new_row[ci], child.columns[ci].collation) != Ordering::Equal)
}
fn find_matching_btree_index<'a>(schema: &'a TableSchema, cols: &[String], req_ci: &[bool]) -> Option<(&'a IndexDef, Vec<usize>)> {
    'outer: for idx in &schema.indexes {
        if idx.state != IndexState::Ready || !matches!(idx.kind, IndexKind::BTree) || idx.columns.len() < cols.len() { continue; }
        if idx.is_unique && idx.columns[cols.len()..].iter().any(|ic| schema.column_index(ic).is_none_or(|ci| schema.columns[ci].nullable)) { continue; }
        let mut perm = Vec::with_capacity(cols.len()); for ic in &idx.columns[..cols.len()] {
            let (Some(pos), Some(ci)) = (cols.iter().position(|c| c.eq_ignore_ascii_case(ic)), schema.column_index(ic)) else { continue 'outer; };
            if perm.contains(&pos) || (req_ci[pos] && !schema.columns[ci].collation.is_case_insensitive()) { continue 'outer; } perm.push(pos); }
        return Some((idx, perm)); } None }
async fn scan_index_candidate_epks(ctx: &ExecCtx<'_>, tx: &mut Transaction, schema: &TableSchema, idx: &IndexDef, ordered: &[Datum]) -> DbResult<Vec<Bytes>> {
    let (tid, vis) = (ctx.tenant.tenant_id, ctx.engine.visible_lsn()); if idx.is_unique && ordered.len() == idx.columns.len() {
        let key = encode_index_key(tid, schema.table_id, idx.index_id, ordered, None);
        return Ok(tx.get_at(ctx.scoped, &key, vis).await?.into_iter().collect()); }
    let pfx = encode_index_prefix(tid, schema.table_id, idx.index_id); let mut b = BytesMut::from(pfx.as_ref());
    for d in ordered { encode_datum_memcomparable(d, &mut b); } let start = b.freeze();
    let end = prefix_end(&start).unwrap_or_else(|| prefix_end(&pfx).unwrap()); let (ncols, mut pks) = (idx.columns.len(), Vec::new());
    for (k, v) in tx.scan_at(ctx.scoped, &start, &end, vis).await? { if idx.is_unique { pks.push(v); } else {
            let (mut rem, mut ok) = (&k[pfx.len()..], true);
            for _ in 0..ncols { match decode_datum_memcomparable(rem) { Ok((_, r)) => rem = r, Err(_) => { ok = false; break; } } }
            if ok { pks.push(k.slice(k.len() - rem.len()..)); } } } Ok(pks) }
async fn parent_row_exists_and_lock(ctx: &ExecCtx<'_>, tx: &mut Transaction, parent: &TableSchema, ref_cols: &[String], vals: &[Datum]) -> DbResult<bool> {
    let ridxs: Vec<usize> = ref_cols.iter().map(|c| parent.column_index(c).ok_or_else(|| DbError::ColumnNotFound(c.clone()))).collect::<DbResult<_>>()?;
    let mut casted = Vec::with_capacity(ridxs.len()); for (&ci, v) in ridxs.iter().zip(vals) {
        let Ok(c) = v.cast_to(&parent.columns[ci].data_type) else { return Ok(false); };
        if c.cmp_sql(v) != Ordering::Equal { return Ok(false); }
        casted.push(normalize_datum_for_collation(&c, parent.columns[ci].collation)); }
    if !parent.has_implicit_rowid && parent.primary_key.len() == ref_cols.len() && parent.primary_key.iter().zip(ref_cols).all(|(a, b)| a.eq_ignore_ascii_case(b)) {
        let rk = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, parent.table_id, &encode_pk_suffix(&casted));
        return Ok(tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, rk, LockMode::Shared).await?.is_some()); }
    let matches = |r: &Row| ridxs.iter().zip(vals).all(|(&ci, v)| v.cast_to(&parent.columns[ci].data_type).is_ok_and(|cv| cv.cmp_sql(v) == Ordering::Equal && cmp_datum_collation(&r[ci], &cv, parent.columns[ci].collation) == Ordering::Equal));
    if let Some((idx, perm)) = find_matching_btree_index(parent, ref_cols, &vec![false; ref_cols.len()]) {
        let ordered: Vec<Datum> = perm.iter().map(|&p| casted[p].clone()).collect();
        for epk in scan_index_candidate_epks(ctx, tx, parent, idx, &ordered).await? {
            let rk = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, parent.table_id, &epk);
            let Some(raw) = tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, rk, LockMode::Shared).await? else { continue; };
            if matches(&decode_row_from_cells(ctx, Some(tx), parent, &epk, &decode_row_cells_bytes(&raw)?, None, true).await?) { return Ok(true); }
            } return Ok(false); } let pfx = encode_table_row_prefix(ctx.tenant.tenant_id, parent.table_id);
    let scan_ts = ctx.engine.visible_lsn();
    for (rk, cand) in tx.scan_at(ctx.scoped, &pfx, &prefix_end(&pfx).unwrap(), scan_ts).await? {
        let epk = &rk[pfx.len()..];
        if !matches(&decode_row_from_cells(ctx, Some(tx), parent, epk, &decode_row_cells_bytes(&cand)?, None, BlobReadMode::At(scan_ts)).await?) { continue; }
        let Some(raw) = tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, rk.clone(), LockMode::Shared).await? else { continue; };
        if matches(&decode_row_from_cells(ctx, Some(tx), parent, epk, &decode_row_cells_bytes(&raw)?, None, true).await?) { return Ok(true); }
        } Ok(false) }
pub fn enforce_parent_foreign_keys<'a>(ctx: &'a ExecCtx<'a>, tx: &'a mut Transaction, parent: &'a TableSchema, old_parent_row: &'a Row, new_parent_row: Option<&'a Row>, depth: usize) -> Pin<Box<dyn Future<Output = DbResult<()>> + Send + 'a>> {
    Box::pin(async move { if !parent.has_inbound_fks { return Ok(()); }
        if depth > MAX_CASCADE_DEPTH { return Err(DbError::ForeignKeyReferenced(format!("foreign key cascade depth limit ({MAX_CASCADE_DEPTH}) exceeded on '{}'", parent.name))); }
        // Discover inbound FK child tables at visible_lsn overlaid with tx.write_buffer (sees concurrent children AND respects uncommitted drops).
        let tbp = encode_table_db_prefix(ctx.tenant.tenant_id, parent.db_id);
        let vis = ctx.engine.visible_lsn();
        let mut child_names: Vec<String> = Vec::new();
        for (_, raw_tbl) in tx.scan_at(ctx.scoped, &tbp, &prefix_end(&tbp).unwrap(), vis).await? {
            if let Ok(c) = dec_json::<TableSchema>(&raw_tbl)
                && c.foreign_keys.iter().any(|f| f.ref_table.eq_ignore_ascii_case(&parent.name))
                && !child_names.iter().any(|n| n.eq_ignore_ascii_case(&c.name))
            {
                child_names.push(c.name);
            }
        }
        child_names.sort();
        for cname in child_names {
            let Some(child) = ctx.catalog.get_table_for_dml(ctx.tenant.tenant_id, ctx.database, &cname, tx, ctx.lock_mgr).await? else { continue; };
            let matching_fks: Vec<&ForeignKeyDef> = child.foreign_keys.iter().filter(|f| f.ref_table.eq_ignore_ascii_case(&parent.name)).collect();
            if matching_fks.len() > 1 {
                if let Some(nr) = new_parent_row {
                    enforce_multi_fks_on_update(ctx, tx, parent, &child, &matching_fks, old_parent_row, nr, depth).await?;
                } else {
                    enforce_multi_fks_on_delete(ctx, tx, parent, &child, &matching_fks, old_parent_row, depth).await?;
                }
            } else {
                for fk in matching_fks {
                    enforce_single_fk(ctx, tx, parent, &child, fk, old_parent_row, new_parent_row, depth).await?;
                }
            }
        }
        Ok(()) }) }
pub fn enforce_parent_foreign_keys_batch<'a>(
    ctx: &'a ExecCtx<'a>,
    tx: &'a mut Transaction,
    parent: &'a TableSchema,
    transitions: &'a [(&'a Row, &'a Row)],
    depth: usize,
) -> Pin<Box<dyn Future<Output = DbResult<()>> + Send + 'a>> {
    Box::pin(async move {
        if !parent.has_inbound_fks || transitions.is_empty() { return Ok(()); }
        if depth > MAX_CASCADE_DEPTH {
            return Err(DbError::ForeignKeyReferenced(format!("foreign key cascade depth limit ({MAX_CASCADE_DEPTH}) exceeded on '{}'", parent.name)));
        }
        let tbp = encode_table_db_prefix(ctx.tenant.tenant_id, parent.db_id);
        let vis = ctx.engine.visible_lsn();
        let mut child_names: Vec<String> = Vec::new();
        for (_, raw_tbl) in tx.scan_at(ctx.scoped, &tbp, &prefix_end(&tbp).unwrap(), vis).await? {
            if let Ok(c) = dec_json::<TableSchema>(&raw_tbl)
                && c.foreign_keys.iter().any(|f| f.ref_table.eq_ignore_ascii_case(&parent.name))
                && !child_names.iter().any(|n| n.eq_ignore_ascii_case(&c.name))
            {
                child_names.push(c.name);
            }
        }
        child_names.sort();
        struct BatchFkSpec<'b> { fk: &'b ForeignKeyDef, ridxs: Vec<usize>, cidxs: Vec<usize>, pairs: Vec<(Vec<Datum>, Vec<Datum>)> }
        for cname in child_names {
            let Some(child) = ctx.catalog.get_table_for_dml(ctx.tenant.tenant_id, ctx.database, &cname, tx, ctx.lock_mgr).await? else { continue; };
            let matching_fks: Vec<&ForeignKeyDef> = child.foreign_keys.iter().filter(|f| f.ref_table.eq_ignore_ascii_case(&parent.name)).collect();
            let mut specs: Vec<BatchFkSpec<'_>> = Vec::with_capacity(matching_fks.len());
            for fk in matching_fks {
                let ridxs: Vec<usize> = fk.ref_columns.iter().map(|c| parent.column_index(c).ok_or_else(|| DbError::ColumnNotFound(c.clone()))).collect::<DbResult<_>>()?;
                let cidxs: Vec<usize> = fk.columns.iter().map(|c| child.column_index(c).ok_or_else(|| DbError::ColumnNotFound(c.clone()))).collect::<DbResult<_>>()?;
                let ref_is_unique = ref_cols_are_unique_in_parent(parent, &fk.ref_columns);
                let mut pairs = Vec::new();
                for &(old_p, new_p) in transitions {
                    let old_vals: Vec<Datum> = ridxs.iter().map(|&i| old_p[i].clone()).collect();
                    if old_vals.iter().any(Datum::is_null) { continue; }
                    let new_vals: Vec<Datum> = ridxs.iter().map(|&i| new_p[i].clone()).collect();
                    if old_vals.iter().zip(&new_vals).zip(&ridxs).all(|((a, b), &ri)| cmp_datum_collation(a, b, parent.columns[ri].collation) == Ordering::Equal) { continue; }
                    if !ref_is_unique && parent_row_exists_and_lock(ctx, tx, parent, &fk.ref_columns, &old_vals).await? { continue; }
                    pairs.push((old_vals, new_vals));
                }
                if !pairs.is_empty() { specs.push(BatchFkSpec { fk, ridxs, cidxs, pairs }); }
            }
            if specs.is_empty() { continue; }
            let self_updated: HashMap<Bytes, (&Row, &Row)> = if child.table_id == parent.table_id {
                transitions.iter().map(|&(old_p, new_p)| (encode_table_pk_suffix(parent, new_p), (old_p, new_p))).collect()
            } else {
                HashMap::new()
            };
            let mut all_epks: BTreeSet<Bytes> = BTreeSet::new();
            for sp in &specs {
                for (old_vals, _) in &sp.pairs {
                    for epk in collect_fk_candidate_epks(ctx, tx, parent, &child, sp.fk, &sp.ridxs, &sp.cidxs, old_vals).await? {
                        all_epks.insert(epk);
                    }
                }
            }
            let mut staged: Vec<(Bytes, Bytes, Vec<simpledb_common::codec::StoredCell>, Row, Row)> = Vec::new();
            for epk in all_epks {
                let rk = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, child.table_id, &epk);
                let Some(raw) = tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, rk.clone(), LockMode::Exclusive).await? else { continue; };
                let old_cells = decode_row_cells_bytes(&raw)?;
                let child_row = decode_row_from_cells(ctx, Some(tx), &child, &epk, &old_cells, None, true).await?;
                let mut upd = child_row.clone();
                let mut any_matched = false;
                for sp in &specs {
                    if let Some(&(orig_old, orig_new)) = self_updated.get(&epk)
                        && self_update_changed_fk_cols(&child, &sp.cidxs, orig_old, orig_new)
                    {
                        continue;
                    }
                    let matched_pair = sp.pairs.iter().find(|(old_vals, _)| {
                        sp.cidxs.iter().zip(old_vals).zip(&sp.ridxs).all(|((&ci, rv), &ri)| {
                            !child_row[ci].is_null() && cmp_datum_collation(&child_row[ci], rv, parent.columns[ri].collation) == Ordering::Equal
                        })
                    });
                    let Some((_, new_vals)) = matched_pair else { continue; };
                    any_matched = true;
                    match sp.fk.on_update {
                        ReferentialAction::Restrict | ReferentialAction::NoAction => {
                            return Err(DbError::ForeignKeyReferenced(format!("{} (`{}` references `{}`)", sp.fk.name, child.name, parent.name)));
                        }
                        ReferentialAction::SetNull => {
                            for &ci in &sp.cidxs {
                                if !child.columns[ci].nullable { return Err(DbError::NotNullViolation(child.columns[ci].name.clone())); }
                                upd[ci] = Datum::Null;
                            }
                        }
                        ReferentialAction::Cascade => {
                            for (&ci, v) in sp.cidxs.iter().zip(new_vals) {
                                upd[ci] = v.cast_to(&child.columns[ci].data_type)?;
                            }
                        }
                    }
                }
                if !any_matched { continue; }
                fire_triggers(ctx, tx, &child, TriggerTiming::Before, TriggerEvent::Update, Some(&child_row), Some(&mut upd)).await?;
                let (ec, er) = if child.has_triggers {
                    let Some(lat) = tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, rk.clone(), LockMode::Exclusive).await? else { continue; };
                    let lc = decode_row_cells_bytes(&lat)?;
                    let lr = decode_row_from_cells(ctx, Some(tx), &child, &epk, &lc, None, true).await?;
                    (lc, lr)
                } else { (old_cells, child_row) };
                populate_generated_columns(&child, &mut upd)?;
                for (i, c) in child.columns.iter().enumerate() { if !c.nullable && upd[i].is_null() { return Err(DbError::NotNullViolation(c.name.clone())); } }
                check_table_constraints(&child, &upd)?;
                staged.push((epk, rk, ec, er, upd));
            }
            if staged.is_empty() { continue; }
            let applied: Vec<(Row, Row)> = if staged.len() == 1 {
                let (epk, _, ec, er, upd) = staged.pop().unwrap();
                let _ = apply_row_update(ctx, tx, &child, &epk, &er, &ec, &upd).await?;
                vec![(er, upd)]
            } else {
                let mut skipped = vec![false; staged.len()];
                for (i, (epk, rk, ec, er, _)) in staged.iter_mut().enumerate() {
                    if child.has_triggers {
                        let Some(lat) = tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, rk.clone(), LockMode::Exclusive).await? else { skipped[i] = true; continue; };
                        let lc = decode_row_cells_bytes(&lat)?;
                        let lr = decode_row_from_cells(ctx, Some(tx), &child, epk, &lc, None, true).await?;
                        *ec = lc;
                        *er = lr;
                    }
                    delete_row_and_indexes(ctx, tx, &child, er, ec).await?;
                }
                for (i, (_, _, _, _, upd)) in staged.iter().enumerate() {
                    if skipped[i] { continue; }
                    let new_epk = encode_table_pk_suffix(&child, upd);
                    let new_rk = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, child.table_id, &new_epk);
                    if tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, new_rk, LockMode::Exclusive).await?.is_some() {
                        return Err(DbError::DuplicateKey("PRIMARY".into()));
                    }
                    let _ = write_row_and_indexes_with_epk(ctx, tx, &child, upd, None, Some(&new_epk)).await?;
                }
                staged.into_iter().enumerate().filter(|(i, _)| !skipped[*i]).map(|(_, (_, _, _, er, upd))| (er, upd)).collect()
            };
            if applied.is_empty() { continue; }
            let child_trans: Vec<(&Row, &Row)> = applied.iter().map(|(o, n)| (o, n)).collect();
            enforce_parent_foreign_keys_batch(ctx, tx, &child, &child_trans, depth + 1).await?;
            let is_self_ref = child.has_inbound_fks && child.foreign_keys.iter().any(|f| f.ref_table.eq_ignore_ascii_case(&child.name));
            for (er, mut upd) in applied {
                if is_self_ref {
                    let new_epk = encode_table_pk_suffix(&child, &upd);
                    let new_rk = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, child.table_id, &new_epk);
                    if let Some(raw_now) = tx.get_at(ctx.scoped, &new_rk, ctx.engine.visible_lsn()).await? {
                        upd = decode_row_from_cells(ctx, Some(tx), &child, &new_epk, &decode_row_cells_bytes(&raw_now)?, None, true).await?;
                    }
                }
                validate_child_foreign_keys(ctx, tx, &child, &upd).await?;
                fire_triggers(ctx, tx, &child, TriggerTiming::After, TriggerEvent::Update, Some(&er), Some(&mut upd)).await?;
            }
        }
        Ok(())
    })
}
#[allow(clippy::too_many_arguments)]
async fn collect_fk_candidate_epks(ctx: &ExecCtx<'_>, tx: &mut Transaction, parent: &TableSchema, child: &TableSchema, fk: &ForeignKeyDef, ridxs: &[usize], cidxs: &[usize], old_vals: &[Datum]) -> DbResult<Vec<Bytes>> {
    let pci: Vec<bool> = ridxs.iter().map(|&ri| parent.columns[ri].collation.is_case_insensitive()).collect();
    let cand_epks: Option<Vec<Bytes>> = if let Some((idx, perm)) = find_matching_btree_index(child, &fk.columns, &pci) {
        let ord: Option<Vec<Datum>> = perm.iter().map(|&p| { let ci = cidxs[p];
            old_vals[p].cast_to(&child.columns[ci].data_type).ok().filter(|c| c.cmp_sql(&old_vals[p]) == Ordering::Equal).map(|c| normalize_datum_for_collation(&c, child.columns[ci].collation))
            }).collect(); match ord { Some(o) => Some(scan_index_candidate_epks(ctx, tx, child, idx, &o).await?), None => None }
        } else if !child.has_implicit_rowid && child.primary_key.len() >= fk.columns.len()
    && child.primary_key.iter().zip(&fk.columns).zip(&pci).all(|((a, b), &p)| a.eq_ignore_ascii_case(b) && (!p || child.column_index(a).is_some_and(|ci| child.columns[ci].collation.is_case_insensitive())))
    { let pfx = encode_table_row_prefix(ctx.tenant.tenant_id, child.table_id); let (mut b, mut ok) = (BytesMut::from(pfx.as_ref()), true);
        for (&ci, rv) in cidxs.iter().zip(old_vals) {
            if let Ok(c) = rv.cast_to(&child.columns[ci].data_type) && c.cmp_sql(rv) == Ordering::Equal { encode_datum_memcomparable(&normalize_datum_for_collation(&c, child.columns[ci].collation), &mut b); } else { ok = false; break; }
            }
        if ok { let s = b.freeze(); let e = prefix_end(&s).unwrap_or_else(|| prefix_end(&pfx).unwrap());
            Some(tx.scan_at(ctx.scoped, &s, &e, ctx.engine.visible_lsn()).await?.into_iter().map(|(k, _)| k.slice(pfx.len()..)).collect())
            } else { None } } else { None };
    let matches_fk = |r: &Row| cidxs.iter().zip(old_vals).zip(ridxs).all(|((&ci, rv), &ri)| !r[ci].is_null() && cmp_datum_collation(&r[ci], rv, parent.columns[ri].collation) == Ordering::Equal);
    Ok(match cand_epks { Some(v) => v, None => {
            let (pfx, mut out, scan_ts) = (encode_table_row_prefix(ctx.tenant.tenant_id, child.table_id), Vec::new(), ctx.engine.visible_lsn());
            for (rk, cand) in tx.scan_at(ctx.scoped, &pfx, &prefix_end(&pfx).unwrap(), scan_ts).await? {
            let epk = rk.slice(pfx.len()..);
            if matches_fk(&decode_row_from_cells(ctx, Some(tx), child, &epk, &decode_row_cells_bytes(&cand)?, None, BlobReadMode::At(scan_ts)).await?) { out.push(epk); }
            } out } })
}
#[allow(clippy::too_many_arguments)]
async fn finalize_cascaded_child_update(ctx: &ExecCtx<'_>, tx: &mut Transaction, child: &TableSchema, epk: &[u8], rk: Bytes, old_cells: Vec<simpledb_common::codec::StoredCell>, child_row: Row, mut upd: Row, depth: usize) -> DbResult<()> {
    fire_triggers(ctx, tx, child, TriggerTiming::Before, TriggerEvent::Update, Some(&child_row), Some(&mut upd)).await?;
    let (ec, er) = if child.has_triggers {
        let Some(lat) = tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, rk, LockMode::Exclusive).await? else { return Ok(()); };
        let lc = decode_row_cells_bytes(&lat)?; let lr = decode_row_from_cells(ctx, Some(tx), child, epk, &lc, None, true).await?; (lc, lr)
    } else { (old_cells, child_row) };
    populate_generated_columns(child, &mut upd)?;
    for (i, c) in child.columns.iter().enumerate() { if !c.nullable && upd[i].is_null() { return Err(DbError::NotNullViolation(c.name.clone())); } }
    check_table_constraints(child, &upd)?;
    let _ = apply_row_update(ctx, tx, child, epk, &er, &ec, &upd).await?;
    enforce_parent_foreign_keys(ctx, tx, child, &er, Some(&upd), depth + 1).await?;
    if child.has_inbound_fks && child.foreign_keys.iter().any(|f| f.ref_table.eq_ignore_ascii_case(&child.name)) {
        let new_epk = encode_table_pk_suffix(child, &upd);
        let new_rk = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, child.table_id, &new_epk);
        if let Some(raw_now) = tx.get_at(ctx.scoped, &new_rk, ctx.engine.visible_lsn()).await? {
            upd = decode_row_from_cells(ctx, Some(tx), child, &new_epk, &decode_row_cells_bytes(&raw_now)?, None, true).await?;
        }
    }
    validate_child_foreign_keys(ctx, tx, child, &upd).await?;
    fire_triggers(ctx, tx, child, TriggerTiming::After, TriggerEvent::Update, Some(&er), Some(&mut upd)).await
}
#[allow(clippy::too_many_arguments)]
async fn enforce_multi_fks_on_update(ctx: &ExecCtx<'_>, tx: &mut Transaction, parent: &TableSchema, child: &TableSchema, fks: &[&ForeignKeyDef], old_parent_row: &Row, new_parent_row: &Row, depth: usize) -> DbResult<()> {
    struct ActiveFk<'a> { fk: &'a ForeignKeyDef, ridxs: Vec<usize>, cidxs: Vec<usize>, old_vals: Vec<Datum>, new_vals: Vec<Datum> }
    let mut active = Vec::new();
    for &fk in fks {
        let ridxs: Vec<usize> = fk.ref_columns.iter().map(|c| parent.column_index(c).ok_or_else(|| DbError::ColumnNotFound(c.clone()))).collect::<DbResult<_>>()?;
        let old_vals: Vec<Datum> = ridxs.iter().map(|&i| old_parent_row[i].clone()).collect();
        if old_vals.iter().any(Datum::is_null) { continue; }
        let new_vals: Vec<Datum> = ridxs.iter().map(|&i| new_parent_row[i].clone()).collect();
        if old_vals.iter().zip(&new_vals).zip(&ridxs).all(|((a, b), &ri)| cmp_datum_collation(a, b, parent.columns[ri].collation) == Ordering::Equal) { continue; }
        if !ref_cols_are_unique_in_parent(parent, &fk.ref_columns) && parent_row_exists_and_lock(ctx, tx, parent, &fk.ref_columns, &old_vals).await? { continue; }
        let cidxs: Vec<usize> = fk.columns.iter().map(|c| child.column_index(c).ok_or_else(|| DbError::ColumnNotFound(c.clone()))).collect::<DbResult<_>>()?;
        active.push(ActiveFk { fk, ridxs, cidxs, old_vals, new_vals });
    }
    if active.is_empty() { return Ok(()); }
    let self_new_epk = (child.table_id == parent.table_id).then(|| encode_table_pk_suffix(parent, new_parent_row));
    let mut all_epks: BTreeSet<Bytes> = BTreeSet::new();
    for af in &active {
        for epk in collect_fk_candidate_epks(ctx, tx, parent, child, af.fk, &af.ridxs, &af.cidxs, &af.old_vals).await? {
            all_epks.insert(epk);
        }
    }
    for epk in all_epks {
        let rk = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, child.table_id, &epk);
        let Some(raw) = tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, rk.clone(), LockMode::Exclusive).await? else { continue; };
        let old_cells = decode_row_cells_bytes(&raw)?;
        let child_row = decode_row_from_cells(ctx, Some(tx), child, &epk, &old_cells, None, true).await?;
        let mut upd = child_row.clone();
        let mut any_matched = false;
        for af in &active {
            if self_new_epk.as_ref().is_some_and(|se| *se == epk)
                && self_update_changed_fk_cols(child, &af.cidxs, old_parent_row, new_parent_row)
            {
                continue;
            }
            let matched = af.cidxs.iter().zip(&af.old_vals).zip(&af.ridxs).all(|((&ci, rv), &ri)| !child_row[ci].is_null() && cmp_datum_collation(&child_row[ci], rv, parent.columns[ri].collation) == Ordering::Equal);
            if !matched { continue; }
            any_matched = true;
            match af.fk.on_update {
                ReferentialAction::Restrict | ReferentialAction::NoAction => {
                    return Err(DbError::ForeignKeyReferenced(format!("{} (`{}` references `{}`)", af.fk.name, child.name, parent.name)));
                }
                ReferentialAction::SetNull => {
                    for &ci in &af.cidxs {
                        if !child.columns[ci].nullable { return Err(DbError::NotNullViolation(child.columns[ci].name.clone())); }
                        upd[ci] = Datum::Null;
                    }
                }
                ReferentialAction::Cascade => {
                    for (&ci, v) in af.cidxs.iter().zip(&af.new_vals) {
                        upd[ci] = v.cast_to(&child.columns[ci].data_type)?;
                    }
                }
            }
        }
        if !any_matched { continue; }
        finalize_cascaded_child_update(ctx, tx, child, &epk, rk, old_cells, child_row, upd, depth).await?;
    }
    Ok(())
}
#[allow(clippy::too_many_arguments)]
async fn enforce_multi_fks_on_delete(ctx: &ExecCtx<'_>, tx: &mut Transaction, parent: &TableSchema, child: &TableSchema, fks: &[&ForeignKeyDef], old_parent_row: &Row, depth: usize) -> DbResult<()> {
    struct ActiveDelFk<'a> { fk: &'a ForeignKeyDef, ridxs: Vec<usize>, cidxs: Vec<usize>, old_vals: Vec<Datum> }
    let mut active = Vec::new();
    for &fk in fks {
        let ridxs: Vec<usize> = fk.ref_columns.iter().map(|c| parent.column_index(c).ok_or_else(|| DbError::ColumnNotFound(c.clone()))).collect::<DbResult<_>>()?;
        let old_vals: Vec<Datum> = ridxs.iter().map(|&i| old_parent_row[i].clone()).collect();
        if old_vals.iter().any(Datum::is_null) { continue; }
        if !ref_cols_are_unique_in_parent(parent, &fk.ref_columns) && parent_row_exists_and_lock(ctx, tx, parent, &fk.ref_columns, &old_vals).await? { continue; }
        let cidxs: Vec<usize> = fk.columns.iter().map(|c| child.column_index(c).ok_or_else(|| DbError::ColumnNotFound(c.clone()))).collect::<DbResult<_>>()?;
        active.push(ActiveDelFk { fk, ridxs, cidxs, old_vals });
    }
    if active.is_empty() { return Ok(()); }
    let mut all_epks: BTreeSet<Bytes> = BTreeSet::new();
    for af in &active {
        for epk in collect_fk_candidate_epks(ctx, tx, parent, child, af.fk, &af.ridxs, &af.cidxs, &af.old_vals).await? {
            all_epks.insert(epk);
        }
    }
    for epk in all_epks {
        let rk = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, child.table_id, &epk);
        let Some(raw) = tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, rk.clone(), LockMode::Exclusive).await? else { continue; };
        let old_cells = decode_row_cells_bytes(&raw)?;
        let child_row = decode_row_from_cells(ctx, Some(tx), child, &epk, &old_cells, None, true).await?;
        let mut matched_fks: Vec<&ActiveDelFk<'_>> = Vec::new();
        for af in &active {
            let matched = af.cidxs.iter().zip(&af.old_vals).zip(&af.ridxs).all(|((&ci, rv), &ri)| !child_row[ci].is_null() && cmp_datum_collation(&child_row[ci], rv, parent.columns[ri].collation) == Ordering::Equal);
            if matched { matched_fks.push(af); }
        }
        if matched_fks.is_empty() { continue; }
        if let Some(res_fk) = matched_fks.iter().find(|af| matches!(af.fk.on_delete, ReferentialAction::Restrict | ReferentialAction::NoAction)) {
            return Err(DbError::ForeignKeyReferenced(format!("{} (`{}` references `{}`)", res_fk.fk.name, child.name, parent.name)));
        }
        if matched_fks.iter().any(|af| af.fk.on_delete == ReferentialAction::Cascade) {
            fire_triggers(ctx, tx, child, TriggerTiming::Before, TriggerEvent::Delete, Some(&child_row), None).await?;
            let (ec, er) = if child.has_triggers {
                let Some(lat) = tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, rk, LockMode::Exclusive).await? else { continue; };
                let lc = decode_row_cells_bytes(&lat)?; let lr = decode_row_from_cells(ctx, Some(tx), child, &epk, &lc, None, true).await?; (lc, lr)
            } else { (old_cells, child_row) };
            delete_row_and_indexes(ctx, tx, child, &er, &ec).await?;
            enforce_parent_foreign_keys(ctx, tx, child, &er, None, depth + 1).await?;
            fire_triggers(ctx, tx, child, TriggerTiming::After, TriggerEvent::Delete, Some(&er), None).await?;
        } else {
            let mut upd = child_row.clone();
            for af in matched_fks {
                for &ci in &af.cidxs {
                    if !child.columns[ci].nullable { return Err(DbError::NotNullViolation(child.columns[ci].name.clone())); }
                    upd[ci] = Datum::Null;
                }
            }
            finalize_cascaded_child_update(ctx, tx, child, &epk, rk, old_cells, child_row, upd, depth).await?;
        }
    }
    Ok(())
}
#[allow(clippy::too_many_arguments)]
async fn enforce_single_fk(ctx: &ExecCtx<'_>, tx: &mut Transaction, parent: &TableSchema, child: &TableSchema, fk: &ForeignKeyDef, old_parent_row: &Row, new_parent_row: Option<&Row>, depth: usize) -> DbResult<()> {
    let ridxs: Vec<usize> = fk.ref_columns.iter().map(|c| parent.column_index(c).ok_or_else(|| DbError::ColumnNotFound(c.clone()))).collect::<DbResult<_>>()?;
    let old_vals: Vec<Datum> = ridxs.iter().map(|&i| old_parent_row[i].clone()).collect();
    if old_vals.iter().any(Datum::is_null) { return Ok(()); }
    let new_vals: Option<Vec<Datum>> = new_parent_row.map(|nr| ridxs.iter().map(|&i| nr[i].clone()).collect());
    if let Some(ref nv) = new_vals && old_vals.iter().zip(nv).zip(&ridxs).all(|((a, b), &ri)| cmp_datum_collation(a, b, parent.columns[ri].collation) == Ordering::Equal) { return Ok(()); }
    if !ref_cols_are_unique_in_parent(parent, &fk.ref_columns) && parent_row_exists_and_lock(ctx, tx, parent, &fk.ref_columns, &old_vals).await? { return Ok(()); }
    let (action, cidxs) = (if new_vals.is_some() { fk.on_update } else { fk.on_delete }, fk.columns.iter().map(|c| child.column_index(c).ok_or_else(|| DbError::ColumnNotFound(c.clone()))).collect::<DbResult<Vec<_>>>()?);
    let skip_self_epk = if child.table_id == parent.table_id && let Some(nr) = new_parent_row && self_update_changed_fk_cols(child, &cidxs, old_parent_row, nr) {
        Some(encode_table_pk_suffix(parent, nr))
    } else { None };
    let matches_fk = |r: &Row| cidxs.iter().zip(&old_vals).zip(&ridxs).all(|((&ci, rv), &ri)| !r[ci].is_null() && cmp_datum_collation(&r[ci], rv, parent.columns[ri].collation) == Ordering::Equal);
    let epks = collect_fk_candidate_epks(ctx, tx, parent, child, fk, &ridxs, &cidxs, &old_vals).await?;
    for epk in epks {
        if skip_self_epk.as_ref().is_some_and(|se| *se == epk) { continue; }
        let rk = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, child.table_id, &epk);
        let Some(raw) = tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, rk.clone(), LockMode::Exclusive).await? else { continue; };
        let old_cells = decode_row_cells_bytes(&raw)?;
        let child_row = decode_row_from_cells(ctx, Some(tx), child, &epk, &old_cells, None, true).await?;
        if !matches_fk(&child_row) { continue; } match action {
            ReferentialAction::Restrict | ReferentialAction::NoAction => return Err(DbError::ForeignKeyReferenced(format!("{} (`{}` references `{}`)", fk.name, child.name, parent.name))),
            ReferentialAction::Cascade if new_vals.is_none() => {
            fire_triggers(ctx, tx, child, TriggerTiming::Before, TriggerEvent::Delete, Some(&child_row), None).await?;
            let (ec, er) = if child.has_triggers {
            let Some(lat) = tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, rk, LockMode::Exclusive).await? else { continue; };
            let lc = decode_row_cells_bytes(&lat)?; let lr = decode_row_from_cells(ctx, Some(tx), child, &epk, &lc, None, true).await?; (lc, lr)
            } else { (old_cells, child_row) }; delete_row_and_indexes(ctx, tx, child, &er, &ec).await?;
            enforce_parent_foreign_keys(ctx, tx, child, &er, None, depth + 1).await?;
            fire_triggers(ctx, tx, child, TriggerTiming::After, TriggerEvent::Delete, Some(&er), None).await?; }
            ReferentialAction::Cascade | ReferentialAction::SetNull => { let mut upd = child_row.clone();
            if action == ReferentialAction::SetNull {
            for &ci in &cidxs { if !child.columns[ci].nullable { return Err(DbError::NotNullViolation(child.columns[ci].name.clone())); } upd[ci] = Datum::Null; }
            } else if let Some(ref nv) = new_vals {
            for (&ci, v) in cidxs.iter().zip(nv) { upd[ci] = v.cast_to(&child.columns[ci].data_type)?; } }
            finalize_cascaded_child_update(ctx, tx, child, &epk, rk, old_cells, child_row, upd, depth).await?; } } } Ok(()) }
