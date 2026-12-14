use crate::executor::ExecCtx;
use crate::expr::{EqKey, cmp_datum_collation, eval_expr, normalize_datum_for_collation};
use crate::row_io::{
    BlobReadMode, apply_row_update, cast_column, decode_row_from_cells, decode_row_with_mask,
    delete_row_and_indexes, encode_table_pk_suffix, parse_single_expr, populate_generated_columns,
    table_scope, write_row_and_indexes_with_epk,
};
use crate::triggers::fire_triggers;
use bytes::{BufMut, Bytes, BytesMut};
use simpledb_catalog::{
    ColumnDef, ForeignKeyDef, IndexDef, IndexKind, IndexState, ReferentialAction, TableSchema,
    TriggerEvent, TriggerTiming,
};
use simpledb_common::codec::{
    StoredCell, decode_datum_memcomparable, decode_row_cells_bytes, decode_row_into,
    encode_blob_key, encode_datum_memcomparable, encode_index_key, encode_index_prefix,
    encode_pk_suffix, encode_row_key_from_pk_bytes, encode_table_db_prefix,
    encode_table_row_prefix, prefix_end,
};
use simpledb_common::jsonb::Jsonb;
use simpledb_common::{Collation, Datum, DbError, DbResult, Lsn, Row, dec_json};
use simpledb_txn::{LockMode, Transaction};
use std::cmp::Ordering;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
const MAX_CASCADE_DEPTH: usize = 32;
/// Casts `v` to `col` and checks SQL-equal preservation (BUG-39d: uses `cast_column` for CI ENUM!).
#[inline]
fn cast_fk_val(v: &Datum, col: &ColumnDef) -> Option<Datum> {
    cast_column(v, col)
        .ok()
        .filter(|c| cmp_datum_collation(c, v, col.collation) == Ordering::Equal)
}
#[inline]
fn next_cursor(last_k: &[u8]) -> Bytes {
    let mut n = BytesMut::with_capacity(last_k.len() + 1);
    n.extend_from_slice(last_k);
    n.put_u8(0);
    n.freeze()
}
pub fn check_table_constraints(schema: &TableSchema, row: &Row) -> DbResult<()> {
    if schema.check_constraints.is_empty() {
        return Ok(());
    }
    let scope = table_scope(schema, None);
    for ck in &schema.check_constraints {
        let val = eval_expr(&*parse_single_expr(&ck.expr_sql)?, row, &scope)?;
        if !val.is_null() && val.as_bool() == Some(false) {
            return Err(DbError::CheckConstraintViolation(format!(
                "Check constraint '{}' is violated",
                ck.name
            )));
        }
    }
    Ok(())
}
pub async fn validate_child_foreign_keys(
    ctx: &ExecCtx<'_>,
    tx: &mut Transaction,
    schema: &TableSchema,
    row: &Row,
) -> DbResult<()> {
    for fk in &schema.foreign_keys {
        let mut vals = Vec::with_capacity(fk.columns.len());
        let mut any_null = false;
        for c in &fk.columns {
            let ci = schema
                .column_index(c)
                .ok_or_else(|| DbError::ColumnNotFound(c.clone()))?;
            if row[ci].is_null() {
                any_null = true;
                break;
            }
            vals.push(row[ci].clone());
        }
        if any_null {
            continue;
        }
        let parent = ctx
            .catalog
            .get_table_for_dml(
                ctx.tenant.tenant_id,
                ctx.database,
                &fk.ref_table,
                tx,
                ctx.lock_mgr,
            )
            .await?
            .ok_or_else(|| {
                DbError::ForeignKeyViolation(format!(
                    "{}: referenced table '{}' not found",
                    fk.name, fk.ref_table
                ))
            })?;
        if !parent_row_exists_and_lock(ctx, tx, &parent, &fk.ref_columns, &vals).await? {
            return Err(DbError::ForeignKeyViolation(format!(
                "{} (`{}` -> `{}`)",
                fk.name, schema.name, fk.ref_table
            )));
        }
    }
    Ok(())
}
fn build_fk_col_mask(schema: &TableSchema, col_indices: &[usize]) -> (Vec<bool>, bool) {
    if col_indices.iter().any(|&ci| {
        schema.columns[ci]
            .generated
            .as_ref()
            .is_some_and(|g| !g.stored)
    }) {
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
        *row_buf = decode_row_with_mask(
            ctx,
            Some(tx),
            schema,
            epk,
            rv,
            mask,
            BlobReadMode::At(scan_ts),
        )
        .await?;
        return Ok(());
    }
    decode_row_into(rv, schema.columns.len(), Some(mask), row_buf, blobs_buf)?;
    for &(bi, ref br) in blobs_buf.iter() {
        let bkey = encode_blob_key(ctx.tenant.tenant_id, schema.table_id, epk, br.col_id);
        row_buf[bi] = tx
            .get_at(ctx.scoped, &bkey, scan_ts)
            .await?
            .map_or(Datum::Null, |b| Datum::Jsonb(Jsonb::from_trusted_bytes(b)));
    }
    Ok(())
}
/// Unified parent-row lookup (supports both shared-locked DML checks and unlocked budgeted ALTER TABLE validation).
#[allow(clippy::too_many_arguments)]
async fn parent_row_exists(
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
    batch_bytes: Option<usize>,
    lock_shared: bool,
) -> DbResult<bool> {
    let scan_ts = ctx.engine.visible_lsn();
    if parent_pk_match {
        let rk = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, parent.table_id, pk_sig);
        return Ok(if lock_shared {
            tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, rk, LockMode::Shared)
                .await?
        } else {
            tx.get_at(ctx.scoped, &rk, scan_ts).await?
        }
        .is_some());
    }
    let matches = |r: &[Datum]| {
        ridxs.iter().zip(vals).all(|(&ci, v)| {
            cast_fk_val(v, &parent.columns[ci]).is_some_and(|cv| {
                cmp_datum_collation(&r[ci], &cv, parent.columns[ci].collation) == Ordering::Equal
            })
        })
    };
    let (mut p_row, mut p_blobs) = (Vec::with_capacity(parent.columns.len()), Vec::new());
    if let Some((idx, perm)) = parent_idx {
        let ordered: Vec<Datum> = perm.iter().map(|&p| casted[p].clone()).collect();
        for epk in scan_index_candidate_epks(ctx, tx, parent, idx, &ordered).await? {
            let rk = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, parent.table_id, &epk);
            let Some(raw) = (if lock_shared {
                tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, rk, LockMode::Shared)
                    .await?
            } else {
                tx.get_at(ctx.scoped, &rk, scan_ts).await?
            }) else {
                continue;
            };
            if lock_shared {
                if matches(
                    &decode_row_from_cells(
                        ctx,
                        Some(tx),
                        parent,
                        &epk,
                        &decode_row_cells_bytes(&raw)?,
                        None,
                        true,
                    )
                    .await?,
                ) {
                    return Ok(true);
                }
            } else {
                decode_pruned_row_at(
                    ctx,
                    tx,
                    parent,
                    &epk,
                    &raw,
                    parent_mask,
                    parent_needs_virtual,
                    scan_ts,
                    &mut p_row,
                    &mut p_blobs,
                )
                .await?;
                if matches(&p_row) {
                    return Ok(true);
                }
            }
        }
        return Ok(false);
    }
    let pfx = encode_table_row_prefix(ctx.tenant.tenant_id, parent.table_id);
    let (end, mut cursor) = (prefix_end(&pfx).unwrap(), pfx.clone());
    loop {
        ctx.qos.check_deadline()?;
        let (entries, has_more) = if let Some(bb) = batch_bytes {
            let p = tx
                .scan_at_budgeted(ctx.scoped, &cursor, &end, scan_ts, 512, bb)
                .await?;
            (p.entries, p.has_more)
        } else {
            (tx.scan_at(ctx.scoped, &cursor, &end, scan_ts).await?, false)
        };
        if entries.is_empty() {
            break;
        }
        let last_k = entries.last().unwrap().0.clone();
        for (rk, cand) in &entries {
            let epk = &rk[pfx.len()..];
            decode_pruned_row_at(
                ctx,
                tx,
                parent,
                epk,
                cand,
                parent_mask,
                parent_needs_virtual,
                scan_ts,
                &mut p_row,
                &mut p_blobs,
            )
            .await?;
            if !matches(&p_row) {
                continue;
            }
            if !lock_shared {
                return Ok(true);
            }
            let Some(raw) = tx
                .lock_and_get_latest(
                    ctx.engine,
                    ctx.scoped,
                    ctx.lock_mgr,
                    rk.clone(),
                    LockMode::Shared,
                )
                .await?
            else {
                continue;
            };
            if matches(
                &decode_row_from_cells(
                    ctx,
                    Some(tx),
                    parent,
                    epk,
                    &decode_row_cells_bytes(&raw)?,
                    None,
                    true,
                )
                .await?,
            ) {
                return Ok(true);
            }
        }
        if !has_more {
            break;
        }
        cursor = next_cursor(&last_k);
    }
    Ok(false)
}
async fn parent_row_exists_and_lock(
    ctx: &ExecCtx<'_>,
    tx: &mut Transaction,
    parent: &TableSchema,
    ref_cols: &[String],
    vals: &[Datum],
) -> DbResult<bool> {
    let ridxs: Vec<usize> = ref_cols
        .iter()
        .map(|c| {
            parent
                .column_index(c)
                .ok_or_else(|| DbError::ColumnNotFound(c.clone()))
        })
        .collect::<DbResult<_>>()?;
    let mut casted = Vec::with_capacity(ridxs.len());
    for (&ci, v) in ridxs.iter().zip(vals) {
        let Some(c) = cast_fk_val(v, &parent.columns[ci]) else {
            return Ok(false);
        };
        casted.push(normalize_datum_for_collation(
            &c,
            parent.columns[ci].collation,
        ));
    }
    let pk_match = !parent.has_implicit_rowid
        && parent.primary_key.len() == ref_cols.len()
        && parent
            .primary_key
            .iter()
            .zip(ref_cols)
            .all(|(a, b)| a.eq_ignore_ascii_case(b));
    let idx_owned = (!pk_match)
        .then(|| {
            find_matching_btree_index(
                parent,
                ref_cols,
                &vec![Collation::Utf8mb4Bin; ref_cols.len()],
            )
        })
        .flatten();
    let (mask, virt) = build_fk_col_mask(parent, &ridxs);
    parent_row_exists(
        ctx,
        tx,
        parent,
        &ridxs,
        vals,
        &casted,
        &encode_pk_suffix(&casted),
        pk_match,
        idx_owned.as_ref().map(|(i, p)| (*i, p.as_slice())),
        &mask,
        virt,
        None,
        true,
    )
    .await
}
pub async fn validate_fk_for_existing_rows_batched(
    ctx: &ExecCtx<'_>,
    tx: &mut Transaction,
    child: &TableSchema,
    parent: &TableSchema,
    fk: &ForeignKeyDef,
) -> DbResult<()> {
    let cidxs: Vec<usize> = fk
        .columns
        .iter()
        .map(|c| {
            child
                .column_index(c)
                .ok_or_else(|| DbError::ColumnNotFound(c.clone()))
        })
        .collect::<DbResult<_>>()?;
    let ridxs: Vec<usize> = fk
        .ref_columns
        .iter()
        .map(|c| {
            parent
                .column_index(c)
                .ok_or_else(|| DbError::ColumnNotFound(c.clone()))
        })
        .collect::<DbResult<_>>()?;
    let ((cmask, cvirt), (pmask, pvirt)) = (
        build_fk_col_mask(child, &cidxs),
        build_fk_col_mask(parent, &ridxs),
    );
    let batch_bytes = (ctx
        .tenant
        .quota
        .max_query_memory_bytes
        .min(ctx.tenant.quota.max_tenant_memory_bytes)
        .max(64 * 1024) as usize
        / 8)
    .clamp(64 * 1024, 1024 * 1024);
    let pk_match = !parent.has_implicit_rowid
        && parent.primary_key.len() == fk.ref_columns.len()
        && parent
            .primary_key
            .iter()
            .zip(&fk.ref_columns)
            .all(|(a, b)| a.eq_ignore_ascii_case(b));
    let idx_owned = (!pk_match)
        .then(|| {
            find_matching_btree_index(
                parent,
                &fk.ref_columns,
                &vec![Collation::Utf8mb4Bin; fk.ref_columns.len()],
            )
        })
        .flatten();
    let idx_ref = idx_owned.as_ref().map(|(i, p)| (*i, p.as_slice()));
    let cpfx = encode_table_row_prefix(ctx.tenant.tenant_id, child.table_id);
    let (cend, mut cursor, scan_ts) = (
        prefix_end(&cpfx).unwrap(),
        cpfx.clone(),
        ctx.engine.visible_lsn(),
    );
    let (mut crow, mut cblobs, mut vals, mut casted, mut cache) = (
        Vec::with_capacity(child.columns.len()),
        Vec::new(),
        Vec::with_capacity(cidxs.len()),
        Vec::with_capacity(ridxs.len()),
        HashSet::<Bytes>::new(),
    );
    loop {
        ctx.qos.check_deadline()?;
        let page = tx
            .scan_at_budgeted(ctx.scoped, &cursor, &cend, scan_ts, 512, batch_bytes)
            .await?;
        if page.entries.is_empty() {
            break;
        }
        let (last_k, has_more) = (page.entries.last().unwrap().0.clone(), page.has_more);
        for (rk, rv) in &page.entries {
            decode_pruned_row_at(
                ctx,
                tx,
                child,
                &rk[cpfx.len()..],
                rv,
                &cmask,
                cvirt,
                scan_ts,
                &mut crow,
                &mut cblobs,
            )
            .await?;
            if cidxs.iter().any(|&ci| crow[ci].is_null()) {
                continue;
            }
            vals.clear();
            vals.extend(cidxs.iter().map(|&ci| crow[ci].clone()));
            casted.clear();
            for (&rci, v) in ridxs.iter().zip(&vals) {
                let Some(c) = cast_fk_val(v, &parent.columns[rci]) else {
                    return Err(DbError::ForeignKeyViolation(format!(
                        "{} (`{}` -> `{}`)",
                        fk.name, child.name, fk.ref_table
                    )));
                };
                casted.push(normalize_datum_for_collation(
                    &c,
                    parent.columns[rci].collation,
                ));
            }
            let pk_sig = encode_pk_suffix(&casted);
            if cache.contains(&pk_sig) {
                continue;
            }
            if !parent_row_exists(
                ctx,
                tx,
                parent,
                &ridxs,
                &vals,
                &casted,
                &pk_sig,
                pk_match,
                idx_ref,
                &pmask,
                pvirt,
                Some(batch_bytes),
                false,
            )
            .await?
            {
                return Err(DbError::ForeignKeyViolation(format!(
                    "{} (`{}` -> `{}`)",
                    fk.name, child.name, fk.ref_table
                )));
            }
            if cache.len() < 4096 {
                cache.insert(pk_sig);
            }
        }
        if !has_more {
            break;
        }
        cursor = next_cursor(&last_k);
    }
    Ok(())
}
fn ref_cols_are_unique_in_parent(parent: &TableSchema, ref_cols: &[String]) -> bool {
    (!parent.has_implicit_rowid
        && !parent.primary_key.is_empty()
        && parent.primary_key.len() <= ref_cols.len()
        && parent
            .primary_key
            .iter()
            .all(|pk| ref_cols.iter().any(|rc| rc.eq_ignore_ascii_case(pk))))
        || parent.indexes.iter().any(|i| {
            i.state == IndexState::Ready
                && i.is_unique
                && matches!(i.kind, IndexKind::BTree)
                && !i.columns.is_empty()
                && i.columns.len() <= ref_cols.len()
                && i.columns
                    .iter()
                    .all(|ic| ref_cols.iter().any(|rc| rc.eq_ignore_ascii_case(ic)))
        })
}
// BUG-32: Require exact collation equality whenever the parent/required collation is case-insensitive!
fn find_matching_btree_index<'a>(
    schema: &'a TableSchema,
    cols: &[String],
    req_colls: &[Collation],
) -> Option<(&'a IndexDef, Vec<usize>)> {
    'outer: for idx in &schema.indexes {
        if idx.state != IndexState::Ready
            || !matches!(idx.kind, IndexKind::BTree)
            || idx.columns.len() < cols.len()
        {
            continue;
        }
        if idx.is_unique
            && idx.columns[cols.len()..].iter().any(|ic| {
                schema
                    .column_index(ic)
                    .is_none_or(|ci| schema.columns[ci].nullable)
            })
        {
            continue;
        }
        let mut perm = Vec::with_capacity(cols.len());
        for ic in &idx.columns[..cols.len()] {
            let (Some(pos), Some(ci)) = (
                cols.iter().position(|c| c.eq_ignore_ascii_case(ic)),
                schema.column_index(ic),
            ) else {
                continue 'outer;
            };
            if perm.contains(&pos)
                || (req_colls[pos].is_case_insensitive()
                    && schema.columns[ci].collation != req_colls[pos])
            {
                continue 'outer;
            }
            perm.push(pos);
        }
        return Some((idx, perm));
    }
    None
}
async fn scan_index_candidate_epks(
    ctx: &ExecCtx<'_>,
    tx: &mut Transaction,
    schema: &TableSchema,
    idx: &IndexDef,
    ordered: &[Datum],
) -> DbResult<Vec<Bytes>> {
    let (tid, vis) = (ctx.tenant.tenant_id, ctx.engine.visible_lsn());
    if idx.is_unique && ordered.len() == idx.columns.len() {
        return Ok(tx
            .get_at(
                ctx.scoped,
                &encode_index_key(tid, schema.table_id, idx.index_id, ordered, None),
                vis,
            )
            .await?
            .into_iter()
            .collect());
    }
    let pfx = encode_index_prefix(tid, schema.table_id, idx.index_id);
    let mut b = BytesMut::from(pfx.as_ref());
    for d in ordered {
        encode_datum_memcomparable(d, &mut b);
    }
    let start = b.freeze();
    let end = prefix_end(&start).unwrap_or_else(|| prefix_end(&pfx).unwrap());
    let (ncols, mut pks) = (idx.columns.len(), Vec::new());
    for (k, v) in tx.scan_at(ctx.scoped, &start, &end, vis).await? {
        if idx.is_unique {
            pks.push(v);
        } else {
            let mut rem = &k[pfx.len()..];
            if (0..ncols).all(|_| {
                decode_datum_memcomparable(rem)
                    .map(|(_, r)| rem = r)
                    .is_ok()
            }) {
                pks.push(k.slice(k.len() - rem.len()..));
            }
        }
    }
    Ok(pks)
}
async fn reload_locked_row(
    ctx: &ExecCtx<'_>,
    tx: &mut Transaction,
    schema: &TableSchema,
    rk: Bytes,
    epk: &[u8],
) -> DbResult<Option<(Vec<StoredCell>, Row)>> {
    let Some(lat) = tx
        .lock_and_get_latest(
            ctx.engine,
            ctx.scoped,
            ctx.lock_mgr,
            rk,
            LockMode::Exclusive,
        )
        .await?
    else {
        return Ok(None);
    };
    let lc = decode_row_cells_bytes(&lat)?;
    let lr = decode_row_from_cells(ctx, Some(tx), schema, epk, &lc, None, true).await?;
    Ok(Some((lc, lr)))
}
pub fn enforce_parent_foreign_keys<'a>(
    ctx: &'a ExecCtx<'a>,
    tx: &'a mut Transaction,
    parent: &'a TableSchema,
    old_row: &'a Row,
    new_row: Option<&'a Row>,
    depth: usize,
) -> Pin<Box<dyn Future<Output = DbResult<()>> + Send + 'a>> {
    Box::pin(async move {
        enforce_parent_foreign_keys_transitions(ctx, tx, parent, &[(old_row, new_row)], depth).await
    })
}
pub fn enforce_parent_foreign_keys_batch<'a>(
    ctx: &'a ExecCtx<'a>,
    tx: &'a mut Transaction,
    parent: &'a TableSchema,
    transitions: &'a [(&'a Row, &'a Row)],
    depth: usize,
) -> Pin<Box<dyn Future<Output = DbResult<()>> + Send + 'a>> {
    Box::pin(async move {
        let t: Vec<_> = transitions.iter().map(|&(o, n)| (o, Some(n))).collect();
        enforce_parent_foreign_keys_transitions(ctx, tx, parent, &t, depth).await
    })
}
pub fn enforce_parent_foreign_keys_delete_batch<'a>(
    ctx: &'a ExecCtx<'a>,
    tx: &'a mut Transaction,
    parent: &'a TableSchema,
    deleted_rows: &'a [Row],
    depth: usize,
) -> Pin<Box<dyn Future<Output = DbResult<()>> + Send + 'a>> {
    Box::pin(async move {
        let t: Vec<_> = deleted_rows.iter().map(|o| (o, None)).collect();
        enforce_parent_foreign_keys_transitions(ctx, tx, parent, &t, depth).await
    })
}
/// Unified parent FK enforcement for single/batch UPDATE & DELETE with O(N+M) single-pass unindexed child scanning (Bench #06).
fn enforce_parent_foreign_keys_transitions<'a>(
    ctx: &'a ExecCtx<'a>,
    tx: &'a mut Transaction,
    parent: &'a TableSchema,
    transitions: &'a [(&'a Row, Option<&'a Row>)],
    depth: usize,
) -> Pin<Box<dyn Future<Output = DbResult<()>> + Send + 'a>> {
    Box::pin(async move {
        if !parent.has_inbound_fks || transitions.is_empty() {
            return Ok(());
        }
        if depth > MAX_CASCADE_DEPTH {
            return Err(DbError::ForeignKeyReferenced(format!(
                "foreign key cascade depth limit ({MAX_CASCADE_DEPTH}) exceeded on '{}'",
                parent.name
            )));
        }
        let (tbp, vis) = (
            encode_table_db_prefix(ctx.tenant.tenant_id, parent.db_id),
            ctx.engine.visible_lsn(),
        );
        let mut child_names = Vec::<String>::new();
        for (_, raw_tbl) in tx
            .scan_at(ctx.scoped, &tbp, &prefix_end(&tbp).unwrap(), vis)
            .await?
        {
            if let Ok(c) = dec_json::<TableSchema>(&raw_tbl)
                && c.foreign_keys
                    .iter()
                    .any(|f| f.ref_table.eq_ignore_ascii_case(&parent.name))
                && !child_names.iter().any(|n| n.eq_ignore_ascii_case(&c.name))
            {
                child_names.push(c.name);
            }
        }
        child_names.sort();
        struct FkSpec<'b> {
            fk: &'b ForeignKeyDef,
            ridxs: Vec<usize>,
            cidxs: Vec<usize>,
            pairs: Vec<(Vec<Datum>, Option<Vec<Datum>>)>,
        }
        for cname in child_names {
            let Some(child) = ctx
                .catalog
                .get_table_for_dml(ctx.tenant.tenant_id, ctx.database, &cname, tx, ctx.lock_mgr)
                .await?
            else {
                continue;
            };
            let mut specs = Vec::new();
            for fk in child
                .foreign_keys
                .iter()
                .filter(|f| f.ref_table.eq_ignore_ascii_case(&parent.name))
            {
                let ridxs: Vec<usize> = fk
                    .ref_columns
                    .iter()
                    .map(|c| {
                        parent
                            .column_index(c)
                            .ok_or_else(|| DbError::ColumnNotFound(c.clone()))
                    })
                    .collect::<DbResult<_>>()?;
                let cidxs: Vec<usize> = fk
                    .columns
                    .iter()
                    .map(|c| {
                        child
                            .column_index(c)
                            .ok_or_else(|| DbError::ColumnNotFound(c.clone()))
                    })
                    .collect::<DbResult<_>>()?;
                let (ref_u, mut pairs) = (
                    ref_cols_are_unique_in_parent(parent, &fk.ref_columns),
                    Vec::new(),
                );
                for &(old_p, new_p_opt) in transitions {
                    let old_vals: Vec<Datum> = ridxs.iter().map(|&i| old_p[i].clone()).collect();
                    if old_vals.iter().any(Datum::is_null) {
                        continue;
                    }
                    let new_vals = new_p_opt
                        .map(|np| ridxs.iter().map(|&i| np[i].clone()).collect::<Vec<_>>());
                    if let Some(ref nv) = new_vals
                        && old_vals.iter().zip(nv).zip(&ridxs).all(|((a, b), &ri)| {
                            cmp_datum_collation(a, b, parent.columns[ri].collation)
                                == Ordering::Equal
                        })
                    {
                        continue;
                    }
                    if !ref_u
                        && parent_row_exists_and_lock(ctx, tx, parent, &fk.ref_columns, &old_vals)
                            .await?
                    {
                        continue;
                    }
                    pairs.push((old_vals, new_vals));
                }
                if !pairs.is_empty() {
                    specs.push(FkSpec {
                        fk,
                        ridxs,
                        cidxs,
                        pairs,
                    });
                }
            }
            if specs.is_empty() {
                continue;
            }
            let (mut all_epks, mut unindexed) = (BTreeSet::<Bytes>::new(), Vec::<usize>::new());
            for (si, sp) in specs.iter().enumerate() {
                let req_colls: Vec<Collation> = sp
                    .ridxs
                    .iter()
                    .map(|&ri| parent.columns[ri].collation)
                    .collect();
                if let Some((idx, perm)) =
                    find_matching_btree_index(&child, &sp.fk.columns, &req_colls)
                {
                    let mut fb = false;
                    for (ov, _) in &sp.pairs {
                        if let Some(o) = perm
                            .iter()
                            .map(|&p| {
                                cast_fk_val(&ov[p], &child.columns[sp.cidxs[p]]).map(|c| {
                                    normalize_datum_for_collation(
                                        &c,
                                        child.columns[sp.cidxs[p]].collation,
                                    )
                                })
                            })
                            .collect::<Option<Vec<_>>>()
                        {
                            all_epks
                                .extend(scan_index_candidate_epks(ctx, tx, &child, idx, &o).await?);
                        } else {
                            fb = true;
                        }
                    }
                    if fb {
                        unindexed.push(si);
                    }
                } else if !child.has_implicit_rowid
                    && child.primary_key.len() >= sp.fk.columns.len()
                    && child
                        .primary_key
                        .iter()
                        .zip(&sp.fk.columns)
                        .zip(&req_colls)
                        .all(|((a, b), &rc)| {
                            a.eq_ignore_ascii_case(b)
                                && (!rc.is_case_insensitive()
                                    || child
                                        .column_index(a)
                                        .is_some_and(|ci| child.columns[ci].collation == rc))
                        })
                {
                    let (pfx, vis_ts, mut fb) = (
                        encode_table_row_prefix(ctx.tenant.tenant_id, child.table_id),
                        ctx.engine.visible_lsn(),
                        false,
                    );
                    for (ov, _) in &sp.pairs {
                        let (mut b, mut ok) = (BytesMut::from(pfx.as_ref()), true);
                        for (&ci, rv) in sp.cidxs.iter().zip(ov) {
                            if let Some(c) = cast_fk_val(rv, &child.columns[ci]) {
                                encode_datum_memcomparable(
                                    &normalize_datum_for_collation(&c, child.columns[ci].collation),
                                    &mut b,
                                );
                            } else {
                                ok = false;
                                break;
                            }
                        }
                        if ok {
                            let s = b.freeze();
                            let e = prefix_end(&s).unwrap_or_else(|| prefix_end(&pfx).unwrap());
                            all_epks.extend(
                                tx.scan_at(ctx.scoped, &s, &e, vis_ts)
                                    .await?
                                    .into_iter()
                                    .map(|(k, _)| k.slice(pfx.len()..)),
                            );
                        } else {
                            fb = true;
                        }
                    }
                    if fb {
                        unindexed.push(si);
                    }
                } else {
                    unindexed.push(si);
                }
            }
            if !unindexed.is_empty() {
                let (mut mask_cols, mut hash_sets) =
                    (Vec::new(), Vec::with_capacity(unindexed.len()));
                for &si in &unindexed {
                    let sp = &specs[si];
                    mask_cols.extend_from_slice(&sp.cidxs);
                    let can_hash = !sp.pairs.iter().any(|(ov, _)| {
                        ov.iter()
                            .any(|d| matches!(d, Datum::Jsonb(_) | Datum::Bytes(_)))
                    }) && sp.cidxs.iter().all(|&ci| {
                        !matches!(
                            child.columns[ci].data_type,
                            simpledb_common::DataType::Json | simpledb_common::DataType::Blob
                        )
                    });
                    hash_sets.push(can_hash.then(|| {
                        sp.pairs
                            .iter()
                            .map(|(ov, _)| {
                                ov.iter()
                                    .zip(&sp.ridxs)
                                    .map(|(v, &ri)| {
                                        EqKey::from_datum(v, parent.columns[ri].collation)
                                    })
                                    .collect::<Vec<_>>()
                            })
                            .collect::<HashSet<_>>()
                    }));
                }
                let ((mask, needs_virt), pfx, scan_ts) = (
                    build_fk_col_mask(&child, &mask_cols),
                    encode_table_row_prefix(ctx.tenant.tenant_id, child.table_id),
                    ctx.engine.visible_lsn(),
                );
                let (mut row_buf, mut blobs_buf, mut key_buf) = (
                    Vec::with_capacity(child.columns.len()),
                    Vec::new(),
                    Vec::new(),
                );
                for (idx, (rk, cand)) in tx
                    .scan_at(ctx.scoped, &pfx, &prefix_end(&pfx).unwrap(), scan_ts)
                    .await?
                    .into_iter()
                    .enumerate()
                {
                    if idx & 255 == 0 {
                        ctx.check_timeout()?;
                    }
                    let epk = rk.slice(pfx.len()..);
                    decode_pruned_row_at(
                        ctx,
                        tx,
                        &child,
                        &epk,
                        &cand,
                        &mask,
                        needs_virt,
                        scan_ts,
                        &mut row_buf,
                        &mut blobs_buf,
                    )
                    .await?;
                    let hit =
                        unindexed.iter().zip(&hash_sets).any(|(&si, hs_opt)| {
                            let sp = &specs[si];
                            if sp.cidxs.iter().any(|&ci| row_buf[ci].is_null()) {
                                return false;
                            }
                            if let Some(hs) = hs_opt {
                                key_buf.clear();
                                key_buf.extend(sp.cidxs.iter().zip(&sp.ridxs).map(|(&ci, &ri)| {
                                    EqKey::from_datum(&row_buf[ci], parent.columns[ri].collation)
                                }));
                                hs.contains(&key_buf)
                            } else {
                                sp.pairs.iter().any(|(ov, _)| {
                                    sp.cidxs.iter().zip(ov).zip(&sp.ridxs).all(
                                        |((&ci, rv), &ri)| {
                                            cmp_datum_collation(
                                                &row_buf[ci],
                                                rv,
                                                parent.columns[ri].collation,
                                            ) == Ordering::Equal
                                        },
                                    )
                                })
                            }
                        });
                    if hit {
                        all_epks.insert(epk);
                    }
                }
            }
            if all_epks.is_empty() {
                continue;
            }
            let self_updated: HashMap<Bytes, (&Row, &Row)> = if child.table_id == parent.table_id {
                transitions
                    .iter()
                    .filter_map(|&(o, n)| n.map(|nr| (encode_table_pk_suffix(parent, nr), (o, nr))))
                    .collect()
            } else {
                HashMap::new()
            };
            let (mut staged_updates, mut deleted_children) = (
                Vec::<(Bytes, Bytes, Vec<StoredCell>, Row, Row)>::new(),
                Vec::<Row>::new(),
            );
            for epk in all_epks {
                let rk = encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, child.table_id, &epk);
                let Some((old_cells, child_row)) =
                    reload_locked_row(ctx, tx, &child, rk.clone(), &epk).await?
                else {
                    continue;
                };
                let (mut upd, mut any_matched, mut do_delete) = (child_row.clone(), false, false);
                for sp in &specs {
                    if let Some(&(oo, on)) = self_updated.get(&epk)
                        && sp.cidxs.iter().any(|&ci| {
                            cmp_datum_collation(&oo[ci], &on[ci], child.columns[ci].collation)
                                != Ordering::Equal
                        })
                    {
                        continue;
                    }
                    let Some((_, new_vals_opt)) = sp.pairs.iter().find(|(ov, _)| {
                        sp.cidxs
                            .iter()
                            .zip(ov)
                            .zip(&sp.ridxs)
                            .all(|((&ci, rv), &ri)| {
                                !child_row[ci].is_null()
                                    && cmp_datum_collation(
                                        &child_row[ci],
                                        rv,
                                        parent.columns[ri].collation,
                                    ) == Ordering::Equal
                            })
                    }) else {
                        continue;
                    };
                    any_matched = true;
                    match if new_vals_opt.is_some() {
                        sp.fk.on_update
                    } else {
                        sp.fk.on_delete
                    } {
                        ReferentialAction::Restrict | ReferentialAction::NoAction => {
                            return Err(DbError::ForeignKeyReferenced(format!(
                                "{} (`{}` references `{}`)",
                                sp.fk.name, child.name, parent.name
                            )));
                        }
                        ReferentialAction::Cascade if new_vals_opt.is_none() => do_delete = true,
                        ReferentialAction::SetNull => {
                            for &ci in &sp.cidxs {
                                if !child.columns[ci].nullable {
                                    return Err(DbError::NotNullViolation(
                                        child.columns[ci].name.clone(),
                                    ));
                                }
                                upd[ci] = Datum::Null;
                            }
                        }
                        ReferentialAction::Cascade => {
                            if let Some(nv) = new_vals_opt {
                                for (&ci, v) in sp.cidxs.iter().zip(nv) {
                                    upd[ci] = cast_column(v, &child.columns[ci])?;
                                }
                            }
                        }
                    }
                }
                if !any_matched {
                    continue;
                }
                if do_delete {
                    fire_triggers(
                        ctx,
                        tx,
                        &child,
                        TriggerTiming::Before,
                        TriggerEvent::Delete,
                        Some(&child_row),
                        None,
                    )
                    .await?;
                    let (ec, er) = if child.has_triggers {
                        let Some(p) = reload_locked_row(ctx, tx, &child, rk, &epk).await? else {
                            continue;
                        };
                        p
                    } else {
                        (old_cells, child_row)
                    };
                    delete_row_and_indexes(ctx, tx, &child, &er, &ec).await?;
                    if child.has_triggers {
                        enforce_parent_foreign_keys(ctx, tx, &child, &er, None, depth + 1).await?;
                        fire_triggers(
                            ctx,
                            tx,
                            &child,
                            TriggerTiming::After,
                            TriggerEvent::Delete,
                            Some(&er),
                            None,
                        )
                        .await?;
                    } else {
                        deleted_children.push(er);
                    }
                } else {
                    fire_triggers(
                        ctx,
                        tx,
                        &child,
                        TriggerTiming::Before,
                        TriggerEvent::Update,
                        Some(&child_row),
                        Some(&mut upd),
                    )
                    .await?;
                    let (ec, er) = if child.has_triggers {
                        let Some(p) = reload_locked_row(ctx, tx, &child, rk.clone(), &epk).await?
                        else {
                            continue;
                        };
                        p
                    } else {
                        (old_cells, child_row)
                    };
                    populate_generated_columns(&child, &mut upd)?;
                    for (i, c) in child.columns.iter().enumerate() {
                        if !c.nullable && upd[i].is_null() {
                            return Err(DbError::NotNullViolation(c.name.clone()));
                        }
                    }
                    check_table_constraints(&child, &upd)?;
                    staged_updates.push((epk, rk, ec, er, upd));
                }
            }
            if !deleted_children.is_empty() {
                enforce_parent_foreign_keys_delete_batch(
                    ctx,
                    tx,
                    &child,
                    &deleted_children,
                    depth + 1,
                )
                .await?;
            }
            if !staged_updates.is_empty() {
                let applied: Vec<(Row, Row)> = if staged_updates.len() == 1 {
                    let (epk, _, ec, er, upd) = staged_updates.pop().unwrap();
                    let _ = apply_row_update(ctx, tx, &child, &epk, &er, &ec, &upd).await?;
                    vec![(er, upd)]
                } else {
                    let mut skipped = vec![false; staged_updates.len()];
                    for (i, (epk, rk, ec, er, _)) in staged_updates.iter_mut().enumerate() {
                        if child.has_triggers {
                            if let Some((lc, lr)) =
                                reload_locked_row(ctx, tx, &child, rk.clone(), epk).await?
                            {
                                *ec = lc;
                                *er = lr;
                            } else {
                                skipped[i] = true;
                                continue;
                            }
                        }
                        delete_row_and_indexes(ctx, tx, &child, er, ec).await?;
                    }
                    for (i, (_, _, _, _, upd)) in staged_updates.iter().enumerate() {
                        if skipped[i] {
                            continue;
                        }
                        let new_epk = encode_table_pk_suffix(&child, upd);
                        if tx
                            .lock_and_get_latest(
                                ctx.engine,
                                ctx.scoped,
                                ctx.lock_mgr,
                                encode_row_key_from_pk_bytes(
                                    ctx.tenant.tenant_id,
                                    child.table_id,
                                    &new_epk,
                                ),
                                LockMode::Exclusive,
                            )
                            .await?
                            .is_some()
                        {
                            return Err(DbError::DuplicateKey("PRIMARY".into()));
                        }
                        let _ = write_row_and_indexes_with_epk(
                            ctx,
                            tx,
                            &child,
                            upd,
                            None,
                            Some(&new_epk),
                        )
                        .await?;
                    }
                    staged_updates
                        .into_iter()
                        .enumerate()
                        .filter(|(i, _)| !skipped[*i])
                        .map(|(_, (_, _, _, er, upd))| (er, upd))
                        .collect()
                };
                if !applied.is_empty() {
                    let ct: Vec<_> = applied.iter().map(|(o, n)| (o, Some(n))).collect();
                    enforce_parent_foreign_keys_transitions(ctx, tx, &child, &ct, depth + 1)
                        .await?;
                    let is_self_ref = child.has_inbound_fks
                        && child
                            .foreign_keys
                            .iter()
                            .any(|f| f.ref_table.eq_ignore_ascii_case(&child.name));
                    for (er, mut upd) in applied {
                        if is_self_ref {
                            let new_epk = encode_table_pk_suffix(&child, &upd);
                            if let Some(raw_now) = tx
                                .get_at(
                                    ctx.scoped,
                                    &encode_row_key_from_pk_bytes(
                                        ctx.tenant.tenant_id,
                                        child.table_id,
                                        &new_epk,
                                    ),
                                    ctx.engine.visible_lsn(),
                                )
                                .await?
                            {
                                upd = decode_row_from_cells(
                                    ctx,
                                    Some(tx),
                                    &child,
                                    &new_epk,
                                    &decode_row_cells_bytes(&raw_now)?,
                                    None,
                                    true,
                                )
                                .await?;
                            }
                        }
                        validate_child_foreign_keys(ctx, tx, &child, &upd).await?;
                        fire_triggers(
                            ctx,
                            tx,
                            &child,
                            TriggerTiming::After,
                            TriggerEvent::Update,
                            Some(&er),
                            Some(&mut upd),
                        )
                        .await?;
                    }
                }
            }
        }
        Ok(())
    })
}
