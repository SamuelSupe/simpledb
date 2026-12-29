use crate::{executor::ExecCtx, expr::{self as ex, EqKey}, row_io as rio, triggers::fire_triggers};
use bytes::{Bytes, BytesMut};
use simpledb_catalog::{
    ColumnDef as Col, ForeignKeyDef as FkDef, IndexDef as Idx, IndexKind, IndexState, ReferentialAction as Ra, TableSchema as Schema,
    TriggerEvent::{Delete, Update}, TriggerTiming::{After, Before},
};
use simpledb_common::codec::{self as cd, BlobRef, StoredCell};
use simpledb_common::{Collation as C, DataType as Dt, Datum as D, DbError, DbResult, Lsn, Row, jsonb::Jsonb};
use simpledb_txn::{LockMode::{self, Exclusive, Shared}, Transaction as Tx};
use std::cmp::Ordering::Equal;
use std::{collections::{BTreeSet, HashMap, HashSet}, future::Future, pin::Pin, sync::Arc};
const MAX_CASCADE_DEPTH: usize = 32;
macro_rules! go {
    (ret $c:expr => $v:expr) => { if $c { return $v; } }; (bail $c:expr => $e:expr) => { if $c { return Err($e); } };
    (cont $c:expr) => { if $c { continue; } }; (brk $c:expr) => { if $c { break; } };
}
macro_rules! fns {
    () => {}; ($v:vis fn $n:ident $(<$($l:lifetime),*>)? ($($p:tt)*) $(-> $r:ty)? => $b:expr; $($t:tt)*) => {
        $v fn $n $(<$($l),*>)? ($($p)*) $(-> $r)? { $b }
        fns!($($t)*);
    }; ($v:vis async fn $n:ident($($p:tt)*) $(-> $r:ty)? => $b:expr; $($t:tt)*) => { $v async fn $n($($p)*) $(-> $r)? { $b } fns!($($t)*); };
}
struct PrunedDec(Vec<bool>, bool, Vec<D>, Vec<(usize, BlobRef)>);
impl PrunedDec {
    fns! {
        fn new(s: &Schema, cols: &[usize]) -> Self => {
            let virt = cols.iter().any(|&ci| s.columns[ci].generated.as_ref().is_some_and(|g| !g.stored));
            let mut mask = vec![virt; s.columns.len()]; if !virt { cols.iter().for_each(|&ci| mask[ci] = true); }
            Self(mask, virt, Vec::with_capacity(s.columns.len()), Vec::new())
        };
        async fn decode(&mut self, ctx: &ExecCtx<'_>, tx: &Tx, s: &Schema, epk: &[u8], rv: &Bytes, ts: Lsn) -> DbResult<()> => {
            if self.1 { self.2 = rio::decode_row_with_mask(ctx, Some(tx), s, epk, rv, &self.0, rio::BlobReadMode::At(ts)).await?; return Ok(()); }
            cd::decode_row_into(rv, s.columns.len(), Some(&self.0), &mut self.2, &mut self.3)?; for &(bi, ref br) in &self.3 {
                let bk = cd::encode_blob_key(ctx.tenant.tenant_id, s.table_id, epk, br.col_id); self.2[bi] = tx.get_at(ctx.scoped, &bk, ts).await?
                    .map_or(D::Null, |b| D::Jsonb(Jsonb::from_trusted_bytes(b)));
            }
            Ok(())
        };
    }
}
struct ParentLookup<'a>(&'a Schema, Vec<usize>, bool, Option<(&'a Idx, Vec<usize>)>, PrunedDec);
impl<'a> ParentLookup<'a> {
    fns! {
        fn new(parent: &'a Schema, ref_cols: &[String]) -> DbResult<Self> => {
            let ridxs = col_idxs(parent, ref_cols)?; let pk_m = !parent.has_implicit_rowid && parent.primary_key.len() == ref_cols.len()
                && parent.primary_key.iter().zip(ref_cols).all(|(a, b)| eq_ci(a, b));
            let colls = vec![C::Utf8mb4Bin; ref_cols.len()]; let idx = (!pk_m).then(|| match_btree_idx(parent, ref_cols, &colls)).flatten();
            let dec = PrunedDec::new(parent, &ridxs); Ok(Self(parent, ridxs, pk_m, idx, dec))
        };
        fn matches(&self, r: &[D], vals: &[D]) -> bool => self.1.iter().zip(vals).all(|(&ci, v)| {
                let c = &self.0.columns[ci];
                if crosses_temporal_str_datum(&c.data_type, v) {
                    col_eq(&r[ci], v, c.collation)
                } else {
                    cast_fk_val(v, c).is_some_and(|cv| col_eq(&r[ci], &cv, c.collation))
                }
            });
        // Unified parent-row lookup (locked DML checks & unlocked budgeted ALTER TABLE validation).
        async fn exists(
            &mut self, ctx: &ExecCtx<'_>, tx: &mut Tx, vals: &[D], casted_opt: Option<(&[D], &Bytes)>, bb: Option<usize>, lock_shared: bool,
        ) -> DbResult<bool> => {
            let (ts, lock) = (ctx.engine.visible_lsn(), lock_shared.then_some(Shared));
            if let Some((casted, pk_sig)) = casted_opt {
                if self.2 { let rk = row_key(ctx, self.0, pk_sig); return Ok(fetch_row(ctx, tx, rk, ts, lock).await?.is_some()); }
                let idx_ord = self.3.as_ref().map(|(i, p)| (*i, p.iter().map(|&j| casted[j].clone()).collect::<Vec<_>>()));
                if let Some((idx, ord)) = idx_ord {
                    for epk in scan_idx_epks(ctx, tx, self.0, idx, &ord).await? {
                        let rk = row_key(ctx, self.0, &epk); let Some(raw) = fetch_row(ctx, tx, rk, ts, lock).await? else { continue };
                        let ok = if lock_shared { self.matches(&decode_full(ctx, tx, self.0, &epk, &raw).await?.1, vals) } else { self.4.decode(ctx, tx, self.0, &epk, &raw, ts).await?; self.matches(&self.4.2, vals) };
                        go!(ret ok => Ok(true));
                    }
                    return Ok(false);
                }
            }
            let pfx = row_pfx(ctx, self.0); let (end, mut cursor) = (pfx_end(&pfx), pfx.clone()); loop {
                ctx.qos.check_deadline()?; let p = tx.scan_at_budgeted(ctx.scoped, &cursor, &end, ts, 512, bb.unwrap_or(2 << 20)).await?;
                let (entries, more) = (p.entries, p.has_more); let Some((last_k, _)) = entries.last() else { break };
                let last_k = last_k.clone(); for (rk, cand) in &entries {
                    let epk = &rk[pfx.len()..]; self.4.decode(ctx, tx, self.0, epk, cand, ts).await?;
                    go!(cont !self.matches(&self.4.2, vals)); go!(ret !lock_shared => Ok(true));
                    if let Some(raw) = fetch_row(ctx, tx, rk.clone(), ts, Some(Shared)).await?
                        && self.matches(&decode_full(ctx, tx, self.0, epk, &raw).await?.1, vals)
                    { return Ok(true); }
                }
                go!(brk !more); cursor = next_cursor(&last_k);
            }
            Ok(false)
        };
    }
}
fns! {
    fn eq_ci(a: &str, b: &str) -> bool => a.eq_ignore_ascii_case(b);
    fn col_eq(a: &D, b: &D, c: C) -> bool => ex::cmp_datum_collation(a, b, c) == Equal;
    fn coll_ok(s: &Schema, ci: usize, rc: C) -> bool => !rc.normalizes_keys() || s.columns[ci].collation == rc;
    fn pfx_end(p: &Bytes) -> Bytes => cd::prefix_end(p).unwrap();
    fn row_pfx(ctx: &ExecCtx<'_>, s: &Schema) -> Bytes => cd::encode_table_row_prefix(ctx.tenant.tenant_id, s.table_id);
    fn row_key(ctx: &ExecCtx<'_>, s: &Schema, epk: &[u8]) -> Bytes => cd::encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, s.table_id, epk);
    fn pick(r: &[D], idxs: &[usize]) -> Vec<D> => idxs.iter().map(|&i| r[i].clone()).collect();
    fn is_temporal_dt(dt: &Dt) -> bool => matches!(dt, Dt::Date | Dt::DateTime | Dt::Timestamp | Dt::DateTimeFsp(_) | Dt::TimestampFsp(_));
    fn is_str_dt(dt: &Dt) -> bool => matches!(dt, Dt::Varchar(_) | Dt::Text);
    fn crosses_temporal_str(a: &Dt, b: &Dt) -> bool => (is_temporal_dt(a) && is_str_dt(b)) || (is_str_dt(a) && is_temporal_dt(b));
    fn crosses_temporal_str_datum(col_dt: &Dt, v: &D) -> bool => is_str_dt(col_dt) && matches!(v, D::Date(_) | D::Timestamp(_));
    // Casts `v` to `col` with SQL-equal check (BUG-39d: uses `cast_column` for CI ENUM).
    fn cast_fk_val(v: &D, col: &Col) -> Option<D> => {
        if matches!(col.data_type, Dt::Date) && let D::String(s) = v {
            const DAY_US: i64 = 86_400_000_000;
            let us = simpledb_common::types::parse_timestamp_str(s).ok()?;
            let day = i32::try_from(us.div_euclid(DAY_US)).ok()?;
            return (us.rem_euclid(DAY_US) == 0).then_some(D::Date(day));
        }
        rio::cast_column(v, col).ok().filter(|c| col_eq(c, v, col.collation))
    };
    fn cast_norm(v: &D, col: &Col) -> Option<D> => cast_fk_val(v, col).map(|c| ex::normalize_datum_for_collation(&c, col.collation));
    fn cast_norm_all(s: &Schema, idxs: &[usize], vals: &[D]) -> Option<Vec<D>> =>
        idxs.iter().zip(vals).map(|(&ci, v)| cast_norm(v, &s.columns[ci])).collect();
    fn fk_err(fk: &FkDef, child: &str) -> DbError => DbError::ForeignKeyViolation(format!("{} (`{child}` -> `{}`)", fk.name, fk.ref_table));
    fn col_idxs(s: &Schema, cols: &[String]) -> DbResult<Vec<usize>> => cols.iter()
        .map(|c| s.column_index(c).ok_or_else(|| DbError::ColumnNotFound(c.clone()))).collect();
    fn next_cursor(last_k: &[u8]) -> Bytes => Bytes::from([last_k, &[0]].concat());
    fn memcmp_range(pfx: &Bytes, vals: &[D]) -> (Bytes, Bytes) => {
        let mut b = BytesMut::from(pfx.as_ref()); vals.iter().for_each(|d| cd::encode_datum_memcomparable(d, &mut b));
        let s = b.freeze(); let e = cd::prefix_end(&s).unwrap_or_else(|| pfx_end(pfx)); (s, e)
    };
    fn fk_row_eq(r: &[D], ci: &[usize], vs: &[D], p: &Schema, ri: &[usize]) -> bool =>
        ci.iter().zip(vs).zip(ri).all(|((&c, v), &r_i)| { !r[c].is_null() && col_eq(&r[c], v, p.columns[r_i].collation) });
    async fn dml_tbl(c: &ExecCtx<'_>, tx: &mut Tx, n: &str) -> DbResult<Option<Arc<Schema>>> =>
        c.catalog.get_table_for_dml(c.tenant.tenant_id, c.database, n, tx, c.lock_mgr).await;
    async fn fetch_row(ctx: &ExecCtx<'_>, tx: &mut Tx, rk: Bytes, ts: Lsn, lock: Option<LockMode>) -> DbResult<Option<Bytes>> => match lock {
        Some(m) => tx.lock_and_get_latest(ctx.engine, ctx.scoped, ctx.lock_mgr, rk, m).await, None => tx.get_at(ctx.scoped, &rk, ts).await,
    };
    async fn decode_full(ctx: &ExecCtx<'_>, tx: &Tx, s: &Schema, epk: &[u8], raw: &[u8]) -> DbResult<(Vec<StoredCell>, Row)> => {
        let cells = cd::decode_row_cells(raw)?; let row = rio::decode_row_from_cells(ctx, Some(tx), s, epk, &cells, None, true).await?;
        Ok((cells, row))
    };
    async fn reload_locked(ctx: &ExecCtx<'_>, tx: &mut Tx, s: &Schema, rk: Bytes, epk: &[u8]) -> DbResult<Option<(Vec<StoredCell>, Row)>> => {
        let Some(raw) = fetch_row(ctx, tx, rk, 0, Some(Exclusive)).await? else { return Ok(None) };
        Ok(Some(decode_full(ctx, tx, s, epk, &raw).await?))
    };
    pub fn check_table_constraints(schema: &Schema, row: &Row) -> DbResult<()> => {
        go!(ret schema.check_constraints.is_empty() => Ok(()));
        struct CheckPlan {
            col_sig: Vec<(u16, String, simpledb_common::Collation)>,
            checks_sig: Vec<(String, String, bool)>,
            scope: ex::RowScope,
            items: Vec<(String, Option<ex::CompiledPred>, Arc<sqlparser::ast::Expr>)>,
        }
        static CHECK_CACHE: std::sync::OnceLock<moka::sync::Cache<u64, Arc<CheckPlan>>> = std::sync::OnceLock::new();
        let cache = CHECK_CACHE.get_or_init(|| moka::sync::Cache::new(512));
        // SEC-1: Key CHECK_CACHE by full structural fingerprint (db, table, schema_version,
        // column layout + collations, and all CHECK definitions) and verify exact equality
        // on lookup so cross-tenant table_id collisions and temp-table ID collisions can NEVER
        // poison or bypass CHECK constraints.
        let mut h = std::collections::hash_map::DefaultHasher::new();
        use std::hash::{Hash, Hasher};
        schema.db_id.hash(&mut h);
        schema.table_id.hash(&mut h);
        schema.schema_version.hash(&mut h);
        schema.name.to_ascii_lowercase().hash(&mut h);
        for c in &schema.columns {
            c.col_id.hash(&mut h);
            c.name.to_ascii_lowercase().hash(&mut h);
            c.collation.hash(&mut h);
        }
        for ck in &schema.check_constraints {
            ck.name.hash(&mut h);
            ck.expr_sql.hash(&mut h);
            ck.enforced.hash(&mut h);
        }
        let fp = h.finish();
        let matches_schema = |p: &CheckPlan| -> bool {
            p.col_sig.len() == schema.columns.len()
                && p.checks_sig.len() == schema.check_constraints.len()
                && p.col_sig.iter().zip(&schema.columns).all(|((cid, cn, co), c)| {
                    *cid == c.col_id && cn.eq_ignore_ascii_case(&c.name) && *co == c.collation
                })
                && p.checks_sig.iter().zip(&schema.check_constraints).all(|((n, e, enf), ck)| {
                    n == &ck.name && e == &ck.expr_sql && *enf == ck.enforced
                })
        };
        let plan = if let Some(hit) = cache.get(&fp).filter(|p| matches_schema(p)) {
            hit
        } else {
            let scope = rio::table_scope(schema, None);
            let mut items = Vec::with_capacity(schema.check_constraints.len());
            for ck in &schema.check_constraints {
                go!(cont !ck.enforced);
                let expr = rio::parse_single_expr(&ck.expr_sql)?;
                let pred = ex::CompiledPred::try_compile(&expr, &scope);
                items.push((ck.name.clone(), pred, expr));
            }
            let p = Arc::new(CheckPlan {
                col_sig: schema.columns.iter().map(|c| (c.col_id, c.name.clone(), c.collation)).collect(),
                checks_sig: schema.check_constraints.iter().map(|ck| (ck.name.clone(), ck.expr_sql.clone(), ck.enforced)).collect(),
                scope,
                items,
            });
            cache.insert(fp, p.clone());
            p
        };
        for (name, pred, expr) in &plan.items {
            let violates = match pred {
                Some(cp) => cp.eval_3vl(row)? == Some(false),
                None => {
                    let val = ex::eval_expr(expr, row, &plan.scope)?;
                    !val.is_null() && val.as_bool() == Some(false)
                }
            };
            go!(bail violates => DbError::CheckConstraintViolation(format!("Check constraint '{name}' is violated")));
        }
        Ok(())
    };
    fn fin_upd(ch: &Schema, u: &mut Row) -> DbResult<()> => {
        rio::populate_generated_columns(ch, u)?;
        if let Some(c) = ch.columns.iter().enumerate().find_map(|(i, c)| (!c.nullable && u[i].is_null()).then_some(c)) { return Err(DbError::NotNullViolation(c.name.clone())); } check_table_constraints(ch, u)
    };
    pub async fn validate_child_foreign_keys(ctx: &ExecCtx<'_>, tx: &mut Tx, schema: &Schema, row: &Row) -> DbResult<()> => {
        go!(ret !crate::session::foreign_key_checks() => Ok(()));
        for fk in &schema.foreign_keys {
            let cidxs = col_idxs(schema, &fk.columns)?; go!(cont cidxs.iter().any(|&ci| row[ci].is_null()));
            let vals = pick(row, &cidxs); let parent = dml_tbl(ctx, tx, &fk.ref_table).await?.ok_or_else(|| {
                DbError::ForeignKeyViolation(format!("{}: referenced table '{}' not found", fk.name, fk.ref_table))
            })?; go!(bail !parent_exists_locked(ctx, tx, &parent, &fk.ref_columns, &vals).await? => fk_err(fk, &schema.name));
        }
        Ok(())
    };
    async fn parent_exists_locked(ctx: &ExecCtx<'_>, tx: &mut Tx, parent: &Schema, ref_cols: &[String], vals: &[D]) -> DbResult<bool> => {
        let mut lk = ParentLookup::new(parent, ref_cols)?;
        if lk.1.iter().zip(vals).any(|(&ci, v)| crosses_temporal_str_datum(&parent.columns[ci].data_type, v)) {
            return lk.exists(ctx, tx, vals, None, None, true).await;
        }
        let Some(c) = cast_norm_all(parent, &lk.1, vals) else { return Ok(false) };
        let pk_sig = cd::encode_pk_suffix(&c);
        lk.exists(ctx, tx, vals, Some((&c, &pk_sig)), None, true).await
    };
    pub async fn validate_fk_for_existing_rows_batched(
        ctx: &ExecCtx<'_>, tx: &mut Tx, child: &Schema, parent: &Schema, fk: &FkDef,
    ) -> DbResult<()> => {
        go!(ret !crate::session::foreign_key_checks() => Ok(()));
        let cidxs = col_idxs(child, &fk.columns)?; let (mut cdec, mut lk) =
            (PrunedDec::new(child, &cidxs), ParentLookup::new(parent, &fk.ref_columns)?);
        let q = &ctx.tenant.quota; let bb = (q.max_query_memory_bytes.min(q.max_tenant_memory_bytes).max(65536) as usize / 8)
            .clamp(65536, 1024 * 1024);
        let cpfx = row_pfx(ctx, child); let (cend, mut cur, ts) = (pfx_end(&cpfx), cpfx.clone(), ctx.engine.visible_lsn());
        let mut cache = HashSet::<Bytes>::new(); loop {
            ctx.qos.check_deadline()?; let page = tx.scan_at_budgeted(ctx.scoped, &cur, &cend, ts, 512, bb).await?;
            let Some((last_k, _)) = page.entries.last() else { break }; let (last_k, more) = (last_k.clone(), page.has_more);
            for (rk, rv) in &page.entries {
                cdec.decode(ctx, tx, child, &rk[cpfx.len()..], rv, ts).await?; go!(cont cidxs.iter().any(|&ci| cdec.2[ci].is_null()));
                let vals = pick(&cdec.2, &cidxs);
                if lk.1.iter().zip(&vals).any(|(&ci, v)| crosses_temporal_str_datum(&parent.columns[ci].data_type, v)) {
                    go!(bail !lk.exists(ctx, tx, &vals, None, Some(bb), false).await? => fk_err(fk, &child.name));
                    continue;
                }
                let casted = cast_norm_all(parent, &lk.1, &vals).ok_or_else(|| fk_err(fk, &child.name))?;
                let pk_sig = cd::encode_pk_suffix(&casted); go!(cont cache.contains(&pk_sig));
                go!(bail !lk.exists(ctx, tx, &vals, Some((&casted, &pk_sig)), Some(bb), false).await? => fk_err(fk, &child.name));
                if cache.len() < 262_144 && ctx.qos.try_alloc((pk_sig.len() + 48) as u64).is_ok() { cache.insert(pk_sig); }
            }
            go!(brk !more); cur = next_cursor(&last_k);
        }
        Ok(())
    };
    fn ref_cols_unique(parent: &Schema, ref_cols: &[String]) -> bool => {
        let cov = |ks: &[String]| !ks.is_empty() && ks.len() <= ref_cols.len() && ks.iter().all(|k| ref_cols.iter().any(|r| eq_ci(r, k)));
        (!parent.has_implicit_rowid && cov(&parent.primary_key)) || parent.indexes.iter().any(|i| {
            i.state == IndexState::Ready && i.is_unique && matches!(i.kind, IndexKind::BTree) && cov(&i.columns)
        })
    };
    // BUG-32: Require exact collation equality whenever the parent/required collation is CI.
    fn match_btree_idx<'a>(schema: &'a Schema, cols: &[String], req_colls: &[C]) -> Option<(&'a Idx, Vec<usize>)> => {
        'outer: for idx in &schema.indexes {
            go!(cont idx.state != IndexState::Ready || !matches!(idx.kind, IndexKind::BTree) || idx.columns.len() < cols.len() || idx.has_desc() || idx.has_prefix());
            go!(cont idx.is_unique && idx.columns[cols.len()..].iter()
                .any(|ic| schema.column_index(ic).is_none_or(|ci| schema.columns[ci].nullable)));
            let mut perm = Vec::with_capacity(cols.len()); for ic in &idx.columns[..cols.len()] {
                let (Some(pos), Some(ci)) = (cols.iter().position(|c| eq_ci(c, ic)), schema.column_index(ic))
                else { continue 'outer }; if perm.contains(&pos) || !coll_ok(schema, ci, req_colls[pos]) { continue 'outer; }
                perm.push(pos);
            }
            return Some((idx, perm));
        }
        None
    };
    async fn scan_idx_epks(ctx: &ExecCtx<'_>, tx: &mut Tx, s: &Schema, idx: &Idx, ord: &[D]) -> DbResult<Vec<Bytes>> => {
        let (tid, vis) = (ctx.tenant.tenant_id, ctx.engine.visible_lsn()); if idx.is_unique && ord.len() == idx.columns.len() {
            let k = cd::encode_index_key(tid, s.table_id, idx.index_id, ord, None);
            return Ok(tx.get_at(ctx.scoped, &k, vis).await?.into_iter().collect());
        }
        let pfx = cd::encode_index_prefix(tid, s.table_id, idx.index_id); let (mut cur, en) = memcmp_range(&pfx, ord);
        let mut pks = Vec::new(); loop {
            ctx.check_timeout()?; let pg = tx.scan_at_budgeted(ctx.scoped, &cur, &en, vis, 512, 2 << 20).await?;
            let Some((last, _)) = pg.entries.last() else { break }; let (last, more) = (last.clone(), pg.has_more); for (k, v) in pg.entries {
                if idx.is_unique { pks.push(v); } else {
                    let mut r = &k[pfx.len()..]; if (0..idx.columns.len()).all(|_| cd::decode_datum_memcomparable(r).map(|(_, x)| r = x).is_ok())
                    { pks.push(k.slice(k.len() - r.len()..)); }
                }
            }
            go!(brk !more); cur = next_cursor(&last);
        }
        Ok(pks)
    };
    pub fn enforce_parent_foreign_keys<'a>(
        ctx: &'a ExecCtx<'a>, tx: &'a mut Tx, parent: &'a Schema, old_row: &'a Row, new_row: Option<&'a Row>, depth: usize,
    ) -> Pin<Box<dyn Future<Output = DbResult<()>> + Send + 'a>> => Box::pin(async move {
        enforce_transitions(ctx, tx, parent, &[(old_row, new_row)], depth).await
    });
    pub fn enforce_parent_foreign_keys_batch<'a>(
        ctx: &'a ExecCtx<'a>, tx: &'a mut Tx, parent: &'a Schema, transitions: &'a [(&'a Row, &'a Row)], depth: usize,
    ) -> Pin<Box<dyn Future<Output = DbResult<()>> + Send + 'a>> => Box::pin(async move {
        let t: Vec<_> = transitions.iter().map(|&(o, n)| (o, Some(n))).collect(); enforce_transitions(ctx, tx, parent, &t, depth).await
    });
    pub fn enforce_parent_foreign_keys_delete_batch<'a>(
        ctx: &'a ExecCtx<'a>, tx: &'a mut Tx, parent: &'a Schema, deleted_rows: &'a [Row], depth: usize,
    ) -> Pin<Box<dyn Future<Output = DbResult<()>> + Send + 'a>> => Box::pin(async move {
        let t: Vec<_> = deleted_rows.iter().map(|o| (o, None)).collect(); enforce_transitions(ctx, tx, parent, &t, depth).await
    });
    // Unified parent FK enforcement for UPDATE/DELETE with O(N+M) unindexed scan (Bench #06).
    fn enforce_transitions<'a>(
        ctx: &'a ExecCtx<'a>, tx: &'a mut Tx, parent: &'a Schema, transitions: &'a [(&'a Row, Option<&'a Row>)], depth: usize,
    ) -> Pin<Box<dyn Future<Output = DbResult<()>> + Send + 'a>> => Box::pin(async move {
        go!(ret !crate::session::foreign_key_checks() || !parent.has_inbound_fks || transitions.is_empty() => Ok(()));
        go!(bail depth > MAX_CASCADE_DEPTH => DbError::ForeignKeyReferenced(format!(
            "foreign key cascade depth limit ({MAX_CASCADE_DEPTH}) exceeded on '{}'", parent.name
        )));
        let inbound = ctx.catalog.list_inbound_fks_for_dml(ctx.tenant.tenant_id, parent.db_id, ctx.database, &parent.name, tx).await?;
        let mut child_names = Vec::<String>::with_capacity(inbound.len());
        for (c, _) in inbound.iter() {
            if !child_names.iter().any(|n| eq_ci(n, &c.name)) {
                child_names.push(c.name.clone());
            }
        }
        child_names.sort();
        struct FkSpec<'b>(&'b FkDef, Vec<usize>, Vec<usize>, Vec<(Vec<D>, Option<Vec<D>>)>); for cname in child_names {
            let Some(ch) = dml_tbl(ctx, tx, &cname).await? else { continue }; let mut specs = Vec::new();
            for fk in ch.foreign_keys.iter().filter(|f| eq_ci(&f.ref_table, &parent.name)) {
                let (ri, ci) = (col_idxs(parent, &fk.ref_columns)?, col_idxs(&ch, &fk.columns)?);
                let (ref_u, mut pairs) = (ref_cols_unique(parent, &fk.ref_columns), Vec::new()); for &(op, np_opt) in transitions {
                    let ov = pick(op, &ri); go!(cont ov.iter().any(D::is_null));
                    let nv = np_opt.map(|np| pick(np, &ri)); go!(cont nv.as_ref().is_some_and(|v| fk_row_eq(op, &ri, v, parent, &ri)));
                    go!(cont !ref_u && parent_exists_locked(ctx, tx, parent, &fk.ref_columns, &ov).await?); pairs.push((ov, nv));
                }
                if !pairs.is_empty() { specs.push(FkSpec(fk, ri, ci, pairs)); }
            }
            go!(cont specs.is_empty()); let cpfx = row_pfx(ctx, &ch);
            let (mut all_epks, mut unindexed) = (BTreeSet::<Bytes>::new(), Vec::<usize>::new()); for (si, sp) in specs.iter().enumerate() {
                if sp.1.iter().zip(&sp.2).any(|(&ri, &ci)| crosses_temporal_str(&parent.columns[ri].data_type, &ch.columns[ci].data_type)) {
                    unindexed.push(si);
                    continue;
                }
                let req_c: Vec<_> = sp.1.iter().map(|&ri| parent.columns[ri].collation).collect();
                let btree = match_btree_idx(&ch, &sp.0.columns, &req_c); let pk_ok = btree.is_none() && !ch.has_implicit_rowid
                    && ch.primary_key.len() >= sp.0.columns.len() && ch.primary_key.iter().zip(&sp.0.columns).zip(&req_c).all(|((a, b), &rc)| {
                        eq_ci(a, b) && ch.column_index(a).is_some_and(|i| coll_ok(&ch, i, rc))
                    });
                if btree.is_none() && !pk_ok { unindexed.push(si); continue; }
                let (vis_ts, mut fb) = (ctx.engine.visible_lsn(), false); for (ov, _) in &sp.3 {
                    let ord: Option<Vec<_>> = match &btree {
                        Some((_, pm)) => pm.iter().map(|&p| cast_norm(&ov[p], &ch.columns[sp.2[p]])).collect(), None => cast_norm_all(&ch, &sp.2, ov),
                    }; let Some(vals) = ord else { fb = true; continue; };
                    if let Some((idx, _)) = btree { all_epks.extend(scan_idx_epks(ctx, tx, &ch, idx, &vals).await?); } else {
                        let (mut cur, e) = memcmp_range(&cpfx, &vals); loop {
                            ctx.check_timeout()?; let pg = tx.scan_at_budgeted(ctx.scoped, &cur, &e, vis_ts, 512, 2 << 20).await?;
                            let Some((last, _)) = pg.entries.last() else { break }; let (last, more) = (last.clone(), pg.has_more);
                            all_epks.extend(pg.entries.into_iter().map(|(k, _)| k.slice(cpfx.len()..))); go!(brk !more); cur = next_cursor(&last);
                        }
                    }
                }
                if fb { unindexed.push(si); }
            }
            let can_hash_spec = |sp: &FkSpec<'_>| -> bool {
                !sp.3.iter().any(|(ov, _)| ov.iter().any(|d| matches!(d, D::Jsonb(_) | D::Bytes(_))))
                    && sp.1.iter().all(|&ri| !matches!(parent.columns[ri].data_type, Dt::Json | Dt::Blob | Dt::Binary(_) | Dt::Varbinary(_)))
                    && sp.2.iter().all(|&ci| !matches!(ch.columns[ci].data_type, Dt::Json | Dt::Blob | Dt::Binary(_) | Dt::Varbinary(_)))
                    && !sp.1.iter().zip(&sp.2).any(|(&ri, &ci)| crosses_temporal_str(&parent.columns[ri].data_type, &ch.columns[ci].data_type))
                    && !sp.3.iter().any(|(ov, _)| {
                        ov.iter().zip(&sp.2).any(|(d, &ci)| {
                            (matches!(d, D::Date(_) | D::Timestamp(_)) && !is_temporal_dt(&ch.columns[ci].data_type))
                                || (matches!(d, D::String(_)) && is_temporal_dt(&ch.columns[ci].data_type))
                        })
                    })
            };
            if !unindexed.is_empty() {
                let (mut mcols, mut hsets) = (Vec::new(), Vec::with_capacity(unindexed.len())); for &si in &unindexed {
                    let sp = &specs[si]; mcols.extend_from_slice(&sp.2);
                    hsets.push(can_hash_spec(sp).then(|| sp.3.iter().map(|(ov, _)| {
                        ov.iter().zip(&sp.1).map(|(v, &ri)| EqKey::from_datum(v, parent.columns[ri].collation)).collect::<Vec<_>>()
                    }).collect::<HashSet<_>>()));
                }
                let (mut dec, ts, mut kbuf) = (PrunedDec::new(&ch, &mcols), ctx.engine.visible_lsn(), Vec::new());
                let (cend, mut cur) = (pfx_end(&cpfx), cpfx.clone()); loop {
                    ctx.check_timeout()?; let pg = tx.scan_at_budgeted(ctx.scoped, &cur, &cend, ts, 512, 2 << 20).await?;
                    let Some((last_k, _)) = pg.entries.last() else { break }; let (last_k, more) = (last_k.clone(), pg.has_more);
                    for (rk, cand) in pg.entries {
                        let epk = rk.slice(cpfx.len()..); dec.decode(ctx, tx, &ch, &epk, &cand, ts).await?;
                        if unindexed.iter().zip(&hsets).any(|(&si, hs)| {
                            let sp = &specs[si]; go!(ret sp.2.iter().any(|&ci| dec.2[ci].is_null()) => false); match hs {
                                Some(hs) => {
                                    kbuf.clear(); kbuf.extend(sp.2.iter().zip(&sp.1).map(|(&ci, &ri)| {
                                        EqKey::from_datum(&dec.2[ci], parent.columns[ri].collation)
                                    })); hs.contains(&kbuf)
                                }
                                None => sp.3.iter().any(|(ov, _)| fk_row_eq(&dec.2, &sp.2, ov, parent, &sp.1)),
                            }
                        }) { all_epks.insert(epk); }
                    }
                    go!(brk !more); cur = next_cursor(&last_k);
                }
            }
            go!(cont all_epks.is_empty()); let self_upd: HashMap<_, _> = if ch.table_id == parent.table_id {
                transitions.iter().filter_map(|&(o, n)| { n.map(|nr| (rio::encode_table_pk_suffix(parent, nr), (o, nr))) }).collect()
            } else { Default::default() };
            // O(N+M) FK cascade lookup maps: avoid O(N*M) linear `sp.3.iter().find(...)` per child row!
            let spec_maps: Vec<Option<HashMap<Vec<EqKey>, usize>>> = specs.iter().map(|sp| {
                can_hash_spec(sp).then(|| {
                    let mut m = HashMap::with_capacity(sp.3.len());
                    for (idx, (ov, _)) in sp.3.iter().enumerate() {
                        let k: Vec<EqKey> = ov.iter().zip(&sp.1).map(|(v, &ri)| EqKey::from_datum(v, parent.columns[ri].collation)).collect();
                        m.entry(k).or_insert(idx);
                    }
                    m
                })
            }).collect();
            let mut lk_buf: Vec<EqKey> = Vec::new();
            let (mut staged, mut dels) = (Vec::new(), Vec::new()); for epk in all_epks {
                let rk = row_key(ctx, &ch, &epk); let Some((old_c, crow)) = reload_locked(ctx, tx, &ch, rk.clone(), &epk).await?
                else { continue }; let (mut upd, mut matched, mut do_del) = (crow.clone(), false, false); for (si, sp) in specs.iter().enumerate() {
                    if let Some(&(oo, on)) = self_upd.get(&epk) && sp.2.iter().any(|&i| !col_eq(&oo[i], &on[i], ch.columns[i].collation))
                    { continue; }
                    let hit_pair = if let Some(ref map) = spec_maps[si] {
                        if sp.2.iter().any(|&ci| crow[ci].is_null()) { None } else {
                            lk_buf.clear();
                            lk_buf.extend(sp.2.iter().zip(&sp.1).map(|(&ci, &ri)| EqKey::from_datum(&crow[ci], parent.columns[ri].collation)));
                            map.get(&lk_buf).map(|&idx| &sp.3[idx]).filter(|(ov, _)| fk_row_eq(&crow, &sp.2, ov, parent, &sp.1))
                        }
                    } else {
                        sp.3.iter().find(|(ov, _)| fk_row_eq(&crow, &sp.2, ov, parent, &sp.1))
                    };
                    let Some((_, nv_opt)) = hit_pair else { continue }; matched = true;
                    match if nv_opt.is_some() { sp.0.on_update } else { sp.0.on_delete } {
                        Ra::Restrict | Ra::NoAction => return Err(DbError::ForeignKeyReferenced(
                            format!("{} (`{}` references `{}`)", sp.0.name, ch.name, parent.name),
                        )), Ra::Cascade if nv_opt.is_none() => do_del = true, Ra::SetNull => for &ci in &sp.2 {
                            go!(bail !ch.columns[ci].nullable => DbError::NotNullViolation(ch.columns[ci].name.clone())); upd[ci] = D::Null;
                        }, Ra::Cascade => if let Some(nv) = nv_opt {
                            for (&ci, v) in sp.2.iter().zip(nv) { upd[ci] = rio::cast_column(v, &ch.columns[ci])?; }
                        },
                    }
                }
                go!(cont !matched); let (ev, na) = if do_del { (Delete, None) } else { (Update, Some(&mut upd)) };
                fire_triggers(ctx, tx, &ch, Before, ev, Some(&crow), na).await?; let (ec, er) = if ch.has_triggers {
                    let Some(p) = reload_locked(ctx, tx, &ch, rk.clone(), &epk).await? else { continue }; p
                } else { (old_c, crow) }; if do_del {
                    rio::delete_row_and_indexes(ctx, tx, &ch, &er, &ec).await?; if ch.has_triggers {
                        enforce_parent_foreign_keys(ctx, tx, &ch, &er, None, depth + 1).await?;
                        fire_triggers(ctx, tx, &ch, After, Delete, Some(&er), None).await?;
                    } else { dels.push(er); }
                } else { fin_upd(&ch, &mut upd)?; staged.push((epk, rk, ec, er, upd)); }
            }
            if !dels.is_empty() { enforce_parent_foreign_keys_delete_batch(ctx, tx, &ch, &dels, depth + 1).await?; }
            go!(cont staged.is_empty()); let applied: Vec<(Row, Row)> = if staged.len() == 1 {
                let (epk, _, ec, er, upd) = staged.pop().unwrap(); let _ = rio::apply_row_update(ctx, tx, &ch, &epk, &er, &ec, &upd).await?;
                vec![(er, upd)]
            } else {
                let mut live = Vec::with_capacity(staged.len()); for (epk, rk, mut ec, mut er, mut upd) in staged {
                    if ch.has_triggers {
                        let Some((lc, lr)) = reload_locked(ctx, tx, &ch, rk, &epk).await? else { continue };
                        if lr != er { for i in 0..upd.len() { if lr[i] != er[i] && upd[i] == er[i] { upd[i] = lr[i].clone(); } } fin_upd(&ch, &mut upd)?; }
                        (ec, er) = (lc, lr);
                    }
                    rio::delete_row_and_indexes(ctx, tx, &ch, &er, &ec).await?; live.push((er, upd));
                }
                for (_, upd) in &live {
                    let nep = rio::encode_table_pk_suffix(&ch, upd); go!(bail fetch_row(ctx, tx, row_key(ctx, &ch, &nep), 0, Some(Exclusive))
                        .await?.is_some() => DbError::DuplicateKey("PRIMARY".into()));
                    let _ = rio::write_row_and_indexes_with_epk(ctx, tx, &ch, upd, None, Some(&nep)).await?;
                }
                live
            }; go!(cont applied.is_empty());
            let ct: Vec<_> = applied.iter().map(|(o, n)| (o, Some(n))).collect(); enforce_transitions(ctx, tx, &ch, &ct, depth + 1).await?;
            let self_ref = ch.has_inbound_fks && ch.foreign_keys.iter().any(|f| eq_ci(&f.ref_table, &ch.name)); for (er, mut upd) in applied {
                if self_ref {
                    let nep = rio::encode_table_pk_suffix(&ch, &upd); let (rk, ts) = (row_key(ctx, &ch, &nep), ctx.engine.visible_lsn());
                    if let Some(raw) = fetch_row(ctx, tx, rk, ts, None).await? { upd = decode_full(ctx, tx, &ch, &nep, &raw).await?.1; }
                }
                validate_child_foreign_keys(ctx, tx, &ch, &upd).await?; fire_triggers(ctx, tx, &ch, After, Update, Some(&er), Some(&mut upd)).await?;
            }
        }
        Ok(())
    });
}
