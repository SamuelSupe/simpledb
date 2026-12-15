//! Cell-side SQL execution, mutation staging, hash-join, and compiled point fast-paths.
use crate::dist_plan::{self as dp, CompiledPointSql, FastSetVal, PointOp};
use crate::executor::ExecutionOutput as ExecOut;
use crate::expr::*;
use crate::partial_agg::{PartialAggOp as Ao, PartialAggState};
use crate::planner::{AccessPath, choose_access_path_for, comparison_key};
use crate::qos::approx_row_bytes;
use crate::row_io::{self as rio, cast_column, parse_single_expr, table_scope};
use bytes::{Bytes, BytesMut};
use simpledb_catalog::{IndexDef, IndexKind, TableSchema as Schema};
use simpledb_common::codec::{StoredCell as Cell, *};
use simpledb_common::{Collation as C, ColumnMeta as CM, DataType as DT, Datum as D, *};
use simpledb_storage::StorageEngine as Engine;
use simpledb_storage::{MutationKind, PercolatorMutation as PercMut, PercolatorStorage};
use sqlparser::ast::{self, Expr as E, OrderBy, Select, SelectItem, SetExpr, Statement};
use std::{
    cmp::Ordering,
    collections::{BinaryHeap, HashMap, HashSet},
    sync::Arc,
    time::{Duration, Instant},
};
macro_rules! go {
    (bail $c:expr => $e:expr) => {
        if $c {
            return Err($e);
        }
    };
    (ret let $p:pat = $e:expr => $v:expr) => {
        if let $p = $e {
            return $v;
        }
    };
    (ret $c:expr => $v:expr) => {
        if $c {
            return $v;
        }
    };
    (cont $c:expr) => {
        if $c {
            continue;
        }
    };
    (do let $p:pat = $e:expr => $s:expr) => {
        if let $p = $e {
            $s;
        }
    };
    (do $c:expr => $s:expr) => {
        if $c {
            $s;
        }
    };
    (for $p:pat in $it:expr => $s:expr) => {
        for $p in $it {
            $s;
        }
    };
    (some $e:expr => $d:expr) => {
        match $e {
            Some(v) => v,
            None => $d,
        }
    };
    (iff $c:expr => $t:expr, $f:expr) => {
        if $c { $t } else { $f }
    };
}
macro_rules! items {
    ($($i:item)*) => { $($i)* };
}
items! {
type Ov = HashMap<Bytes, Option<Bytes>>;
type Muts = Vec<PercMut>;
pub(crate) const MAX_DIST_CELL_MEM: u64 = 64 << 20;
pub(crate) const MAX_DIST_CELL_ROWS: usize = 1_000_000;
pub(crate) const MAX_DIST_DISTINCT: usize = 500_000;
const DIST_CELL_TIMEOUT: Duration = Duration::from_secs(60);
pub(crate) struct CellBudget {
    mem: u64,
    rows: usize,
    deadline: Instant,
}
impl CellBudget {
    pub(crate) fn new() -> Self {
        Self { mem: 0, rows: 0, deadline: Instant::now() + DIST_CELL_TIMEOUT }
    }
    #[inline]
    pub(crate) fn check_deadline(&self) -> DbResult<()> {
        go!(bail Instant::now() >= self.deadline =>
            DbError::QueryLimitExceeded("distributed cell execution timeout exceeded".into()));
        Ok(())
    }
    #[inline]
    pub(crate) fn tick(&self, i: usize) -> DbResult<()> {
        if i & 255 == 0 { self.check_deadline()?; }
        Ok(())
    }
    #[inline]
    pub(crate) fn charge_mem(&mut self, bytes: u64) -> DbResult<()> {
        self.mem = self.mem.saturating_add(bytes);
        go!(bail self.mem > MAX_DIST_CELL_MEM => DbError::QueryLimitExceeded(format!(
            "distributed cell memory limit exceeded ({} > {MAX_DIST_CELL_MEM} bytes)",
            self.mem
        )));
        Ok(())
    }
    #[inline]
    pub(crate) fn charge_row(&mut self, row: &[D]) -> DbResult<()> {
        self.rows += 1;
        if self.rows & 255 == 0 { self.check_deadline()?; }
        go!(bail self.rows > MAX_DIST_CELL_ROWS => DbError::QueryLimitExceeded(format!(
            "distributed cell row limit exceeded ({MAX_DIST_CELL_ROWS})"
        )));
        self.charge_mem(approx_row_bytes(row))
    }
}
struct LayeredOv<'a>(&'a Ov, Ov);
impl<'a> LayeredOv<'a> {
    fn new(base: &'a Ov) -> Self { Self(base, Ov::new()) }
    fn get(&self, k: &Bytes) -> Option<&Option<Bytes>> {
        self.1.get(k).or_else(|| self.0.get(k))
    }
    fn stage(&mut self, logical_key: Bytes, val: Option<Bytes>) -> PercMut {
        self.1.insert(logical_key.clone(), val.clone());
        PercMut { logical_key, kind: val.map_or(MutationKind::Delete, MutationKind::Put) }
    }
    fn into_delta(self) -> Ov { self.1 }
}
type ProjTbl<'a> = (&'a str, &'a [CM], &'a [usize]);
type KeyRows = Vec<(Bytes, Row)>;
type ScanOpt = (Option<usize>, Option<Vec<Bytes>>);
type SelParts = (Box<Select>, Option<OrderBy>, (Option<usize>, usize));
fn sem(m: impl Into<String>) -> DbError { DbError::SemanticError(m.into()) }
fn unsup(m: impl Into<String>) -> DbError { DbError::Unsupported(m.into()) }
fn nn(m: String) -> DbError { DbError::NotNullViolation(m) }
fn meta(name: String, dt: impl Into<String>) -> CM { CM { name, data_type: dt.into() } }
fn rows_out(cols: Vec<CM>, rows: Vec<Row>, lsn: Lsn) -> ExecOut {
    let mut o = ExecOut::empty_ok(lsn);
    (o.columns, o.rows) = (cols, rows);
    o
}
fn stage_ov(ov: &mut Ov, logical_key: Bytes, val: Option<Bytes>) -> PercMut {
    ov.insert(logical_key.clone(), val.clone());
    PercMut { logical_key, kind: val.map_or(MutationKind::Delete, MutationKind::Put) }
}
fn tf_alias(tf: &ast::TableFactor) -> Option<String> {
    match tf { ast::TableFactor::Table { alias: Some(a), .. } => Some(ident_name(&a.name)), _ => None }
}
fn pk_lk(s: &Schema, row: &[D]) -> Bytes {
    encode_mvcc_row_logical_key(&rio::encode_table_pk_suffix(s, row)) }
fn col_metas(s: &Schema, vis: bool) -> (Vec<CM>, Vec<usize>) {
    let it = go!(iff vis => s.visible_columns(), s.columns.iter().enumerate().collect());
    let cs = it.iter().map(|(_, c)| meta(c.name.clone(), c.data_type.to_string())).collect();
    (cs, it.iter().map(|(i, _)| *i).collect())
}
fn parse_bound_stmt(sql: &str, ps: &[D]) -> DbResult<Statement> {
    let mut st = (*dp::get_or_cache_stmt(sql, !ps.is_empty())?.0).clone();
    go!(do !ps.is_empty() => bind_params(&mut st, ps, &mut 0)?);
    Ok(st)
}
fn parse_select(sql: &str, ps: &[D]) -> DbResult<SelParts> {
    let Statement::Query(q) = parse_bound_stmt(sql, ps)?
    else { return Err(sem("expected SELECT")) };
    let lim = dp::extract_limit_offset(&q)?;
    match *q.body { SetExpr::Select(s) => Ok((s, q.order_by, lim)),
        _ => Err(unsup("non-SELECT body")) }
}
fn cmp_keys(a: &[D], b: &[D], ord: &[(usize, bool, Option<bool>)], cs: &[C]) -> Ordering {
    for &(ci, desc, nf) in ord {
        let (x, y) = (a.get(ci).unwrap_or(&D::Null), b.get(ci).unwrap_or(&D::Null));
        let (xn, yn) = (x.is_null(), y.is_null());
        let o = if xn || yn { go!(iff nf.unwrap_or(!desc) => yn.cmp(&xn), xn.cmp(&yn)) }
            else { let c = cmp_datum_collation(x, y, cs.get(ci).copied().unwrap_or(C::Utf8mb4Bin)); go!(iff desc => c.reverse(), c) };
        go!(ret o != Ordering::Equal => o);
    }
    Ordering::Equal
}
pub fn sort_and_slice_by_indices(rows: &mut Vec<Row>, order_by: &[(usize, bool)], offset: usize,
    limit: Option<usize>) { sort_and_slice_collated(rows, order_by, offset, limit, &[]) }
pub fn sort_and_slice_collated(rows: &mut Vec<Row>, order_by: &[(usize, bool)], offset: usize,
    limit: Option<usize>, collations: &[C]) {
    let o: Vec<_> = order_by.iter().map(|&(i, d)| (i, d, None)).collect();
    sort_and_slice_collated_nf(rows, &o, offset, limit, collations);
}
pub fn sort_and_slice_collated_nf(rows: &mut Vec<Row>, ord: &[(usize, bool, Option<bool>)],
    offset: usize, limit: Option<usize>, colls: &[C]) {
    go!(do !ord.is_empty() => rows.sort_by(|a, b| cmp_keys(a, b, ord, colls)));
    rows.drain(..offset.min(rows.len()));
    rows.truncate(limit.unwrap_or(usize::MAX));
}
pub fn decode_row_inline(schema: &Schema, raw: &Bytes) -> DbResult<Row> {
    let mut r = decode_row_datums(raw, schema.columns.len(), None)?.0;
    r.truncate(schema.columns.len());
    let has_v = schema.columns.iter().any(|c| c.generated.as_ref().is_some_and(|g| !g.stored));
    go!(do has_v => rio::populate_generated_columns(schema, &mut r)?);
    Ok(r)
}
pub fn encode_row_inline(row: &[D]) -> Bytes {
    encode_row_cells(&row.iter().cloned().map(Cell::Inline).collect::<Vec<_>>()) }
fn validate_row(s: &Schema, row: &Row) -> DbResult<()> {
    go!(for (i, c) in s.columns.iter().enumerate() =>
        go!(bail !c.nullable && row.get(i).is_none_or(D::is_null) => nn(c.name.clone())));
    go!(ret s.check_constraints.is_empty() => Ok(()));
    let sc = table_scope(s, None);
    for ck in &s.check_constraints {
        let expr = parse_single_expr(&ck.expr_sql)?;
        let v = eval_expr(&expr, row, &sc)?;
        go!(bail !v.is_null() && v.as_bool() == Some(false) =>
            DbError::CheckConstraintViolation(ck.name.clone()));
    }
    Ok(())
}
pub fn logical_bounds(tid: TenantId, table: u32, pfx: &[u8]) -> DbResult<(Bytes, Bytes)> {
    let end = prefix_end(pfx).ok_or_else(|| DbError::Corruption("unbounded index prefix".into()))?;
    let w = |p: &[u8]| encode_mvcc_write_key_prefix(tid, table, p);
    Ok((w(pfx), w(&end)))
}
struct CellCtx<'a>(PercolatorStorage, &'a Schema, TenantId, u64);
impl<'a> CellCtx<'a> {
    fn new(e: &Arc<dyn Engine>, s: &'a Schema, t: TenantId, ts: u64) -> Self {
        Self(PercolatorStorage::new(e.clone()), s, t, ts) }
    async fn get(&self, ov: &Ov, lk: &Bytes) -> DbResult<Option<Bytes>> {
        go!(ret let Some(o) = ov.get(lk) => Ok(o.clone()));
        self.0.mvcc_get(self.2, self.1.table_id, lk, self.3).await
    }
    async fn get_layered(&self, ov: &LayeredOv<'_>, lk: &Bytes) -> DbResult<Option<Bytes>> {
        go!(ret let Some(o) = ov.get(lk) => Ok(o.clone()));
        self.0.mvcc_get(self.2, self.1.table_id, lk, self.3).await
    }
    async fn visit_rows<F>(&self, f: F) -> DbResult<()>
        where F: FnMut(&[u8], &Bytes) -> DbResult<bool> + Send {
        let sk = encode_mvcc_write_subtag_prefix(self.2, self.1.table_id, MVCC_SUBTAG_ROW);
        let ek = prefix_end(&sk).ok_or_else(|| DbError::Internal("prefix overflow".into()))?;
        self.0.mvcc_visit_puts(self.2, self.1.table_id, &sk, &ek, self.3, f).await
    }
    fn fast_pk(&self, sql: &str, ps: &[D]) -> Option<(Arc<CompiledPointSql>, usize, Bytes)> {
        let (_, Some(f)) = (!ps.is_empty()).then(|| dp::get_or_cache_stmt(sql, true).ok())??
        else { return None };
        let pci = self.1.column_index(&f.col)?;
        let pv = (self.1.pk_col_indices().as_slice() == [pci]).then(|| ps.get(f.param_idx))??;
        let k = comparison_key(&self.1.columns[pci], pv)?;
        Some((f, pci, encode_mvcc_row_logical_key(&encode_pk_suffix(&[k]))))
    }
    async fn idx_muts(&self, ov: &mut LayeredOv<'_>, pair: [Option<&Row>; 2], out: &mut Muts) -> DbResult<()> {
        let enc = |idx: &IndexDef, r: &Row| -> DbResult<(Bytes, bool, Bytes)> {
            let (mut buf, mut uniq) = (BytesMut::with_capacity(24), idx.is_unique);
            for c in &idx.columns {
                let ci = self.1.column_index(c).ok_or_else(|| DbError::ColumnNotFound(c.clone()))?;
                let v = normalize_datum_for_collation(r.get(ci).unwrap_or(&D::Null),
                    self.1.columns[ci].collation);
                uniq &= !v.is_null();
                encode_datum_memcomparable(&v, &mut buf);
            }
            let owner = pk_lk(self.1, r);
            buf.extend_from_slice(go!(iff uniq => &[], &owner[1..]));
            Ok((encode_mvcc_index_logical_key(idx.index_id, &buf), uniq, owner))
        };
        let mut pend = Vec::new();
        for idx in self.1.indexes.iter().filter(|i| !i.is_global && i.kind == IndexKind::BTree) {
            let (old, new) = (pair[0].map(|r| enc(idx, r)).transpose()?,
                pair[1].map(|r| enc(idx, r)).transpose()?);
            go!(cont old == new);
            pend.extend(old.map(|(k, _, _)| (k, None)));
            if let Some((k, uniq, owner)) = new {
                go!(bail uniq && self.get_layered(ov, &k).await?.is_some() =>
                    DbError::DuplicateKey(idx.name.clone()));
                pend.push((k, Some(go!(iff uniq => owner, Bytes::new()))));
            }
        }
        out.extend(pend.into_iter().map(|(k, v)| ov.stage(k, v)));
        Ok(())
    }
    async fn collect(&self, s: Option<&E>, c: &RowScope, o: &Ov, p: ScanOpt, b: &mut CellBudget) -> DbResult<KeyRows> {
        let cp = s.and_then(|e| CompiledPred::try_compile(e, c));
        let hit = |r: &Row| match (&cp, s) {
            (Some(p), _) => p.eval(r), (None, Some(w)) => eval_predicate(w, r, c), _ => Ok(true),
        };
        let rel = c.bindings.first().and_then(|b| b.table_alias.as_deref());
        let cands = if p.1.is_some() { p.1 } else {
            match choose_access_path_for(self.1, rel, s) {
                AccessPath::PkPointGet { pk_vals: v } =>
                    Some(vec![encode_mvcc_row_logical_key(&encode_pk_suffix(&v))]),
                AccessPath::IndexScan { index: i, eq_prefix: eq, .. }
                    if !i.is_global && o.is_empty() && !eq.is_empty()
                        && eq.len() == i.columns.len() && !eq.iter().any(D::is_null) =>
                {
                    let px = encode_mvcc_index_logical_key(i.index_id, &encode_pk_suffix(&eq));
                    if i.is_unique { Some(self.get(o, &px).await?.into_iter().collect()) } else {
                        let (lo, hi) = logical_bounds(self.2, self.1.table_id, &px)?;
                        let mut ks = Vec::new();
                        self.0.mvcc_visit_puts(self.2, self.1.table_id, &lo, &hi, self.3, |k, _| {
                            b.tick(ks.len())?;
                            go!(bail ks.len() >= MAX_DIST_CELL_ROWS => DbError::QueryLimitExceeded(
                                format!("distributed cell row limit exceeded ({MAX_DIST_CELL_ROWS})")
                            ));
                            b.charge_mem(k.len() as u64 + 32)?;
                            ks.push(encode_mvcc_row_logical_key(&k[px.len()..]));
                            Ok(true)
                        }).await?;
                        Some(ks)
                    }
                }
                _ => None,
            }
        };
        let (mut out, mut scanned) = (Vec::new(), 0usize);
        if let Some(keys) = cands {
            for (i, lk) in keys.into_iter().enumerate() {
                b.tick(i)?;
                if let Some(raw) = self.get(o, &lk).await? {
                    let r = decode_row_inline(self.1, &raw)?;
                    if hit(&r)? {
                        b.charge_row(&r)?;
                        out.push((lk, r));
                    }
                }
            }
            return Ok(out);
        }
        let mut seen = HashSet::new();
        self.visit_rows(|lk, raw| {
            scanned += 1;
            b.tick(scanned)?;
            let lkb = Bytes::copy_from_slice(lk);
            let eff = if let Some(ov) = o.get(&lkb) {
                seen.insert(lkb.clone());
                go!(some ov => return Ok(true))
            } else { raw };
            let r = decode_row_inline(self.1, eff)?;
            if hit(&r)? {
                b.charge_row(&r)?;
                out.push((lkb, r));
            }
            Ok(!(o.is_empty() && p.0.is_some_and(|lim| out.len() >= lim)))
        }).await?;
        for (i, (k, v)) in o.iter().enumerate() {
            b.tick(i)?;
            if !seen.contains(k) && k.first() == Some(&MVCC_SUBTAG_ROW) && let Some(raw) = v {
                let r = decode_row_inline(self.1, raw)?;
                if hit(&r)? {
                    b.charge_row(&r)?;
                    out.push((k.clone(), r));
                }
            }
        }
        Ok(out)
    }
    async fn top_k(&self, col: usize, k: usize, desc: bool, nf: bool, b: &mut CellBudget) -> DbResult<Option<Vec<Row>>> {
        let (mut h, mut fb, mut seq, mut cur_b, mut peak_b) =
            (BinaryHeap::<((bool, i64), u64, Bytes)>::new(), false, 0usize, 0u64, 0u64);
        self.visit_rows(|_, raw| {
            seq += 1;
            b.tick(seq)?;
            let mut v = [None];
            if !extract_int_cols_from_row(raw, &[col], col, &mut v)? {
                fb = true;
                return Ok(false);
            }
            let ord = (go!(iff nf => v[0].is_some(), v[0].is_none()),
                v[0].map_or(0, |x| go!(iff desc => !x, x)));
            if h.len() < k || h.peek().is_some_and(|t| ord < t.0) {
                if h.len() == k && let Some((_, _, old)) = h.pop() {
                    cur_b = cur_b.saturating_sub(old.len() as u64 + 48);
                }
                cur_b = cur_b.saturating_add(raw.len() as u64 + 48);
                if cur_b > peak_b {
                    b.charge_mem(cur_b - peak_b)?;
                    peak_b = cur_b;
                }
                h.push((ord, seq as u64, raw.clone()));
            }
            Ok(true)
        }).await?;
        go!(ret fb => Ok(None));
        let mut out = Vec::with_capacity(h.len());
        for (i, (_, _, raw)) in h.into_sorted_vec().into_iter().enumerate() {
            b.tick(i)?;
            let r = decode_row_inline(self.1, &raw)?;
            b.charge_row(&r)?;
            out.push(r);
        }
        Ok(Some(out))
    }
}
pub async fn cell_stage_insert_rows_with_overlay(engine: &Arc<dyn Engine>, schema: &Schema,
    tid: TenantId, rows: &[Row], ignore: bool, start_ts: u64,
    ov: &mut HashMap<Bytes, Option<Bytes>>) -> DbResult<(u64, Vec<PercMut>)> {
    let ctx = CellCtx::new(engine, schema, tid, start_ts);
    let (mut muts, mut seen, mut aff) = (Vec::with_capacity(rows.len()), HashSet::new(), 0u64);
    let (mut work, mut b) = (LayeredOv::new(ov), CellBudget::new());
    for (i, row) in rows.iter().enumerate() {
        b.tick(i)?;
        validate_row(schema, row)?;
        let lk = pk_lk(schema, row);
        if !seen.insert(lk.clone()) || ctx.get_layered(&work, &lk).await?.is_some() {
            go!(cont ignore);
            return Err(DbError::DuplicateKey("PRIMARY".into()));
        }
        if let Err(e) = ctx.idx_muts(&mut work, [None, Some(row)], &mut muts).await {
            if ignore && matches!(e, DbError::DuplicateKey(_)) {
                seen.remove(&lk);
                continue;
            }
            return Err(e);
        }
        let raw = encode_row_inline(row);
        b.charge_mem(raw.len() as u64 + lk.len() as u64 + 64)?;
        muts.push(work.stage(lk, Some(raw)));
        aff += 1;
    }
    let delta = work.into_delta();
    ov.extend(delta);
    Ok((aff, muts))
}
pub async fn cell_stage_dml_with_overlay_and_deltas(engine: &Arc<dyn Engine>, schema: &Schema,
    tid: TenantId, sql: &str, params: &[D], start_ts: u64,
    ov: &mut HashMap<Bytes, Option<Bytes>>)
    -> DbResult<(ExecOut, Vec<PercMut>, Vec<(Option<Row>, Option<Row>)>)> {
    let ctx = CellCtx::new(engine, schema, tid, start_ts);
    // R2-STAB-4: guard fast-path against indexes/checks/triggers/generated/on_update columns.
    let simple = schema.indexes.is_empty() && schema.check_constraints.is_empty()
        && !schema.has_triggers
        && !schema.columns.iter().any(|c| c.generated.is_some() || c.on_update_precision.is_some());
    if simple && let Some((fast, pci, lk)) = ctx.fast_pk(sql, params)
        && let PointOp::Update { fast_set: Some((sc, fv, sign)) } = &fast.op
        && let Some(sci) = schema.column_index(sc).filter(|&i| i != pci)
        && let Some(vv) = match fv { FastSetVal::Param(vp) => params.get(*vp),
            FastSetVal::Const(c) => Some(c) }
    {
        let raw = go!(some ctx.get(ov, &lk).await? =>
            return Ok((ExecOut::affected(0, None, start_ts), vec![], vec![])));
        let mut row = decode_row_inline(schema, &raw)?;
        let nv = match (*sign, &row[sci], vv) {
            (0, _, v) => Some(v.clone()),
            (1, D::Int64(a), D::Int64(b)) => a.checked_add(*b).map(D::Int64),
            (-1, D::Int64(a), D::Int64(b)) => a.checked_sub(*b).map(D::Int64),
            (1, D::Float64(a), D::Float64(b)) => Some(D::Float64(a + b)),
            (-1, D::Float64(a), D::Float64(b)) => Some(D::Float64(a - b)),
            _ => None,
        };
        if let Some(nv) = nv {
            let col = &schema.columns[sci];
            row[sci] = cast_column(&nv, col)?;
            go!(bail !col.nullable && row[sci].is_null() => nn(col.name.clone()));
            let m = stage_ov(ov, lk, Some(encode_row_inline(&row)));
            return Ok((ExecOut::affected(1, None, start_ts), vec![m], vec![]));
        }
    }
    let stmt = parse_bound_stmt(sql, params)?;
    let track_g = schema.indexes.iter().any(|i| i.is_global);
    dp::check_write_shape(&stmt)?;
    let (alias, sel, assigns) = match &stmt {
        Statement::Update(u) => (tf_alias(&u.table.relation), u.selection.as_ref(), Some(&u.assignments)),
        Statement::Delete(d) => {
            let from = match &d.from {
                ast::FromTable::WithFromKeyword(v) | ast::FromTable::WithoutKeyword(v) => v,
            };
            (from.first().and_then(|t| tf_alias(&t.relation)), d.selection.as_ref(), None)
        }
        o => return Err(unsup(format!("cell_stage_dml unsupported: {o}"))),
    };
    let (sc, mut b) = (table_scope(schema, alias.as_deref()), CellBudget::new());
    let cands = ctx.collect(sel, &sc, ov, (None, None), &mut b).await?;
    let (mut muts, mut deltas, aff) = (Vec::with_capacity(cands.len()), vec![], cands.len() as u64);
    let mut work = LayeredOv::new(ov);
    let build_new = |old_lk: &Bytes, old_r: &Row, asgs: &[ast::Assignment]| -> DbResult<Row> {
        let (mut nr, mut set) = (old_r.clone(), vec![false; schema.columns.len()]);
        for a in asgs {
            let ast::AssignmentTarget::ColumnName(obj) = &a.target
            else { return Err(unsup("tuple assignment")) };
            let cn = object_name_last(obj);
            let ci = schema.column_index(&cn).ok_or(DbError::ColumnNotFound(cn))?;
            let col = &schema.columns[ci];
            go!(bail col.generated.is_some() => sem(format!(
                "The value specified for generated column '{}' in table '{}' is not allowed",
                col.name, schema.name)));
            set[ci] = true;
            nr[ci] = cast_column(&eval_expr(&a.value, old_r, &sc)?, col)?;
        }
        if nr != *old_r {
            let now = chrono::Utc::now().timestamp_micros();
            go!(for (i, c) in schema.columns.iter().enumerate() => go!(do !set[i] =>
                go!(do let Some(p) = c.on_update_precision =>
                    nr[i] = D::Timestamp(now - now % 10_i64.pow(6 - u32::from(p))))));
        }
        rio::populate_generated_columns(schema, &mut nr)?;
        validate_row(schema, &nr)?;
        go!(bail pk_lk(schema, &nr) != *old_lk =>
            unsup("updating PK/partition key requires DELETE + INSERT"));
        Ok(nr)
    };
    if let Some(asgs) = assigns && cands.len() > 1 && schema.indexes.iter().any(|i| i.is_unique) {
        let mut staged = Vec::with_capacity(cands.len());
        for (i, (old_lk, old_r)) in cands.into_iter().enumerate() {
            b.tick(i)?;
            let new_r = build_new(&old_lk, &old_r, asgs)?;
            b.charge_mem(approx_row_bytes(&new_r))?;
            staged.push((old_lk, old_r, new_r));
        }
        for (i, (old_lk, old_r, new_r)) in staged.iter().enumerate() {
            b.tick(i)?;
            let raw = encode_row_inline(new_r);
            b.charge_mem(raw.len() as u64 + 64)?;
            muts.push(work.stage(old_lk.clone(), Some(raw)));
            ctx.idx_muts(&mut work, [Some(old_r), None], &mut muts).await?;
        }
        for (i, (_, old_r, new_r)) in staged.into_iter().enumerate() {
            b.tick(i)?;
            ctx.idx_muts(&mut work, [None, Some(&new_r)], &mut muts).await?;
            deltas.extend(track_g.then_some((Some(old_r), Some(new_r))));
        }
    } else {
        for (i, (old_lk, old_r)) in cands.into_iter().enumerate() {
            b.tick(i)?;
            let new_r = assigns.map(|asgs| build_new(&old_lk, &old_r, asgs)).transpose()?;
            let raw = new_r.as_deref().map(encode_row_inline);
            b.charge_mem(raw.as_ref().map_or(0, |r| r.len() as u64) + 64)?;
            muts.push(work.stage(old_lk, raw));
            ctx.idx_muts(&mut work, [Some(&old_r), new_r.as_ref()], &mut muts).await?;
            deltas.extend(track_g.then_some((Some(old_r), new_r)));
        }
    }
    let delta = work.into_delta();
    ov.extend(delta);
    Ok((ExecOut::affected(aff, None, start_ts), muts, deltas))
}
pub async fn cell_execute_select_with_overlay(engine: &Arc<dyn Engine>, schema: &Schema,
    tid: TenantId, sql: &str, params: &[D], read_ts: u64,
    ov: &HashMap<Bytes, Option<Bytes>>) -> DbResult<ExecOut> {
    select_with_keys(engine, schema, tid, sql, params, read_ts, ov, None).await }
#[allow(clippy::too_many_arguments)]
pub async fn select_with_keys(engine: &Arc<dyn Engine>, schema: &Schema, tid: TenantId,
    sql: &str, params: &[D], read_ts: u64, ov: &HashMap<Bytes, Option<Bytes>>,
    hints: Option<Vec<Bytes>>) -> DbResult<ExecOut> {
    let ctx = CellCtx::new(engine, schema, tid, read_ts);
    if hints.is_none() && let Some((fast, _, lk)) = ctx.fast_pk(sql, params)
        && let PointOp::Select { proj: Some(proj), limit, offset } = &fast.op
        && let Some(idxs) = proj.iter().try_fold(Vec::new(), |mut a, p| {
            match p { None => a.extend(schema.visible_columns().into_iter().map(|(i, _)| i)),
                Some(cn) => a.push(schema.column_index(cn)?) }
            Some(a)
        })
    {
        let cols: Vec<_> = idxs.iter().map(|&i| &schema.columns[i])
            .map(|c| meta(c.name.clone(), c.data_type.to_string())).collect();
        let mut rows = Vec::new();
        if *offset == 0 && limit.is_none_or(|l| l > 0) && let Some(raw) = ctx.get(ov, &lk).await? {
            let r = decode_row_inline(schema, &raw)?;
            rows.push(idxs.iter().map(|&i| r.get(i).cloned().unwrap_or(D::Null)).collect());
        }
        return Ok(rows_out(cols, rows, read_ts));
    }
    let mut b = CellBudget::new();
    let (sel, order_by, (lim, off)) = parse_select(sql, params)?;
    let alias = sel.from.first().and_then(|t| tf_alias(&t.relation));
    let (sc, (cols, idxs)) = (table_scope(schema, alias.as_deref()), col_metas(schema, true));
    let rel_name = alias.as_deref().unwrap_or(&schema.name);
    let cap = sel.distinct.is_none().then(|| lim.map(|l| l.saturating_add(off))).flatten();
    // STOR-P1-3: guard integer top-k against generated columns and default_expr_sql.
    if hints.is_none() && ov.is_empty() && sel.selection.is_none()
        && let Some(k @ 1..=65536) = cap
        && let Some(ast::OrderByKind::Expressions(ord)) = order_by.as_ref().map(|o| &o.kind)
        && let [o] = ord.as_slice() && let E::Identifier(name) = &o.expr
        && let Some(ci) = schema.column_index(&name.value)
        && schema.columns[ci].generated.is_none() && schema.columns[ci].default_expr_sql.is_none()
        && matches!(schema.columns[ci].data_type, DT::Int | DT::BigInt)
    {
        let desc = matches!(o.options.sort, Some(ast::OrderBySort::Desc));
        go!(ret let Some(rows) = ctx.top_k(ci, k, desc, o.options.nulls_first.unwrap_or(!desc), &mut b).await? =>
            project(&[(rel_name, &cols, &idxs)], &sel, &sc, rows, read_ts, &mut b).map(|(o, _)| o));
    }
    let got = ctx.collect(sel.selection.as_ref(), &sc, ov,
        (order_by.is_none().then_some(cap).flatten(), hints), &mut b).await?;
    let mut rows: Vec<Row> = got.into_iter().map(|(_, r)| r).collect();
    if let Some(ast::OrderByKind::Expressions(oes)) = order_by.as_ref().map(|o| &o.kind) {
        let mut kd = Vec::with_capacity(rows.len());
        for (i, r) in rows.into_iter().enumerate() {
            b.tick(i)?;
            let ks: Vec<_> = oes.iter().map(|o| eval_expr(&o.expr, &r, &sc)).collect::<DbResult<_>>()?;
            b.charge_mem(approx_row_bytes(&ks))?;
            kd.push((ks, r));
        }
        let ord: Vec<_> = oes.iter().enumerate().map(|(i, o)| (i,
            matches!(o.options.sort, Some(ast::OrderBySort::Desc)), o.options.nulls_first)).collect();
        let cs: Vec<_> = oes.iter().map(|o| expr_collation(&o.expr, &sc)).collect();
        let cmp = |a: &(Row, Row), b: &(Row, Row)| cmp_keys(&a.0, &b.0, &ord, &cs);
        if let Some(k) = cap && k < kd.len() {
            kd.select_nth_unstable_by(k, cmp);
            kd.truncate(k);
        }
        kd.sort_by(cmp);
        rows = kd.into_iter().map(|(_, r)| r).collect();
    }
    rows.truncate(cap.unwrap_or(usize::MAX));
    project(&[(rel_name, &cols, &idxs)], &sel, &sc, rows, read_ts, &mut b).map(|(o, _)| o)
}
#[allow(clippy::too_many_arguments)]
pub fn execute_hash_join(left: &Schema, right: Option<&Schema>, la: &str, lc: &[CM],
    l_rows: &[Row], l_ki: usize, ra: &str, rc: &[CM], r_rows: &[Row], r_ki: usize, is_left: bool,
    sql: &str, params: &[D], lsn: Lsn) -> DbResult<ExecOut> {
    execute_hash_join_collated(left, right, la, lc, l_rows, l_ki, ra, rc, r_rows, r_ki, is_left,
        sql, params, lsn).map(|(o, _)| o)
}
#[allow(clippy::too_many_arguments)]
pub fn execute_hash_join_collated(left: &Schema, right: Option<&Schema>, la: &str, lc: &[CM],
    l_rows: &[Row], l_ki: usize, ra: &str, rc: &[CM], r_rows: &[Row], r_ki: usize, is_left: bool,
    sql: &str, params: &[D], lsn: Lsn) -> DbResult<(ExecOut, Vec<C>)> {
    execute_hash_join_inner(left, right, la, lc, l_rows, l_ki, ra, rc, r_rows, r_ki, is_left,
        sql, params, lsn, &mut CellBudget::new())
}
#[allow(clippy::too_many_arguments)]
fn execute_hash_join_inner(left: &Schema, right: Option<&Schema>, la: &str, lc: &[CM],
    l_rows: &[Row], l_ki: usize, ra: &str, rc: &[CM], r_rows: &[Row], r_ki: usize, is_left: bool,
    sql: &str, params: &[D], lsn: Lsn, b: &mut CellBudget) -> DbResult<(ExecOut, Vec<C>)> {
    let col_of = |s: &Schema, cs: &[CM], i: usize| cs.get(i).and_then(|c| s.column_index(&c.name))
        .or(Some(i)).and_then(|ci| s.columns.get(ci)).map_or(C::Utf8mb4Bin, |c| c.collation);
    let col = col_of(left, lc, l_ki);
    let kc = right.map_or(col, |s| combine_collation(col, col_of(s, rc, r_ki)));
    let is_sp = |d: &D| matches!(d, D::Jsonb(_)) || (kc.normalizes_keys() && matches!(d, D::Bytes(_)));
    let slow = r_rows.iter().any(|r| r.get(r_ki).is_some_and(is_sp))
        || l_rows.iter().any(|r| r.get(l_ki).is_some_and(is_sp));
    let mut ht: HashMap<EqKey, Vec<&Row>> = HashMap::with_capacity(go!(iff slow => 0, r_rows.len()));
    for (i, rr) in r_rows.iter().enumerate().take(go!(iff slow => 0, r_rows.len())) {
        b.tick(i)?;
        if let Some(k) = rr.get(r_ki).filter(|d| !d.is_null()) {
            let ek = EqKey::from_datum(k, kc);
            let add = if ht.contains_key(&ek) { 8 } else { approx_row_bytes(std::slice::from_ref(k)) + 48 };
            b.charge_mem(add)?;
            ht.entry(ek).or_default().push(rr);
        }
    }
    let (null_r, mut joined) = (vec![D::Null; rc.len()], Vec::new());
    for (i, lr) in l_rows.iter().enumerate() {
        b.tick(i)?;
        let (k, mut sm) = (lr.get(l_ki).filter(|d| !d.is_null()), Vec::new());
        if slow && let Some(lk) = k {
            for (j, rr) in r_rows.iter().enumerate() {
                b.tick(j)?;
                go!(do rr.get(r_ki).is_some_and(|rk| !rk.is_null() && cmp_datum_collation(lk, rk, kc) == Ordering::Equal) => sm.push(rr));
            }
        }
        let ms = if slow { (!sm.is_empty()).then_some(sm.as_slice()) } else { k.and_then(|d| ht.get(&EqKey::from_datum(d, kc)).map(Vec::as_slice)) };
        if let Some(ms) = ms {
            for rr in ms { let row = [lr.as_slice(), rr.as_slice()].concat(); b.charge_row(&row)?; joined.push(row); }
        } else if is_left {
            let row = [lr.as_slice(), &null_r].concat(); b.charge_row(&row)?; joined.push(row);
        }
    }
    let sn: Vec<_> = lc.iter().map(|c| (Some(la.into()), c.name.clone()))
        .chain(rc.iter().map(|c| (Some(ra.into()), c.name.clone()))).collect();
    let mut sc = RowScope::from_qualified(&sn);
    go!(for (i, b) in sc.bindings.iter_mut().take(lc.len()).enumerate() =>
        b.collation = col_of(left, lc, i));
    if let Some(rs) = right {
        go!(for (i, b) in sc.bindings.iter_mut().skip(lc.len()).enumerate() =>
            b.collation = col_of(rs, rc, i));
    }
    let (sel, _, _) = parse_select(sql, params)?;
    if let Some(we) = &sel.selection {
        let mut f = Vec::with_capacity(joined.len());
        for (i, r) in joined.into_iter().enumerate() {
            b.tick(i)?;
            if eval_predicate(we, &r, &sc)? { f.push(r); }
        }
        joined = f;
    }
    if dp::query_has_agg(&sel) {
        let no_g = matches!(sel.group_by, ast::GroupByExpr::Expressions(ref v, _) if v.is_empty());
        go!(bail sel.having.is_some() || !no_g => unsup("grouped distributed JOIN"));
        let (mut cols, mut colls, mut row) = (Vec::new(), Vec::new(), Vec::new());
        for it in &sel.projection {
            let (e, name) = match it {
                SelectItem::UnnamedExpr(e) => (e, e.to_string()),
                SelectItem::ExprWithAlias { expr, alias } => (expr, ident_name(alias)),
                _ => return Err(unsup("invalid JOIN aggregate")),
            };
            let E::Function(f) = e else { return Err(unsup("JOIN aggregate expression")) };
            let op = dp::parse_agg_op(f).ok_or_else(|| unsup("JOIN aggregate function"))?;
            let (mut st, mut cc) = (PartialAggState::empty_for(&op), C::Utf8mb4Bin);
            match &op {
                Ao::CountStar => st = PartialAggState::Count(joined.len() as u64),
                Ao::CountExpr { expr_sql: es, distinct }
                | Ao::Sum { expr_sql: es, distinct }
                | Ao::Avg { expr_sql: es, distinct } => {
                    let ae = parse_single_expr(es)?;
                    cc = expr_collation(&ae, &sc);
                    let mut seen = distinct.then(HashSet::new);
                    for (i, r) in joined.iter().enumerate() {
                        b.tick(i)?;
                        let mut v = eval_expr(&ae, r, &sc)?;
                        if matches!(&op, Ao::Sum { .. } | Ao::Avg { .. }) && let Some(u) = crate::partial_agg::unwrap_json_ref(&v) { v = u; }
                        go!(cont v.is_null());
                        if let Some(s) = seen.as_mut() {
                            go!(cont !s.insert(EqKey::from_datum(&v, cc)));
                            go!(bail s.len() > MAX_DIST_DISTINCT => DbError::QueryLimitExceeded(
                                format!("distributed DISTINCT limit exceeded ({MAX_DIST_DISTINCT})")
                            ));
                            b.charge_mem(approx_row_bytes(std::slice::from_ref(&v)) + 48)?;
                        }
                        st.feed_collated(&v, cc)?;
                    }
                }
                Ao::Min { expr_sql: es } | Ao::Max { expr_sql: es } => {
                    let ae = parse_single_expr(es)?;
                    cc = expr_collation(&ae, &sc);
                    for (i, r) in joined.iter().enumerate() {
                        b.tick(i)?;
                        st.feed_collated(&eval_expr(&ae, r, &sc)?, cc)?;
                    }
                }
            }
            cols.push(meta(name, "ANY"));
            colls.push(expr_collation(e, &sc));
            row.push(st.finalize_collated(&op, cc));
        }
        return Ok((rows_out(cols, vec![row], lsn), colls));
    }
    let li: Vec<_> = (0..lc.len()).collect();
    let ri: Vec<_> = (lc.len()..lc.len() + rc.len()).collect();
    project(&[(la, lc, &li), (ra, rc, &ri)], &sel, &sc, joined, lsn, b)
}
pub async fn cell_execute_colocated_join(e: &Arc<dyn Engine>, ls: &Schema, rs: &Schema,
    tid: TenantId, sql: &str, ps: &[D], ts: u64) -> DbResult<ExecOut> {
    use ast::{JoinConstraint::On, JoinOperator::*};
    let mut b = CellBudget::new();
    let (sel, _, _) = parse_select(sql, ps)?;
    let al = |tf: &ast::TableFactor, d: &str| match tf {
        ast::TableFactor::Table { alias: Some(a), .. } => ident_name(&a.name), _ => d.into(),
    };
    let join = sel.from[0].joins.first().ok_or_else(|| sem("missing JOIN"))?;
    let (la, ra) = (al(&sel.from[0].relation, &ls.name), al(&join.relation, &rs.name));
    let (left, on) = match &join.join_operator {
        Inner(On(x)) | Join(On(x)) => (false, x), Left(On(x)) | LeftOuter(On(x)) => (true, x),
        _ => return Err(unsup("JOIN requires ON")),
    };
    let (ln, rn) = dp::extract_equi_join_cols(on, &la, &ra)
        .ok_or_else(|| unsup("JOIN requires table-qualified equi-join"))?;
    let lk = ls.column_index(&ln).ok_or(DbError::ColumnNotFound(ln))?;
    let rk = rs.column_index(&rn).ok_or(DbError::ColumnNotFound(rn))?;
    let lr = scan_rows_budgeted(e, ls, tid, ts, &mut b).await?;
    let rr = scan_rows_budgeted(e, rs, tid, ts, &mut b).await?;
    let (lc, rc) = (col_metas(ls, false).0, col_metas(rs, false).0);
    execute_hash_join_inner(ls, Some(rs), &la, &lc, &lr, lk, &ra, &rc, &rr, rk, left, sql, ps, ts, &mut b)
        .map(|(o, _)| o)
}
async fn scan_rows_budgeted(engine: &Arc<dyn Engine>, schema: &Schema, tid: TenantId,
    read_ts: u64, b: &mut CellBudget) -> DbResult<Vec<Row>> {
    let mut rows = Vec::new();
    CellCtx::new(engine, schema, tid, read_ts).visit_rows(|_, raw| {
        let r = decode_row_inline(schema, raw)?;
        b.charge_row(&r)?;
        rows.push(r);
        Ok(true)
    }).await?;
    Ok(rows)
}
pub async fn scan_all_partition_rows(engine: &Arc<dyn Engine>, schema: &Schema, tid: TenantId,
    read_ts: u64) -> DbResult<Vec<Row>> {
    scan_rows_budgeted(engine, schema, tid, read_ts, &mut CellBudget::new()).await
}
pub async fn scan_index_owners(engine: &Arc<dyn Engine>, schema: &Schema, tid: TenantId,
    pfx: &[u8], n: usize, uniq: bool, read_ts: u64) -> DbResult<Vec<Row>> {
    let (perc, mut rows, mut b) = (PercolatorStorage::new(engine.clone()), Vec::new(), CellBudget::new());
    let mut push = |raw: &Bytes| -> DbResult<bool> {
        b.tick(rows.len())?;
        let r = decode_row_inline(schema, raw)?;
        let Some(D::Bytes(pk)) = r.get(n) else { return Err(DbError::Corruption("missing index owner".into())); };
        let row = vec![D::Bytes(pk.clone())];
        b.charge_row(&row)?;
        rows.push(row);
        Ok(true)
    };
    if uniq { if let Some(raw) = perc.mvcc_get(tid, schema.table_id, pfx, read_ts).await? { push(&raw)?; } }
    else {
        let (lo, hi) = logical_bounds(tid, schema.table_id, pfx)?;
        perc.mvcc_visit_puts(tid, schema.table_id, &lo, &hi, read_ts, |_, r| push(r)).await?;
    }
    Ok(rows)
}
fn project(t: &[ProjTbl<'_>], s: &Select, sc: &RowScope, rs: Vec<Row>, lsn: Lsn, b: &mut CellBudget)
    -> DbResult<(ExecOut, Vec<C>)> {
    let (mut cols, mut colls, mut steps) = (Vec::new(), Vec::new(), Vec::new());
    for it in &s.projection {
        match it {
            SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _) => {
                let qn = match it {
                    SelectItem::QualifiedWildcard(ast::SelectItemQualifiedWildcardKind::ObjectName(o), _) => Some(object_name_last(o)),
                    SelectItem::QualifiedWildcard(q, _) => Some(q.to_string().trim_end_matches(".*").trim_matches(['`', '"']).into()),
                    _ => None,
                };
                for &(al, cs, is) in t {
                    go!(cont !qn.as_deref().is_none_or(|q| al.eq_ignore_ascii_case(q)));
                    cols.extend(cs.iter().cloned());
                    colls.extend(is.iter().map(|&i| sc.bindings.get(i).map_or(C::Utf8mb4Bin, |b| b.collation)));
                    steps.extend(is.iter().map(|&i| Ok(i)));
                }
            }
            SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => {
                let nm = match it {
                    SelectItem::ExprWithAlias { alias, .. } => ident_name(alias),
                    _ => dp::col_id_bare(e).unwrap_or_else(|| e.to_string()),
                };
                cols.push(meta(nm, "ANY"));
                colls.push(expr_collation(e, sc));
                steps.push(Err(e));
            }
            _ => return Err(unsup("unsupported projection item")),
        }
    }
    let mut out = Vec::with_capacity(rs.len());
    for (i, r) in rs.into_iter().enumerate() {
        b.tick(i)?;
        let pr: Row = steps.iter().map(|x| match x {
            Ok(idx) => Ok(r.get(*idx).cloned().unwrap_or(D::Null)),
            Err(e) => eval_expr(e, &r, sc),
        }).collect::<DbResult<_>>()?;
        b.charge_mem(approx_row_bytes(&pr))?;
        out.push(pr);
    }
    Ok((rows_out(cols, out, lsn), colls))
}
}
