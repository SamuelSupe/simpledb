use crate::executor::{ExecCtx, classify_functional_or_mv_index};
use crate::{expr::*, parser::parse_sql};
use bytes::{Bytes, BytesMut};
use dashmap::DashMap;
use rust_decimal::prelude::ToPrimitive;
use simpledb_catalog::{ColumnDef as Col, IndexDef as Idx, IndexKind as IK, IndexState as IS};
use simpledb_catalog::{InvertedIndexOptions as InvOpts, TableSchema as Schema};
use simpledb_common::codec::{BlobRef, StoredCell as Cell, *};
use simpledb_common::jsonb::{CanonicalJsonVal as JV, Jsonb, JsonbRef};
use simpledb_common::{Collation as C, DataType as DT, Datum as D, types::CanonicalNum, *};
use simpledb_txn::{LockMode, Transaction as Tx};
use sqlparser::ast::{CreateIndex as CreateIdx, Expr as E, IndexOption, SelectItem, SetExpr};
use sqlparser::ast::{Statement, visit_expressions};
use std::collections::{BTreeSet, HashSet, VecDeque};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::{cell::RefCell, cmp::Ordering::Equal, ops::ControlFlow::*, sync::{Arc, OnceLock}};
type DecRow = (Row, Vec<(usize, BlobRef)>);
#[derive(Clone, Copy)]
struct IndexRowChange<'a> {
    old: Option<&'a Row>,
    new: Option<&'a Row>,
    baseline: Option<Lsn>,
}
type RdCtx<'a> = (&'a ExecCtx<'a>, Option<&'a Tx>, &'a Schema, &'a [u8]);
macro_rules! go {
    (bail $c:expr => $e:expr) => { if $c { return Err($e); } }; (ret let $p:pat = $e:expr => $v:expr) => { if let $p = $e { return $v; } };
    (ret $c:expr => $v:expr) => { if $c { return $v; } }; (cont $c:expr) => { if $c { continue; } };
    (do let $p:pat = $e:expr => $s:expr) => { if let $p = $e { $s; } }; (do $c:expr => $s:expr) => { if $c { $s; } };
    (for $p:pat in $it:expr => $s:expr) => { for $p in $it { $s; } }; (some $e:expr => $d:expr) => { match $e { Some(v) => v, None => $d } };
    (iff $c:expr => $t:expr, $f:expr) => { if $c { $t } else { $f } };
}
macro_rules! fns {
    () => {}; ($v:vis fn $n:ident($($p:tt)*) -> $r:ty => $b:block; $($t:tt)*) => { $v fn $n($($p)*) -> $r $b fns!($($t)*); };
    ($v:vis async fn $n:ident($($p:tt)*) -> $r:ty => $b:block; $($t:tt)*) => { $v async fn $n($($p)*) -> $r $b fns!($($t)*); };
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlobReadMode { Snapshot, Latest, At(Lsn) }
use self::BlobReadMode as BRM;
impl From<bool> for BlobReadMode { fn from(cur: bool) -> Self { if cur { Self::Latest } else { Self::Snapshot } } }
static EXPR_PARSE_CACHE: OnceLock<DashMap<String, Arc<E>>> = OnceLock::new();
enum FastGenExpr {
    Ast(Arc<E>),
    JsonExtractUnquote {
        src_col: usize,
        path: Arc<simpledb_common::jsonb::JsonPath>,
        fallback: Arc<E>,
    },
}
struct CompiledEval(RowScope, Vec<(usize, bool, FastGenExpr)>);

fn compile_fast_gen_expr(expr: Arc<E>, scope: &RowScope) -> FastGenExpr {
    fn strip_nested(mut e: &E) -> &E {
        while let E::Nested(inner) = e {
            e = inner;
        }
        e
    }
    fn extract_str_lit(e: &E) -> Option<&str> {
        match strip_nested(e) {
            E::Value(v) => match &v.value {
                sqlparser::ast::Value::SingleQuotedString(s) => Some(s.as_str()),
                _ => None,
            },
            _ => None,
        }
    }
    let resolve_json_unquote_extract = |root: &E| -> Option<(usize, Arc<simpledb_common::jsonb::JsonPath>)> {
        match strip_nested(root) {
            E::BinaryOp { left, op: sqlparser::ast::BinaryOperator::LongArrow, right } => {
                let ci = try_resolve_col(strip_nested(left), scope)?;
                let ps = extract_str_lit(right)?;
                let path = get_compiled_json_path(ps).ok()?;
                (!path.has_wildcard).then_some((ci, path))
            }
            E::Function(f) if object_name_last(&f.name).eq_ignore_ascii_case("JSON_UNQUOTE") => {
                let args = fn_arg_exprs(&f.args);
                if args.len() != 1 {
                    return None;
                }
                if let E::Function(inner) = strip_nested(args[0])
                    && object_name_last(&inner.name).eq_ignore_ascii_case("JSON_EXTRACT")
                {
                    let iargs = fn_arg_exprs(&inner.args);
                    if iargs.len() != 2 {
                        return None;
                    }
                    let ci = try_resolve_col(strip_nested(iargs[0]), scope)?;
                    let ps = extract_str_lit(iargs[1])?;
                    let path = get_compiled_json_path(ps).ok()?;
                    return (!path.has_wildcard).then_some((ci, path));
                }
                None
            }
            _ => None,
        }
    };
    if let Some((src_col, path)) = resolve_json_unquote_extract(&expr) {
        FastGenExpr::JsonExtractUnquote { src_col, path, fallback: expr }
    } else {
        FastGenExpr::Ast(expr)
    }
}
fns! {
fn sem(m: impl Into<String>) -> DbError => { DbError::SemanticError(m.into()) };
async fn tx_pb(c: &ExecCtx<'_>, t: &mut Tx, k: Bytes, v: Bytes, b: Option<Lsn>) -> DbResult<()> => { t.put_with_baseline(c.engine, c.scoped, c.lock_mgr, k, v, b).await };
async fn tx_db(c: &ExecCtx<'_>, t: &mut Tx, k: Bytes, b: Option<Lsn>) -> DbResult<()> => { t.delete_with_baseline(c.engine, c.scoped, c.lock_mgr, k, b).await };
async fn tx_l(c: &ExecCtx<'_>, t: &mut Tx, k: Bytes) -> DbResult<Option<Bytes>> =>
    { t.lock_and_get_latest(c.engine, c.scoped, c.lock_mgr, k, LockMode::Exclusive).await };
fn col_mask(s: &Schema, n: Option<&HashSet<u16>>) -> Option<Vec<bool>> =>
    { n.map(|ids| s.columns.iter().map(|c| ids.contains(&c.col_id)).collect()) };
pub fn table_scope(s: &Schema, a: Option<&str>) -> RowScope => {
    let cs: Vec<_> = s.columns.iter().map(|c| (c.name.clone(), c.collation)).collect();
    RowScope::from_names_with_collations(Some(a.unwrap_or(&s.name).into()), &cs)
};
pub fn encode_table_pk_suffix(s: &Schema, r: &[D]) -> Bytes => {
    let f = |&i: &usize| normalize_datum_for_collation(&r[i], s.columns[i].collation);
    encode_pk_suffix(&s.pk_col_indices().iter().map(f).collect::<Vec<_>>())
};
pub fn populate_generated_columns(s: &Schema, r: &mut Row) -> DbResult<()> => { eval_gen_cols(s, r, false, None) };
pub fn parse_inverted_index_options(opts: &[IndexOption]) -> DbResult<InvOpts> => {
    let Some(r) = opts.iter().find_map(|o| match o {
        IndexOption::Comment(c) => c.strip_prefix("smdb_inv:"), _ => None,
    }) else { return Ok(InvOpts::default()) }; serde_json::from_str(r).map_err(|e| sem(format!("invalid inverted index options: {e}")))
};
pub(crate) fn extract_col_and_prefix(cols: &[Col], e: &E) -> Option<(String, Option<u32>)> => { match e {
    E::Identifier(id) => Some((ident_name(id), None)),
    E::Function(f) => {
        let cn = object_name_last(&f.name);
        if cols.iter().any(|c| c.name.eq_ignore_ascii_case(&cn))
            && let [E::Value(v)] = fn_arg_exprs(&f.args).as_slice()
            && let sqlparser::ast::Value::Number(n, _) = &v.value
            && let Ok(len) = n.parse::<u32>() && len > 0
        { Some((cn, Some(len))) } else { None }
    }
    _ => None,
} };
pub fn build_index_def(s: &Schema, ci: &CreateIdx, inv: bool, st: IS) -> DbResult<Idx> => {
    let id = s.next_index_id; let name = ci.name.as_ref().map_or_else(|| format!("idx_{id}"), object_name_last);
    let u = ci.using.as_ref().map(|u| u.to_string().to_ascii_uppercase()).unwrap_or_default();
    let is_inv = inv || u.contains("INVERTED") || u.contains("GIN");
    let single_non_col = !is_inv && ci.columns.len() == 1 && extract_col_and_prefix(&s.columns, &ci.columns[0].column.expr).is_none();
    let (kind, columns, col_desc, prefix_lens) = if single_non_col {
        let c = &ci.columns[0];
        let (k, cs) = classify_functional_or_mv_index(match &c.column.expr { E::Nested(i) => i, o => o })?;
        (k, cs, Vec::new(), Vec::new())
    } else {
        let mut cols = Vec::with_capacity(ci.columns.len());
        let mut descs = Vec::with_capacity(ci.columns.len());
        let mut pfxs = Vec::with_capacity(ci.columns.len());
        for c in &ci.columns {
            let (cn, plen) = extract_col_and_prefix(&s.columns, &c.column.expr)
                .unwrap_or_else(|| (c.column.expr.to_string().trim_matches('`').into(), None));
            cols.push(cn);
            descs.push(matches!(c.column.options.sort, Some(sqlparser::ast::OrderBySort::Desc)));
            pfxs.push(plen);
        }
        for (i, c) in cols.iter().enumerate() {
            go!(bail s.column_index(c).is_none() => DbError::ColumnNotFound(c.clone()));
            go!(bail cols[..i].iter().any(|p| p.eq_ignore_ascii_case(c)) => sem(format!("duplicate column '{c}' in index '{name}'")));
        }
        if is_inv {
            let m1 = "inverted index must reference a single JSON column"; go!(bail cols.len() != 1 => DbError::Unsupported(m1.into()));
            let (c0, dt) = (&cols[0], &s.columns[s.column_index(&cols[0]).unwrap()].data_type);
            let m2 = format!("inverted index requires a JSON column, got {dt} for '{c0}'"); go!(bail *dt != DT::Json => sem(m2));
        }
        let col_desc = if descs.iter().any(|&b| b) { descs } else { Vec::new() };
        let prefix_lens = if pfxs.iter().any(Option::is_some) { pfxs } else { Vec::new() };
        (go!(iff is_inv => IK::Inverted(InvOpts::default()), IK::BTree), cols, col_desc, prefix_lens)
    }; let no_u = ci.unique && matches!(kind, IK::Inverted(_) | IK::MultiValued { .. });
    let um = "UNIQUE is not supported on inverted or multi-valued indexes"; go!(bail no_u => DbError::Unsupported(um.into()));
    Ok(Idx { index_id: id, name, columns, is_unique: ci.unique, is_global: false, kind, state: st, col_desc, prefix_lens, visible: true })
};
pub async fn decode_row_from_cells(c: &ExecCtx<'_>, tx: Option<&Tx>, s: &Schema, epk: &[u8],
    cs: &[Cell], need: Option<&HashSet<u16>>, mode: impl Into<BlobReadMode>) -> DbResult<Row> => {
    let (mut row, mut bs) = (vec![D::Null; s.columns.len()], Vec::new()); let ok = |id| need.is_none_or(|n| n.contains(&id));
    for (i, x) in cs.iter().take(s.columns.len()).enumerate() {
        go!(do let Cell::Inline(d) = x => row[i] = d.clone()); go!(do let Cell::BlobRef(r) = x => go!(do ok(r.col_id) => bs.push((i, r.clone()))));
    }
    finish_row((c, tx, s, epk), (row, bs), col_mask(s, need).as_deref(), mode.into()).await
};
pub async fn decode_row_with_mask(c: &ExecCtx<'_>, tx: Option<&Tx>, s: &Schema, epk: &[u8],
    raw: &Bytes, m: &[bool], mode: impl Into<BlobReadMode>) -> DbResult<Row> => {
    let dr = decode_row_datums(raw, s.columns.len(), Some(m))?; finish_row((c, tx, s, epk), dr, Some(m), mode.into()).await
};
pub async fn decode_row_with_pruning(c: &ExecCtx<'_>, tx: Option<&Tx>, s: &Schema, epk: &[u8],
    raw: &Bytes, need: Option<&HashSet<u16>>, mode: impl Into<BlobReadMode>) -> DbResult<Row> => {
    let mask = col_mask(s, need); let dr = decode_row_datums(raw, s.columns.len(), mask.as_deref())?;
    finish_row((c, tx, s, epk), dr, mask.as_deref(), mode.into()).await
};
// BUG-36: ON DUPLICATE KEY UPDATE checks Ready | WriteOnly; REPLACE INTO checks Ready only.
pub async fn find_unique_conflict_pk(c: &ExecCtx<'_>, tx: &mut Tx, s: &Schema, r: &Row)
    -> DbResult<Option<Bytes>> => { Ok(conflicts(c, tx, s, r, true).await?.into_iter().next()) };
pub async fn find_all_unique_conflict_pks(c: &ExecCtx<'_>, tx: &mut Tx, s: &Schema, r: &Row)
    -> DbResult<Vec<Bytes>> => { conflicts(c, tx, s, r, false).await };
async fn conflicts(c: &ExecCtx<'_>, t: &mut Tx, s: &Schema, r: &Row, w: bool) -> DbResult<Vec<Bytes>> => {
    let (tid, mut out) = (c.scoped.tenant_id(), Vec::new()); for idx in &s.indexes {
        let ok = (idx.state == IS::Ready || (w && idx.state == IS::WriteOnly))
            && idx.is_unique && matches!(idx.kind, IK::BTree | IK::Functional { .. });
        go!(cont !ok); let (vals, _) = eval_idx(s, idx, r)?;
        go!(cont vals.iter().any(D::is_null)); let k = encode_index_key_ordered(tid, s.table_id, idx.index_id, &vals, &idx.col_desc, None);
        let ex = go!(some tx_l(c, t, k).await? => continue); go!(do !out.contains(&ex) => out.push(ex));
    }
    Ok(out)
};
pub async fn apply_row_update(c: &ExecCtx<'_>, tx: &mut Tx, s: &Schema, old_epk: &[u8],
    old_r: &Row, old_c: &[Cell], new_r: &Row) -> DbResult<i64> => {
    let new_epk = encode_table_pk_suffix(s, new_r); if new_epk.as_ref() != old_epk {
        let rk = encode_row_key_from_pk_bytes(c.tenant.tenant_id, s.table_id, &new_epk);
        go!(bail tx_l(c, tx, rk).await?.is_some() => DbError::DuplicateKey("PRIMARY".into())); delete_row_and_indexes(c, tx, s, old_r, old_c).await?;
        return write_row_and_indexes_with_epk(c, tx, s, new_r, None, Some(&new_epk)).await;
    }
    write_row_and_indexes_with_epk(c, tx, s, new_r, Some((old_r, old_c)), Some(old_epk)).await
};
pub async fn write_row_and_indexes_with_epk(c: &ExecCtx<'_>, tx: &mut Tx, s: &Schema, r: &Row,
    old: Option<(&Row, &[Cell])>, pre: Option<&[u8]>) -> DbResult<i64> => {
    let (tid, tbl) = (c.scoped.tenant_id(), s.table_id); let owned = pre.is_none().then(|| encode_table_pk_suffix(s, r));
    let epk: &[u8] = pre.unwrap_or_else(|| owned.as_deref().unwrap()); let bkey = |cid| encode_blob_key(tid, tbl, epk, cid);
    let row_key = encode_row_key_from_pk_bytes(tid, tbl, epk);
    let row_base = old.and_then(|_| tx.explicit_lock_ts(&row_key));
    let can_inline_fast = r.len() == s.columns.len()
        && !s.columns.iter().any(|col| col.generated.as_ref().is_some_and(|g| !g.stored))
        && !r.iter().any(|d| matches!(d, D::Jsonb(jb) if jb.len() > s.blob_inline_threshold_bytes))
        && !old.is_some_and(|(_, oc)| oc.iter().any(|c| matches!(c, Cell::BlobRef(_))));
    let (mut delta, pay) = if can_inline_fast {
        let change = IndexRowChange { old: old.map(|x| x.0), new: Some(r), baseline: row_base };
        go!(for idx in &s.indexes => maintain_index_entry_with_baseline(c, tx, s, idx, epk, change).await?);
        (0i64, simpledb_common::codec::try_encode_row_inline_ref(r)?)
    } else {
        let (mut delta, mut cells) = (0i64, Vec::with_capacity(s.columns.len()));
        for (i, col) in s.columns.iter().enumerate() {
            match (col.generated.as_ref().is_some_and(|g| !g.stored), &r[i]) {
                (true, _) => cells.push(Cell::Inline(D::Null)), (false, D::Jsonb(jb)) if jb.len() > s.blob_inline_threshold_bytes => {
                    let (col_id, byte_len) = (col.col_id, jb.len() as u32); let nr = BlobRef { col_id, byte_len, fingerprint: jb.fingerprint() };
                    let same = old.is_some_and(|(or, oc)|
                        matches!(oc.get(i), Some(Cell::BlobRef(x)) if x == &nr) && matches!(&or[i], D::Jsonb(oj) if oj.as_bytes() == jb.as_bytes()));
                    if !same { delta += jb.len() as i64; tx_pb(c, tx, bkey(col_id), jb.as_bytes().clone(), row_base).await?; }
                    cells.push(Cell::BlobRef(nr));
                }
                (false, val) => {
                    if let Some((_, oc)) = old && let Some(Cell::BlobRef(x)) = oc.get(i) {
                        delta -= x.byte_len as i64; tx_db(c, tx, bkey(x.col_id), row_base).await?;
                    }
                    cells.push(Cell::Inline(val.clone()));
                }
            }
        }
        let change = IndexRowChange { old: old.map(|x| x.0), new: Some(r), baseline: row_base };
        go!(for idx in &s.indexes => maintain_index_entry_with_baseline(c, tx, s, idx, epk, change).await?);
        (delta, try_encode_row_cells(&cells)?)
    };
    delta += pay.len() as i64;
    tx_pb(c, tx, row_key, pay, row_base).await?; Ok(delta)
};
pub async fn delete_row_and_indexes(c: &ExecCtx<'_>, tx: &mut Tx, s: &Schema, r: &Row, old_c: &[Cell]) -> DbResult<()> => {
    let (tid, tbl, epk) = (c.scoped.tenant_id(), s.table_id, encode_table_pk_suffix(s, r)); let bk = |id| encode_blob_key(tid, tbl, &epk, id);
    let row_key = encode_row_key_from_pk_bytes(tid, tbl, &epk);
    let row_base = tx.explicit_lock_ts(&row_key);
    go!(for l in old_c => go!(do let Cell::BlobRef(b) = l => tx_db(c, tx, bk(b.col_id), row_base).await?));
    let change = IndexRowChange { old: Some(r), new: None, baseline: row_base };
    go!(for i in &s.indexes => maintain_index_entry_with_baseline(c, tx, s, i, &epk, change).await?);
    tx_db(c, tx, row_key, row_base).await
};
pub async fn maintain_index_entry(c: &ExecCtx<'_>, tx: &mut Tx, s: &Schema, idx: &Idx, epk: &[u8],
    new_r: Option<&Row>, old_r: Option<&Row>) -> DbResult<()> => {
    let change = IndexRowChange { old: old_r, new: new_r, baseline: None };
    maintain_index_entry_with_baseline(c, tx, s, idx, epk, change).await
};
async fn maintain_index_entry_with_baseline(c: &ExecCtx<'_>, tx: &mut Tx, s: &Schema, idx: &Idx, epk: &[u8],
    change: IndexRowChange<'_>) -> DbResult<()> => {
    let IndexRowChange { old: old_r, new: new_r, baseline: row_base } = change;
    let (tid, tbl, iid, u) = (c.scoped.tenant_id(), s.table_id, idx.index_id, idx.is_unique);
    let inv_k = |pid, v: &JV| encode_inverted_index_key(tid, tbl, iid, pid, v, epk); match &idx.kind {
        IK::BTree | IK::Functional { .. } => {
            let norm_ci = (!u && matches!(idx.kind, IK::BTree) && idx.columns.len() == 1)
                .then(|| s.column_index(&idx.columns[0])).flatten().filter(|&i|
                    matches!(s.columns[i].data_type, DT::Varchar(_) | DT::Text) && s.columns[i].collation.normalizes_keys());
            let mk = |r: Option<&Row>| -> DbResult<Option<(Bytes, Bytes)>> {
                let row = go!(some r => return Ok(None)); let (vals, origs) = eval_idx(s, idx, row)?;
                go!(ret u && vals.iter().any(D::is_null) => Ok(None)); let k = encode_index_key_ordered(tid, tbl, iid, &vals, &idx.col_desc, (!u).then_some(epk));
                let v = if u { Bytes::copy_from_slice(epk) } else if let Some(ci) = norm_ci
                    && let (D::String(o), Some(D::String(n))) = (&row[ci], vals.first())
                { go!(iff o == n => Bytes::from_static(&[1]), Bytes::from([&[2u8][..], o.as_bytes()].concat())) } else { origs }; Ok(Some((k, v)))
            }; let (okv, nkv) = (mk(old_r)?, mk(new_r)?);
            go!(ret okv == nkv => Ok(())); if let Some((ok, _)) = okv && nkv.as_ref().is_none_or(|(nk, _)| nk != &ok) {
                go!(do !u || tx_l(c, tx, ok.clone()).await?.is_some_and(|e| &*e == epk) => tx_db(c, tx, ok, row_base).await?);
            }
            if let Some((nk, nv)) = nkv {
                go!(bail u && tx_l(c, tx, nk.clone()).await?.is_some_and(|e| &*e != epk) => DbError::DuplicateKey(idx.name.clone()));
                tx_pb(c, tx, nk, nv, (!u).then_some(row_base).flatten()).await?;
            }
        }
        IK::MultiValued { expr_sql: es, elem_type: et } => {
            let mv = |r: Option<&Row>| r.map_or(Ok(BTreeSet::new()), |r| eval_mv(s, es, et, r)); let (oe, ne) = (mv(old_r)?, mv(new_r)?);
            go!(for x in oe.difference(&ne) => tx_db(c, tx, inv_k(0, x), row_base).await?);
            go!(for x in ne.difference(&oe) => tx_pb(c, tx, inv_k(0, x), Bytes::new(), row_base).await?);
        }
        IK::Inverted(o) => {
            let ci = go!(some idx.columns.first().and_then(|n| s.column_index(n)) => return Ok(())); let (md, ex) = (o.max_depth, &o.exclude_paths);
            fn jr(r: Option<&Row>, ci: usize) -> Option<&Jsonb> { match &r?[ci] { D::Jsonb(j) => Some(j), _ => None } }
            let ext = |j: &Jsonb| j.extract_leaves(md, ex).into_iter().collect::<Vec<_>>(); let (rem, add) = match (jr(old_r, ci), jr(new_r, ci)) {
                (Some(a), Some(b)) if a.as_bytes() == b.as_bytes() => return Ok(()), (Some(a), Some(b)) => Jsonb::diff_leaves(a, b, md, ex),
                (Some(a), None) => (ext(a), Vec::new()), (None, Some(b)) => (Vec::new(), ext(b)), (None, None) => return Ok(()),
            }; for (p, v) in rem {
                let pid = c.catalog.lookup_path_id(tid, tbl, iid, &p, Some(tx)).await?;
                go!(do let Some(id) = pid => tx_db(c, tx, inv_k(id, &v), row_base).await?);
            }
            go!(ret add.is_empty() => Ok(())); let ns: Vec<_> = add.iter().map(|(p, _)| p.as_str()).collect();
            let pids = c.catalog.get_or_alloc_path_ids_batch(tid, tbl, iid, &ns).await?; let it = add.into_iter().zip(pids);
            go!(for ((_, v), p) in it => tx_pb(c, tx, inv_k(p, &v), Bytes::new(), row_base).await?);
        }
    }
    Ok(())
};
pub fn parse_single_expr(expr_sql: &str) -> DbResult<Arc<E>> => {
    const MAX_KEY: usize = 8 << 10;
    let cache = EXPR_PARSE_CACHE.get_or_init(DashMap::new);
    if expr_sql.len() <= MAX_KEY { go!(ret let Some(h) = cache.get(expr_sql) => Ok(h.value().clone())); }
    if let Some(Statement::Query(q)) = parse_sql(&format!("SELECT {expr_sql}"))?.into_iter().next() && let SetExpr::Select(sel) = *q.body
        && let Some(SelectItem::UnnamedExpr(e)) = sel.projection.into_iter().next()
    {
        let bad = visit_expressions(&e, |sub| {
            if let E::Function(f) = sub {
                let ln = crate::expr::object_name_last(&f.name);
                if ln.eq_ignore_ascii_case("__smdb_in_set")
                    || ln.eq_ignore_ascii_case("__smdb_tuple_in_set")
                    || ln.eq_ignore_ascii_case("__smdb_quant")
                {
                    return std::ops::ControlFlow::Break(());
                }
            }
            std::ops::ControlFlow::Continue(())
        });
        go!(bail bad.is_break() => DbError::Forbidden("internal function cannot be invoked directly".into()));
        let arc = Arc::new(e);
        if expr_sql.len() <= MAX_KEY {
            if cache.len() >= 4_096 {
                let drop_keys: Vec<String> = cache.iter().take(256).map(|e| e.key().clone()).collect();
                for k in drop_keys { cache.remove(&k); }
            }
            cache.insert(expr_sql.to_string(), arc.clone());
        }
        return Ok(arc);
    }
    Err(DbError::SyntaxError(format!("invalid SQL expression: {expr_sql}")))
};
// BUG-39d: column-aware cast supporting CI ENUM matching, CHAR(N) trailing-space trim,
// TIMESTAMP session timezone conversion, TIME_TRUNCATE_FRACTIONAL & non-strict SQL mode.
pub(crate) fn is_unsigned_declared(col: &Col) -> bool => {
    let Some(decl) = col.declared_type.as_deref() else { return false; };
    let u = decl.to_ascii_uppercase();
    u.contains("UNSIGNED") || u.contains("ZEROFILL")
};
pub(crate) fn is_char_col(col: &Col) -> bool => {
    let Some(dt) = col.declared_type.as_deref() else { return false; };
    let u = dt.trim().to_ascii_uppercase();
    (u == "CHAR" || u.starts_with("CHAR(") || u == "CHARACTER" || u.starts_with("CHARACTER("))
        && !u.contains("VARYING")
};
pub(crate) fn format_char_col_on_read(col: &Col, val: &mut D) -> () => {
    if !is_char_col(col) { return; }
    let D::String(s) = val else { return; };
    if crate::session::has_sql_mode("PAD_CHAR_TO_FULL_LENGTH") {
        if let DT::Varchar(Some(lim)) = col.data_type {
            let cur = s.chars().count();
            if cur < lim as usize {
                for _ in cur..lim as usize { s.push(' '); }
            }
        }
    } else {
        let trimmed_len = s.trim_end_matches(' ').len();
        if trimmed_len < s.len() { s.truncate(trimmed_len); }
    }
};
pub(crate) fn str_has_explicit_tz_offset(s: &str) -> bool => {
    let t = s.trim();
    if t.ends_with('Z') || t.ends_with('z') { return true; }
    // Look for `[+-]HH:MM` after date/time separator (`T` or space)
    if let Some(sep) = t.find(['T', 't', ' ']) {
        let time_part = &t[sep + 1..];
        if let Some(pos) = time_part.rfind(['+', '-']) {
            let off = &time_part[pos + 1..];
            return off.len() == 5 && off.as_bytes().get(2) == Some(&b':');
        }
    }
    false
};
pub fn cast_column(val: &D, col: &Col) -> DbResult<D> => {
    let trunc = crate::session::has_sql_mode("TIME_TRUNCATE_FRACTIONAL");
    if let DT::Enum(ls) = &col.data_type {
        go!(ret val.is_null() => val.cast_to(&col.data_type));
        if let Some(s) = val.as_str() {
            let sd = D::String(s.into());
            let hit = ls.iter().enumerate().find(|(_, l)| { cmp_datum_collation(&D::String((*l).clone()), &sd, col.collation) == Equal });
            go!(ret let Some((i, l)) = hit => Ok(D::Enum((i + 1) as u16, l.clone())));
            if let Ok(n) = s.parse::<i64>() && let Ok(v) = D::Int64(n).cast_to(&col.data_type) { return Ok(v); }
        }
        let st = crate::session::is_strict_sql_mode();
        return val.cast_to(&col.data_type).or_else(|e| (!st).then(|| D::Enum(0, String::new())).ok_or(e));
    }
    if is_char_col(col) && let D::String(s) = val {
        let trimmed = s.trim_end_matches(' ');
        let res = D::String(trimmed.to_owned()).cast_to_with_options(&col.data_type, trunc)?;
        return Ok(res);
    }
    if matches!(col.data_type, DT::Timestamp | DT::TimestampFsp(_)) && let D::String(s) = val {
        let tz = crate::session::time_zone();
        let casted = val.cast_to_with_options(&col.data_type, trunc)?;
        if tz != simpledb_common::TimeZoneSpec::Utc
            && !str_has_explicit_tz_offset(s)
            && let D::Timestamp(local_us) = casted
        {
            return Ok(D::Timestamp(tz.local_to_utc_micros(local_us)));
        }
        return Ok(casted);
    }
    let out = val.cast_to_with_options(&col.data_type, trunc)?;
    if matches!(col.data_type, DT::Float | DT::Double | DT::Decimal { .. }) && is_unsigned_declared(col) {
        let neg = match &out {
            D::Float64(f) => *f < 0.0,
            D::Decimal(d) => d.is_sign_negative() && !d.is_zero(),
            D::WideDecimal(w) => w.sign() == bigdecimal::num_bigint::Sign::Minus && !bigdecimal::Zero::is_zero(w.as_ref()),
            _ => false,
        };
        if neg {
            return Err(DbError::DataOutOfRange(format!("unsigned column '{}' cannot be negative", col.name)));
        }
        return Ok(match out {
            D::Float64(f) if f == 0.0 => D::Float64(0.0),
            D::Decimal(mut d) if d.is_zero() => { d.set_sign_positive(true); D::Decimal(d) }
            other => other,
        });
    }
    Ok(out)
};
pub fn generated_col_eval_order(cols: &[Col]) -> DbResult<Vec<usize>> => {
    let gcols: Vec<_> = (0..cols.len()).filter(|&i| cols[i].generated.is_some()).collect();
    let (mut rev, mut indeg) = (vec![Vec::new(); cols.len()], vec![0usize; cols.len()]); for &gi in &gcols {
        let pe = parse_single_expr(&cols[gi].generated.as_ref().unwrap().expr_sql)?; let mut seen = HashSet::new();
        let res = visit_expressions(&*pe, |e| {
            let f = |n: &str| cols.iter().position(|c| c.name.eq_ignore_ascii_case(n));
            let pos = match e { E::Identifier(i) => f(&i.value), E::CompoundIdentifier(v) => v.last().and_then(|i| f(&i.value)), _ => None };
            let di = go!(some pos => return Continue(())); let m = || format!("generated column '{}' cannot reference itself", cols[gi].name);
            go!(ret di == gi => Break(sem(m()))); if cols[di].generated.is_some() && seen.insert(di) { rev[di].push(gi); indeg[gi] += 1; }
            Continue(())
        }); go!(ret let Break(err) = res => Err(err));
    }
    let mut q: VecDeque<_> = gcols.iter().copied().filter(|&i| indeg[i] == 0).collect(); let mut ord = Vec::with_capacity(gcols.len());
    while let Some(u) = q.pop_front() { ord.push(u); for &v in &rev[u] { indeg[v] -= 1; go!(do indeg[v] == 0 => q.push_back(v)); } }
    go!(bail ord.len() != gcols.len() => sem("circular dependency in generated columns")); Ok(ord)
};
// R2-08: precompiled per-table generated-column topo order, RowScope, and parsed ASTs.
fn compiled_eval(s: &Schema) -> DbResult<Arc<CompiledEval>> => {
    type K = (u32, usize, u64);
    type CE = Arc<CompiledEval>;
    static CACHE: OnceLock<moka::sync::Cache<K, CE>> = OnceLock::new();
    thread_local! { static LAST: RefCell<Option<(K, CE)>> = const { RefCell::new(None) }; }
    let mut h = DefaultHasher::new(); (s.db_id, s.name.to_ascii_lowercase()).hash(&mut h);
    go!(for c in &s.columns => (c.col_id, &c.name, c.collation as u8, c.generated.as_ref().map(|g| (g.stored, &g.expr_sql))).hash(&mut h));
    let key = (s.table_id, s.columns.len(), h.finish());
    let ok = |v: &CE| v.0.bindings.first().and_then(|b| b.table_alias.as_deref()).is_none_or(|a| a.eq_ignore_ascii_case(&s.name));
    let hit = LAST.with(|c| c.borrow().as_ref().and_then(|(k, v)| (*k == key && ok(v)).then(|| v.clone()))); go!(ret let Some(v) = hit => Ok(v));
    let cache = CACHE.get_or_init(|| moka::sync::Cache::new(1024)); let v = if let Some(v) = cache.get(&key).filter(ok) { v } else {
        let ord = go!(iff s.has_generated_columns() => generated_col_eval_order(&s.columns)?, vec![]);
        let scope = table_scope(s, None);
        let steps: DbResult<Vec<_>> = ord.into_iter().filter_map(|i| s.columns[i].generated.as_ref()
            .map(|g| parse_single_expr(&g.expr_sql).map(|e| (i, g.stored, compile_fast_gen_expr(e, &scope))))).collect();
        let v = Arc::new(CompiledEval(scope, steps?)); cache.insert(key, v.clone()); v
    }; LAST.with(|c| *c.borrow_mut() = Some((key, v.clone()))); Ok(v)
};
fn eval_gen_cols_inner(s: &Schema, row: &mut Row, virt: bool, m: Option<&[bool]>, best_effort: bool) -> DbResult<()> => {
    let has_v = |c: &Col| c.generated.as_ref().is_some_and(|g| !g.stored);
    go!(ret go!(iff virt => !s.columns.iter().any(has_v), !s.has_generated_columns()) => Ok(())); let ce = compiled_eval(s)?;
    for &(i, stored, ref expr) in &ce.1 {
        go!(cont (virt && stored) || !m.is_none_or(|k| k.get(i).copied().unwrap_or(true))); let c = &s.columns[i];
        let raw_res = match expr {
            FastGenExpr::JsonExtractUnquote { src_col, path, fallback } => match row.get(*src_col) {
                Some(D::Null) | None => Ok(D::Null),
                Some(D::Jsonb(jb)) => Ok(match jb.as_ref().get_by_simple_path(path) {
                    Some(n) => D::String(n.unquote()),
                    None => D::Null,
                }),
                _ => eval_expr(fallback, row, &ce.0),
            },
            FastGenExpr::Ast(e) => eval_expr(e, row, &ce.0),
        };
        let v = match raw_res.and_then(|raw| cast_column(&raw, c)) {
            Ok(v) => v, Err(_) if best_effort => continue, Err(e) => return Err(e),
        }; if !virt && !c.nullable && v.is_null() { if best_effort { continue; } return Err(DbError::NotNullViolation(c.name.clone())); }
        row[i] = v;
    }
    Ok(())
};
fn eval_gen_cols(s: &Schema, row: &mut Row, virt: bool, m: Option<&[bool]>) -> DbResult<()> => { eval_gen_cols_inner(s, row, virt, m, false) };
pub(crate) fn populate_generated_columns_best_effort(s: &Schema, row: &mut Row) -> () => { let _ = eval_gen_cols_inner(s, row, false, None, true); };
async fn finish_row(r: RdCtx<'_>, d: DecRow, k: Option<&[bool]>, m: BRM) -> DbResult<Row> => {
    let ((c, tx, s, epk), (mut row, blobs)) = (r, d); let (tid, vis) = (c.scoped.tenant_id(), c.engine.visible_lsn()); for (idx, br) in blobs {
        let bk = encode_blob_key(tid, s.table_id, epk, br.col_id); let bytes = match (m, tx) {
            (BRM::Latest, Some(t)) => if let Some(b) = t.write_buffer.get_async(&bk).await? { b } else { t.observe_read_ts(vis); c.scoped.get(&bk, vis).await? },
            (BRM::At(ts), Some(t)) => { t.observe_read_ts(ts); t.get_at(c.scoped, &bk, ts).await? }
            (BRM::Snapshot, Some(t)) => t.get_snapshot(c.engine, c.scoped, &bk).await?, (BRM::Latest, None) => c.scoped.get(&bk, vis).await?,
            (BRM::At(ts), None) => c.scoped.get(&bk, ts).await?, (BRM::Snapshot, None) => c.scoped.get(&bk, c.snapshot_lsn).await?,
        }; row[idx] = bytes.map_or(D::Null, |b| D::Jsonb(Jsonb::from_trusted_bytes(b)));
    }
    eval_gen_cols(s, &mut row, true, k)?;
    for (i, col) in s.columns.iter().enumerate() {
        if k.is_none_or(|mask| mask.get(i).copied().unwrap_or(true)) {
            format_char_col_on_read(col, &mut row[i]);
        }
    }
    Ok(row)
};
pub async fn backfill_index(c: &ExecCtx<'_>, t: &mut Tx, s: &Schema, i: &Idx) -> DbResult<()> => {
    let (tid, vis) = (c.scoped.tenant_id(), c.engine.visible_lsn()); let pfx = encode_table_row_prefix(tid, s.table_id);
    let (end, mut cur) = (prefix_end(&pfx).unwrap(), pfx.clone()); loop {
        c.check_timeout()?; let pg = t.scan_at_budgeted(c.scoped, &cur, &end, vis, 512, 2 << 20).await?;
        let Some((last, _)) = pg.entries.last() else { break }; let (last, more) = (last.clone(), pg.has_more); for (k, v) in pg.entries {
            let epk = &k[pfx.len()..]; let row = decode_row_with_pruning(c, Some(t), s, epk, &v, None, true).await?;
            maintain_index_entry(c, t, s, i, epk, Some(&row), None).await?;
        }
        go!(ret !more => Ok(())); cur = Bytes::from([&last[..], &[0u8]].concat());
    }
    Ok(())
};
pub(crate) fn canonicalize_functional_datum(val: D) -> D => {
    match val {
        D::Bool(b) => D::Int64(i64::from(b)), D::Enum(_, l) => D::String(l), D::Float64(f) if f.is_finite() => if f == 0.0 {
            D::Int64(0)
        } else if f.fract() == 0.0 && f >= i64::MIN as f64 && f < 9_223_372_036_854_775_808.0 { D::Int64(f as i64) } else {
            Decimal::try_from(f).ok().filter(|&d| CanonicalNum::from_decimal(d) == CanonicalNum::from_f64(f))
                .map(|d| D::Decimal(d.normalize())).or_else(|| bigdecimal::BigDecimal::try_from(f).ok().map(|bd| D::WideDecimal(Box::new(bd.normalized()))))
                .unwrap_or(D::Float64(f))
        }, D::WideDecimal(d) => match D::exact_decimal(d.normalized()) { D::Decimal(n) => canonicalize_functional_datum(D::Decimal(n)), w => w },
        D::UInt64(u) => canonicalize_functional_datum(D::Decimal(u.into())), D::Decimal(d) => d.to_i64().filter(|_| d.fract().is_zero())
            .map_or_else(|| D::Decimal(d.normalize()), D::Int64),
        o => o,
    }
};
pub(crate) fn eval_idx(s: &Schema, idx: &Idx, row: &[D]) -> DbResult<(Vec<D>, Bytes)> => {
    let mut origs = BytesMut::new(); let vals = match &idx.kind {
        IK::BTree => idx.columns.iter().enumerate().map(|(slot, c)| {
            let ci = s.column_index(c).ok_or_else(|| DbError::ColumnNotFound(c.clone()))?; let cc = s.columns[ci].collation;
            let val = match (idx.col_prefix_len(slot), &row[ci]) {
                (Some(n), D::String(st)) => D::String(st.chars().take(n as usize).collect()),
                (Some(n), D::Bytes(b)) => D::Bytes(b.slice(..b.len().min(n as usize))),
                (_, v) => v.clone(),
            };
            let pad = !idx.is_unique && !idx.has_prefix() && !idx.has_desc() && idx.columns.len() > 1 && cc == C::MysqlBin && matches!(&val, D::String(st) if st.ends_with(' '));
            if pad { origs.extend_from_slice(&(slot as u32).to_be_bytes()); encode_datum_memcomparable(&val, &mut origs); }
            Ok(normalize_datum_for_collation(&val, cc))
        }).collect::<DbResult<Vec<_>>>()?, IK::Functional { expr_sql } => {
            let (p, ce) = (parse_single_expr(expr_sql)?, compiled_eval(s)?); let v = match eval_expr(&p, row, &ce.0)? {
                D::Jsonb(ref j) if j.as_ref().object_len().is_none() && j.as_ref().array_len().is_none() => j.as_ref().to_datum(), o => o,
            }; let d = canonicalize_functional_datum(v); vec![normalize_datum_for_collation(&d, expr_collation(&p, &ce.0))]
        }
        _ => Vec::new(),
    }; Ok((vals, origs.freeze()))
};
fn eval_mv(s: &Schema, sql: &str, ty: &DT, row: &Row) -> DbResult<BTreeSet<JV>> => {
    fn walk(n: JsonbRef<'_>, ty: &DT, d: usize, out: &mut BTreeSet<JV>) -> DbResult<()> {
        go!(ret d > 32 => Ok(())); for e in n.array_iter() {
            if e.array_len().is_some() { walk(e, ty, d + 1, out)?; } else if e.object_len().is_none() {
                let c = match (d, e.to_datum().cast_to(ty)) { (0, r) => r?, (_, Ok(c)) => c, _ => continue }; out.extend(JV::from_datum(&c));
            }
        }
        Ok(())
    }
    let (ce, mut out) = (compiled_eval(s)?, BTreeSet::new()); let val = eval_expr(&*parse_single_expr(sql)?, row, &ce.0)?;
    go!(do !val.is_null() => walk(datum_to_jsonb(&val)?.as_ref(), ty, 0, &mut out)?); Ok(out)
};
}
