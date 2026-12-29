use crate::expr::*;
use crate::row_io::{canonicalize_functional_datum as canon_fn, parse_single_expr, table_scope};
use rust_decimal::prelude::ToPrimitive;
use simpledb_catalog::TableSchema as Schema;
use simpledb_catalog::{ColumnDef as Col, IndexDef as Idx, InvertedIndexOptions as InvOpts};
use simpledb_common::jsonb::{CanonicalJsonVal as JV, Jsonb, PathSegment};
use simpledb_common::{Collation as C, DataType as DT, Datum as D, DbError, DbResult};
use sqlparser::ast::{
    BinaryOperator as Op, Expr as E, InTarget, TableIndexDirective, TableIndexHintType,
    TableIndexHints, UnaryOperator as UOp, Value as Val, visit_expressions,
};
use std::cmp::Ordering::{Equal, Greater, Less};
use std::{collections::HashSet, ops::ControlFlow};
macro_rules! go {
    (req $c:expr) => { if !$c { return None; } }; (ret $c:expr => $v:expr) => { if $c { return $v; } };
    (cont $c:expr) => { if $c { continue; } }; (do $c:expr => $s:expr) => { if $c { $s; } };
    (some $e:expr => $d:expr) => { match $e { Some(v) => v, None => $d } }; (iff $c:expr => $t:expr, $f:expr) => { if $c { $t } else { $f } };
}
macro_rules! items { ($($i:item)*) => { $($i)* }; }
items! {
#[derive(Debug, Clone)]
pub enum RangeBound<T> { Unbounded, Included(T), Excluded(T) }
use self::RangeBound::{self as Rb, Excluded, Included, Unbounded};
#[derive(Debug, Clone)]
pub enum InvertedPred {
    Eq { norm_path: String, val: JV, also_array_wildcard: bool }, Range { norm_path: String, low: Rb<JV>, high: Rb<JV>, also_array_wildcard: bool },
}
#[derive(Debug, Clone)]
pub enum AccessPath {
    PkPointGet { pk_vals: Vec<D> }, PkMultiPointGet { pk_vals_list: Vec<Vec<D>> },
    PkRangeScan { eq_prefix: Vec<D>, low: Rb<D>, high: Rb<D> }, IndexScan { index: Idx, eq_prefix: Vec<D>, low: Rb<D>, high: Rb<D> },
    IndexMultiPointScan { index: Idx, prefix_list: Vec<Vec<D>> }, MultiValuedIndexScan { index: Idx, low: Rb<JV>, high: Rb<JV> },
    InvertedIndexScan { index: Idx, preds: Vec<InvertedPred> }, IndexMerge { branches: Vec<AccessPath> }, TableScan,
}
impl AccessPath {
    pub fn describe(&self, t: &str, pb: usize) -> String {
        use AccessPath::*;
        fn ip(x: &InvertedPred) -> &str { match x { InvertedPred::Eq { norm_path: n,.. } | InvertedPred::Range { norm_path: n,.. } => n.as_str() } }
        let (k, x) = match self {
            PkPointGet { .. } => ("PkPointGet", String::new()), PkMultiPointGet { pk_vals_list: l } =>
                ("PkMultiPointGet", format!(", keys={}", l.len())),
            PkRangeScan { .. } => ("PkRangeScan", String::new()), IndexScan { index: i, .. } => ("IndexScan", format!(" USING {}", i.name)),
            IndexMultiPointScan { index: i, prefix_list: l } => ("IndexMultiPointScan", format!(" USING {}, keys={}", i.name, l.len())),
            MultiValuedIndexScan { index: i, .. } => ("MultiValuedIndexScan", format!(" USING {}", i.name)),
            InvertedIndexScan { index: i, preds: ps } if ps.len() > 1 => {
                let s = ps.iter().map(ip).collect::<Vec<_>>().join(", "); ("InvertedIndexIntersect", format!(" USING {}, paths=[{s}]", i.name))
            }
            InvertedIndexScan { index: i, preds: ps } => {
                let s = ps.first().map_or("$", ip); ("InvertedIndexScan", format!(" USING {}, path={s}", i.name))
            }
            IndexMerge { branches } => ("IndexMerge", format!(", branches={}", branches.len())),
            TableScan if pb > 0 => ("TableScan", format!(", pruned_blobs={pb}")), TableScan => ("TableScan", String::new()),
        }; format!("{k}({t}{x})")
    }
}
#[derive(Debug, Clone, Default)]
pub struct IndexHintFilter {
    /// If `Some(set)`, ONLY indexes whose lowercase name is in `set` (or `"primary"` for PK) are eligible.
    /// An empty `Some(HashSet::new())` (e.g. `USE INDEX ()`) forces `TableScan`.
    pub allowed: Option<HashSet<String>>,
    /// Indexes whose lowercase name is in `ignored` are excluded (`IGNORE INDEX`).
    pub ignored: HashSet<String>,
    /// If `true` (`FORCE INDEX`), prefer eligible indexes over `TableScan`.
    pub force: bool,
}
impl IndexHintFilter {
    pub fn allows_primary(&self) -> bool {
        if self.ignored.contains("primary") { return false; }
        self.allowed.as_ref().is_none_or(|a| a.contains("primary"))
    }
    pub fn allows_index(&self, name: &str) -> bool {
        let low = name.to_ascii_lowercase();
        if self.ignored.contains(&low) { return false; }
        self.allowed.as_ref().is_none_or(|a| a.contains(&low))
    }
}
pub fn parse_and_validate_index_hints(
    schema: &Schema,
    directives: &[TableIndexDirective],
) -> DbResult<Option<IndexHintFilter>> {
    if directives.is_empty() {
        return Ok(None);
    }
    let mut filter = IndexHintFilter::default();
    let mut any = false;
    for dir in directives {
        let TableIndexDirective::MySql(TableIndexHints { hint_type, index_names, .. }) = dir else {
            continue;
        };
        any = true;
        if matches!(hint_type, TableIndexHintType::Use | TableIndexHintType::Force) {
            filter.allowed.get_or_insert_with(HashSet::new);
            if matches!(hint_type, TableIndexHintType::Force) {
                filter.force = true;
            }
        }
        for id in index_names {
            let raw = id.value.as_str();
            let low = raw.to_ascii_lowercase();
            if low != "primary" {
                let idx_opt = schema.indexes.iter().find(|i| i.name.eq_ignore_ascii_case(raw));
                let valid = match idx_opt {
                    Some(idx) if matches!(hint_type, TableIndexHintType::Use | TableIndexHintType::Force) => idx.visible,
                    Some(_) => true,
                    None => false,
                };
                if !valid {
                    return Err(DbError::KeyNotFound(format!(
                        "Key '{raw}' doesn't exist in table '{}'",
                        schema.name
                    )));
                }
            }
            match hint_type {
                TableIndexHintType::Use | TableIndexHintType::Force => {
                    filter.allowed.get_or_insert_with(HashSet::new).insert(low);
                }
                TableIndexHintType::Ignore => {
                    filter.ignored.insert(low);
                }
            }
        }
    }
    Ok(any.then_some(filter))
}
pub(crate) struct LogicalScan<'a> { pub schema: &'a Schema, pub relation: Option<&'a str>, pub filter: Option<&'a E>, pub conjuncts: Vec<&'a E> }
impl<'a> LogicalScan<'a> {
    pub fn bind(schema: &'a Schema, relation: Option<&'a str>, filter: Option<&'a E>) -> Self {
        let mut conjuncts = Vec::new(); if let Some(e) = filter { collect_and_conjuncts(e, &mut conjuncts); }
        Self { schema, relation, filter, conjuncts }
    }
    pub fn equality(&self, n: &str) -> Option<D> {
        let c = &self.schema.columns[self.schema.column_index(n)?];
        comparison_key(c, &find_col_eq_for(&self.conjuncts, self.relation, n, c.collation)?)
    }
    pub fn primary_key(&self) -> Option<Vec<D>> {
        let s = self.schema; (!s.has_implicit_rowid && !s.primary_key.is_empty())
            .then(|| s.primary_key.iter().map(|pk| self.equality(pk)).collect()).flatten()
    }
    pub fn access_path(&self) -> AccessPath { crate::cbo::choose_access_path_cbo_inner(self, None, 10_000, true, &|_| false, None).path }
}
pub(crate) type SeqBounds = (Vec<D>, Rb<D>, Rb<D>, bool);
const MAX_MULTI_POINT_KEYS: usize = 4096;
type EqPfx<'a> = Option<(Vec<D>, Option<&'a Col>)>;
type BinMatch<'a, T> = Option<(T, Op, &'a E)>;
type ColKey<'a> = (Option<&'a str>, &'a str, &'a DT, C);
fn mbin<'a, T>(e: &'a E, c: Option<C>, f: impl Fn(&'a E) -> Option<T>) -> BinMatch<'a, T> {
    let E::BinaryOp { left, op, right } = e else { return None }; let (l, r): (&'a E, &'a E) = (left, right);
    go!(req !c.is_some_and(|x| !no_conflict(&[l, r], x))); let flip = || Some(match op { Op::Eq => Op::Eq, Op::Gt => Op::Lt, Op::GtEq => Op::LtEq,
        Op::Lt => Op::Gt, Op::LtEq => Op::GtEq, _ => return None });
    f(l).map(|t| (t, op.clone(), r)).or_else(|| Some((f(r)?, flip()?, l)))
}
fn find_eq(c: &[&E], p: impl Fn(&E) -> bool, cc: Option<C>) -> Option<D> {
    c.iter().find_map(|&x| match mbin(x, cc, |e| p(e).then_some(())) { Some(((), Op::Eq, r)) => eval_const(r).filter(|v| !v.is_null()), _ => None })
}
pub fn unique_btree_null_complete(s: &Schema, idx: &Idx, pfx: usize) -> bool {
    !idx.is_unique || idx.columns.get(pfx..).is_none_or(|t| t.iter().all(|c| s.column_index(c).is_some_and(|i| !s.columns[i].nullable)))
}
pub(crate) fn explicit_collation_conflicts(e: &E, cc: C) -> bool {
    let (c, coerc) = expr_collation_info(e, &RowScope::default()); (coerc == Coercibility::Explicit && c != cc)
        || (coerc == Coercibility::Column && c.normalizes_keys() && c != cc)
}
fn no_conflict(es: &[&E], cc: C) -> bool { !es.iter().any(|e| explicit_collation_conflicts(e, cc)) }
fn unwrap_nested(mut e: &E) -> &E { while let E::Nested(i) = e { e = i; } e }
fn trunc_raw(d: &D, pfx_len: Option<u32>) -> D {
    match (pfx_len, d) {
        (Some(n), D::String(s)) => D::String(s.chars().take(n as usize).collect()),
        (Some(n), D::Bytes(b)) => D::Bytes(b.slice(..b.len().min(n as usize))),
        (_, v) => v.clone(),
    }
}
fn norm_eq_pfx(v: &D, ty: &DT, cc: C, pfx_len: Option<u32>) -> Option<D> {
    exact_eq_cast_for_collation(v, ty, cc)
        .map(|d| normalize_datum_for_collation(&trunc_raw(&d, pfx_len), cc))
}
fn norm_eq(v: &D, ty: &DT, cc: C) -> Option<D> { norm_eq_pfx(v, ty, cc, None) }
pub(crate) fn comparison_key(c: &Col, v: &D) -> Option<D> { norm_eq(v, &c.data_type, c.collation) }
pub fn choose_access_path(s: &Schema, f: Option<&E>) -> AccessPath { choose_access_path_for(s, None, f) }
pub fn choose_access_path_for(s: &Schema, r: Option<&str>, f: Option<&E>) -> AccessPath { LogicalScan::bind(s, r, f).access_path() }
pub(crate) fn eval_const(e: &E) -> Option<D> { is_deterministic_expr(e).then(|| eval_expr(e, &[], &RowScope::default()).ok())? }
pub(crate) fn find_col_eq_for(c: &[&E], r: Option<&str>, k: &str, cc: C) -> Option<D> {
    find_eq(c, |e| is_col_ref_for(e, r, k), Some(cc)).or_else(|| {
        c.iter().find_map(|&x| {
            let E::BinaryOp { left, op: Op::Eq, right } = unwrap_nested(x) else { return None };
            let (E::Tuple(ls), E::Tuple(rs)) = (unwrap_nested(left), unwrap_nested(right)) else { return None };
            if ls.len() != rs.len() || ls.is_empty() { return None; }
            for (a, b) in ls.iter().zip(rs) {
                if is_col_ref_for(a, r, k) && no_conflict(&[a, b], cc)
                    && let Some(v) = eval_const(b).filter(|v| !v.is_null())
                { return Some(v); }
                if is_col_ref_for(b, r, k) && no_conflict(&[a, b], cc)
                    && let Some(v) = eval_const(a).filter(|v| !v.is_null())
                { return Some(v); }
            }
            None
        })
    })
}
pub(crate) fn exact_eq_cast(d: &D, ty: &DT) -> Option<D> { exact_eq_cast_for_collation(d, ty, C::Utf8mb4Bin) }
fn eq_pfx<'a>(s: &'a Schema, r: Option<&str>, k: &[String], pfxs: &[Option<u32>], c: &[&E], g: bool) -> EqPfx<'a> {
    let mut pfx = Vec::new(); for (slot, cn) in k.iter().enumerate() {
        let pfx_len = pfxs.get(slot).copied().flatten();
        let col = &s.columns[s.column_index(cn)?]; let eq = find_col_eq_for(c, r, cn, col.collation).or_else(|| {
            if pfx_len.is_some() { return None; }
            let gd = g.then_some(col.generated.as_ref())??; let ec = parse_single_expr(&gd.expr_sql).ok()
                .map(|e| expr_collation(&e, &table_scope(s, r)));
            (!ec.is_some_and(|x| x.normalizes_keys() && x != col.collation)).then(|| find_expr_sql_eq(c, &gd.expr_sql, s))?
        });
        let v = go!(some eq.and_then(|v| norm_eq_pfx(&v, &col.data_type, col.collation, pfx_len)) => return Some((pfx, Some(col))));
        pfx.push(v);
    }
    Some((pfx, None))
}
pub(crate) fn match_col_sequence_bounds(s: &Schema, r: Option<&str>, cols: &[String], cs: &[&E]) -> Option<SeqBounds> {
    match_col_sequence_bounds_pfx(s, r, cols, &[], cs)
}
pub(crate) fn match_col_sequence_bounds_pfx(s: &Schema, r: Option<&str>, cols: &[String], pfxs: &[Option<u32>], cs: &[&E]) -> Option<SeqBounds> {
    let (pfx, tail) = eq_pfx(s, r, cols, pfxs, cs, true)?;
    let tail_pfx = pfxs.get(pfx.len()).copied().flatten();
    if let Some(c) = tail
        && let Some((l, h)) = find_col_range_for_pfx(cs, r, &c.name, &c.data_type, c.collation, tail_pfx)
    { return Some((pfx, l, h, true)); }
    (!pfx.is_empty()).then_some((pfx, Unbounded, Unbounded, false))
}
pub(crate) fn match_col_sequence_in_list(s: &Schema, r: Option<&str>, cols: &[String], cs: &[&E]) -> Option<(usize, Vec<Vec<D>>)> {
    match_col_sequence_in_list_pfx(s, r, cols, &[], cs)
}
fn match_tuple_in_pfx(s: &Schema, r: Option<&str>, cols: &[String], pfxs: &[Option<u32>], cs: &[&E]) -> Option<(usize, Vec<Vec<D>>)> {
    let mut best: Option<(usize, Vec<Vec<D>>)> = None;
    let try_update = |best: &mut Option<(usize, Vec<Vec<D>>)>, w: usize, mut ts: Vec<Vec<D>>| {
        if w == 0 || ts.len() > MAX_MULTI_POINT_KEYS { return; }
        ts.sort(); ts.dedup();
        if best.as_ref().is_none_or(|(bw, bt)| w > *bw || (w == *bw && ts.len() < bt.len())) {
            *best = Some((w, ts));
        }
    };
    let map_lhs = |fs: &[E]| -> Option<Vec<(usize, &Col, Option<u32>)>> {
        let w = fs.len();
        if w == 0 || w > cols.len() { return None; }
        let mut perm = Vec::with_capacity(w);
        for (slot, cn) in cols[..w].iter().enumerate() {
            let col = &s.columns[s.column_index(cn)?];
            if matches!(col.data_type, DT::Enum(_) | DT::Json) { return None; }
            let pos = fs.iter().position(|fe| is_col_ref_for(fe, r, cn) && !explicit_collation_conflicts(fe, col.collation))?;
            if perm.iter().any(|&(p, _, _)| p == pos) { return None; }
            perm.push((pos, col, pfxs.get(slot).copied().flatten()));
        }
        Some(perm)
    };
    for &c in cs {
        match unwrap_nested(c) {
            E::In { expr: t, target: InTarget::List(ls), negated: false, .. } if ls.len() <= MAX_MULTI_POINT_KEYS => {
                let E::Tuple(fs) = unwrap_nested(t) else { continue };
                let Some(perm) = map_lhs(fs) else { continue };
                let w = perm.len();
                let mut out = Vec::with_capacity(ls.len());
                let mut valid = true;
                for item in ls {
                    let E::Tuple(vs) = unwrap_nested(item) else { valid = false; break; };
                    if vs.len() != w { valid = false; break; }
                    let mut tup = Vec::with_capacity(w);
                    let mut row_null = false;
                    for &(pos, col, pfx_len) in &perm {
                        if explicit_collation_conflicts(&vs[pos], col.collation) { valid = false; break; }
                        let Some(v) = eval_const(&vs[pos]) else { valid = false; break; };
                        if v.is_null() { row_null = true; break; }
                        if matches!(v, D::Jsonb(_)) || temporal_str_needs_scan(&col.data_type, &v) { valid = false; break; }
                        let Some(nv) = norm_eq_pfx(&v, &col.data_type, col.collation, pfx_len) else { row_null = true; break; };
                        tup.push(nv);
                    }
                    if !valid { break; }
                    if !row_null { out.push(tup); }
                }
                if valid { try_update(&mut best, w, out); }
            }
            E::BinaryOp { op: Op::Or, .. } => {
                // DNF composite keys: `(c1 = v1 AND c2 = v2) OR (c1 = v3 AND c2 = v4) ...`
                if cols.len() >= 2 {
                    let mut branches = Vec::new();
                    collect_or_branches(c, &mut branches);
                    if (2..=MAX_MULTI_POINT_KEYS).contains(&branches.len()) {
                        // Determine max prefix width satisfied by ALL OR branches
                        let mut b_conjs: Vec<Vec<&E>> = Vec::with_capacity(branches.len());
                        for br in &branches {
                            let mut v = Vec::new();
                            collect_and_conjuncts(br, &mut v);
                            b_conjs.push(v);
                        }
                        let mut w = cols.len();
                        let mut out = Vec::new();
                        'width: while w >= 2 {
                            out.clear();
                            let mut col_meta = Vec::with_capacity(w);
                            for (slot, cn) in cols[..w].iter().enumerate() {
                                let Some(ci) = s.column_index(cn) else { w -= 1; continue 'width; };
                                let col = &s.columns[ci];
                                if matches!(col.data_type, DT::Enum(_) | DT::Json) { w -= 1; continue 'width; }
                                col_meta.push((col, pfxs.get(slot).copied().flatten()));
                            }
                            let mut all_ok = true;
                            for bc in &b_conjs {
                                let mut tup = Vec::with_capacity(w);
                                for &(col, pfx_len) in &col_meta {
                                    let Some(v) = find_col_eq_for(bc, r, &col.name, col.collation) else { all_ok = false; break; };
                                    if matches!(v, D::Jsonb(_)) || temporal_str_needs_scan(&col.data_type, &v) { all_ok = false; break; }
                                    let Some(nv) = norm_eq_pfx(&v, &col.data_type, col.collation, pfx_len) else { tup.clear(); break; };
                                    tup.push(nv);
                                }
                                if !all_ok { break; }
                                if tup.len() == w { out.push(tup); }
                            }
                            if all_ok {
                                try_update(&mut best, w, out);
                                break;
                            }
                            w -= 1;
                        }
                    }
                }
            }
            _ => {
                if let Some((t, set, false)) = parse_tuple_in_set_call(c)
                    && !set.complete_needs_exact
                    && set.complete_rows.len() <= MAX_MULTI_POINT_KEYS
                    && let E::Tuple(fs) = unwrap_nested(t)
                    && let Some(perm) = map_lhs(fs)
                {
                    let coll_ok = perm.iter().all(|&(pos, col, _)| {
                        set.rhs_colls.get(pos).is_none_or(|&(rc, rco)| {
                            !(rco == Coercibility::Explicit && rc != col.collation) && (!rc.normalizes_keys() || rc == col.collation)
                        })
                    });
                    if coll_ok {
                        let w = perm.len();
                        let mut out = Vec::with_capacity(set.complete_rows.len());
                        let mut valid = true;
                        for row in &set.complete_rows {
                            let mut tup = Vec::with_capacity(w);
                            let mut ok = true;
                            for &(pos, col, pfx_len) in &perm {
                                let Some(v) = row.get(pos) else { ok = false; break; };
                                if temporal_str_needs_scan(&col.data_type, v) { valid = false; break; }
                                let Some(nv) = norm_eq_pfx(v, &col.data_type, col.collation, pfx_len) else {
                                    ok = false; break;
                                };
                                tup.push(nv);
                            }
                            if !valid { break; }
                            if ok { out.push(tup); }
                        }
                        if valid { try_update(&mut best, w, out); }
                    }
                }
            }
        }
    }
    best
}
pub(crate) fn collect_or_branches<'a>(expr: &'a E, out: &mut Vec<&'a E>) {
    let mut stack = vec![expr];
    while let Some(cur) = stack.pop() {
        match unwrap_nested(cur) {
            E::BinaryOp { left, op: Op::Or, right } => {
                stack.push(right);
                stack.push(left);
            }
            other => out.push(other),
        }
    }
}
pub(crate) fn match_col_sequence_in_list_pfx(s: &Schema, r: Option<&str>, cols: &[String], pfxs: &[Option<u32>], cs: &[&E]) -> Option<(usize, Vec<Vec<D>>)> {
    let single = eq_pfx(s, r, cols, pfxs, cs, false).and_then(|(pfx, c)| {
        let c = c?;
        let tail_pfx = pfxs.get(pfx.len()).copied().flatten();
        let vs = find_col_in_list_for_pfx(cs, r, &c.name, &c.data_type, c.collation, tail_pfx)?;
        let mut ts: Vec<_> = vs.into_iter().map(|v| [pfx.as_slice(), &[v]].concat()).collect();
        ts.sort(); ts.dedup();
        Some((pfx.len() + 1, ts))
    });
    let tuple = match_tuple_in_pfx(s, r, cols, pfxs, cs);
    match (single, tuple) {
        (Some(a), Some(b)) => Some(if b.0 > a.0 || (b.0 == a.0 && b.1.len() < a.1.len()) { b } else { a }),
        (a, b) => a.or(b),
    }
}
pub fn collect_referenced_col_ids(s: &Schema, es: &[&E], star: bool) -> Option<HashSet<u16>> {
    go!(req !star); let mut ids: HashSet<_> = s.pk_col_indices().into_iter().map(|i| s.columns[i].col_id).collect();
    let add = |e: &E, out: &mut HashSet<u16>| {
        let _ = visit_expressions(e, |x| {
            let n = match x { E::Identifier(i) => Some(&i.value), E::CompoundIdentifier(v) => v.last().map(|i| &i.value), _ => None };
            out.extend(n.and_then(|n| s.column_index(n)).map(|i| s.columns[i].col_id)); ControlFlow::<()>::Continue(())
        });
    }; es.iter().for_each(|e| add(e, &mut ids)); let mut prev = 0; while ids.len() > prev {
        prev = ids.len(); for c in &s.columns {
            if ids.contains(&c.col_id) && let Some(g) = c.generated.as_ref().filter(|g| !g.stored)
                && let Ok(ge) = parse_single_expr(&g.expr_sql) { add(&ge, &mut ids); }
        }
    }
    Some(ids)
}
pub(crate) fn collect_and_conjuncts<'a>(expr: &'a E, out: &mut Vec<&'a E>) {
    match expr {
        E::Nested(i) => collect_and_conjuncts(i, out),
        E::BinaryOp { left, op: Op::And, right } => { collect_and_conjuncts(left, out); collect_and_conjuncts(right, out); }
        o => out.push(o),
    }
}
pub(crate) fn is_col_ref_for(expr: &E, rel: Option<&str>, col: &str) -> bool {
    let eq = |i: &sqlparser::ast::Ident, s: &str| i.value.eq_ignore_ascii_case(s); match unwrap_nested(expr) {
        E::Identifier(i) => eq(i, col),
        E::CompoundIdentifier(v) => rel.map_or_else(|| v.last().is_some_and(|i| eq(i, col)), |r| v.len() == 2 && eq(&v[0], r) && eq(&v[1], col)),
        _ => false,
    }
}
fn or_eq_vals(e: &E, k: &ColKey<'_>, pfx_len: Option<u32>, out: &mut Vec<D>) -> bool {
    let &(rel, col, ty, cc) = k; go!(ret out.len() > MAX_MULTI_POINT_KEYS => false); let push = |x: &E, out: &mut Vec<D>| -> bool {
        let ok = !explicit_collation_conflicts(x, cc); let v = go!(some ok.then(|| eval_const(x)).flatten() => return false);
        go!(ret matches!(v, D::Jsonb(_)) || temporal_str_needs_scan(ty, &v) => false); out.extend(norm_eq_pfx(&v, ty, cc, pfx_len)); true
    }; match unwrap_nested(e) {
        E::BinaryOp { left: l, op: Op::Or, right: r } => or_eq_vals(l, k, pfx_len, out) && or_eq_vals(r, k, pfx_len, out),
        b @ E::BinaryOp { op: Op::Eq, .. } => mbin(b, Some(cc), |x| is_col_ref_for(x, rel, col).then_some(())).is_some_and(|(_, _, r)| push(r, out)),
        E::In { expr: t, target: InTarget::List(ls), negated: false, .. }
            if is_col_ref_for(t, rel, col) && !explicit_collation_conflicts(t, cc)
                && out.len() + ls.len() <= MAX_MULTI_POINT_KEYS => ls.iter().all(|x| push(x, out)),
        _ => false,
    }
}
pub(crate) fn find_col_in_list_for(cs: &[&E], rel: Option<&str>, col: &str, ty: &DT, cc: C) -> Option<Vec<D>> {
    find_col_in_list_for_pfx(cs, rel, col, ty, cc, None)
}
pub(crate) fn find_col_in_list_for_pfx(cs: &[&E], rel: Option<&str>, col: &str, ty: &DT, cc: C, pfx_len: Option<u32>) -> Option<Vec<D>> {
    go!(req !matches!(ty, DT::Enum(_) | DT::Json)); let k = (rel, col, ty, cc); cs.iter().find_map(|&c| {
        if let Some((t, set, false)) = parse_in_set_call(c) && !set.needs_sql_comparison
            && is_col_ref_for(t, rel, col) && !explicit_collation_conflicts(t, cc)
            && !(set.coercibility == Coercibility::Explicit && set.collation != cc) && (!set.collation.normalizes_keys() || set.collation == cc)
            && set.vals.len() <= MAX_MULTI_POINT_KEYS
            && !set.vals.iter().any(|v| temporal_str_needs_scan(ty, v))
        { return Some(set.vals.iter().filter_map(|v| norm_eq_pfx(v, ty, cc, pfx_len)).collect()); }
        let ok = matches!(c, E::In { negated: false, target: InTarget::List(_),.. } | E::BinaryOp { op: Op::Or,.. } | E::Nested(_));
        let mut out = Vec::new(); (ok && or_eq_vals(c, &k, pfx_len, &mut out) && out.len() <= MAX_MULTI_POINT_KEYS).then_some(out)
    })
}
fn normalize_expr_key(s: &str) -> String {
    let (mut out, mut q, mut cs) = (String::with_capacity(s.len()), None, s.chars().peekable()); while let Some(c) = cs.next() {
        match q {
            Some(qc) => { out.push(c); if c == '\\' || (c == qc && cs.peek() == Some(&qc)) { out.extend(cs.next()); } else if c == qc { q = None; } }
            None if c == '\'' || c == '"' => { q = Some(c); out.push(c); }
            None if !c.is_whitespace() && c != '`' => out.push(c.to_ascii_lowercase()), None => {}
        }
    }
    out
}
fn expr_may_be_json_or_bytes(e: &E, s: &Schema) -> bool {
    let jb = |c: &str| s.column_index(c).is_some_and(|i| matches!(s.columns[i].data_type, DT::Json | DT::Blob));
    let any = |xs: &[&E]| xs.iter().any(|x| expr_may_be_json_or_bytes(x, s)); match unwrap_nested(e) {
        E::Collate { expr, .. } | E::UnaryOp { op: UOp::Plus, expr } => expr_may_be_json_or_bytes(expr, s), E::BinaryOp { op: Op::Arrow, .. } => true,
        E::Value(v) => matches!(v.value, Val::HexStringLiteral(_)), E::Prefixed { prefix, .. } => prefix.value.eq_ignore_ascii_case("_binary"),
        E::Cast { data_type, .. } => !sql_type_to_data_type(data_type).is_ok_and(|t| !matches!(t, DT::Json | DT::Blob)),
        E::Identifier(i) => jb(&i.value), E::CompoundIdentifier(v) => v.last().is_some_and(|i| jb(&i.value)),
        E::Case { conditions, else_result, .. } => conditions.iter().any(|c| expr_may_be_json_or_bytes(&c.result, s))
            || else_result.as_deref().is_some_and(|x| expr_may_be_json_or_bytes(x, s)),
        E::Function(f) => match (object_name_last(&f.name).to_ascii_uppercase().as_str(), fn_arg_exprs(&f.args)) {
            ("COALESCE" | "IFNULL" | "GREATEST" | "LEAST", a) => any(&a), ("IF", a) => a.len() > 1 && any(&a[1..]),
            ("NULLIF" | "__SMDB_COL_CI", a) => !a.is_empty() && any(&a[..1]),
            ("JSON_UNQUOTE" | "JSON_QUOTE" | "JSON_TYPE" | "JSON_DEPTH" | "JSON_LENGTH"
                | "JSON_VALID" | "JSON_CONTAINS" | "JSON_CONTAINS_PATH" | "JSON_OVERLAPS"
                | "JSON_SCHEMA_VALID", _) => false,
            (n, _) => n.starts_with("JSON_") || matches!(n,
                "__SMDB_JSONB" | "BINARY" | "UNHEX" | "FROM_BASE64" | "AES_ENCRYPT" | "COMPRESS" | "RANDOM_BYTES"),
        }, _ => false,
    }
}
pub(crate) fn find_expr_sql_eq(cs: &[&E], idx_sql: &str, s: &Schema) -> Option<D> {
    let (tgt, pe, sc) = (normalize_expr_key(idx_sql), parse_single_expr(idx_sql).ok()?, table_scope(s, None));
    go!(req !expr_may_be_json_or_bytes(&pe, s)); let cc = expr_collation(&pe, &sc); let cast_in = match unwrap_nested(&pe) {
        E::Cast { expr: i, data_type: dt, .. } if !expr_may_be_json_or_bytes(i, s) =>
            sql_type_to_data_type(dt).ok().map(|t| (normalize_expr_key(&i.to_string()), t, expr_collation(i, &sc))),
        _ => None,
    }; let eq = |k: &str| find_eq(cs, |e| normalize_expr_key(&e.to_string()) == k, Some(cc)); let raw = match (eq(&tgt), &cast_in) {
        (Some(v), Some((_, dt, _))) => exact_eq_cast_for_collation(&v, dt, cc)?, (Some(v), None) if !matches!(v, D::Bytes(_) | D::Jsonb(_)) => v,
        (None, Some((ik, dt, ic))) if !ic.normalizes_keys() || *ic == cc => exact_eq_cast_for_collation(&eq(ik)?, dt, cc)?, _ => return None,
    }; Some(normalize_datum_for_collation(&canon_fn(raw), cc))
}
#[inline]
fn temporal_str_needs_scan(ty: &DT, d: &D) -> bool {
    matches!(ty, DT::Varchar(_) | DT::Text) && matches!(d, D::Date(_) | D::Timestamp(_))
}
// BUG-73: trim trailing ASCII spaces under PAD SPACE; BUG-100: match ENUM with column collation.
pub fn exact_eq_cast_for_collation(d: &D, ty: &DT, col: C) -> Option<D> {
    go!(req !d.is_null() && !matches!(ty, DT::Json) && !matches!(d, D::Jsonb(_)) && !temporal_str_needs_scan(ty, d));
    if matches!(ty, DT::Varchar(_) | DT::Text) {
        let s = match d { D::String(s) => s.as_str(), D::Bytes(b) => std::str::from_utf8(b).ok()?, _ => return None };
        let eff = go!(iff col.pad_space() && matches!(d, D::String(_)) => s.trim_end_matches(' '), s);
        let ok = !matches!(ty, DT::Varchar(Some(l)) if eff.chars().count() > *l as usize);
        return ok.then(|| D::String(eff.to_owned()));
    }
    if matches!(ty, DT::Date) && let D::String(s) = d {
        const DAY_US: i64 = 86_400_000_000;
        let us = simpledb_common::types::parse_timestamp_str(s).ok()?;
        let day = i32::try_from(us.div_euclid(DAY_US)).ok()?;
        return (us.rem_euclid(DAY_US) == 0).then_some(D::Date(day));
    }
    if let DT::Enum(ms) = ty && !matches!(d, D::Bytes(_)) && let Some((i, m)) = ms.iter().enumerate()
        .find(|(_, m)| cmp_datum_collation(&D::String((*m).clone()), d, col) == Equal)
    { return Some(D::Enum((i + 1) as u16, m.clone())); }
    let c = d.cast_to(ty).ok()?; (cmp_datum_collation(&c, d, col) == Equal).then_some(c)
}
fn cast_bound(d: &D, ty: &DT, lo: bool, inc: bool, cc: C, pfx_len: Option<u32>) -> Option<Rb<D>> {
    go!(req !d.is_null());
    let wrap = |c: D, fi: bool| {
        let tr = trunc_raw(&c, pfx_len);
        let n = normalize_datum_for_collation(&tr, cc);
        // Prefix truncation maps distinct full values onto the same prefix, so strict bounds must widen to Included.
        go!(iff inc || fi || pfx_len.is_some() => Included(n), Excluded(n))
    }; match (ty, d) {
        (DT::TinyInt | DT::SmallInt | DT::MediumInt | DT::Int | DT::BigInt, _) => {
            let (iv, f) = match d {
                D::Int64(i) => (*i, false),
                D::Decimal(x) => (go!(iff x.fract().is_zero() => *x, go!(iff lo => x.ceil(), x.floor())).to_i64()?, !x.fract().is_zero()),
                D::Float64(x) if x.is_finite() && *x >= i64::MIN as f64 && *x < 9_223_372_036_854_775_808.0 => (go!(iff x.fract() == 0.0 => *x,
                    go!(iff lo => x.ceil(), x.floor())) as i64, x.fract() != 0.0),
                _ => return None,
            }; Some(wrap(D::Int64(iv).cast_to(ty).ok()?, f))
        }
        (DT::Decimal {.. } | DT::Float | DT::Double, D::Int64(_) | D::Float64(_) | D::Decimal(_)) => {
            let c = d.cast_to(ty).ok()?; let o = c.cmp_sql(d); Some(wrap(c, (lo && o == Greater) || (!lo && o == Less)))
        }
        (DT::Varchar(_) | DT::Text, D::String(_)) | (DT::Date, D::Date(_))
            | (DT::DateTime | DT::Timestamp | DT::DateTimeFsp(_) | DT::TimestampFsp(_), D::Timestamp(_))
            | (DT::Boolean, D::Bool(_)) => Some(wrap(d.clone(), false)),
        (DT::Date, D::String(_) | D::Timestamp(_)) => {
            const DAY_US: i64 = 86_400_000_000;
            let us = match d {
                D::Timestamp(u) => *u,
                D::String(s) => simpledb_common::types::parse_timestamp_str(s).ok()?,
                _ => return None,
            };
            let day = i32::try_from(us.div_euclid(DAY_US)).ok()?;
            let rem = us.rem_euclid(DAY_US);
            if rem == 0 { Some(wrap(D::Date(day), false)) }
            else if lo { Some(Excluded(D::Date(day))) }
            else { Some(Included(D::Date(day))) }
        }
        (DT::DateTime | DT::Timestamp | DT::DateTimeFsp(_) | DT::TimestampFsp(_), D::Date(_) | D::String(_)) => {
            let ts = d.cast_to(&DT::Timestamp).ok()?;
            Some(wrap(ts, false))
        }
        _ => None,
    }
}
fn next_utf8_prefix(pfx: &str) -> Option<String> {
    let mut cs: Vec<char> = pfx.chars().collect(); while let Some(c) = cs.pop() {
        let n = match (c as u32).saturating_add(1) { 0xD800..=0xDFFF => 0xE000, x => x };
        if let Some(nc) = char::from_u32(n) { cs.push(nc); return Some(cs.into_iter().collect()); }
    }
    None
}
fn tighten(dst: &mut Rb<D>, cand: Rb<D>, lo: bool, ok: &mut bool) {
    if matches!(cand, Unbounded) { return; }
    *ok = true; let take = go!(iff lo => Less, Greater); let rep = match (&*dst, &cand) {
        (Unbounded, _) => true, (Included(a) | Excluded(a), Included(b) | Excluded(b)) =>
            a.cmp_sql(b) == take || (a.cmp_sql(b) == Equal && matches!(cand, Excluded(_))),
        _ => false,
    }; go!(do rep => *dst = cand);
}
pub(crate) fn find_col_range_for(cs: &[&E], rel: Option<&str>, col: &str, ty: &DT, cc: C) -> Option<(Rb<D>, Rb<D>)> {
    find_col_range_for_pfx(cs, rel, col, ty, cc, None)
}
pub(crate) fn find_col_range_for_pfx(cs: &[&E], rel: Option<&str>, col: &str, ty: &DT, cc: C, pfx_len: Option<u32>) -> Option<(Rb<D>, Rb<D>)> {
    let (mut lo, mut hi, mut ok) = (Unbounded, Unbounded, false); let cb = |e: &E, l, i| eval_const(e).and_then(|d| cast_bound(&d, ty, l, i, cc, pfx_len));
    for &c in cs {
        let pair = if let Some(((), op, ve)) = mbin(c, Some(cc), |e| is_col_ref_for(e, rel, col).then_some(()))
        {
            let (is_lo, inc) = match op { Op::Gt => (true, false), Op::GtEq => (true, true),
                Op::Lt => (false, false), Op::LtEq => (false, true), _ => continue };
            let b = go!(some cb(ve, is_lo, inc) => continue); go!(iff is_lo => (b, Unbounded), (Unbounded, b))
        } else if let E::Between { expr: t, negated: false, low: le, high: he } = c
            && is_col_ref_for(t, rel, col) && no_conflict(&[&**t, &**le, &**he], cc)
        {
            (go!(some cb(le, true, true) => continue), go!(some cb(he, false, true) => continue))
        } else if let E::Like { negated: false, expr: t, pattern: p, escape_char: None, .. } = c
            && is_col_ref_for(t, rel, col) && matches!(ty, DT::Varchar(_) | DT::Text) && no_conflict(&[&**t, &**p], cc)
            && let Some(D::String(pat)) = eval_const(p) && !pat.contains('\\')
        {
            let raw_full = &pat[..pat.find(['%', '_']).unwrap_or(pat.len())];
            let (raw_owned, truncated) = match pfx_len {
                Some(n) if raw_full.chars().count() >= n as usize => (raw_full.chars().take(n as usize).collect::<String>(), true),
                _ => (raw_full.to_string(), false),
            };
            let lit = go!(iff cc.pad_space() => raw_owned.trim_end_matches(' '), raw_owned.as_str());
            let good = !lit.is_empty()
                && !cc.is_uca()
                && !matches!(cc, C::GbkChineseCi | C::Latin1SwedishCi | C::Latin1GeneralCi | C::Latin1GeneralCs)
                && (!cc.is_case_insensitive() || lit.is_ascii());
            go!(cont !good); let s = match cc { C::MysqlGeneralCi | C::Utf8mb3GeneralCi => lit.to_ascii_uppercase(),
                x if x.is_case_insensitive() => lit.to_ascii_lowercase(), _ => lit.to_string() };
            let hb = if truncated { Included(D::String(s.clone())) } else { next_utf8_prefix(&s).map_or(Unbounded, |h| Excluded(D::String(h))) };
            (Included(D::String(s)), hb)
        } else { continue }; tighten(&mut lo, pair.0, true, &mut ok); tighten(&mut hi, pair.1, false, &mut ok);
    }
    ok.then_some((lo, hi))
}
pub(crate) fn match_multivalued_bounds(cs: &[&E], idx_sql: &str, ty: &DT) -> Option<(Rb<JV>, Rb<JV>)> {
    let tgt = normalize_expr_key(idx_sql); cs.iter().find_map(|&expr| {
        let E::Function(f) = expr else { return None }; let (fn_n, es) = (object_name_last(&f.name), fn_arg_exprs(&f.args));
        go!(req es.len() == 2); let d = if fn_n.eq_ignore_ascii_case("__JSON_MEMBER_OF")
            && normalize_expr_key(&es[1].to_string()) == tgt { eval_const(es[0])? } else if fn_n.eq_ignore_ascii_case("JSON_CONTAINS")
            && normalize_expr_key(&es[0].to_string()) == tgt
        {
            let jb = datum_to_jsonb(&eval_const(es[1])?).ok()?; jb.as_ref().array_len()?;
            jb.as_ref().array_iter().next().filter(|e| e.object_len().is_none() && e.array_len().is_none())?.to_datum()
        } else { return None }; let cv = JV::from_datum(&exact_eq_cast(&d, ty)?)?; Some((Included(cv.clone()), Included(cv)))
    })
}
pub(crate) fn path_covered(np: &str, depth: usize, opts: &InvOpts) -> bool {
    depth <= opts.max_depth && !opts.exclude_paths.iter().any(|ex| np == ex || np.starts_with(&format!("{ex}.")) || np.starts_with(&format!("{ex}[")))
}
pub(crate) fn extract_inverted_preds(cs: &[&E], rel: Option<&str>, jc: &str, opts: &InvOpts) -> Vec<InvertedPred> {
    cs.iter().filter_map(|&c| {
        let ((np, depth, unq, is_wc), op, ve) = mbin(c, Some(C::Utf8mb4Bin), |e| extract_json_path_ref(e, rel, jc))?;
        let wc = !unq && !is_wc; go!(req path_covered(&np, depth, opts) && (!wc || path_covered(&format!("{np}[*]"), depth + 1, opts)));
        let raw = eval_const(ve)?; if wc && let D::String(ref s) = raw && let Ok(jb) = Jsonb::from_json_str(s) {
            JV::from_jsonb_ref(&jb.as_ref()).filter(|p| *p == JV::String(s.clone()))?;
        }
        let cv = to_inverted_val_ex(&raw, unq, is_wc)?; go!(req !unq || matches!(op, Op::Eq)); let (low, high) = match op {
            Op::Eq => return Some(InvertedPred::Eq { norm_path: np, val: cv, also_array_wildcard: wc }),
            Op::Gt => (Excluded(cv), Unbounded), Op::GtEq => (Included(cv), Unbounded),
            Op::Lt => (Unbounded, Excluded(cv)), Op::LtEq => (Unbounded, Included(cv)), _ => return None,
        }; Some(InvertedPred::Range { norm_path: np, low, high, also_array_wildcard: wc })
    }).collect()
}
pub(crate) fn extract_json_path_ref(expr: &E, rel: Option<&str>, jc: &str) -> Option<(String, usize, bool, bool)> {
    let parse_p = |pe: &E, unq: bool| {
        let D::String(p) = eval_const(pe)? else { return None }; let jp = get_compiled_json_path(&p).ok()?;
        let ok = !jp.segments.is_empty() && !jp.segments.iter().any(|s| matches!(s, PathSegment::WildcardObject | PathSegment::DoubleStar | PathSegment::LastIndex(_)));
        ok.then(|| (jp.normalized_inverted_path(), jp.segments.len(), unq, jp.has_wildcard))
    }; match unwrap_nested(expr) {
        E::BinaryOp { left, op: op @ (Op::Arrow | Op::LongArrow), right }
            if is_col_ref_for(left, rel, jc) => parse_p(right, matches!(op, Op::LongArrow)),
        E::Function(f) if object_name_last(&f.name).eq_ignore_ascii_case("JSON_EXTRACT") => {
            let es = fn_arg_exprs(&f.args); (es.len() == 2 && is_col_ref_for(es[0], rel, jc)).then(|| parse_p(es[1], false))?
        }
        E::Function(f) if object_name_last(&f.name).eq_ignore_ascii_case("JSON_UNQUOTE") => {
            // BUG-115: collapse only single unquoting; never double unquoting.
            let es = fn_arg_exprs(&f.args); go!(req es.len() == 1);
            let (np, d, u, wc) = extract_json_path_ref(es[0], rel, jc)?; (!u).then_some((np, d, true, wc))
        }
        _ => None,
    }
}
fn to_inverted_val_ex(d: &D, unq: bool, wc: bool) -> Option<JV> {
    go!(req !d.is_null()); match (unq, d) {
        (true, D::String(s)) => {
            let t = s.trim(); let ok = !matches!(t, "true" | "false" | "null") && !t.starts_with(['{', '[']) && t.parse::<f64>().is_err();
            ok.then(|| JV::String(s.clone()))
        }
        (true, _) => None, (false, D::String(s)) if wc && matches!(s.as_bytes().first(), Some(b'"' | b'{' | b'[')) =>
            Jsonb::from_json_str(s).map_or_else(|_| Some(JV::String(s.clone())), |jb| JV::from_jsonb_ref(&jb.as_ref())),
        (false, D::String(s)) => Some(JV::String(s.clone())), (false, o) => JV::from_datum(o),
    }
}
}
