use crate::expr::{self as ex, ColumnBinding, EqKey, RowScope};
use crate::qos::{QueryQos, approx_row_bytes};
use bigdecimal::{BigDecimal as Bd, RoundingMode, num_bigint::Sign};
use rust_decimal::{Decimal as Dec, prelude::ToPrimitive};
use simpledb_common::DbError::{DataOutOfRange as Oor, SemanticError as Sem, SyntaxError as Syn, Unsupported as Unsup};
use simpledb_common::{Collation as C, DataType as Dt, Datum as D, DbResult, Row};
use sqlparser::ast::{
    BinaryOperator::{Minus, Plus}, DuplicateTreatment, Expr, Function, FunctionArguments, Ident, NullTreatment, OrderBySort,
    SelectItem::{self, ExprWithAlias, ExprWithAliases, UnnamedExpr}, WindowFrameBound as Wfb, WindowFrameUnits as Wfu, WindowSpec, WindowType,
};
use std::cmp::Ordering::{self, Equal, Greater, Less};
use std::collections::{HashMap, VecDeque};
type OrderSpec = (bool, Option<bool>, C);
type Frame = (Wfu, Bound, Bound);
type WinItem = Option<(EqKey, WinNum)>;
type Peers = (Vec<(usize, usize)>, Vec<usize>);
macro_rules! go { (ret $c:expr => $v:expr) => { if $c { return $v; } }; (cont $c:expr) => { if $c { continue; } }; }
macro_rules! fns { ($($v:vis fn $n:ident($($p:tt)*) $(-> $r:ty)? => $b:expr;)*) => { $($v fn $n($($p)*) $(-> $r)? { $b })* }; }
enum Bound { Unb(bool), Off(isize), Range(D, bool) }
enum WinNum { CountOnly, Float(f64), Exact(Bd, bool) }
/// Bench #01, R2-05 & BUG-98: O(N) sliding accumulator for COUNT(DISTINCT) and exact/float SUM/AVG.
#[derive(Default)]
struct WinSumAcc<'a> {
    freq: HashMap<&'a EqKey, (usize, &'a WinNum)>, q: (usize, usize),
    c: [i64; 4], // [cnt, fcnt, non_i64, non_finite]
    esum: Bd, f_exact: Bd,
}
impl<'a> WinSumAcc<'a> {
    fns! {
        fn slide(&mut self, lo: usize, hi: usize, dist: bool, items: &'a [WinItem], qos: &QueryQos) -> DbResult<()> => {
            if lo < self.q.0 || hi + 1 < self.q.1 || self.q.1 < lo { *self = Self { q: (lo, lo),..Self::default() }; }
            for (n, i) in (self.q.1..=hi).enumerate() {
                (n & 255 == 0).then(|| qos.check_deadline()).transpose()?; self.step(items[i].as_ref(), dist, true, qos)?;
            }
            self.q.1 = self.q.1.max(hi + 1); for (n, i) in (self.q.0..lo).enumerate() {
                (n & 255 == 0).then(|| qos.check_deadline()).transpose()?; self.step(items[i].as_ref(), dist, false, qos)?;
            }
            self.q.0 = self.q.0.max(lo); Ok(())
        };
        fn step(&mut self, item: Option<&'a (EqKey, WinNum)>, dist: bool, add: bool, qos: &QueryQos) -> DbResult<()> => {
            let Some((k, wn)) = item else { return Ok(()) }; let w = match (dist, add) {
                (false, _) => wn, (true, true) => {
                    if !self.freq.contains_key(k) { qos.try_alloc(eq_key_bytes(k))?; }
                    let e = self.freq.entry(k).or_insert((0, wn)); e.0 += 1; go!(ret e.0 > 1 => Ok(())); wn
                }
                (true, false) => {
                    let dead = self.freq.get_mut(k).and_then(|(c, w)| { *c -= 1; (*c == 0).then_some(*w) });
                    let Some(w) = dead else { return Ok(()) }; self.freq.remove(k); w
                }
            }; let d = if add { 1 } else { -1 }; self.c[0] += d; match w {
                WinNum::CountOnly => {}
                WinNum::Float(f) => {
                    (self.c[1], self.c[2]) = (self.c[1] + d, self.c[2] + d);
                    match Bd::try_from(*f) { Ok(bd) if add => self.f_exact += bd, Ok(bd) => self.f_exact -= bd, Err(_) => self.c[3] += d }
                }
                WinNum::Exact(val, is_i64) => { self.c[2] += d * i64::from(!*is_i64); if add { self.esum += val } else { self.esum -= val } }
            }
            Ok(())
        };
        fn finish(&self, avg: bool, wide: bool, dist: bool, sl: &[WinItem]) -> DbResult<D> => {
            let [cnt, fcnt, ni64, nf] = self.c; go!(ret cnt == 0 => Ok(D::Null));
            let f = if avg { "AVG" } else { "SUM" }; go!(ret fcnt == 0 => finalize_exact_window_agg(f, &self.esum, cnt as u64, ni64 == 0, wide));
            let s = if nf == 0 {
                let tot = &self.f_exact + &self.esum; let sgn = if tot.sign() == Sign::Minus { -1.0 } else { 1.0 };
                tot.to_f64().unwrap_or(sgn * f64::INFINITY)
            } else {
                let fv = |w: &WinNum| match w { WinNum::Float(x) => *x, WinNum::Exact(v, _) => v.to_f64().unwrap_or(0.0), _ => 0.0 };
                if dist { self.freq.values().map(|(_, w)| fv(w)).sum() } else { sl.iter().flatten().map(|(_, w)| fv(w)).sum() }
            }; Ok(D::Float64(if avg { s / cnt as f64 } else { s }))
        };
    }
}
type PartCacheKey = (Vec<String>, Vec<(String, bool, Option<bool>)>, bool, bool);
struct CachedPart { part: Vec<usize>, ok: Vec<Vec<D>>, peers: Peers }
struct PartCtx<'a>(&'a QueryQos, &'a Frame, &'a [usize], &'a Peers, &'a [Vec<D>], &'a [OrderSpec]);
impl<'a> PartCtx<'a> {
    fns! {
        fn bounds(&self, pos: usize) -> DbResult<Option<(usize, usize)>> => {
            let plen = self.2.len(); let ge = |g: (usize, usize), s: bool| (if s { g.0 } else { g.1 }) as isize;
            let peer = |s: bool| ge(self.3.0[self.3.1[pos]], s); let resolve = |b: &Bound, s: bool| -> DbResult<isize> {
                Ok(match b {
                    Bound::Unb(true) => 0, Bound::Unb(false) => plen as isize - 1, Bound::Off(off) => match self.1.0 {
                        Wfu::Rows => (pos as isize).saturating_add(*off), Wfu::Range => peer(s),
                        Wfu::Groups => match (self.3.1[pos] as isize).saturating_add(*off) {
                            tg if tg < 0 => -isize::from(!s), tg => self.3.0.get(tg as usize).map_or(plen as isize - isize::from(!s), |&g| ge(g, s)),
                        },
                    }, Bound::Range(delta, prec) => {
                        let cur = &self.4[pos][0]; go!(ret cur.is_null() => Ok(peer(s))); let os @ (asc, nf, _) = self.5[0]; let sub = asc == *prec;
                        let tgt = match (cur, delta) {
                            (D::Int64(c), D::Int64(d)) => {
                                let w = *c as i128 + if sub { -(*d as i128) } else { *d as i128 }; Ok(D::Decimal(Dec::from(w)))
                            }
                            _ => match ex::eval_arithmetic(cur, &if sub { Minus } else { Plus }, delta) { Ok(t) => Ok(t), Err(Oor(_)) => Err(sub), Err(e) => return Err(e) },
                        }; let pp = self.4.partition_point(|rk| match (&rk[0], &tgt) {
                            (k, _) if k.is_null() => nf.unwrap_or(asc), (k, Ok(t)) => cmp_one(k, t, os) < if s { Equal } else { Greater },
                            (_, Err(uf)) => asc != *uf,
                        }) as isize; pp - isize::from(!s)
                    }
                })
            }; let (lo, hi) = (resolve(&self.1.1, true)?.max(0) as usize, resolve(&self.1.2, false)?);
            let hi_c = (hi as usize).min(plen - 1); Ok((hi >= 0 && lo <= hi_c).then_some((lo, hi_c)))
        };
        fn run(&self, out: &mut [D], mut f: impl FnMut(usize, usize) -> DbResult<D>) -> DbResult<()> => {
            for (pos, &ri) in self.2.iter().enumerate() { (pos & 255 == 0).then(|| self.0.check_deadline()).transpose()?; out[ri] = f(pos, ri)?; }
            Ok(())
        };
        fn framed(
            &self, out: &mut [D], empty: D, mut f: impl FnMut(usize, usize) -> DbResult<D>,
        ) -> DbResult<()> => self.run(out, |pos, _| match self.bounds(pos)? { Some((lo, hi)) => f(lo, hi), None => Ok(empty.clone()) });
        // P2-2 + Wave 6: Flat `Vec<i128>` + `Vec<u64>` prefix-sum fast path for non-DISTINCT
        // `Int64` and fixed-scale `Decimal` (`scale <= 18`) SUM/AVG without BigDecimal or String parsing.
        fn fast_exact_prefix(&self, avg: bool, vs: &[D], fm: &[bool], out: &mut [D]) -> DbResult<bool> => {
            const POW10: [i128; 19] = [
                1, 10, 100, 1_000, 10_000, 100_000, 1_000_000, 10_000_000, 100_000_000, 1_000_000_000,
                10_000_000_000, 100_000_000_000, 1_000_000_000_000, 10_000_000_000_000, 100_000_000_000_000,
                1_000_000_000_000_000, 10_000_000_000_000_000, 100_000_000_000_000_000, 1_000_000_000_000_000_000,
            ];
            let (mut all_int, mut max_scale) = (true, 0u32);
            for (p, rv) in vs.iter().enumerate() {
                go!(cont (!fm.is_empty() && !fm[p]) || rv.is_null());
                match rv {
                    D::Int64(_) => {}
                    D::Decimal(d) if d.scale() <= 18 => { all_int = false; max_scale = max_scale.max(d.scale()); }
                    _ => return Ok(false),
                }
            }
            self.0.try_alloc(((vs.len() + 1) as u64).saturating_mul(24))?;
            let (mut ps, mut pc) = (vec![0i128; vs.len() + 1], vec![0u64; vs.len() + 1]);
            for (p, rv) in vs.iter().enumerate() {
                (p & 255 == 0).then(|| self.0.check_deadline()).transpose()?;
                (ps[p + 1], pc[p + 1]) = (ps[p], pc[p]);
                go!(cont (!fm.is_empty() && !fm[p]) || rv.is_null());
                let scaled = match rv {
                    D::Int64(v) => (*v as i128).checked_mul(POW10[max_scale as usize]),
                    D::Decimal(d) => d.mantissa().checked_mul(POW10[(max_scale - d.scale()) as usize]),
                    _ => unreachable!(),
                };
                let Some(ns) = scaled.and_then(|v| ps[p].checked_add(v)) else { return Ok(false) };
                (ps[p + 1], pc[p + 1]) = (ns, pc[p] + 1);
            }
            let f = if avg { "AVG" } else { "SUM" };
            self.framed(out, D::Null, |lo, hi| {
                let cnt = pc[hi + 1] - pc[lo];
                go!(ret cnt == 0 => Ok(D::Null));
                let Some(s) = ps[hi + 1].checked_sub(ps[lo]) else {
                    let diff = Bd::from(ps[hi + 1]) - Bd::from(ps[lo]);
                    let bd = if max_scale == 0 { diff } else { diff / Bd::from(POW10[max_scale as usize]) };
                    return finalize_exact_window_agg(f, &bd, cnt, all_int, false);
                };
                let d = Dec::try_from_i128_with_scale(s, max_scale).ok();
                let v = if !avg {
                    if all_int {
                        i64::try_from(s).map(D::Int64).ok().or_else(|| d.map(|x| D::Decimal(x.normalize())))
                    } else {
                        d.map(D::Decimal)
                    }
                } else {
                    d.and_then(|x| x.checked_div(Dec::from(cnt))).map(D::Decimal)
                };
                v.map_or_else(|| {
                    let bd = if max_scale == 0 { Bd::from(s) } else { Bd::new(s.into(), max_scale as i64) };
                    finalize_exact_window_agg(f, &bd, cnt, all_int, false)
                }, Ok)
            })?;
            Ok(true)
        };
    }
}
fns! {
    fn dbytes(d: &D) -> u64 => approx_row_bytes(std::slice::from_ref(d));
    fn eq_key_bytes(k: &EqKey) -> u64 => match k { EqKey::Val(d) => dbytes(d), EqKey::Gbk(b) => 56 + b.len() as u64 };
    pub fn projection_has_window(items: &[SelectItem]) -> bool => items.iter().any(|i| match i {
        UnnamedExpr(e) | ExprWithAlias { expr: e, .. } | ExprWithAliases { expr: e, .. } => expr_has_window(e), _ => false,
    });
    pub fn expr_has_window(expr: &Expr) -> bool => ex::expr_any_no_subquery(expr, &|e| matches!(e, Expr::Function(f) if f.over.is_some()));
    pub fn validate_window_projection(items: &[SelectItem]) -> DbResult<()> => {
        for item in items {
            let (UnnamedExpr(e) | ExprWithAlias { expr: e, .. } | ExprWithAliases { expr: e, .. }) = item else { continue };
            let err: std::cell::RefCell<Option<simpledb_common::DbError>> = std::cell::RefCell::new(None);
            let _ = ex::expr_any_no_subquery(e, &|sub| {
                if let Expr::Function(f) = sub && let Some(ref over) = f.over {
                    match over {
                        WindowType::WindowSpec(spec) => {
                            let fname = ex::object_name_last(&f.name).to_ascii_uppercase();
                            let ok_fn = matches!(
                                fname.as_str(),
                                "ROW_NUMBER" | "RANK" | "DENSE_RANK" | "NTILE" | "LAG" | "LEAD"
                                    | "COUNT" | "SUM" | "AVG" | "MIN" | "MAX"
                                    | "FIRST_VALUE" | "LAST_VALUE" | "NTH_VALUE"
                                    | "PERCENT_RANK" | "CUME_DIST"
                            );
                            if !ok_fn {
                                *err.borrow_mut() = Some(Unsup(format!("unsupported window function {fname}")));
                                return true;
                            }
                            if let Err(e) = compile_frame(spec) {
                                *err.borrow_mut() = Some(e);
                                return true;
                            }
                        }
                        WindowType::NamedWindow(_) => {
                            *err.borrow_mut() = Some(Unsup("named WINDOW clause is not supported".into()));
                            return true;
                        }
                    }
                }
                false
            });
            if let Some(e) = err.into_inner() { return Err(e); }
        }
        Ok(())
    };
    pub fn evaluate_windows(
        projection: &mut [SelectItem], rows: &mut [Row], scope: &mut RowScope, col_types: &mut Vec<Dt>, qos: &QueryQos,
    ) -> DbResult<()> => {
        let mut win_funcs = Vec::new(); for item in projection.iter_mut() {
            let (UnnamedExpr(e) | ExprWithAlias { expr: e, .. } | ExprWithAliases { expr: e, .. }) = item else { continue };
            let _ = ex::expr_visit_no_subquery_mut(e, &mut |sub| {
                if let Expr::Function(f) = sub && f.over.is_some() {
                    let s = format!("__win_{}", win_funcs.len()); win_funcs.push((s.clone(), f.clone()));
                    *sub = Expr::Identifier(Ident::new(s)); return Ok(false);
                }
                Ok(true)
            });
        }
        let mut part_cache: HashMap<PartCacheKey, Vec<CachedPart>> = HashMap::new();
        for (col_name, func) in win_funcs {
            qos.check_deadline()?; let (vals, collation, wty) = eval_single_window(&func, rows, scope, col_types, qos, &mut part_cache)?;
            for (i, v) in vals.iter().enumerate() { (i & 255 == 0).then(|| qos.check_deadline()).transpose()?; qos.try_alloc(dbytes(v))?; }
            let index = col_types.len(); scope.bindings.push(ColumnBinding { table_alias: None, col_name, index, collation });
            col_types.push(wty); rows.iter_mut().zip(vals).for_each(|(r, v)| r.push(v));
        }
        Ok(())
    };
    fn compile_frame(spec: &WindowSpec) -> DbResult<Frame> => {
        let Some(ref f) = spec.window_frame else {
            let (u, e) = if spec.order_by.is_empty() { (Wfu::Rows, Bound::Unb(false)) } else { (Wfu::Range, Bound::Off(0)) };
            return Ok((u, Bound::Unb(true), e));
        }; let (u, sem) = (f.units, |m: &str| Sem(m.into()));
        go!(ret matches!(u, Wfu::Groups) && spec.order_by.is_empty() => Err(sem("GROUPS window frame requires ORDER BY")));
        let res = |b: &Wfb| -> DbResult<Bound> {
            let (prec, e) = match b {
                Wfb::CurrentRow => return Ok(Bound::Off(0)), Wfb::Preceding(None) => return Ok(Bound::Unb(true)),
                Wfb::Following(None) => return Ok(Bound::Unb(false)), Wfb::Preceding(Some(e)) => (true, e), Wfb::Following(Some(e)) => (false, e),
            }; let d = ex::eval_expr(e, &[], &RowScope::default())?;
            go!(ret d.is_null() => Err(sem("window frame bound cannot be NULL"))); if matches!(u, Wfu::Range) {
                go!(ret spec.order_by.len() != 1 => Err(sem("numeric RANGE frame requires exactly one ORDER BY expression")));
                go!(ret d.as_f64().is_none_or(|x| x < 0.0 || !x.is_finite()) => Err(sem("RANGE frame offset must be a non-negative number")));
                return Ok(Bound::Range(d, prec));
            }
            let off = d.as_i64().filter(|&x| x >= 0).ok_or_else(|| sem("window frame offset must be a non-negative integer"))?;
            Ok(Bound::Off(off.min(isize::MAX as i64) as isize * if prec { -1 } else { 1 }))
        }; Ok((u, res(&f.start_bound)?, f.end_bound.as_ref().map_or(Ok(Bound::Off(0)), res)?))
    };
    fn parse_win_num(raw: &D, dist: bool, col: C, wide: &mut bool) -> WinItem => {
        // BUG-39f: Always unwrap JSON scalar values (including for WideDecimal paths).
        let jv = match raw {
            D::Null => return None, D::Jsonb(j) if j.as_ref().object_len().is_none()
                && j.as_ref().array_len().is_none() => { let d = j.as_ref().to_datum(); go!(ret d.is_null() => None); Some(d) }
            _ => None,
        }; let v = jv.as_ref().unwrap_or(raw); *wide |= matches!(v, D::WideDecimal(_)); let wn = match v {
            D::Float64(f) => WinNum::Float(*f), D::Int64(i) => WinNum::Exact(Bd::from(*i), true),
            o => o.as_big_decimal().map(|val| WinNum::Exact(val, false)).or_else(|| o.as_f64().map(WinNum::Float))
                .unwrap_or_else(|| WinNum::Exact(Bd::from(0), false)),
        }; Some((if dist { EqKey::from_datum(v, col) } else { EqKey::Val(D::Null) }, wn))
    };
    fn finalize_exact_window_agg(f: &str, s: &Bd, n: u64, ai: bool, w: bool) -> DbResult<D> => {
        let avg = f == "AVG"; go!(ret w => Ok(D::exact_decimal(if avg { (s / Bd::from(n)).round(38).normalized() } else { s.clone() })));
        let q = avg.then(|| (s / Bd::from(n)).with_scale_round(28, RoundingMode::HalfEven)); let tgt = q.as_ref().unwrap_or(s);
        let exact = |x: &Bd| (x.digits() <= 29 && (0..=28).contains(&x.fractional_digit_count()))
            .then(|| Dec::from_str_exact(&x.to_plain_string()).ok())?;
        let norm = tgt.normalized(); let id = (norm.digits() as i128 - i128::from(norm.fractional_digit_count())).max(0);
        let tag = if avg { "AVG" } else { "DECIMAL" }; let dec = exact(tgt).or_else(|| exact(&norm)).or_else(|| (id <= 29).then(|| {
            (0..=(28 - id as i64).clamp(0, 28)).rev().find_map(|sc| {
                Dec::from_str_exact(&tgt.with_scale_round(sc, RoundingMode::HalfEven).to_plain_string()).ok()
            })
        })?).ok_or_else(|| Oor(format!("window aggregate {tag} overflow")))?;
        Ok(if !avg && ai { dec.to_i64().map(D::Int64).unwrap_or_else(|| D::Decimal(dec.normalize())) } else { D::Decimal(dec) })
    };
    fn eval_single_window(
        func: &Function, rows: &[Row], scope: &RowScope, col_types: &[Dt], qos: &QueryQos,
        part_cache: &mut HashMap<PartCacheKey, Vec<CachedPart>>,
    ) -> DbResult<(Vec<D>, C, Dt)> => {
        let (n, fname) = (rows.len(), ex::object_name_last(&func.name).to_ascii_uppercase()); let args = ex::fn_arg_exprs(&func.args);
        let is_dist = matches!(&func.args, FunctionArguments::List(l) if l.duplicate_treatment == Some(DuplicateTreatment::Distinct));
        let is_agg = matches!(fname.as_str(), "COUNT" | "SUM" | "AVG" | "MIN" | "MAX");
        go!(ret (is_dist || func.filter.is_some()) && !is_agg => Err(Unsup(format!(
            "{} is not supported for window function '{fname}'", if is_dist { "DISTINCT" } else { "FILTER" }
        )))); go!(ret func.null_treatment == Some(NullTreatment::IgnoreNulls) =>
            Err(Unsup(format!("IGNORE NULLS is not supported for window function '{fname}'"))));
        let Some(WindowType::WindowSpec(spec)) = &func.over else { return Err(Unsup(format!("window specification: {:?}", func.over))); };
        go!(ret spec.window_name.is_some() => Err(Unsup("named window reference in OVER (...) is not supported".into())));
        let a0 = args.first().filter(|e| !matches!(e, Expr::Wildcard(_)));
        let a0_col = args.first().map_or(C::Utf8mb4Bin, |e| ex::expr_collation(e, scope));
        let a0_fast = a0.and_then(|e| ex::try_resolve_col(e, scope));
        let keeps = matches!(fname.as_str(), "MIN" | "MAX" | "FIRST_VALUE" | "LAST_VALUE" | "LAG" | "LEAD");
        let out_col = if keeps { a0_col } else { C::Utf8mb4Bin }; let wty = match fname.as_str() {
            "ROW_NUMBER" | "RANK" | "DENSE_RANK" | "NTILE" | "COUNT" => Dt::BigInt,
            _ if keeps => a0_fast.and_then(|ci| col_types.get(ci).cloned()).unwrap_or(Dt::Double), _ => Dt::Double,
        }; let mut out = vec![D::Null; n]; go!(ret n == 0 => Ok((out, out_col, wty))); let frame = compile_frame(spec)?;
        let os: Vec<OrderSpec> = spec.order_by.iter().map(|o| (
            !matches!(o.options.sort, Some(OrderBySort::Desc)), o.options.nulls_first, ex::expr_collation(&o.expr, scope),
        )).collect();
        let need_peers = matches!(frame.0, Wfu::Range | Wfu::Groups)
            || matches!(fname.as_str(), "RANK" | "DENSE_RANK" | "PERCENT_RANK" | "CUME_DIST");
        let need_range_keys = matches!(frame.1, Bound::Range(..)) || matches!(frame.2, Bound::Range(..));
        let cache_key: PartCacheKey = (
            spec.partition_by.iter().map(ToString::to_string).collect(),
            spec.order_by.iter().map(|o| (o.expr.to_string(), matches!(o.options.sort, Some(OrderBySort::Desc)), o.options.nulls_first)).collect(),
            need_peers,
            need_range_keys,
        );
        if !part_cache.contains_key(&cache_key) {
            // BUG-34: Partition using EqKey so Bool(true) == Int64(1) and GbkChineseCi never collides.
            let raw_parts: Vec<Vec<usize>> = if spec.partition_by.is_empty() { vec![(0..n).collect()] } else {
                let pcols: Vec<_> = spec.partition_by.iter().map(|e| ex::expr_collation(e, scope)).collect();
                let mut pgroups: Vec<Vec<usize>> = Vec::new(); let mut pkeys: Vec<Vec<D>> = Vec::new();
                let mut map = HashMap::<Vec<EqKey>, usize>::new(); let mut col_flags = vec![0u8; pcols.len()];
                let mut exact = false; for (idx, row) in rows.iter().enumerate() {
                    (idx & 255 == 0).then(|| qos.check_deadline()).transpose()?;
                    let (mut raw_k, mut pkb) = (Vec::with_capacity(spec.partition_by.len()), 64u64);
                    for e in &spec.partition_by {
                        let d = ex::eval_expr(e, row, scope)?; pkb = pkb.saturating_add(dbytes(&d));
                        raw_k.push(d);
                    }
                    let hit_exact = ex::update_exact_col_flags(&raw_k, &pcols, &mut col_flags);
                    if !exact && hit_exact {
                        exact = true; map.clear(); if pkeys.is_empty() && !pgroups.is_empty() {
                            pkeys.reserve(pgroups.len()); for (gi, g) in pgroups.iter().enumerate() {
                                if (gi & 255) == 0 { qos.check_deadline()?; }
                                let rep = &rows[g[0]]; let mut k = Vec::with_capacity(spec.partition_by.len());
                                for e in &spec.partition_by { k.push(ex::eval_expr(e, rep, scope)?); }
                                pkeys.push(k);
                            }
                        }
                    }
                    let gidx = if exact {
                        let mut found = None;
                        for (pi, ek) in pkeys.iter().enumerate() {
                            if (pi & 1023) == 0 { qos.check_deadline()?; }
                            if ek.iter().zip(&raw_k).zip(&pcols).all(|((a, b), &c)| ex::cmp_datum_collation(a, b, c) == Equal) {
                                found = Some(pi);
                                break;
                            }
                        }
                        found
                    } else {
                        let pk: Vec<EqKey> = raw_k.iter().zip(&pcols).map(|(d, &c)| EqKey::from_datum(d, c)).collect();
                        if let Some(&gi) = map.get(&pk) { Some(gi) } else { map.insert(pk, pgroups.len()); None }
                    }; match gidx {
                        Some(gi) => pgroups[gi].push(idx), None => { qos.try_alloc(pkb)?; if exact { pkeys.push(raw_k); } pgroups.push(vec![idx]); }
                    }
                }
                pgroups
            };
            let single_ord = (os.len() == 1 && !need_range_keys)
                .then(|| ex::try_resolve_col(&spec.order_by[0].expr, scope)).flatten();
            let mut built = Vec::with_capacity(raw_parts.len());
            for mut part_raw in raw_parts {
                let (part, ok) = if os.is_empty() { (part_raw, Vec::new()) } else if let Some(oci) = single_ord {
                    qos.check_deadline()?; part_raw.sort_by(|&a, &b| cmp_one(&rows[a][oci], &rows[b][oci], os[0])); (part_raw, Vec::new())
                } else {
                    let mut keyed = Vec::with_capacity(part_raw.len()); for (i, ri) in part_raw.into_iter().enumerate() {
                        (i & 255 == 0).then(|| qos.check_deadline()).transpose()?; let ks: Vec<_> = spec.order_by.iter()
                            .map(|o| ex::eval_expr(&o.expr, &rows[ri], scope)).collect::<DbResult<_>>()?;
                        qos.try_alloc(approx_row_bytes(&ks))?; keyed.push((ri, ks));
                    }
                    keyed.sort_by(|a, b| cmp_slices(&a.1, &b.1, &os)); keyed.into_iter().unzip()
                };
                let (plen, mut gb, mut rg) = (part.len(), Vec::new(), Vec::new());
                if need_peers {
                    rg.resize(plen, 0); let eq = |a: usize, b: usize| os.is_empty() || match single_ord {
                        Some(i) => cmp_one(&rows[part[a]][i], &rows[part[b]][i], os[0]) == Equal, None => cmp_slices(&ok[a], &ok[b], &os) == Equal,
                    }; let mut gs = 0; while gs < plen {
                        let mut ge = gs; while ge + 1 < plen && eq(gs, ge + 1) { ge += 1; }
                        rg[gs..=ge].fill(gb.len()); gb.push((gs, ge)); gs = ge + 1;
                    }
                }
                qos.try_alloc(
                    (part.len() as u64).saturating_mul(8)
                        .saturating_add((gb.len() as u64).saturating_mul(16))
                        .saturating_add((rg.len() as u64).saturating_mul(8))
                        .saturating_add(64),
                )?;
                built.push(CachedPart { part, ok, peers: (gb, rg) });
            }
            part_cache.insert(cache_key.clone(), built);
        }
        let cached_parts = &part_cache[&cache_key];
        for cp in cached_parts {
            let (part, plen) = (&cp.part, cp.part.len());
            let a0_vals = if a0_fast.is_some() || a0.is_some() {
                let mut vs = Vec::with_capacity(part.len()); for (i, &ri) in part.iter().enumerate() {
                    (i & 255 == 0).then(|| qos.check_deadline()).transpose()?; let v = match (a0_fast, a0) {
                        (Some(ci), _) => rows[ri][ci].clone(), (None, Some(e)) => ex::eval_expr(e, &rows[ri], scope)?, _ => unreachable!(),
                    }; qos.try_alloc(dbytes(&v))?; vs.push(v);
                }
                Some(vs)
            } else { None }; let fmask = func.filter.as_deref().map(|fe| part.iter().enumerate().map(|(p, &ri)| {
                (p & 255 == 0).then(|| qos.check_deadline()).transpose()?; ex::eval_predicate(fe, &rows[ri], scope)
            }).collect::<DbResult<Vec<_>>>()).transpose()?.unwrap_or_default(); let cx = PartCtx(qos, &frame, part, &cp.peers, &cp.ok, &os);
            let inc = |p: usize| fmask.is_empty() || fmask[p]; let req = || a0_vals.as_ref().ok_or_else(|| Sem(format!("{fname} requires argument")));
            match fname.as_str() {
                "ROW_NUMBER" => cx.run(&mut out, |p, _| Ok(D::Int64(p as i64 + 1)))?,
                "RANK" => cx.run(&mut out, |p, _| Ok(D::Int64(cx.3.0[cx.3.1[p]].0 as i64 + 1)))?,
                "DENSE_RANK" => cx.run(&mut out, |p, _| Ok(D::Int64(cx.3.1[p] as i64 + 1)))?,
                "PERCENT_RANK" => cx.run(&mut out, |p, _| {
                    let r = if plen <= 1 { 0.0 } else { cx.3.0[cx.3.1[p]].0 as f64 / (plen - 1) as f64 };
                    Ok(D::Float64(r))
                })?,
                "CUME_DIST" => cx.run(&mut out, |p, _| {
                    let c = (cx.3.0[cx.3.1[p]].1 + 1) as f64 / plen as f64;
                    Ok(D::Float64(c))
                })?, "NTILE" => {
                    let d = args.first().ok_or_else(|| Sem("NTILE requires argument".into()))?;
                    let b = ex::eval_expr(d, &rows[cx.2[0]], scope)?.as_i64().filter(|&x| x >= 1)
                        .ok_or_else(|| Sem("NTILE argument must be a positive integer".into()))?
                        as usize;
                    let (base, rem) = (plen / b, plen % b); let split = rem * (base + 1); cx.run(&mut out, |p, _| {
                        let bi = if p < split { p / (base + 1) } else { rem + (p - split) / base }; Ok(D::Int64(bi as i64 + 1))
                    })?;
                }
                "LAG" | "LEAD" => {
                    let vs = a0_vals.as_ref().ok_or_else(|| { Sem(format!("{fname} requires expression argument")) })?; cx.run(&mut out, |pos, ri| {
                        let off = match args.get(1) {
                            None => 1, Some(oe) => {
                                let od = ex::eval_expr(oe, &rows[ri], scope)?; go!(ret od.is_null() => Ok(D::Null));
                                od.as_i64().filter(|&x| x >= 0).ok_or_else(|| {
                                    Sem(format!("{fname} offset must be a non-negative integer"))
                                })? as usize
                            }
                        }; let tp = if fname == "LAG" { pos.checked_sub(off) } else { pos.checked_add(off).filter(|&p| p < plen) };
                        match tp { Some(p) => Ok(vs[p].clone()), None => args.get(2).map_or(Ok(D::Null), |e| ex::eval_expr(e, &rows[ri], scope)) }
                    })?;
                }
                "COUNT" if !is_dist => {
                    let mut pref = vec![0i64; plen + 1]; for p in 0..plen {
                        (p & 255 == 0).then(|| qos.check_deadline()).transpose()?;
                        let h = inc(p) && a0_vals.as_ref().is_none_or(|vs| !vs[p].is_null()); pref[p + 1] = pref[p] + i64::from(h);
                    }
                    cx.framed(&mut out, D::Int64(0), |l, h| Ok(D::Int64(pref[h + 1] - pref[l])))?;
                }
                "COUNT" | "SUM" | "AVG" => {
                    let (cnt_op, avg) = (fname == "COUNT", fname == "AVG"); let vs = a0_vals.as_ref().ok_or_else(|| if cnt_op {
                        Syn("COUNT(DISTINCT *) is invalid".into())
                    } else { Sem(format!("{fname} requires argument")) })?; go!(cont !cnt_op && !is_dist && cx.fast_exact_prefix(avg, vs, &fmask, &mut out)?);
                    let (mut wide, mut items) = (false, Vec::with_capacity(vs.len()));
                    let exact_dist = if is_dist {
                        let mut col_flags = vec![0u8; 1];
                        let col_slice = [a0_col];
                        vs.iter().any(|v| ex::update_exact_col_flags(std::slice::from_ref(v), &col_slice, &mut col_flags))
                    } else {
                        false
                    };
                    let mut eq_classes: Vec<D> = Vec::new(); let mut class_key = |v: &D| -> DbResult<EqKey> {
                        for (ci, c) in eq_classes.iter().enumerate() {
                            if (ci & 1023) == 0 { qos.check_deadline()?; }
                            if ex::cmp_datum_collation(c, v, a0_col) == Equal { return Ok(EqKey::Val(D::Int64(ci as i64))); }
                        }
                        qos.try_alloc(dbytes(v) + 24)?;
                        let id = eq_classes.len() as i64; eq_classes.push(v.clone()); Ok(EqKey::Val(D::Int64(id)))
                    }; for (p, v) in vs.iter().enumerate() {
                        (p & 255 == 0).then(|| qos.check_deadline()).transpose()?; let it = if !inc(p) { None } else if cnt_op {
                            if v.is_null() { None } else {
                                let k = if exact_dist { class_key(v)? } else { EqKey::from_datum(v, a0_col) };
                                Some((k, WinNum::CountOnly))
                            }
                        } else {
                            match parse_win_num(v, is_dist && !exact_dist, a0_col, &mut wide) {
                                Some((k, wn)) => {
                                    if exact_dist {
                                        let eff = match v {
                                            D::Jsonb(j) if j.as_ref().object_len().is_none() && j.as_ref().array_len().is_none() => Some(j.as_ref().to_datum()),
                                            _ => None,
                                        };
                                        Some((class_key(eff.as_ref().unwrap_or(v))?, wn))
                                    } else { Some((k, wn)) }
                                }
                                None => None,
                            }
                        }; if it.is_some() { qos.try_alloc(dbytes(v))?; }
                        items.push(it);
                    }
                    let (mut acc, empty) = (WinSumAcc::default(), if cnt_op { D::Int64(0) } else { D::Null }); cx.framed(&mut out, empty, |lo, hi| {
                        acc.slide(lo, hi, is_dist, &items, qos)?; if cnt_op { Ok(D::Int64(acc.c[0])) }
                        else { acc.finish(avg, wide, is_dist, &items[lo..=hi]) }
                    })?;
                }
                "FIRST_VALUE" | "LAST_VALUE" => {
                    let (vs, first) = (req()?, fname == "FIRST_VALUE");
                    cx.framed(&mut out, D::Null, |l, h| Ok(vs[if first { l } else { h }].clone()))?;
                }
                "NTH_VALUE" => {
                    let vs = req()?;
                    let n_expr = args.get(1).ok_or_else(|| Sem("NTH_VALUE requires 2 arguments".into()))?;
                    cx.run(&mut out, |pos, ri| {
                        let Some((l, h)) = cx.bounds(pos)? else {
                            return Ok(D::Null);
                        };
                        let n_val = ex::eval_expr(n_expr, &rows[ri], scope)?;
                        let n = match n_val {
                            D::Null => 0usize,
                            v => {
                                let i = v.as_i64().filter(|&x| x >= 1).ok_or_else(|| Sem("NTH_VALUE N must be a positive integer".into()))?;
                                usize::try_from(i).unwrap_or(usize::MAX)
                            }
                        };
                        Ok(if n == 0 {
                            D::Null
                        } else {
                            l.checked_add(n - 1).filter(|&idx| idx <= h).map_or(D::Null, |idx| vs[idx].clone())
                        })
                    })?;
                }
                "MIN" | "MAX" => {
                    let (vs, keep) = (req()?, if fname == "MIN" { Less } else { Greater }); let (mut dq, mut rp, mut plo) = (VecDeque::new(), 0, 0);
                    cx.framed(&mut out, D::Null, |lo, hi| {
                        if lo < plo || hi + 1 < rp || rp < lo { dq.clear(); rp = lo; }
                        plo = lo; while rp <= hi {
                            (rp & 255 == 0).then(|| qos.check_deadline()).transpose()?; if inc(rp) && !vs[rp].is_null() {
                                while dq.back().is_some_and(|&b| { ex::cmp_datum_collation(&vs[b], &vs[rp], a0_col) != keep }) { dq.pop_back(); }
                                dq.push_back(rp);
                            }
                            rp += 1;
                        }
                        while dq.front().is_some_and(|&f| f < lo) { dq.pop_front(); }
                        Ok(dq.front().map_or(D::Null, |&i| vs[i].clone()))
                    })?;
                }
                other => return Err(Unsup(format!("window function '{other}'"))),
            }
        }
        Ok((out, out_col, wty))
    };
    fn cmp_one(va: &D, vb: &D, (asc, nf, col): OrderSpec) -> Ordering => {
        let (o, fwd) = match (va.is_null(), vb.is_null()) {
            (true, true) => return Equal, (true, false) => (Less, nf.unwrap_or(asc)), (false, true) => (Greater, nf.unwrap_or(asc)),
            // BUG-99 / BUG-105 / R6-Q6: strict total order for sort_by and peer grouping.
            (false, false) => (ex::cmp_datum_sort(va, vb, col), asc),
        }; if fwd { o } else { o.reverse() }
    };
    fn cmp_slices(a: &[D], b: &[D], specs: &[OrderSpec]) -> Ordering => a.iter().zip(b).zip(specs).map(|((x, y), &s)| cmp_one(x, y, s))
            .find(|&o| o != Equal).unwrap_or(Equal);
}
#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;
    #[test]
    fn i256_prefix_sum_and_avg_exact() {
        let d5 = Dec::from_str("50000000000000000000000000000").unwrap(); let b5 = Bd::from_str("50000000000000000000000000000").unwrap();
        let acc2 = &b5 + &b5; let acc4 = &(&acc2 + &-&b5) + &Bd::from(1);
        let f = finalize_exact_window_agg; assert_eq!(f("SUM", &(&acc4 - &b5), 3, false, false).unwrap(), D::Decimal(Dec::from(1)));
        assert!(matches!(f("SUM", &acc2, 2, false, false), Err(Oor(_)))); assert_eq!(f("AVG", &acc2, 2, false, false).unwrap(), D::Decimal(d5));
        let big = 9007199254740993i64; assert_eq!(f("AVG", &Bd::from(big), 1, true, false).unwrap(), D::Decimal(Dec::from(big)));
        let s = Bd::from_str("50000000000000000000000000000.0000").unwrap(); assert_eq!(f("SUM", &s, 1, false, false).unwrap(), D::Decimal(d5));
    }
}
