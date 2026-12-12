use std::cmp::Ordering; use std::collections::{HashMap, HashSet, VecDeque}; use rust_decimal::Decimal; use rust_decimal::prelude::ToPrimitive;
use simpledb_common::{Collation, DataType, Datum, DbError, DbResult, Row}; use sqlparser::ast::{
    BinaryOperator, DuplicateTreatment, Expr, Function, FunctionArguments, Ident, OrderByExpr, OrderBySort, SelectItem, WindowFrameBound, WindowFrameUnits, WindowSpec, WindowType, }; use crate::expr::{
    ColumnBinding, RowScope, cmp_datum_collation, eval_arithmetic, eval_expr, eval_predicate, expr_any_no_subquery,
    expr_collation, expr_visit_no_subquery_mut, fn_arg_exprs, normalize_datum_for_collation, object_name_last, try_resolve_col, };
pub fn projection_has_window(items: &[SelectItem]) -> bool {
    items.iter().any(|it| matches!(it, SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } | SelectItem::ExprWithAliases { expr: e, .. } if expr_has_window(e)))
}
pub fn expr_has_window(expr: &Expr) -> bool {
    expr_any_no_subquery(expr, &|e| matches!(e, Expr::Function(f) if f.over.is_some()))
}
fn extract_window_funcs_mut(expr: &mut Expr, out: &mut Vec<(String, Function)>) {
    let _ = expr_visit_no_subquery_mut(expr, &mut |e| {
        if let Expr::Function(f) = e && f.over.is_some() {
            let synth = format!("__win_{}", out.len());
            out.push((synth.clone(), f.clone()));
            *e = Expr::Identifier(Ident::new(synth));
            return Ok(false);
        }
        Ok(true)
    });
}
pub fn evaluate_windows(projection: &mut [SelectItem], rows: &mut [Row], scope: &mut RowScope, col_types: &mut Vec<DataType>, qos: &crate::qos::QueryQos) -> DbResult<()> {
    let mut win_funcs = Vec::new(); for item in projection.iter_mut() {
        if let SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } | SelectItem::ExprWithAliases { expr: e, .. } = item { extract_window_funcs_mut(e, &mut win_funcs); }
        } for (synth, func) in win_funcs { qos.check_deadline()?; let (vals, wcol) = eval_single_window(&func, rows, scope, qos)?;
        qos.try_alloc((vals.len() as u64).saturating_mul(32))?;
        let fname = object_name_last(&func.name).to_ascii_uppercase();
        let wty = match fname.as_str() {
            "ROW_NUMBER" | "RANK" | "DENSE_RANK" | "NTILE" | "COUNT" => DataType::BigInt,
            "MIN" | "MAX" | "FIRST_VALUE" | "LAST_VALUE" | "LAG" | "LEAD" => fn_arg_exprs(&func.args)
                .first()
                .and_then(|e| try_resolve_col(e, scope))
                .and_then(|ci| col_types.get(ci).cloned())
                .unwrap_or(DataType::Double),
            _ => DataType::Double,
        };
        scope.bindings.push(ColumnBinding { table_alias: None, col_name: synth, index: col_types.len(), collation: wcol });
        col_types.push(wty); for (row, val) in rows.iter_mut().zip(vals) { row.push(val); } } Ok(()) }
#[derive(Clone, Copy, PartialEq, Eq)]
enum FrameUnits { Rows, Range, Groups }
#[derive(Clone)]
enum ResolvedBound { UnboundedStart, UnboundedEnd, CurrentRow, RowsOffset(isize), GroupsOffset(isize), RangeOffset { delta: Datum, preceding: bool } }
struct CompiledFrame { units: FrameUnits, start: ResolvedBound, end: ResolvedBound }
fn compile_frame(spec: &WindowSpec) -> DbResult<CompiledFrame> { let Some(ref frame) = spec.window_frame else {
        return Ok(if spec.order_by.is_empty() { CompiledFrame { units: FrameUnits::Rows, start: ResolvedBound::UnboundedStart, end: ResolvedBound::UnboundedEnd } } else { CompiledFrame { units: FrameUnits::Range, start: ResolvedBound::UnboundedStart, end: ResolvedBound::CurrentRow } });
        }; let units = match frame.units { WindowFrameUnits::Rows => FrameUnits::Rows, WindowFrameUnits::Range => FrameUnits::Range, WindowFrameUnits::Groups => FrameUnits::Groups };
    if units == FrameUnits::Groups && spec.order_by.is_empty() { return Err(DbError::SemanticError("GROUPS window frame requires ORDER BY".into())); }
    let resolve = |b: &WindowFrameBound| -> DbResult<ResolvedBound> {
        match b { WindowFrameBound::CurrentRow => Ok(ResolvedBound::CurrentRow),
            WindowFrameBound::Preceding(None) => Ok(ResolvedBound::UnboundedStart),
            WindowFrameBound::Following(None) => Ok(ResolvedBound::UnboundedEnd),
            WindowFrameBound::Preceding(Some(e)) | WindowFrameBound::Following(Some(e)) => {
            let preceding = matches!(b, WindowFrameBound::Preceding(_)); let d = eval_expr(e, &[], &RowScope::default())?;
            if d.is_null() { return Err(DbError::SemanticError("window frame bound cannot be NULL".into())); }
            if units == FrameUnits::Range {
            if spec.order_by.len() != 1 { return Err(DbError::SemanticError("numeric RANGE frame requires exactly one ORDER BY expression".into())); }
            if d.as_f64().is_none_or(|f| f < 0.0 || !f.is_finite()) { return Err(DbError::SemanticError("RANGE frame offset must be a non-negative number".into())); }
            Ok(ResolvedBound::RangeOffset { delta: d, preceding }) } else {
            let off = d.as_i64().ok_or_else(|| DbError::SemanticError("window frame offset must be an integer".into()))?;
            if off < 0 { return Err(DbError::SemanticError("window frame offset must be non-negative".into())); }
            let c = off.min(isize::MAX as i64) as isize;
            let signed = if preceding { -c } else { c };
            Ok(if units == FrameUnits::Groups { ResolvedBound::GroupsOffset(signed) } else { ResolvedBound::RowsOffset(signed) }) } } } };
    Ok(CompiledFrame { units, start: resolve(&frame.start_bound)?, end: match &frame.end_bound { Some(eb) => resolve(eb)?, None => ResolvedBound::CurrentRow } })
    }
struct TwoStackSum { front: Vec<(f64, f64)>, back: Vec<(f64, f64)> }
impl TwoStackSum { fn new() -> Self { Self { front: Vec::new(), back: Vec::new() } }
    fn clear(&mut self) { self.front.clear(); self.back.clear(); }
    fn push(&mut self, v: f64) { let acc = self.back.last().map_or(v, |&(_, s)| s + v); self.back.push((v, acc)); } fn pop(&mut self) {
        if self.front.is_empty() { while let Some((v, _)) = self.back.pop() { let acc = self.front.last().map_or(v, |&(_, s)| s + v); self.front.push((v, acc)); } }
        let _ = self.front.pop(); }
    fn sum(&self) -> f64 { self.front.last().map_or(0.0, |&(_, s)| s) + self.back.last().map_or(0.0, |&(_, s)| s) } }

/// Signed 256-bit two's-complement integer for exact fixed-scale Decimal prefix sums.
/// Any `Decimal` scaled up to `10^28` has magnitude `< 2^190`, so prefix sums over any
/// in-memory partition cannot overflow `I256`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct I256([u64; 4]);

impl I256 {
    const ZERO: Self = Self([0; 4]);

    #[inline]
    fn wrapping_add(self, rhs: Self) -> Self {
        let mut out = [0u64; 4];
        let mut carry = 0u128;
        for i in 0..4 {
            let sum = (self.0[i] as u128) + (rhs.0[i] as u128) + carry;
            out[i] = sum as u64;
            carry = sum >> 64;
        }
        Self(out)
    }

    #[inline]
    fn wrapping_neg(self) -> Self {
        Self([!self.0[0], !self.0[1], !self.0[2], !self.0[3]]).wrapping_add(Self([1, 0, 0, 0]))
    }

    #[inline]
    fn wrapping_sub(self, rhs: Self) -> Self {
        self.wrapping_add(rhs.wrapping_neg())
    }

    #[inline]
    fn abs_u256(self) -> (bool, [u64; 4]) {
        let neg = (self.0[3] >> 63) != 0;
        (neg, if neg { self.wrapping_neg().0 } else { self.0 })
    }

    fn from_decimal_at_scale(d: Decimal, target_scale: u32) -> Self {
        let shift = target_scale.saturating_sub(d.scale());
        let m = d.mantissa();
        let neg = m < 0;
        let mag = m.unsigned_abs();
        let mut u = [mag as u64, (mag >> 64) as u64, 0, 0];
        if shift > 0 {
            let s1 = shift.min(19);
            u = mul_u256_u64(u, 10u64.pow(s1)).0;
            if shift > 19 {
                u = mul_u256_u64(u, 10u64.pow(shift - 19)).0;
            }
        }
        if neg { Self(u).wrapping_neg() } else { Self(u) }
    }
}

#[inline]
fn mul_u256_u64(a: [u64; 4], m: u64) -> ([u64; 4], u64) {
    let mut out = [0u64; 4];
    let mut carry = 0u128;
    for i in 0..4 {
        let prod = (a[i] as u128) * (m as u128) + carry;
        out[i] = prod as u64;
        carry = prod >> 64;
    }
    (out, carry as u64)
}

#[inline]
fn add_u256_u64(mut a: [u64; 4], v: u64) -> ([u64; 4], bool) {
    let mut carry = v as u128;
    for limb in &mut a {
        let sum = (*limb as u128) + carry;
        *limb = sum as u64;
        carry = sum >> 64;
        if carry == 0 { break; }
    }
    (a, carry != 0)
}

#[inline]
fn div_rem_u256_u64(a: [u64; 4], d: u64) -> ([u64; 4], u64) {
    let mut q = [0u64; 4];
    let mut rem = 0u128;
    let du = d as u128;
    for i in (0..4).rev() {
        let cur = (rem << 64) | (a[i] as u128);
        q[i] = (cur / du) as u64;
        rem = cur % du;
    }
    (q, rem as u64)
}

#[inline]
fn fits_96(a: [u64; 4]) -> bool {
    a[2] == 0 && a[3] == 0 && (a[1] >> 32) == 0
}

fn u256_to_decimal_exact(neg: bool, mut mag: [u64; 4], mut scale: u32) -> Option<Decimal> {
    if mag == [0; 4] {
        return Some(Decimal::from_parts(0, 0, 0, false, scale));
    }
    while scale > 0 && !fits_96(mag) {
        let (q, rem) = div_rem_u256_u64(mag, 10);
        if rem != 0 { return None; }
        mag = q;
        scale -= 1;
    }
    if !fits_96(mag) { return None; }
    Some(Decimal::from_parts(mag[0] as u32, (mag[0] >> 32) as u32, mag[1] as u32, neg, scale))
}

fn u256_to_decimal_rounded(neg: bool, mut mag: [u64; 4], mut scale: u32, mut sticky: bool) -> Option<Decimal> {
    if mag == [0; 4] {
        return Some(Decimal::from_parts(0, 0, 0, false, scale));
    }
    let mut last_digit = 0u64;
    let mut shifted = false;
    while scale > 0 && !fits_96(mag) {
        if shifted && last_digit != 0 { sticky = true; }
        let (q, rem) = div_rem_u256_u64(mag, 10);
        mag = q;
        last_digit = rem;
        scale -= 1;
        shifted = true;
    }
    if shifted {
        let round_up = last_digit > 5 || (last_digit == 5 && (sticky || (mag[0] & 1) != 0));
        if round_up {
            let (inc, ov) = add_u256_u64(mag, 1);
            if ov { return None; }
            mag = inc;
            if !fits_96(mag) {
                if scale == 0 { return None; }
                let (q, rem) = div_rem_u256_u64(mag, 10);
                mag = q;
                scale -= 1;
                if rem > 5 || (rem == 5 && (mag[0] & 1) != 0) {
                    let (inc2, _) = add_u256_u64(mag, 1);
                    mag = inc2;
                }
            }
        }
    }
    if !fits_96(mag) { return None; }
    Some(Decimal::from_parts(mag[0] as u32, (mag[0] >> 32) as u32, mag[1] as u32, neg, scale))
}

fn i256_avg_to_decimal(sum: I256, scale: u32, cnt: u64) -> Option<Decimal> {
    let (neg, mag) = sum.abs_u256();
    if let Some(d_sum) = u256_to_decimal_exact(neg, mag, scale)
        && let Some(avg) = d_sum.checked_div(Decimal::from(cnt))
    {
        return Some(avg);
    }
    let (mut q, mut rem) = div_rem_u256_u64(mag, cnt);
    let mut s = scale;
    let cnt128 = cnt as u128;
    while rem != 0 && s < 28 {
        let (q10, ov) = mul_u256_u64(q, 10);
        if ov != 0 { break; }
        let rem10 = (rem as u128) * 10;
        let digit = (rem10 / cnt128) as u64;
        let new_rem = (rem10 % cnt128) as u64;
        let (cand, ov2) = add_u256_u64(q10, digit);
        if ov2 || !fits_96(cand) { break; }
        q = cand;
        rem = new_rem;
        s += 1;
    }
    let sticky = if fits_96(q) {
        if rem != 0 {
            let twice_rem = (rem as u128) * 2;
            if twice_rem > cnt128 || (twice_rem == cnt128 && (q[0] & 1) != 0) {
                let (inc, ov) = add_u256_u64(q, 1);
                if ov { return None; }
                q = inc;
            }
        }
        false
    } else {
        rem != 0
    };
    u256_to_decimal_rounded(neg, q, s, sticky)
}

enum WinNum {
    Float(f64),
    Exact { dec: Decimal, is_i64: bool },
}

#[inline]
fn unwrap_win_datum(v: &Datum) -> Option<Datum> {
    if v.is_null() { return None; }
    if let Datum::Jsonb(j) = v && j.as_ref().object_len().is_none() && j.as_ref().array_len().is_none() {
        let d = j.as_ref().to_datum();
        return (!d.is_null()).then_some(d);
    }
    Some(v.clone())
}

#[inline]
fn classify_win_num(v: &Datum) -> WinNum {
    match v {
        Datum::Float64(f) => WinNum::Float(*f),
        Datum::Int64(i) => WinNum::Exact { dec: Decimal::from(*i), is_i64: true },
        Datum::Decimal(d) => WinNum::Exact { dec: *d, is_i64: false },
        other => {
            if let Some(d) = other.as_decimal() { WinNum::Exact { dec: d, is_i64: false } }
            else if let Some(f) = other.as_f64() { WinNum::Float(f) }
            else { WinNum::Exact { dec: Decimal::ZERO, is_i64: false } }
        }
    }
}

fn finalize_exact_window_agg(fname: &str, sum: I256, scale: u32, cnt: u64, all_i64: bool) -> DbResult<Datum> {
    if fname == "AVG" {
        let avg = i256_avg_to_decimal(sum, scale, cnt)
            .ok_or_else(|| DbError::DataOutOfRange("window aggregate AVG overflow".into()))?;
        return Ok(Datum::Decimal(avg));
    }
    let (neg, mag) = sum.abs_u256();
    let dec = u256_to_decimal_rounded(neg, mag, scale, false)
        .ok_or_else(|| DbError::DataOutOfRange("window aggregate DECIMAL overflow".into()))?;
    if all_i64 {
        Ok(dec.to_i64().map(Datum::Int64).unwrap_or_else(|| Datum::Decimal(dec.normalize())))
    } else {
        Ok(Datum::Decimal(dec))
    }
}
fn eval_single_window(func: &Function, rows: &[Row], scope: &RowScope, qos: &crate::qos::QueryQos) -> DbResult<(Vec<Datum>, Collation)> { let n = rows.len();
    let (fname, arg_exprs) = (object_name_last(&func.name).to_ascii_uppercase(), fn_arg_exprs(&func.args));
    let is_distinct = matches!(&func.args, FunctionArguments::List(l) if matches!(l.duplicate_treatment, Some(DuplicateTreatment::Distinct)));
    if is_distinct && !matches!(fname.as_str(), "COUNT" | "SUM" | "AVG" | "MIN" | "MAX") {
        return Err(DbError::Unsupported(format!("DISTINCT is not supported for window function '{fname}'")));
    }
    if func.filter.is_some() && !matches!(fname.as_str(), "COUNT" | "SUM" | "AVG" | "MIN" | "MAX") {
        return Err(DbError::Unsupported(format!("FILTER is not supported for window function '{fname}'")));
    }
    if matches!(func.null_treatment, Some(sqlparser::ast::NullTreatment::IgnoreNulls)) {
        return Err(DbError::Unsupported(format!("IGNORE NULLS is not supported for window function '{fname}'")));
    }
    let Some(WindowType::WindowSpec(spec)) = &func.over else { return Err(DbError::Unsupported(format!("window specification: {:?}", func.over))); };
    if spec.window_name.is_some() {
        return Err(DbError::Unsupported("named window reference in OVER (...) is not supported".into()));
    }
    let arg0_col = arg_exprs.first().map_or(Collation::Utf8mb4Bin, |e| expr_collation(e, scope));
    let out_col = if matches!(fname.as_str(), "MIN" | "MAX" | "FIRST_VALUE" | "LAST_VALUE" | "LAG" | "LEAD") { arg0_col } else { Collation::Utf8mb4Bin };
    let mut out = vec![Datum::Null; n]; if n == 0 { return Ok((out, out_col)); }
    let frame = compile_frame(spec)?; let partitions: Vec<Vec<usize>> = if spec.partition_by.is_empty() { vec![(0..n).collect()] } else {
        let pcols: Vec<Collation> = spec.partition_by.iter().map(|e| expr_collation(e, scope)).collect();
        let mut map: HashMap<Vec<Datum>, Vec<usize>> = HashMap::new(); for (idx, row) in rows.iter().enumerate() {
            if idx & 255 == 0 { qos.check_deadline()?; }
            let pkey: Vec<Datum> = spec.partition_by.iter().zip(&pcols).map(|(e, &c)| Ok(normalize_datum_for_collation(&eval_expr(e, row, scope)?, c))).collect::<DbResult<_>>()?;
            if !map.contains_key(&pkey) { qos.try_alloc(64)?; }
            map.entry(pkey).or_default().push(idx); } map.into_values().collect() };
    let order_dirs: Vec<(bool, Option<bool>)> = spec.order_by.iter().map(|o| (!matches!(o.options.sort, Some(OrderBySort::Desc)), o.options.nulls_first)).collect();
    let order_cols: Vec<Collation> = spec.order_by.iter().map(|o| expr_collation(&o.expr, scope)).collect();
    let need_peers = matches!(frame.units, FrameUnits::Range | FrameUnits::Groups) || matches!(fname.as_str(), "RANK" | "DENSE_RANK");
    let need_ok = matches!(frame.start, ResolvedBound::RangeOffset { .. }) || matches!(frame.end, ResolvedBound::RangeOffset { .. });
    let single_ord_fast = (spec.order_by.len() == 1).then(|| try_resolve_col(&spec.order_by[0].expr, scope)).flatten();
    let arg0_fast = arg_exprs.first().filter(|e| !matches!(e, Expr::Wildcard(_))).and_then(|e| try_resolve_col(e, scope));
    if func.filter.is_none() && spec.partition_by.is_empty() && frame.units == FrameUnits::Rows && matches!(fname.as_str(), "MIN" | "MAX") && let Some(aci) = arg0_fast
    && (spec.order_by.is_empty() || single_ord_fast.is_some_and(|oci| rows.windows(2).all(|w| cmp_one_datum(&w[0][oci], &w[1][oci], order_dirs[0].0, order_dirs[0].1, order_cols[0]) != Ordering::Greater)))
    && rows.iter().all(|r| matches!(r[aci], Datum::Int64(_) | Datum::Null)) { let rb = |b: &ResolvedBound, pos: usize| match b {
            ResolvedBound::UnboundedStart => 0, ResolvedBound::UnboundedEnd => (n as isize) - 1, ResolvedBound::CurrentRow => pos as isize,
            ResolvedBound::RowsOffset(off) => (pos as isize).saturating_add(*off), _ => unreachable!(), };
        let (is_min, mut dq, mut rp, mut prev_lo) = (fname == "MIN", VecDeque::<(usize, i64)>::with_capacity(64), 0usize, 0usize);
        for (pos, slot) in out.iter_mut().enumerate() { if pos & 255 == 0 { qos.check_deadline()?; } let (lo_i, hi_i) = (rb(&frame.start, pos).max(0), rb(&frame.end, pos));
            if hi_i < 0 || lo_i > hi_i { continue; } let (lo, hi) = (lo_i as usize, (hi_i as usize).min(n - 1));
            if lo > hi || lo >= n { continue; }
            if lo < prev_lo || hi + 1 < rp || rp < lo { dq.clear(); rp = lo; } prev_lo = lo; while rp <= hi {
            if let Datum::Int64(v) = rows[rp][aci] {
            while dq.back().is_some_and(|&(_, bv)| if is_min { bv >= v } else { bv <= v }) { dq.pop_back(); } dq.push_back((rp, v)); }
            rp += 1; } while dq.front().is_some_and(|&(f, _)| f < lo) { dq.pop_front(); }
            if let Some(&(_, v)) = dq.front() { *slot = Datum::Int64(v); } } return Ok((out, out_col)); } for part_raw in partitions {
        let (part, order_keys): (Vec<usize>, Vec<Vec<Datum>>) = if spec.order_by.is_empty() { (part_raw, Vec::new())
            } else if let Some(oci) = single_ord_fast && !need_ok { qos.check_deadline()?; let ((asc, nf), col) = (order_dirs[0], order_cols[0]);
            let mut p = part_raw;
            if !p.windows(2).all(|w| cmp_one_datum(&rows[w[0]][oci], &rows[w[1]][oci], asc, nf, col) != Ordering::Greater) {
            p.sort_by(|&a, &b| cmp_one_datum(&rows[a][oci], &rows[b][oci], asc, nf, col)); } (p, Vec::new()) } else {
            let mut keyed: Vec<(usize, Vec<Datum>)> = part_raw.into_iter().map(|ri| Ok((ri, spec.order_by.iter().map(|o: &OrderByExpr| eval_expr(&o.expr, &rows[ri], scope)).collect::<DbResult<_>>()?))).collect::<DbResult<_>>()?;
            if !keyed.windows(2).all(|w| cmp_datum_slices(&w[0].1, &w[1].1, &order_dirs, &order_cols) != Ordering::Greater) {
            keyed.sort_by(|a, b| cmp_datum_slices(&a.1, &b.1, &order_dirs, &order_cols)); } keyed.into_iter().unzip() };
        let plen = part.len();
        let (mut peer_lo, mut peer_hi) = if need_peers { (vec![0usize; plen], vec![plen.saturating_sub(1); plen]) } else { (Vec::new(), Vec::new()) };
        let (mut group_bounds, mut row_group): (Vec<(usize, usize)>, Vec<usize>) = (Vec::new(), Vec::new());
        if need_peers && (!order_keys.is_empty() || single_ord_fast.is_some()) {
            let need_grp = frame.units == FrameUnits::Groups;
            if need_grp { row_group.resize(plen, 0); }
            let mut gs = 0;
            while gs < plen {
                let mut ge = gs;
                while ge + 1 < plen {
                    let eq = if !order_keys.is_empty() {
                        cmp_datum_slices(&order_keys[gs], &order_keys[ge + 1], &order_dirs, &order_cols) == Ordering::Equal
                    } else {
                        let oci = single_ord_fast.unwrap();
                        cmp_one_datum(&rows[part[gs]][oci], &rows[part[ge + 1]][oci], order_dirs[0].0, order_dirs[0].1, order_cols[0]) == Ordering::Equal
                    };
                    if !eq { break; }
                    ge += 1;
                }
                let gid = group_bounds.len();
                if need_grp { group_bounds.push((gs, ge)); }
                for pos in gs..=ge { peer_lo[pos] = gs; peer_hi[pos] = ge; if need_grp { row_group[pos] = gid; } }
                gs = ge + 1;
            }
        }
        let arg0_vals: Option<Vec<Datum>> = if let Some(aci) = arg0_fast { Some(part.iter().map(|&ri| rows[ri][aci].clone()).collect()) }
        else if let Some(a0) = arg_exprs.first() && !matches!(a0, Expr::Wildcard(_)) { Some(part.iter().map(|&ri| eval_expr(a0, &rows[ri], scope)).collect::<DbResult<_>>()?) } else { None };
        let filter_mask: Option<Vec<bool>> = match &func.filter {
            Some(fe) => Some(part.iter().enumerate().map(|(pos, &ri)| {
                if pos & 255 == 0 { qos.check_deadline()?; }
                eval_predicate(fe, &rows[ri], scope)
            }).collect::<DbResult<_>>()?),
            None => None,
        };
        let is_inc = |p: usize| filter_mask.as_ref().is_none_or(|m| m[p]);
        let get_bounds = |pos: usize| resolve_frame_bounds(&frame, pos, plen, &peer_lo, &peer_hi, &group_bounds, &row_group, &order_keys, &order_dirs, &order_cols);
        match fname.as_str() { "ROW_NUMBER" => for (pos, &ri) in part.iter().enumerate() { if pos & 255 == 0 { qos.check_deadline()?; } out[ri] = Datum::Int64((pos + 1) as i64); },
            "RANK" => for (pos, &ri) in part.iter().enumerate() { if pos & 255 == 0 { qos.check_deadline()?; } out[ri] = Datum::Int64((peer_lo[pos] + 1) as i64); }, "DENSE_RANK" => {
            let mut r = 1i64; for (pos, &ri) in part.iter().enumerate() {
                if pos & 255 == 0 { qos.check_deadline()?; }
                if pos > 0 && peer_lo[pos] != peer_lo[pos - 1] { r += 1; }
            out[ri] = Datum::Int64(r); } } "NTILE" => {
            let d = arg_exprs.first().ok_or_else(|| DbError::SemanticError("NTILE requires argument".into()))?;
            let buckets = eval_expr(d, &rows[part[0]], scope)?.as_i64().filter(|&n| n >= 1).ok_or_else(|| DbError::SemanticError("NTILE argument must be a positive integer".into()))? as usize;
            let (base, rem, mut cur) = (plen / buckets, plen % buckets, 0usize);
            for b in 0..buckets.min(plen) { for _ in 0..(base + usize::from(b < rem)) { if cur < plen { out[part[cur]] = Datum::Int64((b + 1) as i64); cur += 1; } } }
            } "LAG" | "LEAD" => {
            let vals = arg0_vals.as_ref().ok_or_else(|| DbError::SemanticError(format!("{fname} requires expression argument")))?;
            for (pos, &ri) in part.iter().enumerate() { if pos & 255 == 0 { qos.check_deadline()?; } let offset = if let Some(oe) = arg_exprs.get(1) {
            let od = eval_expr(oe, &rows[ri], scope)?; if od.is_null() { out[ri] = Datum::Null; continue; }
            let n = od.as_i64().ok_or_else(|| DbError::SemanticError(format!("{fname} offset must be integer")))?;
            if n < 0 { return Err(DbError::SemanticError(format!("{fname} offset cannot be negative"))); } n as usize } else { 1 };
            let target = if fname == "LAG" { pos.checked_sub(offset) } else { pos.checked_add(offset).filter(|&p| p < plen) };
            out[ri] = match target { Some(tp) => vals[tp].clone(), None => match arg_exprs.get(2) { Some(e) => eval_expr(e, &rows[ri], scope)?, None => Datum::Null } };
            } } "COUNT" => {
            if is_distinct {
                let vs = arg0_vals.as_ref().ok_or_else(|| DbError::SyntaxError("COUNT(DISTINCT *) is invalid".into()))?;
                for (pos, &ri) in part.iter().enumerate() {
                    if pos & 255 == 0 { qos.check_deadline()?; }
                    let (lo, hi) = get_bounds(pos)?;
                    if lo > hi || lo >= plen { out[ri] = Datum::Int64(0); continue; }
                    let hi = hi.min(plen - 1);
                    let mut seen = HashSet::new();
                    for (p, v) in vs.iter().enumerate().take(hi + 1).skip(lo) {
                        if is_inc(p) && !v.is_null() { seen.insert(normalize_datum_for_collation(v, arg0_col)); }
                    }
                    out[ri] = Datum::Int64(seen.len() as i64);
                }
            } else {
                let mut prefix_nn = Vec::with_capacity(plen + 1); prefix_nn.push(0usize);
                let mut acc = 0usize;
                for p in 0..plen {
                    if is_inc(p) && arg0_vals.as_ref().is_none_or(|vs| !vs[p].is_null()) { acc += 1; }
                    prefix_nn.push(acc);
                }
                for (pos, &ri) in part.iter().enumerate() {
                    if pos & 255 == 0 { qos.check_deadline()?; }
                    let (lo, hi) = get_bounds(pos)?;
                    out[ri] = Datum::Int64(if lo > hi || lo >= plen { 0 } else { let hi = hi.min(plen - 1); (prefix_nn[hi + 1] - prefix_nn[lo]) as i64 });
                }
            } } "SUM" | "AVG" => { let vs = arg0_vals.as_ref().ok_or_else(|| DbError::SemanticError(format!("{fname} requires argument")))?;
            if vs.iter().any(|v| matches!(v,Datum::WideDecimal(_))) {
                let mut sums = vec![bigdecimal::BigDecimal::from(0)];
                let mut counts = vec![0_u64];
                for (p,v) in vs.iter().enumerate() {
                    let n = is_inc(p).then(|| v.as_big_decimal()).flatten();
                    counts.push(counts[p] + u64::from(n.is_some()));
                    sums.push(&sums[p] + n.unwrap_or_default());
                }
                for (pos,&ri) in part.iter().enumerate() {
                    qos.check_deadline()?;
                    let (lo,hi) = get_bounds(pos)?;
                    if lo > hi || lo >= plen { out[ri] = Datum::Null; continue; }
                    let end = hi.min(plen-1)+1;
                    let (sum,count) = if is_distinct {
                        let vals: HashSet<_> = (lo..end).filter(|&i| is_inc(i)).filter_map(|i| vs[i].as_big_decimal()).collect();
                        let count = vals.len() as u64;
                        (vals.into_iter().sum(), count)
                    } else { (&sums[end]-&sums[lo], counts[end]-counts[lo]) };
                    out[ri] = if count == 0 { Datum::Null } else { Datum::exact_decimal(if fname == "AVG" { (sum/bigdecimal::BigDecimal::from(count)).round(38).normalized() } else { sum }) };
                }
            } else if is_distinct {
                for (pos, &ri) in part.iter().enumerate() {
                    if pos & 255 == 0 { qos.check_deadline()?; }
                    let (lo, hi) = get_bounds(pos)?;
                    if lo > hi || lo >= plen { out[ri] = Datum::Null; continue; }
                    let hi = hi.min(plen - 1);
                    let mut seen = HashSet::new();
                    let mut vals = Vec::new();
                    let (mut has_float, mut all_i64, mut max_scale) = (false, true, 0u32);
                    for (p, raw_v) in vs.iter().enumerate().take(hi + 1).skip(lo) {
                        if !is_inc(p) { continue; }
                        let Some(v) = unwrap_win_datum(raw_v) else { continue; };
                        if !seen.insert(normalize_datum_for_collation(&v, arg0_col)) { continue; }
                        match classify_win_num(&v) {
                            WinNum::Float(f) => { has_float = true; all_i64 = false; vals.push(WinNum::Float(f)); }
                            WinNum::Exact { dec, is_i64 } => {
                                if !is_i64 { all_i64 = false; }
                                max_scale = max_scale.max(dec.scale());
                                vals.push(WinNum::Exact { dec, is_i64 });
                            }
                        }
                    }
                    let cnt = vals.len() as u64;
                    if cnt == 0 { out[ri] = Datum::Null; continue; }
                    if has_float {
                        let f_sum: f64 = vals.iter().map(|n| match *n { WinNum::Float(f) => f, WinNum::Exact { dec, .. } => dec.to_f64().unwrap_or(0.0) }).sum();
                        out[ri] = Datum::Float64(if fname == "AVG" { f_sum / cnt as f64 } else { f_sum });
                    } else {
                        let mut sum = I256::ZERO;
                        for n in &vals {
                            if let WinNum::Exact { dec, .. } = *n {
                                sum = sum.wrapping_add(I256::from_decimal_at_scale(dec, max_scale));
                            }
                        }
                        out[ri] = finalize_exact_window_agg(&fname, sum, max_scale, cnt, all_i64)?;
                    }
                }
            } else {
                let mut parsed: Vec<Option<WinNum>> = Vec::with_capacity(plen);
                let mut max_scale = 0u32;
                let mut any_float = false;
                for (p, raw_v) in vs.iter().enumerate() {
                    if !is_inc(p) { parsed.push(None); continue; }
                    let Some(v) = unwrap_win_datum(raw_v) else { parsed.push(None); continue; };
                    let num = classify_win_num(&v);
                    match num {
                        WinNum::Float(_) => any_float = true,
                        WinNum::Exact { dec, .. } => max_scale = max_scale.max(dec.scale()),
                    }
                    parsed.push(Some(num));
                }
                let mut pcnt = Vec::with_capacity(plen + 1);
                let mut pfloat = Vec::with_capacity(plen + 1);
                let mut pnon_i64 = Vec::with_capacity(plen + 1);
                let mut pexact = Vec::with_capacity(plen + 1);
                pcnt.push(0u64);
                pfloat.push(0u64);
                pnon_i64.push(0u64);
                pexact.push(I256::ZERO);
                let (mut cnt_acc, mut float_acc, mut non_i64_acc, mut exact_acc) = (0u64, 0u64, 0u64, I256::ZERO);
                for item in &parsed {
                    match item {
                        Some(WinNum::Float(_)) => { cnt_acc += 1; float_acc += 1; non_i64_acc += 1; }
                        Some(WinNum::Exact { dec, is_i64 }) => {
                            cnt_acc += 1;
                            if !*is_i64 { non_i64_acc += 1; }
                            exact_acc = exact_acc.wrapping_add(I256::from_decimal_at_scale(*dec, max_scale));
                        }
                        None => {}
                    }
                    pcnt.push(cnt_acc);
                    pfloat.push(float_acc);
                    pnon_i64.push(non_i64_acc);
                    pexact.push(exact_acc);
                }
                let fvals: Vec<f64> = if any_float {
                    parsed.iter().map(|it| match it {
                        Some(WinNum::Float(f)) => *f,
                        Some(WinNum::Exact { dec, .. }) => dec.to_f64().unwrap_or(0.0),
                        None => 0.0,
                    }).collect()
                } else { Vec::new() };
                let (mut q, mut ql, mut qr) = (TwoStackSum::new(), 0usize, 0usize);
                for (pos, &ri) in part.iter().enumerate() {
                    if pos & 255 == 0 { qos.check_deadline()?; }
                    let (lo, hi) = get_bounds(pos)?;
                    if lo > hi || lo >= plen { out[ri] = Datum::Null; continue; }
                    let hi = hi.min(plen - 1);
                    let cnt = pcnt[hi + 1] - pcnt[lo];
                    if cnt == 0 { out[ri] = Datum::Null; continue; }
                    if any_float && pfloat[hi + 1] > pfloat[lo] {
                        if lo < ql || hi + 1 < qr || qr < lo { q.clear(); ql = lo; qr = lo; }
                        while qr <= hi { q.push(fvals[qr]); qr += 1; }
                        while ql < lo { q.pop(); ql += 1; }
                        let s = q.sum();
                        out[ri] = Datum::Float64(if fname == "AVG" { s / cnt as f64 } else { s });
                    } else {
                        let sum = pexact[hi + 1].wrapping_sub(pexact[lo]);
                        let all_i64 = pnon_i64[hi + 1] == pnon_i64[lo];
                        out[ri] = finalize_exact_window_agg(&fname, sum, max_scale, cnt, all_i64)?;
                    }
                }
            } } "FIRST_VALUE" | "LAST_VALUE" => {
            let vs = arg0_vals.as_ref().ok_or_else(|| DbError::SemanticError(format!("{fname} requires argument")))?;
            for (pos, &ri) in part.iter().enumerate() { if pos & 255 == 0 { qos.check_deadline()?; } let (lo, hi) = get_bounds(pos)?;
            out[ri] = if lo > hi || lo >= plen { Datum::Null } else if fname == "FIRST_VALUE" { vs[lo].clone() } else { vs[hi.min(plen - 1)].clone() };
            } } "MIN" | "MAX" => { let vs = arg0_vals.as_ref().ok_or_else(|| DbError::SemanticError(format!("{fname} requires argument")))?;
            let (is_min, mut dq, mut rp, mut prev_lo) = (fname == "MIN", VecDeque::<usize>::new(), 0usize, 0usize);
            for (pos, &ri) in part.iter().enumerate() { if pos & 255 == 0 { qos.check_deadline()?; } let (lo, hi) = get_bounds(pos)?;
            if lo > hi || lo >= plen { out[ri] = Datum::Null; continue; } let hi = hi.min(plen - 1);
            if lo < prev_lo || hi + 1 < rp || rp < lo { dq.clear(); rp = lo; } prev_lo = lo; while rp <= hi { if is_inc(rp) && !vs[rp].is_null() {
            while dq.back().is_some_and(|&b| { let ord = cmp_datum_collation(&vs[b], &vs[rp], arg0_col); if is_min { ord != Ordering::Less } else { ord != Ordering::Greater } }) { dq.pop_back(); }
            dq.push_back(rp); } rp += 1; } while dq.front().is_some_and(|&f| f < lo) { dq.pop_front(); }
            out[ri] = dq.front().map_or(Datum::Null, |&idx| vs[idx].clone()); } }
            other => return Err(DbError::Unsupported(format!("window function '{other}'"))), } } Ok((out, out_col)) }
#[allow(clippy::too_many_arguments)]
fn resolve_frame_bounds(frame: &CompiledFrame, pos: usize, plen: usize, peer_lo: &[usize], peer_hi: &[usize], group_bounds: &[(usize, usize)], row_group: &[usize], order_keys: &[Vec<Datum>], order_dirs: &[(bool, Option<bool>)], order_cols: &[Collation]) -> DbResult<(usize, usize)> {
    let resolve_one = |b: &ResolvedBound, is_start: bool| -> DbResult<isize> { Ok(match b { ResolvedBound::UnboundedStart => 0,
            ResolvedBound::UnboundedEnd => (plen as isize) - 1,
            ResolvedBound::CurrentRow => if matches!(frame.units, FrameUnits::Range | FrameUnits::Groups) { if is_start { peer_lo[pos] as isize } else { peer_hi[pos] as isize } } else { pos as isize },
            ResolvedBound::RowsOffset(off) => (pos as isize).saturating_add(*off),
            ResolvedBound::GroupsOffset(off) => {
                let ng = group_bounds.len() as isize;
                let tg = (row_group[pos] as isize).saturating_add(*off);
                if tg < 0 { if is_start { 0 } else { -1 } }
                else if tg >= ng { if is_start { plen as isize } else { (plen as isize) - 1 } }
                else { let (gs, ge) = group_bounds[tg as usize]; if is_start { gs as isize } else { ge as isize } }
            }
            ResolvedBound::RangeOffset { delta, preceding } => {
            let cur = &order_keys[pos][0];
            if cur.is_null() { return Ok(if is_start { peer_lo[pos] as isize } else { peer_hi[pos] as isize }); }
            let ((asc, nf), col) = (order_dirs[0], order_cols[0]); let sub = if asc { *preceding } else { !*preceding };
            let wide_int = match (cur, delta) { (Datum::Int64(c), Datum::Int64(d)) => Some(if sub { (*c as i128) - (*d as i128) } else { (*c as i128) + (*d as i128) }), _ => None };
            let arith = if wide_int.is_some() { None } else {
            match eval_arithmetic(cur, &if sub { BinaryOperator::Minus } else { BinaryOperator::Plus }, delta) {
            Ok(t) => Some(Ok(t)), Err(DbError::DataOutOfRange(_)) => Some(Err(sub)), Err(e) => return Err(e), } };
            let cmp_to = |k: &Datum| -> Ordering { if let Some(wide) = wide_int {
            if let Datum::Int64(ki) = k { let o = (*ki as i128).cmp(&wide); return if asc { o } else { o.reverse() }; }
            return cmp_one_datum(k, &Datum::Decimal(Decimal::from(wide)), asc, nf, col); } match arith.as_ref().unwrap() {
            Ok(target) => cmp_one_datum(k, target, asc, nf, col),
            Err(underflow) => { let r = if *underflow { Ordering::Greater } else { Ordering::Less }; if asc { r } else { r.reverse() } } }
            };
            if is_start { order_keys.partition_point(|rk| (rk[0].is_null() && nf.unwrap_or(asc)) || (!rk[0].is_null() && cmp_to(&rk[0]) == Ordering::Less)) as isize }
            else { (order_keys.partition_point(|rk| (rk[0].is_null() && nf.unwrap_or(asc)) || (!rk[0].is_null() && cmp_to(&rk[0]) != Ordering::Greater)) as isize) - 1 }
            } }) }; let (lo_i, hi_i) = (resolve_one(&frame.start, true)?.max(0), resolve_one(&frame.end, false)?);
    if hi_i < 0 || lo_i > hi_i { Ok((1, 0)) } else { Ok((lo_i as usize, (hi_i as usize).min(plen.saturating_sub(1)))) } }
#[inline] fn cmp_one_datum(va: &Datum, vb: &Datum, asc: bool, nulls_first: Option<bool>, col: Collation) -> Ordering {
    match (va.is_null(), vb.is_null()) { (true, true) => Ordering::Equal,
        (true, false) => if nulls_first.unwrap_or(asc) { Ordering::Less } else { Ordering::Greater },
        (false, true) => if nulls_first.unwrap_or(asc) { Ordering::Greater } else { Ordering::Less }, (false, false) => {
            let o = if let (Datum::Enum(a,_), Datum::Enum(b,_)) = (va,vb) { a.cmp(b) } else if col.is_case_insensitive() && matches!((va, vb), (Datum::String(_), Datum::String(_))) { cmp_datum_collation(va, vb, col) } else { va.cmp_total(vb) };
            if asc { o } else { o.reverse() } } } }
fn cmp_datum_slices(a: &[Datum], b: &[Datum], dirs: &[(bool, Option<bool>)], cols: &[Collation]) -> Ordering {
    for (((va, vb), &(asc, nf)), &col) in a.iter().zip(b).zip(dirs).zip(cols) { let o = cmp_one_datum(va, vb, asc, nf, col);
        if o != Ordering::Equal { return o; } } Ordering::Equal }

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    #[test]
    fn i256_prefix_sum_and_avg_exact() {
        let d5 = Decimal::from_str("50000000000000000000000000000").unwrap();
        let dm5 = -d5;
        let d1 = Decimal::from(1);
        let acc1 = I256::from_decimal_at_scale(d5, 0);
        let acc2 = acc1.wrapping_add(I256::from_decimal_at_scale(d5, 0)); // 1e29 > Decimal::MAX
        let acc3 = acc2.wrapping_add(I256::from_decimal_at_scale(dm5, 0));
        let acc4 = acc3.wrapping_add(I256::from_decimal_at_scale(d1, 0));
        // Window [d5, dm5, d1] = acc4 - acc1 = 1
        let w = acc4.wrapping_sub(acc1);
        assert_eq!(finalize_exact_window_agg("SUM", w, 0, 3, false).unwrap(), Datum::Decimal(d1));
        // Window [d5, d5] = acc2 overflows Decimal for SUM, but AVG == d5 fits in Decimal!
        assert!(matches!(finalize_exact_window_agg("SUM", acc2, 0, 2, false), Err(DbError::DataOutOfRange(_))));
        assert_eq!(finalize_exact_window_agg("AVG", acc2, 0, 2, false).unwrap(), Datum::Decimal(d5));
        // BIGINT 2^53 + 1 exact AVG
        let big = Decimal::from(9007199254740993i64);
        let s_big = I256::from_decimal_at_scale(big, 0);
        assert_eq!(finalize_exact_window_agg("AVG", s_big, 0, 1, true).unwrap(), Datum::Decimal(big));
        // Mixed scales: 5e28 (scale 0) at target_scale 4 still converts back cleanly
        let s_scaled = I256::from_decimal_at_scale(d5, 4);
        assert_eq!(finalize_exact_window_agg("SUM", s_scaled, 4, 1, false).unwrap(), Datum::Decimal(d5));
    }
}
