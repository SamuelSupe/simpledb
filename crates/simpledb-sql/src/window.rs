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
            if is_distinct {
                for (pos, &ri) in part.iter().enumerate() {
                    if pos & 255 == 0 { qos.check_deadline()?; }
                    let (lo, hi) = get_bounds(pos)?;
                    if lo > hi || lo >= plen { out[ri] = Datum::Null; continue; }
                    let hi = hi.min(plen - 1);
                    let (mut seen, mut cnt, mut has_float, mut has_dec, mut all_i64, mut f_sum, mut d_sum) = (HashSet::new(), 0u64, false, false, true, 0.0f64, Decimal::ZERO);
                    for (p, v) in vs.iter().enumerate().take(hi + 1).skip(lo) {
                        if !is_inc(p) || v.is_null() || !seen.insert(normalize_datum_for_collation(v, arg0_col)) { continue; }
                        cnt += 1;
                        if matches!(v, Datum::Decimal(_)) { has_dec = true; all_i64 = false; } else if !matches!(v, Datum::Int64(_)) { all_i64 = false; }
                        if has_float { f_sum += v.as_f64().unwrap_or(0.0); }
                        else if let Datum::Float64(f) = v { has_float = true; f_sum = d_sum.to_f64().unwrap_or(0.0) + *f; }
                        else if let Some(dec) = v.as_decimal() && let Some(nx) = d_sum.checked_add(dec) { d_sum = nx; }
                        else { has_float = true; f_sum = d_sum.to_f64().unwrap_or(0.0) + v.as_f64().unwrap_or(0.0); }
                    }
                    if cnt == 0 { out[ri] = Datum::Null; continue; }
                    out[ri] = if has_float { Datum::Float64(if fname == "AVG" { f_sum / cnt as f64 } else { f_sum }) }
                    else if fname == "AVG" {
                        if has_dec { d_sum.checked_div(Decimal::from(cnt)).map(Datum::Decimal).unwrap_or_else(|| Datum::Float64(d_sum.to_f64().unwrap_or(0.0) / cnt as f64)) }
                        else { Datum::Float64(d_sum.to_f64().unwrap_or(0.0) / cnt as f64) }
                    } else if all_i64 { d_sum.to_i64().map(Datum::Int64).unwrap_or(Datum::Decimal(d_sum)) }
                    else if has_dec { Datum::Decimal(d_sum) } else { Datum::Float64(d_sum.to_f64().unwrap_or(0.0)) };
                }
            } else {
                let (mut pcnt, mut pdec, mut all_i64, mut has_dec) = (Vec::with_capacity(plen + 1), Some(Vec::with_capacity(plen + 1)), true, false);
                pcnt.push(0u64); if let Some(ref mut pd) = pdec { pd.push(Decimal::ZERO); }
                let (mut cnt_acc, mut d_acc) = (0u64, Decimal::ZERO); for (p, v) in vs.iter().enumerate() { if is_inc(p) && !v.is_null() { cnt_acc += 1;
                if matches!(v, Datum::Decimal(_)) { has_dec = true; all_i64 = false; } else if !matches!(v, Datum::Int64(_)) { all_i64 = false; }
                if matches!(v, Datum::Float64(_)) { pdec = None; }
                else if let Some(ref mut pd) = pdec { if let Some(dec) = v.as_decimal() && let Some(nx) = d_acc.checked_add(dec) { d_acc = nx; pd.push(d_acc); } else { pdec = None; } }
                } else if let Some(ref mut pd) = pdec { pd.push(d_acc); } pcnt.push(cnt_acc); }
                if let Some(pd) = pdec { for (pos, &ri) in part.iter().enumerate() { if pos & 255 == 0 { qos.check_deadline()?; } let (lo, hi) = get_bounds(pos)?;
                if lo > hi || lo >= plen { out[ri] = Datum::Null; continue; } let hi = hi.min(plen - 1); let cnt = pcnt[hi + 1] - pcnt[lo];
                if cnt == 0 { out[ri] = Datum::Null; continue; }
                let sum_opt = pd[hi + 1].checked_sub(pd[lo]).or_else(|| {
                    let mut acc = Decimal::ZERO;
                    for (p, v) in vs.iter().enumerate().take(hi + 1).skip(lo) {
                        if is_inc(p) && !v.is_null() { acc = acc.checked_add(v.as_decimal()?)?; }
                    }
                    Some(acc)
                });
                out[ri] = match sum_opt {
                    Some(sum) => if fname == "AVG" {
                        if has_dec { sum.checked_div(Decimal::from(cnt)).map(Datum::Decimal).unwrap_or_else(|| Datum::Float64(sum.to_f64().unwrap_or(0.0) / cnt as f64)) } else { Datum::Float64(sum.to_f64().unwrap_or(0.0) / cnt as f64) }
                    } else if all_i64 { sum.to_i64().map(Datum::Int64).unwrap_or(Datum::Decimal(sum)) } else if has_dec { Datum::Decimal(sum) } else { Datum::Float64(sum.to_f64().unwrap_or(0.0)) },
                    None => {
                        let mut f_sum = 0.0f64;
                        for (p, v) in vs.iter().enumerate().take(hi + 1).skip(lo) {
                            if is_inc(p) && !v.is_null() { f_sum += v.as_f64().unwrap_or(0.0); }
                        }
                        Datum::Float64(if fname == "AVG" { f_sum / cnt as f64 } else { f_sum })
                    }
                };
                } } else { let fvals: Vec<f64> = vs.iter().enumerate().map(|(p, v)| if is_inc(p) && !v.is_null() { v.as_f64().unwrap_or(0.0) } else { 0.0 }).collect();
                let (mut q, mut ql, mut qr) = (TwoStackSum::new(), 0usize, 0usize); for (pos, &ri) in part.iter().enumerate() { if pos & 255 == 0 { qos.check_deadline()?; }
                let (lo, hi) = get_bounds(pos)?; if lo > hi || lo >= plen { out[ri] = Datum::Null; continue; }
                let hi = hi.min(plen - 1); let cnt = pcnt[hi + 1] - pcnt[lo]; if cnt == 0 { out[ri] = Datum::Null; continue; }
                if lo < ql || hi + 1 < qr || qr < lo { q.clear(); ql = lo; qr = lo; } while qr <= hi { q.push(fvals[qr]); qr += 1; }
                while ql < lo { q.pop(); ql += 1; } let s = q.sum(); out[ri] = Datum::Float64(if fname == "AVG" { s / cnt as f64 } else { s });
                } }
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
            let o = if col.is_case_insensitive() && matches!((va, vb), (Datum::String(_), Datum::String(_))) { cmp_datum_collation(va, vb, col) } else { va.cmp_total(vb) };
            if asc { o } else { o.reverse() } } } }
fn cmp_datum_slices(a: &[Datum], b: &[Datum], dirs: &[(bool, Option<bool>)], cols: &[Collation]) -> Ordering {
    for (((va, vb), &(asc, nf)), &col) in a.iter().zip(b).zip(dirs).zip(cols) { let o = cmp_one_datum(va, vb, asc, nf, col);
        if o != Ordering::Equal { return o; } } Ordering::Equal }
