use crate::expr::{
    ColumnBinding, EqKey, RowScope, cmp_datum_collation, eval_arithmetic, eval_expr,
    eval_predicate, expr_any_no_subquery, expr_collation, expr_visit_no_subquery_mut, fn_arg_exprs,
    object_name_last, try_resolve_col,
};
use bigdecimal::{BigDecimal, RoundingMode};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use simpledb_common::{Collation, DataType, Datum, DbError, DbResult, Row};
use sqlparser::ast::{
    BinaryOperator, DuplicateTreatment, Expr, Function, FunctionArguments, Ident, OrderBySort,
    SelectItem, WindowFrameBound, WindowFrameUnits, WindowSpec, WindowType,
};
use std::cmp::Ordering;
use std::collections::{HashMap, VecDeque};
pub fn projection_has_window(items: &[SelectItem]) -> bool {
    items.iter().any(|it| matches!(it, SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } | SelectItem::ExprWithAliases { expr: e, .. } if expr_has_window(e)))
}
pub fn expr_has_window(expr: &Expr) -> bool {
    expr_any_no_subquery(
        expr,
        &|e| matches!(e, Expr::Function(f) if f.over.is_some()),
    )
}
pub fn evaluate_windows(
    projection: &mut [SelectItem],
    rows: &mut [Row],
    scope: &mut RowScope,
    col_types: &mut Vec<DataType>,
    qos: &crate::qos::QueryQos,
) -> DbResult<()> {
    let mut win_funcs = Vec::new();
    for item in projection.iter_mut() {
        if let SelectItem::UnnamedExpr(e)
        | SelectItem::ExprWithAlias { expr: e, .. }
        | SelectItem::ExprWithAliases { expr: e, .. } = item
        {
            let _ = expr_visit_no_subquery_mut(e, &mut |sub| {
                if let Expr::Function(f) = sub
                    && f.over.is_some()
                {
                    let synth = format!("__win_{}", win_funcs.len());
                    win_funcs.push((synth.clone(), f.clone()));
                    *sub = Expr::Identifier(Ident::new(synth));
                    return Ok(false);
                }
                Ok(true)
            });
        }
    }
    for (synth, func) in win_funcs {
        qos.check_deadline()?;
        let (vals, wcol) = eval_single_window(&func, rows, scope, qos)?;
        qos.try_alloc((vals.len() as u64).saturating_mul(32))?;
        let fname = object_name_last(&func.name).to_ascii_uppercase();
        let wty = match fname.as_str() {
            "ROW_NUMBER" | "RANK" | "DENSE_RANK" | "NTILE" | "COUNT" => DataType::BigInt,
            "MIN" | "MAX" | "FIRST_VALUE" | "LAST_VALUE" | "LAG" | "LEAD" => {
                fn_arg_exprs(&func.args)
                    .first()
                    .and_then(|e| try_resolve_col(e, scope))
                    .and_then(|ci| col_types.get(ci).cloned())
                    .unwrap_or(DataType::Double)
            }
            _ => DataType::Double,
        };
        scope.bindings.push(ColumnBinding {
            table_alias: None,
            col_name: synth,
            index: col_types.len(),
            collation: wcol,
        });
        col_types.push(wty);
        for (row, val) in rows.iter_mut().zip(vals) {
            row.push(val);
        }
    }
    Ok(())
}
#[derive(Clone, Copy, PartialEq, Eq)]
enum FrameUnits {
    Rows,
    Range,
    Groups,
}
#[derive(Clone)]
enum ResolvedBound {
    UnboundedStart,
    UnboundedEnd,
    CurrentRow,
    RowsOffset(isize),
    GroupsOffset(isize),
    RangeOffset { delta: Datum, preceding: bool },
}
struct CompiledFrame {
    units: FrameUnits,
    start: ResolvedBound,
    end: ResolvedBound,
}
fn compile_frame(spec: &WindowSpec) -> DbResult<CompiledFrame> {
    let Some(ref frame) = spec.window_frame else {
        return Ok(if spec.order_by.is_empty() {
            CompiledFrame {
                units: FrameUnits::Rows,
                start: ResolvedBound::UnboundedStart,
                end: ResolvedBound::UnboundedEnd,
            }
        } else {
            CompiledFrame {
                units: FrameUnits::Range,
                start: ResolvedBound::UnboundedStart,
                end: ResolvedBound::CurrentRow,
            }
        });
    };
    let units = match frame.units {
        WindowFrameUnits::Rows => FrameUnits::Rows,
        WindowFrameUnits::Range => FrameUnits::Range,
        WindowFrameUnits::Groups => FrameUnits::Groups,
    };
    if units == FrameUnits::Groups && spec.order_by.is_empty() {
        return Err(DbError::SemanticError(
            "GROUPS window frame requires ORDER BY".into(),
        ));
    }
    let resolve = |b: &WindowFrameBound| -> DbResult<ResolvedBound> {
        match b {
            WindowFrameBound::CurrentRow => Ok(ResolvedBound::CurrentRow),
            WindowFrameBound::Preceding(None) => Ok(ResolvedBound::UnboundedStart),
            WindowFrameBound::Following(None) => Ok(ResolvedBound::UnboundedEnd),
            WindowFrameBound::Preceding(Some(e)) | WindowFrameBound::Following(Some(e)) => {
                let (preceding, d) = (
                    matches!(b, WindowFrameBound::Preceding(_)),
                    eval_expr(e, &[], &RowScope::default())?,
                );
                if d.is_null() {
                    return Err(DbError::SemanticError(
                        "window frame bound cannot be NULL".into(),
                    ));
                }
                if units == FrameUnits::Range {
                    if spec.order_by.len() != 1 {
                        return Err(DbError::SemanticError(
                            "numeric RANGE frame requires exactly one ORDER BY expression".into(),
                        ));
                    }
                    if d.as_f64().is_none_or(|f| f < 0.0 || !f.is_finite()) {
                        return Err(DbError::SemanticError(
                            "RANGE frame offset must be a non-negative number".into(),
                        ));
                    }
                    Ok(ResolvedBound::RangeOffset {
                        delta: d,
                        preceding,
                    })
                } else {
                    let off = d.as_i64().filter(|&x| x >= 0).ok_or_else(|| {
                        DbError::SemanticError(
                            "window frame offset must be a non-negative integer".into(),
                        )
                    })?;
                    let s = off.min(isize::MAX as i64) as isize * if preceding { -1 } else { 1 };
                    Ok(if units == FrameUnits::Groups {
                        ResolvedBound::GroupsOffset(s)
                    } else {
                        ResolvedBound::RowsOffset(s)
                    })
                }
            }
        }
    };
    Ok(CompiledFrame {
        units,
        start: resolve(&frame.start_bound)?,
        end: match &frame.end_bound {
            Some(eb) => resolve(eb)?,
            None => ResolvedBound::CurrentRow,
        },
    })
}
#[derive(Default)]
struct TwoStackSum {
    front: Vec<(f64, f64)>,
    back: Vec<(f64, f64)>,
}
impl TwoStackSum {
    fn clear(&mut self) {
        self.front.clear();
        self.back.clear();
    }
    fn push(&mut self, v: f64) {
        let acc = self.back.last().map_or(v, |&(_, s)| s + v);
        self.back.push((v, acc));
    }
    fn pop(&mut self) {
        if self.front.is_empty() {
            while let Some((v, _)) = self.back.pop() {
                let acc = self.front.last().map_or(v, |&(_, s)| s + v);
                self.front.push((v, acc));
            }
        }
        let _ = self.front.pop();
    }
    fn sum(&self) -> f64 {
        self.front.last().map_or(0.0, |&(_, s)| s) + self.back.last().map_or(0.0, |&(_, s)| s)
    }
}
#[derive(Clone)]
enum WinNum {
    Float(f64),
    Exact { val: BigDecimal, is_i64: bool },
}
#[inline]
fn unwrap_win_datum(v: &Datum) -> Option<Datum> {
    if v.is_null() {
        return None;
    }
    if let Datum::Jsonb(j) = v
        && j.as_ref().object_len().is_none()
        && j.as_ref().array_len().is_none()
    {
        let d = j.as_ref().to_datum();
        return (!d.is_null()).then_some(d);
    }
    Some(v.clone())
}
#[inline]
fn classify_win_num(v: &Datum) -> WinNum {
    match v {
        Datum::Float64(f) => WinNum::Float(*f),
        Datum::Int64(i) => WinNum::Exact {
            val: BigDecimal::from(*i),
            is_i64: true,
        },
        o => o
            .as_big_decimal()
            .map(|val| WinNum::Exact { val, is_i64: false })
            .or_else(|| o.as_f64().map(WinNum::Float))
            .unwrap_or(WinNum::Exact {
                val: BigDecimal::from(0),
                is_i64: false,
            }),
    }
}
fn big_to_decimal_rounded(d: &BigDecimal) -> Option<Decimal> {
    if d.digits() <= 29
        && (0..=28).contains(&d.fractional_digit_count())
        && let Ok(dec) = Decimal::from_str_exact(&d.to_plain_string())
    {
        return Some(dec);
    }
    let n = d.normalized();
    if n.digits() <= 29
        && (0..=28).contains(&n.fractional_digit_count())
        && let Ok(dec) = Decimal::from_str_exact(&n.to_plain_string())
    {
        return Some(dec);
    }
    let int_digits = (n.digits() as i128 - i128::from(n.fractional_digit_count())).max(0);
    if int_digits > 29 {
        return None;
    }
    let int_digits = int_digits as i64;
    (0..=(28 - int_digits).clamp(0, 28)).rev().find_map(|sc| {
        Decimal::from_str_exact(
            &d.with_scale_round(sc, RoundingMode::HalfEven)
                .to_plain_string(),
        )
        .ok()
    })
}
fn finalize_exact_window_agg(
    fname: &str,
    sum: &BigDecimal,
    cnt: u64,
    all_i64: bool,
    has_wide: bool,
) -> DbResult<Datum> {
    if has_wide {
        return Ok(Datum::exact_decimal(if fname == "AVG" {
            (sum / BigDecimal::from(cnt)).round(38).normalized()
        } else {
            sum.clone()
        }));
    }
    if fname == "AVG" {
        let q = (sum / BigDecimal::from(cnt)).with_scale_round(28, RoundingMode::HalfEven);
        return Ok(Datum::Decimal(big_to_decimal_rounded(&q).ok_or_else(
            || DbError::DataOutOfRange("window aggregate AVG overflow".into()),
        )?));
    }
    let dec = big_to_decimal_rounded(sum)
        .ok_or_else(|| DbError::DataOutOfRange("window aggregate DECIMAL overflow".into()))?;
    Ok(if all_i64 {
        dec.to_i64()
            .map(Datum::Int64)
            .unwrap_or_else(|| Datum::Decimal(dec.normalize()))
    } else {
        Datum::Decimal(dec)
    })
}
fn eval_single_window(
    func: &Function,
    rows: &[Row],
    scope: &RowScope,
    qos: &crate::qos::QueryQos,
) -> DbResult<(Vec<Datum>, Collation)> {
    let (n, fname, arg_exprs) = (
        rows.len(),
        object_name_last(&func.name).to_ascii_uppercase(),
        fn_arg_exprs(&func.args),
    );
    let is_distinct = matches!(&func.args, FunctionArguments::List(l) if matches!(l.duplicate_treatment, Some(DuplicateTreatment::Distinct)));
    let is_agg_win = matches!(fname.as_str(), "COUNT" | "SUM" | "AVG" | "MIN" | "MAX");
    if is_distinct && !is_agg_win {
        return Err(DbError::Unsupported(format!(
            "DISTINCT is not supported for window function '{fname}'"
        )));
    }
    if func.filter.is_some() && !is_agg_win {
        return Err(DbError::Unsupported(format!(
            "FILTER is not supported for window function '{fname}'"
        )));
    }
    if matches!(
        func.null_treatment,
        Some(sqlparser::ast::NullTreatment::IgnoreNulls)
    ) {
        return Err(DbError::Unsupported(format!(
            "IGNORE NULLS is not supported for window function '{fname}'"
        )));
    }
    let Some(WindowType::WindowSpec(spec)) = &func.over else {
        return Err(DbError::Unsupported(format!(
            "window specification: {:?}",
            func.over
        )));
    };
    if spec.window_name.is_some() {
        return Err(DbError::Unsupported(
            "named window reference in OVER (...) is not supported".into(),
        ));
    }
    let arg0_col = arg_exprs
        .first()
        .map_or(Collation::Utf8mb4Bin, |e| expr_collation(e, scope));
    let out_col = if matches!(
        fname.as_str(),
        "MIN" | "MAX" | "FIRST_VALUE" | "LAST_VALUE" | "LAG" | "LEAD"
    ) {
        arg0_col
    } else {
        Collation::Utf8mb4Bin
    };
    let mut out = vec![Datum::Null; n];
    if n == 0 {
        return Ok((out, out_col));
    }
    let frame = compile_frame(spec)?;
    // BUG-34: Partition using EqKey so Bool(true) == Int64(1) and GbkChineseCi never collides.
    let partitions: Vec<Vec<usize>> = if spec.partition_by.is_empty() {
        vec![(0..n).collect()]
    } else {
        let pcols: Vec<Collation> = spec
            .partition_by
            .iter()
            .map(|e| expr_collation(e, scope))
            .collect();
        let mut map: HashMap<Vec<EqKey>, Vec<usize>> = HashMap::new();
        for (idx, row) in rows.iter().enumerate() {
            if idx & 255 == 0 {
                qos.check_deadline()?;
            }
            let pkey: Vec<EqKey> = spec
                .partition_by
                .iter()
                .zip(&pcols)
                .map(|(e, &c)| Ok(EqKey::from_datum(&eval_expr(e, row, scope)?, c)))
                .collect::<DbResult<_>>()?;
            if !map.contains_key(&pkey) {
                qos.try_alloc(64)?;
            }
            map.entry(pkey).or_default().push(idx);
        }
        map.into_values().collect()
    };
    let order_dirs: Vec<(bool, Option<bool>)> = spec
        .order_by
        .iter()
        .map(|o| {
            (
                !matches!(o.options.sort, Some(OrderBySort::Desc)),
                o.options.nulls_first,
            )
        })
        .collect();
    let order_cols: Vec<Collation> = spec
        .order_by
        .iter()
        .map(|o| expr_collation(&o.expr, scope))
        .collect();
    let need_peers = matches!(frame.units, FrameUnits::Range | FrameUnits::Groups)
        || matches!(fname.as_str(), "RANK" | "DENSE_RANK");
    let need_ok = matches!(frame.start, ResolvedBound::RangeOffset { .. })
        || matches!(frame.end, ResolvedBound::RangeOffset { .. });
    let single_ord_fast = (spec.order_by.len() == 1)
        .then(|| try_resolve_col(&spec.order_by[0].expr, scope))
        .flatten();
    let arg0_fast = arg_exprs
        .first()
        .filter(|e| !matches!(e, Expr::Wildcard(_)))
        .and_then(|e| try_resolve_col(e, scope));
    for part_raw in partitions {
        let (part, order_keys): (Vec<usize>, Vec<Vec<Datum>>) = if spec.order_by.is_empty() {
            (part_raw, Vec::new())
        } else if let Some(oci) = single_ord_fast
            && !need_ok
        {
            qos.check_deadline()?;
            let (((asc, nf), col), mut p) = ((order_dirs[0], order_cols[0]), part_raw);
            if !p.windows(2).all(|w| {
                cmp_one_datum(&rows[w[0]][oci], &rows[w[1]][oci], asc, nf, col) != Ordering::Greater
            }) {
                p.sort_by(|&a, &b| cmp_one_datum(&rows[a][oci], &rows[b][oci], asc, nf, col));
            }
            (p, Vec::new())
        } else {
            let mut keyed: Vec<(usize, Vec<Datum>)> = part_raw
                .into_iter()
                .map(|ri| {
                    Ok((
                        ri,
                        spec.order_by
                            .iter()
                            .map(|o| eval_expr(&o.expr, &rows[ri], scope))
                            .collect::<DbResult<_>>()?,
                    ))
                })
                .collect::<DbResult<_>>()?;
            if !keyed.windows(2).all(|w| {
                cmp_datum_slices(&w[0].1, &w[1].1, &order_dirs, &order_cols) != Ordering::Greater
            }) {
                keyed.sort_by(|a, b| cmp_datum_slices(&a.1, &b.1, &order_dirs, &order_cols));
            }
            keyed.into_iter().unzip()
        };
        let plen = part.len();
        let (mut peer_lo, mut peer_hi) = if need_peers {
            (vec![0usize; plen], vec![plen.saturating_sub(1); plen])
        } else {
            (Vec::new(), Vec::new())
        };
        let (mut group_bounds, mut row_group) = (Vec::new(), Vec::new());
        if need_peers && (!order_keys.is_empty() || single_ord_fast.is_some()) {
            let need_grp = frame.units == FrameUnits::Groups;
            if need_grp {
                row_group.resize(plen, 0);
            }
            let mut gs = 0;
            while gs < plen {
                let mut ge = gs;
                while ge + 1 < plen
                    && if !order_keys.is_empty() {
                        cmp_datum_slices(
                            &order_keys[gs],
                            &order_keys[ge + 1],
                            &order_dirs,
                            &order_cols,
                        ) == Ordering::Equal
                    } else {
                        let oci = single_ord_fast.unwrap();
                        cmp_one_datum(
                            &rows[part[gs]][oci],
                            &rows[part[ge + 1]][oci],
                            order_dirs[0].0,
                            order_dirs[0].1,
                            order_cols[0],
                        ) == Ordering::Equal
                    }
                {
                    ge += 1;
                }
                let gid = group_bounds.len();
                if need_grp {
                    group_bounds.push((gs, ge));
                }
                for pos in gs..=ge {
                    peer_lo[pos] = gs;
                    peer_hi[pos] = ge;
                    if need_grp {
                        row_group[pos] = gid;
                    }
                }
                gs = ge + 1;
            }
        }
        let arg0_vals: Option<Vec<Datum>> = if let Some(aci) = arg0_fast {
            Some(part.iter().map(|&ri| rows[ri][aci].clone()).collect())
        } else if let Some(a0) = arg_exprs.first()
            && !matches!(a0, Expr::Wildcard(_))
        {
            Some(
                part.iter()
                    .map(|&ri| eval_expr(a0, &rows[ri], scope))
                    .collect::<DbResult<_>>()?,
            )
        } else {
            None
        };
        let filter_mask: Option<Vec<bool>> = match &func.filter {
            Some(fe) => Some(
                part.iter()
                    .enumerate()
                    .map(|(p, &ri)| {
                        if p & 255 == 0 {
                            qos.check_deadline()?;
                        }
                        eval_predicate(fe, &rows[ri], scope)
                    })
                    .collect::<DbResult<_>>()?,
            ),
            None => None,
        };
        let is_inc = |p: usize| filter_mask.as_ref().is_none_or(|m| m[p]);
        let get_bounds = |pos: usize| {
            resolve_frame_bounds(
                &frame,
                pos,
                plen,
                &peer_lo,
                &peer_hi,
                &group_bounds,
                &row_group,
                &order_keys,
                &order_dirs,
                &order_cols,
            )
        };
        match fname.as_str() {
            "ROW_NUMBER" => {
                for (pos, &ri) in part.iter().enumerate() {
                    if pos & 255 == 0 {
                        qos.check_deadline()?;
                    }
                    out[ri] = Datum::Int64((pos + 1) as i64);
                }
            }
            "RANK" => {
                for (pos, &ri) in part.iter().enumerate() {
                    if pos & 255 == 0 {
                        qos.check_deadline()?;
                    }
                    out[ri] = Datum::Int64((peer_lo[pos] + 1) as i64);
                }
            }
            "DENSE_RANK" => {
                let mut r = 1i64;
                for (pos, &ri) in part.iter().enumerate() {
                    if pos & 255 == 0 {
                        qos.check_deadline()?;
                    }
                    if pos > 0 && peer_lo[pos] != peer_lo[pos - 1] {
                        r += 1;
                    }
                    out[ri] = Datum::Int64(r);
                }
            }
            "NTILE" => {
                let d = arg_exprs
                    .first()
                    .ok_or_else(|| DbError::SemanticError("NTILE requires argument".into()))?;
                let buckets = eval_expr(d, &rows[part[0]], scope)?
                    .as_i64()
                    .filter(|&x| x >= 1)
                    .ok_or_else(|| {
                        DbError::SemanticError("NTILE argument must be a positive integer".into())
                    })? as usize;
                let (base, rem, mut cur) = (plen / buckets, plen % buckets, 0usize);
                for b in 0..buckets.min(plen) {
                    for _ in 0..(base + usize::from(b < rem)) {
                        if cur < plen {
                            out[part[cur]] = Datum::Int64((b + 1) as i64);
                            cur += 1;
                        }
                    }
                }
            }
            "LAG" | "LEAD" => {
                let vals = arg0_vals.as_ref().ok_or_else(|| {
                    DbError::SemanticError(format!("{fname} requires expression argument"))
                })?;
                for (pos, &ri) in part.iter().enumerate() {
                    if pos & 255 == 0 {
                        qos.check_deadline()?;
                    }
                    let offset = if let Some(oe) = arg_exprs.get(1) {
                        let od = eval_expr(oe, &rows[ri], scope)?;
                        if od.is_null() {
                            out[ri] = Datum::Null;
                            continue;
                        }
                        od.as_i64().filter(|&x| x >= 0).ok_or_else(|| {
                            DbError::SemanticError(format!(
                                "{fname} offset must be a non-negative integer"
                            ))
                        })? as usize
                    } else {
                        1
                    };
                    let target = if fname == "LAG" {
                        pos.checked_sub(offset)
                    } else {
                        pos.checked_add(offset).filter(|&p| p < plen)
                    };
                    out[ri] = match target {
                        Some(tp) => vals[tp].clone(),
                        None => match arg_exprs.get(2) {
                            Some(e) => eval_expr(e, &rows[ri], scope)?,
                            None => Datum::Null,
                        },
                    };
                }
            }
            "COUNT" if is_distinct => {
                // Bench #01: O(N) incremental frequency-map sliding window for COUNT(DISTINCT) OVER!
                let vs = arg0_vals
                    .as_ref()
                    .ok_or_else(|| DbError::SyntaxError("COUNT(DISTINCT *) is invalid".into()))?;
                let keys: Vec<Option<EqKey>> = vs
                    .iter()
                    .enumerate()
                    .map(|(p, v)| {
                        (is_inc(p) && !v.is_null()).then(|| EqKey::from_datum(v, arg0_col))
                    })
                    .collect();
                let (mut freq, mut ql, mut qr) = (HashMap::<&EqKey, usize>::new(), 0usize, 0usize);
                for (pos, &ri) in part.iter().enumerate() {
                    if pos & 255 == 0 {
                        qos.check_deadline()?;
                    }
                    let (lo, hi) = get_bounds(pos)?;
                    if lo > hi || lo >= plen {
                        out[ri] = Datum::Int64(0);
                        continue;
                    }
                    let hi = hi.min(plen - 1);
                    if lo < ql || hi + 1 < qr || qr < lo {
                        freq.clear();
                        ql = lo;
                        qr = lo;
                    }
                    while qr <= hi {
                        if let Some(ref k) = keys[qr] {
                            *freq.entry(k).or_insert(0) += 1;
                        }
                        qr += 1;
                    }
                    while ql < lo {
                        if let Some(ref k) = keys[ql]
                            && let Some(c) = freq.get_mut(k)
                        {
                            *c -= 1;
                            if *c == 0 {
                                freq.remove(k);
                            }
                        }
                        ql += 1;
                    }
                    out[ri] = Datum::Int64(freq.len() as i64);
                }
            }
            "COUNT" => {
                let (mut prefix_nn, mut acc) = (Vec::with_capacity(plen + 1), 0usize);
                prefix_nn.push(0);
                for p in 0..plen {
                    if is_inc(p) && arg0_vals.as_ref().is_none_or(|vs| !vs[p].is_null()) {
                        acc += 1;
                    }
                    prefix_nn.push(acc);
                }
                for (pos, &ri) in part.iter().enumerate() {
                    if pos & 255 == 0 {
                        qos.check_deadline()?;
                    }
                    let (lo, hi) = get_bounds(pos)?;
                    out[ri] = Datum::Int64(if lo > hi || lo >= plen {
                        0
                    } else {
                        (prefix_nn[hi.min(plen - 1) + 1] - prefix_nn[lo]) as i64
                    });
                }
            }
            "SUM" | "AVG" => {
                let vs = arg0_vals
                    .as_ref()
                    .ok_or_else(|| DbError::SemanticError(format!("{fname} requires argument")))?;
                let (mut parsed, mut any_float, mut has_wide) =
                    (Vec::with_capacity(plen), false, false);
                for (p, raw_v) in vs.iter().enumerate() {
                    // BUG-39f: Always unwrap JSON scalar values (including for WideDecimal paths).
                    let Some(v) = is_inc(p).then(|| unwrap_win_datum(raw_v)).flatten() else {
                        parsed.push(None);
                        continue;
                    };
                    if matches!(v, Datum::WideDecimal(_)) {
                        has_wide = true;
                    }
                    let num = classify_win_num(&v);
                    if matches!(num, WinNum::Float(_)) {
                        any_float = true;
                    }
                    parsed.push(Some((
                        if is_distinct {
                            EqKey::from_datum(&v, arg0_col)
                        } else {
                            EqKey::Val(Datum::Null)
                        },
                        num,
                    )));
                }
                if is_distinct {
                    // Bench #01, R2-05 & BUG-98: O(N) incremental frequency-map sliding window for
                    // exact & float SUM/AVG(DISTINCT) OVER using exact BigDecimal accumulation for
                    // finite floats so sliding eviction never suffers catastrophic cancellation.
                    let (mut freq, mut ql, mut qr) =
                        (HashMap::<&EqKey, (usize, &WinNum)>::new(), 0usize, 0usize);
                    let (mut dcnt, mut fcnt, mut ni64, mut esum, mut f_exact, mut non_fin) = (
                        0u64,
                        0u64,
                        0u64,
                        BigDecimal::from(0),
                        BigDecimal::from(0),
                        0u64,
                    );
                    for (pos, &ri) in part.iter().enumerate() {
                        if pos & 255 == 0 {
                            qos.check_deadline()?;
                        }
                        let (lo, hi) = get_bounds(pos)?;
                        if lo > hi || lo >= plen {
                            out[ri] = Datum::Null;
                            continue;
                        }
                        let hi = hi.min(plen - 1);
                        if lo < ql || hi + 1 < qr || qr < lo {
                            freq.clear();
                            ql = lo;
                            qr = lo;
                            dcnt = 0;
                            fcnt = 0;
                            ni64 = 0;
                            esum = BigDecimal::from(0);
                            f_exact = BigDecimal::from(0);
                            non_fin = 0;
                        }
                        while qr <= hi {
                            if let Some((ref k, ref wn)) = parsed[qr] {
                                match freq.get_mut(k) {
                                    Some((c, _)) => *c += 1,
                                    None => {
                                        freq.insert(k, (1, wn));
                                        dcnt += 1;
                                        match wn {
                                            WinNum::Float(f) => {
                                                fcnt += 1;
                                                ni64 += 1;
                                                if let Ok(bd) = BigDecimal::try_from(*f) {
                                                    f_exact += bd;
                                                } else {
                                                    non_fin += 1;
                                                }
                                            }
                                            WinNum::Exact { val, is_i64 } => {
                                                if !*is_i64 {
                                                    ni64 += 1;
                                                }
                                                esum += val;
                                            }
                                        }
                                    }
                                }
                            }
                            qr += 1;
                        }
                        while ql < lo {
                            if let Some((ref k, _)) = parsed[ql]
                                && let Some(wn) = freq.get_mut(k).and_then(|(c, wn)| {
                                    *c -= 1;
                                    (*c == 0).then_some(*wn)
                                })
                            {
                                freq.remove(k);
                                dcnt -= 1;
                                match wn {
                                    WinNum::Float(f) => {
                                        fcnt -= 1;
                                        ni64 -= 1;
                                        if let Ok(bd) = BigDecimal::try_from(*f) {
                                            f_exact -= bd;
                                        } else {
                                            non_fin -= 1;
                                        }
                                    }
                                    WinNum::Exact { val, is_i64 } => {
                                        if !*is_i64 {
                                            ni64 -= 1;
                                        }
                                        esum -= val;
                                    }
                                }
                            }
                            ql += 1;
                        }
                        out[ri] = if dcnt == 0 {
                            Datum::Null
                        } else if fcnt > 0 {
                            let s: f64 = if non_fin == 0 {
                                let total = &f_exact + &esum;
                                total.to_f64().unwrap_or_else(|| {
                                    if total.sign() == bigdecimal::num_bigint::Sign::Minus {
                                        f64::NEG_INFINITY
                                    } else {
                                        f64::INFINITY
                                    }
                                })
                            } else {
                                freq.values()
                                    .map(|(_, wn)| match wn {
                                        WinNum::Float(f) => *f,
                                        WinNum::Exact { val, .. } => val.to_f64().unwrap_or(0.0),
                                    })
                                    .sum()
                            };
                            Datum::Float64(if fname == "AVG" { s / dcnt as f64 } else { s })
                        } else {
                            finalize_exact_window_agg(&fname, &esum, dcnt, ni64 == 0, has_wide)?
                        };
                    }
                } else {
                    let (mut pcnt, mut pfloat, mut pni64, mut pexact) = (
                        Vec::with_capacity(plen + 1),
                        Vec::with_capacity(plen + 1),
                        Vec::with_capacity(plen + 1),
                        Vec::with_capacity(plen + 1),
                    );
                    let (mut ca, mut fa, mut na, mut ea) = (0u64, 0u64, 0u64, BigDecimal::from(0));
                    pcnt.push(0);
                    pfloat.push(0);
                    pni64.push(0);
                    pexact.push(BigDecimal::from(0));
                    for item in &parsed {
                        match item {
                            Some((_, WinNum::Float(_))) => {
                                ca += 1;
                                fa += 1;
                                na += 1;
                            }
                            Some((_, WinNum::Exact { val, is_i64 })) => {
                                ca += 1;
                                if !*is_i64 {
                                    na += 1;
                                }
                                ea += val;
                            }
                            None => {}
                        }
                        pcnt.push(ca);
                        pfloat.push(fa);
                        pni64.push(na);
                        pexact.push(ea.clone());
                    }
                    let fvals: Vec<f64> = if any_float {
                        parsed
                            .iter()
                            .map(|it| match it {
                                Some((_, WinNum::Float(f))) => *f,
                                Some((_, WinNum::Exact { val, .. })) => val.to_f64().unwrap_or(0.0),
                                None => 0.0,
                            })
                            .collect()
                    } else {
                        Vec::new()
                    };
                    let (mut q, mut ql, mut qr) = (TwoStackSum::default(), 0usize, 0usize);
                    for (pos, &ri) in part.iter().enumerate() {
                        if pos & 255 == 0 {
                            qos.check_deadline()?;
                        }
                        let (lo, hi) = get_bounds(pos)?;
                        if lo > hi || lo >= plen {
                            out[ri] = Datum::Null;
                            continue;
                        }
                        let (hi, cnt) = (hi.min(plen - 1), pcnt[hi.min(plen - 1) + 1] - pcnt[lo]);
                        out[ri] = if cnt == 0 {
                            Datum::Null
                        } else if any_float && pfloat[hi + 1] > pfloat[lo] {
                            if lo < ql || hi + 1 < qr || qr < lo {
                                q.clear();
                                ql = lo;
                                qr = lo;
                            }
                            while qr <= hi {
                                q.push(fvals[qr]);
                                qr += 1;
                            }
                            while ql < lo {
                                q.pop();
                                ql += 1;
                            }
                            let s = q.sum();
                            Datum::Float64(if fname == "AVG" { s / cnt as f64 } else { s })
                        } else {
                            finalize_exact_window_agg(
                                &fname,
                                &(&pexact[hi + 1] - &pexact[lo]),
                                cnt,
                                pni64[hi + 1] == pni64[lo],
                                has_wide,
                            )?
                        };
                    }
                }
            }
            "FIRST_VALUE" | "LAST_VALUE" => {
                let vs = arg0_vals
                    .as_ref()
                    .ok_or_else(|| DbError::SemanticError(format!("{fname} requires argument")))?;
                for (pos, &ri) in part.iter().enumerate() {
                    if pos & 255 == 0 {
                        qos.check_deadline()?;
                    }
                    let (lo, hi) = get_bounds(pos)?;
                    out[ri] = if lo > hi || lo >= plen {
                        Datum::Null
                    } else if fname == "FIRST_VALUE" {
                        vs[lo].clone()
                    } else {
                        vs[hi.min(plen - 1)].clone()
                    };
                }
            }
            "MIN" | "MAX" => {
                let vs = arg0_vals
                    .as_ref()
                    .ok_or_else(|| DbError::SemanticError(format!("{fname} requires argument")))?;
                let (is_min, mut dq, mut rp, mut prev_lo) =
                    (fname == "MIN", VecDeque::<usize>::new(), 0usize, 0usize);
                for (pos, &ri) in part.iter().enumerate() {
                    if pos & 255 == 0 {
                        qos.check_deadline()?;
                    }
                    let (lo, hi) = get_bounds(pos)?;
                    if lo > hi || lo >= plen {
                        out[ri] = Datum::Null;
                        continue;
                    }
                    let hi = hi.min(plen - 1);
                    if lo < prev_lo || hi + 1 < rp || rp < lo {
                        dq.clear();
                        rp = lo;
                    }
                    prev_lo = lo;
                    while rp <= hi {
                        if is_inc(rp) && !vs[rp].is_null() {
                            while dq.back().is_some_and(|&b| {
                                let ord = cmp_datum_collation(&vs[b], &vs[rp], arg0_col);
                                if is_min {
                                    ord != Ordering::Less
                                } else {
                                    ord != Ordering::Greater
                                }
                            }) {
                                dq.pop_back();
                            }
                            dq.push_back(rp);
                        }
                        rp += 1;
                    }
                    while dq.front().is_some_and(|&f| f < lo) {
                        dq.pop_front();
                    }
                    out[ri] = dq.front().map_or(Datum::Null, |&idx| vs[idx].clone());
                }
            }
            other => return Err(DbError::Unsupported(format!("window function '{other}'"))),
        }
    }
    Ok((out, out_col))
}
#[allow(clippy::too_many_arguments)]
fn resolve_frame_bounds(
    frame: &CompiledFrame,
    pos: usize,
    plen: usize,
    peer_lo: &[usize],
    peer_hi: &[usize],
    group_bounds: &[(usize, usize)],
    row_group: &[usize],
    order_keys: &[Vec<Datum>],
    order_dirs: &[(bool, Option<bool>)],
    order_cols: &[Collation],
) -> DbResult<(usize, usize)> {
    let resolve_one = |b: &ResolvedBound, is_start: bool| -> DbResult<isize> {
        Ok(match b {
            ResolvedBound::UnboundedStart => 0,
            ResolvedBound::UnboundedEnd => (plen as isize) - 1,
            ResolvedBound::CurrentRow => {
                if matches!(frame.units, FrameUnits::Range | FrameUnits::Groups) {
                    (if is_start { peer_lo[pos] } else { peer_hi[pos] }) as isize
                } else {
                    pos as isize
                }
            }
            ResolvedBound::RowsOffset(off) => (pos as isize).saturating_add(*off),
            ResolvedBound::GroupsOffset(off) => {
                let (ng, tg) = (
                    group_bounds.len() as isize,
                    (row_group[pos] as isize).saturating_add(*off),
                );
                if tg < 0 {
                    if is_start { 0 } else { -1 }
                } else if tg >= ng {
                    if is_start {
                        plen as isize
                    } else {
                        (plen as isize) - 1
                    }
                } else {
                    let (gs, ge) = group_bounds[tg as usize];
                    (if is_start { gs } else { ge }) as isize
                }
            }
            ResolvedBound::RangeOffset { delta, preceding } => {
                let cur = &order_keys[pos][0];
                if cur.is_null() {
                    return Ok((if is_start { peer_lo[pos] } else { peer_hi[pos] }) as isize);
                }
                let (((asc, nf), col), sub) = (
                    (order_dirs[0], order_cols[0]),
                    if order_dirs[0].0 {
                        *preceding
                    } else {
                        !*preceding
                    },
                );
                let wide_int = match (cur, delta) {
                    (Datum::Int64(c), Datum::Int64(d)) => Some(if sub {
                        (*c as i128) - (*d as i128)
                    } else {
                        (*c as i128) + (*d as i128)
                    }),
                    _ => None,
                };
                let arith = if wide_int.is_some() {
                    None
                } else {
                    match eval_arithmetic(
                        cur,
                        &if sub {
                            BinaryOperator::Minus
                        } else {
                            BinaryOperator::Plus
                        },
                        delta,
                    ) {
                        Ok(t) => Some(Ok(t)),
                        Err(DbError::DataOutOfRange(_)) => Some(Err(sub)),
                        Err(e) => return Err(e),
                    }
                };
                let cmp_to = |k: &Datum| match (wide_int, &arith) {
                    (Some(w), _) => {
                        if let Datum::Int64(ki) = k {
                            let o = (*ki as i128).cmp(&w);
                            if asc { o } else { o.reverse() }
                        } else {
                            cmp_one_datum(k, &Datum::Decimal(Decimal::from(w)), asc, nf, col)
                        }
                    }
                    (_, Some(Ok(t))) => cmp_one_datum(k, t, asc, nf, col),
                    (_, Some(Err(uf))) => {
                        let r = if *uf {
                            Ordering::Greater
                        } else {
                            Ordering::Less
                        };
                        if asc { r } else { r.reverse() }
                    }
                    _ => unreachable!(),
                };
                let pp = order_keys.partition_point(|rk| {
                    (rk[0].is_null() && nf.unwrap_or(asc))
                        || (!rk[0].is_null()
                            && if is_start {
                                cmp_to(&rk[0]) == Ordering::Less
                            } else {
                                cmp_to(&rk[0]) != Ordering::Greater
                            })
                }) as isize;
                if is_start { pp } else { pp - 1 }
            }
        })
    };
    let (lo_i, hi_i) = (
        resolve_one(&frame.start, true)?.max(0),
        resolve_one(&frame.end, false)?,
    );
    if hi_i < 0 || lo_i > hi_i {
        Ok((1, 0))
    } else {
        Ok((lo_i as usize, (hi_i as usize).min(plen.saturating_sub(1))))
    }
}
#[inline]
fn cmp_one_datum(va: &Datum, vb: &Datum, asc: bool, nf: Option<bool>, col: Collation) -> Ordering {
    match (va.is_null(), vb.is_null()) {
        (true, true) => Ordering::Equal,
        (true, false) => {
            if nf.unwrap_or(asc) {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (false, true) => {
            if nf.unwrap_or(asc) {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        (false, false) => {
            // BUG-99 / BUG-105: delegate to `cmp_datum_collation` so BOOL vs INT, cross-column
            // ENUMs, and PAD SPACE / CI collations sort identically to WHERE comparisons.
            let o = cmp_datum_collation(va, vb, col);
            if asc { o } else { o.reverse() }
        }
    }
}
fn cmp_datum_slices(
    a: &[Datum],
    b: &[Datum],
    dirs: &[(bool, Option<bool>)],
    cols: &[Collation],
) -> Ordering {
    for (((va, vb), &(asc, nf)), &col) in a.iter().zip(b).zip(dirs).zip(cols) {
        let o = cmp_one_datum(va, vb, asc, nf, col);
        if o != Ordering::Equal {
            return o;
        }
    }
    Ordering::Equal
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    #[test]
    fn i256_prefix_sum_and_avg_exact() {
        let d5 = Decimal::from_str("50000000000000000000000000000").unwrap();
        let b5 = BigDecimal::from_str("50000000000000000000000000000").unwrap();
        let bm5 = -&b5;
        let d1 = Decimal::from(1);
        let b1 = BigDecimal::from(1);
        let acc1 = b5.clone();
        let acc2 = &acc1 + &b5;
        let acc3 = &acc2 + &bm5;
        let acc4 = &acc3 + &b1;
        assert_eq!(
            finalize_exact_window_agg("SUM", &(&acc4 - &acc1), 3, false, false).unwrap(),
            Datum::Decimal(d1)
        );
        assert!(matches!(
            finalize_exact_window_agg("SUM", &acc2, 2, false, false),
            Err(DbError::DataOutOfRange(_))
        ));
        assert_eq!(
            finalize_exact_window_agg("AVG", &acc2, 2, false, false).unwrap(),
            Datum::Decimal(d5)
        );
        let big = Decimal::from(9007199254740993i64);
        assert_eq!(
            finalize_exact_window_agg(
                "AVG",
                &BigDecimal::from(9007199254740993i64),
                1,
                true,
                false
            )
            .unwrap(),
            Datum::Decimal(big)
        );
        assert_eq!(
            finalize_exact_window_agg(
                "SUM",
                &BigDecimal::from_str("50000000000000000000000000000.0000").unwrap(),
                1,
                false,
                false
            )
            .unwrap(),
            Datum::Decimal(d5)
        );
    }
}
