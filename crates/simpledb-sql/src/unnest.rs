use crate::expr::{Coercibility::Column as ColCo, Coercibility::Default as DefCo, *};
use crate::planner::collect_and_conjuncts;
use crate::qos::QueryQos;
use crate::window::{expr_has_window, projection_has_window};
use bigdecimal::BigDecimal as Bd;
use rust_decimal::prelude::ToPrimitive;
use simpledb_common::{Collation as C, Datum as D, *};
use sqlparser::ast::{
    self as ast, BinaryOperator, BinaryOperator as Op, Expr, Expr as E, FunctionArg::Unnamed as Un,
    FunctionArgExpr as Fa, FunctionArguments::List, Query, Select, SelectItem, SetExpr, Visit,
    visit_expressions,
};
use std::cmp::Ordering::{Greater, Less};
use std::collections::{HashMap, HashSet};
use std::ops::ControlFlow::{Break, Continue};
macro_rules! go {
    (ret $c:expr => $v:expr) => { if $c { return $v; } };
    (grab $e:expr, $p:pat => $r:expr) => { match $e { $p => $r, _ => return None } };
    (iff $c:expr => $t:expr, $f:expr) => { if $c { $t } else { $f } };
    (mk $($t:ident)::+ => $($f:ident $(: $v:expr)?),* $(,)?) => { $($t)::+ { $($f $(: $v)?),* } };
}
macro_rules! fns {
    () => {};
    ($(#[$m:meta])* $v:vis fn $n:ident $(<$($lt:lifetime),*>)? ($($p:tt)*) $(-> $r:ty)?
        => $b:block; $($t:tt)*) => {
        $(#[$m])* $v fn $n $(<$($lt),*>)? ($($p)*) $(-> $r)? $b
        fns!($($t)*);
    };
}
#[derive(Debug, Clone)]
pub struct CorrEq {
    pub outer_col_idx: usize,
    pub inner_expr: Expr,
    pub outer_collation: Collation,
    pub inner_lhs: bool,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScalarAggKind {
    CountStar,
    CountExpr,
    Sum,
    Avg,
    Min,
    Max,
}
type Agg = ScalarAggKind;
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScalarProjKind {
    Agg(ScalarAggKind),
    Lookup,
}
#[derive(Debug, Clone)]
pub enum UnnestSpec {
    Exists {
        negated: bool,
        corr_eqs: Vec<CorrEq>,
        inner_query: Query,
    },
    InSubquery {
        negated: bool,
        lhs_expr: Expr,
        corr_eqs: Vec<CorrEq>,
        inner_query: Query,
    },
    ScalarAggCmp {
        lhs_expr: Expr,
        op: BinaryOperator,
        kind: ScalarProjKind,
        corr_eqs: Vec<CorrEq>,
        inner_query: Query,
        subquery_on_left: bool,
    },
}
#[derive(Debug, Clone)]
pub struct ScalarProjUnnest {
    pub kind: ScalarProjKind,
    pub corr_eqs: Vec<CorrEq>,
    pub inner_query: Query,
}
impl UnnestSpec {
    pub fn describe(&self) -> &'static str {
        match self {
            Self::Exists { negated: false, .. } => "SubqueryUnnest(HashSemiJoin)",
            Self::Exists { negated: true, .. } => "SubqueryUnnest(HashAntiJoin)",
            Self::InSubquery { negated: false, .. } => "SubqueryUnnest(GroupedHashSemiJoin)",
            Self::InSubquery { negated: true, .. } => "SubqueryUnnest(GroupedHashAntiJoin)",
            Self::ScalarAggCmp { .. } => "SubqueryUnnest(ScalarAggHashJoin)",
        }
    }
}
type Ctx<'a> = (&'a RowScope, Vec<String>, &'a HashSet<String>);
fn group_inner<V: Default>(
    rows: Vec<Row>,
    (eqs, ic, qos): (&[CorrEq], &[C], &QueryQos),
    bytes: u64,
    mut fold: impl FnMut(&mut V, D, bool) -> DbResult<()>,
) -> DbResult<HashMap<Vec<EqKey>, V>> {
    let (k, mut m) = (eqs.len(), HashMap::new());
    for (i, mut r) in rows.into_iter().enumerate() {
        let _ = (i & 255 == 0).then(|| qos.check_deadline()).transpose()?;
        if let Some(key) = corr_key(&r, eqs, ic, false) {
            let v = go!(iff k < r.len() => r.swap_remove(k), D::Null);
            let is_new = !m.contains_key(&key);
            let _ = is_new.then(|| qos.try_alloc(bytes)).transpose()?;
            fold(m.entry(key).or_default(), v, is_new)?;
        }
    }
    Ok(m)
}
fns! {
fn any_expr(n: &impl Visit, f: impl Fn(&Expr) -> bool) -> bool => {
    visit_expressions(n, |e| if f(e) { Break(()) } else { Continue(()) }).is_break()
};
fn proj_expr(it: &SelectItem) -> Option<&Expr> => {
    match it {
        SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => Some(e),
        _ => None,
    }
};
fn single_proj(sl: &Select) -> Option<&Expr> => {
    (sl.projection.len() == 1).then(|| proj_expr(&sl.projection[0])).flatten()
};
fn is_unnest_safe(e: &Expr) -> bool => {
    use Expr::*;
    !any_expr(e, |x| !matches!(x, Value(_) | Identifier(_) | CompoundIdentifier(_) | Nested(_)
        | Collate { .. } | IsNull(_) | IsNotNull(_) | IsTrue(_) | IsFalse(_) | Between { .. }
        | Like { .. } | ILike { .. } | In { target: ast::InTarget::List(_), .. }
        | BinaryOp { op: Op::Eq | Op::NotEq | Op::Lt | Op::LtEq | Op::Gt | Op::GtEq
            | Op::And | Op::Or | Op::Xor, .. }))
};
fn basic_sel(q: &Query) -> Option<&Select> => {
    let s = go!(grab &*q.body, SetExpr::Select(s) => s);
    let g = matches!(
        &s.group_by, ast::GroupByExpr::Expressions(v, m) if v.is_empty() && m.is_empty()
    );
    let ok = g && q.with.is_none() && q.limit_clause.is_none() && q.fetch.is_none()
        && q.locks.is_empty() && !s.from.is_empty() && s.having.is_none() && s.qualify.is_none()
        && s.top.is_none() && s.prewhere.is_none() && s.named_window.is_empty()
        && !projection_has_window(&s.projection);
    ok.then_some(s)
};
fn parse_agg(e: &Expr) -> Option<(Agg, Option<Expr>)> => {
    let f = go!(grab e, E::Function(f) => f);
    let l = go!(grab (&f.args, &f.over, &f.filter), (List(l), None, None) => l);
    go!(ret l.duplicate_treatment.is_some() => None);
    let nm = object_name_last(&f.name).to_ascii_uppercase();
    let (k, a) = (nm.as_str(), l.args.as_slice());
    if let [Un(Fa::Expr(x))] = a {
        let r = [("COUNT", Agg::CountExpr), ("SUM", Agg::Sum), ("AVG", Agg::Avg),
            ("MIN", Agg::Min), ("MAX", Agg::Max)];
        return r.into_iter().find_map(|(n, g)| (n == k).then(|| (g, Some(x.clone()))));
    }
    (k == "COUNT" && matches!(a, [Un(Fa::Wildcard)])).then_some((Agg::CountStar, None))
};
fn ctx_new<'a>(sl: &Select, o: &'a RowScope, c: &'a HashSet<String>) -> Option<Ctx<'a>> => {
    use sqlparser::ast::TableFactor::{Derived, NestedJoin, Table};
    let is_is = |x: String| x.trim_matches('`').eq_ignore_ascii_case("information_schema");
    let (mut a, js) = (Vec::new(), sl.from.iter().flat_map(|t| &t.joins).collect::<Vec<_>>());
    for f in sl.from.iter().map(|t| &t.relation).chain(js.iter().map(|j| &j.relation)) {
        go!(ret matches!(f, Derived { .. } | NestedJoin { .. }) => None);
        if let Table { name: n, alias, .. } = f {
            let s = n.0.get(n.0.len().wrapping_sub(2)).map(ToString::to_string);
            go!(ret s.is_some_and(is_is) => None);
            let al = alias.as_ref().map(|x| x.name.value.clone());
            a.push(al.unwrap_or_else(|| object_name_last(n)));
        }
    }
    let ctx = (o, a, c);
    (!js.iter().any(|j| refs_outer(&ctx, &j.join_operator))).then_some(ctx)
};
fn ctx_ident(c: &Ctx<'_>, e: &Expr) -> Option<usize> => {
    let (t, col) = match e {
        E::Nested(i) => return ctx_ident(c, i),
        E::CompoundIdentifier(id) if id.len() >= 2 => {
            let (t, col) = (&id[id.len() - 2].value, &id[id.len() - 1].value);
            go!(ret c.1.iter().any(|x| x.eq_ignore_ascii_case(t)) => None);
            (Some(t.as_str()), col)
        }
        E::Identifier(i) if !c.2.contains(&i.value.to_ascii_lowercase()) => (None, &i.value),
        _ => return None,
    };
    c.0.resolve(t, col).ok()
};
fn refs_outer(c: &Ctx<'_>, n: &impl Visit) -> bool => {
    use sqlparser::ast::InTarget::Subquery as InSq;
    any_expr(n, |e| {
        ctx_ident(c, e).is_some()
            || matches!(e, E::Subquery(_) | E::Exists { .. } | E::In { target: InSq(_), .. })
    })
};
fn plan_inner(
    sq: &Query, sl: &Select, c: &Ctx<'_>, ex: Option<Expr>,
) -> Option<(Vec<CorrEq>, Query)> => {
    let (mut conjs, mut eqs, mut rem) = (Vec::new(), Vec::new(), Vec::new());
    collect_and_conjuncts(sl.selection.as_ref()?, &mut conjs);
    let pair = |a: &Expr, b: &Expr, inner_lhs: bool| {
        let i = ctx_ident(c, a)?;
        let id = any_expr(b, |x| matches!(x, E::Identifier(_) | E::CompoundIdentifier(_)));
        let oc = c.0.bindings.get(i).map_or(C::Utf8mb4Bin, |x| x.collation);
        (!refs_outer(c, b) && id && is_unnest_safe(b)).then(|| {
            go!(mk CorrEq => outer_col_idx: i, inner_expr: b.clone(), outer_collation: oc, inner_lhs)
        })
    };
    for cj in conjs {
        if let E::BinaryOp { left, op: Op::Eq, right } = cj
            && !has_explicit_collate(left) && !has_explicit_collate(right)
            && let Some(eq) = pair(left, right, false).or_else(|| pair(right, left, true))
        { eqs.push(eq); } else {
            go!(ret refs_outer(c, cj) || !is_unnest_safe(cj) => None);
            rem.push(cj.clone());
        }
    }
    go!(ret eqs.is_empty() => None);
    let (mut s, mut q) = (sl.clone(), sq.clone());
    (s.distinct, q.order_by, q.limit_clause) = (None, None, None);
    let ie = eqs.iter().map(|x| x.inner_expr.clone()).chain(ex);
    s.projection = ie.map(SelectItem::UnnamedExpr).collect();
    let and = |l: E, r: E| go!(mk E::BinaryOp => left: l.into(), op: Op::And, right: r.into());
    s.selection = rem.into_iter().reduce(and);
    q.body = SetExpr::Select(s.into()).into();
    Some((eqs, q))
};
fn corr_key(r: &Row, eqs: &[CorrEq], ic: &[C], out: bool) -> Option<Vec<EqKey>> => {
    eqs.iter().enumerate().map(|(i, ce)| {
        let v = r.get(if out { ce.outer_col_idx } else { i })?;
        let ic_i = ic.get(i).copied().unwrap_or_default();
        let c = if ce.inner_lhs { combine_collation(ic_i, ce.outer_collation) }
            else { combine_collation(ce.outer_collation, ic_i) };
        (!v.is_null()).then(|| EqKey::from_datum(v, c))
    }).collect()
};
fn eff_coll(l: &Expr, o: &RowScope, ic: &[C], io: &[Coercibility], k: Option<usize>, sq_l: bool) -> C => {
    let oc = expr_collation_info(l, o);
    let sc = k.map_or((C::Utf8mb4Bin, DefCo), |i| {
        (ic.get(i).copied().unwrap_or(C::Utf8mb4Bin), io.get(i).copied().unwrap_or(ColCo))
    });
    if sq_l { combine_collation_info(sc, oc).0 } else { combine_collation_info(oc, sc).0 }
};
fn scan_ty<'a>(mut it: impl Iterator<Item = Option<&'a D>>) -> Option<(bool, bool)> => {
    it.try_fold((false, false), |(b, s), d| match d {
        Some(D::Jsonb(_)) => None, Some(D::Bytes(_)) => Some((true, s)),
        Some(D::String(_) | D::Enum(_, _)) => Some((b, true)), _ => Some((b, s)),
    })
};
fn feed_agg((c, acc): &mut (i64, Option<D>), k: Agg, mut v: D, cl: C) => {
    match k {
        Agg::CountStar => *c += 1,
        Agg::CountExpr => *c += i64::from(!v.is_null()),
        Agg::Min | Agg::Max if !v.is_null() => {
            let w = [Greater, Less][usize::from(k == Agg::Min)];
            let _ = acc.as_ref().is_none_or(|b| cmp_datum_collation(&v, b, cl) == w)
                .then(|| *acc = Some(v));
        }
        Agg::Sum | Agg::Avg => {
            if let D::Jsonb(ref j) = v
                && j.as_ref().object_len().is_none() && j.as_ref().array_len().is_none()
            { v = j.as_ref().to_datum(); }
            if v.is_null() { return; }
            *c += 1;
            let a = acc.get_or_insert(D::Int64(0));
            let bd = |x: &D| x.as_big_decimal().unwrap_or_default();
            let fsum = |x: &D, y: f64| D::Float64(x.as_f64().unwrap_or(0.0) + y);
            if matches!(a, D::Float64(_)) || matches!(v, D::Float64(_)) {
                *a = fsum(a, v.as_f64().unwrap_or(0.0));
            } else if matches!(a, D::WideDecimal(_)) || matches!(v, D::WideDecimal(_)) {
                *a = D::WideDecimal(bd(a) + bd(&v));
            } else if let (D::Int64(s), D::Int64(i)) = (&mut *a, &v)
                && let Some(n) = s.checked_add(*i) { *s = n; }
            else if let Some(d) = v.as_decimal() {
                let s = a.as_decimal().unwrap_or(Decimal::ZERO).checked_add(d);
                *a = s.map_or_else(|| D::WideDecimal(bd(a) + bd(&v)), D::Decimal);
            } else if let Some(f) = v.as_f64() { *a = fsum(a, f); }
        }
        _ => {}
    }
};
fn fin_agg((c, d): (i64, Option<D>), k: Agg) -> D => {
    match (k, d) {
        (Agg::CountStar | Agg::CountExpr, _) => D::Int64(c),
        (Agg::Sum, Some(D::WideDecimal(w))) => D::exact_decimal(w),
        (Agg::Avg, Some(D::Float64(f))) => D::Float64(f / c as f64),
        (Agg::Avg, Some(D::WideDecimal(w))) =>
            D::exact_decimal((w / Bd::from(c)).round(38).normalized()),
        (Agg::Avg, Some(x)) => {
            let s = x.as_decimal().unwrap_or(Decimal::ZERO);
            s.checked_div(Decimal::from(c))
                .map_or_else(|| D::Float64(s.to_f64().unwrap_or(0.0) / c as f64), D::Decimal)
        }
        (_, x) => x.unwrap_or(D::Null),
    }
};
fn filter_rows(rows: Vec<Row>, qos: &QueryQos, mut keep: impl FnMut(&Row) -> DbResult<bool>)
    -> DbResult<Vec<Row>> => {
    let mut out = Vec::with_capacity(rows.len());
    for (i, r) in rows.into_iter().enumerate() {
        let _ = (i & 255 == 0).then(|| qos.check_deadline()).transpose()?;
        let _ = keep(&r)?.then(|| out.push(r));
    }
    Ok(out)
};
pub fn try_plan_scalar_proj_unnest(
    expr: &Expr, outer_scope: &RowScope, inner_cols: &HashSet<String>,
) -> Option<ScalarProjUnnest> => {
    let sq = go!(grab expr, E::Subquery(sq) => sq);
    let sl = basic_sel(sq)?;
    let (pe, ctx) = (single_proj(sl)?, ctx_new(sl, outer_scope, inner_cols)?);
    let (kind, val) = if let Some((ak, arg)) = parse_agg(pe) {
        go!(ret arg.as_ref().is_some_and(|a| refs_outer(&ctx, a) || !is_unnest_safe(a)) => None);
        let one = || E::Value(ast::Value::Number("1".into(), false).into());
        (ScalarProjKind::Agg(ak), arg.unwrap_or_else(one))
    } else {
        let ok = sl.distinct.is_none() && sq.order_by.is_none() && !expr_contains_agg(pe)
            && !expr_has_window(pe) && !expr_has_subquery(pe) && !refs_outer(&ctx, pe);
        go!(ret !(ok && is_unnest_safe(pe)) => None);
        (ScalarProjKind::Lookup, pe.clone())
    };
    let (corr_eqs, inner_query) = plan_inner(sq, sl, &ctx, Some(val))?;
    Some(go!(mk ScalarProjUnnest => kind, corr_eqs, inner_query))
};
pub fn try_plan_where_unnest(
    conjunct: &Expr, outer: &RowScope, ic: &impl Fn(&Select) -> HashSet<String>,
) -> Option<UnnestSpec> => {
    use UnnestSpec as Us;
    let plan_w = |sq: &Query, f: &dyn Fn(&Select, &Ctx<'_>) -> Option<Option<Expr>>| {
        let sl = basic_sel(sq)?;
        let cols = ic(sl);
        let ctx = ctx_new(sl, outer, &cols)?;
        plan_inner(sq, sl, &ctx, f(sl, &ctx)?)
    };
    match conjunct {
        E::Exists { subquery: sq, negated } => {
            let (corr_eqs, inner_query) = plan_w(sq, &|sl, ctx| {
                let ok = |e: &Expr| !expr_contains_agg(e) && !refs_outer(ctx, e);
                sl.projection.iter().filter_map(proj_expr).all(ok).then_some(None)
            })?;
            Some(go!(mk Us::Exists => negated: *negated, corr_eqs, inner_query))
        }
        E::In { expr: lhs, target: ast::InTarget::Subquery(sq), negated, .. }
            if !expr_has_subquery(lhs) && !matches!(lhs.as_ref(), E::Tuple(_)) =>
        {
            let (corr_eqs, inner_query) = plan_w(sq, &|sl, ctx| {
                let pe = single_proj(sl)?;
                let ok = !expr_contains_agg(pe) && !expr_has_window(pe) && is_unnest_safe(pe);
                (ok && !refs_outer(ctx, pe)).then(|| Some(pe.clone()))
            })?;
            let lhs_expr = (**lhs).clone();
            Some(go!(mk Us::InSubquery => negated: *negated, lhs_expr, corr_eqs, inner_query))
        }
        E::BinaryOp { left, op, right }
            if matches!(op, Op::Eq | Op::NotEq | Op::Lt | Op::LtEq | Op::Gt | Op::GtEq) =>
        {
            [(right, left, false), (left, right, true)].into_iter().find_map(|(s, ot, sl)| {
                let q = go!(grab s.as_ref(), E::Subquery(q) => q);
                go!(ret expr_has_subquery(ot) => None);
                let p = try_plan_scalar_proj_unnest(s, outer, &ic(basic_sel(q)?))?;
                Some(go!(mk Us::ScalarAggCmp => lhs_expr: (**ot).clone(), op: op.clone(),
                    kind: p.kind, corr_eqs: p.corr_eqs, inner_query: p.inner_query,
                    subquery_on_left: sl))
            })
        }
        _ => None,
    }
};
pub fn has_json_corr_values(o: &[Row], i: &[Row], eqs: &[CorrEq], val: bool) -> bool => {
    let k = eqs.len();
    let ob = scan_ty(o.iter().flat_map(|r| eqs.iter().map(|c| r.get(c.outer_col_idx))));
    let ib = scan_ty(i.iter().flat_map(|r| (0..k).map(|j| r.get(j))));
    let bad = val && i.iter().any(|r| matches!(r.get(k), Some(D::Jsonb(_) | D::Bytes(_))));
    bad || ob.zip(ib).is_none_or(|((ob, os), (ib, is))| (ob && is) || (ib && os))
};
pub fn build_scalar_proj_map(
    kind: ScalarProjKind, eqs: &[CorrEq], ir: Vec<Row>, ic: &[Collation], qos: &QueryQos,
) -> DbResult<HashMap<Vec<EqKey>, Option<Datum>>> => {
    let vc = ic.get(eqs.len()).copied().unwrap_or(C::Utf8mb4Bin);
    match kind {
        ScalarProjKind::Lookup => {
            group_inner(ir, (eqs, ic, qos), 64, |s, v, n| { *s = n.then_some(v); Ok(()) })
        }
        ScalarProjKind::Agg(ak) => {
            let g = group_inner(ir, (eqs, ic, qos), 96, |a, v, _| { feed_agg(a, ak, v, vc); Ok(()) })?;
            Ok(g.into_iter().map(|(k, a)| (k, Some(fin_agg(a, ak)))).collect())
        }
    }
};
pub fn lookup_scalar_proj(
    row: &Row, eqs: &[CorrEq], ic: &[Collation],
    map: &HashMap<Vec<EqKey>, Option<Datum>>, empty: &Datum,
) -> DbResult<Datum> => {
    let err = || DbError::SemanticError("scalar subquery returned more than 1 row".into());
    match corr_key(row, eqs, ic, true).and_then(|k| map.get(&k)) {
        None => Ok(empty.clone()),
        Some(v) => v.clone().ok_or_else(err),
    }
};
pub fn apply_exists_unnest(
    rows: Vec<Row>, negated: bool, eqs: &[CorrEq], ir: Vec<Row>, ic: &[Collation], qos: &QueryQos,
) -> DbResult<Vec<Row>> => {
    let set = group_inner(ir, (eqs, ic, qos), 64, |_: &mut (), _, _| Ok(()))?;
    filter_rows(rows, qos, |r| {
        Ok(corr_key(r, eqs, ic, true).is_some_and(|k| set.contains_key(&k)) ^ negated)
    })
};
#[allow(clippy::too_many_arguments)]
pub fn apply_in_unnest(
    rows: Vec<Row>, outer: &RowScope, neg: bool, lhs: &Expr, eqs: &[CorrEq],
    ir: Vec<Row>, ic: &[Collation], ico: &[Coercibility], qos: &QueryQos,
) -> DbResult<Result<Vec<Row>, Vec<Row>>> => {
    let vc = eff_coll(lhs, outer, ic, ico, Some(eqs.len()), false);
    let g: HashMap<_, (HashSet<EqKey>, bool)> = group_inner(ir, (eqs, ic, qos), 96, |e: &mut (HashSet<EqKey>, bool), v, _| {
        let add = !v.is_null() && e.0.insert(EqKey::from_datum(&v, vc));
        e.1 |= v.is_null();
        add.then(|| qos.try_alloc(48)).transpose().map(|_| ())
    })?;
    let mut keep = Vec::with_capacity(rows.len());
    for (i, r) in rows.iter().enumerate() {
        let _ = (i & 255 == 0).then(|| qos.check_deadline()).transpose()?;
        let Some((vs, hn)) = corr_key(r, eqs, ic, true).and_then(|k| g.get(&k)) else {
            keep.push(neg);
            continue;
        };
        let lv = eval_expr(lhs, r, outer)?;
        go!(ret matches!(lv, D::Jsonb(_) | D::Bytes(_)) => Ok(Err(rows)));
        let hit = vs.contains(&EqKey::from_datum(&lv, vc));
        keep.push(!lv.is_null() && if hit { !neg } else { !*hn && neg });
    }
    Ok(Ok(rows.into_iter().zip(keep).filter_map(|(r, m)| m.then_some(r)).collect()))
};
#[allow(clippy::too_many_arguments)]
pub fn apply_scalar_agg_cmp_unnest(
    rows: Vec<Row>, outer: &RowScope, lhs: &Expr, op: &BinaryOperator, kind: ScalarProjKind,
    sq_l: bool, eqs: &[CorrEq], ir: Vec<Row>, ic: &[Collation], ico: &[Coercibility],
    qos: &QueryQos,
) -> DbResult<Vec<Row>> => {
    use ScalarProjKind as K;
    let map = build_scalar_proj_map(kind, eqs, ir, ic, qos)?;
    let cnt = matches!(kind, K::Agg(Agg::CountStar | Agg::CountExpr));
    let empty = go!(iff cnt => D::Int64(0), D::Null);
    let ui = matches!(kind, K::Lookup | K::Agg(Agg::Min | Agg::Max));
    let coll = eff_coll(lhs, outer, ic, ico, ui.then_some(eqs.len()), sq_l);
    filter_rows(rows, qos, |r| {
        let (ov, sv) = (eval_expr(lhs, r, outer)?, lookup_scalar_proj(r, eqs, ic, &map, &empty)?);
        let (lv, rv) = if sq_l { (&sv, &ov) } else { (&ov, &sv) };
        let nn = !lv.is_null() && !rv.is_null();
        Ok(nn && eval_binary_datum(lv, op, rv, coll)?.as_bool() == Some(true))
    })
};
}
