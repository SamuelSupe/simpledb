use crate::expr::{
    Coercibility, EqKey, RowScope, cmp_datum_collation, combine_collation_info, eval_binary_datum,
    eval_expr, expr_collation_info, expr_contains_agg, expr_has_subquery, has_explicit_collate,
    object_name_last,
};
use crate::planner::collect_and_conjuncts;
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use simpledb_common::{Collation, Datum, DbError, DbResult, Row};
use sqlparser::ast::{
    BinaryOperator, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, GroupByExpr, InTarget,
    JoinConstraint, JoinOperator, Query, Select, SelectItem, SetExpr, TableFactor, Value,
    visit_expressions,
};
use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::ops::ControlFlow;
#[derive(Debug, Clone)]
pub struct CorrEq {
    pub outer_col_idx: usize,
    pub inner_expr: Expr,
    pub outer_collation: Collation,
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
fn collect_inner_aliases(sel: &Select) -> HashSet<String> {
    let mut out = HashSet::new();
    for twj in &sel.from {
        for f in std::iter::once(&twj.relation).chain(twj.joins.iter().map(|j| &j.relation)) {
            match f {
                TableFactor::Table { name, alias, .. } => {
                    out.insert(
                        alias
                            .as_ref()
                            .map_or_else(|| object_name_last(name), |a| a.name.value.clone())
                            .to_ascii_lowercase(),
                    );
                }
                TableFactor::Derived { alias: Some(a), .. } => {
                    out.insert(a.name.value.to_ascii_lowercase());
                }
                _ => {}
            }
        }
    }
    out
}
fn expr_refs_outer(
    expr: &Expr,
    outer_scope: &RowScope,
    inner_aliases: &HashSet<String>,
    inner_cols: &HashSet<String>,
) -> bool {
    visit_expressions(expr, |e| match e {
        Expr::CompoundIdentifier(ids) if ids.len() >= 2 => {
            let (t, c) = (
                ids[ids.len() - 2].value.as_str(),
                ids[ids.len() - 1].value.as_str(),
            );
            if !inner_aliases.contains(&t.to_ascii_lowercase())
                && outer_scope.resolve(Some(t), c).is_ok()
            {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        }
        Expr::Identifier(id)
            if !inner_cols.contains(&id.value.to_ascii_lowercase())
                && outer_scope.resolve(None, &id.value).is_ok() =>
        {
            ControlFlow::Break(())
        }
        Expr::Subquery(_)
        | Expr::Exists { .. }
        | Expr::In {
            target: InTarget::Subquery(_),
            ..
        } => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    })
    .is_break()
}
fn resolve_outer_col_only(
    expr: &Expr,
    outer_scope: &RowScope,
    inner_aliases: &HashSet<String>,
    inner_cols: &HashSet<String>,
) -> Option<(usize, Collation)> {
    match expr {
        Expr::Nested(i) => resolve_outer_col_only(i, outer_scope, inner_aliases, inner_cols),
        Expr::CompoundIdentifier(ids) if ids.len() >= 2 => {
            let (t, c) = (
                ids[ids.len() - 2].value.as_str(),
                ids[ids.len() - 1].value.as_str(),
            );
            if inner_aliases.contains(&t.to_ascii_lowercase()) {
                return None;
            }
            let idx = outer_scope.resolve(Some(t), c).ok()?;
            Some((
                idx,
                outer_scope
                    .bindings
                    .get(idx)
                    .map_or(Collation::Utf8mb4Bin, |b| b.collation),
            ))
        }
        Expr::Identifier(id) if !inner_cols.contains(&id.value.to_ascii_lowercase()) => {
            let idx = outer_scope.resolve(None, &id.value).ok()?;
            Some((
                idx,
                outer_scope
                    .bindings
                    .get(idx)
                    .map_or(Collation::Utf8mb4Bin, |b| b.collation),
            ))
        }
        _ => None,
    }
}
fn is_pure_inner_expr(
    expr: &Expr,
    outer_scope: &RowScope,
    inner_aliases: &HashSet<String>,
    inner_cols: &HashSet<String>,
) -> bool {
    !expr_refs_outer(expr, outer_scope, inner_aliases, inner_cols)
        && visit_expressions(expr, |e| {
            if matches!(e, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        })
        .is_break()
}
fn factor_disallowed_for_unnest(f: &TableFactor) -> bool {
    matches!(
        f,
        TableFactor::Derived { .. } | TableFactor::NestedJoin { .. }
    ) || matches!(f, TableFactor::Table { name, .. } if name.0.len() >= 2 && name.0[name.0.len() - 2].to_string().trim_matches('`').eq_ignore_ascii_case("information_schema"))
}
fn expr_is_unnest_safe(expr: &Expr) -> bool {
    match expr {
        Expr::Value(_) | Expr::Identifier(_) | Expr::CompoundIdentifier(_) => true,
        Expr::Nested(i)
        | Expr::Collate { expr: i, .. }
        | Expr::IsNull(i)
        | Expr::IsNotNull(i)
        | Expr::IsTrue(i)
        | Expr::IsFalse(i) => expr_is_unnest_safe(i),
        Expr::BinaryOp {
            left,
            op:
                BinaryOperator::Eq
                | BinaryOperator::NotEq
                | BinaryOperator::Lt
                | BinaryOperator::LtEq
                | BinaryOperator::Gt
                | BinaryOperator::GtEq
                | BinaryOperator::And
                | BinaryOperator::Or
                | BinaryOperator::Xor,
            right,
        } => expr_is_unnest_safe(left) && expr_is_unnest_safe(right),
        Expr::Between {
            expr: t, low, high, ..
        } => expr_is_unnest_safe(t) && expr_is_unnest_safe(low) && expr_is_unnest_safe(high),
        Expr::Like {
            expr: l,
            pattern: r,
            ..
        }
        | Expr::ILike {
            expr: l,
            pattern: r,
            ..
        } => expr_is_unnest_safe(l) && expr_is_unnest_safe(r),
        Expr::In {
            expr: i,
            target: InTarget::List(list),
            ..
        } => expr_is_unnest_safe(i) && list.iter().all(expr_is_unnest_safe),
        _ => false,
    }
}
fn extract_corr_eqs(
    sel: &Select,
    outer_scope: &RowScope,
    inner_cols: &HashSet<String>,
) -> Option<(Vec<CorrEq>, Option<Expr>)> {
    let (iwhere, inner_aliases) = (sel.selection.as_ref()?, collect_inner_aliases(sel));
    for twj in &sel.from {
        if factor_disallowed_for_unnest(&twj.relation) {
            return None;
        }
        for j in &twj.joins {
            if factor_disallowed_for_unnest(&j.relation) {
                return None;
            }
            if let JoinOperator::Inner(JoinConstraint::On(e))
            | JoinOperator::Join(JoinConstraint::On(e))
            | JoinOperator::CrossJoin(JoinConstraint::On(e))
            | JoinOperator::LeftOuter(JoinConstraint::On(e))
            | JoinOperator::Left(JoinConstraint::On(e))
            | JoinOperator::RightOuter(JoinConstraint::On(e))
            | JoinOperator::Right(JoinConstraint::On(e))
            | JoinOperator::FullOuter(JoinConstraint::On(e)) = &j.join_operator
                && expr_refs_outer(e, outer_scope, &inner_aliases, inner_cols)
            {
                return None;
            }
        }
    }
    let (mut conjuncts, mut corr_eqs, mut residual) = (Vec::new(), Vec::new(), Vec::new());
    collect_and_conjuncts(iwhere, &mut conjuncts);
    for c in conjuncts {
        if let Expr::BinaryOp {
            left,
            op: BinaryOperator::Eq,
            right,
        } = c
            && !has_explicit_collate(left)
            && !has_explicit_collate(right)
        {
            // BUG-33: Require expr_is_unnest_safe on lifted inner_expr so unmatched inner rows cannot cause spurious DivisionByZero/overflow.
            if let Some((oidx, ocoll)) =
                resolve_outer_col_only(left, outer_scope, &inner_aliases, inner_cols)
                && is_pure_inner_expr(right, outer_scope, &inner_aliases, inner_cols)
                && expr_is_unnest_safe(right)
            {
                corr_eqs.push(CorrEq {
                    outer_col_idx: oidx,
                    inner_expr: (**right).clone(),
                    outer_collation: ocoll,
                });
                continue;
            }
            if let Some((oidx, ocoll)) =
                resolve_outer_col_only(right, outer_scope, &inner_aliases, inner_cols)
                && is_pure_inner_expr(left, outer_scope, &inner_aliases, inner_cols)
                && expr_is_unnest_safe(left)
            {
                corr_eqs.push(CorrEq {
                    outer_col_idx: oidx,
                    inner_expr: (**left).clone(),
                    outer_collation: ocoll,
                });
                continue;
            }
        }
        // BUG-33: Require expr_is_unnest_safe on lifted residual conjuncts as well!
        if expr_refs_outer(c, outer_scope, &inner_aliases, inner_cols) || !expr_is_unnest_safe(c) {
            return None;
        }
        residual.push(c.clone());
    }
    (!corr_eqs.is_empty()).then(|| {
        (
            corr_eqs,
            residual.into_iter().reduce(|a, b| Expr::BinaryOp {
                left: Box::new(a),
                op: BinaryOperator::And,
                right: Box::new(b),
            }),
        )
    })
}
fn parse_simple_scalar_agg(expr: &Expr) -> Option<(ScalarAggKind, Option<Expr>)> {
    let Expr::Function(f) = expr else {
        return None;
    };
    if f.over.is_some() || f.filter.is_some() {
        return None;
    }
    let FunctionArguments::List(list) = &f.args else {
        return None;
    };
    if list.duplicate_treatment.is_some() || list.args.len() != 1 {
        return None;
    }
    match (
        object_name_last(&f.name).to_ascii_uppercase().as_str(),
        &list.args[0],
    ) {
        ("COUNT", FunctionArg::Unnamed(FunctionArgExpr::Wildcard)) => {
            Some((ScalarAggKind::CountStar, None))
        }
        ("COUNT", FunctionArg::Unnamed(FunctionArgExpr::Expr(e))) => {
            Some((ScalarAggKind::CountExpr, Some(e.clone())))
        }
        ("SUM", FunctionArg::Unnamed(FunctionArgExpr::Expr(e))) => {
            Some((ScalarAggKind::Sum, Some(e.clone())))
        }
        ("AVG", FunctionArg::Unnamed(FunctionArgExpr::Expr(e))) => {
            Some((ScalarAggKind::Avg, Some(e.clone())))
        }
        ("MIN", FunctionArg::Unnamed(FunctionArgExpr::Expr(e))) => {
            Some((ScalarAggKind::Min, Some(e.clone())))
        }
        ("MAX", FunctionArg::Unnamed(FunctionArgExpr::Expr(e))) => {
            Some((ScalarAggKind::Max, Some(e.clone())))
        }
        _ => None,
    }
}
fn build_uncorrelated_inner_query(
    base_query: &Query,
    base_sel: &Select,
    proj_exprs: Vec<Expr>,
    residual_where: Option<Expr>,
) -> Query {
    let (mut s, mut q) = (base_sel.clone(), base_query.clone());
    s.distinct = None;
    s.projection = proj_exprs
        .into_iter()
        .map(SelectItem::UnnamedExpr)
        .collect();
    s.selection = residual_where;
    q.body = Box::new(SetExpr::Select(Box::new(s)));
    q.order_by = None;
    q.limit_clause = None;
    q
}
fn is_basic_unnestable_query(q: &Query) -> Option<&Select> {
    if q.with.is_some() || q.limit_clause.is_some() || q.fetch.is_some() || !q.locks.is_empty() {
        return None;
    }
    let SetExpr::Select(sel) = &*q.body else {
        return None;
    };
    if sel.from.is_empty()
        || sel.having.is_some()
        || sel.qualify.is_some()
        || sel.top.is_some()
        || sel.prewhere.is_some()
        || !sel.named_window.is_empty()
        || crate::window::projection_has_window(&sel.projection)
        || !matches!(&sel.group_by, GroupByExpr::Expressions(v, m) if v.is_empty() && m.is_empty())
    {
        return None;
    }
    Some(sel)
}
/// Plans unnesting for BOTH correlated scalar aggregate subqueries AND correlated scalar lookup subqueries (Bench #04)!
pub fn try_plan_scalar_proj_unnest(
    expr: &Expr,
    outer_scope: &RowScope,
    inner_cols: &HashSet<String>,
) -> Option<ScalarProjUnnest> {
    let Expr::Subquery(sq) = expr else {
        return None;
    };
    let isel = is_basic_unnestable_query(sq)?;
    if isel.projection.len() != 1 {
        return None;
    }
    let proj_e = match &isel.projection[0] {
        SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => e,
        _ => return None,
    };
    let inner_aliases = collect_inner_aliases(isel);
    let (kind, val_expr) = if let Some((agg_kind, arg_opt)) = parse_simple_scalar_agg(proj_e) {
        if let Some(ref ae) = arg_opt
            && (expr_refs_outer(ae, outer_scope, &inner_aliases, inner_cols)
                || !expr_is_unnest_safe(ae))
        {
            return None;
        }
        (
            ScalarProjKind::Agg(agg_kind),
            arg_opt.unwrap_or_else(|| Expr::Value(Value::Number("1".into(), false).into())),
        )
    } else if isel.distinct.is_none()
        && sq.order_by.is_none()
        && !expr_contains_agg(proj_e)
        && !crate::window::expr_has_window(proj_e)
        && !expr_has_subquery(proj_e)
        && !expr_refs_outer(proj_e, outer_scope, &inner_aliases, inner_cols)
        && expr_is_unnest_safe(proj_e)
    {
        (ScalarProjKind::Lookup, proj_e.clone())
    } else {
        return None;
    };
    let (corr_eqs, residual) = extract_corr_eqs(isel, outer_scope, inner_cols)?;
    let mut proj_exprs: Vec<Expr> = corr_eqs.iter().map(|c| c.inner_expr.clone()).collect();
    proj_exprs.push(val_expr);
    Some(ScalarProjUnnest {
        kind,
        corr_eqs,
        inner_query: build_uncorrelated_inner_query(sq, isel, proj_exprs, residual),
    })
}
pub fn try_plan_where_unnest(
    conjunct: &Expr,
    outer_scope: &RowScope,
    inner_cols_for_query: &impl Fn(&Select) -> HashSet<String>,
) -> Option<UnnestSpec> {
    match conjunct {
        Expr::Exists { subquery, negated } => {
            let isel = is_basic_unnestable_query(subquery)?;
            let (inner_cols, inner_aliases) =
                (inner_cols_for_query(isel), collect_inner_aliases(isel));
            if isel.projection.iter().any(|it| matches!(it, SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } if expr_contains_agg(e) || expr_refs_outer(e, outer_scope, &inner_aliases, &inner_cols))) { return None; }
            let (corr_eqs, residual) = extract_corr_eqs(isel, outer_scope, &inner_cols)?;
            let proj_exprs = corr_eqs.iter().map(|c| c.inner_expr.clone()).collect();
            Some(UnnestSpec::Exists {
                negated: *negated,
                corr_eqs,
                inner_query: build_uncorrelated_inner_query(subquery, isel, proj_exprs, residual),
            })
        }
        Expr::In {
            expr: lhs,
            target: InTarget::Subquery(subquery),
            negated,
            ..
        } => {
            if expr_has_subquery(lhs) {
                return None;
            }
            let isel = is_basic_unnestable_query(subquery)?;
            if isel.projection.len() != 1 {
                return None;
            }
            let proj_e = match &isel.projection[0] {
                SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => e,
                _ => return None,
            };
            if expr_contains_agg(proj_e)
                || crate::window::expr_has_window(proj_e)
                || !expr_is_unnest_safe(proj_e)
            {
                return None;
            }
            let inner_cols = inner_cols_for_query(isel);
            if expr_refs_outer(
                proj_e,
                outer_scope,
                &collect_inner_aliases(isel),
                &inner_cols,
            ) {
                return None;
            }
            let (corr_eqs, residual) = extract_corr_eqs(isel, outer_scope, &inner_cols)?;
            let mut proj_exprs: Vec<Expr> = corr_eqs.iter().map(|c| c.inner_expr.clone()).collect();
            proj_exprs.push(proj_e.clone());
            Some(UnnestSpec::InSubquery {
                negated: *negated,
                lhs_expr: (**lhs).clone(),
                corr_eqs,
                inner_query: build_uncorrelated_inner_query(subquery, isel, proj_exprs, residual),
            })
        }
        Expr::BinaryOp { left, op, right }
            if matches!(
                op,
                BinaryOperator::Eq
                    | BinaryOperator::NotEq
                    | BinaryOperator::Lt
                    | BinaryOperator::LtEq
                    | BinaryOperator::Gt
                    | BinaryOperator::GtEq
            ) =>
        {
            let try_side = |sq_side: &Expr, other: &Expr, sq_left: bool| -> Option<UnnestSpec> {
                if expr_has_subquery(other) {
                    return None;
                }
                let Expr::Subquery(sq) = sq_side else {
                    return None;
                };
                let plan = try_plan_scalar_proj_unnest(
                    sq_side,
                    outer_scope,
                    &inner_cols_for_query(is_basic_unnestable_query(sq)?),
                )?;
                Some(UnnestSpec::ScalarAggCmp {
                    lhs_expr: other.clone(),
                    op: op.clone(),
                    kind: plan.kind,
                    corr_eqs: plan.corr_eqs,
                    inner_query: plan.inner_query,
                    subquery_on_left: sq_left,
                })
            };
            try_side(right, left, false).or_else(|| try_side(left, right, true))
        }
        _ => None,
    }
}
#[derive(Default)]
struct ScalarAggAcc {
    count: i64,
    sum_i64: Option<i64>,
    sum_dec: Option<Decimal>,
    wide: Option<bigdecimal::BigDecimal>,
    sum_f64: f64,
    has_float: bool,
    has_dec: bool,
    best: Option<Datum>,
}
impl ScalarAggAcc {
    fn cur_f64(&self) -> f64 {
        self.wide
            .as_ref()
            .and_then(ToPrimitive::to_f64)
            .or_else(|| {
                self.has_dec
                    .then(|| self.sum_dec.and_then(|d| d.to_f64()))
                    .flatten()
            })
            .unwrap_or(self.sum_i64.unwrap_or(0) as f64)
    }
    fn feed(&mut self, kind: ScalarAggKind, mut val: Datum, val_coll: Collation) -> DbResult<()> {
        if kind == ScalarAggKind::CountStar {
            self.count += 1;
            return Ok(());
        }
        if val.is_null() {
            return Ok(());
        }
        if matches!(kind, ScalarAggKind::Sum | ScalarAggKind::Avg)
            && let Datum::Jsonb(ref j) = val
            && j.as_ref().object_len().is_none()
            && j.as_ref().array_len().is_none()
        {
            val = j.as_ref().to_datum();
            if val.is_null() {
                return Ok(());
            }
        }
        self.count += 1;
        match kind {
            ScalarAggKind::CountExpr | ScalarAggKind::CountStar => {}
            ScalarAggKind::Sum | ScalarAggKind::Avg => {
                if self.has_float {
                    if let Some(f) = val.as_f64() {
                        self.sum_f64 += f;
                    }
                } else if let Datum::Float64(f) = val {
                    self.sum_f64 = self.cur_f64() + f;
                    self.has_float = true;
                } else if self.wide.is_some() || matches!(val, Datum::WideDecimal(_)) {
                    let tot = self.wide.get_or_insert_with(|| {
                        self.sum_dec
                            .map(|d| Datum::Decimal(d).as_big_decimal().unwrap())
                            .unwrap_or_else(|| self.sum_i64.unwrap_or(0).into())
                    });
                    if let Some(n) = val.as_big_decimal() {
                        *tot += n;
                    }
                } else if let Datum::Int64(i) = val {
                    if !self.has_dec
                        && let Some(s) = self.sum_i64.unwrap_or(0).checked_add(i)
                    {
                        self.sum_i64 = Some(s);
                    } else {
                        let base = if self.has_dec {
                            self.sum_dec.unwrap_or(Decimal::ZERO)
                        } else {
                            Decimal::from(self.sum_i64.unwrap_or(0))
                        };
                        self.has_dec = true;
                        match base.checked_add(Decimal::from(i)) {
                            Some(s) => self.sum_dec = Some(s),
                            None => {
                                let mut w = Datum::Decimal(base).as_big_decimal().unwrap();
                                w += bigdecimal::BigDecimal::from(i);
                                self.wide = Some(w);
                            }
                        }
                    }
                } else if let Some(d) = val.as_decimal() {
                    let base = if self.has_dec {
                        self.sum_dec.unwrap_or(Decimal::ZERO)
                    } else {
                        Decimal::from(self.sum_i64.unwrap_or(0))
                    };
                    self.has_dec = true;
                    match base.checked_add(d) {
                        Some(s) => self.sum_dec = Some(s),
                        None => {
                            let mut w = Datum::Decimal(base).as_big_decimal().unwrap();
                            w += Datum::Decimal(d).as_big_decimal().unwrap();
                            self.wide = Some(w);
                        }
                    }
                } else if let Some(f) = val.as_f64() {
                    self.sum_f64 = self.cur_f64() + f;
                    self.has_float = true;
                }
            }
            ScalarAggKind::Min | ScalarAggKind::Max => {
                let want = if kind == ScalarAggKind::Min {
                    Ordering::Less
                } else {
                    Ordering::Greater
                };
                if self
                    .best
                    .as_ref()
                    .is_none_or(|c| cmp_datum_collation(&val, c, val_coll) == want)
                {
                    self.best = Some(val);
                }
            }
        }
        Ok(())
    }
    fn finalize(&self, kind: ScalarAggKind) -> Datum {
        match kind {
            ScalarAggKind::CountStar | ScalarAggKind::CountExpr => Datum::Int64(self.count),
            ScalarAggKind::Sum => {
                if self.count == 0 {
                    Datum::Null
                } else if self.has_float {
                    Datum::Float64(self.sum_f64)
                } else if let Some(d) = &self.wide {
                    Datum::exact_decimal(d.clone())
                } else if self.has_dec {
                    Datum::Decimal(self.sum_dec.unwrap_or(Decimal::ZERO))
                } else {
                    Datum::Int64(self.sum_i64.unwrap_or(0))
                }
            }
            ScalarAggKind::Avg => {
                if self.count == 0 {
                    Datum::Null
                } else if self.has_float {
                    Datum::Float64(self.sum_f64 / self.count as f64)
                } else if let Some(d) = &self.wide {
                    Datum::exact_decimal(
                        (d / bigdecimal::BigDecimal::from(self.count))
                            .round(38)
                            .normalized(),
                    )
                } else {
                    let sum = if self.has_dec {
                        self.sum_dec.unwrap_or(Decimal::ZERO)
                    } else {
                        Decimal::from(self.sum_i64.unwrap_or(0))
                    };
                    sum.checked_div(Decimal::from(self.count))
                        .map(Datum::Decimal)
                        .unwrap_or_else(|| {
                            Datum::Float64(sum.to_f64().unwrap_or(0.0) / self.count as f64)
                        })
                }
            }
            ScalarAggKind::Min | ScalarAggKind::Max => self.best.clone().unwrap_or(Datum::Null),
        }
    }
}
fn build_corr_key(
    row: &Row,
    corr_eqs: &[CorrEq],
    inner_collations: &[Collation],
    outer: bool,
) -> Option<Vec<EqKey>> {
    let mut key = Vec::with_capacity(corr_eqs.len());
    for (i, ce) in corr_eqs.iter().enumerate() {
        let v = row.get(if outer { ce.outer_col_idx } else { i })?;
        if v.is_null() {
            return None;
        }
        // BUG-33 & BUG-34: EqKey handles Bool==Int64, GbkChineseCi isolation, and binary UTF-8 Bytes==String!
        key.push(EqKey::from_datum(
            v,
            crate::expr::combine_collation(
                ce.outer_collation,
                inner_collations.get(i).copied().unwrap_or_default(),
            ),
        ));
    }
    Some(key)
}
/// Returns true if outer/inner correlation keys contain JSONB or mixed BLOB/CI-VARCHAR values requiring per-row fallback (BUG-33).
pub fn has_json_corr_values(
    outer_rows: &[Row],
    inner_rows: &[Row],
    corr_eqs: &[CorrEq],
    check_inner_val_col: bool,
) -> bool {
    let (klen, mut ob, mut os, mut ib, mut is) = (corr_eqs.len(), false, false, false, false);
    for r in outer_rows {
        for ce in corr_eqs {
            match r.get(ce.outer_col_idx) {
                Some(Datum::Jsonb(_)) => return true,
                Some(Datum::Bytes(_)) => ob = true,
                Some(Datum::String(_) | Datum::Enum(_, _)) => os = true,
                _ => {}
            }
        }
    }
    for ir in inner_rows {
        for i in 0..klen {
            match ir.get(i) {
                Some(Datum::Jsonb(_)) => return true,
                Some(Datum::Bytes(_)) => ib = true,
                Some(Datum::String(_) | Datum::Enum(_, _)) => is = true,
                _ => {}
            }
        }
        if check_inner_val_col && matches!(ir.get(klen), Some(Datum::Jsonb(_) | Datum::Bytes(_))) {
            return true;
        }
    }
    (ob && is) || (ib && os)
}
/// Maps correlation key -> `Some(val)` (unique or aggregate result) or `None` (Lookup saw > 1 row -> error if probed!).
pub fn build_scalar_proj_map(
    kind: ScalarProjKind,
    corr_eqs: &[CorrEq],
    inner_rows: Vec<Row>,
    inner_collations: &[Collation],
    qos: &crate::qos::QueryQos,
) -> DbResult<HashMap<Vec<EqKey>, Option<Datum>>> {
    let klen = corr_eqs.len();
    match kind {
        ScalarProjKind::Lookup => {
            let mut map = HashMap::with_capacity(inner_rows.len());
            for (idx, mut row) in inner_rows.into_iter().enumerate() {
                if idx & 255 == 0 {
                    qos.check_deadline()?;
                }
                let Some(key) = build_corr_key(&row, corr_eqs, inner_collations, false) else {
                    continue;
                };
                let val = if klen < row.len() {
                    row.swap_remove(klen)
                } else {
                    Datum::Null
                };
                match map.entry(key) {
                    std::collections::hash_map::Entry::Vacant(v) => {
                        qos.try_alloc(64)?;
                        v.insert(Some(val));
                    }
                    std::collections::hash_map::Entry::Occupied(mut o) => {
                        *o.get_mut() = None;
                    }
                }
            }
            Ok(map)
        }
        ScalarProjKind::Agg(agg_kind) => {
            let (val_coll, mut groups) = (
                inner_collations
                    .get(klen)
                    .copied()
                    .unwrap_or(Collation::Utf8mb4Bin),
                HashMap::<Vec<EqKey>, ScalarAggAcc>::new(),
            );
            for (idx, row) in inner_rows.into_iter().enumerate() {
                if idx & 255 == 0 {
                    qos.check_deadline()?;
                }
                let Some(key) = build_corr_key(&row, corr_eqs, inner_collations, false) else {
                    continue;
                };
                if !groups.contains_key(&key) {
                    qos.try_alloc(96)?;
                }
                groups.entry(key).or_default().feed(
                    agg_kind,
                    row.get(klen).cloned().unwrap_or(Datum::Null),
                    val_coll,
                )?;
            }
            Ok(groups
                .into_iter()
                .map(|(k, acc)| (k, Some(acc.finalize(agg_kind))))
                .collect())
        }
    }
}
pub fn lookup_scalar_proj(
    row: &Row,
    corr_eqs: &[CorrEq],
    inner_collations: &[Collation],
    map: &HashMap<Vec<EqKey>, Option<Datum>>,
    empty_val: &Datum,
) -> DbResult<Datum> {
    match build_corr_key(row, corr_eqs, inner_collations, true).and_then(|k| map.get(&k)) {
        None => Ok(empty_val.clone()),
        Some(Some(v)) => Ok(v.clone()),
        Some(None) => Err(DbError::SemanticError(
            "scalar subquery returned more than 1 row".into(),
        )),
    }
}
pub fn apply_exists_unnest(
    rows: Vec<Row>,
    negated: bool,
    corr_eqs: &[CorrEq],
    inner_rows: Vec<Row>,
    inner_collations: &[Collation],
    qos: &crate::qos::QueryQos,
) -> DbResult<Vec<Row>> {
    let mut set = HashSet::with_capacity(inner_rows.len());
    for (idx, ir) in inner_rows.into_iter().enumerate() {
        if idx & 255 == 0 {
            qos.check_deadline()?;
        }
        if let Some(k) = build_corr_key(&ir, corr_eqs, inner_collations, false)
            && set.insert(k)
        {
            qos.try_alloc(64)?;
        }
    }
    let mut out = Vec::with_capacity(rows.len());
    for (idx, r) in rows.into_iter().enumerate() {
        if idx & 255 == 0 {
            qos.check_deadline()?;
        }
        if build_corr_key(&r, corr_eqs, inner_collations, true).is_some_and(|k| set.contains(&k))
            ^ negated
        {
            out.push(r);
        }
    }
    Ok(out)
}
#[allow(clippy::too_many_arguments)]
pub fn apply_in_unnest(
    rows: Vec<Row>,
    outer_scope: &RowScope,
    negated: bool,
    lhs_expr: &Expr,
    corr_eqs: &[CorrEq],
    inner_rows: Vec<Row>,
    inner_collations: &[Collation],
    inner_coercibilities: &[Coercibility],
    qos: &crate::qos::QueryQos,
) -> DbResult<Result<Vec<Row>, Vec<Row>>> {
    let klen = corr_eqs.len();
    let val_coll = combine_collation_info(
        expr_collation_info(lhs_expr, outer_scope),
        (
            inner_collations
                .get(klen)
                .copied()
                .unwrap_or(Collation::Utf8mb4Bin),
            inner_coercibilities
                .get(klen)
                .copied()
                .unwrap_or(Coercibility::Column),
        ),
    )
    .0;
    let mut groups: HashMap<Vec<EqKey>, (HashSet<EqKey>, bool)> = HashMap::new();
    for (idx, ir) in inner_rows.into_iter().enumerate() {
        if idx & 255 == 0 {
            qos.check_deadline()?;
        }
        let Some(key) = build_corr_key(&ir, corr_eqs, inner_collations, false) else {
            continue;
        };
        let elem = ir.get(klen).cloned().unwrap_or(Datum::Null);
        if !groups.contains_key(&key) {
            qos.try_alloc(96)?;
        }
        let e = groups.entry(key).or_insert_with(|| (HashSet::new(), false));
        if elem.is_null() {
            e.1 = true;
        } else if e.0.insert(EqKey::from_datum(&elem, val_coll)) {
            qos.try_alloc(48)?;
        }
    }
    let mut keep = Vec::with_capacity(rows.len());
    for (idx, r) in rows.iter().enumerate() {
        if idx & 255 == 0 {
            qos.check_deadline()?;
        }
        keep.push(
            match build_corr_key(r, corr_eqs, inner_collations, true).and_then(|k| groups.get(&k)) {
                None => negated,
                Some((vset, has_null)) => {
                    let lhs = eval_expr(lhs_expr, r, outer_scope)?;
                    if matches!(lhs, Datum::Jsonb(_) | Datum::Bytes(_)) {
                        return Ok(Err(rows));
                    }
                    if lhs.is_null() {
                        false
                    } else if vset.contains(&EqKey::from_datum(&lhs, val_coll)) {
                        !negated
                    } else if *has_null {
                        false
                    } else {
                        negated
                    }
                }
            },
        );
    }
    Ok(Ok(rows
        .into_iter()
        .zip(keep)
        .filter_map(|(r, m)| m.then_some(r))
        .collect()))
}
#[allow(clippy::too_many_arguments)]
pub fn apply_scalar_agg_cmp_unnest(
    rows: Vec<Row>,
    outer_scope: &RowScope,
    lhs_expr: &Expr,
    op: &BinaryOperator,
    kind: ScalarProjKind,
    subquery_on_left: bool,
    corr_eqs: &[CorrEq],
    inner_rows: Vec<Row>,
    inner_collations: &[Collation],
    inner_coercibilities: &[Coercibility],
    qos: &crate::qos::QueryQos,
) -> DbResult<Vec<Row>> {
    let map = build_scalar_proj_map(kind, corr_eqs, inner_rows, inner_collations, qos)?;
    let empty_val = if matches!(
        kind,
        ScalarProjKind::Agg(ScalarAggKind::CountStar | ScalarAggKind::CountExpr)
    ) {
        Datum::Int64(0)
    } else {
        Datum::Null
    };
    let iv = if matches!(
        kind,
        ScalarProjKind::Lookup | ScalarProjKind::Agg(ScalarAggKind::Min | ScalarAggKind::Max)
    ) {
        (
            inner_collations
                .get(corr_eqs.len())
                .copied()
                .unwrap_or(Collation::Utf8mb4Bin),
            inner_coercibilities
                .get(corr_eqs.len())
                .copied()
                .unwrap_or(Coercibility::Column),
        )
    } else {
        (Collation::Utf8mb4Bin, Coercibility::Default)
    };
    let eff_coll = combine_collation_info(expr_collation_info(lhs_expr, outer_scope), iv).0;
    let mut out = Vec::with_capacity(rows.len());
    for (idx, r) in rows.into_iter().enumerate() {
        if idx & 255 == 0 {
            qos.check_deadline()?;
        }
        let (other_v, sq_v) = (
            eval_expr(lhs_expr, &r, outer_scope)?,
            lookup_scalar_proj(&r, corr_eqs, inner_collations, &map, &empty_val)?,
        );
        let (lv, rv) = if subquery_on_left {
            (sq_v, other_v)
        } else {
            (other_v, sq_v)
        };
        if !lv.is_null()
            && !rv.is_null()
            && eval_binary_datum(&lv, op, &rv, eff_coll)?.as_bool() == Some(true)
        {
            out.push(r);
        }
    }
    Ok(out)
}
