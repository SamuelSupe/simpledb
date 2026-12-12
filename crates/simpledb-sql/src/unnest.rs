use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::ops::ControlFlow;
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use simpledb_common::{Collation, Datum, DbError, DbResult, Row};
use sqlparser::ast::{
    BinaryOperator, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, GroupByExpr, InTarget,
    Query, Select, SelectItem, SetExpr, TableFactor, Value, visit_expressions,
};
use crate::expr::{
    Coercibility, RowScope, cmp_datum_collation, combine_collation_info, eval_binary_datum,
    eval_expr, expr_collation_info, expr_contains_agg, expr_has_subquery, has_explicit_collate,
    normalize_datum_for_collation, object_name_last,
};
use crate::planner::collect_and_conjuncts;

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
        agg_kind: ScalarAggKind,
        corr_eqs: Vec<CorrEq>,
        inner_query: Query,
        subquery_on_left: bool,
    },
}

#[derive(Debug, Clone)]
pub struct ScalarProjUnnest {
    pub agg_kind: ScalarAggKind,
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
                    let eff = alias.as_ref().map_or_else(|| object_name_last(name), |a| a.name.value.clone());
                    out.insert(eff.to_ascii_lowercase());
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

fn expr_refs_outer(expr: &Expr, outer_scope: &RowScope, inner_aliases: &HashSet<String>, inner_cols: &HashSet<String>) -> bool {
    visit_expressions(expr, |e| match e {
        Expr::CompoundIdentifier(ids) if ids.len() >= 2 => {
            let tbl = ids[ids.len() - 2].value.as_str();
            let col = ids[ids.len() - 1].value.as_str();
            if !inner_aliases.contains(&tbl.to_ascii_lowercase()) && outer_scope.resolve(Some(tbl), col).is_ok() {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        }
        Expr::Identifier(id) => {
            let low = id.value.to_ascii_lowercase();
            if !inner_cols.contains(&low) && outer_scope.resolve(None, &id.value).is_ok() {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        }
        Expr::Subquery(_) | Expr::Exists { .. } | Expr::In { target: InTarget::Subquery(_), .. } => {
            // Be conservative on nested subqueries inside correlated subquery
            ControlFlow::Break(())
        }
        _ => ControlFlow::Continue(()),
    }).is_break()
}

fn resolve_outer_col_only(expr: &Expr, outer_scope: &RowScope, inner_aliases: &HashSet<String>, inner_cols: &HashSet<String>) -> Option<(usize, Collation)> {
    match expr {
        Expr::Nested(inner) => resolve_outer_col_only(inner, outer_scope, inner_aliases, inner_cols),
        Expr::CompoundIdentifier(ids) if ids.len() >= 2 => {
            let tbl = ids[ids.len() - 2].value.as_str();
            let col = ids[ids.len() - 1].value.as_str();
            if inner_aliases.contains(&tbl.to_ascii_lowercase()) { return None; }
            let idx = outer_scope.resolve(Some(tbl), col).ok()?;
            Some((idx, outer_scope.bindings.get(idx).map_or(Collation::Utf8mb4Bin, |b| b.collation)))
        }
        Expr::Identifier(id) => {
            if inner_cols.contains(&id.value.to_ascii_lowercase()) { return None; }
            let idx = outer_scope.resolve(None, &id.value).ok()?;
            Some((idx, outer_scope.bindings.get(idx).map_or(Collation::Utf8mb4Bin, |b| b.collation)))
        }
        _ => None,
    }
}

fn is_pure_inner_expr(expr: &Expr, outer_scope: &RowScope, inner_aliases: &HashSet<String>, inner_cols: &HashSet<String>) -> bool {
    !expr_refs_outer(expr, outer_scope, inner_aliases, inner_cols)
        && visit_expressions(expr, |e| match e {
            Expr::Identifier(_) | Expr::CompoundIdentifier(_) => ControlFlow::Break(()),
            _ => ControlFlow::Continue(()),
        }).is_break()
}

fn factor_disallowed_for_unnest(f: &TableFactor) -> bool {
    matches!(f, TableFactor::Derived { .. })
        || matches!(f, TableFactor::Table { name, .. } if name.0.len() >= 2 && name.0[name.0.len() - 2].to_string().trim_matches('`').eq_ignore_ascii_case("information_schema"))
}

fn extract_corr_eqs(
    sel: &Select,
    outer_scope: &RowScope,
    inner_cols: &HashSet<String>,
) -> Option<(Vec<CorrEq>, Option<Expr>)> {
    let iwhere = sel.selection.as_ref()?;
    let inner_aliases = collect_inner_aliases(sel);
    for twj in &sel.from {
        if factor_disallowed_for_unnest(&twj.relation) { return None; }
        for j in &twj.joins {
            if factor_disallowed_for_unnest(&j.relation) { return None; }
            if let sqlparser::ast::JoinOperator::Inner(sqlparser::ast::JoinConstraint::On(e))
                | sqlparser::ast::JoinOperator::Join(sqlparser::ast::JoinConstraint::On(e))
                | sqlparser::ast::JoinOperator::CrossJoin(sqlparser::ast::JoinConstraint::On(e))
                | sqlparser::ast::JoinOperator::LeftOuter(sqlparser::ast::JoinConstraint::On(e))
                | sqlparser::ast::JoinOperator::Left(sqlparser::ast::JoinConstraint::On(e))
                | sqlparser::ast::JoinOperator::RightOuter(sqlparser::ast::JoinConstraint::On(e))
                | sqlparser::ast::JoinOperator::Right(sqlparser::ast::JoinConstraint::On(e)) = &j.join_operator
                && expr_refs_outer(e, outer_scope, &inner_aliases, inner_cols)
            {
                return None;
            }
        }
    }
    let mut conjuncts = Vec::new();
    collect_and_conjuncts(iwhere, &mut conjuncts);
    let mut corr_eqs = Vec::new();
    let mut residual = Vec::new();
    for c in conjuncts {
        if let Expr::BinaryOp { left, op: BinaryOperator::Eq, right } = c && !has_explicit_collate(left) && !has_explicit_collate(right) {
            if let Some((oidx, ocoll)) = resolve_outer_col_only(left, outer_scope, &inner_aliases, inner_cols)
                && is_pure_inner_expr(right, outer_scope, &inner_aliases, inner_cols)
            {
                corr_eqs.push(CorrEq { outer_col_idx: oidx, inner_expr: (**right).clone(), outer_collation: ocoll });
                continue;
            }
            if let Some((oidx, ocoll)) = resolve_outer_col_only(right, outer_scope, &inner_aliases, inner_cols)
                && is_pure_inner_expr(left, outer_scope, &inner_aliases, inner_cols)
            {
                corr_eqs.push(CorrEq { outer_col_idx: oidx, inner_expr: (**left).clone(), outer_collation: ocoll });
                continue;
            }
        }
        if expr_refs_outer(c, outer_scope, &inner_aliases, inner_cols) {
            return None;
        }
        residual.push(c.clone());
    }
    if corr_eqs.is_empty() { return None; }
    let res_expr = residual.into_iter().reduce(|a, b| Expr::BinaryOp {
        left: Box::new(a),
        op: BinaryOperator::And,
        right: Box::new(b),
    });
    Some((corr_eqs, res_expr))
}

fn parse_simple_scalar_agg(expr: &Expr) -> Option<(ScalarAggKind, Option<Expr>)> {
    let Expr::Function(f) = expr else { return None; };
    if f.over.is_some() || f.filter.is_some() { return None; }
    let fname = object_name_last(&f.name).to_ascii_uppercase();
    let FunctionArguments::List(list) = &f.args else { return None; };
    if list.duplicate_treatment.is_some() || list.args.len() != 1 { return None; }
    match (&fname[..], &list.args[0]) {
        ("COUNT", FunctionArg::Unnamed(FunctionArgExpr::Wildcard)) => Some((ScalarAggKind::CountStar, None)),
        ("COUNT", FunctionArg::Unnamed(FunctionArgExpr::Expr(e))) => Some((ScalarAggKind::CountExpr, Some(e.clone()))),
        ("SUM", FunctionArg::Unnamed(FunctionArgExpr::Expr(e))) => Some((ScalarAggKind::Sum, Some(e.clone()))),
        ("AVG", FunctionArg::Unnamed(FunctionArgExpr::Expr(e))) => Some((ScalarAggKind::Avg, Some(e.clone()))),
        ("MIN", FunctionArg::Unnamed(FunctionArgExpr::Expr(e))) => Some((ScalarAggKind::Min, Some(e.clone()))),
        ("MAX", FunctionArg::Unnamed(FunctionArgExpr::Expr(e))) => Some((ScalarAggKind::Max, Some(e.clone()))),
        _ => None,
    }
}

fn build_uncorrelated_inner_query(base_query: &Query, base_sel: &Select, proj_exprs: Vec<Expr>, residual_where: Option<Expr>) -> Query {
    let mut new_sel = base_sel.clone();
    new_sel.distinct = None;
    new_sel.projection = proj_exprs.into_iter().map(SelectItem::UnnamedExpr).collect();
    new_sel.selection = residual_where;
    let mut new_q = base_query.clone();
    new_q.body = Box::new(SetExpr::Select(Box::new(new_sel)));
    new_q.order_by = None;
    new_q.limit_clause = None;
    new_q
}

fn is_basic_unnestable_query(q: &Query) -> Option<&Select> {
    if q.with.is_some() || q.limit_clause.is_some() || q.fetch.is_some() || !q.locks.is_empty() {
        return None;
    }
    let SetExpr::Select(sel) = &*q.body else { return None; };
    if sel.from.is_empty() || sel.having.is_some() || sel.qualify.is_some() || sel.top.is_some() || sel.prewhere.is_some() || !sel.named_window.is_empty() || crate::window::projection_has_window(&sel.projection) { return None; }
    if !matches!(&sel.group_by, GroupByExpr::Expressions(v, mods) if v.is_empty() && mods.is_empty()) { return None; }
    Some(sel)
}

fn expr_is_unnest_safe(expr: &Expr) -> bool {
    match expr {
        Expr::Value(_) | Expr::Identifier(_) | Expr::CompoundIdentifier(_) => true,
        Expr::Nested(i) | Expr::Collate { expr: i, .. } | Expr::IsNull(i) | Expr::IsNotNull(i) | Expr::IsTrue(i) | Expr::IsFalse(i) => expr_is_unnest_safe(i),
        Expr::BinaryOp {
            left,
            op: BinaryOperator::Eq
                | BinaryOperator::NotEq
                | BinaryOperator::Lt
                | BinaryOperator::LtEq
                | BinaryOperator::Gt
                | BinaryOperator::GtEq
                | BinaryOperator::And
                | BinaryOperator::Or
                | BinaryOperator::Xor,
            right,
        } => {
            expr_is_unnest_safe(left) && expr_is_unnest_safe(right)
        }
        Expr::Between { expr: t, low, high, .. } => expr_is_unnest_safe(t) && expr_is_unnest_safe(low) && expr_is_unnest_safe(high),
        Expr::Like { expr: l, pattern: r, .. } | Expr::ILike { expr: l, pattern: r, .. } => expr_is_unnest_safe(l) && expr_is_unnest_safe(r),
        Expr::In { expr: inner, target: InTarget::List(list), .. } => expr_is_unnest_safe(inner) && list.iter().all(expr_is_unnest_safe),
        _ => false,
    }
}

pub fn try_plan_scalar_proj_unnest(
    expr: &Expr,
    outer_scope: &RowScope,
    inner_cols: &HashSet<String>,
) -> Option<ScalarProjUnnest> {
    let Expr::Subquery(sq) = expr else { return None; };
    let isel = is_basic_unnestable_query(sq)?;
    if isel.projection.len() != 1 { return None; }
    let proj_e = match &isel.projection[0] {
        SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => e,
        _ => return None,
    };
    let (agg_kind, arg_opt) = parse_simple_scalar_agg(proj_e)?;
    let inner_aliases = collect_inner_aliases(isel);
    if let Some(ref ae) = arg_opt
        && (expr_refs_outer(ae, outer_scope, &inner_aliases, inner_cols) || !expr_is_unnest_safe(ae))
    {
        return None;
    }
    let (corr_eqs, residual) = extract_corr_eqs(isel, outer_scope, inner_cols)?;
    let mut proj_exprs: Vec<Expr> = corr_eqs.iter().map(|c| c.inner_expr.clone()).collect();
    proj_exprs.push(arg_opt.unwrap_or_else(|| Expr::Value(Value::Number("1".into(), false).into())));
    let inner_query = build_uncorrelated_inner_query(sq, isel, proj_exprs, residual);
    Some(ScalarProjUnnest { agg_kind, corr_eqs, inner_query })
}

pub fn try_plan_where_unnest(
    conjunct: &Expr,
    outer_scope: &RowScope,
    inner_cols_for_query: &impl Fn(&Select) -> HashSet<String>,
) -> Option<UnnestSpec> {
    match conjunct {
        Expr::Exists { subquery, negated } => {
            let isel = is_basic_unnestable_query(subquery)?;
            // Reject any aggregate in EXISTS projection (e.g. SELECT COUNT(*)+0 or COUNT(DISTINCT x) always returns 1 row!)
            for item in &isel.projection {
                if let SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } = item
                    && expr_contains_agg(e)
                {
                    return None;
                }
            }
            let inner_cols = inner_cols_for_query(isel);
            let inner_aliases = collect_inner_aliases(isel);
            for item in &isel.projection {
                if let SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } = item
                    && expr_refs_outer(e, outer_scope, &inner_aliases, &inner_cols)
                {
                    return None;
                }
            }
            let (corr_eqs, residual) = extract_corr_eqs(isel, outer_scope, &inner_cols)?;
            let proj_exprs = corr_eqs.iter().map(|c| c.inner_expr.clone()).collect();
            let inner_query = build_uncorrelated_inner_query(subquery, isel, proj_exprs, residual);
            Some(UnnestSpec::Exists { negated: *negated, corr_eqs, inner_query })
        }
        Expr::In { expr: lhs, target: InTarget::Subquery(subquery), negated, .. } => {
            if expr_has_subquery(lhs) { return None; }
            let isel = is_basic_unnestable_query(subquery)?;
            if isel.projection.len() != 1 { return None; }
            let proj_e = match &isel.projection[0] {
                SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => e,
                _ => return None,
            };
            if expr_contains_agg(proj_e) || crate::window::expr_has_window(proj_e) || !expr_is_unnest_safe(proj_e) { return None; }
            let inner_cols = inner_cols_for_query(isel);
            let inner_aliases = collect_inner_aliases(isel);
            if expr_refs_outer(proj_e, outer_scope, &inner_aliases, &inner_cols) { return None; }
            let (corr_eqs, residual) = extract_corr_eqs(isel, outer_scope, &inner_cols)?;
            let mut proj_exprs: Vec<Expr> = corr_eqs.iter().map(|c| c.inner_expr.clone()).collect();
            proj_exprs.push(proj_e.clone());
            let inner_query = build_uncorrelated_inner_query(subquery, isel, proj_exprs, residual);
            Some(UnnestSpec::InSubquery { negated: *negated, lhs_expr: (**lhs).clone(), corr_eqs, inner_query })
        }
        Expr::BinaryOp { left, op, right }
            if matches!(op, BinaryOperator::Eq | BinaryOperator::NotEq | BinaryOperator::Lt | BinaryOperator::LtEq | BinaryOperator::Gt | BinaryOperator::GtEq) =>
        {
            let try_side = |sq_side: &Expr, other_side: &Expr, sq_on_left: bool| -> Option<UnnestSpec> {
                if expr_has_subquery(other_side) { return None; }
                let Expr::Subquery(sq) = sq_side else { return None; };
                let isel = is_basic_unnestable_query(sq)?;
                let inner_cols = inner_cols_for_query(isel);
                let plan = try_plan_scalar_proj_unnest(sq_side, outer_scope, &inner_cols)?;
                Some(UnnestSpec::ScalarAggCmp {
                    lhs_expr: other_side.clone(),
                    op: op.clone(),
                    agg_kind: plan.agg_kind,
                    corr_eqs: plan.corr_eqs,
                    inner_query: plan.inner_query,
                    subquery_on_left: sq_on_left,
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
    min_val: Option<Datum>,
    max_val: Option<Datum>,
}

impl ScalarAggAcc {
    fn feed(&mut self, kind: ScalarAggKind, mut val: Datum, val_coll: Collation) -> DbResult<()> {
        if kind == ScalarAggKind::CountStar { self.count += 1; return Ok(()); }
        if val.is_null() { return Ok(()); }
        if matches!(kind, ScalarAggKind::Sum | ScalarAggKind::Avg)
            && let Datum::Jsonb(ref j) = val
            && j.as_ref().object_len().is_none()
            && j.as_ref().array_len().is_none()
        {
            val = j.as_ref().to_datum();
            if val.is_null() { return Ok(()); }
        }
        self.count += 1;
        match kind {
            ScalarAggKind::CountExpr | ScalarAggKind::CountStar => {}
            ScalarAggKind::Sum | ScalarAggKind::Avg => {
                if self.has_float {
                    if let Some(f) = val.as_f64() { self.sum_f64 += f; }
                } else if let Datum::Float64(f) = val {
                    self.sum_f64 = if let Some(wide) = &self.wide { wide.to_f64().unwrap_or(0.0) } else if self.has_dec {
                        self.sum_dec.and_then(|d| d.to_f64()).unwrap_or(0.0)
                    } else {
                        self.sum_i64.unwrap_or(0) as f64
                    } + f;
                    self.has_float = true;
                } else if self.wide.is_some() || matches!(val,Datum::WideDecimal(_)) {
                    let total = self.wide.get_or_insert_with(|| self.sum_dec.map(|d| Datum::Decimal(d).as_big_decimal().unwrap()).unwrap_or_else(|| self.sum_i64.unwrap_or(0).into()));
                    if let Some(n) = val.as_big_decimal() { *total += n; }
                } else if let Datum::Int64(i) = val {
                    if self.has_dec {
                        let base = self.sum_dec.unwrap_or(Decimal::ZERO);
                        self.sum_dec = Some(base.checked_add(Decimal::from(i)).ok_or_else(|| DbError::DataOutOfRange("aggregate DECIMAL overflow".into()))?);
                    } else if let Some(s) = self.sum_i64.unwrap_or(0).checked_add(i) {
                        self.sum_i64 = Some(s);
                    } else {
                        self.has_dec = true;
                        self.sum_dec = Some(Decimal::from(self.sum_i64.unwrap_or(0)).checked_add(Decimal::from(i)).ok_or_else(|| DbError::DataOutOfRange("aggregate DECIMAL overflow".into()))?);
                    }
                } else if let Some(d) = val.as_decimal() {
                    let base = if self.has_dec { self.sum_dec.unwrap_or(Decimal::ZERO) } else { Decimal::from(self.sum_i64.unwrap_or(0)) };
                    self.has_dec = true;
                    self.sum_dec = Some(base.checked_add(d).ok_or_else(|| DbError::DataOutOfRange("aggregate DECIMAL overflow".into()))?);
                } else if let Some(f) = val.as_f64() {
                    self.sum_f64 = if let Some(wide) = &self.wide { wide.to_f64().unwrap_or(0.0) } else if self.has_dec {
                        self.sum_dec.and_then(|d| d.to_f64()).unwrap_or(0.0)
                    } else {
                        self.sum_i64.unwrap_or(0) as f64
                    } + f;
                    self.has_float = true;
                }
            }
            ScalarAggKind::Min => {
                if self.min_val.as_ref().is_none_or(|cur| cmp_datum_collation(&val, cur, val_coll) == Ordering::Less) {
                    self.min_val = Some(val);
                }
            }
            ScalarAggKind::Max => {
                if self.max_val.as_ref().is_none_or(|cur| cmp_datum_collation(&val, cur, val_coll) == Ordering::Greater) {
                    self.max_val = Some(val);
                }
            }
        }
        Ok(())
    }

    fn finalize(&self, kind: ScalarAggKind) -> Datum {
        match kind {
            ScalarAggKind::CountStar | ScalarAggKind::CountExpr => Datum::Int64(self.count),
            ScalarAggKind::Sum => {
                if self.count == 0 { return Datum::Null; }
                if self.has_float { Datum::Float64(self.sum_f64) }
                else if let Some(d) = &self.wide { Datum::exact_decimal(d.clone()) }
                else if self.has_dec { Datum::Decimal(self.sum_dec.unwrap_or(Decimal::ZERO)) }
                else { Datum::Int64(self.sum_i64.unwrap_or(0)) }
            }
            ScalarAggKind::Avg => {
                if self.count == 0 { return Datum::Null; }
                if self.has_float {
                    Datum::Float64(self.sum_f64 / self.count as f64)
                } else if let Some(d) = &self.wide { Datum::exact_decimal((d / bigdecimal::BigDecimal::from(self.count)).round(38).normalized()) } else {
                    let sum = if self.has_dec { self.sum_dec.unwrap_or(Decimal::ZERO) } else { Decimal::from(self.sum_i64.unwrap_or(0)) };
                    sum.checked_div(Decimal::from(self.count))
                        .map(Datum::Decimal)
                        .unwrap_or_else(|| Datum::Float64(sum.to_f64().unwrap_or(0.0) / self.count as f64))
                }
            }
            ScalarAggKind::Min => self.min_val.clone().unwrap_or(Datum::Null),
            ScalarAggKind::Max => self.max_val.clone().unwrap_or(Datum::Null),
        }
    }
}

#[inline]
fn corr_eff_coll(ce: &CorrEq, inner_collations: &[Collation], i: usize) -> Collation {
    crate::expr::combine_collation(ce.outer_collation, inner_collations.get(i).copied().unwrap_or_default())
}

fn build_corr_key(row: &Row, corr_eqs: &[CorrEq], inner_collations: &[Collation], idx_of: impl Fn(usize, &CorrEq) -> usize) -> Option<Vec<Datum>> {
    let mut key = Vec::with_capacity(corr_eqs.len());
    for (i, ce) in corr_eqs.iter().enumerate() {
        let v = row.get(idx_of(i, ce))?;
        if v.is_null() { return None; }
        key.push(normalize_datum_for_collation(v, corr_eff_coll(ce, inner_collations, i)));
    }
    Some(key)
}
fn build_inner_corr_key(row: &Row, corr_eqs: &[CorrEq], inner_collations: &[Collation]) -> Option<Vec<Datum>> {
    build_corr_key(row, corr_eqs, inner_collations, |i, _| i)
}
pub fn build_outer_corr_key(row: &Row, corr_eqs: &[CorrEq], inner_collations: &[Collation]) -> Option<Vec<Datum>> {
    build_corr_key(row, corr_eqs, inner_collations, |_, ce| ce.outer_col_idx)
}

pub fn has_json_corr_values(outer_rows: &[Row], inner_rows: &[Row], corr_eqs: &[CorrEq], check_inner_val_col: bool) -> bool {
    let klen = corr_eqs.len();
    outer_rows.iter().any(|r| corr_eqs.iter().any(|ce| matches!(r.get(ce.outer_col_idx), Some(Datum::Jsonb(_)))))
        || inner_rows.iter().any(|ir| {
            (0..klen).any(|i| matches!(ir.get(i), Some(Datum::Jsonb(_))))
                || (check_inner_val_col && matches!(ir.get(klen), Some(Datum::Jsonb(_))))
        })
}

pub fn build_scalar_agg_map(
    kind: ScalarAggKind,
    corr_eqs: &[CorrEq],
    inner_rows: Vec<Row>,
    inner_collations: &[Collation],
    qos: &crate::qos::QueryQos,
) -> DbResult<HashMap<Vec<Datum>, Datum>> {
    let klen = corr_eqs.len();
    let val_coll = inner_collations.get(klen).copied().unwrap_or(Collation::Utf8mb4Bin);
    let mut groups: HashMap<Vec<Datum>, ScalarAggAcc> = HashMap::new();
    for (idx, row) in inner_rows.into_iter().enumerate() {
        if idx & 255 == 0 { qos.check_deadline()?; }
        let Some(key) = build_inner_corr_key(&row, corr_eqs, inner_collations) else { continue; };
        let val = row.get(klen).cloned().unwrap_or(Datum::Null);
        if !groups.contains_key(&key) { qos.try_alloc(96)?; }
        groups.entry(key).or_default().feed(kind, val, val_coll)?;
    }
    Ok(groups.into_iter().map(|(k, acc)| (k, acc.finalize(kind))).collect())
}

pub fn apply_exists_unnest(
    rows: Vec<Row>,
    negated: bool,
    corr_eqs: &[CorrEq],
    inner_rows: Vec<Row>,
    inner_collations: &[Collation],
    qos: &crate::qos::QueryQos,
) -> DbResult<Vec<Row>> {
    let mut set: HashSet<Vec<Datum>> = HashSet::with_capacity(inner_rows.len());
    for (idx, ir) in inner_rows.into_iter().enumerate() {
        if idx & 255 == 0 { qos.check_deadline()?; }
        if let Some(key) = build_inner_corr_key(&ir, corr_eqs, inner_collations) && set.insert(key) {
            qos.try_alloc(64)?;
        }
    }
    let mut out = Vec::with_capacity(rows.len());
    for (idx, r) in rows.into_iter().enumerate() {
        if idx & 255 == 0 { qos.check_deadline()?; }
        let exists = build_outer_corr_key(&r, corr_eqs, inner_collations).is_some_and(|k| set.contains(&k));
        if if negated { !exists } else { exists } { out.push(r); }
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
    let inner_val_coll = inner_collations.get(klen).copied().unwrap_or(Collation::Utf8mb4Bin);
    let inner_val_coerc = inner_coercibilities.get(klen).copied().unwrap_or(Coercibility::Column);
    let val_coll = combine_collation_info(expr_collation_info(lhs_expr, outer_scope), (inner_val_coll, inner_val_coerc)).0;
    let mut groups: HashMap<Vec<Datum>, (HashSet<Datum>, bool)> = HashMap::new();
    for (idx, ir) in inner_rows.into_iter().enumerate() {
        if idx & 255 == 0 { qos.check_deadline()?; }
        let Some(key) = build_inner_corr_key(&ir, corr_eqs, inner_collations) else { continue; };
        let elem = ir.get(klen).cloned().unwrap_or(Datum::Null);
        let is_new_grp = !groups.contains_key(&key);
        if is_new_grp { qos.try_alloc(96)?; }
        let entry = groups.entry(key).or_insert_with(|| (HashSet::new(), false));
        if elem.is_null() {
            entry.1 = true;
        } else if entry.0.insert(normalize_datum_for_collation(&elem, val_coll)) {
            qos.try_alloc(48)?;
        }
    }
    let mut keep = Vec::with_capacity(rows.len());
    for (idx, r) in rows.iter().enumerate() {
        if idx & 255 == 0 { qos.check_deadline()?; }
        let matched = match build_outer_corr_key(r, corr_eqs, inner_collations).and_then(|k| groups.get(&k)) {
            None => negated,
            Some((vset, has_null)) => {
                let lhs = eval_expr(lhs_expr, r, outer_scope)?;
                if matches!(lhs, Datum::Jsonb(_)) { return Ok(Err(rows)); }
                if lhs.is_null() {
                    false
                } else {
                    let norm = normalize_datum_for_collation(&lhs, val_coll);
                    if vset.contains(&norm) { !negated } else if *has_null { false } else { negated }
                }
            }
        };
        keep.push(matched);
    }
    let out = rows.into_iter().zip(keep).filter_map(|(r, m)| m.then_some(r)).collect();
    Ok(Ok(out))
}

#[allow(clippy::too_many_arguments)]
pub fn apply_scalar_agg_cmp_unnest(
    rows: Vec<Row>,
    outer_scope: &RowScope,
    lhs_expr: &Expr,
    op: &BinaryOperator,
    agg_kind: ScalarAggKind,
    subquery_on_left: bool,
    corr_eqs: &[CorrEq],
    inner_rows: Vec<Row>,
    inner_collations: &[Collation],
    inner_coercibilities: &[Coercibility],
    qos: &crate::qos::QueryQos,
) -> DbResult<Vec<Row>> {
    let agg_map = build_scalar_agg_map(agg_kind, corr_eqs, inner_rows, inner_collations, qos)?;
    let empty_val = if matches!(agg_kind, ScalarAggKind::CountStar | ScalarAggKind::CountExpr) {
        Datum::Int64(0)
    } else {
        Datum::Null
    };
    let (inner_val_coll, inner_val_coerc) = if matches!(agg_kind, ScalarAggKind::Min | ScalarAggKind::Max) {
        (
            inner_collations.get(corr_eqs.len()).copied().unwrap_or(Collation::Utf8mb4Bin),
            inner_coercibilities.get(corr_eqs.len()).copied().unwrap_or(Coercibility::Column),
        )
    } else {
        (Collation::Utf8mb4Bin, Coercibility::Default)
    };
    let eff_coll = combine_collation_info(expr_collation_info(lhs_expr, outer_scope), (inner_val_coll, inner_val_coerc)).0;
    let mut out = Vec::with_capacity(rows.len());
    for (idx, r) in rows.into_iter().enumerate() {
        if idx & 255 == 0 { qos.check_deadline()?; }
        let other_v = eval_expr(lhs_expr, &r, outer_scope)?;
        let sq_v = build_outer_corr_key(&r, corr_eqs, inner_collations)
            .and_then(|k| agg_map.get(&k).cloned())
            .unwrap_or_else(|| empty_val.clone());
        let (lv, rv) = if subquery_on_left { (sq_v, other_v) } else { (other_v, sq_v) };
        if lv.is_null() || rv.is_null() { continue; }
        if eval_binary_datum(&lv, op, &rv, eff_coll)?.as_bool() == Some(true) {
            out.push(r);
        }
    }
    Ok(out)
}
