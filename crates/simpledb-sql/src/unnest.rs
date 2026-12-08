use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::ops::ControlFlow;
use rust_decimal::Decimal;
use simpledb_common::{Collation, Datum, DbResult, Row};
use sqlparser::ast::{
    BinaryOperator, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, GroupByExpr, InTarget,
    Query, Select, SelectItem, SetExpr, TableFactor, Value, visit_expressions,
};
use crate::expr::{
    RowScope, eval_expr, expr_collation, normalize_datum_for_collation, object_name_last,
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

fn extract_corr_eqs(
    sel: &Select,
    outer_scope: &RowScope,
    inner_cols: &HashSet<String>,
) -> Option<(Vec<CorrEq>, Option<Expr>)> {
    let iwhere = sel.selection.as_ref()?;
    let inner_aliases = collect_inner_aliases(sel);
    // Verify FROM/JOIN clauses contain no outer refs
    for twj in &sel.from {
        if matches!(&twj.relation, TableFactor::Derived { .. }) { return None; }
        for j in &twj.joins {
            if matches!(&j.relation, TableFactor::Derived { .. }) { return None; }
            if let sqlparser::ast::JoinOperator::Inner(sqlparser::ast::JoinConstraint::On(e))
                | sqlparser::ast::JoinOperator::Join(sqlparser::ast::JoinConstraint::On(e))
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
        if let Expr::BinaryOp { left, op: BinaryOperator::Eq, right } = c {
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
    if sel.from.is_empty() || sel.having.is_some() { return None; }
    if !matches!(&sel.group_by, GroupByExpr::Expressions(v, _) if v.is_empty()) { return None; }
    Some(sel)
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
    if let Some(ref ae) = arg_opt && expr_refs_outer(ae, outer_scope, &inner_aliases, inner_cols) {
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
            // Reject aggregates in EXISTS projection (e.g. SELECT COUNT(*) always returns 1 row!)
            for item in &isel.projection {
                if let SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } = item
                    && parse_simple_scalar_agg(e).is_some()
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
            let isel = is_basic_unnestable_query(subquery)?;
            if isel.projection.len() != 1 { return None; }
            let proj_e = match &isel.projection[0] {
                SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => e,
                _ => return None,
            };
            if parse_simple_scalar_agg(proj_e).is_some() { return None; }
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
    sum_f64: f64,
    has_float: bool,
    has_dec: bool,
    min_val: Option<Datum>,
    max_val: Option<Datum>,
}

impl ScalarAggAcc {
    fn feed(&mut self, kind: ScalarAggKind, val: Datum) {
        if kind == ScalarAggKind::CountStar {
            self.count += 1;
            return;
        }
        if val.is_null() { return; }
        self.count += 1;
        match kind {
            ScalarAggKind::CountExpr | ScalarAggKind::CountStar => {}
            ScalarAggKind::Sum | ScalarAggKind::Avg => match &val {
                Datum::Int64(i) if !self.has_float && !self.has_dec => {
                    if let Some(s) = self.sum_i64.unwrap_or(0).checked_add(*i) {
                        self.sum_i64 = Some(s);
                    } else {
                        self.has_dec = true;
                        self.sum_dec = Some(Decimal::from(self.sum_i64.unwrap_or(0)) + Decimal::from(*i));
                    }
                }
                Datum::Decimal(d) if !self.has_float => {
                    let base = if self.has_dec { self.sum_dec.unwrap_or(Decimal::ZERO) } else { Decimal::from(self.sum_i64.unwrap_or(0)) };
                    self.has_dec = true;
                    self.sum_dec = Some(base + *d);
                }
                _ => {
                    if !self.has_float {
                        self.sum_f64 = if self.has_dec {
                            self.sum_dec.and_then(|d| d.to_string().parse::<f64>().ok()).unwrap_or(0.0)
                        } else {
                            self.sum_i64.unwrap_or(0) as f64
                        };
                        self.has_float = true;
                    }
                    self.sum_f64 += val.as_f64().unwrap_or(0.0);
                }
            },
            ScalarAggKind::Min => {
                if self.min_val.as_ref().is_none_or(|cur| val.cmp_total(cur) == Ordering::Less) {
                    self.min_val = Some(val);
                }
            }
            ScalarAggKind::Max => {
                if self.max_val.as_ref().is_none_or(|cur| val.cmp_total(cur) == Ordering::Greater) {
                    self.max_val = Some(val);
                }
            }
        }
    }

    fn finalize(&self, kind: ScalarAggKind) -> Datum {
        match kind {
            ScalarAggKind::CountStar | ScalarAggKind::CountExpr => Datum::Int64(self.count),
            ScalarAggKind::Sum => {
                if self.count == 0 { return Datum::Null; }
                if self.has_float { Datum::Float64(self.sum_f64) }
                else if self.has_dec { Datum::Decimal(self.sum_dec.unwrap_or(Decimal::ZERO)) }
                else { Datum::Int64(self.sum_i64.unwrap_or(0)) }
            }
            ScalarAggKind::Avg => {
                if self.count == 0 { return Datum::Null; }
                let total = if self.has_float { self.sum_f64 }
                else if self.has_dec { self.sum_dec.and_then(|d| d.to_string().parse::<f64>().ok()).unwrap_or(0.0) }
                else { self.sum_i64.unwrap_or(0) as f64 };
                Datum::Float64(total / self.count as f64)
            }
            ScalarAggKind::Min => self.min_val.clone().unwrap_or(Datum::Null),
            ScalarAggKind::Max => self.max_val.clone().unwrap_or(Datum::Null),
        }
    }
}

pub fn build_scalar_agg_map(
    kind: ScalarAggKind,
    corr_eqs: &[CorrEq],
    inner_rows: Vec<Row>,
    inner_collations: &[Collation],
) -> HashMap<Vec<Datum>, Datum> {
    let klen = corr_eqs.len();
    let mut groups: HashMap<Vec<Datum>, ScalarAggAcc> = HashMap::new();
    for row in inner_rows {
        let mut key = Vec::with_capacity(klen);
        let mut has_null = false;
        for (i, ce) in corr_eqs.iter().enumerate() {
            let v = row.get(i).cloned().unwrap_or(Datum::Null);
            if v.is_null() { has_null = true; break; }
            let eff_c = if ce.outer_collation.is_case_insensitive() || inner_collations.get(i).is_some_and(|c| c.is_case_insensitive()) {
                Collation::Utf8mb4GeneralCi
            } else {
                Collation::Utf8mb4Bin
            };
            key.push(normalize_datum_for_collation(&v, eff_c));
        }
        if has_null { continue; }
        let val = row.get(klen).cloned().unwrap_or(Datum::Null);
        groups.entry(key).or_default().feed(kind, val);
    }
    groups.into_iter().map(|(k, acc)| (k, acc.finalize(kind))).collect()
}

pub fn build_outer_corr_key(row: &Row, corr_eqs: &[CorrEq], inner_collations: &[Collation]) -> Option<Vec<Datum>> {
    let mut key = Vec::with_capacity(corr_eqs.len());
    for (i, ce) in corr_eqs.iter().enumerate() {
        let v = row.get(ce.outer_col_idx)?;
        if v.is_null() { return None; }
        let eff_c = if ce.outer_collation.is_case_insensitive() || inner_collations.get(i).is_some_and(|c| c.is_case_insensitive()) {
            Collation::Utf8mb4GeneralCi
        } else {
            Collation::Utf8mb4Bin
        };
        key.push(normalize_datum_for_collation(v, eff_c));
    }
    Some(key)
}

pub fn apply_exists_unnest(
    rows: Vec<Row>,
    negated: bool,
    corr_eqs: &[CorrEq],
    inner_rows: Vec<Row>,
    inner_collations: &[Collation],
) -> Vec<Row> {
    let klen = corr_eqs.len();
    let mut set: HashSet<Vec<Datum>> = HashSet::with_capacity(inner_rows.len());
    for ir in inner_rows {
        let mut key = Vec::with_capacity(klen);
        let mut ok = true;
        for (i, ce) in corr_eqs.iter().enumerate() {
            let v = ir.get(i).cloned().unwrap_or(Datum::Null);
            if v.is_null() { ok = false; break; }
            let eff_c = if ce.outer_collation.is_case_insensitive() || inner_collations.get(i).is_some_and(|c| c.is_case_insensitive()) {
                Collation::Utf8mb4GeneralCi
            } else {
                Collation::Utf8mb4Bin
            };
            key.push(normalize_datum_for_collation(&v, eff_c));
        }
        if ok { set.insert(key); }
    }
    rows.into_iter()
        .filter(|r| {
            let exists = build_outer_corr_key(r, corr_eqs, inner_collations).is_some_and(|k| set.contains(&k));
            if negated { !exists } else { exists }
        })
        .collect()
}

pub fn apply_in_unnest(
    rows: Vec<Row>,
    outer_scope: &RowScope,
    negated: bool,
    lhs_expr: &Expr,
    corr_eqs: &[CorrEq],
    inner_rows: Vec<Row>,
    inner_collations: &[Collation],
) -> DbResult<Vec<Row>> {
    let klen = corr_eqs.len();
    let val_coll = if expr_collation(lhs_expr, outer_scope).is_case_insensitive()
        || inner_collations.get(klen).is_some_and(|c| c.is_case_insensitive())
    {
        Collation::Utf8mb4GeneralCi
    } else {
        Collation::Utf8mb4Bin
    };
    let mut groups: HashMap<Vec<Datum>, (HashSet<Datum>, bool)> = HashMap::new();
    for ir in inner_rows {
        let mut key = Vec::with_capacity(klen);
        let mut ok = true;
        for (i, ce) in corr_eqs.iter().enumerate() {
            let v = ir.get(i).cloned().unwrap_or(Datum::Null);
            if v.is_null() { ok = false; break; }
            let eff_c = if ce.outer_collation.is_case_insensitive() || inner_collations.get(i).is_some_and(|c| c.is_case_insensitive()) {
                Collation::Utf8mb4GeneralCi
            } else {
                Collation::Utf8mb4Bin
            };
            key.push(normalize_datum_for_collation(&v, eff_c));
        }
        if !ok { continue; }
        let elem = ir.get(klen).cloned().unwrap_or(Datum::Null);
        let entry = groups.entry(key).or_insert_with(|| (HashSet::new(), false));
        if elem.is_null() {
            entry.1 = true;
        } else {
            entry.0.insert(normalize_datum_for_collation(&elem, val_coll));
        }
    }
    let mut out = Vec::with_capacity(rows.len());
    for r in rows {
        let matched = match build_outer_corr_key(&r, corr_eqs, inner_collations).and_then(|k| groups.get(&k)) {
            None => negated, // Empty inner set: IN -> false, NOT IN -> true
            Some((vset, has_null)) => {
                let lhs = eval_expr(lhs_expr, &r, outer_scope)?;
                if lhs.is_null() {
                    false // SQL 3-valued logic: NULL IN/NOT IN non-empty -> UNKNOWN
                } else {
                    let norm = normalize_datum_for_collation(&lhs, val_coll);
                    if vset.contains(&norm) {
                        !negated
                    } else if *has_null {
                        false // SQL 3-valued logic: x NOT IN (..., NULL) -> UNKNOWN
                    } else {
                        negated
                    }
                }
            }
        };
        if matched { out.push(r); }
    }
    Ok(out)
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
) -> DbResult<Vec<Row>> {
    let agg_map = build_scalar_agg_map(agg_kind, corr_eqs, inner_rows, inner_collations);
    let empty_val = if matches!(agg_kind, ScalarAggKind::CountStar | ScalarAggKind::CountExpr) {
        Datum::Int64(0)
    } else {
        Datum::Null
    };
    let lhs_coll = expr_collation(lhs_expr, outer_scope);
    let mut out = Vec::with_capacity(rows.len());
    for r in rows {
        let other_v = eval_expr(lhs_expr, &r, outer_scope)?;
        let sq_v = build_outer_corr_key(&r, corr_eqs, inner_collations)
            .and_then(|k| agg_map.get(&k).cloned())
            .unwrap_or_else(|| empty_val.clone());
        let (lv, rv) = if subquery_on_left { (sq_v, other_v) } else { (other_v, sq_v) };
        if lv.is_null() || rv.is_null() { continue; }
        let ord = if lhs_coll.is_case_insensitive() && matches!((&lv, &rv), (Datum::String(_), Datum::String(_))) {
            crate::expr::cmp_datum_collation(&lv, &rv, lhs_coll)
        } else {
            lv.cmp_sql(&rv)
        };
        let keep = match op {
            BinaryOperator::Eq => ord == Ordering::Equal,
            BinaryOperator::NotEq => ord != Ordering::Equal,
            BinaryOperator::Lt => ord == Ordering::Less,
            BinaryOperator::LtEq => ord != Ordering::Greater,
            BinaryOperator::Gt => ord == Ordering::Greater,
            BinaryOperator::GtEq => ord != Ordering::Less,
            _ => false,
        };
        if keep { out.push(r); }
    }
    Ok(out)
}
