//! Unified collated row deduplication, compiled expression evaluation, streaming `GROUP BY`
//! aggregation, `ORDER BY` alias expansion, and inverted-index scan range builders.
use crate::dist_cell::{CellBudget, MAX_DIST_CELL_ROWS, sort_and_slice_collated_nf};
use crate::dist_plan as dp;
use crate::expr::{
    self as ex, ColumnBinding, CompiledExpr, CompiledPred, EqKey, RowScope, cmp_datum_collation,
    eval_expr, eval_predicate, expr_collation, expr_visit_no_subquery_mut, ident_name,
    object_name_last, try_resolve_col,
};
use crate::partial_agg::{AccState, PartialAggOp};
use crate::planner::{InvertedPred, RangeBound};
use crate::qos::{QueryQos, approx_row_bytes};
use crate::row_io::parse_single_expr;
use simpledb_common::jsonb::CanonicalJsonVal as JV;
use simpledb_common::{Collation as C, ColumnMeta as CM, Datum as D, DbError, DbResult, Row};
use sqlparser::ast::{self as a, Expr as E, OrderBy, Select, SelectItem as Si, visit_expressions};
use std::cmp::Ordering;
use std::collections::HashSet;
use std::ops::ControlFlow;

pub const MAX_EXACT_DEDUP_CMPS: usize = 5_000_000;

#[inline]
pub(crate) fn datums_eq_collated(a: &[D], b: &[D], colls: &[C]) -> bool {
    a.len() == b.len()
        && a.iter().zip(b).enumerate().all(|(i, (x, y))| {
            (x.is_null() && y.is_null())
                || (!x.is_null()
                    && !y.is_null()
                    && cmp_datum_collation(x, y, colls.get(i).copied().unwrap_or(C::Utf8mb4Bin))
                        == Ordering::Equal)
        })
}

/// Deduplicate `rows` by their leading `vis` columns under exact SQL collation semantics,
/// taking the O(N) `EqKey` hash path for homogeneous types and falling back to bounded exact
/// collation comparisons only when mixed `Bytes`/`Enum`/`Jsonb`/`String` variants coexist.
pub fn dedup_rows_collated(
    rows: Vec<Row>,
    vis: usize,
    colls: &[C],
    qos: Option<&QueryQos>,
) -> DbResult<Vec<Row>> {
    let mut col_flags = vec![0u8; vis];
    let mut exact = false;
    for r in &rows {
        if ex::update_exact_col_flags(&r[..vis], colls, &mut col_flags) {
            exact = true;
            break;
        }
    }
    if exact {
        let mut kept: Vec<Row> = Vec::with_capacity(rows.len());
        let mut cmps = 0usize;
        for (idx, row) in rows.into_iter().enumerate() {
            if (idx & 255) == 0 && let Some(q) = qos { q.check_deadline()?; }
            let mut dup = false;
            for k in &kept {
                cmps = cmps.saturating_add(1);
                if cmps > MAX_EXACT_DEDUP_CMPS {
                    return Err(DbError::QueryLimitExceeded(
                        "distributed DISTINCT exact comparison limit exceeded".into(),
                    ));
                }
                if datums_eq_collated(&k[..vis], &row[..vis], colls) {
                    dup = true;
                    break;
                }
            }
            if !dup { kept.push(row); }
        }
        Ok(kept)
    } else {
        let mut seen: HashSet<Vec<EqKey>> = HashSet::with_capacity(rows.len().min(4096));
        let mut out = Vec::with_capacity(rows.len().min(4096));
        for (idx, row) in rows.into_iter().enumerate() {
            if (idx & 255) == 0 && let Some(q) = qos { q.check_deadline()?; }
            let key: Vec<EqKey> = row[..vis]
                .iter()
                .enumerate()
                .map(|(i, v)| EqKey::from_datum(v, colls.get(i).copied().unwrap_or(C::Utf8mb4Bin)))
                .collect();
            if seen.insert(key) {
                if let Some(q) = qos { q.try_alloc(approx_row_bytes(&row[..vis]) + 64)?; }
                out.push(row);
            }
        }
        Ok(out)
    }
}

/// Sort, optionally deduplicate (preserving first occurrence in ORDER BY order), and apply OFFSET/LIMIT.
#[allow(clippy::too_many_arguments)]
pub fn sort_dedup_slice_collated(
    rows: &mut Vec<Row>,
    vis: usize,
    distinct: bool,
    ord: &[(usize, bool, Option<bool>)],
    offset: usize,
    limit: Option<usize>,
    colls: &[C],
    qos: Option<&QueryQos>,
) -> DbResult<()> {
    if distinct {
        sort_and_slice_collated_nf(rows, ord, 0, None, colls);
        *rows = dedup_rows_collated(std::mem::take(rows), vis, colls, qos)?;
        if offset > 0 {
            if offset >= rows.len() { rows.clear(); } else { rows.drain(..offset); }
        }
        if let Some(lim) = limit { rows.truncate(lim); }
    } else {
        sort_and_slice_collated_nf(rows, ord, offset, limit, colls);
    }
    Ok(())
}

/// Compiled single-expression evaluator avoiding per-row AST traversal and linear `RowScope::resolve`.
#[derive(Clone)]
pub enum EvalStep {
    Col(usize),
    Compiled(CompiledExpr),
    Ast(Box<E>),
}

impl EvalStep {
    #[inline]
    pub fn compile(e: &E, sc: &RowScope) -> Self {
        if let Some(ci) = try_resolve_col(e, sc) {
            Self::Col(ci)
        } else if let Some(ce) = CompiledExpr::try_compile(e, sc) {
            Self::Compiled(ce)
        } else {
            Self::Ast(Box::new(e.clone()))
        }
    }

    #[inline]
    pub fn eval(&self, row: &[D], sc: &RowScope) -> DbResult<D> {
        match self {
            Self::Col(i) => Ok(row.get(*i).cloned().unwrap_or(D::Null)),
            Self::Compiled(ce) => ce.eval(row),
            Self::Ast(e) => eval_expr(e, row, sc),
        }
    }
}

/// Compiled boolean predicate avoiding per-row AST traversal.
pub(crate) enum PredStep {
    Compiled(CompiledPred),
    Ast(Box<E>),
}

impl PredStep {
    #[inline]
    pub fn compile(e: &E, sc: &RowScope) -> Self {
        match CompiledPred::try_compile(e, sc) {
            Some(cp) => Self::Compiled(cp),
            None => Self::Ast(Box::new(e.clone())),
        }
    }

    #[inline]
    pub(crate) fn eval(&self, row: &[D], sc: &RowScope) -> DbResult<bool> {
        match self {
            Self::Compiled(cp) => cp.eval(row),
            Self::Ast(e) => eval_predicate(e, row, sc),
        }
    }
}

/// Expand SELECT-list alias references inside an `ORDER BY` (or non-agg `HAVING`) expression.
pub(crate) fn expand_select_aliases(expr: &E, projection: &[Si], sc: &RowScope) -> DbResult<(E, bool)> {
    let mut ke = expr.clone();
    let is_bare = matches!(&ke, E::Identifier(_));
    let mut replaced = false;
    expr_visit_no_subquery_mut(&mut ke, &mut |sub| {
        if let E::Identifier(id) = sub
            && (is_bare || matches!(sc.resolve(None, &id.value), Err(DbError::ColumnNotFound(_))))
        {
            let mut matched = None;
            for p in projection {
                if let Si::ExprWithAlias { expr: pe, alias: a } = p
                    && a.value.eq_ignore_ascii_case(&id.value)
                {
                    if matched.is_some() {
                        return Err(DbError::SemanticError(format!("column '{}' in ORDER BY is ambiguous", id.value)));
                    }
                    matched = Some(pe);
                }
            }
            if let Some(pe) = matched {
                *sub = pe.clone();
                replaced = true;
                return Ok(false);
            }
        }
        Ok(true)
    })?;
    Ok((ke, replaced))
}

/// Shared inverted-index predicate range/JSON-Bool-0/1-equivalence scan expander.
pub(crate) fn expand_inverted_pred_scans<T>(
    pred: &InvertedPred,
    mut push_eq: impl FnMut(&JV) -> DbResult<T>,
    mut push_range: impl FnMut(&RangeBound<JV>, &RangeBound<JV>) -> DbResult<Option<T>>,
) -> DbResult<Vec<T>> {
    let mut scans = Vec::with_capacity(3);
    match pred {
        InvertedPred::Eq { val, .. } => {
            scans.push(push_eq(val)?);
            if let JV::Bool(bv) = val {
                scans.push(push_eq(&JV::from_i64(i64::from(*bv)))?);
            } else if *val == JV::from_i64(0) {
                scans.push(push_eq(&JV::Bool(false))?);
            } else if *val == JV::from_i64(1) {
                scans.push(push_eq(&JV::Bool(true))?);
            }
        }
        InvertedPred::Range { low, high, .. } => {
            let nhi = match high {
                RangeBound::Included(JV::Bool(v)) => RangeBound::Included(JV::from_i64(i64::from(*v))),
                RangeBound::Excluded(JV::Bool(v)) => RangeBound::Excluded(JV::from_i64(i64::from(*v))),
                other => other.clone(),
            };
            if matches!(low, RangeBound::Included(JV::Number(_)) | RangeBound::Excluded(JV::Number(_))) {
                for bv in [false, true] {
                    let nv = JV::from_i64(i64::from(bv));
                    let ok_l = match low { RangeBound::Included(l) => nv >= *l, RangeBound::Excluded(l) => nv > *l, _ => false };
                    let ok_h = match &nhi { RangeBound::Unbounded => true, RangeBound::Included(h) => nv <= *h, RangeBound::Excluded(h) => nv < *h };
                    if ok_l && ok_h { scans.push(push_eq(&JV::Bool(bv))?); }
                }
            }
            if let Some(r) = push_range(low, &nhi)? { scans.push(r); }
        }
    }
    Ok(scans)
}

struct AggSlot {
    op: PartialAggOp,
    step: Option<EvalStep>,
    coll: C,
}

type GroupBuckets = crate::vec_batch::FastMap<Vec<EqKey>, Vec<(Vec<D>, Vec<AccState>)>>;
pub(crate) type WindowAggOut = (RowScope, Vec<Row>, Vec<Si>, Option<OrderBy>);

/// Unified streaming `GROUP BY` + `HAVING` + `ORDER BY` + `AccState` engine shared by
/// `dist_cell::join::Join` and `rel_plan::eval_rel_select`.
///
/// Supports `GROUP BY` integer ordinals (`1..=N`), qualified/unqualified group column matching via
/// `try_resolve_col`, SELECT-alias expansion in `HAVING` and `ORDER BY`, compiled expressions, and
/// exact `CellBudget` / `QueryQos` memory & deadline accounting.
pub(crate) struct InMemoryGroupAgg {
    pub(crate) group_steps: Vec<EvalStep>,
    pub(crate) group_colls: Vec<C>,
    agg_specs: Vec<AggSlot>,
    groups: GroupBuckets,
    group_count: usize,
    rows_fed: usize,
    col_flags: Vec<u8>,
    exact: bool,
    key_scratch: Vec<EqKey>,
    val_scratch: Vec<D>,
    post_scope: RowScope,
    proj_exprs: Vec<E>,
    proj_steps: Vec<EvalStep>,
    having_pred: Option<PredStep>,
    order_exprs: Vec<E>,
    order_steps: Vec<EvalStep>,
}

impl InMemoryGroupAgg {
    pub(crate) fn compile(
        sel: &Select,
        order: Option<&OrderBy>,
        scope: &RowScope,
        project_order: bool,
        strict_post_check: bool,
    ) -> DbResult<(Self, Vec<CM>, Vec<C>, usize)> {
        let sem = |m: String| DbError::SemanticError(m);
        let unsup = |m: &str| DbError::Unsupported(m.into());
        let raw_groups = match &sel.group_by {
            a::GroupByExpr::Expressions(v, m) if m.is_empty() => v,
            _ => return Err(unsup("GROUP BY modifiers are not supported in distributed SQL")),
        };
        // BUG-T8: Resolve GROUP BY integer ordinals `1..=N` and SELECT aliases before building group keys.
        let mut group_exprs: Vec<E> = Vec::with_capacity(raw_groups.len());
        for ge in raw_groups {
            if let E::Value(v) = dp::strip_nested(ge)
                && let a::Value::Number(n, _) = &v.value
                && let Ok(pos) = n.parse::<usize>()
            {
                let Some(it) = pos.checked_sub(1).and_then(|i| sel.projection.get(i)) else {
                    return Err(sem(format!("GROUP BY ordinal {pos} out of range")));
                };
                match it {
                    Si::UnnamedExpr(e) | Si::ExprWithAlias { expr: e, .. } => {
                        if ex::expr_contains_agg(e) {
                            return Err(sem(format!("can't group on aggregate expression at position {pos}")));
                        }
                        group_exprs.push(e.clone());
                    }
                    _ => return Err(unsup("wildcard is not supported with GROUP BY")),
                }
            } else if let E::Identifier(id) = ge
                && matches!(scope.resolve(None, &id.value), Err(DbError::ColumnNotFound(_)))
            {
                let mut matched = None;
                for it in &sel.projection {
                    if let Si::ExprWithAlias { expr: e, alias } = it && alias.value.eq_ignore_ascii_case(&id.value) {
                        if matched.is_some() { return Err(sem(format!("column '{}' in GROUP BY is ambiguous", id.value))); }
                        matched = Some(e);
                    }
                }
                if let Some(e) = matched {
                    if ex::expr_contains_agg(e) { return Err(sem(format!("can't group on '{}'", id.value))); }
                    group_exprs.push(e.clone());
                } else {
                    group_exprs.push(ge.clone());
                }
            } else {
                group_exprs.push(ge.clone());
            }
        }

        let group_colls: Vec<C> = group_exprs.iter().map(|e| expr_collation(e, scope)).collect();
        let group_sqls: Vec<String> = group_exprs.iter().map(crate::parser::format_mysql_node).collect();
        let group_cols_resolved: Vec<Option<usize>> = group_exprs.iter().map(|e| try_resolve_col(e, scope)).collect();
        let group_steps: Vec<EvalStep> = group_exprs.iter().map(|e| EvalStep::compile(e, scope)).collect();

        let mut agg_specs: Vec<AggSlot> = Vec::new();
        let rewrite_aggs = |expr: &mut E, agg_specs: &mut Vec<AggSlot>| -> DbResult<()> {
            expr_visit_no_subquery_mut(expr, &mut |sub| {
                if let E::Function(f) = sub && f.over.is_none()
                    && ex::is_agg_fn_name(&object_name_last(&f.name).to_ascii_uppercase())
                {
                    let op = dp::parse_agg_op(f).ok_or_else(|| unsup("unsupported aggregate function"))?;
                    let arg = op.parts().map(|(_, e, _)| parse_single_expr(e)).transpose()?;
                    if arg.as_ref().is_some_and(|a| ex::expr_contains_agg(a)) {
                        return Err(sem("aggregate function calls cannot be nested".into()));
                    }
                    let pos = if let Some(p) = agg_specs.iter().position(|s| s.op == op) {
                        p
                    } else {
                        let coll = arg.as_ref().map_or(C::Utf8mb4Bin, |e| expr_collation(e, scope));
                        let step = arg.as_ref().map(|e| EvalStep::compile(e, scope));
                        agg_specs.push(AggSlot { op, step, coll });
                        agg_specs.len() - 1
                    };
                    *sub = E::Identifier(a::Ident::with_quote('`', format!("__jagg_{pos}")));
                    return Ok(false);
                }
                Ok(true)
            })
        };

        let rewrite_groups = |expr: &mut E| -> DbResult<()> {
            expr_visit_no_subquery_mut(expr, &mut |sub| {
                if let E::Identifier(id) = sub && (id.value.starts_with("__jagg_") || id.value.starts_with("__jgrp_")) {
                    return Ok(false);
                }
                if let Some(ci) = try_resolve_col(sub, scope)
                    && let Some(gi) = group_cols_resolved.iter().position(|&r| r == Some(ci))
                {
                    *sub = E::Identifier(a::Ident::with_quote('`', format!("__jgrp_{gi}")));
                    return Ok(false);
                }
                let fs = crate::parser::format_mysql_node(sub);
                if let Some(gi) = group_sqls.iter().position(|gs| gs.eq_ignore_ascii_case(&fs)) {
                    *sub = E::Identifier(a::Ident::with_quote('`', format!("__jgrp_{gi}")));
                    return Ok(false);
                }
                Ok(true)
            })
        };

        let mut proj_exprs = Vec::with_capacity(sel.projection.len());
        let mut proj_aliases: Vec<(Option<String>, usize)> = Vec::with_capacity(sel.projection.len());
        let mut cols = Vec::with_capacity(sel.projection.len());
        for (pi, it) in sel.projection.iter().enumerate() {
            let (orig_e, alias_opt) = match it {
                Si::UnnamedExpr(e) => (e, None),
                Si::ExprWithAlias { expr: e, alias } => (e, Some(ident_name(alias))),
                _ => return Err(unsup("wildcard is not supported with GROUP BY in distributed SQL")),
            };
            let col_name = alias_opt.clone().unwrap_or_else(|| {
                dp::col_id_bare(orig_e).unwrap_or_else(|| crate::parser::format_mysql_node(orig_e))
            });
            cols.push(CM { name: col_name, data_type: "ANY".into() });
            let mut e = orig_e.clone();
            rewrite_aggs(&mut e, &mut agg_specs)?;
            rewrite_groups(&mut e)?;
            proj_exprs.push(e);
            proj_aliases.push((alias_opt, pi));
        }

        let rewrite_alias_refs = |expr: &mut E, proj_exprs: &[E], proj_aliases: &[(Option<String>, usize)]| -> DbResult<()> {
            expr_visit_no_subquery_mut(expr, &mut |sub| {
                if let E::Identifier(id) = sub
                    && !id.value.starts_with("__jagg_")
                    && !id.value.starts_with("__jgrp_")
                {
                    let mut matched = None;
                    for (ao, pi) in proj_aliases {
                        if ao.as_deref().is_some_and(|a| a.eq_ignore_ascii_case(&id.value)) {
                            if matched.is_some() { return Err(sem(format!("column '{}' is ambiguous", id.value))); }
                            matched = Some(*pi);
                        }
                    }
                    if let Some(pi) = matched {
                        *sub = proj_exprs[pi].clone();
                        return Ok(false);
                    }
                }
                Ok(true)
            })
        };

        let having_expr = if let Some(ref h) = sel.having {
            let mut he = h.clone();
            rewrite_aggs(&mut he, &mut agg_specs)?;
            rewrite_groups(&mut he)?;
            rewrite_alias_refs(&mut he, &proj_exprs, &proj_aliases)?;
            Some(he)
        } else { None };

        let mut order_exprs = Vec::new();
        if let Some(a::OrderByKind::Expressions(keys)) = order.map(|o| &o.kind) {
            for k in keys {
                let mut ke = if let E::Value(v) = &k.expr && let a::Value::Number(n, _) = &v.value
                    && let Ok(pos) = n.parse::<usize>()
                {
                    let Some(pi) = pos.checked_sub(1).filter(|&i| i < proj_exprs.len()) else {
                        return Err(sem(format!("ORDER BY ordinal {pos} out of range")));
                    };
                    proj_exprs[pi].clone()
                } else {
                    let mut e = k.expr.clone();
                    rewrite_aggs(&mut e, &mut agg_specs)?;
                    rewrite_groups(&mut e)?;
                    rewrite_alias_refs(&mut e, &proj_exprs, &proj_aliases)?;
                    e
                };
                rewrite_groups(&mut ke)?;
                order_exprs.push(ke);
            }
        }

        let mut post_scope = RowScope::default();
        for (gi, &c) in group_colls.iter().enumerate() {
            post_scope.bindings.push(ColumnBinding {
                table_alias: None, col_name: format!("__jgrp_{gi}"), index: post_scope.bindings.len(), collation: c,
            });
        }
        for (ai, spec) in agg_specs.iter().enumerate() {
            post_scope.bindings.push(ColumnBinding {
                table_alias: None, col_name: format!("__jagg_{ai}"), index: post_scope.bindings.len(), collation: spec.coll,
            });
        }

        if strict_post_check {
            let check_post = |expr: &E| -> DbResult<()> {
                let mut bad: Option<DbError> = None;
                let _ = visit_expressions(expr, |sub| {
                    match sub {
                        E::Identifier(id) if post_scope.resolve(None, &id.value).is_err() => {
                            bad = Some(sem(format!("non-aggregated column '{}' must appear in GROUP BY", id.value)));
                            return ControlFlow::Break(());
                        }
                        E::CompoundIdentifier(ids) => {
                            bad = Some(sem(format!("non-aggregated column '{}' must appear in GROUP BY", E::CompoundIdentifier(ids.clone()))));
                            return ControlFlow::Break(());
                        }
                        _ => {}
                    }
                    ControlFlow::Continue(())
                });
                bad.map_or(Ok(()), Err)
            };
            for pe in &proj_exprs { check_post(pe)?; }
            if let Some(ref he) = having_expr { check_post(he)?; }
            for oe in &order_exprs { check_post(oe)?; }
        }

        let mut colls: Vec<C> = proj_exprs.iter().map(|e| expr_collation(e, &post_scope)).collect();
        let mut hidden_order = 0usize;
        if project_order && !order_exprs.is_empty() {
            for (ki, oe) in order_exprs.iter().enumerate() {
                cols.push(CM { name: format!("__ord_{ki}"), data_type: "ANY".into() });
                colls.push(expr_collation(oe, &post_scope));
            }
            hidden_order = order_exprs.len();
        }

        let proj_steps = proj_exprs.iter().map(|e| EvalStep::compile(e, &post_scope)).collect();
        let having_pred = having_expr.as_ref().map(|e| PredStep::compile(e, &post_scope));
        let order_steps = if project_order {
            order_exprs.iter().map(|e| EvalStep::compile(e, &post_scope)).collect()
        } else {
            Vec::new()
        };

        let col_flags = vec![0u8; group_colls.len()];
        Ok((
            Self {
                group_steps, group_colls, agg_specs, groups: GroupBuckets::default(), group_count: 0,
                rows_fed: 0, col_flags, exact: false, key_scratch: Vec::new(), val_scratch: Vec::new(),
                post_scope, proj_exprs, proj_steps, having_pred, order_exprs, order_steps,
            },
            cols, colls, hidden_order,
        ))
    }

    pub(crate) fn feed_row(&mut self, row: &[D], scope: &RowScope, budget: &mut CellBudget) -> DbResult<()> {
        self.rows_fed = self.rows_fed.wrapping_add(1);
        budget.tick(self.rows_fed)?;
        self.val_scratch.clear();
        self.key_scratch.clear();
        for gs in &self.group_steps {
            self.val_scratch.push(gs.eval(row, scope)?);
        }
        // I-EQKEY-SQL-EQ: If mixed cross-variant values (e.g. Date vs String, Bytes vs Enum)
        // appear in a group key, consolidate buckets so `datums_eq_collated` merges them accurately.
        if !self.exact && ex::update_exact_col_flags(&self.val_scratch, &self.group_colls, &mut self.col_flags) {
            self.exact = true;
            let old = std::mem::take(&mut self.groups);
            let mut merged = Vec::with_capacity(self.group_count);
            for (_, bucket) in old {
                merged.extend(bucket);
            }
            if !merged.is_empty() {
                self.groups.insert(Vec::new(), merged);
            }
        }
        if !self.exact {
            for (v, &gc) in self.val_scratch.iter().zip(&self.group_colls) {
                self.key_scratch.push(EqKey::from_datum(v, gc));
            }
        }
        let accs = if let Some(bucket) = self.groups.get_mut(&self.key_scratch) {
            let mut found = None;
            for (bi, (ex, _)) in bucket.iter().enumerate() {
                if (bi & 255) == 0 { budget.tick(bi)?; }
                if datums_eq_collated(ex, &self.val_scratch, &self.group_colls) {
                    found = Some(bi);
                    break;
                }
            }
            if let Some(p) = found {
                &mut bucket[p].1
            } else {
                if self.group_count >= MAX_DIST_CELL_ROWS {
                    return Err(DbError::QueryLimitExceeded(format!("distributed group limit exceeded ({MAX_DIST_CELL_ROWS})")));
                }
                budget.charge_mem(approx_row_bytes(&self.val_scratch) + 64 + self.agg_specs.len() as u64 * 48)?;
                self.group_count += 1;
                let init: Vec<AccState> = self.agg_specs.iter().map(|s| AccState::empty_for(&s.op)).collect();
                bucket.push((self.val_scratch.clone(), init));
                &mut bucket.last_mut().unwrap().1
            }
        } else {
            if self.group_count >= MAX_DIST_CELL_ROWS {
                return Err(DbError::QueryLimitExceeded(format!("distributed group limit exceeded ({MAX_DIST_CELL_ROWS})")));
            }
            budget.charge_mem(approx_row_bytes(&self.val_scratch) + 96 + self.agg_specs.len() as u64 * 48)?;
            self.group_count += 1;
            let init: Vec<AccState> = self.agg_specs.iter().map(|s| AccState::empty_for(&s.op)).collect();
            let b = self.groups.entry(self.key_scratch.clone()).or_default();
            b.push((self.val_scratch.clone(), init));
            &mut b.last_mut().unwrap().1
        };
        for (st, spec) in accs.iter_mut().zip(&self.agg_specs) {
            let v = match &spec.step {
                Some(step) => step.eval(row, scope)?,
                None => D::Int64(1),
            };
            st.feed(&v, spec.coll, budget)?;
        }
        Ok(())
    }

    pub(crate) fn finish_into(mut self, budget: &mut CellBudget, out: &mut Vec<Row>) -> DbResult<()> {
        self.finish_and_reset_into(budget, out)
    }

    pub(crate) fn finish_and_reset_into(&mut self, budget: &mut CellBudget, out: &mut Vec<Row>) -> DbResult<()> {
        let groups = std::mem::take(&mut self.groups);
        let group_count = std::mem::take(&mut self.group_count);
        self.col_flags.fill(0);
        self.exact = false;
        let mut entries: Vec<(Vec<D>, Vec<AccState>)> = Vec::with_capacity(group_count.max(1));
        for (_, bucket) in groups { entries.extend(bucket); }
        if entries.is_empty() && self.group_steps.is_empty() {
            entries.push((Vec::new(), self.agg_specs.iter().map(|s| AccState::empty_for(&s.op)).collect()));
        }
        for (ri, (mut post_row, accs)) in entries.into_iter().enumerate() {
            budget.tick(ri)?;
            for (st, spec) in accs.into_iter().zip(&self.agg_specs) {
                post_row.push(st.finalize(&spec.op, spec.coll));
            }
            if let Some(ref hp) = self.having_pred && !hp.eval(&post_row, &self.post_scope)? { continue; }
            let mut row_out = Vec::with_capacity(self.proj_steps.len() + self.order_steps.len());
            for ps in &self.proj_steps { row_out.push(ps.eval(&post_row, &self.post_scope)?); }
            for os in &self.order_steps { row_out.push(os.eval(&post_row, &self.post_scope)?); }
            budget.charge_row(&row_out)?;
            out.push(row_out);
        }
        Ok(())
    }

    /// Finish into raw `(post_scope, post_rows, rewritten_proj, rewritten_order)` so callers
    /// that also evaluate window functions (`OVER (...)`) on top of `GROUP BY` can run `evaluate_windows`.
    pub(crate) fn finish_for_window(
        self,
        sel_projection: &[Si],
        order_by: Option<&OrderBy>,
        budget: &mut CellBudget,
    ) -> DbResult<WindowAggOut> {
        let mut entries: Vec<(Vec<D>, Vec<AccState>)> = Vec::with_capacity(self.group_count.max(1));
        for (_, bucket) in self.groups { entries.extend(bucket); }
        if entries.is_empty() && self.group_steps.is_empty() {
            entries.push((Vec::new(), self.agg_specs.iter().map(|s| AccState::empty_for(&s.op)).collect()));
        }
        let mut rows = Vec::with_capacity(entries.len());
        for (ri, (mut post_row, accs)) in entries.into_iter().enumerate() {
            budget.tick(ri)?;
            for (st, spec) in accs.into_iter().zip(&self.agg_specs) {
                post_row.push(st.finalize(&spec.op, spec.coll));
            }
            if let Some(ref hp) = self.having_pred && !hp.eval(&post_row, &self.post_scope)? { continue; }
            budget.charge_row(&post_row)?;
            rows.push(post_row);
        }
        let new_proj: Vec<Si> = sel_projection
            .iter()
            .zip(self.proj_exprs)
            .map(|(orig, expr)| {
                let alias = match orig {
                    Si::ExprWithAlias { alias, .. } => alias.clone(),
                    Si::UnnamedExpr(e) => a::Ident::new(dp::col_id_bare(e).unwrap_or_else(|| crate::parser::format_mysql_node(e))),
                    _ => unreachable!(),
                };
                Si::ExprWithAlias { expr, alias }
            })
            .collect();
        let new_order = order_by.map(|ob| {
            let mut cloned = ob.clone();
            if let a::OrderByKind::Expressions(ref mut oes) = cloned.kind {
                for (o, oe) in oes.iter_mut().zip(self.order_exprs) {
                    if !matches!(&o.expr, E::Value(v) if matches!(&v.value, a::Value::Number(_, _))) {
                        o.expr = oe;
                    }
                }
            }
            cloned
        });
        Ok((self.post_scope, rows, new_proj, new_order))
    }
}
