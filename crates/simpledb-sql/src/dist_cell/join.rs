//! Hash join over a sequence of pages, with one aggregate/output budget for all partitions.
use super::*;
use crate::partial_agg::{AccState, PartialAggOp};
use serde::{Deserialize, Serialize};
use sqlparser::ast::{BinaryOperator, visit_expressions};
use std::{hash::{DefaultHasher, Hash, Hasher}, ops::ControlFlow};
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JoinScan { alias: String, columns: Vec<usize>, filters: Vec<String> }

/// Pre-compiled `JoinScan` avoiding per-page SQL filter reparsing and `RowScope` rebuilds,
/// while deriving column-pruning mask and physical PK key range for zero-wire-change pushdown.
pub struct CompiledJoinScan {
    columns: Vec<usize>,
    scope: RowScope,
    filters: Vec<(Option<CompiledPred>, Arc<E>)>,
    needed_mask: Option<Vec<bool>>,
    pk_range: Option<(Bytes, Bytes)>,
}
impl CompiledJoinScan {
    pub fn needed_mask(&self) -> Option<&[bool]> { self.needed_mask.as_deref() }
    pub fn pk_range(&self) -> Option<(&Bytes, &Bytes)> { self.pk_range.as_ref().map(|(lo, hi)| (lo, hi)) }
    pub fn apply(&self, mut rows: Vec<Row>) -> DbResult<Vec<Row>> {
        let mut n = 0;
        'row: for i in 0..rows.len() {
            let row = &mut rows[i];
            for (cp, pred) in &self.filters {
                let ok = match cp {
                    Some(c) => c.eval(row)?,
                    None => eval_predicate(pred, row, &self.scope)?,
                };
                if !ok { continue 'row; }
            }
            for (out, &src) in self.columns.iter().enumerate() {
                if src >= row.len() { return Err(DbError::Corruption("short JOIN row".into())); }
                row.swap(out, src);
            }
            row.truncate(self.columns.len());
            rows.swap(i, n);
            n += 1;
        }
        rows.truncate(n);
        Ok(rows)
    }
}
impl JoinScan {
    pub fn plan(schema: &Schema, alias: &str, key: &str, push_where: bool, sql: &str, params: &[D]) -> DbResult<Self> {
        let (sel, order, _) = parse_select(sql, params)?; let mut required = HashSet::from([key.to_ascii_lowercase()]);
        let mut wildcard = sel.projection.iter().any(|item| match item {
            SelectItem::Wildcard(_) => true,
            SelectItem::QualifiedWildcard(ast::SelectItemQualifiedWildcardKind::ObjectName(n), _) => object_name_last(n).eq_ignore_ascii_case(alias),
            SelectItem::QualifiedWildcard(_, _) => true, _ => false,
        }); let mut collect_refs = |e: &E| {
            match e {
                E::Identifier(id) => { required.insert(id.value.to_ascii_lowercase()); }
                E::CompoundIdentifier(ids) => if let [.., table, id] = ids.as_slice() && table.value.eq_ignore_ascii_case(alias) { required.insert(id.value.to_ascii_lowercase()); }
                E::Wildcard(_) | E::QualifiedWildcard(_, _) => wildcard = true, _ => {}
            }
            ControlFlow::<()>::Continue(())
        }; let _ = visit_expressions(sel.as_ref(), &mut collect_refs); if let Some(ob) = &order { let _ = visit_expressions(ob, &mut collect_refs); }
        let columns = schema.columns.iter().enumerate().filter_map(|(i, c)| (wildcard || required.contains(&c.name.to_ascii_lowercase())).then_some(i)).collect();
        let mut filters = Vec::new(); if push_where && let Some(expr) = &sel.selection { push_filters(expr, alias, &mut filters); }
        Ok(Self { alias: alias.into(), columns, filters })
    }
    pub fn alias(&self) -> &str { &self.alias }
    pub fn columns(&self) -> &[usize] { &self.columns }
    pub fn filters(&self) -> &[String] { &self.filters }
    pub fn metadata(&self, schema: &Schema) -> Vec<CM> {
        self.columns.iter().map(|&i| { let c = &schema.columns[i]; meta(c.name.clone(), c.data_type.to_string()) }).collect()
    }
    pub fn compile(&self, schema: &Schema) -> DbResult<CompiledJoinScan> {
        if self.columns.windows(2).any(|w| w[0] >= w[1]) || self.columns.last().is_some_and(|i| *i >= schema.columns.len()) { return Err(sem("invalid JOIN projection")); }
        let scope = table_scope(schema, Some(&self.alias));
        let filters = self.filters.iter().map(|s| {
            let e = parse_single_expr(s)?;
            let cp = CompiledPred::try_compile(&e, &scope);
            Ok((cp, e))
        }).collect::<DbResult<Vec<_>>>()?;
        // Derive physical column-pruning mask covering projected columns + pushed filter columns.
        let mut mask = vec![false; schema.columns.len()];
        for &ci in &self.columns { mask[ci] = true; }
        for (_, e) in &filters {
            let _ = visit_expressions(e.as_ref(), |sub| {
                if let Some(ci) = try_resolve_col(sub, &scope) && ci < mask.len() { mask[ci] = true; }
                ControlFlow::<()>::Continue(())
            });
        }
        let needed_mask = (!schema.columns.iter().any(|c| c.generated.as_ref().is_some_and(|g| !g.stored))
            && mask.iter().any(|&v| !v))
            .then_some(mask);
        // Derive physical MVCC PK range from pushed filters so storage scans only the matching key slice.
        let combined = filters.iter().map(|(_, e)| (**e).clone()).reduce(|acc, e| E::BinaryOp {
            left: Box::new(acc), op: BinaryOperator::And, right: Box::new(e),
        });
        let pk_range = if let Some(ref pred) = combined {
            match choose_access_path_for(schema, Some(&self.alias), Some(pred)) {
                AccessPath::PkPointGet { pk_vals } => {
                    let lo = encode_mvcc_row_logical_key(&encode_pk_suffix(&pk_vals));
                    prefix_end(&lo).map(|hi| (lo, hi))
                }
                AccessPath::PkRangeScan { eq_prefix, low, high } => {
                    let base = encode_mvcc_row_logical_key(&encode_pk_suffix(&eq_prefix));
                    mvcc_range_bounds(&base, &low, &high, |buf, d| encode_datum_memcomparable(d, buf)).ok()
                }
                AccessPath::PkMultiPointGet { pk_vals_list } if !pk_vals_list.is_empty() => {
                    let mut lks: Vec<Bytes> = pk_vals_list.iter().map(|v| encode_mvcc_row_logical_key(&encode_pk_suffix(v))).collect();
                    lks.sort();
                    let lo = lks.first().cloned().unwrap();
                    lks.last().and_then(|hi_k| prefix_end(hi_k)).map(|hi| (lo, hi))
                }
                _ => None,
            }
        } else { None };
        Ok(CompiledJoinScan { columns: self.columns.clone(), scope, filters, needed_mask, pk_range })
    }
    pub fn apply(&self, schema: &Schema, rows: Vec<Row>) -> DbResult<Vec<Row>> {
        self.compile(schema)?.apply(rows)
    }
}

fn is_safe_push_lit(e: &E) -> bool {
    match e {
        E::Nested(inner) => is_safe_push_lit(inner),
        E::Value(_) => true,
        E::UnaryOp { op: ast::UnaryOperator::Plus | ast::UnaryOperator::Minus, expr } => is_safe_push_lit(expr),
        _ => false,
    }
}

fn push_filters(e: &E, alias: &str, filters: &mut Vec<String>) {
    use BinaryOperator::*;
    let local = |x: &E| matches!(x, E::CompoundIdentifier(ids) if ids.len() == 2 && ids[0].value.eq_ignore_ascii_case(alias));
    let safe = match e {
        E::Nested(expr) => return push_filters(expr, alias, filters),
        E::BinaryOp { left, op: And, right } => { push_filters(left, alias, filters); return push_filters(right, alias, filters); }
        E::BinaryOp { left, op: Eq | NotEq | Gt | Lt | GtEq | LtEq, right } => {
            (local(left) && is_safe_push_lit(right)) || (local(right) && is_safe_push_lit(left))
        }
        E::Between { expr, negated: false, low, high } => local(expr) && is_safe_push_lit(low) && is_safe_push_lit(high),
        E::In { expr, negated: false, target: ast::InTarget::List(list), .. } => {
            local(expr) && !list.is_empty() && list.len() <= 256 && list.iter().all(is_safe_push_lit)
        }
        E::IsNull(x) | E::IsNotNull(x) => local(x),
        _ => false,
    };
    if safe { filters.push(crate::parser::format_mysql_node(e)); }
}

struct JoinAggSpec { op: PartialAggOp, arg: Option<Arc<E>>, coll: C }

type JoinGroupBuckets = HashMap<Vec<EqKey>, Vec<(Vec<D>, Vec<AccState>)>>;
/// Streaming grouped aggregation over joined `(left + right)` rows.
struct JoinGroupAgg {
    group_exprs: Vec<E>,
    group_colls: Vec<C>,
    agg_specs: Vec<JoinAggSpec>,
    groups: JoinGroupBuckets,
    group_count: usize,
    post_scope: RowScope,
    proj_exprs: Vec<E>,
    having_expr: Option<E>,
    order_exprs: Vec<E>,
}

pub struct Join {
    keys: [usize; 2], collation: C, outer: bool, slow: bool, scope: RowScope, filter: Option<E>,
    null_right: Row, projection: Projection, grouped: Option<JoinGroupAgg>, out: Vec<Row>, cap: Option<usize>,
    /// When probing left rows in strictly ascending unique PK order matching leading ORDER BY,
    /// stop after finishing the left row that reaches `ordered_cap` emitted output rows.
    ordered_cap: Option<usize>,
    lsn: Lsn, hidden_order: usize, pub(super) budget: CellBudget,
}

impl JoinGroupAgg {
    fn compile(sel: &Select, order: Option<&OrderBy>, scope: &RowScope, project_order: bool) -> DbResult<(Self, Vec<CM>, Vec<C>, usize)> {
        let group_exprs = match &sel.group_by {
            ast::GroupByExpr::Expressions(v, m) if m.is_empty() => v.clone(),
            _ => return Err(unsup("grouped distributed JOIN with GROUP BY modifiers")),
        };
        let group_colls: Vec<C> = group_exprs.iter().map(|e| expr_collation(e, scope)).collect();
        let group_sqls: Vec<String> = group_exprs.iter().map(|e| e.to_string()).collect();
        let group_cols_resolved: Vec<Option<usize>> = group_exprs.iter().map(|e| try_resolve_col(e, scope)).collect();

        let mut agg_specs: Vec<JoinAggSpec> = Vec::new();
        let rewrite_aggs = |expr: &mut E, agg_specs: &mut Vec<JoinAggSpec>| -> DbResult<()> {
            expr_visit_no_subquery_mut(expr, &mut |sub| {
                if let E::Function(f) = sub && f.over.is_none()
                    && crate::expr::is_agg_fn_name(&object_name_last(&f.name).to_ascii_uppercase())
                {
                    let op = dp::parse_agg_op(f).ok_or_else(|| unsup("unsupported JOIN aggregate function"))?;
                    let arg = op.parts().map(|(_, e, _)| parse_single_expr(e)).transpose()?;
                    if arg.as_ref().is_some_and(|a| crate::expr::expr_contains_agg(a)) {
                        return Err(sem("aggregate function calls cannot be nested"));
                    }
                    let pos = if let Some(p) = agg_specs.iter().position(|s| s.op == op) {
                        p
                    } else {
                        let coll = arg.as_ref().map_or(C::Utf8mb4Bin, |e| expr_collation(e, scope));
                        agg_specs.push(JoinAggSpec { op, arg, coll });
                        agg_specs.len() - 1
                    };
                    *sub = E::Identifier(ast::Ident::new(format!("__jagg_{pos}")));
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
                    *sub = E::Identifier(ast::Ident::new(format!("__jgrp_{gi}")));
                    return Ok(false);
                }
                let fs = sub.to_string();
                if let Some(gi) = group_sqls.iter().position(|gs| gs.eq_ignore_ascii_case(&fs)) {
                    *sub = E::Identifier(ast::Ident::new(format!("__jgrp_{gi}")));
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
                SelectItem::UnnamedExpr(e) => (e, None),
                SelectItem::ExprWithAlias { expr: e, alias } => (e, Some(ident_name(alias))),
                _ => return Err(unsup("wildcard in grouped distributed JOIN")),
            };
            let col_name = alias_opt.clone().unwrap_or_else(|| dp::col_id_bare(orig_e).unwrap_or_else(|| orig_e.to_string()));
            cols.push(meta(col_name, "ANY"));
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
        if let Some(ast::OrderByKind::Expressions(keys)) = order.map(|o| &o.kind) {
            for k in keys {
                let mut ke = if let E::Value(v) = &k.expr && let ast::Value::Number(n, _) = &v.value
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
                // Re-apply group rewrite in case an alias expanded into a group reference.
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

        // Verify all identifiers in rewritten SELECT / HAVING / ORDER BY resolve in `post_scope`
        // (rejecting ungrouped/unaggregated columns consistently at plan & execution time).
        let check_post = |expr: &E| -> DbResult<()> {
            let mut bad: Option<DbError> = None;
            let _ = visit_expressions(expr, |sub| {
                match sub {
                    E::Identifier(id) => {
                        if post_scope.resolve(None, &id.value).is_err() {
                            bad = Some(sem(format!("non-aggregated column '{}' must appear in GROUP BY", id.value)));
                            return ControlFlow::Break(());
                        }
                    }
                    E::CompoundIdentifier(ids) => {
                        bad = Some(sem(format!("non-aggregated column '{}' must appear in GROUP BY", E::CompoundIdentifier(ids.clone()))));
                        return ControlFlow::Break(());
                    }
                    _ => {}
                }
                ControlFlow::Continue(())
            });
            if let Some(e) = bad { Err(e) } else { Ok(()) }
        };
        for pe in &proj_exprs { check_post(pe)?; }
        if let Some(ref he) = having_expr { check_post(he)?; }
        for oe in &order_exprs { check_post(oe)?; }

        let mut colls: Vec<C> = proj_exprs.iter().map(|e| expr_collation(e, &post_scope)).collect();
        let mut hidden_order = 0usize;
        if project_order && !order_exprs.is_empty() {
            for (ki, oe) in order_exprs.iter().enumerate() {
                cols.push(meta(format!("__ord_{ki}"), "ANY"));
                colls.push(expr_collation(oe, &post_scope));
            }
            hidden_order = order_exprs.len();
        } else {
            order_exprs.clear();
        }

        Ok((
            Self {
                group_exprs, group_colls, agg_specs, groups: HashMap::new(), group_count: 0,
                post_scope, proj_exprs, having_expr, order_exprs,
            },
            cols,
            colls,
            hidden_order,
        ))
    }
}

pub struct JoinIndex<'a> { rows: &'a [Row], index: HashMap<EqKey, Vec<usize>>, slow: bool, has_enum: bool, has_bytes: bool, index_bytes: u64 }

impl Join {
    /// Validate grouped/aggregated JOIN query semantics at plan time so `EXPLAIN DISTRIBUTED`
    /// and execution never disagree on supported operators.
    pub fn validate_agg_query(
        sel: &Select, order: Option<&OrderBy>, left: &Schema, right: Option<&Schema>, la: &str, ra: &str,
    ) -> DbResult<()> {
        let mut scope = table_scope(left, Some(la));
        if let Some(rs) = right {
            let base = scope.bindings.len();
            scope.bindings.extend(table_scope(rs, Some(ra)).bindings.into_iter().enumerate().map(|(k, mut b)| {
                b.index = base + k;
                b
            }));
        } else {
            // Unpartitioned right table: skip column-existence validation at plan time, but still
            // verify GROUP BY modifiers & aggregate functions are supported.
            if !matches!(&sel.group_by, ast::GroupByExpr::Expressions(_, m) if m.is_empty()) {
                return Err(unsup("grouped distributed JOIN with GROUP BY modifiers"));
            }
            let mut bad: Option<DbError> = None;
            let _ = visit_expressions(sel, |sub| {
                if let E::Function(f) = sub && f.over.is_none()
                    && crate::expr::is_agg_fn_name(&object_name_last(&f.name).to_ascii_uppercase())
                    && dp::parse_agg_op(f).is_none()
                {
                    bad = Some(unsup("unsupported JOIN aggregate function"));
                    return ControlFlow::Break(());
                }
                ControlFlow::Continue(())
            });
            return bad.map_or(Ok(()), Err);
        }
        let _ = JoinGroupAgg::compile(sel, order, &scope, false)?;
        Ok(())
    }
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        left: &Schema, right: Option<&Schema>, la: &str, lc: &[CM], l_ki: usize,
        ra: &str, rc: &[CM], r_ki: usize, is_left: bool, sql: &str, params: &[D], lsn: Lsn, project_order: bool,
    ) -> DbResult<Self> {
        let (mut scope, mut slow, mut bytes, mut has_enum, mut collation) = (RowScope::default(), false, false, false, C::Utf8mb4Bin);
        for (side, (s, alias, cols, idx)) in [(Some(left), la, lc, l_ki), (right, ra, rc, r_ki)].into_iter().enumerate() {
            if idx >= cols.len() { return Err(sem("invalid JOIN key")); }
            for (i, c) in cols.iter().enumerate() {
                let col = s.and_then(|s| s.column_index(&c.name).and_then(|k| s.columns.get(k))); let cc = col.map_or(C::Utf8mb4Bin, |c| c.collation);
                if i == idx && let Some(col) = col {
                    collation = if side == 0 { cc } else { combine_collation(collation, cc) }; slow |= matches!(col.data_type, DT::Json);
                    bytes |= matches!(col.data_type, DT::Blob); has_enum |= matches!(col.data_type, DT::Enum(_));
                }
                scope.bindings.push(ColumnBinding { table_alias: Some(alias.into()), col_name: c.name.clone(), index: scope.bindings.len(), collation: cc });
            }
        }
        let (sel, order, (limit, offset)) = parse_select(sql, params)?;
        let (li, ri): (Vec<_>, Vec<_>) = ((0..lc.len()).collect(), (lc.len()..lc.len() + rc.len()).collect());
        let (mut projection, grouped, mut hidden_order) = if dp::query_has_agg(&sel) {
            let (grp, cols, colls, h_ord) = JoinGroupAgg::compile(&sel, order.as_ref(), &scope, project_order)?;
            (Projection { cols, colls, steps: Vec::new() }, Some(grp), h_ord)
        } else {
            (Projection::compile(&[(la, lc, &li), (ra, rc, &ri)], &sel, &scope)?, None, 0usize)
        };
        if project_order && grouped.is_none() && let Some(ast::OrderByKind::Expressions(keys)) = order.as_ref().map(|o| &o.kind) {
            let orig_vis = projection.steps.len(); for (ki, k) in keys.iter().enumerate() {
                let (step, coll) = if let E::Value(v) = &k.expr && let ast::Value::Number(n, _) = &v.value && let Ok(pos) = n.parse::<usize>() {
                    let Some(pi) = pos.checked_sub(1).filter(|&i| i < orig_vis) else { return Err(sem(format!("ORDER BY ordinal {pos} out of range"))); };
                    let st = match &projection.steps[pi] {
                        ProjectionStep::Column(c) => ProjectionStep::Column(*c),
                        ProjectionStep::Compiled(ce) => ProjectionStep::Compiled(ce.clone()),
                        ProjectionStep::Expr(e) => ProjectionStep::Expr(e.clone()),
                    };
                    (st, projection.colls[pi])
                } else {
                    let mut ke = k.expr.clone(); let is_bare = matches!(&ke, E::Identifier(_)); expr_visit_no_subquery_mut(&mut ke, &mut |sub| {
                        if let E::Identifier(id) = sub && (is_bare || matches!(scope.resolve(None, &id.value), Err(DbError::ColumnNotFound(_)))) {
                            let mut matched = None; for p in &sel.projection {
                                if let SelectItem::ExprWithAlias { expr, alias: a } = p && a.value.eq_ignore_ascii_case(&id.value) {
                                    if matched.is_some() { return Err(sem(format!("column '{}' in ORDER BY is ambiguous", id.value))); }
                                    matched = Some(expr);
                                }
                            }
                            if let Some(expr) = matched { *sub = expr.clone(); return Ok(false); }
                        }
                        Ok(true)
                    })?; let c = expr_collation(&ke, &scope);
                    let st = if let Some(ci) = try_resolve_col(&ke, &scope) {
                        ProjectionStep::Column(ci)
                    } else if let Some(ce) = CompiledExpr::try_compile(&ke, &scope) {
                        ProjectionStep::Compiled(ce)
                    } else {
                        ProjectionStep::Expr(Box::new(ke))
                    };
                    (st, c)
                }; projection.cols.push(meta(format!("__ord_{ki}"), "ANY")); projection.colls.push(coll); projection.steps.push(step);
            }
            hidden_order = keys.len();
        }
        let cap = (order.is_none() && sel.distinct.is_none() && grouped.is_none()).then(|| limit.map(|k| k.saturating_add(offset))).flatten(); Ok(Self {
            keys: [l_ki, r_ki], collation, outer: is_left,
            slow: slow || (bytes && (collation.normalizes_keys() || has_enum || right.is_none())) || (has_enum && right.is_none()),
            scope, filter: sel.selection, null_right: vec![D::Null; rc.len()], projection, grouped, out: Vec::new(), cap, ordered_cap: None, lsn, hidden_order, budget: CellBudget::new(),
        })
    }
    pub fn hidden_order_cols(&self) -> usize { self.hidden_order }
    pub fn check_deadline(&self) -> DbResult<()> { self.budget.check_deadline() }
    pub fn set_ordered_cap(&mut self, cap: usize) {
        if self.grouped.is_none() { self.ordered_cap = Some(cap); }
    }
    pub fn done(&self) -> bool {
        self.cap.is_some_and(|k| self.out.len() >= k)
            || self.ordered_cap.is_some_and(|k| self.out.len() >= k)
    }
    pub fn partition_hash(&self, row: &Row, right: bool) -> DbResult<u64> {
        let key = row.get(self.keys[right as usize]).ok_or_else(|| DbError::Corruption("short JOIN row".into()))?; if self.slow { return Ok(0); }
        let mut h = DefaultHasher::new(); EqKey::from_datum(key, self.collation).hash(&mut h); Ok(h.finish())
    }
    pub fn build<'a>(&self, rows: &'a [Row]) -> DbResult<JoinIndex<'a>> {
        let (mut index, mut temp, mut has_enum, mut has_bytes, mut has_json) = (HashMap::<EqKey, Vec<usize>>::new(), CellBudget::new(), false, false, false);
        for r in rows {
            match r.get(self.keys[1]) { Some(D::Enum(..)) => has_enum = true, Some(D::Bytes(_)) => has_bytes = true, Some(D::Jsonb(_)) => has_json = true, _ => {} }
        }
        let slow = self.slow || has_json || (self.collation.normalizes_keys() && has_bytes) || (has_bytes && has_enum); if !slow {
            for (i, row) in rows.iter().enumerate() {
                self.budget.tick(i)?; if let Some(k) = row.get(self.keys[1]).filter(|d| !d.is_null()) {
                    let ek = EqKey::from_datum(k, self.collation);
                    temp.charge_mem(if index.contains_key(&ek) { 8 } else { approx_row_bytes(std::slice::from_ref(k)) + 48 })?;
                    index.entry(ek).or_default().push(i);
                }
            }
        }
        Ok(JoinIndex { rows, index, slow, has_enum, has_bytes, index_bytes: temp.mem })
    }
    pub fn probe(&mut self, build: &JoinIndex<'_>, rows: &[Row]) -> DbResult<()> {
        self.budget.charge_mem(build.index_bytes)?;
        let res = (|| -> DbResult<()> {
            for (i, left) in rows.iter().enumerate() {
                if self.done() { break; }
                self.budget.tick(i)?; let mut any = false; if let Some(k) = left.get(self.keys[0]).filter(|v| !v.is_null()) {
                    if build.slow || matches!(k, D::Jsonb(_)) || (self.collation.normalizes_keys() && matches!(k, D::Bytes(_))) || (build.has_enum && matches!(k, D::Bytes(_))) || (build.has_bytes && matches!(k, D::Enum(..))) {
                        for (j, right) in build.rows.iter().enumerate() {
                            self.budget.tick(j)?;
                            if right.get(self.keys[1]).is_some_and(|r| !r.is_null() && cmp_datum_collation(k, r, self.collation) == Ordering::Equal) {
                                any = true; self.emit(left, Some(right))?;
                                if self.cap.is_some_and(|k| self.out.len() >= k) { break; }
                            }
                        }
                    } else if let Some(ids) = build.index.get(&EqKey::from_datum(k, self.collation)) {
                        any = true; for (j, &id) in ids.iter().enumerate() {
                            self.budget.tick(j)?; self.emit(left, Some(&build.rows[id]))?;
                            if self.cap.is_some_and(|k| self.out.len() >= k) { break; }
                        }
                    }
                }
                if !any && self.outer { self.emit(left, None)?; }
            }
            Ok(())
        })();
        self.budget.release_mem(build.index_bytes);
        res
    }
    fn emit(&mut self, left: &Row, right: Option<&Row>) -> DbResult<()> {
        let row = [left.as_slice(), right.unwrap_or(&self.null_right).as_slice()].concat();
        if let Some(pred) = &self.filter && !eval_predicate(pred, &row, &self.scope)? { return Ok(()); }
        if let Some(grp) = &mut self.grouped {
            let mut gvals = Vec::with_capacity(grp.group_exprs.len());
            let mut key = Vec::with_capacity(grp.group_exprs.len());
            for (ge, &gc) in grp.group_exprs.iter().zip(&grp.group_colls) {
                let v = eval_expr(ge, &row, &self.scope)?;
                key.push(EqKey::from_datum(&v, gc));
                gvals.push(v);
            }
            let bucket = grp.groups.entry(key).or_default();
            let pos = bucket.iter().position(|(ex, _)| {
                ex.len() == gvals.len()
                    && ex.iter().zip(&gvals).zip(&grp.group_colls).all(|((a, b), &c)| {
                        (a.is_null() && b.is_null()) || (!a.is_null() && !b.is_null() && cmp_datum_collation(a, b, c) == Ordering::Equal)
                    })
            });
            let accs = if let Some(p) = pos {
                &mut bucket[p].1
            } else {
                if grp.group_count >= MAX_DIST_CELL_ROWS {
                    return Err(DbError::QueryLimitExceeded(format!("distributed JOIN group limit exceeded ({MAX_DIST_CELL_ROWS})")));
                }
                self.budget.charge_mem(approx_row_bytes(&gvals) + 64 + grp.agg_specs.len() as u64 * 48)?;
                grp.group_count += 1;
                let init: Vec<AccState> = grp.agg_specs.iter().map(|s| AccState::empty_for(&s.op)).collect();
                bucket.push((gvals, init));
                &mut bucket.last_mut().unwrap().1
            };
            for (st, spec) in accs.iter_mut().zip(&grp.agg_specs) {
                let v = match &spec.arg { Some(expr) => eval_expr(expr, &row, &self.scope)?, None => D::Int64(1) };
                st.feed(&v, spec.coll, &mut self.budget)?;
            }
        } else {
            let projected = self.projection.eval(&row, &self.scope)?; self.budget.charge_row(&projected)?; self.out.push(projected);
        }
        Ok(())
    }
    pub fn finish(mut self) -> DbResult<(ExecOut, Vec<C>)> {
        let mut out = self.out;
        if let Some(grp) = self.grouped {
            let mut entries: Vec<(Vec<D>, Vec<AccState>)> = Vec::with_capacity(grp.group_count.max(1));
            for (_, bucket) in grp.groups { entries.extend(bucket); }
            if entries.is_empty() && grp.group_exprs.is_empty() {
                entries.push((Vec::new(), grp.agg_specs.iter().map(|s| AccState::empty_for(&s.op)).collect()));
            }
            for (ri, (mut post_row, accs)) in entries.into_iter().enumerate() {
                self.budget.tick(ri)?;
                for (st, spec) in accs.into_iter().zip(&grp.agg_specs) {
                    post_row.push(st.finalize(&spec.op, spec.coll));
                }
                if let Some(ref he) = grp.having_expr && !eval_predicate(he, &post_row, &grp.post_scope)? { continue; }
                let mut row_out = Vec::with_capacity(grp.proj_exprs.len() + grp.order_exprs.len());
                for pe in &grp.proj_exprs { row_out.push(eval_expr(pe, &post_row, &grp.post_scope)?); }
                for oe in &grp.order_exprs { row_out.push(eval_expr(oe, &post_row, &grp.post_scope)?); }
                self.budget.charge_row(&row_out)?;
                out.push(row_out);
            }
        }
        Ok((rows_out(self.projection.cols, out, self.lsn), self.projection.colls))
    }
}
