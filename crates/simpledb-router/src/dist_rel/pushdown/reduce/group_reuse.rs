//! General shared scan & aggregate reuse (CSE):
//! 1. Grouped `IN`-subquery aggregate reuse (`carry_in_aggs`, subsuming legacy Q18 `carry_sum`):
//!    carries multiple decomposable aggregates (`SUM`, `COUNT`, `MIN`, `MAX`) on `detail`
//!    through a grouped `IN` subquery across arbitrary PK-unique outer join trees.
//! 2. Shared base-table scalar-group reuse (`reuse_map` / `reuse_groups`, subsuming legacy
//!    Q17 `reuse_groups`): computes decorrelated scalar aggregates directly from already-
//!    materialized `left` rows at arbitrary join depth when PK-uniqueness and complete-group
//!    preservation are proven.
use super::*;
use simpledb_sql::dist_cell::join::JoinScan;
use std::collections::HashSet;

fn strip_nested(mut e: &Expr) -> &Expr {
    while let Expr::Nested(inner) = e {
        e = inner;
    }
    e
}

/// Parse a non-distinct decomposable aggregate (`COUNT(*)`, `COUNT(e)`, `SUM(e)`, `MIN(e)`, `MAX(e)`)
/// returning `(inner_fn_name, outer_fn_name, optional_arg_expr)`.
fn parse_decomposable_agg(f: &sqlparser::ast::Function) -> Option<(&'static str, &'static str, Option<&Expr>)> {
    if f.over.is_some() || f.filter.is_some() || !f.within_group.is_empty() {
        return None;
    }
    let name = ex::object_name_last(&f.name).to_ascii_uppercase();
    let sqlparser::ast::FunctionArguments::List(list) = &f.args else {
        return None;
    };
    if !list.clauses.is_empty()
        || matches!(
            list.duplicate_treatment,
            Some(sqlparser::ast::DuplicateTreatment::Distinct)
        )
    {
        return None;
    }
    let [arg] = list.args.as_slice() else {
        return None;
    };
    use sqlparser::ast::{FunctionArg, FunctionArgExpr};
    match (name.as_str(), arg) {
        ("COUNT", FunctionArg::Unnamed(FunctionArgExpr::Wildcard)) => Some(("COUNT", "MAX", None)),
        ("COUNT", FunctionArg::Unnamed(FunctionArgExpr::Expr(e))) => Some(("COUNT", "MAX", Some(e))),
        ("SUM", FunctionArg::Unnamed(FunctionArgExpr::Expr(e))) => Some(("SUM", "SUM", Some(e))),
        ("MIN", FunctionArg::Unnamed(FunctionArgExpr::Expr(e))) => Some(("MIN", "MIN", Some(e))),
        ("MAX", FunctionArg::Unnamed(FunctionArgExpr::Expr(e))) => Some(("MAX", "MAX", Some(e))),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// 1. General Grouped `IN`-Subquery Aggregate Reuse (subsumes Q18 `carry_sum`)
// ---------------------------------------------------------------------------

struct FlattenedInNode<'a> {
    node: &'a RelPlan,
    /// Unwrapped leaf when this node is either `Leaf` or `SemiAntiJoin(InSubquery, Leaf)`.
    leaf: LeafRef<'a>,
    /// Optional non-negated `IN` subquery attached directly to this node.
    in_sub: Option<(&'a RelPlan, &'a str)>,
    /// Original unwrapped `RelPlan::Leaf` node.
    leaf_plan: &'a RelPlan,
}

fn flatten_inner_with_in<'a>(
    p: &'a RelPlan,
    nodes: &mut Vec<FlattenedInNode<'a>>,
    edges: &mut Vec<(usize, String, usize, String)>,
    outer_ins: &mut Vec<(&'a RelPlan, &'a str)>,
) -> Option<Vec<usize>> {
    if let Some((outer, agg, member)) = in_filter(p) {
        if let Some(leaf) = extract_leaf(outer) {
            let id = nodes.len();
            nodes.push(FlattenedInNode {
                node: p,
                leaf,
                in_sub: Some((agg, member)),
                leaf_plan: outer,
            });
            return Some(vec![id]);
        }
        // `IN` wraps a deeper inner-join subtree: record it and keep flattening `outer`.
        outer_ins.push((agg, member));
        return flatten_inner_with_in(outer, nodes, edges, outer_ins);
    }
    if let Some((l, r, pairs)) = inner(p) {
        let l_ids = flatten_inner_with_in(l, nodes, edges, outer_ins)?;
        let r_ids = flatten_inner_with_in(r, nodes, edges, outer_ins)?;
        for (lsql, rsql) in pairs {
            let li = l_ids
                .iter()
                .copied()
                .find(|&id| col(lsql, nodes[id].leaf.cols).is_some())?;
            let ri = r_ids
                .iter()
                .copied()
                .find(|&id| col(rsql, nodes[id].leaf.cols).is_some())?;
            edges.push((li, lsql.clone(), ri, rsql.clone()));
        }
        let mut all = l_ids;
        all.extend(r_ids);
        return Some(all);
    }
    let leaf = extract_leaf(p)?;
    let id = nodes.len();
    nodes.push(FlattenedInNode {
        node: p,
        leaf,
        in_sub: None,
        leaf_plan: p,
    });
    Some(vec![id])
}

/// Extend a `RelPlan::Leaf` node's `JoinScan` and `out_cols` with any extra physical columns
/// needed by carried aggregates.
fn extend_leaf_scan(leaf_plan: &RelPlan, leaf: &LeafRef<'_>, extra_phys: &[usize]) -> Option<RelPlan> {
    let RelPlan::Leaf {
        plan,
        scan: Some(scan),
        out_cols: Some(_),
    } = leaf_plan
    else {
        return None;
    };
    let mut cols: Vec<usize> = scan.columns().to_vec();
    for &ci in extra_phys {
        if !cols.contains(&ci) {
            cols.push(ci);
        }
    }
    cols.sort_unstable();
    cols.dedup();
    let new_scan = JoinScan::from_parts(scan.alias().to_owned(), cols.clone(), scan.filters().to_vec());
    let new_out_cols: Vec<RelCol> = cols
        .iter()
        .map(|&ci| {
            let c = leaf.meta.schema.columns.get(ci)?;
            Some(RelCol {
                alias: Some(scan.alias().to_owned()),
                name: c.name.clone(),
                data_type: c.data_type.clone(),
                collation: c.collation,
            })
        })
        .collect::<Option<_>>()?;
    Some(RelPlan::Leaf {
        plan: plan.clone(),
        scan: Some(new_scan),
        out_cols: Some(new_out_cols),
    })
}

/// Rewrite an expression touching only `detail` columns into an expression over `source`'s alias,
/// collecting every physical column index needed on `source`.
fn rewrite_detail_expr_to_source(
    expr: &Expr,
    detail: &LeafRef<'_>,
    source: &LeafRef<'_>,
    needed_phys: &mut Vec<usize>,
) -> Option<Expr> {
    if !ex::is_deterministic_expr(expr) {
        return None;
    }
    let detail_scope = scope_of(detail.cols);
    let mut cloned = expr.clone();
    let mut ok = true;
    let _ = sqlparser::ast::visit_expressions_mut(&mut cloned, |sub| {
        if matches!(sub, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) {
            let Some(ci) = ex::try_resolve_col(&*sub, &detail_scope) else {
                ok = false;
                return ControlFlow::Break(());
            };
            let Some(&phys) = detail.scan.columns().get(ci) else {
                ok = false;
                return ControlFlow::Break(());
            };
            if !needed_phys.contains(&phys) {
                needed_phys.push(phys);
            }
            let Some(col_def) = source.meta.schema.columns.get(phys) else {
                ok = false;
                return ControlFlow::Break(());
            };
            *sub = Expr::CompoundIdentifier(vec![
                Ident::new(source.scan.alias()),
                Ident::new(&col_def.name),
            ]);
        } else if let Expr::Function(f) = &*sub
            && ex::is_agg_fn_name(&ex::object_name_last(&f.name).to_ascii_uppercase())
        {
            ok = false;
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    });
    ok.then_some(cloned)
}

#[derive(Clone)]
struct CarriedAgg {
    inner_expr: Expr,
    synth_name: String,
}

fn fresh_reuse_prefix(nodes: &[FlattenedInNode<'_>]) -> String {
    let mut pfx = "__r_".to_owned();
    let mut n = 0usize;
    while nodes.iter().any(|nd| {
        nd.leaf
            .cols
            .iter()
            .any(|c| c.name.to_ascii_lowercase().starts_with(&pfx))
    }) {
        n += 1;
        pfx = format!("__r{n}_");
    }
    pfx
}

/// Rewrite any outer expression: decomposable aggregates over `detail` (plus `COUNT(*)`)
/// are registered into `carried` and replaced by `SUM/MAX/MIN(detail_alias.__r_k)`.
/// Rejects bare `detail` refs outside aggregates or aggregates on non-`detail` columns.
#[allow(clippy::too_many_arguments)]
fn rewrite_outer_agg_expr(
    e: &mut Expr,
    detail: &LeafRef<'_>,
    source: &LeafRef<'_>,
    pfx: &str,
    carried: &mut Vec<CarriedAgg>,
    needed_phys: &mut Vec<usize>,
) -> Option<()> {
    let mut failed = false;
    #[allow(clippy::too_many_arguments)]
    fn walk(
        e: &mut Expr,
        detail: &LeafRef<'_>,
        source: &LeafRef<'_>,
        pfx: &str,
        carried: &mut Vec<CarriedAgg>,
        needed_phys: &mut Vec<usize>,
        failed: &mut bool,
    ) {
        if *failed {
            return;
        }
        match e {
            Expr::Function(f) => {
                let fn_upper = ex::object_name_last(&f.name).to_ascii_uppercase();
                if ex::is_agg_fn_name(&fn_upper) {
                    let Some((inner_fn, outer_fn, arg_opt)) = parse_decomposable_agg(f) else {
                        *failed = true;
                        return;
                    };
                    let inner_agg_expr = if let Some(arg_e) = arg_opt {
                        if !touches(arg_e, detail.cols) {
                            *failed = true;
                            return;
                        }
                        let Some(rewritten_arg) =
                            rewrite_detail_expr_to_source(arg_e, detail, source, needed_phys)
                        else {
                            *failed = true;
                            return;
                        };
                        let Ok(parsed) =
                            parse_single_expr(&format!("{inner_fn}({})", sql(&rewritten_arg)))
                        else {
                            *failed = true;
                            return;
                        };
                        (*parsed).clone()
                    } else {
                        let Ok(parsed) = parse_single_expr("COUNT(*)") else {
                            *failed = true;
                            return;
                        };
                        (*parsed).clone()
                    };
                    let key_sql = sql(&inner_agg_expr);
                    let synth_name = if let Some(existing) =
                        carried.iter().find(|c| sql(&c.inner_expr) == key_sql)
                    {
                        existing.synth_name.clone()
                    } else {
                        let name = format!("{pfx}{}", carried.len());
                        carried.push(CarriedAgg {
                            inner_expr: inner_agg_expr,
                            synth_name: name.clone(),
                        });
                        name
                    };
                    let Ok(repl) = parse_single_expr(&format!(
                        "{outer_fn}(`{}`.`{synth_name}`)",
                        detail.scan.alias().replace('`', "``")
                    )) else {
                        *failed = true;
                        return;
                    };
                    *e = (*repl).clone();
                    return;
                }
                if f.over.is_some() || f.filter.is_some() {
                    *failed = true;
                    return;
                }
                let sqlparser::ast::FunctionArguments::List(l) = &mut f.args else {
                    *failed = true;
                    return;
                };
                for arg in &mut l.args {
                    if let sqlparser::ast::FunctionArg::Unnamed(
                        sqlparser::ast::FunctionArgExpr::Expr(ae),
                    ) = arg
                    {
                        walk(ae, detail, source, pfx, carried, needed_phys, failed);
                    } else {
                        *failed = true;
                        return;
                    }
                }
            }
            Expr::Identifier(_) | Expr::CompoundIdentifier(_) => {
                if touches(&*e, detail.cols) {
                    *failed = true;
                }
            }
            Expr::Nested(i)
            | Expr::UnaryOp { expr: i, .. }
            | Expr::Cast { expr: i, .. }
            | Expr::Collate { expr: i, .. }
            | Expr::IsNull(i)
            | Expr::IsNotNull(i)
            | Expr::Floor { expr: i, .. }
            | Expr::Ceil { expr: i, .. } => {
                walk(i, detail, source, pfx, carried, needed_phys, failed);
            }
            Expr::BinaryOp { left, right, .. } => {
                walk(left, detail, source, pfx, carried, needed_phys, failed);
                walk(right, detail, source, pfx, carried, needed_phys, failed);
            }
            Expr::Case {
                operand,
                conditions,
                else_result,
                ..
            } => {
                if let Some(o) = operand.as_deref_mut() {
                    walk(o, detail, source, pfx, carried, needed_phys, failed);
                }
                for cw in conditions.iter_mut() {
                    walk(&mut cw.condition, detail, source, pfx, carried, needed_phys, failed);
                    walk(&mut cw.result, detail, source, pfx, carried, needed_phys, failed);
                }
                if let Some(er) = else_result.as_deref_mut() {
                    walk(er, detail, source, pfx, carried, needed_phys, failed);
                }
            }
            Expr::Value(_) | Expr::TypedString(_) => {}
            _ => {
                if touches(&*e, detail.cols) {
                    *failed = true;
                }
            }
        }
    }
    walk(e, detail, source, pfx, carried, needed_phys, &mut failed);
    (!failed).then_some(())
}

/// General Grouped `IN`-Subquery Aggregate Reuse across arbitrary PK-unique outer join trees.
pub(super) fn carry_in_aggs(ctx: &BatchContext<'_>, p: &RelPlan, q: &Query) -> Option<Rewrite> {
    carry_in_aggs_with_qos(&ctx.budget.qos, p, q)
}

#[cfg(test)]
pub(super) fn debug_carry_in_aggs(
    p: &RelPlan,
    q: &Query,
    qos: &simpledb_sql::QueryQos,
) -> Option<(RelPlan, Option<String>)> {
    let rw = carry_in_aggs_with_qos(qos, p, q)?;
    Some((rw.input, rw.query_sql))
}

fn carry_in_aggs_with_qos(
    qos: &simpledb_sql::QueryQos,
    p: &RelPlan,
    q: &Query,
) -> Option<Rewrite> {
    let mut nodes: Vec<FlattenedInNode<'_>> = Vec::new();
    let mut edges: Vec<(usize, String, usize, String)> = Vec::new();
    let mut outer_ins: Vec<(&RelPlan, &str)> = Vec::new();
    flatten_inner_with_in(p, &mut nodes, &mut edges, &mut outer_ins)?;
    if nodes.len() < 2 || !nodes.iter().all(|nd| deterministic(&nd.leaf)) {
        return None;
    }

    // Collect candidate `(parent_idx, agg_plan, member_sql, is_outer_in_idx)`.
    let mut in_candidates: Vec<(usize, &RelPlan, &str, Option<usize>)> = Vec::new();
    for (idx, nd) in nodes.iter().enumerate() {
        if let Some((agg, member)) = nd.in_sub {
            in_candidates.push((idx, agg, member, None));
        }
    }
    for (oi, &(agg, member)) in outer_ins.iter().enumerate() {
        if let Some(idx) = nodes
            .iter()
            .position(|nd| pk(member, &nd.leaf).is_some())
        {
            in_candidates.push((idx, agg, member, Some(oi)));
        }
    }
    if in_candidates.is_empty() {
        return None;
    }

    let outer_sel = select(q)?;
    let outer_groups = groups(outer_sel)?;
    if outer_groups.is_empty() || outer_sel.selection.is_some() {
        return None;
    }

    for (parent_idx, agg_plan, member_sql, used_outer_in) in in_candidates {
        let parent = &nodes[parent_idx].leaf;
        if pk(member_sql, parent).is_none() {
            continue;
        }
        let Some((source_plan, mut aq)) = projection(agg_plan) else {
            continue;
        };
        let Some(source) = extract_leaf(source_plan) else {
            continue;
        };
        if !deterministic(&source) {
            continue;
        }
        let SetExpr::Select(s) = aq.body.as_mut() else {
            continue;
        };
        if s.having.is_none() {
            continue;
        }
        let Some([key]) = groups(s) else {
            continue;
        };
        let [projected_key] = s.projection.as_slice() else {
            continue;
        };
        if item(projected_key) != Some(key) {
            continue;
        }
        let Some(src_fk_phys) = signed(&sql(key), &source) else {
            continue;
        };

        // Find a `detail` leaf matching `source` connected ONLY to `parent_idx` on `parent.pk = detail.fk`.
        let Some((detail_idx, parent_key_sql, detail_fk_sql)) =
            nodes.iter().enumerate().find_map(|(di, nd)| {
                if di == parent_idx || nd.in_sub.is_some() || !same_table(&nd.leaf, &source) {
                    return None;
                }
                let touching: Vec<_> = edges
                    .iter()
                    .filter(|(u, _, v, _)| *u == di || *v == di)
                    .collect();
                let [(u, u_sql, v, v_sql)] = touching.as_slice() else {
                    return None;
                };
                let (p_sql, f_sql) = if *u == parent_idx && *v == di {
                    (u_sql.as_str(), v_sql.as_str())
                } else if *v == parent_idx && *u == di {
                    (v_sql.as_str(), u_sql.as_str())
                } else {
                    return None;
                };
                pk(p_sql, parent)?;
                if signed(f_sql, &nd.leaf)? != src_fk_phys {
                    return None;
                }
                Some((di, p_sql.to_owned(), f_sql.to_owned()))
            })
        else {
            continue;
        };

        let detail = &nodes[detail_idx].leaf;
        // Require compatible (identical normalized deterministic) filters on `detail` and `source`.
        let (Some(df), Some(sf)) = (
            normalized_filter_conjuncts(detail),
            normalized_filter_conjuncts(&source),
        ) else {
            continue;
        };
        if df != sf {
            continue;
        }

        // Outer GROUP BY must include `parent.pk` and must not touch `detail`.
        if outer_groups.iter().any(|e| touches(e, detail.cols))
            || !outer_groups.iter().any(|e| pk(&sql(e), parent).is_some())
        {
            continue;
        }

        // Reject if any unrelated peeled `outer_ins` predicate cannot be parsed or touches `detail`
        // (collapsing `detail` to `[fk, __r_k]` drops non-key columns and would alter pre-agg filtering).
        if outer_ins.iter().enumerate().any(|(oi, &(_, other_member))| {
            used_outer_in != Some(oi)
                && parse_single_expr(other_member)
                    .map_or(true, |e| touches(e.as_ref(), detail.cols))
        }) {
            continue;
        }

        // Prove `parent.pk` is unique across all non-`detail` outer tables via PK-uniqueness induction,
        // requiring strict exact-domain equality on every PK-binding edge.
        let other_indices: Vec<usize> = (0..nodes.len())
            .filter(|&i| i != parent_idx && i != detail_idx)
            .collect();
        let mut unique_order = vec![parent_idx];
        let mut attach_edges: Vec<(usize, Vec<Pair>)> = Vec::new();
        let mut all_unique = true;
        while unique_order.len() < 1 + other_indices.len() {
            let mut found = None;
            for &cand in &other_indices {
                if unique_order.contains(&cand) {
                    continue;
                }
                let cl = &nodes[cand].leaf;
                if !has_global_pk(cl) {
                    continue;
                }
                let mut pairs = Vec::new();
                let mut bound_cand_phys = Vec::new();
                for (u, u_sql, v, v_sql) in &edges {
                    if unique_order.contains(u) && *v == cand {
                        pairs.push((u_sql.clone(), v_sql.clone()));
                        if let Some(uci) = col(u_sql, nodes[*u].leaf.cols)
                            && let Some(vci) = col(v_sql, cl.cols)
                            && exact_eq_domain_compatible(&nodes[*u].leaf.cols[uci], &cl.cols[vci])
                        {
                            bound_cand_phys.push(cl.scan.columns()[vci]);
                        }
                    } else if unique_order.contains(v) && *u == cand {
                        pairs.push((v_sql.clone(), u_sql.clone()));
                        if let Some(uci) = col(u_sql, cl.cols)
                            && let Some(vci) = col(v_sql, nodes[*v].leaf.cols)
                            && exact_eq_domain_compatible(&cl.cols[uci], &nodes[*v].leaf.cols[vci])
                        {
                            bound_cand_phys.push(cl.scan.columns()[uci]);
                        }
                    }
                }
                let pk_indices = cl.meta.schema.pk_col_indices();
                if !pairs.is_empty() && pk_indices.iter().all(|p| bound_cand_phys.contains(p)) {
                    found = Some((cand, pairs));
                    break;
                }
            }
            if let Some((cand, pairs)) = found {
                unique_order.push(cand);
                attach_edges.push((cand, pairs));
            } else {
                all_unique = false;
                break;
            }
        }
        if !all_unique {
            continue;
        }

        // Rewrite the outer query, collecting all carried decomposable aggregates on `detail`.
        let pfx = fresh_reuse_prefix(&nodes);
        let mut carried: Vec<CarriedAgg> = Vec::new();
        let mut needed_phys: Vec<usize> = Vec::new();
        let mut rewritten_q = q.clone();
        let SetExpr::Select(rewritten_sel) = rewritten_q.body.as_mut() else {
            continue;
        };
        let mut explicit_aliases: HashSet<String> = HashSet::new();
        let mut rewrite_ok = true;
        for it in &mut rewritten_sel.projection {
            match it {
                SelectItem::UnnamedExpr(e) => {
                    let orig_sql = sql(e);
                    let orig_label = match strip_nested(e) {
                        Expr::Identifier(id) => id.value.clone(),
                        Expr::CompoundIdentifier(ids) => {
                            ids.last().map_or_else(|| orig_sql.clone(), |i| i.value.clone())
                        }
                        _ => orig_sql.clone(),
                    };
                    if rewrite_outer_agg_expr(e, detail, &source, &pfx, &mut carried, &mut needed_phys)
                        .is_none()
                    {
                        rewrite_ok = false;
                        break;
                    }
                    if sql(e) != orig_sql {
                        *it = SelectItem::ExprWithAlias {
                            expr: e.clone(),
                            alias: Ident::with_quote('`', orig_label),
                        };
                    }
                }
                SelectItem::ExprWithAlias { expr, alias } => {
                    explicit_aliases.insert(alias.value.to_ascii_lowercase());
                    if rewrite_outer_agg_expr(
                        expr,
                        detail,
                        &source,
                        &pfx,
                        &mut carried,
                        &mut needed_phys,
                    )
                    .is_none()
                    {
                        rewrite_ok = false;
                        break;
                    }
                }
                _ => {
                    rewrite_ok = false;
                    break;
                }
            }
        }
        if !rewrite_ok || carried.is_empty() {
            continue;
        }
        if let Some(ref mut h) = rewritten_sel.having
            && rewrite_outer_agg_expr(h, detail, &source, &pfx, &mut carried, &mut needed_phys)
                .is_none()
        {
            continue;
        }
        if let Some(ref mut ob) = rewritten_q.order_by {
            let sqlparser::ast::OrderByKind::Expressions(es) = &mut ob.kind else {
                continue;
            };
            let mut ob_ok = true;
            for o in es {
                if let Expr::Identifier(id) = strip_nested(&o.expr)
                    && explicit_aliases.contains(&id.value.to_ascii_lowercase())
                {
                    continue;
                }
                if rewrite_outer_agg_expr(
                    &mut o.expr,
                    detail,
                    &source,
                    &pfx,
                    &mut carried,
                    &mut needed_phys,
                )
                .is_none()
                {
                    ob_ok = false;
                    break;
                }
            }
            if !ob_ok {
                continue;
            }
        }

        // Extend `source` leaf scan with any extra physical columns required by carried aggregates.
        let Some(extended_source) = extend_leaf_scan(source_plan, &source, &needed_phys) else {
            continue;
        };
        let Some(detail_fk_ci) = col(&detail_fk_sql, detail.cols) else {
            continue;
        };
        let mut col_aliases = vec![detail.cols[detail_fk_ci].name.clone()];
        for ca in &carried {
            s.projection.push(SelectItem::ExprWithAlias {
                expr: ca.inner_expr.clone(),
                alias: Ident::new(&ca.synth_name),
            });
            col_aliases.push(ca.synth_name.clone());
        }
        let rows = alias(
            projected(extended_source, &aq),
            detail.scan.alias(),
            col_aliases,
        );

        // Compute exact original output metadata before rewriting.
        let orig_cols: Vec<RelCol> = nodes
            .iter()
            .flat_map(|nd| nd.leaf.cols.iter().cloned())
            .collect();
        let output = try_plan_fused_agg(&orig_cols, &sql(q), &HashMap::new())
            .ok()
            .flatten()
            .and_then(|orig| merge_fused_partial_agg(&orig, Vec::new(), qos).ok())
            .map(|t| t.cols);

        // Join tiny `agg_rows` with `parent` FIRST (`BatchKeys`!), then attach remaining PK-unique tables.
        let mut cur = joined(
            rows,
            nodes[parent_idx].leaf_plan.clone(),
            vec![(detail_fk_sql, parent_key_sql)],
        );
        for (cand, pairs) in attach_edges {
            // Preserve any unrelated `IN` subquery attached to another outer table.
            cur = joined(cur, nodes[cand].node.clone(), pairs);
        }
        // Re-wrap any unrelated outer `IN` subqueries that were peeled above the inner block.
        for (oi, &(other_agg, other_member)) in outer_ins.iter().enumerate() {
            if used_outer_in != Some(oi) {
                cur = RelPlan::SemiAntiJoin {
                    outer: Box::new(cur),
                    inner: Box::new(other_agg.clone()),
                    kind: SemiAntiKind::InSubquery {
                        outer_expr_sql: other_member.to_owned(),
                        negated: false,
                    },
                };
            }
        }

        tracing::debug!(
            carried_aggs = carried.len(),
            outer_tables = nodes.len(),
            "distributed grouped IN-subquery aggregates reused"
        );
        return Some(Rewrite {
            input: cur,
            query_sql: Some(sql(&rewritten_q)),
            output,
        });
    }
    None
}

// ---------------------------------------------------------------------------
// 2. General Shared Base-Table Scalar-Group Reuse (subsumes Q17 `reuse_groups`)
// ---------------------------------------------------------------------------

pub(in crate::dist_rel::pushdown) struct ScalarReusePlan {
    cols: Vec<RelCol>,
    map: Vec<usize>,
    stmt: String,
    extra_filters: Vec<String>,
}

struct LeftLeaf<'a> {
    leaf: LeafRef<'a>,
    col_offset: usize,
}

fn flatten_left_inner<'a>(
    p: &'a RelPlan,
    leaves: &mut Vec<LeftLeaf<'a>>,
    edges: &mut Vec<(usize, String, usize, String)>,
    next_offset: &mut usize,
) -> Option<Vec<usize>> {
    if let Some((l, r, pairs)) = inner(p) {
        let l_ids = flatten_left_inner(l, leaves, edges, next_offset)?;
        let r_ids = flatten_left_inner(r, leaves, edges, next_offset)?;
        for (lsql, rsql) in pairs {
            let li = l_ids
                .iter()
                .copied()
                .find(|&id| col(lsql, leaves[id].leaf.cols).is_some())?;
            let ri = r_ids
                .iter()
                .copied()
                .find(|&id| col(rsql, leaves[id].leaf.cols).is_some())?;
            edges.push((li, lsql.clone(), ri, rsql.clone()));
        }
        let mut all = l_ids;
        all.extend(r_ids);
        return Some(all);
    }
    let leaf = extract_leaf(p)?;
    if !deterministic(&leaf) {
        return None;
    }
    let id = leaves.len();
    let offset = *next_offset;
    *next_offset += leaf.cols.len();
    leaves.push(LeftLeaf {
        leaf,
        col_offset: offset,
    });
    Some(vec![id])
}

/// Prove that the materialized `left` inner-join subtree (at arbitrary depth!) contains
/// every row of `g`'s table for every group key appearing in `left`, with ZERO duplication
/// and ZERO partial-group truncation, and build the column projection + optional extra filter
/// plan to compute the decorrelated scalar aggregate directly in memory.
pub(in crate::dist_rel::pushdown) fn reuse_map(
    left: &RelPlan,
    equi_pairs: &[Pair],
    input: &RelPlan,
) -> Option<ScalarReusePlan> {
    if equi_pairs.is_empty() {
        return None;
    }
    let (base, q) = projection(input)?;
    let g = extract_leaf(base)?;
    if !deterministic(&g) {
        return None;
    }
    let sel = select(&q)?;
    let gb = groups(sel)?;
    if gb.is_empty() || gb.len() != equi_pairs.len() {
        return None;
    }

    // Resolve every GROUP BY column on `g` to its physical column index, and map each
    // projected `right_key` alias (`__smdb_group_N_keyK`) to its GROUP BY physical column.
    let mut right_key_to_phys: HashMap<String, usize> = HashMap::new();
    let mut gb_phys: Vec<usize> = Vec::with_capacity(gb.len());
    for g_expr in gb {
        let g_ci = col(&sql(g_expr), g.cols)?;
        let phys = *g.scan.columns().get(g_ci)?;
        gb_phys.push(phys);
    }
    for it in &sel.projection {
        if let SelectItem::ExprWithAlias { expr, alias } = it
            && let Some(g_ci) = col(&sql(expr), g.cols)
            && let Some(&phys) = g.scan.columns().get(g_ci)
            && gb_phys.contains(&phys)
        {
            right_key_to_phys.insert(alias.value.to_ascii_lowercase(), phys);
        }
    }

    let mut leaves: Vec<LeftLeaf<'_>> = Vec::new();
    let mut edges: Vec<(usize, String, usize, String)> = Vec::new();
    let mut next_offset = 0usize;
    flatten_left_inner(left, &mut leaves, &mut edges, &mut next_offset)?;
    if leaves.len() < 2 {
        return None;
    }

    // Build column-level equivalence classes across `left` to verify that every `outer_key`
    // in `equi_pairs` equals the corresponding `GROUP BY` column on `f`.
    let total_cols = next_offset;
    let mut all_cols: Vec<RelCol> = Vec::with_capacity(total_cols);
    for ll in &leaves {
        all_cols.extend_from_slice(ll.leaf.cols);
    }
    let left_scope = scope_of(&all_cols);
    let mut class: Vec<usize> = (0..total_cols).collect();
    for (u, u_sql, v, v_sql) in &edges {
        let uc = leaves[*u].col_offset + col(u_sql, leaves[*u].leaf.cols)?;
        let vc = leaves[*v].col_offset + col(v_sql, leaves[*v].leaf.cols)?;
        // Only merge equivalence classes across strict 1-to-1 exact-equality domains.
        if !exact_eq_domain_compatible(&all_cols[uc], &all_cols[vc]) {
            continue;
        }
        let (a, b) = (class[uc], class[vc]);
        if a != b {
            for x in &mut class {
                if *x == b {
                    *x = a;
                }
            }
        }
    }

    let g_filters = normalized_filter_conjuncts(&g)?;

    'leaf_search: for (f_idx, f_entry) in leaves.iter().enumerate() {
        let f = &f_entry.leaf;
        if !same_table(f, &g) {
            continue;
        }

        // 1. Compatible filters: every filter conjunct on `f` MUST also appear on `g`
        //    (so `f` never dropped any row belonging to `g`). Any extra conjuncts on `g`
        //    are collected into `extra_filters` and evaluated on the extracted rows.
        let Some(f_filters) = normalized_filter_conjuncts(f) else {
            continue;
        };
        let mut remaining_g = g_filters.clone();
        let mut f_subset_of_g = true;
        for fc in &f_filters {
            if let Some(pos) = remaining_g.iter().position(|gc| gc == fc) {
                remaining_g.remove(pos);
            } else {
                f_subset_of_g = false;
                break;
            }
        }
        if !f_subset_of_g {
            continue;
        }

        // 2. Verify every `(outer_key, right_key)` pair matches a `GROUP BY` key of `g`
        //    and equates to `f`'s corresponding physical column in `left`.
        let mut matched_gb_phys: HashSet<usize> = HashSet::new();
        for (outer_k, right_k) in equi_pairs {
            let rk_bare = right_k
                .rsplit('.')
                .next()
                .unwrap_or(right_k)
                .trim_matches('`')
                .to_ascii_lowercase();
            let Some(&phys) = right_key_to_phys.get(&rk_bare) else {
                continue 'leaf_search;
            };
            let Some(f_local_ci) = f.scan.columns().iter().position(|&c| c == phys) else {
                continue 'leaf_search;
            };
            let f_global_ci = f_entry.col_offset + f_local_ci;
            let Some(outer_global_ci) =
                ex::try_resolve_col(parse_single_expr(outer_k).ok()?.as_ref(), &left_scope)
            else {
                continue 'leaf_search;
            };
            if class[outer_global_ci] != class[f_global_ci] {
                continue 'leaf_search;
            }
            matched_gb_phys.insert(phys);
        }
        if matched_gb_phys.len() != gb_phys.len() {
            continue;
        }

        // 3. Complete-group preservation: every join edge touching `f` in `left` MUST
        //    reference ONLY columns of `f` inside `matched_gb_phys` AND satisfy strict
        //    exact-equality domain compatibility (so neither a non-group filter nor a
        //    cross-collation/cross-type join like CI = BIN can drop part of a group of `f`).
        let mut complete_groups = true;
        for (u, u_sql, v, v_sql) in &edges {
            if *u == f_idx {
                let (Some(uci), Some(vci)) = (col(u_sql, f.cols), col(v_sql, leaves[*v].leaf.cols)) else {
                    complete_groups = false;
                    break;
                };
                if !matched_gb_phys.contains(&f.scan.columns()[uci])
                    || !exact_eq_domain_compatible(&f.cols[uci], &leaves[*v].leaf.cols[vci])
                {
                    complete_groups = false;
                    break;
                }
            }
            if *v == f_idx {
                let (Some(uci), Some(vci)) = (col(u_sql, leaves[*u].leaf.cols), col(v_sql, f.cols)) else {
                    complete_groups = false;
                    break;
                };
                if !matched_gb_phys.contains(&f.scan.columns()[vci])
                    || !exact_eq_domain_compatible(&leaves[*u].leaf.cols[uci], &f.cols[vci])
                {
                    complete_groups = false;
                    break;
                }
            }
        }
        if !complete_groups {
            continue;
        }

        // 4. Zero-duplication proof: every other leaf in `left` must attach by its full
        //    global PK via strict exact-domain equality edges starting from `{f_idx}`!
        let mut unique_set = vec![f_idx];
        while unique_set.len() < leaves.len() {
            let mut found = None;
            for (cand, cl_entry) in leaves.iter().enumerate() {
                if unique_set.contains(&cand) || !has_global_pk(&cl_entry.leaf) {
                    continue;
                }
                let cl = &cl_entry.leaf;
                let mut bound_phys = Vec::new();
                for (u, u_sql, v, v_sql) in &edges {
                    if unique_set.contains(u)
                        && *v == cand
                        && let Some(uci) = col(u_sql, leaves[*u].leaf.cols)
                        && let Some(vci) = col(v_sql, cl.cols)
                        && exact_eq_domain_compatible(&leaves[*u].leaf.cols[uci], &cl.cols[vci])
                    {
                        bound_phys.push(cl.scan.columns()[vci]);
                    }
                }
                for (u, u_sql, v, v_sql) in &edges {
                    if unique_set.contains(v)
                        && *u == cand
                        && let Some(uci) = col(u_sql, cl.cols)
                        && let Some(vci) = col(v_sql, leaves[*v].leaf.cols)
                        && exact_eq_domain_compatible(&cl.cols[uci], &leaves[*v].leaf.cols[vci])
                    {
                        bound_phys.push(cl.scan.columns()[uci]);
                    }
                }
                if cl
                    .meta
                    .schema
                    .pk_col_indices()
                    .iter()
                    .all(|p| bound_phys.contains(p))
                {
                    found = Some(cand);
                    break;
                }
            }
            let Some(next) = found else {
                continue 'leaf_search;
            };
            unique_set.push(next);
        }

        // 5. Build column projection map from `left` to `g` (plus any columns needed by `extra_filters`).
        let mut needed_phys: Vec<usize> = g.scan.columns().to_vec();
        let mut extra_filters = Vec::new();
        if !remaining_g.is_empty() {
            // Rewrite extra filter conjuncts to `g.scan.alias()` and ensure all referenced cols exist in `f`.
            let Some(extra_rewritten) =
                extract_extra_g_filters(&g, &f_filters, g.scan.alias(), &mut needed_phys)
            else {
                continue;
            };
            extra_filters = extra_rewritten;
        }
        let mut out_cols = g.cols.to_vec();
        let mut map = Vec::with_capacity(needed_phys.len());
        for (idx, &phys) in needed_phys.iter().enumerate() {
            let Some(f_pos) = f.scan.columns().iter().position(|&c| c == phys) else {
                continue 'leaf_search;
            };
            map.push(f_entry.col_offset + f_pos);
            if idx >= g.scan.columns().len() {
                let c = &g.meta.schema.columns[phys];
                out_cols.push(RelCol {
                    alias: Some(g.scan.alias().to_owned()),
                    name: c.name.clone(),
                    data_type: c.data_type.clone(),
                    collation: c.collation,
                });
            }
        }
        return Some(ScalarReusePlan {
            cols: out_cols,
            map,
            stmt: sql(&*q),
            extra_filters,
        });
    }
    None
}

fn extract_extra_g_filters(
    g: &LeafRef<'_>,
    f_norm_conjuncts: &[String],
    target_alias: &str,
    needed_phys: &mut Vec<usize>,
) -> Option<Vec<String>> {
    let mut f_pool = f_norm_conjuncts.to_vec();
    let mut extras = Vec::new();
    for fsql in g.scan.filters() {
        let expr = parse_single_expr(fsql).ok()?;
        let mut conjs = Vec::new();
        collect_and_conjuncts(&expr, &mut conjs);
        for c in conjs {
            let norm = normalize_expr_canonical(g, &c)?;
            if let Some(pos) = f_pool.iter().position(|x| x == &norm) {
                f_pool.remove(pos);
            } else {
                let re = rewrite_leaf_expr_to_alias(g, &c, target_alias, needed_phys)?;
                extras.push(sql(&re));
            }
        }
    }
    Some(extras)
}

pub(in crate::dist_rel::pushdown) async fn reuse_groups(
    ctx: &BatchContext<'_>,
    l: &Batch,
    alias: &str,
    plan: Option<ScalarReusePlan>,
) -> DbResult<Option<Batch>> {
    let (Some(plan), Some(rows)) = (plan, l.run.mem_rows()) else {
        return Ok(None);
    };
    if rows.len() > MAX_BATCH_LOOKUP_KEYS || l.run.bytes > MAX_BROADCAST_BUILD_BYTES {
        return Ok(None);
    }
    let detail_scope = scope_of(&plan.cols);
    let extra_preds: Vec<EvalStep> = plan
        .extra_filters
        .iter()
        .map(|s| Ok(EvalStep::compile(parse_single_expr(s)?.as_ref(), &detail_scope)))
        .collect::<DbResult<_>>()?;
    let mut detail = Batch::empty(plan.cols, &ctx.budget)?;
    for row in rows {
        let projected: simpledb_common::Row = plan.map.iter().map(|&i| row[i].clone()).collect();
        let mut keep = true;
        for pred in &extra_preds {
            if pred.eval(&projected, &detail_scope)?.as_bool() != Some(true) {
                keep = false;
                break;
            }
        }
        if keep {
            detail.run.push_owned(projected)?;
        }
    }
    let stmt = plan.stmt;
    let mut result = ctx
        .worker(move |b| {
            crate::dist_rel::aggregate::project(detail, stmt, HashMap::new(), HashMap::new(), b)
        })
        .await?;
    result.cols = RelTable {
        cols: result.cols,
        rows: vec![],
    }
    .re_alias(alias, &[])?
    .cols;
    tracing::debug!(rows = rows.len(), "distributed scalar groups reused");
    Ok(Some(result))
}

#[cfg(test)]
pub(in crate::dist_rel::pushdown) fn debug_eval_scalar_reuse(
    l: &RelTable,
    alias: &str,
    plan: ScalarReusePlan,
    qos: &simpledb_sql::QueryQos,
) -> DbResult<RelTable> {
    let detail_scope = scope_of(&plan.cols);
    let extra_preds: Vec<EvalStep> = plan
        .extra_filters
        .iter()
        .map(|s| Ok(EvalStep::compile(parse_single_expr(s)?.as_ref(), &detail_scope)))
        .collect::<DbResult<_>>()?;
    let mut rows = Vec::new();
    for row in &l.rows {
        let projected: simpledb_common::Row = plan.map.iter().map(|&i| row[i].clone()).collect();
        if extra_preds
            .iter()
            .all(|p| p.eval(&projected, &detail_scope).unwrap().as_bool() == Some(true))
        {
            rows.push(projected);
        }
    }
    let detail = RelTable {
        cols: plan.cols,
        rows,
    };
    simpledb_sql::rel_plan::eval_rel_select(detail, &plan.stmt, &HashMap::new(), qos)?
        .re_alias(alias, &[])
}
