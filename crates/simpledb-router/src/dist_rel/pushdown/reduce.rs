//! Conservative rewrites over bound, projected scans. A failed proof always
//! leaves the original plan available, including its paged join fallback.
use super::*;
use simpledb_sql::parser::{format_mysql_node as sql, parse_sql};
use sqlparser::ast::{
    BinaryOperator as Op, Expr, GroupByExpr, Ident, Query, Select, SelectItem, SetExpr, Statement,
    Visit, visit_expressions, visit_expressions_mut,
};
use std::ops::ControlFlow;

mod group_reuse;
pub(in crate::dist_rel) mod peers;
use group_reuse::carry_in_aggs;
pub(super) use group_reuse::{reuse_groups, reuse_map};
#[cfg(test)]
pub(super) use group_reuse::debug_eval_scalar_reuse;

type Pair = (String, String);

fn inner(p: &RelPlan) -> Option<(&RelPlan, &RelPlan, &[Pair])> {
    let RelPlan::HashJoin {
        left,
        right,
        join_type: Join::Inner,
        equi_pairs_sql,
        residual_on_sql: None,
    } = p
    else {
        return None;
    };
    Some((left, right, equi_pairs_sql))
}

fn joined(l: RelPlan, r: RelPlan, pairs: Vec<Pair>) -> RelPlan {
    RelPlan::HashJoin {
        left: Box::new(l),
        right: Box::new(r),
        join_type: Join::Inner,
        equi_pairs_sql: pairs,
        residual_on_sql: None,
    }
}

fn query(s: &str) -> Option<Box<Query>> {
    let Statement::Query(q) = parse_sql(s).ok()?.pop()? else {
        return None;
    };
    Some(q)
}

fn select(q: &Query) -> Option<&Select> {
    let SetExpr::Select(s) = q.body.as_ref() else {
        return None;
    };
    if s.distinct.is_some() || s.projection.iter().any(|it| item(it).is_none()) {
        return None;
    }
    Some(s)
}

fn item(it: &SelectItem) -> Option<&Expr> {
    match it {
        SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => Some(e),
        _ => None,
    }
}

fn has_wildcard(q: &Query) -> bool {
    let SetExpr::Select(s) = q.body.as_ref() else {
        return true;
    };
    s.projection.iter().any(|it| {
        matches!(
            it,
            SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _)
        )
    })
}

fn groups(s: &Select) -> Option<&[Expr]> {
    let GroupByExpr::Expressions(g, m) = &s.group_by else {
        return None;
    };
    m.is_empty().then_some(g)
}

fn projection(p: &RelPlan) -> Option<(&RelPlan, Box<Query>)> {
    let RelPlan::ProjectFilterAggWindow {
        input,
        query_sql,
        scalar_subs,
    } = p
    else {
        return None;
    };
    let q = query(query_sql)?;
    let s = select(&q)?;
    if !scalar_subs.is_empty()
        || q.limit_clause.is_some()
        || q.order_by.is_some()
        || q.fetch.is_some()
        || s.selection.is_some()
        || !s
            .projection
            .iter()
            .all(|i| item(i).is_some_and(ex::is_deterministic_expr))
    {
        return None;
    }
    Some((input, q))
}

fn projected(input: RelPlan, q: &Query) -> RelPlan {
    RelPlan::ProjectFilterAggWindow {
        input: Box::new(input),
        query_sql: sql(q),
        scalar_subs: vec![],
    }
}

fn alias(input: RelPlan, name: &str, names: Vec<String>) -> RelPlan {
    RelPlan::ReAlias {
        input: Box::new(input),
        alias: name.into(),
        col_aliases: names,
        scalar_group_key: None,
    }
}

fn deterministic(leaf: &LeafRef<'_>) -> bool {
    leaf.scan
        .filters()
        .iter()
        .all(|s| parse_single_expr(s).is_ok_and(|e| ex::is_deterministic_expr(&e)))
}

fn col(e: &str, cols: &[RelCol]) -> Option<usize> {
    ex::try_resolve_col(parse_single_expr(e).ok()?.as_ref(), &scope_of(cols))
}

fn signed(e: &str, l: &LeafRef<'_>) -> Option<usize> {
    let i = col(e, l.cols)?;
    is_signed_int(&l.cols[i].data_type).then(|| l.scan.columns()[i])
}

fn has_global_pk(l: &LeafRef<'_>) -> bool {
    let schema = &l.meta.schema;
    let pk_indices = schema.pk_col_indices();
    !schema.has_implicit_rowid
        && !pk_indices.is_empty()
        && pk_indices.iter().all(|&ci| !schema.columns[ci].nullable)
        && schema.partition.as_ref().is_some_and(|spec| {
            spec.partition_columns()
                .iter()
                .all(|col| schema.column_index(col).is_some_and(|ci| pk_indices.contains(&ci)))
        })
}

fn pk(e: &str, l: &LeafRef<'_>) -> Option<()> {
    (has_global_pk(l) && l.meta.schema.pk_col_indices() == [signed(e, l)?]).then_some(())
}

/// True iff SQL equality `a = b` is a strict 1-to-1 exact-domain equivalence (no cross-type
/// coercion like `INT = VARCHAR`, no cross-collation or normalizing collation collapse like
/// `ci = bin`, and no `GbkChineseCi`), so binding a table's full global PK via `a = b`
/// guarantees `<= 1` matching row.
fn exact_eq_domain_compatible(a: &RelCol, b: &RelCol) -> bool {
    match (&a.data_type, &b.data_type) {
        (dt_a, dt_b) if is_signed_int(dt_a) && is_signed_int(dt_b) => true,
        (dt_a, dt_b) if is_narrow_unsigned_int(dt_a) && is_narrow_unsigned_int(dt_b) => true,
        (DataType::UnsignedBigInt, DataType::UnsignedBigInt)
        | (DataType::Date, DataType::Date)
        | (DataType::Timestamp, DataType::Timestamp)
        | (DataType::Boolean, DataType::Boolean) => true,
        (DataType::Varchar(_) | DataType::Text, DataType::Varchar(_) | DataType::Text) => {
            a.collation == b.collation
                && !a.collation.normalizes_keys()
                && a.collation != Collation::GbkChineseCi
        }
        _ => false,
    }
}

fn same_table(a: &LeafRef<'_>, b: &LeafRef<'_>) -> bool {
    a.meta.db_name == b.meta.db_name
        && a.meta.schema.table_id == b.meta.schema.table_id
        && a.meta.schema.name == b.meta.schema.name
        && a.meta.schema_version == b.meta.schema_version
        && a.meta.tenant_id == b.meta.tenant_id
        && a.meta.partition_epoch == b.meta.partition_epoch
}

fn touches(value: &impl Visit, cols: &[RelCol]) -> bool {
    let scope = scope_of(cols);
    visit_expressions(value, |e| {
        if ex::try_resolve_col(e, &scope).is_some() {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    })
    .is_break()
}

fn grouped(q: &Query) -> Option<()> {
    let s = select(q)?;
    (!groups(s)?.is_empty()
        && s.selection.is_none()
        && s.having.is_none()
        && s.projection
            .iter()
            .all(|it| item(it).is_some_and(ex::is_deterministic_expr)))
    .then_some(())
}

fn in_filter(p: &RelPlan) -> Option<(&RelPlan, &RelPlan, &str)> {
    let RelPlan::SemiAntiJoin {
        outer,
        inner,
        kind:
            SemiAntiKind::InSubquery {
                outer_expr_sql,
                negated: false,
            },
    } = p
    else {
        return None;
    };
    Some((outer, inner, outer_expr_sql))
}

fn collect_and_conjuncts(e: &Expr, out: &mut Vec<Expr>) {
    match e {
        Expr::Nested(inner) => collect_and_conjuncts(inner, out),
        Expr::BinaryOp {
            left,
            op: Op::And,
            right,
        } => {
            collect_and_conjuncts(left, out);
            collect_and_conjuncts(right, out);
        }
        _ => out.push(e.clone()),
    }
}

fn rewrite_leaf_expr_to_alias(
    leaf: &LeafRef<'_>,
    expr: &Expr,
    target_alias: &str,
    needed_phys: &mut Vec<usize>,
) -> Option<Expr> {
    if !ex::is_deterministic_expr(expr) {
        return None;
    }
    let mut cloned = expr.clone();
    let mut ok = true;
    let _ = visit_expressions_mut(&mut cloned, |sub| {
        match sub {
            Expr::Identifier(id) => {
                let Some(ci) = leaf.meta.schema.column_index(&id.value) else {
                    ok = false;
                    return ControlFlow::Break(());
                };
                if leaf.meta.schema.columns[ci]
                    .generated
                    .as_ref()
                    .is_some_and(|g| !g.stored)
                {
                    ok = false;
                    return ControlFlow::Break(());
                }
                if !needed_phys.contains(&ci) {
                    needed_phys.push(ci);
                }
                *sub = Expr::CompoundIdentifier(vec![
                    Ident::new(target_alias),
                    Ident::new(&leaf.meta.schema.columns[ci].name),
                ]);
            }
            Expr::CompoundIdentifier(ids) => {
                if ids.len() != 2 || !ids[0].value.eq_ignore_ascii_case(leaf.scan.alias()) {
                    ok = false;
                    return ControlFlow::Break(());
                }
                let Some(ci) = leaf.meta.schema.column_index(&ids[1].value) else {
                    ok = false;
                    return ControlFlow::Break(());
                };
                if leaf.meta.schema.columns[ci]
                    .generated
                    .as_ref()
                    .is_some_and(|g| !g.stored)
                {
                    ok = false;
                    return ControlFlow::Break(());
                }
                if !needed_phys.contains(&ci) {
                    needed_phys.push(ci);
                }
                *sub = Expr::CompoundIdentifier(vec![
                    Ident::new(target_alias),
                    Ident::new(&leaf.meta.schema.columns[ci].name),
                ]);
            }
            Expr::Subquery(_) | Expr::Exists { .. } => {
                ok = false;
                return ControlFlow::Break(());
            }
            _ => {}
        }
        ControlFlow::Continue(())
    });
    ok.then_some(cloned)
}

fn normalize_leaf_filters_for_alias(
    leaf: &LeafRef<'_>,
    target_alias: &str,
    needed_phys: &mut Vec<usize>,
) -> Option<String> {
    if leaf.scan.filters().is_empty() {
        return Some(String::new());
    }
    let mut parts = Vec::with_capacity(leaf.scan.filters().len());
    for fsql in leaf.scan.filters() {
        let parsed = parse_single_expr(fsql).ok()?;
        let re = rewrite_leaf_expr_to_alias(leaf, &parsed, target_alias, needed_phys)?;
        parts.push(re);
    }
    let combined = parts.into_iter().reduce(|acc, e| Expr::BinaryOp {
        left: Box::new(acc),
        op: Op::And,
        right: Box::new(e),
    })?;
    Some(sql(&combined))
}

fn normalize_expr_canonical(leaf: &LeafRef<'_>, expr: &Expr) -> Option<String> {
    let mut dummy = Vec::new();
    let mut cloned = rewrite_leaf_expr_to_alias(leaf, expr, "__t", &mut dummy)?;
    let _ = visit_expressions_mut(&mut cloned, |sub| {
        if let Expr::CompoundIdentifier(ids) = sub
            && ids.len() == 2
        {
            ids[1].value = ids[1].value.to_ascii_lowercase();
        }
        ControlFlow::<()>::Continue(())
    });
    Some(sql(&cloned))
}

fn normalized_filter_conjuncts(leaf: &LeafRef<'_>) -> Option<Vec<String>> {
    let mut out = Vec::new();
    for fsql in leaf.scan.filters() {
        let parsed = parse_single_expr(fsql).ok()?;
        let mut conjs = Vec::new();
        collect_and_conjuncts(&parsed, &mut conjs);
        for c in conjs {
            out.push(normalize_expr_canonical(leaf, &c)?);
        }
    }
    out.sort();
    Some(out)
}

fn plan_out_cols(node: &RelPlan) -> Option<Vec<RelCol>> {
    if let Some(l) = extract_leaf(node) {
        return Some(l.cols.to_vec());
    }
    match node {
        RelPlan::HashJoin {
            left,
            right,
            join_type,
            ..
        } => {
            let mut cols = plan_out_cols(left)?;
            let rcols = plan_out_cols(right)?;
            if matches!(join_type, Join::Inner | Join::Left | Join::Right | Join::Cross) {
                cols.extend(rcols);
            }
            Some(cols)
        }
        RelPlan::SemiAntiJoin { outer, .. } => plan_out_cols(outer),
        _ => None,
    }
}

// Keep the original projection contract when changing the site of aggregation.
// The router and fused projections derive their metadata from different schemas.
pub(super) fn router_projection(
    mut batch: Batch,
    cols: &[RelCol],
    stmt: &str,
    values: &HashMap<String, Datum>,
) -> DbResult<Batch> {
    if let Some(group) = simpledb_sql::rel_plan::batch::GroupStage::compile(cols, stmt, values)? {
        batch.cols = group.cols().to_vec();
    }
    Ok(batch)
}

pub(in crate::dist_rel) struct Rewrite {
    pub(in crate::dist_rel) input: RelPlan,
    pub(in crate::dist_rel) query_sql: Option<String>,
    pub(in crate::dist_rel) output: Option<Vec<RelCol>>,
}

pub(in crate::dist_rel) fn rewrite(
    ctx: &BatchContext<'_>,
    input: &RelPlan,
    stmt: &str,
) -> Option<Rewrite> {
    match input {
        RelPlan::HashJoin {
            join_type: Join::Inner,
            ..
        } => {
            let q = query(stmt)?;
            let s = select(&q)?;
            if groups(s)?.is_empty() || s.selection.is_some() {
                return None;
            }
            carry_in_aggs(ctx, input, &q)
        }
        _ => None,
    }
}

// Remove the direct-column wrapper created by the EXISTS decorrelator
// only when it exposes an actual co-located equality.
pub(super) fn local_exists<'a>(
    l: &RelPlan,
    r: &'a RelPlan,
    jp: &JoinParams,
) -> Option<(&'a RelPlan, Vec<Pair>)> {
    if jp.kind != CellJoinKind::Semi || !jp.inequalities.is_empty() || jp.membership {
        return None;
    }
    let (base, q) = projection(r)?;
    let (ll, rr) = (extract_leaf(l)?, extract_leaf(base)?);
    let s = select(&q)?;
    if !groups(s)?.is_empty()
        || s.having.is_some()
        || !deterministic(&ll)
        || !deterministic(&rr)
        || jp.equi_pairs.len() != s.projection.len()
    {
        return None;
    }
    let mut pairs = Vec::new();
    for ((outer, key), it) in jp.equi_pairs.iter().zip(&s.projection) {
        let SelectItem::ExprWithAlias { expr, alias } = it else {
            return None;
        };
        if alias.value != *key {
            return None;
        }
        col(&sql(expr), rr.cols)?;
        pairs.push((outer.clone(), sql(expr)));
    }
    are_leaves_colocated(&ll, &rr, &pairs, false).then_some((base, pairs))
}

/// Flatten a pure-`Inner` join tree `(left, right, top_pairs)` to extract a co-located
/// `(header, fact)` pair plus the remaining filtered dimension component `dim_plan`.
///
/// Order-independent: works identically for `(customer JOIN orders) JOIN lineitem`,
/// `((nation JOIN customer) JOIN orders) JOIN lineitem`, and
/// `((lineitem JOIN orders) JOIN customer) JOIN nation`!
struct ExtractedDimChain<'a> {
    header: LeafRef<'a>,
    fact: LeafRef<'a>,
    hf_pairs: Vec<Pair>,
    header_key_sql: String,
    /// Reordered filtered-first dimension plan (safe for `elide_fused` mode where dim cols are dropped).
    dim_plan: RelPlan,
    /// Original un-reordered `dim` subtree when `right` is `fact` and `left` is literally
    /// `Inner(dim, header)`, preserving exact `[dim_cols..., h_cols..., f_cols...]` positional layout.
    orig_dim_left: Option<RelPlan>,
    dim_key_sql: String,
    dim_cols: Vec<RelCol>,
    dim_key_unique: bool,
}

fn extract_filtered_dim_chain<'a>(
    left: &'a RelPlan,
    right: &'a RelPlan,
    top_pairs: &[Pair],
) -> Option<ExtractedDimChain<'a>> {
    fn collect<'a>(
        p: &'a RelPlan,
        nodes: &mut Vec<(&'a RelPlan, LeafRef<'a>, bool)>,
        edges: &mut Vec<(usize, String, usize, String)>,
    ) -> Option<Vec<usize>> {
        if let Some((l, r, pairs)) = inner(p) {
            let l_ids = collect(l, nodes, edges)?;
            let r_ids = collect(r, nodes, edges)?;
            for (lsql, rsql) in pairs {
                let li = l_ids.iter().copied().find(|&id| col(lsql, nodes[id].1.cols).is_some())?;
                let ri = r_ids.iter().copied().find(|&id| col(rsql, nodes[id].1.cols).is_some())?;
                edges.push((li, lsql.clone(), ri, rsql.clone()));
            }
            let mut all = l_ids;
            all.extend(r_ids);
            return Some(all);
        }
        if let RelPlan::SemiAntiJoin { outer, .. } = p {
            let leaf = extract_leaf(outer)?;
            if !deterministic(&leaf) {
                return None;
            }
            let id = nodes.len();
            nodes.push((p, leaf, true));
            return Some(vec![id]);
        }
        let leaf = extract_leaf(p)?;
        if !deterministic(&leaf) {
            return None;
        }
        let filtered = !leaf.scan.filters().is_empty();
        let id = nodes.len();
        nodes.push((p, leaf, filtered));
        Some(vec![id])
    }

    let mut nodes: Vec<(&RelPlan, LeafRef<'_>, bool)> = Vec::new();
    let mut edges: Vec<(usize, String, usize, String)> = Vec::new();
    let l_ids = collect(left, &mut nodes, &mut edges)?;
    let r_ids = collect(right, &mut nodes, &mut edges)?;
    for (lsql, rsql) in top_pairs {
        let li = l_ids.iter().copied().find(|&id| col(lsql, nodes[id].1.cols).is_some())?;
        let ri = r_ids.iter().copied().find(|&id| col(rsql, nodes[id].1.cols).is_some())?;
        edges.push((li, lsql.clone(), ri, rsql.clone()));
    }
    if nodes.len() < 3 {
        return None;
    }

    // Try every candidate `(h_idx, f_idx)` co-located leaf pair where `f_idx` connects ONLY to `h_idx`
    // and `h_idx` connects to the remaining filtered dimension component via a single signed-int key.
    for f_idx in 0..nodes.len() {
        if extract_leaf(nodes[f_idx].0).is_none() {
            continue;
        }
        let f_edges: Vec<_> = edges
            .iter()
            .filter(|(u, _, v, _)| *u == f_idx || *v == f_idx)
            .collect();
        if f_edges.is_empty() {
            continue;
        }
        let h_idx = if f_edges[0].0 == f_idx {
            f_edges[0].2
        } else {
            f_edges[0].0
        };
        if extract_leaf(nodes[h_idx].0).is_none()
            || !f_edges
                .iter()
                .all(|(u, _, v, _)| (*u == f_idx && *v == h_idx) || (*v == f_idx && *u == h_idx))
        {
            continue;
        }
        let hf_pairs: Vec<Pair> = f_edges
            .iter()
            .map(|(u, u_sql, v, v_sql)| {
                if *u == h_idx && *v == f_idx {
                    (u_sql.clone(), v_sql.clone())
                } else {
                    (v_sql.clone(), u_sql.clone())
                }
            })
            .collect();
        if !are_leaves_colocated(&nodes[h_idx].1, &nodes[f_idx].1, &hf_pairs, false) {
            continue;
        }

        let h_dim_edges: Vec<_> = edges
            .iter()
            .filter(|(u, _, v, _)| {
                (*u == h_idx && *v != f_idx) || (*v == h_idx && *u != f_idx)
            })
            .collect();
        let [(u, u_sql, v, v_sql)] = h_dim_edges.as_slice() else {
            continue;
        };
        let (header_key_sql, dim_anchor, dim_key_sql) = if *u == h_idx {
            (u_sql.clone(), *v, v_sql.clone())
        } else {
            (v_sql.clone(), *u, u_sql.clone())
        };
        if signed(&header_key_sql, &nodes[h_idx].1).is_none() {
            continue;
        }

        let dim_ids: Vec<usize> = (0..nodes.len())
            .filter(|&i| i != h_idx && i != f_idx)
            .collect();
        if dim_ids.is_empty() || !dim_ids.iter().any(|&i| nodes[i].2) {
            continue;
        }

        // Build connected `dim_plan` starting from a filtered dimension leaf.
        let start = dim_ids
            .iter()
            .copied()
            .find(|&i| nodes[i].2)
            .unwrap_or(dim_anchor);
        let mut placed = vec![start];
        let mut dim_plan = nodes[start].0.clone();
        let mut connected = true;
        while placed.len() < dim_ids.len() {
            let mut pick = None;
            for &cand in &dim_ids {
                if placed.contains(&cand) {
                    continue;
                }
                let mut pairs = Vec::new();
                for (a, a_sql, b, b_sql) in &edges {
                    if placed.contains(a) && *b == cand {
                        pairs.push((a_sql.clone(), b_sql.clone()));
                    } else if placed.contains(b) && *a == cand {
                        pairs.push((b_sql.clone(), a_sql.clone()));
                    }
                }
                if !pairs.is_empty() {
                    pick = Some((cand, pairs));
                    break;
                }
            }
            let Some((cand, pairs)) = pick else {
                connected = false;
                break;
            };
            placed.push(cand);
            dim_plan = joined(dim_plan, nodes[cand].0.clone(), pairs);
        }
        if !connected {
            continue;
        }

        let dim_cols: Vec<RelCol> = dim_ids
            .iter()
            .flat_map(|&i| nodes[i].1.cols.iter().cloned())
            .collect();

        // Prove global uniqueness of `dim_key_sql` over `dim_ids` inductively from `dim_anchor`,
        // requiring strict exact-domain equality on every PK-binding edge.
        let dim_key_unique = if pk(&dim_key_sql, &nodes[dim_anchor].1).is_some() {
            let mut unique_set = vec![dim_anchor];
            let mut ok = true;
            while unique_set.len() < dim_ids.len() {
                let mut next = None;
                for &cand in &dim_ids {
                    if unique_set.contains(&cand) || !has_global_pk(&nodes[cand].1) {
                        continue;
                    }
                    let cl = &nodes[cand].1;
                    let mut bound_phys = Vec::new();
                    for (a, a_sql, b, b_sql) in &edges {
                        if unique_set.contains(a)
                            && *b == cand
                            && let Some(aci) = col(a_sql, nodes[*a].1.cols)
                            && let Some(bci) = col(b_sql, cl.cols)
                            && exact_eq_domain_compatible(&nodes[*a].1.cols[aci], &cl.cols[bci])
                        {
                            bound_phys.push(cl.scan.columns()[bci]);
                        }
                    }
                    for (a, a_sql, b, b_sql) in &edges {
                        if unique_set.contains(b)
                            && *a == cand
                            && let Some(aci) = col(a_sql, cl.cols)
                            && let Some(bci) = col(b_sql, nodes[*b].1.cols)
                            && exact_eq_domain_compatible(&cl.cols[aci], &nodes[*b].1.cols[bci])
                        {
                            bound_phys.push(cl.scan.columns()[aci]);
                        }
                    }
                    if cl
                        .meta
                        .schema
                        .pk_col_indices()
                        .iter()
                        .all(|p| bound_phys.contains(p))
                    {
                        next = Some(cand);
                        break;
                    }
                }
                if let Some(n) = next {
                    unique_set.push(n);
                } else {
                    ok = false;
                    break;
                }
            }
            ok
        } else {
            false
        };

        let orig_dim_left = if r_ids == [f_idx]
            && let Some((orig_dim, orig_h, _)) = inner(left)
            && extract_leaf(orig_h).is_some_and(|rl| {
                same_table(&rl, &nodes[h_idx].1)
                    && rl
                        .scan
                        .alias()
                        .eq_ignore_ascii_case(nodes[h_idx].1.scan.alias())
            }) {
            Some(orig_dim.clone())
        } else {
            None
        };

        return Some(ExtractedDimChain {
            header: LeafRef {
                meta: nodes[h_idx].1.meta,
                scan: nodes[h_idx].1.scan,
                cols: nodes[h_idx].1.cols,
            },
            fact: LeafRef {
                meta: nodes[f_idx].1.meta,
                scan: nodes[f_idx].1.scan,
                cols: nodes[f_idx].1.cols,
            },
            hf_pairs,
            header_key_sql,
            dim_plan,
            orig_dim_left,
            dim_key_sql,
            dim_cols,
            dim_key_unique,
        });
    }
    None
}

/// General Dimension-to-Colocated-Chain Exact RuntimeFilter Pushdown (subsuming legacy Q3
/// `filtered_local`).
///
/// Matches ANY inner-join tree containing a filtered dimension component connected
/// to a co-located `(header, fact)` pair, regardless of join order or extra projected columns:
/// - **Elided-dim fused mode** (`fused_agg_sql` is `Some`, `dim` key is unique, and outer
///   query does not reference `dim` columns): pushes `RuntimeFilter::ExactI64` into `header`
///   and executes `[ColocatedJoin(header, fact), FusedPartialAgg]` on Cells with zero
///   intermediate rows crossing the network!
/// - **Preserved-dim / surrounding-join mode** (`fused_agg_sql` is `None` or outer query
///   references `dim` columns): pushes `RuntimeFilter::ExactI64` into `header`, runs
///   `ColocatedJoin(header, fact)` on Cells, and joins `dim` with the pruned `(header, fact)`
///   batch on the Router preserving exact `[dim, header, fact]` column order.
pub(super) async fn filtered_local(
    ctx: &BatchContext<'_>,
    left: &RelPlan,
    right: &RelPlan,
    jp: &JoinParams,
    fused_agg_sql: Option<(&str, &HashMap<String, Datum>)>,
) -> DbResult<Option<(Batch, bool)>> {
    if jp.kind != CellJoinKind::Inner || jp.residual_on.is_some() || jp.equi_pairs.is_empty() {
        return Ok(None);
    }
    let Some(chain) = extract_filtered_dim_chain(left, right, &jp.equi_pairs) else {
        return Ok(None);
    };
    let (h, f) = (chain.header, chain.fact);
    let Some(header_col) = signed(&chain.header_key_sql, &h) else {
        return Ok(None);
    };

    // Check whether we can elide the `dim` join completely and push `FusedPartialAgg` to Cells.
    let elide_fused = if let Some((stmt, scalars)) = fused_agg_sql
        && scalars.is_empty()
        && chain.dim_key_unique
        && let Some(q) = query(stmt)
        && grouped(&q).is_some()
        && !touches(&*q, &chain.dim_cols)
    {
        let hf_cols = join_out_cols(h.cols, f.cols, jp.kind);
        try_plan_fused_agg(&hf_cols, stmt, scalars)?
            .map(|agg| (stmt, scalars, hf_cols, agg))
    } else {
        None
    };

    // For preserved-dim / surrounding-join mode, evaluate the original un-reordered `dim` subtree
    // (`orig_dim_left`) so `hash::execute(dim, hf)` preserves exact `[orig_dim_cols..., h_cols, f_cols]`
    // column order (including for multi-table `dim` subtrees and `SELECT *`).
    let dim_to_eval = if elide_fused.is_some() {
        chain.dim_plan
    } else {
        let Some(orig_dim) = chain.orig_dim_left else {
            return Ok(None);
        };
        orig_dim
    };

    let keys_batch = ctx.eval(dim_to_eval).await?;
    let Some(rows) = keys_batch
        .run
        .mem_rows()
        .filter(|r| r.len() <= MAX_RUNTIME_FILTER_KEYS)
    else {
        return Ok(None);
    };
    let Some(dim_key_idx) = col(&chain.dim_key_sql, &keys_batch.cols) else {
        return Ok(None);
    };

    // Short-circuit empty `dim` cleanly.
    if rows.is_empty() {
        if let Some((stmt, scalars, ref hf_cols, _)) = elide_fused {
            let empty = Batch::empty(hf_cols.clone(), &ctx.budget)?;
            return router_projection(empty, hf_cols, stmt, scalars)
                .map(|b| Some((b, true)));
        }
        let full_cols = [keys_batch.cols.as_slice(), h.cols, f.cols].concat();
        let empty = Batch::empty(full_cols, &ctx.budget)?;
        return Ok(Some((empty, false)));
    }

    let Some(rf @ RuntimeFilter::ExactI64 { .. }) = RuntimeFilter::build_from_datums(
        &h.meta.schema,
        header_col,
        keys_batch.cols[dim_key_idx].collation,
        rows.iter().map(|r| r[dim_key_idx].clone()),
    ) else {
        return Ok(None);
    };

    let right_cells = target_cells_for_scan(f.meta, f.scan)?;
    let cells: Vec<String> = target_cells_for_scan(h.meta, h.scan)?
        .into_iter()
        .filter(|c| right_cells.contains(c))
        .collect();
    let scan = scan_spec(h.scan, CellAccess::Full, vec![rf]);

    if let Some((stmt, scalars, hf_cols, agg)) = elide_fused {
        drop(keys_batch);
        let stages = vec![
            CellStage::ColocatedJoin {
                right_scan: scan_spec(f.scan, CellAccess::Full, vec![]),
                kind: jp.kind,
                equi_pairs_sql: chain.hf_pairs,
                inequalities_sql: vec![],
                residual_on_sql: None,
                membership: false,
            },
            CellStage::FusedPartialAgg(agg.cell_spec.clone()),
        ];
        return match fanout_uniform(ctx, h.meta, Some(f.meta), cells, scan, stages).await {
            Err(e) if needs_paged_join(&e) => Ok(None),
            Err(e) => Err(e),
            Ok(outs) => {
                tracing::debug!("distributed filtered colocated aggregate");
                router_projection(
                    collect_agg_batch(ctx, &agg, outs)?,
                    &hf_cols,
                    stmt,
                    scalars,
                )
                .map(|b| Some((b, true)))
            }
        };
    }

    // Preserved-dim / surrounding-join mode: prune `(header, fact)` on Cells via ExactI64 RF
    // + ColocatedJoin, then join `keys_batch` (`dim`) with `hf_batch` in exact `[dim, h, f]` order.
    let hf_cols = join_out_cols(h.cols, f.cols, jp.kind);
    let stages = vec![CellStage::ColocatedJoin {
        right_scan: scan_spec(f.scan, CellAccess::Full, vec![]),
        kind: jp.kind,
        equi_pairs_sql: chain.hf_pairs,
        inequalities_sql: vec![],
        residual_on_sql: None,
        membership: false,
    }];
    let hf_batch = match fanout_batch(
        ctx,
        h.meta,
        Some(f.meta),
        cells,
        scan,
        stages,
        &hf_cols,
        None,
    )
    .await
    {
        Err(e) if needs_paged_join(&e) => return Ok(None),
        Err(e) => return Err(e),
        Ok(b) => b,
    };
    let op = hash::Operation::Join(
        Join::Inner,
        vec![(chain.dim_key_sql, chain.header_key_sql)],
        None,
    );
    let joined = ctx
        .worker(move |b| hash::execute(keys_batch, hf_batch, op, b))
        .await?;
    tracing::debug!("distributed filtered colocated chain (preserved dim)");
    Ok(Some((joined, false)))
}

#[cfg(test)]
pub(crate) fn debug_matches_filtered_local(left: &RelPlan, right: &RelPlan, equi_pairs: &[Pair]) -> Option<bool> {
    let chain = extract_filtered_dim_chain(left, right, equi_pairs)?;
    Some(chain.dim_key_unique)
}

#[cfg(test)]
pub(crate) fn debug_preserved_dim_plan(left: &RelPlan, right: &RelPlan, equi_pairs: &[Pair]) -> Option<RelPlan> {
    let chain = extract_filtered_dim_chain(left, right, equi_pairs)?;
    chain.orig_dim_left
}

#[cfg(test)]
pub(crate) fn debug_rewrite_without_ctx(
    input: &RelPlan,
    stmt: &str,
    qos: &simpledb_sql::QueryQos,
) -> Option<(RelPlan, Option<String>)> {
    let q = query(stmt)?;
    let s = select(&q)?;
    if groups(s)?.is_empty() || s.selection.is_some() {
        return None;
    }
    // Use `carry_in_aggs_core` via a dummy check: invoke group_reuse test helper directly.
    group_reuse::debug_carry_in_aggs(input, &q, qos)
}
