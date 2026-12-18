//! Conservative rewrites over bound, projected scans. A failed proof always
//! leaves the original plan available, including its paged join fallback.
use super::*;
use simpledb_sql::parser::{format_mysql_node as sql, parse_sql};
use sqlparser::ast::{
    BinaryOperator as Op, Expr, GroupByExpr, Ident, Query, Select, SelectItem, SetExpr, Statement,
    Visit, visit_expressions,
};
use std::ops::ControlFlow;

mod group_reuse;
pub(in crate::dist_rel) mod peers;
use group_reuse::{carry_sum, restrict_groups};
pub(super) use group_reuse::{reuse_groups, reuse_map};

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

fn pk(e: &str, l: &LeafRef<'_>) -> Option<()> {
    (l.meta.schema.pk_col_indices() == [signed(e, l)?]).then_some(())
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
    pub(in crate::dist_rel) output: Option<Vec<RelCol>>,
}

pub(in crate::dist_rel) fn rewrite(
    ctx: &BatchContext<'_>,
    input: &RelPlan,
    stmt: &str,
) -> Option<Rewrite> {
    let unchanged = |input| Rewrite {
        input,
        output: None,
    };
    match input {
        RelPlan::HashJoin {
            left,
            join_type: Join::Inner,
            ..
        } if inner(left).is_some() => {
            let q = query(stmt)?;
            grouped(&q)?;
            bounded_cycle(input, &q)
                .map(unchanged)
                .or_else(|| carry_sum(ctx, input, &q))
        }
        RelPlan::SemiAntiJoin {
            kind: SemiAntiKind::InSubquery { negated: false, .. },
            ..
        } => restrict_groups(input, &*query(stmt)?).map(unchanged),
        _ => None,
    }
}

// Close a join cycle from its two selective ends. The extra semi-join
// only prunes keys. Retain the full closing join to preserve multiplicity.
fn bounded_cycle(input: &RelPlan, q: &Query) -> Option<RelPlan> {
    let (prev, dim, links) = inner(input)?;
    let (prev, header, [(fk, hk)]) = inner(prev)? else {
        return None;
    };
    let (prefix, fact, [(sk, fs)]) = inner(prev)? else {
        return None;
    };
    let (d, h, f) = (
        extract_leaf(dim)?,
        extract_leaf(header)?,
        extract_leaf(fact)?,
    );
    let (_, source, _) = inner(prefix)?;
    let s = extract_leaf(source)?;
    fn safe_prefix(p: &RelPlan) -> bool {
        if let Some(l) = extract_leaf(p) {
            return deterministic(&l)
                && !l.scan.alias().eq_ignore_ascii_case("__cycle")
                && l.cols.iter().all(|c| {
                    !["id_key", "link_key"]
                        .iter()
                        .any(|k| c.name.eq_ignore_ascii_case(k))
                });
        }
        inner(p).is_some_and(|(l, r, eq)| {
            safe_prefix(l)
                && safe_prefix(r)
                && eq.iter().all(|(a, b)| {
                    [a, b].iter().all(|x| {
                        parse_single_expr(x).is_ok_and(|e| {
                            matches!(&*e, Expr::Identifier(_) | Expr::CompoundIdentifier(_))
                        })
                    })
                })
        })
    }
    if links.len() != 2
        || !safe_prefix(fact)
        || !safe_prefix(prefix)
        || !deterministic(&h)
        || !deterministic(&d)
        || h.scan.filters().is_empty()
        || !f.scan.filters().is_empty()
        || d.cols.len() != 2
        || h.cols.len() != 2
        || touches(q, h.cols)
        || touches(q, d.cols)
    {
        return None;
    }
    let (hd, dk) = links.iter().find(|(l, _)| signed(l, &h).is_some())?;
    let (sd, ds) = links.iter().find(|(l, _)| signed(l, &s).is_some())?;
    if hd == sd || dk == ds {
        return None;
    }
    pk(dk, &d)?;
    pk(hk, &h)?;
    pk(sk, &s)?;
    signed(ds, &d)?;
    signed(fk, &f)?;
    signed(fs, &f)?;
    let pruned = RelPlan::SemiAntiJoin {
        outer: Box::new(dim.clone()),
        inner: Box::new(prefix.clone()),
        kind: SemiAntiKind::CorrelatedExists {
            corr_eqs_sql: vec![(ds.clone(), sd.clone())],
            inequalities: vec![],
            negated: false,
        },
    };
    let linked = joined(pruned, header.clone(), vec![(dk.clone(), hd.clone())]);
    // Use only bound column references, with generated, qualified names.
    let narrow = query(&format!(
        "SELECT {hk} AS id_key, {ds} AS link_key FROM __in"
    ))?;
    let narrow = alias(projected(linked, &narrow), "__cycle", vec![]);
    let matched = joined(
        narrow,
        fact.clone(),
        vec![("__cycle.id_key".into(), fk.clone())],
    );
    tracing::debug!("distributed join cycle reduced before fact scan");
    Some(joined(
        matched,
        prefix.clone(),
        vec![
            (fs.clone(), sk.clone()),
            ("__cycle.link_key".into(), sd.clone()),
        ],
    ))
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

// A filtered PK dimension used only for membership can be fully represented
// by an exact runtime filter. A Bloom filter cannot eliminate the join.
pub(super) async fn filtered_local(
    ctx: &BatchContext<'_>,
    left: &RelPlan,
    right: &RelPlan,
    jp: &JoinParams,
    stmt: &str,
    scalars: &HashMap<String, Datum>,
) -> DbResult<Option<Batch>> {
    let Some((dim, header, [(dk, hk)])) = inner(left) else {
        return Ok(None);
    };
    let (Some(d), Some(h), Some(f)) =
        (extract_leaf(dim), extract_leaf(header), extract_leaf(right))
    else {
        return Ok(None);
    };
    let [(pk_sql, fk)] = jp.equi_pairs.as_slice() else {
        return Ok(None);
    };
    let Some(header_col) = signed(hk, &h) else {
        return Ok(None);
    };
    if jp.kind != CellJoinKind::Inner
        || jp.residual_on.is_some()
        || pk(dk, &d).is_none()
        || pk(pk_sql, &h).is_none()
        || signed(fk, &f).is_none()
        || d.cols.len() != 1
        || d.scan.filters().is_empty()
        || ![&d, &h, &f].into_iter().all(deterministic)
        || !are_leaves_colocated(&h, &f, &jp.equi_pairs, false)
    {
        return Ok(None);
    }
    let Some(q) = query(stmt) else {
        return Ok(None);
    };
    if grouped(&q).is_none() || touches(&*q, d.cols) {
        return Ok(None);
    }
    let cols = join_out_cols(h.cols, f.cols, jp.kind);
    let Some(agg) = try_plan_fused_agg(&cols, stmt, scalars)? else {
        return Ok(None);
    };
    let keys = ctx.eval(dim.clone()).await?;
    let Some(rows) = keys
        .run
        .mem_rows()
        .filter(|r| r.len() <= MAX_RUNTIME_FILTER_KEYS)
    else {
        return Ok(None);
    };
    let Some(rf @ RuntimeFilter::ExactI64 { .. }) = RuntimeFilter::build_from_datums(
        &h.meta.schema,
        header_col,
        d.cols[0].collation,
        rows.iter().map(|r| r[0].clone()),
    ) else {
        return Ok(None);
    };
    drop(keys);
    let right_cells = target_cells_for_scan(f.meta, f.scan)?;
    let cells = target_cells_for_scan(h.meta, h.scan)?
        .into_iter()
        .filter(|c| right_cells.contains(c))
        .collect();
    let stages = vec![
        CellStage::ColocatedJoin {
            right_scan: scan_spec(f.scan, CellAccess::Full, vec![]),
            kind: jp.kind,
            equi_pairs_sql: jp.equi_pairs.clone(),
            inequalities_sql: vec![],
            residual_on_sql: None,
            membership: false,
        },
        CellStage::FusedPartialAgg(agg.cell_spec.clone()),
    ];
    let scan = scan_spec(h.scan, CellAccess::Full, vec![rf]);
    match fanout_uniform(ctx, h.meta, Some(f.meta), cells, scan, stages).await {
        Err(e) if needs_paged_join(&e) => Ok(None),
        Err(e) => Err(e),
        Ok(outs) => {
            tracing::debug!("distributed filtered colocated aggregate");
            router_projection(collect_agg_batch(ctx, &agg, outs)?, &cols, stmt, scalars).map(Some)
        }
    }
}
