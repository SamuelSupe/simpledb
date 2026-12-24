//! Reuse complete groups and restrict their input before aggregation.
use super::*;

// Resolve aggregate arguments in their own scopes. The same base table
// may have different aliases inside and outside the subquery.
fn sum_input(e: &Expr, leaf: &LeafRef<'_>) -> Option<usize> {
    let Expr::Function(fun) = e else { return None };
    let sqlparser::ast::FunctionArguments::List(args) = &fun.args else {
        return None;
    };
    use sqlparser::ast::{FunctionArg, FunctionArgExpr};
    let [FunctionArg::Unnamed(FunctionArgExpr::Expr(arg))] = args.args.as_slice() else {
        return None;
    };
    if !sql(e).eq_ignore_ascii_case(&format!("sum({})", sql(arg))) {
        return None;
    }
    col(&sql(arg), leaf.cols)
}

// Each complete, unfiltered detail group contributes exactly once per
// matching parent. Reuse its exact SUM and retain the outer GROUP BY and
// original select list so labels, final sort and limits are unchanged.
pub(super) fn carry_sum(ctx: &BatchContext<'_>, p: &RelPlan, q: &Query) -> Option<Rewrite> {
    let (prev, detail, [(parent_key, fk)]) = inner(p)? else {
        return None;
    };
    let (semi, dim, [(from_parent, dim_key)]) = inner(prev)? else {
        return None;
    };
    let (parent, agg, member) = in_filter(semi)?;
    let (source, mut aq) = projection(agg)?;
    let (h, d, f, g) = (
        extract_leaf(parent)?,
        extract_leaf(dim)?,
        extract_leaf(detail)?,
        extract_leaf(source)?,
    );
    pk(parent_key, &h)?;
    pk(member, &h)?;
    pk(dim_key, &d)?;
    signed(from_parent, &h)?;
    if !same_table(&f, &g)
        || !f.scan.filters().is_empty()
        || !g.scan.filters().is_empty()
        || f.cols.len() != 2
        || !deterministic(&h)
        || !deterministic(&d)
    {
        return None;
    }
    let SetExpr::Select(s) = aq.body.as_mut() else {
        return None;
    };
    let [key] = groups(s)? else { return None };
    let [projected_key] = s.projection.as_slice() else {
        return None;
    };
    if item(projected_key)? != key || signed(&sql(key), &g)? != signed(fk, &f)? {
        return None;
    }
    let Expr::BinaryOp {
        left,
        op: Op::Gt | Op::GtEq | Op::Lt | Op::LtEq,
        right,
    } = s.having.as_ref()?
    else {
        return None;
    };
    if !matches!(&**right, Expr::Value(_)) {
        return None;
    }
    let sum = left.as_ref();
    let outer = select(q)?;
    let (mut found, mut qty) = (false, None);
    for it in &outer.projection {
        let e = item(it)?;
        if !touches(e, f.cols) {
            if !matches!(e, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) {
                return None;
            }
            continue;
        }
        if found {
            return None;
        }
        found = true;
        let ci = sum_input(e, &f)?;
        if f.scan.columns()[ci] != g.scan.columns()[sum_input(sum, &g)?]
            || f.scan.columns()[ci] == signed(fk, &f)?
            || !matches!(
                f.cols[ci].data_type,
                DataType::Decimal { .. } | DataType::Int | DataType::BigInt
            )
        {
            return None;
        }
        qty = Some(f.cols[ci].name.clone());
    }
    if groups(outer)?.iter().any(|e| touches(e, f.cols))
        || touches(&q.order_by, f.cols)
        || !groups(outer)?.iter().any(|e| pk(&sql(e), &h).is_some())
    {
        return None;
    }
    s.projection.push(SelectItem::ExprWithAlias {
        expr: sum.clone(),
        alias: Ident::new("__total"),
    });
    let rows = alias(
        projected(source.clone(), &aq),
        f.scan.alias(),
        vec![f.cols[col(fk, f.cols)?].name.clone(), qty?],
    );
    let joined_parent = joined(rows, parent.clone(), vec![(fk.clone(), parent_key.clone())]);
    // Bind the old fused projection against its original logical input.
    // An empty, grouped merge produces only metadata, without a table read.
    let cols = [h.cols, d.cols, f.cols].concat();
    let original = try_plan_fused_agg(&cols, &sql(q), &HashMap::new()).ok()??;
    let output = merge_fused_partial_agg(&original, Vec::new(), &ctx.budget.qos)
        .ok()?
        .cols;
    tracing::debug!("distributed HAVING aggregate reused");
    let input = joined(
        joined_parent,
        dim.clone(),
        vec![(from_parent.clone(), dim_key.clone())],
    );
    Some(Rewrite {
        input,
        output: Some(output),
    })
}

// A null-rejecting comparison converts this decorrelated LEFT join into
// an inner join. Filtering the complete group by a unique key is then
// equivalent to applying IN after the join.
pub(super) fn restrict_groups(p: &RelPlan, q: &Query) -> Option<RelPlan> {
    let (outer, keys, member) = in_filter(p)?;
    let RelPlan::HashJoin {
        left,
        right,
        join_type: Join::Left,
        equi_pairs_sql: pairs,
        residual_on_sql: None,
    } = outer
    else {
        return None;
    };
    let RelPlan::ReAlias {
        input,
        alias: name,
        scalar_group_key: Some(first),
        ..
    } = right.as_ref()
    else {
        return None;
    };
    if pairs.len() < 2 || &pairs[0].1 != first {
        return None;
    }
    let (detail, aq) = projection(input)?;
    let (dim, kq) = projection(keys)?;
    let (h, f, d) = (
        extract_leaf(left)?,
        extract_leaf(detail)?,
        extract_leaf(dim)?,
    );
    let (a, k) = (select(&aq)?, select(&kq)?);
    let [it] = k.projection.as_slice() else {
        return None;
    };
    let key = sql(item(it)?);
    pk(&key, &d)?;
    if !groups(k)?.is_empty()
        || k.having.is_some()
        || d.scan.filters().is_empty()
        || a.having.is_some()
        || !deterministic(&d)
        || !deterministic(&f)
        || !deterministic(&h)
        || d.scan.alias().eq_ignore_ascii_case(f.scan.alias())
        || touches(&*aq, d.cols)
        || a.projection.len() != pairs.len() + 1
        || groups(a)?.len() != pairs.len()
    {
        return None;
    }
    let SelectItem::ExprWithAlias { alias: val, .. } = &a.projection[0] else {
        return None;
    };
    let Expr::BinaryOp {
        op: Op::Gt | Op::GtEq | Op::Lt | Op::LtEq | Op::Eq | Op::NotEq,
        left: lhs,
        right: rhs,
    } = select(q)?.selection.as_ref()?
    else {
        return None;
    };
    if sql(&**rhs) != format!("{name}.{val}") || col(&sql(&**lhs), h.cols).is_none() {
        return None;
    }
    let mut chosen = None;
    let mut positions = vec![];
    for ((l, r), (it, group)) in pairs.iter().zip(a.projection[1..].iter().zip(groups(a)?)) {
        let SelectItem::ExprWithAlias { expr, alias: out } = it else {
            return None;
        };
        if expr != group || r != &format!("{name}.{out}") {
            return None;
        }
        let pos = signed(l, &h)?;
        signed(&sql(group), &f)?;
        if pos == signed(member, &h)? {
            chosen = Some(sql(group))
        }
        positions.push(pos);
    }
    if positions != h.meta.schema.pk_col_indices() {
        return None;
    }
    let filtered = joined(dim.clone(), detail.clone(), vec![(key, chosen?)]);
    let small = alias(projected(filtered, &aq), name, vec![]);
    tracing::debug!("distributed group input restricted by unique keys");
    Some(joined(
        small,
        (**left).clone(),
        pairs.iter().map(|(l, r)| (r.clone(), l.clone())).collect(),
    ))
}

// The detail side has already been joined against a unique dimension.
// Its in-memory rows form complete groups at this snapshot. Remap physical
// column positions and aggregate globally, never average partial means.
pub(in crate::dist_rel::pushdown) fn reuse_map(
    left: &RelPlan,
    outer_key: &str,
    input: &RelPlan,
) -> Option<(Vec<RelCol>, Vec<usize>, String)> {
    let (a, b, [(ak, bk)]) = inner(left)? else {
        return None;
    };
    let (base, q) = projection(input)?;
    let (a, b, g) = (extract_leaf(a)?, extract_leaf(b)?, extract_leaf(base)?);
    let (d, dk, f, fk, offset) = if same_table(&b, &g) {
        (&a, ak, &b, bk, a.cols.len())
    } else if same_table(&a, &g) {
        (&b, bk, &a, ak, 0)
    } else {
        return None;
    };
    pk(dk, d)?;
    pk(outer_key, d)?;
    let [group] = groups(select(&q)?)? else {
        return None;
    };
    if !f.scan.filters().is_empty()
        || !g.scan.filters().is_empty()
        || !deterministic(d)
        || signed(fk, f)? != signed(&sql(group), &g)?
    {
        return None;
    }
    let map = g
        .scan
        .columns()
        .iter()
        .map(|c| {
            f.scan
                .columns()
                .iter()
                .position(|i| i == c)
                .map(|i| i + offset)
        })
        .collect::<Option<Vec<_>>>()?;
    Some((g.cols.to_vec(), map, sql(&*q)))
}

pub(in crate::dist_rel::pushdown) async fn reuse_groups(
    ctx: &BatchContext<'_>,
    l: &Batch,
    alias: &str,
    map: Option<(Vec<RelCol>, Vec<usize>, String)>,
) -> DbResult<Option<Batch>> {
    let (Some((cols, map, stmt)), Some(rows)) = (map, l.run.mem_rows()) else {
        return Ok(None);
    };
    if rows.is_empty()
        || rows.len() > MAX_BATCH_LOOKUP_KEYS
        || l.run.bytes > MAX_BROADCAST_BUILD_BYTES
    {
        return Ok(None);
    }
    let mut detail = Batch::empty(cols, &ctx.budget)?;
    for row in rows {
        detail
            .run
            .push_owned(map.iter().map(|&i| row[i].clone()).collect())?;
    }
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
