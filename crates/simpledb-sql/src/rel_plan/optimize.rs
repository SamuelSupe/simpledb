use super::*;

// Extract only necessary predicates. Retain the OR for exact rechecking, including NULL.
pub(super) fn common_terms(e: &E) -> Vec<E> {
    let E::BinaryOp { left, op: Op::Or, right } = dp::strip_nested(e) else {
        return vec![];
    };
    fn arm(e: &E) -> Vec<E> {
        if matches!(dp::strip_nested(e), E::BinaryOp { op: Op::Or, .. }) {
            return common_terms(e);
        }
        let mut terms = vec![];
        collect_and_conjuncts_norm(e, &mut terms);
        terms
    }
    let rhs = arm(right);
    arm(left)
        .into_iter()
        .filter(|x| ex::is_deterministic_expr(x) && rhs.contains(x))
        .collect()
}

// A single-table condition implied by *each* arm is safe as an additional
// filter. Keep the original predicate to enforce pairwise dependencies.
pub(super) fn local_or(e: &E, alias: &str, aliases: &HashSet<String>, owners: &HashMap<String, Vec<String>>) -> Option<E> {
    let E::BinaryOp { left, op: Op::Or, right } = dp::strip_nested(e) else {
        return None;
    };
    let arm = |term: &E| {
        let mut terms = Vec::new();
        collect_and_conjuncts_norm(term, &mut terms);
        combine_and(
            terms
                .into_iter()
                .filter_map(|t| {
                    let (refs, ambig) = expr_referenced_aliases(&t, aliases, owners, false);
                    if !ambig && refs.len() == 1 && refs.contains(alias) {
                        Some(t)
                    } else {
                        local_or(&t, alias, aliases, owners)
                    }
                })
                .collect(),
        )
    };
    Some(E::BinaryOp {
        left: Box::new(arm(left)?),
        op: Op::Or,
        right: Box::new(arm(right)?),
    })
}

// Stay within a comma-separated inner block. Keep the original order for unqualified
// wildcards, where the output layout itself is part of the query contract.
#[allow(clippy::too_many_arguments)]
pub(super) fn join_graph(
    factors: &mut Vec<(String, RelPlan)>,
    ops: &mut Vec<Jo>,
    residual: &mut Vec<E>,
    owners: &HashMap<String, Vec<String>>,
    aliases: &HashSet<String>,
    unknown: bool,
    scores: &[usize],
    reorder: bool,
) {
    if ops.is_empty() || !ops.iter().all(|op| matches!(op, Jo::CrossJoin(a::JoinConstraint::None))) {
        return;
    }
    let owner = |e: &E| {
        let (refs, ambig) = expr_referenced_aliases(e, aliases, owners, unknown);
        if ambig || refs.len() != 1 || !matches!(dp::strip_nested(e), E::Identifier(_) | E::CompoundIdentifier(_)) {
            return None;
        }
        factors.iter().position(|(al, _)| refs.contains(al))
    };
    let key = |index: usize, e: &E| {
        let Some(name) = dp::col_id_bare(e) else { return false };
        if let RelPlan::Leaf { plan, .. } = &factors[index].1
            && let DistributedPlan::DistributedSelect { meta, .. } = plan.as_ref()
        {
            return meta.schema.primary_key.len() == 1 && ieq(&meta.schema.primary_key[0], &name);
        }
        false
    };
    let mut edges = vec![];
    residual.retain(|e| {
        if let E::BinaryOp { left, op: Op::Eq, right } = dp::strip_nested(e)
            && let (Some(l), Some(r)) = (owner(left), owner(right))
            && l != r
        {
            edges.push((l, r, key(l, left) || key(r, right), e.clone()));
            false
        } else {
            true
        }
    });
    if edges.is_empty() {
        return;
    }
    let mut done = vec![false; factors.len()];
    let mut remaining: Vec<_> = std::mem::take(factors).into_iter().enumerate().collect();
    ops.clear();
    while !remaining.is_empty() {
        let pos = if reorder {
            remaining
                .iter()
                .enumerate()
                .max_by_key(|(p, (i, _))| {
                    let mut links = 0;
                    let mut unique = false;
                    for (l, r, pk, _) in &edges {
                        if (l == i && done[*r]) || (r == i && done[*l]) {
                            links += 1;
                            unique |= *pk;
                        }
                    }
                    // A PK edge bounds fanout. Joining two foreign keys first can
                    // multiply every supplier by every customer in the same region.
                    (links > 0, unique, scores[*i], links, std::cmp::Reverse(*p))
                })
                .unwrap()
                .0
        } else {
            0
        };
        let (idx, factor) = remaining.remove(pos);
        done[idx] = true;
        if !factors.is_empty() {
            let mut terms = vec![];
            edges.retain(|(l, r, _, e)| {
                if done[*l] && done[*r] {
                    terms.push(e.clone());
                    false
                } else {
                    true
                }
            });
            ops.push(match combine_and(terms) {
                Some(pred) => Jo::Inner(On(pred)),
                None => Jo::CrossJoin(a::JoinConstraint::None),
            });
        }
        factors.push(factor);
    }
}

// A scalar aggregate without GROUP BY has one value per outer key. A missing group
// must supply NULL, so use a left join even when the surrounding test is null-rejecting.
pub(super) struct ScalarJoin {
    pub keys: Vec<(E, String)>,
    pub plan: RelPlan,
}

fn same_scalar_group_domain(a: &DataType, b: &DataType) -> bool {
    matches!(
        (a, b),
        (
            DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt,
            DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt,
        ) | (
            DataType::UnsignedTinyInt
                | DataType::UnsignedSmallInt
                | DataType::UnsignedInt
                | DataType::UnsignedBigInt,
            DataType::UnsignedTinyInt
                | DataType::UnsignedSmallInt
                | DataType::UnsignedInt
                | DataType::UnsignedBigInt,
        ) | (
            DataType::Varchar(_) | DataType::Text,
            DataType::Varchar(_) | DataType::Text
        ) | (DataType::Date, DataType::Date)
            | (DataType::Timestamp, DataType::Timestamp)
            | (DataType::DateTime, DataType::DateTime)
            | (DataType::Boolean, DataType::Boolean)
            | (DataType::Decimal { .. }, DataType::Decimal { .. })
            | (DataType::Blob, DataType::Blob)
    )
}

fn resolve_col_from_tables(
    tables: &[(String, Arc<simpledb_catalog::TableSchema>)],
    expr: &E,
) -> Option<(DataType, Collation)> {
    match dp::strip_nested(expr) {
        E::Identifier(id) => {
            let mut found = None;
            for (_, sch) in tables {
                if let Some(ci) = sch.column_index(&id.value) {
                    if found.is_some() {
                        return None;
                    }
                    let c = &sch.columns[ci];
                    found = Some((c.data_type.clone(), c.collation));
                }
            }
            found
        }
        E::CompoundIdentifier(parts) if parts.len() == 2 => {
            let tbl = &parts[0].value;
            let col = &parts[1].value;
            let (_, sch) = tables.iter().find(|(al, _)| al.eq_ignore_ascii_case(tbl))?;
            let ci = sch.column_index(col)?;
            let c = &sch.columns[ci];
            Some((c.data_type.clone(), c.collation))
        }
        _ => None,
    }
}

fn collect_inner_schemas(
    c: PlanCtx<'_>,
    sel: &a::Select,
    ctes: &CteScope,
) -> Option<Vec<(String, Arc<simpledb_catalog::TableSchema>)>> {
    let mut out = Vec::new();
    let mut push_tf = |tf: &Tf| -> Option<()> {
        let Tf::Table { name, alias, .. } = tf else {
            return None;
        };
        if is_cte_table(name, ctes).is_some() {
            return None;
        }
        let (db, tbl) = resolve_db_and_table(c.1, name).ok()?;
        let meta = c.2.get_cached(c.0, &db, &tbl)?;
        let al = alias
            .as_ref()
            .map(|a| ident_name(&a.name))
            .unwrap_or_else(|| object_name_last(name));
        out.push((al, Arc::new(meta.schema.clone())));
        Some(())
    };
    for twj in &sel.from {
        push_tf(&twj.relation)?;
        for j in &twj.joins {
            push_tf(&j.relation)?;
        }
    }
    Some(out)
}

pub(super) fn scalar_join(
    c: PlanCtx<'_>,
    sq: &a::Query,
    outer: &HashSet<String>,
    names: &HashSet<String>,
    outer_tables: &[(String, Arc<simpledb_catalog::TableSchema>)],
    ctes: &CteScope,
    id: usize,
) -> DbResult<Option<(ScalarJoin, E)>> {
    let Se::Select(sel) = sq.body.as_ref() else { return Ok(None) };
    if sq.with.is_some()
        || sq.limit_clause.is_some()
        || sq.fetch.is_some()
        || sq.order_by.is_some()
        || sel.having.is_some()
        || sel.distinct.is_some()
        || sel.projection.len() != 1
        || !matches!(&sel.group_by,a::GroupByExpr::Expressions(g,m) if g.is_empty()&&m.is_empty())
        || crate::window::projection_has_window(&sel.projection)
    {
        return Ok(None);
    }
    let (ia, ic, unk) = collect_inner_aliases_and_cols(c, sel, ctes)?;
    let Some(inner_tables) = collect_inner_schemas(c, sel, ctes) else {
        return Ok(None);
    };
    let Some(w) = &sel.selection else { return Ok(None) };
    let tag = format!("__smdb_group_{id}");
    if unk || outer.contains(&tag) {
        return Ok(None);
    }
    let (mut keys, mut local, mut conjs) = (vec![], vec![], vec![]);
    collect_and_conjuncts_norm(w, &mut conjs);
    let is_outer = |e: &E| expr_refs_outer(e, outer, names, &ia, &ic, unk);
    let is_inner = |e: &E| expr_refs_inner(e, &ia, &ic, unk);
    for term in conjs {
        if !is_outer(&term) {
            local.push(term);
            continue;
        }
        let E::BinaryOp { left, op: Op::Eq, right } = dp::strip_nested(&term) else {
            return Ok(None);
        };
        let (o, i) = if is_outer(left) { (left, right) } else { (right, left) };
        if is_inner(o)
            || is_outer(i)
            || !is_inner(i)
            || ![o, i]
                .iter()
                .all(|x| matches!(x.as_ref(), E::Identifier(_) | E::CompoundIdentifier(_)))
        {
            return Ok(None);
        }
        // I-SCALAR-GROUP-KEY-INJ: Decorrelating into `LEFT JOIN (... GROUP BY c.k) ON p.k = c.k`
        // preserves 1-to-1 scalar cardinality ONLY when inner `c.k` and outer `p.k` induce the
        // exact same equivalence relation (identical collation and same type domain).
        let (Some((o_dt, o_coll)), Some((i_dt, i_coll))) = (
            resolve_col_from_tables(outer_tables, o),
            resolve_col_from_tables(&inner_tables, i),
        ) else {
            return Ok(None);
        };
        if o_coll != i_coll || !same_scalar_group_domain(&o_dt, &i_dt) {
            return Ok(None);
        }
        keys.push(((**o).clone(), (**i).clone()));
    }
    if keys.is_empty() {
        return Ok(None);
    }
    let mut grouped = (**sel).clone();
    grouped.selection = combine_and(local);
    let (Si::UnnamedExpr(value) | Si::ExprWithAlias { expr: value, .. }) = &sel.projection[0] else {
        return Ok(None);
    };
    // Restrict this rule to aggregates (or constant * aggregate) that are NULL on empty input.
    let agg = match dp::strip_nested(value) {
        E::BinaryOp {
            left,
            op: Op::Multiply,
            right,
        } if matches!(left.as_ref(), E::Value(_)) => right.as_ref(),
        e => e,
    };
    let E::Function(f) = agg else { return Ok(None) };
    if !matches!(
        object_name_last(&f.name).to_ascii_uppercase().as_str(),
        "AVG" | "SUM" | "MIN" | "MAX"
    ) || expr_contains_any_subquery_pub(&grouped)
        || !ex::is_deterministic_expr(value)
        || query_references_outer(
            c,
            &make_query_from_body(Se::Select(Box::new(grouped.clone()))),
            outer,
            names,
            ctes,
        )?
    {
        return Ok(None);
    }
    grouped.group_by = a::GroupByExpr::Expressions(keys.iter().map(|(_, i)| i.clone()).collect(), vec![]);
    let result_name = format!("{tag}_value");
    if names.contains(&result_name) {
        return Ok(None);
    }
    grouped.projection = vec![Si::ExprWithAlias {
        expr: value.clone(),
        alias: a::Ident::new(&result_name),
    }];
    let mut pairs = vec![];
    for (pos, (o, i)) in keys.into_iter().enumerate() {
        let name = format!("{tag}_key{pos}");
        if names.contains(&name) {
            return Ok(None);
        }
        grouped.projection.push(Si::ExprWithAlias {
            expr: i,
            alias: a::Ident::new(&name),
        });
        pairs.push((o, format!("{tag}.{name}")));
    }
    let input = plan_rel_query(c, &make_query_from_body(Se::Select(Box::new(grouped))), ctes)?;
    let val = E::CompoundIdentifier(vec![a::Ident::new(&tag), a::Ident::new(result_name)]);
    let plan = RelPlan::ReAlias {
        input: Box::new(input),
        alias: tag,
        col_aliases: vec![],
        scalar_group_key: pairs.first().map(|p| p.1.clone()),
    };
    Ok(Some((ScalarJoin { keys: pairs, plan }, val)))
}
