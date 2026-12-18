use super::*;

struct PeerPlan<'a> {
    fact: LeafRef<'a>,
    scan: CellScanSpec,
    group: usize,
    peer: usize,
    predicate: String,
    dimension: RelPlan,
    dim_join: Vec<Pair>,
    parent: &'a RelPlan,
    parent_join: Vec<Pair>,
}

// Compare predicates by physical column, independent of the three aliases.
// Restrict the initial rule to a deterministic comparison of two columns.
fn comparison(leaf: &LeafRef<'_>) -> Option<(usize, Op, usize)> {
    let [filter] = leaf.scan.filters() else {
        return None;
    };
    let e = parse_single_expr(filter).ok()?;
    let Expr::BinaryOp { left, op, right } = &*e else {
        return None;
    };
    if !matches!(
        op,
        Op::Lt | Op::Gt | Op::LtEq | Op::GtEq | Op::Eq | Op::NotEq
    ) {
        return None;
    }
    let resolve = |e: &Expr| {
        let id = match e {
            Expr::Identifier(i) => i,
            Expr::CompoundIdentifier(ids)
                if ids.len() == 2 && ids[0].value.eq_ignore_ascii_case(leaf.scan.alias()) =>
            {
                &ids[1]
            }
            _ => return None,
        };
        let i = leaf.meta.schema.column_index(&id.value)?;
        leaf.meta.schema.columns[i].generated.is_none().then_some(i)
    };
    Some((resolve(left)?, op.clone(), resolve(right)?))
}

fn exists(
    p: &RelPlan,
    negative: bool,
) -> Option<(&RelPlan, LeafRef<'_>, &str, &str, usize, usize)> {
    let RelPlan::SemiAntiJoin {
        outer,
        inner,
        kind:
            SemiAntiKind::CorrelatedExists {
                corr_eqs_sql,
                inequalities,
                negated,
            },
    } = p
    else {
        return None;
    };
    let [(outer_key, key)] = corr_eqs_sql.as_slice() else {
        return None;
    };
    let [(outer_peer, peer)] = inequalities.as_slice() else {
        return None;
    };
    let (base, q) = projection(inner)?;
    let leaf = extract_leaf(base)?;
    let s = select(&q)?;
    if *negated != negative || !groups(s)?.is_empty() || s.having.is_some() {
        return None;
    }
    let [
        SelectItem::ExprWithAlias { expr: k, alias: a },
        SelectItem::ExprWithAlias { expr: v, alias: b },
    ] = s.projection.as_slice()
    else {
        return None;
    };
    if a.value != *key || b.value != *peer {
        return None;
    }
    let (ki, pi) = (signed(&sql(k), &leaf)?, signed(&sql(v), &leaf)?);
    Some((outer, leaf, outer_key, outer_peer, ki, pi))
}

fn plan(p: &RelPlan) -> Option<PeerPlan<'_>> {
    let (semi, filtered, k1, p1, i1, j1) = exists(p, true)?;
    let (base, all, k2, p2, i2, j2) = exists(semi, false)?;
    let (prev, region, [(dr, rk)]) = inner(base)? else {
        return None;
    };
    let (prev, dim, [(fp, dk)]) = inner(prev)? else {
        return None;
    };
    let (parent, detail, [(hk, fk)]) = inner(prev)? else {
        return None;
    };
    let (h, f, d, r) = (
        extract_leaf(parent)?,
        extract_leaf(detail)?,
        extract_leaf(dim)?,
        extract_leaf(region)?,
    );
    if !same_table(&f, &all)
        || !same_table(&f, &filtered)
        || !all.scan.filters().is_empty()
        || f.cols.len() != 2
        || ![&h, &d, &r].into_iter().all(deterministic)
        || r.scan.filters().is_empty()
    {
        return None;
    }
    let pred = comparison(&f)?;
    if comparison(&filtered)? != pred {
        return None;
    }
    pk(hk, &h)?;
    pk(dk, &d)?;
    pk(rk, &r)?;
    signed(dr, &d)?;
    let (i, j) = (signed(fk, &f)?, signed(fp, &f)?);
    if i == j
        || [i1, i2, signed(k1, &f)?, signed(k2, &f)?] != [i; 4]
        || [j1, j2, signed(p1, &f)?, signed(p2, &f)?] != [j; 4]
    {
        return None;
    }
    let schema = &f.meta.schema;
    let partition = schema.partition.as_ref()?.partition_columns();
    if schema.pk_col_indices().first() != Some(&i)
        || partition.len() != 1
        || schema.column_index(partition[0]) != Some(i)
        || [i, j].iter().any(|&idx| schema.columns[idx].nullable)
    {
        return None;
    }
    let mut scan = scan_spec(f.scan, CellAccess::Full, vec![]);
    scan.filters.clear();
    for ci in [pred.0, pred.2] {
        if !scan.columns.contains(&ci) {
            scan.columns.push(ci)
        }
    }
    // CompiledJoinScan projects in place and requires sorted physical columns.
    scan.columns.sort_unstable();
    let group = scan.columns.binary_search(&i).ok()?;
    let peer = scan.columns.binary_search(&j).ok()?;
    let predicate = f.scan.filters()[0].clone();
    let dimension = joined(dim.clone(), region.clone(), vec![(dr.clone(), rk.clone())]);
    Some(PeerPlan {
        fact: f,
        scan,
        group,
        peer,
        predicate,
        dimension,
        dim_join: vec![(fp.clone(), dk.clone())],
        parent,
        parent_join: vec![(hk.clone(), fk.clone())],
    })
}

pub(in crate::dist_rel) async fn try_peer_groups(
    ctx: &BatchContext<'_>,
    input: &RelPlan,
    stmt: &str,
    values: &HashMap<String, Datum>,
) -> DbResult<Option<(Batch, bool)>> {
    let Some(p) = plan(input) else {
        return Ok(None);
    };
    let Some(q) = query(stmt) else {
        return Ok(None);
    };
    if grouped(&q).is_none() {
        return Ok(None);
    }
    let dim = ctx.eval(p.dimension).await?;
    let Some(rows) = dim
        .run
        .mem_rows()
        .filter(|r| r.len() <= MAX_BATCH_LOOKUP_KEYS)
    else {
        return Ok(None);
    };
    let Some(idx) = col(&p.dim_join[0].1, &dim.cols) else {
        return Ok(None);
    };
    let mut allowed = Vec::with_capacity(rows.len());
    for row in rows {
        let Datum::Int64(k) = row[idx] else {
            return Ok(None);
        };
        allowed.push(k)
    }
    allowed.sort_unstable();
    allowed.dedup();
    let stage = CellStage::PeerGroups {
        group: p.group,
        peer: p.peer,
        predicate_sql: p.predicate,
        allowed,
    };
    let cells = p
        .fact
        .meta
        .schema
        .partition
        .as_ref()
        .unwrap()
        .distinct_cell_ids();
    let outs = match fanout_uniform(ctx, p.fact.meta, None, cells, p.scan, vec![stage]).await {
        Err(e) if needs_paged_join(&e) => return Ok(None),
        result => result?,
    };
    let detail = collect_rows_batch(ctx, p.fact.cols.to_vec(), outs)?;
    tracing::debug!(rows = detail.run.count, "distributed peer groups closed");
    let op = hash::Operation::Join(Join::Inner, p.dim_join, None);
    let build = ctx
        .worker(move |b| hash::execute(detail, dim, op, b))
        .await?;
    let op = hash::Operation::Join(Join::Inner, p.parent_join, None);
    let Some(jp) = join_params_from_op(&op) else {
        return Ok(None);
    };
    let Some(parent) = extract_leaf(p.parent) else {
        return Ok(None);
    };
    let cols = join_out_cols(parent.cols, &build.cols, jp.kind);
    let (result, aggregated) = join_built(
        ctx,
        build,
        p.parent.clone(),
        true,
        op,
        jp,
        Some((stmt, values)),
    )
    .await?;
    let result = if aggregated {
        router_projection(result, &cols, stmt, values)?
    } else {
        result
    };
    Ok(Some((result, aggregated)))
}
