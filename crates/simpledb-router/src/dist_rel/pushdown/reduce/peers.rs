//! General self-semi/anti-join group-peer pushdown over arbitrary join trees.
//!
//! Collapses one or both correlated peer tests (`EXISTS` other peer, `NOT EXISTS`
//! other qualifying peer) on `(group_key =, peer_key !=)` into a single PK-ordered
//! `CellStage::PeerGroups` scan on the target partitioned leaf, preserving arbitrary
//! surrounding joins, extra projected columns, and optional peer-dimension `allowed`
//! pruning.
use super::*;
use std::collections::HashSet;
use std::future::Future;
use std::pin::Pin;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Branch {
    Left,
    Right,
    Outer,
}

struct ExistsLayer<'a> {
    leaf: LeafRef<'a>,
    outer_key: &'a str,
    outer_peer: &'a str,
    group_phys: usize,
    peer_phys: usize,
    negated: bool,
}

fn parse_peer_exists<'a>(inner: &'a RelPlan, kind: &'a SemiAntiKind) -> Option<ExistsLayer<'a>> {
    let SemiAntiKind::CorrelatedExists {
        corr_eqs_sql,
        inequalities,
        negated,
    } = kind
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
    if !groups(s)?.is_empty() || s.having.is_some() || !deterministic(&leaf) {
        return None;
    }
    let [
        SelectItem::ExprWithAlias { expr: k, alias: a },
        SelectItem::ExprWithAlias { expr: v, alias: b },
    ] = s.projection.as_slice()
    else {
        return None;
    };
    let (k_expr, v_expr) = if a.value == *key && b.value == *peer {
        (k, v)
    } else if a.value == *peer && b.value == *key {
        (v, k)
    } else {
        return None;
    };
    let group_phys = signed(&sql(k_expr), &leaf)?;
    let peer_phys = signed(&sql(v_expr), &leaf)?;
    if group_phys == peer_phys {
        return None;
    }
    Some(ExistsLayer {
        leaf,
        outer_key,
        outer_peer,
        group_phys,
        peer_phys,
        negated: *negated,
    })
}

/// Collect all non-null-extended partitioned leaves in `node` along with their tree path.
fn collect_preserved_leaves<'a>(
    node: &'a RelPlan,
    path: &mut Vec<Branch>,
    out: &mut Vec<(Vec<Branch>, LeafRef<'a>)>,
) {
    if let Some(leaf) = extract_leaf(node) {
        out.push((path.clone(), leaf));
        return;
    }
    match node {
        RelPlan::HashJoin {
            left,
            right,
            join_type,
            ..
        } => match join_type {
            Join::Inner | Join::Cross => {
                path.push(Branch::Left);
                collect_preserved_leaves(left, path, out);
                path.pop();
                path.push(Branch::Right);
                collect_preserved_leaves(right, path, out);
                path.pop();
            }
            Join::Left => {
                path.push(Branch::Left);
                collect_preserved_leaves(left, path, out);
                path.pop();
            }
            Join::Right => {
                path.push(Branch::Right);
                collect_preserved_leaves(right, path, out);
                path.pop();
            }
        },
        RelPlan::SemiAntiJoin { outer, .. } => {
            path.push(Branch::Outer);
            collect_preserved_leaves(outer, path, out);
            path.pop();
        }
        _ => {}
    }
}

fn leaf_has_filter_or_semi(node: &RelPlan) -> bool {
    if let Some(l) = extract_leaf(node) {
        return !l.scan.filters().is_empty();
    }
    match node {
        RelPlan::HashJoin { left, right, .. } => {
            leaf_has_filter_or_semi(left) || leaf_has_filter_or_semi(right)
        }
        RelPlan::SemiAntiJoin { .. } => true,
        _ => false,
    }
}

/// Flatten a pure `Inner` join tree (with `residual_on_sql: None`) into its constituent
/// subtrees (leaves or non-inner opaque nodes) and equi-join edges.
fn flatten_inner_block<'a>(
    node: &'a RelPlan,
    nodes: &mut Vec<&'a RelPlan>,
    edges: &mut Vec<(usize, String, usize, String)>,
) -> Option<()> {
    fn collect<'a>(
        p: &'a RelPlan,
        nodes: &mut Vec<&'a RelPlan>,
        node_cols: &mut Vec<Vec<RelCol>>,
        edges: &mut Vec<(usize, String, usize, String)>,
    ) -> Option<Vec<usize>> {
        if let Some((l, r, pairs)) = inner(p) {
            let l_ids = collect(l, nodes, node_cols, edges)?;
            let r_ids = collect(r, nodes, node_cols, edges)?;
            for (lsql, rsql) in pairs {
                let li = l_ids
                    .iter()
                    .copied()
                    .find(|&id| col(lsql, &node_cols[id]).is_some())?;
                let ri = r_ids
                    .iter()
                    .copied()
                    .find(|&id| col(rsql, &node_cols[id]).is_some())?;
                edges.push((li, lsql.clone(), ri, rsql.clone()));
            }
            let mut all = l_ids;
            all.extend(r_ids);
            return Some(all);
        }
        let cols = plan_out_cols(p)?;
        let id = nodes.len();
        nodes.push(p);
        node_cols.push(cols);
        Some(vec![id])
    }
    let mut node_cols = Vec::new();
    collect(node, nodes, &mut node_cols, edges)?;
    Some(())
}

/// Build a connected `RelPlan` for a subset `comp` of flattened inner-block nodes.
fn build_component_plan(
    nodes: &[&RelPlan],
    edges: &[(usize, String, usize, String)],
    comp: &[usize],
) -> Option<RelPlan> {
    if comp.is_empty() {
        return None;
    }
    if comp.len() == 1 {
        return Some(nodes[comp[0]].clone());
    }
    // Start from a filtered node if available, otherwise the first node in the component.
    let start = comp
        .iter()
        .copied()
        .find(|&i| leaf_has_filter_or_semi(nodes[i]))
        .unwrap_or(comp[0]);
    let mut placed = vec![start];
    let mut plan = nodes[start].clone();
    while placed.len() < comp.len() {
        let mut next_pick = None;
        for &cand in comp {
            if placed.contains(&cand) {
                continue;
            }
            let mut pairs = Vec::new();
            for (u, u_sql, v, v_sql) in edges {
                if placed.contains(u) && *v == cand {
                    pairs.push((u_sql.clone(), v_sql.clone()));
                } else if placed.contains(v) && *u == cand {
                    pairs.push((v_sql.clone(), u_sql.clone()));
                }
            }
            if !pairs.is_empty() {
                next_pick = Some((cand, pairs));
                break;
            }
        }
        let (cand, pairs) = next_pick?;
        placed.push(cand);
        plan = joined(plan, nodes[cand].clone(), pairs);
    }
    Some(plan)
}

struct PeerPlan<'a> {
    base: &'a RelPlan,
    fact_path: Vec<Branch>,
    fact: LeafRef<'a>,
    scan: CellScanSpec,
    group: usize,
    peer: usize,
    peer_phys: usize,
    predicate_sql: String,
    require_other_peer: bool,
    forbid_other_qualifying_peer: bool,
    qualifying_predicate_sql: Option<String>,
    require_predicate_sql: Option<String>,
    output_cols: Vec<usize>,
    remaining_semi_antis: Vec<(&'a RelPlan, &'a SemiAntiKind)>,
}

fn plan(input: &RelPlan) -> Option<PeerPlan<'_>> {
    // 1. Peel top-level SemiAntiJoin layers (preserving bottom-to-top application order).
    let mut layers: Vec<(&RelPlan, &SemiAntiKind)> = Vec::new();
    let mut cur = input;
    while let RelPlan::SemiAntiJoin { outer, inner, kind } = cur {
        layers.push((inner.as_ref(), kind));
        cur = outer.as_ref();
    }
    if layers.is_empty() {
        return None;
    }
    layers.reverse(); // Now ordered bottom-to-top (original evaluation order).
    let base = cur;

    // 2. Collect all non-null-extended partitioned leaves in `base`.
    let mut leaves = Vec::new();
    collect_preserved_leaves(base, &mut Vec::new(), &mut leaves);
    if leaves.is_empty() {
        return None;
    }

    // 3. Find a preserved leaf `f` matched by one or more self-peer SemiAntiJoin layers
    //    on the same `(group_phys, peer_phys)`.
    for (fact_path, fact) in leaves {
        if !deterministic(&fact) {
            continue;
        }
        let schema = &fact.meta.schema;
        let Some(part_spec) = schema.partition.as_ref() else {
            continue;
        };
        let partition = part_spec.partition_columns();
        if partition.len() != 1 {
            continue;
        }
        let Some(part_col_idx) = schema.column_index(partition[0]) else {
            continue;
        };
        if schema.pk_col_indices().first() != Some(&part_col_idx) {
            continue;
        }

        // Collect all layers matching `fact` on `group_phys == part_col_idx`.
        let mut target_peer_phys: Option<usize> = None;
        let mut semi_layer: Option<(usize, LeafRef<'_>)> = None;
        let mut anti_layer: Option<(usize, LeafRef<'_>)> = None;
        let mut absorbed_indices: HashSet<usize> = HashSet::new();

        for (li, (inner_plan, kind)) in layers.iter().enumerate() {
            let Some(el) = parse_peer_exists(inner_plan, kind) else {
                continue;
            };
            if !same_table(&fact, &el.leaf) || el.group_phys != part_col_idx {
                continue;
            }
            let Some(ok_phys) = signed(el.outer_key, &fact) else {
                continue;
            };
            let Some(op_phys) = signed(el.outer_peer, &fact) else {
                continue;
            };
            if ok_phys != el.group_phys || op_phys != el.peer_phys {
                continue;
            }
            if schema.columns[el.group_phys].nullable || schema.columns[el.peer_phys].nullable {
                continue;
            }
            if let Some(tp) = target_peer_phys {
                if tp != el.peer_phys {
                    continue;
                }
            } else {
                target_peer_phys = Some(el.peer_phys);
            }
            if !el.negated && semi_layer.is_none() {
                semi_layer = Some((li, el.leaf));
                absorbed_indices.insert(li);
            } else if el.negated && anti_layer.is_none() {
                anti_layer = Some((li, el.leaf));
                absorbed_indices.insert(li);
            }
        }

        let Some(peer_phys) = target_peer_phys else {
            continue;
        };
        if semi_layer.is_none() && anti_layer.is_none() {
            continue;
        }

        // 4. Normalize outer, semi, and anti predicates to `fact.scan.alias()` and collect
        //    all required physical columns.
        let mut scan_cols: Vec<usize> = fact.scan.columns().to_vec();
        for c in [part_col_idx, peer_phys] {
            if !scan_cols.contains(&c) {
                scan_cols.push(c);
            }
        }
        let target_alias = fact.scan.alias();
        let Some(outer_pred_sql) =
            normalize_leaf_filters_for_alias(&fact, target_alias, &mut scan_cols)
        else {
            continue;
        };
        let req_pred_sql = if let Some((_, ref s_leaf)) = semi_layer {
            let Some(s) = normalize_leaf_filters_for_alias(s_leaf, target_alias, &mut scan_cols)
            else {
                continue;
            };
            Some(s)
        } else {
            None
        };
        let qual_pred_sql = if let Some((_, ref a_leaf)) = anti_layer {
            let Some(s) = normalize_leaf_filters_for_alias(a_leaf, target_alias, &mut scan_cols)
            else {
                continue;
            };
            Some(s)
        } else {
            None
        };

        // CompiledJoinScan projects in place and requires strictly sorted physical columns.
        scan_cols.sort_unstable();
        scan_cols.dedup();
        let Some(group) = scan_cols.binary_search(&part_col_idx).ok() else {
            continue;
        };
        let Some(peer) = scan_cols.binary_search(&peer_phys).ok() else {
            continue;
        };
        let Some(output_cols) = fact
            .scan
            .columns()
            .iter()
            .map(|c| scan_cols.binary_search(c).ok())
            .collect::<Option<Vec<_>>>()
        else {
            continue;
        };

        let mut scan = scan_spec(fact.scan, CellAccess::Full, vec![]);
        scan.columns = scan_cols;
        scan.filters.clear();

        let require_other_peer = semi_layer.is_some();
        let forbid_other_qualifying_peer = anti_layer.is_some();
        let qualifying_predicate_sql = match qual_pred_sql {
            Some(q) if q == outer_pred_sql => None,
            Some(q) => Some(q),
            None => None,
        };
        let require_predicate_sql = req_pred_sql.filter(|s| !s.is_empty());
        let remaining_semi_antis = layers
            .into_iter()
            .enumerate()
            .filter(|(i, _)| !absorbed_indices.contains(i))
            .map(|(_, pair)| pair)
            .collect();

        return Some(PeerPlan {
            base,
            fact_path,
            fact,
            scan,
            group,
            peer,
            peer_phys,
            predicate_sql: outer_pred_sql,
            require_other_peer,
            forbid_other_qualifying_peer,
            qualifying_predicate_sql,
            require_predicate_sql,
            output_cols,
            remaining_semi_antis,
        });
    }
    None
}

type PeerEvalFuture<'a> = Pin<Box<dyn Future<Output = DbResult<(Batch, bool)>> + Send + 'a>>;

/// Recursively evaluate `node`, substituting the leaf at `path` with the already-computed
/// `detail` batch while still using `join_built` (BatchKeys/Broadcast/RF/FusedAgg) whenever
/// joining against a sibling `Leaf`.
fn eval_with_replaced_leaf<'a>(
    ctx: &'a BatchContext<'a>,
    node: &'a RelPlan,
    path: &'a [Branch],
    detail: Batch,
    top_fused: Option<(&'a str, &'a HashMap<String, Datum>)>,
) -> PeerEvalFuture<'a> {
    Box::pin(async move {
        if path.is_empty() {
            return Ok((detail, false));
        }
        match node {
            RelPlan::HashJoin {
                left,
                right,
                join_type,
                equi_pairs_sql,
                residual_on_sql,
            } => {
                let op = hash::Operation::Join(
                    *join_type,
                    equi_pairs_sql.clone(),
                    residual_on_sql.clone(),
                );
                match path[0] {
                    Branch::Left => {
                        let (l, _) =
                            eval_with_replaced_leaf(ctx, left, &path[1..], detail, None).await?;
                        if extract_leaf(right).is_some()
                            && let Some(jp) = join_params_from_op(&op)
                        {
                            let r_leaf = extract_leaf(right).unwrap();
                            let out_cols = join_out_cols(&l.cols, r_leaf.cols, jp.kind);
                            let (res, agg) = join_built(
                                ctx,
                                l,
                                (**right).clone(),
                                false,
                                op,
                                jp,
                                top_fused,
                            )
                            .await?;
                            let res = if agg && let Some((stmt, values)) = top_fused {
                                router_projection(res, &out_cols, stmt, values)?
                            } else {
                                res
                            };
                            return Ok((res, agg));
                        }
                        let r = ctx.eval((**right).clone()).await?;
                        Ok((
                            ctx.worker(move |b| hash::execute(l, r, op, b)).await?,
                            false,
                        ))
                    }
                    Branch::Right => {
                        let (r, _) =
                            eval_with_replaced_leaf(ctx, right, &path[1..], detail, None).await?;
                        if extract_leaf(left).is_some()
                            && let Some(jp) = join_params_from_op(&op)
                        {
                            let l_leaf = extract_leaf(left).unwrap();
                            let out_cols = join_out_cols(l_leaf.cols, &r.cols, jp.kind);
                            let (res, agg) = join_built(
                                ctx,
                                r,
                                (**left).clone(),
                                true,
                                op,
                                jp,
                                top_fused,
                            )
                            .await?;
                            let res = if agg && let Some((stmt, values)) = top_fused {
                                router_projection(res, &out_cols, stmt, values)?
                            } else {
                                res
                            };
                            return Ok((res, agg));
                        }
                        let l = ctx.eval((**left).clone()).await?;
                        Ok((
                            ctx.worker(move |b| hash::execute(l, r, op, b)).await?,
                            false,
                        ))
                    }
                    Branch::Outer => Err(int_err("invalid peer replacement path on HashJoin")),
                }
            }
            RelPlan::SemiAntiJoin { outer, inner, kind } if path[0] == Branch::Outer => {
                let (l, _) = eval_with_replaced_leaf(ctx, outer, &path[1..], detail, None).await?;
                let op = hash::Operation::Filter(kind.clone());
                if extract_leaf(inner).is_some()
                    && let Some(jp) = join_params_from_op(&op)
                {
                    let out_cols = l.cols.clone();
                    let (res, agg) =
                        join_built(ctx, l, (**inner).clone(), false, op, jp, top_fused).await?;
                    let res = if agg && let Some((stmt, values)) = top_fused {
                        router_projection(res, &out_cols, stmt, values)?
                    } else {
                        res
                    };
                    return Ok((res, agg));
                }
                let r = ctx.eval((**inner).clone()).await?;
                Ok((
                    ctx.worker(move |b| hash::execute(l, r, op, b)).await?,
                    false,
                ))
            }
            _ => Err(int_err("unexpected node along peer replacement path")),
        }
    })
}

async fn apply_remaining_semi_antis(
    ctx: &BatchContext<'_>,
    mut batch: Batch,
    remaining: &[(&RelPlan, &SemiAntiKind)],
) -> DbResult<Batch> {
    for &(inner_plan, kind) in remaining {
        let rhs = ctx.eval(inner_plan.clone()).await?;
        let op = hash::Operation::Filter(kind.clone());
        batch = ctx.worker(move |b| hash::execute(batch, rhs, op, b)).await?;
    }
    Ok(batch)
}

/// Try to extract a selective peer-connected dimension component from a pure `Inner` block,
/// evaluate it first to obtain a sorted `allowed: Option<Vec<i64>>` peer filter, execute
/// `CellStage::PeerGroups`, and assemble all remaining components cleanly.
async fn try_component_peer_exec(
    ctx: &BatchContext<'_>,
    p: &PeerPlan<'_>,
    q: &Query,
    stmt: &str,
    values: &HashMap<String, Datum>,
) -> DbResult<Option<(Batch, bool)>> {
    if has_wildcard(q) || inner(p.base).is_none() {
        return Ok(None);
    }
    let mut nodes: Vec<&RelPlan> = Vec::new();
    let mut edges: Vec<(usize, String, usize, String)> = Vec::new();
    if flatten_inner_block(p.base, &mut nodes, &mut edges).is_none() {
        return Ok(None);
    }
    let Some(fact_idx) = nodes.iter().position(|n| {
        extract_leaf(n).is_some_and(|l| {
            same_table(&l, &p.fact) && l.scan.alias().eq_ignore_ascii_case(p.fact.scan.alias())
        })
    }) else {
        return Ok(None);
    };

    // Partition `nodes \ {fact_idx}` into connected components using edges not touching `fact_idx`.
    let n = nodes.len();
    let mut visited = vec![false; n];
    visited[fact_idx] = true;
    let mut components: Vec<Vec<usize>> = Vec::new();
    for i in 0..n {
        if visited[i] {
            continue;
        }
        let mut comp = Vec::new();
        let mut stack = vec![i];
        visited[i] = true;
        while let Some(u) = stack.pop() {
            comp.push(u);
            for (a, _, b, _) in &edges {
                if *a == u && !visited[*b] {
                    visited[*b] = true;
                    stack.push(*b);
                } else if *b == u && !visited[*a] {
                    visited[*a] = true;
                    stack.push(*a);
                }
            }
        }
        components.push(comp);
    }

    // Look for a filtered component connected to `fact_idx` on `p.peer_phys`.
    let mut chosen_dim: Option<(usize, String)> = None;
    for (ci, comp) in components.iter().enumerate() {
        if !comp.iter().any(|&idx| leaf_has_filter_or_semi(nodes[idx])) {
            continue;
        }
        for (a, a_sql, b, b_sql) in &edges {
            if *a == fact_idx && comp.contains(b) && signed(a_sql, &p.fact) == Some(p.peer_phys) {
                chosen_dim = Some((ci, b_sql.clone()));
                break;
            }
            if *b == fact_idx && comp.contains(a) && signed(b_sql, &p.fact) == Some(p.peer_phys) {
                chosen_dim = Some((ci, a_sql.clone()));
                break;
            }
        }
        if chosen_dim.is_some() {
            break;
        }
    }
    let Some((dim_ci, dim_peer_sql)) = chosen_dim else {
        return Ok(None);
    };

    let Some(dim_plan) = build_component_plan(&nodes, &edges, &components[dim_ci]) else {
        return Ok(None);
    };
    let dim_batch = ctx.eval(dim_plan).await?;
    let Some(rows) = dim_batch
        .run
        .mem_rows()
        .filter(|r| r.len() <= MAX_BATCH_LOOKUP_KEYS)
    else {
        return Ok(None);
    };
    let Some(dim_peer_idx) = col(&dim_peer_sql, &dim_batch.cols) else {
        return Ok(None);
    };
    let mut allowed = Vec::with_capacity(rows.len());
    for row in rows {
        match row[dim_peer_idx] {
            Datum::Int64(k) => allowed.push(k),
            Datum::Null => {}
            _ => return Ok(None),
        }
    }
    allowed.sort_unstable();
    allowed.dedup();

    // Short-circuit empty allowed peer set without scanning the fact table!
    if allowed.is_empty() {
        let Some(all_cols) = plan_out_cols(p.base) else {
            return Ok(None);
        };
        return Ok(Some((Batch::empty(all_cols, &ctx.budget)?, false)));
    }

    let detail = run_peer_groups_stage(ctx, p, Some(allowed)).await?;
    let Some(detail) = detail else {
        return Ok(None);
    };

    // Join `detail` with `dim_batch` using all edges between `fact_idx` and `components[dim_ci]`.
    let mut attached: HashSet<usize> = HashSet::from([fact_idx]);
    let mut dim_pairs = Vec::new();
    for (a, a_sql, b, b_sql) in &edges {
        if *a == fact_idx && components[dim_ci].contains(b) {
            dim_pairs.push((a_sql.clone(), b_sql.clone()));
        } else if *b == fact_idx && components[dim_ci].contains(a) {
            dim_pairs.push((b_sql.clone(), a_sql.clone()));
        }
    }
    if dim_pairs.is_empty() {
        return Ok(None);
    }
    let op = hash::Operation::Join(Join::Inner, dim_pairs, None);
    let mut cur = ctx
        .worker(move |b| hash::execute(detail, dim_batch, op, b))
        .await?;
    attached.extend(components[dim_ci].iter().copied());

    // Attach all remaining components; fuse final agg if the last component is a single Leaf.
    let other_cis: Vec<usize> = (0..components.len()).filter(|&i| i != dim_ci).collect();
    let can_fuse_final = p.remaining_semi_antis.is_empty() && grouped(q).is_some() && values.is_empty();
    let mut aggregated = false;

    for (pos, ci) in other_cis.iter().copied().enumerate() {
        let is_last = pos + 1 == other_cis.len();
        let comp = &components[ci];
        let mut pairs_comp_left = Vec::new();
        let mut pairs_cur_left = Vec::new();
        for (a, a_sql, b, b_sql) in &edges {
            if attached.contains(a) && comp.contains(b) {
                pairs_comp_left.push((b_sql.clone(), a_sql.clone()));
                pairs_cur_left.push((a_sql.clone(), b_sql.clone()));
            } else if attached.contains(b) && comp.contains(a) {
                pairs_comp_left.push((a_sql.clone(), b_sql.clone()));
                pairs_cur_left.push((b_sql.clone(), a_sql.clone()));
            }
        }
        if comp.len() == 1
            && let Some(leaf) = extract_leaf(nodes[comp[0]])
            && !pairs_comp_left.is_empty()
        {
            let op = hash::Operation::Join(Join::Inner, pairs_comp_left, None);
            let Some(jp) = join_params_from_op(&op) else {
                return Ok(None);
            };
            let cols = join_out_cols(leaf.cols, &cur.cols, jp.kind);
            let fused = (is_last && can_fuse_final).then_some((stmt, values));
            let (next_cur, agg) = join_built(
                ctx,
                cur,
                nodes[comp[0]].clone(),
                true,
                op,
                jp,
                fused,
            )
            .await?;
            cur = if agg {
                router_projection(next_cur, &cols, stmt, values)?
            } else {
                next_cur
            };
            aggregated = agg;
        } else {
            let Some(comp_plan) = build_component_plan(&nodes, &edges, comp) else {
                return Ok(None);
            };
            let rhs = ctx.eval(comp_plan).await?;
            let op = if pairs_cur_left.is_empty() {
                hash::Operation::Join(Join::Cross, vec![], None)
            } else {
                hash::Operation::Join(Join::Inner, pairs_cur_left, None)
            };
            cur = ctx.worker(move |b| hash::execute(cur, rhs, op, b)).await?;
        }
        attached.extend(comp.iter().copied());
    }

    if !aggregated && !p.remaining_semi_antis.is_empty() {
        cur = apply_remaining_semi_antis(ctx, cur, &p.remaining_semi_antis).await?;
    }
    Ok(Some((cur, aggregated)))
}

async fn run_peer_groups_stage(
    ctx: &BatchContext<'_>,
    p: &PeerPlan<'_>,
    allowed: Option<Vec<i64>>,
) -> DbResult<Option<Batch>> {
    let stage = CellStage::PeerGroups {
        group: p.group,
        peer: p.peer,
        predicate_sql: p.predicate_sql.clone(),
        allowed,
        require_other_peer: p.require_other_peer,
        forbid_other_qualifying_peer: p.forbid_other_qualifying_peer,
        qualifying_predicate_sql: p.qualifying_predicate_sql.clone(),
        require_predicate_sql: p.require_predicate_sql.clone(),
        output_cols: p.output_cols.clone(),
    };
    let cells = p
        .fact
        .meta
        .schema
        .partition
        .as_ref()
        .unwrap()
        .distinct_cell_ids();
    let outs = match fanout_uniform(ctx, p.fact.meta, None, cells, p.scan.clone(), vec![stage]).await {
        Err(e) if needs_paged_join(&e) => return Ok(None),
        result => result?,
    };
    let detail = collect_rows_batch(ctx, p.fact.cols.to_vec(), outs)?;
    tracing::debug!(
        rows = detail.run.count,
        require_other = p.require_other_peer,
        forbid_other_qual = p.forbid_other_qualifying_peer,
        "distributed peer groups closed"
    );
    Ok(Some(detail))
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

    // Fast path: when a selective peer-dimension component exists in a pure inner-join block
    // (e.g. TPC-H Q21's `supplier JOIN nation`), evaluate it first to supply `allowed`.
    if let Some(res) = try_component_peer_exec(ctx, &p, &q, stmt, values).await? {
        return Ok(Some(res));
    }

    // General path: run `PeerGroups` with `allowed: None` and splice directly into `p.base`!
    let Some(detail) = run_peer_groups_stage(ctx, &p, None).await? else {
        return Ok(None);
    };
    let top_fused =
        (p.remaining_semi_antis.is_empty() && grouped(&q).is_some() && values.is_empty())
            .then_some((stmt, values));
    let (mut result, aggregated) =
        eval_with_replaced_leaf(ctx, p.base, &p.fact_path, detail, top_fused).await?;
    if !aggregated && !p.remaining_semi_antis.is_empty() {
        result = apply_remaining_semi_antis(ctx, result, &p.remaining_semi_antis).await?;
    }
    Ok(Some((result, aggregated)))
}

#[cfg(test)]
pub(crate) struct PeerPlanDebug {
    pub(crate) require_other_peer: bool,
    pub(crate) forbid_other_qualifying_peer: bool,
    pub(crate) output_cols_len: usize,
    pub(crate) distinct_qual_pred: bool,
    pub(crate) scan: CellScanSpec,
    pub(crate) stage: CellStage,
}

#[cfg(test)]
pub(crate) fn debug_inspect_peer_plan(input: &RelPlan) -> Option<PeerPlanDebug> {
    let p = plan(input)?;
    let stage = CellStage::PeerGroups {
        group: p.group,
        peer: p.peer,
        predicate_sql: p.predicate_sql.clone(),
        allowed: None,
        require_other_peer: p.require_other_peer,
        forbid_other_qualifying_peer: p.forbid_other_qualifying_peer,
        qualifying_predicate_sql: p.qualifying_predicate_sql.clone(),
        require_predicate_sql: p.require_predicate_sql.clone(),
        output_cols: p.output_cols.clone(),
    };
    Some(PeerPlanDebug {
        require_other_peer: p.require_other_peer,
        forbid_other_qualifying_peer: p.forbid_other_qualifying_peer,
        output_cols_len: p.output_cols.len(),
        distinct_qual_pred: p.qualifying_predicate_sql.is_some(),
        scan: p.scan,
        stage,
    })
}
