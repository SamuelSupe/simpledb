//! Stage 3: Distributed physical pushdown strategies over unified `CellTask` coprocessor.
//!
//! Covers:
//! 1. `ColocatedJoin` (+ optional `FusedPartialAgg`) when two partitioned leaves share an identical
//!    `PartitionSpec` on compatible equi-join partition keys (TPC-H Q3, Q4, Q12).
//! 2. `BroadcastHashJoin` (+ optional `FusedPartialAgg`) when one join side fits within `<= 8 MiB`
//!    and `<= 50k` rows while respecting outer-join preservation semantics (TPC-H Q5, Q7, Q8, Q14, Q19).
//! 3. Routed `BatchKeys` multi-point PK lookup (`<= 8,192` keys) via `mvcc_multi_get` (TPC-H Q18).
//! 4. `RuntimeFilter` pushdown (`ExactI64` / `ExactStrBin` / `Bloom64`, `<= 65,536` keys) directly
//!    into Cell raw-byte scans (TPC-H Q17).
//! 5. `StreamingGroupAgg` (O(1) RAM) when `GROUP BY` matches a partitioned table's PK prefix
//!    containing all partition columns (TPC-H Q18).

use super::{Batch, BatchContext, hash};
use crate::dist_txn::{DistributedRuntime, StagedMap, meta_target};
use crate::int_err;
use bytes::Bytes;
use futures::stream::{self, StreamExt};
use simpledb_catalog::GlobalTableMeta;
use simpledb_common::{Collation, DataType, Datum, DbResult, codec};
use simpledb_server::internal_dist::wire::{DistReadOp, DistRpcResp};
use simpledb_sql::cell_task::{
    CELL_TASK_VERSION, CellAccess, CellJoinKind, CellScanSpec, CellStage, CellTaskOutput,
    CellTaskSpec, FusedAggPlan, MAX_BATCH_LOOKUP_KEYS, MAX_BROADCAST_BUILD_BYTES,
    MAX_BROADCAST_BUILD_ROWS, MAX_RUNTIME_FILTER_KEYS, RuntimeFilter, extract_safe_cell_having,
    merge_fused_partial_agg, try_plan_fused_agg,
};
use simpledb_sql::dist_cell::join::JoinScan;
use simpledb_sql::dist_plan::{DistributedPlan, ShuffleJoinType as Join, prune_placements_for_filters};
use simpledb_sql::expr::{self as ex, combine_collation};
use simpledb_sql::rel_plan::{RelCol, RelPlan, RelTable, SemiAntiKind};
use simpledb_sql::row_io::parse_single_expr;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

const MAX_CELL_TASK_CONCURRENCY: usize = 16;

pub(super) struct LeafRef<'a> {
    pub(super) meta: &'a Arc<GlobalTableMeta>,
    pub(super) scan: &'a JoinScan,
    pub(super) cols: &'a [RelCol],
}

pub(super) fn extract_leaf(node: &RelPlan) -> Option<LeafRef<'_>> {
    if let RelPlan::Leaf {
        plan,
        scan: Some(scan),
        out_cols: Some(cols),
    } = node
        && let DistributedPlan::DistributedSelect { meta, .. } = plan.as_ref()
        && meta.schema.partition.is_some()
    {
        return Some(LeafRef { meta, scan, cols });
    }
    None
}

pub(super) fn has_staged_overlay(staged: Option<&StagedMap>, meta: &GlobalTableMeta) -> bool {
    let Some(st) = staged else {
        return false;
    };
    let Some(spec) = meta.schema.partition.as_ref() else {
        return false;
    };
    for cid in spec.distinct_cell_ids() {
        if !DistributedRuntime::collect_overlay(st, &meta.db_name, &meta.schema.name, &cid).is_empty() {
            return true;
        }
    }
    false
}

fn target_cells_for_scan(meta: &GlobalTableMeta, scan: &JoinScan) -> DbResult<Vec<String>> {
    let pruned = prune_placements_for_filters(&meta.schema, scan.alias(), scan.filters())?;
    let cells: BTreeSet<String> = pruned.into_iter().map(|p| p.cell_id).collect();
    Ok(cells.into_iter().collect())
}

fn scan_spec_from_join_scan(scan: &JoinScan, access: CellAccess, runtime_filters: Vec<RuntimeFilter>) -> CellScanSpec {
    CellScanSpec {
        alias: scan.alias().to_owned(),
        columns: scan.columns().to_vec(),
        filters: scan.filters().to_vec(),
        access,
        runtime_filters,
    }
}

/// Check if two data types + collations produce identical partition routing hashes/ranges for all equal values.
fn routing_key_compatible(a_dt: &DataType, a_coll: Collation, b_dt: &DataType, b_coll: Collation) -> bool {
    let signed = |d: &DataType| matches!(d, DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt);
    let unsigned = |d: &DataType| {
        matches!(
            d,
            DataType::UnsignedTinyInt | DataType::UnsignedSmallInt | DataType::UnsignedInt | DataType::UnsignedBigInt
        )
    };
    if signed(a_dt) && signed(b_dt) {
        return true;
    }
    if unsigned(a_dt) && unsigned(b_dt) {
        return true;
    }
    if matches!(a_dt, DataType::Date) && matches!(b_dt, DataType::Date) {
        return true;
    }
    if matches!(a_dt, DataType::Varchar(_) | DataType::Text)
        && matches!(b_dt, DataType::Varchar(_) | DataType::Text)
    {
        return !a_coll.normalizes_keys() && !b_coll.normalizes_keys();
    }
    false
}

/// True iff two partitioned leaves share an identical `PartitionSpec` and `equi_pairs_sql` matches
/// every partition column in compatible routing type & collation.
pub(super) fn are_leaves_colocated(
    l: &LeafRef<'_>,
    r: &LeafRef<'_>,
    equi_pairs_sql: &[(String, String)],
    membership: bool,
) -> bool {
    let (Some(ls), Some(rs)) = (l.meta.schema.partition.as_ref(), r.meta.schema.partition.as_ref()) else {
        return false;
    };
    if !ls.is_colocated_with(rs) {
        return false;
    }
    let (lp, rp) = (ls.partition_columns(), rs.partition_columns());
    if lp.is_empty() || lp.len() != rp.len() {
        return false;
    }
    let l_scope = RelTable {
        cols: l.cols.to_vec(),
        rows: Vec::new(),
    }
    .build_scope();
    let r_scope = RelTable {
        cols: r.cols.to_vec(),
        rows: Vec::new(),
    }
    .build_scope();

    let mut matched = vec![false; lp.len()];
    for (lsql, rsql) in equi_pairs_sql {
        let Ok(le) = parse_single_expr(lsql) else {
            continue;
        };
        let Some(lci) = ex::try_resolve_col(&le, &l_scope) else {
            continue;
        };
        let rci = if membership {
            if r.cols.len() == 1 {
                0
            } else {
                continue;
            }
        } else {
            let Ok(re) = parse_single_expr(rsql) else {
                continue;
            };
            let Some(i) = ex::try_resolve_col(&re, &r_scope) else {
                continue;
            };
            i
        };
        let (lc, rc) = (&l.cols[lci], &r.cols[rci]);
        if !routing_key_compatible(&lc.data_type, lc.collation, &rc.data_type, rc.collation) {
            continue;
        }
        for k in 0..lp.len() {
            if lc.name.eq_ignore_ascii_case(lp[k]) && rc.name.eq_ignore_ascii_case(rp[k]) {
                matched[k] = true;
            }
        }
    }
    matched.into_iter().all(|v| v)
}

/// Fan out a `CellTask` across `cells` via `partial_read_retry` (handles replicas, fencing, lock retries)
/// and merge per-Cell `QueryProfileSnapshot` counters into `ctx.budget.qos`.
async fn fanout_cell_task(
    ctx: &BatchContext<'_>,
    primary: &GlobalTableMeta,
    secondary: Option<&GlobalTableMeta>,
    cell_specs: Vec<(String, CellTaskSpec)>,
) -> DbResult<Vec<CellTaskOutput>> {
    if cell_specs.is_empty() {
        return Ok(Vec::new());
    }
    let rt = ctx.rt;
    let ts = ctx.ts;
    let pref = ctx.pref;
    let pt = meta_target(primary);
    let st = secondary.map(meta_target);
    let conc = cell_specs.len().clamp(1, MAX_CELL_TASK_CONCURRENCY);
    let results: Vec<DbResult<CellTaskOutput>> = stream::iter(cell_specs.into_iter().map(|(cid, spec)| {
        let pt = pt.clone();
        let st = st.clone();
        async move {
            let op = DistReadOp::CellTask(pt, st, spec);
            match rt.partial_read_retry(primary, secondary, &cid, ts, pref, op).await? {
                DistRpcResp::CellTask(out) => Ok(out),
                _ => Err(int_err("expected DistRpcResp::CellTask")),
            }
        }
    }))
    .buffer_unordered(conc)
    .collect()
    .await;

    let mut outs = Vec::with_capacity(results.len());
    for res in results {
        let out = res?;
        match &out {
            CellTaskOutput::Rows { profile, .. } | CellTaskOutput::PartialAgg { profile, .. } => {
                ctx.budget.qos.profile().merge_snapshot(profile);
            }
        }
        outs.push(out);
    }
    Ok(outs)
}

/// Normalize a `RelPlan::HashJoin` or `RelPlan::SemiAntiJoin` into uniform join parameters.
pub(super) struct JoinParams {
    pub(super) kind: CellJoinKind,
    pub(super) equi_pairs: Vec<(String, String)>,
    pub(super) inequalities: Vec<(String, String)>,
    pub(super) residual_on: Option<String>,
    pub(super) membership: bool,
}

pub(super) fn join_params_from_op(op: &hash::Operation) -> Option<JoinParams> {
    match op {
        hash::Operation::Join(Join::Inner, eqs, on) if !eqs.is_empty() => Some(JoinParams {
            kind: CellJoinKind::Inner,
            equi_pairs: eqs.clone(),
            inequalities: Vec::new(),
            residual_on: on.clone(),
            membership: false,
        }),
        hash::Operation::Join(Join::Left, eqs, on) if !eqs.is_empty() => Some(JoinParams {
            kind: CellJoinKind::Left,
            equi_pairs: eqs.clone(),
            inequalities: Vec::new(),
            residual_on: on.clone(),
            membership: false,
        }),
        hash::Operation::Join(Join::Right, eqs, on) if !eqs.is_empty() => Some(JoinParams {
            kind: CellJoinKind::Right,
            equi_pairs: eqs.clone(),
            inequalities: Vec::new(),
            residual_on: on.clone(),
            membership: false,
        }),
        hash::Operation::Filter(SemiAntiKind::CorrelatedExists {
            corr_eqs_sql,
            inequalities,
            negated,
        }) if !corr_eqs_sql.is_empty() => Some(JoinParams {
            kind: if *negated { CellJoinKind::Anti } else { CellJoinKind::Semi },
            equi_pairs: corr_eqs_sql.clone(),
            inequalities: inequalities.clone(),
            residual_on: None,
            membership: false,
        }),
        hash::Operation::Filter(SemiAntiKind::InSubquery {
            outer_expr_sql,
            negated,
        }) => Some(JoinParams {
            kind: if *negated { CellJoinKind::Anti } else { CellJoinKind::Semi },
            equi_pairs: vec![(outer_expr_sql.clone(), String::new())],
            inequalities: Vec::new(),
            residual_on: None,
            membership: true,
        }),
        _ => None,
    }
}

/// Check outer-join non-duplication invariant for BroadcastHashJoin:
/// NEVER broadcast the preserved side of an outer join!
fn broadcast_allowed(kind: CellJoinKind, local_is_left: bool) -> bool {
    match kind {
        CellJoinKind::Inner => true,
        CellJoinKind::Left => local_is_left,
        CellJoinKind::Right => !local_is_left,
        CellJoinKind::Semi | CellJoinKind::Anti => local_is_left,
    }
}

/// Heuristic: return true if LEFT should be evaluated first as the smaller build candidate.
/// Uses Stage 4 `cbo::estimate_leaf_score` when both sides are leaves; always evaluates non-Leaf
/// or unpartitioned tables before huge partitioned leaves.
fn prefer_eval_left_first(left: &RelPlan, right: &RelPlan, kind: CellJoinKind) -> bool {
    let l_leaf = extract_leaf(left);
    let r_leaf = extract_leaf(right);
    match (l_leaf, r_leaf) {
        (None, Some(_)) => true,
        (Some(_), None) => false,
        (Some(ll), Some(rr)) => {
            // For Semi/Anti/Left, preferring to evaluate RIGHT first enables BroadcastHashJoin!
            if matches!(kind, CellJoinKind::Semi | CellJoinKind::Anti | CellJoinKind::Left) {
                return false;
            }
            if kind == CellJoinKind::Right {
                return true;
            }
            let l_score = simpledb_sql::cbo::estimate_leaf_join_cost(
                &ll.meta.schema,
                ll.scan.filters().len(),
            );
            let r_score = simpledb_sql::cbo::estimate_leaf_join_cost(
                &rr.meta.schema,
                rr.scan.filters().len(),
            );
            l_score <= r_score
        }
        (None, None) => true,
    }
}

/// Try to extract routed per-Cell `BatchKeys` when `small` joins against `probe` on its COMPLETE PRIMARY KEY.
fn try_extract_batch_keys(
    small: &Batch,
    small_is_left: bool,
    probe: &LeafRef<'_>,
    jp: &JoinParams,
) -> DbResult<Option<Vec<(String, Vec<Bytes>)>>> {
    if small.run.count == 0
        || small.run.count > MAX_BATCH_LOOKUP_KEYS
        || !small.run.is_in_memory()
    {
        return Ok(None);
    }
    let Some(rows) = small.run.mem_rows() else {
        return Ok(None);
    };
    let Some(spec) = probe.meta.schema.partition.as_ref() else {
        return Ok(None);
    };
    let pk_indices = probe.meta.schema.pk_col_indices();
    if pk_indices.is_empty() {
        return Ok(None);
    }

    let small_scope = RelTable {
        cols: small.cols.clone(),
        rows: Vec::new(),
    }
    .build_scope();
    let probe_scope = RelTable {
        cols: probe.cols.to_vec(),
        rows: Vec::new(),
    }
    .build_scope();

    // Map each physical PK column index of `probe` -> compiled EvalStep on `small`.
    let mut pk_steps: Vec<Option<simpledb_sql::collated_ops::EvalStep>> = vec![None; pk_indices.len()];
    for (lsql, rsql) in &jp.equi_pairs {
        let (small_sql, probe_sql) = if small_is_left {
            (lsql.as_str(), rsql.as_str())
        } else {
            (rsql.as_str(), lsql.as_str())
        };
        let probe_ci = if jp.membership && !small_is_left {
            if probe.cols.len() == 1 { 0 } else { continue }
        } else {
            let Ok(pe) = parse_single_expr(probe_sql) else { continue };
            let Some(i) = ex::try_resolve_col(&pe, &probe_scope) else { continue };
            i
        };
        let Some(&phys_ci) = probe.scan.columns().get(probe_ci) else {
            continue;
        };
        let Some(pk_pos) = pk_indices.iter().position(|&c| c == phys_ci) else {
            continue;
        };
        let small_expr = if jp.membership && small_is_left && small.cols.len() == 1 && small_sql.is_empty() {
            continue;
        } else {
            let Ok(se) = parse_single_expr(small_sql) else { continue };
            se
        };
        let probe_col = &probe.meta.schema.columns[phys_ci];
        let small_coll = ex::expr_collation(&small_expr, &small_scope);
        // Require non-normalizing collation for string PKs so encoded PK bytes match exact key!
        if matches!(probe_col.data_type, DataType::Varchar(_) | DataType::Text)
            && (probe_col.collation.normalizes_keys() || small_coll.normalizes_keys())
        {
            return Ok(None);
        }
        pk_steps[pk_pos] = Some(simpledb_sql::collated_ops::EvalStep::compile(&small_expr, &small_scope));
    }
    if pk_steps.iter().any(Option::is_none) {
        return Ok(None);
    }
    let pk_steps: Vec<_> = pk_steps.into_iter().map(Option::unwrap).collect();
    let pcol_indices: Vec<usize> = spec
        .partition_columns()
        .into_iter()
        .filter_map(|pc| probe.meta.schema.column_index(pc))
        .collect();
    if pcol_indices.len() != spec.partition_columns().len() {
        return Ok(None);
    }

    let mut per_cell: BTreeMap<String, BTreeSet<Bytes>> = BTreeMap::new();
    let mut pk_vals = Vec::with_capacity(pk_indices.len());
    let mut part_vals = Vec::with_capacity(pcol_indices.len());
    for row in rows {
        pk_vals.clear();
        let mut has_null = false;
        for (pos, step) in pk_steps.iter().enumerate() {
            let v = step.eval(row, &small_scope)?;
            if v.is_null() {
                has_null = true;
                break;
            }
            let target_dt = &probe.meta.schema.columns[pk_indices[pos]].data_type;
            let casted = if matches!(target_dt, DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt) {
                match v {
                    Datum::Int64(_) => v,
                    _ => match v.cast_to(target_dt) {
                        Ok(c) => c,
                        Err(_) => return Ok(None),
                    },
                }
            } else {
                match v.cast_to(target_dt) {
                    Ok(c) => c,
                    Err(_) => return Ok(None),
                }
            };
            pk_vals.push(casted);
        }
        if has_null {
            continue;
        }
        part_vals.clear();
        for &pci in &pcol_indices {
            let Some(pk_pos) = pk_indices.iter().position(|&c| c == pci) else {
                return Ok(None);
            };
            part_vals.push(pk_vals[pk_pos].clone());
        }
        let pid = spec.route_values(&part_vals)?;
        let Some(pl) = spec.placement_for(pid) else {
            return Ok(None);
        };
        let lk = codec::encode_mvcc_row_logical_key(&codec::encode_pk_suffix(&pk_vals));
        per_cell.entry(pl.cell_id.clone()).or_default().insert(lk);
    }

    let routed: Vec<(String, Vec<Bytes>)> = per_cell
        .into_iter()
        .map(|(cid, set)| (cid, set.into_iter().collect()))
        .collect();
    Ok(Some(routed))
}

/// Try to build a `RuntimeFilter` from an already-materialized in-memory `small` batch for `probe`.
fn try_build_runtime_filter(
    small: &Batch,
    small_is_left: bool,
    probe: &LeafRef<'_>,
    jp: &JoinParams,
) -> DbResult<Option<RuntimeFilter>> {
    if small.run.count == 0
        || small.run.count > MAX_RUNTIME_FILTER_KEYS
        || !small.run.is_in_memory()
    {
        return Ok(None);
    }
    let Some(rows) = small.run.mem_rows() else {
        return Ok(None);
    };
    let small_scope = RelTable {
        cols: small.cols.clone(),
        rows: Vec::new(),
    }
    .build_scope();
    let probe_scope = RelTable {
        cols: probe.cols.to_vec(),
        rows: Vec::new(),
    }
    .build_scope();

    for (lsql, rsql) in &jp.equi_pairs {
        let (small_sql, probe_sql) = if small_is_left {
            (lsql.as_str(), rsql.as_str())
        } else {
            (rsql.as_str(), lsql.as_str())
        };
        let probe_ci = if jp.membership && !small_is_left {
            if probe.cols.len() == 1 { 0 } else { continue }
        } else {
            let Ok(pe) = parse_single_expr(probe_sql) else { continue };
            let Some(i) = ex::try_resolve_col(&pe, &probe_scope) else { continue };
            i
        };
        let Some(&phys_ci) = probe.scan.columns().get(probe_ci) else {
            continue;
        };
        let (step, small_coll) = if jp.membership && !small_is_left && small.cols.len() == 1 && small_sql.is_empty() {
            (simpledb_sql::collated_ops::EvalStep::Col(0), small.cols[0].collation)
        } else {
            let Ok(se) = parse_single_expr(small_sql) else { continue };
            (
                simpledb_sql::collated_ops::EvalStep::compile(&se, &small_scope),
                ex::expr_collation(&se, &small_scope),
            )
        };
        let comb_coll = combine_collation(probe.cols[probe_ci].collation, small_coll);
        let mut keys = Vec::with_capacity(rows.len());
        let mut ok = true;
        for row in rows {
            match step.eval(row, &small_scope) {
                Ok(v) if !v.is_null() => keys.push(v),
                Ok(_) => {}
                Err(_) => {
                    ok = false;
                    break;
                }
            }
        }
        if !ok || keys.is_empty() {
            continue;
        }
        if let Some(rf) = RuntimeFilter::build_from_datums(&probe.meta.schema, phys_ci, comb_coll, keys.into_iter()) {
            return Ok(Some(rf));
        }
    }
    Ok(None)
}

/// Try to execute a `ProjectFilterAggWindow` over a partitioned `Leaf` via O(1)-RAM `StreamingGroupAgg`
/// when `GROUP BY` matches a leading PK prefix containing ALL partition columns!
pub(super) async fn try_exec_streaming_leaf_agg(
    ctx: &BatchContext<'_>,
    leaf_node: &RelPlan,
    query_sql: &str,
    scalars: &HashMap<String, Datum>,
) -> DbResult<Option<Batch>> {
    let Some(leaf) = extract_leaf(leaf_node) else {
        return Ok(None);
    };
    if has_staged_overlay(ctx.staged, leaf.meta) {
        return Ok(None);
    }
    let Some(spec) = leaf.meta.schema.partition.as_ref() else {
        return Ok(None);
    };
    let Some(fused) = try_plan_fused_agg(leaf.cols, query_sql, scalars)? else {
        return Ok(None);
    };
    if fused.cell_spec.group_by_sql.is_empty() {
        return Ok(None);
    }

    // Verify `GROUP BY` matches exact leading prefix of PRIMARY KEY and contains ALL partition columns!
    let pk_indices = leaf.meta.schema.pk_col_indices();
    if fused.cell_spec.group_by_sql.len() > pk_indices.len() {
        return Ok(None);
    }
    let scope = RelTable {
        cols: leaf.cols.to_vec(),
        rows: Vec::new(),
    }
    .build_scope();
    let mut proj_group_cols = Vec::with_capacity(fused.cell_spec.group_by_sql.len());
    let mut phys_group_cols = Vec::with_capacity(fused.cell_spec.group_by_sql.len());
    for (gi, gsql) in fused.cell_spec.group_by_sql.iter().enumerate() {
        let Ok(ge) = parse_single_expr(gsql) else {
            return Ok(None);
        };
        let Some(proj_ci) = ex::try_resolve_col(&ge, &scope) else {
            return Ok(None);
        };
        let Some(&phys_ci) = leaf.scan.columns().get(proj_ci) else {
            return Ok(None);
        };
        if pk_indices[gi] != phys_ci {
            return Ok(None);
        }
        // Require non-normalizing collation so MVCC byte order == SQL group equality order!
        let col = &leaf.meta.schema.columns[phys_ci];
        if matches!(col.data_type, DataType::Varchar(_) | DataType::Text) && col.collation.normalizes_keys() {
            return Ok(None);
        }
        proj_group_cols.push(proj_ci);
        phys_group_cols.push(phys_ci);
    }
    for pcol in spec.partition_columns() {
        let Some(pci) = leaf.meta.schema.column_index(pcol) else {
            return Ok(None);
        };
        if !phys_group_cols.contains(&pci) {
            return Ok(None);
        }
    }

    // Extract optional early Cell-side HAVING predicate over `__fgrp_*` / `__fagg_*` ONLY.
    let having_post_sql = extract_safe_cell_having(&fused.post_query_sql, fused.cell_spec.group_by_sql.len(), fused.cell_spec.agg_items.len());

    let cells = target_cells_for_scan(leaf.meta, leaf.scan)?;
    let scan_spec = scan_spec_from_join_scan(leaf.scan, CellAccess::Full, Vec::new());
    let stage = CellStage::StreamingGroupAgg {
        projected_group_cols: proj_group_cols,
        agg: fused.cell_spec.clone(),
        having_post_sql,
    };
    let cell_specs: Vec<_> = cells
        .into_iter()
        .map(|cid| {
            (
                cid,
                CellTaskSpec {
                    version: CELL_TASK_VERSION,
                    scan: scan_spec.clone(),
                    stages: vec![stage.clone()],
                },
            )
        })
        .collect();
    let outs = fanout_cell_task(ctx, leaf.meta, None, cell_specs).await?;
    let mut batches = Vec::with_capacity(outs.len());
    for o in outs {
        let CellTaskOutput::PartialAgg { batch, .. } = o else {
            return Err(int_err("expected PartialAgg from StreamingGroupAgg CellTask"));
        };
        batches.push(batch);
    }
    let rel_tbl = merge_fused_partial_agg(&fused, batches, &ctx.budget.qos)?;
    Ok(Some(Batch::from_table(rel_tbl, &ctx.budget)?))
}

/// Unified Stage 3 executor for `HashJoin` / `SemiAntiJoin`, optionally with a `FusedPartialAgg`
/// pushed down directly onto the Cell!
pub(super) async fn execute_join_with_pushdown(
    ctx: &BatchContext<'_>,
    left: RelPlan,
    right: RelPlan,
    op: hash::Operation,
    fused_agg_sql: Option<(&str, &HashMap<String, Datum>)>,
) -> DbResult<(Batch, bool)> {
    let Some(jp) = join_params_from_op(&op) else {
        let (l, r) = tokio::try_join!(ctx.eval(left), ctx.eval(right))?;
        let joined = ctx.worker(move |b| hash::execute(l, r, op, b)).await?;
        return Ok((joined, false));
    };

    // -----------------------------------------------------------------------
    // Strategy 1: ColocatedJoin (+ optional FusedPartialAgg) on Cells!
    // (Never used for `NOT IN` membership since right_has_null is global.)
    // -----------------------------------------------------------------------
    if !(jp.membership && jp.kind == CellJoinKind::Anti)
        && let (Some(ll), Some(rr)) = (extract_leaf(&left), extract_leaf(&right))
        && !has_staged_overlay(ctx.staged, ll.meta)
        && !has_staged_overlay(ctx.staged, rr.meta)
        && are_leaves_colocated(&ll, &rr, &jp.equi_pairs, jp.membership)
    {
        let mut join_out_cols = ll.cols.to_vec();
        if !matches!(jp.kind, CellJoinKind::Semi | CellJoinKind::Anti) {
            join_out_cols.extend_from_slice(rr.cols);
        }
        let fused_plan: Option<FusedAggPlan> = match fused_agg_sql {
            Some((sql, scalars)) => try_plan_fused_agg(&join_out_cols, sql, scalars)?,
            None => None,
        };
        // Intersect target cells for Inner/Semi; use preserved-side cells for Left/Right/Anti!
        let l_cells: BTreeSet<String> = target_cells_for_scan(ll.meta, ll.scan)?.into_iter().collect();
        let r_cells: BTreeSet<String> = target_cells_for_scan(rr.meta, rr.scan)?.into_iter().collect();
        let cells: Vec<String> = match jp.kind {
            CellJoinKind::Inner | CellJoinKind::Semi => l_cells.intersection(&r_cells).cloned().collect(),
            CellJoinKind::Left | CellJoinKind::Anti => l_cells.into_iter().collect(),
            CellJoinKind::Right => r_cells.into_iter().collect(),
        };
        let left_scan_spec = scan_spec_from_join_scan(ll.scan, CellAccess::Full, Vec::new());
        let right_scan_spec = scan_spec_from_join_scan(rr.scan, CellAccess::Full, Vec::new());
        let mut stages = vec![CellStage::ColocatedJoin {
            right_scan: right_scan_spec,
            kind: jp.kind,
            equi_pairs_sql: jp.equi_pairs.clone(),
            inequalities_sql: jp.inequalities.clone(),
            residual_on_sql: jp.residual_on.clone(),
            membership: jp.membership,
        }];
        if let Some(ref fp) = fused_plan {
            stages.push(CellStage::FusedPartialAgg(fp.cell_spec.clone()));
        }
        let cell_specs: Vec<_> = cells
            .into_iter()
            .map(|cid| {
                (
                    cid,
                    CellTaskSpec {
                        version: CELL_TASK_VERSION,
                        scan: left_scan_spec.clone(),
                        stages: stages.clone(),
                    },
                )
            })
            .collect();
        let outs = fanout_cell_task(ctx, ll.meta, Some(rr.meta), cell_specs).await?;
        if let Some(fp) = fused_plan {
            let mut batches = Vec::with_capacity(outs.len());
            for o in outs {
                let CellTaskOutput::PartialAgg { batch, .. } = o else {
                    return Err(int_err("expected PartialAgg from ColocatedJoin+FusedAgg"));
                };
                batches.push(batch);
            }
            let rel_tbl = merge_fused_partial_agg(&fp, batches, &ctx.budget.qos)?;
            return Ok((Batch::from_table(rel_tbl, &ctx.budget)?, true));
        }
        let mut batch = Batch::empty(join_out_cols, &ctx.budget)?;
        for o in outs {
            let CellTaskOutput::Rows { rows, .. } = o else {
                return Err(int_err("expected Rows from ColocatedJoin"));
            };
            for r in rows {
                batch.run.push_owned(r)?;
            }
        }
        return Ok((batch, false));
    }

    // -----------------------------------------------------------------------
    // Strategy 2 / 3 / 4: Asymmetric build-first evaluation for BroadcastHashJoin,
    // Routed BatchKeys Lookup, or RuntimeFilter Pushdown!
    // -----------------------------------------------------------------------
    let left_is_leaf = extract_leaf(&left).is_some();
    let right_is_leaf = extract_leaf(&right).is_some();
    if left_is_leaf || right_is_leaf {
        let eval_left_first = prefer_eval_left_first(&left, &right, jp.kind);
        let probe_is_leaf = if eval_left_first { right_is_leaf } else { left_is_leaf };

        if probe_is_leaf {
            let (build_node, probe_node, local_is_left) = if eval_left_first {
                (left, right, false)
            } else {
                (right, left, true)
            };
            let build_batch = ctx.eval(build_node).await?;
            let probe_leaf = extract_leaf(&probe_node).unwrap();

            // Early short-circuit when build side is empty!
            if build_batch.run.count == 0
                && matches!(jp.kind, CellJoinKind::Inner | CellJoinKind::Semi)
                && (jp.kind == CellJoinKind::Inner || local_is_left)
            {
                let mut out_cols = if local_is_left {
                    probe_leaf.cols.to_vec()
                } else {
                    build_batch.cols.clone()
                };
                if !matches!(jp.kind, CellJoinKind::Semi | CellJoinKind::Anti) {
                    if local_is_left {
                        out_cols.extend_from_slice(&build_batch.cols);
                    } else {
                        out_cols.extend_from_slice(probe_leaf.cols);
                    }
                }
                return Ok((Batch::empty(out_cols, &ctx.budget)?, false));
            }

            if !has_staged_overlay(ctx.staged, probe_leaf.meta) {
                let small_is_left = !local_is_left;

                // --- Strategy 2: Routed BatchKeys Lookup (e.g. Q18 57-key orders/customer lookup!) ---
                // Only valid when Inner, or Semi/Anti/Outer where unmatched probe rows are NOT needed!
                let batch_keys_safe = match jp.kind {
                    CellJoinKind::Inner => true,
                    CellJoinKind::Left => small_is_left,  // probe is right; unmatched right rows not kept
                    CellJoinKind::Right => !small_is_left, // probe is left; unmatched left rows not kept
                    CellJoinKind::Semi | CellJoinKind::Anti => small_is_left,
                };
                if batch_keys_safe
                    && let Some(routed_cells) = try_extract_batch_keys(&build_batch, small_is_left, &probe_leaf, &jp)?
                {
                    let cell_specs: Vec<_> = routed_cells
                        .into_iter()
                        .map(|(cid, keys)| {
                            (
                                cid,
                                CellTaskSpec {
                                    version: CELL_TASK_VERSION,
                                    scan: scan_spec_from_join_scan(
                                        probe_leaf.scan,
                                        CellAccess::BatchKeys(keys),
                                        Vec::new(),
                                    ),
                                    stages: Vec::new(),
                                },
                            )
                        })
                        .collect();
                    let outs = fanout_cell_task(ctx, probe_leaf.meta, None, cell_specs).await?;
                    let mut probe_batch = Batch::empty(probe_leaf.cols.to_vec(), &ctx.budget)?;
                    for o in outs {
                        let CellTaskOutput::Rows { rows, .. } = o else {
                            return Err(int_err("expected Rows from BatchKeys CellTask"));
                        };
                        for r in rows {
                            probe_batch.run.push_owned(r)?;
                        }
                    }
                    let (l_b, r_b) = if small_is_left {
                        (build_batch, probe_batch)
                    } else {
                        (probe_batch, build_batch)
                    };
                    let joined = ctx.worker(move |b| hash::execute(l_b, r_b, op, b)).await?;
                    return Ok((joined, false));
                }

                // --- Strategy 3: BroadcastHashJoin (+ optional FusedPartialAgg) on Cells! ---
                if broadcast_allowed(jp.kind, local_is_left)
                    && build_batch.run.is_in_memory()
                    && build_batch.run.count <= MAX_BROADCAST_BUILD_ROWS
                    && build_batch.run.bytes <= MAX_BROADCAST_BUILD_BYTES
                {
                    let build_rows_slice = build_batch.run.mem_rows().unwrap_or(&[]);
                    // For `NOT IN` membership, check if ANY row in global build side has NULL key!
                    let right_has_null = if jp.membership && jp.kind == CellJoinKind::Anti {
                        build_rows_slice.iter().any(|r| r.first().is_none_or(Datum::is_null))
                    } else {
                        false
                    };
                    let mut join_out_cols = if local_is_left {
                        probe_leaf.cols.to_vec()
                    } else {
                        build_batch.cols.clone()
                    };
                    if !matches!(jp.kind, CellJoinKind::Semi | CellJoinKind::Anti) {
                        if local_is_left {
                            join_out_cols.extend_from_slice(&build_batch.cols);
                        } else {
                            join_out_cols.extend_from_slice(probe_leaf.cols);
                        }
                    }
                    let fused_plan: Option<FusedAggPlan> = match fused_agg_sql {
                        Some((sql, scalars)) => try_plan_fused_agg(&join_out_cols, sql, scalars)?,
                        None => None,
                    };

                    // Also attach a RuntimeFilter on the probe scan when Inner or Semi (never on Outer/Anti!).
                    let mut rfs = Vec::new();
                    if matches!(jp.kind, CellJoinKind::Inner | CellJoinKind::Semi)
                        && let Some(rf) = try_build_runtime_filter(&build_batch, small_is_left, &probe_leaf, &jp)?
                    {
                        rfs.push(rf);
                    }

                    let cells = target_cells_for_scan(probe_leaf.meta, probe_leaf.scan)?;
                    let scan_spec = scan_spec_from_join_scan(probe_leaf.scan, CellAccess::Full, rfs);
                    let mut stages = vec![CellStage::BroadcastHashJoin {
                        local_is_left,
                        kind: jp.kind,
                        build_cols: build_batch.cols.clone(),
                        build_rows: build_rows_slice.to_vec(),
                        equi_pairs_sql: jp.equi_pairs.clone(),
                        inequalities_sql: jp.inequalities.clone(),
                        residual_on_sql: jp.residual_on.clone(),
                        membership: jp.membership,
                        right_has_null,
                    }];
                    if let Some(ref fp) = fused_plan {
                        stages.push(CellStage::FusedPartialAgg(fp.cell_spec.clone()));
                    }
                    let cell_specs: Vec<_> = cells
                        .into_iter()
                        .map(|cid| {
                            (
                                cid,
                                CellTaskSpec {
                                    version: CELL_TASK_VERSION,
                                    scan: scan_spec.clone(),
                                    stages: stages.clone(),
                                },
                            )
                        })
                        .collect();
                    let outs = fanout_cell_task(ctx, probe_leaf.meta, None, cell_specs).await?;
                    if let Some(fp) = fused_plan {
                        let mut batches = Vec::with_capacity(outs.len());
                        for o in outs {
                            let CellTaskOutput::PartialAgg { batch, .. } = o else {
                                return Err(int_err("expected PartialAgg from BroadcastHashJoin+FusedAgg"));
                            };
                            batches.push(batch);
                        }
                        let rel_tbl = merge_fused_partial_agg(&fp, batches, &ctx.budget.qos)?;
                        return Ok((Batch::from_table(rel_tbl, &ctx.budget)?, true));
                    }
                    let mut out_batch = Batch::empty(join_out_cols, &ctx.budget)?;
                    for o in outs {
                        let CellTaskOutput::Rows { rows, .. } = o else {
                            return Err(int_err("expected Rows from BroadcastHashJoin"));
                        };
                        for r in rows {
                            out_batch.run.push_owned(r)?;
                        }
                    }
                    return Ok((out_batch, false));
                }

                // --- Strategy 4: RuntimeFilter Pushdown on Probe Leaf Scan (e.g. TPC-H Q17!) ---
                let rf_safe = match jp.kind {
                    CellJoinKind::Inner => true,
                    CellJoinKind::Left => small_is_left,
                    CellJoinKind::Right => !small_is_left,
                    CellJoinKind::Semi => small_is_left,
                    CellJoinKind::Anti => false,
                };
                if rf_safe
                    && let Some(rf) = try_build_runtime_filter(&build_batch, small_is_left, &probe_leaf, &jp)?
                {
                    let cells = target_cells_for_scan(probe_leaf.meta, probe_leaf.scan)?;
                    let scan_spec = scan_spec_from_join_scan(probe_leaf.scan, CellAccess::Full, vec![rf]);
                    let cell_specs: Vec<_> = cells
                        .into_iter()
                        .map(|cid| {
                            (
                                cid,
                                CellTaskSpec {
                                    version: CELL_TASK_VERSION,
                                    scan: scan_spec.clone(),
                                    stages: Vec::new(),
                                },
                            )
                        })
                        .collect();
                    let outs = fanout_cell_task(ctx, probe_leaf.meta, None, cell_specs).await?;
                    let mut probe_batch = Batch::empty(probe_leaf.cols.to_vec(), &ctx.budget)?;
                    for o in outs {
                        let CellTaskOutput::Rows { rows, .. } = o else {
                            return Err(int_err("expected Rows from RuntimeFilter CellTask"));
                        };
                        for r in rows {
                            probe_batch.run.push_owned(r)?;
                        }
                    }
                    let (l_b, r_b) = if small_is_left {
                        (build_batch, probe_batch)
                    } else {
                        (probe_batch, build_batch)
                    };
                    let joined = ctx.worker(move |b| hash::execute(l_b, r_b, op, b)).await?;
                    return Ok((joined, false));
                }
            }

            // Fallback: evaluate probe normally and run Router hash join.
            let probe_batch = ctx.eval(probe_node).await?;
            let (l_b, r_b) = if eval_left_first {
                (build_batch, probe_batch)
            } else {
                (probe_batch, build_batch)
            };
            let joined = ctx.worker(move |b| hash::execute(l_b, r_b, op, b)).await?;
            return Ok((joined, false));
        }
    }

    // Default fallback: concurrent eval + Router HybridRun hash join.
    let (l, r) = tokio::try_join!(ctx.eval(left), ctx.eval(right))?;
    let joined = ctx.worker(move |b| hash::execute(l, r, op, b)).await?;
    Ok((joined, false))
}
