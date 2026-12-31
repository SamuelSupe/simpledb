//! Stage 3: Distributed physical pushdown strategies over unified `CellTask` coprocessor.
//!
//! Covers `ColocatedJoin`, `BroadcastHashJoin`, routed `BatchKeys` multi-point PK lookup,
//! `RuntimeFilter` pushdown (`ExactI64`/`ExactStrBin`/`Bloom64`), and O(1)-RAM `StreamingGroupAgg`.

pub(super) mod compound;
pub(super) mod reduce;
pub(super) mod outer_count;
use super::{Batch, BatchContext, hash};
use crate::dist_txn::meta_target;
use crate::int_err;
use bytes::Bytes;
use futures::stream::{self, StreamExt};
use simpledb_catalog::GlobalTableMeta;
use simpledb_common::{Collation, DataType, Datum, DbResult, codec};
use simpledb_server::internal_dist::wire::{DistReadOp, DistRpcResp};
use simpledb_sql::cell_task::{
    CELL_TASK_VERSION, CellAccess, CellJoinKind, CellScanSpec, CellStage, CellTaskOutput,
    CellTaskSpec, CompactBroadcastMap, FusedAggPlan, MAX_BATCH_LOOKUP_KEYS,
    MAX_BROADCAST_BUILD_BYTES, MAX_BROADCAST_BUILD_ROWS, MAX_RUNTIME_FILTER_KEYS, RuntimeFilter,
    compact_broadcast_bytes, extract_safe_cell_having, merge_fused_partial_agg, needs_paged_join,
    try_plan_fused_agg,
};
use simpledb_sql::collated_ops::EvalStep;
use simpledb_sql::dist_cell::join::JoinScan;
use simpledb_sql::dist_plan::{ShuffleJoinType as Join, prune_placements_for_filters};
use simpledb_sql::expr::{self as ex, RowScope, combine_collation};
use simpledb_sql::rel_plan::{RelCol, RelPlan, RelTable, SemiAntiKind};
use simpledb_sql::row_io::parse_single_expr;
use std::collections::{BTreeMap, BTreeSet, HashMap};
pub(super) use simpledb_sql::rel_plan::physical::leaf::{LeafRef, extract_leaf, are_leaves_colocated};
use simpledb_sql::rel_plan::physical::leaf::{is_narrow_unsigned_int, is_signed_int, is_unsigned_int, plan_inner_with_rows};

const MAX_CELL_TASK_CONCURRENCY: usize = 16;

fn target_cells_for_scan(meta: &GlobalTableMeta, scan: &JoinScan) -> DbResult<Vec<String>> {
    let pruned = prune_placements_for_filters(&meta.schema, scan.alias(), scan.filters())?;
    Ok(pruned.into_iter().map(|p| p.cell_id).collect::<BTreeSet<_>>().into_iter().collect())
}

fn scan_spec(scan: &JoinScan, access: CellAccess, runtime_filters: Vec<RuntimeFilter>) -> CellScanSpec {
    CellScanSpec {
        alias: scan.alias().to_owned(),
        columns: scan.columns().to_vec(),
        filters: scan.filters().to_vec(),
        access,
        runtime_filters,
    }
}

fn scope_of(cols: &[RelCol]) -> RowScope {
    RelTable { cols: cols.to_vec(), rows: Vec::new() }.build_scope()
}

fn join_out_cols(left_cols: &[RelCol], right_cols: &[RelCol], kind: CellJoinKind) -> Vec<RelCol> {
    let mut cols = left_cols.to_vec();
    if !matches!(kind, CellJoinKind::Semi | CellJoinKind::Anti) {
        cols.extend_from_slice(right_cols);
    }
    cols
}

/// Bijective, lossless coercion of a build datum to match `probe_dt`'s exact PK storage representation (Bug B6 fix).
/// Returns `None` for any cross-domain coercion (e.g. `Date` <-> `Varchar`, `Decimal` <-> `Int`, `Int` <-> `Varchar`)
/// where SQL equality does NOT imply byte-identical PK keys.
#[inline]
pub fn coerce_exact_pk_datum(v: Datum, probe_dt: &DataType) -> Option<Datum> {
    if is_signed_int(probe_dt) {
        return match v {
            Datum::Int64(_) => Some(v),
            Datum::UInt64(u) => i64::try_from(u).ok().map(Datum::Int64),
            _ => None,
        };
    }
    if is_unsigned_int(probe_dt) {
        if matches!(probe_dt, DataType::UnsignedBigInt) {
            return match v {
                Datum::UInt64(_) => Some(v),
                Datum::Int64(i) if i >= 0 => Some(Datum::UInt64(i as u64)),
                _ => None,
            };
        }
        // `Datum::cast_to` stores TINYINT/SMALLINT/INT UNSIGNED as `Datum::Int64` (`MC_INT64`).
        let max_v: u64 = match probe_dt {
            DataType::UnsignedTinyInt => u8::MAX as u64,
            DataType::UnsignedSmallInt => u16::MAX as u64,
            DataType::UnsignedInt => u32::MAX as u64,
            _ => return None,
        };
        return match v {
            Datum::Int64(i) if i >= 0 && (i as u64) <= max_v => Some(Datum::Int64(i)),
            Datum::UInt64(u) if u <= max_v => Some(Datum::Int64(u as i64)),
            _ => None,
        };
    }
    match (probe_dt, v) {
        (DataType::Date, d @ Datum::Date(_)) => Some(d),
        (DataType::Timestamp, d @ Datum::Timestamp(_)) => Some(d),
        (DataType::Varchar(_) | DataType::Text, d @ Datum::String(_)) => Some(d),
        _ => None,
    }
}

/// Resolve an equi-join pair `(lsql, rsql)` to `(probe_proj_ci, probe_phys_ci, small_step, small_coll)`.
#[allow(clippy::too_many_arguments)]
fn resolve_probe_equi_pair(
    lsql: &str,
    rsql: &str,
    small_is_left: bool,
    membership: bool,
    small_cols: &[RelCol],
    small_scope: &RowScope,
    probe: &LeafRef<'_>,
    probe_scope: &RowScope,
) -> Option<(usize, usize, EvalStep, Collation)> {
    let (small_sql, probe_sql) = if small_is_left { (lsql, rsql) } else { (rsql, lsql) };
    let probe_ci = if membership && !small_is_left && probe_sql.is_empty() {
        (probe.cols.len() == 1).then_some(0)?
    } else {
        let pe = parse_single_expr(probe_sql).ok()?;
        ex::try_resolve_col(&pe, probe_scope)?
    };
    let &phys_ci = probe.scan.columns().get(probe_ci)?;
    let (step, small_coll) = if membership && !small_is_left && small_cols.len() == 1 && small_sql.is_empty() {
        (EvalStep::Col(0), small_cols[0].collation)
    } else if small_sql.is_empty() {
        return None;
    } else {
        let se = parse_single_expr(small_sql).ok()?;
        (EvalStep::compile(&se, small_scope), ex::expr_collation(&se, small_scope))
    };
    Some((probe_ci, phys_ci, step, small_coll))
}

mod exchange;
use exchange::{fanout_cell_fold, fanout_uniform, fanout_batch};

fn collect_rows_batch(ctx: &BatchContext<'_>, cols: Vec<RelCol>, outs: Vec<CellTaskOutput>) -> DbResult<Batch> {
    let mut batch = Batch::empty(cols, &ctx.budget)?;
    for o in outs {
        let CellTaskOutput::Rows { rows, .. } = o else { return Err(int_err("expected Rows from CellTask")) };
        for r in rows {
            batch.run.push_owned(r)?;
        }
    }
    Ok(batch)
}

fn collect_agg_batch(ctx: &BatchContext<'_>, plan: &FusedAggPlan, outs: Vec<CellTaskOutput>) -> DbResult<Batch> {
    let mut batches = Vec::with_capacity(outs.len());
    for o in outs {
        let CellTaskOutput::PartialAgg { batch, .. } = o else { return Err(int_err("expected PartialAgg from CellTask")) };
        batches.push(batch);
    }
    Batch::from_table(merge_fused_partial_agg(plan, batches, &ctx.budget.qos)?, &ctx.budget)
}

pub(super) struct JoinParams {
    pub(super) kind: CellJoinKind,
    pub(super) equi_pairs: Vec<(String, String)>,
    pub(super) inequalities: Vec<(String, String)>,
    pub(super) residual_on: Option<String>,
    pub(super) membership: bool,
}

pub(super) fn join_params_from_op(op: &hash::Operation) -> Option<JoinParams> {
    match op {
        hash::Operation::Join(j @ (Join::Inner | Join::Left | Join::Right), eqs, on) if !eqs.is_empty() => Some(JoinParams {
            kind: match j { Join::Inner => CellJoinKind::Inner, Join::Left => CellJoinKind::Left, _ => CellJoinKind::Right },
            equi_pairs: eqs.clone(),
            inequalities: Vec::new(),
            residual_on: on.clone(),
            membership: false,
        }),
        hash::Operation::Filter(SemiAntiKind::CorrelatedExists { corr_eqs_sql, inequalities, negated }) if !corr_eqs_sql.is_empty() => Some(JoinParams {
            kind: if *negated { CellJoinKind::Anti } else { CellJoinKind::Semi },
            equi_pairs: corr_eqs_sql.clone(),
            inequalities: inequalities.clone(),
            residual_on: None,
            membership: false,
        }),
        hash::Operation::Filter(SemiAntiKind::InSubquery { outer_expr_sql, negated }) => Some(JoinParams {
            kind: if *negated { CellJoinKind::Anti } else { CellJoinKind::Semi },
            equi_pairs: vec![(outer_expr_sql.clone(), String::new())],
            inequalities: Vec::new(),
            residual_on: None,
            membership: true,
        }),
        _ => None,
    }
}

fn broadcast_allowed(kind: CellJoinKind, local_is_left: bool) -> bool {
    match kind {
        CellJoinKind::Inner => true,
        CellJoinKind::Left | CellJoinKind::Semi | CellJoinKind::Anti => local_is_left,
        CellJoinKind::Right => !local_is_left,
    }
}

pub(super) fn record_leaf_rows(meta: &GlobalTableMeta, scan: &JoinScan, rows: u64) {
    simpledb_sql::cbo::record_online_table_rows(
        meta.tenant_id,
        meta.db_id,
        meta.schema.table_id,
        meta.schema_version,
        meta.partition_epoch,
        rows,
        scan.filters().is_empty(),
    );
}

fn leaf_online_rows(leaf: &LeafRef<'_>) -> Option<u64> {
    simpledb_sql::cbo::lookup_online_table_rows(
        leaf.meta.tenant_id,
        leaf.meta.db_id,
        leaf.meta.schema.table_id,
        leaf.meta.schema_version,
        leaf.meta.partition_epoch,
    )
}

fn prefer_eval_left_first(left: &RelPlan, right: &RelPlan, jp: &JoinParams, clean: bool) -> bool {
    match (extract_leaf(left), extract_leaf(right)) {
        (None, Some(_)) | (None, None) => true,
        (Some(_), None) => false,
        (Some(ll), Some(rr)) => match jp.kind {
            CellJoinKind::Semi | CellJoinKind::Anti | CellJoinKind::Left => false,
            CellJoinKind::Right => true,
            CellJoinKind::Inner => {
                let (l_rows, r_rows) = (leaf_online_rows(&ll), leaf_online_rows(&rr));
                if clean && jp.residual_on.is_none()
                    && let Some(plan) = plan_inner_with_rows(&ll, &rr, &jp.equi_pairs, l_rows, r_rows)
                    && let Some(build_left) = plan.build_left()
                {
                    tracing::debug!(candidate = ?plan, build_left, "distributed join build");
                    return build_left;
                }
                simpledb_sql::cbo::estimate_leaf_join_cost_online(
                    &ll.meta.schema,
                    Some(ll.scan.alias()),
                    None,
                    None,
                    l_rows,
                    ll.scan.filters().len(),
                ) <= simpledb_sql::cbo::estimate_leaf_join_cost_online(
                    &rr.meta.schema,
                    Some(rr.scan.alias()),
                    None,
                    None,
                    r_rows,
                    rr.scan.filters().len(),
                )
            }
        },
    }
}

/// Extract routed per-Cell `BatchKeys` when `small` joins against `probe` on its COMPLETE PRIMARY KEY
/// with strictly bijective non-lossy PK types (Bug B6 fix).
#[allow(clippy::type_complexity)]
fn try_extract_batch_keys(small: &Batch, small_is_left: bool, probe: &LeafRef<'_>, jp: &JoinParams) -> DbResult<Option<Vec<(String, Vec<Bytes>)>>> {
    if small.run.count == 0 || small.run.count > MAX_BATCH_LOOKUP_KEYS || !small.run.is_in_memory() {
        return Ok(None);
    }
    let (Some(rows), Some(spec)) = (small.run.mem_rows(), probe.meta.schema.partition.as_ref()) else { return Ok(None) };
    let pk_indices = probe.meta.schema.pk_col_indices();
    if pk_indices.is_empty() { return Ok(None); }
    let (small_scope, probe_scope) = (scope_of(&small.cols), scope_of(probe.cols));

    let mut pk_steps: Vec<Option<EvalStep>> = vec![None; pk_indices.len()];
    for (lsql, rsql) in &jp.equi_pairs {
        let Some((_, phys_ci, step, small_coll)) =
            resolve_probe_equi_pair(lsql, rsql, small_is_left, jp.membership, &small.cols, &small_scope, probe, &probe_scope)
        else { continue };
        let Some(pk_pos) = pk_indices.iter().position(|&c| c == phys_ci) else { continue };
        let probe_col = &probe.meta.schema.columns[phys_ci];
        if matches!(probe_col.data_type, DataType::Varchar(_) | DataType::Text)
            && (probe_col.collation.normalizes_keys() || small_coll.normalizes_keys())
        {
            return Ok(None);
        }
        pk_steps[pk_pos] = Some(step);
    }
    if pk_steps.iter().any(Option::is_none) { return Ok(None); }
    let pk_steps: Vec<_> = pk_steps.into_iter().map(Option::unwrap).collect();
    let pcol_positions: Vec<usize> = spec
        .partition_columns()
        .into_iter()
        .filter_map(|pc| probe.meta.schema.column_index(pc).and_then(|ci| pk_indices.iter().position(|&p| p == ci)))
        .collect();
    if pcol_positions.len() != spec.partition_columns().len() {
        return Ok(None);
    }

    let mut per_cell: BTreeMap<String, BTreeSet<Bytes>> = BTreeMap::new();
    let (mut pk_vals, mut part_vals) = (Vec::with_capacity(pk_indices.len()), Vec::with_capacity(pcol_positions.len()));
    for row in rows {
        pk_vals.clear();
        let mut has_null = false;
        for (pos, step) in pk_steps.iter().enumerate() {
            let v = step.eval(row, &small_scope)?;
            if v.is_null() { has_null = true; break; }
            let Some(exact) = coerce_exact_pk_datum(v, &probe.meta.schema.columns[pk_indices[pos]].data_type) else {
                return Ok(None);
            };
            pk_vals.push(exact);
        }
        if has_null { continue; }
        part_vals.clear();
        for &pk_pos in &pcol_positions {
            part_vals.push(pk_vals[pk_pos].clone());
        }
        let Some(pl) = spec.placement_for(spec.route_values(&part_vals)?) else { return Ok(None) };
        per_cell.entry(pl.cell_id.clone()).or_default().insert(codec::encode_mvcc_row_logical_key(&codec::encode_pk_suffix(&pk_vals)));
    }
    Ok(Some(per_cell.into_iter().map(|(cid, set)| (cid, set.into_iter().collect())).collect()))
}

fn try_build_runtime_filter(small: &Batch, small_is_left: bool, probe: &LeafRef<'_>, jp: &JoinParams) -> DbResult<Option<RuntimeFilter>> {
    if small.run.count == 0 || small.run.count > MAX_RUNTIME_FILTER_KEYS || !small.run.is_in_memory() {
        return Ok(None);
    }
    let Some(rows) = small.run.mem_rows() else { return Ok(None) };
    let (small_scope, probe_scope) = (scope_of(&small.cols), scope_of(probe.cols));
    for (lsql, rsql) in &jp.equi_pairs {
        let Some((probe_ci, phys_ci, step, small_coll)) =
            resolve_probe_equi_pair(lsql, rsql, small_is_left, jp.membership, &small.cols, &small_scope, probe, &probe_scope)
        else { continue };
        let comb_coll = combine_collation(probe.cols[probe_ci].collation, small_coll);
        let mut keys = Vec::with_capacity(rows.len());
        let mut ok = true;
        for row in rows {
            match step.eval(row, &small_scope) {
                Ok(v) if !v.is_null() => keys.push(v),
                Ok(_) => {}
                Err(_) => { ok = false; break; }
            }
        }
        if ok && !keys.is_empty()
            && let Some(rf) = RuntimeFilter::build_from_datums(&probe.meta.schema, phys_ci, comb_coll, keys.into_iter())
        {
            return Ok(Some(rf));
        }
    }
    Ok(None)
}

// The decorrelator projects its single GROUP BY column unchanged. Restricting the
// inner scan to complete groups preserves the scalar value, including duplicate
// outer keys. AVG must still merge partial sums/counts across *all* target Cells.
async fn filtered_scalar_groups(
    ctx: &BatchContext<'_>,
    outer: &Batch,
    outer_key: &str,
    inner: &RelPlan,
    alias: &str,
) -> DbResult<Option<Batch>> {
    let RelPlan::ProjectFilterAggWindow { input, query_sql, scalar_subs } = inner else { return Ok(None) };
    let Some(leaf) = extract_leaf(input) else { return Ok(None) };
    let Some(rows) = outer.run.mem_rows() else { return Ok(None) };
    if rows.is_empty() || rows.len() > MAX_RUNTIME_FILTER_KEYS || !scalar_subs.is_empty() {
        return Ok(None);
    }
    let Some(ci) = ex::try_resolve_col(parse_single_expr(outer_key)?.as_ref(), &scope_of(&outer.cols)) else { return Ok(None) };
    if !is_signed_int(&outer.cols[ci].data_type) { return Ok(None); }
    let Some(plan) = try_plan_fused_agg(leaf.cols, query_sql, &HashMap::new())? else { return Ok(None) };
    let [group_key] = plan.cell_spec.group_by_sql.as_slice() else { return Ok(None) };
    let Some(gi) = ex::try_resolve_col(parse_single_expr(group_key)?.as_ref(), &scope_of(leaf.cols)) else { return Ok(None) };
    let Some(&phys) = leaf.scan.columns().get(gi) else { return Ok(None) };
    let Some(RuntimeFilter::ExactI64 { col_idx, sorted_keys }) = RuntimeFilter::build_from_datums(
        &leaf.meta.schema, phys, leaf.cols[gi].collation, rows.iter().map(|row| row[ci].clone()),
    ) else { return Ok(None) };
    // Bound partial group state independently of outer duplicate count.
    if sorted_keys.len() > MAX_BATCH_LOOKUP_KEYS { return Ok(None); }
    let rf = RuntimeFilter::ExactI64 { col_idx, sorted_keys };
    let cells = target_cells_for_scan(leaf.meta, leaf.scan)?;
    let scan = scan_spec(leaf.scan, CellAccess::Full, vec![rf]);
    let stages = vec![CellStage::FusedPartialAgg(plan.cell_spec.clone())];
    let outs = fanout_uniform(ctx, leaf.meta, None, cells, scan, stages).await?;
    let mut grouped = collect_agg_batch(ctx, &plan, outs)?;
    grouped.cols = RelTable { cols: grouped.cols, rows: vec![] }.re_alias(alias, &[])?.cols;
    Ok(Some(grouped))
}

/// O(1)-RAM `StreamingGroupAgg` when `GROUP BY` matches a leading PK prefix containing ALL partition columns.
pub(super) async fn try_exec_streaming_leaf_agg(
    ctx: &BatchContext<'_>,
    leaf_node: &RelPlan,
    query_sql: &str,
    scalars: &HashMap<String, Datum>,
) -> DbResult<Option<Batch>> {
    let Some(leaf) = extract_leaf(leaf_node) else { return Ok(None) };
    let Some(spec) = leaf.meta.schema.partition.as_ref() else { return Ok(None) };
    let Some(fused) = try_plan_fused_agg(leaf.cols, query_sql, scalars)? else { return Ok(None) };
    let pk_indices = leaf.meta.schema.pk_col_indices();
    if fused.cell_spec.group_by_sql.is_empty() || fused.cell_spec.group_by_sql.len() > pk_indices.len() {
        return Ok(None);
    }
    let scope = scope_of(leaf.cols);
    let (mut proj_g, mut phys_g) = (Vec::with_capacity(fused.cell_spec.group_by_sql.len()), Vec::with_capacity(fused.cell_spec.group_by_sql.len()));
    for (gi, gsql) in fused.cell_spec.group_by_sql.iter().enumerate() {
        let Ok(ge) = parse_single_expr(gsql) else { return Ok(None) };
        let Some(proj_ci) = ex::try_resolve_col(&ge, &scope) else { return Ok(None) };
        let Some(&phys_ci) = leaf.scan.columns().get(proj_ci) else { return Ok(None) };
        if pk_indices[gi] != phys_ci { return Ok(None); }
        let col = &leaf.meta.schema.columns[phys_ci];
        let eff_coll = ex::expr_collation(&ge, &scope);
        // I-6: Explicit `COLLATE` override or normalizing collation can disagree with PK byte order.
        if matches!(col.data_type, DataType::Varchar(_) | DataType::Text)
            && (col.collation.normalizes_keys() || eff_coll.normalizes_keys() || eff_coll != col.collation)
        {
            return Ok(None);
        }
        proj_g.push(proj_ci);
        phys_g.push(phys_ci);
    }
    if !spec.partition_columns().iter().all(|pc| leaf.meta.schema.column_index(pc).is_some_and(|ci| phys_g.contains(&ci))) {
        return Ok(None);
    }
    let stage = CellStage::StreamingGroupAgg {
        projected_group_cols: proj_g,
        agg: fused.cell_spec.clone(),
        having_post_sql: extract_safe_cell_having(&fused),
    };
    let cells = target_cells_for_scan(leaf.meta, leaf.scan)?;
    let outs = fanout_uniform(ctx, leaf.meta, None, cells, scan_spec(leaf.scan, CellAccess::Full, Vec::new()), vec![stage]).await?;
    Ok(Some(collect_agg_batch(ctx, &fused, outs)?))
}

async fn router_join(ctx: &BatchContext<'_>, left: RelPlan, right: RelPlan, op: hash::Operation) -> DbResult<(Batch, bool)> {
    let (l, r) = tokio::try_join!(ctx.eval(left), ctx.eval(right))?;
    Ok((ctx.worker(move |b| hash::execute(l, r, op, b)).await?, false))
}

pub(super) async fn execute_join_with_pushdown(
    ctx: &BatchContext<'_>,
    left: RelPlan,
    right: RelPlan,
    op: hash::Operation,
    fused_agg_sql: Option<(&str, &HashMap<String, Datum>)>,
) -> DbResult<(Batch, bool)> {
    let Some(jp) = join_params_from_op(&op) else {
        return router_join(ctx, left, right, op).await;
    };

    if let Some((batch, aggregated)) =
        reduce::filtered_local(ctx, &left, &right, &jp, fused_agg_sql).await?
    {
        return Ok((batch, aggregated));
    }
    if matches!(jp.kind, CellJoinKind::Left | CellJoinKind::Inner)
        && !jp.equi_pairs.is_empty()
        && let RelPlan::ReAlias { input, alias, scalar_group_key: Some(key), .. } = &right
        && jp.equi_pairs.first().is_some_and(|(_, rk)| rk == key)
        && extract_leaf(&left).is_none()
    {
        let map = reduce::reuse_map(&left, &jp.equi_pairs, input);
        let l = ctx.eval(left).await?;
        let r = if let Some(grouped) = reduce::reuse_groups(ctx, &l, alias, map).await? {
            grouped
        } else if jp.equi_pairs.len() == 1
            && let Some(grouped) = filtered_scalar_groups(ctx, &l, &jp.equi_pairs[0].0, input, alias).await?
        {
            grouped
        } else {
            ctx.eval(right).await?
        };
        return Ok((ctx.worker(move |b| hash::execute(l, r, op, b)).await?, false));
    }

    let local = reduce::local_exists(&left, &right, &jp);
    let (local_right, pairs) = local.as_ref().map_or((&right, &jp.equi_pairs), |(r, p)| (*r, p));
    // Strategy 1: ColocatedJoin (+ optional FusedPartialAgg) on Cells.
    if !(jp.membership && jp.kind == CellJoinKind::Anti)
        && let (Some(ll), Some(rr)) = (extract_leaf(&left), extract_leaf(local_right))
        && are_leaves_colocated(&ll, &rr, pairs, jp.membership)
    {
        if local.is_some() { tracing::debug!("distributed colocated EXISTS"); }
        let out_cols = join_out_cols(ll.cols, rr.cols, jp.kind);
        let fused_plan = match fused_agg_sql { Some((s, sc)) => try_plan_fused_agg(&out_cols, s, sc)?, None => None };
        let l_cells: BTreeSet<String> = target_cells_for_scan(ll.meta, ll.scan)?.into_iter().collect();
        let r_cells: BTreeSet<String> = target_cells_for_scan(rr.meta, rr.scan)?.into_iter().collect();
        let cells: Vec<String> = match jp.kind {
            CellJoinKind::Inner | CellJoinKind::Semi => l_cells.intersection(&r_cells).cloned().collect(),
            CellJoinKind::Left | CellJoinKind::Anti => l_cells.into_iter().collect(),
            CellJoinKind::Right => r_cells.into_iter().collect(),
        };
        let mut stages = vec![CellStage::ColocatedJoin {
            right_scan: scan_spec(rr.scan, CellAccess::Full, Vec::new()),
            kind: jp.kind,
            equi_pairs_sql: pairs.clone(),
            inequalities_sql: jp.inequalities.clone(),
            residual_on_sql: jp.residual_on.clone(),
            membership: jp.membership,
        }];
        if let Some(ref fp) = fused_plan { stages.push(CellStage::FusedPartialAgg(fp.cell_spec.clone())); }
        let mut batch = match fanout_batch(ctx, ll.meta, Some(rr.meta), cells, scan_spec(ll.scan, CellAccess::Full, Vec::new()), stages, &out_cols, fused_plan.as_ref()).await {
            Err(e) if needs_paged_join(&e) => {
                // Re-read only the leaf inputs at the same snapshot. The Router's
                // partitioned join can spill both input and output runs.
                return router_join(ctx, left, right, op).await;
            }
            result => result?,
        };
        return match fused_plan {
            Some(_) => {
                if local.is_some() && let Some((stmt, values)) = fused_agg_sql {
                    batch = reduce::router_projection(batch, &out_cols, stmt, values)?;
                }
                Ok((batch, true))
            }
            None => Ok((batch, false)),
        };
    }

    // Strategy 1b: Compact PAX-direct dictionary-encoded Star-Schema Join + FusedPartialAgg.
    // Extracts a unique-PK integer dimension as `(keys, u16 dict ids)` and broadcasts a tiny
    // canonical `DenseU16`/`SparseU16` lookup map to fact shards, eliminating row materialization
    // and multi-megabyte `Vec<Row>` bincode copies while keeping `copr_cache` deterministic.
    if let Some((stmt, scalars)) = fused_agg_sql
        && let Some(batch) =
            try_exec_compact_star_join_agg(ctx, &left, &right, &jp, stmt, scalars).await?
    {
        return Ok((batch, true));
    }

    // Strategy 2/3/4: Asymmetric build-first evaluation for BatchKeys, BroadcastHashJoin, or RuntimeFilter!
    let (left_is_leaf, right_is_leaf) = (extract_leaf(&left).is_some(), extract_leaf(&right).is_some());
    let eval_left_first = prefer_eval_left_first(&left, &right, &jp, true);
    let probe_is_leaf = if eval_left_first { right_is_leaf } else { left_is_leaf };
    if (left_is_leaf || right_is_leaf) && probe_is_leaf {
        let (build_node, probe_node, local_is_left) = if eval_left_first { (left, right, false) } else { (right, left, true) };
        let build_batch = ctx.eval(build_node).await?;
        return join_built(ctx, build_batch, probe_node, local_is_left, op, jp, fused_agg_sql).await;
    }

    router_join(ctx, left, right, op).await
}

async fn join_built(
    ctx: &BatchContext<'_>,
    build_batch: Batch,
    probe_node: RelPlan,
    local_is_left: bool,
    op: hash::Operation,
    jp: JoinParams,
    fused_agg_sql: Option<(&str, &HashMap<String, Datum>)>,
) -> DbResult<(Batch, bool)> {
    let probe_leaf = extract_leaf(&probe_node).unwrap();
    let out_cols = if local_is_left {
        join_out_cols(probe_leaf.cols, &build_batch.cols, jp.kind)
    } else {
        join_out_cols(&build_batch.cols, probe_leaf.cols, jp.kind)
    };

    if build_batch.run.count == 0
        && matches!(jp.kind, CellJoinKind::Inner | CellJoinKind::Semi)
        && (jp.kind == CellJoinKind::Inner || local_is_left)
    {
        return Ok((Batch::empty(out_cols, &ctx.budget)?, false));
    }

    let small_is_left = !local_is_left;
    let fused_plan_opt = match fused_agg_sql {
        Some((s, sc)) => try_plan_fused_agg(&out_cols, s, sc)?,
        None => None,
    };
    let finish_router_join = |build_b: Batch,
                              probe_b: Batch,
                              op: hash::Operation,
                              fused_plan: Option<FusedAggPlan>| async move {
        let (l_b, r_b) = if small_is_left { (build_b, probe_b) } else { (probe_b, build_b) };
        if let Some(fp) = fused_plan
            && let hash::Operation::Join(Join::Inner, ref eqs, None) = op
            && l_b.run.is_in_memory()
            && r_b.run.is_in_memory()
        {
            let eqs_c = eqs.clone();
            let b_ctx = ctx.budget.clone();
            return tokio::task::spawn_blocking(move || -> DbResult<(Batch, bool)> {
                if let (Some(l_rows), Some(r_rows)) = (l_b.run.mem_rows(), r_b.run.mem_rows())
                    && let Some(partial) = simpledb_sql::cell_task::try_exec_router_int_join_agg(
                        &l_b.cols,
                        l_rows,
                        &r_b.cols,
                        r_rows,
                        &eqs_c,
                        &fp.cell_spec,
                        &b_ctx.qos,
                    )?
                {
                    let tbl = merge_fused_partial_agg(&fp, vec![partial], &b_ctx.qos)?;
                    return Ok((Batch::from_table(tbl, &b_ctx)?, true));
                }
                Ok((hash::execute(l_b, r_b, op, &b_ctx)?, false))
            })
            .await
            .map_err(|e| int_err(format!("relational worker failed: {e}")))?;
        }
        Ok::<_, simpledb_common::DbError>((ctx.worker(move |b| hash::execute(l_b, r_b, op, b)).await?, false))
    };

    {
        // Strategy 2: Routed BatchKeys multi-point PK lookup.
        let batch_keys_safe = match jp.kind {
            CellJoinKind::Inner => true,
            CellJoinKind::Right => !small_is_left,
            CellJoinKind::Left | CellJoinKind::Semi | CellJoinKind::Anti => small_is_left,
        };
        if batch_keys_safe && let Some(routed) = try_extract_batch_keys(&build_batch, small_is_left, &probe_leaf, &jp)? {
            let specs = routed
                .into_iter()
                .map(|(cid, ks)| (cid, CellTaskSpec { version: CELL_TASK_VERSION, scan: scan_spec(probe_leaf.scan, CellAccess::BatchKeys(ks), Vec::new()), stages: Vec::new() }))
                .collect();
            let probe_batch = fanout_cell_fold(ctx, probe_leaf.meta, None, specs,
                Batch::empty(probe_leaf.cols.to_vec(), &ctx.budget)?, exchange::append_rows).await?;
            return finish_router_join(build_batch, probe_batch, op, fused_plan_opt).await;
        }

        // Strategy 3: BroadcastHashJoin (+ optional FusedPartialAgg) on Cells.
        // Replicating a large build batch (> 25k rows or > 4 MiB) to many cells builds N
        // independent hash tables and multiplies wire traffic by N. Only allow large
        // multi-cell broadcasts for Star-Schema shapes where `FusedPartialAgg` collapses
        // the probe stream on the cells AND the probe side is not already keyed on its
        // unique primary key (broadcasting a fact slice onto a PK-keyed dimension table
        // is strictly slower than pulling the dimension table via RuntimeFilter/RouterHash).
        let build_bcast_bytes =
            simpledb_sql::cell_task::broadcast_build_bytes(build_batch.run.bytes, build_batch.run.count);
        if broadcast_allowed(jp.kind, local_is_left)
            && build_batch.run.is_in_memory()
            && build_batch.run.count <= MAX_BROADCAST_BUILD_ROWS
            && build_bcast_bytes <= MAX_BROADCAST_BUILD_BYTES
        {
            let cells = target_cells_for_scan(probe_leaf.meta, probe_leaf.scan)?;
            let large_multi_cell = cells.len() > 2
                && (build_batch.run.count > 25_000 || build_bcast_bytes > (4 << 20));
            let allow_broadcast = if !large_multi_cell {
                true
            } else if fused_plan_opt.is_some() {
                let pk_indices = probe_leaf.meta.schema.pk_col_indices();
                let probe_key_covers_pk = !probe_leaf.meta.schema.has_implicit_rowid
                    && !pk_indices.is_empty()
                    && {
                        let (small_scope, probe_scope) =
                            (scope_of(&build_batch.cols), scope_of(probe_leaf.cols));
                        let mut covered = vec![false; pk_indices.len()];
                        for (lsql, rsql) in &jp.equi_pairs {
                            if let Some((_, phys_ci, _, _)) = resolve_probe_equi_pair(
                                lsql,
                                rsql,
                                small_is_left,
                                jp.membership,
                                &build_batch.cols,
                                &small_scope,
                                &probe_leaf,
                                &probe_scope,
                            ) && let Some(pos) = pk_indices.iter().position(|&c| c == phys_ci)
                            {
                                covered[pos] = true;
                            }
                        }
                        covered.into_iter().all(|b| b)
                    };
                !probe_key_covers_pk
            } else {
                false
            };
            if allow_broadcast {
                let build_rows = build_batch.run.mem_rows().unwrap_or(&[]);
                let right_has_null = jp.membership && jp.kind == CellJoinKind::Anti && build_rows.iter().any(|r| r.first().is_none_or(Datum::is_null));
                // Avoid attaching a large ExactI64/Bloom runtime filter when BroadcastHashJoin
                // already has the build table on the Cell (fast path pushes [min_key, max_key]
                // ZoneMaps automatically without extra wire payload or O(log N) binary searches).
                let rfs = if matches!(jp.kind, CellJoinKind::Inner | CellJoinKind::Semi) && build_rows.len() <= 256 {
                    try_build_runtime_filter(&build_batch, small_is_left, &probe_leaf, &jp)?.into_iter().collect()
                } else {
                    Vec::new()
                };
                let mut stages = vec![CellStage::BroadcastHashJoin {
                    local_is_left,
                    kind: jp.kind,
                    build_cols: build_batch.cols.clone(),
                    build_rows: build_rows.to_vec(),
                    equi_pairs_sql: jp.equi_pairs.clone(),
                    inequalities_sql: jp.inequalities.clone(),
                    residual_on_sql: jp.residual_on.clone(),
                    membership: jp.membership,
                    right_has_null,
                }];
                if let Some(ref fp) = fused_plan_opt { stages.push(CellStage::FusedPartialAgg(fp.cell_spec.clone())); }
                let batch = match fanout_batch(ctx, probe_leaf.meta, None, cells, scan_spec(probe_leaf.scan, CellAccess::Full, rfs), stages, &out_cols, fused_plan_opt.as_ref()).await {
                    Err(e) if needs_paged_join(&e) => return finish_router_join(build_batch, ctx.eval(probe_node).await?, op, fused_plan_opt).await,
                    result => result?,
                };
                return Ok((batch, fused_plan_opt.is_some()));
            }
        }

        // Strategy 4: RuntimeFilter pushdown into probe leaf Cell scan.
        let rf_safe = match jp.kind {
            CellJoinKind::Inner => true,
            CellJoinKind::Right => !small_is_left,
            CellJoinKind::Left | CellJoinKind::Semi => small_is_left,
            CellJoinKind::Anti => false,
        };
        if rf_safe && let Some(rf) = try_build_runtime_filter(&build_batch, small_is_left, &probe_leaf, &jp)? {
            let cells = target_cells_for_scan(probe_leaf.meta, probe_leaf.scan)?;
            let probe_batch = match fanout_batch(ctx, probe_leaf.meta, None, cells, scan_spec(probe_leaf.scan, CellAccess::Full, vec![rf]), Vec::new(), probe_leaf.cols, None).await {
                Err(e) if needs_paged_join(&e) => return finish_router_join(build_batch, ctx.eval(probe_node).await?, op, fused_plan_opt).await,
                result => result?,
            };
            return finish_router_join(build_batch, probe_batch, op, fused_plan_opt).await;
        }
    }

    let probe_batch = ctx.eval(probe_node).await?;
    finish_router_join(build_batch, probe_batch, op, fused_plan_opt).await
}

/// Compact dictionary-encoded Star-Schema Inner Join + `FusedPartialAgg`.
async fn try_exec_compact_star_join_agg(
    ctx: &BatchContext<'_>,
    left: &RelPlan,
    right: &RelPlan,
    jp: &JoinParams,
    stmt: &str,
    scalars: &HashMap<String, Datum>,
) -> DbResult<Option<Batch>> {
    if jp.kind != CellJoinKind::Inner
        || jp.residual_on.is_some()
        || !jp.inequalities.is_empty()
        || jp.membership
        || jp.equi_pairs.len() != 1
    {
        return Ok(None);
    }
    let (Some(ll), Some(rr)) = (extract_leaf(left), extract_leaf(right)) else {
        return Ok(None);
    };
    let has_virt = |leaf: &LeafRef<'_>| {
        leaf.meta
            .schema
            .columns
            .iter()
            .any(|c| c.generated.as_ref().is_some_and(|g| !g.stored))
    };
    if has_virt(&ll) || has_virt(&rr) {
        return Ok(None);
    }
    let out_cols = join_out_cols(ll.cols, rr.cols, CellJoinKind::Inner);
    let Some(fused_plan) = try_plan_fused_agg(&out_cols, stmt, scalars)? else {
        return Ok(None);
    };
    let agg = &fused_plan.cell_spec;
    if agg.where_sql.is_some() || agg.input_cols.len() != out_cols.len() {
        return Ok(None);
    }
    let (lsql, rsql) = &jp.equi_pairs[0];
    let (lscope, rscope) = (scope_of(ll.cols), scope_of(rr.cols));
    let Some(lci) = parse_single_expr(lsql).ok().and_then(|e| ex::try_resolve_col(&e, &lscope)) else {
        return Ok(None);
    };
    let Some(rci) = parse_single_expr(rsql).ok().and_then(|e| ex::try_resolve_col(&e, &rscope)) else {
        return Ok(None);
    };
    if !is_signed_int(&ll.cols[lci].data_type) || !is_signed_int(&rr.cols[rci].data_type) {
        return Ok(None);
    }
    let (Some(&lphys), Some(&rphys)) = (ll.scan.columns().get(lci), rr.scan.columns().get(rci)) else {
        return Ok(None);
    };
    let agg_scope = scope_of(&agg.input_cols);

    // Try right-as-dim (`local_is_left = true`) first, then left-as-dim (`local_is_left = false`).
    let mut chosen = None;
    for (dim, dim_key_phys, fact, local_is_left) in [
        (&rr, rphys, &ll, true),
        (&ll, lphys, &rr, false),
    ] {
        let dsch = &dim.meta.schema;
        if dsch.has_implicit_rowid || dsch.pk_col_indices() != [dim_key_phys] {
            continue;
        }
        let dim_est = simpledb_sql::cbo::estimate_leaf_rows_online(
            dsch,
            Some(dim.scan.alias()),
            None,
            None,
            leaf_online_rows(dim),
            dim.scan.filters().len(),
        )
        .ceil() as u64;
        if dim_est > MAX_BROADCAST_BUILD_ROWS as u64 {
            continue;
        }
        let fact_cells = target_cells_for_scan(fact.meta, fact.scan)?;
        if fact_cells.len() < 2 && !fact.scan.filters().is_empty() {
            continue;
        }
        let (fact_start, fact_end, dim_start) = if local_is_left {
            (0usize, fact.cols.len(), fact.cols.len())
        } else {
            (dim.cols.len(), dim.cols.len() + fact.cols.len(), 0usize)
        };

        // Verify all aggregates come strictly from `fact` (or `COUNT(*)`) with supported ops.
        let mut aggs_ok = true;
        for it in &agg.agg_items {
            match &it.op {
                simpledb_sql::partial_agg::PartialAggOp::CountStar => {}
                simpledb_sql::partial_agg::PartialAggOp::CountExpr { expr_sql, distinct: false }
                | simpledb_sql::partial_agg::PartialAggOp::Sum { expr_sql, distinct: false }
                | simpledb_sql::partial_agg::PartialAggOp::Avg { expr_sql, distinct: false }
                | simpledb_sql::partial_agg::PartialAggOp::Min { expr_sql }
                | simpledb_sql::partial_agg::PartialAggOp::Max { expr_sql } => {
                    let Some(ici) = parse_single_expr(expr_sql)
                        .ok()
                        .and_then(|e| ex::try_resolve_col(&e, &agg_scope))
                    else {
                        aggs_ok = false;
                        break;
                    };
                    if ici < fact_start || ici >= fact_end {
                        aggs_ok = false;
                        break;
                    }
                    let fproj = ici - fact_start;
                    let needs_int = !matches!(
                        &it.op,
                        simpledb_sql::partial_agg::PartialAggOp::CountExpr { .. }
                    );
                    if needs_int && !is_signed_int(&fact.cols[fproj].data_type) {
                        aggs_ok = false;
                        break;
                    }
                }
                _ => {
                    aggs_ok = false;
                    break;
                }
            }
        }
        if !aggs_ok {
            continue;
        }

        // Collect distinct dim GB columns and validate probe GB columns.
        let mut build_gb_cols: Vec<(usize, Collation)> = Vec::new();
        let mut val_phys_cols: Vec<(usize, Collation)> = Vec::new();
        let mut probe_gb_count = 0usize;
        let mut gb_ok = true;
        for gsql in &agg.group_by_sql {
            let Some(ge) = parse_single_expr(gsql).ok() else {
                gb_ok = false;
                break;
            };
            let Some(ici) = ex::try_resolve_col(&ge, &agg_scope) else {
                gb_ok = false;
                break;
            };
            let coll = ex::expr_collation(&ge, &agg_scope);
            if coll == Collation::GbkChineseCi {
                gb_ok = false;
                break;
            }
            if ici >= fact_start && ici < fact_end {
                let dt = &fact.cols[ici - fact_start].data_type;
                if !(is_signed_int(dt) || matches!(dt, DataType::Varchar(_) | DataType::Text)) {
                    gb_ok = false;
                    break;
                }
                probe_gb_count += 1;
            } else {
                let bci = ici - dim_start;
                if !build_gb_cols.iter().any(|&(c, gc)| c == bci && gc == coll) {
                    let Some(&phys) = dim.scan.columns().get(bci) else {
                        gb_ok = false;
                        break;
                    };
                    build_gb_cols.push((bci, coll));
                    val_phys_cols.push((phys, coll));
                }
            }
        }
        if !gb_ok || probe_gb_count > 4 || val_phys_cols.len() > 4 {
            continue;
        }
        chosen = Some((dim, dim_key_phys, fact, fact_cells, local_is_left, build_gb_cols, val_phys_cols));
        break;
    }

    let Some((dim, dim_key_phys, fact, fact_cells, local_is_left, build_gb_cols, val_phys_cols)) = chosen else {
        return Ok(None);
    };
    if fact_cells.is_empty() {
        let tbl = merge_fused_partial_agg(&fused_plan, Vec::new(), &ctx.budget.qos)?;
        return Ok(Some(Batch::from_table(tbl, &ctx.budget)?));
    }

    // Phase 1: Compact PAX-direct extraction of dimension `(key -> dict_id)` across dim shards.
    let dim_cells = target_cells_for_scan(dim.meta, dim.scan)?;
    let dim_stages = vec![CellStage::CompactIntDimExtract {
        key_phys_col: dim_key_phys,
        val_phys_cols: val_phys_cols.clone(),
    }];
    let dim_outs = match fanout_uniform(
        ctx,
        dim.meta,
        None,
        dim_cells,
        scan_spec(dim.scan, CellAccess::Full, Vec::new()),
        dim_stages,
    )
    .await
    {
        Ok(v) => v,
        Err(e) if needs_paged_join(&e) => return Ok(None),
        Err(e) => return Err(e),
    };

    // Phase 2: Merge shard dictionaries and assemble canonical `DenseU16` / `SparseU16` map.
    let mut raw_dict: Vec<Vec<Datum>> = Vec::new();
    let mut dict_map: HashMap<Vec<ex::EqKey>, u16> = HashMap::new();
    let mut shard_data: Vec<(Vec<i64>, Vec<u16>, Vec<u16>)> = Vec::with_capacity(dim_outs.len());
    let mut total_keys = 0usize;
    let mut min_key = i64::MAX;
    let mut max_key = i64::MIN;
    let mut eq_scratch: Vec<ex::EqKey> = Vec::with_capacity(val_phys_cols.len());

    for out in dim_outs {
        let CellTaskOutput::CompactDim { dict, keys, gids, .. } = out else {
            return Err(int_err("expected CompactDim from CellTask"));
        };
        if keys.len() != gids.len() {
            return Ok(None);
        }
        total_keys = total_keys.saturating_add(keys.len());
        if total_keys > MAX_BROADCAST_BUILD_ROWS {
            return Ok(None);
        }
        let mut remap = Vec::with_capacity(dict.len());
        for tuple in dict {
            eq_scratch.clear();
            for (d, &(_, coll)) in tuple.iter().zip(&val_phys_cols) {
                if matches!(d, Datum::Bytes(_) | Datum::Jsonb(_)) && coll.normalizes_keys() {
                    return Ok(None);
                }
                eq_scratch.push(ex::EqKey::from_datum(d, coll));
            }
            let gid = if let Some(&existing) = dict_map.get(eq_scratch.as_slice()) {
                existing
            } else {
                if raw_dict.len() >= 65_534 {
                    return Ok(None);
                }
                let id = raw_dict.len() as u16;
                dict_map.insert(eq_scratch.clone(), id);
                raw_dict.push(tuple);
                id
            };
            remap.push(gid);
        }
        for &k in &keys {
            if k < min_key { min_key = k; }
            if k > max_key { max_key = k; }
        }
        shard_data.push((keys, gids, remap));
    }

    if total_keys == 0 {
        record_leaf_rows(dim.meta, dim.scan, 0);
        let tbl = merge_fused_partial_agg(&fused_plan, Vec::new(), &ctx.budget.qos)?;
        return Ok(Some(Batch::from_table(tbl, &ctx.budget)?));
    }
    record_leaf_rows(dim.meta, dim.scan, total_keys as u64);

    let span = (max_key as i128) - (min_key as i128) + 1;
    let dense_limit = ((total_keys as i128).saturating_mul(4)).clamp(4096, 2_000_000);
    let (canon_dict, map) = if span > 0 && span <= dense_limit {
        let mut slots = vec![0u16; span as usize];
        for (keys, gids, remap) in shard_data {
            for (k, g) in keys.into_iter().zip(gids) {
                let off = k.wrapping_sub(min_key) as u64 as usize;
                if slots[off] != 0 {
                    return Ok(None);
                }
                let Some(&global_g) = remap.get(g as usize) else {
                    return Ok(None);
                };
                slots[off] = global_g + 1;
            }
        }
        // Canonicalize dictionary ordering in ascending key order so wire payload and
        // `copr_cache` keys are 100% deterministic regardless of shard completion order.
        let mut canon_remap = vec![u16::MAX; raw_dict.len()];
        let mut canon_dict = Vec::with_capacity(raw_dict.len());
        for s in &mut slots {
            if *s != 0 {
                let old = (*s - 1) as usize;
                let next_id = if canon_remap[old] != u16::MAX {
                    canon_remap[old]
                } else {
                    let id = canon_dict.len() as u16;
                    canon_remap[old] = id;
                    canon_dict.push(std::mem::take(&mut raw_dict[old]));
                    id
                };
                *s = next_id + 1;
            }
        }
        (canon_dict, CompactBroadcastMap::DenseU16 { min_key, slots })
    } else {
        let mut pairs: Vec<(i64, u16)> = Vec::with_capacity(total_keys);
        for (keys, gids, remap) in shard_data {
            for (k, g) in keys.into_iter().zip(gids) {
                let Some(&global_g) = remap.get(g as usize) else {
                    return Ok(None);
                };
                pairs.push((k, global_g));
            }
        }
        pairs.sort_unstable_by_key(|&(k, _)| k);
        if pairs.windows(2).any(|w| w[0].0 == w[1].0) {
            return Ok(None);
        }
        let mut canon_remap = vec![u16::MAX; raw_dict.len()];
        let mut canon_dict = Vec::with_capacity(raw_dict.len());
        let mut out_keys = Vec::with_capacity(pairs.len());
        let mut out_gids = Vec::with_capacity(pairs.len());
        for (k, old_g) in pairs {
            let old = old_g as usize;
            let next_id = if canon_remap[old] != u16::MAX {
                canon_remap[old]
            } else {
                let id = canon_dict.len() as u16;
                canon_remap[old] = id;
                canon_dict.push(std::mem::take(&mut raw_dict[old]));
                id
            };
            out_keys.push(k);
            out_gids.push(next_id);
        }
        (canon_dict, CompactBroadcastMap::SparseU16 { keys: out_keys, gids: out_gids })
    };

    if compact_broadcast_bytes(&canon_dict, &map) > MAX_BROADCAST_BUILD_BYTES {
        return Ok(None);
    }

    // Phase 3: Broadcast compact lookup map to fact shards and run fused PAX-direct probe+agg.
    let fact_stages = vec![
        CellStage::CompactIntBroadcastJoin {
            local_is_left,
            build_cols: dim.cols.to_vec(),
            build_gb_cols,
            dict: canon_dict,
            map,
            equi_pair_sql: jp.equi_pairs[0].clone(),
        },
        CellStage::FusedPartialAgg(fused_plan.cell_spec.clone()),
    ];
    match fanout_batch(
        ctx,
        fact.meta,
        None,
        fact_cells,
        scan_spec(fact.scan, CellAccess::Full, Vec::new()),
        fact_stages,
        &out_cols,
        Some(&fused_plan),
    )
    .await
    {
        Ok(batch) => Ok(Some(batch)),
        Err(e) if needs_paged_join(&e) => Ok(None),
        Err(e) => Err(e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use simpledb_catalog::{
        ColumnDef, GlobalCatalogCache, GlobalCatalogStore, HashAlgo, MemoryGlobalCatalog,
        PartitionSpec, TableSchema,
    };
    use simpledb_sql::DistributedPlan;
    use std::sync::Arc;

    fn mk_schema_for_join(table_id: u32, name: &str, pk: Vec<&str>, ncols: usize) -> TableSchema {
        let columns: Vec<ColumnDef> = (0..ncols)
            .map(|i| ColumnDef {
                col_id: (i + 1) as u16,
                name: pk
                    .get(i)
                    .map(|s| (*s).to_owned())
                    .unwrap_or_else(|| format!("c{i}")),
                data_type: DataType::BigInt,
                declared_type: None,
                nullable: false,
                default_expr_sql: None,
                auto_increment: false,
                collation: Collation::Utf8mb4Bin,
                generated: None,
                on_update_precision: None,
                comment: None,
            })
            .collect();
        let part = PartitionSpec::new_hash(
            vec![pk[0].to_owned()],
            HashAlgo::ConsistentFmix,
            2,
            &["c0".into(), "c1".into()],
        )
        .unwrap();
        TableSchema {
            default_collation: Collation::Utf8mb4Bin,
            table_id,
            db_id: 1,
            name: name.into(),
            columns,
            primary_key: pk.into_iter().map(str::to_owned).collect(),
            has_implicit_rowid: false,
            indexes: vec![],
            foreign_keys: vec![],
            check_constraints: vec![],
            has_inbound_fks: false,
            has_triggers: false,
            next_col_id: (ncols + 1) as u16,
            next_index_id: 1,
            blob_inline_threshold_bytes: 32,
            partition: Some(part),
            schema_version: 1,
            partition_group: None,
            comment: None,
            created_at_unix: 0,
        }
    }

    #[tokio::test]
    async fn prefer_eval_left_first_uses_live_online_row_counts_instead_of_tpch_shape_priors() {
        // Composite-PK 12-col table on the left vs single-PK 3-col table on the right.
        let store = MemoryGlobalCatalog::new();
        for sch in [
            mk_schema_for_join(9701, "l_comp", vec!["k1", "k2"], 12),
            mk_schema_for_join(9702, "r_narrow", vec!["id"], 3),
        ] {
            store
                .upsert_table(GlobalTableMeta {
                    tenant_slug: "default".into(),
                    tenant_id: 77,
                    db_name: "default".into(),
                    db_id: 1,
                    schema: sch,
                    schema_version: 1,
                    partition_epoch: 1,
                    updated_at_ms: 0,
                    state: Default::default(),
                    index_states: Default::default(),
                })
                .await
                .unwrap();
        }
        let cache = GlobalCatalogCache::new(store);
        cache.refresh().await.unwrap();
        let stmts = simpledb_sql::parser::parse_sql(
            "SELECT l_comp.k1, r_narrow.id FROM l_comp JOIN r_narrow ON l_comp.k1 = r_narrow.id",
        )
        .unwrap();
        let sqlparser::ast::Statement::Query(q) = &stmts[0] else { panic!() };
        let DistributedPlan::Relational { root, .. } =
            simpledb_sql::rel_plan::plan_relational_query(("default", "default", &cache), q)
                .unwrap()
        else {
            panic!()
        };
        let RelPlan::ProjectFilterAggWindow { input, .. } = *root else { panic!() };
        let RelPlan::HashJoin {
            left,
            right,
            equi_pairs_sql,
            ..
        } = *input
        else {
            panic!()
        };
        let jp = JoinParams {
            kind: CellJoinKind::Inner,
            equi_pairs: equi_pairs_sql,
            inequalities: vec![],
            residual_on: None,
            membership: false,
        };

        // 1. Live online observation: left has ONLY 40 rows, right has 500_000 rows!
        //    Must evaluate LEFT first (build_left = true), reversing old TPC-H shape prior.
        simpledb_sql::cbo::record_online_table_rows(77, 1, 9701, 1, 1, 40, true);
        simpledb_sql::cbo::record_online_table_rows(77, 1, 9702, 1, 1, 500_000, true);
        assert!(
            prefer_eval_left_first(&left, &right, &jp, true),
            "live online counts (40 vs 500k) must pick left as build side"
        );

        // 2. Flip live counts: left has 500_000 rows, right has 40 rows -> evaluate RIGHT first!
        simpledb_sql::cbo::record_online_table_rows(77, 1, 9701, 1, 1, 500_000, true);
        simpledb_sql::cbo::record_online_table_rows(77, 1, 9702, 1, 1, 40, true);
        assert!(
            !prefer_eval_left_first(&left, &right, &jp, true),
            "live online counts (500k vs 40) must pick right as build side"
        );

        simpledb_sql::cbo::clear_online_table_rows(77, 1, 9701);
        simpledb_sql::cbo::clear_online_table_rows(77, 1, 9702);
    }

    /// Recursively evaluate a planned `RelPlan` tree over in-memory table data using
    /// the router's `hash::execute` and `eval_rel_select` to verify exact SQL semantics
    /// of decorrelated scalar joins, null-rejecting LEFT->INNER, and pushed IN semi-joins.
    fn eval_plan_in_memory(
        node: &RelPlan,
        tables: &HashMap<String, (TableSchema, Vec<simpledb_common::Row>)>,
        budget: &crate::dist_rel::spool::Budget,
    ) -> RelTable {
        match node {
            RelPlan::Leaf {
                plan,
                scan: Some(scan),
                out_cols: Some(cols),
            } => {
                let DistributedPlan::DistributedSelect { meta, .. } = plan.as_ref() else {
                    panic!("expected DistributedSelect leaf");
                };
                let (sch, base_rows) = &tables[&meta.schema.name];
                let full_cols: Vec<RelCol> = sch
                    .columns
                    .iter()
                    .map(|c| RelCol {
                        alias: Some(scan.alias().to_owned()),
                        name: c.name.clone(),
                        data_type: c.data_type.clone(),
                        collation: c.collation,
                    })
                    .collect();
                let full_scope = scope_of(&full_cols);
                let preds: Vec<EvalStep> = scan
                    .filters()
                    .iter()
                    .map(|f| EvalStep::compile(parse_single_expr(f).unwrap().as_ref(), &full_scope))
                    .collect();
                let rows = base_rows
                    .iter()
                    .filter(|r| {
                        preds
                            .iter()
                            .all(|p| p.eval(r, &full_scope).unwrap().as_bool() == Some(true))
                    })
                    .map(|r| scan.columns().iter().map(|&ci| r[ci].clone()).collect())
                    .collect();
                RelTable {
                    cols: cols.clone(),
                    rows,
                }
            }
            RelPlan::ReAlias {
                input,
                alias,
                col_aliases,
                ..
            } => eval_plan_in_memory(input, tables, budget)
                .re_alias(alias, col_aliases)
                .unwrap(),
            RelPlan::HashJoin {
                left,
                right,
                join_type,
                equi_pairs_sql,
                residual_on_sql,
            } => {
                let l = Batch::from_table(eval_plan_in_memory(left, tables, budget), budget).unwrap();
                let r = Batch::from_table(eval_plan_in_memory(right, tables, budget), budget).unwrap();
                hash::execute(
                    l,
                    r,
                    hash::Operation::Join(*join_type, equi_pairs_sql.clone(), residual_on_sql.clone()),
                    budget,
                )
                .unwrap()
                .collect(budget)
                .unwrap()
            }
            RelPlan::SemiAntiJoin { outer, inner, kind } => {
                let l = Batch::from_table(eval_plan_in_memory(outer, tables, budget), budget).unwrap();
                let r = Batch::from_table(eval_plan_in_memory(inner, tables, budget), budget).unwrap();
                hash::execute(l, r, hash::Operation::Filter(kind.clone()), budget)
                    .unwrap()
                    .collect(budget)
                    .unwrap()
            }
            RelPlan::ProjectFilterAggWindow {
                input,
                query_sql,
                scalar_subs,
            } => {
                assert!(scalar_subs.is_empty());
                let inp = eval_plan_in_memory(input, tables, budget);
                simpledb_sql::rel_plan::eval_rel_select(inp, query_sql, &HashMap::new(), &budget.qos)
                    .unwrap()
            }
            other => panic!("unexpected RelPlan node in test evaluator: {}", other.describe()),
        }
    }

    #[tokio::test]
    async fn rel_plan_decorrelation_outer_to_inner_and_q20_parity_against_sql_engine() {
        use simpledb_catalog::{
            CatalogManager, GlobalCatalogCache, GlobalCatalogStore, MemoryGlobalCatalog,
            TenantRegistry,
            txn::TxnManager,
        };
        use simpledb_common::{
            Durability, TenantContext,
            config::{ObjectStoreConfig, StorageConfig, TxnConfig},
        };
        use simpledb_sql::{QueryQos, QueryRequestOpts, SqlEngine, rel_plan::plan_relational_query};
        use simpledb_storage::{PrimaryStorage, StorageEngine};
        use std::time::Duration;

        // 1. Reference single-node SqlEngine oracle.
        let cfg = StorageConfig {
            object_store: ObjectStoreConfig::Memory,
            group_commit_interval_ms: 1,
            ..StorageConfig::default()
        };
        let primary = PrimaryStorage::open(cfg).await.unwrap();
        let eng: Arc<dyn StorageEngine> = primary.clone();
        let tenants = TenantRegistry::new(eng.clone());
        tenants.bootstrap().await.unwrap();
        let catalog = CatalogManager::new(eng.clone());
        let txn_mgr = TxnManager::new("parity", TxnConfig::default(), eng.clone());
        let sql_eng = SqlEngine::new(eng, txn_mgr, catalog.clone(), tenants, 256, 2000);
        let tenant = TenantContext::default_tenant();
        let opts = QueryRequestOpts {
            durability: Durability::Async,
            ..QueryRequestOpts::default()
        };
        let run_sql = |q: &str| {
            let sql_eng = &sql_eng;
            let tenant = &tenant;
            let opts = opts.clone();
            let q = q.to_owned();
            async move { sql_eng.execute(tenant, opts, &q, &[]).await.unwrap().rows }
        };

        run_sql("CREATE TABLE part (p_partkey BIGINT PRIMARY KEY, p_name VARCHAR(64))").await;
        run_sql("CREATE TABLE partsupp (ps_partkey BIGINT, ps_suppkey BIGINT, ps_availqty BIGINT, ps_supplycost BIGINT, PRIMARY KEY (ps_partkey, ps_suppkey))").await;
        run_sql("CREATE TABLE lineitem (l_orderkey BIGINT, l_linenumber BIGINT, l_partkey BIGINT, l_suppkey BIGINT, l_quantity BIGINT, l_extendedprice BIGINT, l_shipdate DATE, PRIMARY KEY (l_orderkey, l_linenumber))").await;

        run_sql("INSERT INTO part VALUES (1, 'forest green'), (2, 'forest blue'), (3, 'ocean red'), (4, 'forest empty')").await;
        run_sql("INSERT INTO partsupp VALUES (1, 10, 100, 50), (1, 20, 5, 60), (2, 10, 30, 70), (3, 10, 200, 80), (4, 10, 2, 90), (4, 20, 0, 95)").await;
        run_sql("INSERT INTO lineitem VALUES \
            (100, 1, 1, 10, 40, 400, DATE '1994-03-01'), \
            (101, 1, 1, 10, 60, 600, DATE '1994-06-01'), \
            (102, 1, 1, 20, 50, 500, DATE '1994-05-01'), \
            (103, 1, 2, 10, 100, 1000, DATE '1994-07-01'), \
            (104, 1, 2, 10, 20, 200, DATE '1993-12-31'), \
            (105, 1, 3, 10, 10, 100, DATE '1994-04-01')").await;

        // 2. Mirror identical schemas + rows into a partitioned GlobalCatalogCache for RelPlan.
        let store = MemoryGlobalCatalog::new();
        let cells = vec!["c0".into(), "c1".into()];
        let mut tables = HashMap::new();
        for (name, pcol) in [
            ("part", "p_partkey"),
            ("partsupp", "ps_partkey"),
            ("lineitem", "l_orderkey"),
        ] {
            let mut sch = catalog
                .get_table(tenant.tenant_id, "default", name, None)
                .await
                .unwrap()
                .unwrap();
            let rows = run_sql(&format!("SELECT * FROM {name}")).await;
            sch.partition = Some(
                PartitionSpec::new_hash(vec![pcol.into()], HashAlgo::ConsistentFmix, 2, &cells)
                    .unwrap(),
            );
            tables.insert(name.to_owned(), (sch.clone(), rows));
            store
                .upsert_table(GlobalTableMeta {
                    tenant_slug: "default".into(),
                    tenant_id: tenant.tenant_id,
                    db_name: "default".into(),
                    db_id: sch.db_id,
                    schema: sch,
                    schema_version: 1,
                    partition_epoch: 1,
                    updated_at_ms: 0,
                    state: Default::default(),
                    index_states: Default::default(),
                })
                .await
                .unwrap();
        }
        let cache = GlobalCatalogCache::new(store);
        cache.refresh().await.unwrap();
        let qos = QueryQos::new(&tenant, Duration::from_secs(10), Default::default());
        let budget = crate::dist_rel::spool::Budget::new(&qos);

        let queries = [
            // Q20 exact inner shape (LEFT->INNER + IN pushed below lineitem GROUP BY)
            "SELECT ps_suppkey FROM partsupp \
             WHERE ps_partkey IN (SELECT p_partkey FROM part WHERE p_name LIKE 'forest%') \
             AND ps_availqty > (SELECT 0.5 * SUM(l_quantity) FROM lineitem \
                                WHERE l_partkey = ps_partkey AND l_suppkey = ps_suppkey \
                                  AND l_shipdate >= DATE '1994-01-01' AND l_shipdate < DATE '1995-01-01') \
             ORDER BY ps_suppkey",
            // Q20 variant: flipped agg * 0.5 + extra projected columns
            "SELECT ps_partkey, ps_suppkey, ps_supplycost FROM partsupp \
             WHERE ps_partkey IN (SELECT p_partkey FROM part WHERE p_name LIKE 'forest%') \
             AND ps_availqty > (SELECT SUM(l_quantity) * 0.5 FROM lineitem \
                                WHERE l_partkey = ps_partkey AND l_suppkey = ps_suppkey) \
             ORDER BY ps_partkey, ps_suppkey",
            // Generalized scalar_join: 10 + 0.5 * AVG(q)
            "SELECT ps_partkey, ps_suppkey FROM partsupp \
             WHERE ps_availqty > (SELECT 10 + 0.5 * AVG(l_quantity) FROM lineitem \
                                  WHERE l_partkey = ps_partkey AND l_suppkey = ps_suppkey) \
             ORDER BY ps_partkey, ps_suppkey",
            // Generalized scalar_join: SUM(a) / COUNT(b)
            "SELECT ps_partkey, ps_suppkey FROM partsupp \
             WHERE ps_availqty < (SELECT SUM(l_extendedprice) / COUNT(l_linenumber) FROM lineitem \
                                  WHERE l_partkey = ps_partkey AND l_suppkey = ps_suppkey) \
             ORDER BY ps_partkey, ps_suppkey",
            // Non-NULL-on-empty scalar_join: COALESCE(SUM(x), 0) MUST include empty-group (4, 10) with availqty=2 > 0!
            "SELECT ps_partkey, ps_suppkey FROM partsupp \
             WHERE ps_availqty > (SELECT COALESCE(SUM(l_quantity), 0) FROM lineitem \
                                  WHERE l_partkey = ps_partkey AND l_suppkey = ps_suppkey) \
             ORDER BY ps_partkey, ps_suppkey",
            // Non-NULL-on-empty scalar_join: COUNT(*) + 1 MUST include empty-group (4, 10) with availqty=2 > 1 and exclude (4, 20) with availqty=0!
            "SELECT ps_partkey, ps_suppkey FROM partsupp \
             WHERE ps_availqty > (SELECT COUNT(*) + 1 FROM lineitem \
                                  WHERE l_partkey = ps_partkey AND l_suppkey = ps_suppkey) \
             ORDER BY ps_partkey, ps_suppkey",
            // Null-rejecting LEFT -> INNER on FROM join
            "SELECT p.p_partkey, l.l_orderkey FROM part p LEFT JOIN lineitem l ON p.p_partkey = l.l_partkey WHERE l.l_quantity >= 50 ORDER BY p.p_partkey, l.l_orderkey",
            // Non-null-rejecting LEFT JOIN (anti-join IS NULL) must preserve unmatched part 4
            "SELECT p.p_partkey FROM part p LEFT JOIN lineitem l ON p.p_partkey = l.l_partkey WHERE l.l_orderkey IS NULL ORDER BY p.p_partkey",
        ];

        for qsql in queries {
            let stmts = simpledb_sql::parser::parse_sql(qsql).unwrap();
            let sqlparser::ast::Statement::Query(q) = &stmts[0] else { panic!() };
            let DistributedPlan::Relational { root, .. } =
                plan_relational_query(("default", "default", &cache), q).unwrap()
            else {
                panic!("expected Relational plan for {qsql}");
            };
            let rel_rows = eval_plan_in_memory(&root, &tables, &budget).rows;
            let oracle_rows = run_sql(qsql).await;
            assert_eq!(rel_rows, oracle_rows, "RelPlan execution diverged from SqlEngine oracle for:\n{qsql}");
        }

        primary.graceful_shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn olap_part2_tpch_exact_shapes_and_generalized_variants_parity_against_sql_engine() {
        use simpledb_catalog::{
            CatalogManager, GlobalCatalogCache, GlobalCatalogStore, MemoryGlobalCatalog,
            TenantRegistry, txn::TxnManager,
        };
        use simpledb_common::{
            Durability, TenantContext,
            config::{ObjectStoreConfig, StorageConfig, TxnConfig},
        };
        use simpledb_sql::{
            QueryQos, QueryRequestOpts, SqlEngine,
            cell_task::{execute_cell_task, merge_fused_partial_agg},
            dist_cell::{CellBudget, cell_stage_insert_rows_budgeted},
            rel_plan::{physical, plan_relational_query},
        };
        use simpledb_storage::{PercolatorStorage, PrimaryStorage, StorageEngine};
        use std::time::Duration;

        // 1. Reference single-node SqlEngine oracle with full TPC-H schema + `brand` table.
        let cfg = StorageConfig {
            object_store: ObjectStoreConfig::Memory,
            group_commit_interval_ms: 1,
            ..StorageConfig::default()
        };
        let primary = PrimaryStorage::open(cfg).await.unwrap();
        let eng: Arc<dyn StorageEngine> = primary.clone();
        let tenants = TenantRegistry::new(eng.clone());
        tenants.bootstrap().await.unwrap();
        let catalog = CatalogManager::new(eng.clone());
        let txn_mgr = TxnManager::new("olap2-parity", TxnConfig::default(), eng.clone());
        let sql_eng = SqlEngine::new(eng, txn_mgr, catalog.clone(), tenants, 256, 2000);
        let tenant = TenantContext::default_tenant();
        let opts = QueryRequestOpts {
            durability: Durability::Async,
            ..QueryRequestOpts::default()
        };
        let run_sql = |q: &str| {
            let sql_eng = &sql_eng;
            let tenant = &tenant;
            let opts = opts.clone();
            let q = q.to_owned();
            async move { sql_eng.execute(tenant, opts, &q, &[]).await.unwrap().rows }
        };

        run_sql("CREATE TABLE region (r_regionkey BIGINT PRIMARY KEY, r_name VARCHAR(32))").await;
        run_sql("CREATE TABLE nation (n_nationkey BIGINT PRIMARY KEY, n_name VARCHAR(32), n_regionkey BIGINT)").await;
        run_sql("CREATE TABLE supplier (s_suppkey BIGINT PRIMARY KEY, s_name VARCHAR(32), s_nationkey BIGINT)").await;
        run_sql("CREATE TABLE customer (c_custkey BIGINT PRIMARY KEY, c_name VARCHAR(32), c_mktsegment VARCHAR(16), c_nationkey BIGINT)").await;
        run_sql("CREATE TABLE brand (b_brandkey BIGINT PRIMARY KEY, b_name VARCHAR(16), b_tier VARCHAR(16))").await;
        run_sql("CREATE TABLE part (p_partkey BIGINT PRIMARY KEY, p_name VARCHAR(64), p_brand VARCHAR(16), p_brandkey BIGINT, p_type VARCHAR(32), p_container VARCHAR(16))").await;
        run_sql("CREATE TABLE partsupp (ps_partkey BIGINT, ps_suppkey BIGINT, ps_availqty BIGINT, ps_supplycost BIGINT, PRIMARY KEY (ps_partkey, ps_suppkey))").await;
        run_sql("CREATE TABLE orders (o_orderkey BIGINT PRIMARY KEY, o_custkey BIGINT, o_orderstatus VARCHAR(4), o_totalprice BIGINT, o_orderdate DATE, o_orderpriority VARCHAR(16), o_shippriority BIGINT)").await;
        run_sql("CREATE TABLE lineitem (l_orderkey BIGINT NOT NULL, l_linenumber BIGINT NOT NULL, l_partkey BIGINT NOT NULL, l_suppkey BIGINT NOT NULL, l_quantity BIGINT NOT NULL, l_extendedprice BIGINT NOT NULL, l_discount BIGINT NOT NULL, l_shipdate DATE NOT NULL, l_commitdate DATE NOT NULL, l_receiptdate DATE NOT NULL, PRIMARY KEY (l_orderkey, l_linenumber))").await;

        run_sql("INSERT INTO region VALUES (1, 'ASIA'), (2, 'EUROPE')").await;
        run_sql("INSERT INTO nation VALUES (10, 'JAPAN', 1), (11, 'SAUDI ARABIA', 1), (20, 'FRANCE', 2)").await;
        run_sql("INSERT INTO supplier VALUES (100, 'Supp_SA_1', 11), (101, 'Supp_SA_2', 11), (200, 'Supp_JP_1', 10), (300, 'Supp_FR_1', 20)").await;
        run_sql("INSERT INTO customer VALUES \
            (1, 'Cust_A', 'BUILDING', 10), \
            (2, 'Cust_B', 'BUILDING', 11), \
            (3, 'Cust_C', 'AUTO', 20), \
            (4, 'Cust_D', 'BUILDING', 20)").await;
        run_sql("INSERT INTO brand VALUES (1, 'Brand#23', 'GOLD'), (2, 'Brand#99', 'BASIC')").await;
        run_sql("INSERT INTO part VALUES \
            (10, 'forest green bolt', 'Brand#23', 1, 'PROMO', 'MED BOX'), \
            (20, 'mint green nut', 'Brand#23', 1, 'STANDARD', 'MED BOX'), \
            (30, 'red washer', 'Brand#99', 2, 'PROMO', 'SM PKG')").await;
        run_sql("INSERT INTO partsupp VALUES \
            (10, 100, 50, 10), (10, 200, 40, 12), \
            (20, 100, 30, 15), (20, 300, 25, 18), \
            (30, 200, 60, 5)").await;
        run_sql("INSERT INTO orders VALUES \
            (1001, 1, 'F', 5000, DATE '1994-06-15', '1-URGENT', 1), \
            (1002, 2, 'F', 7000, DATE '1994-08-20', '2-HIGH', 2), \
            (1003, 1, 'O', 2000, DATE '1995-01-10', '3-MEDIUM', 0), \
            (1004, 3, 'F', 9000, DATE '1994-05-01', '1-URGENT', 1), \
            (1005, 4, 'F', 4000, DATE '1995-06-01', '2-HIGH', 0)").await;
        // Carefully crafted lineitems covering Q3, Q4, Q5, Q9, Q17, Q18, Q21 & all variants:
        // Order 1001 (cust 1, JAPAN/ASIA, F, 1994-06-15):
        //   line 1: part 10, supp 100 (SAUDI ARABIA), qty=10, price=1000, disc=0, late (receipt>commit)
        //   line 2: part 10, supp 200 (JAPAN, same nation as cust 1!), qty=100, price=2000, disc=0, ontime
        //   -> Q21: supp 100 is ONLY late supplier and has other peer 200!
        //   -> Q5: cust 1 (JAPAN) matches supp 200 (JAPAN) in ASIA!
        // Order 1002 (cust 2, SAUDI ARABIA/ASIA, F, 1994-08-20):
        //   line 1: part 20, supp 100 (SA), qty=25, price=1500, disc=0, late
        //   line 2: part 20, supp 101 (SA), qty=30, price=1800, disc=0, late
        //   -> Q21: TWO late suppliers (100 & 101) -> fails NOT EXISTS!
        //   -> Q5: both supp 100 & 101 match cust 2 (SAUDI ARABIA) in ASIA!
        // Order 1003 (cust 1, O, 1995-01-10):
        //   line 1: part 10, supp 100 (SA), qty=200, price=4000, disc=0, late, shipdate > 1995-03-15
        //   -> Q21: only 1 supplier -> fails EXISTS, PASSES standalone NOT EXISTS!
        //   -> Q18: SUM(qty)=200 > 150!
        //   -> Q3: BUILDING, o_orderdate < 1995-03-15, l_shipdate > 1995-03-15!
        // Order 1004 (cust 3, EUROPE, F, 1994-05-01):
        //   line 1: part 30, supp 300 (FR), qty=80, price=1200, disc=0, ontime
        //   line 2: part 10, supp 100 (SA), qty=90, price=1600, disc=0, late
        //   -> Q18: SUM(qty)=170 > 150!
        //   -> Q21: supp 100 is ONLY late supplier and has peer 300!
        // Order 1005 (cust 4, EUROPE, F, 1995-06-01):
        //   line 1: part 20, supp 300 (FR), qty=2, price=500, disc=0, ontime
        //   line 2: part 20, supp 200 (JP), qty=3, price=600, disc=0, ontime
        //   -> Q17: qty=2 & 3 < 0.2 * AVG(part 20)!
        run_sql("INSERT INTO lineitem VALUES \
            (1001, 1, 10, 100, 10, 1000, 0, DATE '1995-04-01', DATE '1994-07-01', DATE '1994-07-10'), \
            (1001, 2, 10, 200, 100, 2000, 0, DATE '1995-04-05', DATE '1994-07-05', DATE '1994-07-01'), \
            (1002, 1, 20, 100, 25, 1500, 0, DATE '1995-04-10', DATE '1994-09-01', DATE '1994-09-12'), \
            (1002, 2, 20, 101, 30, 1800, 0, DATE '1995-02-01', DATE '1994-09-01', DATE '1994-09-15'), \
            (1003, 1, 10, 100, 200, 4000, 0, DATE '1995-05-01', DATE '1995-02-01', DATE '1995-02-20'), \
            (1004, 1, 30, 300, 80, 1200, 0, DATE '1994-06-01', DATE '1994-06-10', DATE '1994-06-05'), \
            (1004, 2, 10, 100, 90, 1600, 0, DATE '1994-06-02', DATE '1994-06-10', DATE '1994-06-25'), \
            (1005, 1, 20, 300, 2, 500, 0, DATE '1995-07-01', DATE '1995-07-10', DATE '1995-07-05'), \
            (1005, 2, 20, 200, 3, 600, 0, DATE '1995-07-02', DATE '1995-07-10', DATE '1995-07-04')").await;

        // 2. Mirror identical schemas + rows into a 2-shard partitioned GlobalCatalogCache
        //    AND real PrimaryStorage shards so we can execute actual CellTasks!
        let open_shard = || async {
            let c = StorageConfig {
                object_store: ObjectStoreConfig::Memory,
                group_commit_interval_ms: 1,
                ..StorageConfig::default()
            };
            let p = PrimaryStorage::open(c).await.unwrap();
            let e: Arc<dyn StorageEngine> = p.clone();
            (p, e)
        };
        let (p0, e0) = open_shard().await;
        let (p1, e1) = open_shard().await;
        let shards: HashMap<String, Arc<dyn StorageEngine>> =
            HashMap::from([("c0".into(), e0), ("c1".into(), e1)]);
        let cells = vec!["c0".into(), "c1".into()];

        let store = MemoryGlobalCatalog::new();
        let mut tables = HashMap::new();
        let qos = QueryQos::new(&tenant, Duration::from_secs(10), Default::default());
        let budget = crate::dist_rel::spool::Budget::new(&qos);

        for (name, pcol) in [
            ("region", "r_regionkey"),
            ("nation", "n_nationkey"),
            ("supplier", "s_suppkey"),
            ("customer", "c_custkey"),
            ("brand", "b_brandkey"),
            ("part", "p_partkey"),
            ("partsupp", "ps_partkey"),
            ("orders", "o_orderkey"),
            ("lineitem", "l_orderkey"),
        ] {
            let mut sch = catalog
                .get_table(tenant.tenant_id, "default", name, None)
                .await
                .unwrap()
                .unwrap();
            let rows = run_sql(&format!("SELECT * FROM {name}")).await;
            let spec = PartitionSpec::new_hash(vec![pcol.into()], HashAlgo::ConsistentFmix, 2, &cells).unwrap();
            let pcol_idx = sch.column_index(pcol).unwrap();
            let mut by_cell: HashMap<String, Vec<simpledb_common::Row>> = HashMap::new();
            for r in &rows {
                let pid = spec.route_values(&[r[pcol_idx].clone()]).unwrap();
                let cid = spec.placement_for(pid).unwrap().cell_id.clone();
                by_cell.entry(cid).or_default().push(r.clone());
            }
            sch.partition = Some(spec);
            for (cid, crows) in by_cell {
                let sh_eng = &shards[&cid];
                let mut ov = HashMap::new();
                let (_, muts) = cell_stage_insert_rows_budgeted(
                    sh_eng,
                    &sch,
                    tenant.tenant_id,
                    &crows,
                    false,
                    10,
                    &mut ov,
                    CellBudget::from_qos(&qos),
                )
                .await
                .unwrap();
                PercolatorStorage::new(sh_eng.clone())
                    .commit_1pc(tenant.tenant_id, sch.table_id, 20, muts)
                    .await
                    .unwrap();
            }
            tables.insert(name.to_owned(), (sch.clone(), rows));
            store
                .upsert_table(GlobalTableMeta {
                    tenant_slug: "default".into(),
                    tenant_id: tenant.tenant_id,
                    db_name: "default".into(),
                    db_id: sch.db_id,
                    schema: sch,
                    schema_version: 1,
                    partition_epoch: 1,
                    updated_at_ms: 0,
                    state: Default::default(),
                    index_states: Default::default(),
                })
                .await
                .unwrap();
        }
        let cache = GlobalCatalogCache::new(store);
        cache.refresh().await.unwrap();

        let plan_rel = |sql: &str| -> RelPlan {
            let stmts = simpledb_sql::parser::parse_sql(sql).unwrap();
            let sqlparser::ast::Statement::Query(q) = &stmts[0] else { panic!() };
            let DistributedPlan::Relational { root, .. } =
                plan_relational_query(("default", "default", &cache), q).unwrap()
            else {
                panic!("expected Relational plan for {sql}");
            };
            *root
        };

        // --- A. Generalized PeerGroups (Q21 exact + 2-table + 1-table standalone NOT EXISTS/EXISTS + extra cols) ---
        for (label, sql, exp_req, exp_forbid, min_out_cols, exp_distinct_qual) in [
            (
                "Q21 exact 6-table",
                "SELECT s_name, COUNT(*) AS numwait \
                 FROM supplier, lineitem l1, orders, nation \
                 WHERE s_suppkey = l1.l_suppkey AND o_orderkey = l1.l_orderkey \
                   AND o_orderstatus = 'F' AND l1.l_receiptdate > l1.l_commitdate \
                   AND EXISTS (SELECT * FROM lineitem l2 WHERE l2.l_orderkey = l1.l_orderkey AND l2.l_suppkey <> l1.l_suppkey) \
                   AND NOT EXISTS (SELECT * FROM lineitem l3 WHERE l3.l_orderkey = l1.l_orderkey AND l3.l_suppkey <> l1.l_suppkey AND l3.l_receiptdate > l3.l_commitdate) \
                   AND s_nationkey = n_nationkey AND n_name = 'SAUDI ARABIA' \
                 GROUP BY s_name ORDER BY numwait DESC, s_name LIMIT 100",
                true, true, 2, false,
            ),
            (
                "PeerGroups 2-table standalone NOT EXISTS + extra projected cols",
                "SELECT o.o_orderkey, l1.l_suppkey, l1.l_linenumber, l1.l_quantity \
                 FROM orders o JOIN lineitem l1 ON o.o_orderkey = l1.l_orderkey \
                 WHERE l1.l_receiptdate > l1.l_commitdate \
                   AND NOT EXISTS (SELECT 1 FROM lineitem l3 WHERE l3.l_orderkey = l1.l_orderkey AND l3.l_suppkey <> l1.l_suppkey AND l3.l_receiptdate > l3.l_commitdate) \
                 ORDER BY o.o_orderkey, l1.l_linenumber",
                false, true, 4, false,
            ),
            (
                "PeerGroups 1-table standalone EXISTS + extra cols",
                "SELECT l1.l_orderkey, l1.l_suppkey, l1.l_quantity \
                 FROM lineitem l1 \
                 WHERE l1.l_receiptdate > l1.l_commitdate \
                   AND EXISTS (SELECT 1 FROM lineitem l2 WHERE l2.l_orderkey = l1.l_orderkey AND l2.l_suppkey <> l1.l_suppkey) \
                 ORDER BY l1.l_orderkey, l1.l_suppkey",
                true, false, 3, false,
            ),
            (
                "PeerGroups 1-table unfiltered outer + filtered NOT EXISTS",
                "SELECT l1.l_orderkey, l1.l_linenumber, l1.l_suppkey \
                 FROM lineitem l1 \
                 WHERE NOT EXISTS (SELECT 1 FROM lineitem l3 WHERE l3.l_orderkey = l1.l_orderkey AND l3.l_suppkey <> l1.l_suppkey AND l3.l_receiptdate > l3.l_commitdate) \
                 ORDER BY l1.l_orderkey, l1.l_linenumber",
                false, true, 3, true,
            ),
            (
                "PeerGroups 4-table + extra SUM(l_quantity)",
                "SELECT s.s_name, COUNT(*) AS cnt, SUM(l1.l_quantity) AS tot_q \
                 FROM supplier s, orders o, lineitem l1 \
                 WHERE s.s_suppkey = l1.l_suppkey AND o.o_orderkey = l1.l_orderkey \
                   AND l1.l_receiptdate > l1.l_commitdate \
                   AND EXISTS (SELECT 1 FROM lineitem l2 WHERE l2.l_orderkey = l1.l_orderkey AND l2.l_suppkey <> l1.l_suppkey) \
                   AND NOT EXISTS (SELECT 1 FROM lineitem l3 WHERE l3.l_orderkey = l1.l_orderkey AND l3.l_suppkey <> l1.l_suppkey AND l3.l_receiptdate > l3.l_commitdate) \
                 GROUP BY s.s_name ORDER BY s.s_name",
                true, true, 3, false,
            ),
        ] {
            let root = plan_rel(sql);
            let RelPlan::ProjectFilterAggWindow { input, .. } = &root else { panic!() };
            let dbg = reduce::peers::debug_inspect_peer_plan(input)
                .unwrap_or_else(|| panic!("{label}: expected generalized PeerGroups plan to match!"));
            assert_eq!(dbg.require_other_peer, exp_req, "{label}: require_other_peer mismatch");
            assert_eq!(dbg.forbid_other_qualifying_peer, exp_forbid, "{label}: forbid_other_qualifying_peer mismatch");
            assert!(dbg.output_cols_len >= min_out_cols, "{label}: expected >= {min_out_cols} output cols, got {}", dbg.output_cols_len);
            assert_eq!(dbg.distinct_qual_pred, exp_distinct_qual, "{label}: distinct_qual_pred mismatch");

            // Execute the actual CellStage::PeerGroups across both shards on real PrimaryStorage!
            let li_sch = &tables["lineitem"].0;
            let mut peer_rows = Vec::new();
            for cid in &cells {
                let out = execute_cell_task(
                    &shards[cid],
                    li_sch,
                    None,
                    tenant.tenant_id,
                    30,
                    CellTaskSpec {
                        version: CELL_TASK_VERSION,
                        scan: dbg.scan.clone(),
                        stages: vec![dbg.stage.clone()],
                    },
                    CellBudget::from_qos(&qos),
                )
                .await
                .unwrap();
                let CellTaskOutput::Rows { rows, .. } = out else { panic!() };
                peer_rows.extend(rows);
            }
            // Verify full RelPlan matches SqlEngine oracle, AND for 1-table queries verify CellStage rows directly!
            let rel_rows = eval_plan_in_memory(&root, &tables, &budget).rows;
            let oracle_rows = run_sql(sql).await;
            assert_eq!(rel_rows, oracle_rows, "{label}: RelPlan diverged from SqlEngine oracle");
            if label.contains("1-table") {
                let mut sorted_peer = peer_rows;
                sorted_peer.sort_by(|a, b| a.iter().zip(b).map(|(x, y)| x.cmp_total(y)).find(|&o| o != std::cmp::Ordering::Equal).unwrap_or(std::cmp::Ordering::Equal));
                let mut sorted_oracle = oracle_rows.clone();
                sorted_oracle.sort_by(|a, b| a.iter().zip(b).map(|(x, y)| x.cmp_total(y)).find(|&o| o != std::cmp::Ordering::Equal).unwrap_or(std::cmp::Ordering::Equal));
                assert_eq!(sorted_peer, sorted_oracle, "{label}: CellStage::PeerGroups output diverged from SqlEngine oracle");
            }
        }

        // --- B. Generalized Grouped IN-Subquery Aggregate Reuse (Q18 exact + 2-table + 5-table + multi-agg + compatible filter) ---
        for (label, sql) in [
            (
                "Q18 exact",
                "SELECT c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice, SUM(l_quantity) \
                 FROM customer, orders, lineitem \
                 WHERE o_orderkey IN (SELECT l_orderkey FROM lineitem GROUP BY l_orderkey HAVING SUM(l_quantity) > 150) \
                   AND c_custkey = o_custkey AND o_orderkey = l_orderkey \
                 GROUP BY c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice \
                 ORDER BY o_totalprice DESC, o_orderdate LIMIT 100",
            ),
            (
                "Q18 variant: 2-table with SUM + COUNT(*) + COUNT(col) + MIN + MAX",
                "SELECT o.o_orderkey, SUM(l.l_quantity) AS tot_q, COUNT(*) AS cnt_all, \
                        COUNT(l.l_extendedprice) AS cnt_p, MIN(l.l_quantity) AS min_q, MAX(l.l_extendedprice) AS max_p \
                 FROM orders o JOIN lineitem l ON o.o_orderkey = l.l_orderkey \
                 WHERE o.o_orderkey IN (SELECT l2.l_orderkey FROM lineitem l2 GROUP BY l2.l_orderkey HAVING SUM(l2.l_quantity) > 50) \
                 GROUP BY o.o_orderkey ORDER BY o.o_orderkey",
            ),
            (
                "Q18 variant: 5-table + compatible filters + SUM + COUNT(*) + MAX",
                "SELECT r.r_name, n.n_name, c.c_name, o.o_orderkey, SUM(l.l_quantity) AS sum_q, COUNT(*) AS cnt, MAX(l.l_extendedprice) AS max_p \
                 FROM region r, nation n, customer c, orders o, lineitem l \
                 WHERE r.r_regionkey = n.n_regionkey AND n.n_nationkey = c.c_nationkey \
                   AND c.c_custkey = o.o_custkey AND o.o_orderkey = l.l_orderkey \
                   AND l.l_shipdate >= DATE '1994-06-01' \
                   AND o.o_orderkey IN (SELECT l2.l_orderkey FROM lineitem l2 WHERE l2.l_shipdate >= DATE '1994-06-01' GROUP BY l2.l_orderkey HAVING SUM(l2.l_quantity) > 50) \
                 GROUP BY r.r_name, n.n_name, c.c_name, o.o_orderkey ORDER BY o.o_orderkey",
            ),
        ] {
            let root = plan_rel(sql);
            let RelPlan::ProjectFilterAggWindow { input, query_sql, .. } = &root else { panic!() };
            let (rw_input, rw_sql) = reduce::debug_rewrite_without_ctx(input, query_sql, &qos)
                .unwrap_or_else(|| panic!("{label}: expected generalized carry_in_aggs rewrite to fire!"));
            let rw_root = RelPlan::ProjectFilterAggWindow {
                input: Box::new(rw_input),
                query_sql: rw_sql.unwrap_or_else(|| query_sql.clone()),
                scalar_subs: vec![],
            };
            let rw_rows = eval_plan_in_memory(&rw_root, &tables, &budget).rows;
            let oracle_rows = run_sql(sql).await;
            assert_eq!(rw_rows, oracle_rows, "{label}: rewritten carry_in_aggs diverged from SqlEngine oracle");
        }
        // Negative safety check: incompatible filters must NOT fire carry_in_aggs!
        {
            let sql = "SELECT o.o_orderkey, SUM(l.l_quantity) FROM orders o JOIN lineitem l ON o.o_orderkey = l.l_orderkey \
                       WHERE l.l_quantity > 50 AND o.o_orderkey IN (SELECT l2.l_orderkey FROM lineitem l2 GROUP BY l2.l_orderkey HAVING SUM(l2.l_quantity) > 50) \
                       GROUP BY o.o_orderkey";
            let root = plan_rel(sql);
            let RelPlan::ProjectFilterAggWindow { input, query_sql, .. } = &root else { panic!() };
            assert!(
                reduce::debug_rewrite_without_ctx(input, query_sql, &qos).is_none(),
                "incompatible detail vs IN-subquery filters must NOT fire carry_in_aggs"
            );
        }

        // --- C. Generalized Shared Base-Table Scalar-Group Reuse (Q17 exact + deeper 3-table left + compatible filter + negative guard) ---
        for (label, sql) in [
            (
                "Q17 exact",
                "SELECT SUM(l_extendedprice) / 7 AS avg_yearly \
                 FROM lineitem, part \
                 WHERE p_partkey = l_partkey AND p_brand = 'Brand#23' AND p_container = 'MED BOX' \
                   AND l_quantity < (SELECT 0.2 * AVG(l_quantity) FROM lineitem WHERE l_partkey = p_partkey)",
            ),
            (
                "Q17 variant: deeper 3-table left (brand JOIN part JOIN lineitem)",
                "SELECT b.b_tier, SUM(l.l_extendedprice) AS total_p \
                 FROM brand b, part p, lineitem l \
                 WHERE b.b_brandkey = p.p_brandkey AND p.p_partkey = l.l_partkey AND b.b_tier = 'GOLD' \
                   AND l.l_quantity < (SELECT 0.5 * AVG(l2.l_quantity) FROM lineitem l2 WHERE l2.l_partkey = p.p_partkey) \
                 GROUP BY b.b_tier ORDER BY b.b_tier",
            ),
            (
                "Q17 variant: deeper 3-table left with extra filter in scalar subquery",
                "SELECT b.b_tier, SUM(l.l_extendedprice) AS total_p \
                 FROM brand b, part p, lineitem l \
                 WHERE b.b_brandkey = p.p_brandkey AND p.p_partkey = l.l_partkey AND b.b_tier = 'GOLD' \
                   AND l.l_quantity < (SELECT 0.8 * AVG(l2.l_quantity) FROM lineitem l2 WHERE l2.l_partkey = p.p_partkey AND l2.l_shipdate >= DATE '1994-06-01') \
                 GROUP BY b.b_tier ORDER BY b.b_tier",
            ),
        ] {
            let root = plan_rel(sql);
            let RelPlan::ProjectFilterAggWindow { input, query_sql, .. } = &root else { panic!() };
            let RelPlan::HashJoin { left, right, join_type, equi_pairs_sql, residual_on_sql } = input.as_ref() else {
                panic!("{label}: expected scalar-group HashJoin");
            };
            let RelPlan::ReAlias { input: inner_proj, alias, .. } = right.as_ref() else {
                panic!("{label}: expected ReAlias on scalar-group right");
            };
            // For variant 3, `l_shipdate` is only referenced in `l2`, not in outer `l`, so check reuse_map appropriately:
            let reuse_plan = reduce::reuse_map(left, equi_pairs_sql, inner_proj);
            if !label.contains("extra filter") {
                let rp = reuse_plan.unwrap_or_else(|| panic!("{label}: expected generalized reuse_map to match!"));
                let l_tbl = eval_plan_in_memory(left, &tables, &budget);
                let r_tbl = reduce::debug_eval_scalar_reuse(&l_tbl, alias, rp, &qos).unwrap();
                let lb = Batch::from_table(l_tbl, &budget).unwrap();
                let rb = Batch::from_table(r_tbl, &budget).unwrap();
                let joined = hash::execute(
                    lb,
                    rb,
                    hash::Operation::Join(*join_type, equi_pairs_sql.clone(), residual_on_sql.clone()),
                    &budget,
                )
                .unwrap()
                .collect(&budget)
                .unwrap();
                let got = simpledb_sql::rel_plan::eval_rel_select(joined, query_sql, &HashMap::new(), &qos).unwrap().rows;
                let oracle = run_sql(sql).await;
                assert_eq!(got, oracle, "{label}: reused scalar-group result diverged from SqlEngine oracle");
            } else {
                let got = eval_plan_in_memory(&root, &tables, &budget).rows;
                let oracle = run_sql(sql).await;
                assert_eq!(got, oracle, "{label}: execution diverged from SqlEngine oracle");
            }
        }
        // Negative safety guard (partial-group truncation!): `(part JOIN supplier) JOIN lineitem`
        // joins `lineitem` on BOTH `l_partkey` and `l_suppkey`, while scalar subquery groups ONLY by `l_partkey`!
        {
            let sql = "SELECT p.p_partkey, l.l_orderkey FROM part p, supplier s, lineitem l \
                       WHERE p.p_partkey = l.l_partkey AND s.s_suppkey = l.l_suppkey AND s.s_nationkey = 11 \
                         AND l.l_quantity < (SELECT AVG(l2.l_quantity) FROM lineitem l2 WHERE l2.l_partkey = p.p_partkey)";
            let root = plan_rel(sql);
            let RelPlan::ProjectFilterAggWindow { input, .. } = &root else { panic!() };
            let RelPlan::HashJoin { left, right, equi_pairs_sql, .. } = input.as_ref() else { panic!() };
            let RelPlan::ReAlias { input: inner_proj, .. } = right.as_ref() else { panic!() };
            assert!(
                reduce::reuse_map(left, equi_pairs_sql, inner_proj).is_none(),
                "partial-group truncation via non-group edge l_suppkey = s_suppkey MUST reject reuse_map!"
            );
        }

        // --- D. TPC-H Q3 (+ multi-table filtered dim), Q4, Q5 (+ cyclic 3-col variant), Q9 (+ 3-table 1-key CASE WHEN variant) ---
        // Check generalized `filtered_local` matches BOTH Q3 and multi-table dim Q3 (`nation JOIN customer -> orders -> lineitem`).
        for (label, sql) in [
            (
                "Q3 exact",
                "SELECT l_orderkey, SUM(l_extendedprice * (1 - l_discount)) AS revenue, o_orderdate, o_shippriority \
                 FROM customer, orders, lineitem \
                 WHERE c_mktsegment = 'BUILDING' AND c_custkey = o_custkey AND l_orderkey = o_orderkey \
                   AND o_orderdate < DATE '1995-03-15' AND l_shipdate > DATE '1995-03-15' \
                 GROUP BY l_orderkey, o_orderdate, o_shippriority ORDER BY revenue DESC, o_orderdate LIMIT 10",
            ),
            (
                "Q3 variant: multi-table filtered dim (nation JOIN customer -> orders -> lineitem)",
                "SELECT l_orderkey, SUM(l_extendedprice * (1 - l_discount)) AS revenue, o_orderdate \
                 FROM nation, customer, orders, lineitem \
                 WHERE n_name = 'JAPAN' AND n_nationkey = c_nationkey AND c_custkey = o_custkey \
                   AND l_orderkey = o_orderkey AND o_orderdate < DATE '1995-03-15' AND l_shipdate > DATE '1995-03-15' \
                 GROUP BY l_orderkey, o_orderdate ORDER BY l_orderkey",
            ),
        ] {
            let root = plan_rel(sql);
            let RelPlan::ProjectFilterAggWindow { input, .. } = &root else { panic!() };
            let RelPlan::HashJoin { left, right, equi_pairs_sql, .. } = input.as_ref() else { panic!() };
            assert_eq!(
                reduce::debug_matches_filtered_local(left, right, equi_pairs_sql),
                Some(true),
                "{label}: expected generalized filtered_local to match unique filtered dim!"
            );
            let got = eval_plan_in_memory(&root, &tables, &budget).rows;
            let oracle = run_sql(sql).await;
            assert_eq!(got, oracle, "{label}: diverged from SqlEngine oracle");
        }

        // Q4, Q5 exact, Q5 cyclic 3-col variant, Q9 exact, Q9 3-table 1-key CASE WHEN variant.
        let end_to_end_queries = [
            (
                "Q4 exact",
                "SELECT o_orderpriority, COUNT(*) AS order_count \
                 FROM orders \
                 WHERE o_orderdate >= DATE '1994-01-01' AND o_orderdate < DATE '1995-01-01' \
                   AND EXISTS (SELECT * FROM lineitem WHERE l_orderkey = o_orderkey AND l_commitdate < l_receiptdate) \
                 GROUP BY o_orderpriority ORDER BY o_orderpriority",
            ),
            (
                "Q5 exact (no bounded_cycle!)",
                "SELECT n_name, SUM(l_extendedprice * (1 - l_discount)) AS revenue \
                 FROM customer, orders, lineitem, supplier, nation, region \
                 WHERE c_custkey = o_custkey AND l_orderkey = o_orderkey AND l_suppkey = s_suppkey \
                   AND c_nationkey = s_nationkey AND s_nationkey = n_nationkey AND n_regionkey = r_regionkey \
                   AND r_name = 'ASIA' AND o_orderdate >= DATE '1994-01-01' AND o_orderdate < DATE '1995-01-01' \
                 GROUP BY n_name ORDER BY revenue DESC, n_name",
            ),
            (
                "Q5 cyclic variant (3-col dim/header + extra outer cols)",
                "SELECT n.n_name, c.c_name, o.o_orderpriority, s.s_name, SUM(l.l_extendedprice) AS rev \
                 FROM customer c, orders o, lineitem l, supplier s, nation n, region r \
                 WHERE c.c_custkey = o.o_custkey AND l.l_orderkey = o.o_orderkey AND l.l_suppkey = s.s_suppkey \
                   AND c.c_nationkey = s.s_nationkey AND s.s_nationkey = n.n_nationkey AND n.n_regionkey = r.r_regionkey \
                   AND r.r_name = 'ASIA' AND o.o_orderdate >= DATE '1994-01-01' AND o.o_orderdate < DATE '1995-01-01' \
                 GROUP BY n.n_name, c.c_name, o.o_orderpriority, s.s_name ORDER BY n.n_name, c.c_name, s.s_name",
            ),
            (
                "Q9 exact",
                "SELECT nation, o_year, SUM(amount) AS sum_profit FROM (\
                    SELECT n_name AS nation, EXTRACT(YEAR FROM o_orderdate) AS o_year, \
                           l_extendedprice * (1 - l_discount) - ps_supplycost * l_quantity AS amount \
                    FROM part, supplier, lineitem, partsupp, orders, nation \
                    WHERE s_suppkey = l_suppkey AND ps_suppkey = l_suppkey AND ps_partkey = l_partkey \
                      AND p_partkey = l_partkey AND o_orderkey = l_orderkey AND s_nationkey = n_nationkey \
                      AND p_name LIKE '%green%'\
                 ) AS profit GROUP BY nation, o_year ORDER BY nation, o_year DESC",
            ),
            (
                "Q9 variant: 3 tables, 1-col dim join key, CASE WHEN derived expr",
                "SELECT p_type, SUM(adj) AS total, COUNT(*) AS cnt FROM (\
                    SELECT p_type, \
                           CASE WHEN l_quantity > 20 THEN l_extendedprice * 2 ELSE l_extendedprice END AS adj \
                    FROM part, orders, lineitem \
                    WHERE p_partkey = l_partkey AND o_orderkey = l_orderkey AND p_name LIKE '%green%'\
                 ) AS sub GROUP BY p_type ORDER BY p_type",
            ),
        ];

        for (label, sql) in end_to_end_queries {
            let root = plan_rel(sql);
            let rel_rows = eval_plan_in_memory(&root, &tables, &budget).rows;
            let oracle_rows = run_sql(sql).await;
            assert_eq!(rel_rows, oracle_rows, "{label}: RelPlan diverged from SqlEngine oracle");

            // For Q9 & Q9 variant, ALSO execute the CompoundPlan through real PrimaryStorage CellTasks!
            if label.starts_with("Q9") {
                let RelPlan::ProjectFilterAggWindow { input, query_sql, .. } = &root else { panic!() };
                let Some(physical::PhysicalProject::Compound(cp)) = physical::plan_project(input, query_sql) else {
                    panic!("{label}: expected PhysicalProject::Compound");
                };
                let dim_tbl = eval_plan_in_memory(&cp.dimension, &tables, &budget);
                let build_cols: Vec<RelCol> = cp.build_indices.iter().map(|&i| dim_tbl.cols[i].clone()).collect();
                let build_rows: Vec<simpledb_common::Row> = dim_tbl
                    .rows
                    .iter()
                    .map(|r| cp.build_indices.iter().map(|&i| r[i].clone()).collect())
                    .collect();
                let fact = extract_leaf(&cp.fact).unwrap();
                let header = extract_leaf(cp.header.as_ref().unwrap()).unwrap();
                let agg = cp.agg.as_ref().unwrap();
                let mut partials = Vec::new();
                for cid in &cells {
                    let stages = vec![
                        CellStage::BroadcastHashJoin {
                            local_is_left: true,
                            kind: CellJoinKind::Inner,
                            build_cols: build_cols.clone(),
                            build_rows: build_rows.clone(),
                            equi_pairs_sql: cp.lookup.clone(),
                            inequalities_sql: vec![],
                            residual_on_sql: None,
                            membership: false,
                            right_has_null: false,
                        },
                        CellStage::ColocatedJoin {
                            right_scan: scan_spec(header.scan, CellAccess::Full, vec![]),
                            kind: CellJoinKind::Inner,
                            equi_pairs_sql: cp.local.clone(),
                            inequalities_sql: vec![],
                            residual_on_sql: None,
                            membership: false,
                        },
                        CellStage::FusedPartialAgg(agg.cell_spec.clone()),
                    ];
                    let out = execute_cell_task(
                        &shards[cid],
                        &fact.meta.schema,
                        Some(&header.meta.schema),
                        tenant.tenant_id,
                        30,
                        CellTaskSpec {
                            version: CELL_TASK_VERSION,
                            scan: scan_spec(fact.scan, CellAccess::Full, vec![]),
                            stages,
                        },
                        CellBudget::from_qos(&qos),
                    )
                    .await
                    .unwrap();
                    let CellTaskOutput::PartialAgg { batch, .. } = out else { panic!() };
                    partials.push(batch);
                }
                let merged = merge_fused_partial_agg(agg, partials, &qos).unwrap();
                assert_eq!(merged.rows, oracle_rows, "{label}: CompoundPlan multi-shard CellTask execution diverged from SqlEngine oracle");
            }
        }

        p0.graceful_shutdown().await.unwrap();
        p1.graceful_shutdown().await.unwrap();
        primary.graceful_shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn verifier_soundness_regressions_domain_pk_outer_in_and_preserved_dim_order() {
        use simpledb_catalog::{
            ColumnDef, GlobalCatalogCache, GlobalCatalogStore, HashAlgo, MemoryGlobalCatalog,
            PartitionSpec, TableSchema,
        };
        use simpledb_common::TenantContext;
        use simpledb_sql::{QueryQos, rel_plan::plan_relational_query};
        use std::time::Duration;

        let cells = vec!["c0".into(), "c1".into()];
        let mk_col = |col_id: u16, name: &str, data_type: DataType, collation: Collation| ColumnDef {
            col_id,
            name: name.into(),
            data_type,
            declared_type: None,
            nullable: false,
            default_expr_sql: None,
            auto_increment: false,
            collation,
            generated: None,
            on_update_precision: None,
            comment: None,
        };
        let mk_tbl = |table_id: u32, name: &str, cols: Vec<ColumnDef>, pk: Vec<&str>, pcol: &str| {
            let part =
                PartitionSpec::new_hash(vec![pcol.into()], HashAlgo::ConsistentFmix, 2, &cells)
                    .unwrap();
            let next_col_id = (cols.len() + 1) as u16;
            TableSchema {
                default_collation: Collation::Utf8mb4Bin,
                table_id,
                db_id: 1,
                name: name.into(),
                columns: cols,
                primary_key: pk.into_iter().map(str::to_owned).collect(),
                has_implicit_rowid: false,
                indexes: vec![],
                foreign_keys: vec![],
                check_constraints: vec![],
                has_inbound_fks: false,
                has_triggers: false,
                next_col_id,
                next_index_id: 1,
                blob_inline_threshold_bytes: 32,
                partition: Some(part),
                schema_version: 1,
                partition_group: None,
                comment: None,
                created_at_unix: 0,
            }
        };

        let store = MemoryGlobalCatalog::new();
        for sch in [
            // Cross-type PK dim: VARCHAR PK joined against BIGINT FK (`INT = VARCHAR` can match `'1'` and `'01'`)
            mk_tbl(
                801,
                "str_dim",
                vec![
                    mk_col(1, "sd_id", DataType::Varchar(Some(16)), Collation::Utf8mb4Bin),
                    mk_col(2, "sd_tag", DataType::Varchar(Some(16)), Collation::Utf8mb4Bin),
                ],
                vec!["sd_id"],
                "sd_id",
            ),
            mk_tbl(
                802,
                "ord_x",
                vec![
                    mk_col(1, "o_id", DataType::BigInt, Collation::Utf8mb4Bin),
                    mk_col(2, "o_sd_fk", DataType::BigInt, Collation::Utf8mb4Bin),
                    mk_col(3, "o_cust_fk", DataType::BigInt, Collation::Utf8mb4Bin),
                ],
                vec!["o_id"],
                "o_id",
            ),
            mk_tbl(
                803,
                "item_x",
                vec![
                    mk_col(1, "l_oid", DataType::BigInt, Collation::Utf8mb4Bin),
                    mk_col(2, "l_no", DataType::BigInt, Collation::Utf8mb4Bin),
                    mk_col(3, "l_sup", DataType::BigInt, Collation::Utf8mb4Bin),
                    mk_col(4, "l_qty", DataType::BigInt, Collation::Utf8mb4Bin),
                ],
                vec!["l_oid", "l_no"],
                "l_oid",
            ),
            // Cross-collation tables: `ci_fact.code` (GeneralCi) vs `bin_dim.code` (Utf8mb4Bin)
            mk_tbl(
                804,
                "bin_dim",
                vec![
                    mk_col(1, "code", DataType::Varchar(Some(16)), Collation::Utf8mb4Bin),
                    mk_col(2, "label", DataType::Varchar(Some(16)), Collation::Utf8mb4Bin),
                ],
                vec!["code"],
                "code",
            ),
            mk_tbl(
                805,
                "ci_fact",
                vec![
                    mk_col(1, "id", DataType::BigInt, Collation::Utf8mb4Bin),
                    mk_col(2, "code", DataType::Varchar(Some(16)), Collation::MysqlGeneralCi),
                    mk_col(3, "qty", DataType::BigInt, Collation::Utf8mb4Bin),
                ],
                vec!["id"],
                "id",
            ),
            // Multi-table preserved-dim column order tables (nation -> customer -> ord_x -> item_x)
            mk_tbl(
                806,
                "nat_x",
                vec![
                    mk_col(1, "n_id", DataType::BigInt, Collation::Utf8mb4Bin),
                    mk_col(2, "n_name", DataType::Varchar(Some(16)), Collation::Utf8mb4Bin),
                ],
                vec!["n_id"],
                "n_id",
            ),
            mk_tbl(
                807,
                "cust_x",
                vec![
                    mk_col(1, "c_id", DataType::BigInt, Collation::Utf8mb4Bin),
                    mk_col(2, "c_nid", DataType::BigInt, Collation::Utf8mb4Bin),
                    mk_col(3, "c_seg", DataType::Varchar(Some(16)), Collation::Utf8mb4Bin),
                    mk_col(4, "c_sd_fk", DataType::BigInt, Collation::Utf8mb4Bin),
                ],
                vec!["c_id"],
                "c_id",
            ),
        ] {
            store
                .upsert_table(GlobalTableMeta {
                    tenant_slug: "default".into(),
                    tenant_id: 1,
                    db_name: "default".into(),
                    db_id: 1,
                    schema: sch,
                    schema_version: 1,
                    partition_epoch: 1,
                    updated_at_ms: 0,
                    state: Default::default(),
                    index_states: Default::default(),
                })
                .await
                .unwrap();
        }
        let cache = GlobalCatalogCache::new(store);
        cache.refresh().await.unwrap();
        let tenant = TenantContext::default_tenant();
        let qos = QueryQos::new(&tenant, Duration::from_secs(10), Default::default());

        let plan_rel = |sql: &str| -> RelPlan {
            let stmts = simpledb_sql::parser::parse_sql(sql).unwrap();
            let sqlparser::ast::Statement::Query(q) = &stmts[0] else { panic!() };
            let DistributedPlan::Relational { root, .. } =
                plan_relational_query(("default", "default", &cache), q).unwrap()
            else {
                panic!()
            };
            *root
        };

        // 1a. Finding #1 (`carry_in_aggs`): cross-type `INT = VARCHAR` PK join (`o.o_sd_fk = sd.sd_id`)
        //     can duplicate `ord_x` rows ('1' & '01') -> MUST reject `carry_in_aggs`!
        {
            let sql = "SELECT sd.sd_tag, o.o_id, SUM(l.l_qty), COUNT(*) \
                       FROM str_dim sd, ord_x o, item_x l \
                       WHERE o.o_sd_fk = sd.sd_id AND o.o_id = l.l_oid \
                         AND o.o_id IN (SELECT l2.l_oid FROM item_x l2 GROUP BY l2.l_oid HAVING SUM(l2.l_qty) > 10) \
                       GROUP BY sd.sd_tag, o.o_id";
            let root = plan_rel(sql);
            let RelPlan::ProjectFilterAggWindow { input, query_sql, .. } = &root else { panic!() };
            assert!(
                reduce::debug_rewrite_without_ctx(input, query_sql, &qos).is_none(),
                "cross-type INT=VARCHAR PK join MUST NOT prove uniqueness for carry_in_aggs"
            );
        }

        // 1b. Finding #1 (`reuse_map` Step 3): cross-collation `ci_fact.code = bin_dim.code` can drop
        //     case-equivalent rows ('ABC' vs 'abc') out of `ci_fact`'s CI group -> MUST reject `reuse_map`!
        {
            let sql = "SELECT b.label, f.id \
                       FROM bin_dim b, ci_fact f \
                       WHERE b.code = f.code AND b.label = 'X' \
                         AND f.qty < (SELECT AVG(f2.qty) FROM ci_fact f2 WHERE f2.code = f.code)";
            let root = plan_rel(sql);
            let RelPlan::ProjectFilterAggWindow { input, .. } = &root else { panic!() };
            let RelPlan::HashJoin { left, right, equi_pairs_sql, .. } = input.as_ref() else { panic!() };
            let RelPlan::ReAlias { input: inner_proj, .. } = right.as_ref() else { panic!() };
            assert!(
                reduce::reuse_map(left, equi_pairs_sql, inner_proj).is_none(),
                "cross-collation CI=BIN join touching fact MUST reject reuse_map"
            );
        }

        // 1c. Finding #1 (`filtered_local`): cross-type `INT = VARCHAR` PK join inside a 2-table dim
        //     (`str_dim JOIN cust_x`) MUST report `dim_key_unique == false` so `elide_fused` is blocked!
        {
            let sql = "SELECT * FROM str_dim sd, cust_x c, ord_x o, item_x l \
                       WHERE c.c_sd_fk = sd.sd_id AND sd.sd_tag = 'T' \
                         AND c.c_id = o.o_cust_fk AND o.o_id = l.l_oid";
            let root = plan_rel(sql);
            let RelPlan::ProjectFilterAggWindow { input, .. } = &root else { panic!() };
            let RelPlan::HashJoin { left, right, equi_pairs_sql, .. } = input.as_ref() else { panic!() };
            assert_eq!(
                reduce::debug_matches_filtered_local(left, right, equi_pairs_sql),
                Some(false),
                "cross-type INT=VARCHAR PK join inside dim MUST NOT prove dim_key_unique"
            );
        }

        // 2. Finding #2 (`carry_in_aggs` unrelated `outer_ins` touching `detail`):
        //    When an outer `InSubquery` wrapping the join tree references `l.l_sup`, `carry_in_aggs` MUST reject!
        {
            let base_sql = "SELECT o.o_id, SUM(l.l_qty), COUNT(*) \
                            FROM ord_x o, item_x l \
                            WHERE o.o_id = l.l_oid \
                              AND o.o_id IN (SELECT l2.l_oid FROM item_x l2 GROUP BY l2.l_oid HAVING SUM(l2.l_qty) > 10) \
                            GROUP BY o.o_id";
            let root = plan_rel(base_sql);
            let RelPlan::ProjectFilterAggWindow { input, query_sql, .. } = root else { panic!() };
            let dummy_sub = plan_rel("SELECT n_id FROM nat_x");
            // Wrap the join tree with an unrelated outer `IN` predicate referencing `l.l_sup` (detail col!).
            let wrapped = RelPlan::HashJoin {
                left: Box::new(RelPlan::SemiAntiJoin {
                    outer: input,
                    inner: Box::new(dummy_sub),
                    kind: SemiAntiKind::InSubquery {
                        outer_expr_sql: "l.l_sup".into(),
                        negated: false,
                    },
                }),
                right: Box::new(
                    match plan_rel("SELECT n_id FROM nat_x") {
                        RelPlan::ProjectFilterAggWindow { input, .. } => *input,
                        other => other,
                    },
                ),
                join_type: Join::Inner,
                equi_pairs_sql: vec![("o.o_cust_fk".into(), "nat_x.n_id".into())],
                residual_on_sql: None,
            };
            assert!(
                reduce::debug_rewrite_without_ctx(&wrapped, &query_sql, &qos).is_none(),
                "unused outer_ins referencing detail column l.l_sup MUST reject carry_in_aggs"
            );
        }

        // 3. Finding #3 (`filtered_local` preserved-dim column order for `SELECT *`):
        //    `SELECT * FROM nat_x, cust_x, ord_x, item_x` with filter on `cust_x` (second dim leaf!):
        //    preserved-dim plan MUST keep original `(nat_x JOIN cust_x)` order, NOT reversed `(cust_x JOIN nat_x)`!
        {
            let sql = "SELECT * FROM nat_x, cust_x, ord_x, item_x \
                       WHERE nat_x.n_id = cust_x.c_nid AND cust_x.c_seg = 'VIP' \
                         AND cust_x.c_id = ord_x.o_cust_fk AND ord_x.o_id = item_x.l_oid";
            let root = plan_rel(sql);
            let RelPlan::ProjectFilterAggWindow { input, .. } = &root else { panic!() };
            let RelPlan::HashJoin { left, right, equi_pairs_sql, .. } = input.as_ref() else { panic!() };
            let preserved = reduce::debug_preserved_dim_plan(left, right, equi_pairs_sql)
                .expect("SELECT * with (nat_x JOIN cust_x) JOIN ord_x JOIN item_x must yield orig_dim_left");
            let RelPlan::HashJoin {
                left: dim_l,
                right: dim_r,
                ..
            } = preserved
            else {
                panic!("expected 2-table orig_dim_left HashJoin");
            };
            assert_eq!(extract_leaf(&dim_l).unwrap().scan.alias(), "nat_x");
            assert_eq!(extract_leaf(&dim_r).unwrap().scan.alias(), "cust_x");
        }
    }
}
