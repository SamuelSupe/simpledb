//! Stage 3: Distributed physical pushdown strategies over unified `CellTask` coprocessor.
//!
//! Covers `ColocatedJoin`, `BroadcastHashJoin`, routed `BatchKeys` multi-point PK lookup,
//! `RuntimeFilter` pushdown (`ExactI64`/`ExactStrBin`/`Bloom64`), and O(1)-RAM `StreamingGroupAgg`.

pub(super) mod reduce;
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
    merge_fused_partial_agg, needs_paged_join, try_plan_fused_agg,
};
use simpledb_sql::collated_ops::EvalStep;
use simpledb_sql::dist_cell::join::JoinScan;
use simpledb_sql::dist_plan::{DistributedPlan, ShuffleJoinType as Join, prune_placements_for_filters};
use simpledb_sql::expr::{self as ex, RowScope, combine_collation};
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
    if let RelPlan::Leaf { plan, scan: Some(scan), out_cols: Some(cols) } = node
        && let DistributedPlan::DistributedSelect { meta, .. } = plan.as_ref()
        && meta.schema.partition.is_some()
    {
        return Some(LeafRef { meta, scan, cols });
    }
    None
}

pub(super) fn has_staged_overlay(staged: Option<&StagedMap>, meta: &GlobalTableMeta) -> bool {
    let (Some(st), Some(spec)) = (staged, meta.schema.partition.as_ref()) else { return false };
    spec.distinct_cell_ids()
        .iter()
        .any(|cid| !DistributedRuntime::collect_overlay(st, &meta.db_name, &meta.schema.name, cid).is_empty())
}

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

fn is_signed_int(d: &DataType) -> bool {
    matches!(d, DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt)
}

fn is_unsigned_int(d: &DataType) -> bool {
    matches!(d, DataType::UnsignedTinyInt | DataType::UnsignedSmallInt | DataType::UnsignedInt | DataType::UnsignedBigInt)
}

/// True iff two data types + collations produce identical partition routing & memcomparable PK bytes for all equal values.
fn routing_key_compatible(a_dt: &DataType, a_coll: Collation, b_dt: &DataType, b_coll: Collation) -> bool {
    if is_signed_int(a_dt) && is_signed_int(b_dt) { return true; }
    if is_unsigned_int(a_dt) && is_unsigned_int(b_dt) { return true; }
    if matches!(a_dt, DataType::Date) && matches!(b_dt, DataType::Date) { return true; }
    if matches!(a_dt, DataType::Timestamp) && matches!(b_dt, DataType::Timestamp) { return true; }
    if matches!(a_dt, DataType::Varchar(_) | DataType::Text) && matches!(b_dt, DataType::Varchar(_) | DataType::Text) {
        return !a_coll.normalizes_keys() && !b_coll.normalizes_keys();
    }
    false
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
        return match v {
            Datum::UInt64(_) => Some(v),
            Datum::Int64(i) if i >= 0 => Some(Datum::UInt64(i as u64)),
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

pub(super) fn are_leaves_colocated(l: &LeafRef<'_>, r: &LeafRef<'_>, equi_pairs: &[(String, String)], membership: bool) -> bool {
    let (Some(ls), Some(rs)) = (l.meta.schema.partition.as_ref(), r.meta.schema.partition.as_ref()) else { return false };
    if !ls.is_colocated_with(rs) { return false; }
    let (lp, rp) = (ls.partition_columns(), rs.partition_columns());
    if lp.is_empty() || lp.len() != rp.len() { return false; }
    let (l_scope, r_scope) = (scope_of(l.cols), scope_of(r.cols));
    let mut matched = vec![false; lp.len()];
    for (lsql, rsql) in equi_pairs {
        let Some(lci) = parse_single_expr(lsql).ok().and_then(|e| ex::try_resolve_col(&e, &l_scope)) else { continue };
        let Some(rci) = (if membership {
            (r.cols.len() == 1).then_some(0)
        } else {
            parse_single_expr(rsql).ok().and_then(|e| ex::try_resolve_col(&e, &r_scope))
        }) else { continue };
        let (lc, rc) = (&l.cols[lci], &r.cols[rci]);
        if !routing_key_compatible(&lc.data_type, lc.collation, &rc.data_type, rc.collation) { continue; }
        for k in 0..lp.len() {
            if lc.name.eq_ignore_ascii_case(lp[k]) && rc.name.eq_ignore_ascii_case(rp[k]) {
                matched[k] = true;
            }
        }
    }
    matched.into_iter().all(|v| v)
}

async fn fanout_cell_task(
    ctx: &BatchContext<'_>,
    primary: &GlobalTableMeta,
    secondary: Option<&GlobalTableMeta>,
    cell_specs: Vec<(String, CellTaskSpec)>,
) -> DbResult<Vec<CellTaskOutput>> {
    if cell_specs.is_empty() { return Ok(Vec::new()); }
    let (rt, ts, pref) = (ctx.rt, ctx.ts, ctx.pref);
    let (pt, st) = (meta_target(primary), secondary.map(meta_target));
    let conc = cell_specs.len().clamp(1, MAX_CELL_TASK_CONCURRENCY);
    let results: Vec<DbResult<CellTaskOutput>> = stream::iter(cell_specs.into_iter().map(|(cid, spec)| {
        let (pt, st) = (pt.clone(), st.clone());
        async move {
            match rt.partial_read_retry(primary, secondary, &cid, ts, pref, DistReadOp::CellTask(pt, st, spec)).await? {
                DistRpcResp::CellTask(out) => Ok(out),
                _ => Err(int_err("expected DistRpcResp::CellTask")),
            }
        }
    }))
    .buffer_unordered(conc)
    .collect()
    .await;
    // A refusal invalidates the entire fanout. Prefer any real error over
    // restarting the join, and never merge partial rows from different attempts.
    let mut outs = Vec::with_capacity(results.len());
    let mut refusal = None;
    for res in results {
        match res {
            Ok(out) => outs.push(out),
            Err(e) if needs_paged_join(&e) => refusal = Some(e),
            Err(e) => return Err(e),
        }
    }
    if tracing::enabled!(tracing::Level::DEBUG) {
        let (mut rows, mut groups) = (0usize, 0usize);
        for output in &outs {
            match output {
                CellTaskOutput::Rows { rows: r, .. } => rows += r.len(),
                CellTaskOutput::PartialAgg { batch, .. } => groups += batch.groups.len(),
            }
        }
        tracing::debug!(read_ts = ts, table = primary.schema.table_id, rows, groups,
            discarded = refusal.is_some(), "distributed cell outputs");
    }
    if let Some(e) = refusal { return Err(e); }
    for out in &outs {
        match out {
            CellTaskOutput::Rows { profile, .. } | CellTaskOutput::PartialAgg { profile, .. } => {
                ctx.budget.qos.profile().merge_snapshot(profile);
            }
        }
    }
    Ok(outs)
}

async fn fanout_uniform(
    ctx: &BatchContext<'_>,
    primary: &GlobalTableMeta,
    secondary: Option<&GlobalTableMeta>,
    cells: Vec<String>,
    scan: CellScanSpec,
    stages: Vec<CellStage>,
) -> DbResult<Vec<CellTaskOutput>> {
    let specs = cells
        .into_iter()
        .map(|cid| (cid, CellTaskSpec { version: CELL_TASK_VERSION, scan: scan.clone(), stages: stages.clone() }))
        .collect();
    fanout_cell_task(ctx, primary, secondary, specs).await
}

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

fn prefer_eval_left_first(left: &RelPlan, right: &RelPlan, kind: CellJoinKind) -> bool {
    match (extract_leaf(left), extract_leaf(right)) {
        (None, Some(_)) | (None, None) => true,
        (Some(_), None) => false,
        (Some(ll), Some(rr)) => match kind {
            CellJoinKind::Semi | CellJoinKind::Anti | CellJoinKind::Left => false,
            CellJoinKind::Right => true,
            CellJoinKind::Inner => {
                simpledb_sql::cbo::estimate_leaf_join_cost(&ll.meta.schema, ll.scan.filters().len())
                    <= simpledb_sql::cbo::estimate_leaf_join_cost(&rr.meta.schema, rr.scan.filters().len())
            }
        },
    }
}

/// Extract routed per-Cell `BatchKeys` when `small` joins against `probe` on its COMPLETE PRIMARY KEY
/// with strictly bijective non-lossy PK types (Bug B6 fix).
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
    if rows.is_empty() || rows.len() > MAX_RUNTIME_FILTER_KEYS || !scalar_subs.is_empty() || has_staged_overlay(ctx.staged, leaf.meta) {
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
    if has_staged_overlay(ctx.staged, leaf.meta) { return Ok(None); }
    let Some(spec) = leaf.meta.schema.partition.as_ref() else { return Ok(None) };
    let Some(fused) = try_plan_fused_agg(leaf.cols, query_sql, scalars)? else { return Ok(None) };
    let pk_indices = leaf.meta.schema.pk_col_indices();
    if fused.cell_spec.group_by_sql.is_empty() || fused.cell_spec.group_by_sql.len() > pk_indices.len() {
        return Ok(None);
    }
    let scope = scope_of(leaf.cols);
    let (mut proj_g, mut phys_g) = (Vec::with_capacity(fused.cell_spec.group_by_sql.len()), Vec::with_capacity(fused.cell_spec.group_by_sql.len()));
    for (gi, gsql) in fused.cell_spec.group_by_sql.iter().enumerate() {
        let Some(proj_ci) = parse_single_expr(gsql).ok().and_then(|e| ex::try_resolve_col(&e, &scope)) else { return Ok(None) };
        let Some(&phys_ci) = leaf.scan.columns().get(proj_ci) else { return Ok(None) };
        if pk_indices[gi] != phys_ci { return Ok(None); }
        let col = &leaf.meta.schema.columns[phys_ci];
        if matches!(col.data_type, DataType::Varchar(_) | DataType::Text) && col.collation.normalizes_keys() {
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

    let clean = ctx.staged.is_none_or(|s| s.is_empty());
    if clean && let Some((stmt, scalars)) = fused_agg_sql && scalars.is_empty()
        && let Some(batch) = reduce::filtered_local(ctx, &left, &right, &jp, stmt, scalars).await?
    {
        return Ok((batch, true));
    }
    if jp.kind == CellJoinKind::Left
        && let [(outer_key, right_key)] = jp.equi_pairs.as_slice()
        && let RelPlan::ReAlias { input, alias, scalar_group_key: Some(key), .. } = &right
        && key == right_key
        && extract_leaf(&left).is_none()
    {
        let map = if clean { reduce::reuse_map(&left, outer_key, input) } else { None };
        let l = ctx.eval(left).await?;
        let r = if let Some(grouped) = reduce::reuse_groups(ctx, &l, alias, map).await? {
            grouped
        } else if let Some(grouped) = filtered_scalar_groups(ctx, &l, outer_key, input, alias).await? {
            grouped
        } else {
            ctx.eval(right).await?
        };
        return Ok((ctx.worker(move |b| hash::execute(l, r, op, b)).await?, false));
    }

    let local = if clean { reduce::local_exists(&left, &right, &jp) } else { None };
    let (local_right, pairs) = local.as_ref().map_or((&right, &jp.equi_pairs), |(r, p)| (*r, p));
    // Strategy 1: ColocatedJoin (+ optional FusedPartialAgg) on Cells.
    if !(jp.membership && jp.kind == CellJoinKind::Anti)
        && let (Some(ll), Some(rr)) = (extract_leaf(&left), extract_leaf(local_right))
        && !has_staged_overlay(ctx.staged, ll.meta)
        && !has_staged_overlay(ctx.staged, rr.meta)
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
        let outs = match fanout_uniform(ctx, ll.meta, Some(rr.meta), cells, scan_spec(ll.scan, CellAccess::Full, Vec::new()), stages).await {
            Err(e) if needs_paged_join(&e) => {
                // Re-read only the leaf inputs at the same snapshot. The Router's
                // partitioned join can spill both input and output runs.
                return router_join(ctx, left, right, op).await;
            }
            result => result?,
        };
        return match fused_plan {
            Some(fp) => {
                let mut batch = collect_agg_batch(ctx, &fp, outs)?;
                if local.is_some() && let Some((stmt, values)) = fused_agg_sql {
                    batch = reduce::router_projection(batch, &out_cols, stmt, values)?;
                }
                Ok((batch, true))
            }
            None => Ok((collect_rows_batch(ctx, out_cols, outs)?, false)),
        };
    }

    // Strategy 2/3/4: Asymmetric build-first evaluation for BatchKeys, BroadcastHashJoin, or RuntimeFilter!
    let (left_is_leaf, right_is_leaf) = (extract_leaf(&left).is_some(), extract_leaf(&right).is_some());
    let eval_left_first = prefer_eval_left_first(&left, &right, jp.kind);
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
    let finish_router_join = |build_b: Batch, probe_b: Batch, op: hash::Operation| async move {
        let (l_b, r_b) = if small_is_left { (build_b, probe_b) } else { (probe_b, build_b) };
        Ok::<_, simpledb_common::DbError>((ctx.worker(move |b| hash::execute(l_b, r_b, op, b)).await?, false))
    };

    if !has_staged_overlay(ctx.staged, probe_leaf.meta) {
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
            let outs = fanout_cell_task(ctx, probe_leaf.meta, None, specs).await?;
            let probe_batch = collect_rows_batch(ctx, probe_leaf.cols.to_vec(), outs)?;
            return finish_router_join(build_batch, probe_batch, op).await;
        }

        // Strategy 3: BroadcastHashJoin (+ optional FusedPartialAgg) on Cells.
        if broadcast_allowed(jp.kind, local_is_left)
            && build_batch.run.is_in_memory()
            && build_batch.run.count <= MAX_BROADCAST_BUILD_ROWS
            && build_batch.run.bytes <= MAX_BROADCAST_BUILD_BYTES
        {
            let build_rows = build_batch.run.mem_rows().unwrap_or(&[]);
            let right_has_null = jp.membership && jp.kind == CellJoinKind::Anti && build_rows.iter().any(|r| r.first().is_none_or(Datum::is_null));
            let fused_plan = match fused_agg_sql { Some((s, sc)) => try_plan_fused_agg(&out_cols, s, sc)?, None => None };
            let rfs = if matches!(jp.kind, CellJoinKind::Inner | CellJoinKind::Semi) {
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
            if let Some(ref fp) = fused_plan { stages.push(CellStage::FusedPartialAgg(fp.cell_spec.clone())); }
            let cells = target_cells_for_scan(probe_leaf.meta, probe_leaf.scan)?;
            let outs = match fanout_uniform(ctx, probe_leaf.meta, None, cells, scan_spec(probe_leaf.scan, CellAccess::Full, rfs), stages).await {
                Err(e) if needs_paged_join(&e) => return finish_router_join(build_batch, ctx.eval(probe_node).await?, op).await,
                result => result?,
            };
            return match fused_plan {
                Some(fp) => Ok((collect_agg_batch(ctx, &fp, outs)?, true)),
                None => Ok((collect_rows_batch(ctx, out_cols, outs)?, false)),
            };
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
            let outs = match fanout_uniform(ctx, probe_leaf.meta, None, cells, scan_spec(probe_leaf.scan, CellAccess::Full, vec![rf]), Vec::new()).await {
                Err(e) if needs_paged_join(&e) => return finish_router_join(build_batch, ctx.eval(probe_node).await?, op).await,
                result => result?,
            };
            let probe_batch = collect_rows_batch(ctx, probe_leaf.cols.to_vec(), outs)?;
            return finish_router_join(build_batch, probe_batch, op).await;
        }
    }

    let probe_batch = ctx.eval(probe_node).await?;
    finish_router_join(build_batch, probe_batch, op).await
}
