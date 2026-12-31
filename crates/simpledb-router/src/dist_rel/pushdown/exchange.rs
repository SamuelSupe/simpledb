//! Fold completed cells into state owned by a single attempt. No caller can
//! observe a prefix if a late cell refuses the plan or the request is cancelled.
use super::*;
use simpledb_sql::cell_task::{FusedAggMerger, paged_join_refusal};
use simpledb_sql::qos::approx_row_bytes;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Instant;

struct Dispatch<I> {
    specs: I,
    template: u64,
    per_request: u64,
}

pub(super) async fn fanout_cell_fold<T>(
    ctx: &BatchContext<'_>,
    primary: &GlobalTableMeta,
    secondary: Option<&GlobalTableMeta>,
    cell_specs: Vec<(String, CellTaskSpec)>,
    state: T,
    fold: impl FnMut(&mut T, CellTaskOutput) -> DbResult<()>,
) -> DbResult<T> {
    let (pt, st) = (meta_target(primary), secondary.map(meta_target));
    let tasks = Dispatch {
        specs: cell_specs.into_iter().map(move |(cid, spec)| {
            (
                cid,
                Arc::new(DistReadOp::CellTask(pt.clone(), st.clone(), spec)),
            )
        }),
        template: 0,
        per_request: 0,
    };
    execute(ctx, primary, secondary, tasks, state, fold).await
}

async fn execute<T>(
    ctx: &BatchContext<'_>,
    primary: &GlobalTableMeta,
    secondary: Option<&GlobalTableMeta>,
    tasks: Dispatch<impl ExactSizeIterator<Item = (String, Arc<DistReadOp>)> + Send>,
    mut state: T,
    mut fold: impl FnMut(&mut T, CellTaskOutput) -> DbResult<()>,
) -> DbResult<T> {
    let (rt, ts, pref) = (ctx.rt, ctx.ts, ctx.pref);
    let qos = &ctx.budget.qos;
    let profile = &qos.profile().exchange;
    let Dispatch {
        specs,
        template,
        per_request,
    } = tasks;
    let available = qos.remaining_budget_bytes();
    let lanes = (available.saturating_sub(template) / per_request.max(4 << 20))
        .clamp(1, MAX_CELL_TASK_CONCURRENCY as u64);
    let concurrency = specs.len().clamp(1, lanes as usize);
    let bytes = template + per_request * concurrency as u64;
    if bytes > available {
        return Err(paged_join_refusal());
    }
    let _requests = ctx.budget.reserve(bytes)?;
    // Nested joins poll several exchanges on one task stack. Keep the
    // retry/RPC future out of each intermediate iterator's item and Option.
    let mut results = stream::iter(specs.map(|(cid, op)| {
        Box::pin(async move {
            let start = Instant::now();
            let compound = matches!(
                op.as_ref(), DistReadOp::CellTask(_,_, spec) if matches!(spec.stages.as_slice(),
                [
                    CellStage::BroadcastHashJoin { .. },
                    CellStage::ColocatedJoin { .. },
                    CellStage::FusedPartialAgg(_),
                ] | [
                    CellStage::BroadcastHashJoin { .. },
                    CellStage::ColocatedJoin { .. },
                ])
            );
            let result = rt
                .partial_read_retry(primary, secondary, &cid, ts, pref, op)
                .await;
            // Older Cells can decode these stages but cannot run the
            // combination. Drain every other response before restarting.
            let result = match result {
                Err(simpledb_common::DbError::Unsupported(msg))
                    if compound && msg == "unsupported CellTask stage pipeline" =>
                {
                    Err(paged_join_refusal())
                }
                other => other,
            };
            (cid, start.elapsed().as_micros() as u64, result)
        })
    }))
    .buffer_unordered(concurrency);
    profile.attempted_stages.fetch_add(1, Relaxed);
    let mut refusal = None;
    let (mut rows, mut groups) = (0u64, 0u64);
    while let Some((cell, elapsed_us, result)) = results.next().await {
        profile.largest_cell_us.fetch_max(elapsed_us, Relaxed);
        let output = match result {
            Ok(DistRpcResp::CellTask(out)) => out,
            Ok(_) => return Err(int_err("expected DistRpcResp::CellTask")),
            Err(e) if needs_paged_join(&e) => {
                // Drain the other results so that a real error wins over a refusal.
                refusal = Some(e);
                continue;
            }
            Err(e) => return Err(e),
        };
        qos.check_deadline()?;
        let (nr, ng, counters) = match &output {
            CellTaskOutput::Rows { rows, profile, .. } => (rows.len() as u64, 0, profile),
            CellTaskOutput::PartialAgg { batch, profile } => {
                (0, batch.groups.len() as u64, profile)
            }
            CellTaskOutput::CompactDim { keys, profile, .. } => (keys.len() as u64, 0, profile),
        };
        qos.profile().merge_snapshot(counters);
        rows += nr;
        groups += ng;
        if tracing::enabled!(tracing::Level::DEBUG) {
            // A logical response size, also comparable with in-process execution.
            let encoded_bytes = bincode::serialized_size(&output).unwrap_or_default();
            tracing::debug!(
                read_ts = ts,
                table = primary.schema.table_id,
                cell,
                elapsed_us,
                rows = nr,
                groups = ng,
                encoded_bytes,
                "physical cell output"
            );
        }
        if refusal.is_none() {
            match fold(&mut state, output) {
                Err(e) if needs_paged_join(&e) => refusal = Some(e),
                other => other?,
            }
        }
    }
    tracing::debug!(
        read_ts = ts,
        table = primary.schema.table_id,
        rows,
        groups,
        discarded = refusal.is_some(),
        "distributed cell outputs"
    );
    if let Some(e) = refusal {
        profile.discarded_stages.fetch_add(1, Relaxed);
        return Err(e);
    }
    profile.rows.fetch_add(rows, Relaxed);
    profile.groups.fetch_add(groups, Relaxed);
    Ok(state)
}

fn uniform(
    primary: &GlobalTableMeta,
    secondary: Option<&GlobalTableMeta>,
    cells: Vec<String>,
    scan: CellScanSpec,
    stages: Vec<CellStage>,
) -> DbResult<Dispatch<impl ExactSizeIterator<Item = (String, Arc<DistReadOp>)>>> {
    // All lanes share one immutable retry template. Only the in-flight
    // clone and (for a remote read) the wire buffer are private to a lane.
    let (template, per_request) = match stages.first() {
        Some(CellStage::BroadcastHashJoin { build_rows, .. }) => {
            let rows = build_rows
                .iter()
                .map(|row| approx_row_bytes(row))
                .sum::<u64>();
            let scan_bytes = bincode::serialized_size(&scan).map_err(int_err)?;
            let template = rows.saturating_add(scan_bytes);
            // `approx_row_bytes` strictly bounds bincode row wire size (24 B/Datum + 32 B/Row),
            // avoiding an extra full-table bincode size walk over 60k+ broadcast rows.
            let wire = template.saturating_add(4096);
            (template, template.saturating_add(wire))
        }
        Some(CellStage::CompactIntBroadcastJoin { dict, map, .. }) => {
            let compact = simpledb_sql::cell_task::compact_broadcast_bytes(dict, map);
            let scan_bytes = bincode::serialized_size(&scan).map_err(int_err)?;
            let template = compact.saturating_add(scan_bytes);
            let wire = template.saturating_add(4096);
            (template, template.saturating_add(wire))
        }
        _ => (0, 0),
    };
    let spec = CellTaskSpec {
        version: CELL_TASK_VERSION,
        scan,
        stages,
    };
    let op = Arc::new(DistReadOp::CellTask(
        meta_target(primary),
        secondary.map(meta_target),
        spec,
    ));
    let specs = cells.into_iter().map(move |cid| (cid, op.clone()));
    Ok(Dispatch {
        specs,
        template,
        per_request,
    })
}

pub(super) async fn fanout_uniform(
    ctx: &BatchContext<'_>,
    primary: &GlobalTableMeta,
    secondary: Option<&GlobalTableMeta>,
    cells: Vec<String>,
    scan: CellScanSpec,
    stages: Vec<CellStage>,
) -> DbResult<Vec<CellTaskOutput>> {
    execute(
        ctx,
        primary,
        secondary,
        uniform(primary, secondary, cells, scan, stages)?,
        Vec::new(),
        |out, cell| {
            out.push(cell);
            Ok(())
        },
    )
    .await
}

pub(super) fn append_rows(batch: &mut Batch, output: CellTaskOutput) -> DbResult<()> {
    let CellTaskOutput::Rows { rows, .. } = output else {
        return Err(int_err("expected Rows from CellTask"));
    };
    for r in rows {
        batch.run.push_owned(r)?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn fanout_batch(
    ctx: &BatchContext<'_>,
    primary: &GlobalTableMeta,
    secondary: Option<&GlobalTableMeta>,
    cells: Vec<String>,
    scan: CellScanSpec,
    stages: Vec<CellStage>,
    cols: &[RelCol],
    agg: Option<&FusedAggPlan>,
) -> DbResult<Batch> {
    if !simpledb_sql::qos::batch_pipeline_enabled() {
        let outs = fanout_uniform(ctx, primary, secondary, cells, scan, stages).await?;
        return match agg {
            Some(plan) => collect_agg_batch(ctx, plan, outs),
            None => collect_rows_batch(ctx, cols.to_vec(), outs),
        };
    }
    let specs = uniform(primary, secondary, cells, scan, stages)?;
    if let Some(plan) = agg {
        let merger = FusedAggMerger::new(plan, &ctx.budget.qos);
        let merged = execute(ctx, primary, secondary, specs, merger, |state, output| {
            let CellTaskOutput::PartialAgg { batch, .. } = output else {
                return Err(int_err("expected PartialAgg from CellTask"));
            };
            state.merge(batch)
        })
        .await?;
        return Batch::from_table(merged.finish()?, &ctx.budget);
    }
    execute(
        ctx,
        primary,
        secondary,
        specs,
        Batch::empty(cols.to_vec(), &ctx.budget)?,
        append_rows,
    )
    .await
}
