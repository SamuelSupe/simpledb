//! Execute a reduced dimension tree before opening the fact/header scans.
//! The original logical plan remains available until a complete successful fold.
use super::*;
use crate::dist_rel::spool::{Budget, Reservation};
use simpledb_common::Row;
use simpledb_sql::{
    cell_task::compound_build_bytes, qos::approx_row_bytes, rel_plan::compound::CompoundPlan,
};

struct Build {
    cols: Vec<RelCol>,
    rows: Vec<Row>,
    memory: Reservation,
}

fn narrow(batch: Batch, indices: &[usize], budget: &Budget) -> DbResult<Option<Build>> {
    if batch.run.count == 0 || batch.run.count > MAX_BROADCAST_BUILD_ROWS {
        return Ok(None);
    }
    let cols = indices
        .iter()
        .map(|&i| {
            batch
                .cols
                .get(i)
                .cloned()
                .ok_or_else(|| int_err("invalid broadcast build projection"))
        })
        .collect::<DbResult<Vec<_>>>()?;
    let mut memory = budget.reserve(0)?;
    let mut rows = Vec::new();
    let mut refused = false;
    batch.run.visit(|mut row| {
        if refused {
            return Ok(());
        }
        let narrow = indices
            .iter()
            .map(|&i| {
                let d = row
                    .get_mut(i)
                    .ok_or_else(|| int_err("short broadcast build row"))?;
                Ok(std::mem::replace(d, Datum::Null))
            })
            .collect::<DbResult<Row>>()?;
        let bytes = approx_row_bytes(&narrow);
        if budget.qos.remaining_budget_bytes() < bytes {
            refused = true;
        } else {
            memory.grow(bytes)?;
            rows.push(narrow);
        }
        Ok(())
    })?;
    if refused || compound_build_bytes(&rows).is_none() {
        return Ok(None);
    }
    Ok(Some(Build { cols, rows, memory }))
}

pub(in crate::dist_rel) async fn try_execute(
    ctx: &BatchContext<'_>,
    plan: CompoundPlan,
) -> DbResult<Option<Batch>> {
    if ctx.staged.is_some_and(|m| !m.is_empty()) {
        return Ok(None);
    }
    let (Some(fact), Some(header)) = (extract_leaf(&plan.fact), extract_leaf(&plan.header)) else {
        return Ok(None);
    };
    if !are_leaves_colocated(&fact, &header, std::slice::from_ref(&plan.local), false) {
        return Ok(None);
    }
    let header_cells = target_cells_for_scan(header.meta, header.scan)?;
    let cells: Vec<_> = target_cells_for_scan(fact.meta, fact.scan)?
        .into_iter()
        .filter(|c| header_cells.contains(c))
        .collect();
    if cells.is_empty() {
        return Ok(None);
    }
    let dimension = ctx.eval(plan.dimension).await?;
    let budget = ctx.budget.clone();
    let indices = plan.build_indices;
    let Some(Build { cols, rows, memory }) =
        tokio::task::spawn_blocking(move || narrow(dimension, &indices, &budget))
            .await
            .map_err(|e| int_err(format!("compound projection failed: {e}")))??
    else {
        return Ok(None);
    };
    let Some(idx) = ex::try_resolve_col(
        parse_single_expr(&plan.lookup[0].0)?.as_ref(),
        &scope_of(fact.cols),
    ) else {
        return Ok(None);
    };
    let Some(rf) = RuntimeFilter::build_from_datums(
        &fact.meta.schema,
        fact.scan.columns()[idx],
        cols[0].collation,
        rows.iter().map(|r| r[0].clone()),
    ) else {
        return Ok(None);
    };
    let count = rows.len();
    let stages = vec![
        CellStage::BroadcastHashJoin {
            local_is_left: true,
            kind: CellJoinKind::Inner,
            build_cols: cols,
            build_rows: rows,
            equi_pairs_sql: plan.lookup.to_vec(),
            inequalities_sql: vec![],
            residual_on_sql: None,
            membership: false,
            right_has_null: false,
        },
        CellStage::ColocatedJoin {
            right_scan: scan_spec(header.scan, CellAccess::Full, vec![]),
            kind: CellJoinKind::Inner,
            equi_pairs_sql: vec![plan.local],
            inequalities_sql: vec![],
            residual_on_sql: None,
            membership: false,
        },
        CellStage::FusedPartialAgg(plan.agg.cell_spec.clone()),
    ];
    let scan = scan_spec(fact.scan, CellAccess::Full, vec![rf]);
    let wire = bincode::serialized_size(&(&scan, &stages)).map_err(int_err)?;
    if wire > MAX_BROADCAST_BUILD_BYTES {
        return Ok(None);
    }
    tracing::debug!(
        read_ts = ctx.ts,
        count,
        wire,
        "compound dimension broadcast"
    );
    // Exchange takes over the reservation and budgets copies for each lane.
    drop(memory);
    let outcome = fanout_batch(
        ctx,
        fact.meta,
        Some(header.meta),
        cells,
        scan,
        stages,
        &[],
        Some(&plan.agg),
    )
    .await;
    match outcome {
        Ok(mut batch) => {
            batch.cols = plan.output;
            Ok(Some(batch))
        }
        Err(e) if needs_paged_join(&e) => Ok(None),
        Err(e) => Err(e),
    }
}
