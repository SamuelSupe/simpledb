//! Execute a property-driven composable multi-stage Cell pipeline:
//! build dimension subtree -> broadcast lookup onto `fact` -> optional co-located
//! `header` join -> optional `FusedPartialAgg` (or router post-projection).
//!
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
        if budget.qos.remaining_budget_bytes() < bytes || memory.grow(bytes).is_err() {
            budget.qos.check_deadline()?;
            refused = true;
        } else {
            rows.push(narrow);
        }
        Ok(())
    })?;
    if refused || compound_build_bytes(&rows).is_none() {
        return Ok(None);
    }
    Ok(Some(Build { cols, rows, memory }))
}

fn try_build_lookup_rf(
    fact: &LeafRef<'_>,
    build_cols: &[RelCol],
    build_rows: &[Row],
    lookup: &[(String, String)],
) -> DbResult<Option<RuntimeFilter>> {
    if build_rows.is_empty() || build_rows.len() > MAX_RUNTIME_FILTER_KEYS {
        return Ok(None);
    }
    let fact_scope = scope_of(fact.cols);
    let build_scope = scope_of(build_cols);
    for (fsql, bsql) in lookup {
        let Some(fci) = ex::try_resolve_col(parse_single_expr(fsql)?.as_ref(), &fact_scope) else {
            continue;
        };
        let Some(bci) = ex::try_resolve_col(parse_single_expr(bsql)?.as_ref(), &build_scope) else {
            continue;
        };
        let Some(&phys_ci) = fact.scan.columns().get(fci) else {
            continue;
        };
        let comb_coll = combine_collation(fact.cols[fci].collation, build_cols[bci].collation);
        if let Some(rf) = RuntimeFilter::build_from_datums(
            &fact.meta.schema,
            phys_ci,
            comb_coll,
            build_rows.iter().map(|r| r[bci].clone()),
        ) {
            return Ok(Some(rf));
        }
    }
    Ok(None)
}

pub(in crate::dist_rel) async fn try_execute(
    ctx: &BatchContext<'_>,
    plan: CompoundPlan,
) -> DbResult<Option<Batch>> {
    let Some(fact) = extract_leaf(&plan.fact) else {
        return Ok(None);
    };
    let header_ref = match &plan.header {
        Some(hnode) => {
            let Some(h) = extract_leaf(hnode) else {
                return Ok(None);
            };
            if !are_leaves_colocated(&fact, &h, &plan.local, false) {
                return Ok(None);
            }
            Some(h)
        }
        None => None,
    };

    let fact_cells = target_cells_for_scan(fact.meta, fact.scan)?;
    let cells: Vec<String> = if let Some(ref header) = header_ref {
        let header_cells = target_cells_for_scan(header.meta, header.scan)?;
        fact_cells
            .into_iter()
            .filter(|c| header_cells.contains(c))
            .collect()
    } else {
        fact_cells
    };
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

    let rfs: Vec<RuntimeFilter> =
        try_build_lookup_rf(&fact, &cols, &rows, &plan.lookup)?.into_iter().collect();

    let count = rows.len();
    let mut joined_cols = fact.cols.to_vec();
    if let Some(ref header) = header_ref {
        joined_cols.extend_from_slice(header.cols);
    }
    joined_cols.extend_from_slice(&cols);

    let mut stages = vec![CellStage::BroadcastHashJoin {
        local_is_left: true,
        kind: CellJoinKind::Inner,
        build_cols: cols,
        build_rows: rows,
        equi_pairs_sql: plan.lookup,
        inequalities_sql: vec![],
        residual_on_sql: None,
        membership: false,
        right_has_null: false,
    }];
    if let Some(ref header) = header_ref {
        stages.push(CellStage::ColocatedJoin {
            right_scan: scan_spec(header.scan, CellAccess::Full, vec![]),
            kind: CellJoinKind::Inner,
            equi_pairs_sql: plan.local,
            inequalities_sql: vec![],
            residual_on_sql: None,
            membership: false,
        });
    }
    if let Some(ref agg) = plan.agg {
        stages.push(CellStage::FusedPartialAgg(agg.cell_spec.clone()));
    }

    let scan = scan_spec(fact.scan, CellAccess::Full, rfs);
    let wire = bincode::serialized_size(&(&scan, &stages)).map_err(int_err)?;
    if wire > MAX_BROADCAST_BUILD_BYTES {
        return Ok(None);
    }
    tracing::debug!(
        read_ts = ctx.ts,
        count,
        wire,
        has_header = header_ref.is_some(),
        has_agg = plan.agg.is_some(),
        "compound composable pipeline broadcast"
    );
    // Exchange takes over the reservation and budgets copies for each lane.
    drop(memory);

    let outcome = fanout_batch(
        ctx,
        fact.meta,
        header_ref.as_ref().map(|h| h.meta.as_ref()),
        cells,
        scan,
        stages,
        &joined_cols,
        plan.agg.as_ref(),
    )
    .await;
    match outcome {
        Ok(mut batch) => {
            if plan.agg.is_some() {
                if let Some(out_cols) = plan.output {
                    batch.cols = out_cols;
                }
                Ok(Some(batch))
            } else {
                let Some(post_sql) = plan.post_query_sql else {
                    return Ok(None);
                };
                let projected = ctx
                    .worker(move |b| {
                        crate::dist_rel::aggregate::project(
                            batch,
                            post_sql,
                            HashMap::new(),
                            HashMap::new(),
                            b,
                        )
                    })
                    .await?;
                Ok(Some(projected))
            }
        }
        Err(e) if needs_paged_join(&e) => Ok(None),
        Err(e) => Err(e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use simpledb_common::{TenantContext, TenantQuota};
    use simpledb_sql::QueryQos;
    use std::time::Duration;

    #[test]
    fn narrow_memory_grow_contention_falls_back_cleanly_without_leaking() {
        let mut tenant = TenantContext::default_tenant();
        tenant.quota = TenantQuota {
            max_query_memory_bytes: 64 << 10,
            max_tenant_memory_bytes: 128 << 10,
            ..TenantQuota::default()
        };
        let qos = QueryQos::new(&tenant, Duration::from_secs(10), Default::default());
        let budget = Budget::new(&qos);
        let cols = vec![RelCol {
            alias: Some("d".into()),
            name: "id".into(),
            data_type: DataType::BigInt,
            collation: Collation::Utf8mb4Bin,
        }];
        let mut batch = Batch::empty(cols, &budget).unwrap();
        for i in 0..16i64 {
            batch.run.push_owned(vec![Datum::Int64(i)]).unwrap();
        }
        // Exhaust almost the entire query budget to simulate concurrent memory pressure.
        let hold = qos.remaining_budget_bytes().saturating_sub(32);
        qos.try_alloc(hold).unwrap();
        let res = narrow(batch, &[0], &budget).unwrap();
        assert!(
            res.is_none(),
            "tight QoS memory pressure must fall back via Ok(None), not hard-fail"
        );
        qos.release_mem(hold);
        assert_eq!(qos.used_bytes(), 0, "fallback must release all reserved memory");
    }
}
