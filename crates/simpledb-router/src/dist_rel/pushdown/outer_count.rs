//! Merge the non-preserved side before scanning the unique, preserved side.
//! No joined detail rows or repeated copies of the preserved key are needed.
use super::*;
use crate::dist_rel::spool::Reservation;
use crate::join::Input;
use simpledb_common::Row;
use simpledb_sql::{
    QueryQos,
    cell_task::paged_join_refusal,
    dist_cell::CellBudget,
    partial_agg::{PartialAggBatch, PartialAggState},
    rel_plan::physical::OuterCountPlan,
};

struct Counts {
    values: HashMap<i64, i64, std::hash::BuildHasherDefault<simpledb_sql::vec_batch::FnvHasher>>,
    memory: Reservation,
}

impl Counts {
    fn merge(&mut self, batch: PartialAggBatch, qos: &QueryQos) -> DbResult<()> {
        for (i, (group, states)) in batch.groups.into_iter().enumerate() {
            if i % 1024 == 0 {
                qos.check_deadline()?;
            }
            let ([key], [PartialAggState::Count(count)]) = (group.as_slice(), states.as_slice())
            else {
                return Err(int_err("malformed partial count"));
            };
            if key.is_null() {
                continue;
            }
            let Datum::Int64(key) = key else {
                return Err(int_err("unexpected partial count key"));
            };
            let n = i64::try_from(*count).map_err(|_| int_err("partial count overflow"))?;
            if let Some(total) = self.values.get_mut(key) {
                *total = total
                    .checked_add(n)
                    .ok_or_else(|| int_err("merged count overflow"))?;
                continue;
            }
            // Reserve before a possible resize. Allow room for hash metadata
            // and both the previous and next allocations while rehashing.
            if self.values.len() == self.values.capacity() {
                let next = (self.values.len() + 1).next_power_of_two().max(2) as u64 * 2 * 32;
                // A compact table must leave headroom for the input pages,
                // output and parent aggregation. Hard quota errors propagate.
                if next > qos.max_query_memory_bytes() / 4 {
                    return Err(paged_join_refusal());
                }
                self.memory.grow(next.saturating_sub(self.memory.held()))?;
            }
            self.values.insert(*key, n);
        }
        Ok(())
    }

    fn project(&self, row: &Row, key_idx: usize) -> DbResult<Row> {
        let Some(Datum::Int64(key)) = row.get(key_idx) else {
            return Err(int_err("unexpected preserved key"));
        };
        Ok(vec![
            Datum::Int64(*key),
            Datum::Int64(self.values.get(key).copied().unwrap_or(0)),
        ])
    }
}

pub(in crate::dist_rel) async fn try_execute(
    ctx: &BatchContext<'_>,
    input: &RelPlan,
    plan: OuterCountPlan,
) -> DbResult<Option<Batch>> {
    let node = if let RelPlan::ReAlias { input, .. } = input
        && let RelPlan::ProjectFilterAggWindow { input, .. } = input.as_ref()
    {
        input.as_ref()
    } else {
        input
    };
    let RelPlan::HashJoin { left, right, .. } = node else {
        return Ok(None);
    };
    let (Some(l), Some(r)) = (extract_leaf(left), extract_leaf(right)) else {
        return Ok(None);
    };
    if has_staged_overlay(ctx.staged, l.meta) || has_staged_overlay(ctx.staged, r.meta) {
        return Ok(None);
    }

    let mut scan = scan_spec(r.scan, CellAccess::Full, Vec::new());
    scan.columns = plan.right_columns;
    scan.filters.extend(plan.right_filter);
    let task = CellTaskSpec {
        version: CELL_TASK_VERSION,
        scan,
        stages: vec![CellStage::FusedPartialAgg(plan.partial)],
    };
    let tasks = target_cells_for_scan(r.meta, r.scan)?
        .into_iter()
        .map(|id| (id, task.clone()))
        .collect();
    let qos = &ctx.budget.qos;
    let initial = Counts {
        values: Default::default(),
        memory: ctx.budget.reserve(0)?,
    };
    let counts = match fanout_cell_fold(ctx, r.meta, None, tasks, initial, |counts, out| {
        let CellTaskOutput::PartialAgg { batch, .. } = out else {
            return Err(int_err("expected partial count"));
        };
        counts.merge(batch, qos)
    })
    .await
    {
        Ok(counts) => counts,
        // No output or preserved input has escaped. Drop all partial state
        // before using the spill-capable join at the original snapshot.
        Err(e) if needs_paged_join(&e) => {
            qos.check_deadline()?;
            tracing::debug!(read_ts = ctx.ts, %e, "partial count fallback");
            return Ok(None);
        }
        Err(e) => return Err(e),
    };

    let mut post = plan.post;
    let cols = post
        .as_ref()
        .map_or_else(|| plan.output, |g| g.cols().to_vec());
    let mut result = Batch::empty(cols, &ctx.budget)?;
    let mut mem = CellBudget::from_qos(qos);
    let (mut input, _) = Input::with_qos(
        ctx.rt,
        l.meta,
        l.scan.clone(),
        ctx.ts,
        ctx.pref,
        ctx.staged,
        false,
        qos,
    )?;
    while let Some(page) = input.next().await? {
        qos.check_deadline()?;
        for row in page {
            let projected = counts.project(&row, plan.left_key)?;
            if let Some(g) = post.as_mut() {
                if g.accept(&projected)? {
                    g.feed(&projected, &mut mem)?;
                }
            } else {
                result.run.push_owned(projected)?;
            }
        }
    }
    tracing::debug!(
        read_ts = ctx.ts,
        keys = counts.values.len(),
        stream_groups = post.is_some(),
        "merged left count"
    );
    drop(counts);
    if let Some(mut g) = post {
        let mut rows = g.flush(&mut mem)?;
        g.finish(&mut rows, qos)?;
        mem.release_partition();
        for row in rows {
            result.run.push_owned(row)?;
        }
    }
    Ok(Some(result))
}
