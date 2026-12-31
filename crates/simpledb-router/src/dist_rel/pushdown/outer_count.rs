//! Generalized Eager Partial Aggregation Below Join (`LEFT` and `INNER`).
//!
//! Pushes decomposable right-side aggregates (`COUNT(*)`, `COUNT(r_col)`, `SUM`, `AVG`,
//! `MIN`, `MAX`) down to the right shards grouped by the equi-join key(s), merges partial
//! states on the Router under memory bounds, and streams the unique-PK left side once
//! with zero joined-row materialization or duplication of left columns.
use super::*;
use crate::dist_rel::spool::Reservation;
use crate::join::Input;
use simpledb_common::Row;
use simpledb_sql::{
    QueryQos,
    cell_task::paged_join_refusal,
    collated_ops::EvalStep,
    dist_cell::CellBudget,
    dist_plan::ShuffleJoinType,
    expr::{EqKey, cmp_datum_collation},
    partial_agg::{PartialAggBatch, PartialAggOp, PartialAggState},
    qos::approx_row_bytes,
    rel_plan::{
        batch::FastKeyHasher,
        eval_rel_select,
        physical::{EagerJoinAggPlan, EagerJoinKeyKind, EagerJoinProjItem},
    },
};
use std::hash::BuildHasherDefault;

type FnvMap<K, V> = HashMap<K, V, BuildHasherDefault<simpledb_sql::vec_batch::FnvHasher>>;
type FastMap<K, V> = HashMap<K, V, BuildHasherDefault<FastKeyHasher>>;

fn merge_agg_state(
    dst: &mut PartialAggState,
    src: PartialAggState,
    coll: Collation,
) -> DbResult<()> {
    match (dst, src) {
        (PartialAggState::Count(a), PartialAggState::Count(b)) => {
            *a = a
                .checked_add(b)
                .ok_or_else(|| int_err("merged count overflow"))?;
        }
        (
            PartialAggState::Ext { val: a, is_max: m },
            PartialAggState::Ext {
                val: Some(b),
                is_max: n,
            },
        ) if *m == n => {
            let take = match a.as_ref() {
                None => true,
                Some(cur) => {
                    let ord = cmp_datum_collation(&b, cur, coll);
                    if *m {
                        ord == std::cmp::Ordering::Greater
                    } else {
                        ord == std::cmp::Ordering::Less
                    }
                }
            };
            if take {
                *a = Some(b);
            }
        }
        (
            PartialAggState::Ext { is_max: m, .. },
            PartialAggState::Ext {
                val: None,
                is_max: n,
            },
        ) if *m == n => {}
        (d @ PartialAggState::SumAvg { .. }, s @ PartialAggState::SumAvg { .. }) => {
            d.merge_from(s);
        }
        _ => return Err(int_err("mismatched partial aggregate state")),
    }
    Ok(())
}

fn states_approx_bytes(states: &[PartialAggState]) -> u64 {
    states
        .iter()
        .map(|s| match s {
            PartialAggState::Ext { val: Some(d), .. } => 48 + approx_row_bytes(std::slice::from_ref(d)),
            PartialAggState::SumAvg {
                sum: Some(simpledb_sql::partial_agg::NumSum::Wide(w)),
                ..
            } => 48 + w.len() as u64,
            _ => 48,
        })
        .sum()
}

enum AggTable {
    SingleI64Count(FnvMap<i64, i64>),
    SingleI64Multi(FnvMap<i64, Vec<PartialAggState>>),
    CompositeMulti {
        colls: Vec<Collation>,
        map: FastMap<Vec<EqKey>, Vec<PartialAggState>>,
    },
}

struct MergedRight {
    table: AggTable,
    agg_colls: Vec<Collation>,
    payload_bytes: u64,
    rows_scanned: u64,
    memory: Reservation,
}

fn reserve_budget(memory: &mut Reservation, needed: u64, qos: &QueryQos) -> DbResult<()> {
    if needed > qos.max_query_memory_bytes() / 4 {
        return Err(paged_join_refusal());
    }
    memory.grow(needed.saturating_sub(memory.held()))?;
    Ok(())
}

/// Reserve `rb` bytes for the in-memory `post_select_sql` row buffer, returning `Ok(false)`
/// (signaling graceful spill-capable fallback) whenever buffering would exceed the soft
/// headroom cap (`max_query_memory_bytes() / 4`), remaining query budget, or `paged_join_refusal`.
fn try_grow_post_buffer(
    flat_mem: &mut Reservation,
    rb: u64,
    qos: &QueryQos,
) -> DbResult<bool> {
    let next_flat = flat_mem.held().saturating_add(rb);
    if next_flat > qos.max_query_memory_bytes() / 4 || rb > qos.remaining_budget_bytes() {
        qos.check_deadline()?;
        return Ok(false);
    }
    match flat_mem.grow(rb) {
        Ok(()) => Ok(true),
        Err(e) if needs_paged_join(&e) => {
            qos.check_deadline()?;
            Ok(false)
        }
        Err(e) => Err(e),
    }
}

impl MergedRight {
    fn new(
        key_kind: &EagerJoinKeyKind,
        agg_ops: &[PartialAggOp],
        agg_colls: Vec<Collation>,
        memory: Reservation,
    ) -> Self {
        let single_count = matches!(key_kind, EagerJoinKeyKind::SingleI64)
            && matches!(
                agg_ops,
                [PartialAggOp::CountStar | PartialAggOp::CountExpr { distinct: false, .. }]
            );
        let table = if single_count {
            AggTable::SingleI64Count(Default::default())
        } else {
            match key_kind {
                EagerJoinKeyKind::SingleI64 => AggTable::SingleI64Multi(Default::default()),
                EagerJoinKeyKind::Composite(colls) => AggTable::CompositeMulti {
                    colls: colls.clone(),
                    map: Default::default(),
                },
            }
        };
        Self {
            table,
            agg_colls,
            payload_bytes: 0,
            rows_scanned: 0,
            memory,
        }
    }

    fn merge(&mut self, batch: PartialAggBatch, qos: &QueryQos) -> DbResult<()> {
        self.rows_scanned = self.rows_scanned.saturating_add(batch.rows_scanned);
        let expected_aggs = self.agg_colls.len();
        for (i, (group, states)) in batch.groups.into_iter().enumerate() {
            if i % 1024 == 0 {
                qos.check_deadline()?;
            }
            if group.iter().any(Datum::is_null) {
                continue;
            }
            if states.len() != expected_aggs {
                return Err(int_err("malformed partial aggregate state count"));
            }
            match &mut self.table {
                AggTable::SingleI64Count(values) => {
                    let ([Datum::Int64(key)], [PartialAggState::Count(count)]) =
                        (group.as_slice(), states.as_slice())
                    else {
                        return Err(int_err("malformed partial count"));
                    };
                    let n = i64::try_from(*count).map_err(|_| int_err("partial count overflow"))?;
                    if let Some(total) = values.get_mut(key) {
                        *total = total
                            .checked_add(n)
                            .ok_or_else(|| int_err("merged count overflow"))?;
                        continue;
                    }
                    if values.len() == values.capacity() {
                        let next = (values.len() + 1).next_power_of_two().max(2) as u64 * 2 * 32;
                        reserve_budget(&mut self.memory, next, qos)?;
                    }
                    values.insert(*key, n);
                }
                AggTable::SingleI64Multi(values) => {
                    let [Datum::Int64(key)] = group.as_slice() else {
                        return Err(int_err("unexpected partial aggregate key"));
                    };
                    if let Some(existing) = values.get_mut(key) {
                        for ((dst, src), &coll) in
                            existing.iter_mut().zip(states).zip(&self.agg_colls)
                        {
                            merge_agg_state(dst, src, coll)?;
                        }
                        continue;
                    }
                    let entry_bytes = states_approx_bytes(&states).saturating_add(32);
                    let table_bytes = if values.len() == values.capacity() {
                        (values.len() + 1).next_power_of_two().max(2) as u64 * 2 * 40
                    } else {
                        values.capacity() as u64 * 40
                    };
                    let next = self
                        .payload_bytes
                        .saturating_add(entry_bytes)
                        .saturating_add(table_bytes);
                    reserve_budget(&mut self.memory, next, qos)?;
                    self.payload_bytes = self.payload_bytes.saturating_add(entry_bytes);
                    values.insert(*key, states);
                }
                AggTable::CompositeMulti { colls, map } => {
                    if group.len() != colls.len() {
                        return Err(int_err("malformed composite partial aggregate key"));
                    }
                    let key_bytes = approx_row_bytes(&group);
                    let key: Vec<EqKey> = group
                        .iter()
                        .zip(colls.iter())
                        .map(|(v, &c)| EqKey::from_datum(v, c))
                        .collect();
                    if let Some(existing) = map.get_mut(&key) {
                        for ((dst, src), &coll) in
                            existing.iter_mut().zip(states).zip(&self.agg_colls)
                        {
                            merge_agg_state(dst, src, coll)?;
                        }
                        continue;
                    }
                    let entry_bytes = key_bytes
                        .saturating_add(states_approx_bytes(&states))
                        .saturating_add(64);
                    let table_bytes = if map.len() == map.capacity() {
                        (map.len() + 1).next_power_of_two().max(2) as u64 * 2 * 48
                    } else {
                        map.capacity() as u64 * 48
                    };
                    let next = self
                        .payload_bytes
                        .saturating_add(entry_bytes)
                        .saturating_add(table_bytes);
                    reserve_budget(&mut self.memory, next, qos)?;
                    self.payload_bytes = self.payload_bytes.saturating_add(entry_bytes);
                    map.insert(key, states);
                }
            }
        }
        Ok(())
    }

    fn len(&self) -> usize {
        match &self.table {
            AggTable::SingleI64Count(m) => m.len(),
            AggTable::SingleI64Multi(m) => m.len(),
            AggTable::CompositeMulti { map, .. } => map.len(),
        }
    }

    fn finalize(self, ops: &[PartialAggOp]) -> FinalizedRight {
        let finalize_vec = |states: Vec<PartialAggState>| -> Vec<Datum> {
            states
                .into_iter()
                .zip(ops)
                .zip(&self.agg_colls)
                .map(|((st, op), &coll)| st.finalize_collated(op, coll))
                .collect()
        };
        let table = match self.table {
            AggTable::SingleI64Count(m) => FinalizedTable::SingleI64Count(m),
            AggTable::SingleI64Multi(m) => FinalizedTable::SingleI64Multi(
                m.into_iter().map(|(k, v)| (k, finalize_vec(v))).collect(),
            ),
            AggTable::CompositeMulti { colls, map } => FinalizedTable::CompositeMulti {
                colls,
                map: map.into_iter().map(|(k, v)| (k, finalize_vec(v))).collect(),
            },
        };
        FinalizedRight {
            table,
            _memory: self.memory,
        }
    }
}

enum FinalizedTable {
    SingleI64Count(FnvMap<i64, i64>),
    SingleI64Multi(FnvMap<i64, Vec<Datum>>),
    CompositeMulti {
        colls: Vec<Collation>,
        map: FastMap<Vec<EqKey>, Vec<Datum>>,
    },
}

enum LookupHit<'a> {
    SingleCount(i64),
    Values(&'a [Datum]),
}

struct FinalizedRight {
    table: FinalizedTable,
    _memory: Reservation,
}

impl FinalizedRight {
    fn lookup<'a>(
        &'a self,
        row: &Row,
        left_keys: &[usize],
        key_scratch: &mut Vec<EqKey>,
    ) -> DbResult<Option<LookupHit<'a>>> {
        for &ki in left_keys {
            if row.get(ki).is_none_or(Datum::is_null) {
                return Ok(None);
            }
        }
        match &self.table {
            FinalizedTable::SingleI64Count(m) => {
                let Some(Datum::Int64(k)) = row.get(left_keys[0]) else {
                    return Err(int_err("unexpected left join key type"));
                };
                Ok(m.get(k).copied().map(LookupHit::SingleCount))
            }
            FinalizedTable::SingleI64Multi(m) => {
                let Some(Datum::Int64(k)) = row.get(left_keys[0]) else {
                    return Err(int_err("unexpected left join key type"));
                };
                Ok(m.get(k).map(|v| LookupHit::Values(v.as_slice())))
            }
            FinalizedTable::CompositeMulti { colls, map } => {
                key_scratch.clear();
                for (&ki, &coll) in left_keys.iter().zip(colls.iter()) {
                    let v = row.get(ki).unwrap_or(&Datum::Null);
                    key_scratch.push(EqKey::from_datum(v, coll));
                }
                Ok(map
                    .get(key_scratch.as_slice())
                    .map(|v| LookupHit::Values(v.as_slice())))
            }
        }
    }
}

pub(in crate::dist_rel) async fn try_execute(
    ctx: &BatchContext<'_>,
    input: &RelPlan,
    plan: EagerJoinAggPlan,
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

    let right_unfiltered = r.scan.filters().is_empty() && plan.right_filters.is_empty();
    let agg_ops: Vec<PartialAggOp> = plan
        .partial
        .agg_items
        .iter()
        .map(|it| it.op.clone())
        .collect();
    let mut scan = scan_spec(r.scan, CellAccess::Full, Vec::new());
    scan.columns = plan.right_columns;
    scan.filters.extend(plan.right_filters);
    let cells: Vec<String> =
        prune_placements_for_filters(&r.meta.schema, r.scan.alias(), &scan.filters)?
            .into_iter()
            .map(|p| p.cell_id)
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
    let task = CellTaskSpec {
        version: CELL_TASK_VERSION,
        scan,
        stages: vec![CellStage::FusedPartialAgg(plan.partial)],
    };
    let tasks = cells.into_iter().map(|id| (id, task.clone())).collect();
    let qos = &ctx.budget.qos;
    let initial = MergedRight::new(
        &plan.key_kind,
        &agg_ops,
        plan.agg_colls,
        ctx.budget.reserve(0)?,
    );
    let merged = match fanout_cell_fold(ctx, r.meta, None, tasks, initial, |state, out| {
        let CellTaskOutput::PartialAgg { batch, .. } = out else {
            return Err(int_err("expected partial aggregate output"));
        };
        state.merge(batch, qos)
    })
    .await
    {
        Ok(m) => m,
        // No output or preserved input has escaped. Drop all partial state
        // before using the spill-capable join at the original snapshot.
        Err(e) if needs_paged_join(&e) => {
            qos.check_deadline()?;
            tracing::debug!(read_ts = ctx.ts, %e, "eager join agg fallback");
            return Ok(None);
        }
        Err(e) => return Err(e),
    };
    if right_unfiltered {
        simpledb_sql::cbo::record_online_table_rows(
            r.meta.tenant_id,
            r.meta.db_id,
            r.meta.schema.table_id,
            r.meta.schema_version,
            r.meta.partition_epoch,
            merged.rows_scanned,
            true,
        );
    }
    let key_count = merged.len();
    let finalized = merged.finalize(&agg_ops);

    let left_scope = scope_of(&plan.left_cols);
    let left_pred = match &plan.left_filter_sql {
        Some(sql) => Some(EvalStep::compile(parse_single_expr(sql)?.as_ref(), &left_scope)),
        None => None,
    };
    let is_inner = plan.join_type == ShuffleJoinType::Inner;
    let mut key_scratch = Vec::with_capacity(plan.left_keys.len());

    let (mut left_in, _) = Input::with_qos(
        ctx.rt,
        l.meta,
        l.scan.clone(),
        ctx.ts,
        ctx.pref,
        false,
        qos,
    )?;
    let mut left_rows_seen = 0u64;

    if let Some(slots) = plan.direct_proj {
        let mut post = plan.post;
        let cols = post.as_ref().map_or(plan.output, |g| g.cols().to_vec());
        let mut result = Batch::empty(cols, &ctx.budget)?;
        let mut mem = CellBudget::from_qos(qos);
        while let Some(page) = left_in.next().await? {
            qos.check_deadline()?;
            for row in page {
                left_rows_seen += 1;
                if let Some(ref pred) = left_pred
                    && pred.eval(&row, &left_scope)?.as_bool() != Some(true)
                {
                    continue;
                }
                let hit = finalized.lookup(&row, &plan.left_keys, &mut key_scratch)?;
                if hit.is_none() && is_inner {
                    continue;
                }
                let mut projected = Vec::with_capacity(slots.len());
                for slot in &slots {
                    match *slot {
                        EagerJoinProjItem::LeftCol(ci) => {
                            projected.push(row.get(ci).cloned().unwrap_or(Datum::Null));
                        }
                        EagerJoinProjItem::Agg(ai) => match &hit {
                            Some(LookupHit::SingleCount(n)) => projected.push(Datum::Int64(*n)),
                            Some(LookupHit::Values(vals)) => {
                                projected.push(vals.get(ai).cloned().unwrap_or(Datum::Null));
                            }
                            None => projected.push(plan.left_unmatched_defaults[ai].clone()),
                        },
                    }
                }
                if let Some(g) = post.as_mut() {
                    if g.accept(&projected)? {
                        g.feed(&projected, &mut mem)?;
                    }
                } else {
                    result.run.push_owned(projected)?;
                }
            }
        }
        record_leaf_rows(l.meta, l.scan, left_rows_seen);
        tracing::debug!(
            read_ts = ctx.ts,
            join = ?plan.join_type,
            keys = key_count,
            stream_groups = post.is_some(),
            "eager join partial aggregation complete"
        );
        drop(finalized);
        if let Some(mut g) = post {
            let mut rows = g.flush(&mut mem)?;
            g.finish(&mut rows, qos)?;
            mem.release_partition();
            for row in rows {
                result.run.push_owned(row)?;
            }
        }
        return Ok(Some(result));
    }

    // General post-aggregation path (`HAVING`, `ORDER BY`, `LIMIT`, `DISTINCT`, or expressions around aggs).
    let Some(post_sql) = plan.post_select_sql else {
        return Ok(None);
    };
    let post_scope = scope_of(&plan.post_select_cols);
    let post_having_pred = {
        let mut stmts = simpledb_sql::parser::parse_sql(&post_sql)?;
        if let Some(sqlparser::ast::Statement::Query(q)) = stmts.pop()
            && let sqlparser::ast::SetExpr::Select(s) = q.body.as_ref()
        {
            s.selection
                .as_ref()
                .map(|w| EvalStep::compile(w, &post_scope))
        } else {
            None
        }
    };
    let mut flat_rows = Vec::new();
    let mut flat_mem = ctx.budget.reserve(0)?;
    while let Some(page) = left_in.next().await? {
        qos.check_deadline()?;
        for row in page {
            left_rows_seen += 1;
            if let Some(ref pred) = left_pred
                && pred.eval(&row, &left_scope)?.as_bool() != Some(true)
            {
                continue;
            }
            let hit = finalized.lookup(&row, &plan.left_keys, &mut key_scratch)?;
            if hit.is_none() && is_inner {
                continue;
            }
            let mut flat = Vec::with_capacity(plan.left_cols.len() + plan.left_unmatched_defaults.len());
            flat.extend(row);
            match &hit {
                Some(LookupHit::SingleCount(n)) => flat.push(Datum::Int64(*n)),
                Some(LookupHit::Values(vals)) => flat.extend(vals.iter().cloned()),
                None => flat.extend(plan.left_unmatched_defaults.iter().cloned()),
            }
            if let Some(ref hp) = post_having_pred
                && hp.eval(&flat, &post_scope)?.as_bool() != Some(true)
            {
                continue;
            }
            let rb = approx_row_bytes(&flat);
            if !try_grow_post_buffer(&mut flat_mem, rb, qos)? {
                tracing::debug!(
                    read_ts = ctx.ts,
                    held = flat_mem.held(),
                    add = rb,
                    "eager join agg post-select spill fallback"
                );
                drop(flat_rows);
                drop(flat_mem);
                drop(finalized);
                return Ok(None);
            }
            flat_rows.push(flat);
        }
    }
    record_leaf_rows(l.meta, l.scan, left_rows_seen);
    drop(finalized);
    let post_cols = plan.post_select_cols;
    let output_cols = plan.output;
    let out_tbl = ctx
        .worker(move |b| {
            let tbl = eval_rel_select(
                RelTable {
                    cols: post_cols,
                    rows: flat_rows,
                },
                &post_sql,
                &HashMap::new(),
                &b.qos,
            )?;
            drop(flat_mem);
            let mut batch = Batch::from_table(tbl, b)?;
            if batch.cols.len() == output_cols.len() {
                batch.cols = output_cols;
            }
            Ok(batch)
        })
        .await?;
    Ok(Some(out_tbl))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dist_rel::spool::Budget;
    use simpledb_catalog::{
        ColumnDef, GlobalCatalogCache, GlobalCatalogStore, HashAlgo, MemoryGlobalCatalog,
        PartitionSpec, TableSchema,
    };
    use simpledb_common::{
        TenantContext,
        config::{ObjectStoreConfig, StorageConfig},
    };
    use simpledb_sql::{
        DistributedPlan,
        cell_task::execute_cell_task,
        dist_cell::cell_stage_insert_rows_budgeted,
        rel_plan::{
            eval_rel_select,
            physical::{PhysicalProject, plan_project},
            plan_relational_query,
        },
    };
    use simpledb_storage::{PercolatorStorage, PrimaryStorage, StorageEngine};
    use std::sync::Arc;
    use std::time::Duration;

    fn mk_col(col_id: u16, name: &str, data_type: DataType, nullable: bool) -> ColumnDef {
        ColumnDef {
            col_id,
            name: name.into(),
            data_type,
            declared_type: None,
            nullable,
            default_expr_sql: None,
            auto_increment: false,
            collation: Collation::Utf8mb4Bin,
            generated: None,
            on_update_precision: None,
            comment: None,
        }
    }

    /// Execute an `EagerJoinAggPlan` across two real `PrimaryStorage` shards and assert
    /// 100% row-for-row parity against the relational SQL oracle (`hash::execute` + `eval_rel_select`)!
    async fn assert_eager_matches_oracle(
        cache: &GlobalCatalogCache,
        shards: &HashMap<String, Arc<dyn StorageEngine>>,
        schemas: &HashMap<String, TableSchema>,
        all_rows: &HashMap<String, Vec<Row>>,
        sql: &str,
    ) -> Vec<Row> {
        let tenant = TenantContext::default_tenant();
        let qos = QueryQos::new(&tenant, Duration::from_secs(10), Default::default());
        let budget = Budget::new(&qos);

        let stmts = simpledb_sql::parser::parse_sql(sql).unwrap();
        let sqlparser::ast::Statement::Query(q) = &stmts[0] else {
            panic!()
        };
        let DistributedPlan::Relational { root, .. } =
            plan_relational_query(("default", "default", cache), q).unwrap()
        else {
            panic!("expected Relational plan for {sql}");
        };
        let RelPlan::ProjectFilterAggWindow {
            input,
            query_sql,
            scalar_subs,
        } = *root
        else {
            panic!("expected ProjectFilterAggWindow for {sql}");
        };
        assert!(scalar_subs.is_empty());
        let Some(PhysicalProject::EagerJoinAgg(plan)) = plan_project(&input, &query_sql) else {
            panic!("expected EagerJoinAggPlan for {sql}");
        };

        let inner_hj = if let RelPlan::ReAlias { input: i1, .. } = input.as_ref()
            && let RelPlan::ProjectFilterAggWindow { input: i2, .. } = i1.as_ref()
        {
            i2.as_ref()
        } else {
            input.as_ref()
        };
        let RelPlan::HashJoin {
            left,
            right,
            join_type,
            equi_pairs_sql,
            residual_on_sql,
        } = inner_hj
        else {
            panic!()
        };
        let (l, r) = (extract_leaf(left).unwrap(), extract_leaf(right).unwrap());

        // --- 1. Execute EagerJoinAggPlan on real shard CellTasks + MergedRight + FinalizedRight ---
        let agg_ops: Vec<PartialAggOp> = plan
            .partial
            .agg_items
            .iter()
            .map(|it| it.op.clone())
            .collect();
        let mut r_scan = scan_spec(r.scan, CellAccess::Full, Vec::new());
        r_scan.columns = plan.right_columns.clone();
        r_scan.filters.extend(plan.right_filters.clone());
        let task = CellTaskSpec {
            version: CELL_TASK_VERSION,
            scan: r_scan,
            stages: vec![CellStage::FusedPartialAgg(plan.partial.clone())],
        };
        let r_schema = &schemas[&r.meta.schema.name];
        let mut merged = MergedRight::new(
            &plan.key_kind,
            &agg_ops,
            plan.agg_colls.clone(),
            budget.reserve(0).unwrap(),
        );
        for eng in shards.values() {
            let out = execute_cell_task(
                eng,
                r_schema,
                None,
                1,
                100,
                task.clone(),
                CellBudget::from_qos(&qos),
            )
            .await
            .unwrap();
            let CellTaskOutput::PartialAgg { batch, .. } = out else {
                panic!("expected PartialAgg")
            };
            merged.merge(batch, &qos).unwrap();
        }
        let finalized = merged.finalize(&agg_ops);

        // Scan left table from real shards using left's CellScanSpec
        let l_schema = &schemas[&l.meta.schema.name];
        let l_task = CellTaskSpec {
            version: CELL_TASK_VERSION,
            scan: scan_spec(l.scan, CellAccess::Full, Vec::new()),
            stages: vec![],
        };
        let mut left_rows = Vec::new();
        for eng in shards.values() {
            let out = execute_cell_task(
                eng,
                l_schema,
                None,
                1,
                100,
                l_task.clone(),
                CellBudget::from_qos(&qos),
            )
            .await
            .unwrap();
            let CellTaskOutput::Rows { rows, .. } = out else {
                panic!("expected Rows")
            };
            left_rows.extend(rows);
        }

        let left_scope = scope_of(&plan.left_cols);
        let left_pred = plan
            .left_filter_sql
            .as_ref()
            .map(|s| EvalStep::compile(parse_single_expr(s).unwrap().as_ref(), &left_scope));
        let is_inner = plan.join_type == ShuffleJoinType::Inner;
        let mut key_scratch = Vec::new();
        let mut eager_rows = if let Some(ref slots) = plan.direct_proj {
            let mut post = plan.post;
            let mut mem = CellBudget::from_qos(&qos);
            let mut out = Vec::new();
            for row in &left_rows {
                if let Some(ref p) = left_pred
                    && p.eval(row, &left_scope).unwrap().as_bool() != Some(true)
                {
                    continue;
                }
                let hit = finalized.lookup(row, &plan.left_keys, &mut key_scratch).unwrap();
                if hit.is_none() && is_inner {
                    continue;
                }
                let mut proj = Vec::with_capacity(slots.len());
                for s in slots {
                    match *s {
                        EagerJoinProjItem::LeftCol(ci) => proj.push(row[ci].clone()),
                        EagerJoinProjItem::Agg(ai) => match &hit {
                            Some(LookupHit::SingleCount(n)) => proj.push(Datum::Int64(*n)),
                            Some(LookupHit::Values(vs)) => proj.push(vs[ai].clone()),
                            None => proj.push(plan.left_unmatched_defaults[ai].clone()),
                        },
                    }
                }
                if let Some(g) = post.as_mut() {
                    if g.accept(&proj).unwrap() {
                        g.feed(&proj, &mut mem).unwrap();
                    }
                } else {
                    out.push(proj);
                }
            }
            if let Some(mut g) = post {
                let mut rows = g.flush(&mut mem).unwrap();
                g.finish(&mut rows, &qos).unwrap();
                out = rows;
            }
            out
        } else {
            let post_sql = plan.post_select_sql.as_ref().unwrap();
            let mut flat_rows = Vec::new();
            for row in &left_rows {
                if let Some(ref p) = left_pred
                    && p.eval(row, &left_scope).unwrap().as_bool() != Some(true)
                {
                    continue;
                }
                let hit = finalized.lookup(row, &plan.left_keys, &mut key_scratch).unwrap();
                if hit.is_none() && is_inner {
                    continue;
                }
                let mut flat = row.clone();
                match &hit {
                    Some(LookupHit::SingleCount(n)) => flat.push(Datum::Int64(*n)),
                    Some(LookupHit::Values(vs)) => flat.extend(vs.iter().cloned()),
                    None => flat.extend(plan.left_unmatched_defaults.iter().cloned()),
                }
                flat_rows.push(flat);
            }
            eval_rel_select(
                RelTable {
                    cols: plan.post_select_cols,
                    rows: flat_rows,
                },
                post_sql,
                &HashMap::new(),
                &qos,
            )
            .unwrap()
            .rows
        };

        // --- 2. Execute exact SQL oracle via hash::execute + eval_rel_select ---
        let proj_rows = |leaf: &LeafRef<'_>| -> Vec<Row> {
            let base = &all_rows[&leaf.meta.schema.name];
            let sch = &leaf.meta.schema;
            let full_cols: Vec<RelCol> = sch
                .columns
                .iter()
                .map(|c| RelCol {
                    alias: Some(leaf.scan.alias().to_owned()),
                    name: c.name.clone(),
                    data_type: c.data_type.clone(),
                    collation: c.collation,
                })
                .collect();
            let full_scope = scope_of(&full_cols);
            let preds: Vec<EvalStep> = leaf
                .scan
                .filters()
                .iter()
                .map(|f| EvalStep::compile(parse_single_expr(f).unwrap().as_ref(), &full_scope))
                .collect();
            base.iter()
                .filter(|row| {
                    preds
                        .iter()
                        .all(|p| p.eval(row, &full_scope).unwrap().as_bool() == Some(true))
                })
                .map(|row| leaf.scan.columns().iter().map(|&ci| row[ci].clone()).collect())
                .collect()
        };
        let lb = Batch::from_table(
            RelTable {
                cols: l.cols.to_vec(),
                rows: proj_rows(&l),
            },
            &budget,
        )
        .unwrap();
        let rb = Batch::from_table(
            RelTable {
                cols: r.cols.to_vec(),
                rows: proj_rows(&r),
            },
            &budget,
        )
        .unwrap();
        let joined = hash::execute(
            lb,
            rb,
            hash::Operation::Join(*join_type, equi_pairs_sql.clone(), residual_on_sql.clone()),
            &budget,
        )
        .unwrap()
        .collect(&budget)
        .unwrap();
        let mut oracle_rows = if let RelPlan::ReAlias {
            input: inner_pf,
            alias,
            col_aliases,
            ..
        } = input.as_ref()
            && let RelPlan::ProjectFilterAggWindow {
                query_sql: inner_sql,
                ..
            } = inner_pf.as_ref()
        {
            let mid = eval_rel_select(joined, inner_sql, &HashMap::new(), &qos)
                .unwrap()
                .re_alias(alias, col_aliases)
                .unwrap();
            eval_rel_select(mid, &query_sql, &HashMap::new(), &qos)
                .unwrap()
                .rows
        } else {
            eval_rel_select(joined, &query_sql, &HashMap::new(), &qos)
                .unwrap()
                .rows
        };

        // Sort if query has no ORDER BY so set comparison is order-independent.
        if !sql.to_ascii_uppercase().contains("ORDER BY") {
            let cmp_row = |a: &Row, b: &Row| {
                a.iter()
                    .zip(b)
                    .map(|(x, y)| x.cmp_total(y))
                    .find(|&o| o != std::cmp::Ordering::Equal)
                    .unwrap_or(std::cmp::Ordering::Equal)
            };
            eager_rows.sort_by(cmp_row);
            oracle_rows.sort_by(cmp_row);
        }
        assert_eq!(
            eager_rows, oracle_rows,
            "EagerJoinAgg diverged from SQL oracle for: {sql}"
        );
        eager_rows
    }

    #[tokio::test]
    async fn eager_join_agg_end_to_end_parity_left_inner_multi_agg_q13_and_composite_pk() {
        let cells = vec!["c0".into(), "c1".into()];
        let open_shard = || async {
            let cfg = StorageConfig {
                object_store: ObjectStoreConfig::Memory,
                group_commit_interval_ms: 1,
                ..StorageConfig::default()
            };
            let p = PrimaryStorage::open(cfg).await.unwrap();
            let e: Arc<dyn StorageEngine> = p.clone();
            (p, e)
        };
        let (p0, e0) = open_shard().await;
        let (p1, e1) = open_shard().await;
        let shards: HashMap<String, Arc<dyn StorageEngine>> =
            HashMap::from([("c0".into(), e0), ("c1".into(), e1)]);

        let mk_tbl = |table_id: u32, name: &str, cols: Vec<ColumnDef>, pk: Vec<&str>, part_col: &str| {
            let part = PartitionSpec::new_hash(
                vec![part_col.into()],
                HashAlgo::ConsistentFmix,
                2,
                &cells,
            )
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

        let cust_sch = mk_tbl(
            501,
            "customer",
            vec![
                mk_col(1, "c_custkey", DataType::BigInt, false),
                mk_col(2, "c_name", DataType::Varchar(Some(32)), false),
                mk_col(3, "c_mktsegment", DataType::Varchar(Some(16)), false),
            ],
            vec!["c_custkey"],
            "c_custkey",
        );
        let ord_sch = mk_tbl(
            502,
            "orders",
            vec![
                mk_col(1, "o_orderkey", DataType::BigInt, false),
                mk_col(2, "o_custkey", DataType::BigInt, false),
                mk_col(3, "o_totalprice", DataType::BigInt, true),
                mk_col(4, "o_orderdate", DataType::Date, true),
                mk_col(5, "o_comment", DataType::Varchar(Some(64)), true),
            ],
            vec!["o_orderkey"],
            "o_orderkey",
        );
        let comp_l_sch = mk_tbl(
            503,
            "comp_l",
            vec![
                mk_col(1, "k1", DataType::BigInt, false),
                mk_col(2, "k2", DataType::BigInt, false),
                mk_col(3, "tag", DataType::Varchar(Some(16)), false),
            ],
            vec!["k1", "k2"],
            "k1",
        );
        let comp_r_sch = mk_tbl(
            504,
            "comp_r",
            vec![
                mk_col(1, "rid", DataType::BigInt, false),
                mk_col(2, "rk1", DataType::BigInt, false),
                mk_col(3, "rk2", DataType::BigInt, false),
                mk_col(4, "amt", DataType::BigInt, true),
            ],
            vec!["rid"],
            "rid",
        );

        let store = MemoryGlobalCatalog::new();
        let mut schemas = HashMap::new();
        for sch in [&cust_sch, &ord_sch, &comp_l_sch, &comp_r_sch] {
            schemas.insert(sch.name.clone(), sch.clone());
            store
                .upsert_table(GlobalTableMeta {
                    tenant_slug: "default".into(),
                    tenant_id: 1,
                    db_name: "default".into(),
                    db_id: 1,
                    schema: sch.clone(),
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

        let cust_rows = vec![
            vec![Datum::Int64(1), Datum::String("Alice".into()), Datum::String("AUTO".into())],
            vec![Datum::Int64(2), Datum::String("Bob".into()), Datum::String("AUTO".into())],
            vec![Datum::Int64(3), Datum::String("Carol".into()), Datum::String("TECH".into())],
            vec![Datum::Int64(4), Datum::String("Dave".into()), Datum::String("TECH".into())], // 0 orders!
            vec![Datum::Int64(5), Datum::String("Eve".into()), Datum::String("AUTO".into())],  // only special order!
        ];
        let ord_rows = vec![
            // Customer 1: 3 normal orders spanning both shards + 1 special order
            vec![Datum::Int64(101), Datum::Int64(1), Datum::Int64(100), Datum::Date(19000), Datum::String("regular".into())],
            vec![Datum::Int64(102), Datum::Int64(1), Datum::Int64(250), Datum::Date(19050), Datum::String("regular".into())],
            vec![Datum::Int64(103), Datum::Int64(1), Datum::Null, Datum::Date(19020), Datum::String("regular".into())],
            vec![Datum::Int64(104), Datum::Int64(1), Datum::Int64(999), Datum::Date(19999), Datum::String("very special requests".into())],
            // Customer 2: 2 orders whose amounts are BOTH NULL (tests COUNT(*) = 2 vs SUM = NULL!)
            vec![Datum::Int64(201), Datum::Int64(2), Datum::Null, Datum::Null, Datum::String("ok".into())],
            vec![Datum::Int64(202), Datum::Int64(2), Datum::Null, Datum::Null, Datum::String("ok".into())],
            // Customer 3: 1 normal order
            vec![Datum::Int64(301), Datum::Int64(3), Datum::Int64(75), Datum::Date(18500), Datum::String("ok".into())],
            // Customer 5: only a filtered-out special order -> 0 matches under ON NOT LIKE!
            vec![Datum::Int64(501), Datum::Int64(5), Datum::Int64(500), Datum::Date(19100), Datum::String("special requests here".into())],
            // Orphan order for nonexistent customer 999
            vec![Datum::Int64(901), Datum::Int64(999), Datum::Int64(1000), Datum::Date(19200), Datum::String("orphan".into())],
        ];
        let comp_l_rows = vec![
            vec![Datum::Int64(1), Datum::Int64(10), Datum::String("A".into())],
            vec![Datum::Int64(1), Datum::Int64(20), Datum::String("B".into())],
            vec![Datum::Int64(2), Datum::Int64(10), Datum::String("C".into())], // unmatched
        ];
        let comp_r_rows = vec![
            vec![Datum::Int64(1), Datum::Int64(1), Datum::Int64(10), Datum::Int64(40)],
            vec![Datum::Int64(2), Datum::Int64(1), Datum::Int64(10), Datum::Int64(60)],
            vec![Datum::Int64(3), Datum::Int64(1), Datum::Int64(20), Datum::Null],
        ];

        let tenant = TenantContext::default_tenant();
        let qos = QueryQos::new(&tenant, Duration::from_secs(10), Default::default());
        let load_table = |sch: &TableSchema, rows: &[Row]| {
            let sch = sch.clone();
            let rows = rows.to_vec();
            let shards = shards.clone();
            let qos = qos.clone();
            async move {
                let spec = sch.partition.as_ref().unwrap();
                let mut by_cell: HashMap<String, Vec<Row>> = HashMap::new();
                for r in rows {
                    let pid = spec.route_values(&[r[0].clone()]).unwrap();
                    let cid = spec.placement_for(pid).unwrap().cell_id.clone();
                    by_cell.entry(cid).or_default().push(r);
                }
                for (cid, crows) in by_cell {
                    let eng = &shards[&cid];
                    let mut ov = HashMap::new();
                    let (_, muts) = cell_stage_insert_rows_budgeted(
                        eng,
                        &sch,
                        1,
                        &crows,
                        false,
                        10,
                        &mut ov,
                        CellBudget::from_qos(&qos),
                    )
                    .await
                    .unwrap();
                    PercolatorStorage::new(eng.clone())
                        .commit_1pc(1, sch.table_id, 20, muts)
                        .await
                        .unwrap();
                }
            }
        };
        load_table(&cust_sch, &cust_rows).await;
        load_table(&ord_sch, &ord_rows).await;
        load_table(&comp_l_sch, &comp_l_rows).await;
        load_table(&comp_r_sch, &comp_r_rows).await;

        let all_rows = HashMap::from([
            ("customer".into(), cust_rows),
            ("orders".into(), ord_rows),
            ("comp_l".into(), comp_l_rows),
            ("comp_r".into(), comp_r_rows),
        ]);

        // 1. TPC-H Q13 exact shape
        let r_q13 = assert_eager_matches_oracle(
            &cache,
            &shards,
            &schemas,
            &all_rows,
            "SELECT c_count, COUNT(*) AS custdist FROM (\
                SELECT c_custkey, COUNT(o_orderkey) \
                FROM customer LEFT OUTER JOIN orders \
                  ON c_custkey = o_custkey AND o_comment NOT LIKE '%special%requests%' \
                GROUP BY c_custkey\
             ) AS c_orders (c_custkey, c_count) \
             GROUP BY c_count ORDER BY custdist DESC, c_count DESC",
        )
        .await;
        // Customers 4 & 5 have 0 matching orders -> (0, 2); customers 1(3), 2(2), 3(1) -> (3,1),(2,1),(1,1).
        assert_eq!(
            r_q13,
            vec![
                vec![Datum::Int64(0), Datum::Int64(2)],
                vec![Datum::Int64(3), Datum::Int64(1)],
                vec![Datum::Int64(2), Datum::Int64(1)],
                vec![Datum::Int64(1), Datum::Int64(1)],
            ]
        );

        // 2. Q13 with extra projected left columns + SUM aggregate
        assert_eager_matches_oracle(
            &cache,
            &shards,
            &schemas,
            &all_rows,
            "SELECT c_mktsegment, c_count, COUNT(*) AS custdist, SUM(c_total) AS seg_total FROM (\
                SELECT c_custkey, c_mktsegment, COUNT(o_orderkey) AS c_count, SUM(o_totalprice) AS c_total \
                FROM customer LEFT JOIN orders ON c_custkey = o_custkey AND o_comment NOT LIKE '%special%requests%' \
                GROUP BY c_custkey, c_mktsegment\
             ) AS t GROUP BY c_mktsegment, c_count ORDER BY c_mktsegment, c_count",
        )
        .await;

        // 3. LEFT JOIN with COUNT(*) + COUNT(o_orderkey) + COUNT(o_totalprice) + SUM + MIN + MAX:
        //    verifies unmatched Dave (c_custkey=4) gets COUNT(*)=1, COUNT(col)=0, SUM/MIN/MAX=NULL,
        //    while matched Bob (c_custkey=2, 2 NULL prices) gets COUNT(*)=2, COUNT(o_orderkey)=2,
        //    COUNT(o_totalprice)=0, SUM/MIN/MAX=NULL!
        let r_left_multi = assert_eager_matches_oracle(
            &cache,
            &shards,
            &schemas,
            &all_rows,
            "SELECT c.c_custkey, c.c_name, COUNT(*), COUNT(o.o_orderkey), COUNT(o.o_totalprice), SUM(o.o_totalprice), MIN(o.o_orderdate), MAX(o.o_orderdate) \
             FROM customer c LEFT JOIN orders o ON c.c_custkey = o.o_custkey AND o.o_comment NOT LIKE '%special%requests%' \
             GROUP BY c.c_custkey, c.c_name \
             ORDER BY c.c_custkey",
        )
        .await;
        assert_eq!(
            r_left_multi[1], // Bob (2 matched rows, both NULL price/date)
            vec![
                Datum::Int64(2),
                Datum::String("Bob".into()),
                Datum::Int64(2),
                Datum::Int64(2),
                Datum::Int64(0),
                Datum::Null,
                Datum::Null,
                Datum::Null,
            ]
        );
        assert_eq!(
            r_left_multi[3], // Dave (0 matched rows -> COUNT(*)=1, COUNT(col)=0, SUM/MIN/MAX=NULL)
            vec![
                Datum::Int64(4),
                Datum::String("Dave".into()),
                Datum::Int64(1),
                Datum::Int64(0),
                Datum::Int64(0),
                Datum::Null,
                Datum::Null,
                Datum::Null,
            ]
        );

        // 4. INNER JOIN eager agg: omits unmatched Dave (c_custkey=4), filters right side, HAVING + ORDER BY
        let r_inner = assert_eager_matches_oracle(
            &cache,
            &shards,
            &schemas,
            &all_rows,
            "SELECT c.c_custkey, c.c_name, COUNT(*) AS cnt, SUM(o.o_totalprice) AS total, MAX(o.o_orderdate) AS max_dt \
             FROM customer c INNER JOIN orders o ON c.c_custkey = o.o_custkey \
             WHERE o.o_totalprice >= 50 \
             GROUP BY c.c_custkey, c.c_name \
             HAVING SUM(o.o_totalprice) >= 75 \
             ORDER BY total DESC",
        )
        .await;
        assert!(
            r_inner.iter().all(|row| row[0] != Datum::Int64(4) && row[0] != Datum::Int64(2)),
            "INNER JOIN must omit unmatched / filtered-out left rows: {r_inner:?}"
        );

        // 5. LEFT JOIN with post-agg COALESCE(SUM(...), 0) + ORDER BY
        assert_eager_matches_oracle(
            &cache,
            &shards,
            &schemas,
            &all_rows,
            "SELECT c.c_custkey, COALESCE(SUM(o.o_totalprice), 0) AS total_or_zero \
             FROM customer c LEFT JOIN orders o ON c.c_custkey = o.o_custkey \
             GROUP BY c.c_custkey ORDER BY c.c_custkey",
        )
        .await;

        // 6. Composite-PK / composite-key LEFT JOIN and INNER JOIN
        assert_eager_matches_oracle(
            &cache,
            &shards,
            &schemas,
            &all_rows,
            "SELECT l.k1, l.k2, l.tag, COUNT(*), COUNT(r.rid), SUM(r.amt), MAX(r.amt) \
             FROM comp_l l LEFT JOIN comp_r r ON l.k1 = r.rk1 AND l.k2 = r.rk2 \
             GROUP BY l.k1, l.k2, l.tag",
        )
        .await;
        assert_eager_matches_oracle(
            &cache,
            &shards,
            &schemas,
            &all_rows,
            "SELECT l.k1, l.k2, COUNT(*) AS cnt, SUM(r.amt) AS total \
             FROM comp_l l INNER JOIN comp_r r ON l.k1 = r.rk1 AND l.k2 = r.rk2 \
             GROUP BY l.k1, l.k2 ORDER BY l.k1, l.k2",
        )
        .await;

        p0.graceful_shutdown().await.unwrap();
        p1.graceful_shutdown().await.unwrap();
    }

    #[test]
    fn post_select_buffer_cap_signals_clean_spill_fallback_without_leaking_memory() {
        let mut tenant = TenantContext::default_tenant();
        tenant.quota.max_query_memory_bytes = 256 << 10; // 256 KiB -> soft cap 64 KiB
        let qos = QueryQos::new(&tenant, Duration::from_secs(10), Default::default());
        let budget = Budget::new(&qos);
        {
            let mut flat_mem = budget.reserve(0).unwrap();
            assert!(try_grow_post_buffer(&mut flat_mem, 32 << 10, &qos).unwrap());
            assert!(try_grow_post_buffer(&mut flat_mem, 32 << 10, &qos).unwrap());
            // Next allocation exceeds max_query_memory_bytes / 4 -> graceful fallback (`Ok(false)`), NOT Err!
            assert!(!try_grow_post_buffer(&mut flat_mem, 1024, &qos).unwrap());
        }
        assert_eq!(qos.used_bytes(), 0, "fallback drop must release all reserved memory");
        // Also falls back cleanly when another reservation leaves insufficient remaining query budget.
        {
            let _other = budget.reserve(230 << 10).unwrap();
            let mut flat_mem = budget.reserve(0).unwrap();
            assert!(!try_grow_post_buffer(&mut flat_mem, 32 << 10, &qos).unwrap());
        }
        assert_eq!(qos.used_bytes(), 0, "all reservations released cleanly");
    }
}
