//! Router executor for recursive `RelPlan` distributed relational subplans.
//!
//! Executes every subplan under ONE shared `read_ts`, tenant-aware `QueryQos` memory/timeout
//! budget, zero-clone single-use CTE moves, and per-`(db, table, cell)` `StagedMap` overlays.
use crate::dist_txn::{DistributedRuntime, StagedMap};
use crate::{int_err, sem_err};
use parking_lot::Mutex;
use simpledb_common::{Collation, DataType, DbResult, ReadPreference, TenantContext};
use simpledb_server::internal_dist::wire::{DistReadOp, DistRpcReq, DistRpcResp};
use simpledb_sql::qos::approx_row_bytes;
use simpledb_sql::rel_plan::{
    RelCol, RelPlan, RelTable, eval_rel_hash_join, eval_rel_select, eval_rel_semi_anti,
    eval_rel_set_op, eval_rel_values_select,
};
use simpledb_sql::{DistributedPlan, ExecutionOutput, QueryQos};
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

/// Shared CTE entry tracking remaining consumers so the final consumer moves `RelTable`
/// with zero deep cloning (PERF-3).
type CteSlot = Arc<Mutex<(usize, Option<RelTable>)>>;
type CteEnv = HashMap<String, CteSlot>;

impl DistributedRuntime {
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn execute_relational_plan(
        self: &Arc<Self>,
        slug: &str,
        root: RelPlan,
        read_ts: u64,
        eff_pref: ReadPreference,
        tx_staged: Option<&StagedMap>,
        auth_ctx: Option<&TenantContext>,
    ) -> DbResult<ExecutionOutput> {
        let qos = self.build_query_qos(slug, auth_ctx);
        let cte_env: CteEnv = HashMap::new();
        let tbl = self
            .exec_rel_node(slug, root, read_ts, eff_pref, tx_staged, auth_ctx, &cte_env, &qos)
            .await?;
        let cols = tbl.col_metas();
        Ok(ExecutionOutput { columns: cols, rows: tbl.rows, ..ExecutionOutput::empty_ok(read_ts) })
    }

    #[allow(clippy::too_many_arguments)]
    fn exec_rel_node<'a>(
        self: &'a Arc<Self>,
        slug: &'a str,
        node: RelPlan,
        read_ts: u64,
        eff_pref: ReadPreference,
        tx_staged: Option<&'a StagedMap>,
        auth_ctx: Option<&'a TenantContext>,
        cte_env: &'a CteEnv,
        qos: &'a QueryQos,
    ) -> Pin<Box<dyn Future<Output = DbResult<RelTable>> + Send + 'a>> {
        Box::pin(async move {
            qos.check_deadline()?;
            match node {
                RelPlan::Leaf { plan, out_cols } => {
                    let meta_ref = match plan.as_ref() {
                        DistributedPlan::DistributedSelect { meta, .. }
                        | DistributedPlan::DistributedWindow { meta, .. }
                        | DistributedPlan::TwoStageAgg { meta, .. } => Some(meta.clone()),
                        _ => None,
                    };
                    let out = self
                        .execute_read_plan(slug, *plan, read_ts, eff_pref, tx_staged, auth_ctx)
                        .await?;
                    // BUG-T11: Charge materialized leaf rows against tenant QueryQos memory budget.
                    for r in &out.rows { qos.try_alloc(approx_row_bytes(r))?; }
                    Ok(RelTable::from_exec_output(out.columns, out.rows, meta_ref.as_deref(), out_cols.as_deref()))
                }
                RelPlan::UnpartTable { db, table, alias } => {
                    let base = self.directory.resolve_cell(slug).require_primary()?.url.clone();
                    let req = DistRpcReq::PartialRead(slug.into(), db, 0, 0, DistReadOp::ScanUnpartTable(table));
                    match self.rpc_url(&base, &req).await? {
                        DistRpcResp::UnpartTable(sch, cols, rows) => {
                            for r in &rows { qos.try_alloc(approx_row_bytes(r))?; }
                            let rel_cols = cols.into_iter().map(|cm| {
                                let (dt, coll) = sch.column_index(&cm.name)
                                    .map(|ci| (sch.columns[ci].data_type.clone(), sch.columns[ci].collation))
                                    .unwrap_or((DataType::Text, Collation::Utf8mb4Bin));
                                RelCol { alias: Some(alias.clone()), name: cm.name, data_type: dt, collation: coll }
                            }).collect();
                            Ok(RelTable { cols: rel_cols, rows })
                        }
                        DistRpcResp::Rows(cols, rows) => {
                            for r in &rows { qos.try_alloc(approx_row_bytes(r))?; }
                            RelTable::from_exec_output(cols, rows, None, None).re_alias(&alias, &[])
                        }
                        _ => Err(int_err("expected UnpartTable from ScanUnpartTable")),
                    }
                }
                RelPlan::ValuesSelect { sql } => eval_rel_values_select(&sql, qos),
                RelPlan::CteRef { cte_name, alias } => {
                    let slot = cte_env
                        .get(&cte_name.to_ascii_lowercase())
                        .ok_or_else(|| sem_err(format!("unknown CTE '{cte_name}'")))?;
                    let (tbl, cloned) = {
                        let mut g = slot.lock();
                        if g.0 <= 1 {
                            g.0 = 0;
                            (g.1.take().ok_or_else(|| int_err("CTE already consumed"))?, false)
                        } else {
                            g.0 -= 1;
                            (g.1.as_ref().ok_or_else(|| int_err("CTE missing"))?.clone(), true)
                        }
                    };
                    if cloned {
                        for r in &tbl.rows { qos.try_alloc(approx_row_bytes(r))?; }
                    }
                    tbl.re_alias(&alias, &[])
                }
                RelPlan::ReAlias { input, alias, col_aliases } => {
                    self.exec_rel_node(slug, *input, read_ts, eff_pref, tx_staged, auth_ctx, cte_env, qos)
                        .await?
                        .re_alias(&alias, &col_aliases)
                }
                RelPlan::WithCte { ctes, body } => {
                    let mut ref_counts: HashMap<String, usize> = HashMap::new();
                    body.count_cte_refs(&mut ref_counts);
                    for (_, _, p) in &ctes { p.count_cte_refs(&mut ref_counts); }
                    let mut env = cte_env.clone();
                    for (name, col_aliases, cte_plan) in ctes {
                        let low = name.to_ascii_lowercase();
                        let mut tbl = self
                            .exec_rel_node(slug, cte_plan, read_ts, eff_pref, tx_staged, auth_ctx, &env, qos)
                            .await?;
                        if !col_aliases.is_empty() { tbl = tbl.re_alias(&name, &col_aliases)?; }
                        let uses = ref_counts.get(&low).copied().unwrap_or(1).max(1);
                        env.insert(low, Arc::new(Mutex::new((uses, Some(tbl)))));
                    }
                    self.exec_rel_node(slug, *body, read_ts, eff_pref, tx_staged, auth_ctx, &env, qos).await
                }
                RelPlan::SetOp { op, left, right, order_by_sql, limit, offset } => {
                    let (lt, rt) = tokio::try_join!(
                        self.exec_rel_node(slug, *left, read_ts, eff_pref, tx_staged, auth_ctx, cte_env, qos),
                        self.exec_rel_node(slug, *right, read_ts, eff_pref, tx_staged, auth_ctx, cte_env, qos),
                    )?;
                    eval_rel_set_op(op, lt, rt, &order_by_sql, limit, offset, qos)
                }
                RelPlan::HashJoin { left, right, join_type, equi_pairs_sql, residual_on_sql } => {
                    let (lt, rt) = tokio::try_join!(
                        self.exec_rel_node(slug, *left, read_ts, eff_pref, tx_staged, auth_ctx, cte_env, qos),
                        self.exec_rel_node(slug, *right, read_ts, eff_pref, tx_staged, auth_ctx, cte_env, qos),
                    )?;
                    eval_rel_hash_join(lt, rt, join_type, &equi_pairs_sql, residual_on_sql.as_deref(), qos)
                }
                RelPlan::SemiAntiJoin { outer, inner, kind } => {
                    let (ot, it) = tokio::try_join!(
                        self.exec_rel_node(slug, *outer, read_ts, eff_pref, tx_staged, auth_ctx, cte_env, qos),
                        self.exec_rel_node(slug, *inner, read_ts, eff_pref, tx_staged, auth_ctx, cte_env, qos),
                    )?;
                    eval_rel_semi_anti(ot, it, &kind, qos)
                }
                RelPlan::ProjectFilterAggWindow { input, query_sql, scalar_subs } => {
                    let tbl = self
                        .exec_rel_node(slug, *input, read_ts, eff_pref, tx_staged, auth_ctx, cte_env, qos)
                        .await?;
                    let mut scalar_vals = HashMap::with_capacity(scalar_subs.len());
                    for (tag, sp) in scalar_subs {
                        let stbl = self
                            .exec_rel_node(slug, sp, read_ts, eff_pref, tx_staged, auth_ctx, cte_env, qos)
                            .await?;
                        if stbl.cols.len() != 1 {
                            return Err(sem_err(format!("Operand should contain 1 column(s), got {}", stbl.cols.len())));
                        }
                        if stbl.rows.len() > 1 {
                            return Err(sem_err("scalar subquery returned more than 1 row"));
                        }
                        let val = stbl.rows.into_iter().next().and_then(|mut r| r.drain(..).next()).unwrap_or(simpledb_common::Datum::Null);
                        scalar_vals.insert(tag, val);
                    }
                    eval_rel_select(tbl, &query_sql, &scalar_vals, qos)
                }
            }
        })
    }
}
