//! Router executor for recursive `RelPlan` distributed relational subplans.
//!
//! Executes every subplan under ONE shared `read_ts`, ONE `QueryQos` memory/timeout budget,
//! and per-`(db, table, cell)` `StagedMap` transaction overlays (zero sub-HTTP requests).
use crate::dist_txn::{DistributedRuntime, StagedMap};
use crate::{int_err, sem_err};
use simpledb_common::{DbResult, ReadPreference, TenantContext};
use simpledb_server::internal_dist::wire::{DistReadOp, DistRpcReq, DistRpcResp};
use simpledb_sql::rel_plan::{
    RelCol, RelPlan, RelTable, eval_rel_hash_join, eval_rel_select, eval_rel_semi_anti,
    eval_rel_set_op, eval_rel_values_select,
};
use simpledb_sql::{DistributedPlan, ExecutionOutput, QueryQos};
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, atomic::AtomicU64};
use std::time::Duration;

impl DistributedRuntime {
    pub(crate) async fn execute_relational_plan(
        self: &Arc<Self>,
        slug: &str,
        root: RelPlan,
        read_ts: u64,
        eff_pref: ReadPreference,
        tx_staged: Option<&StagedMap>,
    ) -> DbResult<ExecutionOutput> {
        let tc = TenantContext::default_tenant();
        let tmem = Arc::new(AtomicU64::new(0));
        let qos = QueryQos::new(&tc, Duration::from_secs(60), tmem);
        let cte_env: HashMap<String, Arc<RelTable>> = HashMap::new();
        let tbl = self
            .exec_rel_node(slug, root, read_ts, eff_pref, tx_staged, &cte_env, &qos)
            .await?;
        let cols = tbl.col_metas();
        Ok(ExecutionOutput {
            columns: cols,
            rows: tbl.rows,
            ..ExecutionOutput::empty_ok(read_ts)
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn exec_rel_node<'a>(
        self: &'a Arc<Self>,
        slug: &'a str,
        node: RelPlan,
        read_ts: u64,
        eff_pref: ReadPreference,
        tx_staged: Option<&'a StagedMap>,
        cte_env: &'a HashMap<String, Arc<RelTable>>,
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
                        .execute_read_plan(slug, *plan, read_ts, eff_pref, tx_staged)
                        .await?;
                    Ok(RelTable::from_exec_output(
                        out.columns,
                        out.rows,
                        meta_ref.as_deref(),
                        out_cols.as_deref(),
                    ))
                }
                RelPlan::UnpartTable { db, table, alias } => {
                    let base = self.directory.resolve_cell(slug).primary().url.clone();
                    let req = DistRpcReq::PartialRead(
                        slug.into(),
                        db,
                        0,
                        0,
                        DistReadOp::ScanUnpartTable(table),
                    );
                    match self.rpc_url(&base, &req).await? {
                        DistRpcResp::UnpartTable(sch, cols, rows) => {
                            let rel_cols: Vec<RelCol> = cols
                                .into_iter()
                                .map(|cm| {
                                    if let Some(ci) = sch.column_index(&cm.name) {
                                        let c = &sch.columns[ci];
                                        RelCol {
                                            alias: Some(alias.clone()),
                                            name: cm.name,
                                            data_type: c.data_type.clone(),
                                            collation: c.collation,
                                        }
                                    } else {
                                        RelCol {
                                            alias: Some(alias.clone()),
                                            name: cm.name,
                                            data_type: simpledb_common::DataType::Text,
                                            collation: simpledb_common::Collation::Utf8mb4Bin,
                                        }
                                    }
                                })
                                .collect();
                            for r in &rows {
                                qos.try_alloc(simpledb_sql::qos::approx_row_bytes(r))?;
                            }
                            Ok(RelTable { cols: rel_cols, rows })
                        }
                        DistRpcResp::Rows(cols, rows) => {
                            let mut t = RelTable::from_exec_output(cols, rows, None, None);
                            t = t.re_alias(&alias, &[])?;
                            Ok(t)
                        }
                        _ => Err(int_err("expected UnpartTable from ScanUnpartTable")),
                    }
                }
                RelPlan::ValuesSelect { sql } => eval_rel_values_select(&sql, qos),
                RelPlan::CteRef { cte_name, alias } => {
                    let low = cte_name.to_ascii_lowercase();
                    let tbl = cte_env
                        .get(&low)
                        .ok_or_else(|| sem_err(format!("unknown CTE '{cte_name}'")))?;
                    let cloned = (**tbl).clone();
                    cloned.re_alias(&alias, &[])
                }
                RelPlan::ReAlias { input, alias, col_aliases } => {
                    let tbl = self
                        .exec_rel_node(slug, *input, read_ts, eff_pref, tx_staged, cte_env, qos)
                        .await?;
                    tbl.re_alias(&alias, &col_aliases)
                }
                RelPlan::WithCte { ctes, body } => {
                    let mut env = cte_env.clone();
                    for (name, col_aliases, cte_plan) in ctes {
                        let mut tbl = self
                            .exec_rel_node(slug, cte_plan, read_ts, eff_pref, tx_staged, &env, qos)
                            .await?;
                        if !col_aliases.is_empty() {
                            tbl = tbl.re_alias(&name, &col_aliases)?;
                        }
                        env.insert(name.to_ascii_lowercase(), Arc::new(tbl));
                    }
                    self.exec_rel_node(slug, *body, read_ts, eff_pref, tx_staged, &env, qos)
                        .await
                }
                RelPlan::SetOp { op, left, right, order_by_sql, limit, offset } => {
                    let (lt, rt) = tokio::try_join!(
                        self.exec_rel_node(slug, *left, read_ts, eff_pref, tx_staged, cte_env, qos),
                        self.exec_rel_node(slug, *right, read_ts, eff_pref, tx_staged, cte_env, qos),
                    )?;
                    eval_rel_set_op(op, lt, rt, &order_by_sql, limit, offset, qos)
                }
                RelPlan::HashJoin { left, right, join_type, equi_pairs_sql, residual_on_sql } => {
                    let (lt, rt) = tokio::try_join!(
                        self.exec_rel_node(slug, *left, read_ts, eff_pref, tx_staged, cte_env, qos),
                        self.exec_rel_node(slug, *right, read_ts, eff_pref, tx_staged, cte_env, qos),
                    )?;
                    eval_rel_hash_join(lt, rt, join_type, &equi_pairs_sql, residual_on_sql.as_deref(), qos)
                }
                RelPlan::SemiAntiJoin { outer, inner, kind } => {
                    let (ot, it) = tokio::try_join!(
                        self.exec_rel_node(slug, *outer, read_ts, eff_pref, tx_staged, cte_env, qos),
                        self.exec_rel_node(slug, *inner, read_ts, eff_pref, tx_staged, cte_env, qos),
                    )?;
                    eval_rel_semi_anti(ot, it, &kind, qos)
                }
                RelPlan::ProjectFilterAggWindow { input, query_sql } => {
                    let tbl = self
                        .exec_rel_node(slug, *input, read_ts, eff_pref, tx_staged, cte_env, qos)
                        .await?;
                    eval_rel_select(tbl, &query_sql, qos)
                }
            }
        })
    }
}
