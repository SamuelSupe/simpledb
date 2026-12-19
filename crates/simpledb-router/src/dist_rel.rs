//! Router executor for recursive `RelPlan` distributed relational subplans.
//!
//! Executes every subplan under ONE shared `read_ts`, tenant-aware `QueryQos` memory/timeout
//! budget, zero-clone single-use CTE moves, and per-`(db, table, cell)` `StagedMap` overlays.
mod aggregate;
mod hash;
mod pushdown;
mod spool;
use spool::{Run,Budget};
use crate::join::Input;
use crate::dist_txn::{DistributedRuntime, StagedMap};
use crate::{int_err, sem_err};
use parking_lot::Mutex;
use simpledb_common::{Collation, DataType, DbResult, ReadPreference, Row, TenantContext};
#[cfg(feature = "managed")]
use simpledb_server::internal_dist::wire::{DistReadOp, DistRpcReq};
use simpledb_server::internal_dist::wire::DistRpcResp;
use simpledb_sql::qos::approx_row_bytes;
use simpledb_sql::rel_plan::{
    RelCol, RelPlan, RelTable,
    eval_rel_set_op, eval_rel_values_select,
};
use simpledb_sql::{DistributedPlan, ExecutionOutput, QueryQos};
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

/// Shared CTE entry tracking remaining consumers and zero-copy `Arc<Vec<Row>>` row storage.
struct SharedCte {
    cols: Vec<RelCol>,
    rows: Arc<Vec<Row>>,
    bytes: u64,
}
type CteSlot = Arc<Mutex<(usize, Option<SharedCte>)>>;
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
        let started = std::time::Instant::now();
        let qos = self.build_query_qos(slug, auth_ctx);
        let cte_env: CteEnv = HashMap::new();
        let result = self
            .exec_rel_node(slug, root, read_ts, eff_pref, tx_staged, auth_ctx, &cte_env, &qos)
            .await;
        tracing::debug!(read_ts, success = result.is_ok(), elapsed_us = started.elapsed().as_micros() as u64,
            peak_reserved_bytes = qos.peak_reserved_bytes(), exchange = ?qos.profile().exchange,
            profile = ?qos.profile().snapshot(), "distributed query finished");
        let tbl = result?;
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
                RelPlan::Leaf { plan, out_cols, .. } => {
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
                    #[cfg(feature = "managed")]
                    let reply = {
                        let base = self.directory.resolve_cell(slug).require_primary()?.url.clone();
                        let req = DistRpcReq::PartialRead(slug.into(), db, 0, 0, DistReadOp::ScanUnpartTable(table));
                        self.rpc_url(&base, &req).await?
                    };
                    #[cfg(not(feature = "managed"))]
                    let reply = self.read_unpartitioned(&db, &table, read_ts).await?;
                    match reply {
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
                    let (cols, rows_arc, bytes) = {
                        let mut g = slot.lock();
                        if g.0 <= 1 {
                            g.0 = 0;
                            let s = g.1.take().ok_or_else(|| int_err("CTE already consumed"))?;
                            (s.cols, s.rows, s.bytes)
                        } else {
                            g.0 -= 1;
                            let s = g.1.as_ref().ok_or_else(|| int_err("CTE missing"))?;
                            (s.cols.clone(), s.rows.clone(), s.bytes)
                        }
                    };
                    let rows = match Arc::try_unwrap(rows_arc) {
                        Ok(owned) => owned,
                        Err(shared) => {
                            qos.try_alloc(bytes)?;
                            (*shared).clone()
                        }
                    };
                    RelTable { cols, rows }.re_alias(&alias, &[])
                }
                RelPlan::ReAlias { input, alias, col_aliases, .. } => {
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
                        let bytes: u64 = tbl.rows.iter().map(|r| approx_row_bytes(r)).sum();
                        let shared = SharedCte { cols: tbl.cols, rows: Arc::new(tbl.rows), bytes };
                        env.insert(low, Arc::new(Mutex::new((uses, Some(shared)))));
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
                node @ (RelPlan::HashJoin { .. } | RelPlan::SemiAntiJoin { .. } | RelPlan::ProjectFilterAggWindow { .. }) => {
                    let ctx=BatchContext{rt:self,slug,ts:read_ts,pref:eff_pref,staged:tx_staged,auth:auth_ctx,env:cte_env,budget:Budget::new(qos)};
                    ctx.eval(node).await?.collect(&ctx.budget)
                }
            }
        })
    }
}

struct Batch { cols:Vec<RelCol>,run:Run }
impl Batch{
    fn empty(cols:Vec<RelCol>,b:&Budget)->DbResult<Self>{
        Ok(Self{cols,run:Run::new(b)?})
    }
    fn from_table(t:RelTable,b:&Budget)->DbResult<Self>{
        let mut batch=Self::empty(t.cols,b)?;
        for r in t.rows{batch.run.push_owned(r)?;}
        Ok(batch)
    }
    fn collect(self,_b:&Budget)->DbResult<RelTable>{
        if self.run.count>1_000_000{return Err(simpledb_common::DbError::QueryLimitExceeded("distributed relational query exceeded row limit (1000000)".into()));}
        let rows=self.run.into_vec_charged()?;
        Ok(RelTable{cols:self.cols,rows})
    }
}

struct BatchContext<'a>{
    rt:&'a Arc<DistributedRuntime>,
    slug:&'a str,
    ts:u64,
    pref:ReadPreference,
    staged:Option<&'a StagedMap>,
    auth:Option<&'a TenantContext>,
    env:&'a CteEnv,
    budget:Budget,
}

impl BatchContext<'_>{
    async fn worker(&self,work:impl FnOnce(&Budget)->DbResult<Batch>+Send+'static)->DbResult<Batch>{
        let b=self.budget.clone();
        tokio::task::spawn_blocking(move||work(&b)).await.map_err(|e|int_err(format!("relational worker failed: {e}")))?
    }
    fn eval_join(&self, left: RelPlan, right: RelPlan, op: hash::Operation)
        -> Pin<Box<dyn Future<Output = DbResult<Batch>> + Send + '_>>
    {
        Box::pin(async move {
            self.budget.qos.check_deadline()?;
            Ok(pushdown::execute_join_with_pushdown(self, left, right, op, None).await?.0)
        })
    }
    fn eval(&self,node:RelPlan)->Pin<Box<dyn Future<Output=DbResult<Batch>>+Send+'_>>{
        // Pick the recursive join future before constructing the wider
        // project/aggregate future. Each nested poll shares its caller's stack.
        match node {
            RelPlan::HashJoin { left, right, join_type, equi_pairs_sql, residual_on_sql } => {
                let op = hash::Operation::Join(join_type, equi_pairs_sql, residual_on_sql);
                return self.eval_join(*left, *right, op);
            }
            RelPlan::SemiAntiJoin { outer, inner, kind } => {
                return self.eval_join(*outer, *inner, hash::Operation::Filter(kind));
            }
            _ => {}
        }
        Box::pin(async move{
            let b=&self.budget;
            b.qos.check_deadline()?;
            match node{
                RelPlan::Leaf{plan,scan:Some(scan),out_cols:Some(cols)}=>{
                    let DistributedPlan::DistributedSelect{meta,..}=*plan else{return Err(int_err("expected a projected scan"));};
                    let (mut input,_)=Input::with_qos(self.rt,&meta,scan,self.ts,self.pref,self.staged,false,&b.qos)?;
                    let mut batch=Batch::empty(cols,b)?;
                    while let Some(rows)=input.next().await?{
                        b.qos.check_deadline()?;
                        for row in rows{batch.run.push_owned(row)?;}
                    }
                    tracing::debug!(read_ts = self.ts, table = meta.schema.table_id, rows = batch.run.count,
                        bytes = batch.run.bytes, "distributed paged input");
                    Ok(batch)
                }
                RelPlan::CteRef{cte_name,alias}=>{
                    let slot=self.env.get(&cte_name.to_ascii_lowercase()).ok_or_else(||sem_err(format!("unknown CTE '{cte_name}'")))?;
                    let (cols,rows,bytes)={
                        let mut g=slot.lock();
                        if g.0<=1{
                            g.0=0;
                            let s=g.1.take().ok_or_else(||int_err("CTE already consumed"))?;
                            (s.cols,s.rows,s.bytes)
                        }else{
                            g.0-=1;
                            let s=g.1.as_ref().ok_or_else(||int_err("CTE missing"))?;
                            (s.cols.clone(),s.rows.clone(),s.bytes)
                        }
                    };
                    let cols=RelTable{cols,rows:vec![]}.re_alias(&alias,&[])?.cols;
                    Ok(Batch{cols,run:Run::from_shared(b,rows,bytes)?})
                }
                RelPlan::ReAlias{input,alias,col_aliases,..}=>{
                    let mut t=self.eval(*input).await?;
                    t.cols=RelTable{cols:t.cols,rows:vec![]}.re_alias(&alias,&col_aliases)?.cols;
                    Ok(t)
                }
                RelPlan::ProjectFilterAggWindow{input,query_sql,scalar_subs}=>{
                    let mut values=HashMap::new();
                    for (name,sp) in scalar_subs{
                        let sub=self.eval(sp).await?;
                        if sub.cols.len()!=1{return Err(sem_err(format!("Operand should contain 1 column(s), got {}",sub.cols.len())));}
                        if sub.run.count>1{return Err(sem_err("scalar subquery returned more than 1 row"));}
                        let mut v=simpledb_common::Datum::Null;
                        sub.run.visit(|mut row|{if let Some(x)=row.pop(){v=x;}Ok(())})?;
                        values.insert(name,v);
                    }
                    let can_reduce = values.is_empty() && self.staged.is_none_or(|s| s.is_empty());
                    if can_reduce && let Some(plan) = simpledb_sql::rel_plan::physical::plan_project(&input, &query_sql) {
                        use simpledb_sql::rel_plan::physical::PhysicalProject;
                        let started = std::time::Instant::now();
                        let (strategy, batch) = match plan {
                            PhysicalProject::OuterCount(p) => ("outer_count", pushdown::outer_count::try_execute(self, &input, *p).await?),
                            PhysicalProject::Compound(p) => ("compound", pushdown::compound::try_execute(self, *p).await?),
                        };
                        tracing::debug!(read_ts = self.ts, strategy, fallback = batch.is_none(),
                            elapsed_us = started.elapsed().as_micros() as u64, "physical project");
                        if let Some(batch) = batch { return Ok(batch); }
                    }
                    if can_reduce && let Some((batch, aggregated)) =
                        pushdown::reduce::peers::try_peer_groups(self, &input, &query_sql, &values).await?
                    {
                        if aggregated { return Ok(batch); }
                        return self.worker(move|b|aggregate::project(batch,query_sql,values,b)).await;
                    }
                    let (input, output) = if can_reduce && let Some(rewrite) =
                        pushdown::reduce::rewrite(self, &input, &query_sql)
                    {
                        (Box::new(rewrite.input), rewrite.output)
                    } else { (input, None) };
                    // Stage 3a: Fuse `FusedPartialAgg` directly into `ColocatedJoin` / `BroadcastHashJoin`!
                    match *input {
                        RelPlan::HashJoin{left,right,join_type,equi_pairs_sql,residual_on_sql}=>{
                            let op=hash::Operation::Join(join_type,equi_pairs_sql,residual_on_sql);
                            let (batch,already_agg)=pushdown::execute_join_with_pushdown(self,*left,*right,op,Some((&query_sql,&values))).await?;
                            let mut result = if already_agg { batch } else {
                                self.worker(move|b|aggregate::project(batch,query_sql,values,b)).await?
                            };
                            if let Some(cols) = output { result.cols = cols; }
                            return Ok(result);
                        }
                        RelPlan::SemiAntiJoin{outer,inner,kind}=>{
                            let op=hash::Operation::Filter(kind);
                            let (batch,already_agg)=pushdown::execute_join_with_pushdown(self,*outer,*inner,op,Some((&query_sql,&values))).await?;
                            if already_agg { return Ok(batch); }
                            return self.worker(move|b|aggregate::project(batch,query_sql,values,b)).await;
                        }
                        other => {
                            // Stage 3b: O(1)-RAM `StreamingGroupAgg` on PK-prefix partitioned Leaf!
                            if let Some(batch)=pushdown::try_exec_streaming_leaf_agg(self,&other,&query_sql,&values).await? {
                                return Ok(batch);
                            }
                            let t=self.eval(other).await?;
                            self.worker(move|b|aggregate::project(t,query_sql,values,b)).await
                        }
                    }
                }
                other=>{
                    let t=self.rt.exec_rel_node(self.slug,other,self.ts,self.pref,self.staged,self.auth,self.env,&b.qos).await?;
                    Batch::from_table(t,b)
                }
            }
        })
    }
}
