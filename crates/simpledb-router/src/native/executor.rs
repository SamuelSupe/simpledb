//! Connect the distributed optimizer to the same authenticated request snapshot.
use super::store::Read;
use super::{catalog::Draft, store::frame, *};
use futures::{StreamExt, TryStreamExt, stream};
use simpledb_catalog::GlobalTableMeta;
use simpledb_common::{ColumnMeta, Datum, Privilege, TenantContext};
use simpledb_common::{ReadPreference, Row};
use simpledb_server::internal_dist::{
    bincode_decode_rpc,
    wire::{DistReadOp, DistRpcResp, TableTarget},
};
use simpledb_sql::{DistributedPlan, SqlEngine, dist_cell::join::JoinScan};
use simpledb_sql::{
    ExecutionOutput, QueryQos, QueryRequestOpts,
    engine::DistributedQuery,
    parser::{ExtendedCommand, ParsedSql},
};
use std::{
    collections::HashSet,
    sync::{OnceLock, Weak},
};
#[derive(Default)]
pub(super) struct NativeQueries(OnceLock<Weak<SqlEngine>>);
impl NativeQueries {
    pub(super) fn bind(&self, sql: &Arc<SqlEngine>) -> DbResult<()> {
        self.0
            .set(Arc::downgrade(sql))
            .map_err(|_| DbError::WriterFenced)
    }
}
tokio::task_local! {static PHYSICAL_LEAF: ();}
#[async_trait::async_trait]
impl DistributedQuery for NativeQueries {
    async fn dispatch(
        &self,
        t: &TenantContext,
        opts: &QueryRequestOpts,
        raw: &str,
        parsed: &ParsedSql,
        params: &[Datum],
        qos: QueryQos,
    ) -> DbResult<Option<ExecutionOutput>> {
        if PHYSICAL_LEAF.try_with(|_| ()).is_ok() {
            return Ok(None);
        }
        let f = frame()?;
        if let Some(spec) = &parsed.partition_clause {
            if opts.as_of_lsn.is_some() {
                return Err(DbError::ReadOnly);
            }
            *f.draft.lock() = Some(Draft {
                slug: t.tenant_slug.clone(),
                db: opts.database.clone(),
                spec: spec.clone(),
            });
            return Ok(None);
        }
        let state = match opts.as_of_lsn {
            Some(ts) => f.history(ts).await?,
            None => f.read()?,
        };
        if let Some(ExtendedCommand::ShowPartitions { database, table }) = &parsed.extended {
            let db = database.as_ref().unwrap_or(&opts.database);
            t.check_privilege(db, Some(table), Privilege::Select)?;
            let meta = state
                .cat
                .global
                .get_cached(&t.tenant_slug, db, table)
                .ok_or_else(|| DbError::TableNotFound(table.clone()))?;
            let p = meta
                .schema
                .partition
                .as_ref()
                .ok_or(DbError::WriterFenced)?;
            let mut out = ExecutionOutput::empty_ok(state.snap.ts);
            out.columns = [
                ("partition_id", "INT"),
                ("partition_name", "VARCHAR"),
                ("cell_id", "VARCHAR"),
                ("state", "VARCHAR"),
                ("epoch", "BIGINT"),
            ]
            .into_iter()
            .map(|(name, data_type)| ColumnMeta {
                name: name.into(),
                data_type: data_type.into(),
            })
            .collect();
            out.rows = p
                .placements
                .iter()
                .map(|r| {
                    vec![
                        Datum::Int64(r.partition_id.into()),
                        Datum::String(r.name.clone()),
                        Datum::String(r.cell_id.clone()),
                        Datum::String(format!("{:?}", r.state)),
                        Datum::Int64(p.epoch as i64),
                    ]
                })
                .collect();
            return Ok(Some(out));
        }
        let [sqlparser::ast::Statement::Query(query)] = parsed.statements.as_slice() else {
            return Ok(None);
        };
        if state.cat.global.is_empty_fast() {
            return Ok(None);
        }
        let context = (&*t.tenant_slug, &*opts.database, state.cat.global.as_ref());
        let Some(mut plan) =
            simpledb_sql::plan_distributed_sql(context.0, context.1, raw, params, context.2)?
        else {
            return Ok(None);
        };
        if matches!(plan, DistributedPlan::DistributedJoin { .. }) && params.is_empty() {
            plan = simpledb_sql::rel_plan::plan_relational_query(context, query)?;
        }
        if !matches!(
            plan,
            DistributedPlan::Relational { .. } | DistributedPlan::TwoStageAgg { .. }
        ) {
            return Ok(None);
        }
        for (db, name) in plan.referenced_tables() {
            t.check_privilege(&db, Some(&name), Privilege::Select)?;
        }
        let sql = self
            .0
            .get()
            .and_then(Weak::upgrade)
            .ok_or(DbError::WriterFenced)?;
        let ts = state.snap.ts;
        let rt = Arc::new(DistributedRuntime {
            sql,
            tenant: t.clone(),
            state,
            qos,
        });
        let result = match plan {
            DistributedPlan::Relational { root, .. } => {
                rt.execute_relational_plan(
                    &t.tenant_slug,
                    *root,
                    ts,
                    ReadPreference::Primary,
                    None,
                    Some(t),
                )
                .await?
            }
            other => {
                rt.execute_read_plan(
                    &t.tenant_slug,
                    other,
                    ts,
                    ReadPreference::Primary,
                    None,
                    Some(t),
                )
                .await?
            }
        };
        Ok(Some(result))
    }
}

pub(crate) struct DistributedRuntime {
    sql: Arc<SqlEngine>,
    tenant: TenantContext,
    state: Arc<Read>,
    qos: QueryQos,
}
/// Explicit transactions use the engine's own transactional overlay. The
/// read-only relational fanout cannot be constructed with staged mutations.
pub(crate) enum StagedMap {}
impl StagedMap {
    pub(crate) fn is_empty(&self) -> bool {
        match *self {}
    }
}
pub(crate) fn meta_target(m: &GlobalTableMeta) -> TableTarget {
    TableTarget {
        tenant: m.tenant_slug.clone(),
        db: m.db_name.clone(),
        table: m.schema.name.clone(),
        stamp: Some((
            m.schema.table_id,
            m.schema.schema_version,
            m.partition_epoch,
        )),
    }
}
impl DistributedRuntime {
    pub(crate) fn collect_overlay(
        v: &StagedMap,
        _db: &str,
        _table: &str,
        _cid: &str,
    ) -> Vec<simpledb_storage::PercolatorMutation> {
        match *v {}
    }
    pub(crate) fn build_query_qos(&self, _slug: &str, _t: Option<&TenantContext>) -> QueryQos {
        self.qos.clone()
    }
    async fn physical(
        &self,
        db: &str,
        sql: &str,
        params: &[Datum],
        ts: u64,
    ) -> DbResult<ExecutionOutput> {
        if self.state.snap.ts != ts {
            return Err(DbError::WriterFenced);
        }
        let opts = QueryRequestOpts {
            database: db.into(),
            as_of_lsn: Some(ts),
            require_read_only: true,
            ..Default::default()
        };
        PHYSICAL_LEAF
            .scope(
                (),
                Box::pin(self.sql.execute(&self.tenant, opts, sql, params)),
            )
            .await
    }
    pub(crate) async fn read_unpartitioned(
        &self,
        db: &str,
        table: &str,
        ts: u64,
    ) -> DbResult<DistRpcResp> {
        let schema = self
            .sql
            .catalog()
            .get_table_arc_at(self.tenant.tenant_id, db, table, None, Some(ts))
            .await?
            .ok_or_else(|| DbError::TableNotFound(table.into()))?;
        let quoted = format!("SELECT * FROM `{}`", table.replace('`', "``"));
        let out = self.physical(db, &quoted, &[], ts).await?;
        Ok(DistRpcResp::UnpartTable(
            (*schema).clone(),
            out.columns,
            out.rows,
        ))
    }
    pub(crate) async fn partial_read_retry(
        &self,
        primary: &GlobalTableMeta,
        secondary: Option<&GlobalTableMeta>,
        cid: &str,
        ts: u64,
        _pref: ReadPreference,
        op: Arc<DistReadOp>,
    ) -> DbResult<DistRpcResp> {
        if self.state.snap.ts != ts
            || primary.tenant_id != self.tenant.tenant_id
            || secondary.is_some_and(|s| s.tenant_id != primary.tenant_id)
        {
            return Err(DbError::WriterFenced);
        }
        let id = self.state.cell_id(cid)?;
        let shard = self.state.shard(id).await?;
        let context =
            serde_json::to_vec(&(&self.tenant, &primary.schema, secondary.map(|s| &s.schema)))
                .map_err(crate::int_err)?;
        let request = bincode::serialize(&*op).map_err(crate::int_err)?;
        if context.len() + request.len() > 32 << 20 {
            return Err(simpledb_sql::cell_task::paged_join_refusal());
        }
        let read = DataRead::Compute {
            access: shard.access.clone(),
            context: context.into(),
            request: request.into(),
        };
        let DataReply::Computed(raw) = self.state.cluster.read_group(id, read).await? else {
            return Err(DbError::WriterFenced);
        };
        bincode_decode_rpc(&raw)
    }
    pub(crate) async fn execute_read_plan(
        &self,
        _slug: &str,
        p: DistributedPlan,
        ts: u64,
        pref: ReadPreference,
        _staged: Option<&StagedMap>,
        _tenant: Option<&TenantContext>,
    ) -> DbResult<ExecutionOutput> {
        match p {
            DistributedPlan::DistributedSelect {
                meta, sql, params, ..
            }
            | DistributedPlan::DistributedWindow {
                meta, sql, params, ..
            } => self.physical(&meta.db_name, &sql, &params, ts).await,
            DistributedPlan::TwoStageAgg {
                meta,
                targets,
                partial_plan,
            } => {
                let mut merged = simpledb_sql::partial_agg::PartialAggMerger::new(
                    &partial_plan,
                    Some(&meta.schema),
                )?;
                let mut seen = HashSet::new();
                let op = Arc::new(DistReadOp::PartialAgg(
                    meta_target(&meta),
                    partial_plan.clone(),
                    vec![],
                ));
                let mut results = stream::iter(
                    targets
                        .into_iter()
                        .filter_map(|p| seen.insert(p.cell_id.clone()).then_some(p.cell_id)),
                )
                .map(|cid| {
                    let op = op.clone();
                    let m = meta.clone();
                    async move { self.partial_read_retry(&m, None, &cid, ts, pref, op).await }
                })
                .buffer_unordered(8);
                while let Some(reply) = results.try_next().await? {
                    self.qos.check_deadline()?;
                    let DistRpcResp::PartialAgg(batch) = reply else {
                        return Err(DbError::WriterFenced);
                    };
                    merged.push_batch(batch)?;
                }
                merged.finish(ts)
            }
            _ => Err(DbError::Unsupported("unsupported distributed leaf".into())),
        }
    }
}

/// Filter and project pages where the certified table view lives. The
/// exchange holds both page slots and query-scoped byte credits.
pub(crate) struct Input {
    rx: tokio::sync::mpsc::Receiver<DbResult<crate::join::exchange::Page>>,
    driver: Option<tokio::task::JoinHandle<DbResult<()>>>,
}
impl Drop for Input {
    fn drop(&mut self) {
        if let Some(driver) = self.driver.take() {
            driver.abort();
        }
    }
}

impl Input {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn with_qos(
        rt: &Arc<DistributedRuntime>,
        meta: &GlobalTableMeta,
        scan: JoinScan,
        ts: u64,
        pref: ReadPreference,
        _staged: Option<&StagedMap>,
        sequential: bool,
        qos: &QueryQos,
    ) -> DbResult<(Self, bool)> {
        if ts != rt.state.snap.ts || rt.tenant.tenant_id != meta.tenant_id {
            return Err(DbError::WriterFenced);
        }
        let positions = simpledb_sql::dist_plan::prune_placements_for_filters(
            &meta.schema,
            scan.alias(),
            scan.filters(),
        )?;
        let mut seen = HashSet::new();
        let mut cells = Vec::new();
        let mut ordered = true;
        for p in positions {
            let group = rt.state.cell_id(&p.cell_id)?;
            if seen.insert(group) {
                cells.push((group, p.cell_id));
            } else if cells.last().is_none_or(|(prior, _)| *prior != group) {
                ordered = false;
            }
        }
        tracing::debug!(target:"simpledb::native_scan",table_id=meta.schema.table_id,groups=cells.len(),"projected join");
        let parallelism = if sequential && ordered {
            1
        } else {
            cells.len().clamp(1, 8)
        };
        let (tx, rx) = crate::join::exchange::Producer::channel(qos);
        let (rt, meta) = (rt.clone(), meta.clone());
        let driver = tokio::spawn(async move {
            // A local hot-cache scan can finish a page without yielding.
            // Schedule independent replicas, keeping a shared credit window
            // and aborting every child if the consumer or a sibling fails.
            let mut workers = tokio::task::JoinSet::new();
            for (id, cid) in cells {
                if workers.len() == parallelism {
                    workers
                        .join_next()
                        .await
                        .expect("nonempty scan set")
                        .map_err(crate::int_err)??;
                }
                if tx.is_closed() {
                    break;
                }
                let (rt, meta, scan, tx) = (rt.clone(), meta.clone(), scan.clone(), tx.clone());
                workers.spawn(async move {
                    let meta = &meta;
                    let shard = rt.state.shard(id).await?;
                    let compiled = scan.compile(&meta.schema)?;
                    let mut after = None;
                    while !tx.is_closed() {
                        tx.qos.check_deadline()?;
                        let (rows, next) = if let Some(view) = &shard.view {
                            compiled
                                .direct_page(
                                    view.as_ref(),
                                    &meta.schema,
                                    meta.tenant_id,
                                    ts.min(view.limit()),
                                    after.as_ref(),
                                    simpledb_sql::dist_cell::CellBudget::from_qos(&tx.qos),
                                )
                                .await?
                        } else {
                            let op = DistReadOp::JoinPage(
                                meta_target(meta),
                                after.clone(),
                                scan.clone(),
                            );
                            let DistRpcResp::RowPage(rows, next) = rt
                                .partial_read_retry(meta, None, &cid, ts, pref, Arc::new(op))
                                .await?
                            else {
                                return Err(DbError::WriterFenced);
                            };
                            (rows, next)
                        };
                        if !rows.is_empty() && !tx.push(rows).await? {
                            return Ok(());
                        }
                        let Some(cursor) = next else {
                            break;
                        };
                        if after.as_ref().is_some_and(|prev| prev >= &cursor) {
                            return Err(crate::cor_err("non-advancing native join cursor"));
                        }
                        after = Some(cursor);
                    }
                    Ok::<_, DbError>(())
                });
            }
            while let Some(done) = workers.join_next().await {
                done.map_err(crate::int_err)??;
            }
            Ok(())
        });
        Ok((
            Self {
                rx,
                driver: Some(driver),
            },
            ordered,
        ))
    }
    pub(crate) async fn next(&mut self) -> DbResult<Option<Vec<Row>>> {
        if let Some(page) = self.rx.recv().await {
            return Ok(Some(page?.rows));
        }
        // A task failure must not be mistaken for end of input.
        if let Some(driver) = self.driver.take() {
            driver.await.map_err(crate::int_err)??;
        }
        Ok(None)
    }
}
