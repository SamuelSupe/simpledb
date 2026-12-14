//! Unified binary (`bincode`) distributed RPC endpoint (`POST /internal/dist/rpc`) for SimpleDB v2.0.

use crate::protocol::{HDR_TENANT, extract_bearer_token, header_str};
use crate::server::{AppState, NodeRuntime};
use axum::Router;
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use bincode::Options as _;
use serde::{Deserialize, Serialize};
use simpledb_catalog::{PartitionSpec, TableSchema};
use simpledb_common::{
    ColumnMeta, Datum, DbError, DbResult, Durability, IsolationLevel, Lsn, NodeRole, Row, TableId,
    TenantContext, TenantId, const_time_eq, now_unix_ms,
};
use simpledb_sql::dist_cell::{
    cell_execute_colocated_join, cell_execute_select_with_overlay,
    cell_stage_dml_with_overlay_and_deltas, cell_stage_insert_rows_with_overlay,
    scan_all_partition_rows,
};
use simpledb_sql::{
    PartialAggBatch, PartialAggPlan, QueryRequestOpts, execute_partial_agg_on_cell,
};
use simpledb_storage::{
    MutationKind, PercolatorMutation, PercolatorStorage, PrewriteRequest, SecondaryLockCheck,
    SplitDeltaBatch, SplitSnapshotDescriptor, TxnStatusResult,
};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

pub const INTERNAL_HDR_TOKEN: &str = "x-db-internal-token";
pub const INTERNAL_DIST_RPC_PATH: &str = "/internal/dist/rpc";
pub const MAX_DIST_RPC_BYTES: u64 = 64 * 1024 * 1024;

/// SEC-V20-4: Wire-compatible bounded bincode decoder rejecting crafted length-prefix OOM bombs.
pub fn bincode_decode_rpc<T: serde::de::DeserializeOwned>(raw: &[u8]) -> DbResult<T> {
    bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .allow_trailing_bytes()
        .with_limit(MAX_DIST_RPC_BYTES)
        .deserialize(raw)
        .map_err(|e| DbError::SyntaxError(format!("bincode: {e}")))
}

pub mod wire {
    use super::*;

    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct TableTarget {
        pub tenant: String,
        pub db: String,
        pub table: String,
    }
    impl TableTarget {
        pub fn new(t: impl Into<String>, d: impl Into<String>, tbl: impl Into<String>) -> Self {
            Self {
                tenant: t.into(),
                db: d.into(),
                table: tbl.into(),
            }
        }
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub enum DistWriteOp {
        SqlStatements(Vec<(String, Vec<Datum>)>),
        InsertRows { rows: Vec<Row>, ignore: bool },
        RawMutations(Vec<PercolatorMutation>),
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub enum DistReadOp {
        PartialAgg(String, PartialAggPlan),
        Select(
            String,
            String,
            Vec<Datum>,
            #[serde(default)] Vec<PercolatorMutation>,
        ),
        ColocatedJoin(String, String, String, Vec<Datum>),
        ScanAllRows(String),
        ScanUnpartTable(String),
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct ExecPrewriteReq {
        pub target: TableTarget,
        pub expected_epoch: u64,
        pub start_ts: u64,
        pub primary_key: bytes::Bytes,
        pub primary_partition: u32,
        pub ttl_ms: u32,
        pub use_async_commit: bool,
        pub secondaries: Vec<(u32, bytes::Bytes)>,
        pub min_commit_ts: u64,
        pub is_1pc: bool,
        pub op: DistWriteOp,
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub enum DistRpcReq {
        AuthenticateTenant(String, Option<String>),
        CreatePartitionedTable(TableTarget, String, TableId, PartitionSpec, Option<String>),
        SyncSchema(String, String, TableSchema),
        DropTable(TableTarget, bool),
        SafeTs(u64, u64, Lsn),
        Stage(TableTarget, u64, DistWriteOp, Vec<PercolatorMutation>),
        ExecPrewrite(ExecPrewriteReq),
        Commit2pc(TableTarget, u64, u64, Vec<bytes::Bytes>, bool),
        Rollback2pc(TableTarget, u64, Vec<bytes::Bytes>),
        CheckTxnStatus(TableTarget, bytes::Bytes, u64, u64, bool),
        CheckSecondaries(TableTarget, u64, Vec<bytes::Bytes>),
        ResolveLock(TableTarget, u64, u64, Vec<bytes::Bytes>),
        PartialRead(String, String, u64, u64, DistReadOp),
        SplitExportSnap(
            String,
            TableTarget,
            Option<bytes::Bytes>,
            Option<bytes::Bytes>,
        ),
        SplitInstallSnap(SplitSnapshotDescriptor),
        SplitExportDelta(
            String,
            TableTarget,
            Lsn,
            Option<bytes::Bytes>,
            Option<bytes::Bytes>,
        ),
        SplitApplyDelta(SplitDeltaBatch),
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub enum DistRpcResp {
        Ok(Lsn, Lsn),
        Authenticated(TenantContext),
        Created(TenantId, u32, TableSchema),
        Staged(
            Vec<u64>,
            Vec<PercolatorMutation>,
            Vec<(Option<Row>, Option<Row>)>,
        ),
        Prewritten(u64, Option<u64>, Vec<u64>, Vec<bytes::Bytes>),
        TxnStatus(TxnStatusResult),
        SecondaryCheck(SecondaryLockCheck),
        Resolved(usize),
        PartialAgg(PartialAggBatch),
        Rows(Vec<ColumnMeta>, Vec<Row>),
        SplitSnap(SplitSnapshotDescriptor),
        SplitDelta(SplitDeltaBatch),
    }
}

use wire::*;

fn req_primary(st: &AppState, rt: &NodeRuntime) -> DbResult<()> {
    if rt.role != NodeRole::Primary {
        return Err(DbError::ReadOnly);
    }
    if st.is_primary_fenced(rt) {
        return Err(DbError::ServerBusy("primary fenced — retry".into()));
    }
    Ok(())
}

async fn resolve_tenant(rt: &NodeRuntime, slug: &str) -> DbResult<TenantContext> {
    if let Ok(ctx) = rt.sql.tenants().authenticate(slug, None, false).await {
        return Ok(ctx);
    }
    if slug.eq_ignore_ascii_case(simpledb_common::DEFAULT_TENANT_SLUG) {
        return Ok(TenantContext::default_tenant());
    }
    Err(DbError::TenantNotFound(slug.into()))
}

async fn resolve_tbl(
    rt: &NodeRuntime,
    t: &TableTarget,
) -> DbResult<(TenantContext, Arc<TableSchema>)> {
    let ten = resolve_tenant(rt, &t.tenant).await?;
    let sch = rt
        .sql
        .catalog()
        .get_table_arc_at(ten.tenant_id, &t.db, &t.table, None, None)
        .await?
        .ok_or_else(|| DbError::TableNotFound(t.table.clone()))?;
    Ok((ten, sch))
}

async fn upsert_local_schema(
    rt: &NodeRuntime,
    ten: &TenantContext,
    db: &str,
    schema: TableSchema,
) -> DbResult<(TableSchema, Lsn)> {
    let (cat, tm) = (rt.sql.catalog(), rt.sql.txn_manager());
    let mut tx = tm.begin_ephemeral_internal(ten, IsolationLevel::RepeatableRead, false)?;
    if cat
        .get_database(ten.tenant_id, db, Some(&tx))
        .await?
        .is_none()
    {
        let _ = cat
            .create_database(ten.tenant_id, db, true, &mut tx, tm.lock_manager())
            .await?;
    }
    let saved = cat
        .upsert_distributed_table_schema(ten.tenant_id, db, schema, &mut tx, tm.lock_manager())
        .await?;
    let lsn = tm.commit_ephemeral(tx, Durability::Sync, None).await?;
    Ok((saved, lsn))
}

fn overlay_map(muts: &[PercolatorMutation]) -> HashMap<bytes::Bytes, Option<bytes::Bytes>> {
    muts.iter()
        .filter_map(|m| match &m.kind {
            MutationKind::Put(v) => Some((m.logical_key.clone(), Some(v.clone()))),
            MutationKind::Delete => Some((m.logical_key.clone(), None)),
            MutationKind::LockOnly => None,
        })
        .collect()
}

async fn stage_op(
    rt: &NodeRuntime,
    schema: &TableSchema,
    tid: TenantId,
    sts: u64,
    op: DistWriteOp,
    init: &[PercolatorMutation],
) -> DbResult<(
    Vec<u64>,
    Vec<PercolatorMutation>,
    Vec<(Option<Row>, Option<Row>)>,
)> {
    let (eng, mut ov) = (rt.sql.storage(), overlay_map(init));
    match op {
        DistWriteOp::SqlStatements(stmts) => {
            let (mut aff, mut muts, mut ds) =
                (Vec::with_capacity(stmts.len()), Vec::new(), Vec::new());
            for (sql, params) in stmts {
                let (o, m, d) = cell_stage_dml_with_overlay_and_deltas(
                    eng, schema, tid, &sql, &params, sts, &mut ov,
                )
                .await?;
                aff.push(o.rows_affected);
                muts.extend(m);
                ds.extend(d);
            }
            Ok((aff, muts, ds))
        }
        DistWriteOp::InsertRows { rows, ignore } => {
            let (a, m) =
                cell_stage_insert_rows_with_overlay(eng, schema, tid, &rows, ignore, sts, &mut ov)
                    .await?;
            Ok((vec![a], m, Vec::new()))
        }
        DistWriteOp::RawMutations(m) => Ok((vec![m.len() as u64], m, Vec::new())),
    }
}

async fn dispatch_rpc(st: &AppState, req: DistRpcReq) -> DbResult<DistRpcResp> {
    let rt = st.current_runtime();
    let perc = || PercolatorStorage::new(rt.sql.storage().clone());
    let pstore = || rt.primary_storage.as_ref().ok_or(DbError::ReadOnly);
    let ok_vis = || {
        let v = rt.sql.storage().visible_lsn();
        Ok(DistRpcResp::Ok(v, v))
    };
    match req {
        DistRpcReq::AuthenticateTenant(slug, bearer) => {
            let mut hdrs = HeaderMap::new();
            if let Ok(v) = HeaderValue::from_str(&slug) {
                hdrs.insert(HDR_TENANT, v);
            }
            if let Some(tok) = bearer
                && let Ok(v) = HeaderValue::from_str(&format!("Bearer {tok}"))
            {
                hdrs.insert(header::AUTHORIZATION, v);
            }
            let ctx = crate::server::authenticate_tenant(st, &rt, &hdrs)
                .await
                .map_err(|e| e.0)?;
            Ok(DistRpcResp::Authenticated(ctx))
        }
        DistRpcReq::CreatePartitionedTable(target, base_sql, gid, mut spec, group) => {
            req_primary(st, &rt)?;
            let ten = resolve_tenant(&rt, &target.tenant).await?;
            let opts = QueryRequestOpts {
                database: target.db.clone(),
                durability: Durability::Sync,
                ..Default::default()
            };
            let _ = rt.sql.execute(&ten, opts.clone(), &base_sql, &[]).await?;
            let mut sch = rt
                .sql
                .catalog()
                .get_table(ten.tenant_id, &target.db, &target.table, None)
                .await?
                .ok_or_else(|| DbError::Internal("created base table missing".into()))?;
            if let simpledb_catalog::PartitionStrategy::Range {
                ref column,
                ref mut ranges,
            } = spec.strategy
                && let Some(ci) = sch.column_index(column)
            {
                for r in ranges.iter_mut() {
                    if let Some(ref mut ub) = r.upper_bound {
                        *ub = simpledb_sql::row_io::cast_column(ub, &sch.columns[ci])?;
                    }
                }
            }
            if let Err(e) = spec.validate_against_schema(&sch) {
                let _ = rt
                    .sql
                    .execute(
                        &ten,
                        opts,
                        &format!("DROP TABLE IF EXISTS `{}`", sch.name.replace('`', "``")),
                        &[],
                    )
                    .await;
                return Err(e);
            }
            sch.table_id = gid;
            sch.partition = Some(spec);
            sch.partition_group = group;
            let (saved, _) = upsert_local_schema(&rt, &ten, &target.db, sch).await?;
            Ok(DistRpcResp::Created(ten.tenant_id, saved.db_id, saved))
        }
        DistRpcReq::SyncSchema(slug, db, schema) => {
            req_primary(st, &rt)?;
            let ten = resolve_tenant(&rt, &slug).await?;
            let (_, lsn) = upsert_local_schema(&rt, &ten, &db, schema).await?;
            Ok(DistRpcResp::Ok(lsn, lsn))
        }
        DistRpcReq::DropTable(target, if_ex) => {
            req_primary(st, &rt)?;
            let ten = resolve_tenant(&rt, &target.tenant).await?;
            let sql = format!(
                "DROP TABLE {}`{}`",
                if if_ex { "IF EXISTS " } else { "" },
                target.table.replace('`', "``")
            );
            let o = rt
                .sql
                .execute(
                    &ten,
                    QueryRequestOpts {
                        database: target.db,
                        durability: Durability::Sync,
                        ..Default::default()
                    },
                    &sql,
                    &[],
                )
                .await?;
            Ok(DistRpcResp::Ok(o.lsn, o.lsn))
        }
        DistRpcReq::SafeTs(safe_ts, gc_sp, req_lsn) => {
            let s = rt.sql.storage();
            if safe_ts > 0 {
                if rt.role == NodeRole::Replica {
                    s.advance_replica_safe_ts(safe_ts, req_lsn);
                } else {
                    s.set_safe_ts(
                        s.lock_table()
                            .map_or(safe_ts, |lt| lt.compute_safe_ts(safe_ts)),
                    );
                }
            }
            if gc_sp > 0 {
                s.set_global_gc_safepoint(gc_sp);
            }
            Ok(DistRpcResp::Ok(s.safe_ts(), s.visible_lsn()))
        }
        DistRpcReq::Stage(target, sts, op, ov) => {
            req_primary(st, &rt)?;
            let (t, s) = resolve_tbl(&rt, &target).await?;
            let (a, m, d) = stage_op(&rt, &s, t.tenant_id, sts, op, &ov).await?;
            Ok(DistRpcResp::Staged(a, m, d))
        }
        DistRpcReq::ExecPrewrite(r) => {
            req_primary(st, &rt)?;
            let (t, s) = resolve_tbl(&rt, &r.target).await?;
            if r.expected_epoch > 0
                && let Some(ref p) = s.partition
                && p.epoch != r.expected_epoch
            {
                return Err(DbError::StalePartitionEpoch {
                    table_id: s.table_id,
                    expected_epoch: r.expected_epoch,
                    actual_epoch: p.epoch,
                });
            }
            let (aff, muts, _) = stage_op(&rt, &s, t.tenant_id, r.start_ts, r.op, &[]).await?;
            if r.is_1pc {
                let wk = muts.iter().map(|m| m.logical_key.clone()).collect();
                let cts = perc()
                    .commit_1pc_for_partition(
                        t.tenant_id,
                        s.table_id,
                        r.start_ts,
                        r.primary_partition,
                        muts,
                    )
                    .await?;
                return Ok(DistRpcResp::Prewritten(cts, Some(cts), aff, wk));
            }
            let pw = perc()
                .prewrite(PrewriteRequest {
                    tenant_id: t.tenant_id,
                    table_id: s.table_id,
                    start_ts: r.start_ts,
                    primary_key: r.primary_key,
                    primary_partition: r.primary_partition,
                    ttl_ms: r.ttl_ms,
                    use_async_commit: r.use_async_commit,
                    secondaries: r.secondaries,
                    min_commit_ts: r.min_commit_ts,
                    mutations: muts,
                })
                .await?;
            Ok(DistRpcResp::Prewritten(
                pw.min_commit_ts,
                None,
                aff,
                pw.written_keys,
            ))
        }
        DistRpcReq::Commit2pc(target, sts, cts, ks, sync) => {
            req_primary(st, &rt)?;
            let (t, s) = resolve_tbl(&rt, &target).await?;
            perc()
                .commit_2pc(
                    t.tenant_id,
                    s.table_id,
                    sts,
                    cts,
                    &ks,
                    if sync {
                        Durability::Sync
                    } else {
                        Durability::Async
                    },
                )
                .await?;
            Ok(DistRpcResp::Ok(cts, rt.sql.storage().visible_lsn()))
        }
        DistRpcReq::Rollback2pc(target, sts, ks) => {
            req_primary(st, &rt)?;
            let (t, s) = resolve_tbl(&rt, &target).await?;
            perc()
                .rollback_2pc(t.tenant_id, s.table_id, sts, &ks)
                .await?;
            ok_vis()
        }
        DistRpcReq::CheckTxnStatus(target, pk, sts, caller, rb) => {
            let (t, s) = resolve_tbl(&rt, &target).await?;
            Ok(DistRpcResp::TxnStatus(
                perc()
                    .check_txn_status(t.tenant_id, s.table_id, &pk, sts, caller, now_unix_ms(), rb)
                    .await?,
            ))
        }
        DistRpcReq::CheckSecondaries(target, sts, ks) => {
            let (t, s) = resolve_tbl(&rt, &target).await?;
            Ok(DistRpcResp::SecondaryCheck(
                perc()
                    .check_secondary_locks(t.tenant_id, s.table_id, sts, &ks)
                    .await?,
            ))
        }
        DistRpcReq::ResolveLock(target, sts, cts, ks) => {
            req_primary(st, &rt)?;
            let (t, s) = resolve_tbl(&rt, &target).await?;
            Ok(DistRpcResp::Resolved(
                perc()
                    .resolve_lock(t.tenant_id, s.table_id, sts, cts, &ks)
                    .await?,
            ))
        }
        DistRpcReq::PartialRead(tenant, db, read_ts, wait_ms, op) => {
            if rt.role == NodeRole::Primary && st.is_primary_fenced(&rt) {
                return Err(DbError::ServerBusy("primary fenced".into()));
            }
            if rt.role == NodeRole::Replica {
                let mut cur = rt.sql.storage().safe_ts();
                let dl = tokio::time::Instant::now() + Duration::from_millis(wait_ms.min(50));
                while cur < read_ts && wait_ms > 0 && tokio::time::Instant::now() < dl {
                    tokio::time::sleep(Duration::from_millis(2)).await;
                    cur = rt.sql.storage().safe_ts();
                }
                if cur < read_ts {
                    return Err(DbError::ReplicaStale {
                        local_lsn: cur,
                        required_lsn: read_ts,
                    });
                }
            }
            let eng = rt.sql.storage();
            match op {
                DistReadOp::PartialAgg(tbl, plan) => {
                    let (t, s) = resolve_tbl(&rt, &TableTarget::new(&tenant, &db, &tbl)).await?;
                    Ok(DistRpcResp::PartialAgg(
                        execute_partial_agg_on_cell(eng, &s, t.tenant_id, &plan, read_ts).await?,
                    ))
                }
                DistReadOp::Select(tbl, sql, ps, ov) => {
                    let (t, s) = resolve_tbl(&rt, &TableTarget::new(&tenant, &db, &tbl)).await?;
                    let o = cell_execute_select_with_overlay(
                        eng,
                        &s,
                        t.tenant_id,
                        &sql,
                        &ps,
                        read_ts,
                        &overlay_map(&ov),
                    )
                    .await?;
                    Ok(DistRpcResp::Rows(o.columns, o.rows))
                }
                DistReadOp::ColocatedJoin(lt, rt_n, sql, ps) => {
                    let (t, ls) = resolve_tbl(&rt, &TableTarget::new(&tenant, &db, &lt)).await?;
                    let (_, rs) = resolve_tbl(&rt, &TableTarget::new(&tenant, &db, &rt_n)).await?;
                    let o =
                        cell_execute_colocated_join(eng, &ls, &rs, t.tenant_id, &sql, &ps, read_ts)
                            .await?;
                    Ok(DistRpcResp::Rows(o.columns, o.rows))
                }
                DistReadOp::ScanAllRows(tbl) => {
                    let (t, s) = resolve_tbl(&rt, &TableTarget::new(&tenant, &db, &tbl)).await?;
                    let rows = scan_all_partition_rows(eng, &s, t.tenant_id, read_ts).await?;
                    let cols = s
                        .columns
                        .iter()
                        .map(|c| ColumnMeta {
                            name: c.name.clone(),
                            data_type: c.data_type.to_string(),
                        })
                        .collect();
                    Ok(DistRpcResp::Rows(cols, rows))
                }
                DistReadOp::ScanUnpartTable(tbl) => {
                    let ten = resolve_tenant(&rt, &tenant).await?;
                    let sql = format!("SELECT * FROM `{}`", tbl.replace('`', "``"));
                    let o = rt
                        .sql
                        .execute(
                            &ten,
                            QueryRequestOpts {
                                database: db,
                                ..Default::default()
                            },
                            &sql,
                            &[],
                        )
                        .await?;
                    Ok(DistRpcResp::Rows(o.columns, o.rows))
                }
            }
        }
        DistRpcReq::SplitExportSnap(sid, target, cs, ce) => {
            req_primary(st, &rt)?;
            let (t, s) = resolve_tbl(&rt, &target).await?;
            Ok(DistRpcResp::SplitSnap(
                pstore()?
                    .export_zero_copy_split_snapshot(
                        sid,
                        st.cell_id.clone(),
                        t.tenant_id,
                        s.table_id,
                        cs,
                        ce,
                    )
                    .await?,
            ))
        }
        DistRpcReq::SplitInstallSnap(d) => {
            req_primary(st, &rt)?;
            let _ = pstore()?.install_zero_copy_split_ssts(&d).await?;
            ok_vis()
        }
        DistRpcReq::SplitExportDelta(sid, target, after, cs, ce) => {
            req_primary(st, &rt)?;
            let (t, s) = resolve_tbl(&rt, &target).await?;
            Ok(DistRpcResp::SplitDelta(
                pstore()?
                    .export_split_delta(
                        sid,
                        t.tenant_id,
                        s.table_id,
                        after,
                        cs.as_deref(),
                        ce.as_deref(),
                    )
                    .await?,
            ))
        }
        DistRpcReq::SplitApplyDelta(b) => {
            req_primary(st, &rt)?;
            let lsn = pstore()?.apply_split_delta(b).await?;
            Ok(DistRpcResp::Ok(lsn, lsn))
        }
    }
}

async fn handle_dist_rpc(State(st): State<Arc<AppState>>, h: HeaderMap, b: Bytes) -> Response {
    let res: DbResult<DistRpcResp> = async {
        // SEC-V20-3: Fail-closed internal RPC auth when auth/OIDC is enabled or empty token configured.
        let auth_req = st.auth_cfg.auth_enabled || st.oidc.is_some();
        match st.auth_cfg.admin_token.as_deref() {
            Some("") => {
                return Err(DbError::Unauthorized(
                    "internal RPC disabled: empty admin_token".into(),
                ));
            }
            Some(exp) => {
                let given = header_str(&h, INTERNAL_HDR_TOKEN).or_else(|| extract_bearer_token(&h));
                if !given.is_some_and(|g| const_time_eq(g.as_bytes(), exp.as_bytes())) {
                    return Err(DbError::Unauthorized(
                        "invalid internal RPC auth token".into(),
                    ));
                }
            }
            None if auth_req => {
                return Err(DbError::Unauthorized(
                    "internal RPC disabled: admin_token required when auth is enabled".into(),
                ));
            }
            None => {}
        }
        dispatch_rpc(&st, bincode_decode_rpc(&b)?).await
    }
    .await;
    match bincode::serialize(&res) {
        Ok(bytes) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/octet-stream")],
            bytes,
        )
            .into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, format!("bincode: {e}")).into_response(),
    }
}

pub fn build_internal_dist_routes(state: Arc<AppState>) -> Router {
    Router::new()
        .route(INTERNAL_DIST_RPC_PATH, post(handle_dist_rpc))
        .layer(DefaultBodyLimit::max(64 * 1024 * 1024))
        .with_state(state)
}
