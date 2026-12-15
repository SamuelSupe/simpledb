//! Unified binary (`bincode`) distributed RPC endpoint (`POST /internal/dist/rpc`).
use crate::protocol::{HDR_TENANT, extract_bearer_token, header_str, quote_ident};
use crate::server::{AppState, NodeRuntime};
use crate::{
    busy_err, conflict_err, cor_err, int_err, match_secret, next_key_after, sem_err, unauth_err,
    unsup_err,
};
use axum::body::{Body, Bytes};
use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::{Router, routing::post};
use bincode::Options as _;
use serde::{Deserialize, Serialize};
use simpledb_catalog::{PartitionSpec, TableSchema, ddl::DdlEntry};
use simpledb_common::{ColumnMeta, Datum, DbError, DbResult, Durability, IsolationLevel, Lsn};
use simpledb_common::{
    NodeRole, Row, TableId, TenantContext, TenantId, TenantStatus, codec, now_unix_ms,
};
use simpledb_sql::{ExecutionOutput, PartialAggBatch, PartialAggPlan, QueryRequestOpts};
use simpledb_sql::{dist_cell, dist_plan, expr, row_io};
use simpledb_storage::{MutationKind, PercolatorMutation, PercolatorStorage, PrewriteRequest};
use simpledb_storage::{SecondaryLockCheck, StorageEngine, TxnStatusResult, WriteOp};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

pub const INTERNAL_HDR_TOKEN: &str = "x-db-internal-token";
pub const INTERNAL_DIST_RPC_PATH: &str = "/internal/dist/rpc";
pub const MAX_DIST_RPC_BYTES: u64 = 64 * 1024 * 1024;

pub fn bincode_decode_rpc<T: serde::de::DeserializeOwned>(raw: &[u8]) -> DbResult<T> {
    bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .reject_trailing_bytes()
        .with_limit(MAX_DIST_RPC_BYTES)
        .deserialize(raw)
        .map_err(|e| DbError::SyntaxError(format!("bincode: {e}")))
}

pub mod wire {
    use super::*;
    dto! {
        pub struct PendingLock { pub tenant_id: TenantId, pub table_id: TableId, pub start_ts: u64, pub primary_key: Bytes, pub primary_partition: u32, #[serde(default)] pub tenant_slug: String }
        pub struct TableTarget { pub tenant: String, pub db: String, pub table: String, pub stamp: Option<(TableId, u64, u64)> }
        pub struct ExecPrewriteReq { pub target: TableTarget, pub expected_epoch: u64, pub start_ts: u64, pub primary_key: Bytes, pub primary_partition: u32, pub ttl_ms: u32, pub use_async_commit: bool, pub secondaries: Vec<(u32, Bytes)>, pub min_commit_ts: u64, pub is_1pc: bool, pub op: DistWriteOp }
    }
    impl TableTarget {
        fns! {
            pub fn is_decision(&self) -> bool { self.db.is_empty() && self.table.is_empty() }
            pub fn new(t: impl Into<String>, d: impl Into<String>, tbl: impl Into<String>) -> Self { Self { tenant: t.into(), db: d.into(), table: tbl.into(), stamp: None } }
        }
    }
    macro_rules! wire_enums { ($($vis:vis enum $n:ident { $($body:tt)* })*) => { $(#[derive(Debug, Clone, Serialize, Deserialize)] #[allow(clippy::type_complexity)] $vis enum $n { $($body)* })* }; }
    wire_enums! {
        pub enum DistWriteOp { SqlStatements(Vec<(String, Vec<Datum>)>), InsertRows { rows: Vec<Row>, ignore: bool }, RawMutations(Vec<PercolatorMutation>), RawMutationsAt(Vec<(PercolatorMutation, u64)>) }
        pub enum DistReadOp {
            PartialAgg(TableTarget, PartialAggPlan, Vec<PercolatorMutation>), Select(TableTarget, String, Vec<Datum>, #[serde(default)] Vec<PercolatorMutation>),
            ColocatedJoin(TableTarget, TableTarget, String, Vec<Datum>), ScanAllRows(TableTarget), ScanUnpartTable(String),
            IndexOwners(TableTarget, Bytes, usize, bool), SelectKeys(TableTarget, String, Vec<Datum>, Vec<Bytes>),
        }
        pub enum DistRpcReq {
            AuthenticateTenant(String, Option<String>), DraftTable(TableTarget, String, TableId, PartitionSpec, Option<String>),
            ApplyDdl(u64, Vec<(DdlEntry, Option<TableSchema>)>, bool), SafeTs(u64, u64, Lsn),
            Stage(TableTarget, u64, DistWriteOp, Vec<PercolatorMutation>), ExecPrewrite(ExecPrewriteReq),
            Commit2pc(TableTarget, u64, u64, Vec<Bytes>, bool), Rollback2pc(TableTarget, u64, Vec<Bytes>),
            CheckTxnStatus(TableTarget, Bytes, u64, u64, bool), CheckSecondaries(TableTarget, u64, Vec<Bytes>),
            ResolveLock(TableTarget, u64, u64, Vec<Bytes>), PartialRead(String, String, u64, u64, DistReadOp),
            Control(crate::dist_control::Control), Replay(String, Bytes, u64), InspectLocks,
            LocalBatch(u64, u64, Vec<(TableTarget, u32, Vec<PercolatorMutation>)>), InspectTables(Vec<(String, TableId)>),
            LoadGeneration(u64, String, TableSchema, String, u64, Vec<Row>), History(TableTarget, u64, u64, u64), RestoreCheck(String, Vec<(String, String)>),
            LocalBatchAt(u64, u64, Vec<(TableTarget, u32, Vec<(PercolatorMutation, u64)>)>),
        }
        pub enum DistRpcResp {
            Ok(Lsn, Lsn), Authenticated(TenantContext), Created(TenantId, u32, TableSchema),
            Staged(Vec<u64>, Vec<PercolatorMutation>, Vec<(Option<Row>, Option<Row>)>),
            Prewritten(u64, Option<u64>, Vec<u64>, Vec<Bytes>), TxnStatus(TxnStatusResult),
            SecondaryCheck(SecondaryLockCheck), Resolved(usize), PartialAgg(PartialAggBatch),
            Rows(Vec<ColumnMeta>, Vec<Row>), Bound(String), Tables(Vec<simpledb_catalog::GlobalTableMeta>),
            Replay(Option<(u64, Bytes)>), Locks(Option<u64>, Vec<PendingLock>), History(Vec<simpledb_storage::RowVersion>),
            Registered(u64, u64, bool), PendingDdl(Option<simpledb_catalog::ddl::DdlJob>),
            UnpartTable(TableSchema, Vec<ColumnMeta>, Vec<Row>),
        }
    }
}
use wire::*;

fns! {
    fn rows_resp(o: ExecutionOutput) -> DistRpcResp { DistRpcResp::Rows(o.columns, o.rows) }
    fn valid_decision_muts(m: &[PercolatorMutation]) -> bool { m.len() == 1 && m[0].logical_key.len() == 33 && m[0].logical_key[0] == 3 }
    fn overlay_map(muts: &[PercolatorMutation]) -> HashMap<Bytes, Option<Bytes>> {
        muts.iter().filter_map(|m| match &m.kind { MutationKind::Put(v) => Some((m.logical_key.clone(), Some(v.clone()))), MutationKind::Delete => Some((m.logical_key.clone(), None)), MutationKind::LockOnly => None }).collect()
    }
    fn col_meta(name: String, data_type: String) -> ColumnMeta { ColumnMeta { name, data_type } }
    fn unpart_opts(database: String) -> QueryRequestOpts { QueryRequestOpts { database, ..Default::default() } }
    fn stale_ep_err(table_id: TableId, expected_epoch: u64, actual_epoch: u64) -> DbError { DbError::StalePartitionEpoch { table_id, expected_epoch, actual_epoch } }
    fn mk_pending_lock(tenant_id: TenantId, tenant_slug: String, table_id: TableId, start_ts: u64, primary_key: Bytes, primary_partition: u32) -> PendingLock { PendingLock { tenant_id, table_id, start_ts, primary_key, primary_partition, tenant_slug } }
    fn mk_pw_req(tenant_id: TenantId, table_id: TableId, r: ExecPrewriteReq, mutations: Vec<PercolatorMutation>) -> PrewriteRequest {
        PrewriteRequest { tenant_id, table_id, start_ts: r.start_ts, primary_key: r.primary_key, primary_partition: r.primary_partition, ttl_ms: r.ttl_ms, use_async_commit: r.use_async_commit, secondaries: r.secondaries, min_commit_ts: r.min_commit_ts, mutations }
    }
    fn chk_gc_sp(st: &dyn StorageEngine, ts: u64) -> DbResult<()> { bail_if!(ts > 0 && ts <= st.global_gc_safepoint(), DbError::TransactionAborted("snapshot expired on Cell".into())); Ok(()) }
    fn check_dist_quota(rt: &NodeRuntime, ten: &TenantContext, muts: &[PercolatorMutation]) -> DbResult<()> {
        let max_b = ten.quota.max_storage_bytes;
        bail_if!(muts.iter().any(|m| matches!(m.kind, MutationKind::Put(_))) && rt.sql.tenants().approx_storage_bytes(ten.tenant_id) >= max_b, DbError::StorageQuotaExceeded(format!("tenant '{}' exceeded storage quota {max_b}", ten.tenant_slug))); Ok(())
    }
    pub fn build_internal_dist_routes(state: Arc<AppState>) -> Router {
        Router::new().route(INTERNAL_DIST_RPC_PATH, post(handle_dist_rpc)).with_state(state)
    }
}
afns! {
    async fn resolve_tenant(rt: &NodeRuntime, slug: &str) -> DbResult<TenantContext> {
        if let Ok(ctx) = rt.sql.tenants().authenticate(slug, None, false).await { return Ok(ctx); }
        ret_if!(slug.eq_ignore_ascii_case(simpledb_common::DEFAULT_TENANT_SLUG), Ok(TenantContext::default_tenant()));
        Err(DbError::TenantNotFound(slug.into()))
    }
    async fn resolve_tbl(rt: &NodeRuntime, t: &TableTarget) -> DbResult<(TenantContext, Arc<TableSchema>)> {
        let ten = resolve_tenant(rt, &t.tenant).await?;
        let mut sch = rt.sql.catalog().get_table_arc_at(ten.tenant_id, &t.db, &t.table, None, None).await?.ok_or_else(|| DbError::TableNotFound(t.table.clone()))?;
        if let Some((id, ver, ep)) = t.stamp {
            bail_if!(id != sch.table_id, conflict_err("distributed schema changed"));
            let actual = sch.partition.as_ref().map_or(0, |p| p.epoch);
            bail_if!(ep != actual, stale_ep_err(id, ep, actual));
            bail_if!(ver != sch.schema_version, conflict_err("distributed schema changed"));
        }
        if let Some(p) = &sch.partition && p.storage_id != 0 { Arc::make_mut(&mut sch).table_id = p.storage_id; }
        Ok((ten, sch))
    }
    async fn resolve_id(rt: &NodeRuntime, t: &TableTarget) -> DbResult<(TenantContext, TableId)> {
        if t.is_decision() {
            let (phys_tbl, tid_hint) = t.stamp.map_or((0, 0), |(tbl, tid, _)| (tbl, tid));
            let res = if t.tenant.is_empty() { Err(DbError::TenantNotFound(String::new())) } else { resolve_tenant(rt, &t.tenant).await };
            let ten = match res {
                Ok(ten) => ten,
                Err(DbError::TenantNotFound(_)) if tid_hint > 0 => TenantContext { tenant_id: tid_hint, tenant_slug: t.tenant.clone(), ..TenantContext::default_tenant() },
                Err(e) => return Err(e),
            };
            return Ok((ten, phys_tbl));
        }
        resolve_tbl(rt, t).await.map(|(ten, sch)| (ten, sch.table_id))
    }
    async fn write_gate(rt: &NodeRuntime, ten: &TenantContext, block_migrating: bool) -> DbResult<tokio::sync::OwnedRwLockReadGuard<()>> {
        bail_if!(block_migrating && ten.migrating_read_only, DbError::ReadOnly);
        let g = rt.sql.txn_manager().acquire_tenant_write_gate(ten.tenant_id).await;
        if block_migrating && let Some(m) = rt.sql.tenants().get_tenant_arc(&ten.tenant_slug).await? {
            bail_if!(m.status == TenantStatus::MigratingReadOnly, DbError::ReadOnly);
            bail_if!(m.status != TenantStatus::Active, DbError::TenantSuspended(ten.tenant_slug.clone()));
        }
        Ok(g)
    }
    async fn resolve_id_gated(rt: &NodeRuntime, t: &TableTarget) -> DbResult<(TenantContext, TableId, tokio::sync::OwnedRwLockReadGuard<()>)> {
        let (ten, tid) = resolve_id(rt, t).await?;
        let wg = write_gate(rt, &ten, false).await?;
        Ok((ten, tid, wg))
    }
    async fn reconcile_table(rt: &NodeRuntime, e: DdlEntry, schema: Option<TableSchema>, published: bool) -> DbResult<Option<(TenantId, TableId)>> {
        let ten = resolve_tenant(rt, &e.tenant).await?;
        let _wg = write_gate(rt, &ten, true).await?;
        let (keep, prev) = if published { (e.after, e.before) } else { (e.before, e.after) };
        if published {
            let (cat, tm) = (rt.sql.catalog(), rt.sql.txn_manager());
            let cur = cat.get_table(ten.tenant_id, &e.db, &e.name, None).await?;
            bail_if!(cur.as_ref().is_some_and(|s| s.table_id != e.table_id || s.partition.is_none()), DbError::TableExists(e.name));
            if schema.is_some() || (keep == 0 && cur.is_some()) {
                let (raw, lm) = (tm.begin_ephemeral_internal(&ten, IsolationLevel::RepeatableRead, false)?, tm.lock_manager());
                let mut tx = simpledb_txn::EphemeralTxGuard::new(tm, raw);
                if let Some(s) = schema {
                    let bad = s.table_id != e.table_id || s.name != e.name || s.partition.as_ref().is_none_or(|p| p.physical_id(s.table_id) != keep);
                    bail_if!(bad, cor_err("invalid DDL schema"));
                    if cat.get_database(ten.tenant_id, &e.db, Some(&*tx)).await?.is_none() {
                        let _ = cat.create_database(ten.tenant_id, &e.db, true, &mut tx, lm).await?;
                    }
                    cat.upsert_distributed_table_schema(ten.tenant_id, &e.db, s, &mut tx, lm).await?;
                } else if cat.drop_table(ten.tenant_id, &e.db, &e.name, true, &mut tx, lm).await?.is_some_and(|s| s.table_id != e.table_id || s.partition.is_none()) {
                    return Err(conflict_err("table changed during DDL"));
                }
                tx.commit(Durability::Sync, None).await?;
            }
        }
        if prev != 0 && prev != keep {
            bail_if!(prev < 1 << 31, cor_err("invalid retired prefix"));
            // RTR-P1-2: Clear retired physical table locks so orphaned locks never pin SafeTs/GC.
            if let Some(lt) = rt.sql.storage().lock_table() { lt.clear_table(ten.tenant_id, prev); }
            return Ok(Some((ten.tenant_id, prev)));
        }
        Ok(None)
    }
    async fn purge_retired_table(rt: &NodeRuntime, tid: TenantId, prev: TableId) -> DbResult<()> {
        let _wg = rt.sql.txn_manager().acquire_tenant_write_gate(tid).await;
        let st = rt.sql.storage();
        let scope = simpledb_storage::TenantScopedStorage::new(st.clone(), tid);
        let pfx = codec::encode_table_all_data_prefix(tid, prev);
        let end = codec::prefix_end(&pfx).ok_or_else(|| cor_err("invalid storage prefix"))?;
        let (mut cur, mut pend) = (pfx, false);
        loop {
            let batch = scope.scan_limit(&cur, &end, st.visible_lsn(), 2048).await?;
            when!(batch.is_empty() => break);
            let last = batch.len() < 2048;
            cur = next_key_after(&[], &batch.last().unwrap().0);
            let ops = batch.into_iter().map(|(key, _)| WriteOp::Delete { key }).collect();
            scope.commit_ops(ops, if last { Durability::Sync } else { Durability::Async }).await?;
            pend = !last;
            when!(last => break);
        }
        if pend { scope.commit_ops(Vec::new(), Durability::Sync).await?; }
        Ok(())
    }
    async fn stage_op(rt: &NodeRuntime, sch: &TableSchema, tid: TenantId, sts: u64, op: DistWriteOp, init: &[PercolatorMutation]) -> DbResult<(Vec<u64>, Vec<PercolatorMutation>, Vec<(Option<Row>, Option<Row>)>)> {
        let (eng, mut ov) = (rt.sql.storage(), overlay_map(init));
        match op {
            DistWriteOp::SqlStatements(stmts) => {
                let (mut aff, mut muts, mut ds) = (Vec::with_capacity(stmts.len()), vec![], vec![]);
                for (sql, ps) in stmts {
                    let (o, m, d) = dist_cell::cell_stage_dml_with_overlay_and_deltas(eng, sch, tid, &sql, &ps, sts, &mut ov).await?;
                    aff.push(o.rows_affected); muts.extend(m); ds.extend(d);
                }
                Ok((aff, muts, ds))
            }
            DistWriteOp::InsertRows { rows, ignore } => {
                let (a, m) = dist_cell::cell_stage_insert_rows_with_overlay(eng, sch, tid, &rows, ignore, sts, &mut ov).await?;
                let mut ds = Vec::new();
                if sch.indexes.iter().any(|i| i.is_global) {
                    for x in &m {
                        if x.logical_key.first() == Some(&codec::MVCC_SUBTAG_ROW) && let MutationKind::Put(row) = &x.kind {
                            ds.push((None, Some(dist_cell::decode_row_inline(sch, row)?)));
                        }
                    }
                }
                Ok((vec![a], m, ds))
            }
            DistWriteOp::RawMutations(m) => Ok((vec![m.len() as u64], m, vec![])),
            DistWriteOp::RawMutationsAt(ms) => { let m: Vec<_> = ms.into_iter().map(|(m, _)| m).collect(); Ok((vec![m.len() as u64], m, vec![])) }
        }
    }
    #[allow(clippy::type_complexity)] async fn exec_local_batch(rt: &NodeRuntime, sts: u64, min_c: u64, groups: Vec<(TableTarget, u32, Vec<(PercolatorMutation, u64)>)>) -> DbResult<DistRpcResp> {
        let store = rt.sql.storage();
        chk_gc_sp(store.as_ref(), sts)?;
        let (mut ten, mut batches, mut c_ts) = (None::<TenantContext>, Vec::with_capacity(groups.len()), HashMap::new());
        for (target, pid, tagged) in groups {
            let (t, id) = resolve_id(rt, &target).await?;
            let mut muts = Vec::with_capacity(tagged.len());
            for (m, ts) in tagged { when!(ts > 0 => { c_ts.entry((id, m.logical_key.clone())).and_modify(|v: &mut u64| *v = (*v).min(ts)).or_insert(ts); }); muts.push(m); }
            bail_if!(ten.as_ref().is_some_and(|v| v.tenant_id != t.tenant_id) || (id == 0 && !valid_decision_muts(&muts)), unsup_err("invalid atomic batch"));
            if let Some(ref mut cur) = ten { cur.migrating_read_only |= t.migrating_read_only; when!(cur.tenant_slug.is_empty() => cur.tenant_slug = t.tenant_slug); } else { ten = Some(t); }
            batches.push((id, pid, muts));
        }
        let ten = ten.ok_or_else(|| unsup_err("empty batch"))?;
        let _wg = write_gate(rt, &ten, true).await?;
        for (id, _, muts) in &batches { when!(*id != 0 => check_dist_quota(rt, &ten, muts)?); }
        store.lock_table().ok_or(DbError::ReadOnly)?.observe_ts(min_c.saturating_sub(1));
        let cts = PercolatorStorage::new(store.clone()).commit_local_at(ten.tenant_id, sts, batches, &c_ts).await?;
        Ok(DistRpcResp::Ok(cts, cts))
    }
    async fn dispatch_read_op(rt: &NodeRuntime, tenant: String, db: String, rts: u64, op: DistReadOp) -> DbResult<DistRpcResp> {
        let eng = rt.sql.storage();
        match op {
            DistReadOp::PartialAgg(tbl, plan, ov) => {
                let (t, s) = resolve_tbl(rt, &tbl).await?;
                Ok(DistRpcResp::PartialAgg(simpledb_sql::partial_agg::execute_partial_agg_with_overlay(eng, &s, t.tenant_id, &plan, rts, &overlay_map(&ov)).await?))
            }
            DistReadOp::IndexOwners(tbl, pfx, n, uniq) => {
                let (t, s) = resolve_tbl(rt, &tbl).await?;
                Ok(DistRpcResp::Rows(vec![], dist_cell::scan_index_owners(eng, &s, t.tenant_id, &pfx, n, uniq, rts).await?))
            }
            DistReadOp::SelectKeys(tbl, sql, ps, ks) => {
                let (t, s) = resolve_tbl(rt, &tbl).await?;
                Ok(rows_resp(dist_cell::select_with_keys(eng, &s, t.tenant_id, &sql, &ps, rts, &HashMap::new(), Some(ks)).await?))
            }
            DistReadOp::Select(tbl, sql, ps, ov) => {
                let (t, s) = resolve_tbl(rt, &tbl).await?;
                Ok(rows_resp(dist_cell::cell_execute_select_with_overlay(eng, &s, t.tenant_id, &sql, &ps, rts, &overlay_map(&ov)).await?))
            }
            DistReadOp::ColocatedJoin(lt, rt_n, sql, ps) => {
                let ((t, ls), (_, rs)) = (resolve_tbl(rt, &lt).await?, resolve_tbl(rt, &rt_n).await?);
                Ok(rows_resp(dist_cell::cell_execute_colocated_join(eng, &ls, &rs, t.tenant_id, &sql, &ps, rts).await?))
            }
            DistReadOp::ScanAllRows(tbl) => {
                let (t, s) = resolve_tbl(rt, &tbl).await?;
                let rows = dist_cell::scan_all_partition_rows(eng, &s, t.tenant_id, rts).await?;
                let cols = s.columns.iter().map(|c| col_meta(c.name.clone(), c.data_type.to_string())).collect();
                Ok(DistRpcResp::Rows(cols, rows))
            }
            DistReadOp::ScanUnpartTable(tbl) => {
                let ten = resolve_tenant(rt, &tenant).await?;
                let sch = rt.sql.catalog().get_table_arc(ten.tenant_id, &db, &tbl, None).await?.ok_or_else(|| DbError::TableNotFound(tbl.clone()))?;
                let o = rt.sql.execute(&ten, unpart_opts(db), &format!("SELECT * FROM {}", quote_ident(&tbl)), &[]).await?;
                Ok(DistRpcResp::UnpartTable((*sch).clone(), o.columns, o.rows))
            }
        }
    }
    async fn dispatch_rpc(st: &AppState, req: DistRpcReq) -> DbResult<DistRpcResp> {
        let rt = st.current_runtime();
        let store = rt.sql.storage();
        let _snap_pin = rt.sql.txn_manager().pin_read_snapshot();
        let perc = || PercolatorStorage::new(store.clone());
        // RTR-P0-2: Guard all primary RPCs (incl. CheckTxnStatus/CheckSecondaries/Primary SafeTs).
        let needs_p = !matches!(req, DistRpcReq::AuthenticateTenant(..) | DistRpcReq::PartialRead(..))
            && !(matches!(req, DistRpcReq::SafeTs(..)) && rt.role == NodeRole::Replica);
        if needs_p {
            bail_if!(rt.role != NodeRole::Primary, DbError::ReadOnly);
            bail_if!(st.is_primary_fenced(&rt), busy_err("primary fenced — retry"));
        }
        let _sr = match &req {
            DistRpcReq::Stage(..) | DistRpcReq::ExecPrewrite(..) | DistRpcReq::PartialRead(..)
            | DistRpcReq::LoadGeneration(..) | DistRpcReq::LocalBatch(..) | DistRpcReq::LocalBatchAt(..) | DistRpcReq::Commit2pc(..)
            | DistRpcReq::ResolveLock(..) | DistRpcReq::Rollback2pc(..) | DistRpcReq::CheckTxnStatus(..)
            | DistRpcReq::CheckSecondaries(..) => Some(rt.control.schema_gate.read().await),
            _ => None,
        };
        let _sw = match &req { DistRpcReq::ApplyDdl(..) | DistRpcReq::DraftTable(..) => Some(rt.control.schema_gate.write().await), _ => None };
        match req {
            DistRpcReq::Control(cmd) => rt.control.execute(&rt, cmd).await,
            DistRpcReq::AuthenticateTenant(slug, bearer) => {
                let mut h = HeaderMap::new();
                if let Ok(v) = HeaderValue::from_str(&slug) { h.insert(HDR_TENANT, v); }
                if let Some(tok) = bearer && let Ok(v) = HeaderValue::from_str(&format!("Bearer {tok}")) { h.insert(header::AUTHORIZATION, v); }
                Ok(DistRpcResp::Authenticated(crate::server::authenticate_tenant(st, &rt, &h).await.map_err(|e| e.0)?))
            }
            DistRpcReq::DraftTable(tgt, base_sql, gid, mut spec, group) => {
                let ten = resolve_tenant(&rt, &tgt.tenant).await?;
                let ex = rt.sql.catalog().get_table_arc(ten.tenant_id, &tgt.db, &tgt.table, None).await?.is_some();
                bail_if!(ex, DbError::TableExists(tgt.table));
                let mut sch = rt.sql.draft_partitioned_table(&ten, &tgt.db, &tgt.table, &base_sql).await?;
                if let simpledb_catalog::PartitionStrategy::Range { ref column, ref mut ranges } = spec.strategy && let Some(ci) = sch.column_index(column) {
                    let col = &sch.columns[ci];
                    for r in ranges.iter_mut() {
                        if let Some(ref mut ub) = r.upper_bound {
                            let c = row_io::cast_column(ub, col)?;
                            *ub = if matches!(col.data_type, simpledb_common::DataType::Enum(_)) { c } else { expr::normalize_datum_for_collation(&c, col.collation) };
                        }
                    }
                }
                spec.validate_against_schema(&sch)?;
                (sch.table_id, sch.partition, sch.partition_group) = (gid, Some(spec), group);
                Ok(DistRpcResp::Created(ten.tenant_id, sch.db_id, sch))
            }
            DistRpcReq::ApplyDdl(id, entries, published) => {
                crate::dist_control::seal_ddl(store.as_ref(), id, false).await?;
                let mut retired = Vec::new();
                for (e, s) in entries { if let Some(r) = reconcile_table(&rt, e, s, published).await? { retired.push(r); } }
                drop(_sw);
                for (tid, prev) in retired { purge_retired_table(&rt, tid, prev).await?; }
                let v = store.visible_lsn(); Ok(DistRpcResp::Ok(v, v))
            }
            DistRpcReq::SafeTs(safe_ts, gc_sp, req_lsn) => {
                if safe_ts > 0 {
                    if rt.role == NodeRole::Replica { store.advance_replica_safe_ts(safe_ts, req_lsn); }
                    else {
                        let b = store.lock_table().map_or(safe_ts, |lt| {
                            lt.observe_ts(safe_ts); std::sync::atomic::fence(std::sync::atomic::Ordering::SeqCst); lt.compute_safe_ts(safe_ts)
                        });
                        store.set_safe_ts(b);
                    }
                }
                when!(gc_sp > 0 => store.set_global_gc_safepoint(gc_sp));
                Ok(DistRpcResp::Ok(store.safe_ts(), store.visible_lsn()))
            }
            DistRpcReq::Stage(target, sts, op, ov) => {
                chk_gc_sp(store.as_ref(), sts)?;
                let (t, s) = resolve_tbl(&rt, &target).await?;
                let _wg = write_gate(&rt, &t, true).await?;
                let (a, m, d) = stage_op(&rt, &s, t.tenant_id, sts, op, &ov).await?; check_dist_quota(&rt, &t, &m)?;
                Ok(DistRpcResp::Staged(a, m, d))
            }
            DistRpcReq::History(tbl, low, high, limit) => {
                let (t, s) = resolve_tbl(&rt, &tbl).await?;
                let bad = low <= store.global_gc_safepoint() || low > high || s.partition.as_ref().is_none_or(|p| p.readable_since > low);
                bail_if!(bad, DbError::TransactionAborted("requested history unavailable".into()));
                let rows = perc().row_history(t.tenant_id, s.table_id, low, high, limit.min(MAX_DIST_RPC_BYTES) as usize).await?;
                store.ensure_external_read_durable(store.visible_lsn()).await?; Ok(DistRpcResp::History(rows))
            }
            DistRpcReq::RestoreCheck(slug, names) => {
                let (ten, cat) = (resolve_tenant(&rt, &slug).await?, rt.sql.catalog());
                for (db, name) in names { bail_if!(cat.get_table(ten.tenant_id, &db, &name, None).await?.is_some(), DbError::TableExists(name)); }
                Ok(DistRpcResp::Ok(ten.tenant_id, 0))
            }
            DistRpcReq::LoadGeneration(id, slug, mut sch, cell, sts, rows) => {
                crate::dist_control::seal_ddl(store.as_ref(), id, true).await?;
                let ten = resolve_tenant(&rt, &slug).await?;
                let _wg = write_gate(&rt, &ten, true).await?;
                let p = sch.partition.as_ref().ok_or_else(|| sem_err("missing placement"))?;
                p.validate_against_schema(&sch)?;
                for r in &rows {
                    let owner = p.placement_for(dist_plan::route_row(&sch, p, r)?);
                    bail_if!(r.len() != sch.columns.len() || !owner.is_some_and(|x| x.cell_id == cell), cor_err("invalid row placement"));
                }
                sch.table_id = p.physical_id(sch.table_id);
                let (n, muts) = dist_cell::cell_stage_insert_rows_with_overlay(store, &sch, ten.tenant_id, &rows, false, sts, &mut HashMap::new()).await?;
                check_dist_quota(&rt, &ten, &muts)?;
                let cts = perc().commit_1pc(ten.tenant_id, sch.table_id, sts, muts).await?;
                Ok(DistRpcResp::Ok(cts, n))
            }
            DistRpcReq::LocalBatch(sts, min_c, gs) => exec_local_batch(&rt, sts, min_c, gs.into_iter().map(|(t, p, ms)| (t, p, ms.into_iter().map(|m| (m, 0)).collect())).collect()).await,
            DistRpcReq::LocalBatchAt(sts, min_c, gs) => exec_local_batch(&rt, sts, min_c, gs).await,
            DistRpcReq::InspectTables(tables) => {
                let (lt, mut cache, mut local) = (store.lock_table().ok_or(DbError::ReadOnly)?, HashMap::new(), Vec::with_capacity(tables.len()));
                for (slug, tbl) in &tables {
                    let tid = if let Some(&v) = cache.get(slug.as_str()) { v } else {
                        let v = rt.sql.tenants().get_tenant_arc(slug).await?.map(|m| m.tenant_id)
                            .or_else(|| slug.eq_ignore_ascii_case(simpledb_common::DEFAULT_TENANT_SLUG).then_some(simpledb_common::DEFAULT_TENANT_ID));
                        cache.insert(slug.as_str(), v); v
                    };
                    if let Some(tid) = tid { local.push((tid, *tbl)); }
                }
                Ok(DistRpcResp::Locks(lt.min_for_tables(&local), vec![]))
            }
            DistRpcReq::InspectLocks => {
                let locks = store.lock_table().ok_or_else(|| int_err("no lock table"))?;
                let (min, mut out, mut seen) = (locks.min_active_lock_start_ts(), vec![], HashSet::new());
                if min.is_some() {
                    let expired = locks.expired_locks(now_unix_ms());
                    if !expired.is_empty() {
                        let tenants = rt.sql.tenants().list_tenants_arc().await.unwrap_or_default();
                        for (key, lock) in expired {
                            if let Some((tenant_id, table_id, _)) = codec::parse_mvcc_lock_key(&key) && seen.insert((tenant_id, table_id, lock.start_ts)) {
                                let slug = tenants.binary_search_by_key(&tenant_id, |t| t.tenant_id)
                                    .map(|i| tenants[i].slug.clone())
                                    .unwrap_or_else(|_| if tenant_id == simpledb_common::DEFAULT_TENANT_ID { simpledb_common::DEFAULT_TENANT_SLUG.into() } else { String::new() });
                                out.push(mk_pending_lock(tenant_id, slug, table_id, lock.start_ts, lock.primary_key.clone(), lock.primary_partition));
                                when!(out.len() == 128 => break);
                            }
                        }
                    }
                }
                Ok(DistRpcResp::Locks(min, out))
            }
            DistRpcReq::Replay(slug, key, ts) => { let t = resolve_tenant(&rt, &slug).await?; let v = perc().mvcc_get_versioned(t.tenant_id, 0, &key, ts).await?; store.ensure_external_read_durable(store.visible_lsn()).await?; Ok(DistRpcResp::Replay(v)) }
            DistRpcReq::ExecPrewrite(mut r) => {
                chk_gc_sp(store.as_ref(), r.start_ts)?;
                let mut c_ts = HashMap::new();
                let op = match std::mem::replace(&mut r.op, DistWriteOp::RawMutations(Vec::new())) {
                    DistWriteOp::RawMutationsAt(ms) => DistWriteOp::RawMutations(ms.into_iter().map(|(m, ts)| { when!(ts > 0 => { c_ts.entry(m.logical_key.clone()).and_modify(|v: &mut u64| *v = (*v).min(ts)).or_insert(ts); }); m }).collect()),
                    other => other,
                };
                let (t, table_id, aff, muts, _wg) = if r.target.is_decision() {
                    let t = resolve_tenant(&rt, &r.target.tenant).await?;
                    let wg = write_gate(&rt, &t, true).await?;
                    let DistWriteOp::RawMutations(m) = op else { return Err(unsup_err("invalid decision record")); };
                    bail_if!(!valid_decision_muts(&m), unsup_err("invalid decision key"));
                    (t, 0, vec![], m, wg)
                } else {
                    let (t, s) = resolve_tbl(&rt, &r.target).await?;
                    let wg = write_gate(&rt, &t, true).await?;
                    if r.expected_epoch > 0 && let Some(ref p) = s.partition && p.epoch != r.expected_epoch {
                        return Err(stale_ep_err(s.table_id, r.expected_epoch, p.epoch));
                    }
                    let (aff, m, _) = stage_op(&rt, &s, t.tenant_id, r.start_ts, op, &[]).await?;
                    check_dist_quota(&rt, &t, &m)?;
                    (t, s.table_id, aff, m, wg)
                };
                if r.is_1pc {
                    store.lock_table().ok_or(DbError::ReadOnly)?.observe_ts(r.min_commit_ts.saturating_sub(1));
                    let wk = muts.iter().map(|m| m.logical_key.clone()).collect();
                    let cts = perc().commit_1pc_for_partition_at(t.tenant_id, table_id, r.start_ts, r.primary_partition, muts, &c_ts).await?;
                    return Ok(DistRpcResp::Prewritten(cts, Some(cts), aff, wk));
                }
                let pw = perc().prewrite_at(mk_pw_req(t.tenant_id, table_id, r, muts), &c_ts).await?;
                Ok(DistRpcResp::Prewritten(pw.min_commit_ts, None, aff, pw.written_keys))
            }
            DistRpcReq::Commit2pc(t, sts, cts, ks, sync) => { let (ten, tid, _wg) = resolve_id_gated(&rt, &t).await?; perc().commit_2pc(ten.tenant_id, tid, sts, cts, &ks, if sync { Durability::Sync } else { Durability::Async }).await?; Ok(DistRpcResp::Ok(cts, store.visible_lsn())) }
            DistRpcReq::Rollback2pc(t, sts, ks) => { let (ten, tid, _wg) = resolve_id_gated(&rt, &t).await?; perc().rollback_2pc(ten.tenant_id, tid, sts, &ks).await?; let v = store.visible_lsn(); Ok(DistRpcResp::Ok(v, v)) }
            DistRpcReq::CheckTxnStatus(t, pk, sts, caller, rb) => { let (ten, tid, _wg) = resolve_id_gated(&rt, &t).await?; Ok(DistRpcResp::TxnStatus(perc().check_txn_status(ten.tenant_id, tid, &pk, sts, caller, now_unix_ms(), rb).await?)) }
            DistRpcReq::CheckSecondaries(t, sts, ks) => { let (ten, tid, _wg) = resolve_id_gated(&rt, &t).await?; Ok(DistRpcResp::SecondaryCheck(perc().check_secondary_locks(ten.tenant_id, tid, sts, &ks).await?)) }
            DistRpcReq::ResolveLock(t, sts, cts, ks) => { let (ten, tid, _wg) = resolve_id_gated(&rt, &t).await?; Ok(DistRpcResp::Resolved(perc().resolve_lock(ten.tenant_id, tid, sts, cts, &ks).await?)) }
            DistRpcReq::PartialRead(tenant, db, rts, wait_ms, op) => {
                bail_if!(rt.role == NodeRole::Primary && st.is_primary_fenced(&rt), busy_err("primary fenced"));
                if rt.role == NodeRole::Replica {
                    let (dl, mut cur) = (tokio::time::Instant::now() + Duration::from_millis(wait_ms.min(50)), store.safe_ts());
                    while cur < rts && wait_ms > 0 && tokio::time::Instant::now() < dl {
                        tokio::time::sleep(Duration::from_millis(2)).await; cur = store.safe_ts();
                    }
                    bail_if!(cur < rts, DbError::ReplicaStale { local_lsn: cur, required_lsn: rts });
                }
                chk_gc_sp(store.as_ref(), rts)?;
                let resp = dispatch_read_op(&rt, tenant, db, rts, op).await?;
                when!(rt.role == NodeRole::Primary => store.ensure_external_read_durable(store.visible_lsn()).await?); Ok(resp)
            }
        }
    }
    async fn handle_dist_rpc(State(st): State<Arc<AppState>>, h: HeaderMap, body: Body) -> Response {
        let g = header_str(&h, INTERNAL_HDR_TOKEN).or_else(|| extract_bearer_token(&h));
        let auth = match st.auth_cfg.admin_token.as_deref() {
            Some("") => Err(unauth_err("internal RPC disabled: empty admin_token")),
            Some(exp) if !match_secret(Some(exp), g) => Err(unauth_err("invalid internal RPC auth token")),
            None if st.auth_cfg.auth_enabled || st.oidc.is_some() => Err(unauth_err("internal RPC disabled: admin_token required")),
            _ => Ok(()),
        };
        let res: DbResult<DistRpcResp> = match auth {
            Err(e) => Err(e),
            Ok(()) => {
                let b = match crate::server::read_body_limited(body, MAX_DIST_RPC_BYTES as usize).await { Ok(b) => b, Err(code) => return code.into_response() };
                async {
                    let req = bincode_decode_rpc(&b)?;
                    if matches!(&req, DistRpcReq::ExecPrewrite(..) | DistRpcReq::LocalBatch(..) | DistRpcReq::LocalBatchAt(..) | DistRpcReq::LoadGeneration(..)
                        | DistRpcReq::Commit2pc(..) | DistRpcReq::ResolveLock(..) | DistRpcReq::Rollback2pc(..)
                        | DistRpcReq::CheckTxnStatus(..) | DistRpcReq::CheckSecondaries(..))
                        && let Some(p) = &st.current_runtime().primary_storage
                    { p.wait_for_wal_progress().await; }
                    dispatch_rpc(&st, req).await
                }.await
            }
        };
        match bincode::DefaultOptions::new().with_fixint_encoding().with_limit(MAX_DIST_RPC_BYTES).serialize(&res) {
            Ok(bs) => (StatusCode::OK, [(header::CONTENT_TYPE, "application/octet-stream")], bs).into_response(),
            Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, format!("bincode: {e}")).into_response(),
        }
    }
}
