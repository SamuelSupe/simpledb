use std::sync::Arc; use std::time::{Duration, Instant}; use bytes::{BufMut, Bytes, BytesMut}; use dashmap::DashMap; use serde::Serialize;
use simpledb_catalog::{CatalogManager, IndexDef, IndexKind, IndexState, TenantRegistry};
use simpledb_common::codec::{decode_row_cells_bytes, encode_index_prefix, encode_inverted_index_prefix, encode_table_row_prefix, prefix_end};
use simpledb_common::{ApiKeyRole, DbError, DbResult, Durability, IsolationLevel, Lsn, TenantContext, TenantId, TenantStatus, short_id};
use simpledb_storage::StorageEngine; use simpledb_txn::{EphemeralTxGuard, LockMode, TxnManager}; use sqlparser::ast::CreateIndex;
use crate::executor::ExecCtx; use crate::expr::object_name_last;
use crate::row_io::{build_index_def, decode_row_from_cells, maintain_index_entry}; const BACKFILL_BATCH_SIZE: usize = 256;
#[derive(Debug, Clone, Serialize)] pub struct IndexBuildJob {
    pub job_id: String, pub tenant_id: TenantId, pub database: String, pub table: String,
    pub index_name: String, pub state: String, pub rows_scanned: u64, pub error: Option<String>, }
pub type IndexJobRegistry = DashMap<String, IndexBuildJob>;
#[allow(clippy::too_many_arguments)] pub async fn start_online_create_index(
engine: Arc<dyn StorageEngine>, txn_mgr: Arc<TxnManager>, catalog: Arc<CatalogManager>,
tenants: Arc<TenantRegistry>, jobs: Arc<IndexJobRegistry>, tenant: TenantContext,
database: String, ci: CreateIndex, inverted_index_hint: bool, blob_inline_threshold: usize, async_mode: bool,
idempotency: Option<(String, Bytes)>, ) -> DbResult<IndexBuildJob> { let tname = object_name_last(&ci.table_name);
    let (schema, idx_name, idx, phase_a_lsn) = { let _wgate = txn_mgr.acquire_tenant_write_gate(tenant.tenant_id).await;
        ensure_tenant_active(&tenants, &tenant).await?;
        let mut tx_a = EphemeralTxGuard::new(&txn_mgr, txn_mgr.begin_ephemeral(&tenant, IsolationLevel::RepeatableRead, false)?);
        let mut schema = catalog.get_table_for_update(tenant.tenant_id, &database, &tname, &mut tx_a, txn_mgr.lock_manager()).await?.ok_or_else(|| DbError::TableNotFound(tname.clone()))?;
        let idx_name = ci.name.as_ref().map(object_name_last).unwrap_or_else(|| format!("idx_{}", schema.next_index_id));
        if schema.indexes.iter().any(|i| i.name.eq_ignore_ascii_case(&idx_name)) {
            return if ci.if_not_exists { Ok(IndexBuildJob { job_id: "noop".into(), tenant_id: tenant.tenant_id, database, table: tname, index_name: idx_name, state: "ready".into(), rows_scanned: 0, error: None }) } else { Err(DbError::IndexExists(idx_name)) };
            } let idx = build_index_def(&schema, &ci, inverted_index_hint, IndexState::WriteOnly)?;
        schema.next_index_id += 1; schema.indexes.push(idx.clone());
        catalog.save_table_schema(tenant.tenant_id, &schema, &mut tx_a, txn_mgr.lock_manager()).await?;
        let lsn = tx_a.commit(Durability::Sync, async_mode.then_some(()).and(idempotency.clone())).await?; (schema, idx_name, idx, lsn) };
    let job_id = short_id("idxjob", 12);
    let initial = IndexBuildJob { job_id: job_id.clone(), tenant_id: tenant.tenant_id, database: database.clone(), table: schema.name.clone(), index_name: idx_name, state: "backfilling".into(), rows_scanned: 0, error: None };
    jobs.insert(job_id.clone(), initial.clone());
    if jobs.len() > 256 {
        let done_ids: Vec<String> = jobs.iter().filter(|e| e.value().state != "backfilling").map(|e| e.key().clone()).take(jobs.len().saturating_sub(128)).collect();
        for did in done_ids { jobs.remove(&did); }
    }
    let fut = run_backfill_and_finalize(engine, txn_mgr, catalog, tenants, jobs.clone(), tenant, database, schema.name.clone(), schema.table_id, phase_a_lsn, idx, job_id.clone(), blob_inline_threshold, (!async_mode).then_some(idempotency).flatten());
    if async_mode {
        tokio::spawn(async move { let _ = fut.await; });
        Ok(initial)
    } else {
        let (ack_tx, ack_rx) = tokio::sync::oneshot::channel();
        tokio::spawn(async move { let _ = ack_tx.send(fut.await); });
        ack_rx.await.map_err(|_| DbError::Internal("online index build task aborted".into()))??;
        Ok(jobs.get(&job_id).map(|e| e.value().clone()).unwrap_or(initial))
    }
    }
async fn ensure_tenant_active(tenants: &TenantRegistry, tenant: &TenantContext) -> DbResult<()> {
    if let Some(m) = tenants.get_tenant_arc(&tenant.tenant_slug).await? && m.status != TenantStatus::Active {
        return Err(DbError::ServerBusy(format!("online index build aborted: tenant '{}' is no longer active", tenant.tenant_slug))); }
    Ok(()) }
#[allow(clippy::too_many_arguments)] async fn run_backfill_and_finalize(
engine: Arc<dyn StorageEngine>, txn_mgr: Arc<TxnManager>, catalog: Arc<CatalogManager>,
tenants: Arc<TenantRegistry>, jobs: Arc<IndexJobRegistry>, tenant: TenantContext,
database: String, table_name: String, expected_table_id: u32, phase_a_lsn: Lsn,
idx: IndexDef, job_id: String, blob_inline_threshold: usize, final_idem: Option<(String, Bytes)>, ) -> DbResult<()> {
    let scoped = txn_mgr.scoped_storage(tenant.tenant_id);
    let mut scanned = 0u64;
    let mut schema_opt: Option<Arc<simpledb_catalog::TableSchema>> = None;
    let backfill_res: DbResult<()> = async {
        let schema = catalog.get_table_arc(tenant.tenant_id, &database, &table_name, None).await?.ok_or_else(|| DbError::TableNotFound(table_name.clone()))?;
        if schema.table_id != expected_table_id {
            return Err(DbError::SemanticError(format!("online index build aborted: table '{table_name}' was replaced")));
        }
        schema_opt = Some(schema.clone());
        let pfx = encode_table_row_prefix(tenant.tenant_id, schema.table_id);
        let end = prefix_end(&pfx).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while txn_mgr.min_active_rw_snapshot_lsn_for_tenant(tenant.tenant_id) < phase_a_lsn { if Instant::now() >= deadline { return Err(DbError::LockWaitTimeout); }
            tokio::time::sleep(Duration::from_millis(5)).await; } let mut cursor = pfx.clone(); loop {
            let chunk: Vec<Bytes> = scoped.scan_limit(&cursor, &end, engine.visible_lsn(), BACKFILL_BATCH_SIZE).await?.into_iter().map(|(k, _)| k).collect();
            if chunk.is_empty() { break; }
            let (is_last, last_key, mut attempt) = (chunk.len() < BACKFILL_BATCH_SIZE, chunk.last().unwrap().clone(), 0u32); loop {
            let _wgate = txn_mgr.acquire_tenant_write_gate(tenant.tenant_id).await; ensure_tenant_active(&tenants, &tenant).await?;
            let mut tx = EphemeralTxGuard::new(&txn_mgr, txn_mgr.begin_ephemeral(&tenant, IsolationLevel::RepeatableRead, false)?);
            let cur = catalog.get_table_for_dml(tenant.tenant_id, &database, &table_name, &mut tx, txn_mgr.lock_manager()).await?;
            if !cur.as_ref().is_some_and(|s| s.table_id == expected_table_id && s.columns == schema.columns && s.indexes.iter().any(|i| i.index_id == idx.index_id)) {
            return Err(DbError::SemanticError(format!("online index build aborted: schema changed on '{table_name}'"))); }
            let qos = crate::qos::QueryQos::new(&tenant, Duration::from_secs(300), Arc::new(std::sync::atomic::AtomicU64::new(0)));
            let ctx = ExecCtx { engine: &engine, scoped: &scoped, lock_mgr: txn_mgr.lock_manager(), catalog: &catalog, tenants: &tenants, tenant: &tenant, database: &database, snapshot_lsn: tx.read_ts, is_as_of: false, blob_inline_threshold, inverted_index_hint: false, view_depth: 0, trigger_depth: 0, qos: &qos, auto_analyze: None };
            let mut chunk_scanned = 0u64; let step: DbResult<()> = async { for rk in &chunk {
            let Some(raw) = tx.lock_and_get_latest(&engine, &scoped, txn_mgr.lock_manager(), rk.clone(), LockMode::Shared).await? else { continue; };
            let epk = &rk[pfx.len()..];
            let row = decode_row_from_cells(&ctx, Some(&tx), &schema, epk, &decode_row_cells_bytes(&raw)?, None, true).await?;
            maintain_index_entry(&ctx, &mut tx, &schema, &idx, epk, Some(&row), None).await?; chunk_scanned += 1; } Ok(()) }.await;
            match step { Ok(()) => { tx.commit(Durability::Sync, None).await?; scanned += chunk_scanned; break; }
            Err(e) if matches!(e, DbError::Deadlock | DbError::LockWaitTimeout | DbError::WriteConflict(_)) && attempt < 3 => { drop(tx); attempt += 1; tokio::time::sleep(Duration::from_millis(20 * u64::from(attempt))).await; }
            Err(e) => return Err(e), } }
            if let Some(mut j) = jobs.get_mut(&job_id) { j.rows_scanned = scanned; }
            if is_last { break; }
            let mut nc = BytesMut::with_capacity(last_key.len() + 1); nc.extend_from_slice(&last_key); nc.put_u8(0); cursor = nc.freeze(); }
        Ok(()) }.await; let final_res = match backfill_res { Ok(()) => async {
            let schema = schema_opt.as_ref().ok_or_else(|| DbError::TableNotFound(table_name.clone()))?;
            let _wgate = txn_mgr.acquire_tenant_write_gate(tenant.tenant_id).await; ensure_tenant_active(&tenants, &tenant).await?;
            let mut tx_fin = EphemeralTxGuard::new(&txn_mgr, txn_mgr.begin_ephemeral(&tenant, IsolationLevel::RepeatableRead, false)?);
            let mut cs = catalog.get_table_for_update(tenant.tenant_id, &database, &table_name, &mut tx_fin, txn_mgr.lock_manager()).await?.ok_or_else(|| DbError::TableNotFound(table_name.clone()))?;
            if cs.table_id != expected_table_id || cs.columns != schema.columns { return Err(DbError::SemanticError(format!("online index finalize aborted: schema changed on '{table_name}'"))); }
            cs.indexes.iter_mut().find(|i| i.index_id == idx.index_id).ok_or_else(|| DbError::IndexNotFound(idx.name.clone()))?.state = IndexState::Ready;
            catalog.save_table_schema(tenant.tenant_id, &cs, &mut tx_fin, txn_mgr.lock_manager()).await?;
            tx_fin.commit(Durability::Sync, final_idem).await?; Ok(()) }.await, Err(e) => Err(e), }; match final_res {
        Ok(()) => { if let Some(mut j) = jobs.get_mut(&job_id) { j.state = "ready".into(); j.rows_scanned = scanned; } Ok(()) } Err(e) => {
            let _wgate = txn_mgr.acquire_tenant_write_gate(tenant.tenant_id).await;
            if ensure_tenant_active(&tenants, &tenant).await.is_ok() && let Ok(raw_tx) = txn_mgr.begin_ephemeral(&tenant, IsolationLevel::RepeatableRead, false) {
            let mut tx_rb = EphemeralTxGuard::new(&txn_mgr, raw_tx);
            let rb_table_name = match catalog.get_table_for_update(tenant.tenant_id, &database, &table_name, &mut tx_rb, txn_mgr.lock_manager()).await.ok().flatten() {
                Some(cs) if cs.table_id == expected_table_id => Some(cs),
                _ => match catalog.list_tables(tenant.tenant_id, &database, Some(&tx_rb)).await.ok().and_then(|ts| ts.into_iter().find(|t| t.table_id == expected_table_id)) {
                    Some(renamed) => catalog.get_table_for_update(tenant.tenant_id, &database, &renamed.name, &mut tx_rb, txn_mgr.lock_manager()).await.ok().flatten().filter(|cs| cs.table_id == expected_table_id),
                    None => None,
                },
            };
            if let Some(mut cs) = rb_table_name {
            cs.indexes.retain(|i| i.index_id != idx.index_id);
            let _ = catalog.save_table_schema(tenant.tenant_id, &cs, &mut tx_rb, txn_mgr.lock_manager()).await;
            let idx_pfx = match idx.kind { IndexKind::Inverted(_) | IndexKind::MultiValued { .. } => encode_inverted_index_prefix(tenant.tenant_id, cs.table_id, idx.index_id), _ => encode_index_prefix(tenant.tenant_id, cs.table_id, idx.index_id) };
            if let Ok(stale) = tx_rb.scan_at(&scoped, &idx_pfx, &prefix_end(&idx_pfx).unwrap(), engine.visible_lsn()).await {
            for (k, _) in stale { let _ = tx_rb.delete(&engine, &scoped, txn_mgr.lock_manager(), k).await; } } }
            let _ = tx_rb.commit(Durability::Sync, None).await; }
            if let Some(mut j) = jobs.get_mut(&job_id) { j.state = "failed".into(); j.error = Some(e.to_string()); } Err(e) } } }
pub async fn recover_orphan_write_only_indexes(engine: Arc<dyn StorageEngine>, txn_mgr: Arc<TxnManager>, catalog: Arc<CatalogManager>, tenants: Arc<TenantRegistry>, jobs: Arc<IndexJobRegistry>, blob_inline_threshold: usize) -> DbResult<usize> {
    if engine.is_read_only() { return Ok(0); } let metas = tenants.list_tenants().await?;
    let tcs: Vec<TenantContext> = if metas.is_empty() { vec![TenantContext::default_tenant()] } else {
        metas.into_iter().filter(|m| m.status == TenantStatus::Active).map(|m| TenantContext { tenant_id: m.tenant_id, tenant_slug: m.slug, role: ApiKeyRole::ReadWrite, quota: m.quota, migrating_read_only: false, ..TenantContext::default_tenant() }).collect()
        }; let (mut recovered, phase_a_lsn) = (0usize, engine.visible_lsn()); for tc in tcs {
        for db in catalog.list_databases(tc.tenant_id, None).await? { for tbl in catalog.list_tables(tc.tenant_id, &db.name, None).await? {
            for idx in tbl.indexes.iter().filter(|i| i.state == IndexState::WriteOnly).cloned() {
            if jobs.iter().any(|j| { let v = j.value(); v.tenant_id == tc.tenant_id && v.database.eq_ignore_ascii_case(&db.name) && v.table.eq_ignore_ascii_case(&tbl.name) && v.index_name.eq_ignore_ascii_case(&idx.name) && v.state == "backfilling" }) { continue; }
            let job_id = short_id("idxrec", 12);
            jobs.insert(job_id.clone(), IndexBuildJob { job_id: job_id.clone(), tenant_id: tc.tenant_id, database: db.name.clone(), table: tbl.name.clone(), index_name: idx.name.clone(), state: "backfilling".into(), rows_scanned: 0, error: None });
            let fut = run_backfill_and_finalize(engine.clone(), txn_mgr.clone(), catalog.clone(), tenants.clone(), jobs.clone(), tc.clone(), db.name.clone(), tbl.name.clone(), tbl.table_id, phase_a_lsn, idx, job_id, blob_inline_threshold, None);
            tokio::spawn(async move { let _ = fut.await; }); recovered += 1; } } } } Ok(recovered) }
