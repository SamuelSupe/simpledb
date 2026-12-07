use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use dashmap::DashMap;
use serde::Serialize;
use simpledb_catalog::{CatalogManager, IndexDef, IndexKind, IndexState, TenantRegistry};
use simpledb_common::codec::{decode_row_cells_bytes, encode_index_prefix, encode_inverted_index_prefix, encode_table_row_prefix, prefix_end};
use simpledb_common::{DbError, DbResult, Durability, IsolationLevel, Lsn, TenantContext, TenantId, short_id};
use simpledb_storage::StorageEngine;
use simpledb_txn::{EphemeralTxGuard, LockMode, TxnManager};
use sqlparser::ast::CreateIndex;

use crate::executor::ExecCtx;
use crate::expr::object_name_last;
use crate::row_io::{build_index_def, decode_row_from_cells, maintain_index_entry};

const BACKFILL_BATCH_SIZE: usize = 256;

#[derive(Debug, Clone, Serialize)]
pub struct IndexBuildJob {
    pub job_id: String, pub tenant_id: TenantId, pub database: String, pub table: String,
    pub index_name: String, pub state: String, pub rows_scanned: u64, pub error: Option<String>,
}
pub type IndexJobRegistry = DashMap<String, IndexBuildJob>;

#[allow(clippy::too_many_arguments)]
pub async fn start_online_create_index(
    engine: Arc<dyn StorageEngine>, txn_mgr: Arc<TxnManager>, catalog: Arc<CatalogManager>,
    tenants: Arc<TenantRegistry>, jobs: Arc<IndexJobRegistry>, tenant: TenantContext,
    database: String, ci: CreateIndex, inverted_index_hint: bool, blob_inline_threshold: usize, async_mode: bool,
) -> DbResult<IndexBuildJob> {
    let tname = object_name_last(&ci.table_name);
    let mut tx_a = EphemeralTxGuard::new(&txn_mgr, txn_mgr.begin_ephemeral(&tenant, IsolationLevel::RepeatableRead, false)?);
    let mut schema = catalog.get_table_for_update(tenant.tenant_id, &database, &tname, &mut tx_a, txn_mgr.lock_manager()).await?.ok_or_else(|| DbError::TableNotFound(tname.clone()))?;
    let idx_name = ci.name.as_ref().map(object_name_last).unwrap_or_else(|| format!("idx_{}", schema.next_index_id));
    if schema.indexes.iter().any(|i| i.name.eq_ignore_ascii_case(&idx_name)) {
        return if ci.if_not_exists { Ok(IndexBuildJob { job_id: "noop".into(), tenant_id: tenant.tenant_id, database, table: tname, index_name: idx_name, state: "ready".into(), rows_scanned: 0, error: None }) }
        else { Err(DbError::IndexExists(idx_name)) };
    }
    let idx = build_index_def(&schema, &ci, inverted_index_hint, IndexState::WriteOnly)?;
    schema.next_index_id += 1; schema.indexes.push(idx.clone());
    catalog.save_table_schema(tenant.tenant_id, &schema, &mut tx_a, txn_mgr.lock_manager()).await?;
    let phase_a_lsn = tx_a.commit(Durability::Sync, None).await?;

    let job_id = short_id("idxjob", 12);
    let initial = IndexBuildJob { job_id: job_id.clone(), tenant_id: tenant.tenant_id, database: database.clone(), table: schema.name.clone(), index_name: idx_name, state: "backfilling".into(), rows_scanned: 0, error: None };
    jobs.insert(job_id.clone(), initial.clone());

    let fut = run_backfill_and_finalize(engine, txn_mgr, catalog, tenants, jobs.clone(), tenant, database, schema.name.clone(), schema.table_id, phase_a_lsn, idx, job_id.clone(), blob_inline_threshold);
    if async_mode { tokio::spawn(async move { let _ = fut.await; }); Ok(initial) }
    else { fut.await?; Ok(jobs.get(&job_id).map(|e| e.value().clone()).unwrap_or(initial)) }
}

#[allow(clippy::too_many_arguments)]
async fn run_backfill_and_finalize(
    engine: Arc<dyn StorageEngine>, txn_mgr: Arc<TxnManager>, catalog: Arc<CatalogManager>,
    tenants: Arc<TenantRegistry>, jobs: Arc<IndexJobRegistry>, tenant: TenantContext,
    database: String, table_name: String, expected_table_id: u32, phase_a_lsn: Lsn,
    idx: IndexDef, job_id: String, blob_inline_threshold: usize,
) -> DbResult<()> {
    let scoped = txn_mgr.scoped_storage(tenant.tenant_id);
    let schema = catalog.get_table_arc(tenant.tenant_id, &database, &table_name, None).await?.ok_or_else(|| DbError::TableNotFound(table_name.clone()))?;
    let pfx = encode_table_row_prefix(tenant.tenant_id, schema.table_id);
    let end = prefix_end(&pfx).unwrap();
    let mut scanned = 0u64;

    let backfill_res: DbResult<()> = async {
        let barrier_deadline = Instant::now() + Duration::from_secs(5);
        while txn_mgr.min_active_snapshot_lsn() < phase_a_lsn {
            if Instant::now() >= barrier_deadline { return Err(DbError::LockWaitTimeout); }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let all_keys: Vec<Bytes> = scoped.scan(&pfx, &end, engine.visible_lsn()).await?.into_iter().map(|(k, _)| k).collect();
        for chunk in all_keys.chunks(BACKFILL_BATCH_SIZE) {
            let mut attempt = 0u32;
            loop {
                let mut tx = EphemeralTxGuard::new(&txn_mgr, txn_mgr.begin_ephemeral(&tenant, IsolationLevel::RepeatableRead, false)?);
                let cur = catalog.get_table_arc(tenant.tenant_id, &database, &table_name, Some(&tx)).await?;
                if !cur.as_ref().is_some_and(|s| s.table_id == expected_table_id && s.columns == schema.columns && s.indexes.iter().any(|i| i.index_id == idx.index_id)) {
                    return Err(DbError::SemanticError(format!("online index build aborted: schema changed on '{table_name}'")));
                }
                let ctx = ExecCtx {
                    engine: &engine, scoped: &scoped, lock_mgr: txn_mgr.lock_manager(), catalog: &catalog,
                    tenants: &tenants, tenant: &tenant, database: &database, snapshot_lsn: tx.read_ts, is_as_of: false,
                    blob_inline_threshold, inverted_index_hint: false, view_depth: 0, trigger_depth: 0,
                };
                let mut chunk_scanned = 0u64;
                let step_res: DbResult<()> = async {
                    for rk in chunk {
                        let Some(raw) = tx.lock_and_get_latest(&engine, &scoped, txn_mgr.lock_manager(), rk.clone(), LockMode::Shared).await? else { continue; };
                        let epk = &rk[pfx.len()..];
                        let row = decode_row_from_cells(&ctx, Some(&tx), &schema, epk, &decode_row_cells_bytes(&raw)?, None, true).await?;
                        maintain_index_entry(&ctx, &mut tx, &schema, &idx, epk, Some(&row), None).await?;
                        chunk_scanned += 1;
                    }
                    Ok(())
                }.await;
                match step_res {
                    Ok(()) => { tx.commit(Durability::Sync, None).await?; scanned += chunk_scanned; break; }
                    Err(e) if matches!(e, DbError::Deadlock | DbError::LockWaitTimeout) && attempt < 3 => { drop(tx); attempt += 1; tokio::time::sleep(Duration::from_millis(20 * u64::from(attempt))).await; }
                    Err(e) => return Err(e),
                }
            }
            if let Some(mut j) = jobs.get_mut(&job_id) { j.rows_scanned = scanned; }
        }
        Ok(())
    }.await;

    let final_res = match backfill_res {
        Ok(()) => async {
            let mut tx_fin = EphemeralTxGuard::new(&txn_mgr, txn_mgr.begin_ephemeral(&tenant, IsolationLevel::RepeatableRead, false)?);
            let Some(mut cur_schema) = catalog.get_table_for_update(tenant.tenant_id, &database, &table_name, &mut tx_fin, txn_mgr.lock_manager()).await? else { return Err(DbError::TableNotFound(table_name.clone())); };
            if cur_schema.table_id != expected_table_id || cur_schema.columns != schema.columns { return Err(DbError::SemanticError(format!("online index finalize aborted: schema changed on '{table_name}'"))); }
            let Some(target) = cur_schema.indexes.iter_mut().find(|i| i.index_id == idx.index_id) else { return Err(DbError::IndexNotFound(idx.name.clone())); };
            target.state = IndexState::Ready;
            catalog.save_table_schema(tenant.tenant_id, &cur_schema, &mut tx_fin, txn_mgr.lock_manager()).await?;
            tx_fin.commit(Durability::Sync, None).await?;
            Ok(())
        }.await,
        Err(e) => Err(e),
    };

    match final_res {
        Ok(()) => { if let Some(mut j) = jobs.get_mut(&job_id) { j.state = "ready".into(); j.rows_scanned = scanned; } Ok(()) }
        Err(e) => {
            if let Ok(raw_tx) = txn_mgr.begin_ephemeral(&tenant, IsolationLevel::RepeatableRead, false) {
                let mut tx_rb = EphemeralTxGuard::new(&txn_mgr, raw_tx);
                if let Some(mut cs) = catalog.get_table_for_update(tenant.tenant_id, &database, &table_name, &mut tx_rb, txn_mgr.lock_manager()).await.ok().flatten() && cs.table_id == expected_table_id {
                    cs.indexes.retain(|i| i.index_id != idx.index_id);
                    let _ = catalog.save_table_schema(tenant.tenant_id, &cs, &mut tx_rb, txn_mgr.lock_manager()).await;
                    let idx_pfx = match idx.kind { IndexKind::Inverted(_) | IndexKind::MultiValued { .. } => encode_inverted_index_prefix(tenant.tenant_id, cs.table_id, idx.index_id), _ => encode_index_prefix(tenant.tenant_id, cs.table_id, idx.index_id) };
                    if let Ok(stale) = tx_rb.scan_snapshot(&engine, &scoped, &idx_pfx, &prefix_end(&idx_pfx).unwrap()).await {
                        for (k, _) in stale { let _ = tx_rb.delete(&engine, &scoped, txn_mgr.lock_manager(), k).await; }
                    }
                }
                let _ = tx_rb.commit(Durability::Sync, None).await;
            }
            if let Some(mut j) = jobs.get_mut(&job_id) { j.state = "failed".into(); j.error = Some(e.to_string()); }
            Err(e)
        }
    }
}
