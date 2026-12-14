use crate::server::{AppState, NodeRuntime};
use crate::tls::build_http_client;
use base64::Engine as _;
use bytes::{BufMut, Bytes, BytesMut};
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use serde_json::json;
use simpledb_catalog::TenantMeta;
use simpledb_common::codec::{NS_TENANT, encode_idem_key, tenant_key_end, tenant_key_prefix};
use simpledb_common::{DbError, DbResult, Durability, Lsn, TenantId, TenantStatus, short_id};
use simpledb_storage::WriteOp;
use std::sync::Arc;
use std::time::{Duration, Instant};
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KvEncoded {
    pub key_b64: String,
    pub val_b64: Option<String>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ImportTenantBatchReq {
    pub meta: TenantMeta,
    pub source_tenant_id: TenantId,
    pub changes: Vec<KvEncoded>,
    #[serde(default)]
    pub activate: bool,
    #[serde(default)]
    pub reset: bool,
    #[serde(default)]
    pub min_lsn: Option<Lsn>,
    #[serde(default)]
    pub job_id: Option<String>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StartMigrationRequest {
    pub tenant_slug: String,
    pub target_cell_id: String,
    pub target_primary_url: String,
    pub router_url: String,
    #[serde(default)]
    pub target_admin_token: Option<String>,
    #[serde(default)]
    pub router_admin_token: Option<String>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MigrationJobStatus {
    pub job_id: String,
    pub tenant_slug: String,
    pub target_cell_id: String,
    pub phase: String,
    pub keys_copied: u64,
    pub delta_applied: u64,
    pub cutover_lsn: Lsn,
    pub error: Option<String>,
}
#[derive(Debug, Clone, Deserialize)]
pub struct PitrCloneRequest {
    pub source_tenant: String,
    pub target_tenant: String,
    pub as_of_lsn: Lsn,
}
pub type MigrationRegistry = DashMap<String, MigrationJobStatus>;
const MAX_MIGRATION_HISTORY: usize = 256;
const MAX_IMPORT_CHUNK_BYTES: usize = 1024 * 1024;
const MAX_IMPORT_CHUNK_ITEMS: usize = 500;
fn next_key(k: &[u8]) -> Bytes {
    let mut b = BytesMut::with_capacity(k.len() + 1);
    b.extend_from_slice(k);
    b.put_u8(0);
    b.freeze()
}
fn prune_migration_registry(registry: &MigrationRegistry) {
    if registry.len() <= MAX_MIGRATION_HISTORY {
        return;
    }
    let mut excess = registry.len().saturating_sub(MAX_MIGRATION_HISTORY);
    let victims: Vec<String> = registry
        .iter()
        .filter(|e| matches!(e.value().phase.as_str(), "completed" | "failed"))
        .map(|e| e.key().clone())
        .collect();
    for k in victims {
        if excess == 0 {
            break;
        }
        if registry.remove(&k).is_some() {
            excess = excess.saturating_sub(1);
        }
    }
}
pub fn remap_tenant_key(key: &[u8], dst_tid: TenantId) -> DbResult<Bytes> {
    if key.len() < 9 || key[0] != NS_TENANT {
        return Err(DbError::Internal("cannot remap non-tenant key".into()));
    }
    let mut out = key.to_vec();
    out[1..9].copy_from_slice(&dst_tid.to_be_bytes());
    Ok(Bytes::from(out))
}
async fn delete_all_tenant_keys(rt: &NodeRuntime, tid: TenantId) -> DbResult<()> {
    let (mut cursor, end) = (tenant_key_prefix(tid), tenant_key_end(tid));
    loop {
        let page = rt
            .sql
            .storage()
            .scan_raw_limit(&cursor, &end, rt.sql.storage().visible_lsn(), 500)
            .await?;
        if page.is_empty() {
            break;
        }
        let (is_last, last_k) = (page.len() < 500, page.last().unwrap().0.clone());
        let dels: Vec<WriteOp> = page
            .into_iter()
            .map(|(k, _)| WriteOp::Delete { key: k })
            .collect();
        rt.sql
            .storage()
            .commit_batch(tid, dels, Durability::Sync)
            .await?;
        if is_last {
            break;
        }
        cursor = next_key(&last_k);
    }
    Ok(())
}
pub(crate) struct ImportLockGuard {
    map: Arc<DashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    key: String,
    guard: Option<tokio::sync::OwnedMutexGuard<()>>,
}
impl Drop for ImportLockGuard {
    fn drop(&mut self) {
        self.guard.take();
        self.map
            .remove_if(&self.key, |_, a| Arc::strong_count(a) <= 1);
    }
}
pub(crate) async fn lock_tenant_import(state: &AppState, slug_lower: &str) -> ImportLockGuard {
    let key = slug_lower.to_string();
    let mut g = ImportLockGuard {
        map: state.import_locks.clone(),
        key: key.clone(),
        guard: None,
    };
    let mu = state
        .import_locks
        .entry(key)
        .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
        .value()
        .clone();
    g.guard = Some(mu.lock_owned().await);
    g
}
pub async fn apply_imported_batch(
    state: &AppState,
    rt: &NodeRuntime,
    req: ImportTenantBatchReq,
) -> DbResult<(TenantId, usize)> {
    let slug_key = req.meta.slug.to_ascii_lowercase();
    let _lock_guard = lock_tenant_import(state, &slug_key).await;
    match req.job_id {
        Some(ref jid) => {
            if req.reset {
                state.import_jobs.insert(slug_key.clone(), jid.clone());
            } else {
                match state.import_jobs.get(&slug_key) {
                    Some(a) if a.value() == jid => {}
                    Some(a) => {
                        return Err(DbError::ServerBusy(format!(
                            "stale migration import job '{jid}' fenced by active job '{}'",
                            a.value()
                        )));
                    }
                    None => {
                        return Err(DbError::ServerBusy(format!(
                            "migration import job '{jid}' has no active reset session (reset=true required)"
                        )));
                    }
                }
            }
        }
        None => {
            if req.reset {
                state.import_jobs.remove(&slug_key);
            } else if let Some(a) = state.import_jobs.get(&slug_key) {
                return Err(DbError::ServerBusy(format!(
                    "untracked migration import rejected while fenced/active job '{}' exists",
                    a.value()
                )));
            }
        }
    }
    let target_meta = rt
        .sql
        .tenants()
        .ensure_imported_tenant(req.meta.clone())
        .await?;
    let (dst_tid, b64, mut ops) = (
        target_meta.tenant_id,
        base64::engine::general_purpose::STANDARD,
        Vec::with_capacity(req.changes.len()),
    );
    // BUG-43e: decode and validate ALL changes BEFORE deleting existing keys on reset!
    for item in req.changes {
        let mapped_k = remap_tenant_key(
            &b64.decode(&item.key_b64)
                .map_err(|e| DbError::Internal(format!("decode key: {e}")))?,
            dst_tid,
        )?;
        match item.val_b64 {
            Some(vb) => ops.push(WriteOp::Put {
                key: mapped_k,
                value: Bytes::from(
                    b64.decode(&vb)
                        .map_err(|e| DbError::Internal(format!("decode val: {e}")))?,
                ),
            }),
            None => ops.push(WriteOp::Delete { key: mapped_k }),
        }
    }
    if req.reset {
        delete_all_tenant_keys(rt, dst_tid).await?;
    }
    let count = ops.len();
    for chunk in ops.chunks(500) {
        rt.sql
            .storage()
            .commit_batch(dst_tid, chunk.to_vec(), Durability::Sync)
            .await?;
    }
    if req.reset || count > 0 {
        rt.sql.catalog().invalidate_tenant_caches(dst_tid);
    }
    if let Some(min_lsn) = req.min_lsn {
        rt.sql.storage().advance_lsn_at_least(min_lsn).await?;
    }
    if req.activate {
        let _ = rt
            .sql
            .tenants()
            .sync_imported_tenant(
                &target_meta.slug,
                req.meta.api_keys,
                req.meta.quota,
                req.meta.rbac_roles,
                TenantStatus::Active,
            )
            .await?;
        state.import_jobs.remove(&slug_key);
        rt.sql.catalog().invalidate_tenant_caches(dst_tid);
        let _ = rt.sql.recover_orphan_write_only_indexes().await;
    }
    if state.import_jobs.len() > 1024 {
        // BUG-84: prune both fenced tombstones and stale migration job entries so import_jobs cannot leak unboundedly.
        let victims: Vec<String> = state
            .import_jobs
            .iter()
            .filter(|e| {
                e.key() != &slug_key
                    && (e.value().starts_with("__fenced_") || e.value().starts_with("mig"))
            })
            .take(512)
            .map(|e| e.key().clone())
            .collect();
        for k in victims {
            state.import_jobs.remove(&k);
        }
    }
    Ok((dst_tid, count))
}
pub async fn clone_tenant_at_lsn(
    rt: Arc<NodeRuntime>,
    req: PitrCloneRequest,
) -> DbResult<(TenantMeta, String, usize)> {
    let (tx, rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let _ = tx.send(clone_tenant_at_lsn_inner(&rt, req).await);
    });
    rx.await
        .map_err(|_| DbError::Internal("pitr clone task terminated unexpectedly".into()))?
}
async fn clone_tenant_at_lsn_inner(
    rt: &NodeRuntime,
    req: PitrCloneRequest,
) -> DbResult<(TenantMeta, String, usize)> {
    let vis = rt.sql.storage().visible_lsn();
    if req.as_of_lsn > vis {
        return Err(DbError::SemanticError(format!(
            "as_of_lsn {} exceeds current visible_lsn {vis}",
            req.as_of_lsn
        )));
    }
    let pin_name = format!("pitr_clone_{}", short_id("pc", 12));
    rt.sql
        .storage()
        .pin_snapshot(pin_name.clone(), req.as_of_lsn)
        .await?;
    let res = async {
        let min_gc = rt.sql.storage().min_retained_gc_ts();
        if req.as_of_lsn < min_gc {
            return Err(DbError::Storage(format!(
                "as_of_lsn {} precedes compacted GC watermark {min_gc}",
                req.as_of_lsn
            )));
        }
        let src = rt
            .sql
            .tenants()
            .get_tenant(&req.source_tenant)
            .await?
            .ok_or_else(|| DbError::TenantNotFound(req.source_tenant.clone()))?;
        let (dst, initial_key) = rt
            .sql
            .tenants()
            .create_tenant_with_status(
                req.target_tenant.clone(),
                Some(src.quota),
                TenantStatus::Suspended,
            )
            .await?;
        let copy_res: DbResult<(TenantMeta, usize)> = async {
            let (mut cursor, end, idem_pfx, mut count) = (
                tenant_key_prefix(src.tenant_id),
                tenant_key_end(src.tenant_id),
                encode_idem_key(src.tenant_id, ""),
                0usize,
            );
            delete_all_tenant_keys(rt, dst.tenant_id).await?;
            loop {
                let page = rt
                    .sql
                    .storage()
                    .scan_raw_limit(&cursor, &end, req.as_of_lsn, 1024)
                    .await?;
                if page.is_empty() {
                    break;
                }
                let (is_last, last_k) = (page.len() < 1024, page.last().unwrap().0.clone());
                let mut ops = Vec::with_capacity(page.len());
                for (k, v) in page {
                    if !k.starts_with(&idem_pfx) {
                        ops.push(WriteOp::Put {
                            key: remap_tenant_key(&k, dst.tenant_id)?,
                            value: v,
                        });
                        count += 1;
                    }
                }
                for chunk in ops.chunks(500) {
                    rt.sql
                        .storage()
                        .commit_batch(dst.tenant_id, chunk.to_vec(), Durability::Sync)
                        .await?;
                }
                if is_last {
                    break;
                }
                cursor = next_key(&last_k);
            }
            if count == 0 {
                return Err(DbError::SemanticError(format!(
                    "source tenant '{}' did not exist or had no data at as_of_lsn {}",
                    req.source_tenant, req.as_of_lsn
                )));
            }
            rt.sql.catalog().invalidate_tenant_caches(dst.tenant_id);
            let meta = rt
                .sql
                .tenants()
                .sync_imported_tenant(
                    &dst.slug,
                    dst.api_keys.clone(),
                    dst.quota.clone(),
                    src.rbac_roles.clone(),
                    TenantStatus::Active,
                )
                .await?;
            let _ = rt.sql.recover_orphan_write_only_indexes().await;
            Ok((meta, count))
        }
        .await;
        match copy_res {
            Ok((m, c)) => Ok((m, initial_key, c)),
            Err(e) => {
                let _ = rt.sql.tenants().delete_tenant(&dst.slug).await;
                Err(e)
            }
        }
    }
    .await;
    let _ = rt.sql.storage().unpin_snapshot(&pin_name).await;
    res
}
struct ActiveMigrationGuard {
    set: Arc<dashmap::DashSet<String>>,
    slug: String,
}
impl Drop for ActiveMigrationGuard {
    fn drop(&mut self) {
        self.set.remove(&self.slug);
    }
}
pub async fn execute_live_migration(
    state: AppState,
    registry: Arc<MigrationRegistry>,
    req: StartMigrationRequest,
) -> DbResult<MigrationJobStatus> {
    let (tx, rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let _ = tx.send(execute_live_migration_inner(state, registry, req).await);
    });
    rx.await
        .map_err(|_| DbError::Internal("migration task terminated unexpectedly".into()))?
}
async fn execute_live_migration_inner(
    state: AppState,
    registry: Arc<MigrationRegistry>,
    req: StartMigrationRequest,
) -> DbResult<MigrationJobStatus> {
    if req.target_cell_id.eq_ignore_ascii_case(&state.cell_id) {
        return Err(DbError::SemanticError(format!(
            "cannot migrate tenant '{}' to its own cell '{}'",
            req.tenant_slug, state.cell_id
        )));
    }
    let (rt, slug_key) = (
        state.current_runtime(),
        req.tenant_slug.to_ascii_lowercase(),
    );
    // BUG-84: serialize migration admission with handle_delete_tenant via lock_tenant_import.
    let (_mig_guard, src_meta) = {
        let _imp_guard = lock_tenant_import(&state, &slug_key).await;
        if !state.active_migrations.insert(slug_key.clone()) {
            return Err(DbError::ServerBusy(format!(
                "migration already in progress for tenant '{}'",
                req.tenant_slug
            )));
        }
        let mig_guard = ActiveMigrationGuard {
            set: state.active_migrations.clone(),
            slug: slug_key,
        };
        let src_meta = rt
            .sql
            .tenants()
            .get_tenant(&req.tenant_slug)
            .await?
            .ok_or_else(|| DbError::TenantNotFound(req.tenant_slug.clone()))?;
        if src_meta.status != TenantStatus::Active {
            return Err(DbError::SemanticError(format!(
                "cannot start live migration for tenant '{}' with status {:?} (must be Active)",
                req.tenant_slug, src_meta.status
            )));
        }
        (mig_guard, src_meta)
    };
    let (orig_status, job_id) = (src_meta.status, short_id("mig", 12));
    let mut status = MigrationJobStatus {
        job_id: job_id.clone(),
        tenant_slug: req.tenant_slug.clone(),
        target_cell_id: req.target_cell_id.clone(),
        phase: "snapshot_copy".into(),
        keys_copied: 0,
        delta_applied: 0,
        cutover_lsn: 0,
        error: None,
    };
    prune_migration_registry(&registry);
    registry.insert(job_id.clone(), status.clone());
    let (pin_name, snap_lsn, mut status_mutated) = (
        format!("migration_{job_id}"),
        rt.sql.storage().visible_lsn(),
        false,
    );
    // BUG-43d: record failure in migration registry even if pin_snapshot fails.
    let (pinned, outcome) = match rt
        .sql
        .storage()
        .pin_snapshot(pin_name.clone(), snap_lsn)
        .await
    {
        Err(e) => (false, Err(e)),
        Ok(()) => (
            true,
            if snap_lsn < rt.sql.storage().min_retained_gc_ts() {
                Err(DbError::Storage(format!(
                    "migration snapshot {snap_lsn} precedes compacted GC watermark {}",
                    rt.sql.storage().min_retained_gc_ts()
                )))
            } else {
                run_migration_stages(
                    &state,
                    &rt,
                    &src_meta,
                    &req,
                    snap_lsn,
                    &mut status,
                    &registry,
                    &mut status_mutated,
                )
                .await
            },
        ),
    };
    if pinned {
        let _ = rt.sql.storage().unpin_snapshot(&pin_name).await;
    }
    match outcome {
        Ok(()) => {
            status.phase = "completed".into();
            registry.insert(job_id, status.clone());
            prune_migration_registry(&registry);
            state.diagnostics.record_audit(
                "tenant.migrate",
                "admin",
                Some(req.tenant_slug),
                &req.target_cell_id,
                "ok",
                format!(
                    "job={} keys={} delta={} cutover_lsn={}",
                    status.job_id, status.keys_copied, status.delta_applied, status.cutover_lsn
                ),
            );
            Ok(status)
        }
        Err(e) => {
            if status_mutated {
                let _ = rt
                    .sql
                    .tenants()
                    .update_tenant(&req.tenant_slug, Some(orig_status), None)
                    .await;
                if orig_status == TenantStatus::Active {
                    let _ = rt.sql.recover_orphan_write_only_indexes().await;
                }
            }
            status.phase = "failed".into();
            status.error = Some(e.to_string());
            registry.insert(job_id, status);
            prune_migration_registry(&registry);
            Err(e)
        }
    }
}
async fn try_suspend_target(
    client: &reqwest::Client,
    target_base: &str,
    slug: &str,
    tok: Option<&str>,
) -> bool {
    let mut rb = client
        .patch(format!(
            "{}/v1/admin/tenants/{slug}",
            target_base.trim_end_matches('/')
        ))
        .timeout(Duration::from_secs(3))
        .json(&json!({ "status": "suspended" }));
    if let Some(t) = tok {
        rb = rb.header("authorization", format!("Bearer {t}"));
    }
    rb.send()
        .await
        .is_ok_and(|r| r.status().is_success() || r.status() == reqwest::StatusCode::NOT_FOUND)
}
#[allow(clippy::too_many_arguments)]
async fn push_chunks(
    client: &reqwest::Client,
    url: &str,
    token: Option<&str>,
    job_id: &str,
    meta: &TenantMeta,
    items: Vec<KvEncoded>,
    reset_first: bool,
    activate_last: bool,
    min_lsn: Option<Lsn>,
) -> DbResult<()> {
    let send_one = |changes: Vec<KvEncoded>, reset: bool, activate: bool, lsn_opt: Option<Lsn>| {
        let mut rb =
            client
                .post(url)
                .timeout(Duration::from_secs(30))
                .json(&ImportTenantBatchReq {
                    meta: meta.clone(),
                    source_tenant_id: meta.tenant_id,
                    changes,
                    activate,
                    reset,
                    min_lsn: lsn_opt,
                    job_id: Some(job_id.to_string()),
                });
        if let Some(tok) = token {
            rb = rb.header("authorization", format!("Bearer {tok}"));
        }
        rb.send()
    };
    if items.is_empty() {
        let resp = send_one(Vec::new(), reset_first, activate_last, min_lsn)
            .await
            .map_err(|e| DbError::Internal(format!("migration push failed: {e}")))?;
        return if resp.status().is_success() {
            Ok(())
        } else {
            Err(DbError::Internal(format!(
                "migration target import HTTP {}",
                resp.status()
            )))
        };
    }
    let (mut batches, mut cur, mut cur_bytes) = (Vec::new(), Vec::new(), 0usize);
    for item in items {
        let est = item.key_b64.len() + item.val_b64.as_ref().map_or(0, String::len) + 48;
        if !cur.is_empty()
            && (cur.len() >= MAX_IMPORT_CHUNK_ITEMS || cur_bytes + est > MAX_IMPORT_CHUNK_BYTES)
        {
            batches.push(std::mem::take(&mut cur));
            cur_bytes = 0;
        }
        cur_bytes += est;
        cur.push(item);
    }
    if !cur.is_empty() {
        batches.push(cur);
    }
    let total = batches.len();
    for (i, chunk) in batches.into_iter().enumerate() {
        let is_last = i + 1 == total;
        let resp = send_one(
            chunk,
            reset_first && i == 0,
            activate_last && is_last,
            is_last.then_some(min_lsn).flatten(),
        )
        .await
        .map_err(|e| DbError::Internal(format!("migration chunk push failed: {e}")))?;
        if !resp.status().is_success() {
            return Err(DbError::Internal(format!(
                "migration target import HTTP {}",
                resp.status()
            )));
        }
    }
    Ok(())
}
#[allow(clippy::too_many_arguments)]
async fn run_migration_stages(
    state: &AppState,
    rt: &NodeRuntime,
    src_meta: &TenantMeta,
    req: &StartMigrationRequest,
    snap_lsn: Lsn,
    status: &mut MigrationJobStatus,
    registry: &MigrationRegistry,
    status_mutated: &mut bool,
) -> DbResult<()> {
    let (client, b64) = (
        build_http_client(state.client_tls.as_ref(), 8, 5)?,
        base64::engine::general_purpose::STANDARD,
    );
    let (prefix, end, import_url, tok) = (
        tenant_key_prefix(src_meta.tenant_id),
        tenant_key_end(src_meta.tenant_id),
        format!(
            "{}/internal/tenant/import",
            req.target_primary_url.trim_end_matches('/')
        ),
        req.target_admin_token.as_deref(),
    );
    let (job_id, mut cursor, mut page_idx) = (status.job_id.clone(), prefix.clone(), 0usize);
    loop {
        let page = rt
            .sql
            .storage()
            .scan_raw_limit(&cursor, &end, snap_lsn, 500)
            .await?;
        if page.is_empty() {
            if page_idx == 0 {
                push_chunks(
                    &client,
                    &import_url,
                    tok,
                    &job_id,
                    src_meta,
                    Vec::new(),
                    true,
                    false,
                    None,
                )
                .await?;
            }
            break;
        }
        let (is_last, last_k) = (page.len() < 500, page.last().unwrap().0.clone());
        let enc: Vec<KvEncoded> = page
            .into_iter()
            .map(|(k, v)| KvEncoded {
                key_b64: b64.encode(&k),
                val_b64: Some(b64.encode(&v)),
            })
            .collect();
        status.keys_copied += enc.len() as u64;
        push_chunks(
            &client,
            &import_url,
            tok,
            &job_id,
            src_meta,
            enc,
            page_idx == 0,
            false,
            None,
        )
        .await?;
        registry.insert(job_id.clone(), status.clone());
        page_idx += 1;
        if is_last {
            break;
        }
        cursor = next_key(&last_k);
    }
    status.phase = "incremental_catchup".into();
    registry.insert(job_id.clone(), status.clone());
    let mut synced_lsn = snap_lsn;
    for _ in 0..3 {
        let cur = rt.sql.storage().visible_lsn();
        if cur <= synced_lsn {
            break;
        }
        let deltas: Vec<KvEncoded> = rt
            .sql
            .storage()
            .scan_changes_since(&prefix, &end, synced_lsn, cur)
            .await?
            .into_iter()
            .map(|(k, v)| KvEncoded {
                key_b64: b64.encode(&k),
                val_b64: v.map(|b| b64.encode(&b)),
            })
            .collect();
        if !deltas.is_empty() {
            status.delta_applied += deltas.len() as u64;
            push_chunks(
                &client,
                &import_url,
                tok,
                &job_id,
                src_meta,
                deltas,
                false,
                false,
                None,
            )
            .await?;
        }
        synced_lsn = cur;
    }
    status.phase = "freeze_and_cutover".into();
    registry.insert(job_id.clone(), status.clone());
    rt.sql
        .tenants()
        .update_tenant(
            &req.tenant_slug,
            Some(TenantStatus::MigratingReadOnly),
            None,
        )
        .await?;
    *status_mutated = true;
    let drain_deadline = Instant::now() + Duration::from_secs(2);
    while rt
        .sql
        .txn_manager()
        .active_tenant_rw_txn_count(src_meta.tenant_id)
        > 0
        && Instant::now() < drain_deadline
    {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let _freeze = rt
        .sql
        .txn_manager()
        .freeze_tenant_writes(src_meta.tenant_id)
        .await;
    if rt
        .sql
        .txn_manager()
        .active_tenant_rw_txn_count(src_meta.tenant_id)
        > 0
    {
        return Err(DbError::ServerBusy(format!(
            "migration drain timed out: active transactions remain on '{}'",
            req.tenant_slug
        )));
    }
    let (fresh_meta, final_lsn) = (
        rt.sql
            .tenants()
            .get_tenant(&req.tenant_slug)
            .await?
            .ok_or_else(|| DbError::TenantNotFound(req.tenant_slug.clone()))?,
        rt.sql.storage().visible_lsn(),
    );
    let final_deltas: Vec<KvEncoded> = rt
        .sql
        .storage()
        .scan_changes_since(&prefix, &end, synced_lsn, final_lsn)
        .await?
        .into_iter()
        .map(|(k, v)| KvEncoded {
            key_b64: b64.encode(&k),
            val_b64: v.map(|b| b64.encode(&b)),
        })
        .collect();
    status.delta_applied += final_deltas.len() as u64;
    if !final_deltas.is_empty() {
        push_chunks(
            &client,
            &import_url,
            tok,
            &job_id,
            &fresh_meta,
            final_deltas,
            false,
            false,
            None,
        )
        .await?;
    }
    if let Err(act_err) = push_chunks(
        &client,
        &import_url,
        tok,
        &job_id,
        &fresh_meta,
        Vec::new(),
        false,
        true,
        Some(final_lsn),
    )
    .await
    {
        if !try_suspend_target(&client, &req.target_primary_url, &req.tenant_slug, tok).await {
            *status_mutated = false;
            return Err(DbError::Internal(format!(
                "migration target activation failed ({act_err}) and target suspension could not be confirmed; source '{}' left in MigratingReadOnly pending reconciliation",
                req.tenant_slug
            )));
        }
        return Err(act_err);
    }
    let mut r_rb = client
        .put(format!(
            "{}/v1/router/tenants/{}/cell",
            req.router_url.trim_end_matches('/'),
            req.tenant_slug
        ))
        .timeout(Duration::from_secs(5))
        .json(&json!({ "cell_id": req.target_cell_id }));
    if let Some(ref rtok) = req.router_admin_token {
        r_rb = r_rb.header("authorization", format!("Bearer {rtok}"));
    }
    let r_resp = r_rb.send().await;
    let (mut cutover_confirmed, mut definitely_not_cutover) = (
        r_resp.as_ref().is_ok_and(|r| r.status().is_success()),
        r_resp.as_ref().is_ok_and(|r| r.status().is_client_error()),
    );
    if !cutover_confirmed && !definitely_not_cutover {
        let mut topo_rb = client
            .get(format!(
                "{}/v1/router/topology",
                req.router_url.trim_end_matches('/')
            ))
            .timeout(Duration::from_secs(3));
        if let Some(ref rtok) = req.router_admin_token {
            topo_rb = topo_rb.header("authorization", format!("Bearer {rtok}"));
        }
        if let Ok(tr) = topo_rb.send().await
            && tr.status().is_success()
            && let Ok(val) = tr.json::<serde_json::Value>().await
        {
            if val
                .get("tenant_bindings")
                .and_then(|m| m.get(&req.tenant_slug))
                .and_then(|v| v.as_str())
                == Some(req.target_cell_id.as_str())
            {
                cutover_confirmed = true;
            } else {
                definitely_not_cutover = true;
            }
        }
    }
    if !cutover_confirmed {
        let target_suspended =
            try_suspend_target(&client, &req.target_primary_url, &req.tenant_slug, tok).await;
        if !(definitely_not_cutover && target_suspended) {
            *status_mutated = false;
            return Err(DbError::Internal(format!(
                "router cutover outcome or target suspension could not be confirmed (not_cutover={definitely_not_cutover}, target_suspended={target_suspended}); source '{}' left in MigratingReadOnly pending reconciliation",
                req.tenant_slug
            )));
        }
        return match r_resp {
            Ok(r) => Err(DbError::Internal(format!(
                "router cutover HTTP {}",
                r.status()
            ))),
            Err(e) => Err(DbError::Internal(format!("router cutover failed: {e}"))),
        };
    }
    *status_mutated = false;
    let mut last_err = None;
    for attempt in 0..5u32 {
        match rt
            .sql
            .tenants()
            .update_tenant(&req.tenant_slug, Some(TenantStatus::Suspended), None)
            .await
        {
            Ok(_) => {
                last_err = None;
                break;
            }
            Err(e) => {
                last_err = Some(e);
                if attempt + 1 < 5 {
                    tokio::time::sleep(Duration::from_millis(50u64 << attempt)).await;
                }
            }
        }
    }
    if let Some(e) = last_err {
        return Err(DbError::Internal(format!(
            "router cutover succeeded, but failed to suspend source tenant '{}': {e}",
            req.tenant_slug
        )));
    }
    status.cutover_lsn = final_lsn;
    Ok(())
}
