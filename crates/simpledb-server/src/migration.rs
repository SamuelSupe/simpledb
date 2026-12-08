use std::sync::Arc; use std::time::{Duration, Instant}; use base64::Engine as _; use bytes::{BufMut, Bytes, BytesMut}; use dashmap::DashMap;
use serde::{Deserialize, Serialize}; use serde_json::json; use simpledb_catalog::TenantMeta;
use simpledb_common::codec::{NS_TENANT, encode_idem_key, tenant_key_end, tenant_key_prefix};
use simpledb_common::{DbError, DbResult, Durability, Lsn, TenantId, TenantStatus, short_id}; use simpledb_storage::WriteOp;
use crate::server::{AppState, NodeRuntime}; use crate::tls::build_http_client;
#[derive(Debug, Clone, Serialize, Deserialize)] pub struct KvEncoded { pub key_b64: String, pub val_b64: Option<String> }
#[derive(Debug, Clone, Serialize, Deserialize)] pub struct ImportTenantBatchReq {
    pub meta: TenantMeta, pub source_tenant_id: TenantId, pub changes: Vec<KvEncoded>,
    #[serde(default)] pub activate: bool, #[serde(default)] pub reset: bool, }
#[derive(Debug, Clone, Serialize, Deserialize)] pub struct StartMigrationRequest {
    pub tenant_slug: String, pub target_cell_id: String, pub target_primary_url: String, pub router_url: String,
    #[serde(default)] pub target_admin_token: Option<String>, #[serde(default)] pub router_admin_token: Option<String>, }
#[derive(Debug, Clone, Serialize, Deserialize)] pub struct MigrationJobStatus {
    pub job_id: String, pub tenant_slug: String, pub target_cell_id: String, pub phase: String,
    pub keys_copied: u64, pub delta_applied: u64, pub cutover_lsn: Lsn, pub error: Option<String>, }
#[derive(Debug, Clone, Deserialize)] pub struct PitrCloneRequest { pub source_tenant: String, pub target_tenant: String, pub as_of_lsn: Lsn }
pub type MigrationRegistry = DashMap<String, MigrationJobStatus>;
pub fn remap_tenant_key(key: &[u8], dst_tid: TenantId) -> DbResult<Bytes> {
    if key.len() < 9 || key[0] != NS_TENANT { return Err(DbError::Internal("cannot remap non-tenant key".into())); }
    let mut out = key.to_vec(); out[1..9].copy_from_slice(&dst_tid.to_be_bytes()); Ok(Bytes::from(out)) }
pub async fn apply_imported_batch(rt: &NodeRuntime, req: ImportTenantBatchReq) -> DbResult<(TenantId, usize)> {
    let target_meta = rt.sql.tenants().ensure_imported_tenant(req.meta.clone()).await?;
    let (dst_tid, b64, mut ops) = (target_meta.tenant_id, base64::engine::general_purpose::STANDARD, Vec::with_capacity(req.changes.len()));
    if req.reset { let (p, e) = (tenant_key_prefix(dst_tid), tenant_key_end(dst_tid));
        let dels: Vec<WriteOp> = rt.sql.storage().scan_raw(&p, &e, rt.sql.storage().visible_lsn()).await?.into_iter().map(|(k, _)| WriteOp::Delete { key: k }).collect();
        for chunk in dels.chunks(500) { rt.sql.storage().commit_batch(dst_tid, chunk.to_vec(), Durability::Sync).await?; } }
    for item in req.changes {
        let mapped_k = remap_tenant_key(&b64.decode(&item.key_b64).map_err(|e| DbError::Internal(format!("decode key: {e}")))?, dst_tid)?;
        match item.val_b64 {
            Some(vb) => ops.push(WriteOp::Put { key: mapped_k, value: Bytes::from(b64.decode(&vb).map_err(|e| DbError::Internal(format!("decode val: {e}")))?) }),
            None => ops.push(WriteOp::Delete { key: mapped_k }), } } let count = ops.len();
    for chunk in ops.chunks(500) { rt.sql.storage().commit_batch(dst_tid, chunk.to_vec(), Durability::Sync).await?; }
    if req.reset || count > 0 { rt.sql.catalog().invalidate_tenant_caches(dst_tid); }
    if req.activate {
        let _ = rt.sql.tenants().sync_imported_tenant(&target_meta.slug, req.meta.api_keys, req.meta.quota, TenantStatus::Active).await?;
        rt.sql.catalog().invalidate_tenant_caches(dst_tid); } Ok((dst_tid, count)) }
pub async fn clone_tenant_at_lsn(rt: &NodeRuntime, req: PitrCloneRequest) -> DbResult<(TenantMeta, String, usize)> {
    let vis = rt.sql.storage().visible_lsn();
    if req.as_of_lsn > vis { return Err(DbError::SemanticError(format!("as_of_lsn {} exceeds current visible_lsn {vis}", req.as_of_lsn))); }
    let pin_name = format!("pitr_clone_{}", short_id("pc", 12)); rt.sql.storage().pin_snapshot(pin_name.clone(), req.as_of_lsn).await?;
    let res = async { let min_gc = rt.sql.storage().min_retained_gc_ts();
        if req.as_of_lsn < min_gc { return Err(DbError::Storage(format!("as_of_lsn {} precedes compacted GC watermark {min_gc}", req.as_of_lsn))); }
        let src_meta = rt.sql.tenants().get_tenant(&req.source_tenant).await?.ok_or_else(|| DbError::TenantNotFound(req.source_tenant.clone()))?;
        let (dst_meta, initial_key) = rt.sql.tenants().create_tenant(req.target_tenant.clone(), Some(src_meta.quota)).await?;
        let _ = rt.sql.tenants().update_tenant(&dst_meta.slug, Some(TenantStatus::Suspended), None).await;
        let copy_res: DbResult<usize> = async {
            let (prefix, end, idem_prefix) = (tenant_key_prefix(src_meta.tenant_id), tenant_key_end(src_meta.tenant_id), encode_idem_key(src_meta.tenant_id, ""));
            let rows = rt.sql.storage().scan_raw(&prefix, &end, req.as_of_lsn).await?;
            let (dst_p, dst_e) = (tenant_key_prefix(dst_meta.tenant_id), tenant_key_end(dst_meta.tenant_id));
            let dels: Vec<WriteOp> = rt.sql.storage().scan_raw(&dst_p, &dst_e, rt.sql.storage().visible_lsn()).await?.into_iter().map(|(k, _)| WriteOp::Delete { key: k }).collect();
            for chunk in dels.chunks(500) { rt.sql.storage().commit_batch(dst_meta.tenant_id, chunk.to_vec(), Durability::Sync).await?; }
            let (mut ops, mut count): (Vec<WriteOp>, usize) = (Vec::with_capacity(rows.len()), 0);
            for (k, v) in rows {
            if !k.starts_with(&idem_prefix) { ops.push(WriteOp::Put { key: remap_tenant_key(&k, dst_meta.tenant_id)?, value: v }); count += 1; }
            } for chunk in ops.chunks(500) { rt.sql.storage().commit_batch(dst_meta.tenant_id, chunk.to_vec(), Durability::Sync).await?; }
            rt.sql.catalog().invalidate_tenant_caches(dst_meta.tenant_id); Ok(count) }.await; match copy_res {
            Ok(count) => Ok((rt.sql.tenants().update_tenant(&dst_meta.slug, Some(TenantStatus::Active), None).await?, initial_key, count)),
            Err(e) => { let _ = rt.sql.tenants().delete_tenant(&dst_meta.slug).await; Err(e) } } }.await;
    let _ = rt.sql.storage().unpin_snapshot(&pin_name).await; res }
struct ActiveMigrationGuard { set: Arc<dashmap::DashSet<String>>, slug: String }
impl Drop for ActiveMigrationGuard { fn drop(&mut self) { self.set.remove(&self.slug); } }
pub async fn execute_live_migration(state: AppState, registry: Arc<MigrationRegistry>, req: StartMigrationRequest) -> DbResult<MigrationJobStatus> {
    let (rt, slug_key) = (state.current_runtime(), req.tenant_slug.to_ascii_lowercase());
    if !state.active_migrations.insert(slug_key.clone()) { return Err(DbError::ServerBusy(format!("migration already in progress for tenant '{}'", req.tenant_slug))); }
    let _mig_guard = ActiveMigrationGuard { set: state.active_migrations.clone(), slug: slug_key };
    let src_meta = rt.sql.tenants().get_tenant(&req.tenant_slug).await?.ok_or_else(|| DbError::TenantNotFound(req.tenant_slug.clone()))?;
    let (orig_status, job_id) = (src_meta.status, short_id("mig", 12));
    let mut status = MigrationJobStatus { job_id: job_id.clone(), tenant_slug: req.tenant_slug.clone(), target_cell_id: req.target_cell_id.clone(), phase: "snapshot_copy".into(), keys_copied: 0, delta_applied: 0, cutover_lsn: 0, error: None };
    registry.insert(job_id.clone(), status.clone());
    let (pin_name, snap_lsn, mut status_mutated) = (format!("migration_{job_id}"), rt.sql.storage().visible_lsn(), false);
    rt.sql.storage().pin_snapshot(pin_name.clone(), snap_lsn).await?;
    let outcome = if snap_lsn < rt.sql.storage().min_retained_gc_ts() {
        Err(DbError::Storage(format!("migration snapshot {snap_lsn} precedes compacted GC watermark {}", rt.sql.storage().min_retained_gc_ts())))
    } else {
        run_migration_stages(&state, &rt, &src_meta, &req, snap_lsn, &mut status, &registry, &mut status_mutated).await
    };
    let _ = rt.sql.storage().unpin_snapshot(&pin_name).await; match outcome { Ok(()) => {
            status.phase = "completed".into(); registry.insert(job_id, status.clone());
            state.diagnostics.record_audit("tenant.migrate", "admin", Some(req.tenant_slug), &req.target_cell_id, "ok", format!("job={} keys={} delta={} cutover_lsn={}", status.job_id, status.keys_copied, status.delta_applied, status.cutover_lsn));
            Ok(status) } Err(e) => {
            if status_mutated { let _ = rt.sql.tenants().update_tenant(&req.tenant_slug, Some(orig_status), None).await; }
            status.phase = "failed".into(); status.error = Some(e.to_string()); registry.insert(job_id, status); Err(e) } } }
async fn push_chunks(client: &reqwest::Client, url: &str, token: Option<&str>, meta: &TenantMeta, items: Vec<KvEncoded>, reset_first: bool, activate_last: bool) -> DbResult<()> {
    let send_one = |changes: Vec<KvEncoded>, reset: bool, activate: bool| {
        let mut rb = client.post(url).timeout(Duration::from_secs(30)).json(&ImportTenantBatchReq { meta: meta.clone(), source_tenant_id: meta.tenant_id, changes, activate, reset });
        if let Some(tok) = token { rb = rb.header("authorization", format!("Bearer {tok}")); } rb.send() }; if items.is_empty() {
        let resp = send_one(Vec::new(), reset_first, activate_last).await.map_err(|e| DbError::Internal(format!("migration push failed: {e}")))?;
        return if resp.status().is_success() { Ok(()) } else { Err(DbError::Internal(format!("migration target import HTTP {}", resp.status()))) };
        } let total = items.len().div_ceil(500); for (i, chunk) in items.chunks(500).enumerate() {
        let resp = send_one(chunk.to_vec(), reset_first && i == 0, activate_last && i + 1 == total).await.map_err(|e| DbError::Internal(format!("migration chunk push failed: {e}")))?;
        if !resp.status().is_success() { return Err(DbError::Internal(format!("migration target import HTTP {}", resp.status()))); } }
    Ok(()) }
#[allow(clippy::too_many_arguments)]
async fn run_migration_stages(state: &AppState, rt: &NodeRuntime, src_meta: &TenantMeta, req: &StartMigrationRequest, snap_lsn: Lsn, status: &mut MigrationJobStatus, registry: &MigrationRegistry, status_mutated: &mut bool) -> DbResult<()> {
    let (client, b64) = (build_http_client(state.client_tls.as_ref(), 8, 5)?, base64::engine::general_purpose::STANDARD);
    let (prefix, end, import_url, tok) = (tenant_key_prefix(src_meta.tenant_id), tenant_key_end(src_meta.tenant_id), format!("{}/internal/tenant/import", req.target_primary_url.trim_end_matches('/')), req.target_admin_token.as_deref());
    let (mut cursor, mut page_idx) = (prefix.clone(), 0usize); loop {
        let page = rt.sql.storage().scan_raw_limit(&cursor, &end, snap_lsn, 500).await?; if page.is_empty() {
            if page_idx == 0 { push_chunks(&client, &import_url, tok, src_meta, Vec::new(), true, false).await?; } break; }
        let (is_last, last_k) = (page.len() < 500, page.last().unwrap().0.clone());
        let snap_encoded: Vec<KvEncoded> = page.into_iter().map(|(k, v)| KvEncoded { key_b64: b64.encode(&k), val_b64: Some(b64.encode(&v)) }).collect();
        status.keys_copied += snap_encoded.len() as u64;
        push_chunks(&client, &import_url, tok, src_meta, snap_encoded, page_idx == 0, false).await?;
        registry.insert(status.job_id.clone(), status.clone()); page_idx += 1; if is_last { break; }
        let mut next_cur = BytesMut::with_capacity(last_k.len() + 1);
        next_cur.extend_from_slice(&last_k); next_cur.put_u8(0); cursor = next_cur.freeze(); }
    status.phase = "incremental_catchup".into(); registry.insert(status.job_id.clone(), status.clone()); let mut synced_lsn = snap_lsn;
    for _ in 0..3 { let cur = rt.sql.storage().visible_lsn(); if cur <= synced_lsn { break; }
        let deltas: Vec<KvEncoded> = rt.sql.storage().scan_changes_since(&prefix, &end, synced_lsn, cur).await?.into_iter().map(|(k, v)| KvEncoded { key_b64: b64.encode(&k), val_b64: v.map(|b| b64.encode(&b)) }).collect();
        if !deltas.is_empty() { status.delta_applied += deltas.len() as u64; push_chunks(&client, &import_url, tok, src_meta, deltas, false, false).await?; }
        synced_lsn = cur; } status.phase = "freeze_and_cutover".into(); registry.insert(status.job_id.clone(), status.clone());
    rt.sql.tenants().update_tenant(&req.tenant_slug, Some(TenantStatus::MigratingReadOnly), None).await?; *status_mutated = true;
    let drain_deadline = Instant::now() + Duration::from_secs(2);
    while rt.sql.txn_manager().active_tenant_rw_txn_count(src_meta.tenant_id) > 0 && Instant::now() < drain_deadline { tokio::time::sleep(Duration::from_millis(5)).await; }
    let _freeze = rt.sql.txn_manager().freeze_tenant_writes(src_meta.tenant_id).await;
    if rt.sql.txn_manager().active_tenant_rw_txn_count(src_meta.tenant_id) > 0 { return Err(DbError::ServerBusy(format!("migration drain timed out: active transactions remain on '{}'", req.tenant_slug))); }
    let (fresh_meta, final_lsn) = (rt.sql.tenants().get_tenant(&req.tenant_slug).await?.ok_or_else(|| DbError::TenantNotFound(req.tenant_slug.clone()))?, rt.sql.storage().visible_lsn());
    let final_deltas: Vec<KvEncoded> = rt.sql.storage().scan_changes_since(&prefix, &end, synced_lsn, final_lsn).await?.into_iter().map(|(k, v)| KvEncoded { key_b64: b64.encode(&k), val_b64: v.map(|b| b64.encode(&b)) }).collect();
    status.delta_applied += final_deltas.len() as u64;
    push_chunks(&client, &import_url, tok, &fresh_meta, final_deltas, false, true).await?;
    let mut r_rb = client.put(format!("{}/v1/router/tenants/{}/cell", req.router_url.trim_end_matches('/'), req.tenant_slug)).timeout(Duration::from_secs(5)).json(&json!({ "cell_id": req.target_cell_id }));
    if let Some(ref rtok) = req.router_admin_token { r_rb = r_rb.header("authorization", format!("Bearer {rtok}")); }
    let r_resp = r_rb.send().await; if !r_resp.as_ref().is_ok_and(|r| r.status().is_success()) {
        let mut s_rb = client.patch(format!("{}/v1/admin/tenants/{}", req.target_primary_url.trim_end_matches('/'), req.tenant_slug)).timeout(Duration::from_secs(3)).json(&json!({ "status": "suspended" }));
        if let Some(t) = tok { s_rb = s_rb.header("authorization", format!("Bearer {t}")); } let _ = s_rb.send().await;
        return match r_resp { Ok(r) => Err(DbError::Internal(format!("router cutover HTTP {}", r.status()))), Err(e) => Err(DbError::Internal(format!("router cutover failed: {e}"))) };
        } *status_mutated = false; let _ = rt.sql.tenants().update_tenant(&req.tenant_slug, Some(TenantStatus::Suspended), None).await;
    status.cutover_lsn = final_lsn; Ok(()) }
