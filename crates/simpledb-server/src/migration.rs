use crate::server::{AppState, NodeRuntime};
use crate::tls::{build_http_client, wait_shutdown};
use crate::{MapLockGuard, busy_err, int_err, lock_map_key, next_key_after};
use crate::{sem_err, sto_err, with_bearer};
use base64::{Engine as _, engine::general_purpose::STANDARD as B64};
use bytes::Bytes;
use dashmap::DashMap;
use serde_json::json;
use simpledb_catalog::TenantMeta;
use simpledb_common::codec::{
    NS_TENANT, encode_idem_key, is_mvcc_lock_key, tenant_key_end, tenant_key_prefix,
};
use simpledb_common::{DbError, DbResult, Durability, Lsn, TenantId, TenantStatus, short_id};
use simpledb_storage::{StorageEngine, WriteOp};
use std::future::Future;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::{Duration, Instant};
use tokio::sync::{Notify, watch};

dto! {
    pub struct KvEncoded { pub key_b64: String, pub val_b64: Option<String> }
    pub struct ImportTenantBatchReq { pub meta: TenantMeta, pub source_tenant_id: TenantId, pub changes: Vec<KvEncoded>, #[serde(default)] pub activate: bool, #[serde(default)] pub reset: bool, pub min_lsn: Option<Lsn>, pub job_id: Option<String> }
    pub struct StartMigrationRequest { pub tenant_slug: String, pub target_cell_id: String, pub target_primary_url: String, pub router_url: String, pub target_admin_token: Option<String>, pub router_admin_token: Option<String> }
    pub struct MigrationJobStatus { pub job_id: String, pub tenant_slug: String, pub target_cell_id: String, pub phase: String, pub keys_copied: u64, pub delta_applied: u64, pub cutover_lsn: Lsn, pub error: Option<String> }
    pub struct PitrCloneRequest { pub source_tenant: String, pub target_tenant: String, pub as_of_lsn: Lsn }
}
structs! {
    struct ImportPusher<'a> { client: &'a reqwest::Client, url: String, tok: Option<&'a str>, job_id: &'a str }
}

pub type MigrationRegistry = DashMap<String, MigrationJobStatus>;
pub(crate) type ImportLockGuard = MapLockGuard<String>;
struct ActiveMigrationGuard(Arc<dashmap::DashSet<String>>, String);
impl Drop for ActiveMigrationGuard {
    fns! { fn drop(&mut self) { self.0.remove(&self.1); } }
}
struct DetachedGuard(Arc<(AtomicUsize, Notify)>);
impl Drop for DetachedGuard {
    fns! { fn drop(&mut self) { self.0.0.fetch_sub(1, Ordering::SeqCst); self.0.1.notify_waiters(); } }
}

fn prune_map<V>(map: &DashMap<String, V>, take: usize, pred: impl Fn(&str, &V) -> bool) {
    let victims: Vec<_> = map
        .iter()
        .filter(|e| pred(e.key(), e.value()))
        .take(take)
        .map(|e| e.key().clone())
        .collect();
    for k in victims {
        map.remove(&k);
    }
}
const IMPORT_JOB_IDLE_TTL: Duration = Duration::from_secs(3600);
fns! {
    pub(crate) fn check_gc_watermark(lsn: Lsn, min_gc: Lsn) -> DbResult<()> {
        bail_if!(lsn < min_gc, sto_err(format!("as_of_lsn {lsn} precedes compacted GC watermark {min_gc} (historical MVCC versions were pruned)")));
        Ok(())
    }
    fn check_shutdown(sd: &watch::Receiver<bool>, lbl: &str) -> DbResult<()> {
        bail_if!(*sd.borrow(), busy_err(format!("{lbl} aborted: node shutting down")));
        Ok(())
    }
    pub(crate) fn prune_fenced_import_jobs(s: &AppState, keep: Option<&str>) {
        // SRV-P1-4 + V8: Prune `__fenced_*` tombstones when oversized, plus stale entries idle > 1h.
        if s.import_jobs.is_empty() { return; }
        let now = Instant::now();
        let stale = |k: &str, (_, ts): &(String, Instant)| keep.is_none_or(|kp| k != kp) && now.saturating_duration_since(*ts) >= IMPORT_JOB_IDLE_TTL;
        if s.import_jobs.len() > 1024 {
            prune_map(&s.import_jobs, 512, |k, e| keep.is_none_or(|kp| k != kp) && (e.0.starts_with("__fenced_") || stale(k, e)));
        } else {
            prune_map(&s.import_jobs, 128, stale);
        }
    }
    fn prune_migration_registry(reg: &MigrationRegistry) {
        let excess = reg.len().saturating_sub(256);
        if excess == 0 { return; }
        prune_map(reg, excess, |_, v| matches!(v.phase.as_str(), "completed" | "failed"));
    }
    pub fn remap_tenant_key(key: &[u8], dst_tid: TenantId) -> DbResult<Bytes> {
        bail_if!(key.len() < 9 || key[0] != NS_TENANT, int_err("cannot remap non-tenant key"));
        let mut out = key.to_vec();
        out[1..9].copy_from_slice(&dst_tid.to_be_bytes());
        Ok(Bytes::from(out))
    }
    fn kv_enc(k: &[u8], v: Option<&[u8]>) -> KvEncoded { KvEncoded { key_b64: B64.encode(k), val_b64: v.map(|b| B64.encode(b)) } }
    fn mk_mig_status(job_id: &str, req: &StartMigrationRequest) -> MigrationJobStatus {
        MigrationJobStatus { job_id: job_id.into(), tenant_slug: req.tenant_slug.clone(), target_cell_id: req.target_cell_id.clone(), phase: "snapshot_copy".into(), keys_copied: 0, delta_applied: 0, cutover_lsn: 0, error: None }
    }
    fn mk_imp_req(meta: &TenantMeta, changes: Vec<KvEncoded>, flags: (bool, bool, Option<Lsn>), jid: &str) -> ImportTenantBatchReq {
        ImportTenantBatchReq { meta: meta.clone(), source_tenant_id: meta.tenant_id, changes, reset: flags.0, activate: flags.1, min_lsn: flags.2, job_id: Some(jid.into()) }
    }
    fn chunk_kv_items(items: Vec<KvEncoded>) -> Vec<Vec<KvEncoded>> {
        let (mut batches, mut cur, mut bytes) = (Vec::new(), Vec::new(), 0usize);
        for item in items {
            let est = item.key_b64.len() + item.val_b64.as_ref().map_or(0, String::len) + 48;
            if !cur.is_empty() && (cur.len() >= 500 || bytes + est > 1024 * 1024) { batches.push(std::mem::take(&mut cur)); bytes = 0; }
            bytes += est;
            cur.push(item);
        }
        when!(!cur.is_empty() => batches.push(cur));
        batches
    }
    fn decode_import_ops(changes: Vec<KvEncoded>, dst_tid: TenantId) -> DbResult<Vec<WriteOp>> {
        let b64 = |s: &str, l: &str| B64.decode(s).map_err(|e| int_err(format!("decode {l}: {e}")));
        let mut ops = Vec::with_capacity(changes.len());
        for item in changes {
            let key = remap_tenant_key(&b64(&item.key_b64, "key")?, dst_tid)?;
            ops.push(match item.val_b64 { Some(vb) => WriteOp::Put { key, value: Bytes::from(b64(&vb, "val")?) }, None => WriteOp::Delete { key } });
        }
        Ok(ops)
    }
}
afns! {
    async fn commit_chunks(st: &Arc<dyn StorageEngine>, tid: TenantId, ops: &[WriteOp]) -> DbResult<()> {
        for chunk in ops.chunks(500) { st.commit_batch(tid, chunk.to_vec(), Durability::Sync).await?; }
        Ok(())
    }
    async fn delete_all_tenant_keys(rt: &NodeRuntime, tid: TenantId) -> DbResult<()> {
        let st = rt.sql.storage();
        scan_tenant_pages(st, tid, st.visible_lsn(), 500, |_, page| async move {
            st.commit_batch(tid, page.into_iter().map(|(key, _)| WriteOp::Delete { key }).collect(), Durability::Sync).await?;
            Ok(())
        }).await?;
        Ok(())
    }
    pub(crate) async fn lock_tenant_import(state: &AppState, slug_lower: &str) -> ImportLockGuard {
        lock_map_key(&state.import_locks, slug_lower.to_string()).await
    }
    pub async fn clone_tenant_at_lsn(state: &AppState, rt: Arc<NodeRuntime>, req: PitrCloneRequest) -> DbResult<(TenantMeta, String, usize)> {
        let (sd, sd_in) = (state.shutdown_rx.clone(), state.shutdown_rx.clone());
        spawn_detached("pitr clone", sd, state.detached_ops.clone(), async move { clone_tenant_at_lsn_inner(&rt, &sd_in, req).await }).await
    }
    pub async fn execute_live_migration(state: AppState, reg: Arc<MigrationRegistry>, req: StartMigrationRequest) -> DbResult<MigrationJobStatus> {
        let (sd, ops) = (state.shutdown_rx.clone(), state.detached_ops.clone());
        spawn_detached("migration", sd, ops, execute_live_migration_inner(state, reg, req)).await
    }
    async fn try_suspend_target(cli: &reqwest::Client, base: &str, slug: &str, tok: Option<&str>) -> bool {
        let url = format!("{}/v1/admin/tenants/{slug}", base.trim_end_matches('/'));
        let rb = cli.patch(url).timeout(Duration::from_secs(3)).json(&json!({"status": "suspended"}));
        with_bearer(rb, tok).send().await.is_ok_and(|r| r.status().is_success() || r.status() == reqwest::StatusCode::NOT_FOUND)
    }
}
pub(crate) async fn with_pinned_snapshot<T>(
    st: &Arc<dyn StorageEngine>,
    pin: String,
    lsn: Lsn,
    fut: impl Future<Output = DbResult<T>>,
) -> DbResult<T> {
    st.pin_snapshot(pin.clone(), lsn).await?;
    let res = match check_gc_watermark(lsn, st.min_retained_gc_ts()) {
        Ok(()) => fut.await,
        Err(e) => Err(e),
    };
    let _ = st.unpin_snapshot(&pin).await;
    res
}
async fn spawn_detached<T: Send + 'static>(
    lbl: &str,
    mut sd: watch::Receiver<bool>,
    ops: Arc<(AtomicUsize, Notify)>,
    fut: impl Future<Output = DbResult<T>> + Send + 'static,
) -> DbResult<T> {
    check_shutdown(&sd, lbl)?;
    ops.0.fetch_add(1, Ordering::SeqCst);
    let guard = DetachedGuard(ops);
    let (tx, rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let _g = guard;
        let _ = tx.send(fut.await);
    });
    tokio::select! {
        res = rx => res.map_err(|_| int_err(format!("{lbl} task terminated unexpectedly")))?,
        _ = wait_shutdown(&mut sd) => Err(busy_err(format!("{lbl} aborted: node shutting down"))),
    }
}
async fn scan_tenant_pages<F, Fut>(
    st: &Arc<dyn StorageEngine>,
    tid: TenantId,
    lsn: Lsn,
    limit: usize,
    mut on_page: F,
) -> DbResult<usize>
where
    F: FnMut(usize, Vec<(Bytes, Bytes)>) -> Fut,
    Fut: Future<Output = DbResult<()>>,
{
    let (mut cur, end, mut idx) = (tenant_key_prefix(tid), tenant_key_end(tid), 0usize);
    loop {
        let page = st.scan_raw_limit(&cur, &end, lsn, limit).await?;
        ret_if!(page.is_empty(), Ok(idx));
        let (last, last_k) = (page.len() < limit, page.last().unwrap().0.clone());
        on_page(idx, page).await?;
        idx += 1;
        ret_if!(last, Ok(idx));
        cur = next_key_after(&[], &last_k);
    }
}

afns! {
    pub async fn apply_imported_batch(state: &AppState, rt: &NodeRuntime, req: ImportTenantBatchReq) -> DbResult<(TenantId, usize)> {
        let sk = req.meta.slug.to_ascii_lowercase();
        let _lg = lock_tenant_import(state, &sk).await;
        let now = Instant::now();
        match (&req.job_id, req.reset) {
            (Some(jid), true) => { state.import_jobs.insert(sk.clone(), (jid.clone(), now)); }
            (Some(jid), false) => match state.import_jobs.get_mut(&sk) {
                Some(mut a) if a.value().0 == *jid => { a.value_mut().1 = now; }
                Some(a) => return Err(busy_err(format!("stale import job '{jid}' fenced by '{}'", a.value().0))),
                None => return Err(busy_err(format!("import job '{jid}' has no active reset session"))),
            },
            (None, true) => { state.import_jobs.remove(&sk); }
            (None, false) => if let Some(a) = state.import_jobs.get(&sk) { return Err(busy_err(format!("untracked import rejected while '{}' active", a.value().0))); },
        }
        let meta = rt.sql.tenants().ensure_imported_tenant(req.meta.clone()).await?;
        let dst_tid = meta.tenant_id;
        let ops = decode_import_ops(req.changes, dst_tid)?;
        let _reset_freeze = if req.reset {
            rt.sql.cancel_tenant_index_jobs(dst_tid);
            rt.sql.txn_manager().abort_tenant_txns(dst_tid).await;
            let freeze = rt.sql.txn_manager().freeze_tenant_writes(dst_tid).await;
            rt.sql.txn_manager().abort_tenant_txns(dst_tid).await;
            state.dump_sessions.close_tenant_sessions(rt, dst_tid).await;
            rt.sql.remove_tenant_sessions(dst_tid);
            delete_all_tenant_keys(rt, dst_tid).await?;
            if let Some(lt) = rt.sql.storage().lock_table() {
                lt.clear_tenant(dst_tid);
            }
            Some(freeze)
        } else {
            None
        };
        let count = ops.len();
        commit_chunks(rt.sql.storage(), dst_tid, &ops).await?;
        if let Some(lt) = rt.sql.storage().lock_table() {
            for op in ops.iter().filter(|o| is_mvcc_lock_key(o.key())) {
                lt.apply_wal_lock_op(op.key(), match op { WriteOp::Put { value, .. } => Some(value), WriteOp::Delete { .. } => None });
            }
        }
        when!(req.reset || count > 0 => rt.sql.catalog().invalidate_tenant_caches(dst_tid));
        if let Some(lsn) = req.min_lsn { rt.sql.storage().advance_lsn_at_least(lsn).await?; }
        drop(_reset_freeze);
        if req.activate {
            rt.sql.tenants().sync_imported_tenant(&meta.slug, req.meta.api_keys, req.meta.quota, req.meta.rbac_roles, TenantStatus::Active).await?;
            state.import_jobs.remove(&sk);
            rt.sql.catalog().invalidate_tenant_caches(dst_tid);
            let _ = rt.sql.recover_orphan_write_only_indexes().await;
        }
        prune_fenced_import_jobs(state, Some(&sk));
        Ok((dst_tid, count))
    }
    async fn clone_tenant_at_lsn_inner(rt: &NodeRuntime, sd: &watch::Receiver<bool>, req: PitrCloneRequest) -> DbResult<(TenantMeta, String, usize)> {
        check_shutdown(sd, "pitr clone")?;
        let vis = rt.sql.storage().visible_lsn();
        bail_if!(req.as_of_lsn > vis, sem_err(format!("as_of_lsn {} exceeds current visible_lsn {vis}", req.as_of_lsn)));
        let pin = format!("pitr_clone_{}", short_id("pc", 12));
        with_pinned_snapshot(rt.sql.storage(), pin, req.as_of_lsn, async {
            let src = rt.sql.tenants().get_tenant(&req.source_tenant).await?.ok_or_else(|| DbError::TenantNotFound(req.source_tenant.clone()))?;
            let (dst, key) = rt.sql.tenants().create_tenant_with_status(req.target_tenant.clone(), Some(src.quota), TenantStatus::Suspended).await?;
            let copy: DbResult<(TenantMeta, usize)> = async {
                let (idem_pfx, st, dtid, mut count) = (encode_idem_key(src.tenant_id, ""), rt.sql.storage(), dst.tenant_id, 0usize);
                delete_all_tenant_keys(rt, dtid).await?;
                scan_tenant_pages(st, src.tenant_id, req.as_of_lsn, 1024, |_, page| {
                    let ops = check_shutdown(sd, "pitr clone").and_then(|()| {
                        page.into_iter().filter(|(k, _)| !k.starts_with(&idem_pfx) && !is_mvcc_lock_key(k)).map(|(k, v)| Ok(WriteOp::Put { key: remap_tenant_key(&k, dtid)?, value: v })).collect::<DbResult<Vec<_>>>()
                    });
                    if let Ok(ref v) = ops { count += v.len(); }
                    async move { commit_chunks(st, dtid, &ops?).await }
                }).await?;
                check_shutdown(sd, "pitr clone")?;
                bail_if!(count == 0, sem_err(format!("source tenant '{}' had no data at {}", req.source_tenant, req.as_of_lsn)));
                rt.sql.catalog().invalidate_tenant_caches(dtid);
                let m = rt.sql.tenants().sync_imported_tenant(&dst.slug, dst.api_keys.clone(), dst.quota.clone(), src.rbac_roles.clone(), TenantStatus::Active).await?;
                let _ = rt.sql.recover_orphan_write_only_indexes().await;
                Ok((m, count))
            }.await;
            match copy { Ok((m, c)) => Ok((m, key, c)), Err(e) => { let _ = rt.sql.tenants().delete_tenant(&dst.slug).await; Err(e) } }
        }).await
    }
    async fn execute_live_migration_inner(state: AppState, reg: Arc<MigrationRegistry>, req: StartMigrationRequest) -> DbResult<MigrationJobStatus> {
        check_shutdown(&state.shutdown_rx, "migration")?;
        bail_if!(req.target_cell_id.eq_ignore_ascii_case(&state.cell_id), sem_err(format!("cannot migrate tenant '{}' to its own cell '{}'", req.tenant_slug, state.cell_id)));
        let (rt, sk) = (state.current_runtime(), req.tenant_slug.to_ascii_lowercase());
        let (_mg, src_meta) = {
            let _imp = lock_tenant_import(&state, &sk).await;
            bail_if!(!state.active_migrations.insert(sk.clone()), busy_err(format!("migration already in progress for '{}'", req.tenant_slug)));
            let g = ActiveMigrationGuard(state.active_migrations.clone(), sk);
            let m = rt.sql.tenants().get_tenant(&req.tenant_slug).await?.ok_or_else(|| DbError::TenantNotFound(req.tenant_slug.clone()))?;
            bail_if!(m.status != TenantStatus::Active, sem_err(format!("cannot migrate '{}' with status {:?} (must be Active)", req.tenant_slug, m.status)));
            (g, m)
        };
        let (orig_status, job_id) = (src_meta.status, short_id("mig", 12));
        let mut status = mk_mig_status(&job_id, &req);
        prune_migration_registry(&reg);
        reg.insert(job_id.clone(), status.clone());
        let (snap_lsn, mut mutated, pin) = (rt.sql.storage().visible_lsn(), false, format!("migration_{job_id}"));
        let outcome = with_pinned_snapshot(rt.sql.storage(), pin, snap_lsn, async {
            run_migration_stages((&state, &rt, &src_meta, &req), (snap_lsn, &mut status, &reg, &mut mutated)).await
        }).await;
        match outcome {
            Ok(()) => {
                status.phase = "completed".into();
                reg.insert(job_id, status.clone());
                prune_migration_registry(&reg);
                let det = format!("job={} keys={} delta={} cutover_lsn={}", status.job_id, status.keys_copied, status.delta_applied, status.cutover_lsn);
                state.diagnostics.record_audit("tenant.migrate", "admin", Some(req.tenant_slug), &req.target_cell_id, "ok", det);
                Ok(status)
            }
            Err(e) => {
                if mutated {
                    let _ = rt.sql.tenants().update_tenant(&req.tenant_slug, Some(orig_status), None).await;
                    if orig_status == TenantStatus::Active { let _ = rt.sql.recover_orphan_write_only_indexes().await; }
                }
                (status.phase, status.error) = ("failed".into(), Some(e.to_string()));
                reg.insert(job_id, status);
                prune_migration_registry(&reg);
                Err(e)
            }
        }
    }
}

impl ImportPusher<'_> {
    afns! {
        async fn send_one(&self, meta: &TenantMeta, changes: Vec<KvEncoded>, flags: (bool, bool, Option<Lsn>)) -> DbResult<()> {
            let rb = self.client.post(&self.url).timeout(Duration::from_secs(30)).json(&mk_imp_req(meta, changes, flags, self.job_id));
            let resp = with_bearer(rb, self.tok).send().await.map_err(|e| int_err(format!("migration push failed: {e}")))?;
            resp.status().is_success().then_some(()).ok_or_else(|| int_err(format!("migration target import HTTP {}", resp.status())))
        }
        async fn push(&self, meta: &TenantMeta, items: Vec<KvEncoded>, flags: (bool, bool, Option<Lsn>)) -> DbResult<()> {
            ret_if!(items.is_empty(), self.send_one(meta, vec![], flags).await);
            let batches = chunk_kv_items(items);
            let total = batches.len();
            for (i, chunk) in batches.into_iter().enumerate() {
                let last = i + 1 == total;
                self.send_one(meta, chunk, (flags.0 && i == 0, flags.1 && last, last.then_some(flags.2).flatten())).await?;
            }
            Ok(())
        }
        async fn push_deltas(&self, st: &Arc<dyn StorageEngine>, range: (&Bytes, &Bytes, Lsn, Lsn), meta: &TenantMeta, total: &mut u64, sd: &watch::Receiver<bool>) -> DbResult<()> {
            let mut cur = range.0.clone();
            loop {
                check_shutdown(sd, "migration")?;
                let (page, has_more) = st.scan_changes_since_page(&cur, range.1, range.2, range.3, 500, 1 << 20).await?;
                if page.is_empty() { break; }
                let last_k = has_more.then(|| page.last().unwrap().0.clone());
                let enc: Vec<_> = page.into_iter().map(|(k, v)| kv_enc(&k, v.as_deref())).collect();
                let n = enc.len() as u64;
                self.push(meta, enc, (false, false, None)).await?;
                *total += n;
                let Some(lk) = last_k else { break; };
                cur = next_key_after(&[], &lk);
            }
            Ok(())
        }
    }
}

afns! {
    async fn run_migration_stages(
        (state, rt, src, req): (&AppState, &NodeRuntime, &TenantMeta, &StartMigrationRequest),
        (snap_lsn, status, reg, mutated): (Lsn, &mut MigrationJobStatus, &MigrationRegistry, &mut bool),
    ) -> DbResult<()> {
        let cli = build_http_client(state.client_tls.as_ref(), 8, 5)?;
        let (pfx, end) = (tenant_key_prefix(src.tenant_id), tenant_key_end(src.tenant_id));
        let (tok, jid, st, sd) = (req.target_admin_token.as_deref(), status.job_id.clone(), rt.sql.storage(), &state.shutdown_rx);
        let url = format!("{}/internal/tenant/import", req.target_primary_url.trim_end_matches('/'));
        let pusher = ImportPusher { client: &cli, url, tok, job_id: &jid };
        check_shutdown(sd, "migration")?;
        let pages = scan_tenant_pages(st, src.tenant_id, snap_lsn, 500, |pi, page| {
            let sd_res = check_shutdown(sd, "migration");
            let enc: Vec<_> = page.into_iter().map(|(k, v)| kv_enc(&k, Some(&v))).collect();
            if sd_res.is_ok() { status.keys_copied += enc.len() as u64; }
            let (snap_st, p_ref, jid_c) = (status.clone(), &pusher, jid.clone());
            async move { sd_res?; p_ref.push(src, enc, (pi == 0, false, None)).await?; reg.insert(jid_c, snap_st); Ok(()) }
        }).await?;
        check_shutdown(sd, "migration")?;
        if pages == 0 { pusher.push(src, vec![], (true, false, None)).await?; }
        status.phase = "incremental_catchup".into();
        reg.insert(jid.clone(), status.clone());
        let mut synced = snap_lsn;
        for _ in 0..3 {
            check_shutdown(sd, "migration")?;
            let cur = st.visible_lsn();
            when!(cur <= synced => break);
            pusher.push_deltas(st, (&pfx, &end, synced, cur), src, &mut status.delta_applied, sd).await?;
            synced = cur;
        }
        check_shutdown(sd, "migration")?;
        status.phase = "freeze_and_cutover".into();
        reg.insert(jid.clone(), status.clone());
        rt.sql.tenants().update_tenant(&req.tenant_slug, Some(TenantStatus::MigratingReadOnly), None).await?;
        *mutated = true;
        let dl = Instant::now() + Duration::from_secs(2);
        while rt.sql.txn_manager().active_tenant_rw_txn_count(src.tenant_id) > 0 && Instant::now() < dl {
            check_shutdown(sd, "migration")?;
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let _freeze = rt.sql.txn_manager().freeze_tenant_writes(src.tenant_id).await;
        check_shutdown(sd, "migration")?;
        bail_if!(rt.sql.txn_manager().active_tenant_rw_txn_count(src.tenant_id) > 0, busy_err(format!("migration drain timed out on '{}'", req.tenant_slug)));
        let fresh = rt.sql.tenants().get_tenant(&req.tenant_slug).await?.ok_or_else(|| DbError::TenantNotFound(req.tenant_slug.clone()))?;
        let final_lsn = st.visible_lsn();
        pusher.push_deltas(st, (&pfx, &end, synced, final_lsn), &fresh, &mut status.delta_applied, sd).await?;
        check_shutdown(sd, "migration")?;
        if let Err(e) = pusher.push(&fresh, vec![], (false, true, Some(final_lsn))).await {
            if !try_suspend_target(&cli, &req.target_primary_url, &req.tenant_slug, tok).await {
                *mutated = false;
                return Err(int_err(format!("migration activation failed ({e}) & target suspend unconfirmed; '{}' left MigratingReadOnly", req.tenant_slug)));
            }
            return Err(e);
        }
        if *sd.borrow() {
            if !try_suspend_target(&cli, &req.target_primary_url, &req.tenant_slug, tok).await {
                *mutated = false;
                return Err(busy_err(format!("migration aborted on shutdown & target suspend unconfirmed; '{}' left MigratingReadOnly", req.tenant_slug)));
            }
            return Err(busy_err("migration aborted before router cutover: node shutting down"));
        }
        let (rbase, rtok) = (req.router_url.trim_end_matches('/'), req.router_admin_token.as_deref());
        let cut_req = cli.put(format!("{rbase}/v1/router/tenants/{}/cell", req.tenant_slug)).timeout(Duration::from_secs(5)).json(&json!({"cell_id": req.target_cell_id}));
        let r_resp = with_bearer(cut_req, rtok).send().await;
        let (mut ok, mut not_cut) = (r_resp.as_ref().is_ok_and(|r| r.status().is_success()), r_resp.as_ref().is_ok_and(|r| r.status().is_client_error()));
        let topo_req = cli.get(format!("{rbase}/v1/router/topology")).timeout(Duration::from_secs(3));
        if !ok && !not_cut && let Ok(tr) = with_bearer(topo_req, rtok).send().await && tr.status().is_success() && let Ok(val) = tr.json::<serde_json::Value>().await {
            if val.get("tenant_bindings").and_then(|m| m.get(&req.tenant_slug)).and_then(|v| v.as_str()) == Some(req.target_cell_id.as_str()) { ok = true; }
            else { not_cut = true; }
        }
        if !ok {
            let susp = try_suspend_target(&cli, &req.target_primary_url, &req.tenant_slug, tok).await;
            if !(not_cut && susp) {
                *mutated = false;
                return Err(int_err(format!("router cutover/suspend unconfirmed (not_cut={not_cut}, susp={susp}); '{}' left MigratingReadOnly", req.tenant_slug)));
            }
            return match r_resp {
                Ok(r) => Err(int_err(format!("router cutover HTTP {}", r.status()))),
                Err(e) => Err(int_err(format!("router cutover failed: {e}"))),
            };
        }
        *mutated = false;
        let mut last_err = None;
        for a in 0..5u32 {
            match rt.sql.tenants().update_tenant(&req.tenant_slug, Some(TenantStatus::Suspended), None).await {
                Ok(_) => { last_err = None; break; }
                Err(e) => { last_err = Some(e); if a + 1 < 5 { tokio::time::sleep(Duration::from_millis(50u64 << a)).await; } }
            }
        }
        if let Some(e) = last_err { return Err(int_err(format!("router cutover ok, suspend '{}' failed: {e}", req.tenant_slug))); }
        status.cutover_lsn = final_lsn;
        Ok(())
    }
}
