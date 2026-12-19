use crate::server::{AppState, NodeRuntime};
use crate::tls::wait_shutdown;
use crate::{busy_err, int_err, next_key_after, sem_err, sto_err};
use bytes::Bytes;
use simpledb_catalog::TenantMeta;
use simpledb_common::codec::{NS_TENANT, encode_idem_key, is_mvcc_lock_key, tenant_key_end, tenant_key_prefix};
use simpledb_common::{DbError, DbResult, Durability, Lsn, TenantId, TenantStatus, short_id};
use simpledb_storage::{StorageEngine, WriteOp};
use std::future::Future;
use std::sync::{Arc, atomic::{AtomicUsize, Ordering}};
use tokio::sync::{Notify, watch};

dto! {
    pub struct PitrCloneRequest { pub source_tenant: String, pub target_tenant: String, pub as_of_lsn: Lsn }
}
struct DetachedGuard(Arc<(AtomicUsize, Notify)>);
impl Drop for DetachedGuard { fns! { fn drop(&mut self) { self.0.0.fetch_sub(1, Ordering::SeqCst); self.0.1.notify_waiters(); } } }

fns! {
    pub(crate) fn check_gc_watermark(lsn: Lsn, min_gc: Lsn) -> DbResult<()> {
        bail_if!(lsn < min_gc, sto_err(format!("as_of_lsn {lsn} precedes compacted GC watermark {min_gc} (historical MVCC versions were pruned)")));
        Ok(())
    }
    fn check_shutdown(sd: &watch::Receiver<bool>, lbl: &str) -> DbResult<()> {
        bail_if!(*sd.borrow(), busy_err(format!("{lbl} aborted: node shutting down"))); Ok(())
    }
    pub fn remap_tenant_key(key: &[u8], dst_tid: TenantId) -> DbResult<Bytes> {
        bail_if!(key.len() < 9 || key[0] != NS_TENANT, int_err("cannot remap non-tenant key")); let mut out = key.to_vec();
        out[1..9].copy_from_slice(&dst_tid.to_be_bytes()); Ok(Bytes::from(out))
    }
}
afns! {
    async fn commit_chunks(st: &Arc<dyn StorageEngine>, tid: TenantId, ops: &[WriteOp]) -> DbResult<()> {
        for chunk in ops.chunks(500) { st.commit_batch(tid, chunk.to_vec(), Durability::Sync).await?; }
        Ok(())
    }
    async fn delete_all_tenant_keys(rt: &NodeRuntime, tid: TenantId) -> DbResult<()> {
        let st = rt.sql.storage(); scan_tenant_pages(st, tid, st.visible_lsn(), 500, |_, page| async move {
            st.commit_batch(tid, page.into_iter().map(|(key, _)| WriteOp::Delete { key }).collect(), Durability::Sync).await?; Ok(())
        }).await?; Ok(())
    }
    pub async fn clone_tenant_at_lsn(state: &AppState, rt: Arc<NodeRuntime>, req: PitrCloneRequest) -> DbResult<(TenantMeta, String, usize)> {
        let (sd, sd_in) = (state.shutdown_rx.clone(), state.shutdown_rx.clone());
        spawn_detached("pitr clone", sd, state.detached_ops.clone(), async move { clone_tenant_at_lsn_inner(&rt, &sd_in, req).await }).await
    }
}
pub(crate) async fn with_pinned_snapshot<T>(
    st: &Arc<dyn StorageEngine>, pin: String, lsn: Lsn, fut: impl Future<Output = DbResult<T>>,
) -> DbResult<T> {
    st.pin_snapshot(pin.clone(), lsn).await?;
    let res = match check_gc_watermark(lsn, st.min_retained_gc_ts()) { Ok(()) => fut.await, Err(e) => Err(e) }; let _ = st.unpin_snapshot(&pin).await;
    res
}
async fn spawn_detached<T: Send + 'static>(
    lbl: &str, mut sd: watch::Receiver<bool>, ops: Arc<(AtomicUsize, Notify)>, fut: impl Future<Output = DbResult<T>> + Send + 'static,
) -> DbResult<T> {
    check_shutdown(&sd, lbl)?; ops.0.fetch_add(1, Ordering::SeqCst); let guard = DetachedGuard(ops); let (tx, rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move { let _g = guard; let _ = tx.send(fut.await); }); tokio::select! {
        res = rx => res.map_err(|_| int_err(format!("{lbl} task terminated unexpectedly")))?,
        _ = wait_shutdown(&mut sd) => Err(busy_err(format!("{lbl} aborted: node shutting down"))),
    }
}
async fn scan_tenant_pages<F, Fut>(st: &Arc<dyn StorageEngine>, tid: TenantId, lsn: Lsn, limit: usize, mut on_page: F) -> DbResult<usize>
where
    F: FnMut(usize, Vec<(Bytes, Bytes)>) -> Fut, Fut: Future<Output = DbResult<()>>,
{
    let (mut cur, end, mut idx) = (tenant_key_prefix(tid), tenant_key_end(tid), 0usize); loop {
        let page = st.scan_raw_limit(&cur, &end, lsn, limit).await?; ret_if!(page.is_empty(), Ok(idx));
        let (last, last_k) = (page.len() < limit, page.last().unwrap().0.clone()); on_page(idx, page).await?; idx += 1; ret_if!(last, Ok(idx));
        cur = next_key_after(&[], &last_k);
    }
}
afns! {
    async fn clone_tenant_at_lsn_inner(rt: &NodeRuntime, sd: &watch::Receiver<bool>, req: PitrCloneRequest) -> DbResult<(TenantMeta, String, usize)> {
        check_shutdown(sd, "pitr clone")?; let vis = rt.sql.storage().visible_lsn();
        bail_if!(req.as_of_lsn > vis, sem_err(format!("as_of_lsn {} exceeds current visible_lsn {vis}", req.as_of_lsn)));
        let pin = format!("pitr_clone_{}", short_id("pc", 12)); with_pinned_snapshot(rt.sql.storage(), pin, req.as_of_lsn, async {
            let src = rt.sql.tenants().get_tenant(&req.source_tenant).await?.ok_or_else(|| DbError::TenantNotFound(req.source_tenant.clone()))?;
            let (dst, key) = rt.sql.tenants().create_tenant_with_status(req.target_tenant.clone(), Some(src.quota), TenantStatus::Suspended).await?;
            let copy: DbResult<(TenantMeta, usize)> = async {
                let (idem_pfx, st, dtid, mut count) = (encode_idem_key(src.tenant_id, ""), rt.sql.storage(), dst.tenant_id, 0usize);
                delete_all_tenant_keys(rt, dtid).await?; scan_tenant_pages(st, src.tenant_id, req.as_of_lsn, 1024, |_, page| {
                    let ops = check_shutdown(sd, "pitr clone").and_then(|()| {
                        page.into_iter().filter(|(k, _)| !k.starts_with(&idem_pfx) && !is_mvcc_lock_key(k)).map(|(k, v)| Ok(WriteOp::Put { key: remap_tenant_key(&k, dtid)?, value: v })).collect::<DbResult<Vec<_>>>()
                    }); if let Ok(ref v) = ops { count += v.len(); }
                    async move { commit_chunks(st, dtid, &ops?).await }
                }).await?; check_shutdown(sd, "pitr clone")?;
                bail_if!(count == 0, sem_err(format!("source tenant '{}' had no data at {}", req.source_tenant, req.as_of_lsn)));
                rt.sql.catalog().invalidate_tenant_caches(dtid);
                let m = rt.sql.tenants().sync_imported_tenant(&dst.slug, dst.api_keys.clone(), dst.quota.clone(), src.rbac_roles.clone(), TenantStatus::Active).await?;
                let _ = rt.sql.recover_orphan_write_only_indexes().await; Ok((m, count))
            }.await; match copy { Ok((m, c)) => Ok((m, key, c)), Err(e) => { let _ = rt.sql.tenants().delete_tenant(&dst.slug).await; Err(e) } }
        }).await
    }
}
