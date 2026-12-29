use crate::executor::ExecCtx;
use crate::expr::object_name_last;
use crate::qos::{QueryQos, TenantMemRegistry};
use crate::row_io::{build_index_def, decode_row_from_cells as dec, maintain_index_entry as mi};
use bytes::Bytes;
use simpledb_catalog::{CatalogManager, IndexDef, IndexKind as K, TableSchema as Ts, TenantRegistry};
use simpledb_catalog::{IndexState::Ready, IndexState::WriteOnly};
use simpledb_common::{DbError as E, DbResult, Lsn, TenantContext, TenantId, codec as c, short_id};
use simpledb_common::{Durability::Sync, IsolationLevel::RepeatableRead as Rr, TenantStatus::Active};
use simpledb_storage::{StorageEngine, TenantScopedStorage};
use simpledb_txn::{EphemeralTxGuard, LockMode::Shared as Sh, Transaction as Tx, TxnManager};
use std::{sync::{Arc, atomic::{AtomicBool, AtomicU64, Ordering}}, time::{Duration, Instant}};
use tokio::time::sleep;
type Deps = (Arc<dyn StorageEngine>, Arc<TxnManager>, Arc<CatalogManager>, Arc<TenantRegistry>);
type TxPair<'a> = DbResult<(tokio::sync::OwnedRwLockReadGuard<()>, EphemeralTxGuard<'a>)>;
#[derive(Debug, Clone, serde::Serialize)]
pub struct IndexBuildJob {
    pub job_id: String, pub tenant_id: TenantId, pub database: String, pub table: String,
    pub index_name: String, pub state: String, pub rows_scanned: u64, pub error: Option<String>,
    #[serde(skip)]
    pub(crate) cancel: Arc<AtomicBool>,
}
pub type IndexJobRegistry = dashmap::DashMap<String, IndexBuildJob>;
fn ret(e: &E) -> bool { matches!(e, E::Deadlock | E::LockWaitTimeout | E::WriteConflict(_)) }
fn mk_job(id: &str, tid: TenantId, db: &str, tbl: &str, idx: &str, st: &str) -> IndexBuildJob {
    IndexBuildJob {
        job_id: id.into(), tenant_id: tid, database: db.into(), table: tbl.into(),
        index_name: idx.into(), state: st.into(), rows_scanned: 0, error: None, cancel: Arc::new(AtomicBool::new(false)),
    }
}
macro_rules! sem { (if $c:expr, $($t:tt)*) => { if $c { return Err(E::SemanticError(format!($($t)*))); } }; }
macro_rules! retry_tx {
    ($s:expr, $n:expr, $ms:expr, $id:expr, |$tx:ident| $b:expr) => {
        'r: {
            for a in 1u64..=$n {
                let (g, mut $tx) = $s.0.begin_tx(&$s.1, true).await?;
                let r = match async { $b }.await { Ok(v) => $tx.commit(Sync, $id).await.map(|l| (v, l)), Err(e) => (drop($tx), DbResult::Err(e)).1 };
                match (drop(g), r).1 {
                    Ok(ok) => break 'r ok, Err(e) if ret(&e) && a < $n => sleep(Duration::from_millis($ms * a)).await, Err(e) => return Err(e),
                }
            }
            unreachable!()
        }
    };
}
#[derive(Clone)]
struct Env(Deps, Arc<IndexJobRegistry>, usize);
struct Job(Env, TenantContext, (String, String, u32), IndexDef, String, Arc<AtomicU64>, Arc<AtomicBool>);
struct JobGuard(Arc<IndexJobRegistry>, String);
impl Drop for JobGuard {
    fn drop(&mut self) {
        if let Some(mut j) = self.0.get_mut(&self.1) && j.state == "backfilling"
        { j.state = "failed".into(); j.error.get_or_insert_with(|| "online index build interrupted".into()); }
    }
}
impl Env {
    async fn begin_tx(&self, t: &TenantContext, int: bool) -> TxPair<'_> {
        let (tm, s) = (&self.0.1, &t.tenant_slug); let g = tm.acquire_tenant_write_gate(t.tenant_id).await;
        let m = self.0.3.get_tenant_arc(s).await?; let active = m.as_ref().is_some_and(|m| m.tenant_id == t.tenant_id && m.status == Active)
            || (m.is_none() && t.tenant_id == simpledb_common::DEFAULT_TENANT_ID);
        if !active { let msg = format!("online index build aborted: tenant '{s}' is no longer active"); return Err(E::ServerBusy(msg)); }
        let a = int.then(|| tm.begin_ephemeral_internal(t, Rr, false)); let raw = a.unwrap_or_else(|| tm.begin_ephemeral(t, Rr, false))?;
        Ok((g, EphemeralTxGuard::new(tm, raw)))
    }
    async fn upd(&self, tid: TenantId, db: &str, n: &str, tx: &mut Tx) -> DbResult<Option<Ts>> {
        let lm = self.0.1.lock_manager(); self.0.2.get_table_for_update(tid, db, n, tx, lm).await
    }
    async fn save(&self, tid: TenantId, s: &Ts, tx: &mut Tx) -> DbResult<()> {
        let lm = self.0.1.lock_manager(); self.0.2.save_table_schema(tid, s, tx, lm).await
    }
}
impl Job {
    fn upd_job(&self, f: impl FnOnce(&mut IndexBuildJob)) { let _ = self.0.1.get_mut(&self.4).map(|mut j| f(&mut j)); }
    fn chk_cancel(&self) -> DbResult<()> {
        if self.6.load(Ordering::Acquire) { return Err(E::QueryLimitExceeded("query execution timeout exceeded".into())); }
        Ok(())
    }
    async fn wait_rw_snaps(&self, lsn: Lsn, check_cancel: bool) -> DbResult<()> {
        let (dl, tid) = (Instant::now() + Duration::from_secs(5), self.1.tenant_id); if check_cancel { self.chk_cancel()?; }
        while self.0.0.1.min_active_rw_snapshot_lsn_for_tenant(tid) < lsn {
            if check_cancel { self.chk_cancel()?; }
            if Instant::now() >= dl { return Err(E::LockWaitTimeout); }
            sleep(Duration::from_millis(5)).await;
        }
        Ok(())
    }
    async fn build(&self, lsn_a: Lsn, final_idem: Option<(String, Bytes)>, receipt: Option<String>) -> DbResult<(u64, Lsn)> {
        let (eng, tm, cat, ten) = &self.0.0; let (tid, (d, t, exp), idx, id) = (self.1.tenant_id, &self.2, &self.3, self.3.index_id);
        let (ss, nf) = (tm.scoped_storage(tid), || E::TableNotFound(t.clone())); let sc = cat.get_table_arc(tid, d, t, None).await?.ok_or_else(nf)?;
        sem!(if sc.table_id != *exp, "online index build aborted: table '{t}' was replaced"); self.wait_rw_snaps(lsn_a, true).await?;
        let pfx = c::encode_table_row_prefix(tid, sc.table_id); let (end, mut cur, mut scanned) = (c::prefix_end(&pfx).unwrap(), pfx.clone(), 0u64);
        let eq = |s: &Ts| (s.table_id, &s.columns) == (*exp, &sc.columns); loop {
            self.chk_cancel()?; let raw = { let snap = tm.pin_read_snapshot(); ss.scan_limit(&cur, &end, snap.read_ts(), 256).await? };
            let Some((last, _)) = raw.last() else { break }; let (n, _) = retry_tx!(self, 4, 20, None, |tx| {
                self.chk_cancel()?; let (lm, mut cnt) = (tm.lock_manager(), 0u64); let cur = cat.get_table_for_dml(tid, d, t, &mut tx, lm).await?;
                let ok = cur.is_some_and(|s| eq(&s) && s.indexes.iter().any(|i| i.index_id == id));
                sem!(if !ok, "online index build aborted: schema changed on '{t}'");
                let qos = QueryQos::new(&self.1, Duration::from_secs(300), self.5.clone()); let ctx = ExecCtx {
                    engine: eng, scoped: &ss, lock_mgr: lm, catalog: cat, tenants: ten, tenant: &self.1, database: d, snapshot_lsn: tx.read_ts,
                    is_as_of: false, blob_inline_threshold: self.0.2, inverted_index_hint: false, dml_ignore: false, view_depth: 0,
                    trigger_depth: 0, query_depth: 0, qos: &qos, auto_analyze: None, active_queries: None, statement_stats: None,
                    active_txns: tm.active_txn_count(), plan_cache_stats: (0, 0),
                }; for (rk, _) in &raw {
                    if cnt & 63 == 0 { qos.check_deadline()?; self.chk_cancel()?; }
                    let v = tx.lock_and_get_latest(eng, &ss, lm, rk.clone(), Sh).await?; let Some(v) = v else { continue };
                    let (epk, cs) = (&rk[pfx.len()..], c::decode_row_cells_bytes(&v)?);
                    let r = dec(&ctx, Some(&tx), &sc, epk, &cs, None, true).await?; mi(&ctx, &mut tx, &sc, idx, epk, Some(&r), None).await?; cnt += 1;
                }
                Ok(cnt)
            }); scanned += n; self.upd_job(|j| j.rows_scanned = scanned); if raw.len() < 256 { break; }
            cur = [&last[..], &[0u8]].concat().into();
        }
        self.chk_cancel()?; let (_, lsn) = retry_tx!(self, 4, 20, final_idem.clone(), |tx| {
            if let Some(id) = &receipt { tx.set_commit_receipt(id.clone()); }
            self.chk_cancel()?; let mut cs = self.0.upd(tid, d, t, &mut tx).await?.ok_or_else(nf)?;
            sem!(if !eq(&cs), "online index finalize aborted: schema changed on '{t}'"); let e = || E::IndexNotFound(idx.name.clone());
            let f = cs.indexes.iter_mut().find(|i| i.index_id == id); f.ok_or_else(e)?.state = Ready; self.0.save(tid, &cs, &mut tx).await
        }); Ok((scanned, lsn))
    }
    async fn detach(&self) -> DbResult<(Option<u32>, Lsn)> {
        let (tid, (d, t, exp), iid) = (self.1.tenant_id, &self.2, self.3.index_id); Ok(retry_tx!(self, 8, 20, None, |tx| {
            let mut cs = match self.0.upd(tid, d, t, &mut tx).await? {
                Some(s) if s.table_id == *exp => s, _ => {
                    let ts = self.0.0.2.list_tables(tid, d, None).await?;
                    let Some(r) = ts.into_iter().find(|t| t.table_id == *exp) else { return Ok(None); };
                    let s = self.0.upd(tid, d, &r.name, &mut tx).await?; let m = "table renamed concurrently during online index rollback";
                    let e = || E::WriteConflict(m.into()); s.filter(|s| s.table_id == *exp).ok_or_else(e)?
                }
            }; if let Some(pos) = cs.indexes.iter().position(|i| i.index_id == iid) {
                if cs.indexes[pos].state != WriteOnly { return Ok(None); }
                cs.indexes.remove(pos); self.0.save(tid, &cs, &mut tx).await?; Ok(Some(cs.table_id))
            } else { Ok(None) }
        }))
    }
    async fn del(&self, s: &TenantScopedStorage, a: &[u8], b: &[u8]) -> DbResult<Option<Bytes>> {
        let (eng, lm) = (&self.0.0.0, self.0.0.1.lock_manager()); let (next, _) = retry_tx!(self, 17, 10, None, |tx| {
            let rows = tx.scan_at_limit(s, a, b, eng.visible_lsn(), 512).await?;
            let next = (rows.len() >= 512).then(|| rows.last().unwrap().0.clone()); for (k, _) in rows { tx.delete(eng, s, lm, k).await?; }
            Ok(next)
        }); Ok(next)
    }
    async fn run(self, lsn_a: Lsn, idem: Option<(String, Bytes)>, receipt: Option<String>) -> DbResult<Lsn> {
        let err = match self.build(lsn_a, idem, receipt).await {
            Ok((n, lsn)) => { self.upd_job(|j| (j.state, j.rows_scanned) = ("ready".into(), n)); return Ok(lsn); }
            Err(e) => e,
        }; if let Ok((Some(ti), d)) = self.detach().await {
            let (tid, id) = (self.1.tenant_id, self.3.index_id); if self.wait_rw_snaps(d, false).await.is_ok() {
                let sc = self.0.0.1.scoped_storage(tid); let inv = matches!(self.3.kind, K::Inverted(_));
                let f = match self.3.kind { K::Inverted(_) | K::MultiValued {.. } => c::encode_inverted_index_prefix, _ => c::encode_index_prefix };
                let mut pfxs = vec![f(tid, ti, id)]; let _ = inv.then(|| pfxs.push(c::encode_jpath_prefix(tid, ti, id))); for pfx in pfxs {
                    let (end, mut cur) = (c::prefix_end(&pfx).unwrap(), pfx);
                    while let Ok(Some(last)) = self.del(&sc, &cur, &end).await { cur = [&last[..], &[0u8]].concat().into(); }
                }
                let _ = inv.then(|| self.0.0.2.invalidate_index_path_dict(tid, ti, id));
            }
        }
        let msg = err.to_string(); self.upd_job(|j| (j.state = "failed".into(), j.error = Some(msg)).0); Err(err)
    }
}
type IndexIdem = Option<(String, Box<dyn FnOnce(&IndexBuildJob, Lsn) -> Bytes + Send>)>;
#[allow(clippy::too_many_arguments)]
pub async fn start_online_create_index(
    eng: Arc<dyn StorageEngine>, tm: Arc<TxnManager>, cat: Arc<CatalogManager>, ten: Arc<TenantRegistry>,
    jobs: Arc<IndexJobRegistry>, tmem: Arc<AtomicU64>, tenant: TenantContext, db: String,
    ci: sqlparser::ast::CreateIndex, inverted_index_hint: bool, bi: usize, async_mode: bool,
    idem: IndexIdem,
) -> DbResult<IndexBuildJob> {
    start_online_create_index_with_receipt(eng, tm, cat, ten, jobs, tmem, tenant, db, ci,
        inverted_index_hint, bi, async_mode, idem, None).await.map(|(job, _)| job)
}
#[allow(clippy::too_many_arguments)]
pub(crate) async fn start_online_create_index_with_receipt(
    eng: Arc<dyn StorageEngine>, tm: Arc<TxnManager>, cat: Arc<CatalogManager>, ten: Arc<TenantRegistry>,
    jobs: Arc<IndexJobRegistry>, tmem: Arc<AtomicU64>, tenant: TenantContext, db: String,
    ci: sqlparser::ast::CreateIndex, inverted_index_hint: bool, bi: usize, async_mode: bool,
    mut idem: IndexIdem, mut receipt: Option<String>,
) -> DbResult<(IndexBuildJob, Lsn)> {
    let env = Env((eng, tm, cat, ten), jobs.clone(), bi); let (tid, jid) = (tenant.tenant_id, short_id("idxjob", 12));
    let tn = object_name_last(&ci.table_name);
    // Support CREATE INDEX on session TEMPORARY TABLE cleanly without touching persistent catalog.
    if crate::session::has_temp_table(&db, &tn) {
        let lsn = env.0.0.visible_lsn();
        let name = ci.name.as_ref().map_or_else(|| "idx_tmp".into(), object_name_last);
        crate::executor::create_temp_index(&db, &tn, &ci, inverted_index_hint)?;
        let job = mk_job(&jid, tid, &db, &tn, &name, "ready");
        return Ok((job, lsn));
    }
    let (tbl, table_id, ini, idx, lsn) = {
        let (_g, mut tx) = env.begin_tx(&tenant, false).await?; let nf = || E::TableNotFound(tn.clone());
        let mut sc = env.upd(tid, &db, &tn, &mut tx).await?.ok_or_else(nf)?;
        let is_partitioned = sc.partition.is_some() || env.0.0.is_table_partitioned(tid, sc.table_id);
        let def = || format!("idx_{}", sc.next_index_id); let name = ci.name.as_ref().map_or_else(def, object_name_last);
        let dup = |i: &IndexDef| i.name.eq_ignore_ascii_case(&name); if sc.indexes.iter().any(dup) {
            if !ci.if_not_exists { return Err(E::IndexExists(name)); }
            let job = mk_job("noop", tid, &db, &tn, &name, "ready");
            if let Some(id) = receipt { tx.set_commit_receipt(id); }
            let rts = tx.read_ts;
            let lsn = tx.commit(Sync, idem.map(|(k, f)| (k, f(&job, rts)))).await?;
            return Ok((job, lsn));
        }
        if is_partitioned {
            // Partitioned tables: fall back cleanly to transactional index creation + backfill
            // (Native Multi-Raft `Change::Rewrite` atomically commits schema + index entries across shards).
            let idx = build_index_def(&sc, &ci, inverted_index_hint, Ready)?;
            sc.next_index_id += 1;
            sc.indexes.push(idx.clone());
            if let Some(raw_part) = env.0.0.table_partition_meta_json(tid, sc.table_id)
                && let Ok((part, _)) = serde_json::from_str::<(simpledb_catalog::PartitionSpec, Option<String>)>(&raw_part)
            {
                part.validate_against_schema(&sc)?;
            } else if let Some(ref part) = sc.partition {
                part.validate_against_schema(&sc)?;
            }
            env.save(tid, &sc, &mut tx).await?;
            let ss = env.0.1.scoped_storage(tid);
            let lm = env.0.1.lock_manager();
            let qos = QueryQos::new(&tenant, Duration::from_secs(300), tmem.clone());
            let ctx = ExecCtx {
                engine: &env.0.0, scoped: &ss, lock_mgr: lm, catalog: &env.0.2, tenants: &env.0.3,
                tenant: &tenant, database: &db, snapshot_lsn: tx.read_ts, is_as_of: false,
                blob_inline_threshold: env.2, inverted_index_hint, dml_ignore: false,
                view_depth: 0, trigger_depth: 0, query_depth: 0, qos: &qos, auto_analyze: None,
                active_queries: None, statement_stats: None,
                active_txns: env.0.1.active_txn_count(), plan_cache_stats: (0, 0),
            };
            crate::row_io::backfill_index(&ctx, &mut tx, &sc, &idx).await?;
            let ready_job = mk_job(&jid, tid, &db, &sc.name, &name, "ready");
            if let Some(id) = receipt { tx.set_commit_receipt(id); }
            let rts = tx.read_ts;
            let lsn = tx.commit(Sync, idem.map(|(k, f)| (k, f(&ready_job, rts)))).await?;
            jobs.insert(jid.clone(), ready_job.clone());
            return Ok((ready_job, lsn));
        }
        let idx = build_index_def(&sc, &ci, inverted_index_hint, WriteOnly)?; sc.next_index_id += 1;
        sc.indexes.push(idx.clone()); env.save(tid, &sc, &mut tx).await?;
        let ini = mk_job(&jid, tid, &db, &sc.name, &name, "backfilling"); let (rts, ia) = (tx.read_ts, async_mode.then(|| idem.take()).flatten());
        // Async acknowledges the job submission. Sync acknowledges the Ready transition.
        if async_mode && let Some(id) = receipt.take() { tx.set_commit_receipt(id); }
        let lsn = tx.commit(Sync, ia.map(|(k, f)| (k, f(&ini, rts)))).await?; jobs.insert(jid.clone(), ini.clone());
        (sc.name, sc.table_id, ini, idx, lsn)
    }; if jobs.len() > 256 {
        let (mut n, mut r) = (jobs.len().saturating_sub(128), Vec::new());
        for e in jobs.iter() { let _ = (n > 0 && e.state != "backfilling").then(|| (r.push(e.key().clone()), n -= 1)); }
        r.iter().for_each(|k| drop(jobs.remove(k)));
    }
    let fi = idem.take().map(|(k, f)| { let mut r = ini.clone(); (r.state = "ready".into(), (k, f(&r, lsn))).1 }); let cancel = ini.cancel.clone();
    let bg_eng = env.0.0.clone();
    let job = Job(env, tenant, (db, tbl, table_id), idx, jid.clone(), tmem, cancel.clone()); let (tx_o, rx_o) = tokio::sync::oneshot::channel();
    let (jg_reg, jg_id) = (jobs.clone(), jid.clone());
    bg_eng.spawn_background(Box::pin(async move { let _jg = JobGuard(jg_reg, jg_id); let _ = tx_o.send(job.run(lsn, fi, receipt).await); }));
    if async_mode { return Ok((ini, lsn)); }
    struct SyncGuard(Arc<AtomicBool>, bool);
    impl Drop for SyncGuard { fn drop(&mut self) { if !self.1 { self.0.store(true, Ordering::Release); } } }
    let mut sg = SyncGuard(cancel, false); let ab = |_| E::Internal("online index build task aborted".into());
    let res = rx_o.await.map_err(ab)?; sg.1 = true; Ok((jobs.get(&jid).map_or(ini, |e| e.value().clone()), res?))
}
pub async fn recover_orphan_write_only_indexes(
    eng: Arc<dyn StorageEngine>, tm: Arc<TxnManager>, cat: Arc<CatalogManager>, ten: Arc<TenantRegistry>,
    jobs: Arc<IndexJobRegistry>, tmem: Arc<TenantMemRegistry>, bi: usize,
) -> DbResult<usize> {
    if eng.is_read_only() { return Ok(0); }
    static RECOVER_MU: std::sync::OnceLock<tokio::sync::Mutex<()>> = std::sync::OnceLock::new();
    let _recover_guard = RECOVER_MU.get_or_init(|| tokio::sync::Mutex::new(())).lock().await;
    let (metas, mut tcs) = (ten.list_tenants().await?, Vec::new()); let _ = metas.is_empty().then(|| tcs.push(TenantContext::default_tenant()));
    for m in metas.into_iter().filter(|m| m.status == Active) {
        let mut tc = TenantContext::default_tenant(); (tc.tenant_id, tc.tenant_slug, tc.quota) = (m.tenant_id, m.slug, m.quota); tcs.push(tc);
    }
    let (mut recovered, lsn, eq) = (0usize, eng.visible_lsn(), str::eq_ignore_ascii_case);
    let env = Env((eng, tm, cat.clone(), ten), jobs.clone(), bi); for tc in tcs {
        for db in cat.list_databases(tc.tenant_id, None).await? {
            for tbl in cat.list_tables(tc.tenant_id, &db.name, None).await? {
                for idx in tbl.indexes.iter().filter(|i| i.state == WriteOnly) {
                    if jobs.iter().any(|j| {
                        (j.tenant_id, j.state.as_str()) == (tc.tenant_id, "backfilling") && eq(&j.database, &db.name)
                            && eq(&j.table, &tbl.name) && eq(&j.index_name, &idx.name)
                    }) { continue; }
                    let (id, d, t, n) = (short_id("idxrec", 12), &db.name, &tbl.name, &idx.name);
                    let j = mk_job(&id, tc.tenant_id, d, t, n, "backfilling"); let meta = (d.clone(), t.clone(), tbl.table_id);
                    let bg_eng = env.0.0.clone();
                    let job = Job(env.clone(), tc.clone(), meta, idx.clone(), id.clone(), tmem.counter_for(tc.tenant_id), j.cancel.clone());
                    let (jg_reg, jg_id) = (jobs.clone(), id.clone()); let _ = (jobs.insert(id, j), recovered += 1);
                    bg_eng.spawn_background(Box::pin(async move { let _jg = JobGuard(jg_reg, jg_id); let _ = job.run(lsn, None, None).await; }));
                }
            }
        }
    }
    Ok(recovered)
}
