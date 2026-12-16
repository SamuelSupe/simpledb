//! Interactive distributed transaction sessions, pessimistic lock release, and `/v1/tx/batch`.
use super::{
    DistributedRuntime, GLOBAL_TX_PREFIX, MAX_2PC_RETRIES, MAX_ACTIVE_SESSIONS, MAX_BATCH_STATEMENTS,
    StagedMap, batch_resp, begin_resp, build_batch_resp, commit_resp, is_fused_eligible, meta_target,
    primary_reference, sleep_ms,
};
use crate::{busy_err, conflict_err, int_err, unsup_err};
use bytes::Bytes;
use futures::future::join_all;
use simpledb_catalog::GlobalCatalogCache;
use simpledb_common::{DbError, DbResult, IsolationLevel, TenantContext, now_unix_ms};
use simpledb_server::dist_control::Control;
use simpledb_server::internal_dist::wire::{DistRpcReq, DistRpcResp, TableTarget};
use simpledb_server::protocol::{BatchStatement, BatchTxResponse, BeginTxResponse, CommitTxResponse};
use simpledb_sql::{DistributedPlan, plan_distributed_sql};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};

/// RAII cleanup guard ensuring acquired in-memory pessimistic locks are always released even if
/// the caller future is cancelled (timeout or client disconnect).
pub(crate) struct PessLockDropGuard {
    rt: Arc<DistributedRuntime>,
    start_ts: u64,
    locks: Vec<(TableTarget, String, Vec<Bytes>)>,
}
impl PessLockDropGuard {
    pub(crate) fn new(rt: Arc<DistributedRuntime>, start_ts: u64) -> Self {
        Self { rt, start_ts, locks: Vec::new() }
    }
    pub(crate) fn from_locks(rt: Arc<DistributedRuntime>, start_ts: u64, locks: Vec<(TableTarget, String, Vec<Bytes>)>) -> Self {
        Self { rt, start_ts, locks }
    }
    pub(crate) fn push(&mut self, item: (TableTarget, String, Vec<Bytes>)) {
        self.locks.push(item);
    }
    pub(crate) fn is_empty(&self) -> bool { self.locks.is_empty() }
    pub(crate) fn take_locks(&mut self) -> Vec<(TableTarget, String, Vec<Bytes>)> {
        std::mem::take(&mut self.locks)
    }
    pub(crate) async fn release(mut self) {
        let locks = std::mem::take(&mut self.locks);
        if !locks.is_empty() {
            self.rt.release_pessimistic_locks(self.start_ts, locks).await;
        }
    }
}
impl Drop for PessLockDropGuard {
    fn drop(&mut self) {
        let locks = std::mem::take(&mut self.locks);
        if !locks.is_empty() && let Ok(h) = tokio::runtime::Handle::try_current() {
            let (rt, start_ts) = (self.rt.clone(), self.start_ts);
            h.spawn(async move { rt.release_pessimistic_locks(start_ts, locks).await; });
        }
    }
}

#[derive(Debug)]
pub struct DistTxSession {
    pub tx_id: String,
    pub tenant_slug: String,
    pub owner_principal: String,
    pub database: String,
    pub start_ts: u64,
    pub write_ts: Option<u64>,
    pub for_update_ts: u64,
    pub auto_scope: bool,
    pub local: Option<(String, String)>,
    pub min_lsn: Option<u64>,
    pub catalog_version: u64,
    pub tables: HashMap<(String, String), u64>,
    pub read_only: bool,
    pub isolation: IsolationLevel,
    pub last_active_ms: u64,
    pub staged: StagedMap,
    pub pessimistic_primary: Option<(TableTarget, String, u32, Bytes)>,
    pub pessimistic_locks: Vec<(TableTarget, String, Vec<Bytes>)>,
    /// Per-key `for_update_ts` recorded by `SELECT ... FOR UPDATE/SHARE` so REPEATABLE READ
    /// plain SELECTs and unlocked DML keys preserve snapshot isolation at `start_ts`.
    pub locked_key_ts: HashMap<(u32, Bytes), u64>,
}

#[allow(clippy::too_many_arguments)]
fn mk_session(
    tx_id: String,
    slug: &str,
    db: &str,
    start_ts: u64,
    catalog_version: u64,
    read_only: bool,
    isolation: IsolationLevel,
    owner_principal: &str,
) -> DistTxSession {
    DistTxSession {
        tx_id,
        tenant_slug: slug.into(),
        owner_principal: owner_principal.into(),
        database: db.into(),
        start_ts,
        write_ts: None,
        for_update_ts: 0,
        auto_scope: false,
        local: None,
        min_lsn: None,
        catalog_version,
        tables: HashMap::new(),
        read_only,
        isolation,
        last_active_ms: now_unix_ms(),
        staged: StagedMap::new(),
        pessimistic_primary: None,
        pessimistic_locks: Vec::new(),
        locked_key_ts: HashMap::new(),
    }
}

impl DistributedRuntime {
    pub(crate) fn validate_session(&self, s: &DistTxSession) -> DbResult<()> {
        let stale = self.catalog.cached_version() != s.catalog_version
            && s.tables
                .iter()
                .any(|((db, tbl), v)| self.catalog.get_cached(&s.tenant_slug, db, tbl).is_none_or(|m| m.schema_version != *v));
        bail_if!(stale, conflict_err("distributed table changed during transaction"));
        Ok(())
    }

    pub(crate) async fn lock_owned_session(
        &self,
        slug: &str,
        principal: Option<&str>,
        tx_id: &str,
        verb: &str,
        remove: bool,
    ) -> DbResult<OwnedMutexGuard<DistTxSession>> {
        let s_arc = self
            .sessions
            .get(tx_id)
            .map(|e| e.value().clone())
            .ok_or_else(|| DbError::TransactionNotFound(tx_id.into()))?;
        let s = s_arc.lock_owned().await;
        // SEC-V20-2: Enforce strict tenant & principal ownership BEFORE accessing/removing interactive session.
        bail_if!(
            !s.tenant_slug.eq_ignore_ascii_case(slug),
            DbError::Forbidden(format!("tenant '{slug}' cannot {verb} transaction belonging to another tenant"))
        );
        bail_if!(
            !s.owner_principal.is_empty() && principal.is_some_and(|p| !p.is_empty() && p != s.owner_principal),
            DbError::Forbidden(format!("principal cannot {verb} transaction belonging to another principal"))
        );
        let ok = if remove { self.sessions.remove(tx_id).is_some() } else { self.sessions.contains_key(tx_id) };
        bail_if!(!ok, DbError::TransactionNotFound(tx_id.into()));
        Ok(s)
    }

    pub async fn begin_interactive_tx(
        &self,
        slug: &str,
        db: &str,
        isolation: IsolationLevel,
        read_only: bool,
        principal: &str,
    ) -> DbResult<BeginTxResponse> {
        bail_if!(
            self.sessions.len() >= MAX_ACTIVE_SESSIONS,
            busy_err(format!("too many active distributed transactions (max {MAX_ACTIVE_SESSIONS})"))
        );
        let (start_ts, tx_id) = (self.alloc_u64().await?, format!("{GLOBAL_TX_PREFIX}{}", uuid::Uuid::new_v4()));
        let mut pin_guard = self.tso.bootstrap.leave_on_drop(tx_id.clone());
        self.tso.bootstrap.number(Control::Pin(tx_id.clone(), start_ts)).await?;
        self.register_active_ts(start_ts, start_ts);
        let sess = mk_session(tx_id.clone(), slug, db, start_ts, self.catalog.cached_version(), read_only, isolation, principal);
        self.sessions.insert(tx_id.clone(), Arc::new(AsyncMutex::new(sess)));
        pin_guard.disarm();
        Ok(begin_resp(tx_id, start_ts))
    }

    pub(crate) async fn release_pessimistic_locks(&self, start_ts: u64, locks: Vec<(TableTarget, String, Vec<Bytes>)>) {
        if locks.is_empty() { return; }
        let mut by_cell_tbl: BTreeMap<(String, String, String), (TableTarget, Vec<Bytes>)> = BTreeMap::new();
        for (tgt, cid, ks) in locks {
            if ks.is_empty() { continue; }
            let e = by_cell_tbl
                .entry((cid, tgt.db.clone(), tgt.table.clone()))
                .or_insert_with(|| (tgt, Vec::new()));
            e.1.extend(ks);
        }
        join_all(by_cell_tbl.into_iter().map(|((cid, _, _), (mut tgt, mut ks))| async move {
            tgt.stamp = None;
            ks.sort();
            ks.dedup();
            let _ = self
                .rpc_cell_timeout(&cid, &DistRpcReq::ReleasePessimisticLock(tgt, start_ts, ks), Duration::from_secs(5))
                .await;
        }))
        .await;
    }

    pub async fn commit_interactive_tx(
        self: &Arc<Self>,
        guard: &crate::control::Access,
        caller_slug: &str,
        principal: Option<&str>,
        principal_ro: bool,
        tx_id: &str,
        key: Option<&crate::replay::ReplayKey>,
    ) -> DbResult<CommitTxResponse> {
        let started = Instant::now();
        if let Some(k) = key {
            let session = self.sessions.get(tx_id).map(|e| e.value().clone());
            let preferred = match session {
                Some(s) => s.lock().await.staged.first_cell(),
                None => None,
            };
            let ts = self.alloc_u64().await?;
            if let Some((lsn, _)) = k.lookup(self, caller_slug, ts, preferred.as_deref()).await? {
                return Ok(commit_resp(lsn, started));
            }
        }
        let mut s = self.lock_owned_session(caller_slug, principal, tx_id, "commit", true).await?;
        // Phase F1: Hand off `s.start_ts` from session registration to scoped `_pin` so committing
        // an interactive transaction never leaks `s.start_ts` in `active_ts_shards` and freezes GC/SafeTs.
        let _pin = self.pin_active_ts(s.start_ts);
        self.unregister_active_ts(s.start_ts);
        let mut leave_guard = self.tso.bootstrap.leave_on_drop(tx_id.to_owned());
        let lock_ts = s.write_ts.unwrap_or(s.start_ts);
        let pess_guard = PessLockDropGuard::from_locks(self.clone(), lock_ts, std::mem::take(&mut s.pessimistic_locks));
        let result = async {
            bail_if!(principal_ro && (!s.read_only || s.write_ts.is_some()), DbError::ReadOnly);
            self.validate_session(&s)?;
            // A transaction may have staged writes before the copy began.
            if let Some(job) = &guard.copying {
                let touches_copy = job.entries.iter().any(|e| {
                    e.tenant.eq_ignore_ascii_case(&s.tenant_slug) && s.staged.writes_table(e.table_id)
                });
                bail_if!(touches_copy, conflict_err("transaction writes a table being migrated"));
            }
            if !(self.tso.bootstrap.etcd.is_some() && self.schema_lease.is_lease_valid()) {
                self.tso.bootstrap.number(Control::Pin(tx_id.into(), s.start_ts)).await?;
            }
            let mut staged = std::mem::take(&mut s.staged);
            if let Some(k) = key {
                k.stage(&mut staged, &[])?;
            }
            self.commit_staged_mutations(&s.tenant_slug, lock_ts, staged).await
        }
        .await;
        pess_guard.release().await;
        if self.tso.bootstrap.number(Control::Leave(tx_id.into())).await.is_ok() {
            leave_guard.disarm();
        }
        Ok(commit_resp(result?, started))
    }

    pub async fn rollback_interactive_tx(&self, caller_slug: &str, principal: Option<&str>, tx_id: &str) -> DbResult<()> {
        let mut s = self.lock_owned_session(caller_slug, principal, tx_id, "rollback", true).await?;
        let lock_ts = s.write_ts.unwrap_or(s.start_ts);
        let pess_locks = std::mem::take(&mut s.pessimistic_locks);
        self.unregister_active_ts(s.start_ts);
        if !pess_locks.is_empty() {
            self.release_pessimistic_locks(lock_ts, pess_locks).await;
        }
        let _ = self.tso.bootstrap.number(Control::Leave(tx_id.into())).await;
        Ok(())
    }

    pub(super) async fn reap_sessions_tick(self: &Arc<Self>) {
        self.local_commit_replays.retain(|_, (_, _, _, t)| t.elapsed() < Duration::from_secs(300));
        let now = now_unix_ms();
        let cands: Vec<String> = self
            .sessions
            .iter()
            .filter_map(|e| {
                let s = e.value().try_lock().ok()?;
                (now.saturating_sub(s.last_active_ms) > 30_000).then(|| e.key().clone())
            })
            .collect();
        let (mut leave_ids, mut expired_pess) = (Vec::new(), Vec::new());
        for id in cands {
            let Some(sess) = self.sessions.get(&id).map(|e| e.value().clone()) else { continue };
            let Ok(mut s) = sess.try_lock() else { continue };
            if now_unix_ms().saturating_sub(s.last_active_ms) <= 30_000 { continue; }
            let (st, lock_ts, had_local) = (s.start_ts, s.write_ts.unwrap_or(s.start_ts), s.local.is_some());
            let pess = std::mem::take(&mut s.pessimistic_locks);
            let removed = self.sessions.remove(&id).is_some();
            if removed {
                self.unregister_active_ts(st);
            }
            drop(s);
            if removed && !pess.is_empty() {
                expired_pess.push((lock_ts, pess));
            }
            if removed && !had_local {
                leave_ids.push(id);
            }
        }
        for (lock_ts, pess) in expired_pess {
            self.release_pessimistic_locks(lock_ts, pess).await;
        }
        if !leave_ids.is_empty() {
            use futures::StreamExt;
            let boot = self.tso.bootstrap.clone();
            let _ = tokio::time::timeout(
                Duration::from_secs(10),
                futures::stream::iter(leave_ids)
                    .map(|id| {
                        let b = boot.clone();
                        async move { let _ = b.number(Control::Leave(id)).await; }
                    })
                    .buffer_unordered(16)
                    .collect::<Vec<()>>(),
            )
            .await;
        }
    }

    pub async fn try_execute_tx_batch(
        self: &Arc<Self>,
        guard: &crate::control::Access,
        slug: &str,
        db: &str,
        stmts: &[BatchStatement],
        auth_ctx: Option<&TenantContext>,
        key: Option<&crate::replay::ReplayKey>,
    ) -> DbResult<Option<BatchTxResponse>> {
        ret_if!(stmts.is_empty(), Ok(None));
        self.touch_activity();
        let msg = format!("distributed tx batch exceeds max statements ({MAX_BATCH_STATEMENTS})");
        bail_if!(stmts.len() > MAX_BATCH_STATEMENTS, DbError::QueryLimitExceeded(msg));
        let started = Instant::now();
        let plan_batch = |cur_cat: &GlobalCatalogCache| -> DbResult<Vec<Option<DistributedPlan>>> {
            use sqlparser::ast::{Statement, Use};
            let (mut cur_db, mut out) = (db.to_string(), Vec::with_capacity(stmts.len()));
            for s in stmts {
                let p = plan_distributed_sql(slug, &cur_db, &s.sql, &s.params, cur_cat)?;
                if p.is_none() && simpledb_sql::dist_plan::references_partitioned(slug, &cur_db, &s.sql, cur_cat)? {
                    return Err(unsup_err("unsupported distributed statement in /v1/tx/batch"));
                }
                if p.is_none()
                    && simpledb_sql::parser::classify_sql(&s.sql) == simpledb_sql::parser::StatementKind::UseDatabase
                    && let Ok(parsed) = simpledb_sql::parser::parse_mysql_sql(&s.sql)
                    && let [Statement::Use(Use::Object(n) | Use::Database(n) | Use::Schema(n))] = parsed.statements.as_slice()
                {
                    cur_db = simpledb_sql::expr::object_name_last(n);
                }
                out.push(p);
            }
            Ok(out)
        };
        let plans = plan_batch(&self.catalog)?;
        ret_if!(plans.iter().all(Option::is_none), Ok(None));
        bail_if!(plans.iter().any(Option::is_none), unsup_err("mixing partitioned and non-partitioned tables in /v1/tx/batch"));
        let mut plans: Vec<_> = plans.into_iter().map(Option::unwrap).collect();
        let check_batch_plans = |ps: &[DistributedPlan]| -> DbResult<()> {
            if let Some(ctx) = auth_ctx {
                for p in ps { crate::dist_exec::check_plan_rbac(ctx, p)?; }
            }
            for plan in ps {
                match plan {
                    DistributedPlan::DistributedInsert { meta, .. } | DistributedPlan::DistributedDml { meta, .. } => {
                        bail_if!(!meta.state.accepts_writes(), conflict_err("table schema is changing; retry"));
                    }
                    _ => {}
                }
                self.check_copy_plan(guard, plan)?;
            }
            Ok(())
        };
        check_batch_plans(&plans)?;
        let fused = if key.is_none()
            && let Some(DistributedPlan::DistributedDml { meta: m0, .. }) = plans.first()
            && is_fused_eligible(m0, &plans)
        {
            Some(m0.clone())
        } else {
            None
        };
        if let Some(m0) = fused {
            if let Some(resp) = self.exec_fused_batch((slug, db, stmts, started), m0, plans).await? {
                return Ok(Some(resp));
            }
            let _ = self.catalog.refresh().await;
            let next = plan_batch(&self.catalog)?;
            bail_if!(next.iter().any(Option::is_none), conflict_err("schema changed during batch; retry"));
            plans = next.into_iter().map(Option::unwrap).collect();
            check_batch_plans(&plans)?;
        }
        let plans_len = plans.len();
        let replay = |ts, aff| Some(build_batch_resp(plans_len, vec![((0..plans_len).collect(), aff)], ts, started));
        // Phase 2.4 + D1: Acquire canonical-order in-memory pessimistic locks for hot point-PK
        // batches with RAII cancel-safe release and automatic StalePartitionEpoch replanning.
        type PointPkMap = BTreeMap<(String, String, String), (TableTarget, u32, Vec<Bytes>)>;
        let extract_point_pks = |ps: &[DistributedPlan]| -> PointPkMap {
            let mut m: PointPkMap = BTreeMap::new();
            for p in ps {
                if let DistributedPlan::DistributedDml { meta, targets, pk_logical_key: Some(lk), .. } = p && targets.len() == 1 {
                    let pl = &targets[0];
                    let e = m
                        .entry((pl.cell_id.clone(), meta.db_name.clone(), meta.schema.name.clone()))
                        .or_insert_with(|| (meta_target(meta), pl.partition_id, Vec::new()));
                    e.2.push(lk.clone());
                }
            }
            m
        };
        let mut point_pks = extract_point_pks(&plans);
        for attempt in 0..=MAX_2PC_RETRIES {
            let sts = self.alloc_u64().await?;
            let _pin = self.pin_active_ts(sts);
            let preferred: Option<String> = plans.iter().find_map(crate::replay::preferred_cell).map(str::to_owned);
            if let Some(k) = key {
                match k.lookup(self, slug, sts, preferred.as_deref()).await {
                    Ok(Some((ts, aff))) => return Ok(replay(ts, aff)),
                    Ok(None) => {}
                    Err(DbError::ServerBusy(_)) if attempt < MAX_2PC_RETRIES => {
                        sleep_ms(((attempt as u64 + 1) * 4).min(20)).await;
                        continue;
                    }
                    Err(e) => return Err(e),
                }
            }
            let (mut acquired_pess, mut retry, mut need_replan) = (PessLockDropGuard::new(self.clone(), sts), false, false);
            if let Some(((p_cid, _, _), (p_tgt, p_part, p_ks))) = point_pks.iter().next() {
                let p_key = p_ks[0].clone();
                for ((cid, db_n, tbl_n), (tgt, _, ks)) in &point_pks {
                    let mut sorted_ks = ks.clone();
                    sorted_ks.sort();
                    sorted_ks.dedup();
                    let pk_ref = if p_tgt.db == *db_n && p_tgt.table == *tbl_n {
                        p_key.clone()
                    } else {
                        primary_reference(p_tgt, p_cid, &p_key)?
                    };
                    let req = DistRpcReq::AcquirePessimisticLock {
                        target: tgt.clone(),
                        start_ts: sts,
                        for_update_ts: sts,
                        primary_key: pk_ref,
                        primary_partition: *p_part,
                        ttl_ms: self.cfg.lock_ttl_ms,
                        wait_timeout_ms: 5_000,
                        keys: sorted_ks,
                    };
                    match self.rpc_cell(cid, &req).await {
                        Ok(DistRpcResp::PessimisticLocked(locked)) => {
                            acquired_pess.push((tgt.clone(), cid.clone(), locked));
                        }
                        Err(DbError::StalePartitionEpoch { .. }) if attempt < MAX_2PC_RETRIES => {
                            retry = true;
                            need_replan = true;
                            break;
                        }
                        Err(DbError::WriteConflict(_) | DbError::KeyLocked { .. } | DbError::Deadlock | DbError::LockWaitTimeout)
                            if attempt < MAX_2PC_RETRIES =>
                        {
                            sleep_ms(((attempt as u64 + 1) * 2).min(16)).await;
                            retry = true;
                            break;
                        }
                        Err(e) => {
                            acquired_pess.release().await;
                            return Err(e);
                        }
                        Ok(_) => {
                            acquired_pess.release().await;
                            return Err(int_err("expected PessimisticLocked"));
                        }
                    }
                }
            }
            if retry {
                acquired_pess.release().await;
                if need_replan {
                    let _ = self.catalog.refresh().await;
                    let next = plan_batch(&self.catalog)?;
                    bail_if!(next.iter().any(Option::is_none), conflict_err("schema changed during batch; retry"));
                    plans = next.into_iter().map(Option::unwrap).collect();
                    check_batch_plans(&plans)?;
                    point_pks = extract_point_pks(&plans);
                }
                self.tx_retries_total.fetch_add(1, Ordering::Relaxed);
                continue;
            }
            if !acquired_pess.is_empty() && let Some(k) = key {
                let re_ts = self.alloc_u64().await?;
                match k.lookup(self, slug, re_ts, preferred.as_deref()).await {
                    Ok(Some((ts, aff))) => {
                        acquired_pess.release().await;
                        return Ok(replay(ts, aff));
                    }
                    Ok(None) => {}
                    Err(DbError::ServerBusy(_)) if attempt < MAX_2PC_RETRIES => {
                        acquired_pess.release().await;
                        sleep_ms(((attempt as u64 + 1) * 4).min(20)).await;
                        continue;
                    }
                    Err(e) => {
                        acquired_pess.release().await;
                        return Err(e);
                    }
                }
            }
            let stage_res = self.stage_and_commit((slug, db, sts), plans.clone(), key).await;
            acquired_pess.release().await;
            match stage_res {
                Ok((results, commit_lsn)) => return Ok(Some(batch_resp(results, commit_lsn, started))),
                Err(DbError::StalePartitionEpoch { .. }) if attempt < MAX_2PC_RETRIES => {
                    let _ = self.catalog.refresh().await;
                    let next = plan_batch(&self.catalog)?;
                    bail_if!(next.iter().any(Option::is_none), conflict_err("schema changed during batch; retry"));
                    plans = next.into_iter().map(Option::unwrap).collect();
                    check_batch_plans(&plans)?;
                    point_pks = extract_point_pks(&plans);
                    self.tx_retries_total.fetch_add(1, Ordering::Relaxed);
                    continue;
                }
                Err(DbError::WriteConflict(_) | DbError::KeyLocked { .. } | DbError::LockWaitTimeout)
                    if attempt < MAX_2PC_RETRIES =>
                {
                    self.tx_retries_total.fetch_add(1, Ordering::Relaxed);
                    sleep_ms(((attempt as u64 + 1) * 2).min(16)).await;
                    continue;
                }
                Err(e) => return Err(e),
            }
        }
        Err(conflict_err("2PC batch exceeded retry budget"))
    }
}
