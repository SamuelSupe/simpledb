//! Distributed commit protocols: 1PC, fused batches, Async Commit, classic 2PC, and staging.
use super::{
    AliveGuard, CommitPart, DistributedRuntime, FusedGroup, MAX_1PC_AUTOCOMMIT_RETRIES, MAX_2PC_RETRIES,
    ONE_PC_RETRY_BUDGET, PrewriteOut, StageOut, StagedMap, batch_resp, build_batch_resp,
    encode_secondary_v2, is_fused_eligible, meta_target, primary_reference, raw_op, sleep_ms, split_primary,
};
use crate::{conflict_err, cor_err, int_err, unsup_err};
use bytes::Bytes;
use futures::future::{join_all, try_join_all};
use simpledb_catalog::GlobalTableMeta;
use simpledb_common::{DbError, DbResult, Lsn, NodeRole, Row};
use simpledb_server::internal_dist::wire::{DistRpcReq, DistRpcResp, DistWriteOp, ExecPrewriteReq, TableTarget};
use simpledb_server::protocol::{BatchStatement, BatchTxResponse, QueryResponse};
use simpledb_sql::{DistributedPlan, ExecutionOutput, plan_distributed_sql};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

enum FusedOutcome {
    Committed(Lsn, Vec<Vec<u64>>),
    Empty(Vec<Vec<u64>>),
    Restage,
    RetryableErr(String, DbError),
    FatalErr(DbError),
}

impl DistributedRuntime {
    fn replan_fused(
        &self,
        (slug, db): (&str, &str),
        stmts: &[BatchStatement],
        err: &DbError,
        meta: &mut Arc<GlobalTableMeta>,
        plans: &mut Vec<DistributedPlan>,
        isolation: simpledb_common::IsolationLevel,
    ) -> bool {
        let Some(m) = self.catalog.get_cached(&meta.tenant_slug, &meta.db_name, &meta.schema.name) else {
            return false;
        };
        if m.schema.table_id != meta.schema.table_id
            || m.schema.schema_version != meta.schema.schema_version
            || m.partition_epoch != meta.partition_epoch
            || matches!(err, DbError::StalePartitionEpoch { .. })
        {
            let next: Vec<_> = stmts
                .iter()
                .filter_map(|s| plan_distributed_sql(slug, db, &s.sql, &s.params, &self.catalog).ok().flatten())
                .collect();
            ret_if!(next.len() != stmts.len() || !is_fused_eligible(&m, &next, isolation), false);
            (*meta, *plans) = (m, next);
        }
        is_fused_eligible(meta, plans, isolation)
    }

    pub(crate) async fn drain_prewrites(&self, tables: &[Arc<GlobalTableMeta>]) -> DbResult<()> {
        self.wait_detached_2pc().await;
        let tenants: HashSet<String> = tables.iter().map(|m| m.tenant_slug.to_ascii_lowercase()).collect();
        // RTR-P0-3: Check ALL tables of affected tenants (including cross-table 2PC secondaries).
        let extra = self
            .catalog
            .cached_tables()
            .into_iter()
            .filter(|m| tenants.contains(&m.tenant_slug.to_ascii_lowercase()));
        let (mut ids, mut cells) = (Vec::new(), HashSet::new());
        for m in tables.iter().cloned().chain(extra) {
            let pair = (m.tenant_slug.clone(), m.physical_id());
            if !ids.contains(&pair) { ids.push(pair); }
            if let Some(p) = &m.schema.partition {
                cells.extend(p.distinct_cell_ids());
            }
        }
        for retry in 0..7 {
            if retry == 0 || retry == 4 {
                let _ = self.inspect_locks().await;
            }
            let req = DistRpcReq::InspectTables(ids.clone());
            let samples = try_join_all(cells.iter().map(|c| self.rpc_cell(c, &req))).await?;
            if samples.iter().all(|v| matches!(v, DistRpcResp::Locks(None, _))) {
                return Ok(());
            }
            sleep_ms(2 << retry).await;
        }
        Err(conflict_err("pending distributed commits; retry DDL"))
    }

    /// Scoped prewrite drain for Google F1 table-level DROP TABLE: inspects and resolves
    /// locks only on `target_cells` for `tables`, avoiding stalls from unrelated dead Cells.
    pub(crate) async fn drain_prewrites_scoped(&self, tables: &[Arc<GlobalTableMeta>], target_cells: &[String]) -> DbResult<()> {
        self.wait_detached_2pc().await;
        let ids: Vec<(String, u32)> = tables.iter().map(|m| (m.tenant_slug.clone(), m.physical_id())).collect();
        let cells: HashSet<String> = target_cells.iter().cloned().collect();
        for retry in 0..7 {
            let req = DistRpcReq::InspectTables(ids.clone());
            let samples = try_join_all(cells.iter().map(|c| self.rpc_cell(c, &req))).await?;
            if samples.iter().all(|v| matches!(v, DistRpcResp::Locks(None, _))) {
                return Ok(());
            }
            if retry == 0 || retry == 4 {
                for (cid, resp) in cells.iter().zip(samples.iter()) {
                    if let DistRpcResp::Locks(_, locks) = resp {
                        for l in locks {
                            if let Some(m) = tables.iter().find(|m| m.physical_id() == l.table_id) {
                                let _ = self
                                    .resolve_encountered_lock_ttl(m, &hex::encode(&l.primary_key), l.primary_partition, l.start_ts, 0, 0, Some(cid))
                                    .await;
                            }
                        }
                    }
                }
            }
            sleep_ms(2 << retry).await;
        }
        Err(conflict_err("pending distributed commits; retry DDL"))
    }

    async fn exec_1pc(self: &Arc<Self>, cid: &str, mut req: ExecPrewriteReq) -> DbResult<(Vec<u64>, u64)> {
        req.is_1pc = true;
        let (rt, cid, dg) = (self.clone(), cid.to_owned(), self.enter_detached_2pc());
        tokio::spawn(async move {
            let _dg = dg;
            let sts = req.start_ts;
            let started = Instant::now();
            let response = rt.rpc_cell(&cid, &DistRpcReq::ExecPrewrite(req)).await;
            rt.one_pc_rpc_us.fetch_add(started.elapsed().as_micros() as u64, std::sync::atomic::Ordering::Relaxed);
            let response = response?;
            let DistRpcResp::Prewritten(mcts, cts_o, aff, _) = response else {
                return Err(int_err("expected Prewritten"));
            };
            let cts = cts_o.unwrap_or(mcts);
            let started = Instant::now();
            let advanced = rt.tso.try_advance_at_least(cts).await;
            rt.one_pc_advance_us.fetch_add(started.elapsed().as_micros() as u64, std::sync::atomic::Ordering::Relaxed);
            advanced.map_err(|e| crate::control::lost_reply(Some(sts), e))?;
            Ok((aff, cts))
        })
        .await
        .map_err(|e| int_err(format!("1PC task panicked: {e}")))?
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn run_1pc_with_retry(
        self: &Arc<Self>,
        meta: &GlobalTableMeta,
        cid: &str,
        sts_opt: Option<u64>,
        pk: Bytes,
        p_part: u32,
        epoch: u64,
        op: DistWriteOp,
    ) -> DbResult<(Vec<u64>, u64)> {
        let started = Instant::now();
        let max_attempts = if sts_opt.is_none() { MAX_1PC_AUTOCOMMIT_RETRIES } else { MAX_2PC_RETRIES };
        for attempt in 0..=max_attempts {
            let sts = match sts_opt {
                Some(s) => s,
                None => self.alloc_u64().await?,
            };
            let tgt = if epoch == 0 {
                TableTarget::new(&meta.tenant_slug, &meta.db_name, &meta.schema.name)
            } else {
                meta_target(meta)
            };
            let mut r = self.mk_pw(tgt, epoch, sts, pk.clone(), p_part, false, vec![], op.clone());
            let max_c = match &op {
                DistWriteOp::RawMutationsAt(ms) => ms.iter().map(|(_, c)| *c).max().unwrap_or(sts).max(sts),
                _ => sts,
            };
            r.min_commit_ts = max_c.saturating_add(1);
            match self.exec_1pc(cid, r).await {
                Ok(out) => {
                    self.tx_1pc_total.fetch_add(1, Ordering::Relaxed);
                    return Ok(out);
                }
                Err(e)
                    if attempt < max_attempts
                        && (sts_opt.is_some() || started.elapsed() < ONE_PC_RETRY_BUDGET)
                        && (sts_opt.is_none() || matches!(e, DbError::KeyLocked { .. }))
                        && self.handle_retryable(meta, &e, sts, attempt, Some(cid)).await? =>
                {
                    if sts_opt.is_none() && attempt >= 2 {
                        let jitter_ms = ((sts.wrapping_mul(6364136223846793005) >> 58) & 0x7) + ((attempt as u64).min(12));
                        sleep_ms(jitter_ms).await;
                    }
                    continue;
                }
                Err(e) => return Err(e),
            }
        }
        Err(conflict_err("1PC exceeded retry budget"))
    }

    pub(super) async fn stage_and_commit(
        self: &Arc<Self>,
        loc: (&str, &str, u64),
        plans: Vec<DistributedPlan>,
        isolation: simpledb_common::IsolationLevel,
        key: Option<&crate::replay::ReplayKey>,
    ) -> DbResult<(Vec<QueryResponse>, Lsn)> {
        use simpledb_common::{IsolationPolicy, IsolationRules, ReadKind, ReadVersion};
        let ((slug, db, sts), mut staged, mut results) = (loc, StagedMap::new(), Vec::with_capacity(plans.len()));
        let policy = IsolationPolicy::new(isolation);
        let empty_locks = std::collections::HashMap::new();
        for p in plans {
            let stmt_ts = match policy.read_version(ReadKind::Dml) {
                ReadVersion::TransactionSnapshot => sts,
                ReadVersion::StatementSnapshot | ReadVersion::Current => self.alloc_u64().await?,
            };
            let base_conflict_ts = policy.first_write_conflict_ts(sts, stmt_ts, None);
            let stmt = staged.statement_with_locks(base_conflict_ts, &empty_locks);
            let out = self.stage_plan_into_map(slug, db, stmt_ts, p, stmt.writes).await?;
            stmt.accept();
            results.push(QueryResponse::from_output(out, NodeRole::Primary, 0.0));
        }
        if let Some(k) = key {
            k.stage(&mut staged, &results.iter().map(|r| r.rows_affected).collect::<Vec<_>>())?;
        }
        let lsn = self.commit_staged_mutations(slug, sts, staged).await?;
        for r in &mut results {
            r.lsn = lsn;
        }
        Ok((results, lsn))
    }

    async fn fanout_prewrites(&self, reqs: Vec<(String, String, String, usize, ExecPrewriteReq)>, sts: u64) -> PrewriteOut {
        let outs = join_all(reqs.into_iter().map(|(db, tbl, cid, exp_k, r)| async move {
            (db, tbl, cid.clone(), exp_k, self.rpc_cell(&cid, &DistRpcReq::ExecPrewrite(r)).await)
        }))
        .await;
        let (mut err, mut ok, mut affs, mut max_min, mut all_l) = (None, Vec::new(), Vec::with_capacity(outs.len()), sts + 1, true);
        for (db, tbl, cid, exp_k, res) in outs {
            match res {
                Ok(DistRpcResp::Prewritten(mcts, _, aff, wkeys)) => {
                    all_l &= wkeys.len() >= exp_k;
                    max_min = max_min.max(mcts);
                    if !wkeys.is_empty() {
                        ok.push((db, tbl, cid, wkeys));
                    }
                    affs.push(aff);
                }
                Ok(_) => { err.get_or_insert((db, tbl, cid, int_err("expected Prewritten"))); }
                Err(e) => { err.get_or_insert((db, tbl, cid, e)); }
            }
        }
        (err, ok, affs, max_min, all_l)
    }

    pub(crate) async fn stage_cell_retry(&self, meta: &GlobalTableMeta, cid: &str, sts: u64, req: &DistRpcReq) -> DbResult<StageOut> {
        for _ in 0..=MAX_2PC_RETRIES {
            match self.rpc_cell(cid, req).await {
                Ok(DistRpcResp::Staged(a, m, d)) => return Ok((a, m, d)),
                Ok(_) => return Err(int_err("expected Staged")),
                Err(DbError::KeyLocked { primary_key_hex, primary_partition, start_ts: lts, ttl_ms }) => {
                    let _ = self.resolve_encountered_lock_ttl(meta, &primary_key_hex, primary_partition, lts, sts, ttl_ms, Some(cid)).await;
                }
                Err(e) => return Err(e),
            }
        }
        Err(DbError::LockWaitTimeout)
    }

    async fn finish_2pc(
        self: &Arc<Self>,
        slug: &str,
        (sts, max_min, use_async, eff_async): (u64, u64, bool, bool),
        pid: (&str, &str, &str),
        p_key: &Bytes,
        ok_parts: Vec<CommitPart>,
    ) -> DbResult<Lsn> {
        if eff_async {
            let mut last_err = None;
            for d in [0u64, 20, 40, 80, 160, 320] {
                if d > 0 { sleep_ms(d).await; }
                match self.tso.try_advance_at_least(max_min).await {
                    Ok(()) => {
                        let (primary, secs) = split_primary(ok_parts, pid);
                        let primary = primary.ok_or_else(|| cor_err("missing async primary"))?;
                        self.tx_2pc_async_total.fetch_add(1, Ordering::Relaxed);
                        self.spawn_commit_async(slug.into(), sts, max_min, Some(primary), secs).await;
                        return Ok(max_min);
                    }
                    Err(e) => last_err = Some(e),
                }
            }
            let (last_err, (primary, secs)) = (last_err.unwrap(), split_primary(ok_parts, pid));
            let Some((p_db, p_tbl, p_cid, p_ks)) = primary else {
                return Err(DbError::CommitOutcomeUnknown(format!("missing async primary decision for {sts}")));
            };
            let abort_req = DistRpcReq::Rollback2pc(TableTarget::new(slug, p_db.as_str(), p_tbl.as_str()), sts, p_ks);
            return match self.rpc_cell(&p_cid, &abort_req).await {
                Ok(DistRpcResp::Ok(..)) => {
                    self.rollback_parts(slug, sts, secs).await;
                    Err(last_err)
                }
                _ => Err(DbError::CommitOutcomeUnknown(format!("commit outcome ambiguous after TSO error: {last_err}"))),
            };
        }
        // Phase F1: When locks were prewritten with `use_async_commit = true` but fell back to
        // synchronous confirmation (`eff_async = false`), NEVER allocate a new `cts > max_min`
        // or blindly roll back secondaries on `WriteConflict`: an async lock resolver may have
        // already committed Primary at `max_min` (or higher bumped `eff_cts`).
        if use_async {
            let (primary, secs) = split_primary(ok_parts, pid);
            let Some((db, tbl, cid, ks)) = primary else {
                return Err(DbError::CommitOutcomeUnknown(format!("missing async primary mutation for {sts}")));
            };
            let p_tgt = TableTarget::new(slug, db.as_str(), tbl.as_str());
            if let Err(e) = self.tso.try_advance_at_least(max_min).await {
                let abort_req = DistRpcReq::Rollback2pc(p_tgt, sts, ks);
                return match self.rpc_cell(&cid, &abort_req).await {
                    Ok(DistRpcResp::Ok(..)) => {
                        self.rollback_parts(slug, sts, secs).await;
                        Err(e)
                    }
                    _ => Err(DbError::CommitOutcomeUnknown(format!("async fallback commit outcome ambiguous after TSO error: {e}"))),
                };
            }
            let commit_req = DistRpcReq::Commit2pc(p_tgt.clone(), sts, max_min, ks.clone(), true);
            if let Err(e) = self.rpc_cell(&cid, &commit_req).await {
                let chk = DistRpcReq::CheckTxnStatus(p_tgt.clone(), p_key.clone(), sts, 0, false);
                return match self.rpc_cell(&cid, &chk).await {
                    Ok(DistRpcResp::TxnStatus(simpledb_storage::TxnStatusResult::Committed { commit_ts })) => {
                        self.tx_2pc_async_total.fetch_add(1, Ordering::Relaxed);
                        if !secs.is_empty() {
                            self.spawn_commit_async(slug.into(), sts, commit_ts, None, secs).await;
                        }
                        Ok(commit_ts)
                    }
                    Ok(DistRpcResp::TxnStatus(simpledb_storage::TxnStatusResult::RolledBack)) => {
                        self.rollback_parts(slug, sts, secs).await;
                        Err(e)
                    }
                    Ok(DistRpcResp::TxnStatus(simpledb_storage::TxnStatusResult::Locked { .. })) => {
                        let abort_req = DistRpcReq::Rollback2pc(p_tgt, sts, ks);
                        if matches!(self.rpc_cell(&cid, &abort_req).await, Ok(DistRpcResp::Ok(..))) {
                            self.rollback_parts(slug, sts, secs).await;
                            Err(e)
                        } else {
                            Err(DbError::CommitOutcomeUnknown(format!("async fallback primary decision ambiguous: {e}")))
                        }
                    }
                    _ => Err(DbError::CommitOutcomeUnknown(format!("async fallback primary status unknown: {e}"))),
                };
            }
            self.tx_2pc_async_total.fetch_add(1, Ordering::Relaxed);
            if !secs.is_empty() {
                self.spawn_commit_async(slug.into(), sts, max_min, None, secs).await;
            }
            return Ok(max_min);
        }
        let cts = match self.alloc_u64().await {
            Ok(t) => t.max(max_min),
            Err(e) => {
                self.rollback_parts(slug, sts, ok_parts).await;
                return Err(e);
            }
        };
        if let Err(e) = self.tso.try_advance_at_least(cts).await {
            self.rollback_parts(slug, sts, ok_parts).await;
            return Err(e);
        }
        let (primary, mut secs) = split_primary(ok_parts, pid);
        let Some((db, tbl, cid, ks)) = primary else {
            self.rollback_parts(slug, sts, secs).await;
            return Err(DbError::TransactionAborted("missing primary mutation".into()));
        };
        let commit_req = DistRpcReq::Commit2pc(TableTarget::new(slug, db.as_str(), tbl.as_str()), sts, cts, ks.clone(), true);
        if let Err(e) = self.rpc_cell(&cid, &commit_req).await {
            if matches!(
                e,
                DbError::WriteConflict(_)
                    | DbError::TransactionAborted(_)
                    | DbError::KeyLocked { .. }
                    | DbError::SemanticError(_)
                    | DbError::TableNotFound(_)
            ) {
                secs.push((db, tbl, cid, ks));
                self.rollback_parts(slug, sts, secs).await;
            }
            return Err(e);
        }
        self.tx_2pc_classic_total.fetch_add(1, Ordering::Relaxed);
        if !secs.is_empty() {
            self.spawn_commit_async(slug.into(), sts, cts, None, secs).await;
        }
        Ok(cts)
    }

    async fn handle_retryable(&self, meta: &GlobalTableMeta, err: &DbError, caller: u64, attempt: usize, enc_cid: Option<&str>) -> DbResult<bool> {
        let jitter = |base: u64| -> u64 {
            let mix = caller.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ ((attempt as u64 + 1).wrapping_mul(0xbf58_476d_1ce4_e5b9));
            base + (mix % base.max(4))
        };
        match err {
            DbError::KeyLocked { primary_key_hex, primary_partition, start_ts, ttl_ms } => {
                let _ = self.resolve_encountered_lock_ttl(meta, primary_key_hex, *primary_partition, *start_ts, caller, *ttl_ms, enc_cid).await;
                if attempt >= 2 {
                    sleep_ms(jitter(((attempt as u64) * 2).min(20))).await;
                }
            }
            DbError::WriteConflict(m) => {
                if m.contains("schema") {
                    let _ = self.catalog.refresh().await;
                }
                sleep_ms(jitter(((attempt as u64 + 1) * 2).min(16))).await;
            }
            DbError::StalePartitionEpoch { .. } => {
                let _ = self.catalog.refresh().await;
            }
            _ => return Ok(false),
        }
        self.tx_retries_total.fetch_add(1, Ordering::Relaxed);
        Ok(true)
    }

    async fn rollback_parts(&self, slug: &str, sts: u64, parts: Vec<CommitPart>) {
        join_all(parts.into_iter().map(|(db, tbl, cid, ks)| async move {
            if let Err(e) = self.rpc_cell(&cid, &DistRpcReq::Rollback2pc(TableTarget::new(slug, db, tbl), sts, ks)).await {
                tracing::warn!(start_ts = sts, cell = %cid, "rollback deferred to lock recovery: {e}");
            }
        }))
        .await;
    }

    async fn cancel_prewrites(&self, slug: &str, sts: u64, parts: Vec<CommitPart>, primary: Option<(&TableTarget, &str, &Bytes)>) -> DbResult<()> {
        // A lost prewrite response is not proof of a missing lock. Fence the
        // primary even if its RPC failed, before undoing any async participant.
        if let Some((target, cell, pk)) = primary {
            let abort = DistRpcReq::Rollback2pc(target.clone(), sts, vec![pk.clone()]);
            if !matches!(self.rpc_cell(cell, &abort).await, Ok(DistRpcResp::Ok(..))) {
                return Err(DbError::CommitOutcomeUnknown(format!("transaction {sts} primary decision unknown")));
            }
        }
        self.rollback_parts(slug, sts, parts).await;
        Ok(())
    }

    async fn spawn_commit_async(self: &Arc<Self>, slug: String, sts: u64, cts: u64, primary: Option<CommitPart>, parts: Vec<CommitPart>) {
        let mut sd = self.stop_tx.subscribe();
        let permit = tokio::select! {
            biased;
            _ = crate::wait_shutdown(&mut sd) => return,
            res = tokio::time::timeout(Duration::from_secs(5), self.async_commit_sem.clone().acquire_owned()) => {
                match res {
                    Ok(Ok(p)) => p,
                    _ => {
                        tracing::warn!(start_ts = sts, "async commit permit saturated; deferring to lock recovery");
                        return;
                    }
                }
            }
        };
        let rt_bg = self.clone();
        tokio::spawn(async move {
            let _permit = permit;
            let commit = |(db, tbl, cid, ks): CommitPart| {
                let req = DistRpcReq::Commit2pc(TableTarget::new(&slug, db, tbl), sts, cts, ks, true);
                let (rt, mut sd) = (rt_bg.clone(), rt_bg.stop_tx.subscribe());
                async move {
                    for r in 0..4u64 {
                        if *sd.borrow() { break; }
                        if matches!(rt.rpc_cell_timeout(&cid, &req, Duration::from_secs(10)).await, Ok(DistRpcResp::Ok(..))) {
                            return true;
                        }
                        tokio::select! {
                            _ = crate::wait_shutdown(&mut sd) => break,
                            _ = sleep_ms(10 * (r + 1)) => {}
                        }
                    }
                    false
                }
            };
            // A lost primary acknowledgement must leave all secondaries recoverable.
            if let Some(p) = primary && !commit(p).await {
                return;
            }
            join_all(parts.into_iter().map(commit)).await;
        });
    }

    pub(super) async fn exec_fused_batch(
        self: &Arc<Self>,
        ctx: (&str, &str, &[BatchStatement], Instant),
        mut meta: Arc<GlobalTableMeta>,
        mut plans: Vec<DistributedPlan>,
        isolation: simpledb_common::IsolationLevel,
    ) -> DbResult<Option<BatchTxResponse>> {
        let (slug, db, stmts, started) = ctx;
        for attempt in 0..=MAX_2PC_RETRIES {
            let sts = self.alloc_u64().await?;
            let _pin = self.pin_active_ts(sts);
            let mut groups: BTreeMap<String, FusedGroup> = BTreeMap::new();
            let mut all_pks = Vec::with_capacity(plans.len());
            for (i, p) in plans.iter().enumerate() {
                if let DistributedPlan::DistributedDml { targets, pk_logical_key: Some(lk), sql, params, .. } = p {
                    let Some(pl) = targets.first() else { return Ok(None); };
                    all_pks.push((pl.partition_id, lk.clone()));
                    let g = groups.entry(pl.cell_id.clone()).or_default();
                    g.0.push(i);
                    g.1.push((sql.clone(), params.clone()));
                    g.2.push((pl.partition_id, lk.clone()));
                }
            }
            if groups.len() == 1 {
                let (cid, (idxs, st, ks)) = groups.into_iter().next().unwrap();
                match self
                    .run_1pc_with_retry(&meta, &cid, Some(sts), ks[0].1.clone(), ks[0].0, meta.partition_epoch, DistWriteOp::SqlStatements(st))
                    .await
                {
                    Ok((aff, cts)) => return Ok(Some(build_batch_resp(plans.len(), vec![(idxs, aff)], cts, started))),
                    Err(e) if attempt < MAX_2PC_RETRIES && self.handle_retryable(&meta, &e, sts, attempt, Some(&cid)).await? => {
                        ret_if!(!self.replan_fused((slug, db), stmts, &e, &mut meta, &mut plans, isolation), Ok(None));
                        continue;
                    }
                    Err(e) => return Err(e),
                }
            }
            all_pks.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
            all_pks.dedup();
            // RTR-P1-4: Guard against empty PK list after concurrent schema change replan.
            bail_if!(all_pks.is_empty(), conflict_err("schema changed during fused batch; retry"));
            let ((p_part, p_key), secs) = (all_pks[0].clone(), all_pks[1..].to_vec());
            let use_async = self.can_async(all_pks.len(), &secs) && !meta.schema.indexes.iter().any(|i| !i.is_global);
            // A restarting Router may already know the schema while its Cell
            // routes are still loading. Don't prewrite a subset of the batch.
            for cid in groups.keys() { self.cell_pool(cid)?; }
            let min_commit = sts + 1;
            let gvec: Vec<_> = groups.into_iter().collect();
            let reqs: Vec<_> = gvec
                .iter()
                .map(|(cid, (_, st, ks))| {
                    let is_p = ks.iter().any(|(pid, k)| *pid == p_part && *k == p_key);
                    let uniq = ks.iter().map(|(_, k)| k).collect::<HashSet<_>>().len();
                    let s = if is_p && use_async { secs.clone() } else { Default::default() };
                    let mut pw = self.mk_pw(meta_target(&meta), meta.partition_epoch, sts, p_key.clone(), p_part, use_async, s, DistWriteOp::SqlStatements(st.clone()));
                    pw.min_commit_ts = min_commit;
                    (meta.db_name.clone(), meta.schema.name.clone(), cid.clone(), uniq, pw)
                })
                .collect();
            let p_cid = meta
                .schema
                .partition
                .as_ref()
                .and_then(|s| s.placement_for(p_part))
                .map(|p| p.cell_id.clone())
                .ok_or_else(|| int_err("missing primary"))?;
            let ((alive_guard, alive), (pin, dg)) = (AliveGuard::new(), (self.pin_detached_ts(sts), self.enter_detached_2pc()));
            let (rt, tslug, p_db, p_tbl) = (self.clone(), meta.tenant_slug.clone(), meta.db_name.clone(), meta.schema.name.clone());
            let target = TableTarget::new(&tslug, &p_db, &p_tbl);
            let async_ttl_budget = Duration::from_millis((self.cfg.lock_ttl_ms / 2).max(250) as u64);
            let outcome = tokio::spawn(async move {
                let (_pin, _dg) = (pin, dg);
                let pw_started = Instant::now();
                let (first_err, ok_parts, affs, max_min, all_locked) = rt.fanout_prewrites(reqs, sts).await;
                let anchor = use_async.then_some((&target, p_cid.as_str(), &p_key));
                if let Some((_, _, ecid, err)) = first_err {
                    if let Err(e) = rt.cancel_prewrites(&tslug, sts, ok_parts, anchor).await {
                        return FusedOutcome::FatalErr(e);
                    }
                    return FusedOutcome::RetryableErr(ecid, err);
                }
                if ok_parts.is_empty() { return FusedOutcome::Empty(affs); }
                // RTR-P0-4: If primary OR any secondary matched 0 rows with `use_async`, re-stage.
                let miss_p = !ok_parts.iter().any(|(_, _, cell, ks)| cell == &p_cid && ks.contains(&p_key));
                if miss_p || (use_async && !all_locked) {
                    if let Err(e) = rt.cancel_prewrites(&tslug, sts, ok_parts, anchor).await {
                        return FusedOutcome::FatalErr(e);
                    }
                    return FusedOutcome::Restage;
                }
                // Phase D1 + F1: Fall back to synchronous confirmation at `max_min` if prewrite
                // approached lock_ttl_ms/2; on client disconnect always fence Primary first via
                // `cancel_prewrites` when `use_async == true`.
                let eff_async = use_async && all_locked && pw_started.elapsed() < async_ttl_budget;
                if !alive.load(Ordering::Acquire) && !eff_async {
                    if let Err(e) = rt.cancel_prewrites(&tslug, sts, ok_parts, anchor).await {
                        return FusedOutcome::FatalErr(e);
                    }
                    return FusedOutcome::FatalErr(DbError::TransactionAborted("client disconnected before commit".into()));
                }
                match rt.finish_2pc(&tslug, (sts, max_min, use_async, eff_async), (p_db.as_str(), p_tbl.as_str(), p_cid.as_str()), &p_key, ok_parts).await {
                    Ok(cts) => FusedOutcome::Committed(cts, affs),
                    Err(e) => FusedOutcome::FatalErr(e),
                }
            })
            .await
            .map_err(|e| int_err(format!("2pc task failed: {e}")))?;
            drop(alive_guard);
            match outcome {
                FusedOutcome::Committed(cts, affs) => {
                    return Ok(Some(build_batch_resp(plans.len(), gvec.into_iter().zip(affs).map(|((_, (idxs, _, _)), a)| (idxs, a)).collect(), cts, started)));
                }
                FusedOutcome::Empty(affs) => {
                    return Ok(Some(build_batch_resp(plans.len(), gvec.into_iter().zip(affs).map(|((_, (idxs, _, _)), a)| (idxs, a)).collect(), sts, started)));
                }
                FusedOutcome::Restage => {
                    let next = self.alloc_u64().await?;
                    let _pin = self.pin_active_ts(next);
                    let (results, commit_lsn) = self.stage_and_commit((slug, db, next), plans, isolation, None).await?;
                    return Ok(Some(batch_resp(results, commit_lsn, started)));
                }
                FusedOutcome::RetryableErr(ecid, err) if attempt < MAX_2PC_RETRIES && self.handle_retryable(&meta, &err, sts, attempt, Some(&ecid)).await? => {
                    ret_if!(!self.replan_fused((slug, db), stmts, &err, &mut meta, &mut plans, isolation), Ok(None));
                    continue;
                }
                FusedOutcome::RetryableErr(_, err) | FusedOutcome::FatalErr(err) => return Err(err),
            }
        }
        Err(conflict_err("2PC batch exceeded retry budget"))
    }

    async fn stage_insert_chunk(
        self: &Arc<Self>,
        slug: &str,
        meta: &Arc<GlobalTableMeta>,
        sts: u64,
        rows: &[(u32, Row)],
        ignore: bool,
        staged: &mut StagedMap,
    ) -> DbResult<u64> {
        let spec = meta.schema.partition.as_ref().unwrap();
        let mut by_cell = BTreeMap::<String, (u32, Vec<Row>)>::new();
        for (pid, row) in rows {
            let pl = spec.placement_for(*pid).ok_or_else(|| int_err("missing placement"))?;
            by_cell.entry(pl.cell_id.clone()).or_insert_with(|| (pl.partition_id, vec![])).1.push(row.clone());
        }
        let db = meta.db_name.as_str();
        let futs = by_cell.into_iter().map(|(cid, (pid, crows))| {
            let (m, ov) = (meta.clone(), Self::collect_overlay(staged, db, &meta.schema.name, &cid));
            let req = DistRpcReq::Stage(meta_target(&m), sts, DistWriteOp::InsertRows { rows: crows, ignore }, ov);
            async move { Ok::<_, DbError>((cid.clone(), pid, self.stage_cell_retry(&m, &cid, sts, &req).await?)) }
        });
        let (mut aff, mut deltas) = (0u64, Vec::new());
        for (cid, pid, (a, muts, ds)) in try_join_all(futs).await? {
            aff += a.into_iter().sum::<u64>();
            if !muts.is_empty() { staged.stage(meta, &cid, pid, muts)?; }
            deltas.extend(ds);
        }
        if !deltas.is_empty() {
            self.stage_global_index_deltas(slug, db, meta, &deltas, sts, staged).await?;
        }
        Ok(aff)
    }

    pub async fn stage_plan_into_map(self: &Arc<Self>, slug: &str, _db: &str, sts: u64, plan: DistributedPlan, staged: &mut StagedMap) -> DbResult<ExecutionOutput> {
        if let DistributedPlan::DistributedInsert { meta, per_partition_rows, ignore: true } = &plan
            && meta.schema.indexes.iter().any(|i| i.is_global && i.is_unique)
        {
            // PERF-6a: Optimistic bulk stage + left-first binary split on unique-GIDX DuplicateKey.
            // Preserves exact input-order first-row-wins semantics while cutting 2N serial RTTs to
            // O(1) (2 RTTs) when conflict-free and O(k log(N/k)) when sparse duplicates exist.
            let mut stack: Vec<&[(u32, Row)]> = vec![per_partition_rows.as_slice()];
            let mut accepted = 0u64;
            while let Some(chunk) = stack.pop() {
                if chunk.is_empty() { continue; }
                let mark = staged.checkpoint();
                let res = self.stage_insert_chunk(slug, meta, sts, chunk, true, staged).await;
                staged.finish(mark, res.is_ok());
                match res {
                    Ok(aff) => accepted += aff,
                    Err(DbError::DuplicateKey(_)) if chunk.len() == 1 => continue,
                    Err(DbError::DuplicateKey(_)) => {
                        let mid = chunk.len() / 2;
                        stack.push(&chunk[mid..]);
                        stack.push(&chunk[..mid]);
                    }
                    Err(e) => return Err(e),
                }
            }
            return Ok(ExecutionOutput::affected(accepted, None, sts));
        }
        let (meta, tasks) = match plan {
            DistributedPlan::DistributedInsert { meta, per_partition_rows, ignore } => {
                let aff = self.stage_insert_chunk(slug, &meta, sts, &per_partition_rows, ignore, staged).await?;
                return Ok(ExecutionOutput::affected(aff, None, sts));
            }
            DistributedPlan::DistributedUpsert { meta, per_partition_rows, replace_into, on_dup_sql, row_alias, col_aliases } => {
                let spec = meta.schema.partition.as_ref().ok_or_else(|| int_err("missing partition spec"))?;
                let mut by_cell = BTreeMap::<String, (u32, Vec<Row>)>::new();
                for (pid, row) in per_partition_rows {
                    let pl = spec.placement_for(pid).ok_or_else(|| int_err("missing placement"))?;
                    by_cell.entry(pl.cell_id.clone()).or_insert_with(|| (pl.partition_id, vec![])).1.push(row);
                }
                let tasks: Vec<_> = by_cell
                    .into_iter()
                    .map(|(c, (p, rows))| {
                        (
                            c,
                            p,
                            DistWriteOp::UpsertRows {
                                rows,
                                replace_into,
                                on_dup_sql: on_dup_sql.clone(),
                                row_alias: row_alias.clone(),
                                col_aliases: col_aliases.clone(),
                            },
                        )
                    })
                    .collect();
                (meta, tasks)
            }
            DistributedPlan::DistributedInsertSelect { meta, target_cols, source_plan, ignore, replace_into, on_dup_sql, row_alias, col_aliases } => {
                let has_local = matches!(
                    source_plan.as_ref(),
                    DistributedPlan::Relational { has_unpart_table: true, .. }
                        | DistributedPlan::DistributedJoin { right_unpart: Some(_), .. }
                );
                let src_overlay = if has_local { None } else { Some(&*staged) };
                let src_out = Box::pin(self.execute_read_plan(
                    slug, *source_plan, sts, simpledb_common::ReadPreference::Primary, src_overlay, None,
                )).await?;
                if src_out.rows.is_empty() {
                    return Ok(ExecutionOutput::affected(0, None, sts));
                }
                let spec = meta.schema.partition.as_ref().ok_or_else(|| int_err("missing partition spec"))?;
                let per_partition_rows = simpledb_sql::dist_plan::route_rows_from_values(&meta.schema, spec, &target_cols, src_out.rows)?;
                let next_plan = if replace_into || on_dup_sql.is_some() {
                    DistributedPlan::DistributedUpsert { meta, per_partition_rows, replace_into, on_dup_sql, row_alias, col_aliases }
                } else {
                    DistributedPlan::DistributedInsert { meta, per_partition_rows, ignore }
                };
                return Box::pin(self.stage_plan_into_map(slug, _db, sts, next_plan, staged)).await;
            }
            DistributedPlan::DistributedLimitedDml { meta, targets, is_delete, where_sql, order_by_sql, limit, assignments_sql } => {
                ret_if!(targets.is_empty() || limit == Some(0), Ok(ExecutionOutput::affected(0, None, sts)));
                let esc = |s: &str| format!("`{}`", s.replace('`', "``"));
                let pk_cis = meta.schema.pk_col_indices();
                let mut proj: Vec<String> = pk_cis.iter().map(|&ci| esc(&meta.schema.columns[ci].name)).collect();
                let mut colls: Vec<simpledb_common::Collation> = pk_cis.iter().map(|&ci| meta.schema.columns[ci].collation).collect();
                let mut ord_spec: Vec<(usize, bool, Option<bool>)> = Vec::with_capacity(order_by_sql.len());
                for (expr_sql, desc, nf) in &order_by_sql {
                    let slot = proj.len();
                    proj.push(expr_sql.clone());
                    let c = simpledb_sql::row_io::parse_single_expr(expr_sql)
                        .map(|e| simpledb_sql::expr::expr_collation(&e, &simpledb_sql::row_io::table_scope(&meta.schema, None)))
                        .unwrap_or(simpledb_common::Collation::Utf8mb4Bin);
                    colls.push(c);
                    ord_spec.push((slot, *desc, *nf));
                }
                let mut sel_sql = format!("SELECT {} FROM {}", proj.join(", "), esc(&meta.schema.name));
                if let Some(ref w) = where_sql { sel_sql.push_str(&format!(" WHERE {w}")); }
                let read_plan = DistributedPlan::DistributedSelect {
                    meta: meta.clone(),
                    targets: targets.clone(),
                    sql: sel_sql,
                    params: Vec::new(),
                    sl: Default::default(),
                };
                let mut sel_out = Box::pin(self.execute_read_plan(
                    slug, read_plan, sts, simpledb_common::ReadPreference::Primary, Some(staged), None,
                )).await?;
                if sel_out.rows.is_empty() {
                    return Ok(ExecutionOutput::affected(0, None, sts));
                }
                simpledb_sql::dist_cell::sort_and_slice_collated_nf(&mut sel_out.rows, &ord_spec, 0, limit, &colls);
                let spec = meta.schema.partition.as_ref().ok_or_else(|| int_err("missing partition spec"))?;
                type CellStatements = (u32, Vec<(String, Vec<simpledb_common::Datum>)>);
                let mut per_cell_stmts: BTreeMap<String, CellStatements> = BTreeMap::new();
                for r in sel_out.rows {
                    let pk_vals: Vec<simpledb_common::Datum> = pk_cis.iter().enumerate().map(|(i, &ci)| {
                        simpledb_sql::expr::normalize_datum_for_collation(&r[i], meta.schema.columns[ci].collation)
                    }).collect();
                    let sfx = simpledb_common::codec::encode_pk_suffix(&pk_vals);
                    let pid = simpledb_sql::dist_plan::partition_for_pk(&meta.schema, &sfx)?;
                    let pl = spec.placement_for(pid).ok_or_else(|| int_err("missing placement"))?;
                    let pred = pk_cis.iter().enumerate().map(|(i, &ci)| {
                        let lit = simpledb_sql::expr::datum_to_ast_expr(&r[i]);
                        format!("{} = {}", esc(&meta.schema.columns[ci].name), simpledb_sql::parser::format_mysql_node(&lit))
                    }).collect::<Vec<_>>().join(" AND ");
                    let stmt_sql = if is_delete {
                        format!("DELETE FROM {} WHERE {pred}", esc(&meta.schema.name))
                    } else {
                        format!("UPDATE {} SET {} WHERE {pred}", esc(&meta.schema.name), assignments_sql.as_deref().unwrap_or(""))
                    };
                    per_cell_stmts.entry(pl.cell_id.clone()).or_insert_with(|| (pl.partition_id, Vec::new())).1.push((stmt_sql, Vec::new()));
                }
                let tasks: Vec<_> = per_cell_stmts.into_iter().map(|(c, (p, stmts))| (c, p, DistWriteOp::SqlStatements(stmts))).collect();
                (meta, tasks)
            }
            DistributedPlan::DistributedDml { meta, targets, sql, params, .. } => {
                ret_if!(targets.is_empty(), Ok(ExecutionOutput::affected(0, None, sts)));
                let mut by_c: BTreeMap<String, u32> = BTreeMap::new();
                for pl in targets {
                    by_c.entry(pl.cell_id).or_insert(pl.partition_id);
                }
                let tasks: Vec<_> = by_c
                    .into_iter()
                    .map(|(c, p)| (c, p, DistWriteOp::SqlStatements(vec![(sql.clone(), params.clone())])))
                    .collect();
                (meta, tasks)
            }
            _ => return Err(unsup_err("unsupported write batch statement")),
        };
        let db = meta.db_name.as_str();
        let futs = tasks.into_iter().map(|(cid, pid, op)| {
            let (m, ov) = (meta.clone(), Self::collect_overlay(staged, db, &meta.schema.name, &cid));
            let req = DistRpcReq::Stage(meta_target(&m), sts, op, ov);
            async move { Ok::<_, DbError>((cid.clone(), pid, self.stage_cell_retry(&m, &cid, sts, &req).await?)) }
        });
        let (mut aff, mut deltas) = (0u64, Vec::new());
        for (cid, pid, (a, muts, ds)) in try_join_all(futs).await? {
            aff += a.into_iter().sum::<u64>();
            if !muts.is_empty() {
                staged.stage(&meta, &cid, pid, muts)?;
            }
            deltas.extend(ds);
        }
        if !deltas.is_empty() {
            self.stage_global_index_deltas(slug, db, &meta, &deltas, sts, staged).await?;
        }
        Ok(ExecutionOutput::affected(aff, None, sts))
    }

    pub async fn commit_staged_mutations(self: &Arc<Self>, slug: &str, sts: u64, staged: StagedMap) -> DbResult<Lsn> {
        let by_ct = staged.batches();
        ret_if!(by_ct.is_empty(), Ok(sts));
        let target = |db: &str, tbl: &str| -> DbResult<TableTarget> {
            ret_if!(db.is_empty() && tbl.is_empty(), Ok(TableTarget::new(slug, db, tbl)));
            self.catalog
                .get_cached(slug, db, tbl)
                .map(|m| meta_target(&m))
                .ok_or_else(|| conflict_err("table disappeared during commit"))
        };
        if by_ct.len() == 1 {
            let ((db, tbl, cid), tagged) = by_ct.into_iter().next().unwrap();
            let (pid, pk, op) = (tagged[0].0, tagged[0].1.logical_key.clone(), raw_op(sts, &tagged));
            if let Some(meta) = self.catalog.get_cached(slug, &db, &tbl) {
                return Ok(self.run_1pc_with_retry(&meta, &cid, Some(sts), pk, pid, meta.partition_epoch, op).await?.1);
            }
            let max_c = match &op {
                DistWriteOp::RawMutationsAt(ms) => ms.iter().map(|(_, c)| *c).max().unwrap_or(sts).max(sts),
                _ => sts,
            };
            let mut r = self.mk_pw(target(&db, &tbl)?, 0, sts, pk, pid, false, vec![], op);
            r.min_commit_ts = max_c.saturating_add(1);
            return Ok(self.exec_1pc(&cid, r).await?.1);
        }
        for (_, _, cell) in by_ct.keys() { self.cell_pool(cell)?; }
        let min_commit = self.alloc_u64().await? + 1;
        let entries: Vec<_> = by_ct.into_iter().collect();
        let targets = entries.iter().map(|((db, tbl, _), _)| target(db, tbl)).collect::<DbResult<Vec<_>>>()?;
        let ((p_db, p_tbl, p_cid), p_tagged) = (&entries[0].0, &entries[0].1);
        let (p_part, p_key) = (p_tagged[0].0, p_tagged[0].1.logical_key.clone());
        let all_same = entries.iter().all(|((d, t, _), _)| d == p_db && t == p_tbl);
        let (mut secs, mut nkeys) = (Vec::new(), 0usize);
        for (i, ((_, _, cid), t)) in entries.iter().enumerate() {
            for (j, (pid, m, _)) in t.iter().enumerate() {
                nkeys += 1;
                if i == 0 && j == 0 { continue; }
                if all_same {
                    secs.push((*pid, m.logical_key.clone()));
                } else {
                    secs.push((*pid, encode_secondary_v2(&targets[i], cid, &m.logical_key)?));
                }
            }
        }
        // Phase 2.4: Full Async Commit across single-table, multi-table, GSI, and Idempotency-Key transactions.
        let use_async = self.can_async(nkeys, &secs);
        if entries.iter().all(|((_, _, cid), _)| cid == p_cid) {
            let cell = p_cid.clone();
            let has_rc = entries.iter().any(|(_, t)| t.iter().any(|(_, _, c)| *c > sts));
            let req = if has_rc {
                DistRpcReq::LocalBatchAt(
                    sts,
                    min_commit,
                    targets
                        .iter()
                        .cloned()
                        .zip(entries)
                        .map(|(t, (_, m))| (t, m[0].0, m.into_iter().map(|(_, v, c)| (v, c)).collect()))
                        .collect(),
                )
            } else {
                DistRpcReq::LocalBatch(
                    sts,
                    min_commit,
                    targets
                        .iter()
                        .cloned()
                        .zip(entries)
                        .map(|(t, (_, m))| (t, m[0].0, m.into_iter().map(|(_, v, _)| v).collect()))
                        .collect(),
                )
            };
            // RTR-P1-2 + INV-GEN-1: Retry LocalBatch on transient `KeyLocked` conflicts while holding detached guard.
            for attempt in 0..=MAX_2PC_RETRIES {
                let (rt, c, rq, dg) = (self.clone(), cell.clone(), req.clone(), self.enter_detached_2pc());
                let rpc_res = tokio::spawn(async move {
                    let _dg = dg;
                    let resp = rt.rpc_cell(&c, &rq).await;
                    if let Ok(DistRpcResp::Ok(cts, _)) = &resp {
                        rt.tx_1pc_total.fetch_add(1, Ordering::Relaxed);
                        rt.tso.try_advance_at_least(*cts).await.map_err(|e| crate::control::lost_reply(Some(sts),e))?;
                    }
                    resp
                })
                .await
                .map_err(|e| int_err(format!("local batch task panicked: {e}")))?;
                match rpc_res {
                    Ok(DistRpcResp::Ok(cts, _)) => return Ok(cts),
                    Ok(DistRpcResp::InputLocked(index, DbError::KeyLocked { primary_key_hex, primary_partition: lpp, start_ts: lts, ttl_ms }))
                        if attempt < MAX_2PC_RETRIES =>
                    {
                        // Checking the wrong table can durably roll back a different
                        // participant with the same key and start timestamp.
                        let t = targets.get(index).ok_or_else(|| cor_err("unknown blocked batch input"))?;
                        self.resolve_commit_lock((slug, &t.db, &t.table, &cell), (&primary_key_hex, lpp, lts, ttl_ms), (sts, attempt)).await;
                        sleep_ms(2 << attempt.min(5)).await;
                    }
                    Ok(DistRpcResp::InputLocked(_, e)) | Err(e) => return Err(e),
                    Ok(_) => return Err(int_err("expected local commit")),
                }
            }
            return Err(DbError::LockWaitTimeout);
        }
        let locator = if all_same { p_key.clone() } else { primary_reference(&targets[0], p_cid, &p_key)? };
        let (p_db_s, p_tbl_s, p_cid_s, slug_s) = (p_db.clone(), p_tbl.clone(), p_cid.clone(), slug.to_string());
        let (alive_guard, alive) = AliveGuard::new();
        let (pin, dg) = (self.pin_detached_ts(sts), self.enter_detached_2pc());
        let rt = self.clone();
        let async_ttl_budget = Duration::from_millis((self.cfg.lock_ttl_ms / 2).max(250) as u64);
        let res = tokio::spawn(async move {
            let (_pin, _dg) = (pin, dg);
            let pw_started = Instant::now();
            let mut all_ok_parts: Vec<CommitPart> = Vec::new();
            let mut done_cells: HashMap<(String, String, String), u64> = HashMap::new();
            let anchor_tgt = TableTarget::new(&slug_s, &p_db_s, &p_tbl_s);
            let anchor = use_async.then_some((&anchor_tgt, p_cid_s.as_str(), &p_key));
            for attempt in 0..=MAX_2PC_RETRIES {
                if !alive.load(Ordering::Acquire) {
                    rt.cancel_prewrites(&slug_s, sts, all_ok_parts, anchor).await?;
                    return Err(DbError::TransactionAborted("client disconnected before commit".into()));
                }
                let reqs: Vec<_> = entries
                    .iter()
                    .enumerate()
                    .filter(|(_, (k, _))| !done_cells.contains_key(k))
                    .map(|(i, ((db, tbl, cid), t))| {
                        let pk = if i == 0 { p_key.clone() } else { locator.clone() };
                        let sc = if i == 0 && use_async { secs.clone() } else { Default::default() };
                        let mut pw = rt.mk_pw(
                            targets[i].clone(),
                            targets[i].stamp.map_or(0, |(_, _, ep)| ep),
                            sts,
                            pk,
                            p_part,
                            use_async,
                            sc,
                            raw_op(sts, t),
                        );
                        pw.min_commit_ts = min_commit;
                        (db.clone(), tbl.clone(), cid.clone(), 0usize, pw)
                    })
                    .collect();
                let (first_err, ok_parts, _, mut max_min, _) = rt.fanout_prewrites(reqs, sts).await;
                for part in ok_parts {
                    let k = (part.0.clone(), part.1.clone(), part.2.clone());
                    if done_cells.insert(k, max_min).is_none() {
                        all_ok_parts.push(part);
                    }
                }
                for &m in done_cells.values() {
                    max_min = max_min.max(m);
                }
                if let Some((edb, etbl, ecid, err)) = first_err {
                    if alive.load(Ordering::Acquire)
                        && attempt < MAX_2PC_RETRIES
                        && let DbError::KeyLocked { primary_key_hex, primary_partition: lpp, start_ts: lts, ttl_ms } = &err
                        && rt.resolve_commit_lock((&slug_s, &edb, &etbl, &ecid), (primary_key_hex, *lpp, *lts, *ttl_ms), (sts, attempt)).await
                    {
                        continue;
                    }
                    // RTR-P1-2: Roll back EVERY cell prewritten across ALL retry attempts.
                    rt.cancel_prewrites(&slug_s, sts, all_ok_parts, anchor).await?;
                    return Err(err);
                }
                // Phase D1 + F1: Only use speculative Async Commit when all prewrites succeeded on
                // the first attempt well within lock_ttl_ms/2; otherwise confirm Primary synchronously
                // at `max_min`. On client disconnect, fence Primary first when `use_async == true`.
                let eff_async = use_async && attempt == 0 && pw_started.elapsed() < async_ttl_budget;
                if !alive.load(Ordering::Acquire) && !eff_async {
                    rt.cancel_prewrites(&slug_s, sts, all_ok_parts, anchor).await?;
                    return Err(DbError::TransactionAborted("client disconnected before commit".into()));
                }
                let pid = (p_db_s.as_str(), p_tbl_s.as_str(), p_cid_s.as_str());
                return rt.finish_2pc(&slug_s, (sts, max_min, use_async, eff_async), pid, &p_key, all_ok_parts).await;
            }
            rt.cancel_prewrites(&slug_s, sts, all_ok_parts, anchor).await?;
            Err(DbError::LockWaitTimeout)
        })
        .await
        .map_err(|e| int_err(format!("2pc task failed: {e}")))?;
        drop(alive_guard);
        res
    }
}
