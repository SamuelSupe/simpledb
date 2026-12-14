//! Stateless Distributed 2PC / 1-RTT Async Commit / 1PC Fast-Path Coordinator & Lock Resolver.

use crate::pool::{CellPool, RouterDirectory};
use bytes::Bytes;
use dashmap::DashMap;
use futures::future::try_join_all;
use simpledb_catalog::{GlobalCatalogCache, GlobalTableMeta};
use simpledb_common::config::DistributedConfig;
use simpledb_common::{
    DbError, DbResult, IsolationLevel, Lsn, NodeRole, TenantContext, now_unix_ms,
};
use simpledb_server::internal_dist::wire::{
    DistRpcReq, DistRpcResp, DistWriteOp, ExecPrewriteReq, TableTarget,
};
use simpledb_server::internal_dist::{
    INTERNAL_DIST_RPC_PATH, INTERNAL_HDR_TOKEN, bincode_decode_rpc,
};
use simpledb_server::protocol::{
    BatchStatement, BatchTxResponse, BeginTxResponse, CommitTxResponse, QueryResponse,
};
use simpledb_sql::{DistributedPlan, ExecutionOutput, plan_distributed_sql};
use simpledb_storage::{PercolatorMutation, SecondaryLockCheck, TxnStatusResult};
use simpledb_tso::TsoBatchClient;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex as AsyncMutex, Semaphore, watch};

pub const GLOBAL_TX_PREFIX: &str = "gtx:";
const MAX_2PC_RETRIES: usize = 10;
const MAX_ACTIVE_SESSIONS: usize = 10_000;
const MAX_STAGED_MUTATIONS_PER_TX: usize = 200_000;
const MAX_INFLIGHT_ASYNC_COMMITS: usize = 4_096;
const MAX_BATCH_STATEMENTS: usize = 4_096;

pub type StagedMap = BTreeMap<(String, String, u32, String), Vec<PercolatorMutation>>;
type CommitPart = (String, String, String, Vec<Bytes>);

pub fn meta_target(m: &GlobalTableMeta) -> TableTarget {
    TableTarget::new(&m.tenant_slug, &m.db_name, &m.schema.name)
}

#[derive(Debug)]
pub struct DistTxSession {
    pub tx_id: String,
    pub tenant_slug: String,
    pub database: String,
    pub start_ts: u64,
    pub read_only: bool,
    pub isolation: IsolationLevel,
    pub last_active_ms: u64,
    pub staged: StagedMap,
}

pub struct DistributedRuntime {
    pub cfg: DistributedConfig,
    pub directory: Arc<RouterDirectory>,
    pub catalog: Arc<GlobalCatalogCache>,
    pub tso: TsoBatchClient,
    pub rpc_client: reqwest::Client,
    pub internal_token: Option<String>,
    pub sessions: DashMap<String, Arc<AsyncMutex<DistTxSession>>>,
    pub active_tx_ts: DashMap<u64, u64>,
    async_commit_sem: Arc<Semaphore>,
    stop_tx: watch::Sender<bool>,
    pub tx_1pc_total: AtomicU64,
    pub tx_2pc_async_total: AtomicU64,
    pub tx_2pc_classic_total: AtomicU64,
    pub tx_retries_total: AtomicU64,
    pub locks_resolved_total: AtomicU64,
    pub partial_agg_total: AtomicU64,
    pub splits_total: AtomicU64,
}

impl DistributedRuntime {
    pub fn new(
        cfg: DistributedConfig,
        directory: Arc<RouterDirectory>,
        catalog: Arc<GlobalCatalogCache>,
        tso: TsoBatchClient,
        rpc_client: reqwest::Client,
        internal_token: Option<String>,
    ) -> Arc<Self> {
        let (stop_tx, stop_rx) = watch::channel(false);
        let rt = Arc::new(Self {
            cfg,
            directory,
            catalog,
            tso,
            rpc_client,
            internal_token,
            sessions: DashMap::new(),
            active_tx_ts: DashMap::new(),
            async_commit_sem: Arc::new(Semaphore::new(MAX_INFLIGHT_ASYNC_COMMITS)),
            stop_tx,
            tx_1pc_total: AtomicU64::new(0),
            tx_2pc_async_total: AtomicU64::new(0),
            tx_2pc_classic_total: AtomicU64::new(0),
            tx_retries_total: AtomicU64::new(0),
            locks_resolved_total: AtomicU64::new(0),
            partial_agg_total: AtomicU64::new(0),
            splits_total: AtomicU64::new(0),
        });
        Self::spawn_bg(Arc::downgrade(&rt), stop_rx);
        rt
    }

    /// R2-STAB-2: Gracefully stop background SafeTS/GC loop and revoke any etcd TSO leader lease.
    pub fn shutdown(&self) {
        let _ = self.stop_tx.send(true);
        self.tso.shutdown();
    }

    fn spawn_bg(weak: std::sync::Weak<Self>, mut stop_rx: watch::Receiver<bool>) {
        tokio::spawn(async move {
            let (mut tk, mut step) = (tokio::time::interval(Duration::from_millis(15)), 0u64);
            loop {
                tokio::select! {
                    biased;
                    _ = stop_rx.changed() => {
                        if *stop_rx.borrow() {
                            break;
                        }
                    }
                    _ = tk.tick() => {}
                }
                let Some(rt) = weak.upgrade() else { break };
                step += 1;
                if step.is_multiple_of(333) {
                    let now = now_unix_ms();
                    let exp: Vec<_> = rt
                        .sessions
                        .iter()
                        .filter_map(|e| {
                            let s = e.value().try_lock().ok()?;
                            (now.saturating_sub(s.last_active_ms) > 30_000)
                                .then(|| (e.key().clone(), s.start_ts))
                        })
                        .collect();
                    for (id, st) in exp {
                        rt.sessions.remove(&id);
                        rt.active_tx_ts.remove(&st);
                    }
                }
                if rt.catalog.cached_version() == 0 {
                    continue;
                }
                let latest = match rt.tso.local_server() {
                    Some(s) => s.peek_latest().as_u64(),
                    None => match rt.tso.allocate().await {
                        Ok(ts) => ts.as_u64(),
                        Err(_) => continue,
                    },
                };
                if latest == 0 {
                    continue;
                }
                let safe_ts = latest.min(
                    rt.active_tx_ts
                        .iter()
                        .map(|e| *e.value())
                        .min()
                        .unwrap_or(latest)
                        .saturating_sub(1),
                );
                if step.is_multiple_of(16) {
                    let _ = rt.catalog.refresh().await;
                }
                let gc_sp = if step.is_multiple_of(500) {
                    rt.catalog
                        .store()
                        .advance_gc_safepoint(safe_ts.saturating_sub(1 << 18))
                        .await
                        .map_or(0, |s| s.safe_ts)
                } else {
                    0
                };
                for cell in rt.all_cells() {
                    let topo = cell.snapshot();
                    let Ok(DistRpcResp::Ok(p_safe, p_vis)) = rt
                        .rpc_url(&topo.primary.url, &DistRpcReq::SafeTs(safe_ts, gc_sp, 0))
                        .await
                    else {
                        continue;
                    };
                    for rep in &topo.replicas {
                        if rep.healthy.load(Ordering::Acquire)
                            && let Ok(DistRpcResp::Ok(lsn, _)) = rt
                                .rpc_url(&rep.url, &DistRpcReq::SafeTs(p_safe, gc_sp, p_vis))
                                .await
                        {
                            rep.observe_safe_ts(lsn);
                        }
                    }
                }
            }
        });
    }

    pub fn all_cells(&self) -> Vec<Arc<CellPool>> {
        let mut out: Vec<_> = self
            .directory
            .cells
            .iter()
            .map(|e| e.value().clone())
            .collect();
        if out.is_empty() {
            out.push(self.directory.default_cell.clone());
        }
        out.sort_by(|a, b| a.cell_id.cmp(&b.cell_id));
        out
    }
    pub fn cell_pool(&self, cid: &str) -> DbResult<Arc<CellPool>> {
        self.directory
            .cells
            .get(cid)
            .map(|c| c.value().clone())
            .or_else(|| {
                (self.directory.default_cell.cell_id == cid)
                    .then(|| self.directory.default_cell.clone())
            })
            .ok_or_else(|| DbError::Storage(format!("cell '{cid}' not registered")))
    }
    pub fn pick_read_url(
        &self,
        cid: &str,
        read_ts: u64,
        primary_only: bool,
    ) -> DbResult<(String, bool)> {
        let cell = self.cell_pool(cid)?;
        if !primary_only {
            for r in &cell.snapshot().replicas {
                if r.healthy.load(Ordering::Acquire)
                    && !r.draining.load(Ordering::Acquire)
                    && r.safe_ts.load(Ordering::Acquire) >= read_ts
                {
                    return Ok((r.url.clone(), true));
                }
            }
        }
        Ok((cell.primary().url.clone(), false))
    }
    pub async fn rpc_cell(&self, cid: &str, req: &DistRpcReq) -> DbResult<DistRpcResp> {
        self.rpc_url(&self.cell_pool(cid)?.primary().url, req).await
    }
    pub async fn broadcast_rpc(
        &self,
        cells: &[String],
        req: &DistRpcReq,
    ) -> DbResult<Vec<DistRpcResp>> {
        try_join_all(
            cells
                .iter()
                .map(|cid| async move { self.rpc_cell(cid, req).await }),
        )
        .await
    }
    pub async fn rpc_url(&self, base: &str, req: &DistRpcReq) -> DbResult<DistRpcResp> {
        let body =
            bincode::serialize(req).map_err(|e| DbError::Internal(format!("bincode: {e}")))?;
        let url = format!("{}{INTERNAL_DIST_RPC_PATH}", base.trim_end_matches('/'));
        let mut b = self
            .rpc_client
            .post(&url)
            .header("content-type", "application/octet-stream")
            .body(body);
        if let Some(ref tok) = self.internal_token {
            b = b.header(INTERNAL_HDR_TOKEN, tok.as_str());
        }
        let r = b
            .send()
            .await
            .map_err(|e| DbError::ServerBusy(format!("rpc {url}: {e}")))?;
        let st = r.status();
        let raw = r
            .bytes()
            .await
            .map_err(|e| DbError::ServerBusy(format!("rpc {url}: {e}")))?;
        if !st.is_success() {
            return Err(DbError::ServerBusy(format!(
                "rpc {url} {st}: {}",
                String::from_utf8_lossy(&raw)
            )));
        }
        bincode_decode_rpc::<DbResult<DistRpcResp>>(&raw)
            .map_err(|e| DbError::Corruption(format!("rpc dec: {e}")))?
    }
    /// SEC-V20-1 + R2-SEC-1: Authenticate client tenant + API key/JWT against tenant's owning Cell
    /// and return the full `TenantContext` (including fine-grained RBAC grants and quotas).
    pub async fn authenticate_client(
        &self,
        slug: &str,
        bearer: Option<&str>,
    ) -> DbResult<TenantContext> {
        let url = self.directory.resolve_cell(slug).primary().url.clone();
        match self
            .rpc_url(
                &url,
                &DistRpcReq::AuthenticateTenant(slug.into(), bearer.map(str::to_string)),
            )
            .await?
        {
            DistRpcResp::Authenticated(ctx) => Ok(ctx),
            _ => Err(DbError::Internal(
                "expected Authenticated from AuthenticateTenant".into(),
            )),
        }
    }

    pub async fn resolve_encountered_lock(
        &self,
        meta: &GlobalTableMeta,
        pk_hex: &str,
        p_part: u32,
        lock_ts: u64,
        caller_ts: u64,
        enc_cid: Option<&str>,
    ) -> DbResult<()> {
        let pk = Bytes::from(hex::decode(pk_hex).map_err(|e| DbError::Corruption(e.to_string()))?);
        let spec = meta
            .schema
            .partition
            .as_ref()
            .ok_or_else(|| DbError::Internal("missing spec".into()))?;
        let p_cid = spec
            .placement_for(p_part)
            .ok_or_else(|| DbError::Internal("unknown primary".into()))?
            .cell_id
            .clone();
        tokio::time::sleep(Duration::from_millis(2)).await;
        let DistRpcResp::TxnStatus(status) = self
            .rpc_cell(
                &p_cid,
                &DistRpcReq::CheckTxnStatus(
                    meta_target(meta),
                    pk.clone(),
                    lock_ts,
                    caller_ts,
                    true,
                ),
            )
            .await?
        else {
            return Err(DbError::Internal("expected TxnStatus".into()));
        };
        let sweep = |cts: u64, ks: Vec<(u32, Bytes)>| async move {
            self.resolve_across_cells(meta, lock_ts, cts, ks).await?;
            if let Some(cid) = enc_cid {
                let _ = self
                    .rpc_cell(
                        cid,
                        &DistRpcReq::ResolveLock(meta_target(meta), lock_ts, cts, Vec::new()),
                    )
                    .await;
            }
            Ok::<(), DbError>(())
        };
        match status {
            TxnStatusResult::Committed { commit_ts } => {
                sweep(commit_ts, vec![(p_part, pk)]).await?
            }
            TxnStatusResult::RolledBack | TxnStatusResult::LockNotFound => {
                sweep(0, vec![(p_part, pk)]).await?
            }
            TxnStatusResult::Locked {
                ttl_remaining_ms,
                min_commit_ts,
                use_async_commit: true,
                secondaries,
            } => {
                if ttl_remaining_ms > 0 {
                    tokio::time::sleep(Duration::from_millis(ttl_remaining_ms.min(8))).await;
                    return Ok(());
                }
                let mut by_p: BTreeMap<u32, Vec<Bytes>> = BTreeMap::new();
                for (pid, k) in &secondaries {
                    by_p.entry(*pid).or_default().push(k.clone());
                }
                let checks = try_join_all(by_p.into_iter().map(|(pid, ks)| {
                    let cid = spec
                        .placement_for(pid)
                        .map(|p| p.cell_id.clone())
                        .ok_or_else(|| DbError::Internal("unknown sec".into()));
                    async move {
                        match self
                            .rpc_cell(
                                &cid?,
                                &DistRpcReq::CheckSecondaries(meta_target(meta), lock_ts, ks),
                            )
                            .await?
                        {
                            DistRpcResp::SecondaryCheck(c) => Ok(c),
                            _ => Err(DbError::Internal("expected SecondaryCheck".into())),
                        }
                    }
                }))
                .await?;
                let (mut max_min, mut auth, mut abort) = (min_commit_ts, None, false);
                for c in checks {
                    match c {
                        SecondaryLockCheck::AllLocked { max_min_commit_ts } => {
                            max_min = max_min.max(max_min_commit_ts)
                        }
                        SecondaryLockCheck::AlreadyCommitted { commit_ts } => {
                            auth = Some(commit_ts)
                        }
                        SecondaryLockCheck::Aborted => {
                            abort = true;
                            break;
                        }
                    }
                }
                let mut all = secondaries;
                all.push((p_part, pk));
                self.resolve_across_cells(
                    meta,
                    lock_ts,
                    if abort { 0 } else { auth.unwrap_or(max_min) },
                    all,
                )
                .await?;
            }
            TxnStatusResult::Locked {
                ttl_remaining_ms, ..
            } => tokio::time::sleep(Duration::from_millis(ttl_remaining_ms.min(10))).await,
        }
        Ok(())
    }

    async fn resolve_across_cells(
        &self,
        meta: &GlobalTableMeta,
        sts: u64,
        cts: u64,
        pks: Vec<(u32, Bytes)>,
    ) -> DbResult<()> {
        let spec = meta.schema.partition.as_ref().unwrap();
        let mut by_c: HashMap<String, Vec<Bytes>> = HashMap::new();
        for (pid, k) in pks {
            if let Some(pl) = spec.placement_for(pid) {
                by_c.entry(pl.cell_id.clone()).or_default().push(k);
            }
        }
        let resps = try_join_all(by_c.into_iter().map(|(c, ks)| async move {
            self.rpc_cell(
                &c,
                &DistRpcReq::ResolveLock(meta_target(meta), sts, cts, ks),
            )
            .await
        }))
        .await?;
        let n: usize = resps
            .into_iter()
            .map(|r| {
                if let DistRpcResp::Resolved(x) = r {
                    x
                } else {
                    0
                }
            })
            .sum();
        self.locks_resolved_total
            .fetch_add(n as u64, Ordering::Relaxed);
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn run_1pc_with_retry(
        &self,
        meta: &GlobalTableMeta,
        cid: &str,
        sts_opt: Option<u64>,
        pk: Bytes,
        p_part: u32,
        epoch: u64,
        op: DistWriteOp,
    ) -> DbResult<(Vec<u64>, u64)> {
        for attempt in 0..=MAX_2PC_RETRIES {
            let sts = match sts_opt {
                Some(s) => s,
                None => self.tso.allocate().await?.as_u64(),
            };
            let req = DistRpcReq::ExecPrewrite(ExecPrewriteReq {
                target: meta_target(meta),
                expected_epoch: epoch,
                start_ts: sts,
                primary_key: pk.clone(),
                primary_partition: p_part,
                ttl_ms: self.cfg.lock_ttl_ms,
                use_async_commit: false,
                secondaries: Vec::new(),
                min_commit_ts: sts + 1,
                is_1pc: true,
                op: op.clone(),
            });
            match self.rpc_cell(cid, &req).await {
                Ok(DistRpcResp::Prewritten(mcts, cts_o, aff, _)) => {
                    self.tx_1pc_total.fetch_add(1, Ordering::Relaxed);
                    let cts = cts_o.unwrap_or(mcts);
                    self.tso.advance_at_least(cts);
                    return Ok((aff, cts));
                }
                Ok(_) => return Err(DbError::Internal("expected Prewritten".into())),
                Err(e)
                    if attempt < MAX_2PC_RETRIES
                        && (sts_opt.is_none() || matches!(e, DbError::KeyLocked { .. }))
                        && self.handle_retryable(meta, &e, sts, attempt).await? =>
                {
                    continue;
                }
                Err(e) => return Err(e),
            }
        }
        Err(DbError::WriteConflict("1PC exceeded retry budget".into()))
    }

    pub async fn try_execute_tx_batch(
        self: &Arc<Self>,
        slug: &str,
        db: &str,
        stmts: &[BatchStatement],
        auth_ctx: Option<&TenantContext>,
    ) -> DbResult<Option<BatchTxResponse>> {
        if stmts.is_empty() {
            return Ok(None);
        }
        // R2-STAB-3: Cap batch size to prevent memory / lock exhaustion DoS.
        if stmts.len() > MAX_BATCH_STATEMENTS {
            return Err(DbError::QueryLimitExceeded(format!(
                "distributed tx batch exceeds max statements ({MAX_BATCH_STATEMENTS})"
            )));
        }
        let started = Instant::now();
        let plans: Vec<Option<DistributedPlan>> = stmts
            .iter()
            .map(|s| plan_distributed_sql(slug, db, &s.sql, &s.params, &self.catalog))
            .collect::<DbResult<_>>()?;
        if plans.iter().all(Option::is_none) {
            return Ok(None);
        }
        if plans.iter().any(Option::is_none) {
            return Err(DbError::Unsupported(
                "mixing partitioned and non-partitioned tables in /v1/tx/batch".into(),
            ));
        }
        let plans: Vec<_> = plans.into_iter().map(Option::unwrap).collect();
        // R2-SEC-1: Enforce fine-grained RBAC grants on every statement in the batch.
        if let Some(ctx) = auth_ctx {
            for p in &plans {
                crate::dist_exec::check_plan_rbac(ctx, p)?;
            }
        }
        if let Some(DistributedPlan::DistributedDml { meta: m0, pk_logical_key: Some(_), .. }) = plans.first()
            && !m0.schema.indexes.iter().any(|i| i.is_global)
            && plans.iter().all(|p| matches!(p, DistributedPlan::DistributedDml { meta, pk_logical_key: Some(_), targets, .. } if meta.schema.table_id == m0.schema.table_id && targets.len() == 1))
        {
            return self.exec_fused_point_batch(slug, db, stmts, m0.clone(), plans, started).await.map(Some);
        }
        let sts = self.tso.allocate().await?.as_u64();
        self.active_tx_ts.insert(sts, sts);
        let _pin = ActiveTsPin(&self.active_tx_ts, sts);
        let (mut staged, mut results) = (BTreeMap::new(), Vec::with_capacity(plans.len()));
        for p in plans {
            results.push(QueryResponse::from_output(
                self.stage_plan_into_map(slug, db, sts, p, &mut staged)
                    .await?,
                NodeRole::Primary,
                0.0,
            ));
        }
        let commit_lsn = self.commit_staged_mutations(slug, sts, staged).await?;
        Ok(Some(BatchTxResponse {
            results,
            commit_lsn,
            duration_ms: started.elapsed().as_secs_f64() * 1000.0,
        }))
    }

    async fn exec_fused_point_batch(
        self: &Arc<Self>,
        slug: &str,
        db: &str,
        stmts: &[BatchStatement],
        mut meta: Arc<GlobalTableMeta>,
        mut plans: Vec<DistributedPlan>,
        started: Instant,
    ) -> DbResult<BatchTxResponse> {
        for attempt in 0..=MAX_2PC_RETRIES {
            let sts = self.tso.allocate().await?.as_u64();
            self.active_tx_ts.insert(sts, sts);
            let _pin = ActiveTsPin(&self.active_tx_ts, sts);
            let mut groups: BTreeMap<
                String,
                (
                    Vec<usize>,
                    Vec<(String, Vec<simpledb_common::Datum>)>,
                    Vec<(u32, Bytes)>,
                ),
            > = BTreeMap::new();
            let mut all_pks = Vec::with_capacity(plans.len());
            for (i, p) in plans.iter().enumerate() {
                if let DistributedPlan::DistributedDml {
                    targets,
                    pk_logical_key: Some(lk),
                    sql,
                    params,
                    ..
                } = p
                {
                    let pl = &targets[0];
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
                    .run_1pc_with_retry(
                        &meta,
                        &cid,
                        Some(sts),
                        ks[0].1.clone(),
                        ks[0].0,
                        meta.partition_epoch,
                        DistWriteOp::SqlStatements(st),
                    )
                    .await
                {
                    Ok((aff, cts)) => {
                        return Ok(build_batch_resp(
                            plans.len(),
                            vec![(idxs, aff)],
                            cts,
                            started,
                        ));
                    }
                    Err(e)
                        if attempt < MAX_2PC_RETRIES
                            && self.handle_retryable(&meta, &e, sts, attempt).await? =>
                    {
                        self.replan_on_epoch(slug, db, stmts, &e, &mut meta, &mut plans);
                        continue;
                    }
                    Err(e) => return Err(e),
                }
            }
            all_pks.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
            all_pks.dedup();
            let ((p_part, p_key), secs) = (all_pks[0].clone(), all_pks[1..].to_vec());
            let use_async = self.can_async(all_pks.len(), &secs)
                && !meta.schema.indexes.iter().any(|i| !i.is_global);
            let gvec: Vec<_> = groups.into_iter().collect();
            let reqs: Vec<_> = gvec
                .iter()
                .map(|(cid, (_, st, ks))| {
                    let is_p = ks.iter().any(|(pid, k)| *pid == p_part && *k == p_key);
                    (
                        meta.db_name.clone(),
                        meta.schema.name.clone(),
                        cid.clone(),
                        ks.iter().map(|(_, k)| k).collect::<HashSet<_>>().len(),
                        self.mk_pw(
                            meta_target(&meta),
                            meta.partition_epoch,
                            sts,
                            p_key.clone(),
                            p_part,
                            use_async,
                            if is_p && use_async {
                                secs.clone()
                            } else {
                                Vec::new()
                            },
                            DistWriteOp::SqlStatements(st.clone()),
                        ),
                    )
                })
                .collect();
            let (first_err, ok_parts, affs, max_min, all_locked) =
                self.fanout_prewrites(reqs, sts).await;
            if let Some((_, _, _, err)) = first_err {
                self.rollback_parts(&meta.tenant_slug, sts, ok_parts).await;
                if attempt < MAX_2PC_RETRIES
                    && self.handle_retryable(&meta, &err, sts, attempt).await?
                {
                    self.replan_on_epoch(slug, db, stmts, &err, &mut meta, &mut plans);
                    continue;
                }
                return Err(err);
            }
            let chunks: Vec<_> = gvec
                .into_iter()
                .zip(affs)
                .map(|((_, (idxs, _, _)), a)| (idxs, a))
                .collect();
            if ok_parts.is_empty() {
                return Ok(build_batch_resp(plans.len(), chunks, sts, started));
            }
            let p_cid = meta
                .schema
                .partition
                .as_ref()
                .and_then(|s| s.placement_for(p_part))
                .map(|p| p.cell_id.clone())
                .ok_or_else(|| DbError::Internal("missing primary".into()))?;
            let cts = self
                .finish_2pc(
                    &meta.tenant_slug,
                    sts,
                    max_min,
                    use_async && all_locked,
                    (&meta.db_name, &meta.schema.name, &p_cid),
                    ok_parts,
                )
                .await?;
            return Ok(build_batch_resp(plans.len(), chunks, cts, started));
        }
        Err(DbError::WriteConflict(
            "2PC batch exceeded retry budget".into(),
        ))
    }

    fn can_async(&self, nkeys: usize, secs: &[(u32, Bytes)]) -> bool {
        self.cfg.async_commit
            && nkeys <= self.cfg.async_commit_max_keys
            && secs.iter().map(|(_, k)| k.len() + 4).sum::<usize>()
                <= self.cfg.async_commit_max_secondary_bytes
    }
    #[allow(clippy::too_many_arguments)]
    fn mk_pw(
        &self,
        target: TableTarget,
        expected_epoch: u64,
        start_ts: u64,
        primary_key: Bytes,
        primary_partition: u32,
        use_async_commit: bool,
        secondaries: Vec<(u32, Bytes)>,
        op: DistWriteOp,
    ) -> ExecPrewriteReq {
        ExecPrewriteReq {
            target,
            expected_epoch,
            start_ts,
            primary_key,
            primary_partition,
            ttl_ms: self.cfg.lock_ttl_ms,
            use_async_commit,
            secondaries,
            min_commit_ts: start_ts + 1,
            is_1pc: false,
            op,
        }
    }

    async fn fanout_prewrites(
        &self,
        reqs: Vec<(String, String, String, usize, ExecPrewriteReq)>,
        sts: u64,
    ) -> (
        Option<(String, String, String, DbError)>,
        Vec<CommitPart>,
        Vec<Vec<u64>>,
        u64,
        bool,
    ) {
        let outs = futures::future::join_all(reqs.into_iter().map(
            |(db, tbl, cid, exp_k, r)| async move {
                (
                    db,
                    tbl,
                    cid.clone(),
                    exp_k,
                    self.rpc_cell(&cid, &DistRpcReq::ExecPrewrite(r)).await,
                )
            },
        ))
        .await;
        let (mut err, mut ok, mut affs, mut max_min, mut all_l) = (
            None,
            Vec::new(),
            Vec::with_capacity(outs.len()),
            sts + 1,
            true,
        );
        for (db, tbl, cid, exp_k, res) in outs {
            match res {
                Ok(DistRpcResp::Prewritten(mcts, _, aff, wkeys)) => {
                    if wkeys.len() < exp_k {
                        all_l = false;
                    }
                    max_min = max_min.max(mcts);
                    if !wkeys.is_empty() {
                        ok.push((db, tbl, cid, wkeys));
                    }
                    affs.push(aff);
                }
                Ok(_) => {
                    err.get_or_insert((
                        db,
                        tbl,
                        cid,
                        DbError::Internal("expected Prewritten".into()),
                    ));
                }
                Err(e) => {
                    if err.is_none() {
                        err = Some((db, tbl, cid, e));
                    }
                }
            }
        }
        (err, ok, affs, max_min, all_l)
    }

    fn replan_on_epoch(
        &self,
        slug: &str,
        db: &str,
        stmts: &[BatchStatement],
        err: &DbError,
        meta: &mut Arc<GlobalTableMeta>,
        plans: &mut Vec<DistributedPlan>,
    ) {
        if let Some(m) =
            self.catalog
                .get_cached(&meta.tenant_slug, &meta.db_name, &meta.schema.name)
        {
            *meta = m;
        }
        if matches!(err, DbError::StalePartitionEpoch { .. }) {
            let next: Vec<_> = stmts
                .iter()
                .filter_map(|s| {
                    plan_distributed_sql(slug, db, &s.sql, &s.params, &self.catalog)
                        .ok()
                        .flatten()
                })
                .collect();
            if next.len() == stmts.len() {
                *plans = next;
            }
        }
    }

    async fn stage_cell_retry(
        &self,
        meta: &GlobalTableMeta,
        cid: &str,
        sts: u64,
        req: &DistRpcReq,
    ) -> DbResult<(
        Vec<u64>,
        Vec<PercolatorMutation>,
        Vec<(Option<simpledb_common::Row>, Option<simpledb_common::Row>)>,
    )> {
        for _ in 0..=MAX_2PC_RETRIES {
            match self.rpc_cell(cid, req).await {
                Ok(DistRpcResp::Staged(a, m, d)) => return Ok((a, m, d)),
                Ok(_) => return Err(DbError::Internal("expected Staged".into())),
                Err(DbError::KeyLocked {
                    primary_key_hex,
                    primary_partition,
                    start_ts: lts,
                    ..
                }) => {
                    let _ = self
                        .resolve_encountered_lock(
                            meta,
                            &primary_key_hex,
                            primary_partition,
                            lts,
                            sts,
                            Some(cid),
                        )
                        .await;
                }
                Err(e) => return Err(e),
            }
        }
        Err(DbError::LockWaitTimeout)
    }

    pub fn collect_overlay(
        staged: &StagedMap,
        db: &str,
        tbl: &str,
        cid: &str,
    ) -> Vec<PercolatorMutation> {
        staged
            .iter()
            .filter(|((d, t, _, c), _)| {
                d.eq_ignore_ascii_case(db) && t.eq_ignore_ascii_case(tbl) && c == cid
            })
            .flat_map(|(_, m)| m.iter().cloned())
            .collect()
    }

    pub async fn stage_plan_into_map(
        &self,
        slug: &str,
        db: &str,
        sts: u64,
        plan: DistributedPlan,
        staged: &mut StagedMap,
    ) -> DbResult<ExecutionOutput> {
        let (meta, tasks, mut deltas) = match plan {
            DistributedPlan::DistributedInsert {
                meta,
                per_partition_rows,
                ignore,
            } => {
                let (spec, track) = (
                    meta.schema.partition.as_ref().unwrap(),
                    meta.schema.indexes.iter().any(|i| i.is_global),
                );
                let (mut tasks, mut ds) =
                    (Vec::with_capacity(per_partition_rows.len()), Vec::new());
                for (pid, rows) in per_partition_rows {
                    let pl = spec
                        .placement_for(pid)
                        .ok_or_else(|| DbError::Internal("missing placement".into()))?
                        .clone();
                    if track {
                        ds.extend(rows.iter().cloned().map(|r| (None, Some(r))));
                    }
                    tasks.push((
                        pl.cell_id,
                        pl.partition_id,
                        DistWriteOp::InsertRows { rows, ignore },
                    ));
                }
                (meta, tasks, ds)
            }
            DistributedPlan::DistributedDml {
                meta,
                targets,
                sql,
                params,
                ..
            } => {
                if targets.is_empty() {
                    return Ok(ExecutionOutput::affected(0, None, sts));
                }
                let mut by_c: BTreeMap<String, u32> = BTreeMap::new();
                for pl in targets {
                    by_c.entry(pl.cell_id).or_insert(pl.partition_id);
                }
                (
                    meta,
                    by_c.into_iter()
                        .map(|(c, p)| {
                            (
                                c,
                                p,
                                DistWriteOp::SqlStatements(vec![(sql.clone(), params.clone())]),
                            )
                        })
                        .collect(),
                    Vec::new(),
                )
            }
            _ => {
                return Err(DbError::Unsupported(
                    "unsupported write batch statement".into(),
                ));
            }
        };
        let futs = tasks.into_iter().map(|(cid, pid, op)| {
            let (m, ov) = (
                meta.clone(),
                Self::collect_overlay(staged, db, &meta.schema.name, &cid),
            );
            let req = DistRpcReq::Stage(TableTarget::new(slug, db, &m.schema.name), sts, op, ov);
            async move {
                Ok::<_, DbError>((
                    cid.clone(),
                    pid,
                    self.stage_cell_retry(&m, &cid, sts, &req).await?,
                ))
            }
        });
        let mut aff = 0u64;
        for (cid, pid, (a, muts, ds)) in try_join_all(futs).await? {
            aff += a.into_iter().sum::<u64>();
            if !muts.is_empty() {
                let cur_total: usize = staged.values().map(Vec::len).sum();
                if cur_total.saturating_add(muts.len()) > MAX_STAGED_MUTATIONS_PER_TX {
                    return Err(DbError::ServerBusy(format!(
                        "distributed transaction staged mutation limit ({MAX_STAGED_MUTATIONS_PER_TX}) exceeded"
                    )));
                }
                staged
                    .entry((db.into(), meta.schema.name.clone(), pid, cid))
                    .or_default()
                    .extend(muts);
            }
            deltas.extend(ds);
        }
        if !deltas.is_empty() {
            self.stage_global_index_deltas(slug, db, &meta, &deltas, sts, staged)
                .await?;
        }
        Ok(ExecutionOutput::affected(aff, None, sts))
    }

    pub async fn commit_staged_mutations(
        self: &Arc<Self>,
        slug: &str,
        sts: u64,
        mut staged: StagedMap,
    ) -> DbResult<Lsn> {
        staged.retain(|_, v| !v.is_empty());
        if staged.is_empty() {
            return Ok(sts);
        }
        let mut by_ct: BTreeMap<(String, String, String), Vec<(u32, PercolatorMutation)>> =
            BTreeMap::new();
        for ((db, tbl, pid, cid), muts) in staged {
            by_ct
                .entry((db, tbl, cid))
                .or_default()
                .extend(muts.into_iter().map(|m| (pid, m)));
        }
        if by_ct.len() == 1 {
            let ((db, tbl, cid), tagged) = by_ct.into_iter().next().unwrap();
            let (pid, pk, muts) = (
                tagged[0].0,
                tagged[0].1.logical_key.clone(),
                tagged.into_iter().map(|(_, m)| m).collect(),
            );
            if let Some(meta) = self.catalog.get_cached(slug, &db, &tbl) {
                return Ok(self
                    .run_1pc_with_retry(
                        &meta,
                        &cid,
                        Some(sts),
                        pk,
                        pid,
                        0,
                        DistWriteOp::RawMutations(muts),
                    )
                    .await?
                    .1);
            }
            let mut r = self.mk_pw(
                TableTarget::new(slug, &db, &tbl),
                0,
                sts,
                pk,
                pid,
                false,
                Vec::new(),
                DistWriteOp::RawMutations(muts),
            );
            r.is_1pc = true;
            let DistRpcResp::Prewritten(mcts, cts_o, _, _) =
                self.rpc_cell(&cid, &DistRpcReq::ExecPrewrite(r)).await?
            else {
                return Err(DbError::Internal("expected Prewritten".into()));
            };
            let cts = cts_o.unwrap_or(mcts);
            self.tso.advance_at_least(cts);
            return Ok(cts);
        }
        let entries: Vec<_> = by_ct.into_iter().collect();
        let ((p_db, p_tbl, p_cid), p_tagged) = (&entries[0].0, &entries[0].1);
        let (p_part, p_key) = (p_tagged[0].0, p_tagged[0].1.logical_key.clone());
        let all_same = entries.iter().all(|((d, t, _), _)| d == p_db && t == p_tbl);
        let (mut secs, mut nkeys) = (Vec::new(), 0usize);
        for (_, t) in &entries {
            for (pid, m) in t {
                nkeys += 1;
                if *pid != p_part || m.logical_key != p_key {
                    secs.push((*pid, m.logical_key.clone()));
                }
            }
        }
        let use_async = all_same && self.can_async(nkeys, &secs);
        for attempt in 0..=MAX_2PC_RETRIES {
            let reqs: Vec<_> = entries
                .iter()
                .enumerate()
                .map(|(i, ((db, tbl, cid), t))| {
                    (
                        db.clone(),
                        tbl.clone(),
                        cid.clone(),
                        0usize,
                        self.mk_pw(
                            TableTarget::new(slug, db, tbl),
                            0,
                            sts,
                            p_key.clone(),
                            p_part,
                            use_async,
                            if i == 0 && use_async {
                                secs.clone()
                            } else {
                                Vec::new()
                            },
                            DistWriteOp::RawMutations(t.iter().map(|(_, m)| m.clone()).collect()),
                        ),
                    )
                })
                .collect();
            let (first_err, ok_parts, _, max_min, _) = self.fanout_prewrites(reqs, sts).await;
            if let Some((edb, etbl, ecid, err)) = first_err {
                if attempt < MAX_2PC_RETRIES
                    && let DbError::KeyLocked {
                        primary_key_hex,
                        primary_partition: lpp,
                        start_ts: lts,
                        ..
                    } = &err
                    && let Some(meta) = self.catalog.get_cached(slug, &edb, &etbl)
                {
                    let _ = self
                        .resolve_encountered_lock(
                            &meta,
                            primary_key_hex,
                            *lpp,
                            *lts,
                            sts,
                            Some(&ecid),
                        )
                        .await;
                    continue;
                }
                self.rollback_parts(slug, sts, ok_parts).await;
                return Err(err);
            }
            return self
                .finish_2pc(
                    slug,
                    sts,
                    max_min,
                    use_async,
                    (p_db, p_tbl, p_cid),
                    ok_parts,
                )
                .await;
        }
        Err(DbError::LockWaitTimeout)
    }

    async fn finish_2pc(
        self: &Arc<Self>,
        slug: &str,
        sts: u64,
        max_min: u64,
        use_async: bool,
        pid: (&str, &str, &str),
        ok_parts: Vec<CommitPart>,
    ) -> DbResult<Lsn> {
        if use_async {
            self.tso.advance_at_least(max_min);
            self.tx_2pc_async_total.fetch_add(1, Ordering::Relaxed);
            self.spawn_commit_async(slug.into(), sts, max_min, ok_parts);
            return Ok(max_min);
        }
        let cts = self.tso.allocate().await?.as_u64().max(max_min);
        self.tso.advance_at_least(cts);
        let (mut primary, mut secs) = (None, Vec::new());
        for p in ok_parts {
            if p.0 == pid.0 && p.1 == pid.1 && p.2 == pid.2 && primary.is_none() {
                primary = Some(p);
            } else {
                secs.push(p);
            }
        }
        if let Some((db, tbl, cid, ks)) = primary {
            self.rpc_cell(
                &cid,
                &DistRpcReq::Commit2pc(TableTarget::new(slug, db, tbl), sts, cts, ks, true),
            )
            .await?;
        }
        self.tx_2pc_classic_total.fetch_add(1, Ordering::Relaxed);
        if !secs.is_empty() {
            self.spawn_commit_async(slug.into(), sts, cts, secs);
        }
        Ok(cts)
    }

    async fn handle_retryable(
        &self,
        meta: &GlobalTableMeta,
        err: &DbError,
        caller: u64,
        attempt: usize,
    ) -> DbResult<bool> {
        match err {
            DbError::KeyLocked {
                primary_key_hex,
                primary_partition,
                start_ts,
                ..
            } => {
                self.tx_retries_total.fetch_add(1, Ordering::Relaxed);
                let _ = self
                    .resolve_encountered_lock(
                        meta,
                        primary_key_hex,
                        *primary_partition,
                        *start_ts,
                        caller,
                        None,
                    )
                    .await;
                Ok(true)
            }
            DbError::WriteConflict(_) => {
                self.tx_retries_total.fetch_add(1, Ordering::Relaxed);
                tokio::time::sleep(Duration::from_millis(((attempt as u64 + 1) * 2).min(12))).await;
                Ok(true)
            }
            DbError::StalePartitionEpoch { .. } => {
                self.tx_retries_total.fetch_add(1, Ordering::Relaxed);
                let _ = self.catalog.refresh().await;
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    async fn rollback_parts(&self, slug: &str, sts: u64, parts: Vec<CommitPart>) {
        let _ = futures::future::join_all(parts.into_iter().map(|(db, tbl, cid, ks)| async move {
            let _ = self
                .rpc_cell(
                    &cid,
                    &DistRpcReq::Rollback2pc(TableTarget::new(slug, db, tbl), sts, ks),
                )
                .await;
        }))
        .await;
    }

    fn spawn_commit_async(
        self: &Arc<Self>,
        slug: String,
        sts: u64,
        cts: u64,
        parts: Vec<CommitPart>,
    ) {
        let (rt_bg, sem) = (self.clone(), self.async_commit_sem.clone());
        tokio::spawn(async move {
            let _permit = sem.acquire_owned().await.ok();
            let _ = futures::future::join_all(parts.into_iter().map(|(db, tbl, cid, ks)| {
                let (rt, req) = (
                    rt_bg.clone(),
                    DistRpcReq::Commit2pc(TableTarget::new(&slug, db, tbl), sts, cts, ks, true),
                );
                async move {
                    for r in 0..4u64 {
                        if rt.rpc_cell(&cid, &req).await.is_ok() {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(10 * (r + 1))).await;
                    }
                }
            }))
            .await;
        });
    }

    pub async fn begin_interactive_tx(
        &self,
        slug: &str,
        db: &str,
        isolation: IsolationLevel,
        read_only: bool,
    ) -> DbResult<BeginTxResponse> {
        if self.sessions.len() >= MAX_ACTIVE_SESSIONS {
            return Err(DbError::ServerBusy(format!(
                "too many active distributed transactions (max {MAX_ACTIVE_SESSIONS})"
            )));
        }
        let (start_ts, tx_id) = (
            self.tso.allocate().await?.as_u64(),
            format!("{GLOBAL_TX_PREFIX}{}", uuid::Uuid::new_v4()),
        );
        self.active_tx_ts.insert(start_ts, start_ts);
        self.sessions.insert(
            tx_id.clone(),
            Arc::new(AsyncMutex::new(DistTxSession {
                tx_id: tx_id.clone(),
                tenant_slug: slug.into(),
                database: db.into(),
                start_ts,
                read_only,
                isolation,
                last_active_ms: now_unix_ms(),
                staged: BTreeMap::new(),
            })),
        );
        Ok(BeginTxResponse {
            tx_id,
            read_lsn: start_ts,
            expires_in_secs: 30,
            node_role: NodeRole::Router,
        })
    }

    /// SEC-V20-2: Verify caller tenant owns `tx_id` BEFORE removing or committing the session!
    pub async fn commit_interactive_tx(
        self: &Arc<Self>,
        caller_slug: &str,
        tx_id: &str,
    ) -> DbResult<CommitTxResponse> {
        let started = Instant::now();
        let s_arc = self
            .sessions
            .get(tx_id)
            .map(|e| e.value().clone())
            .ok_or_else(|| DbError::TransactionNotFound(tx_id.into()))?;
        let s = s_arc.lock().await;
        if !s.tenant_slug.eq_ignore_ascii_case(caller_slug) {
            return Err(DbError::Forbidden(format!(
                "tenant '{caller_slug}' cannot commit transaction belonging to another tenant"
            )));
        }
        if self.sessions.remove(tx_id).is_none() {
            return Err(DbError::TransactionNotFound(tx_id.into()));
        }
        let _pin = ActiveTsPin(&self.active_tx_ts, s.start_ts);
        let commit_lsn = if s.read_only || s.staged.is_empty() {
            s.start_ts
        } else {
            self.commit_staged_mutations(&s.tenant_slug, s.start_ts, s.staged.clone())
                .await?
        };
        Ok(CommitTxResponse {
            commit_lsn,
            duration_ms: started.elapsed().as_secs_f64() * 1000.0,
        })
    }

    /// SEC-V20-2: Verify caller tenant owns `tx_id` BEFORE removing or rolling back the session!
    pub async fn rollback_interactive_tx(&self, caller_slug: &str, tx_id: &str) -> DbResult<()> {
        let s_arc = self
            .sessions
            .get(tx_id)
            .map(|e| e.value().clone())
            .ok_or_else(|| DbError::TransactionNotFound(tx_id.into()))?;
        let s = s_arc.lock().await;
        if !s.tenant_slug.eq_ignore_ascii_case(caller_slug) {
            return Err(DbError::Forbidden(format!(
                "tenant '{caller_slug}' cannot rollback transaction belonging to another tenant"
            )));
        }
        if self.sessions.remove(tx_id).is_none() {
            return Err(DbError::TransactionNotFound(tx_id.into()));
        }
        self.active_tx_ts.remove(&s.start_ts);
        Ok(())
    }
}

struct ActiveTsPin<'a>(&'a DashMap<u64, u64>, u64);
impl Drop for ActiveTsPin<'_> {
    fn drop(&mut self) {
        self.0.remove(&self.1);
    }
}

fn build_batch_resp(
    total: usize,
    chunks: Vec<(Vec<usize>, Vec<u64>)>,
    lsn: Lsn,
    started: Instant,
) -> BatchTxResponse {
    let mut results = vec![
        QueryResponse::from_output(
            ExecutionOutput::affected(0, None, lsn),
            NodeRole::Primary,
            0.0
        );
        total
    ];
    for (idxs, affs) in chunks {
        for (i, a) in idxs.into_iter().zip(affs) {
            if let Some(s) = results.get_mut(i) {
                s.rows_affected = a;
            }
        }
    }
    BatchTxResponse {
        results,
        commit_lsn: lsn,
        duration_ms: started.elapsed().as_secs_f64() * 1000.0,
    }
}
