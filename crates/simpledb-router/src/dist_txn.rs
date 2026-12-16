//! Distributed commit coordinator, interactive sessions, and lock recovery.
use crate::control::RouterClock;
use crate::pool::{CellPool, NodeTarget, RouterDirectory};
use crate::{busy_err, conflict_err, cor_err, elapsed_ms, int_err, spawn_poller, unsup_err};
use bytes::Bytes;
use dashmap::DashMap;
use futures::future::{join_all, try_join_all};
use simpledb_catalog::{GlobalCatalogCache, GlobalTableMeta};
use simpledb_common::config::DistributedConfig;
use simpledb_common::{Datum, DbError, DbResult, IsolationLevel, Lsn, NodeRole, ReadPreference, Row};
use simpledb_common::{TenantContext, now_unix_ms};
use simpledb_server::dist_control::Control;
use simpledb_server::internal_dist::bincode_decode_rpc;
use simpledb_server::internal_dist::wire::{DistRpcReq, DistRpcResp, DistWriteOp};
use simpledb_server::internal_dist::wire::{ExecPrewriteReq, TableTarget};
use simpledb_server::protocol::{BatchStatement, BatchTxResponse, BeginTxResponse};
use simpledb_server::protocol::{CommitTxResponse, QueryResponse};
use simpledb_sql::{DistributedPlan, ExecutionOutput, plan_distributed_sql};
use simpledb_storage::{PercolatorMutation, SecondaryLockCheck, TxnStatusResult};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex as AsyncMutex, Notify, OwnedMutexGuard, Semaphore, watch};

pub const GLOBAL_TX_PREFIX: &str = "gtx:";
const MAX_2PC_RETRIES: usize = 10;
const MAX_ACTIVE_SESSIONS: usize = 10_000;
const MAX_BATCH_STATEMENTS: usize = 4_096;
const PRIMARY_V1: &[u8] = b"\xffPR1";
const SECONDARY_V2: &[u8] = b"\0s2:";
static DETACHED_PIN_SEQ: AtomicU64 = AtomicU64::new(1);
enum FusedOutcome { Committed(Lsn, Vec<Vec<u64>>), Empty(Vec<Vec<u64>>), Restage, RetryableErr(String, DbError), FatalErr(DbError) }
struct AliveGuard(Arc<AtomicBool>);
struct Detached2pcGuard(Arc<(AtomicUsize, Notify)>);
structs! { struct OwnedTsPin { rt: Arc<DistributedRuntime>, key: u64 } }
impl AliveGuard { fns! { fn new() -> (Self, Arc<AtomicBool>) { let f = Arc::new(AtomicBool::new(true)); (Self(f.clone()), f) } } }
impl Drop for AliveGuard { fns! { fn drop(&mut self) { self.0.store(false, Ordering::Release); } } }
impl Drop for OwnedTsPin { fns! { fn drop(&mut self) { self.rt.unregister_active_ts(self.key); } } }
impl Drop for Detached2pcGuard { fns! { fn drop(&mut self) { when!(self.0.0.fetch_sub(1, Ordering::AcqRel) == 1 => self.0.1.notify_waiters()); } } }
pub use crate::write_set::WriteSet as StagedMap;
type CommitPart = (String, String, String, Vec<Bytes>);
type FusedGroup = (Vec<usize>, Vec<(String, Vec<Datum>)>, Vec<(u32, Bytes)>);
type StageOut = (Vec<u64>, Vec<PercolatorMutation>, Vec<(Option<Row>, Option<Row>)>);
type PrewriteOut = (Option<(String, String, String, DbError)>, Vec<CommitPart>, Vec<Vec<u64>>, u64, bool);
afns! { async fn sleep_ms(ms: u64) { tokio::time::sleep(Duration::from_millis(ms)).await; } }
fns! {
    pub fn meta_target(m: &GlobalTableMeta) -> TableTarget {
        TableTarget { stamp: Some((m.schema.table_id, m.schema.schema_version, m.partition_epoch)), ..TableTarget::new(&m.tenant_slug, &m.db_name, &m.schema.name) }
    }
    fn orphan_target(slug: &str, tenant_id: u64, table_id: u32) -> TableTarget {
        TableTarget { tenant: slug.into(), db: String::new(), table: String::new(), stamp: (table_id != 0).then_some((table_id, tenant_id, 0)) }
    }
    pub fn primary_reference(target: &TableTarget, cell: &str, key: &Bytes) -> DbResult<Bytes> {
        // RTR-P0-3: Strip mutable `stamp` so DDL bumping schema_version never stalls lock recovery/GC.
        let mut clean = target.clone(); clean.stamp = None;
        let mut buf = PRIMARY_V1.to_vec(); bincode::serialize_into(&mut buf, &(&clean, cell, key)).map_err(int_err)?; Ok(buf.into())
    }
    /// Phase 2.4: Cross-table / GSI / Idempotency-Key Async Commit secondary descriptor.
    pub fn encode_secondary_v2(target: &TableTarget, cell: &str, key: &Bytes) -> DbResult<Bytes> {
        let mut clean = target.clone(); clean.stamp = None;
        let mut buf = SECONDARY_V2.to_vec(); bincode::serialize_into(&mut buf, &(&clean, cell, key)).map_err(int_err)?; Ok(buf.into())
    }
    pub fn decode_secondary_v2(raw: &[u8]) -> Option<(TableTarget, String, Bytes)> {
        raw.strip_prefix(SECONDARY_V2).and_then(|b| bincode_decode_rpc(b).ok())
    }
    fn build_batch_resp(total: usize, chunks: Vec<(Vec<usize>, Vec<u64>)>, lsn: Lsn, started: Instant) -> BatchTxResponse {
        let base = QueryResponse::from_output(ExecutionOutput::affected(0, None, lsn), NodeRole::Primary, 0.0); let mut results = vec![base; total];
        for (idxs, affs) in chunks { for (i, a) in idxs.into_iter().zip(affs) { if let Some(s) = results.get_mut(i) { s.rows_affected = a; } } }
        BatchTxResponse { results, commit_lsn: lsn, duration_ms: elapsed_ms(started) }
    }
    fn batch_resp(results: Vec<QueryResponse>, commit_lsn: Lsn, started: Instant) -> BatchTxResponse {
        BatchTxResponse { results, commit_lsn, duration_ms: elapsed_ms(started) }
    }
    fn commit_resp(commit_lsn: Lsn, started: Instant) -> CommitTxResponse { CommitTxResponse { commit_lsn, duration_ms: elapsed_ms(started) } }
    fn begin_resp(tx_id: String, read_lsn: u64) -> BeginTxResponse {
        BeginTxResponse { tx_id, read_lsn, expires_in_secs: 30, node_role: NodeRole::Router }
    }
    fn is_fused_eligible(m0: &GlobalTableMeta, ps: &[DistributedPlan]) -> bool { !m0.schema.indexes.iter().any(|i| i.is_global) && !ps.is_empty() && ps.iter().all(|p| matches!(p, DistributedPlan::DistributedDml { meta, pk_logical_key: Some(_), targets, .. } if meta.schema.table_id == m0.schema.table_id && targets.len() == 1)) }
    fn split_primary(ok: Vec<CommitPart>, pid: (&str, &str, &str)) -> (Option<CommitPart>, Vec<CommitPart>) { let (mut p, mut s) = (None, vec![]); for x in ok { if x.0 == pid.0 && x.1 == pid.1 && x.2 == pid.2 && p.is_none() { p = Some(x); } else { s.push(x); } } (p, s) }
    fn raw_op(sts: u64, t: &[(u32, PercolatorMutation, u64)]) -> DistWriteOp { if t.iter().any(|(_, _, c)| *c > sts) { DistWriteOp::RawMutationsAt(t.iter().map(|(_, m, c)| (m.clone(), *c)).collect()) } else { DistWriteOp::RawMutations(t.iter().map(|(_, m, _)| m.clone()).collect()) } }
    #[allow(clippy::too_many_arguments)] fn mk_session(tx_id: String, slug: &str, db: &str, start_ts: u64, catalog_version: u64, read_only: bool, isolation: IsolationLevel, owner_principal: &str) -> DistTxSession {
        DistTxSession {
            tx_id, tenant_slug: slug.into(), owner_principal: owner_principal.into(), database: db.into(), start_ts, write_ts: None, for_update_ts: 0, auto_scope: false, local: None, min_lsn: None,
            catalog_version, tables: HashMap::new(), read_only, isolation, last_active_ms: now_unix_ms(), staged: StagedMap::new(),
            pessimistic_primary: None, pessimistic_locks: Vec::new(), locked_key_ts: HashMap::new(),
        }
    }
}
structs! {
    #[derive(Debug)] pub struct DistTxSession {
        pub tx_id: String, pub tenant_slug: String, pub owner_principal: String, pub database: String, pub start_ts: u64,
        pub write_ts: Option<u64>, pub for_update_ts: u64, pub auto_scope: bool, pub local: Option<(String, String)>, pub min_lsn: Option<u64>,
        pub catalog_version: u64, pub tables: HashMap<(String, String), u64>, pub read_only: bool,
        pub isolation: IsolationLevel, pub last_active_ms: u64, pub staged: StagedMap,
        pub pessimistic_primary: Option<(TableTarget, String, u32, Bytes)>, pub pessimistic_locks: Vec<(TableTarget, String, Vec<Bytes>)>,
        /// Per-key `for_update_ts` recorded by `SELECT ... FOR UPDATE/SHARE` so REPEATABLE READ
        /// plain SELECTs and unlocked DML keys preserve snapshot isolation at `start_ts`.
        pub locked_key_ts: HashMap<(u32, Bytes), u64>,
    }
    pub struct DistributedRuntime {
        pub cfg: DistributedConfig, pub directory: Arc<RouterDirectory>, pub catalog: Arc<GlobalCatalogCache>, pub tso: RouterClock,
        pub rpc_client: reqwest::Client, pub grpc: Arc<crate::grpc_client::GrpcPool>, pub internal_token: Option<String>,
        pub sessions: DashMap<String, Arc<AsyncMutex<DistTxSession>>>, pub schema_lease: Arc<simpledb_catalog::SchemaLeaseTracker>,
        pub auth_cache: crate::auth_cache::AuthDecisionCache, pub(crate) replay_owners: DashMap<u16, String>,
        pub(crate) local_commit_replays: DashMap<(String, String, String), (String, String, String, Instant)>,
        pub active_tx_ts: DashMap<u64, u64>, active_ts_counts: parking_lot::Mutex<BTreeMap<u64, usize>>, detached_2pc: Arc<(AtomicUsize, Notify)>, async_commit_sem: Arc<Semaphore>, gc_sp: AtomicU64,
        last_activity_ms: AtomicU64, cell_prev_safe_ts: DashMap<String, u64>,
        stop_tx: watch::Sender<bool>, bg_handles: parking_lot::Mutex<Vec<tokio::task::JoinHandle<()>>>, pub tx_1pc_total: AtomicU64,
        pub tx_2pc_async_total: AtomicU64, pub tx_2pc_classic_total: AtomicU64, pub tx_retries_total: AtomicU64, pub locks_resolved_total: AtomicU64,
        pub partial_agg_total: AtomicU64, pub splits_total: AtomicU64,
    }
}
impl DistributedRuntime {
    fns! {
        pub fn new(cfg: DistributedConfig, directory: Arc<RouterDirectory>, catalog: Arc<GlobalCatalogCache>, tso: RouterClock, rpc_client: reqwest::Client, internal_token: Option<String>) -> Arc<Self> {
            Self::new_with_tls(cfg, directory, catalog, tso, rpc_client, None, internal_token)
        }
        pub fn new_with_tls(cfg: DistributedConfig, directory: Arc<RouterDirectory>, catalog: Arc<GlobalCatalogCache>, tso: RouterClock, rpc_client: reqwest::Client, client_tls: Option<simpledb_common::config::ClientTlsConfig>, internal_token: Option<String>) -> Arc<Self> {
            let (stop_tx, stop_rx) = watch::channel(false); let schema_lease = simpledb_catalog::SchemaLeaseTracker::new(
                uuid::Uuid::new_v4().to_string(), simpledb_catalog::DEFAULT_SCHEMA_LEASE_TTL,
            ); let grpc = Arc::new(crate::grpc_client::GrpcPool::new(client_tls)); let rt = Arc::new(Self {
                cfg, directory, catalog, tso, rpc_client, grpc, internal_token, schema_lease, auth_cache: Default::default(),
                sessions: DashMap::new(), replay_owners: DashMap::new(), local_commit_replays: DashMap::new(), active_tx_ts: DashMap::new(), active_ts_counts: parking_lot::Mutex::new(BTreeMap::new()),
                detached_2pc: Arc::new((AtomicUsize::new(0), Notify::new())), async_commit_sem: Arc::new(Semaphore::new(4_096)), gc_sp: Default::default(),
                last_activity_ms: AtomicU64::new(now_unix_ms()), cell_prev_safe_ts: DashMap::new(), stop_tx,
                bg_handles: parking_lot::Mutex::new(Vec::new()),
                tx_1pc_total: Default::default(), tx_2pc_async_total: Default::default(), tx_2pc_classic_total: Default::default(),
                tx_retries_total: Default::default(), locks_resolved_total: Default::default(), partial_agg_total: Default::default(), splits_total: Default::default(),
            }); let mut handles = vec![Self::spawn_recovery(Arc::downgrade(&rt), stop_rx.clone())];
            handles.extend(Self::spawn_bg(Arc::downgrade(&rt), stop_rx)); *rt.bg_handles.lock() = handles; rt
        }
        pub fn shutdown(&self) { let _ = self.stop_tx.send(true); self.tso.shutdown(); for h in self.bg_handles.lock().drain(..) { h.abort(); } }
        pub(crate) fn touch_activity(&self) { self.last_activity_ms.store(now_unix_ms(), Ordering::Relaxed); }
        fn is_recently_active(&self) -> bool { now_unix_ms().saturating_sub(self.last_activity_ms.load(Ordering::Relaxed)) <= 2_000 }
        /// D4: O(1) min active tx lookup backed by BTreeMap multiset (eliminates O(N) DashMap full scan).
        #[inline]
        pub fn min_active_tx_ts(&self) -> Option<u64> { self.active_ts_counts.lock().keys().next().copied() }
        #[inline]
        pub fn register_active_ts(&self, key: u64, ts: u64) {
            let mut counts = self.active_ts_counts.lock(); if let Some(prev) = self.active_tx_ts.insert(key, ts)
                && let Some(c) = counts.get_mut(&prev)
            { if *c <= 1 { counts.remove(&prev); } else { *c -= 1; } }
            *counts.entry(ts).or_insert(0) += 1; self.schema_lease.set_min_active_tx_ts(counts.keys().next().copied().unwrap_or(0));
        }
        #[inline]
        pub fn unregister_active_ts(&self, key: u64) {
            let mut counts = self.active_ts_counts.lock(); if let Some((_, ts)) = self.active_tx_ts.remove(&key) && let Some(c) = counts.get_mut(&ts)
            { if *c <= 1 { counts.remove(&ts); } else { *c -= 1; } }
            self.schema_lease.set_min_active_tx_ts(counts.keys().next().copied().unwrap_or(0));
        }
        pub(crate) fn sync_min_active_tx_ts(&self) {
            let min_ts = self.min_active_tx_ts().unwrap_or(0); self.schema_lease.set_min_active_tx_ts(min_ts);
        }
        fn pin_active_ts(&self, ts: u64) -> ActiveTsPin<'_> { self.register_active_ts(ts, ts); ActiveTsPin(self, ts) }
        fn pin_detached_ts(self: &Arc<Self>, ts: u64) -> OwnedTsPin {
            let key = (1u64 << 63) | DETACHED_PIN_SEQ.fetch_add(1, Ordering::Relaxed); self.register_active_ts(key, ts);
            OwnedTsPin { rt: self.clone(), key }
        }
        fn enter_detached_2pc(&self) -> Detached2pcGuard { self.detached_2pc.0.fetch_add(1, Ordering::AcqRel); Detached2pcGuard(self.detached_2pc.clone()) }
        pub(crate) fn has_detached_2pc(&self) -> bool { self.detached_2pc.0.load(Ordering::Acquire) > 0 }
        pub(crate) fn record_local_replay(&self, slug: &str, principal: &str, key: &str, gtx_id: String, cell_id: String, local_tx: String) {
            if self.local_commit_replays.len() >= 4096 { self.local_commit_replays.retain(|_, (_, _, _, t)| t.elapsed() < Duration::from_secs(300)); when!(self.local_commit_replays.len() >= 4096 => self.local_commit_replays.clear()); }
            self.local_commit_replays.insert((slug.to_ascii_lowercase(), principal.into(), key.into()), (gtx_id, cell_id, local_tx, Instant::now()));
        }
        pub(crate) fn lookup_local_replay(&self, slug: &str, principal: &str, key: &str, gtx_id: &str) -> DbResult<Option<(String, String)>> {
            let k = (slug.to_ascii_lowercase(), principal.to_owned(), key.to_owned());
            let Some((g, u, l, t)) = self.local_commit_replays.get(&k).map(|e| e.value().clone()) else { return Ok(None); };
            if t.elapsed() < Duration::from_secs(300) {
                if g == gtx_id { Ok(Some((u, l))) } else { Err(conflict_err("Idempotency-Key reused for a different transaction")) }
            } else { self.local_commit_replays.remove(&k); Ok(None) }
        }
        pub fn collect_overlay(staged: &StagedMap, db: &str, tbl: &str, cid: &str) -> Vec<PercolatorMutation> { staged.overlay(db, tbl, cid) }
        pub fn all_cells(&self) -> Vec<Arc<CellPool>> {
            let mut out: Vec<_> = self.directory.cells.iter().map(|e| e.value().clone()).collect();
            if out.is_empty() { out.push(self.directory.default_cell.clone()); }
            out.sort_by(|a, b| a.cell_id.cmp(&b.cell_id)); out
        }
        pub fn cell_pool(&self, cid: &str) -> DbResult<Arc<CellPool>> {
            let def = &self.directory.default_cell;
            self.directory.cells.get(cid).map(|c| c.value().clone()).or_else(|| (def.cell_id == cid).then(|| def.clone())).ok_or_else(|| busy_err(format!("cell '{cid}' not registered")))
        }
        pub fn pick_read_url(&self, cid: &str, read_ts: u64, primary_only: bool) -> DbResult<(String, bool)> {
            let pref = if primary_only { ReadPreference::Primary } else { ReadPreference::ReplicaPrefer };
            self.pick_read_target(cid, read_ts, pref, primary_only).map(|(t, r)| (t.url.clone(), r))
        }
        pub(crate) fn pick_read_target(&self, cid: &str, read_ts: u64, pref: ReadPreference, force_primary: bool) -> DbResult<(Arc<NodeTarget>, bool)> {
            let cell = self.cell_pool(cid)?;
            let find_rep = || cell.snapshot().replicas.iter().find(|r| r.healthy.load(Ordering::Acquire) && !r.draining.load(Ordering::Acquire) && r.safe_ts.load(Ordering::Acquire) >= read_ts).cloned();
            if pref == ReadPreference::Replica {
                return find_rep().map(|r| (r, true)).ok_or_else(|| busy_err("no healthy replica available for read_preference=replica"));
            }
            if !force_primary && pref != ReadPreference::Primary && let Some(r) = find_rep() { return Ok((r, true)); }
            Ok((cell.primary(), false))
        }
        pub(crate) fn validate_session(&self, s: &DistTxSession) -> DbResult<()> {
            let stale = self.catalog.cached_version() != s.catalog_version && s.tables.iter().any(|((db, tbl), v)| self.catalog.get_cached(&s.tenant_slug, db, tbl).is_none_or(|m| m.schema_version != *v));
            bail_if!(stale, conflict_err("distributed table changed during transaction")); Ok(())
        }
        fn can_async(&self, nkeys: usize, secs: &[(u32, Bytes)]) -> bool {
            let sec_b: usize = secs.iter().map(|(_, k)| k.len() + 4).sum();
            self.cfg.async_commit && nkeys <= self.cfg.async_commit_max_keys && sec_b <= self.cfg.async_commit_max_secondary_bytes
        }
        #[allow(clippy::too_many_arguments)]
        pub(crate) fn mk_pw(&self, target: TableTarget, expected_epoch: u64, start_ts: u64, primary_key: Bytes, primary_partition: u32, use_async_commit: bool, secondaries: Vec<(u32, Bytes)>, op: DistWriteOp) -> ExecPrewriteReq {
            ExecPrewriteReq { target, expected_epoch, start_ts, primary_key, primary_partition, ttl_ms: self.cfg.lock_ttl_ms, use_async_commit, secondaries, min_commit_ts: start_ts + 1, is_1pc: false, op }
        }
        fn spawn_bg(weak: Weak<Self>, stop_rx: watch::Receiver<bool>) -> Vec<tokio::task::JoinHandle<()>> {
            let mut handles = Vec::new(); let secs = weak.upgrade().map_or(0, |rt| rt.cfg.rebalance_interval_secs); if secs > 0 {
                let w = weak.clone(); handles.push(spawn_poller(stop_rx.clone(), Duration::from_secs(secs), true, move || {
                    let w = w.clone();
                    async move { if let Some(rt) = w.upgrade() && let Err(e) = rt.rebalance(None, false).await { tracing::warn!("automatic rebalance: {e}"); } }
                }));
            }
            let w_gc = weak.clone(); handles.push(spawn_poller(stop_rx.clone(), Duration::from_millis(7_500), true, move || {
                let w = w_gc.clone(); async move { if let Some(rt) = w.upgrade() { rt.gc_tick().await; } }
            }));
            // R6-D3: Isolate idle session reaping + Control::Leave RPCs onto a dedicated poller
            // so slow/abandoned session cleanup never stalls the 15ms SafeTs & catalog loop.
            let w_reap = weak.clone(); handles.push(spawn_poller(stop_rx.clone(), Duration::from_secs(5), true, move || {
                let w = w_reap.clone(); async move { if let Some(rt) = w.upgrade() { rt.reap_sessions_tick().await; } }
            })); let active_iv = weak
                .upgrade().map_or(Duration::from_millis(50), |rt| { Duration::from_millis(rt.cfg.safe_ts_broadcast_interval_ms.clamp(10, 5_000)) });
            let idle_iv = active_iv.max(Duration::from_millis(500)); let tick_iv = active_iv.min(Duration::from_millis(50));
            let mut next_cat = Instant::now() + Duration::from_millis(250); let mut next_safe = Instant::now();
            handles.push(spawn_poller(stop_rx, tick_iv, false, move || {
                let now = Instant::now(); let do_cat = now >= next_cat;
                when!(do_cat => next_cat = now + Duration::from_millis(250)); let do_safe = now >= next_safe; let w = weak.clone(); if do_safe {
                    let active = w.upgrade().is_some_and(|rt| rt.is_recently_active()); next_safe = now + if active { active_iv } else { idle_iv };
                }
                async move { if let Some(rt) = w.upgrade() { rt.bg_tick(do_cat, do_safe).await; } }
            })); handles
        }
        fn replan_fused(&self, slug: &str, db: &str, stmts: &[BatchStatement], err: &DbError, meta: &mut Arc<GlobalTableMeta>, plans: &mut Vec<DistributedPlan>) -> bool {
            let Some(m) = self.catalog.get_cached(&meta.tenant_slug, &meta.db_name, &meta.schema.name) else { return false; };
            if m.schema.table_id != meta.schema.table_id || m.schema.schema_version != meta.schema.schema_version || m.partition_epoch != meta.partition_epoch || matches!(err, DbError::StalePartitionEpoch { .. }) {
                let next: Vec<_> = stmts.iter().filter_map(|s| plan_distributed_sql(slug, db, &s.sql, &s.params, &self.catalog).ok().flatten()).collect();
                ret_if!(next.len() != stmts.len() || !is_fused_eligible(&m, &next), false); (*meta, *plans) = (m, next);
            }
            is_fused_eligible(meta, plans)
        }
    }
    afns! {
        pub(crate) async fn alloc_u64(&self) -> DbResult<u64> { Ok(self.tso.allocate().await?.as_u64()) }
        pub async fn rpc_cell(&self, cid: &str, req: &DistRpcReq) -> DbResult<DistRpcResp> { self.rpc_url(&self.cell_pool(cid)?.primary().url, req).await }
        pub(crate) async fn rpc_cell_timeout(&self, cid: &str, req: &DistRpcReq, timeout: Duration) -> DbResult<DistRpcResp> { self.rpc_url_timeout(&self.cell_pool(cid)?.primary().url, req, timeout).await }
        async fn rpc_tmo(&self, cid: &str, req: &DistRpcReq, tmo: Option<Duration>) -> DbResult<DistRpcResp> { match tmo { Some(t) => self.rpc_cell_timeout(cid, req, t).await, None => self.rpc_cell(cid, req).await } }
        pub async fn broadcast_rpc(&self, cells: &[String], req: &DistRpcReq) -> DbResult<Vec<DistRpcResp>> { try_join_all(cells.iter().map(|cid| async move { self.rpc_cell(cid, req).await })).await }
        pub async fn rpc_url(&self, base: &str, req: &DistRpcReq) -> DbResult<DistRpcResp> {
            self.rpc_url_timeout(base, req, Duration::from_secs(30)).await
        }
        pub(crate) async fn rpc_url_timeout(&self, base: &str, req: &DistRpcReq, timeout: Duration) -> DbResult<DistRpcResp> {
            if let Some(resp) = self.grpc.try_unary(base, self.internal_token.as_deref(), req, timeout).await? { return Ok(resp); }
            crate::control::send_with_timeout(&self.rpc_client, self.internal_token.as_deref(), base, req, timeout).await
        }
        pub async fn authenticate_client(&self, slug: &str, bearer: Option<&str>) -> DbResult<TenantContext> {
            self.authenticate_client_cached(slug, bearer, false).await
        }
        pub(crate) async fn authenticate_client_cached(&self, slug: &str, bearer: Option<&str>, bypass_cache: bool) -> DbResult<TenantContext> {
            let cell = self.directory.resolve_cell(slug);
            if !bypass_cache && let Some(ctx) = self.auth_cache.get(slug, &cell.cell_id, bearer) { return Ok(ctx); }
            let url = cell.primary().url.clone();
            match self.rpc_url(&url, &DistRpcReq::AuthenticateTenant(slug.into(), bearer.map(str::to_string))).await {
                Ok(DistRpcResp::Authenticated(ctx)) => { self.auth_cache.put(slug, &cell.cell_id, bearer, ctx.clone()); Ok(ctx) }
                Ok(_) => Err(int_err("expected Authenticated from AuthenticateTenant")), Err(e) => {
                    if matches!(e, DbError::TenantSuspended(_) | DbError::Unauthorized(_) | DbError::Forbidden(_)) {
                        self.auth_cache.invalidate_tenant(slug);
                    }
                    Err(e)
                }
            }
        }
        pub(crate) async fn wait_detached_2pc(&self) {
            let _ = tokio::time::timeout(Duration::from_secs(35), async {
                while self.detached_2pc.0.load(Ordering::Acquire) > 0 {
                    let n = self.detached_2pc.1.notified(); tokio::pin!(n); n.as_mut().enable();
                    if self.detached_2pc.0.load(Ordering::Acquire) == 0 { break; } else { n.await; }
                }
            }).await;
        }
        pub(crate) async fn lock_owned_session(&self, slug: &str, principal: Option<&str>, tx_id: &str, verb: &str, remove: bool) -> DbResult<OwnedMutexGuard<DistTxSession>> {
            let s_arc = self.sessions.get(tx_id).map(|e| e.value().clone()).ok_or_else(|| DbError::TransactionNotFound(tx_id.into()))?;
            let s = s_arc.lock_owned().await;
            // SEC-V20-2: Enforce strict tenant & principal ownership BEFORE accessing/removing interactive session.
            bail_if!(!s.tenant_slug.eq_ignore_ascii_case(slug), DbError::Forbidden(format!("tenant '{slug}' cannot {verb} transaction belonging to another tenant")));
            bail_if!(!s.owner_principal.is_empty() && principal.is_some_and(|p| !p.is_empty() && p != s.owner_principal), DbError::Forbidden(format!("principal cannot {verb} transaction belonging to another principal")));
            let ok = if remove { self.sessions.remove(tx_id).is_some() } else { self.sessions.contains_key(tx_id) };
            bail_if!(!ok, DbError::TransactionNotFound(tx_id.into())); Ok(s)
        }
        pub(crate) async fn drain_prewrites(&self, tables: &[Arc<GlobalTableMeta>]) -> DbResult<()> {
            self.wait_detached_2pc().await; let tenants: HashSet<String> = tables.iter().map(|m| m.tenant_slug.to_ascii_lowercase()).collect();
            // RTR-P0-3: Check ALL tables of affected tenants (including cross-table 2PC secondaries).
            let extra = self.catalog.cached_tables().into_iter().filter(|m| tenants.contains(&m.tenant_slug.to_ascii_lowercase()));
            let (mut ids, mut cells) = (Vec::new(), HashSet::new()); for m in tables.iter().cloned().chain(extra) {
                let pair = (m.tenant_slug.clone(), m.physical_id()); when!(!ids.contains(&pair) => ids.push(pair));
                if let Some(p) = &m.schema.partition { cells.extend(p.distinct_cell_ids()); }
            }
            for retry in 0..7 {
                if retry == 0 || retry == 4 { let _ = self.inspect_locks().await; }
                let req = DistRpcReq::InspectTables(ids.clone()); let samples = try_join_all(cells.iter().map(|c| self.rpc_cell(c, &req))).await?;
                ret_if!(samples.iter().all(|v| matches!(v, DistRpcResp::Locks(None, _))), Ok(())); sleep_ms(2 << retry).await;
            }
            Err(conflict_err("pending distributed commits; retry DDL"))
        }
        pub(crate) async fn resolve_decision_lock(
            &self, slug: &str, cid: &str, pk: &Bytes, start_ts: u64, force_rollback: bool, tmo: Option<Duration>,
        ) -> DbResult<()> {
            let tgt = TableTarget::new(slug, "", ""); let req = DistRpcReq::CheckTxnStatus(tgt.clone(), pk.clone(), start_ts, 0, force_rollback);
            let resp = match tmo { Some(t) => self.rpc_cell_timeout(cid, &req, t).await?, None => self.rpc_cell(cid, &req).await? };
            if let DistRpcResp::TxnStatus(TxnStatusResult::Locked { ttl_remaining_ms: 0, min_commit_ts, use_async_commit: true, secondaries }) = resp
            { self.resolve_async_secondaries(&tgt, cid, pk, start_ts, min_commit_ts, secondaries, None, tmo).await?; }
            Ok(())
        }
        async fn resolve_commit_lock(&self, loc: (&str, &str, &str, &str), lk: (&str, u32, u64, u32), ctx: (u64, usize)) -> bool {
            let ((slug, db, tbl, cid), (pk_hex, lpp, lts, ttl_rem_ms), (sts, attempt)) = (loc, lk, ctx);
            if let Some(meta) = self.catalog.get_cached(slug, db, tbl) { let _ = self.resolve_encountered_lock_ttl(&meta, pk_hex, lpp, lts, sts, ttl_rem_ms, Some(cid)).await; return true; }
            if db.is_empty() && tbl.is_empty() && let Ok(pk) = hex::decode(pk_hex) {
                let _ = self.resolve_decision_lock(slug, cid, &pk.into(), lts, ttl_rem_ms == 0, None).await; sleep_ms(2 << attempt.min(5)).await;
                return true;
            }
            false
        }
        async fn exec_1pc(self: &Arc<Self>, cid: &str, mut req: ExecPrewriteReq) -> DbResult<(Vec<u64>, u64)> {
            req.is_1pc = true; let (rt, cid, dg) = (self.clone(), cid.to_owned(), self.enter_detached_2pc()); tokio::spawn(async move {
                let _dg = dg; let response = rt.rpc_cell(&cid, &DistRpcReq::ExecPrewrite(req)).await?;
                let DistRpcResp::Prewritten(mcts, cts_o, aff, _) = response else { return Err(int_err("expected Prewritten")); };
                let cts = cts_o.unwrap_or(mcts); rt.tso.try_advance_at_least(cts).await?; Ok((aff, cts))
            }).await.map_err(|e| int_err(format!("1PC task panicked: {e}")))?
        }
        async fn stage_and_commit(self: &Arc<Self>, loc: (&str, &str, u64), plans: Vec<DistributedPlan>, key: Option<&crate::replay::ReplayKey>) -> DbResult<(Vec<QueryResponse>, Lsn)> {
            let ((slug, db, sts), mut staged, mut results) = (loc, StagedMap::new(), Vec::with_capacity(plans.len()));
            for p in plans { results.push(QueryResponse::from_output(self.stage_plan_into_map(slug, db, sts, p, &mut staged).await?, NodeRole::Primary, 0.0)); }
            if let Some(k) = key { k.stage(&mut staged, &results.iter().map(|r| r.rows_affected).collect::<Vec<_>>())?; }
            let lsn = self.commit_staged_mutations(slug, sts, staged).await?; for r in &mut results { r.lsn = lsn; }
            Ok((results, lsn))
        }
        async fn fanout_prewrites(&self, reqs: Vec<(String, String, String, usize, ExecPrewriteReq)>, sts: u64) -> PrewriteOut {
            let outs = join_all(reqs.into_iter().map(|(db, tbl, cid, exp_k, r)| async move { (db, tbl, cid.clone(), exp_k, self.rpc_cell(&cid, &DistRpcReq::ExecPrewrite(r)).await) })).await;
            let (mut err, mut ok, mut affs, mut max_min, mut all_l) = (None, Vec::new(), Vec::with_capacity(outs.len()), sts + 1, true);
            for (db, tbl, cid, exp_k, res) in outs {
                match res {
                    Ok(DistRpcResp::Prewritten(mcts, _, aff, wkeys)) => { all_l &= wkeys.len() >= exp_k; max_min = max_min.max(mcts); when!(!wkeys.is_empty() => ok.push((db, tbl, cid, wkeys))); affs.push(aff); }
                    Ok(_) => { err.get_or_insert((db, tbl, cid, int_err("expected Prewritten"))); }
                    Err(e) => { err.get_or_insert((db, tbl, cid, e)); }
                }
            }
            (err, ok, affs, max_min, all_l)
        }
        async fn stage_cell_retry(&self, meta: &GlobalTableMeta, cid: &str, sts: u64, req: &DistRpcReq) -> DbResult<StageOut> {
            for _ in 0..=MAX_2PC_RETRIES {
                match self.rpc_cell(cid, req).await {
                    Ok(DistRpcResp::Staged(a, m, d)) => return Ok((a, m, d)), Ok(_) => return Err(int_err("expected Staged")),
                    Err(DbError::KeyLocked { primary_key_hex, primary_partition, start_ts: lts, ttl_ms }) => { let _ = self.resolve_encountered_lock_ttl(meta, &primary_key_hex, primary_partition, lts, sts, ttl_ms, Some(cid)).await; }
                    Err(e) => return Err(e),
                }
            }
            Err(DbError::LockWaitTimeout)
        }
        async fn finish_2pc(self: &Arc<Self>, slug: &str, (sts, max_min, use_async): (u64, u64, bool), pid: (&str, &str, &str), ok_parts: Vec<CommitPart>) -> DbResult<Lsn> {
            if use_async {
                let mut last_err = None; for d in [0u64, 20, 40, 80, 160, 320] {
                    when!(d > 0 => sleep_ms(d).await); match self.tso.try_advance_at_least(max_min).await {
                        Ok(()) => {
                            let (primary, secs) = split_primary(ok_parts, pid);
                            let primary = primary.ok_or_else(|| cor_err("missing async primary"))?;
                            self.tx_2pc_async_total.fetch_add(1, Ordering::Relaxed);
                            self.spawn_commit_async(slug.into(), sts, max_min, Some(primary), secs).await; return Ok(max_min);
                        }
                        Err(e) => last_err = Some(e),
                    }
                }
                let (last_err, (primary, secs)) = (last_err.unwrap(), split_primary(ok_parts, pid));
                let Some((p_db, p_tbl, p_cid, p_ks)) = primary else { return Err(busy_err("missing async primary decision")); };
                return match self.rpc_cell(&p_cid, &DistRpcReq::Rollback2pc(TableTarget::new(slug, p_db.as_str(), p_tbl.as_str()), sts, p_ks)).await {
                    Ok(DistRpcResp::Ok(..)) => { self.rollback_parts(slug, sts, secs).await; Err(last_err) }
                    _ => Err(busy_err(format!("commit outcome ambiguous after TSO error: {last_err}"))),
                };
            }
            let cts = match self.alloc_u64().await {
                Ok(t) => t.max(max_min), Err(e) => { self.rollback_parts(slug, sts, ok_parts).await; return Err(e); }
            }; if let Err(e) = self.tso.try_advance_at_least(cts).await { self.rollback_parts(slug, sts, ok_parts).await; return Err(e); }
            let (primary, mut secs) = split_primary(ok_parts, pid);
            let Some((db, tbl, cid, ks)) = primary else { self.rollback_parts(slug, sts, secs).await; return Err(DbError::TransactionAborted("missing primary mutation".into())); };
            if let Err(e) = self.rpc_cell(&cid, &DistRpcReq::Commit2pc(TableTarget::new(slug, db.as_str(), tbl.as_str()), sts, cts, ks.clone(), true)).await {
                if matches!(e, DbError::WriteConflict(_) | DbError::TransactionAborted(_) | DbError::KeyLocked { .. } | DbError::SemanticError(_) | DbError::TableNotFound(_)) {
                    secs.push((db, tbl, cid, ks)); self.rollback_parts(slug, sts, secs).await;
                }
                return Err(e);
            }
            self.tx_2pc_classic_total.fetch_add(1, Ordering::Relaxed);
            if !secs.is_empty() { self.spawn_commit_async(slug.into(), sts, cts, None, secs).await; }
            Ok(cts)
        }
        async fn handle_retryable(&self, meta: &GlobalTableMeta, err: &DbError, caller: u64, attempt: usize, enc_cid: Option<&str>) -> DbResult<bool> {
            match err {
                DbError::KeyLocked { primary_key_hex, primary_partition, start_ts, ttl_ms } => { let _ = self.resolve_encountered_lock_ttl(meta, primary_key_hex, *primary_partition, *start_ts, caller, *ttl_ms, enc_cid).await; }
                DbError::WriteConflict(m) => { if m.contains("schema") { let _ = self.catalog.refresh().await; } sleep_ms(((attempt as u64 + 1) * 2).min(12)).await; }
                DbError::StalePartitionEpoch { .. } => { let _ = self.catalog.refresh().await; }
                _ => return Ok(false),
            }
            self.tx_retries_total.fetch_add(1, Ordering::Relaxed); Ok(true)
        }
        async fn rollback_parts(&self, slug: &str, sts: u64, parts: Vec<CommitPart>) {
            join_all(parts.into_iter().map(|(db, tbl, cid, ks)| async move {
                if let Err(e) = self.rpc_cell(&cid, &DistRpcReq::Rollback2pc(TableTarget::new(slug, db, tbl), sts, ks)).await {
                    tracing::warn!(start_ts = sts, cell = %cid, "rollback deferred to lock recovery: {e}");
                }
            })).await;
        }
        async fn cancel_prewrites(&self, slug: &str, sts: u64, parts: Vec<CommitPart>, primary: Option<(&TableTarget, &str, &Bytes)>) -> DbResult<()> {
            // A lost prewrite response is not proof of a missing lock. Fence the
            // primary even if its RPC failed, before undoing any async participant.
            if let Some((target, cell, pk)) = primary {
                let abort = DistRpcReq::Rollback2pc(target.clone(), sts, vec![pk.clone()]);
                if !matches!(self.rpc_cell(cell, &abort).await, Ok(DistRpcResp::Ok(..))) {
                    return Err(busy_err(format!("transaction {sts} primary decision unknown")));
                }
            }
            self.rollback_parts(slug, sts, parts).await; Ok(())
        }
        async fn spawn_commit_async(self: &Arc<Self>, slug: String, sts: u64, cts: u64, primary: Option<CommitPart>, parts: Vec<CommitPart>) {
            let mut sd = self.stop_tx.subscribe(); let permit = tokio::select! {
                biased; _ = crate::wait_shutdown(&mut sd) => return,
                res = tokio::time::timeout(Duration::from_secs(5), self.async_commit_sem.clone().acquire_owned()) => {
                    match res {
                        Ok(Ok(p)) => p, _ => { tracing::warn!(start_ts = sts, "async commit permit saturated; deferring to lock recovery"); return; }
                    }
                }
            }; let rt_bg = self.clone(); tokio::spawn(async move {
                let _permit = permit; let commit = |(db, tbl, cid, ks): CommitPart| {
                    let (req, rt, mut sd) = (DistRpcReq::Commit2pc(TableTarget::new(&slug, db, tbl), sts, cts, ks, true), rt_bg.clone(), rt_bg.stop_tx.subscribe());
                    async move {
                        for r in 0..4u64 {
                            when!(*sd.borrow() => break);
                            if matches!(rt.rpc_cell_timeout(&cid, &req, Duration::from_secs(10)).await, Ok(DistRpcResp::Ok(..))) { return true; }
                            tokio::select! { _ = crate::wait_shutdown(&mut sd) => break, _ = sleep_ms(10 * (r + 1)) => {} }
                        }
                        false
                    }
                };
                // A lost primary acknowledgement must leave all secondaries recoverable.
                if let Some(p) = primary && !commit(p).await { return; }
                join_all(parts.into_iter().map(commit)).await;
            });
        }
        pub async fn begin_interactive_tx(&self, slug: &str, db: &str, isolation: IsolationLevel, read_only: bool, principal: &str) -> DbResult<BeginTxResponse> {
            bail_if!(self.sessions.len() >= MAX_ACTIVE_SESSIONS, busy_err(format!("too many active distributed transactions (max {MAX_ACTIVE_SESSIONS})")));
            let (start_ts, tx_id) = (self.alloc_u64().await?, format!("{GLOBAL_TX_PREFIX}{}", uuid::Uuid::new_v4()));
            let mut pin_guard = self.tso.bootstrap.leave_on_drop(tx_id.clone());
            self.tso.bootstrap.number(Control::Pin(tx_id.clone(), start_ts)).await?; self.register_active_ts(start_ts, start_ts);
            let sess = mk_session(tx_id.clone(), slug, db, start_ts, self.catalog.cached_version(), read_only, isolation, principal);
            self.sessions.insert(tx_id.clone(), Arc::new(AsyncMutex::new(sess))); pin_guard.disarm(); Ok(begin_resp(tx_id, start_ts))
        }
        pub(crate) async fn release_pessimistic_locks(&self, start_ts: u64, locks: Vec<(TableTarget, String, Vec<Bytes>)>) {
            if locks.is_empty() { return; }
            let mut by_cell_tbl: BTreeMap<(String, String, String), (TableTarget, Vec<Bytes>)> = BTreeMap::new(); for (tgt, cid, ks) in locks {
                if ks.is_empty() { continue; }
                let e = by_cell_tbl.entry((cid, tgt.db.clone(), tgt.table.clone())).or_insert_with(|| (tgt, Vec::new())); e.1.extend(ks);
            }
            join_all(by_cell_tbl.into_iter().map(|((cid, _, _), (mut tgt, mut ks))| async move {
                tgt.stamp = None; ks.sort(); ks.dedup(); let _ = self
                    .rpc_cell_timeout(&cid, &DistRpcReq::ReleasePessimisticLock(tgt, start_ts, ks), Duration::from_secs(5)).await;
            })).await;
        }
        pub async fn commit_interactive_tx(self: &Arc<Self>, guard: &crate::control::Access, caller_slug: &str, principal: Option<&str>, principal_ro: bool, tx_id: &str, key: Option<&crate::replay::ReplayKey>) -> DbResult<CommitTxResponse> {
            let started = Instant::now(); if let Some(k) = key {
                let session = self.sessions.get(tx_id).map(|e| e.value().clone());
                let preferred = match session { Some(s) => s.lock().await.staged.first_cell(), None => None }; let ts = self.alloc_u64().await?;
                if let Some((lsn, _)) = k.lookup(self, caller_slug, ts, preferred.as_deref()).await? { return Ok(commit_resp(lsn, started)); }
            }
            let mut s = self.lock_owned_session(caller_slug, principal, tx_id, "commit", true).await?; let _pin = self.pin_active_ts(s.start_ts);
            let mut leave_guard = self.tso.bootstrap.leave_on_drop(tx_id.to_owned()); let lock_ts = s.write_ts.unwrap_or(s.start_ts);
            let pess_locks = std::mem::take(&mut s.pessimistic_locks); let result = async {
                bail_if!(principal_ro && (!s.read_only || s.write_ts.is_some()), DbError::ReadOnly); self.validate_session(&s)?;
                // A transaction may have staged writes before the copy began.
                if let Some(job) = &guard.copying {
                    bail_if!(job.entries.iter().any(|e| e.tenant.eq_ignore_ascii_case(&s.tenant_slug) && s.staged.writes_table(e.table_id)), conflict_err("transaction writes a table being migrated"));
                }
                if !(self.tso.bootstrap.etcd.is_some() && self.schema_lease.is_lease_valid()) {
                    self.tso.bootstrap.number(Control::Pin(tx_id.into(), s.start_ts)).await?;
                }
                let mut staged = std::mem::take(&mut s.staged); if let Some(k) = key { k.stage(&mut staged, &[])?; }
                self.commit_staged_mutations(&s.tenant_slug, lock_ts, staged).await
            }.await; if !pess_locks.is_empty() { self.release_pessimistic_locks(lock_ts, pess_locks).await; }
            if self.tso.bootstrap.number(Control::Leave(tx_id.into())).await.is_ok() { leave_guard.disarm(); }
            Ok(commit_resp(result?, started))
        }
        pub async fn rollback_interactive_tx(&self, caller_slug: &str, principal: Option<&str>, tx_id: &str) -> DbResult<()> {
            let mut s = self.lock_owned_session(caller_slug, principal, tx_id, "rollback", true).await?;
            let lock_ts = s.write_ts.unwrap_or(s.start_ts); let pess_locks = std::mem::take(&mut s.pessimistic_locks);
            self.unregister_active_ts(s.start_ts); if !pess_locks.is_empty() { self.release_pessimistic_locks(lock_ts, pess_locks).await; }
            let _ = self.tso.bootstrap.number(Control::Leave(tx_id.into())).await; Ok(())
        }
        async fn gc_tick(&self) {
            if self.catalog.cached_version() == 0 { return; }
            let Ok(latest) = self.alloc_u64().await else { return }; let min_act = self.min_active_tx_ts().unwrap_or(latest);
            let safe_ts = latest.min(min_act.saturating_sub(1));
            let cand = safe_ts.saturating_sub(self.cfg.pitr_retention_secs.saturating_mul(1000).max(1).saturating_mul(1 << 18)); let sp = async {
                // Cover the handoff from a live request to durable locks. A writer
                // may finish prewriting and release its lease during the scan.
                let limit = self.tso.bootstrap.number(Control::GcLimit(cand)).await?;
                // A Router can still be missing routes for newly published Cells.
                // Never advance past a lock on a Cell absent from a stale cache.
                self.catalog.refresh().await?; let lim = self.inspect_locks().await?.map_or(limit, |t| limit.min(t.saturating_sub(1)));
                self.tso.bootstrap.number(Control::Gc(lim)).await
            }.await.unwrap_or_else(|e| { tracing::warn!("global GC paused: {e}"); 0 });
            when!(sp > 0 => { self.gc_sp.fetch_max(sp, Ordering::Release); });
        }
        async fn reap_sessions_tick(self: &Arc<Self>) {
            self.local_commit_replays.retain(|_, (_, _, _, t)| t.elapsed() < Duration::from_secs(300)); let now = now_unix_ms();
            let cands: Vec<String> = self.sessions.iter().filter_map(|e| { let s = e.value().try_lock().ok()?; (now.saturating_sub(s.last_active_ms) > 30_000).then(|| e.key().clone()) }).collect();
            let mut leave_ids = Vec::new(); let mut expired_pess = Vec::new(); for id in cands {
                let Some(sess) = self.sessions.get(&id).map(|e| e.value().clone()) else { continue; };
                let Ok(mut s) = sess.try_lock() else { continue; }; if now_unix_ms().saturating_sub(s.last_active_ms) <= 30_000 { continue; }
                let (st, lock_ts, had_local) = (s.start_ts, s.write_ts.unwrap_or(s.start_ts), s.local.is_some());
                let pess = std::mem::take(&mut s.pessimistic_locks); let removed = self.sessions.remove(&id).is_some();
                if removed { self.unregister_active_ts(st); }
                drop(s); if removed && !pess.is_empty() { expired_pess.push((lock_ts, pess)); }
                if removed && !had_local { leave_ids.push(id); }
            }
            for (lock_ts, pess) in expired_pess { self.release_pessimistic_locks(lock_ts, pess).await; }
            if !leave_ids.is_empty() {
                use futures::StreamExt;
                let boot = self.tso.bootstrap.clone(); let _ = tokio::time::timeout(
                    Duration::from_secs(10), futures::stream::iter(leave_ids)
                        .map(|id| { let b = boot.clone(); async move { let _ = b.number(Control::Leave(id)).await; } }).buffer_unordered(16)
                        .collect::<Vec<()>>(),
                ).await;
            }
        }
        async fn push_safe_ts_cell(self: &Arc<Self>, cell: &Arc<CellPool>, safe_ts: u64, gc_sp: u64, force_replicas: bool) {
            let topo = cell.snapshot(); if !topo.primary.healthy.load(Ordering::Acquire) { return; }
            let tmo = Duration::from_millis(500);
            let Ok(DistRpcResp::Ok(p_s, p_v)) = self.rpc_url_timeout(&topo.primary.url, &DistRpcReq::SafeTs(safe_ts, gc_sp, 0), tmo).await else { return };
            let prev = self.cell_prev_safe_ts.insert(cell.cell_id.clone(), p_s).unwrap_or(0);
            // Primary pushes `(p_s, p_v, gc_sp)` directly over SSE to connected Replicas;
            // only send direct RPCs to Replicas that are cold, lagging behind the prior push
            // (e.g. pull-only Replicas), or explicitly requested by an on-demand read.
            let reps = topo.replicas.iter().filter(|r| {
                if !r.healthy.load(Ordering::Acquire) { return false; }
                if force_replicas { return true; }
                let cur = r.safe_ts.load(Ordering::Acquire); cur == 0 || (prev > 0 && cur < prev)
            }); join_all(reps.map(|rep| {
                let (rt, rep) = (self.clone(), rep.clone()); async move {
                    if let Ok(DistRpcResp::Ok(lsn, _)) = rt.rpc_url_timeout(&rep.url, &DistRpcReq::SafeTs(p_s, gc_sp, p_v), tmo).await {
                        rep.observe_safe_ts(lsn);
                    }
                }
            })).await;
        }
        pub(crate) async fn refresh_safe_ts_for_cells(self: &Arc<Self>, cids: &[String]) {
            if cids.is_empty() || self.catalog.cached_version() == 0 { return; }
            let Ok(latest) = self.alloc_u64().await else { return }; let min_act = self.min_active_tx_ts().unwrap_or(latest);
            let (safe_ts, gc_sp) = (latest.min(min_act.saturating_sub(1)), self.gc_sp.load(Ordering::Acquire));
            let cells: Vec<_> = cids.iter().filter_map(|cid| self.cell_pool(cid).ok()).collect();
            join_all(cells.iter().map(|c| self.push_safe_ts_cell(c, safe_ts, gc_sp, true))).await;
        }
        async fn bg_tick(self: &Arc<Self>, do_cat: bool, do_safe: bool) {
            if self.tso.bootstrap.etcd.is_none() && do_cat { let _ = self.catalog.refresh().await; }
            self.sync_min_active_tx_ts(); if !do_safe || self.catalog.cached_version() == 0 || !self.tso.should_broadcast_safe_ts() { return; }
            let Ok(latest) = self.alloc_u64().await else { return }; let min_act = self.min_active_tx_ts().unwrap_or(latest);
            let (safe_ts, gc_sp) = (latest.min(min_act.saturating_sub(1)), self.gc_sp.load(Ordering::Acquire));
            // Phase 0.3: Leader-only SafeTs push to Cell Primaries; Primaries piggyback updates
            // to SSE-connected Replicas, falling back to direct Replica RPC only when cold/lagging.
            join_all(self.all_cells().into_iter().map(|cell| {
                let rt = self.clone(); async move { rt.push_safe_ts_cell(&cell, safe_ts, gc_sp, false).await; }
            })).await;
        }
        async fn inspect_locks(&self) -> DbResult<Option<u64>> {
            let (mut tables, mut refreshed) = (self.catalog.cached_tables(), false);
            let mut cells: HashSet<_> = self.all_cells().into_iter().map(|c| c.cell_id.clone()).collect();
            for t in &tables { if let Some(s) = &t.schema.partition { cells.extend(s.distinct_cell_ids()); } }
            let all_cids: Vec<String> = cells.into_iter().collect(); let tmo = Duration::from_secs(3);
            let reports = join_all(all_cids.iter().cloned().map(|cid| async move {
                let r = match self.rpc_cell_timeout(&cid, &DistRpcReq::InspectLocks, tmo).await {
                    Ok(DistRpcResp::Locks(min, locks)) => Ok((min, locks)), Ok(_) => Err(int_err("expected lock inventory")), Err(e) => Err(e),
                }; (cid, r)
            })).await;
            let (all_ok, mut oldest, mut first_err, mut refresh_err) = (reports.iter().all(|(_, r)| r.is_ok()), None, None, None::<DbError>);
            let mut dead_cells: HashSet<String> = reports.iter().filter(|(_, r)| r.is_err()).map(|(c, _)| c.clone()).collect();
            let deadline = Instant::now() + Duration::from_secs(6); for (cid, res) in reports {
                let (min, locks) = match res { Ok(v) => v, Err(e) => { first_err.get_or_insert(e); continue; } };
                oldest = oldest.into_iter().chain(min).min(); if Instant::now() >= deadline { continue; }
                for l in locks {
                    if Instant::now() >= deadline || dead_cells.contains(&cid) { break; }
                    let find_m = |ts: &[Arc<GlobalTableMeta>]| ts.iter().find(|m| m.physical_id() == l.table_id && if !l.tenant_slug.is_empty() { m.tenant_slug.eq_ignore_ascii_case(&l.tenant_slug) } else { m.tenant_id == l.tenant_id }).cloned();
                    let mut matched = (l.table_id != 0).then(|| find_m(&tables)).flatten(); if l.table_id != 0 && matched.is_none() && !refreshed {
                        refreshed = true; match self.catalog.refresh().await {
                            Ok(_) => { tables = self.catalog.cached_tables(); matched = find_m(&tables); }
                            Err(e) => { first_err.get_or_insert(e.clone()); refresh_err = Some(e); }
                        }
                    }
                    if l.table_id != 0 && matched.is_none() && refresh_err.is_some() { continue; }
                    let slug = (!l.tenant_slug.is_empty()).then_some(l.tenant_slug.as_str()).or_else(|| tables.iter().find(|m| m.tenant_id == l.tenant_id).map(|m| m.tenant_slug.as_str()));
                    if let Some(m) = matched {
                        let p_cid = l.primary_key.strip_prefix(PRIMARY_V1)
                            .and_then(|raw| bincode_decode_rpc::<(TableTarget, String, Bytes)>(raw).ok().map(|(_, c, _)| c))
                            .or_else(|| m.schema.partition.as_ref().and_then(|s| s.placement_for(l.primary_partition)).map(|p| p.cell_id.clone()));
                        if p_cid.as_deref().is_some_and(|c| dead_cells.contains(c)) { continue; }
                        if let Err(e) = self.resolve_lock_with_tmo(&m, &hex::encode(&l.primary_key), l.primary_partition, l.start_ts, 0, 0, Some(&cid), Some(tmo)).await {
                            if matches!(e, DbError::ServerBusy(_)) && let Some(c) = p_cid { dead_cells.insert(c); }
                            tracing::warn!(cell = %cid, table_id = l.table_id, start_ts = l.start_ts, "inspect_locks resolve failed: {e}");
                        }
                    } else if let Some(raw) = l.primary_key.strip_prefix(PRIMARY_V1) && let Ok((ptgt, p_cid, p_key)) = bincode_decode_rpc::<(TableTarget, String, Bytes)>(raw) {
                        // RTR-P1-2 + Phase 2.4: Resolve orphaned expired PRIMARY_V1 locks (classic + cross-table async commit).
                        if dead_cells.contains(&p_cid) { continue; }
                        match self.rpc_cell_timeout(&p_cid, &DistRpcReq::CheckTxnStatus(ptgt.clone(), p_key.clone(), l.start_ts, 0, true), tmo).await {
                            Ok(DistRpcResp::TxnStatus(st @ (TxnStatusResult::Committed { .. } | TxnStatusResult::RolledBack))) => {
                                let (cts, rtgt) = (match st { TxnStatusResult::Committed { commit_ts } => commit_ts, _ => 0 }, orphan_target(slug.unwrap_or(&ptgt.tenant), l.tenant_id, l.table_id));
                                if let Err(e) = self.rpc_cell_timeout(&cid, &DistRpcReq::ResolveLock(rtgt, l.start_ts, cts, vec![]), tmo).await {
                                    when!(matches!(e, DbError::ServerBusy(_)) => { dead_cells.insert(cid.clone()); });
                                    tracing::warn!(cell = %cid, start_ts = l.start_ts, "inspect_locks resolve PRIMARY_V1 failed: {e}");
                                }
                            }
                            Ok(DistRpcResp::TxnStatus(TxnStatusResult::Locked { ttl_remaining_ms: 0, min_commit_ts, use_async_commit: true, secondaries })) => {
                                if let Err(e) = self.resolve_async_secondaries(&ptgt, &p_cid, &p_key, l.start_ts, min_commit_ts, secondaries, None, Some(tmo)).await {
                                    tracing::warn!(cell = %p_cid, start_ts = l.start_ts, "inspect_locks async PRIMARY_V1 failed: {e}");
                                }
                            }
                            Ok(_) => {}
                            Err(e) => {
                                when!(matches!(e, DbError::ServerBusy(_)) => { dead_cells.insert(p_cid.clone()); });
                                tracing::warn!(cell = %p_cid, start_ts = l.start_ts, "inspect_locks check PRIMARY_V1 failed: {e}");
                            }
                        }
                    } else if l.table_id != 0 {
                        let rtgt = orphan_target(slug.unwrap_or(""), l.tenant_id, l.table_id);
                        let (mut decision, mut active, mut check_err, mut all_nf, mut expired_p_cid) = (None, false, false, true, None);
                        for pc in &all_cids {
                            if Instant::now() >= deadline { check_err = true; break; }
                            if dead_cells.contains(pc) { check_err = true; continue; }
                            match self.rpc_cell_timeout(pc, &DistRpcReq::CheckTxnStatus(rtgt.clone(), l.primary_key.clone(), l.start_ts, 0, false), tmo).await {
                                Ok(DistRpcResp::TxnStatus(TxnStatusResult::Committed { commit_ts })) => { decision = Some(commit_ts); break; }
                                Ok(DistRpcResp::TxnStatus(TxnStatusResult::RolledBack)) => { decision = Some(0); break; }
                                Ok(DistRpcResp::TxnStatus(TxnStatusResult::Locked { ttl_remaining_ms, use_async_commit, min_commit_ts, secondaries })) => {
                                    if ttl_remaining_ms > 0 { active = true; }
                                    else if !use_async_commit { decision = Some(0); expired_p_cid = Some(pc.as_str()); } else {
                                        let (mut max_min, mut abort, mut sec_err) = (min_commit_ts, false, false);
                                        'probe: for (_, sk) in secondaries {
                                            if let Some((stgt, scid, skey)) = decode_secondary_v2(&sk) {
                                                if Instant::now() >= deadline || dead_cells.contains(&scid) { sec_err = true; continue; }
                                                match self.rpc_cell_timeout(&scid, &DistRpcReq::CheckSecondaries(stgt, l.start_ts, vec![skey]), tmo).await {
                                                    Ok(DistRpcResp::SecondaryCheck(SecondaryLockCheck::AlreadyCommitted { commit_ts })) => { decision = Some(commit_ts); break 'probe; }
                                                    Ok(DistRpcResp::SecondaryCheck(SecondaryLockCheck::AllLocked { max_min_commit_ts })) => { max_min = max_min.max(max_min_commit_ts); }
                                                    Ok(DistRpcResp::SecondaryCheck(SecondaryLockCheck::Aborted)) => { abort = true; break 'probe; }
                                                    Ok(_) => { sec_err = true; }
                                                    Err(e) => { when!(matches!(e, DbError::ServerBusy(_)) => { dead_cells.insert(scid); }); sec_err = true; }
                                                }
                                                continue;
                                            }
                                            let (mut found, mut e_flag) = (false, false); for sc in &all_cids {
                                                if Instant::now() >= deadline || dead_cells.contains(sc) { sec_err = true; e_flag = true; continue; }
                                                match self.rpc_cell_timeout(sc, &DistRpcReq::CheckSecondaries(rtgt.clone(), l.start_ts, vec![sk.clone()]), tmo).await {
                                                    Ok(DistRpcResp::SecondaryCheck(SecondaryLockCheck::AlreadyCommitted { commit_ts })) => { decision = Some(commit_ts); break 'probe; }
                                                    Ok(DistRpcResp::SecondaryCheck(SecondaryLockCheck::AllLocked { max_min_commit_ts })) => { max_min = max_min.max(max_min_commit_ts); found = true; }
                                                    Ok(DistRpcResp::SecondaryCheck(SecondaryLockCheck::Aborted)) => {}
                                                    Ok(_) => { sec_err = true; e_flag = true; }
                                                    Err(e) => { when!(matches!(e, DbError::ServerBusy(_)) => { dead_cells.insert(sc.clone()); }); sec_err = true; e_flag = true; }
                                                }
                                            }
                                            if !found && !e_flag { abort = true; break; }
                                        }
                                        if decision.is_some() { expired_p_cid = Some(pc.as_str()); } else if sec_err { active = true; }
                                        else if abort { decision = Some(0); expired_p_cid = Some(pc.as_str()); }
                                        else if let Err(e) = self.tso.try_advance_at_least(max_min).await { active = true; tracing::warn!(table_id = l.table_id, start_ts = l.start_ts, "inspect_locks advance TSO failed: {e}"); }
                                        else { decision = Some(max_min); expired_p_cid = Some(pc.as_str()); }
                                    }
                                    break;
                                }
                                Ok(DistRpcResp::TxnStatus(TxnStatusResult::LockNotFound)) => {}
                                Ok(_) => all_nf = false,
                                Err(e) => { when!(matches!(e, DbError::ServerBusy(_)) => { dead_cells.insert(pc.clone()); }); check_err = true; tracing::warn!(cell = %pc, table_id = l.table_id, start_ts = l.start_ts, "inspect_locks check orphan failed: {e}"); }
                            }
                        }
                        if decision.is_none() && !active && !check_err && all_nf && all_ok && !all_cids.is_empty() && Instant::now() < deadline {
                            // Fence EVERY cell for an orphan lock before declaring RolledBack, since
                            // the dropped table's primary cell may not be `cid`.
                            let mut all_fenced_rb = true; for fc in &all_cids {
                                if Instant::now() >= deadline || dead_cells.contains(fc) { all_fenced_rb = false; break; }
                                match self.rpc_cell_timeout(fc, &DistRpcReq::CheckTxnStatus(rtgt.clone(), l.primary_key.clone(), l.start_ts, 0, true), tmo).await {
                                    Ok(DistRpcResp::TxnStatus(TxnStatusResult::Committed { commit_ts })) => { decision = Some(commit_ts); all_fenced_rb = false; break; }
                                    Ok(DistRpcResp::TxnStatus(TxnStatusResult::RolledBack)) => {}
                                    Ok(_) => { all_fenced_rb = false; break; }
                                    Err(e) => {
                                        when!(matches!(e, DbError::ServerBusy(_)) => { dead_cells.insert(fc.clone()); });
                                        tracing::warn!(cell = %fc, table_id = l.table_id, start_ts = l.start_ts, "inspect_locks rb orphan failed: {e}");
                                        all_fenced_rb = false; break;
                                    }
                                }
                            }
                            if decision.is_none() && all_fenced_rb { decision = Some(0); }
                        }
                        if let Some(cts) = decision {
                            // An empty sweep can succeed after another resolver removed
                            // the lock. Only an explicit primary key can arbitrate the race.
                            if let Some(pc) = expired_p_cid {
                                let decide = DistRpcReq::ResolveLock(rtgt.clone(), l.start_ts, cts, vec![l.primary_key.clone()]);
                                if !matches!(self.rpc_cell_timeout(pc, &decide, tmo).await, Ok(DistRpcResp::Resolved(1))) { continue; }
                            }
                            let req = DistRpcReq::ResolveLock(rtgt, l.start_ts, cts, vec![]);
                            for rc in expired_p_cid.into_iter().chain(all_cids.iter().map(String::as_str).filter(|c| expired_p_cid != Some(*c))) {
                                if Instant::now() >= deadline || dead_cells.contains(rc) { when!(cts == 0 && expired_p_cid == Some(rc) => break); continue; }
                                if let Err(e) = self.rpc_cell_timeout(rc, &req, tmo).await {
                                    when!(matches!(e, DbError::ServerBusy(_)) => { dead_cells.insert(rc.to_string()); });
                                    tracing::warn!(cell = %rc, table_id = l.table_id, start_ts = l.start_ts, "inspect_locks resolve orphan failed: {e}");
                                    when!(cts == 0 && expired_p_cid == Some(rc) => break);
                                }
                            }
                        }
                    } else if l.table_id == 0 && let Some(slug) = slug && let Err(e) = self.resolve_decision_lock(slug, &cid, &l.primary_key, l.start_ts, true, Some(tmo)).await {
                        when!(matches!(e, DbError::ServerBusy(_)) => { dead_cells.insert(cid.clone()); });
                        tracing::warn!(cell = %cid, start_ts = l.start_ts, "inspect_locks check decision lock failed: {e}");
                    }
                }
            }
            if let Some(e) = first_err { return Err(e); }
            Ok(oldest)
        }
        #[allow(clippy::too_many_arguments)]
        pub async fn run_1pc_with_retry(self: &Arc<Self>, meta: &GlobalTableMeta, cid: &str, sts_opt: Option<u64>, pk: Bytes, p_part: u32, epoch: u64, op: DistWriteOp) -> DbResult<(Vec<u64>, u64)> {
            for attempt in 0..=MAX_2PC_RETRIES {
                let sts = match sts_opt { Some(s) => s, None => self.alloc_u64().await? };
                let tgt = if epoch == 0 { TableTarget::new(&meta.tenant_slug, &meta.db_name, &meta.schema.name) } else { meta_target(meta) };
                let mut r = self.mk_pw(tgt, epoch, sts, pk.clone(), p_part, false, vec![], op.clone()); r.min_commit_ts = sts + 1;
                match self.exec_1pc(cid, r).await {
                    Ok(out) => { self.tx_1pc_total.fetch_add(1, Ordering::Relaxed); return Ok(out); }
                    Err(e) if attempt < MAX_2PC_RETRIES && (sts_opt.is_none() || matches!(e, DbError::KeyLocked { .. })) && self.handle_retryable(meta, &e, sts, attempt, Some(cid)).await? => continue,
                    Err(e) => return Err(e),
                }
            }
            Err(conflict_err("1PC exceeded retry budget"))
        }
        pub async fn resolve_encountered_lock(&self, meta: &GlobalTableMeta, pk_hex: &str, p_part: u32, lock_ts: u64, caller_ts: u64, enc_cid: Option<&str>) -> DbResult<()> {
            self.resolve_encountered_lock_ttl(meta, pk_hex, p_part, lock_ts, caller_ts, if caller_ts == 0 { 0 } else { 1 }, enc_cid).await
        }
        #[allow(clippy::too_many_arguments)]
        pub(crate) async fn resolve_encountered_lock_ttl(&self, meta: &GlobalTableMeta, pk_hex: &str, p_part: u32, lock_ts: u64, caller_ts: u64, ttl_rem_ms: u32, enc_cid: Option<&str>) -> DbResult<()> {
            self.resolve_lock_with_tmo(meta, pk_hex, p_part, lock_ts, caller_ts, ttl_rem_ms, enc_cid, None).await
        }
        #[allow(clippy::too_many_arguments)]
        async fn resolve_async_secondaries(
            &self, p_tgt: &TableTarget, p_cid: &str, p_key: &Bytes,
            lock_ts: u64, min_commit_ts: u64, secondaries: Vec<(u32, Bytes)>, fallback_meta: Option<&GlobalTableMeta>, tmo: Option<Duration>,
        ) -> DbResult<()> {
            let mut sec_groups: BTreeMap<(String, String, String), (TableTarget, Vec<Bytes>)> = BTreeMap::new(); for (pid, raw_k) in secondaries {
                if let Some((stgt, scid, skey)) = decode_secondary_v2(&raw_k) {
                    sec_groups.entry((scid, stgt.db.clone(), stgt.table.clone())).or_insert_with(|| (stgt, Vec::new())).1.push(skey);
                } else if let Some(meta) = fallback_meta && let Some(spec) = meta.schema.partition.as_ref() && let Some(pl) = spec.placement_for(pid)
                {
                    let stgt = meta_target(meta); sec_groups
                        .entry((pl.cell_id.clone(), stgt.db.clone(), stgt.table.clone())).or_insert_with(|| (stgt, Vec::new())).1.push(raw_k);
                } else { return Err(int_err("unknown async secondary target")); }
            }
            let checks = try_join_all(sec_groups.iter().map(|((scid, _, _), (stgt, ks))| {
                let (scid, req) = (scid.clone(), DistRpcReq::CheckSecondaries(stgt.clone(), lock_ts, ks.clone())); async move {
                    match self.rpc_tmo(&scid, &req, tmo).await? {
                        DistRpcResp::SecondaryCheck(c) => Ok(c), _ => Err(int_err("expected SecondaryCheck")),
                    }
                }
            })).await?; let (mut max_min, mut auth, mut abort) = (min_commit_ts, None, false); for c in checks {
                match c {
                    SecondaryLockCheck::AllLocked { max_min_commit_ts } => max_min = max_min.max(max_min_commit_ts),
                    SecondaryLockCheck::AlreadyCommitted { commit_ts } => auth = Some(commit_ts),
                    SecondaryLockCheck::Aborted => { abort = true; break; }
                }
            }
            let eff_cts = if abort { 0 } else { auth.unwrap_or(max_min) };
            // RTR-P0-4: Advance TSO past recovered async-commit timestamp BEFORE committing.
            if eff_cts > 0 { self.tso.try_advance_at_least(eff_cts).await?; }
            let p_group_key = (p_cid.to_string(), p_tgt.db.clone(), p_tgt.table.clone());
            let mut p_keys = sec_groups.remove(&p_group_key).map_or_else(Vec::new, |(_, ks)| ks);
            if !p_keys.contains(p_key) { p_keys.push(p_key.clone()); }
            let expected = p_keys.len(); let decide = DistRpcReq::ResolveLock(p_tgt.clone(), lock_ts, eff_cts, p_keys);
            let DistRpcResp::Resolved(n) = self.rpc_tmo(p_cid, &decide, tmo).await? else { return Err(cor_err("missing primary lock result")); };
            bail_if!(n != expected, busy_err("incomplete primary lock resolution"));
            let resps = try_join_all(sec_groups.into_iter().map(|((scid, _, _), (stgt, ks))| async move {
                self.rpc_tmo(&scid, &DistRpcReq::ResolveLock(stgt, lock_ts, eff_cts, ks), tmo).await
            })).await?; let total = n + resps.into_iter().map(|r| match r { DistRpcResp::Resolved(x) => x, _ => 0 }).sum::<usize>();
            self.locks_resolved_total.fetch_add(total as u64, Ordering::Relaxed); Ok(())
        }
        #[allow(clippy::too_many_arguments)]
        async fn resolve_lock_with_tmo(&self, meta: &GlobalTableMeta, pk_hex: &str, p_part: u32, lock_ts: u64, caller_ts: u64, ttl_rem_ms: u32, enc_cid: Option<&str>, tmo: Option<Duration>) -> DbResult<()> {
            let pk = Bytes::from(hex::decode(pk_hex).map_err(cor_err)?);
            let spec = meta.schema.partition.as_ref().ok_or_else(|| int_err("missing partition spec"))?;
            let rb_miss = caller_ts == 0 || ttl_rem_ms == 0; if let Some(raw) = pk.strip_prefix(PRIMARY_V1) {
                let (tgt, cell, key): (TableTarget, String, Bytes) = bincode_decode_rpc(raw).map_err(cor_err)?;
                bail_if!(!tgt.tenant.eq_ignore_ascii_case(&meta.tenant_slug), cor_err("primary tenant mismatch"));
                // This is a secondary. Pushing a remote primary's timestamp
                // cannot let this read bypass the secondary, and may abort
                // the winner between timestamp selection and primary commit.
                let chk = DistRpcReq::CheckTxnStatus(tgt.clone(), key.clone(), lock_ts, 0, rb_miss);
                let cts = match self.rpc_tmo(&cell, &chk, tmo).await? {
                    DistRpcResp::TxnStatus(TxnStatusResult::Committed { commit_ts }) => commit_ts,
                    DistRpcResp::TxnStatus(TxnStatusResult::RolledBack) => 0,
                    DistRpcResp::TxnStatus(TxnStatusResult::Locked { ttl_remaining_ms, min_commit_ts, use_async_commit: true, secondaries }) => {
                        if ttl_remaining_ms > 0 { sleep_ms(ttl_remaining_ms.min(8)).await; return Ok(()); }
                        return self.resolve_async_secondaries(&tgt, &cell, &key, lock_ts, min_commit_ts, secondaries, None, tmo).await;
                    }
                    DistRpcResp::TxnStatus(TxnStatusResult::Locked { .. } | TxnStatusResult::LockNotFound) => { sleep_ms(4).await; return Ok(()); }
                    _ => return Err(busy_err("unknown primary decision")),
                }; let req = DistRpcReq::ResolveLock(meta_target(meta), lock_ts, cts, vec![]);
                for cid in enc_cid.map_or_else(|| spec.distinct_cell_ids(), |c| vec![c.into()]) { self.rpc_tmo(&cid, &req, tmo).await?; }
                self.locks_resolved_total.fetch_add(1, Ordering::Relaxed); return Ok(());
            }
            let p_cid = spec.placement_for(p_part).ok_or_else(|| int_err("unknown primary"))?.cell_id.clone(); sleep_ms(2).await;
            let chk = DistRpcReq::CheckTxnStatus(meta_target(meta), pk.clone(), lock_ts, caller_ts, rb_miss);
            let DistRpcResp::TxnStatus(status) = self.rpc_tmo(&p_cid, &chk, tmo).await? else { return Err(int_err("expected TxnStatus")); };
            let (cts, ks, sweep_enc) = match status {
                TxnStatusResult::Committed { commit_ts } => (commit_ts, vec![(p_part, pk)], true),
                TxnStatusResult::RolledBack => (0, vec![(p_part, pk)], true), TxnStatusResult::LockNotFound => { sleep_ms(3).await; return Ok(()); }
                TxnStatusResult::Locked { ttl_remaining_ms, min_commit_ts, use_async_commit: true, secondaries } => {
                    if ttl_remaining_ms > 0 { sleep_ms(ttl_remaining_ms.min(8)).await; return Ok(()); }
                    return self.resolve_async_secondaries(&meta_target(meta), &p_cid, &pk, lock_ts, min_commit_ts, secondaries, Some(meta), tmo).await;
                }
                TxnStatusResult::Locked { ttl_remaining_ms, .. } => { sleep_ms(ttl_remaining_ms.min(10)).await; return Ok(()); }
            }; let mut by_c: HashMap<String, Vec<Bytes>> = HashMap::new();
            for (pid, k) in ks { if let Some(pl) = spec.placement_for(pid) { by_c.entry(pl.cell_id.clone()).or_default().push(k); } }
            // The observed lock set is only a proposal. Serialize it with rollback
            // under the primary key latch and wait for the primary's synchronous WAL.
            // Never fan out a stale proposal if the primary rejects it or is offline.
            let keys = by_c.remove(&p_cid).ok_or_else(|| cor_err("unplaced primary lock"))?; let expected = keys.len();
            let decide = DistRpcReq::ResolveLock(meta_target(meta), lock_ts, cts, keys);
            let DistRpcResp::Resolved(n) = self.rpc_tmo(&p_cid, &decide, tmo).await? else { return Err(cor_err("missing primary lock result")); };
            bail_if!(n != expected, busy_err("incomplete primary lock resolution"));
            let resps = try_join_all(by_c.into_iter().map(|(c, ks)| async move { self.rpc_tmo(&c, &DistRpcReq::ResolveLock(meta_target(meta), lock_ts, cts, ks), tmo).await })).await?;
            let n = n + resps.into_iter().map(|r| match r { DistRpcResp::Resolved(x) => x, _ => 0 }).sum::<usize>();
            self.locks_resolved_total.fetch_add(n as u64, Ordering::Relaxed); if sweep_enc {
                let req = DistRpcReq::ResolveLock(meta_target(meta), lock_ts, cts, vec![]);
                for cid in enc_cid.map_or_else(|| spec.distinct_cell_ids(), |c| vec![c.into()]) { let _ = self.rpc_tmo(&cid, &req, tmo).await; }
            }
            Ok(())
        }
        pub async fn try_execute_tx_batch(self: &Arc<Self>, guard: &crate::control::Access, slug: &str, db: &str, stmts: &[BatchStatement], auth_ctx: Option<&TenantContext>, key: Option<&crate::replay::ReplayKey>) -> DbResult<Option<BatchTxResponse>> {
            ret_if!(stmts.is_empty(), Ok(None)); self.touch_activity();
            let msg = format!("distributed tx batch exceeds max statements ({MAX_BATCH_STATEMENTS})");
            bail_if!(stmts.len() > MAX_BATCH_STATEMENTS, DbError::QueryLimitExceeded(msg)); let started = Instant::now();
            let plan_batch = |cur_cat: &GlobalCatalogCache| -> DbResult<Vec<Option<DistributedPlan>>> {
                use sqlparser::ast::{Statement, Use};
                let (mut cur_db, mut out) = (db.to_string(), Vec::with_capacity(stmts.len())); for s in stmts {
                    let p = plan_distributed_sql(slug, &cur_db, &s.sql, &s.params, cur_cat)?;
                    if p.is_none() && simpledb_sql::dist_plan::references_partitioned(slug, &cur_db, &s.sql, cur_cat)? {
                        return Err(unsup_err("unsupported distributed statement in /v1/tx/batch"));
                    }
                    if p.is_none() && simpledb_sql::parser::classify_sql(&s.sql) == simpledb_sql::parser::StatementKind::UseDatabase
                        && let Ok(parsed) = simpledb_sql::parser::parse_mysql_sql(&s.sql)
                        && let [Statement::Use(Use::Object(n) | Use::Database(n) | Use::Schema(n))] = parsed.statements.as_slice()
                    { cur_db = simpledb_sql::expr::object_name_last(n); }
                    out.push(p);
                }
                Ok(out)
            }; let plans = plan_batch(&self.catalog)?; ret_if!(plans.iter().all(Option::is_none), Ok(None));
            bail_if!(plans.iter().any(Option::is_none), unsup_err("mixing partitioned and non-partitioned tables in /v1/tx/batch"));
            let mut plans: Vec<_> = plans.into_iter().map(Option::unwrap).collect();
            if let Some(ctx) = auth_ctx { for p in &plans { crate::dist_exec::check_plan_rbac(ctx, p)?; } }
            for plan in &plans { self.check_copy_plan(guard, plan)?; }
            let fused = if key.is_none() && let Some(DistributedPlan::DistributedDml { meta: m0, .. }) = plans.first() && is_fused_eligible(m0, &plans) { Some(m0.clone()) } else { None };
            if let Some(m0) = fused {
                if let Some(resp) = self.exec_fused_batch((slug, db, stmts, started), m0, plans).await? { return Ok(Some(resp)); }
                let _ = self.catalog.refresh().await; let next = plan_batch(&self.catalog)?;
                bail_if!(next.iter().any(Option::is_none), conflict_err("schema changed during batch; retry"));
                plans = next.into_iter().map(Option::unwrap).collect();
                if let Some(ctx) = auth_ctx { for p in &plans { crate::dist_exec::check_plan_rbac(ctx, p)?; } }
                for plan in &plans { self.check_copy_plan(guard, plan)?; }
            }
            let preferred = plans.iter().find_map(crate::replay::preferred_cell);
            let replay = |ts, aff| Some(build_batch_resp(plans.len(), vec![((0..plans.len()).collect(), aff)], ts, started));
            // Phase 2.4: Acquire canonical-order in-memory pessimistic locks for hot point-PK batches
            // (0 WAL RTT, FIFO wait queue, zero global write_turn bottleneck).
            type PointPkMap = BTreeMap<(String, String, String), (TableTarget, u32, Vec<Bytes>)>;
            let mut point_pks: PointPkMap = BTreeMap::new(); for p in &plans {
                if let DistributedPlan::DistributedDml { meta, targets, pk_logical_key: Some(lk), .. } = p && targets.len() == 1
                {
                    let pl = &targets[0]; let e = point_pks.entry((pl.cell_id.clone(), meta.db_name.clone(), meta.schema.name.clone()))
                        .or_insert_with(|| (meta_target(meta), pl.partition_id, Vec::new()));
                    e.2.push(lk.clone());
                }
            }
            for attempt in 0..=MAX_2PC_RETRIES {
                let sts = self.alloc_u64().await?; let _pin = self.pin_active_ts(sts); if let Some(k) = key {
                    match k.lookup(self, slug, sts, preferred).await {
                        Ok(Some((ts, aff))) => return Ok(replay(ts, aff)), Ok(None) => {}
                        Err(DbError::ServerBusy(_)) if attempt < MAX_2PC_RETRIES => { sleep_ms(((attempt as u64 + 1) * 4).min(20)).await; continue; }
                        Err(e) => return Err(e),
                    }
                }
                let mut acquired_pess = Vec::new(); let mut retry = false;
                if let Some(((p_cid, _, _), (p_tgt, p_part, p_ks))) = point_pks.iter().next() {
                    let p_key = p_ks[0].clone(); for ((cid, db_n, tbl_n), (tgt, _, ks)) in &point_pks {
                        let mut sorted_ks = ks.clone(); sorted_ks.sort(); sorted_ks.dedup();
                        let pk_ref = if p_tgt.db == *db_n && p_tgt.table == *tbl_n { p_key.clone() } else { primary_reference(p_tgt, p_cid, &p_key)? };
                        let req = DistRpcReq::AcquirePessimisticLock {
                            target: tgt.clone(), start_ts: sts, for_update_ts: sts, primary_key: pk_ref,
                            primary_partition: *p_part, ttl_ms: self.cfg.lock_ttl_ms, wait_timeout_ms: 5_000, keys: sorted_ks,
                        }; match self.rpc_cell(cid, &req).await {
                            Ok(DistRpcResp::PessimisticLocked(locked)) => { acquired_pess.push((tgt.clone(), cid.clone(), locked)); }
                            Err(DbError::WriteConflict(_) | DbError::KeyLocked { .. } | DbError::Deadlock | DbError::LockWaitTimeout)
                                if attempt < MAX_2PC_RETRIES => {
                                self.release_pessimistic_locks(sts, std::mem::take(&mut acquired_pess)).await;
                                sleep_ms(((attempt as u64 + 1) * 2).min(16)).await; retry = true; break;
                            }
                            Err(e) => { self.release_pessimistic_locks(sts, std::mem::take(&mut acquired_pess)).await; return Err(e); }
                            Ok(_) => {
                                self.release_pessimistic_locks(sts, std::mem::take(&mut acquired_pess)).await;
                                return Err(int_err("expected PessimisticLocked"));
                            }
                        }
                    }
                }
                if retry { self.tx_retries_total.fetch_add(1, Ordering::Relaxed); continue; }
                if !acquired_pess.is_empty() && let Some(k) = key {
                    let re_ts = self.alloc_u64().await?; match k.lookup(self, slug, re_ts, preferred).await {
                        Ok(Some((ts, aff))) => { self.release_pessimistic_locks(sts, acquired_pess).await; return Ok(replay(ts, aff)); }
                        Ok(None) => {}
                        Err(DbError::ServerBusy(_)) if attempt < MAX_2PC_RETRIES => {
                            self.release_pessimistic_locks(sts, acquired_pess).await; sleep_ms(((attempt as u64 + 1) * 4).min(20)).await; continue;
                        }
                        Err(e) => { self.release_pessimistic_locks(sts, acquired_pess).await; return Err(e); }
                    }
                }
                let stage_res = self.stage_and_commit((slug, db, sts), plans.clone(), key).await;
                if !acquired_pess.is_empty() { self.release_pessimistic_locks(sts, acquired_pess).await; }
                match stage_res {
                    Ok((results, commit_lsn)) => return Ok(Some(batch_resp(results, commit_lsn, started))),
                    Err(DbError::WriteConflict(_) | DbError::KeyLocked { .. } | DbError::LockWaitTimeout)
                        if attempt < MAX_2PC_RETRIES =>
                    { self.tx_retries_total.fetch_add(1, Ordering::Relaxed); sleep_ms(((attempt as u64 + 1) * 2).min(16)).await; continue; }
                    Err(e) => return Err(e),
                }
            }
            Err(conflict_err("2PC batch exceeded retry budget"))
        }
        async fn exec_fused_batch(self: &Arc<Self>, ctx: (&str, &str, &[BatchStatement], Instant), mut meta: Arc<GlobalTableMeta>, mut plans: Vec<DistributedPlan>) -> DbResult<Option<BatchTxResponse>> {
            let (slug, db, stmts, started) = ctx; for attempt in 0..=MAX_2PC_RETRIES {
                let sts = self.alloc_u64().await?; let _pin = self.pin_active_ts(sts);
                let mut groups: BTreeMap<String, FusedGroup> = BTreeMap::new(); let mut all_pks = Vec::with_capacity(plans.len());
                for (i, p) in plans.iter().enumerate() {
                    if let DistributedPlan::DistributedDml { targets, pk_logical_key: Some(lk), sql, params, .. } = p {
                        let Some(pl) = targets.first() else { return Ok(None); }; all_pks.push((pl.partition_id, lk.clone()));
                        let g = groups.entry(pl.cell_id.clone()).or_default();
                        g.0.push(i); g.1.push((sql.clone(), params.clone())); g.2.push((pl.partition_id, lk.clone()));
                    }
                }
                if groups.len() == 1 {
                    let (cid, (idxs, st, ks)) = groups.into_iter().next().unwrap();
                    match self.run_1pc_with_retry(&meta, &cid, Some(sts), ks[0].1.clone(), ks[0].0, meta.partition_epoch, DistWriteOp::SqlStatements(st)).await {
                        Ok((aff, cts)) => return Ok(Some(build_batch_resp(plans.len(), vec![(idxs, aff)], cts, started))),
                        Err(e) if attempt < MAX_2PC_RETRIES && self.handle_retryable(&meta, &e, sts, attempt, Some(&cid)).await? => { ret_if!(!self.replan_fused(slug, db, stmts, &e, &mut meta, &mut plans), Ok(None)); continue; }
                        Err(e) => return Err(e),
                    }
                }
                all_pks.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1))); all_pks.dedup();
                // RTR-P1-4: Guard against empty PK list after concurrent schema change replan.
                bail_if!(all_pks.is_empty(), conflict_err("schema changed during fused batch; retry"));
                let ((p_part, p_key), secs) = (all_pks[0].clone(), all_pks[1..].to_vec());
                let use_async = self.can_async(all_pks.len(), &secs) && !meta.schema.indexes.iter().any(|i| !i.is_global);
                // A restarting Router may already know the schema while its Cell
                // routes are still loading. Don't prewrite a subset of the batch.
                for cid in groups.keys() { self.cell_pool(cid)?; }
                let min_commit = sts + 1; let gvec: Vec<_> = groups.into_iter().collect(); let reqs: Vec<_> = gvec.iter().map(|(cid, (_, st, ks))| {
                    let (is_p, uniq) = (ks.iter().any(|(pid, k)| *pid == p_part && *k == p_key), ks.iter().map(|(_, k)| k).collect::<HashSet<_>>().len());
                    let s = if is_p && use_async { secs.clone() } else { Default::default() };
                    let mut pw = self.mk_pw(meta_target(&meta), meta.partition_epoch, sts, p_key.clone(), p_part, use_async, s, DistWriteOp::SqlStatements(st.clone()));
                    pw.min_commit_ts = min_commit; (meta.db_name.clone(), meta.schema.name.clone(), cid.clone(), uniq, pw)
                }).collect();
                let p_cid = meta.schema.partition.as_ref().and_then(|s| s.placement_for(p_part)).map(|p| p.cell_id.clone()).ok_or_else(|| int_err("missing primary"))?;
                let ((alive_guard, alive), (pin, dg)) = (AliveGuard::new(), (self.pin_detached_ts(sts), self.enter_detached_2pc()));
                let (rt, tslug, p_db, p_tbl) = (self.clone(), meta.tenant_slug.clone(), meta.db_name.clone(), meta.schema.name.clone());
                let target = meta_target(&meta); let outcome = tokio::spawn(async move {
                    let (_pin, _dg) = (pin, dg); let (first_err, ok_parts, affs, max_min, all_locked) = rt.fanout_prewrites(reqs, sts).await;
                    let anchor = use_async.then_some((&target, p_cid.as_str(), &p_key)); if let Some((_, _, ecid, err)) = first_err {
                        if let Err(e) = rt.cancel_prewrites(&tslug, sts, ok_parts, anchor).await { return FusedOutcome::FatalErr(e); }
                        return FusedOutcome::RetryableErr(ecid, err);
                    }
                    ret_if!(ok_parts.is_empty(), FusedOutcome::Empty(affs));
                    // RTR-P0-4: If primary OR any secondary matched 0 rows with `use_async`, re-stage.
                    let miss_p = !ok_parts.iter().any(|(_, _, cell, ks)| cell == &p_cid && ks.contains(&p_key));
                    if miss_p || (use_async && !all_locked) {
                        if let Err(e) = rt.cancel_prewrites(&tslug, sts, ok_parts, anchor).await { return FusedOutcome::FatalErr(e); }
                        return FusedOutcome::Restage;
                    }
                    let eff_async = use_async && all_locked;
                    if !alive.load(Ordering::Acquire) && !eff_async { rt.rollback_parts(&tslug, sts, ok_parts).await; return FusedOutcome::FatalErr(DbError::TransactionAborted("client disconnected before commit".into())); }
                    match rt.finish_2pc(&tslug, (sts, max_min, eff_async), (p_db.as_str(), p_tbl.as_str(), p_cid.as_str()), ok_parts).await {
                        Ok(cts) => FusedOutcome::Committed(cts, affs), Err(e) => FusedOutcome::FatalErr(e),
                    }
                }).await.map_err(|e| int_err(format!("2pc task failed: {e}")))?; drop(alive_guard); match outcome {
                    FusedOutcome::Committed(cts, affs) => return Ok(Some(build_batch_resp(plans.len(), gvec.into_iter().zip(affs).map(|((_, (idxs, _, _)), a)| (idxs, a)).collect(), cts, started))),
                    FusedOutcome::Empty(affs) => return Ok(Some(build_batch_resp(plans.len(), gvec.into_iter().zip(affs).map(|((_, (idxs, _, _)), a)| (idxs, a)).collect(), sts, started))),
                    FusedOutcome::Restage => { let next = self.alloc_u64().await?; let _pin = self.pin_active_ts(next); let (results, commit_lsn) = self.stage_and_commit((slug, db, next), plans, None).await?; return Ok(Some(batch_resp(results, commit_lsn, started))); }
                    FusedOutcome::RetryableErr(ecid, err) if attempt < MAX_2PC_RETRIES && self.handle_retryable(&meta, &err, sts, attempt, Some(&ecid)).await? => {
                        ret_if!(!self.replan_fused(slug, db, stmts, &err, &mut meta, &mut plans), Ok(None)); continue; }
                    FusedOutcome::RetryableErr(_, err) | FusedOutcome::FatalErr(err) => return Err(err),
                }
            }
            Err(conflict_err("2PC batch exceeded retry budget"))
        }
        pub async fn stage_plan_into_map(&self, slug: &str, _db: &str, sts: u64, plan: DistributedPlan, staged: &mut StagedMap) -> DbResult<ExecutionOutput> {
            if let DistributedPlan::DistributedInsert { meta, per_partition_rows, ignore: true } = &plan
                && meta.schema.indexes.iter().any(|i| i.is_global && i.is_unique)
            {
                let mut accepted = 0; for (pid, row) in per_partition_rows {
                    let mark = staged.checkpoint();
                    let single = DistributedPlan::DistributedInsert { meta: meta.clone(), per_partition_rows: vec![(*pid, row.clone())], ignore: false };
                    let res = Box::pin(self.stage_plan_into_map(slug, &meta.db_name, sts, single, staged)).await; staged.finish(mark, res.is_ok());
                    match res { Ok(out) => accepted += out.rows_affected, Err(DbError::DuplicateKey(_)) => continue, Err(e) => return Err(e) }
                }
                return Ok(ExecutionOutput::affected(accepted, None, sts));
            }
            let (meta, tasks) = match plan {
                DistributedPlan::DistributedInsert { meta, per_partition_rows, ignore } => {
                    let spec = meta.schema.partition.as_ref().unwrap();
                    // Coalesce multi-partition inserts by owning Cell (1 RPC per Cell).
                    let mut by_cell = BTreeMap::<String, (u32, Vec<_>)>::new(); for (pid, row) in per_partition_rows {
                        let pl = spec.placement_for(pid).ok_or_else(|| int_err("missing placement"))?;
                        by_cell.entry(pl.cell_id.clone()).or_insert_with(|| (pl.partition_id, vec![])).1.push(row);
                    }
                    let tasks: Vec<_> = by_cell.into_iter().map(|(cid, (pid, rows))| (cid, pid, DistWriteOp::InsertRows { rows, ignore })).collect();
                    (meta, tasks)
                }
                DistributedPlan::DistributedDml { meta, targets, sql, params, .. } => {
                    ret_if!(targets.is_empty(), Ok(ExecutionOutput::affected(0, None, sts))); let mut by_c: BTreeMap<String, u32> = BTreeMap::new();
                    for pl in targets { by_c.entry(pl.cell_id).or_insert(pl.partition_id); }
                    let tasks = by_c.into_iter().map(|(c, p)| (c, p, DistWriteOp::SqlStatements(vec![(sql.clone(), params.clone())]))).collect();
                    (meta, tasks)
                }
                _ => return Err(unsup_err("unsupported write batch statement")),
            }; let db = meta.db_name.as_str(); let futs = tasks.into_iter().map(|(cid, pid, op)| {
                let (m, ov) = (meta.clone(), Self::collect_overlay(staged, db, &meta.schema.name, &cid));
                let req = DistRpcReq::Stage(meta_target(&m), sts, op, ov);
                async move { Ok::<_, DbError>((cid.clone(), pid, self.stage_cell_retry(&m, &cid, sts, &req).await?)) }
            }); let (mut aff, mut deltas) = (0u64, Vec::new()); for (cid, pid, (a, muts, ds)) in try_join_all(futs).await? {
                aff += a.into_iter().sum::<u64>(); if !muts.is_empty() { staged.stage(&meta, &cid, pid, muts)?; }
                deltas.extend(ds);
            }
            if !deltas.is_empty() { self.stage_global_index_deltas(slug, db, &meta, &deltas, sts, staged).await?; }
            Ok(ExecutionOutput::affected(aff, None, sts))
        }
        pub async fn commit_staged_mutations(self: &Arc<Self>, slug: &str, sts: u64, staged: StagedMap) -> DbResult<Lsn> {
            let by_ct = staged.batches(); ret_if!(by_ct.is_empty(), Ok(sts)); let target = |db: &str, tbl: &str| -> DbResult<TableTarget> {
                ret_if!(db.is_empty() && tbl.is_empty(), Ok(TableTarget::new(slug, db, tbl)));
                self.catalog.get_cached(slug, db, tbl).map(|m| meta_target(&m)).ok_or_else(|| conflict_err("table disappeared during commit"))
            }; if by_ct.len() == 1 {
                let ((db, tbl, cid), tagged) = by_ct.into_iter().next().unwrap();
                let (pid, pk, op) = (tagged[0].0, tagged[0].1.logical_key.clone(), raw_op(sts, &tagged));
                if let Some(meta) = self.catalog.get_cached(slug, &db, &tbl) {
                    return Ok(self.run_1pc_with_retry(&meta, &cid, Some(sts), pk, pid, meta.partition_epoch, op).await?.1);
                }
                let r = self.mk_pw(target(&db, &tbl)?, 0, sts, pk, pid, false, vec![], op); return Ok(self.exec_1pc(&cid, r).await?.1);
            }
            for (_, _, cell) in by_ct.keys() { self.cell_pool(cell)?; }
            let min_commit = self.alloc_u64().await? + 1; let entries: Vec<_> = by_ct.into_iter().collect();
            let targets = entries.iter().map(|((db, tbl, _), _)| target(db, tbl)).collect::<DbResult<Vec<_>>>()?;
            let ((p_db, p_tbl, p_cid), p_tagged) = (&entries[0].0, &entries[0].1);
            let (p_part, p_key) = (p_tagged[0].0, p_tagged[0].1.logical_key.clone());
            let all_same = entries.iter().all(|((d, t, _), _)| d == p_db && t == p_tbl); let (mut secs, mut nkeys) = (Vec::new(), 0usize);
            for (i, ((_, _, cid), t)) in entries.iter().enumerate() {
                for (j, (pid, m, _)) in t.iter().enumerate() {
                    nkeys += 1; if i == 0 && j == 0 { continue; }
                    if all_same { secs.push((*pid, m.logical_key.clone())); } else { secs.push((*pid, encode_secondary_v2(&targets[i], cid, &m.logical_key)?)); }
                }
            }
            // Phase 2.4: Full Async Commit across single-table, multi-table, GSI, and Idempotency-Key transactions.
            let use_async = self.can_async(nkeys, &secs); if entries.iter().all(|((_, _, cid), _)| cid == p_cid) {
                let (cell, has_rc) = (p_cid.clone(), entries.iter().any(|(_, t)| t.iter().any(|(_, _, c)| *c > sts)));
                let req = if has_rc { DistRpcReq::LocalBatchAt(sts, min_commit, targets.iter().cloned().zip(entries).map(|(t, (_, m))| (t, m[0].0, m.into_iter().map(|(_, v, c)| (v, c)).collect())).collect()) }
                    else { DistRpcReq::LocalBatch(sts, min_commit, targets.iter().cloned().zip(entries).map(|(t, (_, m))| (t, m[0].0, m.into_iter().map(|(_, v, _)| v).collect())).collect()) };
                // RTR-P1-2 + INV-GEN-1: Retry LocalBatch on transient `KeyLocked` conflicts while holding detached guard.
                for attempt in 0..=MAX_2PC_RETRIES {
                    let (rt, c, rq, dg) = (self.clone(), cell.clone(), req.clone(), self.enter_detached_2pc());
                    let rpc_res = tokio::spawn(async move {
                        let _dg = dg; let resp = rt.rpc_cell(&c, &rq).await; if let Ok(DistRpcResp::Ok(cts, _)) = &resp {
                            rt.tx_1pc_total.fetch_add(1, Ordering::Relaxed); rt.tso.try_advance_at_least(*cts).await?;
                        }
                        resp
                    }).await.map_err(|e| int_err(format!("local batch task panicked: {e}")))?; match rpc_res {
                        Ok(DistRpcResp::Ok(cts, _)) => return Ok(cts),
                        Ok(DistRpcResp::InputLocked(index, DbError::KeyLocked { primary_key_hex, primary_partition: lpp, start_ts: lts, ttl_ms })) if attempt < MAX_2PC_RETRIES => {
                            // Checking the wrong table can durably roll back a different
                            // participant with the same key and start timestamp.
                            let t = targets.get(index).ok_or_else(|| cor_err("unknown blocked batch input"))?;
                            self.resolve_commit_lock((slug, &t.db, &t.table, &cell), (&primary_key_hex, lpp, lts, ttl_ms), (sts, attempt)).await;
                            sleep_ms(2 << attempt.min(5)).await;
                        }
                        Ok(DistRpcResp::InputLocked(_, e)) | Err(e) => return Err(e), Ok(_) => return Err(int_err("expected local commit")),
                    }
                }
                return Err(DbError::LockWaitTimeout);
            }
            let locator = if all_same { p_key.clone() } else { primary_reference(&targets[0], p_cid, &p_key)? };
            let (p_db_s, p_tbl_s, p_cid_s, slug_s) = (p_db.clone(), p_tbl.clone(), p_cid.clone(), slug.to_string());
            let (alive_guard, alive) = AliveGuard::new(); let (pin, dg) = (self.pin_detached_ts(sts), self.enter_detached_2pc());
            let rt = self.clone(); let res = tokio::spawn(async move {
                let (_pin, _dg) = (pin, dg); let mut all_ok_parts: Vec<CommitPart> = Vec::new();
                let mut done_cells: HashMap<(String, String, String), u64> = HashMap::new();
                let anchor = use_async.then_some((&targets[0], p_cid_s.as_str(), &p_key)); for attempt in 0..=MAX_2PC_RETRIES {
                    if !alive.load(Ordering::Acquire) {
                        rt.cancel_prewrites(&slug_s, sts, all_ok_parts, anchor).await?;
                        return Err(DbError::TransactionAborted("client disconnected before commit".into()));
                    }
                    let reqs: Vec<_> = entries.iter().enumerate().filter(|(_, (k, _))| !done_cells.contains_key(k)).map(|(i, ((db, tbl, cid), t))| {
                        let pk = if i == 0 { p_key.clone() } else { locator.clone() };
                        let sc = if i == 0 && use_async { secs.clone() } else { Default::default() };
                        let mut pw = rt.mk_pw(targets[i].clone(), targets[i].stamp.map_or(0, |(_, _, ep)| ep), sts, pk, p_part, use_async, sc, raw_op(sts, t));
                        pw.min_commit_ts = min_commit; (db.clone(), tbl.clone(), cid.clone(), 0usize, pw)
                    }).collect(); let (first_err, ok_parts, _, mut max_min, _) = rt.fanout_prewrites(reqs, sts).await; for part in ok_parts {
                        let k = (part.0.clone(), part.1.clone(), part.2.clone());
                        when!(done_cells.insert(k, max_min).is_none() => all_ok_parts.push(part));
                    }
                    for &m in done_cells.values() { max_min = max_min.max(m); }
                    if let Some((edb, etbl, ecid, err)) = first_err {
                        if alive.load(Ordering::Acquire) && attempt < MAX_2PC_RETRIES
                            && let DbError::KeyLocked { primary_key_hex, primary_partition: lpp, start_ts: lts, ttl_ms } = &err
                            && rt.resolve_commit_lock((&slug_s, &edb, &etbl, &ecid), (primary_key_hex, *lpp, *lts, *ttl_ms), (sts, attempt)).await
                        { continue; }
                        // RTR-P1-2: Roll back EVERY cell prewritten across ALL retry attempts.
                        rt.cancel_prewrites(&slug_s, sts, all_ok_parts, anchor).await?; return Err(err);
                    }
                    if !alive.load(Ordering::Acquire) && !use_async {
                        rt.rollback_parts(&slug_s, sts, all_ok_parts).await;
                        return Err(DbError::TransactionAborted("client disconnected before commit".into()));
                    }
                    let pid = (p_db_s.as_str(), p_tbl_s.as_str(), p_cid_s.as_str());
                    return rt.finish_2pc(&slug_s, (sts, max_min, use_async), pid, all_ok_parts).await;
                }
                rt.cancel_prewrites(&slug_s, sts, all_ok_parts, anchor).await?; Err(DbError::LockWaitTimeout)
            }).await.map_err(|e| int_err(format!("2pc task failed: {e}")))?; drop(alive_guard); res
        }
    }
}
struct ActiveTsPin<'a>(&'a DistributedRuntime, u64);
impl Drop for ActiveTsPin<'_> { fns! { fn drop(&mut self) { self.0.unregister_active_ts(self.1); } } }
