//! Distributed commit coordinator, interactive sessions, and lock recovery.
mod commit;
mod lock_resolve;
mod request_profile;
mod session;

pub use crate::write_set::WriteSet as StagedMap;
pub use session::DistTxSession;
pub(crate) use session::PessLockDropGuard;

use crate::control::RouterClock;
use crate::pool::{CellPool, NodeTarget, RouterDirectory};
use crate::{busy_err, conflict_err, elapsed_ms, int_err, spawn_poller};
use bytes::Bytes;
use dashmap::DashMap;
use futures::future::{join_all, try_join_all};
use simpledb_catalog::{GlobalCatalogCache, GlobalTableMeta};
use simpledb_common::config::DistributedConfig;
use simpledb_common::{Datum, DbError, DbResult, Lsn, NodeRole, ReadPreference, Row};
use simpledb_common::{TenantContext, now_unix_ms};
use simpledb_server::dist_control::Control;
use simpledb_server::internal_dist::bincode_decode_rpc;
use simpledb_server::internal_dist::wire::{DistRpcReq, DistRpcResp, DistWriteOp};
use simpledb_server::internal_dist::wire::{ExecPrewriteReq, TableTarget};
use simpledb_server::protocol::{BatchTxResponse, BeginTxResponse, CommitTxResponse, QueryResponse};
use simpledb_sql::{DistributedPlan, ExecutionOutput};
use simpledb_storage::PercolatorMutation;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex as AsyncMutex, Notify, OwnedMutexGuard, Semaphore, watch};

pub const GLOBAL_TX_PREFIX: &str = "gtx:";
pub(super) const MAX_2PC_RETRIES: usize = 16;
pub(super) const MAX_1PC_AUTOCOMMIT_RETRIES: usize = 64;
pub(super) const ONE_PC_RETRY_BUDGET: Duration = Duration::from_secs(5);
pub(super) const MAX_ACTIVE_SESSIONS: usize = 10_000;
pub(super) const MAX_BATCH_STATEMENTS: usize = 4_096;
pub(super) const PRIMARY_V1: &[u8] = b"\xffPR1";
pub(super) const SECONDARY_V2: &[u8] = b"\0s2:";
static DETACHED_PIN_SEQ: AtomicU64 = AtomicU64::new(1);
static ACTIVE_PIN_SEQ: AtomicU64 = AtomicU64::new(1);

const HOT_KEY_STRIPES: usize = 4096;
const ACTIVE_TS_SHARDS: usize = 64;
type HotKeyPool = Vec<Arc<AsyncMutex<()>>>;
type LocalReplayMap = DashMap<(String, String, String), (String, String, String, Instant)>;

#[repr(align(64))]
struct ActiveTsShard {
    inner: parking_lot::Mutex<(HashMap<u64, u64>, BTreeMap<u64, usize>)>,
    /// Cached minimum active TS in this shard (`u64::MAX` when empty).
    min_ts: AtomicU64,
}
impl ActiveTsShard {
    fn new() -> Self {
        Self {
            inner: parking_lot::Mutex::new((HashMap::new(), BTreeMap::new())),
            min_ts: AtomicU64::new(u64::MAX),
        }
    }
}
#[inline]
fn active_ts_shard_idx(key: u64) -> usize {
    ((key.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 58) as usize) & (ACTIVE_TS_SHARDS - 1)
}

/// Leak-proof striped per-key write turn guard serializing same-Router hot single-row autocommit
/// writes BEFORE TSO timestamp allocation. Uses fixed-size mutex stripes so cancelled or timed-out
/// waiters can never leak entries.
pub(crate) type HotKeyGuard = OwnedMutexGuard<()>;

pub(super) struct AliveGuard(Arc<AtomicBool>);
pub(super) struct Detached2pcGuard(Arc<(AtomicUsize, Notify)>);
pub(super) struct OwnedTsPin {
    rt: Arc<DistributedRuntime>,
    key: u64,
}
pub(super) struct ActiveTsPin<'a>(&'a DistributedRuntime, u64);

impl AliveGuard {
    pub(super) fn new() -> (Self, Arc<AtomicBool>) {
        let f = Arc::new(AtomicBool::new(true));
        (Self(f.clone()), f)
    }
}
impl Drop for AliveGuard {
    fn drop(&mut self) { self.0.store(false, Ordering::Release); }
}
impl Drop for OwnedTsPin {
    fn drop(&mut self) { self.rt.unregister_active_ts(self.key); }
}
impl Drop for ActiveTsPin<'_> {
    fn drop(&mut self) { self.0.unregister_active_ts(self.1); }
}
impl Drop for Detached2pcGuard {
    fn drop(&mut self) {
        if self.0.0.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.0.1.notify_waiters();
        }
    }
}

pub(super) type CommitPart = (String, String, String, Vec<Bytes>);
pub(super) type FusedGroup = (Vec<usize>, Vec<(String, Vec<Datum>)>, Vec<(u32, Bytes)>);
pub(super) type StageOut = (Vec<u64>, Vec<PercolatorMutation>, Vec<(Option<Row>, Option<Row>)>);
pub(super) type PrewriteOut = (Option<(String, String, String, DbError)>, Vec<CommitPart>, Vec<Vec<u64>>, u64, bool);

pub(super) async fn sleep_ms(ms: u64) {
    tokio::time::sleep(Duration::from_millis(ms)).await;
}

pub fn meta_target(m: &GlobalTableMeta) -> TableTarget {
    TableTarget {
        stamp: Some((m.schema.table_id, m.schema.schema_version, m.partition_epoch)),
        ..TableTarget::new(&m.tenant_slug, &m.db_name, &m.schema.name)
    }
}

pub(super) fn orphan_target(slug: &str, tenant_id: u64, table_id: u32) -> TableTarget {
    TableTarget {
        tenant: slug.into(),
        db: String::new(),
        table: String::new(),
        stamp: (table_id != 0).then_some((table_id, tenant_id, 0)),
    }
}

pub fn primary_reference(target: &TableTarget, cell: &str, key: &Bytes) -> DbResult<Bytes> {
    // RTR-P0-3: Strip mutable `stamp` so DDL bumping schema_version never stalls lock recovery/GC.
    let mut clean = target.clone();
    clean.stamp = None;
    let mut buf = PRIMARY_V1.to_vec();
    bincode::serialize_into(&mut buf, &(&clean, cell, key)).map_err(int_err)?;
    Ok(buf.into())
}

/// Phase 2.4: Cross-table / GSI / Idempotency-Key Async Commit secondary descriptor.
pub fn encode_secondary_v2(target: &TableTarget, cell: &str, key: &Bytes) -> DbResult<Bytes> {
    let mut clean = target.clone();
    clean.stamp = None;
    let mut buf = SECONDARY_V2.to_vec();
    bincode::serialize_into(&mut buf, &(&clean, cell, key)).map_err(int_err)?;
    Ok(buf.into())
}

pub fn decode_secondary_v2(raw: &[u8]) -> Option<(TableTarget, String, Bytes)> {
    raw.strip_prefix(SECONDARY_V2).and_then(|b| bincode_decode_rpc(b).ok())
}

pub(super) fn build_batch_resp(total: usize, chunks: Vec<(Vec<usize>, Vec<u64>)>, lsn: Lsn, started: Instant) -> BatchTxResponse {
    let base = QueryResponse::from_output(ExecutionOutput::affected(0, None, lsn), NodeRole::Primary, 0.0);
    let mut results = vec![base; total];
    for (idxs, affs) in chunks {
        for (i, a) in idxs.into_iter().zip(affs) {
            if let Some(s) = results.get_mut(i) {
                s.rows_affected = a;
            }
        }
    }
    BatchTxResponse { results, commit_lsn: lsn, duration_ms: elapsed_ms(started) }
}

pub(super) fn batch_resp(results: Vec<QueryResponse>, commit_lsn: Lsn, started: Instant) -> BatchTxResponse {
    BatchTxResponse { results, commit_lsn, duration_ms: elapsed_ms(started) }
}

pub(super) fn commit_resp(commit_lsn: Lsn, started: Instant) -> CommitTxResponse {
    CommitTxResponse { commit_lsn, duration_ms: elapsed_ms(started) }
}

pub(super) fn begin_resp(tx_id: String, read_lsn: u64) -> BeginTxResponse {
    BeginTxResponse { tx_id, read_lsn, expires_in_secs: 30, node_role: NodeRole::Router }
}

pub(super) fn is_fused_eligible(m0: &GlobalTableMeta, ps: &[DistributedPlan], isolation: simpledb_common::IsolationLevel) -> bool {
    simpledb_common::IsolationPolicy::new(isolation).allows_single_ts_fusion()
        && !m0.schema.indexes.iter().any(|i| i.is_global)
        && !ps.is_empty()
        && ps.iter().all(|p| {
            matches!(
                p,
                DistributedPlan::DistributedDml { meta, pk_logical_key: Some(_), targets, .. }
                    if meta.schema.table_id == m0.schema.table_id && targets.len() == 1
            )
        })
}

pub(super) fn split_primary(ok: Vec<CommitPart>, pid: (&str, &str, &str)) -> (Option<CommitPart>, Vec<CommitPart>) {
    let (mut p, mut s) = (None, vec![]);
    for x in ok {
        if x.0 == pid.0 && x.1 == pid.1 && x.2 == pid.2 && p.is_none() {
            p = Some(x);
        } else {
            s.push(x);
        }
    }
    (p, s)
}

pub(super) fn raw_op(sts: u64, t: &[(u32, PercolatorMutation, u64)]) -> DistWriteOp {
    if t.iter().any(|(_, _, c)| *c > sts) {
        DistWriteOp::RawMutationsAt(t.iter().map(|(_, m, c)| (m.clone(), *c)).collect())
    } else {
        DistWriteOp::RawMutations(t.iter().map(|(_, m, _)| m.clone()).collect())
    }
}

pub struct DistributedRuntime {
    pub cfg: DistributedConfig,
    pub directory: Arc<RouterDirectory>,
    pub catalog: Arc<GlobalCatalogCache>,
    pub tso: RouterClock,
    pub rpc_client: reqwest::Client,
    pub grpc: Arc<crate::grpc_client::GrpcPool>,
    pub internal_token: Option<String>,
    pub sessions: DashMap<String, Arc<AsyncMutex<DistTxSession>>>,
    pub schema_lease: Arc<simpledb_catalog::SchemaLeaseTracker>,
    pub(crate) request_profiles: request_profile::RequestProfiles,
    pub auth_cache: crate::auth_cache::AuthDecisionCache,
    pub tenant_mem: Arc<simpledb_sql::qos::TenantMemRegistry>,
    pub(crate) replay_owners: DashMap<u16, String>,
    pub(crate) local_commit_replays: LocalReplayMap,
    active_ts_shards: Box<[ActiveTsShard]>,
    min_ts_publish_mu: parking_lot::Mutex<()>,
    hot_key_locks: HotKeyPool,
    detached_2pc: Arc<(AtomicUsize, Notify)>,
    pub(super) async_commit_sem: Arc<Semaphore>,
    gc_sp: AtomicU64,
    last_activity_ms: AtomicU64,
    cell_prev_safe_ts: DashMap<String, u64>,
    pub(super) stop_tx: watch::Sender<bool>,
    bg_handles: parking_lot::Mutex<Vec<tokio::task::JoinHandle<()>>>,
    pub tx_1pc_total: AtomicU64,
    pub(crate) direct_insert: bool,
    pub(crate) direct_inserts: AtomicU64,
    pub(crate) one_pc_rpc_us: AtomicU64,
    pub(crate) one_pc_advance_us: AtomicU64,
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
        tso: RouterClock,
        rpc_client: reqwest::Client,
        internal_token: Option<String>,
    ) -> Arc<Self> {
        Self::new_with_tls(cfg, directory, catalog, tso, rpc_client, None, internal_token)
    }

    pub fn new_with_tls(
        cfg: DistributedConfig,
        directory: Arc<RouterDirectory>,
        catalog: Arc<GlobalCatalogCache>,
        tso: RouterClock,
        rpc_client: reqwest::Client,
        client_tls: Option<simpledb_common::config::ClientTlsConfig>,
        internal_token: Option<String>,
    ) -> Arc<Self> {
        let (stop_tx, stop_rx) = watch::channel(false);
        let schema_lease = simpledb_catalog::SchemaLeaseTracker::new(
            uuid::Uuid::new_v4().to_string(),
            simpledb_catalog::DEFAULT_SCHEMA_LEASE_TTL,
        );
        let grpc = Arc::new(crate::grpc_client::GrpcPool::new(client_tls));
        let budget = directory.fused.get().map(|f| f.budget.clone());
        let rt = Arc::new(Self {
            cfg,
            directory,
            catalog,
            tso,
            rpc_client,
            grpc,
            internal_token,
            schema_lease,
            request_profiles: Default::default(),
            auth_cache: Default::default(),
            tenant_mem: simpledb_sql::qos::TenantMemRegistry::new_with_global_budget(budget),
            sessions: DashMap::new(),
            replay_owners: DashMap::new(),
            local_commit_replays: DashMap::new(),
            active_ts_shards: (0..ACTIVE_TS_SHARDS).map(|_| ActiveTsShard::new()).collect::<Vec<_>>().into_boxed_slice(),
            min_ts_publish_mu: parking_lot::Mutex::new(()),
            hot_key_locks: (0..HOT_KEY_STRIPES).map(|_| Arc::new(AsyncMutex::new(()))).collect(),
            detached_2pc: Arc::new((AtomicUsize::new(0), Notify::new())),
            async_commit_sem: Arc::new(Semaphore::new(4_096)),
            gc_sp: Default::default(),
            last_activity_ms: AtomicU64::new(now_unix_ms()),
            cell_prev_safe_ts: DashMap::new(),
            stop_tx,
            bg_handles: parking_lot::Mutex::new(Vec::new()),
            tx_1pc_total: Default::default(),
            direct_insert: !matches!(std::env::var("SIMPLEDB_DIRECT_INSERT").as_deref(), Ok("off" | "0")),
            direct_inserts: Default::default(),
            one_pc_rpc_us: Default::default(),
            one_pc_advance_us: Default::default(),
            tx_2pc_async_total: Default::default(),
            tx_2pc_classic_total: Default::default(),
            tx_retries_total: Default::default(),
            locks_resolved_total: Default::default(),
            partial_agg_total: Default::default(),
            splits_total: Default::default(),
        });
        let mut handles = vec![Self::spawn_recovery(Arc::downgrade(&rt), stop_rx.clone())];
        handles.extend(Self::spawn_bg(Arc::downgrade(&rt), stop_rx));
        *rt.bg_handles.lock() = handles;
        rt
    }

    pub fn shutdown(&self) {
        let _ = self.stop_tx.send(true);
        self.tso.shutdown();
        for h in self.bg_handles.lock().drain(..) {
            h.abort();
        }
    }

    pub(crate) fn touch_activity(&self) {
        self.last_activity_ms.store(now_unix_ms(), Ordering::Relaxed);
    }

    fn is_recently_active(&self) -> bool {
        now_unix_ms().saturating_sub(self.last_activity_ms.load(Ordering::Relaxed)) <= 2_000
    }

    /// Phase E3: Lock-free min active tx lookup across 64 cache-line-aligned shards.
    #[inline]
    pub fn min_active_tx_ts(&self) -> Option<u64> {
        let mut min_val = u64::MAX;
        for shard in &self.active_ts_shards {
            let v = shard.min_ts.load(Ordering::Acquire);
            if v < min_val {
                min_val = v;
            }
        }
        (min_val != u64::MAX).then_some(min_val)
    }

    pub(crate) fn build_query_qos(&self, slug: &str, auth_ctx: Option<&TenantContext>) -> simpledb_sql::QueryQos {
        let default_tc;
        let tc = match auth_ctx {
            Some(ctx) => ctx,
            None => {
                default_tc = TenantContext { tenant_slug: slug.into(), ..TenantContext::default_tenant() };
                &default_tc
            }
        };
        let timeout = Duration::from_millis(tc.quota.max_query_timeout_ms.max(1_000));
        let tmem = self.tenant_mem.counter_for(tc.tenant_id);
        simpledb_sql::QueryQos::new_with_global(tc, timeout, tmem, self.tenant_mem.global_budget())
    }

    #[inline]
    fn update_active_ts(&self, key: u64, next_ts: Option<u64>) {
        let shard = &self.active_ts_shards[active_ts_shard_idx(key)];
        let changed = {
            let mut g = shard.inner.lock();
            let (entries, counts) = &mut *g;
            let prev = match next_ts {
                Some(ts) => entries.insert(key, ts),
                None => entries.remove(&key),
            };
            if let Some(p) = prev && let Some(c) = counts.get_mut(&p) {
                if *c <= 1 { counts.remove(&p); } else { *c -= 1; }
            }
            if let Some(ts) = next_ts { *counts.entry(ts).or_insert(0) += 1; }
            let new_min = counts.keys().next().copied().unwrap_or(u64::MAX);
            shard.min_ts.swap(new_min, Ordering::AcqRel) != new_min
        };
        if changed { self.sync_min_active_tx_ts(); }
    }

    #[inline]
    pub fn register_active_ts(&self, key: u64, ts: u64) { self.update_active_ts(key, Some(ts)); }

    #[inline]
    pub fn unregister_active_ts(&self, key: u64) { self.update_active_ts(key, None); }

    pub(crate) fn sync_min_active_tx_ts(&self) {
        let _pub = self.min_ts_publish_mu.lock();
        let min_ts = self.min_active_tx_ts().unwrap_or(0);
        self.schema_lease.set_min_active_tx_ts(min_ts);
    }

    pub(super) fn pin_active_ts(&self, ts: u64) -> ActiveTsPin<'_> {
        let key = (1u64 << 62) | (ACTIVE_PIN_SEQ.fetch_add(1, Ordering::Relaxed) & ((1u64 << 62) - 1));
        self.register_active_ts(key, ts);
        ActiveTsPin(self, key)
    }

    pub(super) fn pin_detached_ts(self: &Arc<Self>, ts: u64) -> OwnedTsPin {
        let key = (1u64 << 63) | DETACHED_PIN_SEQ.fetch_add(1, Ordering::Relaxed);
        self.register_active_ts(key, ts);
        OwnedTsPin { rt: self.clone(), key }
    }

    pub(super) fn enter_detached_2pc(&self) -> Detached2pcGuard {
        self.detached_2pc.0.fetch_add(1, Ordering::AcqRel);
        Detached2pcGuard(self.detached_2pc.clone())
    }

    pub(crate) fn has_detached_2pc(&self) -> bool {
        self.detached_2pc.0.load(Ordering::Acquire) > 0
    }

    pub(crate) fn record_local_replay(&self, slug: &str, principal: &str, key: &str, gtx_id: String, cell_id: String, local_tx: String) {
        if self.local_commit_replays.len() >= 4096 {
            self.local_commit_replays.retain(|_, (_, _, _, t)| t.elapsed() < Duration::from_secs(300));
            if self.local_commit_replays.len() >= 4096 {
                self.local_commit_replays.clear();
            }
        }
        self.local_commit_replays.insert(
            (slug.to_ascii_lowercase(), principal.into(), key.into()),
            (gtx_id, cell_id, local_tx, Instant::now()),
        );
    }

    pub(crate) fn lookup_local_replay(&self, slug: &str, principal: &str, key: &str, gtx_id: &str) -> DbResult<Option<(String, String)>> {
        let k = (slug.to_ascii_lowercase(), principal.to_owned(), key.to_owned());
        let Some((g, u, l, t)) = self.local_commit_replays.get(&k).map(|e| e.value().clone()) else {
            return Ok(None);
        };
        if t.elapsed() < Duration::from_secs(300) {
            if g == gtx_id {
                Ok(Some((u, l)))
            } else {
                Err(conflict_err("Idempotency-Key reused for a different transaction"))
            }
        } else {
            self.local_commit_replays.remove(&k);
            Ok(None)
        }
    }

    pub fn collect_overlay(staged: &StagedMap, db: &str, tbl: &str, cid: &str) -> Vec<PercolatorMutation> {
        staged.overlay(db, tbl, cid)
    }

    pub fn all_cells(&self) -> Vec<Arc<CellPool>> {
        let mut out: Vec<_> = self.directory.cells.iter().map(|e| e.value().clone()).collect();
        if out.is_empty() {
            out.push(self.directory.default_cell.clone());
        }
        out.sort_by(|a, b| a.cell_id.cmp(&b.cell_id));
        out
    }

    pub fn cell_pool(&self, cid: &str) -> DbResult<Arc<CellPool>> {
        let def = &self.directory.default_cell;
        self.directory
            .cells
            .get(cid)
            .map(|c| c.value().clone())
            .or_else(|| (def.cell_id == cid).then(|| def.clone()))
            .ok_or_else(|| busy_err(format!("cell '{cid}' not registered")))
    }

    pub fn pick_read_url(&self, cid: &str, read_ts: u64, primary_only: bool) -> DbResult<(String, bool)> {
        let pref = if primary_only { ReadPreference::Primary } else { ReadPreference::ReplicaPrefer };
        self.pick_read_target(cid, read_ts, pref, primary_only).map(|(t, r)| (t.url.clone(), r))
    }

    pub(crate) fn pick_read_target(&self, cid: &str, read_ts: u64, pref: ReadPreference, force_primary: bool) -> DbResult<(Arc<NodeTarget>, bool)> {
        let cell = self.cell_pool(cid)?;
        let find_rep = || {
            cell.replica_snapshot()?
                .replicas
                .iter()
                .find(|r| {
                    r.healthy.load(Ordering::Acquire)
                        && !r.draining.load(Ordering::Acquire)
                        && r.safe_ts.load(Ordering::Acquire) >= read_ts
                })
                .cloned()
        };
        if pref == ReadPreference::Replica {
            return find_rep()
                .map(|r| (r, true))
                .ok_or_else(|| busy_err("no healthy replica available for read_preference=replica"));
        }
        if !force_primary && pref != ReadPreference::Primary && let Some(r) = find_rep() {
            return Ok((r, true));
        }
        Ok((cell.require_primary()?, false))
    }

    pub(super) fn can_async(&self, nkeys: usize, secs: &[(u32, Bytes)]) -> bool {
        if self.cfg.dr_strict {
            return false;
        }
        let sec_b: usize = secs.iter().map(|(_, k)| k.len() + 4).sum();
        self.cfg.async_commit
            && nkeys <= self.cfg.async_commit_max_keys
            && sec_b <= self.cfg.async_commit_max_secondary_bytes
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn mk_pw(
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

    fn spawn_bg(weak: Weak<Self>, stop_rx: watch::Receiver<bool>) -> Vec<tokio::task::JoinHandle<()>> {
        let mut handles = Vec::new();
        let secs = weak.upgrade().map_or(0, |rt| rt.cfg.rebalance_interval_secs);
        if secs > 0 {
            let w = weak.clone();
            handles.push(spawn_poller(stop_rx.clone(), Duration::from_secs(secs), true, move || {
                let w = w.clone();
                async move {
                    if let Some(rt) = w.upgrade() && rt.tso.should_broadcast_safe_ts() && let Err(e) = rt.rebalance(None, false).await {
                        tracing::warn!("automatic rebalance: {e}");
                    }
                }
            }));
        }
        let (split_bytes, split_iv) = weak
            .upgrade()
            .map_or((0, 30), |rt| (rt.cfg.auto_split_threshold_bytes, rt.cfg.auto_split_interval_secs.max(5)));
        if split_bytes > 0 {
            let w = weak.clone();
            let split_cfg = crate::generation::AutoSplitConfig { size_threshold_bytes: split_bytes, ..Default::default() };
            handles.push(spawn_poller(stop_rx.clone(), Duration::from_secs(split_iv), true, move || {
                let (w, cfg) = (w.clone(), split_cfg.clone());
                async move {
                    if let Some(rt) = w.upgrade() && rt.tso.should_broadcast_safe_ts() && let Err(e) = rt.check_and_run_auto_split(None, &cfg).await {
                        tracing::warn!("automatic zero-copy split: {e}");
                    }
                }
            }));
        }
        let w_gc = weak.clone();
        handles.push(spawn_poller(stop_rx.clone(), Duration::from_millis(7_500), true, move || {
            let w = w_gc.clone();
            async move { if let Some(rt) = w.upgrade() { rt.gc_tick().await; } }
        }));
        // R6-D3: Isolate idle session reaping + Control::Leave RPCs onto a dedicated poller
        // so slow/abandoned session cleanup never stalls the 15ms SafeTs & catalog loop.
        let w_reap = weak.clone();
        handles.push(spawn_poller(stop_rx.clone(), Duration::from_secs(5), true, move || {
            let w = w_reap.clone();
            async move { if let Some(rt) = w.upgrade() { rt.reap_sessions_tick().await; } }
        }));
        let active_iv = weak.upgrade().map_or(Duration::from_millis(50), |rt| {
            Duration::from_millis(rt.cfg.safe_ts_broadcast_interval_ms.clamp(10, 5_000))
        });
        let idle_iv = active_iv.max(Duration::from_millis(500));
        let tick_iv = active_iv.min(Duration::from_millis(50));
        let mut next_cat = Instant::now() + Duration::from_millis(250);
        let mut next_safe = Instant::now();
        handles.push(spawn_poller(stop_rx, tick_iv, false, move || {
            let now = Instant::now();
            let do_cat = now >= next_cat;
            if do_cat { next_cat = now + Duration::from_millis(250); }
            let do_safe = now >= next_safe;
            let w = weak.clone();
            if do_safe {
                let active = w.upgrade().is_some_and(|rt| rt.is_recently_active());
                next_safe = now + if active { active_iv } else { idle_iv };
            }
            async move { if let Some(rt) = w.upgrade() { rt.bg_tick(do_cat, do_safe).await; } }
        }));
        handles
    }

    pub(crate) async fn alloc_u64(&self) -> DbResult<u64> {
        Ok(self.tso.allocate().await?.as_u64())
    }

    pub async fn rpc_cell(&self, cid: &str, req: &DistRpcReq) -> DbResult<DistRpcResp> {
        self.rpc_cell_timeout(cid, req, Duration::from_secs(30)).await
    }

    pub(crate) async fn rpc_cell_timeout(&self, cid: &str, req: &DistRpcReq, timeout: Duration) -> DbResult<DistRpcResp> {
        let deadline = tokio::time::Instant::now() + timeout;
        let target = self.cell_pool(cid)?.primary_for_dispatch(deadline).await?;
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() { return Err(busy_err("RPC deadline elapsed before dispatch")); }
        self.rpc_url_timeout(&target.url, req, remaining).await
    }

    pub(super) async fn rpc_tmo(&self, cid: &str, req: &DistRpcReq, tmo: Option<Duration>) -> DbResult<DistRpcResp> {
        match tmo {
            Some(t) => self.rpc_cell_timeout(cid, req, t).await,
            None => self.rpc_cell(cid, req).await,
        }
    }

    pub async fn broadcast_rpc(&self, cells: &[String], req: &DistRpcReq) -> DbResult<Vec<DistRpcResp>> {
        try_join_all(cells.iter().map(|cid| async move { self.rpc_cell(cid, req).await })).await
    }

    pub async fn rpc_url(&self, base: &str, req: &DistRpcReq) -> DbResult<DistRpcResp> {
        self.rpc_url_timeout(base, req, Duration::from_secs(30)).await
    }

    pub(crate) async fn rpc_url_timeout(&self, base: &str, req: &DistRpcReq, timeout: Duration) -> DbResult<DistRpcResp> {
        let mut timer = self.directory.dispatch.start(crate::dispatch::classify(req), "grpc", base);
        let raw_req = Bytes::from(bincode::serialize(req).map_err(int_err)?);
        timer.encoded(raw_req.len());
        if raw_req.len() as u64 > simpledb_server::internal_dist::MAX_DIST_RPC_BYTES {
            return Err(DbError::QueryLimitExceeded(format!(
                "rpc {base} request exceeds {} bytes ({})",
                simpledb_server::internal_dist::MAX_DIST_RPC_BYTES,
                raw_req.len()
            )));
        }
        if !self.grpc.should_skip_origin(base)
            && let Some(resp) = self.grpc.try_unary_encoded(base, self.internal_token.as_deref(), raw_req.clone(), timeout, crate::control::decision_ts(req)).await?
        {
            return Ok(resp);
        }
        timer.path = "http";
        crate::control::send_bytes_with_timeout(&self.rpc_client, self.internal_token.as_deref(), base, raw_req, timeout, crate::control::decision_ts(req)).await
    }

    pub async fn authenticate_client(&self, slug: &str, bearer: Option<&str>) -> DbResult<TenantContext> {
        self.authenticate_client_cached(slug, bearer, false).await
    }

    pub(crate) async fn authenticate_client_cached(&self, slug: &str, bearer: Option<&str>, bypass_cache: bool) -> DbResult<TenantContext> {
        let cell = self.directory.resolve_cell(slug);
        if !bypass_cache && let Some(ctx) = self.auth_cache.get(slug, &cell.cell_id, bearer) {
            return Ok(ctx);
        }
        let url = cell.primary_for_dispatch(tokio::time::Instant::now() + Duration::from_millis(500)).await?.url.clone();
        match self.rpc_url(&url, &DistRpcReq::AuthenticateTenant(slug.into(), bearer.map(str::to_string))).await {
            Ok(DistRpcResp::Authenticated(ctx)) => {
                self.auth_cache.put(slug, &cell.cell_id, bearer, ctx.clone());
                Ok(ctx)
            }
            Ok(_) => Err(int_err("expected Authenticated from AuthenticateTenant")),
            Err(e) => {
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
                let n = self.detached_2pc.1.notified();
                tokio::pin!(n);
                n.as_mut().enable();
                if self.detached_2pc.0.load(Ordering::Acquire) == 0 {
                    break;
                }
                n.await;
            }
        })
        .await;
    }

    pub(crate) async fn acquire_hot_key_turn(&self, tenant_id: u64, table_id: u32, pk: Bytes) -> HotKeyGuard {
        let mut h = simpledb_common::fnv1a_64(&tenant_id.to_le_bytes());
        h ^= simpledb_common::fnv1a_64(&table_id.to_le_bytes()).wrapping_mul(0x9e3779b97f4a7c15);
        h ^= simpledb_common::fnv1a_64(&pk).wrapping_mul(0xbf58476d1ce4e5b9);
        let stripe = (h as usize) & (HOT_KEY_STRIPES - 1);
        self.hot_key_locks[stripe].clone().lock_owned().await
    }

    async fn gc_tick(&self) {
        if self.catalog.cached_version() == 0 || !self.tso.should_broadcast_safe_ts() { return; }
        let Ok(latest) = self.alloc_u64().await else { return };
        let min_act = self.min_active_tx_ts().unwrap_or(latest);
        let safe_ts = latest.min(min_act.saturating_sub(1));
        let min_grace_ms = if self.tso.bootstrap.etcd.is_some() { 10_000 } else { 1 };
        let grace_ms = self.cfg.pitr_retention_secs.saturating_mul(1000).max(min_grace_ms);
        let cand = safe_ts.saturating_sub(grace_ms.saturating_mul(1 << 18));
        let sp = async {
            // Cover the handoff from a live request to durable locks. A writer
            // may finish prewriting and release its lease during the scan.
            let limit = self.tso.bootstrap.number(Control::GcLimit(cand)).await?;
            // A Router can still be missing routes for newly published Cells.
            // Never advance past a lock on a Cell absent from a stale cache.
            self.catalog.refresh().await?;
            let lim = self.inspect_locks().await?.map_or(limit, |t| limit.min(t.saturating_sub(1)));
            self.tso.bootstrap.number(Control::Gc(lim)).await
        }
        .await
        .unwrap_or_else(|e| {
            tracing::warn!("global GC paused: {e}");
            0
        });
        if sp > 0 {
            self.gc_sp.fetch_max(sp, Ordering::Release);
        }
    }

    async fn push_safe_ts_replicas(self: &Arc<Self>, cell: &Arc<CellPool>, p_s: u64, p_v: u64, gc_sp: u64, force_replicas: bool) {
        let Some(topo) = cell.replica_snapshot() else { return; };
        let tmo = Duration::from_millis(500);
        let prev = self.cell_prev_safe_ts.insert(cell.cell_id.clone(), p_s).unwrap_or(0);
        // Primary pushes `(p_s, p_v, gc_sp)` directly over gRPC/SSE to connected Replicas;
        // only send direct RPCs to Replicas that are cold, lagging behind the prior push,
        // or explicitly requested by an on-demand read.
        let reps = topo.replicas.iter().filter(|r| {
            if !r.healthy.load(Ordering::Acquire) { return false; }
            if force_replicas { return true; }
            let cur = r.safe_ts.load(Ordering::Acquire);
            cur == 0 || (prev > 0 && cur < prev)
        });
        join_all(reps.map(|rep| {
            let (rt, rep) = (self.clone(), rep.clone());
            async move {
                if let Ok(DistRpcResp::Ok(lsn, _)) = rt.rpc_url_timeout(&rep.url, &DistRpcReq::SafeTs(p_s, gc_sp, p_v), tmo).await {
                    rep.observe_safe_ts(lsn);
                }
            }
        }))
        .await;
    }

    async fn push_safe_ts_cell(self: &Arc<Self>, cell: &Arc<CellPool>, safe_ts: u64, gc_sp: u64, force_replicas: bool) {
        let Ok(primary) = cell.require_primary() else { return; };
        if !primary.healthy.load(Ordering::Acquire) { return; }
        let tmo = Duration::from_millis(500);
        let Ok(DistRpcResp::Ok(p_s, p_v)) = self.rpc_url_timeout(&primary.url, &DistRpcReq::SafeTs(safe_ts, gc_sp, 0), tmo).await else {
            return;
        };
        self.push_safe_ts_replicas(cell, p_s, p_v, gc_sp, force_replicas).await;
    }

    pub(crate) async fn refresh_safe_ts_for_cells(self: &Arc<Self>, cids: &[String]) {
        if cids.is_empty() || self.catalog.cached_version() == 0 { return; }
        let Ok(latest) = self.alloc_u64().await else { return };
        let min_act = self.min_active_tx_ts().unwrap_or(latest);
        let (safe_ts, gc_sp) = (latest.min(min_act.saturating_sub(1)), self.gc_sp.load(Ordering::Acquire));
        let cells: Vec<_> = cids.iter().filter_map(|cid| self.cell_pool(cid).ok()).collect();
        join_all(cells.iter().map(|c| self.push_safe_ts_cell(c, safe_ts, gc_sp, true))).await;
    }

    async fn bg_tick(self: &Arc<Self>, do_cat: bool, do_safe: bool) {
        if self.tso.bootstrap.etcd.is_none() && do_cat {
            let _ = self.catalog.refresh().await;
        }
        self.sync_min_active_tx_ts();
        if !do_safe || self.catalog.cached_version() == 0 || !self.tso.should_broadcast_safe_ts() {
            return;
        }
        let Ok(latest) = self.alloc_u64().await else { return };
        let min_act = self.min_active_tx_ts().unwrap_or(latest);
        let (safe_ts, gc_sp) = (latest.min(min_act.saturating_sub(1)), self.gc_sp.load(Ordering::Acquire));
        // Coalesce `SafeTs` pushes for Multi-LS Primaries sharing the same DataNode origin into
        // 1 HTTP batch call per DataNode, eliminating O(LS) fanout at 200-node / 2k-LS scale.
        let mut by_origin: BTreeMap<String, Vec<(String, Arc<CellPool>)>> = BTreeMap::new();
        let mut single_cells: Vec<Arc<CellPool>> = Vec::new();
        for cell in self.all_cells() {
            let Ok(primary) = cell.require_primary() else { continue; };
            if !primary.healthy.load(Ordering::Acquire) { continue; }
            let ep = simpledb_proto::LsEndpoint::parse(&primary.url);
            if let Some(ls_id) = ep.ls_id {
                by_origin.entry(ep.origin).or_default().push((ls_id, cell));
            } else {
                single_cells.push(cell);
            }
        }
        let mut batched_origins = Vec::new();
        for (origin, items) in by_origin {
            if items.len() >= 2 { batched_origins.push((origin, items)); }
            else { single_cells.extend(items.into_iter().map(|(_, c)| c)); }
        }
        let batch_futs = batched_origins.into_iter().map(|(origin, items)| {
            let rt = self.clone();
            async move {
                let entries: Vec<_> = items.iter().map(|(ls_id, _)| serde_json::json!({
                    "ls_id": ls_id, "safe_ts": safe_ts, "gc_sp": gc_sp, "req_lsn": 0u64,
                })).collect();
                let mut req = rt.directory.client.post(format!("{origin}/v1/datanode/safe_ts_batch"))
                    .timeout(Duration::from_millis(500))
                    .json(&serde_json::json!({ "entries": entries }));
                if let Some(ref tok) = rt.internal_token { req = req.bearer_auth(tok); }
                if let Ok(resp) = req.send().await && resp.status().is_success()
                    && let Ok(val) = resp.json::<serde_json::Value>().await
                    && let Some(map) = val.get("results").and_then(|r| r.as_object())
                {
                    join_all(items.into_iter().map(|(ls_id, cell)| {
                        let rt = rt.clone();
                        let pair = map.get(&ls_id).and_then(|v| v.as_array())
                            .and_then(|a| Some((a.first()?.as_u64()?, a.get(1)?.as_u64()?)));
                        async move {
                            if let Some((p_s, p_v)) = pair {
                                rt.push_safe_ts_replicas(&cell, p_s, p_v, gc_sp, false).await;
                            }
                        }
                    })).await;
                    return;
                }
                join_all(items.into_iter().map(|(_, cell)| {
                    let rt = rt.clone();
                    async move { rt.push_safe_ts_cell(&cell, safe_ts, gc_sp, false).await; }
                })).await;
            }
        });
        let single_futs = single_cells.into_iter().map(|cell| {
            let rt = self.clone();
            async move { rt.push_safe_ts_cell(&cell, safe_ts, gc_sp, false).await; }
        });
        futures::future::join(join_all(batch_futs), join_all(single_futs)).await;
    }
}
