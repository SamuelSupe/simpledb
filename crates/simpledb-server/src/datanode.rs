//! Phase 2.1: Single-process Multi-LS `DataNode` with cgroup-aware `GlobalMemoryArbiter`,
//! shared `TieredCache` (L1 + NVMe Segmented Slab L2), and multi-LS HTTP/gRPC port multiplexing.
use crate::dump::spawn_dump_session_reaper;
use crate::grpc::build_cell_grpc_router;
use crate::ha::{ORPHAN_PINS, abort_primary, claim_startup_primary_with_hooks, spawn_primary_lease_loop, spawn_standby_failover_loop};
use crate::oidc::OidcVerifier;
use crate::otel::OtelTracer;
use crate::server::{AppState, ServerOptions, build_node_runtime_with_resources, build_router, make_app_state};
use crate::sse::{spawn_ha_hybrid_follower_with_tls, spawn_hybrid_follower_with_tls};
use crate::tls::{build_http_client, build_tls_acceptor, serve_axum_and_grpc_with_optional_tls, wait_shutdown};
use crate::{int_err, match_secret, sem_err};
use axum::Router;
use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, Request, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use dashmap::DashMap;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use serde_json::json;
use simpledb_common::cluster::{ManagedClusterSpec, ManagedWalMode, derive_ls_url};
use simpledb_common::config::{AuthConfig, ClientTlsConfig, CoordinatorConfig, EtcdConfig, EtcdCoordMode, HaConfig, ObjectStoreConfig, StorageConfig, TxnConfig, WalVoters};
use simpledb_common::{DbError, DbResult, NodeRole};
use simpledb_storage::cache::{CacheMetricsSnapshot, TieredCache};
use simpledb_storage::{InMemorySstRefTracker, ObjectStoreSstRefTracker, PrimaryStorage, ReplicaStorage, SstRefTracker, StorageEngine, StorageRuntimeHooks};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::sync::{Mutex as AsyncMutex, watch};
use tokio::task::JoinHandle;
use tower::ServiceExt;

pub const HDR_LS_ID: &str = "x-db-ls-id";
pub use simpledb_common::{GlobalMemoryBudget as GlobalMemoryArbiter, MemoryArbiterSnapshot};
#[derive(Debug, Clone)]
pub struct LsMountConfig {
    pub ls_id: String, pub role: NodeRole, pub storage: StorageConfig, pub primary_url: Option<String>, pub txn: TxnConfig, pub opts: ServerOptions,
}

fn validate_ls_id(ls_id: &str) -> DbResult<()> {
    if ls_id.is_empty()
        || ls_id.len() > 64
        || !ls_id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err(sem_err(format!("invalid ls_id '{ls_id}': must be 1..=64 ASCII [A-Za-z0-9_-]")));
    }
    Ok(())
}

pub struct LogStreamHost {
    pub ls_id: String, pub state: AppState, pub http_router: Router, pub grpc_router: Router, sst_refs: Arc<InMemorySstRefTracker>,
    mem_arbiter: Arc<GlobalMemoryArbiter>, bg_runtime: tokio::runtime::Handle, storage_root_key: Option<String>,
    ha_enabled: bool,
    shutdown_tx: watch::Sender<bool>, lease_shutdown_tx: watch::Sender<bool>,
    reaper_handle: AsyncMutex<Option<JoinHandle<()>>>,
    bg_handles: AsyncMutex<Vec<JoinHandle<()>>>,
    auto_promote_active: std::sync::atomic::AtomicBool,
    follower_stop_tx: watch::Sender<bool>,
}

pub(crate) fn build_sst_ref_tracker(cfg: &StorageConfig, primary: &PrimaryStorage, mem_refs: Option<&Arc<InMemorySstRefTracker>>) -> Option<Arc<dyn SstRefTracker>> {
    if matches!(cfg.object_store, ObjectStoreConfig::Memory) {
        mem_refs.cloned().map(|t| t as Arc<dyn SstRefTracker>)
    } else {
        Some(ObjectStoreSstRefTracker::new(primary.object_store_client()))
    }
}

impl LogStreamHost {
    pub fn role(&self) -> NodeRole { self.state.role() }
    pub fn visible_lsn(&self) -> u64 { self.state.sql().storage().visible_lsn() }
    pub fn writer_epoch(&self) -> u64 { self.state.sql().storage().writer_epoch() }
    async fn stop_lease_loop(&self) {
        let _ = self.lease_shutdown_tx.send(true);
        if let Some(mut lh) = self.state.ha_lease_handle.lock().await.take()
            && tokio::time::timeout(Duration::from_secs(2), &mut lh).await.is_err()
        { lh.abort(); }
    }
    pub async fn promote_in_place(&self, term: u64, lease_id: Option<i64>) -> DbResult<Duration> {
        let t0 = Instant::now(); let _hg = self.state.ha_lifecycle_lock.lock().await;
        let cur = self.state.current_runtime(); if cur.role == NodeRole::Primary && !self.state.is_primary_fenced(&cur) { return Ok(t0.elapsed()); }
        let Some(rep) = cur.replica_storage.clone() else { return Err(sem_err(format!("LS '{}' has no warm replica runtime", self.ls_id))); };
        let hooks = StorageRuntimeHooks { shared_cache: Some(rep.tiered_cache()), mem_budget: Some(self.mem_arbiter.clone()), bg_runtime: Some(self.bg_runtime.clone()) };
        let primary = rep.promote_in_place_with_hooks(self.state.storage_cfg.clone(), term, lease_id, hooks).await?;
        if let Some(tracker) = build_sst_ref_tracker(&self.state.storage_cfg, &primary, Some(&self.sst_refs)) {
            primary.set_sst_ref_tracker(self.ls_id.clone(), tracker);
        }
        let _ = primary.clear_orphan_pins(ORPHAN_PINS).await;
        let new_rt = build_node_runtime_with_resources(self.ls_id.clone(), NodeRole::Primary, primary.clone(), Some(primary), None, &self.state.storage_cfg, self.state.txn_cfg.clone(), Some(self.mem_arbiter.clone()), self.state.shared_sql_plans.clone()).await?;
        self.state.swap_runtime(new_rt); rep.stop_background_sync(); for h in self.bg_handles.lock().await.drain(..) { h.abort(); }
        self.state.ha_term.store(term, Ordering::Release); self.state.ha_demoted.store(false, Ordering::Release); Ok(t0.elapsed())
    }
    /// M2.1: Promote an already-mounted non-voting Learner Replica into an auto-promoting Hot
    /// Standby in place, preserving warm L1/L2 cache without unmounting.
    pub async fn enable_auto_promote(&self, ha: HaConfig, adv: String) -> bool {
        if self.auto_promote_active.swap(true, Ordering::AcqRel) {
            return false;
        }
        let ftx = self.follower_stop_tx.clone();
        let h = spawn_standby_failover_loop(self.state.clone(), ha, adv, ftx, self.state.shutdown_rx.clone());
        self.bg_handles.lock().await.push(h);
        true
    }
    /// M2.2: Controlled zero-data-loss handoff:
    /// 1) Freeze incoming writes (`ha_demoted = true`)
    /// 2) Drain queued WAL commits to capture exact `final_lsn = durable_lsn()`
    /// 3) Wait up to `max_wait_ms` for `target_url` to report `visible_lsn >= final_lsn`
    ///    (on timeout, cleanly abort by clearing `ha_demoted = false` with zero downtime)
    /// 4) Demote in-place preserving warm L1/L2 cache and revoke HA lease so target claims cleanly.
    pub async fn controlled_handoff(&self, target_url: &str, max_wait_ms: u64) -> DbResult<u64> {
        let _hg = self.state.ha_lifecycle_lock.lock().await;
        let cur = self.state.current_runtime();
        let Some(primary) = cur.primary_storage.clone() else {
            return Err(sem_err(format!("LS '{}' is not currently primary on this DataNode", self.ls_id)));
        };
        if self.state.is_primary_fenced(&cur) {
            return Err(DbError::WriterFenced);
        }
        self.state.ha_demoted.store(true, Ordering::Release);
        let drain_res = tokio::time::timeout(Duration::from_secs(3), primary.drain_commit_queue()).await;
        if drain_res.is_err() {
            self.state.ha_demoted.store(false, Ordering::Release);
            return Err(DbError::ServerBusy(format!("LS '{}' handoff drain timed out", self.ls_id)));
        }
        let final_lsn = primary.durable_lsn();
        let cli = build_http_client(self.state.client_tls.as_ref(), 4, 2)?;
        let probe_url = format!("{}/v1/health", target_url.trim_end_matches('/'));
        let deadline = Instant::now() + Duration::from_millis(max_wait_ms.clamp(200, 15_000));
        let mut caught_up = false;
        while Instant::now() < deadline {
            if let Ok(resp) = cli.get(&probe_url).timeout(Duration::from_millis(400)).send().await
                && resp.status().is_success()
                && let Ok(v) = resp.json::<serde_json::Value>().await
                && v.get("visible_lsn").and_then(|x| x.as_u64()).is_some_and(|l| l >= final_lsn)
            {
                caught_up = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        if !caught_up {
            self.state.ha_demoted.store(false, Ordering::Release);
            return Err(DbError::ServerBusy(format!(
                "handoff target '{target_url}' did not reach final_lsn={final_lsn} within {max_wait_ms}ms; handoff aborted cleanly"
            )));
        }
        self.state.dump_sessions.close_all_sessions(&cur).await;
        cur.control.shutdown();
        let hooks = StorageRuntimeHooks { shared_cache: Some(primary.tiered_cache()), mem_budget: Some(self.mem_arbiter.clone()), bg_runtime: Some(self.bg_runtime.clone()) };
        let replica = primary.demote_to_replica_with_hooks(hooks).await?;
        self.stop_lease_loop().await;
        let new_rt = build_node_runtime_with_resources(self.ls_id.clone(), NodeRole::Replica, replica.clone(), None, Some(replica.clone()), &self.state.storage_cfg, self.state.txn_cfg.clone(), Some(self.mem_arbiter.clone()), self.state.shared_sql_plans.clone()).await?;
        self.state.swap_runtime(new_rt);
        self.state.ha_demoted.store(false, Ordering::Release);
        self.bg_handles.lock().await.push(spawn_hybrid_follower_with_tls(
            target_url.trim_end_matches('/').to_owned(), replica, cli, self.state.client_tls.clone(),
            self.state.auth_cfg.admin_token.clone(), self.state.shutdown_rx.clone(),
        ));
        Ok(final_lsn)
    }
    pub async fn demote_to_replica(&self, follow_primary_url: Option<String>) -> DbResult<()> {
        let _hg = self.state.ha_lifecycle_lock.lock().await; let cur = self.state.current_runtime();
        let Some(primary) = cur.primary_storage.clone() else { return Ok(()); };
        // R2.2: Reject new writes FIRST via `ha_demoted`, drain queued Async WAL commits while
        // the HA lease is still held, and revoke the lease only AFTER draining completes.
        self.state.ha_demoted.store(true, Ordering::Release);
        self.state.dump_sessions.close_all_sessions(&cur).await;
        cur.control.shutdown();
        let hooks = StorageRuntimeHooks { shared_cache: Some(primary.tiered_cache()), mem_budget: Some(self.mem_arbiter.clone()), bg_runtime: Some(self.bg_runtime.clone()) };
        let replica = primary.demote_to_replica_with_hooks(hooks).await?;
        self.stop_lease_loop().await;
        let new_rt = build_node_runtime_with_resources(self.ls_id.clone(), NodeRole::Replica, replica.clone(), None, Some(replica.clone()), &self.state.storage_cfg, self.state.txn_cfg.clone(), Some(self.mem_arbiter.clone()), self.state.shared_sql_plans.clone()).await?;
        self.state.swap_runtime(new_rt); self.state.ha_demoted.store(false, Ordering::Release);
        if let Some(purl) = follow_primary_url && let Ok(cli) = build_http_client(self.state.client_tls.as_ref(), 4, 3) {
            self.bg_handles.lock().await.push(spawn_hybrid_follower_with_tls(purl, replica, cli, self.state.client_tls.clone(), self.state.auth_cfg.admin_token.clone(), self.state.shutdown_rx.clone()));
        }
        Ok(())
    }
    pub async fn shutdown(&self) {
        self.state.ha_demoted.store(true, Ordering::Release);
        let _ = self.shutdown_tx.send(true);
        let _hg = tokio::time::timeout(Duration::from_secs(5), self.state.ha_lifecycle_lock.lock()).await;
        self.state.ha_demoted.store(true, Ordering::Release);
        let rt = self.state.current_runtime();
        self.state.dump_sessions.close_all_sessions(&rt).await;
        self.state.drain_detached_ops(Duration::from_secs(2)).await;
        rt.control.clear_idle_barrier(&rt).await;
        rt.control.shutdown();
        // R2.2: Give queued Async WAL batches + flush a realistic drain window (10s) before
        // revoking the HA lease so graceful shutdown never silently drops queued Async commits.
        if let Some(p) = &rt.primary_storage { let _ = tokio::time::timeout(Duration::from_secs(10), p.graceful_shutdown()).await; }
        if let Some(r) = &rt.replica_storage { r.stop_background_sync(); }
        self.stop_lease_loop().await;
        if let Some(rh) = self.reaper_handle.lock().await.take() { rh.abort(); }
        for h in self.bg_handles.lock().await.drain(..) { h.abort(); }
    }
}

pub struct DataNodeState {
    pub node_id: String, pub managed_cluster: Option<String>, pub shards: DashMap<String, Arc<LogStreamHost>>, pub failed_mounts: DashMap<String, String>, pub default_ls: RwLock<Option<String>>,
    pub shared_cache: TieredCache, pub shared_sql_plans: simpledb_sql::engine::SharedPlanCache,
    pub sst_refs: Arc<InMemorySstRefTracker>, pub mem_arbiter: Arc<GlobalMemoryArbiter>,
    pub fg_runtime: tokio::runtime::Handle, pub bg_runtime: tokio::runtime::Handle,
    pub auth_cfg: AuthConfig, pub base_txn_cfg: TxnConfig, mount_lock: AsyncMutex<()>,
}
#[derive(Debug, Clone, Serialize)]
pub struct LsStatusInfo { pub ls_id: String, pub role: String, pub visible_lsn: u64, pub writer_epoch: u64, pub ha_term: u64, pub write_ready: bool }
#[derive(Debug, Clone, Serialize)]
pub struct DataNodeStatus {
    pub node_id: String, #[serde(skip_serializing_if = "Option::is_none")] pub managed_cluster: Option<String>,
    pub shard_count: usize, pub default_ls: Option<String>,
    pub memory: MemoryArbiterSnapshot, pub shared_cache: CacheMetricsSnapshot, pub shared_cache_l2_resident_bytes: u64,
    pub shards: Vec<LsStatusInfo>, #[serde(skip_serializing_if = "std::collections::BTreeMap::is_empty")] pub failed_mounts: std::collections::BTreeMap<String, String>,
}

impl DataNodeState {
    fn find_primary_root_owner(&self, exclude_ls: Option<&str>, rk: &str) -> Option<String> {
        self.shards.iter().find(|e| {
            exclude_ls != Some(e.key().as_str()) && e.value().role() == NodeRole::Primary
                && e.value().storage_root_key.as_deref() == Some(rk)
        }).map(|e| e.key().clone())
    }
    pub async fn mount_ls(self: &Arc<Self>, mut cfg: LsMountConfig, advertise_url: &str) -> DbResult<Arc<LogStreamHost>> {
        validate_ls_id(&cfg.ls_id)?;
        // Step 1b: Bound per-LS WAL ring buffer inside the DataNode memory budget so 32-64 mounted
        // LogStreams do not accumulate 2-4 GiB of off-budget ring buffers (default 64 MiB/LS).
        let max_ls_ring = (self.mem_arbiter.snapshot().total_budget_bytes / 64).clamp(1 << 20, 8 << 20) as usize;
        if cfg.storage.wal_ring_buffer_bytes > max_ls_ring {
            cfg.storage.wal_ring_buffer_bytes = max_ls_ring;
        }
        let _mg = self.mount_lock.lock().await;
        if self.shards.contains_key(&cfg.ls_id) { return Err(sem_err(format!("LS '{}' is already mounted on DataNode '{}'", cfg.ls_id, self.node_id))); }
        let root_key = cfg.storage.object_store.canonical_root_key();
        if cfg.role == NodeRole::Primary && let Some(ref rk) = root_key && let Some(owner) = self.find_primary_root_owner(None, rk) {
            return Err(sem_err(format!("LS '{}' cannot mount as Primary on storage root '{}' already owned by Primary LS '{owner}'", cfg.ls_id, rk)));
        }
        let ((shutdown_tx, shutdown_rx), (lease_shutdown_tx, lease_shutdown_rx)) = (watch::channel(false), watch::channel(false));
        let (mut bg, mut follower_stop_tx) = (Vec::new(), None);
        type OpenedLs = (Arc<dyn StorageEngine>, Option<Arc<PrimaryStorage>>, Option<Arc<ReplicaStorage>>);
        let hooks = StorageRuntimeHooks {
            shared_cache: Some(self.shared_cache.clone()),
            mem_budget: Some(self.mem_arbiter.clone()),
            bg_runtime: Some(self.bg_runtime.clone()),
        };
        let mut pre_ha = None;
        let (engine, primary, replica): OpenedLs = match cfg.role {
            NodeRole::Primary => {
                let p = if let Some(ref ha) = cfg.opts.ha && ha.enabled {
                    let adv = ha.advertise_url.clone().unwrap_or_else(|| format!("{advertise_url}/ls/{}", cfg.ls_id));
                    let (p, l, c) = claim_startup_primary_with_hooks(&cfg.storage, ha, &adv, cfg.opts.client_tls.as_ref(), hooks.clone()).await?;
                    pre_ha = Some((l, c, ha.clone(), adv));
                    p
                } else {
                    PrimaryStorage::open_with_hooks(cfg.storage.clone(), 0, None, hooks.clone()).await?
                };
                if let Some(tracker) = build_sst_ref_tracker(&cfg.storage, &p, Some(&self.sst_refs)) {
                    p.set_sst_ref_tracker(cfg.ls_id.clone(), tracker);
                }
                let _ = p.clear_orphan_pins(ORPHAN_PINS).await;
                (p.clone(), Some(p), None)
            }
            NodeRole::Replica | NodeRole::Router => {
                let rep = ReplicaStorage::open_with_hooks(cfg.storage.clone(), hooks.clone()).await?;
                let (f_tx, f_rx) = watch::channel(false); follower_stop_tx = Some(f_tx.clone()); let mut s_rx = shutdown_rx.clone();
                bg.push(self.bg_runtime.spawn(async move { wait_shutdown(&mut s_rx).await; let _ = f_tx.send(true); }));
                if let Some(ref ha) = cfg.opts.ha && ha.enabled {
                    let cli = build_http_client(cfg.opts.client_tls.as_ref(), 4, 3)?;
                    let adv = ha.advertise_url.clone().unwrap_or_else(|| format!("{advertise_url}/ls/{}", cfg.ls_id));
                    bg.push(spawn_ha_hybrid_follower_with_tls(cfg.primary_url.clone(), adv, cfg.storage.clone(), rep.clone(), cli, cfg.opts.client_tls.clone(), self.auth_cfg.admin_token.clone(), f_rx));
                } else if let Some(purl) = cfg.primary_url.clone() {
                    let cli = build_http_client(cfg.opts.client_tls.as_ref(), 4, 3)?;
                    bg.push(spawn_hybrid_follower_with_tls(purl, rep.clone(), cli, cfg.opts.client_tls.clone(), self.auth_cfg.admin_token.clone(), f_rx));
                }
                (rep.clone(), None, Some(rep))
            }
        };
        let ha_enabled = cfg.opts.ha.as_ref().is_some_and(|h| h.enabled);
        let init_res: DbResult<_> = async {
            let rt = build_node_runtime_with_resources(cfg.ls_id.clone(), cfg.role, engine, primary.clone(), replica.clone(), &cfg.storage, cfg.txn.clone(), Some(self.mem_arbiter.clone()), Some(self.shared_sql_plans.clone())).await?;
            let obs = build_http_client(cfg.opts.client_tls.as_ref(), 4, 5)?;
            Ok((rt, obs))
        }.await;
        let (rt, obs) = match init_res {
            Ok(pair) => pair,
            Err(e) => {
                if let (Some(p), Some((l, c, _, _))) = (&primary, &pre_ha) { abort_primary(p, c, l).await; }
                else if let Some(p) = &primary { let _ = tokio::time::timeout(Duration::from_secs(2), p.graceful_shutdown()).await; }
                if let Some(r) = &replica { r.stop_background_sync(); }
                return Err(e);
            }
        };
        let oidc = cfg.opts.oidc.filter(|c| c.enabled).map(|c| OidcVerifier::new(c, obs.clone()));
        let init_term = pre_ha.as_ref().map_or(0, |(l, _, _, _)| l.record.term);
        let mut state = make_app_state(
            cfg.ls_id.clone(), rt, cfg.storage.clone(), cfg.opts.client_tls.clone(), self.auth_cfg.clone(), oidc, cfg.txn.clone(), cfg.role,
            cfg.opts.diagnostics.clone(), None, OtelTracer::disabled(format!("simpledb-datanode-{}", cfg.ls_id)), init_term, shutdown_rx.clone(), lease_shutdown_rx.clone(),
        );
        state.runtime_hooks = hooks;
        state.sst_refs = Some(self.sst_refs.clone());
        state.shared_sql_plans = Some(self.shared_sql_plans.clone());
        let reaper_handle = AsyncMutex::new(Some(spawn_dump_session_reaper(state.clone(), shutdown_rx.clone())));
        let ftx_stored = follower_stop_tx.unwrap_or_else(|| watch::channel(false).0);
        let mut auto_promote_active = false;
        if let Some((l, c, ha, adv)) = pre_ha {
            *state.ha_lease_handle.lock().await = Some(spawn_primary_lease_loop(state.clone(), ha, adv, l, c, lease_shutdown_rx));
        } else if let Some(ha) = cfg.opts.ha && ha.enabled && cfg.role != NodeRole::Primary && ha.auto_promote {
            let adv = ha.advertise_url.clone().unwrap_or_else(|| format!("{advertise_url}/ls/{}", cfg.ls_id));
            auto_promote_active = true;
            bg.push(spawn_standby_failover_loop(state.clone(), ha, adv, ftx_stored.clone(), shutdown_rx));
        }
        let host = Arc::new(LogStreamHost {
            ls_id: cfg.ls_id.clone(), http_router: build_router(state.clone()), grpc_router: build_cell_grpc_router(Arc::new(state.clone())),
            state, sst_refs: self.sst_refs.clone(), mem_arbiter: self.mem_arbiter.clone(), bg_runtime: self.bg_runtime.clone(),
            storage_root_key: root_key, ha_enabled, shutdown_tx, lease_shutdown_tx, reaper_handle, bg_handles: AsyncMutex::new(bg),
            auto_promote_active: std::sync::atomic::AtomicBool::new(auto_promote_active), follower_stop_tx: ftx_stored,
        }); self.shards.insert(cfg.ls_id.clone(), host.clone()); let mut def = self.default_ls.write(); if def.is_none() { *def = Some(cfg.ls_id); }
        Ok(host)
    }
    pub async fn unmount_ls(&self, ls_id: &str) -> bool {
        // Phase F3b: Serialize with `mount_lock` across `host.shutdown().await` so a concurrent
        // `mount_ls` / `handle_dn_promote` cannot open a second Primary on the same storage root.
        let _mg = self.mount_lock.lock().await;
        let Some((_, host)) = self.shards.remove(ls_id) else { return false; };
        host.shutdown().await;
        let mut def = self.default_ls.write(); if def.as_deref() == Some(ls_id) { *def = self.shards.iter().next().map(|e| e.key().clone()); }
        true
    }
    pub fn resolve_ls(&self, explicit: Option<&str>) -> Option<Arc<LogStreamHost>> {
        if let Some(id) = explicit { return self.shards.get(id).map(|e| e.value().clone()); }
        let def = self.default_ls.read().clone()?; self.shards.get(&def).map(|e| e.value().clone())
    }
    pub fn status(&self) -> DataNodeStatus {
        let mut shards: Vec<LsStatusInfo> = self.shards.iter().map(|e| {
            let h = e.value();
            let rt = h.state.current_runtime();
            let write_ready = rt.role == NodeRole::Primary && !h.state.is_primary_fenced(&rt);
            LsStatusInfo { ls_id: h.ls_id.clone(), role: h.role().to_string(), visible_lsn: h.visible_lsn(), writer_epoch: h.writer_epoch(), ha_term: h.state.ha_term.load(Ordering::Acquire), write_ready }
        }).collect(); shards.sort_by(|a, b| a.ls_id.cmp(&b.ls_id));
        let failed_mounts: std::collections::BTreeMap<String, String> = self.failed_mounts.iter().map(|e| (e.key().clone(), e.value().clone())).collect();
        DataNodeStatus {
            node_id: self.node_id.clone(), managed_cluster: self.managed_cluster.clone(), shard_count: shards.len(), default_ls: self.default_ls.read().clone(),
            memory: self.mem_arbiter.snapshot(), shared_cache: self.shared_cache.metrics(),
            shared_cache_l2_resident_bytes: self.shared_cache.l2_resident_bytes(), shards, failed_mounts,
        }
    }
}
#[derive(Debug, Clone)]
pub struct DataNodeOptions {
    pub node_id: String, pub managed_cluster: Option<String>, pub memory_limit_bytes: Option<u64>, pub cache_dir: Option<String>, pub l2_cache_bytes: u64,
    pub auth_cfg: AuthConfig, pub base_txn_cfg: TxnConfig,
    pub tls: Option<simpledb_common::config::TlsConfig>, pub bg_runtime: Option<tokio::runtime::Handle>,
}
impl Default for DataNodeOptions {
    fn default() -> Self {
        Self { node_id: simpledb_common::short_id("dn-", 8), managed_cluster: None, memory_limit_bytes: None, cache_dir: None, l2_cache_bytes: 0, auth_cfg: AuthConfig::default(), base_txn_cfg: TxnConfig::default(), tls: None, bg_runtime: None }
    }
}

/// M1.3 + M2.1: Build a single managed Replica HA mount config (either auto-promoting Standby
/// or non-voting Learner when `auto_promote == false`).
#[allow(clippy::too_many_arguments)]
pub fn build_single_managed_mount(
    spec: &ManagedClusterSpec,
    ls_id: &str,
    node_id: &str,
    auto_promote: bool,
    base_etcd: &EtcdConfig,
    voter_tls: Option<ClientTlsConfig>,
    base_txn: TxnConfig,
    base_opts: ServerOptions,
) -> DbResult<LsMountConfig> {
    let node = spec.node(node_id).ok_or_else(|| sem_err(format!("node_id '{node_id}' is not declared in cluster '{}'", spec.cluster_id)))?;
    let stream = spec.streams.iter().find(|s| s.id == ls_id).ok_or_else(|| sem_err(format!("stream '{ls_id}' is not declared in cluster '{}'", spec.cluster_id)))?;
    let base_obj = ObjectStoreConfig::from_uri(&spec.storage_root).map_err(sem_err)?;
    let obj = base_obj.with_sub_prefix(&stream.id);
    if let ObjectStoreConfig::LocalFs { ref root } = obj {
        std::fs::create_dir_all(root).map_err(|e| int_err(format!("create local root '{root}': {e}")))?;
    }
    let (replicated_wal, wal_voters) = match spec.wal_durability.mode {
        ManagedWalMode::EtcdPending => (true, None),
        ManagedWalMode::S3Sync => (false, None),
        ManagedWalMode::VoterPool => {
            let vp = spec.wal_durability.voter_pool.as_ref().ok_or_else(|| sem_err("missing voter_pool in spec"))?;
            let tls = voter_tls.unwrap_or_default();
            (true, Some(WalVoters { endpoints: vp.endpoints.clone(), tls, ls_id: Some(stream.id.clone()) }))
        }
    };
    let mut ec = base_etcd.clone();
    ec.cell_id = stream.id.clone();
    ec.mode = EtcdCoordMode::Full;
    let storage = StorageConfig {
        object_store: obj,
        replicated_wal,
        wal_voters,
        coordinator: CoordinatorConfig::Etcd(ec),
        ..StorageConfig::default()
    };
    let mut opts = base_opts;
    opts.ha = Some(HaConfig {
        enabled: true,
        node_id: node_id.to_owned(),
        advertise_url: Some(derive_ls_url(&node.origin, &stream.id)),
        lease_ttl_ms: spec.ha.lease_ttl_ms,
        preferred_wait_ms: if stream.preferred_primary == node_id { 0 } else { spec.ha.preferred_wait_ms },
        auto_promote,
        router_url: None,
        router_admin_token: None,
    });
    Ok(LsMountConfig {
        ls_id: stream.id.clone(),
        role: NodeRole::Replica,
        storage,
        primary_url: None,
        txn: base_txn,
        opts,
    })
}

/// M1.3: Build all-Replica HA mount configs for a DataNode from a validated `ManagedClusterSpec`.
pub fn build_managed_datanode_mounts(
    spec: &ManagedClusterSpec,
    node_id: &str,
    base_etcd: &EtcdConfig,
    voter_tls: Option<ClientTlsConfig>,
    base_txn: TxnConfig,
    base_opts: ServerOptions,
) -> DbResult<Vec<LsMountConfig>> {
    let _ = spec.node(node_id).ok_or_else(|| sem_err(format!("node_id '{node_id}' is not declared in cluster '{}'", spec.cluster_id)))?;
    let streams = spec.streams_for_node(node_id);
    if streams.is_empty() {
        return Err(sem_err(format!("node_id '{node_id}' has no assigned streams in cluster '{}'", spec.cluster_id)));
    }
    let mut mounts = Vec::with_capacity(streams.len());
    for s in streams {
        mounts.push(build_single_managed_mount(
            spec, &s.id, node_id, true, base_etcd, voter_tls.clone(), base_txn.clone(), base_opts.clone(),
        )?);
    }
    Ok(mounts)
}

pub struct RunningDataNode { pub addr: SocketAddr, pub tls_enabled: bool, pub state: Arc<DataNodeState>, shutdown_tx: watch::Sender<bool>, join_handle: JoinHandle<()> }
impl RunningDataNode {
    pub fn url(&self) -> String { format!("{}://{}", if self.tls_enabled { "https" } else { "http" }, self.addr) }
    pub fn ls_url(&self, ls_id: &str) -> String { format!("{}/ls/{ls_id}", self.url()) }
    pub async fn mount_ls(&self, cfg: LsMountConfig) -> DbResult<Arc<LogStreamHost>> { self.state.mount_ls(cfg, &self.url()).await }
    pub async fn unmount_ls(&self, ls_id: &str) -> bool { self.state.unmount_ls(ls_id).await }
    pub async fn shutdown(self) {
        use futures::StreamExt;
        // Phase F3b: Drain incoming HTTP/gRPC listener FIRST, then shut down mounted LSs
        // concurrently (bounded to 32) instead of tearing down storage under live requests.
        let _ = self.shutdown_tx.send(true);
        let _ = tokio::time::timeout(Duration::from_secs(3), self.join_handle).await;
        let _mg = self.state.mount_lock.lock().await;
        let hosts: Vec<Arc<LogStreamHost>> = self.state.shards.iter().map(|e| e.value().clone()).collect();
        self.state.shards.clear();
        *self.state.default_ls.write() = None;
        futures::stream::iter(hosts)
            .for_each_concurrent(32, |h| async move { h.shutdown().await })
            .await;
    }
}
#[derive(Debug, Deserialize)]
struct HandoffLsBody { target_node_id: String, target_url: String, #[serde(default = "default_handoff_wait_ms")] max_wait_ms: u64 }
fn default_handoff_wait_ms() -> u64 { 2_000 }
#[derive(Debug, Deserialize)]
struct MountLsBody { ls_id: String, #[serde(default = "default_primary_str")] role: String, storage_uri: String, #[serde(default)] primary_url: Option<String> }
#[derive(Debug, Deserialize)]
struct SafeTsBatchEntry { ls_id: String, safe_ts: u64, gc_sp: u64, #[serde(default)] req_lsn: u64 }
#[derive(Debug, Deserialize)]
struct SafeTsBatchReq { entries: Vec<SafeTsBatchEntry> }
fn default_primary_str() -> String { "primary".into() }
fn json_err(code: StatusCode, msg: impl Into<String>) -> Response { (code, axum::Json(json!({ "error": msg.into() }))).into_response() }

fn check_datanode_admin(state: &DataNodeState, headers: &HeaderMap) -> Result<(), Response> {
    if state.auth_cfg.admin_token.is_none() && !state.auth_cfg.auth_enabled { return Ok(()); }
    if match_secret(state.auth_cfg.admin_token.as_deref(), crate::protocol::extract_bearer_token(headers)) { return Ok(()); }
    Err((StatusCode::UNAUTHORIZED, axum::Json(json!({ "error": "UNAUTHORIZED", "message": "invalid datanode admin token" }))).into_response())
}

async fn handle_dn_status(State(dn): State<Arc<DataNodeState>>, headers: HeaderMap) -> Response {
    if let Err(r) = check_datanode_admin(&dn, &headers) { return r; }
    axum::Json(dn.status()).into_response()
}

/// Node-level aggregated health endpoint returning `(role, visible_lsn, safe_ts)` for ALL mounted
/// LogStreams in 1 HTTP call, cutting Router health-probe fanout by 16-40x on Multi-LS DataNodes.
async fn handle_dn_health(State(dn): State<Arc<DataNodeState>>) -> Response {
    let mut shards = serde_json::Map::with_capacity(dn.shards.len());
    for e in dn.shards.iter() {
        let rt = e.value().state.current_runtime();
        let store = rt.sql.storage();
        let write_ready = rt.role == NodeRole::Primary && !e.value().state.is_primary_fenced(&rt);
        shards.insert(
            e.key().clone(),
            json!({
                "role": rt.role.to_string(),
                "visible_lsn": store.visible_lsn(),
                "safe_ts": store.safe_ts(),
                "ha_term": e.value().state.ha_term.load(Ordering::Acquire),
                "writer_epoch": store.writer_epoch(),
                "write_ready": write_ready,
            }),
        );
    }
    axum::Json(json!({ "ok": true, "shards": shards })).into_response()
}

/// Node-level batched `SafeTs` endpoint coalescing per-LS `SafeTs` pushes into 1 call per DataNode.
async fn handle_dn_safe_ts_batch(State(dn): State<Arc<DataNodeState>>, headers: HeaderMap, axum::Json(body): axum::Json<SafeTsBatchReq>) -> Response {
    if let Err(r) = check_datanode_admin(&dn, &headers) { return r; }
    use crate::internal_dist::{execute_dist_rpc, wire::{DistRpcReq, DistRpcResp}};
    let futs = body.entries.into_iter().map(|entry| {
        let host_opt = dn.resolve_ls(Some(&entry.ls_id));
        async move {
            let Some(host) = host_opt else { return (entry.ls_id, None); };
            let req = DistRpcReq::SafeTs(entry.safe_ts, entry.gc_sp, entry.req_lsn);
            match execute_dist_rpc(Arc::new(host.state.clone()), req).await {
                Ok(DistRpcResp::Ok(s, v)) => (entry.ls_id, Some((s, v))),
                _ => (entry.ls_id, None),
            }
        }
    });
    let done = futures::future::join_all(futs).await;
    let mut results = serde_json::Map::with_capacity(done.len());
    for (ls_id, res) in done {
        if let Some((s, v)) = res { results.insert(ls_id, json!([s, v])); }
    }
    axum::Json(json!({ "results": results })).into_response()
}

async fn handle_dn_mount(State(dn): State<Arc<DataNodeState>>, headers: HeaderMap, axum::Json(body): axum::Json<MountLsBody>) -> Response {
    if let Err(r) = check_datanode_admin(&dn, &headers) { return r; }
    if let Some(ref cl) = dn.managed_cluster {
        return json_err(StatusCode::CONFLICT, format!("managed cluster '{cl}' DataNode forbids direct manual mount"));
    }
    if let Err(e) = validate_ls_id(&body.ls_id) { return json_err(StatusCode::BAD_REQUEST, e.to_string()); }
    let obj = match ObjectStoreConfig::from_uri(&body.storage_uri) { Ok(o) => o, Err(e) => return json_err(StatusCode::BAD_REQUEST, e) };
    let role = if body.role.eq_ignore_ascii_case("primary") {
        NodeRole::Primary
    } else if body.role.eq_ignore_ascii_case("replica") {
        NodeRole::Replica
    } else {
        return json_err(StatusCode::BAD_REQUEST, format!("invalid role '{}': expected 'primary' or 'replica'", body.role));
    };
    let cfg = LsMountConfig { ls_id: body.ls_id, role, storage: StorageConfig { object_store: obj, ..StorageConfig::default() }, primary_url: body.primary_url, txn: dn.base_txn_cfg.clone(), opts: ServerOptions::default() };
    match dn.mount_ls(cfg, "").await {
        Ok(h) => (StatusCode::CREATED, axum::Json(json!({ "ls_id": h.ls_id, "role": h.role().to_string(), "visible_lsn": h.visible_lsn() }))).into_response(),
        Err(e) => json_err(StatusCode::BAD_REQUEST, e.to_string()),
    }
}

async fn handle_dn_unmount(State(dn): State<Arc<DataNodeState>>, headers: HeaderMap, Path(ls_id): Path<String>) -> Response {
    if let Err(r) = check_datanode_admin(&dn, &headers) { return r; }
    if let Some(ref cl) = dn.managed_cluster {
        return json_err(StatusCode::CONFLICT, format!("managed cluster '{cl}' DataNode forbids direct manual unmount"));
    }
    axum::Json(json!({ "ls_id": ls_id, "unmounted": dn.unmount_ls(&ls_id).await })).into_response()
}

async fn handle_dn_promote(State(dn): State<Arc<DataNodeState>>, headers: HeaderMap, Path(ls_id): Path<String>) -> Response {
    if let Err(r) = check_datanode_admin(&dn, &headers) { return r; }
    if let Some(ref cl) = dn.managed_cluster {
        return json_err(StatusCode::CONFLICT, format!("managed cluster '{cl}' DataNode forbids direct manual promote"));
    }
    let _mg = dn.mount_lock.lock().await;
    let Some(host) = dn.resolve_ls(Some(&ls_id)) else { return json_err(StatusCode::NOT_FOUND, "LS not found"); };
    if host.ha_enabled {
        return json_err(
            StatusCode::CONFLICT,
            format!("cannot manually promote HA-enabled LS '{ls_id}' without coordinator lease acquisition"),
        );
    }
    if let Some(ref rk) = host.storage_root_key && let Some(owner) = dn.find_primary_root_owner(Some(&ls_id), rk) {
        return json_err(StatusCode::CONFLICT, format!("cannot promote LS '{ls_id}': storage root '{rk}' is already owned by Primary LS '{owner}'"));
    }
    let next_term = host.state.ha_term.load(Ordering::Acquire).saturating_add(1); match host.promote_in_place(next_term, None).await {
        Ok(elapsed) => axum::Json(json!({ "ls_id": ls_id, "role": host.role().to_string(), "term": next_term, "rto_ms": elapsed.as_millis() as u64, "visible_lsn": host.visible_lsn() })).into_response(),
        Err(e) => json_err(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

async fn handle_dn_demote(State(dn): State<Arc<DataNodeState>>, headers: HeaderMap, Path(ls_id): Path<String>) -> Response {
    if let Err(r) = check_datanode_admin(&dn, &headers) { return r; }
    if let Some(ref cl) = dn.managed_cluster {
        return json_err(StatusCode::CONFLICT, format!("managed cluster '{cl}' DataNode forbids direct manual demote"));
    }
    let Some(host) = dn.resolve_ls(Some(&ls_id)) else { return json_err(StatusCode::NOT_FOUND, "LS not found"); };
    match host.demote_to_replica(None).await {
        Ok(()) => axum::Json(json!({ "ls_id": ls_id, "role": host.role().to_string(), "visible_lsn": host.visible_lsn() })).into_response(),
        Err(e) => json_err(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

async fn handle_dn_handoff(State(dn): State<Arc<DataNodeState>>, headers: HeaderMap, Path(ls_id): Path<String>, axum::Json(body): axum::Json<HandoffLsBody>) -> Response {
    if let Err(r) = check_datanode_admin(&dn, &headers) { return r; }
    let Some(host) = dn.resolve_ls(Some(&ls_id)) else { return json_err(StatusCode::NOT_FOUND, "LS not found"); };
    match host.controlled_handoff(&body.target_url, body.max_wait_ms).await {
        Ok(final_lsn) => axum::Json(json!({
            "ls_id": ls_id, "handed_off_to": body.target_node_id, "target_url": body.target_url,
            "final_lsn": final_lsn, "demoted": true,
        })).into_response(),
        Err(DbError::ServerBusy(msg)) => json_err(StatusCode::SERVICE_UNAVAILABLE, msg),
        Err(DbError::WriterFenced) => json_err(StatusCode::CONFLICT, "LS primary is fenced"),
        Err(e) => json_err(StatusCode::BAD_REQUEST, e.to_string()),
    }
}

fn strip_ls_prefix(uri: &Uri) -> Option<(String, Uri)> {
    let rest = uri.path_and_query()?.as_str().strip_prefix("/ls/")?;
    let (ls_id, tail) = rest.find('/').map_or((rest, "/"), |i| (&rest[..i], &rest[i..]));
    (!ls_id.is_empty()).then(|| tail.parse().ok().map(|u| (ls_id.to_owned(), u)))?
}

async fn dispatch_ls_http(State(dn): State<Arc<DataNodeState>>, mut req: Request<Body>) -> Response {
    let explicit = if let Some((ls_id, stripped)) = strip_ls_prefix(req.uri()) { *req.uri_mut() = stripped; Some(ls_id) }
        else { req.headers().get(HDR_LS_ID).and_then(|v| v.to_str().ok()).filter(|s| !s.is_empty()).map(ToOwned::to_owned) };
    if explicit.is_none() && dn.shards.len() > 1 {
        return json_err(StatusCode::BAD_REQUEST, "explicit /ls/{id} path prefix or x-db-ls-id header required on multi-LS DataNode");
    }
    let Some(host) = dn.resolve_ls(explicit.as_deref()) else {
        return (StatusCode::NOT_FOUND, axum::Json(json!({ "error": "LS_NOT_FOUND", "ls_id": explicit }))).into_response();
    }; match host.http_router.clone().oneshot(req).await { Ok(resp) => resp, Err(never) => match never {} }
}

async fn dispatch_ls_grpc(State(dn): State<Arc<DataNodeState>>, req: Request<Body>) -> Response {
    let explicit = req.headers().get(HDR_LS_ID).and_then(|v| v.to_str().ok()).filter(|s| !s.is_empty()).map(ToOwned::to_owned);
    if explicit.is_none() && dn.shards.len() > 1 {
        return Response::builder()
            .status(StatusCode::OK)
            .header("content-type", "application/grpc")
            .header("grpc-status", "3")
            .header("grpc-message", "x-db-ls-id metadata required on multi-LS DataNode")
            .body(Body::empty())
            .unwrap();
    }
    let Some(host) = dn.resolve_ls(explicit.as_deref()) else {
        return Response::builder().status(StatusCode::OK).header("content-type", "application/grpc").header("grpc-status", "5").header("grpc-message", "LS not mounted on DataNode").body(Body::empty()).unwrap();
    }; match host.grpc_router.clone().oneshot(req).await { Ok(resp) => resp, Err(never) => match never {} }
}

pub async fn start_datanode(listen: SocketAddr, initial_shards: Vec<LsMountConfig>, opts: DataNodeOptions) -> DbResult<RunningDataNode> {
    let listener = TcpListener::bind(listen).await.map_err(|e| int_err(format!("datanode bind {listen}: {e}")))?;
    let addr = listener.local_addr().map_err(|e| int_err(format!("datanode local_addr: {e}")))?;
    let tls_acc = opts.tls.as_ref().map(build_tls_acceptor).transpose()?; let tls_enabled = tls_acc.is_some();
    let base_url = format!("{}://{addr}", if tls_enabled { "https" } else { "http" });
    let mem_arbiter = GlobalMemoryArbiter::new(opts.memory_limit_bytes);
    let shared_cache = TieredCache::open_async_with_l2_cap(mem_arbiter.block_cache_budget_bytes(), opts.cache_dir, opts.l2_cache_bytes).await;
    let shared_sql_plans = simpledb_sql::engine::SharedPlanCache::new((mem_arbiter.sql_qos_budget_bytes() / 8).clamp(8 << 20, 64 << 20));
    let fg_runtime = tokio::runtime::Handle::current(); let bg_runtime = opts.bg_runtime.unwrap_or_else(|| fg_runtime.clone());
    let state = Arc::new(DataNodeState {
        node_id: opts.node_id, managed_cluster: opts.managed_cluster.clone(), shards: DashMap::new(), failed_mounts: DashMap::new(), default_ls: RwLock::new(None),
        shared_cache, shared_sql_plans, sst_refs: InMemorySstRefTracker::new(),
        mem_arbiter, fg_runtime, bg_runtime, auth_cfg: opts.auth_cfg, base_txn_cfg: opts.base_txn_cfg, mount_lock: AsyncMutex::new(()),
    });
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    // M1.3: In managed mode, isolate per-LS startup/mount errors so one transiently failing LS never
    // crashes sibling LSes; retry failed LSes in the background with exponential backoff.
    for shard in initial_shards {
        if state.managed_cluster.is_some() {
            let ls_id = shard.ls_id.clone();
            if let Err(e) = state.mount_ls(shard.clone(), &base_url).await {
                tracing::warn!(ls_id = %ls_id, error = %e, "managed LS initial mount failed; isolating and retrying in background");
                state.failed_mounts.insert(ls_id.clone(), e.to_string());
                let (st_bg, url_bg, mut sd_bg) = (state.clone(), base_url.clone(), shutdown_rx.clone());
                state.bg_runtime.spawn(async move {
                    let mut delay_ms = 200u64;
                    while !*sd_bg.borrow() {
                        tokio::select! {
                            _ = wait_shutdown(&mut sd_bg) => break,
                            _ = tokio::time::sleep(Duration::from_millis(delay_ms)) => {}
                        }
                        if *sd_bg.borrow() { break; }
                        match st_bg.mount_ls(shard.clone(), &url_bg).await {
                            Ok(_) => { st_bg.failed_mounts.remove(&ls_id); tracing::info!(ls_id = %ls_id, "managed LS background retry succeeded"); break; }
                            Err(err) => { st_bg.failed_mounts.insert(ls_id.clone(), err.to_string()); delay_ms = (delay_ms * 2).min(5_000); }
                        }
                    }
                });
            }
        } else {
            state.mount_ls(shard, &base_url).await?;
        }
    }
    let http_router = Router::new().route("/v1/datanode/status", get(handle_dn_status))
        .route("/v1/datanode/health", get(handle_dn_health))
        .route("/v1/datanode/safe_ts_batch", post(handle_dn_safe_ts_batch))
        .route("/v1/datanode/shards", post(handle_dn_mount)).route("/v1/datanode/shards/{ls_id}", delete(handle_dn_unmount))
        .route("/v1/datanode/shards/{ls_id}/promote", post(handle_dn_promote)).route("/v1/datanode/shards/{ls_id}/demote", post(handle_dn_demote))
        .route("/v1/datanode/shards/{ls_id}/handoff", post(handle_dn_handoff))
        .fallback(dispatch_ls_http).with_state(state.clone());
    let grpc_router = Router::new().fallback(dispatch_ls_grpc).with_state(state.clone());
    let join_handle = tokio::spawn(serve_axum_and_grpc_with_optional_tls(listener, http_router, Some(grpc_router), tls_acc, shutdown_rx));
    Ok(RunningDataNode { addr, tls_enabled, state, shutdown_tx, join_handle })
}

#[cfg(test)]
mod tests {
    use super::*;
    struct TempDirGuard(std::path::PathBuf);
    impl Drop for TempDirGuard { fn drop(&mut self) { let _ = std::fs::remove_dir_all(&self.0); } }
    #[tokio::test]
    async fn phase2_datanode_hosts_8_multi_ls_shards_shared_cache_and_sub_500ms_warm_failover() {
        let base_path = std::env::temp_dir().join(format!("simpledb-dn-test-{}", ulid::Ulid::new())); std::fs::create_dir_all(&base_path).unwrap();
        let _guard = TempDirGuard(base_path.clone()); let dn = start_datanode("127.0.0.1:0".parse().unwrap(), vec![], DataNodeOptions {
            node_id: "dn-test-1".into(), memory_limit_bytes: Some(512 << 20),
            cache_dir: Some(base_path.join("nvme_slab_l2").to_string_lossy().into()), l2_cache_bytes: 8 << 20, ..Default::default()
        }).await.unwrap(); for idx in 0..4usize {
            let d = base_path.join(format!("ls_{idx}")); std::fs::create_dir_all(&d).unwrap();
            let scfg = StorageConfig { object_store: ObjectStoreConfig::LocalFs { root: d.to_string_lossy().into() }, group_commit_interval_ms: 2, replica_poll_interval_ms: 25, ..Default::default() };
            dn.mount_ls(LsMountConfig { ls_id: format!("ls-{idx}-pri"), role: NodeRole::Primary, storage: scfg.clone(), primary_url: None, txn: TxnConfig::default(), opts: ServerOptions::default() }).await.unwrap();
            dn.mount_ls(LsMountConfig { ls_id: format!("ls-{idx}-rep"), role: NodeRole::Replica, storage: scfg, primary_url: Some(dn.ls_url(&format!("ls-{idx}-pri"))), txn: TxnConfig::default(), opts: ServerOptions::default() }).await.unwrap();
        }
        let http = reqwest::Client::new();
        let status: serde_json::Value = http.get(format!("{}/v1/datanode/status", dn.url())).send().await.unwrap().json().await.unwrap();
        assert_eq!(status["shard_count"], 8);
        let q = |ls: &str, sql: &str| { let (h, u, s) = (http.clone(), format!("{}/v1/query", dn.ls_url(ls)), sql.to_owned()); async move { h.post(u).json(&json!({ "sql": s })).send().await.unwrap() } };
        assert_eq!(q("ls-0-pri", "CREATE TABLE dn_t (id BIGINT PRIMARY KEY, v VARCHAR(32))").await.status(), 200);
        assert_eq!(q("ls-0-pri", "INSERT INTO dn_t VALUES (1,'one'),(2,'two'),(3,'three')").await.status(), 200); let mut synced = false;
        for _ in 0..40 {
            let rr = q("ls-0-rep", "SELECT COUNT(*) FROM dn_t").await;
            if rr.status() == 200 && rr.json::<serde_json::Value>().await.unwrap()["rows"] == json!([[3]]) { synced = true; break; }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(synced, "ls-0-rep must warm-sync from ls-0-pri");
        assert_eq!(http.post(format!("{}/v1/datanode/shards/ls-0-pri/demote", dn.url())).send().await.unwrap().status(), 200);
        let pm = http.post(format!("{}/v1/datanode/shards/ls-0-rep/promote", dn.url())).send().await.unwrap(); assert_eq!(pm.status(), 200);
        let pv: serde_json::Value = pm.json().await.unwrap(); assert_eq!(pv["role"], "primary");
        assert!(pv["rto_ms"].as_u64().unwrap() < 500, "warm RTO must be < 500ms, got {}ms", pv["rto_ms"]);
        assert_eq!(q("ls-0-rep", "INSERT INTO dn_t VALUES (4,'four')").await.status(), 200);
        assert_eq!(q("ls-0-rep", "SELECT COUNT(*) FROM dn_t").await.json::<serde_json::Value>().await.unwrap()["rows"], json!([[4]]));
        assert_eq!(q("ls-1-pri", "SELECT 42").await.status(), 200); dn.shutdown().await;
    }
}
