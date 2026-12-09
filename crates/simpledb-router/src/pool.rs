use std::collections::BTreeMap; use std::sync::Arc; use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration; use dashmap::DashMap; use parking_lot::RwLock; use serde::{Deserialize, Serialize};
use simpledb_common::config::{ClientTlsConfig, CoordinatorConfig, ObjectStoreConfig};
use simpledb_common::{DbError, DbResult, Lsn, dec_json, enc_json}; use simpledb_server::tls::build_http_client;
use simpledb_storage::ObjectStoreClient; use simpledb_storage::store::ConditionalPutError;
pub const ROUTER_TOPOLOGY_OBJECT_PATH: &str = "router/topology.json"; pub const ROUTER_TOPOLOGY_VERSION_PREFIX: &str = "router/topology/";
const ROUTER_TOPOLOGY_KEEP_VERSIONS: u64 = 64;
pub fn router_topology_version_path(rev: u64) -> String { format!("{ROUTER_TOPOLOGY_VERSION_PREFIX}{rev:020}.json") }
fn parse_router_topology_rev(path: &str) -> Option<u64> { path.rsplit('/').next()?.strip_suffix(".json")?.parse().ok() }
#[derive(Debug, Clone, Serialize, Deserialize)] pub struct PersistedCellSpec {
    pub cell_id: String, pub primary_url: String, #[serde(default)] pub primary_term: u64, #[serde(default)] pub replica_urls: Vec<String>,
    #[serde(default)] pub ha_storage: Option<ObjectStoreConfig>, #[serde(default)] pub ha_coordinator: Option<CoordinatorConfig>, }
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PersistedRouterTopology {
    pub revision: u64,
    pub cells: Vec<PersistedCellSpec>,
    pub tenant_bindings: BTreeMap<String, String>,
    #[serde(default)]
    pub write_nonce: Option<String>,
    #[serde(default)]
    pub prev_nonce: Option<String>,
}
#[derive(Debug)] pub struct NodeTarget {
    pub url: String, pub healthy: AtomicBool, pub draining: AtomicBool, pub visible_lsn: AtomicU64, pub ewma_latency_us: AtomicU64, }
impl NodeTarget { pub fn new(url: String) -> Arc<Self> {
        Arc::new(Self { url: url.trim_end_matches('/').into(), healthy: AtomicBool::new(true), draining: AtomicBool::new(false), visible_lsn: AtomicU64::new(0), ewma_latency_us: AtomicU64::new(1000) })
        } pub fn observe_lsn(&self, lsn: Lsn) { self.visible_lsn.fetch_max(lsn, Ordering::AcqRel); }
    pub fn observe_latency_us(&self, us: u64) { self.ewma_latency_us.store(((self.ewma_latency_us.load(Ordering::Relaxed) * 3 + us) / 4).max(1), Ordering::Relaxed); }
    }
#[derive(Debug, Clone, Serialize)]
pub struct NodeStatusView { pub url: String, pub healthy: bool, pub draining: bool, pub visible_lsn: Lsn, pub ewma_latency_us: u64 }
impl NodeStatusView { fn from_target(t: &NodeTarget) -> Self {
        Self { url: t.url.clone(), healthy: t.healthy.load(Ordering::Acquire), draining: t.draining.load(Ordering::Acquire), visible_lsn: t.visible_lsn.load(Ordering::Acquire), ewma_latency_us: t.ewma_latency_us.load(Ordering::Relaxed) }
        } }
#[derive(Debug, Clone, Serialize)] pub struct CellTopologyView { pub cell_id: String, pub primary: NodeStatusView, pub replicas: Vec<NodeStatusView> }
pub struct CellTopology { pub primary: Arc<NodeTarget>, pub replicas: Vec<Arc<NodeTarget>> }
pub struct CellPool { pub cell_id: String, topology: RwLock<Arc<CellTopology>>, rr_cursor: AtomicUsize, primary_term: AtomicU64 }
impl CellPool { pub fn new(cell_id: impl Into<String>, primary_url: String, replica_urls: Vec<String>) -> Arc<Self> {
        let topo = Arc::new(CellTopology { primary: NodeTarget::new(primary_url), replicas: replica_urls.into_iter().map(NodeTarget::new).collect() });
        Arc::new(Self { cell_id: cell_id.into(), topology: RwLock::new(topo), rr_cursor: AtomicUsize::new(0), primary_term: AtomicU64::new(0) })
        } pub fn snapshot(&self) -> Arc<CellTopology> { self.topology.read().clone() }
    pub fn primary(&self) -> Arc<NodeTarget> { self.topology.read().primary.clone() }
    pub fn primary_term(&self) -> u64 { self.primary_term.load(Ordering::Acquire) }
    pub fn set_primary(&self, primary_url: String) { let _ = self.set_primary_with_term(primary_url, None); }
    /// Unconditionally applies an authoritative persisted/snapshot primary URL & term (used by topology sync & CAS rollback).
    pub fn set_primary_authoritative(&self, primary_url: String, term: u64) {
        let norm = primary_url.trim_end_matches('/').to_string();
        let mut g = self.topology.write();
        self.primary_term.store(term, Ordering::Release);
        if g.primary.url == norm { return; }
        let replicas: Vec<Arc<NodeTarget>> = g.replicas.iter().filter(|r| r.url != norm).cloned().collect();
        *g = Arc::new(CellTopology { primary: NodeTarget::new(norm), replicas });
    }
    pub fn set_primary_with_term(&self, primary_url: String, term: Option<u64>) -> bool {
        let norm = primary_url.trim_end_matches('/').to_string(); let mut g = self.topology.write();
        if let Some(t) = term {
            let cur = self.primary_term.load(Ordering::Acquire);
            if t < cur || (t == cur && cur > 0 && g.primary.url != norm) { return false; }
            self.primary_term.store(t, Ordering::Release);
        }
        if g.primary.url == norm { return true; }
        let was_replica = g.replicas.iter().any(|r| r.url == norm);
        let mut replicas: Vec<Arc<NodeTarget>> = g.replicas.iter().filter(|r| r.url != norm).cloned().collect();
        if was_replica && !g.primary.url.is_empty() && !replicas.iter().any(|r| r.url == g.primary.url) {
            let demoted = NodeTarget::new(g.primary.url.clone());
            demoted.healthy.store(false, Ordering::Release);
            replicas.push(demoted);
        }
        *g = Arc::new(CellTopology { primary: NodeTarget::new(norm), replicas }); true }
    pub fn add_replica(&self, replica_url: String) -> bool { let norm = replica_url.trim_end_matches('/').to_string();
        let mut g = self.topology.write(); if g.primary.url == norm || g.replicas.iter().any(|r| r.url == norm) { return false; }
        let mut replicas = g.replicas.clone(); replicas.push(NodeTarget::new(norm));
        *g = Arc::new(CellTopology { primary: g.primary.clone(), replicas }); true }
    pub fn remove_replica(&self, replica_url: &str) -> bool {
        let (norm, mut g, mut removed) = (replica_url.trim_end_matches('/'), self.topology.write(), false);
        let replicas: Vec<_> = g.replicas.iter().filter(|r| if r.url == norm { r.draining.store(true, Ordering::Release); removed = true; false } else { true }).cloned().collect();
        if removed { *g = Arc::new(CellTopology { primary: g.primary.clone(), replicas }); } removed }
    pub fn sync_replicas(&self, desired_urls: &[String]) {
        self.sync_replicas_marking_demoted(desired_urls, None);
    }
    pub fn sync_replicas_marking_demoted(&self, desired_urls: &[String], demoted_url: Option<&str>) {
        let desired: Vec<String> = desired_urls.iter().map(|u| u.trim_end_matches('/').to_string()).collect();
        let (mut g, mut changed) = (self.topology.write(), false); let mut next: Vec<Arc<NodeTarget>> = Vec::with_capacity(desired.len());
        for r in &g.replicas { if r.url != g.primary.url && desired.contains(&r.url) { next.push(r.clone()); }
            else { r.draining.store(true, Ordering::Release); changed = true; } } for url in desired {
            if url != g.primary.url && !next.iter().any(|r| r.url == url) {
                let node = NodeTarget::new(url.clone());
                if demoted_url.is_some_and(|d| d == url) { node.healthy.store(false, Ordering::Release); }
                next.push(node);
                changed = true;
            } }
        if changed { *g = Arc::new(CellTopology { primary: g.primary.clone(), replicas: next }); } }
    pub fn view(&self) -> CellTopologyView { let topo = self.snapshot();
        CellTopologyView { cell_id: self.cell_id.clone(), primary: NodeStatusView::from_target(&topo.primary), replicas: topo.replicas.iter().map(|r| NodeStatusView::from_target(r)).collect() }
        } pub fn pick_replica(&self, min_lsn: Option<Lsn>) -> Option<Arc<NodeTarget>> { let topo = self.snapshot();
        let n = topo.replicas.len(); if n == 0 { return None; }
        let (start, mut best_lagging) = (self.rr_cursor.fetch_add(1, Ordering::Relaxed) % n, None::<(&Arc<NodeTarget>, Lsn)>);
        for step in 0..n { let r = &topo.replicas[(start + step) % n];
            if !r.healthy.load(Ordering::Acquire) || r.draining.load(Ordering::Acquire) { continue; } match min_lsn {
            None => return Some(r.clone()), Some(req) => { let lsn = r.visible_lsn.load(Ordering::Acquire);
            if lsn >= req { return Some(r.clone()); }
            if best_lagging.is_none_or(|(_, bl)| lsn > bl) { best_lagging = Some((r, lsn)); } } } } best_lagging.map(|(r, _)| r.clone()) } }
#[derive(Deserialize)] struct HealthProbe { visible_lsn: Lsn, #[serde(default)] role: Option<String> } pub struct RouterDirectory {
    pub default_cell: Arc<CellPool>, pub cells: DashMap<String, Arc<CellPool>>, pub tenant_cell_ids: DashMap<String, String>, pub client: reqwest::Client,
    cell_ha_configs: DashMap<String, (Option<ObjectStoreConfig>, Option<CoordinatorConfig>)>, watched_cells: DashMap<String, ()>,
    topology_store: RwLock<Option<ObjectStoreClient>>, topology_revision: AtomicU64, topology_nonce: RwLock<Option<String>>, topology_cas_lock: tokio::sync::Mutex<()>,
    last_sync_started: RwLock<Option<std::time::Instant>>,
    last_unchanged_reactive_sync: RwLock<Option<std::time::Instant>>,
    shutdown_rx: tokio::sync::watch::Receiver<bool>, _owned_shutdown_tx: Option<tokio::sync::watch::Sender<bool>>, }
impl RouterDirectory {
    pub fn new(default_cell: Arc<CellPool>) -> Arc<Self> { Self::new_with_tls(default_cell, None).expect("default router HTTP client") }
    pub fn new_with_tls(default_cell: Arc<CellPool>, client_tls: Option<&ClientTlsConfig>) -> DbResult<Arc<Self>> {
        let (tx, rx) = tokio::sync::watch::channel(false); Self::new_inner(default_cell, client_tls, rx, Some(tx)) }
    pub fn new_with_tls_and_shutdown(default_cell: Arc<CellPool>, client_tls: Option<&ClientTlsConfig>, shutdown_rx: tokio::sync::watch::Receiver<bool>) -> DbResult<Arc<Self>> {
        Self::new_inner(default_cell, client_tls, shutdown_rx, None) }
    fn new_inner(default_cell: Arc<CellPool>, client_tls: Option<&ClientTlsConfig>, shutdown_rx: tokio::sync::watch::Receiver<bool>, owned_tx: Option<tokio::sync::watch::Sender<bool>>) -> DbResult<Arc<Self>> {
        let (client, cells) = (build_http_client(client_tls, 128, 3)?, DashMap::new());
        cells.insert(default_cell.cell_id.clone(), default_cell.clone()); let dir = Arc::new(Self {
            default_cell, cells, tenant_cell_ids: DashMap::new(), client, cell_ha_configs: DashMap::new(), watched_cells: DashMap::new(),
            topology_store: RwLock::new(None), topology_revision: AtomicU64::new(0), topology_nonce: RwLock::new(None), topology_cas_lock: tokio::sync::Mutex::new(()),
            last_sync_started: RwLock::new(None),
            last_unchanged_reactive_sync: RwLock::new(None),
            shutdown_rx: shutdown_rx.clone(), _owned_shutdown_tx: owned_tx, });
        let (poller, mut poll_shutdown) = (dir.clone(), shutdown_rx); tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_millis(200));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip); loop { tokio::select! {
            res = poll_shutdown.changed() => { if res.is_err() || *poll_shutdown.borrow() { break; } } _ = ticker.tick() => {
            let all: Vec<_> = poller.cells.iter().map(|e| e.value().clone()).collect(); let mut js = tokio::task::JoinSet::new();
            for c in all { let p = poller.clone(); js.spawn(async move { p.probe_cell(&c).await; }); }
            while js.join_next().await.is_some() {} } } } }); Ok(dir) }
    pub fn set_topology_store(&self, store: ObjectStoreClient) { *self.topology_store.write() = Some(store); }
    pub fn has_topology_store(&self) -> bool { self.topology_store.read().is_some() }
    pub fn topology_revision(&self) -> u64 { self.topology_revision.load(Ordering::Acquire) }
    pub fn export_persisted_topology(&self, revision: u64) -> PersistedRouterTopology {
        let mut cells: Vec<PersistedCellSpec> = self.cells.iter().map(|e| { let (pool, snap) = (e.value(), e.value().snapshot());
            let (ha_storage, ha_coordinator) = self.cell_ha_configs.get(&pool.cell_id).map(|h| h.value().clone()).unwrap_or((None, None));
            PersistedCellSpec { cell_id: pool.cell_id.clone(), primary_url: snap.primary.url.clone(), primary_term: pool.primary_term(), replica_urls: snap.replicas.iter().map(|r| r.url.clone()).collect(), ha_storage, ha_coordinator }
            }).collect(); cells.sort_by(|a, b| a.cell_id.cmp(&b.cell_id));
        PersistedRouterTopology { revision, cells, tenant_bindings: self.tenant_cell_ids.iter().map(|e| (e.key().clone(), e.value().clone())).collect(), write_nonce: self.topology_nonce.read().clone(), prev_nonce: None }
        }
    async fn load_latest_topology_from_store(&self, store: &ObjectStoreClient, after_rev: u64) -> DbResult<Option<PersistedRouterTopology>> {
        if after_rev > 0 {
            let (mut cur, mut latest_raw) = (after_rev, None);
            while let Some(raw) = store.get(&router_topology_version_path(cur + 1)).await? { cur += 1; latest_raw = Some(raw); }
            if let Some(raw) = latest_raw { return Ok(Some(dec_json(&raw)?)); }
        }
        // Scan version prefix both on cold start (`after_rev == 0`) and as GC fallback when `after_rev + 1` was pruned.
        let mut revs: Vec<(u64, String)> = store.list_prefix(ROUTER_TOPOLOGY_VERSION_PREFIX).await?.into_iter()
            .filter_map(|p| parse_router_topology_rev(&p).filter(|&r| r > after_rev).map(|r| (r, p)))
            .collect();
        revs.sort_by_key(|(r, _)| *r);
        if let Some((_, latest_path)) = revs.last() && let Some(raw) = store.get(latest_path).await? { return Ok(Some(dec_json(&raw)?)); }
        if after_rev == 0 { store.get(ROUTER_TOPOLOGY_OBJECT_PATH).await?.map(|r| dec_json(&r)).transpose() } else { Ok(None) }
    }
    fn apply_topology_preserve_higher_terms(&self, snap: &PersistedRouterTopology, allow_term_downgrade: bool) {
        let keep_cells: std::collections::HashSet<&str> = snap.cells.iter().map(|c| c.cell_id.as_str()).collect();
        let def_id = self.default_cell.cell_id.clone();
        self.cells.retain(|cid, _| cid == &def_id || keep_cells.contains(cid.as_str()));
        for spec in &snap.cells {
            match self.cells.get(&spec.cell_id) {
                Some(ex) => {
                    let p = ex.value().clone();
                    let cur_term = p.primary_term();
                    let prev_primary = p.primary().url.clone();
                    let primary_changed = prev_primary != spec.primary_url.trim_end_matches('/');
                    let apply_primary = allow_term_downgrade || cur_term == 0 || spec.primary_term >= cur_term;
                    if apply_primary {
                        p.set_primary_authoritative(spec.primary_url.clone(), spec.primary_term);
                    }
                    p.sync_replicas_marking_demoted(&spec.replica_urls, (apply_primary && primary_changed).then_some(prev_primary.as_str()));
                }
                None => {
                    let p = CellPool::new(spec.cell_id.clone(), spec.primary_url.clone(), spec.replica_urls.clone());
                    if spec.primary_term > 0 { p.primary_term.store(spec.primary_term, Ordering::Release); }
                    self.cells.insert(spec.cell_id.clone(), p);
                }
            }
            if spec.ha_storage.is_some() || spec.ha_coordinator.is_some() {
                self.cell_ha_configs.insert(spec.cell_id.clone(), (spec.ha_storage.clone(), spec.ha_coordinator.clone()));
            } else {
                self.cell_ha_configs.remove(&spec.cell_id);
            }
        }
        self.tenant_cell_ids.retain(|slug, _| snap.tenant_bindings.contains_key(slug));
        for (slug, cid) in &snap.tenant_bindings {
            if self.cells.contains_key(cid) { self.tenant_cell_ids.insert(slug.clone(), cid.clone()); }
        }
    }
    fn restore_topology_snapshot(&self, snap: &PersistedRouterTopology) {
        self.topology_revision.store(snap.revision, Ordering::Release);
        *self.topology_nonce.write() = snap.write_nonce.clone();
        self.apply_topology_preserve_higher_terms(snap, false);
    }
    async fn apply_loaded_topology(self: &Arc<Self>, topo: PersistedRouterTopology) -> Vec<Arc<CellPool>> {
        self.apply_topology_preserve_higher_terms(&topo, false);
        self.topology_revision.store(topo.revision, Ordering::Release);
        *self.topology_nonce.write() = topo.write_nonce;
        let mut to_probe = Vec::with_capacity(topo.cells.len());
        for spec in topo.cells {
            if let Some(pool) = self.get_cell(&spec.cell_id) { to_probe.push(pool); }
            if spec.ha_storage.is_some() || spec.ha_coordinator.is_some() {
                self.ensure_cell_ha_watcher(spec.cell_id, spec.ha_storage, spec.ha_coordinator).await;
            }
        }
        to_probe
    }
    pub async fn probe_cells_concurrently(self: &Arc<Self>, pools: Vec<Arc<CellPool>>) {
        let mut js = tokio::task::JoinSet::new();
        for pool in pools {
            let dir = self.clone();
            js.spawn(async move { dir.probe_cell(&pool).await; });
        }
        while js.join_next().await.is_some() {}
    }
    /// Atomically mutates topology on an isolated draft and commits to live in-memory routing ONLY after object-store CAS succeeds.
    pub async fn cas_mutate_draft<R>(self: &Arc<Self>, mut mutate_draft: impl FnMut(&mut PersistedRouterTopology) -> R) -> DbResult<R> {
        let _guard = self.topology_cas_lock.lock().await;
        let Some(store) = self.topology_store.read().clone() else {
            let mut draft = self.export_persisted_topology(self.topology_revision.load(Ordering::Acquire));
            let out = mutate_draft(&mut draft);
            self.apply_topology_preserve_higher_terms(&draft, false);
            return Ok(out);
        };
        for _ in 0..32 {
            let cur_rev = self.topology_revision.load(Ordering::Acquire);
            if let Some(newer) = self.load_latest_topology_from_store(&store, cur_rev).await? && newer.revision > cur_rev {
                let pools = self.apply_loaded_topology(newer).await;
                let dir = self.clone();
                tokio::spawn(async move { dir.probe_cells_concurrently(pools).await; });
            }
            let base_rev = self.topology_revision.load(Ordering::Acquire);
            let mut next_topo = self.export_persisted_topology(base_rev + 1);
            let parent_nonce = next_topo.write_nonce.clone();
            let my_nonce = simpledb_common::short_id("tn", 12);
            let out = mutate_draft(&mut next_topo);
            let next_rev = base_rev + 1;
            next_topo.revision = next_rev;
            next_topo.write_nonce = Some(my_nonce.clone());
            next_topo.prev_nonce = parent_nonce;
            match store.put_if_not_exists(&router_topology_version_path(next_rev), enc_json(&next_topo)?).await {
                Ok(()) => {
                    let mut live_revs: Vec<u64> = store.list_prefix(ROUTER_TOPOLOGY_VERSION_PREFIX).await?.into_iter()
                        .filter_map(|p| parse_router_topology_rev(&p)).collect();
                    live_revs.sort_unstable();
                    let max_rev = live_revs.last().copied().unwrap_or(next_rev);
                    let has_self = live_revs.binary_search(&next_rev).is_ok();
                    if max_rev > next_rev {
                        let successor_is_child = if live_revs.binary_search(&(next_rev + 1)).is_ok() {
                            store.get(&router_topology_version_path(next_rev + 1)).await?
                                .and_then(|raw| dec_json::<PersistedRouterTopology>(&raw).ok())
                                .is_some_and(|succ| succ.prev_nonce.as_deref() == Some(my_nonce.as_str()))
                        } else {
                            false
                        };
                        if !successor_is_child {
                            if has_self { let _ = store.delete(&router_topology_version_path(next_rev)).await; }
                            continue;
                        }
                    }
                    self.apply_topology_preserve_higher_terms(&next_topo, false);
                    self.topology_revision.store(next_rev, Ordering::Release);
                    *self.topology_nonce.write() = Some(my_nonce);
                    if next_rev > ROUTER_TOPOLOGY_KEEP_VERSIONS {
                        for r in live_revs {
                            if r + ROUTER_TOPOLOGY_KEEP_VERSIONS <= next_rev {
                                let _ = store.delete(&router_topology_version_path(r)).await;
                            }
                        }
                    }
                    return Ok(out);
                }
                Err(ConditionalPutError::AlreadyExists) => continue,
                Err(ConditionalPutError::Other(e)) => return Err(e),
            }
        }
        Err(DbError::ServerBusy("router topology CAS contention exceeded retry budget".into()))
    }
    pub async fn cas_mutate_topology<R>(self: &Arc<Self>, mut mutate: impl FnMut(&Arc<Self>) -> R) -> DbResult<R> {
        let _guard = self.topology_cas_lock.lock().await;
        let Some(store) = self.topology_store.read().clone() else { return Ok(mutate(self)); };
        for _ in 0..32 { let cur_rev = self.topology_revision.load(Ordering::Acquire);
            if let Some(newer) = self.load_latest_topology_from_store(&store, cur_rev).await? && newer.revision > cur_rev {
                let pools = self.apply_loaded_topology(newer).await;
                let dir = self.clone();
                tokio::spawn(async move { dir.probe_cells_concurrently(pools).await; });
            }
            let base_rev = self.topology_revision.load(Ordering::Acquire);
            let prev_snap = self.export_persisted_topology(base_rev);
            let parent_nonce = prev_snap.write_nonce.clone();
            let my_nonce = simpledb_common::short_id("tn", 12);
            let (next_rev, out) = (base_rev + 1, mutate(self));
            let mut next_topo = self.export_persisted_topology(next_rev);
            next_topo.write_nonce = Some(my_nonce.clone());
            next_topo.prev_nonce = parent_nonce;
            match store.put_if_not_exists(&router_topology_version_path(next_rev), enc_json(&next_topo)?).await {
            Ok(()) => {
                // Guard against ABA resurrection of a GC'd revision slot using parent-nonce linkage:
                // if `max_rev > next_rev`, verify `next_rev + 1` actually links to `my_nonce` before accepting.
                let mut live_revs: Vec<u64> = store.list_prefix(ROUTER_TOPOLOGY_VERSION_PREFIX).await?.into_iter()
                    .filter_map(|p| parse_router_topology_rev(&p)).collect();
                live_revs.sort_unstable();
                let max_rev = live_revs.last().copied().unwrap_or(next_rev);
                let has_self = live_revs.binary_search(&next_rev).is_ok();
                if max_rev > next_rev {
                    let successor_is_child = if live_revs.binary_search(&(next_rev + 1)).is_ok() {
                        store.get(&router_topology_version_path(next_rev + 1)).await?
                            .and_then(|raw| dec_json::<PersistedRouterTopology>(&raw).ok())
                            .is_some_and(|succ| succ.prev_nonce.as_deref() == Some(my_nonce.as_str()))
                    } else {
                        false
                    };
                    if !successor_is_child {
                        if has_self { let _ = store.delete(&router_topology_version_path(next_rev)).await; }
                        self.restore_topology_snapshot(&prev_snap);
                        continue;
                    }
                }
                self.topology_revision.store(next_rev, Ordering::Release);
                *self.topology_nonce.write() = Some(my_nonce);
                *self.last_unchanged_reactive_sync.write() = None;
                if next_rev > ROUTER_TOPOLOGY_KEEP_VERSIONS {
                    for r in live_revs {
                        if r + ROUTER_TOPOLOGY_KEEP_VERSIONS <= next_rev {
                            let _ = store.delete(&router_topology_version_path(r)).await;
                        }
                    }
                }
                return Ok(out);
            }
            Err(ConditionalPutError::AlreadyExists) => { self.restore_topology_snapshot(&prev_snap); continue; }
            Err(ConditionalPutError::Other(e)) => { self.restore_topology_snapshot(&prev_snap); return Err(e); } } }
        Err(DbError::ServerBusy("router topology CAS contention exceeded retry budget".into())) }
    pub async fn persist_topology(self: &Arc<Self>) -> DbResult<()> { self.cas_mutate_topology(|_| ()).await }
    pub async fn sync_topology_from_store(self: &Arc<Self>) -> DbResult<bool> {
        let Some(store) = self.topology_store.read().clone() else { return Ok(false); };
        let pools = {
            let _guard = self.topology_cas_lock.lock().await;
            let started = std::time::Instant::now();
            let cur_rev = self.topology_revision.load(Ordering::Acquire);
            let loaded = self.load_latest_topology_from_store(&store, cur_rev).await?;
            *self.last_sync_started.write() = Some(started);
            *self.last_unchanged_reactive_sync.write() = None;
            let Some(topo) = loaded else { return Ok(false); };
            if topo.revision <= cur_rev { return Ok(false); }
            self.apply_loaded_topology(topo).await
        };
        self.probe_cells_concurrently(pools).await;
        Ok(true)
    }
    pub async fn sync_topology_if_stale(self: &Arc<Self>, min_started: std::time::Instant) -> DbResult<bool> {
        const REACTIVE_SYNC_COOLDOWN: Duration = Duration::from_millis(250);
        let Some(store) = self.topology_store.read().clone() else { return Ok(false); };
        if self.last_unchanged_reactive_sync.read().is_some_and(|t| t.elapsed() < REACTIVE_SYNC_COOLDOWN) {
            return Ok(false);
        }
        let pools = {
            let _guard = self.topology_cas_lock.lock().await;
            if self.last_sync_started.read().is_some_and(|t| t >= min_started) { return Ok(false); }
            if self.last_unchanged_reactive_sync.read().is_some_and(|t| t.elapsed() < REACTIVE_SYNC_COOLDOWN) {
                return Ok(false);
            }
            let started = std::time::Instant::now();
            let cur_rev = self.topology_revision.load(Ordering::Acquire);
            let loaded = self.load_latest_topology_from_store(&store, cur_rev).await?;
            *self.last_sync_started.write() = Some(started);
            let Some(topo) = loaded else {
                *self.last_unchanged_reactive_sync.write() = Some(std::time::Instant::now());
                return Ok(false);
            };
            if topo.revision <= cur_rev {
                *self.last_unchanged_reactive_sync.write() = Some(std::time::Instant::now());
                return Ok(false);
            }
            *self.last_unchanged_reactive_sync.write() = None;
            self.apply_loaded_topology(topo).await
        };
        let dir = self.clone();
        tokio::spawn(async move { dir.probe_cells_concurrently(pools).await; });
        Ok(true)
    }
    pub fn record_cell_ha_config(&self, cell_id: String, ha_storage: Option<ObjectStoreConfig>, ha_coordinator: Option<CoordinatorConfig>) {
        if ha_storage.is_some() || ha_coordinator.is_some() { self.cell_ha_configs.insert(cell_id, (ha_storage, ha_coordinator)); } }
    pub async fn ensure_cell_ha_watcher(self: &Arc<Self>, cell_id: String, ha_storage: Option<ObjectStoreConfig>, ha_coordinator: Option<CoordinatorConfig>) -> Option<tokio::task::JoinHandle<()>> {
        if ha_storage.is_none() && ha_coordinator.is_none() { return None; }
        self.cell_ha_configs.insert(cell_id.clone(), (ha_storage.clone(), ha_coordinator.clone()));
        if self.watched_cells.insert(cell_id.clone(), ()).is_some() { return None; }
        let (dir, mut s_rx) = (self.clone(), self.shutdown_rx.clone());
        let coord_cfg = ha_coordinator.unwrap_or(CoordinatorConfig::ObjectStore);
        Some(tokio::spawn(async move {
            let mut last_term = 0u64;
            let mut backoff_ms = 200u64;
            let apply = |lease: Option<simpledb_storage::LeaseRecord>, lt: &mut u64| -> Option<(Arc<CellPool>, u64, String)> {
                let (l, pool) = (lease?, dir.get_cell(&cell_id)?);
                if l.term > *lt {
                    *lt = l.term;
                    if pool.primary().url != l.advertise_url.trim_end_matches('/') {
                        tracing::info!(cell = %cell_id, term = l.term, leader = %l.advertise_url, "Router HA watcher detected new cell leader");
                    }
                    return Some((pool, l.term, l.advertise_url));
                }
                None
            };
            loop {
                if *s_rx.borrow() { break; }
                let mut lease_rx = match simpledb_storage::build_lease_backend(&coord_cfg, ha_storage.as_ref()).await {
                    Ok(backend) => match backend.watch_published_lease(s_rx.clone()).await {
                        Ok(rx) => { backoff_ms = 200; rx }
                        Err(e) => {
                            tracing::warn!(cell = %cell_id, "Router HA lease watch failed (retrying): {e}");
                            tokio::select! {
                                res = s_rx.changed() => if res.is_err() || *s_rx.borrow() { break; },
                                _ = tokio::time::sleep(Duration::from_millis(backoff_ms)) => {}
                            }
                            backoff_ms = (backoff_ms * 2).min(5_000);
                            continue;
                        }
                    },
                    Err(e) => {
                        tracing::warn!(cell = %cell_id, "Router HA watcher init failed (retrying): {e}");
                        tokio::select! {
                            res = s_rx.changed() => if res.is_err() || *s_rx.borrow() { break; },
                            _ = tokio::time::sleep(Duration::from_millis(backoff_ms)) => {}
                        }
                        backoff_ms = (backoff_ms * 2).min(5_000);
                        continue;
                    }
                };
                let init = lease_rx.borrow().clone();
                if let Some((pool, term, url)) = apply(init, &mut last_term) && pool.set_primary_with_term(url, Some(term)) { dir.probe_cell(&pool).await; }
                loop {
                    tokio::select! {
                        res = s_rx.changed() => { if res.is_err() || *s_rx.borrow() { dir.watched_cells.remove(&cell_id); return; } }
                        res = lease_rx.changed() => {
                            if res.is_err() { break; }
                            let cur = lease_rx.borrow().clone();
                            if let Some((pool, term, url)) = apply(cur, &mut last_term) && pool.set_primary_with_term(url, Some(term)) { dir.probe_cell(&pool).await; }
                        }
                    }
                }
            }
            dir.watched_cells.remove(&cell_id);
        })) } pub fn bind_dedicated_tenant(&self, tenant_slug: String, cell: Arc<CellPool>) { let cid = cell.cell_id.clone();
        self.cells.insert(cid.clone(), cell); self.tenant_cell_ids.insert(tenant_slug, cid); }
    pub fn upsert_cell(&self, cell_id: String, primary_url: String, replica_urls: Vec<String>) -> Arc<CellPool> {
        if let Some(existing) = self.cells.get(&cell_id) { let pool = existing.value().clone(); pool.set_primary(primary_url);
            for r in replica_urls { pool.add_replica(r); } return pool; }
        let pool = CellPool::new(cell_id.clone(), primary_url, replica_urls); self.cells.insert(cell_id, pool.clone()); pool }
    pub fn get_cell(&self, cell_id: &str) -> Option<Arc<CellPool>> { self.cells.get(cell_id).map(|e| e.value().clone()) }
    pub fn bind_tenant_to_cell(&self, tenant_slug: String, cell_id: String) -> bool {
        if !self.cells.contains_key(&cell_id) { return false; } self.tenant_cell_ids.insert(tenant_slug, cell_id); true }
    pub fn resolve_cell(&self, tenant_slug: &str) -> Arc<CellPool> {
        if let Some(cid) = self.tenant_cell_ids.get(tenant_slug) && let Some(pool) = self.cells.get(cid.value()) { return pool.value().clone(); }
        self.default_cell.clone() } pub fn topology_view(&self) -> serde_json::Value {
        let mut cells: Vec<CellTopologyView> = self.cells.iter().map(|e| e.value().view()).collect();
        cells.sort_by(|a, b| a.cell_id.cmp(&b.cell_id));
        let bindings: BTreeMap<String, String> = self.tenant_cell_ids.iter().map(|e| (e.key().clone(), e.value().clone())).collect();
        serde_json::json!({ "default_cell": self.default_cell.cell_id, "cells": cells, "tenant_bindings": bindings }) }
    pub async fn probe_cell(&self, cell: &CellPool) { let (topo, mut js) = (cell.snapshot(), tokio::task::JoinSet::new());
        for (is_primary, node) in std::iter::once((true, topo.primary.clone())).chain(topo.replicas.iter().cloned().map(|r| (false, r))) { let cli = self.client.clone();
            js.spawn(async move { let res = tokio::time::timeout(Duration::from_millis(500), async {
            let resp = cli.get(format!("{}/v1/health", node.url)).timeout(Duration::from_millis(500)).send().await.ok()?;
            resp.status().is_success().then_some(())?; resp.json::<HealthProbe>().await.ok() }).await;
            match res {
                Ok(Some(p)) if (is_primary && p.role.as_deref() == Some("primary")) || (!is_primary && p.role.as_deref() == Some("replica")) => { node.healthy.store(true, Ordering::Release); node.observe_lsn(p.visible_lsn); }
                _ => node.healthy.store(false, Ordering::Release),
            } }); } while js.join_next().await.is_some() {} } }
