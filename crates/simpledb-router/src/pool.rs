use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use dashmap::DashMap;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use simpledb_common::config::{ClientTlsConfig, CoordinatorConfig, ObjectStoreConfig};
use simpledb_common::{DbResult, Lsn, dec_json, enc_json};
use simpledb_server::tls::build_http_client;
use simpledb_storage::ObjectStoreClient;

pub const ROUTER_TOPOLOGY_OBJECT_PATH: &str = "router/topology.json";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PersistedCellSpec {
    pub cell_id: String,
    pub primary_url: String,
    #[serde(default)]
    pub replica_urls: Vec<String>,
    #[serde(default)]
    pub ha_storage: Option<ObjectStoreConfig>,
    #[serde(default)]
    pub ha_coordinator: Option<CoordinatorConfig>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PersistedRouterTopology {
    pub revision: u64,
    pub cells: Vec<PersistedCellSpec>,
    pub tenant_bindings: BTreeMap<String, String>,
}

#[derive(Debug)]
pub struct NodeTarget {
    pub url: String,
    pub healthy: AtomicBool,
    pub draining: AtomicBool,
    pub visible_lsn: AtomicU64,
    pub ewma_latency_us: AtomicU64,
}

impl NodeTarget {
    pub fn new(url: String) -> Arc<Self> {
        Arc::new(Self {
            url: url.trim_end_matches('/').into(),
            healthy: AtomicBool::new(true), draining: AtomicBool::new(false),
            visible_lsn: AtomicU64::new(0), ewma_latency_us: AtomicU64::new(1000),
        })
    }
    pub fn observe_lsn(&self, lsn: Lsn) { self.visible_lsn.fetch_max(lsn, Ordering::AcqRel); }
    pub fn observe_latency_us(&self, us: u64) {
        self.ewma_latency_us.store(((self.ewma_latency_us.load(Ordering::Relaxed) * 3 + us) / 4).max(1), Ordering::Relaxed);
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct NodeStatusView { pub url: String, pub healthy: bool, pub draining: bool, pub visible_lsn: Lsn, pub ewma_latency_us: u64 }

impl NodeStatusView {
    fn from_target(t: &NodeTarget) -> Self {
        Self {
            url: t.url.clone(), healthy: t.healthy.load(Ordering::Acquire), draining: t.draining.load(Ordering::Acquire),
            visible_lsn: t.visible_lsn.load(Ordering::Acquire), ewma_latency_us: t.ewma_latency_us.load(Ordering::Relaxed),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct CellTopologyView { pub cell_id: String, pub primary: NodeStatusView, pub replicas: Vec<NodeStatusView> }

pub struct CellTopology { pub primary: Arc<NodeTarget>, pub replicas: Vec<Arc<NodeTarget>> }

pub struct CellPool { pub cell_id: String, topology: RwLock<Arc<CellTopology>>, rr_cursor: AtomicUsize, primary_term: AtomicU64 }

impl CellPool {
    pub fn new(cell_id: impl Into<String>, primary_url: String, replica_urls: Vec<String>) -> Arc<Self> {
        let topo = Arc::new(CellTopology { primary: NodeTarget::new(primary_url), replicas: replica_urls.into_iter().map(NodeTarget::new).collect() });
        Arc::new(Self { cell_id: cell_id.into(), topology: RwLock::new(topo), rr_cursor: AtomicUsize::new(0), primary_term: AtomicU64::new(0) })
    }
    pub fn snapshot(&self) -> Arc<CellTopology> { self.topology.read().clone() }
    pub fn primary(&self) -> Arc<NodeTarget> { self.topology.read().primary.clone() }
    pub fn primary_term(&self) -> u64 { self.primary_term.load(Ordering::Acquire) }

    pub fn set_primary(&self, primary_url: String) { let _ = self.set_primary_with_term(primary_url, None); }

    /// P1-16B / INV-COORD-05: Rejects stale-term primary notifications (`term < current_term`).
    pub fn set_primary_with_term(&self, primary_url: String, term: Option<u64>) -> bool {
        let norm = primary_url.trim_end_matches('/').to_string();
        let mut g = self.topology.write();
        if let Some(t) = term {
            let cur = self.primary_term.load(Ordering::Acquire);
            if t < cur { return false; }
            self.primary_term.store(t, Ordering::Release);
        }
        if g.primary.url == norm { return true; }
        let replicas = g.replicas.iter().filter(|r| r.url != norm).cloned().collect();
        *g = Arc::new(CellTopology { primary: NodeTarget::new(norm), replicas });
        true
    }

    pub fn add_replica(&self, replica_url: String) -> bool {
        let norm = replica_url.trim_end_matches('/').to_string();
        let mut g = self.topology.write();
        if g.primary.url == norm || g.replicas.iter().any(|r| r.url == norm) { return false; }
        let mut replicas = g.replicas.clone();
        replicas.push(NodeTarget::new(norm));
        *g = Arc::new(CellTopology { primary: g.primary.clone(), replicas });
        true
    }

    pub fn remove_replica(&self, replica_url: &str) -> bool {
        let norm = replica_url.trim_end_matches('/');
        let mut g = self.topology.write();
        let mut removed = false;
        let replicas: Vec<_> = g.replicas.iter().filter(|r| {
            if r.url == norm { r.draining.store(true, Ordering::Release); removed = true; false } else { true }
        }).cloned().collect();
        if removed { *g = Arc::new(CellTopology { primary: g.primary.clone(), replicas }); }
        removed
    }

    pub fn view(&self) -> CellTopologyView {
        let topo = self.snapshot();
        CellTopologyView { cell_id: self.cell_id.clone(), primary: NodeStatusView::from_target(&topo.primary), replicas: topo.replicas.iter().map(|r| NodeStatusView::from_target(r)).collect() }
    }

    /// Zero-allocation healthy replica selector preferring caught-up replicas when `min_lsn` is set.
    pub fn pick_replica(&self, min_lsn: Option<Lsn>) -> Option<Arc<NodeTarget>> {
        let topo = self.snapshot();
        let n = topo.replicas.len();
        if n == 0 { return None; }
        let start = self.rr_cursor.fetch_add(1, Ordering::Relaxed) % n;
        let mut best_lagging: Option<(&Arc<NodeTarget>, Lsn)> = None;
        for step in 0..n {
            let r = &topo.replicas[(start + step) % n];
            if !r.healthy.load(Ordering::Acquire) || r.draining.load(Ordering::Acquire) { continue; }
            match min_lsn {
                None => return Some(r.clone()),
                Some(req) => {
                    let lsn = r.visible_lsn.load(Ordering::Acquire);
                    if lsn >= req { return Some(r.clone()); }
                    if best_lagging.is_none_or(|(_, bl)| lsn > bl) { best_lagging = Some((r, lsn)); }
                }
            }
        }
        best_lagging.map(|(r, _)| r.clone())
    }
}

#[derive(Deserialize)]
struct HealthProbe { visible_lsn: Lsn }

pub struct RouterDirectory {
    pub default_cell: Arc<CellPool>,
    pub cells: DashMap<String, Arc<CellPool>>,
    pub tenant_cell_ids: DashMap<String, String>,
    pub client: reqwest::Client,
    cell_ha_configs: DashMap<String, (Option<ObjectStoreConfig>, Option<CoordinatorConfig>)>,
    watched_cells: DashMap<String, ()>,
    topology_store: RwLock<Option<ObjectStoreClient>>,
    topology_revision: AtomicU64,
    shutdown_rx: tokio::sync::watch::Receiver<bool>,
    _owned_shutdown_tx: Option<tokio::sync::watch::Sender<bool>>,
}

impl RouterDirectory {
    pub fn new(default_cell: Arc<CellPool>) -> Arc<Self> { Self::new_with_tls(default_cell, None).expect("default router HTTP client") }
    pub fn new_with_tls(default_cell: Arc<CellPool>, client_tls: Option<&ClientTlsConfig>) -> DbResult<Arc<Self>> {
        let (tx, rx) = tokio::sync::watch::channel(false);
        Self::new_inner(default_cell, client_tls, rx, Some(tx))
    }

    pub fn new_with_tls_and_shutdown(default_cell: Arc<CellPool>, client_tls: Option<&ClientTlsConfig>, shutdown_rx: tokio::sync::watch::Receiver<bool>) -> DbResult<Arc<Self>> {
        Self::new_inner(default_cell, client_tls, shutdown_rx, None)
    }

    fn new_inner(
        default_cell: Arc<CellPool>, client_tls: Option<&ClientTlsConfig>,
        shutdown_rx: tokio::sync::watch::Receiver<bool>, owned_tx: Option<tokio::sync::watch::Sender<bool>>,
    ) -> DbResult<Arc<Self>> {
        let client = build_http_client(client_tls, 128, 3)?;
        let cells = DashMap::new();
        cells.insert(default_cell.cell_id.clone(), default_cell.clone());
        let dir = Arc::new(Self {
            default_cell,
            cells,
            tenant_cell_ids: DashMap::new(),
            client,
            cell_ha_configs: DashMap::new(),
            watched_cells: DashMap::new(),
            topology_store: RwLock::new(None),
            topology_revision: AtomicU64::new(0),
            shutdown_rx: shutdown_rx.clone(),
            _owned_shutdown_tx: owned_tx,
        });
        let poller = dir.clone();
        let mut poll_shutdown = shutdown_rx;
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_millis(200));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    res = poll_shutdown.changed() => { if res.is_err() || *poll_shutdown.borrow() { break; } }
                    _ = ticker.tick() => {
                        let all: Vec<_> = poller.cells.iter().map(|e| e.value().clone()).collect();
                        let mut js = tokio::task::JoinSet::new();
                        for c in all { let p = poller.clone(); js.spawn(async move { p.probe_cell(&c).await; }); }
                        while js.join_next().await.is_some() {}
                    }
                }
            }
        });
        Ok(dir)
    }

    pub fn set_topology_store(&self, store: ObjectStoreClient) {
        *self.topology_store.write() = Some(store);
    }

    pub fn export_persisted_topology(&self, revision: u64) -> PersistedRouterTopology {
        let mut cells: Vec<PersistedCellSpec> = self.cells.iter().map(|e| {
            let pool = e.value();
            let snap = pool.snapshot();
            let (ha_storage, ha_coordinator) = self.cell_ha_configs.get(&pool.cell_id)
                .map(|h| h.value().clone())
                .unwrap_or((None, None));
            PersistedCellSpec {
                cell_id: pool.cell_id.clone(),
                primary_url: snap.primary.url.clone(),
                replica_urls: snap.replicas.iter().map(|r| r.url.clone()).collect(),
                ha_storage,
                ha_coordinator,
            }
        }).collect();
        cells.sort_by(|a, b| a.cell_id.cmp(&b.cell_id));
        let tenant_bindings: BTreeMap<String, String> = self.tenant_cell_ids.iter().map(|e| (e.key().clone(), e.value().clone())).collect();
        PersistedRouterTopology { revision, cells, tenant_bindings }
    }

    pub async fn persist_topology(&self) -> DbResult<()> {
        let Some(store) = self.topology_store.read().clone() else { return Ok(()); };
        let rev = self.topology_revision.fetch_add(1, Ordering::AcqRel) + 1;
        let payload = enc_json(&self.export_persisted_topology(rev))?;
        store.put(ROUTER_TOPOLOGY_OBJECT_PATH, payload).await
    }

    /// Loads persisted multi-cell topology from shared object storage and spawns per-cell HA watchers.
    pub async fn sync_topology_from_store(self: &Arc<Self>) -> DbResult<bool> {
        let Some(store) = self.topology_store.read().clone() else { return Ok(false); };
        let Some(raw) = store.get(ROUTER_TOPOLOGY_OBJECT_PATH).await? else { return Ok(false); };
        let topo: PersistedRouterTopology = dec_json(&raw)?;
        let cur_rev = self.topology_revision.load(Ordering::Acquire);
        if topo.revision <= cur_rev { return Ok(false); }
        self.topology_revision.store(topo.revision, Ordering::Release);
        for spec in topo.cells {
            let pool = self.upsert_cell(spec.cell_id.clone(), spec.primary_url, spec.replica_urls);
            if spec.ha_storage.is_some() || spec.ha_coordinator.is_some() {
                self.ensure_cell_ha_watcher(spec.cell_id, spec.ha_storage, spec.ha_coordinator).await;
            }
            self.probe_cell(&pool).await;
        }
        for (slug, cid) in topo.tenant_bindings {
            if self.cells.contains_key(&cid) {
                self.tenant_cell_ids.insert(slug, cid);
            }
        }
        Ok(true)
    }

    /// P0-4: Dynamically spawns an independent HA leader lease watcher for ANY cell (not only `default_cell`).
    pub async fn ensure_cell_ha_watcher(
        self: &Arc<Self>,
        cell_id: String,
        ha_storage: Option<ObjectStoreConfig>,
        ha_coordinator: Option<CoordinatorConfig>,
    ) -> Option<tokio::task::JoinHandle<()>> {
        if ha_storage.is_none() && ha_coordinator.is_none() { return None; }
        self.cell_ha_configs.insert(cell_id.clone(), (ha_storage.clone(), ha_coordinator.clone()));
        if self.watched_cells.insert(cell_id.clone(), ()).is_some() { return None; }
        let coord_cfg = ha_coordinator.unwrap_or(CoordinatorConfig::ObjectStore);
        let backend = match simpledb_storage::build_lease_backend(&coord_cfg, ha_storage.as_ref()).await {
            Ok(b) => b,
            Err(e) => {
                tracing::warn!(cell = %cell_id, "Router HA watcher init failed: {e}");
                self.watched_cells.remove(&cell_id);
                return None;
            }
        };
        let mut lease_rx = match backend.watch_published_lease(self.shutdown_rx.clone()).await {
            Ok(rx) => rx,
            Err(e) => {
                tracing::warn!(cell = %cell_id, "Router HA lease watch failed: {e}");
                self.watched_cells.remove(&cell_id);
                return None;
            }
        };
        let (dir, mut s_rx) = (self.clone(), self.shutdown_rx.clone());
        Some(tokio::spawn(async move {
            let mut last_term = 0u64;
            let apply = |lease: Option<simpledb_storage::LeaseRecord>, last_term: &mut u64| -> Option<(Arc<CellPool>, u64, String)> {
                let l = lease?;
                let pool = dir.get_cell(&cell_id)?;
                if l.term > *last_term {
                    *last_term = l.term;
                    if pool.primary().url != l.advertise_url.trim_end_matches('/') {
                        tracing::info!(cell = %cell_id, term = l.term, leader = %l.advertise_url, "Router HA watcher detected new cell leader");
                        return Some((pool, l.term, l.advertise_url));
                    }
                }
                None
            };
            let init = lease_rx.borrow().clone();
            if let Some((pool, term, url)) = apply(init, &mut last_term)
                && pool.set_primary_with_term(url, Some(term))
            {
                dir.probe_cell(&pool).await;
            }
            loop {
                tokio::select! {
                    res = s_rx.changed() => { if res.is_err() || *s_rx.borrow() { break; } }
                    res = lease_rx.changed() => {
                        if res.is_err() { break; }
                        let cur = lease_rx.borrow().clone();
                        if let Some((pool, term, url)) = apply(cur, &mut last_term)
                            && pool.set_primary_with_term(url, Some(term))
                        {
                            dir.probe_cell(&pool).await;
                        }
                    }
                }
            }
        }))
    }

    pub fn bind_dedicated_tenant(&self, tenant_slug: String, cell: Arc<CellPool>) {
        let cid = cell.cell_id.clone();
        self.cells.insert(cid.clone(), cell);
        self.tenant_cell_ids.insert(tenant_slug, cid);
    }

    pub fn upsert_cell(&self, cell_id: String, primary_url: String, replica_urls: Vec<String>) -> Arc<CellPool> {
        if let Some(existing) = self.cells.get(&cell_id) {
            let pool = existing.value().clone();
            pool.set_primary(primary_url);
            for r in replica_urls { pool.add_replica(r); }
            return pool;
        }
        let pool = CellPool::new(cell_id.clone(), primary_url, replica_urls);
        self.cells.insert(cell_id, pool.clone());
        pool
    }

    pub fn get_cell(&self, cell_id: &str) -> Option<Arc<CellPool>> { self.cells.get(cell_id).map(|e| e.value().clone()) }

    pub fn bind_tenant_to_cell(&self, tenant_slug: String, cell_id: String) -> bool {
        if !self.cells.contains_key(&cell_id) { return false; }
        self.tenant_cell_ids.insert(tenant_slug, cell_id);
        true
    }

    pub fn resolve_cell(&self, tenant_slug: &str) -> Arc<CellPool> {
        if let Some(cid) = self.tenant_cell_ids.get(tenant_slug) && let Some(pool) = self.cells.get(cid.value()) { return pool.value().clone(); }
        self.default_cell.clone()
    }

    pub fn topology_view(&self) -> serde_json::Value {
        let mut cells: Vec<CellTopologyView> = self.cells.iter().map(|e| e.value().view()).collect();
        cells.sort_by(|a, b| a.cell_id.cmp(&b.cell_id));
        let bindings: BTreeMap<String, String> = self.tenant_cell_ids.iter().map(|e| (e.key().clone(), e.value().clone())).collect();
        serde_json::json!({ "default_cell": self.default_cell.cell_id, "cells": cells, "tenant_bindings": bindings })
    }

    pub async fn probe_cell(&self, cell: &CellPool) {
        let topo = cell.snapshot();
        let mut js = tokio::task::JoinSet::new();
        for node in std::iter::once(topo.primary.clone()).chain(topo.replicas.iter().cloned()) {
            let cli = self.client.clone();
            js.spawn(async move {
                let res = tokio::time::timeout(Duration::from_millis(500), async {
                    let resp = cli.get(format!("{}/v1/health", node.url)).timeout(Duration::from_millis(500)).send().await.ok()?;
                    if !resp.status().is_success() { return None; }
                    resp.json::<HealthProbe>().await.ok()
                }).await;
                match res {
                    Ok(Some(p)) => {
                        node.healthy.store(true, Ordering::Release);
                        node.observe_lsn(p.visible_lsn);
                    }
                    _ => node.healthy.store(false, Ordering::Release),
                }
            });
        }
        while js.join_next().await.is_some() {}
    }
}
