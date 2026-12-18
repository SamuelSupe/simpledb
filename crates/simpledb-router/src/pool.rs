use crate::{busy_err, spawn_poller};
use simpledb_common::cluster::{ManagedRoute, ShardHealth};
mod managed;
use dashmap::DashMap;
use futures::future::join_all;
use parking_lot::RwLock;
use serde::Deserialize;
use simpledb_common::config::{ClientTlsConfig, CoordinatorConfig, ObjectStoreConfig};
use simpledb_common::{DbResult, Lsn, dec_json, enc_json};
use simpledb_server::tls::build_http_client;
use simpledb_storage::ObjectStoreClient;
use simpledb_storage::store::ConditionalPutError;
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

pub const ROUTER_TOPOLOGY_OBJECT_PATH: &str = "router/topology.json";
pub const ROUTER_TOPOLOGY_VERSION_PREFIX: &str = "router/topology/";
const KEEP_VERSIONS: u64 = 64;
const NONCE_HISTORY: usize = 256;
fns! {
    pub fn router_topology_version_path(rev: u64) -> String { format!("{ROUTER_TOPOLOGY_VERSION_PREFIX}{rev:020}.json") }
    fn parse_rev(p: &str) -> Option<u64> { p.rsplit('/').next()?.strip_suffix(".json")?.parse().ok() }
    pub(crate) fn norm_url(u: &str) -> String { u.trim_end_matches('/').into() }
    fn ha_cfg_key(s: &Option<ObjectStoreConfig>, c: &Option<CoordinatorConfig>) -> Vec<u8> { serde_json::to_vec(&(s, c)).unwrap_or_default() }
    fn mk_watched(id: u64, cfg_key: Vec<u8>, stop_tx: tokio::sync::watch::Sender<bool>) -> WatchedCell { WatchedCell { id, cfg_key, stop_tx } }
}
afns! {
    async fn load_topo_rev(st: &ObjectStoreClient, rev: u64) -> DbResult<Option<PersistedRouterTopology>> {
        Ok(st.get(&router_topology_version_path(rev)).await?.and_then(|r| dec_json(&r).ok()))
    }
}
dto! {
    pub struct PersistedCellSpec { pub cell_id: String, pub primary_url: String, #[serde(default)] pub primary_term: u64, #[serde(default)] pub replica_urls: Vec<String>, #[serde(default)] pub ha_storage: Option<ObjectStoreConfig>, #[serde(default)] pub ha_coordinator: Option<CoordinatorConfig> }
    #[derive(Default)] pub struct PersistedRouterTopology { pub revision: u64, pub cells: Vec<PersistedCellSpec>, pub tenant_bindings: BTreeMap<String, String>, #[serde(default)] pub write_nonce: Option<String>, #[serde(default)] pub prev_nonce: Option<String>, #[serde(default)] pub recent_nonces: Vec<String> }
    pub struct NodeStatusView { pub url: String, pub healthy: bool, pub draining: bool, pub visible_lsn: Lsn, pub ewma_latency_us: u64 }
    pub struct CellTopologyView { pub cell_id: String, pub primary: NodeStatusView, pub replicas: Vec<NodeStatusView> }
}
structs! {
    #[derive(Debug)] pub struct NodeTarget { pub url: String, pub healthy: AtomicBool, pub draining: AtomicBool, pub visible_lsn: AtomicU64, pub safe_ts: AtomicU64, pub ewma_latency_us: AtomicU64 }
    pub struct CellTopology { pub primary: Arc<NodeTarget>, pub replicas: Vec<Arc<NodeTarget>> }
    pub struct CellPool { pub cell_id: String, topology: RwLock<Arc<CellTopology>>, rr_cursor: AtomicUsize, primary_term: AtomicU64, has_leader: AtomicBool, verification: RwLock<Option<managed::Verification>> }
    #[derive(Deserialize)] struct HealthProbe { visible_lsn: Lsn, #[serde(default)] safe_ts: u64, #[serde(default)] role: Option<String> }
    struct WatchedCell { id: u64, cfg_key: Vec<u8>, stop_tx: tokio::sync::watch::Sender<bool> }
    pub struct RouterDirectory {
        pub default_cell: Arc<CellPool>, pub cells: DashMap<String, Arc<CellPool>>,
        pub tenant_cell_ids: DashMap<String, String>, pub client: reqwest::Client,
        pub(crate) fused: std::sync::OnceLock<Arc<crate::fused::LocalAccess>>,
        pub(crate) dispatch: crate::dispatch::Metrics, pub(crate) router_id: String,
        managed_cluster: RwLock<Option<String>>, pub(crate) tso_valid_until: RwLock<Option<Instant>>,
        cell_ha_configs: DashMap<String, (Option<ObjectStoreConfig>, Option<CoordinatorConfig>)>,
        watched_cells: DashMap<String, WatchedCell>, next_watcher_id: AtomicU64, topology_store: RwLock<Option<ObjectStoreClient>>,
        etcd_topology: RwLock<Option<Arc<simpledb_catalog::EtcdGlobalCatalog>>>, topology_revision: AtomicU64, topology_nonce: RwLock<Option<String>>,
        topology_recent_nonces: RwLock<Vec<String>>, topology_cas_lock: tokio::sync::Mutex<()>,
        last_sync_started: RwLock<Option<Instant>>, last_unchanged_reactive_sync: RwLock<Option<Instant>>,
        shutdown_rx: tokio::sync::watch::Receiver<bool>, _owned_shutdown_tx: Option<tokio::sync::watch::Sender<bool>>,
    }
}
impl NodeTarget {
    fns! {
        pub fn new(url: String) -> Arc<Self> {
            Arc::new(Self { url: norm_url(&url), healthy: AtomicBool::new(true), draining: AtomicBool::new(false), visible_lsn: AtomicU64::new(0), safe_ts: AtomicU64::new(0), ewma_latency_us: AtomicU64::new(1000) })
        }
        pub fn observe_lsn(&self, lsn: Lsn) { self.visible_lsn.fetch_max(lsn, Ordering::AcqRel); }
        pub fn observe_safe_ts(&self, ts: u64) { self.safe_ts.fetch_max(ts, Ordering::AcqRel); }
        pub fn observe_latency_us(&self, us: u64) { self.ewma_latency_us.store(((self.ewma_latency_us.load(Ordering::Relaxed) * 3 + us) / 4).max(1), Ordering::Relaxed); }
    }
}
impl NodeStatusView {
    fns! {
        fn from_target(t: &NodeTarget) -> Self {
            Self { url: t.url.clone(), healthy: t.healthy.load(Ordering::Acquire), draining: t.draining.load(Ordering::Acquire), visible_lsn: t.visible_lsn.load(Ordering::Acquire), ewma_latency_us: t.ewma_latency_us.load(Ordering::Relaxed) }
        }
    }
}
impl CellPool {
    fns! {
        pub fn new(cell_id: impl Into<String>, primary_url: String, replica_urls: Vec<String>) -> Arc<Self> {
            let norm_p = norm_url(&primary_url);
            let has_leader = !norm_p.is_empty();
            let primary = NodeTarget::new(norm_p);
            if !has_leader { primary.healthy.store(false, Ordering::Release); }
            let topo = CellTopology { primary, replicas: replica_urls.into_iter().map(NodeTarget::new).collect() };
            Arc::new(Self { cell_id: cell_id.into(), topology: RwLock::new(Arc::new(topo)), rr_cursor: AtomicUsize::new(0), primary_term: AtomicU64::new(0), has_leader: AtomicBool::new(has_leader), verification: Default::default() })
        }
        pub fn snapshot(&self) -> Arc<CellTopology> { self.topology.read().clone() }
        pub fn primary(&self) -> Arc<NodeTarget> { self.topology.read().primary.clone() }
        pub fn has_leader(&self) -> bool { self.require_primary().is_ok() }
        pub fn mark_no_leader(&self) { self.invalidate_leader(None); }
        pub fn primary_term(&self) -> u64 { self.primary_term.load(Ordering::Acquire) }
        pub fn set_primary(&self, url: String) { let _ = self.set_primary_with_term(url, None); }
        pub fn set_primary_authoritative(&self, url: String, term: u64) {
            let g = self.topology.write(); if self.is_managed() { return; } self.primary_term.store(term, Ordering::Release); self.swap_primary(g, norm_url(&url), false);
        }
        fn swap_primary(&self, mut g: parking_lot::RwLockWriteGuard<'_, Arc<CellTopology>>, norm: String, demote: bool) {
            if norm.is_empty() {
                self.has_leader.store(false, Ordering::Release);
                g.primary.healthy.store(false, Ordering::Release);
                return;
            }
            if g.primary.url == norm {
                self.has_leader.store(true, Ordering::Release);
                return;
            }
            let was_rep = demote && g.replicas.iter().any(|r| r.url == norm);
            let mut reps: Vec<_> = g.replicas.iter().filter(|r| r.url != norm).cloned().collect();
            if was_rep && !g.primary.url.is_empty() && !reps.iter().any(|r| r.url == g.primary.url) {
                let d = NodeTarget::new(g.primary.url.clone()); d.healthy.store(false, Ordering::Release); reps.push(d);
            }
            *g = Arc::new(CellTopology { primary: NodeTarget::new(norm), replicas: reps });
            self.has_leader.store(true, Ordering::Release);
        }
        pub fn set_primary_with_term(&self, url: String, term: Option<u64>) -> bool {
            let (norm, g) = (norm_url(&url), self.topology.write()); if self.is_managed() { return false; }
            if let Some(t) = term {
                let cur = self.primary_term.load(Ordering::Acquire); ret_if!(t < cur || (t == cur && cur > 0 && g.primary.url != norm), false);
                self.primary_term.store(t, Ordering::Release);
            }
            self.swap_primary(g, norm, true); true
        }
        pub fn add_replica(&self, url: String) -> bool {
            let (norm, mut g) = (norm_url(&url), self.topology.write());
            ret_if!(g.primary.url == norm || g.replicas.iter().any(|r| r.url == norm), false); let mut replicas = g.replicas.clone();
            replicas.push(NodeTarget::new(norm)); *g = Arc::new(CellTopology { primary: g.primary.clone(), replicas }); true
        }
        pub fn sync_replicas_marking_demoted(&self, desired_urls: &[String], demoted: Option<&str>) {
            let desired: Vec<String> = desired_urls.iter().map(|u| norm_url(u)).collect();
            let (mut g, mut ch, mut next) = (self.topology.write(), false, Vec::with_capacity(desired.len())); for r in &g.replicas {
                if r.url != g.primary.url && desired.contains(&r.url) { next.push(r.clone()); }
                else { r.draining.store(true, Ordering::Release); ch = true; }
            }
            for url in desired {
                if url != g.primary.url && !next.iter().any(|r| r.url == url) {
                    let n = NodeTarget::new(url.clone()); when!(demoted == Some(url.as_str()) => n.healthy.store(false, Ordering::Release));
                    next.push(n); ch = true;
                }
            }
            when!(ch => *g = Arc::new(CellTopology { primary: g.primary.clone(), replicas: next }));
        }
        pub fn view(&self) -> CellTopologyView {
            let t = self.snapshot();
            CellTopologyView { cell_id: self.cell_id.clone(), primary: NodeStatusView::from_target(&t.primary), replicas: t.replicas.iter().map(|r| NodeStatusView::from_target(r)).collect() }
        }
        pub fn pick_replica(&self, min_lsn: Option<Lsn>) -> Option<Arc<NodeTarget>> {
            let topo = self.replica_snapshot()?; let n = topo.replicas.len();
            ret_if!(n == 0, None); let start = self.rr_cursor.fetch_add(1, Ordering::Relaxed) % n;
            let mut best: Option<(&Arc<NodeTarget>, Lsn)> = None; for step in 0..n {
                let r = &topo.replicas[(start + step) % n];
                when!(!r.healthy.load(Ordering::Acquire) || r.draining.load(Ordering::Acquire) => continue);
                let Some(req) = min_lsn else { return Some(r.clone()) }; let lsn = r.visible_lsn.load(Ordering::Acquire);
                ret_if!(lsn >= req, Some(r.clone())); when!(best.is_none_or(|(_, bl)| lsn > bl) => best = Some((r, lsn)));
            }
            best.map(|(r, _)| r.clone())
        }
    }
}
impl RouterDirectory {
    fns! {
        pub fn new(dc: Arc<CellPool>) -> Arc<Self> { Self::new_with_tls(dc, None).expect("default router HTTP client") }
        pub fn new_with_tls(dc: Arc<CellPool>, ctls: Option<&ClientTlsConfig>) -> DbResult<Arc<Self>> { let (tx, rx) = tokio::sync::watch::channel(false); Self::new_inner(dc, ctls, rx, Some(tx)) }
        pub fn new_with_tls_and_shutdown(dc: Arc<CellPool>, ctls: Option<&ClientTlsConfig>, sd: tokio::sync::watch::Receiver<bool>) -> DbResult<Arc<Self>> { Self::new_inner(dc, ctls, sd, None) }
        pub fn set_topology_store(&self, store: ObjectStoreClient) { *self.topology_store.write() = Some(store); }
        pub fn has_topology_store(&self) -> bool { self.topology_store.read().is_some() }
        pub fn set_managed_cluster(&self, cluster_id: String) { *self.managed_cluster.write() = Some(cluster_id); }
        pub fn managed_cluster(&self) -> Option<String> { self.managed_cluster.read().clone() }
        pub(crate) fn tso_ready(&self) -> bool { self.tso_valid_until.read().is_none_or(|until| until > Instant::now()) }
        pub fn topology_revision(&self) -> u64 { self.topology_revision.load(Ordering::Acquire) }
        pub fn get_cell(&self, cid: &str) -> Option<Arc<CellPool>> { self.cells.get(cid).map(|e| e.value().clone()) }
        pub fn bind_tenant_to_cell(&self, slug: String, cid: String) -> bool { ret_if!(!self.cells.contains_key(&cid), false); self.tenant_cell_ids.insert(slug, cid); true }
        fn stop_cell_watcher(&self, cid: &str) { if let Some((_, w)) = self.watched_cells.remove(cid) { let _ = w.stop_tx.send(true); } }
        fn commit_topo_meta(&self, rev: u64, nonce: Option<String>, recent: Vec<String>) { self.topology_revision.store(rev, Ordering::Release); *self.topology_nonce.write() = nonce; *self.topology_recent_nonces.write() = recent; }
        #[allow(clippy::too_many_arguments)]
        fn build_dir(dc: Arc<CellPool>, client: reqwest::Client, rev: u64, nonce: Option<String>, recent: Vec<String>, shutdown_rx: tokio::sync::watch::Receiver<bool>, owned_tx: Option<tokio::sync::watch::Sender<bool>>) -> Arc<Self> {
            let cells = DashMap::new(); cells.insert(dc.cell_id.clone(), dc.clone()); Arc::new(Self {
                default_cell: dc, cells, tenant_cell_ids: DashMap::new(), client, fused: Default::default(), dispatch: Default::default(), router_id: format!("router-{}", uuid::Uuid::new_v4().simple()), managed_cluster: RwLock::new(None), tso_valid_until: Default::default(), cell_ha_configs: DashMap::new(),
                watched_cells: DashMap::new(), next_watcher_id: AtomicU64::new(1), topology_store: RwLock::new(None), etcd_topology: RwLock::new(None), topology_revision: AtomicU64::new(rev),
                topology_nonce: RwLock::new(nonce), topology_recent_nonces: RwLock::new(recent),
                topology_cas_lock: tokio::sync::Mutex::new(()), last_sync_started: RwLock::new(None),
                last_unchanged_reactive_sync: RwLock::new(None), shutdown_rx, _owned_shutdown_tx: owned_tx,
            })
        }
        fn new_inner(dc: Arc<CellPool>, ctls: Option<&ClientTlsConfig>, sd: tokio::sync::watch::Receiver<bool>, owned_tx: Option<tokio::sync::watch::Sender<bool>>) -> DbResult<Arc<Self>> {
            let dir = Self::build_dir(dc, build_http_client(ctls, 256, 3)?, 0, None, vec![], sd.clone(), owned_tx); let weak = Arc::downgrade(&dir);
            let mut last_probe = Instant::now() - Duration::from_secs(10);
            spawn_poller(sd, Duration::from_millis(200), false, move || {
                let weak = weak.clone();
                let should_run = weak.upgrade().is_some_and(|p| {
                    let mult = (p.cells.len() / 8).clamp(1, 5) as u64;
                    last_probe.elapsed() >= Duration::from_millis(200 * mult)
                });
                if should_run { last_probe = Instant::now(); }
                async move {
                    if !should_run { return; }
                    let Some(p) = weak.upgrade() else { return };
                    p.probe_cells_concurrently(p.cells.iter().map(|e| e.value().clone()).collect()).await;
                }
            }); Ok(dir)
        }
        fn new_scratch_from(&self, snap: &PersistedRouterTopology) -> Arc<Self> {
            let ds = self.default_cell.snapshot();
            let dc = CellPool::new(self.default_cell.cell_id.clone(), ds.primary.url.clone(), ds.replicas.iter().map(|r| r.url.clone()).collect());
            dc.primary_term.store(self.default_cell.primary_term(), Ordering::Release);
            let s = Self::build_dir(dc, self.client.clone(), snap.revision, snap.write_nonce.clone(), snap.recent_nonces.clone(), tokio::sync::watch::channel(true).1, None);
            s.apply_topology_preserve_higher_terms(snap, true); s
        }
        pub fn export_persisted_topology(&self, revision: u64) -> PersistedRouterTopology {
            let mut cells: Vec<_> = self.cells.iter().map(|e| {
                let (p, s) = (e.value(), e.value().snapshot());
                let (ha_storage, ha_coordinator) = self.cell_ha_configs.get(&p.cell_id).map_or((None, None), |h| h.value().clone());
                PersistedCellSpec { cell_id: p.cell_id.clone(), primary_url: s.primary.url.clone(), primary_term: p.primary_term(), replica_urls: s.replicas.iter().map(|r| r.url.clone()).collect(), ha_storage, ha_coordinator }
            }).collect(); cells.sort_by(|a, b| a.cell_id.cmp(&b.cell_id));
            let tenant_bindings = self.tenant_cell_ids.iter().map(|e| (e.key().clone(), e.value().clone())).collect();
            PersistedRouterTopology { revision, cells, tenant_bindings, write_nonce: self.topology_nonce.read().clone(), prev_nonce: None, recent_nonces: self.topology_recent_nonces.read().clone() }
        }
        fn apply_topology_preserve_higher_terms(&self, snap: &PersistedRouterTopology, allow_downgrade: bool) {
            if self.managed_cluster.read().is_some() {
                // M1.4: In managed HA mode, cell membership & primary terms are authoritative from
                // `_global/ha/spec` + per-LS `watch_published_lease`; only sync tenant bindings here.
                self.tenant_cell_ids.retain(|s, _| snap.tenant_bindings.contains_key(s));
                for (s, cid) in &snap.tenant_bindings { when!(self.cells.contains_key(cid) => { self.tenant_cell_ids.insert(s.clone(), cid.clone()); }); }
                return;
            }
            let (keep, def_id): (HashSet<&str>, &str) = (snap.cells.iter().map(|c| c.cell_id.as_str()).collect(), &self.default_cell.cell_id);
            self.cells.retain(|cid, _| {
                let live = cid == def_id || keep.contains(cid.as_str()); if !live { self.cell_ha_configs.remove(cid); self.stop_cell_watcher(cid); }
                live
            }); for sp in &snap.cells {
                if let Some(ex) = self.cells.get(&sp.cell_id) {
                    let (p, cur_t) = (ex.value().clone(), ex.value().primary_term()); let prev = p.primary().url.clone();
                    let sp_primary = norm_url(&sp.primary_url); let changed = prev != sp_primary;
                    let apply_p = allow_downgrade || cur_t == 0 || sp.primary_term >= cur_t;
                    when!(apply_p => p.set_primary_authoritative(sp.primary_url.clone(), sp.primary_term));
                    // R5-D5: When preserving a higher local term (`!apply_p`), the stale snapshot's
                    // `sp.primary_url` is a demoted former primary; include it in desired replicas
                    // so stale-term syncs never drop healthy demoted replicas or erase them on CAS.
                    if !apply_p && !sp_primary.is_empty() && sp_primary != prev {
                        let mut desired = sp.replica_urls.clone(); desired.push(sp_primary.clone());
                        p.sync_replicas_marking_demoted(&desired, Some(sp_primary.as_str()));
                    } else { p.sync_replicas_marking_demoted(&sp.replica_urls, (apply_p && changed).then_some(prev.as_str())); }
                } else {
                    let p = CellPool::new(sp.cell_id.clone(), sp.primary_url.clone(), sp.replica_urls.clone());
                    when!(sp.primary_term > 0 => p.primary_term.store(sp.primary_term, Ordering::Release)); self.cells.insert(sp.cell_id.clone(), p);
                }
                if sp.ha_storage.is_some() || sp.ha_coordinator.is_some() {
                    self.cell_ha_configs.insert(sp.cell_id.clone(), (sp.ha_storage.clone(), sp.ha_coordinator.clone()));
                } else { self.cell_ha_configs.remove(&sp.cell_id); self.stop_cell_watcher(&sp.cell_id); }
            }
            self.tenant_cell_ids.retain(|s, _| snap.tenant_bindings.contains_key(s));
            for (s, cid) in &snap.tenant_bindings { when!(self.cells.contains_key(cid) => { self.tenant_cell_ids.insert(s.clone(), cid.clone()); }); }
        }
        pub fn upsert_cell(&self, cid: String, primary_url: String, replica_urls: Vec<String>) -> Arc<CellPool> {
            if let Some(ex) = self.cells.get(&cid) {
                let p = ex.value().clone(); p.set_primary(primary_url); for r in replica_urls { p.add_replica(r); }
                return p;
            }
            let p = CellPool::new(cid.clone(), primary_url, replica_urls); self.cells.insert(cid, p.clone()); p
        }
        pub fn resolve_cell(&self, slug: &str) -> Arc<CellPool> {
            self.tenant_cell_ids.get(slug).and_then(|cid| self.cells.get(cid.value()).map(|p| p.value().clone())).unwrap_or_else(|| self.default_cell.clone())
        }
        pub fn topology_view(&self) -> serde_json::Value {
            let mut cells: Vec<_> = self.cells.iter().map(|e| e.value().view()).collect(); cells.sort_by(|a, b| a.cell_id.cmp(&b.cell_id));
            let bindings: BTreeMap<_, _> = self.tenant_cell_ids.iter().map(|e| (e.key().clone(), e.value().clone())).collect();
            serde_json::json!({ "default_cell": self.default_cell.cell_id, "cells": cells, "tenant_bindings": bindings })
        }
    }
    afns! {
        async fn load_latest_topology(&self, store: &ObjectStoreClient, after: u64) -> DbResult<Option<PersistedRouterTopology>> {
            let mut revs: Vec<(u64, String)> = store.list_prefix(ROUTER_TOPOLOGY_VERSION_PREFIX).await?.into_iter().filter_map(|p| parse_rev(&p).filter(|&r| r > after).map(|r| (r, p))).collect();
            revs.sort_by_key(|(r, _)| *r);
            for (_, p) in revs.iter().rev() { if let Some(raw) = store.get(p).await? { return Ok(Some(dec_json(&raw)?)); } }
            ret_if!(after > 0, Ok(None)); store.get(ROUTER_TOPOLOGY_OBJECT_PATH).await?.map(|r| dec_json(&r)).transpose()
        }
        async fn apply_loaded_topology(self: &Arc<Self>, topo: PersistedRouterTopology) -> Vec<Arc<CellPool>> {
            self.apply_topology_preserve_higher_terms(&topo, false); self.commit_topo_meta(topo.revision, topo.write_nonce, topo.recent_nonces);
            let mut to_probe = Vec::with_capacity(topo.cells.len()); for sp in topo.cells {
                to_probe.extend(self.get_cell(&sp.cell_id));
                if sp.ha_storage.is_some() || sp.ha_coordinator.is_some() { self.ensure_cell_ha_watcher(sp.cell_id, sp.ha_storage, sp.ha_coordinator).await; }
            }
            to_probe
        }
        async fn apply_and_spawn_probe(self: &Arc<Self>, topo: PersistedRouterTopology) {
            let (d, pools) = (self.clone(), self.apply_loaded_topology(topo).await);
            tokio::spawn(async move { d.probe_cells_concurrently(pools).await });
        }
        pub async fn probe_cells_concurrently(self: &Arc<Self>, pools: Vec<Arc<CellPool>>) {
            use futures::stream::{self, StreamExt};
            #[derive(Deserialize)]
            struct DnHealthResp { shards: std::collections::HashMap<String, HealthProbe> }
            // Group `/ls/{id}` Multi-LS targets by DataNode origin so 1 HTTP call probes all LSs on a DataNode.
            let mut by_origin: BTreeMap<String, Vec<(bool, String, Arc<NodeTarget>)>> = BTreeMap::new();
            let mut standalone: Vec<Arc<CellPool>> = Vec::new();
            for pool in pools {
                if pool.is_managed() { continue; }
                let topo = pool.snapshot();
                let pool_has_leader = pool.has_leader();
                let mut any_standalone = false;
                for (is_p, node) in std::iter::once((true, topo.primary.clone())).chain(topo.replicas.iter().cloned().map(|r| (false, r))) {
                    if node.url.is_empty() || (is_p && !pool_has_leader) {
                        node.healthy.store(false, Ordering::Release);
                        continue;
                    }
                    let ep = simpledb_proto::LsEndpoint::parse(&node.url);
                    if let Some(ls_id) = ep.ls_id {
                        by_origin.entry(ep.origin).or_default().push((is_p, ls_id, node));
                    } else {
                        any_standalone = true;
                    }
                }
                if any_standalone { standalone.push(pool); }
            }
            let dn_futs = by_origin.into_iter().map(|(origin, items)| async move {
                let res = tokio::time::timeout(Duration::from_millis(500), async {
                    let r = self.client.get(format!("{origin}/v1/datanode/health")).timeout(Duration::from_millis(500)).send().await.ok()?;
                    r.status().is_success().then_some(())?;
                    r.json::<DnHealthResp>().await.ok()
                }).await;
                if let Ok(Some(dn_h)) = res {
                    for (is_p, ls_id, node) in items {
                        let expect = if is_p { "primary" } else { "replica" };
                        match dn_h.shards.get(&ls_id) {
                            Some(p) if p.role.as_deref() == Some(expect) => {
                                node.healthy.store(true, Ordering::Release);
                                node.observe_lsn(p.visible_lsn);
                                node.observe_safe_ts(p.safe_ts);
                            }
                            _ => node.healthy.store(false, Ordering::Release),
                        }
                    }
                } else {
                    // Fallback to individual `/v1/health` if remote is not a Multi-LS DataNode.
                    join_all(items.into_iter().map(|(is_p, _, node)| async move {
                        let r = tokio::time::timeout(Duration::from_millis(500), async {
                            let resp = self.client.get(format!("{}/v1/health", node.url)).timeout(Duration::from_millis(500)).send().await.ok()?;
                            resp.status().is_success().then_some(())?;
                            resp.json::<HealthProbe>().await.ok()
                        }).await;
                        let expect = if is_p { "primary" } else { "replica" };
                        match r {
                            Ok(Some(p)) if p.role.as_deref() == Some(expect) => {
                                node.healthy.store(true, Ordering::Release);
                                node.observe_lsn(p.visible_lsn);
                                node.observe_safe_ts(p.safe_ts);
                            }
                            _ => node.healthy.store(false, Ordering::Release),
                        }
                    })).await;
                }
            });
            let cell_futs = standalone.into_iter().map(|p| async move { self.probe_cell(&p).await });
            futures::future::join(
                stream::iter(dn_futs).buffer_unordered(32).collect::<Vec<_>>(),
                stream::iter(cell_futs).buffer_unordered(32).collect::<Vec<_>>(),
            ).await;
        }
        pub async fn sync_topology_from_store(self: &Arc<Self>) -> DbResult<bool> { self.sync_topology_inner(None, true).await }
        pub async fn sync_topology_if_stale(self: &Arc<Self>, min_started: Instant) -> DbResult<bool> { self.sync_topology_inner(Some(min_started), false).await }
        pub async fn probe_cell(&self, cell: &CellPool) {
            if cell.is_managed() { return; }
            let topo = cell.snapshot();
            let has_leader = cell.has_leader();
            let nodes = std::iter::once((true, topo.primary.clone())).chain(topo.replicas.iter().cloned().map(|r| (false, r)));
            join_all(nodes.map(|(is_p, node)| async move {
                if node.url.is_empty() || (is_p && !has_leader) {
                    node.healthy.store(false, Ordering::Release);
                    return;
                }
                let res = tokio::time::timeout(Duration::from_millis(500), async {
                    let r = self.client.get(format!("{}/v1/health", node.url)).timeout(Duration::from_millis(500)).send().await.ok()?;
                    r.status().is_success().then_some(())?; r.json::<HealthProbe>().await.ok()
                }).await; let expect = if is_p { "primary" } else { "replica" }; match res {
                    Ok(Some(p)) if p.role.as_deref() == Some(expect) => { node.healthy.store(true, Ordering::Release); node.observe_lsn(p.visible_lsn); node.observe_safe_ts(p.safe_ts); }
                    _ => node.healthy.store(false, Ordering::Release),
                }
            })).await;
        }
    }
    /// Attach an etcd catalog as a live topology Watch channel (`{base}/topology/current`),
    /// eliminating periodic S3 `list_prefix` polling when etcd is available.
    pub fn attach_etcd_topology(
        self: &Arc<Self>, etcd: Arc<simpledb_catalog::EtcdGlobalCatalog>, stop_rx: tokio::sync::watch::Receiver<bool>,
    ) -> tokio::task::JoinHandle<()> {
        *self.etcd_topology.write() = Some(etcd.clone()); let weak = Arc::downgrade(self); etcd.spawn_watch_topology(
            stop_rx, Arc::new(move |raw| {
                let Some(dir) = weak.upgrade() else { return }; let Ok(topo) = dec_json::<PersistedRouterTopology>(&raw) else { return };
                if topo.revision <= dir.topology_revision() { return; }
                if let Ok(rt) = tokio::runtime::Handle::try_current() {
                    rt.spawn(async move {
                        let _g = dir.topology_cas_lock.lock().await;
                        if topo.revision > dir.topology_revision() { dir.apply_and_spawn_probe(topo).await; }
                    });
                }
            }),
        )
    }
    pub async fn cas_mutate_draft_if_changed<R>(
        self: &Arc<Self>, mut mutate_draft: impl FnMut(&mut PersistedRouterTopology) -> (bool, R),
    ) -> DbResult<R> {
        let _guard = self.topology_cas_lock.lock().await; let Some(store) = self.topology_store.read().clone() else {
            let etcd_opt = self.etcd_topology.read().clone(); if let Some(etcd) = etcd_opt {
                for _ in 0..16 {
                    let existing = etcd.get_topology_with_rev().await?; let expected_mod_rev = if let Some((raw, mrev)) = existing {
                        if let Ok(remote) = dec_json::<PersistedRouterTopology>(&raw) && remote.revision > self.topology_revision()
                        { self.apply_and_spawn_probe(remote).await; }
                        mrev
                    } else { 0 }; let mut d = self.export_persisted_topology(self.topology_revision());
                    let (ch, out) = mutate_draft(&mut d); ret_if!(!ch, Ok(out));
                    d.revision = self.topology_revision().saturating_add(1); let raw = enc_json(&d)?;
                    if etcd.cas_put_topology(raw.to_vec(), expected_mod_rev).await? {
                        self.apply_topology_preserve_higher_terms(&d, false); self.topology_revision.store(d.revision, Ordering::Release);
                        return Ok(out);
                    }
                }
                return Err(busy_err("etcd router topology CAS contention exceeded retry budget"));
            }
            let mut d = self.export_persisted_topology(self.topology_revision()); let (ch, out) = mutate_draft(&mut d); if ch {
                d.revision = self.topology_revision().saturating_add(1); self.apply_topology_preserve_higher_terms(&d, false);
                self.topology_revision.store(d.revision, Ordering::Release);
            }
            return Ok(out);
        }; for _ in 0..32 {
            let cur_rev = self.topology_revision(); if let Some(newer) = self.load_latest_topology(&store, cur_rev).await? && newer.revision > cur_rev
            { self.apply_and_spawn_probe(newer).await; }
            let next_rev = self.topology_revision() + 1; let mut next = self.export_persisted_topology(next_rev);
            let parent_nonce = next.write_nonce.clone(); let (changed, out) = mutate_draft(&mut next);
            ret_if!(!changed, Ok(out)); let nonce = simpledb_common::short_id("tn", 12);
            (next.revision, next.write_nonce, next.prev_nonce) = (next_rev, Some(nonce.clone()), parent_nonce);
            next.recent_nonces.push(nonce.clone());
            if next.recent_nonces.len() > NONCE_HISTORY { let n = next.recent_nonces.len() - NONCE_HISTORY; next.recent_nonces.drain(0..n); }
            let path = router_topology_version_path(next_rev); match store.put_if_not_exists(&path, enc_json(&next)?).await {
                Ok(()) => {
                    let mut live: Vec<u64> = store.list_prefix(ROUTER_TOPOLOGY_VERSION_PREFIX).await?.into_iter()
                        .filter_map(|p| parse_rev(&p)).collect();
                    live.sort_unstable(); let max_live = live.last().copied().unwrap_or(next_rev); if max_live > next_rev {
                        // BUG-82: verify canonical chain membership before declaring committed.
                        let mut tip = load_topo_rev(&store, max_live).await?;
                        if tip.is_none() { tip = self.load_latest_topology(&store, next_rev).await?; }
                        let tip_rev = tip.as_ref().map_or(max_live, |t| t.revision);
                        let next_succ = if live.binary_search(&(next_rev + 1)).is_ok() { load_topo_rev(&store, next_rev + 1).await? } else { None };
                        let committed = if let Some(s) = next_succ { s.prev_nonce.as_deref() == Some(nonce.as_str()) } else if let Some(ref t) = tip {
                            if t.recent_nonces.iter().any(|n| n == &nonce) { true } else if tip_rev.saturating_sub(next_rev) >= NONCE_HISTORY as u64 {
                                if live.binary_search(&next_rev).is_ok() { let _ = store.delete(&path).await; }
                                self.apply_and_spawn_probe(t.clone()).await;
                                return Err(busy_err("router topology CAS outcome ambiguous after heavy pruning"));
                            } else { false }
                        } else { return Err(busy_err("router topology CAS outcome ambiguous after heavy pruning")); };
                        if !committed { if live.binary_search(&next_rev).is_ok() { let _ = store.delete(&path).await; } continue; }
                        if let Some(t) = tip {
                            self.apply_and_spawn_probe(t).await;
                        } else if let Some(t) = self.load_latest_topology(&store, 0).await? { self.apply_and_spawn_probe(t).await; } else { self.apply_and_spawn_probe(next).await; }
                        return Ok(out);
                    }
                    self.apply_topology_preserve_higher_terms(&next, false); let etcd_opt = self.etcd_topology.read().clone();
                    if let Some(etcd) = etcd_opt && let Ok(raw) = enc_json(&next)
                    {
                        // Guard etcd mirror write with CAS so a delayed older revision never overwrites a newer one.
                        for _ in 0..4 {
                            let Ok(existing) = etcd.get_topology_with_rev().await else { break }; let mrev = match existing {
                                Some((eb, mr)) => {
                                    if dec_json::<PersistedRouterTopology>(&eb).is_ok_and(|r| r.revision >= next.revision)
                                    { break; }
                                    mr
                                }
                                None => 0,
                            }; if matches!(etcd.cas_put_topology(raw.to_vec(), mrev).await, Ok(true)) { break; }
                        }
                    }
                    self.commit_topo_meta(next_rev, Some(nonce), next.recent_nonces); *self.last_unchanged_reactive_sync.write() = None;
                    for r in live.into_iter().filter(|&r| next_rev > KEEP_VERSIONS && r + KEEP_VERSIONS <= next_rev)
                    { let _ = store.delete(&router_topology_version_path(r)).await; }
                    return Ok(out);
                }
                Err(ConditionalPutError::AlreadyExists) => continue, Err(ConditionalPutError::Other(e)) => return Err(e),
            }
        }
        Err(busy_err("router topology CAS contention exceeded retry budget"))
    }
    pub async fn cas_mutate_draft<R>(self: &Arc<Self>, mut f: impl FnMut(&mut PersistedRouterTopology) -> R) -> DbResult<R> { self.cas_mutate_draft_if_changed(|d| (true, f(d))).await }
    pub async fn cas_mutate_topology<R>(self: &Arc<Self>, mut f: impl FnMut(&Arc<Self>) -> R) -> DbResult<R> {
        ret_if!(self.topology_store.read().is_none(), Ok(f(self))); self.cas_mutate_draft_if_changed(|draft| {
            let s = self.new_scratch_from(draft); let out = f(&s); *draft = s.export_persisted_topology(draft.revision); (true, out)
        }).await
    }
    afns! {
        async fn sync_topology_inner(self: &Arc<Self>, min_started: Option<Instant>, blocking_probe: bool) -> DbResult<bool> {
            const CD: Duration = Duration::from_millis(250);
            let Some(store) = self.topology_store.read().clone() else { return Ok(false); };
            let recent = || self.last_unchanged_reactive_sync.read().is_some_and(|t| t.elapsed() < CD);
            ret_if!(min_started.is_some() && recent(), Ok(false)); let pools = {
                let _g = self.topology_cas_lock.lock().await;
                if let Some(ms) = min_started { ret_if!(self.last_sync_started.read().is_some_and(|t| t >= ms) || recent(), Ok(false)); }
                let (started, cur_rev) = (Instant::now(), self.topology_revision()); let loaded = self.load_latest_topology(&store, cur_rev).await?;
                *self.last_sync_started.write() = Some(started); let Some(topo) = loaded.filter(|t| t.revision > cur_rev) else {
                    *self.last_unchanged_reactive_sync.write() = min_started.map(|_| Instant::now()); return Ok(false);
                }; *self.last_unchanged_reactive_sync.write() = None; self.apply_loaded_topology(topo).await
            };
            if blocking_probe { self.probe_cells_concurrently(pools).await; } else { let d = self.clone(); tokio::spawn(async move { d.probe_cells_concurrently(pools).await }); }
            Ok(true)
        }
    }
    pub async fn ensure_cell_ha_watcher(
        self: &Arc<Self>, cell_id: String, ha_storage: Option<ObjectStoreConfig>, ha_coordinator: Option<CoordinatorConfig>,
    ) -> Option<tokio::task::JoinHandle<()>> {
        if ha_storage.is_none() && ha_coordinator.is_none() { self.stop_cell_watcher(&cell_id); return None; }
        self.cell_ha_configs.insert(cell_id.clone(), (ha_storage.clone(), ha_coordinator.clone()));
        let key = ha_cfg_key(&ha_storage, &ha_coordinator); ret_if!(self.watched_cells.get(&cell_id).is_some_and(|ex| ex.cfg_key == key), None);
        let my_id = self.next_watcher_id.fetch_add(1, Ordering::Relaxed); let (stop_tx, mut stop_rx) = tokio::sync::watch::channel(false);
        if let Some(old) = self.watched_cells.insert(cell_id.clone(), mk_watched(my_id, key, stop_tx))
        { let _ = old.stop_tx.send(true); }
        let (weak, mut s_rx) = (Arc::downgrade(self), self.shutdown_rx.clone()); let coord = ha_coordinator.unwrap_or(CoordinatorConfig::ObjectStore);
        Some(tokio::spawn(async move {
            let (mut last_term, mut backoff, mut saw_leader) = (0u64, 200u64, false); 'outer: while !*s_rx.borrow() && !*stop_rx.borrow() {
                if weak.upgrade().is_none() { break; }
                let (wtx, wrx) = tokio::sync::watch::channel(false); let res = tokio::select! {
                    biased; _ = crate::wait_shutdown(&mut s_rx) => { let _ = wtx.send(true); break 'outer; }
                    _ = crate::wait_shutdown(&mut stop_rx) => { let _ = wtx.send(true); break 'outer; }
                    r = async { simpledb_storage::build_lease_backend(&coord, ha_storage.as_ref()).await?.watch_published_lease(wrx).await } => r,
                }; let mut lrx = match res {
                    Ok(rx) => { backoff = 200; rx }
                    Err(e) => {
                        let _ = wtx.send(true); tracing::warn!(cell = %cell_id, "Router HA watch/init failed: {e}"); tokio::select! {
                            biased; _ = crate::wait_shutdown(&mut s_rx) => break 'outer,
                            _ = crate::wait_shutdown(&mut stop_rx) => break 'outer, _ = tokio::time::sleep(Duration::from_millis(backoff)) => {}
                        }
                        backoff = (backoff * 2).min(5_000); continue;
                    }
                }; loop {
                    let Some(dir) = weak.upgrade() else { let _ = wtx.send(true); break 'outer; }; let cur_l = lrx.borrow().clone();
                    match cur_l {
                        Some(l) => {
                            saw_leader = true;
                            if let Some(p) = dir.get_cell(&cell_id) && (l.term > last_term || (l.term == last_term && !p.has_leader())) {
                                last_term = l.term;
                                if p.is_managed() { p.invalidate_leader(Some(l.term)); }
                                else if p.set_primary_with_term(l.advertise_url, Some(l.term)) { dir.probe_cell(&p).await; }
                            }
                        }
                        None => {
                            if saw_leader && let Some(p) = dir.get_cell(&cell_id) {
                                p.mark_no_leader();
                            }
                        }
                    }
                    drop(dir); let closed = tokio::select! {
                        biased; _ = crate::wait_shutdown(&mut s_rx) => { let _ = wtx.send(true); break 'outer; }
                        _ = crate::wait_shutdown(&mut stop_rx) => { let _ = wtx.send(true); break 'outer; }
                        r = lrx.changed() => r.is_err(),
                    }; if closed {
                        let _ = wtx.send(true); tokio::select! {
                            biased; _ = crate::wait_shutdown(&mut s_rx) => break 'outer,
                            _ = crate::wait_shutdown(&mut stop_rx) => break 'outer, _ = tokio::time::sleep(Duration::from_millis(200)) => {}
                        }
                        break;
                    }
                }
            }
            if let Some(dir) = weak.upgrade() { dir.watched_cells.remove_if(&cell_id, |_, w| w.id == my_id); }
        }))
    }
    pub async fn sync_cell_ha_primary_once(&self, cell_id: &str, ha_storage: Option<&ObjectStoreConfig>, ha_coordinator: Option<&CoordinatorConfig>) {
        let coord = ha_coordinator.cloned().unwrap_or(CoordinatorConfig::ObjectStore); let res = tokio::time::timeout(Duration::from_secs(2), async {
            simpledb_storage::build_lease_backend(&coord, ha_storage).await?.read_published_lease().await
        }).await; if let Ok(Ok(Some(l))) = res && let Some(p) = self.get_cell(cell_id)
        { p.set_primary_with_term(l.advertise_url, Some(l.term)); }
    }
    /// M1.4: Attach all streams from a validated `ManagedClusterSpec` so both default and
    /// non-default cells run identical per-LS `watch_published_lease` HA watchers with
    /// explicit `NoLeader` state until a primary lease is published.
    pub async fn attach_managed_cluster(
        self: &Arc<Self>,
        spec: &simpledb_common::cluster::ManagedClusterSpec,
        base_etcd: &simpledb_common::config::EtcdConfig,
    ) -> Vec<tokio::task::JoinHandle<()>> {
        self.set_managed_cluster(spec.cluster_id.clone());
        let mut handles = Vec::with_capacity(spec.streams.len());
        for s in &spec.streams {
            let pool = if s.id == self.default_cell.cell_id {
                self.default_cell.clone()
            } else {
                let pool = CellPool::new(s.id.clone(), String::new(), Vec::new());
                self.cells.insert(s.id.clone(),pool.clone());
                pool
            };
            *pool.verification.write() = Some(managed::Verification::default());
            let mut ec = base_etcd.clone();
            ec.cell_id = s.id.clone();
            ec.mode = simpledb_common::config::EtcdCoordMode::Full;
            let coord = Some(CoordinatorConfig::Etcd(ec));
            if let Some(h) = self.ensure_cell_ha_watcher(s.id.clone(), None, coord).await {
                handles.push(h);
            }
        }
        handles
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    /// R5-D5: When a router holds a higher HA primary term than a synced persisted topology
    /// snapshot (`!apply_p`), the stale snapshot's `primary_url` is a demoted former primary and
    /// must remain in `replicas` (never drained/dropped or erased on subsequent CAS exports).
    #[tokio::test]
    async fn r5_d5_stale_term_topology_sync_preserves_demoted_primary_replica() {
        let cell = CellPool::new("cell-1", "http://node-a:8080".into(), vec!["http://node-b:8080".into()]);
        cell.primary_term.store(1, Ordering::Release); let dir = RouterDirectory::new(cell.clone());
        // HA failover promotes node-b at term 2 -> node-a becomes a replica and is probed healthy.
        assert!(cell.set_primary_with_term("http://node-b:8080".into(), Some(2))); assert_eq!(cell.primary().url, "http://node-b:8080");
        assert_eq!(cell.primary_term(), 2); {
            let snap = cell.snapshot(); assert_eq!(snap.replicas.len(), 1);
            assert_eq!(snap.replicas[0].url, "http://node-a:8080"); snap.replicas[0].healthy.store(true, Ordering::Release);
        }
        // Another router at stale term 1 writes rev 2 carrying {primary: node-a, term: 1, replicas: [node-b]}.
        let stale = PersistedRouterTopology {
            revision: 2, cells: vec![PersistedCellSpec {
                cell_id: "cell-1".into(), primary_url: "http://node-a:8080".into(), primary_term: 1, replica_urls: vec!["http://node-b:8080".into()],
                ha_storage: None, ha_coordinator: None,
            }], tenant_bindings: BTreeMap::new(), write_nonce: None, prev_nonce: None, recent_nonces: vec![],
        }; dir.apply_topology_preserve_higher_terms(&stale, false);
        // node-b must stay primary at term 2 AND node-a must remain a healthy, non-draining replica!
        let after = cell.snapshot(); assert_eq!(after.primary.url, "http://node-b:8080");
        assert_eq!(cell.primary_term(), 2); assert_eq!(after.replicas.len(), 1, "demoted replica node-a must not be dropped");
        assert_eq!(after.replicas[0].url, "http://node-a:8080"); assert!(after.replicas[0].healthy.load(Ordering::Acquire));
        assert!(!after.replicas[0].draining.load(Ordering::Acquire));
        let exported = dir.export_persisted_topology(3); assert_eq!(exported.cells[0].primary_url, "http://node-b:8080");
        assert_eq!(exported.cells[0].replica_urls, vec!["http://node-a:8080".to_string()]);
    }
}
