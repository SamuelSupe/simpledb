//! Internal HTTP framing. Bind requests and replies to the cluster incarnation, peers,
//! endpoint and a fresh nonce. Replicated commands must also deduplicate retries.
use crate::{Message, Outbound, Peer, fault};
use axum::{
    Extension, Router,
    extract::{DefaultBodyLimit, State},
    http::StatusCode,
    routing::post,
};
use bytes::Bytes;
use hmac::{Hmac, Mac};
use parking_lot::RwLock;
use protobuf::Message as _;
use raft::eraftpb::MessageType;
use sha2::{Digest, Sha256};
use simpledb_common::{
    DbResult,
    native::{ClusterSpec, Group, Node},
};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Semaphore, mpsc};
use uuid::Uuid;
mod read_replies;
use read_replies::{Probe, ReadReplies};
// Frame layout: [mac(32) | from(8) | to(8) | nonce(16) | sent_ms(8) | payload...]
const HDR_PLAIN: usize = 8 + 8 + 16 + 8;
const FRAME: usize = 32 + HDR_PLAIN;
const MAX_FRAME_SKEW_MS: u64 = 60_000;
// SEC-11: A frame with future skew `sent_ms = now + MAX_FRAME_SKEW_MS` remains within
// the timestamp skew window until `now + 2 * MAX_FRAME_SKEW_MS`, so replay retention
// MUST cover at least `2 * MAX_FRAME_SKEW_MS` plus safety margin.
const REPLAY_TTL_MS: u64 = 2 * MAX_FRAME_SKEW_MS + 5_000;
const REPLAY_SHARDS: usize = 16;
const MAX_REPLAY_ENTRIES_PER_SHARD: usize = 32_768;
const LIMIT: usize = 64 << 20;
const PATH: &str = "/internal/v1/raft";
const BATCH_PATH: &str = "/internal/v1/raft/batch";
const SNAP_PATH: &str = "/internal/v1/snapshot";
const READ_PATH: &str = "/internal/v1/raft/read";
const READ_LIMIT: usize = 24 + 512;
const MAX_BATCH_MSGS: usize = 64;
const MAX_BATCH_BYTES: usize = 2 << 20;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransportLane {
    Control,
    Oltp,
    Bulk,
}

struct EndpointEntry {
    node: Node,
    raft_url: reqwest::Url,
    batch_url: reqwest::Url,
    read_url: reqwest::Url,
    snap_url: reqwest::Url,
    cluster_url: reqwest::Url,
    base: String,
    verified_der: std::sync::OnceLock<Vec<u8>>,
}
impl EndpointEntry {
    fn new(node: Node) -> Self {
        let base = node.internal.trim_end_matches('/').to_owned();
        let parse = |suffix: &str| {
            reqwest::Url::parse(&format!("{base}{suffix}"))
                .unwrap_or_else(|_| reqwest::Url::parse("http://127.0.0.1:1/").unwrap())
        };
        let raft_url = parse(PATH);
        let batch_url = parse(BATCH_PATH);
        let read_url = parse(READ_PATH);
        let snap_url = parse(SNAP_PATH);
        let cluster_url = parse("/internal/v1/cluster");
        Self {
            node,
            raft_url,
            batch_url,
            read_url,
            snap_url,
            cluster_url,
            base,
            verified_der: std::sync::OnceLock::new(),
        }
    }
    fn url(&self, path: &str) -> DbResult<reqwest::Url> {
        match path {
            PATH => Ok(self.raft_url.clone()),
            BATCH_PATH => Ok(self.batch_url.clone()),
            READ_PATH => Ok(self.read_url.clone()),
            SNAP_PATH => Ok(self.snap_url.clone()),
            "/internal/v1/cluster" => Ok(self.cluster_url.clone()),
            other => reqwest::Url::parse(&format!("{}{other}", self.base)).map_err(fault),
        }
    }
}

#[derive(Default)]
struct SenderReplayState {
    seen: HashMap<Uuid, (u64, u64)>,
    order: VecDeque<(u64, u64, Uuid)>,
}

#[derive(Default)]
struct ReplayCache {
    by_sender: HashMap<u64, SenderReplayState>,
}
type EvictedWatermarks = RwLock<HashMap<u64, (u64, u64)>>;

#[inline]
fn replay_shard_idx(from: u64, nonce: Uuid) -> usize {
    let n = nonce.as_u128();
    let mix = from
        .wrapping_mul(0x9e37_79b9_7f4a_7c15)
        ^ (n as u64)
        ^ ((n >> 64) as u64).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    (mix as usize) & (REPLAY_SHARDS - 1)
}

impl ReplayCache {
    fn check_and_insert(
        &mut self,
        watermarks: &EvictedWatermarks,
        from: u64,
        nonce: Uuid,
        sent_ms: u64,
        now_ms: u64,
    ) -> DbResult<()> {
        let cutoff = now_ms.saturating_sub(REPLAY_TTL_MS);
        let state = self.by_sender.entry(from).or_default();
        while let Some(&(seen_ms, orig_sent, n)) = state.order.front() {
            // Never expire an entry whose original timestamp is still inside the skew window.
            if seen_ms >= cutoff || orig_sent.saturating_add(MAX_FRAME_SKEW_MS) >= now_ms {
                break;
            }
            state.order.pop_front();
            if state.seen.get(&n) == Some(&(seen_ms, orig_sent)) {
                state.seen.remove(&n);
            }
        }
        let wm_hit = watermarks.read().get(&from).copied();
        if let Some((wm_sent, expires_at)) = wm_hit {
            if now_ms > expires_at {
                let mut w = watermarks.write();
                if w.get(&from).is_some_and(|&(_, e)| now_ms > e) {
                    w.remove(&from);
                }
            } else if sent_ms < wm_sent {
                return Err(fault("replayed internal frame"));
            }
        }
        if state.seen.contains_key(&nonce) {
            return Err(fault("replayed internal frame"));
        }
        while state.seen.len() >= MAX_REPLAY_ENTRIES_PER_SHARD {
            let Some((seen_ms, orig_sent, n)) = state.order.pop_front() else {
                break;
            };
            if state.seen.get(&n) != Some(&(seen_ms, orig_sent)) {
                continue;
            }
            state.seen.remove(&n);
            // Batch-evict all contiguous entries at `orig_sent` so same-millisecond bursts
            // advance past `orig_sent` in one step and subsequent timestamps at `>= wm_sent` pass.
            let mut max_seen = seen_ms;
            while let Some(&(s_ms, o_sent, n2)) = state.order.front() {
                if o_sent != orig_sent {
                    break;
                }
                state.order.pop_front();
                if state.seen.get(&n2) == Some(&(s_ms, o_sent)) {
                    state.seen.remove(&n2);
                    max_seen = max_seen.max(s_ms);
                }
            }
            // Anchor watermark and expiry to `orig_sent.min(max_seen).min(now_ms)` so a
            // future-skewed peer stepping backward via NTP is never blackholed for 125s.
            let anchor = orig_sent.min(max_seen).min(now_ms);
            let new_wm = anchor.saturating_add(1);
            let expires_at = anchor
                .saturating_add(MAX_FRAME_SKEW_MS)
                .saturating_add(5_000);
            if now_ms <= expires_at {
                let mut w = watermarks.write();
                let entry = w.entry(from).or_insert((0, 0));
                if new_wm >= entry.0 {
                    *entry = (new_wm, expires_at.max(entry.1));
                }
            }
        }
        state.seen.insert(nonce, (now_ms, sent_ms));
        state.order.push_back((now_ms, sent_ms, nonce));
        Ok(())
    }

    fn retain_senders(&mut self, active: &BTreeSet<u64>) {
        self.by_sender.retain(|id, _| active.contains(id));
    }
}

type ClientFactory = Arc<dyn Fn(Option<[u8; 32]>) -> DbResult<reqwest::ClientBuilder> + Send + Sync>;

enum CallError {
    NotFound,
    Other(simpledb_common::DbError),
}

#[derive(Clone)]
pub struct Network(Arc<Inner>);
struct Inner {
    local: u64,
    mac_base: Hmac<Sha256>,
    directory: RwLock<BTreeMap<u64, Arc<EndpointEntry>>>,
    directory_gen: AtomicU64,
    routes: RwLock<BTreeMap<(u64, u64), u64>>,
    groups: BTreeMap<u64, Uuid>,
    peers: RwLock<BTreeMap<u64, Peer>>,
    control_client: reqwest::Client,
    oltp_client: reqwest::Client,
    bulk_client: reqwest::Client,
    client_factory: ClientFactory,
    pinned_clients: RwLock<HashMap<[u8; 32], Arc<[reqwest::Client; 3]>>>,
    replay: [parking_lot::Mutex<ReplayCache>; REPLAY_SHARDS],
    replay_watermarks: EvictedWatermarks,
    budget: crate::CopyBudget,
    learner: RwLock<Option<(u64, u64)>>,
    replies: ReadReplies,
    no_batch: RwLock<BTreeSet<u64>>,
}

pub struct Request {
    pub from: u64,
    pub body: Bytes,
    nonce: Uuid,
    header_mac: bool,
}
pub const FRAME_HEADER_LEN: usize = FRAME;
impl Network {
    fn build_lane_client(
        builder: reqwest::ClientBuilder,
        lane: TransportLane,
    ) -> DbResult<reqwest::Client> {
        let b = builder
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .no_gzip()
            .no_zstd()
            .tls_info(true)
            .connect_timeout(Duration::from_secs(2))
            .tcp_nodelay(true)
            .http2_adaptive_window(true)
            .http2_keep_alive_interval(Some(Duration::from_secs(10)))
            .http2_keep_alive_timeout(Duration::from_secs(5))
            .http2_keep_alive_while_idle(true);
        let b = match lane {
            TransportLane::Control => b
                .http2_initial_connection_window_size(Some(8 << 20))
                .http2_initial_stream_window_size(Some(2 << 20))
                .pool_max_idle_per_host(16),
            TransportLane::Oltp => b
                .http2_initial_connection_window_size(Some(8 << 20))
                .http2_initial_stream_window_size(Some(2 << 20))
                .pool_max_idle_per_host(64),
            TransportLane::Bulk => b
                .http2_initial_connection_window_size(Some(16 << 20))
                .http2_initial_stream_window_size(Some(4 << 20))
                .pool_max_idle_per_host(16),
        };
        b.build().map_err(fault)
    }
    pub fn new(spec: &ClusterSpec, local: u64, key: &[u8]) -> DbResult<Self> {
        Self::with_client_factory(spec, local, key, |_| Ok(reqwest::Client::builder()))
    }
    /// Build three physically isolated HTTP/2 connection pools (Control/Raft, OLTP, Bulk/OLAP)
    /// so heavy OLAP responses and Raft snapshots never head-of-line block heartbeats or OLTP.
    /// Peers configured with `peer_cert_sha256` receive per-pin TLS verifiers enforcing leaf
    /// certificate pinning during the TLS handshake before any request payload is transmitted.
    pub fn with_client_factory(
        spec: &ClusterSpec,
        local: u64,
        key: &[u8],
        make_builder: impl Fn(Option<[u8; 32]>) -> DbResult<reqwest::ClientBuilder> + Send + Sync + 'static,
    ) -> DbResult<Self> {
        let factory: ClientFactory = Arc::new(make_builder);
        let control_client = Self::build_lane_client(factory(None)?, TransportLane::Control)?;
        let oltp_client = Self::build_lane_client(factory(None)?, TransportLane::Oltp)?;
        let bulk_client = Self::build_lane_client(factory(None)?, TransportLane::Bulk)?;
        Self::from_clients(spec, local, key, control_client, oltp_client, bulk_client, factory)
    }
    fn from_clients(
        spec: &ClusterSpec,
        local: u64,
        key: &[u8],
        control_client: reqwest::Client,
        oltp_client: reqwest::Client,
        bulk_client: reqwest::Client,
        client_factory: ClientFactory,
    ) -> DbResult<Self> {
        spec.validate()?;
        if local == 0 || key.len() < 32 {
            return Err(fault(
                "peer authentication requires a node and at least 32 key bytes",
            ));
        }
        let directory = spec
            .nodes
            .iter()
            .map(|n| (n.id, Arc::new(EndpointEntry::new(n.clone()))))
            .collect();
        let routes = spec
            .groups()
            .flat_map(|g| g.voters.into_iter().map(move |peer| ((g.id, peer), peer)))
            .collect();
        let mut mac_base = Hmac::<Sha256>::new_from_slice(key).expect("HMAC");
        mac_base.update(b"simpledb-rpc-v1");
        mac_base.update(spec.identity.cluster_uuid.as_bytes());
        mac_base.update(&spec.identity.generation.to_be_bytes());
        mac_base.update(&spec.digest());
        Ok(Self(Arc::new(Inner {
            local,
            mac_base,
            directory: RwLock::new(directory),
            directory_gen: AtomicU64::new(1),
            peers: Default::default(),
            routes: RwLock::new(routes),
            groups: spec.groups().map(|g| (g.id, g.uuid)).collect(),
            control_client,
            oltp_client,
            bulk_client,
            client_factory,
            pinned_clients: Default::default(),
            replay: Default::default(),
            replay_watermarks: Default::default(),
            budget: crate::CopyBudget::new(spec.scheduling.recovery_bytes_per_sec),
            learner: Default::default(),
            replies: ReadReplies::default(),
            no_batch: Default::default(),
        })))
    }
    fn client_for(&self, pin: Option<[u8; 32]>, lane: TransportLane) -> DbResult<reqwest::Client> {
        let idx = match lane {
            TransportLane::Control => 0,
            TransportLane::Oltp => 1,
            TransportLane::Bulk => 2,
        };
        let Some(pin) = pin else {
            return Ok(match lane {
                TransportLane::Control => self.0.control_client.clone(),
                TransportLane::Oltp => self.0.oltp_client.clone(),
                TransportLane::Bulk => self.0.bulk_client.clone(),
            });
        };
        if let Some(lanes) = self.0.pinned_clients.read().get(&pin) {
            return Ok(lanes[idx].clone());
        }
        let f = &self.0.client_factory;
        let built = Arc::new([
            Self::build_lane_client(f(Some(pin))?, TransportLane::Control)?,
            Self::build_lane_client(f(Some(pin))?, TransportLane::Oltp)?,
            Self::build_lane_client(f(Some(pin))?, TransportLane::Bulk)?,
        ]);
        let mut cache = self.0.pinned_clients.write();
        let entry = cache.entry(pin).or_insert(built);
        Ok(entry[idx].clone())
    }
    /// Return Raft's actual ReadIndex heartbeat response over the authenticated
    /// request when both peers support it. Does not itself grant a read proof.
    pub fn enable_read_replies(&self) {
        self.0.replies.enable();
    }
    /// Authenticated read responses accepted by local Raft queues.
    pub fn read_reply_count(&self) -> u64 {
        self.0.replies.count()
    }
    pub fn copy_budget(&self) -> &crate::CopyBudget {
        &self.0.budget
    }
    pub fn set_learner(&self, target: Option<(u64, u64)>) {
        *self.0.learner.write() = target
    }
    pub fn local(&self) -> u64 {
        self.0.local
    }
    /// Validate every node and publish the complete set atomically.
    pub fn try_install(
        &self,
        nodes: BTreeMap<u64, Node>,
        routes: BTreeMap<(u64, u64), u64>,
    ) -> DbResult<()> {
        for (&id, n) in &nodes {
            if n.id != id {
                return Err(fault("node map key does not match node.id"));
            }
            n.validate()?;
        }
        let active_ids: BTreeSet<u64> = nodes.keys().copied().collect();
        let active_pins: BTreeSet<[u8; 32]> =
            nodes.values().filter_map(|n| n.peer_cert_sha256).collect();
        *self.0.directory.write() = nodes
            .into_iter()
            .map(|(id, n)| (id, Arc::new(EndpointEntry::new(n))))
            .collect();
        *self.0.routes.write() = routes;
        self.0.pinned_clients.write().retain(|pin, _| active_pins.contains(pin));
        self.0.no_batch.write().clear();
        for shard in &self.0.replay {
            shard.lock().retain_senders(&active_ids);
        }
        self.0
            .replay_watermarks
            .write()
            .retain(|id, _| active_ids.contains(id));
        self.0.directory_gen.fetch_add(1, Ordering::Release);
        Ok(())
    }
    /// Publish the complete set. In particular old peer IDs must stop routing
    /// as soon as removal is applied, even if a host remains in other groups.
    /// Rejects the update without mutating state if any node fails `Node::validate()`.
    pub fn install(&self, nodes: BTreeMap<u64, Node>, routes: BTreeMap<(u64, u64), u64>) {
        if let Err(e) = self.try_install(nodes, routes) {
            tracing::warn!(%e, "rejected invalid topology in Network::install");
        }
    }
    pub fn targets(&self, group: u64) -> Vec<u64> {
        self.0
            .routes
            .read()
            .range((group, 0)..=(group, u64::MAX))
            .map(|(_, id)| *id)
            .collect()
    }
    pub fn nodes(&self) -> Vec<u64> {
        self.0.directory.read().keys().copied().collect()
    }
    pub fn try_set_node(&self, node: Node) -> DbResult<()> {
        node.validate()?;
        let id = node.id;
        self.0
            .directory
            .write()
            .insert(id, Arc::new(EndpointEntry::new(node)));
        self.0.no_batch.write().remove(&id);
        self.0.directory_gen.fetch_add(1, Ordering::Release);
        Ok(())
    }
    pub fn set_node(&self, node: Node) {
        if let Err(e) = self.try_set_node(node) {
            tracing::warn!(%e, "rejected invalid node in Network::set_node");
        }
    }
    pub fn node(&self, group: u64, peer: u64) -> Option<u64> {
        self.0.routes.read().get(&(group, peer)).copied()
    }
    pub fn peer(&self, group: u64) -> Option<Peer> {
        self.0.peers.read().get(&group).cloned()
    }
    pub fn peers(&self) -> Vec<Peer> {
        self.0.peers.read().values().cloned().collect()
    }
    pub fn attach(&self, group: &Group, peer: Peer) -> DbResult<()> {
        let s = peer.status();
        if s.group != group.id
            || self.0.groups.get(&s.group) != Some(&group.uuid)
            || self.node(group.id, s.peer) != Some(self.local())
        {
            return Err(fault("peer routing mismatch"));
        }
        let mut peers = self.0.peers.write();
        if peers.contains_key(&s.group) {
            return Err(fault("group already served"));
        }
        peers.insert(s.group, peer);
        Ok(())
    }
    pub fn detach(&self, group: u64) -> Option<Peer> {
        self.0.peers.write().remove(&group)
    }
    fn mac(&self, path: &str, response: bool, mtls: bool, data: &[u8]) -> Hmac<Sha256> {
        let mut mac = self.0.mac_base.clone();
        mac.update(&[response as u8]);
        mac.update(&(path.len() as u64).to_be_bytes());
        mac.update(path.as_bytes());
        if mtls {
            // Under mTLS, TLS AEAD (AES-GCM/ChaCha20-Poly1305) already protects the body;
            // authenticate header fields + payload length with cluster key to skip 4x full-body SHA256.
            mac.update(&[1u8]);
            mac.update(&data[..HDR_PLAIN]);
            mac.update(&((data.len() - HDR_PLAIN) as u64).to_be_bytes());
        } else {
            mac.update(data);
        }
        mac
    }
    fn frame(
        &self,
        path: &str,
        to: u64,
        nonce: Uuid,
        response: bool,
        mtls: bool,
        payload: &[u8],
    ) -> Vec<u8> {
        let mut out = Vec::with_capacity(FRAME + payload.len());
        out.resize(32, 0);
        out.extend(self.local().to_be_bytes());
        out.extend(to.to_be_bytes());
        out.extend(nonce.as_bytes());
        out.extend(simpledb_common::now_unix_ms().to_be_bytes());
        out.extend(payload);
        let tag = self
            .mac(path, response, mtls, &out[32..])
            .finalize()
            .into_bytes();
        out[..32].copy_from_slice(&tag);
        out
    }
    fn sign_in_place(
        &self,
        path: &str,
        to: u64,
        nonce: Uuid,
        response: bool,
        mtls: bool,
        buf: &mut [u8],
    ) {
        buf[32..40].copy_from_slice(&self.local().to_be_bytes());
        buf[40..48].copy_from_slice(&to.to_be_bytes());
        buf[48..64].copy_from_slice(nonce.as_bytes());
        buf[64..72].copy_from_slice(&simpledb_common::now_unix_ms().to_be_bytes());
        let tag = self
            .mac(path, response, mtls, &buf[32..])
            .finalize()
            .into_bytes();
        buf[..32].copy_from_slice(&tag);
    }
    fn open(&self, path: &str, response: bool, mtls: bool, frame: Bytes) -> DbResult<(Request, u64)> {
        if !(FRAME..=LIMIT + FRAME).contains(&frame.len()) {
            return Err(fault("unauthenticated frame"));
        }
        let header_mac = if mtls {
            if self
                .mac(path, response, true, &frame[32..])
                .verify_slice(&frame[..32])
                .is_ok()
            {
                true
            } else if self
                .mac(path, response, false, &frame[32..])
                .verify_slice(&frame[..32])
                .is_ok()
            {
                false
            } else {
                return Err(fault("unauthenticated frame"));
            }
        } else if self
            .mac(path, response, false, &frame[32..])
            .verify_slice(&frame[..32])
            .is_ok()
        {
            false
        } else {
            return Err(fault("unauthenticated frame"));
        };
        let from = u64::from_be_bytes(frame[32..40].try_into().unwrap());
        let to = u64::from_be_bytes(frame[40..48].try_into().unwrap());
        let nonce = Uuid::from_slice(&frame[48..64]).map_err(fault)?;
        let sent_ms = u64::from_be_bytes(frame[64..72].try_into().unwrap());
        if to != self.local() {
            return Err(fault("invalid peer"));
        }
        Ok((
            Request {
                from,
                nonce,
                header_mac,
                body: frame.slice(FRAME..),
            },
            sent_ms,
        ))
    }
    pub fn verify(
        &self,
        path: &str,
        bytes: Bytes,
        leaf: Option<Extension<[u8; 32]>>,
    ) -> DbResult<Request> {
        let mtls = leaf.is_some();
        let (req, sent_ms) = self.open(path, false, mtls, bytes)?;
        let leaf_hash = leaf.map(|v| v.0);
        if self
            .0
            .directory
            .read()
            .get(&req.from)
            .is_none_or(|n| n.node.peer_cert_sha256 != leaf_hash)
        {
            return Err(fault("peer TLS identity does not match sender"));
        }
        let now_ms = simpledb_common::now_unix_ms();
        if now_ms.abs_diff(sent_ms) > MAX_FRAME_SKEW_MS {
            return Err(fault("stale or future internal frame"));
        }
        self.0.replay[replay_shard_idx(req.from, req.nonce)]
            .lock()
            .check_and_insert(&self.0.replay_watermarks, req.from, req.nonce, sent_ms, now_ms)?;
        Ok(req)
    }
    pub fn reply(&self, path: &str, req: &Request, body: &[u8]) -> Vec<u8> {
        self.frame(path, req.from, req.nonce, true, req.header_mac, body)
    }
    /// Sign a response whose payload was serialized directly after a `FRAME_HEADER_LEN`-byte prefix.
    pub fn reply_framed(&self, path: &str, req: &Request, mut framed: Vec<u8>) -> Vec<u8> {
        debug_assert!(framed.len() >= FRAME);
        self.sign_in_place(path, req.from, req.nonce, true, req.header_mac, &mut framed);
        framed
    }
    /// Send a request whose payload was serialized directly after a `FRAME_HEADER_LEN`-byte prefix.
    pub async fn call_framed_lane(
        &self,
        lane: TransportLane,
        node: u64,
        path: &str,
        framed: Vec<u8>,
        timeout: Duration,
    ) -> DbResult<Bytes> {
        self.call_framed(lane, node, path, framed, timeout, None).await
    }
    pub async fn call_framed_lane_traced(
        &self,
        lane: TransportLane,
        node: u64,
        path: &str,
        framed: Vec<u8>,
        timeout: Duration,
        traceparent: Option<&str>,
    ) -> DbResult<Bytes> {
        self.call_framed(lane, node, path, framed, timeout, traceparent)
            .await
    }
    async fn call_framed(
        &self,
        lane: TransportLane,
        node: u64,
        path: &str,
        framed: Vec<u8>,
        timeout: Duration,
        traceparent: Option<&str>,
    ) -> DbResult<Bytes> {
        match self
            .call_framed_raw(lane, node, path, framed, timeout, traceparent)
            .await
        {
            Ok(b) => Ok(b),
            Err(CallError::NotFound) => Err(fault("HTTP 404 Not Found")),
            Err(CallError::Other(e)) => Err(e),
        }
    }
    async fn call_framed_raw(
        &self,
        lane: TransportLane,
        node: u64,
        mut path: &str,
        mut framed: Vec<u8>,
        timeout: Duration,
        traceparent: Option<&str>,
    ) -> Result<Bytes, CallError> {
        if framed.len() < FRAME || framed.len() - FRAME > LIMIT {
            return Err(CallError::Other(fault("internal message too large")));
        }
        let endpoint = self
            .0
            .directory
            .read()
            .get(&node)
            .cloned()
            .ok_or_else(|| CallError::Other(fault("unknown target")))?;
        let pin = endpoint.node.peer_cert_sha256;
        let is_https = endpoint
            .base
            .split_once("://")
            .is_some_and(|(s, _)| s.eq_ignore_ascii_case("https"));
        if is_https != pin.is_some() || pin == Some([0; 32]) {
            return Err(CallError::Other(fault(
                "peer TLS configuration mismatch: https scheme must match pinned certificate",
            )));
        }
        let mtls = pin.is_some();
        let client = self.client_for(pin, lane).map_err(CallError::Other)?;
        let reply_limit = if path == READ_PATH { READ_LIMIT } else { LIMIT };
        let (nonce, mut res) = loop {
            let nonce = Uuid::new_v4();
            self.sign_in_place(path, node, nonce, false, mtls, &mut framed);
            let retry_buf = (path == READ_PATH).then(|| framed.clone());
            let mut req = client
                .post(endpoint.url(path).map_err(CallError::Other)?)
                .timeout(timeout);
            if let Some(tp) = traceparent {
                req = req.header(simpledb_common::observability::HDR_TRACEPARENT, tp);
            }
            let res = req
                .body(framed)
                .send()
                .await
                .map_err(|e| CallError::Other(fault(e)))?;
            // An older server has no read endpoint. Re-sign just this
            // heartbeat for the legacy endpoint, which replies out of band.
            if path == READ_PATH && res.status() == StatusCode::NOT_FOUND {
                path = PATH;
                framed = retry_buf.unwrap();
                continue;
            }
            if res.status() == StatusCode::NOT_FOUND {
                return Err(CallError::NotFound);
            }
            break (
                nonce,
                res.error_for_status()
                    .map_err(|e| CallError::Other(fault(e)))?,
            );
        };
        if let Some(expected) = pin {
            let Some(der) = res
                .extensions()
                .get::<reqwest::tls::TlsInfo>()
                .and_then(|tls| tls.peer_certificate())
            else {
                return Err(CallError::Other(fault(
                    "peer TLS identity does not match recipient",
                )));
            };
            let matched = if let Some(cached) = endpoint.verified_der.get() {
                cached.as_slice() == der
            } else {
                false
            };
            if !matched {
                if <[u8; 32]>::from(Sha256::digest(der)) != expected {
                    return Err(CallError::Other(fault(
                        "peer TLS identity does not match recipient",
                    )));
                }
                let _ = endpoint.verified_der.set(der.to_vec());
            }
        } else if res
            .extensions()
            .get::<reqwest::tls::TlsInfo>()
            .and_then(|tls| tls.peer_certificate())
            .is_some()
        {
            return Err(CallError::Other(fault(
                "peer TLS identity does not match recipient",
            )));
        }
        let body_bytes = match res.chunk().await.map_err(|e| CallError::Other(fault(e)))? {
            None => Bytes::new(),
            Some(first) => {
                if first.len() > reply_limit + FRAME {
                    return Err(CallError::Other(fault("oversized response")));
                }
                match res.chunk().await.map_err(|e| CallError::Other(fault(e)))? {
                    None => first,
                    Some(second) => {
                        if first.len() + second.len() > reply_limit + FRAME {
                            return Err(CallError::Other(fault("oversized response")));
                        }
                        // Cap pre-auth Vec capacity hint to prevent Content-Length heap amplification.
                        const MAX_PREAUTH_HINT: usize = 64 << 10;
                        let cap = res
                            .content_length()
                            .map_or(first.len() + second.len(), |n| {
                                (n as usize).min(MAX_PREAUTH_HINT)
                            })
                            .max(first.len() + second.len());
                        let mut buf = Vec::with_capacity(cap);
                        buf.extend_from_slice(&first);
                        buf.extend_from_slice(&second);
                        while let Some(chunk) =
                            res.chunk().await.map_err(|e| CallError::Other(fault(e)))?
                        {
                            if buf.len() + chunk.len() > reply_limit + FRAME {
                                return Err(CallError::Other(fault("oversized response")));
                            }
                            buf.extend_from_slice(&chunk);
                        }
                        buf.into()
                    }
                }
            }
        };
        let (reply, _) = self
            .open(path, true, mtls, body_bytes)
            .map_err(CallError::Other)?;
        if (reply.from, reply.nonce) != (node, nonce) {
            return Err(CallError::Other(fault("mismatched reply")));
        }
        Ok(reply.body)
    }
    pub async fn call_lane(
        &self,
        lane: TransportLane,
        node: u64,
        path: &str,
        body: &[u8],
        timeout: Duration,
    ) -> DbResult<Bytes> {
        if body.len() > LIMIT {
            return Err(fault("internal message too large"));
        }
        let mut framed = Vec::with_capacity(FRAME + body.len());
        framed.resize(FRAME, 0);
        framed.extend_from_slice(body);
        self.call_framed(lane, node, path, framed, timeout, None).await
    }
    pub async fn call(
        &self,
        node: u64,
        path: &str,
        body: &[u8],
        timeout: Duration,
    ) -> DbResult<Bytes> {
        self.call_lane(TransportLane::Oltp, node, path, body, timeout)
            .await
    }
    pub fn router(&self) -> Router {
        Router::new()
            .route(
                PATH,
                post(|State(n): State<Network>, leaf:Option<Extension<[u8;32]>>, b: Bytes| async move { n.receive(PATH, b,leaf).await }),
            )
            .route(
                BATCH_PATH,
                post(|State(n): State<Network>, leaf:Option<Extension<[u8;32]>>, b: Bytes| async move { n.receive_batch(b, leaf).await }),
            )
            .route(
                READ_PATH,
                post(|State(n): State<Network>, leaf:Option<Extension<[u8;32]>>, b: Bytes| async move { n.receive(READ_PATH, b,leaf).await }),
            )
            .route(
                SNAP_PATH,
                post(|State(n): State<Network>, leaf:Option<Extension<[u8;32]>>, b: Bytes| async move { n.receive(SNAP_PATH, b,leaf).await }),
            )
            .layer(DefaultBodyLimit::max(LIMIT + FRAME))
            .with_state(self.clone())
    }
    async fn receive_batch(
        &self,
        body: Bytes,
        leaf: Option<Extension<[u8; 32]>>,
    ) -> Result<Vec<u8>, StatusCode> {
        let req = self
            .verify(BATCH_PATH, body, leaf)
            .map_err(|_| StatusCode::FORBIDDEN)?;
        let mut cur = &req.body[..];
        let mut count = 0usize;
        let mut statuses = Vec::new();
        let mut any_failed = false;
        while !cur.is_empty() {
            if cur.len() < 4 || count >= MAX_BATCH_MSGS {
                return Err(StatusCode::BAD_REQUEST);
            }
            let len = u32::from_be_bytes(cur[..4].try_into().unwrap()) as usize;
            cur = &cur[4..];
            if len < 24 || cur.len() < len {
                return Err(StatusCode::BAD_REQUEST);
            }
            let frame = &cur[..len];
            cur = &cur[len..];
            count += 1;
            let id = u64::from_be_bytes(frame[..8].try_into().unwrap());
            let group_ok = self
                .0
                .groups
                .get(&id)
                .is_some_and(|g| g.as_bytes() == &frame[8..24]);
            if !group_ok {
                // Isolate group mismatch per item so healthy groups in the same batch still deliver.
                statuses.push(0u8);
                any_failed = true;
                continue;
            }
            let msg =
                Message::parse_from_bytes(&frame[24..]).map_err(|_| StatusCode::BAD_REQUEST)?;
            use MessageType::*;
            if !matches!(
                msg.get_msg_type(),
                MsgAppend
                    | MsgAppendResponse
                    | MsgRequestVote
                    | MsgRequestVoteResponse
                    | MsgHeartbeat
                    | MsgHeartbeatResponse
                    | MsgTimeoutNow
                    | MsgRequestPreVote
                    | MsgRequestPreVoteResponse
            ) {
                return Err(StatusCode::FORBIDDEN);
            }
            if self.node(id, msg.from) != Some(req.from)
                || self.node(id, msg.to) != Some(self.local())
            {
                // Isolate transient peer-route skew per item so unrelated healthy groups
                // in the same HTTP batch are not dropped or marked unreachable.
                statuses.push(0u8);
                any_failed = true;
                continue;
            }
            if !crate::driver::valid_append_entries(&msg) {
                return Err(StatusCode::BAD_REQUEST);
            }
            let delivered = self.peer(id).is_some_and(|peer| peer.receive(msg).is_ok());
            statuses.push(u8::from(delivered));
            any_failed |= !delivered;
        }
        let reply_body = if any_failed { statuses.as_slice() } else { &[] };
        Ok(self.reply(BATCH_PATH, &req, reply_body))
    }
    async fn receive(
        &self,
        path: &str,
        body: Bytes,
        leaf: Option<Extension<[u8; 32]>>,
    ) -> Result<Vec<u8>, StatusCode> {
        let req = self
            .verify(path, body, leaf)
            .map_err(|_| StatusCode::FORBIDDEN)?;
        let buf = &req.body;
        if buf.len() < 24 || (path == READ_PATH && buf.len() > READ_LIMIT) {
            return Err(StatusCode::BAD_REQUEST);
        }
        let id = u64::from_be_bytes(buf[..8].try_into().unwrap());
        if self
            .0
            .groups
            .get(&id)
            .is_none_or(|g| g.as_bytes() != &buf[8..24])
        {
            return Err(StatusCode::CONFLICT);
        }
        let msg = Message::parse_from_bytes(&buf[24..]).map_err(|_| StatusCode::BAD_REQUEST)?;
        use MessageType::*;
        if (msg.get_msg_type() == MsgSnapshot) != (path == SNAP_PATH)
            || !matches!(
                msg.get_msg_type(),
                MsgAppend
                    | MsgAppendResponse
                    | MsgRequestVote
                    | MsgRequestVoteResponse
                    | MsgSnapshot
                    | MsgHeartbeat
                    | MsgHeartbeatResponse
                    | MsgTimeoutNow
                    | MsgRequestPreVote
                    | MsgRequestPreVoteResponse
            )
            || self.node(id, msg.from) != Some(req.from)
            || self.node(id, msg.to) != Some(self.local())
        {
            return Err(StatusCode::FORBIDDEN);
        }
        if !crate::driver::valid_append_entries(&msg) {
            return Err(StatusCode::BAD_REQUEST);
        }
        let waiter = if path == READ_PATH {
            let probe = Probe::request(id, &msg).ok_or(StatusCode::BAD_REQUEST)?;
            self.0.replies.register(probe)
        } else {
            None
        };
        self.peer(id)
            .ok_or(StatusCode::NOT_FOUND)?
            .receive(msg)
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        if let Some(waiter) = waiter
            && let Some(mut delivery) = waiter.wait().await
            && self.node(id, delivery.message().to) == Some(req.from)
            && self.node(id, delivery.message().from) == Some(self.local())
        {
            let mut buf = req.body[..24].to_vec();
            if delivery.message().write_to_vec(&mut buf).is_ok() {
                let signed = self.reply(path, &req, &buf);
                delivery.complete();
                return Ok(signed);
            }
        }
        Ok(self.reply(path, &req, &[]))
    }
    async fn send(&self, packet: &Outbound, snapshot: bool) -> DbResult<()> {
        let target = self
            .node(packet.group, packet.message.to)
            .ok_or_else(|| fault("unknown peer"))?;
        let uuid = *self
            .0
            .groups
            .get(&packet.group)
            .ok_or_else(|| fault("unknown group"))?;
        let msg_size = packet.message.compute_size() as usize;
        let mut framed = Vec::with_capacity(FRAME + 24 + msg_size);
        framed.resize(FRAME, 0);
        framed.extend_from_slice(&packet.group.to_be_bytes());
        framed.extend_from_slice(uuid.as_bytes());
        packet.message.write_to_vec(&mut framed).map_err(fault)?;
        if let Some(probe) = &packet.probe {
            // One timer for both voters. Exclude outbound queueing and don't
            // restart the timer when a tick retries the same read context.
            probe.sent.get_or_init(tokio::time::Instant::now);
        }
        if self.0.replies.enabled()
            && let Some(probe) = Probe::request(packet.group, &packet.message)
            && let Some(_slot) = self.0.replies.outgoing()
        {
            let mut expected = [0u8; 24];
            expected[..8].copy_from_slice(&packet.group.to_be_bytes());
            expected[8..].copy_from_slice(uuid.as_bytes());
            let reply = self
                .call_framed(
                    TransportLane::Control,
                    target,
                    READ_PATH,
                    framed,
                    Duration::from_secs(2),
                    None,
                )
                .await?;
            if !reply.is_empty() {
                if reply.get(..24) != Some(&expected[..]) {
                    return Err(fault("read response group changed"));
                }
                let msg = Message::parse_from_bytes(&reply[24..]).map_err(fault)?;
                if Probe::response(packet.group, &msg) != Some(probe)
                    || self.node(packet.group, msg.from) != Some(target)
                    || self.node(packet.group, msg.to) != Some(self.local())
                {
                    return Err(fault("unexpected read response"));
                }
                self.peer(packet.group)
                    .ok_or_else(|| fault("read group detached"))?
                    .receive(msg)?;
                self.0.replies.accepted();
            }
            return Ok(());
        }
        let (lane, path, timeout) = if snapshot {
            (TransportLane::Bulk, SNAP_PATH, 30)
        } else {
            (TransportLane::Control, PATH, 2)
        };
        self.call_framed(lane, target, path, framed, Duration::from_secs(timeout), None)
            .await?;
        Ok(())
    }

    async fn send_batch(&self, target: u64, packets: &[Outbound]) -> DbResult<Vec<bool>> {
        if packets.is_empty() {
            return Ok(Vec::new());
        }
        if packets.len() == 1 || self.0.no_batch.read().contains(&target) {
            let mut results = Vec::with_capacity(packets.len());
            for p in packets {
                results.push(self.send(p, false).await.is_ok());
            }
            return Ok(results);
        }
        let mut total = FRAME;
        for p in packets {
            if let Some(probe) = &p.probe {
                probe.sent.get_or_init(tokio::time::Instant::now);
            }
            total = total.saturating_add(4 + 24 + p.message.compute_size() as usize);
        }
        let mut framed = Vec::with_capacity(total);
        framed.resize(FRAME, 0);
        for p in packets {
            let uuid = *self
                .0
                .groups
                .get(&p.group)
                .ok_or_else(|| fault("unknown group"))?;
            let msg_size = p.message.compute_size() as usize;
            let entry_len = (24 + msg_size) as u32;
            framed.extend_from_slice(&entry_len.to_be_bytes());
            framed.extend_from_slice(&p.group.to_be_bytes());
            framed.extend_from_slice(uuid.as_bytes());
            p.message.write_to_vec(&mut framed).map_err(fault)?;
        }
        match self
            .call_framed_raw(
                TransportLane::Control,
                target,
                BATCH_PATH,
                framed,
                Duration::from_secs(2),
                None,
            )
            .await
        {
            Ok(body) if body.is_empty() => Ok(vec![true; packets.len()]),
            Ok(body) if body.len() == packets.len() => {
                Ok(body.iter().map(|&b| b != 0).collect())
            }
            Ok(_) => Err(fault("mismatched batch reply length")),
            Err(CallError::NotFound) => {
                self.0.no_batch.write().insert(target);
                let mut results = Vec::with_capacity(packets.len());
                for p in packets {
                    results.push(self.send(p, false).await.is_ok());
                }
                Ok(results)
            }
            Err(CallError::Other(e)) => Err(e),
        }
    }

    /// Start one dispatcher per runtime. Congestion never blocks the Raft loop.
    /// Regular Raft messages are coalesced per target node across groups on
    /// persistent workers without spawning a task per message.
    pub fn dispatcher(&self, capacity: usize) -> mpsc::Sender<Outbound> {
        let (tx, mut rx) = mpsc::channel::<Outbound>(capacity);
        let fallback = tx.downgrade();
        let inner = Arc::downgrade(&self.0);
        let control = Arc::new(Semaphore::new(512));
        let images = Arc::new(Semaphore::new(2));
        let copy = Arc::new(Semaphore::new(8));
        tokio::spawn(async move {
            let mut peer_lanes: HashMap<u64, mpsc::Sender<Outbound>> = HashMap::new();
            let mut seen_dir_gen = 0u64;
            while let Some(packet) = rx.recv().await {
                let Some(inner_arc) = inner.upgrade() else { break };
                let cur_dir_gen = inner_arc.directory_gen.load(Ordering::Acquire);
                if cur_dir_gen != seen_dir_gen {
                    seen_dir_gen = cur_dir_gen;
                    let dir = inner_arc.directory.read();
                    peer_lanes.retain(|id, _| dir.contains_key(id));
                }
                let typ = packet.message.get_msg_type();
                let packet = if typ == MessageType::MsgHeartbeatResponse && inner_arc.replies.enabled()
                {
                    let Some(packet) = inner_arc.replies.deliver(packet, &fallback) else {
                        continue;
                    };
                    packet
                } else {
                    packet
                };
                let snapshot = typ == MessageType::MsgSnapshot;
                let catchup = typ == MessageType::MsgAppend
                    && !packet.message.entries.is_empty()
                    && *inner_arc.learner.read() == Some((packet.group, packet.message.to));
                let inline_read = inner_arc.replies.enabled()
                    && Probe::request(packet.group, &packet.message).is_some();
                let to = packet.message.to;
                if snapshot || catchup || inline_read {
                    let slots = if snapshot {
                        &images
                    } else if catchup {
                        &copy
                    } else {
                        &control
                    };
                    let Ok(slot) = slots.clone().try_acquire_owned() else {
                        packet.source.feedback(to, snapshot, false);
                        continue;
                    };
                    tokio::spawn(async move {
                        if snapshot || catchup {
                            inner_arc
                                .budget
                                .charge(packet.message.compute_size().into())
                                .await;
                        }
                        let res = Network(inner_arc).send(&packet, snapshot).await;
                        if let Err(e) = &res {
                            tracing::debug!(%e,to,"raft send failed");
                        }
                        packet.source.feedback(to, snapshot, res.is_ok());
                        drop(slot);
                    });
                    continue;
                }
                let net = Network(inner_arc);
                let Some(target) = net.node(packet.group, to) else {
                    packet.source.feedback(to, false, false);
                    continue;
                };
                let lane = peer_lanes.entry(target).or_insert_with(|| {
                    let (ptx, mut prx) = mpsc::channel::<Outbound>(1024);
                    let weak_inner = inner.clone();
                    tokio::spawn(async move {
                        // Persistent 6-worker pool per peer: eliminates per-batch `tokio::spawn`
                        // overhead and queues bursts smoothly instead of immediately dropping batches.
                        const PEER_SEND_WORKERS: usize = 6;
                        let mut worker_txs = Vec::with_capacity(PEER_SEND_WORKERS);
                        for _ in 0..PEER_SEND_WORKERS {
                            let (wtx, mut wrx) = mpsc::channel::<Vec<Outbound>>(32);
                            let w_inner = weak_inner.clone();
                            tokio::spawn(async move {
                                while let Some(batch) = wrx.recv().await {
                                    let Some(in_arc) = w_inner.upgrade() else { break };
                                    let net = Network(in_arc);
                                    let res = net.send_batch(target, &batch).await;
                                    match res {
                                        Ok(outcomes) => {
                                            for (p, ok) in batch.into_iter().zip(outcomes) {
                                                p.source.feedback(p.message.to, false, ok);
                                            }
                                        }
                                        Err(e) => {
                                            tracing::debug!(%e, target, count = batch.len(), "raft batch send failed");
                                            for p in batch {
                                                p.source.feedback(p.message.to, false, false);
                                            }
                                        }
                                    }
                                }
                            });
                            worker_txs.push(wtx);
                        }
                        while let Some(first) = prx.recv().await {
                            if weak_inner.strong_count() == 0 {
                                break;
                            }
                            // Shard batches by `group % PEER_SEND_WORKERS` to preserve strict
                            // per-(target, group) FIFO order (preventing `MsgAppend` reordering
                            // that demotes pipelined `Replicate` back to `Probe`) while keeping
                            // 4x parallel HTTP/2 concurrency across distinct Raft groups.
                            let mut buckets: [Vec<Outbound>; PEER_SEND_WORKERS] =
                                std::array::from_fn(|_| Vec::new());
                            let mut total = 1usize;
                            let mut bytes = 28 + first.message.compute_size() as usize;
                            buckets[(first.group as usize) % PEER_SEND_WORKERS].push(first);
                            while total < MAX_BATCH_MSGS && bytes < MAX_BATCH_BYTES {
                                match prx.try_recv() {
                                    Ok(next) => {
                                        bytes += 28 + next.message.compute_size() as usize;
                                        total += 1;
                                        buckets[(next.group as usize) % PEER_SEND_WORKERS]
                                            .push(next);
                                    }
                                    Err(_) => break,
                                }
                            }
                            for (idx, batch) in buckets.into_iter().enumerate() {
                                if batch.is_empty() {
                                    continue;
                                }
                                if let Err(
                                    mpsc::error::TrySendError::Full(batch)
                                    | mpsc::error::TrySendError::Closed(batch),
                                ) = worker_txs[idx].try_send(batch)
                                {
                                    for p in batch {
                                        p.source.feedback(p.message.to, false, false);
                                    }
                                }
                            }
                        }
                    });
                    ptx
                });
                if let Err(mpsc::error::TrySendError::Full(p) | mpsc::error::TrySendError::Closed(p)) =
                    lane.try_send(packet)
                {
                    p.source.feedback(to, false, false);
                }
            }
        });
        tx
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Journal, Replica, Settings, StateMachine};
    use simpledb_common::native::Position;

    pub(super) struct Echo;
    #[async_trait::async_trait]
    impl StateMachine for Echo {
        async fn apply(&self, _: Position, command: &[u8]) -> DbResult<Vec<u8>> {
            Ok(command.to_vec())
        }
        async fn checkpoint(&self, _: Position) -> DbResult<Option<Vec<u8>>> {
            Ok(None)
        }
        async fn restore(&self, _: Position, _: &[u8]) -> DbResult<()> {
            Ok(())
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn read_index_works_with_a_legacy_or_inline_voter() {
        let root = tempfile::tempdir().unwrap();
        let mut spec = ClusterSpec::parse(include_bytes!(
            "../../../deploy/native/cluster.example.json"
        ))
        .unwrap();
        let mut sockets = Vec::new();
        for n in &mut spec.nodes {
            let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            n.internal = format!("http://{}", socket.local_addr().unwrap());
            sockets.push(socket);
        }
        let group = spec.groups().nth(1).unwrap();
        let mut hosts = Vec::new();
        for (n, socket) in spec.nodes.iter().zip(sockets) {
            let net = Network::new(&spec, n.id, &[5; 32]).unwrap();
            let replica = Replica {
                peer: n.id,
                group: group.clone(),
                identity: spec.identity,
                learner: false,
            };
            let peer = Peer::start(
                Journal::open(&root.path().join(n.id.to_string())).unwrap(),
                replica,
                true,
                Arc::new(Echo),
                net.dispatcher(128),
                Settings::default(),
            )
            .await
            .unwrap();
            net.attach(&group, peer.clone()).unwrap();
            let app = if n.id == 3 {
                Router::new()
                    .route(
                        PATH,
                        post(|State(n): State<Network>, b: Bytes| async move {
                            n.receive(PATH, b, None).await
                        }),
                    )
                    .with_state(net.clone())
            } else {
                net.router()
            };
            let task = tokio::spawn(async move { axum::serve(socket, app).await.unwrap() });
            hosts.push((net, peer, task));
        }
        let (net, leader, _) = &hosts[0];
        net.enable_read_replies();
        leader.campaign().await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while !leader.status().serving {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        let first = leader.propose(vec![1]).await.unwrap().position;
        // The sole reachable follower exposes only the old endpoint.
        let (follower, p, _) = &hosts[1];
        follower.detach(group.id);
        assert!(leader.read_index().await.unwrap().index >= first.index);
        assert_eq!(net.read_reply_count(), 0);
        follower.attach(&group, p.clone()).unwrap();
        follower.enable_read_replies();
        hosts[2].0.detach(group.id);
        let second = leader.propose(vec![2]).await.unwrap().position;
        for _ in 0..8 {
            assert!(leader.read_index_local().await.unwrap().index >= second.index);
            if net.read_reply_count() != 0 {
                break;
            }
        }
        assert!(net.read_reply_count() > 0);
        for (_, peer, task) in hosts {
            peer.shutdown().await;
            task.abort();
        }
    }

    #[test]
    fn bind_peer_path_generation_and_challenge() {
        let mut spec = ClusterSpec::parse(include_bytes!(
            "../../../deploy/native/cluster.example.json"
        ))
        .unwrap();
        let a = Network::new(&spec, 1, &[42; 32]).unwrap();
        let b = Network::new(&spec, 2, &[42; 32]).unwrap();
        let challenge = Uuid::new_v4();
        let frame: Bytes = a.frame(PATH, 2, challenge, false, false, b"payload").into();
        let req = b.verify(PATH, frame.clone(), None).unwrap();
        assert_eq!(req.from, 1);
        assert_eq!(req.body.as_ref(), b"payload");
        // Replaying the same authenticated frame must be rejected.
        assert!(b.verify(PATH, frame.clone(), None).is_err());
        assert!(b.verify(SNAP_PATH, frame.clone(), None).is_err());
        assert!(a.verify(PATH, frame.clone(), None).is_err());
        assert!(b.open(PATH, true, false, frame.clone()).is_err());
        spec.identity = spec.identity.successor().unwrap();
        assert!(
            Network::new(&spec, 2, &[42; 32])
                .unwrap()
                .verify(PATH, frame.clone(), None)
                .is_err()
        );
        let mut source = spec.nodes[0].clone();
        source.internal = source.internal.replacen("http://", "https://", 1);
        source.peer_cert_sha256 = Some([5; 32]);
        b.try_set_node(source).unwrap();
        let frame2: Bytes = a
            .frame(PATH, 2, Uuid::new_v4(), false, true, b"payload")
            .into();
        assert!(
            b.verify(PATH, frame2.clone(), Some(Extension([5; 32])))
                .is_ok()
        );
        // Replay of mTLS frame must also be rejected.
        assert!(
            b.verify(PATH, frame2.clone(), Some(Extension([5; 32])))
                .is_err()
        );
        let frame3: Bytes = a
            .frame(PATH, 2, Uuid::new_v4(), false, true, b"payload")
            .into();
        assert!(
            b.verify(PATH, frame3.clone(), Some(Extension([9; 32])))
                .is_err()
        );
        assert!(b.verify(PATH, frame3.clone(), None).is_err());
        let mut tamper = frame3.to_vec();
        tamper[FRAME] ^= 1;
        assert!(b.verify(PATH, tamper.into(), None).is_err());

        // Stale or far-future timestamps must be rejected even with a valid MAC.
        let mut stale = a.frame(PATH, 2, Uuid::new_v4(), false, true, b"old");
        let old_ms = simpledb_common::now_unix_ms().saturating_sub(MAX_FRAME_SKEW_MS + 10_000);
        stale[64..72].copy_from_slice(&old_ms.to_be_bytes());
        let stale_tag = a.mac(PATH, false, true, &stale[32..]).finalize().into_bytes();
        stale[..32].copy_from_slice(&stale_tag);
        assert!(
            b.verify(PATH, stale.into(), Some(Extension([5; 32])))
                .is_err()
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn batch_endpoint_delivers_multigroup_and_falls_back_on_404() {
        let root = tempfile::tempdir().unwrap();
        let mut spec = ClusterSpec::parse(include_bytes!(
            "../../../deploy/native/cluster.example.json"
        ))
        .unwrap();
        let mut sockets = Vec::new();
        for n in &mut spec.nodes {
            let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            n.internal = format!("http://{}", socket.local_addr().unwrap());
            sockets.push(socket);
        }
        let g1 = spec.groups().nth(1).unwrap();
        let g2 = spec.groups().nth(2).unwrap();
        let mut hosts = Vec::new();
        for (n, socket) in spec.nodes.iter().zip(sockets) {
            let net = Network::new(&spec, n.id, &[7; 32]).unwrap();
            let mut peers = Vec::new();
            for group in [&g1, &g2] {
                let replica = Replica {
                    peer: n.id,
                    group: group.clone(),
                    identity: spec.identity,
                    learner: false,
                };
                let peer = Peer::start(
                    Journal::open(&root.path().join(format!("n{}_g{}", n.id, group.id))).unwrap(),
                    replica,
                    true,
                    Arc::new(Echo),
                    net.dispatcher(128),
                    Settings::default(),
                )
                .await
                .unwrap();
                net.attach(group, peer.clone()).unwrap();
                peers.push(peer);
            }
            // Node 3 intentionally omits BATCH_PATH to test 404 downgrade fallback.
            let app = if n.id == 3 {
                Router::new()
                    .route(
                        PATH,
                        post(|State(n): State<Network>, b: Bytes| async move {
                            n.receive(PATH, b, None).await
                        }),
                    )
                    .with_state(net.clone())
            } else {
                net.router()
            };
            let task = tokio::spawn(async move { axum::serve(socket, app).await.unwrap() });
            hosts.push((net, peers, task));
        }
        let (net1, leaders, _) = &hosts[0];
        for p in leaders {
            p.campaign().await.unwrap();
        }
        tokio::time::timeout(Duration::from_secs(5), async {
            while !leaders.iter().all(|p| p.status().serving) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        // Propose concurrently across both groups while node 2 uses BATCH_PATH
        // and node 3 downgrades to PATH on 404.
        let mut futs = Vec::new();
        for i in 0..8u8 {
            for (group, peer) in leaders.iter().enumerate() {
                let peer = peer.clone();
                let command = [group as u8 + 1, i];
                let task = tokio::spawn(async move { peer.propose(command.to_vec()).await });
                futs.push((group, command, task));
            }
        }
        let statuses = |group: usize| {
            hosts.iter().map(|(_, peers, _)| peers[group].status()).collect::<Vec<_>>()
        };
        for (group, command, task) in futs {
            let receipt = task.await.unwrap().unwrap_or_else(|e| {
                panic!("proposal {command:?} failed: {e:?}, peers: {:?}", statuses(group))
            });
            assert_eq!(receipt.result, command);
        }
        // Explicitly exercise multi-group BATCH_PATH to node 2 (200 OK) and
        // node 3 (404 -> caches no_batch and falls back cleanly to PATH).
        let mk_hb = |group: u64, peer: &Peer, to: u64| {
            let mut m = raft::eraftpb::Message::default();
            m.set_msg_type(MessageType::MsgHeartbeat);
            m.from = 1;
            m.to = to;
            Outbound {
                _bytes: Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap(),
                group,
                message: m,
                source: peer.clone(),
                probe: None,
            }
        };
        net1.send_batch(
            2,
            &[
                mk_hb(g1.id, &leaders[0], 2),
                mk_hb(g2.id, &leaders[1], 2),
            ],
        )
        .await
        .unwrap();
        net1.send_batch(
            3,
            &[
                mk_hb(g1.id, &leaders[0], 3),
                mk_hb(g2.id, &leaders[1], 3),
            ],
        )
        .await
        .unwrap();
        // Detach node 2 so quorum MUST pass through legacy node 3 via 404 fallback.
        hosts[1].0.detach(g1.id);
        hosts[1].0.detach(g2.id);
        for (group, leader) in leaders.iter().enumerate() {
            let command = [9, group as u8 + 1];
            let receipt = leader.propose(command.to_vec()).await.unwrap_or_else(|e| {
                panic!("fallback {command:?} failed: {e:?}, peers: {:?}", statuses(group))
            });
            assert_eq!(receipt.result, command);
            let index = receipt.position.index;
            tokio::time::timeout(Duration::from_secs(5), async {
                while hosts[2].1[group].applied_index() < index {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap_or_else(|_| panic!("legacy peer did not apply {index}: {:?}", statuses(group)));
        }
        assert!(net1.0.no_batch.read().contains(&3));
        assert!(!net1.0.no_batch.read().contains(&2));
        for (_, peers, task) in hosts {
            for p in peers {
                p.shutdown().await;
            }
            task.abort();
        }
    }

    #[test]
    fn a6_replay_cache_evicted_watermark_expires_after_skew_window() {
        let mut cache = ReplayCache::default();
        let wms = EvictedWatermarks::default();
        let now0 = 1_000_000u64;
        // Fill shard past MAX_REPLAY_ENTRIES_PER_SHARD within the skew window to trigger eviction watermark.
        for i in 0..=(MAX_REPLAY_ENTRIES_PER_SHARD as u64) {
            let ts = now0 + (i / 10);
            cache
                .check_and_insert(&wms, 7, Uuid::new_v4(), ts, ts)
                .unwrap();
        }
        // Old timestamp at or below evicted watermark is rejected while watermark is live.
        assert!(cache.check_and_insert(&wms, 7, Uuid::new_v4(), now0, now0 + 7_000).is_err());
        // Once now advances past watermark expiration (orig_sent + MAX_FRAME_SKEW_MS + 5_000),
        // watermark is cleared and does not permanently block sender 7.
        let after_exp = now0 + MAX_FRAME_SKEW_MS + 10_000;
        assert!(cache.check_and_insert(&wms, 7, Uuid::new_v4(), now0, after_exp).is_ok());
        assert!(!wms.read().contains_key(&7));
    }

    #[test]
    fn sec11_replay_cache_blocks_future_skew_replay_and_shards_hot_sender() {
        let mut cache = ReplayCache::default();
        let wms = EvictedWatermarks::default();
        let now0 = 10_000_000u64;
        let nonce = Uuid::new_v4();
        // Frame stamped at +MAX_FRAME_SKEW_MS (valid at now0, still inside skew window at now0 + 110_000).
        let future_sent = now0 + MAX_FRAME_SKEW_MS;
        cache.check_and_insert(&wms, 1, nonce, future_sent, now0).unwrap();
        // Replay at +66s (previously bypassed 65s REPLAY_TTL_MS) AND at +115s MUST still fail!
        for delta in [66_000u64, 90_000, 115_000, 2 * MAX_FRAME_SKEW_MS] {
            assert!(
                cache.check_and_insert(&wms, 1, nonce, future_sent, now0 + delta).is_err(),
                "future-skewed frame replayed at +{delta}ms MUST be rejected"
            );
        }
        // Single hot sender's traffic distributes across all REPLAY_SHARDS (not pinned to 1 shard).
        let mut counts = [0usize; REPLAY_SHARDS];
        for _ in 0..4096 {
            counts[replay_shard_idx(1, Uuid::new_v4())] += 1;
        }
        assert!(counts.iter().all(|&c| c > 100), "expected uniform sharding: {counts:?}");
    }

    #[tokio::test]
    async fn a4_receive_batch_isolates_single_peer_route_mismatch() {
        let root = tempfile::tempdir().unwrap();
        let spec = ClusterSpec::parse(include_bytes!(
            "../../../deploy/native/cluster.example.json"
        ))
        .unwrap();
        let g1 = spec.groups().nth(1).unwrap();
        let g2 = spec.groups().nth(2).unwrap();
        let net2 = Network::new(&spec, 2, &[7; 32]).unwrap();
        let mut peers = Vec::new();
        for group in [&g1, &g2] {
            let replica = Replica {
                peer: 2,
                group: group.clone(),
                identity: spec.identity,
                learner: false,
            };
            let peer = Peer::start(
                Journal::open(&root.path().join(format!("n2_g{}", group.id))).unwrap(),
                replica,
                true,
                Arc::new(Echo),
                net2.dispatcher(128),
                Settings::default(),
            )
            .await
            .unwrap();
            net2.attach(group, peer.clone()).unwrap();
            peers.push(peer);
        }
        let net1 = Network::new(&spec, 1, &[7; 32]).unwrap();
        // Item 0: mismatched route (msg.from = 99 != req.from = 1); Item 1: valid MsgHeartbeat on g2.
        let mut bad_msg = Message::default();
        bad_msg.set_msg_type(MessageType::MsgHeartbeat);
        bad_msg.from = 99;
        bad_msg.to = 2;
        let mut ok_msg = Message::default();
        ok_msg.set_msg_type(MessageType::MsgHeartbeat);
        ok_msg.from = 1;
        ok_msg.to = 2;
        let mut payload = Vec::new();
        for (g, msg) in [(&g1, &bad_msg), (&g2, &ok_msg)] {
            let mut item = Vec::new();
            item.extend_from_slice(&g.id.to_be_bytes());
            item.extend_from_slice(g.uuid.as_bytes());
            msg.write_to_vec(&mut item).unwrap();
            payload.extend_from_slice(&(item.len() as u32).to_be_bytes());
            payload.extend_from_slice(&item);
        }
        let nonce = Uuid::new_v4();
        let framed = net1.frame(BATCH_PATH, 2, nonce, false, false, &payload);
        let reply_bytes = net2.receive_batch(Bytes::from(framed), None).await.unwrap();
        let (reply, _) = net1.open(BATCH_PATH, true, false, Bytes::from(reply_bytes)).unwrap();
        assert_eq!(
            reply.body.as_ref(),
            &[0u8, 1u8],
            "mismatched route item must fail individually without 403-aborting healthy items"
        );
        for p in peers {
            p.shutdown().await;
        }
    }

    #[test]
    fn sec_cd23_replay_cache_per_sender_isolation_same_ms_and_ntp_step() {
        let mut cache = ReplayCache::default();
        let wms = EvictedWatermarks::default();
        let now0 = 10_000_000u64;

        // 1. Cross-peer isolation: Peer B inserts a frame at now0; noisy Peer A floods beyond
        //    MAX_REPLAY_ENTRIES_PER_SHARD in the SAME shard. Peer B must NEVER be evicted or watermarked!
        let peer_b_nonce = Uuid::new_v4();
        cache.check_and_insert(&wms, 2, peer_b_nonce, now0, now0).unwrap();
        for i in 0..=(MAX_REPLAY_ENTRIES_PER_SHARD as u64 + 32) {
            let ts = now0 + (i / 10);
            cache.check_and_insert(&wms, 1, Uuid::new_v4(), ts, ts).unwrap();
        }
        assert!(wms.read().contains_key(&1), "noisy peer A should have its own watermark");
        assert!(!wms.read().contains_key(&2), "healthy peer B must NOT be watermarked by peer A");
        // Peer B's original nonce is still tracked (replay blocked), and concurrent same-ms frames pass!
        assert!(cache.check_and_insert(&wms, 2, peer_b_nonce, now0, now0).is_err());
        assert!(cache.check_and_insert(&wms, 2, Uuid::new_v4(), now0, now0).is_ok());

        // 2. Strict `< wm_sent` boundary after batch-evicting `orig_sent`:
        //    After peer A evicted `now0..=now0+3` (40 entries in 4 ms batches), `wm_a.0 == now0 + 4`:
        //    `now0 + 3` (< wm) is rejected while `now0 + 4` (== wm) is accepted!
        let wm_a = wms.read().get(&1).copied().unwrap();
        assert_eq!(wm_a.0, now0 + 4);
        assert!(cache.check_and_insert(&wms, 1, Uuid::new_v4(), now0 + 3, now0 + 5_000).is_err());
        assert!(cache.check_and_insert(&wms, 1, Uuid::new_v4(), now0 + 4, now0 + 5_000).is_ok());

        // 3. NTP backward clock step: Peer C runs +55s ahead of local clock, fills shard triggering
        //    eviction at local `now_ms = now0 + 4_000`, then steps back to real time `now0 + 4_000`.
        //    Peer C must NOT be blackholed for 65-125s!
        let mut cache_ntp = ReplayCache::default();
        let wms_ntp = EvictedWatermarks::default();
        let skew = 55_000u64;
        for i in 0..=(MAX_REPLAY_ENTRIES_PER_SHARD as u64) {
            let local_now = now0 + (i / 10);
            cache_ntp
                .check_and_insert(&wms_ntp, 3, Uuid::new_v4(), local_now + skew, local_now)
                .unwrap();
        }
        let wm_c = wms_ntp.read().get(&3).copied().expect("peer C watermark set");
        assert!(
            wm_c.0 <= now0 + 1,
            "watermark must be anchored to seen_ms/now_ms, not future-skewed sent_ms: {wm_c:?}"
        );
        assert!(
            wm_c.1 <= now0 + MAX_FRAME_SKEW_MS + 5_000,
            "watermark expiry must not extend 125s via future-skewed orig_sent: {wm_c:?}"
        );
        let after_ntp_now = now0 + 4_000;
        assert!(
            cache_ntp
                .check_and_insert(&wms_ntp, 3, Uuid::new_v4(), after_ntp_now, after_ntp_now)
                .is_ok(),
            "NTP-corrected frame at real time must succeed immediately with zero blackhole"
        );
    }

    #[tokio::test]
    async fn sec_cd26_node_validation_http_pin_rejection_and_no_batch_clear() {
        let spec = ClusterSpec::parse(include_bytes!(
            "../../../deploy/native/cluster.example.json"
        ))
        .unwrap();
        let net = Network::new(&spec, 1, &[42; 32]).unwrap();

        // 1. `try_set_node` / `set_node` and `try_install` / `install` reject `http://` + pin
        //    and `https://` + no-pin without mutating the directory!
        let mut bad_http_pin = spec.nodes[1].clone();
        bad_http_pin.peer_cert_sha256 = Some([7; 32]); // internal is http://
        assert!(net.try_set_node(bad_http_pin.clone()).is_err());
        net.set_node(bad_http_pin.clone());
        assert_eq!(net.0.directory.read().get(&2).unwrap().node.peer_cert_sha256, None);

        let mut bad_https_nopin = spec.nodes[1].clone();
        bad_https_nopin.internal = bad_https_nopin.internal.replacen("http://", "https://", 1);
        bad_https_nopin.peer_cert_sha256 = None;
        assert!(net.try_set_node(bad_https_nopin.clone()).is_err());

        let mut bad_nodes: BTreeMap<u64, Node> = spec.nodes.iter().map(|n| (n.id, n.clone())).collect();
        bad_nodes.insert(2, bad_http_pin.clone());
        assert!(net.try_install(bad_nodes.clone(), BTreeMap::new()).is_err());
        net.install(bad_nodes, BTreeMap::new());
        assert_eq!(net.0.directory.read().get(&2).unwrap().node.peer_cert_sha256, None);

        // 2. Updating a peer via `set_node` or `install` clears sticky `no_batch` state.
        net.0.no_batch.write().insert(2);
        net.0.no_batch.write().insert(3);
        net.try_set_node(spec.nodes[1].clone()).unwrap();
        assert!(!net.0.no_batch.read().contains(&2));
        assert!(net.0.no_batch.read().contains(&3));
        let good_nodes: BTreeMap<u64, Node> = spec.nodes.iter().map(|n| (n.id, n.clone())).collect();
        net.try_install(good_nodes, BTreeMap::new()).unwrap();
        assert!(net.0.no_batch.read().is_empty());

        // 3. Defense in depth: even if directory held a mismatched `http://` + pin entry,
        //    `call_framed_raw` rejects it BEFORE signing or touching the network (0 connections)!
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accepted = Arc::new(AtomicU64::new(0));
        let acc_c = accepted.clone();
        let srv = tokio::spawn(async move {
            while let Ok((_s, _)) = listener.accept().await {
                acc_c.fetch_add(1, Ordering::SeqCst);
            }
        });
        let mut injected = spec.nodes[1].clone();
        injected.internal = format!("http://{addr}");
        injected.peer_cert_sha256 = Some([9; 32]);
        net.0.directory.write().insert(2, Arc::new(EndpointEntry::new(injected)));
        let res = net
            .call_lane(TransportLane::Control, 2, PATH, b"secret-body", Duration::from_secs(1))
            .await;
        assert!(res.is_err(), "http:// with peer_cert_sha256 must be rejected before send");
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(accepted.load(Ordering::SeqCst), 0, "must never transmit plaintext frame to listener");
        srv.abort();
    }
}
