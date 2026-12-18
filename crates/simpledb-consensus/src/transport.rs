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
    native::{ClusterSpec, Group, Identity, Node},
};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::sync::{Semaphore, mpsc};
use uuid::Uuid;
const FRAME: usize = 32 + 8 + 8 + 16;
const LIMIT: usize = 64 << 20;
const PATH: &str = "/internal/v1/raft";
const SNAP_PATH: &str = "/internal/v1/snapshot";

#[derive(Clone)]
pub struct Network(Arc<Inner>);
struct Inner {
    local: u64,
    identity: Identity,
    bootstrap: [u8; 32],
    key: Vec<u8>,
    directory: RwLock<BTreeMap<u64, Arc<Node>>>,
    routes: RwLock<BTreeMap<(u64, u64), u64>>,
    groups: BTreeMap<u64, Uuid>,
    peers: RwLock<BTreeMap<u64, Peer>>,
    client: reqwest::Client,
    budget: crate::CopyBudget,
    learner: RwLock<Option<(u64, u64)>>,
}

pub struct Request {
    pub from: u64,
    pub body: Bytes,
    nonce: Uuid,
}
impl Network {
    pub fn new(spec: &ClusterSpec, local: u64, key: &[u8]) -> DbResult<Self> {
        Self::with_client(spec, local, key, reqwest::Client::builder())
    }
    pub fn with_client(
        spec: &ClusterSpec,
        local: u64,
        key: &[u8],
        builder: reqwest::ClientBuilder,
    ) -> DbResult<Self> {
        spec.validate()?;
        if local == 0 || key.len() < 32 {
            return Err(fault(
                "peer authentication requires a node and at least 32 key bytes",
            ));
        }
        let client = builder
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .tls_info(true)
            .connect_timeout(Duration::from_secs(2))
            .tcp_nodelay(true)
            .build()
            .map_err(fault)?;
        let directory = spec
            .nodes
            .iter()
            .map(|n| (n.id, Arc::new(n.clone())))
            .collect();
        let routes = spec
            .groups()
            .flat_map(|g| g.voters.into_iter().map(move |peer| ((g.id, peer), peer)))
            .collect();
        Ok(Self(Arc::new(Inner {
            local,
            key: key.to_vec(),
            identity: spec.identity,
            bootstrap: spec.digest(),
            directory: RwLock::new(directory),
            peers: Default::default(),
            routes: RwLock::new(routes),
            groups: spec.groups().map(|g| (g.id, g.uuid)).collect(),
            client,
            budget: crate::CopyBudget::new(spec.scheduling.recovery_bytes_per_sec),
            learner: Default::default(),
        })))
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
    /// Publish the complete set. In particular old peer IDs must stop routing
    /// as soon as removal is applied, even if a host remains in other groups.
    pub fn install(&self, nodes: BTreeMap<u64, Node>, routes: BTreeMap<(u64, u64), u64>) {
        *self.0.directory.write() = nodes.into_iter().map(|(id, n)| (id, Arc::new(n))).collect();
        *self.0.routes.write() = routes;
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
    pub fn set_node(&self, node: Node) {
        self.0.directory.write().insert(node.id, Arc::new(node));
    }
    pub fn set_route(&self, group: u64, peer: u64, node: u64) {
        self.0.routes.write().insert((group, peer), node);
    }
    pub fn remove_route(&self, group: u64, peer: u64) {
        self.0.routes.write().remove(&(group, peer));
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
    fn mac(&self, path: &str, response: bool, data: &[u8]) -> Hmac<Sha256> {
        let mut mac = Hmac::<Sha256>::new_from_slice(&self.0.key).expect("HMAC");
        mac.update(b"simpledb-rpc-v1");
        mac.update(self.0.identity.cluster_uuid.as_bytes());
        mac.update(&self.0.identity.generation.to_be_bytes());
        mac.update(&self.0.bootstrap);
        mac.update(&[response as u8]);
        mac.update(&(path.len() as u64).to_be_bytes());
        mac.update(path.as_bytes());
        mac.update(data);
        mac
    }
    fn frame(&self, path: &str, to: u64, nonce: Uuid, response: bool, payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(FRAME + payload.len());
        out.resize(32, 0);
        out.extend(self.local().to_be_bytes());
        out.extend(to.to_be_bytes());
        out.extend(nonce.as_bytes());
        out.extend(payload);
        let tag = self.mac(path, response, &out[32..]).finalize().into_bytes();
        out[..32].copy_from_slice(&tag);
        out
    }
    fn open(&self, path: &str, response: bool, frame: Bytes) -> DbResult<Request> {
        if !(FRAME..=LIMIT + FRAME).contains(&frame.len())
            || self
                .mac(path, response, &frame[32..])
                .verify_slice(&frame[..32])
                .is_err()
        {
            return Err(fault("unauthenticated frame"));
        }
        let from = u64::from_be_bytes(frame[32..40].try_into().unwrap());
        let to = u64::from_be_bytes(frame[40..48].try_into().unwrap());
        let nonce = Uuid::from_slice(&frame[48..64]).map_err(fault)?;
        if to != self.local() || !self.0.directory.read().contains_key(&from) {
            return Err(fault("invalid peer"));
        }
        Ok(Request {
            from,
            nonce,
            body: frame.slice(FRAME..),
        })
    }
    pub fn verify(
        &self,
        path: &str,
        bytes: Bytes,
        leaf: Option<Extension<[u8; 32]>>,
    ) -> DbResult<Request> {
        let req = self.open(path, false, bytes)?;
        if self
            .0
            .directory
            .read()
            .get(&req.from)
            .is_none_or(|n| n.peer_cert_sha256 != leaf.map(|v| v.0))
        {
            return Err(fault("peer TLS identity does not match sender"));
        }
        Ok(req)
    }
    pub fn reply(&self, path: &str, req: &Request, body: &[u8]) -> Vec<u8> {
        self.frame(path, req.from, req.nonce, true, body)
    }
    pub async fn call(
        &self,
        node: u64,
        path: &str,
        body: &[u8],
        timeout: Duration,
    ) -> DbResult<Bytes> {
        if body.len() > LIMIT {
            return Err(fault("internal message too large"));
        }
        let endpoint = self
            .0
            .directory
            .read()
            .get(&node)
            .cloned()
            .ok_or_else(|| fault("unknown target"))?;
        let nonce = Uuid::new_v4();
        let mut res = self
            .0
            .client
            .post(format!("{}{path}", endpoint.internal.trim_end_matches('/')))
            .timeout(timeout)
            .body(self.frame(path, node, nonce, false, body))
            .send()
            .await
            .map_err(fault)?
            .error_for_status()
            .map_err(fault)?;
        let leaf = res
            .extensions()
            .get::<reqwest::tls::TlsInfo>()
            .and_then(|tls| tls.peer_certificate())
            .map(|der| <[u8; 32]>::from(Sha256::digest(der)));
        if endpoint.peer_cert_sha256 != leaf {
            return Err(fault("peer TLS identity does not match recipient"));
        }
        let mut buf = Vec::new();
        while let Some(chunk) = res.chunk().await.map_err(fault)? {
            if buf.len() + chunk.len() > LIMIT + FRAME {
                return Err(fault("oversized response"));
            }
            buf.extend_from_slice(&chunk);
        }
        let reply = self.open(path, true, buf.into())?;
        if (reply.from, reply.nonce) != (node, nonce) {
            return Err(fault("mismatched reply"));
        }
        Ok(reply.body)
    }
    pub fn router(&self) -> Router {
        Router::new()
            .route(
                PATH,
                post(|State(n): State<Network>, leaf:Option<Extension<[u8;32]>>, b: Bytes| async move { n.receive(PATH, b,leaf) }),
            )
            .route(
                SNAP_PATH,
                post(|State(n): State<Network>, leaf:Option<Extension<[u8;32]>>, b: Bytes| async move { n.receive(SNAP_PATH, b,leaf) }),
            )
            .layer(DefaultBodyLimit::max(LIMIT + FRAME))
            .with_state(self.clone())
    }
    fn receive(
        &self,
        path: &str,
        body: Bytes,
        leaf: Option<Extension<[u8; 32]>>,
    ) -> Result<Vec<u8>, StatusCode> {
        let req = self
            .verify(path, body, leaf)
            .map_err(|_| StatusCode::FORBIDDEN)?;
        let buf = &req.body;
        if buf.len() < 24 {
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
        self.peer(id)
            .ok_or(StatusCode::NOT_FOUND)?
            .receive(msg)
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        Ok(self.reply(path, &req, &[]))
    }
    async fn send(&self, packet: &Outbound, snapshot: bool) -> DbResult<()> {
        let target = self
            .node(packet.group, packet.message.to)
            .ok_or_else(|| fault("unknown peer"))?;
        let mut buf = Vec::with_capacity(24 + packet.message.compute_size() as usize);
        buf.extend(packet.group.to_be_bytes());
        buf.extend(
            self.0
                .groups
                .get(&packet.group)
                .ok_or_else(|| fault("unknown group"))?
                .as_bytes(),
        );
        packet.message.write_to_vec(&mut buf).map_err(fault)?;
        let (path, timeout) = if snapshot { (SNAP_PATH, 30) } else { (PATH, 2) };
        self.call(target, path, &buf, Duration::from_secs(timeout))
            .await?;
        Ok(())
    }

    /// Start one dispatcher per runtime. Congestion never blocks the Raft loop.
    pub fn dispatcher(&self, capacity: usize) -> mpsc::Sender<Outbound> {
        let (tx, mut rx) = mpsc::channel::<Outbound>(capacity);
        let inner = Arc::downgrade(&self.0);
        let control = Arc::new(Semaphore::new(64));
        let data = Arc::new(Semaphore::new(64));
        let images = Arc::new(Semaphore::new(2));
        let copy = Arc::new(Semaphore::new(8));
        tokio::spawn(async move {
            while let Some(packet) = rx.recv().await {
                let Some(inner) = inner.upgrade() else { break };
                let typ = packet.message.get_msg_type();
                let snapshot = typ == MessageType::MsgSnapshot;
                let catchup = typ == MessageType::MsgAppend
                    && !packet.message.entries.is_empty()
                    && *inner.learner.read() == Some((packet.group, packet.message.to));
                let slots = if snapshot {
                    &images
                } else if catchup {
                    &copy
                } else if typ == MessageType::MsgAppend {
                    &data
                } else {
                    &control
                };
                let to = packet.message.to;
                let Ok(slot) = slots.clone().try_acquire_owned() else {
                    packet.source.feedback(to, snapshot, false);
                    continue;
                };
                tokio::spawn(async move {
                    if snapshot || catchup {
                        inner
                            .budget
                            .charge(packet.message.compute_size().into())
                            .await;
                    }
                    let res = Network(inner).send(&packet, snapshot).await;
                    if let Err(e) = &res {
                        tracing::debug!(%e,to,"raft send failed");
                    }
                    packet.source.feedback(to, snapshot, res.is_ok());
                    drop(slot);
                });
            }
        });
        tx
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn bind_peer_path_generation_and_challenge() {
        let mut spec = ClusterSpec::parse(include_bytes!(
            "../../../deploy/native/cluster.example.json"
        ))
        .unwrap();
        let a = Network::new(&spec, 1, &[42; 32]).unwrap();
        let b = Network::new(&spec, 2, &[42; 32]).unwrap();
        let challenge = Uuid::new_v4();
        let frame: Bytes = a.frame(PATH, 2, challenge, false, b"payload").into();
        let req = b.verify(PATH, frame.clone(), None).unwrap();
        assert_eq!(req.from, 1);
        assert_eq!(req.body.as_ref(), b"payload");
        assert!(b.verify(SNAP_PATH, frame.clone(), None).is_err());
        assert!(a.verify(PATH, frame.clone(), None).is_err());
        assert!(b.open(PATH, true, frame.clone()).is_err());
        spec.identity = spec.identity.successor().unwrap();
        assert!(
            Network::new(&spec, 2, &[42; 32])
                .unwrap()
                .verify(PATH, frame.clone(), None)
                .is_err()
        );
        let mut source = spec.nodes[0].clone();
        source.peer_cert_sha256 = Some([5; 32]);
        b.set_node(source);
        assert!(
            b.verify(PATH, frame.clone(), Some(Extension([5; 32])))
                .is_ok()
        );
        assert!(
            b.verify(PATH, frame.clone(), Some(Extension([9; 32])))
                .is_err()
        );
        assert!(b.verify(PATH, frame.clone(), None).is_err());
        let mut tamper = frame.to_vec();
        tamper[FRAME] ^= 1;
        assert!(b.verify(PATH, tamper.into(), None).is_err());
    }
}
