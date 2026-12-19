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
mod read_replies;
use read_replies::{Probe, ReadReplies};
const FRAME: usize = 32 + 8 + 8 + 16;
const LIMIT: usize = 64 << 20;
const PATH: &str = "/internal/v1/raft";
const SNAP_PATH: &str = "/internal/v1/snapshot";
const READ_PATH: &str = "/internal/v1/raft/read";
const READ_LIMIT: usize = 24 + 512;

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
    replies: ReadReplies,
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
            replies: ReadReplies::default(),
        })))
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
        let reply_limit = if path == READ_PATH { READ_LIMIT } else { LIMIT };
        let mut path = path;
        let (nonce, mut res) = loop {
            let nonce = Uuid::new_v4();
            let res = self
                .0
                .client
                .post(format!("{}{path}", endpoint.internal.trim_end_matches('/')))
                .timeout(timeout)
                .body(self.frame(path, node, nonce, false, body))
                .send()
                .await
                .map_err(fault)?;
            // An older server has no read endpoint. Re-sign just this
            // heartbeat for the legacy endpoint, which replies out of band.
            if path == READ_PATH && res.status() == StatusCode::NOT_FOUND {
                path = PATH;
                continue;
            }
            break (nonce, res.error_for_status().map_err(fault)?);
        };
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
            if buf.len() + chunk.len() > reply_limit + FRAME {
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
                post(|State(n): State<Network>, leaf:Option<Extension<[u8;32]>>, b: Bytes| async move { n.receive(PATH, b,leaf).await }),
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
        if let Some(probe) = &packet.probe {
            // One timer for both voters. Exclude outbound queueing and don't
            // restart the timer when a tick retries the same read context.
            probe.sent.get_or_init(tokio::time::Instant::now);
        }
        if self.0.replies.enabled()
            && let Some(probe) = Probe::request(packet.group, &packet.message)
            && let Some(_slot) = self.0.replies.outgoing()
        {
            let reply = self
                .call(target, READ_PATH, &buf, Duration::from_secs(2))
                .await?;
            if !reply.is_empty() {
                if reply.get(..24) != Some(&buf[..24]) {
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
        let (path, timeout) = if snapshot { (SNAP_PATH, 30) } else { (PATH, 2) };
        self.call(target, path, &buf, Duration::from_secs(timeout))
            .await?;
        Ok(())
    }

    /// Start one dispatcher per runtime. Congestion never blocks the Raft loop.
    pub fn dispatcher(&self, capacity: usize) -> mpsc::Sender<Outbound> {
        let (tx, mut rx) = mpsc::channel::<Outbound>(capacity);
        let fallback = tx.downgrade();
        let inner = Arc::downgrade(&self.0);
        let control = Arc::new(Semaphore::new(64));
        let data = Arc::new(Semaphore::new(64));
        let images = Arc::new(Semaphore::new(2));
        let copy = Arc::new(Semaphore::new(8));
        tokio::spawn(async move {
            while let Some(packet) = rx.recv().await {
                let Some(inner) = inner.upgrade() else { break };
                let typ = packet.message.get_msg_type();
                let packet = if typ == MessageType::MsgHeartbeatResponse && inner.replies.enabled()
                {
                    let Some(packet) = inner.replies.deliver(packet, &fallback) else {
                        continue;
                    };
                    packet
                } else {
                    packet
                };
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
