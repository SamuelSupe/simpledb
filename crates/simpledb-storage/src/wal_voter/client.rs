use super::{MAX_TAIL, MAX_TAIL_BYTES, MultiLsOp, MultiLsReply, MultiLsRequest, Reply, Request, VolumeAnchor, VolumeId, VoterProof, encode, receive};
use crate::{prelude::*, wal_archive::MAX_VOTER_ENTRY_BYTES};
use futures::{StreamExt, stream};
use parking_lot::Mutex;
use rustls_pki_types::{CertificateDer, PrivateKeyDer, ServerName, pem::PemObject};
use simpledb_common::{config::WalVoters, fnv1a_64};
use std::{collections::{BTreeMap, HashMap, VecDeque}, io, sync::{LazyLock, atomic::{AtomicUsize, Ordering}}};
use tokio::{io::AsyncWriteExt, net::TcpStream, sync::{Notify, mpsc, oneshot, watch}, time::timeout};
use tokio_rustls::{TlsConnector, client::TlsStream, rustls::{ClientConfig, RootCertStore}};
const RPC_TIMEOUT: Duration = ms(3_000);
/// Step 1b: Bound each DataNode to at most 4 shared pipelined TLS connections per Multi-LS Voter
/// endpoint (200 nodes x 4 = 800 conns << MAX_CONNS=4096 even with 32-64 Primary LSs per node).
const MUX_LANES_PER_ENDPOINT: usize = 4;
const MUX_MAX_INFLIGHT: usize = 32;
const MUX_IDLE_CLOSE: Duration = Duration::from_secs(45);
static MUX_CONNECT_COUNT: AtomicUsize = AtomicUsize::new(0);
static MULTI_LS_VOTER_POOL: LazyLock<MultiLsVoterPool> = LazyLock::new(MultiLsVoterPool::new);
pub fn multi_ls_voter_pool_lane_count() -> usize {
    let mut g = MULTI_LS_VOTER_POOL.lanes.lock();
    g.retain(|_, l| !l.tx.is_closed());
    g.len()
}
pub fn multi_ls_voter_pool_connect_count() -> usize { MUX_CONNECT_COUNT.load(Ordering::Relaxed) }
def_fns! {
    fn sto_v(e: impl std::fmt::Display) -> E { sto(format!("WAL voter: {e}")) }
    fn tls_with_fp(cfg: &WalVoters) -> R<(TlsConnector, u64)> {
        let (Some(ca), Some((cert, key))) = cfg.tls.load_pem_parts()? else {
            return Err(sto_v("mutual TLS requires CA, client certificate and key"));
        };
        let fp = fnv1a_64(&ca).rotate_left(13) ^ fnv1a_64(&cert).rotate_left(29) ^ fnv1a_64(&key);
        let mut roots = RootCertStore::empty(); for c in CertificateDer::pem_slice_iter(&ca) { roots.add(c.map_err(sto_v)?).map_err(sto_v)?; }
        bail_if!(roots.is_empty(), sto_v("empty CA")); let certs = CertificateDer::pem_slice_iter(&cert).collect::<Result<_, _>>().map_err(sto_v)?;
        let key = PrivateKeyDer::from_pem_slice(&key).map_err(sto_v)?;
        let prov = Arc::new(tokio_rustls::rustls::crypto::aws_lc_rs::default_provider()); let mut cfg = ClientConfig::builder_with_provider(prov)
            .with_safe_default_protocol_versions().map_err(sto_v)?.with_root_certificates(roots).with_client_auth_cert(certs, key).map_err(sto_v)?;
        cfg.alpn_protocols = vec![super::STREAM.to_vec(), b"http/1.1".to_vec()]; Ok((TlsConnector::from(Arc::new(cfg)), fp))
    }
    fn parse_voter_endpoint(ep: &str) -> R<ServerName<'static>> {
        let (h, p) = ep.rsplit_once(':').ok_or_else(|| sto_v("expected voter host:port"))?;
        bail_if!(p.parse::<u16>().ok().is_none_or(|p| p == 0), sto_v("invalid voter port"));
        ServerName::try_from(h.trim_matches(['[', ']']).to_owned()).map_err(sto_v)
    }
}
struct MuxCall { frame: Vec<u8>, retry_on_stale: bool, reply: oneshot::Sender<io::Result<Reply>> }
#[derive(Clone)]
struct MuxLane { tx: mpsc::Sender<MuxCall> }
impl MuxLane {
    async fn submit(&self, frame: Vec<u8>, to: Duration) -> io::Result<oneshot::Receiver<io::Result<Reply>>> {
        self.submit_with_retry(frame, false, to).await
    }
    async fn submit_with_retry(&self, frame: Vec<u8>, retry_on_stale: bool, to: Duration) -> io::Result<oneshot::Receiver<io::Result<Reply>>> {
        let (reply_tx, reply_rx) = oneshot::channel();
        timeout(to, self.tx.send(MuxCall { frame, retry_on_stale, reply: reply_tx }))
            .await
            .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))?
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "mux voter lane closed"))?;
        Ok(reply_rx)
    }
    async fn rpc(&self, ls_id: &str, req: Request) -> io::Result<Reply> {
        let retry_on_stale = matches!(req, Request::Prepare { .. });
        let frame = encode_voter_req(Some(ls_id), &req)?;
        let rx = self.submit_with_retry(frame, retry_on_stale, RPC_TIMEOUT).await?;
        timeout(RPC_TIMEOUT, rx)
            .await
            .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))?
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "mux voter connection reset"))?
    }
}
struct MultiLsVoterPool { lanes: Mutex<HashMap<(String, u64, usize), MuxLane>> }
impl MultiLsVoterPool {
    fn new() -> Self { Self { lanes: Mutex::new(HashMap::new()) } }
    fn lane(&self, ep: &str, sname: ServerName<'static>, tls: TlsConnector, tls_fp: u64, ls_id: &str) -> MuxLane {
        let lane_idx = (fnv1a_64(ls_id.as_bytes()) as usize) % MUX_LANES_PER_ENDPOINT;
        let key = (ep.to_owned(), tls_fp, lane_idx);
        let mut g = self.lanes.lock();
        if let Some(existing) = g.get(&key) && !existing.tx.is_closed() {
            return existing.clone();
        }
        g.retain(|_, l| !l.tx.is_closed());
        let (tx, rx) = mpsc::channel::<MuxCall>(64);
        tokio::spawn(mux_lane_driver(ep.to_owned(), sname, tls, rx));
        let lane = MuxLane { tx };
        g.insert(key, lane.clone());
        lane
    }
}
fn is_stale_conn_err(e: &io::Error) -> bool {
    matches!(e.kind(), io::ErrorKind::UnexpectedEof | io::ErrorKind::BrokenPipe | io::ErrorKind::ConnectionReset | io::ErrorKind::ConnectionAborted)
}
fn is_retryable_prepare_err(e: &io::Error) -> bool {
    is_stale_conn_err(e) || matches!(e.kind(), io::ErrorKind::ConnectionRefused | io::ErrorKind::TimedOut | io::ErrorKind::NotConnected)
}
async fn mux_lane_driver(ep: String, sname: ServerName<'static>, tls: TlsConnector, mut rx: mpsc::Receiver<MuxCall>) {
    let mut pending_first: Option<MuxCall> = None;
    loop {
        let first = match pending_first.take() {
            Some(c) => c,
            None => match rx.recv().await { Some(c) => c, None => break },
        };
        if first.reply.is_closed() { continue; }
        let conn: io::Result<TlsStream<TcpStream>> = async {
            let tcp = timeout(RPC_TIMEOUT, TcpStream::connect(&ep)).await??;
            tcp.set_nodelay(true)?;
            timeout(RPC_TIMEOUT, tls.connect(sname.clone(), tcp)).await?
        }.await;
        let stream = match conn {
            Ok(s) => { MUX_CONNECT_COUNT.fetch_add(1, Ordering::Relaxed); s }
            Err(e) => { let _ = first.reply.send(Err(e)); continue; }
        };
        pending_first = run_mux_stream(stream, first, &mut rx).await;
    }
}
/// M0.2: If an idempotent (`retry_on_stale`) call fails on a *reused* pooled stream due to a peer
/// restart (EOF / BrokenPipe / Reset), return it to `mux_lane_driver` for an immediate fresh dial
/// without disturbing unrelated lanes or burning an epoch.
async fn run_mux_stream<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin>(
    stream: S, first: MuxCall, rx: &mut mpsc::Receiver<MuxCall>,
) -> Option<MuxCall> {
    let (mut rd, mut wr) = tokio::io::split(stream);
    let (inflight_tx, mut inflight_rx) = mpsc::channel::<(oneshot::Sender<io::Result<Reply>>, Option<Vec<u8>>)>(MUX_MAX_INFLIGHT);
    let mut first_opt = Some(first);
    let writer = async {
        loop {
            if inflight_tx.capacity() == 0 && inflight_tx.reserve().await.is_err() { break None; }
            let (call, reused) = if let Some(c) = first_opt.take() {
                (c, false)
            } else {
                let c = loop {
                    match timeout(MUX_IDLE_CLOSE, rx.recv()).await {
                        Ok(Some(c)) => break c,
                        Ok(None) => return None,
                        Err(_) if inflight_tx.capacity() == MUX_MAX_INFLIGHT => return None,
                        Err(_) => {}
                    }
                };
                (c, true)
            };
            if call.reply.is_closed() { continue; }
            let Ok(slot) = inflight_tx.reserve().await else { break None; };
            let retry_frame = (reused && call.retry_on_stale).then(|| call.frame.clone());
            match timeout(RPC_TIMEOUT, wr.write_all(&call.frame)).await {
                Ok(Ok(())) => { slot.send((call.reply, retry_frame)); }
                Ok(Err(e)) if reused && call.retry_on_stale && is_stale_conn_err(&e) => {
                    return Some(MuxCall { frame: call.frame, retry_on_stale: false, reply: call.reply });
                }
                Ok(Err(e)) => { let _ = call.reply.send(Err(e)); break None; }
                Err(_) => { let _ = call.reply.send(Err(io::ErrorKind::TimedOut.into())); break None; }
            }
        }
    };
    let reader = async {
        while let Some((reply_tx, retry_frame)) = inflight_rx.recv().await {
            match timeout(RPC_TIMEOUT * 2, receive_voter_reply(Some(""), &mut rd)).await {
                Ok(Ok(rep)) => {
                    let close = matches!(rep, Reply::Gap | Reply::Rejected);
                    let _ = reply_tx.send(Ok(rep));
                    if close { break; }
                }
                Ok(Err(e)) if retry_frame.is_some() && is_stale_conn_err(&e) => {
                    return Some(MuxCall { frame: retry_frame.unwrap(), retry_on_stale: false, reply: reply_tx });
                }
                Ok(Err(e)) => { let _ = reply_tx.send(Err(e)); break; }
                Err(_) => { let _ = reply_tx.send(Err(io::ErrorKind::TimedOut.into())); break; }
            }
        }
        None
    };
    tokio::select! { r = writer => r, r = reader => r }
}
fn encode_voter_req(ls_id: Option<&str>, req: &Request) -> io::Result<Vec<u8>> {
    match ls_id {
        Some(id) => encode(&MultiLsRequest { ls_id: id.to_owned(), op: MultiLsOp::Voter(req.clone()) }),
        None => encode(req),
    }
}
async fn receive_voter_reply(ls_id: Option<&str>, s: &mut (impl tokio::io::AsyncReadExt + Unpin)) -> io::Result<Reply> {
    match ls_id {
        Some(_) => match receive::<MultiLsReply>(s).await? {
            MultiLsReply::Voter(rep) => Ok(rep),
            MultiLsReply::Error(e) => Err(inv(format!("multi-ls voter error: {e}"))),
            other => Err(inv(format!("unexpected multi-ls voter reply: {other:?}"))),
        },
        None => receive::<Reply>(s).await,
    }
}
struct Peer(String, ServerName<'static>, TlsConnector, Option<TlsStream<TcpStream>>, Option<String>);
impl Peer {
    def_fns! {
        fn new(ep: &str, tls: TlsConnector, ls_id: Option<String>) -> R<Self> {
            Ok(Self(ep.to_owned(), parse_voter_endpoint(ep)?, tls, None, ls_id))
        }
        async fn rpc(&mut self, req: Request) -> io::Result<Reply> {
            let mut s = match self.3.take() {
                Some(s) => s, None => { let t = TcpStream::connect(&self.0).await?; t.set_nodelay(true)?; self.2.connect(self.1.clone(), t).await? }
            }; s.write_all(&encode_voter_req(self.4.as_deref(), &req)?).await?; let res = receive_voter_reply(self.4.as_deref(), &mut s).await?; self.3 = Some(s); Ok(res)
        }
    }
}
def_struct! {
    #[derive(Default)]
    struct Tail { indexed: u64, committed: u64, entries: VecDeque<B>, tail_bytes: usize, synced: [u64; 3], confirmed_synced: [u64; 3], confirmed_indexed: [u64; 3], rejected: [bool; 3], fenced: bool }
    struct Log { scope: String, epoch: u64, ls_id: Option<String>, tail: Mutex<Tail>, anchors: Mutex<[VolumeAnchor; 3]>, ready: Notify }
    pub(crate) struct Group { log: Arc<Log>, changes: watch::Sender<u64>, pub(crate) publish: tokio::sync::Mutex<()>, pub(crate) members: [VolumeId; 3] }
}
impl Log {
    def_fns! {
        fn mark_rejected(&self, i: usize) {
            let mut t = self.tail.lock(); t.rejected[i] = true;
            when!(t.rejected.iter().filter(|&&r| r).count() >= 2 => t.fenced = true; drop(t); self.ready.notify_waiters());
        }
        fn is_fenced(&self) -> bool { self.tail.lock().fenced }
    }
}
impl Group {
    def_fns! {
        pub(crate) fn epoch(&self) -> u64 { self.log.epoch }
        pub(crate) fn indexed(&self) -> u64 { self.log.tail.lock().indexed }
        pub(crate) fn committed(&self) -> u64 { self.log.tail.lock().committed }
        pub(crate) fn has_pending(&self) -> bool { !self.log.tail.lock().entries.is_empty() }
        pub(crate) fn prefix(&self, through: u64) -> (u64, Vec<B>) {
            let t = self.log.tail.lock();
            (t.indexed, t.entries.iter().take(through.min(t.committed).saturating_sub(t.indexed) as usize).cloned().collect())
        }
        pub(crate) fn indexed_through(&self, seq: u64) -> R<()> {
            let mut t = self.log.tail.lock(); ret_if!(seq <= t.indexed, Ok(()));
            bail_if!(seq > t.committed && !t.entries.is_empty(), E::WriterFenced); let n = t.entries.len().min((seq - t.indexed) as usize);
            let drained_bytes: usize = t.entries.drain(..n).map(|b| b.len()).sum();
            t.tail_bytes = t.tail_bytes.saturating_sub(drained_bytes);
            (t.indexed, t.committed) = (seq, t.committed.max(seq)); Ok(())
        }
        pub(crate) fn stage(&self, epoch: u64, seq: u64, bytes: B) -> R<bool> {
            bail_if!(epoch != self.epoch(), E::WriterFenced); let mut t = self.log.tail.lock();
            bail_if!(t.fenced || seq <= t.indexed, E::WriterFenced); let off = (seq - t.indexed - 1) as usize;
            when!(let Some(b) = t.entries.get(off) => {
                bail_if!(b != &bytes, E::WriterFenced); drop(t);
                self.changes.send_if_modified(|cur| if seq > *cur { *cur = seq; true } else { false }); return Ok(true);
            });
            ret_if!(
                off != t.entries.len() || off >= MAX_TAIL || (!t.entries.is_empty() && t.tail_bytes.saturating_add(bytes.len()) > MAX_TAIL_BYTES),
                Ok(false)
            );
            t.tail_bytes = t.tail_bytes.saturating_add(bytes.len());
            t.entries.push_back(bytes); drop(t); self.changes.send_if_modified(|cur| if seq > *cur { *cur = seq; true } else { false }); Ok(true)
        }
        pub(crate) async fn confirm(&self, seq: u64) -> R<()> {
            // BUG-64: pin & enable Notified BEFORE locking `tail`.
            loop {
                let changed = self.log.ready.notified(); tokio::pin!(changed); changed.as_mut().enable(); {
                    let mut t = self.log.tail.lock(); bail_if!(t.fenced || seq != t.committed + 1, E::WriterFenced);
                    when!(t.synced.iter().filter(|&&s| s >= seq).count() >= 2 => t.committed = seq; return Ok(()));
                }
                changed.await;
            }
        }
        pub(crate) fn snapshot_anchors(&self) -> [VolumeAnchor; 3] {
            // R1.5: Anchor ONLY per-member sequences actually confirmed on that voter's disk
            // (`confirmed_synced[i]` / `confirmed_indexed[i]`), never primary-global `t.indexed`
            // or synthetic replication cursors (`t.synced[i]`), preventing false rollback lockout.
            let t = self.log.tail.lock();
            let mut a = *self.log.anchors.lock();
            for (i, slot) in a.iter_mut().enumerate() {
                slot.volume_id = self.members[i];
                slot.min_synced_seq = slot.min_synced_seq.max(t.confirmed_synced[i]);
                slot.min_indexed_seq = slot.min_indexed_seq.max(t.confirmed_indexed[i]);
            }
            a
        }
        /// M0.2 + M0.3 + R1.5: Bounded same-epoch Prepare with stale-connection reconnect per slot,
        /// hardware `disk_binding` check, and external high-water rollback detection.
        pub(crate) async fn prepare_anchored(
            cfg: &WalVoters, scope: String, epoch: u64, prev: u64, idx: u64,
            pinned: Option<[VolumeId; 3]>, prev_anchors: Option<[VolumeAnchor; 3]>,
        ) -> R<(Self, Vec<B>)> {
            #[derive(Clone, Copy, PartialEq, Eq)]
            enum SlotState { Pending, Promised, HardRejected }
            let (tls, tls_fp) = tls_with_fp(cfg)?; let ls_id = cfg.ls_id.clone();
            let (mut members, mut sel) = (pinned.unwrap_or_default(), BTreeMap::new());
            let mut anchors = prev_anchors.unwrap_or_default();
            for (i, &v) in members.iter().enumerate() { if anchors[i].volume_id == 0 { anchors[i].volume_id = v; } }
            let mut slots = [SlotState::Pending; 3];
            let mut need = pick!(pinned.is_none() => 3 ; 2);
            let mut rollback_err: Option<E> = None;
            let lanes_opt: Option<Vec<MuxLane>> = if let Some(ref lid) = ls_id {
                Some(cfg.endpoints.iter().map(|ep| {
                    Ok::<_, E>(MULTI_LS_VOTER_POOL.lane(ep, parse_voter_endpoint(ep)?, tls.clone(), tls_fp, lid))
                }).collect::<Result<_, _>>()?)
            } else { None };
            let mut prepped_peers: Vec<(usize, Peer)> = Vec::new();
            let deadline = Instant::now() + Duration::from_millis(1_500);
            let backoffs = [0u64, 30, 80, 150, 250];
            for &delay_ms in &backoffs {
                if need == 0 { break; }
                let pending_idxs: Vec<usize> = (0..3).filter(|&i| slots[i] == SlotState::Pending).collect();
                if pending_idxs.len() < need { break; }
                if delay_ms > 0 {
                    let rem = deadline.saturating_duration_since(Instant::now());
                    if rem.is_zero() { break; }
                    tokio::time::sleep(ms(delay_ms).min(rem)).await;
                }
                let mut record_promise = |i: usize, resp: io::Result<Reply>, peer_opt: Option<Peer>| -> R<bool> {
                    if slots[i] != SlotState::Pending { return Ok(need == 0); }
                    match resp {
                        Ok(Reply::Promised { volume, ref tail, proof }) => {
                            if volume == 0 || pinned.is_some_and(|ids| ids[i] != volume) {
                                tracing::warn!(member = i, volume, "WAL voter volume identity mismatch");
                                slots[i] = SlotState::HardRejected;
                                return Ok(false);
                            }
                            if let Err(e) = verify_voter_proof(i, prev_anchors.map(|a| a[i]), &proof) {
                                tracing::error!(member = i, error = %e, "WAL voter rollback or disk-binding violation");
                                slots[i] = SlotState::HardRejected;
                                rollback_err.get_or_insert(e);
                                return Ok(false);
                            }
                            for (seq, b) in tail {
                                bail_if!(sel.insert(*seq, b.clone()).is_some_and(|ex| ex != *b), cor(format!("conflicting voter records at WAL {seq}")));
                            }
                            members[i] = volume;
                            anchors[i].volume_id = volume;
                            if proof.disk_binding != 0 { anchors[i].disk_binding = proof.disk_binding; }
                            anchors[i].min_promised_epoch = anchors[i].min_promised_epoch.max(epoch);
                            anchors[i].min_synced_seq = anchors[i].min_synced_seq.max(proof.max_seq);
                            anchors[i].min_indexed_seq = anchors[i].min_indexed_seq.max(proof.indexed);
                            slots[i] = SlotState::Promised;
                            if let Some(p) = peer_opt { prepped_peers.push((i, p)); }
                            need -= 1;
                            Ok(need == 0)
                        }
                        Ok(Reply::Rejected) => {
                            tracing::warn!(member = i, "WAL voter rejected epoch");
                            slots[i] = SlotState::HardRejected;
                            Ok(false)
                        }
                        Ok(other) => {
                            tracing::warn!(member = i, reply = ?other, "WAL voter unexpected prepare reply");
                            slots[i] = SlotState::HardRejected;
                            Ok(false)
                        }
                        Err(e) => {
                            tracing::warn!(member = i, error = %e, retryable = is_retryable_prepare_err(&e), "WAL voter prepare transport error");
                            if !is_retryable_prepare_err(&e) { slots[i] = SlotState::HardRejected; }
                            Ok(false)
                        }
                    }
                };
                if let Some(ref lanes) = lanes_opt {
                    let lid = ls_id.as_ref().unwrap();
                    let mut probes = stream::iter(pending_idxs.into_iter().map(|i| {
                        let (lane, req, lid_owned) = (lanes[i].clone(), Request::Prepare { scope: scope.clone(), epoch, previous: prev, after: idx, expected: pinned.map(|ids| ids[i]) }, lid.clone());
                        async move { (i, lane.rpc(&lid_owned, req).await) }
                    })).buffer_unordered(3);
                    while let Some((i, resp)) = probes.next().await {
                        if record_promise(i, resp, None)? { break; }
                    }
                } else {
                    let peers: Vec<(usize, Peer)> = pending_idxs.into_iter().map(|i| {
                        Ok::<_, E>((i, Peer::new(&cfg.endpoints[i], tls.clone(), ls_id.clone())?))
                    }).collect::<Result<_, _>>()?;
                    let mut probes = stream::iter(peers.into_iter().map(|(i, mut peer)| {
                        let req = Request::Prepare { scope: scope.clone(), epoch, previous: prev, after: idx, expected: pinned.map(|ids| ids[i]) };
                        async move { let res = timeout(RPC_TIMEOUT, peer.rpc(req)).await.unwrap_or_else(|_| Err(io::ErrorKind::TimedOut.into())); (i, peer, res) }
                    })).buffer_unordered(3);
                    while let Some((i, peer, resp)) = probes.next().await {
                        if record_promise(i, resp, Some(peer))? { break; }
                    }
                }
            }
            if need > 0 {
                if let Some(e) = rollback_err { return Err(e); }
                return Err(sto_v("not enough durable epoch promises"));
            }
            bail_if!(members[0] == members[1] || members[0] == members[2] || members[1] == members[2], sto_v("WAL voters must have three distinct volumes"));
            let mut rec = Vec::with_capacity(sel.len());
            for (seq, data) in sel {
                let h = crate::wal::WalSegment::peek_header(&data)?;
                let bad = seq != idx + 1 + rec.len() as u64 || h.wal_seq != seq || h.writer_epoch != prev || h.is_fence_marker || data.len() > MAX_VOTER_ENTRY_BYTES;
                bail_if!(bad, cor(format!("invalid voter suffix at WAL {seq}"))); rec.push(data);
            }
            let tail = Tail { indexed: idx, committed: idx, synced: [idx; 3], confirmed_synced: [0; 3], confirmed_indexed: [0; 3], ..Default::default() };
            let (log, (changes, _)) = (Arc::new(Log { scope, epoch, ls_id: ls_id.clone(), ready: Notify::new(), tail: Mutex::new(tail), anchors: Mutex::new(anchors) }), watch::channel(idx));
            // R1.5: Never spawn `follow_member` for a `HardRejected` (rolled-back / mismatched) voter.
            if let Some(lanes) = lanes_opt {
                for (i, vol) in members.into_iter().enumerate() {
                    if slots[i] == SlotState::HardRejected { continue; }
                    tokio::spawn(follow_member(log.clone(), i, vol, prev_anchors.map(|a| a[i]), VoterTransport::Mux { lane: lanes[i].clone(), prepared: slots[i] == SlotState::Promised }, changes.subscribe()));
                }
            } else {
                let mut prepped = prepped_peers;
                for (i, vol) in members.into_iter().enumerate() {
                    if slots[i] == SlotState::HardRejected { continue; }
                    let peer = match prepped.iter().position(|(k, _)| *k == i) {
                        Some(p) => prepped.swap_remove(p).1, None => Peer::new(&cfg.endpoints[i], tls.clone(), ls_id.clone())?,
                    };
                    tokio::spawn(follow_member(log.clone(), i, vol, prev_anchors.map(|a| a[i]), VoterTransport::Legacy(Box::new(peer)), changes.subscribe()));
                }
            }
            Ok((Self { log, changes, publish: tokio::sync::Mutex::new(()), members }, rec))
        }
    }
}
fn verify_voter_proof(i: usize, expected: Option<VolumeAnchor>, proof: &VoterProof) -> R<()> {
    if let Some(anc) = expected {
        if anc.disk_binding != 0 && proof.disk_binding != 0 && proof.disk_binding != anc.disk_binding {
            return Err(cor(format!(
                "WAL voter member {i} disk binding mismatch: expected {:x}, got {:x} (cloned/restored snapshot volume rejected)",
                anc.disk_binding, proof.disk_binding
            )));
        }
        if proof.prev_promised < anc.min_promised_epoch {
            return Err(cor(format!(
                "WAL voter member {i} volume rollback detected: promised epoch {} < anchored {}",
                proof.prev_promised, anc.min_promised_epoch
            )));
        }
        if proof.max_seq < anc.min_synced_seq || proof.indexed < anc.min_indexed_seq {
            return Err(cor(format!(
                "WAL voter member {i} volume rollback detected: max_seq={} indexed={} < anchored synced={} indexed={}",
                proof.max_seq, proof.indexed, anc.min_synced_seq, anc.min_indexed_seq
            )));
        }
    }
    Ok(())
}
enum VoterTransport { Legacy(Box<Peer>), Mux { lane: MuxLane, prepared: bool } }
fn handle_sync_reply<T>(log: &Log, i: usize, pend: &mut VecDeque<(u64, usize, u64, T)>, rep: Reply) -> io::Result<()> {
    match rep {
        Reply::Synced(high) => {
            let pos = pend.iter().position(|p| p.0 == high).ok_or_else(|| inv("unexpected ack"))?;
            let max_idx = pend.drain(..=pos).map(|p| p.2).max().unwrap_or(0);
            {
                let mut t = log.tail.lock();
                t.synced[i] = high;
                t.confirmed_synced[i] = t.confirmed_synced[i].max(high);
                t.confirmed_indexed[i] = t.confirmed_indexed[i].max(max_idx);
                t.rejected[i] = false;
            }
            log.ready.notify_waiters(); Ok(())
        }
        Reply::Rejected => { log.mark_rejected(i); Err(inv("voter rejected append")) }
        _ => Err(inv("unconfirmed WAL append")),
    }
}
def_fns! {
    fn check_prepare_reply(log: &Log, i: usize, vol: VolumeId, expected_anchor: Option<VolumeAnchor>, rep: Reply) -> Result<(), (io::Error, bool)> {
        match rep {
            Reply::Promised { volume: v, proof, .. } if v == vol => {
                if let Err(e) = verify_voter_proof(i, expected_anchor, &proof) {
                    tracing::error!(member = i, error = %e, "reconnecting WAL voter failed proof verification; quarantining slot");
                    log.mark_rejected(i);
                    return Err((inv(e.to_string()), true));
                }
                {
                    let mut a = log.anchors.lock();
                    a[i].volume_id = vol;
                    if proof.disk_binding != 0 { a[i].disk_binding = proof.disk_binding; }
                    a[i].min_promised_epoch = a[i].min_promised_epoch.max(log.epoch);
                    a[i].min_synced_seq = a[i].min_synced_seq.max(proof.max_seq);
                    a[i].min_indexed_seq = a[i].min_indexed_seq.max(proof.indexed);
                }
                log.tail.lock().rejected[i] = false;
                Ok(())
            }
            Reply::Rejected => { log.mark_rejected(i); Err((inv("voter rejected epoch"), false)) }
            _ => Err((inv("voter refused epoch or volume"), false)),
        }
    }
    async fn follow_member(log: Arc<Log>, i: usize, vol: VolumeId, expected_anchor: Option<VolumeAnchor>, mut transport: VoterTransport, mut ch: watch::Receiver<u64>) {
        ret_if!(ch.changed().await.is_err(), ());
        while ch.has_changed().is_ok() && !log.is_fenced() {
            let res: Result<(), (io::Error, bool)> = async {
                let req = || Request::Prepare { scope: log.scope.clone(), epoch: log.epoch, previous: 0, after: 0, expected: Some(vol) };
                match &mut transport {
                    VoterTransport::Legacy(peer) => {
                        if peer.3.is_none() {
                            let rep = timeout(RPC_TIMEOUT, peer.rpc(req())).await.map_err(|_| (io::Error::from(io::ErrorKind::TimedOut), false))?.map_err(|e| (e, false))?;
                            check_prepare_reply(&log, i, vol, expected_anchor, rep)?;
                        }
                        let s = peer.3.take().ok_or_else(|| (inv("missing voter socket"), false))?;
                        let win = pick!(s.get_ref().1.alpn_protocol() == Some(super::STREAM) => super::WINDOW ; 1);
                        replicate(&log, i, vol, &mut ch, s, win).await.map_err(|e| (e, false))
                    }
                    VoterTransport::Mux { lane, prepared } => {
                        let ls_id = log.ls_id.as_deref().unwrap_or_default();
                        if !*prepared {
                            let rep = lane.rpc(ls_id, req()).await.map_err(|e| (e, false))?;
                            check_prepare_reply(&log, i, vol, expected_anchor, rep)?;
                            *prepared = true;
                        }
                        replicate_mux(&log, i, vol, lane, &mut ch).await.map_err(|e| (e, false))
                    }
                }
            }.await;
            match res {
                Ok(()) => return,
                Err((_, true)) => return, // Permanent quarantine on proof / disk-binding violation.
                Err((_, false)) if log.is_fenced() => return,
                Err((_, false)) => {}
            }
            match &mut transport { VoterTransport::Legacy(p) => p.3 = None, VoterTransport::Mux { prepared, .. } => *prepared = false }
            tokio::time::sleep(ms(100)).await;
        }
    }
    async fn replicate_mux(log: &Log, i: usize, vol: VolumeId, lane: &MuxLane, ch: &mut watch::Receiver<u64>) -> io::Result<()> {
        use tokio::time::Instant as TInst;
        let (ls_id, mut sent) = (log.ls_id.as_deref().unwrap_or_default(), log.tail.lock().synced[i]);
        let mut pend = VecDeque::<(u64, usize, u64, (TInst, oneshot::Receiver<io::Result<Reply>>))>::with_capacity(super::WINDOW);
        loop {
            let (avail, oldest) = (MAX_TAIL - pend.iter().map(|p| p.1).sum::<usize>(), pend.front().map(|p| p.3.0));
            tokio::select! {
                biased;
                res = async { (&mut pend.front_mut().unwrap().3.1).await }, if !pend.is_empty() => {
                    let rep = res.map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "mux voter reply dropped"))??;
                    handle_sync_reply(log, i, &mut pend, rep)?;
                }
                _ = async { tokio::time::sleep_until(oldest.unwrap()).await }, if oldest.is_some() => return Err(io::ErrorKind::TimedOut.into()),
                next = next_append(log, vol, ch, sent, avail), if pend.len() < super::WINDOW && avail > 0 => {
                    let (req, high, n, sent_idx) = some_or!(next => return Ok(()));
                    let rx = lane.submit(encode_voter_req(Some(ls_id), &req)?, RPC_TIMEOUT).await?;
                    pend.push_back((high, n, sent_idx, (TInst::now() + RPC_TIMEOUT, rx))); sent = high;
                }
            }
        }
    }
    async fn next_append(log: &Log, vol: VolumeId, ch: &mut watch::Receiver<u64>, sent: u64, avail: usize) -> Option<(Request, u64, usize, u64)> {
        loop {
            let high = *ch.borrow_and_update(); if high > sent {
                let t = log.tail.lock(); let st = t.indexed.max(sent); if st < high {
                    const MAX_BATCH_BYTES: usize = 16 << 20;
                    let (max_n, skip) = (avail.min((high - st) as usize), (st - t.indexed) as usize);
                    let mut entries = Vec::with_capacity(max_n.min(64)); let mut total_bytes = 0usize;
                    for b in t.entries.iter().skip(skip).take(max_n) {
                        if !entries.is_empty() && total_bytes.saturating_add(b.len()) > MAX_BATCH_BYTES { break; }
                        total_bytes = total_bytes.saturating_add(b.len()); entries.push(b.clone());
                    }
                    let (n, sent_idx) = (entries.len(), t.indexed);
                    let req = Request::Append { epoch: log.epoch, volume: vol, indexed: sent_idx, first: st + 1, entries };
                    return Some((req, st + n as u64, n, sent_idx));
                }
            }
            ch.changed().await.ok()?;
        }
    }
    async fn replicate(
        log: &Log, i: usize, vol: VolumeId, ch: &mut watch::Receiver<u64>, socket: impl tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin, win: usize,
    ) -> io::Result<()> {
        use tokio::time::{Instant as TInst, timeout_at};
        let ((mut rd, mut wr), mut sent) = (tokio::io::split(socket), log.tail.lock().synced[i]);
        let mut pend = VecDeque::<(u64, usize, u64, TInst)>::with_capacity(win); loop {
            let resp = receive_voter_reply(log.ls_id.as_deref(), &mut rd); tokio::pin!(resp); loop {
                let (avail, oldest) = (MAX_TAIL - pend.iter().map(|p| p.1).sum::<usize>(), pend.front().map(|p| p.3)); tokio::select! { biased;
                    reply = &mut resp, if oldest.is_some() => { handle_sync_reply(log, i, &mut pend, reply?)?; break; }
                    _ = async { tokio::time::sleep_until(oldest.unwrap()).await }, if oldest.is_some() => return Err(io::ErrorKind::TimedOut.into()),
                    next = next_append(log, vol, ch, sent, avail), if pend.len() < win && avail > 0 => {
                        let (req, high, n, sent_idx) = some_or!(next => return Ok(())); let (dl, frame) = (TInst::now() + RPC_TIMEOUT, encode_voter_req(log.ls_id.as_deref(), &req)?);
                        timeout_at(oldest.unwrap_or(dl), wr.write_all(&frame)).await??; pend.push_back((high, n, sent_idx, dl)); sent = high;
                    }
                }
            }
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, duplex};
    impl Group {
        pub(crate) fn test_group(epoch: u64, synced: [u64; 3]) -> Self {
            let (changes, _) = watch::channel(0); Self {
                log: Arc::new(Log {
                    scope: "cell".into(), epoch, ls_id: None, ready: Notify::new(),
                    tail: Mutex::new(Tail { indexed: 0, committed: 0, entries: VecDeque::new(), tail_bytes: 0, synced, confirmed_synced: synced, confirmed_indexed: [0; 3], rejected: [false; 3], fenced: false }),
                    anchors: Mutex::new([VolumeAnchor::default(); 3]),
                }), changes, members: [1, 2, 3], publish: tokio::sync::Mutex::new(()),
            }
        }
    }
    #[tokio::test]
    async fn pipeline_bounds_read_ahead_and_validates_cumulative_acknowledgements() {
        let group = Group::test_group(7, [0; 3]); let (mut updates, (socket, mut voter), log) =
            (group.changes.subscribe(), duplex(4096), group.log.clone());
        let peer = tokio::spawn(async move { replicate(&log, 0, 1, &mut updates, socket, 2).await });
        let stage = |seq| assert!(group.stage(7, seq, Bytes::from_static(b"entry")).unwrap()); stage(1);
        assert!(matches!(receive::<Request>(&mut voter).await.unwrap(), Request::Append { first: 1,.. }));
        let ack = encode(&Reply::Synced(1)).unwrap(); voter.write_all(&ack[..2]).await.unwrap();
        stage(2); assert!(matches!(receive::<Request>(&mut voter).await.unwrap(), Request::Append { first: 2,.. }));
        stage(3); assert!(timeout(Duration::from_millis(15), voter.read_u8()).await.is_err());
        assert_eq!(group.log.tail.lock().synced[0], 0); voter.write_all(&ack[2..]).await.unwrap();
        assert!(matches!(receive::<Request>(&mut voter).await.unwrap(), Request::Append { first: 3,.. })); voter
            .write_all(&encode(&Reply::Synced(3)).unwrap()).await.unwrap();
        stage(4); assert!(matches!(receive::<Request>(&mut voter).await.unwrap(), Request::Append { first: 4,.. }));
        voter.write_all(&encode(&Reply::Synced(5)).unwrap()).await.unwrap();
        assert_eq!(peer.await.unwrap().unwrap_err().kind(), io::ErrorKind::InvalidData); assert_eq!(group.log.tail.lock().synced, [3, 0, 0]);
        assert_eq!(group.committed(), 0); let ((socket, mut voter), log, mut updates) = (duplex(4096), group.log.clone(), group.changes.subscribe());
        let peer = tokio::spawn(async move { replicate(&log, 0, 1, &mut updates, socket, 1).await });
        assert!(matches!(receive::<Request>(&mut voter).await.unwrap(), Request::Append { first: 4,.. })); drop(group);
        drop(voter); let _ = peer.await.unwrap();
    }
    #[tokio::test]
    async fn bug139_two_voter_rejections_immediately_fence_confirm() {
        let group = Group::test_group(7, [0; 3]); assert!(group.stage(7, 1, Bytes::from_static(b"wal1")).unwrap());
        // Single voter rejection must NOT fence (2-of-3 quorum still achievable).
        group.log.mark_rejected(0); assert!(!group.log.is_fenced());
        // Second voter rejection makes quorum impossible and must wake confirm() with WriterFenced.
        let confirm = group.confirm(1); tokio::pin!(confirm); assert!(timeout(Duration::from_millis(10), &mut confirm).await.is_err());
        group.log.mark_rejected(1); assert!(group.log.is_fenced());
        assert!(matches!(timeout(Duration::from_millis(100), confirm).await.unwrap(), Err(DbError::WriterFenced)));
    }
    #[test]
    fn inv_voter_watch_monotonic_out_of_order_stage() {
        let group = Group::test_group(3, [0; 3]); assert!(group.stage(3, 1, Bytes::from_static(b"wal1")).unwrap());
        assert_eq!(*group.changes.borrow(), 1); assert!(group.stage(3, 2, Bytes::from_static(b"wal2")).unwrap());
        assert_eq!(*group.changes.borrow(), 2);
        // Idempotent retry of earlier seq=1 must NEVER regress watch watermark from 2 back to 1.
        assert!(group.stage(3, 1, Bytes::from_static(b"wal1")).unwrap()); assert_eq!(*group.changes.borrow(), 2);
        // Higher seq advances the watch watermark normally.
        assert!(group.stage(3, 3, Bytes::from_static(b"wal3")).unwrap()); assert_eq!(*group.changes.borrow(), 3);
    }
    #[tokio::test]
    async fn phase_b2_multi_ls_voter_client_protocol_end_to_end() {
        use crate::wal::{TxnWalRecord, WalSegment, WriteOp};
        let dir = tempfile::tempdir().unwrap();
        let svc = super::super::MultiLsLogService::open(dir.path(), 4).unwrap();
        let mk_seg = |seq: u64, key: &'static [u8]| {
            WalSegment {
                writer_epoch: 1, wal_seq: seq, min_ts: seq, max_ts: seq,
                records: vec![TxnWalRecord { commit_ts: seq, tenant_id: 1, ops: vec![WriteOp::put(B::from_static(key), B::from_static(b"v"))] }],
                ..Default::default()
            }.encode().unwrap()
        };
        for ls_id in ["ls-alpha", "ls-beta"] {
            // Prepare on MultiLsLogService via client wire codec.
            let (mut cli_s, mut srv_s) = duplex(16 * 1024);
            let svc_bg = svc.clone();
            let srv = tokio::spawn(async move {
                while let Ok(req) = super::super::receive::<MultiLsRequest>(&mut srv_s).await {
                    let rep = svc_bg.execute(req).await;
                    let enc = encode(&rep).unwrap();
                    if srv_s.write_all(&enc).await.is_err() { break; }
                }
            });
            let prep = Request::Prepare { scope: format!("scope-{ls_id}"), epoch: 1, previous: 0, after: 0, expected: None };
            cli_s.write_all(&encode_voter_req(Some(ls_id), &prep).unwrap()).await.unwrap();
            let volume = match receive_voter_reply(Some(ls_id), &mut cli_s).await.unwrap() {
                Reply::Promised { volume, tail, .. } => { assert!(tail.is_empty()); volume }
                other => panic!("unexpected prepare reply for {ls_id}: {other:?}"),
            };
            // Replicate 2 WAL segments over the same Multi-LS connection via `replicate()`.
            let (changes, _) = watch::channel(0u64);
            let group = Group {
                log: Arc::new(Log {
                    scope: format!("scope-{ls_id}"), epoch: 1, ls_id: Some(ls_id.to_owned()), ready: Notify::new(),
                    tail: Mutex::new(Tail::default()), anchors: Mutex::new([VolumeAnchor::default(); 3]),
                }), changes, members: [volume, volume + 1, volume + 2], publish: tokio::sync::Mutex::new(()),
            };
            let mut updates = group.changes.subscribe();
            let log = group.log.clone();
            let repl = tokio::spawn(async move { replicate(&log, 0, volume, &mut updates, cli_s, 2).await });
            assert!(group.stage(1, 1, mk_seg(1, b"k1")).unwrap());
            assert!(group.stage(1, 2, mk_seg(2, b"k2")).unwrap());
            let dl = tokio::time::Instant::now() + Duration::from_secs(2);
            while group.log.tail.lock().synced[0] < 2 {
                assert!(tokio::time::Instant::now() < dl, "timed out waiting for multi-ls voter sync for {ls_id}");
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            drop(group);
            let _ = repl.await;
            srv.abort();
        }
        match svc.execute(MultiLsRequest { ls_id: String::new(), op: MultiLsOp::ListLs }).await {
            MultiLsReply::LsList(v) => assert_eq!(v, vec!["ls-alpha".to_string(), "ls-beta".to_string()]),
            other => panic!("expected LsList with both LSs, got {other:?}"),
        }
    }

    #[test]
    fn phase_d4_group_stage_enforces_max_tail_bytes() {
        let (changes, _) = watch::channel(0u64);
        let group = Group {
            log: Arc::new(Log {
                scope: "scope-cap".into(), epoch: 1, ls_id: None, ready: Notify::new(),
                tail: Mutex::new(Tail::default()), anchors: Mutex::new([VolumeAnchor::default(); 3]),
            }),
            changes,
            members: [1, 2, 3],
            publish: tokio::sync::Mutex::new(()),
        };
        let chunk = Bytes::from(vec![0xABu8; 2 * 1024 * 1024]); // 2 MiB each
        let mut staged = 0usize;
        for seq in 1u64..=10 {
            if group.stage(1, seq, chunk.clone()).unwrap() {
                staged += 1;
            } else {
                break;
            }
        }
        assert_eq!(staged, 6, "2 MiB * 6 == 12 MiB == MAX_TAIL_BYTES; 7th must return Ok(false)");
        // Advancing indexed drops buffered entries & bytes, allowing staging to resume.
        group.log.tail.lock().indexed = 3;
        assert!(group.stage(1, 7, chunk).unwrap(), "staging must succeed after indexed trims tail_bytes");
    }

    #[tokio::test]
    async fn step1b_multi_ls_voter_pool_multiplexes_12_streams_over_bounded_lanes() {
        // Pure in-process loopback TCP test (no child `openssl` fork that could race sibling
        // `flock` unit tests) exercising `run_mux_stream` + `MuxLane` + `follow_mux` +
        // `replicate_mux` + `MultiLsLogService` across 12 concurrent LogStreams x 3 voters.
        use crate::wal::{TxnWalRecord, WalSegment, WriteOp};
        use tokio::net::TcpListener;

        let dir = tempfile::tempdir().unwrap();
        let accepted = Arc::new(AtomicUsize::new(0));
        let mut addrs = Vec::new();
        let mut srv_handles = Vec::new();
        for i in 0..3usize {
            let vdir = dir.path().join(format!("v{i}"));
            std::fs::create_dir_all(&vdir).unwrap();
            let svc = super::super::MultiLsLogService::open(&vdir, 4).unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            addrs.push(listener.local_addr().unwrap().to_string());
            let acc_cnt = accepted.clone();
            srv_handles.push(tokio::spawn(async move {
                while let Ok((sock, _)) = listener.accept().await {
                    acc_cnt.fetch_add(1, Ordering::Relaxed);
                    let svc_c = svc.clone();
                    tokio::spawn(async move {
                        let _ = sock.set_nodelay(true);
                        let (mut rd, mut wr) = tokio::io::split(sock);
                        let (ptx, mut prx) = mpsc::channel::<oneshot::Receiver<MultiLsReply>>(32);
                        let rdr = async {
                            while let Ok(slot) = ptx.reserve().await {
                                let Ok(req) = super::super::receive::<MultiLsRequest>(&mut rd).await else { break; };
                                slot.send(svc_c.submit(req).await);
                            }
                        };
                        let rsp = async {
                            while let Some(rx) = prx.recv().await {
                                let rep = rx.await.unwrap_or_else(|_| MultiLsReply::Error("closed".into()));
                                let close = matches!(rep, MultiLsReply::Voter(Reply::Gap | Reply::Rejected));
                                if wr.write_all(&encode(&rep).unwrap()).await.is_err() || close { break; }
                            }
                        };
                        tokio::select! { _ = rdr => {} _ = rsp => {} }
                    });
                }
            }));
        }

        // Create bounded `MUX_LANES_PER_ENDPOINT` (=4) shared TCP lanes per voter endpoint.
        let mut lane_map: HashMap<(usize, usize), MuxLane> = HashMap::new();
        let mut driver_handles = Vec::new();
        let mut get_lane = |voter_idx: usize, ls_id: &str| -> MuxLane {
            let lane_idx = (fnv1a_64(ls_id.as_bytes()) as usize) % MUX_LANES_PER_ENDPOINT;
            lane_map.entry((voter_idx, lane_idx)).or_insert_with(|| {
                let ep = addrs[voter_idx].clone();
                let (tx, mut rx) = mpsc::channel::<MuxCall>(64);
                driver_handles.push(tokio::spawn(async move {
                    let mut pending: Option<MuxCall> = None;
                    loop {
                        let first = match pending.take() { Some(c) => c, None => match rx.recv().await { Some(c) => c, None => break } };
                        if first.reply.is_closed() { continue; }
                        match TcpStream::connect(&ep).await {
                            Ok(s) => { let _ = s.set_nodelay(true); pending = run_mux_stream(s, first, &mut rx).await; }
                            Err(e) => { let _ = first.reply.send(Err(e)); }
                        }
                    }
                }));
                MuxLane { tx }
            }).clone()
        };

        let mut groups = Vec::new();
        for idx in 0..12usize {
            let ls_id = format!("ls-mux-{idx:02}");
            let mut members = [0u128; 3];
            let mut lanes = Vec::with_capacity(3);
            for (v, m) in members.iter_mut().enumerate() {
                let lane = get_lane(v, &ls_id);
                let rep = lane.rpc(&ls_id, Request::Prepare { scope: format!("s-{ls_id}"), epoch: 1, previous: 0, after: 0, expected: None }).await.unwrap();
                match rep {
                    Reply::Promised { volume, tail, .. } => { assert!(tail.is_empty()); *m = volume; }
                    other => panic!("unexpected prepare reply: {other:?}"),
                }
                lanes.push(lane);
            }
            let (changes, _) = watch::channel(0u64);
            let log = Arc::new(Log {
                scope: format!("s-{ls_id}"), epoch: 1, ls_id: Some(ls_id.clone()), ready: Notify::new(),
                tail: Mutex::new(Tail::default()), anchors: Mutex::new([VolumeAnchor::default(); 3]),
            });
            for (v, vol) in members.into_iter().enumerate() {
                tokio::spawn(follow_member(log.clone(), v, vol, None, VoterTransport::Mux { lane: lanes[v].clone(), prepared: true }, changes.subscribe()));
            }
            groups.push((ls_id, Group { log, changes, publish: tokio::sync::Mutex::new(()), members }));
        }
        let mk_seg = |seq: u64, k: &str| {
            WalSegment {
                writer_epoch: 1, wal_seq: seq, min_ts: seq, max_ts: seq,
                records: vec![TxnWalRecord { commit_ts: seq, tenant_id: 1, ops: vec![WriteOp::put(B::from(k.to_owned()), B::from_static(b"v"))] }],
                ..Default::default()
            }.encode().unwrap()
        };
        let mut tasks = tokio::task::JoinSet::new();
        for (ls_id, g) in groups {
            tasks.spawn(async move {
                assert!(g.stage(1, 1, mk_seg(1, &format!("{ls_id}-1"))).unwrap());
                assert!(g.stage(1, 2, mk_seg(2, &format!("{ls_id}-2"))).unwrap());
                timeout(Duration::from_secs(5), g.confirm(1)).await.unwrap().unwrap();
                timeout(Duration::from_secs(5), g.confirm(2)).await.unwrap().unwrap();
                assert_eq!(g.committed(), 2);
            });
        }
        while let Some(r) = tasks.join_next().await { r.unwrap(); }
        let total_conns = accepted.load(Ordering::Relaxed);
        assert!(
            total_conns <= MUX_LANES_PER_ENDPOINT * 3,
            "12 Multi-LS streams across 3 voters must share <= {} TCP connections (not 36), accepted {total_conns}",
            MUX_LANES_PER_ENDPOINT * 3
        );
        for h in driver_handles { h.abort(); }
        for h in srv_handles { h.abort(); }
    }

    /// W3 safety invariant: 2-batch pipelined pre-staging enforces strict contiguous prefix
    /// confirmation (`confirm(2)` cannot commit before `confirm(1)`) and immediately fences `seq=2`
    /// if the voter quorum rejects/fences.
    #[tokio::test]
    async fn w3_pipelined_two_batch_contiguous_confirm_and_fence_safety() {
        let g = Group::test_group(5, [2, 2, 0]);
        assert!(g.stage(5, 1, Bytes::from_static(b"batch-1")).unwrap());
        assert!(g.stage(5, 2, Bytes::from_static(b"batch-2")).unwrap());
        // Idempotent re-stage hit on batch 2 returns true.
        assert!(g.stage(5, 2, Bytes::from_static(b"batch-2")).unwrap());
        // Out-of-order confirm(2) before confirm(1) MUST fail closed with WriterFenced!
        assert!(matches!(g.confirm(2).await, Err(DbError::WriterFenced)));
        // Contiguous order confirm(1) -> confirm(2) succeeds cleanly.
        g.confirm(1).await.unwrap();
        assert_eq!(g.committed(), 1);
        g.confirm(2).await.unwrap();
        assert_eq!(g.committed(), 2);

        // If quorum rejects/fences while batch N+1 is staged, confirm(N+1) MUST fail with WriterFenced.
        let g2 = Group::test_group(5, [0, 0, 0]);
        assert!(g2.stage(5, 1, Bytes::from_static(b"b1")).unwrap());
        assert!(g2.stage(5, 2, Bytes::from_static(b"b2")).unwrap());
        g2.log.mark_rejected(0);
        g2.log.mark_rejected(1);
        assert!(matches!(g2.confirm(1).await, Err(DbError::WriterFenced)));
        assert!(matches!(g2.confirm(2).await, Err(DbError::WriterFenced)));
        assert_eq!(g2.committed(), 0);
    }

    /// M0.2: Killing and restarting a Multi-LS voter on the same port while the client keeps its
    /// pooled `MuxLane` intact MUST succeed 13/13 times on the FIRST Prepare call (0 stale-conn EOFs).
    #[tokio::test]
    async fn m0_2_mux_stale_conn_restart_13_of_13_first_round_prepare_succeeds() {
        use tokio::net::TcpListener;
        let dir = tempfile::tempdir().unwrap();
        let ls_id = "ls-restart-matrix";
        let probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = probe.local_addr().unwrap();
        drop(probe);

        let spawn_voter = |dir_path: std::path::PathBuf, bind_addr: std::net::SocketAddr| {
            let svc = super::super::MultiLsLogService::open(&dir_path, 2).unwrap();
            let stop = Arc::new(Notify::new());
            let stop_bg = stop.clone();
            let h = tokio::spawn(async move {
                let listener = TcpListener::bind(bind_addr).await.unwrap();
                let mut conn_tasks = Vec::new();
                loop {
                    tokio::select! {
                        _ = stop_bg.notified() => break,
                        res = listener.accept() => {
                            let Ok((s, _)) = res else { break };
                            let _ = s.set_nodelay(true);
                            let svc_c = svc.clone();
                            conn_tasks.push(tokio::spawn(async move {
                                let (mut rd, mut wr) = tokio::io::split(s);
                                while let Ok(req) = super::super::receive::<MultiLsRequest>(&mut rd).await {
                                    let rep = svc_c.execute(req).await;
                                    if wr.write_all(&encode(&rep).unwrap()).await.is_err() { break; }
                                }
                            }));
                        }
                    }
                }
                for t in conn_tasks { t.abort(); }
                drop(listener);
            });
            (stop, h)
        };

        let ep = addr.to_string();
        let (tx, mut rx) = mpsc::channel::<MuxCall>(64);
        let driver = tokio::spawn(async move {
            let mut pending: Option<MuxCall> = None;
            loop {
                let first = match pending.take() { Some(c) => c, None => match rx.recv().await { Some(c) => c, None => break } };
                if first.reply.is_closed() { continue; }
                match TcpStream::connect(&ep).await {
                    Ok(s) => { let _ = s.set_nodelay(true); pending = run_mux_stream(s, first, &mut rx).await; }
                    Err(e) => { let _ = first.reply.send(Err(e)); }
                }
            }
        });
        let lane = MuxLane { tx };

        // Round 0: start voter and warm the pooled MuxLane connection.
        let (mut stop, mut srv) = spawn_voter(dir.path().to_path_buf(), addr);
        tokio::time::sleep(Duration::from_millis(20)).await;
        let vol = match lane.rpc(ls_id, Request::Prepare { scope: "s-restart".into(), epoch: 1, previous: 0, after: 0, expected: None }).await.unwrap() {
            Reply::Promised { volume, .. } => volume,
            other => panic!("unexpected initial reply: {other:?}"),
        };

        // Repeat 13 kill+restart cycles keeping the exact same `MuxLane` pool without clearing it.
        for round in 1u64..=13 {
            stop.notify_waiters();
            let _ = srv.await;
            (stop, srv) = spawn_voter(dir.path().to_path_buf(), addr);
            tokio::time::sleep(Duration::from_millis(20)).await;
            let rep = lane.rpc(ls_id, Request::Prepare { scope: "s-restart".into(), epoch: round + 1, previous: round, after: 0, expected: Some(vol) }).await
                .unwrap_or_else(|e| panic!("M0.2 regression: round {round}/13 failed on reused MuxLane: {e}"));
            match rep {
                Reply::Promised { volume: v, proof, .. } => {
                    assert_eq!(v, vol);
                    assert_eq!(proof.prev_promised, round);
                }
                other => panic!("round {round}/13 unexpected reply: {other:?}"),
            }
        }
        stop.notify_waiters();
        let _ = srv.await;
        driver.abort();
    }

    /// R1.5: Verify `snapshot_anchors` never fabricates `min_indexed_seq` / `min_synced_seq`
    /// from unconfirmed primary-global `t.indexed` or synthetic `t.synced`, AND `check_prepare_reply`
    /// permanently quarantines a reconnecting voter that fails proof / disk-binding checks.
    #[test]
    fn r1_5_voter_anchors_do_not_brick_clean_failovers_and_follow_member_enforces_proof() {
        let g = Group::test_group(2, [5, 5, 5]);
        {
            let mut t = g.log.tail.lock();
            t.indexed = 5;
            t.committed = 5;
            t.confirmed_synced = [0, 0, 0];
            t.confirmed_indexed = [0, 0, 0];
        }
        // Unconfirmed primary-global `t.indexed = 5` and synthetic `synced = [5,5,5]` MUST NOT
        // pollute anchors for voters that never actually persisted `seq=5` / `indexed=5`.
        let snap = g.snapshot_anchors();
        for slot in snap {
            assert_eq!(slot.min_synced_seq, 0);
            assert_eq!(slot.min_indexed_seq, 0);
        }

        // Reconnecting voter with rolled-back proof MUST fail fatally (`quarantine == true`).
        let expected = Some(VolumeAnchor {
            volume_id: 1, disk_binding: 0xABCD, min_promised_epoch: 5, min_synced_seq: 10, min_indexed_seq: 4,
        });
        let rolled_back_rep = Reply::Promised {
            volume: 1, tail: vec![],
            proof: VoterProof { disk_binding: 0xABCD, prev_promised: 5, accepted: 5, indexed: 4, max_seq: 3 },
        };
        let err = check_prepare_reply(&g.log, 0, 1, expected, rolled_back_rep).unwrap_err();
        assert!(err.1, "rollback violation on reconnect must return fatal quarantine flag");
        assert!(g.log.tail.lock().rejected[0]);

        // Valid reconnect passes and records updated anchor proof.
        let ok_rep = Reply::Promised {
            volume: 2, tail: vec![],
            proof: VoterProof { disk_binding: 0xBEEF, prev_promised: 5, accepted: 5, indexed: 4, max_seq: 10 },
        };
        let expected_ok = Some(VolumeAnchor {
            volume_id: 2, disk_binding: 0xBEEF, min_promised_epoch: 5, min_synced_seq: 10, min_indexed_seq: 4,
        });
        assert!(check_prepare_reply(&g.log, 1, 2, expected_ok, ok_rep).is_ok());
        assert_eq!(g.log.anchors.lock()[1].min_synced_seq, 10);
    }
}
