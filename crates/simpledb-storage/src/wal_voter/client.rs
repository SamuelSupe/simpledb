use super::{MAX_TAIL, MAX_TAIL_BYTES, MultiLsOp, MultiLsReply, MultiLsRequest, Reply, Request, VolumeId, encode, receive};
use crate::{prelude::*, wal_archive::MAX_VOTER_ENTRY_BYTES};
use futures::{StreamExt, stream};
use parking_lot::Mutex;
use rustls_pki_types::{CertificateDer, PrivateKeyDer, ServerName, pem::PemObject};
use simpledb_common::config::WalVoters;
use std::{collections::{BTreeMap, VecDeque}, io};
use tokio::{io::AsyncWriteExt, net::TcpStream, sync::{Notify, watch}, time::timeout};
use tokio_rustls::{TlsConnector, client::TlsStream, rustls::{ClientConfig, RootCertStore}};
const RPC_TIMEOUT: Duration = ms(3_000);
def_fns! {
    fn sto_v(e: impl std::fmt::Display) -> E { sto(format!("WAL voter: {e}")) }
    fn tls(cfg: &WalVoters) -> R<TlsConnector> {
        let (Some(ca), Some((cert, key))) = cfg.tls.load_pem_parts()? else {
            return Err(sto_v("mutual TLS requires CA, client certificate and key"));
        }; let mut roots = RootCertStore::empty(); for c in CertificateDer::pem_slice_iter(&ca) { roots.add(c.map_err(sto_v)?).map_err(sto_v)?; }
        bail_if!(roots.is_empty(), sto_v("empty CA")); let certs = CertificateDer::pem_slice_iter(&cert).collect::<Result<_, _>>().map_err(sto_v)?;
        let key = PrivateKeyDer::from_pem_slice(&key).map_err(sto_v)?;
        let prov = Arc::new(tokio_rustls::rustls::crypto::aws_lc_rs::default_provider()); let mut cfg = ClientConfig::builder_with_provider(prov)
            .with_safe_default_protocol_versions().map_err(sto_v)?.with_root_certificates(roots).with_client_auth_cert(certs, key).map_err(sto_v)?;
        cfg.alpn_protocols = vec![super::STREAM.to_vec(), b"http/1.1".to_vec()]; Ok(TlsConnector::from(Arc::new(cfg)))
    }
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
            let (h, p) = ep.rsplit_once(':').ok_or_else(|| sto_v("expected voter host:port"))?;
            bail_if!(p.parse::<u16>().ok().is_none_or(|p| p == 0), sto_v("invalid voter port"));
            Ok(Self(ep.to_owned(), ServerName::try_from(h.trim_matches(['[', ']']).to_owned()).map_err(sto_v)?, tls, None, ls_id))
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
    struct Tail { indexed: u64, committed: u64, entries: VecDeque<B>, tail_bytes: usize, synced: [u64; 3], rejected: [bool; 3], fenced: bool }
    struct Log { scope: String, epoch: u64, ls_id: Option<String>, tail: Mutex<Tail>, ready: Notify }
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
        pub(crate) async fn prepare(
        cfg: &WalVoters, scope: String, epoch: u64, prev: u64, idx: u64, pinned: Option<[VolumeId; 3]>,
    ) -> R<(Self, Vec<B>)> {
        let tls = tls(cfg)?; let ls_id = cfg.ls_id.clone(); let peers: Vec<_> = cfg.endpoints.iter().map(|a| Peer::new(a, tls.clone(), ls_id.clone())).collect::<Result<_, _>>()?;
        let mut probes = stream::iter(peers.into_iter().enumerate().map(|(i, mut peer)| {
            let req = Request::Prepare { scope: scope.clone(), epoch, previous: prev, after: idx, expected: pinned.map(|ids| ids[i]) };
            async move { let res = timeout(RPC_TIMEOUT, peer.rpc(req)).await; (i, peer, res) }
        })).buffer_unordered(3); let (mut members, mut prepped, mut sel) = (pinned.unwrap_or_default(), vec![], BTreeMap::new());
        let mut need = pick!(pinned.is_none() => 3 ; 2); while let Some((i, peer, resp)) = probes.next().await {
            if let Ok(Ok(Reply::Promised { volume, ref tail })) = resp && volume != 0 && pinned.is_none_or(|ids| ids[i] == volume) {
                members[i] = volume; for (seq, b) in tail {
                    bail_if!(sel.insert(*seq, b.clone()).is_some_and(|ex| ex != *b), cor(format!("conflicting voter records at WAL {seq}")));
                }
                prepped.push((i, peer)); need -= 1; brk_if!(need == 0);
            } else { tracing::warn!(member = i, result = ?resp, "WAL voter did not promise"); }
        }
        bail_if!(need > 0, sto_v("not enough durable epoch promises"));
        bail_if!(members[0] == members[1] || members[0] == members[2] || members[1] == members[2], sto_v("WAL voters must have three distinct volumes"));
        drop(probes); let mut rec = Vec::with_capacity(sel.len()); for (seq, data) in sel {
            let h = crate::wal::WalSegment::peek_header(&data)?; let bad = seq != idx + 1 + rec.len() as u64 || h.wal_seq != seq
                || h.writer_epoch != prev || h.is_fence_marker || data.len() > MAX_VOTER_ENTRY_BYTES;
            bail_if!(bad, cor(format!("invalid voter suffix at WAL {seq}"))); rec.push(data);
        }
        let tail = Tail { indexed: idx, committed: idx, synced: [idx; 3], ..Default::default() };
        let (log, (changes, _)) = (Arc::new(Log { scope, epoch, ls_id: ls_id.clone(), ready: Notify::new(), tail: Mutex::new(tail) }), watch::channel(idx));
        for (i, vol) in members.into_iter().enumerate() {
            let peer = match prepped.iter().position(|(k, _)| *k == i) {
                Some(p) => prepped.swap_remove(p).1, None => Peer::new(&cfg.endpoints[i], tls.clone(), ls_id.clone())?,
            }; tokio::spawn(follow(log.clone(), i, vol, peer, changes.subscribe()));
        }
        Ok((Self { log, changes, publish: tokio::sync::Mutex::new(()), members }, rec))
    }
    }
}
def_fns! {
    async fn follow(log: Arc<Log>, i: usize, vol: VolumeId, mut peer: Peer, mut ch: watch::Receiver<u64>) {
        ret_if!(ch.changed().await.is_err(), ()); while ch.has_changed().is_ok() && !log.is_fenced() {
            let res: io::Result<()> = async {
                if peer.3.is_none() {
                    let req = Request::Prepare { scope: log.scope.clone(), epoch: log.epoch, previous: 0, after: 0, expected: Some(vol) };
                    match timeout(RPC_TIMEOUT, peer.rpc(req)).await?? {
                        Reply::Promised { volume: v, .. } if v == vol => log.tail.lock().rejected[i] = false,
                        Reply::Rejected => { log.mark_rejected(i); return Err(inv("voter rejected epoch")); }
                        _ => return Err(inv("voter refused epoch or volume")),
                    }
                }
                let s = peer.3.take().ok_or_else(|| inv("missing voter socket"))?; let alpn = s.get_ref().1.alpn_protocol() == Some(super::STREAM);
                replicate(&log, i, vol, &mut ch, s, pick!(alpn => super::WINDOW ; 1)).await
            }.await; ret_if!(res.is_ok() || log.is_fenced(), ()); peer.3 = None; tokio::time::sleep(ms(100)).await;
        }
    }
    async fn next_append(log: &Log, vol: VolumeId, ch: &mut watch::Receiver<u64>, sent: u64, avail: usize) -> Option<(Request, u64, usize)> {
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
                    let n = entries.len(); let req = Request::Append { epoch: log.epoch, volume: vol, indexed: t.indexed, first: st + 1, entries };
                    return Some((req, st + n as u64, n));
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
    let mut pend = VecDeque::<(u64, usize, TInst)>::with_capacity(win); loop {
        let resp = receive_voter_reply(log.ls_id.as_deref(), &mut rd); tokio::pin!(resp); loop {
            let avail = MAX_TAIL - pend.iter().map(|p| p.1).sum::<usize>(); let oldest = pend.front().map(|p| p.2); tokio::select! { biased;
                reply = &mut resp, if oldest.is_some() => match reply? {
                    Reply::Synced(high) => {
                        let pos = pend.iter().position(|p| p.0 == high).ok_or_else(|| inv("unexpected ack"))?; pend.drain(..=pos);
                        { let mut t = log.tail.lock(); (t.synced[i], t.rejected[i]) = (high, false); }
                        log.ready.notify_waiters(); break;
                    }
                    Reply::Rejected => { log.mark_rejected(i); return Err(inv("voter rejected append")); }
                    _ => return Err(inv("unconfirmed WAL append")),
                }, _ = async { tokio::time::sleep_until(oldest.unwrap()).await }, if oldest.is_some() => return Err(io::ErrorKind::TimedOut.into()),
                next = next_append(log, vol, ch, sent, avail), if pend.len() < win && avail > 0 => {
                    let (req, high, n) = some_or!(next => return Ok(())); let (dl, frame) = (TInst::now() + RPC_TIMEOUT, encode_voter_req(log.ls_id.as_deref(), &req)?);
                    timeout_at(oldest.unwrap_or(dl), wr.write_all(&frame)).await??; pend.push_back((high, n, dl)); sent = high;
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
                    tail: Mutex::new(Tail { indexed: 0, committed: 0, entries: VecDeque::new(), tail_bytes: 0, synced, rejected: [false; 3], fenced: false }),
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
                Reply::Promised { volume, tail } => { assert!(tail.is_empty()); volume }
                other => panic!("unexpected prepare reply for {ls_id}: {other:?}"),
            };
            // Replicate 2 WAL segments over the same Multi-LS connection via `replicate()`.
            let (changes, _) = watch::channel(0u64);
            let group = Group {
                log: Arc::new(Log {
                    scope: format!("scope-{ls_id}"), epoch: 1, ls_id: Some(ls_id.to_owned()), ready: Notify::new(),
                    tail: Mutex::new(Tail { indexed: 0, committed: 0, entries: VecDeque::new(), tail_bytes: 0, synced: [0; 3], rejected: [false; 3], fenced: false }),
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
                tail: Mutex::new(Tail { indexed: 0, committed: 0, entries: VecDeque::new(), tail_bytes: 0, synced: [0; 3], rejected: [false; 3], fenced: false }),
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
}
