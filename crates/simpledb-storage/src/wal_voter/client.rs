use super::{MAX_TAIL, Reply, Request, VolumeId, encode, invalid, receive};
use crate::wal_archive::MAX_ENTRY_BYTES;
use bytes::Bytes;
use futures::{StreamExt, stream};
use parking_lot::Mutex;
use rustls_pki_types::{CertificateDer, PrivateKeyDer, ServerName, pem::PemObject};
use simpledb_common::{DbError, DbResult, config::WalVoters};
use std::{
    collections::{BTreeMap, VecDeque},
    io,
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::AsyncWriteExt,
    net::TcpStream,
    sync::{Notify, watch},
    time::timeout,
};
use tokio_rustls::{
    TlsConnector,
    client::TlsStream,
    rustls::{ClientConfig, RootCertStore},
};
// BUG-140: tolerate sub-second/1-2s real disk fsync stalls (btrfs/EBS/NVMe GC) without
// tearing down mTLS pipelines and triggering cascading Prepare reconnect storms.
const RPC_TIMEOUT: Duration = Duration::from_millis(3_000);
const PREPARE_TIMEOUT: Duration = Duration::from_millis(3_000);
fn storage(e: impl std::fmt::Display) -> DbError {
    DbError::Storage(format!("WAL voter: {e}"))
}
fn tls(cfg: &WalVoters) -> DbResult<TlsConnector> {
    let (Some(ca), Some((cert, key))) = cfg.tls.load_pem_parts()? else {
        return Err(storage(
            "mutual TLS requires CA, client certificate and key",
        ));
    };
    let mut roots = RootCertStore::empty();
    for c in CertificateDer::pem_slice_iter(&ca) {
        roots.add(c.map_err(storage)?).map_err(storage)?;
    }
    if roots.is_empty() {
        return Err(storage("empty CA"));
    }
    let certs = CertificateDer::pem_slice_iter(&cert)
        .collect::<Result<_, _>>()
        .map_err(storage)?;
    let key = PrivateKeyDer::from_pem_slice(&key).map_err(storage)?;
    let mut tls = ClientConfig::builder_with_provider(Arc::new(
        tokio_rustls::rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(storage)?
    .with_root_certificates(roots)
    .with_client_auth_cert(certs, key)
    .map_err(storage)?;
    tls.alpn_protocols = vec![super::STREAM.to_vec(), b"http/1.1".to_vec()];
    Ok(TlsConnector::from(Arc::new(tls)))
}
struct Peer {
    address: String,
    name: ServerName<'static>,
    tls: TlsConnector,
    socket: Option<TlsStream<TcpStream>>,
}
impl Peer {
    fn new(endpoint: &str, tls: TlsConnector) -> DbResult<Self> {
        let (host, port) = endpoint
            .rsplit_once(':')
            .ok_or_else(|| storage("expected voter host:port"))?;
        if port.parse::<u16>().ok().is_none_or(|p| p == 0) {
            return Err(storage("invalid voter port"));
        }
        let name =
            ServerName::try_from(host.trim_matches(['[', ']']).to_owned()).map_err(storage)?;
        Ok(Self {
            address: endpoint.to_owned(),
            name,
            tls,
            socket: None,
        })
    }
    async fn rpc(&mut self, req: Request) -> io::Result<Reply> {
        let mut s = match self.socket.take() {
            Some(s) => s,
            None => {
                let t = TcpStream::connect(&self.address).await?;
                t.set_nodelay(true)?;
                self.tls.connect(self.name.clone(), t).await?
            }
        };
        s.write_all(&encode(&req)?).await?;
        let res = receive(&mut s).await?;
        self.socket = Some(s);
        Ok(res)
    }
}
struct Tail {
    indexed: u64,
    committed: u64,
    entries: VecDeque<Bytes>,
    synced: [u64; 3],
    rejected: [bool; 3],
    fenced: bool,
}
struct Log {
    scope: String,
    epoch: u64,
    tail: Mutex<Tail>,
    ready: Notify,
}
impl Log {
    fn mark_rejected(&self, i: usize) {
        let mut t = self.tail.lock();
        t.rejected[i] = true;
        if t.rejected.iter().filter(|&&r| r).count() >= 2 {
            t.fenced = true;
            drop(t);
            self.ready.notify_waiters();
        }
    }
    fn clear_rejected(&self, i: usize) {
        self.tail.lock().rejected[i] = false;
    }
    fn is_fenced(&self) -> bool {
        self.tail.lock().fenced
    }
}
pub(crate) struct Group {
    log: Arc<Log>,
    changes: watch::Sender<u64>,
    pub(crate) publish: tokio::sync::Mutex<()>,
    pub(crate) members: [VolumeId; 3],
}
impl Group {
    pub(crate) async fn prepare(
        cfg: &WalVoters,
        scope: String,
        epoch: u64,
        previous: u64,
        indexed: u64,
        pinned: Option<[VolumeId; 3]>,
    ) -> DbResult<(Self, Vec<Bytes>)> {
        let tls = tls(cfg)?;
        let peers = cfg
            .endpoints
            .iter()
            .map(|a| Peer::new(a, tls.clone()))
            .collect::<Result<Vec<_>, _>>()?;
        let mut probes = stream::iter(peers.into_iter().enumerate().map(|(i, mut peer)| {
            let req = Request::Prepare {
                scope: scope.clone(),
                epoch,
                previous,
                after: indexed,
                expected: pinned.map(|ids| ids[i]),
            };
            async move {
                let r = timeout(PREPARE_TIMEOUT, peer.rpc(req)).await;
                (i, peer, r)
            }
        }))
        .buffer_unordered(3);
        let (mut members, mut prepared, mut selected, mut needed) = (
            pinned.unwrap_or_default(),
            Vec::new(),
            BTreeMap::new(),
            if pinned.is_none() { 3 } else { 2 },
        );
        while let Some((i, peer, resp)) = probes.next().await {
            match resp {
                Ok(Ok(Reply::Promised { volume, tail }))
                    if volume != 0 && pinned.is_none_or(|ids| ids[i] == volume) =>
                {
                    members[i] = volume;
                    for (seq, bytes) in tail {
                        if let Some(ex) = selected.insert(seq, bytes.clone())
                            && ex != bytes
                        {
                            return Err(DbError::Corruption(format!(
                                "conflicting voter records at WAL {seq}"
                            )));
                        }
                    }
                    prepared.push((i, peer));
                    needed -= 1;
                    if needed == 0 {
                        break;
                    }
                }
                reply => tracing::warn!(member=i, result=?reply, "WAL voter did not promise"),
            }
        }
        if needed > 0 {
            return Err(storage("not enough durable epoch promises"));
        }
        if members[0] == members[1] || members[0] == members[2] || members[1] == members[2] {
            return Err(storage("WAL voters must have three distinct volumes"));
        }
        drop(probes);
        let mut recovered = Vec::with_capacity(selected.len());
        for (seq, data) in selected {
            let seg = crate::wal::WalSegment::decode(&data)?;
            if seq != indexed + 1 + recovered.len() as u64
                || seg.wal_seq != seq
                || seg.writer_epoch != previous
                || seg.is_fence_marker
                || data.len() > MAX_ENTRY_BYTES
            {
                return Err(DbError::Corruption(format!(
                    "invalid voter suffix at WAL {seq}"
                )));
            }
            recovered.push(data);
        }
        let log = Arc::new(Log {
            scope,
            epoch,
            ready: Notify::new(),
            tail: Mutex::new(Tail {
                indexed,
                committed: indexed,
                entries: VecDeque::new(),
                synced: [indexed; 3],
                rejected: [false; 3],
                fenced: false,
            }),
        });
        let (changes, _) = watch::channel(indexed);
        for (i, vol) in members.into_iter().enumerate() {
            let peer = if let Some(pos) = prepared.iter().position(|(idx, _)| *idx == i) {
                prepared.swap_remove(pos).1
            } else {
                Peer::new(&cfg.endpoints[i], tls.clone())?
            };
            tokio::spawn(follow(log.clone(), i, vol, peer, changes.subscribe()));
        }
        Ok((
            Self {
                log,
                changes,
                publish: tokio::sync::Mutex::new(()),
                members,
            },
            recovered,
        ))
    }
    pub(crate) fn epoch(&self) -> u64 {
        self.log.epoch
    }
    pub(crate) fn indexed(&self) -> u64 {
        self.log.tail.lock().indexed
    }
    pub(crate) fn committed(&self) -> u64 {
        self.log.tail.lock().committed
    }
    pub(crate) fn has_pending(&self) -> bool {
        !self.log.tail.lock().entries.is_empty()
    }
    pub(crate) fn stage(&self, epoch: u64, seq: u64, bytes: Bytes) -> DbResult<bool> {
        if epoch != self.epoch() {
            return Err(DbError::WriterFenced);
        }
        let mut t = self.log.tail.lock();
        if t.fenced || seq <= t.indexed {
            return Err(DbError::WriterFenced);
        }
        let off = (seq - t.indexed - 1) as usize;
        if let Some(b) = t.entries.get(off) {
            return if b == &bytes {
                Ok(true)
            } else {
                Err(DbError::WriterFenced)
            };
        }
        if off != t.entries.len() || off >= MAX_TAIL {
            return Ok(false);
        }
        t.entries.push_back(bytes);
        drop(t);
        self.changes.send_replace(seq);
        Ok(true)
    }
    pub(crate) async fn confirm(&self, seq: u64) -> DbResult<()> {
        // BUG-64: pin & enable Notified BEFORE locking `tail` so 2nd-voter notify_waiters() can never be missed.
        loop {
            let changed = self.log.ready.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            {
                let mut t = self.log.tail.lock();
                if t.fenced || seq != t.committed + 1 {
                    return Err(DbError::WriterFenced);
                }
                if t.synced.iter().filter(|&&s| s >= seq).count() >= 2 {
                    t.committed = seq;
                    return Ok(());
                }
            }
            changed.await;
        }
    }
    pub(crate) fn prefix(&self, through: u64) -> (u64, Vec<Bytes>) {
        let t = self.log.tail.lock();
        (
            t.indexed,
            t.entries
                .iter()
                .take(through.min(t.committed).saturating_sub(t.indexed) as usize)
                .cloned()
                .collect(),
        )
    }
    pub(crate) fn indexed_through(&self, seq: u64) -> DbResult<()> {
        let mut t = self.log.tail.lock();
        if seq <= t.indexed {
            return Ok(());
        }
        if seq > t.committed && !t.entries.is_empty() {
            return Err(DbError::WriterFenced);
        }
        let n = t.entries.len().min((seq - t.indexed) as usize);
        t.entries.drain(..n);
        t.indexed = seq;
        t.committed = t.committed.max(seq);
        Ok(())
    }
}
async fn follow(
    log: Arc<Log>,
    i: usize,
    volume: VolumeId,
    mut peer: Peer,
    mut changes: watch::Receiver<u64>,
) {
    if changes.changed().await.is_err() {
        return;
    }
    while changes.has_changed().is_ok() && !log.is_fenced() {
        let res = async {
            if peer.socket.is_none() {
                let req = Request::Prepare {
                    scope: log.scope.clone(),
                    epoch: log.epoch,
                    previous: 0,
                    after: 0,
                    expected: Some(volume),
                };
                match timeout(RPC_TIMEOUT, peer.rpc(req)).await?? {
                    Reply::Promised { volume: v, .. } if v == volume => {
                        log.clear_rejected(i);
                    }
                    Reply::Rejected => {
                        log.mark_rejected(i);
                        return Err(invalid("voter rejected the current writer epoch"));
                    }
                    _ => return Err(invalid("voter refused the current writer epoch or volume")),
                }
            }
            let socket = peer
                .socket
                .take()
                .ok_or_else(|| invalid("missing voter socket"))?;
            let window = if socket.get_ref().1.alpn_protocol() == Some(super::STREAM) {
                super::WINDOW
            } else {
                1
            };
            replicate(&log, i, volume, &mut changes, socket, window).await
        }
        .await;
        if res.is_ok() || log.is_fenced() {
            return;
        }
        peer.socket = None;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}
async fn next_append(
    log: &Log,
    volume: VolumeId,
    changes: &mut watch::Receiver<u64>,
    sent: u64,
    avail: usize,
) -> Option<(Request, u64, usize)> {
    loop {
        let high = *changes.borrow_and_update();
        if high > sent {
            let t = log.tail.lock();
            let start = t.indexed.max(sent);
            if start < high {
                let count = avail.min((high - start) as usize);
                let entries = t
                    .entries
                    .iter()
                    .skip((start - t.indexed) as usize)
                    .take(count)
                    .cloned()
                    .collect();
                return Some((
                    Request::Append {
                        epoch: log.epoch,
                        volume,
                        indexed: t.indexed,
                        first: start + 1,
                        entries,
                    },
                    start + count as u64,
                    count,
                ));
            }
        }
        changes.changed().await.ok()?;
    }
}
struct Pending {
    through: u64,
    entries: usize,
    deadline: tokio::time::Instant,
}
async fn replicate(
    log: &Log,
    i: usize,
    volume: VolumeId,
    changes: &mut watch::Receiver<u64>,
    socket: impl tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    window: usize,
) -> io::Result<()> {
    use tokio::time::{Instant, timeout_at};
    let ((mut reader, mut writer), mut sent, mut pending) = (
        tokio::io::split(socket),
        log.tail.lock().synced[i],
        VecDeque::<Pending>::with_capacity(window),
    );
    loop {
        let response = receive::<Reply>(&mut reader);
        tokio::pin!(response);
        loop {
            let (avail, oldest) = (
                MAX_TAIL - pending.iter().map(|p| p.entries).sum::<usize>(),
                pending.front().map(|p| p.deadline),
            );
            tokio::select! { biased;
            reply = &mut response, if oldest.is_some() => {
                match reply? {
                    Reply::Synced(high) => {
                        let pos = pending.iter().position(|p| p.through == high).ok_or_else(|| invalid("unexpected WAL acknowledgement"))?;
                        pending.drain(..=pos);
                        let mut t = log.tail.lock();
                        t.synced[i] = high;
                        t.rejected[i] = false;
                        drop(t);
                        log.ready.notify_waiters();
                        break;
                    }
                    Reply::Rejected => {
                        log.mark_rejected(i);
                        return Err(invalid("voter rejected WAL append"));
                    }
                    _ => return Err(invalid("unconfirmed WAL append")),
                }
            }
            _ = async { tokio::time::sleep_until(oldest.unwrap()).await }, if oldest.is_some() => { return Err(io::ErrorKind::TimedOut.into()); }
            next = next_append(log, volume, changes, sent, avail), if pending.len() < window && avail > 0 => {
                let Some((req, high, entries)) = next else { return Ok(()); };
                let dl = Instant::now() + RPC_TIMEOUT; let frame = encode(&req)?;
                timeout_at(oldest.unwrap_or(dl), writer.write_all(&frame)).await??;
                pending.push_back(Pending { through: high, entries, deadline: dl }); sent = high; } }
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, duplex};
    impl Group {
        pub(crate) fn test_group(epoch: u64, synced: [u64; 3]) -> Self {
            let (changes, _) = watch::channel(0);
            Self {
                log: Arc::new(Log {
                    scope: "cell".into(),
                    epoch,
                    ready: Notify::new(),
                    tail: Mutex::new(Tail {
                        indexed: 0,
                        committed: 0,
                        entries: VecDeque::new(),
                        synced,
                        rejected: [false; 3],
                        fenced: false,
                    }),
                }),
                changes,
                members: [1, 2, 3],
                publish: tokio::sync::Mutex::new(()),
            }
        }
    }
    #[tokio::test]
    async fn pipeline_bounds_read_ahead_and_validates_cumulative_acknowledgements() {
        let group = Group::test_group(7, [0; 3]);
        let (mut updates, (socket, mut voter), log) =
            (group.changes.subscribe(), duplex(4096), group.log.clone());
        let peer =
            tokio::spawn(async move { replicate(&log, 0, 1, &mut updates, socket, 2).await });
        let stage = |seq| assert!(group.stage(7, seq, Bytes::from_static(b"entry")).unwrap());
        stage(1);
        assert!(matches!(
            receive::<Request>(&mut voter).await.unwrap(),
            Request::Append { first: 1, .. }
        ));
        let ack = encode(&Reply::Synced(1)).unwrap();
        voter.write_all(&ack[..2]).await.unwrap();
        stage(2);
        assert!(matches!(
            receive::<Request>(&mut voter).await.unwrap(),
            Request::Append { first: 2, .. }
        ));
        stage(3);
        assert!(
            timeout(Duration::from_millis(15), voter.read_u8())
                .await
                .is_err()
        );
        assert_eq!(group.log.tail.lock().synced[0], 0);
        voter.write_all(&ack[2..]).await.unwrap();
        assert!(matches!(
            receive::<Request>(&mut voter).await.unwrap(),
            Request::Append { first: 3, .. }
        ));
        voter
            .write_all(&encode(&Reply::Synced(3)).unwrap())
            .await
            .unwrap();
        stage(4);
        assert!(matches!(
            receive::<Request>(&mut voter).await.unwrap(),
            Request::Append { first: 4, .. }
        ));
        voter
            .write_all(&encode(&Reply::Synced(5)).unwrap())
            .await
            .unwrap();
        assert_eq!(
            peer.await.unwrap().unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        assert_eq!(group.log.tail.lock().synced, [3, 0, 0]);
        assert_eq!(group.committed(), 0);
        let ((socket, mut voter), log, mut updates) =
            (duplex(4096), group.log.clone(), group.changes.subscribe());
        let peer =
            tokio::spawn(async move { replicate(&log, 0, 1, &mut updates, socket, 1).await });
        assert!(matches!(
            receive::<Request>(&mut voter).await.unwrap(),
            Request::Append { first: 4, .. }
        ));
        drop(group);
        drop(voter);
        let _ = peer.await.unwrap();
    }

    #[tokio::test]
    async fn bug139_two_voter_rejections_immediately_fence_confirm() {
        let group = Group::test_group(7, [0; 3]);
        assert!(group.stage(7, 1, Bytes::from_static(b"wal1")).unwrap());

        // Single voter rejection must NOT fence (2-of-3 quorum still achievable).
        group.log.mark_rejected(0);
        assert!(!group.log.is_fenced());

        // Second voter rejection makes quorum impossible and must wake confirm() with WriterFenced.
        let confirm = group.confirm(1);
        tokio::pin!(confirm);
        assert!(
            timeout(Duration::from_millis(10), &mut confirm)
                .await
                .is_err()
        );

        group.log.mark_rejected(1);
        assert!(group.log.is_fenced());
        assert!(matches!(
            timeout(Duration::from_millis(100), confirm).await.unwrap(),
            Err(DbError::WriterFenced)
        ));
    }
}
