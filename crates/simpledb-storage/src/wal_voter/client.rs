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

fn storage(error: impl std::fmt::Display) -> DbError {
    DbError::Storage(format!("WAL voter: {error}"))
}

fn tls(cfg: &WalVoters) -> DbResult<TlsConnector> {
    let (Some(ca), Some((cert, key))) = cfg.tls.load_pem_parts()? else {
        return Err(storage(
            "mutual TLS requires CA, client certificate and key",
        ));
    };
    let mut roots = RootCertStore::empty();
    for cert in CertificateDer::pem_slice_iter(&ca) {
        roots.add(cert.map_err(storage)?).map_err(storage)?;
    }
    if roots.is_empty() {
        return Err(storage("empty CA"));
    }
    let certs = CertificateDer::pem_slice_iter(&cert)
        .collect::<Result<_, _>>()
        .map_err(storage)?;
    let key = PrivateKeyDer::from_pem_slice(&key).map_err(storage)?;
    let tls = ClientConfig::builder_with_provider(Arc::new(
        tokio_rustls::rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(storage)?
    .with_root_certificates(roots)
    .with_client_auth_cert(certs, key)
    .map_err(storage)?;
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
        // A timed out call drops the socket, including any unread response.
        let mut socket = match self.socket.take() {
            Some(s) => s,
            None => {
                let tcp = TcpStream::connect(&self.address).await?;
                tcp.set_nodelay(true)?;
                self.tls.connect(self.name.clone(), tcp).await?
            }
        };
        socket.write_all(&encode(&req)?).await?;
        let result = receive(&mut socket).await?;
        self.socket = Some(socket);
        Ok(result)
    }
}

struct Tail {
    indexed: u64,
    committed: u64,
    entries: VecDeque<Bytes>,
    synced: [u64; 3],
}

struct Log {
    scope: String,
    epoch: u64,
    tail: Mutex<Tail>,
    ready: Notify,
}

pub(crate) struct Group {
    log: Arc<Log>,
    changes: watch::Sender<u64>,
    pub(crate) publish: tokio::sync::Mutex<()>,
    pub(crate) members: [VolumeId; 3],
}

impl Group {
    /// The old activated epoch is stable in etcd until every recovered entry
    /// is indexed. A majority of durable promises intersects every earlier
    /// quorum. Each of its suffixes must be part of the same immutable chain.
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
            .map(|address| Peer::new(address, tls.clone()))
            .collect::<Result<Vec<_>, _>>()?;
        let probes = peers.into_iter().enumerate().map(|(i, mut peer)| {
            let req = Request::Prepare {
                scope: scope.clone(),
                epoch,
                previous,
                after: indexed,
                expected: pinned.map(|ids| ids[i]),
            };
            async move {
                let result = timeout(Duration::from_millis(950), peer.rpc(req)).await;
                (i, peer, result)
            }
        });
        let mut probes = stream::iter(probes).buffer_unordered(3);
        let mut members = pinned.unwrap_or_default();
        let mut prepared = Vec::new();
        let mut selected = BTreeMap::new();
        let mut needed = if pinned.is_none() { 3 } else { 2 };
        while let Some((i, peer, response)) = probes.next().await {
            match response {
                Ok(Ok(Reply::Promised { volume, tail }))
                    if volume != 0 && pinned.is_none_or(|ids| ids[i] == volume) =>
                {
                    members[i] = volume;
                    for (seq, bytes) in tail {
                        if let Some(existing) = selected.insert(seq, bytes.clone())
                            && existing != bytes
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
            let segment = crate::wal::WalSegment::decode(&data)?;
            if seq != indexed + 1 + recovered.len() as u64
                || segment.wal_seq != seq
                || segment.writer_epoch != previous
                || segment.is_fence_marker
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
            }),
        });
        let (changes, _) = watch::channel(indexed);
        for (i, volume) in members.into_iter().enumerate() {
            let peer = if let Some(pos) = prepared.iter().position(|(idx, _)| *idx == i) {
                prepared.swap_remove(pos).1
            } else {
                Peer::new(&cfg.endpoints[i], tls.clone())?
            };
            tokio::spawn(follow(log.clone(), i, volume, peer, changes.subscribe()));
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

    // Stage in sequence order, including speculative successors. Nothing
    // becomes visible to readers or the indexer until confirm advances.
    pub(crate) fn stage(&self, epoch: u64, seq: u64, bytes: Bytes) -> DbResult<bool> {
        if epoch != self.epoch() {
            return Err(DbError::WriterFenced);
        }
        let mut t = self.log.tail.lock();
        if seq <= t.indexed {
            return Err(DbError::WriterFenced);
        }
        let offset = (seq - t.indexed - 1) as usize;
        if let Some(b) = t.entries.get(offset) {
            return if b == &bytes {
                Ok(true)
            } else {
                Err(DbError::WriterFenced)
            };
        }
        if offset != t.entries.len() || offset >= MAX_TAIL {
            return Ok(false);
        }
        t.entries.push_back(bytes);
        drop(t);
        self.changes.send_replace(seq);
        Ok(true)
    }

    pub(crate) async fn confirm(&self, seq: u64) -> DbResult<()> {
        loop {
            let changed = self.log.ready.notified();
            {
                let mut t = self.log.tail.lock();
                if seq != t.committed + 1 {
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

    // Moving beyond the queue is legal only for an already indexed recovery
    // suffix, synchronous marker or oversized segment, after a drain.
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

// One ordered stream per voter. A slow disk does not hold up a healthy
// majority. The watch channel only carries a high water mark. A reconnect
// replays the bounded, unindexed prefix as one sync, never a sparse suffix.
async fn follow(
    log: Arc<Log>,
    i: usize,
    volume: VolumeId,
    mut peer: Peer,
    mut changes: watch::Receiver<u64>,
) {
    let mut ready = peer.socket.is_some();
    while changes.changed().await.is_ok() {
        loop {
            if changes.has_changed().is_err() {
                return;
            }
            let high = *changes.borrow_and_update();
            let (indexed, first, entries) = {
                let t = log.tail.lock();
                let start = t.indexed.max(t.synced[i]);
                if start >= high {
                    break;
                }
                (
                    t.indexed,
                    start + 1,
                    t.entries
                        .iter()
                        .skip((start - t.indexed) as usize)
                        .take((high - start) as usize)
                        .cloned()
                        .collect(),
                )
            };
            let exchange = async {
                if !ready {
                    let request = Request::Prepare {
                        scope: log.scope.clone(),
                        epoch: log.epoch,
                        previous: 0,
                        after: 0,
                        expected: Some(volume),
                    };
                    if !matches!(peer.rpc(request).await?,Reply::Promised{volume:v,..} if v==volume)
                    {
                        return Err(invalid("voter refused the current writer epoch or volume"));
                    }
                }
                let req = Request::Append {
                    epoch: log.epoch,
                    volume,
                    indexed,
                    first,
                    entries,
                };
                match peer.rpc(req).await? {
                    Reply::Synced(s) if s == high => Ok(()),
                    _ => Err(invalid("unconfirmed WAL append")),
                }
            };
            match timeout(Duration::from_millis(700), exchange).await {
                Ok(Ok(())) => {
                    ready = true;
                    log.tail.lock().synced[i] = high;
                    log.ready.notify_waiters();
                }
                result => {
                    tracing::warn!(member=i, result=?result, "WAL voter unavailable");
                    peer.socket = None;
                    ready = false;
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        }
    }
}
