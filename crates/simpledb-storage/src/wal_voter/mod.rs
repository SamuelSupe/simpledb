mod client;
mod journal;
pub mod multi_ls;
use crate::prelude::*;
pub(crate) use client::Group;
pub use client::{multi_ls_voter_pool_connect_count, multi_ls_voter_pool_lane_count};
pub use multi_ls::{DEFAULT_MULTI_LS_SHARDS, MultiLsLogService, MultiLsOp, MultiLsReply, MultiLsRequest, serve_multi_ls, serve_multi_ls_with_quarantine};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{io, net::SocketAddr, path::Path};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::{net::TcpListener, sync::{Semaphore, mpsc, oneshot}};
use tokio_rustls::TlsAcceptor;
const MAX_FRAME: usize = 24 << 20;
pub(crate) const MAX_TAIL: usize = 1024;
pub(crate) const MAX_TAIL_BYTES: usize = 12 << 20;
type VolumeId = u128;
const STREAM: &[u8] = b"simpledb-wal/2";
const WINDOW: usize = 4;
def_struct! {
    /// M0.3: Monotonic durability & hardware-binding proof returned by a voter on Prepare/Inspect.
    #[derive(Serialize, Deserialize, Debug, Clone, Copy, Default, PartialEq, Eq)]
    pub struct VoterProof {
        pub disk_binding: u128,
        pub prev_promised: u64,
        pub accepted: u64,
        pub indexed: u64,
        pub max_seq: u64,
    }
    /// M0.3: Externally persisted high-water anchor stored in etcd per voter slot to detect rollback.
    #[derive(Serialize, Deserialize, Debug, Clone, Copy, Default, PartialEq, Eq)]
    pub struct VolumeAnchor {
        pub volume_id: VolumeId,
        #[serde(default)] pub disk_binding: u128,
        #[serde(default)] pub min_promised_epoch: u64,
        #[serde(default)] pub min_synced_seq: u64,
        #[serde(default)] pub min_indexed_seq: u64,
    }
}
def_enum! {
    #[derive(Serialize, Deserialize, Debug, Clone)]
    pub enum Request {
        Prepare { scope: String, epoch: u64, previous: u64, after: u64, expected: Option<VolumeId> },
        Append { epoch: u64, volume: VolumeId, indexed: u64, first: u64, entries: Vec<B> },
    }
    #[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
    pub enum Reply { Promised { volume: VolumeId, tail: Vec<(u64, B)>, proof: VoterProof }, Synced(u64), Gap, Rejected }
}
def_fns! {
    async fn read_len(s: &mut (impl AsyncReadExt + Unpin)) -> io::Result<usize> {
        let n = s.read_u32_le().await? as usize; bail_if!(n == 0 || n > MAX_FRAME, inv("invalid WAL frame size")); Ok(n)
    }
}
fn encode<T: Serialize>(msg: &T) -> io::Result<Vec<u8>> {
    let mut f = vec![0; 4]; bincode::serialize_into(&mut f, msg).map_err(inv)?;
    let n = f.len() - 4; bail_if!(n > MAX_FRAME, inv("oversize WAL frame")); f[..4].copy_from_slice(&(n as u32).to_le_bytes()); Ok(f)
}
fn decode_body<T: DeserializeOwned>(data: &[u8]) -> io::Result<T> {
    use bincode::Options;
    bincode::DefaultOptions::new().with_fixint_encoding().with_limit(data.len() as u64).reject_trailing_bytes().deserialize(data).map_err(inv)
}
async fn read_body<T: DeserializeOwned>(s: &mut (impl AsyncReadExt + Unpin), n: usize) -> io::Result<T> { let mut data = vec![0; n]; s.read_exact(&mut data).await?; decode_body(&data) }
async fn read_body_budgeted<T: DeserializeOwned>(
    s: &mut (impl AsyncReadExt + Unpin), n: usize, budget: &Arc<Semaphore>,
) -> io::Result<(T, tokio::sync::OwnedSemaphorePermit)> {
    const CHUNK: usize = 8 << 10;
    const CHUNK_TIMEOUT: Duration = Duration::from_secs(5);
    // R6-S4: Acquire the full frame permit atomically upfront (FIFO-fair) to eliminate
    // hold-and-wait deadlocks across concurrent large frames, while keeping incremental
    // Vec growth inside the read loop so stalling peers do not pre-allocate memory.
    let held = tokio::time::timeout(CHUNK_TIMEOUT, budget.clone().acquire_many_owned(n as u32)).await?.map_err(inv)?;
    let (mut data, mut buf) = (Vec::new(), [0u8; CHUNK]); while data.len() < n {
        let want = (n - data.len()).min(CHUNK); let k = tokio::time::timeout(CHUNK_TIMEOUT, s.read(&mut buf[..want])).await??;
        bail_if!(k == 0, io::Error::new(io::ErrorKind::UnexpectedEof, "truncated WAL frame")); data.extend_from_slice(&buf[..k]);
    }
    Ok((decode_body(&data)?, held))
}
async fn receive<T: DeserializeOwned>(s: &mut (impl AsyncReadExt + Unpin)) -> io::Result<T> { let n = read_len(s).await?; read_body(s, n).await }
def_struct! { struct Frame { request: Request, bytes: tokio::sync::OwnedSemaphorePermit, verified: bool } }
type Job = (u16, Vec<Frame>, oneshot::Sender<Reply>);
impl Request {
    def_fns! {
        fn follows(&self, prev: &Self) -> bool {
            let (Self::Append { epoch, volume, first, entries, .. }, Self::Append { epoch: e, volume: v, first: next, .. }) = (prev, self) else { return false };
            epoch == e && volume == v && first.checked_add(entries.len() as u64) == Some(*next)
        }
        /// Verify WAL entry CRC32 & header metadata on the async network task before
        /// handing off to the single blocking disk-sync thread.
        fn preverify_entries(&self) -> bool {
            let Self::Append { epoch, first, entries, .. } = self else { return true }; for (i, b) in entries.iter().enumerate() {
                if b.len() > crate::wal_archive::MAX_VOTER_ENTRY_BYTES { return false; }
                let Ok(h) = crate::wal::WalSegment::peek_header(b) else { return false; }; if h.writer_epoch != *epoch
                    || h.wal_seq != first.saturating_add(i as u64) || h.is_fence_marker
                { return false; }
            }
            true
        }
    }
}
async fn session(
    stream: impl AsyncReadExt + AsyncWriteExt + Unpin, port: u16, pipe: bool, tx: mpsc::Sender<Job>, budget: Arc<Semaphore>,
) -> io::Result<()> {
    let (mut rd, mut wr) = tokio::io::split(stream); let (send, mut recvd) = mpsc::channel::<Frame>(pick!(pipe => WINDOW ; 1)); let read = async {
        while let Ok(slot) = send.reserve().await {
            let n = tokio::time::timeout(Duration::from_secs(60), read_len(&mut rd)).await??;
            let (request, bytes): (Request, _) = tokio::time::timeout(Duration::from_secs(60), read_body_budgeted(&mut rd, n, &budget)).await??;
            let verified = request.preverify_entries(); slot.send(Frame { request, bytes, verified });
        }
        Ok(())
    }; let respond = async {
        let mut def = None; loop {
            let first = match def.take() { Some(f) => f, None => recvd.recv().await.ok_or_else(|| inv("WAL reader closed"))? };
            let mut batch = vec![first]; while pipe && batch.len() < WINDOW {
                let next = ok_or!(recvd.try_recv() => break); when!(!next.request.follows(&batch.last().unwrap().request) => def = Some(next); break);
                batch.push(next);
            }
            let (reply, rx) = oneshot::channel(); tx.send((port, batch, reply)).await.map_err(|_| inv("WAL writer closed"))?;
            let reply = rx.await.map_err(|_| inv("WAL sync failed"))?; let enc = encode(&reply)?;
            tokio::time::timeout(Duration::from_secs(5), wr.write_all(&enc)).await??;
            bail_if!(matches!(reply, Reply::Gap | Reply::Rejected), inv("WAL request refused"));
        }
    }; tokio::select! { r = read => r, r = respond => r }
}
pub async fn serve(addr: SocketAddr, directory: &Path, tls: TlsAcceptor) -> io::Result<()> {
    let mut journal = journal::Journal::open(directory)?; let listener = TcpListener::bind(addr).await?;
    let (tx, mut rx) = mpsc::channel::<Job>(32); let writer = tokio::task::spawn_blocking(move || -> io::Result<()> {
        while let Some((_, batch, done)) = rx.blocking_recv() {
            let _ = done.send(journal.execute_batch_verified(batch.iter().map(|f| (&f.request, f.verified)))?);
        }
        Ok(())
    }); tokio::select! { r = writer => r?, r = listen(listener, tls, tx) => r }
}
/// Serve one Cell per port, with an independent promise and volume identity for
/// each. The port set is part of the on-disk format, not its presentation order.
pub async fn serve_shared(addrs: &[SocketAddr], directory: &Path, tls: TlsAcceptor) -> io::Result<()> {
    let mut journal = journal::SharedJournal::open_shared(directory, addrs.iter().map(SocketAddr::port))?;
    let listeners = futures::future::try_join_all(addrs.iter().map(TcpListener::bind)).await?; let (tx, mut rx) = mpsc::channel::<Job>(32);
    let stats = Arc::new(parking_lot::Mutex::new(journal::Counters::default())); let totals = stats.clone();
    let writer = tokio::task::spawn_blocking(move || -> io::Result<()> {
        let mut jobs = Vec::with_capacity(32); let bytes = |job: &Job| job.1.iter().map(|f| f.bytes.num_permits()).sum::<usize>();
        while let Some(first) = rx.blocking_recv() {
            let mut size = bytes(&first); jobs.push(first);
            // Bound both request count and bytes, without splitting a session's
            // reply. An idle stream must not delay others.
            while jobs.len() < 32 && size < MAX_FRAME { let Ok(next) = rx.try_recv() else { break }; size += bytes(&next); jobs.push(next); }
            // A failed write invalidates the speculative state of the entire device.
            // Drop every reply and terminate this writer before handling another job.
            journal.execute_group(&mut jobs, &totals)?;
        }
        Ok(())
    }); let serving = futures::future::try_join_all(listeners.into_iter().map(|listener| listen(listener, tls.clone(), tx.clone())));
    drop(tx); tokio::select! {
        r = writer => r?, r = serving => r.map(|_| ()), _ = async {
            let mut timer = tokio::time::interval(Duration::from_secs(1)); loop {
                timer.tick().await; let journal::Counters { syncs, streams, merged } = *stats.lock();
                tracing::info!("shared WAL counters syncs={syncs} streams={streams} merged={merged}");
            }
        } => unreachable!(),
    }
}

async fn listen(listener: TcpListener, tls: TlsAcceptor, tx: mpsc::Sender<Job>) -> io::Result<()> {
    let addr = listener.local_addr()?; let mut cfg = (**tls.config()).clone();
    cfg.alpn_protocols = vec![STREAM.to_vec()]; let tls = TlsAcceptor::from(Arc::new(cfg));
    let (budget, conns) = (Arc::new(Semaphore::new(MAX_FRAME * 2)), Arc::new(Semaphore::new(16))); tracing::info!(%addr, "WAL voter listening");
    loop {
        let (tcp, peer) = match listener.accept().await {
            Ok(conn) => conn, Err(e) => { tracing::warn!("wal voter accept error: {e}"); tokio::time::sleep(ms(50)).await; continue; }
        }; let permit = ok_or!(conns.clone().try_acquire_owned() => continue);
        let (tx, tls, budget) = (tx.clone(), tls.clone(), budget.clone()); tokio::spawn(async move {
            let _p = permit; let res: io::Result<()> = async {
                tcp.set_nodelay(true)?; let s = tokio::time::timeout(Duration::from_secs(5), tls.accept(tcp)).await??;
                let pipe = s.get_ref().1.alpn_protocol() == Some(STREAM); session(s, addr.port(), pipe, tx, budget).await
            }.await; when!(let Err(error) = res => tracing::debug!(%peer, %error, "WAL voter session ended"));
        });
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn queued_appends_share_a_reply_but_a_new_promise_is_a_barrier() {
        let ((mut client, server), (tx, mut jobs), budget) = (tokio::io::duplex(4096), mpsc::channel(4), Arc::new(Semaphore::new(4096)));
        let task = tokio::spawn(session(server, 7271, true, tx, budget.clone()));
        let append = |first| Request::Append { epoch: 1, volume: 9, indexed: 0, first, entries: vec![Bytes::from_static(b"wal")] }; client
            .write_all(&encode(&append(1)).unwrap()).await.unwrap();
        let (port, first, synced) = jobs.recv().await.unwrap(); assert_eq!(port, 7271);
        let promise = Request::Prepare { scope: "cell".into(), epoch: 2, previous: 1, after: 0, expected: Some(9) };
        let mut rem = budget.available_permits(); for req in [append(2), append(3), promise, append(4)] {
            let f = encode(&req).unwrap(); rem -= f.len() - 4; client.write_all(&f).await.unwrap();
        }
        tokio::time::timeout(Duration::from_secs(2), async { while budget.available_permits() != rem { tokio::task::yield_now().await; } }).await
        .unwrap(); assert!(jobs.try_recv().is_err()); drop(first); synced.send(Reply::Synced(1)).unwrap();
        assert_eq!(receive::<Reply>(&mut client).await.unwrap(), Reply::Synced(1)); let (_, batch, synced) = jobs.recv().await.unwrap();
        assert_eq!(batch.len(), 2); synced.send(Reply::Synced(3)).unwrap();
        assert_eq!(receive::<Reply>(&mut client).await.unwrap(), Reply::Synced(3)); let (_, barrier, done) = jobs.recv().await.unwrap();
        assert_eq!(barrier.len(), 1); assert!(matches!(barrier[0].request, Request::Prepare { epoch: 2,.. }));
        drop(done); assert!(task.await.unwrap().is_err());
        assert!(receive::<Reply>(&mut client).await.is_err()); assert!(jobs.recv().await.is_none());
    }
    /// R6-S4: Concurrent large frames exceeding shared semaphore capacity in aggregate must
    /// serialize cleanly via upfront FIFO permit acquisition rather than hold-and-wait deadlocking.
    #[tokio::test]
    async fn r6_s4_concurrent_large_frames_do_not_hold_and_wait_deadlock() {
        let budget = Arc::new(Semaphore::new(48 << 10)); // 48 KiB total budget
        let payload = B::from(vec![0xABu8; 17 << 10]); // 3 * 17 KiB = 51 KiB > 48 KiB
        let frame = encode(&Request::Append { epoch: 1, volume: 1, indexed: 0, first: 1, entries: vec![payload] }).unwrap();
        let n = frame.len() - 4; let body = frame[4..].to_vec(); let mut handles = Vec::new(); for _ in 0..3 {
            let b = budget.clone(); let bytes = body.clone(); handles.push(tokio::spawn(async move {
                let (mut w, mut r) = tokio::io::duplex(64 << 10); let writer = tokio::spawn(async move {
                    // Drip chunks in 4 KiB pieces to force interleaving across concurrent tasks.
                    for ch in bytes.chunks(4 << 10) { w.write_all(ch).await.unwrap(); tokio::task::yield_now().await; }
                }); let (_req, permit) = read_body_budgeted::<Request>(&mut r, n, &b).await.unwrap(); writer.await.unwrap(); drop(permit);
            }));
        }
        tokio::time::timeout(Duration::from_secs(3), async { for h in handles { h.await.unwrap(); } }).await
        .expect("concurrent large frames must not hold-and-wait deadlock"); assert_eq!(budget.available_permits(), 48 << 10);
    }
}
