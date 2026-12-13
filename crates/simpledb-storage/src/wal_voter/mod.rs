//! A dedicated voter owns one durable log, scoped to a single etcd cluster
//! and cell. Election and allocation of writer epochs remain with etcd.
//! Only a quorum of durable promises may precede recovery and a new writer.
mod client;
mod journal;
use bytes::Bytes;
pub(crate) use client::Group;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{io, net::SocketAddr, path::Path, sync::Arc, time::Duration};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::{Semaphore, mpsc, oneshot};
use tokio_rustls::TlsAcceptor;

const MAX_FRAME: usize = 24 << 20;
pub(crate) const MAX_TAIL: usize = 256;
type VolumeId = u128;

#[derive(Serialize, Deserialize, Debug)]
enum Request {
    Prepare {
        scope: String,
        epoch: u64,
        previous: u64,
        after: u64,
        expected: Option<VolumeId>,
    },
    Append {
        epoch: u64,
        volume: VolumeId,
        indexed: u64,
        first: u64,
        entries: Vec<Bytes>,
    },
}

#[derive(Serialize, Deserialize, Debug, PartialEq)]
enum Reply {
    Promised {
        volume: VolumeId,
        tail: Vec<(u64, Bytes)>,
    },
    Synced(u64),
    Gap,
    Rejected,
}

fn invalid(e: impl std::fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, e.to_string())
}

fn encode<T: Serialize>(msg: &T) -> io::Result<Vec<u8>> {
    let mut frame = vec![0; 4];
    bincode::serialize_into(&mut frame, msg).map_err(invalid)?;
    let n = frame.len() - 4;
    if n > MAX_FRAME {
        return Err(invalid("oversize WAL frame"));
    }
    frame[..4].copy_from_slice(&(n as u32).to_le_bytes());
    Ok(frame)
}

async fn receive<T: DeserializeOwned>(stream: &mut (impl AsyncReadExt + Unpin)) -> io::Result<T> {
    let n = frame_len(stream).await?;
    decode_frame(stream, n).await
}

async fn frame_len(stream: &mut (impl AsyncReadExt + Unpin)) -> io::Result<usize> {
    let n = stream.read_u32_le().await? as usize;
    if n == 0 || n > MAX_FRAME {
        return Err(invalid("invalid WAL frame size"));
    }
    Ok(n)
}

async fn decode_frame<T: DeserializeOwned>(
    stream: &mut (impl AsyncReadExt + Unpin),
    n: usize,
) -> io::Result<T> {
    use bincode::Options;
    let mut data = vec![0; n];
    stream.read_exact(&mut data).await?;
    bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .with_limit(n as u64)
        .reject_trailing_bytes()
        .deserialize(&data)
        .map_err(invalid)
}

// ALPN selects the four-frame, cumulative-ack protocol. Without it, keep
// exactly one request per reply, even during a rolling upgrade.
const STREAM: &[u8] = b"simpledb-wal/2";
const WINDOW: usize = 4;

struct Frame {
    request: Request,
    _bytes: tokio::sync::OwnedSemaphorePermit,
}

type Job = (Vec<Frame>, oneshot::Sender<Reply>);

impl Request {
    fn follows(&self, prev: &Self) -> bool {
        match (prev, self) {
            (
                Self::Append {
                    epoch,
                    volume,
                    first,
                    entries,
                    ..
                },
                Self::Append {
                    epoch: e,
                    volume: v,
                    first: next,
                    ..
                },
            ) => {
                epoch == e && volume == v && first.checked_add(entries.len() as u64) == Some(*next)
            }
            _ => false,
        }
    }
}

async fn session(
    stream: impl AsyncReadExt + AsyncWriteExt + Unpin,
    pipeline: bool,
    tx: mpsc::Sender<Job>,
    budget: Arc<Semaphore>,
) -> io::Result<()> {
    let (mut reader, mut writer) = tokio::io::split(stream);
    let (send, mut received) = mpsc::channel::<Frame>(if pipeline { WINDOW } else { 1 });
    let read = async {
        while let Ok(slot) = send.reserve().await {
            let next = async {
                let n = frame_len(&mut reader).await?;
                let bytes = budget
                    .clone()
                    .acquire_many_owned(n as u32)
                    .await
                    .map_err(invalid)?;
                let request = decode_frame(&mut reader, n).await?;
                Ok::<_, io::Error>(Frame {
                    request,
                    _bytes: bytes,
                })
            };
            let frame = tokio::time::timeout(Duration::from_secs(60), next).await??;
            slot.send(frame);
        }
        Ok(())
    };
    let respond = async {
        let mut deferred = None;
        loop {
            let first = match deferred.take() {
                Some(frame) => frame,
                None => received
                    .recv()
                    .await
                    .ok_or_else(|| invalid("WAL reader closed"))?,
            };
            // Never delay a lone write. Drain only what arrived during the
            // previous sync, and keep promises and discontinuities separate.
            let mut batch = vec![first];
            while pipeline && batch.len() < WINDOW {
                let Ok(next) = received.try_recv() else {
                    break;
                };
                if !next.request.follows(&batch.last().unwrap().request) {
                    deferred = Some(next);
                    break;
                }
                batch.push(next);
            }
            let (reply, rx) = oneshot::channel();
            tx.send((batch, reply))
                .await
                .map_err(|_| invalid("WAL writer closed"))?;
            let reply = rx.await.map_err(|_| invalid("WAL sync failed"))?;
            tokio::time::timeout(Duration::from_secs(5), writer.write_all(&encode(&reply)?))
                .await??;
            if matches!(reply, Reply::Gap | Reply::Rejected) {
                return Err(invalid("WAL request refused"));
            }
        }
    };
    tokio::select! { result = read => result, result = respond => result }
}

/// Serve a private voter on an authenticated TLS listener. Its directory is
/// exclusive to this process. A failed write or sync stops the voter before
/// another acknowledgement can be sent.
pub async fn serve(addr: SocketAddr, directory: &Path, tls: TlsAcceptor) -> io::Result<()> {
    let mut journal = journal::Journal::open(directory)?;
    let mut cfg = (**tls.config()).clone();
    cfg.alpn_protocols = vec![STREAM.to_vec()];
    let tls = TlsAcceptor::from(Arc::new(cfg));
    let budget = Arc::new(Semaphore::new(MAX_FRAME * 2));
    let listener = TcpListener::bind(addr).await?;
    let (tx, mut rx) = mpsc::channel::<Job>(32);
    let mut writer = tokio::task::spawn_blocking(move || -> io::Result<()> {
        while let Some((batch, done)) = rx.blocking_recv() {
            let reply = journal.execute_batch(batch.iter().map(|f| &f.request))?;
            let _ = done.send(reply);
        }
        Ok(())
    });
    let connections = Arc::new(Semaphore::new(16));
    tracing::info!(%addr, "WAL voter listening");
    loop {
        let incoming = tokio::select! {
            result = &mut writer => return result?,
            incoming = listener.accept() => incoming,
        };
        let (tcp, peer) = incoming?;
        let Ok(permit) = connections.clone().try_acquire_owned() else {
            continue;
        };
        let (tx, tls, budget) = (tx.clone(), tls.clone(), budget.clone());
        tokio::spawn(async move {
            let _permit = permit;
            let session: io::Result<()> = async {
                tcp.set_nodelay(true)?;
                let stream =
                    tokio::time::timeout(Duration::from_secs(5), tls.accept(tcp)).await??;
                let pipeline = stream.get_ref().1.alpn_protocol() == Some(STREAM);
                session(stream, pipeline, tx, budget).await
            }
            .await;
            if let Err(error) = session {
                tracing::debug!(%peer, %error, "WAL voter session ended");
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn queued_appends_share_a_reply_but_a_new_promise_is_a_barrier() {
        let (mut client, server) = tokio::io::duplex(4096);
        let (tx, mut jobs) = mpsc::channel(4);
        let budget = Arc::new(Semaphore::new(4096));
        let task = tokio::spawn(session(server, true, tx, budget.clone()));
        let append = |first| Request::Append {
            epoch: 1,
            volume: 9,
            indexed: 0,
            first,
            entries: vec![Bytes::from_static(b"wal")],
        };
        client
            .write_all(&encode(&append(1)).unwrap())
            .await
            .unwrap();
        let (first, synced) = jobs.recv().await.unwrap();
        let promise = Request::Prepare {
            scope: "cell".into(),
            epoch: 2,
            previous: 1,
            after: 0,
            expected: Some(9),
        };
        let mut remaining = budget.available_permits();
        for req in [append(2), append(3), promise, append(4)] {
            let frame = encode(&req).unwrap();
            remaining -= frame.len() - 4;
            client.write_all(&frame).await.unwrap();
        }
        // Hold the disk reply until all four later frames are in the voter.
        tokio::time::timeout(Duration::from_secs(2), async {
            while budget.available_permits() != remaining {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(jobs.try_recv().is_err());
        drop(first);
        synced.send(Reply::Synced(1)).unwrap();
        assert_eq!(
            receive::<Reply>(&mut client).await.unwrap(),
            Reply::Synced(1)
        );
        let (batch, synced) = jobs.recv().await.unwrap();
        assert_eq!(batch.len(), 2);
        synced.send(Reply::Synced(3)).unwrap();
        assert_eq!(
            receive::<Reply>(&mut client).await.unwrap(),
            Reply::Synced(3)
        );
        let (barrier, done) = jobs.recv().await.unwrap();
        assert_eq!(barrier.len(), 1);
        assert!(matches!(
            barrier[0].request,
            Request::Prepare { epoch: 2, .. }
        ));
        drop(done);
        assert!(task.await.unwrap().is_err());
        assert!(receive::<Reply>(&mut client).await.is_err());
        assert!(jobs.recv().await.is_none());
    }
}
