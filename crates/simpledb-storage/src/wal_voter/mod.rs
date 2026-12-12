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
    use bincode::Options;
    let n = stream.read_u32_le().await? as usize;
    if n == 0 || n > MAX_FRAME {
        return Err(invalid("invalid WAL frame size"));
    }
    let mut data = vec![0; n];
    stream.read_exact(&mut data).await?;
    bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .with_limit(n as u64)
        .reject_trailing_bytes()
        .deserialize(&data)
        .map_err(invalid)
}

type Job = (Request, oneshot::Sender<Reply>);

/// Serve a private voter on an authenticated TLS listener. Its directory is
/// exclusive to this process. A failed write or sync stops the voter before
/// another acknowledgement can be sent.
pub async fn serve(addr: SocketAddr, directory: &Path, tls: TlsAcceptor) -> io::Result<()> {
    let mut journal = journal::Journal::open(directory)?;
    let listener = TcpListener::bind(addr).await?;
    let (tx, mut rx) = mpsc::channel::<Job>(32);
    let mut writer = tokio::task::spawn_blocking(move || -> io::Result<()> {
        while let Some((request, done)) = rx.blocking_recv() {
            let reply = journal.execute(request)?;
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
        let (tx, tls) = (tx.clone(), tls.clone());
        tokio::spawn(async move {
            let _permit = permit;
            let session: io::Result<()> = async {
                tcp.set_nodelay(true)?;
                let mut stream =
                    tokio::time::timeout(Duration::from_secs(5), tls.accept(tcp)).await??;
                loop {
                    let msg = tokio::time::timeout(Duration::from_secs(60), receive(&mut stream))
                        .await??;
                    let (reply, rx) = oneshot::channel();
                    tx.send((msg, reply))
                        .await
                        .map_err(|_| invalid("WAL writer closed"))?;
                    let frame = encode(&rx.await.map_err(|_| invalid("WAL sync failed"))?)?;
                    tokio::time::timeout(Duration::from_secs(5), stream.write_all(&frame))
                        .await??;
                }
            }
            .await;
            if let Err(error) = session {
                tracing::debug!(%peer, %error, "WAL voter session ended");
            }
        });
    }
}
