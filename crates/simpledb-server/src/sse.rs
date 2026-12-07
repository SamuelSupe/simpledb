use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use axum::response::sse::{Event, KeepAlive, Sse};
use base64::Engine as _;
use bytes::Bytes;
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use simpledb_common::{Epoch, Lsn};
use simpledb_storage::{PrimaryStorage, ReplicaStorage};
use tokio::sync::watch;
use tokio_stream::wrappers::BroadcastStream;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SseReplPayload {
    pub wal_seq: u64, pub commit_lsn: Lsn, pub manifest_id: u64, pub writer_epoch: Epoch,
    #[serde(skip_serializing_if = "Option::is_none")] pub wal_b64: Option<String>,
}

pub fn replication_sse_stream(primary: Arc<PrimaryStorage>, mut shutdown_rx: watch::Receiver<bool>) -> Sse<impl futures::Stream<Item = Result<Event, Infallible>>> {
    let base = BroadcastStream::new(primary.subscribe_replication()).filter_map(|item| async move {
        let ev = item.ok()?;
        let wal_b64 = ev.inline_wal_bytes.as_ref().map(|b| base64::engine::general_purpose::STANDARD.encode(b));
        let json = serde_json::to_string(&SseReplPayload { wal_seq: ev.wal_seq, commit_lsn: ev.commit_lsn, manifest_id: ev.manifest_id, writer_epoch: ev.writer_epoch, wal_b64 }).ok()?;
        Some(Ok(Event::default().event("wal").data(json)))
    });
    let stream = base.take_until(async move { while !*shutdown_rx.borrow() { if shutdown_rx.changed().await.is_err() { break; } } });
    Sse::new(stream).keep_alive(KeepAlive::new().interval(Duration::from_secs(10)))
}

async fn shutdown_signaled(rx: &mut watch::Receiver<bool>) -> bool { rx.changed().await.is_err() || *rx.borrow() }

pub fn spawn_hybrid_follower(primary_url: String, replica: Arc<ReplicaStorage>, client: reqwest::Client, admin_token: Option<String>, mut shutdown_rx: watch::Receiver<bool>) {
    tokio::spawn(async move {
        let (events_url, mut backoff_ms) = (format!("{}/internal/events", primary_url.trim_end_matches('/')), 100u64);
        loop {
            if *shutdown_rx.borrow() { break; }
            let mut rb = client.get(&events_url);
            if let Some(ref tok) = admin_token { rb = rb.header("authorization", format!("Bearer {tok}")); }
            let send_res = tokio::select! { stop = shutdown_signaled(&mut shutdown_rx) => if stop { break } else { continue }, r = rb.send() => r };
            match send_res {
                Ok(resp) if resp.status().is_success() => {
                    backoff_ms = 100;
                    let _ = replica.sync_once().await;
                    let (mut stream, mut buf) = (resp.bytes_stream(), String::new());
                    loop {
                        let chunk = tokio::select! { stop = shutdown_signaled(&mut shutdown_rx) => if stop { return } else { continue }, c = stream.next() => c };
                        let Some(Ok(bytes)) = chunk else { break; };
                        buf.push_str(&String::from_utf8_lossy(&bytes));
                        while let Some(pos) = buf.find("\n\n") {
                            let block = buf[..pos].to_string();
                            buf.drain(..pos + 2);
                            process_sse_block(&client, &primary_url, admin_token.as_deref(), &replica, &block).await;
                        }
                    }
                }
                _ => {
                    tokio::select! { stop = shutdown_signaled(&mut shutdown_rx) => if stop { break }, _ = tokio::time::sleep(Duration::from_millis(backoff_ms)) => {} }
                    backoff_ms = (backoff_ms * 2).min(2_000);
                }
            }
        }
    });
}

async fn process_sse_block(client: &reqwest::Client, primary_url: &str, admin_token: Option<&str>, replica: &Arc<ReplicaStorage>, block: &str) {
    let joined: String = block.lines().filter_map(|l| l.strip_prefix("data:").map(str::trim)).collect::<Vec<_>>().join("\n");
    let Ok(payload) = serde_json::from_str::<SseReplPayload>(&joined) else { return; };
    if let Some(b64) = payload.wal_b64 && let Ok(raw) = base64::engine::general_purpose::STANDARD.decode(b64) {
        if replica.apply_pushed_wal(Bytes::from(raw)).await.is_ok() { return; }
    } else if payload.wal_seq > 0 {
        let mut rb = client.get(format!("{}/internal/wal/{}", primary_url.trim_end_matches('/'), payload.wal_seq)).timeout(Duration::from_secs(5));
        if let Some(tok) = admin_token { rb = rb.header("authorization", format!("Bearer {tok}")); }
        if let Ok(resp) = rb.send().await && resp.status().is_success() && let Ok(bytes) = resp.bytes().await && replica.apply_pushed_wal(bytes).await.is_ok() { return; }
    }
    let _ = replica.sync_once().await;
}
