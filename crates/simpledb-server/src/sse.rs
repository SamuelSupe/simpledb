use std::convert::Infallible; use std::sync::Arc; use std::time::Duration; use axum::response::sse::{Event, KeepAlive, Sse};
use base64::Engine as _; use bytes::Bytes; use futures::StreamExt; use serde::{Deserialize, Serialize};
use simpledb_common::config::StorageConfig; use simpledb_common::{Epoch, Lsn};
use simpledb_storage::{LeaseRecord, PrimaryStorage, ReplicaStorage, build_lease_backend};
use tokio::sync::watch; use tokio_stream::wrappers::BroadcastStream;
#[derive(Debug, Clone, Serialize, Deserialize)] pub struct SseReplPayload {
    pub wal_seq: u64, pub commit_lsn: Lsn, pub manifest_id: u64, pub writer_epoch: Epoch,
    #[serde(skip_serializing_if = "Option::is_none")] pub wal_b64: Option<String>, }
pub fn replication_sse_stream(primary: Arc<PrimaryStorage>, mut shutdown_rx: watch::Receiver<bool>) -> Sse<impl futures::Stream<Item = Result<Event, Infallible>>> {
    let base = BroadcastStream::new(primary.subscribe_replication()).filter_map(|item| async move { let ev = item.ok()?;
        let wal_b64 = ev.inline_wal_bytes.as_ref().map(|b| base64::engine::general_purpose::STANDARD.encode(b));
        Some(Ok(Event::default().event("wal").data(serde_json::to_string(&SseReplPayload { wal_seq: ev.wal_seq, commit_lsn: ev.commit_lsn, manifest_id: ev.manifest_id, writer_epoch: ev.writer_epoch, wal_b64 }).ok()?)))
        });
    Sse::new(base.take_until(async move { while !*shutdown_rx.borrow() { if shutdown_rx.changed().await.is_err() { break; } } })).keep_alive(KeepAlive::new().interval(Duration::from_secs(10)))
    }
const MAX_SSE_BUF_BYTES: usize = 64 * 1024 * 1024;
fn next_sse_frame(buf: &mut String) -> Option<String> {
    let (pos, sep_len) = match (buf.find("\n\n"), buf.find("\r\n\r\n")) {
        (Some(a), Some(b)) if b < a => (b, 4),
        (Some(a), _) => (a, 2),
        (None, Some(b)) => (b, 4),
        (None, None) => return None,
    };
    let block = buf[..pos].to_string();
    buf.drain(..pos + sep_len);
    Some(block)
}
async fn shutdown_signaled(rx: &mut watch::Receiver<bool>) -> bool { rx.changed().await.is_err() || *rx.borrow() }
pub fn spawn_hybrid_follower(primary_url: String, replica: Arc<ReplicaStorage>, client: reqwest::Client, admin_token: Option<String>, mut shutdown_rx: watch::Receiver<bool>) {
    tokio::spawn(async move { let (events_url, mut backoff_ms) = (format!("{}/internal/events", primary_url.trim_end_matches('/')), 100u64);
        loop { if *shutdown_rx.borrow() { break; } let mut rb = client.get(&events_url);
            if let Some(ref tok) = admin_token { rb = rb.header("authorization", format!("Bearer {tok}")); }
            match tokio::select! { stop = shutdown_signaled(&mut shutdown_rx) => if stop { break } else { continue }, r = rb.send() => r } {
            Ok(resp) if resp.status().is_success() => { backoff_ms = 100; let _ = replica.sync_once().await;
            let (mut stream, mut buf) = (resp.bytes_stream(), String::new()); loop {
            let Some(Ok(bytes)) = (tokio::select! { stop = shutdown_signaled(&mut shutdown_rx) => if stop { return } else { continue }, c = stream.next() => c }) else { break; };
            buf.push_str(&String::from_utf8_lossy(&bytes));
            if buf.len() > MAX_SSE_BUF_BYTES { tracing::warn!("SSE follower frame buffer exceeded limit — reconnecting"); break; }
            while let Some(block) = next_sse_frame(&mut buf) {
            process_sse_block(&client, &primary_url, admin_token.as_deref(), &replica, &block).await; } } } _ => {
            tokio::select! { stop = shutdown_signaled(&mut shutdown_rx) => if stop { break }, _ = tokio::time::sleep(Duration::from_millis(backoff_ms)) => {} }
            backoff_ms = (backoff_ms * 2).min(2_000); } } } }); }
fn select_ha_sse_target(lease: Option<&LeaseRecord>, fallback: Option<&str>, self_norm: &str) -> Option<String> {
    if let Some(l) = lease {
        let norm = l.advertise_url.trim_end_matches('/');
        if !norm.is_empty() && norm != self_norm { return Some(norm.to_string()); }
        return None;
    }
    fallback.map(|u| u.trim_end_matches('/')).filter(|u| !u.is_empty() && *u != self_norm).map(str::to_string)
}
pub fn spawn_ha_hybrid_follower(
    initial_primary_url: Option<String>,
    self_advertise_url: String,
    storage_cfg: StorageConfig,
    replica: Arc<ReplicaStorage>,
    client: reqwest::Client,
    admin_token: Option<String>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    tokio::spawn(async move {
        let self_norm = self_advertise_url.trim_end_matches('/').to_string();
        let mut lease_rx = loop {
            if *shutdown_rx.borrow() { return; }
            if let Ok(coord) = build_lease_backend(&storage_cfg.coordinator, Some(&storage_cfg.object_store)).await
                && let Ok(rx) = coord.watch_published_lease(shutdown_rx.clone()).await
            {
                break rx;
            }
            tokio::select! {
                stop = shutdown_signaled(&mut shutdown_rx) => if stop { return; },
                _ = tokio::time::sleep(Duration::from_millis(500)) => {}
            }
        };
        let mut backoff_ms = 100u64;
        loop {
            if *shutdown_rx.borrow() { break; }
            let target = select_ha_sse_target(lease_rx.borrow().as_ref(), initial_primary_url.as_deref(), &self_norm);
            let Some(primary_url) = target else {
                backoff_ms = 100;
                tokio::select! {
                    stop = shutdown_signaled(&mut shutdown_rx) => if stop { break; },
                    res = lease_rx.changed() => if res.is_err() { break; },
                }
                continue;
            };
            let events_url = format!("{primary_url}/internal/events");
            let mut rb = client.get(&events_url);
            if let Some(ref tok) = admin_token { rb = rb.header("authorization", format!("Bearer {tok}")); }
            let resp_res = tokio::select! {
                stop = shutdown_signaled(&mut shutdown_rx) => if stop { break; } else { continue; },
                res = lease_rx.changed() => { if res.is_err() { break; } backoff_ms = 100; continue; },
                r = rb.send() => r,
            };
            match resp_res {
                Ok(resp) if resp.status().is_success() => {
                    backoff_ms = 100;
                    let _ = replica.sync_once().await;
                    let (mut stream, mut buf) = (resp.bytes_stream(), String::new());
                    loop {
                        let next_chunk = tokio::select! {
                            stop = shutdown_signaled(&mut shutdown_rx) => if stop { return; } else { continue; },
                            res = lease_rx.changed() => {
                                if res.is_err() { return; }
                                if select_ha_sse_target(lease_rx.borrow().as_ref(), initial_primary_url.as_deref(), &self_norm).as_deref() != Some(primary_url.as_str()) {
                                    break;
                                }
                                continue;
                            },
                            c = stream.next() => c,
                        };
                        let Some(Ok(bytes)) = next_chunk else { break; };
                        buf.push_str(&String::from_utf8_lossy(&bytes));
                        if buf.len() > MAX_SSE_BUF_BYTES { tracing::warn!("HA SSE follower frame buffer exceeded limit — reconnecting"); break; }
                        while let Some(block) = next_sse_frame(&mut buf) {
                            process_sse_block(&client, &primary_url, admin_token.as_deref(), &replica, &block).await;
                        }
                    }
                }
                _ => {
                    tokio::select! {
                        stop = shutdown_signaled(&mut shutdown_rx) => if stop { break; },
                        res = lease_rx.changed() => { if res.is_err() { break; } backoff_ms = 100; continue; },
                        _ = tokio::time::sleep(Duration::from_millis(backoff_ms)) => {}
                    }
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
        if replica.apply_pushed_wal(Bytes::from(raw)).await.is_ok() { return; } } else if payload.wal_seq > 0 {
        let mut rb = client.get(format!("{}/internal/wal/{}", primary_url.trim_end_matches('/'), payload.wal_seq)).timeout(Duration::from_secs(5));
        if let Some(tok) = admin_token { rb = rb.header("authorization", format!("Bearer {tok}")); }
        if let Ok(resp) = rb.send().await && resp.status().is_success() && let Ok(bytes) = resp.bytes().await && replica.apply_pushed_wal(bytes).await.is_ok() { return; }
        } let _ = replica.sync_once().await; }
