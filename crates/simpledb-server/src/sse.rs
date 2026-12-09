use std::convert::Infallible;
use std::sync::Arc;
use std::time::{Duration, Instant};
use axum::response::sse::{Event, KeepAlive, Sse};
use base64::Engine as _;
use bytes::Bytes;
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use simpledb_common::config::StorageConfig;
use simpledb_common::{Epoch, Lsn};
use simpledb_storage::{LeaseRecord, PrimaryStorage, ReplicaStorage, StorageEngine, build_lease_backend};
use tokio::sync::watch;
use tokio_stream::wrappers::BroadcastStream;
use tokio_stream::wrappers::errors::BroadcastStreamRecvError;

const MAX_SSE_BUF_BYTES: usize = 64 * 1024 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SseReplPayload {
    pub wal_seq: u64,
    pub commit_lsn: Lsn,
    pub manifest_id: u64,
    pub writer_epoch: Epoch,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub wal_b64: Option<String>,
}

pub fn replication_sse_stream(primary: Arc<PrimaryStorage>, mut shutdown_rx: watch::Receiver<bool>) -> Sse<impl futures::Stream<Item = Result<Event, Infallible>>> {
    let p_ref = primary.clone();
    let base = BroadcastStream::new(primary.subscribe_replication()).filter_map(move |item| {
        let p = p_ref.clone();
        async move {
            let payload = match item {
                Ok(ev) => {
                    let wal_b64 = ev.inline_wal_bytes.as_ref().map(|b| base64::engine::general_purpose::STANDARD.encode(b));
                    SseReplPayload { wal_seq: ev.wal_seq, commit_lsn: ev.commit_lsn, manifest_id: ev.manifest_id, writer_epoch: ev.writer_epoch, wal_b64 }
                }
                Err(BroadcastStreamRecvError::Lagged(_)) => SseReplPayload {
                    wal_seq: 0, commit_lsn: p.visible_lsn(), manifest_id: 0, writer_epoch: p.writer_epoch(), wal_b64: None,
                },
            };
            Some(Ok(Event::default().event("wal").data(serde_json::to_string(&payload).ok()?)))
        }
    });
    Sse::new(base.take_until(async move {
        while !*shutdown_rx.borrow() { if shutdown_rx.changed().await.is_err() { break; } }
    })).keep_alive(KeepAlive::new().interval(Duration::from_secs(10)))
}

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

async fn run_sse_follower_loop(
    mut target_rx: watch::Receiver<Option<String>>,
    replica: Arc<ReplicaStorage>,
    client: reqwest::Client,
    admin_token: Option<String>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let mut backoff_ms = 100u64;
    loop {
        if *shutdown_rx.borrow() { break; }
        let Some(primary_url) = target_rx.borrow().clone() else {
            backoff_ms = 100;
            tokio::select! {
                stop = shutdown_signaled(&mut shutdown_rx) => if stop { break; },
                res = target_rx.changed() => if res.is_err() { break; },
            }
            continue;
        };
        let mut rb = client.get(format!("{primary_url}/internal/events"));
        if let Some(ref tok) = admin_token { rb = rb.header("authorization", format!("Bearer {tok}")); }
        let resp_res = tokio::select! {
            stop = shutdown_signaled(&mut shutdown_rx) => if stop { break; } else { continue; },
            res = target_rx.changed() => {
                if res.is_err() { break; }
                if target_rx.borrow().as_deref() != Some(primary_url.as_str()) { backoff_ms = 100; }
                continue;
            },
            r = tokio::time::timeout(Duration::from_secs(10), rb.send()) => r,
        };
        let mut need_backoff = true;
        if let Ok(Ok(resp)) = resp_res && resp.status().is_success() {
            let conn_start = Instant::now();
            let mut saw_frame = false;
            let _ = replica.sync_once().await;
            let (mut stream, mut buf) = (resp.bytes_stream(), String::new());
            loop {
                let next_chunk = tokio::select! {
                    stop = shutdown_signaled(&mut shutdown_rx) => if stop { return; } else { continue; },
                    res = target_rx.changed() => {
                        if res.is_err() { return; }
                        if target_rx.borrow().as_deref() != Some(primary_url.as_str()) { need_backoff = false; backoff_ms = 100; break; }
                        continue;
                    },
                    c = tokio::time::timeout(Duration::from_secs(30), stream.next()) => c,
                };
                let Ok(Some(Ok(bytes))) = next_chunk else { break; };
                if !bytes.is_empty() { saw_frame = true; }
                buf.push_str(&String::from_utf8_lossy(&bytes));
                if buf.len() > MAX_SSE_BUF_BYTES { tracing::warn!("SSE follower frame buffer exceeded limit — reconnecting"); break; }
                while let Some(block) = next_sse_frame(&mut buf) {
                    process_sse_block(&client, &primary_url, admin_token.as_deref(), &replica, &block).await;
                }
            }
            if saw_frame || conn_start.elapsed() >= Duration::from_secs(1) {
                backoff_ms = 100;
            }
        }
        if need_backoff {
            tokio::select! {
                stop = shutdown_signaled(&mut shutdown_rx) => if stop { break; },
                res = target_rx.changed() => {
                    if res.is_err() { break; }
                    if target_rx.borrow().as_deref() != Some(primary_url.as_str()) { backoff_ms = 100; continue; }
                },
                _ = tokio::time::sleep(Duration::from_millis(backoff_ms)) => {}
            }
            backoff_ms = (backoff_ms * 2).min(2_000);
        }
    }
}

pub fn spawn_hybrid_follower(primary_url: String, replica: Arc<ReplicaStorage>, client: reqwest::Client, admin_token: Option<String>, shutdown_rx: watch::Receiver<bool>) {
    let norm = primary_url.trim_end_matches('/').to_string();
    let (target_tx, target_rx) = watch::channel(Some(norm));
    tokio::spawn(async move {
        let _keep_tx = target_tx;
        run_sse_follower_loop(target_rx, replica, client, admin_token, shutdown_rx).await;
    });
}

fn select_ha_sse_target(lease: Option<&LeaseRecord>, fallback: Option<&str>, self_norm: &str) -> Option<String> {
    if let Some(l) = lease {
        let norm = l.advertise_url.trim_end_matches('/');
        return (!norm.is_empty() && norm != self_norm).then(|| norm.to_string());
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
        let init_target = select_ha_sse_target(lease_rx.borrow().as_ref(), initial_primary_url.as_deref(), &self_norm);
        let (target_tx, target_rx) = watch::channel(init_target);
        let mut bridge_shutdown = shutdown_rx.clone();
        tokio::spawn(async move {
            loop {
                if *bridge_shutdown.borrow() { break; }
                tokio::select! {
                    stop = shutdown_signaled(&mut bridge_shutdown) => if stop { break; },
                    res = lease_rx.changed() => {
                        if res.is_err() || target_tx.is_closed() { break; }
                        let next = select_ha_sse_target(lease_rx.borrow().as_ref(), initial_primary_url.as_deref(), &self_norm);
                        target_tx.send_if_modified(|cur| if *cur != next { *cur = next; true } else { false });
                    }
                }
            }
        });
        run_sse_follower_loop(target_rx, replica, client, admin_token, shutdown_rx).await;
    });
}

async fn process_sse_block(client: &reqwest::Client, primary_url: &str, admin_token: Option<&str>, replica: &Arc<ReplicaStorage>, block: &str) {
    let joined: String = block.lines().filter_map(|l| l.strip_prefix("data:").map(str::trim)).collect::<Vec<_>>().join("\n");
    let Ok(payload) = serde_json::from_str::<SseReplPayload>(&joined) else { return; };
    if let Some(b64) = payload.wal_b64 && let Ok(raw) = base64::engine::general_purpose::STANDARD.decode(b64) {
        if replica.apply_pushed_wal(Bytes::from(raw)).await.is_ok() { return; }
    } else if payload.wal_seq > 0 {
        let mut rb = client.get(format!("{primary_url}/internal/wal/{}", payload.wal_seq)).timeout(Duration::from_secs(5));
        if let Some(tok) = admin_token { rb = rb.header("authorization", format!("Bearer {tok}")); }
        if let Ok(resp) = rb.send().await && resp.status().is_success() && let Ok(bytes) = resp.bytes().await && replica.apply_pushed_wal(bytes).await.is_ok() { return; }
    }
    let _ = replica.sync_once().await;
}
