use crate::{ha::connect_lease_until_shutdown, tls::wait_shutdown, with_bearer};
use axum::response::sse::{Event, KeepAlive, Sse};
use base64::{Engine as _, engine::general_purpose::STANDARD as B64};
use bytes::Bytes;
use futures::StreamExt;
use simpledb_common::{Epoch, Lsn, config::StorageConfig};
use simpledb_storage::{LeaseRecord, PrimaryStorage, ReplicaStorage, StorageEngine};
use std::convert::Infallible;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::{Duration, Instant};
use tokio::{sync::watch, task::JoinHandle};
use tokio_stream::wrappers::{BroadcastStream, errors::BroadcastStreamRecvError};

const MAX_SSE_BUF_BYTES: usize = 64 * 1024 * 1024;
dto! {
    pub struct SseReplPayload { pub wal_seq: u64, pub commit_lsn: Lsn, pub manifest_id: u64, pub writer_epoch: Epoch, #[serde(skip_serializing_if = "Option::is_none")] pub wal_b64: Option<String> }
}
pub fn replication_sse_stream(
    primary: Arc<PrimaryStorage>,
    ha_demoted: Arc<AtomicBool>,
    mut sd: watch::Receiver<bool>,
) -> Sse<impl futures::Stream<Item = Result<Event, Infallible>>> {
    let (pref, pstop) = (primary.clone(), primary.clone());
    let base = BroadcastStream::new(primary.subscribe_replication()).filter_map(move |item| {
        let p = pref.clone();
        async move {
            let payload = match item {
                Ok(ev) => SseReplPayload {
                    wal_seq: ev.wal_seq,
                    commit_lsn: ev.commit_lsn,
                    manifest_id: ev.manifest_id,
                    writer_epoch: ev.writer_epoch,
                    wal_b64: ev.inline_wal_bytes.as_ref().map(|b| B64.encode(b)),
                },
                Err(BroadcastStreamRecvError::Lagged(_)) => SseReplPayload {
                    wal_seq: 0,
                    commit_lsn: p.visible_lsn(),
                    manifest_id: 0,
                    writer_epoch: p.writer_epoch(),
                    wal_b64: None,
                },
            };
            let data = serde_json::to_string(&payload).ok()?;
            Some(Ok(Event::default().event("wal").data(data)))
        }
    });
    let stop = async move {
        let mut tk = crate::skip_interval(Duration::from_secs(1));
        loop {
            if *sd.borrow() || ha_demoted.load(Ordering::Acquire) || pstop.is_fenced() {
                break;
            }
            tokio::select! {
                _ = wait_shutdown(&mut sd) => break,
                _ = tk.tick() => {}
            }
        }
    };
    Sse::new(base.take_until(stop)).keep_alive(KeepAlive::new().interval(Duration::from_secs(10)))
}
structs! { #[derive(Default)] pub struct SseFramer { buf: Vec<u8>, pos: usize, scan_pos: usize } }
impl SseFramer {
    fns! {
        pub fn push(&mut self, chunk: &[u8]) {
            if self.pos >= self.buf.len() { self.buf.clear(); (self.pos, self.scan_pos) = (0, 0); }
            else if self.pos >= 65_536 && self.pos * 2 >= self.buf.len() { self.buf.drain(..self.pos); self.scan_pos = self.scan_pos.saturating_sub(self.pos); self.pos = 0; }
            self.buf.extend_from_slice(chunk);
        }
        pub fn buffered_len(&self) -> usize { self.buf.len().saturating_sub(self.pos) }
        pub fn next_frame(&mut self) -> Option<String> {
            let (mut i, len) = (self.scan_pos.max(self.pos), self.buf.len());
            let (end, sep) = loop {
                let Some(rel) = self.buf[i..].iter().position(|&b| b == b'\n') else { self.scan_pos = len; return None; };
                let p = i + rel;
                if p + 1 < len && self.buf[p + 1] == b'\n' { break (p, 2); }
                if p > self.pos && self.buf[p - 1] == b'\r' && p + 2 < len && self.buf[p + 1] == b'\r' && self.buf[p + 2] == b'\n' { break (p - 1, 4); }
                if p + 2 >= len { self.scan_pos = p.saturating_sub(1).max(self.pos); return None; }
                i = p + 1;
            };
            let block = String::from_utf8_lossy(&self.buf[self.pos..end]).into_owned();
            (self.pos, self.scan_pos) = (end + sep, end + sep);
            Some(block)
        }
    }
}
struct AbortOnDrop(JoinHandle<()>);
impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}
fns! {
    fn select_ha_target(l: Option<&LeaseRecord>, fb: Option<&str>, saw: bool, self_n: &str) -> Option<String> {
        let n = l.map(|r| r.advertise_url.as_str()).or_else(|| (!saw).then_some(fb).flatten())?.trim_end_matches('/');
        (!n.is_empty() && n != self_n).then(|| n.into())
    }
    pub fn spawn_hybrid_follower(primary_url: String, replica: Arc<ReplicaStorage>, cli: reqwest::Client, tok: Option<String>, sd: watch::Receiver<bool>) -> JoinHandle<()> {
        let (tx, rx) = watch::channel(Some(primary_url.trim_end_matches('/').into()));
        tokio::spawn(async move { let _k = tx; run_sse_follower_loop(rx, replica, cli, tok, sd).await; })
    }
    pub fn spawn_ha_hybrid_follower(init_url: Option<String>, self_adv: String, cfg: StorageConfig, replica: Arc<ReplicaStorage>, cli: reqwest::Client, tok: Option<String>, mut sd: watch::Receiver<bool>) -> JoinHandle<()> {
        tokio::spawn(async move {
            let self_n = self_adv.trim_end_matches('/').to_string();
            let Some(mut lrx) = watch_lease_until_shutdown(&cfg, &mut sd).await else { return };
            let mut saw = lrx.borrow().is_some();
            let init = select_ha_target(lrx.borrow().as_ref(), init_url.as_deref(), saw, &self_n);
            let ((tx, rx), mut bsd) = (watch::channel(init), sd.clone());
            let _lease_guard = AbortOnDrop(tokio::spawn(async move {
                while !*bsd.borrow() && !tx.is_closed() {
                    tokio::select! {
                        _ = wait_shutdown(&mut bsd) => break,
                        r = lrx.changed() => {
                            when!(tx.is_closed() => break);
                            if r.is_err() {
                                tokio::select! { _ = wait_shutdown(&mut bsd) => break, _ = tokio::time::sleep(Duration::from_millis(500)) => {} }
                                when!(tx.is_closed() => break);
                                let Some(next_rx) = watch_lease_until_shutdown(&cfg, &mut bsd).await else { break };
                                lrx = next_rx;
                            }
                            let cur = lrx.borrow().clone();
                            saw |= cur.is_some();
                            let next = select_ha_target(cur.as_ref(), init_url.as_deref(), saw, &self_n);
                            tx.send_if_modified(|c| { let ch = *c != next; if ch { *c = next; } ch });
                        }
                    }
                }
            }));
            run_sse_follower_loop(rx, replica, cli, tok, sd).await;
        })
    }
}
afns! {
    async fn watch_lease_until_shutdown(cfg: &StorageConfig, sd: &mut watch::Receiver<bool>) -> Option<watch::Receiver<Option<LeaseRecord>>> {
        loop {
            let c = connect_lease_until_shutdown(cfg, sd).await?;
            if let Ok(rx) = c.watch_published_lease(sd.clone()).await { return Some(rx); }
            tokio::select! { _ = wait_shutdown(sd) => return None, _ = tokio::time::sleep(Duration::from_millis(500)) => {} }
        }
    }
    async fn wait_target_change(rx: &mut watch::Receiver<Option<String>>, cur: &str) -> bool {
        while rx.changed().await.is_ok() { ret_if!(rx.borrow().as_deref() != Some(cur), false); }
        true
    }
    async fn run_sse_follower_loop(mut target_rx: watch::Receiver<Option<String>>, replica: Arc<ReplicaStorage>, cli: reqwest::Client, tok: Option<String>, mut sd: watch::Receiver<bool>) {
        let mut backoff_ms = 100u64;
        while !*sd.borrow() {
            let Some(url) = target_rx.borrow().clone() else {
                backoff_ms = 100;
                tokio::select! { _ = wait_shutdown(&mut sd) => break, r = target_rx.changed() => if r.is_err() { break; } }
                continue;
            };
            let rb = with_bearer(cli.get(format!("{url}/internal/events")), tok.as_deref());
            let resp_res = tokio::select! {
                _ = wait_shutdown(&mut sd) => break,
                closed = wait_target_change(&mut target_rx, &url) => { when!(closed => break); backoff_ms = 100; continue; }
                r = tokio::time::timeout(Duration::from_secs(10), rb.send()) => r,
            };
            let mut need_backoff = true;
            if let Ok(Ok(resp)) = resp_res && resp.status().is_success() {
                let (conn_start, mut saw_frame) = (Instant::now(), false);
                let _ = replica.sync_once().await;
                let (mut st, mut fr) = (resp.bytes_stream(), SseFramer::default());
                loop {
                    let chunk = tokio::select! {
                        _ = wait_shutdown(&mut sd) => return,
                        closed = wait_target_change(&mut target_rx, &url) => { when!(closed => return); (need_backoff, backoff_ms) = (false, 100); break; }
                        c = tokio::time::timeout(Duration::from_secs(30), st.next()) => c,
                    };
                    let Ok(Some(Ok(bs))) = chunk else { break };
                    saw_frame |= !bs.is_empty();
                    fr.push(&bs);
                    if fr.buffered_len() > MAX_SSE_BUF_BYTES { tracing::warn!("SSE follower frame buffer exceeded limit — reconnecting"); break; }
                    while let Some(blk) = fr.next_frame() { process_sse_block(&cli, &url, tok.as_deref(), &replica, &blk).await; }
                }
                when!(saw_frame || conn_start.elapsed() >= Duration::from_secs(1) => backoff_ms = 100);
            }
            if need_backoff {
                tokio::select! {
                    _ = wait_shutdown(&mut sd) => break,
                    closed = wait_target_change(&mut target_rx, &url) => { when!(closed => break); backoff_ms = 100; continue; }
                    _ = tokio::time::sleep(Duration::from_millis(backoff_ms)) => {}
                }
                backoff_ms = (backoff_ms * 2).min(2_000);
            }
        }
    }
    async fn process_sse_block(cli: &reqwest::Client, purl: &str, tok: Option<&str>, replica: &Arc<ReplicaStorage>, blk: &str) {
        let joined = blk.lines().filter_map(|l| l.strip_prefix("data:").map(str::trim)).collect::<Vec<_>>().join("\n");
        let Ok(p) = serde_json::from_str::<SseReplPayload>(&joined) else { return };
        if let Some(b64) = p.wal_b64 && let Ok(raw) = B64.decode(b64) {
            if replica.apply_pushed_wal(Bytes::from(raw)).await.is_ok() { return; }
        } else if p.wal_seq > 0 {
            let req = cli.get(format!("{purl}/internal/wal/{}", p.wal_seq)).timeout(Duration::from_secs(5));
            if let Ok(r) = with_bearer(req, tok).send().await && r.status().is_success() && let Ok(b) = r.bytes().await && replica.apply_pushed_wal(b).await.is_ok() {
                return;
            }
        }
        let _ = replica.sync_once().await;
    }
}
