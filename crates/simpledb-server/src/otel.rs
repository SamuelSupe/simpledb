use axum::http::{HeaderMap, HeaderValue};
use axum::response::Response;
use simpledb_common::config::OtelConfig;
pub use simpledb_common::now_unix_nanos;
use simpledb_common::splitmix64;
use std::cell::Cell;
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use uuid::Uuid;
pub const HDR_TRACEPARENT: &str = "traceparent";
pub const HDR_TRACE_ID: &str = "x-db-trace-id";
pub fn spawn_batch_worker<T, F, Fut>(
    cap: usize,
    batch_size: usize,
    flush_ms: u64,
    mut shutdown_rx: watch::Receiver<bool>,
    mut flush_fn: F,
) -> (mpsc::Sender<T>, JoinHandle<()>)
where
    T: Send + 'static,
    F: FnMut(Vec<T>) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send,
{
    let (tx, mut rx) = mpsc::channel::<T>(cap);
    let handle = tokio::spawn(async move {
        let (mut ticker, max_b) = (
            tokio::time::interval(Duration::from_millis(flush_ms.max(50))),
            batch_size.max(1),
        );
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut buf: Vec<T> = Vec::with_capacity(max_b.min(256));
        // BUG-86: chunk final shutdown drain to <= max_b so oversized payloads don't hit HTTP 413.
        macro_rules! flush_chunked {
            () => {
                while !buf.is_empty() {
                    let n = buf.len().min(max_b);
                    let chunk: Vec<T> = buf.drain(..n).collect();
                    flush_fn(chunk).await;
                }
            };
        }
        loop {
            if *shutdown_rx.borrow() {
                while let Ok(x) = rx.try_recv() {
                    buf.push(x);
                }
                flush_chunked!();
                break;
            }
            tokio::select! {
                item = rx.recv() => match item {
                    Some(x) => {
                        buf.push(x);
                        while buf.len() < max_b {
                            match rx.try_recv() {
                                Ok(n) => buf.push(n),
                                Err(_) => break,
                            }
                        }
                        if buf.len() >= max_b {
                            flush_fn(std::mem::take(&mut buf)).await;
                        }
                    }
                    None => {
                        flush_chunked!();
                        break;
                    }
                },
                _ = ticker.tick() => if !buf.is_empty() {
                    flush_fn(std::mem::take(&mut buf)).await;
                },
                res = shutdown_rx.changed() => if res.is_err() || *shutdown_rx.borrow() {
                    while let Ok(x) = rx.try_recv() {
                        buf.push(x);
                    }
                    flush_chunked!();
                    break;
                },
            }
        }
    });
    (tx, handle)
}
thread_local! {
static TRACE_RNG: Cell<u64> = Cell::new({ let raw = Uuid::new_v4().as_u128(); let seed = (raw as u64) ^ ((raw >> 64) as u64);
    if seed == 0 { 0x9e3779b97f4a7c15 } else { seed } }); }
#[inline]
fn next_rand_u64() -> u64 {
    TRACE_RNG.with(|cell| {
        let mut s = cell.get();
        let v = splitmix64(&mut s);
        cell.set(s);
        v
    })
}
const HEX_LOWER: &[u8; 16] = b"0123456789abcdef";
#[inline]
fn write_hex_u64(v: u64, dst: &mut [u8]) {
    let bytes = v.to_be_bytes();
    for (i, &b) in bytes.iter().enumerate() {
        dst[i * 2] = HEX_LOWER[(b >> 4) as usize];
        dst[i * 2 + 1] = HEX_LOWER[(b & 0x0f) as usize];
    }
}
#[inline]
fn gen_trace_id_bytes() -> [u8; 32] {
    let (hi, mut lo) = (next_rand_u64(), next_rand_u64());
    if hi == 0 && lo == 0 {
        lo = 1;
    }
    let mut out = [0u8; 32];
    write_hex_u64(hi, &mut out[..16]);
    write_hex_u64(lo, &mut out[16..]);
    out
}
#[inline]
fn gen_span_id_bytes() -> [u8; 16] {
    let mut out = [0u8; 16];
    write_hex_u64(next_rand_u64().max(1), &mut out);
    out
}
fn is_valid_hex(s: &str, len: usize) -> bool {
    s.len() == len && s.bytes().all(|b| b.is_ascii_hexdigit()) && !s.bytes().all(|b| b == b'0')
}
#[derive(Debug, Clone)]
pub struct TraceContext {
    trace_id: [u8; 32],
    parent_span_id: Option<[u8; 16]>,
    span_id: [u8; 16],
    pub sampled: bool,
    pub start_unix_nanos: u64,
    pub start_instant: Instant,
}
impl TraceContext {
    pub fn from_headers_or_new(headers: &HeaderMap) -> Self {
        Self::from_headers_with_start(headers, Instant::now(), true)
    }
    #[inline]
    pub fn from_headers_with_start(
        headers: &HeaderMap,
        start_instant: Instant,
        capture_wall_clock: bool,
    ) -> Self {
        let (trace_id, parent_span_id, sampled) = match headers
            .get(HDR_TRACEPARENT)
            .and_then(|v| v.to_str().ok())
            .and_then(parse_traceparent_bytes)
        {
            Some((tid, pid, flags)) => (tid, Some(pid), (flags & 0x01) != 0),
            None => (gen_trace_id_bytes(), None, true),
        };
        Self {
            trace_id,
            parent_span_id,
            span_id: gen_span_id_bytes(),
            sampled,
            start_unix_nanos: if capture_wall_clock {
                now_unix_nanos()
            } else {
                0
            },
            start_instant,
        }
    }
    #[inline]
    pub fn trace_id_str(&self) -> &str {
        // SAFETY: `trace_id` is always filled with ASCII hex bytes.
        std::str::from_utf8(&self.trace_id).unwrap()
    }
    #[inline]
    pub fn span_id_str(&self) -> &str {
        std::str::from_utf8(&self.span_id).unwrap()
    }
    #[inline]
    pub fn parent_span_id_str(&self) -> Option<&str> {
        self.parent_span_id
            .as_ref()
            .map(|b| std::str::from_utf8(b).unwrap())
    }
    pub fn end_unix_nanos(&self) -> u64 {
        self.start_unix_nanos
            .saturating_add(self.start_instant.elapsed().as_nanos() as u64)
    }
    #[inline]
    pub fn child_traceparent_bytes(&self) -> [u8; 55] {
        let mut buf = [0u8; 55];
        buf[0] = b'0';
        buf[1] = b'0';
        buf[2] = b'-';
        buf[3..35].copy_from_slice(&self.trace_id);
        buf[35] = b'-';
        buf[36..52].copy_from_slice(&self.span_id);
        buf[52] = b'-';
        buf[53] = b'0';
        buf[54] = if self.sampled { b'1' } else { b'0' };
        buf
    }
    pub fn child_traceparent(&self) -> String {
        let b = self.child_traceparent_bytes();
        String::from_utf8(b.to_vec()).unwrap()
    }
    #[inline]
    pub fn attach_response_headers(&self, resp: &mut Response) {
        let h = resp.headers_mut();
        if let Ok(v) = HeaderValue::from_bytes(&self.trace_id) {
            h.insert(HDR_TRACE_ID, v);
        }
        let tp = self.child_traceparent_bytes();
        if let Ok(v) = HeaderValue::from_bytes(&tp) {
            h.insert(HDR_TRACEPARENT, v);
        }
    }
}
fn parse_traceparent_bytes(raw: &str) -> Option<([u8; 32], [u8; 16], u8)> {
    let mut parts = raw.trim().split('-');
    let (ver, tid, pid, flags) = (parts.next()?, parts.next()?, parts.next()?, parts.next()?);
    if ver.len() != 2
        || !ver.bytes().all(|b| b.is_ascii_hexdigit())
        || ver.eq_ignore_ascii_case("ff")
        || (ver == "00" && parts.next().is_some())
        || !is_valid_hex(tid, 32)
        || !is_valid_hex(pid, 16)
        || flags.len() != 2
        || !flags.bytes().all(|b| b.is_ascii_hexdigit())
    {
        return None;
    }
    let mut tid_b = [0u8; 32];
    for (d, b) in tid_b.iter_mut().zip(tid.bytes()) {
        *d = b.to_ascii_lowercase();
    }
    let mut pid_b = [0u8; 16];
    for (d, b) in pid_b.iter_mut().zip(pid.bytes()) {
        *d = b.to_ascii_lowercase();
    }
    Some((tid_b, pid_b, u8::from_str_radix(flags, 16).ok()?))
}
pub fn parse_traceparent(raw: &str) -> Option<(String, String, u8)> {
    let (tid, pid, flags) = parse_traceparent_bytes(raw)?;
    Some((
        String::from_utf8(tid.to_vec()).unwrap(),
        String::from_utf8(pid.to_vec()).unwrap(),
        flags,
    ))
}
#[derive(Debug, Clone)]
pub struct SpanRecord {
    pub trace_id: String,
    pub span_id: String,
    pub parent_span_id: Option<String>,
    pub name: String,
    pub kind: u8,
    pub start_unix_nanos: u64,
    pub end_unix_nanos: u64,
    pub status_ok: bool,
    pub attributes: Vec<(String, String)>,
}
#[derive(Clone)]
pub struct OtelTracer {
    tx: Option<mpsc::Sender<SpanRecord>>,
}
impl OtelTracer {
    pub fn disabled(_service_name: impl Into<String>) -> Self {
        Self { tx: None }
    }
    #[inline]
    pub fn is_enabled(&self) -> bool {
        self.tx.is_some()
    }
    pub fn spawn_with_handle(
        cfg: OtelConfig,
        http_client: reqwest::Client,
        shutdown_rx: watch::Receiver<bool>,
    ) -> (Self, Option<JoinHandle<()>>) {
        let Some(endpoint) = cfg.otlp_traces_endpoint else {
            return (Self::disabled(cfg.service_name), None);
        };
        let url = if endpoint.ends_with("/v1/traces") {
            endpoint
        } else {
            format!("{}/v1/traces", endpoint.trim_end_matches('/'))
        };
        let svc_c: Arc<str> = Arc::from(cfg.service_name);
        let (tx, handle) = spawn_batch_worker(
            8192,
            128,
            cfg.flush_interval_ms,
            shutdown_rx,
            move |spans| {
                let (c, u, s) = (http_client.clone(), url.clone(), svc_c.clone());
                async move {
                    export_spans(&c, &u, &s, spans).await;
                }
            },
        );
        (Self { tx: Some(tx) }, Some(handle))
    }
    pub fn record_span_with<F: FnOnce() -> Vec<(String, String)>>(
        &self,
        tc: &TraceContext,
        name: impl Into<String>,
        kind: u8,
        status_ok: bool,
        make_attrs: F,
    ) {
        if let Some(ref tx) = self.tx
            && tc.sampled
        {
            let _ = tx.try_send(SpanRecord {
                trace_id: tc.trace_id_str().to_owned(),
                span_id: tc.span_id_str().to_owned(),
                parent_span_id: tc.parent_span_id_str().map(str::to_owned),
                name: name.into(),
                kind,
                start_unix_nanos: tc.start_unix_nanos,
                end_unix_nanos: tc.end_unix_nanos(),
                status_ok,
                attributes: make_attrs(),
            });
        }
    }
}
async fn export_spans(
    client: &reqwest::Client,
    url: &str,
    service_name: &str,
    spans: Vec<SpanRecord>,
) {
    let otlp_spans: Vec<serde_json::Value> = spans.into_iter().map(|s| {
        let attrs: Vec<_> = s.attributes.into_iter().map(|(k, v)| serde_json::json!({ "key": k, "value": { "stringValue": v } })).collect();
        let mut obj = serde_json::json!({ "traceId": s.trace_id, "spanId": s.span_id, "name": s.name, "kind": s.kind, "startTimeUnixNano": s.start_unix_nanos.to_string(), "endTimeUnixNano": s.end_unix_nanos.to_string(), "attributes": attrs, "status": { "code": if s.status_ok { 1 } else { 2 } } });
        if let Some(pid) = s.parent_span_id { obj["parentSpanId"] = serde_json::Value::String(pid); } obj }).collect();
    let payload = serde_json::json!({ "resourceSpans": [{ "resource": { "attributes": [{ "key": "service.name", "value": { "stringValue": service_name } }] }, "scopeSpans": [{ "scope": { "name": "simpledb.otel" }, "spans": otlp_spans }] }] });
    match client
        .post(url)
        .timeout(Duration::from_secs(5))
        .json(&payload)
        .send()
        .await
    {
        Ok(r) if !r.status().is_success() => {
            tracing::warn!(status = %r.status(), "OTLP trace export rejected ({url})")
        }
        Err(e) => tracing::debug!("OTLP trace export failed ({url}): {e}"),
        Ok(_) => {}
    }
}
