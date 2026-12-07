use std::cell::Cell;
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::http::{HeaderMap, HeaderValue};
use axum::response::Response;
use simpledb_common::config::OtelConfig;
use simpledb_common::splitmix64;
pub use simpledb_common::now_unix_nanos;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use uuid::Uuid;

pub const HDR_TRACEPARENT: &str = "traceparent";
pub const HDR_TRACE_ID: &str = "x-db-trace-id";

/// Shared non-blocking batching worker reused by OTLP trace export & persistent Audit Sink (returns JoinHandle for graceful shutdown drain!).
pub(crate) fn spawn_batch_worker<T, F, Fut>(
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
        let mut ticker = tokio::time::interval(Duration::from_millis(flush_ms.max(50)));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let max_b = batch_size.max(1);
        let mut buf: Vec<T> = Vec::with_capacity(max_b.min(256));
        loop {
            tokio::select! {
                item = rx.recv() => match item {
                    Some(x) => {
                        buf.push(x);
                        while buf.len() < max_b { match rx.try_recv() { Ok(n) => buf.push(n), Err(_) => break } }
                        if buf.len() >= max_b { flush_fn(std::mem::take(&mut buf)).await; }
                    }
                    None => { if !buf.is_empty() { flush_fn(std::mem::take(&mut buf)).await; } break; }
                },
                _ = ticker.tick() => { if !buf.is_empty() { flush_fn(std::mem::take(&mut buf)).await; } }
                res = shutdown_rx.changed() => if res.is_err() || *shutdown_rx.borrow() {
                    while let Ok(x) = rx.try_recv() { buf.push(x); }
                    if !buf.is_empty() { flush_fn(std::mem::take(&mut buf)).await; }
                    break;
                },
            }
        }
    });
    (tx, handle)
}

thread_local! {
    static TRACE_RNG: Cell<u64> = Cell::new({
        let raw = Uuid::new_v4().as_u128();
        let seed = (raw as u64) ^ ((raw >> 64) as u64);
        if seed == 0 { 0x9e3779b97f4a7c15 } else { seed }
    });
}

#[inline]
fn next_rand_u64() -> u64 {
    TRACE_RNG.with(|cell| { let mut s = cell.get(); let v = splitmix64(&mut s); cell.set(s); v })
}

fn gen_trace_id() -> String {
    let (hi, mut lo) = (next_rand_u64(), next_rand_u64());
    if hi == 0 && lo == 0 { lo = 1; }
    format!("{hi:016x}{lo:016x}")
}

fn gen_span_id() -> String { format!("{:016x}", next_rand_u64().max(1)) }
fn is_valid_hex(s: &str, len: usize) -> bool { s.len() == len && s.bytes().all(|b| b.is_ascii_hexdigit()) && !s.bytes().all(|b| b == b'0') }

#[derive(Debug, Clone)]
pub struct TraceContext {
    pub trace_id: String, pub parent_span_id: Option<String>, pub span_id: String,
    pub sampled: bool, pub start_unix_nanos: u64, pub start_instant: Instant,
}

impl TraceContext {
    pub fn from_headers_or_new(headers: &HeaderMap) -> Self {
        let (trace_id, parent_span_id, sampled) = match headers.get(HDR_TRACEPARENT).and_then(|v| v.to_str().ok()).and_then(parse_traceparent) {
            Some((tid, pid, flags)) => (tid, Some(pid), (flags & 0x01) != 0),
            None => (gen_trace_id(), None, true),
        };
        Self { trace_id, parent_span_id, span_id: gen_span_id(), sampled, start_unix_nanos: now_unix_nanos(), start_instant: Instant::now() }
    }
    pub fn end_unix_nanos(&self) -> u64 { self.start_unix_nanos.saturating_add(self.start_instant.elapsed().as_nanos() as u64) }
    pub fn child_traceparent(&self) -> String { format!("00-{}-{}-{}", self.trace_id, self.span_id, if self.sampled { "01" } else { "00" }) }
    pub fn attach_response_headers(&self, resp: &mut Response) {
        if let Ok(v) = HeaderValue::from_str(&self.trace_id) { resp.headers_mut().insert(HDR_TRACE_ID, v); }
        if let Ok(v) = HeaderValue::from_str(&self.child_traceparent()) { resp.headers_mut().insert(HDR_TRACEPARENT, v); }
    }
}

pub fn parse_traceparent(raw: &str) -> Option<(String, String, u8)> {
    let mut parts = raw.trim().split('-');
    let (ver, tid, pid, flags) = (parts.next()?, parts.next()?, parts.next()?, parts.next()?);
    if ver.len() != 2 || !ver.bytes().all(|b| b.is_ascii_hexdigit()) || ver.eq_ignore_ascii_case("ff")
        || (ver == "00" && parts.next().is_some()) || !is_valid_hex(tid, 32) || !is_valid_hex(pid, 16) || flags.len() != 2
    { return None; }
    Some((tid.to_ascii_lowercase(), pid.to_ascii_lowercase(), u8::from_str_radix(flags, 16).ok()?))
}

#[derive(Debug, Clone)]
pub struct SpanRecord {
    pub trace_id: String, pub span_id: String, pub parent_span_id: Option<String>,
    pub name: String, pub kind: u8, pub start_unix_nanos: u64, pub end_unix_nanos: u64,
    pub status_ok: bool, pub attributes: Vec<(String, String)>,
}

#[derive(Clone)]
pub struct OtelTracer { tx: Option<mpsc::Sender<SpanRecord>>, service_name: Arc<str> }

impl OtelTracer {
    pub fn disabled(service_name: impl Into<String>) -> Self { Self { tx: None, service_name: Arc::from(service_name.into()) } }

    pub fn spawn(cfg: OtelConfig, http_client: reqwest::Client, shutdown_rx: watch::Receiver<bool>) -> Self {
        Self::spawn_with_handle(cfg, http_client, shutdown_rx).0
    }

    pub fn spawn_with_handle(cfg: OtelConfig, http_client: reqwest::Client, shutdown_rx: watch::Receiver<bool>) -> (Self, Option<JoinHandle<()>>) {
        let Some(endpoint) = cfg.otlp_traces_endpoint else { return (Self::disabled(cfg.service_name), None); };
        let url = if endpoint.ends_with("/v1/traces") { endpoint } else { format!("{}/v1/traces", endpoint.trim_end_matches('/')) };
        let service_name: Arc<str> = Arc::from(cfg.service_name);
        let svc_c = service_name.clone();
        let (tx, handle) = spawn_batch_worker(8192, 128, cfg.flush_interval_ms, shutdown_rx, move |spans| {
            let (c, u, s) = (http_client.clone(), url.clone(), svc_c.clone());
            async move { export_spans(&c, &u, &s, spans).await; }
        });
        (Self { tx: Some(tx), service_name }, Some(handle))
    }

    pub fn service_name(&self) -> &str { &self.service_name }
    pub fn is_enabled(&self) -> bool { self.tx.is_some() }

    pub fn record_span(&self, tc: &TraceContext, name: impl Into<String>, kind: u8, status_ok: bool, attributes: Vec<(String, String)>) {
        self.record_span_with(tc, name, kind, status_ok, || attributes);
    }

    pub fn record_span_with<F: FnOnce() -> Vec<(String, String)>>(&self, tc: &TraceContext, name: impl Into<String>, kind: u8, status_ok: bool, make_attrs: F) {
        let Some(ref tx) = self.tx else { return; };
        if !tc.sampled { return; }
        let _ = tx.try_send(SpanRecord {
            trace_id: tc.trace_id.clone(), span_id: tc.span_id.clone(), parent_span_id: tc.parent_span_id.clone(),
            name: name.into(), kind, start_unix_nanos: tc.start_unix_nanos, end_unix_nanos: tc.end_unix_nanos(),
            status_ok, attributes: make_attrs(),
        });
    }
}

async fn export_spans(client: &reqwest::Client, url: &str, service_name: &str, spans: Vec<SpanRecord>) {
    let otlp_spans: Vec<serde_json::Value> = spans.into_iter().map(|s| {
        let attrs: Vec<_> = s.attributes.into_iter().map(|(k, v)| serde_json::json!({ "key": k, "value": { "stringValue": v } })).collect();
        let mut obj = serde_json::json!({
            "traceId": s.trace_id, "spanId": s.span_id, "name": s.name, "kind": s.kind,
            "startTimeUnixNano": s.start_unix_nanos.to_string(), "endTimeUnixNano": s.end_unix_nanos.to_string(),
            "attributes": attrs, "status": { "code": if s.status_ok { 1 } else { 2 } }
        });
        if let Some(pid) = s.parent_span_id { obj["parentSpanId"] = serde_json::Value::String(pid); }
        obj
    }).collect();
    let payload = serde_json::json!({
        "resourceSpans": [{
            "resource": { "attributes": [{ "key": "service.name", "value": { "stringValue": service_name } }] },
            "scopeSpans": [{ "scope": { "name": "simpledb.otel" }, "spans": otlp_spans }]
        }]
    });
    if let Err(e) = client.post(url).timeout(Duration::from_secs(5)).json(&payload).send().await {
        tracing::debug!("OTLP trace export failed ({url}): {e}");
    }
}
