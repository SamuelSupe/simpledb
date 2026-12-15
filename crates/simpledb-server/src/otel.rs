use crate::{skip_interval, tls::wait_shutdown};
use axum::{
    http::{HeaderMap, HeaderValue},
    response::Response,
};
use serde_json::json;
pub use simpledb_common::now_unix_nanos;
use simpledb_common::{config::OtelConfig, splitmix64};
use std::cell::Cell;
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::{
    sync::{mpsc, watch},
    task::JoinHandle,
};
use uuid::Uuid;

pub const HDR_TRACEPARENT: &str = "traceparent";
pub const HDR_TRACE_ID: &str = "x-db-trace-id";
const HEX_LOWER: &[u8; 16] = b"0123456789abcdef";

pub fn spawn_batch_worker<T, F, Fut>(
    cap: usize,
    batch_size: usize,
    flush_ms: u64,
    mut sd: watch::Receiver<bool>,
    mut flush_fn: F,
) -> (mpsc::Sender<T>, JoinHandle<()>)
where
    T: Send + 'static,
    F: FnMut(Vec<T>) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send,
{
    let (tx, mut rx) = mpsc::channel::<T>(cap);
    let h = tokio::spawn(async move {
        let mut tk = skip_interval(Duration::from_millis(flush_ms.max(50)));
        let (max_b, mut buf) = (
            batch_size.max(1),
            Vec::with_capacity(batch_size.clamp(1, 256)),
        );
        while !*sd.borrow() {
            tokio::select! {
                item = rx.recv() => match item {
                    Some(x) => {
                        buf.push(x);
                        while buf.len() < max_b {
                            let Ok(n) = rx.try_recv() else { break };
                            buf.push(n);
                        }
                        if buf.len() >= max_b {
                            flush_fn(std::mem::take(&mut buf)).await;
                        }
                    }
                    None => break,
                },
                _ = tk.tick() => if !buf.is_empty() { flush_fn(std::mem::take(&mut buf)).await; },
                _ = wait_shutdown(&mut sd) => break,
            }
        }
        while let Ok(x) = rx.try_recv() {
            buf.push(x);
        }
        while !buf.is_empty() {
            let n = buf.len().min(max_b);
            flush_fn(buf.drain(..n).collect()).await;
        }
    });
    (tx, h)
}
thread_local! {
    static TRACE_RNG: Cell<u64> = Cell::new({
        let r = Uuid::new_v4().as_u128();
        let s = (r as u64) ^ ((r >> 64) as u64);
        if s == 0 { 0x9e3779b97f4a7c15 } else { s }
    });
}
structs! {
    #[derive(Debug, Clone)] pub struct TraceContext { trace_id: [u8; 32], parent_span_id: Option<[u8; 16]>, span_id: [u8; 16], pub sampled: bool, pub start_unix_nanos: u64, pub start_instant: Instant }
    #[derive(Debug, Clone)] pub struct SpanRecord { pub trace_id: String, pub span_id: String, pub parent_span_id: Option<String>, pub name: String, pub kind: u8, pub start_unix_nanos: u64, pub end_unix_nanos: u64, pub status_ok: bool, pub attributes: Vec<(String, String)> }
    #[derive(Clone)] pub struct OtelTracer { tx: Option<mpsc::Sender<SpanRecord>> }
}
fns! {
    #[inline] fn rand_u64() -> u64 { TRACE_RNG.with(|c| { let mut s = c.get(); let v = splitmix64(&mut s); c.set(s); v }) }
    #[inline] fn write_hex(v: u64, dst: &mut [u8]) { for (i, &b) in v.to_be_bytes().iter().enumerate() { (dst[i * 2], dst[i * 2 + 1]) = (HEX_LOWER[(b >> 4) as usize], HEX_LOWER[(b & 0x0f) as usize]); } }
    fn is_hex(s: &str, len: usize) -> bool { s.len() == len && s.bytes().all(|b| b.is_ascii_hexdigit()) && !s.bytes().all(|b| b == b'0') }
    fn parse_tp_bytes(raw: &str) -> Option<([u8; 32], [u8; 16], u8)> {
        let mut p = raw.trim().split('-');
        let (ver, tid, pid, fl) = (p.next()?, p.next()?, p.next()?, p.next()?);
        let bad = ver.len() != 2 || !ver.bytes().all(|b| b.is_ascii_hexdigit()) || ver.eq_ignore_ascii_case("ff") || (ver == "00" && p.next().is_some()) || !is_hex(tid, 32) || !is_hex(pid, 16) || fl.len() != 2 || !fl.bytes().all(|b| b.is_ascii_hexdigit());
        ret_if!(bad, None);
        let (mut tb, mut pb) = ([0u8; 32], [0u8; 16]);
        for (d, b) in tb.iter_mut().zip(tid.bytes()) { *d = b.to_ascii_lowercase(); }
        for (d, b) in pb.iter_mut().zip(pid.bytes()) { *d = b.to_ascii_lowercase(); }
        Some((tb, pb, u8::from_str_radix(fl, 16).ok()?))
    }
    pub fn parse_traceparent(raw: &str) -> Option<(String, String, u8)> { let (t, p, f) = parse_tp_bytes(raw)?; Some((String::from_utf8(t.to_vec()).unwrap(), String::from_utf8(p.to_vec()).unwrap(), f)) }
}
impl TraceContext {
    fns! {
        pub fn from_headers_or_new(h: &HeaderMap) -> Self { Self::from_headers_with_start(h, Instant::now(), true) }
        #[inline] pub fn from_headers_with_start(h: &HeaderMap, start_instant: Instant, wall: bool) -> Self {
            let parsed = h.get(HDR_TRACEPARENT).and_then(|v| v.to_str().ok()).and_then(parse_tp_bytes);
            let (trace_id, parent_span_id, sampled) = match parsed {
                Some((tid, pid, fl)) => (tid, Some(pid), (fl & 0x01) != 0),
                None => { let (hi, lo, mut out) = (rand_u64(), rand_u64(), [0u8; 32]); write_hex(hi, &mut out[..16]); write_hex(if hi == 0 && lo == 0 { 1 } else { lo }, &mut out[16..]); (out, None, true) }
            };
            let mut span_id = [0u8; 16];
            write_hex(rand_u64().max(1), &mut span_id);
            Self { trace_id, parent_span_id, span_id, sampled, start_unix_nanos: if wall { now_unix_nanos() } else { 0 }, start_instant }
        }
        #[inline] pub fn trace_id_str(&self) -> &str { std::str::from_utf8(&self.trace_id).unwrap() }
        #[inline] pub fn span_id_str(&self) -> &str { std::str::from_utf8(&self.span_id).unwrap() }
        #[inline] pub fn parent_span_id_str(&self) -> Option<&str> { self.parent_span_id.as_ref().map(|b| std::str::from_utf8(b).unwrap()) }
        pub fn end_unix_nanos(&self) -> u64 { self.start_unix_nanos.saturating_add(self.start_instant.elapsed().as_nanos() as u64) }
        #[inline] pub fn child_traceparent_bytes(&self) -> [u8; 55] {
            let mut b = [0u8; 55];
            b[..3].copy_from_slice(b"00-"); b[3..35].copy_from_slice(&self.trace_id); b[35] = b'-';
            b[36..52].copy_from_slice(&self.span_id); b[52..54].copy_from_slice(b"-0"); b[54] = if self.sampled { b'1' } else { b'0' };
            b
        }
        pub fn child_traceparent(&self) -> String { String::from_utf8(self.child_traceparent_bytes().to_vec()).unwrap() }
        #[inline] pub fn attach_response_headers(&self, resp: &mut Response) {
            let h = resp.headers_mut();
            if let Ok(v) = HeaderValue::from_bytes(&self.trace_id) { h.insert(HDR_TRACE_ID, v); }
            if let Ok(v) = HeaderValue::from_bytes(&self.child_traceparent_bytes()) { h.insert(HDR_TRACEPARENT, v); }
        }
    }
}
impl OtelTracer {
    fns! {
        pub fn disabled(_svc: impl Into<String>) -> Self { Self { tx: None } }
        #[inline] pub fn is_enabled(&self) -> bool { self.tx.is_some() }
        pub fn spawn_with_handle(cfg: OtelConfig, cli: reqwest::Client, sd: watch::Receiver<bool>) -> (Self, Option<JoinHandle<()>>) {
            let Some(ep) = cfg.otlp_traces_endpoint else { return (Self::disabled(cfg.service_name), None); };
            let url = if ep.ends_with("/v1/traces") { ep } else { format!("{}/v1/traces", ep.trim_end_matches('/')) };
            let svc: Arc<str> = Arc::from(cfg.service_name);
            let (tx, h) = spawn_batch_worker(8192, 128, cfg.flush_interval_ms, sd, move |spans| { let (c, u, s) = (cli.clone(), url.clone(), svc.clone()); async move { export_spans(&c, &u, &s, spans).await } });
            (Self { tx: Some(tx) }, Some(h))
        }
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
                trace_id: tc.trace_id_str().into(),
                span_id: tc.span_id_str().into(),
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
afns! {
    async fn export_spans(cli: &reqwest::Client, url: &str, svc: &str, spans: Vec<SpanRecord>) {
        let otlp: Vec<_> = spans.into_iter().map(|s| {
            let attrs: Vec<_> = s.attributes.into_iter().map(|(k, v)| json!({"key": k, "value": {"stringValue": v}})).collect();
            let mut o = json!({
                "traceId": s.trace_id, "spanId": s.span_id, "name": s.name, "kind": s.kind,
                "startTimeUnixNano": s.start_unix_nanos.to_string(), "endTimeUnixNano": s.end_unix_nanos.to_string(),
                "attributes": attrs, "status": {"code": if s.status_ok { 1 } else { 2 }}
            });
            if let Some(pid) = s.parent_span_id { o["parentSpanId"] = serde_json::Value::String(pid); }
            o
        }).collect();
        let payload = json!({
            "resourceSpans": [{"resource": {"attributes": [{"key": "service.name", "value": {"stringValue": svc}}]},
            "scopeSpans": [{"scope": {"name": "simpledb.otel"}, "spans": otlp}]}]
        });
        match cli.post(url).timeout(Duration::from_secs(5)).json(&payload).send().await {
            Ok(r) if !r.status().is_success() => tracing::warn!(status = %r.status(), "OTLP rejected"),
            Err(e) => tracing::debug!("OTLP trace export failed ({url}): {e}"),
            Ok(_) => {}
        }
    }
}
