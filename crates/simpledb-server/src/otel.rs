use crate::{skip_interval, tls::wait_shutdown};
use axum::{
    http::{HeaderMap, HeaderValue},
    response::Response,
};
use serde_json::json;
pub use simpledb_common::now_unix_nanos;
use simpledb_common::config::OtelConfig;
pub use simpledb_common::observability::{
    HDR_TRACE_ID, HDR_TRACEPARENT, parse_traceparent,
};
use simpledb_common::observability::{
    format_traceparent_bytes, new_span_id_bytes, new_trace_id_bytes, next_trace_rand_u64,
    parse_traceparent_bytes,
};
use std::collections::HashMap;
use std::future::Future;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering::Relaxed},
};
use std::time::{Duration, Instant};
use tokio::{
    sync::{mpsc, watch},
    task::JoinHandle,
};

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
        let (max_b, mut buf) = (batch_size.max(1), Vec::with_capacity(batch_size.clamp(1, 256)));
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
                _ = tk.tick() => if !buf.is_empty() {
                    flush_fn(std::mem::take(&mut buf)).await;
                },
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

tokio::task_local! {
    /// Active distributed trace context propagated across SQL execution and internal Native RPCs.
    pub static CURRENT_TRACE: TraceContext;
}

/// Returns the active task-local `TraceContext` if one is scoped.
#[inline]
pub fn current_trace() -> Option<TraceContext> {
    CURRENT_TRACE.try_with(Clone::clone).ok()
}

/// Returns the active task-local W3C `traceparent` string for outbound propagation.
#[inline]
pub fn current_traceparent() -> Option<String> {
    CURRENT_TRACE.try_with(|tc| tc.child_traceparent()).ok()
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

struct OtelInner {
    tx: mpsc::Sender<SpanRecord>,
    sample_ratio: f64,
    always_sample_errors: bool,
    always_sample_slow_queries: bool,
    exported_total: Arc<AtomicU64>,
    dropped_total: Arc<AtomicU64>,
}

#[derive(Clone)]
pub struct OtelTracer {
    inner: Option<Arc<OtelInner>>,
}

impl TraceContext {
    pub fn from_headers_or_new(h: &HeaderMap) -> Self {
        Self::from_headers_with_start(h, Instant::now(), true)
    }

    pub fn from_traceparent_str(raw: &str, start_instant: Instant, wall: bool) -> Option<Self> {
        let (tid, pid, fl) = parse_traceparent_bytes(raw)?;
        Some(Self {
            trace_id: tid,
            parent_span_id: Some(pid),
            span_id: new_span_id_bytes(),
            sampled: (fl & 0x01) != 0,
            start_unix_nanos: if wall { now_unix_nanos() } else { 0 },
            start_instant,
        })
    }

    #[inline]
    pub fn from_headers_with_start(h: &HeaderMap, start_instant: Instant, wall: bool) -> Self {
        Self::from_headers_sampled(h, start_instant, wall, 1.0)
    }

    #[inline]
    pub fn from_headers_sampled(
        h: &HeaderMap,
        start_instant: Instant,
        wall: bool,
        sample_ratio: f64,
    ) -> Self {
        let parsed = h
            .get(HDR_TRACEPARENT)
            .and_then(|v| v.to_str().ok())
            .and_then(parse_traceparent_bytes);
        let (trace_id, parent_span_id, sampled) = match parsed {
            Some((tid, pid, fl)) => (tid, Some(pid), (fl & 0x01) != 0),
            None => {
                let sampled = if sample_ratio >= 1.0 {
                    true
                } else if sample_ratio <= 0.0 {
                    false
                } else {
                    (next_trace_rand_u64() as f64 / u64::MAX as f64) < sample_ratio
                };
                (new_trace_id_bytes(), None, sampled)
            }
        };
        Self {
            trace_id,
            parent_span_id,
            span_id: new_span_id_bytes(),
            sampled,
            start_unix_nanos: if wall { now_unix_nanos() } else { 0 },
            start_instant,
        }
    }

    /// Derive a child span context sharing the same `trace_id` and linking `parent_span_id = self.span_id`.
    #[inline]
    pub fn child_span(&self) -> Self {
        Self {
            trace_id: self.trace_id,
            parent_span_id: Some(self.span_id),
            span_id: new_span_id_bytes(),
            sampled: self.sampled,
            start_unix_nanos: now_unix_nanos(),
            start_instant: Instant::now(),
        }
    }

    #[inline]
    pub fn trace_id_str(&self) -> &str {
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
    pub fn span_time_bounds_nanos(&self) -> (u64, u64) {
        let elapsed = self.start_instant.elapsed().as_nanos() as u64;
        if self.start_unix_nanos > 0 {
            (self.start_unix_nanos, self.start_unix_nanos.saturating_add(elapsed))
        } else {
            let end = now_unix_nanos();
            (end.saturating_sub(elapsed), end)
        }
    }
    pub fn end_unix_nanos(&self) -> u64 {
        self.span_time_bounds_nanos().1
    }
    #[inline]
    pub fn child_traceparent_bytes(&self) -> [u8; 55] {
        format_traceparent_bytes(&self.trace_id, &self.span_id, self.sampled)
    }
    pub fn child_traceparent(&self) -> String {
        String::from_utf8(self.child_traceparent_bytes().to_vec()).unwrap()
    }
    #[inline]
    pub fn attach_response_headers(&self, resp: &mut Response) {
        let h = resp.headers_mut();
        if let Ok(v) = HeaderValue::from_bytes(&self.trace_id) {
            h.insert(HDR_TRACE_ID, v);
        }
        if let Ok(v) = HeaderValue::from_bytes(&self.child_traceparent_bytes()) {
            h.insert(HDR_TRACEPARENT, v);
        }
    }
}

impl OtelTracer {
    pub fn disabled(_svc: impl Into<String>) -> Self {
        Self { inner: None }
    }

    #[inline]
    pub fn is_enabled(&self) -> bool {
        self.inner.is_some()
    }

    #[inline]
    pub fn sample_ratio(&self) -> f64 {
        self.inner.as_ref().map_or(1.0, |i| i.sample_ratio)
    }

    #[inline]
    pub fn exported_total(&self) -> u64 {
        self.inner
            .as_ref()
            .map_or(0, |i| i.exported_total.load(Relaxed))
    }

    #[inline]
    pub fn dropped_total(&self) -> u64 {
        self.inner
            .as_ref()
            .map_or(0, |i| i.dropped_total.load(Relaxed))
    }

    pub fn spawn_with_handle(
        cfg: OtelConfig,
        cli: reqwest::Client,
        sd: watch::Receiver<bool>,
    ) -> (Self, Option<JoinHandle<()>>) {
        Self::spawn_with_resource(cfg, cli, sd, HashMap::new())
    }

    pub fn spawn_with_resource(
        cfg: OtelConfig,
        cli: reqwest::Client,
        sd: watch::Receiver<bool>,
        extra_res: HashMap<String, String>,
    ) -> (Self, Option<JoinHandle<()>>) {
        let Some(ep) = cfg.otlp_traces_endpoint else {
            return (Self::disabled(cfg.service_name), None);
        };
        let url = if ep.ends_with("/v1/traces") {
            ep
        } else {
            format!("{}/v1/traces", ep.trim_end_matches('/'))
        };
        let mut res_attrs: Vec<(String, String)> = vec![
            ("service.name".into(), cfg.service_name.clone()),
            ("service.version".into(), env!("CARGO_PKG_VERSION").into()),
        ];
        for (k, v) in extra_res {
            res_attrs.push((k, v));
        }
        for (k, v) in cfg.resource_attributes {
            res_attrs.push((k, v));
        }
        let res_attrs = Arc::new(res_attrs);
        let headers = Arc::new(cfg.headers.unwrap_or_default());
        let exported = Arc::new(AtomicU64::new(0));
        let dropped = Arc::new(AtomicU64::new(0));
        let (exp_c, drp_c) = (exported.clone(), dropped.clone());
        let (tx, h) = spawn_batch_worker(8192, 128, cfg.flush_interval_ms, sd, move |spans| {
            let (c, u, r, hdrs, exp, drp) = (
                cli.clone(),
                url.clone(),
                res_attrs.clone(),
                headers.clone(),
                exp_c.clone(),
                drp_c.clone(),
            );
            async move { export_spans(&c, &u, &r, &hdrs, spans, &exp, &drp).await }
        });
        (
            Self {
                inner: Some(Arc::new(OtelInner {
                    tx,
                    sample_ratio: cfg.sample_ratio.clamp(0.0, 1.0),
                    always_sample_errors: cfg.always_sample_errors,
                    always_sample_slow_queries: cfg.always_sample_slow_queries,
                    exported_total: exported,
                    dropped_total: dropped,
                })),
            },
            Some(h),
        )
    }

    pub fn record_span_with<F: FnOnce() -> Vec<(String, String)>>(
        &self,
        tc: &TraceContext,
        name: impl Into<String>,
        kind: u8,
        status_ok: bool,
        make_attrs: F,
    ) {
        self.record_span_ex(tc, name, kind, status_ok, false, make_attrs);
    }

    /// Record a span with hybrid sampling: honors head `tc.sampled` plus optional tail force-sampling
    /// when `status_ok == false` (`always_sample_errors`) or `is_slow == true` (`always_sample_slow_queries`).
    pub fn record_span_ex<F: FnOnce() -> Vec<(String, String)>>(
        &self,
        tc: &TraceContext,
        name: impl Into<String>,
        kind: u8,
        status_ok: bool,
        is_slow: bool,
        make_attrs: F,
    ) {
        let Some(ref inner) = self.inner else { return };
        let force_tail = (!status_ok && inner.always_sample_errors)
            || (is_slow && inner.always_sample_slow_queries);
        if !tc.sampled && !force_tail {
            return;
        }
        let (start_ns, end_ns) = tc.span_time_bounds_nanos();
        let rec = SpanRecord {
            trace_id: tc.trace_id_str().into(),
            span_id: tc.span_id_str().into(),
            parent_span_id: tc.parent_span_id_str().map(str::to_owned),
            name: name.into(),
            kind,
            start_unix_nanos: start_ns,
            end_unix_nanos: end_ns,
            status_ok,
            attributes: make_attrs(),
        };
        if inner.tx.try_send(rec).is_err() {
            inner.dropped_total.fetch_add(1, Relaxed);
        }
    }
}

async fn export_spans(
    cli: &reqwest::Client,
    url: &str,
    res_attrs: &[(String, String)],
    headers: &HashMap<String, String>,
    spans: Vec<SpanRecord>,
    exported: &AtomicU64,
    dropped: &AtomicU64,
) {
    let count = spans.len() as u64;
    let otlp: Vec<_> = spans
        .into_iter()
        .map(|s| {
            let attrs: Vec<_> = s
                .attributes
                .into_iter()
                .map(|(k, v)| json!({"key": k, "value": {"stringValue": v}}))
                .collect();
            let mut o = json!({
                "traceId": s.trace_id,
                "spanId": s.span_id,
                "name": s.name,
                "kind": s.kind,
                "startTimeUnixNano": s.start_unix_nanos.to_string(),
                "endTimeUnixNano": s.end_unix_nanos.to_string(),
                "attributes": attrs,
                "status": {"code": if s.status_ok { 1 } else { 2 }}
            });
            if let Some(pid) = s.parent_span_id {
                o["parentSpanId"] = serde_json::Value::String(pid);
            }
            o
        })
        .collect();
    let r_attrs: Vec<_> = res_attrs
        .iter()
        .map(|(k, v)| json!({"key": k, "value": {"stringValue": v}}))
        .collect();
    let payload = json!({
        "resourceSpans": [{
            "resource": {"attributes": r_attrs},
            "scopeSpans": [{"scope": {"name": "simpledb.otel"}, "spans": otlp}]
        }]
    });
    for attempt in 0..3u32 {
        let mut req = cli.post(url).timeout(Duration::from_secs(5)).json(&payload);
        for (k, v) in headers {
            req = req.header(k, v);
        }
        match req.send().await {
            Ok(r) if r.status().is_success() => {
                exported.fetch_add(count, Relaxed);
                return;
            }
            Ok(r) if r.status().is_client_error() && !matches!(r.status().as_u16(), 408 | 429) => {
                tracing::warn!(status = %r.status(), "OTLP trace export rejected");
                dropped.fetch_add(count, Relaxed);
                return;
            }
            Ok(r) => {
                if attempt == 2 {
                    tracing::warn!(status = %r.status(), "OTLP trace export failed after retries");
                    dropped.fetch_add(count, Relaxed);
                    return;
                }
            }
            Err(e) => {
                if attempt == 2 {
                    tracing::debug!("OTLP trace export failed ({url}): {e}");
                    dropped.fetch_add(count, Relaxed);
                    return;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(50 << attempt)).await;
    }
}
