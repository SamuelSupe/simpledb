use crate::{diagnostics::AuditEvent, otel::spawn_batch_worker};
use aws_lc_rs::hmac;
use bytes::Bytes;
use chrono::Utc;
use serde_json::{Value, json};
use simpledb_common::config::AuditSinkConfig;
use simpledb_storage::ObjectStoreClient;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use std::time::Duration;
use tokio::{
    sync::{Semaphore, mpsc, watch},
    task::JoinHandle,
};
use ulid::Ulid;

structs! {
    #[derive(Clone)] pub struct AuditSinkHandle { tx: mpsc::Sender<AuditEvent>, exported_total: Arc<AtomicU64>, dropped_total: Arc<AtomicU64> }
    struct SinkCtx { cell_id: String, cfg: AuditSinkConfig, obj_store: Option<ObjectStoreClient>, http: reqwest::Client, exported: Arc<AtomicU64>, dropped: Arc<AtomicU64>, http_sem: Arc<Semaphore> }
}
fns! {
    pub fn compute_hmac_sha256_hex(secret: &[u8], payload: &[u8]) -> String { hex::encode(hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, secret), payload).as_ref()) }
    fn kv(k: &str, v: &str) -> Value { json!({"key": k, "value": {"stringValue": v}}) }
    pub fn spawn_audit_sink(cell_id: String, cfg: AuditSinkConfig, http: reqwest::Client, sd: watch::Receiver<bool>) -> Option<(AuditSinkHandle, JoinHandle<()>)> {
        ret_if!(!cfg.is_enabled(), None);
        let (exp, drp) = (Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
        let obj_store = cfg.object_store.as_ref().and_then(|c| ObjectStoreClient::new(c).inspect_err(|e| tracing::error!("audit object store init failed: {e}")).ok());
        let (bs, fm) = (cfg.batch_size, cfg.flush_interval_ms);
        let ctx = Arc::new(SinkCtx { cell_id, cfg, obj_store, http, exported: exp.clone(), dropped: drp.clone(), http_sem: Arc::new(Semaphore::new(8)) });
        let (tx, jh) = spawn_batch_worker(4096, bs, fm, sd, move |b| { let c = ctx.clone(); async move { flush_audit_batch(c, b).await } });
        Some((AuditSinkHandle { tx, exported_total: exp, dropped_total: drp }, jh))
    }
}
impl AuditSinkHandle {
    fns! {
        pub fn try_enqueue(&self, ev: AuditEvent) { when!(self.tx.try_send(ev).is_err() => { self.dropped_total.fetch_add(1, Ordering::Relaxed); }); }
        pub fn exported_total(&self) -> u64 { self.exported_total.load(Ordering::Relaxed) }
        pub fn dropped_total(&self) -> u64 { self.dropped_total.load(Ordering::Relaxed) }
    }
}
afns! {
    async fn deliver_http(ctx: Arc<SinkCtx>, batch: Vec<AuditEvent>, record_ok: bool) {
        let count = batch.len() as u64;
        let webhook = async {
            let url = ctx.cfg.webhook_url.as_ref()?;
            let body = serde_json::to_vec(&json!({"cell_id": &ctx.cell_id, "events": &batch})).unwrap_or_default();
            let sig = ctx.cfg.webhook_secret.as_deref().map(|s| format!("sha256={}", compute_hmac_sha256_hex(s.as_bytes(), &body)));
            for a in 0..3u32 {
                let mut req = ctx.http.post(url).timeout(Duration::from_secs(5)).header("content-type", "application/json").body(body.clone());
                if let Some(ref s) = sig { req = req.header("x-simpledb-signature", s); }
                match req.send().await {
                    Ok(r) if r.status().is_success() => return Some(true),
                    Ok(r) if r.status().is_client_error() && !matches!(r.status().as_u16(), 408 | 429) => return Some(false),
                    _ if a < 2 => tokio::time::sleep(Duration::from_millis(50 << a)).await,
                    _ => {}
                }
            }
            Some(false)
        };
        let otlp = async {
            let ep = ctx.cfg.otlp_logs_endpoint.as_ref()?;
            let url = if ep.ends_with("/v1/logs") { ep.clone() } else { format!("{}/v1/logs", ep.trim_end_matches('/')) };
            let recs: Vec<_> = batch.iter().map(|ev| {
                let mut a = vec![kv("audit.action", &ev.action), kv("audit.actor", &ev.actor), kv("audit.target", &ev.target), kv("audit.outcome", &ev.outcome)];
                if let Some(ref t) = ev.tenant { a.push(kv("db.tenant", t)); }
                json!({
                    "timeUnixNano": (ev.timestamp_unix_ms as u128 * 1_000_000).to_string(),
                    "severityText": if ev.outcome == "denied" { "WARN" } else { "INFO" }, "attributes": a,
                    "body": {"stringValue": format!("{} {} ({})", ev.action, ev.target, ev.detail)}
                })
            }).collect();
            let body = json!({
                "resourceLogs": [{"resource": {"attributes": [kv("service.name", "simpledb"), kv("simpledb.cell_id", &ctx.cell_id)]},
                "scopeLogs": [{"scope": {"name": "simpledb.audit"}, "logRecords": recs}]}]
            });
            Some(ctx.http.post(&url).timeout(Duration::from_secs(5)).json(&body).send().await.is_ok_and(|r| r.status().is_success()))
        };
        let (r_wh, r_otlp) = tokio::join!(webhook, otlp);
        let (mut ok, mut fail) = (0u64, 0u64);
        for r in [r_wh, r_otlp].into_iter().flatten() { if r { ok += 1; } else { fail += 1; } }
        when!(record_ok && ok > 0 => { ctx.exported.fetch_add(count, Ordering::Relaxed); });
        when!(fail > 0 => { ctx.dropped.fetch_add(count * fail, Ordering::Relaxed); });
    }
    async fn flush_audit_batch(ctx: Arc<SinkCtx>, batch: Vec<AuditEvent>) {
        let (count, has_http) = (batch.len() as u64, ctx.cfg.webhook_url.is_some() || ctx.cfg.otlp_logs_endpoint.is_some());
        if let Some(store) = &ctx.obj_store {
            let (ts, pfx) = (Utc::now().format("%Y/%m/%d/%H"), ctx.cfg.object_store_prefix.trim_matches('/'));
            let key = if pfx.is_empty() { format!("{ts}/{}-{}.jsonl", ctx.cell_id, Ulid::new()) } else { format!("{pfx}/{ts}/{}-{}.jsonl", ctx.cell_id, Ulid::new()) };
            let mut jsonl = Vec::with_capacity(batch.len() * 160);
            for ev in &batch { when!(serde_json::to_writer(&mut jsonl, ev).is_ok() => jsonl.push(b'\n')); }
            // SRV-P1-5: Decouple webhook HTTP spawn from durable S3 archival.
            if has_http {
                match ctx.http_sem.clone().try_acquire_owned() {
                    Ok(p) => { let c = ctx.clone(); tokio::spawn(async move { let _p = p; deliver_http(c, batch, false).await; }); }
                    Err(_) => { ctx.dropped.fetch_add(count, Ordering::Relaxed); }
                }
            }
            let ok = store.put(&key, Bytes::from(jsonl)).await.inspect_err(|e| tracing::warn!("audit object store export failed ({key}): {e}")).is_ok();
            (if ok { &ctx.exported } else { &ctx.dropped }).fetch_add(count, Ordering::Relaxed);
        } else if has_http { deliver_http(ctx, batch, true).await; }
        else { ctx.dropped.fetch_add(count, Ordering::Relaxed); }
    }
}
