use crate::diagnostics::AuditEvent;
use crate::otel::spawn_batch_worker;
use aws_lc_rs::hmac;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use simpledb_common::config::AuditSinkConfig;
use simpledb_storage::ObjectStoreClient;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use ulid::Ulid;
pub fn compute_hmac_sha256_hex(secret: &[u8], payload: &[u8]) -> String {
    hex::encode(hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, secret), payload).as_ref())
}
#[derive(Clone)]
pub struct AuditSinkHandle {
    tx: mpsc::Sender<AuditEvent>,
    exported_total: Arc<AtomicU64>,
    dropped_total: Arc<AtomicU64>,
}
impl AuditSinkHandle {
    pub fn try_enqueue(&self, ev: AuditEvent) {
        if self.tx.try_send(ev).is_err() {
            self.dropped_total.fetch_add(1, Ordering::Relaxed);
        }
    }
    pub fn exported_total(&self) -> u64 {
        self.exported_total.load(Ordering::Relaxed)
    }
    pub fn dropped_total(&self) -> u64 {
        self.dropped_total.load(Ordering::Relaxed)
    }
}
pub fn spawn_audit_sink(
    cell_id: String,
    cfg: AuditSinkConfig,
    http_client: reqwest::Client,
    shutdown_rx: watch::Receiver<bool>,
) -> Option<(AuditSinkHandle, JoinHandle<()>)> {
    if !cfg.is_enabled() {
        return None;
    }
    let (exported_total, dropped_total) =
        (Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
    let obj_store = cfg
        .object_store
        .as_ref()
        .and_then(|osc| {
            ObjectStoreClient::new(osc)
                .map_err(|e| tracing::error!("audit object store init failed: {e}"))
                .ok()
        })
        .map(Arc::new);
    let http_sem = Arc::new(tokio::sync::Semaphore::new(8));
    let (cell_arc, cfg_arc, exp_c, drp_c) = (
        Arc::new(cell_id),
        Arc::new(cfg),
        exported_total.clone(),
        dropped_total.clone(),
    );
    let (tx, jh) = spawn_batch_worker(
        4096,
        cfg_arc.batch_size,
        cfg_arc.flush_interval_ms,
        shutdown_rx,
        move |batch| {
            let (cell, cfg, store, client, exp, drp, sem) = (
                cell_arc.clone(),
                cfg_arc.clone(),
                obj_store.clone(),
                http_client.clone(),
                exp_c.clone(),
                drp_c.clone(),
                http_sem.clone(),
            );
            async move {
                flush_audit_batch(cell, cfg, store, client, batch, exp, drp, sem).await;
            }
        },
    );
    Some((
        AuditSinkHandle {
            tx,
            exported_total,
            dropped_total,
        },
        jh,
    ))
}
#[allow(clippy::too_many_arguments)]
async fn flush_audit_batch(
    cell_id: Arc<String>,
    cfg: Arc<AuditSinkConfig>,
    obj_store: Option<Arc<ObjectStoreClient>>,
    http_client: reqwest::Client,
    batch: Vec<AuditEvent>,
    exported_total: Arc<AtomicU64>,
    dropped_total: Arc<AtomicU64>,
    http_sem: Arc<tokio::sync::Semaphore>,
) {
    let count = batch.len() as u64;
    let has_http = cfg.webhook_url.is_some() || cfg.otlp_logs_endpoint.is_some();
    let has_obj = obj_store.is_some();
    // Decouple slow webhook / OTLP HTTP sinks from durable object-store archival when both are enabled,
    // so an unreachable webhook never stalls S3 audit flushing.
    let http_deliver = |cell_id: Arc<String>,
                        cfg: Arc<AuditSinkConfig>,
                        http_client: reqwest::Client,
                        batch: Vec<AuditEvent>,
                        exported_total: Arc<AtomicU64>,
                        dropped_total: Arc<AtomicU64>,
                        record_success: bool| async move {
        let webhook_fut = async {
            let url = cfg.webhook_url.as_ref()?;
            let payload = serde_json::to_vec(
                &serde_json::json!({ "cell_id": cell_id.as_str(), "events": &batch }),
            )
            .unwrap_or_default();
            let (sig, mut delivered) = (
                cfg.webhook_secret
                    .as_deref()
                    .map(|s| format!("sha256={}", compute_hmac_sha256_hex(s.as_bytes(), &payload))),
                false,
            );
            for attempt in 0..3u32 {
                let mut req = http_client
                    .post(url)
                    .timeout(Duration::from_secs(5))
                    .header("content-type", "application/json")
                    .body(payload.clone());
                if let Some(ref s) = sig {
                    req = req.header("x-simpledb-signature", s);
                }
                match req.send().await {
                    Ok(r) if r.status().is_success() => {
                        delivered = true;
                        break;
                    }
                    Ok(r)
                        if r.status().is_client_error()
                            && !matches!(r.status().as_u16(), 408 | 429) =>
                    {
                        break;
                    }
                    _ => {}
                }
                if attempt < 2 {
                    tokio::time::sleep(Duration::from_millis(50 << attempt)).await;
                }
            }
            Some(delivered)
        };
        let otlp_fut = async {
            let ep = cfg.otlp_logs_endpoint.as_ref()?;
            let url = if ep.ends_with("/v1/logs") {
                ep.clone()
            } else {
                format!("{}/v1/logs", ep.trim_end_matches('/'))
            };
            let records: Vec<_> = batch.iter().map(|ev| { let mut attrs = vec![
                serde_json::json!({"key":"audit.action","value":{"stringValue":ev.action}}), serde_json::json!({"key":"audit.actor","value":{"stringValue":ev.actor}}),
                serde_json::json!({"key":"audit.target","value":{"stringValue":ev.target}}), serde_json::json!({"key":"audit.outcome","value":{"stringValue":ev.outcome}}),
                ]; if let Some(ref t) = ev.tenant { attrs.push(serde_json::json!({"key":"db.tenant","value":{"stringValue":t}})); }
                serde_json::json!({ "timeUnixNano": (ev.timestamp_unix_ms as u128 * 1_000_000).to_string(), "severityText": if ev.outcome == "denied" { "WARN" } else { "INFO" }, "body": {"stringValue": format!("{} {} ({})", ev.action, ev.target, ev.detail)}, "attributes": attrs })
                }).collect();
            let body = serde_json::json!({ "resourceLogs": [{ "resource": { "attributes": [{"key":"service.name","value":{"stringValue":"simpledb"}},{"key":"simpledb.cell_id","value":{"stringValue":cell_id.as_str()}}] }, "scopeLogs": [{ "scope": {"name":"simpledb.audit"}, "logRecords": records }] }] });
            Some(
                http_client
                    .post(&url)
                    .timeout(Duration::from_secs(5))
                    .json(&body)
                    .send()
                    .await
                    .is_ok_and(|r| r.status().is_success()),
            )
        };
        let (r_wh, r_otlp) = tokio::join!(webhook_fut, otlp_fut);
        let (mut ok, mut fail) = (0u64, 0u64);
        for res in [r_wh, r_otlp].into_iter().flatten() {
            if res {
                ok += 1;
            } else {
                fail += 1;
            }
        }
        if record_success && ok > 0 {
            exported_total.fetch_add(count, Ordering::Relaxed);
        }
        if fail > 0 {
            dropped_total.fetch_add(count * fail, Ordering::Relaxed);
        }
    };
    if has_obj {
        let store = obj_store.as_deref().unwrap();
        let (now, prefix): (DateTime<Utc>, _) =
            (Utc::now(), cfg.object_store_prefix.trim_matches('/'));
        let key = if prefix.is_empty() {
            format!(
                "{}/{cell_id}-{}.jsonl",
                now.format("%Y/%m/%d/%H"),
                Ulid::new()
            )
        } else {
            format!(
                "{prefix}/{}/{cell_id}-{}.jsonl",
                now.format("%Y/%m/%d/%H"),
                Ulid::new()
            )
        };
        let mut jsonl = Vec::with_capacity(batch.len() * 160);
        for ev in &batch {
            if serde_json::to_writer(&mut jsonl, ev).is_ok() {
                jsonl.push(b'\n');
            }
        }
        // BUG-86: await HTTP delivery alongside object store put (no detached spawn dropped on shutdown).
        let obj_fut = async {
            if store
                .put(&key, Bytes::from(jsonl))
                .await
                .inspect_err(|e| tracing::warn!("audit object store export failed ({key}): {e}"))
                .is_ok()
            {
                exported_total.fetch_add(count, Ordering::Relaxed);
            } else {
                dropped_total.fetch_add(count, Ordering::Relaxed);
            }
        };
        let http_fut = async {
            if has_http {
                match http_sem.try_acquire_owned() {
                    Ok(_permit) => {
                        http_deliver(
                            cell_id.clone(),
                            cfg.clone(),
                            http_client,
                            batch.clone(),
                            exported_total.clone(),
                            dropped_total.clone(),
                            false,
                        )
                        .await;
                    }
                    Err(_) => {
                        dropped_total.fetch_add(count, Ordering::Relaxed);
                    }
                }
            }
        };
        tokio::join!(obj_fut, http_fut);
    } else if has_http {
        http_deliver(
            cell_id,
            cfg,
            http_client,
            batch,
            exported_total,
            dropped_total,
            true,
        )
        .await;
    } else {
        dropped_total.fetch_add(count, Ordering::Relaxed);
    }
}
