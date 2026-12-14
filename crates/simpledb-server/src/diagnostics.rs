use crate::audit_sink::AuditSinkHandle;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use simpledb_common::config::DiagnosticsConfig;
use simpledb_common::{Lsn, NodeRole, now_unix_ms};
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
fn truncate_sql(sql: &str, max_chars: usize) -> String {
    match sql.char_indices().nth(max_chars) {
        Some((idx, _)) => format!("{}...", &sql[..idx]),
        None => sql.to_string(),
    }
}
struct RingLog<T> {
    cap: usize,
    buf: Mutex<VecDeque<T>>,
}
impl<T: Clone> RingLog<T> {
    fn new(cap: usize) -> Self {
        Self {
            cap,
            buf: Mutex::new(VecDeque::with_capacity(cap.min(256))),
        }
    }
    fn push(&self, item: T) {
        let mut g = self.buf.lock();
        if g.len() >= self.cap {
            g.pop_front();
        }
        g.push_back(item);
    }
    fn recent(&self, limit: usize) -> Vec<T> {
        self.buf
            .lock()
            .iter()
            .rev()
            .take(limit.max(1))
            .cloned()
            .collect()
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SlowQueryRecord {
    pub timestamp_unix_ms: u64,
    pub tenant: String,
    pub database: String,
    pub endpoint: String,
    pub sql: String,
    pub duration_ms: f64,
    pub rows: u64,
    pub is_write: bool,
    pub lsn: Lsn,
    pub node_role: NodeRole,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuditEvent {
    pub timestamp_unix_ms: u64,
    pub action: String,
    pub actor: String,
    pub tenant: Option<String>,
    pub target: String,
    pub outcome: String,
    pub detail: String,
}
pub struct DiagnosticsStore {
    slow_query_threshold_ms: AtomicU64,
    slow_queries_total: AtomicU64,
    auth_failures_total: AtomicU64,
    slow_queries: RingLog<SlowQueryRecord>,
    audit_events: RingLog<AuditEvent>,
    audit_sink: Option<AuditSinkHandle>,
}
impl DiagnosticsStore {
    pub fn new(cfg: DiagnosticsConfig) -> Arc<Self> {
        Self::new_with_sink(cfg, None)
    }
    pub fn new_with_sink(cfg: DiagnosticsConfig, audit_sink: Option<AuditSinkHandle>) -> Arc<Self> {
        let env_th = std::env::var("SIMPLEDB_SLOW_QUERY_MS")
            .ok()
            .and_then(|v| v.parse().ok());
        Arc::new(Self {
            slow_query_threshold_ms: AtomicU64::new(env_th.unwrap_or(cfg.slow_query_threshold_ms)),
            slow_queries_total: AtomicU64::new(0),
            auth_failures_total: AtomicU64::new(0),
            slow_queries: RingLog::new(cfg.max_slow_queries.max(16)),
            audit_events: RingLog::new(cfg.max_audit_events.max(32)),
            audit_sink,
        })
    }
    pub fn audit_exported_total(&self) -> u64 {
        self.audit_sink
            .as_ref()
            .map_or(0, AuditSinkHandle::exported_total)
    }
    pub fn audit_dropped_total(&self) -> u64 {
        self.audit_sink
            .as_ref()
            .map_or(0, AuditSinkHandle::dropped_total)
    }
    pub fn slow_query_threshold_ms(&self) -> u64 {
        self.slow_query_threshold_ms.load(Ordering::Relaxed)
    }
    pub fn set_slow_query_threshold_ms(&self, ms: u64) {
        self.slow_query_threshold_ms.store(ms, Ordering::Relaxed);
    }
    pub fn slow_queries_total(&self) -> u64 {
        self.slow_queries_total.load(Ordering::Relaxed)
    }
    pub fn auth_failures_total(&self) -> u64 {
        self.auth_failures_total.load(Ordering::Relaxed)
    }
    pub fn recent_slow_queries(&self, limit: usize) -> Vec<SlowQueryRecord> {
        self.slow_queries.recent(limit)
    }
    pub fn recent_audit_events(&self, limit: usize) -> Vec<AuditEvent> {
        self.audit_events.recent(limit)
    }
    #[allow(clippy::too_many_arguments)]
    pub fn maybe_record_slow_query(
        &self,
        tenant: &str,
        database: &str,
        endpoint: &str,
        sql: &str,
        duration_ms: f64,
        rows: u64,
        is_write: bool,
        lsn: Lsn,
        node_role: NodeRole,
    ) {
        if duration_ms < self.slow_query_threshold_ms.load(Ordering::Relaxed) as f64 {
            return;
        }
        self.slow_queries_total.fetch_add(1, Ordering::Relaxed);
        let snippet = truncate_sql(sql, 512);
        tracing::warn!(target: "simpledb::slow_query", tenant, database, endpoint, duration_ms, rows, is_write, lsn, sql = %snippet, "slow query detected");
        self.slow_queries.push(SlowQueryRecord {
            timestamp_unix_ms: now_unix_ms(),
            tenant: tenant.into(),
            database: database.into(),
            endpoint: endpoint.into(),
            sql: snippet,
            duration_ms,
            rows,
            is_write,
            lsn,
            node_role,
        });
    }
    pub fn record_audit(
        &self,
        action: impl Into<String>,
        actor: impl Into<String>,
        tenant: Option<String>,
        target: impl Into<String>,
        outcome: impl Into<String>,
        detail: impl Into<String>,
    ) {
        let (action, actor, target, outcome, detail) = (
            action.into(),
            actor.into(),
            target.into(),
            outcome.into(),
            truncate_sql(&detail.into(), 1024),
        );
        if outcome == "denied" {
            self.auth_failures_total.fetch_add(1, Ordering::Relaxed);
        }
        tracing::info!(target: "simpledb::audit", %action, %actor, ?tenant, %target, %outcome, %detail, "audit event");
        let ev = AuditEvent {
            timestamp_unix_ms: now_unix_ms(),
            action,
            actor,
            tenant,
            target,
            outcome,
            detail,
        };
        if let Some(ref sink) = self.audit_sink {
            sink.try_enqueue(ev.clone());
        }
        self.audit_events.push(ev);
    }
}
