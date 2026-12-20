use crate::{audit_sink::AuditSinkHandle, truncate_chars};
use dashmap::DashMap;
use parking_lot::Mutex;
use simpledb_common::observability::{
    LatencyHistogram, SQL_LATENCY_BUCKETS_US, normalize_sql_digest,
};
use simpledb_common::{Lsn, NodeRole, config::DiagnosticsConfig, now_unix_ms};
use simpledb_sql::{ExecProfileSummary, StatementDigestRow, StatementStatsProvider};
use std::collections::VecDeque;
use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

struct RingLog<T>(usize, Mutex<VecDeque<T>>);
impl<T: Clone> RingLog<T> {
    fns! {
        fn new(cap: usize) -> Self { Self(cap, Mutex::new(VecDeque::with_capacity(cap.min(256)))) }
        fn push(&self, item: T) { let mut g = self.1.lock(); if g.len() >= self.0 { g.pop_front(); } g.push_back(item); }
        fn recent(&self, limit: usize) -> Vec<T> { self.1.lock().iter().rev().take(limit.max(1)).cloned().collect() }
    }
}

dto! {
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
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub trace_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub digest: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub error: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub peak_mem_bytes: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub scan_rows: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub blocks_skipped_zonemap: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub spill_bytes: Option<u64>,
    }
    pub struct AuditEvent {
        pub timestamp_unix_ms: u64,
        pub action: String,
        pub actor: String,
        pub tenant: Option<String>,
        pub target: String,
        pub outcome: String,
        pub detail: String,
    }
}

struct StatementDigestEntry {
    digest_hex: String,
    template_sql: String,
    tenant: String,
    database: String,
    calls: AtomicU64,
    errors: AtomicU64,
    slow_count: AtomicU64,
    total_us: AtomicU64,
    min_us: AtomicU64,
    max_us: AtomicU64,
    rows_total: AtomicU64,
    last_seen_unix_ms: AtomicU64,
    hist: LatencyHistogram,
    last_trace_id: Mutex<Option<[u8; 32]>>,
}

impl StatementDigestEntry {
    fn new(digest_hash: u64, template_sql: String, tenant: String, database: String) -> Self {
        Self {
            digest_hex: format!("{digest_hash:016x}"),
            template_sql,
            tenant,
            database,
            calls: AtomicU64::new(0),
            errors: AtomicU64::new(0),
            slow_count: AtomicU64::new(0),
            total_us: AtomicU64::new(0),
            min_us: AtomicU64::new(u64::MAX),
            max_us: AtomicU64::new(0),
            rows_total: AtomicU64::new(0),
            last_seen_unix_ms: AtomicU64::new(now_unix_ms()),
            hist: LatencyHistogram::new(SQL_LATENCY_BUCKETS_US),
            last_trace_id: Mutex::new(None),
        }
    }

    fn record(&self, duration_us: u64, rows: u64, ok: bool, is_slow: bool, trace_id: Option<&str>) {
        self.calls.fetch_add(1, Ordering::Relaxed);
        if !ok {
            self.errors.fetch_add(1, Ordering::Relaxed);
        }
        if is_slow {
            self.slow_count.fetch_add(1, Ordering::Relaxed);
        }
        self.total_us.fetch_add(duration_us, Ordering::Relaxed);
        self.min_us.fetch_min(duration_us, Ordering::Relaxed);
        self.max_us.fetch_max(duration_us, Ordering::Relaxed);
        self.rows_total.fetch_add(rows, Ordering::Relaxed);
        self.last_seen_unix_ms
            .store(now_unix_ms(), Ordering::Relaxed);
        self.hist.observe_us(duration_us);
        if let Some(tid) = trace_id
            && let Ok(arr) = <[u8; 32]>::try_from(tid.as_bytes())
        {
            *self.last_trace_id.lock() = Some(arr);
        }
    }

    fn to_row(&self) -> StatementDigestRow {
        let calls = self.calls.load(Ordering::Relaxed);
        let total_us = self.total_us.load(Ordering::Relaxed);
        let min_us = self.min_us.load(Ordering::Relaxed);
        let max_us = self.max_us.load(Ordering::Relaxed);
        let snap = self.hist.snapshot();
        let p95_ms = snap.quantile_us(0.95) / 1000.0;
        let p99_ms = snap.quantile_us(0.99) / 1000.0;
        let total_ms = total_us as f64 / 1000.0;
        let avg_ms = if calls > 0 {
            total_ms / calls as f64
        } else {
            0.0
        };
        StatementDigestRow {
            digest: self.digest_hex.clone(),
            template_sql: self.template_sql.clone(),
            tenant: self.tenant.clone(),
            database: self.database.clone(),
            calls,
            errors: self.errors.load(Ordering::Relaxed),
            slow_count: self.slow_count.load(Ordering::Relaxed),
            total_ms,
            avg_ms,
            min_ms: if min_us == u64::MAX {
                0.0
            } else {
                min_us as f64 / 1000.0
            },
            max_ms: max_us as f64 / 1000.0,
            p95_ms,
            p99_ms,
            rows_total: self.rows_total.load(Ordering::Relaxed),
            last_seen_unix_ms: self.last_seen_unix_ms.load(Ordering::Relaxed),
            last_trace_id: self
                .last_trace_id
                .lock()
                .and_then(|b| std::str::from_utf8(&b).ok().map(str::to_owned)),
        }
    }
}

structs! {
    pub struct DiagnosticsStore {
        slow_query_threshold_ms: AtomicU64,
        slow_queries_total: AtomicU64,
        auth_failures_total: AtomicU64,
        slow_queries: RingLog<SlowQueryRecord>,
        audit_events: RingLog<AuditEvent>,
        audit_sink: Option<AuditSinkHandle>,
        statements: DashMap<u128, StatementDigestEntry>,
        statement_hasher: RandomState,
        max_statement_digests: usize,
    }
}

impl DiagnosticsStore {
    fns! {
        pub fn new(cfg: DiagnosticsConfig) -> Arc<Self> { Self::new_with_sink(cfg, None) }
        pub fn new_with_sink(cfg: DiagnosticsConfig, audit_sink: Option<AuditSinkHandle>) -> Arc<Self> {
            let th = std::env::var("SIMPLEDB_SLOW_QUERY_MS").ok().and_then(|v| v.parse().ok()).unwrap_or(cfg.slow_query_threshold_ms);
            Arc::new(Self {
                slow_query_threshold_ms: AtomicU64::new(th),
                slow_queries_total: AtomicU64::new(0),
                auth_failures_total: AtomicU64::new(0),
                slow_queries: RingLog::new(cfg.max_slow_queries.max(16)),
                audit_events: RingLog::new(cfg.max_audit_events.max(32)),
                audit_sink,
                statements: DashMap::new(),
                statement_hasher: RandomState::new(),
                max_statement_digests: cfg.max_statement_digests.max(64),
            })
        }
        pub fn audit_exported_total(&self) -> u64 { self.audit_sink.as_ref().map_or(0, AuditSinkHandle::exported_total) }
        pub fn audit_dropped_total(&self) -> u64 { self.audit_sink.as_ref().map_or(0, AuditSinkHandle::dropped_total) }
        pub fn slow_query_threshold_ms(&self) -> u64 { self.slow_query_threshold_ms.load(Ordering::Relaxed) }
        pub fn set_slow_query_threshold_ms(&self, ms: u64) { self.slow_query_threshold_ms.store(ms, Ordering::Relaxed); }
        pub fn slow_queries_total(&self) -> u64 { self.slow_queries_total.load(Ordering::Relaxed) }
        pub fn auth_failures_total(&self) -> u64 { self.auth_failures_total.load(Ordering::Relaxed) }
        pub fn recent_slow_queries(&self, n: usize) -> Vec<SlowQueryRecord> { self.slow_queries.recent(n) }
        pub fn recent_audit_events(&self, n: usize) -> Vec<AuditEvent> { self.audit_events.recent(n) }
        #[allow(clippy::too_many_arguments)]
        pub fn maybe_record_slow_query(&self, tenant: &str, database: &str, endpoint: &str, sql: &str, duration_ms: f64, rows: u64, is_write: bool, lsn: Lsn, node_role: NodeRole) -> bool {
            self.maybe_record_slow_query_ex(tenant, database, endpoint, sql, duration_ms, rows, is_write, lsn, node_role, None, None, None, None)
        }
        #[allow(clippy::too_many_arguments)]
        pub fn maybe_record_slow_query_ex(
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
            trace_id: Option<&str>,
            digest: Option<&str>,
            error: Option<&str>,
            profile: Option<&ExecProfileSummary>,
        ) -> bool {
            if duration_ms < self.slow_query_threshold_ms.load(Ordering::Relaxed) as f64 { return false; }
            self.slow_queries_total.fetch_add(1, Ordering::Relaxed);
            let snippet = truncate_chars(sql, 512);
            tracing::warn!(
                target: "simpledb::slow_query",
                tenant,
                database,
                endpoint,
                duration_ms,
                rows,
                is_write,
                lsn,
                trace_id = trace_id.unwrap_or(""),
                digest = digest.unwrap_or(""),
                error = error.unwrap_or(""),
                sql = %snippet,
                "slow query detected"
            );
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
                trace_id: trace_id.map(str::to_owned),
                digest: digest.map(str::to_owned),
                error: error.map(|e| truncate_chars(e, 256)),
                peak_mem_bytes: profile.map(|p| p.peak_mem_bytes),
                scan_rows: profile.map(|p| p.scan_visible_rows),
                blocks_skipped_zonemap: profile.map(|p| p.scan_blocks_skipped_zonemap),
                spill_bytes: profile.map(|p| p.spill_bytes),
            });
            true
        }
        #[inline]
        fn statement_key(&self, tenant: &str, database: &str, template: &str) -> u128 {
            let scope_h = self.statement_hasher.hash_one((tenant, database));
            let sql_h = self.statement_hasher.hash_one(template);
            ((scope_h as u128) << 64) | (sql_h as u128)
        }
        #[allow(clippy::too_many_arguments)]
        pub fn record_statement(
            &self,
            tenant: &str,
            database: &str,
            sql: &str,
            duration_us: u64,
            rows: u64,
            ok: bool,
            is_slow: bool,
            trace_id: Option<&str>,
        ) -> String {
            let (hash, template) = normalize_sql_digest(sql);
            let key = self.statement_key(tenant, database, &template);
            if let Some(entry) = self.statements.get(&key) {
                if entry.tenant == tenant && entry.database == database {
                    entry.record(duration_us, rows, ok, is_slow, trace_id);
                    return entry.digest_hex.clone();
                }
                // Defense-in-depth: never mutate another tenant/database entry on a 128-bit collision.
                return format!("{hash:016x}");
            }
            if self.statements.len() >= self.max_statement_digests {
                let oldest = self
                    .statements
                    .iter()
                    .min_by_key(|e| e.value().last_seen_unix_ms.load(Ordering::Relaxed))
                    .map(|e| *e.key());
                if let Some(old_key) = oldest {
                    self.statements.remove(&old_key);
                }
            }
            let entry = self.statements.entry(key).or_insert_with(|| {
                StatementDigestEntry::new(
                    hash,
                    truncate_chars(&template, 512),
                    tenant.to_owned(),
                    database.to_owned(),
                )
            });
            if entry.tenant == tenant && entry.database == database {
                entry.record(duration_us, rows, ok, is_slow, trace_id);
                entry.digest_hex.clone()
            } else {
                format!("{hash:016x}")
            }
        }
        pub fn top_statements(&self, sort: &str, limit: usize, tenant_filter: Option<&str>) -> Vec<StatementDigestRow> {
            let mut rows: Vec<StatementDigestRow> = self
                .statements
                .iter()
                .filter(|e| tenant_filter.is_none_or(|t| e.value().tenant == t))
                .map(|e| e.value().to_row())
                .collect();
            match sort {
                "calls" => rows.sort_by(|a, b| b.calls.cmp(&a.calls).then_with(|| b.total_ms.total_cmp(&a.total_ms))),
                "errors" => rows.sort_by(|a, b| b.errors.cmp(&a.errors).then_with(|| b.total_ms.total_cmp(&a.total_ms))),
                "max_ms" | "max_us" => rows.sort_by(|a, b| b.max_ms.total_cmp(&a.max_ms)),
                "avg_ms" | "avg_us" => rows.sort_by(|a, b| b.avg_ms.total_cmp(&a.avg_ms)),
                "p99_ms" | "p99_us" => rows.sort_by(|a, b| b.p99_ms.total_cmp(&a.p99_ms)),
                "rows" | "rows_total" => rows.sort_by_key(|a| std::cmp::Reverse(a.rows_total)),
                _ => rows.sort_by(|a, b| b.total_ms.total_cmp(&a.total_ms)),
            }
            rows.truncate(limit.clamp(1, 1000));
            rows
        }
        pub fn reset_statements(&self) -> usize {
            let n = self.statements.len();
            self.statements.clear();
            n
        }
        pub fn remove_tenant(&self, tenant: &str) {
            self.statements.retain(|_, v| v.tenant != tenant);
        }
        pub fn record_audit(&self, action: impl Into<String>, actor: impl Into<String>, tenant: Option<String>, target: impl Into<String>, outcome: impl Into<String>, detail: impl Into<String>) {
            let (action, actor, target, outcome, detail) = (action.into(), actor.into(), target.into(), outcome.into(), truncate_chars(&detail.into(), 1024));
            if outcome == "denied" { self.auth_failures_total.fetch_add(1, Ordering::Relaxed); }
            tracing::info!(target: "simpledb::audit", %action, %actor, ?tenant, %target, %outcome, %detail, "audit event");
            let ev = AuditEvent { timestamp_unix_ms: now_unix_ms(), action, actor, tenant, target, outcome, detail };
            if let Some(ref sink) = self.audit_sink { sink.try_enqueue(ev.clone()); }
            self.audit_events.push(ev);
        }
    }
}

impl StatementStatsProvider for DiagnosticsStore {
    fn snapshot(&self, tenant_filter: Option<&str>, limit: usize) -> Vec<StatementDigestRow> {
        self.top_statements("total_ms", limit, tenant_filter)
    }
}
