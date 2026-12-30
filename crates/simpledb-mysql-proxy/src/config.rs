use crate::upstream::UpstreamClient;
use axum::{Router, extract::State, http::StatusCode, routing::get};
use serde::{Deserialize, Serialize};
use serde_json::json;
use simpledb_common::config::{ClientTlsConfig, TlsConfig, redact_storage_uri};
use simpledb_common::observability::{
    LatencyHistogram, MetricType, PromWriter, format_traceparent_bytes, new_span_id_bytes,
    new_trace_id_bytes, next_trace_rand_u64, parse_traceparent_bytes,
};
use simpledb_common::{DEFAULT_DATABASE, DEFAULT_TENANT_SLUG, Durability, ReadPreference, now_unix_nanos};
use std::fmt::{self, Display};
use std::net::SocketAddr;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering::Relaxed},
};
use std::time::{Duration, Instant};
use thiserror::Error;
use tokio::{net::TcpListener, sync::{mpsc, watch}, task::JoinHandle};

pub const DEFAULT_SERVER_VERSION: &str = concat!("8.4.4-SimpleDB-", env!("CARGO_PKG_VERSION"));
pub const MAX_ALLOWED_PACKET_CAP: usize = 1024 * 1024 * 1024;
pub type ProxyResult<T> = Result<T, ProxyError>;
use ProxyError as E;

macro_rules! ensure {
    ($c:expr, $e:expr) => {
        if !$c {
            return Err($e);
        }
    };
}
pub(crate) use ensure;

macro_rules! def_cfg {
    (pub struct $n:ident { $(pub $f:ident : $t:ty = $d:expr),* $(,)? }) => {
        #[derive(Debug, Clone, Serialize, Deserialize)]
        #[serde(default)]
        pub struct $n { $(pub $f: $t),* }
        impl Default for $n { fn default() -> Self { Self { $($f: $d),* } } }
    };
}

#[derive(Debug, Error)]
pub enum ProxyError {
    #[error("I/O: {0}")]
    Io(#[from] std::io::Error),
    #[error("MySQL ({code} #{sql_state}): {message}")]
    Mysql {
        code: u16,
        sql_state: String,
        message: String,
        fatal: bool,
        kind: Option<Box<str>>,
        statement_index: Option<usize>,
    },
    #[error("connection closed")]
    ConnectionClosed,
}
impl ProxyError {
    pub fn cfg(m: impl Display) -> Self {
        Self::mysql(1105, "HY000", m.to_string())
    }
    pub fn proto(m: impl Display) -> Self {
        Self::fatal(1047, "08S01", m.to_string())
    }
    pub fn tx(m: impl Display) -> Self {
        Self::mysql(2013, "08S01", m.to_string())
    }
    pub fn mysql(c: u16, s: &str, m: impl Into<String>) -> Self {
        Self::Mysql {
            code: c,
            sql_state: s.into(),
            message: m.into(),
            fatal: false,
            kind: None,
            statement_index: None,
        }
    }
    pub fn mysql_with_kind(
        c: u16,
        s: &str,
        m: impl Into<String>,
        kind: Option<String>,
        statement_index: Option<usize>,
    ) -> Self {
        Self::Mysql {
            code: c,
            sql_state: s.into(),
            message: m.into(),
            fatal: false,
            kind: kind.map(String::into_boxed_str),
            statement_index,
        }
    }
    pub fn fatal(c: u16, s: &str, m: impl Into<String>) -> Self {
        Self::Mysql {
            code: c,
            sql_state: s.into(),
            message: m.into(),
            fatal: true,
            kind: None,
            statement_index: None,
        }
    }
    pub fn fatal_with_kind(c: u16, s: &str, m: impl Into<String>, kind: &str) -> Self {
        Self::Mysql {
            code: c,
            sql_state: s.into(),
            message: m.into(),
            fatal: true,
            kind: Some(kind.into()),
            statement_index: None,
        }
    }
    pub fn error_kind(&self) -> Option<&str> {
        match self {
            Self::Mysql { kind, .. } => kind.as_deref(),
            _ => None,
        }
    }
    pub fn is_kind(&self, expected: &str) -> bool {
        self.error_kind()
            .is_some_and(|k| k.eq_ignore_ascii_case(expected))
    }
    pub fn statement_index(&self) -> Option<usize> {
        match self {
            Self::Mysql {
                statement_index, ..
            } => *statement_index,
            _ => None,
        }
    }
    pub fn denied(m: impl Into<String>) -> Self {
        Self::mysql(1045, "28000", m)
    }
    pub fn syntax(m: impl Into<String>) -> Self {
        Self::mysql(1064, "42000", m)
    }
    pub fn too_large(max: usize) -> Self {
        Self::fatal_with_kind(
            1153,
            "08S01",
            format!("Packet > {max}"),
            "payload_too_large",
        )
    }
    pub fn is_fatal(&self) -> bool {
        matches!(
            self,
            Self::Io(_) | Self::ConnectionClosed | Self::Mysql { fatal: true, .. }
        )
    }
    pub fn to_mysql_err(&self) -> (u16, String, String) {
        match self {
            Self::Mysql {
                code,
                sql_state,
                message,
                ..
            } => (*code, normalize_sql_state(sql_state), message.clone()),
            Self::Io(e) => (2013, "08S01".into(), e.to_string()),
            Self::ConnectionClosed => (2006, "08S01".into(), "MySQL server has gone away".into()),
        }
    }
}

pub fn normalize_sql_state(raw: &str) -> String {
    let s: String = raw
        .chars()
        .filter(char::is_ascii_alphanumeric)
        .take(5)
        .collect();
    if s.len() == 5 {
        s.to_ascii_uppercase()
    } else {
        "HY000".into()
    }
}

#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct StaticUserEntry {
    pub username: String,
    pub password: String,
    pub tenant: String,
    pub api_key: Option<String>,
    pub default_database: Option<String>,
    pub read_preference: Option<ReadPreference>,
}
impl fmt::Debug for StaticUserEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "StaticUser({}, {})", self.username, self.tenant)
    }
}

def_cfg! {
    pub struct MysqlProxyConfig {
        pub listen: SocketAddr = "127.0.0.1:3306".parse().unwrap(),
        pub admin_listen: Option<SocketAddr> = None,
        pub upstream_url: String = "http://127.0.0.1:8000".into(),
        pub replica_urls: Vec<String> = Vec::new(),
        pub require_native: bool = false,
        pub default_tenant: String = DEFAULT_TENANT_SLUG.into(),
        pub default_database: String = DEFAULT_DATABASE.into(),
        pub default_user_aliases: Vec<String> = vec!["root".into()],
        pub read_preference: ReadPreference = ReadPreference::Auto,
        pub durability: Durability = Durability::Sync,
        pub tls: Option<TlsConfig> = None,
        pub require_tls: bool = false,
        pub allow_cleartext_without_tls: bool = false,
        pub static_users_only: bool = false,
        pub upstream_tls: Option<ClientTlsConfig> = None,
        pub rsa_private_key_path: Option<String> = None,
        pub users_file: Option<String> = None,
        pub static_users: Vec<StaticUserEntry> = Vec::new(),
        pub max_connections: u32 = 4096,
        pub max_allowed_packet: usize = 64 * 1024 * 1024,
        pub max_prepared_stmts_per_conn: usize = 256,
        pub max_open_cursors_per_conn: usize = 16,
        pub max_buffered_cursor_bytes_per_conn: usize = 64 * 1024 * 1024,
        pub max_buffered_cursor_bytes_global: usize = 256 * 1024 * 1024,
        pub cursor_idle_timeout_secs: u64 = 120,
        pub max_multi_statements: usize = 4096,
        pub max_user_vars: usize = 256,
        pub max_user_vars_bytes: usize = 4 * 1024 * 1024,
        pub max_upstream_response_bytes: usize = 64 * 1024 * 1024,
        pub idle_timeout_secs: u64 = 28_800,
        pub net_read_timeout_secs: u64 = 30,
        pub net_write_timeout_secs: u64 = 60,
        pub request_timeout_secs: u64 = 60,
        pub server_version: String = DEFAULT_SERVER_VERSION.into(),
        pub local_infile: bool = true,
        pub eager_sql_session: bool = false,
        pub slow_query_threshold_ms: u64 = 100,
        pub log_format: String = "text".into(),
        pub log_level: String = "info".into(),
        pub otlp_traces_endpoint: Option<String> = None,
        pub otel_service_name: String = "simpledb-mysql-proxy".into(),
        pub otel_sample_ratio: f64 = 1.0,
    }
}
impl MysqlProxyConfig {
    pub fn load_from_json_file(p: &str) -> ProxyResult<Self> {
        serde_json::from_str(&std::fs::read_to_string(p).map_err(E::cfg)?).map_err(E::cfg)
    }
    pub fn validate(&self) -> ProxyResult<()> {
        for u in std::iter::once(&self.upstream_url).chain(&self.replica_urls) {
            let trimmed = u.trim();
            let parsed = reqwest::Url::parse(trimmed)
                .map_err(|_| E::cfg(format!("invalid URL: '{}'", redact_storage_uri(trimmed))))?;
            let ok = matches!(parsed.scheme(), "http" | "https") && parsed.has_host();
            ensure!(
                ok,
                E::cfg(format!("invalid URL: '{}'", redact_storage_uri(trimmed)))
            );
        }
        let tls_ok = !self.require_tls || self.tls.is_some();
        ensure!(tls_ok, E::cfg("require_tls needs TLS"));
        ensure!(
            !self.server_version.is_empty() && !self.server_version.contains('\0'),
            E::cfg("invalid server_version")
        );
        let ok = self.max_connections > 0
            && (1024..=MAX_ALLOWED_PACKET_CAP).contains(&self.max_allowed_packet)
            && self.max_open_cursors_per_conn > 0
            && self.max_buffered_cursor_bytes_per_conn > 0
            && self.max_buffered_cursor_bytes_global > 0
            && self.cursor_idle_timeout_secs > 0
            && self.max_multi_statements > 0
            && self.max_upstream_response_bytes >= 4096;
        ensure!(ok, E::cfg("invalid limits"));
        Ok(())
    }
    pub fn resolve_tenant_for_user(&self, user: &str) -> String {
        let t = user.trim();
        let def = t.is_empty()
            || self
                .default_user_aliases
                .iter()
                .any(|a| a.eq_ignore_ascii_case(t));
        if def {
            self.default_tenant.clone()
        } else {
            t.into()
        }
    }
}

// 0:conn_tot 1:conn_act 2:auth_fail 3:txt_ok 4:txt_err 5:bin_ok 6:bin_err 7:prep_act 8:dur_us
pub struct ProxyMetrics {
    started_at: Instant,
    pub active_transactions: AtomicU64,
    pub active_sessions: AtomicU64,
    pub slow_queries_total: AtomicU64,
    pub rejected_max_connections: AtomicU64,
    pub rejected_pre_auth: AtomicU64,
    pub upstream_retries_total: AtomicU64,
    pub generation_mismatches_total: AtomicU64,
    pub otel_spans_exported: Arc<AtomicU64>,
    pub otel_spans_dropped: Arc<AtomicU64>,
    pub(crate) query_hist: [LatencyHistogram; 2],    // 0: text, 1: binary
    pub(crate) upstream_hist: [LatencyHistogram; 4], // 0: query, 1: tx_batch, 2: tx_ctrl, 3: other
    // 0:auth 1:syntax 2:protocol 3:upstream 4:generation_mismatch 5:timeout 6:other
    pub(crate) errors: [AtomicU64; 7],
    pub(crate) c: [AtomicU64; 9],
}
impl Default for ProxyMetrics {
    fn default() -> Self {
        Self {
            started_at: Instant::now(),
            active_transactions: 0.into(),
            active_sessions: 0.into(),
            slow_queries_total: 0.into(),
            rejected_max_connections: 0.into(),
            rejected_pre_auth: 0.into(),
            upstream_retries_total: 0.into(),
            generation_mismatches_total: 0.into(),
            otel_spans_exported: Arc::new(AtomicU64::new(0)),
            otel_spans_dropped: Arc::new(AtomicU64::new(0)),
            query_hist: [LatencyHistogram::new_sql(), LatencyHistogram::new_sql()],
            upstream_hist: [
                LatencyHistogram::new_sql(),
                LatencyHistogram::new_sql(),
                LatencyHistogram::new_sql(),
                LatencyHistogram::new_sql(),
            ],
            errors: Default::default(),
            c: Default::default(),
        }
    }
}
fn atomic_saturating_sub(a: &AtomicU64, n: u64) {
    let mut cur = a.load(Relaxed);
    while let Err(next) = a.compare_exchange_weak(cur, cur.saturating_sub(n), Relaxed, Relaxed) {
        cur = next;
    }
}

impl ProxyMetrics {
    pub fn add(&self, i: usize, n: u64) {
        self.c[i].fetch_add(n, Relaxed);
    }
    pub fn sub(&self, i: usize, n: u64) {
        atomic_saturating_sub(&self.c[i], n);
    }
    pub fn dec_active_tx(&self) {
        atomic_saturating_sub(&self.active_transactions, 1);
    }
    pub fn inc_active_session(&self) {
        self.active_sessions.fetch_add(1, Relaxed);
    }
    pub fn dec_active_session(&self) {
        atomic_saturating_sub(&self.active_sessions, 1);
    }
    pub fn get(&self, i: usize) -> u64 {
        self.c[i].load(Relaxed)
    }
    pub fn record_query(&self, bin: bool, ok: bool, us: u64) {
        self.add(8, us);
        self.add(3 + usize::from(bin) * 2 + usize::from(!ok), 1);
        self.query_hist[usize::from(bin)].observe_us(us);
    }
    pub fn record_slow_query(&self) {
        self.slow_queries_total.fetch_add(1, Relaxed);
    }
    pub fn record_upstream(&self, path: &str, us: u64) {
        let idx = match path {
            "/v1/query" => 0,
            "/v1/tx/batch" => 1,
            "/v1/tx/begin" | "/v1/tx/commit" | "/v1/tx/rollback" => 2,
            _ => 3,
        };
        self.upstream_hist[idx].observe_us(us);
    }
    pub fn record_error(&self, err: &ProxyError) {
        let idx = if err.is_kind(simpledb_common::ERROR_KIND_GENERATION_MISMATCH) {
            self.generation_mismatches_total.fetch_add(1, Relaxed);
            4
        } else {
            match err {
                ProxyError::Mysql {
                    code: 1045 | 1044, ..
                } => 0,
                ProxyError::Mysql {
                    code: 1064 | 1065, ..
                } => 1,
                ProxyError::Mysql {
                    code: 1047 | 1153, ..
                } => 2,
                ProxyError::Mysql {
                    code: 1205 | 3024, ..
                } => 5,
                ProxyError::Mysql {
                    code: 2006 | 2013 | 1180 | 1290 | 1226,
                    ..
                }
                | ProxyError::Io(_)
                | ProxyError::ConnectionClosed => 3,
                _ => 6,
            }
        };
        self.errors[idx].fetch_add(1, Relaxed);
    }
    pub fn render_mysql_statistics(&self) -> String {
        let (up, act) = (self.started_at.elapsed().as_secs(), self.get(1));
        let q: u64 = (3..=6).map(|i| self.get(i)).sum();
        let slow = self.slow_queries_total.load(Relaxed);
        let avg = q as f64 / up.max(1) as f64;
        format!(
            "Uptime: {up}  Threads: {act}  Questions: {q}  Slow queries: {slow}  Opens: 0  Flush tables: 0  Open tables: 0  Queries per second avg: {avg:.3}"
        )
    }
    pub fn render_prometheus(&self) -> String {
        let mut pw = PromWriter::with_capacity(4096);
        pw.write_u64("simpledb_mysql_proxy_build_info", MetricType::Gauge, "SimpleDB MySQL Proxy build version.", &[("version", env!("CARGO_PKG_VERSION"))], 1);
        pw.write_u64("simpledb_mysql_proxy_uptime_seconds", MetricType::Gauge, "Seconds since MySQL proxy started.", &[], self.started_at.elapsed().as_secs());
        pw.write_u64("simpledb_mysql_proxy_connections_total", MetricType::Counter, "Total accepted MySQL client TCP connections.", &[], self.get(0));
        pw.write_u64("simpledb_mysql_proxy_connections_active", MetricType::Gauge, "Current active MySQL client connections.", &[], self.get(1));
        pw.write_u64("simpledb_mysql_proxy_auth_failures_total", MetricType::Counter, "Total failed MySQL client handshakes/authentications.", &[], self.get(2));
        pw.write_u64("simpledb_mysql_proxy_queries_total", MetricType::Counter, "Total MySQL queries by wire protocol and outcome.", &[("protocol", "text"), ("status", "ok")], self.get(3));
        pw.write_u64("simpledb_mysql_proxy_queries_total", MetricType::Counter, "Total MySQL queries by wire protocol and outcome.", &[("protocol", "text"), ("status", "err")], self.get(4));
        pw.write_u64("simpledb_mysql_proxy_queries_total", MetricType::Counter, "Total MySQL queries by wire protocol and outcome.", &[("protocol", "binary"), ("status", "ok")], self.get(5));
        pw.write_u64("simpledb_mysql_proxy_queries_total", MetricType::Counter, "Total MySQL queries by wire protocol and outcome.", &[("protocol", "binary"), ("status", "err")], self.get(6));
        pw.write_u64("simpledb_mysql_proxy_prepared_statements_active", MetricType::Gauge, "Current active server-side prepared statements.", &[], self.get(7));
        pw.write_f64("simpledb_mysql_proxy_query_duration_seconds_total", MetricType::Counter, "Cumulative MySQL query latency in seconds.", &[], self.get(8) as f64 / 1e6);
        pw.write_u64("simpledb_mysql_proxy_active_transactions", MetricType::Gauge, "Current active interactive transactions.", &[], self.active_transactions.load(Relaxed));
        pw.write_u64("simpledb_mysql_proxy_active_sessions", MetricType::Gauge, "Current active upstream SQL sessions.", &[], self.active_sessions.load(Relaxed));
        pw.write_u64("simpledb_mysql_proxy_slow_queries_total", MetricType::Counter, "Total MySQL queries exceeding slow_query_threshold_ms.", &[], self.slow_queries_total.load(Relaxed));
        pw.write_u64("simpledb_mysql_proxy_connections_rejected_total", MetricType::Counter, "Total connections rejected by proxy admission limits.", &[("reason", "max_connections")], self.rejected_max_connections.load(Relaxed));
        pw.write_u64("simpledb_mysql_proxy_connections_rejected_total", MetricType::Counter, "Total connections rejected by proxy admission limits.", &[("reason", "pre_auth")], self.rejected_pre_auth.load(Relaxed));
        pw.write_u64("simpledb_mysql_proxy_upstream_retries_total", MetricType::Counter, "Total upstream replica/endpoint retry attempts.", &[], self.upstream_retries_total.load(Relaxed));
        pw.write_u64("simpledb_mysql_proxy_generation_mismatches_total", MetricType::Counter, "Total Native cluster generation mismatch rejections.", &[], self.generation_mismatches_total.load(Relaxed));
        pw.write_u64("simpledb_mysql_proxy_otel_spans_exported_total", MetricType::Counter, "Total OTLP spans exported by MySQL proxy.", &[], self.otel_spans_exported.load(Relaxed));
        pw.write_u64("simpledb_mysql_proxy_otel_spans_dropped_total", MetricType::Counter, "Total OTLP spans dropped by MySQL proxy.", &[], self.otel_spans_dropped.load(Relaxed));

        let err_cats = ["auth", "syntax", "protocol", "upstream", "generation_mismatch", "timeout", "other"];
        for (i, cat) in err_cats.iter().enumerate() {
            let v = self.errors[i].load(Relaxed);
            if v > 0 {
                pw.write_u64("simpledb_mysql_proxy_errors_total", MetricType::Counter, "Total MySQL proxy errors by category.", &[("category", cat)], v);
            }
        }
        for (i, proto) in [(0usize, "text"), (1, "binary")] {
            let snap = self.query_hist[i].snapshot();
            if snap.count > 0 {
                pw.write_histogram("simpledb_mysql_proxy_query_duration_seconds", "MySQL proxy query latency distribution in seconds.", &[("protocol", proto)], &snap);
            }
        }
        for (i, ep) in [(0usize, "query"), (1, "tx_batch"), (2, "tx_ctrl"), (3, "other")] {
            let snap = self.upstream_hist[i].snapshot();
            if snap.count > 0 {
                pw.write_histogram("simpledb_mysql_proxy_upstream_duration_seconds", "Upstream SimpleDB HTTP call latency distribution in seconds.", &[("endpoint", ep)], &snap);
            }
        }
        pw.finish()
    }
}

#[derive(Clone)]
pub(crate) struct ProxyTraceCtx {
    trace_id: [u8; 32],
    parent_span_id: Option<[u8; 16]>,
    span_id: [u8; 16],
    pub sampled: bool,
    pub start_unix_nanos: u64,
    pub start_instant: Instant,
}
impl ProxyTraceCtx {
    pub fn from_optional_traceparent(raw: Option<&str>, sample_ratio: f64, wall: bool) -> Self {
        let parsed = raw.and_then(parse_traceparent_bytes);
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
            start_instant: Instant::now(),
        }
    }
    pub fn trace_id_str(&self) -> &str {
        std::str::from_utf8(&self.trace_id).unwrap()
    }
    pub fn span_id_str(&self) -> &str {
        std::str::from_utf8(&self.span_id).unwrap()
    }
    pub fn parent_span_id_str(&self) -> Option<&str> {
        self.parent_span_id.as_ref().map(|b| std::str::from_utf8(b).unwrap())
    }
    pub fn child_traceparent(&self) -> String {
        let bytes = format_traceparent_bytes(&self.trace_id, &self.span_id, self.sampled);
        String::from_utf8(bytes.to_vec()).unwrap()
    }
}

struct ProxySpanRecord {
    trace_id: String,
    span_id: String,
    parent_span_id: Option<String>,
    name: &'static str,
    start_unix_nanos: u64,
    end_unix_nanos: u64,
    status_ok: bool,
    attributes: Vec<(&'static str, String)>,
}

#[derive(Clone)]
pub(crate) struct ProxyOtelTracer {
    tx: Option<mpsc::Sender<ProxySpanRecord>>,
    sample_ratio: f64,
    dropped: Arc<AtomicU64>,
}

impl ProxyOtelTracer {
    pub fn spawn(
        cfg: &MysqlProxyConfig,
        metrics: &ProxyMetrics,
        mut sd: watch::Receiver<bool>,
    ) -> (Self, Option<JoinHandle<()>>) {
        let Some(ref ep) = cfg.otlp_traces_endpoint else {
            return (
                Self {
                    tx: None,
                    sample_ratio: 1.0,
                    dropped: metrics.otel_spans_dropped.clone(),
                },
                None,
            );
        };
        let url = if ep.ends_with("/v1/traces") {
            ep.clone()
        } else {
            format!("{}/v1/traces", ep.trim_end_matches('/'))
        };
        let svc = cfg.otel_service_name.clone();
        let exported = metrics.otel_spans_exported.clone();
        let dropped = metrics.otel_spans_dropped.clone();
        let dropped_bg = dropped.clone();
        let cli = reqwest::Client::builder()
            .use_rustls_tls()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap_or_default();
        let (tx, mut rx) = mpsc::channel::<ProxySpanRecord>(4096);
        let h = tokio::spawn(async move {
            let mut tk = tokio::time::interval(Duration::from_millis(200));
            tk.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut buf = Vec::with_capacity(64);
            while !*sd.borrow() {
                tokio::select! {
                    item = rx.recv() => match item {
                        Some(x) => {
                            buf.push(x);
                            while buf.len() < 128 {
                                let Ok(n) = rx.try_recv() else { break };
                                buf.push(n);
                            }
                            if buf.len() >= 128 {
                                flush_proxy_spans(&cli, &url, &svc, std::mem::take(&mut buf), &exported, &dropped_bg).await;
                            }
                        }
                        None => break,
                    },
                    _ = tk.tick() => if !buf.is_empty() {
                        flush_proxy_spans(&cli, &url, &svc, std::mem::take(&mut buf), &exported, &dropped_bg).await;
                    },
                    _ = sd.changed() => if *sd.borrow() { break },
                }
            }
            while let Ok(x) = rx.try_recv() {
                buf.push(x);
            }
            if !buf.is_empty() {
                flush_proxy_spans(&cli, &url, &svc, buf, &exported, &dropped_bg).await;
            }
        });
        (
            Self {
                tx: Some(tx),
                sample_ratio: cfg.otel_sample_ratio.clamp(0.0, 1.0),
                dropped,
            },
            Some(h),
        )
    }

    pub fn is_enabled(&self) -> bool {
        self.tx.is_some()
    }
    pub fn sample_ratio(&self) -> f64 {
        self.sample_ratio
    }
    pub fn record(
        &self,
        tc: &ProxyTraceCtx,
        name: &'static str,
        status_ok: bool,
        is_slow: bool,
        attrs: impl FnOnce() -> Vec<(&'static str, String)>,
    ) {
        let Some(ref tx) = self.tx else { return };
        if !tc.sampled && status_ok && !is_slow {
            return;
        }
        let elapsed = tc.start_instant.elapsed().as_nanos() as u64;
        let (start_ns, end_ns) = if tc.start_unix_nanos > 0 {
            (tc.start_unix_nanos, tc.start_unix_nanos.saturating_add(elapsed))
        } else {
            let end = now_unix_nanos();
            (end.saturating_sub(elapsed), end)
        };
        if tx
            .try_send(ProxySpanRecord {
                trace_id: tc.trace_id_str().into(),
                span_id: tc.span_id_str().into(),
                parent_span_id: tc.parent_span_id_str().map(str::to_owned),
                name,
                start_unix_nanos: start_ns,
                end_unix_nanos: end_ns,
                status_ok,
                attributes: attrs(),
            })
            .is_err()
        {
            self.dropped.fetch_add(1, Relaxed);
        }
    }
}

async fn flush_proxy_spans(
    cli: &reqwest::Client,
    url: &str,
    svc: &str,
    spans: Vec<ProxySpanRecord>,
    exported: &AtomicU64,
    dropped: &AtomicU64,
) {
    let n = spans.len() as u64;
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
                "kind": 2,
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
    let payload = json!({
        "resourceSpans": [{
            "resource": {"attributes": [
                {"key": "service.name", "value": {"stringValue": svc}},
                {"key": "service.version", "value": {"stringValue": env!("CARGO_PKG_VERSION")}}
            ]},
            "scopeSpans": [{"scope": {"name": "simpledb.mysql_proxy.otel"}, "spans": otlp}]
        }]
    });
    for attempt in 0..3u32 {
        match cli.post(url).json(&payload).send().await {
            Ok(r) if r.status().is_success() => {
                exported.fetch_add(n, Relaxed);
                return;
            }
            Ok(r) if r.status().is_client_error() && !matches!(r.status().as_u16(), 408 | 429) => {
                tracing::warn!(status = %r.status(), "MySQL proxy OTLP trace export rejected");
                dropped.fetch_add(n, Relaxed);
                return;
            }
            Ok(r) => {
                if attempt == 2 {
                    tracing::warn!(status = %r.status(), "MySQL proxy OTLP trace export failed after retries");
                    dropped.fetch_add(n, Relaxed);
                    return;
                }
            }
            Err(e) => {
                if attempt == 2 {
                    tracing::debug!("MySQL proxy OTLP trace export failed ({url}): {e}");
                    dropped.fetch_add(n, Relaxed);
                    return;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(50 << attempt)).await;
    }
}

type Adm = State<(UpstreamClient, Arc<ProxyMetrics>, Arc<str>)>;
type AdmOut = (SocketAddr, JoinHandle<()>);
pub async fn start_admin_server(
    l: SocketAddr,
    up: UpstreamClient,
    m: Arc<ProxyMetrics>,
    mut sd: watch::Receiver<bool>,
) -> ProxyResult<AdmOut> {
    let ln = TcpListener::bind(l).await.map_err(E::cfg)?;
    let addr = ln.local_addr().map_err(E::cfg)?;
    let redacted_url: Arc<str> = Arc::from(redact_storage_uri(up.base_url()));
    let app = Router::new()
        .route(
            "/health",
            get(|State((_, m, url)): Adm| async move {
                let (q, up_s) = (
                    (3..=6).map(|i| m.get(i)).sum::<u64>(),
                    m.started_at.elapsed().as_secs(),
                );
                axum::Json(json!({
                    "status": "ok",
                    "component": "simpledb-mysql-proxy",
                    "upstream_url": url.as_ref(),
                    "uptime_secs": up_s,
                    "connections_active": m.get(1),
                    "connections_total": m.get(0),
                    "queries_total": q
                }))
            }),
        )
        .route(
            "/ready",
            get(|State((u, _, url)): Adm| async move {
                let ok = u.health().await;
                let (sc, st) = if ok {
                    (StatusCode::OK, "ready")
                } else {
                    (StatusCode::SERVICE_UNAVAILABLE, "degraded")
                };
                (
                    sc,
                    axum::Json(json!({
                        "status": st,
                        "upstream_healthy": ok,
                        "upstream_url": url.as_ref()
                    })),
                )
            }),
        )
        .route(
            "/metrics",
            get(|State((_, m, _)): Adm| async move {
                (
                    [(
                        axum::http::header::CONTENT_TYPE,
                        "text/plain; version=0.0.4; charset=utf-8",
                    )],
                    m.render_prometheus(),
                )
            }),
        )
        .with_state((up, m, redacted_url));
    let h = tokio::spawn(async move {
        let stop = async move { while !*sd.borrow() && sd.changed().await.is_ok() {} };
        let _ = axum::serve(ln, app).with_graceful_shutdown(stop).await;
    });
    Ok((addr, h))
}
