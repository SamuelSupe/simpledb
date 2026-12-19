use crate::upstream::UpstreamClient;
use axum::{Router, extract::State, http::StatusCode, routing::get};
use serde::{Deserialize, Serialize};
use serde_json::json;
use simpledb_common::config::{ClientTlsConfig, TlsConfig, redact_storage_uri};
use simpledb_common::{DEFAULT_DATABASE, DEFAULT_TENANT_SLUG, Durability, ReadPreference};
use std::fmt::{self, Display, Write as _};
use std::net::SocketAddr;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering::Relaxed},
};
use std::time::Instant;
use thiserror::Error;
use tokio::{net::TcpListener, sync::watch, task::JoinHandle};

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
    #[error("MySQL ({0} #{1}): {2}")]
    Mysql(u16, String, String, bool),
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
        Self::Mysql(c, s.into(), m.into(), false)
    }
    pub fn fatal(c: u16, s: &str, m: impl Into<String>) -> Self {
        Self::Mysql(c, s.into(), m.into(), true)
    }
    pub fn denied(m: impl Into<String>) -> Self {
        Self::mysql(1045, "28000", m)
    }
    pub fn syntax(m: impl Into<String>) -> Self {
        Self::mysql(1064, "42000", m)
    }
    pub fn too_large(max: usize) -> Self {
        Self::fatal(1153, "08S01", format!("Packet > {max}"))
    }
    pub fn is_fatal(&self) -> bool {
        matches!(
            self,
            Self::Io(_) | Self::ConnectionClosed | Self::Mysql(.., true)
        )
    }
    pub fn to_mysql_err(&self) -> (u16, String, String) {
        match self {
            Self::Mysql(c, s, m, _) => (*c, normalize_sql_state(s), m.clone()),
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
        pub max_multi_statements: usize = 4096,
        pub max_user_vars: usize = 256,
        pub max_user_vars_bytes: usize = 4 * 1024 * 1024,
        pub max_upstream_response_bytes: usize = 64 * 1024 * 1024,
        pub idle_timeout_secs: u64 = 28_800,
        pub net_read_timeout_secs: u64 = 30,
        pub net_write_timeout_secs: u64 = 60,
        pub request_timeout_secs: u64 = 60,
        pub server_version: String = DEFAULT_SERVER_VERSION.into(),
        pub eager_sql_session: bool = false,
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
    pub(crate) c: [AtomicU64; 9],
}
impl Default for ProxyMetrics {
    fn default() -> Self {
        Self {
            started_at: Instant::now(),
            active_transactions: 0.into(),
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
    pub fn get(&self, i: usize) -> u64 {
        self.c[i].load(Relaxed)
    }
    pub fn record_query(&self, bin: bool, ok: bool, us: u64) {
        self.add(8, us);
        self.add(3 + usize::from(bin) * 2 + usize::from(!ok), 1);
    }
    pub fn render_mysql_statistics(&self) -> String {
        let (up, act) = (self.started_at.elapsed().as_secs(), self.get(1));
        let q: u64 = (3..=6).map(|i| self.get(i)).sum();
        let avg = q as f64 / up.max(1) as f64;
        format!(
            "Uptime: {up}  Threads: {act}  Questions: {q}  Slow queries: 0  Opens: 0  Flush tables: 0  Open tables: 0  Queries per second avg: {avg:.3}"
        )
    }
    pub fn render_prometheus(&self) -> String {
        const M: &str = "connections_total|connections_active|auth_failures_total|queries_total{protocol=\"text\",status=\"ok\"}|queries_total{protocol=\"text\",status=\"err\"}|queries_total{protocol=\"binary\",status=\"ok\"}|queries_total{protocol=\"binary\",status=\"err\"}|prepared_statements_active";
        let up = self.started_at.elapsed().as_secs();
        let mut s = format!("simpledb_mysql_proxy_uptime_seconds {up}\n");
        for (i, k) in M.split('|').enumerate() {
            let _ = writeln!(s, "simpledb_mysql_proxy_{k} {}", self.get(i));
        }
        let (d, tx) = (
            self.get(8) as f64 / 1e6,
            self.active_transactions.load(Relaxed),
        );
        let _ = write!(
            s,
            "simpledb_mysql_proxy_query_duration_seconds_total {d:.6}\nsimpledb_mysql_proxy_active_transactions {tx}\n"
        );
        s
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
