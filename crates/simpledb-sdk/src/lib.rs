use bytes::Bytes;
use futures::{Stream, StreamExt};
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use simpledb_common::config::ClientTlsConfig;
use simpledb_common::{
    ColumnMeta, Datum, Durability, IsolationLevel, Lsn, NodeRole, ReadPreference,
};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use thiserror::Error;
use uuid::Uuid;
const DEFAULT_REPLICA_COOLDOWN: Duration = Duration::from_secs(5);
#[derive(Debug, Error)]
pub enum SdkError {
    #[error("HTTP transport error: {0}")]
    Transport(#[from] reqwest::Error),
    #[error("TLS / client configuration error: {0}")]
    Config(String),
    #[error("protocol decode error: {0}")]
    Protocol(String),
    #[error(
        "SimpleDB error (HTTP {http_status}, code={code}, sql_state={sql_state}, retryable={retryable}): {message}"
    )]
    Server {
        http_status: u16,
        code: u16,
        sql_state: String,
        message: String,
        retryable: bool,
        statement_index: Option<usize>,
    },
}
impl SdkError {
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::Server { retryable, .. } => *retryable,
            Self::Transport(e) => e.is_timeout() || e.is_connect(),
            _ => false,
        }
    }
    /// BUG-46b: strict allowlist of errors guaranteed to reject/abort BEFORE commit.
    pub fn is_safe_to_retry_after_commit(&self) -> bool {
        matches!(
            self,
            Self::Server {
                http_status: 409 | 429,
                retryable: true,
                ..
            }
        )
    }
}
pub type SdkResult<T> = Result<T, SdkError>;
#[derive(Debug, Clone)]
pub struct RetryPolicy {
    pub max_retries: u32,
    pub base_backoff: Duration,
    pub max_backoff: Duration,
}
impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_retries: 3,
            base_backoff: Duration::from_millis(25),
            max_backoff: Duration::from_millis(1_000),
        }
    }
}
impl RetryPolicy {
    fn delay_for(&self, attempt: u32, retry_after_secs: Option<u64>) -> Duration {
        if let Some(s) = retry_after_secs {
            return Duration::from_secs(s).min(self.max_backoff);
        }
        self.base_backoff
            .saturating_mul(1u32.checked_shl(attempt.min(10)).unwrap_or(1024))
            .min(self.max_backoff)
    }
}
#[derive(Debug, Clone, Default)]
pub struct QueryOptions {
    pub database: Option<String>,
    pub durability: Option<Durability>,
    pub read_preference: Option<ReadPreference>,
    pub min_lsn: Option<Lsn>,
    pub as_of_lsn: Option<Lsn>,
    pub idempotency_key: Option<String>,
}
#[derive(Debug, Clone, Default)]
pub struct TxOptions {
    pub isolation: Option<IsolationLevel>,
    pub read_only: bool,
    pub durability: Option<Durability>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Statement {
    pub sql: String,
    #[serde(default)]
    pub params: Vec<Datum>,
}
impl Statement {
    pub fn new(sql: impl Into<String>, params: Vec<Datum>) -> Self {
        Self {
            sql: sql.into(),
            params,
        }
    }
}
pub struct WireDatum<'a>(pub &'a Datum);
impl Serialize for WireDatum<'_> {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let tagged = |s: S, k: &str, v: &str| -> Result<S::Ok, S::Error> {
            let mut m = s.serialize_map(Some(1))?;
            m.serialize_entry(k, v)?;
            m.end()
        };
        match self.0 {
            Datum::Bytes(b) => tagged(s, "$smdb_hex", &hex::encode(b)),
            Datum::Decimal(d) => tagged(s, "$smdb_decimal", &d.to_string()),
            Datum::WideDecimal(d) => tagged(s, "$smdb_decimal", &d.to_plain_string()), // BUG-46a
            Datum::Float64(f) => {
                if !f.is_finite() {
                    Err(serde::ser::Error::custom(
                        "non-finite float (NaN/Infinity) is not a valid SQL/JSON parameter",
                    ))
                } else {
                    s.serialize_f64(*f)
                }
            }
            Datum::Date(_) => tagged(
                s,
                "$smdb_date",
                &self
                    .0
                    .to_string_lossy()
                    .ok_or_else(|| serde::ser::Error::custom("DATE parameter out of range"))?,
            ),
            Datum::Timestamp(_) => tagged(
                s,
                "$smdb_timestamp",
                &self
                    .0
                    .to_string_lossy()
                    .ok_or_else(|| serde::ser::Error::custom("TIMESTAMP parameter out of range"))?,
            ),
            // BUG-81: wrap Datum::Jsonb so JSON null, scalars, and {"$smdb_*": ...} objects round-trip losslessly.
            Datum::Jsonb(j) => {
                let mut m = s.serialize_map(Some(1))?;
                m.serialize_entry("$smdb_json", &j.as_ref().to_serde_value())?;
                m.end()
            }
            other => other.serialize(s),
        }
    }
}
fn wire_params(params: &[Datum]) -> Vec<WireDatum<'_>> {
    params.iter().map(WireDatum).collect()
}
#[derive(Serialize)]
struct WireStatement<'a> {
    sql: &'a str,
    params: Vec<WireDatum<'a>>,
}
fn wire_stmts(stmts: &[Statement]) -> Vec<WireStatement<'_>> {
    stmts
        .iter()
        .map(|s| WireStatement {
            sql: &s.sql,
            params: wire_params(&s.params),
        })
        .collect()
}
#[derive(Serialize)]
struct WireQueryReq<'a> {
    sql: &'a str,
    params: Vec<WireDatum<'a>>,
}
#[derive(Serialize)]
struct WireTxQueryReq<'a> {
    sql: &'a str,
    params: Vec<WireDatum<'a>>,
    tx_id: &'a str,
}
#[derive(Serialize)]
struct WireQueryBatchReq<'a> {
    queries: Vec<WireStatement<'a>>,
}
#[derive(Serialize)]
struct WireTxBatchReq<'a> {
    isolation: Option<IsolationLevel>,
    durability: Option<Durability>,
    statements: Vec<WireStatement<'a>>,
}
// BUG-101: decode query responses with `Datum::try_from_response_json` so stored JSON values
// containing `$smdb_*` sentinel keys are never misread as typed SQL request parameters.
fn de_response_rows<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Vec<Vec<Datum>>, D::Error> {
    let raw = Vec::<Vec<Value>>::deserialize(d)?;
    raw.into_iter()
        .map(|row| {
            row.into_iter()
                .map(|v| Datum::try_from_response_json(&v).map_err(serde::de::Error::custom))
                .collect()
        })
        .collect()
}
fn decode_response_row_bytes(line: &[u8]) -> SdkResult<Vec<Datum>> {
    let raw: Vec<Value> = serde_json::from_slice(line)
        .map_err(|e| SdkError::Protocol(format!("decode NDJSON row: {e}")))?;
    raw.into_iter()
        .map(|v| {
            Datum::try_from_response_json(&v)
                .map_err(|e| SdkError::Protocol(format!("decode NDJSON datum: {e}")))
        })
        .collect()
}
#[derive(Debug, Clone, Deserialize)]
pub struct QueryResult {
    pub columns: Vec<ColumnMeta>,
    #[serde(deserialize_with = "de_response_rows")]
    pub rows: Vec<Vec<Datum>>,
    pub rows_affected: u64,
    pub last_insert_id: Option<u64>,
    pub lsn: Lsn,
    pub node_role: NodeRole,
    pub execution_ms: f64,
    #[serde(default)]
    pub new_database: Option<String>,
    /// Ordered statement results when query() was given a SQL script.
    #[serde(default)]
    pub results: Vec<QueryResult>,
}
#[derive(Debug, Clone, Deserialize)]
pub struct QueryBatchResult {
    pub results: Vec<QueryResult>,
    pub lsn: Lsn,
    pub node_role: NodeRole,
    pub duration_ms: f64,
}
#[derive(Debug, Clone, Deserialize)]
pub struct BatchTxResult {
    pub results: Vec<QueryResult>,
    pub commit_lsn: Lsn,
    pub duration_ms: f64,
}
#[derive(Debug, Clone, Deserialize)]
pub struct StreamHeader {
    pub columns: Vec<ColumnMeta>,
    pub lsn: Lsn,
    pub node_role: NodeRole,
    pub rows_affected: u64,
}
pub struct QueryStream {
    pub header: StreamHeader,
    rows: Pin<Box<dyn Stream<Item = SdkResult<Vec<Datum>>> + Send>>,
}
impl QueryStream {
    pub async fn next_row(&mut self) -> Option<SdkResult<Vec<Datum>>> {
        self.rows.next().await
    }
    pub async fn collect_all(mut self) -> SdkResult<Vec<Vec<Datum>>> {
        let mut out = Vec::new();
        while let Some(row) = self.next_row().await {
            out.push(row?);
        }
        Ok(out)
    }
}
#[derive(Debug, Deserialize)]
struct ErrorEnvelope {
    error: ErrorDetail,
}
#[derive(Debug, Deserialize)]
struct ErrorDetail {
    code: u16,
    sql_state: String,
    message: String,
    retryable: bool,
    statement_index: Option<usize>,
}
#[derive(Debug, Deserialize)]
struct BeginTxResp {
    tx_id: String,
    read_lsn: Lsn,
    expires_in_secs: u64,
}
#[derive(Debug, Deserialize)]
struct CommitTxResp {
    commit_lsn: Lsn,
}
#[derive(Debug, Clone)]
pub struct SimpleDbClientBuilder {
    base_url: String,
    replica_urls: Vec<String>,
    tenant: String,
    database: String,
    api_key: Option<String>,
    admin_token: Option<String>,
    durability: Durability,
    read_preference: ReadPreference,
    retry: RetryPolicy,
    connect_timeout: Duration,
    request_timeout: Duration,
    replica_cooldown: Duration,
    pool_max_idle: usize,
    tls: Option<ClientTlsConfig>,
}
impl SimpleDbClientBuilder {
    pub fn new(base_url: impl Into<String>) -> Self {
        Self {
            base_url: base_url.into().trim_end_matches('/').into(),
            replica_urls: Vec::new(),
            tenant: "default".into(),
            database: "default".into(),
            api_key: None,
            admin_token: None,
            durability: Durability::Sync,
            read_preference: ReadPreference::Auto,
            retry: RetryPolicy::default(),
            connect_timeout: Duration::from_secs(5),
            request_timeout: Duration::from_secs(30),
            replica_cooldown: DEFAULT_REPLICA_COOLDOWN,
            pool_max_idle: 64,
            tls: None,
        }
    }
    /// Item 3: configure direct replica endpoints for zero-hop topology-aware read splitting over HTTP.
    pub fn replicas<I, S>(mut self, urls: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.replica_urls = urls
            .into_iter()
            .map(|u| u.into().trim_end_matches('/').into())
            .filter(|u: &String| !u.is_empty())
            .collect();
        self
    }
    /// Item 3: shorthand to configure direct primary + replica endpoints (eliminates Router proxy hop).
    pub fn direct_topology<I, S>(primary_url: impl Into<String>, replica_urls: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self::new(primary_url).replicas(replica_urls)
    }
    pub fn pool_max_idle(mut self, max_idle: usize) -> Self {
        self.pool_max_idle = max_idle.max(1);
        self
    }
    pub fn tenant(mut self, slug: impl Into<String>) -> Self {
        self.tenant = slug.into();
        self
    }
    pub fn database(mut self, db: impl Into<String>) -> Self {
        self.database = db.into();
        self
    }
    pub fn api_key(mut self, key: impl Into<String>) -> Self {
        self.api_key = Some(key.into());
        self
    }
    pub fn admin_token(mut self, token: impl Into<String>) -> Self {
        self.admin_token = Some(token.into());
        self
    }
    pub fn durability(mut self, d: Durability) -> Self {
        self.durability = d;
        self
    }
    pub fn read_preference(mut self, rp: ReadPreference) -> Self {
        self.read_preference = rp;
        self
    }
    pub fn retry_policy(mut self, p: RetryPolicy) -> Self {
        self.retry = p;
        self
    }
    pub fn request_timeout(mut self, d: Duration) -> Self {
        self.request_timeout = d;
        self
    }
    pub fn replica_cooldown(mut self, d: Duration) -> Self {
        self.replica_cooldown = d;
        self
    }
    pub fn tls(mut self, cfg: ClientTlsConfig) -> Self {
        self.tls = Some(cfg);
        self
    }
    pub fn build(self) -> SdkResult<SimpleDbClient> {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let build_cli = |with_to: bool| -> SdkResult<reqwest::Client> {
            let mut b = reqwest::Client::builder()
                .tcp_nodelay(true)
                .tcp_keepalive(Duration::from_secs(15))
                .no_gzip()
                .no_zstd()
                .pool_max_idle_per_host(self.pool_max_idle)
                .connect_timeout(self.connect_timeout);
            if with_to {
                b = b.timeout(self.request_timeout);
            }
            if let Some(ref ct) = self.tls {
                let (ca, id) = ct
                    .load_pem_parts()
                    .map_err(|e| SdkError::Config(e.to_string()))?;
                if let Some(pem) = ca {
                    let certs = reqwest::Certificate::from_pem_bundle(&pem)
                        .map_err(|e| SdkError::Config(format!("parse CA: {e}")))?;
                    if certs.is_empty() {
                        return Err(SdkError::Config("CA PEM contained no certificates".into()));
                    }
                    for cert in certs {
                        b = b.add_root_certificate(cert);
                    }
                }
                if let Some((mut cert, key)) = id {
                    cert.push(b'\n');
                    cert.extend_from_slice(&key);
                    b = b.identity(
                        reqwest::Identity::from_pem(&cert)
                            .map_err(|e| SdkError::Config(format!("parse mTLS identity: {e}")))?,
                    );
                }
            }
            b.build()
                .map_err(|e| SdkError::Config(format!("build HTTP client: {e}")))
        };
        let (http, stream_http) = (build_cli(true)?, build_cli(false)?);
        let replica_unhealthy_until_ms = self
            .replica_urls
            .iter()
            .map(|_| AtomicU64::new(0))
            .collect();
        let replica_pool = Arc::new(ReplicaPoolState {
            epoch: Instant::now(),
            replica_cooldown_ms: self.replica_cooldown.as_millis().min(u64::MAX as u128) as u64,
            replica_urls: self.replica_urls,
            replica_unhealthy_until_ms,
            rr_cursor: AtomicUsize::new(0),
        });
        Ok(SimpleDbClient {
            inner: Arc::new(ClientInner {
                http,
                stream_http,
                request_timeout: self.request_timeout,
                base_url: self.base_url,
                replica_pool,
                tenant: self.tenant,
                database: self.database,
                api_key: self.api_key,
                admin_token: self.admin_token,
                durability: self.durability,
                read_preference: self.read_preference,
                retry: self.retry,
            }),
            last_lsn: Arc::new(AtomicU64::new(0)),
        })
    }
}
/// BUG-138: Shared across `for_tenant()` handles via `Arc` so replica cooldown circuit-breaking
/// and round-robin read distribution work consistently across tenants and per-request handles.
struct ReplicaPoolState {
    epoch: Instant,
    replica_cooldown_ms: u64,
    replica_urls: Vec<String>,
    replica_unhealthy_until_ms: Vec<AtomicU64>,
    rr_cursor: AtomicUsize,
}
struct ClientInner {
    http: reqwest::Client,
    stream_http: reqwest::Client,
    request_timeout: Duration,
    base_url: String,
    replica_pool: Arc<ReplicaPoolState>,
    tenant: String,
    database: String,
    api_key: Option<String>,
    admin_token: Option<String>,
    durability: Durability,
    read_preference: ReadPreference,
    retry: RetryPolicy,
}
#[derive(Clone)]
pub struct SimpleDbClient {
    inner: Arc<ClientInner>,
    last_lsn: Arc<AtomicU64>,
}
fn strip_leading_sql_noise(mut s: &str) -> &str {
    loop {
        s = s.trim_start();
        if let Some(r) = s.strip_prefix("--")
            && r.as_bytes()
                .first()
                .is_none_or(|&b| b.is_ascii_whitespace() || b.is_ascii_control())
        {
            s = r.find('\n').map_or("", |n| &r[n + 1..]);
        } else if let Some(r) = s.strip_prefix('#') {
            s = r.find('\n').map_or("", |n| &r[n + 1..]);
        } else if let Some(r) = s.strip_prefix("/*!") {
            s = &r[r.bytes().take(6).take_while(u8::is_ascii_digit).count()..];
        } else if let Some(r) = s.strip_prefix("/*") {
            s = r.find("*/").map_or("", |n| &r[n + 2..]);
        } else if let Some(r) = s.strip_prefix("*/").or_else(|| s.strip_prefix('(')) {
            s = r;
        } else {
            return s;
        }
    }
}
fn collapse_ws_upper_no_comments(s: &str) -> String {
    let (bytes, mut out, mut i, mut prev_ws, mut quote) = (
        s.as_bytes(),
        String::with_capacity(s.len()),
        0usize,
        false,
        None::<u8>,
    );
    let sp = |o: &mut String, pw: &mut bool| {
        if !*pw {
            o.push(' ');
            *pw = true;
        }
    };
    while i < bytes.len() {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == b'\\' && q != b'`' && i + 1 < bytes.len() {
                i += 2;
                continue;
            }
            if b == q {
                if bytes.get(i + 1) == Some(&q) {
                    i += 2;
                    continue;
                }
                quote = None;
                sp(&mut out, &mut prev_ws);
            }
            i += 1;
            continue;
        }
        if matches!(b, b'\'' | b'"' | b'`') {
            quote = Some(b);
            sp(&mut out, &mut prev_ws);
            i += 1;
            continue;
        }
        if b == b'#'
            || (b == b'-'
                && bytes.get(i + 1) == Some(&b'-')
                && bytes
                    .get(i + 2)
                    .is_none_or(|&c| c.is_ascii_whitespace() || c.is_ascii_control()))
        {
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            sp(&mut out, &mut prev_ws);
            continue;
        }
        if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
            if bytes.get(i + 2) == Some(&b'!') {
                i += 3;
                let mut d = 0;
                while d < 6 && i < bytes.len() && bytes[i].is_ascii_digit() {
                    i += 1;
                    d += 1;
                }
                sp(&mut out, &mut prev_ws);
                continue;
            }
            i += 2;
            while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(bytes.len());
            sp(&mut out, &mut prev_ws);
            continue;
        }
        if b == b'*' && bytes.get(i + 1) == Some(&b'/') {
            i += 2;
            sp(&mut out, &mut prev_ws);
            continue;
        }
        if b.is_ascii_whitespace() {
            sp(&mut out, &mut prev_ws);
            i += 1;
            continue;
        }
        let ch = s[i..].chars().next().unwrap();
        out.push(ch.to_ascii_uppercase());
        prev_ws = false;
        i += ch.len_utf8();
    }
    out
}
/// BUG-122: detect any unquoted, uncommented non-trailing `;` followed by another token
/// (including MySQL conditional comments `/*! ... */` and quoted literals).
fn has_multi_statement_semi(sql: &str) -> bool {
    let (bytes, mut i, mut seen_semi) = (sql.as_bytes(), 0usize, false);
    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if matches!(b, b'\'' | b'"' | b'`') {
            if seen_semi {
                return true;
            }
            let q = b;
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'\\' && q != b'`' && i + 1 < bytes.len() {
                    i += 2;
                    continue;
                }
                if bytes[i] == q {
                    if bytes.get(i + 1) == Some(&q) {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                i += 1;
            }
            continue;
        }
        if b == b'#'
            || (b == b'-'
                && bytes.get(i + 1) == Some(&b'-')
                && bytes
                    .get(i + 2)
                    .is_none_or(|&c| c.is_ascii_whitespace() || c.is_ascii_control()))
        {
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
            if bytes.get(i + 2) == Some(&b'!') {
                i += 3;
                let mut d = 0;
                while d < 6 && i < bytes.len() && bytes[i].is_ascii_digit() {
                    i += 1;
                    d += 1;
                }
                continue;
            }
            i += 2;
            while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(bytes.len());
            continue;
        }
        if b == b'*' && bytes.get(i + 1) == Some(&b'/') {
            i += 2;
            continue;
        }
        if b == b';' {
            seen_semi = true;
            i += 1;
            continue;
        }
        if seen_semi {
            return true;
        }
        i += 1;
    }
    false
}
pub fn looks_like_write(sql: &str) -> bool {
    let trimmed = strip_leading_sql_noise(sql);
    if trimmed.is_empty() {
        return false;
    }
    // BUG-122: multi-statement SQL (`SELECT 1; DELETE FROM t`) must never route to replicas or
    // bypass idempotency-key protection based on its first keyword.
    if has_multi_statement_semi(trimmed) {
        return true;
    }
    let u = collapse_ws_upper_no_comments(trimmed);
    let u = u.trim();
    if u.is_empty() {
        return false;
    }
    let first = u
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .next()
        .unwrap_or("");
    if [
        "GET_LOCK(",
        "RELEASE_LOCK(",
        "LAST_INSERT_ID(",
        "GET_LOCK ",
        "RELEASE_LOCK ",
        "LAST_INSERT_ID ",
    ]
    .iter()
    .any(|k| u.contains(k))
    {
        return true;
    }
    let has_lock = || {
        ["FOR UPDATE", "FOR SHARE", "LOCK IN SHARE MODE"]
            .iter()
            .any(|k| u.contains(k))
    };
    let has_dml = || {
        ["INSERT", "UPDATE", "DELETE", "REPLACE"]
            .iter()
            .any(|k| u.contains(k))
    };
    match first {
        "EXPLAIN" => (u.contains("ANALYZE") && has_dml()) || has_lock(),
        "SELECT" | "SHOW" | "DESCRIBE" | "DESC" => has_lock(),
        "WITH" => has_dml() || has_lock(),
        _ => true,
    }
}
// BUG-87: reject invalid header values instead of silently dropping x-db-tenant / idempotency-key / authorization.
fn try_set_hdr(h: &mut HeaderMap, name: &'static str, val: &str) -> SdkResult<()> {
    let v = HeaderValue::from_str(val)
        .map_err(|e| SdkError::Config(format!("invalid HTTP header '{name}': {e}")))?;
    h.insert(HeaderName::from_static(name), v);
    Ok(())
}
impl SimpleDbClient {
    pub fn builder(base_url: impl Into<String>) -> SimpleDbClientBuilder {
        SimpleDbClientBuilder::new(base_url)
    }
    pub fn new_session(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            last_lsn: Arc::new(AtomicU64::new(0)),
        }
    }
    pub fn for_tenant(&self, tenant: impl Into<String>, api_key: Option<String>) -> Self {
        let i = &self.inner;
        Self {
            inner: Arc::new(ClientInner {
                http: i.http.clone(),
                stream_http: i.stream_http.clone(),
                request_timeout: i.request_timeout,
                base_url: i.base_url.clone(),
                replica_pool: i.replica_pool.clone(),
                tenant: tenant.into(),
                database: i.database.clone(),
                api_key,
                admin_token: i.admin_token.clone(),
                durability: i.durability,
                read_preference: i.read_preference,
                retry: i.retry.clone(),
            }),
            last_lsn: Arc::new(AtomicU64::new(0)),
        }
    }
    pub fn last_lsn(&self) -> Lsn {
        self.last_lsn.load(Ordering::Acquire)
    }
    pub fn observe_lsn(&self, lsn: Lsn) {
        self.last_lsn.fetch_max(lsn, Ordering::AcqRel);
    }
    fn base_headers(
        &self,
        db: Option<&str>,
        durability: Option<Durability>,
        read_pref: Option<ReadPreference>,
    ) -> SdkResult<HeaderMap> {
        let mut h = HeaderMap::new();
        try_set_hdr(&mut h, "x-db-tenant", &self.inner.tenant)?;
        try_set_hdr(&mut h, "x-db-database", db.unwrap_or(&self.inner.database))?;
        h.insert(
            HeaderName::from_static("x-db-durability"),
            HeaderValue::from_static(match durability.unwrap_or(self.inner.durability) {
                Durability::Sync => "sync",
                Durability::Async => "async",
            }),
        );
        h.insert(
            HeaderName::from_static("x-db-read-preference"),
            HeaderValue::from_static(match read_pref.unwrap_or(self.inner.read_preference) {
                ReadPreference::Auto => "auto",
                ReadPreference::Primary => "primary",
                ReadPreference::Replica => "replica",
                ReadPreference::ReplicaPrefer => "replica_prefer",
            }),
        );
        if let Some(ref k) = self.inner.api_key {
            let v = HeaderValue::from_str(&format!("Bearer {k}"))
                .map_err(|e| SdkError::Config(format!("invalid API key header: {e}")))?;
            h.insert(AUTHORIZATION, v);
        }
        Ok(h)
    }
    fn admin_headers(&self) -> SdkResult<HeaderMap> {
        let mut h = HeaderMap::new();
        if let Some(ref t) = self.inner.admin_token {
            let v = HeaderValue::from_str(&format!("Bearer {t}"))
                .map_err(|e| SdkError::Config(format!("invalid admin token header: {e}")))?;
            h.insert(AUTHORIZATION, v);
        }
        Ok(h)
    }
    #[inline]
    fn now_ms(&self) -> u64 {
        self.inner
            .replica_pool
            .epoch
            .elapsed()
            .as_millis()
            .min(u64::MAX as u128) as u64
    }
    #[inline]
    fn is_replica_healthy(&self, idx: usize, now_ms: u64) -> bool {
        self.inner.replica_pool.replica_unhealthy_until_ms[idx].load(Ordering::Acquire) <= now_ms
    }
    #[inline]
    fn mark_replica_unhealthy(&self, idx: usize) {
        let until = self
            .now_ms()
            .saturating_add(self.inner.replica_pool.replica_cooldown_ms.max(1));
        self.inner.replica_pool.replica_unhealthy_until_ms[idx].store(until, Ordering::Release);
    }
    #[inline]
    fn mark_replica_healthy(&self, idx: usize) {
        self.inner.replica_pool.replica_unhealthy_until_ms[idx].store(0, Ordering::Release);
    }
    #[inline]
    fn is_replica_stale_error(e: &SdkError) -> bool {
        matches!(
            e,
            SdkError::Server {
                http_status: 503,
                message,
                ..
            } if message.to_ascii_lowercase().contains("replica stale")
        )
    }
    #[inline]
    fn is_replica_failover_error(e: &SdkError) -> bool {
        matches!(
            e,
            SdkError::Transport(_)
                | SdkError::Server {
                    http_status: 503,
                    ..
                }
        )
    }
    /// Item 3 + BUG-123: build ordered direct-read failover candidates `(Option<replica_idx>, url)`
    /// with time-based cooldown recovery (works for every replica count `n >= 1` including single
    /// replica and partial failure) and sibling-replica failover before primary fallback.
    fn read_candidates(&self, pref: ReadPreference) -> Vec<(Option<usize>, &str)> {
        let pool = &self.inner.replica_pool;
        let n = pool.replica_urls.len();
        if n == 0 || pref == ReadPreference::Primary {
            return vec![(None, self.inner.base_url.as_str())];
        }
        let cursor = pool.rr_cursor.fetch_add(1, Ordering::Relaxed);
        if pref == ReadPreference::Auto && cursor.is_multiple_of(n + 1) {
            return vec![(None, self.inner.base_url.as_str())];
        }
        let now_ms = self.now_ms();
        let mut out = Vec::with_capacity(n + 1);
        for step in 0..n {
            let idx = (cursor + step) % n;
            if self.is_replica_healthy(idx, now_ms) {
                out.push((Some(idx), pool.replica_urls[idx].as_str()));
            }
        }
        if pref == ReadPreference::Replica {
            if out.is_empty() {
                for step in 0..n {
                    let idx = (cursor + step) % n;
                    out.push((Some(idx), pool.replica_urls[idx].as_str()));
                }
            }
            return out;
        }
        out.push((None, self.inner.base_url.as_str()));
        out
    }
    async fn post_json<T: for<'de> Deserialize<'de>>(
        &self,
        path: &str,
        headers: HeaderMap,
        body: &impl Serialize,
        allow_retry: bool,
    ) -> SdkResult<T> {
        self.post_json_to(&self.inner.base_url, path, headers, body, allow_retry)
            .await
    }
    async fn post_json_to<T: for<'de> Deserialize<'de>>(
        &self,
        base_url: &str,
        path: &str,
        headers: HeaderMap,
        body: &impl Serialize,
        allow_retry: bool,
    ) -> SdkResult<T> {
        self.send_json_to_with_retry(
            base_url,
            reqwest::Method::POST,
            path,
            headers,
            Some(Bytes::from(serde_json::to_vec(body).map_err(|e| {
                SdkError::Protocol(format!("encode {path}: {e}"))
            })?)),
            allow_retry,
        )
        .await
    }
    async fn post_json_ro<T: for<'de> Deserialize<'de>>(
        &self,
        path: &str,
        headers: HeaderMap,
        body: &impl Serialize,
        pref: ReadPreference,
        allow_retry: bool,
    ) -> SdkResult<T> {
        let encoded = Bytes::from(
            serde_json::to_vec(body)
                .map_err(|e| SdkError::Protocol(format!("encode {path}: {e}")))?,
        );
        let candidates = self.read_candidates(pref);
        let mut last_err = None;
        for (pos, &(rep_idx, base)) in candidates.iter().enumerate() {
            let is_last = pos + 1 == candidates.len();
            // BUG-123: Try each failing/stale replica ONCE so we fail over immediately to healthy
            // sibling replicas or primary instead of burning `max_retries` on a dead replica.
            let attempt_retry = if rep_idx.is_some() && !is_last {
                false
            } else {
                allow_retry
            };
            match self
                .send_json_to_with_retry(
                    base,
                    reqwest::Method::POST,
                    path,
                    headers.clone(),
                    Some(encoded.clone()),
                    attempt_retry,
                )
                .await
            {
                Ok(v) => {
                    if let Some(idx) = rep_idx {
                        self.mark_replica_healthy(idx);
                    }
                    return Ok(v);
                }
                Err(e) => {
                    if let Some(idx) = rep_idx
                        && Self::is_replica_failover_error(&e)
                    {
                        if !Self::is_replica_stale_error(&e) {
                            self.mark_replica_unhealthy(idx);
                        }
                        if !is_last {
                            last_err = Some(e);
                            continue;
                        }
                    }
                    return Err(e);
                }
            }
        }
        Err(last_err.unwrap_or_else(|| SdkError::Protocol("exhausted read endpoints".into())))
    }
    async fn send_json_with_retry<T: for<'de> Deserialize<'de>>(
        &self,
        method: reqwest::Method,
        path: &str,
        headers: HeaderMap,
        body: Option<Bytes>,
        allow_retry: bool,
    ) -> SdkResult<T> {
        self.send_json_to_with_retry(
            &self.inner.base_url,
            method,
            path,
            headers,
            body,
            allow_retry,
        )
        .await
    }
    async fn send_json_to_with_retry<T: for<'de> Deserialize<'de>>(
        &self,
        base_url: &str,
        method: reqwest::Method,
        path: &str,
        headers: HeaderMap,
        body: Option<Bytes>,
        allow_retry: bool,
    ) -> SdkResult<T> {
        let (url, max_attempts, mut last_err) = (
            format!("{base_url}{path}"),
            if allow_retry {
                self.inner.retry.max_retries + 1
            } else {
                1
            },
            None,
        );
        for attempt in 0..max_attempts {
            let mut rb = self
                .inner
                .http
                .request(method.clone(), &url)
                .headers(headers.clone());
            if let Some(ref b) = body {
                rb = rb.header(CONTENT_TYPE, "application/json").body(b.clone());
            }
            let (err, retry_after) = match rb.send().await {
                Ok(resp) => {
                    let st = resp.status().as_u16();
                    let ra = resp
                        .headers()
                        .get("retry-after")
                        .and_then(|v| v.to_str().ok())
                        .and_then(|s| s.parse().ok());
                    if let Some(lsn) = resp
                        .headers()
                        .get("x-db-lsn")
                        .and_then(|v| v.to_str().ok())
                        .and_then(|s| s.parse().ok())
                    {
                        self.observe_lsn(lsn);
                    }
                    match resp.bytes().await {
                        Ok(raw) if (200..300).contains(&st) => {
                            return serde_json::from_slice(&raw)
                                .map_err(|e| SdkError::Protocol(format!("decode {path}: {e}")));
                        }
                        Ok(raw) => (parse_server_error(st, &raw), ra),
                        Err(e) => (SdkError::Transport(e), ra),
                    }
                }
                Err(e) => (SdkError::Transport(e), None),
            };
            if allow_retry && attempt + 1 < max_attempts && err.is_retryable() {
                tokio::time::sleep(self.inner.retry.delay_for(attempt, retry_after)).await;
                last_err = Some(err);
            } else {
                return Err(err);
            }
        }
        Err(last_err.unwrap_or_else(|| SdkError::Protocol("exhausted retries".into())))
    }
    pub async fn query(&self, sql: &str, params: Vec<Datum>) -> SdkResult<QueryResult> {
        self.query_with_opts(sql, params, QueryOptions::default())
            .await
    }
    pub async fn query_with_opts(
        &self,
        sql: &str,
        params: Vec<Datum>,
        opts: QueryOptions,
    ) -> SdkResult<QueryResult> {
        let mut h = self.base_headers(
            opts.database.as_deref(),
            opts.durability,
            opts.read_preference,
        )?;
        if let Some(l) = opts.min_lsn.or_else(|| {
            opts.as_of_lsn
                .is_none()
                .then(|| self.last_lsn())
                .filter(|&l| l > 0)
        }) {
            try_set_hdr(&mut h, "x-db-min-lsn", &l.to_string())?;
        }
        if let Some(a) = opts.as_of_lsn {
            try_set_hdr(&mut h, "x-db-as-of-lsn", &a.to_string())?;
        }
        let is_write = looks_like_write(sql);
        if let Some(ik) = opts
            .idempotency_key
            .or_else(|| is_write.then(|| Uuid::new_v4().to_string()))
        {
            try_set_hdr(&mut h, "idempotency-key", &ik)?;
        }
        let body = WireQueryReq {
            sql,
            params: wire_params(&params),
        };
        let eff_pref = opts.read_preference.unwrap_or(self.inner.read_preference);
        let res: QueryResult = if !is_write && !self.inner.replica_pool.replica_urls.is_empty() {
            self.post_json_ro("/v1/query", h, &body, eff_pref, true)
                .await?
        } else {
            self.post_json("/v1/query", h, &body, true).await?
        };
        self.observe_lsn(res.lsn);
        Ok(res)
    }
    pub async fn query_batch(&self, queries: Vec<Statement>) -> SdkResult<QueryBatchResult> {
        let mut h = self.base_headers(None, None, None)?;
        if self.last_lsn() > 0 {
            try_set_hdr(&mut h, "x-db-min-lsn", &self.last_lsn().to_string())?;
        }
        let is_ro = !queries.iter().any(|q| looks_like_write(&q.sql));
        let body = WireQueryBatchReq {
            queries: wire_stmts(&queries),
        };
        let res: QueryBatchResult = if is_ro && !self.inner.replica_pool.replica_urls.is_empty() {
            self.post_json_ro(
                "/v1/query/batch",
                h,
                &body,
                self.inner.read_preference,
                true,
            )
            .await?
        } else {
            self.post_json("/v1/query/batch", h, &body, is_ro).await?
        };
        self.observe_lsn(res.lsn);
        Ok(res)
    }
    pub async fn tx_batch(
        &self,
        statements: Vec<Statement>,
        opts: TxOptions,
    ) -> SdkResult<BatchTxResult> {
        let mut h = self.base_headers(None, opts.durability, Some(ReadPreference::Primary))?;
        if self.last_lsn() > 0 {
            try_set_hdr(&mut h, "x-db-min-lsn", &self.last_lsn().to_string())?;
        }
        try_set_hdr(&mut h, "idempotency-key", &Uuid::new_v4().to_string())?;
        let res: BatchTxResult = self
            .post_json(
                "/v1/tx/batch",
                h,
                &WireTxBatchReq {
                    isolation: opts.isolation,
                    durability: opts.durability,
                    statements: wire_stmts(&statements),
                },
                true,
            )
            .await?;
        self.observe_lsn(res.commit_lsn);
        Ok(res)
    }
    pub async fn query_stream(&self, sql: &str, params: Vec<Datum>) -> SdkResult<QueryStream> {
        let mut h = self.base_headers(None, None, None)?;
        if self.last_lsn() > 0 {
            try_set_hdr(&mut h, "x-db-min-lsn", &self.last_lsn().to_string())?;
        }
        let raw = Bytes::from(
            serde_json::to_vec(&WireQueryReq {
                sql,
                params: wire_params(&params),
            })
            .map_err(|e| SdkError::Protocol(format!("encode /v1/query/stream: {e}")))?,
        );
        // BUG-123: Honor configured replicas and read_preference for read-only streaming queries.
        let is_write = looks_like_write(sql);
        let candidates = if !is_write && !self.inner.replica_pool.replica_urls.is_empty() {
            self.read_candidates(self.inner.read_preference)
        } else {
            vec![(None, self.inner.base_url.as_str())]
        };
        let mut resp_opt = None;
        let mut last_err = None;
        for (pos, &(rep_idx, base)) in candidates.iter().enumerate() {
            let is_last = pos + 1 == candidates.len();
            // BUG-87: bound response header receipt by request_timeout instead of hanging indefinitely.
            let send_res = tokio::time::timeout(
                self.inner.request_timeout,
                self.inner
                    .stream_http
                    .post(format!("{base}/v1/query/stream"))
                    .headers(h.clone())
                    .header(CONTENT_TYPE, "application/json")
                    .body(raw.clone())
                    .send(),
            )
            .await;
            let err = match send_res {
                Ok(Ok(resp)) => {
                    let st = resp.status().as_u16();
                    if (200..300).contains(&st) {
                        if let Some(idx) = rep_idx {
                            self.mark_replica_healthy(idx);
                        }
                        resp_opt = Some(resp);
                        break;
                    }
                    // BUG-137: Bound error body read by `request_timeout` and route transport/timeout
                    // errors through replica failover + unhealthy marking instead of short-circuiting.
                    match tokio::time::timeout(self.inner.request_timeout, resp.bytes()).await {
                        Ok(Ok(raw)) => parse_server_error(st, &raw),
                        Ok(Err(e)) => SdkError::Transport(e),
                        Err(_) => SdkError::Protocol("query_stream error body timed out".into()),
                    }
                }
                Ok(Err(e)) => SdkError::Transport(e),
                Err(_) => SdkError::Protocol("query_stream response header timed out".into()),
            };
            if let Some(idx) = rep_idx
                && (Self::is_replica_failover_error(&err) || matches!(err, SdkError::Protocol(_)))
            {
                if !Self::is_replica_stale_error(&err) {
                    self.mark_replica_unhealthy(idx);
                }
                if !is_last {
                    last_err = Some(err);
                    continue;
                }
            }
            return Err(err);
        }
        let resp = resp_opt.ok_or_else(|| {
            last_err.unwrap_or_else(|| SdkError::Protocol("exhausted stream endpoints".into()))
        })?;
        let (mut bs, mut buf) = (resp.bytes_stream(), NdjsonBuf::default());
        let header: StreamHeader = tokio::time::timeout(self.inner.request_timeout, async {
            loop {
                if let Some(line) = buf.next_line(false) {
                    return serde_json::from_slice(line)
                        .map_err(|e| SdkError::Protocol(format!("decode NDJSON header: {e}")));
                }
                match bs.next().await {
                    Some(Ok(chunk)) => buf.try_push(&chunk)?,
                    Some(Err(e)) => return Err(SdkError::Transport(e)),
                    None => {
                        return serde_json::from_slice(
                            buf.next_line(true)
                                .ok_or_else(|| SdkError::Protocol("empty NDJSON stream".into()))?,
                        )
                        .map_err(|e| SdkError::Protocol(format!("decode NDJSON header: {e}")));
                    }
                }
            }
        })
        .await
        .map_err(|_| SdkError::Protocol("query_stream NDJSON header timed out".into()))??;
        self.observe_lsn(header.lsn);
        let rows =
            futures::stream::unfold((bs, buf, false), |(mut bs, mut buf, mut eof)| async move {
                loop {
                    if let Some(line) = buf.next_line(eof) {
                        return Some((decode_response_row_bytes(line), (bs, buf, eof)));
                    }
                    if eof {
                        return None;
                    }
                    match bs.next().await {
                        Some(Ok(c)) => {
                            if let Err(e) = buf.try_push(&c) {
                                return Some((Err(e), (bs, buf, true)));
                            }
                        }
                        Some(Err(e)) => {
                            return Some((Err(SdkError::Transport(e)), (bs, buf, true)));
                        }
                        None => eof = true,
                    }
                }
            })
            .fuse();
        Ok(QueryStream {
            header,
            rows: Box::pin(rows),
        })
    }
    pub async fn begin_tx(&self, opts: TxOptions) -> SdkResult<TransactionHandle> {
        let mut h = self.base_headers(None, opts.durability, Some(ReadPreference::Primary))?;
        if self.last_lsn() > 0 {
            try_set_hdr(&mut h, "x-db-min-lsn", &self.last_lsn().to_string())?;
        }
        let resp: BeginTxResp = self
            .post_json(
                "/v1/tx/begin",
                h,
                &json!({ "isolation": opts.isolation, "read_only": opts.read_only }),
                true,
            )
            .await?;
        self.observe_lsn(resp.read_lsn);
        Ok(TransactionHandle {
            client: self.clone(),
            tx_id: resp.tx_id,
            read_lsn: resp.read_lsn,
            expires_in_secs: resp.expires_in_secs,
            durability: opts.durability,
            finished: Arc::new(AtomicBool::new(false)),
            managed_by_helper: false,
        })
    }
    pub async fn transaction<T, F, Fut>(&self, opts: TxOptions, mut f: F) -> SdkResult<T>
    where
        F: FnMut(TransactionHandle) -> Fut,
        Fut: Future<Output = SdkResult<(TransactionHandle, T)>>,
    {
        struct TxHelperGuard {
            client: SimpleDbClient,
            tx_id: String,
            headers: HeaderMap,
            finished: Arc<AtomicBool>,
        }
        impl Drop for TxHelperGuard {
            fn drop(&mut self) {
                if !self.finished.swap(true, Ordering::SeqCst) {
                    spawn_rollback(
                        self.client.clone(),
                        self.tx_id.clone(),
                        self.headers.clone(),
                    );
                }
            }
        }
        let max_attempts = self.inner.retry.max_retries + 1;
        for attempt in 0..max_attempts {
            let mut tx = self.begin_tx(opts.clone()).await?;
            tx.managed_by_helper = true;
            let (tx_id_c, tx_h) = (tx.tx_id.clone(), tx.tx_headers()?);
            let guard = TxHelperGuard {
                client: self.clone(),
                tx_id: tx_id_c.clone(),
                headers: tx_h.clone(),
                finished: tx.finished.clone(),
            };
            let (err, can_retry) = match f(tx).await {
                Ok((tx, val)) => match tx.commit().await {
                    Ok(_) => return Ok(val),
                    Err(e) => {
                        let retry = attempt + 1 < max_attempts && e.is_safe_to_retry_after_commit();
                        if !retry
                            && matches!(
                                e,
                                SdkError::Transport(_)
                                    | SdkError::Server {
                                        http_status: 404 | 502 | 503 | 504,
                                        ..
                                    }
                            )
                        {
                            guard.finished.store(true, Ordering::SeqCst);
                        }
                        (e, retry)
                    }
                },
                Err(e) => {
                    let retry = attempt + 1 < max_attempts && e.is_retryable();
                    (e, retry)
                }
            };
            if !guard.finished.swap(true, Ordering::SeqCst) {
                let _ = self
                    .post_json::<Value>(
                        "/v1/tx/rollback",
                        tx_h,
                        &json!({ "tx_id": tx_id_c }),
                        false,
                    )
                    .await;
            }
            if can_retry {
                tokio::time::sleep(self.inner.retry.delay_for(attempt, None)).await;
            } else {
                return Err(err);
            }
        }
        Err(SdkError::Protocol("transaction retries exhausted".into()))
    }
    pub async fn health(&self) -> SdkResult<Value> {
        self.send_json_with_retry(
            reqwest::Method::GET,
            "/v1/health",
            HeaderMap::new(),
            None,
            true,
        )
        .await
    }
    pub async fn admin_create_tenant(&self, slug: &str, quota: Option<Value>) -> SdkResult<Value> {
        let mut body = json!({ "slug": slug });
        if let Some(q) = quota {
            body["quota"] = q;
        }
        self.post_json("/v1/admin/tenants", self.admin_headers()?, &body, false)
            .await
    }
    pub async fn admin_get_tenant(&self, slug: &str) -> SdkResult<Value> {
        self.send_json_with_retry(
            reqwest::Method::GET,
            &format!("/v1/admin/tenants/{}", encode_path_segment(slug)),
            self.admin_headers()?,
            None,
            true,
        )
        .await
    }
    pub async fn admin_diagnostics(&self, kind: &str) -> SdkResult<Value> {
        self.send_json_with_retry(
            reqwest::Method::GET,
            &format!("/v1/admin/diagnostics/{}", encode_path_segment(kind)),
            self.admin_headers()?,
            None,
            true,
        )
        .await
    }
    pub async fn admin_kill_txn(&self, tx_id: &str) -> SdkResult<Value> {
        self.send_json_with_retry(
            reqwest::Method::POST,
            &format!(
                "/v1/admin/diagnostics/txns/{}/kill",
                encode_path_segment(tx_id)
            ),
            self.admin_headers()?,
            None,
            false,
        )
        .await
    }
}
fn spawn_rollback(client: SimpleDbClient, tx_id: String, h: HeaderMap) {
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        handle.spawn(async move {
            let _ = client
                .inner
                .http
                .post(format!("{}/v1/tx/rollback", client.inner.base_url))
                .headers(h)
                .json(&json!({ "tx_id": tx_id }))
                .send()
                .await;
        });
    }
}
fn encode_path_segment(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            use std::fmt::Write as _;
            let _ = write!(&mut out, "%{b:02X}");
        }
    }
    out
}
pub const MAX_NDJSON_BUF_BYTES: usize = 64 * 1024 * 1024;
/// R2-02 & BUG-87: O(N) cursor NDJSON line framer with 64 MiB memory bound.
#[derive(Default)]
pub struct NdjsonBuf {
    data: Vec<u8>,
    pos: usize,
    scan_pos: usize,
}
impl NdjsonBuf {
    pub fn buffered_len(&self) -> usize {
        self.data.len().saturating_sub(self.pos)
    }
    pub fn try_push(&mut self, chunk: &[u8]) -> SdkResult<()> {
        if self.buffered_len().saturating_add(chunk.len()) > MAX_NDJSON_BUF_BYTES {
            return Err(SdkError::Protocol(format!(
                "NDJSON stream buffer exceeded {MAX_NDJSON_BUF_BYTES} byte limit"
            )));
        }
        self.push(chunk);
        Ok(())
    }
    pub fn push(&mut self, chunk: &[u8]) {
        if self.pos >= self.data.len() {
            self.data.clear();
            self.pos = 0;
            self.scan_pos = 0;
        } else if self.pos >= 65_536 && self.pos * 2 >= self.data.len() {
            self.data.drain(..self.pos);
            self.scan_pos = self.scan_pos.saturating_sub(self.pos);
            self.pos = 0;
        }
        self.data.extend_from_slice(chunk);
    }
    pub fn next_line(&mut self, eof: bool) -> Option<&[u8]> {
        loop {
            let scan = self.scan_pos.max(self.pos);
            let (start, mut end) =
                if let Some(rel) = self.data[scan..].iter().position(|&b| b == b'\n') {
                    let nl = scan + rel;
                    let s = self.pos;
                    self.pos = nl + 1;
                    self.scan_pos = self.pos;
                    (s, nl)
                } else if eof && self.pos < self.data.len() {
                    let s = self.pos;
                    self.pos = self.data.len();
                    self.scan_pos = self.pos;
                    (s, self.pos)
                } else {
                    self.scan_pos = self.data.len();
                    return None;
                };
            while end > start && matches!(self.data[end - 1], b'\n' | b'\r' | b' ' | b'\t') {
                end -= 1;
            }
            if end > start {
                return Some(&self.data[start..end]);
            }
        }
    }
}
pub struct TransactionHandle {
    client: SimpleDbClient,
    tx_id: String,
    read_lsn: Lsn,
    expires_in_secs: u64,
    durability: Option<Durability>,
    finished: Arc<AtomicBool>,
    managed_by_helper: bool,
}
impl TransactionHandle {
    pub fn tx_id(&self) -> &str {
        &self.tx_id
    }
    pub fn read_lsn(&self) -> Lsn {
        self.read_lsn
    }
    pub fn expires_in_secs(&self) -> u64 {
        self.expires_in_secs
    }
    fn tx_headers(&self) -> SdkResult<HeaderMap> {
        let mut h =
            self.client
                .base_headers(None, self.durability, Some(ReadPreference::Primary))?;
        try_set_hdr(&mut h, "x-tx-id", &self.tx_id)?;
        Ok(h)
    }
    pub async fn query(&mut self, sql: &str, params: Vec<Datum>) -> SdkResult<QueryResult> {
        self.client
            .post_json(
                "/v1/query",
                self.tx_headers()?,
                &WireTxQueryReq {
                    sql,
                    params: wire_params(&params),
                    tx_id: &self.tx_id,
                },
                false,
            )
            .await
    }
    pub async fn commit(self) -> SdkResult<Lsn> {
        let mut h = self.tx_headers()?;
        try_set_hdr(&mut h, "idempotency-key", &Uuid::new_v4().to_string())?;
        let (body, max_attempts, mut prior_ambiguous) = (
            json!({ "tx_id": self.tx_id, "durability": self.durability }),
            self.client.inner.retry.max_retries.saturating_add(1),
            None,
        );
        for attempt in 0..max_attempts {
            match self
                .client
                .post_json::<CommitTxResp>("/v1/tx/commit", h.clone(), &body, false)
                .await
            {
                Ok(resp) => {
                    self.finished.store(true, Ordering::SeqCst);
                    self.client.observe_lsn(resp.commit_lsn);
                    return Ok(resp.commit_lsn);
                }
                Err(
                    err @ SdkError::Server {
                        http_status: 429, ..
                    },
                ) => {
                    if attempt + 1 < max_attempts {
                        tokio::time::sleep(self.client.inner.retry.delay_for(attempt, None)).await;
                    } else if let Some(prior) = prior_ambiguous {
                        self.finished.store(true, Ordering::SeqCst);
                        return Err(prior);
                    } else {
                        return Err(err);
                    }
                }
                Err(
                    err @ (SdkError::Transport(_)
                    | SdkError::Server {
                        http_status: 502..=504,
                        ..
                    }),
                ) => {
                    prior_ambiguous = Some(err);
                    if attempt + 1 < max_attempts {
                        tokio::time::sleep(self.client.inner.retry.delay_for(attempt, None)).await;
                    } else {
                        self.finished.store(true, Ordering::SeqCst);
                        return Err(prior_ambiguous.unwrap());
                    }
                }
                Err(_) if prior_ambiguous.is_some() => {
                    self.finished.store(true, Ordering::SeqCst);
                    return Err(prior_ambiguous.unwrap());
                }
                Err(
                    err @ SdkError::Server {
                        http_status: 404, ..
                    },
                ) => {
                    self.finished.store(true, Ordering::SeqCst);
                    return Err(err);
                }
                Err(err) => return Err(err),
            }
        }
        self.finished.store(true, Ordering::SeqCst);
        Err(prior_ambiguous
            .unwrap_or_else(|| SdkError::Protocol("commit retries exhausted".into())))
    }
    pub async fn rollback(self) -> SdkResult<()> {
        self.finished.store(true, Ordering::SeqCst);
        let _: Value = self
            .client
            .post_json(
                "/v1/tx/rollback",
                self.tx_headers()?,
                &json!({ "tx_id": self.tx_id }),
                false,
            )
            .await?;
        Ok(())
    }
}
impl Drop for TransactionHandle {
    fn drop(&mut self) {
        if !self.managed_by_helper
            && !self.finished.swap(true, Ordering::SeqCst)
            && let Ok(h) = self.tx_headers()
        {
            spawn_rollback(self.client.clone(), self.tx_id.clone(), h);
        }
    }
}
fn parse_server_error(status: u16, raw: &[u8]) -> SdkError {
    if let Ok(env) = serde_json::from_slice::<ErrorEnvelope>(raw) {
        SdkError::Server {
            http_status: status,
            code: env.error.code,
            sql_state: env.error.sql_state,
            message: env.error.message,
            retryable: env.error.retryable,
            statement_index: env.error.statement_index,
        }
    } else {
        SdkError::Server {
            http_status: status,
            code: 1105,
            sql_state: "HY000".into(),
            message: String::from_utf8_lossy(raw).into_owned(),
            retryable: matches!(status, 429 | 502..=504),
            statement_index: None,
        }
    }
}
