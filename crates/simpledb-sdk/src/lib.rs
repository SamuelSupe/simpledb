use std::future::Future; use std::pin::Pin; use std::sync::Arc; use std::sync::atomic::{AtomicBool, AtomicU64, Ordering}; use std::time::Duration;
use bytes::Bytes; use futures::{Stream, StreamExt}; use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue};
use serde::{Deserialize, Serialize}; use serde_json::{Value, json}; use simpledb_common::config::ClientTlsConfig;
use simpledb_common::{ColumnMeta, Datum, Durability, IsolationLevel, Lsn, NodeRole, ReadPreference}; use thiserror::Error; use uuid::Uuid;
#[derive(Debug, Error)] pub enum SdkError {
    #[error("HTTP transport error: {0}")] Transport(#[from] reqwest::Error),
    #[error("TLS / client configuration error: {0}")] Config(String),
    #[error("protocol decode error: {0}")] Protocol(String),
    #[error("SimpleDB error (HTTP {http_status}, code={code}, sql_state={sql_state}, retryable={retryable}): {message}")]
    Server { http_status: u16, code: u16, sql_state: String, message: String, retryable: bool }, }
impl SdkError { pub fn is_retryable(&self) -> bool {
        match self { Self::Server { retryable, .. } => *retryable, Self::Transport(e) => e.is_timeout() || e.is_connect(), _ => false } }
    fn is_safe_to_retry_after_commit(&self) -> bool {
        matches!(self, Self::Server { http_status, retryable: true, .. } if !matches!(http_status, 502..=504))
    } }
pub type SdkResult<T> = Result<T, SdkError>;
#[derive(Debug, Clone)] pub struct RetryPolicy { pub max_retries: u32, pub base_backoff: Duration, pub max_backoff: Duration }
impl Default for RetryPolicy {
    fn default() -> Self { Self { max_retries: 3, base_backoff: Duration::from_millis(25), max_backoff: Duration::from_millis(1_000) } } }
impl RetryPolicy { fn delay_for(&self, attempt: u32, retry_after_secs: Option<u64>) -> Duration {
        if let Some(s) = retry_after_secs { return Duration::from_secs(s).min(self.max_backoff); }
        self.base_backoff.saturating_mul(1u32.checked_shl(attempt.min(10)).unwrap_or(1024)).min(self.max_backoff) } }
#[derive(Debug, Clone, Default)] pub struct QueryOptions {
    pub database: Option<String>, pub durability: Option<Durability>, pub read_preference: Option<ReadPreference>,
    pub min_lsn: Option<Lsn>, pub as_of_lsn: Option<Lsn>, pub idempotency_key: Option<String>, }
#[derive(Debug, Clone, Default)]
pub struct TxOptions { pub isolation: Option<IsolationLevel>, pub read_only: bool, pub durability: Option<Durability> }
#[derive(Debug, Clone, Serialize, Deserialize)] pub struct Statement { pub sql: String, #[serde(default)] pub params: Vec<Datum> }
impl Statement { pub fn new(sql: impl Into<String>, params: Vec<Datum>) -> Self { Self { sql: sql.into(), params } } }
struct WireDatum<'a>(&'a Datum);
impl Serialize for WireDatum<'_> {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        match self.0 {
            Datum::Bytes(b) => {
                let mut m = s.serialize_map(Some(1))?;
                m.serialize_entry("$smdb_hex", &hex::encode(b))?;
                m.end()
            }
            Datum::Decimal(d) => {
                let mut m = s.serialize_map(Some(1))?;
                m.serialize_entry("$smdb_decimal", &d.to_string())?;
                m.end()
            }
            Datum::Float64(f) => {
                if !f.is_finite() {
                    return Err(serde::ser::Error::custom("non-finite float (NaN/Infinity) is not a valid SQL/JSON parameter"));
                }
                s.serialize_f64(*f)
            }
            Datum::Date(_) => {
                let ds = self.0.to_string_lossy().ok_or_else(|| serde::ser::Error::custom("DATE parameter out of range"))?;
                let mut m = s.serialize_map(Some(1))?;
                m.serialize_entry("$smdb_date", &ds)?;
                m.end()
            }
            Datum::Timestamp(_) => {
                let ts = self.0.to_string_lossy().ok_or_else(|| serde::ser::Error::custom("TIMESTAMP parameter out of range"))?;
                let mut m = s.serialize_map(Some(1))?;
                m.serialize_entry("$smdb_timestamp", &ts)?;
                m.end()
            }
            other => other.serialize(s),
        }
    }
}
fn wire_params(params: &[Datum]) -> Vec<WireDatum<'_>> { params.iter().map(WireDatum).collect() }
#[derive(Serialize)] struct WireStatement<'a> { sql: &'a str, params: Vec<WireDatum<'a>> }
fn wire_stmts(stmts: &[Statement]) -> Vec<WireStatement<'_>> { stmts.iter().map(|s| WireStatement { sql: &s.sql, params: wire_params(&s.params) }).collect() }
#[derive(Serialize)] struct WireQueryReq<'a> { sql: &'a str, params: Vec<WireDatum<'a>> }
#[derive(Serialize)] struct WireTxQueryReq<'a> { sql: &'a str, params: Vec<WireDatum<'a>>, tx_id: &'a str }
#[derive(Serialize)] struct WireQueryBatchReq<'a> { queries: Vec<WireStatement<'a>> }
#[derive(Serialize)] struct WireTxBatchReq<'a> { isolation: Option<IsolationLevel>, durability: Option<Durability>, statements: Vec<WireStatement<'a>> }
#[derive(Debug, Clone, Deserialize)] pub struct QueryResult {
    pub columns: Vec<ColumnMeta>, pub rows: Vec<Vec<Datum>>, pub rows_affected: u64, pub last_insert_id: Option<u64>,
    pub lsn: Lsn, pub node_role: NodeRole, pub execution_ms: f64, #[serde(default)] pub new_database: Option<String>, }
#[derive(Debug, Clone, Deserialize)] pub struct QueryBatchResult { pub results: Vec<QueryResult>, pub lsn: Lsn, pub node_role: NodeRole, pub duration_ms: f64 }
#[derive(Debug, Clone, Deserialize)] pub struct BatchTxResult { pub results: Vec<QueryResult>, pub commit_lsn: Lsn, pub duration_ms: f64 }
#[derive(Debug, Clone, Deserialize)] pub struct StreamHeader { pub columns: Vec<ColumnMeta>, pub lsn: Lsn, pub node_role: NodeRole, pub rows_affected: u64 }
pub struct QueryStream { pub header: StreamHeader, rows: Pin<Box<dyn Stream<Item = SdkResult<Vec<Datum>>> + Send>> }
impl QueryStream { pub async fn next_row(&mut self) -> Option<SdkResult<Vec<Datum>>> { self.rows.next().await }
    pub async fn collect_all(mut self) -> SdkResult<Vec<Vec<Datum>>> { let mut out = Vec::new();
        while let Some(row) = self.next_row().await { out.push(row?); } Ok(out) } }
#[derive(Debug, Deserialize)] struct ErrorEnvelope { error: ErrorDetail }
#[derive(Debug, Deserialize)] struct ErrorDetail { code: u16, sql_state: String, message: String, retryable: bool }
#[derive(Debug, Deserialize)] struct BeginTxResp { tx_id: String, read_lsn: Lsn, expires_in_secs: u64 }
#[derive(Debug, Deserialize)] struct CommitTxResp { commit_lsn: Lsn }
#[derive(Debug, Clone)] pub struct SimpleDbClientBuilder {
    base_url: String, tenant: String, database: String, api_key: Option<String>, admin_token: Option<String>,
    durability: Durability, read_preference: ReadPreference, retry: RetryPolicy,
    connect_timeout: Duration, request_timeout: Duration, pool_max_idle: usize, tls: Option<ClientTlsConfig>, }
impl SimpleDbClientBuilder { pub fn new(base_url: impl Into<String>) -> Self { Self {
            base_url: base_url.into().trim_end_matches('/').into(), tenant: "default".into(), database: "default".into(),
            api_key: None, admin_token: None, durability: Durability::Sync, read_preference: ReadPreference::Auto,
            retry: RetryPolicy::default(), connect_timeout: Duration::from_secs(5), request_timeout: Duration::from_secs(30), pool_max_idle: 64, tls: None,
            } } pub fn tenant(mut self, slug: impl Into<String>) -> Self { self.tenant = slug.into(); self }
    pub fn database(mut self, db: impl Into<String>) -> Self { self.database = db.into(); self }
    pub fn api_key(mut self, key: impl Into<String>) -> Self { self.api_key = Some(key.into()); self }
    pub fn admin_token(mut self, token: impl Into<String>) -> Self { self.admin_token = Some(token.into()); self }
    pub fn durability(mut self, d: Durability) -> Self { self.durability = d; self }
    pub fn read_preference(mut self, rp: ReadPreference) -> Self { self.read_preference = rp; self }
    pub fn retry_policy(mut self, p: RetryPolicy) -> Self { self.retry = p; self }
    pub fn request_timeout(mut self, d: Duration) -> Self { self.request_timeout = d; self }
    pub fn tls(mut self, cfg: ClientTlsConfig) -> Self { self.tls = Some(cfg); self } pub fn build(self) -> SdkResult<SimpleDbClient> {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let build_cli = |with_total_timeout: bool| -> SdkResult<reqwest::Client> {
            let mut b = reqwest::Client::builder().tcp_nodelay(true).tcp_keepalive(Duration::from_secs(15)).no_gzip().no_zstd().pool_max_idle_per_host(self.pool_max_idle).connect_timeout(self.connect_timeout);
            if with_total_timeout { b = b.timeout(self.request_timeout); }
            if let Some(ref ct) = self.tls { let (ca, id) = ct.load_pem_parts().map_err(|e| SdkError::Config(e.to_string()))?;
                if let Some(pem) = ca { b = b.add_root_certificate(reqwest::Certificate::from_pem(&pem).map_err(|e| SdkError::Config(format!("parse CA: {e}")))?); }
                if let Some((mut cert, key)) = id { cert.push(b'\n'); cert.extend_from_slice(&key);
                    b = b.identity(reqwest::Identity::from_pem(&cert).map_err(|e| SdkError::Config(format!("parse mTLS identity: {e}")))?); } }
            b.build().map_err(|e| SdkError::Config(format!("build HTTP client: {e}")))
        };
        let (http, stream_http) = (build_cli(true)?, build_cli(false)?);
        Ok(SimpleDbClient {
            inner: Arc::new(ClientInner { http, stream_http, base_url: self.base_url, tenant: self.tenant, database: self.database, api_key: self.api_key, admin_token: self.admin_token, durability: self.durability, read_preference: self.read_preference, retry: self.retry }),
            last_lsn: Arc::new(AtomicU64::new(0)), }) } }
struct ClientInner { http: reqwest::Client, stream_http: reqwest::Client, base_url: String, tenant: String, database: String, api_key: Option<String>,
    admin_token: Option<String>, durability: Durability, read_preference: ReadPreference, retry: RetryPolicy, }
#[derive(Clone)] pub struct SimpleDbClient { inner: Arc<ClientInner>, last_lsn: Arc<AtomicU64> }
fn strip_leading_sql_noise(mut s: &str) -> &str {
    loop {
        s = s.trim_start();
        if let Some(rest) = s.strip_prefix("--") && rest.as_bytes().first().is_none_or(|&b| b.is_ascii_whitespace() || b.is_ascii_control()) {
            s = rest.find('\n').map_or("", |n| &rest[n + 1..]);
        } else if let Some(rest) = s.strip_prefix('#') {
            s = rest.find('\n').map_or("", |n| &rest[n + 1..]);
        } else if let Some(rest) = s.strip_prefix("/*!") {
            let digits = rest.bytes().take(6).take_while(u8::is_ascii_digit).count();
            s = &rest[digits..];
        } else if let Some(rest) = s.strip_prefix("/*") {
            s = rest.find("*/").map_or("", |n| &rest[n + 2..]);
        } else if let Some(rest) = s.strip_prefix("*/") {
            s = rest;
        } else if let Some(rest) = s.strip_prefix('(') {
            s = rest;
        } else {
            return s;
        }
    }
}
fn collapse_ws_upper(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut prev_ws = false;
    for ch in s.chars() {
        if ch.is_ascii_whitespace() {
            if !prev_ws { out.push(' '); prev_ws = true; }
        } else {
            out.push(ch.to_ascii_uppercase());
            prev_ws = false;
        }
    }
    out
}
pub fn looks_like_write(sql: &str) -> bool {
    let trimmed = strip_leading_sql_noise(sql);
    if trimmed.is_empty() { return false; }
    let first = trimmed.split(|c: char| !c.is_ascii_alphanumeric() && c != '_').next().unwrap_or("").to_ascii_uppercase();
    if matches!(first.as_str(), "SELECT" | "SHOW" | "DESCRIBE" | "DESC" | "EXPLAIN") {
        let u = collapse_ws_upper(trimmed);
        return ["FOR UPDATE", "FOR SHARE", "LOCK IN SHARE MODE"].iter().any(|k| u.contains(k));
    }
    if first == "WITH" {
        let u = collapse_ws_upper(trimmed);
        return ["INSERT", "UPDATE", "DELETE", "REPLACE", "FOR UPDATE", "FOR SHARE", "LOCK IN SHARE MODE"].iter().any(|k| u.contains(k));
    }
    true
}
fn set_hdr(h: &mut HeaderMap, name: &'static str, val: &str) {
    if let Ok(v) = HeaderValue::from_str(val) { h.insert(HeaderName::from_static(name), v); } }
impl SimpleDbClient { pub fn builder(base_url: impl Into<String>) -> SimpleDbClientBuilder { SimpleDbClientBuilder::new(base_url) }
    pub fn new_session(&self) -> Self { Self { inner: self.inner.clone(), last_lsn: Arc::new(AtomicU64::new(0)) } }
    pub fn for_tenant(&self, tenant: impl Into<String>, api_key: Option<String>) -> Self { let i = &self.inner; Self {
            inner: Arc::new(ClientInner { http: i.http.clone(), stream_http: i.stream_http.clone(), base_url: i.base_url.clone(), tenant: tenant.into(), database: i.database.clone(), api_key, admin_token: i.admin_token.clone(), durability: i.durability, read_preference: i.read_preference, retry: i.retry.clone() }),
            last_lsn: Arc::new(AtomicU64::new(0)), } } pub fn last_lsn(&self) -> Lsn { self.last_lsn.load(Ordering::Acquire) }
    pub fn observe_lsn(&self, lsn: Lsn) { self.last_lsn.fetch_max(lsn, Ordering::AcqRel); }
    fn base_headers(&self, db: Option<&str>, durability: Option<Durability>, read_pref: Option<ReadPreference>) -> HeaderMap {
        let mut h = HeaderMap::new(); set_hdr(&mut h, "x-db-tenant", &self.inner.tenant);
        set_hdr(&mut h, "x-db-database", db.unwrap_or(&self.inner.database));
        h.insert(HeaderName::from_static("x-db-durability"), HeaderValue::from_static(match durability.unwrap_or(self.inner.durability) { Durability::Sync => "sync", Durability::Async => "async" }));
        h.insert(HeaderName::from_static("x-db-read-preference"), HeaderValue::from_static(match read_pref.unwrap_or(self.inner.read_preference) {
            ReadPreference::Auto => "auto", ReadPreference::Primary => "primary", ReadPreference::Replica => "replica", ReadPreference::ReplicaPrefer => "replica_prefer",
            }));
        if let Some(ref k) = self.inner.api_key && let Ok(v) = HeaderValue::from_str(&format!("Bearer {k}")) { h.insert(AUTHORIZATION, v); }
        h } fn admin_headers(&self) -> HeaderMap { let mut h = HeaderMap::new();
        if let Some(ref t) = self.inner.admin_token && let Ok(v) = HeaderValue::from_str(&format!("Bearer {t}")) { h.insert(AUTHORIZATION, v); }
        h }
    async fn post_json<T: for<'de> Deserialize<'de>>(&self, path: &str, headers: HeaderMap, body: &impl Serialize, allow_retry: bool) -> SdkResult<T> {
        let raw = serde_json::to_vec(body).map_err(|e| SdkError::Protocol(format!("encode {path}: {e}")))?;
        self.send_json_with_retry(reqwest::Method::POST, path, headers, Some(Bytes::from(raw)), allow_retry).await }
    async fn send_json_with_retry<T: for<'de> Deserialize<'de>>(&self, method: reqwest::Method, path: &str, headers: HeaderMap, body: Option<Bytes>, allow_retry: bool) -> SdkResult<T> {
        let (url, max_attempts, mut last_err) = (format!("{}{path}", self.inner.base_url), if allow_retry { self.inner.retry.max_retries + 1 } else { 1 }, None);
        for attempt in 0..max_attempts { let mut rb = self.inner.http.request(method.clone(), &url).headers(headers.clone());
            if let Some(ref b) = body { rb = rb.header(CONTENT_TYPE, "application/json").body(b.clone()); }
            let (err, retry_after) = match rb.send().await { Ok(resp) => { let status = resp.status().as_u16();
            let ra = resp.headers().get("retry-after").and_then(|v| v.to_str().ok()).and_then(|s| s.parse().ok());
            if let Some(lsn) = resp.headers().get("x-db-lsn").and_then(|v| v.to_str().ok()).and_then(|s| s.parse().ok()) { self.observe_lsn(lsn); }
            match resp.bytes().await {
                Ok(raw) => {
                    if (200..300).contains(&status) { return serde_json::from_slice(&raw).map_err(|e| SdkError::Protocol(format!("decode {path}: {e}"))); }
                    (parse_server_error(status, &raw), ra)
                }
                Err(e) => (SdkError::Transport(e), ra),
            } } Err(e) => (SdkError::Transport(e), None), };
            if allow_retry && attempt + 1 < max_attempts && err.is_retryable() {
            tokio::time::sleep(self.inner.retry.delay_for(attempt, retry_after)).await; last_err = Some(err); } else { return Err(err); } }
        Err(last_err.unwrap_or_else(|| SdkError::Protocol("exhausted retries".into()))) }
    pub async fn query(&self, sql: &str, params: Vec<Datum>) -> SdkResult<QueryResult> { self.query_with_opts(sql, params, QueryOptions::default()).await }
    pub async fn query_with_opts(&self, sql: &str, params: Vec<Datum>, opts: QueryOptions) -> SdkResult<QueryResult> {
        let mut h = self.base_headers(opts.database.as_deref(), opts.durability, opts.read_preference);
        if let Some(l) = opts.min_lsn.or_else(|| { let l = self.last_lsn(); (l > 0).then_some(l) }) { set_hdr(&mut h, "x-db-min-lsn", &l.to_string()); }
        if let Some(a) = opts.as_of_lsn { set_hdr(&mut h, "x-db-as-of-lsn", &a.to_string()); }
        if let Some(ik) = opts.idempotency_key.or_else(|| looks_like_write(sql).then(|| Uuid::new_v4().to_string())) { set_hdr(&mut h, "idempotency-key", &ik); }
        let res: QueryResult = self.post_json("/v1/query", h, &WireQueryReq { sql, params: wire_params(&params) }, true).await?;
        self.observe_lsn(res.lsn); Ok(res) } pub async fn query_batch(&self, queries: Vec<Statement>) -> SdkResult<QueryBatchResult> {
        let mut h = self.base_headers(None, None, None);
        if self.last_lsn() > 0 { set_hdr(&mut h, "x-db-min-lsn", &self.last_lsn().to_string()); }
        let res: QueryBatchResult = self.post_json("/v1/query/batch", h, &WireQueryBatchReq { queries: wire_stmts(&queries) }, !queries.iter().any(|q| looks_like_write(&q.sql))).await?;
        self.observe_lsn(res.lsn); Ok(res) }
    pub async fn tx_batch(&self, statements: Vec<Statement>, opts: TxOptions) -> SdkResult<BatchTxResult> {
        let mut h = self.base_headers(None, opts.durability, Some(ReadPreference::Primary));
        if self.last_lsn() > 0 { set_hdr(&mut h, "x-db-min-lsn", &self.last_lsn().to_string()); }
        set_hdr(&mut h, "idempotency-key", &Uuid::new_v4().to_string());
        let res: BatchTxResult = self.post_json("/v1/tx/batch", h, &WireTxBatchReq { isolation: opts.isolation, durability: opts.durability, statements: wire_stmts(&statements) }, true).await?;
        self.observe_lsn(res.commit_lsn); Ok(res) }
    pub async fn query_stream(&self, sql: &str, params: Vec<Datum>) -> SdkResult<QueryStream> {
        let mut h = self.base_headers(None, None, None);
        if self.last_lsn() > 0 { set_hdr(&mut h, "x-db-min-lsn", &self.last_lsn().to_string()); }
        let raw = serde_json::to_vec(&WireQueryReq { sql, params: wire_params(&params) }).map_err(|e| SdkError::Protocol(format!("encode /v1/query/stream: {e}")))?;
        let resp = self.inner.stream_http.post(format!("{}/v1/query/stream", self.inner.base_url)).headers(h).header(CONTENT_TYPE, "application/json").body(raw).send().await?;
        let status = resp.status().as_u16();
        if !(200..300).contains(&status) { return Err(parse_server_error(status, &resp.bytes().await?)); }
        let (mut bs, mut buf) = (resp.bytes_stream(), NdjsonBuf::default()); let header: StreamHeader = loop {
            if let Some(line) = buf.next_line(false) { break serde_json::from_slice(line).map_err(|e| SdkError::Protocol(format!("decode NDJSON header: {e}")))?; }
            match bs.next().await { Some(Ok(chunk)) => buf.push(&chunk), Some(Err(e)) => return Err(SdkError::Transport(e)),
            None => break serde_json::from_slice(buf.next_line(true).ok_or_else(|| SdkError::Protocol("empty NDJSON stream".into()))?).map_err(|e| SdkError::Protocol(format!("decode NDJSON header: {e}")))?,
            } }; self.observe_lsn(header.lsn);
        let rows = futures::stream::unfold((bs, buf, false), |(mut bs, mut buf, mut eof)| async move { loop {
            if let Some(line) = buf.next_line(eof) {
                let parsed = serde_json::from_slice::<Vec<Datum>>(line).map_err(|e| SdkError::Protocol(format!("decode NDJSON row: {e}")));
                return Some((parsed, (bs, buf, eof)));
            }
            if eof { return None; } match bs.next().await { Some(Ok(chunk)) => buf.push(&chunk),
            Some(Err(e)) => return Some((Err(SdkError::Transport(e)), (bs, buf, true))), None => eof = true, } } }).fuse();
        Ok(QueryStream { header, rows: Box::pin(rows) }) } pub async fn begin_tx(&self, opts: TxOptions) -> SdkResult<TransactionHandle> {
        let mut h = self.base_headers(None, opts.durability, Some(ReadPreference::Primary));
        if self.last_lsn() > 0 { set_hdr(&mut h, "x-db-min-lsn", &self.last_lsn().to_string()); }
        let resp: BeginTxResp = self.post_json("/v1/tx/begin", h, &json!({ "isolation": opts.isolation, "read_only": opts.read_only }), true).await?;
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
        } pub async fn transaction<T, F, Fut>(&self, opts: TxOptions, mut f: F) -> SdkResult<T>
    where F: FnMut(TransactionHandle) -> Fut, Fut: Future<Output = SdkResult<(TransactionHandle, T)>> {
        struct TxHelperGuard {
            client: SimpleDbClient,
            tx_id: String,
            headers: HeaderMap,
            finished: Arc<AtomicBool>,
        }
        impl Drop for TxHelperGuard {
            fn drop(&mut self) {
                if self.finished.swap(true, Ordering::SeqCst) { return; }
                let (client, tx_id, h) = (self.client.clone(), self.tx_id.clone(), self.headers.clone());
                if let Ok(handle) = tokio::runtime::Handle::try_current() {
                    handle.spawn(async move {
                        let _ = client.inner.http.post(format!("{}/v1/tx/rollback", client.inner.base_url))
                            .headers(h).json(&json!({ "tx_id": tx_id })).send().await;
                    });
                }
            }
        }
        let max_attempts = self.inner.retry.max_retries + 1; for attempt in 0..max_attempts {
            let mut tx = self.begin_tx(opts.clone()).await?;
            tx.managed_by_helper = true;
            let (tx_id_c, tx_h) = (tx.tx_id.clone(), tx.tx_headers());
            let guard = TxHelperGuard {
                client: self.clone(),
                tx_id: tx_id_c.clone(),
                headers: tx_h.clone(),
                finished: tx.finished.clone(),
            };
            match f(tx).await {
                Ok((tx, val)) => match tx.commit().await {
                    Ok(_) => return Ok(val),
                    Err(e) if attempt + 1 < max_attempts && e.is_safe_to_retry_after_commit() => {
                        if !guard.finished.swap(true, Ordering::SeqCst) {
                            let _ = self.post_json::<Value>("/v1/tx/rollback", tx_h, &json!({ "tx_id": tx_id_c }), false).await;
                        }
                        tokio::time::sleep(self.inner.retry.delay_for(attempt, None)).await;
                    }
                    Err(e) => {
                        if matches!(e, SdkError::Transport(_) | SdkError::Server { http_status: 404 | 502 | 503 | 504, .. }) {
                            guard.finished.store(true, Ordering::SeqCst);
                        } else if !guard.finished.swap(true, Ordering::SeqCst) {
                            let _ = self.post_json::<Value>("/v1/tx/rollback", tx_h, &json!({ "tx_id": tx_id_c }), false).await;
                        }
                        return Err(e);
                    }
                },
                Err(e) if attempt + 1 < max_attempts && e.is_retryable() => {
                    // Explicitly await rollback before retrying so row locks held by the failed attempt are released immediately.
                    if !guard.finished.swap(true, Ordering::SeqCst) {
                        let _ = self.post_json::<Value>("/v1/tx/rollback", tx_h, &json!({ "tx_id": tx_id_c }), false).await;
                    }
                    tokio::time::sleep(self.inner.retry.delay_for(attempt, None)).await;
                }
                Err(e) => {
                    if !guard.finished.swap(true, Ordering::SeqCst) {
                        let _ = self.post_json::<Value>("/v1/tx/rollback", tx_h, &json!({ "tx_id": tx_id_c }), false).await;
                    }
                    return Err(e);
                }
            } } Err(SdkError::Protocol("transaction retries exhausted".into())) }
    pub async fn health(&self) -> SdkResult<Value> { self.send_json_with_retry(reqwest::Method::GET, "/v1/health", HeaderMap::new(), None, true).await }
    pub async fn admin_create_tenant(&self, slug: &str, quota: Option<Value>) -> SdkResult<Value> { let mut body = json!({ "slug": slug });
        if let Some(q) = quota { body["quota"] = q; } self.post_json("/v1/admin/tenants", self.admin_headers(), &body, false).await }
    pub async fn admin_get_tenant(&self, slug: &str) -> SdkResult<Value> { self.send_json_with_retry(reqwest::Method::GET, &format!("/v1/admin/tenants/{}", encode_path_segment(slug)), self.admin_headers(), None, true).await }
    pub async fn admin_diagnostics(&self, kind: &str) -> SdkResult<Value> { self.send_json_with_retry(reqwest::Method::GET, &format!("/v1/admin/diagnostics/{}", encode_path_segment(kind)), self.admin_headers(), None, true).await }
    pub async fn admin_kill_txn(&self, tx_id: &str) -> SdkResult<Value> { self.send_json_with_retry(reqwest::Method::POST, &format!("/v1/admin/diagnostics/txns/{}/kill", encode_path_segment(tx_id)), self.admin_headers(), None, false).await }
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
/// Amortized O(1) cursor-based NDJSON line framer (eliminates O(N^2) Vec::drain per row).
#[derive(Default)]
pub struct NdjsonBuf { data: Vec<u8>, pos: usize }
impl NdjsonBuf {
    pub fn push(&mut self, chunk: &[u8]) {
        if self.pos >= self.data.len() {
            self.data.clear();
            self.pos = 0;
        } else if self.pos >= 65_536 && self.pos * 2 >= self.data.len() {
            self.data.drain(..self.pos);
            self.pos = 0;
        }
        self.data.extend_from_slice(chunk);
    }
    pub fn next_line(&mut self, eof: bool) -> Option<&[u8]> {
        loop {
            let rem = &self.data[self.pos..];
            let (start, mut end) = if let Some(rel) = rem.iter().position(|&b| b == b'\n') {
                let s = self.pos;
                self.pos += rel + 1;
                (s, s + rel)
            } else if eof && !rem.is_empty() {
                let s = self.pos;
                self.pos = self.data.len();
                (s, self.pos)
            } else {
                return None;
            };
            while end > start && matches!(self.data[end - 1], b'\n' | b'\r' | b' ' | b'\t') {
                end -= 1;
            }
            if end > start { return Some(&self.data[start..end]); }
        }
    }
}
pub struct TransactionHandle { client: SimpleDbClient, tx_id: String, read_lsn: Lsn, expires_in_secs: u64, durability: Option<Durability>, finished: Arc<AtomicBool>, managed_by_helper: bool }
impl TransactionHandle { pub fn tx_id(&self) -> &str { &self.tx_id } pub fn read_lsn(&self) -> Lsn { self.read_lsn }
    pub fn expires_in_secs(&self) -> u64 { self.expires_in_secs } fn tx_headers(&self) -> HeaderMap {
        let mut h = self.client.base_headers(None, self.durability, Some(ReadPreference::Primary));
        set_hdr(&mut h, "x-tx-id", &self.tx_id); h }
    pub async fn query(&mut self, sql: &str, params: Vec<Datum>) -> SdkResult<QueryResult> {
        self.client.post_json("/v1/query", self.tx_headers(), &WireTxQueryReq { sql, params: wire_params(&params), tx_id: &self.tx_id }, false).await }
    pub async fn commit(self) -> SdkResult<Lsn> { let mut h = self.tx_headers();
        set_hdr(&mut h, "idempotency-key", &Uuid::new_v4().to_string());
        let (body, max_attempts, mut prior_ambiguous_err) = (json!({ "tx_id": self.tx_id, "durability": self.durability }), self.client.inner.retry.max_retries.saturating_add(1), None);
        for attempt in 0..max_attempts { match self.client.post_json::<CommitTxResp>("/v1/tx/commit", h.clone(), &body, false).await {
            Ok(resp) => { self.finished.store(true, Ordering::SeqCst); self.client.observe_lsn(resp.commit_lsn); return Ok(resp.commit_lsn); }
            Err(err @ SdkError::Server { http_status: 429, .. }) => {
                if attempt + 1 < max_attempts {
                    tokio::time::sleep(self.client.inner.retry.delay_for(attempt, None)).await;
                } else if let Some(prior) = prior_ambiguous_err {
                    self.finished.store(true, Ordering::SeqCst);
                    return Err(prior);
                } else {
                    return Err(err);
                }
            }
            Err(err @ SdkError::Transport(_)) => {
                prior_ambiguous_err = Some(err);
                if attempt + 1 < max_attempts {
                    tokio::time::sleep(self.client.inner.retry.delay_for(attempt, None)).await;
                } else {
                    self.finished.store(true, Ordering::SeqCst);
                    return Err(prior_ambiguous_err.unwrap());
                }
            }
            Err(err @ SdkError::Server { http_status: 502..=504, .. }) => {
                prior_ambiguous_err = Some(err);
                if attempt + 1 < max_attempts {
                    tokio::time::sleep(self.client.inner.retry.delay_for(attempt, None)).await;
                } else {
                    self.finished.store(true, Ordering::SeqCst);
                    return Err(prior_ambiguous_err.unwrap());
                }
            }
            Err(_) if prior_ambiguous_err.is_some() => { self.finished.store(true, Ordering::SeqCst); return Err(prior_ambiguous_err.unwrap()); }
            Err(err @ SdkError::Server { http_status: 404, .. }) => { self.finished.store(true, Ordering::SeqCst); return Err(err); }
            Err(err) => return Err(err), } }
        self.finished.store(true, Ordering::SeqCst);
        Err(prior_ambiguous_err.unwrap_or_else(|| SdkError::Protocol("commit retries exhausted".into()))) }
    pub async fn rollback(self) -> SdkResult<()> { self.finished.store(true, Ordering::SeqCst);
        let _: Value = self.client.post_json("/v1/tx/rollback", self.tx_headers(), &json!({ "tx_id": self.tx_id }), false).await?; Ok(()) }
    }
impl Drop for TransactionHandle { fn drop(&mut self) { if self.managed_by_helper || self.finished.swap(true, Ordering::SeqCst) { return; }
        let (client, tx_id, h) = (self.client.clone(), self.tx_id.clone(), self.tx_headers());
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move { let _ = client.inner.http.post(format!("{}/v1/tx/rollback", client.inner.base_url)).headers(h).json(&json!({ "tx_id": tx_id })).send().await; });
            } } }
fn parse_server_error(status: u16, raw: &[u8]) -> SdkError { if let Ok(env) = serde_json::from_slice::<ErrorEnvelope>(raw) {
        SdkError::Server { http_status: status, code: env.error.code, sql_state: env.error.sql_state, message: env.error.message, retryable: env.error.retryable }
        } else {
        SdkError::Server { http_status: status, code: 1105, sql_state: "HY000".into(), message: String::from_utf8_lossy(raw).into_owned(), retryable: matches!(status, 429 | 502..=504) }
        } }
