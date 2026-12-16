use bytes::Bytes;
use futures::{Stream, StreamExt};
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue};
use reqwest::{Certificate, Identity, Method};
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
use tokio::time::{sleep, timeout};
use uuid::Uuid;

const DEFAULT_REPLICA_COOLDOWN: Duration = Duration::from_secs(5);
const WM_PATHS: &[&str] = &[
    "/v1/query",
    "/v1/query/batch",
    "/v1/tx/begin",
    "/v1/tx/batch",
    "/v1/tx/commit",
];
pub const MAX_NDJSON_BUF_BYTES: usize = 64 * 1024 * 1024;
pub type SdkResult<T> = Result<T, SdkError>;

macro_rules! ensure {
    ($c:expr, $e:expr) => {
        if !$c {
            return Err($e);
        }
    };
}
macro_rules! def_structs {
    ($($(#[$m:meta])* $vis:vis struct $n:ident $(<$($lt:lifetime),*>)? { $($(#[$fm:meta])* $fv:vis $f:ident : $t:ty),* $(,)? })*) => {
        $($(#[$m])* $vis struct $n $(<$($lt),*>)? { $($(#[$fm])* $fv $f: $t),* })*
    };
}
macro_rules! fns {
    () => {};
    ($(#[$m:meta])* $vis:vis fn $f:ident($($a:tt)*) $(-> $r:ty)? => $b:expr; $($t:tt)*) => {
        $(#[$m])* $vis fn $f($($a)*) $(-> $r)? { $b }
        fns!($($t)*);
    };
    ($(#[$m:meta])* $vis:vis async fn $f:ident($($a:tt)*) $(-> $r:ty)? => $b:expr; $($t:tt)*) => {
        $(#[$m])* $vis async fn $f($($a)*) $(-> $r)? { $b }
        fns!($($t)*);
    };
}
macro_rules! builder_setters {
    ($($m:ident($a:ident : $t:ty) => $self:ident.$($f:ident).+ = $e:expr),* $(,)?) => {
        $(pub fn $m(mut $self, $a: $t) -> Self { $self.$($f).+ = $e; $self })*
    };
}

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
    fns! {
        pub fn is_retryable(&self) -> bool => match self { Self::Server { retryable, .. } => *retryable, Self::Transport(e) => e.is_timeout() || e.is_connect(), _ => false };
        /// BUG-46b: strict allowlist of errors guaranteed to reject/abort BEFORE commit.
        pub fn is_safe_to_retry_after_commit(&self) -> bool => matches!(self, Self::Server { http_status: 409 | 429, retryable: true, .. });
    }
}

def_structs! {
    #[derive(Debug, Clone)]
    pub struct RetryPolicy { pub max_retries: u32, pub base_backoff: Duration, pub max_backoff: Duration }
    #[derive(Debug, Clone, Default)]
    pub struct QueryOptions { pub database: Option<String>, pub durability: Option<Durability>, pub read_preference: Option<ReadPreference>, pub min_lsn: Option<Lsn>, pub as_of_lsn: Option<Lsn>, pub idempotency_key: Option<String> }
    #[derive(Debug, Clone, Default)]
    pub struct TxOptions { pub isolation: Option<IsolationLevel>, pub read_only: bool, pub durability: Option<Durability> }
    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct Statement { pub sql: String, #[serde(default)] pub params: Vec<Datum> }
    #[derive(Serialize)]
    struct WireStmt<'a> { sql: &'a str, params: Vec<WireDatum<'a>>, #[serde(skip_serializing_if = "Option::is_none")] tx_id: Option<&'a str> }
    #[derive(Serialize)]
    struct WireQueryBatchReq<'a> { queries: Vec<WireStmt<'a>> }
    #[derive(Serialize)]
    struct WireTxBatchReq<'a> { isolation: Option<IsolationLevel>, durability: Option<Durability>, statements: Vec<WireStmt<'a>> }
    #[derive(Debug, Clone, Deserialize)]
    pub struct QueryResult { pub columns: Vec<ColumnMeta>, #[serde(deserialize_with = "de_response_rows")] pub rows: Vec<Vec<Datum>>, pub rows_affected: u64, pub last_insert_id: Option<u64>, pub lsn: Lsn, pub node_role: NodeRole, pub execution_ms: f64, #[serde(default)] pub new_database: Option<String>, #[serde(default)] pub results: Vec<QueryResult> }
    #[derive(Debug, Clone, Deserialize)]
    pub struct QueryBatchResult { pub results: Vec<QueryResult>, pub lsn: Lsn, pub node_role: NodeRole, pub duration_ms: f64 }
    #[derive(Debug, Clone, Deserialize)]
    pub struct BatchTxResult { pub results: Vec<QueryResult>, pub commit_lsn: Lsn, pub duration_ms: f64 }
    #[derive(Debug, Clone, Deserialize)]
    pub struct StreamHeader { pub columns: Vec<ColumnMeta>, pub lsn: Lsn, pub node_role: NodeRole, pub rows_affected: u64 }
    pub struct QueryStream { pub header: StreamHeader, rows: Pin<Box<dyn Stream<Item = SdkResult<Vec<Datum>>> + Send>> }
    #[derive(Debug, Clone)]
    struct ClientCfg { base_url: String, tenant: String, database: String, api_key: Option<String>, admin_token: Option<String>, durability: Durability, read_preference: ReadPreference, retry: RetryPolicy, request_timeout: Duration }
    #[derive(Debug, Clone)]
    pub struct SimpleDbClientBuilder { cfg: ClientCfg, replica_urls: Vec<String>, connect_timeout: Duration, replica_cooldown: Duration, pool_max_idle: usize, tls: Option<ClientTlsConfig> }
    #[derive(Deserialize)]
    struct BeginTxResp { tx_id: String, read_lsn: Lsn, expires_in_secs: u64 }
    #[derive(Deserialize)]
    struct CommitTxResp { commit_lsn: Lsn }
    #[derive(Deserialize)]
    struct Wm { #[serde(alias = "read_lsn", alias = "commit_lsn")] lsn: u64 }
    #[derive(Deserialize)]
    struct ErrorEnv { error: ErrorDetail }
    #[derive(Deserialize)]
    struct ErrorDetail { code: u16, sql_state: String, message: String, retryable: bool, statement_index: Option<usize> }
}

/// BUG-138: Shared across `for_tenant()` handles via `Arc`. (epoch, cooldown_ms, urls, unhealthy, rr)
struct ReplicaPoolState(Instant, u64, Vec<String>, Vec<AtomicU64>, AtomicUsize);
#[derive(Clone)]
struct ClientInner(
    reqwest::Client,
    reqwest::Client,
    ClientCfg,
    Arc<ReplicaPoolState>,
);
#[derive(Clone)]
pub struct SimpleDbClient(Arc<ClientInner>, Arc<AtomicU64>, Arc<AtomicU64>);
/// R2-02 & BUG-87: O(N) cursor NDJSON line framer with 64 MiB memory bound. (data, pos, scan_pos)
#[derive(Default)]
pub struct NdjsonBuf(Vec<u8>, usize, usize);
// (client, tx_id, read_lsn, expires_in_secs, durability, finished, managed_by_helper)
pub struct TransactionHandle(
    SimpleDbClient,
    String,
    Lsn,
    u64,
    Option<Durability>,
    Arc<AtomicBool>,
    bool,
);

fns! {
    fn cfg_err(m: &str, e: impl std::fmt::Display) -> SdkError => SdkError::Config(format!("{m}: {e}"));
    fn proto_err(m: &str, e: impl std::fmt::Display) -> SdkError => SdkError::Protocol(format!("{m}: {e}"));
    fn dur_str(d: Durability) -> &'static str => match d { Durability::Sync => "sync", Durability::Async => "async" };
    fn rp_str(rp: ReadPreference) -> &'static str => match rp { ReadPreference::Auto => "auto", ReadPreference::Primary => "primary", ReadPreference::Replica => "replica", ReadPreference::ReplicaPrefer => "replica_prefer" };
    fn wire_stmts(stmts: &[Statement]) -> Vec<WireStmt<'_>> => stmts.iter().map(|s| wire_stmt(&s.sql, &s.params, None)).collect();
    fn decode_row_vals(raw: Vec<Value>) -> Result<Vec<Datum>, String> => raw.into_iter().map(|v| Datum::try_from_response_json(&v).map_err(|e| e.to_string())).collect();
    fn decode_response_row_bytes(line: &[u8]) -> SdkResult<Vec<Datum>> => decode_row_vals(serde_json::from_slice(line).map_err(|e| proto_err("decode NDJSON row", e))?).map_err(|e| proto_err("decode NDJSON datum", e));
    fn hdr_u64(h: &HeaderMap, k: &str) -> Option<u64> => h.get(k)?.to_str().ok()?.parse().ok();
    fn encode_json(path: &str, body: &impl Serialize) -> SdkResult<Bytes> => serde_json::to_vec(body).map(Bytes::from).map_err(|e| proto_err(&format!("encode {path}"), e));
    fn is_dash_cmt(b: &[u8], i: usize) -> bool => b[i] == b'-' && b.get(i + 1) == Some(&b'-') && b.get(i + 2).is_none_or(|&c| c.is_ascii_whitespace() || c.is_ascii_control());
    // BUG-87: reject invalid header values instead of silently dropping headers.
    fn try_set_hdr(h: &mut HeaderMap, name: &'static str, val: &str) -> SdkResult<()> => { h.insert(HeaderName::from_static(name), HeaderValue::from_str(val).map_err(|e| SdkError::Config(format!("invalid HTTP header '{name}': {e}")))?); Ok(()) };
    fn set_bearer(h: &mut HeaderMap, tok: Option<&String>, label: &str) -> SdkResult<()> => { if let Some(t) = tok { h.insert(AUTHORIZATION, HeaderValue::from_str(&format!("Bearer {t}")).map_err(|e| SdkError::Config(format!("invalid {label} header: {e}")))?); } Ok(()) };
    fn spawn_rollback(client: SimpleDbClient, tx_id: String, h: HeaderMap) => if let Ok(rt) = tokio::runtime::Handle::try_current() { rt.spawn(async move { let u = format!("{}/v1/tx/rollback", client.0.2.base_url); let _ = client.0.0.post(u).headers(h).json(&json!({ "tx_id": tx_id })).send().await; }); };
    fn encode_path_segment(s: &str) -> String => s.bytes().map(|b| if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') { (b as char).to_string() } else { format!("%{b:02X}") }).collect();
    fn parse_server_error(http_status: u16, raw: &[u8]) -> SdkError => { let d = serde_json::from_slice::<ErrorEnv>(raw).map(|e| e.error).unwrap_or_else(|_| ErrorDetail { code: 1105, sql_state: "HY000".into(), message: String::from_utf8_lossy(raw).into_owned(), retryable: matches!(http_status, 429 | 502..=504), statement_index: None }); SdkError::Server { http_status, code: d.code, sql_state: d.sql_state, message: d.message, retryable: d.retryable, statement_index: d.statement_index } };
}
async fn read_resp_bounded(
    mut resp: reqwest::Response,
    max_bytes: usize,
    truncate: bool,
) -> SdkResult<Bytes> {
    if !truncate && let Some(cl) = resp.content_length() && cl > max_bytes as u64 {
        return Err(SdkError::Protocol(format!(
            "HTTP response body exceeds max size ({max_bytes} bytes)"
        )));
    }
    let init = resp
        .content_length()
        .map_or(0, |n| (n as usize).min(max_bytes).min(64 << 10));
    let mut buf = Vec::with_capacity(init);
    while let Some(chunk) = resp.chunk().await? {
        let next = buf.len().saturating_add(chunk.len());
        if next > max_bytes {
            if truncate {
                let take = max_bytes.saturating_sub(buf.len());
                buf.extend_from_slice(&chunk[..take]);
                break;
            }
            return Err(SdkError::Protocol(format!(
                "HTTP response body exceeds max size ({max_bytes} bytes)"
            )));
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(Bytes::from(buf))
}
fn wire_stmt<'a>(sql: &'a str, params: &'a [Datum], tx_id: Option<&'a str>) -> WireStmt<'a> {
    WireStmt {
        sql,
        params: params.iter().map(WireDatum).collect(),
        tx_id,
    }
}
// BUG-101: decode query responses with `Datum::try_from_response_json`.
fn de_response_rows<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Vec<Vec<Datum>>, D::Error> {
    Vec::<Vec<Value>>::deserialize(d)?
        .into_iter()
        .map(|r| decode_row_vals(r).map_err(serde::de::Error::custom))
        .collect()
}

impl Default for RetryPolicy {
    fns! { fn default() -> Self => Self { max_retries: 3, base_backoff: Duration::from_millis(25), max_backoff: Duration::from_millis(1_000) }; }
}
impl RetryPolicy {
    fns! { fn delay_for(&self, attempt: u32, ra: Option<u64>) -> Duration => ra.map(Duration::from_secs).unwrap_or_else(|| self.base_backoff.saturating_mul(1u32.checked_shl(attempt.min(10)).unwrap_or(1024))).min(self.max_backoff); }
}
impl Statement {
    fns! { pub fn new(sql: impl Into<String>, params: Vec<Datum>) -> Self => Self { sql: sql.into(), params }; }
}
impl QueryStream {
    fns! {
        pub async fn next_row(&mut self) -> Option<SdkResult<Vec<Datum>>> => self.rows.next().await;
        pub async fn collect_all(mut self) -> SdkResult<Vec<Vec<Datum>>> => { let mut out = Vec::new(); while let Some(r) = self.next_row().await { out.push(r?); } Ok(out) };
    }
}

pub struct WireDatum<'a>(pub &'a Datum);
impl Serialize for WireDatum<'_> {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        use serde::ser::{Error, SerializeMap};
        fn tag<S: serde::Serializer>(s: S, k: &str, v: &impl Serialize) -> Result<S::Ok, S::Error> {
            let mut m = s.serialize_map(Some(1))?;
            m.serialize_entry(k, v)?;
            m.end()
        }
        match self.0 {
            Datum::Bytes(b) => tag(s, "$smdb_hex", &hex::encode(b)),
            Datum::Decimal(d) => tag(s, "$smdb_decimal", &d.to_string()),
            Datum::WideDecimal(d) => tag(s, "$smdb_decimal", &d.to_plain_string()),
            Datum::Float64(f) if !f.is_finite() => Err(Error::custom(
                "non-finite float (NaN/Infinity) is not a valid SQL/JSON parameter",
            )),
            Datum::Float64(f) => s.serialize_f64(*f),
            Datum::Date(_) | Datum::Timestamp(_) => {
                let (k, l) = if matches!(self.0, Datum::Date(_)) {
                    ("$smdb_date", "DATE")
                } else {
                    ("$smdb_timestamp", "TIMESTAMP")
                };
                let t = self
                    .0
                    .to_string_lossy()
                    .ok_or_else(|| Error::custom(format!("{l} parameter out of range")))?;
                tag(s, k, &t)
            }
            // BUG-81: wrap Datum::Jsonb so JSON null, scalars, and {"$smdb_*": ...} round-trip losslessly.
            Datum::Jsonb(j) => tag(s, "$smdb_json", &j.as_ref().to_serde_value()),
            other => other.serialize(s),
        }
    }
}

impl SimpleDbClientBuilder {
    fns! {
        pub fn new(base_url: impl Into<String>) -> Self => Self { cfg: ClientCfg { base_url: base_url.into().trim_end_matches('/').into(), tenant: "default".into(), database: "default".into(), api_key: None, admin_token: None, durability: Durability::Sync, read_preference: ReadPreference::Auto, retry: RetryPolicy::default(), request_timeout: Duration::from_secs(30) }, replica_urls: Vec::new(), connect_timeout: Duration::from_secs(5), replica_cooldown: DEFAULT_REPLICA_COOLDOWN, pool_max_idle: 64, tls: None };
    }
    pub fn replicas<I: IntoIterator<Item = S>, S: Into<String>>(mut self, urls: I) -> Self {
        let f = |u: S| u.into().trim_end_matches('/').to_string();
        self.replica_urls = urls.into_iter().map(f).filter(|u| !u.is_empty()).collect();
        self
    }
    pub fn direct_topology<I: IntoIterator<Item = S>, S: Into<String>>(
        primary_url: impl Into<String>,
        replica_urls: I,
    ) -> Self {
        Self::new(primary_url).replicas(replica_urls)
    }
    builder_setters! {
        pool_max_idle(v: usize) => self.pool_max_idle = v.max(1),
        replica_cooldown(d: Duration) => self.replica_cooldown = d,
        tls(c: ClientTlsConfig) => self.tls = Some(c),
        tenant(s: impl Into<String>) => self.cfg.tenant = s.into(),
        database(db: impl Into<String>) => self.cfg.database = db.into(),
        api_key(k: impl Into<String>) => self.cfg.api_key = Some(k.into()),
        admin_token(t: impl Into<String>) => self.cfg.admin_token = Some(t.into()),
        durability(d: Durability) => self.cfg.durability = d,
        read_preference(rp: ReadPreference) => self.cfg.read_preference = rp,
        retry_policy(p: RetryPolicy) => self.cfg.retry = p,
        request_timeout(d: Duration) => self.cfg.request_timeout = d,
    }
    pub fn build(self) -> SdkResult<SimpleDbClient> {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let tls = self
            .tls
            .as_ref()
            .map(|ct| {
                ct.load_pem_parts()
                    .map_err(|e| SdkError::Config(e.to_string()))
            })
            .transpose()?;
        let build_cli = |with_to: bool| -> SdkResult<reqwest::Client> {
            let mut b = reqwest::Client::builder()
                .tcp_nodelay(true)
                .tcp_keepalive(Duration::from_secs(15))
                .no_gzip()
                .no_zstd()
                .pool_max_idle_per_host(self.pool_max_idle)
                .connect_timeout(self.connect_timeout);
            if with_to {
                b = b.timeout(self.cfg.request_timeout);
            } else {
                b = b.read_timeout(self.cfg.request_timeout);
            }
            if let Some((ca, id)) = &tls {
                if let Some(pem) = ca {
                    let cs =
                        Certificate::from_pem_bundle(pem).map_err(|e| cfg_err("parse CA", e))?;
                    ensure!(
                        !cs.is_empty(),
                        SdkError::Config("CA PEM contained no certificates".into())
                    );
                    b = cs.into_iter().fold(b, |b, c| b.add_root_certificate(c));
                }
                if let Some((cert, key)) = id {
                    let pem = [cert.as_slice(), b"\n", key.as_slice()].concat();
                    let ident =
                        Identity::from_pem(&pem).map_err(|e| cfg_err("parse mTLS identity", e))?;
                    b = b.identity(ident);
                }
            }
            b.build().map_err(|e| cfg_err("build HTTP client", e))
        };
        let (http, stream_http) = (build_cli(true)?, build_cli(false)?);
        let un = self
            .replica_urls
            .iter()
            .map(|_| AtomicU64::new(0))
            .collect();
        let cd = self.replica_cooldown.as_millis().min(u64::MAX as u128) as u64;
        let pool = ReplicaPoolState(
            Instant::now(),
            cd,
            self.replica_urls,
            un,
            AtomicUsize::new(0),
        );
        let inner = ClientInner(http, stream_http, self.cfg, Arc::new(pool));
        Ok(SimpleDbClient::from_inner(Arc::new(inner)))
    }
}

impl ReplicaPoolState {
    fns! {
        #[inline] fn now_ms(&self) -> u64 => self.0.elapsed().as_millis().min(u64::MAX as u128) as u64;
        #[inline] fn mark_unhealthy(&self, idx: usize) => self.3[idx].store(self.now_ms().saturating_add(self.1.max(1)), Ordering::Release);
    }
    fn candidates<'a>(
        &'a self,
        primary: &'a str,
        pref: ReadPreference,
    ) -> Vec<(Option<usize>, &'a str)> {
        let n = self.2.len();
        if n == 0 || pref == ReadPreference::Primary {
            return vec![(None, primary)];
        }
        let cursor = self.4.fetch_add(1, Ordering::Relaxed);
        if pref == ReadPreference::Auto && cursor.is_multiple_of(n + 1) {
            return vec![(None, primary)];
        }
        let now = self.now_ms();
        let item = |s: usize| {
            let i = (cursor + s) % n;
            (Some(i), self.2[i].as_str())
        };
        let mut out: Vec<_> = (0..n)
            .map(item)
            .filter(|&(i, _)| self.3[i.unwrap()].load(Ordering::Acquire) <= now)
            .collect();
        if pref != ReadPreference::Replica {
            out.push((None, primary));
        } else if out.is_empty() {
            out.extend((0..n).map(item));
        }
        out
    }
}

pub fn looks_like_write(sql: &str) -> bool {
    const RO: [&[u8]; 6] = [
        b"SELECT",
        b"SHOW",
        b"DESCRIBE",
        b"DESC",
        b"EXPLAIN",
        b"WITH",
    ];
    const LK: [&[u8]; 4] = [b"LOCK", b"IN", b"SHARE", b"MODE"];
    let (bytes, len) = (sql.as_bytes(), sql.len());
    let (mut i, mut first_kw, mut prev_kw, mut lock_st) = (0usize, None::<&[u8]>, &b""[..], 0u8);
    let (mut seen_semi, mut has_lock, mut has_dml, mut has_analyze) = (false, false, false, false);
    let any_kw = |t: &[u8], ks: &[&[u8]]| ks.iter().any(|k| t.eq_ignore_ascii_case(k));
    while i < len {
        match bytes[i] {
            b if b.is_ascii_whitespace() => i += 1,
            b';' => (seen_semi, prev_kw, lock_st, i) = (true, b"", 0, i + 1),
            b if b == b'#' || is_dash_cmt(bytes, i) => {
                i = bytes[i..]
                    .iter()
                    .position(|&c| c == b'\n')
                    .map_or(len, |p| i + p);
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                if bytes.get(i + 2) == Some(&b'!') {
                    i += 3;
                    let end = (i + 6).min(len);
                    while i < end && bytes[i].is_ascii_digit() {
                        i += 1;
                    }
                } else {
                    let end = bytes[i + 2..].windows(2).position(|w| w == b"*/");
                    i = end.map_or(len, |p| i + p + 4);
                }
            }
            b'*' if bytes.get(i + 1) == Some(&b'/') => i += 2,
            _ if seen_semi => return true,
            b @ (b'\'' | b'"') => {
                i += 1;
                while i < len {
                    let c = bytes[i];
                    i += 1;
                    if (c == b'\\' && i < len) || (c == b && bytes.get(i) == Some(&b)) {
                        i += 1;
                    } else if c == b {
                        break;
                    }
                }
                (prev_kw, lock_st) = (b"", 0);
            }
            b'`' => {
                i += 1;
                let mut ident = Vec::new();
                while i < len {
                    let c = bytes[i];
                    i += 1;
                    if c == b'`' {
                        if bytes.get(i) == Some(&b'`') {
                            ident.push(b'`');
                            i += 1;
                        } else {
                            break;
                        }
                    } else {
                        ident.push(c);
                    }
                }
                if any_kw(&ident, &[b"GET_LOCK", b"RELEASE_LOCK", b"LAST_INSERT_ID"]) {
                    return true;
                }
                (prev_kw, lock_st) = (b"", 0);
            }
            b if b.is_ascii_alphanumeric() || b == b'_' => {
                let start = i;
                while i < len && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                let tok = &bytes[start..i];
                if first_kw.is_none() {
                    first_kw = Some(tok);
                    if !any_kw(tok, &RO) {
                        return true;
                    }
                }
                if any_kw(tok, &[b"GET_LOCK", b"RELEASE_LOCK", b"LAST_INSERT_ID"]) {
                    return true;
                }
                has_lock |=
                    prev_kw.eq_ignore_ascii_case(b"FOR") && any_kw(tok, &[b"UPDATE", b"SHARE"]);
                let nxt = (lock_st > 0 && tok.eq_ignore_ascii_case(LK[lock_st as usize]))
                    .then_some(lock_st + 1);
                lock_st = if tok.eq_ignore_ascii_case(b"LOCK") {
                    1
                } else {
                    nxt.unwrap_or(0)
                };
                if lock_st == 4 {
                    (has_lock, lock_st) = (true, 0);
                }
                has_analyze |= tok.eq_ignore_ascii_case(b"ANALYZE");
                has_dml |= any_kw(tok, &[b"INSERT", b"UPDATE", b"DELETE", b"REPLACE"]);
                prev_kw = tok;
            }
            _ => (prev_kw, lock_st, i) = (b"", 0, i + 1),
        }
    }
    first_kw.is_some_and(|f| {
        has_lock
            || (f.eq_ignore_ascii_case(b"WITH") && has_dml)
            || (f.eq_ignore_ascii_case(b"EXPLAIN") && has_analyze && has_dml)
    })
}

async fn next_ndjson<T, S: Stream<Item = Result<Bytes, reqwest::Error>> + Unpin>(
    bs: &mut S,
    buf: &mut NdjsonBuf,
    eof: &mut bool,
    chunk_to: Duration,
    parse: impl FnOnce(&[u8]) -> SdkResult<T>,
) -> Option<SdkResult<T>> {
    loop {
        if let Some(line) = buf.next_line(*eof) {
            return Some(parse(line));
        }
        if *eof {
            return None;
        }
        let step = match timeout(chunk_to, bs.next()).await {
            Ok(Some(Ok(c))) => buf.try_push(&c),
            Ok(Some(Err(e))) => Err(SdkError::Transport(e)),
            Ok(None) => {
                *eof = true;
                continue;
            }
            Err(_) => Err(SdkError::Protocol(
                "query_stream body chunk timed out".into(),
            )),
        };
        if let Err(e) = step {
            *eof = true;
            return Some(Err(e));
        }
    }
}

impl SimpleDbClient {
    fns! {
        fn from_inner(inner: Arc<ClientInner>) -> Self => Self(inner, Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
        pub fn builder(base_url: impl Into<String>) -> SimpleDbClientBuilder => SimpleDbClientBuilder::new(base_url);
        pub fn new_session(&self) -> Self => Self::from_inner(self.0.clone());
        pub fn last_lsn(&self) -> Lsn => self.1.load(Ordering::Acquire);
        pub fn last_global_ts(&self) -> u64 => self.2.load(Ordering::Acquire);
        pub fn observe_lsn(&self, lsn: Lsn) => { self.1.fetch_max(lsn, Ordering::AcqRel); };
        pub fn for_tenant(&self, tenant: impl Into<String>, api_key: Option<String>) -> Self => { let mut inner = (*self.0).clone(); (inner.2.tenant, inner.2.api_key) = (tenant.into(), api_key); Self::from_inner(Arc::new(inner)) };
        fn observe_headers(&self, h: &HeaderMap) -> (bool, bool) => { let gts = h.contains_key("x-db-global-ts"); let is_dist = gts || h.contains_key("x-db-catalog-version"); if let Some(ts) = hdr_u64(h, "x-db-global-ts") { self.2.fetch_max(ts, Ordering::AcqRel); } else if !is_dist && let Some(lsn) = hdr_u64(h, "x-db-lsn") { self.observe_lsn(lsn); } (gts || h.contains_key("x-db-lsn"), is_dist) };
        fn base_headers(&self, db: Option<&str>, dur: Option<Durability>, rp: Option<ReadPreference>, auto_lsn: bool) -> SdkResult<HeaderMap> => { let (cfg, mut h) = (&self.0.2, HeaderMap::new()); try_set_hdr(&mut h, "x-db-tenant", &cfg.tenant)?; try_set_hdr(&mut h, "x-db-database", db.unwrap_or(&cfg.database))?; h.insert(HeaderName::from_static("x-db-durability"), HeaderValue::from_static(dur_str(dur.unwrap_or(cfg.durability)))); h.insert(HeaderName::from_static("x-db-read-preference"), HeaderValue::from_static(rp_str(rp.unwrap_or(cfg.read_preference)))); set_bearer(&mut h, cfg.api_key.as_ref(), "API key")?; for (k, v) in [("x-db-min-global-ts", self.last_global_ts()), ("x-db-min-lsn", if auto_lsn { self.last_lsn() } else { 0 })] { if v > 0 { try_set_hdr(&mut h, k, &v.to_string())?; } } Ok(h) };
        pub async fn query(&self, sql: &str, params: Vec<Datum>) -> SdkResult<QueryResult> => self.query_with_opts(sql, params, QueryOptions::default()).await;
        #[allow(clippy::possible_missing_else)] pub async fn query_with_opts(&self, sql: &str, params: Vec<Datum>, opts: QueryOptions) -> SdkResult<QueryResult> => { let mut h = self.base_headers(opts.database.as_deref(), opts.durability, opts.read_preference, false)?; if let Some(l) = opts.min_lsn.or_else(|| opts.as_of_lsn.is_none().then(|| self.last_lsn()).filter(|&l| l > 0)) { try_set_hdr(&mut h, "x-db-min-lsn", &l.to_string())?; } if let Some(a) = opts.as_of_lsn { h.remove("x-db-min-global-ts"); try_set_hdr(&mut h, "x-db-as-of-lsn", &a.to_string())?; } let is_w = looks_like_write(sql); if let Some(ik) = opts.idempotency_key.or_else(|| is_w.then(|| Uuid::new_v4().to_string())) { try_set_hdr(&mut h, "idempotency-key", &ik)?; } let ro = (!is_w).then(|| opts.read_preference.unwrap_or(self.0.2.read_preference)); self.post("/v1/query", h, &wire_stmt(sql, &params, None), ro, true).await };
        pub async fn query_batch(&self, queries: Vec<Statement>) -> SdkResult<QueryBatchResult> => { let h = self.base_headers(None, None, None, true)?; let ro = !queries.iter().any(|q| looks_like_write(&q.sql)); self.post("/v1/query/batch", h, &WireQueryBatchReq { queries: wire_stmts(&queries) }, ro.then_some(self.0.2.read_preference), ro).await };
        pub async fn tx_batch(&self, statements: Vec<Statement>, opts: TxOptions) -> SdkResult<BatchTxResult> => { let mut h = self.base_headers(None, opts.durability, Some(ReadPreference::Primary), true)?; try_set_hdr(&mut h, "idempotency-key", &Uuid::new_v4().to_string())?; self.post("/v1/tx/batch", h, &WireTxBatchReq { isolation: opts.isolation, durability: opts.durability, statements: wire_stmts(&statements) }, None, true).await };
        pub async fn begin_tx(&self, opts: TxOptions) -> SdkResult<TransactionHandle> => { let h = self.base_headers(None, opts.durability, Some(ReadPreference::Primary), true)?; let r: BeginTxResp = self.post("/v1/tx/begin", h, &json!({ "isolation": opts.isolation, "read_only": opts.read_only }), None, true).await?; Ok(TransactionHandle(self.clone(), r.tx_id, r.read_lsn, r.expires_in_secs, opts.durability, Arc::new(AtomicBool::new(false)), false)) };
        async fn admin_req(&self, m: Method, path: &str, body: Option<&Value>, retry: bool) -> SdkResult<Value> => { let mut h = HeaderMap::new(); set_bearer(&mut h, self.0.2.admin_token.as_ref(), "admin token")?; let raw = body.map(|b| encode_json(path, b)).transpose()?; self.send_req(&self.0.2.base_url, m, path, h, raw, retry).await };
        pub async fn health(&self) -> SdkResult<Value> => self.send_req(&self.0.2.base_url, Method::GET, "/v1/health", HeaderMap::new(), None, true).await;
        pub async fn admin_create_tenant(&self, slug: &str, quota: Option<Value>) -> SdkResult<Value> => { let b = quota.map_or_else(|| json!({ "slug": slug }), |q| json!({ "slug": slug, "quota": q })); self.admin_req(Method::POST, "/v1/admin/tenants", Some(&b), false).await };
        pub async fn admin_get_tenant(&self, slug: &str) -> SdkResult<Value> => self.admin_req(Method::GET, &format!("/v1/admin/tenants/{}", encode_path_segment(slug)), None, true).await;
        pub async fn admin_diagnostics(&self, kind: &str) -> SdkResult<Value> => self.admin_req(Method::GET, &format!("/v1/admin/diagnostics/{}", encode_path_segment(kind)), None, true).await;
        pub async fn admin_kill_txn(&self, tx_id: &str) -> SdkResult<Value> => self.admin_req(Method::POST, &format!("/v1/admin/diagnostics/txns/{}/kill", encode_path_segment(tx_id)), None, false).await;
    }
    async fn failover<'a, T, F: FnMut(&'a str, bool) -> Fut, Fut: Future<Output = SdkResult<T>>>(
        &'a self,
        ro: bool,
        pref: ReadPreference,
        proto_failover: bool,
        mut f: F,
    ) -> SdkResult<T> {
        let base = self.0.2.base_url.as_str();
        let cands = if ro && !self.0.3.2.is_empty() {
            self.0.3.candidates(base, pref)
        } else {
            vec![(None, base)]
        };
        for (pos, &(rep_idx, url)) in cands.iter().enumerate() {
            let is_last = pos + 1 == cands.len();
            // BUG-123: try failing/stale replica once before immediate sibling/primary failover.
            match f(url, !(rep_idx.is_some() && !is_last)).await {
                Ok(v) => {
                    if let Some(idx) = rep_idx {
                        self.0.3.3[idx].store(0, Ordering::Release);
                    }
                    return Ok(v);
                }
                Err(e) => {
                    let is_transient = matches!(
                        e,
                        SdkError::Transport(_)
                            | SdkError::Server {
                                http_status: 429 | 502..=504,
                                ..
                            }
                    );
                    let fail = is_transient || (proto_failover && matches!(e, SdkError::Protocol(_)));
                    let Some(idx) = rep_idx.filter(|_| fail) else {
                        return Err(e);
                    };
                    let keep_healthy = matches!(
                        &e,
                        SdkError::Server { http_status: 429, .. }
                    ) || matches!(
                        &e,
                        SdkError::Server { http_status: 503, message, .. }
                            if message.to_ascii_lowercase().contains("replica stale")
                    );
                    if !keep_healthy {
                        self.0.3.mark_unhealthy(idx);
                    }
                    if is_last {
                        return Err(e);
                    }
                }
            }
        }
        Err(SdkError::Protocol("exhausted read endpoints".into()))
    }
    async fn send_req<T: for<'de> Deserialize<'de>>(
        &self,
        base: &str,
        method: Method,
        path: &str,
        headers: HeaderMap,
        body: Option<Bytes>,
        allow_retry: bool,
    ) -> SdkResult<T> {
        let (url, mut attempt) = (format!("{base}{path}"), 0u32);
        loop {
            let mut rb = self
                .0
                .0
                .request(method.clone(), &url)
                .headers(headers.clone());
            if let Some(ref b) = body {
                rb = rb.header(CONTENT_TYPE, "application/json").body(b.clone());
            }
            let (err, ra) = match rb.send().await {
                Ok(resp) => {
                    let (st, ra) = (
                        resp.status().as_u16(),
                        hdr_u64(resp.headers(), "retry-after"),
                    );
                    let (has_wm, is_dist) = self.observe_headers(resp.headers());
                    let is_ok = (200..300).contains(&st);
                    let cap = if is_ok { MAX_NDJSON_BUF_BYTES } else { 64 << 10 };
                    match read_resp_bounded(resp, cap, !is_ok).await {
                        Ok(raw) if is_ok => {
                            let dec = serde_json::from_slice(&raw)
                                .map_err(|e| proto_err(&format!("decode {path}"), e))?;
                            if !has_wm
                                && !is_dist
                                && WM_PATHS.contains(&path)
                                && let Ok(w) = serde_json::from_slice::<Wm>(&raw)
                            {
                                self.observe_lsn(w.lsn);
                            }
                            return Ok(dec);
                        }
                        Ok(raw) => (parse_server_error(st, &raw), ra),
                        Err(e) => (e, ra),
                    }
                }
                Err(e) => (SdkError::Transport(e), None),
            };
            if !allow_retry || attempt >= self.0.2.retry.max_retries || !err.is_retryable() {
                return Err(err);
            }
            sleep(self.0.2.retry.delay_for(attempt, ra)).await;
            attempt += 1;
        }
    }
    async fn post<T: for<'de> Deserialize<'de>>(
        &self,
        path: &str,
        h: HeaderMap,
        body: &impl Serialize,
        ro: Option<ReadPreference>,
        retry: bool,
    ) -> SdkResult<T> {
        let raw = encode_json(path, body)?;
        let Some(pref) = ro else {
            return self
                .send_req(&self.0.2.base_url, Method::POST, path, h, Some(raw), retry)
                .await;
        };
        self.failover(true, pref, false, |base, tr| {
            let (h, raw) = (h.clone(), raw.clone());
            async move {
                self.send_req(base, Method::POST, path, h, Some(raw), retry && tr)
                    .await
            }
        })
        .await
    }
    pub async fn query_stream(&self, sql: &str, params: Vec<Datum>) -> SdkResult<QueryStream> {
        let h = self.base_headers(None, None, None, true)?;
        let raw = encode_json("/v1/query/stream", &wire_stmt(sql, &params, None))?;
        let to = self.0.2.request_timeout;
        fn to_err(m: &'static str) -> impl FnOnce(tokio::time::error::Elapsed) -> SdkError {
            move |_| SdkError::Protocol(m.into())
        }
        // BUG-87 + BUG-123 + BUG-137: bounded header/error-body timeout + replica failover.
        let resp = self
            .failover(
                !looks_like_write(sql),
                self.0.2.read_preference,
                true,
                |base, _| {
                    let (h, raw) = (h.clone(), raw.clone());
                    async move {
                        let u = format!("{base}/v1/query/stream");
                        let req = self
                            .0
                            .1
                            .post(u)
                            .headers(h)
                            .header(CONTENT_TYPE, "application/json");
                        let resp = timeout(to, req.body(raw).send())
                            .await
                            .map_err(to_err("query_stream response header timed out"))??;
                        let st = resp.status().as_u16();
                        if (200..300).contains(&st) {
                            return Ok(resp);
                        }
                        let body = timeout(to, read_resp_bounded(resp, 64 << 10, true))
                            .await
                            .map_err(to_err("query_stream error body timed out"))??;
                        Err(parse_server_error(st, &body))
                    }
                },
            )
            .await?;
        // SRV-P1-2: Observe distributed headers and avoid poisoning last_lsn.
        let (_, is_dist) = self.observe_headers(resp.headers());
        let (mut bs, mut buf, mut eof) = (resp.bytes_stream(), NdjsonBuf::default(), false);
        let hdr_fut = next_ndjson(&mut bs, &mut buf, &mut eof, to, |l| {
            serde_json::from_slice::<StreamHeader>(l)
                .map_err(|e| proto_err("decode NDJSON header", e))
        });
        let header = timeout(to, hdr_fut)
            .await
            .map_err(to_err("query_stream NDJSON header timed out"))?
            .ok_or_else(|| SdkError::Protocol("empty NDJSON stream".into()))??;
        if !is_dist {
            self.observe_lsn(header.lsn);
        }
        let rows = futures::stream::unfold(
            (bs, buf, eof),
            move |(mut bs, mut buf, mut eof)| async move {
                let item =
                    next_ndjson(&mut bs, &mut buf, &mut eof, to, decode_response_row_bytes).await?;
                Some((item, (bs, buf, eof)))
            },
        )
        .fuse();
        Ok(QueryStream {
            header,
            rows: Box::pin(rows),
        })
    }
    pub async fn transaction<
        T,
        F: FnMut(TransactionHandle) -> Fut,
        Fut: Future<Output = SdkResult<(TransactionHandle, T)>>,
    >(
        &self,
        opts: TxOptions,
        mut f: F,
    ) -> SdkResult<T> {
        struct Guard(SimpleDbClient, String, HeaderMap, Arc<AtomicBool>);
        impl Drop for Guard {
            fns! { fn drop(&mut self) => if !self.3.swap(true, Ordering::SeqCst) { spawn_rollback(self.0.clone(), self.1.clone(), self.2.clone()); }; }
        }
        let mut attempt = 0u32;
        loop {
            let more = attempt < self.0.2.retry.max_retries;
            let mut tx = self.begin_tx(opts.clone()).await?;
            tx.6 = true;
            let (tx_id, tx_h) = (tx.1.clone(), tx.tx_headers()?);
            let guard = Guard(self.clone(), tx_id.clone(), tx_h.clone(), tx.5.clone());
            let (err, can_retry) = match f(tx).await {
                Ok((tx, val)) => match tx.commit().await {
                    Ok(_) => return Ok(val),
                    Err(e) => {
                        let retry = more && e.is_safe_to_retry_after_commit();
                        let ambig = matches!(
                            e,
                            SdkError::Transport(_)
                                | SdkError::Server {
                                    http_status: 404 | 502..=504,
                                    ..
                                }
                        );
                        if !retry && ambig {
                            guard.3.store(true, Ordering::SeqCst);
                        }
                        (e, retry)
                    }
                },
                Err(e) => {
                    let r = more && e.is_retryable();
                    (e, r)
                }
            };
            if !guard.3.swap(true, Ordering::SeqCst) {
                let b = json!({ "tx_id": tx_id });
                let _ = self
                    .post::<Value>("/v1/tx/rollback", tx_h, &b, None, false)
                    .await;
            }
            if !can_retry {
                return Err(err);
            }
            sleep(self.0.2.retry.delay_for(attempt, None)).await;
            attempt += 1;
        }
    }
}

impl NdjsonBuf {
    fns! {
        pub fn buffered_len(&self) -> usize => self.0.len().saturating_sub(self.1);
        pub fn try_push(&mut self, chunk: &[u8]) -> SdkResult<()> => { ensure!(self.buffered_len().saturating_add(chunk.len()) <= MAX_NDJSON_BUF_BYTES, SdkError::Protocol(format!("NDJSON stream buffer exceeded {MAX_NDJSON_BUF_BYTES} byte limit"))); self.push(chunk); Ok(()) };
        pub fn push(&mut self, chunk: &[u8]) => { if self.1 >= self.0.len() { self.0.clear(); (self.1, self.2) = (0, 0); } else if self.1 >= 65_536 && self.1 * 2 >= self.0.len() { self.0.drain(..self.1); (self.2, self.1) = (self.2.saturating_sub(self.1), 0); } self.0.extend_from_slice(chunk); };
    }
    pub fn next_line(&mut self, eof: bool) -> Option<&[u8]> {
        loop {
            let (s, scan) = (self.1, self.2.max(self.1));
            let (mut end, next) = match self.0[scan..].iter().position(|&b| b == b'\n') {
                Some(rel) => (scan + rel, scan + rel + 1),
                None if eof && s < self.0.len() => (self.0.len(), self.0.len()),
                None => {
                    self.2 = self.0.len();
                    return None;
                }
            };
            (self.1, self.2) = (next, next);
            while end > s && matches!(self.0[end - 1], b'\n' | b'\r' | b' ' | b'\t') {
                end -= 1;
            }
            if end > s {
                return Some(&self.0[s..end]);
            }
        }
    }
}

impl TransactionHandle {
    fns! {
        pub fn tx_id(&self) -> &str => &self.1;
        pub fn read_lsn(&self) -> Lsn => self.2;
        pub fn expires_in_secs(&self) -> u64 => self.3;
        fn tx_headers(&self) -> SdkResult<HeaderMap> => { let mut h = self.0.base_headers(None, self.4, Some(ReadPreference::Primary), false)?; try_set_hdr(&mut h, "x-tx-id", &self.1)?; Ok(h) };
        pub async fn query(&mut self, sql: &str, params: Vec<Datum>) -> SdkResult<QueryResult> => self.0.post("/v1/query", self.tx_headers()?, &wire_stmt(sql, &params, Some(&self.1)), None, false).await;
        pub async fn rollback(self) -> SdkResult<()> => { self.5.store(true, Ordering::SeqCst); let _: Value = self.0.post("/v1/tx/rollback", self.tx_headers()?, &json!({ "tx_id": self.1 }), None, false).await?; Ok(()) };
    }
    pub async fn commit(self) -> SdkResult<Lsn> {
        let mut h = self.tx_headers()?;
        try_set_hdr(&mut h, "idempotency-key", &Uuid::new_v4().to_string())?;
        let body = json!({ "tx_id": self.1, "durability": self.4 });
        let (mut attempt, mut prior_ambig) = (0u32, None);
        loop {
            let more = attempt < self.0.0.2.retry.max_retries;
            let res: SdkResult<CommitTxResp> = self
                .0
                .post("/v1/tx/commit", h.clone(), &body, None, false)
                .await;
            match res {
                Ok(r) => {
                    self.5.store(true, Ordering::SeqCst);
                    return Ok(r.commit_lsn);
                }
                Err(e) => {
                    let ambig = matches!(
                        e,
                        SdkError::Transport(_)
                            | SdkError::Server {
                                http_status: 502..=504,
                                ..
                            }
                    );
                    let is_429 = matches!(
                        e,
                        SdkError::Server {
                            http_status: 429,
                            ..
                        }
                    );
                    let is_404 = matches!(
                        e,
                        SdkError::Server {
                            http_status: 404,
                            ..
                        }
                    );
                    if ambig {
                        prior_ambig = Some(e);
                        if !more {
                            self.5.store(true, Ordering::SeqCst);
                            return Err(prior_ambig.unwrap());
                        }
                    } else if !is_429 || !more {
                        if prior_ambig.is_some() || is_404 {
                            self.5.store(true, Ordering::SeqCst);
                        }
                        return Err(prior_ambig.unwrap_or(e));
                    }
                    sleep(self.0.0.2.retry.delay_for(attempt, None)).await;
                    attempt += 1;
                }
            }
        }
    }
}
impl Drop for TransactionHandle {
    fns! { fn drop(&mut self) => if !self.6 && !self.5.swap(true, Ordering::SeqCst) && let Ok(h) = self.tx_headers() { spawn_rollback(self.0.clone(), self.1.clone(), h); }; }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    async fn spawn_http_stub(status: &'static str, body: &'static str) -> String {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((mut s, _)) = l.accept().await else { break };
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let _ = s.read(&mut buf).await;
                    let resp = format!(
                        "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = s.write_all(resp.as_bytes()).await;
                });
            }
        });
        format!("http://{addr}")
    }

    #[tokio::test]
    async fn r2_sdk_failover_handles_429_502_504_on_replicas() {
        let rep_429 = spawn_http_stub(
            "429 Too Many Requests",
            r#"{"error":{"code":1205,"sql_state":"HY000","message":"rate limited","retryable":true}}"#,
        )
        .await;
        let rep_502 = spawn_http_stub(
            "502 Bad Gateway",
            r#"{"error":{"code":1105,"sql_state":"HY000","message":"bad gateway","retryable":true}}"#,
        )
        .await;
        let primary = spawn_http_stub(
            "200 OK",
            r#"{"columns":[{"name":"x","type":"INT"}],"rows":[[42]],"rows_affected":0,"lsn":7,"node_role":"primary","execution_ms":0.1}"#,
        )
        .await;

        let cli = SimpleDbClient::builder(&primary)
            .replicas([rep_429, rep_502])
            .read_preference(ReadPreference::ReplicaPrefer)
            .build()
            .unwrap();
        let res = cli.query("SELECT 42", vec![]).await.unwrap();
        assert_eq!(res.rows, vec![vec![Datum::Int64(42)]]);
        // Replica 0 (HTTP 429) stays healthy; replica 1 (HTTP 502) is marked unhealthy.
        assert_eq!(cli.0.3.3[0].load(Ordering::Acquire), 0);
        assert!(cli.0.3.3[1].load(Ordering::Acquire) > 0);
    }

    #[test]
    fn r3_sdk_looks_like_write_backtick_quoted_writer_functions() {
        for sql in [
            "SELECT `GET_LOCK`('a', 0)",
            "SELECT `release_lock`('a')",
            "SELECT `LAST_INSERT_ID`()",
            "SELECT `get_lock`('k', 1) FROM dual",
        ] {
            assert!(
                looks_like_write(sql),
                "SDK must route `{sql}` to primary (looks_like_write == true)"
            );
        }
        assert!(!looks_like_write("SELECT `id`, `name` FROM `users` WHERE `id` = 1"));
    }
}
