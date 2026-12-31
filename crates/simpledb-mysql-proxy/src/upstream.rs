use crate::config::{MysqlProxyConfig, ProxyError as E, ProxyMetrics, ProxyResult as Res};
use bytes::{BufMut, Bytes, BytesMut};
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue};
use reqwest::{Certificate, Client, Identity, Method, Url, redirect::Policy};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use simpledb_common::native::{
    GENERATION_MISMATCH, HEADER_CLUSTER, HEADER_GENERATION, Identity as ClusterIdentity,
};
use simpledb_common::observability::HDR_TRACEPARENT;
use simpledb_common::{
    ColumnMeta, Datum, Durability, IsolationLevel as Iso, Lsn, ReadPreference as Rp, SqlWarning,
};

pub const WIRE_QUERY_REQ_BIN_CONTENT_TYPE: &str = "application/vnd.simpledb.query-v1";
pub const WIRE_MULTI_BIN_CONTENT_TYPE: &str = "application/vnd.simpledb.multi-v1";
const WIRE_QUERY_REQ_MAGIC: [u8; 4] = *b"SDQ1";

tokio::task_local! {
    pub(crate) static PROXY_TRACEPARENT: String;
}
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
};
use std::time::{Duration, Instant};
use uuid::Uuid;

struct WireDatum<'a>(&'a Datum);
impl Serialize for WireDatum<'_> {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        use serde::ser::{Error, SerializeMap};
        fn tag<S: serde::Serializer, V: Serialize>(s: S, k: &str, v: V) -> Result<S::Ok, S::Error> {
            let mut m = s.serialize_map(Some(1))?;
            m.serialize_entry(k, &v)?;
            m.end()
        }
        let ls = || {
            self.0
                .to_string_lossy()
                .ok_or_else(|| S::Error::custom("temporal"))
        };
        match self.0 {
            Datum::Bytes(b) => tag(s, "$smdb_hex", hex::encode(b)),
            Datum::Decimal(d) => tag(s, "$smdb_decimal", d.to_string()),
            Datum::WideDecimal(d) => tag(s, "$smdb_decimal", d.to_plain_string()),
            Datum::Float64(f) if !f.is_finite() => Err(S::Error::custom("non-finite float")),
            Datum::Float64(f) => s.serialize_f64(*f),
            Datum::Date(_) => tag(s, "$smdb_date", ls()?),
            Datum::Timestamp(_) => tag(s, "$smdb_timestamp", ls()?),
            Datum::Time(_) => tag(s, "$smdb_time", ls()?),
            Datum::Jsonb(j) => tag(s, "$smdb_json", j.as_ref().to_serde_value()),
            other => other.serialize(s),
        }
    }
}

struct WireParams<'a>(&'a [Datum]);
impl Serialize for WireParams<'_> {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeSeq;
        let mut seq = s.serialize_seq(Some(self.0.len()))?;
        for d in self.0 {
            seq.serialize_element(&WireDatum(d))?;
        }
        seq.end()
    }
}

#[repr(transparent)]
struct Cell(Datum);
impl<'de> Deserialize<'de> for Cell {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        use serde::de::{self, MapAccess, SeqAccess, Visitor, value::*};
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = Cell;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("cell")
            }
            fn visit_unit<E: de::Error>(self) -> Result<Cell, E> {
                Ok(Cell(Datum::Null))
            }
            fn visit_bool<E: de::Error>(self, v: bool) -> Result<Cell, E> {
                Ok(Cell(Datum::Bool(v)))
            }
            fn visit_i64<E: de::Error>(self, v: i64) -> Result<Cell, E> {
                Ok(Cell(Datum::Int64(v)))
            }
            fn visit_u64<E: de::Error>(self, v: u64) -> Result<Cell, E> {
                Ok(Cell(
                    i64::try_from(v).map_or(Datum::UInt64(v), Datum::Int64),
                ))
            }
            fn visit_f64<E: de::Error>(self, v: f64) -> Result<Cell, E> {
                Ok(Cell(Datum::Float64(v)))
            }
            fn visit_str<E: de::Error>(self, v: &str) -> Result<Cell, E> {
                Ok(Cell(Datum::String(v.into())))
            }
            fn visit_string<E: de::Error>(self, v: String) -> Result<Cell, E> {
                Ok(Cell(Datum::String(v)))
            }
            fn visit_seq<A: SeqAccess<'de>>(self, s: A) -> Result<Cell, A::Error> {
                from_v(Value::deserialize(SeqAccessDeserializer::new(s))?)
            }
            fn visit_map<A: MapAccess<'de>>(self, m: A) -> Result<Cell, A::Error> {
                from_v(Value::deserialize(MapAccessDeserializer::new(m))?)
            }
        }
        fn from_v<E: de::Error>(v: Value) -> Result<Cell, E> {
            Datum::try_from_response_json(&v)
                .map(Cell)
                .map_err(E::custom)
        }
        d.deserialize_any(V)
    }
}

/// Single-pass row array deserializer that caches row 0's width so rows 1..N avoid Vec growth thrashing
/// and never allocate an intermediate `Vec<Vec<Cell>>`.
fn de_rows<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<Vec<Datum>>, D::Error> {
    use serde::de::{DeserializeSeed, SeqAccess, Visitor};
    struct RowSeed(usize);
    impl<'de> DeserializeSeed<'de> for RowSeed {
        type Value = Vec<Datum>;
        fn deserialize<D2: Deserializer<'de>>(self, d2: D2) -> Result<Self::Value, D2::Error> {
            struct RV(usize);
            impl<'de> Visitor<'de> for RV {
                type Value = Vec<Datum>;
                fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    f.write_str("row")
                }
                fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Vec<Datum>, A::Error> {
                    let cap = seq.size_hint().unwrap_or(self.0);
                    let mut row = Vec::with_capacity(cap);
                    while let Some(c) = seq.next_element::<Cell>()? {
                        row.push(c.0);
                    }
                    Ok(row)
                }
            }
            d2.deserialize_seq(RV(self.0))
        }
    }
    struct RowsV;
    impl<'de> Visitor<'de> for RowsV {
        type Value = Vec<Vec<Datum>>;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("rows")
        }
        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Vec<Vec<Datum>>, A::Error> {
            let mut rows = Vec::with_capacity(seq.size_hint().unwrap_or(0));
            let mut width = 0usize;
            while let Some(row) = seq.next_element_seed(RowSeed(width))? {
                if width == 0 {
                    width = row.len();
                }
                rows.push(row);
            }
            Ok(rows)
        }
    }
    d.deserialize_seq(RowsV)
}

#[derive(Debug, Clone, Default)]
pub struct RespMeta {
    pub local_lsn: u64,
    pub global_ts: u64,
    pub is_cat: bool,
    pub is_bin: bool,
    pub is_multi_bin: bool,
    pub tx_id: Option<String>,
    pub rows_changed: Option<u64>,
    pub tx_committed_implicitly: bool,
    pub warnings: Vec<SqlWarning>,
}

fn decode_binary_multi_resp(raw: &Bytes, meta: RespMeta) -> Res<UpstreamQueryResult> {
    let dec = simpledb_common::codec::decode_binary_multi_resp_v2(raw)
        .map_err(|e| E::proto(format!("invalid binary multi response: {e}")))?;
    let mut results = Vec::with_capacity(dec.results.len());
    let mut any_implicit_commit = meta.tx_committed_implicitly;
    for sub in dec.results {
        any_implicit_commit |= sub.tx_committed_implicitly;
        results.push(UpstreamQueryResult {
            columns: sub.columns,
            rows: sub.rows,
            rows_affected: sub.rows_affected,
            last_insert_id: sub.last_insert_id,
            lsn: sub.lsn,
            commit_lsn: sub.commit_lsn,
            new_database: sub.new_database,
            results: Vec::new(),
            rows_changed: sub.rows_changed,
            warnings: sub.warnings,
            tx_committed_implicitly: sub.tx_committed_implicitly,
            meta: RespMeta {
                is_bin: true,
                ..RespMeta::default()
            },
        });
    }
    let last_warnings = if !meta.warnings.is_empty() {
        meta.warnings.clone()
    } else {
        results
            .last()
            .map(|r| r.warnings.clone())
            .unwrap_or_default()
    };
    Ok(UpstreamQueryResult {
        columns: Vec::new(),
        rows: Vec::new(),
        rows_affected: 0,
        last_insert_id: None,
        lsn: dec.lsn,
        commit_lsn: dec.commit_lsn,
        new_database: None,
        results,
        rows_changed: meta.rows_changed,
        warnings: last_warnings,
        tx_committed_implicitly: any_implicit_commit,
        meta,
    })
}

fn decode_query_result(raw: &Bytes, meta: RespMeta) -> Res<UpstreamQueryResult> {
    if meta.is_multi_bin {
        decode_binary_multi_resp(raw, meta)
    } else if meta.is_bin {
        let dec = simpledb_common::codec::decode_binary_query_resp(raw)
            .map_err(|e| E::proto(e.to_string()))?;
        let rows_changed = dec.rows_changed.or(meta.rows_changed);
        let warnings = if !dec.warnings.is_empty() {
            dec.warnings
        } else {
            meta.warnings.clone()
        };
        let tx_committed_implicitly = dec.tx_committed_implicitly || meta.tx_committed_implicitly;
        Ok(UpstreamQueryResult {
            columns: dec.columns,
            rows: dec.rows,
            rows_affected: dec.rows_affected,
            last_insert_id: dec.last_insert_id,
            lsn: dec.lsn,
            commit_lsn: dec.commit_lsn,
            new_database: dec.new_database,
            results: Vec::new(),
            rows_changed,
            warnings,
            tx_committed_implicitly,
            meta,
        })
    } else {
        let mut out = serde_json::from_slice::<UpstreamQueryResult>(raw).map_err(E::proto)?;
        if out.rows_changed.is_none() {
            out.rows_changed = meta.rows_changed;
        }
        if out.warnings.is_empty() && !meta.warnings.is_empty() {
            out.warnings = meta.warnings.clone();
        }
        out.tx_committed_implicitly |= meta.tx_committed_implicitly;
        out.meta = meta;
        Ok(out)
    }
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct UpstreamQueryResult {
    pub columns: Vec<ColumnMeta>,
    #[serde(deserialize_with = "de_rows")]
    pub rows: Vec<Vec<Datum>>,
    pub rows_affected: u64,
    pub last_insert_id: Option<u64>,
    pub lsn: Lsn,
    pub commit_lsn: Lsn,
    pub new_database: Option<String>,
    pub results: Vec<UpstreamQueryResult>,
    pub rows_changed: Option<u64>,
    pub warnings: Vec<SqlWarning>,
    pub tx_committed_implicitly: bool,
    #[serde(skip)]
    pub meta: RespMeta,
}

#[derive(Default)]
pub struct QueryReq<'a> {
    pub database: &'a str,
    pub session_id: Option<Uuid>,
    pub tx_id: Option<&'a str>,
    pub begin_tx: Option<(Iso, bool)>,
    pub(crate) tx_ep: Option<&'a Arc<EndpointUrls>>,
    pub min_lsn: Lsn,
    pub min_global_ts: u64,
    pub durability: Durability,
    pub read_pref: Rp,
    pub timeout_ms: Option<u64>,
    pub fk_checks: Option<bool>,
    pub time_zone: Option<&'a str>,
    pub lock_wait_timeout_ms: Option<u64>,
    pub group_concat_max_len: Option<u64>,
    pub conn_id: Option<u32>,
    pub client_host: Option<&'a str>,
    pub sql: &'a str,
    pub params: &'a [Datum],
    pub is_read_only: bool,
    pub(crate) route_template: Option<&'a simpledb_common::native::RouteTemplate>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub(crate) struct PrepareDescribeResp {
    pub columns: Vec<ColumnMeta>,
    pub param_count: usize,
    pub statement_kind: String,
    #[serde(default)]
    pub route_template: Option<simpledb_common::native::RouteTemplate>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub(crate) struct SessionConfigReq {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sql_mode: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub foreign_key_checks: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub time_zone: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub innodb_lock_wait_timeout: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group_concat_max_len: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub conn_id: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_host: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub character_set_client: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub character_set_connection: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub character_set_results: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub collation_connection: Option<String>,
}

#[derive(Deserialize)]
struct StreamHeader {
    #[serde(default)]
    columns: Vec<ColumnMeta>,
    #[serde(default)]
    lsn: u64,
    #[serde(default)]
    rows_affected: u64,
}

pub(crate) struct StreamCursorReader {
    resp: reqwest::Response,
    buf: Vec<u8>,
    max_line_bytes: usize,
    eof: bool,
    peeked: Option<Vec<Datum>>,
    pub columns: Vec<ColumnMeta>,
    pub lsn: u64,
    pub rows_affected: u64,
    pub meta: RespMeta,
}

impl StreamCursorReader {
    async fn read_line_raw(&mut self) -> Res<Option<Vec<u8>>> {
        loop {
            if let Some(pos) = self.buf.iter().position(|&b| b == b'\n') {
                let mut line: Vec<u8> = self.buf.drain(..=pos).collect();
                line.pop();
                if line.last() == Some(&b'\r') {
                    line.pop();
                }
                if line.is_empty() {
                    continue;
                }
                return Ok(Some(line));
            }
            if self.eof {
                if self.buf.is_empty() {
                    return Ok(None);
                }
                let line = std::mem::take(&mut self.buf);
                return Ok(Some(line));
            }
            match self.resp.chunk().await.map_err(E::tx)? {
                Some(chunk) => {
                    if self.buf.len().saturating_add(chunk.len()) > self.max_line_bytes {
                        return Err(E::mysql_with_kind(
                            1153,
                            "08S01",
                            format!(
                                "streamed row exceeds max line limit ({} bytes)",
                                self.max_line_bytes
                            ),
                            Some("payload_too_large".into()),
                            None,
                        ));
                    }
                    self.buf.extend_from_slice(&chunk);
                }
                None => self.eof = true,
            }
        }
    }

    async fn decode_next_row(&mut self) -> Res<Option<Vec<Datum>>> {
        let Some(line) = self.read_line_raw().await? else {
            return Ok(None);
        };
        let cells: Vec<Cell> = serde_json::from_slice(&line).map_err(E::proto)?;
        Ok(Some(cells.into_iter().map(|c| c.0).collect()))
    }

    pub async fn peek_first(&mut self) -> Res<Option<&[Datum]>> {
        if self.peeked.is_none() {
            self.peeked = self.decode_next_row().await?;
        }
        Ok(self.peeked.as_deref())
    }

    pub async fn fetch_rows(&mut self, max_rows: usize) -> Res<(Vec<Vec<Datum>>, bool)> {
        let mut out = Vec::with_capacity(max_rows.min(1024));
        if max_rows > 0 && let Some(row) = self.peeked.take() {
            out.push(row);
        }
        while out.len() < max_rows {
            match self.decode_next_row().await? {
                Some(row) => out.push(row),
                None => return Ok((out, true)),
            }
        }
        if self.peeked.is_none() {
            self.peeked = self.decode_next_row().await?;
        }
        let exhausted = self.peeked.is_none();
        Ok((out, exhausted))
    }
}

#[derive(Deserialize)]
pub(crate) struct BeginTxResp {
    pub tx_id: String,
    #[serde(default)]
    pub read_lsn: u64,
}

#[derive(Deserialize)]
pub(crate) struct CommitTxResp {
    #[serde(default)]
    pub commit_lsn: u64,
}

#[derive(Deserialize)]
pub(crate) struct SessionResp {
    pub session_id: String,
}

#[derive(Deserialize)]
pub(crate) struct AuthMeResp {
    #[serde(default)]
    pub authenticated: bool,
    #[serde(default)]
    pub principal: String,
    #[serde(default)]
    pub role: String,
    #[serde(default)]
    pub rbac_roles: Vec<String>,
    #[serde(default)]
    pub grants: Vec<Value>,
    #[serde(default)]
    pub is_admin: bool,
}

pub(crate) struct EndpointUrls {
    pub(crate) base: String,
    query: Url,
    query_stream: Url,
    prepare: Url,
    tx_batch: Url,
    tx_begin: Url,
    tx_commit: Url,
    tx_rollback: Url,
    ready: Url,
    identity: Url,
    auth_me: Url,
    sessions: Url,
}
impl EndpointUrls {
    pub(crate) fn new(raw: &str) -> Res<Self> {
        let base = raw.trim().trim_end_matches('/').to_string();
        let mk = |p: &str| Url::parse(&format!("{base}{p}")).map_err(E::cfg);
        Ok(Self {
            query: mk("/v1/query")?,
            query_stream: mk("/v1/query/stream")?,
            prepare: mk("/v1/prepare")?,
            tx_batch: mk("/v1/tx/batch")?,
            tx_begin: mk("/v1/tx/begin")?,
            tx_commit: mk("/v1/tx/commit")?,
            tx_rollback: mk("/v1/tx/rollback")?,
            ready: mk("/v1/ready")?,
            identity: mk("/v1/identity")?,
            auth_me: mk("/v1/auth/me")?,
            sessions: mk("/v1/sessions")?,
            base,
        })
    }
    fn resolve(&self, path: &str) -> Res<Url> {
        match path {
            "/v1/query" => Ok(self.query.clone()),
            "/v1/query/stream" => Ok(self.query_stream.clone()),
            "/v1/prepare" => Ok(self.prepare.clone()),
            "/v1/tx/batch" => Ok(self.tx_batch.clone()),
            "/v1/tx/begin" => Ok(self.tx_begin.clone()),
            "/v1/tx/commit" => Ok(self.tx_commit.clone()),
            "/v1/tx/rollback" => Ok(self.tx_rollback.clone()),
            "/v1/ready" => Ok(self.ready.clone()),
            "/v1/identity" => Ok(self.identity.clone()),
            "/v1/auth/me" => Ok(self.auth_me.clone()),
            "/v1/sessions" => Ok(self.sessions.clone()),
            other => Url::parse(&format!("{}{other}", self.base)).map_err(E::cfg),
        }
    }
}

#[derive(Clone, Default)]
struct ConnBinding {
    identity: Option<ClusterIdentity>,
    hdrs: Option<(HeaderValue, HeaderValue)>,
    retired: Arc<AtomicBool>,
}
impl ConnBinding {
    fn from_identity(id: Option<ClusterIdentity>) -> Res<Self> {
        let hdrs = match id {
            Some(i) => Some((hdr(&i.cluster_uuid.to_string())?, u64_hdr(i.generation))),
            None => None,
        };
        Ok(Self {
            identity: id,
            hdrs,
            retired: Arc::new(AtomicBool::new(false)),
        })
    }
    fn is_retired(&self) -> bool {
        self.retired.load(Ordering::Acquire)
    }
    fn retire(&self) {
        self.retired.store(true, Ordering::Release);
    }
    fn matches_headers(&self, h: &HeaderMap) -> bool {
        let single = |name: &'static str| {
            let mut vals = h.get_all(name).iter();
            let first = vals.next()?.to_str().ok()?;
            vals.next().is_none().then_some(first)
        };
        match self.identity {
            None => !h.contains_key(HEADER_CLUSTER) && !h.contains_key(HEADER_GENERATION),
            Some(id) => id.matches(single(HEADER_CLUSTER), single(HEADER_GENERATION)),
        }
    }
}

struct SharedPool {
    epoch: Instant,
    primary: Arc<EndpointUrls>,
    replicas: Vec<Arc<EndpointUrls>>,
    cooldowns: Vec<AtomicU64>,
    rr: AtomicUsize,
    require_native: bool,
    max_resp_bytes: usize,
    routes: crate::route_cache::RouteCache,
}

pub(crate) fn is_node_draining(e: &E) -> bool {
    !e.is_fatal() && e.is_kind("node_draining")
}

fn is_retryable_ro_err(e: &E) -> bool {
    if e.is_kind("lock_wait_timeout") {
        return false;
    }
    if matches!(
        e.error_kind(),
        Some(
            "node_draining"
                | "replica_stale"
                | "stale_partition_epoch"
                | "server_busy"
                | "tso_unavailable"
                | "writer_fenced"
                | "read_only"
                | "rate_limited"
        )
    ) {
        return true;
    }
    matches!(e, E::Mysql { code: 2013 | 1226 | 1290, .. })
        || matches!(
            e,
            E::Mysql {
                code: 1205,
                sql_state,
                kind: None,
                ..
            } if sql_state == "HY000"
        )
}

fn is_no_cooldown_replica_err(e: &E) -> bool {
    matches!(e, E::Mysql { code: 1226, .. })
        || matches!(
            e.error_kind(),
            Some("rate_limited" | "replica_stale" | "stale_partition_epoch")
        )
}

type Ex<'a> = &'a [(&'static str, &'a str)];
type UpRes = UpstreamQueryResult;
type OptU = Option<usize>;
type OptB = Option<Bytes>;

#[derive(Clone)]
pub struct UpstreamClient {
    http: Client,
    pool: Arc<SharedPool>,
    binding: ConnBinding,
    tenant: HeaderValue,
    auth: Option<HeaderValue>,
    metrics: Option<Arc<ProxyMetrics>>,
}

impl UpstreamClient {
    pub fn new(cfg: &MysqlProxyConfig) -> Res<Self> {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let to = Duration::from_secs(cfg.request_timeout_secs.max(1));
        let idle_pool = (cfg.max_connections as usize).clamp(64, 512);
        let mut b = Client::builder()
            .use_rustls_tls()
            .redirect(Policy::none())
            .no_gzip()
            .no_zstd()
            .tcp_nodelay(true)
            .tcp_keepalive(Duration::from_secs(15))
            .connect_timeout(Duration::from_secs(5))
            .http2_adaptive_window(true)
            .no_proxy()
            .pool_max_idle_per_host(idle_pool)
            .timeout(to);
        if let Some(t) = &cfg.upstream_tls {
            let (ca, id) = t.load_pem_parts().map_err(E::cfg)?;
            if let Some(p) = ca {
                let certs = Certificate::from_pem_bundle(&p).map_err(E::cfg)?;
                if certs.is_empty() {
                    return Err(E::cfg("empty upstream TLS CA bundle"));
                }
                for cert in certs {
                    b = b.add_root_certificate(cert);
                }
            }
            if let Some((mut cp, kp)) = id {
                cp.push(b'\n');
                cp.extend_from_slice(&kp);
                b = b.identity(Identity::from_pem(&cp).map_err(E::cfg)?);
            }
        }
        let primary = Arc::new(EndpointUrls::new(&cfg.upstream_url)?);
        let mut replicas = Vec::with_capacity(cfg.replica_urls.len());
        for raw in &cfg.replica_urls {
            if !raw.trim().is_empty() {
                replicas.push(Arc::new(EndpointUrls::new(raw)?));
            }
        }
        let cooldowns = replicas.iter().map(|_| AtomicU64::new(0)).collect();
        let http = b.build().map_err(E::cfg)?;
        let max_resp_bytes = cfg
            .max_upstream_response_bytes
            .max(cfg.max_allowed_packet)
            .max(64 * 1024);
        let routes = crate::route_cache::RouteCache::new(&primary.base);
        let pool = Arc::new(SharedPool {
            epoch: Instant::now(),
            primary,
            replicas,
            cooldowns,
            rr: AtomicUsize::new(0),
            require_native: cfg.require_native,
            max_resp_bytes,
            routes,
        });
        Ok(Self {
            http,
            pool,
            binding: ConnBinding::default(),
            tenant: HeaderValue::from_static("default"),
            auth: None,
            metrics: None,
        })
    }

    pub fn with_metrics(mut self, metrics: Arc<ProxyMetrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    pub fn base_url(&self) -> &str {
        &self.pool.primary.base
    }
    pub(crate) fn primary_ep(&self) -> &Arc<EndpointUrls> {
        &self.pool.primary
    }
    pub(crate) fn cooldown_endpoint(&self, base_url: &str) {
        let now_ms = self.pool.epoch.elapsed().as_millis() as u64;
        self.pool
            .routes
            .mark_endpoint_cooldown(base_url, now_ms.saturating_add(5_000));
    }
    fn native_failover_peers(
        &self,
        exclude_base: &str,
        include_replicas: bool,
    ) -> (Vec<Arc<EndpointUrls>>, Vec<Arc<EndpointUrls>>) {
        let now_ms = self.pool.epoch.elapsed().as_millis() as u64;
        let tenant = self.tenant.to_str().ok();
        let rr = self.pool.rr.fetch_add(1, Ordering::Relaxed);
        let (mut healthy, mut cooled) =
            self.pool
                .routes
                .partition_peers(tenant, exclude_base, now_ms, rr);
        if include_replicas {
            for r in &self.pool.replicas {
                if r.base != exclude_base
                    && !healthy.iter().any(|p| p.base == r.base)
                    && !cooled.iter().any(|p| p.base == r.base)
                {
                    if self.pool.routes.is_endpoint_cooled_down(&r.base, now_ms) {
                        cooled.push(r.clone());
                    } else {
                        healthy.push(r.clone());
                    }
                }
            }
        }
        (healthy, cooled)
    }
    /// Build ordered Native failover candidates `(pinned_ep_opt, target_ep)` where `pinned_ep_opt`
    /// is `None` for primary and `Some(ep)` for a non-primary peer. Orders healthy primary &
    /// healthy peers first, then cooled-down primary & cooled-down peers as last resort so rapid
    /// rolling restarts across all nodes remain available.
    fn native_candidates(
        &self,
        exclude_base: Option<&str>,
    ) -> Vec<(Option<Arc<EndpointUrls>>, Arc<EndpointUrls>)> {
        let primary_excluded = exclude_base.is_some_and(|b| b == self.pool.primary.base);
        if !self.is_native() {
            return if primary_excluded {
                Vec::new()
            } else {
                vec![(None, self.pool.primary.clone())]
            };
        }
        let now_ms = self.pool.epoch.elapsed().as_millis() as u64;
        let primary_hot = !primary_excluded
            && !self
                .pool
                .routes
                .is_endpoint_cooled_down(&self.pool.primary.base, now_ms);
        let (healthy, cooled) = self.native_failover_peers(&self.pool.primary.base, true);
        let mut out = Vec::with_capacity(healthy.len() + cooled.len() + 1);
        if primary_hot {
            out.push((None, self.pool.primary.clone()));
        }
        for ep in healthy {
            if exclude_base.is_some_and(|b| b == ep.base) {
                continue;
            }
            out.push((Some(ep.clone()), ep));
        }
        if !primary_hot && !primary_excluded {
            out.push((None, self.pool.primary.clone()));
        }
        for ep in cooled {
            if exclude_base.is_some_and(|b| b == ep.base) {
                continue;
            }
            out.push((Some(ep.clone()), ep));
        }
        out
    }
    pub fn is_native(&self) -> bool {
        self.binding.identity.is_some()
    }
    pub fn cluster_identity(&self) -> Option<ClusterIdentity> {
        self.binding.identity
    }
    pub fn set_identity(&mut self, tenant: &str, key: Option<&str>) -> Res<()> {
        self.tenant = hdr(tenant)?;
        self.auth = key.map(|k| hdr(&format!("Bearer {k}"))).transpose()?;
        Ok(())
    }

    /// Discover current cluster identity fresh on connection open and pin it immutably for this connection.
    pub async fn bind_connection(&mut self) -> Res<()> {
        let mut last_err = match self.probe_identity(&self.pool.primary.identity).await {
            Ok(id) => {
                if self.pool.require_native && id.is_none() {
                    return Err(E::fatal(
                        2013,
                        "08S01",
                        "require_native=true but upstream is standalone",
                    ));
                }
                self.binding = ConnBinding::from_identity(id)?;
                return Ok(());
            }
            Err((e, preexec)) => {
                if e.is_fatal() || !preexec {
                    return Err(e);
                }
                e
            }
        };
        let (healthy_peers, cooled_peers) =
            self.native_failover_peers(&self.pool.primary.base, self.pool.require_native);
        let peers: Vec<_> = healthy_peers.into_iter().chain(cooled_peers).collect();
        if !peers.is_empty() {
            self.cooldown_endpoint(&self.pool.primary.base);
        }
        for ep in peers {
            match self.probe_identity(&ep.identity).await {
                Ok(Some(id)) => {
                    self.pool.routes.clear_endpoint_cooldown(&ep.base);
                    self.binding = ConnBinding::from_identity(Some(id))?;
                    return Ok(());
                }
                Ok(None) => {
                    if self.pool.require_native {
                        return Err(E::fatal(
                            2013,
                            "08S01",
                            "require_native=true but upstream is standalone",
                        ));
                    }
                }
                Err((e, _)) if e.is_fatal() => return Err(e),
                Err((e, _)) => {
                    self.cooldown_endpoint(&ep.base);
                    last_err = e;
                }
            }
        }
        Err(last_err)
    }

    async fn probe_identity(&self, url: &Url) -> Result<Option<ClusterIdentity>, (E, bool)> {
        let resp = self
            .http
            .get(url.clone())
            .timeout(Duration::from_secs(5))
            .send()
            .await
            .map_err(|err| {
                let is_connect = err.is_connect();
                (E::tx(err), is_connect)
            })?;
        let sc = resp.status().as_u16();
        let hdrs = resp.headers().clone();
        if !self.pool.require_native && matches!(sc, 404 | 405) {
            let standalone = ConnBinding::default();
            if !standalone.matches_headers(&hdrs) {
                return Err((
                    E::fatal(
                        2013,
                        "08S01",
                        "GENERATION_MISMATCH: unexpected native identity headers on standalone probe",
                    ),
                    false,
                ));
            }
            return Ok(None);
        }
        let raw = read_resp_bounded(resp, 4096)
            .await
            .map_err(|e| (e, false))?;
        if sc != 200 {
            let hdr_kind = hdrs.get("x-simpledb-error-kind").and_then(|v| v.to_str().ok());
            let err = parse_err(sc, false, hdr_kind, &raw);
            let preexec = is_node_draining(&err);
            return Err((err, preexec));
        }
        let id: ClusterIdentity = serde_json::from_slice(&raw)
            .map_err(|e| (E::fatal(2013, "08S01", e.to_string()), false))?;
        if id.cluster_uuid.is_nil() || id.generation == 0 {
            return Err((E::fatal(2013, "08S01", "invalid cluster identity"), false));
        }
        let check = ConnBinding::from_identity(Some(id)).map_err(|e| (e, false))?;
        if !check.matches_headers(&hdrs) {
            return Err((
                E::fatal(
                    2013,
                    "08S01",
                    "GENERATION_MISMATCH: discovery headers disagree with identity payload",
                ),
                false,
            ));
        }
        Ok(Some(id))
    }

    pub async fn health(&self) -> bool {
        let mut targets = vec![self.pool.primary.clone()];
        let (healthy, cooled) =
            self.native_failover_peers(&self.pool.primary.base, self.pool.require_native);
        targets.extend(healthy);
        targets.extend(cooled);
        for ep in targets {
            if let Ok(resp) = self
                .http
                .get(ep.ready.clone())
                .timeout(Duration::from_secs(3))
                .send()
                .await
                && resp.status().is_success()
                && (!self.pool.require_native
                    || (resp.headers().contains_key(HEADER_CLUSTER)
                        && resp.headers().contains_key(HEADER_GENERATION)))
            {
                return true;
            }
        }
        false
    }

    /// Connection-scoped health probe for `COM_PING`: enforces Native cluster generation fencing
    /// so connection pools immediately evict retired or stale-generation connections on pre-ping.
    pub async fn ping_conn(&self) -> Res<()> {
        if self.binding.is_retired() {
            return Err(generation_mismatch_err());
        }
        let cands = self.native_candidates(None);
        for (_, ep) in cands {
            match self
                .http
                .get(ep.ready.clone())
                .timeout(Duration::from_secs(3))
                .send()
                .await
            {
                Ok(resp) => {
                    if !self.binding.matches_headers(resp.headers()) {
                        self.binding.retire();
                        return Err(generation_mismatch_err());
                    }
                    if resp.status().is_success() {
                        return Ok(());
                    }
                    if self.is_native() {
                        self.cooldown_endpoint(&ep.base);
                    }
                }
                Err(_) => {
                    if self.is_native() {
                        self.cooldown_endpoint(&ep.base);
                    }
                }
            }
        }
        Err(E::mysql(2013, "08S01", "upstream unreachable"))
    }

    fn cands(&self, pref: Rp) -> Vec<Option<usize>> {
        let n = self.pool.replicas.len();
        if n == 0 || pref == Rp::Primary {
            return vec![None];
        }
        let cur = self.pool.rr.fetch_add(1, Ordering::Relaxed);
        if pref == Rp::Auto && cur.is_multiple_of(n + 1) {
            return vec![None];
        }
        let now = self.pool.epoch.elapsed().as_millis() as u64;
        let ok = |&i: &usize| self.pool.cooldowns[i].load(Ordering::Acquire) <= now;
        let mut out: Vec<_> = (0..n).map(|s| (cur + s) % n).filter(ok).map(Some).collect();
        if pref != Rp::Replica {
            out.push(None);
        } else if out.is_empty() {
            out.extend((0..n).map(|s| Some((cur + s) % n)));
        }
        out
    }

    pub async fn tx_batch(&self, r: &QueryReq<'_>, iso: Iso, sqls: &[&str]) -> Res<UpRes> {
        #[derive(Serialize)]
        struct Stmt<'a> {
            sql: &'a str,
        }
        #[derive(Serialize)]
        struct Req<'a> {
            database: &'a str,
            isolation: Iso,
            durability: Durability,
            statements: Vec<Stmt<'a>>,
        }
        let body_req = Req {
            database: r.database,
            isolation: iso,
            durability: r.durability,
            statements: sqls.iter().map(|&sql| Stmt { sql }).collect(),
        };
        let mut h = self.qhdrs(r, Rp::Primary, false)?;
        h.insert(
            reqwest::header::ACCEPT,
            HeaderValue::from_static(simpledb_common::codec::WIRE_MULTI_BIN_CONTENT_TYPE_V2),
        );
        let b: Bytes = serde_json::to_vec(&body_req)
            .map_err(|e| E::mysql(1366, "HY000", e.to_string()))?
            .into();
        if let Some(ep) = r.tx_ep {
            let (raw, meta) = self
                .send_ep(ep, Method::POST, "/v1/tx/batch", h, Some(b), None)
                .await
                .map_err(|(e, _)| e)?;
            return decode_query_result(&raw, meta);
        }
        if self.is_native() && r.session_id.is_none() && r.tx_id.is_none() {
            let cands = self.native_candidates(None);
            for (pos, (_, ep)) in cands.iter().enumerate() {
                match self
                    .send_ep(
                        ep,
                        Method::POST,
                        "/v1/tx/batch",
                        h.clone(),
                        Some(b.clone()),
                        None,
                    )
                    .await
                {
                    Ok((raw, meta)) => return decode_query_result(&raw, meta),
                    Err((e, is_connect))
                        if !e.is_fatal()
                            && (is_connect || is_node_draining(&e))
                            && pos + 1 < cands.len() =>
                    {
                        self.cooldown_endpoint(&ep.base);
                        if let Some(ref m) = self.metrics {
                            m.upstream_retries_total.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    Err((e, _)) => return Err(e),
                }
            }
        }
        let (raw, meta) = self
            .send_ep(
                &self.pool.primary,
                Method::POST,
                "/v1/tx/batch",
                h,
                Some(b),
                None,
            )
            .await
            .map_err(|(e, _)| e)?;
        decode_query_result(&raw, meta)
    }

    pub(crate) fn resolve_route_leader(
        &self,
        db: &str,
        sql: &str,
        params: &[Datum],
        route_template: Option<&simpledb_common::native::RouteTemplate>,
    ) -> Option<(u64, Arc<EndpointUrls>)> {
        if !self.is_native() {
            return None;
        }
        let tenant_str = self.tenant.to_str().ok()?;
        let now_ms = self.pool.epoch.elapsed().as_millis() as u64;
        self.maybe_spawn_route_refresh(tenant_str, now_ms);
        match route_template {
            Some(tpl) => self
                .pool
                .routes
                .resolve_leader_from_template(tenant_str, tpl, params, now_ms),
            None => self
                .pool
                .routes
                .resolve_leader(tenant_str, db, sql, params, now_ms),
        }
    }

    fn maybe_spawn_route_refresh(&self, tenant_str: &str, now_ms: u64) {
        if let Some(claim) = self.pool.routes.try_claim_refresh(tenant_str, now_ms) {
            let bg = self.clone();
            tokio::spawn(async move {
                let t_now = bg.pool.epoch.elapsed().as_millis() as u64;
                match bg.fetch_route_hints().await {
                    Some(hints) => bg.pool.routes.apply_claimed(claim, hints, t_now),
                    None => claim.complete_err(t_now),
                }
            });
        }
    }

    /// Execute the first piggybacked `begin_tx` statement of a Native interactive transaction
    /// with affinity to the target partition's Raft leader (`cand`), falling back transparently
    /// to `primary` and healthy Native peers on connect/draining errors so all subsequent
    /// statements + `/v1/tx/commit` stay pinned to the serving node.
    pub(crate) async fn query_with_begin_affinity(
        &self,
        r: &QueryReq<'_>,
        cand: Option<(u64, Arc<EndpointUrls>)>,
    ) -> Res<(UpstreamQueryResult, Option<Arc<EndpointUrls>>)> {
        let mut tried_base: Option<String> = None;
        if let Some((leader_id, ep)) = cand {
            let pinned = QueryReq {
                database: r.database,
                session_id: r.session_id,
                tx_id: r.tx_id,
                begin_tx: r.begin_tx,
                tx_ep: Some(&ep),
                min_lsn: r.min_lsn,
                min_global_ts: r.min_global_ts,
                durability: r.durability,
                read_pref: r.read_pref,
                timeout_ms: r.timeout_ms,
                fk_checks: r.fk_checks,
                time_zone: r.time_zone,
                lock_wait_timeout_ms: r.lock_wait_timeout_ms,
                group_concat_max_len: r.group_concat_max_len,
                conn_id: r.conn_id,
                client_host: r.client_host,
                sql: r.sql,
                params: r.params,
                is_read_only: r.is_read_only,
                route_template: r.route_template,
            };
            match self.query_ep_direct(&pinned, &ep).await {
                Ok(res) => return Ok((res, Some(ep))),
                Err((e, is_connect))
                    if !e.is_fatal() && (is_connect || is_node_draining(&e)) =>
                {
                    let now_ms = self.pool.epoch.elapsed().as_millis() as u64;
                    self.pool
                        .routes
                        .mark_cooldown(leader_id, now_ms.saturating_add(5_000));
                    if let Some(ref m) = self.metrics {
                        m.upstream_retries_total.fetch_add(1, Ordering::Relaxed);
                    }
                    tried_base = Some(ep.base.clone());
                }
                Err((e, _)) => return Err(e),
            }
        }
        let cands = self.native_candidates(tried_base.as_deref());
        for (pos, (pin_ep, ep)) in cands.iter().enumerate() {
            match self.query_ep_direct(r, ep).await {
                Ok(res) => return Ok((res, pin_ep.clone())),
                Err((e, is_connect))
                    if !e.is_fatal()
                        && (is_connect || is_node_draining(&e))
                        && pos + 1 < cands.len() =>
                {
                    self.cooldown_endpoint(&ep.base);
                    if let Some(ref m) = self.metrics {
                        m.upstream_retries_total.fetch_add(1, Ordering::Relaxed);
                    }
                }
                Err((e, _)) => return Err(e),
            }
        }
        let res = self.query(r).await?;
        Ok((res, None))
    }

    pub(crate) async fn query_ep_direct(
        &self,
        r: &QueryReq<'_>,
        ep: &EndpointUrls,
    ) -> std::result::Result<UpstreamQueryResult, (E, bool)> {
        let (h, body) = self.build_query_req(r, false).map_err(|e| (e, false))?;
        let (raw, meta) = self
            .send_ep(ep, Method::POST, "/v1/query", h, Some(body), None)
            .await?;
        decode_query_result(&raw, meta).map_err(|e| (e, false))
    }

    fn encode_binary_query_req(r: &QueryReq<'_>) -> Res<Bytes> {
        let mut out = BytesMut::with_capacity(64 + r.sql.len());
        out.put_slice(&WIRE_QUERY_REQ_MAGIC);
        let begin_tx = r.tx_id.is_none().then_some(r.begin_tx).flatten();
        let timeout_ms = r.timeout_ms.filter(|&m| m > 0);
        let has_params = !r.params.is_empty();
        let flags = u8::from(!r.database.is_empty())
            | (u8::from(r.tx_id.is_some()) << 1)
            | (u8::from(begin_tx.is_some()) << 2)
            | (u8::from(timeout_ms.is_some()) << 6)
            | (u8::from(has_params) << 7);
        out.put_u8(flags);
        let put_s = |o: &mut BytesMut, s: &str| -> Res<()> {
            let l = u32::try_from(s.len()).map_err(|_| E::too_large(u32::MAX as usize))?;
            o.put_u32_le(l);
            o.put_slice(s.as_bytes());
            Ok(())
        };
        put_s(&mut out, r.sql)?;
        if !r.database.is_empty() {
            put_s(&mut out, r.database)?;
        }
        if let Some(tx) = r.tx_id {
            put_s(&mut out, tx)?;
        }
        if let Some((iso, ro)) = begin_tx {
            let iso_tag = match iso {
                Iso::RepeatableRead => 0u8,
                Iso::StrictSnapshot => 1u8,
                Iso::ReadCommitted => 2u8,
            };
            out.put_u8(iso_tag);
            out.put_u8(if ro { 2u8 } else { 1u8 });
        }
        if let Some(ms) = timeout_ms {
            out.put_u64_le(ms);
        }
        if has_params {
            let encoded = simpledb_common::codec::try_encode_row_inline_ref(r.params)
                .map_err(|e| E::mysql(1366, "22003", e.to_string()))?;
            let len = u32::try_from(encoded.len()).map_err(|_| E::too_large(u32::MAX as usize))?;
            out.put_u32_le(len);
            out.put_slice(&encoded);
        }
        Ok(out.freeze())
    }

    fn build_query_req(&self, r: &QueryReq<'_>, ro: bool) -> Res<(HeaderMap, Bytes)> {
        #[derive(Serialize)]
        struct InlineBegin {
            isolation: Iso,
            read_only: bool,
        }
        #[derive(Serialize)]
        struct Body<'a> {
            sql: &'a str,
            #[serde(skip_serializing_if = "is_empty_params")]
            params: WireParams<'a>,
            database: &'a str,
            #[serde(skip_serializing_if = "Option::is_none")]
            tx_id: Option<&'a str>,
            #[serde(skip_serializing_if = "Option::is_none")]
            begin_tx: Option<InlineBegin>,
            #[serde(skip_serializing_if = "Option::is_none")]
            timeout_ms: Option<u64>,
        }
        fn is_empty_params(p: &WireParams<'_>) -> bool {
            p.0.is_empty()
        }
        let pref = if ro { r.read_pref } else { Rp::Primary };
        let mut h = self.qhdrs(r, pref, ro)?;
        h.insert(
            reqwest::header::ACCEPT,
            HeaderValue::from_static(simpledb_common::codec::WIRE_QUERY_BIN_CONTENT_TYPE_V3),
        );
        // Use compact SDQ1 binary request framing when BLOB/TIME params are present OR when
        // parameter payload exceeds 16 KiB (eliminates JSON escaping & `$smdb_hex` inflation).
        let use_bin_req = !r.params.is_empty()
            && r.params.len() <= u16::MAX as usize
            && (r
                .params
                .iter()
                .any(|d| matches!(d, Datum::Bytes(_) | Datum::Time(_)))
                || estimate_params_bytes(r.params) > 16 * 1024);
        if use_bin_req {
            h.insert(
                CONTENT_TYPE,
                HeaderValue::from_static(WIRE_QUERY_REQ_BIN_CONTENT_TYPE),
            );
            let body = Self::encode_binary_query_req(r)?;
            return Ok((h, body));
        }
        let b = Body {
            sql: r.sql,
            params: WireParams(r.params),
            database: r.database,
            tx_id: r.tx_id,
            begin_tx: r
                .tx_id
                .is_none()
                .then_some(r.begin_tx)
                .flatten()
                .map(|(isolation, read_only)| InlineBegin {
                    isolation,
                    read_only,
                }),
            timeout_ms: r.timeout_ms.filter(|&m| m > 0),
        };
        let body = Bytes::from(
            serde_json::to_vec(&b).map_err(|e| E::mysql(1366, "22003", e.to_string()))?,
        );
        Ok((h, body))
    }

    pub async fn query(&self, r: &QueryReq<'_>) -> Res<UpstreamQueryResult> {
        let ro = r.is_read_only
            && r.tx_id.is_none()
            && r.begin_tx.is_none()
            && r.session_id.is_none();
        if let Some(ep) = r.tx_ep {
            return self.query_ep_direct(r, ep).await.map_err(|(e, _)| e);
        }
        let pref = if ro { r.read_pref } else { Rp::Primary };
        let (h, body) = self.build_query_req(r, ro)?;
        // Native cluster partition-leader routing: for stateless auto-commit queries,
        // refresh `/v1/topology/routes` lazily in the background and send directly to the
        // target partition's current Raft leader when it differs from `primary`, falling
        // back transparently to `primary` and healthy Native peers on connect/draining errors
        // (or retryable read errors).
        let mut tried_leader: Option<String> = None;
        if self.is_native()
            && r.tx_id.is_none()
            && r.begin_tx.is_none()
            && r.session_id.is_none()
            && let Ok(tenant_str) = self.tenant.to_str()
        {
            let now_ms = self.pool.epoch.elapsed().as_millis() as u64;
            self.maybe_spawn_route_refresh(tenant_str, now_ms);
            let routed = match r.route_template {
                Some(tpl) => self
                    .pool
                    .routes
                    .resolve_leader_from_template(tenant_str, tpl, r.params, now_ms),
                None => self
                    .pool
                    .routes
                    .resolve_leader(tenant_str, r.database, r.sql, r.params, now_ms),
            };
            if let Some((leader_id, leader_ep)) = routed {
                match self
                    .send_ep(
                        &leader_ep,
                        Method::POST,
                        "/v1/query",
                        h.clone(),
                        Some(body.clone()),
                        None,
                    )
                    .await
                {
                    Ok((raw, meta)) => return decode_query_result(&raw, meta),
                    Err((e, is_connect)) => {
                        if e.is_fatal() {
                            return Err(e);
                        }
                        let preexec = is_connect || is_node_draining(&e);
                        let retry_ro = ro && is_retryable_ro_err(&e);
                        if preexec || retry_ro {
                            self.pool
                                .routes
                                .mark_cooldown(leader_id, now_ms.saturating_add(5_000));
                            if let Some(ref m) = self.metrics {
                                m.upstream_retries_total.fetch_add(1, Ordering::Relaxed);
                            }
                            tried_leader = Some(leader_ep.base.clone());
                        } else {
                            return Err(e);
                        }
                    }
                }
            }
        }
        // Native stateless failover across primary and cached healthy peers (never for
        // pinned tx_id or session_id requests; honor explicit Rp::Replica preference).
        if self.is_native()
            && r.tx_id.is_none()
            && r.session_id.is_none()
            && pref != Rp::Replica
        {
            let cands = self.native_candidates(tried_leader.as_deref());
            for (pos, (_, ep)) in cands.iter().enumerate() {
                match self
                    .send_ep(
                        ep,
                        Method::POST,
                        "/v1/query",
                        h.clone(),
                        Some(body.clone()),
                        None,
                    )
                    .await
                {
                    Ok((raw, meta)) => return decode_query_result(&raw, meta),
                    Err((e, is_connect)) => {
                        if e.is_fatal() {
                            return Err(e);
                        }
                        let preexec = is_connect || is_node_draining(&e);
                        let retry_ro = ro && is_retryable_ro_err(&e);
                        if (preexec || retry_ro) && pos + 1 < cands.len() {
                            self.cooldown_endpoint(&ep.base);
                            if let Some(ref m) = self.metrics {
                                m.upstream_retries_total.fetch_add(1, Ordering::Relaxed);
                            }
                            continue;
                        }
                        return Err(e);
                    }
                }
            }
        }
        // Zero-alloc single-target fast path when no replica pool is configured or primary is required.
        if self.pool.replicas.is_empty() || pref == Rp::Primary {
            let (raw, meta) = self
                .send(None, Method::POST, "/v1/query", h, Some(body), None)
                .await?;
            return decode_query_result(&raw, meta);
        }
        let cands = self.cands(pref);
        for (pos, rep) in cands.iter().copied().enumerate() {
            match self
                .send(
                    rep,
                    Method::POST,
                    "/v1/query",
                    h.clone(),
                    Some(body.clone()),
                    None,
                )
                .await
            {
                Ok((raw, meta)) => {
                    if let Some(i) = rep {
                        self.pool.cooldowns[i].store(0, Ordering::Release);
                    }
                    return decode_query_result(&raw, meta);
                }
                Err(e) => {
                    if e.is_fatal() {
                        return Err(e);
                    }
                    let retry_rep = is_retryable_ro_err(&e);
                    if let Some(i) = rep
                        && retry_rep
                    {
                        if let Some(ref m) = self.metrics {
                            m.upstream_retries_total.fetch_add(1, Ordering::Relaxed);
                        }
                        if !is_no_cooldown_replica_err(&e) {
                            let ms = self.pool.epoch.elapsed().as_millis() as u64;
                            self.pool.cooldowns[i]
                                .store(ms.saturating_add(5_000), Ordering::Release);
                        }
                        if pos + 1 < cands.len() {
                            continue;
                        }
                    }
                    return Err(e);
                }
            }
        }
        Err(E::tx("no upstream"))
    }

    pub(crate) async fn post_typed_ep_direct<Req: Serialize, Resp: for<'de> Deserialize<'de>>(
        &self,
        ep: &EndpointUrls,
        path: &str,
        ex: Ex<'_>,
        body: Option<&Req>,
        timeout: Option<Duration>,
    ) -> Result<(Resp, RespMeta), (E, bool)> {
        let mut h = self.hdrs(ex).map_err(|e| (e, false))?;
        h.insert("x-db-read-preference", HeaderValue::from_static("primary"));
        let b = match body {
            Some(v) => {
                let raw = serde_json::to_vec(v)
                    .map_err(|e| (E::mysql(1366, "HY000", e.to_string()), false))?;
                Some(Bytes::from(raw))
            }
            None => Some(Bytes::new()),
        };
        let (raw, meta) = self.send_ep(ep, Method::POST, path, h, b, timeout).await?;
        let parsed: Resp = serde_json::from_slice(&raw).map_err(|e| (E::proto(e), false))?;
        Ok((parsed, meta))
    }

    pub(crate) async fn post_typed_native_failover<
        Req: Serialize,
        Resp: for<'de> Deserialize<'de>,
    >(
        &self,
        path: &str,
        ex: Ex<'_>,
        body: Option<&Req>,
        timeout: Option<Duration>,
        exclude_base: Option<&str>,
    ) -> Res<(Resp, RespMeta, Option<Arc<EndpointUrls>>)> {
        let cands = self.native_candidates(exclude_base);
        for (pos, (pin_ep, ep)) in cands.iter().enumerate() {
            match self.post_typed_ep_direct(ep, path, ex, body, timeout).await {
                Ok((parsed, meta)) => return Ok((parsed, meta, pin_ep.clone())),
                Err((e, is_connect))
                    if !e.is_fatal()
                        && (is_connect || is_node_draining(&e))
                        && pos + 1 < cands.len() =>
                {
                    self.cooldown_endpoint(&ep.base);
                    if let Some(ref m) = self.metrics {
                        m.upstream_retries_total.fetch_add(1, Ordering::Relaxed);
                    }
                }
                Err((e, _)) => return Err(e),
            }
        }
        let (parsed, meta) = self
            .post_typed_on::<Req, Resp>(None, path, ex, body, timeout)
            .await?;
        Ok((parsed, meta, None))
    }

    pub(crate) async fn post_typed_on<Req: Serialize, Resp: for<'de> Deserialize<'de>>(
        &self,
        ep: Option<&Arc<EndpointUrls>>,
        path: &str,
        ex: Ex<'_>,
        body: Option<&Req>,
        timeout: Option<Duration>,
    ) -> Res<(Resp, RespMeta)> {
        let target = ep.map_or(self.pool.primary.as_ref(), |t| t.as_ref());
        self.post_typed_ep_direct(target, path, ex, body, timeout)
            .await
            .map_err(|(e, _)| e)
    }

    pub(crate) async fn get_typed<Resp: for<'de> Deserialize<'de>>(
        &self,
        path: &str,
    ) -> Res<(Resp, RespMeta)> {
        let h = self.hdrs(&[])?;
        if self.is_native() {
            let cands = self.native_candidates(None);
            for (pos, (_, ep)) in cands.iter().enumerate() {
                match self
                    .send_ep(ep, Method::GET, path, h.clone(), None, None)
                    .await
                {
                    Ok((raw, meta)) => {
                        let parsed: Resp = serde_json::from_slice(&raw).map_err(E::proto)?;
                        return Ok((parsed, meta));
                    }
                    Err((e, is_connect))
                        if !e.is_fatal()
                            && (is_connect || is_node_draining(&e))
                            && pos + 1 < cands.len() =>
                    {
                        self.cooldown_endpoint(&ep.base);
                        if let Some(ref m) = self.metrics {
                            m.upstream_retries_total.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    Err((e, _)) => return Err(e),
                }
            }
        }
        let (raw, meta) = self.send(None, Method::GET, path, h, None, None).await?;
        let parsed: Resp = serde_json::from_slice(&raw).map_err(E::proto)?;
        Ok((parsed, meta))
    }

    /// Best-effort background fetch of `/v1/topology/routes`. Never mutates or retires
    /// the caller's `ConnBinding` if the server does not implement the endpoint (404)
    /// or returns an error/mismatch. Fails over to healthy Native peers when primary
    /// is restarting or draining so topology discovery stays live.
    async fn fetch_route_hints(&self) -> Option<simpledb_common::native::RouteHints> {
        if self.binding.is_retired() {
            return None;
        }
        let h = self.hdrs(&[]).ok()?;
        let cands = self.native_candidates(None);
        for (_, ep) in cands {
            let url = format!("{}/v1/topology/routes", ep.base);
            let Ok(resp) = self
                .http
                .get(&url)
                .headers(h.clone())
                .timeout(Duration::from_secs(2))
                .send()
                .await
            else {
                continue;
            };
            if !resp.status().is_success() || !self.binding.matches_headers(resp.headers()) {
                continue;
            }
            let Ok(raw) = read_resp_bounded(resp, 1024 * 1024).await else {
                continue;
            };
            if let Ok(hints) = serde_json::from_slice(&raw) {
                return Some(hints);
            }
        }
        None
    }

    pub async fn rpc(&self, m: Method, path: &str, ex: Ex<'_>, body: Option<Value>) -> Res<Value> {
        Ok(self.rpc_timeout(m, path, ex, body, None).await?.0)
    }

    pub async fn rpc_timeout(
        &self,
        m: Method,
        path: &str,
        ex: Ex<'_>,
        body: Option<Value>,
        timeout: Option<Duration>,
    ) -> Res<(Value, RespMeta)> {
        self.rpc_timeout_on(None, m, path, ex, body, timeout).await
    }

    pub(crate) async fn rpc_timeout_on(
        &self,
        ep: Option<&Arc<EndpointUrls>>,
        m: Method,
        path: &str,
        ex: Ex<'_>,
        body: Option<Value>,
        timeout: Option<Duration>,
    ) -> Res<(Value, RespMeta)> {
        let mut h = self.hdrs(ex)?;
        if m == Method::POST {
            h.insert("x-db-read-preference", HeaderValue::from_static("primary"));
        }
        let b = (m == Method::POST).then(|| {
            Bytes::from(body.map_or_else(Vec::new, |v| serde_json::to_vec(&v).unwrap_or_default()))
        });
        let (raw, meta) = match ep {
            Some(target) => self
                .send_ep(target, m, path, h, b, timeout)
                .await
                .map_err(|(e, _)| e)?,
            None => self.send(None, m, path, h, b, timeout).await?,
        };
        Ok((serde_json::from_slice(&raw).unwrap_or(Value::Null), meta))
    }

    fn hdrs(&self, extra: &[(&'static str, &str)]) -> Res<HeaderMap> {
        let mut h = HeaderMap::with_capacity(5 + extra.len());
        h.insert("x-db-tenant", self.tenant.clone());
        if let Some(a) = &self.auth {
            h.insert(AUTHORIZATION, a.clone());
        }
        if let Some((ref c, ref g)) = self.binding.hdrs {
            h.insert(HeaderName::from_static(HEADER_CLUSTER), c.clone());
            h.insert(HeaderName::from_static(HEADER_GENERATION), g.clone());
        }
        for &(k, v) in extra {
            h.insert(HeaderName::from_static(k), hdr(v)?);
        }
        if let Ok(tp) = PROXY_TRACEPARENT.try_with(Clone::clone)
            && let Ok(hv) = HeaderValue::from_str(&tp)
        {
            h.insert(HeaderName::from_static(HDR_TRACEPARENT), hv);
        }
        Ok(h)
    }

    fn qhdrs(&self, r: &QueryReq<'_>, pref: Rp, ro_hint: bool) -> Res<HeaderMap> {
        let p = match pref {
            Rp::Auto => "auto",
            Rp::Primary => "primary",
            Rp::Replica => "replica",
            Rp::ReplicaPrefer => "replica_prefer",
        };
        let mut h = self.hdrs(&[])?;
        h.insert(
            "x-db-durability",
            HeaderValue::from_static(dur_s(r.durability)),
        );
        h.insert("x-db-read-preference", HeaderValue::from_static(p));
        if ro_hint {
            h.insert("x-db-readonly", HeaderValue::from_static("1"));
        }
        if !r.database.is_empty() && r.database.bytes().all(|b| (0x20..=0x7E).contains(&b)) {
            h.insert("x-db-database", hdr(r.database)?);
        }
        if let Some(sid) = r.session_id {
            let mut buf = [0u8; 36];
            let s = sid.hyphenated().encode_lower(&mut buf);
            h.insert(
                "x-db-session-id",
                HeaderValue::from_bytes(s.as_bytes()).unwrap(),
            );
        }
        if let Some(tx) = r.tx_id {
            h.insert("x-tx-id", hdr(tx)?);
        }
        // On Native Multi-Raft, Raft ReadIndex/quorum leases already guarantee linearizability;
        // forwarding commit_ts as x-db-min-lsn causes spurious 503 ReplicaStale after leader failovers.
        if !self.is_native() {
            if r.min_lsn > 0 {
                h.insert("x-db-min-lsn", u64_hdr(r.min_lsn));
            }
            if r.min_global_ts > 0 {
                h.insert("x-db-min-global-ts", u64_hdr(r.min_global_ts));
            }
        } else {
            // MySQL protocol never queries `/v1/tx/status/:id`; skip synthetic `__txr:` receipt
            // persistence on Native Multi-Raft to cut WAL/MemTable write amplification.
            h.insert("x-db-no-receipt", HeaderValue::from_static("1"));
        }
        if let Some(ms) = r.timeout_ms.filter(|&v| v > 0) {
            h.insert("x-db-timeout-ms", u64_hdr(ms));
        }
        if let Some(fk) = r.fk_checks {
            h.insert(
                "x-db-fk-checks",
                HeaderValue::from_static(if fk { "1" } else { "0" }),
            );
        }
        if let Some(tz) = r.time_zone
            && !tz.is_empty()
            && let Ok(hv) = HeaderValue::from_str(tz)
        {
            h.insert("x-db-time-zone", hv);
        }
        if let Some(ms) = r.lock_wait_timeout_ms {
            h.insert("x-db-lock-wait-timeout-ms", u64_hdr(ms));
        }
        if let Some(len) = r.group_concat_max_len {
            h.insert("x-db-group-concat-max-len", u64_hdr(len));
        }
        if let Some(cid) = r.conn_id {
            h.insert("x-db-conn-id", u64_hdr(u64::from(cid)));
        }
        if let Some(host) = r.client_host
            && !host.is_empty()
            && let Ok(hv) = HeaderValue::from_str(host)
        {
            h.insert("x-db-client-host", hv);
        }
        Ok(h)
    }

    /// Best-effort call to optional Wave 2 endpoints (`/v1/prepare`, `/v1/sessions/{id}/config`)
    /// that may return bare HTTP 404/405 (without cluster headers or JSON error body) on older
    /// or mock upstreams. Never retires `ConnBinding` on bare 404/405.
    async fn send_optional_ep(
        &self,
        ep: &EndpointUrls,
        m: Method,
        p: &str,
        mut h: HeaderMap,
        b: OptB,
    ) -> Result<Option<(Bytes, RespMeta)>, (E, bool)> {
        if self.binding.is_retired() {
            return Err((generation_mismatch_err(), false));
        }
        let url = ep.resolve(p).map_err(|e| (e, false))?;
        let mut rb = self.http.request(m, url);
        if let Some(body) = b {
            if !h.contains_key(CONTENT_TYPE) {
                h.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
            }
            rb = rb.body(body);
        }
        let resp = rb
            .headers(h)
            .send()
            .await
            .map_err(|err| {
                let is_connect = err.is_connect();
                (E::tx(err), is_connect)
            })?;
        let sc = resp.status().as_u16();
        let hdrs_ok = self.binding.matches_headers(resp.headers());
        let meta = self.extract_resp_meta(resp.headers());
        let unknown = resp
            .headers()
            .get("x-simpledb-outcome")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.eq_ignore_ascii_case("unknown"));
        let hdr_kind = resp
            .headers()
            .get("x-simpledb-error-kind")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        let max_bytes = if (200..300).contains(&sc) {
            self.pool.max_resp_bytes
        } else {
            1024 * 1024
        };
        let bytes = read_resp_bounded(resp, max_bytes)
            .await
            .map_err(|e| (e, false))?;
        if matches!(sc, 404 | 405) && !is_simpledb_error_json(&bytes) {
            return Ok(None);
        }
        let is_gen_mismatch = !hdrs_ok
            || (sc == 409
                && serde_json::from_slice::<Value>(&bytes).is_ok_and(|v| {
                    v["error"]["code"].as_str() == Some(GENERATION_MISMATCH)
                        || v["error"]["kind"].as_str()
                            == Some(simpledb_common::ERROR_KIND_GENERATION_MISMATCH)
                }));
        if is_gen_mismatch {
            self.binding.retire();
            return Err((generation_mismatch_err(), false));
        }
        if (200..300).contains(&sc) {
            Ok(Some((bytes, meta)))
        } else {
            Err((parse_err(sc, unknown, hdr_kind.as_deref(), &bytes), false))
        }
    }

    /// Call upstream `POST /v1/prepare` with `describe_only: true` to validate table existence
    /// and fetch output `ColumnMeta`. Returns `Ok(None)` ONLY when talking to an older/mock
    /// upstream without `/v1/prepare` (bare HTTP 404/405).
    pub(crate) async fn prepare_describe(
        &self,
        db: &str,
        sid: Option<Uuid>,
        tx_id: Option<&str>,
        tx_ep: Option<&Arc<EndpointUrls>>,
        sql: &str,
    ) -> Res<Option<PrepareDescribeResp>> {
        #[derive(Serialize)]
        struct Req<'a> {
            sql: &'a str,
            database: &'a str,
            describe_only: bool,
        }
        let mut h = self.hdrs(&[])?;
        h.insert("x-db-read-preference", HeaderValue::from_static("primary"));
        if !db.is_empty() && db.bytes().all(|b| (0x20..=0x7E).contains(&b)) {
            h.insert("x-db-database", hdr(db)?);
        }
        if let Some(s) = sid {
            let mut buf = [0u8; 36];
            let ss = s.hyphenated().encode_lower(&mut buf);
            h.insert(
                "x-db-session-id",
                HeaderValue::from_bytes(ss.as_bytes()).unwrap(),
            );
        }
        if let Some(tx) = tx_id {
            h.insert("x-tx-id", hdr(tx)?);
        }
        let body = Bytes::from(
            serde_json::to_vec(&Req {
                sql,
                database: db,
                describe_only: true,
            })
            .map_err(|e| E::mysql(1366, "HY000", e.to_string()))?,
        );
        let ep = tx_ep.map_or(&self.pool.primary, |e| e);
        match self
            .send_optional_ep(ep, Method::POST, "/v1/prepare", h, Some(body))
            .await
        {
            Ok(Some((raw, _))) => {
                let parsed: PrepareDescribeResp = serde_json::from_slice(&raw).map_err(E::proto)?;
                Ok(Some(parsed))
            }
            Ok(None) => Ok(None),
            Err((e, _)) => Err(e),
        }
    }

    pub(crate) async fn configure_session(
        &self,
        sid: Uuid,
        sid_ep: Option<&Arc<EndpointUrls>>,
        cfg: &SessionConfigReq,
    ) -> Res<bool> {
        let path = format!("/v1/sessions/{sid}/config");
        let mut h = self.hdrs(&[])?;
        h.insert("x-db-read-preference", HeaderValue::from_static("primary"));
        let body = Bytes::from(
            serde_json::to_vec(cfg).map_err(|e| E::mysql(1366, "HY000", e.to_string()))?,
        );
        let ep = sid_ep.map_or(&self.pool.primary, |e| e);
        match self
            .send_optional_ep(ep, Method::POST, &path, h, Some(body))
            .await
        {
            Ok(Some(_)) => Ok(true),
            Ok(None) => Ok(false),
            Err((e, _)) => Err(e),
        }
    }

    async fn open_stream_on_ep(
        &self,
        ep: &EndpointUrls,
        h: HeaderMap,
        body: Bytes,
    ) -> Result<Option<StreamCursorReader>, (E, bool)> {
        let url = ep.resolve("/v1/query/stream").map_err(|e| (e, false))?;
        let resp = self
            .http
            .post(url)
            .headers(h)
            .body(body)
            .send()
            .await
            .map_err(|err| {
                let is_connect = err.is_connect();
                (E::tx(err), is_connect)
            })?;
        let sc = resp.status().as_u16();
        let hdrs_ok = self.binding.matches_headers(resp.headers());
        let meta = self.extract_resp_meta(resp.headers());
        let unknown = resp
            .headers()
            .get("x-simpledb-outcome")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.eq_ignore_ascii_case("unknown"));
        let hdr_kind = resp
            .headers()
            .get("x-simpledb-error-kind")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        if !(200..300).contains(&sc) {
            let bytes = read_resp_bounded(resp, 1024 * 1024)
                .await
                .map_err(|e| (e, false))?;
            if matches!(sc, 404 | 405) && !is_simpledb_error_json(&bytes) {
                return Ok(None);
            }
            if !hdrs_ok {
                self.binding.retire();
                return Err((generation_mismatch_err(), false));
            }
            return Err((parse_err(sc, unknown, hdr_kind.as_deref(), &bytes), false));
        }
        if !hdrs_ok {
            self.binding.retire();
            return Err((generation_mismatch_err(), false));
        }
        let mut reader = StreamCursorReader {
            resp,
            buf: Vec::with_capacity(8192),
            max_line_bytes: self.pool.max_resp_bytes,
            eof: false,
            peeked: None,
            columns: Vec::new(),
            lsn: 0,
            rows_affected: 0,
            meta,
        };
        let Some(first_line) = reader.read_line_raw().await.map_err(|e| (e, false))? else {
            return Err((E::proto("empty /v1/query/stream response"), false));
        };
        let hdr_parsed: StreamHeader =
            serde_json::from_slice(&first_line).map_err(|e| (E::proto(e), false))?;
        reader.columns = hdr_parsed.columns;
        reader.lsn = hdr_parsed.lsn;
        reader.rows_affected = hdr_parsed.rows_affected;
        Ok(Some(reader))
    }

    /// Open a streaming NDJSON cursor via `POST /v1/query/stream` for `COM_STMT_FETCH`,
    /// honoring Native failover and replica read preferences just like `query()`.
    /// Returns `Ok(None)` if the upstream is a minimal mock server without `/v1/query/stream`.
    pub(crate) async fn query_stream(&self, r: &QueryReq<'_>) -> Res<Option<StreamCursorReader>> {
        if self.binding.is_retired() {
            return Err(generation_mismatch_err());
        }
        let ro = r.is_read_only
            && r.tx_id.is_none()
            && r.begin_tx.is_none()
            && r.session_id.is_none();
        let pref = if ro { r.read_pref } else { Rp::Primary };
        let (mut h, body) = self.build_query_req(r, ro)?;
        h.insert(
            reqwest::header::ACCEPT,
            HeaderValue::from_static("application/x-ndjson"),
        );
        if !h.contains_key(CONTENT_TYPE) {
            h.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        }
        if let Some(ep) = r.tx_ep {
            return self
                .open_stream_on_ep(ep, h, body)
                .await
                .map_err(|(e, _)| e);
        }
        if self.is_native()
            && r.tx_id.is_none()
            && r.session_id.is_none()
            && pref != Rp::Replica
        {
            let cands = self.native_candidates(None);
            for (pos, (_, ep)) in cands.iter().enumerate() {
                match self
                    .open_stream_on_ep(ep, h.clone(), body.clone())
                    .await
                {
                    Ok(opt) => return Ok(opt),
                    Err((e, is_connect)) => {
                        if e.is_fatal() {
                            return Err(e);
                        }
                        let preexec = is_connect || is_node_draining(&e);
                        let retry_ro = ro && is_retryable_ro_err(&e);
                        if (preexec || retry_ro) && pos + 1 < cands.len() {
                            self.cooldown_endpoint(&ep.base);
                            if let Some(ref m) = self.metrics {
                                m.upstream_retries_total.fetch_add(1, Ordering::Relaxed);
                            }
                            continue;
                        }
                        return Err(e);
                    }
                }
            }
        }
        if !self.pool.replicas.is_empty() && pref != Rp::Primary {
            let cands = self.cands(pref);
            for (pos, rep) in cands.iter().copied().enumerate() {
                let ep = rep.map_or(&self.pool.primary, |i| &self.pool.replicas[i]);
                match self
                    .open_stream_on_ep(ep, h.clone(), body.clone())
                    .await
                {
                    Ok(opt) => {
                        if let Some(i) = rep {
                            self.pool.cooldowns[i].store(0, Ordering::Release);
                        }
                        return Ok(opt);
                    }
                    Err((e, _)) => {
                        if e.is_fatal() {
                            return Err(e);
                        }
                        if let Some(i) = rep
                            && is_retryable_ro_err(&e)
                        {
                            if let Some(ref m) = self.metrics {
                                m.upstream_retries_total.fetch_add(1, Ordering::Relaxed);
                            }
                            if !is_no_cooldown_replica_err(&e) {
                                let ms = self.pool.epoch.elapsed().as_millis() as u64;
                                self.pool.cooldowns[i]
                                    .store(ms.saturating_add(5_000), Ordering::Release);
                            }
                            if pos + 1 < cands.len() {
                                continue;
                            }
                        }
                        return Err(e);
                    }
                }
            }
        }
        self.open_stream_on_ep(&self.pool.primary, h, body)
            .await
            .map_err(|(e, _)| e)
    }

    fn extract_resp_meta(&self, headers: &HeaderMap) -> RespMeta {
        let hdr_u64 = |k| {
            headers
                .get(k)
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(0)
        };
        let global_ts = hdr_u64("x-db-global-ts");
        let is_cat = headers.contains_key("x-db-catalog-version");
        let ct = headers
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        let is_bin = ct == simpledb_common::codec::WIRE_QUERY_BIN_CONTENT_TYPE
            || ct == simpledb_common::codec::WIRE_QUERY_BIN_CONTENT_TYPE_V3;
        let is_multi_bin = ct == WIRE_MULTI_BIN_CONTENT_TYPE
            || ct == simpledb_common::codec::WIRE_MULTI_BIN_CONTENT_TYPE_V2;
        let tx_id = headers
            .get("x-tx-id")
            .and_then(|v| v.to_str().ok())
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);
        let local_lsn = if !self.is_native() && global_ts == 0 && !is_cat {
            hdr_u64("x-db-lsn")
        } else {
            0
        };
        let rows_changed = headers
            .get("x-db-rows-changed")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<u64>().ok());
        let tx_committed_implicitly = headers
            .get("x-db-tx-committed-implicitly")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
        let warnings = headers
            .get("x-db-warnings")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| serde_json::from_str::<Vec<SqlWarning>>(s).ok())
            .unwrap_or_default();
        RespMeta {
            local_lsn,
            global_ts,
            is_cat,
            is_bin,
            is_multi_bin,
            tx_id,
            rows_changed,
            tx_committed_implicitly,
            warnings,
        }
    }

    async fn send(
        &self,
        rep: OptU,
        m: Method,
        p: &str,
        h: HeaderMap,
        b: OptB,
        timeout: Option<Duration>,
    ) -> Res<(Bytes, RespMeta)> {
        let ep = rep.map_or(&self.pool.primary, |i| &self.pool.replicas[i]);
        self.send_ep(ep, m, p, h, b, timeout)
            .await
            .map_err(|(e, _)| e)
    }

    async fn send_ep(
        &self,
        ep: &EndpointUrls,
        m: Method,
        p: &str,
        mut h: HeaderMap,
        b: OptB,
        timeout: Option<Duration>,
    ) -> Result<(Bytes, RespMeta), (E, bool)> {
        if self.binding.is_retired() {
            return Err((generation_mismatch_err(), false));
        }
        let url = ep.resolve(p).map_err(|e| (e, false))?;
        let mut rb = self.http.request(m, url);
        if let Some(to) = timeout {
            rb = rb.timeout(to);
        }
        if let Some(body) = b {
            if !h.contains_key(CONTENT_TYPE) {
                h.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
            }
            rb = rb.body(body);
        }
        let t0 = Instant::now();
        let resp_res = rb.headers(h).send().await.map_err(|err| {
            let is_connect = err.is_connect();
            (E::tx(err), is_connect)
        });
        if let Some(ref m) = self.metrics {
            m.record_upstream(p, t0.elapsed().as_micros() as u64);
        }
        let resp = resp_res?;
        let sc = resp.status().as_u16();
        let hdrs_ok = self.binding.matches_headers(resp.headers());
        let meta = self.extract_resp_meta(resp.headers());
        let unknown = resp
            .headers()
            .get("x-simpledb-outcome")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.eq_ignore_ascii_case("unknown"));
        let hdr_kind = resp
            .headers()
            .get("x-simpledb-error-kind")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        let max_bytes = if (200..300).contains(&sc) {
            self.pool.max_resp_bytes
        } else {
            1024 * 1024
        };
        let bytes = read_resp_bounded(resp, max_bytes)
            .await
            .map_err(|e| (e, false))?;
        let is_gen_mismatch = !hdrs_ok
            || (sc == 409
                && serde_json::from_slice::<Value>(&bytes).is_ok_and(|v| {
                    v["error"]["code"].as_str() == Some(GENERATION_MISMATCH)
                        || v["error"]["kind"].as_str()
                            == Some(simpledb_common::ERROR_KIND_GENERATION_MISMATCH)
                }));
        if is_gen_mismatch {
            self.binding.retire();
            return Err((generation_mismatch_err(), false));
        }
        if (200..300).contains(&sc) {
            Ok((bytes, meta))
        } else {
            Err((parse_err(sc, unknown, hdr_kind.as_deref(), &bytes), false))
        }
    }
}

async fn read_resp_bounded(mut resp: reqwest::Response, max_bytes: usize) -> Res<Bytes> {
    if let Some(cl) = resp.content_length()
        && cl > max_bytes as u64
    {
        return Err(E::mysql(
            1105,
            "HY000",
            format!("upstream HTTP response exceeds max size ({max_bytes} bytes)"),
        ));
    }
    let init = resp
        .content_length()
        .map_or(0, |n| (n as usize).min(max_bytes).min(64 * 1024));
    let mut buf = Vec::with_capacity(init);
    while let Some(chunk) = resp.chunk().await.map_err(E::tx)? {
        if buf.len().saturating_add(chunk.len()) > max_bytes {
            return Err(E::mysql(
                1105,
                "HY000",
                format!("upstream HTTP response exceeds max size ({max_bytes} bytes)"),
            ));
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(Bytes::from(buf))
}

fn estimate_params_bytes(params: &[Datum]) -> usize {
    params
        .iter()
        .map(|d| match d {
            Datum::String(s) | Datum::Enum(_, s) => s.len(),
            Datum::Bytes(b) => b.len(),
            Datum::Jsonb(j) => j.as_bytes().len(),
            _ => 16,
        })
        .sum()
}

fn is_simpledb_error_json(raw: &[u8]) -> bool {
    serde_json::from_slice::<Value>(raw).is_ok_and(|v| {
        v.get("error").is_some_and(|e| {
            e.get("code").is_some_and(|c| c.is_u64() || c.is_string())
                && e.get("message").is_some_and(Value::is_string)
        })
    })
}

fn generation_mismatch_err() -> E {
    E::fatal_with_kind(
        2013,
        "08S01",
        "GENERATION_MISMATCH: reconnect and verify pending writes",
        simpledb_common::ERROR_KIND_GENERATION_MISMATCH,
    )
}

pub fn dur_s(d: Durability) -> &'static str {
    if d == Durability::Sync {
        "sync"
    } else {
        "async"
    }
}
pub(crate) fn u64_hdr(mut v: u64) -> HeaderValue {
    let mut buf = [0u8; 20];
    let mut i = buf.len();
    if v == 0 {
        return HeaderValue::from_static("0");
    }
    while v > 0 {
        i -= 1;
        buf[i] = b'0' + (v % 10) as u8;
        v /= 10;
    }
    HeaderValue::from_bytes(&buf[i..]).unwrap()
}
fn hdr(v: &str) -> Res<HeaderValue> {
    HeaderValue::from_str(v).map_err(|_| E::denied("bad hdr"))
}
fn parse_err(sc: u16, unknown: bool, hdr_kind: Option<&str>, raw: &[u8]) -> E {
    let json_err = serde_json::from_slice::<Value>(raw)
        .ok()
        .and_then(|v| v.get("error").cloned());
    let json_kind = json_err
        .as_ref()
        .and_then(|e| e["kind"].as_str())
        .or(hdr_kind)
        .map(str::to_owned);
    let stmt_idx = json_err
        .as_ref()
        .and_then(|e| e["statement_index"].as_u64())
        .map(|v| v as usize);
    if sc == 409
        && (json_err
            .as_ref()
            .and_then(|e| e["code"].as_str())
            .is_some_and(|c| c == GENERATION_MISMATCH)
            || json_kind.as_deref() == Some(simpledb_common::ERROR_KIND_GENERATION_MISMATCH))
    {
        return generation_mismatch_err();
    }
    if unknown {
        let msg = json_err
            .as_ref()
            .and_then(|e| e["message"].as_str())
            .map(str::to_owned)
            .unwrap_or_else(|| {
                let t = String::from_utf8_lossy(raw).trim().to_string();
                if t.is_empty() {
                    format!("commit outcome unknown (HTTP {sc})")
                } else {
                    t
                }
            });
        return E::mysql_with_kind(
            1180,
            "08007",
            msg,
            json_kind.or_else(|| Some("commit_unknown".into())),
            stmt_idx,
        );
    }
    let eff_kind = json_kind.or_else(|| match sc {
        410 => Some("session_expired".into()),
        413 => Some("payload_too_large".into()),
        429 => Some("rate_limited".into()),
        _ => None,
    });
    if let Some(ref e) = json_err
        && let Some(c) = e["code"].as_u64()
    {
        let mut code = u16::try_from(c).unwrap_or(1105);
        let mut st = e["sql_state"].as_str().unwrap_or("HY000");
        if eff_kind.as_deref() == Some("payload_too_large") || sc == 413 {
            (code, st) = (1153, "08S01");
        } else if eff_kind.as_deref() == Some("unknown_thread_id") {
            (code, st) = (1094, "HY000");
        }
        let m = e["message"].as_str().unwrap_or("upstream");
        return E::mysql_with_kind(code, st, m, eff_kind, stmt_idx);
    }
    let t = String::from_utf8_lossy(raw).trim().to_string();
    let (c, st) = match sc {
        401 => (1045, "28000"),
        403 => (1044, "42000"),
        404 => (1049, "42000"),
        409 => (1205, "40001"),
        410 => (1054, "HY000"),
        413 => (1153, "08S01"),
        429 => (1226, "42000"),
        502..=504 => (1205, "HY000"),
        _ => (1105, "HY000"),
    };
    let msg = if t.is_empty() {
        format!("upstream HTTP {sc}")
    } else {
        t
    };
    E::mysql_with_kind(c, st, msg, eff_kind, stmt_idx)
}
