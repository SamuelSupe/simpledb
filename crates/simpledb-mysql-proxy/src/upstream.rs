use crate::config::{MysqlProxyConfig, ProxyError as E, ProxyResult as Res};
use bytes::Bytes;
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue};
use reqwest::{Certificate, Client, Identity, Method};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Value, json};
use simpledb_common::{
    ColumnMeta, Datum, Durability, IsolationLevel as Iso, Lsn, ReadPreference as Rp,
};
use std::sync::{
    Arc,
    atomic::{AtomicU64, AtomicUsize, Ordering},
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
            Datum::Jsonb(j) => tag(s, "$smdb_json", j.as_ref().to_serde_value()),
            other => other.serialize(s),
        }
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
fn de_rows<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<Vec<Datum>>, D::Error> {
    let raw = Vec::<Vec<Cell>>::deserialize(d)?;
    Ok(raw
        .into_iter()
        .map(|r| r.into_iter().map(|c| c.0).collect())
        .collect())
}

#[derive(Debug, Clone, Copy, Default)]
pub struct RespMeta {
    pub local_lsn: u64,
    pub global_ts: u64,
    pub is_cat: bool,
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
    #[serde(skip)]
    pub meta: RespMeta,
}

#[derive(Default)]
pub struct QueryReq<'a> {
    pub database: &'a str,
    pub session_id: Option<Uuid>,
    pub tx_id: Option<&'a str>,
    pub min_lsn: Lsn,
    pub min_global_ts: u64,
    pub durability: Durability,
    pub read_pref: Rp,
    pub timeout_ms: Option<u64>,
    pub sql: &'a str,
    pub params: &'a [Datum],
    pub is_read_only: bool,
}

type Pool = (Instant, Vec<String>, Vec<AtomicU64>, AtomicUsize);
type Ex<'a> = &'a [(&'static str, &'a str)];
type UpRes = UpstreamQueryResult;
type OptU = Option<usize>;
type OptB = Option<Bytes>;
#[derive(Clone)]
pub struct UpstreamClient {
    http: Client,
    primary: Arc<str>,
    reps: Arc<Pool>,
    tenant: HeaderValue,
    auth: Option<HeaderValue>,
}

impl UpstreamClient {
    pub fn new(cfg: &MysqlProxyConfig) -> Res<Self> {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let to = Duration::from_secs(cfg.request_timeout_secs.max(1));
        let mut b = Client::builder().use_rustls_tls().tcp_nodelay(true);
        b = b.no_proxy().pool_max_idle_per_host(64).timeout(to);
        if let Some(t) = &cfg.upstream_tls {
            let (ca, id) = t.load_pem_parts().map_err(E::cfg)?;
            if let Some(p) = ca {
                b = b.add_root_certificate(Certificate::from_pem(&p).map_err(E::cfg)?);
            }
            if let Some((mut cp, kp)) = id {
                cp.push(b'\n');
                cp.extend_from_slice(&kp);
                b = b.identity(Identity::from_pem(&cp).map_err(E::cfg)?);
            }
        }
        let cl = |u: &String| u.trim().trim_end_matches('/').to_string();
        let urls: Vec<_> = cfg
            .replica_urls
            .iter()
            .map(cl)
            .filter(|u| !u.is_empty())
            .collect();
        let cd = urls.iter().map(|_| AtomicU64::new(0)).collect();
        let primary = Arc::from(cfg.upstream_url.trim().trim_end_matches('/'));
        let http = b.build().map_err(E::cfg)?;
        let reps = Arc::new((Instant::now(), urls, cd, 0.into()));
        let tenant = HeaderValue::from_static("default");
        Ok(Self {
            http,
            primary,
            reps,
            tenant,
            auth: None,
        })
    }
    pub fn base_url(&self) -> &str {
        &self.primary
    }
    pub fn set_identity(&mut self, tenant: &str, key: Option<&str>) -> Res<()> {
        self.tenant = hdr(tenant)?;
        self.auth = key.map(|k| hdr(&format!("Bearer {k}"))).transpose()?;
        Ok(())
    }
    pub async fn health(&self) -> bool {
        let r = self.http.get(format!("{}/v1/ready", self.primary));
        r.timeout(Duration::from_secs(3))
            .send()
            .await
            .is_ok_and(|r| r.status().is_success())
    }
    fn cands(&self, pref: Rp) -> Vec<Option<usize>> {
        let n = self.reps.1.len();
        if n == 0 || pref == Rp::Primary {
            return vec![None];
        }
        let cur = self.reps.3.fetch_add(1, Ordering::Relaxed);
        if pref == Rp::Auto && cur.is_multiple_of(n + 1) {
            return vec![None];
        }
        let now = self.reps.0.elapsed().as_millis() as u64;
        let ok = |&i: &usize| self.reps.2[i].load(Ordering::Acquire) <= now;
        let mut out: Vec<_> = (0..n).map(|s| (cur + s) % n).filter(ok).map(Some).collect();
        if pref != Rp::Replica {
            out.push(None);
        } else if out.is_empty() {
            out.extend((0..n).map(|s| Some((cur + s) % n)));
        }
        out
    }

    pub async fn tx_batch(&self, r: &QueryReq<'_>, iso: Iso, sqls: &[&str]) -> Res<UpRes> {
        let stmts: Vec<_> = sqls.iter().map(|s| json!({"sql": s})).collect();
        let j = json!({"database": r.database, "isolation": iso, "durability": r.durability, "statements": stmts});
        let (h, b) = (
            self.qhdrs(r, Rp::Primary, false)?,
            serde_json::to_vec(&j).unwrap(),
        );
        let (raw, meta) = self
            .send(None, Method::POST, "/v1/tx/batch", h, Some(b.into()))
            .await?;
        let mut out: UpRes = serde_json::from_slice(&raw).map_err(E::proto)?;
        out.meta = meta;
        Ok(out)
    }
    pub async fn query(&self, r: &QueryReq<'_>) -> Res<UpstreamQueryResult> {
        #[derive(Serialize)]
        struct Body<'a> {
            sql: &'a str,
            params: Vec<WireDatum<'a>>,
            database: &'a str,
            tx_id: Option<&'a str>,
            timeout_ms: Option<u64>,
        }
        let ro = r.is_read_only && r.tx_id.is_none() && r.session_id.is_none();
        let pref = if ro { r.read_pref } else { Rp::Primary };
        let h = self.qhdrs(r, pref, ro)?;
        let b = Body {
            sql: r.sql,
            params: r.params.iter().map(WireDatum).collect(),
            database: r.database,
            tx_id: r.tx_id,
            timeout_ms: r.timeout_ms.filter(|&m| m > 0),
        };
        let body = Bytes::from(serde_json::to_vec(&b).map_err(E::proto)?);
        let cands = self.cands(pref);
        for (pos, rep) in cands.iter().copied().enumerate() {
            let b = Some(body.clone());
            match self
                .send(rep, Method::POST, "/v1/query", h.clone(), b)
                .await
            {
                Ok((raw, meta)) => {
                    if let Some(i) = rep {
                        self.reps.2[i].store(0, Ordering::Release);
                    }
                    let mut out: UpRes = serde_json::from_slice(&raw).map_err(E::proto)?;
                    out.meta = meta;
                    return Ok(out);
                }
                Err(e) => {
                    let retry_rep = matches!(&e, E::Mysql(2013, ..))
                        || matches!(&e, E::Mysql(1205, s, m, _) if s == "HY000" && !m.to_ascii_lowercase().contains("lock wait timeout"));
                    if let Some(i) = rep
                        && retry_rep
                    {
                        let stale = matches!(&e, E::Mysql(1205, _, m, _) if {
                            let ml = m.to_ascii_lowercase();
                            ml.contains("replica stale") || ml.contains("stale partition epoch")
                        });
                        if !stale {
                            let ms = self.reps.0.elapsed().as_millis() as u64;
                            self.reps.2[i].store(ms.saturating_add(5_000), Ordering::Release);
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
    pub async fn rpc(&self, m: Method, path: &str, ex: Ex<'_>, body: Option<Value>) -> Res<Value> {
        Ok(self.rpc_meta(m, path, ex, body).await?.0)
    }
    pub async fn rpc_meta(
        &self,
        m: Method,
        path: &str,
        ex: Ex<'_>,
        body: Option<Value>,
    ) -> Res<(Value, RespMeta)> {
        let mut h = self.hdrs(ex)?;
        if m == Method::POST {
            h.insert("x-db-read-preference", HeaderValue::from_static("primary"));
        }
        let b = (m == Method::POST)
            .then(|| Bytes::from(body.map_or_else(Vec::new, |v| serde_json::to_vec(&v).unwrap())));
        let (raw, meta) = self.send(None, m, path, h, b).await?;
        Ok((serde_json::from_slice(&raw).unwrap_or(Value::Null), meta))
    }

    fn hdrs(&self, extra: &[(&'static str, &str)]) -> Res<HeaderMap> {
        let mut h = HeaderMap::with_capacity(3 + extra.len());
        h.insert("x-db-tenant", self.tenant.clone());
        if let Some(a) = &self.auth {
            h.insert(AUTHORIZATION, a.clone());
        }
        for &(k, v) in extra {
            h.insert(HeaderName::from_static(k), hdr(v)?);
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
        let mut h = self.hdrs(&[
            ("x-db-durability", dur_s(r.durability)),
            ("x-db-read-preference", p),
        ])?;
        if ro_hint {
            h.insert("x-db-readonly", HeaderValue::from_static("1"));
        }
        let sid = r.session_id.map(|s| s.to_string());
        let lsn = (r.min_lsn > 0).then(|| r.min_lsn.to_string());
        let gts = (r.min_global_ts > 0).then(|| r.min_global_ts.to_string());
        let ms = r.timeout_ms.filter(|&v| v > 0).map(|v| v.to_string());
        let asc = |s: &str| !s.is_empty() && s.bytes().all(|b| (0x20..=0x7E).contains(&b));
        let db = asc(r.database).then_some(r.database);
        for (k, v) in [
            ("x-db-database", db),
            ("x-db-session-id", sid.as_deref()),
            ("x-tx-id", r.tx_id),
            ("x-db-min-lsn", lsn.as_deref()),
            ("x-db-min-global-ts", gts.as_deref()),
            ("x-db-timeout-ms", ms.as_deref()),
        ] {
            if let Some(s) = v {
                h.insert(HeaderName::from_static(k), hdr(s)?);
            }
        }
        Ok(h)
    }
    async fn send(
        &self,
        rep: OptU,
        m: Method,
        p: &str,
        mut h: HeaderMap,
        b: OptB,
    ) -> Res<(Bytes, RespMeta)> {
        let base = rep.map_or(&*self.primary, |i| self.reps.1[i].as_str());
        let mut rb = self.http.request(m, format!("{base}{p}"));
        if let Some(body) = b {
            h.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
            rb = rb.body(body);
        }
        let resp = rb.headers(h).send().await.map_err(E::tx)?;
        let sc = resp.status().as_u16();
        let hdr_u64 = |k| {
            resp.headers()
                .get(k)
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(0)
        };
        let global_ts = hdr_u64("x-db-global-ts");
        let is_cat = resp.headers().contains_key("x-db-catalog-version");
        let local_lsn = if global_ts == 0 && !is_cat {
            hdr_u64("x-db-lsn")
        } else {
            0
        };
        let unknown = resp
            .headers()
            .get("x-simpledb-outcome")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.eq_ignore_ascii_case("unknown"));
        let bytes = resp.bytes().await.map_err(E::tx)?;
        if (200..300).contains(&sc) {
            Ok((
                bytes,
                RespMeta {
                    local_lsn,
                    global_ts,
                    is_cat,
                },
            ))
        } else {
            Err(parse_err(sc, unknown, &bytes))
        }
    }
}

pub fn dur_s(d: Durability) -> &'static str {
    if d == Durability::Sync {
        "sync"
    } else {
        "async"
    }
}
fn hdr(v: &str) -> Res<HeaderValue> {
    HeaderValue::from_str(v).map_err(|_| E::denied("bad hdr"))
}
fn parse_err(sc: u16, unknown: bool, raw: &[u8]) -> E {
    if let Ok(v) = serde_json::from_slice::<Value>(raw)
        && let Some(e) = v.get("error")
        && let Some(c) = e["code"].as_u64()
    {
        let st = e["sql_state"].as_str().unwrap_or("HY000");
        let m = e["message"].as_str().unwrap_or("upstream");
        return E::mysql(c as u16, st, m);
    }
    let t = String::from_utf8_lossy(raw).trim().to_string();
    let (c, st) = if unknown {
        (1180, "08007")
    } else {
        match sc {
            401 => (1045, "28000"),
            403 => (1044, "42000"),
            404 => (1049, "42000"),
            429 => (1226, "42000"),
            502..=504 => (1205, "HY000"),
            _ => (1105, "HY000"),
        }
    };
    let msg = if t.is_empty() {
        format!("upstream HTTP {sc}")
    } else {
        t
    };
    E::mysql(c, st, msg)
}
